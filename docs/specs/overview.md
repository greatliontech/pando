# pando overview

`pando` is an embedded, ordered key-value storage engine for Go (`linux`, `darwin`, `freebsd`, and `windows`): copy-on-write B+trees — with optional B-epsilon buffered interior nodes per tree — over a memory-mapped file allocated in fixed 4 KiB units with per-tree node sizes (`4..64 KiB`), prefix-compressed restart-group leaves, zero-copy snapshot reads borrowed directly from the map, and shadow-paging durability with no write-ahead log. Exclusive single-process access is the zero-overhead default (`Options.CrossProcess == nil` and `!Options.ReadOnly`), alongside zero-write shared read-only access for quiescent or read-only-mounted stores (`Options.ReadOnly`) and opt-in `1 writer + N readers` local cross-process coordination (`Options.CrossProcess != nil`).

`pando` serves three concrete workload families without mutual tax:
- **Authoritative DNS (`mindns`):** read-dominated zero-suffix (`SuffixWidth: 0`) trees storing wire-format values served at zero allocations per read view, every-commit durability, strict-predecessor seeks (`SeekLT`) for DNSSEC NSEC/NSEC3 proving, sorted bulk `Load` for zone transfers (AXFR), structural `DeleteRange` for incremental pruning (IXFR), and `DropTree` for zone removal.
- **Versioned database storage (`protodb`):** multi-version concurrency control over fixed-width trailing version suffixes (`SuffixWidth: 13`), anchored sync durability paired with an external WAL, parallel disjoint-scope batch commits (`UpdateScoped`), fast interior-fanout range cardinality estimation (`EstimateSpan`), per-page suffix-bound subtree skipping (`SetSuffixBounds`), and B-epsilon buffered secondary index trees.
- **Shared multi-process local state (`ocifs`, `gitfs`):** daemon and CLI processes sharing one local store under `Options.CrossProcess` (`1 writer + N readers`, `every-commit` durability), atomic first-opener initialization via `OpenOrCreate`, transaction sequence inspection via `Tx.Seq`, and cross-process commit wakeups via `DB.WaitCommit` — imposing zero memory, atomic, or sidecar cost on single-process stores.

## How to read these specs

The settled contract is split across `docs/specs/*.md`, compiled and verified with `stipulator`. Each spec states its scope, defines its terminology, and declares falsifiable `REQ-*` clauses.

## Terminology

**unit** (term): the fixed `4096`-byte (`4 KiB`) quantum of storage, allocation, addressing, and reclamation accounting; every durable byte belongs to one unit, and every durable page reference is a unit ID.

**page** (term): a contiguous run of units written and retired as a single copy-on-write object — a tree node run sized by its tree's `NodeSizeExp` (`1..16` units), a single-unit retired-page-log segment, a unit-granular overflow extent run, or a single-unit meta slot in the file head.

**tree** (term): one named, ordered keyspace within a database — a B+tree of pages rooted in its registry record and published atomically through the database's single root swap.

**commit** (term): the act of publishing a write batch's changes by writing its freshly allocated pages and advancing the committed root in one root swap.

**root swap** (term): the atomic publication step of a commit — installing a new meta state whose registry root references the updated roots of every tree touched by the batch.

**snapshot** (term): a read view pinned to one committed state; the unit of read isolation and reclamation retention.

**version suffix** (term): a per-tree, fixed-width trailing key region (`SuffixWidth` bytes; `0` when disabled) ordering versions of one logical key. Two keys belong to the same logical key iff their lengths are equal, `len >= SuffixWidth`, and their leading `len - SuffixWidth` bytes are equal; when `SuffixWidth == 0`, or when a key is shorter than `SuffixWidth`, the key carries no suffix and is its own logical key.

**consumer** (term): an application embedding `pando` and owning all higher-level semantics — key encodings, clocks, version retention, and secondary index maintenance.

## Root requirements

**REQ-core-cow** (invariant): A page reachable from any committed meta — through the registry root, tree `page linkage` (`file-format.md`), or the retired-page log — MUST NOT be modified in place; mutations write into freshly allocated units so committed states remain intact until reclaimed.

**REQ-core-commit-atomic** (invariant): A commit MUST publish all changes across every tree it touched through a single root swap; observers see the entire commit or none of it.

**REQ-core-commit-order** (invariant): Commits MUST form a single strict total order in which each commit produces the sole successor of the preceding committed state, regardless of internal apply concurrency.

**REQ-core-snapshot-isolation** (invariant): A snapshot MUST observe the exact committed state it pinned for its entire lifetime, unaffected by concurrent or subsequent commits, maintenance steps, or checkpoints.

**REQ-core-zero-copy** (behavior): Values returned by `Get` and `Cursor.Value` MUST be borrowed slices — backed directly by the mapped store region on unencrypted stores (the memory-mapped store file, or the anonymous reservation under `REQ-core-memory`), or by immutable decrypted buffers in the plaintext cache on encrypted stores (`REQ-format-encryption`) — remaining valid until the owning read closure or snapshot closes (or, within a write transaction, until that tree is next mutated).

> Reconstructed prefix-compressed keys are served from a cursor-owned buffer valid until the next cursor movement or closure exit; the zero-copy mmap borrow guarantee applies unconditionally to values.

**REQ-core-single-open** (behavior): Opening or creating a store file MUST enforce mode-exclusive OS file locking on the store file before reading or writing any byte — acquiring a non-blocking exclusive lock (`flock` `LOCK_EX | LOCK_NB` on Unix, `LockFileEx` `LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY` over a sentinel byte above `MaxSize` on Windows so mandatory range locking never blocks `[0, MaxSize)` I/O) held until `Close` or process death in default single-process mode (`!Options.ReadOnly && Options.CrossProcess == nil`), a read-only descriptor (`O_RDONLY` / `GENERIC_READ`) with a non-blocking shared store lock (`LOCK_SH | LOCK_NB` / shared `LockFileEx`) and zero sidecar creations, writes, syncs, or truncations when `Options.ReadOnly == true` (rejecting `Create`, `Options.Anchored`, `Options.CrossProcess != nil`, and `Options.Maintenance != nil`, and excluding both single-process writers and live `<path>.lock` coordinators while admitting concurrent `ReadOnly` handles), or a non-blocking shared lock coordinated through `<path>.lock` (`REQ-core-cross-process`, excluding both single-process writers and `ReadOnly` handles) when `Options.CrossProcess != nil` — and refusing with `ErrLocked` whenever an incompatible lock is held.

**REQ-core-cross-process** (behavior): When `Options.CrossProcess != nil`, `Open` and `Create` MUST reject `Options.Anchored == true` as an invalid configuration and coordinate concurrent local-filesystem processes (`1 writer + N readers`) through a disposable `<path>.lock` sidecar without taxing `Options.CrossProcess == nil` handles:
1. `<path>.lock` holds a 64-byte host-endian header (`Magic`, `Version`, `MaxReaders`, `ReadersDirNonce`, 16-byte `StoreID`, `ShrinkSeq`, `HighSlot`, `CommittedSeq`, `Waiters`, `FutexSeq`) followed by `MaxReaders` (`default 4096`) 32-byte seqlocked `(Gen, Seq, Root, PID)` reader slots; under `<path>.lock`'s exclusive writer lock (verifying descriptor-to-path inode identity before any replacement so concurrent openers never disturb a newly installed sidecar), opening reconciles a lagging `CommittedSeq` up to durable `Meta.Seq` when `StoreID` matches, and atomically moves aside/unlinks and replaces the stale sidecar while preserving any active peer inode whenever `StoreID` mismatches or `CommittedSeq` exceeds durable `Meta.Seq` with no active writer.
2. Each `DB.View` and `DB.Snapshot` acquires an OS-locked reader slot (`fcntl` `F_OFD_SETLK` on Linux, `LockFileEx` on Windows, per-slot `.readers-<nonce>/<i>` `flock` on macOS/FreeBSD; failing with `ErrReadersFull` when all `MaxReaders` slots are occupied), re-reads and re-stabilizes the store's dual meta slots against concurrent commits, publishes its stabilized `(Seq, Root, PID)` in its reader slot, brackets file-size refreshes (and Windows view extensions) with the `ShrinkSeq` seqlock, clears in-process page/run verification bitsets and the plaintext cache whenever observed `Meta.Seq` advances past the handle's prior `Seq`, and serves reads over the handle's persistent read-only mapping without per-view `mmap`/`munmap`.
3. Every write batch, explicit/background maintenance step, `Checkpoint`, and dirty `Close` acquires `<path>.lock`'s exclusive writer lock (polling with bounded backoff up to `CrossProcessOptions.RetryInterval`, default `50ms`, and honoring context and shutdown cancellation), adopts any newer durable `Meta` committed by a peer (`REQ-format-adopted-meta`, reloading the RPL, clearing stale caches, and abandoning any in-flight multi-slice defrag circuit), feeds every active reader-slot `(Seq, Root)` into both `REQ-reclaim-interval` interval gates (using conservative `AllocSeq = 0` for units lacking local provenance) and `REQ-maint-sweep` acquirable-state walks (retaining `Meta.Flags` bit `1` whenever `FlagLeakPending` was adopted without local skip provenance and any acquirable state precedes the adopted `Seq`), disables map-write windows (using slab writes), brackets `REQ-maint-release` truncation with `ShrinkSeq` only when no active reader slot pins a `Seq` preceding the frontier-lowering commit, reaps crashed readers' slots whose OS lock was released by the kernel, and publishes `CommittedSeq` to wake `WaitCommit` waiters.

**REQ-core-create** (behavior): When `Options.Memory` is unset (`REQ-core-memory`), `Create` MUST build a new store at a non-existent target path and never overwrite an existing file:
1. Refuse with a typed error before writing anything if the target path already exists, or if the filesystem does not support non-replacing exclusive rename.
2. Create a temporary sibling file (`<dir>/.<name[:min(len,200)]>.create-<random>`), acquire the exclusive store lock (`REQ-core-single-open`) before writing any byte, mint a 16-byte CSPRNG `StoreID` (`REQ-format-file-head`), run the caller's optional initializer as commit `1`, make commit `1` durable (data barrier, slot A write, slot barrier) regardless of configured sync mode, and when `Options.CrossProcess != nil`, hold the exclusive store lock across installation until `<path>.lock` coordinator liveness is established before downgrading to shared mode while concurrent `CrossProcess` openers wait across the transition.
3. Install the store at the target path via non-replacing exclusive rename (`renameat2` `RENAME_NOREPLACE` on Linux, `renamex_np` `RENAME_EXCL` or `link`+`unlink` on macOS/FreeBSD, `MoveFileExW` without `MOVEFILE_REPLACE_EXISTING` on Windows; `EEXIST` / `fs.ErrExist` if a concurrent creator won) followed by a parent-directory sync barrier where supported by the OS; on any initializer, I/O, or rename failure, unlink the temporary file and return the error.
4. Ensure `Open` never creates a file — refusing a missing path with an absent-file error so an `Open` racing `Create` before install observes absence rather than corruption.

**REQ-core-open-or-create** (behavior): `OpenOrCreate(path, opt, init)` MUST create and initialize an in-memory store via `Create(path, opt, init)` when `opt.Memory == true`, and otherwise open an existing store at `path` without calling `init` when `Open` succeeds, create and initialize the store via `Create(path, opt, init)` when `Open` fails with `fs.ErrNotExist`, fall back to `Open(path, opt)` without calling `init` a second time when a concurrent creator wins (`fs.ErrExist`), and bound retries if `path` is concurrently unlinked between `Open` and `Create`.

**REQ-core-memory** (behavior): When `Options.Memory == true`, `Create` and `OpenOrCreate` MUST require `path == ""`, reject `Options.CrossProcess != nil` and `Options.ReadOnly == true` (while `Open` rejects `Options.Memory == true` outright so `Open` never creates), and return an ephemeral single-process store backed by anonymous virtual memory (defaulting `MaxSize` to `64 GiB` when `opt.MaxSize == 0`, committing physical pages lazily on write, releasing shrunk tail pages, and unmapping the reservation on `Close`) with zero filesystem files, locks, or barriers and full support for single-process transactions, maintenance verbs, encryption, checksums, `WaitCommit`, and `Snapshot.CloneTo(dstPath)` export to disk.

**REQ-core-commit-seq-and-wait** (behavior): `DB` and `Tx` MUST expose monotonic commit sequence observation and waiting without taxing unwaited single-process commits:
1. `Tx.Seq() uint64` reports the pinned committed `Seq` (`>= 1`, matching `Snapshot.Seq()`) in `View` and `Snapshot.View`, and the batch's candidate commit `Seq` (`baseSeq + 1`, so `1` inside `Create`'s initializer; published iff the batch commits) in `Update` and `UpdateScoped`.
2. `DB.WaitCommit(ctx, afterSeq)` returns `(currentSeq, nil)` immediately whenever the latest committed `Seq > afterSeq` (consulting `<path>.lock` / durable meta under `Options.CrossProcess != nil`), or else blocks until a commit advances `Seq > afterSeq` (`FUTEX_WAIT`/`FUTEX_WAKE` on Linux `CrossProcess`, adaptive poll on other `CrossProcess` platforms, and a lazily allocated channel broadcast when `CrossProcess == nil`), `ctx` cancels (`ctx.Err()`), the barrier fault latch trips (`ErrFaulted`), or `DB.Close` begins (`ErrClosed`), adding zero allocations or atomic operations to single-process commits when `WaitCommit` has never been called.

**REQ-core-recovery** (behavior): Opening an existing store after a crash MUST yield the state of the newest durable commit with no log replay, or fail cleanly without partial open when the open configuration cannot serve the recovered file (such as `MaxSize` below the recovered allocation frontier).

**REQ-core-simulation-seam** (behavior): A deterministic simulation MUST be able to test `pando` unmodified through host-level primitives alone — filesystem crash/tear policies, disk/file I/O faults, space limits, process crash, and virtual time — with zero engine-specific fault or scheduling hooks, observing exact contract outcomes:
1. After a host crash, reopen recovers every `Update` that returned `nil` in `every-commit` sync, and at least the newest `Checkpoint` or `Close` that returned `nil` in `anchored` sync (`REQ-core-recovery`, `REQ-format-crash-model`), advancing further only to complete prefix commits persisted by subset writeback.
2. An `Update`, `Checkpoint`, or `Close` returning `ErrFaulted` is in doubt (either absent or durably adopted at next reopen per `REQ-format-adopted-meta`), whereas any other `Update` error publishes nothing of that closure (`REQ-batch-failure-isolation`, `REQ-batch-publication-failure`).
3. Injected barrier, space, and bitrot faults surface as `ErrFaulted`, `ErrNoSpace` / `ErrMaxSize`, and `ErrCorrupt` respectively (`REQ-format-failed-barrier`, `REQ-reclaim-space-edges`, `REQ-core-corruption-verdict`), and simulated process death releases the advisory store lock (`REQ-core-single-open`).

**REQ-core-offline-copy** (behavior): A byte-for-byte copy of a store file (`<path>` alone, omitting any disposable `<path>.lock` or `.readers-<nonce>` coordination artifacts) taken after all open handles have completed `Close` with `nil` and before the next `Open` MUST open directly to the closed state in single-process, `ReadOnly`, or `CrossProcess` mode; copying a store held open by any live handle is unsupported and requires `Snapshot.CloneTo`.

**REQ-core-clone** (behavior): `Snapshot.CloneTo(path)` MUST write a standalone sparse store file at a non-existent `path` holding the exact state pinned by the snapshot while concurrent writers, readers, and maintenance continue undisturbed:
1. Copy every unit reachable from the pinned state's structural walk (registry, tree node frames, sidecar chains, and overflow runs) verbatim at its original unit ID, re-verifying every frame and run digest or AEAD tag during the read and aborting with `ErrCorrupt` (leaving `path` absent) on any mismatch.
2. Leave unreached units as sparse holes, write a single durable meta slot preserving the pinned `Seq`, `Root`, `HighWater`, and `StoreID` (including the XAES `Salt` when encrypted) with an empty retired-page log (`RPLHead = 0`, `RPLTail = 0`, `RPLHeadSkip = 0`) and the leak-sweep flag set (`REQ-reclaim-drop-lenient`), and install via `REQ-core-create`'s temporary-file, data-barrier, slot-barrier, exclusive-rename, and directory-barrier sequence.
3. Succeed in either source sync mode without advancing or requiring the source's durable anchor, and open (with the same `EncryptionKey` when encrypted) to identical trees, normalized `TreeConfig`s, keys, and values as the pinned snapshot.

**REQ-core-corruption-verdict** (behavior): Every untrusted-byte refusal across open, point/cursor reads, write-path shadow/retire/adopt re-verification, scrub, and sweep MUST wrap `ErrCorrupt` together with `ErrDigest` (a magic-bearing store with no digest-valid meta slot, or a page/extent/meta digest or AEAD authentication mismatch) or `ErrStructure` (an empty or non-magic file, or malformed page/record invariants), obeying three rules:
1. All page and record decoders bound reads strictly within the supplied frame and never panic or fault on arbitrary corrupted bytes.
2. Writers and retiring/relocating walks re-verify every frame and overflow run they shadow, retire, relocate, or adopt — bypassing per-version read and plaintext caches — before any batch can commit.
3. Configuration refusals (`MaxSize` below frontier, unsupported format `Version`, or invalid/missing/mismatched `EncryptionKey` returning `ErrInvalidKey`) refuse the configuration without wrapping `ErrCorrupt`.

**REQ-core-reclaim-safety** (invariant): A unit MUST NOT be overwritten or reallocated while reachable from any live snapshot's meta or from the most recent durable anchor meta.

**REQ-core-tree-structure** (invariant): Every tree MUST be a single-rooted B+tree in which byte-lexicographic descent routes each leaf-resident key to a unique leaf, all leaves reside at uniform depth, branch separators strictly bound their child subtrees, and buffered messages reside only on ancestor branches along their target keys' descent paths.

**REQ-core-write-completeness** (invariant): Every key and value admitted by a tree's configuration MUST be insertable under any arrival order without page-split refusal: any overfull leaf's merged entry set divides into two valid leaves (or three when an interior entry splits a shared-prefix group) at a restart-group count within layout bounds.

**REQ-core-cursor-order** (behavior): `Tree.Cursor` MUST support exact bidirectional byte-lexicographic positioning and iteration (`First`, `Last`, `SeekGE`, strict-predecessor `SeekLT`, `Next`, `Prev`) and logical-key stepping (`NextLogical`, advancing past remaining versions of the current logical key under `SuffixWidth > 0` or one entry when `SuffixWidth == 0`), presenting the newest-wins merged view over interior message buffers and leaves.

**REQ-core-bulk-load** (behavior): `Tree.Load` MUST atomically replace a tree's contents within the write transaction from a strictly ascending `(key, value)` stream — retiring any prior tree pages by structural walk (`REQ-reclaim-drop-tree`), building valid leaves and branches of the tree's declared layouts bottom-up, and failing with `ErrUnsorted` (marking the transaction abort-only) if any yielded key is not strictly greater than its predecessor.

**REQ-core-estimate-span** (behavior): `Tree.EstimateSpan(lo, hi)` MUST return a fractional estimate in `[0, 1]` of the tree's keyspace covered by half-open `[lo, hi)` (`nil` `lo` unbounded below, `nil` `hi` unbounded above) from interior branch fanout divergence (and leaf restart-group position when both bounds fall in one leaf) without decoding leaf entries: returning `(0, nil)` on an empty tree or when `lo >= hi` (`hi != nil`), `(1, nil)` on `[nil, nil)` over a non-empty tree after verifying its root page, preserving monotonicity with respect to range inclusion on a fixed snapshot, and returning `ErrCorrupt` if any probed page fails verification.

**REQ-core-suffix-scan** (behavior): `Cursor.SetSuffixBounds(min, max)` MUST restrict all cursor positioning and stepping (`First`, `Last`, `SeekGE`, `SeekLT`, `Next`, `Prev`, `NextLogical`) to entries with `len(key) >= SuffixWidth` whose trailing `SuffixWidth`-byte suffix lies within inclusive `[min, max]` (`nil` `min` unbounded below, `nil` `max` unbounded above; both `nil` clearing the filter on any tree; `min > max` producing an empty scan), skipping disjoint interior subtrees and leaves via `REQ-format-suffix-bounds` and failing (invalidating the cursor) if either bound is non-nil when `SuffixWidth == 0` or `len(bound) != SuffixWidth`.

**REQ-core-tree-enumeration** (behavior): `Tx.Trees(lo, hi)` MUST enumerate tree names in half-open `[lo, hi)` in ascending byte order from the transaction's own state — reflecting committed state plus the transaction's own uncommitted creates and drops — across `View`, `Snapshot.View`, `Update`, and `UpdateScoped`.

**REQ-core-key-neutrality** (invariant): The engine MUST NOT interpret key bytes beyond byte-lexicographic order and the tree's declared `SuffixWidth`.

**REQ-core-no-merge** (structural): The public API MUST NOT expose user-defined read-modify-write merge operators or read-time value-combination callbacks.

## Non-goals

- **Concurrent multi-process writers or network filesystems:** `pando` enforces zero-tax single-process exclusive ownership by default (`REQ-core-single-open`) and supports local-filesystem `1 writer + N readers` coordination via `Options.CrossProcess` (`REQ-core-cross-process`); multi-process writers serialize at batch commit rather than sharing in-memory write buffers, and network filesystems without coherent `MAP_SHARED` and advisory file locks are unsupported.
- **Unbatched high-QPS tiny fsync commits without an external WAL:** standalone `every-commit` shadow paging pays two barriers per commit batch; sustained high-rate single-row OLTP durability composes `anchored` mode with an external WAL.
- **Engine-managed secondary indexes:** consumers maintain secondary and search indexes atomically across multiple named trees in one commit.

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Data structure | COW B+tree with optional per-tree B-epsilon buffered interior nodes | Unbuffered trees pay zero read merge tax; buffered branches absorb scattered small-write fan-out |
| Allocation unit | Fixed `4096 B` (`4 KiB`), per-tree `NodeSizeExp` `0..4` (`4..64 KiB`) | Matches OS/SSD 4 KiB page atomicity with zero sub-block read-modify-write cohort tax |
| Durability | Shadow paging over two 4 KiB-disjoint meta slots (`every-commit` or `anchored`) | Instant recovery with zero WAL replay inside `pando` |
| Read path | Read-only mmap, borrowed value slices, prefix-compressed restart groups | Zero-allocation hot read path |
| Write path | Slab buffers flushed via `pwrite`, plus Linux `mprotect` map-write windows for fresh runs | Committed and recovery-anchored units remain read-only in the map at all times |
| Cross-process mode | Opt-in `<path>.lock` (`StoreID`, kernel-locked reader slots, `ShrinkSeq`, 1-word `CommittedSeq` doorbell) | Full `1 writer + N readers` + crash reaping with `0.0%` cost when `CrossProcess == nil` |
| Checksums | 8-byte XXH3-64 page and overflow digests, enabled by default, verified once per page version | Detects silent storage corruption without per-read hashing overhead |
| Encryption-at-rest | Optional store-level C2SP `XAES-256-GCM` (`github.com/greatliontech/xaes`), slab-only writes, immutable plaintext cache | Zero plaintext in `MAP_SHARED` or OS page cache, `0.0%` tax when disabled |
