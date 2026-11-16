# pando overview

`pando` is a single-process, embedded, ordered key-value storage engine for Go: copy-on-write B+trees — with optional B-epsilon buffered interior nodes per tree — over a memory-mapped file allocated in fixed 4 KiB units with per-tree node sizes (`4..64 KiB`), prefix-compressed restart-group leaves, zero-copy snapshot reads borrowed directly from the map, and shadow-paging durability with no write-ahead log.

`pando` serves two concrete workload families without mutual tax:
- **Authoritative DNS (`mindns`):** read-dominated zero-suffix (`SuffixWidth: 0`) trees storing wire-format values served at zero allocations per read view, every-commit durability, strict-predecessor seeks (`SeekLT`) for DNSSEC NSEC/NSEC3 proving, sorted bulk `Load` for zone transfers (AXFR), structural `DeleteRange` for incremental pruning (IXFR), and `DropTree` for zone removal.
- **Versioned database storage (`protodb`):** multi-version concurrency control over fixed-width trailing version suffixes (`SuffixWidth: 13`), anchored sync durability paired with an external WAL, parallel disjoint-scope batch commits (`UpdateScoped`), fast interior-fanout range cardinality estimation (`EstimateSpan`), per-page suffix-bound subtree skipping (`SetSuffixBounds`), and B-epsilon buffered secondary index trees.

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

**REQ-core-zero-copy** (behavior): Values returned by `Get` and `Cursor.Value` MUST be borrowed slices — backed directly by the memory-mapped store file on unencrypted stores, or by immutable decrypted buffers in the plaintext cache on encrypted stores (`REQ-format-encryption`) — remaining valid until the owning read closure or snapshot closes (or, within a write transaction, until that tree is next mutated).

> Reconstructed prefix-compressed keys are served from a cursor-owned buffer valid until the next cursor movement or closure exit; the zero-copy mmap borrow guarantee applies unconditionally to values.

**REQ-core-single-open** (behavior): Opening or creating a store file MUST acquire an exclusive advisory `flock` lock on the store file itself before reading or writing any byte, hold that lock until `Close` completes or the holding process dies, and refuse with a typed error whenever another open holds the lock or the lock cannot be acquired.

**REQ-core-create** (behavior): `Create` MUST build a new store at a non-existent target path and never overwrite an existing file:
1. Refuse with a typed error before writing anything if the target path already exists, or if the filesystem does not support non-replacing exclusive rename.
2. Create a temporary sibling file (`<dir>/.<name[:min(len,200)]>.create-<random>`), acquire the exclusive store lock (`REQ-core-single-open`) before writing any byte, run the caller's optional initializer as commit `1`, and make commit `1` durable (data barrier, slot A write, slot barrier) regardless of configured sync mode.
3. Install the store at the target path via non-replacing exclusive rename (`EEXIST` if a concurrent creator won) followed by a parent-directory sync barrier; on any initializer, I/O, or rename failure, unlink the temporary file and return the error.
4. Ensure `Open` never creates a file — refusing a missing path with an absent-file error so an `Open` racing `Create` before install observes absence rather than corruption.

**REQ-core-recovery** (behavior): Opening an existing store after a crash MUST yield the state of the newest durable commit with no log replay, or fail cleanly without partial open when the open configuration cannot serve the recovered file (such as `MaxSize` below the recovered allocation frontier).

**REQ-core-simulation-seam** (behavior): A deterministic simulation MUST be able to test `pando` unmodified through host-level primitives alone — filesystem crash/tear policies, disk/file I/O faults, space limits, process crash, and virtual time — with zero engine-specific fault or scheduling hooks, observing exact contract outcomes:
1. After a host crash, reopen recovers every `Update` that returned `nil` in `every-commit` sync, and at least the newest `Checkpoint` or `Close` that returned `nil` in `anchored` sync (`REQ-core-recovery`, `REQ-format-crash-model`), advancing further only to complete prefix commits persisted by subset writeback.
2. An `Update`, `Checkpoint`, or `Close` returning `ErrFaulted` is in doubt (either absent or durably adopted at next reopen per `REQ-format-adopted-meta`), whereas any other `Update` error publishes nothing of that closure (`REQ-batch-failure-isolation`, `REQ-batch-publication-failure`).
3. Injected barrier, space, and bitrot faults surface as `ErrFaulted`, `ErrNoSpace` / `ErrMaxSize`, and `ErrCorrupt` respectively (`REQ-format-failed-barrier`, `REQ-reclaim-space-edges`, `REQ-core-corruption-verdict`), and simulated process death releases the advisory store lock (`REQ-core-single-open`).

**REQ-core-offline-copy** (behavior): A byte-for-byte copy of a store file taken after `Close` returned `nil` and before the next `Open` MUST open directly to the closed state with no sidecar files or lock residue; copying a store held open by a live engine is unsupported and requires `Snapshot.CloneTo`.

**REQ-core-clone** (behavior): `Snapshot.CloneTo(path)` MUST write a standalone sparse store file at a non-existent `path` holding the exact state pinned by the snapshot while concurrent writers, readers, and maintenance continue undisturbed:
1. Copy every unit reachable from the pinned state's structural walk (registry, tree node frames, sidecar chains, and overflow runs) verbatim at its original unit ID, re-verifying every frame and run digest or AEAD tag during the read and aborting with `ErrCorrupt` (leaving `path` absent) on any mismatch.
2. Leave unreached units as sparse holes, write a single durable meta slot preserving the pinned `Seq`, `Root`, `HighWater`, and (when encrypted) store `Salt` with an empty retired-page log (`RPLHead = 0`, `RPLTail = 0`, `RPLHeadSkip = 0`) and the leak-sweep flag set (`REQ-reclaim-drop-lenient`), and install via `REQ-core-create`'s temporary-file, data-barrier, slot-barrier, exclusive-rename, and directory-barrier sequence.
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

- **Multi-process shared access:** `pando` enforces single-process ownership via `flock` (`REQ-core-single-open`) to keep snapshot accounting and page caches in-process.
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
| Checksums | 8-byte XXH3-64 page and overflow digests, enabled by default, verified once per page version | Detects silent storage corruption without per-read hashing overhead |
| Encryption-at-rest | Optional store-level C2SP `XAES-256-GCM` (`crypto/aes` + `crypto/cipher`), slab-only writes, immutable plaintext cache | Zero plaintext in `MAP_SHARED` or OS page cache, zero third-party crypto deps, `0.0%` tax when disabled |
