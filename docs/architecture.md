# Architecture and Design Decisions

`pando` is an embedded, multi-tree ordered key-value storage engine in pure Go. Formal behavioral contracts, wire layouts, and invariants live in [`docs/specs/overview.md`](specs/overview.md). This document explains the main architectural choices behind `pando`, the workloads they optimize for, and why common alternatives were rejected.

## Package Structure

The codebase is organized as a five-package acyclic dependency graph:

- **`internal/file`** (leaf): 96-byte and 152-byte meta-slot codec, dual-slot crash recovery, and C2SP `XAES-256-GCM` encryption primitives with HMAC-SHA256 key commitment.
- **`internal/node`** (leaf): Slotted `4..64 KiB` page codecs — prefix-compressed restart-group leaves, minimal-separator interior branches (plain, segregated, and B-epsilon buffered with sidecar spill pages), per-page 16-byte suffix bounds, inline and overflow extent references, and `xxh3` digests.
- **`internal/pager`** (`-> file, node`): Fixed `4096`-byte allocation-unit shadow-paging allocator, retired-page log (`RPL`), cross-platform OS and anonymous-memory VFS backends, opt-in `<path>.lock` cross-process coordinator, snapshot root pinning, and the immutable plaintext cache for encrypted stores.
- **`internal/tree`** (`-> node`, decoupled from `pager` through `PageReader`/`PageWriter`): Copy-on-write B+tree and B-epsilon mutations, zero-copy bidirectional cursors, suffix-bound subtree skipping, branch-fanout span estimation, bottom-up bulk `Load`, `DeleteRange`, and structural walks (tree drop, lenient drop, reachability, scrub validation, and page relocation).
- **`pando`** (root `-> file, node, pager, tree`): Multi-tree transaction coordinator, group-commit and parallel `UpdateScoped` batcher, catalog cache, handle lifecycle guards, online `Snapshot.CloneTo` backup, and background maintenance scheduler.

Keeping pure byte codecs (`file`, `node`) and tree algorithms (`tree`) decoupled from OS I/O (`pager`) lets each tier use the strongest verification tool for its surface: fuzzing on wire decoders, stateful property tests against in-memory oracles on trees and allocators, and deterministic fault/crash simulation across the full database.

---

## 1. Copy-on-Write Shadow Paging with Dual Meta Slots

### What `pando` does
Reachable pages are never modified in place. Every write batch allocates fresh or reclaimed 4 KiB units for its modified tree pages and updates the persisted tree registry (itself a copy-on-write B+tree). On every durable commit (every write batch by default, or explicit `Checkpoint` and `Close` calls under `Options.Anchored`), the pager flushes data units and writes the new database state into the older of two 4 KiB-disjoint meta slots at the head of the file (Slot A at byte `0`, Slot B at byte `4096`), ordered by two durability barriers so the previous slot remains intact if power fails mid-commit.

### Why
- **Replay-free crash recovery:** Selecting the active committed root reads only two 4 KiB meta pages, validates their outer `xxh3` digests (plus `KeyCheck` and `XAES-256-GCM` AEAD tags when encrypted), and picks the higher valid sequence number with zero WAL replay. Opening the store then verifies the registry B+tree and loads the active unconsumed `RPL` segment chain, keeping recovery independent of historical write volume.
- **Lock-free snapshot isolation:** Because committed pages are immutable until reclaimed, `DB.View` and `DB.Snapshot` pin a root pointer in nanoseconds and never block writers or wait on page latches.
- **True multi-tree atomic commits:** A database can hold dozens of named trees (primary rows, secondary indexes, metadata catalogs) and publish mutations across all of them atomically in a single root swap.

### Why alternatives were rejected
- **Write-ahead log (WAL) + in-place B-tree pages:** In-place page updates require crash-recovery log replay before serving reads, reader/writer page latching (or page copying) to prevent readers from observing half-split nodes, and background checkpointing to bound WAL growth.
- **Log-structured merge-trees (LSM):** LSM engines optimize sustained blind-write ingestion at the cost of multi-level read amplification, bloom-filter memory overhead, expensive multi-way merge iterators on range scans, and background compaction I/O spikes. `pando` targets workloads where predictable point/range read latency and zero-copy value borrows matter as much as write throughput.
- **Internal WAL for tiny per-row `fsync` commits:** Standalone shadow paging pays two sync barriers per durable batch in `every-commit` mode. Applications driving high-rate single-row OLTP commits almost always maintain an application-level log already (such as a Raft log or replication journal). Rather than forcing every consumer to pay a double-WAL tax, `pando` provides `Options.Anchored` so callers with an external log can publish commits in memory at microsecond latency and checkpoint durably in amortized batches.

---

## 2. Per-Tree B+Tree with Optional B-Epsilon Branch Buffers

### What `pando` does
Every tree in a `DB` chooses its own node layout at `CreateTree` time:
- Leaves can be `LeafInterleaved` (key and value stored together for single-touch point lookups) or `LeafSegregated` (keys packed contiguously ahead of values for dense prefix scanning).
- Branches can be `BranchPlain`, `BranchSegregated` (prefix-compressed separators for higher fanout), or `BranchBuffered` (B-epsilon interior nodes reserving page space — plus an optional bounded chain of `SidecarDepth` spill pages — to buffer upsert and delete messages before draining them down to children in batches).

`BufferReservePercent` trades separator fanout for room to batch writes in each buffered branch. It guides bulk loading and separator growth. Splits and deletions can still use the full page, so a packing target never invalidates an existing branch. `SidecarDepth` adds space independently, at the cost of more runs to search. A linked branch drains its entire chain, even with `DrainFullest`.

Buffered cursors search the sorted offsets of each pending run on the descent path. `SeekGE` and `SeekLT` use opposite sides of the same lower bound, so a predecessor masked by a delete can be skipped without restarting at the root. The cursor compares run heads with the leaf stream and observes sibling boundaries before emitting a key. For repeated seeks through the same branch, it can amortize the searches by merging that branch's runs into a cursor-local view. Values stay borrowed from their original pages in either case.

### Why
Real applications rarely have one uniform access pattern across every table and index. Primary tables and configuration catalogs are often read-heavy or append-mostly, while secondary indexes suffer random single-key churn across a large keyspace. Selecting B+tree vs. B-epsilon *per tree* inside one atomic database gives read-heavy trees zero interior merge overhead while write-heavy trees amortize random I/O across buffered flushes.

For a scattered index, compare both layouts over multiple fill and drain cycles with the same keys, leaf layout and node size. Buffering can cut physical writes by combining changes to the same leaves, yet make point reads and the batches that trigger drains slower. Include any conflict reads in the write workload. Compare bytes written per batch and tail latency alongside tree height and live page counts: a freshly loaded index has no pending messages, and a single snapshot can miss most of the drain cost.

### Why alternatives were rejected
- **Mandatory B-epsilon buffering on every tree:** Even an empty interior buffer check and merge cursor setup add overhead to hot point lookups and tight cursor scans. Unbuffered trees in `pando` take a direct B+tree fast path with zero merge machinery.
- **Combining separate B+tree and LSM engines:** Running two engines side by side sacrifices cross-tree atomic commits, unified snapshot isolation, and single-file online backups.

---

## 3. Fixed 4 KiB Allocation Units, Variable `4..64 KiB` Frames, and the Retired-Page Log

### What `pando` does
The file is divided into fixed `4096`-byte allocation units. Each tree independently configures a power-of-two node size from `Node4KiB` (`1` unit) up to `Node64KiB` (`16` contiguous units), and oversized keys or values spill into contiguous multi-unit overflow runs. When a commit shadows or drops pages, their unit runs are recorded in on-disk Retired-Page Log (`RPL`) segments chained from the meta slot. Each `RPL` entry tracks a half-open live interval `[AllocSeq, RetireSeq)` (with `AllocSeq == 0` as the conservative lower bound), and units return to the in-memory free pool once neither the durable recovery anchor nor any pinned reader snapshot falls inside `[AllocSeq, RetireSeq)`. Pages allocated and retired after an older snapshot was pinned can therefore be reused immediately without waiting for that older snapshot to close.

### Why
- **Hardware alignment:** 4 KiB matches OS virtual-memory pages and modern NVMe/SSD atomic block boundaries, avoiding sub-block read-modify-write amplification and torn-sector sibling corruption.
- **Per-tree write-amplification vs. fanout tuning:** Small-entry random-update trees stay compact at 4 KiB frames, while large-key trees or cold analytical indexes can choose 16–64 KiB frames to shrink tree depth and maximize sequential scan bandwidth.
- **Non-recursive reclamation:** Appending retired unit runs sequentially to the open `RPL` tail segment (or peeling a single 4 KiB segment from the batch's free pool or `HighWater` frontier and chaining it via `Prev`) avoids mutating an auxiliary B+tree during commit.

### Why alternatives were rejected
- **Sub-4 KiB allocation blocks:** Packing unrelated small pages into one 4 KiB OS/SSD page creates read-modify-write hazards and complicates crash-safe shadow paging.
- **One global page size per database:** Forces every tree in the store into the same tradeoff between COW write amplification and interior fanout.
- **B+tree-backed free lists:** Storing free-space extents inside a persistent B+tree causes commit-time free-list updates to allocate and retire pages of their own — triggering recursive self-allocation loops and multiplying per-commit page writes.

---

## 4. Read-Only Memory Mapping and Encrypted Plaintext Caching

### What `pando` does
File-backed stores reserve a read-only virtual address range up to `Options.MaxSize` (default 1 TiB, costing only virtual address space: `PROT_READ` `MAP_SHARED` on Unix and `VirtualAlloc2` placeholders backed by `PAGE_READONLY` file views on Windows). Unencrypted `Tree.Get` and `Cursor.Value` calls return slices borrowed directly from that read-only mapping with zero heap allocations. Writes stage in reusable memory slabs flushed via `pwrite` (or transient Linux `mprotect` write windows opened strictly over batch-allocated fresh or reclaimed units unreachable from both the durable recovery anchor and every live snapshot, then restored to `PROT_READ` before commit).

When `Options.EncryptionKey` is configured, every meta slot, node frame, sidecar page, `RPL` segment, and overflow run is encrypted with C2SP `XAES-256-GCM` (authenticated with domain-separated AAD binding the store's 16-byte `StoreID`, the record domain — meta slot, frame, or overflow body — and physical coordinates such as meta slot index and header fields or starting unit ID and unit run length, plus an HMAC-SHA256 key-commitment check). Encrypted reads decrypt into an immutable 16-shard in-memory plaintext cache so repeated reads still return zero-copy borrowed slices without ever writing plaintext to shared file mappings or disk.

### Why
- **Zero-copy read throughput with hardware memory safety:** Borrowing directly from a hardware-protected read-only mapping achieves zero-allocation reads while ensuring that an accidental write into a borrowed slice faults immediately instead of silently corrupting on-disk state.
- **End-to-end authenticated encryption:** Binding physical unit coordinates into AAD prevents an attacker with disk access from transplanting valid encrypted pages from one offset, tree, or store file into another.

### Why alternatives were rejected
- **Permanently writable shared mappings (`MAP_SHARED`):** Any stray slice write in application or library code mutates live file pages directly, and the OS kernel is free to flush dirty mapped pages to disk before a transaction commits (breaking shadow-paging atomicity).
- **Traditional user-space buffer pool:** Copying every read out of pooled page frames (or reference-counting page pins on every `Get` and `Cursor.Next`) adds allocation pressure and atomic contention to hot read loops.

---

## 5. Single-Owner Batch Committer and Parallel Scoped Apply

### What `pando` does
Within a process, one committer goroutine owns the pager and write queue. Concurrent `DB.Update` callers automatically batch together into one commit cycle, sharing a single data-sync and meta-sync barrier pair. When callers declare their write targets via `DB.UpdateScoped(ctx, scope, fn)`, the committer partitions non-overlapping scope components across worker goroutines that execute each component's closures in arrival order and build COW tree mutations in parallel. Because disjoint scope components touch non-overlapping tree sets, folding their resulting tree roots together produces the exact state of strict serial arrival order before publishing one atomic root swap. Any closure that returns an error, panics, or encounters a mid-flight fault rolls back cleanly via savepoint without aborting healthy sibling closures in the same batch.

### Why
- **Zero write-conflict retry loops:** Transactions execute in deterministic arrival order and never fail with optimistic concurrency conflict errors under hot-key contention.
- **Multi-core scaling + group-commit amortization:** Independent trees scale across CPU cores within a batch, while all concurrent callers share one pair of `fdatasync` calls.

### Why alternatives were rejected
- **Optimistic multi-writer MVCC (OCC / SSI):** Allowing arbitrary concurrent writers to speculate against an old snapshot forces conflicting writers to abort at commit time, discarding already-allocated COW pages and pushing retry/backoff complexity onto callers.
- **Cross-process per-tree locking within a single file:** All trees in one store share one unit allocator, one `HighWater` frontier, one `RPL`, and two alternating meta slots. Concurrent page allocation across separate OS processes would require a crash-recoverable shared-memory lease allocator while still serializing on the dual-slot `fdatasync` barrier. Deployments needing parallel multi-process write throughput either shard independent trees across separate `.pando` files or route writes through one process using `UpdateScoped` while peer processes read directly via `Options.CrossProcess`.

---

## 6. Byte-Lexicographic Keys and Declarative Version Suffixes

### What `pando` does
`pando` orders all keys strictly by unsigned byte comparison (`bytes.Compare`) and never invokes user-supplied comparator callbacks. Leaf splits and sorted bulk `Load` unconditionally promote minimal separator keys (`b[:lcp(a, b)+1]`) into interior branches across every tree, keeping branch fanout high.

For MVCC and time-series schemas, a tree may also declare `TreeConfig.SuffixWidth` (`1..65535` trailing bytes, such as 8 bytes holding a big-endian inverted timestamp `^ts` so newer versions sort first). When `SuffixWidth > 0`:
- Leaf splits and bulk `Load` prefer feasible split boundaries between distinct logical keys so trailing version suffixes stay out of promoted branch separators whenever distinct logical prefixes diverge ahead of the suffix (unless a single logical key's versions fill an entire leaf).
- Every leaf and branch header maintains a conservative 16-byte inclusive `(Min[8], Max[8])` suffix range over the leading `min(SuffixWidth, 8)` suffix bytes across its subtree (including B-epsilon sidecar chains), allowing `Cursor.SetSuffixBounds(min, max)` to skip entire subtrees outside a query's window and refine any trailing suffix bytes beyond byte 8 at entry comparison.
- `Cursor.NextLogical()` jumps directly past older versions of the current logical key.

### Why
Storage-level MVCC awareness delivers the performance benefits of native versioned trees (short branch separators, timestamp-pruned scans, fast version skipping, and interior-fanout `EstimateSpan` selectivity estimation) while leaving transaction timestamps, schema encoding, and version-retention policies completely under application control.

### Why alternatives were rejected
- **Custom comparator callbacks:** Prevent inner-loop comparison inlining and create a severe operational foot gun — any subtle change in user comparator behavior across software upgrades silently breaks B+tree search invariants on persisted data.
- **Opinionated engine-owned MVCC timestamps and GC:** Forces non-versioned trees to pay per-key timestamp storage overhead and locks applications into a single clock representation and retention policy.

---

## 7. Explicit File-Locking and Ephemeral Access Modes

### What `pando` does
Aside from pathless in-memory stores (`Options.Memory`, backed by anonymous virtual memory with zero filesystem state), opening a file-backed store selects one of three mutually exclusive OS-locked modes:
1. **Single-process (default):** Acquires a non-blocking exclusive OS lock on `<path>`. Creates zero sidecar files and performs zero cross-process synchronization on reads or writes.
2. **Read-only (`Options.ReadOnly`):** Opens `<path>` read-only under a shared OS lock with zero writes, truncations, syncs, or sidecar files. Multiple `ReadOnly` handles can share a quiescent store simultaneously, including `0444` files inside `0555` read-only directories or container mounts.
3. **Cross-process (`Options.CrossProcess`):** Holds a shared OS lock on `<path>` (requiring `every-commit` durability) and coordinates symmetric local multi-process peers through a disposable `<path>.lock` sidecar. Up to `MaxReaders` concurrent `View`/`Snapshot` readers acquire OS-locked reader slots (automatically reaped by the kernel if a reader process crashes), any peer can execute write batches (serialized one active write batch at a time across processes), and `DB.WaitCommit` wakes followers via Linux `futex` (or adaptive polling on other platforms).

### Why
Embedded single-process applications — the most common Go deployment model — pay zero coordination overhead and leave only a single clean file on disk. Read-only inspection and backup verification work on genuinely immutable media. Multi-process deployments opt into `<path>.lock` explicitly when they need live cross-process readers and writers.

### Why alternatives were rejected
- **Mandatory shared-memory `.lock` sidecar on every open:** Breaks opening databases on read-only filesystems or `0555` directories (forcing callers toward unsafe lock-bypass flags that risk corruption if a writer actually exists) and adds lock-table syscall and atomic overhead to single-process applications that never share the file.
