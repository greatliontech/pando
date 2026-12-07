# Per-tree storage strategies

This spec defines the contract for per-tree storage strategies, the configuration axes persisted per tree, the consumer workload shapes, and the first-principles cost floors against which strategy choices are judged.

## Terminology

**storage strategy** (term): the complete per-tree layout and write-amortization configuration (`SuffixWidth`, `GroupTarget`, `LeafType`, `BranchType`, `Policy`, `SpillDepth`, `NodeSizeExp`) bound at tree creation and persisted in the tree's 16-byte registry record (`REQ-format-registry-record`).

**shape** (term): a named statistical workload contract (key entropy, entry size, version suffix discipline, arrival order, read mix) declared by a consumer for a tree.

**write-path amortizer** (term): an in-tree durable write buffer batching scattered small mutations into fewer leaf copy-on-writes — implemented by buffered segregated branches (`0x05`) and optional sidecar chains (`0x07`).

**floor** (term): the first-principles lower bound on write, read, or space cost for a workload shape under copy-on-write pages, single root swap, and group commit.

**distance-from-floor** (term): the ratio of measured physical cost to a shape's theoretical floor.

## Strategy seam checklist

Every tree strategy operates under one unified durability and reclamation plane:
- **Copy-on-write (`REQ-core-cow`):** committed pages are never mutated in place.
- **Single atomic publication (`REQ-core-commit-atomic`, `REQ-core-commit-order`):** strategies publish exclusively through the database's registry root swap.
- **Snapshot isolation (`REQ-core-snapshot-isolation`):** strategy pages are retained by root pinning until unreachable across all acquirable states.
- **Replay-free recovery (`REQ-core-recovery`):** the newest durable meta slot denotes a complete state with zero sidecar logs or open-time repair.
- **Conservation on unlink (`REQ-reclaim-drop-tree`, `REQ-reclaim-range-delete`, `REQ-reclaim-conservation`):** every unreferenced unit run is retired into the RPL.
- **Walk completeness and persisted configuration (`REQ-strat-walk-complete`, `REQ-strat-registry-config`).**

## Requirements

**REQ-strat-walk-complete** (invariant): Every unit run linked by a tree's strategy through `page linkage` (`file-format.md`) MUST be enumerated as its full unit run (`First`, `Units`) by every structural walk — `SweepLeaked`, `Scrub`, `CloneTo`, `DropTree` / `DropTreeLenient`, `DeleteRange`, and `CompactStep` / `DefragStep` relocation.

**REQ-strat-registry-config** (invariant): Every per-tree strategy axis (`SuffixWidth`, `GroupTarget`, `LeafType`, `BranchType`, `Policy`, `SpillDepth`, `NodeSizeExp`) MUST be persisted in the tree's 16-byte registry record at creation, honored from that record alone on `Open`, and returned in normalized persisted form by `Tree.Config()`.

**REQ-strat-amortizer-exclusive** (structural): A tree MUST configure at most one write-path amortizer; buffered message runs exist only when `BranchType` selects `0x05`, and no second durable reorder buffer may coexist on the same tree.

## Configuration axes and workload shapes

| Axis | Shipped values |
|---|---|
| Version suffix | `SuffixWidth` `0..65535` bytes (`0` = unversioned; `> 0` maintains 16-byte page suffix bounds) |
| Leaf encoding | `LeafInterleaved` (`0x01`), `LeafSegregated` (`0x02`) + `GroupTarget` |
| Branch encoding | `BranchPlain` (`0x03`), `BranchSegregated` (`0x04`), `BranchBuffered` (`0x05`) |
| Write amortizer | Off, or `BranchBuffered` with optional prefix fence (`BufferFence`), `DrainFull` / `DrainFullest`, and `SidecarDepth` `0..255` |
| Node geometry | `TreeConfig.NodeSize` (`Node4KiB..Node64KiB`, persisted as `NodeSizeExp` `0..4`: `4, 8, 16, 32, or 64 KiB` nodes over fixed `4 KiB` units) |

Declared consumer workload shapes:
- **`point-versioned`:** scattered logical keys with trailing version suffixes (`SuffixWidth > 0`), newest-version point reads, and logical-key collapse scans (`protodb` primary row trees — unbuffered B+tree).
- **`scattered-tiny`:** high-entropy small entries (`20–80 B`) under heavy insert/delete fan-out (`protodb` secondary and search index trees — `BranchBuffered` with sidecar chains).
- **`scattered-ordered`:** high-entropy zero-suffix keys with strict-predecessor (`SeekLT`) and successor (`SeekGE`) probes and zero-copy value borrows (`mindns` NSEC3 trees).
- **`append-ordered`:** right-edge sequential key arrivals with forward cursor scans (`mindns` IXFR changelogs, monotonic logs).
- **`read-hot`:** read-dominated trees with localized batch updates and zero-allocation borrowed `View` reads (`mindns` RRset trees).
- **`small-hot`:** shallow (`height <= 2`) metadata/catalog trees (`Plain` branches + `Interleaved` leaves).

Sorted bulk `Load` (`REQ-core-bulk-load`) builds any shape bottom-up at `~1.04×` leaf+branch write-amplification floor before serving normal reads and writes.

## Per-shape floor summary

With node size `P`, mean encoded entry size `s`, leaf fill `fill`, branch fanout `F`, height `h`, buffer window `W`, and sidecar depth `d`:
- **Unbuffered scattered writes (`scattered-tiny`, `point-versioned`):** `k` distinct leaves touched in one commit batch pay `k` leaf COWs plus `Σ_{j>=1} min(k, L/F^j)` shared interior COWs (`~P/s` leaf write amplification when `k << L`).
- **Buffered scattered writes (`BranchBuffered`):** amortizes child COWs across `(1 + d)·W` messages per interior drain (`~4×` lower index page production at `SidecarDepth = 8` before scan-merge diminishing returns).
- **Right-edge append (`append-ordered`) & bulk `Load`:** fills each leaf once along a single right-edge path, approaching `1 / fill`.
- **Hot read floor (`read-hot`, `scattered-ordered`, `point-versioned`):** `h` read-only mmap page touches, `0` heap allocations on warm `View` reads, and `0` value copies (`REQ-core-zero-copy`).

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Strategy scope | Per-tree in the 16-byte registry record | Versioned data, B-epsilon indexes, and zero-suffix DNS trees coexist in one store |
| Single structure family | Copy-on-write B+tree + optional B-epsilon interior buffers | Avoids running a second compaction/WAL engine while cutting scattered index write-amp |
| Single amortizer | At most one per tree | Prevents arrival-order inversions between competing durable buffers |
