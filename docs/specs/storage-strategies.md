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

**REQ-strat-buffer-reserve** (behavior): The per-tree `BufferReservePercent` policy MUST obey these rules:
1. Accept multiples of five from `0` through `95` for buffered branches, independently of fence, drain policy and sidecar depth, and reject other values or a nonzero reserve on other branches.
2. When packing a sorted load or adding a separator in place or by re-encoding, leave a free gap of at least `floor(node size × BufferReservePercent / 100)` bytes before buffer bookkeeping, starting another page or splitting when necessary. The first two separators always have the full physical capacity. Zero uses all available separator capacity.
3. Use physical capacity alone for split feasibility, rebuilding a surviving subset, reading and validating a page.

## Configuration axes and workload shapes

| Axis | Shipped values |
|---|---|
| Version suffix | `SuffixWidth` `0..65535` bytes (`0` = unversioned; `> 0` maintains 16-byte page suffix bounds) |
| Leaf encoding | `LeafInterleaved` (`0x01`), `LeafSegregated` (`0x02`) + `GroupTarget` |
| Branch encoding | `BranchPlain` (`0x03`), `BranchSegregated` (`0x04`), `BranchBuffered` (`0x05`) |
| Write amortizer | Off, or `BranchBuffered` with optional prefix fence (`BufferFence`), `BufferReservePercent` `0..95` in steps of five, `DrainFull` / `DrainFullest`, and `SidecarDepth` `0..255` |
| Node geometry | `TreeConfig.NodeSize` (`Node4KiB..Node64KiB`, persisted as `NodeSizeExp` `0..4`: `4, 8, 16, 32, or 64 KiB` nodes over fixed `4 KiB` units) |

Declared consumer workload shapes:
- **`point-versioned`:** scattered logical keys with trailing version suffixes (`SuffixWidth > 0`), newest-version point reads, and logical-key collapse scans (MVCC primary row trees — unbuffered B+tree).
- **`scattered-tiny`:** high-entropy small entries (`20–80 B`) under heavy insert/delete fan-out (secondary and search index trees — `BranchBuffered` with sidecar chains).
- **`scattered-ordered`:** high-entropy zero-suffix keys with strict-predecessor (`SeekLT`) and successor (`SeekGE`) probes and zero-copy value borrows (DNSSEC NSEC3 trees).
- **`append-ordered`:** right-edge sequential key arrivals with forward cursor scans (IXFR changelogs, monotonic logs).
- **`read-hot`:** read-dominated trees with localized batch updates and zero-allocation borrowed `View` reads (DNS RRset trees).
- **`small-hot`:** shallow (`height <= 2`) metadata/catalog trees (`Plain` branches + `Interleaved` leaves).

## Per-shape floor summary

Count node frames of size `P` for one tree within one update closure. Separate closures in the same commit batch can copy the same node again to preserve independent rollback. Charge overflow runs, registry updates, retired-page log segments and meta-slot writes separately when comparing with physical bytes written (`REQ-format-unit-attribution`, `REQ-reclaim-sync-modes`). Allocation counts accumulate across commits; live space counts only the frames reachable in the chosen snapshot.

- **Unbuffered scattered writes (`point-versioned`):** updating inline values in `k` distinct committed leaves without changing the tree shape requires `k` replacement leaves and one copy of each distinct ancestor. At a level with `N` nodes, `min(k, N)` is an upper bound on the number of such ancestors; updates sharing a parent pay for it once.
- **Buffered scattered writes (`scattered-tiny`):** writes that fit in the committed root's free message window need just one replacement root. Measure sustained cost across fill and drain cycles: a linked branch can hold up to `W + d·S` fixed-size messages when `W` fit beside its separators and bookkeeping, `S` fit per sidecar and `d` is the depth limit. Whole-run spill fit can reduce that capacity. Increasing the reserve trades fanout for a larger window; increasing depth permits more runs to search. A linked chain drains in full even under `DrainFullest`.
- **Sorted `Load` (`REQ-core-bulk-load`):** building `L` leaves and `B` branches bottom-up requires at least `P·(L + B)` bytes of new tree frames. Relative to the encoded leaf payload, the ratio is `(1 + B/L) / fill` for a nonempty tree, where `fill` is the fraction of leaf frame bytes occupied by that payload. `Bulk` allocations also include unused frames retired at the end of the last allocation run.
- **Right-edge append (`append-ordered`):** extending the last leaf of an unbuffered tree copies the committed rightmost path even when no split is needed. Appends within one closure can share those copies.
- **Hot reads (`read-hot`, `scattered-ordered`, `point-versioned`, `small-hot`):** a fresh root-to-leaf descent visits one frame per level. A buffered lookup can finish above the leaf or additionally visit sidecars. Warm inline reads target zero heap allocations and borrow values without copying (`REQ-core-zero-copy`).

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Strategy scope | Per-tree in the 16-byte registry record | Versioned data, B-epsilon indexes, and zero-suffix DNS trees coexist in one store |
| Single structure family | Copy-on-write B+tree + optional B-epsilon interior buffers | Avoids running a second compaction/WAL engine while cutting scattered index write-amp |
| Single amortizer | At most one per tree | Prevents arrival-order inversions between competing durable buffers |
