# Snapshots, reclamation, and maintenance

This spec defines snapshot pinning, sync modes, the durable retired-page log (RPL), targeted and FIFO unit reuse, tree/range retirement, and online maintenance (`SweepLeaked`, `Scrub`, `CompactStep`, `DefragStep`, and the background loop). All storage accounting is denominated in fixed `4096`-byte (`4 KiB`) units (`file-format.md`, `REQ-format-units`).

## Terminology

**retired page** (term): a unit run referenced by a commit's predecessor state and unreferenced by the new state published at commit sequence `RetireSeq`.

**anchor** (term): the `Seq` of the most recent meta slot whose data pages and slot bytes have both completed their durability barriers.

**live snapshot** (term): a `Snapshot` or `View` pin held on a committed `Seq` from pin acquisition completion until release (including active reader-slot `Seq`s in `<path>.lock` when `Options.CrossProcess != nil`).

**reclaim floor** (term): `min(anchor, min(live snapshots' seqs))`, equal to `anchor` when no live snapshots exist.

**conservative unknown** (term): `AllocSeq == 0` in an RPL entry, treating the run as allocated before every sequence (`[0, RetireSeq)`), which reduces `REQ-reclaim-interval` to `RetireSeq <= reclaim floor`.

**established-safe empty interval** (term): `AllocSeq == RetireSeq` in an RPL entry, denoting units allocated and retired within the same batch before any committed state referenced them, eligible for immediate reuse under any snapshot pin.

**live interval** (term): `[AllocSeq, RetireSeq)` — the exact half-open commit-sequence interval of states referencing a retired run under copy-on-write.

**retired-page log (RPL)** (term): the backward-linked chain of 4 KiB segment units (`0x08`) from `Meta.RPLTail` back to `Meta.RPLHead` recording retired unit runs in non-decreasing `RetireSeq` order.

**segment** (term): one 1-unit (`4096`-byte) RPL page holding up to `145` fixed 28-byte entries plus a `Prev` link toward `RPLHead`.

**open tail** (term): `RPLTail`, extended by copy-on-write replacement until full, whereas all older segments toward `RPLHead` are **sealed** and immutable.

**quarantine** (term): recovery truncation of the RPL chain at the first corrupt segment, preserving store availability while leaving truncated units to `SweepLeaked`.

## Requirements

**REQ-reclaim-interval** (invariant): A retired unit run MUST NOT be reused while its live interval `[AllocSeq, RetireSeq)` contains `anchor` or any live snapshot's `Seq` (with `AllocSeq == 0` treated as `[0, RetireSeq)`, requiring `RetireSeq <= reclaim floor`).

**REQ-reclaim-pin** (invariant): Snapshot acquisition MUST participate in a single sequentially consistent total order with commit publication and floor scans (pin-then-revalidate, retrying if `committed` advanced) so no floor scan can overlook a pin covering the acquired state.

**REQ-reclaim-pin-release** (behavior): Every snapshot pin acquired by `DB.View` MUST be released on every exit path of the closure — normal return, panic, or `runtime.Goexit` — so closure reads never leak retention pins.

**REQ-reclaim-anchor** (invariant): The durable `anchor` MUST advance only after both barriers succeed in order: first the data barrier covering all units reachable from the state, then the barrier covering the meta-slot write.

**REQ-reclaim-sync-modes** (behavior): `Open` and `Create` MUST support two sync modes (using `fdatasync` on Linux, `F_FULLFSYNC` on macOS unless `Options.NoFullFsync` selects `fsync`, `fsync` on FreeBSD, and `FlushFileBuffers` on Windows as the durability barrier):
1. **every-commit** (default, and mandatory when `Options.CrossProcess != nil`): every non-empty commit runs the data barrier, writes the alternating meta slot, and runs the slot barrier before returning, keeping `anchor == committed Seq`.
2. **anchored** (`Options.Anchored == true`; rejected when `Options.CrossProcess != nil`): commits publish in memory without barriers or meta-slot writes, while explicit `Checkpoint` and `Close` run the data barrier, write the alternating meta slot for the newest committed state, and run the slot barrier to advance `anchor`; crashes recover to `anchor` with bounded loss of un-checkpointed commits and zero structural corruption.

**REQ-reclaim-log** (wire): Every commit retiring units MUST record them in 1-unit (`4096`-byte) RPL segment pages (`Type = 0x08`) before composing its meta state — storing entries in non-decreasing `RetireSeq` order from `RPLHead` to `RPLTail` (ordinary entries carrying `Count` bit `31 == 0`, `Count >= 1`, and oldest `AllocSeq` or `0`; consumed markers carrying `Count` bit `31 == 1` over non-zero target unit count and `AllocSeq < RetireSeq` naming the target's `RetireSeq`), never rewriting sealed segments, and extending `RPLTail` by shadowing the open tail (retiring its old unit) or sealing a full tail without rewriting it and linking a fresh tail via `Prev`:

| offset | field | meaning |
|---|---|---|
| `0` | `Type` `u8` | `0x08` |
| `1:2` | reserved | `0` |
| `2:4` | `Count` `u16` | entry count in this segment (`>= 1`) |
| `4:8` | reserved | `0` |
| `8:16` | `Prev` `u64` | previous segment toward `RPLHead` (`0` at head) |
| `16 : 16+28*Count` | entries | 28-byte records (`RetireSeq u64, First u64, Count u32, AllocSeq u64`) |

**REQ-reclaim-targeted** (invariant): When FIFO consumption stops at the per-commit blocked-entry relocation budget without satisfying a contiguous multi-unit demand, the allocator MAY perform a targeted take of the lowest-`First` eligible, unsuppressed listed entry beyond the stop that contains a servable subrange (respecting active defrag-window bars unless exempt under `REQ-maint-compact`):
1. The target entry is pulled whole into the batch pool, unallocated remainder units are re-listed under the consuming commit's `Seq` as established-safe (`AllocSeq == RetireSeq`), and a consumed marker `(RetireSeq = commitSeq, First = target.First, Count = bit31 | target.Count, AllocSeq = target.RetireSeq)` is recorded immediately in batch-savepoint state (restored on closure rollback) and persisted in the commit's tail segment.
2. Consumed markers list zero pages, suppress their matching `(targetRetireSeq, First, Count)` entry across all reuse, backlog, peel, and sweep walks, advance past the FIFO cursor at zero budget cost, and may be omitted on open-tail rebuild once the durable cursor has passed their target.

**REQ-reclaim-consume** (invariant): Except for marker-recorded targeted takes (`REQ-reclaim-targeted`), RPL reuse MUST advance in FIFO order from `(RPLHead, RPLHeadSkip)` with full per-commit conservation:
1. Eligible entries (`REQ-reclaim-interval`) enter the free pool and any unallocated remainder units re-retire at the consuming commit's `Seq` (`AllocSeq == RetireSeq`).
2. Blocked entries (bounded by a fixed per-commit relocation budget; stopping early when the budget or `anchor` ceiling is reached) cycle to the tail preserving their original `AllocSeq` (or `AllocSeq = commitSeq` if already established-safe `AllocSeq >= RetireSeq`).
3. Fully consumed head segments retire their segment unit and advance `RPLHead`, resetting `(RPLHead, RPLTail, RPLHeadSkip)` to `0` iff the final segment unit is itself consumed by the commit.

**REQ-reclaim-backlog** (behavior): `Stats` MUST report `ReclaimBacklogUnits` (all units listed at or after the RPL cursor and not suppressed by markers at the newest published state, including pin-blocked runs), `FrontierUnits` (`HighWater`), and `MaxSizeUnits` (`MaxSize / 4096`).

**REQ-reclaim-space-edges** (behavior): Space exhaustion MUST return typed errors rather than `ErrCorrupt`: filesystem `ENOSPC` during `Create`, `Open`, slab `pwrite`, or data barrier returns `ErrNoSpace` (falling back from map-write windows to slabs on `fallocate` refusal, and disabling windows automatically on copy-on-write filesystems or when `WriteWindows` policy disables them); exceeding `MaxSize` returns `ErrMaxSize` (or refuses `Create`/`Open` when the frontier exceeds `MaxSize`); neither latches the store unless encountered on a meta-slot write or barrier (`ErrFaulted` wrapping the space error).

**REQ-reclaim-reuse-count** (behavior): `Stats.ReusedUnits` MUST count only RPL units actually served to allocations during the current open, excluding pulled run remainders flushed back to the RPL.

**REQ-reclaim-alloc-tracking** (behavior): While any lagging snapshot pin (`pinSeq < anchor`) is live, the engine MUST record per-unit allocation sequences in memory and stamp the oldest `AllocSeq` across each retired run into its RPL entry (stamping `AllocSeq == RetireSeq` on same-batch unused run remainders, `0` on units allocated outside the current tracking window or discarded by rollback, and preserving existing `AllocSeq` across blocked-entry FIFO cycling).

**REQ-reclaim-conservation** (invariant): At every durable state, every unit below `HighWater` outside the 2-unit meta region MUST be partitioned without overlap or omission into: reachable from `Root`, part of the live RPL segment chain, listed at or after `(RPLHead, RPLHeadSkip)` without a matching consumed marker, or leaked/quarantined awaiting `SweepLeaked` (until released above a lowered `HighWater` per `REQ-maint-release`).

**REQ-reclaim-quarantine** (behavior): Corrupt RPL segments encountered during `Open` or cross-process write synchronization MUST NOT fail store open or write adoption: recovery validates segments from `RPLTail` toward `RPLHead`, truncates at the first invalid segment, increments `Stats.Quarantined` (retaining it across subsequent peer syncs until settled by `SweepLeaked`), publishes the truncated chain on the next commit, and leaves orphaned units to `SweepLeaked`.

**REQ-reclaim-close-drain** (behavior): `DB.Close` MUST immediately reject new `View` and `Snapshot` acquisitions with `ErrClosed` while waiting for all in-flight pins to release before unmapping the store file so live borrowed slices (`REQ-core-zero-copy`) never fault.

**REQ-reclaim-drop-tree** (behavior): `Tx.DropTree` MUST remove the tree's registry record and retire every unit run reachable through its `page linkage` (`file-format.md`) by structural walk in time proportional to node/sidecar pages plus overflow-bearing leaf headers (`REQ-format-leaf-extent-count`), re-verifying every frame it reads pointers from and aborting with `ErrCorrupt` (retiring nothing) on any verification failure.

**REQ-reclaim-drop-lenient** (behavior): `Tx.DropTreeLenient` MUST remove the tree's registry record and retire every verified reachable run once while skipping (never retiring or descending beneath) unreadable, corrupt, duplicate-cycle, or depth-exceeded frames/extents, reporting skipped faults and unit counts in `DropReport` and `Stats.SkippedUnits`, setting `Meta.Flags` bit `1` when any fault occurred, and keeping the background sweep armed until `SweepLeaked` completes over acquirable states none of which precedes the drop's commit.

**REQ-reclaim-range-delete** (behavior): `Tree.DeleteRange(lo, hi)` MUST remove all keys in `[lo, hi)` (discarding buffered messages in range), retiring interior subtrees and their `page linkage` wholesale without per-key deletion and rewriting only the two boundary paths while preserving all B+tree structure, extent-conservation, and suffix-bounds invariants.

## Maintenance

**REQ-maint-sweep** (behavior): `DB.SweepLeaked(ctx)` MUST mark every unit in the meta region, live RPL chain, unsuppressed RPL entries, and every unit run reachable via registry and tree `page linkage` across all acquirable states (current committed state, `anchor`, and all live snapshots) — re-verifying every frame read and aborting with `ErrCorrupt` on any fault, and honoring `ctx` cancellation before execution and during the read-only mark walk with zero side effects — then re-enter the unmarked complement below `HighWater` into the RPL, clearing `Quarantined` once no acquirable state precedes the newest quarantined RPL state and settling `SkippedUnits` / `Meta.Flags` bit `1` once no acquirable state precedes the lenient drop.

**REQ-maint-scrub** (behavior): `DB.Scrub(ctx)` MUST re-verify the stored digest and structural validity of every frame and overflow run reachable via `page linkage` from a pinned snapshot (charging full unit runs to scrub counters) without mutating state: if a non-root registry page or tree page fails verification, `Scrub` records the fault in `ScrubReport.Faults` and continues across sibling pages, returning both the complete `ScrubReport` and a non-nil error wrapping `ErrCorrupt` whenever `len(Faults) > 0` (and failing early without descending beneath a corrupt registry root); on `ctx` cancellation (under `ErrClosed`/`ErrFaulted` precedence), `Scrub` stops promptly and returns the partial `ScrubReport` together with `ctx.Err()` without adding `ctx.Err()` to `Faults` or wrapping `ErrCorrupt`.

**REQ-maint-compact** (behavior): `DB.CompactStep(ctx, budget)` MUST relocate live node and overflow runs at or above a target unit boundary into free space strictly below that boundary by ordinary COW rewrites (re-verifying every copied frame and aborting on `ErrCorrupt`, and honoring `ctx` before the relocation transaction and follow-up checkpoint begin), charging whole unit runs against the caller's unit budget while admitting at most one single item larger than the entire budget from already-pooled space so oversized runs cannot permanently pin `HighWater`.

**REQ-maint-defrag** (behavior): `DB.DefragStep(ctx, budget)` MUST convert fragmented free space into contiguous runs through an incremental multi-slice circuit that honors `ctx` before the defragmentation transaction and follow-up checkpoint begin, bars ordinary, defrag, and RPL-segment allocations (exempting `CompactStep` below-bound placement) from selected unit windows, relocates live window content via `REQ-maint-compact` machinery, packs defrag destinations into smallest-fitting servable subranges to preserve prior packs, unifies verified wholly-reclaimable windows into coalesced RPL runs at circuit completion, and safely degrades or abandons on crash, pin arrival, or wedge bounds without violating conservation.

**REQ-maint-loop** (behavior): When enabled, the background maintenance loop MUST schedule leak sweeps (on non-zero `Quarantined`, `SkippedUnits`, or open leak flag), frontier release (`CompactStep`), and window packing (`DefragStep`) by objective progress — throttling idle release and routine pack starts to the bootstrap cadence while advancing in-flight pack slices every tick, edge-arming bounded acceleration only on open or lagging-pin release while progress continues (always running the tick's initial step pair and yielding any additional accelerated pairs within that tick without consuming remaining acceleration quota whenever `WritePressure().Backlog > 0` per `REQ-batch-write-pressure`), canceling in-flight ticks on shutdown without counting shutdown cancellation as a failure, and leaving explicit maintenance calls unaffected.

**REQ-maint-loop-failure** (behavior): Background loop errors MUST increment `Stats.MaintErrors`, backing off corruption refusals on background sweep, compact, or defrag steps to the bootstrap cadence rather than retrying every tick.

**REQ-maint-release** (behavior): When all units in `[boundary, HighWater)` are free and held unallocated at commit, the engine MAY lower `HighWater` to `boundary` and truncate the backing file once a meta slot naming `HighWater <= boundary` is durable (`every-commit` immediately; `anchored` at the next `Checkpoint` or `Close`).

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Epoch identity | Commit `Seq` | Single total order shared across commits, snapshots, and RPL intervals |
| RPL growth | Copy-on-write tail replacement + immutable sealed 4 KiB segments | Torn segment writes never corrupt fallback chains |
| Targeted reuse | Append-only bit-31 consumed markers in consuming tail | Serves multi-unit node/extent runs past pin-blocked FIFO heads while keeping meta cursor 12 bytes |
| Pin accounting | Striped sequentially consistent counters + pin-then-revalidate | Eliminates shared cache-line contention under high-QPS short `View`s |
