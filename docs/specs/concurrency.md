# Write concurrency and the batch contract

This spec defines the observable semantics of `Update`, `UpdateContext`, `UpdateScoped`, `UpdateScopedContext`, `Checkpoint`, `CheckpointContext`, write-pressure telemetry, and transaction handle lifetimes. Root commit atomicity, total commit order, and snapshot isolation are governed by `overview.md`.

## Terminology

**update closure** (term): the callback passed to `Update`, `UpdateContext`, `UpdateScoped`, or `UpdateScopedContext`, executing one transaction's reads and writes against the engine.

**batch** (term): the group of queued update closures collected into a single commit publication and made visible together in one root swap.

**arrival order** (term): the strict FIFO order in which update closures enter the write queue — the serial execution order every batch publication must match.

**write scope** (term): the declared set of tree names an `UpdateScoped` or `UpdateScopedContext` closure may mutate. An undeclared scope (`Update`, `UpdateContext`) covers all trees; an explicit empty slice (`[]string{}`) is a read-only scope that intersects no writer.

## Requirements

**REQ-batch-serial-equivalence** (invariant): The database state published by any batch MUST equal the state produced by executing its successful closures sequentially one at a time in arrival order, regardless of internal parallel scope scheduling.

**REQ-batch-exactly-once** (invariant): Each update closure MUST be invoked at most once — and never invoked when admission or pre-execution cancellation refuses it before execution (`ErrClosed` on shutdown, `ErrFaulted` under the barrier fault latch, `ErrReadOnly` on a read-only handle, or `ctx.Err()` when an `UpdateContext` or `UpdateScopedContext` context cancels prior to execution) — while reporting the batch's actual outcome once closure execution has begun regardless of subsequent context cancellation.

**REQ-batch-failure-isolation** (invariant): A closure that returns a non-nil error, panics, or triggers a poisoned transaction error MUST roll back completely — leaving zero effect on published state, sibling closures in the same batch, or later batches — and re-raise any panic to the caller after rollback.

**REQ-batch-publication-failure** (behavior): When batch commit or parallel-scope registry fold fails, every closure in the batch MUST fail (closures that already failed keep their own error; closures whose body returned `nil` receive the publication error) and nothing from the batch may be published, allocated, or retired; only slot-write or barrier failures engage the `ErrFaulted` latch (`REQ-format-failed-barrier`), while non-latching failures (such as `ErrNoSpace`, `ErrMaxSize`, or pre-commit `ErrCorrupt`) leave reads live and admit subsequent batches.

**REQ-batch-handle-lifetime** (behavior): Every `Tx`, `Tree`, and `Cursor` handle obtained inside a `View`, `Snapshot.View`, `Update`, `UpdateContext`, `UpdateScoped`, or `UpdateScopedContext` closure MUST be valid only until that closure returns (or until `DropTree` / `DropTreeLenient` drops that tree); using a released handle panics until pooled reuse, and under `-race` builds handles are never pooled so post-closure use panics deterministically.

**REQ-batch-read-your-batch** (behavior): Within a batch, each closure MUST observe all mutations of earlier closures whose write scopes order before it, zero mutations of closures ordered after it, and — for any tree written by a concurrently scheduled disjoint-scope group — a consistent state corresponding to a prefix of arrival order (never a torn page).

**REQ-batch-scope-write** (invariant): A closure executing under `UpdateScoped` or `UpdateScopedContext` MUST NOT create, drop, or mutate any tree outside its declared write scope; out-of-scope write attempts fail with `ErrOutOfScope` and leave the target tree untouched.

**REQ-batch-read-only** (behavior): Every mutating call inside `DB.View` or `Snapshot.View` (`CreateTree`, `DropTree`, `DropTreeLenient`, `Put`, `Load`, `Delete`, `DeleteRange`) and every mutating handle operation on a `DB` opened with `Options.ReadOnly` (`Update`, `UpdateContext`, `UpdateScoped`, `UpdateScopedContext`, `Checkpoint`, `CheckpointContext`, `CompactStep`, `DefragStep`, `SweepLeaked`) MUST fail with `ErrReadOnly` without invoking any update closure or modifying any state (`ErrClosed` taking precedence after `Close`).

**REQ-batch-scope-order** (invariant): Closures within a batch whose write scopes intersect (with unscoped `Update` and `UpdateContext` closures intersecting all scopes) MUST execute in arrival order relative to one another.

**REQ-batch-checkpoint-rider** (behavior): `DB.Checkpoint` and `DB.CheckpointContext` MUST ride the write queue and make durable every commit accepted prior to their return, including any batch published alongside them (with `CheckpointContext` honoring pre-execution `ctx` cancellation under `ErrClosed`/`ErrFaulted`/`ErrReadOnly` precedence).

**REQ-batch-write-pressure** (behavior): `DB` MUST expose instantaneous (non-monotonic) admission telemetry via both `Stats` and lock-free `WritePressure()` — reporting `WriteBacklog` (queued updates plus applying batch items, including queued checkpoints), `WriteWaiters` (goroutines currently blocked on full queue admission), and `WriteSlots` (queue capacity bounding each half of `WriteBacklog`) — blocking callers when saturated without shedding or reordering updates.

**REQ-batch-stats-after-close** (behavior): Calling `Stats` or `WritePressure` during or after `Close` MUST never panic or return `ErrClosed`: after `Close` completes, load gauges (`WriteBacklog`, `WriteWaiters`, `OpenPins`, `PinnedStates`, `OldestPinnedSeq`) read `0`, monotonic counters include close-time checkpoint work, storage levels reflect the final published state, and configuration constants (`WriteSlots`, `MaxSizeUnits`) remain unchanged.

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Parallelism grain | Tree-level write scopes (`UpdateScoped`) | Matches natural collection/index/zone boundaries with cheap set-disjointness partitioning |
| Default scope | Whole database (`Update`) | Preserves strict serial execution by default |
| Verification | Differential serial-vs-parallel batch equivalence | Commuting disjoint scopes produce byte-identical logical states |
