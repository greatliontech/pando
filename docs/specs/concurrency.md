# Write concurrency and the batch contract

This spec pins the write path's observable semantics: what an Update
closure may assume, what a batch guarantees, and the freedom the
engine reserves below the publication point. Publication itself —
the single root swap, total commit order, snapshot isolation — is
pinned by the overview's root requirements; nothing here relaxes
them.

## Terminology

**update closure** (term): the function a consumer passes to Update:
one transaction's worth of reads and writes, applied and published by
the engine's write path.

**batch** (term): the set of queued update closures one publication
collects: every closure in a batch applies before the batch's single
root swap, and a batch publishes all of its successful closures'
effects together.

**arrival order** (term): the order in which the write queue accepted
the batch's closures — the serial order every execution must be
equivalent to.

**write scope** (term): the set of trees an update closure may write.
An undeclared scope is the whole database. A declared empty scope is
the empty set — a valid write-nothing declaration, not shorthand for
undeclared: such a closure may read anything and write nothing, and it
intersects no other scope.

## Requirements

**REQ-batch-serial-equivalence** (invariant): The state a batch
publishes MUST equal the state produced by applying its successful
closures one at a time in arrival order — regardless of how the
engine schedules the applies.

> This is what makes apply-side concurrency an implementation freedom
> (the overview's concurrency row) rather than an API: consumers
> observe a serial history, always.

**REQ-batch-exactly-once** (invariant): Each update closure MUST be
invoked at most once, and exactly once unless the engine refuses the
update before applying it — at shutdown (ErrClosed) or under the
fault latch (ErrFaulted) — in which case the refusal is returned and
the closure is never invoked; whether its batch publishes or fails
changes nothing about this.

**REQ-batch-failure-isolation** (invariant): A closure that returns an
error, panics, or leaves a mutation half-applied MUST have no effect
on the published state, on other closures in its batch, or on later
batches; the panic resurfaces to the closure's caller after the
rollback.

> Sibling closures in the batch still publish; only the failing
> closure's effects roll back.

**REQ-batch-publication-failure** (behavior): A batch whose
publication fails — its commit, or the fold of a partitioned batch's
groups into the leader (such as a registry page the fold writes
refused as corrupt) — MUST fail every closure of the batch, one that
failed on its own keeping its own failure and every other told the
publication's, and publish nothing of it: no closure's effect, no
registry change, no page allocated or retired. The failure latches
nothing beyond REQ-format-failed-barrier's latch — a refused slot
write or its barrier faults the store; any other publication
failure leaves reads served and admits the next batch, judged on
its own — and a checkpoint riding the batch is judged on its own,
covering every commit accepted before it (REQ-batch-checkpoint-rider).

> Acceptance is reported per closure only after its batch's outcome
> is known: a closure whose own work succeeded is told of the
> batch's failure, never of a success nothing published.

**REQ-batch-handle-lifetime** (behavior): The transaction handle a
closure receives — an update closure's, or a read closure's under
View or a snapshot's View — and every tree handle it opens through
it, MUST be valid until the closure returns and no longer: a use
after the closure returned is outside the contract. The engine does not keep
such a use safe; it makes it fail where it can — a handle released
at the closure's end refuses every operation by panic until the
engine reuses the object, and under the race build (the build every
consumer's race-enabled test run selects) the engine reuses none,
so the refusal holds at every later use, where tests run.

> Production pools transactions and tree handles: a closure costs no
> handle allocation, and a retained handle's
> refusal lasts only until the pooled object is reissued to a later
> closure, which revives the stale reference with it; a worker
> group's transaction is built fresh and never pooled, so a handle
> kept out of a scoped closure that ran in a partitioned batch
> refuses for good once its batch folds, in every build. The race build
> trades the pooling for a deterministic refusal at no production
> cost. Within one batch the closures share the batch's transaction
> by construction, so a handle kept across sibling closures of the
> same batch is live, not refused — unless a sibling dropped its
> tree, which releases the handle — the contract's boundary is the
> closure, and the batch's sharing is its own clause.

**REQ-batch-read-your-batch** (behavior): A closure MUST observe
exactly: the effects of every closure ordered before it by the scope
ordering, none of any closure ordered after it, and — for each tree
whose writers are unordered relative to it — a state of that tree
that some prefix of the batch's arrival order produces. The prefix is
per tree: two unordered-writer trees need not show the same prefix.

> Unscoped closures are ordered against everything, so they read all
> prior effects, as before scopes existed. A scoped closure reading a
> tree a concurrent group writes sees that tree's start-of-batch
> state: the empty prefix, never a torn page.

**REQ-batch-scope-write** (structural): A closure declaring a write
scope MUST NOT write a tree outside it; the engine refuses such a
write with an error the closure sees.

**REQ-batch-read-only** (behavior): A read closure — a View's, or a
snapshot's View's — MUST have every write it attempts refused with
`ErrReadOnly` and the state untouched: creating or dropping a tree,
a put, a bulk load, a delete, a range delete.

**REQ-batch-scope-order** (invariant): Closures whose write scopes
intersect — any undeclared scope intersecting everything — MUST apply
in arrival order relative to each other.

> Disjoint declared scopes are the parallelism grain: such closures
> commute, so the engine may apply them concurrently and the
> serial-equivalence requirement stays byte-checkable. Reads are not
> scoped: a scoped closure may read any tree, and read-vs-write
> overlap between concurrent closures of one batch is therefore
> observable only through values a serial order would also permit —
> a scoped closure reading a tree another closure writes sees that
> tree's state from some prefix of the batch's arrival order, never
> a torn page.

**REQ-batch-checkpoint-rider** (behavior): A checkpoint request rides
the queue like a closure: it MUST cover every commit accepted before
it returned, including its own batch's publication.

**REQ-batch-write-pressure** (behavior): The engine MUST report its
write pressure as two instantaneous counts, never monotonic:
`WriteBacklog`, the updates admitted to the write path and not yet
published — queued plus the batch being applied, a checkpoint
request riding the path as one of them — and `WriteWaiters`, the
callers blocked at admission because the queue had no slot for
them, counted from that moment until their slot frees; the
saturation edge is `WriteWaiters` above zero, the
engine's own response to it is to block the sender until a slot
frees (nothing shed, nothing reordered), and a consumer throttling
on them may assume exactly this — a backlog alone is batching in
progress, a waiter is the committer's apply-and-sync not keeping
up; the queue's slots are reported beside the two counts as the
bound each half of the backlog obeys (the queued updates at most the
slots, the applying batch at most the slots), so a pre-saturation
level is a quotient of engine-served numbers; and the two counts
with the slots are readable on their own, without the mutex and the
per-tree maps the full statistics build, equal to them at every
instant.

> Polling is the consumer's admission shape; the two counts are
> what it keys on and the engine's response is what it may rely on.
> Neither count is a rate: a consumer wanting one samples. The
> engine owns the truth of its queue's capacity: a held constant is
> not the slots, and a consumer deriving a level from one couples
> the level to an engine internal that drifts, so a pre-saturation
> level is a quotient of the served numbers alone.

**REQ-batch-stats-after-close** (behavior): `Stats` on a closed
engine MUST return the counters as Close left them, its own
close-time checkpoint included: the monotonic counts final; the
load counts zero — `WriteBacklog`, `WriteWaiters`, `OpenPins`,
`PinnedStates`, `OldestPinnedSeq`, and the pressure read's backlog
and waiters likewise; the levels — `ReclaimBacklogUnits`,
`FrontierUnits`, `RPLUnits`, `RegistryUnits`, `Quarantined`,
`SkippedUnits`, the unit maps — as at the last published state (an
anchored Close's checkpoint publishes no state: it writes the slot
and applies an owed shrink, which moves `ReleasedUnits` alone); the
constants — `WriteSlots`, `MaxSizeUnits` — as the open set them. It
never faults and never returns ErrClosed, and a call racing Close
observes each count whole, from before or after Close's own work; the
counts together are not one atomic cut.

> A consumer's metric collector unregisters before the store closes,
> but a collect in flight can still reach a closed handle: the
> counters are the engine's own memory, never the file's, so the
> read outlives the mapping and is free to serve.

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Parallelism grain | declared write scopes at tree granularity | trees are the natural unit both consumers already partition by (zones; keyspaces); scope declaration is a promise the engine can enforce cheaply, not a concurrency API |
| Undeclared scope | whole database | unscoped closures stay fully serial — the pre-scope behavior is the default, and consumers opt in per call site |
| Scheduling | leader partitions a batch by scope intersection; groups apply concurrently, closures within a group serially in arrival order | commuting groups cannot violate serial equivalence by construction; everything else never overlaps |
| Verification | the sequential engine is the differential oracle | the same batch applied serially and in parallel must produce byte-identical trees — checked continuously in tests, not argued |
