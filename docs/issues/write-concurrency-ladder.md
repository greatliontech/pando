# Write concurrency: the ladder and rung 1's obligations

Lands: when apply time crowds the fsync window — the rung-2 climb
trigger, arriving as production evidence through the apply/sync
counters. Rung 1 is complete: single writer, group commit (measured
16.1 updates/commit under 8 parallel updaters on the quiet box — the
3.7ms fsync floor amortizing 13.9x), and all five obligations landed
(contiguous runs and compose-after-barrier with the pager; explicit
handles, the apply/publish boundary, the Batch contract, and the
counters with the engine surface).

Settled direction, sequencing not scope. Publication is never relaxed —
one serialized root swap is what makes commit atomicity and total order
hold. Below the publication point:

**Rung 1 (build first): single writer + group commit + pipelining.**
Covers both consumers' demonstrated needs: zone updates batch across one
fsync (proven in the predecessor), and the layered consumer submits short
apply-batches, not interactive write transactions. Concurrency-unit note:
the unit is at most the tree, never the database — the historical
one-database-per-zone pressure (and its MaxSize-times-N reservation
blowup) dissolves; one database with batched cross-zone commits also
amortizes fsync strictly better than per-zone databases could.

**Rung 2 (designed for now, built on evidence): parallel apply inside
group commit.** The batch leader fans independent closures over worker
goroutines, still publishing one root swap with one fsync — tree-level
parallelism without a concurrent-write API or its lock-ordering surface.
Build order is epistemic: the sequential engine is the parallel apply's
differential oracle (same batch applied both ways must produce identical
state), and the real design inputs — trees-per-batch and closure-cost
distributions, failure-isolation semantics under partial batch failure —
are outputs of rung 1 in production.

Rung 1 carries five obligations so rung 2 lands as a contained delta:

1. the allocator hands out contiguous page ranges, not single pages
   (independently required by bulk load and map-write windows);
2. the apply path threads explicit allocator/arena handles — no engine
   globals;
3. apply and publication are separate pipeline stages with an explicit
   boundary (independently required by commit pipelining);
4. the Batch contract (exactly-once closures, failure isolation) is
   specced before any parallelism, so rung 2 changes execution, never
   observable semantics;
5. apply-time vs sync-time counters exist from day one — the climb
   trigger is apply time crowding the fsync window, arriving as
   production evidence.

Per-worker page ranges keep concurrent map-write windows disjoint; the
two mechanisms compose.

**Rung 3 (no consumer shape suggests it): public concurrent tree-write
transactions.** Only interactive concurrent writers would want it.

Adjacent instrumentation, same profiling-guided pattern: snapshot-epoch
acquisition contention (one read snapshot per DNS query makes the epoch
refcount a shared cache line at high QPS; per-P sharding is the known
cure, built only if the counter shows it).
