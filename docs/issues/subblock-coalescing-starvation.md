# Sub-block fragment coalescing can starve under staggered churn

Lands: 8

At a unit size below the 4 KiB block, REQ-format-block-cohort makes
free space servable only in whole blocks; a retired sub-block
fragment becomes servable when its block-mates free and the pool's
interval coalescing merges them. That promotion is TEMPORAL: the
mates must be pooled simultaneously. Under a staggered odd-size
churn (measured: the frag arm of BenchmarkUnitChurn at UnitSize
2048 — run sizes {1,3,4,2,7}, half a generation retired one commit
late, over a seeded fragmented pool), the phases never meet:

- a fragment cycles pool → re-list (commit conservation) → log tail
  → pull → pool, while its mate sits elsewhere in the log; the
  bounded chase pulls FIFO, the log grows, and the two are
  chronically out of phase;
- width-1 pool runs then accumulate linearly (measured 1225 → 2286 →
  3385 across 500-iteration samples) and the file grows with
  conservation fully intact — no leak, pure coalescing starvation.
  The witness (BenchmarkUnitChurn frag/unit2048, grown-units/op)
  prints the per-iteration growth AT its iteration count, and the
  rate itself climbs as the pool deepens (measured 3.69 at 1000
  iterations, 4.14 at 2000) — divergence, not a fixed rate;
- the same workload at UnitSize 1024 happens to converge (pool
  steady at ~259 runs) and at 4096 the rule is vacuous — the
  starvation is a phase phenomenon, not a monotone function of the
  unit, so convergence at one shape proves nothing about another;
- a LAGGING PIN exposes a second phase case at UnitSize 1024:
  single-page churn splits every block into a head and a flushed
  remainder that list one batch apart, and the listed set grows one
  such quartet per batch (measured: highWater +4/batch over 60
  batches, reuse fixed at 1/batch) even though nothing is
  pin-blocked — the flushed remainder's empty interval
  (REQ-reclaim-alloc-tracking) is doing its job and the growth is
  pure coalescing phase. The serving-tier consequence test for that
  doctrine (whole-block recycling of head+remainder under a live
  lagging pin) is therefore deferred to whatever mechanism closes
  the phase gap: TestFlushedRemainderListsTrueSeq pins the entry
  tier today and should gain the serving assertion then.

Today this is pager-tier only (the engine gates units at 4096). It
becomes reachable in-spec when per-tree node geometry offers nodes
below the block (NodeSizeExp with UnitSize < 4096). The node-geometry
design must either bound it by construction (e.g. node sizes that
keep retires block-multiple), or add a mechanism that closes the
phase gap — candidates to enumerate at design time: mate-aware
re-listing (re-list a sub-block fragment adjacent to its logged
mate), a pending-half index the placer consults before frontier
growth, or serving policy that prefers breaking whole blocks over
stranding halves. BenchmarkUnitChurn's frag arms report
grown-units/op as the divergence witness (a converged arm reports
~0; a diverging arm's value is b.N-dependent and read as a signal,
not a rate).
