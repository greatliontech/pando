# Pin-era churn strands fragmented free space that never drains

Lands: 16c.

Measured on the box (the committed paired pre/post A/B runs,
`comparebench/results/ab-pin1m-*.txt` and `v16b-*.txt`; interim
longer-pin runs showed the same shape and are superseded by the
final collection the plan's chunk 16d owes): after a 1m pin
releases, the file carries a residual ~374-398MB over the no-pin
trend line (`residual-overhead-at-end`, both post reps) that no
in-run mechanism absorbs — the post-release growth slope sits at or
slightly above the pre-pin trend (47740/46921 vs 44731/44602
bytes/batch) where the pre-interval-rule engine drained its
post-release bulge at ~5.1-5.5KB/batch, an order of magnitude below
trend. End-state file sizes still reach parity with the old engine
(the old bulge never fully drained either); the residual matters as
accumulation, not as a one-off.

Mechanism (verified against the allocator, `pullFree`/`poolHas`):
reuse serves an n-page allocation only from a run of n CONSECUTIVE
pages. The pinned working set's copy-on-write churn frees as
scattered single pages and small runs — exactly the entries the
interval rule blocked individually while the pin lived. Small-run
demand at steady state is already saturated by ordinary churn reuse,
and large-run demand (extent runs, overflow runs, RPL segments)
cannot be served by fragmented singles, so it falls through to the
allocation frontier regardless of how much fragmented free space the
log carries. The lump therefore cycles in the retired-page log
indefinitely: conservation holds (nothing leaks), but the space is
stranded — it cannot be reused for the demand that drives growth and
cannot be released (it is interior, and frontier release only
truncates a free tail).

Consequences:

- Each pin episode strands another lump bounded by that episode's
  pinned working set; across repeated pin episodes (the protodb
  GC-pass / backup-cut cadence) the stranded space accumulates
  without bound.
- The maintenance loop's incremental compaction does not absorb it:
  its relocation targets a releasable tail (`MaintTailFree` gates on
  the top reserve+1 pages all being reclaimable), not interior
  defragmentation — measured releases in the committed pin runs were
  149-1255 pages (`ab-pin0-post`, `ab-pin1m-post-*`) against a
  ~90k-page residual.
- Under the objective-based loop cadence (the treadmill fix), steady
  churn drives frontier releases to effectively zero — 6/0 per 60k
  batches (`v16b-post-1/2`) vs 3647/2733 pre-interval-rule
  (`v16b-pre-1/2`) — with the growth slope unchanged (47387 vs
  47377 bytes/batch): no space regression, but the cadence is
  self-reinforcing (no release, fewer walks, less chance of a
  releasable tail) and its tail-free escape measured ~zero firings
  under churn. The defragmentation step is what gives the cadence a
  reachable objective again.
- The `MaintTailFree` release-feasibility probe and the
  release-delta idle rule are two approximations of one question —
  "is a release attainable" — and should collapse to a single
  predicate in this design.

The design direction is a defragmenting maintenance step: relocate
live pages to pack fragmented free space into contiguous runs (or
toward the file tail for release), bounded by the existing
maintenance budget, so large-run demand can be served from reclaimed
space and the frontier stops growing at trend. This is its own
spec-level design (relocation safety under pins interacts with the
interval rule; run-packing policy needs its own invariants) — not a
change that lands inside an existing chunk.
