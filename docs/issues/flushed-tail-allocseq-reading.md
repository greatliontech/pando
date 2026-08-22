# Flushed-tail AllocSeq: which reading of the rollback parenthetical?

`docs/specs/reclamation.md` REQ-reclaim-alloc-tracking says pages
"record 0" when they are "allocations a rollback discards before
publication (retired by their own batch, never referenced by any
state)". An unused block tail a batch flushes (`Pager.flushBump`) is
*also* retired by its own batch and never referenced by any state —
but it is not rollback-discarded. The text supports two readings:

- **Restrictive** (what the code does): only rollback-discarded
  allocations record 0; a flushed tail records its true publish seq.
  Since alloc == retire seq, its interval `[S, S)` is empty and no
  lagging pin ever blocks its reuse — sound because no published
  state ever referenced the unit, and maximally precise. This
  preserves the behavior the pre-fate-point recording had.
- **Literal-class**: anything "retired by its own batch, never
  referenced by any state" records 0. Flushed tails then carry the
  conservative interval `[0, S)`, and any lagging pin blocks their
  reuse until the floor passes them — strictly less reclamation on a
  path exercised by every sub-block batch, but textually plainer.

Both are sound. The choice is semantic (it decides whether flushed
tails are interval-reusable under lagging pins), so it is not covered
by the spec-amend standing authority for correctness faults.

Resolution: either amend the requirement to state the restrictive
rule explicitly (flushed tails record their true same-batch seq;
only rollback-discarded allocations fall to 0), or switch
`flushBump` to record nothing and accept the precision loss. Code
currently implements the restrictive reading; the tests pinning it
are `TestUnitAllocTrackingWholeAcquisition` (flushed-tail seq) and
`TestShardRollbackRetireesRecordZero` (rollback zero).

Lands: user decision
