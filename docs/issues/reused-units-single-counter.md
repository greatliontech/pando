# reusedUnits: two increment sites, rule in comments

`Pager.reusedUnits` is incremented in two places: `allocSpan`
(internal/pager/shard.go — the shard acquisition path) and the serial
`register` (internal/pager/pager.go, under `reused`). The paths are
disjoint (shards allocate via `allocSpan`, the serial path via its
own registration), so there is no double count today, but the
which-path-counts rule lives only in comments, and a future path that
crosses the seam (e.g. a window-run variant that registers through a
different route) could silently double- or under-count.

Collapse sketch: count once at the single point every allocation's
reuse verdict is known — `allocUnits` returns `reused`, and both
paths flow through it — after verifying the window-run path
(`AllocWindowRun` bypasses `allocUnits`) and the bump-serve inheritance
(`bumpReused`) attribute correctly at that altitude. Invariant
preserved: `ReusedUnits()` counts each reused unit exactly once at
its allocation.

Lands: when a change set next modifies the pager's reuse accounting
(`reusedUnits`, `bumpReused`, or `ReusedUnits`) (checkable at triage)
