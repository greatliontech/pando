# Extent runs longer than the maintenance budget never relocate

Lands: when the maintenance objective-predicate design
(docs/issues/maintenance-objective-predicate.md) lands — budget
escalation for oversized runs is scheduling policy and belongs in
that design.

The relocation walk's spend gate refuses any placement of n pages
when `moved + n > budget`; with nothing yet moved that is
`n > budget`, so an extent run longer than the per-step budget is
refused by EVERY step forever — compaction's
(`CompactStep(budget)` → `RelocateRange` → `spend`) and defrag's
alike. Consequences:

- A file tail holding such a run never releases: the step reports
  `Done == false` indefinitely and the frontier stays pinned above
  the run (REQ-maint-release's boundary can never cover it).
- A defrag window straddled by one wedges its circuit (the wedge
  hysteresis then force-completes — bounded cost, but the window
  never packs).

Reachable with any value over budget x page size — 1 MiB at the
defaults (256 x 4 KiB). The circuit-slice tests pin the refusal's
stability (`internal/tree`'s stable-pause leg drives exactly this
shape); nothing today escalates past it.

The fix is a budget-escalation rule — a step MAY exceed its budget
for a single oversized run, or oversized runs get their own
relocation lane — which trades per-step latency bounds against
completeness: a scheduling-policy decision, hence the `Lands:`
above.
