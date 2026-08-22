# Collapse the pool's judge and take into one find walk

Lands: when a change set next modifies poolHas or poolTake's
serve/judge logic (checkable at triage).

poolHas and poolTake now duplicate three mechanisms: the amortized
normalization preamble, the conservative max-run certain-miss guard,
and the frontier-clamp + servable-fit scan. They differ only in
mutation (the take serves; the judge reports) and in the
normalization trigger — the judge's is cadence-gated (amortized per
chase step, tolerating the bounded stale-low over-pull), the take's
fires on any lost order (its guard is exact). The collapse: one
`poolFind(n, mutate bool)` walk both call, with the two norm
triggers surviving as an explicit parameter — they are genuinely
different requirements, not an accident of duplication. Invariants
preserved: lazy serving (normalize only when order was lost or
tombstones reach bound), lowest-first ordinary serving vs.
smallest-fit defrag placement, and the exactness split between the
two guards (pinned by TestPoolCoalescingBelowNormCadence).
