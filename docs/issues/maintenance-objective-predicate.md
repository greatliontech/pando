# Maintenance attainability signals should collapse to one predicate

Lands: user decision.

The maintenance scheduler now approximates "is my objective
attainable / was progress made" three separate ways:

- `MaintTailFree` — the release-feasibility probe (instantaneous
  attainability of a frontier release).
- The release-delta idle rule in the compaction cadence (progress =
  `ReleasedPages` moved).
- The defrag cadence's pair: `DefragTarget` existence
  (attainability of a pack) and completed-pack idle (progress), plus
  the lagging-pin deferral gate.

Each pair is sound on its own and each landed with its objective,
but they are five expressions of one question shape —
"objective attainable? progress made?" — spread across two cadences
and three counters (`maintTicks`, `maintCalls`, `defragTicks`). A
collapse would give the loop one objective-attainability surface
(release | pack | none, with progress judged per objective) and one
cadence over it, making a future third objective (e.g. scrub
scheduling by dirtiness) additive instead of another parallel pair.

The collapse must preserve: the 16b lessons (idle measured against
the objective, never motion; loop-private windows un-shiftable by
explicit calls; public steps unconditional), the pin deferral, and
each objective's distinct progress signal. It is scheduling
structure only — no reclamation invariant moves.

The predicate also owes the defrag cadence its acceleration. The
fixed bootstrap rate drains
`CompactBudget / (maintFullPassEvery x Interval)`:

- comparebench's configuration (512 pages, 8 x 50ms): ~1,280
  pages/s — the ~90k-page residual a 1m pin episode measured drains
  in ~70 s, ahead of any realistic pin cadence.
- the engine DEFAULTS (256 pages, 8 x 60s): ~0.53 pages/s — the
  same residual takes ~47 HOURS, so at the default interval
  cross-episode accumulation is the NORM, not a corner case; the
  1-minute default predates the defrag duty entirely.

A cadence that speeds up while an observed STRANDED lump exists —
and only then, distinguishing it from the transient churn
fragmentation whose per-tick packing collapsed throughput 40x —
needs exactly the attainability signal this collapse designs; a
heuristic short of it risks re-arming the collapse. Until it lands,
consumers whose workloads pin must size Interval/CompactBudget
against their episode cadence.
