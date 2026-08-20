# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in; a bare number names a chunk of the active plan
(docs/plans/engine-build.md).

- **[consumer-contracts](consumer-contracts.md)** — condensed digests of
  what both consumers require of the engine API: protodb's MVCC-layer
  needs (inverted-HLC version suffix, range-tombstone support, GC/lease
  machinery as layer logic, change feed), mindns's operation set with
  its latency targets, and tree-mapping guidance (wholesale drops map to
  trees); range delete landed, the maintenance loop is scheduled at
  chunk 12. *Lands: 15.*
- **[pebble-comparison](pebble-comparison.md)** — the protodb-shaped
  comparison suite, run after build-out and optimization to inform the
  swap decision (not a build gate): write amplification under the raft
  apply-batch pattern and space amplification under a long-lived pin,
  pando vs Pebble on identical traces; further comparisons and the swap
  acceptance parked alongside. *Lands: 15.*
- **[maintenance-objective-predicate](maintenance-objective-predicate.md)**
  — the scheduler approximates "objective attainable / progress
  made" five ways across two cadences (tail-free probe,
  release-delta idle, defrag target existence, completed-pack idle,
  pin deferral); the collapse is one attainability surface with one
  cadence over it. Scheduling structure only. *Lands: user
  decision.*
- **[reclaim-size-index](reclaim-size-index.md)** — packed residuals
  never absorb because demand's contiguity path (pull-until-fit)
  resets the FIFO queue on every miss, so large reclaimed runs never
  age to the cursor; the direction is a size-aware index over
  reclaimable space, its own spec-level allocator design. *Lands:
  user decision.*
- **[typed-scan-completion](typed-scan-completion.md)** — Reach and
  the relocation walk's child enumeration still pay full DecodeAll
  per node; the same visit-offset collapse the ref scan landed
  finishes them and restores visit.go's one-enumeration claim.
  *Lands: 16g2.*
- **[oversized-run-relocation](oversized-run-relocation.md)** — an
  extent run longer than the maintenance budget is refused by every
  relocation step forever (a tail holding one never releases; a
  straddled defrag window wedges); the fix is budget escalation, a
  scheduling-policy call. *Lands: with the objective-predicate
  design.*
- **[subset-persistence-crash-model](subset-persistence-crash-model.md)**
  — both crash harnesses (memVFS, simulation host) model unsynced writes
  as all-lost; real power loss persists arbitrary subsets. The engine's
  safety under subset persistence is analytic, tested nowhere. *Lands:
  when the simulation host models subset persistence.*
