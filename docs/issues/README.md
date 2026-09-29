# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it
should be pulled in: a checkable condition a triage gate can test, or
`user decision`. (While a plan is active, a bare number may name one
of its chunks; the active plan is docs/plans/consumer-asks.md.)

- **protodb consumption asks** (the engine-side work-queue entries
  protodb's consumption contract filed, each re-derived from the
  layering axiom before slotting; docs/plans/consumer-asks.md):
  - **[single-open-enforcement](single-open-enforcement.md)** — a
    second open of one store file is two pagers over one
    shadow-paged file; the refusal is the engine's, at Open.
    *Lands: 3.*
  - **[consumer-tree-enumeration](consumer-tree-enumeration.md)** —
    the registry is the one truth of which trees exist; a
    consumer's span walk enumerates it rather than a catalog copy.
    *Lands: 4.*
  - **[consumer-health-signal-contract](consumer-health-signal-contract.md)**
    — WriteBacklog / ReclaimBacklogUnits frozen as contract with a
    saturation edge; what a consumer keys on them stays the
    consumer's. *Lands: 5.*
  - **[consumer-crash-fault-seam](consumer-crash-fault-seam.md)** —
    the host-level simulation is the seam, no engine hooks; the
    contract statement rides the disk-fault DST axes that pin what
    it states. *Lands: 7.*
  - **[durable-named-snapshots](durable-named-snapshots.md)** —
    persistent pins inside the store file, the copy-on-write-native
    backup form beyond the clone verb (plan chunk 6); a durable term
    in the reclamation floor. *Lands: when protodb's kv-contract EV2
    row records its backup/PITR decision (checkable at triage).*

- **Storage-strategy research program** (user direction, 2026-08-21:
  per-tree strategies under one commit/snapshot/reclamation plane,
  under the first-principles charter — pando maximally optimal per
  declared tree shape, consumers declare shapes and comply; the swap
  decision is DECIDED, pando is protodb's sole engine; every
  direction runs the spike-first method with pre-stated kill
  criteria):
  - **[index-leaf-encodings](index-leaf-encodings.md)** — trie and
    posting-run leaf layouts for space and scan locality (not
    COW-count). *Lands: user decision.*
  - **[log-structured-index-tree](log-structured-index-tree.md)** —
    the LSM shape adopted per-tree for the keyspace class it wins;
    the largest lift, the decisive-number bar. *Lands: user
    decision.*
  - **[page-transforms](page-transforms.md)** — per-tree compression
    and encrypt-at-rest at one transform seam; the opt-in axis that
    trades zero-copy for owned-bytes reads. *Lands: user decision.*
  - **[history-store-split](history-store-split.md)** — cold version
    migration out of hot trees; the density measurement RAN: the
    gate passes at realistic retention (the deciding parameter; the
    reduction clause is entailed by the equal-fill model) — not
    retired; the paper design is in docs/specs/history-store.md and
    the build against it is what awaits scheduling. *Lands: user
    decision.*
- **[linkage-enumeration-home](linkage-enumeration-home.md)** — four
  requirements across two specs each re-enumerate the page-linkage
  kinds the structural walks cover; collapse to one defined term the
  four cite. *Lands: when a change set adds a new page-linkage kind
  (checkable at triage).*
- **[wedge-starvation-fixture](wedge-starvation-fixture.md)** — the
  defrag wedge path's rotation recording (+1 past the stuck tree)
  has no enforcing fixture; needs a deterministic
  placement-starvation harness. *Lands: with the first such harness
  (checkable at triage).*
- **[subblock-production-tax](subblock-production-tax.md)** — chunk
  9's measurement of record for sub-block serving cost: at unit 2048
  the backlog plateaus (~44k entries) with physical-byte parity but a
  ~1.8x throughput tax, and the index byte win measures -10.9%
  (below the direction's criterion); pairing alternatives measured
  and rejected. *Lands: user decision.*
- **[gomutant-findings](gomutant-findings.md)** — every tool finding
  the mutation-triage sessions surfaced, gathered for batched
  upstream shipping (gomutant and gofresh routes marked per item):
  the test-addition invalidation observed-then-resolved by upstream
  killer-drift (confirm), promotion re-execution, stale advisory
  lock content, no attestation amendment, absent mutant text, a
  case-guard bucketing oddity, verifiability-clause guidance, and
  three timeout/scoping ergonomics. *Lands: user decision.*
- **[consolidation-candidates](consolidation-candidates.md)** — the
  collapse opportunities the consolidation pass's reviews surfaced
  and did not land, plus the pass's relayed spec-tier candidates;
  each independent. *Lands: user decision; three spec-tier bullets
  slotted at 5 of docs/plans/consumer-asks.md.*
- **[deferred-close-out-campaigns](deferred-close-out-campaigns.md)**
  — the unit re-denomination closed with its full-tree campaign
  deferred by user decision; runBatch's 42 deliberately-open
  survivors, the maintenance loop, and the pager package await
  resumption (with the xxh3 vouch). *Lands: user decision.*
- **[check-red-fleet-sweep](check-red-fleet-sweep.md)** — stipulator check red on
  REQ-reclaim-range-delete, REQ-reclaim-targeted, REQ-strat-registry-config
  (fleet sweep 2026-08-27); undiagnosed. *Lands: 1 (the check gate forces the diagnosis; docs/plans/consumer-asks.md).*
- **[check-stale-pins-fleet-sweep](check-stale-pins-fleet-sweep.md)** — check red
  widened to 99 rows: stale content pins across the batch bindings plus
  batch witnesses classified example-grade (fleet sweep 2026-08-27, second
  run); undiagnosed. *Lands: 1 (the check gate forces the re-consent and the
  classification diagnosis; docs/plans/consumer-asks.md).*
