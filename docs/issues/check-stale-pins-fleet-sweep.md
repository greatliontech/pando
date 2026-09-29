# stipulator check red widened to 99 rows: stale content pins and uncovered batch requirements (fleet sweep 2026-08-27)

The weekly fleet sweep's second run of the day found `stipulator check`
failing here on 99 rows — the earlier filing the same day
(check-red-fleet-sweep) recorded three red requirements. The visible
head is the batch surface:

- `stale` content pins: REQ-batch-failure-isolation (`DB.applyOne`,
  +7), REQ-batch-read-your-batch
  (`TestScopedConcurrentReadIsolation`, +2), REQ-batch-scope-order
  (`TestScopedMixedWithUnscoped`, +3), REQ-batch-serial-equivalence
  (`DB.applyParallel`, +3) — each prescribing re-consent
  (`stipulator pin --req <REQ>`).
- `uncovered`: REQ-batch-exactly-once (`TestGroupCommitConcurrency`
  classified example — no property driver or analyzer call in the
  bound body, +1), REQ-batch-scope-write (`TestScopedEmptyScope`,
  same classification, +3).
- 93 more rows the report capped.

Undiagnosed. The shape-corpus pin moved to gofresh v0.86.0 between the
two sweeps; a corpus bump re-keys content pins, which would explain the
stale class as a re-consent job (per requirement, bodies read, never a
blanket). The uncovered class is different: the checker now classifies
the bound witnesses as example-grade where the requirements ask for a
property driver or analyzer proof — either the classifier tightened
(then the bindings need a property-class witness or an attested
downgrade) or the witnesses lost their driver call; the gate decides
which.

Lands: 1 of docs/plans/consumer-asks.md (the chunk's check gate
forces the re-consent and the classification diagnosis; same trigger
as check-red-fleet-sweep, which this widens rather than replaces).
