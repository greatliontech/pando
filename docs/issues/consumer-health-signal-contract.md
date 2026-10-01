# Freeze the consumer health-signal contract (WriteBacklog, ReclaimBacklogUnits, stall edges)

Filed from the protodb consumption work (the needs artifact is
protodb's `docs/substrate/kv-contract.md` ledger row EL1; this doc is
the work-queue entry on the engine side, per the operator's
instruction — the counterpart of the stance that what a consumer keys
on the stats is the consumer's contract to state).

protodb's admission control keys on a contract-frozen observability
surface (its engine-interface spec §Observability), today fed by
Pebble's metrics and stall-edge event tap. At the engine swap that
feed dies; the replacement is pando's `Stats.WriteBacklog` and
`Stats.ReclaimBacklogUnits`, pull-only (polling is already protodb's
admission shape — no event listener is wanted).

Need (need-level, bilateral):

- pando FREEZES the named signals as contract: their units, their
  exact semantics (what work each backlog number counts, at what
  point it is sampled, monotonic-vs-instantaneous), and the
  stall-edge semantics a consumer may infer from them (what a
  sustained non-zero backlog means, what pando itself does about it,
  and what a consumer throttling on it may assume). Shape is pando's
  call; the need is only that the meaning of the numbers cannot
  drift under a pando bump without a contract-visible change.
- protodb, in the same chunk its side lands, restates its admission
  observability against the frozen signals (its EL1's other half).

Sharpening welcome: if pando prefers different signal names or an
additional signal for the stall edge, the protodb restatement follows
pando's shape — the presumption runs engine → consumer exactly as
with the consensus substrate.

The freeze's deterministic tests also owe the counters their
mutation-campaign survivors showed unpinned: the applying count
charged as each update leaves the queue and the batch bound at the
queue's capacity (the committer's collection loop), and the updates
count under a partitioned batch (every worker's closures); and the
batch abort on a failed fold of a partitioned batch — the fold's
registry writes fail when the frontier's growth is refused, so the
MaxSize edge this chunk pins is the reachable fold failure (the
fold error dropped, or the fold continued after a failure, survived
the campaign unobserved). The maintenance loop's own failures join
the freeze: a sweep refused on a digest mismatch leaves the
quarantine count standing, so every tick re-runs the marking up to
the fault and discards the error — the refusal is visible only
through the update-error counter; the frozen contract names how a
maintenance operation's failure surfaces and whether the loop
retries it each tick.

Lands: 8 (docs/plans/consumer-asks.md — the freeze is pando's half:
the write-pressure and reclaim-backlog requirements plus the
WriteWaiters saturation edge; protodb's admission restatement is
its own half, filed there).
