# Freeze the consumer health-signal contract (WriteBacklog, ReclaimBacklogUnits, stall edges)

Filed from the protodb consumption work (the needs artifact is
protodb's `docs/substrate/kv-contract.md` ledger row EL1). The
engine's half is frozen: REQ-batch-write-pressure, REQ-reclaim-backlog,
REQ-reclaim-space-edges (ErrNoSpace, ErrMaxSize), REQ-maint-loop-failure.
What remains for the chunk:

- the batch abort on a failed fold of a partitioned batch — the
  fold's registry writes fail only on a structure verdict over a
  registry page the leader reads (allocation never fails in memory,
  the window path falls back to slab buffers, and the frontier is
  checked at commit), which becomes reachable when the decoders'
  bounds checks turn a header rotted after verification into
  ErrStructure; the fold error dropped, or the fold continued after
  a failure, survived the campaign unobserved and are that change
  set's tests;
- protodb's admission restatement against the frozen signals, its
  own half, filed there.

Lands: 8 (docs/plans/consumer-asks.md — the decoders' change set).
