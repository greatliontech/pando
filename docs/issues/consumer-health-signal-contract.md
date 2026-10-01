# Freeze the consumer health-signal contract (WriteBacklog, ReclaimBacklogUnits, stall edges)

Filed from the protodb consumption work (the needs artifact is
protodb's `docs/substrate/kv-contract.md` ledger row EL1). The
engine's half is frozen: REQ-batch-write-pressure (WriteBacklog,
WriteWaiters, the saturation edge and the engine's response),
REQ-reclaim-backlog (ReclaimBacklogUnits and the engine's
response), REQ-reclaim-space-edges (its hard edges, stated under a
declared gap), REQ-maint-loop-failure (how a maintenance failure
surfaces). What remains for the chunk:

- the two hard edges typed under REQ-reclaim-space-edges — the
  frontier's growth refused by the disk (ENOSPC at a window's
  fallocate, a slab write, or the data barrier) and by the mapping
  bound (MaxSize), each its own public error, a refusal of the
  update or, at commit or fold, of the batch, latching nothing (the
  barrier's failure already latches as ErrFaulted), pinned through
  the vfs seam;
- the batch abort on a failed fold of a partitioned batch — the
  fold's registry writes fail when the frontier's growth is
  refused, so the MaxSize edge is the reachable fold failure (the
  fold error dropped, or the fold continued after a failure,
  survived the campaign unobserved);
- protodb's admission restatement against the frozen signals, its
  own half, filed there.

Lands: 8 (docs/plans/consumer-asks.md — the space edges' change set).
