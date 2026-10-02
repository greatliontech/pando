# Admission-level denominators and a cheap pressure read

Filed from protodb's admission restatement against the frozen health
signals (protodb's docs/issues/2026-10-02-admission-level-half-on-pando.md
is the consumer side). The frozen signals (REQ-batch-write-pressure,
REQ-reclaim-backlog, REQ-reclaim-space-edges) name the edges —
WriteWaiters > 0 is saturation, ErrNoSpace and ErrMaxSize the space
edges — but no pre-saturation LEVEL is derivable from them: a
consumer that wants to yield before the stall (Pebble's "two
sublevels before the stall" analogue) has no denominator.

Two asks:

- **Capacity denominators in Stats.** The write queue's capacity in
  slots beside WriteBacklog, and the allocation frontier in units
  beside the MaxSize bound, so a level — backlog over capacity,
  frontier over bound — is a quotient of two engine-owned numbers.
- **A lock-free write-pressure read.** WriteBacklog and WriteWaiters
  are read every 1-100 ms while a consumer is saturated; Stats takes
  the tree-unit mutex and builds the two per-tree maps on every
  call. A pressure accessor that returns the two counters alone
  (two atomic loads) keeps the edge read the cheap one.

Derived, not a fork: the engine owns the truth of its queue
capacity and its allocation frontier, and a consumer deriving them
— the frontier from a file size that lags a release, the capacity
from a held constant — couples its level to engine internals that
drift, which the first-principles rule forbids (consumers comply
with what the engine serves; they never re-derive it). Two Stats
fields — the queue's slots, stating the bound WriteBacklog obeys
(queued plus the applying batch, each at most the slots), and the
frontier in units at the last published state beside the bound in
units — and a pressure read that takes no mutex and builds no map
are the cost; the surface is flagged for audit when it lands.

Lands: 13 (docs/plans/consumer-asks.md).
