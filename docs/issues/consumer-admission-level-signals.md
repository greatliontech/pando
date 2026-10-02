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

Lands: user decision — the fork is new public surface against a
consumer-side derivation, and both are sound. (a) The engine
exposes the denominators and the accessor: the queue capacity as a
Stats field, the allocation frontier as one, and a pressure read of
two atomic loads that never contends with a batch. (b) protodb
derives the level from contract it already has: the file's size is
an upper bound on the frontier in bytes that lags a release
(REQ-maint-release — a commit MAY shrink the file to a lowered
frontier once a durable slot names it, a checkpoint later in
anchored sync, deferred under a pin, forfeited when regrowth
overtakes it; growth is the frontier's), so the space level is a
conservative stat of the file against MaxSize; the queue
capacity becomes a documented constant (or an Option the consumer
sets and therefore knows), so the queue level is WriteBacklog over
it; and the saturated poll keeps reading Stats at its own cadence,
whose cost is bounded and the consumer's to pace. The externally
visible tradeoff: (a) grows the Stats contract and the public
surface the user audits, with the engine owning both denominators'
truth; (b) adds no surface and makes the consumer poll the
filesystem for one denominator — a bound with the release's slack
in it — and hold a constant for the other, each a contract stated
here rather than a number served.
