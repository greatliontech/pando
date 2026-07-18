# Buffered-tree flush policy

Lands: when write-amplification or drain counters demand a policy
beyond full-drain (measured on a real consumer workload; the engine
ships full-drain until then).

The buffered-branch format work this issue originally declared is done
(spike and wire requirements), and the buffered tree itself landed —
write path, read path, merge cursor, differential oracle. Measured at
landing (quiet box): at an 8-op commit profile over depth 3,
full-drain buffering cuts pages written per op 2.1x (scattered
388->182 milli-pages/op) at +8.5% CPU, with burst-local similar and
hotspot at a small CPU WIN (-2%: the buffer collapses repeat-key
updates before they touch leaves); at 256-op batches intra-batch page
sharing collapses the gap to parity — the epsilon dial depends on
commit-batch size and tree depth, not key locality alone. Point reads
through buffers cost +40% (420->591ns) on the buffered tree itself;
unbuffered trees are untouched.

What remains parked is the flush-policy surface, workload-gated behind
counters (the tree-tier model bounds it: full-drain semantics were
modeled; drain-fullest-child variants unexplored). The build wired
full-drain with three deliberate omissions that land with the policy
work, recorded here so no artifact silently forgets them:

- **Sidecar arming.** SetSidecar binds only on an empty buffer, so
  arming is a policy choice; the build never arms one and REFUSES a
  linked sidecar loudly (never consumes half or discards silently).
  Until arming lands, this engine is an incomplete reader of
  spec-valid sidecar-extended files — spec-legal (the capability is
  MAY) but worth stating.
- **The buffer fence.** Wire-complete and node-tested; no
  configuration path sets it (nodeConfig/TreeConfig never plumb
  BufferFence), so every buffered tree runs unfenced. The fence's
  measured value depends on band width per level — a policy-tier
  decision.
- **Right-edge split bias under drains.** Drain applies pass
  rightEdge=false, so buffered ascending workloads lose the
  append-shaped pivot bias — correctness-neutral, density unmeasured.
