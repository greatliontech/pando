# Buffered-tree implementation sequencing

Lands: 7.

The buffered-branch format work this issue originally declared is done:
spike (three stages, reviewed) and wire requirements in the file-format
spec (message buffers, buffer window, fence, sidecar, suffix bounds).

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
