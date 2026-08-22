# Per-tree page geometry

Lands: user decision.

Small pages for scattered-write trees attack COW granularity itself —
the index residual's root (a 4K page rewritten per ~24B entry).
Options, smallest lift first: per-tree page SIZE (registry field;
the pager's mapping/allocation is globally page-granular today — the
honest hard part), sub-page slotting (several logical nodes per
physical page — no pager change, node-tier addressing change),
variable-size pages (Umbra-style buddy classes — the largest pager
redesign).

SPIKE RUN (spike/idxleaf/geometry_test.go; recovery if the spike is
deleted: git log --all -- spike/; numbers in the spike chunk's
commit message). The kill criterion has two clauses; the spike
decides one and bounds the other:

- Byte clause MET at 2K: the drain-model projection from a
  consistent half-loaded buffered page state, taken at the worst
  tree-size quantization across the sampled 1e5-1e7-entry band
  (below ~1e5 entries the height bands make 2K a loss — under the
  index shape's size range), clears the >= 20% bar on every value
  bracket of both scattered corpus arms (hash and unique), both
  leaf layouts; 1K roughly doubles the win. The clustered arm at
  the 24B value bracket is flat (no win) at 2K though it clears at
  1K — small-page geometry is a scattered-shape trade, per-tree
  choice confirmed.
- Tax clause BOUNDED, not measured: codec-level span decode is
  geometry-neutral per entry (box, tight), so the per-page tax
  component is small at the codec tier; the worst case is the span
  page-count ratio (~2x at 2K, ~4x at 1K) and the true value needs
  the engine-tier cursor/merge measurement the codec bench cannot
  see. Until that lands the criterion is NOT cleared — the
  direction is not retired, and the tax measurement decides it.

What remains before engine work, all user-scheduled: the engine-tier
index-scan tax measurement at small logical pages, then the
mechanism choice among the three options above, designed against
the strategy-seam contract (docs/specs/storage-strategies.md —
geometry that varies per tree moves page size under
REQ-strat-registry-config at adoption).

Composition: orthogonal to encodings and transforms; subsumed by the
log-structured shape for any tree that adopts it.
