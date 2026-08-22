# History-store split: cold version migration

Lands: user decision.

The WiredTiger direction: old MVCC versions migrate from the hot
tree into a per-tree cold companion (append-friendly, compressible),
keeping hot pages dense with newest versions. Interacts with
protodb's own GC layer (which already prunes versions) — the engine-
side split changes WHERE surviving old versions live, not retention
policy. Pairs naturally with page-transforms on the cold side.

Spike shape: measure the hot-tree density win first from existing
traces (what fraction of leaf bytes are non-newest versions at
steady state — derivable from the trace's version depth and the
read-funnel's collapse counts) before any design. Kill criterion:
the split retires without a prototype unless non-newest versions
exceed 40% of hot leaf bytes at the faithful trace's steady state
AND the projected hot-tree page reduction is >= 25% — at the
measured repeat-write fraction ~0.9 bare presence of old versions
is near-certain, so the projection is the gate that actually
filters. Above both, a paper design against the strategy-seam
contract (docs/specs/storage-strategies.md) precedes any code.

Composition: two trees under one logical config
(docs/specs/storage-strategies.md's composition rules); transforms
apply per side.
