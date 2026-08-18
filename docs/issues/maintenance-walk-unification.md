# One structural visitor for drop, reach, and relocation

Lands: 14 — the composed-engine pass profiles the walk costs
cross-tier; the collapse lands with (or immediately after) that
measurement so the unified visitor is shaped by real numbers.

Three walks enumerate a tree's physical footprint independently:

- `dropSubtree` (internal/tree/drop.go): visits to retire.
- `Tree.Reach` (internal/tree/maint.go): visits to mark (the sweep's
  reachability, the scrub's itinerary).
- `reloWalk.node` (internal/tree/maint.go): visits to relocate, with
  copy-on-write shadowing and placement licensing.

Each re-implements the same traversal shape: branch children via
Ptr0+DecodeAll, separator key extents, leaf entry key/value extents,
sidecar pages on buffered branches. The audit-side `reachable()` walk
in the tree tests is a fourth copy.

Sketch of the collapse: one `visit(t, func(page…), func(run…),
func(sidecar…))` primitive with a read-only mode (drop retire, reach
mark, scrub) and the relocation walk layered on it (it alone mutates,
so it keeps its frame discipline but shares the enumeration).
Invariants preserved: visit order deterministic; extent run page
counts via `node.ExtentRunPages` (the geometry is already one copy);
sidecars visited exactly once per linking branch.
