# Unit-naming collapse at the tree seam

Lands: when per-tree node geometry (registry `NodeSizeExp`) is plumbed
through the node/tree tiers.

The unit re-denomination stopped at the tree seam by design: the
public surface and the pager report units, while the tree tier keeps
its node-page framing — `tree.PageCounters` / `tree.PageKindCounts`
(re-exported as the root alias `UnitKinds`), `node.PageID`,
`node.Config.PageSize`, and the pager's node-page serving methods
(`Page`, `AllocPage`, `VerifyPage`, `Shadow`). Renaming these now
would pin names to semantics the node-geometry work re-derives (a
node becomes a unit RUN; per-kind attribution then counts units per
node kind, and a relocated node charges its whole run —
REQ-maint-compact).

When it lands: collapse the three names for one concept across the
seam (`UnitKinds` alias over `PageKindCounts` beside `PageCounters`),
rename the tree/node identifiers to whichever denomination the
re-derived semantics make true, and retitle the byte-15 witnesses.
