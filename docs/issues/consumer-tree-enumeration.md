# A consumer-visible tree enumeration (span walks over per-unit trees)

Filed from the protodb consumption work (the needs artifact is
protodb's `docs/substrate/kv-contract.md` E1/E7; this doc is the
work-queue entry on the engine side, per the operator's instruction).

protodb maps keyspaces to trees at drop-unit granularity (tens of
thousands of trees, E1's intended sizing) with order-preserving
names, and its replication layer walks arbitrary byte spans that cut
ACROSS trees (a range descriptor's span covers many drop units). The
walk needs "which trees intersect [low, high)". protodb can derive
the set from its own descriptor registry — its catalog knows every
collection and index — and the adapter currently plans exactly that,
so nothing is blocked. But the registry-driven set is a SECOND source
of truth for what trees exist: a tree created outside the catalog's
view (a partial ingest, a future maintenance artifact) would be
invisible to the walk, and consistency between catalog and engine
registry becomes a protodb-side proof obligation.

Need (need-level): a read-side enumeration of tree names — on `Tx`
(within a snapshot's consistency) or on `Snapshot` — name-ordered or
sortable. The internal ordered walk already exists (`maint.go`'s
`treeNames`); the ask is only its export shape. With it, the span
walk enumerates the engine's own truth and the catalog-consistency
obligation dissolves.

Lands: 4 (docs/plans/consumer-asks.md — the registry walk exported
on every transaction kind; the shape is decided there by
enumeration).
