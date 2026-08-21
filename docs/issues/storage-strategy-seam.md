# The per-tree storage-strategy seam

Lands: user decision.

The prerequisite for every direction below: one specced contract any
per-tree storage strategy must implement, so strategies are additive
implementations against a known checklist rather than ad-hoc
integrations. The sidecar-chain work demonstrated the surface: one
structural change inside one strategy touched reads, drains, the
visit walk, scrub, drop, range delete, relocation, the DST tier, and
the registry wire.

The contract's clauses (each already a root invariant or an
established walk, gathered once): copy-on-write discipline (no
in-place mutation of committed pages), structural-walk completeness
(reach, scrub, drop, range delete, relocation visit every page the
strategy links), retirement conservation (every unreferenced page
retires exactly once), snapshot isolation unchanged, configuration
registry-persisted per tree, crash-schedule survival (DST). Plus the
COMPOSITION rules: geometry x encoding x transforms compose; a
log-structured shape replaces the tree-shape axes for its tree,
write-path amortizers included; ONE write-path amortizer per tree
(deep sidecar chains and durable leaf deltas compete for the same
budget, never stack); any value/page transform forfeits zero-copy
for its tree (reads return owned bytes); a history-store split is
two trees under one logical config.

The seam spec also carries the program's charter (user directive,
2026-08-21): pando is maximally optimal from first principles per
declared tree shape — a tree is a workload-shape contract, the
engine owns what optimal means for each shape, and consumers
declare shapes and comply. Concretely: the spec defines the SHAPE
VOCABULARY (the per-tree config axes as a coherent algebra, not a
knob pile) and a PER-SHAPE FLOOR ANALYSIS (the first-principles
lower bound for each shape's write/read/space cost under COW +
group commit), so every research direction's target reads as
distance-from-floor, with the directions' relative kill bars
deciding individual spikes. Shape contracts stay absolute: every
trade is opt-in per tree and priced.

Shape: a spec section (overview or a new strategies spec) + the
existing tree/pager interfaces audited against it. No spike — this
is contract work; it lands as the first chunk of any strategy plan.
