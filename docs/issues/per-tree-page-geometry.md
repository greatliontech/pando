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

Spike shape (measurement-first, pager untouched): the index-spike
density-harness style (recovery if the spike is deleted:
git log --all -- spike/) rebuilt at 1K/2K logical pages over the contract
corpus, plus the drain model at the reduced fanout (small pages also
shrink F, which raises capacity-over-fanout — the two effects
compose); then a simulated end-to-end estimate against the depth-8
chain baseline. Kill criterion: the projected index physical-byte
win at the winning geometry must beat the landed depth-8 chain
configuration by >= 20% at <= 2x its index-scan read tax, or the
direction retires (the chain already divides leaf COWs; geometry
must beat amortization, not just match it).

Composition: orthogonal to encodings and transforms; subsumed by the
log-structured shape for any tree that adopts it.
