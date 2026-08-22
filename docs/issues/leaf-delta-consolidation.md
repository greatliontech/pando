# Durable leaf deltas and consolidation policy

Lands: user decision.

The WiredTiger/Bw-tree direction: instead of COWing a 4K leaf for a
small update, append a small durable delta run chained to the leaf,
consolidated into the leaf at a threshold. This is the sidecar-chain
idea moved from the parent to the leaf — per-update cost becomes one
small page write, and the consolidation threshold is the read-tax
dial (the depth-8 knee measured for chains is the same trade one
level down). The Bw-tree literature formalizes the
consolidation-length policy.

Spike shape: model first (the drain-model style: per-update cost,
read cost per delta length, consolidation write cost against the
measured leaf-COW baseline), then a prototype delta-page codec with
property oracles, then an engine prototype only if the model clears
the bar. Kill criterion: at a consolidation length whose modeled
index-scan p50 stays within 25% of the depth-8 chain arm's measured
131us (r2, JOINT.md), modeled index physical bytes must undercut the depth-8 chain
baseline by >= 25%, or the direction retires (chains already
amortize; leaf deltas must win on the same axis to justify a second
mechanism).

Composition: per REQ-strat-amortizer-exclusive
(docs/specs/storage-strategies.md) — one write-path amortizer per
tree, so this competes with (never
composes with) deep chains, and the log-structured shape subsumes it
for any tree that adopts that shape; composes with geometry and
encodings.
