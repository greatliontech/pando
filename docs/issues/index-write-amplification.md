# Index-tree write amplification: the residual past buffering

Lands: 16l.

Index trees are the engine's largest physical write class: 3,613,546
of ~8.4M attributed tree pages (43% of physical bytes) on the
settled engine's pin0 arm (comparebench/results/16j-pin0.txt), and
per-index-tree amplification measured ~95x even WITH index-only
high epsilon buffering (the scoping experiment, commit a1d7512 —
"high index-only wins every axis"; the buffering configuration is
the built remedy the final collection adopts as measured fidelity).
Figures are pre-index-churn-era (the trace then modeled index
maintenance as same-key version re-insert); the tombstone-faithful
re-baseline is comparebench/results/16l-* and the chunk gate
re-measures under it.

The residual headroom past buffering needs new wire design —
delta-encoded index leaves, key-group encodings, or similar — a
spec-tier format change. Resequenced by user decision (2026-08-21)
to land BEFORE the final collection and the swap decision, as the
active plan's chunk 16l — superseding the 16j-era note that parked
it behind the decision.
