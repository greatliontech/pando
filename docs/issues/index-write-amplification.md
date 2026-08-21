# Index-tree write amplification: the residual past buffering

Lands: user decision.

Index trees are the engine's largest physical write class: 3,613,546
of ~8.4M attributed tree pages (43% of physical bytes) on the
settled engine's pin0 arm (comparebench/results/16j-pin0.txt), and
per-index-tree amplification measured ~95x even WITH index-only
high epsilon buffering (the scoping experiment, commit a1d7512 —
"high index-only wins every axis"; the buffering configuration is
the built remedy the final collection adopts as measured fidelity).

The residual headroom past buffering needs new wire design —
delta-encoded index leaves, key-group encodings, or similar — a
spec-tier format change. The 16j re-rank sequenced it after the
swap decision: if Pebble is chosen the work is moot, and if pando
is kept the design deserves its own spike-first cycle rather than a
slot inside the optimization program's tail.
