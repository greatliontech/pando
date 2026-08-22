# Log-structured index tree

Lands: user decision.

The tier-C shape: an engine-native log-structured tree — sorted runs
written sequentially, merged in the background — under the same
commit, snapshot, and reclamation planes, selected per tree. The
comparison corpus says the LSM shape structurally wins scattered
tiny writes (Pebble's index-side advantage); per-tree configuration
makes adopting that shape for the index keyspace coherent inside
pando. The largest lift in the portfolio: run format, merge
scheduling under the maintenance loop, range reads across runs, and
the strategy seam's full checklist.

Spike shape: paper design against the strategy-seam contract
(docs/specs/storage-strategies.md) first (no code),
then a run-format spike (corpus, oracles, density and merge-cost
controls), then a bounded prototype measured on the index arm only.
Kill criterion: projected index physical bytes must beat BOTH the
depth-8 chain and the surviving 2K geometry candidate (the
leaf-delta amortizer retired at its model stage) by >= 30%, at an index-scan p50
within 50% of the depth-8 chain arm's measured 131us (r2,
JOINT.md), or the shape
retires — a mini-LSM must pay for its complexity with a decisive
number, never a marginal one.

Composition: replaces the tree-shape axes for its tree, write-path
amortizers included (REQ-strat-structure-replace,
docs/specs/storage-strategies.md); transforms and maintenance
weights still apply.
