# Witness pass: bind the test suite and settle property-versus-example witnesses

Lands: 4 (`docs/plans/unified-engine.md`).

Walk every remaining gapped requirement across `docs/specs/*.md`:

- **Property witnesses (`Fuzz*` / `testing/quick`) across all four tiers:**
  - `internal/node`: buffer window (`REQ-format-buffer-window`), group contiguity (`REQ-format-group-contiguity`), key-extent cut (`REQ-format-key-extent-cut`), overflow singleton (`REQ-format-overflow-singleton`), value-offset entry order (`REQ-format-voff-entry-order`), tail-compare park (`REQ-format-tail-compare-park`), and separator truncation (`REQ-format-separator-truncation`).
  - `internal/tree`: B+tree structure (`REQ-core-tree-structure`), write completeness (`REQ-core-write-completeness`), and extent conservation (`REQ-format-extent-conservation`).
  - `internal/pager`: durable anchor (`REQ-reclaim-anchor`), page conservation (`REQ-reclaim-conservation`), FIFO/marker consumption (`REQ-reclaim-consume`), live-interval reuse (`REQ-reclaim-interval`), and pin ordering (`REQ-reclaim-pin`).
  - Root `pando`: copy-on-write (`REQ-core-cow`), commit atomicity (`REQ-core-commit-atomic`), commit total order (`REQ-core-commit-order`), snapshot isolation (`REQ-core-snapshot-isolation`), reclaim safety (`REQ-core-reclaim-safety`), key neutrality (`REQ-core-key-neutrality`), serial equivalence (`REQ-batch-serial-equivalence`), exactly-once invocation (`REQ-batch-exactly-once`), failure isolation (`REQ-batch-failure-isolation`), scope write enforcement (`REQ-batch-scope-write`), scope ordering (`REQ-batch-scope-order`), walk completeness (`REQ-strat-walk-complete`), and registry-persisted strategy config (`REQ-strat-registry-config`).
- **Structural & simulation gap truth:** Ensure every structural requirement (`REQ-core-no-merge`, `REQ-strat-amortizer-exclusive`) and host-simulation requirement (`REQ-core-simulation-seam`) either binds a checkable analyzer/witness or carries a strictly factual, checkable gap condition, leaving `stipulator check` green with zero placeholder gap reasons.
