# Storage-strategies plan

Derived from the storage-strategy research program
(docs/issues/README.md §Storage-strategy research program) under the
first-principles charter (CLAUDE.md §Method); spikes measure against
the r2 reference baseline (comparebench/results/JOINT.md) with their
ledger-stated kill criteria. Chunks beyond the first are appended
when the user schedules a direction from the ledger.

- [ ] 1. Triage gate; the storage-strategy seam spec
      (docs/issues/storage-strategy-seam.md): the contract any
      per-tree strategy implements (COW discipline, structural-walk
      completeness, retirement conservation, snapshot isolation,
      registry-persisted config, DST survival), the composition
      rules, the shape vocabulary (the per-tree config axes as a
      coherent algebra), and the per-shape floor analyses that state
      every direction's target as distance-from-floor.
