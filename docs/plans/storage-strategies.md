# Storage-strategies plan

Derived from the storage-strategy research program
(docs/issues/README.md §Storage-strategy research program) under the
first-principles charter (CLAUDE.md §Method); spikes measure against
the r2 reference baseline (comparebench/results/JOINT.md) with their
ledger-stated kill criteria. Chunks beyond the first are appended
when the user schedules a direction from the ledger.

- [x] 1. Triage gate; the storage-strategy seam spec
      (docs/specs/storage-strategies.md): the contract any
      per-tree strategy implements (COW discipline, structural-walk
      completeness, retirement conservation, snapshot isolation,
      registry-persisted config, DST survival), the composition
      rules, the shape vocabulary (the per-tree config axes as a
      coherent algebra), and the per-shape floor analyses that state
      every direction's target as distance-from-floor.
- [x] 2. Triage gate; the per-tree page-geometry spike
      (docs/issues/per-tree-page-geometry.md): 1K/2K logical-page
      arms in the index density harness, the drain model at the
      reduced fanout, the end-to-end projection against the depth-8
      chain baseline; disposition by the ledger kill criterion
      (>= 20% index physical-byte win at <= 2x the d8 index-scan
      tax, or retire).
- [ ] 3. Triage gate; the history-store-split density measurement
      (docs/issues/history-store-split.md): the non-newest fraction
      of hot leaf bytes derived from the faithful trace's
      parameters, retention-bracketed (the trace models no GC), and
      the projected hot-tree page reduction; disposition by the
      ledger kill criterion (> 40% non-newest AND >= 25% projected
      reduction, or retire without a prototype).
