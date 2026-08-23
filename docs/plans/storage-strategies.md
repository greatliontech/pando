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
- [x] 3. Triage gate; the history-store-split density measurement
      (docs/issues/history-store-split.md): the non-newest fraction
      of hot leaf bytes derived from the faithful trace's
      parameters, retention-bracketed (the trace models no GC), and
      the projected hot-tree page reduction; disposition by the
      ledger kill criterion (> 40% non-newest AND >= 25% projected
      reduction, or retire without a prototype).
- [x] 4. Triage gate; the geometry engine-tier scan-tax measurement:
      the real index-scan class at supported page sizes
      {4K, 8K, 16K} on the box (d8 index-high arm, identical
      trace), the per-page cost coefficient from the slope,
      extrapolated to the 2K/1K projections — closing the geometry
      kill criterion's tax clause either way; write-amp per size
      rides along as an opposite-direction model check.
- [x] 5. Triage gate; the leaf-delta-consolidation model
      (spike/idxleaf/deltamodel_test.go): drain-model-style
      per-update/read/consolidation arithmetic against the depth-8
      baseline; dispositioned by its kill criterion — RETIRED.
- [x] 6. Triage gate; the geometry mechanism design: candidates
      enumerated (sub-page slotting, buddy/variable pages,
      unit-denominated allocation) and scored on the four metrics;
      unit denomination chosen and SPECCED (file-format allocation
      units + node geometry, reclamation unit runs, overview term
      split, seam-spec axis row — design-stage gaps per
      requirement; breaking wire change, clean break); the
      implementation decomposition appended as chunks 7-9.
- [x] 7. Triage gate; pager unit re-denomination: ids, RPL, pool,
      defrag, frontier, meta head in units; the block-cohort write
      rule and the shared alignment predicate (blocks + map-write
      windows); the reclamation invariants re-verified at the finer
      unit incl. run-atomic retire; the contiguity-demand hot path
      re-measured (servable-fit/targeted/defrag under every-
      allocation run demands); the public Options/stats/budget
      surface renamed to units (flagged breaking); the format
      version STAYS 1 (user decision: clean break on a lib with no
      installed base — the old v1 meaning is dead history); DST
      re-run.
- [x] 8. Triage gate; per-tree node size: node/tree tiers at the
      declared node size, registry NodeSizeExp plumbed (the byte-15
      witnesses retitled from reserved-byte to the exponent cap),
      walks and maintenance at node-run granularity, the DST arm
      with a mixed-geometry tree set.
- [ ] 9. Triage gate; the geometry adoption measurement: the
      comparison arm with the index tree at 2K nodes on the box —
      confirm the 2K byte/tax brackets in-engine WITH the
      denominator stated (device blocks written, since a batch's
      sub-block nodes pack per owned block), decide 1K, and
      close the geometry direction (docs/issues/
      per-tree-page-geometry.md lands here).
