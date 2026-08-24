# Consolidation collapses — plan

Source: docs/issues/consolidation-collapses.md (plus the two filed
siblings folded in: pool-find-collapse.md, reused-units-single-counter.md).
Each chunk is one independent behavior-preserving change set: loop,
perf pair + profile slot for production-path chunks.

- [x] 1. One `binarySearch(n, cmp)` replacing the twin `findIdx`
      bodies (plain + segregated branch) and the node-package phase-walk
      sibling; dead named-return `idx` stores deleted.
- [x] 2. Buffered-branch reset body collapsed onto `initBuffer`
      (`ResetBuffer`, `DrainBuffer`, `DrainSpilled` variant).
- [x] 3. Guarded-splice helper for buffered-branch `InsertSep`/`DeleteSep`.
- [x] 4. `DecodeAll` looping over `SepAt` in both branch layouts.
- [x] 5. `ClassifyMeta` returns ok checked once; `DecodeMeta`'s dead
      `!isMeta` operand removed.
- [x] 6. `Tree.writable()`: one read-only + scope guard for the six
      root Tx mutation entry points.
- [x] 7. Write-attribution single source: the five-name concept and the
      hand-duplicated atomic/plain column mirrors in `internal/tree/tree.go`.
- [x] 8. `walkFromCursor(f)`: one from-the-cursor chain iteration under
      `buildScanCands`, `maintPageReclaimable`, `walkListed`, `Pager.Metrics`.
- [x] 9. Pool serving dedup (folds docs/issues/pool-find-collapse.md):
      the frontier clamp collapsed onto inline `clipHi` at all three
      sites; the shared servable-fit scan retired by measurement.
- [x] 10. `reusedUnits` counted at one point where the reuse verdict is
      known (folds docs/issues/reused-units-single-counter.md).
- [x] 11. The three "no map-write window" mechanisms: unify or document
      the layering.
- [x] 12. Test-side dedups: exact-fit key search, config helpers, the
      subsumed foreign-splice test.
- [ ] 13. Close-out: consolidation scan, ledger close-out
      (promote-then-delete for all three issue docs), plan deletion.
