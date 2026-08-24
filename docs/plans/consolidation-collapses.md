# Consolidation collapses — plan

Source: docs/issues/consolidation-collapses.md (plus the two filed
siblings folded in: pool-find-collapse.md, reused-units-single-counter.md).
Each chunk is one independent behavior-preserving change set: loop,
perf pair + profile slot for production-path chunks.

- [x] 1. One `binarySearch(n, cmp)` replacing the twin `findIdx`
      bodies (plain + segregated branch) and the node-package phase-walk
      sibling; dead named-return `idx` stores deleted.
- [ ] 2. Buffered-branch reset body collapsed onto `initBuffer`
      (`ResetBuffer`, `DrainBuffer`, `DrainSpilled` variant).
- [ ] 3. Guarded-splice helper for buffered-branch `InsertSep`/`DeleteSep`.
- [ ] 4. `DecodeAll` looping over `SepAt` in both branch layouts.
- [ ] 5. `ClassifyMeta` returns ok checked once; `DecodeMeta`'s dead
      `!isMeta` operand removed.
- [ ] 6. `Tree.writable()`: one read-only + scope guard for the six
      root Tx mutation entry points.
- [ ] 7. Write-attribution single source: the five-name concept and the
      hand-duplicated atomic/plain column mirrors in `internal/tree/tree.go`.
- [ ] 8. `walkFromCursor(f)`: one from-the-cursor chain iteration under
      `buildScanCands`, `maintPageReclaimable`, `walkListed`, `Pager.Metrics`.
- [ ] 9. `poolFind(n, mutate)`: poolHas/poolTake collapsed onto one
      norm preamble + max-run guard + servable-fit scan
      (folds docs/issues/pool-find-collapse.md).
- [ ] 10. `reusedUnits` counted at one point where the reuse verdict is
      known (folds docs/issues/reused-units-single-counter.md).
- [ ] 11. The three "no map-write window" mechanisms: unify or document
      the layering.
- [ ] 12. Test-side dedups: exact-fit key search, config helpers, the
      subsumed foreign-splice test.
- [ ] 13. Close-out: consolidation scan, ledger close-out
      (promote-then-delete for all three issue docs), plan deletion.
