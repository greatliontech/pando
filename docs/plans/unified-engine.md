# Unified storage engine plan

- [x] 1. Spec reset, fixed 4 KiB allocation unit, strategy/history-store pruning, and AST meta-police removal
  - [x] 1.1 Rewrite `docs/specs/*.md` into concise falsifiable `REQ-*` clauses (`page linkage` term, fixed 4 KiB units, `NodeSizeExp` `0..4`, `REQ-core-cursor-order`, `REQ-core-bulk-load`, `REQ-core-estimate-span`, `REQ-core-suffix-scan`, `REQ-format-leaf-extent-count`, `REQ-format-separator-truncation`, `REQ-batch-scope-write` invariant kind) and retire `history-store.md`, `REQ-core-reserved-names`, `REQ-format-block-cohort`, `REQ-strat-structure-replace`, and `REQ-strat-read-return`
  - [x] 1.2 Remove sub-4K unit cohort machinery, `ErrReservedName` / `\x00history` validation, `spike/`, `comparebench/trace/density_test.go`, and the three AST meta-police tests; move `vfs` off `pando.Options` and replace writable `errBufFence` with a zero-size value error
  - [x] 1.3 Reconcile `stipulator` retirements, pins, bindings, and Chunk 2/3 gap declarations; pass tests, `-race`, `stipulator check`, and mutation probes
- [ ] 2. Root package decomposition, hot-path read/sweep/separator physics, and structural consolidations
  - [ ] 2.1 Split `db.go` (`db.go`, `batch.go`, `stats.go`), `maint.go` (`sweep_scrub.go`, `compact_defrag.go`, `maint_loop.go`), and `tx.go` (`tx.go`, `catalog.go`, `tree_handle.go`)
  - [ ] 2.2 Eliminate warm `View` read/cursor allocations (`0 allocs/op` via cached `tcFn`, direct `pinSnap`, pooled cursors with `race`-tag parity, and non-escaping group decode sinks)
  - [ ] 2.3 Implement leaf-header `ExtentCount` (`REQ-format-leaf-extent-count`) and logical-key-aware leaf/bulk-load split pivots (`REQ-format-separator-truncation`)
  - [ ] 2.4 Fold `consolidation-candidates.md` (`node.SameLogicalKey`, single-pass `walkReach` leaf hook, `node` layout enumeration check, unified create-then-install VFS helper), measure via `pew` + `pprof`, retract Chunk 2 gaps, and delete `consolidation-candidates.md`
- [ ] 3. `EstimateSpan` and `SetSuffixBounds` primitives, `go1.27.4-dst.17` window-mmap / `Sometimes` / sparse `ENOSPC` simulation, witness pass, mutation close-out, and release
  - [ ] 3.1 Implement `(*Tree).EstimateSpan(lo, hi)` (`REQ-core-estimate-span`) and `(*Cursor).SetSuffixBounds(min, max)` (`REQ-core-suffix-scan`) across plain and buffered trees with property/oracle tests
  - [ ] 3.2 Delete `internal/pager/vfs_gate_dst.go`, migrate `dst_*_test.go` and `scripts/test-dst.sh` to `go1.27.4-dst.17`, add `//go:build dst` `simulation.Sometimes` fault hooks, and add sparse `LimitDisk` mid-commit `ENOSPC` schedules
  - [ ] 3.3 Add placement-starvation wedge rotation fixture (`wedge-starvation-fixture.md`), complete `stipulator` property/structural witness bindings (`witness-pass.md`), run full close-out `gomutant` campaigns (`deferred-close-out-campaigns.md`), add `.semrel.yaml` and `.github/workflows/{ci.yaml,next.yaml,release.yaml}`, delete resolved issues and plan, and release `pando`
