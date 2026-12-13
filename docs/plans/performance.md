# Architectural Consolidation, Correctness, and Performance Reconciliation

1. [x] Align sidecar header specification, frame-digest contract bindings, simulation toolchain guidance, and model-verified benchmark harnesses without in-loop timer stops.
2. [x] Consolidate `internal/file` and `internal/pager` dual-slot recovery, cross-process verified-slot caching, and physical `WrittenBytes` accounting across adopted meta slots and write windows.
3. [x] Consolidate `internal/node` page validation, leaf entry-header structural guards, single-pass buffered-run verification, and exact overflow-key `SuffixBounds` recomputation.
4. [x] Consolidate `internal/tree` sidecar-chain walking, `SpillDepth` and fresh-adoption enforcement, unary root promotion, `DeleteRange` empty-start and survivor unit-interval conservation, and mutating `Tx` corruption poisoning.
5. [ ] Specialize `internal/node` buffered run rank/point/lower-bound searches, pre-sized `SpillMessage` and `O(S · d log d)` `MergedRun`, `Branch.Fit` dry-run sizing, and `LeafInterleaved` in-place splice paths.
6. [ ] Optimize `internal/tree` and root `pando` buffered write/spill/drain paths, zero-allocation `DeleteRange` message filtering and single-pass chain retirement, selective suffix-bound `mergeCursor` scans, and maintenance verification walks.
7. [ ] Complete four-release benchmark qualification (`v0.1.3`..`v0.2.0`), full verification gates (`vet`, `-race`, `godst` simulation and DPOR, `stipulator`, targeted `gomutant` probes), documentation reconciliation, and plan retirement.
