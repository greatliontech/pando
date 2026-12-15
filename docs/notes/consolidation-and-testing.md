# Whole-Repository Consolidation, Test-Harness Architecture, and Exhaustive Verification

Temporary working specification and close-out audit checklist paired with `docs/plans/plan.md`. Both documents (along with the user-retired `docs/issues/` queue) are deleted once every structural invariant and verification gate below is satisfied on disk.

---

## 1. Package DAG and Canonical Per-Package Test Architecture

`pando` enforces a strict five-package acyclic import DAG:

- `internal/file` (leaf: meta-slot codecs, dual-slot recovery, XAES-256-GCM AEAD)
- `internal/node` (leaf: slotted `4..64 KiB` frames, leaf/branch/sidecar/overflow codecs, frame digests)
- `internal/pager` (`-> {file, node}`: `4096 B` shadow-paging allocator, RPL, VFS, `MemoryVFS`, `Coordinator`, caches)
- `internal/tree` (`-> {node}`: COW B+tree and `BranchBuffered` B-epsilon engine over `PageReader`/`PageWriter`)
- `pando` (`-> {file, node, pager, tree}`: multi-tree `DB`, `View`, `Update`/`UpdateScoped`, maintenance, `Snapshot.CloneTo`)

Because Go white-box tests execute inside their owning package (`package file`, `package node`, `package pager`, `package tree`), a shared cross-package test framework importing `pager`, `tree`, or `pando` would violate the import DAG with cycles, while a leaf-only helper package cannot express `PageReader`/`PageWriter`, `VFS`, or `DB`.

Instead, each package owns **one canonical white-box test harness and reference oracle**, single-concern micro-test files fold into their owning domain `*_test.go` files, and top-level `Test*`, `Fuzz*`, and `Benchmark*` symbol names remain stable so all `.stipulator` witness bindings (which key on package + function name, never filename) and multi-release `benchstat` series pair without drift:

| Package | Canonical White-Box Harness | Canonical Property / Fuzz / Simulation Entrypoints |
| :--- | :--- | :--- |
| `internal/file` | Slot/AEAD builders in `meta_test.go` and `xaes_test.go` | `TestPropMetaCodecBijectionAndDamageDetection`, `TestPropRecoverDualSlotAlgebra`, `TestPropEncryptedMetaAndDomainAAD`, `FuzzMetaUntrustedBytes`, `FuzzRecoverStoreUntrustedBytes`, `FuzzCipherRecoverAndOpenUntrustedBytes` |
| `internal/node` | `builtPages` and `readEverything` in `rot_test.go`, `validateAny` and `writeEverything` in `validate_test.go`, and edge-key generators in `prop_fuzz_table_test.go` | `TestPropLeafStatefulAlgebra`, `TestPropLeafSegregatedSharedPrefixAndHeads`, `TestPropBranchRoutingAndBufferedAlgebra`, `TestPropMergedRunPairwiseArrivalStability`, `FuzzNodeCorruptPageNoPanic`, `FuzzDecodersNeverPanic`, `FuzzValidatedPagesAreWriterSafe` |
| `internal/pager` | `memVFS` in `crash_test.go` + `recordingVFS` in `cache_coalesce_test.go` (`fastMemVFS` retained strictly for lock-free `BenchmarkCommitWritebackCoalescing`) | `TestPropPagerReclaimPinAndCrashStateMachine`, `TestPropPagerSavepointEpochAndWindowRollback`, `TestPropCoordinatorSlotTableAndCommits`, `FuzzPagerReclaimConservationConsumeAndInterval`, `FuzzPagerCorruptRPLChainAndExtentUntrustedBytes` |
| `internal/tree` | Single unified `memPager` in `tree_test.go` (absorbing all six bespoke wrapper pagers and counting readers) | `TestPropTreeStatefulOracle`, `TestPropTreeMultiEpochSavepointCollapseAndFaults`, `TestPropCursorBoundsPrefixAndSuffixStateful`, `TestPropCursorReusedSeekOracle`, `TestPropEstimateSpanMonotonicityAndBounds`, `FuzzTreeStructureCompletenessAndExtents`, `FuzzSeparatorTruncation` |
| `pando` | `fixture_test.go` (`openOrCreate`, `openTemp`, `mutateDiskFrame`, `rotAt`, `stallCommitter`, `runCoBatched`, `runCoScoped`, `assertScrubClean`) + `simVFS` (`simvfs_oracle_test.go`) | `TestPropDBMultiTreeSnapshotMaintAndClone`, `TestPropGroupCommitBatchEquivalence`, `TestPropConcurrentReadersAndScopedWriters`, `FuzzBatchEquivalenceIsolationAndScopes`, `FuzzStrategyConfigAndWalkCompleteness`, `FuzzDBCorruptPageAndSlotVerdicts`, and `-tags dst` `TestDST*` / `TestDSTExplore*` |

---

## 2. Production Code Consolidation Inventory

Every duplicate walker, superseded wrapper, test-only helper living in production files, and timer-stopping `b.Loop()` benchmark arm across the cumulative delta must be eliminated:

1. **`internal/file` (`meta.go`):**
   - Delete orphaned `SlotEnvelopeValid` and `RecoverWithCipher`; unify callers on `RecoverSlots` and `RecoverStoreSlots` (keeping `BenchmarkRecoverWithCipher` named identically for multi-release `benchstat` pairing while calling `RecoverSlots`).
2. **`internal/node` (`branch.go`, `branch_segregated.go`, `branch_buffered.go`, `leaf_segregated.go`, `node.go`, `relocate.go`, `suffixbounds.go`, `validate.go`):**
   - Delete callback-based `Children` walkers (`BranchPlain.Children`, `BranchSegregated.Children`, `BranchBuffered.Children`, `segbChildren`, and `branch.Children` interface method); unify all child enumeration on `AppendChildren` and `AppendBranchChildren` (updating `internal/node/verdict_shims_test.go` and external test callers).
   - Delete orphaned `HasMarkedSeps`.
   - Delete `(BranchBuffered).BufferLowerBound` and `SidecarLowerBound`; unify buffered-run positioning on `BufferSeek` and `SidecarSeek`, and retarget `REQ-format-message-encoding` in `.stipulator/bindings/format.textproto` from `SidecarLowerBound` to `SidecarSeek`.
   - Delete `ValidateSidecar` convenience wrapper; unify callers on `ValidateSidecarMessages(..., nil)`.
   - Delete zero-production-caller wrappers `segbDir` (unifying on `segbDirAt`), `segbSlot` (unifying on `segbSlotAt`), and `getHead4` (unifying on `getHead4At`), and relocate test-only `runAppend`, `boundRegion`, `segbHeapBase`, and `segVregEnd` out of production files into their owning `internal/node/*_test.go` files.
3. **`internal/pager` (`verified.go`, `rpl.go`, `coord.go`, `defrag.go`):**
   - Delete orphaned `(*frameVerified).clearUnit` and `(*extentVerified).clearUnit`; unify single-unit and multi-unit invalidation on `clearRange(first, n)`.
   - Delete zero-production-caller wrapper `(*Pager).decodeRPLSeg`; unify tests on `decodeRPLSegInto(id, raw, nil)`.
   - Delete zero-production-caller wrappers `(*Coordinator).AcquireWriter` / `(*Coordinator).makeWriterRelease` (unifying callers on `AcquireWriterDirect` + `ReleaseWriter`), `(*Coordinator).ReadStabilizedSize` (unifying `coord_test.go` on `readStabilizedSizeWithSeq`), and `(*Pager).DefragTargets` (unifying `image_maint_test.go` and `BenchmarkUnitDefragTargets` on `DefragTargetsScratch`).
4. **`internal/tree` (`interfaces.go`, `buffered.go`, `maint.go`):**
   - Remove unused `SetSidecar` from `tree.BufferedBranch` (retaining `node.BranchBuffered.SetSidecar` for `internal/node` codec tests and typing `internal/tree` test shims directly on `node.BranchBuffered`).
   - Delete zero-production-caller wrappers `(*Tree).spill` (retargeting tests onto `spillAdopt`), `(*Tree).spillHead` (retargeting tests onto `spillHeadAdopt`), `(*Tree).bufferedRun` (retargeting tests onto `bufferedRunInto(id, b, nil)`), and `(*Tree).Relocate` (retargeting tests onto `RelocateRange`).
   - Delete zero-production-caller wrappers `(*Tree).ReachRecords`, `(*Tree).ReachRecordsContext`, and `(*Tree).ScrubRecords`: retarget fail-closed reach callers onto `ReachDedupContext`, retarget fault-continuation (`unreadable` hook) and scrub callers onto `ScrubRecordsContext`, and inline `visitRecords` directly into `ScrubRecordsContext`.
5. **Root `pando` benchmark loop hygiene (`bench_test.go`, `clone_test.go`, `encryption_bench_test.go`):**
   - Convert the five benchmark arms that call `b.StopTimer()` / `b.StartTimer()` (`BenchmarkBulkLoad`, `BenchmarkMaintenance` drop arm, `BenchmarkCloneTo`, `BenchmarkEncryptedViewGet/cold-tree-scan`, and `BenchmarkEncryptedScrubAndCloneTo/clone`) from `for b.Loop()` to `for i := 0; i < b.N; i++`.
6. **Whole-repo dead-symbol and binding-pin verification:**
   - Refresh `.stipulator` `shape_hash` pins via `stipulator pin` + `stipulator verify --no-test` whenever bound implementation or test witness bodies change, and verify zero unused functions, types, or fields across `./...` via `golangci-lint run --default=none -E unused ./...`.

---

## 3. Per-Package Test-Harness and Micro-File Consolidation Inventory

1. **`internal/tree` (`tree_test.go` and callers):**
   - Upgrade `memPager` (`!m.bench`) to support:
     - Nested savepoint epochs (`0` committed `< committed`, `1` savepoint-frozen `[committed, savedFrontier)` or frozen reused units, `2` active writable closure) via `pushSavepoint()` / `rollbackSavepoint()`, per-unit epoch/reuse overrides bounded in `O(min(n, len(overrides)))` (never an `O(n)` loop over untrusted `ValExt` unit counts), and opt-in FIFO RPL reuse of retired committed runs;
     - `FirstAllocEpochAbove` with `batchEpochCalls` counter;
     - Read/judge/alloc counters (`frameReads`, `runReads`, `judgedReads`, `takenUnits`) and optional `onAllocExtent` hook;
     - Deterministic arena/metadata `clone()` for paired negative fault-injection forks on identical committed fixtures.
   - Delete all six existing bespoke wrapper types in `internal/tree` (and introduce zero new wrapper types):
     - `batchEpochPager` (`boundary_cursor_scratch_test.go`)
     - `countingReader` (`span_suffix_test.go`)
     - `pageCountReader` (`fence_quiescent_test.go`)
     - `countingJudgePager` (`sidecar_invariants_test.go`)
     - `licensedWriter` and `allocHookPager` (`maint_test.go`)
2. **`internal/pager` (`cache_coalesce_test.go`, `rpl_test.go`):**
   - Delete duplicate `*memVFS` pwrite recorder `pwriteOrderVFS` in `cache_coalesce_test.go` (unifying on `recordingVFS`), replace `slicesClone` with `bytes.Clone`, and replace `xxh3Sum` in `rpl_test.go` with `xxh3.Hash`.
3. **`internal/node` (`rot_test.go`, `prop_fuzz_table_test.go`):**
   - Wire `StepPlainChildFence`, `StepSegregatedChildFence`, `StepBufferedChildFence`, `BufferSeek`, `BufferEndpoints`, `SidecarSeek`, `SidecarEndpoints`, `AppendChildren`, `AppendBranchChildren`, `VerifyQuiescent`, `ValidateMessages`, and `ValidateSidecarMessages` directly into `readEverything` (and `FuzzNodeCorruptPageNoPanic` reader-verdict checks) so every fuzzed/rotted page exercises all fast-path decoders and steppers.
   - Extend `builtPages` and `TestPropBranchRoutingAndBufferedAlgebra` to cover `> 64` plain-branch separators (`validatePlainCellsLarge64` / `validatePlainCellsTail64`) and `> 64` buffered messages (`validateRunLarge`).
4. **Root `pando` (`fixture_test.go` and callers):**
   - Centralize `openTemp`, `mutateDiskFrame` (handling `NoChecksums`, `Checksums`, and XAES `EncryptionKey` re-sealing), `rotAt`, `stallCommitter`, `runCoBatched`, `runCoScoped`, and `assertScrubClean` in `fixture_test.go`, removing duplicate definitions from individual root test files.
5. **Single-concern micro-test file folding across packages:**
   - Fold fragmented single-concern micro-test files (such as `unitrange_test.go`, `node_test.go`, `drain_oracle_test.go`, `search_semantics_test.go`, `segb_fill_test.go`, `verdict_shims_test.go`, `leaf_window_test.go`, `empty_key_test.go`, `writable_test.go`, `markset_test.go`, `zero_copy_test.go`, `layouts_test.go`) into their owning domain test files (updating any file-name comment citations such as `catalog.go:546` citing `layouts_test.go`) while keeping all top-level `Test*` / `Fuzz*` / `Benchmark*` function symbols and OS build-tag split files (`*_unix_test.go`, `*_windows_test.go`, `*_linux_test.go`, `*_darwin_test.go`) intact.

---

## 4. Visit-Time Kernel Invariants and Exhaustive Verification Matrix

### Governing Contract (`REQ-core-corruption-verdict`, `REQ-batch-failure-isolation`, `REQ-reclaim-conservation`)

Corruption and cross-epoch isolation in COW B+trees are enforced at **visit and shadow/retire/adopt time** (`MaxAllocEpoch` monotonic non-increase `rootMaxEpoch -> parentEpoch -> child/sidecar/extent`, with offline unopened-tree auditing owned by `Scrub` and `SweepLeaked`):

1. **`rootMaxEpoch` and retained-frame epoch enforcement across collapse, savepoint freeze, hint probes, write-tx cursors, and registry/tree rollback (`internal/tree`, `tx.go`, `batch.go`):**
   - `collapseUnaryRoot` updates `t.rootMaxEpoch = curEpoch` whenever unwrapping stops at a surviving non-empty root (rather than leaving an inflated `rootMaxEpoch == 2` on a promoted Epoch-0 or Epoch-1 page).
   - `Tree.FreezeRootEpoch()` clears `wcValid`/`wcPath` and `clearHint()` unconditionally on writable handles across savepoint boundaries and, when `t.dirty && t.root != 0 && t.rootMaxEpoch > 1 && t.w.Writable(t.root, t.runUnits) == nil`, clamps `t.rootMaxEpoch` to `min(t.rootMaxEpoch, t.w.MaxAllocEpoch(t.root, t.runUnits))` (preserving `2` on an empty `t.root == 0` tree).
   - `Tree.hintProbe` under `t.w != nil` verifies `stepFrameEpoch` across every ancestor in `hintStack`/`hintExtra` as well as `hintID` at `hintEpoch` (adding zero work on read-only `View` handles where `t.w == nil`).
   - Write-transaction `Cursor` (`cursor.go`) and `mergeCursor` (`cursor_merge.go`) under `t.w != nil` record each retained frame's loaded epoch (`0`, `1`, or `2` on `c.stack`, `c.leafEpoch`, `m.lv`, sidecar `m.runs`, and `m.leafEpoch`), disable `c.plainWin` (`c.plainWin = 0`) and `mergeCursor.promote` (`lv.reseeks = 0`, keeping per-sidecar `(id, epoch)` entries live in `m.runs`, with `mergeCursor.addRun` retaining `v.side` entries even when `v.n == 0` so empty intermediate/tail `0x07` chain hops stay tracked), gate `Cursor.Value()`'s inline fast-path on `c.t.w == nil` (preserving zero overhead on read-only `View` cursors), and re-verify `stepFrameEpoch` top-down starting from `t.rootMaxEpoch` (clamping and updating each retained level/sidecar/leaf stored epoch `min(curEpoch, storedEpoch) -> hopEp` across `FreezeRootEpoch` boundaries) on seeks, steps (`Next`, `Prev`, `NextLogical`), fence loads, and `Value()` so cross-tree RPL reuse (including Linux `MAP_SHARED` write windows) fails closed with `ErrCorrupt`.
   - `Tree.SetRoot(root, dirty, maxEpoch)` takes `maxEpoch` directly in place (introducing zero `SetRoot`/`SetRootEpoch` wrapper pair and updating the 5 white-box `internal/tree` test callers): `root == 0` sets `t.rootMaxEpoch = 2`; `!dirty` (`root != 0`) sets `t.rootMaxEpoch = 0`; and `dirty && root != 0` sets `ep := min(maxEpoch, 2)` clamped whenever `t.w != nil && t.w.Writable(root, t.runUnits) == nil` to `min(ep, min(1, t.w.MaxAllocEpoch(root, t.runUnits)))` (preserving `2` when `RollbackTo` unfreezes the first savepoint's batch-writable root, clamping still-frozen or non-writable roots to `<= 1`, and never inflating an Epoch-0 root above `0`). `applyOne` captures `ts := tx.snap()` before calling `tx.freezeOpenEpochs()` (covering `tx.regState` when `tx.regReady` plus all open user trees), and `tx.restore` restores `SetRoot` across `tx.regState`, open handles, and `reDropped` handles.
2. **Unified duplicate-retirement and pairwise-disjointness conservation across `Put`, `Delete`, `BranchBuffered` drains, `DeleteRange`, and `RelocateCircuitSlice` (`internal/tree`):**
   - Unify all retired-unit membership queries onto a single `t.anyRetired(first, n)` predicate consulting both `t.dropRetired` and active `t.shadowLog`.
   - Re-entrant `beginLazyRetireTrack` / `endLazyRetireTrack` (entered across `putPlain` post-`appendFast`, `delPlain`, and `enqueueRootTop`, acting as a no-op when an outer `dropRetired` or `shadowLogActive` walk already owns tracking) check `t.anyRetired` directly inside `retireRun`, `adoptChainWalk`, and `collapseUnaryRoot` (parking/returning `ErrCorrupt` without calling `t.w.RetireRun` on overlap, and auto-promoting `t.shadowLog` into `t.dropSet` when `len(t.shadowLog)` reaches a small inline cap or when `removeEmpty` runs).
   - `RelocateCircuitSlice` (`maint.go`) arms `t.dropRetired = &t.dropSet` AND a reusable walk-scoped visited `unitSet` (reset per slice, deleting the redundant `rw.seen map[node.UnitID]struct{}` from `reloWalk`), checking and marking every visited node (`[id, id+runUnits)` in `rw.node` before `visitBudget`/`budgetOK` pauses), sidecar hop (`[p.ID, p.ID+runUnits)` once per visited branch, consolidating `rw.node`'s duplicate `t.chain` walks), and overflow extent reference (`[page, page+units)` in `rw.collect` after gating on `!rw.t.r.Readable(page, units)` in `O(1)` so untrusted 64-bit `ValExt.Len` descriptors never allocate unbounded `unitBlock`s, and before `node.Overlaps(rw.wins, ...)`) against both the visited `unitSet` and `t.anyRetired` so any unreadable, duplicate, or overlapping unit span (same-node, outside-window visited first, straddling, or paused on budget) fails closed immediately with `ErrCorrupt`.
   - Every retirement-capable path (`writableChildEpoch`, `spillHeadAdopt`, `collectAndReset`, `retireChainEpoch`, `removeEmpty` exits including `li < 0` and post-`collapseUnaryRoot` + `checkPromotedRootSurvivors`, `putPlain`, `delPlain`, `enqueueRootTop`, and `RelocateCircuitSlice`) harvests parked `t.checkTC()` verdicts before returning `nil` so duplicate-retirement faults always fail closed with `ErrCorrupt` and poison `t`.
3. **Bounded `0x05` `BranchBuffered` descent depth (`internal/tree/buffered.go`):**
   - `enqueueWithStage`, `deliver`, and `applyOversized` enforce `len(path) < maxDepth`, admitting trees of exact height `maxDepth` (`64` branches + `1` leaf) and failing closed with `ErrCorrupt` on deeper or cyclic `0x05` chains.
4. **Committed-frontier, savepoint-peel, and savepoint-unwind consistency across `Pager` and `Shard` (`internal/pager`):**
   - `Pager.committedReadableHW()` clamps `min(node.UnitID(p.meta.HighWater), p.highWater)` by `node.UnitID(p.stagedShrink / UnitSize)` whenever `p.stagedShrink > 0` (so post-release frontier growth and shard rollbacks never re-expose excised committed tail units), bounding all `Pager` committed-read and `Shadow` paths and initializing immutable `Shard.committedHW` in `Pager.NewShard()`.
   - Before the `len(dirty) == 0` fast return, `Pager.MaxAllocEpoch` and `Pager.FirstAllocEpochAbove` evaluate `[p.committedReadableHW(), node.UnitID(p.meta.HighWater))` while `Shard.MaxAllocEpoch` and `Shard.FirstAllocEpochAbove` evaluate `[s.committedHW, node.UnitID(s.p.meta.HighWater))` (using `Shard`'s immutable `s.committedHW` snapshot so concurrent shard workers remain race-free under `-race`), reporting Epoch `2` for released tail units even on zero-dirty shards or release-only batches.
   - `composeRPL` marks peeled RPL segment allocations `reused = true` so `registerRun` records them in `p.sinceReused` when `p.savedAllocLen > 0`, and `p.prepareCommit()` encapsulates terminal pre-IO release and RPL composition at the start of `Commit`: once `hasPendingRPL` is set, only read/epoch probes, immediate `Commit` retries, `RollbackTo` a pre-`prepareCommit` savepoint, or `Abort` are valid (no post-`prepareCommit` allocations, retirements, or `SaveInto`), with `Savepoint` capturing/restoring `stagedShrink`, `stagedReleased`, `hasPendingRPL`, and `pendingRPL` cleanly across `RollbackTo`.

### Front-Loaded Exhaustive Verification Matrix (Executed Before Review)

| Surface | Mechanism | Required Coverage |
| :--- | :--- | :--- |
| `internal/node` fast-path codecs, fence steppers, seeks, `>64` bitmaps | `rapid` (`TestPropBranchRoutingAndBufferedAlgebra`) + `FuzzNodeCorruptPageNoPanic` + `FuzzDecodersNeverPanic` | `4..64 KiB`, `2..140` separators, `6..96` buffered messages, inline + `KeyExt` ties, `Step*ChildFence` (`ci` in `0..built`), `BufferSeek`, `SidecarSeek`, `Endpoints`, `AppendChildren`, `VerifyQuiescent` |
| `internal/pager` savepoint epochs, `plainCache`, `FirstAllocEpochAbove`, `Shard`, release/peel unwind | `rapid` (`TestPropPagerSavepointEpochAndWindowRollback`) | Plain/checksummed/encrypted (`plainCache`), nested savepoints (depth `<= 4`), `Shard` fold, `FirstAllocEpochAbove` equivalence across `1, 2, 4` units and `maxEpoch = 0, 1, 2`, `ArmRelease` + `prepareCommit` + read-only `NewShard` epoch probes + `RollbackTo(preSP)`/`Abort` under savepoints, post-commit unit conservation, reboot `Open` |
| `internal/tree` multi-epoch savepoints, FIFO RPL reuse, collapse, hints, write-tx cursors, write cache, relocation, fault isolation | `rapid` (`TestPropTreeMultiEpochSavepointCollapseAndFaults`) on unified `memPager` | Two sibling trees sharing `memPager`, all 6 `(Leaf x Branch)` pairs, `4 KiB` & `8 KiB`, `SuffixWidth` `0` & `8`, `Encrypted`, `BufferFence`, `SpillDepth` `0..2`, inline & overflow keys/extents, correlated `Get` hints, live write-tx `Cursor`/`mergeCursor` seeks/steps/`Value()` across sibling RPL reuse, `appendFast` splits, `Delete` / `Put`-drain / `DeleteRange` collapses, `RelocateCircuitSlice`, nested savepoints & rollbacks, exact post-commit `Reach` conservation, plus cloned negative fault-injection (`Ptr0`/child RPL reuse at Epoch 1/2, ancestor/extent hint & cursor reuse, non-emptying/collapse/relocation duplicate retirement, cyclic `0x05`) verifying `ErrCorrupt` and byte-identical sibling live pages |
| Root `pando` multi-closure & parallel-scoped equivalence, corruption verdicts, DPOR schedules | `rapid` (`TestPropGroupCommitBatchEquivalence`) + `FuzzBatchEquivalenceIsolationAndScopes` + `FuzzDBCorruptPageAndSlotVerdicts` + `-tags dst` `TestDSTExploreGroupCommitCollapseRollbackAndReuse` | Multi-leaf trees across plain/segregated/buffered layouts, dropped donor RPL reuse, unary collapse, correlated `Get` hints, registry `CreateTree`/`DropTree`/`DropTreeLenient` + error/panic rollbacks, post-batch `Scrub` `0`-fault conservation, and systematic `godst` DPOR schedule exploration + reopen verification |
| Changed executable invariants | `gomutant ephemeral` | 100% kill rate across every changed production guard in `internal/pager`, `internal/tree`, `tx.go`, and `batch.go` |

---

## 5. Final Audit and Retirement Checklist

Before retiring `docs/notes/consolidation-and-testing.md` and `docs/plans/plan.md`:

- [ ] Every item in Section 2 (production consolidation) verified absent on disk, `.stipulator` pins refreshed via `stipulator pin` + `stipulator verify --no-test`, and `golangci-lint run --default=none -E unused ./...` clean.
- [ ] Every item in Section 3 (per-package test-harness and micro-file consolidation) verified on disk (`0` remaining wrapper pagers/counting readers in `internal/tree`; `pwriteOrderVFS`/`slicesClone`/`xxh3Sum` removed in `internal/pager`; shared helpers centralized in `fixture_test.go`; single-concern micro-test files folded; zero `StopTimer`/`StartTimer`/`ResetTimer`/`time.Now` inside `for b.Loop()`; `//gofresh:pure` and `const` error-sentinel rules intact).
- [ ] Every test suite and `gomutant ephemeral` probe in Section 4 passing (`-rapid.checks=500`, targeted fuzz bursts, `godst` `ExploreTest`).
- [ ] Five-round four-release `benchstat` qualification (`v0.1.3`..`v0.2.0`), `pprof` CPU/alloc hotspot audit, and `pew` baseline refresh (`pew status` reporting `0` stale and `0` unverifiable) completed under `mlock quiet` with all scratch binaries and profile blobs cleaned up.
- [ ] All local verification gates green: `gofmt`, clean `go mod tidy`, eight-target cross-OS stock `go vet` (`{linux, darwin, freebsd, windows} x {amd64, arm64}`), `stipulator pin` + `stipulator verify --no-test`, `godst vet -tags dst`, `./scripts/test-dst.sh`, `godst test -tags dst -race` (`ExploreTest`), and stock `go test -race ./...`.
- [ ] `docs/architecture.md`, `docs/specs/*.md`, and `AGENTS.md` checked for consistency (removing `& Issue Queues` and the `docs/issues/README.md` bullet from `AGENTS.md`); user-retired `docs/issues/` (`deferred-close-out-campaigns.md` and `README.md`), `docs/notes/consolidation-and-testing.md`, and `docs/plans/plan.md` deleted in the final close-out commit; `git log -p origin/main..HEAD`, `go.mod`, and `git status` audited for zero leaks or local overrides before requesting push approval.
