# Consolidation collapses queued from the mutation-triage reviews

Structural collapse opportunities surfaced and reviewed during the
survivor-remediation change sets; each sketch below is
self-contained. Every item is a production change set of its own
(loop, perf pair, profile slot per the method).

- **One `binarySearch(n, cmp) (int, bool)`** replacing the twin
  `findIdx` bodies in the plain and segregated branch layouts (and a
  third sibling in the node package's phase walk); also delete the
  vestigial named-return `idx` stores both twins carry — the collapse
  makes the dead-store attestation class unrepresentable instead of
  attested.
- **The buffered-branch reset body** (window check, run reset,
  guarded fence reset) appears verbatim in `initBuffer`,
  `ResetBuffer`, `DrainBuffer`, and as a variant in `DrainSpilled`;
  collapse onto `initBuffer`.
- **A guarded-splice helper** for the buffered branch's
  `InsertSep`/`DeleteSep` (type+sidecar guard, empty-buffer check,
  body, re-init — the identical four-step shape twice).
- **`Tree.writable()`**: the read-only + scope guard prologue is
  copy-pasted six times across the root Tx surface (`CreateTree`,
  `DropTree`, `Put`, `Load`, `DeleteRange`, `Delete`) — one guard,
  one mutation site, one spec row.
- **`DecodeAll` looping over `SepAt`** in both branch layouts
  (duplicated span/ovf/prefix assembly).
- **`DecodeMeta`'s provably-dead `!isMeta` operand**: have
  `ClassifyMeta` return an ok checked once (the operand guarantees a
  permanent equivalent mutant as written).
- **Three mechanisms expressing "no map-write window"** (the
  `forceSlab` test global, capability absence, the build gate) —
  unify or document the layering.
- **`reusedUnits` dual counters** — landed: counting moved to the
  verdict-minting sites with both denominations pinned exactly.
- **Four copies of the from-the-cursor chain scan**: `buildScanCands`,
  `maintPageReclaimable`'s containing-entry walk, `walkListed`, and
  `Pager.Metrics`' raw-chain walk each re-implement the segment/entry
  iteration from the cursor with their own marker/cursor guards,
  subtly different — one `walkFromCursor(f)` collapses them (landed;
  the pool serving scan itself measured too hot to share — see the
  chunk-9 retirement below).
- **Test-side**: the exact-fit key search duplicated twice in the
  branch guard tests; three near-identical config helpers; the old
  foreign-splice test largely subsumed by the cross-layout sweep.
- **Write-attribution five-names**: `unitKind`/`kindOfType`/
  `countUnits`/`UnitCounters`/`UnitKinds` express one concept
  (per-kind write attribution) across `internal/tree/tree.go`, with
  the atomic/plain mirror pair's five columns hand-duplicated in
  three places (the struct pair, `Snapshot`, `countUnits`'s switch) —
  a column mutation in `Snapshot` is caught only by an exact-total
  oracle.

Surfaced during the pass (reviewer candidates, awaiting the user's
scheduling call — not slotted into the plan's chunks):

- **The phase-walk shape outside the collapsed family**:
  `branch_buffered.go`'s `runAppend`/`runSearch` (`sort.Search` for
  "first > key, step back") and `internal/tree/write.go`'s two
  hand-rolled descending searches (~:325, ~:613) repeat the
  last-<= walk; the hand-flattened leaf `Search` prologues stay
  deliberate (profile-driven) duplicates of `phase1`'s loop.
- **Region walks** at `internal/tree/maint.go` (~:182) and
  `internal/pager/rpl.go` (~:909) — lower confidence.
- **One `bufGeom(c, page)`**: `bufWindow`, `fenceOff`, and `sidOff`
  each independently derive `contentEnd - prefix - 8*count` from the
  page header — three parallel derivations of one buffer-region
  geometry.
- **Foreign-page guard predicate**: the `pageType(page) != l.Type()`
  clause is hand-repeated at every branch-layout entry point
  (`branch_plain.go`, `branch_segregated.go`, `branch_buffered.go`);
  one shared predicate would collapse them. Relatedly,
  `BranchSegregated.InsertSep`/`DeleteSep` remain the only
  hand-written guard-plus-delegate pairs over the same shared splice
  bodies (`spliceGuarded` minus two clauses), and `spliceGuarded`
  uses its receiver only for `Type`/`BufferCount`.
- **`DeleteSep`'s `[]ExtentRef` return is vestigial surface**: zero
  production callers repo-wide (consistent with the no-merge
  contract — the engine never deletes separators outside tests), and
  nil-by-construction in the segregated and buffered layouts (marked
  pages refuse the splice). The `interfaces.go` "caller routes them
  to Retire" sentence describes a contract nothing exercises.
- Chunk 12 note: `TestBufferedAPIsForeignPageSweep` is the sole
  killer of the buffered splice's type clause — the foreign-splice
  test subsumption must preserve that binding.
- **The behind-cursor refusal is double-encoded**: `buildScanCands`
  bounds its walk at the cursor AND `targetedTake` refuses
  behind-cursor candidates (self-described defense in depth) — one
  spec clause (REQ-reclaim-targeted's cursor bound) in two guards,
  neither observable while the other stands. Decide: keep the
  documented defense-in-depth or collapse to one.
- **`ensureGate()`**: the `if !p.gateValid { p.gateAnchor, p.gatePins
  = p.reclaimGate(); p.gateValid = true }` cluster appears verbatim
  at three sites (`rpl.go` x2, `defrag.go`).
- The `poolFind` collapse RETIRED by measurement: sharing the
  servable-fit scan cost +7-10% on judge-hit-dominated fragmented
  churn (one call per early-exit hit) even with the norm triggers
  and certain-miss guard inline — the scan stays deliberately
  duplicated (comment at `poolHas`), the frontier clamp collapsed
  onto the inline `clipHi` at all three sites, and scan agreement is
  pinned behaviorally by the serving-invariant tests. `maintWindow`
  remains a fourth pool walk WITHOUT the clamp (belt gap, foreclosed
  by doRelease's run split) — a `clipHi` call there would close it.
- **`forceSlab` is a mutable package global** with defer-restore at
  three test sites — safe only because no caller is parallel;
  pre-existing.
- **The reclaim work counters' verdict-site discipline**: `place`'s
  `mPoolServes`/`mFrontierAllocs` and `pullFree`'s counters are
  written from both the committer and shard workers under `allocMu`
  (ownership comment now says so) — candidate: adopt the same
  verdict-site single-counting shape `reusedUnits` landed.
- **Shard allocations drop the reuse verdict**: `Shard.AllocRun` and
  `AllocFrames` discard it, so shard-allocated reused pages never
  enter `sinceReused` — correct today (shard `Writable` rides its
  own eligibility), but two divergent eligibility rules for one
  concept; collapse or state at the drop site why the verdict is
  unneeded.
- **`kindOfType`'s default arm duplicates the branch arms**: the
  explicit `PageBranch*` cases and `default: return kindBranch` are
  the same verdict, and no fixture builds an unlisted type — a
  `default → kindLeaf` mutation would survive. Decide: keep the
  documentation-shaped enumeration or pin the unknown-type policy.
- **Two tiers of read-only refusal**: `internal/tree` carries its own
  write guards (`write.go`, `load.go`, `rangedel.go`, `drop.go`) with
  its own `tree.ErrReadOnly` sentinel, now unreachable through the
  public surface behind the root gate — decide defense-in-depth
  (document the layering) or collapse.
- **One slot-forging idiom in the pager tests**: `crash_test.go`'s
  `magicBytes()` hand-duplicates `internal/file`'s magic while
  `TestVersionGate`'s digest-coherent arm forges via
  `file.EncodeMeta` — collapse onto one forge helper.
- **Plain branch as a `p == 0` segregated page**: the two branch
  decode bodies differ only by the prefix-assembly arm; modeling the
  plain layout as segregated-with-empty-prefix would unify them
  without the extracted-call cost that retired the DecodeAll/SepAt
  collapse. (The buffered layout inherits segregated's decode by
  embedding — no third copy exists.)

Lands: the active consolidation-collapses plan (items are
independent and land one chunk at a time)
