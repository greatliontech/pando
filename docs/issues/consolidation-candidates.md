# Consolidation candidates surfaced by the collapse pass

Lands: user decision — except the three spec-tier bullets marked
`Lands: 5`, slotted into docs/plans/consumer-asks.md (the Stats and
read-only contracts frozen together).

The structural-collapse opportunities the consolidation pass's
reviews surfaced and did not land — each self-contained, independent,
and awaiting the user's scheduling call. (What the pass landed or
retired is git's history.)

## Code collapses

- **The reach walk reports its own run length**: a node frame's unit
  run has three sources that must agree — the tree's own `runUnits`,
  the `node.Config` `eachTree` hands each callback for
  `FrameUnits()` (its callbacks' only use of it), and
  `registryFrameUnits` for the registry's walk — and every engine
  consumer of `Reach` expands each frame head by the length the tree
  already holds (the tree package's tests count heads or runs and
  can ignore the reported length). `Reach` reporting
  `(head, runUnits)` from the tree deletes `registryFrameUnits`, the
  callback's config parameter and the `frames(runUnits)` closure
  factories, and makes a run-length/geometry mismatch
  (REQ-maint-sweep's data-loss class: a live run's tail units marked
  unreachable) unrepresentable.
- **A tree built from a catalog entry at one site**: `tx.tree`
  repeats the writer-if-`tx.w`-else-reader choice `resetRegistry`
  owns for the registry; the rollback rebuild composes a writer
  from an entry by hand (always a writer, with the per-tree counter
  set), and `eachTree` a reader (never a counter); one per-entry
  constructor carrying the attribution each site wants — the
  per-tree counter set for the handle and the rollback, none for
  the walk — would cover the three.
- **The phase-walk shape outside the collapsed family**:
  `branch_buffered.go`'s `runAppend`/`runSearch` (`sort.Search` for
  "first > key, step back") and `internal/tree/write.go`'s two
  hand-rolled descending searches repeat the last-<= walk; the
  hand-flattened leaf `Search` prologues stay deliberate
  (profile-driven) duplicates of `phase1`'s loop.
- **Region walks**: `reloWalk.winOverlap`'s window-membership
  bisection (`internal/tree/maint.go`) and `poolExcise`'s range cut
  (`internal/pager/rpl.go`) are structurally similar interval walks —
  lower confidence.
- **One `bufGeom(c, page)`**: `bufWindow`, `fenceOff`, and `sidOff`
  each independently derive `contentEnd - prefix - 8*count` from the
  page header — three parallel derivations of one buffer-region
  geometry.
- **Foreign-page guard predicate**: the `pageType(page) != l.Type()`
  clause is hand-repeated at every branch-layout entry point
  (`branch_plain.go`, `branch_segregated.go`, `branch_buffered.go`);
  one shared predicate would collapse them. Relatedly,
  `BranchSegregated.InsertSep`/`DeleteSep` remain the only
  hand-written guard-plus-delegate pairs over the shared splice
  bodies, and `spliceGuarded` uses its receiver only for
  `Type`/`BufferCount`.
- **`DeleteSep`'s `[]ExtentRef` return is vestigial surface**: zero
  production callers repo-wide (consistent with the no-merge
  contract), nil-by-construction in the segregated and buffered
  layouts; the `interfaces.go` "caller routes them to Retire"
  sentence describes a contract nothing exercises.
- **`ensureGate()`**: the gate-validity cluster appears verbatim at
  three sites (`rpl.go` x2, `defrag.go`).
- **`maintWindow` lacks the frontier clamp** every other pool judge
  runs (`clipHi`) — a belt gap foreclosed by doRelease's run split;
  one call closes it. (Sibling probe gap, PERF-ONLY: over-normalizing
  poolHas's cadence trigger to exact changes no verdict — the
  lazy-serving invariant is deliberately pinned only in the
  under-normalizing direction, so that mutant class is equivalent-
  for-correctness.)
- **The reclaim work counters' verdict-site discipline**: `place`'s
  and `pullFree`'s counters are written from both the committer and
  shard workers under `allocMu`; candidate: the verdict-site
  single-counting shape `reusedUnits` landed.
- **Shard allocations drop the reuse verdict**: shard-allocated
  reused pages never enter `sinceReused` — correct today (shard
  `Writable` rides its own eligibility), but two divergent
  eligibility rules for one concept.
- **`kindOfType`'s default arm duplicates the branch arms** and no
  fixture builds an unlisted type — a `default → kindLeaf` mutation
  would survive; pin the unknown-type policy or keep the
  documentation-shaped enumeration.
- **Two tiers of read-only refusal**: `internal/tree`'s own write
  guards (second sentinel) are unreachable through the public
  surface behind the root gate — defense-in-depth or collapse. The
  scoped transaction's registry is one use of the belt: built as a
  reader because a deferred-registry transaction routes every
  registry mutation to an intent, so a dropped intent guard would
  fail loudly as a read-only write instead of vanishing under the
  never-published worker root; nothing tests the reader shape
  itself (a writer there measured equivalent), so the belt's
  disposition here decides whether that shape gets pinned or goes.
- **Behind-cursor refusal double-encoded**: `buildScanCands` bounds
  its walk at the cursor AND `targetedTake` refuses behind-cursor
  candidates (self-described defense in depth) — neither observable
  while the other stands.
- **One slot-forging idiom in the pager tests**: `magicBytes()`
  hand-duplicates `internal/file`'s magic while `TestVersionGate`'s
  digest-coherent arm forges via `file.EncodeMeta`.
- **Plain branch as a `p == 0` segregated page**: the two branch
  decode bodies differ only by the prefix-assembly arm; the
  unification would collapse the deliberately duplicated decode
  twins (each `DecodeAll`'s comment carries the measured reason the
  direct extraction stays out) without an extracted per-separator
  call.
- **Two open-coded buffer-window 0xAA fills** in the buffered-branch
  tests fill a BUILT page's buffer window region — a different
  operation from `dirtyPage`'s whole-fresh-page fill, which is why
  they were not folded onto it; a `dirtyWindow` helper would name
  the distinction.
- **`forceSlab` is a mutable package global** with defer-restore at
  three test sites — safe only because no caller is parallel.

## Spec-tier candidates (relayed from reviews; spec wins by default)

- (`Lands: 5`) A read-only-refusal requirement: neither `overview.md` nor
  `concurrency.md` states that a View closure's writes are refused
  (six entry points and four tests pin `ErrReadOnly` with the
  contract unwritten); candidate home: a requirement alongside
  `REQ-batch-scope-write`.
- (`Lands: 5`) The reuse counter's denomination: `ReusedUnits` counts units
  SERVED (flushed bump tails excluded) only per its doc comment; a
  reclamation.md clause would make served-vs-acquired contract.
- (`Lands: 5`) The write-attribution decomposition contract (kind set, Snapshot
  monotone-consistency, total-derives-from-columns) lives only in
  doc comments; REQ-format-units covers denomination, not
  decomposition.
