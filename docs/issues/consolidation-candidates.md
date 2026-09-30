# Consolidation candidates surfaced by the collapse pass

Lands: 10 for the code collapses (docs/plans/consumer-asks.md — each
lands as its own change set, a candidate retired by measurement
staying documented as deliberate duplication); the three spec-tier
bullets marked `Lands: 5` land with the Stats and read-only
contracts frozen together.

The structural-collapse opportunities the consolidation pass's
reviews surfaced and did not land — each self-contained and
independent. (What has landed or been retired is git's history.)

## Code collapses

- **The spill's tail append** (PERF, measured before it lands): the
  spill feeds an already-sorted merged stream through `runAppend`,
  paying a binary search per message where a tail append would do.
- **The buffered run's dual return**: `bufferedRun`
  (`internal/tree/buffered.go`) answers `(nil, count)` for a plain
  in-page run — callers index `BufferAt` directly — or `(view, len)`
  for a chain's merged view, pushing a two-way accessor into every
  caller (the merge cursor's `msgKey` closure among them); one
  accessor returned by the view would remove that fork.
- **Two parallel deep-copy loops over buffered messages**:
  `collectAllMsgs` and `collectMsgs` (`internal/tree/buffered.go`)
  copy a run's messages out of their pages by the same loop; one
  copy over whichever run is active would serve both.
- **Region walks**: `reloWalk.winOverlap`'s window-membership
  bisection (`internal/tree/maint.go`) and `poolExcise`'s range cut
  (`internal/pager/rpl.go`) are structurally similar interval walks —
  lower confidence.
- **Foreign-page guard predicate**: the `pageType(page) != l.Type()`
  clause is hand-repeated at every branch-layout entry point
  (`branch_plain.go`, `branch_segregated.go`, `branch_buffered.go`);
  one shared predicate would collapse them. Relatedly,
  `BranchSegregated.InsertSep` and `BranchBuffered.InsertSep` are
  hand-written guard-plus-delegates over the shared splice body.
- **One subset rebuild behind every separator removal**: the tree
  removes separators in three places by one motion — rebuild the
  branch from a surviving separator list with a chosen ptr0,
  recompute bounds, retire what the rebuild unreferences —
  `removeEmpty`'s two arms (`write.go`: the leftmost child promoted
  to ptr0, and the general index, which retires the dropped
  separator's own key extent) and the range delete's surviving-subset
  rebuild (`rangedel.go`: many separators dropped at once, the
  promoted first survivor's key extent retired, staged before the
  copy). One helper over (separators, ptr0) sized for both retire
  shapes would serve all three.
- **Two tree-tier guard pairs protecting `Build`-based rebuilds are
  twins**: `removeEmpty`'s sidecar and buffer-count guards
  (`write.go`) are self-described twins of `pushSep`'s rebuild
  fallback guards; each is load-bearing — a rebuild of a
  message-carrying buffered page would drop writes, and no node-tier
  guard covers `Build` — so the collapse is one guard both rebuilds
  call, never a deletion.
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
- **The bar-change invalidations of the targeted candidate cache
  look vestigial**: five sites (`SetBestFitPlacement` and its
  siblings in `internal/pager/pager.go`, the defrag circuit's bar
  set in `defrag.go`) invalidate the cache because "its cached
  placeability was judged under the old bars", but the build bakes
  no placeability in and every take judges `servableFit` live under
  the bars binding that allocation; if no other role exists, the
  five invalidations cost a rebuild for nothing and their comments
  are wrong — verify, then delete or correct.
- **One slot-forging idiom in the pager tests**: `magicBytes()`
  hand-duplicates `internal/file`'s magic while `TestVersionGate`'s
  digest-coherent arm forges via `file.EncodeMeta`.
- **Plain branch as a `p == 0` segregated page**: the two branch
  decode bodies differ only by the prefix-assembly arm; the
  unification would collapse the deliberately duplicated decode
  twins (each `DecodeAll`'s comment carries the measured reason the
  direct extraction stays out) without an extracted per-separator
  call.
- **Three open-coded 0xAA fills of a BUILT page's buffer region** in
  the buffered-branch tests — two fill the whole window, the drain
  test's `dirtyGaps` fills each run's free gap between its used bytes
  and its slot table — a different operation from `dirtyPage`'s
  whole-fresh-page fill, which is why they were not folded onto it;
  a `dirtyWindow` helper (with the gap fill as its narrower form)
  would name the distinction.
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
