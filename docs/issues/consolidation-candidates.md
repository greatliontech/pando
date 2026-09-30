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
- **The chain drain's k-way merge and the node tier's two-run
  merge are one ordered merge**: `mergedRunView`
  (`internal/tree/buffered.go`) merges a sidecar chain's runs and the
  in-page run oldest-first on equal keys — the same rule `mergeMsgs`
  (`internal/node/branch_buffered.go`) applies to two runs as
  slices, encoded the opposite way (strict less-than over runs
  indexed oldest-first against at-most with the older run on the
  left); one exported ordered-merge primitive in `node` over
  collected slices would serve both arities. Relatedly (PERF,
  measured before it lands), the chain drain re-decodes every live
  run's head on every output step where the two-run path decodes
  each message once.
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
