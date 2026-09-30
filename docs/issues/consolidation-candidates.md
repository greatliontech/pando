# Consolidation candidates surfaced by the collapse pass

Lands: user decision — except the three spec-tier bullets marked
`Lands: 5`, slotted into docs/plans/consumer-asks.md (the Stats and
read-only contracts frozen together).

The structural-collapse opportunities the consolidation pass's
reviews surfaced and did not land — each self-contained, independent,
and awaiting the user's scheduling call. (What the pass landed or
retired is git's history.)

## Code collapses

- **One layout mapping**: `layoutBytes` (public enum → record byte),
  `layoutsOf` (record byte → layout implementation) and
  `treeConfigOf` (record byte → public enum) in `tx.go` are three
  hand-written views of one mapping; a single table would make a
  forward/inverse mismatch unwritable.
- **One registry walk**: `eachTree` (`maint.go`, walking and
  decoding registry records for the leak sweep's reachability marking
  and the scrub) and
  `(*Tx).trees` (the name walk every transaction kind enumerates
  through) are two registry walks at different altitudes; `eachTree`
  could be built on `trees` plus `resolve`, or both on one record
  cursor.
- **One weighted-median pivot**: `balancedPivot` and
  `balancedSepPivot` (`internal/tree/write.go`) are the same
  halve-the-byte-weight loop with different per-item weights (+24 for
  entries, +10 for separators) and different pivot conventions (the
  entry pivot is the count of the left half, the separator pivot is
  the promoted median's index); one helper over a weight function and
  an index offset would serve both.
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
  surface behind the root gate — defense-in-depth or collapse.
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
