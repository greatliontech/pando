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

- **A run's trailer read three ways**: the spill's capacity
  arithmetic and the drain's sizing (`internal/node/branch_buffered.go`)
  and three tests (`branch_buffered_test.go`'s gap fill and its
  window-tightness check, `sidecar_test.go`'s capacity-edge arm)
  read a run's count and used bytes from the trailer separately; one
  `runMeta(b, hi) (cnt, used)` would serve them. Relatedly, the
  tree's merged view counts every run (`BufferCount` plus each
  `SidecarCount`) to size its scratch and then walks the same runs to
  collect — a live candidate: one counting walk, or a collection that
  grows the scratch, measured against the up-front sizing before it
  lands.
- **`DrainSpilled` has no production caller**: the node tier's
  depth-1 spilled drain (`internal/node/branch_buffered.go`) is
  exercised by its tests and the spill benchmark alone — the tree
  drains every chain through its merged view and the reset
  primitive. The same shape as the removed in-place separator
  delete: an operation whose only consumer is its test, with its
  guard tests pinning refusals nothing production reaches; either
  the tree adopts it for the depth-1 case or it goes.
- **A unit-sized typed read**: the overflow head's fetch
  (`internal/tree/tree.go`, `headPage`) spells the typed read over
  one unit — verify, run, type-check — where `typedPage` does the
  same over the node frame; a typed read taking its unit count would
  fold the two.
- **One sorted-range overlap query**: the relocation walk's window
  membership (`reloWalk.winOverlap`, `internal/tree/maint.go`) and
  the packed ledger's (`inPacked`, `internal/pager/defrag.go`) are
  the same bisection — the last range starting before the end, then
  its high edge against the start — over three range types
  (`tree.RelocWindow`, `pager.Window`, `pager.pageRange`); one
  node-tier unit range with the overlap query would serve both.
- **The step placement as a sum type**: a step's exclusion is always
  a bound in production (`SetMaintBound` places `[bound, max)`); the
  ranged exclusion exists for four pager tests that exercise the
  servable walk's interior-bar clipping through it, which the
  circuit's windows exercise in production. Moving those tests onto
  circuit windows would let the step be a bound plus the best-fit
  flag, and the hybrid the test helper builds — a ranged exclusion
  with best-fit — unrepresentable.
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
- **Plain branch as a `p == 0` segregated page**: the two branch
  decode bodies differ only by the prefix-assembly arm; the
  unification would collapse the deliberately duplicated decode
  twins (each `DecodeAll`'s comment carries the measured reason the
  direct extraction stays out) without an extracted per-separator
  call.

- **Two more package-level mutable test seams in the pager**:
  `poisonRecycled` (`internal/pager/pager.go`), set process-wide by
  the crash harness's `init` so every pager test runs poisoned —
  never raced, but the same shape as a per-pager knob, and moving it
  would have each test opt in; and `flock` (`internal/pager/vfs.go`),
  a mutable syscall seam defer-restored by the lock tests, safe only
  while nothing runs in parallel — the injected VFS is its natural
  home.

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
