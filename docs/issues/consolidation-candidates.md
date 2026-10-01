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

- **The merged view counts its runs twice** (PERF, measured before it
  lands): the node tier's merged run (`internal/node/branch_buffered.go`,
  `MergedRun`) counts every run — the in-page count plus each chain
  page's — to size its scratch and the caller's buffer, then walks
  the same runs to collect; one counting walk, or a collection that
  grows the scratch (the caller's buffer then grows with it), measured
  against the up-front sizing.
- **Plain branch as a `p == 0` segregated page**: the two branch
  decode bodies differ only by the prefix-assembly arm; the
  unification would collapse the deliberately duplicated decode
  twins (each `DecodeAll`'s comment carries the measured reason the
  direct extraction stays out) without an extracted per-separator
  call.

- **One required-writer accessor behind the tree's write entry
  points**: the read-only guard is spelled `t.w == nil` at five
  entry points of `internal/tree` (Put, Delete, DeleteRange, Load,
  Drop) and absent from the relocation family (Relocate,
  RelocateRange, RelocateCircuitSlice — a reader there dereferences
  a nil writer); Touch and SetRoot stay outside the set on purpose,
  in-memory bookkeeping that writes no page. One accessor that hands
  out the writer or the refusal would make the guarded set complete
  by construction.
- **The servable walk's bar fan-out spelled twice**: the pager's
  servable walk (`maintServable`, `internal/pager/pager.go`) visits
  the active bars — the compaction bound, else the circuit's
  windows, plus the packed ledger under best-fit — once to advance
  the cursor past every bar containing it and once to cap the run at
  the first bar start past it, the same three-source selection
  written out in each pass; one iterator over the active bars would
  serve both.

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
