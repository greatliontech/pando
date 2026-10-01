# Consolidation candidates surfaced by the collapse pass

Lands: 5 for the code collapses (docs/plans/consumer-asks.md — each
lands as its own change set, a candidate retired by measurement
staying documented as deliberate duplication); the three spec-tier
bullets marked `Lands: 8` land with the Stats and read-only
contracts frozen together.

The structural-collapse opportunities the consolidation pass's
reviews surfaced and did not land — each self-contained and
independent. (What has landed or been retired is git's history.)

## Code collapses

- **A writer capability the page-writing helpers hang on**: the
  tree's read-only guard is one function (`writable`,
  `internal/tree/tree.go`) every mutating entry point asks first,
  which leaves one convention — an entry point added without asking
  it. Moving the page-writing helpers (allocNode, retireNode, the
  shadow, the extent allocation, the loader's frames) onto a type
  only the guard hands out would make the check unskippable by
  construction: a new entry point could not reach the writer without
  it.

## Spec-tier candidates (relayed from reviews; spec wins by default)

- (`Lands: 8`) A read-only-refusal requirement: neither `overview.md` nor
  `concurrency.md` states that a View closure's writes are refused
  (six entry points and four tests pin `ErrReadOnly` with the
  contract unwritten); candidate home: a requirement alongside
  `REQ-batch-scope-write`.
- (`Lands: 8`) The reuse counter's denomination: `ReusedUnits` counts units
  SERVED (flushed bump tails excluded) only per its doc comment; a
  reclamation.md clause would make served-vs-acquired contract.
- (`Lands: 8`) The write-attribution decomposition contract (kind set, Snapshot
  monotone-consistency, total-derives-from-columns) lives only in
  doc comments; REQ-format-units covers denomination, not
  decomposition.
