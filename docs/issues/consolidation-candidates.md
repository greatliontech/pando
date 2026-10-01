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

None open: every collapse the pass surfaced landed, retired by
measurement or derivation with the duplication documented where it
stays, or closed by a structural test.

## Performance candidates (measured before they land)

- **A read closure allocates five objects**: a warm View that opens
  one tree and reads one key allocates five small objects (77 bytes)
  per closure in production, none of them a handle (the update
  path's pooling is pinned; the view pool's is the runtime's); the
  DNS shape drives this path at high QPS, so the five are worth
  attributing and pricing. *Lands: when an allocation profile of the
  read closure attributes the five (checkable at triage).*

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
