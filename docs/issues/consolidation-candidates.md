# Consolidation candidates surfaced by the collapse pass

Lands: 8 (docs/plans/consumer-asks.md) — the three spec-tier
bullets land with the Stats and read-only contracts frozen together.
The code collapses are closed: every one landed as its own change
set, or retired by measurement or derivation with the duplication
documented where it stays, or closed by a structural test.

The structural-collapse opportunities the consolidation pass's
reviews surfaced and did not land — each self-contained and
independent. (What has landed or been retired is git's history.)

## Code collapses

- **Two enumerations of the page layouts.** The node package's
  inline-width derivation (`DeriveInlineT`) names the leaf and
  branch type bytes it knows in its predicates, and the root
  package's layout table lists the layouts it offers publicly; a
  layout added to node and not to the table is offered nowhere and
  nothing says so. Collapse: node exports the enumeration its
  derivation uses, the root table's test asserts the table covers
  it. *Lands: when a change set adds a page layout to node
  (checkable at triage).*

Every other collapse the pass surfaced landed, retired by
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
- **The sweep's marking spends most of its time scanning leaves for
  extent references.** A healthy sweep's profile puts 55% of the
  samples in the interleaved leaf's extent-reference scan (every
  entry's header decoded to find the few entries carrying an
  extent); a leaf-level count of extent-bearing entries in the
  page header, zero on most leaves, would let the walk skip the
  scan on leaves without extents — a format change, measured before
  it lands. *Lands: when a change set touches the interleaved leaf
  header (checkable at triage).*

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
