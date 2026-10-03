# Consolidation candidates surfaced by the collapse pass

Lands: each bullet's own trigger below (checkable at triage). The
spec-tier bullets are clauses and the code collapses are closed:
every one landed as its own change set, or retired by measurement
or derivation with the duplication documented where it stays, or
closed by a structural test.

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

- **The logical-key rule has three homes.** Whether two keys are
  versions of one logical key (equal length, equal bytes before the
  declared suffix; a key shorter than the width its own) is restated
  by the leaf cursor's NextLogical, the merge cursor's NextLogical
  and both leaf layouts' VersionRunEnd; collapse to one predicate in
  the node package that every walk calls. *Lands: when a change set
  touches the rule in any of its homes (checkable at triage).*

- **The reach walk reads the registry twice.** walkReach (the
  sweep's marking and the clone's reach) walks the registry's frames
  with ReachRecords and then re-reads every registry leaf through a
  cursor pass (eachTree) to serve the trees, while the scrub serves
  records from its leaf hook in one structural pass; folding
  walkReach onto the scrub's leaf-hook shape leaves one record-serving
  walk, the fault policies (first fault ends; collect and continue)
  as parameters. *Lands: when a change set touches walkReach or the
  scrub's walk (checkable at triage).*
- **Three create-then-install shapes.** db.Create, pager.Create and
  pager.WriteImage each create a temporary beside the path, run a
  body and install or remove it with the undo's failure joined onto
  the cause; one vfs helper carrying the shape would leave the three
  bodies alone. *Lands: when a change set touches any of the three
  (checkable at triage).*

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
- **A validated copy is decoded through the bounded readers.** A
  writer's rebuild (MergedEntries, MergedSeps) and its merged-run
  collection decode the batch's own copy — validated once when the
  batch took it — through the readers that bound every field for
  the mapping, re-checking what the validation established; an
  unchecked decode over a copy the batch owns would spend those
  compares once. Measured before it lands: the rebuild paths are
  the write path's split and spill, not its common case. *Lands:
  when a write-path profile attributes the rebuild's decode
  (checkable at triage).*

## Spec-tier candidates (relayed from reviews; spec wins by default)

None open: the read-only refusal, the reuse counter's denomination
and the write-attribution decomposition are clauses
(REQ-batch-read-only, REQ-reclaim-reuse-count,
REQ-format-unit-attribution).
