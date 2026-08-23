# AllocSeq doctrine: repeated statements, no canonical home

Two reclamation doctrines are each stated in several places in
`docs/specs/reclamation.md` and one code comment:

- the empty-interval rule (a same-batch retiree's `alloc == retire`
  interval blocks no pin): REQ-reclaim-log's OLDEST parenthetical,
  REQ-reclaim-alloc-tracking's rationale note, and the coalesce
  comment in `internal/pager/rpl.go`;
- "0 = the conservative unknown": the terms area, the interval-rule
  section, REQ-reclaim-alloc-tracking, and the design-decision table
  row.

Collapse sketch: one canonical definition per doctrine in the spec's
terms block; the requirements and the table cite the term; the code
comment shrinks to the local constraint plus the requirement pointer.
Invariant preserved: every statement of either rule resolves to a
single normative source.

Lands: when a change set next amends REQ-reclaim-alloc-tracking or
REQ-reclaim-log (checkable at triage)
