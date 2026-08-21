# The wedge-path rotation recording has no enforcing fixture

Lands: with the first deterministic placement-starvation harness — a
fixture that drives the relocation walk's placement refusal
(canAlloc/CanPlace false) at the engine tier on demand. Checkable: a
triage gate greps the test surface for such a harness; none exists
today.

The defrag circuit's wedge path records the cross-circuit rotation
PAST the wedged tree (`base + treeIdx + 1`): a wedge is persistent
placement starvation, and resuming AT the wedged tree would spend
every future circuit's life on the same stuck tree. The sibling
slice-cap path records AT its tree (`base + treeIdx`) and is
enforced exactly (the +1-swap mutant dies). The wedge line's mutant
— dropping the +1 — survives: constructing a deterministic wedge
needs engineered placement starvation (the chooser's headroom check
counts pages, not contiguity, so the stall must be built through the
walk's ancestor reserve, not free-page totals), a harness the defrag
tier does not yet have.

Until it lands, the wedge recording is enforced by review only; the
behavior it guards is coverage rotation, not a reclamation
invariant (REQ-maint-defrag's degradation clause covers partial
coverage either way).
