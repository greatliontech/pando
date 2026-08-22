# One enumeration home for page-linkage kinds

Lands: when a change set adds a new page-linkage kind (checkable at
triage).

Four requirements each re-enumerate the page-linkage kinds a
structural walk must cover — REQ-maint-sweep and REQ-maint-scrub
(reclamation spec), REQ-reclaim-drop-tree / REQ-reclaim-range-delete
(reclamation spec), and REQ-strat-walk-complete (storage-strategies
spec, "child pointers, sidecar chains, extent runs, delta chains,
or any linkage a future strategy introduces"). Adding a linkage
kind (e.g. a new chain or run kind) requires touching every list;
missing one silently narrows that walk's contract.

The collapse: one defined term — the linkage-kind enumeration —
homed in one spec, cited by the four requirements; adding a kind
becomes a one-place edit. Invariants preserved: each requirement's
own walk obligation is unchanged; only the shared enumeration
moves. Sized as an editorial cross-spec consolidation, no code
change.
