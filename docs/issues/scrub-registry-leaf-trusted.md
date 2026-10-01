# A corrupt registry leaf is decoded past the scrub's own verdict

REQ-maint-scrub (docs/specs/reclamation.md) has a scrub surface
every mismatch reachable from the state it pins without halting
the engine. The scrub verifies the registry's own frames first
(`Scrub`, maint.go: `scrubTree(&reg, …)` records each registry frame
whose digest fails) and then walks the registry's records to verify
every named tree (`eachTree` over `walkRegistry`). The walk is a
tree cursor over the registry, and the cursor never re-verifies a
registry leaf: a page is verified for the open's life once a read
verified it or a commit wrote it (every dirty page is marked
verified at commit, `internal/pager/pager.go`; the per-open dedup
`pageVerified` is pager-wide and the scrub's own frame verdict never
clears it), and every open walks the whole registry with a
verifying cursor before it serves anything (`validateReservedNames`,
db.go) — so a registry leaf rotted before the open refuses the open
as a whole, and every live registry leaf is verified by the time a
scrub runs. A leaf that rots after that verification — the case the
scrub exists for — is read by the walk as sound: the scrub records
the frame's digest fault, then decodes the rotten bytes. A
structural decode failure fails the cursor, the failure is sticky,
and `walkRegistry` returns it — `Scrub` returns the error with the
report covering only the trees named by the leaves before the
corrupt one, the trees under the later leaves unverified. Otherwise
the leaf's records are garbage the walk serves as if sound — walk
errors recorded without a tree, unservable faults under garbage
names, or plausible records pointing at wrong roots. On either
outcome the engine is not halted, and the walk trusts records the
scrub's own frame verdict just rejected.

Reachable path: a database whose registry spans more than one leaf
(enough trees to split the registry's root); one registry leaf
other than the last rotted on the medium after this open verified
it (by its own commit, or by the open's registry walk); `Scrub()`.
The registry frame's fault IS recorded (the registry's own scrub
runs first); the records of the rotten leaf, and the trees named by
the leaves after it when its decode fails, are the gap.

Why not fixed in place: the walk cannot step past a corrupt leaf
without a cursor that resumes from the branch's next child on a
failed leaf — a change to the tree cursor's failure contract
(sticky failure today, relied on by every cursor consumer), which
is its own design under the file-format and cursor contracts, not a
maintenance-side edit. The records the corrupt leaf itself named
are unrecoverable by construction (the roots are in the rotten
bytes); the trees the branch still points at through other leaves
are what the resumed cursor would reach.

Need: the record walk trusts no leaf the scrub's own frame verdict
rejected — the leaf's records reported as the leaf's fault, never
served — and the scrub continues over the registry leaves after it
(the cursor resuming at the next child, or the scrub walking the
registry's branch structure directly and treating each leaf as its
own verification unit); a regression test plants the rot in a
non-final registry leaf within the open that verified it and asserts
the later trees' faults are surfaced and the rotten leaf's records
are reported as the leaf's fault, not served. A rotted registry
leaf refusing the open outright is the open's walk, not the scrub,
and stays as it is.

The same fixture — rot planted in the registry after the open
verified it — serves the sweep's reachability marking: a state whose
registry walk fails must end the marking with the error and free
nothing (the walk's error return is unexercised by the suite).

Lands: 7 (docs/plans/consumer-asks.md — its own chunk, a defect
landed before the contract freeze that types every corruption
verdict a consumer sees).
