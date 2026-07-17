# Cursor positioning cost: whole-leaf materialization per seek

Lands: 8.

Measured at the cursor landing (quiet box, 100k-entry trees): a single
SeekGE costs 3.2µs (interleaved) / 3.8µs (segregated) — the decoded-leaf
model pays a full leaf decode with key materialization per positioning.
Scans amortize it to nothing (24.5ns/entry, ~40M entries/s) and point
gets never pay it (Get bypasses the cursor), but seek-shaped consumers
do: the mindns NSEC path is 1-2 seeks inside a ~2.5µs whole-query
budget (see the latency table in consumer-contracts) — a 4x blowout on
that shape as built. The chunk that lands this must not declare the
read path consumer-ready for mindns without resolving or re-measuring
it.

Candidate: lazy group-granular decode — position by restart-group
binary search, decode only the landed group, extend on demand. The
materialization choke point survives (full keys still assemble at one
point, per group), so the phantom-entry safety argument is unchanged.

Same performance family, folded here from the retired next-logical-skip
issue: the O(1) delta-header version skip (same logical key iff equal
total lengths and stored shared-length >= length minus width — both
facts in the entry header, no key bytes touched). The decoded-model
NextLogical that landed walks every version's decoded key instead;
correct (the length-equality guard is property-tested, including the
longer-key-sharing-a-logical-prefix trap) but paying decode for what
headers already know. Group-granular decode and header skipping compose:
skip headers within a group, decode only landings.

Also in this cost family: recomputeBranchBounds walks every child page
per branch rebuild on suffix trees (correct per the recompute-exactly
contract; splits are rare) — a one-pass derivation from the pre-split
children walk exists if profiles ever surface it.
