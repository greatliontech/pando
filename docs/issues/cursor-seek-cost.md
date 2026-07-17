# Cursor positioning residuals: header-skip and bounds recompute

Lands: 8.

The headline item resolved before reclamation work began: group-granular
positioning (SeekGroup + DecodeGroup on the leaf contract, lazy sibling
decoding in the cursor stack) took SeekGE from 3.3/3.8µs to 804/832ns
(interleaved/segregated, quiet box) — the mindns NSEC shape is back
inside its whole-query budget (2 seeks ≈ 1.7µs of ~2.5µs). Scans pay
~2.5ns/entry for group boundaries (24.5 -> 27); the materialization
choke point survives per group.

What remains, measurement-gated on the optimization pass:

- The O(1) delta-header version skip (same logical key iff equal total
  lengths and stored shared-length >= length minus width — both facts
  in the entry header). NextLogical now decodes one group per ~16
  versions instead of a leaf per ~150, so the remaining win is
  bounded; measure a version-heavy collapse before building it.
- The ~10% scan tax of the group window (24.5 -> 27ns/entry): an
  adaptive escape exists — widen to multi-group or whole-leaf decode
  after N sequential group advances; the choke-point contract survives
  either window shape.
- recomputeBranchBounds walks every child page per branch rebuild on
  suffix trees (correct per the recompute-exactly contract; splits are
  rare); a one-pass derivation from the pre-split children walk exists
  if profiles surface it.
