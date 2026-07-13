# NextLogical: version-run skipping in O(1) header arithmetic

Lands: when suffix-aware iteration is implemented.

Version-collapse scans want one result per logical key: take the newest
version, skip the rest. For a tree with declared version-suffix width w,
the predecessor delta encoding answers "is this entry another version of
its predecessor's logical key" without touching key bytes: it is exactly
when the two total key lengths are equal and the stored shared-length is
at least length minus w. Both facts sit in the entry header.

Skipping a logical key's remaining versions therefore costs one header
read per version — no comparison, no reconstruction — and the collapse
scan approaches plain-scan cost on version-heavy rows. Composes with the
skip-scan search (same shared-length arithmetic family).

The length-equality check is load-bearing: a longer logical key can share
bytes past another key's logical prefix, so shared-length alone
misclassifies. Pin with a property test over generated version runs
interleaved with prefix-colliding neighbors.
