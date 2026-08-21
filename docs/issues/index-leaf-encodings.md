# Index-leaf encodings: trie and posting-run layouts

Lands: user decision.

New leaf layout families for the index keyspace's shape — space and
read locality, NOT COW-count (the density finding, durably recorded
beside the chain machinery in internal/tree/buffered.go "Why chains
rather than denser leaves": leaf density cannot materially reduce
leaf-COW count; it reduces leaves, file size, and scan cost). Candidates: an HB+trie-style prefix-trie
leaf (hash-scattered keys), a posting-run leaf (key body stored once
with the version-suffix run packed under it — high version depth
makes the body the dominant repeated bytes), branch separator suffix
truncation (store the minimal distinguishing separator).

Spike shape: the wire-tier method verbatim — contract corpus (the
index-spike arms; recovery if the spike is deleted:
git log --all -- spike/), roundtrip/order property oracles first, both shipped
leaf layouts as controls, density + encode/decode CPU per candidate,
box numbers. Kill criterion: a candidate must beat the best shipped
layout's entries-per-page by >= 30% on at least two corpus arms at
<= 1.5x decode cost, or it retires with its numbers.

Composition: per-tree layout enum (the existing LeafLayout seam);
composes with geometry and transforms; replaced by the
log-structured shape where adopted.
