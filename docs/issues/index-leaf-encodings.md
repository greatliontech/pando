# Index-leaf encodings: trie and posting-run layouts

Lands: user decision.

Candidate leaf layout families for high-entropy or deep-version secondary index shapes — targeting leaf density, file size, and scan locality rather than unbuffered leaf COW count:

- **Prefix-trie leaf (`HB+trie` style):** compact shared-radix encoding for hash-scattered keys.
- **Posting-run leaf:** stores each logical key body once with its version-suffix or doc-ID posting run packed beneath it.

Spike method: roundtrip and ordering property oracles over the index corpus (`git log --all -- spike/`), shipped interleaved and segregated leaves as controls, and box density + encode/decode CPU measurements. Kill criterion: >= 30% higher entries-per-page than the best shipped layout on at least two corpus arms at <= 1.5x decode CPU. Composes via the per-tree `LeafLayout` registry axis.
