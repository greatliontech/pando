# Cursor materialization failure and page-tier purity contracts

Lands: when the tree/cursor spec is first authored.

Two contracts proven necessary in the sibling multi-process engine's
overflow-key landing have no home spec in this corpus yet; they must be
folded into the tree/cursor document when it exists.

**Cursor materialization choke point.** Full keys (including extent
reassembly for overflow keys) materialize at exactly one cursor point, so
every downstream consumer sees full keys; a materialization failure must
be unable to present as a valid positioned entry. The demonstrated fault
shape: a failed materialization yielding a phantom empty-key pair that
range-walking mutators then targeted.

**Page-tier purity.** The page packages operate over one page's bytes
only; extent access happens via a comparator/reader injected by the tree
tier. This is what keeps page encodings testable against byte slices
alone — the property that made the layout spikes cheap — and it should be
stated as a package-boundary rule when the package layout is drawn.
