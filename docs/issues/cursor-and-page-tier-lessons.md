# Cursor materialization failure and page-tier purity contracts

Lands: 5.

The page-tier purity contract landed with the page tier (byte-pure
node packages, extent access via the injected tail comparator); what
remains is the cursor contract below, folded in when cursors are
built.

**Cursor materialization choke point.** Full keys (including extent
reassembly for overflow keys) materialize at exactly one cursor point, so
every downstream consumer sees full keys; a materialization failure must
be unable to present as a valid positioned entry. The demonstrated fault
shape: a failed materialization yielding a phantom empty-key pair that
range-walking mutators then targeted.

**Cursor position POD.** The position representation across layouts
(offset/index/group triple or equivalent) is deliberately undecided
until the cursor call sites shape it — the last open item of the
package-architecture sketch that isn't owned by a later chunk.

