# Per-tree page transforms: compression and encrypt-at-rest

Lands: user decision.

One seam, two knobs. A per-tree transform applied at commit write
and read entry: compression (zstd-class) and encryption-at-rest
(consumer-held keys), composable as compress-then-encrypt. The
contract change is explicit and priced: a transformed tree forfeits
zero-copy — reads return owned bytes — through either a value-level
transform (no cache, per-read cost, simpler) or a page-level
transform (a per-tree decompressed-page cache: a scoped buffer
cache, the larger design). Digests cover the stored (transformed)
bytes; scrub and the DST tier verify the transformed page; key
management stays above the engine (key IDs in the registry record,
material from the consumer).

Spike shape: value-level first (smallest honest version): transform
codecs behind property oracles, the read-cost and ratio measured on
the contract corpus per keyspace class (data values compress; index
entries and 24B covering blobs may not), box numbers on the
reframed production-fidelity write and read arms (the r-series; the
pre-reframe m-series is superseded).
Page-level only if value-level ratios justify the cache work.
Kill criterion: a transform must deliver >= 1.5x storage reduction
on its target tree class at <= 2x point-read cost, or it ships as
encrypt-only (encryption needs no ratio to justify itself — its
criterion is overhead <= 15% on the write path).

Composition: orthogonal to shape, geometry, and encodings; the one
axis that moves the read contract, per tree, opt-in.
