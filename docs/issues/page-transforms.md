# Per-tree page transforms: compression and encrypt-at-rest

Lands: user decision.

Candidate per-tree stored-byte transform axis (compression such as zstd and encryption-at-rest with consumer-supplied keys, composed as compress-then-encrypt). Adopting a transform explicitly trades `REQ-core-zero-copy` borrowed reads on that tree for owned-byte returns — persisted in the tree's registry record so read-return ownership is statically determined by tree configuration — while keeping page and overflow digests over the stored (transformed) bytes.

Spike method: value-level transform behind roundtrip property oracles first, escalated to page-level with a scoped decompressed-page cache only if value-level compression ratios justify cache complexity. Kill criteria: >= 1.5x storage reduction on the target tree shape at <= 2x point-read CPU for compression; <= 15% write-path overhead for encrypt-at-rest.
