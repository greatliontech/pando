# The reader's answer to rot after verification

Every corruption verdict now reaches a consumer as `ErrCorrupt`
carrying `ErrDigest` or `ErrStructure` (REQ-core-corruption-verdict,
docs/specs/overview.md). One reachable failure mode is still not a
verdict: a node page verified once this open — reads trust the
per-open verification cache — whose header rots afterwards is decoded
by the next read as if sound, and the node tier's decoders index past
the page (observed: a registry leaf's restart count rotted, a name
resolved through it, `Search` slicing at a negative offset); the
reader's answer is today a panic. The drop walk (DropTree's
retirement visit) and compaction's relocation descent read pages the
same way, without a verdict, and compaction runs on the maintenance
loop's goroutine; with checksums off every walk does, since nothing
re-verifies.

Derived, not a fork: an embedded engine must never crash its host on
medium rot, so the decoders' indexing must be safe on any byte
content — bounds-checked header parsing surfacing `ErrStructure` —
and the two loop walks judge each frame before parsing it, as the
scrub and the sweep do; trusting verified content for the open's
life stays the spec's once-per-version verification trade. Measured
on the read path before it lands.

Lands: 8 (docs/plans/consumer-asks.md — the Stats contract chunk's
change set on the decoders).
