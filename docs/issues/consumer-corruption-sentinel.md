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

What remains of the decoders' half: the two loop walks' verdict
(the drop walk and the relocation descent re-judging each frame
before parsing it, as the scrub and the sweep do) and the write
path's shadow re-judging the frame it copies. Both carry the
retirement's cross-check with them: a run is retired by a length
the reference and the typed head agree on, one head read per
retired extent (a drop of two thousand extents +33%); once a path
re-judges the frame it reads the reference from, the leaf's digest
vouches for the reference on a checksummed store and the head read
confines itself to stores without checksums — on that path only.
A Put or Delete retires through the batch's shadow, so the gate is
sound there only if the shadow's digest is re-judged at the copy;
a gate applied where the frame was not re-judged is the longer
reference's retirement again.

Lands: 8 (docs/plans/consumer-asks.md — the Stats contract chunk's
change sets on the decoders and the walks).
