# Mmap reservation model: one contiguous mapping, ftruncate growth

Lands: 14 — the model itself landed with the pager (map once at
MaxSize, ftruncate growth, no remap; the doc comment carries the
rationale); what remains is the madvise strategy and the PROT_NONE
escape hatch, measured at the composed pass.

Madvise strategy (from the multi-process sibling's measurements, folded
here from its ledger): POPULATE_READ at open (page-in up to the
high-water mark ahead of first access), HUGEPAGE for the mapping, COLD
on read-mostly regions at close — all opt-in and Linux-gated — plus the
WILLNEED prefetch companion for scan-ahead. Only measurable composed
(chunk 14's cross-tier pass); note the simulation tier's vfs constraint:
hints must ride the modeled syscall surface or stay outside the dst
build.

Settled direction. Map the file once at MaxSize — mapping beyond EOF is
legal; pages past EOF fault only if touched, and readers are gated by the
high-water mark — so growth and shrink are pure ftruncate, no remap ever.
One VMA per database; page address is base plus page-id times page-size,
no indirection.

Remapping is forbidden by contract, not just costly: a moved base
invalidates every borrowed slice, and long-lived pinned snapshots mean
there is no safe remap moment. Segmented mappings (the grove approach)
are retired for the primary platform: they add a dependent load to every
page access, they pressure vm.max_map_count (the realization that ended
the experiment), and they break the virtual contiguity that
REQ-format-run-contiguity's one-slice value promise relies on — physical
contiguity stops implying virtual contiguity at segment boundaries.
They remain the correct fallback for 32-bit or Windows ports, where
beyond-EOF mappings behave differently.

MaxSize: immutable and generous by default (virtual address space is the
only cost; shared file-backed read mappings do not count toward
overcommit). The escape hatch if immutability ever binds: reserve a
PROT_NONE anonymous region larger than MaxSize and place MAP_FIXED file
mappings inside it as MaxSize grows — adjacent same-file, same-protection
mappings merge into one VMA, so even that path stays O(1) mappings.
Operational note for the spec: a virtual-address rlimit below MaxSize
prevents opening; document, do not engineer around.

Companion madvise item beyond the inherited hint set: MADV_WILLNEED
prefetch on overflow runs before returning multi-page values, and on the
next leaf run during range scans (columnar reads, movement cuts,
backups). Cheap, measurable, Linux-gated like the other hints.
