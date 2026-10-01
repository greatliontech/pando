# The window path on copy-on-write filesystems

The map-write window path reserves a window's blocks with
`fallocate` before opening it, so a disk refusal answers there and
the writer falls back to slab buffers (REQ-reclaim-space-edges); a
write fault inside an opened window never meets the disk. That holds
where `fallocate` is the allocation: on a copy-on-write filesystem
(btrfs; thin-provisioned block devices behave alike) a reused run's
blocks are already allocated, `fallocate` is a no-op over them, and
the write fault itself reserves copy-on-write data space — an
exhausted disk answers that fault with SIGBUS, which no fallback
catches and no error reaches the caller. Reachable only under a
full disk on such a filesystem; the fault seam's vfs carries no
window capability, so no test of the engine reaches it, and the DST
host models no filesystem allocation.

Resolution candidates: refuse the window path on filesystems whose
allocation is copy-on-write (detected at open, slab buffers
throughout), or trap the fault (a SIGBUS handler is process-global
and not the engine's to install). Decided with the host-level
simulation's statement of what it models.

Lands: 9 (docs/plans/consumer-asks.md — the simulation contract
states the harness's allocation cap; the window path's behaviour on
such filesystems is settled where that cap is).
