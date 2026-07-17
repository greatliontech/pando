# Wire-format spec debt from the page-tier build-out

Lands: before chunk 2 closes; the sidecar-linkage amendment
specifically before the buffer-sidecar sub-chunk starts.

Build-first discovery has produced wire-tier encodings the file-format
spec does not yet pin. Encodings are contract — each needs a spec home
before the chunk closes:

- **Node-page header section**: the 12-byte header layout (type, flags,
  count, per-class [4:6] Restarts/PrefixLen and [8:10] VBase/CellTop
  slots), the suffix-bounds pair's placement, the branch ptr0 field, and
  the emptied-page conventions (VBase 0, CellTop 0 — both cover the u16
  wrap at the 64 KiB/no-checksum geometry).
- **Flags-byte vocabulary**: bit 0 on buffered-branch pages = fence
  present. The bit changes how the gap region parses (fence block vs
  run meta position); a reader misreading it mis-parses the buffer.
- **Sidecar linkage** (amend BEFORE implementing the sidecar):
  REQ-format-buffer-sidecar pins the second run's semantics but not how
  a branch page references its sidecar — where the sidecar PageID lives
  on the branch page and how presence is flagged. Implementing against
  the current text would invent wire encoding ad hoc; the amendment
  comes first, then the sub-chunk.
