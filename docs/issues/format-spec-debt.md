# Wire-format spec debt from the page-tier build-out

Lands: before chunk 2 closes.

Build-first discovery has produced wire-tier encodings the file-format
spec does not yet pin. Encodings are contract — what remains needs a
spec home before the chunk closes:

- **Node-page header section**: the 12-byte header layout (type, flags,
  count, per-class [4:6] Restarts/PrefixLen and [8:10] VBase/CellTop
  slots), the suffix-bounds pair's placement, the branch ptr0 field, and
  the emptied-page conventions (VBase 0, CellTop 0 — both cover the u16
  wrap at the 64 KiB/no-checksum geometry). The buffer flag bits (0
  fence-present, 1 sidecar-linked, 2 fence-armed) are already pinned in
  the buffer requirements; the header section gives the flags byte its
  general home.

Resolved here: the sidecar-linkage amendment (flags bit 1 + 8-byte id
below the fence block, sidecar page frame) landed in
REQ-format-buffer-sidecar before its implementation, and the fence
presence/armed bits in REQ-format-buffer-fence.
