# MADV_WILLNEED prefetch on overflow runs and scan-ahead

Lands: when a consumer-shaped read benchmark shows fault-bound
multi-page reads under partial cache residency (a shape MapHints
Populate does not already cover — populate pre-faults the whole file
at open).

The companion hint beyond the landed MapHints set: MADV_WILLNEED
before returning multi-page overflow-run values, and on the next leaf
run during range scans (columnar reads, movement cuts, backups). A
per-read madvise syscall is not free; kernel readahead already covers
sequential fault patterns, so the win exists only where access is
random over a partially resident file and values span enough pages to
beat the syscall cost. Linux-gated and advisory like the landed
hints; the hintVFS capability seam in internal/pager/hints.go is the
extension point.

Related record: MADV_HUGEPAGE was retired on measurement at the
MapHints fold (cold scan +24% on the quiet box; numbers in `git log`
for the fold commit). File-backed THP is kernel-config-gated
(CONFIG_READ_ONLY_THP_FOR_FS, khugepaged settings), so the number is
plausibly config-specific — re-evaluate only against a kernel with
file-backed THP demonstrably enabled.
