# Issues

Deferred follow-ups. Each carries a `Lands:` trigger saying when it should
be pulled in.

- **[cursor-and-page-tier-lessons](cursor-and-page-tier-lessons.md)** —
  cursor full-key materialization needs one choke point whose failure
  cannot present as a valid entry; page packages stay pure over one page's
  bytes with extent access injected by the tree tier. *Lands: when the
  tree/cursor spec is first authored.*
- **[map-write-windows](map-write-windows.md)** — fresh-region builders
  (bulk load, large overflow runs, compaction relocation) may write
  through an mprotect window instead of the slab; four mandatory soundness
  conditions, two contract touchpoints, win unmeasured. *Lands: when the
  first fresh-region builder is implemented.*
