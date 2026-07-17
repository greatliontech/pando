# Package architecture: remaining open decisions

Lands: 6 — the epoch/snapshot seam decision binds with reclamation;
the buffered-layout item is redeferred with a fresh trigger at that
gate.

The sketch this issue carried is spent: the consumer-interface move,
the tree/pager seam, the registry placement (a tree of trees), and the
generics question (none — interface dispatch measured at parity) all
landed with the tree and engine-surface tiers; the cursor position POD
resolved by the cursor's call sites (stack levels plus an index into
the decoded leaf). What remains:

- **Epoch/snapshot seam placement.** Whether epochs and snapshot
  accounting stay inside the pager or split into their own seam between
  pager and tree — decided when reclamation (pinned roots, epoch
  accounting, retired-page log) is designed, not before.
- **Buffered branch joins the Branch contract.** The buffered layout
  satisfies only the original operation set; it grows
  DescendIdx/Ptr0/SetChild/DecodeAll and its conformance pin when the
  buffered tree is built (the wiring and the node package both note
  the exclusion).
