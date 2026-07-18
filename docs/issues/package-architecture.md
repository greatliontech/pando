# Package architecture: buffered branch joins the Branch contract

Lands: 7.

The last open decision of the original architecture sketch (the rest —
consumer-interface placement, tree/pager seam, registry as a tree of
trees, no generics, cursor position POD, and the epoch/snapshot seam:
epochs live inside the pager, the db tier owns the validated pin — all
landed with their tiers; rationale rides the owning packages' doc
comments):

- **Buffered branch joins the Branch contract.** The buffered layout
  satisfies only the original operation set; it grows
  DescendIdx/Ptr0/SetChild/DecodeAll and its conformance pin when the
  buffered tree is built (the wiring and the node package both note
  the exclusion).
