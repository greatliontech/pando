# Wedge-path rotation recording fixture

Lands: 4 (`docs/plans/unified-engine.md`).

The defrag circuit's wedge path records cross-circuit tree rotation past the wedged tree (`base + treeIdx + 1`) so persistent placement starvation on one tree does not trap every future circuit on the same tree. While the slice-cap path (`base + treeIdx`) is enforced by existing tests, dropping `+ 1` on the wedge path currently survives mutation testing because constructing a deterministic wedge requires placement starvation through the relocation walk's ancestor reserve (`canAlloc` / `CanPlace` false after chooser admission). Add a deterministic engine-tier placement-starvation fixture that kills the `+ 1` removal mutant.
