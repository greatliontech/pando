package tree

import (
	"github.com/greatliontech/pando/internal/node"
)

// Drop retires every page reachable from the tree's root — interior
// pages, leaf pages, key extents, value extents, and sidecar pages of
// buffered branches — by structural walk, leaving the tree empty.
// Time is proportional to the page count plus extent references,
// never per-key work: leaves are decoded only for their extent
// references, branches only for their children and separator extents.
// A failure mid-walk poisons the tree: the retire set is half-recorded
// and only the batch rollback makes it whole.
func (t *Tree) Drop() error {
	if err := t.writable(); err != nil {
		return err
	}
	if err := t.gate(); err != nil {
		return err
	}
	if t.root == 0 {
		return nil
	}
	if err := t.dropSubtree(t.root, 0); err != nil {
		return t.poison(err)
	}
	if err := t.checkTC(); err != nil {
		return t.poison(err) // a retirement parked a verdict
	}
	t.root = 0
	t.dirty = true
	// Every cached position into the old state is now meaningless.
	t.gen++
	t.hintBounds = false
	t.wcValid = false
	return nil
}

// dropSubtree retires the subtree under id, extents included — the
// whole-tree Drop and the range delete's fully-covered subtrees both
// land here. depth continues the caller's walk depth. The sidecar page
// dies with its branch: its messages are addressed into the subtree
// being dropped.
func (t *Tree) dropSubtree(id node.UnitID, depth int) error {
	return t.visit(id, depth, &visitFuncs{
		judge:   true, // every page name retired comes from a judged frame
		keyExt:  t.retireKeyExtent,
		valExt:  t.retireExtent,
		sidecar: func(sid node.UnitID) { t.retireNode(sid) },
		leave:   func(id node.UnitID) { t.retireNode(id) },
	})
}
