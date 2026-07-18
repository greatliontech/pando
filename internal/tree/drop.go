package tree

import (
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// Drop retires every page reachable from the tree's root — interior
// pages, leaf pages, key extents, and value extents — by structural
// walk, leaving the tree empty. Time is proportional to the page count
// plus extent references, never per-key work: leaves are decoded only
// for their extent references, branches only for their children and
// separator extents. A failure mid-walk poisons the tree: the retire
// set is half-recorded and only the batch rollback makes it whole.
func (t *Tree) Drop() error {
	if err := t.gate(); err != nil {
		return err
	}
	if t.w == nil {
		return fmt.Errorf("tree: Drop on a read-only tree")
	}
	if t.root == 0 {
		return nil
	}
	if err := t.dropSubtree(t.root, 0); err != nil {
		return t.poison(err)
	}
	t.root = 0
	t.dirty = true
	// Every cached position into the old state is now meaningless.
	t.gen++
	t.hintBounds = false
	t.wcValid = false
	return nil
}

// dropSubtree retires the subtree under id, extents included.
func (t *Tree) dropSubtree(id node.PageID, depth int) error {
	if depth > maxDepth {
		return fmt.Errorf("%w: drop walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	b, isLeaf, err := t.nodePage(id)
	if err != nil {
		return err
	}
	if isLeaf {
		t.kb = t.kb[:0]
		t.leaf.DecodeAll(&t.cfg, b, &t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
			if ke != nil {
				t.retireExtent(node.ExtentRef{Page: ke.Page, Len: uint64(ke.Len) - uint64(t.inlineT)})
			}
			if ve != nil {
				t.retireExtent(*ve)
			}
		})
		t.w.Retire(id)
		return nil
	}
	if t.bb != nil {
		if sid, has := t.bb.Sidecar(&t.cfg, b); has {
			// No producer arms sidecars in this lineage; refusing keeps
			// the drop from silently leaking the sidecar page (or the
			// messages inside it) on a foreign or future file.
			_ = sid
			return errSidecarUnconsumed(id)
		}
	}
	kids := []node.PageID{t.branch.Ptr0(&t.cfg, b)}
	t.kb = t.kb[:0]
	t.branch.DecodeAll(&t.cfg, b, &t.kb, func(s node.Sep) {
		if s.KeyExt != nil {
			t.retireExtent(node.ExtentRef{Page: s.KeyExt.Page, Len: uint64(s.KeyExt.Len) - uint64(t.inlineT)})
		}
		kids = append(kids, s.Ptr)
	})
	for _, kid := range kids {
		if err := t.dropSubtree(kid, depth+1); err != nil {
			return err
		}
	}
	t.w.Retire(id)
	return nil
}
