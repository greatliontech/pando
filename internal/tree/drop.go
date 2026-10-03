package tree

import (
	"fmt"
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
func (t *Tree) Drop() error { return t.drop(nil) }

// DropLenient is Drop for a tree the strict walk refuses: whatever
// the judged walk cannot vouch for — a node or sidecar frame the
// judge rejects or the walk cannot read, with everything beneath it,
// and an extent run a retirement refuses — is skipped and handed to
// skip with the page or run head, the units it names that go
// unretired (a frame's run; a run's length as its reference says it,
// a rotted reference counting as it reads; the pages beneath a
// skipped frame are not counted, being unreadable without the frame)
// and the verdict; a page the walk accepted but could not parse is
// retired itself, what the failed parse named handed to skip with no
// units; a frame reached twice — a pointer rotted to a frame already
// walked — is handed to skip with no units and neither retired again
// nor descended, so a cycle costs one visit per frame. The root
// refused — rotted, unreadable or malformed — skips the whole tree
// with the root's run; a walk the depth bound ends is reported so
// too, what it retired before the bound staying retired. Everything
// else is retired exactly as Drop retires it, each frame once, and
// the tree is left empty. A failure that is not the walk's (the tree
// not writable, the gate) is returned as Drop returns it.
func (t *Tree) DropLenient(skip func(id node.UnitID, units int, err error)) error {
	return t.drop(skip)
}

// drop is Drop (skip nil) and DropLenient (skip set): one judged walk
// over the subtree at the root, the lenient hooks installed only when
// a skip hook is given.
func (t *Tree) drop(skip func(id node.UnitID, units int, err error)) error {
	if err := t.writable(); err != nil {
		return err
	}
	if err := t.gate(); err != nil {
		return err
	}
	if t.root == 0 {
		return nil
	}
	// Every unit this walk retires, once: a second naming is a
	// rotted reference, refused.
	t.dropRetired = &unitSet{}
	defer func() { t.dropRetired = nil }()
	var err error
	if skip == nil {
		err = t.dropSubtree(t.root, 0)
	} else {
		t.skip = skip
		defer func() { t.skip = nil }()
		var seen unitSet // every accepted frame, once — a paged set like the retirements', its own instance
		err = t.visit(t.root, 0, &visitFuncs{
			judge:   true,
			keyExt:  t.retireKeyExtent,
			valExt:  t.retireExtent,
			sidecar: func(sid node.UnitID) { t.retireNode(sid) },
			leave:   func(id node.UnitID) { t.retireNode(id) },
			// Every accepted frame is seen once, pre-order, before
			// anything of it is retired or descended: a second sight
			// is a pointer rotted to a frame already walked.
			verdict: func(id node.UnitID, _ []byte) error {
				if seen.any(id, 1) {
					err := fmt.Errorf("%w: page %d reached twice: a pointer rotted to a frame already walked", ErrCorrupt, id)
					skip(id, 0, err)
					return err
				}
				seen.set(id, 1)
				return nil
			},
			unreadable: func(id node.UnitID, err error) bool {
				// Reported once: a second pointer to a rejected frame
				// is the same fault, not a second one.
				if seen.any(id, 1) {
					return true
				}
				seen.set(id, 1)
				skip(id, t.runUnits, err)
				return true
			},
			malformed: func(id node.UnitID, err error) bool {
				skip(id, 0, err)
				return true
			},
		})
		if err != nil {
			// Only the root, or the depth bound, fails a lenient
			// walk: what is left is the sweep's.
			skip(t.root, t.runUnits, err)
			err = nil
		}
	}
	if err != nil {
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
