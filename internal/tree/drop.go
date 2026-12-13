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
	t.beginRetireWalk()
	defer t.endRetireWalk()
	var err error
	if skip == nil {
		err = t.dropSubtree(t.root, 0, t.rootMaxEpoch)
	} else {
		t.skip = skip
		defer func() { t.skip = nil }()
		var seen unitSet     // every accepted frame run, once — a paged set like the retirements', its own instance
		var rejected unitSet // every rejected frame head, once — deduplicating duplicate corrupt pointers
		t.dropSeen = &seen
		defer func() {
			t.dropSeen = nil
			seen.reset()
			rejected.reset()
		}()
		err = t.visitEpoch(t.root, 0, t.rootMaxEpoch, &visitFuncs{
			judge:   true,
			keyExt:  t.retireKeyExtent,
			valExt:  t.retireExtent,
			sidecar: func(sid node.UnitID) { t.retireNode(sid) },
			leave:   func(id node.UnitID) { t.retireNode(id) },
			// Every accepted frame is seen once, pre-order, before
			// anything of it is retired or descended: a second sight
			// (including partial multi-unit frame overlap) is a pointer
			// rotted to units already walked.
			verdict: func(id node.UnitID, _ []byte) error {
				if seen.any(id, t.runUnits) {
					err := fmt.Errorf("%w: page %d reached twice: a pointer rotted to a frame already walked", ErrCorrupt, id)
					skip(id, 0, err)
					return err
				}
				seen.set(id, t.runUnits)
				return nil
			},
			unreadable: func(id node.UnitID, err error) bool {
				// Reported once: a second pointer to a rejected frame
				// is the same fault, not a second one.
				if rejected.any(id, 1) {
					return true
				}
				rejected.set(id, 1)
				unretired := t.countUnretiredCommittedUnits(id, t.runUnits, &seen)
				skip(id, unretired, err)
				return true
			},
			malformed: func(id node.UnitID, err error) bool {
				skip(id, 0, err)
				return true
			},
		})
		if err != nil {
			// Only the root, or the depth bound, fails a lenient
			// walk: what is left is the sweep's. Live batch-dirty units
			// belong to uncommitted batch allocations, never leaked disk space.
			unretired := t.countUnretiredCommittedUnits(t.root, t.runUnits, nil)
			skip(t.root, unretired, err)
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
	t.rootMaxEpoch = 2
	// Every cached position into the old state is now meaningless.
	t.gen++
	t.clearHint()
	t.wcValid = false
	return nil
}

func (t *Tree) countUnretiredCommittedUnits(first node.UnitID, n int, seen *unitSet) int {
	if n <= 0 {
		return 0
	}
	rem := clampUnitSetRem(first, n)
	var countSpan func(a node.UnitID, span uint64) int
	countSpan = func(a node.UnitID, span uint64) int {
		const maxChunk = uint64(^uint(0) >> 1)
		total := 0
		for span > maxChunk {
			total += countSpan(a, maxChunk)
			a += node.UnitID(maxChunk)
			span -= maxChunk
		}
		ilen := int(span)
		if (seen == nil || !seen.any(a, ilen)) &&
			!t.dropSet.any(a, ilen) &&
			(t.w == nil || t.w.MaxAllocEpoch(a, ilen) == 0) {
			return total + ilen
		}
		if ilen == 1 {
			return total
		}
		half := span / 2
		return total + countSpan(a, half) + countSpan(a+node.UnitID(half), span-half)
	}
	return countSpan(first, rem)
}

// Drop and range deletion both retire whole subtrees. Keep one set
// across the entire walk so even partially overlapping runs in
// different subtrees cannot retire a unit twice.
func (t *Tree) beginRetireWalk() {
	t.dropRetired = &t.dropSet
}

func (t *Tree) endRetireWalk() {
	t.dropSet.reset()
	t.dropRetired = nil
	t.dropSeen = nil
	t.hasRetireEpoch = false
	t.rm.reset()
	t.rangeSurvivors = t.rangeSurvivors[:0]
	t.survivorErr = nil
}

// dropSubtree retires the subtree under id, extents included — the
// whole-tree Drop and the range delete's fully-covered subtrees both
// land here. depth continues the caller's walk depth. The sidecar page
// dies with its branch: its messages are addressed into the subtree
// being dropped.
func (t *Tree) dropSubtree(id node.UnitID, depth int, parentEpoch uint8) error {
	return t.visitEpoch(id, depth, parentEpoch, &t.dropFuncs)
}
