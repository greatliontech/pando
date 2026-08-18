package tree

import (
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// Maintenance walks: the reachable set (the sweep's mark phase and
// the scrub's itinerary) and budget-bounded relocation off the file
// tail (compaction). Both are plain structural walks — the same
// traversal the drop path uses, kept separate because these must not
// mutate (Reach) or must mutate copy-on-write with placement bounds
// (Relocate).

// Reach visits every page reachable from the tree's root: node pages
// through page, extent runs (key and value) through run as (head,
// pageCount). Sidecar pages report through page. The visit order is
// deterministic (top-down, left-to-right).
func (t *Tree) Reach(page func(node.PageID), run func(head node.PageID, pages int)) error {
	if t.root == 0 {
		return nil
	}
	return t.reach(t.root, 0, page, run)
}

// extRunPages is an extent run's page count: head plus followers.
func extRunPages(pageSize int, contentLen uint64) int {
	return node.ExtentRunPages(pageSize, contentLen)
}

func (t *Tree) reach(id node.PageID, depth int, page func(node.PageID), run func(node.PageID, int)) error {
	if depth > maxDepth {
		return fmt.Errorf("%w: reach walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	b, isLeaf, err := t.nodePage(id)
	if err != nil {
		return err
	}
	page(id)
	if isLeaf {
		t.kb = t.kb[:0]
		t.leaf.DecodeAll(&t.cfg, b, &t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
			if ke != nil {
				run(ke.Page, extRunPages(t.cfg.PageSize, uint64(ke.Len)-uint64(t.inlineT)))
			}
			if ve != nil {
				run(ve.Page, extRunPages(t.cfg.PageSize, ve.Len))
			}
		})
		return nil
	}
	if t.bb != nil {
		if sid, has := t.bb.Sidecar(&t.cfg, b); has {
			page(sid)
		}
	}
	kids := []node.PageID{t.branch.Ptr0(&t.cfg, b)}
	t.kb = t.kb[:0]
	t.branch.DecodeAll(&t.cfg, b, &t.kb, func(s node.Sep) {
		if s.KeyExt != nil {
			run(s.KeyExt.Page, extRunPages(t.cfg.PageSize, uint64(s.KeyExt.Len)-uint64(t.inlineT)))
		}
		kids = append(kids, s.Ptr)
	})
	for _, kid := range kids {
		if err := t.reach(kid, depth+1, page, run); err != nil {
			return err
		}
	}
	return nil
}

// errMaintSpace is the internal stop signal for exhausted below-bound
// space; the walk unwinds cleanly and reports done=false.
var errMaintSpace = fmt.Errorf("maintenance placement space exhausted")

// Relocate moves live content with page ids at or above bound to
// below-bound placements: node pages shadow through the ordinary COW
// path, extent runs copy whole (old runs retire), sidecar pages
// shadow and relink. canAlloc pre-flights each item against the
// below-bound free space; budget caps the vacated pages. done=false
// means the walk stopped early (budget or space) with everything
// moved so far intact — the next step resumes where content still
// sits high. moved counts vacated pages.
func (t *Tree) Relocate(bound node.PageID, budget int, canAlloc func(n, extra int) bool) (moved int, done bool, err error) {
	if t.root == 0 {
		return 0, true, nil
	}
	rw := reloWalk{t: t, bound: bound, budget: budget, canAlloc: canAlloc}
	nid, changed, err := rw.node(t.root, 0)
	if changed {
		// Root updates apply even on an early-stop unwind: frames
		// report their true state so no completed shadow is dropped.
		t.root = nid
		t.dirty = true
	}
	if err == errMaintSpace {
		err = nil // clean early stop: everything moved so far is intact
	}
	if err != nil {
		return rw.moved, false, err
	}
	return rw.moved, !rw.stopped, nil
}

type reloWalk struct {
	t        *Tree
	bound    node.PageID
	budget   int
	canAlloc func(n, extra int) bool
	moved    int
	stopped  bool
	// reserve counts not-yet-writable ancestors on the current path.
	// Each will need one below-bound page at unwind (the repoint
	// shadow), and a repoint that cannot allocate would leave the
	// parent referencing a page the child's shadow already retired —
	// so every allocation on the path proves reserve MORE single
	// pages beyond the contiguous run it takes.
	reserve int
}

// budgetOK reports whether n more vacated pages fit the step budget.
// Space is NOT proven here — every allocation licenses itself at its
// own site (shadowSelf's pre-flight, spend for extent runs, the
// sidecar pre-flight), keeping license and take in exact 1:1
// correspondence: the partial-steps test audits precisely that, so an
// unproven placement cannot hide behind a surplus license.
func (rw *reloWalk) budgetOK(n int) bool {
	if rw.stopped || rw.moved+n > rw.budget {
		rw.stopped = true
		return false
	}
	return true
}

// spend licenses and counts an n-page extent-run placement.
func (rw *reloWalk) spend(n int) bool {
	if rw.stopped || rw.moved+n > rw.budget || !rw.canAlloc(n, rw.reserve) {
		rw.stopped = true
		return false
	}
	rw.moved += n
	return true
}

// node relocates the subtree at id, returning the (possibly new) id
// and whether it changed.
func (rw *reloWalk) node(id node.PageID, depth int) (node.PageID, bool, error) {
	t := rw.t
	if depth > maxDepth {
		return 0, false, fmt.Errorf("%w: relocation walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	b, isLeaf, err := t.nodePage(id)
	if err != nil {
		return 0, false, err
	}
	// The page itself first: shadowing allocates below the bound (the
	// pager's maintenance bound governs placement) and retires id.
	nid, wbuf := id, b
	writable := false
	// shadowSelf makes the page writable, pre-flighting the placement
	// space when a fresh shadow is needed: a collateral shadow (an
	// ancestor repoint or a ref rewrite on a below-bound page) must
	// come from below-bound space too — fresh growth would allocate
	// above the boundary. errNoSpace stops the walk cleanly.
	shadowSelf := func() error {
		if writable {
			return nil
		}
		if t.w.Writable(nid) == nil && !rw.canAlloc(1, rw.reserve) {
			rw.stopped = true
			return errMaintSpace
		}
		wid, wb, err := t.writableNode(nid)
		if err != nil {
			return err
		}
		nid, wbuf, writable = wid, wb, true
		return nil
	}
	if id >= rw.bound {
		if !rw.budgetOK(1) {
			return id, false, nil
		}
		if err := shadowSelf(); err != nil {
			return nid, nid != id, err
		}
		rw.moved++
	}
	if isLeaf {
		if err := rw.remapLeafExtents(shadowSelf, func() []byte { return wbuf }); err != nil {
			return nid, nid != id, err
		}
		return nid, nid != id, nil
	}
	// Sidecar page above the bound: shadow and relink (needs the
	// branch writable for the id field rewrite).
	if t.bb != nil {
		if sid, has := t.bb.Sidecar(&t.cfg, wbuf); has && sid >= rw.bound {
			// TWO placements may happen here — the branch's collateral
			// shadow (licensed inside shadowSelf) and the sidecar's own
			// shadow, licensed separately just before it: an unproven
			// second allocation would either fall through to frontier
			// growth (an at-or-above-boundary placement) or eat a page
			// the ancestor reservation promised to an unwind repoint.
			if rw.budgetOK(1) {
				if err := shadowSelf(); err != nil {
					return nid, nid != id, err
				}
				if !rw.canAlloc(1, rw.reserve) {
					rw.stopped = true
				} else {
					if _, _, err := t.writableSidecar(wbuf, sid); err != nil {
						return nid, nid != id, err
					}
					rw.moved++
				}
			}
		}
	}
	// Separator key extents above the bound.
	if err := rw.remapBranchExtents(shadowSelf, func() []byte { return wbuf }); err != nil {
		return nid, nid != id, err
	}
	// Children: recurse, repointing on change.
	kids := []node.PageID{t.branch.Ptr0(&t.cfg, wbuf)}
	t.kb = t.kb[:0]
	t.branch.DecodeAll(&t.cfg, wbuf, &t.kb, func(s node.Sep) {
		kids = append(kids, s.Ptr)
	})
	for i, kid := range kids {
		if rw.stopped {
			break
		}
		if !writable {
			rw.reserve++
		}
		cnid, changed, cerr := rw.node(kid, depth+1)
		if !writable {
			rw.reserve--
		}
		// A changed child MUST be repointed before any error
		// propagates — the child's old page is already retired, and
		// the ancestor reservation guarantees this shadow's space. A
		// space refusal HERE is therefore a broken reservation, and
		// letting it surface as errMaintSpace would launder a dangling
		// child into a clean early stop that commits — escalate it to
		// a hard error so the batch rolls back whole.
		if changed {
			if serr := shadowSelf(); serr != nil {
				if serr == errMaintSpace {
					serr = fmt.Errorf("%w: relocation repoint shadow refused for space — the ancestor reservation is broken", ErrCorrupt)
				}
				return nid, nid != id, serr
			}
			t.bset(wbuf, i, cnid)
		}
		if cerr != nil {
			return nid, nid != id, cerr
		}
	}
	return nid, nid != id, nil
}

// bset repoints child ordinal i (0 = the below-first pointer):
// SetChild indexes separators, with -1 naming the ptr0 slot.
func (t *Tree) bset(buf []byte, i int, id node.PageID) {
	t.branch.SetChild(&t.cfg, buf, i-1, id)
}

// remapLeafExtents relocates a leaf's above-bound extent runs and
// rewrites the refs in place. The content read happens before the old
// run retires.
func (rw *reloWalk) remapLeafExtents(shadow func() error, cur func() []byte) error {
	t := rw.t
	// Collect the refs first: the remap pass must not allocate while
	// walking page bytes (writeExtent may recycle buffers).
	type item struct {
		page    node.PageID
		content uint64 // content byte length
	}
	var items []item
	seen := map[node.PageID]struct{}{}
	collect := func(page node.PageID, content uint64) {
		// Any overlap with [bound, ...) relocates the whole run — a
		// straddling run's followers sit above the bound even when
		// its head does not.
		if page+node.PageID(extRunPages(t.cfg.PageSize, content)) > rw.bound {
			if _, ok := seen[page]; !ok {
				seen[page] = struct{}{}
				items = append(items, item{page, content})
			}
		}
	}
	t.kb = t.kb[:0]
	t.leaf.DecodeAll(&t.cfg, cur(), &t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if ke != nil {
			collect(ke.Page, uint64(ke.Len)-uint64(t.inlineT))
		}
		if ve != nil {
			collect(ve.Page, ve.Len)
		}
	})
	if len(items) == 0 {
		return nil
	}
	// Shadow BEFORE copying: a copied run whose ref rewrite then
	// failed for space would leave the new run orphaned and the old
	// one retired-but-referenced. A failed shadow skips the page
	// cleanly instead.
	if err := shadow(); err != nil {
		return err
	}
	remap, err := rw.copyRuns(func(f func(node.PageID, uint64)) {
		for _, it := range items {
			f(it.page, it.content)
		}
	})
	if err != nil || len(remap) == 0 {
		return err
	}
	t.leaf.RemapExtents(&t.cfg, cur(), func(id node.PageID) (node.PageID, bool) {
		nid, ok := remap[id]
		return nid, ok
	})
	return nil
}

// remapBranchExtents is the separator twin of remapLeafExtents.
func (rw *reloWalk) remapBranchExtents(shadow func() error, cur func() []byte) error {
	t := rw.t
	type item struct {
		page    node.PageID
		content uint64
	}
	var items []item
	seen := map[node.PageID]struct{}{}
	t.kb = t.kb[:0]
	t.branch.DecodeAll(&t.cfg, cur(), &t.kb, func(s node.Sep) {
		if s.KeyExt == nil {
			return
		}
		content := uint64(s.KeyExt.Len) - uint64(t.inlineT)
		if s.KeyExt.Page+node.PageID(extRunPages(t.cfg.PageSize, content)) <= rw.bound {
			return
		}
		if _, ok := seen[s.KeyExt.Page]; !ok {
			seen[s.KeyExt.Page] = struct{}{}
			items = append(items, item{s.KeyExt.Page, content})
		}
	})
	if len(items) == 0 {
		return nil
	}
	// Shadow before copying — same orphan/dangling argument as the
	// leaf twin.
	if err := shadow(); err != nil {
		return err
	}
	remap, err := rw.copyRuns(func(f func(node.PageID, uint64)) {
		for _, it := range items {
			f(it.page, it.content)
		}
	})
	if err != nil || len(remap) == 0 {
		return err
	}
	t.branch.RemapSepExtents(&t.cfg, cur(), func(id node.PageID) (node.PageID, bool) {
		nid, ok := remap[id]
		return nid, ok
	})
	return nil
}

// copyRuns copies each offered extent run below the bound, retiring
// the original, and returns old-head -> new-head. Budget or space
// exhaustion stops the pass cleanly (the remaining refs stay put for
// a later step).
func (rw *reloWalk) copyRuns(each func(func(page node.PageID, content uint64))) (map[node.PageID]node.PageID, error) {
	t := rw.t
	remap := map[node.PageID]node.PageID{}
	var failed error
	each(func(page node.PageID, content uint64) {
		if failed != nil || rw.stopped {
			return
		}
		n := extRunPages(t.cfg.PageSize, content)
		if !rw.spend(n) {
			return
		}
		data, err := t.extent(page, content)
		if err != nil {
			failed = err
			return
		}
		nh := t.writeExtent(data)
		t.retireExtent(node.ExtentRef{Page: page, Len: content})
		remap[page] = nh
	})
	return remap, failed
}
