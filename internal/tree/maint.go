package tree

import (
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// Maintenance walks: the reachable set (the sweep's mark phase and
// the scrub's itinerary) and budget-bounded relocation over a target
// window (compaction off the tail, defrag packing). Reach rides the
// shared visit enumeration (visit.go) read-only; the relocation walk
// keeps its own frame discipline here — it alone mutates, shadowing
// copy-on-write under placement bounds — and enumerates refs through
// the node tier's header-only typed scan, children through nodeRefs
// (the split and its divergence guard are stated in visit.go's
// preamble).

// Reach visits every page reachable from the tree's root: node pages
// through page, extent runs (key and value) through run as (head,
// pageCount). Sidecar pages report through page. The visit order is
// deterministic (top-down, left-to-right).
func (t *Tree) Reach(page func(node.PageID), run func(head node.PageID, pages int)) error {
	if t.root == 0 {
		return nil
	}
	return t.visit(t.root, 0, &visitFuncs{
		node:    page,
		sidecar: page,
		keyExt: func(ke *node.KeyExtentRef) {
			run(ke.Page, node.ExtentRunPages(t.cfg.PageSize, uint64(ke.Len)-uint64(t.inlineT)))
		},
		valExt: func(ve node.ExtentRef) {
			run(ve.Page, node.ExtentRunPages(t.cfg.PageSize, ve.Len))
		},
	})
}

// errMaintSpace is the internal stop signal for exhausted below-bound
// space; the walk unwinds cleanly and reports done=false.
var errMaintSpace = fmt.Errorf("maintenance placement space exhausted")

// Relocate moves live content with page ids at or above bound to
// below-bound placements: node pages shadow through the ordinary COW
// path, extent runs copy whole (old runs retire), sidecar pages
// shadow and relink. canAlloc pre-flights each item against the
// allocatable free space; budget caps the vacated pages. done=false
// means the walk stopped early (budget or space) with everything
// moved so far intact — the next step resumes where content still
// sits high. moved counts vacated pages.
func (t *Tree) Relocate(bound node.PageID, budget int, canAlloc func(n, extra int) bool) (moved int, done bool, err error) {
	return t.RelocateRange(bound, ^node.PageID(0), budget, canAlloc)
}

// RelocateRange is Relocate over a half-open target window [lo, hi):
// live content whose pages sit inside the window relocates out of it
// (REQ-maint-defrag's vacate half; the caller bars allocation into
// the window). Same machinery, budget, and early-stop contract as
// Relocate — which is the open-ended [bound, top) special case.
func (t *Tree) RelocateRange(lo, hi node.PageID, budget int, canAlloc func(n, extra int) bool) (moved int, done bool, err error) {
	if t.root == 0 {
		return 0, true, nil
	}
	rw := reloWalk{t: t, lo: lo, hi: hi, budget: budget, canAlloc: canAlloc}
	nid, changed, err := rw.node(t.root, 0)
	if changed {
		// Root updates apply even on an early-stop unwind: frames
		// report their true state so no completed shadow is dropped.
		t.root = nid
		t.dirty = true
		// Relocation is a mutation like any other for open cursors:
		// the cache-soundness rule "every mutating path bumps gen"
		// must hold literally. Defensive today — relocation runs on
		// tx-scoped trees no cursor outlives — so nothing enforces
		// this line; it exists to keep the rule unconditional.
		t.gen++
	}
	if err == errMaintSpace {
		err = nil // clean early stop: everything moved so far is intact
	}
	if err != nil {
		return rw.moved, false, err
	}
	return rw.moved, !rw.stopped, nil
}

// relocItem is one collected extent-run candidate.
type relocItem struct {
	page    node.PageID
	content uint64 // content byte length
}

type reloWalk struct {
	t      *Tree
	lo, hi node.PageID // the target window [lo, hi): pages inside relocate out
	// items/seen are the collection scratch, reused across every node
	// the walk visits (cleared per node).
	items    []relocItem
	seen     map[node.PageID]struct{}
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
	if id >= rw.lo && id < rw.hi {
		if !rw.budgetOK(1) {
			return id, false, nil
		}
		if err := shadowSelf(); err != nil {
			return nid, nid != id, err
		}
		rw.moved++
	}
	if isLeaf {
		if err := rw.remapExtents(true, shadowSelf, func() []byte { return wbuf }); err != nil {
			return nid, nid != id, err
		}
		return nid, nid != id, nil
	}
	// Sidecar page above the bound: shadow and relink (needs the
	// branch writable for the id field rewrite).
	if t.bb != nil {
		if sid, has := t.bb.Sidecar(&t.cfg, wbuf); has && sid >= rw.lo && sid < rw.hi {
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
	if err := rw.remapExtents(false, shadowSelf, func() []byte { return wbuf }); err != nil {
		return nid, nid != id, err
	}
	// Children: recurse, repointing on change.
	var kids []node.PageID
	t.nodeRefs(wbuf, false, nil, nil, func(kid node.PageID) {
		kids = append(kids, kid)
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

// remapExtents relocates a node page's above-bound extent runs (leaf
// entry key/value extents, or separator key extents) and rewrites the
// refs in place. The content read happens before the old run retires.
func (rw *reloWalk) remapExtents(isLeaf bool, shadow func() error, cur func() []byte) error {
	t := rw.t
	// Collect the refs first: the remap pass must not allocate while
	// walking page bytes (writeExtent may recycle buffers). The
	// collection reuses walk-scoped scratch (items/seen), cleared per
	// node — fresh maps per node dominated allocation. SOUND ONLY
	// because this function completes before rw.node recurses: a call
	// under the recursion would clear a parent frame's collection
	// mid-use (the kids slice below cannot be hoisted for the same
	// reason, inverted). The per-node dedup itself is defensive: the
	// writer mints a fresh extent per overflow value and the loader
	// promotes rather than re-encodes, so no legal page repeats a
	// head (the overflow SEPARATOR KEY's extent is the minted case
	// the argument covers) — a dedup-removal mutant survives on that
	// uniqueness (attested), and the clear preserves the per-node
	// contract regardless.
	if rw.seen == nil {
		rw.seen = map[node.PageID]struct{}{}
	}
	rw.items = rw.items[:0]
	clear(rw.seen)
	collect := func(page node.PageID, content uint64) {
		// Any overlap with the window relocates the whole run — a
		// straddling run's followers sit inside even when its head
		// does not.
		if end := page + node.PageID(node.ExtentRunPages(t.cfg.PageSize, content)); end > rw.lo && page < rw.hi {
			if _, ok := rw.seen[page]; !ok {
				rw.seen[page] = struct{}{}
				rw.items = append(rw.items, relocItem{page, content})
			}
		}
	}
	if isLeaf {
		t.leaf.ExtentRefs(&t.cfg, cur(),
			func(ke node.KeyExtentRef) { collect(ke.Page, uint64(ke.Len)-uint64(t.inlineT)) },
			func(ve node.ExtentRef) { collect(ve.Page, ve.Len) })
	} else {
		t.branch.SepExtentRefs(&t.cfg, cur(),
			func(ke node.KeyExtentRef) { collect(ke.Page, uint64(ke.Len)-uint64(t.inlineT)) })
	}
	if len(rw.items) == 0 {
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
		for _, it := range rw.items {
			f(it.page, it.content)
		}
	})
	if err != nil || len(remap) == 0 {
		return err
	}
	lookup := func(id node.PageID) (node.PageID, bool) {
		nid, ok := remap[id]
		return nid, ok
	}
	if isLeaf {
		t.leaf.RemapExtents(&t.cfg, cur(), lookup)
	} else {
		t.branch.RemapSepExtents(&t.cfg, cur(), lookup)
	}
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
		n := node.ExtentRunPages(t.cfg.PageSize, content)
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
