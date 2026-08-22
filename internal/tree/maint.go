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
// copy-on-write under placement bounds — and enumerates refs and
// children through the same node-tier header-only typed scans visit
// rides (the divergence guards are stated in visit.go's preamble).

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
		keyExt: func(ke node.KeyExtentRef) {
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
	return t.RelocateRange(bound, ^node.PageID(0), budget, canAlloc, nil)
}

// RelocateRange is Relocate over a half-open target window [lo, hi):
// live content whose pages sit inside the window relocates out of it
// (REQ-maint-defrag's vacate half; the caller bars allocation into
// the window). Same machinery, budget, and early-stop contract as
// Relocate — which is the open-ended [bound, top) special case.
func (t *Tree) RelocateRange(lo, hi node.PageID, budget int, canAlloc func(n, extra int) bool, esc *RelocEscalation) (moved int, done bool, err error) {
	m, _, _, done, err := t.RelocateCircuitSlice([]RelocWindow{{Lo: lo, Hi: hi}}, budget, 0, nil, canAlloc, esc)
	return m, done, err
}

// RelocWindow is one half-open relocation target [Lo, Hi).
type RelocWindow struct{ Lo, Hi node.PageID }

// RelocEscalation is the step-scoped over-budget admission slot
// (REQ-maint-compact): a walk that has relocated nothing may admit
// ONE item larger than the whole step budget — at most once per
// STEP, the slot shared by pointer across the step's per-tree walks
// — with placement pre-checked against already-pooled space only
// (CanPlace never pulls the log; the ordinary drain cadence is what
// surfaces the log into the pool). nil disables escalation: the
// walk keeps the strict budget.
type RelocEscalation struct {
	CanPlace func(n, extra int) bool
	used     bool
}

// RelocateCircuitSlice runs one bounded slice of a relocation
// circuit over this tree: live content inside ANY window relocates
// out, bounded by budget in vacated pages and — when visitBudget is
// positive — by visitBudget in visited nodes. resume, when non-nil,
// is the child-index path a prior slice paused at: the walk descends
// it and continues from there. A pause (either bound, or a space
// stop) returns the resume path; done=true means the tree's
// traversal completed this slice. A resume path staled by
// intervening splits or merges degrades coverage only
// (REQ-maint-defrag: the completion check — not the walk — admits a
// window to the packed state).
func (t *Tree) RelocateCircuitSlice(wins []RelocWindow, budget, visitBudget int, resume []int, canAlloc func(n, extra int) bool, esc *RelocEscalation) (moved, visited int, pausedAt []int, done bool, err error) {
	if t.root == 0 {
		return 0, 0, nil, true, nil
	}
	rw := reloWalk{t: t, wins: wins, budget: budget, canAlloc: canAlloc, esc: esc,
		visitBudget: visitBudget, resume: resume, seeking: len(resume) > 0}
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
		return rw.moved, rw.visited, nil, false, err
	}
	if rw.stopped {
		return rw.moved, rw.visited, rw.stopPath, false, nil
	}
	return rw.moved, rw.visited, nil, true, nil
}

// relocItem is one collected extent-run candidate.
type relocItem struct {
	page    node.PageID
	content uint64 // content byte length
}

type reloWalk struct {
	t    *Tree
	wins []RelocWindow // sorted, disjoint targets: pages inside relocate out
	// items/seen are the collection scratch, reused across every node
	// the walk visits (cleared per node).
	items []relocItem
	seen  map[node.PageID]struct{}
	// The slice bounds and circuit resume state: visited counts
	// processed nodes against visitBudget (0 = unbounded); path is
	// the live child-index path; stopPath records where a pause
	// happened; seeking replays a prior slice's stopPath — path
	// nodes' own processing is skipped (done last slice), and the
	// node AT the path's end is processed fresh (its visit was the
	// one refused).
	visitBudget int
	visited     int
	resume      []int
	path        []int
	stopPath    []int
	seeking     bool
	budget      int
	canAlloc    func(n, extra int) bool
	esc         *RelocEscalation
	moved       int
	stopped     bool
	// reserve counts not-yet-writable ancestors on the current path.
	// Each will need one below-bound page at unwind (the repoint
	// shadow), and a repoint that cannot allocate would leave the
	// parent referencing a page the child's shadow already retired —
	// so every allocation on the path proves reserve MORE single
	// pages beyond the contiguous run it takes.
	reserve int
}

// recordPause snapshots the live path as the resume position —
// ALWAYS non-nil, so an empty path (a pause at the root frame) is
// distinguishable from a lost position (the nil a recording bug
// would leave, restoring the whole-tree re-walk).
func (rw *reloWalk) recordPause() {
	rw.stopPath = append(make([]int, 0, len(rw.path)), rw.path...)
}

// inWin reports whether id lies inside any target window; winOverlap
// whether the run [start, end) overlaps one. wins are sorted and
// disjoint, so the last window starting at or before the probe is
// the only candidate.
func (rw *reloWalk) inWin(id node.PageID) bool { return rw.winOverlap(id, id+1) }

func (rw *reloWalk) winOverlap(start, end node.PageID) bool {
	lo, hi := 0, len(rw.wins)
	for lo < hi {
		mid := (lo + hi) / 2
		if rw.wins[mid].Lo < end {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo > 0 && rw.wins[lo-1].Hi > start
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

// spend licenses and counts an n-page extent-run placement. A
// refusal records the pause position: losing it restores the
// whole-tree re-walk the circuit design exists to remove (the next
// slice would restart this tree at its root).
func (rw *reloWalk) spend(n int) bool {
	if rw.stopped {
		rw.recordPause()
		return false
	}
	if rw.moved+n > rw.budget {
		// The one escalation (REQ-maint-compact): nothing relocated
		// yet, the item alone exceeds the whole budget, the step's
		// slot is unused, and ALREADY-POOLED space can host it — the
		// pool-only check because a log-pulling probe here would
		// re-list the whole backlog every step for a permanently
		// unplaceable item. budgetOK needs no twin arm: its n is
		// always 1, which can never exceed a whole positive budget.
		if rw.esc == nil || rw.esc.used || rw.moved != 0 || n <= rw.budget || !rw.esc.CanPlace(n, rw.reserve) {
			rw.stopped = true
			rw.recordPause()
			return false
		}
		rw.esc.used = true
	} else if !rw.canAlloc(n, rw.reserve) {
		rw.stopped = true
		rw.recordPause()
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
			// A space stop is resumable at this same position — the
			// space may exist by the next slice.
			rw.recordPause()
			return errMaintSpace
		}
		wid, wb, err := t.writableNode(nid)
		if err != nil {
			return err
		}
		nid, wbuf, writable = wid, wb, true
		return nil
	}
	// Visit accounting and circuit seek. A node on the seek path's
	// interior was processed last slice — skip its own work and
	// descend; the node AT the path's end is the one whose visit was
	// refused, processed fresh now.
	onSeekInterior := rw.seeking && depth < len(rw.resume)
	if rw.seeking && depth >= len(rw.resume) {
		rw.seeking = false
	}
	if !onSeekInterior {
		if rw.visitBudget > 0 && rw.visited >= rw.visitBudget {
			rw.recordPause()
			rw.stopped = true
			return id, false, nil
		}
		rw.visited++
	}
	if !onSeekInterior && rw.inWin(id) {
		if !rw.budgetOK(1) {
			rw.recordPause()
			return id, false, nil
		}
		if err := shadowSelf(); err != nil {
			return nid, nid != id, err
		}
		// One unit per node today; a relocated node charges its WHOLE
		// unit run (REQ-maint-compact), so multi-unit node geometry
		// multiplies this by the run width, never leaves it at 1.
		rw.moved++
	}
	if isLeaf {
		if err := rw.remapExtents(true, shadowSelf, func() []byte { return wbuf }); err != nil {
			return nid, nid != id, err
		}
		return nid, nid != id, nil
	}
	// Sidecar chain pages above the bound: relocate the chain PREFIX
	// down to the deepest in-window page, head-first — moving a page
	// makes it writable, so it can hold the rewritten link to its
	// successor's shadow, and the branch holds the head's (needs the
	// branch writable for the id field rewrite). A prefix stop at any
	// point leaves a consistent chain: every written link names a live
	// page.
	if t.bb != nil {
		if head, has := t.bb.Sidecar(&t.cfg, wbuf); has && !onSeekInterior {
			pages, err := t.chain(head)
			if err != nil {
				return nid, nid != id, err
			}
			deepest := -1
			for i, p := range pages {
				if rw.inWin(p.id) {
					deepest = i
				}
			}
			var prev []byte // the moved predecessor's shadow (nil = the branch holds the link)
			for i := 0; deepest >= 0 && i <= deepest; i++ {
				if b := t.w.Writable(pages[i].id); b != nil {
					// Already this batch's page: nothing to move; it
					// can hold its successor's link.
					prev = b
					continue
				}
				// TWO placements may happen per moved page — the
				// branch's collateral shadow (licensed inside
				// shadowSelf, first page only) and the chain page's own
				// shadow, licensed separately just before it: an
				// unproven second allocation would either fall through
				// to frontier growth (an at-or-above-boundary
				// placement) or eat a page the ancestor reservation
				// promised to an unwind repoint.
				if !rw.budgetOK(1) {
					rw.recordPause()
					break
				}
				if err := shadowSelf(); err != nil {
					return nid, nid != id, err
				}
				if !rw.canAlloc(1, rw.reserve) {
					rw.stopped = true
					rw.recordPause()
					break
				}
				sid2, sb2, err := t.w.Shadow(pages[i].id)
				if err != nil {
					return nid, nid != id, fmt.Errorf("%w: %v", ErrCorrupt, err)
				}
				t.countPages(1, kindSidecar)
				t.w.Retire(pages[i].id)
				if prev == nil {
					if !t.bb.RelinkSidecar(&t.cfg, wbuf, sid2) {
						return nid, nid != id, fmt.Errorf("%w: relink of chain head on an unlinked page", ErrCorrupt)
					}
				} else if !node.SetSidecarNext(prev, sid2) {
					return nid, nid != id, fmt.Errorf("%w: chain link rewrite on a non-sidecar page", ErrCorrupt)
				}
				prev = sb2
				rw.moved++ // whole-run charge rule as above
			}
		}
	}
	// Separator key extents above the bound.
	if err := rw.remapExtents(false, shadowSelf, func() []byte { return wbuf }); err != nil {
		return nid, nid != id, err
	}
	// Children: recurse, repointing on change. A seek-interior frame
	// starts at its recorded child index (earlier children completed
	// last slice); everyone else starts at 0.
	var kids []node.PageID
	t.branch.Children(&t.cfg, wbuf, func(kid node.PageID) {
		kids = append(kids, kid)
	})
	start := 0
	if onSeekInterior {
		if rw.resume[depth] < len(kids) {
			start = rw.resume[depth]
		} else {
			// The recorded child index is out of range — a merge
			// staled the path. Re-walk this subtree from its first
			// child, and STOP seeking below: deeper frames treated
			// as interior would silently skip their own processing.
			rw.seeking = false
		}
	}
	for i := start; i < len(kids); i++ {
		kid := kids[i]
		if rw.stopped {
			break
		}
		rw.path = append(rw.path, i)
		if !writable {
			rw.reserve++
		}
		cnid, changed, cerr := rw.node(kid, depth+1)
		rw.path = rw.path[:len(rw.path)-1]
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
		// Any overlap with a window relocates the whole run — a
		// straddling run's followers sit inside even when its head
		// does not.
		if end := page + node.PageID(node.ExtentRunPages(t.cfg.PageSize, content)); rw.winOverlap(page, end) {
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
