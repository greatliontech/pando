package tree

import (
	"cmp"
	"context"
	"fmt"
	"slices"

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

// Reach visits every page reachable from the tree's root: node
// frames through page as (head, units) — the frame spans the tree's
// whole unit run, and the run length is the tree's own, reported
// with the head so a units-denominated consumer never derives it
// elsewhere — extent runs (key and value) through run as (head,
// units). Sidecar frames report through page. The visit order is
// deterministic (top-down, left-to-right).
func (t *Tree) onReachFrame(id node.UnitID) {
	t.reachPage(id, t.runUnits)
}

func (t *Tree) onReachKeyExt(ke node.KeyExtentRef) {
	t.reachRun(ke.Page, t.keyExtRunUnits(ke))
}

func (t *Tree) onReachValExt(ve node.ExtentRef) {
	t.reachRun(ve.Page, node.ExtentRunUnits(ve.Len))
}

func (t *Tree) Reach(page func(head node.UnitID, units int), run func(head node.UnitID, units int)) error {
	if t.root == 0 {
		return nil
	}
	if t.sinkOwner != t {
		t.initSinks()
	}
	prevPage, prevRun := t.reachPage, t.reachRun
	t.reachPage, t.reachRun = page, run
	defer func() {
		t.reachPage, t.reachRun = prevPage, prevRun
	}()
	return t.visit(t.root, 0, &t.reachFuncs)
}

// keyExtRunUnits is the unit count of a key extent's run: its tail
// past the inline threshold, rounded to units, plus the head. A
// reference whose length is at or below the threshold is malformed —
// no tail exists — and names its head alone rather than wrapping the
// subtraction into a count no walk could finish.
func (t *Tree) keyExtRunUnits(ke node.KeyExtentRef) int {
	tail, ok := t.keyExtContent(ke)
	if !ok {
		return 1
	}
	return node.ExtentRunUnits(tail)
}

// ReachRecords is the verifying Reach: page judges every node frame
// before anything of it is parsed — a non-nil error rejects the
// frame, nothing of it is read and nothing under it is reached, the
// walk continues with the next sibling, and the root rejected ends
// the walk with ErrRootRejected wrapping that error; an accepted
// leaf's page bytes reach leaf before the leaf's extent runs,
// borrowed for the call; a non-root page whose read fails, or whose
// own structure refuses to parse after its verdict accepted it (its
// extent references, its sidecar link or chain, its child table), is
// handed to unreadable with its id and the error, which continues
// the walk (true) — past an unreadable page, and on with whatever of
// a malformed page still parses, a refused child table naming no
// child — or fails it (false); the root's own refusal always fails
// the walk. Sidecar frames are judged by page as well, before their
// link is read: a rejected or unreadable one ends its chain and the
// walk goes on to the children. The scrub walks every tree this way
// and the sweep marks this way, so neither parses a frame its
// verdict rejected.
func (t *Tree) ReachRecords(page func(head node.UnitID, units int) error, run func(head node.UnitID, units int), leaf func(id node.UnitID, b []byte), unreadable func(id node.UnitID, err error) bool) error {
	return t.visitRecords(nil, false, page, run, leaf, unreadable)
}

// ReachRecordsContext is ReachRecords honoring ctx cancellation between
// visited frames, sidecar hops, and extent runs.
func (t *Tree) ReachRecordsContext(ctx context.Context, page func(head node.UnitID, units int) error, run func(head node.UnitID, units int), leaf func(id node.UnitID, b []byte), unreadable func(id node.UnitID, err error) bool) error {
	return t.visitRecords(ctx, false, page, run, leaf, unreadable)
}

// ReachDedupContext walks and verifies every reachable node frame, sidecar
// frame, overflow extent run, and optional leaf payload under fail-closed
// all-or-nothing semantics, skipping already-completed immutable COW subtrees
// via skipSubtree and recording completed subtrees via doneSubtree.
//
// Unlike ReachRecords and ScrubRecords, ReachDedupContext accepts no
// unreadable continuation hook: any node, sidecar, extent-run, leaf,
// structural, depth, or cancellation error aborts the walk immediately without
// calling doneSubtree on the failing node or any of its ancestors.
func (t *Tree) ReachDedupContext(
	ctx context.Context,
	page func(head node.UnitID, units int) error,
	run func(head node.UnitID, units int) error,
	leaf func(id node.UnitID, b []byte) error,
	skipSubtree func(node.UnitID) bool,
	doneSubtree func(node.UnitID),
) error {
	if ctx != nil && ctx.Done() == nil {
		ctx = nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if t.root == 0 {
		return nil
	}
	var runErr error
	vf := visitFuncs{
		leafErr:     leaf,
		runErr:      &runErr,
		failFast:    true,
		ctx:         ctx,
		skipSubtree: skipSubtree,
		doneSubtree: doneSubtree,
	}
	if page != nil {
		vf.verdict = func(id node.UnitID, _ []byte) error { return page(id, t.runUnits) }
	} else {
		vf.verdict = noopVerdict
	}
	if run != nil {
		vf.keyExt = func(ke node.KeyExtentRef) {
			if runErr != nil {
				return
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					runErr = err
					return
				}
			}
			runErr = run(ke.Page, t.keyExtRunUnits(ke))
		}
		vf.valExt = func(ve node.ExtentRef) {
			if runErr != nil {
				return
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					runErr = err
					return
				}
			}
			runErr = run(ve.Page, node.ExtentRunUnits(ve.Len))
		}
	}
	return t.visit(t.root, 0, &vf)
}

// ScrubRecords is ReachRecords with full layout structural validation
// enabled on every accepted node and sidecar frame (REQ-maint-scrub).
func (t *Tree) ScrubRecords(page func(head node.UnitID, units int) error, run func(head node.UnitID, units int), leaf func(id node.UnitID, b []byte), unreadable func(id node.UnitID, err error) bool) error {
	return t.visitRecords(nil, true, page, run, leaf, unreadable)
}

// ScrubRecordsContext is ScrubRecords honoring ctx cancellation between
// visited frames, sidecar hops, and extent runs.
func (t *Tree) ScrubRecordsContext(ctx context.Context, page func(head node.UnitID, units int) error, run func(head node.UnitID, units int), leaf func(id node.UnitID, b []byte), unreadable func(id node.UnitID, err error) bool) error {
	return t.visitRecords(ctx, true, page, run, leaf, unreadable)
}

func (t *Tree) visitRecords(ctx context.Context, validate bool, page func(head node.UnitID, units int) error, run func(head node.UnitID, units int), leaf func(id node.UnitID, b []byte), unreadable func(id node.UnitID, err error) bool) error {
	if ctx != nil && ctx.Done() == nil {
		ctx = nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if t.root == 0 {
		return nil
	}
	vf := visitFuncs{
		verdict:    noopVerdict,
		leafPage:   leaf,
		unreadable: unreadable,
		validate:   validate,
		ctx:        ctx,
	}
	if page != nil {
		vf.verdict = func(id node.UnitID, _ []byte) error { return page(id, t.runUnits) }
	}
	if run != nil {
		if ctx == nil {
			vf.keyExt = func(ke node.KeyExtentRef) {
				run(ke.Page, t.keyExtRunUnits(ke))
			}
			vf.valExt = func(ve node.ExtentRef) {
				run(ve.Page, node.ExtentRunUnits(ve.Len))
			}
		} else {
			vf.keyExt = func(ke node.KeyExtentRef) {
				if ctx.Err() != nil {
					return
				}
				run(ke.Page, t.keyExtRunUnits(ke))
			}
			vf.valExt = func(ve node.ExtentRef) {
				if ctx.Err() != nil {
					return
				}
				run(ve.Page, node.ExtentRunUnits(ve.Len))
			}
		}
	}
	return t.visit(t.root, 0, &vf)
}

// errMaintSpace is the internal stop signal for exhausted below-bound
// space; the walk unwinds cleanly and reports done=false.
const errMaintSpace Error = "maintenance placement space exhausted"

// Relocate moves live content with page ids at or above bound to
// below-bound placements: node pages shadow through the ordinary COW
// path, extent runs copy whole (old runs retire), sidecar pages
// shadow and relink. canAlloc pre-flights each item against the
// allocatable free space; budget caps the vacated pages. done=false
// means the walk stopped early (budget or space) with everything
// moved so far intact — the next step resumes where content still
// sits high. moved counts vacated pages.
func (t *Tree) Relocate(bound node.UnitID, budget int, canAlloc func(n, reserveFrames, frameUnits int) bool) (moved int, done bool, err error) {
	return t.RelocateRange(bound, ^node.UnitID(0), budget, canAlloc, nil)
}

// RelocateRange is Relocate over a half-open target window [lo, hi):
// live content whose pages sit inside the window relocates out of it
// (REQ-maint-defrag's vacate half; the caller bars allocation into
// the window). Same machinery, budget, and early-stop contract as
// Relocate — which is the open-ended [bound, top) special case.
func (t *Tree) RelocateRange(lo, hi node.UnitID, budget int, canAlloc func(n, reserveFrames, frameUnits int) bool, esc *RelocEscalation) (moved int, done bool, err error) {
	m, _, _, done, err := t.RelocateCircuitSlice([]node.UnitRange{{Lo: lo, Hi: hi}}, budget, 0, nil, canAlloc, esc)
	return m, done, err
}

// RelocEscalation is the step-scoped over-budget admission slot
// (REQ-maint-compact): a walk that has relocated nothing may admit
// ONE item larger than the whole step budget — at most once per
// STEP, the slot shared by pointer across the step's per-tree walks
// — with placement pre-checked against already-pooled space only
// (CanPlace never pulls the log; the ordinary drain cadence is what
// surfaces the log into the pool). nil disables escalation: the
// walk keeps the strict budget.
type RelocEscalation struct {
	CanPlace func(n, reserveFrames, frameUnits int) bool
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
func (t *Tree) RelocateCircuitSlice(wins []node.UnitRange, budget, visitBudget int, resume []int, canAlloc func(n, reserveFrames, frameUnits int) bool, esc *RelocEscalation) (moved, visited int, pausedAt []int, done bool, err error) {
	if err := t.writable(); err != nil {
		return 0, 0, nil, false, err
	}
	if err := t.gate(); err != nil {
		return 0, 0, nil, false, err
	}
	if t.root == 0 {
		return 0, 0, nil, true, nil
	}
	// The walk's membership bisection needs its targets sorted by
	// address; the chooser ranks windows by what they reclaim, so the
	// walk orders its own copy — the precondition is the walk's to
	// hold, never a caller's. A list already in order (every single
	// window, the compaction bound's among them) is used as given.
	byLo := func(a, b node.UnitRange) int { return cmp.Compare(a.Lo, b.Lo) }
	if !slices.IsSortedFunc(wins, byLo) {
		wins = slices.Clone(wins)
		slices.SortFunc(wins, byLo)
	}
	rw := &t.relo
	rw.init(t, wins, budget, visitBudget, resume, canAlloc, esc)
	nid, changed, err := rw.node(t.root, 0, t.rootMaxEpoch)
	if changed || rw.moved > 0 || rw.mutated {
		// Root updates apply even on an early-stop unwind: frames
		// report their true state so no completed shadow is dropped.
		// Checking rw.moved > 0 || rw.mutated also covers in-place child
		// repoints and collateral shadows that paused before charging moved
		// under an already-writable root (nid == t.root, changed == false).
		t.root = nid
		t.dirty = true
		t.rootMaxEpoch = 2
		t.gen++
		t.clearHint()
		t.wcValid = false
	}
	if err == errMaintSpace {
		err = nil // clean early stop: everything moved so far is intact
	}
	moved, visited, stopPath, stopped := rw.moved, rw.visited, rw.stopPath, rw.stopped
	rw.clearRefs()
	if err != nil {
		t.clearHint()
		t.wcValid = false
		return moved, visited, nil, false, t.poison(err)
	}
	if stopped {
		return moved, visited, stopPath, false, nil
	}
	return moved, visited, nil, true, nil
}

// relocItem is one collected extent-run candidate.
type relocItem struct {
	page    node.UnitID
	content uint64 // content byte length
}

type reloWalk struct {
	t    *Tree
	wins []node.UnitRange // disjoint targets, sorted at entry: pages inside relocate out
	// items/seen/remap/kids are walk-scoped scratch reused across nodes
	// and across RelocateCircuitSlice calls on the same Tree.
	items        []relocItem
	seen         map[node.UnitID]struct{}
	remap        map[node.UnitID]node.UnitID
	kids         [][]node.UnitID
	curOrigEpoch uint8
	refErr       error
	refVerbatim  bool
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
	canAlloc    func(n, reserveFrames, frameUnits int) bool
	esc         *RelocEscalation
	escUsed     bool // walk-local oversized slot when no esc is threaded
	escPending  bool // an oversized admission awaiting its space proof; charge burns the slot
	moved       int
	mutated     bool // true if any node, sidecar, extent, or child pointer changed
	stopped     bool
	// reserve counts not-yet-writable ancestors on the current path.
	// Each will need one below-bound page at unwind (the repoint
	// shadow), and a repoint that cannot allocate would leave the
	// parent referencing a page the child's shadow already retired —
	// so every allocation on the path proves reserve MORE single
	// pages beyond the contiguous run it takes.
	reserve int
}

func (rw *reloWalk) init(t *Tree, wins []node.UnitRange, budget, visitBudget int, resume []int, canAlloc func(n, reserveFrames, frameUnits int) bool, esc *RelocEscalation) {
	rw.t = t
	rw.wins = wins
	rw.refErr = nil
	rw.visitBudget = visitBudget
	rw.visited = 0
	rw.resume = resume
	rw.path = rw.path[:0]
	rw.stopPath = nil
	rw.seeking = len(resume) > 0
	rw.budget = budget
	rw.canAlloc = canAlloc
	rw.esc = esc
	rw.escUsed = false
	rw.escPending = false
	rw.moved = 0
	rw.mutated = false
	rw.stopped = false
	rw.reserve = 0
}

func (rw *reloWalk) clearRefs() {
	rw.wins = nil
	rw.resume = nil
	rw.stopPath = nil
	rw.canAlloc = nil
	rw.esc = nil
	rw.refErr = nil
}

func (rw *reloWalk) releasePages() {
	rw.clearRefs()
	rw.t = nil
	rw.items = rw.items[:0]
	rw.path = rw.path[:0]
	for i := range rw.kids {
		rw.kids[i] = rw.kids[i][:0]
	}
}

// recordPause snapshots the live path as the resume position —
// ALWAYS non-nil, so an empty path (a pause at the root frame) is
// distinguishable from a lost position (the nil a recording bug
// would leave, restoring the whole-tree re-walk).
func (rw *reloWalk) recordPause() {
	rw.stopPath = append(make([]int, 0, len(rw.path)), rw.path...)
}

// budgetOK reports whether n more vacated units fit the step budget.
// Space is NOT proven here — every allocation licenses itself at its
// own site (shadowSelf's pre-flight, spend for extent runs, the
// sidecar pre-flight), keeping license and take in exact 1:1
// correspondence: the partial-steps test audits precisely that, so an
// unproven placement cannot hide behind a surplus license.
func (rw *reloWalk) budgetOK(n int) bool {
	if rw.stopped {
		return false
	}
	if rw.moved+n > rw.budget {
		// The oversized-item escalation (REQ-maint-compact): the
		// budget alone never refuses an item larger than the whole
		// budget — at most one such item per step is admitted whole,
		// this arm sharing the step's one slot with spend's extent
		// arm. Space is still proven at the site (shadowSelf's
		// canAlloc); only the budget bar lifts, and the slot burns
		// only when the admitted item actually moves (charge) — a
		// space-refused admission leaves the slot for a later walk's
		// placeable item, which the budget alone must never refuse.
		// Reachable when a node run exceeds the budget (runUnits >
		// budget).
		if rw.moved == 0 && n > rw.budget && !rw.escSlotUsed() {
			rw.escPending = true
			return true
		}
		rw.stopped = true
		return false
	}
	return true
}

// escSlotUsed reads, and markEscSlot burns, the step's ONE
// oversized-item slot (REQ-maint-compact admits at most one
// budget-exceeding item per step), shared by budgetOK's node arm and
// spend's extent arm. The slot rides the caller's RelocEscalation
// when one is threaded (its lifetime is the step, across the step's
// per-tree walks and circuit slices); with esc nil it is walk-local —
// callers threading no escalation state must treat one call as one
// step (relocateAll-style per-tree loops thread an esc for exactly
// this reason).
func (rw *reloWalk) escSlotUsed() bool {
	if rw.esc != nil {
		return rw.esc.used
	}
	return rw.escUsed
}

func (rw *reloWalk) markEscSlot() {
	if rw.esc != nil {
		rw.esc.used = true
		return
	}
	rw.escUsed = true
}

// charge counts n moved units, burning the escalation slot exactly
// when the move was the oversized admission — after its space proof
// succeeded, never before (spend keeps proof and burn coupled in its
// own condition; this is the node/sidecar arms' coupling point).
func (rw *reloWalk) charge(n int) {
	rw.moved += n
	if rw.escPending {
		rw.markEscSlot()
		rw.escPending = false
	}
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
		// The oversized-item escalation (REQ-maint-compact): nothing
		// relocated yet, the item alone exceeds the whole budget, the
		// step's slot is unused, and ALREADY-POOLED space can host it
		// — the pool-only check because a log-pulling probe here
		// would re-list the whole backlog every step for a
		// permanently unplaceable item. The slot is shared with
		// budgetOK's node arm: one budget-exceeding item per step,
		// whichever class claims it first.
		if rw.esc == nil || rw.escSlotUsed() || rw.moved != 0 || n <= rw.budget || !rw.esc.CanPlace(n, rw.reserve, rw.t.runUnits) {
			rw.stopped = true
			rw.recordPause()
			return false
		}
		rw.markEscSlot()
	} else if !rw.canAlloc(n, rw.reserve, rw.t.runUnits) {
		rw.stopped = true
		rw.recordPause()
		return false
	}
	rw.moved += n
	return true
}

// node relocates the subtree at id, returning the (possibly new) id
// and whether it changed.
func (rw *reloWalk) node(id node.UnitID, depth int, parentEpoch uint8) (node.UnitID, bool, error) {
	t := rw.t
	if depth > maxDepth {
		return 0, false, fmt.Errorf("%w: relocation walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	origEpoch, err := t.stepFrameEpoch(id, parentEpoch)
	if err != nil {
		return 0, false, err
	}
	origW := origEpoch == 2
	// Read as a reader: every page this walk relocates or retires by a
	// name read here is repointed through this page's shadow, which
	// is judged at the copy (writableChild) before anything can
	// commit — a rotted name is refused there and the batch rolls
	// back, retirements included — so a frame the walk only descends
	// through is never copied or hashed.
	b, isLeaf, err := t.nodePage(id)
	if err != nil {
		return 0, false, err
	}
	if err := t.checkNodeFrameRefs(id, 0, b, isLeaf, origEpoch); err != nil {
		return 0, false, err
	}
	if !isLeaf && t.bb != nil && origEpoch < 2 {
		head, has, serr := t.bb.Sidecar(&t.cfg, b)
		if serr != nil {
			return 0, false, t.verdict(id, serr)
		}
		if has {
			pages, cerr := t.chain(id, head)
			if cerr != nil {
				return 0, false, cerr
			}
			curEp := origEpoch
			for _, p := range pages {
				hopEp := t.w.MaxAllocEpoch(p.ID, t.runUnits)
				hopW := t.w.Writable(p.ID, t.runUnits) != nil
				if hopEp > curEp || (hopEp == 2 && !hopW) {
					return 0, false, t.verdict(p.ID, errCommittedRefsWritable)
				}
				if !hopW {
					curEp = hopEp
				}
			}
		}
	}
	// The page itself first: shadowing allocates below the bound (the
	// pager's maintenance bound governs placement) and retires id.
	nid, wbuf := id, b
	writable := false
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
	// Whole-run membership: a frame straddling a window boundary has
	// live units inside even when its head sits outside — any overlap
	// relocates the whole frame, exactly the extent-run rule below.
	if !onSeekInterior && !origW && node.Overlaps(rw.wins, id, id+node.UnitID(rw.t.runUnits)) {
		if !rw.budgetOK(rw.t.runUnits) {
			rw.recordPause()
			return id, false, nil
		}
		var serr error
		nid, wbuf, writable, serr = rw.shadowNode(nid, wbuf, writable, origEpoch)
		if serr != nil {
			return nid, nid != id, serr
		}
		// A relocated node charges its WHOLE unit run against the
		// budget and the counters (REQ-maint-compact) — the bound
		// stays byte-proportional at every node size.
		rw.charge(rw.t.runUnits)
	}
	if isLeaf {
		var rerr error
		nid, wbuf, writable, rerr = rw.remapExtents(nid, wbuf, writable, true, origEpoch)
		if rerr != nil {
			return nid, nid != id, rerr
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
		head, has, err := t.bb.Sidecar(&t.cfg, wbuf)
		if err != nil {
			return nid, nid != id, t.verdict(nid, err)
		}
		if has && !onSeekInterior {
			// Read as a reader, like the node: a moved chain page's
			// link is rewritten in its predecessor's shadow or the
			// branch's, each judged at the copy, head-first — every
			// link a move acts on is judged before the next page is
			// touched, and a mismatch rolls the batch back.
			pages, err := t.chain(nid, head)
			if err != nil {
				return nid, nid != id, err
			}
			branchCurEpoch := origEpoch
			if writable || origW {
				branchCurEpoch = 2
			}
			curEp := branchCurEpoch
			deepest := -1
			for i, p := range pages {
				hopEp := t.w.MaxAllocEpoch(p.ID, t.runUnits)
				hopW := t.w.Writable(p.ID, t.runUnits) != nil
				if hopEp > curEp || (hopEp == 2 && !hopW) {
					return nid, nid != id, t.verdict(p.ID, errCommittedRefsWritable)
				}
				if !hopW {
					curEp = hopEp
				}
				// Whole-run membership, as for node frames above.
				if node.Overlaps(rw.wins, p.ID, p.ID+node.UnitID(t.runUnits)) {
					deepest = i
				}
			}
			if deepest >= 0 {
				if _, err := t.adoptChain(nid, head, nil, branchCurEpoch); err != nil {
					return nid, nid != id, err
				}
			}
			var prev []byte // the moved predecessor's shadow (nil = the branch holds the link)
			for i := 0; deepest >= 0 && i <= deepest; i++ {
				if b := t.w.Writable(pages[i].ID, t.runUnits); b != nil {
					// Already this batch's page: nothing to move; it
					// can hold its successor's link.
					prev = b
					continue
				}
				// TWO placements may happen per moved page — the
				// branch's collateral shadow (licensed inside
				// shadowNode, first page only) and the chain page's own
				// shadow, licensed separately just before it: an
				// unproven second allocation would either fall through
				// to frontier growth (an at-or-above-boundary
				// placement) or eat a page the ancestor reservation
				// promised to an unwind repoint.
				if !rw.budgetOK(t.runUnits) {
					rw.recordPause()
					break
				}
				var serr error
				nid, wbuf, writable, serr = rw.shadowNode(nid, wbuf, writable, origEpoch)
				if serr != nil {
					return nid, nid != id, serr
				}
				if !rw.canAlloc(t.runUnits, rw.reserve, t.runUnits) {
					rw.stopped = true
					rw.recordPause()
					break
				}
				sid2, sb2, err := t.w.Shadow(pages[i].ID, t.runUnits)
				if err != nil {
					return nid, nid != id, corruptRead(err)
				}
				if err := t.validateSidecar(sb2); err != nil {
					return nid, nid != id, t.verdict(pages[i].ID, err)
				}
				t.countUnits(t.runUnits, kindSidecar)
				t.retireNode(pages[i].ID)
				rw.mutated = true
				if prev == nil {
					if ok, err := t.bb.RelinkSidecar(&t.cfg, wbuf, sid2); err != nil {
						return nid, nid != id, t.verdict(nid, err)
					} else if !ok {
						return nid, nid != id, fmt.Errorf("%w: relink of chain head on an unlinked page", ErrCorrupt)
					}
				} else if !node.SetSidecarNext(prev, sid2) {
					return nid, nid != id, fmt.Errorf("%w: chain link rewrite on a non-sidecar page", ErrCorrupt)
				}
				prev = sb2
				rw.charge(rw.t.runUnits) // whole-run charge (REQ-maint-compact)
			}
		}
	}
	// Separator key extents above the bound.
	var rerr error
	nid, wbuf, writable, rerr = rw.remapExtents(nid, wbuf, writable, false, origEpoch)
	if rerr != nil {
		return nid, nid != id, rerr
	}
	// Children: recurse, repointing on change. A seek-interior frame
	// starts at its recorded child index (earlier children completed
	// last slice); everyone else starts at 0.
	for len(rw.kids) <= depth {
		rw.kids = append(rw.kids, nil)
	}
	var derr error
	rw.kids[depth], derr = t.branch.AppendChildren(&t.cfg, wbuf, rw.kids[depth][:0])
	if derr != nil {
		return nid, nid != id, t.verdict(nid, derr)
	}
	kids := rw.kids[depth]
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
		cnid, changed, cerr := rw.node(kid, depth+1, origEpoch)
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
			var serr error
			nid, wbuf, writable, serr = rw.shadowNode(nid, wbuf, writable, origEpoch)
			if serr != nil {
				if serr == errMaintSpace {
					serr = fmt.Errorf("%w: relocation repoint shadow refused for space — the ancestor reservation is broken", ErrCorrupt)
				}
				return nid, nid != id, serr
			}
			t.bset(wbuf, i, cnid)
			rw.mutated = true
		}
		if cerr != nil {
			return nid, nid != id, cerr
		}
	}
	return nid, nid != id, nil
}

// shadowNode makes the page writable, pre-flighting placement space when a
// fresh shadow is needed: a collateral shadow (an ancestor repoint or a ref
// rewrite on a below-bound page) must come from below-bound space too — fresh
// growth would allocate above the boundary. errMaintSpace stops the walk cleanly.
func (rw *reloWalk) shadowNode(nid node.UnitID, wbuf []byte, writable bool, parentEpoch uint8) (node.UnitID, []byte, bool, error) {
	if writable {
		return nid, wbuf, true, nil
	}
	t := rw.t
	if t.w.Writable(nid, t.runUnits) == nil && !rw.canAlloc(t.runUnits, rw.reserve, t.runUnits) {
		rw.stopped = true
		rw.recordPause()
		return nid, wbuf, false, errMaintSpace
	}
	wid, wb, _, err := t.writableChild(nid, parentEpoch)
	if err != nil {
		return nid, wbuf, false, err
	}
	if wid != nid {
		rw.mutated = true
	}
	return wid, wb, true, nil
}

func (rw *reloWalk) collect(page node.UnitID, content uint64) {
	if rw.refErr != nil {
		return
	}
	followers, ok := node.ExtentFollowers(content)
	if !ok {
		rw.refErr = fmt.Errorf("%w: extent %d: a run of %d bytes is not readable", ErrCorrupt, page, content)
		return
	}
	units := 1 + followers
	if rw.curOrigEpoch < 2 && rw.t.w.MaxAllocEpoch(page, units) > rw.curOrigEpoch {
		rw.refErr = rw.t.verdict(page, errCommittedRefsWritable)
		rw.refVerbatim = true
		return
	}
	rem := clampUnitSetRem(page, units)
	end := page + node.UnitID(rem)
	if rem > 0 && page+node.UnitID(rem-1) == ^node.UnitID(0) {
		end = ^node.UnitID(0)
	}
	if node.Overlaps(rw.wins, page, end) {
		if _, ok := rw.seen[page]; !ok {
			rw.seen[page] = struct{}{}
			rw.items = append(rw.items, relocItem{page, content})
		}
	}
}

func (rw *reloWalk) onKeyExt(ke node.KeyExtentRef) {
	if rw.refErr != nil {
		return
	}
	if tail, ok := rw.t.keyExtContent(ke); ok {
		rw.collect(ke.Page, tail)
	} else {
		if rw.curOrigEpoch < 2 && rw.t.w.MaxAllocEpoch(ke.Page, 1) > rw.curOrigEpoch {
			rw.refErr = rw.t.verdict(ke.Page, errCommittedRefsWritable)
			rw.refVerbatim = true
			return
		}
		rw.refErr = fmt.Errorf("%w: key extent %d: length %d at or below the inline threshold", ErrCorrupt, ke.Page, ke.Len)
	}
}

func (rw *reloWalk) onValExt(ve node.ExtentRef) {
	rw.collect(ve.Page, ve.Len)
}

func (rw *reloWalk) lookupRemap(id node.UnitID) (node.UnitID, bool) {
	nid, ok := rw.remap[id]
	return nid, ok
}

// bset repoints child ordinal i (0 = the below-first pointer):
// SetChild indexes separators, with -1 naming the ptr0 slot.
func (t *Tree) bset(buf []byte, i int, id node.UnitID) {
	t.branch.SetChild(&t.cfg, buf, i-1, id)
}

// remapExtents relocates a node page's above-bound extent runs (leaf
// entry key/value extents, or separator key extents) and rewrites the
// refs in place. The content read happens before the old run retires.
func (rw *reloWalk) remapExtents(nid node.UnitID, wbuf []byte, writable, isLeaf bool, origEpoch uint8) (node.UnitID, []byte, bool, error) {
	t := rw.t
	// Collect the refs first: the remap pass must not allocate while
	// walking page bytes (writeExtent may recycle buffers). The
	// collection reuses walk-scoped scratch (items/seen), cleared per
	// node — fresh maps per node dominated allocation. SOUND ONLY
	// because this function completes before rw.node recurses.
	if rw.seen == nil {
		rw.seen = map[node.UnitID]struct{}{}
	} else {
		clear(rw.seen)
	}
	rw.items = rw.items[:0]
	rw.curOrigEpoch = origEpoch
	rw.refErr = nil
	rw.refVerbatim = false
	keySink := t.reloKeySink
	if keySink == nil {
		keySink = rw.onKeyExt
	}
	var err error
	if isLeaf {
		valSink := t.reloValSink
		if valSink == nil {
			valSink = rw.onValExt
		}
		err = t.leaf.ExtentRefs(&t.cfg, wbuf, keySink, valSink)
	} else {
		err = t.branch.SepExtentRefs(&t.cfg, wbuf, keySink)
	}
	if err == nil && rw.refErr != nil {
		if rw.refVerbatim {
			return nid, wbuf, writable, rw.refErr
		}
		err = rw.refErr
	}
	if err != nil {
		return nid, wbuf, writable, t.verdict(nid, err)
	}
	if len(rw.items) == 0 {
		return nid, wbuf, writable, nil
	}
	// Shadow BEFORE copying: a copied run whose ref rewrite then
	// failed for space would leave the new run orphaned and the old
	// one retired-but-referenced. A failed shadow skips the page
	// cleanly instead.
	origID := nid
	nid, wbuf, writable, err = rw.shadowNode(nid, wbuf, writable, origEpoch)
	if err != nil {
		return nid, wbuf, writable, err
	}
	if err := rw.copyItemRuns(); err != nil || len(rw.remap) == 0 {
		return nid, wbuf, writable, err
	}
	lookup := t.reloLookup
	if lookup == nil {
		lookup = rw.lookupRemap
	}
	if isLeaf {
		_, err = t.leaf.RemapExtents(&t.cfg, wbuf, lookup)
	} else {
		_, err = t.branch.RemapSepExtents(&t.cfg, wbuf, lookup)
	}
	if err != nil {
		return nid, wbuf, writable, t.verdict(origID, err)
	}
	return nid, wbuf, writable, nil
}

// copyItemRuns copies each collected extent run below the bound into
// rw.remap, retiring the original. Budget or space exhaustion stops the
// pass cleanly (the remaining refs stay put for a later step).
func (rw *reloWalk) copyItemRuns() error {
	t := rw.t
	if rw.remap == nil {
		rw.remap = map[node.UnitID]node.UnitID{}
	} else {
		clear(rw.remap)
	}
	for _, it := range rw.items {
		if rw.stopped {
			break
		}
		n := node.ExtentRunUnits(it.content)
		if !rw.spend(n) {
			break
		}
		data, err := t.judgedExtent(it.page, it.content)
		if err != nil {
			return err
		}
		nh := t.writeExtent(data)
		t.retireExtent(node.ExtentRef{Page: it.page, Len: it.content})
		if err := t.checkTC(); err != nil {
			return err
		}
		rw.remap[it.page] = nh
		rw.mutated = true
	}
	return nil
}
