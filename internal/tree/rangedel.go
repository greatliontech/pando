package tree

import (
	"bytes"
	"fmt"
	"slices"
	"sort"

	"github.com/greatliontech/pando/internal/node"
)

// DeleteRange removes every stored key k with lo <= k < hi, retiring
// everything the removal unreferences: subtrees strictly inside the
// range are retired wholesale by the drop walk, and only the two
// boundary paths are decoded and rebuilt — work proportional to the
// retired pages plus the boundary entries, never a per-key descent. A
// nil lo means from the tree's start, a nil hi means through its end
// (both nil empties the tree); an empty range is a no-op. On a
// buffered tree, messages addressed into the range are discarded with
// it. A failure mid-walk poisons the tree: the retire set is
// half-recorded and only the batch rollback makes it whole.
func (t *Tree) DeleteRange(lo, hi []byte) error {
	if err := t.writable(); err != nil {
		return err
	}
	if err := t.gate(); err != nil {
		return err
	}
	if lo != nil && hi != nil && bytes.Compare(lo, hi) >= 0 {
		return nil
	}
	if t.root == 0 {
		return nil
	}
	// Every cached position and the append cache stand on state this
	// walk may retire or rebuild.
	t.gen++
	t.clearHint()
	t.wcValid = false
	t.beginRetireWalk()
	defer t.endRetireWalk()
	var rd rangeWalk
	newRoot, _, err := t.rangeDelete(&rd, t.root, lo, hi, 0)
	if err != nil {
		return t.poison(err)
	}
	if err := t.checkTC(); err != nil {
		return t.poison(err)
	}
	// Either boundary can be rebuilt before the other subtrees
	// retire. Check all retained pointers against the completed walk,
	// before collapse intentionally retires unary survivors.
	for _, child := range rd.survivors {
		if t.dropSet.any(child, t.runUnits) {
			return t.poison(fmt.Errorf("%w: surviving child %d already retired", ErrCorrupt, child))
		}
	}
	t.root = newRoot
	t.dirty = true
	// A zero-separator ROOT chain collapses: shrinking at the root
	// lowers every leaf together, so uniform depth holds; non-root
	// zero-separator branches stay as legal pass-throughs for the same
	// reason.
	for collapse := 0; t.root != 0; collapse++ {
		if collapse > maxDepth {
			return t.poison(fmt.Errorf("%w: unary root collapse exceeded depth %d", ErrCorrupt, maxDepth))
		}
		// The chain's next page is the promoted child, untyped by the
		// walk when its subtree lay outside the range: classified
		// before any layout reads it — a page that is neither node
		// kind is corrupt, never a branch to retire and unwrap — and
		// judged, since the collapse retires it and adopts the page
		// its pointer names as the root.
		if t.dropSet.any(t.root, t.runUnits) {
			return t.poison(fmt.Errorf("%w: promoted page %d already retired", ErrCorrupt, t.root))
		}
		b, isLeaf, err := t.judgedPage(t.root, 0)
		if err != nil {
			return t.poison(err)
		}
		if isLeaf {
			break
		}
		if t.bb != nil {
			if err := t.checkChainOwner(t.root, b); err != nil {
				return t.poison(err)
			}
		}
		if node.Count(b) != 0 {
			break
		}
		linked, msgs, err := t.bufferState(b)
		if err != nil {
			return t.poison(t.verdict(t.root, err))
		}
		if linked || msgs > 0 {
			// Buffer state this collapse would have to consume — a
			// linked sidecar, or messages a promoted pass-through
			// carries from ordinary drains; retiring the page would
			// discard them. A zero-separator root is legal — stop here.
			break
		}
		next := t.branch.Ptr0(&t.cfg, b)
		if next == 0 {
			return t.poison(fmt.Errorf("%w: page %d: branch carries null ptr0", ErrCorrupt, t.root))
		}
		t.retireNode(t.root)
		t.root = next
	}
	if err := t.replayCollected(&rd); err != nil {
		return t.poison(err)
	}
	if err := t.checkTC(); err != nil {
		return t.poison(err)
	}
	return nil
}

// replayCollected re-applies the surviving buffered messages — writes
// addressed outside the range whose buffers were purged by the
// boundary rebuilds — through the ordinary write path. A deeper
// message for a key is always the older one (position-is-age), so
// groups replay deepest-first — by their recorded depth, not
// collection order — and newer shallow messages keep winning; within a
// group the buffer's own order is age order. The tree is fully valid
// here; replays may buffer, drain, or split like any write.
func (t *Tree) replayCollected(rd *rangeWalk) error {
	sort.SliceStable(rd.msgs, func(i, j int) bool { return rd.msgs[i].depth > rd.msgs[j].depth })
	for i := range rd.msgs {
		for _, m := range rd.msgs[i].msgs {
			var err error
			if m.Op == opPut {
				err = t.put(m.Key, m.Val)
			} else {
				_, err = t.del(m.Key)
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// rangeWalk carries the retained pointers of both rebuilt boundaries
// and the purged buffers' surviving messages, grouped by source depth.
type rangeWalk struct {
	survivors []node.UnitID
	msgs      []msgGroup
}

type msgGroup struct {
	depth int
	msgs  []node.Msg
}

// cmpStored compares a stored key (resident bytes plus optional
// extent) against a full-form bound.
func (t *Tree) cmpStored(k []byte, ke *node.KeyExtentRef, bound []byte) (int, error) {
	n := min(len(k), len(bound))
	if c := bytes.Compare(k[:n], bound[:n]); c != 0 {
		return c, nil
	}
	if ke == nil || len(bound) < len(k) {
		// Inline key: length decides. Overflow key with the bound a
		// strict prefix of the resident bytes: stored is longer.
		return len(k) - len(bound), nil
	}
	// Overflow key whose resident bytes tie through the bound — the
	// bound may be exactly the resident cut, where the nonempty extent
	// tail makes the stored key strictly greater; the tail read
	// resolves both that case and longer bounds uniformly.
	tail, err := t.keyTail(*ke)
	if err != nil {
		return 0, err
	}
	return bytes.Compare(tail, bound[len(k):]), nil
}

// storedInRange reports lo <= k < hi for a stored key, nil bounds
// meaning unbounded.
func (t *Tree) storedInRange(k []byte, ke *node.KeyExtentRef, lo, hi []byte) (bool, error) {
	if lo != nil {
		c, err := t.cmpStored(k, ke, lo)
		if err != nil || c < 0 {
			return false, err
		}
	}
	if hi != nil {
		c, err := t.cmpStored(k, ke, hi)
		if err != nil || c >= 0 {
			return false, err
		}
	}
	return true, nil
}

// rangeDelete removes [lo, hi) under id, returning the surviving
// subtree's id (its writable, possibly shadowed form) and whether the
// subtree emptied — an emptied subtree is fully retired before
// returning. Only boundary nodes recurse; interior children retire
// through the drop walk.
func (t *Tree) rangeDelete(rd *rangeWalk, id node.UnitID, lo, hi []byte, depth int) (node.UnitID, bool, error) {
	if depth > maxDepth {
		return 0, false, fmt.Errorf("%w: range walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	// Fully covered subtree: the caller only recurses on boundaries, so
	// cover is decided there; the root call with two nil bounds is the
	// one whole-tree case.
	if lo == nil && hi == nil {
		if err := t.dropSubtree(id, depth); err != nil {
			return 0, false, err
		}
		if err := t.checkTC(); err != nil {
			return 0, false, err // a retirement under the drop parked a verdict
		}
		return 0, true, nil
	}
	nid, b, isLeaf, err := t.writableNode(id)
	if err != nil {
		return 0, false, err
	}
	if isLeaf {
		return t.rangeDeleteLeaf(nid, b, lo, hi)
	}
	return t.rangeDeleteBranch(rd, nid, b, lo, hi, depth)
}

type rangeSpan struct {
	kOff, kLen int
	vOff, vLen int
	keIdx      int
	veIdx      int
}

type rangeLeafScratch struct {
	lo, hi        []byte
	origGroups    []uint8
	keptGroups    []uint8
	groupsOK      bool
	gIdx, gRem    int
	lastKeptGroup int
	removedAny    bool
	walkErr       error

	arena []byte
	spans []rangeSpan
	refs  []node.KeyExtentRef
	vrefs []node.ExtentRef
	kept  []node.Entry
}

type rangeChild struct {
	id         node.UnitID
	kOff, kLen int
	hasLow     bool
	hasKE      bool
	ke         node.KeyExtentRef
	drop       bool
	recurse    bool
}

type rangeBranchLevel struct {
	arena []byte
	fates []rangeChild
	surv  []rangeChild
	seps  []node.Sep
}

func (t *Tree) rbLevel(depth int) *rangeBranchLevel {
	for len(t.rbLevels) <= depth {
		t.rbLevels = append(t.rbLevels, &rangeBranchLevel{})
	}
	return t.rbLevels[depth]
}

func (t *Tree) onRangeLeafEntry(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
	rl := &t.rl
	if rl.walkErr != nil {
		return
	}
	curG := 0
	if rl.groupsOK {
		for rl.gRem == 0 && rl.gIdx+1 < len(rl.origGroups) {
			rl.gIdx++
			rl.gRem = int(rl.origGroups[rl.gIdx])
		}
		curG = rl.gIdx
		rl.gRem--
	}
	in, err := t.storedInRange(k, ke, rl.lo, rl.hi)
	if err != nil {
		rl.walkErr = err
		return
	}
	if in {
		rl.removedAny = true
		if ke != nil {
			t.retireKeyExtent(*ke)
		}
		if ve != nil {
			t.retireExtent(*ve)
		}
		return
	}
	ko := len(rl.arena)
	rl.arena = append(rl.arena, k...)
	sp := rangeSpan{
		kOff:  ko,
		kLen:  len(k),
		keIdx: -1,
		veIdx: -1,
	}
	if ve == nil {
		vo := len(rl.arena)
		rl.arena = append(rl.arena, v...)
		sp.vOff = vo
		sp.vLen = len(v)
	} else {
		sp.veIdx = len(rl.vrefs)
		rl.vrefs = append(rl.vrefs, *ve)
	}
	if ke != nil {
		sp.keIdx = len(rl.refs)
		rl.refs = append(rl.refs, *ke)
	}
	rl.spans = append(rl.spans, sp)
	if rl.groupsOK {
		if curG != rl.lastKeptGroup {
			rl.keptGroups = append(rl.keptGroups, 1)
			rl.lastKeptGroup = curG
		} else {
			rl.keptGroups[len(rl.keptGroups)-1]++
		}
	}
}

// rangeDeleteLeaf splices [lo, hi) out of one leaf.
func (t *Tree) rangeDeleteLeaf(id node.UnitID, b []byte, lo, hi []byte) (node.UnitID, bool, error) {
	// Survivors copy into reusable arena spans before the rebuild
	// overwrites the page; entry slices materialize after DecodeAll so
	// arena or ref growth during the walk never strands backing arrays.
	rl := &t.rl
	origGroups, groupsOK := node.LeafGroupCounts(&t.cfg, b, t.groupScratch[:0])
	if groupsOK {
		t.groupScratch = origGroups
	}
	rl.lo, rl.hi = lo, hi
	rl.origGroups = origGroups
	rl.keptGroups = t.clipScratch[:0]
	rl.groupsOK = groupsOK
	rl.gIdx, rl.gRem, rl.lastKeptGroup = 0, 0, -1
	if groupsOK && len(origGroups) > 0 {
		rl.gRem = int(origGroups[0])
	}
	rl.removedAny = false
	rl.walkErr = nil
	rl.arena = rl.arena[:0]
	rl.spans = rl.spans[:0]
	rl.refs = rl.refs[:0]
	rl.vrefs = rl.vrefs[:0]

	t.kb = t.kb[:0]
	derr := t.leaf.DecodeAll(&t.cfg, b, &t.kb, t.rangeLeafSink)
	keptGroups := rl.keptGroups
	t.clipScratch = keptGroups
	walkErr := rl.walkErr
	removedAny := rl.removedAny
	rl.lo, rl.hi = nil, nil
	rl.origGroups = nil
	rl.keptGroups = nil
	rl.walkErr = nil

	if derr != nil && walkErr == nil {
		walkErr = t.verdict(id, derr)
	}
	if walkErr == nil {
		walkErr = t.checkTC() // a retirement parked a verdict
	}
	if walkErr != nil {
		return 0, false, walkErr
	}
	if !removedAny {
		return id, false, nil
	}
	nKept := len(rl.spans)
	if nKept == 0 {
		t.retireNode(id)
		return 0, true, nil
	}
	if !groupsOK {
		return 0, false, fmt.Errorf("%w: page %d: %w", ErrCorrupt, id, node.ErrStructure)
	}
	kept := slices.Grow(rl.kept[:0], nKept)[:nKept]
	arena := rl.arena
	for i, sp := range rl.spans {
		var e node.Entry
		e.Key = arena[sp.kOff : sp.kOff+sp.kLen]
		if sp.veIdx >= 0 {
			e.ValExt = &rl.vrefs[sp.veIdx]
		} else {
			e.Val = arena[sp.vOff : sp.vOff+sp.vLen]
		}
		if sp.keIdx >= 0 {
			e.KeyExt = &rl.refs[sp.keIdx]
		}
		kept[i] = e
	}
	rl.kept = kept
	if err := t.buildLeafDense(b, kept, keptGroups); err != nil {
		return 0, false, err
	}
	return id, false, nil
}

func (t *Tree) onRangeBranchSep(s node.Sep) {
	lv := t.rbCur
	ko := len(lv.arena)
	lv.arena = append(lv.arena, s.Key...)
	c := rangeChild{
		id:     s.Ptr,
		kOff:   ko,
		kLen:   len(s.Key),
		hasLow: true,
	}
	if s.KeyExt != nil {
		c.hasKE = true
		c.ke = *s.KeyExt
	}
	lv.fates = append(lv.fates, c)
}

func (t *Tree) cmpRangeChild(lv *rangeBranchLevel, i int, bound []byte) (int, error) {
	c := &lv.fates[i]
	low := lv.arena[c.kOff : c.kOff+c.kLen]
	var ke *node.KeyExtentRef
	if c.hasKE {
		ke = &c.ke
	}
	return t.cmpStored(low, ke, bound)
}

// rangeDeleteBranch handles one boundary branch: children strictly
// inside the range drop wholesale, at most two children recurse, the
// page rebuilds from the survivors, and a unary or empty page
// collapses.
func (t *Tree) rangeDeleteBranch(rd *rangeWalk, id node.UnitID, b []byte, lo, hi []byte, depth int) (node.UnitID, bool, error) {
	// Buffered messages addressed into the range die with it; the rest
	// are collected for replay after the walk — a surviving message's
	// whole target subtree may empty, so re-homing them here is not
	// generally possible.
	if t.bb != nil {
		all, err := t.collectAllMsgs(id, b)
		if err != nil {
			return 0, false, err
		}
		sid, has, err := t.bb.Sidecar(&t.cfg, b)
		if err != nil {
			return 0, false, err
		}
		if has {
			// The page rebuilds without buffer state; the chain's
			// surviving messages ride the replay, and EVERY chain
			// page retires — a head-only retire leaks the tail
			// (REQ-reclaim-range-delete's full unreference).
			if err := t.retireChain(sid); err != nil {
				return 0, false, err
			}
		}
		var keep []node.Msg
		for _, m := range all {
			in, err := t.storedInRange(m.Key, nil, lo, hi)
			if err != nil {
				return 0, false, err
			}
			if !in {
				keep = append(keep, m)
			}
		}
		if len(keep) > 0 {
			rd.msgs = append(rd.msgs, msgGroup{depth: depth, msgs: keep})
		}
	}
	// Decode children with resident-form lows into per-depth reusable
	// scratch; comparisons against the bounds go through cmpStored,
	// which reads a separator's extent tail only on a resident tie —
	// never eagerly per separator.
	lv := t.rbLevel(depth)
	lv.arena = lv.arena[:0]
	lv.fates = append(lv.fates[:0], rangeChild{id: t.branch.Ptr0(&t.cfg, b)})
	t.rbCur = lv
	t.kb = t.kb[:0]
	derr := t.branch.DecodeAll(&t.cfg, b, &t.kb, t.rangeBranchSink)
	t.rbCur = nil
	if derr != nil {
		return 0, false, t.verdict(id, derr)
	}
	// Child i covers [low_i, low_{i+1}) — child 0's low is -inf, the
	// last child's high is +inf. Covered children drop wholesale;
	// children merely overlapping the range recurse (at most two can).
	nKids := len(lv.fates)
	for i := 0; i < nKids; i++ {
		hasLow := lv.fates[i].hasLow
		hasHigh := i+1 < nKids
		// lo <= low: -inf lo covers everything; -inf low only by -inf lo.
		geLo := lo == nil
		if !geLo && hasLow {
			c, err := t.cmpRangeChild(lv, i, lo)
			if err != nil {
				return 0, false, err
			}
			geLo = c >= 0
		}
		// high <= hi: +inf hi covers everything; +inf high only by it.
		leHi := hi == nil
		if !leHi && hasHigh {
			c, err := t.cmpRangeChild(lv, i+1, hi)
			if err != nil {
				return 0, false, err
			}
			leHi = c <= 0
		}
		// Overlap: low < hi and high > lo.
		lowBelowHi := hi == nil || !hasLow
		if !lowBelowHi {
			c, err := t.cmpRangeChild(lv, i, hi)
			if err != nil {
				return 0, false, err
			}
			lowBelowHi = c < 0
		}
		highAboveLo := lo == nil || !hasHigh
		if !highAboveLo {
			c, err := t.cmpRangeChild(lv, i+1, lo)
			if err != nil {
				return 0, false, err
			}
			highAboveLo = c > 0
		}
		if !(lowBelowHi && highAboveLo) {
			continue
		}
		if geLo && leHi {
			lv.fates[i].drop = true
		} else {
			lv.fates[i].recurse = true
		}
	}
	// Execute: drops wholesale, recursions on the (at most two)
	// boundary children.
	surv := lv.surv[:0]
	for i := range lv.fates {
		f := &lv.fates[i]
		if f.drop {
			if err := t.dropSubtree(f.id, depth+1); err != nil {
				return 0, false, err
			}
			if err := t.checkTC(); err != nil {
				return 0, false, err // a retirement under the drop parked a verdict
			}
			if f.hasKE {
				t.retireKeyExtent(f.ke)
				if err := t.checkTC(); err != nil {
					return 0, false, err
				}
			}
			continue
		}
		if f.recurse {
			nid, emptied, err := t.rangeDelete(rd, f.id, lo, hi, depth+1)
			if err != nil {
				return 0, false, err
			}
			if emptied {
				if f.hasKE {
					t.retireKeyExtent(f.ke)
					if err := t.checkTC(); err != nil {
						return 0, false, err
					}
				}
				continue
			}
			f.id = nid
		}
		surv = append(surv, *f)
	}
	lv.surv = surv
	if len(surv) == 0 {
		t.retireNode(id)
		return 0, true, nil
	}
	rd.survivors = slices.Grow(rd.survivors, len(surv))
	for _, child := range surv {
		rd.survivors = append(rd.survivors, child.id)
	}
	// Rebuild: first survivor becomes ptr0 (its low, if any, is no
	// longer stored — retire its extent); the rest keep their lows. A
	// single survivor leaves a legal zero-separator pass-through —
	// collapsing it here would sink this slot's leaves a level below
	// their cousins (only the root may collapse, uniformly).
	if surv[0].hasKE {
		t.retireKeyExtent(surv[0].ke)
		if err := t.checkTC(); err != nil {
			return 0, false, err
		}
		surv[0].hasKE = false
	}
	nSeps := len(surv) - 1
	seps := slices.Grow(lv.seps[:0], nSeps)[:nSeps]
	arena := lv.arena
	for i := 1; i < len(surv); i++ {
		f := &surv[i]
		s := node.Sep{
			Key: arena[f.kOff : f.kOff+f.kLen],
			Ptr: f.id,
		}
		if f.hasKE {
			s.KeyExt = &f.ke
		}
		seps[i-1] = s
	}
	lv.seps = seps
	fit, err := t.rebuildBranch(id, b, seps, surv[0].id, false)
	if err != nil {
		return 0, false, err
	}
	if !fit {
		return 0, false, fmt.Errorf("%w: branch subset failed to rebuild", ErrCorrupt)
	}
	return id, false, nil
}
