package tree

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"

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
	if hi != nil && bytes.Compare(lo, hi) >= 0 {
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
	newRoot, _, err := t.rangeDelete(&rd, t.root, lo, hi, 0, t.rootMaxEpoch)
	if err != nil {
		return t.poison(err)
	}
	if err := t.checkTC(); err != nil {
		return t.poison(err)
	}
	// Either boundary can be rebuilt before the other subtrees
	// retire. Check every retained node frame and extent run interval
	// against the completed walk before collapse intentionally retires
	// unary root wrappers.
	for _, s := range t.rangeSurvivors {
		if t.dropSet.any(s.first, s.units) {
			return t.poison(fmt.Errorf("%w: surviving run %d+%d already retired", ErrCorrupt, s.first, s.units))
		}
	}
	t.root = newRoot
	t.dirty = true
	t.rootMaxEpoch = 2
	// A zero-separator ROOT chain collapses: shrinking at the root
	// lowers every leaf together, so uniform depth holds; non-root
	// zero-separator branches stay as legal pass-throughs for the same
	// reason.
	unwrapped, rootBuf, rootIsLeaf, err := t.collapseUnaryRoot()
	if err != nil {
		return t.poison(err)
	}
	if unwrapped && t.root != 0 {
		if err := t.checkPromotedRootSurvivors(rootBuf, rootIsLeaf); err != nil {
			return t.poison(err)
		}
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
func (t *Tree) replayCollected(_ *rangeWalk) error {
	groups := t.rm.groups
	if len(groups) == 0 {
		return nil
	}
	if len(groups) > 1 {
		slices.SortStableFunc(groups, func(a, b rangeMsgGroup) int {
			return cmp.Compare(b.depth, a.depth)
		})
	}
	spans := t.rm.spans
	recs := t.rm.recs
	arena := t.rm.arena
	for _, g := range groups {
		for s := g.spanEnd - 1; s >= g.spanStart; s-- {
			sp := spans[s]
			for r := sp.start; r < sp.end; r++ {
				rec := recs[r]
				var k []byte
				if rec.kLen > 0 {
					k = arena[rec.kOff : rec.kOff+rec.kLen : rec.kOff+rec.kLen]
				} else {
					k = emptyKey()
				}
				var err error
				switch rec.op {
				case opPut:
					var v []byte
					if rec.vLen > 0 {
						v = arena[rec.vOff : rec.vOff+rec.vLen : rec.vOff+rec.vLen]
					} else {
						v = emptyKey()
					}
					err = t.put(k, v)
				case opDel:
					if rec.vLen != 0 {
						return invalidMsgErr(node.Msg{Op: opDel, Val: make([]byte, rec.vLen)})
					}
					if t.bb != nil {
						err = t.enqueueRoot(node.Msg{Op: opDel, Key: k})
					} else {
						_, err = t.del(k)
					}
				default:
					return invalidMsgErr(node.Msg{Op: rec.op})
				}
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

type survivorRun struct {
	first node.UnitID
	units int
}

func (t *Tree) recordSurvivorNode(id node.UnitID) error {
	if id == 0 {
		return fmt.Errorf("%w: surviving child carries null unit id", ErrCorrupt)
	}
	t.rangeSurvivors = append(t.rangeSurvivors, survivorRun{first: id, units: t.runUnits})
	return nil
}

func (t *Tree) recordSurvivorKeyExt(ke node.KeyExtentRef) error {
	tail, ok := t.keyExtContent(ke)
	if !ok {
		return fmt.Errorf("%w: surviving key extent %d: length %d at or below the inline threshold", ErrCorrupt, ke.Page, ke.Len)
	}
	followers, ok := node.ExtentFollowers(tail)
	if !ok {
		return fmt.Errorf("%w: surviving key extent %d: length %d exceeds extent bound", ErrCorrupt, ke.Page, ke.Len)
	}
	t.rangeSurvivors = append(t.rangeSurvivors, survivorRun{first: ke.Page, units: 1 + followers})
	return nil
}

func (t *Tree) recordSurvivorValExt(ve node.ExtentRef) error {
	followers, ok := node.ExtentFollowers(ve.Len)
	if !ok {
		return fmt.Errorf("%w: surviving extent %d: length %d exceeds extent bound", ErrCorrupt, ve.Page, ve.Len)
	}
	t.rangeSurvivors = append(t.rangeSurvivors, survivorRun{first: ve.Page, units: 1 + followers})
	return nil
}

func (t *Tree) checkSurvivorNode(id node.UnitID) error {
	if id == 0 {
		return fmt.Errorf("%w: surviving child carries null unit id", ErrCorrupt)
	}
	if t.dropSet.any(id, t.runUnits) {
		return fmt.Errorf("%w: surviving page %d already retired", ErrCorrupt, id)
	}
	return nil
}

func (t *Tree) checkSurvivorKeyExt(ke node.KeyExtentRef) error {
	tail, ok := t.keyExtContent(ke)
	if !ok {
		return fmt.Errorf("%w: surviving key extent %d: length %d at or below the inline threshold", ErrCorrupt, ke.Page, ke.Len)
	}
	followers, ok := node.ExtentFollowers(tail)
	if !ok {
		return fmt.Errorf("%w: surviving key extent %d: length %d exceeds extent bound", ErrCorrupt, ke.Page, ke.Len)
	}
	if t.dropSet.any(ke.Page, 1+followers) {
		return fmt.Errorf("%w: surviving key extent %d already retired", ErrCorrupt, ke.Page)
	}
	return nil
}

func (t *Tree) checkSurvivorValExt(ve node.ExtentRef) error {
	followers, ok := node.ExtentFollowers(ve.Len)
	if !ok {
		return fmt.Errorf("%w: surviving extent %d: length %d exceeds extent bound", ErrCorrupt, ve.Page, ve.Len)
	}
	if t.dropSet.any(ve.Page, 1+followers) {
		return fmt.Errorf("%w: surviving extent %d already retired", ErrCorrupt, ve.Page)
	}
	return nil
}

func (t *Tree) onSurvivorKeyExt(ke node.KeyExtentRef) {
	if t.survivorErr != nil {
		return
	}
	if err := t.checkSurvivorKeyExt(ke); err != nil {
		t.survivorErr = err
	}
}

func (t *Tree) onSurvivorValExt(ve node.ExtentRef) {
	if t.survivorErr != nil {
		return
	}
	if err := t.checkSurvivorValExt(ve); err != nil {
		t.survivorErr = err
	}
}

func (t *Tree) onSurvivorChild(kid node.UnitID) {
	if t.survivorErr != nil {
		return
	}
	if err := t.checkSurvivorNode(kid); err != nil {
		t.survivorErr = err
	}
}

func (t *Tree) checkPromotedRootSurvivors(rootBuf []byte, isLeaf bool) error {
	if err := t.checkSurvivorNode(t.root); err != nil {
		return err
	}
	t.survivorErr = nil
	keySink := t.survKeySink
	if keySink == nil {
		keySink = t.onSurvivorKeyExt
	}
	if isLeaf {
		valSink := t.survValSink
		if valSink == nil {
			valSink = t.onSurvivorValExt
		}
		if err := t.leaf.ExtentRefs(&t.cfg, rootBuf, keySink, valSink); err != nil {
			t.survivorErr = nil
			return t.verdict(t.root, err)
		}
	} else {
		kidSink := t.survKidSink
		if kidSink == nil {
			kidSink = t.onSurvivorChild
		}
		if err := t.branch.Children(&t.cfg, rootBuf, kidSink); err != nil {
			t.survivorErr = nil
			return t.verdict(t.root, err)
		}
		if t.survivorErr == nil {
			if err := t.branch.SepExtentRefs(&t.cfg, rootBuf, keySink); err != nil {
				t.survivorErr = nil
				return t.verdict(t.root, err)
			}
		}
	}
	err := t.survivorErr
	t.survivorErr = nil
	return err
}

// rangeWalk is the zero-size DeleteRange traversal token; surviving
// buffered messages accumulate in t.rm (rangeMsgScratch) so repeated
// DeleteRange calls allocate zero heap slices.
type rangeWalk struct{}

type rangeMsgRec struct {
	kOff, kLen int
	vOff, vLen int
	op         byte
}

type rangeMsgSpan struct {
	start, end int
}

type rangeMsgGroup struct {
	depth     int
	spanStart int
	spanEnd   int
}

type rangeMsgScratch struct {
	groups []rangeMsgGroup
	spans  []rangeMsgSpan
	recs   []rangeMsgRec
	arena  []byte
}

func (rm *rangeMsgScratch) reset() {
	rm.groups = rm.groups[:0]
	rm.spans = rm.spans[:0]
	rm.recs = rm.recs[:0]
	rm.arena = rm.arena[:0]
}

func (rm *rangeMsgScratch) scrubPlaintext() {
	clear(rm.arena[:cap(rm.arena)])
	rm.arena = rm.arena[:0]
}

func (rm *rangeMsgScratch) appendMsg(m node.Msg) {
	ko := len(rm.arena)
	rm.arena = append(rm.arena, m.Key...)
	vo := len(rm.arena)
	if m.Op == opPut {
		rm.arena = append(rm.arena, m.Val...)
	}
	rm.recs = append(rm.recs, rangeMsgRec{
		kOff: ko,
		kLen: len(m.Key),
		vOff: vo,
		vLen: len(m.Val),
		op:   m.Op,
	})
}

func msgInRange(key, lo, hi []byte) bool {
	return (lo == nil || bytes.Compare(key, lo) >= 0) && (hi == nil || bytes.Compare(key, hi) < 0)
}

func (t *Tree) collectRangeBranchMsgs(id node.UnitID, b []byte, lo, hi []byte, depth int, origEpoch uint8) error {
	inView, err := t.inPageRun(id, b)
	if err != nil {
		return err
	}
	sid, has, err := t.bb.Sidecar(&t.cfg, b)
	if err != nil {
		return t.verdict(id, err)
	}
	spanStart := len(t.rm.spans)
	recStart := len(t.rm.recs)
	for i := 0; i < inView.n; i++ {
		m, err := inView.At(i)
		if err != nil {
			return err
		}
		if !msgInRange(m.Key, lo, hi) {
			t.rm.appendMsg(m)
		}
	}
	if len(t.rm.recs) > recStart {
		t.rm.spans = append(t.rm.spans, rangeMsgSpan{start: recStart, end: len(t.rm.recs)})
	}
	if has {
		if sid == 0 {
			return t.verdict(id, errSidecarUnitZero())
		}
		// The page rebuilds without buffer state; filter surviving
		// out-of-range messages and retire every chain frame in one
		// judged adoption pass (REQ-reclaim-range-delete).
		pages, err := t.adoptChainWalk(id, sid, nil, origEpoch, false, func(csid node.UnitID, sb []byte) error {
			n, err := node.SidecarCount(&t.cfg, sb)
			if err != nil {
				return t.verdict(csid, err)
			}
			sv := runView{t: t, id: csid, page: sb, side: true, n: n}
			sStart := len(t.rm.recs)
			for i := 0; i < n; i++ {
				m, err := sv.At(i)
				if err != nil {
					return err
				}
				if !msgInRange(m.Key, lo, hi) {
					t.rm.appendMsg(m)
				}
			}
			if len(t.rm.recs) > sStart {
				t.rm.spans = append(t.rm.spans, rangeMsgSpan{start: sStart, end: len(t.rm.recs)})
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, p := range pages {
			t.retireNode(p)
		}
	}
	if len(t.rm.spans) > spanStart {
		t.rm.groups = append(t.rm.groups, rangeMsgGroup{
			depth:     depth,
			spanStart: spanStart,
			spanEnd:   len(t.rm.spans),
		})
	}
	return nil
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
func (t *Tree) rangeDelete(rd *rangeWalk, id node.UnitID, lo, hi []byte, depth int, parentEpoch uint8) (node.UnitID, bool, error) {
	if depth > maxDepth {
		return 0, false, fmt.Errorf("%w: range walk exceeded depth %d", ErrCorrupt, maxDepth)
	}
	// Fully covered subtree: the caller only recurses on boundaries, so
	// cover is decided there; the root call with two nil bounds is the
	// one whole-tree case.
	if lo == nil && hi == nil {
		if err := t.dropSubtree(id, depth, parentEpoch); err != nil {
			return 0, false, err
		}
		if err := t.checkTC(); err != nil {
			return 0, false, err // a retirement under the drop parked a verdict
		}
		return 0, true, nil
	}
	if depth == 0 {
		lo, hi = t.stagePair(lo, hi)
	}
	origEpoch := t.w.MaxAllocEpoch(id, t.runUnits)
	nid, b, isLeaf, err := t.writableChild(id, parentEpoch)
	if err != nil {
		return 0, false, err
	}
	if nid == id {
		origEpoch = 2
	}
	if isLeaf {
		return t.rangeDeleteLeaf(nid, b, lo, hi)
	}
	return t.rangeDeleteBranch(rd, nid, b, lo, hi, depth, origEpoch)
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

func (rl *rangeLeafScratch) reset() {
	clear(rl.kept[:cap(rl.kept)])
	rl.kept = rl.kept[:0]
	rl.spans = rl.spans[:0]
	rl.arena = rl.arena[:0]
	rl.refs = rl.refs[:0]
	rl.vrefs = rl.vrefs[:0]
	rl.lo, rl.hi = nil, nil
	rl.walkErr = nil
}

func (rl *rangeLeafScratch) scrubPlaintext() {
	clear(rl.arena[:cap(rl.arena)])
	rl.arena = rl.arena[:0]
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

func (lv *rangeBranchLevel) reset() {
	clear(lv.seps[:cap(lv.seps)])
	lv.seps = lv.seps[:0]
	lv.fates = lv.fates[:0]
	lv.surv = lv.surv[:0]
	lv.arena = lv.arena[:0]
}

func (lv *rangeBranchLevel) scrubPlaintext() {
	clear(lv.arena[:cap(lv.arena)])
	lv.arena = lv.arena[:0]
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
		if err := t.recordLeafSurvivors(id, rl.refs, rl.vrefs); err != nil {
			return 0, false, err
		}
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
	if err := t.recordLeafSurvivors(id, rl.refs, rl.vrefs); err != nil {
		return 0, false, err
	}
	return id, false, nil
}

func (t *Tree) recordLeafSurvivors(id node.UnitID, refs []node.KeyExtentRef, vrefs []node.ExtentRef) error {
	if err := t.recordSurvivorNode(id); err != nil {
		return err
	}
	for _, ke := range refs {
		if err := t.recordSurvivorKeyExt(ke); err != nil {
			return err
		}
	}
	for _, ve := range vrefs {
		if err := t.recordSurvivorValExt(ve); err != nil {
			return err
		}
	}
	return nil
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
func (t *Tree) rangeDeleteBranch(rd *rangeWalk, id node.UnitID, b []byte, lo, hi []byte, depth int, origEpoch uint8) (node.UnitID, bool, error) {
	// Buffered messages addressed into the range die with it; the rest
	// are collected for replay after the walk — a surviving message's
	// whole target subtree may empty, so re-homing them here is not
	// generally possible.
	if t.bb != nil {
		if err := t.collectRangeBranchMsgs(id, b, lo, hi, depth, origEpoch); err != nil {
			return 0, false, err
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
		if !f.recurse {
			if _, err := t.stepFrameEpoch(f.id, origEpoch); err != nil {
				return 0, false, err
			}
		}
		if f.drop {
			if err := t.dropSubtree(f.id, depth+1, origEpoch); err != nil {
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
			nid, emptied, err := t.rangeDelete(rd, f.id, lo, hi, depth+1, origEpoch)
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
	if err := t.recordSurvivorNode(id); err != nil {
		return 0, false, err
	}
	for i := range surv {
		if !surv[i].recurse {
			if err := t.recordSurvivorNode(surv[i].id); err != nil {
				return 0, false, err
			}
		}
		if i >= 1 && surv[i].hasKE {
			if err := t.recordSurvivorKeyExt(surv[i].ke); err != nil {
				return 0, false, err
			}
		}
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
