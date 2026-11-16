package tree

import (
	"bytes"
	"fmt"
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
	t.hintBounds = false
	t.wcValid = false
	var rd rangeWalk
	newRoot, _, err := t.rangeDelete(&rd, t.root, lo, hi, 0)
	if err != nil {
		return t.poison(err)
	}
	t.root = newRoot
	t.dirty = true
	// A zero-separator ROOT chain collapses: shrinking at the root
	// lowers every leaf together, so uniform depth holds; non-root
	// zero-separator branches stay as legal pass-throughs for the same
	// reason.
	for t.root != 0 {
		// The chain's next page is the promoted child, untyped by the
		// walk when its subtree lay outside the range: classified
		// before any layout reads it — a page that is neither node
		// kind is corrupt, never a branch to retire and unwrap — and
		// judged, since the collapse retires it and adopts the page
		// its pointer names as the root.
		b, isLeaf, err := t.judgedPage(t.root, 0)
		if err != nil {
			return t.poison(err)
		}
		if isLeaf || node.Count(b) != 0 {
			break
		}
		linked, msgs, err := t.bufferState(b)
		if err != nil {
			return err
		}
		if linked || msgs > 0 {
			// Buffer state this collapse would have to consume — a
			// linked sidecar, or messages a promoted pass-through
			// carries from ordinary drains; retiring the page would
			// discard them. A zero-separator root is legal — stop here.
			break
		}
		t.retireNode(t.root)
		t.root = t.branch.Ptr0(&t.cfg, b)
	}
	if err := t.replayCollected(&rd); err != nil {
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
			if m.Op == opDel {
				_, err = t.del(m.Key)
			} else {
				err = t.put(m.Key, m.Val)
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// rangeWalk carries one DeleteRange's cross-node state: the purged
// buffers' surviving messages, each group tagged with the depth of the
// buffer it came from.
type rangeWalk struct {
	msgs []msgGroup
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

// rangeDeleteLeaf splices [lo, hi) out of one leaf.
func (t *Tree) rangeDeleteLeaf(id node.UnitID, b []byte, lo, hi []byte) (node.UnitID, bool, error) {
	// Survivors copy out of the page before the rebuild overwrites it;
	// per-item slices are taken immediately after each append, so later
	// arena growth never invalidates earlier entries.
	var kept []node.Entry
	var arena []byte
	var refs []node.KeyExtentRef
	var vrefs []node.ExtentRef
	var walkErr error
	removedAny := false
	origGroups, groupsOK := node.LeafGroupCounts(&t.cfg, b, t.groupScratch[:0])
	if groupsOK {
		t.groupScratch = origGroups
	}
	keptGroups := t.clipScratch[:0]
	gIdx, gRem, lastKeptGroup := 0, 0, -1
	if groupsOK && len(origGroups) > 0 {
		gRem = int(origGroups[0])
	}
	t.kb = t.kb[:0]
	derr := t.leaf.DecodeAll(&t.cfg, b, &t.kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
		if walkErr != nil {
			return
		}
		curG := 0
		if groupsOK {
			for gRem == 0 && gIdx+1 < len(origGroups) {
				gIdx++
				gRem = int(origGroups[gIdx])
			}
			curG = gIdx
			gRem--
		}
		in, err := t.storedInRange(k, ke, lo, hi)
		if err != nil {
			walkErr = err
			return
		}
		if in {
			removedAny = true
			if ke != nil {
				t.retireKeyExtent(*ke)
			}
			if ve != nil {
				t.retireExtent(*ve)
			}
			return
		}
		e := node.Entry{}
		ko := len(arena)
		arena = append(arena, k...)
		e.Key = arena[ko:len(arena):len(arena)]
		if ve == nil {
			vo := len(arena)
			arena = append(arena, v...)
			e.Val = arena[vo:len(arena):len(arena)]
		}
		if ke != nil {
			refs = append(refs, *ke)
			e.KeyExt = &refs[len(refs)-1]
		}
		if ve != nil {
			vrefs = append(vrefs, *ve)
			e.ValExt = &vrefs[len(vrefs)-1]
		}
		kept = append(kept, e)
		if groupsOK {
			if curG != lastKeptGroup {
				keptGroups = append(keptGroups, 1)
				lastKeptGroup = curG
			} else {
				keptGroups[len(keptGroups)-1]++
			}
		}
	})
	t.clipScratch = keptGroups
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
	if len(kept) == 0 {
		t.retireNode(id)
		return 0, true, nil
	}
	if !groupsOK {
		return 0, false, fmt.Errorf("%w: page %d: %w", ErrCorrupt, id, node.ErrStructure)
	}
	if err := t.buildLeafDense(b, kept, keptGroups); err != nil {
		return 0, false, err
	}
	return id, false, nil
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
	// Decode children with resident-form lows; comparisons against the
	// bounds go through cmpStored, which reads a separator's extent
	// tail only on a resident tie — never eagerly per separator.
	kids := []node.UnitID{t.branch.Ptr0(&t.cfg, b)}
	lows := [][]byte{nil} // resident bytes; nil = -inf
	keRefs := []*node.KeyExtentRef{nil}
	t.kb = t.kb[:0]
	derr := t.branch.DecodeAll(&t.cfg, b, &t.kb, func(s node.Sep) {
		var keCopy *node.KeyExtentRef
		if s.KeyExt != nil {
			ke := *s.KeyExt
			keCopy = &ke
		}
		kids = append(kids, s.Ptr)
		lows = append(lows, bytes.Clone(s.Key))
		keRefs = append(keRefs, keCopy)
	})
	if derr != nil {
		return 0, false, t.verdict(id, derr)
	}
	// Child i covers [lows[i], lows[i+1]) — lows[0] is -inf, the last
	// child's high is +inf. Covered children drop wholesale; children
	// merely overlapping the range recurse (at most two can).
	type childFate struct {
		id      node.UnitID
		low     []byte
		ke      *node.KeyExtentRef
		drop    bool
		recurse bool
	}
	fates := make([]childFate, len(kids))
	// cmpB compares stored low i (resident + extent) to a bound.
	cmpB := func(i int, bound []byte) (int, error) {
		return t.cmpStored(lows[i], keRefs[i], bound)
	}
	for i := range kids {
		low := lows[i] // nil = -inf
		hasHigh := i+1 < len(kids)
		fates[i] = childFate{id: kids[i], low: low, ke: keRefs[i]}
		// lo <= low: -inf lo covers everything; -inf low only by -inf lo.
		geLo := lo == nil
		if !geLo && low != nil {
			c, err := cmpB(i, lo)
			if err != nil {
				return 0, false, err
			}
			geLo = c >= 0
		}
		// high <= hi: +inf hi covers everything; +inf high only by it.
		leHi := hi == nil
		if !leHi && hasHigh {
			c, err := cmpB(i+1, hi)
			if err != nil {
				return 0, false, err
			}
			leHi = c <= 0
		}
		// Overlap: low < hi and high > lo.
		lowBelowHi := hi == nil || low == nil
		if !lowBelowHi {
			c, err := cmpB(i, hi)
			if err != nil {
				return 0, false, err
			}
			lowBelowHi = c < 0
		}
		highAboveLo := lo == nil || !hasHigh
		if !highAboveLo {
			c, err := cmpB(i+1, lo)
			if err != nil {
				return 0, false, err
			}
			highAboveLo = c > 0
		}
		if !(lowBelowHi && highAboveLo) {
			continue
		}
		if geLo && leHi {
			fates[i].drop = true
		} else {
			fates[i].recurse = true
		}
	}
	// Execute: drops wholesale, recursions on the (at most two)
	// boundary children.
	var surv []childFate
	for i := range fates {
		f := &fates[i]
		if f.drop {
			if err := t.dropSubtree(f.id, depth+1); err != nil {
				return 0, false, err
			}
			if err := t.checkTC(); err != nil {
				return 0, false, err // a retirement under the drop parked a verdict
			}
			if f.ke != nil {
				t.retireKeyExtent(*f.ke)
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
				if f.ke != nil {
					t.retireKeyExtent(*f.ke)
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
	if len(surv) == 0 {
		t.retireNode(id)
		return 0, true, nil
	}
	// Rebuild: first survivor becomes ptr0 (its low, if any, is no
	// longer stored — retire its extent); the rest keep their lows. A
	// single survivor leaves a legal zero-separator pass-through —
	// collapsing it here would sink this slot's leaves a level below
	// their cousins (only the root may collapse, uniformly).
	if surv[0].ke != nil {
		t.retireKeyExtent(*surv[0].ke)
		if err := t.checkTC(); err != nil {
			return 0, false, err
		}
		surv[0].ke = nil
	}
	seps := make([]node.Sep, 0, len(surv)-1)
	for _, f := range surv[1:] {
		s := node.Sep{Key: f.low, Ptr: f.id}
		if f.ke != nil {
			// The stored form keeps its resident cut; Build re-derives
			// it from the full key and the preserved reference.
			ke := *f.ke
			s.KeyExt = &ke
		}
		seps = append(seps, s)
	}
	fit, err := t.rebuildBranch(id, b, seps, surv[0].id, false)
	if err != nil {
		return 0, false, err
	}
	if !fit {
		return 0, false, fmt.Errorf("%w: branch subset failed to rebuild", ErrCorrupt)
	}
	return id, false, nil
}
