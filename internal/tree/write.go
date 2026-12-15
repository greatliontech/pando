package tree

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/greatliontech/pando/internal/node"
)

// level is one branch visited by a write descent: its (post-shadow) id,
// writable buffer, and the pointer index the descent took.
type level struct {
	id  node.UnitID
	idx int
	buf []byte
}

// writableNode returns a writable buffer for id, typed as this tree's
// leaf or branch, shadowing when the page is committed or
// savepoint-frozen. The page is typed before it is copied — a page
// that is not a node of this tree refuses as corrupt with no shadow
// allocated, so no caller handles a page it never typed — and the
// copy is judged (a shadow must not launder corruption into a fresh
// page: the digest over the copy is the source's verification) and
// the source retired when a shadow happens: the new state no longer
// references it. The shadow charges
// its whole run under the kind it was typed as; sidecar and extent
// pages are shadowed and counted at their own sites.
func clampUnitInclusiveEnd(first node.UnitID, n int) node.UnitID {
	un := uint64(n - 1)
	if ^uint64(0)-uint64(first) < un {
		return ^node.UnitID(0)
	}
	return first + node.UnitID(un)
}

func (t *Tree) maxAllocEpochExcludingShadow(first node.UnitID, n int) uint8 {
	if n <= 0 {
		return 0
	}
	exclFirst := t.frameRefShadowNID
	if exclFirst == 0 || t.runUnits <= 0 {
		return t.w.MaxAllocEpoch(first, n)
	}
	last := clampUnitInclusiveEnd(first, n)
	exclLast := clampUnitInclusiveEnd(exclFirst, t.runUnits)
	if last < exclFirst || first > exclLast {
		return t.w.MaxAllocEpoch(first, n)
	}
	var maxEp uint8
	if first < exclFirst {
		maxEp = t.w.MaxAllocEpoch(first, int(exclFirst-first))
		if maxEp == 2 {
			return 2
		}
	}
	if last > exclLast {
		if ep := t.w.MaxAllocEpoch(exclLast+1, int(last-exclLast)); ep > maxEp {
			maxEp = ep
		}
	}
	return maxEp
}

type batchEpochChecker interface {
	FirstAllocEpochAbove(ids []node.UnitID, n int, maxEpoch uint8) (node.UnitID, bool)
}

func (t *Tree) onFrameRefKeyExt(ke node.KeyExtentRef) {
	if t.frameRefErr != nil {
		return
	}
	tail, ok := t.keyExtContent(ke)
	if !ok {
		if t.maxAllocEpochExcludingShadow(ke.Page, 1) > t.frameRefEpoch {
			t.frameRefErr = t.verdict(ke.Page, errCommittedRefsWritable)
			return
		}
		t.frameRefErr = fmt.Errorf("%w: key extent %d: length %d at or below the inline threshold", ErrCorrupt, ke.Page, ke.Len)
		return
	}
	followers, ok := node.ExtentFollowers(tail)
	if !ok {
		t.frameRefErr = fmt.Errorf("%w: extent %d: a run of %d bytes is not readable", ErrCorrupt, ke.Page, tail)
		return
	}
	units := 1 + followers
	if t.w.MaxAllocEpoch(ke.Page, units) > t.frameRefEpoch {
		if t.maxAllocEpochExcludingShadow(ke.Page, units) > t.frameRefEpoch {
			t.frameRefErr = t.verdict(ke.Page, errCommittedRefsWritable)
			return
		}
		t.frameRefErr = fmt.Errorf("%w: extent %d: a run of %d bytes is not readable", ErrCorrupt, ke.Page, tail)
	}
}

func (t *Tree) onFrameRefValExt(ve node.ExtentRef) {
	if t.frameRefErr != nil {
		return
	}
	followers, ok := node.ExtentFollowers(ve.Len)
	if !ok {
		t.frameRefErr = fmt.Errorf("%w: extent %d: a run of %d bytes is not readable", ErrCorrupt, ve.Page, ve.Len)
		return
	}
	units := 1 + followers
	if t.w.MaxAllocEpoch(ve.Page, units) > t.frameRefEpoch {
		if t.maxAllocEpochExcludingShadow(ve.Page, units) > t.frameRefEpoch {
			t.frameRefErr = t.verdict(ve.Page, errCommittedRefsWritable)
			return
		}
		t.frameRefErr = fmt.Errorf("%w: extent %d: a run of %d bytes is not readable", ErrCorrupt, ve.Page, ve.Len)
	}
}

func (t *Tree) checkNodeFrameRefs(owner, shadowNID node.UnitID, buf []byte, isLeaf bool, frameEpoch uint8) error {
	if t.w == nil || frameEpoch >= 2 {
		return nil
	}
	if isLeaf {
		if node.ExtentCount(buf) == 0 {
			return nil
		}
		t.frameRefEpoch = frameEpoch
		t.frameRefShadowNID = shadowNID
		t.frameRefErr = nil
		keySink := t.frameRefKeySink
		if keySink == nil {
			keySink = t.onFrameRefKeyExt
		}
		valSink := t.frameRefValSink
		if valSink == nil {
			valSink = t.onFrameRefValExt
		}
		if err := t.leaf.ExtentRefs(&t.cfg, buf, keySink, valSink); err != nil {
			t.frameRefShadowNID = 0
			t.frameRefErr = nil
			return t.verdict(owner, err)
		}
		err := t.frameRefErr
		t.frameRefShadowNID = 0
		t.frameRefErr = nil
		return err
	}
	var hasMarked bool
	var err error
	switch t.branch.(type) {
	case node.BranchPlain, node.BranchSegregated, node.BranchBuffered:
		if len(buf) > 0 && buf[0] == t.cfg.BranchType {
			t.refKids, hasMarked, err = node.AppendBranchChildren(&t.cfg, buf, t.refKids[:0])
		} else {
			t.refKids, err = t.branch.AppendChildren(&t.cfg, buf, t.refKids[:0])
			hasMarked = true
		}
	default:
		t.refKids, err = t.branch.AppendChildren(&t.cfg, buf, t.refKids[:0])
		hasMarked = true
	}
	if err != nil {
		return t.verdict(owner, err)
	}
	if ec, ok := t.w.(batchEpochChecker); ok {
		if badKid, bad := ec.FirstAllocEpochAbove(t.refKids, t.runUnits, frameEpoch); bad {
			return t.verdict(badKid, errCommittedRefsWritable)
		}
	} else {
		for _, kid := range t.refKids {
			if t.w.MaxAllocEpoch(kid, t.runUnits) > frameEpoch {
				return t.verdict(kid, errCommittedRefsWritable)
			}
		}
	}
	if shadowNID != 0 && !hasMarked {
		return nil
	}
	t.frameRefEpoch = frameEpoch
	t.frameRefShadowNID = shadowNID
	t.frameRefErr = nil
	keySink := t.frameRefKeySink
	if keySink == nil {
		keySink = t.onFrameRefKeyExt
	}
	if err := t.branch.SepExtentRefs(&t.cfg, buf, keySink); err != nil {
		t.frameRefShadowNID = 0
		t.frameRefErr = nil
		return t.verdict(owner, err)
	}
	err = t.frameRefErr
	t.frameRefShadowNID = 0
	t.frameRefErr = nil
	return err
}

func (t *Tree) stepFrameEpoch(id node.UnitID, parentEpoch uint8) (uint8, error) {
	checkedWritable := false
	if parentEpoch >= 2 && id != 0 {
		if t.w.Writable(id, t.runUnits) != nil {
			return 2, nil
		}
		checkedWritable = true
	}
	ep := t.w.MaxAllocEpoch(id, t.runUnits)
	if ep > parentEpoch || (ep == 2 && (checkedWritable || t.w.Writable(id, t.runUnits) == nil)) {
		return 0, t.verdict(id, errCommittedRefsWritable)
	}
	return ep, nil
}

func (t *Tree) checkRootFrameEpoch() error {
	if t.root != 0 && t.w != nil {
		_, err := t.stepFrameEpoch(t.root, t.rootMaxEpoch)
		return err
	}
	return nil
}

func (t *Tree) writableNode(id node.UnitID) (nid node.UnitID, buf []byte, isLeaf bool, err error) {
	return t.writableChild(id, 2)
}

func (t *Tree) writableChild(id node.UnitID, parentEpoch uint8) (nid node.UnitID, buf []byte, isLeaf bool, err error) {
	nid, buf, isLeaf, _, err = t.writableChildEpoch(id, parentEpoch)
	return nid, buf, isLeaf, err
}

func (t *Tree) writableChildEpoch(id node.UnitID, parentEpoch uint8) (nid node.UnitID, buf []byte, isLeaf bool, origEpoch uint8, err error) {
	checkedWritable := false
	if parentEpoch >= 2 && id != 0 {
		if b := t.w.Writable(id, t.runUnits); b != nil {
			isLeaf, ok := t.nodeKind(b)
			if !ok {
				return 0, nil, false, 0, t.errForeignNode(id, node.TypeOf(b))
			}
			return id, b, isLeaf, 2, nil
		}
		checkedWritable = true
	}
	ep := t.w.MaxAllocEpoch(id, t.runUnits)
	if ep > parentEpoch {
		return 0, nil, false, 0, t.verdict(id, errCommittedRefsWritable)
	}
	if ep == 2 {
		if checkedWritable {
			return 0, nil, false, 0, t.verdict(id, errCommittedRefsWritable)
		}
		b := t.w.Writable(id, t.runUnits)
		if b == nil {
			return 0, nil, false, 0, t.verdict(id, errCommittedRefsWritable)
		}
		isLeaf, ok := t.nodeKind(b)
		if !ok {
			return 0, nil, false, 0, t.errForeignNode(id, node.TypeOf(b))
		}
		return id, b, isLeaf, 2, nil
	}
	// On unencrypted stores, type raw before copying so a foreign page is
	// refused without an allocation and a cold frame is hashed once (by
	// Shadow). On encrypted stores, ciphertext cannot be typed before
	// decryption; Shadow decrypts and authenticates once before allocating
	// unit IDs, and nodeKind checks the decrypted copy below.
	if !t.cfg.Encrypted {
		src, err := t.rawFrame(id, t.runUnits)
		if err != nil {
			return 0, nil, false, 0, err
		}
		if _, ok := t.nodeKind(src); !ok {
			return 0, nil, false, 0, t.errForeignNode(id, node.TypeOf(src))
		}
	}
	nid, buf, err = t.w.Shadow(id, t.runUnits)
	if err != nil {
		return 0, nil, false, 0, corruptRead(err)
	}
	// Shadow has already re-verified (or directly decrypted and
	// authenticated) the private copy bypassing caches; type and validate
	// the copy once before any writer derives offsets from it.
	var ok bool
	if isLeaf, ok = t.nodeKind(buf); !ok {
		return 0, nil, false, 0, t.errForeignNode(id, node.TypeOf(buf))
	}
	if isLeaf {
		err = t.leaf.Validate(&t.cfg, buf)
	} else {
		err = t.validateBranch(buf)
	}
	if err != nil {
		return 0, nil, false, 0, t.verdict(id, err)
	}
	if err := t.checkNodeFrameRefs(id, nid, buf, isLeaf, ep); err != nil {
		return 0, nil, false, 0, err
	}
	if !isLeaf && t.bb != nil {
		if err := t.adoptBranchChain(id, buf, ep); err != nil {
			return 0, nil, false, 0, err
		}
	}
	kind := kindBranch
	if isLeaf {
		kind = kindLeaf
	}
	t.countUnits(t.runUnits, kind)
	t.retireNode(id)
	if err := t.checkTC(); err != nil {
		return 0, nil, false, 0, err
	}
	return nid, buf, isLeaf, ep, nil
}

// descendWrite walks root-to-leaf making every node on the path
// writable, re-pointing parents across shadows as it goes. It returns
// the branch path (top-down), the leaf's writable buffer, whether the
// descent took the rightmost pointer at every level (the
// append-detection half of the right-edge split policy), and whether
// the target leaf was already batch-writable before this descent.
func (t *Tree) descendWrite(key []byte) (path []level, leafBuf []byte, leafID node.UnitID, rightmost, leafWasWritable bool, err error) {
	t.path = t.path[:0]
	origRoot := t.root
	id, buf, isLeaf, parentEpoch, err := t.writableChildEpoch(origRoot, t.rootMaxEpoch)
	if err != nil {
		return nil, nil, 0, false, false, err
	}
	wasWritable := id == origRoot
	if !wasWritable {
		t.root = id
	} else {
		parentEpoch = 2
	}
	t.dirty = true
	t.rootMaxEpoch = 2
	rightmost = true
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return nil, nil, 0, false, false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
		}
		if isLeaf {
			return t.path, buf, id, rightmost, wasWritable, nil
		}
		idx, child, err := t.branch.DescendIdx(&t.cfg, buf, key, t.tcFn)
		if err != nil {
			return nil, nil, 0, false, false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return nil, nil, 0, false, false, err
		}
		rightmost = rightmost && idx == node.Count(buf)-1
		cid, cbuf, cleaf, childEpoch, err := t.writableChildEpoch(child, parentEpoch)
		if err != nil {
			return nil, nil, 0, false, false, err
		}
		wasWritable = cid == child
		if !wasWritable {
			t.branch.SetChild(&t.cfg, buf, idx, cid)
			parentEpoch = childEpoch
		} else {
			parentEpoch = 2
		}
		t.path = append(t.path, level{id: id, idx: idx, buf: buf})
		id, buf, isLeaf = cid, cbuf, cleaf
	}
}

// Put stores val under key, replacing any existing value (the replaced
// entry's extents are retired). Keys and values longer than the inline
// threshold move their overflow to extents before the entry is placed —
// written before placement, so an error after this point strands them
// in the batch; the poison gate makes that residue abort-only rather
// than committable.
func (t *Tree) Put(key, val []byte) error {
	if err := t.writable(); err != nil {
		return err
	}
	if err := t.gate(); err != nil {
		return err
	}
	t.gen++
	return t.poison(t.put(key, val))
}

// appendFast is the rightmost write cache's fast path: key is strictly
// above the tree's maximum, so it belongs at the end of the cached
// rightmost leaf — no descent, no upsert probe. Reports false (nothing
// changed) when the cache is invalid or the fast insert cannot apply.
func (t *Tree) appendFast(key, val []byte) (bool, error) {
	if !t.wcValid || t.root != t.wcRoot || bytes.Compare(key, t.wcLastKey) <= 0 {
		return false, nil
	}
	leafBuf := t.w.Writable(t.wcLeafID, t.runUnits)
	if leafBuf == nil {
		t.wcValid = false
		return false, nil
	}
	e, err := t.buildEntry(key, val)
	if err != nil {
		return false, err
	}
	key, _ = t.stagePair(key, nil)
	if ok, err := t.leaf.Insert(&t.cfg, leafBuf, &t.sc, e, t.tcFn); err != nil {
		return false, t.verdict(t.wcLeafID, err)
	} else if ok {
		if err := t.checkTC(); err != nil {
			return true, err
		}
		t.wcLastKey = append(t.wcLastKey[:0], key...)
		t.widenPathBounds(t.wcPath, key)
		t.dirty = true
		t.rootMaxEpoch = 2
		return true, nil
	}
	if err := t.checkTC(); err != nil {
		return true, err
	}
	seps, nSeps, rbuf, _, err := t.splitLeaf(t.wcLeafID, leafBuf, e, true)
	if err != nil {
		return true, err
	}
	if nSeps > 0 {
		// The new rightmost sibling holds the appended key (by construction
		// the merged set's last entry here).
		t.wcLeafID = seps[nSeps-1].Ptr
	}
	deep, err := t.pushLeafSplit(t.wcPath, seps, nSeps, rbuf, key)
	if err != nil {
		return true, err
	}
	if deep {
		// A branch split or root growth moved the leaf's ancestry
		// off the cached path.
		t.wcValid = false
	}
	t.wcLastKey = append(t.wcLastKey[:0], key...)
	t.dirty = true
	t.rootMaxEpoch = 2
	return true, nil
}

// buildEntry cuts key and value into their stored forms, writing
// overflow extents as needed so the entry's combined inline leaf payload
// never exceeds DeriveInlineT's half-page budget (REQ-core-write-completeness).
func (t *Tree) buildEntry(key, val []byte) (node.Entry, error) {
	if len(key) > math.MaxUint32 {
		return node.Entry{}, fmt.Errorf("tree: key length %d exceeds the 4 GiB key bound", len(key))
	}
	e := node.Entry{Key: key, Val: val}
	if len(key) > t.inlineT {
		head := t.writeExtent(key[t.inlineT:])
		e.KeyExt = &node.KeyExtentRef{Page: head, Len: uint32(len(key))}
	}
	if len(val) > node.MaxInlineVal(t.inlineT, len(key)) {
		head := t.writeExtent(val)
		e.ValExt = &node.ExtentRef{Page: head, Len: uint64(len(val))}
		e.Val = nil
	}
	return e, nil
}

func (t *Tree) put(key, val []byte) error {
	if t.bb != nil {
		return t.putBuffered(key, val)
	}
	return t.putPlain(key, val)
}

// putPlain is the unbuffered write path: full descent, in-place upsert
// or split. Buffered trees reach it only where no buffer exists on the
// way (a lone leaf root) or after the path was drained (the oversized
// apply) — the write cache stays off for them either way.
func (t *Tree) putPlain(key, val []byte) error {
	if done, err := t.appendFast(key, val); done {
		return err
	} else if err != nil {
		return err
	}
	ownTrack := t.beginLazyRetireTrack()
	defer t.endLazyRetireTrack(ownTrack)
	e, err := t.buildEntry(key, val)
	if err != nil {
		return err
	}
	if t.root == 0 {
		id, buf := t.allocNode(kindLeaf)
		if t.leaf.Build(&t.cfg, buf, []node.Entry{e}) != 1 {
			return fmt.Errorf("%w: single entry does not fit an empty leaf", ErrCorrupt)
		}
		t.root = id
		t.dirty = true
		t.rootMaxEpoch = 2
		return nil
	}
	path, leafBuf, leafID, rightmost, leafWasWritable, err := t.descendWrite(key)
	if err != nil {
		return err
	}
	if leafWasWritable {
		// In a write transaction, caller key or inline val slices may borrow
		// directly from leafBuf via Get; detach them before upsertLeaf's
		// delete-before-insert step mutates leafBuf in place.
		if e.ValExt == nil {
			key, e.Val = t.stagePair(key, e.Val)
		} else {
			key, _ = t.stagePair(key, nil)
		}
		e.Key = key
	}
	// The cache is a proof about the cached leaf's state at arming —
	// rightmost, with wcLastKey its maximum. Any write into that leaf
	// through the descent path (a non-append put: this key is not
	// above the maximum, or the cache would have taken it) may split
	// it and move the maximum to a new sibling while the parent still
	// routes keys above the pivot elsewhere; an append through the
	// stale cache would then land in the wrong leaf. Void the proof
	// unless this write re-arms it below.
	touchedCached := t.wcValid && leafID == t.wcLeafID
	leafID, appendedLast, deep, err := t.upsertLeaf(path, leafBuf, leafID, rightmost, e, key)
	if err != nil {
		return err
	}
	// Cold arming needs proof the key is the tree maximum: a rightmost
	// descent whose merged entry set ended with the key — and a path
	// that is still the leaf's true ancestry (no branch split or root
	// growth moved it). Buffered trees never arm: the fast path skips
	// the buffers.
	if t.bb == nil && rightmost && appendedLast && !deep {
		t.wcValid, t.wcRoot, t.wcLeafID = true, t.root, leafID
		t.wcLastKey = append(t.wcLastKey[:0], key...)
		t.wcPath = append(t.wcPath[:0], path...)
	} else if deep || touchedCached {
		t.wcValid = false
	}
	return t.checkTC()
}

// upsertLeaf is the post-descent half of a put: delete-first upsert,
// insert-or-split, separator push, bounds widening. rightEdge biases
// the split pivot (the plain path's right-edge policy; drains pass
// false). Returns the id of the leaf now holding the entry, whether
// the entry landed last in a split's merged set, and whether the push
// went deep.
func (t *Tree) upsertLeaf(path []level, leafBuf []byte, leafID node.UnitID, rightEdge bool, e node.Entry, key []byte) (node.UnitID, bool, bool, error) {
	// Upsert: remove an existing entry first; Delete reports absence.
	freed, replaced, err := t.leaf.Delete(&t.cfg, leafBuf, &t.sc, key, t.tcFn)
	if err != nil {
		return leafID, false, false, t.verdict(leafID, err)
	}
	if err := t.checkTC(); err != nil {
		return leafID, false, false, err
	}
	if replaced {
		t.retireFreed(freed)
		if err := t.checkTC(); err != nil {
			return leafID, false, false, err
		}
	}
	if ok, err := t.leaf.Insert(&t.cfg, leafBuf, &t.sc, e, t.tcFn); err != nil {
		return leafID, false, false, t.verdict(leafID, err)
	} else if ok {
		if err := t.checkTC(); err != nil {
			return leafID, false, false, err
		}
		t.widenPathBounds(path, key)
		// No arming here: a key satisfying "valid cache and strictly
		// above its maximum" is consumed by appendFast before this path
		// runs, and without a valid cache the previous maximum is
		// unknown — "rightmost descent" alone does not prove the key
		// landed last. A cold cache re-arms at the next rightmost split,
		// where the merged set supplies the proof.
		return leafID, false, false, nil
	}
	if err := t.checkTC(); err != nil {
		return leafID, false, false, err
	}
	seps, nSeps, rbuf, appendedLast, err := t.splitLeaf(leafID, leafBuf, e, rightEdge)
	if err != nil {
		return leafID, false, false, err
	}
	if nSeps > 0 && appendedLast {
		leafID = seps[nSeps-1].Ptr // the appended entry sits in the rightmost new sibling
	}
	deep, err := t.pushLeafSplit(path, seps, nSeps, rbuf, key)
	if err != nil {
		return leafID, appendedLast, deep, err
	}
	return leafID, appendedLast, deep, nil
}

func (t *Tree) pushLeafSplit(path []level, seps [2]node.Sep, nSeps int, rbuf, key []byte) (bool, error) {
	switch nSeps {
	case 0:
		t.widenPathBounds(path, key)
		return false, nil
	case 1:
		deep, err := t.pushSep(path, len(path)-1, seps[0])
		if err != nil {
			return deep, err
		}
		t.widenPathBounds(path, key)
		return deep, nil
	default:
		d1, err := t.pushSep(path, len(path)-1, seps[0])
		if err != nil {
			return d1, err
		}
		p2 := path
		if d1 {
			pb := t.pushEnqueuePath()
			defer t.popEnqueuePath(pb)
			p2, err = t.descendParentOf(pb[:0], seps[0].Ptr, key)
			if err != nil {
				return true, err
			}
		}
		if t.cfg.SuffixWidth > 0 {
			rmn, rmx := node.SuffixBounds(&t.cfg, rbuf)
			for i := range p2 {
				node.WidenSuffixBoundsKey(&t.cfg, p2[i].buf, key)
				node.WidenSuffixBoundsPair(&t.cfg, p2[i].buf, rmn, rmx)
			}
		}
		d2, err := t.pushSep(p2, len(p2)-1, seps[1])
		return d1 || d2, err
	}
}

func (t *Tree) descendParentOf(dst []level, leafTarget node.UnitID, key []byte) ([]level, error) {
	id := t.root
	parentEpoch := t.rootMaxEpoch
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return nil, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
		}
		origID := id
		cid, buf, isLeaf, origEpoch, err := t.writableChildEpoch(origID, parentEpoch)
		if err != nil {
			return nil, err
		}
		if cid != origID {
			if len(dst) == 0 {
				t.root = cid
				t.rootMaxEpoch = 2
			} else {
				prev := &dst[len(dst)-1]
				t.branch.SetChild(&t.cfg, prev.buf, prev.idx, cid)
			}
			id = cid
			parentEpoch = origEpoch
		} else {
			if len(dst) == 0 {
				t.rootMaxEpoch = 2
			}
			parentEpoch = 2
		}
		if isLeaf {
			return nil, fmt.Errorf("%w: expected branch parent above split leaf %d", ErrCorrupt, leafTarget)
		}
		idx, child, err := t.branch.DescendIdx(&t.cfg, buf, key, t.tcFn)
		if err != nil {
			return nil, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return nil, err
		}
		dst = append(dst, level{id: id, idx: idx, buf: buf})
		if child == leafTarget {
			return dst, nil
		}
		id = child
	}
}

// splitLeaf distributes the leaf's entries plus e across the page and one
// (or, when an interior singleton entry splits a dense shared-prefix group
// so no 2-way pivot fits, two) fresh right siblings and returns up to two
// pushed-up separators (nSeps == 0 when a fresh re-encode absorbed
// everything into the one page). rightEdge biases the pivot at the tree's
// right edge: the page stays full and the new sibling opens nearly empty,
// so ascending inserts do not strand half-full pages.
func (t *Tree) splitLeaf(leafID node.UnitID, page []byte, e node.Entry, rightEdge bool) (seps [2]node.Sep, nSeps int, rbuf []byte, appendedLast bool, err error) {
	cfg := &t.cfg
	ents, insertIdx, err := node.MergedEntriesPos(cfg, t.leaf, page, &t.sc, &e, t.tcFn)
	if err != nil {
		return seps, 0, nil, false, t.verdict(leafID, err)
	}
	if err := t.checkTC(); err != nil {
		return seps, 0, nil, false, err
	}
	n := len(ents)
	appendedLast = insertIdx == n-1
	rightEdge = rightEdge && appendedLast
	stage := node.StagingPage(cfg, &t.sc)
	kmax := t.leaf.Build(cfg, stage, ents)
	if kmax == n {
		if err := node.RecomputeSuffixBounds(cfg, stage, ents, t.keyTail); err != nil {
			return seps, 0, nil, false, err
		}
		copy(page[:cfg.PageSize], stage)
		return seps, 0, nil, appendedLast, nil
	}
	// The pivot search runs under the configured group target and, if
	// that finds no feasible pivot, under geometrically larger targets
	// up to GroupCap and finally MaxGroupEntries (255). In-place inserts
	// grow a group past the target without adding a restart, so a page's
	// entry set can be denser than a target-cadence rebuild reproduces —
	// restarts carry full keys, and with long shared-prefix keys the gap
	// is large enough that neither half of any split fits under the
	// target while the whole set fit in place. On-disk group counts are
	// explicit, so pages built with larger groups are ordinary pages.
	var k int
	t.lcps = node.AdjacentLCPs(t.lcps, ents) // every candidate's deltas are these pairs; pay them once
	lcps := t.lcps
	var ok bool
	if cfg.SuffixWidth > 0 {
		escBefore := t.splitEscalations
		k, ok, err = t.searchSplitCadence(ents, lcps, kmax, rightEdge, true)
		if err != nil {
			return seps, 0, nil, false, err
		}
		if !ok {
			t.splitEscalations = escBefore
		}
	}
	if !ok {
		k, ok, err = t.searchSplitCadence(ents, lcps, kmax, rightEdge, false)
		if err != nil {
			return seps, 0, nil, false, err
		}
	}
	if !ok {
		// Either an interior entry broke a dense shared-prefix group
		// (promoting the following delta entry to a full restart so total
		// encoded weight exceeds 2 * leafUsable) or a multi-unit leaf holds
		// > 255 entries across non-uniform groups that no single uniform
		// cadence reproduces. Using the pre-insert page's own clipped group
		// counts, every subsequence of the pre-insert page is guaranteed to
		// fit within one leaf by prefix-delta telescoping, so:
		//   - insertIdx == 0   splits 2-way into ([e], orig)
		//   - insertIdx == n-1 splits 2-way into (orig, [e])
		//   - 0 < insertIdx < n-1 splits 3-way into (orig[:idx], [e], orig[idx:])
		origGroups, gok := node.LeafGroupCounts(cfg, page, t.groupScratch[:0])
		if !gok {
			return seps, 0, nil, false, fmt.Errorf("%w: page %d: %w", ErrCorrupt, leafID, node.ErrStructure)
		}
		t.groupScratch = origGroups
		if insertIdx <= 0 {
			var rid node.UnitID
			rid, rbuf = t.allocNode(kindLeaf)
			if err := t.buildLeafDense(rbuf, ents[1:], origGroups); err != nil {
				return seps, 0, nil, false, err
			}
			if t.leaf.Build(cfg, stage, ents[:1]) != 1 {
				return seps, 0, nil, false, fmt.Errorf("%w: leaf split: singleton left entry failed to build", ErrCorrupt)
			}
			if err := node.RecomputeSuffixBounds(cfg, stage, ents[:1], t.keyTail); err != nil {
				return seps, 0, nil, false, err
			}
			copy(page[:cfg.PageSize], stage)
			sep, err := t.splitSeparator(ents[0], ents[1])
			if err != nil {
				return seps, 0, nil, false, err
			}
			sep.Ptr = rid
			seps[0] = sep
			return seps, 1, rbuf, false, nil
		}
		if insertIdx >= n-1 {
			if err := t.buildLeafDense(page, ents[:n-1], origGroups); err != nil {
				return seps, 0, nil, false, err
			}
			var rid node.UnitID
			rid, rbuf = t.allocNode(kindLeaf)
			if t.leaf.Build(cfg, rbuf, ents[n-1:]) != 1 {
				return seps, 0, nil, false, fmt.Errorf("%w: leaf split: singleton right entry failed to build", ErrCorrupt)
			}
			if err := node.RecomputeSuffixBounds(cfg, rbuf, ents[n-1:], t.keyTail); err != nil {
				return seps, 0, nil, false, err
			}
			sep, err := t.splitSeparator(ents[n-2], ents[n-1])
			if err != nil {
				return seps, 0, nil, false, err
			}
			sep.Ptr = rid
			seps[0] = sep
			return seps, 1, rbuf, true, nil
		}
		midID, midBuf := t.allocNode(kindLeaf)
		if t.leaf.Build(cfg, midBuf, ents[insertIdx:insertIdx+1]) != 1 {
			return seps, 0, nil, false, fmt.Errorf("%w: 3-way leaf split: singleton middle entry failed to build", ErrCorrupt)
		}
		if err := node.RecomputeSuffixBounds(cfg, midBuf, ents[insertIdx:insertIdx+1], t.keyTail); err != nil {
			return seps, 0, nil, false, err
		}
		var rid node.UnitID
		rid, rbuf = t.allocNode(kindLeaf)
		t.clipScratch = node.ClipGroupCounts(t.clipScratch[:0], origGroups, insertIdx, n-1)
		if err := t.buildLeafDense(rbuf, ents[insertIdx+1:], t.clipScratch); err != nil {
			return seps, 0, nil, false, err
		}
		t.clipScratch = node.ClipGroupCounts(t.clipScratch[:0], origGroups, 0, insertIdx)
		if err := t.buildLeafDense(page, ents[:insertIdx], t.clipScratch); err != nil {
			return seps, 0, nil, false, err
		}
		sep0, err := t.splitSeparator(ents[insertIdx-1], ents[insertIdx])
		if err != nil {
			return seps, 0, nil, false, err
		}
		sep1, err := t.splitSeparator(ents[insertIdx], ents[insertIdx+1])
		if err != nil {
			return seps, 0, nil, false, err
		}
		sep0.Ptr = midID
		sep1.Ptr = rid
		seps[0], seps[1] = sep0, sep1
		return seps, 2, rbuf, false, nil
	}
	var rid node.UnitID
	rid, rbuf = t.allocNode(kindLeaf)
	if t.leaf.Build(&t.splitCfg, rbuf, ents[k:]) != n-k {
		return seps, 0, nil, false, fmt.Errorf("%w: leaf split: feasible right pivot failed to build", ErrCorrupt)
	}
	if err := node.RecomputeSuffixBounds(&t.splitCfg, rbuf, ents[k:], t.keyTail); err != nil {
		return seps, 0, nil, false, err
	}
	if t.leaf.Build(&t.splitCfg, stage, ents[:k]) != k {
		return seps, 0, nil, false, fmt.Errorf("%w: leaf split: feasible left pivot failed to build", ErrCorrupt)
	}
	if err := node.RecomputeSuffixBounds(&t.splitCfg, stage, ents[:k], t.keyTail); err != nil {
		return seps, 0, nil, false, err
	}
	copy(page[:cfg.PageSize], stage)
	sep, err := t.splitSeparator(ents[k-1], ents[k])
	if err != nil {
		return seps, 0, nil, false, err
	}
	sep.Ptr = rid
	seps[0] = sep
	return seps, 1, rbuf, appendedLast, nil
}

func (t *Tree) searchSplitCadence(ents []node.Entry, lcps []int, kmax int, rightEdge, distinctLogical bool) (int, bool, error) {
	n := len(ents)
	capTarget := node.GroupCap(&t.cfg)
	t.tmpCfg = t.cfg
	km := kmax
	for {
		km = min(km, n-1)
		kk, ok, err := t.leafPivotMode(&t.tmpCfg, ents, lcps, km, rightEdge, distinctLogical)
		if err != nil {
			return 0, false, err
		}
		if ok {
			t.splitCfg = t.tmpCfg
			return kk, true, nil
		}
		if t.tmpCfg.GroupTarget < capTarget {
			t.tmpCfg.GroupTarget = min(t.tmpCfg.GroupTarget*2, capTarget)
		} else if t.tmpCfg.GroupTarget < node.MaxGroupEntries {
			t.tmpCfg.GroupTarget = min(t.tmpCfg.GroupTarget*2, node.MaxGroupEntries)
		} else {
			return 0, false, nil
		}
		t.splitEscalations++
		// A set that would fit ONE page at the escalated cadence still
		// splits: absorbing it here would be an untested silent rewrite
		// of the hot path for a state no measured workload reaches —
		// the cost is one legal half-full sibling.
		km = t.leaf.Fit(&t.tmpCfg, ents, lcps)
	}
}

// buildLeafDense encodes ents into page, escalating the rebuild group
// cadence geometrically to GroupCap and MaxGroupEntries and falling back to
// the pre-existing page's surviving per-group counts when a multi-unit leaf
// holds > 255 entries across non-uniform groups.
func (t *Tree) buildLeafDense(page []byte, ents []node.Entry, fallbackGroups []uint8) error {
	t.tmpCfg = t.cfg
	capTarget := node.GroupCap(&t.cfg)
	stage := node.StagingPage(&t.cfg, &t.sc)
	for {
		if t.leaf.Build(&t.tmpCfg, stage, ents) == len(ents) {
			if err := node.RecomputeSuffixBounds(&t.tmpCfg, stage, ents, t.keyTail); err != nil {
				return err
			}
			copy(page[:t.cfg.PageSize], stage)
			return nil
		}
		if t.tmpCfg.GroupTarget < capTarget {
			t.tmpCfg.GroupTarget = min(t.tmpCfg.GroupTarget*2, capTarget)
		} else if t.tmpCfg.GroupTarget < node.MaxGroupEntries {
			t.tmpCfg.GroupTarget = min(t.tmpCfg.GroupTarget*2, node.MaxGroupEntries)
		} else {
			if len(fallbackGroups) > 0 && node.BuildLeafGroups(&t.cfg, t.leaf.Type(), stage, ents, fallbackGroups) == len(ents) {
				if err := node.RecomputeSuffixBounds(&t.cfg, stage, ents, t.keyTail); err != nil {
					return err
				}
				copy(page[:t.cfg.PageSize], stage)
				t.splitEscalations++
				return nil
			}
			return fmt.Errorf("%w: %d-entry leaf subset failed to rebuild at any cadence", ErrCorrupt, len(ents))
		}
		t.splitEscalations++
	}
}

// sameLogicalEntries reports whether adjacent split-candidate entries a
// and b belong to the same logical key under cfg.SuffixWidth. Entries
// from MergedEntries may carry either resident-only overflow keys
// (decoded from page) or full-length overflow keys (the inserted entry),
// so total length derives from KeyExt.Len when present, and extents are
// materialized only when resident prefixes tie and the logical prefix
// extends past resident bytes.
func (t *Tree) sameLogicalEntries(cfg *node.Config, a, b node.Entry) (bool, error) {
	w := cfg.SuffixWidth
	if w <= 0 {
		return false, nil
	}
	la := len(a.Key)
	if a.KeyExt != nil {
		la = int(a.KeyExt.Len)
	}
	lb := len(b.Key)
	if b.KeyExt != nil {
		lb = int(b.KeyExt.Len)
	}
	if la != lb || la < w {
		return false, nil
	}
	pl := la - w
	res := min(pl, min(len(a.Key), len(b.Key)))
	if !bytes.Equal(a.Key[:res], b.Key[:res]) {
		return false, nil
	}
	if pl <= len(a.Key) && pl <= len(b.Key) {
		return true, nil
	}
	ka, err := t.materialize(a)
	if err != nil {
		return false, err
	}
	kb, err := t.materialize(b)
	if err != nil {
		return false, err
	}
	return node.SameLogicalKey(ka, kb, w), nil
}

// leafPivotMode chooses the split pivot for a merged entry set: a k in
// [1, kmax] whose right half ents[k:] builds into one page, nearest
// the balanced pivot (the fuller left page on a tie), or kmax scanned
// downward at the tree's right edge. Every k <= kmax builds on the
// left: restarts fall every GroupTarget entries from a page's first
// entry, so every prefix shares its cadence and fitting is monotone
// on that side. It is NOT monotone on the right: a suffix's cadence
// starts at its own first entry, so dropping one entry shifts every
// restart — a key that was a short delta becomes a full-key restart
// and a restart becomes a delta — and with long shared-prefix keys
// the shorter suffix can grow past the page while the longer one fit.
// A bisection over the suffix side therefore has no meaning; the
// feasible set is found by sizing candidates outward from the target
// — the layout's dry-run Fit over the set's precomputed adjacent
// prefix lengths, so a probe costs integer arithmetic, not a page
// build and not the key comparisons a build repeats. The scan ends at
// the first probe where splits are common (the balanced pivot fits)
// and is bounded by kmax where nothing fits and the caller escalates.
// When distinctLogical is true, candidates splitting across two
// versions of the same logical key are skipped. ok is false when no k
// is feasible.
func (t *Tree) leafPivotMode(cfg *node.Config, ents []node.Entry, lcps []int, kmax int, rightEdge, distinctLogical bool) (int, bool, error) {
	n := len(ents)
	accept := func(k int) (bool, error) {
		if distinctLogical {
			same, err := t.sameLogicalEntries(cfg, ents[k-1], ents[k])
			if err != nil || same {
				return false, err
			}
		}
		return t.leaf.Fit(cfg, ents[k:], lcps[k:]) == n-k, nil
	}
	if rightEdge {
		for k := kmax; k >= 1; k-- {
			ok, err := accept(k)
			if err != nil {
				return 0, false, err
			}
			if ok {
				return k, true, nil
			}
		}
		return 0, false, nil
	}
	kb := t.balancedPivot(ents, 1, kmax)
	for d := 0; kb+d <= kmax || kb-d >= 1; d++ {
		if kb+d <= kmax {
			ok, err := accept(kb + d)
			if err != nil {
				return 0, false, err
			}
			if ok {
				return kb + d, true, nil
			}
		}
		if d > 0 && kb-d >= 1 {
			ok, err := accept(kb - d)
			if err != nil {
				return 0, false, err
			}
			if ok {
				return kb - d, true, nil
			}
		}
	}
	return 0, false, nil
}

// weightedMedian is the one halving walk behind both split pivots: the
// first i in [0, len(ws)-2] at which the cumulative weight of items
// [0, i] reaches half the total, or -1 when none does — fewer than two
// items, or the last item outweighing all the others together. It takes
// the weights as a slice so it stays under the inliner's budget: each
// pivot fills the tree's scratch with its own per-item weight and the
// walk inlines into it with no indirect call.
func weightedMedian(ws []int) int {
	total, acc := 0, 0
	for _, w := range ws {
		total += w
	}
	for i := 0; i < len(ws)-1; i++ {
		if acc += ws[i]; 2*acc >= total {
			return i
		}
	}
	return -1
}

// balancedPivot picks the pivot that halves the full-byte weight —
// the count of the left half — clamped to [kmin, kmax].
func (t *Tree) balancedPivot(ents []node.Entry, kmin, kmax int) int {
	ws := slices.Grow(t.weights[:0], len(ents)) // one allocation per tree, like lcps
	for i := range ents {
		ws = append(ws, len(ents[i].Key)+len(ents[i].Val)+24)
	}
	t.weights = ws
	k := kmax
	if i := weightedMedian(ws); i >= 0 {
		k = i + 1
	}
	return max(kmin, min(k, kmax))
}

// splitSeparator derives the parent separator between adjacent entries a
// (last of the left page) and b (first of the right): the shortest byte
// string strictly above a's key and at most b's. Shortening works on
// resident bytes; when the divergence point ties through a truncated
// resident, the full keys are materialized from their extents. A
// separator longer than the inline threshold gets its own extent —
// never a shared reference with the leaf entry, which must stay the
// extent's sole referent.
func (t *Tree) splitSeparator(a, b node.Entry) (node.Sep, error) {
	idx := t.sepIdx & 1
	t.sepIdx++
	sep, err := t.separatorInto(t.sepBuf[idx], a, b)
	if err == nil && cap(sep.Key) > cap(t.sepBuf[idx]) {
		t.sepBuf[idx] = sep.Key[:0]
	}
	return sep, err
}

func (t *Tree) separatorInto(dst []byte, a, b node.Entry) (node.Sep, error) {
	ka, kb := a.Key, b.Key
	l := node.LCP(ka, kb)
	tied := (l == len(ka) && a.KeyExt != nil) || (l == len(kb) && b.KeyExt != nil)
	if tied {
		var err error
		if ka, err = t.materialize(a); err != nil {
			return node.Sep{}, err
		}
		if kb, err = t.materialize(b); err != nil {
			return node.Sep{}, err
		}
		l = node.LCP(ka, kb)
	}
	if l >= len(kb) {
		return node.Sep{}, fmt.Errorf("%w: split boundary keys out of order", ErrCorrupt)
	}
	sep := append(dst[:0], kb[:l+1]...)
	if len(sep) > t.inlineT {
		head := t.writeExtent(sep[t.inlineT:])
		return node.Sep{Key: sep, KeyExt: &node.KeyExtentRef{Page: head, Len: uint32(len(sep))}}, nil
	}
	return node.Sep{Key: sep}, nil
}

// materialize returns an entry's full key. An overflow entry arrives
// in one of two forms — resident bytes only (decoded from a page) or
// the full key (built from caller bytes, e.g. the incoming entry of a
// merge) — and KeyExt.Len is the one authority on which: a Key already
// Len bytes long is complete, anything shorter is the resident prefix
// and gets its extent tail appended, copied.
func (t *Tree) materialize(e node.Entry) ([]byte, error) {
	if e.KeyExt == nil || len(e.Key) >= int(e.KeyExt.Len) {
		return e.Key, nil
	}
	tail, err := t.keyTail(*e.KeyExt)
	if err != nil {
		return nil, err
	}
	full := make([]byte, 0, len(e.Key)+len(tail))
	full = append(full, e.Key...)
	return append(full, tail...), nil
}

// recomputeBranchBounds recomputes a rebuilt branch page's suffix
// bounds exactly, as the union of its children's — a fresh Build resets
// the pair to the empty interval, and an unmaintained interior page
// would under-cover: a false skip for any consumer pruning by bounds.
func (t *Tree) recomputeBranchBounds(id node.UnitID, page []byte) error {
	if t.cfg.SuffixWidth == 0 {
		return nil
	}
	var derr error
	t.sc2kids, derr = t.branch.AppendChildren(&t.cfg, page, t.sc2kids[:0])
	if derr != nil {
		return t.verdict(id, derr)
	}
	kids := t.sc2kids
	for _, kid := range kids {
		// Typed: a child of neither node kind is corrupt, never a
		// source of bounds — garbage bounds would prune or admit the
		// wrong subtrees silently where the next read of the child
		// would refuse it.
		cb, _, err := t.nodePage(kid)
		if err != nil {
			return err
		}
		mn, mx := node.SuffixBounds(&t.cfg, cb)
		node.WidenSuffixBoundsPair(&t.cfg, page, mn, mx)
	}
	return nil
}

// widenPathBounds widens every branch on the write path with the placed
// key's suffix region — the widen-on-mutation half of interior
// maintenance (rebuild sites recompute exactly instead).
func (t *Tree) widenPathBounds(path []level, key []byte) {
	if t.cfg.SuffixWidth != 0 && len(path) > 0 {
		t.widenPathBoundsSlow(path, key)
	}
}

//go:noinline
func (t *Tree) widenPathBoundsSlow(path []level, key []byte) {
	for i := range path {
		node.WidenSuffixBoundsKey(&t.cfg, path[i].buf, key)
	}
}

const errCommittedRefsWritable node.StructError = "committed frame references uncommitted writable unit"

// verifyQuiescentBranch enforces REQ-format-buffered-branch on the quiescent
// (!node.SubtreeBuffered) read and cursor fast paths in O(1): a buffered
// branch with Flags bit 3 cleared must carry neither a linked sidecar nor any
// in-page message.
func (t *Tree) verifyQuiescentBranch(id node.UnitID, b []byte) error {
	if t.bb == nil {
		return nil
	}
	if err := t.bb.VerifyQuiescent(&t.cfg, b, false); err != nil {
		return t.verdict(id, err)
	}
	return nil
}

// verifyQuiescentChildBranch enforces REQ-format-buffered-branch on a child
// branch beneath a quiescent parent (!node.SubtreeBuffered): the child must
// neither set Flags bit 3 nor carry hidden buffered messages or a sidecar.
func (t *Tree) verifyQuiescentChildBranch(id node.UnitID, b []byte) error {
	if t.bb == nil {
		return nil
	}
	if err := t.bb.VerifyQuiescent(&t.cfg, b, true); err != nil {
		return t.verdict(id, err)
	}
	return nil
}

// bufferState reports what buffer state a branch page carries: a
// linked sidecar (its link, its chain's messages) and the in-page
// message count — the one definition of "this page is not quiescent"
// that a separator push, a branch collapse and the range delete's
// root collapse consult. Nothing on an unbuffered tree.
func (t *Tree) bufferState(buf []byte) (linked bool, msgs int, err error) {
	if t.bb == nil {
		return false, 0, nil
	}
	if _, linked, err = t.bb.Sidecar(&t.cfg, buf); err != nil {
		return false, 0, err
	}
	msgs, err = t.bb.BufferCount(&t.cfg, buf)
	return linked, msgs, err
}

// quiescentBranch refuses a structural rewrite — a separator push's
// splice, rebuild or split, a collapse's subset rebuild — of a
// buffered branch page that still carries buffer state, either form
// of which the rewrite would silently drop. Structural-check:
// invariant=structural rewrites reach only empty-buffered, unlinked
// branches (the drain discipline keeps every active-path buffer
// empty); illegal-state=a rewrite of a page carrying buffer state,
// which would discard writes; representable-because=irreducible (the
// buffer and the separator region share the page by design);
// decision=runtime check — reaching one is a bug upstream, kept
// loud. what names the rewrite for the error.
func (t *Tree) quiescentBranch(buf []byte, what string) error {
	linked, msgs, err := t.bufferState(buf)
	if err != nil {
		return err
	}
	if linked {
		return fmt.Errorf("%w: %s a sidecar-linked branch", ErrCorrupt, what)
	}
	if msgs > 0 {
		return fmt.Errorf("%w: %s a branch holding %d buffered messages", ErrCorrupt, what, msgs)
	}
	return nil
}

// pushSep inserts s into the branch at path index li, splitting upward
// as needed; li -1 grows a new root above the current one. deep reports
// that the insertion went past the immediate parent (a branch split or
// root growth) — the rightmost write cache's path is stale then.
func (t *Tree) pushSep(path []level, li int, s node.Sep) (deep bool, err error) {
	defer func() {
		if deep {
			t.structGen++
		}
	}()
	if li >= 0 {
		if err := t.quiescentBranch(path[li].buf, "separator push into"); err != nil {
			return false, err
		}
	}
	if li < 0 {
		id, buf := t.allocNode(kindBranch)
		t.rootSep[0] = s
		built := t.branch.Build(&t.cfg, buf, t.rootSep[:], t.root)
		t.rootSep[0] = node.Sep{}
		if built != 1 {
			return true, fmt.Errorf("%w: single separator does not fit an empty branch", ErrCorrupt)
		}
		if t.bb != nil {
			subBuf, err := t.anyChildSubtreeBuffered(t.root, s.Ptr)
			if err != nil {
				return true, err
			}
			if subBuf {
				node.SetSubtreeBuffered(buf, true)
			}
		}
		if err := t.recomputeBranchBounds(id, buf); err != nil {
			return true, err
		}
		t.root = id
		t.rootMaxEpoch = 2
		return true, nil
	}
	lv := &path[li]
	if ok, err := t.branch.InsertSep(&t.cfg, lv.buf, s, t.tcFn); err != nil {
		return false, t.verdict(lv.id, err)
	} else if ok {
		return false, t.checkTC()
	}
	if err := t.checkTC(); err != nil {
		return false, err
	}
	ok, err := t.rebuildInsertSep(lv.id, lv.buf, s)
	if err != nil {
		return false, err
	}
	if ok {
		return false, nil
	}
	up, err := t.splitBranch(lv.id, lv.buf, s)
	if err != nil {
		return true, err
	}
	if _, err := t.pushSep(path, li-1, up); err != nil {
		return true, err
	}
	return true, nil
}

// rebuildInsertSep re-encodes the branch with s merged — the ordinary
// fallback when a layout refuses the local splice (established prefix,
// marked cells) or splice-level space runs out while a fresh encode
// still fits.
func (t *Tree) rebuildInsertSep(id node.UnitID, page []byte, s node.Sep) (bool, error) {
	seps, err := node.MergedSeps(&t.cfg, t.branch, page, &t.sc, &s, t.tcFn)
	if err != nil {
		return false, t.verdict(id, err)
	}
	if err := t.checkTC(); err != nil {
		return false, err
	}
	return t.rebuildBranch(id, page, seps, t.branch.Ptr0(&t.cfg, page), true)
}

// packBranch chooses a fill for bulk load or growth. A reserve is a
// reason to start another page, never a physical limit on valid pages.
func (t *Tree) packBranch(dst []byte, seps []node.Sep, p0 node.UnitID) int {
	if t.bb != nil {
		return t.bb.BuildPacked(&t.cfg, dst, seps, p0)
	}
	return t.branch.Build(&t.cfg, dst, seps, p0)
}

func (t *Tree) fitPackedBranch(seps []node.Sep) int {
	if t.bb != nil {
		return t.bb.FitPacked(&t.cfg, seps)
	}
	return t.branch.Fit(&t.cfg, seps)
}

func (t *Tree) anyChildSubtreeBuffered(c0, c1 node.UnitID) (bool, error) {
	b0, isLeaf0, err := t.nodePage(c0)
	if err != nil {
		return false, err
	}
	if !isLeaf0 && node.SubtreeBuffered(b0) {
		return true, nil
	}
	b1, isLeaf1, err := t.nodePage(c1)
	if err != nil {
		return false, err
	}
	return !isLeaf1 && node.SubtreeBuffered(b1), nil
}

// rebuildBranch stages a growing separator set: a packing refusal must
// leave the old page intact for splitting. A split or collapse already
// has a physically feasible list, possibly denser than today's target,
// and writes it directly. The caller owns retirement of removed runs.
func (t *Tree) rebuildBranch(id node.UnitID, page []byte, seps []node.Sep, p0 node.UnitID, growing bool) (fit bool, err error) {
	wasSubBuf := t.bb != nil && node.SubtreeBuffered(page)
	if growing {
		dst := node.StagingPage(&t.cfg, &t.sc)
		if t.packBranch(dst, seps, p0) != len(seps) {
			return false, nil
		}
		copy(page[:t.cfg.PageSize], dst)
	} else if t.branch.Build(&t.cfg, page, seps, p0) != len(seps) {
		return false, nil
	}
	if wasSubBuf {
		node.SetSubtreeBuffered(page, true)
	}
	if err := t.recomputeBranchBounds(id, page); err != nil {
		return false, err
	}
	return true, nil
}

// splitBranch distributes the branch's separators plus s across the
// page and a fresh right sibling; the median moves up — its key travels
// (reference and all, still one referent), its child becomes the right
// page's below-first pointer, and the returned separator routes to the
// new sibling.
func (t *Tree) splitBranch(id node.UnitID, page []byte, s node.Sep) (node.Sep, error) {
	cfg := &t.cfg
	wasSubBuf := t.bb != nil && node.SubtreeBuffered(page)
	seps, err := node.MergedSeps(cfg, t.branch, page, &t.sc, &s, t.tcFn)
	if err != nil {
		return node.Sep{}, t.verdict(id, err)
	}
	if err := t.checkTC(); err != nil {
		return node.Sep{}, err
	}
	n := len(seps)
	p0 := t.branch.Ptr0(cfg, page)
	mmax := min(t.branch.Fit(cfg, seps), n-1)
	// The smallest pivot whose right side fits — one bisection, because
	// a branch page's fit is monotone in the separator set it holds
	// (unlike a leaf's, whose restart cadence shifts when an entry
	// drops out — see leafPivotMode): a plain cell's size is independent
	// of its neighbours; a segregated or buffered page has no restart
	// cadence, and its one stored prefix grows by at most what each
	// remaining span sheds (a set below two separators stores none;
	// the inline clamp only lifts as overflow separators drop out), so
	// a subset never costs more; and the below-first pointer is a
	// fixed-width cell whichever separator supplies it. The search
	// lands at n-1 or below (an empty right side always fits), so the
	// interval check below refuses only an upper bound under it — and
	// no sound page gives one, by where the incoming separator sorts.
	// After every old one: the old set fits under its own prefix, so
	// the fill is all of it and the right side is empty. Before every
	// old one: the right side of the fill is a subset of the old set
	// under a prefix at least as long, which fit before. Strictly
	// inside: it shares the old set's prefix, so the merged set under
	// that prefix costs the old page plus one span; the fill and its
	// pivot, which did not fit, cost at least as much under that
	// prefix as under their own, so the right side is what is left —
	// one span, a header and the prefix. The lower clamp, by contrast,
	// binds on an ordinary write: a separator breaking the page's
	// prefix sends every span back to its full key, and the balanced
	// pivot's right side can then exceed a page.
	mmin := sort.Search(n, func(m int) bool {
		return t.branch.Fit(cfg, seps[m+1:]) == n-m-1
	})
	if mmin > mmax {
		return node.Sep{}, fmt.Errorf("%w: branch split found no feasible pivot (%d separators, mmin %d, mmax %d)",
			ErrCorrupt, n, mmin, mmax)
	}
	m := t.balancedSepPivot(seps, mmin, mmax)
	rid, rbuf := t.allocNode(kindBranch)
	if t.branch.Build(cfg, rbuf, seps[m+1:], seps[m].Ptr) != n-m-1 {
		return node.Sep{}, fmt.Errorf("%w: branch split: feasible right pivot failed to build", ErrCorrupt)
	}
	if wasSubBuf {
		node.SetSubtreeBuffered(rbuf, true)
	}
	// The promoted separator must carry its FULL key: decoded overflow
	// separators hold only the resident prefix, and every insertion
	// comparison above (Insert, MergedSeps via cmpOvf) treats the
	// incoming key as complete — a resident-only key of exactly T bytes
	// reads as a short key that every stored overflow separator
	// exceeds, misplacing the separator and misrouting the keys behind
	// it. materialize is the one authority on which form seps[m] is in:
	// a decoded median is resident, but the merge's INCOMING separator
	// is already full, and appending its tail again would manufacture a
	// garbage key that routes above every real one. One extent read per
	// resident-form overflow median.
	up := node.Sep{Ptr: rid}
	if seps[m].KeyExt != nil {
		ke := *seps[m].KeyExt
		up.KeyExt = &ke
	}
	full, err := t.materialize(node.Entry{Key: seps[m].Key, KeyExt: up.KeyExt})
	if err != nil {
		return node.Sep{}, err
	}
	up.Key = append([]byte(nil), full...)
	fit, err := t.rebuildBranch(id, page, seps[:m], p0, false)
	if err != nil {
		return node.Sep{}, err
	}
	if !fit {
		return node.Sep{}, fmt.Errorf("%w: feasible left pivot failed to build", ErrCorrupt)
	}
	if err := t.recomputeBranchBounds(rid, rbuf); err != nil {
		return node.Sep{}, err
	}
	return up, nil
}

// balancedSepPivot halves the separator key weight — the promoted
// median's index — within the feasible interval [mmin, mmax].
func (t *Tree) balancedSepPivot(seps []node.Sep, mmin, mmax int) int {
	ws := slices.Grow(t.weights[:0], len(seps))
	for i := range seps {
		ws = append(ws, len(seps[i].Key)+10)
	}
	t.weights = ws
	m := mmax
	if i := weightedMedian(ws); i >= 0 {
		m = i
	}
	return max(mmin, min(m, mmax))
}

// Delete removes key's entry, retiring the extents it unreferences.
// ok is false when the key is absent — nothing is shadowed then.
func (t *Tree) Delete(key []byte) (bool, error) {
	if err := t.writable(); err != nil {
		return false, err
	}
	if err := t.gate(); err != nil {
		return false, err
	}
	t.gen++
	t.wcValid = false // a delete may empty and unlink the cached leaf
	ok, err := t.del(key)
	return ok, t.poison(err)
}

func (t *Tree) del(key []byte) (bool, error) {
	if t.bb != nil {
		return t.delBuffered(key)
	}
	return t.delPlain(key)
}

func (t *Tree) finishDelPlain(path []level, leafBuf []byte, leafID node.UnitID, freed []node.ExtentRef) error {
	t.dirty = true
	t.rootMaxEpoch = 2
	if node.Count(leafBuf) == 0 {
		return t.retireFreedAndRemoveEmpty(path, leafID, freed)
	}
	t.retireFreed(freed)
	return t.checkTC()
}

func (t *Tree) retireFreedAndRemoveEmpty(path []level, leafID node.UnitID, freed []node.ExtentRef) error {
	ownDrop, err := t.promoteRetireTrack()
	if ownDrop {
		defer func() {
			t.dropSet.reset()
			t.dropRetired = nil
		}()
	}
	if err != nil {
		return err
	}
	t.retireFreed(freed)
	if err := t.checkTC(); err != nil {
		return err
	}
	return t.removeEmpty(path, leafID)
}

func (t *Tree) delPlain(key []byte) (bool, error) {
	if t.root == 0 {
		return false, nil
	}
	ownTrack := t.beginLazyRetireTrack()
	defer t.endLazyRetireTrack(ownTrack)
	if t.w != nil && t.rootMaxEpoch >= 2 {
		t.path = t.path[:0]
		id := t.root
		for depth := 0; ; depth++ {
			if depth > maxDepth {
				t.path = t.path[:0]
				return false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
			}
			var wb []byte
			if id != 0 {
				wb = t.w.Writable(id, t.runUnits)
			}
			if wb == nil {
				t.path = t.path[:0]
				found, err := t.containsFrom(id, depth, 2, key)
				if err != nil || !found {
					return false, err
				}
				break
			}
			isLeaf, ok := t.nodeKind(wb)
			if !ok {
				t.path = t.path[:0]
				return false, t.errForeignNode(id, node.TypeOf(wb))
			}
			if isLeaf {
				freed, found, err := t.leaf.Delete(&t.cfg, wb, &t.sc, key, t.tcFn)
				if err != nil {
					t.path = t.path[:0]
					return false, t.verdict(id, err)
				}
				if err := t.checkTC(); err != nil {
					t.path = t.path[:0]
					return false, err
				}
				if !found {
					t.path = t.path[:0]
					return false, nil
				}
				if err := t.finishDelPlain(t.path, wb, id, freed); err != nil {
					return false, err
				}
				return true, nil
			}
			idx, next, err := t.branch.DescendIdx(&t.cfg, wb, key, t.tcFn)
			if err != nil {
				t.path = t.path[:0]
				return false, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				t.path = t.path[:0]
				return false, err
			}
			t.path = append(t.path, level{id: id, idx: idx, buf: wb})
			id = next
		}
	} else {
		if err := t.checkRootFrameEpoch(); err != nil {
			return false, err
		}
		found, err := t.contains(key)
		if err != nil || !found {
			return false, err
		}
	}
	path, leafBuf, leafID, _, _, err := t.descendWrite(key)
	if err != nil {
		return false, err
	}
	freed, ok, err := t.leaf.Delete(&t.cfg, leafBuf, &t.sc, key, t.tcFn)
	if err != nil {
		return false, t.verdict(leafID, err)
	}
	if err := t.checkTC(); err != nil {
		return false, err
	}
	if !ok {
		return false, fmt.Errorf("%w: entry present on probe, absent on delete", ErrCorrupt)
	}
	if err := t.finishDelPlain(path, leafBuf, leafID, freed); err != nil {
		return false, err
	}
	return true, nil
}

// contains is the read-only presence probe deletes run before shadowing
// anything: an absent key must not smear copy-on-write garbage through
// the batch.
func (t *Tree) contains(key []byte) (bool, error) {
	return t.containsFrom(t.root, 0, t.rootMaxEpoch, key)
}

func (t *Tree) containsFrom(id node.UnitID, startDepth int, curEpoch uint8, key []byte) (bool, error) {
	for depth := startDepth; ; depth++ {
		if depth > maxDepth {
			return false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
		}
		if t.w != nil {
			var err error
			curEpoch, err = t.stepFrameEpoch(id, curEpoch)
			if err != nil {
				return false, err
			}
		}
		b, isLeaf, err := t.nodePage(id)
		if err != nil {
			return false, err
		}
		if isLeaf {
			if t.w != nil {
				t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
			}
			_, _, _, ok, err := t.leaf.Search(&t.cfg, b, key, &t.kb, t.tcFn)
			t.hasReadEpoch = false
			if err != nil {
				return false, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				return false, err
			}
			return ok, nil
		}
		if t.w != nil {
			t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
		}
		next, err := t.branch.Descend(&t.cfg, b, key, t.tcFn)
		t.hasReadEpoch = false
		if err != nil {
			return false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return false, err
		}
		id = next
	}
}

// removeEmpty unlinks an emptied child and recursively removes branches
// left without children. A unary root gives way to its sole child;
// non-root unary branches stay to preserve uniform leaf depth. An empty
// root resets the tree. The removed entries have already moved or been
// retired; only discarded separators' key extents need retiring here.
func (t *Tree) removeEmpty(path []level, emptyID node.UnitID) error {
	ownDrop, err := t.promoteRetireTrack()
	if ownDrop {
		defer func() {
			t.dropSet.reset()
			t.dropRetired = nil
		}()
	}
	if err != nil {
		return err
	}
	t.retireNode(emptyID)
	if err := t.checkTC(); err != nil {
		return err
	}
	li := len(path) - 1
	if li < 0 {
		t.structGen++
		t.root = 0
		t.rootMaxEpoch = 2
		return nil
	}
	lv := &path[li]
	if err := t.quiescentBranch(lv.buf, "branch collapse over"); err != nil {
		return err
	}
	seps, err := node.MergedSeps(&t.cfg, t.branch, lv.buf, &t.sc, nil, t.tcFn)
	if err != nil {
		return t.verdict(lv.id, err)
	}
	if err := t.checkTC(); err != nil {
		return err
	}
	if lv.idx == -1 {
		if len(seps) == 0 {
			// The branch's only child is gone: the branch goes too.
			// Retiring a branch invalidates any active drain frame holding it.
			t.structGen++
			return t.removeEmpty(path[:li], lv.id)
		}
		// The first separator's child becomes the below-first child; its
		// key is no longer stored anywhere. Rebuilding lv.buf in place
		// keeps lv.id and every ancestor separator interval valid (just
		// like a non-deep pushSep splice/rebuild), and deliver re-runs
		// DescendIdx on lv.buf per message.
		if seps[0].KeyExt != nil {
			t.retireKeyExtent(*seps[0].KeyExt)
			if err := t.checkTC(); err != nil {
				return err
			}
		}
		fit, err := t.rebuildBranch(lv.id, lv.buf, seps[1:], seps[0].Ptr, false)
		if err != nil {
			return err
		}
		if !fit {
			return fmt.Errorf("%w: separator subset failed to rebuild", ErrCorrupt)
		}
	} else {
		s := seps[lv.idx]
		if s.KeyExt != nil {
			t.retireKeyExtent(*s.KeyExt)
			if err := t.checkTC(); err != nil {
				return err
			}
		}
		copy(seps[lv.idx:], seps[lv.idx+1:])
		seps[len(seps)-1] = node.Sep{}
		rest := seps[:len(seps)-1]
		fit, err := t.rebuildBranch(lv.id, lv.buf, rest, t.branch.Ptr0(&t.cfg, lv.buf), false)
		if err != nil {
			return err
		}
		if !fit {
			return fmt.Errorf("%w: separator subset failed to rebuild", ErrCorrupt)
		}
	}
	if node.Count(lv.buf) == 0 && li == 0 {
		// A zero-separator ROOT chain is a unary hop the whole tree shares:
		// collapsing it shrinks every leaf's depth together. A non-root
		// zero-separator branch stays — collapsing one slot would leave
		// its leaves shallower than their cousins, violating the
		// uniform-depth invariant; the pass-through page is legal and
		// costs one hop until a wider retirement removes it.
		unwrapped, rootBuf, rootIsLeaf, err := t.collapseUnaryRoot()
		if err != nil {
			return err
		}
		if unwrapped && t.root != 0 && (t.dropRetired != nil || (t.shadowLogActive && len(t.shadowLog) > 0)) {
			if err := t.checkPromotedRootSurvivors(rootBuf, rootIsLeaf); err != nil {
				return err
			}
		}
	}
	return t.checkTC()
}

// collapseUnaryRoot unwraps any chain of zero-separator, buffer-empty root
// branches so uniform leaf depth is preserved while retiring each unwrapped
// unary wrapper. Any newly promoted committed root page is re-judged
// bypassing caches, structurally validated, and has its sidecar chain
// adopted before installation.
func (t *Tree) collapseUnaryRoot() (unwrapped bool, rootBuf []byte, rootIsLeaf bool, err error) {
	var collapsed [maxDepth + 2]node.UnitID
	curEpoch := t.rootMaxEpoch
	for collapse := 0; t.root != 0; collapse++ {
		if collapse > maxDepth {
			return unwrapped, nil, false, fmt.Errorf("%w: unary root collapse exceeded depth %d", ErrCorrupt, maxDepth)
		}
		if t.anyRetired(t.root, t.runUnits) {
			return unwrapped, nil, false, fmt.Errorf("%w: promoted page %d already retired", ErrCorrupt, t.root)
		}
		for i := 0; i < collapse; i++ {
			if t.framesOverlap(collapsed[i], t.root) {
				return unwrapped, nil, false, fmt.Errorf("%w: promoted page %d overlaps collapsed root %d", ErrCorrupt, t.root, collapsed[i])
			}
		}
		var b []byte
		var isLeaf bool
		if t.w != nil {
			hopEp, err := t.stepFrameEpoch(t.root, curEpoch)
			if err != nil {
				return unwrapped, nil, false, err
			}
			if wbuf := t.w.Writable(t.root, t.runUnits); wbuf != nil {
				var ok bool
				isLeaf, ok = t.nodeKind(wbuf)
				if !ok {
					return unwrapped, nil, false, t.errForeignNode(t.root, node.TypeOf(wbuf))
				}
				b = wbuf
			} else {
				curEpoch = hopEp
				b, isLeaf, err = t.judgedPage(t.root, 0)
				if err != nil {
					return unwrapped, nil, false, err
				}
				if isLeaf {
					err = t.leaf.Validate(&t.cfg, b)
				} else {
					err = t.validateBranch(b)
				}
				if err != nil {
					return unwrapped, nil, false, t.verdict(t.root, err)
				}
				if err := t.checkNodeFrameRefs(t.root, 0, b, isLeaf, hopEp); err != nil {
					return unwrapped, nil, false, err
				}
			}
		} else {
			b, isLeaf, err = t.judgedPage(t.root, 0)
			if err != nil {
				return unwrapped, nil, false, err
			}
			if isLeaf {
				err = t.leaf.Validate(&t.cfg, b)
			} else {
				err = t.validateBranch(b)
			}
			if err != nil {
				return unwrapped, nil, false, t.verdict(t.root, err)
			}
		}
		if !isLeaf && t.bb != nil {
			if err := t.adoptBranchChain(t.root, b, curEpoch); err != nil {
				return unwrapped, nil, false, err
			}
		}
		stop := isLeaf || node.Count(b) != 0
		if !stop {
			linked, msgs, err := t.bufferState(b)
			if err != nil {
				return unwrapped, nil, false, t.verdict(t.root, err)
			}
			stop = linked || msgs > 0
		}
		if stop {
			if unwrapped {
				t.rootMaxEpoch = curEpoch
			}
			return unwrapped, b, isLeaf, nil
		}
		next := t.branch.Ptr0(&t.cfg, b)
		if next == 0 {
			return unwrapped, nil, false, fmt.Errorf("%w: page %d: branch carries null ptr0", ErrCorrupt, t.root)
		}
		for i := 0; i < collapse; i++ {
			if t.framesOverlap(collapsed[i], next) {
				return unwrapped, nil, false, fmt.Errorf("%w: promoted page %d overlaps collapsed root %d", ErrCorrupt, next, collapsed[i])
			}
		}
		if t.framesOverlap(t.root, next) {
			return unwrapped, nil, false, fmt.Errorf("%w: promoted page %d overlaps collapsed root %d", ErrCorrupt, next, t.root)
		}
		collapsed[collapse] = t.root
		t.structGen++
		t.retireNode(t.root)
		if err := t.checkTC(); err != nil {
			return unwrapped, nil, false, err
		}
		t.root = next
		unwrapped = true
	}
	if unwrapped {
		t.rootMaxEpoch = 2
	}
	return unwrapped, nil, false, nil
}

// retireKeyExtent retires a key extent's run given its reference — the
// stored Len is the full key length; the extent holds the bytes past
// the resident cut.
func (t *Tree) retireKeyExtent(ke node.KeyExtentRef) {
	tail, ok := t.keyExtContent(ke)
	if !ok {
		if t.hasRetireEpoch && t.w != nil && t.w.MaxAllocEpoch(ke.Page, 1) > t.retireMaxEpoch {
			t.refuseRun(ke.Page, 0, t.verdict(ke.Page, errCommittedRefsWritable))
			return
		}
		// The run's length is unknowable from a reference the format
		// refuses: no units named.
		t.refuseRun(ke.Page, 0, fmt.Errorf("%w: key extent %d: length %d at or below the inline threshold", ErrCorrupt, ke.Page, ke.Len))
		return
	}
	t.retireExtent(node.ExtentRef{Page: ke.Page, Len: tail})
}
