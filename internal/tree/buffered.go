package tree

import (
	"context"
	"fmt"

	"github.com/greatliontech/pando/internal/node"
)

// The buffered (B-epsilon) write and read paths. Writes enter the root
// branch's message buffer and cascade downward in drains: a full buffer
// empties into its children in one batch — messages for buffered
// children append into their buffers, messages for leaves apply through
// the ordinary upsert machinery. Reads consult buffers along the
// descent, newest level first; within a node the in-page run is newer
// than the sidecar run, and within a run the last message for a key is
// newest.
//
// The load-bearing ordering invariant: for one key, position IS age —
// a message at a higher level is newer than any message or entry below
// it. Every path here preserves it: drains move messages exactly one
// level down in run order; delivery re-injects undelivered residue at
// the root only after structural changes, which is order-safe because
// the residue is strictly newer than everything already delivered for
// its key (same key means same routing, so their order within the run
// was age order); and direct-to-leaf applies happen only on a path
// whose every buffer has just been drained.
//
// Buffers along the ACTIVE drain path are empty by construction (a
// node's buffer is reset before its delivery begins, and delivery never
// appends upward), which is what makes separator splices legal
// mid-drain: InsertSep on a buffered page requires an empty
// buffer. The rebuild fallback guards this invariant explicitly — a
// rebuild of a message-carrying page would silently discard writes.
//
// When SpillDepth permits, a full in-page run can spill into a
// sidecar. The first link needs an empty window, so the spill replays
// the run into a staged branch with the link already in place.

// Message op vocabulary — the tree tier's, opaque to the node layer.
const (
	opPut byte = 1
	opDel byte = 2
)

// getBuffered is Get over a buffered tree: buffers along the descent
// answer before the leaf does. A put message's value is served borrowed
// from the branch page — the same lifetime contract as a leaf value.
// Quiescent roots and quiescent subtrees (flagSubtreeBuffered == 0) hand
// off directly to the canonical plain descent (getPlainFrom).
func (t *Tree) getBuffered(key []byte) (val []byte, ok bool, err error) {
	id := t.root
	curEpoch := t.rootMaxEpoch
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return nil, false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
		}
		if t.w != nil {
			curEpoch, err = t.stepFrameEpoch(id, curEpoch)
			if err != nil {
				return nil, false, err
			}
		}
		b, isLeaf, err := t.nodePage(id)
		if err != nil {
			return nil, false, err
		}
		if depth == 0 {
			q := isLeaf || !node.SubtreeBuffered(b)
			if !isLeaf && q {
				if err := t.verifyQuiescentBranch(id, b); err != nil {
					return nil, false, err
				}
			}
			if t.w == nil {
				t.quiescentGen, t.quiescent = t.gen, q
			}
			if q {
				return t.getPlainFrom(id, b, isLeaf, 0, curEpoch, key, t.w == nil)
			}
		} else if isLeaf || !node.SubtreeBuffered(b) {
			if !isLeaf {
				if err := t.verifyQuiescentBranch(id, b); err != nil {
					return nil, false, err
				}
			}
			return t.getPlainFrom(id, b, isLeaf, depth, curEpoch, key, false)
		}
		m, found, err := t.bb.BufferRead(&t.cfg, b, key)
		if err != nil {
			return nil, false, t.verdict(id, err)
		}
		sid, has, err := t.bb.Sidecar(&t.cfg, b)
		if err != nil {
			return nil, false, t.verdict(id, err)
		}
		if has && sid == 0 {
			return nil, false, t.verdict(id, errSidecarUnitZero())
		}
		if found {
			if has {
				if _, err := t.checkChainHop(id, sid, 0, nil); err != nil {
					return nil, false, err
				}
				if t.w != nil {
					if _, err := t.stepFrameEpoch(sid, curEpoch); err != nil {
						return nil, false, err
					}
				}
			}
			return resolveMsg(m)
		}
		if has {
			// The chain is newest-first from the head: the first hit is
			// the newest buffered version below the in-page run.
			sink := t.getChainSink
			if sink == nil {
				sink = t.onGetChainPage
			}
			t.getKey = key
			t.getFound = false
			t.getErr = nil
			werr := t.walkChain(sid, chainHooks{
				owner:           id,
				checkEpoch:      t.w != nil,
				parentEpoch:     curEpoch,
				page:            sink,
				checkNextOnStop: true,
			})
			t.getKey = nil
			gerr := t.getErr
			t.getErr = nil
			found := t.getFound
			t.getFound = false
			gm := t.getMsg
			t.getMsg = node.Msg{}
			if gerr != nil {
				return nil, false, gerr
			}
			if werr != nil {
				return nil, false, werr
			}
			if found {
				return resolveMsg(gm)
			}
		}
		if t.w != nil {
			t.hasReadEpoch, t.readMaxEpoch = curEpoch < 2, curEpoch
		}
		next, err := t.branch.Descend(&t.cfg, b, key, t.tcFn)
		t.hasReadEpoch = false
		if err != nil {
			return nil, false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return nil, false, err
		}
		id = next
	}
}

// sidecarPage fetches a linked sidecar page through the typed read and
// verifies its 12-byte reserved-zero header (REQ-format-page-header).
func (t *Tree) sidecarPage(id node.UnitID) ([]byte, error) {
	b, err := t.typedPage(id, node.PageBufferSidecar)
	if err != nil {
		return nil, err
	}
	if !node.SidecarHeaderOK(b) {
		return nil, fmt.Errorf("%w: page %d sidecar carries non-zero reserved header bytes", ErrCorrupt, id)
	}
	return b, nil
}

func (t *Tree) sidecarPageTrack(id node.UnitID) ([]byte, bool, error) {
	b, fresh, err := t.frameTrack(id, t.runUnits)
	if err != nil {
		return nil, false, err
	}
	if node.TypeOf(b) != node.PageBufferSidecar {
		return nil, false, fmt.Errorf("%w: page %d type %#x, want %#x", ErrCorrupt, id, node.TypeOf(b), node.PageBufferSidecar)
	}
	if !node.SidecarHeaderOK(b) {
		return nil, false, fmt.Errorf("%w: page %d sidecar carries non-zero reserved header bytes", ErrCorrupt, id)
	}
	return b, fresh, nil
}

// validateMsg enforces the tree-tier message contract
// (REQ-format-message-encoding): Op = 0x01 (Put) or Op = 0x02 (Delete)
// with VLen == 0. Cold formatting lives out of line so validateMsg
// inlines into two scalar comparisons on every hot message probe.
func validateMsg(m node.Msg) error {
	if m.Op == opPut || (m.Op == opDel && len(m.Val) == 0) {
		return nil
	}
	return invalidMsgErr(m)
}

func invalidMsgErr(m node.Msg) error {
	if m.Op == opDel {
		return fmt.Errorf("%w: buffered delete message carries %d-byte value", ErrCorrupt, len(m.Val))
	}
	return fmt.Errorf("%w: buffered message carries unknown op %#x", ErrCorrupt, m.Op)
}

// validateBranch validates a branch frame's layout structure and, for
// buffered branches, every in-page buffered message's tree-tier op/value
// invariants in a single pass.
func (t *Tree) validateBranch(page []byte) error {
	if t.bb != nil {
		return t.bb.ValidateMessages(&t.cfg, page, validateMsg)
	}
	return t.branch.Validate(&t.cfg, page)
}

// validateSidecar validates a sidecar frame's layout structure and every
// buffered message's tree-tier op/value invariants in a single pass.
func (t *Tree) validateSidecar(side []byte) error {
	return node.ValidateSidecarMessages(&t.cfg, side, validateMsg)
}

// resolveMsg turns the newest message for a key into Get's answer.
func resolveMsg(m node.Msg) ([]byte, bool, error) {
	if err := validateMsg(m); err != nil {
		return nil, false, err
	}
	if m.Op == opPut {
		return m.Val, true, nil
	}
	return nil, false, nil
}

func (t *Tree) stageTopMsg(m *node.Msg) {
	m.Key, m.Val = t.stagePair(m.Key, m.Val)
}

// putBuffered enqueues a put at the root buffer. A leaf-only tree has
// no buffer to enter and applies directly onto the writable leaf root
// (its first split builds a buffered branch root, and subsequent writes
// buffer).
func (t *Tree) putBuffered(key, val []byte) error {
	if t.root == 0 {
		return t.putPlain(key, val)
	}
	return t.enqueueRootTop(node.Msg{Op: opPut, Key: key, Val: val}, true)
}

// delBuffered reports presence through the buffers (a read), then
// enqueues the delete message.
func (t *Tree) delBuffered(key []byte) (bool, error) {
	if t.root == 0 {
		return false, nil
	}
	_, present, err := t.getBuffered(key)
	if err != nil || !present {
		return false, err
	}
	return true, t.enqueueRootTop(node.Msg{Op: opDel, Key: key}, true)
}

// enqueueRoot retries the triggering message iteratively. A retry
// requires a structural change during delivery: at least one older
// message reached a leaf and was consumed. The finite pending work,
// not the height or fanout, bounds the number of such changes.
func (t *Tree) enqueueRoot(m node.Msg) error {
	return t.enqueueRootTop(m, false)
}

func (t *Tree) enqueueRootTop(m node.Msg, callerBorrowed bool) error {
	ownTrack := t.beginLazyRetireTrack()
	defer t.endLazyRetireTrack(ownTrack)
	staged := !callerBorrowed
	for {
		// Drain-applied deletes can collapse the tree to a single
		// leaf or remove the last leaf before this message lands.
		if t.root == 0 {
			t.dirty = true
			t.rootMaxEpoch = 2
			if err := t.applyMsgPlain(m); err != nil {
				return err
			}
			return t.checkTC()
		}
		origRoot := t.root
		id, buf, isLeaf, err := t.writableChild(origRoot, t.rootMaxEpoch)
		if err != nil {
			return err
		}
		t.root = id
		t.dirty = true
		t.rootMaxEpoch = 2
		if isLeaf {
			if !staged && id == origRoot {
				t.stageTopMsg(&m)
				staged = true
			}
			if err := t.applyMsgAtLeaf(nil, id, buf, m); err != nil {
				return err
			}
			return t.checkTC()
		}
		snap := t.structGen
		retry, err := t.enqueueWithStage(nil, id, buf, &m, &staged)
		if err != nil {
			return err
		}
		if !retry {
			return t.checkTC()
		}
		if snap == t.structGen {
			return fmt.Errorf("%w: drain retry without structural progress", ErrCorrupt)
		}
	}
}

// markPathSubtreeBuffered sets the conservative subtree-buffered bit on
// every buffered branch ancestor in path.
func markPathSubtreeBuffered(path []level) {
	for i := range path {
		node.SetSubtreeBuffered(path[i].buf, true)
	}
}

// enqueue places m in the buffer of the branch at (id, buf), draining
// it first when full; path holds the branch's ancestors (top-down).
// A retry leaves m undelivered: routing changed during the drain.
func (t *Tree) enqueue(path []level, id node.UnitID, buf []byte, m node.Msg) (retry bool, err error) {
	staged := true
	return t.enqueueWithStage(path, id, buf, &m, &staged)
}

func (t *Tree) enqueueWithStage(path []level, id node.UnitID, buf []byte, mp *node.Msg, staged *bool) (retry bool, err error) {
	if len(path) >= maxDepth {
		return false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
	}
	if ok, err := t.bb.AppendMessage(&t.cfg, buf, *mp); err != nil {
		return false, t.verdict(id, err)
	} else if ok {
		markPathSubtreeBuffered(path)
		// No ancestor widening: the node-tier append widened THIS
		// page's suffix bounds, and every ancestor already widened when
		// the message passed through it (all messages enter at the root
		// and only ever move down the path whose bounds they walked;
		// bounds never narrow in place, and the rebuild sites recompute
		// only over empty buffers by the drain discipline).
		return false, nil
	}
	chainAdopted := false
	if t.cfg.SpillDepth > 0 {
		var ok bool
		ok, chainAdopted, err = t.spillAdopt(id, buf, *mp)
		if err != nil || ok {
			if err == nil {
				markPathSubtreeBuffered(path)
			}
			return false, err
		}
		// The sidecar cannot absorb more: a drain is forced.
	}
	if !*staged {
		t.stageTopMsg(mp)
		*staged = true
	}
	if cap(path) == 0 {
		pb := t.pushEnqueuePath()
		defer t.popEnqueuePath(pb)
		path = pb[:0]
	}
	m := *mp
	if t.cfg.DrainFullest && !chainAdopted {
		// The fullest-band variant runs only sidecar-free: a
		// sidecar-extended buffer can hold several windows of content,
		// and parking a kept remainder anywhere but this page (the
		// root, say) would position old messages as newest — with a
		// sidecar linked the forced drain is full. Sidecar-free, the
		// kept run usually re-fits the freed window; when in-place
		// separator splices shrank it, drainFullest delivers the kept
		// run down instead (see its fallback).
		if _, has, err := t.bb.Sidecar(&t.cfg, buf); err != nil {
			return false, t.verdict(id, err)
		} else if !has {
			deep, err := t.drainFullest(path, id, buf)
			if err != nil || deep {
				return deep, err
			}
			if ok, err := t.bb.AppendMessage(&t.cfg, buf, m); err != nil {
				return false, t.verdict(id, err)
			} else if ok {
				markPathSubtreeBuffered(path)
				return false, nil
			}
			// The fullest band alone freed too little; fall through
			// to a full drain of the kept remainder.
		}
	}
	deep, err := t.drainWithChain(path, id, buf, chainAdopted)
	if err != nil || deep {
		return deep, err
	}
	if ok, err := t.bb.AppendMessage(&t.cfg, buf, m); err != nil {
		return false, t.verdict(id, err)
	} else if ok {
		markPathSubtreeBuffered(path)
		return false, nil
	}
	// The message alone does not fit an empty buffer: apply it directly
	// below this (just-drained) branch, draining the rest of its path.
	return t.applyOversized(path, id, buf, m)
}

// spillAdopt tries the existing head before adding a new one. Stage each
// prospective head until the spill succeeds: a refusal leaves the
// original branch and chain intact for the caller's drain.
func (t *Tree) spillAdopt(id node.UnitID, buf []byte, m node.Msg) (ok, chainAdopted bool, err error) {
	sid, has, err := t.bb.Sidecar(&t.cfg, buf)
	if err != nil {
		return false, false, t.verdict(id, err)
	}
	if has {
		return t.spillHeadAdopt(id, buf, sid, m)
	}
	side := node.StagingPage(&t.cfg, &t.sc)
	node.InitSidecar(&t.cfg, side)
	ok, err = t.bb.ArmSidecar(&t.cfg, buf, side, 0, &t.sc, m)
	if err != nil {
		return false, false, t.verdict(id, err)
	}
	if !ok {
		return false, false, nil
	}
	if err := t.installHead(id, buf, side); err != nil {
		return false, false, err
	}
	return true, false, nil
}

// spillHeadAdopt tries the existing head, then a prepend within the bound.
// A cold or savepoint-frozen head is merged on a reverified private
// copy: a refused spill must leave the original page linked, not
// allocate a shadow just to prepend or drain, while preserving the
// verified chain pages in scratch so an immediate forced drain does not
// re-read or re-hash the chain.
func (t *Tree) spillHeadAdopt(id node.UnitID, buf []byte, sid node.UnitID, m node.Msg) (ok, chainAdopted bool, err error) {
	if side := t.w.Writable(sid, t.runUnits); side != nil {
		ok, err = t.bb.SpillMessage(&t.cfg, buf, side, &t.sc, m)
		if err != nil {
			return false, false, t.verdict(id, err)
		}
		if ok {
			return true, false, nil
		}
		pages, err := t.adoptChainWalk(id, sid, nil, 2, true, nil)
		if err != nil {
			return false, false, err
		}
		if len(pages) >= t.cfg.SpillDepth {
			return false, true, nil
		}
		return t.prependFreshSidecar(id, buf, sid, m, true)
	}
	// Replacing the head adopts its tail and retires the original.
	// A back-link would leave that retired frame reachable.
	pages, err := t.adoptChainWalk(id, sid, nil, 2, true, nil)
	if err != nil {
		return false, false, err
	}
	can, err := t.bb.CanSpill(&t.cfg, buf, t.chainScratch[0].Buf, m)
	if err != nil {
		return false, false, t.verdict(id, err)
	}
	if can {
		side := node.StagingPage(&t.cfg, &t.sc)
		copy(side, t.chainScratch[0].Buf)
		ok, err = t.bb.SpillMessage(&t.cfg, buf, side, &t.sc, m)
		if err != nil {
			return false, false, t.verdict(id, err)
		}
		if ok {
			if err := t.installHead(id, buf, side); err != nil {
				return false, false, err
			}
			t.retireNode(sid)
			if err := t.checkTC(); err != nil {
				return false, false, err
			}
			return true, false, nil
		}
	}
	if len(pages) >= t.cfg.SpillDepth {
		return false, true, nil
	}
	return t.prependFreshSidecar(id, buf, sid, m, true)
}

func (t *Tree) prependFreshSidecar(id node.UnitID, buf []byte, sid node.UnitID, m node.Msg, chainAdopted bool) (bool, bool, error) {
	fresh := node.StagingPage(&t.cfg, &t.sc)
	node.InitSidecar(&t.cfg, fresh)
	if !node.SetSidecarNext(fresh, sid) {
		return false, false, fmt.Errorf("%w: fresh sidecar refused its chain link", ErrCorrupt)
	}
	if ok, err := t.bb.SpillMessage(&t.cfg, buf, fresh, &t.sc, m); err != nil {
		return false, false, t.verdict(id, err)
	} else if !ok {
		return false, chainAdopted, nil
	}
	err := t.installHead(id, buf, fresh)
	return err == nil, false, err
}

// installHead publishes a staged replacement or extension after it fits.
func (t *Tree) installHead(id node.UnitID, buf, side []byte) error {
	nid, dst := t.allocNode(kindSidecar)
	if dst == nil {
		return fmt.Errorf("%w: sidecar allocation failed", ErrCorrupt)
	}
	copy(dst, side)
	if ok, err := t.bb.RelinkSidecar(&t.cfg, buf, nid); err != nil {
		return t.verdict(id, err)
	} else if !ok {
		return fmt.Errorf("%w: relink of sidecar %d on an unlinked page", ErrCorrupt, nid)
	}
	return nil
}

// Why chains rather than denser leaves: leaf density cannot
// materially reduce leaf-COW count under scattered small writes — at
// thousands of leaves a batch touches ~one leaf per entry at any
// plausible density — so the write volume follows buffer capacity
// over fanout (each drain delivers capacity/fanout entries per leaf
// visit), and capacity is what a spill chain multiplies. Encoding
// alone cannot raise capacity past the gap the fanout leaves in a
// shared page; extra spill pages can.

func (t *Tree) onChainPage(sid node.UnitID, sb []byte) bool {
	t.chainScratch = append(t.chainScratch, node.ChainPage{ID: sid, Buf: sb})
	return true
}

func (t *Tree) onGetChainPage(sid node.UnitID, sb []byte) bool {
	m, found, err := node.SidecarRead(&t.cfg, sb, t.getKey)
	if err != nil {
		t.getErr = t.verdict(sid, err)
		return false
	}
	if found {
		t.getMsg = m
		t.getFound = true
		return false
	}
	return true
}

// chain resolves the sidecar chain from its head id, newest-first,
// each page borrowed from the mapping — a reader's chain backed by
// t.chainScratch.
func (t *Tree) chain(owner, head node.UnitID) ([]node.ChainPage, error) {
	parentEpoch := uint8(2)
	if t.w != nil && owner != 0 {
		parentEpoch = t.w.MaxAllocEpoch(owner, t.runUnits)
	}
	return t.chainEpoch(owner, head, parentEpoch)
}

func (t *Tree) chainEpoch(owner, head node.UnitID, parentEpoch uint8) ([]node.ChainPage, error) {
	t.chainScratch = t.chainScratch[:0]
	sink := t.chainSink
	if sink == nil {
		sink = t.onChainPage
	}
	err := t.walkChain(head, chainHooks{
		owner:       owner,
		checkEpoch:  t.w != nil,
		parentEpoch: parentEpoch,
		page:        sink,
	})
	return t.chainScratch, err
}

// Two frames in the same tree have the same size, in allocation units.
func (t *Tree) framesOverlap(a, b node.UnitID) bool {
	return max(a, b)-min(a, b) < node.UnitID(t.runUnits)
}

// adoptBranchChain validates a branch's linked sidecar chain before
// shadowing the branch or promoting it to root.
func (t *Tree) adoptBranchChain(owner node.UnitID, branch []byte, parentEpoch uint8) error {
	head, has, err := t.bb.Sidecar(&t.cfg, branch)
	if err != nil {
		return t.verdict(owner, err)
	}
	if !has {
		return nil
	}
	if head == 0 {
		return t.verdict(owner, errSidecarUnitZero())
	}
	_, err = t.adoptChain(owner, head, nil, parentEpoch)
	return err
}

// adoptChain is the single canonical writer helper for adopting or
// retiring a sidecar chain: it enforces SpillDepth, optional owner
// disjointness, pairwise sidecar disjointness, monotonic allocation
// epochs, and retirement-set disjointness across the entire chain.
// Batch-writable sidecars are header-checked directly without
// re-copying or re-walking their run, whereas committed or
// savepoint-frozen inherited sidecars are copied, re-judged bypassing
// caches (REQ-core-corruption-verdict), and structurally validated.
// When dst is non-nil, the head sidecar's image is copied into dst.
func (t *Tree) adoptChain(owner, head node.UnitID, dst []byte, parentEpoch uint8) ([]node.UnitID, error) {
	return t.adoptChainWalk(owner, head, dst, parentEpoch, false, nil)
}

func (t *Tree) adoptChainWalk(owner, head node.UnitID, dst []byte, parentEpoch uint8, keepPages bool, onPage func(sid node.UnitID, sb []byte) error) ([]node.UnitID, error) {
	if head == 0 {
		return nil, errSidecarUnitZero()
	}
	t.scDirty = true
	t.judgedIDs = t.judgedIDs[:0]
	if keepPages {
		t.chainScratch = t.chainScratch[:0]
	}
	curEpoch := parentEpoch
	if t.w != nil && owner != 0 {
		var ownerEp uint8
		if t.w.Writable(owner, t.runUnits) != nil {
			ownerEp = 2
		} else {
			ownerEp = t.w.MaxAllocEpoch(owner, t.runUnits)
		}
		if ownerEp < curEpoch {
			curEpoch = ownerEp
		}
	}
	for sid, walked := head, 0; sid != 0; walked++ {
		if owner != 0 && t.framesOverlap(owner, sid) {
			return nil, fmt.Errorf("%w: sidecar %d overlaps branch %d", ErrCorrupt, sid, owner)
		}
		for _, prev := range t.judgedIDs {
			if t.framesOverlap(prev, sid) {
				return nil, fmt.Errorf("%w: sidecar %d overlaps sidecar %d", ErrCorrupt, sid, prev)
			}
		}
		if walked >= t.cfg.SpillDepth {
			return nil, fmt.Errorf("%w: sidecar chain at %d exceeds depth %d", ErrCorrupt, head, t.cfg.SpillDepth)
		}
		if t.anyRetired(sid, t.runUnits) {
			return nil, fmt.Errorf("%w: inherited sidecar %d already retired", ErrCorrupt, sid)
		}
		var sb []byte
		if t.w != nil {
			hopEp := t.w.MaxAllocEpoch(sid, t.runUnits)
			if hopEp > curEpoch {
				return nil, t.verdict(sid, errCommittedRefsWritable)
			}
			if wbuf := t.w.Writable(sid, t.runUnits); wbuf != nil {
				if node.TypeOf(wbuf) != node.PageBufferSidecar {
					return nil, fmt.Errorf("%w: page %d type %#x, want %#x", ErrCorrupt, sid, node.TypeOf(wbuf), node.PageBufferSidecar)
				}
				if !node.SidecarHeaderOK(wbuf) {
					return nil, fmt.Errorf("%w: page %d sidecar carries non-zero reserved header bytes", ErrCorrupt, sid)
				}
				sb = wbuf
			} else if hopEp == 2 {
				return nil, t.verdict(sid, errCommittedRefsWritable)
			} else {
				curEpoch = hopEp
				var err error
				if keepPages {
					sb, err = t.judgedSidecarAt(sid, walked)
				} else {
					sb, err = t.judgedSidecar(sid)
				}
				if err != nil {
					return nil, err
				}
				if err := t.validateSidecar(sb); err != nil {
					return nil, t.verdict(sid, err)
				}
			}
		} else {
			var err error
			if keepPages {
				sb, err = t.judgedSidecarAt(sid, walked)
			} else {
				sb, err = t.judgedSidecar(sid)
			}
			if err != nil {
				return nil, err
			}
			if err := t.validateSidecar(sb); err != nil {
				return nil, t.verdict(sid, err)
			}
		}
		if dst != nil && walked == 0 {
			copy(dst, sb)
		}
		if keepPages {
			t.chainScratch = append(t.chainScratch, node.ChainPage{ID: sid, Buf: sb})
		}
		if onPage != nil {
			if err := onPage(sid, sb); err != nil {
				return nil, err
			}
		}
		t.judgedIDs = append(t.judgedIDs, sid)
		sid = node.SidecarNext(sb)
	}
	return t.judgedIDs, nil
}

// chainHooks shapes one walk of a sidecar chain (walkChain): the
// reader's, the retiring walk's and the structural visit's are the
// one walk with different hooks.
type chainHooks struct {
	// owner, when non-zero, names the branch frame linking this chain
	// so any sidecar overlapping owner's unit run is rejected.
	owner node.UnitID
	// judge copies and judges each frame before its link is read;
	// page then sees the copy (judgedSidecar's scratch, valid until
	// the next page).
	judge bool
	// trackVerified uses FrameTrackVerified on unencrypted walks so page
	// knows whether this exact read computed and passed the trailing
	// XXH3-64 frame digest cold without a separate pre-probe race.
	trackVerified bool
	// checkEpoch enforces non-increasing batch allocation epochs
	// starting at parentEpoch across every sidecar hop.
	checkEpoch  bool
	parentEpoch uint8
	// checkNextOnStop validates the stopped page's SidecarNext link
	// against SpillDepth and frame overlap when page returns false on
	// an early hit.
	checkNextOnStop bool
	// visit sees each page id before its page is read, the read's
	// outcome notwithstanding. Nil: no hook.
	visit func(sid node.UnitID)
	// page sees each page read; false ends the chain there, nothing
	// past it reached.
	page func(sid node.UnitID, sb []byte) bool
	// unreadable decides a page whose read failed — the head named at
	// unit 0 and a page past SpillDepth included: true ends the chain
	// there and the walk returns nil; false, or a nil hook, returns the
	// error.
	unreadable func(sid node.UnitID, err error) bool
	// malformed, when set, decides an overlapping or cyclic chain link
	// in place of unreadable (nil falls back to unreadable).
	malformed func(sid node.UnitID, err error) bool
	// ctx, when non-nil, cancels the chain walk before reading the next
	// sidecar page and returns ctx.Err() directly.
	ctx context.Context
}

func errSidecarUnitZero() error {
	return fmt.Errorf("%w: sidecar chain linked at unit 0", ErrCorrupt)
}

func (t *Tree) checkChainHop(owner, id node.UnitID, walked int, seen []node.UnitID) (malformed bool, err error) {
	if owner != 0 && t.framesOverlap(owner, id) {
		if id == owner {
			return true, fmt.Errorf("%w: page %d reached twice: sidecar overlaps branch %d", ErrCorrupt, id, owner)
		}
		return true, fmt.Errorf("%w: sidecar %d overlaps branch %d", ErrCorrupt, id, owner)
	}
	for _, prev := range seen {
		if t.framesOverlap(prev, id) {
			if id == prev {
				return true, fmt.Errorf("%w: sidecar page %d reached twice: overlaps sidecar %d", ErrCorrupt, id, prev)
			}
			return true, fmt.Errorf("%w: sidecar %d overlaps sidecar %d", ErrCorrupt, id, prev)
		}
	}
	if walked >= t.cfg.SpillDepth {
		return false, fmt.Errorf("%w: sidecar chain exceeds depth %d", ErrCorrupt, t.cfg.SpillDepth)
	}
	return false, nil
}

// walkChain follows the chain from head, newest-first, enforcing
// SpillDepth and pairwise/owner frame disjointness, through the hooks.
func (t *Tree) walkChain(head node.UnitID, h chainHooks) error {
	if h.ctx != nil {
		if err := h.ctx.Err(); err != nil {
			return err
		}
	}
	if head == 0 {
		// A linked chain always has a head: the sidecar flag with no
		// page behind it is a malformed branch, refused like any other
		// corrupt chain — never read as an empty chain.
		err := errSidecarUnitZero()
		if h.unreadable != nil && h.unreadable(head, err) {
			return nil
		}
		return err
	}
	reportMalformed := func(id node.UnitID, err error) error {
		decide := h.malformed
		if decide == nil {
			decide = h.unreadable
		}
		if decide != nil && decide(id, err) {
			return nil
		}
		return err
	}
	t.scDirty = true
	walkBase := len(t.walkIDs)
	sbufSlot := t.sbufTop
	if h.judge {
		t.sbufTop = sbufSlot + 1
	}
	defer func() {
		t.walkIDs = t.walkIDs[:walkBase]
		t.sbufTop = sbufSlot
	}()
	curEpoch := h.parentEpoch
	for sid, walked := head, 0; sid != 0; walked++ {
		if h.ctx != nil {
			if err := h.ctx.Err(); err != nil {
				return err
			}
		}
		if mal, err := t.checkChainHop(h.owner, sid, walked, t.walkIDs[walkBase:]); err != nil {
			if mal {
				return reportMalformed(sid, err)
			}
			if h.unreadable != nil && h.unreadable(sid, err) {
				return nil
			}
			return err
		}
		if h.checkEpoch && t.w != nil {
			hopEp, err := t.stepFrameEpoch(sid, curEpoch)
			if err != nil {
				if h.unreadable != nil && h.unreadable(sid, err) {
					return nil
				}
				return err
			}
			curEpoch = hopEp
		}
		if h.visit != nil {
			h.visit(sid)
		}
		var sb []byte
		var err error
		fresh := false
		if h.judge {
			if sbufSlot == 0 {
				sb, err = t.judgedSidecar(sid)
			} else {
				sb, err = t.judgedSidecarAt(sid, sbufSlot-1)
			}
		} else if h.trackVerified && !t.cfg.Encrypted {
			sb, fresh, err = t.sidecarPageTrack(sid)
		} else {
			sb, err = t.sidecarPage(sid)
		}
		if err != nil {
			if h.unreadable != nil && h.unreadable(sid, err) {
				return nil
			}
			return err
		}
		t.walkIDs = append(t.walkIDs, sid)
		prevJV := t.justVerified
		t.justVerified = fresh
		keepGoing := h.page == nil || h.page(sid, sb)
		t.justVerified = prevJV
		if !keepGoing {
			if h.checkNextOnStop {
				if next := node.SidecarNext(sb); next != 0 {
					if _, err := t.checkChainHop(h.owner, next, walked+1, t.walkIDs[walkBase:]); err != nil {
						return err
					}
					if h.checkEpoch && t.w != nil {
						if _, err := t.stepFrameEpoch(next, curEpoch); err != nil {
							return err
						}
					}
				}
			}
			return nil
		}
		sid = node.SidecarNext(sb)
	}
	return nil
}

// retireChain retires every page of the sidecar chain at head — the
// drain's disposal: a drain that retires only the head leaks the tail
// from reclamation (REQ-core-reclaim-safety's walk completeness), and
// one that retires by a link it has not judged frees another tree's
// page on a rotted link.
func (t *Tree) retireChain(owner, head node.UnitID) error {
	return t.retireChainEpoch(owner, head, 2)
}

func (t *Tree) retireChainEpoch(owner, head node.UnitID, parentEpoch uint8) error {
	pages, err := t.adoptChain(owner, head, nil, parentEpoch)
	if err != nil {
		return err
	}
	for _, p := range pages {
		t.retireNode(p)
	}
	return t.checkTC()
}

// drain empties the branch's buffer into its children: messages for
// buffered children append into their buffers (recursively draining
// them when full), messages for leaves apply through the ordinary
// upsert machinery. deep reports a structural change (branch split,
// root growth, branch collapse) that invalidates routing through held
// pages — the caller re-enters undelivered residue at the root.
func (t *Tree) drain(path []level, id node.UnitID, buf []byte) (deep bool, err error) {
	return t.drainWithChain(path, id, buf, false)
}

func (t *Tree) drainWithChain(path []level, id node.UnitID, buf []byte, chainAdopted bool) (deep bool, err error) {
	df := t.pushDrain()
	defer t.popDrain(df)
	msgs, err := df.collectAndReset(t, id, buf, chainAdopted)
	if err != nil {
		return false, err
	}
	deep, allLeaves, err := t.deliver(path, id, buf, msgs, nil)
	if err == nil && !deep && allLeaves {
		// Uniform leaf depth guarantees every child of this branch is a leaf:
		// with an empty in-page buffer and no sidecar, the entire subtree is quiescent.
		node.SetSubtreeBuffered(buf, false)
	}
	return deep, err
}

// resetBuffer empties the branch's buffer bookkeeping and retires the
// sidecar chain it had.
func (t *Tree) resetBuffer(id node.UnitID, buf []byte) error {
	sid, had, err := t.bb.ResetBuffer(&t.cfg, buf)
	if err != nil {
		return t.verdict(id, err)
	}
	if had {
		return t.retireChain(id, sid)
	}
	return nil
}

// drainFullest empties only the fullest child band (callers invoke it
// only sidecar-free — see enqueue): the run is
// partitioned by routing (equal keys route identically, so bands are
// contiguous and key-disjoint), the band with the most bytes delivers,
// and the rest re-appends — the buffer stays warm and the write burst
// stays one child wide. The kept run usually re-fits the freed window;
// in-place separator splices during band delivery can shrink it, and
// the fallback then delivers the whole kept run one level down. On a
// structural change during delivery the keepers re-enter at the root
// with the undelivered tail (their keys are disjoint from the
// delivered band's, so per-key order is untouched).
func (t *Tree) drainFullest(path []level, id node.UnitID, buf []byte) (deep bool, err error) {
	df := t.pushDrain()
	defer t.popDrain(df)
	msgs, err := df.collectAll(t, id, buf)
	if err != nil {
		return false, err
	}
	// Band selection routes against the pre-delivery page; delivery
	// re-routes per message, so a stale pick costs only optimality.
	lo, hi := 0, len(msgs)
	if len(msgs) > 1 {
		var bandLo, bandBytes, curLo, curBytes, curIdx int
		curIdx = -1
		for i, m := range msgs {
			idx, _, err := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tcFn)
			if err != nil {
				return false, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				return false, err
			}
			if idx != curIdx {
				curIdx, curLo, curBytes = idx, i, 0
			}
			curBytes += 5 + len(m.Key) + len(m.Val)
			if curBytes > bandBytes {
				bandLo, bandBytes = curLo, curBytes
				hi = i + 1
			}
		}
		lo = bandLo
		// hi extends through the band's tail (same routing).
		bidx, _, err := t.branch.DescendIdx(&t.cfg, buf, msgs[lo].Key, t.tcFn)
		if err != nil {
			return false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return false, err
		}
		for hi < len(msgs) {
			idx, _, err := t.branch.DescendIdx(&t.cfg, buf, msgs[hi].Key, t.tcFn)
			if err != nil {
				return false, t.verdict(id, err)
			}
			if err := t.checkTC(); err != nil {
				return false, err
			}
			if idx != bidx {
				break
			}
			hi++
		}
	}
	if err := t.resetBuffer(id, buf); err != nil {
		return false, err
	}
	needKeep := len(msgs) - (hi - lo)
	if cap(df.keep) < needKeep {
		df.keep = make([]node.Msg, 0, needKeep)
	}
	keep := append(df.keep[:0], msgs[:lo]...)
	keep = append(keep, msgs[hi:]...)
	df.keep = keep
	var allLeaves bool
	deep, allLeaves, err = t.deliver(path, id, buf, msgs[lo:hi], keep)
	if err != nil || deep {
		return deep, err
	}
	if len(keep) == 0 {
		if allLeaves {
			node.SetSubtreeBuffered(buf, false)
		}
		return false, nil
	}
	for _, k := range keep {
		if ok, err := t.bb.AppendMessage(&t.cfg, buf, k); err != nil {
			return false, t.verdict(id, err)
		} else if ok {
			continue
		}
		// Band delivery can splice or rebuild a separator into THIS page
		// in place (a leaf split below that stays non-deep), and that
		// shrinks the buffer window — the kept run is not guaranteed to
		// re-fit. Reinjecting at the root would position old messages as
		// newest (ancestors may hold newer same-key residue), and
		// delivering only the unappended tail would split a same-key
		// group across the append/deliver boundary — so the whole kept
		// run goes DOWN instead: reset (discarding the appended prefix;
		// keep still holds every message in run order) and deliver it all
		// one level, exactly a full drain of the remainder. Downward
		// motion preserves position-is-age, and because non-deep window
		// shrinkage occurs only on leaf-parent branches, downward deliver
		// lands directly in leaves where upsertLeaf widens buf's suffix
		// bounds for every kept Put. Still sidecar-free: non-deep band
		// delivery cannot have enqueued into this page (arming happens
		// only via enqueue, and re-entry into this page implies a deep
		// return earlier); uniform chain disposal runs as belt.
		if err := t.resetBuffer(id, buf); err != nil {
			return false, err
		}
		d2, allLeaves2, err := t.deliver(path, id, buf, keep, nil)
		if err == nil && !d2 && allLeaves2 {
			node.SetSubtreeBuffered(buf, false)
		}
		return deep || d2, err
	}
	return deep, nil
}

// deliver routes msgs one level down from the branch at (id, buf).
// keepers are undelivered messages the CALLER still owns; on a
// structural change they re-enter at the root along with the
// undelivered tail, because the caller's held page can no longer
// re-append them safely. allLeaves reports whether at least one message
// was delivered and every delivered child was a leaf (uniform tree depth
// implies all children of buf are leaves).
func (t *Tree) deliver(path []level, id node.UnitID, buf []byte, msgs, keepers []node.Msg) (deep, allLeaves bool, err error) {
	if len(path) >= maxDepth {
		return false, false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
	}
	sawLeaf, sawBranch := false, false
	for i := 0; i < len(msgs); i++ {
		snap := t.structGen
		m := msgs[i]
		idx, child, err := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tcFn)
		if err != nil {
			return deep, false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return deep, false, err
		}
		cid, cbuf, cleaf, err := t.writableNode(child)
		if err != nil {
			return deep, false, err
		}
		if cid != child {
			t.branch.SetChild(&t.cfg, buf, idx, cid)
		}
		childPath := append(path, level{id: id, idx: idx, buf: buf})
		next := i + 1
		if cleaf {
			sawLeaf = true
			if err := t.applyMsgAtLeaf(childPath, cid, cbuf, m); err != nil {
				return deep, false, err
			}
		} else {
			sawBranch = true
			if retry, err := t.enqueue(childPath, cid, cbuf, m); err != nil {
				return deep, false, err
			} else if retry {
				// The nested drain consumed older work, but not m.
				// It must precede any newer messages for its key.
				next = i
			}
		}
		// pushSep-deep and branch/root-collapsing removeEmpty bump the
		// structural-change counter: an in-place splice, rebuild, or leaf
		// unlink keeps this page's routing valid, but a branch split, root
		// growth, or branch/root collapse moves separators this loop cannot
		// see. The per-frame snapshot comparison (never a
		// consumed flag) is what lets THIS frame notice a change raised
		// inside a nested drain — an outer frame blind to it would
		// deliver the rest through stale routing and silently lose
		// writes. Deliver the rest through fresh routing instead.
		if t.structGen != snap {
			deep = true
			for _, rem := range msgs[next:] {
				if err := t.enqueueRoot(rem); err != nil {
					return deep, false, err
				}
			}
			for _, rem := range keepers {
				if err := t.enqueueRoot(rem); err != nil {
					return deep, false, err
				}
			}
			return deep, false, nil
		}
	}
	return deep, sawLeaf && !sawBranch, nil
}

// branchChain borrows the branch's sidecar chain, nil if unlinked.
func (t *Tree) branchChain(id node.UnitID, buf []byte) ([]node.ChainPage, error) {
	parentEpoch := uint8(2)
	if t.w != nil && id != 0 {
		parentEpoch = t.w.MaxAllocEpoch(id, t.runUnits)
	}
	return t.branchChainEpoch(id, buf, parentEpoch)
}

func (t *Tree) branchChainEpoch(id node.UnitID, buf []byte, parentEpoch uint8) ([]node.ChainPage, error) {
	sid, has, err := t.bb.Sidecar(&t.cfg, buf)
	if err != nil {
		return nil, t.verdict(id, err)
	}
	if !has {
		return nil, nil
	}
	if sid == 0 {
		return nil, t.verdict(id, errSidecarUnitZero())
	}
	return t.chainEpoch(id, sid, parentEpoch)
}

// mergedRunViewInto materializes a linked branch's entire message buffer
// for delivery, oldest first on ties. Unlinked branches return nil; the
// caller reads the in-page run directly.
func (t *Tree) mergedRunViewInto(id node.UnitID, buf []byte, dst []node.Msg) ([]node.Msg, error) {
	pages, err := t.branchChain(id, buf)
	if err != nil || pages == nil {
		return nil, err
	}
	msgs, err := t.bb.MergedRun(&t.cfg, buf, pages, &t.sc, dst)
	if err != nil {
		return nil, t.verdict(id, err)
	}
	return msgs, nil
}

// runView borrows one sorted, arrival-stable run: an in-page buffer,
// one sidecar, or the materialized merge used for draining. A caller
// that outlives the pages copies (copyRun).
type runView struct {
	t    *Tree
	id   node.UnitID // page named in a verdict
	page []byte
	msgs []node.Msg
	side bool
	n    int
}

// Len is the run's message count.
func (v runView) Len() int { return v.n }

// At returns message i of the run; an on-page message outside its
// run — the committed page rotted since the view was made — is the
// structure's verdict, named with the page, and every message is checked
// against the tree-tier op/value contract.
func (v *runView) At(i int) (node.Msg, error) {
	var m node.Msg
	if v.msgs != nil {
		m = v.msgs[i]
	} else {
		var err error
		if v.side {
			m, err = node.SidecarAt(&v.t.cfg, v.page, i)
		} else {
			m, err = v.t.bb.BufferAt(&v.t.cfg, v.page, i)
		}
		if err != nil {
			return node.Msg{}, v.t.verdict(v.id, err)
		}
	}
	if err := validateMsg(m); err != nil {
		return node.Msg{}, err
	}
	return m, nil
}

const (
	errRunCountChanged   node.StructError = "buffered message run count changed after view"
	errNilBufferedBranch node.StructError = "type 0x5 page: nil buffered branch"
)

//go:noinline
func bufferEndpointsFallback(bb BufferedBranch, c *node.Config, page []byte) (first, last node.Msg, n int, err error) {
	if bb == nil {
		return node.Msg{}, node.Msg{}, 0, errNilBufferedBranch
	}
	n, err = bb.BufferEndpoints(c, page, &first, &last)
	return first, last, n, err
}

// Endpoints decodes and validates the first and last messages of a non-empty
// run into non-nil firstOut/lastOut in a single page-window pass, rejecting
// any run whose on-page count diverged from v.n after the view was created.
func (v *runView) Endpoints(firstOut, lastOut *node.Msg) error {
	var first, last node.Msg
	var n int
	var err error
	if v.msgs != nil {
		n = len(v.msgs)
		if n != v.n {
			return v.t.verdict(v.id, errRunCountChanged)
		}
		if n == 0 {
			return nil
		}
		first, last = v.msgs[0], v.msgs[n-1]
	} else {
		if v.side {
			n, err = node.SidecarEndpoints(&v.t.cfg, v.page, &first, &last)
		} else if bb, ok := v.t.bb.(node.BranchBuffered); ok {
			n, err = bb.BufferEndpoints(&v.t.cfg, v.page, &first, &last)
		} else {
			first, last, n, err = bufferEndpointsFallback(v.t.bb, &v.t.cfg, v.page)
		}
		if err != nil {
			return v.t.verdict(v.id, err)
		}
		if n != v.n {
			return v.t.verdict(v.id, errRunCountChanged)
		}
		if n == 0 {
			return nil
		}
	}
	if err := validateMsg(first); err != nil {
		return err
	}
	if n > 1 {
		if err := validateMsg(last); err != nil {
			return err
		}
	}
	if firstOut != nil {
		*firstOut = first
	}
	if lastOut != nil {
		*lastOut = last
	}
	return nil
}

// inPageRun borrows the branch's own run, excluding any linked sidecars.
func (t *Tree) inPageRun(id node.UnitID, b []byte) (runView, error) {
	n, err := t.bb.BufferCount(&t.cfg, b)
	if err != nil {
		return runView{}, t.verdict(id, err)
	}
	return runView{t: t, id: id, page: b, n: n}, nil
}

// bufferedRunInto resolves a branch page's whole buffered run into dst: the
// in-page run alone, or merged with the sidecar chain's when one is linked.
func (t *Tree) bufferedRunInto(id node.UnitID, b []byte, dst []node.Msg) (runView, error) {
	view, err := t.mergedRunViewInto(id, b, dst)
	if err != nil {
		return runView{}, err
	}
	if view != nil {
		return runView{t: t, id: id, page: b, msgs: view, n: len(view)}, nil
	}
	return t.inPageRun(id, b)
}

// drainFrame holds LIFO call-stack scratch for one active drain or
// sidecar arm. Stack discipline (rather than tree-depth indexing) is
// load-bearing: deliver calls enqueueRoot at depth 0 while
// still iterating over its own msgs and keepers.
type drainFrame struct {
	msgs  []node.Msg
	keep  []node.Msg
	merge []node.Msg
	blob  []byte
}

func (df *drainFrame) reset() {
	clear(df.msgs[:cap(df.msgs)])
	df.msgs = df.msgs[:0]
	clear(df.keep[:cap(df.keep)])
	df.keep = df.keep[:0]
	clear(df.merge[:cap(df.merge)])
	df.merge = df.merge[:0]
	df.blob = df.blob[:0]
}

func (df *drainFrame) scrubPlaintext() {
	clear(df.blob[:cap(df.blob)])
	df.blob = df.blob[:0]
}

func (t *Tree) pushDrain() *drainFrame {
	i := t.drainTop
	if i == len(t.drainStack) {
		t.drainStack = append(t.drainStack, &drainFrame{})
	}
	t.drainTop = i + 1
	return t.drainStack[i]
}

func (t *Tree) popDrain(df *drainFrame) {
	clear(df.msgs)
	df.msgs = df.msgs[:0]
	clear(df.keep)
	df.keep = df.keep[:0]
	clear(df.merge)
	df.merge = df.merge[:0]
	df.blob = df.blob[:0]
	t.drainTop--
}

func (t *Tree) pushEnqueuePath() *[maxDepth + 2]level {
	i := t.enqPathTop
	if i == len(t.enqPathStack) {
		t.enqPathStack = append(t.enqPathStack, new([maxDepth + 2]level))
	}
	t.enqPathTop = i + 1
	return t.enqPathStack[i]
}

func (t *Tree) popEnqueuePath(pb *[maxDepth + 2]level) {
	clear(pb[:])
	t.enqPathTop--
}

func (df *drainFrame) copyView(v runView, pageSize int) ([]node.Msg, error) {
	n := v.Len()
	if n == 0 {
		return df.msgs[:0], nil
	}
	if cap(df.msgs) < n {
		df.msgs = make([]node.Msg, n)
	} else {
		df.msgs = df.msgs[:n]
	}
	// Fast single-pass path for in-page runs (and pre-warmed sidecar
	// blobs) whose payload bytes fit inside df.blob without reallocating.
	if v.msgs == nil && cap(df.blob) < pageSize {
		df.blob = make([]byte, 0, pageSize)
	}
	if cap(df.blob) >= pageSize {
		blob := df.blob[:0]
		fits := true
		for i := 0; i < n; i++ {
			m, err := v.At(i)
			if err != nil {
				clear(df.msgs[:i])
				df.msgs = df.msgs[:0]
				return nil, err
			}
			if len(blob)+len(m.Key)+len(m.Val) > cap(blob) {
				// Sidecar or oversized run exceeded current blob cap;
				// finish decoding remaining headers and fall through to
				// exact allocation below.
				df.msgs[i] = m
				for j := i + 1; j < n; j++ {
					mj, err := v.At(j)
					if err != nil {
						clear(df.msgs[:j])
						df.msgs = df.msgs[:0]
						return nil, err
					}
					df.msgs[j] = mj
				}
				fits = false
				break
			}
			ko := len(blob)
			blob = append(blob, m.Key...)
			m.Key = blob[ko:len(blob):len(blob)]
			if m.Val != nil {
				vo := len(blob)
				blob = append(blob, m.Val...)
				m.Val = blob[vo:len(blob):len(blob)]
			}
			df.msgs[i] = m
		}
		if fits {
			df.blob = blob
			return df.msgs, nil
		}
	} else {
		for i := 0; i < n; i++ {
			m, err := v.At(i)
			if err != nil {
				clear(df.msgs[:i])
				df.msgs = df.msgs[:0]
				return nil, err
			}
			df.msgs[i] = m
		}
	}
	need := 0
	for i := range df.msgs {
		need += len(df.msgs[i].Key) + len(df.msgs[i].Val)
	}
	df.blob = make([]byte, 0, max(need, 2*pageSize))
	blob := df.blob[:0]
	for i := range df.msgs {
		m := &df.msgs[i]
		ko := len(blob)
		blob = append(blob, m.Key...)
		m.Key = blob[ko:len(blob):len(blob)]
		if m.Val != nil {
			vo := len(blob)
			blob = append(blob, m.Val...)
			m.Val = blob[vo:len(blob):len(blob)]
		}
	}
	df.blob = blob
	return df.msgs, nil
}

func (df *drainFrame) copyMsgs(src []node.Msg, pageSize int) ([]node.Msg, error) {
	n := len(src)
	if n == 0 {
		return df.msgs[:0], nil
	}
	need := 0
	for i := range src {
		if err := validateMsg(src[i]); err != nil {
			return nil, err
		}
		need += len(src[i].Key) + len(src[i].Val)
	}
	if cap(df.msgs) < n {
		df.msgs = make([]node.Msg, n)
	} else {
		df.msgs = df.msgs[:n]
	}
	if cap(df.blob) < need {
		df.blob = make([]byte, 0, max(need, 2*pageSize))
	}
	blob := df.blob[:0]
	for i, m := range src {
		ko := len(blob)
		blob = append(blob, m.Key...)
		m.Key = blob[ko:len(blob):len(blob)]
		if m.Val != nil {
			vo := len(blob)
			blob = append(blob, m.Val...)
			m.Val = blob[vo:len(blob):len(blob)]
		}
		df.msgs[i] = m
	}
	df.blob = blob
	return df.msgs, nil
}

func (df *drainFrame) collectAndReset(t *Tree, id node.UnitID, buf []byte, chainAdopted bool) ([]node.Msg, error) {
	sid, has, err := t.bb.Sidecar(&t.cfg, buf)
	if err != nil {
		return nil, t.verdict(id, err)
	}
	if !has {
		v, err := t.inPageRun(id, buf)
		if err != nil {
			return nil, err
		}
		msgs, err := df.copyView(v, t.cfg.PageSize)
		if err != nil {
			return nil, err
		}
		if _, _, err := t.bb.ResetBuffer(&t.cfg, buf); err != nil {
			return nil, t.verdict(id, err)
		}
		return msgs, nil
	}
	if sid == 0 {
		return nil, t.verdict(id, errSidecarUnitZero())
	}
	if !chainAdopted {
		if _, err := t.adoptChainWalk(id, sid, nil, 2, true, nil); err != nil {
			return nil, err
		}
	}
	merged, err := t.bb.MergedRun(&t.cfg, buf, t.chainScratch, &t.sc, df.merge[:0])
	if err != nil {
		return nil, t.verdict(id, err)
	}
	df.merge = merged
	msgs, err := df.copyMsgs(merged, t.cfg.PageSize)
	if err != nil {
		return nil, err
	}
	if _, _, err := t.bb.ResetBuffer(&t.cfg, buf); err != nil {
		return nil, t.verdict(id, err)
	}
	for _, pid := range t.judgedIDs {
		t.retireNode(pid)
	}
	if err := t.checkTC(); err != nil {
		return nil, err
	}
	return msgs, nil
}

func (df *drainFrame) collectAll(t *Tree, id node.UnitID, buf []byte) ([]node.Msg, error) {
	v, err := t.bufferedRunInto(id, buf, df.merge[:0])
	if err != nil {
		return nil, err
	}
	if v.msgs != nil {
		df.merge = v.msgs
	}
	return df.copyView(v, t.cfg.PageSize)
}

// applyMsgAtLeaf applies one message to a leaf through the ordinary
// upsert/delete machinery; path's last element is the leaf's parent.
// pushSep and removeEmpty advance structGen when a structural change
// invalidates the delivery path.
func (t *Tree) applyMsgAtLeaf(path []level, leafID node.UnitID, leafBuf []byte, m node.Msg) error {
	if err := validateMsg(m); err != nil {
		return err
	}
	if m.Op == opPut {
		e, err := t.buildEntry(m.Key, m.Val)
		if err != nil {
			return err
		}
		// Right-edge bias: a delivery path that took the rightmost
		// pointer at every level is an append-shaped landing — the
		// same split-pivot policy the plain descent applies.
		rightmost := true
		for i := range path {
			if path[i].idx != node.Count(path[i].buf)-1 {
				rightmost = false
				break
			}
		}
		_, _, _, err = t.upsertLeaf(path, leafBuf, leafID, rightmost, e, m.Key)
		return err
	}
	freed, ok, err := t.leaf.Delete(&t.cfg, leafBuf, &t.sc, m.Key, t.tcFn)
	if err != nil {
		return t.verdict(leafID, err)
	}
	if err := t.checkTC(); err != nil {
		return err
	}
	if !ok {
		// Unreachable by construction: a delete message is enqueued
		// only after a presence check in the same single-writer
		// operation, and drains preserve per-key order — the put
		// that made the key present always applies first. A miss
		// here means the file or the drain lost a write.
		return fmt.Errorf("%w: buffered delete of %x found no entry", ErrCorrupt, m.Key)
	}
	if node.Count(leafBuf) == 0 {
		return t.retireFreedAndRemoveEmpty(path, leafID, freed)
	}
	t.retireFreed(freed)
	return t.checkTC()
}

// applyOversized applies a message too large for an empty buffer:
// direct descent below the just-drained branch, draining every buffered
// branch it passes — the whole path must be message-free for a direct
// leaf apply to sit at the correct age position.
func (t *Tree) applyOversized(path []level, id node.UnitID, buf []byte, m node.Msg) (retry bool, err error) {
	for {
		if len(path) >= maxDepth {
			return false, fmt.Errorf("%w: oversized apply exceeded depth %d", ErrCorrupt, maxDepth)
		}
		idx, child, err := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tcFn)
		if err != nil {
			return false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return false, err
		}
		cid, cbuf, cleaf, err := t.writableNode(child)
		if err != nil {
			return false, err
		}
		if cid != child {
			t.branch.SetChild(&t.cfg, buf, idx, cid)
		}
		path = append(path, level{id: id, idx: idx, buf: buf})
		if cleaf {
			return false, t.applyMsgAtLeaf(path, cid, cbuf, m)
		}
		if len(path) >= maxDepth {
			return false, fmt.Errorf("%w: oversized apply exceeded depth %d", ErrCorrupt, maxDepth)
		}
		has, n, err := t.bufferState(cbuf)
		if err != nil {
			return false, t.verdict(cid, err)
		}
		if has || n > 0 {
			// Message-free means BOTH runs: sidecar residency is
			// buffered content exactly like the in-page run.
			deep, err := t.drain(path, cid, cbuf)
			if err != nil || deep {
				return deep, err
			}
		}
		id, buf = cid, cbuf
	}
}

// applyMsgPlain applies a message through the plain write path — the
// empty-root or lone-leaf-root case, where no buffers exist.
func (t *Tree) applyMsgPlain(m node.Msg) error {
	if err := validateMsg(m); err != nil {
		return err
	}
	if m.Op == opPut {
		return t.putPlain(m.Key, m.Val)
	}
	ok, err := t.delPlain(m.Key)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: buffered delete of %x found no entry", ErrCorrupt, m.Key)
	}
	return nil
}
