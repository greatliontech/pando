package tree

import (
	"bytes"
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
// Sidecar runs are read and drained but never armed here: arming is a
// flush-policy choice (SetSidecar requires an empty buffer, so it binds
// at build or post-drain time), and flush policy is workload-gated
// behind counters — the wire capability stays exercised at the node
// tier.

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
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return nil, false, fmt.Errorf("%w: descent exceeded depth %d", ErrCorrupt, maxDepth)
		}
		b, isLeaf, err := t.nodePage(id)
		if err != nil {
			return nil, false, err
		}
		if depth == 0 {
			q := isLeaf || !node.SubtreeBuffered(b)
			if t.w == nil {
				t.quiescentGen, t.quiescent = t.gen, q
			}
			if q {
				return t.getPlainFrom(id, b, isLeaf, 0, key, t.w == nil)
			}
		} else if isLeaf || !node.SubtreeBuffered(b) {
			return t.getPlainFrom(id, b, isLeaf, depth, key, false)
		}
		m, found, err := t.bb.BufferRead(&t.cfg, b, key)
		if err != nil {
			return nil, false, t.verdict(id, err)
		}
		if found {
			return resolveMsg(m)
		}
		// The chain is newest-first from the head: the first hit is
		// the newest buffered version below the in-page run.
		sid, has, err := t.bb.Sidecar(&t.cfg, b)
		if err != nil {
			return nil, false, t.verdict(id, err)
		}
		if has {
			if sid == 0 {
				return nil, false, errSidecarUnitZero()
			}
			for walked := 0; sid != 0; walked++ {
				if walked > maxSidecarWalk {
					return nil, false, errSidecarWalkExceeds()
				}
				sb, err := t.sidecarPage(sid)
				if err != nil {
					return nil, false, err
				}
				m, found, err := node.SidecarRead(&t.cfg, sb, key)
				if err != nil {
					return nil, false, t.verdict(sid, err)
				}
				if found {
					return resolveMsg(m)
				}
				sid = node.SidecarNext(sb)
			}
		}
		next, err := t.branch.Descend(&t.cfg, b, key, t.tcFn)
		if err != nil {
			return nil, false, t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return nil, false, err
		}
		id = next
	}
}

// sidecarPage fetches a linked sidecar page through the typed read.
func (t *Tree) sidecarPage(id node.UnitID) ([]byte, error) {
	return t.typedPage(id, node.PageBufferSidecar)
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
// invariants.
func (t *Tree) validateBranch(page []byte) error {
	if err := t.branch.Validate(&t.cfg, page); err != nil {
		return err
	}
	if t.bb == nil {
		return nil
	}
	n, err := t.bb.BufferCount(&t.cfg, page)
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		m, err := t.bb.BufferAt(&t.cfg, page, i)
		if err != nil {
			return err
		}
		if err := validateMsg(m); err != nil {
			return err
		}
	}
	return nil
}

// validateSidecar validates a sidecar frame's layout structure and every
// buffered message's tree-tier op/value invariants.
func (t *Tree) validateSidecar(side []byte) error {
	if err := node.ValidateSidecar(&t.cfg, side); err != nil {
		return err
	}
	n, err := node.SidecarCount(&t.cfg, side)
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		m, err := node.SidecarAt(&t.cfg, side, i)
		if err != nil {
			return err
		}
		if err := validateMsg(m); err != nil {
			return err
		}
	}
	return nil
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

// putBuffered enqueues a put at the root buffer. A leaf-only tree has
// no buffer to enter and takes the plain path (its first split builds
// a buffered branch root, and subsequent writes buffer).
func (t *Tree) putBuffered(key, val []byte) error {
	t.reinjects, t.reinjectGen = 0, t.structGen
	if t.root == 0 {
		return t.putPlain(key, val)
	}
	if _, isLeaf, err := t.nodePage(t.root); err != nil {
		return err
	} else if isLeaf {
		return t.putPlain(key, val)
	}
	return t.enqueueRoot(node.Msg{Op: opPut, Key: key, Val: val})
}

// delBuffered reports presence through the buffers (a read), then
// enqueues the delete message.
func (t *Tree) delBuffered(key []byte) (bool, error) {
	t.reinjects, t.reinjectGen = 0, t.structGen
	if t.root == 0 {
		return false, nil
	}
	if _, isLeaf, err := t.nodePage(t.root); err != nil {
		return false, err
	} else if isLeaf {
		return t.delPlain(key)
	}
	_, present, err := t.getBuffered(key)
	if err != nil || !present {
		return false, err
	}
	return true, t.enqueueRoot(node.Msg{Op: opDel, Key: key})
}

// enqueueRoot shadows the root and enqueues m at its buffer.
func (t *Tree) enqueueRoot(m node.Msg) error {
	if t.root == 0 {
		// Prior messages in an active drain can delete every leaf-resident
		// entry and collapse t.root to 0 before the drain's later buffered
		// puts (or the triggering message) re-enter here.
		t.dirty = true
		return t.applyMsgPlain(m)
	}
	id, buf, isLeaf, err := t.writableNode(t.root)
	if err != nil {
		return err
	}
	t.root = id
	t.dirty = true
	if isLeaf {
		// The tree collapsed to a lone leaf (drain-applied deletes can
		// remove every branch); apply directly.
		return t.applyMsgPlain(m)
	}
	pb := t.pushEnqueuePath()
	defer t.popEnqueuePath(pb)
	return t.enqueue(pb[:0], id, buf, m)
}

// maxReinjects bounds the drain/reinject cycle per public operation,
// counted in ROUNDS — structural-change events, each re-entering that
// drain's whole undelivered residue — not messages (one round
// legitimately reinjects a full buffer's worth). The bound argument:
// rounds per operation <= branch structural events in its cascade
// <= (messages moved) / (separator capacity) x depth. At 4 KiB pages
// (window tens of messages, separator capacity ~hundreds) that is
// single digits. At 64 KiB both scale ~16x and the ratio holds, but
// the absolute worst case (a full window cascading through a deep
// tree) can reach dozens — 64 covers it with margin. Exceeding the
// cap poisons the batch, so the cap must sit above every legitimate
// geometry, not merely the common one.
const maxReinjects = 64

// noteReinjectRound records at most one reinjection round per distinct
// structGen advance so unwinding a multi-level drain stack across depth d
// charges one round for that structural event rather than 2*d.
func (t *Tree) noteReinjectRound() {
	if t.reinjectGen != t.structGen {
		t.reinjectGen = t.structGen
		t.reinjects++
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
func (t *Tree) enqueue(path []level, id node.UnitID, buf []byte, m node.Msg) error {
	if ok, err := t.bb.AppendMessage(&t.cfg, buf, m); err != nil {
		return t.verdict(id, err)
	} else if ok {
		markPathSubtreeBuffered(path)
		// No ancestor widening: the node-tier append widened THIS
		// page's suffix bounds, and every ancestor already widened when
		// the message passed through it (all messages enter at the root
		// and only ever move down the path whose bounds they walked;
		// bounds never narrow in place, and the rebuild sites recompute
		// only over empty buffers by the drain discipline).
		return nil
	}
	if t.cfg.SpillDepth > 0 {
		if ok, err := t.spill(id, buf, m); err != nil || ok {
			if err == nil {
				markPathSubtreeBuffered(path)
			}
			return err
		}
		// The sidecar cannot absorb more: a drain is forced.
	}
	if t.cfg.DrainFullest {
		// The fullest-band variant runs only sidecar-free: a
		// sidecar-extended buffer holds up to two windows of content,
		// and parking a kept remainder anywhere but this page (the
		// root, say) would position old messages as newest — with a
		// sidecar linked the forced drain is full. Sidecar-free, the
		// kept run usually re-fits the freed window; when in-place
		// separator splices shrank it, drainFullest delivers the kept
		// run down instead (see its fallback).
		if _, has, err := t.bb.Sidecar(&t.cfg, buf); err != nil {
			return t.verdict(id, err)
		} else if !has {
			deep, err := t.drainFullest(path, id, buf)
			if err != nil {
				return err
			}
			if deep {
				t.noteReinjectRound()
				return t.reinject(m)
			}
			if ok, err := t.bb.AppendMessage(&t.cfg, buf, m); err != nil {
				return t.verdict(id, err)
			} else if ok {
				markPathSubtreeBuffered(path)
				return nil
			}
			// The fullest band alone freed too little; fall through
			// to a full drain of the kept remainder.
		}
	}
	deep, err := t.drain(path, id, buf)
	if err != nil {
		return err
	}
	if deep {
		// The branch (or an ancestor) split under the drain: routing
		// through the held page is stale. Re-enter from the root.
		t.noteReinjectRound()
		return t.reinject(m)
	}
	if ok, err := t.bb.AppendMessage(&t.cfg, buf, m); err != nil {
		return t.verdict(id, err)
	} else if ok {
		markPathSubtreeBuffered(path)
		return nil
	}
	// The message alone does not fit an empty buffer: apply it directly
	// below this (just-drained) branch, draining the rest of its path.
	return t.applyOversized(path, id, buf, m)
}

// spill absorbs m through the sidecar: an armed sidecar takes the
// current in-page run (SpillMessage merges it older-side) and m lands
// in the emptied window; an unarmed page arms one first — the run is
// collected, the buffer reset (SetSidecar binds empty-to-empty), the
// run replayed, and the append/spill retried. ok=false with the
// buffer's CONTENT preserved (possibly redistributed across the two
// runs) means the sidecar is full too: the caller must drain.
func (t *Tree) spill(id node.UnitID, buf []byte, m node.Msg) (ok bool, err error) {
	sid, has, err := t.bb.Sidecar(&t.cfg, buf)
	if err != nil {
		return false, t.verdict(id, err)
	}
	if has {
		side, hid, err := t.writableSidecar(id, buf, sid)
		if err != nil {
			return false, err
		}
		if ok, err := t.bb.SpillMessage(&t.cfg, buf, side, &t.sc, m); err != nil {
			return false, t.verdict(id, err)
		} else if ok {
			return true, nil
		}
		// The head cannot absorb the spill. Below the declared bound
		// the chain extends — a fresh empty head whose next is the
		// former head; at the bound the caller drains
		// (REQ-format-buffer-sidecar: the chain never grows past it).
		pages, err := t.chain(hid)
		if err != nil {
			return false, err
		}
		if len(pages) >= t.cfg.SpillDepth {
			return false, nil
		}
		nsid, nside, err := t.newSidecar()
		if err != nil {
			return false, err
		}
		if !node.SetSidecarNext(nside, hid) {
			return false, fmt.Errorf("%w: fresh sidecar refused its chain link", ErrCorrupt)
		}
		if ok, err := t.bb.RelinkSidecar(&t.cfg, buf, nsid); err != nil {
			return false, t.verdict(id, err)
		} else if !ok {
			return false, fmt.Errorf("%w: relink of chain head on an unlinked page", ErrCorrupt)
		}
		ok, err := t.bb.SpillMessage(&t.cfg, buf, nside, &t.sc, m)
		if err != nil {
			return false, t.verdict(id, err)
		}
		return ok, nil
	}
	// Arm: the buffer must be empty for the id field to take its slot,
	// so collect, reset, bind, replay.
	run, err := t.inPageRun(id, buf)
	if err != nil {
		return false, err
	}
	df := t.pushDrain()
	defer t.popDrain(df)
	msgs, err := df.copyView(run, t.cfg.PageSize)
	if err != nil {
		return false, err
	}
	sid, side, err := t.newSidecar()
	if err != nil {
		return false, err
	}
	if _, _, err := t.bb.ResetBuffer(&t.cfg, buf); err != nil {
		return false, t.verdict(id, err)
	}
	if ok, err := t.bb.SetSidecar(&t.cfg, buf, side, sid); err != nil {
		return false, t.verdict(id, err)
	} else if !ok {
		// The gap cannot hold the id field (REQ-format-buffer-window
		// bounds bookkeeping to the gap): put the run back and report
		// unspillable. The replay cannot fail — the window is exactly
		// the one the run occupied.
		t.retireNode(sid)
		if err := t.replay(id, buf, msgs); err != nil {
			return false, err
		}
		return false, nil
	}
	for _, r := range msgs {
		if ok, err := t.bb.AppendMessage(&t.cfg, buf, r); err != nil {
			return false, t.verdict(id, err)
		} else if ok {
			continue
		}
		if ok, err := t.bb.SpillMessage(&t.cfg, buf, side, &t.sc, r); err != nil {
			return false, t.verdict(id, err)
		} else if ok {
			continue
		}
		// The sidecar cannot hold this run's shape (an oversized
		// message, or the merged spill overflowing the sidecar
		// window): revert to the plain full buffer — the replay into
		// the original window cannot fail — and let the caller drain.
		sid2, had, err := t.bb.ResetBuffer(&t.cfg, buf)
		if err != nil {
			return false, t.verdict(id, err)
		}
		if had {
			if err := t.retireChain(sid2); err != nil {
				return false, err
			}
		}
		if err := t.replay(id, buf, msgs); err != nil {
			return false, err
		}
		return false, nil
	}
	if ok, err := t.bb.AppendMessage(&t.cfg, buf, m); err != nil {
		return false, t.verdict(id, err)
	} else if ok {
		return true, nil
	}
	// m itself cannot be placed (the sidecar is full, or m alone
	// exceeds the window): the buffer's content is preserved across
	// the two runs; the caller drains the merged view.
	ok, err = t.bb.SpillMessage(&t.cfg, buf, side, &t.sc, m)
	if err != nil {
		return false, t.verdict(id, err)
	}
	return ok, nil
}

// replay puts a collected run back into the window it came from —
// the revert of an arming that could not complete. The window is
// exactly the one the run occupied, so a refused append is a fault.
func (t *Tree) replay(id node.UnitID, buf []byte, msgs []node.Msg) error {
	for _, r := range msgs {
		if ok, err := t.bb.AppendMessage(&t.cfg, buf, r); err != nil {
			return t.verdict(id, err)
		} else if !ok {
			return fmt.Errorf("%w: buffered run replay overflowed its own window", ErrCorrupt)
		}
	}
	return nil
}

// writableSidecar shadows the linked sidecar page for this batch and
// relinks the branch to the shadow — writableNode's order for a chain
// page: typed raw before the copy, the copy judged and validated.
func (t *Tree) writableSidecar(id node.UnitID, buf []byte, sid node.UnitID) ([]byte, node.UnitID, error) {
	if b := t.w.Writable(sid, t.runUnits); b != nil {
		return b, sid, nil
	}
	if !t.cfg.Encrypted {
		src, err := t.rawFrame(sid, t.runUnits)
		if err != nil {
			return nil, 0, err
		}
		if node.TypeOf(src) != node.PageBufferSidecar {
			return nil, 0, fmt.Errorf("%w: page %d type %#x, want %#x", ErrCorrupt, sid, node.TypeOf(src), node.PageBufferSidecar)
		}
	}
	nid, nb, err := t.w.Shadow(sid, t.runUnits)
	if err != nil {
		return nil, 0, corruptRead(err)
	}
	if node.TypeOf(nb) != node.PageBufferSidecar {
		return nil, 0, fmt.Errorf("%w: page %d type %#x, want %#x", ErrCorrupt, sid, node.TypeOf(nb), node.PageBufferSidecar)
	}
	if err := t.validateSidecar(nb); err != nil {
		return nil, 0, t.verdict(sid, err)
	}
	t.countUnits(t.runUnits, kindSidecar)
	t.retireNode(sid)
	if ok, err := t.bb.RelinkSidecar(&t.cfg, buf, nid); err != nil {
		return nil, 0, t.verdict(id, err)
	} else if !ok {
		return nil, 0, fmt.Errorf("%w: relink of sidecar %d on an unlinked page", ErrCorrupt, sid)
	}
	return nb, nid, nil
}

// Why chains rather than denser leaves: leaf density cannot
// materially reduce leaf-COW count under scattered small writes — at
// thousands of leaves a batch touches ~one leaf per entry at any
// plausible density — so the write volume follows buffer capacity
// over fanout (each drain delivers capacity/fanout entries per leaf
// visit), and capacity is what a spill chain multiplies. Encoding
// alone cannot raise capacity past the gap the fanout leaves in a
// shared page; extra spill pages can.

// maxSidecarWalk bounds every chain walk, derived from THE bound
// (node.MaxSpillDepth): a legal chain always passes; exceeding it is
// a corrupt cycle, never a long chain.
const maxSidecarWalk = node.MaxSpillDepth + 1

func (t *Tree) onChainPage(sid node.UnitID, sb []byte) bool {
	t.chainScratch = append(t.chainScratch, node.ChainPage{ID: sid, Buf: sb})
	return true
}

// chain resolves the sidecar chain from its head id, newest-first,
// each page borrowed from the mapping — a reader's chain backed by
// t.chainScratch.
func (t *Tree) chain(head node.UnitID) ([]node.ChainPage, error) {
	t.chainScratch = t.chainScratch[:0]
	sink := t.chainSink
	if sink == nil {
		sink = t.onChainPage
	}
	err := t.walkChain(head, chainHooks{page: sink})
	return t.chainScratch, err
}

func (t *Tree) onJudgedChainPage(sid node.UnitID, _ []byte) bool {
	t.judgedIDs = append(t.judgedIDs, sid)
	return true
}

// judgedChain is chain for a walk whose outcome retires by the chain's
// page names — the drain's disposal, the range delete's: every frame
// is copied and judged (judgedSidecar) before its link is read, so a
// link rotted after its frame's verification names no page to a
// retirement. Only the ids come back; one scratch serves every frame.
func (t *Tree) judgedChain(head node.UnitID) ([]node.UnitID, error) {
	t.judgedIDs = t.judgedIDs[:0]
	sink := t.judgedChainSink
	if sink == nil {
		sink = t.onJudgedChainPage
	}
	err := t.walkChain(head, chainHooks{judge: true, page: sink})
	return t.judgedIDs, err
}

// chainHooks shapes one walk of a sidecar chain (walkChain): the
// reader's, the retiring walk's and the structural visit's are the
// one walk with different hooks.
type chainHooks struct {
	// judge copies and judges each frame before its link is read;
	// page then sees the copy (judgedSidecar's scratch, valid until
	// the next page).
	judge bool
	// visit sees each page id before its page is read, the read's
	// outcome notwithstanding. Nil: no hook.
	visit func(sid node.UnitID)
	// page sees each page read; false ends the chain there, nothing
	// past it reached.
	page func(sid node.UnitID, sb []byte) bool
	// unreadable decides a page whose read failed — the head named at
	// unit 0 and the page the walk bound trips at included: true ends
	// the chain there and the walk returns nil; false, or a nil hook,
	// returns the error.
	unreadable func(sid node.UnitID, err error) bool
	// ctx, when non-nil, cancels the chain walk before reading the next
	// sidecar page and returns ctx.Err() directly.
	ctx context.Context
}

func errSidecarUnitZero() error {
	return fmt.Errorf("%w: sidecar chain linked at unit 0", ErrCorrupt)
}

func errSidecarWalkExceeds() error {
	return fmt.Errorf("%w: sidecar chain exceeds %d pages", ErrCorrupt, maxSidecarWalk)
}

// walkChain follows the chain from head, newest-first, bounded by
// maxSidecarWalk (a longer chain is a corrupt cycle, never a legal
// chain), through the hooks.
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
	for sid, walked := head, 0; sid != 0; walked++ {
		if h.ctx != nil {
			if err := h.ctx.Err(); err != nil {
				return err
			}
		}
		if walked > maxSidecarWalk {
			// A corrupt cycle, never a legal chain: the page the bound
			// tripped at is one of the cycle's, named to the hook.
			err := errSidecarWalkExceeds()
			if h.unreadable != nil && h.unreadable(sid, err) {
				return nil
			}
			return err
		}
		if h.visit != nil {
			h.visit(sid)
		}
		var sb []byte
		var err error
		if h.judge {
			sb, err = t.judgedSidecar(sid)
		} else {
			sb, err = t.sidecarPage(sid)
		}
		if err != nil {
			if h.unreadable != nil && h.unreadable(sid, err) {
				return nil
			}
			return err
		}
		if !h.page(sid, sb) {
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
func (t *Tree) retireChain(head node.UnitID) error {
	pages, err := t.judgedChain(head)
	if err != nil {
		return err
	}
	for _, p := range pages {
		t.retireNode(p)
	}
	return nil
}

// newSidecar allocates and stamps a fresh sidecar page.
func (t *Tree) newSidecar() (node.UnitID, []byte, error) {
	id, b := t.allocNode(kindSidecar)
	if b == nil {
		return 0, nil, fmt.Errorf("%w: sidecar allocation failed", ErrCorrupt)
	}
	node.InitSidecar(&t.cfg, b)
	return id, b, nil
}

// reinject re-enters a message from the root after a structural change
// invalidated held pages. Order-safe: the residue is strictly newer
// than anything already delivered for its key, and the root is the
// newest position there is.
func (t *Tree) reinject(m node.Msg) error {
	if t.reinjects > maxReinjects {
		return fmt.Errorf("%w: drain reinjection exceeded %d rounds", ErrCorrupt, maxReinjects)
	}
	return t.enqueueRoot(m)
}

// drain empties the branch's buffer into its children: messages for
// buffered children append into their buffers (recursively draining
// them when full), messages for leaves apply through the ordinary
// upsert machinery. deep reports a structural change (branch split,
// root growth, branch collapse) that invalidates routing through held
// pages — the caller re-enters undelivered residue at the root.
func (t *Tree) drain(path []level, id node.UnitID, buf []byte) (deep bool, err error) {
	df := t.pushDrain()
	defer t.popDrain(df)
	msgs, err := df.collectAll(t, id, buf)
	if err != nil {
		return false, err
	}
	if err := t.resetBuffer(id, buf); err != nil {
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
// sidecar chain it had — the one reset every drain and every revert
// shares.
func (t *Tree) resetBuffer(id node.UnitID, buf []byte) error {
	sid, had, err := t.bb.ResetBuffer(&t.cfg, buf)
	if err != nil {
		return t.verdict(id, err)
	}
	if had {
		return t.retireChain(sid)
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
		if cleaf {
			sawLeaf = true
			if err := t.applyMsgAtLeaf(childPath, cid, cbuf, m); err != nil {
				return deep, false, err
			}
		} else {
			sawBranch = true
			if err := t.enqueue(childPath, cid, cbuf, m); err != nil {
				return deep, false, err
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
			t.noteReinjectRound() // one ROUND: this drain's residue re-enters
			for _, rem := range msgs[i+1:] {
				if err := t.reinject(rem); err != nil {
					return deep, false, err
				}
			}
			for _, rem := range keepers {
				if err := t.reinject(rem); err != nil {
					return deep, false, err
				}
			}
			return deep, false, nil
		}
	}
	return deep, sawLeaf && !sawBranch, nil
}

// mergedRunViewInto returns the merged view of a sidecar-extended buffer:
// the node tier's merged run over the page and its resolved chain —
// key order, older runs' entries first on equal keys — writing into
// dst[:0] (the collection rides the tree's scratch), empty when every run
// is. nil with no error when the page carries no sidecar (callers use
// the in-page run directly). Borrowed: the Msg slices point into the
// pages.
func (t *Tree) mergedRunViewInto(id node.UnitID, buf []byte, dst []node.Msg) ([]node.Msg, error) {
	sid, has, err := t.bb.Sidecar(&t.cfg, buf)
	if err != nil {
		return nil, t.verdict(id, err)
	}
	if !has {
		return nil, nil
	}
	pages, err := t.chain(sid)
	if err != nil {
		return nil, err
	}
	msgs, err := t.bb.MergedRun(&t.cfg, buf, pages, &t.sc, dst)
	if err != nil {
		return nil, t.verdict(id, err)
	}
	return msgs, nil
}

// runView is a branch page's buffered run for read-only iteration,
// key-sorted, arrival-stable: the in-page run read through BufferAt —
// zero-copy, borrowing the page — when no sidecar is linked, or the
// merged view when one is: a freshly allocated slice whose messages
// borrow the branch page and every chain page. Messages borrow either
// way; a caller that outlives the pages copies (copyRun).
type runView struct {
	t    *Tree
	id   node.UnitID // the branch page, named in a verdict
	page []byte
	msgs []node.Msg // the merged view; nil reads the in-page run
	n    int
}

// Len is the run's message count.
func (v runView) Len() int { return v.n }

// At returns message i of the run; an in-page message outside its
// run — the committed page rotted since the view was made — is the
// structure's verdict, named with the page, and every message is checked
// against the tree-tier op/value contract.
func (v runView) At(i int) (node.Msg, error) {
	var m node.Msg
	if v.msgs != nil {
		m = v.msgs[i]
	} else {
		var err error
		m, err = v.t.bb.BufferAt(&v.t.cfg, v.page, i)
		if err != nil {
			return node.Msg{}, v.t.verdict(v.id, err)
		}
	}
	if err := validateMsg(m); err != nil {
		return node.Msg{}, err
	}
	return m, nil
}

// inPageRun views the in-page run alone — for the paths that know no
// sidecar is linked (the arm, which spills into a fresh one).
func (t *Tree) inPageRun(id node.UnitID, b []byte) (runView, error) {
	n, err := t.bb.BufferCount(&t.cfg, b)
	if err != nil {
		return runView{}, t.verdict(id, err)
	}
	return runView{t: t, id: id, page: b, n: n}, nil
}

// bufferedRun resolves a branch page's whole buffered run: the
// in-page run alone, or merged with the sidecar chain's when one is
// linked.
func (t *Tree) bufferedRun(id node.UnitID, b []byte) (runView, error) {
	return t.bufferedRunInto(id, b, nil)
}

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
// load-bearing: deliver calls reinject -> enqueueRoot at depth 0 while
// still iterating over its own msgs and keepers.
type drainFrame struct {
	msgs  []node.Msg
	keep  []node.Msg
	merge []node.Msg
	blob  []byte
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

// copyRun deep-copies a run for callers that retain messages beyond a
// single drain frame (such as range-delete collection).
func copyRun(v runView) ([]node.Msg, error) {
	out := make([]node.Msg, v.Len())
	for i := range out {
		m, err := v.At(i)
		if err != nil {
			return nil, err
		}
		out[i] = node.Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)}
	}
	return out, nil
}

// collectAllMsgs deep-copies the whole buffered run — merged with the
// sidecar chain's when one is linked.
func (t *Tree) collectAllMsgs(id node.UnitID, buf []byte) ([]node.Msg, error) {
	v, err := t.bufferedRun(id, buf)
	if err != nil {
		return nil, err
	}
	return copyRun(v)
}

// applyMsgAtLeaf applies one message to a leaf through the ordinary
// upsert/delete machinery; path's last element is the leaf's parent.
// Structural changes surface through the pathChanged signal, raised by
// pushSep and removeEmpty themselves.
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
	t.retireFreed(freed)
	if err := t.checkTC(); err != nil {
		return err // a retirement parked a verdict
	}
	if node.Count(leafBuf) == 0 {
		return t.removeEmpty(path, leafID)
	}
	return nil
}

// applyOversized applies a message too large for an empty buffer:
// direct descent below the just-drained branch, draining every buffered
// branch it passes — the whole path must be message-free for a direct
// leaf apply to sit at the correct age position.
func (t *Tree) applyOversized(path []level, id node.UnitID, buf []byte, m node.Msg) error {
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return fmt.Errorf("%w: oversized apply exceeded depth %d", ErrCorrupt, maxDepth)
		}
		idx, child, err := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tcFn)
		if err != nil {
			return t.verdict(id, err)
		}
		if err := t.checkTC(); err != nil {
			return err
		}
		cid, cbuf, cleaf, err := t.writableNode(child)
		if err != nil {
			return err
		}
		if cid != child {
			t.branch.SetChild(&t.cfg, buf, idx, cid)
		}
		path = append(path, level{id: id, idx: idx, buf: buf})
		if cleaf {
			return t.applyMsgAtLeaf(path, cid, cbuf, m)
		}
		has, n, err := t.bufferState(cbuf)
		if err != nil {
			return t.verdict(cid, err)
		}
		if has || n > 0 {
			// Message-free means BOTH runs: sidecar residency is
			// buffered content exactly like the in-page run.
			deep, err := t.drain(path, cid, cbuf)
			if err != nil {
				return err
			}
			if deep {
				// Structure changed under us; the message is still
				// undelivered — re-enter it whole.
				t.noteReinjectRound()
				return t.reinject(m)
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
