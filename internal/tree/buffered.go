package tree

import (
	"bytes"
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
// mid-drain: InsertSep/DeleteSep on a buffered page require an empty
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
		if isLeaf {
			v, ve, ok := t.leaf.Search(&t.cfg, b, key, &t.kb, t.tc)
			if err := t.checkTC(); err != nil {
				return nil, false, err
			}
			if !ok {
				return nil, false, nil
			}
			if ve != nil {
				ext, err := t.extent(ve.Page, ve.Len)
				if err != nil {
					return nil, false, err
				}
				return ext, true, nil
			}
			return v, true, nil
		}
		if m, found := t.bb.BufferRead(&t.cfg, b, key); found {
			return resolveMsg(m)
		}
		if _, has := t.bb.Sidecar(&t.cfg, b); has {
			return nil, false, errSidecarUnconsumed(id)
		}
		id = t.branch.Descend(&t.cfg, b, key, t.tc)
		if err := t.checkTC(); err != nil {
			return nil, false, err
		}
	}
}

// errSidecarUnconsumed refuses a sidecar-extended buffer: this build
// never arms sidecars (arming is a workload-gated flush policy; the
// wire capability stays complete and tested at the node tier), so an
// armed one is foreign or corrupt state, refused loudly rather than
// consumed half (the in-page run alone) or silently discarded.
func errSidecarUnconsumed(id node.PageID) error {
	return fmt.Errorf("%w: branch %d carries a sidecar-extended buffer, which this build does not consume", ErrCorrupt, id)
}

// resolveMsg turns the newest message for a key into Get's answer.
func resolveMsg(m node.Msg) ([]byte, bool, error) {
	switch m.Op {
	case opPut:
		return m.Val, true, nil
	case opDel:
		return nil, false, nil
	}
	return nil, false, fmt.Errorf("%w: buffered message carries unknown op %#x", ErrCorrupt, m.Op)
}

// putBuffered enqueues a put at the root buffer. A leaf-only tree has
// no buffer to enter and takes the plain path (its first split builds
// a buffered branch root, and subsequent writes buffer).
func (t *Tree) putBuffered(key, val []byte) error {
	if t.root == 0 {
		return t.putPlain(key, val)
	}
	if _, isLeaf, err := t.nodePage(t.root); err != nil {
		return err
	} else if isLeaf {
		return t.putPlain(key, val)
	}
	t.reinjects = 0
	return t.enqueueRoot(node.Msg{Op: opPut, Key: key, Val: val})
}

// delBuffered reports presence through the buffers (a read), then
// enqueues the delete message.
func (t *Tree) delBuffered(key []byte) (bool, error) {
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
	t.reinjects = 0
	return true, t.enqueueRoot(node.Msg{Op: opDel, Key: key})
}

// enqueueRoot shadows the root and enqueues m at its buffer.
func (t *Tree) enqueueRoot(m node.Msg) error {
	id, buf, err := t.writableNode(t.root)
	if err != nil {
		return err
	}
	t.root = id
	t.dirty = true
	if node.TypeOf(buf) == t.leaf.Type() {
		// The tree collapsed to a lone leaf (drain-applied deletes can
		// remove every branch); apply directly.
		return t.applyMsgPlain(m)
	}
	return t.enqueue(nil, id, buf, m)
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

// enqueue places m in the buffer of the branch at (id, buf), draining
// it first when full; path holds the branch's ancestors (top-down).
func (t *Tree) enqueue(path []level, id node.PageID, buf []byte, m node.Msg) error {
	if t.bb.AppendMessage(&t.cfg, buf, m) {
		// No ancestor widening: the node-tier append widened THIS
		// page's suffix bounds, and every ancestor already widened when
		// the message passed through it (all messages enter at the root
		// and only ever move down the path whose bounds they walked;
		// bounds never narrow in place, and the rebuild sites recompute
		// only over empty buffers by the drain discipline).
		return nil
	}
	deep, err := t.drain(path, id, buf)
	if err != nil {
		return err
	}
	if deep {
		// The branch (or an ancestor) split under the drain: routing
		// through the held page is stale. Re-enter from the root.
		t.reinjects++
		return t.reinject(m)
	}
	if t.bb.AppendMessage(&t.cfg, buf, m) {
		return nil
	}
	// The message alone does not fit an empty buffer: apply it directly
	// below this (just-drained) branch, draining the rest of its path.
	return t.applyOversized(path, id, buf, m)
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
func (t *Tree) drain(path []level, id node.PageID, buf []byte) (deep bool, err error) {
	if _, has := t.bb.Sidecar(&t.cfg, buf); has {
		// Draining a sidecar-extended buffer would have to consume the
		// older run too; losing it silently is corruption-grade. This
		// build never arms sidecars, so an armed one IS foreign state.
		return false, errSidecarUnconsumed(id)
	}
	msgs := t.collectMsgs(buf)
	if sid, had := t.bb.ResetBuffer(&t.cfg, buf); had {
		t.w.Retire(sid)
	}
	for i := 0; i < len(msgs); i++ {
		snap := t.structGen
		m := msgs[i]
		idx, child := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tc)
		if err := t.checkTC(); err != nil {
			return deep, err
		}
		cid, cbuf, err := t.writableNode(child)
		if err != nil {
			return deep, err
		}
		if cid != child {
			t.branch.SetChild(&t.cfg, buf, idx, cid)
		}
		childPath := append(path, level{id: id, idx: idx, buf: buf})
		switch node.TypeOf(cbuf) {
		case t.leaf.Type():
			if err := t.applyMsgAtLeaf(childPath, cid, cbuf, m); err != nil {
				return deep, err
			}
		case t.branch.Type():
			if err := t.enqueue(childPath, cid, cbuf, m); err != nil {
				return deep, err
			}
		default:
			return deep, fmt.Errorf("%w: page %d type %#x under a buffered drain", ErrCorrupt, cid, node.TypeOf(cbuf))
		}
		// pushSep and removeEmpty bump the structural-change counter: an
		// in-place splice keeps this page's routing valid, but a branch
		// split, root growth, or collapse moves separators this loop
		// cannot see. The per-frame snapshot comparison (never a
		// consumed flag) is what lets THIS frame notice a change raised
		// inside a nested drain — an outer frame blind to it would
		// deliver the rest through stale routing and silently lose
		// writes. Deliver the rest through fresh routing instead.
		if t.structGen != snap {
			deep = true
			t.reinjects++ // one ROUND: this drain's residue re-enters
			for _, rem := range msgs[i+1:] {
				if err := t.reinject(rem); err != nil {
					return deep, err
				}
			}
			return deep, nil
		}
	}
	return deep, nil
}

// collectMsgs deep-copies the in-page run: delivery splices separators
// into this very page, which relocates the gap the messages live in.
func (t *Tree) collectMsgs(buf []byte) []node.Msg {
	n := t.bb.BufferCount(&t.cfg, buf)
	out := make([]node.Msg, n)
	for i := 0; i < n; i++ {
		m := t.bb.BufferAt(&t.cfg, buf, i)
		out[i] = node.Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)}
	}
	return out
}

// applyMsgAtLeaf applies one message to a leaf through the ordinary
// upsert/delete machinery; path's last element is the leaf's parent.
// Structural changes surface through the pathChanged signal, raised by
// pushSep and removeEmpty themselves.
func (t *Tree) applyMsgAtLeaf(path []level, leafID node.PageID, leafBuf []byte, m node.Msg) error {
	switch m.Op {
	case opPut:
		e, err := t.buildEntry(m.Key, m.Val)
		if err != nil {
			return err
		}
		_, _, _, err = t.upsertLeaf(path, leafBuf, leafID, false, e, m.Key)
		return err
	case opDel:
		freed, ok := t.leaf.Delete(&t.cfg, leafBuf, &t.sc, m.Key, t.tc)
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
		if node.Count(leafBuf) == 0 {
			return t.removeEmpty(path, leafID)
		}
		return nil
	}
	return fmt.Errorf("%w: buffered message carries unknown op %#x", ErrCorrupt, m.Op)
}

// applyOversized applies a message too large for an empty buffer:
// direct descent below the just-drained branch, draining every buffered
// branch it passes — the whole path must be message-free for a direct
// leaf apply to sit at the correct age position.
func (t *Tree) applyOversized(path []level, id node.PageID, buf []byte, m node.Msg) error {
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return fmt.Errorf("%w: oversized apply exceeded depth %d", ErrCorrupt, maxDepth)
		}
		idx, child := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tc)
		if err := t.checkTC(); err != nil {
			return err
		}
		cid, cbuf, err := t.writableNode(child)
		if err != nil {
			return err
		}
		if cid != child {
			t.branch.SetChild(&t.cfg, buf, idx, cid)
		}
		path = append(path, level{id: id, idx: idx, buf: buf})
		if node.TypeOf(cbuf) == t.leaf.Type() {
			return t.applyMsgAtLeaf(path, cid, cbuf, m)
		}
		if t.bb.BufferCount(&t.cfg, cbuf) > 0 {
			deep, err := t.drain(path, cid, cbuf)
			if err != nil {
				return err
			}
			if deep {
				// Structure changed under us; the message is still
				// undelivered — re-enter it whole.
				t.reinjects++
				return t.reinject(m)
			}
		}
		id, buf = cid, cbuf
	}
}

// applyMsgPlain applies a message through the plain write path — the
// lone-leaf-root case, where no buffers exist.
func (t *Tree) applyMsgPlain(m node.Msg) error {
	switch m.Op {
	case opPut:
		return t.putPlain(m.Key, m.Val)
	case opDel:
		_, err := t.delPlain(m.Key)
		return err
	}
	return fmt.Errorf("%w: buffered message carries unknown op %#x", ErrCorrupt, m.Op)
}
