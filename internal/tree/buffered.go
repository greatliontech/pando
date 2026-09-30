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
		// The chain is newest-first from the head: the first hit is
		// the newest buffered version below the in-page run.
		sid, has := t.bb.Sidecar(&t.cfg, b)
		for walked := 0; has; walked++ {
			if walked > maxSidecarWalk {
				return nil, false, fmt.Errorf("%w: sidecar chain exceeds %d pages", ErrCorrupt, maxSidecarWalk)
			}
			sb, err := t.sidecarPage(sid)
			if err != nil {
				return nil, false, err
			}
			if m, found := node.SidecarRead(&t.cfg, sb, key); found {
				return resolveMsg(m)
			}
			sid = node.SidecarNext(sb)
			has = sid != 0
		}
		id = t.branch.Descend(&t.cfg, b, key, t.tc)
		if err := t.checkTC(); err != nil {
			return nil, false, err
		}
	}
}

// sidecarPage fetches and type-checks a linked sidecar page.
func (t *Tree) sidecarPage(id node.UnitID) ([]byte, error) {
	b, err := t.page(id)
	if err != nil {
		return nil, err
	}
	if node.TypeOf(b) != node.PageBufferSidecar {
		return nil, fmt.Errorf("%w: page %d type %#x is not a buffer sidecar", ErrCorrupt, id, node.TypeOf(b))
	}
	return b, nil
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
func (t *Tree) enqueue(path []level, id node.UnitID, buf []byte, m node.Msg) error {
	if t.bb.AppendMessage(&t.cfg, buf, m) {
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
		if _, has := t.bb.Sidecar(&t.cfg, buf); !has {
			deep, err := t.drainFullest(path, id, buf)
			if err != nil {
				return err
			}
			if deep {
				t.reinjects++
				return t.reinject(m)
			}
			if t.bb.AppendMessage(&t.cfg, buf, m) {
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

// spill absorbs m through the sidecar: an armed sidecar takes the
// current in-page run (SpillMessage merges it older-side) and m lands
// in the emptied window; an unarmed page arms one first — the run is
// collected, the buffer reset (SetSidecar binds empty-to-empty), the
// run replayed, and the append/spill retried. ok=false with the
// buffer's CONTENT preserved (possibly redistributed across the two
// runs) means the sidecar is full too: the caller must drain.
func (t *Tree) spill(id node.UnitID, buf []byte, m node.Msg) (ok bool, err error) {
	if sid, has := t.bb.Sidecar(&t.cfg, buf); has {
		side, hid, err := t.writableSidecar(buf, sid)
		if err != nil {
			return false, err
		}
		if t.bb.SpillMessage(&t.cfg, buf, side, &t.sc, m) {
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
		if !t.bb.RelinkSidecar(&t.cfg, buf, nsid) {
			return false, fmt.Errorf("%w: relink of chain head on an unlinked page", ErrCorrupt)
		}
		return t.bb.SpillMessage(&t.cfg, buf, nside, &t.sc, m), nil
	}
	// Arm: the buffer must be empty for the id field to take its slot,
	// so collect, reset, bind, replay.
	msgs := copyRun(t.inPageRun(buf))
	sid, side, err := t.newSidecar()
	if err != nil {
		return false, err
	}
	t.bb.ResetBuffer(&t.cfg, buf)
	if !t.bb.SetSidecar(&t.cfg, buf, side, sid) {
		// The gap cannot hold the id field (REQ-format-buffer-window
		// bounds bookkeeping to the gap): put the run back and report
		// unspillable. The replay cannot fail — the window is exactly
		// the one the run occupied.
		t.retireNode(sid)
		for _, r := range msgs {
			if !t.bb.AppendMessage(&t.cfg, buf, r) {
				return false, fmt.Errorf("%w: buffered run replay overflowed its own window", ErrCorrupt)
			}
		}
		return false, nil
	}
	for _, r := range msgs {
		if t.bb.AppendMessage(&t.cfg, buf, r) {
			continue
		}
		if t.bb.SpillMessage(&t.cfg, buf, side, &t.sc, r) {
			continue
		}
		// The sidecar cannot hold this run's shape (an oversized
		// message, or the merged spill overflowing the sidecar
		// window): revert to the plain full buffer — the replay into
		// the original window cannot fail — and let the caller drain.
		if sid2, had := t.bb.ResetBuffer(&t.cfg, buf); had {
			if err := t.retireChain(sid2); err != nil {
				return false, err
			}
		}
		for _, r2 := range msgs {
			if !t.bb.AppendMessage(&t.cfg, buf, r2) {
				return false, fmt.Errorf("%w: buffered run replay overflowed its own window", ErrCorrupt)
			}
		}
		return false, nil
	}
	if t.bb.AppendMessage(&t.cfg, buf, m) {
		return true, nil
	}
	// m itself cannot be placed (the sidecar is full, or m alone
	// exceeds the window): the buffer's content is preserved across
	// the two runs; the caller drains the merged view.
	return t.bb.SpillMessage(&t.cfg, buf, side, &t.sc, m), nil
}

// writableSidecar shadows the linked sidecar page for this batch and
// relinks the branch to the shadow.
func (t *Tree) writableSidecar(buf []byte, sid node.UnitID) ([]byte, node.UnitID, error) {
	if b := t.w.Writable(sid, t.runUnits); b != nil {
		return b, sid, nil
	}
	if _, err := t.sidecarPage(sid); err != nil {
		return nil, 0, err
	}
	nid, nb, err := t.w.Shadow(sid, t.runUnits)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	t.countUnits(t.runUnits, kindSidecar)
	t.retireNode(sid)
	if !t.bb.RelinkSidecar(&t.cfg, buf, nid) {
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

// chainPage is one resolved sidecar chain element, newest-first.
type chainPage struct {
	id  node.UnitID
	buf []byte
}

// chain resolves the sidecar chain from its head id, newest-first.
func (t *Tree) chain(head node.UnitID) ([]chainPage, error) {
	if head == 0 {
		// A linked chain always has a head: the sidecar flag with no
		// page behind it is a malformed branch, refused like any other
		// corrupt chain — never read as an empty chain.
		return nil, fmt.Errorf("%w: sidecar chain linked at unit 0", ErrCorrupt)
	}
	var out []chainPage
	for sid := head; sid != 0; {
		if len(out) > maxSidecarWalk {
			return nil, fmt.Errorf("%w: sidecar chain exceeds %d pages", ErrCorrupt, maxSidecarWalk)
		}
		sb, err := t.sidecarPage(sid)
		if err != nil {
			return nil, err
		}
		out = append(out, chainPage{id: sid, buf: sb})
		sid = node.SidecarNext(sb)
	}
	return out, nil
}

// retireChain retires every page of the sidecar chain at head — the
// drain's disposal: a drain that retires only the head leaks the tail
// from reclamation (REQ-core-reclaim-safety's walk completeness).
func (t *Tree) retireChain(head node.UnitID) error {
	pages, err := t.chain(head)
	if err != nil {
		return err
	}
	for _, p := range pages {
		t.retireNode(p.id)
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
	msgs, err := t.collectAllMsgs(buf)
	if err != nil {
		return false, err
	}
	if sid, had := t.bb.ResetBuffer(&t.cfg, buf); had {
		if err := t.retireChain(sid); err != nil {
			return false, err
		}
	}
	return t.deliver(path, id, buf, msgs, nil)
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
	msgs, err := t.collectAllMsgs(buf)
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
			idx, _ := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tc)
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
		bidx, _ := t.branch.DescendIdx(&t.cfg, buf, msgs[lo].Key, t.tc)
		if err := t.checkTC(); err != nil {
			return false, err
		}
		for hi < len(msgs) {
			idx, _ := t.branch.DescendIdx(&t.cfg, buf, msgs[hi].Key, t.tc)
			if err := t.checkTC(); err != nil {
				return false, err
			}
			if idx != bidx {
				break
			}
			hi++
		}
	}
	if sid, had := t.bb.ResetBuffer(&t.cfg, buf); had {
		if err := t.retireChain(sid); err != nil {
			return false, err
		}
	}
	keep := make([]node.Msg, 0, len(msgs)-(hi-lo))
	keep = append(keep, msgs[:lo]...)
	keep = append(keep, msgs[hi:]...)
	deep, err = t.deliver(path, id, buf, msgs[lo:hi], keep)
	if err != nil || deep {
		return deep, err
	}
	for _, k := range keep {
		if t.bb.AppendMessage(&t.cfg, buf, k) {
			continue
		}
		// Band delivery can splice a separator into THIS page in place
		// (a leaf split below that stays non-deep), and the splice
		// shrinks the buffer window — the kept run is not guaranteed
		// to re-fit. Reinjecting at the root would position old
		// messages as newest (ancestors may hold newer same-key
		// residue), and delivering only the unappended tail would
		// split a same-key group across the append/deliver boundary —
		// so the whole kept run goes DOWN instead: reset (discarding
		// the appended prefix; keep still holds every message in run
		// order) and deliver it all one level, exactly a full drain of
		// the remainder. Downward motion preserves position-is-age.
		// Still sidecar-free: non-deep band delivery cannot have
		// enqueued into this page (arming happens only via enqueue,
		// and re-entry into this page implies a deep return earlier).
		if sid, had := t.bb.ResetBuffer(&t.cfg, buf); had {
			// Sidecar-free by the argument above; uniform chain
			// disposal as belt (a silent discard would leak if the
			// argument ever weakens).
			if err := t.retireChain(sid); err != nil {
				return false, err
			}
		}
		d2, err := t.deliver(path, id, buf, keep, nil)
		return deep || d2, err
	}
	return deep, nil
}

// deliver routes msgs one level down from the branch at (id, buf).
// keepers are undelivered messages the CALLER still owns; on a
// structural change they re-enter at the root along with the
// undelivered tail, because the caller's held page can no longer
// re-append them safely.
func (t *Tree) deliver(path []level, id node.UnitID, buf []byte, msgs, keepers []node.Msg) (deep bool, err error) {
	for i := 0; i < len(msgs); i++ {
		snap := t.structGen
		m := msgs[i]
		idx, child := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tc)
		if err := t.checkTC(); err != nil {
			return deep, err
		}
		cid, cbuf, cleaf, err := t.writableNode(child)
		if err != nil {
			return deep, err
		}
		if cid != child {
			t.branch.SetChild(&t.cfg, buf, idx, cid)
		}
		childPath := append(path, level{id: id, idx: idx, buf: buf})
		if cleaf {
			if err := t.applyMsgAtLeaf(childPath, cid, cbuf, m); err != nil {
				return deep, err
			}
		} else if err := t.enqueue(childPath, cid, cbuf, m); err != nil {
			return deep, err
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
			for _, rem := range keepers {
				if err := t.reinject(rem); err != nil {
					return deep, err
				}
			}
			return deep, nil
		}
	}
	return deep, nil
}

// mergedRunView returns the borrowed merged view of a sidecar-extended
// buffer: key order, older runs' entries first on equal keys — per-key
// arrival order across the in-page run and every chain run (run age is
// chain position: the in-page run is newest, each chain page's run is
// newer than its next's). nil with no error when the page carries no
// sidecar (callers use the in-page run directly). Borrowed: the Msg
// slices point into the pages.
func (t *Tree) mergedRunView(buf []byte) ([]node.Msg, error) {
	sid, has := t.bb.Sidecar(&t.cfg, buf)
	if !has {
		return nil, nil
	}
	pages, err := t.chain(sid)
	if err != nil {
		return nil, err
	}
	// The runs oldest-first — chain tail .. chain head, then the
	// in-page run — collected into the scratch and folded through the
	// node tier's two-run merge, the accumulated older runs on the
	// merge's older side each time, so an equal key resolves to its
	// oldest holder. Each message is decoded once. The fold ping-pongs
	// between the returned slice and a scratch buffer so it never
	// writes the one it reads, phased so the last merge lands in the
	// returned slice; the scratch buffer is touched only past two
	// runs (a chain deeper than one). Only the returned slice
	// allocates: the collection and the ping-pong ride the scratch,
	// which the caller's next spill or view may reuse.
	total := t.bb.BufferCount(&t.cfg, buf)
	for _, p := range pages {
		total += node.SidecarCount(&t.cfg, p.buf)
	}
	all := t.sc.Msgs(total)
	bounds := t.sc.Bounds(len(pages) + 1) // each run's end in all, oldest-first
	for i := len(pages) - 1; i >= 0; i-- {
		sb := pages[i].buf
		for j, n := 0, node.SidecarCount(&t.cfg, sb); j < n; j++ {
			all = append(all, node.SidecarAt(&t.cfg, sb, j))
		}
		bounds = append(bounds, len(all))
	}
	for j, n := 0, t.bb.BufferCount(&t.cfg, buf); j < n; j++ {
		all = append(all, t.bb.BufferAt(&t.cfg, buf, j))
	}
	bounds = append(bounds, len(all))
	// A linked chain has at least one page, so there is at least one
	// merge and the result never aliases the scratch.
	out := make([]node.Msg, 0, total)
	acc := all[:bounds[0]]
	merges := len(bounds) - 1
	target, other := out, []node.Msg(nil)
	if merges > 1 {
		other = t.sc.Merged(total)
		if merges%2 == 0 {
			target, other = other, target
		}
	}
	for i := 1; i < len(bounds); i++ {
		acc = node.MergeMsgs(target[:0], acc, all[bounds[i-1]:bounds[i]])
		target, other = other, acc
	}
	return acc, nil
}

// runView is a branch page's buffered run for read-only iteration,
// key-sorted, arrival-stable: the in-page run read through BufferAt —
// zero-copy, borrowing the page — when no sidecar is linked, or the
// merged view when one is: a freshly allocated slice whose messages
// borrow the branch page and every chain page. Messages borrow either
// way; a caller that outlives the pages copies (copyRun).
type runView struct {
	t    *Tree
	page []byte
	msgs []node.Msg // the merged view; nil reads the in-page run
	n    int
}

// Len is the run's message count.
func (v runView) Len() int { return v.n }

// At returns message i of the run.
func (v runView) At(i int) node.Msg {
	if v.msgs != nil {
		return v.msgs[i]
	}
	return v.t.bb.BufferAt(&v.t.cfg, v.page, i)
}

// inPageRun views the in-page run alone — for the paths that know no
// sidecar is linked (the arm, which spills into a fresh one).
func (t *Tree) inPageRun(b []byte) runView {
	return runView{t: t, page: b, n: t.bb.BufferCount(&t.cfg, b)}
}

// bufferedRun resolves a branch page's whole buffered run: the
// in-page run alone, or merged with the sidecar chain's when one is
// linked.
func (t *Tree) bufferedRun(b []byte) (runView, error) {
	view, err := t.mergedRunView(b)
	if err != nil {
		return runView{}, err
	}
	if view != nil {
		return runView{t: t, page: b, msgs: view, n: len(view)}, nil
	}
	return t.inPageRun(b), nil
}

// copyRun deep-copies a run: delivery splices separators into the
// very page a run borrows from, relocating the gap the messages live
// in, and a chain's pages retire under the drain.
func copyRun(v runView) []node.Msg {
	out := make([]node.Msg, v.Len())
	for i := range out {
		m := v.At(i)
		out[i] = node.Msg{Op: m.Op, Key: bytes.Clone(m.Key), Val: bytes.Clone(m.Val)}
	}
	return out
}

// collectAllMsgs deep-copies the whole buffered run — merged with the
// sidecar chain's when one is linked.
func (t *Tree) collectAllMsgs(buf []byte) ([]node.Msg, error) {
	v, err := t.bufferedRun(buf)
	if err != nil {
		return nil, err
	}
	return copyRun(v), nil
}

// applyMsgAtLeaf applies one message to a leaf through the ordinary
// upsert/delete machinery; path's last element is the leaf's parent.
// Structural changes surface through the pathChanged signal, raised by
// pushSep and removeEmpty themselves.
func (t *Tree) applyMsgAtLeaf(path []level, leafID node.UnitID, leafBuf []byte, m node.Msg) error {
	switch m.Op {
	case opPut:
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
func (t *Tree) applyOversized(path []level, id node.UnitID, buf []byte, m node.Msg) error {
	for depth := 0; ; depth++ {
		if depth > maxDepth {
			return fmt.Errorf("%w: oversized apply exceeded depth %d", ErrCorrupt, maxDepth)
		}
		idx, child := t.branch.DescendIdx(&t.cfg, buf, m.Key, t.tc)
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
		if _, has := t.bb.Sidecar(&t.cfg, cbuf); has || t.bb.BufferCount(&t.cfg, cbuf) > 0 {
			// Message-free means BOTH runs: sidecar residency is
			// buffered content exactly like the in-page run.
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
