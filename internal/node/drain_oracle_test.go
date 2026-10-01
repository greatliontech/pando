package node

// The node tier's mutating drains and the sidecar unlink are test
// oracles: the tree drains through read-only collection plus
// ResetBuffer (its delivery splices separators into the page
// mid-drain, which an in-place drain cannot survive, and a committed
// sidecar is never rewritten), so these have no production caller.
// They read back a page's buffer — merged with a depth-1 sidecar's —
// in the order the tree would, through the same primitives, and empty
// the runs for the next round.

// DrainBuffer yields every buffered message in key order, arrival-stable
// within a key, then empties the buffer and resets the fence. With a
// sidecar linked it is a no-op: draining the newer in-page run alone
// would apply writes below out of order against the older sidecar run —
// DrainSpilled is the only legal drain then.
func (l BranchBuffered) DrainBuffer(c *Config, page []byte, sink func(Msg)) {
	if !owns(page, l.Type()) || linked(page) {
		return
	}
	lo, hi, ok := bufWindow(c, page)
	if !ok {
		return
	}
	cnt := runCount(page, hi)
	for i := 0; i < cnt; i++ {
		sink(runAt(page, lo, hi, i))
	}
	initBuffer(c, page)
}

// DrainSpilled yields both runs merged in key order — the sidecar's
// entries first on equal keys (they are strictly older), arrival-stable
// overall — then empties both and resets the fence. The sink receives
// views into the two pages and must not write either while the
// drain runs. The drain collects both runs' views into sc and
// merges them there, so it allocates nothing after the first use of
// a scratch. The sidecar stays
// linked and its chain is depth 1 (both refuse chains — the tree
// tier owns chain drains); ClearSidecar unlinks it.
func (l BranchBuffered) DrainSpilled(c *Config, page []byte, side []byte, sc *Scratch, sink func(Msg)) {
	if !owns(page, l.Type()) || !linked(page) {
		return
	}
	sideLo, sideHi, ok := sidecarRun(c, side)
	if !ok {
		return
	}
	if SidecarNext(side) != 0 {
		// Chain-blind by construction: draining through this API at
		// depth >= 2 would silently lose the tail. The tree tier
		// drains chains via its own merged collection.
		return
	}
	lo, hi, ok := bufWindow(c, page)
	if !ok {
		return
	}
	inCnt := runCount(page, hi)
	sideCnt := runCount(side, sideHi)
	if cap(sc.msgs) < sideCnt+inCnt {
		sc.msgs = make([]Msg, 0, sideCnt+inCnt)
	}
	if cap(sc.merged) < sideCnt+inCnt {
		sc.merged = make([]Msg, 0, sideCnt+inCnt)
	}
	sc.msgs = collectRun(sc.msgs[:0], side, sideLo, sideHi)
	sc.msgs = collectRun(sc.msgs, page, lo, hi)
	sc.merged = MergeMsgs(sc.merged[:0], sc.msgs[:sideCnt], sc.msgs[sideCnt:])
	for _, m := range sc.merged {
		sink(m)
	}
	runReset(side, sideHi)
	initBuffer(c, page)
}

// ClearSidecar unlinks the sidecar. Both runs must be empty (drained);
// the caller owns retiring the sidecar page.
func (l BranchBuffered) ClearSidecar(c *Config, page []byte, side []byte) bool {
	if !owns(page, l.Type()) || !linked(page) {
		return false
	}
	if SidecarNext(side) != 0 {
		return false // chain-blind: unlinking the head would orphan the tail
	}
	if l.BufferCount(c, page) != 0 || SidecarCount(c, side) != 0 {
		return false
	}
	page[1] &^= flagBufferSidecar
	initBuffer(c, page)
	return true
}
