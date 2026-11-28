package node

// The node tier's mutating drains and the sidecar unlink are test
// oracles: the tree drains through read-only collection plus
// ResetBuffer (its delivery splices separators into the page
// mid-drain, which an in-place drain cannot survive, and a committed
// sidecar is never rewritten), so these have no production caller.
// They read back a page's buffer — merged with a depth-1 sidecar's
// through the production merged run, the one the tree reads — and
// empty the runs for the next round.

// DrainBuffer yields every buffered message in key order, arrival-stable
// within a key, then empties the buffer and resets the fence. With a
// sidecar linked it is a no-op: draining the newer in-page run alone
// would apply writes below out of order against the older sidecar run —
// DrainSpilled is the only legal drain then.
func (l BranchBuffered) DrainBuffer(c *Config, page []byte, sink func(Msg)) {
	if !owns(page, l.Type()) || linked(page) {
		return
	}
	lo, hi, ok, _ := windowOf(c, page)
	if !ok {
		return
	}
	cnt := runCount(page, hi)
	for i := 0; i < cnt; i++ {
		m, ok := runAt(page, lo, hi, i)
		if !ok {
			panic("oracle drain: message outside its run")
		}
		sink(m)
	}
	initBuffer(c, page)
}

// DrainSpilled yields both runs merged in key order — the sidecar's
// entries first on equal keys (they are strictly older), arrival-stable
// overall — then empties both and resets the fence. The sink receives
// views into the two pages and must not write either while the
// drain runs. The merge is the tree's own: MergedRun over the
// one-page chain. The sidecar stays linked and its chain is depth 1
// (the oracle refuses chains — the tree tier drains them);
// ClearSidecar unlinks it.
func (l BranchBuffered) DrainSpilled(c *Config, page []byte, side []byte, sc *Scratch, sink func(Msg)) {
	if !owns(page, l.Type()) || !linked(page) {
		return
	}
	_, sideHi, ok, _ := sidecarRun(c, side)
	if !ok {
		return
	}
	if SidecarNext(side) != 0 {
		// Chain-blind by construction: draining through this API at
		// depth >= 2 would silently lose the tail.
		return
	}
	if _, _, ok, _ := windowOf(c, page); !ok {
		return
	}
	// At depth 1 (len(chain) == 1), MergedRun performs a single two-run
	// merge directly into dst without touching sc.mergedBuf, so sc.merged
	// serves as the warm caller-owned destination buffer with zero globals.
	chain := [1]ChainPage{{Buf: side}}
	sc.merged = mergedRun(l, c, page, chain[:], sc, sc.merged[:0])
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
	if bufferCount(l, c, page) != 0 || sidecarCount(c, side) != 0 {
		return false
	}
	page[1] &^= flagBufferSidecar
	initBuffer(c, page)
	return true
}
