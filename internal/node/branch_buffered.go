package node

import "bytes"

// BranchBuffered is the segregated branch with a message buffer: a
// bit-valid segregated page whose buffer occupies only the free gap
// between the suffix heap and the pointer array, all bookkeeping inside
// the region — descending the page never reads buffer state and an empty
// buffer costs nothing (the epsilon=1 zero-tax identity holds by
// construction). A page whose gap cannot hold even the bookkeeping
// carries no buffer state at all: writing meta below the window would
// stomp the suffix heap and silently break the descend identity.
//
// The buffer is one sorted run in key order, arrival-stable within a
// key: run meta [Count u16][Bytes u16] at the region top, a u16 offset
// table growing down from the meta, message bytes packing up from the
// region base. Messages encode as [Op u8][KLen u16][VLen u16][key][val];
// Op is opaque here — its vocabulary belongs to the tree tier.
//
// The optional fence — [MinLen u8][MaxLen u8][min 24B][max 24B] below
// the pointer array — is a conservative key-prefix band consulted before
// searching the run; it widens on append and resets only when the buffer
// empties. Its presence is recorded in the page flags byte, so the page
// is self-describing regardless of the open-time configuration.
//
// Separator splice on a buffered page requires an empty buffer: a splice
// moves both window ends, so the tree drains first (a branch split or
// child change follows a drain in the B-epsilon flow anyway). The buffer
// window re-initializes at the new geometry after the splice.
type BranchBuffered struct{}

func (BranchBuffered) Type() byte                          { return PageBranchSegBuffer }
func (BranchBuffered) Ptr0(c *Config, page []byte) UnitID  { return ptr0(c, page) }
func (BranchBuffered) SepCount(_ *Config, page []byte) int { return pageCount(page) }

func (l BranchBuffered) Descend(c *Config, page []byte, key []byte, tc TailCompare) (UnitID, error) {
	_, child, err := segbDescendIdx(c, page, key, tc, 0)
	return child, err
}

func (l BranchBuffered) DescendIdx(c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID, error) {
	return segbDescendIdx(c, page, key, tc, 0)
}

func (l BranchBuffered) SepAt(c *Config, page []byte, i int, kb *[]byte) (Sep, error) {
	return segbSepAt(c, page, i, kb, 0)
}

func (l BranchBuffered) DecodeAll(c *Config, page []byte, kb *[]byte, sink func(s Sep)) error {
	return segbDecodeAll(c, page, kb, sink, 0)
}

// errBuf* are the buffered branch's and the sidecar's verdicts: a
// window or run table outside its region, a message outside its
// run, a fence band longer than its block, an index past the run.
const (
	errBufShort  StructError = "type 0x5 page: short page"
	errBufWindow StructError = "type 0x5 page: buffer window outside the content"
	errBufRun    StructError = "type 0x5 page: message run outside its window"
	errBufFence  StructError = "type 0x5 page: fence band longer than its block"
	errBufIndex  StructError = "type 0x5 page: message index past the run"
	errSideShort StructError = "type 0x7 page: short page"
	errSideRun   StructError = "type 0x7 page: message run outside its window"
	errSideIndex StructError = "type 0x7 page: message index past the run"
)

// SetChild overwrites separator idx's child pointer in place (-1 names
// Ptr0), guarding for PageBranchSegBuffer without disturbing the buffer gap.
func (l BranchBuffered) SetChild(c *Config, page []byte, idx int, child UnitID) {
	segbSetChild(c, page, l.Type(), idx, child)
}

// flagBufferFence marks a fence-carrying buffer in the page flags byte;
// flagBufferSidecar marks a buffer extended into a sidecar page — both
// shift where the gap region's bookkeeping sits, so readers derive the
// window from the flags alone. flagFenceArmed marks the fence band
// valid: armed by the first widen, cleared by every reset. An all-zero
// band cannot double as "unset" because zero-length message keys are
// legal.
// flagSubtreeBuffered is a conservative bit on 0x05 buffered branches:
// set whenever the page holds any in-page message or linked sidecar OR
// any descendant 0x05 branch may hold buffered messages. Clear guarantees
// the entire subtree has zero buffered messages.
const (
	flagBufferFence     = 0x01
	flagBufferSidecar   = 0x02
	flagFenceArmed      = 0x04
	flagSubtreeBuffered = 0x08
)

// linked reports whether an owned buffered page carries a sidecar link
// (flagBufferSidecar): the sidecar-id field is present below the fence
// block and the in-page run is the newest of a chain.
func linked(page []byte) bool { return len(page) >= 2 && page[1]&flagBufferSidecar != 0 }

// fenced reports whether an owned buffered page carries the fence block
// (flagBufferFence) directly below the pointer array.
func fenced(page []byte) bool { return len(page) >= 2 && page[1]&flagBufferFence != 0 }

// armed reports whether a fenced page's fence band holds valid
// bounds (flagFenceArmed): set by the first widen, cleared by a reset;
// an unarmed fence never skips.
func armed(page []byte) bool { return len(page) >= 2 && page[1]&flagFenceArmed != 0 }

func subtreeBuffered(page []byte) bool { return len(page) >= 2 && page[1]&flagSubtreeBuffered != 0 }

// SubtreeBuffered reports whether a buffered branch page conservatively
// indicates buffered messages in this page or its subtree.
func SubtreeBuffered(page []byte) bool {
	return owns(page, PageBranchSegBuffer) && subtreeBuffered(page)
}

// SetSubtreeBuffered sets or clears the conservative subtree-buffered bit on
// an owned writable buffered branch page.
func SetSubtreeBuffered(page []byte, v bool) {
	if !owns(page, PageBranchSegBuffer) {
		return
	}
	if v {
		page[1] |= flagSubtreeBuffered
	} else {
		page[1] &^= flagSubtreeBuffered
	}
}

// Msg is one buffered write awaiting application further down the tree.
type Msg struct {
	Op       byte
	Key, Val []byte
}

const (
	fenceLen   = 24
	fenceBlock = 2 + 2*fenceLen
)

func msgSize(m Msg) int { return 5 + len(m.Key) + len(m.Val) }

func putMsg(dst []byte, m Msg) int {
	dst[0] = m.Op
	le.PutUint16(dst[1:], uint16(len(m.Key)))
	le.PutUint16(dst[3:], uint16(len(m.Val)))
	copy(dst[5:], m.Key)
	copy(dst[5+len(m.Key):], m.Val)
	return msgSize(m)
}

func getMsg(src []byte) (Msg, int, bool) {
	if len(src) < 5 {
		return Msg{}, 0, false
	}
	kl := int(le.Uint16(src[1:]))
	vl := int(le.Uint16(src[3:]))
	if 5+kl+vl > len(src) {
		return Msg{}, 0, false
	}
	return Msg{Op: src[0], Key: src[5 : 5+kl], Val: src[5+kl : 5+kl+vl]}, 5 + kl + vl, true
}

// bufBase bounds the separator directory and suffix heap via segbDirAt
// (selecting the 4-byte head stride when inspecting a 0x04 fixture) and
// returns the free gap's low edge (hb + heapEnd == DataEnd) and trailer
// base (the pointer array's low edge, from which the fence block, the
// sidecar-id field and the buffer window are all laid out downward).
func bufBase(c *Config, page []byte) (lo, base int, ok bool) {
	headStride := 0
	if page[0] == PageBranchSegBase {
		headStride = head4Size
	}
	_, _, _, hb, heapEnd, ptrBase, _, dirOK := segbDirAt(c, page, headStride)
	if !dirOK {
		return 0, 0, false
	}
	return hb + heapEnd, ptrBase, true
}

// bufGeom is a buffered page's trailer geometry, read once from the
// flags, count, prefix and data end: the window [lo, hi) the run
// occupies, the pointer array's low edge base (the fence block and
// the sidecar-id field lie below it), and which of the two the page
// carries. Every offset a reader or writer then uses derives from
// these locals — never from a second read of the page's fields, which
// may have changed under a reader by then.
type bufGeom struct {
	lo, hi, base   int
	fenced, linked bool
}

// fenceOff is the fence block's offset — directly below the pointer
// array, above the sidecar-id field.
func (g bufGeom) fenceOff() int { return g.base - fenceBlock }

// sidOff is the sidecar-id field's offset: top of the buffer region,
// below the fence block when one is present.
func (g bufGeom) sidOff() int {
	off := g.base - 8
	if g.fenced {
		off -= fenceBlock
	}
	return off
}

// bufWindow is bufGeometry plus the run check: the run table the
// window holds must fit it, so that a run's message slots are then
// in-page by construction (each message is bounded by runAt). ok=false
// means the gap cannot hold even the bookkeeping: the page has no
// buffer state. A malformed directory/heap layout, or a run table the
// window cannot hold, is the structure's verdict.
func bufWindow(c *Config, page []byte) (g bufGeom, ok bool, err error) {
	// bufGeometry's body in line — one call per buffer read.
	if len(page) < c.PageSize {
		return g, false, errBufShort
	}
	var baseOK bool
	if g.lo, g.base, baseOK = bufBase(c, page); !baseOK {
		return g, false, errBufWindow
	}
	g.fenced, g.linked = fenced(page), linked(page)
	g.hi = g.base
	if g.fenced {
		g.hi -= fenceBlock
	}
	if g.linked {
		g.hi -= 8
	}
	if g.hi-4 < g.lo {
		return g, false, nil
	}
	if cnt := runCount(page, g.hi); 4+2*cnt > g.hi-g.lo {
		return g, false, errBufRun
	}
	return g, true, nil
}

// bufGeometry is the window's position alone — heap end (DataEnd) up
// to the trailer base, minus the fence block and the sidecar-id field
// when the page carries them. The resets read it — a reset
// establishes the run, so the bytes at the run meta are whatever the
// window held before (a flag flip moves the meta position) and are
// not a verdict's subject. bufBase bounds DataEnd == hb + heapEnd <=
// ptrBase <= contentEnd before deriving hi.
func bufGeometry(c *Config, page []byte) (g bufGeom, ok bool, err error) {
	if len(page) < c.PageSize {
		return g, false, errBufShort
	}
	var baseOK bool
	if g.lo, g.base, baseOK = bufBase(c, page); !baseOK {
		return g, false, errBufWindow
	}
	g.fenced, g.linked = fenced(page), linked(page)
	g.hi = g.base
	if g.fenced {
		g.hi -= fenceBlock
	}
	if g.linked {
		g.hi -= 8
	}
	return g, g.hi-4 >= g.lo, nil
}

// Sorted-run primitives over an arbitrary window [lo, hi) of b.

func runReset(b []byte, hi int) {
	le.PutUint16(b[hi-4:], 0)
	le.PutUint16(b[hi-2:], 0)
}

func runCount(b []byte, hi int) int { return int(le.Uint16(b[hi-4:])) }

// runMeta reads a run's trailer: its message count and its used
// content bytes — the one read for a site that sizes bytes against
// a run (the appends' fit, the spill's capacity); a site that needs
// the count alone reads runCount.
func runMeta(b []byte, hi int) (cnt, used int) {
	return runCount(b, hi), int(le.Uint16(b[hi-2:]))
}

// runAt decodes message i of the run over [lo, hi): ok=false when i
// is past the run or the message does not lie between its offset and
// the table's base.
func runAt(b []byte, lo, hi, i int) (Msg, bool) {
	// The count and the slot are this call's own reads: a count that
	// changed since the window was checked is re-bounded here.
	cnt := runCount(b, hi)
	tb := hi - 4 - 2*cnt // the table's base: no message reaches it
	if i < 0 || i >= cnt || tb < lo {
		return Msg{}, false
	}
	off := lo + int(le.Uint16(b[hi-4-2*(i+1):]))
	if off > tb {
		return Msg{}, false
	}
	m, _, ok := getMsg(b[off:tb])
	return m, ok
}

// collectRun appends the run's messages over [lo, hi) of b to dst in
// run order, as views into b — the one collection behind the spill
// and the tree tier's merged view.
func collectRun(dst []Msg, b []byte, lo, hi int) ([]Msg, bool) {
	// The count and the table's base are this walk's own reads, once.
	cnt := runCount(b, hi)
	tb := hi - 4 - 2*cnt
	if tb < lo {
		return dst, false
	}
	// A repeated offset can make individually readable messages
	// collectively much larger than their frame. Bound the payload
	// before any caller detaches it from the borrowed page.
	remaining := tb - lo
	for i := 0; i < cnt; i++ {
		off := lo + int(le.Uint16(b[hi-4-2*(i+1):]))
		if off > tb {
			return dst, false
		}
		m, n, ok := getMsg(b[off:tb])
		if !ok || n > remaining {
			return dst, false
		}
		remaining -= n
		dst = append(dst, m)
	}
	return dst, true
}

// detachMsgs copies each message's key and value bytes into arena and
// re-points the message at the copies — for a caller that will
// overwrite the pages its views borrow (the spill rewrites the
// sidecar it reads). Returns the arena.
func detachMsgs(msgs []Msg, arena []byte) []byte {
	for i := range msgs {
		m := &msgs[i]
		ks := len(arena)
		arena = append(arena, m.Key...)
		vs := len(arena)
		arena = append(arena, m.Val...)
		m.Key, m.Val = arena[ks:vs], arena[vs:]
	}
	return arena
}

// appendSidecarRun appends the sidecar page's run to dst as views
// into side — the merged run's collection of a chain run. A page that
// is not a sidecar appends nothing.
func appendSidecarRun(dst []Msg, c *Config, side []byte) ([]Msg, error) {
	lo, hi, ok, err := sidecarRun(c, side)
	if !ok || err != nil {
		return dst, err
	}
	dst, ok = collectRun(dst, side, lo, hi)
	if !ok {
		return dst, errSideRun
	}
	return dst, nil
}

// ChainPage is one resolved page of a sidecar chain: its id and its
// bytes. A chain resolves newest-first — the head the branch links,
// then each page's next — so a slice of them is the chain in link
// order.
type ChainPage struct {
	ID  UnitID
	Buf []byte
}

// MergedRun returns the merged run of a sidecar-linked page: the
// in-page run and every chain run in key order, older runs' entries
// first on equal keys — per-key arrival order across the chain (run
// age is chain position: the in-page run is newest, each chain page's
// run newer than its next's — REQ-format-buffer-sidecar). chain is the
// resolved chain, newest first; the messages are views into page and
// the chain pages.
//
// The runs are collected oldest-first — chain tail .. chain head,
// then the in-page run — into the scratch and folded through the
// two-run merge, the accumulated older runs on the merge's older side
// each time, so an equal key resolves to its oldest holder. Each
// message is decoded once. The fold ping-pongs between dst and a
// scratch buffer so it never writes the one it reads, phased so the
// last merge lands in dst; the scratch buffer is touched only past
// two runs (a chain deeper than one). The result is dst grown to the
// run — a nil dst allocates exactly the run, a warm one allocates
// nothing; dst must not be one of the scratch's own buffers. The
// collection and the ping-pong ride the scratch, which the next spill
// or merged run reuses.
func (l BranchBuffered) MergedRun(c *Config, page []byte, chain []ChainPage, sc *Scratch, dst []Msg) ([]Msg, error) {
	// The runs are counted before they are collected, on purpose: the
	// count is a header read per run, and the exact total lets a cold
	// scratch allocate exactly the run — a collection that grows the
	// scratch as it goes would double past it (the buffers sized after
	// the collection are exact either way) — while a warm scratch
	// allocates nothing under either. Each run's window is decoded
	// twice (the count, then the collection); caching it would save
	// one decode per run against one per message.
	total, err := l.BufferCount(c, page)
	if err != nil {
		return dst, err
	}
	for _, p := range chain {
		n, err := SidecarCount(c, p.Buf)
		if err != nil {
			return dst, err
		}
		total += n
	}
	all := sc.msgBuf(total)
	bounds := sc.boundsBuf(len(chain) + 1) // each run's end in all, oldest-first
	for i := len(chain) - 1; i >= 0; i-- {
		if all, err = appendSidecarRun(all, c, chain[i].Buf); err != nil {
			return dst, err
		}
		bounds = append(bounds, len(all))
	}
	if all, err = l.appendBufferRun(c, page, all); err != nil {
		return dst, err
	}
	bounds = append(bounds, len(all))
	if cap(dst) < total {
		dst = make([]Msg, 0, total)
	}
	acc := all[:bounds[0]]
	merges := len(bounds) - 1
	if merges == 0 {
		// No chain: the one run, copied out of the scratch into dst.
		return append(dst[:0], acc...), nil
	}
	target, other := dst[:0], []Msg(nil)
	if merges > 1 {
		other = sc.mergedBuf(total)
		if merges%2 == 0 {
			target, other = other, target
		}
	}
	for i := 1; i < len(bounds); i++ {
		acc = MergeMsgs(target[:0], acc, all[bounds[i-1]:bounds[i]])
		target, other = other, acc
	}
	return acc, nil
}

// runBound splits before equal messages for a cursor, after them for
// arrival-stable insertion and newest-wins point lookup. A cursor can
// check the tree-level message contract at every probed slot.
func runBound(b []byte, lo, hi, cnt int, key []byte, after bool, check func(Msg) error) (int, error) {
	const malformed StructError = "message outside its run"
	// cnt is the caller's own read; the table's base follows from it
	// once, and each probed slot is in-window by construction.
	tb := hi - 4 - 2*cnt
	if tb < lo {
		return 0, malformed
	}
	l, r := 0, cnt
	for l < r {
		mid := int(uint(l+r) >> 1)
		off := lo + int(le.Uint16(b[hi-4-2*(mid+1):]))
		if off > tb {
			return 0, malformed
		}
		m, _, ok := getMsg(b[off:tb])
		if !ok {
			return 0, malformed
		}
		if check != nil {
			if err := check(m); err != nil {
				return 0, err
			}
		}
		if cmp := bytes.Compare(m.Key, key); cmp < 0 || after && cmp == 0 {
			l = mid + 1
		} else {
			r = mid
		}
	}
	return l, nil
}

// runAppend inserts m at its sorted rank (after equal keys). False:
// no room.
func runAppend(b []byte, lo, hi int, m Msg) bool {
	cnt, used := runMeta(b, hi)
	if !runFits(lo, hi, cnt, used, m) {
		return false
	}
	rank, err := runBound(b, lo, hi, cnt, m.Key, true, nil)
	if err != nil {
		return false
	}
	tblLo := hi - 4 - 2*(cnt+1)
	copy(b[tblLo:hi-4-2*(rank+1)], b[tblLo+2:hi-4-2*(rank+1)+2])
	runWrite(b, lo, hi, cnt, used, rank, m)
	return true
}

// runAppendTail appends m as the run's newest and greatest-or-equal
// key — the write for a stream already in run order (the spill's
// merged stream), which needs no rank search and no table shift. The
// run's order is still enforced at the write: a key below the current
// last is a caller fault and panics, so an unsorted run is never
// written. False on no fit, as runAppend.
func runAppendTail(b []byte, lo, hi int, m Msg) bool {
	cnt, used := runMeta(b, hi)
	if !runFits(lo, hi, cnt, used, m) {
		return false
	}
	if last, ok := runAt(b, lo, hi, cnt-1); cnt > 0 && (!ok || bytes.Compare(last.Key, m.Key) > 0) {
		panic("node: tail append below the run's last key")
	}
	runWrite(b, lo, hi, cnt, used, cnt, m)
	return true
}

// runFits reports whether m fits a run of cnt messages and used bytes
// over [lo, hi): its bytes after the used ones, its table entry, and
// the four trailer bytes, without the two regions meeting.
func runFits(lo, hi, cnt, used int, m Msg) bool {
	return lo+used+msgSize(m) <= hi-4-2*(cnt+1)
}

// runWrite lands m in a run of cnt messages and used bytes: the bytes
// after the used ones, the table entry at slot rank (the caller has
// opened that slot), and the trailers. Shared by both appends.
func runWrite(b []byte, lo, hi, cnt, used, rank int, m Msg) {
	putMsg(b[lo+used:], m)
	le.PutUint16(b[hi-4-2*(rank+1):], uint16(used))
	le.PutUint16(b[hi-4:], uint16(cnt+1))
	le.PutUint16(b[hi-2:], uint16(used+msgSize(m)))
}

// runSearch returns the newest message for key: the last equal entry.
// runSearch finds the newest message under key in the run over [lo,
// hi); the trailing bool is false when a message of the run does not
// lie inside it.
func runSearch(b []byte, lo, hi int, key []byte) (Msg, bool, bool) {
	cnt := runCount(b, hi)
	idx, err := runBound(b, lo, hi, cnt, key, true, nil)
	if err != nil {
		return Msg{}, false, false
	}
	if idx == 0 {
		return Msg{}, false, true
	}
	// The hit through the same reads the rank used: cnt is this
	// search's own, its table base follows.
	tb := hi - 4 - 2*cnt
	off := lo + int(le.Uint16(b[hi-4-2*idx:]))
	if off > tb {
		return Msg{}, false, false
	}
	m, _, ok := getMsg(b[off:tb])
	if !ok {
		return Msg{}, false, false
	}
	if !bytes.Equal(m.Key, key) {
		return Msg{}, false, true
	}
	return m, true, true
}

// Fence primitives. fb is the fence block's offset. Validity rides the
// armed flag bit: fenceReset disarms, the first widen arms and seeds
// both prefixes.

func fenceReset(page []byte, fb int) {
	page[fb], page[fb+1] = 0, 0
	page[1] &^= flagFenceArmed
}

func fenceWiden(page []byte, fb int, key []byte) {
	kf := key[:min(len(key), fenceLen)]
	first := !armed(page)
	page[1] |= flagFenceArmed
	if first || bytes.Compare(kf, page[fb+2:fb+2+int(page[fb])]) < 0 {
		page[fb] = uint8(copy(page[fb+2:fb+2+fenceLen], kf))
	}
	if first || bytes.Compare(kf, page[fb+2+fenceLen:fb+2+fenceLen+int(page[fb+1])]) > 0 {
		page[fb+1] = uint8(copy(page[fb+2+fenceLen:fb+2+2*fenceLen], kf))
	}
}

// fenceSkip reports keys provably outside the band; an unarmed fence
// never skips. Prefix conservatism: above-max compares only the prefix
// bytes, below-min the full forms. ok=false when a band's length
// exceeds the block — bytes past it are the sidecar id's and the
// pointer array's, and a skip decided on them would hide a buffered
// key.
func fenceSkip(page []byte, fb int, key []byte) (skip, ok bool) {
	if !armed(page) {
		return false, true
	}
	minL, maxL := int(page[fb]), int(page[fb+1])
	if minL > fenceLen || maxL > fenceLen {
		return false, false
	}
	kf := key[:min(len(key), fenceLen)]
	if bytes.Compare(kf, page[fb+2:fb+2+minL]) < 0 {
		return true, true
	}
	return bytes.Compare(kf[:min(len(kf), maxL)], page[fb+2+fenceLen:fb+2+fenceLen+maxL]) > 0, true
}

// Build encodes the separators without SepHeads (preserving the entire free
// gap between suffix heap and child pointers for the message buffer), stamps
// the buffered type byte, records the fence choice in the flags byte, and
// initializes the buffer window when the gap can hold it.
func (l BranchBuffered) Build(c *Config, page []byte, ps []Sep, p0 UnitID) int {
	return l.build(c, page, ps, p0, 0)
}

// BuildPacked applies the tree's free-gap target for new separator
// fills. Physical rebuilds and split feasibility use Build instead.
func (l BranchBuffered) BuildPacked(c *Config, page []byte, ps []Sep, p0 UnitID) int {
	return l.build(c, page, ps, p0, int(c.BufferReserve))
}

func (l BranchBuffered) build(c *Config, page []byte, ps []Sep, p0 UnitID, reserve int) int {
	n := segbBuildInto(c, page, ps, p0, l.Type(), 0, reserve)
	if c.BufferFence {
		page[1] |= flagBufferFence
	}
	initBuffer(c, page)
	return n
}

// initBuffer clears the in-page buffer bookkeeping — run emptied,
// fence reset when present — the one reset body every buffer-emptying
// path shares. A no-op on pages carrying no buffer window.
func initBuffer(c *Config, page []byte) {
	if g, ok, _ := bufGeometry(c, page); ok {
		runReset(page, g.hi)
		if g.fenced {
			fenceReset(page, g.fenceOff())
		}
	}
}

// BufferCount returns the number of buffered messages.
func (l BranchBuffered) BufferCount(c *Config, page []byte) (int, error) {
	if !owns(page, l.Type()) {
		return 0, nil
	}
	g, ok, err := bufWindow(c, page)
	if !ok || err != nil {
		return 0, err
	}
	return runCount(page, g.hi), nil
}

// AppendMessage buffers m; false means the buffer is full (or the page
// carries no buffer): the tree must drain. The page is unmutated on
// false.
func (l BranchBuffered) AppendMessage(c *Config, page []byte, m Msg) (bool, error) {
	if !owns(page, l.Type()) {
		return false, nil
	}
	g, ok, err := bufWindow(c, page)
	if !ok || err != nil {
		return false, err
	}
	if !runAppend(page, g.lo, g.hi, m) {
		return false, nil
	}
	page[1] |= flagSubtreeBuffered
	if g.fenced {
		fenceWiden(page, g.fenceOff(), m.Key)
	}
	widenSuffixBoundsKey(c, page, m.Key)
	return true, nil
}

// BufferRead returns the newest buffered message for key, consulting the
// fence first when present.
func (l BranchBuffered) BufferRead(c *Config, page []byte, key []byte) (Msg, bool, error) {
	if !owns(page, l.Type()) {
		return Msg{}, false, nil
	}
	g, ok, err := bufWindow(c, page)
	if !ok || err != nil {
		return Msg{}, false, err
	}
	if g.fenced {
		skip, ok := fenceSkip(page, g.fenceOff(), key)
		if !ok {
			return Msg{}, false, errBufFence
		}
		if skip {
			return Msg{}, false, nil
		}
	}
	m, found, ok := runSearch(page, g.lo, g.hi, key)
	if !ok {
		return Msg{}, false, errBufRun
	}
	return m, found, nil
}

// appendBufferRun appends the in-page run to dst as views into page,
// in run order — the merged run's collection of the newest run. A
// page without buffer state appends nothing.
func (l BranchBuffered) appendBufferRun(c *Config, page []byte, dst []Msg) ([]Msg, error) {
	if !owns(page, l.Type()) {
		return dst, nil
	}
	g, ok, err := bufWindow(c, page)
	if !ok || err != nil {
		return dst, err
	}
	dst, ok = collectRun(dst, page, g.lo, g.hi)
	if !ok {
		return dst, errBufRun
	}
	return dst, nil
}

// BufferAt returns buffered message i (key order, arrival-stable) —
// read-only iteration for the tree's drain collection and the cursor's
// merge, neither of which may mutate a committed page.
func (l BranchBuffered) BufferAt(c *Config, page []byte, i int) (Msg, error) {
	g, ok, err := bufWindow(c, page)
	if err != nil {
		return Msg{}, err
	}
	if !ok {
		return Msg{}, errBufIndex
	}
	m, ok := runAt(page, g.lo, g.hi, i)
	if !ok {
		return Msg{}, errBufRun
	}
	return m, nil
}

// ResetBuffer empties the buffer bookkeeping in place — run cleared,
// fence reset, any sidecar unlinked (its id returned for the caller to
// retire). The tree's drain is read-only collection plus this reset:
// the sidecar page may be a committed page that must never be
// rewritten, so the tree collects messages without touching it,
// resets the (writable) branch page here, and retires the sidecar
// chain wholesale.
func (l BranchBuffered) ResetBuffer(c *Config, page []byte) (side UnitID, hadSide bool, err error) {
	if !owns(page, l.Type()) {
		return 0, false, nil
	}
	g, ok, err := bufGeometry(c, page)
	if err != nil {
		return 0, false, err
	}
	if g.linked {
		if !ok {
			return 0, false, errBufWindow
		}
		side, hadSide = UnitID(le.Uint64(page[g.sidOff():])), true
		page[1] &^= flagBufferSidecar
	}
	initBuffer(c, page)
	return side, hadSide, nil
}

// sidOffChecked is the sidecar-id field's offset for a reader: the
// field exists only on a linked page whose window fits, so a linked
// page without a window — the geometry rotten — is the structure's
// verdict, never an offset.
func sidOffChecked(c *Config, page []byte) (int, error) {
	g, ok, err := bufGeometry(c, page)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, errBufWindow
	}
	return g.sidOff(), nil
}

// Sidecar returns the linked sidecar page id, if any; the id field
// lies at the window's top, so a window outside the content is the
// verdict here too.
func (l BranchBuffered) Sidecar(c *Config, page []byte) (UnitID, bool, error) {
	if !owns(page, l.Type()) || !linked(page) {
		return 0, false, nil
	}
	off, err := sidOffChecked(c, page)
	if err != nil {
		return 0, false, err
	}
	return UnitID(le.Uint64(page[off:])), true, nil
}

// SetSidecar links a sidecar page. It requires an empty buffer (the id
// field shifts the run-meta position), an empty typed sidecar (a stale
// non-empty page would silently violate the strictly-newer invariant),
// and a window that stays legal after the 8-byte shrink; false leaves
// the page unchanged.
func (l BranchBuffered) SetSidecar(c *Config, page []byte, side []byte, id UnitID) (bool, error) {
	if !owns(page, l.Type()) || linked(page) {
		return false, nil
	}
	if !owns(side, PageBufferSidecar) {
		return false, nil
	}
	if n, err := SidecarCount(c, side); err != nil || n != 0 {
		return false, err
	}
	if SidecarNext(side) != 0 {
		return false, nil
	}
	if n, err := l.BufferCount(c, page); err != nil || n != 0 {
		return false, err
	}
	page[1] |= flagBufferSidecar
	g, ok, err := bufGeometry(c, page)
	if !ok || err != nil {
		page[1] &^= flagBufferSidecar
		return false, err
	}
	page[1] |= flagSubtreeBuffered
	le.PutUint64(page[g.sidOff():], uint64(id))
	initBuffer(c, page)
	return true, nil
}

// FenceCarrying reports whether a buffered branch page carries the
// fence block — the wire flag, exported so consumers and tests never
// hard-code the bit.
func FenceCarrying(page []byte) bool {
	return owns(page, PageBranchSegBuffer) && fenced(page)
}

// RelinkSidecar updates the linked sidecar's page id in place — the
// copy-on-write shadow of a sidecar page changes its id while the run
// contents (and so the buffer window) stay untouched. False when the
// page carries no sidecar link.
func (l BranchBuffered) RelinkSidecar(c *Config, page []byte, id UnitID) (bool, error) {
	if !owns(page, l.Type()) || !linked(page) {
		return false, nil
	}
	off, err := sidOffChecked(c, page)
	if err != nil {
		return false, err
	}
	le.PutUint64(page[off:], uint64(id))
	return true, nil
}

// sidecarRunLo is where a sidecar page's run begins: past the fixed
// header and the 8-byte next-sidecar id (REQ-format-buffer-sidecar's
// chain link; 0 = chain end).
const sidecarRunLo = headerSize + 8

// SidecarHeaderOK reports whether side begins with a valid 12-byte
// sidecar header (Type = 0x07, reserved [1:12] = 0; REQ-format-page-header).
func SidecarHeaderOK(side []byte) bool {
	return len(side) >= headerSize && [headerSize]byte(side) == [headerSize]byte{PageBufferSidecar}
}

// sidecarRun is a sidecar page's run window — the content past the
// chain link up to the content end — with ok false on a page that is
// not a typed sidecar: the one guard-and-window behind every sidecar
// run read, as bufWindow is for the in-page run; a run table the
// window cannot hold is the structure's verdict.
func sidecarRun(c *Config, side []byte) (lo, hi int, ok bool, err error) {
	if !owns(side, PageBufferSidecar) {
		return 0, 0, false, nil
	}
	if len(side) < c.PageSize {
		return 0, 0, false, errSideShort
	}
	if !SidecarHeaderOK(side) {
		return 0, 0, false, errSideShape
	}
	lo, hi = sidecarRunLo, c.contentEnd()
	if cnt := runCount(side, hi); 4+2*cnt > hi-lo {
		return 0, 0, false, errSideRun
	}
	return lo, hi, true, nil
}

// InitSidecar stamps a fresh sidecar page: the chain link zeroed
// (chain end) and its run occupying the content region past the link
// (sidecar pages carry no suffix-bounds pair — their messages are
// covered by the branch page's bounds).
func InitSidecar(c *Config, side []byte) {
	clear(side[:c.PageSize])
	putPageType(side, PageBufferSidecar)
	runReset(side, c.contentEnd())
}

// SidecarNext returns the chain link — the next-older sidecar's page
// id, 0 at the chain end.
func SidecarNext(side []byte) UnitID {
	if len(side) < sidecarRunLo || !SidecarHeaderOK(side) {
		return 0
	}
	return UnitID(le.Uint64(side[headerSize:]))
}

// SetSidecarNext writes the chain link. Legal only on a typed sidecar
// page; the caller owns chain-order correctness (the linked page's
// run must be strictly older).
func SetSidecarNext(side []byte, id UnitID) bool {
	if len(side) < sidecarRunLo || !SidecarHeaderOK(side) {
		return false
	}
	le.PutUint64(side[headerSize:], uint64(id))
	return true
}

// SidecarCount returns the sidecar run's message count.
func SidecarCount(c *Config, side []byte) (int, error) {
	_, hi, ok, err := sidecarRun(c, side)
	if !ok || err != nil {
		return 0, err
	}
	return runCount(side, hi), nil
}

// SidecarAt returns buffered message i (key order, arrival-stable) of
// the sidecar page's run without mutating side.
func SidecarAt(c *Config, side []byte, i int) (Msg, error) {
	lo, hi, ok, err := sidecarRun(c, side)
	if err != nil {
		return Msg{}, err
	}
	if !ok {
		return Msg{}, errSideIndex
	}
	m, ok := runAt(side, lo, hi, i)
	if !ok {
		return Msg{}, errSideRun
	}
	return m, nil
}

// SidecarLowerBound finds the first message at or above key (n if
// none), verifying the cursor's saved count and checking each probe
// with check when non-nil.
func SidecarLowerBound(c *Config, side []byte, n int, key []byte, check func(Msg) error) (int, error) {
	lo, hi, ok, err := sidecarRun(c, side)
	if err != nil {
		return 0, err
	}
	if !ok || runCount(side, hi) != n {
		return 0, errSideRun
	}
	return runBound(side, lo, hi, n, key, false, check)
}

// SidecarRead returns the newest sidecar message for key. The in-page
// run holds strictly newer messages: callers consult BufferRead first.
func SidecarRead(c *Config, side []byte, key []byte) (Msg, bool, error) {
	lo, hi, ok, err := sidecarRun(c, side)
	if !ok || err != nil {
		return Msg{}, false, err
	}
	m, found, ok := runSearch(side, lo, hi, key)
	if !ok {
		return Msg{}, false, errSideRun
	}
	return m, found, nil
}

// SpillMessage is the append fallback when the in-page run is full: the
// whole in-page run merges into the sidecar run (older-side-first on
// equal keys, preserving global arrival order), then m lands in the
// emptied in-page run. False — with nothing mutated — when the sidecar
// cannot absorb the spill or m alone cannot fit the empty in-page
// window: a drain is required.
func (l BranchBuffered) SpillMessage(c *Config, page []byte, side []byte, sc *Scratch, m Msg) (bool, error) {
	if !owns(page, l.Type()) || !linked(page) {
		return false, nil
	}
	sideLo, sideHi, ok, err := sidecarRun(c, side)
	if !ok || err != nil {
		return false, err
	}
	g, ok, err := bufWindow(c, page)
	if !ok || err != nil {
		return false, err
	}
	// The retry after the merge appends into an EMPTY in-page run; if
	// even that cannot hold m, refuse before mutating anything.
	if g.lo+msgSize(m) > g.hi-4-2 {
		return false, nil
	}
	inCnt, inBytes := runMeta(page, g.hi)
	sideCnt, sideBytes := runMeta(side, sideHi)
	if sideLo+sideBytes+inBytes > sideHi-4-2*(sideCnt+inCnt) {
		return false, nil // sidecar cannot absorb the spill: drain required
	}
	// Collect both runs as views, then detach the sidecar's: its
	// rebuild below overwrites the bytes those views borrow. The
	// in-page run stays borrowed — the page is written only after the
	// rebuild has consumed every view (its reset and the appended
	// message come last), an ordering the borrow depends on. Both
	// capacities are known up front — the sidecar's used bytes bound
	// the arena, the counts the message slice — so a warm scratch
	// spills without allocating.
	if cap(sc.arena) < sideBytes {
		sc.arena = make([]byte, 0, sideBytes)
	}
	sc.arena = sc.arena[:0]
	sc.msgs, ok = collectRun(sc.msgBuf(sideCnt+inCnt), side, sideLo, sideHi)
	if !ok {
		return false, errSideRun
	}
	sc.msgs, ok = collectRun(sc.msgs, page, g.lo, g.hi)
	if !ok {
		return false, errBufRun
	}
	sc.arena = detachMsgs(sc.msgs[:sideCnt], sc.arena)
	runReset(side, sideHi)
	sc.merged = MergeMsgs(sc.mergedBuf(sideCnt+inCnt), sc.msgs[:sideCnt], sc.msgs[sideCnt:])
	for _, next := range sc.merged {
		if !runAppendTail(side, sideLo, sideHi, next) {
			panic("node: spill merge overflow despite capacity check")
		}
	}
	// Not initBuffer: the fence deliberately stays armed — the buffer
	// as a whole (in-page run plus sidecar) has not emptied. Widening
	// the surviving band over m.Key below is conservative-correct and
	// cheaper than reset-then-rearm.
	runReset(page, g.hi)
	if !runAppend(page, g.lo, g.hi, m) {
		panic("node: append to emptied in-page run failed despite fit check")
	}
	page[1] |= flagSubtreeBuffered
	if g.fenced {
		fenceWiden(page, g.fenceOff(), m.Key)
	}
	widenSuffixBoundsKey(c, page, m.Key)
	return true, nil
}

// MergeMsgs appends to dst the two sorted runs in key order, the
// older run's message first on equal keys so arrival order survives
// the merge — the one ordered merge behind the spill (the in-page
// run into the sidecar) and the merged run over a sidecar chain
// (folded run by run). Slice form on measurement: an accessor-closure
// form cost the spill-and-drain cycle 7% (three indirect calls per
// message); this one is direct indexing and one pass over the merged
// order.
func MergeMsgs(dst, older, newer []Msg) []Msg {
	i, j := 0, 0
	for i < len(older) && j < len(newer) {
		if bytes.Compare(older[i].Key, newer[j].Key) <= 0 {
			dst = append(dst, older[i])
			i++
		} else {
			dst = append(dst, newer[j])
			j++
		}
	}
	dst = append(dst, older[i:]...)
	return append(dst, newer[j:]...)
}

// InsertSep splices s in under the buffered-splice contract — the page
// carries no linked sidecar (drain merged, unlink, splice, relink — a
// splice moves the window and the id field with it) and its buffer is
// empty — then re-initializes the buffer window at the post-splice
// geometry. The foreign-page guard is the body's: on another layout's
// page the flags byte and the guarded count read harmlessly and the
// body refuses untouched.
func (l BranchBuffered) InsertSep(c *Config, page []byte, s Sep, tc TailCompare) (bool, error) {
	if linked(page) {
		return false, nil
	}
	if n, err := l.BufferCount(c, page); err != nil || n != 0 {
		return false, err
	}
	if ok, err := segbInsertSepBody(c, page, l.Type(), s, tc, 0, int(c.BufferReserve)); !ok || err != nil {
		return false, err
	}
	initBuffer(c, page)
	return true, nil
}
