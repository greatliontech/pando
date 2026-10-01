package node

import (
	"bytes"
	"sort"
)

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
type BranchBuffered struct {
	BranchSegregated
}

func (BranchBuffered) Type() byte { return PageBranchSegBuffer }

// SetChild overrides the promoted segregated method: the shared core is
// identical (pointer-array bytes never touch the gap), but the
// foreign-page guard must accept THIS layout's type byte — the promoted
// form would panic on every buffered page (found by the Branch-contract
// conformance test the moment the layout joined).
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
const (
	flagBufferFence   = 0x01
	flagBufferSidecar = 0x02
	flagFenceArmed    = 0x04
)

// linked reports whether an owned buffered page carries a sidecar link
// (flagBufferSidecar): the sidecar-id field is present below the fence
// block and the in-page run is the newest of a chain.
func linked(page []byte) bool { return page[1]&flagBufferSidecar != 0 }

// fenced reports whether an owned buffered page carries the fence block
// (flagBufferFence) directly below the pointer array.
func fenced(page []byte) bool { return page[1]&flagBufferFence != 0 }

// armed reports whether a fenced page's fence band holds valid
// bounds (flagFenceArmed): set by the first widen, cleared by a reset;
// an unarmed fence never skips.
func armed(page []byte) bool { return page[1]&flagFenceArmed != 0 }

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

func getMsg(src []byte) (Msg, int) {
	kl := int(le.Uint16(src[1:]))
	vl := int(le.Uint16(src[3:]))
	return Msg{Op: src[0], Key: src[5 : 5+kl], Val: src[5+kl : 5+kl+vl]}, 5 + kl + vl
}

// bufBase is the buffered page's trailer base: the pointer array's
// low edge (segbPtrBase over the page's own count and prefix) — the
// one derivation the fence block, the sidecar-id field and the buffer
// window are all laid out downward from (fence highest, id below it,
// the window's run meta below that).
func bufBase(c *Config, page []byte) int {
	return segbPtrBase(c.contentEnd(), pagePrefix(page), pageCount(page))
}

// bufWindow returns the buffer-usable window on the page: heap end
// (DataEnd) up to the trailer base, minus the fence block and the
// sidecar-id field when the page carries them. ok=false means the gap
// cannot hold even the bookkeeping: the page has no buffer state.
func bufWindow(c *Config, page []byte) (lo, hi int, ok bool) {
	lo = pageDataEnd(page)
	hi = bufBase(c, page)
	if fenced(page) {
		hi -= fenceBlock
	}
	if linked(page) {
		hi -= 8
	}
	return lo, hi, hi-4 >= lo
}

// fenceOff is the fence block's offset — directly below the pointer
// array, above the sidecar-id field.
func fenceOff(c *Config, page []byte) int {
	return bufBase(c, page) - fenceBlock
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

func runAt(b []byte, lo, hi, i int) Msg {
	off := lo + int(le.Uint16(b[hi-4-2*(i+1):]))
	m, _ := getMsg(b[off:])
	return m
}

// collectRun appends the run's messages over [lo, hi) of b to dst in
// run order, as views into b — the one collection behind the spill,
// the spilled drain and the tree tier's merged view.
func collectRun(dst []Msg, b []byte, lo, hi int) []Msg {
	for i, n := 0, runCount(b, hi); i < n; i++ {
		dst = append(dst, runAt(b, lo, hi, i))
	}
	return dst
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

// AppendSidecarRun appends the sidecar page's run to dst as views
// into side — the tree tier's collection of a chain run ahead of its
// merged view. A page that is not a sidecar appends nothing.
func AppendSidecarRun(dst []Msg, c *Config, side []byte) []Msg {
	lo, hi, ok := sidecarRun(c, side)
	if !ok {
		return dst
	}
	return collectRun(dst, side, lo, hi)
}

// runRank is the count of the run's messages whose key is <= key —
// the run's last-<= walk: a new message's insertion rank
// (after its equals, so arrival order within a key survives the
// table order) and one past the newest message for key.
func runRank(b []byte, lo, hi, cnt int, key []byte) int {
	return sort.Search(cnt, func(i int) bool {
		return bytes.Compare(runAt(b, lo, hi, i).Key, key) > 0
	})
}

// runAppend inserts m at its sorted rank (after equal keys). False:
// no room.
func runAppend(b []byte, lo, hi int, m Msg) bool {
	cnt, used := runMeta(b, hi)
	if !runFits(lo, hi, cnt, used, m) {
		return false
	}
	rank := runRank(b, lo, hi, cnt, m.Key)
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
	if cnt > 0 && bytes.Compare(runAt(b, lo, hi, cnt-1).Key, m.Key) > 0 {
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
func runSearch(b []byte, lo, hi int, key []byte) (Msg, bool) {
	cnt := runCount(b, hi)
	idx := runRank(b, lo, hi, cnt, key)
	if idx == 0 {
		return Msg{}, false
	}
	m := runAt(b, lo, hi, idx-1)
	if !bytes.Equal(m.Key, key) {
		return Msg{}, false
	}
	return m, true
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
// bytes, below-min the full forms.
func fenceSkip(page []byte, fb int, key []byte) bool {
	if !armed(page) {
		return false
	}
	kf := key[:min(len(key), fenceLen)]
	if bytes.Compare(kf, page[fb+2:fb+2+int(page[fb])]) < 0 {
		return true
	}
	maxL := int(page[fb+1])
	return bytes.Compare(kf[:min(len(kf), maxL)], page[fb+2+fenceLen:fb+2+fenceLen+maxL]) > 0
}

// Build encodes the separators exactly as the segregated layout does,
// stamps the buffered type byte, records the fence choice in the flags
// byte, and initializes the buffer window when the gap can hold it.
func (l BranchBuffered) Build(c *Config, page []byte, ps []Sep, p0 UnitID) int {
	n := segbBuildInto(c, page, ps, p0, l.Type())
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
	if _, hi, ok := bufWindow(c, page); ok {
		runReset(page, hi)
		if fenced(page) {
			fenceReset(page, fenceOff(c, page))
		}
	}
}

// BufferCount returns the number of buffered messages.
func (l BranchBuffered) BufferCount(c *Config, page []byte) int {
	if !owns(page, l.Type()) {
		return 0
	}
	_, hi, ok := bufWindow(c, page)
	if !ok {
		return 0
	}
	return runCount(page, hi)
}

// AppendMessage buffers m; false means the buffer is full (or the page
// carries no buffer): the tree must drain. The page is unmutated on
// false.
func (l BranchBuffered) AppendMessage(c *Config, page []byte, m Msg) bool {
	if !owns(page, l.Type()) {
		return false
	}
	lo, hi, ok := bufWindow(c, page)
	if !ok {
		return false
	}
	if !runAppend(page, lo, hi, m) {
		return false
	}
	if fenced(page) {
		fenceWiden(page, fenceOff(c, page), m.Key)
	}
	widenSuffixBoundsKey(c, page, m.Key)
	return true
}

// BufferRead returns the newest buffered message for key, consulting the
// fence first when present.
func (l BranchBuffered) BufferRead(c *Config, page []byte, key []byte) (Msg, bool) {
	if !owns(page, l.Type()) {
		return Msg{}, false
	}
	lo, hi, ok := bufWindow(c, page)
	if !ok {
		return Msg{}, false
	}
	if fenced(page) && fenceSkip(page, fenceOff(c, page), key) {
		return Msg{}, false
	}
	return runSearch(page, lo, hi, key)
}

// AppendBufferRun appends the in-page run to dst as views into page,
// in run order — the tree tier's collection of the newest run ahead
// of its merged view. A page without buffer state appends nothing.
func (l BranchBuffered) AppendBufferRun(c *Config, page []byte, dst []Msg) []Msg {
	if !owns(page, l.Type()) {
		return dst
	}
	lo, hi, ok := bufWindow(c, page)
	if !ok {
		return dst
	}
	return collectRun(dst, page, lo, hi)
}

// BufferAt returns buffered message i (key order, arrival-stable) —
// read-only iteration for the tree's drain collection and the cursor's
// merge, which must not mutate committed pages the way the Drain APIs
// do.
func (l BranchBuffered) BufferAt(c *Config, page []byte, i int) Msg {
	lo, hi, _ := bufWindow(c, page)
	return runAt(page, lo, hi, i)
}

// ResetBuffer empties the buffer bookkeeping in place — run cleared,
// fence reset, any sidecar unlinked (its id returned for the caller to
// retire). The copy-on-write drain uses this instead of the mutating
// Drain APIs: the sidecar page may be a committed page that must never
// be rewritten, so the tree collects messages read-only, resets the
// (writable) branch page here, and retires the sidecar wholesale.
func (l BranchBuffered) ResetBuffer(c *Config, page []byte) (side UnitID, hadSide bool) {
	if !owns(page, l.Type()) {
		return 0, false
	}
	if linked(page) {
		side, hadSide = UnitID(le.Uint64(page[sidOff(c, page):])), true
		page[1] &^= flagBufferSidecar
	}
	initBuffer(c, page)
	return side, hadSide
}

// DrainBuffer yields every buffered message in key order, arrival-stable
// within a key, then empties the buffer and resets the fence. With a
// sidecar linked it is a no-op: draining the newer in-page run alone
// would apply writes below out of order against the older sidecar run —
// DrainSpilled is the only legal drain then.
//
// DrainBuffer, DrainSpilled, and ClearSidecar are the node tier's
// self-contained drain capability, exercised by its own tests; the
// tree drains through read-only collection plus ResetBuffer instead
// (its delivery splices separators into the page mid-drain, which
// in-place mutating drains cannot survive).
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

// sidOff is the sidecar-id field's offset: top of the buffer region,
// below the fence block when one is present.
func sidOff(c *Config, page []byte) int {
	off := bufBase(c, page) - 8
	if fenced(page) {
		off -= fenceBlock
	}
	return off
}

// Sidecar returns the linked sidecar page id, if any.
func (l BranchBuffered) Sidecar(c *Config, page []byte) (UnitID, bool) {
	if !owns(page, l.Type()) || !linked(page) {
		return 0, false
	}
	return UnitID(le.Uint64(page[sidOff(c, page):])), true
}

// SetSidecar links a sidecar page. It requires an empty buffer (the id
// field shifts the run-meta position), an empty typed sidecar (a stale
// non-empty page would silently violate the strictly-newer invariant),
// and a window that stays legal after the 8-byte shrink; false leaves
// the page unchanged.
func (l BranchBuffered) SetSidecar(c *Config, page []byte, side []byte, id UnitID) bool {
	if !owns(page, l.Type()) || linked(page) {
		return false
	}
	if !owns(side, PageBufferSidecar) || SidecarCount(c, side) != 0 || SidecarNext(side) != 0 {
		return false
	}
	if l.BufferCount(c, page) != 0 {
		return false
	}
	page[1] |= flagBufferSidecar
	if _, _, ok := bufWindow(c, page); !ok {
		page[1] &^= flagBufferSidecar
		return false
	}
	le.PutUint64(page[sidOff(c, page):], uint64(id))
	initBuffer(c, page)
	return true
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
func (l BranchBuffered) RelinkSidecar(c *Config, page []byte, id UnitID) bool {
	if !owns(page, l.Type()) || !linked(page) {
		return false
	}
	le.PutUint64(page[sidOff(c, page):], uint64(id))
	return true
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

// sidecarRunLo is where a sidecar page's run begins: past the fixed
// header and the 8-byte next-sidecar id (REQ-format-buffer-sidecar's
// chain link; 0 = chain end).
const sidecarRunLo = headerSize + 8

// sidecarRun is a sidecar page's run window — the content past the
// chain link up to the content end — with ok false on a page that is
// not a typed sidecar: the one guard-and-window behind every sidecar
// run read, as bufWindow is for the in-page run.
func sidecarRun(c *Config, side []byte) (lo, hi int, ok bool) {
	if !owns(side, PageBufferSidecar) {
		return 0, 0, false
	}
	return sidecarRunLo, c.contentEnd(), true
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
	if !owns(side, PageBufferSidecar) {
		return 0
	}
	return UnitID(le.Uint64(side[headerSize:]))
}

// SetSidecarNext writes the chain link. Legal only on a typed sidecar
// page; the caller owns chain-order correctness (the linked page's
// run must be strictly older).
func SetSidecarNext(side []byte, id UnitID) bool {
	if !owns(side, PageBufferSidecar) {
		return false
	}
	le.PutUint64(side[headerSize:], uint64(id))
	return true
}

// SidecarCount returns the sidecar run's message count.
func SidecarCount(c *Config, side []byte) int {
	_, hi, ok := sidecarRun(c, side)
	if !ok {
		return 0
	}
	return runCount(side, hi)
}

// SidecarRead returns the newest sidecar message for key. The in-page
// run holds strictly newer messages: callers consult BufferRead first.
func SidecarRead(c *Config, side []byte, key []byte) (Msg, bool) {
	lo, hi, ok := sidecarRun(c, side)
	if !ok {
		return Msg{}, false
	}
	return runSearch(side, lo, hi, key)
}

// SpillMessage is the append fallback when the in-page run is full: the
// whole in-page run merges into the sidecar run (older-side-first on
// equal keys, preserving global arrival order), then m lands in the
// emptied in-page run. False — with nothing mutated — when the sidecar
// cannot absorb the spill or m alone cannot fit the empty in-page
// window: a drain is required.
func (l BranchBuffered) SpillMessage(c *Config, page []byte, side []byte, sc *Scratch, m Msg) bool {
	if !owns(page, l.Type()) || !linked(page) {
		return false
	}
	sideLo, sideHi, ok := sidecarRun(c, side)
	if !ok {
		return false
	}
	lo, hi, ok := bufWindow(c, page)
	if !ok {
		return false
	}
	// The retry after the merge appends into an EMPTY in-page run; if
	// even that cannot hold m, refuse before mutating anything.
	if lo+msgSize(m) > hi-4-2 {
		return false
	}
	inCnt, inBytes := runMeta(page, hi)
	sideCnt, sideBytes := runMeta(side, sideHi)
	if sideLo+sideBytes+inBytes > sideHi-4-2*(sideCnt+inCnt) {
		return false // sidecar cannot absorb the spill: drain required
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
	if cap(sc.msgs) < sideCnt+inCnt {
		sc.msgs = make([]Msg, 0, sideCnt+inCnt)
	}
	sc.msgs = collectRun(sc.msgs[:0], side, sideLo, sideHi)
	sc.msgs = collectRun(sc.msgs, page, lo, hi)
	sc.arena = detachMsgs(sc.msgs[:sideCnt], sc.arena)
	runReset(side, sideHi)
	if cap(sc.merged) < sideCnt+inCnt {
		sc.merged = make([]Msg, 0, sideCnt+inCnt)
	}
	sc.merged = MergeMsgs(sc.merged[:0], sc.msgs[:sideCnt], sc.msgs[sideCnt:])
	for _, next := range sc.merged {
		if !runAppendTail(side, sideLo, sideHi, next) {
			panic("node: spill merge overflow despite capacity check")
		}
	}
	// Not initBuffer: the fence deliberately stays armed — the buffer
	// as a whole (in-page run plus sidecar) has not emptied. Widening
	// the surviving band over m.Key below is conservative-correct and
	// cheaper than reset-then-rearm.
	runReset(page, hi)
	if !runAppend(page, lo, hi, m) {
		panic("node: append to emptied in-page run failed despite fit check")
	}
	if fenced(page) {
		fenceWiden(page, fenceOff(c, page), m.Key)
	}
	widenSuffixBoundsKey(c, page, m.Key)
	return true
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

// MergeMsgs appends to dst the two sorted runs in key order, the
// older run's message first on equal keys so arrival order survives
// the merge — the one ordered merge behind the spill (the in-page
// run into the sidecar), the drain (both runs to the sink) and the
// tree tier's view of a sidecar chain (folded run by run). Slice
// form on measurement: an accessor-closure form cost the spill-and-
// drain cycle 7% (three indirect calls per message); this one is
// direct indexing and one pass over the merged order.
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
func (l BranchBuffered) InsertSep(c *Config, page []byte, s Sep, tc TailCompare) bool {
	if linked(page) || l.BufferCount(c, page) != 0 {
		return false
	}
	if !segbInsertSepBody(c, page, l.Type(), s, tc) {
		return false
	}
	initBuffer(c, page)
	return true
}
