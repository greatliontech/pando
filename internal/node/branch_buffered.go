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

// flagBufferFence marks a fence-carrying buffer in the page flags byte.
const flagBufferFence = 0x01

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

// bufWindow returns the buffer-usable window on the page: heap end
// (DataEnd) up to the pointer array, minus the fence block when the page
// carries one. ok=false means the gap cannot hold even the bookkeeping:
// the page has no buffer state.
func bufWindow(c *Config, page []byte) (lo, hi int, ok bool) {
	n := pageCount(page)
	p := pagePrefix(page)
	lo = pageDataEnd(page)
	hi = c.contentEnd() - p - 8*n
	if page[1]&flagBufferFence != 0 {
		hi -= fenceBlock
	}
	return lo, hi, hi-4 >= lo
}

// Sorted-run primitives over an arbitrary window [lo, hi) of b.

func runReset(b []byte, hi int) {
	le.PutUint16(b[hi-4:], 0)
	le.PutUint16(b[hi-2:], 0)
}

func runCount(b []byte, hi int) int { return int(le.Uint16(b[hi-4:])) }

func runAt(b []byte, lo, hi, i int) Msg {
	off := lo + int(le.Uint16(b[hi-4-2*(i+1):]))
	m, _ := getMsg(b[off:])
	return m
}

// runAppend inserts m at its sorted rank (after equal keys — arrival
// order within a key survives the table order). False: no room.
func runAppend(b []byte, lo, hi int, m Msg) bool {
	cnt := runCount(b, hi)
	used := int(le.Uint16(b[hi-2:]))
	sz := msgSize(m)
	if lo+used+sz > hi-4-2*(cnt+1) {
		return false
	}
	rank := sort.Search(cnt, func(i int) bool {
		return bytes.Compare(runAt(b, lo, hi, i).Key, m.Key) > 0
	})
	putMsg(b[lo+used:], m)
	tblLo := hi - 4 - 2*(cnt+1)
	copy(b[tblLo:hi-4-2*(rank+1)], b[tblLo+2:hi-4-2*(rank+1)+2])
	le.PutUint16(b[hi-4-2*(rank+1):], uint16(used))
	le.PutUint16(b[hi-4:], uint16(cnt+1))
	le.PutUint16(b[hi-2:], uint16(used+sz))
	return true
}

// runSearch returns the newest message for key: the last equal entry.
func runSearch(b []byte, lo, hi int, key []byte) (Msg, bool) {
	cnt := runCount(b, hi)
	idx := sort.Search(cnt, func(i int) bool {
		return bytes.Compare(runAt(b, lo, hi, i).Key, key) > 0
	})
	if idx == 0 {
		return Msg{}, false
	}
	m := runAt(b, lo, hi, idx-1)
	if !bytes.Equal(m.Key, key) {
		return Msg{}, false
	}
	return m, true
}

// Fence primitives. fb is the fence block's offset (the fence-adjusted
// window top). The fence is valid only while the run is non-empty.

func fenceReset(b []byte, fb int) {
	b[fb], b[fb+1] = 0, 0
}

func fenceWiden(b []byte, fb int, key []byte, first bool) {
	kf := key[:min(len(key), fenceLen)]
	if first || bytes.Compare(kf, b[fb+2:fb+2+int(b[fb])]) < 0 {
		b[fb] = uint8(copy(b[fb+2:fb+2+fenceLen], kf))
	}
	if first || bytes.Compare(kf, b[fb+2+fenceLen:fb+2+fenceLen+int(b[fb+1])]) > 0 {
		b[fb+1] = uint8(copy(b[fb+2+fenceLen:fb+2+2*fenceLen], kf))
	}
}

// fenceSkip reports keys provably outside the band. Prefix conservatism:
// above-max compares only the prefix bytes, below-min the full forms.
func fenceSkip(b []byte, fb int, key []byte) bool {
	kf := key[:min(len(key), fenceLen)]
	if bytes.Compare(kf, b[fb+2:fb+2+int(b[fb])]) < 0 {
		return true
	}
	maxL := int(b[fb+1])
	return bytes.Compare(kf[:min(len(kf), maxL)], b[fb+2+fenceLen:fb+2+fenceLen+maxL]) > 0
}

// Build encodes the separators exactly as the segregated layout does,
// stamps the buffered type byte, records the fence choice in the flags
// byte, and initializes the buffer window when the gap can hold it.
func (l BranchBuffered) Build(c *Config, page []byte, ps []Sep, p0 PageID) int {
	n := segbBuildInto(c, page, ps, p0, l.Type())
	if c.BufferFence {
		page[1] |= flagBufferFence
	}
	l.initBuffer(c, page)
	return n
}

func (l BranchBuffered) initBuffer(c *Config, page []byte) {
	if _, hi, ok := bufWindow(c, page); ok {
		runReset(page, hi)
		if page[1]&flagBufferFence != 0 {
			fenceReset(page, hi)
		}
	}
}

// BufferCount returns the number of buffered messages.
func (l BranchBuffered) BufferCount(c *Config, page []byte) int {
	if pageType(page) != l.Type() {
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
	if pageType(page) != l.Type() {
		return false
	}
	lo, hi, ok := bufWindow(c, page)
	if !ok {
		return false
	}
	first := runCount(page, hi) == 0
	if !runAppend(page, lo, hi, m) {
		return false
	}
	if page[1]&flagBufferFence != 0 {
		fenceWiden(page, hi, m.Key, first)
	}
	return true
}

// BufferRead returns the newest buffered message for key, consulting the
// fence first when present.
func (l BranchBuffered) BufferRead(c *Config, page []byte, key []byte) (Msg, bool) {
	if pageType(page) != l.Type() {
		return Msg{}, false
	}
	lo, hi, ok := bufWindow(c, page)
	if !ok {
		return Msg{}, false
	}
	if page[1]&flagBufferFence != 0 {
		if runCount(page, hi) == 0 || fenceSkip(page, hi, key) {
			return Msg{}, false
		}
	}
	return runSearch(page, lo, hi, key)
}

// DrainBuffer yields every buffered message in key order, arrival-stable
// within a key, then empties the buffer and resets the fence.
func (l BranchBuffered) DrainBuffer(c *Config, page []byte, sink func(Msg)) {
	if pageType(page) != l.Type() {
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
	runReset(page, hi)
	if page[1]&flagBufferFence != 0 {
		fenceReset(page, hi)
	}
}

// InsertSep on a buffered page requires an empty buffer (drain first);
// the buffer window re-initializes at the post-splice geometry.
func (l BranchBuffered) InsertSep(c *Config, page []byte, s Sep) bool {
	if pageType(page) != l.Type() {
		return false
	}
	if l.BufferCount(c, page) != 0 {
		return false
	}
	if !segbInsertSepBody(c, page, s) {
		return false
	}
	l.initBuffer(c, page)
	return true
}

// DeleteSep on a buffered page requires an empty buffer (drain first);
// the buffer window re-initializes at the post-splice geometry.
func (l BranchBuffered) DeleteSep(c *Config, page []byte, key []byte) bool {
	if pageType(page) != l.Type() {
		return false
	}
	if l.BufferCount(c, page) != 0 {
		return false
	}
	if !segbDeleteSepBody(c, page, key) {
		return false
	}
	l.initBuffer(c, page)
	return true
}
