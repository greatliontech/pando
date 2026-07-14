package bufbranch

// Stage A: buffer encodings over the segregated branch. In-page candidates
// place the buffer in the free gap between the suffix heap and the pointer
// array, with all bookkeeping inside the region — the branch page stays a
// bit-valid seg-b page whose Descend never reads the buffer, so the
// epsilon=1 zero-tax identity holds by construction.
//
// Message form (shared with the leaf entry vocabulary — op rides the flags
// byte): [Op u8][KLen u16][VLen u16][key][val].
//
// Round 1 measured the organization axis: sorted runs beat logs on the
// full message lifecycle and on reads; child-tagged logs are dominated.
// Round 2 adds the fence and placement hybrids. Logs and the unsorted
// sidecar remain as controls.

import (
	"bytes"
	"encoding/binary"
	"slices"

	"sort"

	"github.com/greatliontech/pando/spike/branchlayout"
)

var le = binary.LittleEndian

const (
	PageSize   = 4096
	ContentEnd = PageSize - 8
)

// segb is the unbuffered baseline the candidates extend.
var segb branchlayout.Branch

func init() {
	for _, c := range branchlayout.Candidates() {
		if c.Name() == "seg-b" {
			segb = c
		}
	}
}

// Buffered is one buffer-encoding candidate over a built branch page.
type Buffered interface {
	Name() string
	Init(page []byte, seps []branchlayout.Sep, p0 uint64) int
	Append(page []byte, m Msg) bool // false: full, drain required; page unmutated
	ReadCheck(page []byte, key []byte) ([]byte, bool)
	Drain(page []byte, sink func(Msg)) // key order, arrival-stable per key; empties
	Count(page []byte) int
}

// region is the buffer-usable window on a seg-b page: heap end (DataEnd)
// up to the pointer array.
func region(page []byte) (lo, hi int) {
	n := int(le.Uint16(page[0:]))
	p := int(le.Uint16(page[4:]))
	return int(le.Uint16(page[2:])), ContentEnd - p - 8*n
}

// window returns the candidate's usable buffer window. ok=false means the
// gap cannot hold even the bookkeeping (high separator loads): the page
// carries NO buffer state — writing meta below lo would stomp the suffix
// heap and break the descend identity.
func window(page []byte, fenced bool) (lo, hi int, ok bool) {
	lo, hi = region(page)
	if fenced {
		hi -= fenceBlock
	}
	return lo, hi, hi-4 >= lo
}

func msgSize(m Msg) int { return 5 + len(m.Key) + len(m.Val) }

func putMsg(dst []byte, m Msg) int {
	dst[0] = 0
	le.PutUint16(dst[1:], uint16(len(m.Key)))
	le.PutUint16(dst[3:], uint16(len(m.Val)))
	copy(dst[5:], m.Key)
	copy(dst[5+len(m.Key):], m.Val)
	return msgSize(m)
}

func getMsg(src []byte) (Msg, int) {
	kl := int(le.Uint16(src[1:]))
	vl := int(le.Uint16(src[3:]))
	return Msg{Key: src[5 : 5+kl], Val: src[5+kl : 5+kl+vl]}, 5 + kl + vl
}

func sortMsgs(msgs []Msg) {
	slices.SortStableFunc(msgs, func(a, b Msg) int { return bytes.Compare(a.Key, b.Key) })
}

// ---- sorted run: messages in key order (arrival-stable within a key) in
// buf[lo:hi), meta [Count u16][Bytes u16] at hi-4, u16 offset table
// growing down from the meta, message bytes packing up from lo. Shared by
// every sorted candidate.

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

// runSearch returns the newest value for key: the last equal entry.
func runSearch(b []byte, lo, hi int, key []byte) ([]byte, bool) {
	cnt := runCount(b, hi)
	idx := sort.Search(cnt, func(i int) bool {
		return bytes.Compare(runAt(b, lo, hi, i).Key, key) > 0
	})
	if idx == 0 {
		return nil, false
	}
	m := runAt(b, lo, hi, idx-1)
	if !bytes.Equal(m.Key, key) {
		return nil, false
	}
	return m.Val, true
}

// ---- fence: a conservative [min,max] key-prefix band. 50-byte block:
// [MinLen u8][MaxLen u8][min 24][max 24], valid only while count > 0.

const (
	fenceLen   = 24
	fenceBlock = 2 + 2*fenceLen
)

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

// ---- inlog: unsorted append log in the gap (round-1 control).

type inlog struct{}

func (inlog) Name() string { return "inlog" }

func (inlog) Init(page []byte, seps []branchlayout.Sep, p0 uint64) int {
	n := segb.Build(page, seps, p0)
	if _, hi, ok := window(page, false); ok {
		runReset(page, hi)
	}
	return n
}

func (inlog) Count(page []byte) int {
	_, hi, ok := window(page, false)
	if !ok {
		return 0
	}
	return runCount(page, hi)
}

func (inlog) Append(page []byte, m Msg) bool {
	lo, hi, ok := window(page, false)
	if !ok {
		return false
	}
	cnt := runCount(page, hi)
	used := int(le.Uint16(page[hi-2:]))
	sz := msgSize(m)
	if hi-4-used-sz < lo {
		return false
	}
	putMsg(page[hi-4-used-sz:], m)
	le.PutUint16(page[hi-4:], uint16(cnt+1))
	le.PutUint16(page[hi-2:], uint16(used+sz))
	return true
}

func (inlog) ReadCheck(page []byte, key []byte) ([]byte, bool) {
	_, hi, ok := window(page, false)
	if !ok {
		return nil, false
	}
	cnt := runCount(page, hi)
	used := int(le.Uint16(page[hi-2:]))
	// Messages pack downward, so the scan visits newest first: the FIRST
	// match is the newest value for the key.
	off := hi - 4 - used
	for i := 0; i < cnt; i++ {
		m, sz := getMsg(page[off:])
		if bytes.Equal(m.Key, key) {
			return m.Val, true
		}
		off += sz
	}
	return nil, false
}

func (inlog) Drain(page []byte, sink func(Msg)) {
	_, hi, ok := window(page, false)
	if !ok {
		return
	}
	cnt := runCount(page, hi)
	used := int(le.Uint16(page[hi-2:]))
	msgs := make([]Msg, 0, cnt)
	off := hi - 4 - used
	for i := 0; i < cnt; i++ {
		m, sz := getMsg(page[off:])
		msgs = append(msgs, m)
		off += sz
	}
	// Collected newest-first; arrival order before the stable sort, or
	// per-key drain order comes out reversed.
	slices.Reverse(msgs)
	sortMsgs(msgs)
	for _, m := range msgs {
		sink(m)
	}
	runReset(page, hi)
}

// ---- insorted: one sorted run in the gap, unfenced (round-1 winner).

type insorted struct{}

func (insorted) Name() string { return "insorted" }

func (insorted) Init(page []byte, seps []branchlayout.Sep, p0 uint64) int {
	n := segb.Build(page, seps, p0)
	if _, hi, ok := window(page, false); ok {
		runReset(page, hi)
	}
	return n
}

func (insorted) Count(page []byte) int {
	_, hi, ok := window(page, false)
	if !ok {
		return 0
	}
	return runCount(page, hi)
}

func (insorted) Append(page []byte, m Msg) bool {
	lo, hi, ok := window(page, false)
	if !ok {
		return false
	}
	return runAppend(page, lo, hi, m)
}

func (insorted) ReadCheck(page []byte, key []byte) ([]byte, bool) {
	lo, hi, ok := window(page, false)
	if !ok {
		return nil, false
	}
	return runSearch(page, lo, hi, key)
}

func (insorted) Drain(page []byte, sink func(Msg)) {
	lo, hi, ok := window(page, false)
	if !ok {
		return
	}
	cnt := runCount(page, hi)
	for i := 0; i < cnt; i++ {
		sink(runAt(page, lo, hi, i))
	}
	runReset(page, hi)
}

// ---- insortedF: the sorted run behind a fence.

type insortedF struct{}

func (insortedF) Name() string { return "insorted-f" }

func (insortedF) Init(page []byte, seps []branchlayout.Sep, p0 uint64) int {
	n := segb.Build(page, seps, p0)
	if _, mb, ok := window(page, true); ok {
		fenceReset(page, mb)
		runReset(page, mb)
	}
	return n
}

func (insortedF) Count(page []byte) int {
	_, mb, ok := window(page, true)
	if !ok {
		return 0
	}
	return runCount(page, mb)
}

func (insortedF) Append(page []byte, m Msg) bool {
	lo, mb, ok := window(page, true)
	if !ok {
		return false
	}
	first := runCount(page, mb) == 0
	if !runAppend(page, lo, mb, m) {
		return false
	}
	fenceWiden(page, mb, m.Key, first)
	return true
}

func (insortedF) ReadCheck(page []byte, key []byte) ([]byte, bool) {
	lo, mb, ok := window(page, true)
	if !ok {
		return nil, false
	}
	if runCount(page, mb) == 0 || fenceSkip(page, mb, key) {
		return nil, false
	}
	return runSearch(page, lo, mb, key)
}

func (insortedF) Drain(page []byte, sink func(Msg)) {
	lo, mb, ok := window(page, true)
	if !ok {
		return
	}
	cnt := runCount(page, mb)
	for i := 0; i < cnt; i++ {
		sink(runAt(page, lo, mb, i))
	}
	runReset(page, mb)
	fenceReset(page, mb)
}

// ---- sidecar: unsorted log in a separate page, fenced (round-1 control).

type sidecar struct {
	side []byte
}

func (*sidecar) Name() string { return "sidecar" }

func (s *sidecar) Init(page []byte, seps []branchlayout.Sep, p0 uint64) int {
	n := segb.Build(page, seps, p0)
	if _, mb, ok := window(page, true); ok {
		fenceReset(page, mb)
		runReset(page, mb) // count/bytes track the sidecar log
	}
	s.side = make([]byte, PageSize)
	return n
}

func (s *sidecar) Count(page []byte) int {
	_, mb, ok := window(page, true)
	if !ok {
		return 0
	}
	return runCount(page, mb)
}

func (s *sidecar) Append(page []byte, m Msg) bool {
	_, mb, ok := window(page, true)
	if !ok {
		return false
	}
	cnt := runCount(page, mb)
	used := int(le.Uint16(page[mb-2:]))
	sz := msgSize(m)
	if used+sz > ContentEnd {
		return false
	}
	putMsg(s.side[used:], m)
	fenceWiden(page, mb, m.Key, cnt == 0)
	le.PutUint16(page[mb-4:], uint16(cnt+1))
	le.PutUint16(page[mb-2:], uint16(used+sz))
	return true
}

func (s *sidecar) ReadCheck(page []byte, key []byte) ([]byte, bool) {
	_, mb, ok := window(page, true)
	if !ok {
		return nil, false
	}
	cnt := runCount(page, mb)
	if cnt == 0 || fenceSkip(page, mb, key) {
		return nil, false
	}
	// Sidecar log appends upward: the LAST match is the newest.
	var val []byte
	found := false
	off := 0
	for i := 0; i < cnt; i++ {
		m, sz := getMsg(s.side[off:])
		if bytes.Equal(m.Key, key) {
			val, found = m.Val, true
		}
		off += sz
	}
	return val, found
}

func (s *sidecar) Drain(page []byte, sink func(Msg)) {
	_, mb, ok := window(page, true)
	if !ok {
		return
	}
	cnt := runCount(page, mb)
	msgs := make([]Msg, 0, cnt)
	off := 0
	for i := 0; i < cnt; i++ {
		m, sz := getMsg(s.side[off:])
		msgs = append(msgs, m)
		off += sz
	}
	sortMsgs(msgs)
	for _, m := range msgs {
		sink(m)
	}
	runReset(page, mb)
	fenceReset(page, mb)
}

// ---- spill: fenced sorted run in the gap, overflowing into a sorted
// sidecar run. Reads hit the newer in-page run first; the merge-on-spill
// keeps the sidecar sorted so its reads stay binary and its drain
// sequential.

type spill struct {
	side  []byte
	arena []byte
	tmp   []Msg
}

func (*spill) Name() string { return "spill" }

func (s *spill) Init(page []byte, seps []branchlayout.Sep, p0 uint64) int {
	n := segb.Build(page, seps, p0)
	if _, mb, ok := window(page, true); ok {
		fenceReset(page, mb)
		runReset(page, mb)
	}
	s.side = make([]byte, PageSize)
	runReset(s.side, ContentEnd)
	return n
}

func (s *spill) Count(page []byte) int {
	_, mb, ok := window(page, true)
	if !ok {
		return 0
	}
	return runCount(page, mb) + runCount(s.side, ContentEnd)
}

func (s *spill) Append(page []byte, m Msg) bool {
	lo, mb, ok := window(page, true)
	if !ok {
		return false
	}
	first := s.Count(page) == 0
	if runAppend(page, lo, mb, m) {
		fenceWiden(page, mb, m.Key, first)
		return true
	}
	// The retry after the merge appends into an EMPTY in-page run; if even
	// that cannot hold m, refuse before mutating anything.
	if lo+msgSize(m) > mb-4-2 {
		return false
	}
	// Spill: merge the in-page run into the sidecar run, then retry.
	inCnt := runCount(page, mb)
	inBytes := int(le.Uint16(page[mb-2:]))
	sideCnt := runCount(s.side, ContentEnd)
	sideBytes := int(le.Uint16(s.side[ContentEnd-2:]))
	if sideBytes+inBytes+4+2*(sideCnt+inCnt) > ContentEnd {
		return false // sidecar cannot absorb the spill: drain required
	}
	// Copy both runs into the arena (the rewrite would otherwise read
	// bytes it is overwriting), merge older-side-first on ties.
	s.arena = s.arena[:0]
	s.tmp = s.tmp[:0]
	appendRun := func(b []byte, lo, hi, cnt int) []int {
		idx := make([]int, cnt)
		for i := 0; i < cnt; i++ {
			m := runAt(b, lo, hi, i)
			start := len(s.arena)
			s.arena = append(s.arena, m.Key...)
			s.arena = append(s.arena, m.Val...)
			s.tmp = append(s.tmp, Msg{Key: s.arena[start : start+len(m.Key)], Val: s.arena[start+len(m.Key):]})
			idx[i] = len(s.tmp) - 1
		}
		return idx
	}
	sideIdx := appendRun(s.side, 0, ContentEnd, sideCnt)
	inIdx := appendRun(page, lo, mb, inCnt)
	runReset(s.side, ContentEnd)
	i, j := 0, 0
	for i < len(sideIdx) || j < len(inIdx) {
		var next Msg
		if j >= len(inIdx) || (i < len(sideIdx) && bytes.Compare(s.tmp[sideIdx[i]].Key, s.tmp[inIdx[j]].Key) <= 0) {
			next = s.tmp[sideIdx[i]]
			i++
		} else {
			next = s.tmp[inIdx[j]]
			j++
		}
		if !runAppend(s.side, 0, ContentEnd, next) {
			panic("spill merge overflow despite capacity check")
		}
	}
	runReset(page, mb)
	if !runAppend(page, lo, mb, m) {
		panic("append to empty in-page run failed")
	}
	fenceWiden(page, mb, m.Key, first)
	return true
}

func (s *spill) ReadCheck(page []byte, key []byte) ([]byte, bool) {
	lo, mb, ok := window(page, true)
	if !ok {
		return nil, false
	}
	if s.Count(page) == 0 || fenceSkip(page, mb, key) {
		return nil, false
	}
	if v, ok := runSearch(page, lo, mb, key); ok {
		return v, ok // in-page messages are newer than spilled ones
	}
	return runSearch(s.side, 0, ContentEnd, key)
}

func (s *spill) Drain(page []byte, sink func(Msg)) {
	lo, mb, ok := window(page, true)
	if !ok {
		return
	}
	inCnt := runCount(page, mb)
	sideCnt := runCount(s.side, ContentEnd)
	i, j := 0, 0
	for i < sideCnt || j < inCnt {
		if j >= inCnt {
			sink(runAt(s.side, 0, ContentEnd, i))
			i++
			continue
		}
		if i >= sideCnt {
			sink(runAt(page, lo, mb, j))
			j++
			continue
		}
		if bytes.Compare(runAt(s.side, 0, ContentEnd, i).Key, runAt(page, lo, mb, j).Key) <= 0 {
			sink(runAt(s.side, 0, ContentEnd, i)) // older side first on ties
			i++
		} else {
			sink(runAt(page, lo, mb, j))
			j++
		}
	}
	runReset(page, mb)
	runReset(s.side, ContentEnd)
	fenceReset(page, mb)
}

// Candidates enumerates every buffer encoding for the oracle; RoundTwo is
// the benchmark set (taglog retired round 1: dominated on every axis).
func Candidates() []Buffered {
	return []Buffered{inlog{}, insorted{}, insortedF{}, &sidecar{}, &spill{}}
}

func RoundTwo() []Buffered { return Candidates() }
