package tree

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// memPager is the tree tests' page seam: a fixed arena (mirroring the
// real mapping's map-once reservation, so borrowed slices never move),
// append allocation, an explicit committed frontier, and a retire
// multiset the conservation checks audit.
type memPager struct {
	chunks    []memChunk // ascending by first id; borrowed slices never move
	next      node.UnitID
	committed node.UnitID // ids below are not writable (simulated durable state)
	retired   map[node.UnitID]int
	runOK     map[node.UnitID]bool        // extent-run digest dedup
	verifyErr map[node.UnitID]error       // injected digest failures
	judgeErr  map[node.UnitID]error       // injected judge rejections (a frame rotted after its verification)
	allocEnd  map[node.UnitID]node.UnitID // each unit -> its allocation's end (exclusive): the run-length bound
	frameLen  map[node.UnitID]int         // head -> frameUnits (>0), multi-unit interior -> -1 (0-unit slice)
	exempt    map[node.UnitID]struct{}    // overflow-extent follower units (never frame heads)

	noWindows  bool // AllocWindowRun refuses: exercises the slab fallback
	windowRuns int  // AllocWindowRun grants

	savedFrontier      node.UnitID
	saveDepth          int
	reuseRPL           bool
	freeQueue          []node.UnitID
	retireEvents       []node.UnitID
	reusedEpoch        map[node.UnitID]uint8
	reusedUndos        []memReusedUnitState
	epochOverride      map[node.UnitID]uint8
	unwritableOverride map[node.UnitID]bool

	batchEpochCalls int
	frameReads      int
	runReads        int
	judgedReads     int
	takenUnits      int
	readsByID       map[node.UnitID]int
	judgedByID      map[node.UnitID]int
	onAllocExtent   func()

	bench       bool          // benchmark mode: skip 0xAA debug poison, flat retire/allocEnd fast path
	traceReads  bool          // opt-in untimed read tracing on bench fixtures
	readTrace   []node.UnitID // Frame IDs recorded when traceReads is armed
	lastChunk   int           // 1-slot chunkOf lookup cache
	freeChunks  [][]byte      // chunk buffers recycled across restore()
	retiredList []node.UnitID // flat retire log in bench mode (mirrors Pager.retired)
	allocEnds   []node.UnitID // dense id -> allocEnd for id < benchDenseLimit in bench mode
	frameLens   []int         // dense id -> frameLen (>0 head, -1 interior, -2 exempt follower, 0 raw) in bench mode
}

type memCheckpoint struct {
	next      node.UnitID
	committed node.UnitID
	chunks    int
}

type memReusedUnitState struct {
	id        node.UnitID
	hasEnd    bool
	end       node.UnitID
	hasFrame  bool
	frameLen  int
	wasExempt bool
}

type memSavepoint struct {
	depth             int
	next              node.UnitID
	chunks            int
	prevSavedFrontier node.UnitID
	retireEventsLen   int
	reusedUndosLen    int
	freeQueueSnap     []node.UnitID
	reusedEpochSnap   map[node.UnitID]uint8
}

const (
	benchDenseLimit = 1 << 20
	memFrameExempt  = -2
)

// memChunk is one lazily allocated stretch of the page arena covering
// ids [first, first+pages). Runs never span chunks: a run that does
// not fit the newest chunk's remainder opens a fresh chunk at the
// current frontier — the old chunk's tail bytes go unused, and lookups
// resolve overlapping ranges to the newest chunk. A run larger than a
// chunk gets a chunk of its own size. Chunks are never reallocated, so
// every slice handed out stays valid for the pager's lifetime — the
// property the real mapping's map-once reservation gives.
type memChunk struct {
	first node.UnitID
	buf   []byte
}

// memChunkPages is the default chunk size in pages (8 MiB at 4 KiB):
// small suites touch a few chunks, large ones grow on demand, and a
// suite of parallel test processes no longer pre-reserves hundreds of
// megabytes each.
const (
	memUnitSize   = 4096
	memChunkPages = 2048
)

func newMemPager() *memPager {
	return &memPager{
		next:          1, // id 0 is never valid
		committed:     1,
		savedFrontier: 1,
		retired:       map[node.UnitID]int{},
		runOK:         map[node.UnitID]bool{},
		verifyErr:     map[node.UnitID]error{},
		allocEnd:      map[node.UnitID]node.UnitID{},
		frameLen:      map[node.UnitID]int{},
		exempt:        map[node.UnitID]struct{}{},
	}
}

func newBenchMemPager() *memPager {
	m := newMemPager()
	m.bench = true
	return m
}

func (m *memPager) allocEndOf(id node.UnitID) (node.UnitID, bool) {
	if m.bench && id < benchDenseLimit {
		if int(id) < len(m.allocEnds) && m.allocEnds[id] != 0 {
			return m.allocEnds[id], true
		}
		return 0, false
	}
	end, ok := m.allocEnd[id]
	return end, ok
}

func (m *memPager) frameLenOf(id node.UnitID) (int, bool) {
	if m.bench && id < benchDenseLimit {
		if int(id) < len(m.frameLens) {
			fl := m.frameLens[id]
			if fl > 0 {
				return fl, true
			}
			if fl == -1 {
				return 0, true
			}
		}
		return 0, false
	}
	fl, ok := m.frameLen[id]
	if !ok {
		return 0, false
	}
	if fl < 0 {
		return 0, true
	}
	return fl, true
}

func (m *memPager) isExempt(id node.UnitID) bool {
	if m.bench && id < benchDenseLimit {
		return int(id) < len(m.frameLens) && m.frameLens[id] == memFrameExempt
	}
	_, ok := m.exempt[id]
	return ok
}

func (m *memPager) setFrameLen(id node.UnitID, fl int) {
	if m.bench && id < benchDenseLimit {
		if int(id) >= len(m.frameLens) {
			grow := max(int(id)+1, max(4096, len(m.frameLens)*2))
			nextLens := make([]int, min(grow, benchDenseLimit))
			copy(nextLens, m.frameLens)
			m.frameLens = nextLens
		}
		m.frameLens[id] = fl
		return
	}
	m.frameLen[id] = fl
}

func (m *memPager) exemptOverlaps(first node.UnitID, n int) bool {
	if n <= 0 {
		return false
	}
	rem := clampUnitSetRem(first, n)
	last := first + node.UnitID(rem-1)
	if m.bench && first < benchDenseLimit {
		denseLim := int(min(uint64(first)+rem, min(benchDenseLimit, uint64(len(m.frameLens)))))
		for u := int(first); u < denseLim; u++ {
			if m.frameLens[u] == memFrameExempt {
				return true
			}
		}
		if last < benchDenseLimit || len(m.exempt) == 0 {
			return false
		}
		first = benchDenseLimit
		rem = uint64(last - first + 1)
	} else if len(m.exempt) == 0 {
		return false
	}
	if rem <= uint64(len(m.exempt)) {
		for i := uint64(0); i < rem; i++ {
			if _, bad := m.exempt[first+node.UnitID(i)]; bad {
				return true
			}
		}
		return false
	}
	for id := range m.exempt {
		if id >= first && id <= last {
			return true
		}
	}
	return false
}

func (m *memPager) save() memCheckpoint {
	return memCheckpoint{next: m.next, committed: m.committed, chunks: len(m.chunks)}
}

func (m *memPager) restore(cp memCheckpoint) {
	for i := cp.chunks; i < len(m.chunks); i++ {
		m.freeChunks = append(m.freeChunks, m.chunks[i].buf)
		m.chunks[i] = memChunk{}
	}
	m.chunks = m.chunks[:cp.chunks]
	if m.lastChunk >= len(m.chunks) {
		m.lastChunk = max(0, len(m.chunks)-1)
	}
	if m.bench && cp.next < m.next && uint64(cp.next) < uint64(len(m.allocEnds)) {
		clear(m.allocEnds[int(cp.next):int(min(uint64(m.next), uint64(len(m.allocEnds))))])
	}
	if m.bench && cp.next < m.next && uint64(cp.next) < uint64(len(m.frameLens)) {
		clear(m.frameLens[int(cp.next):int(min(uint64(m.next), uint64(len(m.frameLens))))])
	}
	if !m.bench || m.next > benchDenseLimit {
		start := cp.next
		if m.bench && start < benchDenseLimit {
			start = benchDenseLimit
		}
		for u := start; u < m.next; u++ {
			delete(m.allocEnd, u)
			delete(m.frameLen, u)
		}
	}
	if len(m.exempt) > 0 && cp.next < m.next {
		if cp.next == 1 {
			clear(m.exempt)
		} else {
			for u := range m.exempt {
				if u >= cp.next {
					delete(m.exempt, u)
				}
			}
		}
	}
	m.next = cp.next
	m.committed = cp.committed
	m.savedFrontier = cp.committed
	m.saveDepth = 0
	m.retiredList = m.retiredList[:0]
	m.retireEvents = m.retireEvents[:0]
	m.reusedUndos = m.reusedUndos[:0]
	m.freeQueue = m.freeQueue[:0]
	if len(m.reusedEpoch) > 0 {
		clear(m.reusedEpoch)
	}
	if len(m.retired) > 0 {
		clear(m.retired)
	}
	if len(m.runOK) > 0 {
		clear(m.runOK)
	}
}

func (m *memPager) pageReads() int {
	return m.frameReads + m.runReads
}

func (m *memPager) trackReads() {
	if m.readsByID == nil {
		m.readsByID = make(map[node.UnitID]int)
	}
	m.resetCounts()
}

func (m *memPager) trackJudged() {
	if m.judgedByID == nil {
		m.judgedByID = make(map[node.UnitID]int)
	}
	m.resetCounts()
}

func (m *memPager) resetCounts() {
	m.frameReads = 0
	m.runReads = 0
	m.judgedReads = 0
	if len(m.readsByID) > 0 {
		clear(m.readsByID)
	}
	if len(m.judgedByID) > 0 {
		clear(m.judgedByID)
	}
	m.readTrace = m.readTrace[:0]
}

func (m *memPager) setUnitEpoch(id node.UnitID, ep uint8) {
	if m.epochOverride == nil {
		m.epochOverride = make(map[node.UnitID]uint8)
	}
	m.epochOverride[id] = ep
}

func (m *memPager) clearUnitEpoch(id node.UnitID) {
	delete(m.epochOverride, id)
}

func (m *memPager) markSiblingUnits(first node.UnitID, n int) {
	if m.epochOverride == nil {
		m.epochOverride = make(map[node.UnitID]uint8)
	}
	if m.unwritableOverride == nil {
		m.unwritableOverride = make(map[node.UnitID]bool)
	}
	for i := 0; i < n; i++ {
		u := first + node.UnitID(i)
		m.epochOverride[u] = 2
		m.unwritableOverride[u] = true
	}
}

func (m *memPager) pushSavepoint() memSavepoint {
	sp := memSavepoint{
		depth:             m.saveDepth,
		next:              m.next,
		chunks:            len(m.chunks),
		prevSavedFrontier: m.savedFrontier,
		retireEventsLen:   len(m.retireEvents),
		reusedUndosLen:    len(m.reusedUndos),
		freeQueueSnap:     slices.Clone(m.freeQueue),
		reusedEpochSnap:   maps.Clone(m.reusedEpoch),
	}
	for u := range m.reusedEpoch {
		m.reusedEpoch[u] = 1
	}
	m.savedFrontier = m.next
	m.saveDepth++
	return sp
}

func (m *memPager) rollbackSavepoint(sp memSavepoint) {
	for i := sp.chunks; i < len(m.chunks); i++ {
		m.freeChunks = append(m.freeChunks, m.chunks[i].buf)
		m.chunks[i] = memChunk{}
	}
	m.chunks = m.chunks[:sp.chunks]
	if m.lastChunk >= len(m.chunks) {
		m.lastChunk = max(0, len(m.chunks)-1)
	}
	for u := sp.next; u < m.next; u++ {
		delete(m.allocEnd, u)
		delete(m.frameLen, u)
		delete(m.exempt, u)
		delete(m.runOK, u)
	}
	for i := len(m.reusedUndos) - 1; i >= sp.reusedUndosLen; i-- {
		undo := m.reusedUndos[i]
		if undo.hasEnd {
			m.allocEnd[undo.id] = undo.end
		} else {
			delete(m.allocEnd, undo.id)
		}
		if undo.hasFrame {
			m.frameLen[undo.id] = undo.frameLen
		} else {
			delete(m.frameLen, undo.id)
		}
		if undo.wasExempt {
			m.exempt[undo.id] = struct{}{}
		} else {
			delete(m.exempt, undo.id)
		}
		delete(m.runOK, undo.id)
	}
	m.reusedUndos = m.reusedUndos[:sp.reusedUndosLen]
	for i := len(m.retireEvents) - 1; i >= sp.retireEventsLen; i-- {
		u := m.retireEvents[i]
		if c := m.retired[u]; c <= 1 {
			delete(m.retired, u)
		} else {
			m.retired[u] = c - 1
		}
	}
	m.retireEvents = m.retireEvents[:sp.retireEventsLen]
	m.freeQueue = slices.Clone(sp.freeQueueSnap)
	if sp.reusedEpochSnap == nil {
		clear(m.reusedEpoch)
	} else {
		m.reusedEpoch = maps.Clone(sp.reusedEpochSnap)
	}
	m.next = sp.next
	m.savedFrontier = sp.prevSavedFrontier
	m.saveDepth = sp.depth
}

func (m *memPager) clone() *memPager {
	chunks := make([]memChunk, len(m.chunks))
	for i, c := range m.chunks {
		chunks[i] = memChunk{first: c.first, buf: bytes.Clone(c.buf)}
	}
	cp := &memPager{
		chunks:             chunks,
		next:               m.next,
		committed:          m.committed,
		savedFrontier:      m.savedFrontier,
		saveDepth:          m.saveDepth,
		reuseRPL:           m.reuseRPL,
		noWindows:          m.noWindows,
		windowRuns:         m.windowRuns,
		bench:              m.bench,
		retired:            maps.Clone(m.retired),
		runOK:              maps.Clone(m.runOK),
		verifyErr:          maps.Clone(m.verifyErr),
		judgeErr:           maps.Clone(m.judgeErr),
		allocEnd:           maps.Clone(m.allocEnd),
		frameLen:           maps.Clone(m.frameLen),
		exempt:             maps.Clone(m.exempt),
		freeQueue:          slices.Clone(m.freeQueue),
		retireEvents:       slices.Clone(m.retireEvents),
		reusedEpoch:        maps.Clone(m.reusedEpoch),
		reusedUndos:        slices.Clone(m.reusedUndos),
		epochOverride:      maps.Clone(m.epochOverride),
		unwritableOverride: maps.Clone(m.unwritableOverride),
		retiredList:        slices.Clone(m.retiredList),
		allocEnds:          slices.Clone(m.allocEnds),
		frameLens:          slices.Clone(m.frameLens),
	}
	if cp.retired == nil {
		cp.retired = map[node.UnitID]int{}
	}
	if cp.runOK == nil {
		cp.runOK = map[node.UnitID]bool{}
	}
	if cp.verifyErr == nil {
		cp.verifyErr = map[node.UnitID]error{}
	}
	if cp.allocEnd == nil {
		cp.allocEnd = map[node.UnitID]node.UnitID{}
	}
	if cp.frameLen == nil {
		cp.frameLen = map[node.UnitID]int{}
	}
	if cp.exempt == nil {
		cp.exempt = map[node.UnitID]struct{}{}
	}
	return cp
}

// chunkOf returns the chunk holding id, nil when none does.
func (m *memPager) chunkOf(id node.UnitID) *memChunk {
	n := len(m.chunks)
	if n == 0 {
		return nil
	}
	if idx := m.lastChunk; uint(idx) < uint(n) {
		c := &m.chunks[idx]
		if id >= c.first && (idx+1 == n || id < m.chunks[idx+1].first) {
			if uint64(id-c.first) < uint64(len(c.buf)/memUnitSize) {
				return c
			}
			return nil
		}
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if m.chunks[mid].first > id {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo == 0 {
		return nil
	}
	m.lastChunk = lo - 1
	c := &m.chunks[lo-1]
	if uint64(id-c.first) >= uint64(len(c.buf)/memUnitSize) {
		return nil
	}
	return c
}

// slice returns the bytes of the n pages at first, which must lie in
// one chunk.
func (m *memPager) slice(first node.UnitID, n int) []byte {
	if n <= 0 {
		return nil
	}
	c := m.chunkOf(first)
	if c == nil {
		return nil
	}
	chunkPages := uint64(len(c.buf) / memUnitSize)
	offPages := uint64(first - c.first)
	if offPages >= chunkPages || uint64(n) > chunkPages-offPages {
		return nil
	}
	off := int(offPages) * memUnitSize
	return c.buf[off : off+n*memUnitSize]
}

// arenaAt returns the page bytes for tests that poke at raw pages.
func (m *memPager) arenaAt(id node.UnitID) []byte { return m.slice(id, 1) }

func (m *memPager) Unit(id node.UnitID) []byte {
	if id == 0 || id >= m.next {
		return nil
	}
	return m.slice(id, 1)
}

func (m *memPager) Readable(first node.UnitID, n int) bool {
	if n <= 0 || first == 0 || first >= m.next || uint64(n) > uint64(m.next-first) {
		return false
	}
	if m.isExempt(first) {
		return false
	}
	if fl, ok := m.frameLenOf(first); ok {
		if fl == n {
			return !m.exemptOverlaps(first, n) && m.slice(first, n) != nil
		}
		if fl == 1 && n > 1 {
			end, ok := m.allocEndOf(first)
			if !ok || first >= end || uint64(n) > uint64(end-first) {
				return false
			}
			return m.isExempt(first+node.UnitID(n-1)) && m.slice(first, n) != nil
		}
		return false
	}
	return m.rawRun(first, n) != nil
}

func (m *memPager) benchUnit1OK(id node.UnitID) bool {
	return m.bench && !m.traceReads && id > 0 && id < m.next &&
		uint64(id) < uint64(len(m.frameLens)) && m.frameLens[id] == 1 &&
		(uint64(id) >= uint64(len(m.allocEnds)) || m.allocEnds[id] == 0 || m.allocEnds[id] > id)
}

func (m *memPager) rawRun(first node.UnitID, n int) []byte {
	if n <= 0 || first == 0 || first >= m.next || uint64(n) > uint64(m.next-first) {
		return nil
	}
	if fl, ok := m.frameLenOf(first); ok {
		if fl != n {
			return nil
		}
	} else if end, ok := m.allocEndOf(first); ok && (first >= end || uint64(n) > uint64(end-first)) {
		return nil
	}
	if m.exemptOverlaps(first, n) {
		return nil
	}
	return m.slice(first, n)
}

func (m *memPager) Run(first node.UnitID, n int) []byte {
	if n == 1 && m.benchUnit1OK(first) {
		return m.slice(first, 1)
	}
	if !m.bench || m.traceReads {
		m.runReads++
		if m.readsByID != nil {
			m.readsByID[first]++
		}
	}
	return m.rawRun(first, n)
}

func (m *memPager) Frame(first node.UnitID, n int) ([]byte, error) {
	if n == 1 && len(m.verifyErr) == 0 && m.benchUnit1OK(first) {
		if b := m.slice(first, 1); b != nil {
			return b, nil
		}
	}
	if !m.bench || m.traceReads {
		m.frameReads++
		if m.readsByID != nil {
			m.readsByID[first]++
		}
		if m.traceReads {
			m.readTrace = append(m.readTrace, first)
		}
	}
	if err := m.Verify(first, n); err != nil {
		return nil, err
	}
	b := m.rawRun(first, n)
	if b == nil {
		return nil, fmt.Errorf("unreadable frame %d+%d", first, n)
	}
	return b, nil
}

func (m *memPager) ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error) {
	if !m.bench {
		m.judgedReads++
		if m.judgedByID != nil {
			m.judgedByID[first]++
		}
	}
	b := m.rawRun(first, n)
	if b == nil {
		return nil, fmt.Errorf("unreadable frame %d+%d", first, n)
	}
	if err := m.judgeErr[first]; err != nil {
		return nil, err
	}
	if cap(dst) < len(b) {
		dst = make([]byte, len(b))
	} else {
		dst = dst[:len(b)]
	}
	copy(dst, b)
	return dst, nil
}

func (m *memPager) ExtentBody(head node.UnitID, _ []byte, length uint64) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	followers, ok := node.ExtentFollowers(length)
	if !ok {
		return nil, fmt.Errorf("%w: extent %d: length %d past its run of 0 bytes", ErrCorrupt, head, length)
	}
	if !m.Readable(head, 1+followers) {
		return nil, fmt.Errorf("%w: extent %d run unreadable", ErrCorrupt, head)
	}
	b := m.slice(head, 1+followers)
	if b == nil {
		return nil, fmt.Errorf("%w: extent %d run unreadable", ErrCorrupt, head)
	}
	if uint64(len(b)-memUnitSize) < length {
		return nil, fmt.Errorf("%w: extent %d: length %d past its run of %d bytes", ErrCorrupt, head, length, len(b)-memUnitSize)
	}
	return b[memUnitSize : memUnitSize+int(length)], nil
}

func (m *memPager) ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	b, err := m.ExtentBody(head, hb, length)
	if err != nil {
		return nil, err
	}
	if jerr := m.judgeErr[head+1]; jerr != nil {
		return nil, jerr
	}
	if cap(dst) < len(b) {
		dst = make([]byte, len(b))
	} else {
		dst = dst[:len(b)]
	}
	copy(dst, b)
	return dst, nil
}

func (m *memPager) Verify(first node.UnitID, n int) error {
	if n == 1 && m.benchUnit1OK(first) {
		if len(m.verifyErr) == 0 {
			return nil
		}
		return m.verifyErr[first]
	}
	if fl, ok := m.frameLenOf(first); ok && fl != n {
		return fmt.Errorf("verify of %d units at %d mismatches frame length %d", n, first, fl)
	}
	if end, ok := m.allocEndOf(first); ok && (n <= 0 || first >= end || uint64(n) > uint64(end-first)) {
		return fmt.Errorf("verify of %d units at %d crosses the allocation ending at %d", n, first, end)
	}
	if m.exemptOverlaps(first, n) {
		return fmt.Errorf("verify of %d units at %d overlaps overflow follower", n, first)
	}
	if len(m.verifyErr) == 0 {
		return nil
	}
	return m.verifyErr[first]
}

func (m *memPager) naturalUnitEpoch(u node.UnitID) uint8 {
	if u == 0 {
		return 0
	}
	if u < m.committed {
		return m.reusedEpoch[u]
	}
	if u >= m.next {
		return 0
	}
	if m.saveDepth > 0 && u < m.savedFrontier {
		return 1
	}
	return 2
}

func (m *memPager) unitEpoch(u node.UnitID) uint8 {
	if ep, ok := m.epochOverride[u]; ok {
		return ep
	}
	return m.naturalUnitEpoch(u)
}

func (m *memPager) unwritableOverlaps(first node.UnitID, n int) bool {
	if n <= 0 || len(m.unwritableOverride) == 0 {
		return false
	}
	rem := clampUnitSetRem(first, n)
	last := first + node.UnitID(rem-1)
	if rem <= uint64(len(m.unwritableOverride)) {
		for i := uint64(0); i < rem; i++ {
			if m.unwritableOverride[first+node.UnitID(i)] {
				return true
			}
		}
		return false
	}
	for id, bad := range m.unwritableOverride {
		if bad && id >= first && id <= last {
			return true
		}
	}
	return false
}

func (m *memPager) Writable(id node.UnitID, n int) []byte {
	if n == 1 && id >= m.committed && m.benchUnit1OK(id) {
		return m.slice(id, 1)
	}
	if n <= 0 || id == 0 || id >= m.next || uint64(n) > uint64(m.next-id) {
		return nil
	}
	if m.bench {
		if id < m.committed {
			return nil
		}
	} else {
		if m.unwritableOverlaps(id, n) {
			return nil
		}
		ep2Lo := max(node.UnitID(1), m.committed)
		if m.saveDepth > 0 {
			ep2Lo = max(ep2Lo, m.savedFrontier)
		}
		end := id + node.UnitID(n)
		if id < ep2Lo {
			belowEnd := min(end, ep2Lo)
			if uint64(belowEnd-id) > uint64(len(m.reusedEpoch)+len(m.epochOverride)) {
				return nil
			}
			for u := id; u < belowEnd; u++ {
				if m.unitEpoch(u) != 2 {
					return nil
				}
			}
		}
		if end > ep2Lo && len(m.epochOverride) > 0 {
			aboveLo := max(id, ep2Lo)
			aboveRem := uint64(end - aboveLo)
			if aboveRem <= uint64(len(m.epochOverride)) {
				for u := aboveLo; u < end; u++ {
					if ep, ok := m.epochOverride[u]; ok && ep != 2 {
						return nil
					}
				}
			} else {
				for u, ep := range m.epochOverride {
					if u >= aboveLo && u < end && ep != 2 {
						return nil
					}
				}
			}
		}
	}
	if fl, ok := m.frameLenOf(id); ok {
		if fl != n {
			return nil
		}
	} else if end, ok := m.allocEndOf(id); ok && (id >= end || uint64(n) > uint64(end-id)) {
		return nil
	}
	if m.exemptOverlaps(id, n) {
		return nil
	}
	return m.slice(id, n)
}

func (m *memPager) MaxAllocEpoch(first node.UnitID, n int) uint8 {
	if n <= 0 {
		return 0
	}
	if m.bench {
		lo := max(node.UnitID(1), m.committed)
		if lo >= m.next {
			return 0
		}
		rem := clampUnitSetRem(first, n)
		if first < m.next && first+node.UnitID(rem-1) >= lo {
			return 2
		}
		return 0
	}
	rem := clampUnitSetRem(first, n)
	last := first + node.UnitID(rem-1)
	ep1Lo := max(node.UnitID(1), m.committed)
	ep2Lo := ep1Lo
	if m.saveDepth > 0 {
		ep2Lo = max(ep2Lo, m.savedFrontier)
	}
	if len(m.epochOverride) == 0 {
		if ep2Lo < m.next && first < m.next && last >= ep2Lo {
			return 2
		}
		var maxEp uint8
		if m.saveDepth > 0 && ep1Lo < m.savedFrontier && first < m.savedFrontier && last >= ep1Lo {
			maxEp = 1
		}
		if len(m.reusedEpoch) > 0 {
			if rem <= uint64(len(m.reusedEpoch)) {
				for i := uint64(0); i < rem; i++ {
					if ep := m.reusedEpoch[first+node.UnitID(i)]; ep > maxEp {
						maxEp = ep
						if maxEp >= 2 {
							return 2
						}
					}
				}
			} else {
				for id, ep := range m.reusedEpoch {
					if id >= first && id <= last && ep > maxEp {
						maxEp = ep
						if maxEp >= 2 {
							return 2
						}
					}
				}
			}
		}
		return maxEp
	}
	if rem <= uint64(len(m.epochOverride)+len(m.reusedEpoch)+2) {
		var maxEp uint8
		for i := uint64(0); i < rem; i++ {
			if ep := m.unitEpoch(first + node.UnitID(i)); ep > maxEp {
				maxEp = ep
			}
		}
		return maxEp
	}
	var maxEp uint8
	for id, ep := range m.epochOverride {
		if id >= first && id <= last && ep > maxEp {
			maxEp = ep
		}
	}
	for id, ep := range m.reusedEpoch {
		if id >= first && id <= last && ep > maxEp {
			if _, overridden := m.epochOverride[id]; !overridden {
				maxEp = ep
			}
		}
	}
	if maxEp < 2 && ep2Lo < m.next && first < m.next && last >= ep2Lo {
		lo := max(first, ep2Lo)
		hiExcl := m.next
		if last < m.next-1 {
			hiExcl = last + 1
		}
		if uint64(hiExcl-lo) > uint64(len(m.epochOverride)) {
			maxEp = 2
		} else {
			for u := lo; u < hiExcl; u++ {
				if _, overridden := m.epochOverride[u]; !overridden {
					maxEp = 2
					break
				}
			}
		}
	}
	if maxEp < 1 && m.saveDepth > 0 && ep1Lo < m.savedFrontier && first < m.savedFrontier && last >= ep1Lo {
		lo := max(first, ep1Lo)
		hiExcl := m.savedFrontier
		if last < m.savedFrontier-1 {
			hiExcl = last + 1
		}
		if uint64(hiExcl-lo) > uint64(len(m.epochOverride)) {
			maxEp = 1
		} else {
			for u := lo; u < hiExcl; u++ {
				if _, overridden := m.epochOverride[u]; !overridden {
					maxEp = 1
					break
				}
			}
		}
	}
	return maxEp
}

func (m *memPager) FirstAllocEpochAbove(ids []node.UnitID, n int, maxEpoch uint8) (node.UnitID, bool) {
	if !m.bench {
		m.batchEpochCalls++
	}
	if m.bench {
		if maxEpoch >= 2 || n <= 0 {
			return 0, false
		}
		lo := max(node.UnitID(1), m.committed)
		if lo >= m.next {
			return 0, false
		}
		for _, id := range ids {
			rem := clampUnitSetRem(id, n)
			if id < m.next && id+node.UnitID(rem-1) >= lo {
				return id, true
			}
		}
		return 0, false
	}
	for _, id := range ids {
		if m.MaxAllocEpoch(id, n) > maxEpoch {
			return id, true
		}
	}
	return 0, false
}

func (m *memPager) Shadow(id node.UnitID, n int) (node.UnitID, []byte, error) {
	if !m.bench {
		m.takenUnits += n
	}
	src := m.rawRun(id, n)
	if src == nil {
		return 0, nil, fmt.Errorf("shadow of unreadable frame %d", id)
	}
	if err := m.judgeErr[id]; err != nil {
		return 0, nil, err
	}
	nid, buf := m.allocFrames(1, n)
	copy(buf, src)
	return nid, buf, nil
}

func (m *memPager) registerFrames(id node.UnitID, frames, frameUnits int) {
	if frames <= 0 || frameUnits <= 0 {
		return
	}
	for f := 0; f < frames; f++ {
		fStart := id + node.UnitID(f*frameUnits)
		fEnd := fStart + node.UnitID(frameUnits)
		for i := 0; i < frameUnits; i++ {
			u := fStart + node.UnitID(i)
			end := fEnd
			fl := frameUnits
			if i > 0 {
				end = u
				fl = -1
			}
			if m.bench && u < benchDenseLimit {
				m.allocEnds[u] = end
			} else {
				m.allocEnd[u] = end
			}
			m.setFrameLen(u, fl)
		}
	}
}

func (m *memPager) allocFrames(frames, frameUnits int) (node.UnitID, []byte) {
	id, buf := m.AllocRun(frames * frameUnits)
	m.registerFrames(id, frames, frameUnits)
	return id, buf
}

func (m *memPager) AllocFrames(frames, frameUnits int) (node.UnitID, []byte) {
	if !m.bench {
		m.takenUnits += frames * frameUnits
	}
	return m.allocFrames(frames, frameUnits)
}

func (m *memPager) AllocWindowFrames(frames, frameUnits int) (node.UnitID, []byte, bool) {
	if m.noWindows {
		return 0, nil, false
	}
	if !m.bench {
		m.takenUnits += frames * frameUnits
	}
	id, buf := m.allocFrames(frames, frameUnits)
	m.windowRuns++
	return id, buf, true
}

func (m *memPager) popFreeRun(n int) (node.UnitID, []byte, bool) {
	if n <= 0 || len(m.freeQueue) < n {
		return 0, nil, false
	}
	for i := 0; i+n <= len(m.freeQueue); i++ {
		id := m.freeQueue[i]
		contiguous := true
		for k := 1; k < n; k++ {
			if m.freeQueue[i+k] != id+node.UnitID(k) {
				contiguous = false
				break
			}
		}
		if !contiguous {
			continue
		}
		buf := m.slice(id, n)
		if buf == nil {
			continue
		}
		m.freeQueue = slices.Delete(m.freeQueue, i, i+n)
		if m.reusedEpoch == nil {
			m.reusedEpoch = make(map[node.UnitID]uint8)
		}
		end := id + node.UnitID(n)
		for k := 0; k < n; k++ {
			u := id + node.UnitID(k)
			if m.saveDepth > 0 {
				oldEnd, hasEnd := m.allocEnd[u]
				oldFL, hasFL := m.frameLen[u]
				_, wasEx := m.exempt[u]
				m.reusedUndos = append(m.reusedUndos, memReusedUnitState{
					id:        u,
					hasEnd:    hasEnd,
					end:       oldEnd,
					hasFrame:  hasFL,
					frameLen:  oldFL,
					wasExempt: wasEx,
				})
			}
			m.allocEnd[u] = end
			delete(m.frameLen, u)
			delete(m.exempt, u)
			delete(m.runOK, u)
			m.reusedEpoch[u] = 2
		}
		for j := range buf {
			buf[j] = 0xAA
		}
		return id, buf, true
	}
	return 0, nil, false
}

func (m *memPager) AllocRun(n int) (node.UnitID, []byte) {
	if !m.bench && m.reuseRPL {
		if id, buf, ok := m.popFreeRun(n); ok {
			return id, buf
		}
	}
	// Place the run in the last chunk if it fits, else open a chunk at
	// the current frontier sized to hold it.
	var c *memChunk
	if n > 0 && len(m.chunks) > 0 {
		last := &m.chunks[len(m.chunks)-1]
		if m.next >= last.first {
			offPages := uint64(m.next - last.first)
			lastPages := uint64(len(last.buf) / memUnitSize)
			if offPages < lastPages && uint64(n) <= lastPages-offPages {
				c = last
			}
		}
	}
	if c == nil {
		pages := max(n, memChunkPages)
		need := pages * memUnitSize
		var chunkBuf []byte
		for i := len(m.freeChunks) - 1; i >= 0; i-- {
			if len(m.freeChunks[i]) == need {
				chunkBuf = m.freeChunks[i]
				last := len(m.freeChunks) - 1
				m.freeChunks[i] = m.freeChunks[last]
				m.freeChunks[last] = nil
				m.freeChunks = m.freeChunks[:last]
				break
			}
		}
		if chunkBuf == nil {
			chunkBuf = make([]byte, need)
		}
		m.chunks = append(m.chunks, memChunk{first: m.next, buf: chunkBuf})
		c = &m.chunks[len(m.chunks)-1]
	}
	id := m.next
	end := id + node.UnitID(n)
	m.next = end
	if m.bench && id < benchDenseLimit {
		denseEnd := int(min(end, benchDenseLimit))
		if denseEnd > len(m.allocEnds) {
			grow := max(denseEnd, max(4096, len(m.allocEnds)*2))
			nextEnds := make([]node.UnitID, min(grow, benchDenseLimit))
			copy(nextEnds, m.allocEnds)
			m.allocEnds = nextEnds
		}
		for u := int(id); u < denseEnd; u++ {
			m.allocEnds[u] = end
		}
		for u := node.UnitID(denseEnd); u < end; u++ {
			m.allocEnd[u] = end
		}
	} else {
		for i := 0; i < n; i++ {
			m.allocEnd[id+node.UnitID(i)] = end
		}
	}
	off := int(id-c.first) * memUnitSize
	buf := c.buf[off : off+n*memUnitSize]
	if !m.bench {
		for i := range buf {
			buf[i] = 0xAA // recycled-buffer poison: initializers must overwrite
		}
	}
	return id, buf
}

// AllocExtent's unit arithmetic is a DELIBERATE independent
// derivation — do not "tidy" it to call node.ExtentRunUnits: the
// exact attribution oracle (TestUnitAttributionExact) compares the
// tree's counted units against this frontier, and folding both onto
// one shared formula would make a mutation of that formula
// self-consistent and invisible.
func (m *memPager) AllocExtent(contentLen uint64) (node.UnitID, []byte, []byte) {
	if !m.bench {
		m.takenUnits += node.ExtentRunUnits(contentLen)
	}
	pages := 1 + int((contentLen+memUnitSize-1)/memUnitSize)
	id, buf := m.AllocRun(pages)
	m.setFrameLen(id, 1)
	if m.bench && pages > 1 && id+1 < benchDenseLimit {
		end := id + node.UnitID(pages)
		denseEnd := min(end, benchDenseLimit)
		m.setFrameLen(denseEnd-1, memFrameExempt)
		for u := int(id + 1); u < int(denseEnd-1); u++ {
			m.frameLens[u] = memFrameExempt
		}
		for u := denseEnd; u < end; u++ {
			m.exempt[u] = struct{}{}
		}
	} else {
		for i := 1; i < pages; i++ {
			m.exempt[id+node.UnitID(i)] = struct{}{}
		}
	}
	if !m.bench && m.onAllocExtent != nil {
		m.onAllocExtent()
	}
	return id, buf[:memUnitSize], buf[memUnitSize:]
}

func (m *memPager) Retire(ids ...node.UnitID) {
	if m.bench {
		m.retiredList = append(m.retiredList, ids...)
		return
	}
	for _, id := range ids {
		m.retired[id]++
		if m.reuseRPL || m.saveDepth > 0 {
			m.retireEvents = append(m.retireEvents, id)
		}
	}
}

func (m *memPager) RetireRun(first node.UnitID, n int) {
	if m.bench {
		for i := 0; i < n; i++ {
			m.retiredList = append(m.retiredList, first+node.UnitID(i))
		}
		return
	}
	for i := 0; i < n; i++ {
		u := first + node.UnitID(i)
		m.retired[u]++
		if m.reuseRPL || m.saveDepth > 0 {
			m.retireEvents = append(m.retireEvents, u)
		}
	}
}

// commitAll simulates a commit boundary: everything allocated becomes
// committed state, so the next transaction shadows instead of mutating.
func (m *memPager) commitAll() {
	m.committed = m.next
	m.savedFrontier = m.next
	m.saveDepth = 0
	if !m.bench {
		if len(m.reusedEpoch) > 0 {
			clear(m.reusedEpoch)
		}
		m.reusedUndos = m.reusedUndos[:0]
		if m.reuseRPL {
			for u, c := range m.retired {
				if c > 1 {
					panic(fmt.Sprintf("memPager.commitAll: unit %d retired %d times in batch", u, c))
				}
			}
			m.freeQueue = append(m.freeQueue, m.retireEvents...)
			if len(m.retired) > 0 {
				clear(m.retired)
			}
		}
		m.retireEvents = m.retireEvents[:0]
	}
}

type layoutCase struct {
	name   string
	leaf   Leaf
	branch Branch
}

func layoutCases() []layoutCase {
	return []layoutCase{
		{"ivl-plain", node.LeafInterleaved{}, node.BranchPlain{}},
		{"seg-segb", node.LeafSegregated{}, node.BranchSegregated{}},
		{"ivl-segb", node.LeafInterleaved{}, node.BranchSegregated{}},
		{"seg-plain", node.LeafSegregated{}, node.BranchPlain{}},
	}
}

// walk traverses the whole tree in order, materializing full keys and
// values (extent tails included), and hands owned copies to sink. It is
// the structural oracle: order, completeness, and reachability in one.
func walk(t *testing.T, tr *Tree, sink func(k, v []byte)) {
	t.Helper()
	if tr.root == 0 {
		return
	}
	var rec func(id node.UnitID, depth int)
	rec = func(id node.UnitID, depth int) {
		if depth > maxDepth {
			t.Fatalf("walk exceeded depth %d", maxDepth)
		}
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			t.Fatalf("walk: unreadable page %d", id)
		}
		switch node.TypeOf(b) {
		case tr.leaf.Type():
			var kb []byte
			type ent struct{ k, v []byte }
			var ents []ent
			decodeAll(tr.leaf, &tr.cfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
				full := bytes.Clone(k)
				if ke != nil {
					tail, err := tr.keyTail(*ke)
					if err != nil {
						t.Fatalf("walk: key tail: %v", err)
					}
					full = append(full, tail...)
				}
				val := bytes.Clone(v)
				if ve != nil {
					ext, err := tr.extent(ve.Page, ve.Len)
					if err != nil {
						t.Fatalf("walk: value extent: %v", err)
					}
					val = bytes.Clone(ext)
				}
				ents = append(ents, ent{full, val})
			})
			for _, e := range ents {
				sink(e.k, e.v)
			}
		case tr.branch.Type():
			rec(tr.branch.Ptr0(&tr.cfg, b), depth+1)
			var kb []byte
			var kids []node.UnitID
			decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) {
				kids = append(kids, s.Ptr)
			})
			for _, kid := range kids {
				rec(kid, depth+1)
			}
		default:
			t.Fatalf("walk: page %d foreign type %#x", id, node.TypeOf(b))
		}
	}
	rec(tr.root, 0)
}

// checkAgainst walks the tree and requires exactly the oracle's
// contents in ascending key order, then point-checks every key through
// Get plus a batch of absent probes.
func checkAgainst(t *testing.T, tr *Tree, oracle map[string]string, rng *rand.Rand) {
	t.Helper()
	assertUniformDepth(t, tr)
	var prev []byte
	got := 0
	walk(t, tr, func(k, v []byte) {
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("walk order violation: %q then %q", prev, k)
		}
		prev = bytes.Clone(k)
		want, ok := oracle[string(k)]
		if !ok {
			t.Fatalf("walk surfaced unknown key %q", k)
		}
		if string(v) != want {
			t.Fatalf("key %q: value %q, oracle %q", k, v, want)
		}
		got++
	})
	if got != len(oracle) {
		t.Fatalf("walk surfaced %d entries, oracle holds %d", got, len(oracle))
	}
	for k, want := range oracle {
		v, ok, err := tr.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !ok || string(v) != want {
			t.Fatalf("Get(%q) = %q,%v want %q", k, v, ok, want)
		}
	}
	for i := 0; i < 32; i++ {
		probe := []byte(fmt.Sprintf("absent-%d-%d", rng.Int64(), i))
		if _, ok, err := tr.Get(probe); err != nil || ok {
			t.Fatalf("absent probe %q: ok=%v err=%v", probe, ok, err)
		}
	}
}

// opShape generates one workload's keys and values.
type opShape struct {
	name string
	cfg  func() node.Config
	key  func(rng *rand.Rand, i int) []byte
	val  func(rng *rand.Rand, i int) []byte
	// ops overrides the oracle's per-batch operation count (0 = the
	// default); shapes whose structural pressure needs volume set it.
	ops int
}

func shapes() []opShape {
	base := func() node.Config {
		return node.Config{PageSize: 4096, GroupTarget: 16}
	}
	small := func() node.Config {
		return node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
	}
	heavy := opShape{
		// Keys heavy enough that branch pages hold a handful of
		// separators: the oracle's churn then drives branch splits and
		// their promotions through every batch — with the drain audit
		// owning allocation conservation across them.
		name: "heavykeys",
		cfg:  base,
		key: func(rng *rand.Rand, i int) []byte {
			return []byte(fmt.Sprintf("%s%04d%s/%08d", strings.Repeat("m", 200), rng.IntN(50), strings.Repeat("x", 300), rng.IntN(30000)))
		},
		val: func(rng *rand.Rand, i int) []byte { return []byte("v") },
	}
	heavyOvf := opShape{
		// Overflow keys (past the shape's inline threshold) with fat
		// values: branch pages hold overflow separators and split under
		// the oracle's churn — the promotion path that must carry each
		// separator's extent reference exactly once.
		name: "heavyovf",
		cfg:  small,
		key: func(rng *rand.Rand, i int) []byte {
			return []byte(fmt.Sprintf("%s/%06d", strings.Repeat("o", 100), rng.IntN(30000)))
		},
		val: func(rng *rand.Rand, i int) []byte { return bytes.Repeat([]byte{byte(i)}, 400) },
		// Overflow separators are resident-capped (compact), so a
		// branch split needs ~50 leaves: volume the default ops never
		// reach.
		ops: 900,
	}
	return []opShape{
		heavy,
		heavyOvf,
		{
			name: "random",
			cfg:  base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("%016x", rng.Uint64()))
			},
			val: func(rng *rand.Rand, i int) []byte {
				b := make([]byte, rng.IntN(60))
				for j := range b {
					b[j] = byte(rng.Uint32())
				}
				return b
			},
		},
		{
			name: "dnsish",
			cfg:  base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("zone%02d.example.com/host-%05d/A", rng.IntN(8), rng.IntN(4000)))
			},
			val: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("rdata-%d", rng.Uint32()))
			},
		},
		{
			name: "ascending",
			cfg:  base,
			key: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("chg/%012d", i))
			},
			val: func(rng *rand.Rand, i int) []byte {
				return []byte(fmt.Sprintf("payload-%d", i))
			},
		},
		{
			name: "overflow", // keys and values beyond the inline threshold
			cfg:  small,
			key: func(rng *rand.Rand, i int) []byte {
				k := bytes.Repeat([]byte{'k'}, 64+rng.IntN(200))
				return append(k, []byte(fmt.Sprintf("/%08d", rng.IntN(3000)))...)
			},
			val: func(rng *rand.Rand, i int) []byte {
				n := rng.IntN(3 * 4096)
				b := make([]byte, n)
				for j := range b {
					b[j] = byte(j)
				}
				return b
			},
		},
	}
}

// TestTreeOracle runs randomized put/delete workloads against a map
// oracle across layout combinations, workload shapes, and commit
// boundaries, checking structure and contents after every batch.
func TestTreeOracle(t *testing.T) {
	for _, lc := range layoutCases() {
		for _, sh := range shapes() {
			t.Run(lc.name+"/"+sh.name, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(0xB0BA, uint64(len(lc.name)+len(sh.name))))
				cfg := sh.cfg()
				m := newMemPager()
				oracle := map[string]string{}
				root := node.UnitID(0)
				seq := 0
				for batch := 0; batch < 6; batch++ {
					tr := NewWriter(cfg, lc.leaf, lc.branch, root, m, nil)
					ops := 300
					if sh.ops > 0 {
						ops = sh.ops
					}
					for i := 0; i < ops; i++ {
						seq++
						if rng.IntN(100) < 25 && len(oracle) > 0 {
							// delete a known key (sampled via map iteration)
							for k := range oracle {
								ok, err := tr.Delete([]byte(k))
								if err != nil {
									t.Fatalf("Delete(%q): %v", k, err)
								}
								if !ok {
									t.Fatalf("Delete(%q): reported absent", k)
								}
								delete(oracle, k)
								break
							}
							continue
						}
						k, v := sh.key(rng, seq), sh.val(rng, seq)
						if err := tr.Put(k, v); err != nil {
							t.Fatalf("Put(%q): %v", k, err)
						}
						oracle[string(k)] = string(v)
					}
					checkAgainst(t, tr, oracle, rng)
					root = tr.Root()
					m.commitAll()
				}

				// Drain: delete everything, then audit page conservation.
				tr := NewWriter(cfg, lc.leaf, lc.branch, root, m, nil)
				for k := range oracle {
					ok, err := tr.Delete([]byte(k))
					if err != nil || !ok {
						t.Fatalf("drain Delete(%q): ok=%v err=%v", k, ok, err)
					}
					delete(oracle, k)
				}
				if tr.Root() != 0 {
					t.Fatalf("drained tree root %d, want 0", tr.Root())
				}
				checkAgainst(t, tr, oracle, rng)
				// Page conservation: with the tree fully drained, every
				// page ever allocated was retired exactly once — a page
				// neither reachable nor retired is a leak, twice-retired
				// is a double free.
				for id := node.UnitID(1); id < m.next; id++ {
					if n := m.retired[id]; n != 1 {
						t.Errorf("page %d retired %d times, want exactly 1", id, n)
					}
				}
				if t.Failed() {
					t.FailNow()
				}
			})
		}
	}
}

// TestAscendingDensity pins the right-edge split policy: ascending
// inserts must leave leaves near-full instead of stranding half-full
// pages behind balanced splits.
func TestAscendingDensity(t *testing.T) {
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			m := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, m, nil)
			const n = 20000
			for i := 0; i < n; i++ {
				k := []byte(fmt.Sprintf("chg/%012d", i))
				if err := tr.Put(k, []byte("0123456789abcdef")); err != nil {
					t.Fatal(err)
				}
			}
			leaves, entries := 0, 0
			var rec func(id node.UnitID)
			rec = func(id node.UnitID) {
				b := tr.r.Run(id, tr.runUnits)
				if node.TypeOf(b) == tr.leaf.Type() {
					leaves++
					entries += node.Count(b)
					return
				}
				rec(tr.branch.Ptr0(&tr.cfg, b))
				var kb []byte
				var kids []node.UnitID
				decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) { kids = append(kids, s.Ptr) })
				for _, kid := range kids {
					rec(kid)
				}
			}
			rec(tr.Root())
			if entries != n {
				t.Fatalf("tree holds %d entries, want %d", entries, n)
			}
			// The right-edge policy leaves every settled leaf full:
			// ~149-160 entries/leaf at this geometry, against ~80 for
			// balanced splits. The floor sits just under the measured
			// full fill so ANY dilution — a lost right-edge bias, a
			// split where a rebuild would absorb — fails, not only a
			// collapse to balanced.
			perLeaf := float64(entries) / float64(leaves)
			if perLeaf < 140 {
				t.Fatalf("ascending fill %.1f entries/leaf — right-edge split policy diluted", perLeaf)
			}
		})
	}
}

func testRNG() *rand.Rand { return rand.New(rand.NewPCG(7, 11)) }

func (m *memPager) RunVerified(head node.UnitID) bool { return m.runOK[head] }
func (m *memPager) MarkRunVerified(head node.UnitID)  { m.runOK[head] = true }

// TestBranchSplitPromotesFullOverflowKey pins the branch split's
// promoted separator carrying its full key when it is an overflow
// separator: a decoded overflow separator holds only its resident
// prefix, and promoting that prefix as if it were the whole key
// misplaces it in the parent (every stored overflow separator compares
// above a T-byte probe), misrouting the keys behind it — the tree
// then holds duplicates and walks out of order. Reproduces at depth 3
// on the overflow shape, which the randomized oracle's smaller
// workloads never reach.
func TestBranchSplitPromotesFullOverflowKey(t *testing.T) {
	sh := shapes()[3]
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(6000, 7))
			cfg := sh.cfg()
			mp := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			// The plain branch reaches a third level near 4000 keys;
			// the segregated branch's shared prefix packs the same
			// separators far denser and needs the larger workload.
			n := 4000
			if lc.branch.Type() != (node.BranchPlain{}).Type() {
				n = 20000
			}
			oracle := map[string]string{}
			for i := 0; i < n; i++ {
				k, v := sh.key(rng, i), sh.val(rng, i)
				oracle[string(k)] = string(v)
				if err := tr.Put(k, v); err != nil {
					t.Fatal(err)
				}
			}
			checkAgainst(t, tr, oracle, rng)
		})
	}
}

// assertUniformDepth requires every leaf at the same depth — the B+tree
// shape invariant every build path (puts, splits, removals, bulk load)
// must preserve.
func assertUniformDepth(t *testing.T, tr *Tree) {
	t.Helper()
	if tr.root == 0 {
		return
	}
	depth := -1
	var rec func(id node.UnitID, d int)
	rec = func(id node.UnitID, d int) {
		b := tr.r.Run(id, tr.runUnits)
		if b == nil {
			t.Fatalf("depth walk: unreadable page %d", id)
		}
		if node.TypeOf(b) == tr.leaf.Type() {
			if depth == -1 {
				depth = d
			} else if depth != d {
				t.Fatalf("leaf %d at depth %d, another at %d: tree not uniform", id, d, depth)
			}
			return
		}
		var kb []byte
		kids := []node.UnitID{tr.branch.Ptr0(&tr.cfg, b)}
		decodeSeps(tr.branch, &tr.cfg, b, &kb, func(s node.Sep) { kids = append(kids, s.Ptr) })
		for _, k := range kids {
			rec(k, d+1)
		}
	}
	rec(tr.root, 0)
}

// TestLeafSplitOverflowPrefixTie pins the leaf split's separator when
// the incoming overflow entry (full-form key) sits directly left of
// the pivot and is a byte-prefix of its right neighbour: materialize
// must recognise the full form by KeyExt.Len instead of appending the
// extent tail a second time — which yields a separator above the right
// key ("split boundary keys out of order", poisoning the tree) or a
// silently misrouting one. Sweeps leaf fills so the pivot lands on the
// tie for every layout.
func TestLeafSplitOverflowPrefixTie(t *testing.T) {
	R := strings.Repeat("R", 64)
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			hit := 0
			for fill := 1; fill < 60; fill++ {
				cfg := node.Config{PageSize: 4096, GroupTarget: 16, InlineT: 64}
				mp := newMemPager()
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
				oracle := map[string]string{}
				put := func(k string) {
					if err := tr.Put([]byte(k), []byte("v")); err != nil {
						t.Fatalf("fill %d: put %q: %v", fill, k[64:], err)
					}
					oracle[k] = "v"
				}
				for i := 0; i < fill; i++ {
					put(fmt.Sprintf("%s0%03d", R, i))
				}
				put(R + "ab")
				for i := 0; i < 60-fill; i++ {
					put(fmt.Sprintf("%s b%03d", R, i))
				}
				// The incoming key is a strict prefix of R+"ab"... no:
				// R+"a" is a prefix of R+"ab"; on the split it must
				// separate cleanly.
				put(R + "a")
				if mp.next > 3 {
					hit++
				}
				checkAgainst(t, tr, oracle, rand.New(rand.NewPCG(uint64(fill), 1)))
			}
			if hit == 0 {
				t.Fatal("no fill produced a split; the sweep is vacuous")
			}
		})
	}
}

// TestAppendCacheVoidedByRightmostSplit pins the rightmost write cache
// against a split of its leaf by a non-append put: the cache proves
// "this leaf is rightmost and wcLastKey is its maximum" only until the
// leaf changes underneath it; a split moves the maximum to a new
// sibling while the parent routes keys above the pivot there, so an
// append through the stale cache lands in the wrong leaf — present in
// the walk out of order, missed by Get. Values are large so leaves hold
// a handful of entries and the sweep over m hits the split.
func TestAppendCacheVoidedByRightmostSplit(t *testing.T) {
	val := bytes.Repeat([]byte{'v'}, 900)
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			splits := 0
			for m := 2; m < 40; m++ {
				// A declared suffix rides along: every arm of the cache
				// (kept, re-armed, voided) must leave interior suffix
				// bounds covering — an under-covered branch is a false
				// skip for changed-since consumers.
				cfg := node.Config{PageSize: 4096, GroupTarget: 16, SuffixWidth: 8}
				mp := newMemPager()
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
				oracle := map[string]string{}
				put := func(k string) {
					if err := tr.Put([]byte(k), val); err != nil {
						t.Fatalf("m=%d put %q: %v", m, k, err)
					}
					oracle[k] = string(val)
				}
				for i := 0; i <= m; i++ {
					put(fmt.Sprintf("%016d", i)) // appends: the cache arms
				}
				before := mp.next
				put(fmt.Sprintf("%016dx", m-1)) // into the rightmost leaf, not an append
				if mp.next > before+1 {
					splits++
				}
				put(fmt.Sprintf("%016d", m+1)) // an append: must not use a voided cache
				checkBounds(t, tr, 8)
				checkAgainst(t, tr, oracle, rand.New(rand.NewPCG(uint64(m), 3)))
			}
			if splits == 0 {
				t.Fatal("no m split the rightmost leaf; the sweep is vacuous")
			}
		})
	}
}

// TestLeafSplitDenserThanRebuild pins the split pivot search against a
// page denser than the configured group cadence rebuilds: in-place
// inserts grow groups up to the cap without new restarts, and with long
// shared-prefix keys (each restart repeats ~700 bytes) a page can hold
// a set no target-cadence split can halve — the search must escalate
// the group target instead of failing an in-spec put.
func TestLeafSplitDenserThanRebuild(t *testing.T) {
	// Three key shapes: uniform prefixes of 700 and 1900 bytes hit the
	// density gap on interleaved leaves (and segregated leaves under p=0
	// bucketed keys where distinct leading prefixes keep page-wide
	// SharedPrefix at 0 while entries within each bucket share a 700-byte
	// body).
	escalated := map[string]bool{}
	workloads := []struct {
		name        string
		n           int
		groupTarget int
		key         func(j int) string
		val         []byte
	}{
		{"p700", 3000, 16, func(j int) string { return strings.Repeat("k", 700) + fmt.Sprintf("/%08d", j) }, []byte("v")},
		{"p1900", 800, 16, func(j int) string { return strings.Repeat("k", 1900) + fmt.Sprintf("/%08d", j) }, []byte("v")},
	}
	for _, wl := range workloads {
		for _, lc := range layoutCases() {
			t.Run(fmt.Sprintf("%s/%s", lc.name, wl.name), func(t *testing.T) {
				cfg := node.Config{PageSize: 4096, GroupTarget: wl.groupTarget}
				mp := newMemPager()
				tr := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
				rng := rand.New(rand.NewPCG(1, 1))
				oracle := map[string]string{}
				for _, j := range rng.Perm(wl.n) {
					k := wl.key(j)
					if err := tr.Put([]byte(k), wl.val); err != nil {
						t.Fatalf("put %d: %v", j, err)
					}
					oracle[k] = string(wl.val)
				}
				escalated[lc.name] = escalated[lc.name] || tr.splitEscalations > 0
				checkAgainst(t, tr, oracle, rng)
			})
		}
	}
	// Multi-bucket p=0 dense-group shape: three leading discriminators (A/B/C)
	// sharing a 1000B body grow one 16-entry group at GroupTarget=4; on the
	// 17th insert, every split point leaves at least one half with p=0 and >= 3
	// restarts that overflow 4 KiB at GroupTarget=4, forcing splitLeaf to
	// escalate GroupTarget even on LeafSegregated with SharedPrefix.
	for _, lc := range layoutCases() {
		t.Run(lc.name+"/dense-bucket", func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 4}
			mp := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			body := strings.Repeat("k", 1000)
			val := bytes.Repeat([]byte("v"), 45)
			oracle := map[string]string{}
			put := func(k string) {
				if err := tr.Put([]byte(k), val); err != nil {
					t.Fatalf("put %q: %v", k, err)
				}
				oracle[k] = string(val)
			}
			// Seed A0, B0, C0 into group 0 (cnt=3 < GroupTarget=4), then grow
			// group 0 to groupCap=16 before triggering split on the 17th entry.
			put("A/" + body + "/00")
			put("B/" + body + "/00")
			put("C/" + body + "/00")
			for i := 1; i <= 6; i++ {
				put(fmt.Sprintf("A/%s/%02d", body, i))
				put(fmt.Sprintf("C/%s/%02d", body, i))
			}
			put("B/" + body + "/01")
			put("B/" + body + "/02")
			escalated[lc.name] = escalated[lc.name] || tr.splitEscalations > 0
			checkAgainst(t, tr, oracle, rand.New(rand.NewPCG(1, 2)))
		})
	}
	for _, lc := range layoutCases() {
		if !escalated[lc.name] {
			t.Fatalf("%s: no workload escalated its split cadence; the sweep is vacuous for that layout", lc.name)
		}
	}
}

// TestBranchSplitFullFormMedian pins the branch split whose median is
// the merge's INCOMING separator — already full-form — where decoded
// medians are resident-form: the promotion must not append the extent
// tail a second time, which manufactures a separator above every real
// key and misroutes whole subtrees. The fixture is a minimized put
// order over overflow keys (shared 2003-byte resident prefix) whose
// last put splits two branches, the second promoting the first's
// freshly inserted full-form separator as its median.
func TestBranchSplitFullFormMedian(t *testing.T) {
	pad := func(i int) int { return 2100 + (i*131)%256 }
	key := func(i int) string {
		return strings.Repeat("H", pad(i)) + fmt.Sprintf("/%08d", i)
	}
	for _, lc := range layoutCases() {
		t.Run(lc.name, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16}
			mp := newMemPager()
			tr := NewWriter(cfg, lc.leaf, lc.branch, 0, mp, nil)
			oracle := map[string]string{}
			order := []int{163, 249, 152, 189, 251, 172, 171, 134, 218, 5, 3}
			if lc.leaf.Type() == node.PageLeafSegregated {
				// LeafSegregated's SharedPrefix compresses the shared overflow
				// prefix once per leaf, packing ~60 overflow keys per leaf; use
				// enough shuffled keys to reach depth >= 4 under BranchPlain.
				order = rand.New(rand.NewPCG(42, 7)).Perm(400)
			}
			for _, i := range order {
				k := key(i)
				if err := tr.Put([]byte(k), []byte("v")); err != nil {
					t.Fatal(err)
				}
				oracle[k] = "v"
			}
			// Vacuity witness: under the plain branch (no prefix
			// compression) the fixture's puts must split branches or
			// the median path never ran. The segregated branch
			// compresses the shared prefix away and stays shallow here;
			// its median coverage rides the churn oracle's overflow
			// shape.
			if d := treeDepth(t, tr); d < 4 && lc.branch.Type() == (node.BranchPlain{}).Type() {
				t.Fatalf("fixture built depth %d; the branch-split median path was not reached", d)
			}
			checkAgainst(t, tr, oracle, rand.New(rand.NewPCG(11, 1)))
		})
	}
}

func TestBenchMemPagerStraddlingDenseLimitAndRestore(t *testing.T) {
	m := newBenchMemPager()
	// Advance frontier right below benchDenseLimit without allocating 4 GiB of RAM.
	m.chunks = append(m.chunks, memChunk{
		first: benchDenseLimit - 16,
		buf:   make([]byte, 64*memUnitSize),
	})
	m.next = benchDenseLimit - 8
	m.committed = m.next
	cp := m.save()

	// Pass 1: small 4-unit run entirely inside dense range [benchDenseLimit-8, benchDenseLimit-4).
	id1, _ := m.AllocRun(4)
	if m.Run(id1, 4) == nil || m.Run(id1, 5) != nil {
		t.Fatal("pass 1 dense run-end bound wrong")
	}

	// Rewind and verify stale allocEnds entry is cleared.
	m.restore(cp)
	if end, ok := m.allocEndOf(id1); ok || end != 0 {
		t.Fatalf("restore left stale allocEnds[%d] = %d", id1, end)
	}

	// Pass 2: 16-unit run straddling benchDenseLimit [benchDenseLimit-8, benchDenseLimit+8).
	id2, _ := m.AllocRun(16)
	if id2 != id1 {
		t.Fatalf("id2=%d, want %d", id2, id1)
	}
	if m.Run(id2, 16) == nil || m.Run(id2, 17) != nil {
		t.Fatal("straddling run full-length or crossing bound wrong")
	}
	if m.Run(benchDenseLimit, 8) == nil || m.Run(benchDenseLimit, 9) != nil {
		t.Fatal("above-limit half of straddling run bound wrong")
	}

	// Rewind straddling run and verify both dense and map halves are clean.
	m.restore(cp)
	if _, ok := m.allocEndOf(id2); ok {
		t.Fatal("restore left dense half of straddling run")
	}
	if _, ok := m.allocEndOf(benchDenseLimit); ok {
		t.Fatal("restore left map half of straddling run")
	}

	// Pass 3: AllocExtent(0) (1-page head only, 0 followers) in bench mode must
	// preserve head frameLen == 1 without marking the head unit exempt, and
	// a multi-page AllocExtent straddling benchDenseLimit must mark dense and
	// map follower units exempt and restore both cleanly.
	ext0, _, body0 := m.AllocExtent(0)
	if len(body0) != 0 || m.isExempt(ext0) || !m.Readable(ext0, 1) {
		t.Fatalf("AllocExtent(0) corrupted head %d: exempt=%v readable=%v", ext0, m.isExempt(ext0), m.Readable(ext0, 1))
	}
	if _, err := m.Frame(ext0, 1); err != nil {
		t.Fatalf("AllocExtent(0) head Frame(%d, 1) failed: %v", ext0, err)
	}
	m.restore(cp)
	if m.isExempt(ext0) {
		t.Fatalf("restore left exempt flag on %d", ext0)
	}

	// Straddling AllocExtent: head at benchDenseLimit-8, 12 followers spanning [benchDenseLimit-7 .. benchDenseLimit+4].
	extS, _, _ := m.AllocExtent(12 * memUnitSize)
	if extS != benchDenseLimit-8 {
		t.Fatalf("extS=%d, want %d", extS, benchDenseLimit-8)
	}
	if !m.Readable(extS, 1) || !m.Readable(extS, 13) {
		t.Fatalf("straddling extent head/run not readable")
	}
	for _, fUnit := range []node.UnitID{extS + 1, benchDenseLimit - 1, benchDenseLimit, extS + 12} {
		if !m.isExempt(fUnit) || m.Readable(fUnit, 1) || m.Run(fUnit, 1) != nil {
			t.Fatalf("follower unit %d not enforced exempt in straddling bench AllocExtent", fUnit)
		}
	}
	if !m.exemptOverlaps(benchDenseLimit-2, 4) || !m.exemptOverlaps(benchDenseLimit+1, 2) {
		t.Fatal("exemptOverlaps missed straddling dense/map followers")
	}
	m.restore(cp)
	for _, fUnit := range []node.UnitID{extS + 1, benchDenseLimit - 1, benchDenseLimit, extS + 12} {
		if m.isExempt(fUnit) {
			t.Fatalf("restore left exempt follower %d", fUnit)
		}
	}

	// Synthetic high-frontier leaps (1<<51 above last.first and above 1<<63)
	// must open fresh chunks and restore cleanly without int overflow.
	for _, frontier := range []node.UnitID{
		m.chunks[len(m.chunks)-1].first + (1 << 51),
		(node.UnitID(1) << 63) + 100,
	} {
		m.next = frontier
		m.committed = frontier
		hiCP := m.save()
		hiID, hiBuf := m.AllocRun(4)
		if hiID != frontier || len(hiBuf) != 4*memUnitSize {
			t.Fatalf("high-frontier AllocRun at %#x returned id=%#x len=%d", frontier, hiID, len(hiBuf))
		}
		if m.Run(hiID, 4) == nil || m.Run(hiID, 5) != nil {
			t.Fatalf("high-frontier Run bound wrong at %#x", frontier)
		}
		m.restore(hiCP)
		if _, ok := m.allocEndOf(hiID); ok {
			t.Fatalf("restore left high-frontier allocEnd at %#x", hiID)
		}
	}
}
