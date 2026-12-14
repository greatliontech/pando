package pager

import (
	"sync"
	"sync/atomic"

	"github.com/greatliontech/pando/internal/node"
)

const (
	verifiedChunkWords = 1024 // 8 KiB per chunk (65,536 units = 256 MiB of store)
	verifiedChunkShift = 16
	verifiedChunkMask  = (1 << verifiedChunkShift) - 1
)

type verifiedChunk [verifiedChunkWords]atomic.Uint64

// verifiedSet tracks which committed page versions have had their
// digest verified this open — the once-per-(page, committed version)
// cadence: committed pages are immutable until reclaimed, so one
// verification per version is the whole bitrot defense, and
// reallocation clears the page's bit. Fixed-size verifiedChunk blocks
// are never copied or relocated across growth (grow copies chunk
// pointers only), so has, set (on pre-sized/allocated chunks), and
// clear are all lock-free atomic operations and a clear can never be
// lost to a concurrent growth.
type verifiedSet struct {
	mu     sync.Mutex // guards outer chunks slice growth and clearAll
	chunks atomic.Pointer[[]*verifiedChunk]
}

func verifiedChunksFor(units node.UnitID) int {
	if units == 0 {
		return 0
	}
	return int((uint64(units)-1)>>verifiedChunkShift) + 1
}

func (s *verifiedSet) presize(units node.UnitID) {
	need := verifiedChunksFor(units)
	if need == 0 {
		return
	}
	cs := s.chunks.Load()
	if cs != nil && len(*cs) >= need {
		return
	}
	s.grow(need)
}

func (s *verifiedSet) has(id node.UnitID) bool {
	cs := s.chunks.Load()
	c := uint64(id) >> verifiedChunkShift
	if cs == nil || c >= uint64(len(*cs)) {
		return false
	}
	w := (uint64(id) & verifiedChunkMask) >> 6
	return (*cs)[c][w].Load()&(uint64(1)<<(id&63)) != 0
}

func (s *verifiedSet) set(id node.UnitID) {
	c := int(uint64(id) >> verifiedChunkShift)
	w := (uint64(id) & verifiedChunkMask) >> 6
	mask := uint64(1) << (id & 63)
	for {
		cs := s.chunks.Load()
		if cs != nil && c < len(*cs) {
			(*cs)[c][w].Or(mask)
			return
		}
		s.grow(c + 1)
	}
}

func (s *verifiedSet) clear(id node.UnitID) {
	cs := s.chunks.Load()
	c := uint64(id) >> verifiedChunkShift
	if cs == nil || c >= uint64(len(*cs)) {
		return
	}
	w := (uint64(id) & verifiedChunkMask) >> 6
	(*cs)[c][w].And(^(uint64(1) << (id & 63)))
}

func (s *verifiedSet) clearRange(first node.UnitID, n int) {
	if n <= 0 {
		return
	}
	if n == 1 {
		s.clear(first)
		return
	}
	cs := s.chunks.Load()
	if cs == nil {
		return
	}
	chunks := *cs
	cFirst := uint64(first) >> verifiedChunkShift
	if cFirst >= uint64(len(chunks)) {
		return
	}
	_, last := clampUnitSpan(first, n)
	lastChunk := uint64(last) >> verifiedChunkShift
	cLast := min(lastChunk, uint64(len(chunks)-1))
	for c := cFirst; c <= cLast; c++ {
		lo := 0
		if c == cFirst {
			lo = int(uint64(first) & verifiedChunkMask)
		}
		hi := verifiedChunkMask
		if c == lastChunk {
			hi = int(uint64(last) & verifiedChunkMask)
		}
		ch := chunks[c]
		w0, w1 := lo>>6, hi>>6
		loMask := ^uint64(0) << (lo & 63)
		hiMask := ^uint64(0) >> (63 - (hi & 63))
		if w0 == w1 {
			ch[w0].And(^(loMask & hiMask))
		} else {
			ch[w0].And(^loMask)
			for w := w0 + 1; w < w1; w++ {
				ch[w].Store(0)
			}
			ch[w1].And(^hiMask)
		}
	}
}

func (s *verifiedSet) clearAll() {
	if s.chunks.Load() == nil {
		return
	}
	s.mu.Lock()
	s.chunks.Store(nil)
	s.mu.Unlock()
}

// frameVerified indexes committed frame digest verification by both
// starting unit ID and frame width class (1, 2, 4, 8, or 16 units), so a
// frame verified at one geometry never satisfies a read at another
// geometry or over an adjacent digest-exempt overflow follower.
type frameVerified [slabClasses]verifiedSet

func (fv *frameVerified) presize(units node.UnitID) {
	fv[0].presize(units)
}

func (fv *frameVerified) reset() {
	for cls := range fv {
		fv[cls].clearAll()
	}
}

func (fv *frameVerified) has(first node.UnitID, n int) bool {
	if n == 1 {
		return fv[0].has(first)
	}
	cls := slabClass(n)
	return cls >= 0 && fv[cls].has(first)
}

func (fv *frameVerified) set(first node.UnitID, n int) {
	if n == 1 {
		fv[0].set(first)
		return
	}
	if cls := slabClass(n); cls >= 0 {
		fv[cls].set(first)
	}
}

func (fv *frameVerified) clearRange(first node.UnitID, n int) {
	if n <= 0 {
		return
	}
	fv[0].clearRange(first, n)
	for cls := 1; cls < slabClasses; cls++ {
		if fv[cls].chunks.Load() == nil {
			continue
		}
		back := min(first, node.UnitID((1<<cls)-1))
		lo := first - back
		span := n + int(back)
		if span < n {
			fv[cls].clearRange(lo, int(back))
			fv[cls].clearRange(first, n)
		} else {
			fv[cls].clearRange(lo, span)
		}
	}
}

func (fv *frameVerified) clearUnit(pid node.UnitID) {
	fv.clearRange(pid, 1)
}

// extentVerified tracks committed unencrypted overflow-extent run digest
// verification by head unit ID while remembering multi-unit extent spans so
// reallocating any follower unit clears its head's verified bit. Hot-path
// lookups read only the lock-free verifiedSet bitmap.
type extentVerified struct {
	bits   verifiedSet
	hasAny atomic.Bool
	mu     sync.Mutex
	spans  map[node.UnitID]int // head -> totalUnits for totalUnits >= 2
	large  map[node.UnitID]int // head -> totalUnits for totalUnits > 16
}

func (ev *extentVerified) presize(units node.UnitID) {
	ev.bits.presize(units)
}

func (ev *extentVerified) has(head node.UnitID) bool {
	return ev.bits.has(head)
}

func (ev *extentVerified) set(head node.UnitID, totalUnits int) {
	if totalUnits <= 0 {
		return
	}
	ev.mu.Lock()
	if totalUnits >= 2 {
		if ev.spans == nil {
			ev.spans = make(map[node.UnitID]int)
		}
		ev.spans[head] = totalUnits
		if totalUnits > 16 {
			if ev.large == nil {
				ev.large = make(map[node.UnitID]int)
			}
			ev.large[head] = totalUnits
		} else {
			delete(ev.large, head)
		}
	} else {
		delete(ev.spans, head)
		delete(ev.large, head)
	}
	ev.bits.set(head)
	ev.hasAny.Store(true)
	ev.mu.Unlock()
}

func (ev *extentVerified) clearRangeLocked(first node.UnitID, n int) {
	if n <= 0 {
		return
	}
	ev.bits.clearRange(first, n)
	if len(ev.spans) == 0 {
		return
	}
	_, last := clampUnitSpan(first, n)
	loProbe := first - min(first, node.UnitID(15))
	if uint64(last-loProbe) < uint64(len(ev.spans)) {
		for h := loProbe; ; h++ {
			if u, ok := ev.spans[h]; ok {
				if _, hEnd := clampUnitSpan(h, u); hEnd >= first {
					delete(ev.spans, h)
					delete(ev.large, h)
					ev.bits.clear(h)
				}
			}
			if h == last {
				break
			}
		}
		for h, u := range ev.large {
			if h < loProbe {
				if _, hEnd := clampUnitSpan(h, u); hEnd >= first {
					delete(ev.large, h)
					delete(ev.spans, h)
					ev.bits.clear(h)
				}
			}
		}
		return
	}
	for h, u := range ev.spans {
		if h <= last {
			if _, hEnd := clampUnitSpan(h, u); hEnd >= first {
				delete(ev.spans, h)
				delete(ev.large, h)
				ev.bits.clear(h)
			}
		}
	}
}

func (ev *extentVerified) clearRange(first node.UnitID, n int) {
	if n <= 0 || !ev.hasAny.Load() {
		return
	}
	ev.mu.Lock()
	ev.clearRangeLocked(first, n)
	ev.mu.Unlock()
}

func (ev *extentVerified) clearUnit(pid node.UnitID) {
	ev.clearRange(pid, 1)
}

func (ev *extentVerified) reset() {
	if !ev.hasAny.Load() && ev.bits.chunks.Load() == nil {
		return
	}
	ev.mu.Lock()
	if len(ev.spans) > 0 {
		clear(ev.spans)
	}
	if len(ev.large) > 0 {
		clear(ev.large)
	}
	ev.bits.clearAll()
	ev.hasAny.Store(false)
	ev.mu.Unlock()
}

func (p *Pager) beginMapWrite() {
	p.mapDirtied = true
	if !p.mapWriteOpen {
		p.mapWriteOpen = true
		p.writeSeq.Add(1)
	}
}

func (p *Pager) endMapWrite() {
	if p.mapWriteOpen {
		p.mapWriteOpen = false
		p.writeSeq.Add(1)
	}
}

func (p *Pager) hasOpenWindow() bool {
	return p.hasOpenWindowBefore(len(p.batchAllocs))
}

func (p *Pager) hasOpenWindowBefore(limit int) bool {
	for i := range p.batchAllocs[:min(limit, len(p.batchAllocs))] {
		if p.batchAllocs[i].window && p.batchAllocs[i].open {
			return true
		}
	}
	return false
}

func (p *Pager) clearVerifiedAllocsLocked(allocs []batchAlloc) {
	for _, a := range allocs {
		p.pageVerified.clearRange(a.first, a.n)
	}
	if p.runVerified.hasAny.Load() {
		p.runVerified.mu.Lock()
		for _, a := range allocs {
			p.runVerified.clearRangeLocked(a.first, a.n)
		}
		p.runVerified.mu.Unlock()
	}
}

func (p *Pager) cacheFrameVerified(first node.UnitID, n int, seq0 uint64) {
	if p == nil || seq0&1 != 0 || p.writeSeq.Load() != seq0 {
		return
	}
	p.verifyMu.RLock()
	if p.writeSeq.Load() == seq0 {
		p.pageVerified.set(first, n)
	}
	p.verifyMu.RUnlock()
}

func (p *Pager) cacheRunVerified(head node.UnitID, totalUnits int, seq0 uint64) {
	if p == nil || seq0&1 != 0 || p.writeSeq.Load() != seq0 {
		return
	}
	p.verifyMu.RLock()
	if p.writeSeq.Load() == seq0 {
		p.runVerified.set(head, totalUnits)
	}
	p.verifyMu.RUnlock()
}

func (s *verifiedSet) grow(need int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.chunks.Load()
	if old != nil && len(*old) >= need {
		return
	}
	fresh := make([]*verifiedChunk, need)
	copied := 0
	if old != nil {
		copied = copy(fresh, *old)
	}
	for i := copied; i < need; i++ {
		fresh[i] = new(verifiedChunk)
	}
	s.chunks.Store(&fresh)
}
