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
	c := int(uint64(id) >> verifiedChunkShift)
	if cs == nil || c >= len(*cs) {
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
	c := int(uint64(id) >> verifiedChunkShift)
	if cs == nil || c >= len(*cs) {
		return
	}
	w := (uint64(id) & verifiedChunkMask) >> 6
	(*cs)[c][w].And(^(uint64(1) << (id & 63)))
}

func (s *verifiedSet) clearAll() {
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
	cls := slabClass(n)
	return cls >= 0 && fv[cls].has(first)
}

func (fv *frameVerified) set(first node.UnitID, n int) {
	if cls := slabClass(n); cls >= 0 {
		fv[cls].set(first)
	}
}

func (fv *frameVerified) clearUnit(pid node.UnitID) {
	fv[0].clear(pid)
	for cls := 1; cls < slabClasses; cls++ {
		if fv[cls].chunks.Load() == nil {
			continue
		}
		back := min(pid, node.UnitID((1<<cls)-1))
		lo := pid - back
		for off := node.UnitID(0); off <= back; off++ {
			fv[cls].clear(lo + off)
		}
	}
}

// extentVerified tracks committed unencrypted overflow-extent run digest
// verification by head unit ID while remembering multi-unit extent spans so
// reallocating any follower unit clears its head's verified bit. Hot-path
// lookups read only the lock-free verifiedSet bitmap.
type extentVerified struct {
	bits  verifiedSet
	mu    sync.Mutex
	spans map[node.UnitID]int // head -> totalUnits for totalUnits >= 2
	large map[node.UnitID]int // head -> totalUnits for totalUnits > 16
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
	ev.mu.Unlock()
}

func (ev *extentVerified) clearUnit(pid node.UnitID) {
	ev.mu.Lock()
	ev.bits.clear(pid)
	delete(ev.spans, pid)
	delete(ev.large, pid)
	if len(ev.spans) > 0 {
		back := min(pid, node.UnitID(15))
		for h := pid - back; h < pid; h++ {
			if u, ok := ev.spans[h]; ok && uint64(pid-h) < uint64(u) {
				delete(ev.spans, h)
				delete(ev.large, h)
				ev.bits.clear(h)
			}
		}
	}
	for h, u := range ev.large {
		if pid >= h && uint64(pid-h) < uint64(u) {
			delete(ev.large, h)
			delete(ev.spans, h)
			ev.bits.clear(h)
		}
	}
	ev.mu.Unlock()
}

func (ev *extentVerified) reset() {
	ev.mu.Lock()
	clear(ev.spans)
	clear(ev.large)
	ev.bits.clearAll()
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

func (p *Pager) clearVerifiedUnitsLocked(dirty map[node.UnitID][]byte) {
	for id := range dirty {
		p.pageVerified.clearUnit(id)
		p.runVerified.clearUnit(id)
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
