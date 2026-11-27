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
