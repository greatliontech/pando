package pager

import (
	"sync"
	"sync/atomic"

	"github.com/greatliontech/pando/internal/node"
)

// verifiedSet tracks which committed page versions have had their
// digest verified this open — the once-per-(page, committed version)
// cadence: committed pages are immutable until reclaimed, so one
// verification per version is the whole bitrot defense, and
// reallocation clears the page's bit. Concurrent readers share the set:
// bit reads and sets are atomic; growth copies under a lock, and a set
// racing a growth may land in the retired array — lost, which only
// means one redundant re-verification.
type verifiedSet struct {
	mu    sync.Mutex // guards growth
	words atomic.Pointer[[]atomic.Uint64]
}

func (s *verifiedSet) has(id node.UnitID) bool {
	w := s.words.Load()
	if w == nil || int(id>>6) >= len(*w) {
		return false
	}
	return (*w)[id>>6].Load()&(1<<(id&63)) != 0
}

func (s *verifiedSet) set(id node.UnitID) {
	for {
		w := s.words.Load()
		if w != nil && int(id>>6) < len(*w) {
			(*w)[id>>6].Or(1 << (id & 63))
			return
		}
		s.grow(int(id>>6) + 1)
	}
}

func (s *verifiedSet) clear(id node.UnitID) {
	// Under the growth lock: a lost SET is a benign re-verify, but a
	// clear lost to a concurrent grow-copy would resurrect a stale
	// verified mark on an id whose content is changing.
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.words.Load()
	if w == nil || int(id>>6) >= len(*w) {
		return
	}
	(*w)[id>>6].And(^uint64(1 << (id & 63)))
}

func (s *verifiedSet) clearAll() {
	s.mu.Lock()
	s.words.Store(nil)
	s.mu.Unlock()
}

func (s *verifiedSet) grow(words int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.words.Load()
	if old != nil && len(*old) >= words {
		return
	}
	n := max(words*2, 64)
	fresh := make([]atomic.Uint64, n)
	if old != nil {
		for i := range *old {
			fresh[i].Store((*old)[i].Load())
		}
	}
	// Publishing under the same lock clear holds means a clear can never
	// land on a retired array; racing sets can — one redundant
	// re-verification, the benign direction.
	s.words.Store(&fresh)
}
