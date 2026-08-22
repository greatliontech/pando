package pager

import (
	"fmt"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/node"
)

// Shard is a per-worker write surface over one Pager: parallel apply
// gives each worker group its own Shard, every page and extent the
// group writes lands in shard-local batch state, and the leader folds
// the shards into the pager before the ordinary publication path
// runs. Only allocation touches shared state, under the pager's
// allocation lock; reads resolve shard-locally first and fall through
// to committed pages via the mapping. Shards of one batch hold
// disjoint page ids by construction, so a fold is pure map merging.
//
// Savepoint rollback cannot rewind the shared allocation frontier
// (other shards' ids interleave above it), so a shard rollback RETIRES
// its discarded allocations instead — the same conservation shape as
// the bulk loader's unused-tail retirement: never referenced, listed
// in the retired-page log, reusable next batch.
type Shard struct {
	p *Pager

	// The committed frontier and file extent, captured at creation:
	// a shard reads its own pages and committed ones — never another
	// shard's — and the live frontier moves under concurrent
	// allocation, so the stable committed bound is both the correct
	// gate and the race-free one.
	committedHW node.PageID
	fsize       int64

	dirty    map[node.PageID][]byte
	runs     map[node.PageID][]byte
	exempt   map[node.PageID]struct{}
	extHeads []node.PageID
	retired  []node.PageID
	slab     [][]byte
	allocs   []batchAlloc
	allocAt  map[node.PageID]int // page id -> index into allocs
	saved    int                 // allocs length at the last savepoint (0 = none)
}

// allocMu guards the pager state shards share: the high-water mark,
// the free pool and its log cursor, and the reuse counter. The serial
// write path never takes it — the committer is single-threaded there —
// so the lock costs nothing outside parallel apply.
//
// NOTE: windows and shards do not mix in one batch: AllocWindowRun on
// a Shard falls back to slab (a window's close-at-commit runs on the
// parent, which cannot see shard-local window state until the fold;
// folding open windows is deferred until a consumer needs bulk load
// inside a scoped parallel closure).

// NewShard returns a write surface for one worker group.
func (p *Pager) NewShard() *Shard {
	return &Shard{
		p:           p,
		committedHW: node.PageID(p.meta.HighWater),
		fsize:       p.fileSize,
		dirty:       map[node.PageID][]byte{},
		runs:        map[node.PageID][]byte{},
		exempt:      map[node.PageID]struct{}{},
		allocAt:     map[node.PageID]int{},
	}
}

// allocSpan reserves n consecutive page ids from the shared state
// under the allocation lock. Registration is the caller's. The
// block-cohort path (allocUnits) is shared with the serial
// allocator: shards belong to ONE batch, so packing several shards'
// sub-block spans into one block keeps the block batch-owned, and
// the shared open tail is lock-protected here exactly like the
// frontier it fronts.
func (p *Pager) allocSpan(n int) (node.PageID, bool) {
	p.allocMu.Lock()
	defer p.allocMu.Unlock()
	id, reused := p.allocUnits(n)
	if reused {
		p.reusedUnits += uint64(n)
	}
	return id, reused
}

// Page resolves shard-first, then the committed mapping. Another
// shard's uncommitted pages are unreachable by construction (disjoint
// write scopes reference disjoint trees).
func (s *Shard) Page(id node.PageID) []byte {
	if b, ok := s.dirty[id]; ok {
		return b
	}
	if id < s.p.metaUnits() || id >= s.committedHW {
		return nil
	}
	off := int64(id) * int64(s.p.unitSize)
	if off+int64(s.p.unitSize) > s.fsize {
		return nil
	}
	return s.p.m[off : off+int64(s.p.unitSize)]
}

// Run mirrors Pager.Run over shard state.
func (s *Shard) Run(first node.PageID, n int) []byte {
	if _, ok := s.dirty[first]; ok {
		for start, buf := range s.runs {
			if first >= start && int(first-start)+n <= len(buf)/s.p.unitSize {
				off := int(first-start) * s.p.unitSize
				return buf[off : off+n*s.p.unitSize]
			}
		}
		return nil
	}
	if first < s.p.metaUnits() || first+node.PageID(n) > s.committedHW {
		return nil
	}
	off := int64(first) * int64(s.p.unitSize)
	end := off + int64(n)*int64(s.p.unitSize)
	if end > s.fsize {
		return nil
	}
	return s.p.m[off:end]
}

// VerifyPage checks a committed page's digest through the shard's own
// stable bounds — never through the pager's live frontier, which
// moves under concurrent sibling allocation. The verified-set dedup is
// an atomic bitmap shared with every reader.
func (s *Shard) VerifyPage(id node.PageID) error {
	if _, ok := s.dirty[id]; ok {
		return nil
	}
	if !s.p.checksums || s.p.pageVerified.has(id) {
		return nil
	}
	b := s.Page(id)
	if b == nil {
		return fmt.Errorf("pager: verify of unreadable page %d", id)
	}
	if xxh3.Hash(b[:s.p.unitSize-8]) != le.Uint64(b[s.p.unitSize-8:]) {
		return fmt.Errorf("%w: page %d", ErrPageDigest, id)
	}
	s.p.pageVerified.set(id)
	return nil
}

// RunVerified / MarkRunVerified share the pager's dedup — an atomic
// bitmap safe for every concurrent reader; no lock needed.
func (s *Shard) RunVerified(head node.PageID) bool {
	if _, ok := s.dirty[head]; ok {
		return true
	}
	return s.p.runVerified.has(head)
}

func (s *Shard) MarkRunVerified(head node.PageID) {
	if _, ok := s.dirty[head]; ok {
		return
	}
	s.p.runVerified.set(head)
}

// Writable: allocated by THIS shard after its last savepoint.
func (s *Shard) Writable(id node.PageID) []byte {
	i, ok := s.allocAt[id]
	if !ok || i < s.saved {
		return nil
	}
	return s.dirty[id]
}

// register enters a shard allocation.
func (s *Shard) register(id node.PageID, n int, buf []byte) []byte {
	for i := 0; i < n; i++ {
		pid := id + node.PageID(i)
		s.dirty[pid] = buf[i*s.p.unitSize : (i+1)*s.p.unitSize]
		s.allocAt[pid] = len(s.allocs)
	}
	s.runs[id] = buf
	s.slab = append(s.slab, buf)
	s.allocs = append(s.allocs, batchAlloc{first: id, n: n})
	return buf
}

// AllocRun allocates n consecutive pages into shard state.
func (s *Shard) AllocRun(n int) (node.PageID, []byte) {
	id, _ := s.p.allocSpan(n)
	return id, s.register(id, n, make([]byte, n*s.p.unitSize))
}

// AllocPage is a run of one.
func (s *Shard) AllocPage() (node.PageID, []byte) { return s.AllocRun(1) }

// AllocWindowRun always falls back on a shard (see the note above).
func (s *Shard) AllocWindowRun(n int) (node.PageID, []byte, bool) {
	return 0, nil, false
}

// AllocExtent mirrors Pager.AllocExtent, shard-local, slab only.
func (s *Shard) AllocExtent(contentLen uint64) (node.PageID, []byte, []byte) {
	pages := node.ExtentRunPages(s.p.unitSize, contentLen)
	id, buf := s.AllocRun(pages)
	for i := 1; i < pages; i++ {
		s.exempt[id+node.PageID(i)] = struct{}{}
	}
	s.extHeads = append(s.extHeads, id)
	return id, buf[:s.p.unitSize], buf[s.p.unitSize:]
}

// Shadow copies id into a fresh shard page.
func (s *Shard) Shadow(id node.PageID) (node.PageID, []byte, error) {
	src := s.Page(id)
	if src == nil {
		return 0, nil, errShadowUnreadable(id)
	}
	nid, buf := s.AllocPage()
	copy(buf, src)
	return nid, buf, nil
}

// Retire records pages the shard's new state no longer references.
func (s *Shard) Retire(ids ...node.PageID) {
	s.retired = append(s.retired, ids...)
}

// ShardSavepoint marks a rollback point in shard state.
type ShardSavepoint struct {
	allocLen int
	retLen   int
	extLen   int
	slabLen  int
	prevSave int
}

// Save opens a savepoint: earlier shard allocations freeze.
func (s *Shard) Save() ShardSavepoint {
	sp := ShardSavepoint{
		allocLen: len(s.allocs), retLen: len(s.retired),
		extLen: len(s.extHeads), slabLen: len(s.slab), prevSave: s.saved,
	}
	s.saved = len(s.allocs)
	return sp
}

// RollbackTo discards everything after sp. The discarded allocations
// RETIRE under this batch (the frontier cannot rewind — see the type
// comment); their retire records replace the rolled-back ones.
func (s *Shard) RollbackTo(sp ShardSavepoint) {
	s.retired = s.retired[:sp.retLen]
	for _, a := range s.allocs[sp.allocLen:] {
		for i := 0; i < a.n; i++ {
			id := a.first + node.PageID(i)
			delete(s.dirty, id)
			delete(s.exempt, id)
			delete(s.allocAt, id)
			s.retired = append(s.retired, id)
		}
		delete(s.runs, a.first)
	}
	s.allocs = s.allocs[:sp.allocLen]
	s.slab = s.slab[:sp.slabLen]
	s.extHeads = s.extHeads[:sp.extLen]
	s.saved = sp.prevSave
}

// Fold merges the shard into the pager's open batch. Leader-only,
// after every worker of the batch has joined; ids are disjoint across
// shards, so the merges cannot conflict.
func (p *Pager) Fold(s *Shard) {
	for id, b := range s.dirty {
		p.dirty[id] = b
	}
	for id, b := range s.runs {
		p.runs[id] = b
	}
	for id := range s.exempt {
		p.exempt[id] = struct{}{}
	}
	p.extHeads = append(p.extHeads, s.extHeads...)
	p.retired = append(p.retired, s.retired...)
	p.slab = append(p.slab, s.slab...)
	for i := 0; i < len(s.allocs); i++ {
		a := s.allocs[i]
		for j := 0; j < a.n; j++ {
			pid := a.first + node.PageID(j)
			p.pageVerified.clear(pid)
			p.runVerified.clear(pid)
			if p.trackAllocs {
				// Shard allocations belong to the same publishing
				// batch (REQ-reclaim-alloc-tracking). allocUnits also
				// records whole acquisitions under allocMu; this fold
				// write is the same value on the leader — idempotent,
				// never divergent.
				p.allocSeqs[pid] = p.meta.Seq + 1
			}
		}
		p.batchAllocs = append(p.batchAllocs, a)
	}
	// Folded pages are batch pages of the parent now; nothing in the
	// shard should be used again.
	s.dirty, s.runs, s.exempt = nil, nil, nil
	s.allocs, s.slab, s.extHeads, s.retired, s.allocAt = nil, nil, nil, nil, nil
}
