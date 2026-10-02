package pager

import (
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
	committedHW node.UnitID
	fsize       int64

	dirty    map[node.UnitID][]byte
	exempt   map[node.UnitID]struct{}
	extHeads []node.UnitID
	retired  []node.UnitID
	slab     [][]byte
	allocs   []batchAlloc
	allocAt  map[node.UnitID]int // page id -> index into allocs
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
		committedHW: node.UnitID(p.meta.HighWater),
		fsize:       p.fileSize,
		dirty:       map[node.UnitID][]byte{},
		exempt:      map[node.UnitID]struct{}{},
		allocAt:     map[node.UnitID]int{},
	}
}

// allocSpan reserves n consecutive page ids from the shared state
// under the allocation lock. Registration is the caller's. The
// block-cohort path (allocUnits) is shared with the serial
// allocator: shards belong to ONE batch, so packing several shards'
// sub-block spans into one block keeps the block batch-owned, and
// the shared open tail is lock-protected here exactly like the
// frontier it fronts.
func (p *Pager) allocSpan(n int) (node.UnitID, bool) {
	p.allocMu.Lock()
	defer p.allocMu.Unlock()
	return p.allocUnits(n)
}

// Unit resolves shard-first, then the committed mapping. Another
// shard's uncommitted pages are unreachable by construction (disjoint
// write scopes reference disjoint trees).
func (s *Shard) Unit(id node.UnitID) []byte {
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

// Run mirrors Pager.Run over shard state: the dirty slice's clamped
// capacity resolves batch-local runs O(1).
func (s *Shard) Run(first node.UnitID, n int) []byte {
	if b, ok := s.dirty[first]; ok {
		if n > 0 && n <= cap(b) && n*s.p.unitSize <= cap(b) { // as Pager.Run
			return b[:n*s.p.unitSize]
		}
		return nil
	}
	if first < s.p.metaUnits() || first+node.UnitID(n) > s.committedHW {
		return nil
	}
	off := int64(first) * int64(s.p.unitSize)
	end := off + int64(n)*int64(s.p.unitSize)
	if end > s.fsize {
		return nil
	}
	return s.p.m[off:end:end] // capacity-capped, as Pager.Run
}

// Judge is Pager.Judge for the shard's view: nil for a frame the
// shard owns; a match marks the frame verified in the shared bitmap,
// as Verify's would.
func (s *Shard) Judge(id node.UnitID, b []byte) error {
	if !s.p.checksums {
		return nil
	}
	if _, ok := s.dirty[id]; ok {
		return nil
	}
	if err := digestOf(id, b); err != nil {
		return err
	}
	s.p.pageVerified.set(id)
	return nil
}

// Verify checks a committed frame's digest through the shard's own
// stable bounds — never through the pager's live frontier, which
// moves under concurrent sibling allocation. The verified-set dedup is
// an atomic bitmap shared with every reader.
func (s *Shard) Verify(first node.UnitID, n int) error {
	if _, ok := s.dirty[first]; ok {
		return nil
	}
	if !s.p.checksums || s.p.pageVerified.has(first) {
		return nil
	}
	b := s.Run(first, n)
	if b == nil {
		return errUnreadable("verify", first, n)
	}
	if err := digestOf(first, b); err != nil {
		return err
	}
	s.p.pageVerified.set(first)
	return nil
}

// RunVerified / MarkRunVerified share the pager's dedup — an atomic
// bitmap safe for every concurrent reader; no lock needed.
func (s *Shard) RunVerified(head node.UnitID) bool {
	if _, ok := s.dirty[head]; ok {
		return true
	}
	return s.p.runVerified.has(head)
}

func (s *Shard) MarkRunVerified(head node.UnitID) {
	if _, ok := s.dirty[head]; ok {
		return
	}
	s.p.runVerified.set(head)
}

// Writable: allocated by THIS shard after its last savepoint. Frame
// eligibility rides the head unit — a frame is allocated atomically.
// One rule over the allocation index, fresh and reused alike: shard
// ids interleave with other shards' and never form a range, so the
// serial path's watermark cannot express them; the serial path keeps
// its watermark because that is the floor for fresh units (the
// pager's Writable records the measurement).
func (s *Shard) Writable(id node.UnitID, n int) []byte {
	i, ok := s.allocAt[id]
	if !ok || i < s.saved {
		return nil
	}
	if b := s.dirty[id]; n*s.p.unitSize <= cap(b) {
		return b[:n*s.p.unitSize]
	}
	return nil
}

// register enters a shard allocation. The three-index clamp keeps
// the slice-cap bound uniform with the pager's register; for shard
// slab buffers (always exactly n units) it restates what the buffer
// length already enforces — only the pager's window path makes the
// clamp load-bearing.
func (s *Shard) register(id node.UnitID, n, frame int, buf []byte) []byte {
	for i := 0; i < n; i++ {
		pid := id + node.UnitID(i)
		s.dirty[pid] = buf[i*s.p.unitSize : (i+1)*s.p.unitSize : n*s.p.unitSize]
		s.allocAt[pid] = len(s.allocs)
	}
	s.slab = append(s.slab, buf)
	s.allocs = append(s.allocs, batchAlloc{first: id, n: n, frame: frame})
	return buf
}

// AllocRun allocates n consecutive pages into shard state.
func (s *Shard) AllocRun(n int) (node.UnitID, []byte) {
	id, _ := s.p.allocSpan(n)
	return id, s.register(id, n, 1, make([]byte, n*s.p.unitSize))
}

// AllocFrames mirrors Pager.AllocFrames into shard state.
func (s *Shard) AllocFrames(frames, frameUnits int) (node.UnitID, []byte) {
	n := frames * frameUnits
	id, _ := s.p.allocSpan(n)
	return id, s.register(id, n, frameUnits, make([]byte, n*s.p.unitSize))
}

// AllocWindowFrames always falls back on a shard (see the note above).
func (s *Shard) AllocWindowFrames(frames, frameUnits int) (node.UnitID, []byte, bool) {
	return 0, nil, false
}

// AllocExtent mirrors Pager.AllocExtent, shard-local, slab only.
func (s *Shard) AllocExtent(contentLen uint64) (node.UnitID, []byte, []byte) {
	pages := node.ExtentRunUnits(s.p.unitSize, contentLen)
	id, buf := s.AllocRun(pages)
	for i := 1; i < pages; i++ {
		s.exempt[id+node.UnitID(i)] = struct{}{}
	}
	s.extHeads = append(s.extHeads, id)
	return id, buf[:s.p.unitSize], buf[s.p.unitSize:]
}

// Shadow copies frame id into a fresh shard frame.
func (s *Shard) Shadow(id node.UnitID, n int) (node.UnitID, []byte, error) {
	src := s.Run(id, n)
	if src == nil {
		return 0, nil, errUnreadable("shadow", id, n)
	}
	nid, buf := s.AllocFrames(1, n)
	copy(buf, src)
	return nid, buf, nil
}

// Retire records pages the shard's new state no longer references.
func (s *Shard) Retire(ids ...node.UnitID) {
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
			id := a.first + node.UnitID(i)
			delete(s.dirty, id)
			delete(s.exempt, id)
			delete(s.allocAt, id)
			s.retired = append(s.retired, id)
		}
	}
	s.allocs = s.allocs[:sp.allocLen]
	s.slab = s.slab[:sp.slabLen]
	s.extHeads = s.extHeads[:sp.extLen]
	s.saved = sp.prevSave
}

// Fold merges the shard into the pager's open batch. Leader-only,
// after every worker of the batch has joined; ids are disjoint across
// shards, so the merges cannot conflict. Folded units then answer the
// parent's Writable by the serial path's encodings: a fresh one (at
// or above the watermark) is writable, a reused one is not recorded
// among the parent's reused ids and shadows instead — conservative,
// and never reached, since no writer touches a folded page after the
// fold (the leader writes only its own registry pages).
func (p *Pager) Fold(s *Shard) {
	for id, b := range s.dirty {
		p.dirty[id] = b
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
			pid := a.first + node.UnitID(j)
			p.pageVerified.clear(pid)
			p.runVerified.clear(pid)
		}
		// Shard allocations belong to the same publishing batch; this
		// fold is the ONLY recorder for a shard run's units — a run a
		// rollback discarded never folds, so its retired units carry
		// no record (REQ-reclaim-alloc-tracking's rollback clause).
		p.recordAlloc(a.first, a.n)
		p.batchAllocs = append(p.batchAllocs, a)
	}
	// Folded pages are batch pages of the parent now; nothing in the
	// shard should be used again.
	s.dirty, s.exempt = nil, nil
	s.allocs, s.slab, s.extHeads, s.retired, s.allocAt = nil, nil, nil, nil, nil
}
