package pager

import (
	"fmt"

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
	if n := len(p.shardPool); n > 0 {
		s := p.shardPool[n-1]
		p.shardPool[n-1] = nil
		p.shardPool = p.shardPool[:n-1]
		s.p = p
		s.committedHW = node.UnitID(p.meta.HighWater)
		s.fsize = p.fileSize
		s.saved = 0
		return s
	}
	return &Shard{
		p:           p,
		committedHW: node.UnitID(p.meta.HighWater),
		fsize:       p.fileSize,
		dirty:       map[node.UnitID][]byte{},
		exempt:      map[node.UnitID]struct{}{},
		allocAt:     map[node.UnitID]int{},
	}
}

// allocSpanBuf reserves n consecutive page ids and pops a pooled slab
// buffer when available under the allocation lock; fresh buffer
// allocation and poisonRecycled fills run outside the lock.
func (p *Pager) allocSpanBuf(n int) (node.UnitID, []byte) {
	p.allocMu.Lock()
	id, _ := p.allocUnits(n)
	raw := p.takeSlabLocked(n)
	p.allocMu.Unlock()
	return id, p.finishSlab(n, raw)
}

func (p *Pager) returnShardSlabs(bs [][]byte) {
	if len(bs) == 0 {
		return
	}
	p.allocMu.Lock()
	for _, b := range bs {
		p.putSlab(b)
	}
	p.allocMu.Unlock()
}

// Unit resolves shard-first, then the committed mapping (nil on committed
// encrypted units; encrypted callers use Frame or Run). Another shard's
// uncommitted pages are unreachable by construction (disjoint write scopes
// reference disjoint trees).
func (s *Shard) Unit(id node.UnitID) []byte {
	if b, ok := s.dirty[id]; ok {
		return b
	}
	if s.p.cipher != nil || id < metaUnits || id >= s.committedHW {
		return nil
	}
	off := int64(id) * UnitSize
	if off+UnitSize > s.fsize {
		return nil
	}
	return s.p.m[off : off+UnitSize]
}

func (s *Shard) rawRun(first node.UnitID, n int) []byte {
	b := sliceCommitted(s.p.m, first, s.committedHW, n, s.fsize, s.fsize)
	if b != nil && dirtyOverlaps(s.dirty, first, n) {
		return nil
	}
	return b
}

// Readable reports whether n consecutive units starting at first lie
// inside this shard's batch-local or committed readable bounds.
func (s *Shard) Readable(first node.UnitID, n int) bool {
	if b, ok := s.dirty[first]; ok {
		return sliceDirty(b, n) != nil
	}
	return s.rawRun(first, n) != nil
}

// Run mirrors Pager.Run over shard state: the dirty slice's clamped
// capacity resolves batch-local runs O(1).
func (s *Shard) Run(first node.UnitID, n int) []byte {
	if b, ok := s.dirty[first]; ok {
		return sliceDirty(b, n)
	}
	if s.p.cipher != nil {
		b, _ := s.Frame(first, n)
		return b
	}
	return s.rawRun(first, n)
}

// Frame returns the verified (and, when encrypted, decrypted) n-unit frame
// starting at first.
func (s *Shard) Frame(first node.UnitID, n int) ([]byte, error) {
	if b, ok := s.dirty[first]; ok {
		if d := sliceDirty(b, n); d != nil {
			return d, nil
		}
		return nil, errUnreadable("read", first, n)
	}
	return readFrameCommitted(s.p.cipher, s.p.plainCache, s.p.checksums, &s.p.pageVerified, s.rawRun(first, n), first, n)
}

// ReadJudged copies and re-verifies (or directly decrypts and authenticates)
// frame first+n into dst, bypassing read and plaintext caches.
func (s *Shard) ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error) {
	if b, ok := s.dirty[first]; ok {
		d := sliceDirty(b, n)
		if d == nil {
			return nil, errUnreadable("read", first, n)
		}
		if cap(dst) < len(d) {
			dst = make([]byte, len(d))
		} else {
			dst = dst[:len(d)]
		}
		copy(dst, d)
		return dst, nil
	}
	return readJudgedCommitted(s.p.cipher, s.p.checksums, &s.p.pageVerified, dst, s.rawRun(first, n), first, n)
}

// ExtentBody returns the verified (and, when encrypted, decrypted) follower
// payload of overflow run head for length bytes.
func (s *Shard) ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
	if b, ok := s.dirty[head]; ok {
		d := sliceDirty(b, 1+followers)
		if d == nil || uint64(len(d)-UnitSize) < length {
			return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
		}
		end := UnitSize + int(length)
		return d[UnitSize:end:end], nil
	}
	return readExtentBodyCommitted(s.p.cipher, s.p.plainCache, s.rawRun(head+1, followers), hb, head, followers, length)
}

// ExtentBodyJudged copies and re-verifies (or directly decrypts and
// authenticates) the follower payload of overflow run head into dst,
// bypassing read and plaintext caches.
func (s *Shard) ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	if length == 0 {
		return dst[:0], nil
	}
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
	if b, ok := s.dirty[head]; ok {
		d := sliceDirty(b, 1+followers)
		if d == nil || uint64(len(d)-UnitSize) < length {
			return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
		}
		if cap(dst) < int(length) {
			dst = make([]byte, length)
		} else {
			dst = dst[:length]
		}
		copy(dst, d[UnitSize:UnitSize+int(length)])
		return dst, nil
	}
	return readExtentBodyJudgedCommitted(s.p.cipher, dst, s.rawRun(head+1, followers), hb, head, followers, length)
}

// Verify checks a committed frame's digest or AEAD tag through the shard's own
// stable bounds — never through the pager's live frontier, which moves under
// concurrent sibling allocation.
func (s *Shard) Verify(first node.UnitID, n int) error {
	if _, ok := s.dirty[first]; ok {
		return nil
	}
	if s.p.cipher != nil {
		_, err := s.Frame(first, n)
		return err
	}
	if !s.p.checksums || s.p.pageVerified.has(first) {
		return nil
	}
	b := s.rawRun(first, n)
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
	if b := s.dirty[id]; n*UnitSize <= cap(b) {
		return b[:n*UnitSize]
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
		s.dirty[pid] = buf[i*UnitSize : (i+1)*UnitSize : n*UnitSize]
		s.allocAt[pid] = len(s.allocs)
	}
	s.slab = append(s.slab, buf)
	s.allocs = append(s.allocs, batchAlloc{first: id, n: n, frame: frame})
	return buf
}

// AllocRun allocates n consecutive pages into shard state.
func (s *Shard) AllocRun(n int) (node.UnitID, []byte) {
	id, buf := s.p.allocSpanBuf(n)
	return id, s.register(id, n, 1, buf)
}

// AllocFrames mirrors Pager.AllocFrames into shard state.
func (s *Shard) AllocFrames(frames, frameUnits int) (node.UnitID, []byte) {
	n := frames * frameUnits
	id, buf := s.p.allocSpanBuf(n)
	return id, s.register(id, n, frameUnits, buf)
}

// AllocWindowFrames always falls back on a shard (see the note above).
func (s *Shard) AllocWindowFrames(frames, frameUnits int) (node.UnitID, []byte, bool) {
	return 0, nil, false
}

// AllocExtent mirrors Pager.AllocExtent, shard-local, slab only.
func (s *Shard) AllocExtent(contentLen uint64) (node.UnitID, []byte, []byte) {
	pages := node.ExtentRunUnits(contentLen)
	id, buf := s.AllocRun(pages)
	s.allocs[len(s.allocs)-1].extHead = true
	for i := 1; i < pages; i++ {
		s.exempt[id+node.UnitID(i)] = struct{}{}
	}
	s.extHeads = append(s.extHeads, id)
	return id, buf[:UnitSize], buf[UnitSize:]
}

// Shadow copies and re-verifies (or directly decrypts and authenticates)
// frame id into a fresh shard frame, bypassing read and plaintext caches.
func (s *Shard) Shadow(id node.UnitID, n int) (node.UnitID, []byte, error) {
	if b, ok := s.dirty[id]; ok {
		d := sliceDirty(b, n)
		if d == nil {
			return 0, nil, errUnreadable("shadow", id, n)
		}
		nid, buf := s.AllocFrames(1, n)
		copy(buf, d)
		return nid, buf, nil
	}
	raw := s.rawRun(id, n)
	if raw == nil {
		return 0, nil, errUnreadable("shadow", id, n)
	}
	s.p.allocMu.Lock()
	rawSlab := s.p.takeSlabLocked(n)
	s.p.allocMu.Unlock()
	buf := s.p.finishSlab(n, rawSlab)
	if s.p.cipher != nil {
		if err := s.p.cipher.OpenFrame(buf, raw, uint64(id), uint32(n)); err != nil {
			s.p.returnShardSlabs([][]byte{buf})
			return 0, nil, fmt.Errorf("%w: frame %d", ErrPageDigest, id)
		}
	} else {
		copy(buf, raw)
		if s.p.checksums {
			if err := digestOf(id, buf); err != nil {
				s.p.returnShardSlabs([][]byte{buf})
				return 0, nil, err
			}
			s.p.pageVerified.set(id)
		}
	}
	s.p.allocMu.Lock()
	nid, _ := s.p.allocUnits(n)
	s.p.allocMu.Unlock()
	return nid, s.register(nid, n, n, buf), nil
}

// Retire records pages the shard's new state no longer references.
func (s *Shard) Retire(ids ...node.UnitID) {
	s.retired = append(s.retired, ids...)
}

// RetireRun records n consecutive retired units starting at first without
// variadic slice allocation across interface boundaries.
func (s *Shard) RetireRun(first node.UnitID, n int) {
	for i := 0; i < n; i++ {
		s.retired = append(s.retired, first+node.UnitID(i))
	}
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
	s.p.returnShardSlabs(s.slab[sp.slabLen:])
	clear(s.slab[sp.slabLen:])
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
			p.plainCache.invalidate(pid)
		}
		// Shard allocations belong to the same publishing batch; this
		// fold is the ONLY recorder for a shard run's units — a run a
		// rollback discarded never folds, so its retired units carry
		// no record (REQ-reclaim-alloc-tracking's rollback clause).
		p.recordAlloc(a.first, a.n)
		p.batchAllocs = append(p.batchAllocs, a)
	}
	// Folded pages are batch pages of the parent now; nothing in the
	// shard should be used again. Clear maps/slices and nil p so any
	// post-fold access panics while backing capacities stay reusable.
	clear(s.dirty)
	clear(s.exempt)
	clear(s.allocAt)
	clear(s.slab)
	s.slab = s.slab[:0]
	s.allocs = s.allocs[:0]
	s.extHeads = s.extHeads[:0]
	s.retired = s.retired[:0]
	s.saved = 0
	s.p = nil
	if len(p.shardPool) < 64 {
		p.shardPool = append(p.shardPool, s)
	}
}
