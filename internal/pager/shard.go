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

	dirty        map[node.UnitID][]byte
	dirtyBloom   dirtyBloom
	dirtyMin     node.UnitID
	dirtyMax     node.UnitID
	exempt       map[node.UnitID]struct{}
	retired      []node.UnitID
	discarded    []node.UnitID // physical shard allocations retired by RollbackTo; never unwound by outer savepoints
	allocs       []batchAlloc
	allocAt      map[node.UnitID]int // page id -> index into allocs (lazily populated on first non-empty SaveInto)
	allocAtReady bool
	saved        int // allocs length at the last savepoint (0 = none)
	commReader   ShardCommittedReader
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
		s.committedHW = p.committedReadableHW()
		s.fsize = p.fileSize
		s.dirtyBloom = dirtyBloom{}
		s.dirtyMin, s.dirtyMax = 0, 0
		s.allocAtReady = false
		s.saved = 0
		s.commReader.s = s
		return s
	}
	s := &Shard{
		p:           p,
		committedHW: p.committedReadableHW(),
		fsize:       p.fileSize,
		dirty:       map[node.UnitID][]byte{},
		exempt:      map[node.UnitID]struct{}{},
		allocAt:     map[node.UnitID]int{},
	}
	s.commReader.s = s
	return s
}

// allocSpanBuf reserves n consecutive page ids and pops a pooled slab
// buffer when available under the allocation lock; fresh buffer
// allocation and poisonRecycled fills run outside the lock.
func (p *Pager) allocSpanBuf(n int) (node.UnitID, []byte) {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	p.allocMu.Lock()
	id, _ := p.allocUnits(n)
	raw := p.takeSlabLocked(n)
	p.allocMu.Unlock()
	return id, p.finishSlab(n, raw)
}

func (p *Pager) returnShardSlab(b []byte) {
	if len(b) == 0 {
		return
	}
	p.allocMu.Lock()
	p.putSlab(b)
	p.allocMu.Unlock()
}

func (p *Pager) returnShardAllocs(as []batchAlloc) {
	if len(as) == 0 {
		return
	}
	p.allocMu.Lock()
	for _, a := range as {
		if a.slab != nil {
			p.putSlab(a.slab)
		}
	}
	p.allocMu.Unlock()
}

// Readable reports whether n consecutive units starting at first lie
// inside this shard's batch-local or committed readable bounds.
func (s *Shard) Readable(first node.UnitID, n int) bool {
	return s.p.readableFor(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, s.exempt, s.committedHW, s.fsize, first, n)
}

// Run mirrors Pager.Run over shard state: the dirty slice's exact
// frame length resolves batch-local frames O(1).
func (s *Shard) Run(first node.UnitID, n int) []byte {
	return s.p.runFor(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, s.exempt, s.committedHW, s.fsize, first, n)
}

// Frame returns the verified (and, when encrypted, decrypted) n-unit frame
// starting at first.
func (s *Shard) Frame(first node.UnitID, n int) ([]byte, error) {
	return s.p.frameFor(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, s.exempt, s.committedHW, s.fsize, first, n)
}

// FrameTrackVerified returns the verified (and, when encrypted, decrypted)
// n-unit frame starting at first, plus freshlyVerified=true iff this call
// itself computed and passed the unencrypted committed trailing XXH3-64 digest.
func (s *Shard) FrameTrackVerified(first node.UnitID, n int) ([]byte, bool, error) {
	return s.p.frameForTrack(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, s.exempt, s.committedHW, s.fsize, first, n)
}

// ReadJudged copies and re-verifies (or directly decrypts and authenticates)
// frame first+n into dst, bypassing read and plaintext caches.
func (s *Shard) ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error) {
	return s.p.readJudgedFor(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, s.exempt, s.committedHW, s.fsize, dst, first, n)
}

// ExtentBody returns the verified (and, when encrypted, decrypted) follower
// payload of overflow run head for length bytes.
func (s *Shard) ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	return s.p.extentBodyFor(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, s.exempt, s.committedHW, s.fsize, head, hb, length)
}

// ExtentBodyJudged copies and re-verifies (or directly decrypts and
// authenticates) the follower payload of overflow run head into dst,
// bypassing read and plaintext caches.
func (s *Shard) ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	return s.p.extentBodyJudgedFor(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, s.exempt, s.committedHW, s.fsize, dst, head, hb, length)
}

// RunVerified reports whether head's extent run digest is already verified in
// this shard's dirty set or the parent pager's committed verification set.
func (s *Shard) RunVerified(head node.UnitID) bool {
	if len(s.dirty) > 0 && head >= s.dirtyMin && head <= s.dirtyMax && s.dirtyBloom.mayHave(head) {
		if _, ok := s.dirty[head]; ok {
			return true
		}
	}
	return s.p.runVerified.has(head)
}

// MarkRunVerified is a no-op on Shard: ExtentBody records committed run
// verifications under the parent pager's writeback seqlock fence.
func (s *Shard) MarkRunVerified(head node.UnitID) {}

// CommittedReader returns a zero-allocation read view over committed units in
// [metaUnits, s.committedHW) that do not overlap s.dirty.
func (s *Shard) CommittedReader() *ShardCommittedReader { return &s.commReader }

// ShardCommittedReader is an embedded committed-only read view over a Shard:
// it serves committed units in [metaUnits, s.committedHW) that do not overlap
// s.dirty (rejecting both active post-savepoint and savepoint-frozen shard
// allocations).
type ShardCommittedReader struct {
	s *Shard
}

func (r *ShardCommittedReader) raw(first node.UnitID, n int) []byte {
	return r.s.p.rawRunFor(r.s.dirty, &r.s.dirtyBloom, r.s.dirtyMin, r.s.dirtyMax, r.s.committedHW, r.s.fsize, first, n)
}

// Readable reports whether n consecutive committed units starting at first lie
// inside [metaUnits, s.committedHW) without overlapping s.dirty.
func (r *ShardCommittedReader) Readable(first node.UnitID, n int) bool {
	return n > 0 && r.raw(first, n) != nil
}

// Run returns n consecutive committed units starting at first when they do not
// overlap s.dirty, or nil otherwise.
func (r *ShardCommittedReader) Run(first node.UnitID, n int) []byte {
	raw := r.raw(first, n)
	if r.s.p.cipher != nil {
		b, _ := readFrameCommitted(r.s.p, raw, first, n)
		return b
	}
	return raw
}

// Frame returns the verified (and, when encrypted, decrypted) committed n-unit
// frame starting at first, rejecting any overlap with s.dirty.
func (r *ShardCommittedReader) Frame(first node.UnitID, n int) ([]byte, error) {
	b, _, err := r.FrameTrackVerified(first, n)
	return b, err
}

// FrameTrackVerified returns the verified (and, when encrypted, decrypted)
// committed n-unit frame starting at first, rejecting any overlap with s.dirty.
func (r *ShardCommittedReader) FrameTrackVerified(first node.UnitID, n int) ([]byte, bool, error) {
	return readFrameCommittedTrack(r.s.p, r.raw(first, n), first, n)
}

// ReadJudged copies and re-verifies (or directly decrypts and authenticates)
// committed frame first+n into dst, rejecting any overlap with s.dirty.
func (r *ShardCommittedReader) ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error) {
	return readJudgedCommitted(r.s.p, dst, r.raw(first, n), first, n)
}

// ExtentBody returns the verified (and, when encrypted, decrypted) follower
// payload of committed overflow run head, rejecting any overlap with s.dirty.
func (r *ShardCommittedReader) ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
	return readExtentBodyCommitted(r.s.p, r.raw(head, 1+followers), hb, head, followers, length)
}

// ExtentBodyJudged copies and re-verifies (or directly decrypts and
// authenticates) the follower payload of committed overflow run head into dst,
// rejecting any overlap with s.dirty.
func (r *ShardCommittedReader) ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error) {
	followers, err := extentFollowers(head, length)
	if err != nil {
		return nil, err
	}
	return readExtentBodyJudgedCommitted(r.s.p, dst, r.raw(head, 1+followers), hb, head, followers, length)
}

// RunVerified reports whether head's committed extent run digest is already
// verified and head is absent from s.dirty.
func (r *ShardCommittedReader) RunVerified(head node.UnitID) bool {
	if len(r.s.dirty) > 0 && head >= r.s.dirtyMin && head <= r.s.dirtyMax && r.s.dirtyBloom.mayHave(head) {
		if _, ok := r.s.dirty[head]; ok {
			return false
		}
	}
	return r.s.p.runVerified.has(head)
}

// MarkRunVerified is a no-op on ShardCommittedReader: ExtentBody records
// committed run verifications under the parent pager's writeback seqlock fence.
func (r *ShardCommittedReader) MarkRunVerified(head node.UnitID) {}

// Writable: allocated by THIS shard after its last savepoint. Frame
// eligibility rides the head unit — a frame is allocated atomically.
// One rule over the allocation index, fresh and reused alike: shard
// ids interleave with other shards' and never form a range, so the
// serial path's watermark cannot express them; the serial path keeps
// its watermark because that is the floor for fresh units (the
// pager's Writable records the measurement).
func (s *Shard) Writable(id node.UnitID, n int) []byte {
	if n <= 0 || len(s.dirty) == 0 || id < s.dirtyMin || id > s.dirtyMax || !s.dirtyBloom.mayHave(id) {
		return nil
	}
	if !s.allocAtReady {
		b, ok := s.dirty[id]
		if !ok || len(b)/UnitSize != n || exemptOverlaps(s.exempt, id, n) {
			return nil
		}
		return b[:len(b):len(b)]
	}
	i, ok := s.allocAt[id]
	if !ok || i < s.saved || exemptOverlaps(s.exempt, id, n) {
		return nil
	}
	if b := s.dirty[id]; len(b)/UnitSize == n {
		return b[:len(b):len(b)]
	}
	return nil
}

// MaxAllocEpoch reports the highest shard allocation epoch among the
// units in [first, first+n): 0 for committed units outside this
// shard's dirty set, 1 for shard units frozen by a savepoint, and 2
// for shard units allocated after the last savepoint.
func (s *Shard) MaxAllocEpoch(first node.UnitID, n int) uint8 {
	if n <= 0 {
		return 0
	}
	metaHW := node.UnitID(s.p.meta.HighWater)
	if s.committedHW < metaHW && first < metaHW {
		if _, last := clampUnitSpan(first, n); last >= s.committedHW {
			return 2
		}
	}
	if len(s.dirty) == 0 {
		return 0
	}
	if !s.allocAtReady {
		if dirtyOverlapsBounded(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, first, n) {
			return 2
		}
		return 0
	}
	if n == 1 {
		if first < s.dirtyMin || first > s.dirtyMax || !s.dirtyBloom.mayHave(first) {
			return 0
		}
		idx, ok := s.allocAt[first]
		if !ok {
			return 0
		}
		if idx >= s.saved {
			return 2
		}
		return 1
	}
	rem, last := clampUnitSpan(first, n)
	if last < s.dirtyMin || first > s.dirtyMax {
		return 0
	}
	var maxEp uint8
	if rem <= uint64(len(s.allocAt)) {
		for i := uint64(0); i < rem; i++ {
			id := first + node.UnitID(i)
			if id < s.dirtyMin || id > s.dirtyMax || !s.dirtyBloom.mayHave(id) {
				continue
			}
			idx, ok := s.allocAt[id]
			if !ok {
				continue
			}
			if idx >= s.saved {
				return 2
			}
			maxEp = 1
		}
		return maxEp
	}
	for id, idx := range s.allocAt {
		if id < first || id > last {
			continue
		}
		if idx >= s.saved {
			return 2
		}
		maxEp = 1
	}
	return maxEp
}

// FirstAllocEpochAbove returns the first id in ids whose [id, id+n) unit span
// has MaxAllocEpoch(id, n) > maxEpoch, or (0, false) when every span is at or
// below maxEpoch.
func (s *Shard) FirstAllocEpochAbove(ids []node.UnitID, n int, maxEpoch uint8) (node.UnitID, bool) {
	if n <= 0 || len(ids) == 0 || maxEpoch >= 2 {
		return 0, false
	}
	metaHW := node.UnitID(s.p.meta.HighWater)
	if s.committedHW >= metaHW && len(s.dirty) == 0 {
		return 0, false
	}
	if n == 1 && s.committedHW >= metaHW {
		dMin, dMax := s.dirtyMin, s.dirtyMax
		if !s.allocAtReady {
			for _, id := range ids {
				if id < dMin || id > dMax || !s.dirtyBloom.mayHave(id) {
					continue
				}
				if _, ok := s.dirty[id]; ok {
					return id, true
				}
			}
			return 0, false
		}
		saved := s.saved
		for _, id := range ids {
			if id < dMin || id > dMax || !s.dirtyBloom.mayHave(id) {
				continue
			}
			idx, ok := s.allocAt[id]
			if !ok {
				continue
			}
			if maxEpoch == 0 || idx >= saved {
				return id, true
			}
		}
		return 0, false
	}
	for _, id := range ids {
		if s.MaxAllocEpoch(id, n) > maxEpoch {
			return id, true
		}
	}
	return 0, false
}

// register enters a shard allocation: each frame head carries its
// exact frame byte length, multi-unit frame interiors carry length 0,
// and every unit retains the remaining run capacity for writeback and
// extent-body slicing.
func (s *Shard) register(id node.UnitID, n, frame int, buf []byte) []byte {
	capEnd := n * UnitSize
	if n > 0 {
		last := id + node.UnitID(n-1)
		if len(s.dirty) == 0 {
			s.dirtyMin, s.dirtyMax = id, last
		} else {
			if id < s.dirtyMin {
				s.dirtyMin = id
			}
			if last > s.dirtyMax {
				s.dirtyMax = last
			}
		}
	}
	allocIdx := len(s.allocs)
	for i := 0; i < n; i++ {
		pid := id + node.UnitID(i)
		end := i * UnitSize
		if i%frame == 0 {
			end = (i + frame) * UnitSize
		}
		s.dirty[pid] = buf[i*UnitSize : end : capEnd]
		s.dirtyBloom.add(pid)
		if s.allocAtReady {
			s.allocAt[pid] = allocIdx
		}
	}
	s.allocs = append(s.allocs, batchAlloc{first: id, n: n, frame: frame, slab: buf})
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
	return id, buf[:UnitSize], buf[UnitSize:]
}

// Shadow copies and re-verifies (or directly decrypts and authenticates)
// frame id into a fresh shard frame, bypassing read and plaintext caches.
func (s *Shard) Shadow(id node.UnitID, n int) (node.UnitID, []byte, error) {
	if s.p != nil && s.p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	if len(s.dirty) > 0 && id >= s.dirtyMin && id <= s.dirtyMax && s.dirtyBloom.mayHave(id) {
		if b, ok := s.dirty[id]; ok {
			if exemptOverlaps(s.exempt, id, n) {
				return 0, nil, s.p.errExemptFrame("shadow", id, n)
			}
			d := sliceDirty(b, n)
			if d == nil {
				return 0, nil, errUnreadable("shadow", id, n)
			}
			nid, buf := s.AllocFrames(1, n)
			copy(buf, d)
			return nid, buf, nil
		}
	}
	raw := s.p.rawRunAfterCleanHead(s.dirty, &s.dirtyBloom, s.dirtyMin, s.dirtyMax, s.committedHW, s.fsize, id, n)
	if raw == nil {
		return 0, nil, errUnreadable("shadow", id, n)
	}
	s.p.allocMu.Lock()
	rawSlab := s.p.takeSlabLocked(n)
	s.p.allocMu.Unlock()
	buf := s.p.finishSlab(n, rawSlab)
	if _, err := readJudgedCommitted(s.p, buf, raw, id, n); err != nil {
		s.p.returnShardSlab(buf)
		return 0, nil, err
	}
	s.p.allocMu.Lock()
	nid, _ := s.p.allocUnits(n)
	s.p.allocMu.Unlock()
	return nid, s.register(nid, n, n, buf), nil
}

// Retire records pages the shard's new state no longer references.
func (s *Shard) Retire(ids ...node.UnitID) {
	if s.p != nil && s.p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	s.retired = append(s.retired, ids...)
}

// RetireRun records n consecutive retired units starting at first without
// variadic slice allocation across interface boundaries.
func (s *Shard) RetireRun(first node.UnitID, n int) {
	if s.p != nil && s.p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	for i := 0; i < n; i++ {
		s.retired = append(s.retired, first+node.UnitID(i))
	}
}

// ShardSavepoint marks a rollback point in shard state.
type ShardSavepoint struct {
	allocLen int
	retLen   int
	prevSave int
	dirtyMin node.UnitID
	dirtyMax node.UnitID
}

// Save opens a savepoint: earlier shard allocations freeze.
func (s *Shard) Save() ShardSavepoint {
	var sp ShardSavepoint
	s.SaveInto(&sp)
	return sp
}

// SaveInto opens a savepoint into *sp.
func (s *Shard) SaveInto(sp *ShardSavepoint) {
	if s.p != nil && s.p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	*sp = ShardSavepoint{
		allocLen: len(s.allocs), retLen: len(s.retired),
		prevSave: s.saved,
		dirtyMin: s.dirtyMin, dirtyMax: s.dirtyMax,
	}
	if !s.allocAtReady && len(s.allocs) > 0 {
		s.allocAtReady = true
		for idx, a := range s.allocs {
			for j := 0; j < a.n; j++ {
				s.allocAt[a.first+node.UnitID(j)] = idx
			}
		}
	}
	s.saved = len(s.allocs)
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
			if len(s.exempt) > 0 {
				delete(s.exempt, id)
			}
			if s.allocAtReady {
				delete(s.allocAt, id)
			}
			s.discarded = append(s.discarded, id)
		}
	}
	s.p.returnShardAllocs(s.allocs[sp.allocLen:])
	clear(s.allocs[sp.allocLen:])
	s.allocs = s.allocs[:sp.allocLen]
	if len(s.allocs) == 0 && s.allocAtReady {
		s.allocAtReady = false
	}
	s.dirtyBloom = dirtyBloom{}
	for _, a := range s.allocs {
		s.dirtyBloom.addRange(a.first, a.n)
	}
	s.saved = sp.prevSave
	s.dirtyMin = sp.dirtyMin
	s.dirtyMax = sp.dirtyMax
}

// Fold merges the shard into the pager's open batch. Leader-only,
// after every worker of the batch has joined; ids are disjoint across
// shards, so the merges cannot conflict. Folded units answer the
// parent's Writable and MaxAllocEpoch in the active post-savepoint
// epoch: fresh units sit at or above p.frozen, and reused units below
// p.frozen enter p.sinceReused when an outer savepoint is active.
func (p *Pager) Fold(s *Shard) {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	if len(s.dirty) > 0 {
		p.noteDirtyRange(s.dirtyMin, s.dirtyMax, len(p.dirty) == 0)
		p.dirtyBloom.merge(&s.dirtyBloom)
	}
	if len(s.exempt) > 0 {
		for id := range s.exempt {
			p.exempt[id] = struct{}{}
		}
	}
	p.retired = append(p.retired, s.retired...)
	p.retired = append(p.retired, s.discarded...)
	if p.checksums && len(s.allocs) > 0 {
		p.verifyMu.Lock()
		p.clearVerifiedAllocsLocked(s.allocs)
		p.verifyMu.Unlock()
	}
	for i := 0; i < len(s.allocs); i++ {
		a := s.allocs[i]
		capEnd := a.n * UnitSize
		trackReused := p.savedAllocLen > 0 && a.first < p.frozen
		for j := 0; j < a.n; j++ {
			pid := a.first + node.UnitID(j)
			end := j * UnitSize
			if j%a.frame == 0 {
				end = (j + a.frame) * UnitSize
			}
			p.dirty[pid] = a.slab[j*UnitSize : end : capEnd]
			if trackReused && pid < p.frozen {
				p.sinceReused[pid] = struct{}{}
			}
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
	if len(s.dirty) > 0 {
		clear(s.dirty)
	}
	s.dirtyBloom = dirtyBloom{}
	if len(s.exempt) > 0 {
		clear(s.exempt)
	}
	if s.allocAtReady {
		clear(s.allocAt)
		s.allocAtReady = false
	}
	clear(s.allocs)
	s.allocs = s.allocs[:0]
	s.retired = s.retired[:0]
	s.discarded = s.discarded[:0]
	s.dirtyMin, s.dirtyMax = 0, 0
	s.saved = 0
	s.commReader.s = nil
	s.p = nil
	if len(p.shardPool) < 64 {
		p.shardPool = append(p.shardPool, s)
	}
}
