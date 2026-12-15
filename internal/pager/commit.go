package pager

import (
	"cmp"
	"fmt"
	"math/bits"
	"slices"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// batchAlloc is one allocation of the open batch: a run of n pages at
// first — fresh (high-water) or reused (pulled from the retired-page
// log through the free pool), slab-backed or under a write window.
type batchAlloc struct {
	first   node.UnitID
	n       int
	frame   int    // units per digest frame: node runs carry one trailing digest per frame; 1 = per-unit (extents, raw runs)
	slab    []byte // non-nil owned slab backing slice when !window
	window  bool   // buffer is mapping memory under a write window
	open    bool   // window still writable (closeWindows clears)
	extHead bool   // true when first is a 0x06 overflow head followed by n-1 follower units
}

func (p *Pager) presizeVerified(units node.UnitID) {
	if p.checksums {
		p.pageVerified.presize(units)
		p.runVerified.presize(units)
	}
}

// place picks n consecutive unit ids: reuse first (pulling eligible
// runs from the log on demand), high water otherwise. The one
// placement policy serves the serial path, the window path, and the
// shard path.
func (p *Pager) place(n int) (node.UnitID, bool) {
	if id, ok := p.reclaimServe(n); ok {
		p.mPoolServes++
		return id, true
	}
	p.mFrontierAllocs++
	id := p.highWater
	p.highWater += node.UnitID(n)
	p.presizeVerified(p.highWater)
	return id, false
}

// allocUnits reserves an n-unit run and is the ONE point the serial and
// shard paths mint (and count) a reuse verdict: reusedUnits advances
// here, once per served run at its verdict — never at the consuming
// sites — so a future path crossing the serial/shard seam cannot
// double- or under-count. The window path mints its own verdict
// (AllocWindowFrames bypasses this on purpose: mapping buffers) and
// counts there.
func (p *Pager) allocUnits(n int) (node.UnitID, bool) {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	id, reused := p.place(n)
	if reused {
		p.reusedUnits += uint64(n)
	}
	return id, reused
}

// recordAlloc records n units' allocation at the batch's publish seq
// for the interval rule (REQ-reclaim-alloc-tracking); reuse is
// rebirth, so a reused unit's interval starts here too. One writer
// per unit, at the single point its fate is decided: a run's units
// where the run registers (serial register, shard Fold). Units a
// rollback discards before publication carry no record — a rollback
// or abort deletes any the batch wrote — and list with AllocSeq 0,
// the spec's conservative unknown for allocations no state ever
// referenced.
func (p *Pager) recordAlloc(first node.UnitID, n int) {
	if !p.trackAllocs {
		return
	}
	seq := p.meta.Seq + 1
	for i := 0; i < n; i++ {
		p.allocSeqs[first+node.UnitID(i)] = seq
	}
}

// reclaimServe drives reuse for an n-page demand: the unbounded FIFO
// chase fills the pool, the pool serves, and a contiguity miss whose
// chase stopped at the blocked-entry budget — the one stop that
// leaves reachable listed entries unexamined — turns to a targeted
// take (REQ-reclaim-targeted): one listed entry big enough, consumed
// whole, its demanded prefix served through the same poolTake as any
// run. False means the demand goes to the frontier.
func (p *Pager) reclaimServe(n int) (node.UnitID, bool) {
	budgetStop := p.pullFree(n)
	if id, ok := p.poolTake(n); ok {
		return id, true
	}
	if budgetStop && p.targetedTake(n) {
		return p.poolTake(n)
	}
	return 0, false
}

// AllocRun allocates n physically consecutive units and returns the
// first id with one contiguous writable buffer for the whole run. The
// buffer is slab memory until commit; the mapping serves it
// afterwards. Reuse comes first: the free pool (pulling eligible
// retired runs from the log on demand) satisfies the run when it can,
// high-water allocation otherwise. Digests are per unit (frame 1);
// node frames allocate through AllocFrames.
func (p *Pager) AllocRun(n int) (node.UnitID, []byte) {
	id, reused := p.allocUnits(n)
	return id, p.register(id, n, 1, reused, nil)
}

// AllocFrames allocates frames consecutive node frames of frameUnits
// units each — one contiguous run of frames*frameUnits units — and
// returns the first id with one writable buffer for the whole run.
// Each frame carries its own trailing digest over the frame's bytes
// (stamped at commit); AllocRun's runs digest per unit instead.
func (p *Pager) AllocFrames(frames, frameUnits int) (node.UnitID, []byte) {
	id, reused := p.allocUnits(frames * frameUnits)
	return id, p.register(id, frames*frameUnits, frameUnits, reused, nil)
}

// ReusedUnits counts units the batch allocators served from the
// retired-page log across this open — an over-approximation of durable
// reuse (rolled-back batches count too); the log's own segment-run
// peeling is not counted (segment storage never mints a reuse
// verdict). Counting sites are exactly the verdict-minting ones:
// allocUnits and the window path.
func (p *Pager) ReusedUnits() uint64 { return p.reusedUnits }

// allocFresh allocates n consecutive pages at the high-water mark,
// never touching the free pool. The retired-page log's own segments
// allocate here: no fixed point between the log and its storage.
func (p *Pager) allocFresh(n int) (node.UnitID, []byte) {
	id := p.highWater
	p.highWater += node.UnitID(n)
	p.presizeVerified(p.highWater)
	return id, p.register(id, n, 1, false, nil)
}

const slabClasses = 5 // unit runs 1, 2, 4, 8, 16 (4..64 KiB)

func slabClass(units int) int {
	if units < 1 || units > (1<<(slabClasses-1)) || units&(units-1) != 0 {
		return -1
	}
	return bits.TrailingZeros(uint(units))
}

func slabPoolCap(cls int) int {
	// Bound each size class at 8 MiB of retained buffers.
	return 2048 >> cls
}

const (
	maxExtraSlabSlots = 16
	maxExtraSlabItem  = 4 << 20  // 4 MiB max single non-power-of-two slab
	maxExtraSlabTotal = 16 << 20 // 16 MiB max retained non-power-of-two slabs per Pager
)

// takeSlabLocked pops a pooled buffer of n units when available.
// Caller holds allocMu when shards are live.
func (p *Pager) takeSlabLocked(n int) []byte {
	cls := slabClass(n)
	if cls >= 0 {
		if len(p.pool[cls]) == 0 {
			return nil
		}
		last := len(p.pool[cls]) - 1
		b := p.pool[cls][last]
		p.pool[cls][last] = nil
		p.pool[cls] = p.pool[cls][:last]
		return b
	}
	wantBytes := n * UnitSize
	if wantBytes <= 0 || wantBytes > maxExtraSlabItem {
		return nil
	}
	for i := len(p.extraSlabs) - 1; i >= 0; i-- {
		if len(p.extraSlabs[i]) == wantBytes {
			b := p.extraSlabs[i]
			last := len(p.extraSlabs) - 1
			p.extraSlabs[i] = p.extraSlabs[last]
			p.extraSlabs[last] = nil
			p.extraSlabs = p.extraSlabs[:last]
			p.extraSlabBytes -= wantBytes
			return b
		}
	}
	return nil
}

// finishSlab prepares a buffer returned by takeSlabLocked (or allocates
// a fresh one when nil), applying poisonRecycled outside any lock.
func (p *Pager) finishSlab(n int, b []byte) []byte {
	if b == nil {
		return make([]byte, n*UnitSize)
	}
	if p.poisonRecycled {
		// Tests observe the contents-undefined contract instead of
		// meeting zeros by scheduling luck.
		for i := range b {
			b[i] = 0xAA
		}
	}
	return b
}

func (p *Pager) putSlab(b []byte) {
	if len(b) == 0 || len(b) != cap(b) || len(b)%UnitSize != 0 {
		return
	}
	cls := slabClass(len(b) / UnitSize)
	if cls >= 0 {
		if len(p.pool[cls]) < slabPoolCap(cls) {
			p.pool[cls] = append(p.pool[cls], b)
		}
		return
	}
	if len(b) <= maxExtraSlabItem && len(p.extraSlabs) < maxExtraSlabSlots && p.extraSlabBytes+len(b) <= maxExtraSlabTotal {
		p.extraSlabs = append(p.extraSlabs, b)
		p.extraSlabBytes += len(b)
	}
}

// register enters an allocated run into the batch state and hands back
// its buffer. A nil buf means slab memory (recycled or fresh); a
// non-nil buf is a mapping slice under an open write window — never
// appended to the slab, never recycled into the buffer pool, skipped by
// commit's pwrite loop (its bytes are already in the page cache), and
// its window recorded open. Reused window pages carry prior on-disk
// content; the page-initializer contract (every initializer overwrites
// the full page) covers them exactly as it covers recycled slab
// buffers.
func (p *Pager) register(id node.UnitID, n, frame int, reused bool, windowBuf []byte) []byte {
	if windowBuf != nil {
		return p.registerRun(id, n, frame, reused, windowBuf, true)
	}
	buf := p.finishSlab(n, p.takeSlabLocked(n))
	return p.registerRun(id, n, frame, reused, buf, false)
}

func (p *Pager) noteDirtyRange(lo, hi node.UnitID, wasEmpty bool) {
	if wasEmpty {
		p.dirtyMin, p.dirtyMax = lo, hi
		return
	}
	if lo < p.dirtyMin {
		p.dirtyMin = lo
	}
	if hi > p.dirtyMax {
		p.dirtyMax = hi
	}
}

func (p *Pager) registerRun(id node.UnitID, n, frame int, reused bool, buf []byte, window bool) []byte {
	capEnd := n * UnitSize
	if p.checksums && n > 0 {
		p.verifyMu.Lock()
		p.pageVerified.clearRange(id, n)
		p.runVerified.clearRange(id, n)
		p.verifyMu.Unlock()
	}
	if n > 0 {
		p.noteDirtyRange(id, id+node.UnitID(n-1), len(p.dirty) == 0)
	}
	for i := 0; i < n; i++ {
		pid := id + node.UnitID(i)
		end := i * UnitSize
		if i%frame == 0 {
			end = (i + frame) * UnitSize
		}
		p.dirty[pid] = buf[i*UnitSize : end : capEnd]
		p.dirtyBloom.add(pid)
		if reused && p.savedAllocLen > 0 {
			p.sinceReused[pid] = struct{}{}
		}
	}
	var slabBuf []byte
	if !window {
		slabBuf = buf
	}
	p.recordAlloc(id, n)
	p.batchAllocs = append(p.batchAllocs, batchAlloc{first: id, n: n, frame: frame, slab: slabBuf, window: window, open: window})
	return buf
}

// demoteClosedWindows converts any closed map-write window allocations in
// p.batchAllocs[:limit] into slab-backed allocations so post-failure retries
// or post-RollbackTo mutations remain writable, re-stamp frame digests, and
// re-dirty pages via pwrite after a failed barrier dropped page-cache dirty bits.
func (p *Pager) demoteClosedWindows(limit int) {
	for i := range p.batchAllocs[:min(limit, len(p.batchAllocs))] {
		a := &p.batchAllocs[i]
		if !a.window || a.open || a.n <= 0 {
			continue
		}
		buf := p.finishSlab(a.n, p.takeSlabLocked(a.n))
		off := int64(a.first) * UnitSize
		copy(buf, p.m[off:off+int64(a.n)*UnitSize])
		capEnd := a.n * UnitSize
		for j := 0; j < a.n; j++ {
			pid := a.first + node.UnitID(j)
			end := j * UnitSize
			if j%a.frame == 0 {
				end = (j + a.frame) * UnitSize
			}
			p.dirty[pid] = buf[j*UnitSize : end : capEnd]
		}
		a.window = false
		a.slab = buf
	}
	p.syncDroppedWindows = false
}

// AllocExtent allocates an overflow run for contentLen extent bytes: a
// head page plus enough followers, the followers exempted from trailing
// page digests — they are raw content end to end, which is what keeps a
// value of any size one contiguous byte range. Runs at or above
// windowExtentMin write through a map window when the platform offers
// one — the caller's copy into the returned buffer is then the only
// copy — and fall back to slab buffers identically otherwise.
func (p *Pager) AllocExtent(contentLen uint64) (node.UnitID, []byte, []byte) {
	pages := node.ExtentRunUnits(contentLen)
	id, buf, windowed := node.UnitID(0), []byte(nil), false
	if contentLen >= p.windowExtentMin {
		id, buf, windowed = p.AllocWindowRun(pages)
	}
	if !windowed {
		id, buf = p.AllocRun(pages)
	}
	p.batchAllocs[len(p.batchAllocs)-1].extHead = true
	for i := 1; i < pages; i++ {
		p.exempt[id+node.UnitID(i)] = struct{}{}
	}
	return id, buf[:UnitSize], buf[UnitSize:]
}

// Writable returns page id's buffer when the page may be mutated in
// place: allocated in the open batch after the last savepoint.
// Committed pages and savepoint-frozen pages return nil — they are
// shadowed instead, which is what makes savepoint rollback purely
// structural (drop the allocations after the savepoint; nothing before
// it changed). Fresh pages answer through the frozen watermark; reused
// pages sit below it, so their eligibility rides sinceReused. Two
// encodings of one rule, kept on purpose: the shard answers the same
// question with one rule — each unit's allocation position against
// the savepoint's (its ids interleave with other shards' and never
// form a range) — and the serial path measured that rule as a cost
// with no reachable difference: carrying the position in every dirty
// record (a 32-byte value for a 24-byte one) priced the first-fit
// allocation cycle at +4% to +5% with the tree's write family flat,
// a second index map on top of it at +4.6% to +12.9% across the
// pager's paths with seven to sixteen more allocations per op. The
// watermark is the floor for fresh units — nothing per unit — and
// this map the cost of reuse alone.
func (p *Pager) Writable(id node.UnitID, n int) []byte {
	if n <= 0 || len(p.dirty) == 0 || id < p.dirtyMin || id > p.dirtyMax || !p.dirtyBloom.mayHave(id) {
		return nil
	}
	b, ok := p.dirty[id]
	if !ok || len(b)/UnitSize != n || exemptOverlaps(p.exempt, id, n) {
		return nil
	}
	// Frame eligibility rides the head unit: a frame is allocated
	// atomically, so its units share one position relative to every
	// savepoint. When savedAllocLen == 0, no active savepoint freezes
	// any batch allocation, so every dirty frame is writable without
	// consulting frozen or sinceReused.
	if p.savedAllocLen == 0 || id >= p.frozen {
		return b[:len(b):len(b)]
	}
	if _, ok := p.sinceReused[id]; ok {
		return b[:len(b):len(b)]
	}
	return nil
}

// MaxAllocEpoch reports the highest batch allocation epoch among the
// units in [first, first+n): 0 for committed units, 1 for batch-dirty
// units frozen by a savepoint, and 2 for units allocated after the
// last savepoint.
func (p *Pager) MaxAllocEpoch(first node.UnitID, n int) uint8 {
	if n <= 0 {
		return 0
	}
	cHW := p.committedReadableHW()
	metaHW := node.UnitID(p.meta.HighWater)
	if cHW < metaHW && first < metaHW {
		if _, last := clampUnitSpan(first, n); last >= cHW {
			return 2
		}
	}
	if len(p.dirty) == 0 {
		return 0
	}
	if n == 1 {
		if first < p.dirtyMin || first > p.dirtyMax || !p.dirtyBloom.mayHave(first) {
			return 0
		}
		if _, ok := p.dirty[first]; !ok {
			return 0
		}
		if p.savedAllocLen == 0 || first >= p.frozen {
			return 2
		}
		if _, ok := p.sinceReused[first]; ok {
			return 2
		}
		return 1
	}
	rem, last := clampUnitSpan(first, n)
	if last < p.dirtyMin || first > p.dirtyMax {
		return 0
	}
	var maxEp uint8
	if rem <= uint64(len(p.dirty)) {
		for i := uint64(0); i < rem; i++ {
			id := first + node.UnitID(i)
			if id < p.dirtyMin || id > p.dirtyMax || !p.dirtyBloom.mayHave(id) {
				continue
			}
			if _, ok := p.dirty[id]; !ok {
				continue
			}
			if p.savedAllocLen == 0 || id >= p.frozen {
				return 2
			}
			if _, ok := p.sinceReused[id]; ok {
				return 2
			}
			maxEp = 1
		}
		return maxEp
	}
	for id := range p.dirty {
		if id < first || id > last {
			continue
		}
		if p.savedAllocLen == 0 || id >= p.frozen {
			return 2
		}
		if _, ok := p.sinceReused[id]; ok {
			return 2
		}
		maxEp = 1
	}
	return maxEp
}

// FirstAllocEpochAbove returns the first id in ids whose [id, id+n) unit span
// has MaxAllocEpoch(id, n) > maxEpoch, or (0, false) when every span is at or
// below maxEpoch.
func (p *Pager) FirstAllocEpochAbove(ids []node.UnitID, n int, maxEpoch uint8) (node.UnitID, bool) {
	if n <= 0 || len(ids) == 0 || maxEpoch >= 2 {
		return 0, false
	}
	cHW := p.committedReadableHW()
	metaHW := node.UnitID(p.meta.HighWater)
	if cHW >= metaHW && len(p.dirty) == 0 {
		return 0, false
	}
	if n == 1 && cHW >= metaHW {
		dMin, dMax := p.dirtyMin, p.dirtyMax
		if maxEpoch == 0 || p.savedAllocLen == 0 {
			for _, id := range ids {
				if id < dMin || id > dMax || !p.dirtyBloom.mayHave(id) {
					continue
				}
				if _, ok := p.dirty[id]; ok {
					return id, true
				}
			}
			return 0, false
		}
		frozen := p.frozen
		for _, id := range ids {
			if id < dMin || id > dMax || !p.dirtyBloom.mayHave(id) {
				continue
			}
			if _, ok := p.dirty[id]; !ok {
				continue
			}
			if id >= frozen {
				return id, true
			}
			if _, ok := p.sinceReused[id]; ok {
				return id, true
			}
		}
		return 0, false
	}
	for _, id := range ids {
		if p.MaxAllocEpoch(id, n) > maxEpoch {
			return id, true
		}
	}
	return 0, false
}

// Retire hands over pages the new state no longer references; the
// commit lists them in the retired-page log under its seq.
func (p *Pager) Retire(ids ...node.UnitID) {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	p.retired = append(p.retired, ids...)
}

// RetireRun retires n consecutive units starting at first without variadic
// slice allocation across interface boundaries.
func (p *Pager) RetireRun(first node.UnitID, n int) {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	for i := 0; i < n; i++ {
		p.retired = append(p.retired, first+node.UnitID(i))
	}
}

// Retired exposes the open batch's retire accumulator (testing and,
// later, the reclamation feed).
func (p *Pager) Retired() []node.UnitID { return p.retired }

// Savepoint marks a rollback point inside the open batch. Savepoints
// are LIFO: RollbackTo restores the most recent unrolled savepoint.
type Savepoint struct {
	hw             node.UnitID
	retLen         int
	allocLen       int
	prevSavedAlloc int
	curSeg         int
	curEnt         int
	pool           []freeRun
	poolLo         int
	poolSorted     bool
	poolDirtyN     int
	poolDeadN      int
	poolMaxRun     int
	frozen         node.UnitID
	dirtyMin       node.UnitID
	dirtyMax       node.UnitID
	blockedLen     int
	blockedUse     int
	mkLen          int
	leakMark       int
	releaseArmed   bool
	stagedShrink   int64
	stagedReleased uint64
	hasPendingRPL  bool
	pendingRPL     rplUpdate
	packed         []node.UnitRange
}

// Save opens a savepoint: pages allocated before it freeze (mutating
// them now shadows), so rolling back is dropping every allocation after
// it. The free pool and the log-consumption cursor are captured by
// value: a rollback un-pulls what the rolled-back work pulled.
func (p *Pager) Save() Savepoint {
	var sp Savepoint
	p.SaveInto(&sp)
	return sp
}

// SaveInto opens a savepoint into *sp, reusing sp's slice backing arrays.
// Callers nesting multiple live savepoints must use distinct Savepoint values.
func (p *Pager) SaveInto(sp *Savepoint) {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	sp.hw = p.highWater
	sp.retLen = len(p.retired)
	sp.allocLen = len(p.batchAllocs)
	sp.prevSavedAlloc = p.savedAllocLen
	sp.curSeg = p.cursorSeg
	sp.curEnt = p.cursorEnt
	// The pool is captured RAW — slice plus invariant metadata,
	// restored verbatim. Normalizing here re-ran the full O(pool)
	// pass once per update (the serial group-commit loop Saves per
	// update, and each intervening serve re-dirties), the very
	// cost the lazy serving invariant exists to kill; a raw copy
	// is exact because the metadata travels with it.
	sp.pool = append(sp.pool[:0], p.freePool...)
	sp.poolLo = p.poolLo
	sp.poolSorted = p.poolSorted
	sp.poolDirtyN = p.poolDirtyN
	sp.poolDeadN = p.poolDeadN
	sp.poolMaxRun = p.poolMaxRun
	sp.frozen = p.frozen
	sp.dirtyMin = p.dirtyMin
	sp.dirtyMax = p.dirtyMax
	sp.blockedLen = len(p.blocked)
	sp.blockedUse = p.blockedUsed
	// pendingMk is append-only within a batch, so a length capture
	// is exact — no by-value copy needed (contrast packed below).
	sp.mkLen = len(p.pendingMk)
	sp.leakMark = p.leakMark
	sp.releaseArmed = p.releaseArmed
	sp.stagedShrink = p.stagedShrink
	sp.stagedReleased = p.stagedReleased
	sp.hasPendingRPL = p.hasPendingRPL
	sp.pendingRPL = p.pendingRPL
	// By value, like pool: strikes only DROP entries, so within a
	// batch len(p.packed) can fall below any recorded watermark —
	// a length-based truncation would re-extend over the
	// compacted array, resurrecting stale duplicates.
	sp.packed = append(sp.packed[:0], p.packed...)
	p.savedAllocLen = len(p.batchAllocs)
	p.frozen = p.highWater
	if len(p.sinceReused) > 0 {
		clear(p.sinceReused)
	}
}

// RollbackTo discards everything allocated after sp: dirty pages, runs,
// digest exemptions, retire records, and log pulls. State before the
// savepoint is untouched — the freeze guaranteed no in-place mutation
// crossed it. Reused pages return to availability through the restored
// pool and cursor, not through explicit returns: every run they came
// from was either in the pool at Save time or is un-pulled by the
// cursor restore.
func (p *Pager) RollbackTo(sp Savepoint) {
	// Windows opened after the savepoint protect back without stamping —
	// their content is discarded garbage in unreferenced pages. Reused
	// window runs return through the restored pool and cursor like any
	// reused allocation.
	p.closeWindows(sp.allocLen, false)
	stillOpen := p.hasOpenWindowBefore(sp.allocLen)
	hadRolledWindow := false
	for i := sp.allocLen; i < len(p.batchAllocs); i++ {
		if p.batchAllocs[i].window {
			hadRolledWindow = true
			break
		}
	}
	if (!stillOpen && p.mapWriteOpen) || (hadRolledWindow && p.checksums) {
		p.verifyMu.Lock()
		if !stillOpen {
			p.endMapWrite()
		}
		if hadRolledWindow && p.checksums {
			for _, a := range p.batchAllocs[sp.allocLen:] {
				if !a.window {
					continue
				}
				p.pageVerified.clearRange(a.first, a.n)
				p.runVerified.clearRange(a.first, a.n)
			}
		}
		p.verifyMu.Unlock()
	}
	for _, a := range p.batchAllocs[sp.allocLen:] {
		for i := 0; i < a.n; i++ {
			id := a.first + node.UnitID(i)
			delete(p.dirty, id)
			delete(p.exempt, id)
			delete(p.sinceReused, id)
			// Discarded allocations lose their alloc record: they list
			// with AllocSeq 0 if a shard retires them, and the map
			// stays O(live recorded pages), never accreting rolled-back
			// work (REQ-reclaim-alloc-tracking).
			delete(p.allocSeqs, id)
		}
		if a.slab != nil {
			p.putSlab(a.slab)
		}
	}
	clear(p.batchAllocs[sp.allocLen:])
	p.batchAllocs = p.batchAllocs[:sp.allocLen]
	p.demoteClosedWindows(sp.allocLen)
	p.retired = p.retired[:sp.retLen]
	p.cursorSeg, p.cursorEnt = sp.curSeg, sp.curEnt
	// Restore by COPY: the serve path mutates runs in place and
	// poolNorm compacts through p.freePool[:0], so aliasing the
	// savepoint's own slice would let post-restore activity corrupt a
	// capture. The capture is the raw pool with its invariant
	// metadata; restoring both verbatim reproduces the Save-time
	// state exactly.
	p.freePool = append(p.freePool[:0], sp.pool...)
	p.poolLo, p.poolSorted, p.poolDirtyN, p.poolDeadN = sp.poolLo, sp.poolSorted, sp.poolDirtyN, sp.poolDeadN
	p.poolMaxRun = sp.poolMaxRun
	// The cursor restore un-pulls the rolled-back work's blocked
	// relocations too; the budget refund keeps a savepoint-heavy
	// batch from starving its own later pulls.
	p.blocked = p.blocked[:sp.blockedLen]
	p.blockedUsed = sp.blockedUse
	// Rolled-back targeted takes retract their suppression with the
	// pull the pool restore un-pulled (REQ-reclaim-targeted): a
	// surviving key with no consumption behind it would emit a durable
	// marker for a take that never happened — the target's pages
	// neither listed nor reachable.
	for _, k := range p.pendingMk[sp.mkLen:] {
		delete(p.consumedMk, k)
	}
	p.pendingMk = p.pendingMk[:sp.mkLen]
	// Un-suppression restores candidates and the cursor rewinds, so
	// the memoized pass no longer covers the domain.
	p.scanValid = false
	p.packed = append(p.packed[:0], sp.packed...)
	p.highWater = sp.hw
	p.frozen = sp.frozen
	p.savedAllocLen = sp.prevSavedAlloc
	p.dirtyBloom = dirtyBloom{}
	for _, a := range p.batchAllocs {
		p.dirtyBloom.addRange(a.first, a.n)
	}
	if len(p.sinceReused) > 0 {
		clear(p.sinceReused)
	}
	if p.savedAllocLen > 0 {
		for _, a := range p.batchAllocs[p.savedAllocLen:] {
			if a.first < p.frozen {
				for i := 0; i < a.n; i++ {
					if pid := a.first + node.UnitID(i); pid < p.frozen {
						p.sinceReused[pid] = struct{}{}
					}
				}
			}
		}
	}
	p.dirtyMin = sp.dirtyMin
	p.dirtyMax = sp.dirtyMax
	p.hasPendingRPL = sp.hasPendingRPL
	p.pendingRPL = sp.pendingRPL
	if p.stagedShrink != sp.stagedShrink || p.stagedReleased != sp.stagedReleased {
		p.stagedShrink, p.stagedReleased = sp.stagedShrink, sp.stagedReleased
		p.syncReleaseOwed()
	}
	p.releaseArmed = sp.releaseArmed
	p.leakMark = sp.leakMark
}

// errUnreadable is every verifier's and shadower's answer to a frame
// outside the readable extent: the reference that named it is the
// structure's fault.
func errUnreadable(what string, first node.UnitID, n int) error {
	return fmt.Errorf("%w: %s of unreadable frame %d+%d", node.ErrStructure, what, first, n)
}

// Shadow allocates a fresh n-unit frame and copies (and re-verifies or
// directly decrypts and authenticates, bypassing read and plaintext caches)
// frame id's bytes into its writable buffer.
func (p *Pager) Shadow(id node.UnitID, n int) (node.UnitID, []byte, error) {
	if len(p.dirty) > 0 && id >= p.dirtyMin && id <= p.dirtyMax && p.dirtyBloom.mayHave(id) {
		if b, ok := p.dirty[id]; ok {
			if exemptOverlaps(p.exempt, id, n) {
				return 0, nil, p.errExemptFrame("shadow", id, n)
			}
			d := sliceDirty(b, n)
			if d == nil {
				return 0, nil, errUnreadable("shadow", id, n)
			}
			nid, buf := p.AllocFrames(1, n)
			copy(buf, d)
			return nid, buf, nil
		}
	}
	raw := p.rawRunAfterCleanHead(p.dirty, &p.dirtyBloom, p.dirtyMin, p.dirtyMax, p.committedReadableHW(), p.fileSize, id, n)
	if raw == nil {
		return 0, nil, errUnreadable("shadow", id, n)
	}
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	buf := p.finishSlab(n, p.takeSlabLocked(n))
	if _, err := readJudgedCommitted(p, buf, raw, id, n); err != nil {
		p.putSlab(buf)
		return 0, nil, err
	}
	nid, reused := p.allocUnits(n)
	return nid, p.registerRun(nid, n, n, reused, buf, false), nil
}

// orderedBatchAllocs returns p.batchAllocs in strictly ascending unit order,
// avoiding any copy or sort when allocations already arrived in order.
func (p *Pager) orderedBatchAllocs() (allocs []batchAlloc, copied bool) {
	ordered := true
	for i := 1; i < len(p.batchAllocs); i++ {
		if p.batchAllocs[i].first < p.batchAllocs[i-1].first {
			ordered = false
			break
		}
	}
	if ordered {
		return p.batchAllocs, false
	}
	allocs = append(p.commitAllocs[:0], p.batchAllocs...)
	slices.SortFunc(allocs, func(a, b batchAlloc) int {
		return cmp.Compare(a.first, b.first)
	})
	return allocs, true
}

func (p *Pager) releaseOrderedBatchAllocs(allocs []batchAlloc, copied bool) {
	if copied {
		clear(allocs)
		p.commitAllocs = allocs[:0]
	}
}

// Commit publishes root as the new committed state: grow to the
// frontier, write pages, barrier, compose and write the alternating
// meta slot, barrier. In anchored sync the barriers and the slot write
// are deferred to Checkpoint — the commit publishes in memory and its
// durability rides the next anchor. On error the file may hold
// unreachable garbage past the old state but the old state itself is
// intact — recovery selects it — and the batch stays open for Abort
// back to the committed frontier; Commit is not retried (a failed data
// barrier has dropped the batch's pages from writeback, so no barrier
// after it can be trusted for them; the batch's own buffers still hold
// the bytes and the next batch writes fresh units). A failed slot
// barrier instead faults the engine (the fault field). Digests are
// stamped in place into the batch
// buffers — outside the node layouts' content region — and the buffers
// are pager-owned again after Commit or Abort returns: the mapping
// serves committed pages, and reused buffers carry undefined contents.
// prepareCommit runs any armed frontier release and composes the batch's
// pending RPL segments at commit start so segment peels and frontier releases
// are reflected in highWater, dirty, and pendingRPL before MaxSize and IO.
// Idempotent within a batch; RollbackTo or Abort unwinds all prepared state.
func (p *Pager) prepareCommit() {
	if p.Faulted() != nil || p.readOnly || p.hasPendingRPL {
		return
	}
	if p.releaseArmed {
		// One release mechanism, both sync modes: the commit's meta
		// carries the lowered frontier and the advanced RPL cursor
		// TOGETHER, so whichever slot eventually names this state —
		// this commit's own in every-commit sync, the next
		// checkpoint's in anchored sync — recovery sees frontier and
		// ledger move atomically. The file shrinks only after that
		// slot's barrier returns (applyShrink). In anchored sync the
		// pool is floor-gated at the last anchor, so a release lags
		// one checkpoint cycle — the step driver's checkpoint-per-step
		// keeps it converging.
		p.doRelease()
	}
	// Composed once per batch, before the grow (segments raise the
	// frontier) and memoized: a retried Commit must reuse the same
	// segments, not allocate another set. Once hasPendingRPL is
	// set, further allocations, retirements, shard folds, or
	// savepoint captures panic until Commit, RollbackTo, or Abort.
	p.pendingRPL = p.composeRPL(p.meta.Seq + 1)
	p.hasPendingRPL = true
}

func (p *Pager) Commit(root node.UnitID) error {
	if err := p.Faulted(); err != nil {
		return err
	}
	if p.readOnly {
		return ErrReadOnly
	}
	p.prepareCommit()
	if uint64(p.highWater) > uint64(p.maxSize/UnitSize) {
		return fmt.Errorf("%w: the batch's frontier (%d pages) exceeds MaxSize %d", ErrMaxSize, p.highWater, p.maxSize)
	}
	if err := p.ensureAdoptedSynced(); err != nil {
		return err
	}
	need := int64(p.highWater) * UnitSize
	if need > p.fileSize {
		// The grow is sparse: it allocates no blocks, so a full disk
		// does not refuse here. Space failures surface where the
		// filesystem allocates — a slab write below, or on
		// delayed-allocation filesystems the data barrier (a window
		// whose fallocate is refused has already fallen back to slab
		// buffers) — and the batch aborts whole as ErrNoSpace
		// (REQ-reclaim-space-edges, REQ-batch-failure-isolation).
		if err := classSpace(p.f.Truncate(need)); err != nil {
			return err
		}
		p.fileSize = need
		p.liveFileSize.Store(need)
	}
	// Digests first, frame-granular: a node frame carries ONE trailing
	// digest over its whole unit run (REQ-format-node-geometry), so
	// stamping walks the batch's allocations — which know each run's
	// frame granule — not the per-unit dirty map. Idempotent across
	// commit retries: the hash excludes the trailer it overwrites.
	if p.cipher != nil {
		if err := p.sealAndWriteEncrypted(); err != nil {
			return err
		}
	} else {
		if p.syncDroppedWindows {
			p.demoteClosedWindows(len(p.batchAllocs))
		}
		p.beginMapWrite()
		abortUnencryptedWriteback := func() {
			p.verifyMu.Lock()
			if !p.hasOpenWindow() {
				p.endMapWrite()
			}
			if p.checksums {
				p.clearVerifiedAllocsLocked(p.batchAllocs)
			}
			p.verifyMu.Unlock()
		}
		p.stampFrames()
		// Ordered writeback: deterministic I/O schedules make crash-sweep
		// failures replayable (map iteration order would vary the torn page
		// per schedule index run to run). Each non-window batchAlloc owns
		// one contiguous slab slice [0 : a.n*UnitSize].
		allocs, copied := p.orderedBatchAllocs()
		for _, a := range allocs {
			if a.window || a.n <= 0 {
				continue
			}
			wb := a.slab[:a.n*UnitSize]
			if err := p.pwrite(wb, int64(a.first)*UnitSize); err != nil {
				p.releaseOrderedBatchAllocs(allocs, copied)
				abortUnencryptedWriteback()
				return err
			}
			p.writtenBytes.Add(uint64(len(wb)))
		}
		p.releaseOrderedBatchAllocs(allocs, copied)
		// Windows close — digests stamped, protection back to read-only —
		// before the data barrier and before either publication path below.
		// Each closed window run charges its bytes inside closeWindows as soon
		// as WindowClose succeeds.
		if err := p.closeWindows(0, true); err != nil {
			abortUnencryptedWriteback()
			return err
		}
		p.verifyMu.Lock()
		p.endMapWrite()
		if p.checksums {
			p.clearVerifiedAllocsLocked(p.batchAllocs)
		}
		p.verifyMu.Unlock()
	}
	m := p.meta
	m.Seq++
	m.HighWater = uint64(p.highWater)
	m.Root = uint64(root)
	switch p.leakMark {
	case leakMarkSet:
		m.Flags |= file.FlagLeakPending
	case leakMarkSettle:
		m.Flags &^= file.FlagLeakPending
	}
	u := &p.pendingRPL
	m.RPLHead = u.head
	m.RPLTail = u.tail
	m.RPLHeadSkip = u.headSkip
	if p.anchored {
		// Anchored sync: publication is in-memory only. The pages are
		// written (above) but not barriered, and no slot names this
		// state yet — Checkpoint does both. The anchor, and with it the
		// reclaim floor, stays where the last checkpoint put it, which
		// is exactly what keeps every page the recovery state references
		// unreused until this state is durable.
		p.meta = m
		p.adoptRPL(*u)
		p.finishPublish()
		return nil
	}
	if err := p.sync(); err != nil {
		for i := range p.batchAllocs {
			if p.batchAllocs[i].window && !p.batchAllocs[i].open {
				p.syncDroppedWindows = true
				break
			}
		}
		return err // a clean discard: no slot names this batch
	}
	// The meta slot is composed only after the data barrier: it never
	// names state that might not be durable.
	if err := p.writeSlot(m); err != nil {
		return p.setFault(err)
	}
	p.meta = m
	// Both barriers returned: this commit's meta is the anchor — the
	// reclaim floor's durable term.
	p.anchor = m.Seq
	p.anchorMeta = m
	p.adoptRPL(*u)
	p.finishPublish()
	if p.coord != nil && p.pendingShrink != 0 {
		hwBytes := int64(p.highWater) * UnitSize
		if p.pendingShrink < hwBytes && p.fileSize > minPhysicalStoreBytes(hwBytes) {
			p.pendingShrink = hwBytes
			p.pendingShrinkSeq = p.meta.Seq
			p.syncReleaseOwed()
		}
	}
	p.applyShrink()
	return nil
}

// stampFrame writes a frame's trailing digest: the last 8 bytes hold
// XXH3-64 over everything before them; the node layouts reserve them
// at the frame's tail, whatever the frame's unit count.
func stampFrame(fb []byte) {
	le.PutUint64(fb[len(fb)-8:], xxh3.Hash(fb[:len(fb)-8]))
}

// stampFrames writes the batch's trailing digests at each allocation's
// declared frame granule. Window allocations are skipped — closeWindows
// stamps them while their mapping is still writable. Overflow follower
// units (p.exempt; RPL 0x08 segments are ordinary 1-unit frames that
// carry a trailing XXH3-64 frame digest) carry payload in their trailing
// bytes and are skipped.
func (p *Pager) stampFrames() {
	if !p.checksums {
		return
	}
	for _, a := range p.batchAllocs {
		if a.window || a.n <= 0 {
			continue
		}
		if a.extHead {
			stampFrame(a.slab[:UnitSize])
			continue
		}
		step := a.frame * UnitSize
		end := a.n * UnitSize
		for off := 0; off < end; off += step {
			stampFrame(a.slab[off : off+step])
		}
	}
}

// finishPublish closes out a successful publication: verified marks
// for the batch's pages (the bytes hashed are the bytes written —
// verification is about content, not durability) and batch-state
// recycling.
func (p *Pager) finishPublish() {
	p.leakMark = leakMarkKeep
	// The ledger's batch boundary: this (now successful) batch's
	// marks and strikes become the stable set Abort restores.
	p.packedStable = append(p.packedStable[:0], p.packed...)
	if p.stagedShrink != 0 {
		p.pendingShrink = p.stagedShrink
		p.pendingShrinkSeq = p.meta.Seq
		p.pendingReleased += p.stagedReleased
		p.stagedShrink, p.stagedReleased = 0, 0
		p.syncReleaseOwed()
	}
	if p.checksums {
		// Only stamped frame heads carry a trailing XXH3-64 digest;
		// multi-unit frame interiors and digest-exempt overflow
		// followers carry raw payload and must remain unmarked so any
		// corrupt frame read targeting them runs digestOf and fails.
		p.verifyMu.Lock()
		p.clearVerifiedAllocsLocked(p.batchAllocs)
		for _, a := range p.batchAllocs {
			if a.n <= 0 {
				continue
			}
			if a.extHead {
				p.pageVerified.set(a.first, 1)
				p.runVerified.set(a.first, a.n)
				continue
			}
			for j := 0; j < a.n; j += a.frame {
				p.pageVerified.set(a.first+node.UnitID(j), a.frame)
			}
		}
		p.verifyMu.Unlock()
	}
	p.listedUnits.Store(p.sumListed())
	p.recycle()
}

func (p *Pager) encStageBuf(nBytes int) []byte {
	const maxRetainedEnc = node.MaxPageSize + file.TagSize
	needCap := nBytes + file.TagSize
	if needCap <= maxRetainedEnc {
		if cap(p.encBuf) < maxRetainedEnc {
			p.encBuf = make([]byte, maxRetainedEnc)
		}
		return p.encBuf[:nBytes]
	}
	return make([]byte, nBytes, needCap)
}

// sealAndWriteEncrypted seals all batch frames and overflow runs from clean
// plaintext in p.dirty into staging buffers and writes contiguous runs in
// strictly ascending unit order without modifying p.dirty in place.
func (p *Pager) sealAndWriteEncrypted() error {
	var (
		allocs []batchAlloc
		copied bool
	)
	p.beginMapWrite()
	defer func() {
		clear(p.headPlain[:])
		p.releaseOrderedBatchAllocs(allocs, copied)
		p.verifyMu.Lock()
		p.endMapWrite()
		if p.plainCache != nil {
			p.plainCache.invalidateDirty(p.dirty)
		}
		p.verifyMu.Unlock()
	}()
	allocs, copied = p.orderedBatchAllocs()

	const maxStageUnits = node.MaxPageSize / UnitSize
	stage := p.encStageBuf(node.MaxPageSize)
	var (
		stagedStart node.UnitID
		stagedUnits int
	)
	flushStaged := func() error {
		if stagedUnits == 0 {
			return nil
		}
		nBytes := stagedUnits * UnitSize
		if err := p.pwrite(stage[:nBytes], int64(stagedStart)*UnitSize); err != nil {
			return err
		}
		p.writtenBytes.Add(uint64(nBytes))
		stagedUnits = 0
		return nil
	}

	for _, a := range allocs {
		if a.n <= 0 {
			continue
		}
		if a.extHead {
			if err := flushStaged(); err != nil {
				return err
			}
			followers := a.n - 1
			total := a.n * UnitSize
			enc := p.encStageBuf(total)
			copy(p.headPlain[:], a.slab[:UnitSize])
			auth := p.headPlain[node.ExtentBodyAuthOff : node.ExtentBodyAuthOff+file.AEADOverhead]
			if followers > 0 {
				if err := p.cipher.SealOverflowBody(enc[UnitSize:total], a.slab[UnitSize:total], auth, uint64(a.first+1), uint32(followers)); err != nil {
					return err
				}
			} else {
				clear(auth)
			}
			if err := p.cipher.SealFrame(enc[:UnitSize], p.headPlain[:], uint64(a.first), 1); err != nil {
				return err
			}
			if err := p.pwrite(enc, int64(a.first)*UnitSize); err != nil {
				return err
			}
			p.writtenBytes.Add(uint64(total))
			continue
		}
		fbytes := a.frame * UnitSize
		for j := 0; j < a.n; j += a.frame {
			head := a.first + node.UnitID(j)
			src := a.slab[j*UnitSize : j*UnitSize+fbytes]
			if a.frame > maxStageUnits {
				if err := flushStaged(); err != nil {
					return err
				}
				enc := p.encStageBuf(fbytes)
				if err := p.cipher.SealFrame(enc, src, uint64(head), uint32(a.frame)); err != nil {
					return err
				}
				if err := p.pwrite(enc, int64(head)*UnitSize); err != nil {
					return err
				}
				p.writtenBytes.Add(uint64(fbytes))
				continue
			}
			if stagedUnits > 0 && (head != stagedStart+node.UnitID(stagedUnits) || stagedUnits+a.frame > maxStageUnits) {
				if err := flushStaged(); err != nil {
					return err
				}
			}
			if stagedUnits == 0 {
				stagedStart = head
			}
			off := stagedUnits * UnitSize
			dst := stage[off : off+fbytes : off+fbytes]
			if err := p.cipher.SealFrame(dst, src, uint64(head), uint32(a.frame)); err != nil {
				return err
			}
			stagedUnits += a.frame
		}
	}
	return flushStaged()
}

// writeSlot writes m to the alternating meta slot and barriers it.
// Alternation is by last-written slot, never Seq parity: the target is
// the slot holding the older durable state, so a torn write can only
// damage that one. A retry after a failed slot write re-targets the
// same (already sacrificed) slot — lastSlot advances only on success.
func (p *Pager) writeSlot(m file.Meta) error {
	target := 1 - p.lastSlot
	buf := p.slotBuf[:file.SlotEncodedSize(p.cipher)]
	if err := file.EncodeMetaSlot(buf, target, m, p.cipher); err != nil {
		return err
	}
	slotOff := int64(target) * file.SlotBOffset
	if err := p.pwrite(buf, slotOff); err != nil {
		if p.coord != nil {
			p.coord.invalidateVerifiedSlots()
		}
		return err
	}
	p.writtenBytes.Add(uint64(len(buf)))
	if err := p.sync(); err != nil {
		if p.coord != nil {
			p.coord.invalidateVerifiedSlots()
		}
		return err
	}
	p.lastSlot = target
	if p.coord != nil {
		p.coord.recordWrittenSlot(target, buf, m)
	}
	return nil
}

// Checkpoint makes everything committed since the last anchor durable:
// one data barrier covering every page written since, then the meta
// slot for the newest committed state, then the slot barrier — the
// anchor advances to the committed seq. A no-op when the anchor is
// current. Safe mid-batch: the meta names only committed state, and
// open-batch pages are either unwritten (slab) or unreferenced
// in-flight bytes under an open window that the barrier flushes
// harmlessly.
func (p *Pager) Checkpoint() error {
	if err := p.Faulted(); err != nil {
		return err
	}
	if p.readOnly {
		return ErrReadOnly
	}
	if err := p.ensureAdoptedSynced(); err != nil {
		return err
	}
	if p.anchor == p.meta.Seq {
		// Nothing new to anchor — but an owed shrink (a release whose
		// naming slot is already durable) still applies.
		p.applyShrink()
		return nil
	}
	if err := p.sync(); err != nil {
		return p.setFault(err)
	}
	if err := p.writeSlot(p.meta); err != nil {
		return p.setFault(err)
	}
	p.anchor = p.meta.Seq
	p.anchorMeta = p.meta
	p.applyShrink()
	return nil
}

// recycle reclaims the batch's slab buffers for reuse and clears the
// open batch state while retaining backing map and slice capacities.
func (p *Pager) recycle() {
	for _, a := range p.batchAllocs {
		if a.slab != nil {
			p.putSlab(a.slab)
		}
	}
	if n := len(p.dirty); n > p.dirtyPeak {
		p.dirtyPeak = n
	}
	if p.dirtyPeak > 128 && len(p.dirty)*4 < p.dirtyPeak {
		capHint := max(len(p.dirty), 16)
		p.dirty = make(map[node.UnitID][]byte, capHint)
		p.dirtyPeak = capHint
	} else {
		clear(p.dirty)
	}
	p.dirtyBloom = dirtyBloom{}
	p.dirtyMin, p.dirtyMax = 0, 0
	if n := len(p.exempt); n > 0 {
		if n > p.exemptPeak {
			p.exemptPeak = n
		}
		if p.exemptPeak > 64 && n*4 < p.exemptPeak {
			capHint := max(n, 8)
			p.exempt = make(map[node.UnitID]struct{}, capHint)
			p.exemptPeak = capHint
		} else {
			clear(p.exempt)
		}
	} else if p.exemptPeak > 64 {
		p.exempt = make(map[node.UnitID]struct{}, 8)
		p.exemptPeak = 8
	}
	p.retired = p.retired[:0]
	clear(p.batchAllocs)
	p.batchAllocs = p.batchAllocs[:0]
	p.savedAllocLen = 0
	p.syncDroppedWindows = false
	if len(p.sinceReused) > 0 {
		clear(p.sinceReused)
	}
	p.mapDirtied = false
	p.gateValid = false
	p.hasPendingRPL = false
	p.pendingRPL = rplUpdate{}
	p.releaseArmed = false
	p.frozen = p.highWater
}

// Abort discards the open batch: allocation rolls back to the committed
// frontier, every slab buffer is dropped, and the batch's log pulls are
// un-pulled (the free pool empties, the cursor rewinds to the durable
// one). Nothing durable changed.
func (p *Pager) Abort() {
	// Best-effort: a failed protect-back cannot fail Abort itself; the
	// batch discards its dirty slices and batchAllocs below and never
	// writes through those buffers again.
	p.closeWindows(0, false)
	if p.mapWriteOpen || p.mapDirtied {
		p.verifyMu.Lock()
		p.endMapWrite()
		if p.checksums {
			p.clearVerifiedAllocsLocked(p.batchAllocs)
		}
		if p.plainCache != nil {
			p.plainCache.invalidateDirty(p.dirty)
		}
		p.verifyMu.Unlock()
	}
	p.highWater = node.UnitID(p.meta.HighWater)
	p.resetTransientPoolState()
	// The aborted batch's alloc records go with it: nothing it
	// allocated publishes, so nothing it recorded may outlive it
	// (REQ-reclaim-alloc-tracking) — un-pulled listed entries keep
	// the alloc seqs of their own prior lives.
	for _, a := range p.batchAllocs {
		for i := 0; i < a.n; i++ {
			delete(p.allocSeqs, a.first+node.UnitID(i))
		}
	}
	// The batch's takes retract whole: the chain is unchanged, the
	// targets are still listed, and their durable markers were never
	// adopted (REQ-reclaim-targeted's batch-abort discard).
	for _, k := range p.pendingMk {
		delete(p.consumedMk, k)
	}
	p.pendingMk = p.pendingMk[:0]
	// The ledger is batch-scoped like every other maintenance intent:
	// a failed batch's marks and strikes both roll back.
	p.packed = append(p.packed[:0], p.packedStable...)
	p.resetCursor()
	p.recycle()
}
