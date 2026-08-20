package pager

import (
	"fmt"
	"sort"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/node"
)

// The retired-page log: the durable FIFO of retired page runs, chained
// tail-to-head between the meta slot's RPLTail and RPLHead. Sealed
// segments are immutable; the open tail is extended by copy-on-write
// replacement, so a torn tail write can only damage the segment the
// failed commit introduced, never the chain the fallback slot
// references. Consumption is strictly FIFO from (RPLHead, RPLHeadSkip),
// and every entry pulled by a batch is fully accounted at its commit:
// pages the batch did not reallocate are re-retired under the
// committing seq — which is what keeps the durable cursor two meta
// fields, with no consumed-set to persist.

// PageRPLSegment is the retired-page-log segment page type byte, from
// the file-format type namespace.
const PageRPLSegment = 0x08

const (
	rplHeaderSize = 16 // type, reserved, count u16 at 2:4, reserved, prev u64 at 8:16
	rplEntrySize  = 28 // RetireSeq u64, First u64, Count u32, AllocSeq u64
)

// rplEntry is one retired run. alloc is the run's allocation seq (the
// oldest across its pages when they differ): the live interval
// [alloc, seq) is exactly the set of states referencing the run's
// pages, so reuse is gated on the interval avoiding every live pin
// (REQ-reclaim-interval). alloc 0 means unknown — the interval then
// covers everything at or below seq, the conservative floor rule.
// alloc == seq encodes the EMPTY interval: free pages re-listed by a
// consuming commit were already established safe, so they re-enter
// immediately eligible.
type rplEntry struct {
	seq   uint64
	first node.PageID
	count uint32
	alloc uint64
}

// rplSeg is one decoded chain segment. entries always holds the full
// on-disk array; the durable consumed prefix of the head segment lives
// in Pager.headSkip so cursor indexes stay absolute against the disk
// encoding.
type rplSeg struct {
	id      node.PageID
	prev    node.PageID
	entries []rplEntry
}

// rplCap is the entry capacity of one segment page.
func (p *Pager) rplCap() int {
	body := p.pageSize - rplHeaderSize
	if p.checksums {
		body -= 8
	}
	return body / rplEntrySize
}

// decodeRPLSeg parses a segment page. Malformed pages (wrong type,
// impossible count, out-of-order or zero-count entries) return an
// error: the caller quarantines.
func (p *Pager) decodeRPLSeg(id node.PageID, b []byte) (rplSeg, error) {
	if b == nil {
		return rplSeg{}, fmt.Errorf("pager: rpl segment %d unreadable", id)
	}
	if b[0] != PageRPLSegment {
		return rplSeg{}, fmt.Errorf("pager: rpl segment %d has foreign type %#x", id, b[0])
	}
	if p.checksums {
		if xxh3.Hash(b[:p.pageSize-8]) != le.Uint64(b[p.pageSize-8:]) {
			return rplSeg{}, fmt.Errorf("%w: rpl segment %d", ErrPageDigest, id)
		}
	}
	cnt := int(le.Uint16(b[2:]))
	if cnt > p.rplCap() {
		return rplSeg{}, fmt.Errorf("pager: rpl segment %d count %d exceeds capacity", id, cnt)
	}
	s := rplSeg{id: id, prev: node.PageID(le.Uint64(b[8:])), entries: make([]rplEntry, cnt)}
	off := rplHeaderSize
	var lastSeq uint64
	for i := 0; i < cnt; i++ {
		e := rplEntry{
			seq:   le.Uint64(b[off:]),
			first: node.PageID(le.Uint64(b[off+8:])),
			count: le.Uint32(b[off+16:]),
			alloc: le.Uint64(b[off+20:]),
		}
		if e.count == 0 || e.seq < lastSeq || e.alloc > e.seq {
			return rplSeg{}, fmt.Errorf("pager: rpl segment %d entry %d malformed", id, i)
		}
		lastSeq = e.seq
		s.entries[i] = e
		off += rplEntrySize
	}
	return s, nil
}

// encodeRPLSeg writes a segment into a page buffer. The digest trailer
// is stamped by Commit like every non-follower page.
func encodeRPLSeg(buf []byte, prev node.PageID, entries []rplEntry) {
	// Deterministic files: recycled buffers carry undefined contents,
	// and residue past the encoded entries would leak into the digest.
	clear(buf)
	buf[0] = PageRPLSegment
	le.PutUint16(buf[2:], uint16(len(entries)))
	le.PutUint64(buf[8:], uint64(prev))
	off := rplHeaderSize
	for _, e := range entries {
		le.PutUint64(buf[off:], e.seq)
		le.PutUint64(buf[off+8:], uint64(e.first))
		le.PutUint32(buf[off+16:], e.count)
		le.PutUint64(buf[off+20:], e.alloc)
		off += rplEntrySize
	}
}

// loadRPL walks the durable chain tail-to-head into memory at open.
// The walk is bounded by the meta's two endpoints; a malformed segment
// quarantines that segment and everything older (toward the head): the
// chain truncates there, the truncation is counted, and the open
// proceeds — RPL corruption never bricks a database.
func (p *Pager) loadRPL() {
	p.rpl = nil
	p.headSkip = 0
	p.quarantined.Store(0)
	tail := node.PageID(p.meta.RPLTail)
	if tail == 0 {
		return
	}
	head := node.PageID(p.meta.RPLHead)
	var chain []rplSeg // tail-first while walking
	seen := map[node.PageID]bool{}
	id := tail
	for {
		if seen[id] {
			// A cycle is corruption; the chain past it is unreachable.
			p.quarantined.Add(1)
			break
		}
		seen[id] = true
		seg, err := p.decodeRPLSeg(id, p.Page(id))
		if err != nil {
			p.quarantined.Add(1)
			break
		}
		// Chain-wide RetireSeq order: this segment (older, toward the
		// head) must not exceed the one walked before it. The pull
		// paths' early stop at the first over-floor entry relies on
		// order across the whole chain, not just within segments.
		if len(chain) > 0 && len(seg.entries) > 0 && len(chain[len(chain)-1].entries) > 0 &&
			seg.entries[len(seg.entries)-1].seq > chain[len(chain)-1].entries[0].seq {
			p.quarantined.Add(1)
			break
		}
		chain = append(chain, seg)
		if id == head {
			// The meta is the sole authority on the chain's extent: the
			// walk stops here regardless of Prev. A stale nonzero Prev
			// on the head is the normal residue of head advancement —
			// sealed segments are immutable, so a consumed predecessor's
			// link can never be rewritten.
			break
		}
		if seg.prev == 0 {
			// Ran out before reaching the declared head: the remainder
			// is unreachable.
			p.quarantined.Add(1)
			break
		}
		id = seg.prev
	}
	// Reverse to head-first order.
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}
	p.rpl = chain
	if len(p.rpl) > 0 {
		// The durable consumed prefix applies to the true head only; a
		// quarantine that truncated the head away starts the surviving
		// chain unconsumed.
		if p.rpl[0].id == head {
			p.headSkip = int(p.meta.RPLHeadSkip)
			if p.headSkip > len(p.rpl[0].entries) {
				p.headSkip = len(p.rpl[0].entries)
			}
		}
	}
	p.resetCursor()
}

// Quarantined reports RPL chain truncations this open (corrupt or
// unreachable segments discovered by the recovery walk).
func (p *Pager) Quarantined() uint64 { return p.quarantined.Load() }

// resetCursor rewinds the batch-local consumption overlay to the
// durable cursor.
func (p *Pager) resetCursor() {
	p.cursorSeg, p.cursorEnt = 0, p.headSkip
}

// pinBlocked reports whether the entry's live interval [alloc, seq)
// contains a pinned seq — the pin still references the run's pages
// (REQ-reclaim-interval). alloc >= seq is the empty interval (a
// free-page re-listing), never blocked.
func pinBlocked(e rplEntry, pins []uint64) bool {
	if e.alloc >= e.seq {
		return false
	}
	for _, s := range pins {
		if e.alloc <= s && s < e.seq {
			return true
		}
	}
	return false
}

// rplBlockedBudget bounds the pin-blocked entries one batch relocates
// tailward: each costs a scan step plus a re-listed entry, so the
// budget caps both per-commit reclaim work and the re-list bytes a
// commit can add to its fresh RPL segment (budget x entry size —
// 512 x 28B = 14KB, under four 4K pages) while a long pin cycles its
// blocked set at checkpoint cadence. Exhausting it just stops the
// batch's pulls early; the remaining blocked entries stay listed at
// the cursor for later batches (FIFO preserved).
const rplBlockedBudget = 512

// pullFree pulls eligible entries from the chain cursor into the batch
// free pool until it holds a run of at least n pages or eligibility
// runs out. The anchor is the monotone stop: entries retired above it
// are never considered (identical to the no-pin floor rule, so the
// common case costs exactly what it always did). Under live pins each
// considered entry additionally passes the interval rule; a
// pin-blocked entry is moved to the blocked list — re-listed at the
// consuming commit with its alloc seq preserved — and the cursor
// advances, budget-bounded (REQ-reclaim-consume).
func (p *Pager) pullFree(n int) {
	for !p.poolHas(n) {
		if !p.pullOne() {
			return
		}
	}
}

// pullOne pulls the next eligible entry into the pool; false when
// eligibility, the budget, or the log runs out.
func (p *Pager) pullOne() bool {
	for {
		si, ei := p.cursorSeg, p.cursorEnt
		if si >= len(p.rpl) {
			return false
		}
		if ei >= len(p.rpl[si].entries) {
			p.cursorSeg, p.cursorEnt = si+1, 0
			continue
		}
		e := p.rpl[si].entries[ei]
		if !p.gateValid {
			p.gateAnchor, p.gatePins = p.reclaimGate()
			p.gateValid = true
		}
		anchor, pins := p.gateAnchor, p.gatePins
		if e.seq > anchor {
			return false
		}
		if pinBlocked(e, pins) {
			if p.blockedUsed >= rplBlockedBudget {
				return false
			}
			p.blockedUsed++
			p.blocked = append(p.blocked, e)
			p.cursorEnt++
			continue
		}
		p.freePool = append(p.freePool, freeRun{first: e.first, n: int(e.count)})
		p.cursorEnt++
		return true
	}
}

// poolHas reports whether the free pool holds a run of at least n
// consecutive pages.
func (p *Pager) poolHas(n int) bool {
	for _, r := range p.freePool {
		if r.n >= n {
			return true
		}
	}
	return false
}

// maintSegReserve is sized for the common per-commit segment
// appetite; composeRPL's segsUpper can exceed it under a co-batched
// huge retirement, in which case fresh growth above the released
// frontier simply forfeits that shrink (applyShrink's self-guard) and
// a later step retries — bounded, never unsafe. Shared with the
// release-feasibility probe: a release must clear this reserve.
const maintSegReserve = 8

// MaintTailFree reports whether the page just below the allocation
// frontier is reclaimable — pool-held already, or listed at or after
// the cursor under a floor-eligible seq. Floor eligibility here is
// deliberately conservative: reuse runs the interval rule, but a
// frontier release physically truncates, so it stays gated on the
// oldest pin — the simplest bound that keeps every pinned state's
// address space intact. A pin therefore defers releases (not reuse)
// until it goes. When it is not, the frontier
// is pinned by live content and no amount of log draining can produce
// a releasable tail: the caller skips the whole-log drain (a read
// scan here costs no pulls, no re-retirement, no segment churn). The
// scan walks the newest entries first — the tail page, if free at
// all, was freed recently.
func (p *Pager) MaintTailFree() bool {
	// The question doRelease answers: a release must clear the
	// segment reserve, so the top reserve+1 pages must ALL be
	// reclaimable — a lone free tip page (churn constantly frees one)
	// can never release and must not trigger the drain.
	const need = maintSegReserve + 1
	if p.highWater <= metaPages+need {
		return false
	}
	// One floor computation serves the whole probe (it drains the
	// snapshot list under its lock); still lazy — the common
	// pinned-tip case exits on the first page without ever needing it.
	floor, haveFloor := uint64(0), false
	getFloor := func() uint64 {
		if !haveFloor {
			floor, haveFloor = p.ReclaimFloor(), true
		}
		return floor
	}
	for tip := p.highWater - 1; tip >= p.highWater-need; tip-- {
		if !p.maintPageReclaimable(tip, getFloor) {
			return false
		}
	}
	return true
}

// maintPageReclaimable reports whether one page is pool-held or
// listed floor-eligible in the newest few segments.
func (p *Pager) maintPageReclaimable(tip node.PageID, getFloor func() uint64) bool {
	for _, r := range p.freePool {
		if tip >= r.first && tip < r.first+node.PageID(r.n) {
			return true
		}
	}

	// Bounded scan: a free tip was freed recently, so it lives in the
	// newest few segments if anywhere — scanning the whole log to
	// conclude "pinned" would itself cost O(log) per step (the
	// steady-churn regression's second face). Missing an OLD listing
	// of the tip is conservative: the periodic drain cadence still
	// bootstraps the migration.
	const tailScanSegs = 4
	stop := len(p.rpl) - tailScanSegs
	if stop < p.cursorSeg {
		stop = p.cursorSeg
	}
	for si := len(p.rpl) - 1; si >= stop && si >= 0; si-- {
		ents := p.rpl[si].entries
		lo := 0
		if si == p.cursorSeg {
			lo = p.cursorEnt
		}
		for ei := len(ents) - 1; ei >= lo; ei-- {
			e := ents[ei]
			if tip < e.first || tip >= e.first+node.PageID(e.count) {
				continue
			}
			return e.seq <= getFloor()
		}
	}
	return false
}

// MaintDrainLog pulls every floor-eligible entry into the free pool —
// the compaction step's pre-commit drain, so the release sees the
// whole reclaimable tail pool-resident. Unused runs re-enter the log
// as the commit's re-retired remainder (the FIFO cycling the release
// design leans on).
func (p *Pager) MaintDrainLog() {
	for p.pullOne() {
	}
}

// poolTake serves n contiguous pages from the LOWEST eligible run —
// a placement heuristic, not an invariant: address-ordered reuse
// drifts every rewrite (data, registry, log segments) toward the
// file's head, shortening compaction's path to a wholly free tail;
// correctness of the release rests on the pool-coverage check alone.
// (The FIFO rule of REQ-reclaim-consume orders log-entry consumption,
// not pool-side placement.) With a maintenance bound set, only each
// run's below-bound prefix is servable; the remainder stays pooled
// (release candidate or re-retired remainder — never handed out).
func (p *Pager) poolTake(n int) (node.PageID, bool) {
	// Ordinary demand serves lowest-first over EVERY run, packs
	// included: absorption of a packed residual IS its consumption,
	// and a class that deferred packs behind transient churn starved
	// absorption entirely (churn always supplies a preferred run).
	// Nibbles are harmless — prefix consumption leaves the remainder
	// contiguous and the ledger TRIMS rather than drops, so the
	// window is never re-chosen for re-packing. Defrag placement
	// (maintBestFit) picks the SMALLEST fitting run instead, with
	// ledger runs barred outright by maintClip.
	best, bestLen := -1, 0
	for i, r := range p.freePool {
		hi := r.first + node.PageID(r.n)
		// Belt for the frontier invariant: the pool must never serve
		// an id at or above highWater (a released straddler would
		// alias fresh growth — the enforced fix is doRelease's run
		// split; this clips defensively).
		if hi > p.highWater {
			hi = p.highWater
		}
		hi = p.maintClip(r.first, hi)
		if r.first >= hi || int(hi-r.first) < n {
			continue
		}
		if best < 0 {
			best, bestLen = i, int(hi-r.first)
			continue
		}
		if p.maintBestFit {
			if l := int(hi - r.first); l < bestLen || (l == bestLen && r.first < p.freePool[best].first) {
				best, bestLen = i, l
			}
		} else if r.first < p.freePool[best].first {
			best, bestLen = i, int(hi-r.first)
		}
	}
	if best < 0 {
		return 0, false
	}
	r := p.freePool[best]
	id := r.first
	// Normal demand consuming pages inside a packed window TRIMS its
	// ledger entry: the consumed range re-opens while the remainder
	// run — still contiguous — stays ledgered; only full consumption
	// re-opens the window to packing. (Defrag's own placement never
	// reaches here for a ledger window — maintClip bars it while
	// maintBestFit is set.) The inPacked guard keeps the common
	// no-overlap take at a binary search, no rebuild — this is the
	// hot allocation path the round-7 collapse lived on.
	if !p.maintBestFit && p.inPacked(id, id+node.PageID(n)) {
		p.strikePacked(id, id+node.PageID(n))
	}
	if r.n == n {
		p.freePool[best] = p.freePool[len(p.freePool)-1]
		p.freePool = p.freePool[:len(p.freePool)-1]
	} else {
		p.freePool[best].first += node.PageID(n)
		p.freePool[best].n -= n
	}
	return id, true
}

// poolReturn gives a run back to the pool (savepoint rollback of a
// reused allocation).
func (p *Pager) poolReturn(first node.PageID, n int) {
	p.freePool = append(p.freePool, freeRun{first: first, n: n})
}

// freeRun is a batch-local run of reusable pages pulled from the RPL.
type freeRun struct {
	first node.PageID
	n     int
}

// rplUpdate is the composed retired-page-log state a commit publishes:
// the meta fields and the in-memory chain to adopt on success.
type rplUpdate struct {
	head, tail uint64
	headSkip   uint32
	chain      []rplSeg
}

// evalAllocTracking flips the alloc-seq recording for the NEXT batch
// (REQ-reclaim-alloc-tracking): on while a LAGGING pin lives — one
// with seq below the anchor, the only kind the interval rule can
// unblock (hot read Views pin the newest published state, which no
// consumable entry's interval contains, so pure read load keeps the
// map empty). Committer-only, so the flag and map need no locks; the
// map clears when the last lagging pin is gone. Runs at compose end
// and invalidates the batch's gate memo rather than seeding the next
// one: this read is pre-publish, so a seeded memo would carry an
// anchor one commit low and miss releases, delaying every reuse by a
// full batch (four public-surface tests catch exactly that). The
// second scan it would have saved is O(live pins + 1) since the
// epoch list compacts interior entries.
func (p *Pager) evalAllocTracking() {
	p.gateValid = false
	anchor, pins := p.reclaimGate()
	lagging := false
	for _, s := range pins {
		if s < anchor {
			lagging = true
			break
		}
	}
	if lagging != p.trackAllocs {
		p.trackAllocs = lagging
		if !lagging {
			clear(p.allocSeqs)
		}
	}
}

// composeRPL builds the batch's retired-page-log update. Called by
// Commit before any page is written.
//
// The batch's full accounting happens here: pool pages not reallocated
// are re-retired under seq, fully consumed segments' pages are retired,
// and a replaced tail's page is retired — all listed in the new tail
// before the meta names it.
//
// Segment pages prefer the pool — a fresh-only rule would grow the
// file one page per retiring commit forever, since the segment churn
// itself can never be pool-served. The log-consumes-its-own-storage
// fixed point is broken by peeling candidates BEFORE the remainder is
// computed: the peel only removes pages from the remainder, and peeled
// pages that end up unused are re-retired like any other pulled page.
func (p *Pager) composeRPL(seq uint64) rplUpdate {
	defer p.evalAllocTracking()
	// Pull for the peel before freezing the consumption overlay: the
	// data path's demand-driven pulls leave nothing in the pool at
	// compose time, and fresh-only segments would grow the file one
	// page per retiring commit forever. Each round recomputes the
	// segment upper bound from the current cursor (a pull can consume
	// a whole segment, adding its page to the retire set) and pulls
	// until the pool can cover it or eligibility runs out; the bound
	// is monotone in the pulls, so the loop terminates with the log.
	carryMax := 0
	if p.cursorSeg < len(p.rpl) {
		carryMax = len(p.rpl[len(p.rpl)-1].entries)
	}
	segsUpper := 0
	for {
		consumedNow := min(p.cursorSeg, len(p.rpl))
		poolNow := 0
		for _, r := range p.freePool {
			poolNow += r.n
		}
		upper := len(p.retired) + consumedNow + poolNow + carryMax + len(p.blocked) + 1
		segsUpper = (upper + p.rplCap() - 1) / p.rplCap()
		if poolNow >= segsUpper {
			break
		}
		if !p.pullOne() {
			break // eligibility exhausted
		}
	}
	// Freeze the overlay: consumed segments (everything before the
	// cursor's segment) free their pages this commit.
	consumed := min(p.cursorSeg, len(p.rpl))
	chain := append([]rplSeg(nil), p.rpl[consumed:]...)
	skip := 0
	if p.cursorSeg < len(p.rpl) {
		skip = p.cursorEnt
	}
	retire := make([]node.PageID, 0, len(p.retired)+8)
	retire = append(retire, p.retired...)
	for i := 0; i < consumed; i++ {
		retire = append(retire, p.rpl[i].id)
	}
	poolPages := 0
	for _, r := range p.freePool {
		poolPages += r.n
	}
	if len(retire) == 0 && poolPages == 0 && len(p.blocked) == 0 {
		// Nothing retired, nothing to re-retire, nothing blocked to
		// re-list: the chain persists with only its cursor advanced.
		p.blockedUsed = 0
		if len(chain) == 0 {
			return rplUpdate{}
		}
		return rplUpdate{head: uint64(chain[0].id), tail: uint64(chain[len(chain)-1].id), headSkip: uint32(skip), chain: chain}
	}
	var peeled []node.PageID
	for len(peeled) < segsUpper {
		id, ok := p.poolTake(1)
		if !ok {
			break
		}
		peeled = append(peeled, id)
	}
	// Unallocated pool remainder: re-listed under this seq as FREE
	// pages — alloc == seq, the empty interval, since their reuse
	// safety was established when they were consumed.
	var freeIDs []node.PageID
	for _, r := range p.freePool {
		for i := 0; i < r.n; i++ {
			freeIDs = append(freeIDs, r.first+node.PageID(i))
		}
	}
	// Replace-or-seal the open tail. Replacing carries the tail's
	// unconsumed entries into the new tail and retires its page; the
	// margin reserves the tail's own retirement plus the worst-case
	// unused peel (each may add one run). Conservative sealing is
	// harmless; overflowing a segment is not.
	var carry []rplEntry
	var prev node.PageID
	mkBatch := func() []rplEntry {
		b := p.coalesceRetired(retire, seq)
		b = append(b, coalesceFree(freeIDs, seq)...)
		// Blocked entries re-list UNDER THE CONSUMING SEQ with their
		// original alloc preserved (REQ-reclaim-consume): the chain's
		// non-decreasing RetireSeq order is a decode invariant — an
		// entry carried forward under its old seq would quarantine
		// the segment at the next open.
		for _, be := range p.blocked {
			be.seq = seq
			b = append(b, be)
		}
		return b
	}
	batch := mkBatch()
	if len(chain) > 0 {
		last := chain[len(chain)-1]
		tailIsHead := len(chain) == 1
		rest := last.entries
		if tailIsHead {
			rest = rest[skip:]
		}
		if len(rest)+len(batch)+1+len(peeled) <= p.rplCap() {
			carry = rest
			prev = last.prev
			retire = append(retire, last.id)
			batch = mkBatch()
			chain = chain[:len(chain)-1]
			if tailIsHead {
				// The consumed prefix was dropped from the carry, so
				// the new tail starts unconsumed. Replacing a tail
				// BEHIND the head must leave the head's skip alone —
				// resetting it would resurrect consumed entries.
				skip = 0
			}
		} else {
			prev = last.id
		}
	}
	entries := append(append([]rplEntry(nil), carry...), batch...)
	// The blocked entries now live in the batch; the budget is the
	// next batch's. Listed pages' provenance lives in their entries
	// from here, so their tracking-map records go.
	p.blocked = p.blocked[:0]
	p.blockedUsed = 0
	for _, id := range retire {
		delete(p.allocSeqs, id)
	}
	// Emit segments — peeled pages as storage first, fresh past them;
	// all but the last are full and sealed at birth. Accounting is
	// exact by construction: every peeled page is either consumed as a
	// segment's storage (used) or converted back into re-retirement
	// entries covering it in full. Both moves are strictly monotone, so
	// the loop terminates; a fixed segment budget computed up front
	// cannot be made consistent with the peel it consumes (the coupled
	// equation oscillates at capacity boundaries).
	cap_ := p.rplCap()
	used := 0
	for {
		if len(entries) == 0 {
			if used >= len(peeled) {
				break
			}
			// Unused peel with no segment left to ride in: re-list it
			// as free pages and keep emitting.
			entries = append(entries, coalesceFree(peeled[used:], seq)...)
			peeled = peeled[:used]
			continue
		}
		n := min(len(entries), cap_)
		var id node.PageID
		var buf []byte
		if used < len(peeled) {
			id = peeled[used]
			used++
			// Commit-time segment storage: not a batch reuse for
			// Writable's purposes and not counted in ReusedPages
			// (which reports the batch's own allocations).
			buf = p.register(id, 1, false, nil)
		} else {
			id, buf = p.allocFresh(1)
		}
		// Segment pages are written like any dirty page but belong to
		// no tree — the write-attribution surface reports them so the
		// residual identity closes (they scale with churn, the very
		// thing per-tree attribution explains).
		p.rplPages.Add(1)
		if n == len(entries) && used < len(peeled) {
			// This segment drains the entries: fold the remaining
			// unused peel in now if it fits, rather than paying an
			// extra segment for it.
			if extra := coalesceFree(peeled[used:], seq); n+len(extra) <= cap_ {
				entries = append(entries, extra...)
				peeled = peeled[:used]
				n = len(entries)
			}
		}
		encodeRPLSeg(buf, prev, entries[:n])
		chain = append(chain, rplSeg{id: id, prev: prev, entries: append([]rplEntry(nil), entries[:n]...)})
		prev = id
		entries = entries[n:]
	}
	return rplUpdate{head: uint64(chain[0].id), tail: uint64(chain[len(chain)-1].id), headSkip: uint32(skip), chain: chain}
}

// adoptRPL installs the composed chain after a successful commit.
func (p *Pager) adoptRPL(u rplUpdate) {
	p.rpl = u.chain
	p.headSkip = int(u.headSkip)
	p.freePool = nil
	p.resetCursor()
}

// coalesce sorts ids, merges adjacent ones into runs, and stamps
// each run with the OLDEST member's alloc seq per allocOf — merging
// only ever widens an interval (REQ-reclaim-interval's safe
// direction).
func coalesce(ids []node.PageID, seq uint64, allocOf func(node.PageID) uint64) []rplEntry {
	if len(ids) == 0 {
		return nil
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var out []rplEntry
	first, count, alloc := ids[0], uint32(1), allocOf(ids[0])
	for _, id := range ids[1:] {
		if id == first+node.PageID(count) {
			if a := allocOf(id); a < alloc {
				alloc = a
			}
			count++
			continue
		}
		out = append(out, rplEntry{seq: seq, first: first, count: count, alloc: alloc})
		first, count, alloc = id, 1, allocOf(id)
	}
	return append(out, rplEntry{seq: seq, first: first, count: count, alloc: alloc})
}

// coalesceFree lists already-free ids re-listed by the consuming
// commit under alloc == seq — the empty interval: their reuse safety
// was already established (REQ-reclaim-consume).
func coalesceFree(ids []node.PageID, seq uint64) []rplEntry {
	return coalesce(ids, seq, func(node.PageID) uint64 { return seq })
}

// coalesceRetired lists freshly retired ids with each run's alloc
// seq drawn from the tracking map — 0 when a page is unknown, which
// only widens the interval (REQ-reclaim-log). The lookup is PURE:
// composeRPL may build the batch twice (tail replacement), so map
// entries are deleted once, after the final assembly — a destructive
// lookup here zeroed every alloc on the second pass.
func (p *Pager) coalesceRetired(ids []node.PageID, seq uint64) []rplEntry {
	return coalesce(ids, seq, func(id node.PageID) uint64 { return p.allocSeqs[id] })
}

// walkListed visits every chain entry at or after the cursor
// (fromSeg, fromEnt) — the one place the "listed at or after the
// cursor" rule is spelled out. sumListed walks from the durable
// cursor (headSkip); RPLReach from the batch overlay.
func (p *Pager) walkListed(fromSeg, fromEnt int, f func(rplEntry)) {
	for si := fromSeg; si < len(p.rpl); si++ {
		start := 0
		if si == fromSeg {
			start = fromEnt
		}
		for _, e := range p.rpl[si].entries[start:] {
			f(e)
		}
	}
}

// sumListed sums the chain's unconsumed listed pages from the DURABLE
// cursor — the log-backed reclaim backlog at a published state.
// Called only at publish points on the write path.
func (p *Pager) sumListed() uint64 {
	var n uint64
	p.walkListed(0, p.headSkip, func(e rplEntry) { n += uint64(e.count) })
	return n
}
