package pager

import (
	"cmp"
	"fmt"
	"slices"
	"sort"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/node"
)

// The retired-page log: the durable FIFO of retired page runs, chained
// tail-to-head between the meta slot's RPLTail and RPLHead. Sealed
// segments are immutable; the open tail is extended by copy-on-write
// replacement, so a torn tail write can only damage the segment the
// failed commit introduced, never the chain the fallback slot
// references. Consumption is FIFO from (RPLHead, RPLHeadSkip) save
// one exception — marker-recorded targeted takes
// (REQ-reclaim-targeted) — and every entry pulled by a batch is fully
// accounted at its commit: pages the batch did not reallocate are
// re-retired under the committing seq. The durable cursor stays two
// meta fields; the only consumed-state outside it rides the chain
// itself as CONSUMED markers, entries that name a targeted take's
// victim and list no pages of their own.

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
// (REQ-reclaim-interval). alloc 0 is the spec's conservative
// unknown; alloc == seq its established-safe empty interval — free
// pages re-listed by a consuming commit re-enter immediately
// eligible.
//
// count bit 31 is the CONSUMED-marker discriminator
// (REQ-reclaim-targeted): set, the entry is a marker recording a
// targeted take — seq is the CONSUMING commit's (chain order holds),
// first and the masked count name the target's run, and the alloc
// field carries the target's RETIRE seq, completing the identifying
// triple. A marker lists no pages; a marker-named entry is consumed.
// No ordinary entry can carry the bit: counts are built by coalesce
// over batch-held page ids (memory-bounded far below 2^31 — 8TB of
// pages at 4K) or come from decode, which validates the marker form.
type rplEntry struct {
	seq   uint64
	first node.UnitID
	count uint32
	alloc uint64
}

// rplMarkerBit discriminates CONSUMED markers in the count field. A
// real run of 2^31 pages is 8TB at 4K pages; the bit is reserved zero
// in ordinary entries (REQ-reclaim-log).
const rplMarkerBit uint32 = 1 << 31

// isMarker reports the CONSUMED-marker discriminator.
func (e rplEntry) isMarker() bool { return e.count&rplMarkerBit != 0 }

// runCount is the entry's page count with the discriminator masked
// off — for a marker, the TARGET's count.
func (e rplEntry) runCount() uint32 { return e.count &^ rplMarkerBit }

// markerKey is a consumed target's identity: the full (retire seq,
// first, count) triple, precisely so a rebirth of the same run at a
// later seq cannot collide (REQ-reclaim-targeted).
type markerKey struct {
	seq   uint64
	first node.UnitID
	count uint32
}

// key derives the suppression-set key. For a marker it names the
// TARGET (seq rides the alloc field); for an ordinary entry, itself.
func (e rplEntry) key() markerKey {
	if e.isMarker() {
		return markerKey{seq: e.alloc, first: e.first, count: e.runCount()}
	}
	return markerKey{seq: e.seq, first: e.first, count: e.count}
}

// consumedEntry is the marker-aware consumption test, in one place
// (REQ-reclaim-targeted): a marker lists no pages, and a marker-named
// entry — the batch's pending takes included — is consumed. No listed
// walk or consumption path treats either as listed. The isMarker arm
// is the spec's direct statement; it is also entailed by the set (a
// chain marker's key IS its target's key, and rebuild/drop keep key
// and marker together), so both arms answer identically for markers.
func (p *Pager) consumedEntry(e rplEntry) bool {
	if e.isMarker() {
		return true
	}
	// The empty-set fast path keeps the no-take steady state free of
	// per-entry map hashing — sumListed and the pull path walk every
	// listed entry per publish.
	if len(p.consumedMk) == 0 {
		return false
	}
	_, ok := p.consumedMk[e.key()]
	return ok
}

// rplSeg is one decoded chain segment. entries always holds the full
// on-disk array; the durable consumed prefix of the head segment lives
// in Pager.headSkip so cursor indexes stay absolute against the disk
// encoding.
type rplSeg struct {
	id      node.UnitID
	prev    node.UnitID
	entries []rplEntry
}

// rplCap is the entry capacity of one segment page.
func (p *Pager) rplCap() int {
	// Segments are a fixed 4 KiB run of units regardless of the unit
	// size: capacity is a durability-plane constant (REQ-reclaim-log).
	body := blockSize - rplHeaderSize
	if p.checksums {
		body -= 8
	}
	return body / rplEntrySize
}

// decodeRPLSeg parses a segment page. Malformed pages (wrong type,
// impossible count, out-of-order or zero-count entries) return an
// error: the caller quarantines.
func (p *Pager) decodeRPLSeg(id node.UnitID, b []byte) (rplSeg, error) {
	if b == nil {
		return rplSeg{}, fmt.Errorf("pager: rpl segment %d unreadable", id)
	}
	if b[0] != PageRPLSegment {
		return rplSeg{}, fmt.Errorf("pager: rpl segment %d has foreign type %#x", id, b[0])
	}
	if p.checksums {
		if xxh3.Hash(b[:blockSize-8]) != le.Uint64(b[blockSize-8:]) {
			return rplSeg{}, fmt.Errorf("%w: rpl segment %d", ErrPageDigest, id)
		}
	}
	cnt := int(le.Uint16(b[2:]))
	if cnt > p.rplCap() {
		return rplSeg{}, fmt.Errorf("pager: rpl segment %d count %d exceeds capacity", id, cnt)
	}
	s := rplSeg{id: id, prev: node.UnitID(le.Uint64(b[8:])), entries: make([]rplEntry, cnt)}
	off := rplHeaderSize
	var lastSeq uint64
	for i := 0; i < cnt; i++ {
		e := rplEntry{
			seq:   le.Uint64(b[off:]),
			first: node.UnitID(le.Uint64(b[off+8:])),
			count: le.Uint32(b[off+16:]),
			alloc: le.Uint64(b[off+20:]),
		}
		// Marker entries carry the target's retire seq in the alloc
		// field; a real take's target is durably listed by an EARLIER
		// commit, so target seq >= own seq is malformed. Ordinary
		// entries keep alloc <= seq (alloc == seq is the meaningful
		// empty interval, never rejected).
		if e.isMarker() {
			if e.runCount() == 0 || e.seq < lastSeq || e.alloc >= e.seq {
				return rplSeg{}, fmt.Errorf("pager: rpl segment %d marker %d malformed", id, i)
			}
		} else if e.count == 0 || e.seq < lastSeq || e.alloc > e.seq {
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
func encodeRPLSeg(buf []byte, prev node.UnitID, entries []rplEntry) {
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
	tail := node.UnitID(p.meta.RPLTail)
	if tail == 0 {
		p.rebuildSuppression()
		return
	}
	head := node.UnitID(p.meta.RPLHead)
	var chain []rplSeg // tail-first while walking
	seen := map[node.UnitID]bool{}
	id := tail
	for {
		if seen[id] {
			// A cycle is corruption; the chain past it is unreachable.
			p.quarantined.Add(1)
			break
		}
		seen[id] = true
		seg, err := p.decodeRPLSeg(id, p.Run(id, p.blockUnits()))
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
	p.rebuildSuppression()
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
// (REQ-reclaim-interval). alloc >= seq is the established-safe
// empty interval (a free-page re-listing), never blocked.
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
// the cursor for later batches (FIFO preserved). A mate pairing
// charges ONE budget unit but emits TWO entries (the blocked re-list
// plus its marker), so the worst-case re-list bytes are budget x
// 2 x entry size.
const rplBlockedBudget = 512

// pullResult is one pullOne outcome. The distinction pullEnd vs
// pullBudget is load-bearing (REQ-reclaim-targeted): a budget stop
// leaves reachable listed entries unexamined — targeting's whole
// domain — while the anchor stop and eligibility exhaustion leave
// nothing valid beyond (non-decreasing chain order puts every entry
// past an anchor stop above the anchor too).
type pullResult int

const (
	pulled     pullResult = iota
	pullEnd               // chain exhausted or anchor stop: nothing valid remains
	pullBudget            // blocked budget spent: reachable entries remain beyond
)

// pullFree pulls eligible entries from the chain cursor into the batch
// free pool until it holds a run of at least n pages or the pull stops;
// it reports whether the stop was the blocked-entry budget — the one
// stop that arms a targeted take (REQ-reclaim-targeted). The chase is
// deliberately UNBOUNDED in entries: at no-pin steady state its drain
// is also the free-space coalescer (pulled singles re-list sorted and
// adjacency merges) and the backlog's governor — a pull-count bound
// displaced both, and its replacement machinery dominated the no-pin
// per-batch profile (the measurement rides the landing commit). The anchor is the
// monotone stop: entries retired above it are never considered
// (identical to the no-pin floor rule, so the common case costs
// exactly what it always did). Under live pins each considered entry
// additionally passes the interval rule; a pin-blocked entry is moved
// to the blocked list — re-listed at the consuming commit with its
// alloc seq preserved — and the cursor advances, budget-bounded
// (REQ-reclaim-consume).
func (p *Pager) pullFree(n int) bool {
	for !p.poolHas(n) {
		switch p.pullOne() {
		case pulled:
		case pullBudget:
			return true
		default:
			return false
		}
	}
	return false
}

// pullOne pulls the next eligible entry into the pool; pullEnd when
// eligibility or the log runs out, pullBudget when the blocked budget
// stops it with reachable entries still listed beyond.
func (p *Pager) pullOne() pullResult {

	for {
		si, ei := p.cursorSeg, p.cursorEnt
		if si >= len(p.rpl) {
			return pullEnd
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
			return pullEnd
		}
		// The marker test precedes the interval test
		// (REQ-reclaim-targeted): a marker lists no pages and a
		// marker-named entry is already consumed — the cursor advances
		// past both, pooling nothing and charging no blocked budget.
		if p.consumedEntry(e) {
			p.cursorEnt++
			continue
		}
		if pinBlocked(e, pins) {
			if p.blockedUsed >= rplBlockedBudget {
				return pullBudget
			}
			p.blockedUsed++
			p.blocked = append(p.blocked, e)
			p.cursorEnt++
			continue
		}
		p.poolAdd(e.first, int(e.count))
		p.cursorEnt++
		return pulled
	}
}

// poolHas reports whether the free pool holds a SERVABLE run of at
// least n consecutive pages — judged by the same frontier clamp and
// servable-subrange walk poolTake serves through (a raw-length answer
// let the chase stop on a run the take then refused). The max-run
// guard — shared with poolTake — makes chase MISSES O(1) against
// the pool AS LAST NORMALIZED: appends and merges grow the tracked
// maximum and serving never shrinks it, but adjacency assembled by
// un-normalized appends is invisible to it until the next merge —
// so a fast-path miss can over-pull, bounded by poolNormEvery
// appends before the forced normalization below surfaces the
// contiguity and stops the chase.
// The two guards' staleness exposure differs: the judge's cadence-
// gated norm tolerates the bounded over-pull above, while the take
// norms on ANY lost order and guards only AFTER — a take-side
// refusal is exact, never stale-low.
func (p *Pager) poolHas(n int) bool {
	// Amortized normalization: every poolNormEvery appends the pool
	// sorts and MERGES, so in-pool coalescing can assemble the run a
	// chase is pulling toward and raise poolMaxRun to stop it.
	if p.poolDirtyN >= poolNormEvery {
		p.poolNorm()
	}
	if n > p.poolMaxRun {
		// Conservative-high: appends and merges grow it, serving
		// never shrinks it — a certain miss, O(1).
		return false
	}
	// Exact servability needs no order: scan whatever shape the pool
	// is in, judging each run by the same servable-subrange walk the
	// take places through (a run may START inside an interior bar and
	// still serve its unbarred tail — prefix-only clipping annihilated
	// exactly the space merging manufactures across a bar's edge).
	for _, r := range p.poolRuns() {
		if r.n < n {
			continue
		}
		hi := r.first + node.UnitID(r.n)
		if hi > p.highWater {
			hi = p.highWater
		}
		if _, fitLen := p.servableFit(r.first, hi, n, false); fitLen > 0 {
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

// segReserveUnits is the reserve in units: maintSegReserve SEGMENTS,
// each a whole 4 KiB run — the denomination REQ-reclaim-log pins, so
// a finer unit cannot silently shrink the reserve.
func (p *Pager) segReserveUnits() node.UnitID {
	return node.UnitID(maintSegReserve * p.blockUnits())
}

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
	need := p.segReserveUnits() + node.UnitID(p.blockUnits())
	if p.highWater <= p.metaUnits()+need {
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
// listed floor-eligible in the newest few segments. A mate-paired
// page is suppressed AND unpooled between pairMates and adoption;
// that window lives entirely inside Commit, which is what keeps this
// walk (running outside the commit path) exact.
func (p *Pager) maintPageReclaimable(tip node.UnitID, getFloor func() uint64) bool {
	for _, r := range p.poolRuns() {
		if r.n > 0 && tip >= r.first && tip < r.first+node.UnitID(r.n) {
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
			// A consumed entry's prefix may be reallocated, so
			// reporting it reclaimable would green-light a release over
			// live pages (REQ-reclaim-targeted). Skipping it is exact,
			// not conservative: conservation lists a page at most once
			// among unconsumed entries, so any surviving containing
			// entry is THE listing.
			if p.consumedEntry(e) {
				continue
			}
			if tip < e.first || tip >= e.first+node.UnitID(e.count) {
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
	for p.pullOne() == pulled {
	}
}

// targetedTake serves a multi-page contiguity miss whose chase ended
// at the blocked-entry budget by consuming one listed entry of at
// least n pages from the region the chase could not reach — one pass
// over [cursor, end), the lowest-first sufficient valid candidate
// (REQ-reclaim-targeted). walkListed applies the suppression set, so
// selection and validation are one act against the live chain: no
// index, no staleness. Validity per candidate: unsuppressed (the
// walk), big enough, the demand placeable in some servable subrange
// under the bars binding THIS allocation — the same walk poolTake
// places through, so a caller whose placement is exempt from a
// circuit's bar is exempt here too — and interval-eligible exactly as
// any reuse. The take pools the entry WHOLE — the demand is
// served by the ordinary poolTake, the remainder re-lists at compose
// as an established-safe free run, exactly REQ-reclaim-consume's
// full accounting — and suppression is immediate for the batch: the
// pending key joins the set every listed-page walk consults, and
// composeRPL persists it as a durable CONSUMED marker among the
// commit's own entries. Lowest-first is ordinary demand's order; an
// order deferring packs behind other sufficient candidates would
// starve their absorption (REQ-maint-defrag).
// scanCand is one cached targeted candidate: a chain position — the
// chain is immutable within a batch, only the cursor moves — plus the
// entry. Every take re-judges validity against live batch state; the
// cache only spares the walk.
type scanCand struct {
	si, ei int
	ent    rplEntry
}

func (p *Pager) targetedTake(n int) bool {
	if n <= 1 {
		return false
	}
	if !p.gateValid {
		p.gateAnchor, p.gatePins = p.reclaimGate()
		p.gateValid = true
	}
	// The memoized pass stands in for the walk: one region scan per
	// batch collects every candidate, and each miss consumes from the
	// cache — the domain only shrinks within a batch (suppression,
	// cursor advance), so a cached pass stays complete until an event
	// that can grow it invalidates the cache (publish, abort,
	// rollback, a bar change).
	if !p.scanValid {
		p.buildScanCands()
	}
	for i, c := range p.scanCands {
		if int(c.ent.count) < n {
			continue
		}
		// Passed by the cursor since caching means pooled or blocked
		// — no longer listed at or after the cursor. Within an armed
		// batch the frozen blocked wall keeps eligible candidates out
		// of the cursor's reach, so this is defense in depth, not the
		// primary guard.
		if c.si < p.cursorSeg || (c.si == p.cursorSeg && c.ei < p.cursorEnt) {
			continue
		}
		if p.consumedEntry(c.ent) {
			continue
		}
		if c.ent.seq > p.gateAnchor || pinBlocked(c.ent, p.gatePins) {
			continue
		}
		hi := c.ent.first + node.UnitID(c.ent.count)
		if hi > p.highWater {
			hi = p.highWater
		}
		// The shared servable-subrange walk, so the judge and the
		// placer agree: a candidate whose fitting subrange sits past
		// an interior bar must be accepted — judging only the first
		// subrange refused targets poolTake would place, growing the
		// frontier past an eligible listed entry.
		if _, fitLen := p.servableFit(c.ent.first, hi, n, false); fitLen == 0 {
			continue
		}
		best := c.ent
		p.scanCands = append(p.scanCands[:i], p.scanCands[i+1:]...)
		p.poolAdd(best.first, int(best.count))
		k := best.key()
		p.consumedMk[k] = struct{}{}
		p.pendingMk = append(p.pendingMk, k)
		return true
	}
	return false
}

// buildScanCands is the at-most-one pass per miss the contract
// allows, amortized to one per batch: every unsuppressed, eligible
// multi-page entry at or after the cursor, sorted lowest-first
// (ordinary demand's order — REQ-maint-defrag forbids deferring
// packs). Placeability is deliberately NOT baked in: bars are
// caller-scoped and bar changes invalidate the cache, so each take
// judges its own bars.
func (p *Pager) buildScanCands() {
	p.scanCands = p.scanCands[:0]
	for si := p.cursorSeg; si < len(p.rpl); si++ {
		start := 0
		if si == p.cursorSeg {
			start = p.cursorEnt
		}
		for ei := start; ei < len(p.rpl[si].entries); ei++ {
			e := p.rpl[si].entries[ei]
			if e.isMarker() || e.count < 2 {
				continue
			}
			if p.consumedEntry(e) {
				continue
			}
			if e.seq > p.gateAnchor || pinBlocked(e, p.gatePins) {
				continue
			}
			p.scanCands = append(p.scanCands, scanCand{si: si, ei: ei, ent: e})
		}
	}
	sort.Slice(p.scanCands, func(i, j int) bool { return p.scanCands[i].ent.first < p.scanCands[j].ent.first })
	p.scanValid = true
}

// rebuildSuppression derives the marker suppression set from the
// chain — at open, after every quarantine truncation. Recovery walks
// tail-to-head, so markers are met before their targets and one pass
// over the finished chain builds the exact set; a dangling marker
// (its target quarantined away) is inert.
func (p *Pager) rebuildSuppression() {
	p.consumedMk = map[markerKey]struct{}{}
	p.pendingMk = nil
	p.scanValid = false
	for _, seg := range p.rpl {
		for _, e := range seg.entries {
			if e.isMarker() {
				p.consumedMk[e.key()] = struct{}{}
			}
		}
	}
}

// poolTake serves n contiguous pages from the LOWEST eligible run —
// a placement heuristic, not an invariant: address-ordered reuse
// drifts every rewrite (data, registry, log segments) toward the
// file's head, shortening compaction's path to a wholly free tail;
// correctness of the release rests on the pool-coverage check alone.
// (The FIFO rule of REQ-reclaim-consume orders log-entry consumption,
// not pool-side placement.) With bars set, only each run's servable
// subranges are placeable; the barred remainder stays pooled (release
// candidate or re-retired remainder — never handed out).
func (p *Pager) poolTake(n int) (node.UnitID, bool) {
	// Ordinary demand serves lowest-first over EVERY run, packs
	// included: absorption of a packed residual IS its consumption,
	// and a class that deferred packs behind transient churn starved
	// absorption entirely (churn always supplies a preferred run).
	// Nibbles are harmless — prefix consumption leaves the remainder
	// contiguous and the ledger TRIMS rather than drops, so the
	// window is never re-chosen for re-packing. Over the NORMALIZED
	// pool (sorted, coalesced) lowest-first is the first servable
	// run in address order — an early-exit scan whose front-biased
	// consumption keeps the common repeat-take O(1). Defrag
	// placement (maintBestFit) picks the SMALLEST fitting subrange
	// instead (REQ-maint-defrag pins the preservation), with ledger
	// runs excluded by the servable model — that path keeps the full
	// scan.
	//
	// Serving needs SORTEDNESS, not the full canonical form: the
	// serve paths below shrink runs in place (order-preserving), so
	// renormalizing per take would re-run the O(pool) pass this
	// structure exists to kill — normalize only when order was
	// actually lost (an append since the last pass) or interior
	// tombstones have accumulated to the skip-cost bound. Sorted
	// implies merged: only appends break order, every pass merges,
	// and in-place shrinks cannot create adjacency.
	if !p.poolSorted || p.poolDeadN >= poolNormEvery {
		p.poolNorm()
	}
	if n > p.poolMaxRun {
		// The same conservative-high pre-check poolHas keeps
		// (appends and merges grow poolMaxRun, serving never shrinks
		// it): a certain miss answers O(1) instead of a full skip
		// walk — after the norm, so coalescing can first raise the
		// bound.
		return 0, false
	}
	best, bestLen := -1, 0
	var bestStart node.UnitID
	for i := p.poolLo; i < len(p.freePool); i++ {
		r := p.freePool[i]
		if r.n < n {
			continue // cheaper than the clip: servable never exceeds raw
		}
		hi := r.first + node.UnitID(r.n)
		// Belt for the frontier invariant: the pool must never serve
		// an id at or above highWater (a released straddler would
		// alias fresh growth — the enforced fix is doRelease's run
		// split; this clips defensively).
		if hi > p.highWater {
			hi = p.highWater
		}
		// The shared servable-subrange walk (skipping later subranges
		// made poolHas/maintWindow claim space the take refused,
		// stalling the chase with eligible entries still listed): the
		// ordinary path takes the first fitting subrange in address
		// order; best-fit takes the smallest fitting one.
		start, fitLen := p.servableFit(r.first, hi, n, p.maintBestFit)
		if fitLen == 0 {
			continue
		}
		if !p.maintBestFit {
			// Sorted order: the first fitting subrange IS the lowest.
			best, bestStart = i, start
			break
		}
		if best < 0 || fitLen < bestLen {
			best, bestLen, bestStart = i, fitLen, start
		}
	}
	if best < 0 {
		return 0, false
	}
	id := bestStart
	// Normal demand consuming pages inside a packed window TRIMS its
	// ledger entry: the consumed range re-opens while the remainder
	// run — still contiguous — stays ledgered; only full consumption
	// re-opens the window to packing. (Defrag's own placement never
	// reaches here for a ledger window — the servable model excludes
	// packed ranges while maintBestFit is set.) The inPacked guard keeps the common
	// no-overlap take at a binary search, no rebuild.
	if !p.maintBestFit && p.inPacked(id, id+node.UnitID(n)) {
		p.strikePacked(id, id+node.UnitID(n))
	}
	// Serve [id, id+n) out of the run, invariant-preservingly: every
	// path but the rare three-way split edits the run in place, which
	// keeps the pool sorted (the remainder stays inside the run's old
	// bounds, and shrinking cannot create adjacency) — so the next
	// take skips renormalization entirely.
	r := p.freePool[best]
	headLen := int(id - r.first)
	tailLen := r.n - headLen - n
	switch {
	case headLen == 0 && tailLen > 0:
		// Front-biased common case: the tail remainder replaces the
		// run in place.
		p.freePool[best] = freeRun{first: id + node.UnitID(n), n: tailLen}
	case headLen == 0:
		// Full consumption: a tombstone. At the consumed head it
		// compacts by advancing poolLo; interior it is counted so the
		// tombstone-skip cost stays bounded (poolNormEvery) and the
		// canonical-form consumers (doRelease's backwards tail walk
		// reads a tombstone as a false gap) force the full pass.
		p.freePool[best].n = 0
		if best == p.poolLo {
			for p.poolLo < len(p.freePool) && p.freePool[p.poolLo].n == 0 {
				p.poolLo++
			}
		} else {
			p.poolDeadN++
		}
	case tailLen == 0:
		// Servable subrange ends the run (frontier clamp or run end):
		// the barred head stays pooled, shrunk in place.
		p.freePool[best].n = headLen
	default:
		// Three-way split (interior bar or best-fit mid-run): head
		// shrinks in place; the tail re-pools and re-sorts at the
		// next normalization.
		p.freePool[best].n = headLen
		p.poolAdd(id+node.UnitID(n), tailLen)
	}
	return id, true
}

// poolReturn gives a run back to the pool (savepoint rollback of a
// reused allocation).
func (p *Pager) poolReturn(first node.UnitID, n int) {
	p.poolAdd(first, n)
}

// poolNormEvery bounds how many appends the pool may accumulate
// before a potential-hit probe forces normalization: chases pull
// adjacency one entry at a time, and only a normalization's merge
// can raise poolMaxRun to stop them — every K appends the sort+merge
// runs, amortizing to O(log) per pulled entry.
const poolNormEvery = 64

// poolAdd appends a run to the batch free pool, deferring order and
// coalescing to the next normalization. poolMaxRun grows here (and
// at merges) and never shrinks on serve: conservative-high, so the
// max-run guards (poolHas's and poolTake's alike) can only
// under-skip, never miss a servable run.
func (p *Pager) poolAdd(first node.UnitID, n int) {
	p.freePool = append(p.freePool, freeRun{first: first, n: n})
	p.poolSorted = false
	p.poolDirtyN++
	if n > p.poolMaxRun {
		p.poolMaxRun = n
	}
}

// poolNorm establishes the pool's canonical form — the full invariant
// the canonical-form consumers (savepoint capture, doRelease's
// backwards tail walk, region drains) rely on; the serving scans need
// only its sortedness:
// runs sorted by first, adjacent runs MERGED (in-pool coalescing —
// contiguity becomes servable the moment it is pooled, not at
// re-list), zero-length tombstones dropped, the consumed head
// compacted away, and poolMaxRun exact. Pooled runs all cleared the
// interval gate at pull time, so merging eligible neighbours frees
// nothing new; identity and count are preserved run for run.
func (p *Pager) poolNorm() {
	if p.poolSorted && p.poolLo == 0 && p.poolDeadN == 0 {
		return
	}
	live := p.freePool[:0]
	for _, r := range p.freePool[p.poolLo:] {
		if r.n > 0 {
			live = append(live, r)
		}
	}
	p.freePool = live
	p.poolLo = 0
	if !p.poolSorted {
		slices.SortFunc(p.freePool, func(a, b freeRun) int { return cmp.Compare(a.first, b.first) })
	}
	merged := p.freePool[:0]
	maxRun := 0
	for _, r := range p.freePool {
		if k := len(merged) - 1; k >= 0 && merged[k].first+node.UnitID(merged[k].n) == r.first {
			merged[k].n += r.n
			if merged[k].n > maxRun {
				maxRun = merged[k].n
			}
			continue
		}
		merged = append(merged, r)
		if r.n > maxRun {
			maxRun = r.n
		}
	}
	p.freePool = merged
	p.poolMaxRun = maxRun
	p.poolDirtyN = 0
	p.poolDeadN = 0
	p.poolSorted = true
}

// poolRuns is the live pool for walkers: at or past the consumed
// head, zero-length tombstones skipped by the callers.
func (p *Pager) poolRuns() []freeRun { return p.freePool[p.poolLo:] }

// poolExcise removes every pool-held page inside [lo, hi), splitting
// straddling runs — the parts outside stay pooled; removed, if
// non-nil, receives each removed subrange. The ONE range-cut over the
// pool (frontier release, region drain): the rebuild walks from the
// consumed head (equivalent to walking from 0 — everything below
// poolLo is zero-length by construction), drops tombstones, and
// resets poolLo and poolDeadN — the reset pair is exact only because
// the zero-length guard drops every tombstone, and it forecloses the
// live-run-below-a-stale-consumed-head conservation leak a
// hand-rolled rebuild once had. Order is
// preserved run for run and removal cannot create adjacency, so
// sortedness — and with it sorted⇒merged — survives; poolMaxRun stays
// conservative-high.
func (p *Pager) poolExcise(lo, hi node.UnitID, removed func(first node.UnitID, n int)) {
	// A fresh slice, not an in-place filter: a run straddling BOTH
	// ends splits into two kept parts — one input, two outputs — and
	// an in-place filter would overwrite the next unread element
	// (dropping a run leaks its pages; keeping one twice aliases them
	// to two future allocations).
	kept := make([]freeRun, 0, len(p.freePool)-p.poolLo+1)
	for _, r := range p.freePool[p.poolLo:] {
		if r.n == 0 {
			continue
		}
		rHi := r.first + node.UnitID(r.n)
		if rHi <= lo || r.first >= hi {
			kept = append(kept, r)
			continue
		}
		if r.first < lo {
			kept = append(kept, freeRun{first: r.first, n: int(lo - r.first)})
		}
		if removed != nil {
			s := max(r.first, lo)
			removed(s, int(min(rHi, hi)-s))
		}
		if rHi > hi {
			kept = append(kept, freeRun{first: hi, n: int(rHi - hi)})
		}
	}
	p.freePool = kept
	p.poolLo, p.poolDeadN = 0, 0
}

// poolNormed normalizes and returns the whole pool — the savepoint
// capture, so a restore re-establishes the invariant by copy.
func (p *Pager) poolNormed() []freeRun {
	p.poolNorm()
	return p.freePool
}

// poolReset empties the pool and its invariant metadata — batch
// adoption, abort, and test resets share it (hand-spelled variants
// of this once diverged).
func (p *Pager) poolReset() {
	p.freePool = nil
	p.poolLo, p.poolSorted, p.poolDirtyN, p.poolDeadN, p.poolMaxRun = 0, true, 0, 0, 0
}

// freeRun is a batch-local run of reusable pages pulled from the RPL.
type freeRun struct {
	first node.UnitID
	n     int
}

// rplUpdate is the composed retired-page-log state a commit publishes:
// the meta fields, the in-memory chain to adopt on success, and the
// marker keys whose segments the commit consumed — their suppression
// entries leave the set at adoption, never during compose (a failed
// commit recomposes or aborts against unchanged state).
type rplUpdate struct {
	head, tail uint64
	headSkip   uint32
	chain      []rplSeg
	dropMk     []markerKey
}

// evalAllocTracking flips the alloc-seq recording for the NEXT batch
// (REQ-reclaim-alloc-tracking): on while a LAGGING pin lives — one
// with seq below the anchor, the only kind the interval rule can
// unblock (hot read Views pin the newest published state, which no
// consumable entry's interval contains, so pure read load keeps the
// map empty). The FLIP is committer-only and unlocked: workers read
// the flag and write the map only between the leader's spawn and its
// Fold (allocMu-serialized among themselves, joined before this
// runs), so the flip and clear never overlap them; the map clears
// when the last lagging pin is gone. Runs at compose end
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
			// The false-going transition IS the last lagging pin's
			// release — a lagging pin can never stop lagging while it
			// lives (the anchor only advances, its seq is fixed) — and
			// it is the maintenance loop's acceleration edge
			// (REQ-maint-loop): sticky until the loop consumes it.
			p.laggingReleased = true
		}
	}
}

// TakeLaggingReleased reports and clears the lagging-pin-release
// latch. Committer-confined like the tracking state it derives from:
// call only inside the write path (the loop's step closures).
func (p *Pager) TakeLaggingReleased() bool {
	v := p.laggingReleased
	p.laggingReleased = false
	return v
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
// pairMates closes the sub-block coalescing phase gap: a pooled
// fragment whose block is completable only by units listed elsewhere
// in the chain never meets them by FIFO luck — the two re-list into
// alternating commits forever (the measured starvation:
// BenchmarkUnitChurn frag arms). Pairing marker-consumes the listed
// mate (REQ-reclaim-targeted's mid-chain consumption) and moves it to
// the blocked re-list (REQ-reclaim-consume's interval-preserving
// form: original AllocSeq, the consuming seq), so the pair lands in
// ONE tail segment — and stays co-segmented every commit after (the
// fragment re-lists as pool remainder, the mate re-cycles blocked
// through relistBlocked, whose established-safe carve-out keeps an
// empty interval empty across the cycle)
// until the first chase that finds both eligible pools and merges
// them into a servable whole block. Each pairing charges the blocked
// budget exactly as a blocked-entry relocation.
// relistBlocked is the blocked-form re-list transform: the entry
// re-lists under the consuming commit's seq with its original alloc
// preserved (REQ-reclaim-consume — the interval survives the cycle),
// EXCEPT an established-safe entry (alloc >= seq, the empty
// interval), which re-lists empty: freezing its alloc while the seq
// advances would fabricate a widening interval on pages a committed
// state already established as free, and any later pin would wrongly
// block them (REQ-reclaim-interval's empty-interval doctrine). The
// exception is reachable only through mate pairing — pin-blocked
// entries always carry alloc < seq.
func relistBlocked(e rplEntry, seq uint64) rplEntry {
	if e.alloc >= e.seq {
		e.alloc = seq
	}
	e.seq = seq
	return e
}

func (p *Pager) pairMates() {
	bu := node.UnitID(p.blockUnits())
	if bu == 1 {
		return
	}
	// Normalize first: un-merged adjacent appends would read as
	// fragment edges wanting units that are already pooled — each a
	// full chain scan that can never hit (pooled pages sit behind
	// the cursor).
	p.poolNorm()
	// wanted: the block-completing unit adjacent to each fragment
	// edge that stops short of its block boundary.
	var wanted []node.UnitID
	for _, r := range p.poolRuns() {
		if r.n == 0 {
			continue
		}
		if r.first%bu != 0 {
			wanted = append(wanted, r.first-1)
		}
		if end := r.first + node.UnitID(r.n); end%bu != 0 {
			wanted = append(wanted, end)
		}
	}
	if len(wanted) == 0 {
		return
	}
	for si := p.cursorSeg; si < len(p.rpl) && p.blockedUsed < rplBlockedBudget; si++ {
		start := 0
		if si == p.cursorSeg {
			start = p.cursorEnt
		}
		for ei := start; ei < len(p.rpl[si].entries) && p.blockedUsed < rplBlockedBudget; ei++ {
			e := p.rpl[si].entries[ei]
			if e.isMarker() || p.consumedEntry(e) {
				continue
			}
			hit := false
			for _, w := range wanted {
				if w >= e.first && w < e.first+node.UnitID(e.count) {
					hit = true
					break
				}
			}
			if !hit {
				continue
			}
			k := e.key()
			p.consumedMk[k] = struct{}{}
			p.pendingMk = append(p.pendingMk, k)
			p.blocked = append(p.blocked, e)
			p.blockedUsed++
		}
	}
}

func (p *Pager) composeRPL(seq uint64) rplUpdate {
	defer p.evalAllocTracking()
	p.pairMates()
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
		for _, r := range p.poolRuns() {
			poolNow += r.n
		}
		upper := len(p.retired) + consumedNow + poolNow + carryMax + len(p.blocked) + len(p.pendingMk) + 1
		segsUpper = (upper + p.rplCap() - 1) / p.rplCap()
		if poolNow >= segsUpper*p.blockUnits() && p.poolHas(p.blockUnits()) {
			// Segments are whole 4 KiB runs: the peel needs blockUnits
			// pool units per segment (REQ-reclaim-log's reserve is
			// denominated in SEGMENTS, never bare units) — and below
			// the block the raw count alone can be all fragments, so
			// the break additionally demands a SERVABLE block (at
			// unit == block every pooled unit is one; identity).
			break
		}
		if p.pullOne() != pulled {
			break // eligibility, or the blocked budget, exhausted
		}
	}
	// Freeze the overlay: consumed segments (everything before the
	// cursor's segment) free their pages this commit. Their markers
	// die with them — the drop-at-cursor is sound because chain order
	// puts every marker after its target, so the cursor has always
	// passed the target first (REQ-reclaim-targeted).
	consumed := min(p.cursorSeg, len(p.rpl))
	var dropMk []markerKey
	for i := 0; i < consumed; i++ {
		for _, e := range p.rpl[i].entries {
			if e.isMarker() {
				dropMk = append(dropMk, e.key())
			}
		}
	}
	chain := append([]rplSeg(nil), p.rpl[consumed:]...)
	skip := 0
	if p.cursorSeg < len(p.rpl) {
		skip = p.cursorEnt
	}
	retire := make([]node.UnitID, 0, len(p.retired)+8)
	retire = append(retire, p.retired...)
	for i := 0; i < consumed; i++ {
		for u := 0; u < p.blockUnits(); u++ {
			retire = append(retire, p.rpl[i].id+node.UnitID(u))
		}
	}
	poolPages := 0
	for _, r := range p.poolRuns() {
		poolPages += r.n
	}
	if len(retire) == 0 && poolPages == 0 && len(p.blocked) == 0 && len(p.pendingMk) == 0 {
		// Nothing retired, nothing to re-retire, nothing blocked to
		// re-list, no takes to mark: the chain persists with only its
		// cursor advanced.
		p.blockedUsed = 0
		if len(chain) == 0 {
			return rplUpdate{}
		}
		return rplUpdate{head: uint64(chain[0].id), tail: uint64(chain[len(chain)-1].id), headSkip: uint32(skip), chain: chain}
	}
	var peeled []node.UnitID
	for len(peeled) < segsUpper {
		id, ok := p.poolTake(p.blockUnits())
		if !ok {
			break
		}
		peeled = append(peeled, id)
	}
	// Unallocated pool remainder: re-listed under this seq as FREE
	// pages — the established-safe empty interval.
	var freeIDs []node.UnitID
	for _, r := range p.poolRuns() {
		for i := 0; i < r.n; i++ {
			freeIDs = append(freeIDs, r.first+node.UnitID(i))
		}
	}
	// Replace-or-seal the open tail. Replacing carries the tail's
	// unconsumed entries into the new tail and retires its page; the
	// margin reserves the tail's own retirement plus the worst-case
	// unused peel (each may add one run). Conservative sealing is
	// harmless; overflowing a segment is not.
	var carry []rplEntry
	var prev node.UnitID
	mkBatch := func() []rplEntry {
		b := p.coalesceRetired(retire, seq)
		b = append(b, coalesceFree(freeIDs, seq)...)
		for _, be := range p.blocked {
			b = append(b, relistBlocked(be, seq))
		}
		// The batch's targeted takes persist as CONSUMED markers among
		// the commit's own entries (REQ-reclaim-targeted): the
		// consuming seq keeps chain order, the target's retire seq
		// rides the alloc field, and the discriminator bit rides the
		// count. pendingMk is read, not consumed — adoption promotes
		// it, abort retracts it.
		for _, k := range p.pendingMk {
			b = append(b, rplEntry{seq: seq, first: k.first, count: k.count | rplMarkerBit, alloc: k.seq})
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
			for u := 0; u < p.blockUnits(); u++ {
				retire = append(retire, last.id+node.UnitID(u))
			}
			// The replaced head's consumed prefix leaves the chain with
			// this replacement; its markers die with it (their targets
			// were always passed first — the drop-at-cursor argument),
			// so their keys leave the suppression set at adoption.
			if tailIsHead {
				for _, e := range last.entries[:skip] {
					if e.isMarker() {
						dropMk = append(dropMk, e.key())
					}
				}
			}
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
		var id node.UnitID
		var buf []byte
		if used < len(peeled) {
			id = peeled[used]
			used++
			// Commit-time segment storage: not a batch reuse for
			// Writable's purposes and not counted in ReusedUnits
			// (which reports the batch's own allocations).
			buf = p.register(id, p.blockUnits(), 1, false, nil)
		} else {
			id, buf = p.allocFresh(p.blockUnits())
		}
		// The segment's digest trails the whole 4 KiB run; commit's
		// per-unit stamping must not touch it (exempt), and the bytes
		// are final here — stamp in place once encoded below.
		for i := 0; i < p.blockUnits(); i++ {
			p.exempt[id+node.UnitID(i)] = struct{}{}
		}
		// Segment pages are written like any dirty page but belong to
		// no tree — the write-attribution surface reports them so the
		// residual identity closes (they scale with churn, the very
		// thing per-tree attribution explains).
		p.rplUnits.Add(uint64(p.blockUnits()))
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
		if p.checksums {
			le.PutUint64(buf[blockSize-8:], xxh3.Hash(buf[:blockSize-8]))
		}
		chain = append(chain, rplSeg{id: id, prev: prev, entries: append([]rplEntry(nil), entries[:n]...)})
		prev = id
		entries = entries[n:]
	}
	return rplUpdate{head: uint64(chain[0].id), tail: uint64(chain[len(chain)-1].id), headSkip: uint32(skip), chain: chain, dropMk: dropMk}
}

// adoptRPL installs the composed chain after a successful commit. The
// batch's pending takes promote — their markers are durable in the
// adopted chain, so the keys simply stay in the suppression set —
// consumed segments' marker keys leave it, and the memoized
// targeted pass is invalidated against the new chain.
func (p *Pager) adoptRPL(u rplUpdate) {
	p.rpl = u.chain
	p.headSkip = int(u.headSkip)
	p.poolReset()
	for _, k := range u.dropMk {
		delete(p.consumedMk, k)
	}
	p.pendingMk = p.pendingMk[:0]
	p.scanValid = false
	p.resetCursor()
}

// coalesce sorts ids, merges adjacent ones into runs, and stamps
// each run with the OLDEST member's alloc seq per allocOf — merging
// only ever widens an interval (REQ-reclaim-interval's safe
// direction).
func coalesce(ids []node.UnitID, seq uint64, allocOf func(node.UnitID) uint64) []rplEntry {
	if len(ids) == 0 {
		return nil
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var out []rplEntry
	first, count, alloc := ids[0], uint32(1), allocOf(ids[0])
	for _, id := range ids[1:] {
		if id == first+node.UnitID(count) {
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
// commit under alloc == seq — the established-safe empty interval
// (REQ-reclaim-consume).
func coalesceFree(ids []node.UnitID, seq uint64) []rplEntry {
	return coalesce(ids, seq, func(node.UnitID) uint64 { return seq })
}

// coalesceRetired lists freshly retired ids with each run's alloc
// seq drawn from the tracking map — 0 when a page is unknown, which
// only widens the interval (REQ-reclaim-log). The lookup is PURE:
// composeRPL may build the batch twice (tail replacement), so map
// entries are deleted once, after the final assembly — a destructive
// lookup here zeroed every alloc on the second pass.
func (p *Pager) coalesceRetired(ids []node.UnitID, seq uint64) []rplEntry {
	return coalesce(ids, seq, func(id node.UnitID) uint64 { return p.allocSeqs[id] })
}

// walkListed visits every LISTED chain entry at or after the cursor
// (fromSeg, fromEnt) — the one place the marker-aware "listed at or
// after the cursor" rule (REQ-reclaim-conservation) is spelled out:
// markers list no pages, and a marker-named entry is consumed, the
// batch's pending takes included. sumListed walks from the durable
// cursor (headSkip); RPLReach from the batch overlay.
func (p *Pager) walkListed(fromSeg, fromEnt int, f func(rplEntry)) {
	for si := fromSeg; si < len(p.rpl); si++ {
		start := 0
		if si == fromSeg {
			start = fromEnt
		}
		for _, e := range p.rpl[si].entries[start:] {
			if p.consumedEntry(e) {
				continue
			}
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
