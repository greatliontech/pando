package pager

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/zeebo/xxh3"

	"github.com/greatliontech/pando/internal/file"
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
// encoding. When hasRawUnits is true, rawUnits caches the sum of
// ordinary (non-marker) entry counts across entries so steady-state
// sumListed runs in O(segments) instead of O(entries).
type rplSeg struct {
	id          node.UnitID
	prev        node.UnitID
	entries     []rplEntry
	rawUnits    uint64
	hasRawUnits bool
}

func newRPLSeg(id, prev node.UnitID, entries []rplEntry) rplSeg {
	var raw uint64
	for _, e := range entries {
		if !e.isMarker() {
			raw += uint64(e.count)
		}
	}
	return rplSeg{
		id:          id,
		prev:        prev,
		entries:     entries,
		rawUnits:    raw,
		hasRawUnits: true,
	}
}

// rplCap is the entry capacity of one segment page.
func (p *Pager) rplCap() int {
	body := UnitSize - rplHeaderSize
	if p.cipher != nil {
		body -= file.AEADOverhead
	} else if p.checksums {
		body -= 8
	}
	return body / rplEntrySize
}

// decodeRPLSegInto parses a segment page. Malformed pages (short buffer,
// failed authentication/digest, wrong type, non-zero reserved bytes,
// impossible count, meta-region prev/first, overflow, or out-of-order
// entries) return an error wrapping node.ErrCorrupt: recovery callers
// quarantine.
func (p *Pager) decodeRPLSegInto(id node.UnitID, raw []byte, allocEntries func(int) []rplEntry) (rplSeg, error) {
	if len(raw) < UnitSize {
		return rplSeg{}, fmt.Errorf("%w: rpl segment %d unreadable", node.ErrStructure, id)
	}
	b := raw[:UnitSize]
	if p.cipher != nil {
		sb := p.getScrubBuf()
		defer p.putScrubBuf(sb, UnitSize)
		if err := p.cipher.OpenFrame(sb.b[:UnitSize], b, uint64(id), 1); err != nil {
			return rplSeg{}, fmt.Errorf("%w: rpl segment %d", ErrPageDigest, id)
		}
		b = sb.b[:UnitSize]
	}
	if b[0] != PageRPLSegment {
		return rplSeg{}, fmt.Errorf("%w: rpl segment %d has foreign type %#x", node.ErrStructure, id, b[0])
	}
	if p.checksums {
		if xxh3.Hash(b[:UnitSize-8]) != le.Uint64(b[UnitSize-8:]) {
			return rplSeg{}, fmt.Errorf("%w: rpl segment %d", ErrPageDigest, id)
		}
	}
	if b[1] != 0 || le.Uint32(b[4:8]) != 0 {
		return rplSeg{}, fmt.Errorf("%w: rpl segment %d has non-zero reserved header bytes", node.ErrStructure, id)
	}
	cnt := int(le.Uint16(b[2:]))
	if cnt < 1 || cnt > p.rplCap() {
		return rplSeg{}, fmt.Errorf("%w: rpl segment %d count %d outside [1, %d]", node.ErrStructure, id, cnt, p.rplCap())
	}
	prev := node.UnitID(le.Uint64(b[8:]))
	if prev != 0 && prev < metaUnits {
		return rplSeg{}, fmt.Errorf("%w: rpl segment %d prev %d inside meta region", node.ErrStructure, id, prev)
	}
	var entries []rplEntry
	if allocEntries != nil {
		entries = allocEntries(cnt)
	} else {
		entries = make([]rplEntry, cnt)
	}
	off := rplHeaderSize
	var lastSeq uint64
	var rawUnits uint64
	for i := 0; i < cnt; i++ {
		e := rplEntry{
			seq:   le.Uint64(b[off:]),
			first: node.UnitID(le.Uint64(b[off+8:])),
			count: le.Uint32(b[off+16:]),
			alloc: le.Uint64(b[off+20:]),
		}
		rc := e.runCount()
		if rc == 0 || e.seq == 0 || e.seq < lastSeq || e.first < metaUnits || uint64(e.first) > ^uint64(0)-uint64(rc) {
			return rplSeg{}, fmt.Errorf("%w: rpl segment %d entry %d malformed", node.ErrStructure, id, i)
		}
		// Marker entries carry the target's retire seq in the alloc
		// field; a real take's target is durably listed by an EARLIER
		// commit (1 <= alloc < seq), so alloc == 0 or alloc >= seq is
		// malformed. Ordinary entries keep alloc <= seq (alloc == seq
		// is the meaningful empty interval, never rejected).
		if e.isMarker() {
			if e.alloc == 0 || e.alloc >= e.seq {
				return rplSeg{}, fmt.Errorf("%w: rpl segment %d marker %d malformed", node.ErrStructure, id, i)
			}
		} else {
			if e.alloc > e.seq {
				return rplSeg{}, fmt.Errorf("%w: rpl segment %d entry %d malformed", node.ErrStructure, id, i)
			}
			rawUnits += uint64(e.count)
		}
		lastSeq = e.seq
		entries[i] = e
		off += rplEntrySize
	}
	return rplSeg{
		id:          id,
		prev:        prev,
		entries:     entries,
		rawUnits:    rawUnits,
		hasRawUnits: true,
	}, nil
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

// loadRPL walks the durable chain tail-to-head into memory at open or
// cross-process write sync. The walk is bounded by the meta's two
// endpoints; a malformed segment quarantines that segment and everything
// older (toward the head): the chain truncates there, the truncation is
// recorded in p.quarantined until ClearQuarantinedThrough settles it
// after a sweep over states >= qNewestSeq, and recovery proceeds — RPL
// corruption never bricks a database.
func (p *Pager) loadRPL() {
	chain := p.rpl[:0]
	clear(p.rpl)
	p.rpl = nil
	clear(p.rplNext)
	p.rplNext = p.rplNext[:0]
	p.rplTailIdx = 0
	p.rplTailUsesBuf = false
	p.headSkip = 0
	tail := node.UnitID(p.meta.RPLTail)
	if tail == 0 {
		if p.meta.RPLHead != 0 || p.meta.RPLHeadSkip != 0 {
			p.recordQuarantine()
		}
		p.rebuildSuppression()
		return
	}
	head := node.UnitID(p.meta.RPLHead)
	if head < metaUnits || head >= p.highWater {
		// An invalid declared head cannot terminate cleanly, though valid
		// newer segments from tail back to the break still recover until
		// prev runs out or hits an invalid unit.
	}
	var allocEntries func(int) []rplEntry
	var seen map[node.UnitID]bool
	if p.coord != nil {
		arenaUsed := 0
		allocEntries = func(cnt int) []rplEntry {
			if arenaUsed+cnt > cap(p.coord.rplLoadEnts) {
				newCap := max(cnt, max(256, cap(p.coord.rplLoadEnts)*2))
				p.coord.rplLoadEnts = make([]rplEntry, newCap)
				arenaUsed = 0
			}
			s := p.coord.rplLoadEnts[arenaUsed : arenaUsed+cnt : arenaUsed+cnt]
			arenaUsed += cnt
			return s
		}
		if len(p.coord.rplSeen) > 0 {
			clear(p.coord.rplSeen)
		}
		seen = p.coord.rplSeen
	}
	hasSeen := func(target node.UnitID) bool {
		if seen != nil {
			return seen[target]
		}
		for i := range chain {
			if chain[i].id == target {
				return true
			}
		}
		return false
	}
	markSeen := func(target node.UnitID) {
		if seen == nil && len(chain) >= 16 {
			seen = make(map[node.UnitID]bool, 32)
			for i := range chain {
				seen[chain[i].id] = true
			}
			if p.coord != nil {
				p.coord.rplSeen = seen
			}
		}
		if seen != nil {
			seen[target] = true
		}
	}
	id := tail
	for {
		if id < metaUnits || id >= p.highWater || hasSeen(id) {
			// Out-of-bounds or cyclic link is corruption; the chain past
			// it is unreachable.
			p.recordQuarantine()
			break
		}
		markSeen(id)
		seg, err := p.decodeRPLSegInto(id, p.rawRun(id, 1), allocEntries)
		if err != nil {
			p.recordQuarantine()
			break
		}
		segValid := true
		for _, e := range seg.entries {
			if e.seq > p.meta.Seq || uint64(e.first)+uint64(e.runCount()) > uint64(p.highWater) {
				segValid = false
				break
			}
		}
		if !segValid {
			p.recordQuarantine()
			break
		}
		// Chain-wide RetireSeq order: this segment (older, toward the
		// head) must not exceed the one walked before it. The pull
		// paths' early stop at the first over-floor entry relies on
		// order across the whole chain, not just within segments.
		if len(chain) > 0 && len(seg.entries) > 0 && len(chain[len(chain)-1].entries) > 0 &&
			seg.entries[len(seg.entries)-1].seq > chain[len(chain)-1].entries[0].seq {
			p.recordQuarantine()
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
			p.recordQuarantine()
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
				p.recordQuarantine()
			}
		}
	}
	p.resetCursor()
	p.rebuildSuppression()
}

func (p *Pager) recordQuarantine() {
	p.quarantineMu.Lock()
	p.qCount++
	if p.meta.Seq > p.qNewestSeq {
		p.qNewestSeq = p.meta.Seq
	}
	p.quarantined.Store(p.qCount)
	p.quarantineMu.Unlock()
}

// Quarantined reports unsettled RPL chain truncations encountered at open
// or cross-process write sync (settled once a sweep marks every state
// through the truncation).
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
		if s == 0 || (e.alloc <= s && s < e.seq) {
			return true
		}
	}
	return false
}

// gateBlocks reports whether the gate excludes a listed entry: retired
// above the anchor, or held by a pin — the one eligibility test the
// listed-entry judges apply (the FIFO chase splits it, the marker
// test standing between its halves).
func gateBlocks(e rplEntry, anchor uint64, pins []uint64) bool {
	return e.seq > anchor || pinBlocked(e, pins)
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
		anchor, pins := p.gate()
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
			p.mBlockedMoves++
			p.blocked = append(p.blocked, e)
			p.cursorEnt++
			continue
		}
		p.poolAdd(e.first, int(e.count))
		p.mPulls++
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
//
// poolHas and poolTake deliberately duplicate the servable-fit scan
// inline: extracting it into a shared walk measured +7-10% on
// judge-hit-dominated fragmented churn (one call per early-exit hit)
// even with the norm triggers and certain-miss guard kept inline —
// the judge path is too hot for a call boundary. The per-run judge
// itself (servableFit) IS the shared body; scan agreement is pinned
// behaviorally (a judge claiming space the take refuses stalls the
// chase — TestPoolCoalescingStopsChase, the serving-invariant pins).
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
		if _, fitLen := p.servableFit(r.first, r.n, n, false); fitLen > 0 {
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

// segReserveUnits is the reserve in units: maintSegReserve 4 KiB
// segments (REQ-reclaim-log).
func (p *Pager) segReserveUnits() node.UnitID {
	return maintSegReserve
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
	need := p.segReserveUnits() + 1
	if p.highWater <= metaUnits+need {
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
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	for p.pullOne() == pulled {
	}
}

// scanCand is one cached targeted candidate: a chain position — the
// chain is immutable within a batch, only the cursor moves — plus the
// entry. Every take re-judges validity against live batch state; the
// cache only spares the walk.
type scanCand struct {
	si, ei int
	ent    rplEntry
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
func (p *Pager) targetedTake(n int) bool {
	if n <= 1 {
		return false
	}
	anchor, pins := p.gate()
	// The memoized pass stands in for the walk: one region scan
	// collects every candidate listed at or after the cursor, and each
	// miss consumes from the cache — the domain only shrinks within a
	// batch (suppression), so a cached pass stays complete until an
	// event that can grow it invalidates the cache (publish, abort,
	// rollback, the chain's adoption and the suppression rebuild at
	// open). The pass is valid only at the cursor
	// position it was walked from: a candidate behind the cursor
	// would be one already pooled or blocked, and taking it would
	// list its pages twice, so a cache built elsewhere is rebuilt,
	// never consulted. Within a batch that rebuild never happens —
	// a take is armed only by the blocked-budget stop, and every
	// later pull meets the same spent budget, so the cursor is frozen
	// while the cache lives — and the rebuild stays the one pass per
	// miss the contract allows.
	if !p.scanValid || p.scanSeg != p.cursorSeg || p.scanEnt != p.cursorEnt {
		p.buildScanCands()
	}
	for i, c := range p.scanCands {
		if int(c.ent.count) < n {
			continue
		}
		if p.consumedEntry(c.ent) {
			continue
		}
		if gateBlocks(c.ent, anchor, pins) {
			continue
		}
		// The shared servable-subrange walk, so the judge and the
		// placer agree: a candidate whose fitting subrange sits past
		// an interior bar must be accepted — judging only the first
		// subrange refused targets poolTake would place, growing the
		// frontier past an eligible listed entry.
		if _, fitLen := p.servableFit(c.ent.first, int(c.ent.count), n, false); fitLen == 0 {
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
// caller-scoped, so each take judges the bars binding it, and a bar
// change leaves the cache standing.
func (p *Pager) buildScanCands() {
	anchor, pins := p.gate()
	p.scanCands = p.scanCands[:0]
	p.walkChain(p.cursorSeg, p.cursorEnt, func(si, ei int, e rplEntry) {
		if e.isMarker() || e.count < 2 {
			return
		}
		if p.consumedEntry(e) {
			return
		}
		if gateBlocks(e, anchor, pins) {
			return
		}
		p.scanCands = append(p.scanCands, scanCand{si: si, ei: ei, ent: e})
	})
	slices.SortFunc(p.scanCands, func(a, b scanCand) int { return cmp.Compare(a.ent.first, b.ent.first) })
	p.scanValid = true
	p.scanSeg, p.scanEnt = p.cursorSeg, p.cursorEnt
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
	// placement (the step's bestFit) picks the SMALLEST fitting subrange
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
			continue // cheaper than the walk: servable never exceeds raw
		}
		// The shared servable-subrange walk (skipping later subranges
		// made poolHas/maintWindow claim space the take refused,
		// stalling the chase with eligible entries still listed): the
		// ordinary path takes the first fitting subrange in address
		// order; best-fit takes the smallest fitting one.
		start, fitLen := p.servableFit(r.first, r.n, n, p.step.bestFit())
		if fitLen == 0 {
			continue
		}
		if !p.step.bestFit() {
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
	// packed ranges while the step places best-fit.) The inPacked guard keeps the common
	// no-overlap take at a binary search, no rebuild.
	if !p.step.bestFit() && p.inPacked(id, id+node.UnitID(n)) {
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

// poolReset empties the pool and its invariant metadata — batch
// adoption, abort, and test resets share it (hand-spelled variants
// of this once diverged). Backing capacity up to 4096 runs is retained
// so steady-state pulls do not reallocate per commit.
func (p *Pager) poolReset() {
	if cap(p.freePool) > 4096 {
		p.freePool = nil
	} else {
		p.freePool = p.freePool[:0]
	}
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
	head, tail  uint64
	headSkip    uint32
	chain       []rplSeg
	tailIdx     int
	tailUsesBuf bool
	dropMk      []markerKey
	dropAlloc   []node.UnitID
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
	anchor, pins := p.reclaimGate(p.gatePins[:0])
	p.gatePins = pins[:0]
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

// relistBlocked is the blocked-form re-list transform: the entry
// re-lists under the consuming commit's seq with its original alloc
// preserved (REQ-reclaim-consume — the interval survives the cycle),
// EXCEPT an established-safe entry (alloc >= seq, the empty
// interval), which re-lists empty: freezing its alloc while the seq
// advances would fabricate a widening interval on pages a committed
// state already established as free, and any later pin would wrongly
// block them (REQ-reclaim-interval's empty-interval doctrine,
// REQ-reclaim-consume's established-safe re-list clause). The
// interval rule refuses no empty interval, so today's one producer
// (the pin-blocked cycle) always hands this transform alloc < seq;
// the transform is the single blocked-relist point and carries the
// rule so no future producer can violate it.
func relistBlocked(e rplEntry, seq uint64) rplEntry {
	if e.alloc >= e.seq {
		e.alloc = seq
	}
	e.seq = seq
	return e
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
		for _, r := range p.poolRuns() {
			poolNow += r.n
		}
		upper := len(p.retired) + consumedNow + poolNow + carryMax + len(p.blocked) + len(p.pendingMk) + 1
		segsUpper = (upper + p.rplCap() - 1) / p.rplCap()
		if poolNow >= segsUpper && p.poolHas(1) {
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
	chain := append(p.rplNext[:0], p.rpl[consumed:]...)
	skip := 0
	if p.cursorSeg < len(p.rpl) {
		skip = p.cursorEnt
	}
	retire := append(p.rplRetire[:0], p.retired...)
	for i := 0; i < consumed; i++ {
		retire = append(retire, p.rpl[i].id)
	}
	poolPages := 0
	for _, r := range p.poolRuns() {
		poolPages += r.n
	}
	if len(retire) == 0 && poolPages == 0 && len(p.blocked) == 0 && len(p.pendingMk) == 0 {
		// Nothing retired, nothing to re-retire, nothing blocked to
		// re-list, no takes to mark: the chain persists with only its
		// cursor advanced.
		p.rplRetire = retire[:0]
		p.blockedUsed = 0
		if len(chain) == 0 {
			p.rplNext = chain[:0]
			return rplUpdate{}
		}
		return rplUpdate{
			head:        uint64(chain[0].id),
			tail:        uint64(chain[len(chain)-1].id),
			headSkip:    uint32(skip),
			chain:       chain,
			tailIdx:     p.rplTailIdx,
			tailUsesBuf: p.rplTailUsesBuf,
		}
	}
	var peelBuf [32]node.UnitID
	peeled := peelBuf[:0]
	for len(peeled) < segsUpper {
		id, ok := p.poolTake(1)
		if !ok {
			break
		}
		peeled = append(peeled, id)
	}
	// Unallocated pool remainder: re-listed under this seq as FREE
	// pages — the established-safe empty interval.
	freeIDs := p.rplFree[:0]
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
		b := p.coalesceRetired(p.rplBatch[:0], retire, seq)
		b = coalesceFree(b, freeIDs, seq)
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
		p.rplBatch = b[:0]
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
			if p.rplTailUsesBuf {
				// Sealing an open tail that used the ping-pong tail
				// buffer promotes its entries to an immutable slice so
				// only the single open tail ever aliases rplTailBuf.
				chain[len(chain)-1].entries = append([]rplEntry(nil), last.entries...)
			}
			prev = last.id
		}
	}
	entries := append(append(p.rplEntries[:0], carry...), batch...)
	p.rplRetire = retire[:0]
	p.rplFree = freeIDs[:0]
	// Emit segments — peeled pages as storage first, fresh past them;
	// all but the last are full and sealed at birth. Accounting is
	// exact by construction: every peeled page is either consumed as a
	// segment's storage (used) or converted back into re-retirement
	// entries covering it in full. Both moves are strictly monotone, so
	// the loop terminates; a fixed segment budget computed up front
	// cannot be made consistent with the peel it consumes (the coupled
	// equation oscillates at capacity boundaries).
	cap_ := p.rplCap()
	nextTailIdx := 1 - p.rplTailIdx
	used := 0
	off := 0
	for {
		if off >= len(entries) {
			if used >= len(peeled) {
				break
			}
			// Unused peel with no segment left to ride in: re-list it
			// as free pages and keep emitting.
			entries = coalesceFree(entries[:0], peeled[used:], seq)
			off = 0
			peeled = peeled[:used]
			continue
		}
		n := min(len(entries)-off, cap_)
		var id node.UnitID
		var buf []byte
		if used < len(peeled) {
			id = peeled[used]
			used++
			// Commit-time segment storage: register as reused so p.sinceReused
			// records the peeled unit at Epoch 2 when savepoints are active,
			// while ReusedUnits (counted only in allocUnits/AllocWindowFrames)
			// still reports the batch's own allocations.
			buf = p.register(id, 1, 1, true, nil)
		} else {
			id, buf = p.allocFresh(1)
		}
		// Segment pages are written and stamped/sealed like any 1-unit
		// dirty frame at Commit, while write-attribution accounts them
		// outside any named tree so the residual identity closes.
		p.rplUnits.Add(1)
		if off+n == len(entries) && used < len(peeled) {
			// This segment drains the entries: fold the remaining
			// unused peel in now if it fits, rather than paying an
			// extra segment for it.
			extra := coalesceFree(p.rplBatch[:0], peeled[used:], seq)
			p.rplBatch = extra[:0]
			if n+len(extra) <= cap_ {
				entries = append(entries, extra...)
				peeled = peeled[:used]
				n = len(entries) - off
			}
		}
		segSlice := entries[off : off+n]
		encodeRPLSeg(buf, prev, segSlice)
		var segEntries []rplEntry
		if off+n == len(entries) && used >= len(peeled) {
			p.rplTailBuf[nextTailIdx] = append(p.rplTailBuf[nextTailIdx][:0], segSlice...)
			segEntries = p.rplTailBuf[nextTailIdx]
		} else {
			segEntries = append([]rplEntry(nil), segSlice...)
		}
		chain = append(chain, newRPLSeg(id, prev, segEntries))
		prev = id
		off += n
	}
	p.rplEntries = entries[:0]
	return rplUpdate{
		head:        uint64(chain[0].id),
		tail:        uint64(chain[len(chain)-1].id),
		headSkip:    uint32(skip),
		chain:       chain,
		tailIdx:     nextTailIdx,
		tailUsesBuf: true,
		dropMk:      dropMk,
		dropAlloc:   retire,
	}
}

// adoptRPL installs the composed chain after a successful commit. The
// batch's pending takes promote — their markers are durable in the
// adopted chain, so the keys simply stay in the suppression set —
// consumed segments' marker keys and retired units' allocation records
// leave their maps only here (never during composeRPL, where a later
// commit failure + Abort must preserve live units' AllocSeq), and the
// memoized targeted pass is invalidated against the new chain.
func (p *Pager) adoptRPL(u rplUpdate) {
	old := p.rpl
	p.rpl = u.chain
	clear(old)
	p.rplNext = old[:0]
	p.rplTailIdx = u.tailIdx
	p.rplTailUsesBuf = u.tailUsesBuf
	p.headSkip = int(u.headSkip)
	p.poolReset()
	for _, k := range u.dropMk {
		delete(p.consumedMk, k)
	}
	for _, id := range u.dropAlloc {
		delete(p.allocSeqs, id)
	}
	p.blocked = p.blocked[:0]
	p.blockedUsed = 0
	p.pendingMk = p.pendingMk[:0]
	p.scanValid = false
	p.resetCursor()
}

// coalesce sorts ids, merges adjacent ones into runs, and stamps
// each run with the OLDEST member's alloc seq per allocOf — merging
// only ever widens an interval (REQ-reclaim-interval's safe
// direction).
func coalesce(dst []rplEntry, ids []node.UnitID, seq uint64, allocOf func(node.UnitID) uint64) []rplEntry {
	if len(ids) == 0 {
		return dst
	}
	slices.Sort(ids)
	first, count, alloc := ids[0], uint32(1), allocOf(ids[0])
	for _, id := range ids[1:] {
		if id == first+node.UnitID(count) {
			if a := allocOf(id); a < alloc {
				alloc = a
			}
			count++
			continue
		}
		dst = append(dst, rplEntry{seq: seq, first: first, count: count, alloc: alloc})
		first, count, alloc = id, 1, allocOf(id)
	}
	return append(dst, rplEntry{seq: seq, first: first, count: count, alloc: alloc})
}

// coalesceFree lists already-free ids re-listed by the consuming
// commit under alloc == seq — the established-safe empty interval
// (REQ-reclaim-consume).
func coalesceFree(dst []rplEntry, ids []node.UnitID, seq uint64) []rplEntry {
	return coalesce(dst, ids, seq, func(node.UnitID) uint64 { return seq })
}

// coalesceRetired lists freshly retired ids with each run's alloc
// seq drawn from the tracking map — 0 when a page is unknown, which
// only widens the interval (REQ-reclaim-log). The lookup is PURE:
// composeRPL may build the batch twice (tail replacement), so map
// entries are deleted once, after the final assembly — a destructive
// lookup here zeroed every alloc on the second pass.
func (p *Pager) coalesceRetired(dst []rplEntry, ids []node.UnitID, seq uint64) []rplEntry {
	return coalesce(dst, ids, seq, func(id node.UnitID) uint64 { return p.allocSeqs[id] })
}

// walkListed visits every LISTED chain entry at or after the cursor
// (fromSeg, fromEnt) — the one place the marker-aware "listed at or
// after the cursor" rule (REQ-reclaim-conservation) is spelled out:
// markers list no pages, and a marker-named entry is consumed, the
// batch's pending takes included. sumListed walks from the durable
// cursor (headSkip); RPLReach from the batch overlay.
// walkListed is the filtered form of walkChain: unconsumed listed
// entries only — the per-commit publish-path walk (sumListed) and
// the backlog stat share it. TestReclaimMetricsConsistency pins it
// against the raw walk.
func (p *Pager) walkListed(fromSeg, fromEnt int, f func(rplEntry)) {
	p.walkChain(fromSeg, fromEnt, func(_, _ int, e rplEntry) {
		if !p.consumedEntry(e) {
			f(e)
		}
	})
}

// walkChain iterates the retired-page log raw from (fromSeg, fromEnt)
// to the tail — markers included, nothing filtered: the one
// segment/entry iteration every forward from-the-cursor walk shares
// (the publish-path listed walk, candidate builds, observability).
// It inlines at every caller — budget-checked; a shape change that
// stops it inlining re-prices the per-commit walk. The maintenance
// tail probe walks BACKWARD under a segment bound and is its own
// shape by design.
func (p *Pager) walkChain(fromSeg, fromEnt int, f func(si, ei int, e rplEntry)) {
	for si := fromSeg; si < len(p.rpl); si++ {
		start := 0
		if si == fromSeg {
			start = fromEnt
		}
		for ei := start; ei < len(p.rpl[si].entries); ei++ {
			f(si, ei, p.rpl[si].entries[ei])
		}
	}
}

// sumListed sums the chain's unconsumed listed pages from the DURABLE
// cursor — the log-backed reclaim backlog at a published state.
// Called only at publish points on the write path.
func (p *Pager) sumListed() uint64 {
	if len(p.rpl) == 0 {
		return 0
	}
	if len(p.consumedMk) == 0 {
		var n uint64
		for si := range p.rpl {
			seg := &p.rpl[si]
			start := 0
			if si == 0 {
				start = p.headSkip
			}
			if start == 0 && seg.hasRawUnits {
				n += seg.rawUnits
				continue
			}
			for ei := start; ei < len(seg.entries); ei++ {
				if e := seg.entries[ei]; !e.isMarker() {
					n += uint64(e.count)
				}
			}
		}
		return n
	}
	var n uint64
	p.walkListed(0, p.headSkip, func(e rplEntry) { n += uint64(e.count) })
	return n
}

// doRelease lowers the allocation frontier over the pool-held tail:
// the largest W such that every page in [W, highWater) sits in the
// free pool. Those runs leave the pool (their terminal disposition is
// "released", not re-retirement), and the file truncation is owed
// once a meta slot names the lowered frontier. A tail touched by
// anything not pool-held — live pages, this batch's writes, log
// segments — bounds W above it, so nothing referenced is ever
// released.
func (p *Pager) doRelease() {
	p.releaseArmed = false
	p.poolNorm()
	if len(p.freePool) == 0 {
		return
	}
	runs := p.freePool
	w := p.highWater
	for i := len(runs) - 1; i >= 0; i-- {
		if runs[i].first+node.UnitID(runs[i].n) < w {
			break // gap: something not pool-held sits below w
		}
		if runs[i].first < w {
			w = runs[i].first
		}
	}
	// The releasing commit still needs pool pages for its own RPL
	// segments (composeRPL runs after this): releasing the entire
	// covered tail would force fresh growth at the very boundary just
	// lowered — an oscillation that forfeits every shrink. Hold back a
	// small segment reserve at the bottom of the released range, and
	// skip releases smaller than it.
	segReserve := p.segReserveUnits()
	if w+segReserve >= p.highWater {
		return
	}
	w += segReserve
	// Released pages leave the ledger too: past the lowered frontier
	// their ids can be re-handed out by fresh growth, which never
	// strikes — a stale entry would name live pages (harm bounded to
	// chooser/placement skips, but nothing else could ever clear it).
	p.strikePacked(w, ^node.UnitID(0))
	// w now sits segReserve pages above a run start — usually mid-run.
	// The straddling run SPLITS at w: its below-w prefix stays pooled
	// (the segment reserve), its at-or-above-w tail releases. Keeping
	// the run whole would leave pool pages above the lowered frontier,
	// and the pool serving one while fresh growth re-allocates the
	// same id is a double allocation — two live pages aliased.
	p.poolExcise(w, ^node.UnitID(0), nil)
	p.stagedReleased = uint64(p.highWater - w)
	p.highWater = w
	if p.frozen > w {
		p.frozen = w
	}
	p.stagedShrink = int64(w) * UnitSize
	p.syncReleaseOwed()
}

// applyShrink truncates the file to a released frontier once the slot
// naming it is durable. A failure leaves a longer-than-needed file —
// harmless residue the next release retries. The after-the-slot
// ordering is robustness, not a correctness dependency: released
// pages were pool-held, hence RPL-listed in every prior durable
// state, so a recovery landing on an older slot re-pulls them and
// rewrites before any read — a shrink racing the crash either way
// never strands a readable reference past the file end.
func (p *Pager) applyShrink() {
	// Reached only after a slot naming the lowered frontier is
	// durable — the release is real from here even if the truncation
	// itself fails (a longer-than-needed file is harmless residue).
	// Self-guarding: a stale target below the CURRENT frontier is
	// never applied — if the file grew past an owed shrink before a
	// slot-writing moment consumed it, truncating to the stale target
	// would chop committed pages; the shrink is simply forfeited (the
	// release itself was already durable with its slot).
	p.releasedUnits.Add(p.pendingReleased)
	p.pendingReleased = 0
	if p.pendingShrink == 0 {
		return
	}
	if p.pendingShrink >= p.fileSize || p.pendingShrink < int64(p.highWater)*UnitSize {
		p.pendingShrink, p.pendingShrinkSeq = 0, 0
		p.syncReleaseOwed()
		return
	}
	var extBuf [16]ReaderPin
	for _, ep := range p.coordReadersInto(extBuf[:0], p.meta.Seq) {
		if ep.Unsettled || ep.Seq < p.pendingShrinkSeq {
			return
		}
	}
	// Snapshot gate: a pinned snapshot whose window predates the
	// release could turn a CORRUPT reference into the gap into a
	// mapping fault mid-read (its valid references all sit below the
	// target by the reclaim-floor argument, but the corrupt-reference
	// contract is an error, never a fault). Defer the owed truncation
	// until no such pin remains — retried at every slot-writing
	// moment; the live-size clamp in Snap reads stays as the belt.
	if WindowsShrinkGate {
		p.shrinkMu.lock()
		defer p.shrinkMu.unlock()
	}
	deferShrink := false
	p.lockSnaps()
	for _, sn := range p.snaps {
		if sn.Refs() > 0 && (WindowsShrinkGate || sn.fileSize > p.pendingShrink) {
			deferShrink = true
			break
		}
	}
	p.snapsMu.Unlock()
	if deferShrink {
		return
	}
	if p.coord != nil {
		p.coord.BeginShrink()
		defer p.coord.EndShrink()
	}
	if err := p.f.Truncate(p.pendingShrink); err == nil {
		p.fileSize = p.pendingShrink
		p.liveFileSize.Store(p.pendingShrink)
	} else if WindowsShrinkGate && isShrinkBusy(err) {
		return
	}
	p.pendingShrink, p.pendingShrinkSeq = 0, 0
	p.syncReleaseOwed()
}

// RPLUnits reports retired-page-log storage composed this open, in
// 4 KiB units — physical page writes attributed to no tree (the
// dominant non-tree term of the write-attribution residual; scales
// with retirement churn).
func (p *Pager) RPLUnits() uint64 { return p.rplUnits.Load() }

// ListedUnits reports the durable reclaim backlog: units listed in
// the retired-page log awaiting reuse or release. One of the health
// surface's two write-pressure classes (the other is the write-queue
// backlog, reported at the engine tier).
func (p *Pager) ListedUnits() uint64 { return p.listedUnits.Load() }

func (p *Pager) syncReleaseOwed() {
	p.releaseOwedAtomic.Store(p.pendingShrink != 0 || p.stagedShrink != 0)
}

// ReleaseOwed reports release state awaiting a slot-writing moment —
// an owed shrink, or staged state an in-flight commit would promote.
func (p *Pager) ReleaseOwed() bool {
	return p.pendingShrink != 0 || p.stagedShrink != 0
}

// ReleaseOwedAtomic is ReleaseOwed safe to read off the committer goroutine.
func (p *Pager) ReleaseOwedAtomic() bool {
	return p.releaseOwedAtomic.Load()
}

// ArmRelease asks the next slot-writing moment (this commit in
// every-commit sync; the next checkpoint in anchored sync) to lower
// the frontier over the pool-held tail and shrink the file.
func (p *Pager) ArmRelease() {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	p.releaseArmed = true
}

// ReleasedUnits reports units released by frontier lowering this open.
func (p *Pager) ReleasedUnits() uint64 { return p.releasedUnits.Load() }

// MaintStates returns the metas of every acquirable state: the
// current published state, the anchor (recovery's landing), and every
// pinned snapshot — the sweep's reachability sources. Returns an error
// wrapping node.ErrStructure if any live OS-locked cross-process reader
// slot has an unsettled generation seqlock whose pinned root cannot be
// read safely. Write-path callers only.
func (p *Pager) MaintStates() ([]file.Meta, error) {
	var extBuf [16]ReaderPin
	extPins := p.coordReadersInto(extBuf[:0], p.meta.Seq)
	for _, ep := range extPins {
		if ep.Unsettled {
			return nil, fmt.Errorf("%w: cross-process reader slot (pid %d) has unsettled generation", node.ErrStructure, ep.PID)
		}
	}
	p.lockSnaps()
	out := make([]file.Meta, 0, 2+len(p.snaps)+len(extPins))
	out = append(out, p.meta, p.anchorMeta)
	for _, s := range p.snaps {
		out = append(out, s.meta)
	}
	p.snapsMu.Unlock()
	for _, ep := range extPins {
		out = append(out, file.Meta{
			Version:  file.FormatVersion,
			UnitSize: UnitSize,
			Seq:      ep.Seq,
			Root:     uint64(ep.Root),
		})
	}
	return out, nil
}

// accountedRuns visits every batch-local run pulled off the log but
// not yet re-listed: the free pool and the pin-blocked set. The ONE
// enumerator of the pulled state — an accounting pass that walks the
// pool but forgets the blocked set classifies blocked pages leaked,
// re-retires them, and double-lists the run (two future allocations
// of one page).
func (p *Pager) accountedRuns(f func(first node.UnitID, n int)) {
	for _, r := range p.poolRuns() {
		f(r.first, r.n)
	}
	for _, e := range p.blocked {
		f(e.first, int(e.count))
	}
}

// RPLReach visits the retired-page log's own footprint: every chain
// segment, every listed run at or after the consumption cursor, and
// the batch-local pulled state (accounted pages, not leaks).
// Write-path callers only.
func (p *Pager) RPLReach(listed func(first node.UnitID, count int)) {
	for _, seg := range p.rpl {
		listed(seg.id, 1)
	}
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		listed(e.first, int(e.count))
	})
	p.accountedRuns(func(first node.UnitID, n int) { listed(first, n) })
}

// BatchReach visits the open batch's own footprint: every page the
// batch has allocated and every page it has marked retired so far.
// The sweep's accounting needs both — a shared group-commit batch may
// hold earlier updates' work, published or properly listed by the
// very commit the sweep rides, and neither class is a leak.
// Write-path callers only.
func (p *Pager) BatchReach(listed func(first node.UnitID, count int)) {
	for _, a := range p.batchAllocs {
		listed(a.first, a.n)
	}
	for _, id := range p.retired {
		listed(id, 1)
	}
}

// ClearQuarantinedThrough settles the surfaced quarantine count once a
// sweep has marked every acquirable state with no state preceding the
// newest quarantined RPL truncation (oldestMarked >= qNewestSeq).
func (p *Pager) ClearQuarantinedThrough(oldestMarked uint64) {
	p.quarantineMu.Lock()
	if p.qCount > 0 && p.qNewestSeq <= oldestMarked {
		p.qCount = 0
		p.qNewestSeq = 0
		p.quarantined.Store(0)
	}
	p.quarantineMu.Unlock()
}

// leakMark is what the next commit does to the meta's leak-pending
// flag (REQ-reclaim-drop-lenient): keep it, set it (the batch holds
// a lenient drop with a fault), or settle it (the batch holds a
// sweep that settled every standing signal).
const (
	leakMarkKeep = iota
	leakMarkSet
	leakMarkSettle
)

// MarkLeak makes the next commit set the meta's leak-pending flag; a
// settle requested earlier in the batch is overridden — the new leak
// stands.
func (p *Pager) MarkLeak() {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	p.leakMark = leakMarkSet
}

// SettleLeak makes the next commit clear the meta's leak-pending flag
// unless a leak is marked in the same batch.
func (p *Pager) SettleLeak() {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	if p.leakMark != leakMarkSet {
		p.leakMark = leakMarkSettle
	}
}

// LeakPending reports the committed meta's leak-pending flag.
func (p *Pager) LeakPending() bool { return p.meta.Flags&file.FlagLeakPending != 0 }

// resetTransientPoolState resets batch-scoped pool, pin-blocked, staged-shrink,
// leak-intent, and scan-validity state (shared by Abort and peer adoption).
func (p *Pager) resetTransientPoolState() {
	p.leakMark = leakMarkKeep
	p.releaseArmed = false
	p.poolReset()
	p.blocked = p.blocked[:0]
	p.blockedUsed = 0
	p.scanValid = false
	p.stagedShrink, p.stagedReleased = 0, 0
	p.syncReleaseOwed()
}
