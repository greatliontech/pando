package pager

import (
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// poolNormed normalizes and returns the canonical free-pool slice for test assertions.
func (p *Pager) poolNormed() []freeRun {
	p.poolNorm()
	return p.freePool
}

// anchorSeq reads the durable anchor seq under snapsMu for test assertions.
func (p *Pager) anchorSeq() uint64 {
	p.snapsMu.Lock()
	defer p.snapsMu.Unlock()
	return p.anchor
}

// TestMarkerWireRoundTrip pins the CONSUMED-marker wire form
// (REQ-reclaim-log): the discriminator bit rides the count, the
// target's retire seq rides the alloc field, decode accepts a valid
// marker mixed among ordinary entries, and the marker-scoped
// malformed rules reject a masked count of zero and a target seq not
// strictly below the marker's own.
func TestMarkerWireRoundTrip(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	enc := func(entries []rplEntry) []byte {
		buf := make([]byte, UnitSize)
		encodeRPLSeg(buf, 0, entries)
		return buf
	}
	ok := []rplEntry{
		{seq: 5, first: 100, count: 3, alloc: 0},
		{seq: 7, first: 200, count: 4 | rplMarkerBit, alloc: 5}, // marker: target (5, 200, 4)
		{seq: 7, first: 300, count: 2, alloc: 7},                // established-safe empty interval
	}
	seg, err := p.decodeRPLSegInto(9, enc(ok), nil)
	if err != nil {
		t.Fatalf("valid segment with marker rejected: %v", err)
	}
	m := seg.entries[1]
	if !m.isMarker() || m.runCount() != 4 || (m.key() != markerKey{seq: 5, first: 200, count: 4}) {
		t.Fatalf("marker decoded wrong: %+v key %+v", m, m.key())
	}
	if o := seg.entries[0]; o.isMarker() || (o.key() != markerKey{seq: 5, first: 100, count: 3}) {
		t.Fatalf("ordinary entry decoded wrong: %+v key %+v", o, o.key())
	}

	bad := [][]rplEntry{
		{{seq: 7, first: 200, count: rplMarkerBit, alloc: 5}},     // masked count 0
		{{seq: 7, first: 200, count: 4 | rplMarkerBit, alloc: 7}}, // target seq == own seq
		{{seq: 7, first: 200, count: 4 | rplMarkerBit, alloc: 9}}, // target seq > own seq
	}
	for i, entries := range bad {
		if _, err := p.decodeRPLSegInto(9, enc(entries), nil); err == nil {
			t.Fatalf("malformed marker case %d accepted", i)
		}
	}
}

// TestReplacedHeadPrefixDropsMarkerKeys pins the compose contract for
// the ONE chain exit that is not whole-segment consumption: a
// replaced head-tail's consumed prefix leaves the chain with the
// replacement, and markers in it must surrender their suppression
// keys (REQ-reclaim-targeted's one-lap bound) — while an entry past
// the cursor is carried, not dropped. Without the drop, every such
// key leaks for the life of the open.
func TestReplacedHeadPrefixDropsMarkerKeys(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Real allocations first, so every fabricated id sits below the
	// frontier — conservation never lists pages beyond it, and the
	// pool runs must be genuinely servable for the compose peel to
	// exercise its pool path.
	root, rbuf := p.AllocRun(1)
	rbuf[0] = 0x01
	for i := 0; i < 600; i++ {
		_, b := p.AllocRun(1)
		b[0] = 0x01
	}
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// A single-segment chain whose consumed prefix holds a marker;
	// the entry past the cursor is retired above the anchor, so the
	// compose peel cannot advance the cursor over it. The consumed
	// ordinaries' pages sit in the pool — the state a real partial
	// lap leaves.
	dead := markerKey{seq: 3, first: 100, count: 4}
	p.rpl = []rplSeg{{id: 40, entries: []rplEntry{
		{seq: 5, first: 300, count: 1, alloc: 0},
		{seq: 6, first: 100, count: 4 | rplMarkerBit, alloc: 3},
		{seq: 6, first: 400, count: 1, alloc: 0},
		{seq: 1000, first: 500, count: 1, alloc: 0},
	}}}
	p.headSkip = 0
	p.cursorSeg, p.cursorEnt = 0, 3
	p.consumedMk = map[markerKey]struct{}{dead: {}}
	setPool(p, []freeRun{{first: 300, n: 1}, {first: 400, n: 1}})

	// The composing seq sits above every fabricated entry, as any real
	// consuming commit's would (chain order is non-decreasing).
	u := p.composeRPL(1001)
	if len(u.dropMk) != 1 || u.dropMk[0] != dead {
		t.Fatalf("replaced head prefix dropped keys %+v, want exactly [%+v]", u.dropMk, dead)
	}
	carried := false
	for _, seg := range u.chain {
		for _, e := range seg.entries {
			if e.seq == 1000 {
				carried = true
			}
		}
	}
	if !carried {
		t.Fatal("the entry past the cursor was not carried into the replacement")
	}
	p.Abort()
}

// TestPoolHasJudgesServability pins the chase's stop condition to
// SERVABILITY: poolHas judges a run through the same frontier clamp
// and maintenance clip poolTake serves through. A raw-length answer
// stopped the chase on a run the take then refused — the demand went
// to the frontier with eligible entries still listed and targeting
// disarmed.
func TestPoolHasJudgesServability(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	x, xb := p.AllocRun(16)
	xb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	setPool(p, []freeRun{{first: x, n: 4}})
	if !p.poolHas(4) {
		t.Fatal("unclipped 4-run not reported servable")
	}
	p.SetCircuitExclusions([]node.UnitRange{{Lo: x, Hi: x + 4}})
	if p.poolHas(4) {
		t.Fatal("barred run reported servable — the chase would stop on a run poolTake refuses")
	}
	p.SetCircuitExclusions(nil)

	setPool(p, []freeRun{{first: p.highWater - 2, n: 4}})
	if p.poolHas(4) {
		t.Fatal("beyond-frontier pages reported servable")
	}
	if !p.poolHas(2) {
		t.Fatal("the below-frontier prefix should serve")
	}
	p.Abort()
}

// seedBlockedRun builds the shape targeted consumption exists for
// (REQ-reclaim-targeted): a pin-era blocked backlog deeper than the
// per-batch blocked budget shadowing an ELIGIBLE big run listed
// beyond it — the chase stops on the budget every batch and FIFO can
// never reach the run, while the interval rule says the run (born
// after the pin) is perfectly reusable. Returns the run's first page,
// its retire seq, and the live pin (the caller releases it). settle,
// when given, runs once after the pin's first churn: under anchored
// sync a pin lags only once a checkpoint moves the anchor past it,
// so an anchored fixture checkpoints there.
func seedBlockedRun(t *testing.T, p *Pager, settle func()) (node.UnitID, uint64, *Snap, int) {
	t.Helper()

	// A batch of pre-pin singles: their alloc seqs are unrecorded
	// (tracking engages only under a lagging pin), so once retired
	// they carry alloc 0 — the conservative interval that blocks
	// under any earlier pin.
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	var ids []node.UnitID
	for i := 0; i < 3200; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		ids = append(ids, id)
	}
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// Pin, then let it lag so alloc tracking engages: pages born from
	// here carry real alloc seqs above the pin.
	s := p.Snapshot()
	stp := s.Acquire()
	prev := churn(t, p)
	if settle != nil {
		settle()
	}
	churn(t, p, prev)
	if !p.trackAllocs {
		t.Fatal("fixture: alloc tracking did not engage under the lagging pin")
	}

	// Retire every second pre-pin page — non-adjacent single entries,
	// all pin-blocked, three per-batch budgets deep — plus the LAST
	// 16 pre-pin pages whole: one contiguous BLOCKED run that sorts
	// beyond the demand batch's relocation horizon and below the
	// eligible target. It is the decoy a targeted scan must reject on
	// the interval rule, not on size.
	var evens []node.UnitID
	for i := 0; i < len(ids)-16; i += 2 {
		evens = append(evens, ids[i])
	}
	evens = append(evens, ids[len(ids)-16:]...)
	churn(t, p, evens...)

	// The big run: born AFTER the pin (recorded alloc), so its entry
	// will be eligible under the pin. Its own allocation's chase
	// budget-stops against the blocked backlog and the scan finds no
	// eligible candidate, so it lands at the frontier — fresh and
	// contiguous. The freshness check is load-bearing: a reuse here
	// means the allocator served a pin-blocked run (the decoy) while
	// the pin still references it — the unsoundness the interval rule
	// forbids.
	hw := p.highWater
	big, bbuf := p.AllocRun(16)
	bbuf[0] = 0x01
	if big < hw {
		t.Fatalf("the big run reused pages at %d under the pin — a blocked run was served", big)
	}
	if err := p.Commit(big); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// Retire it whole: one 16-page entry listed BEYOND the blocked
	// backlog, eligible (its interval starts above the pin).
	runPages := make([]node.UnitID, 16)
	for i := range runPages {
		runPages[i] = big + node.UnitID(i)
	}
	churn(t, p, runPages...)
	return big, p.meta.Seq, s, stp
}

// TestTargetedTakeServesBlockedShadowedRun is the end-to-end
// absorption pin (REQ-reclaim-targeted): DURING the pin, multi-page
// demand whose chase budget-stops against the blocked backlog
// consumes the eligible run listed beyond it — whole, prefix
// reallocated, remainder re-listed established-safe — records a
// durable CONSUMED marker, and after recovery the marker still
// suppresses the target: the remainder serves next, no walk yields a
// marker, and no drain ever re-pools the reallocated prefix.
func TestTargetedTakeServesBlockedShadowedRun(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, bigSeq, s, stp := seedBlockedRun(t, p, nil)
	released := false
	defer func() {
		if !released {
			s.Release(stp)
		}
	}()
	wantKey := markerKey{seq: bigSeq, first: big, count: 16}

	id, buf := p.AllocRun(8)
	buf[0] = 0x01
	if id != big {
		t.Fatalf("8-page demand served at %d, want the shadowed run's prefix %d", id, big)
	}
	if len(p.pendingMk) != 1 || p.pendingMk[0] != wantKey {
		t.Fatalf("pending marker %+v, want [%+v]", p.pendingMk, wantKey)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	if len(p.pendingMk) != 0 {
		t.Fatalf("pending markers survived adoption: %+v", p.pendingMk)
	}
	if _, ok := p.consumedMk[wantKey]; !ok {
		t.Fatal("suppression key gone after adoption — the durable marker no longer suppresses its target")
	}

	// Recovery: rebuild every in-memory structure from the durable
	// chain alone. The marker must reconstruct the suppression.
	p.loadRPL()
	if _, ok := p.consumedMk[wantKey]; !ok {
		t.Fatal("recovery did not rebuild the marker's suppression")
	}
	// The durable marker itself lists no pages: no listed walk ever
	// yields a marker entry.
	p.walkListed(0, p.headSkip, func(e rplEntry) {
		if e.isMarker() {
			t.Fatalf("marker surfaced in a listed walk: %+v", e)
		}
	})

	// Post-recovery demand keeps serving from beyond the blocked
	// backlog (the compose peel may lawfully have nibbled the pooled
	// remainder, so its exact identity is not pinned); the consumed
	// prefix must never surface again, drains included.
	id2, buf2 := p.AllocRun(8)
	buf2[0] = 0x01
	if id2 < big+8 && id2+node.UnitID(8) > big {
		t.Fatalf("post-recovery demand re-served consumed pages at %d (prefix [%d,%d))", id2, big, big+8)
	}
	p.MaintDrainLog()
	for _, r := range p.freePool {
		lo, hi := r.first, r.first+node.UnitID(r.n)
		if lo < big+8 && hi > big {
			t.Fatalf("drain re-pooled consumed pages: run [%d,%d) overlaps reallocated [%d,%d)", lo, hi, big, big+8)
		}
	}
	p.Abort()

	// Marker lap-death: once the pin releases, consumption laps the
	// chain; every marker dies as the cursor passes it — through
	// segment consumption or the replaced head's dropped prefix — and
	// its suppression key MUST die with it (the one-lap bound; a
	// surviving key is the slow leak of a long-lived engine).
	s.Release(stp)
	released = true
	prev := churn(t, p)
	clean := false
	for i := 0; i < 20 && !clean; i++ {
		// A whole-log drain laps the cursor to the end each batch, so
		// the marker's segment is consumed within a couple of commits
		// (the pulled pages re-list coalesced — ordinary accounting).
		id, b := p.AllocRun(1)
		b[0] = 0x01
		p.MaintDrainLog()
		p.Retire(prev)
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		prev = id
		markers := 0
		for _, seg := range p.rpl {
			for _, e := range seg.entries {
				if e.isMarker() {
					markers++
				}
			}
		}
		clean = markers == 0
	}
	if !clean {
		t.Fatal("markers never lapped out of the chain under pin-free churn")
	}
	if len(p.consumedMk) != 0 || len(p.pendingMk) != 0 {
		t.Fatalf("suppression keys outlived their markers: consumed=%d pending=%d", len(p.consumedMk), len(p.pendingMk))
	}
}

// TestTargetedTakeRollbackRetracts pins the savepoint contract
// (REQ-reclaim-targeted): a rolled-back take retracts its suppression
// together with the un-pulled pages — the target is immediately
// consumable again — and a batch abort discards the pending set
// whole, leaving no durable marker behind.
func TestTargetedTakeRollbackRetracts(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, bigSeq, s, stp := seedBlockedRun(t, p, nil)
	defer s.Release(stp)
	wantKey := markerKey{seq: bigSeq, first: big, count: 16}

	sp := p.Save()
	if id, buf := p.AllocRun(8); id != big {
		t.Fatalf("take served %d, want %d", id, big)
	} else {
		buf[0] = 0x01
	}
	p.RollbackTo(sp)
	if len(p.pendingMk) != 0 {
		t.Fatalf("rollback left pending markers: %+v", p.pendingMk)
	}
	if _, ok := p.consumedMk[wantKey]; ok {
		t.Fatal("rollback left the target suppressed — a durable marker would record a take that never happened")
	}

	// Un-suppressed means takeable again in the same batch.
	if id, buf := p.AllocRun(8); id != big {
		t.Fatalf("post-rollback take served %d, want %d", id, big)
	} else {
		buf[0] = 0x01
	}
	p.Abort()
	if len(p.pendingMk) != 0 {
		t.Fatalf("abort left pending markers: %+v", p.pendingMk)
	}
	if _, ok := p.consumedMk[wantKey]; ok {
		t.Fatal("abort left the target suppressed")
	}

	// The chain is untouched: a fresh batch takes the same target and
	// publishes exactly one durable marker.
	id, buf := p.AllocRun(8)
	buf[0] = 0x01
	if id != big {
		t.Fatalf("post-abort take served %d, want %d", id, big)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	markers := 0
	for _, seg := range p.rpl {
		for _, e := range seg.entries {
			if e.isMarker() {
				markers++
			}
		}
	}
	if markers != 1 {
		t.Fatalf("chain holds %d markers, want exactly 1", markers)
	}
}

// TestTargetedSuppressionInBatch pins the batch-local suppression
// (REQ-reclaim-targeted): from the take onward — before any durable
// marker exists — the batch's own walks treat the target as consumed:
// the whole-log drain never re-pools it, the reclaimability probe
// refuses its reallocated prefix even at an infinite floor, and the
// backlog accounting excludes it.
func TestTargetedSuppressionInBatch(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, _, s, stp := seedBlockedRun(t, p, nil)
	defer s.Release(stp)

	if !p.maintPageReclaimable(big, func() uint64 { return ^uint64(0) }) {
		t.Fatal("sanity: the listed run's first page should probe reclaimable before the take")
	}
	listedBefore := p.sumListed()

	id, buf := p.AllocRun(8)
	buf[0] = 0x01
	if id != big {
		t.Fatalf("take served %d, want %d", id, big)
	}

	// The reallocated prefix must probe unreclaimable NOW, durable
	// marker or not: a release green-lit here would truncate over the
	// pages just handed out.
	if p.maintPageReclaimable(big, func() uint64 { return ^uint64(0) }) {
		t.Fatal("reallocated prefix of a pending take probes reclaimable — a tail release would truncate live pages")
	}
	if got := p.sumListed(); got != listedBefore-16 {
		t.Fatalf("backlog accounting: %d listed after the take, want %d (target's 16 pages consumed)", got, listedBefore-16)
	}

	// The same batch's whole-log drain must not re-pool the target:
	// its remainder is pool-resident exactly once, its prefix never.
	p.MaintDrainLog()
	cover := func(pid node.UnitID) int {
		n := 0
		for _, r := range p.freePool {
			if pid >= r.first && pid < r.first+node.UnitID(r.n) {
				n++
			}
		}
		return n
	}
	if n := cover(big); n != 0 {
		t.Fatalf("served page %d pool-covered %d times after drain, want 0", big, n)
	}
	if n := cover(big + 8); n != 1 {
		t.Fatalf("remainder page %d pool-covered %d times after drain, want exactly 1", big+8, n)
	}
	p.Abort()
}

// TestMissDrainsEligibleBacklog pins the UNBOUNDED chase
// (REQ-reclaim-targeted, REQ-reclaim-consume): at no-pin steady state
// a contiguity miss drains the entire eligible backlog into the pool
// — the drain is the free-space coalescer and the backlog's governor,
// and a re-introduced pull-count bound fails here loudly. With
// nothing beyond the chase's reach, no targeted take fires and no
// marker is recorded.
func TestMissDrainsEligibleBacklog(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// 200 non-adjacent listed singles, no pins, no big run anywhere.
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	var ids []node.UnitID
	for i := 0; i < 400; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		ids = append(ids, id)
	}
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	var evens []node.UnitID
	for i := 0; i < len(ids); i += 2 {
		evens = append(evens, ids[i])
	}
	churn(t, p, evens...)

	hw := p.highWater
	id, b := p.AllocRun(4)
	b[0] = 0x01
	if id < hw {
		t.Fatalf("4-page demand served at %d below the frontier — no 4-run exists", id)
	}
	pooled := 0
	for _, r := range p.freePool {
		pooled += r.n
	}
	if pooled != len(evens) {
		t.Fatalf("contiguity miss pooled %d pages, want the whole eligible backlog %d — the chase is bounded", pooled, len(evens))
	}
	if len(p.pendingMk) != 0 {
		t.Fatalf("a no-pin miss recorded a take: %+v", p.pendingMk)
	}

	// Single-page demand serves from the pool the drain just filled.
	hw = p.highWater
	if id, b := p.AllocRun(1); id >= hw {
		t.Fatalf("single-page demand went to the frontier at %d with %d pages pooled", id, pooled)
	} else {
		b[0] = 0x01
	}
	p.Abort()
}

// TestTargetedTakeRespectsCircuitBar pins take-time placeability
// (REQ-reclaim-targeted): a candidate inside a defrag circuit's
// barred window fails validation — no entry consumed, no marker, the
// demand goes to the frontier — while a caller whose placement is
// exempt from the circuit bar (compaction: its bound is set) takes
// it, judged by the same clip that will place the pages.
func TestTargetedTakeRespectsCircuitBar(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, _, s, stp := seedBlockedRun(t, p, nil)
	defer s.Release(stp)

	p.SetCircuitExclusions([]node.UnitRange{{Lo: big, Hi: big + 16}})
	hw := p.highWater
	id, buf := p.AllocRun(8)
	buf[0] = 0x01
	if id < hw {
		t.Fatalf("barred candidate served at %d — the take ignored the circuit bar", id)
	}
	if len(p.pendingMk) != 0 {
		t.Fatalf("a refused take still consumed an entry: %+v", p.pendingMk)
	}

	// Compaction's exemption composes: with its bound set (above the
	// run), the circuit windows do not bind this caller's placement,
	// so the same candidate serves from the standing scan memo (bars
	// are evaluated live at take time).
	p.SetMaintBound(big + 200)
	id2, buf2 := p.AllocRun(8)
	buf2[0] = 0x01
	if id2 != big {
		t.Fatalf("compaction-exempt take served %d, want %d", id2, big)
	}
	if len(p.pendingMk) != 1 {
		t.Fatalf("compaction-exempt take recorded %d markers, want 1", len(p.pendingMk))
	}
	p.ClearMaintPlacement()
	p.SetCircuitExclusions(nil)
	p.Abort()
}

// TestPoolNormInvariant pins normalization: sorted by first, adjacent
// runs merged, tombstones dropped, the consumed head compacted, and
// poolMaxRun exact after the pass.
func TestPoolNormInvariant(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	setPool(p, []freeRun{{first: 40, n: 2}, {first: 10, n: 3}, {first: 13, n: 4}, {first: 30, n: 0}, {first: 42, n: 1}})
	p.poolNorm()
	want := []freeRun{{first: 10, n: 7}, {first: 40, n: 3}}
	if len(p.freePool) != len(want) {
		t.Fatalf("normalized to %v, want %v", p.freePool, want)
	}
	for i, r := range want {
		if p.freePool[i] != r {
			t.Fatalf("normalized to %v, want %v", p.freePool, want)
		}
	}
	if p.poolMaxRun != 7 {
		t.Fatalf("poolMaxRun %d, want 7", p.poolMaxRun)
	}
	if p.poolLo != 0 || !p.poolSorted {
		t.Fatalf("invariant metadata wrong: lo=%d sorted=%v", p.poolLo, p.poolSorted)
	}
	p.Abort()
}

// TestPoolCoalescingStopsChase pins contiguity-chase termination: a
// chase over a backlog of ADJACENT singles stops as soon as in-pool
// coalescing assembles the demanded run rather than draining the
// entire backlog.
func TestPoolCoalescingStopsChase(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	var ids []node.UnitID
	for i := 0; i < 200; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		ids = append(ids, id)
	}
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	// Evens then odds in separate commits: every page lists as its
	// own single entry, yet the ids are adjacent ACROSS the two
	// commits — contiguity only normalization can see.
	var evens, odds []node.UnitID
	for i, id := range ids {
		if i%2 == 0 {
			evens = append(evens, id)
		} else {
			odds = append(odds, id)
		}
	}
	churn(t, p, evens...)
	churn(t, p, odds...)

	hw := p.highWater
	id, b := p.AllocRun(4)
	b[0] = 0x01
	if id >= hw {
		t.Fatalf("4-page demand went to the frontier at %d with 200 adjacent pages listed", id)
	}
	if id < ids[0] || id > ids[len(ids)-1] {
		t.Fatalf("served %d outside the freed range [%d,%d]", id, ids[0], ids[len(ids)-1])
	}
	pooled := 0
	for _, r := range p.poolRuns() {
		pooled += r.n
	}
	// The chase must NOT have drained the whole backlog: coalescing
	// stopped it at the first normalization that assembled a 4-run.
	if pooled+4 >= 200 {
		t.Fatalf("chase pooled %d pages of a 200-page backlog — coalescing never stopped it", pooled+4)
	}
	p.Abort()
}

// TestPoolCoalescingBelowNormCadence pins the small-backlog shape of
// the same payoff: with FEWER adjacent singles than the amortized
// normalization cadence, the judge's cadence-gated norm never runs
// and the conservative max-run stays at 1 — only the take's
// sortedness-triggered normalization can surface the assembled
// contiguity. The take's certain-miss guard must therefore run AFTER
// its norm: guarded before it, this demand would go to the frontier
// with the whole adjacent backlog sitting listed.
func TestPoolCoalescingBelowNormCadence(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	// The backlog is DERIVED from the cadence so a retune of the
	// amortization knob cannot silently push it over and hollow this
	// pin into a duplicate of the ≥cadence test above.
	count := poolNormEvery / 4
	const demand = 4
	if count < demand {
		t.Fatalf("fixture: cadence %d leaves a %d-single backlog that cannot hold the %d-page demand", poolNormEvery, count, demand)
	}
	var ids []node.UnitID
	for i := 0; i < count; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		ids = append(ids, id)
	}
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	var evens, odds []node.UnitID
	for i, id := range ids {
		if i%2 == 0 {
			evens = append(evens, id)
		} else {
			odds = append(odds, id)
		}
	}
	churn(t, p, evens...)
	churn(t, p, odds...)
	hw := p.highWater
	id, b := p.AllocRun(demand)
	b[0] = 0x01
	if id >= hw {
		t.Fatalf("%d-page demand went to the frontier at %d with %d adjacent pages listed", demand, id, len(ids))
	}
	if id < ids[0] || id > ids[len(ids)-1] {
		t.Fatalf("served %d outside the freed range [%d,%d]", id, ids[0], ids[len(ids)-1])
	}
	p.Abort()
}

// TestPoolInvariantMetadata pins the two payoff invariants the
// normalization tests cannot see: poolAdd grows the conservative
// max-run at the append (a fresh run must be servable through the
// fast path before any normalization), and a front full-consume
// advances the consumed head (the front-biased O(1) repeat-take).
func TestPoolInvariantMetadata(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// Real pages so the frontier clamp does not clip the fixture.
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	base, bb := p.AllocRun(32)
	bb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.poolReset()
	p.poolAdd(base, 8)
	if !p.poolHas(8) {
		t.Fatal("a freshly added 8-run is not servable — poolMaxRun did not grow at the append")
	}

	p.poolReset()
	p.poolAdd(base, 4)
	p.poolAdd(base+8, 4)
	p.poolNorm()
	if id, ok := p.poolTake(4); !ok || id != base {
		t.Fatalf("front take = (%d, %v), want (%d, true)", id, ok, base)
	}
	if p.poolLo != 1 {
		t.Fatalf("front full-consume left poolLo at %d — the consumed head did not advance", p.poolLo)
	}
	p.Abort()
}

// TestServableSubrangeAcrossBar pins unbarred-tail serving: a pooled
// run that STARTS inside an interior bar (a circuit window) serves its
// unbarred tail — prefix-only clipping would refuse it wholly, turning
// in-pool merges across a bar's edge into unservable space and the
// chase back into a whole-log drain.
func TestServableSubrangeAcrossBar(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	base, bb := p.AllocRun(32)
	bb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// One merged run straddling OUT of the barred window: pages
	// [base, base+10) inside the bar, [base+10, base+18) beyond it.
	p.SetCircuitExclusions([]node.UnitRange{{Lo: base - 2, Hi: base + 10}})
	p.poolReset()
	p.poolAdd(base, 18)
	p.poolNorm()
	if !p.poolHas(4) {
		t.Fatal("the unbarred tail is not reported servable")
	}
	id, ok := p.poolTake(4)
	if !ok || id != base+10 {
		t.Fatalf("take = (%d, %v), want the first unbarred page (%d, true)", id, ok, base+10)
	}
	// The barred head stays pooled whole; the taken range is gone.
	pooled := 0
	for _, r := range p.poolRuns() {
		if r.n > 0 && r.first < base+10 && r.first+node.UnitID(r.n) > base+10 {
			t.Fatalf("run %v still spans the served boundary", r)
		}
		pooled += r.n
	}
	if pooled != 14 {
		t.Fatalf("pool holds %d pages after the take, want 14 (18 - 4, nothing lost)", pooled)
	}
	// An INTERIOR bar splits one run into two fitting subranges:
	// first-fit takes the first in address order and stops there —
	// walking on would let a later fit overwrite it.
	p.SetCircuitExclusions([]node.UnitRange{{Lo: base + 6, Hi: base + 10}})
	p.poolReset()
	p.poolAdd(base, 18)
	p.poolNorm()
	if id, ok := p.poolTake(4); !ok || id != base {
		t.Fatalf("first-fit across an interior bar = (%d, %v), want the first subrange at %d", id, ok, base)
	}
	p.SetCircuitExclusions(nil)
	p.Abort()
}

// TestPoolDrainRegionStaleHeadConservation pins the drain against the
// stale-consumed-head leak class: draining a range that holds only a
// tombstone, with poolLo advanced past a consumed head, must return
// no ids and lose no live page. A hand-rolled rebuild once dropped
// the tombstone and shifted a LIVE run below the stale poolLo —
// invisible to every walker: never re-listed, drained, or released.
// poolExcise forecloses the class structurally (it walks from poolLo
// and resets it); this is the regression net over that guarantee.
func TestPoolDrainRegionStaleHeadConservation(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	base, bb := p.AllocRun(32)
	bb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// Both tombstone kinds live in the input: a consumed head (poolLo
	// advanced past it) and a COUNTED interior tombstone outside the
	// drained range — the drain must drop both (it resets poolLo and
	// poolDeadN, which is exact only if no zero-length run survives).
	p.poolReset()
	p.poolAdd(base, 4)
	p.poolAdd(base+8, 3)
	p.poolAdd(base+20, 5)
	p.poolAdd(base+30, 3)
	p.poolNorm()
	if id, ok := p.poolTake(5); !ok || id != base+20 {
		t.Fatalf("interior take = (%d, %v), want (%d, true)", id, ok, base+20)
	}
	if p.poolDeadN != 1 {
		t.Fatalf("fixture: deadN %d, want the interior tombstone counted", p.poolDeadN)
	}
	if id, ok := p.poolTake(4); !ok || id != base {
		t.Fatalf("head take = (%d, %v), want (%d, true)", id, ok, base)
	}
	if p.poolLo != 1 {
		t.Fatalf("fixture: poolLo %d, want the tombstoned head consumed", p.poolLo)
	}
	// The drained range straddles the head tombstone from below:
	// nothing live is inside it, so the drain must return no ids and
	// every live page must stay visible.
	ids := p.PoolDrainRegion(base-1, base+4)
	if len(ids) != 0 {
		t.Fatalf("drained %d ids from a range holding only a tombstone", len(ids))
	}
	pooled := 0
	for _, r := range p.poolRuns() {
		pooled += r.n
	}
	if pooled != 6 {
		t.Fatalf("pool shows %d pages after the drain, want 6 — a live run fell below the consumed head", pooled)
	}
	for _, r := range p.freePool {
		if r.n == 0 {
			t.Fatalf("drain left a zero-length run in the pool: %v — poolDeadN's reset is no longer exact", p.freePool)
		}
	}
	p.Abort()
}

// TestBestFitPicksSmallestSubrange pins REQ-maint-defrag's
// preservation at SUBRANGE granularity: under best-fit placement a
// run split by interior bars offers several servable subranges, and
// the walk must keep looking past the first fit for the smallest —
// breaking on first-fit would split a large subrange (or a whole
// other run) while a perfect fit sits later in the same run.
func TestBestFitPicksSmallestSubrange(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	base, bb := p.AllocRun(128)
	bb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// Run A [base, base+80) split by two circuit windows into
	// subranges of 30, 10, and 0-tail; run B [base+85, base+100) is
	// an unbroken 15. The perfect fit for n=10 is A's middle
	// subrange.
	p.SetCircuitExclusions([]node.UnitRange{
		{Lo: base + 30, Hi: base + 40},
		{Lo: base + 50, Hi: base + 80},
	})
	p.SetBestFitPlacement()
	p.poolReset()
	p.poolAdd(base, 80)
	p.poolAdd(base+85, 15)
	id, ok := p.poolTake(10)
	if !ok || id != base+40 {
		t.Fatalf("best-fit take = (%d, %v), want the perfect 10-page subrange at %d (breaking the 15 at %d violates the preservation)", id, ok, base+40, base+85)
	}
	// The mid-run take is a three-way split: the head stays in place,
	// the tail re-pools at its TRUE address (just past the served
	// range), nothing else moves.
	p.poolNorm()
	got := map[node.UnitID]int{}
	for _, r := range p.poolRuns() {
		if r.n > 0 {
			got[r.first] = r.n
		}
	}
	want := map[node.UnitID]int{base: 40, base + 50: 30, base + 85: 15}
	if len(got) != len(want) {
		t.Fatalf("pool after the split take: %v, want %v", got, want)
	}
	for first, n := range want {
		if got[first] != n {
			t.Fatalf("pool after the split take: %v, want %v", got, want)
		}
	}
	// Across runs: the smallest fit lives in a LATER run, and the
	// first run's fit must not win by order.
	p.poolReset()
	p.poolAdd(base, 30)
	p.poolAdd(base+85, 10)
	if id, ok := p.poolTake(10); !ok || id != base+85 {
		t.Fatalf("cross-run best-fit take = (%d, %v), want the exact 10 at %d", id, ok, base+85)
	}
	// Tie: two equal smallest fits — the earlier in address order
	// wins (strictly smaller replaces, equal never does).
	p.poolReset()
	p.poolAdd(base, 10)
	p.poolAdd(base+85, 10)
	if id, ok := p.poolTake(10); !ok || id != base {
		t.Fatalf("tie-break best-fit take = (%d, %v), want the lower-address 10 at %d", id, ok, base)
	}
	p.ClearMaintPlacement()
	p.SetCircuitExclusions(nil)
	p.Abort()
}

// TestServeKeepsPoolServingInvariant pins the serve paths as
// invariant-preserving: a take edits its run in place (order kept, no
// renormalization at the next take), a full interior consume leaves a
// COUNTED tombstone, and only the canonical-form path (poolNormed)
// compacts. The observable is the invariant metadata itself — a serve
// path regressed to append-and-resort, or a take that renormalizes
// per call, flips it.
func TestServeKeepsPoolServingInvariant(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	base, bb := p.AllocRun(64)
	bb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.poolReset()
	p.poolAdd(base, 2)
	p.poolAdd(base+10, 6)
	p.poolAdd(base+20, 4)
	p.poolAdd(base+30, 8)
	p.poolNorm()

	// Interior exact fit: the run tombstones in place and is counted.
	if id, ok := p.poolTake(6); !ok || id != base+10 {
		t.Fatalf("take(6) = (%d, %v), want (%d, true)", id, ok, base+10)
	}
	if p.poolDeadN != 1 || !p.poolSorted || len(p.freePool) != 4 || p.freePool[1].n != 0 {
		t.Fatalf("interior exact fit left deadN=%d sorted=%v pool=%v — want a counted in-place tombstone",
			p.poolDeadN, p.poolSorted, p.freePool)
	}

	// Front-biased partial take: the remainder replaces the run in
	// place — sorted stays true and NO normalization ran (a per-take
	// renorm would have compacted the tombstone and reset deadN).
	if id, ok := p.poolTake(3); !ok || id != base+20 {
		t.Fatalf("take(3) = (%d, %v), want (%d, true)", id, ok, base+20)
	}
	if p.poolDeadN != 1 || !p.poolSorted || len(p.freePool) != 4 {
		t.Fatalf("partial take renormalized or appended: deadN=%d sorted=%v pool=%v",
			p.poolDeadN, p.poolSorted, p.freePool)
	}
	if p.freePool[2] != (freeRun{first: base + 23, n: 1}) {
		t.Fatalf("remainder not edited in place: %v", p.freePool)
	}

	// Head full consume: the consumed head advances past the serve's
	// tombstone AND the interior one now adjacent to it.
	if id, ok := p.poolTake(2); !ok || id != base {
		t.Fatalf("take(2) = (%d, %v), want (%d, true)", id, ok, base)
	}
	if p.poolLo != 2 {
		t.Fatalf("head full-consume left poolLo=%d, want 2", p.poolLo)
	}

	// The canonical-form path compacts: no tombstones, metadata reset,
	// exactly the surviving pages.
	got := p.poolNormed()
	want := []freeRun{{first: base + 23, n: 1}, {first: base + 30, n: 8}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("canonical form = %v, want %v", got, want)
	}
	if p.poolDeadN != 0 || p.poolLo != 0 || !p.poolSorted {
		t.Fatalf("canonical form left deadN=%d lo=%d sorted=%v", p.poolDeadN, p.poolLo, p.poolSorted)
	}
	p.Abort()
}

// TestTombstoneBoundForcesCompaction pins the accumulation bound:
// interior tombstones ride until poolNormEvery of them exist, and the
// take that would exceed the bound compacts first — un-counted
// tombstones (or an early-return that ignores the count) let the
// serve scan degrade without limit.
func TestTombstoneBoundForcesCompaction(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	base, bb := p.AllocRun(256)
	bb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// A 1-page head run every take skips, then poolNormEvery+1
	// interior 2-runs spaced so normalization cannot merge them.
	p.poolReset()
	p.poolAdd(base, 1)
	for i := 0; i <= poolNormEvery; i++ {
		p.poolAdd(base+node.UnitID(2+3*i), 2)
	}
	p.poolNorm()

	for i := 0; i < poolNormEvery; i++ {
		if _, ok := p.poolTake(2); !ok {
			t.Fatalf("take %d failed with runs still pooled", i)
		}
	}
	if p.poolDeadN != poolNormEvery {
		t.Fatalf("deadN=%d after %d interior exact fits, want %d", p.poolDeadN, poolNormEvery, poolNormEvery)
	}
	lenBefore := len(p.freePool)
	if _, ok := p.poolTake(2); !ok {
		t.Fatal("bound-crossing take failed")
	}
	if len(p.freePool) >= lenBefore {
		t.Fatalf("bound-crossing take did not compact: len %d -> %d", lenBefore, len(p.freePool))
	}
	if p.poolDeadN != 1 {
		t.Fatalf("deadN=%d after the post-compaction serve, want 1", p.poolDeadN)
	}
	p.Abort()
}

// TestBarredHeadStaysPooledOnExactTailServe pins the serve arm where
// the servable subrange runs exactly to the run's end: the barred
// head must survive in place — dropping the run wholesale leaks the
// head's pages from every walker (conservation).
func TestBarredHeadStaysPooledOnExactTailServe(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	base, bb := p.AllocRun(32)
	bb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.SetCircuitExclusions([]node.UnitRange{{Lo: base, Hi: base + 10}})
	p.poolReset()
	p.poolAdd(base, 14)
	p.poolNorm()
	if id, ok := p.poolTake(4); !ok || id != base+10 {
		t.Fatalf("take(4) = (%d, %v), want the unbarred tail (%d, true)", id, ok, base+10)
	}
	if len(p.freePool) != 1 || p.freePool[0] != (freeRun{first: base, n: 10}) {
		t.Fatalf("barred head not preserved in place: %v", p.freePool)
	}
	if !p.poolSorted || p.poolDeadN != 0 {
		t.Fatalf("exact-tail serve dirtied the invariant: sorted=%v deadN=%d", p.poolSorted, p.poolDeadN)
	}
	p.SetCircuitExclusions(nil)
	p.Abort()
}

// TestTargetedTakeAcceptsLaterSubrange pins the judge/place agreement
// for targeted consumption: a candidate whose FIRST servable subrange
// is too small but whose later subrange fits must be taken — judging
// only the first subrange refused targets poolTake would place, and
// the demand grew the frontier past an eligible listed entry.
func TestTargetedTakeAcceptsLaterSubrange(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, _, s, stp := seedBlockedRun(t, p, nil)
	defer s.Release(stp)

	// An interior bar splits the 16-page target into a 2-page head
	// subrange and an 8-page tail subrange; the 8-page demand fits
	// only the tail (the sibling bar test proves no other 8-run is
	// reachable: under a full bar the same demand grows the frontier).
	p.SetCircuitExclusions([]node.UnitRange{{Lo: big + 2, Hi: big + 8}})
	hw := p.highWater
	id, buf := p.AllocRun(8)
	buf[0] = 0x01
	if id >= hw {
		t.Fatalf("demand grew the frontier at %d — the eligible target's fitting tail subrange was refused", id)
	}
	if id != big+8 {
		t.Fatalf("served %d, want the target's unbarred tail at %d", id, big+8)
	}
	if len(p.pendingMk) != 1 {
		t.Fatalf("targeted take recorded %d markers, want 1", len(p.pendingMk))
	}
	p.SetCircuitExclusions(nil)
	p.Abort()
}

// TestRollbackRestoresPoolVerbatim pins the raw savepoint capture:
// Save copies the pool WITH its invariant metadata and RollbackTo
// restores both verbatim — normalizing at capture re-ran the full
// O(pool) pass once per update, and restoring canonical flags over a
// non-canonical copy would break the metadata's meaning.
func TestRollbackRestoresPoolVerbatim(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	base, bb := p.AllocRun(32)
	bb[0] = 0x01
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// A non-canonical live state on ALL three axes: an advanced
	// consumed head (the capture must copy the WHOLE slice so the
	// captured poolLo stays index-aligned — a live-runs-only capture
	// silently drops everything below it on restore), a counted
	// interior tombstone, and an out-of-order append.
	p.poolReset()
	p.poolAdd(base, 2)
	p.poolAdd(base+4, 2)
	p.poolAdd(base+10, 4)
	p.poolAdd(base+16, 2)
	p.poolNorm()
	if id, ok := p.poolTake(2); !ok || id != base {
		t.Fatalf("head take = (%d, %v), want (%d, true)", id, ok, base)
	}
	if id, ok := p.poolTake(4); !ok || id != base+10 {
		t.Fatalf("interior take = (%d, %v), want (%d, true)", id, ok, base+10)
	}
	p.poolAdd(base+20, 3) // out of order: poolSorted drops
	wantPool := append([]freeRun(nil), p.freePool...)
	wantLo, wantSorted, wantDead, wantMax := p.poolLo, p.poolSorted, p.poolDeadN, p.poolMaxRun
	if wantLo == 0 || wantDead == 0 || wantSorted {
		t.Fatalf("fixture not non-canonical: lo=%d deadN=%d sorted=%v", wantLo, wantDead, wantSorted)
	}

	sp := p.Save()
	// Capture must NOT have normalized the live pool.
	if p.poolSorted != wantSorted || p.poolDeadN != wantDead || len(p.freePool) != len(wantPool) {
		t.Fatalf("Save normalized the live pool: sorted=%v deadN=%d len=%d", p.poolSorted, p.poolDeadN, len(p.freePool))
	}
	if _, ok := p.poolTake(3); !ok {
		t.Fatal("post-save take failed")
	}
	p.RollbackTo(sp)

	if p.poolLo != wantLo || p.poolSorted != wantSorted || p.poolDeadN != wantDead || p.poolMaxRun != wantMax {
		t.Fatalf("metadata not restored verbatim: lo=%d sorted=%v deadN=%d maxRun=%d, want %d/%v/%d/%d",
			p.poolLo, p.poolSorted, p.poolDeadN, p.poolMaxRun, wantLo, wantSorted, wantDead, wantMax)
	}
	if len(p.freePool) != len(wantPool) {
		t.Fatalf("pool not restored: %v, want %v", p.freePool, wantPool)
	}
	for i, r := range wantPool {
		if p.freePool[i] != r {
			t.Fatalf("pool not restored: %v, want %v", p.freePool, wantPool)
		}
	}
	p.Abort()
}

// TestTargetedTakeRefusesAboveAnchor pins the anchor half of the
// take's eligibility (the reclaim gate's anchor bound): under
// anchored sync an entry retired after the last checkpoint is listed
// beyond the cursor yet still referenced by the anchor state, and a
// take that served it would hand out pages a crash rolled back to the
// anchor still reads. The fixture arms the take (the blocked backlog),
// consumes the one eligible run through it, then presents a demand
// the above-anchor decoy could serve: the candidate pass must not
// list the decoy and the demand must not land on it.
func TestTargetedTakeRefusesAboveAnchor(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS(), Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, _, s, stp := seedBlockedRun(t, p, func() {
		if err := p.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	})
	defer s.Release(stp)
	// The eligible run's retirement is anchored, the decoy's below
	// will not be.
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	// The decoy: born under the lagging pin (so no pin blocks it),
	// larger than the eligible run so no take serves it here,
	// committed and anchored, then retired in a commit the anchor
	// does not cover.
	decoy, db := p.AllocRun(32)
	db[0] = 0x01
	if err := p.Commit(decoy); err != nil {
		t.Fatal(err)
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 32; i++ {
		p.Retire(decoy + node.UnitID(i))
	}
	keep, kb := p.AllocRun(1)
	kb[0] = 0x01
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	anchor := p.anchorSeq()
	if anchor >= p.meta.Seq {
		t.Fatal("fixture: the decoy's retirement is anchored")
	}

	// One batch: the eligible run whole through the take (its prefix,
	// then its pooled remainder), then a demand only an above-anchor
	// entry is large enough to serve as a candidate.
	a, ab := p.AllocRun(8)
	ab[0] = 0x01
	if a > big || a+8 <= big {
		// The listed run may be the eligible run coalesced with an
		// adjacent retired churn page; the demand must land on it.
		t.Fatalf("8-page demand served at %d, want a run holding the eligible run %d", a, big)
	}
	_, bb := p.AllocRun(8)
	bb[0] = 0x01
	c, cb := p.AllocRun(8)
	cb[0] = 0x01
	if c >= decoy && c < decoy+32 {
		t.Fatalf("demand served the above-anchor run at %d: pages the anchor state (seq %d) still references", c, anchor)
	}
	if !p.scanValid {
		t.Fatal("fixture: no targeted pass armed this batch")
	}
	for _, cand := range p.scanCands {
		if cand.ent.seq > anchor {
			t.Fatalf("candidate pass lists an entry retired at seq %d above the anchor %d", cand.ent.seq, anchor)
		}
	}
	p.Abort()
}

// TestScanCandsRespectCursor pins the targeted take's candidate
// build at its cursor lower bound (WHITE-BOX): entries at positions
// the FIFO cursor has consumed past are pool-resident already, and a
// take that listed one again would poolAdd a pulled run a second
// time. The fixture pulls one entry (advancing the in-segment cursor),
// then asserts the candidate set holds exactly the entries at or after
// the cursor.
func TestScanCandsRespectCursor(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var prevA, prevB node.UnitID
	for i := 0; i < 4; i++ {
		a, ab := p.AllocRun(2)
		ab[0] = 0x09
		k1, kb1 := p.AllocRun(1)
		kb1[0] = 0x09
		b, bb := p.AllocRun(2)
		bb[0] = 0x09
		if prevA != 0 {
			p.Retire(prevA)
			p.Retire(prevA + 1)
			p.Retire(prevB)
			p.Retire(prevB + 1)
		}
		prevA, prevB = a, b
		if err := p.Commit(k1); err != nil {
			t.Fatal(err)
		}
	}
	if p.pullOne() != pulled {
		t.Fatal("nothing pulled")
	}
	if p.cursorEnt == 0 && p.cursorSeg == 0 {
		t.Fatal("fixture did not advance the cursor")
	}
	p.gateAnchor, p.gatePins, p.gateValid = p.meta.Seq+1, nil, true
	p.buildScanCands()
	if len(p.scanCands) == 0 {
		t.Fatal("no candidates at all: the second multi-unit entry must be offered")
	}
	for _, c := range p.scanCands {
		if c.si < p.cursorSeg || (c.si == p.cursorSeg && c.ei < p.cursorEnt) {
			t.Fatalf("candidate at (%d,%d) lies behind the cursor (%d,%d) — its pages are already pool-resident", c.si, c.ei, p.cursorSeg, p.cursorEnt)
		}
		if c.ent.count < 2 {
			t.Fatalf("candidate at (%d,%d) has count %d — the multi-page bar dropped", c.si, c.ei, c.ent.count)
		}
	}
	if p.scanSeg != p.cursorSeg || p.scanEnt != p.cursorEnt {
		t.Fatalf("build recorded position (%d,%d), cursor at (%d,%d)", p.scanSeg, p.scanEnt, p.cursorSeg, p.cursorEnt)
	}
	if p.cursorEnt+1 >= len(p.rpl[p.cursorSeg].entries) {
		t.Fatal("fixture: no further entry in the cursor's segment to move past")
	}
	p.cursorEnt++
	p.targetedTake(1 << 20)
	if p.scanSeg != p.cursorSeg || p.scanEnt != p.cursorEnt {
		t.Fatalf("a take after the cursor moved served the stale cache walked from (%d,%d); cursor at (%d,%d)", p.scanSeg, p.scanEnt, p.cursorSeg, p.cursorEnt)
	}
	want := 0
	for si := p.cursorSeg; si < len(p.rpl); si++ {
		for ei := 0; ei < len(p.rpl[si].entries); ei++ {
			if si == p.cursorSeg && ei < p.cursorEnt {
				continue
			}
			if e := p.rpl[si].entries[ei]; !e.isMarker() && e.count >= 2 && !p.consumedEntry(e) {
				want++
			}
		}
	}
	if len(p.scanCands) != want {
		t.Fatalf("rebuilt cache holds %d candidates, the chain lists %d at or after the cursor (%d,%d)", len(p.scanCands), want, p.cursorSeg, p.cursorEnt)
	}
	for _, c := range p.scanCands {
		if c.si < p.cursorSeg || (c.si == p.cursorSeg && c.ei < p.cursorEnt) {
			t.Fatalf("rebuilt cache holds a candidate at (%d,%d) behind the cursor (%d,%d)", c.si, c.ei, p.cursorSeg, p.cursorEnt)
		}
	}
}

// TestScanCandsSurviveBarChange: the memoized targeted pass lists
// candidates by the gate alone, so a bar change leaves it standing —
// every placement setter keeps the cache valid and whole — while each
// take judges the bars binding it live: under a bound, or a circuit
// window, that bars every candidate the take refuses and consumes
// nothing; with the bar lifted the same cache serves the take, lowest
// candidate first.
func TestScanCandsSurviveBarChange(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var prevA, prevB node.UnitID
	for i := 0; i < 4; i++ {
		a, ab := p.AllocRun(2)
		ab[0] = 0x09
		k1, kb1 := p.AllocRun(1)
		kb1[0] = 0x09
		b, bb := p.AllocRun(2)
		bb[0] = 0x09
		if prevA != 0 {
			p.Retire(prevA)
			p.Retire(prevA + 1)
			p.Retire(prevB)
			p.Retire(prevB + 1)
		}
		prevA, prevB = a, b
		if err := p.Commit(k1); err != nil {
			t.Fatal(err)
		}
	}
	p.gateAnchor, p.gatePins, p.gateValid = p.meta.Seq+1, nil, true
	p.buildScanCands()
	n := len(p.scanCands)
	if n == 0 {
		t.Fatal("no candidates at all: the multi-unit entries must be offered")
	}
	lowest, past := p.scanCands[0].ent.first, node.UnitID(0)
	for _, c := range p.scanCands {
		lowest = min(lowest, c.ent.first)
		past = max(past, c.ent.first+node.UnitID(c.ent.count))
	}
	type arm struct {
		name string
		set  func()
	}
	clean := func() { p.ClearMaintPlacement(); p.SetCircuitExclusions(nil) }
	for _, a := range []arm{
		{"SetMaintBound", func() { p.SetMaintBound(lowest) }},
		{"SetBestFitPlacement", func() { p.SetBestFitPlacement() }},
		{"SetCircuitExclusions", func() { p.SetCircuitExclusions([]node.UnitRange{{Lo: lowest, Hi: lowest + 2}}) }},
		{"ClearMaintPlacement", func() { p.SetMaintBound(lowest); p.ClearMaintPlacement() }},
		{"ClearCircuitExclusion", func() { p.SetCircuitExclusions([]node.UnitRange{{Lo: lowest, Hi: past}}); p.SetCircuitExclusions(nil) }},
	} {
		clean()
		a.set()
		if !p.scanValid || len(p.scanCands) != n {
			t.Fatalf("%s: cache valid=%v with %d candidates, want valid with %d", a.name, p.scanValid, len(p.scanCands), n)
		}
	}
	for _, a := range []arm{
		{"bound", func() { p.SetMaintBound(lowest) }},
		{"circuit", func() { p.SetCircuitExclusions([]node.UnitRange{{Lo: lowest, Hi: past}}) }},
	} {
		clean()
		a.set()
		if p.targetedTake(2) {
			t.Fatalf("%s: a take under a bar over every candidate succeeded", a.name)
		}
		if !p.scanValid || len(p.scanCands) != n {
			t.Fatalf("%s: the refused take left the cache valid=%v with %d candidates, want valid with %d", a.name, p.scanValid, len(p.scanCands), n)
		}
	}
	clean()
	if !p.targetedTake(2) {
		t.Fatal("a take with the bars lifted refused")
	}
	if len(p.scanCands) != n-1 {
		t.Fatalf("the take consumed %d candidates, want 1", n-len(p.scanCands))
	}
	for _, c := range p.scanCands {
		if c.ent.first == lowest {
			t.Fatal("the take served a candidate other than the lowest")
		}
	}
}
