package pager

import (
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestMarkerWireRoundTrip pins the CONSUMED-marker wire form
// (REQ-reclaim-log): the discriminator bit rides the count, the
// target's retire seq rides the alloc field, decode accepts a valid
// marker mixed among ordinary entries, and the marker-scoped
// malformed rules reject a masked count of zero and a target seq not
// strictly below the marker's own.
func TestMarkerWireRoundTrip(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	enc := func(entries []rplEntry) []byte {
		buf := make([]byte, p.pageSize)
		encodeRPLSeg(buf, 0, entries)
		return buf
	}
	ok := []rplEntry{
		{seq: 5, first: 100, count: 3, alloc: 0},
		{seq: 7, first: 200, count: 4 | rplMarkerBit, alloc: 5}, // marker: target (5, 200, 4)
		{seq: 7, first: 300, count: 2, alloc: 7},                // established-safe empty interval
	}
	seg, err := p.decodeRPLSeg(9, enc(ok))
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
		if _, err := p.decodeRPLSeg(9, enc(entries)); err == nil {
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
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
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
	p.freePool = []freeRun{{first: 300, n: 1}, {first: 400, n: 1}}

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
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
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

	p.freePool = []freeRun{{first: x, n: 4}}
	if !p.poolHas(4) {
		t.Fatal("unclipped 4-run not reported servable")
	}
	p.SetMaintExclude(x, x+4)
	if p.poolHas(4) {
		t.Fatal("barred run reported servable — the chase would stop on a run poolTake refuses")
	}
	p.ClearMaintBound()

	p.freePool = []freeRun{{first: p.highWater - 2, n: 4}}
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
// its retire seq, and the live pin (the caller releases it).
func seedBlockedRun(t *testing.T, p *Pager) (node.PageID, uint64, *Snap, int) {
	t.Helper()

	// A batch of pre-pin singles: their alloc seqs are unrecorded
	// (tracking engages only under a lagging pin), so once retired
	// they carry alloc 0 — the conservative interval that blocks
	// under any earlier pin.
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	var ids []node.PageID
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
	var evens []node.PageID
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
	runPages := make([]node.PageID, 16)
	for i := range runPages {
		runPages[i] = big + node.PageID(i)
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
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, bigSeq, s, stp := seedBlockedRun(t, p)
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
	if id2 < big+8 && id2+node.PageID(8) > big {
		t.Fatalf("post-recovery demand re-served consumed pages at %d (prefix [%d,%d))", id2, big, big+8)
	}
	p.MaintDrainLog()
	for _, r := range p.freePool {
		lo, hi := r.first, r.first+node.PageID(r.n)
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
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, bigSeq, s, stp := seedBlockedRun(t, p)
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
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, _, s, stp := seedBlockedRun(t, p)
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
	cover := func(pid node.PageID) int {
		n := 0
		for _, r := range p.freePool {
			if pid >= r.first && pid < r.first+node.PageID(r.n) {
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
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// 200 non-adjacent listed singles, no pins, no big run anywhere.
	root, buf := p.AllocRun(1)
	buf[0] = 0x01
	var ids []node.PageID
	for i := 0; i < 400; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		ids = append(ids, id)
	}
	if err := p.Commit(root); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	var evens []node.PageID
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
// it, judged by the same clip that will place the pages. The bar
// change between the two demands also exercises the scan memo's
// reset.
func TestTargetedTakeRespectsCircuitBar(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big, _, s, stp := seedBlockedRun(t, p)
	defer s.Release(stp)

	p.SetCircuitExclusions([]Window{{Lo: big, Hi: big + 16}})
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
	// so the same candidate serves — through the memo reset the bar
	// change performed.
	p.SetMaintBound(big + 200)
	id2, buf2 := p.AllocRun(8)
	buf2[0] = 0x01
	if id2 != big {
		t.Fatalf("compaction-exempt take served %d, want %d", id2, big)
	}
	if len(p.pendingMk) != 1 {
		t.Fatalf("compaction-exempt take recorded %d markers, want 1", len(p.pendingMk))
	}
	p.ClearMaintBound()
	p.SetCircuitExclusions(nil)
	p.Abort()
}
