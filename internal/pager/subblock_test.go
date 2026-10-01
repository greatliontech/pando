package pager

import (
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestSubBlockPeelReserveClosesPhaseGap pins the sub-block serving
// tier's convergence: single-page churn at a sub-block unit under a
// LIVE lagging pin splits every acquired block into a used head and a
// flushed remainder that list one batch apart — the coalescing phase
// gap that grew the file one quartet per batch unboundedly (nothing
// pin-blocked; pure phase). With the peel's servable-block demand the
// file reaches a steady state: high water is EXACTLY flat over the
// second half of the run.
func TestSubBlockPeelReserveClosesPhaseGap(t *testing.T) {
	p, err := Open("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	snap := p.Snapshot()
	stripe := snap.Acquire()
	defer snap.Release(stripe)
	var prev node.UnitID
	var hwMid node.UnitID
	for i := 0; i < 240; i++ {
		nid, b := p.AllocRun(1)
		b[0] = 0x01
		if prev != 0 {
			p.Retire(prev)
		}
		prev = nid
		if err := p.Commit(nid); err != nil {
			t.Fatal(err)
		}
		if i == 119 {
			hwMid = p.HighWater()
		}
	}
	if grew := p.HighWater() - hwMid; grew != 0 {
		t.Fatalf("high water grew %d units over 120 steady-state batches under a lagging pin — the coalescing phase gap is open", grew)
	}
	if p.ReusedUnits() == 0 {
		t.Fatal("no reuse at all: the churn never exercised serving")
	}
}

// TestSubBlockFragChurnConverges pins the measured staggered-churn
// starvation (the frag witness): mixed-size runs with half a
// generation retired one commit late, over a seeded fragmented pool
// at a sub-block unit. Before the peel's servable-block demand the
// width-1 pool runs accumulated linearly and the file grew with
// conservation intact; now the pool reaches a steady state — high
// water is flat over the run's second half.
func TestSubBlockFragChurnConverges(t *testing.T) {
	p, err := Open("", Options{poisonRecycled: true, UnitSize: 2048, MaxSize: 1 << 26, VFS: newMemVFSSized(1 << 26)})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	benchFragmentedPool(p)
	sizes := [...]int{1, 3, 4, 2, 7}
	retireRun := func(id node.UnitID, n int) {
		for u := 0; u < n; u++ {
			p.Retire(id + node.UnitID(u))
		}
	}
	var gen1, gen2 []node.UnitID
	var hwMid node.UnitID
	const iters = 2000
	for i := 0; i < iters; i++ {
		ids := make([]node.UnitID, 0, len(sizes))
		var last node.UnitID
		for _, n := range sizes {
			id, buf := p.AllocRun(n)
			buf[0] = 0x05
			ids = append(ids, id)
			last = id
		}
		for j, id := range gen1 {
			if j%2 == 0 {
				retireRun(id, sizes[j])
			}
		}
		for j, id := range gen2 {
			if j%2 == 1 {
				retireRun(id, sizes[j])
			}
		}
		gen2, gen1 = gen1, ids
		if err := p.Commit(last); err != nil {
			t.Fatal(err)
		}
		p.Snapshot()
		if i == iters/2-1 {
			hwMid = p.HighWater()
		}
	}
	// The seeded comb and the phase transient absorb in the first
	// half; a small slack covers residual settling — divergence is
	// hundreds of units per thousand iterations. (The transient
	// itself is ~2150 units: the pool's own commit-cycling coalesces
	// mates organically — the mate-pairing mechanism that once
	// bounded it 17x tighter measured NET-HARMFUL at production
	// churn and was removed; its blocked re-lists churned the chain
	// for a ~0.2% mate-hit rate.)
	if grew := int(p.HighWater() - hwMid); grew > 32 {
		t.Fatalf("high water grew %d units over %d steady-state iterations — sub-block coalescing is starving", grew, iters/2)
	}
}

// TestBlockedRelistPreservesEmptyInterval pins the blocked-form
// re-list transform's two classes (REQ-reclaim-consume): a
// pin-blocked entry's real interval survives the cycle (original
// alloc), while an established-safe entry re-lists EMPTY — freezing
// its alloc would fabricate a widening interval on established-free
// pages and later pins would wrongly block them. No producer hands
// the transform an empty interval today; the transform carries the
// rule.
func TestBlockedRelistPreservesEmptyInterval(t *testing.T) {
	real := relistBlocked(rplEntry{seq: 7, first: 40, count: 3, alloc: 4}, 9)
	if real.seq != 9 || real.alloc != 4 {
		t.Fatalf("real interval: re-listed as [%d,%d), want [4,9)", real.alloc, real.seq)
	}
	empty := relistBlocked(rplEntry{seq: 7, first: 40, count: 3, alloc: 7}, 9)
	if empty.seq != 9 || empty.alloc != 9 {
		t.Fatalf("empty interval: re-listed as [%d,%d), want the empty [9,9)", empty.alloc, empty.seq)
	}
}

// TestOpenExplicitUnitMismatchRefuses pins the reopen contract: an
// EXPLICITLY requested unit that differs from the file's refuses —
// silently adopting would hand back different geometry than asked —
// while an unset unit adopts the file's.
func TestOpenExplicitUnitMismatchRefuses(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: v.reboot()}); err == nil {
		t.Fatal("an explicit 4096 opened a 1024-unit file by silent adoption")
	}
	p2, err := Open("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	if p2.UnitSize() != 1024 {
		t.Fatalf("unset unit adopted %d, want the file's 1024", p2.UnitSize())
	}
}

// TestReclaimMetricsConsistency pins the observability surface the
// sub-block cost analysis reads: between batches the filtered backlog
// equals the published stat (one definition of "listed"), the raw
// chain count bounds it from above, and the work counters are
// monotone with serving activity accounted.
func TestReclaimMetricsConsistency(t *testing.T) {
	p, err := Open("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var prev ReclaimMetrics
	var prevPrev node.UnitID
	for i := 0; i < 40; i++ {
		id, b := p.AllocRun(1)
		b[0] = 0x01
		if prevPrev != 0 {
			p.Retire(prevPrev)
		}
		prevPrev = id
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
		m := p.Metrics()
		if m.ListedUnits != int(p.ListedUnits()) {
			t.Fatalf("batch %d: Metrics.ListedUnits %d != published backlog %d — two definitions of listed", i, m.ListedUnits, p.ListedUnits())
		}
		if m.ChainEntries < m.ListedEntries || m.ChainUnits < m.ListedUnits {
			t.Fatalf("batch %d: raw chain (%d/%d) below the filtered backlog (%d/%d)", i, m.ChainEntries, m.ChainUnits, m.ListedEntries, m.ListedUnits)
		}
		if m.Pulls < prev.Pulls || m.BlockedMoves < prev.BlockedMoves || m.FrontierAllocs < prev.FrontierAllocs || m.PoolServes < prev.PoolServes {
			t.Fatalf("batch %d: a work counter went backwards", i)
		}
		prev = m
	}
	if prev.PoolServes == 0 && prev.FrontierAllocs == 0 {
		t.Fatal("no demand was served at all: the fixture exercised nothing")
	}

	// The definitional probe: suppress one listed entry (WHITE-BOX, as
	// a targeted take would; nothing commits after) and the two
	// definitions must DIVERGE — Listed* filters suppression, Chain*
	// does not. Without this the walks are identical by construction
	// and the filtered-vs-raw drift this surface once shipped would
	// pass unseen.
	var victim rplEntry
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		if victim.count == 0 {
			victim = e
		}
	})
	if victim.count == 0 {
		t.Fatal("fixture: nothing listed to suppress")
	}
	p.consumedMk[victim.key()] = struct{}{}
	m := p.Metrics()
	if m.ChainUnits <= m.ListedUnits {
		t.Fatalf("suppressed entry: chain %d units must strictly exceed listed %d — the raw and filtered walks are not distinct", m.ChainUnits, m.ListedUnits)
	}
	if want := int(sumListedNow(p)); m.ListedUnits != want {
		t.Fatalf("filtered walk %d units, canonical filtered walk says %d", m.ListedUnits, want)
	}
}

// sumListedNow re-derives the filtered backlog from the in-memory
// cursor — the test-side twin of the canonical walk, for probes taken
// after white-box suppression (the published stat refreshes only at
// publish).
func sumListedNow(p *Pager) uint64 {
	var n uint64
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) { n += uint64(e.count) })
	return n
}

// TestScanCandsRespectCursor pins the targeted take's candidate
// build at its cursor lower bound (WHITE-BOX): entries at positions
// the FIFO cursor has consumed past are pool-resident already, and a
// take that listed one again would poolAdd a pulled run a second
// time. The build is the one encoding of that bound — the cache it
// fills is valid only at the cursor position it was walked from, so
// no candidate can sit behind the cursor. The fixture pulls one
// entry (advancing the in-segment cursor), then asserts the
// candidate set holds exactly the entries at or after the cursor —
// a positive pin beside the negative one, so an emptied candidate
// set cannot pass vacuously.
func TestScanCandsRespectCursor(t *testing.T) {
	p, err := Open("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// Two 2-unit runs per batch, separated by keep units so they
	// cannot coalesce, each retired one commit AFTER its allocation
	// (a same-batch retire nets out under batch-scoped accounting).
	// The final commit therefore lists two multi-page entries; the
	// compose-time reserve prefills of EARLIER commits may consume
	// everything older.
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
	// Pull one entry: the cursor advances within the segment.
	if p.pullOne() != pulled {
		t.Fatal("nothing pulled")
	}
	if p.cursorEnt == 0 && p.cursorSeg == 0 {
		t.Fatal("fixture did not advance the cursor")
	}
	// Force the gate open (white-box): the test pins the cursor
	// bound, not anchoring — a fresh retirement would otherwise sit
	// above the anchor and vanish for the wrong reason.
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
	// The memo is valid only at the cursor position it was walked
	// from: a cache the cursor has moved past is rebuilt by the next
	// take, never consulted (WHITE-BOX: the cursor is moved by hand —
	// within a batch the blocked-budget freeze keeps it still while
	// the cache lives, so no reachable schedule moves it, and the
	// rule is what makes a candidate behind the cursor
	// unrepresentable).
	if p.scanSeg != p.cursorSeg || p.scanEnt != p.cursorEnt {
		t.Fatalf("build recorded position (%d,%d), cursor at (%d,%d)", p.scanSeg, p.scanEnt, p.cursorSeg, p.cursorEnt)
	}
	if p.cursorEnt+1 >= len(p.rpl[p.cursorSeg].entries) {
		t.Fatal("fixture: no further entry in the cursor's segment to move past")
	}
	p.cursorEnt++
	// A demand nothing can satisfy: the take rebuilds and consumes
	// nothing, so the rebuilt set is observable whole.
	p.targetedTake(1 << 20)
	if p.scanSeg != p.cursorSeg || p.scanEnt != p.cursorEnt {
		t.Fatalf("a take after the cursor moved served the stale cache walked from (%d,%d); cursor at (%d,%d)", p.scanSeg, p.scanEnt, p.cursorSeg, p.cursorEnt)
	}
	// The rebuilt set is exactly the multi-page, unconsumed entries
	// listed at or after the moved cursor (the gate is forced open):
	// a positive pin, so the set cannot pass empty for a wrong reason.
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

// TestSubBlockReuseCountsServedUnits pins the reuse counter's
// DENOMINATION at a sub-block unit: the counter advances by units
// SERVED to callers, never by the whole block the acquisition pulled
// — the flushed bump tail contributes nothing. Counting at the
// acquisition site instead (whole blocks) would read 4 here.
func TestSubBlockReuseCountsServedUnits(t *testing.T) {
	p, err := Open("", Options{poisonRecycled: true, UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// List one whole block (4 units at unit 1024): allocate a block,
	// retire it one commit later.
	id, buf := p.AllocRun(4)
	buf[0] = 0x09
	keep, kb := p.AllocRun(4)
	kb[0] = 0x09
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		p.Retire(id + node.UnitID(i))
	}
	keep2, kb2 := p.AllocRun(4)
	kb2[0] = 0x09
	if err := p.Commit(keep2); err != nil {
		t.Fatal(err)
	}
	before := p.ReusedUnits()
	got, gb := p.AllocRun(1) // pulls the whole listed block, serves 1
	gb[0] = 0x09
	if got != id {
		t.Fatalf("run served at %d, want the retired block %d", got, id)
	}
	if r := p.ReusedUnits(); r != before+1 {
		t.Fatalf("sub-block reuse counted %d units, want exactly the 1 served (acquisition-denominated counting reads 4)", r-before)
	}
	p.Abort()
}

// TestScanCandsSurviveBarChange: the memoized targeted pass lists
// candidates by the gate alone, so a bar change leaves it standing —
// every placement setter keeps the cache valid and whole — while each
// take judges the bars binding it live: under a bound, or a circuit
// window, that bars every candidate the take refuses and consumes
// nothing; with the bar lifted the same cache serves the take, lowest
// candidate first.
func TestScanCandsSurviveBarChange(t *testing.T) {
	p, err := Open("", Options{poisonRecycled: true, UnitSize: 4096, MaxSize: 1 << 24, VFS: newMemVFS()})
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
	// Force the gate open (white-box), as the cursor test does: the
	// pin here is the bars' relation to the cache, not anchoring.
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
	// Every arm runs from clean bars: the exclusion and the circuit
	// window compose by precedence in the servable walk, so leftover
	// state would decide which bar a later arm exercises.
	clean := func() { p.ClearMaintPlacement(); p.SetCircuitExclusions(nil) }
	for _, a := range []arm{
		{"SetMaintBound", func() { p.SetMaintBound(lowest) }},
		{"SetBestFitPlacement", func() { p.SetBestFitPlacement() }},
		{"setStepExclusion", func() { p.setStepExclusion(lowest, lowest+2) }},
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
	// Barred everywhere — by the bound, then by a circuit window over
	// every candidate: the take judges live, refuses, consumes nothing.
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
	// Lifted: the same cache serves, lowest first.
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
