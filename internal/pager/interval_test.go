package pager

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// DefragTarget returns the top-scoring pack-worthy window of size `window`
// for single-window chooser assertions in tests.
func (p *Pager) DefragTarget(window int) (lo node.UnitID, free int, ok bool) {
	var outBuf [1]node.UnitRange
	ws, free0 := p.defragTargetsInto(outBuf[:0], window, 1)
	if len(ws) == 0 {
		return 0, 0, false
	}
	return ws[0].Lo, free0, true
}

// churn runs one allocate-retire commit: allocates a fresh root page,
// retires the given ids, commits, publishes. Returns the new page.
func churn(t *testing.T, p *Pager, retire ...node.UnitID) node.UnitID {
	t.Helper()
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	p.Retire(retire...)
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	return id
}

// TestPinAwareReuse pins the interval rule's payoff
// (REQ-reclaim-interval): pages born AFTER a live pin are invisible
// to it and must be reused while the pin is held — the allocation
// frontier stops growing under churn — while a page the pinned state
// references is never handed out until release.
func TestPinAwareReuse(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	seed := churn(t, p)
	s := p.Snapshot()
	stp := s.Acquire()
	pinnedSeq := s.Seq()
	defer func() {
		if stp >= 0 {
			s.Release(stp)
		}
	}()

	// Retire the pinned state's page: its interval covers the pin, so
	// it must stay off-limits for the pin's whole life.
	prev := churn(t, p, seed)

	// Warmup: the pin lags once the anchor passes it (every-commit
	// mode anchors per commit), and alloc tracking engages at the
	// following compose — churn pages born from here carry real
	// alloc seqs.
	for i := 0; i < 4; i++ {
		prev = churn(t, p, prev)
	}
	if !p.trackAllocs {
		t.Fatalf("alloc tracking did not engage under a lagging pin (pinned seq %d, anchor %d)", pinnedSeq, p.anchorSeq())
	}

	// Steady churn while the pin is HELD: born-after pages must
	// recycle, so the frontier stops growing. (Under the old floor
	// rule every one of these rounds grew the file — the 13x pin
	// slope the r1-m2 collection measured.)
	hwBefore := p.highWater
	for i := 0; i < 40; i++ {
		next := churn(t, p, prev)
		if next == seed {
			t.Fatalf("pinned-state page %d handed out while pinned", seed)
		}
		prev = next
	}
	grown := int(p.highWater - hwBefore)
	if grown > 8 {
		t.Fatalf("frontier grew %d pages across 40 churn rounds under a pin — born-after pages are not being reused", grown)
	}

	// Release: the pinned state's page becomes eligible again.
	s.Release(stp)
	stp = -1
	seen := map[node.UnitID]bool{}
	for i := 0; i < 8; i++ {
		next := churn(t, p, prev)
		seen[next] = true
		prev = next
	}
	if !seen[seed] {
		t.Fatalf("released page %d never came back out of the allocator (allocated %v)", seed, seen)
	}
}

// TestPinnedReadsSurviveChurnReuse is the safety half: while churn
// recycles born-after pages under a live pin, the pinned state's
// bytes must stay intact — reuse must never touch a page whose
// interval covers the pin.
func TestPinnedReadsSurviveChurnReuse(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// A recognizable pinned page.
	id, buf := p.AllocRun(1)
	buf[0] = 0x01
	for i := 16; i < len(buf); i++ {
		buf[i] = 0x5A
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	s := p.Snapshot()
	stp := s.Acquire()
	defer s.Release(stp)

	prev := churn(t, p, id) // retire the pinned page under the pin
	reuseBefore := p.ReusedUnits()
	for i := 0; i < 60; i++ {
		prev = churn(t, p, prev)
		got := s.Run(id, 1)
		if got == nil || got[0] != 0x01 || got[len(got)-1] != 0x5A {
			t.Fatalf("pinned page %d bytes changed under churn at round %d", id, i)
		}
	}
	if p.ReusedUnits() == reuseBefore {
		t.Fatal("no reuse happened under the pin — the safety property was not exercised")
	}
}

// TestBlockedRelistPreservesAlloc pins REQ-reclaim-consume's blocked
// path: an entry whose interval covers the pin is re-listed at the
// tail with its ORIGINAL alloc seq — never reused while pinned, and
// eligible again after release because the preserved interval clears.
func TestBlockedRelistPreservesAlloc(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Track from the start: a first pin makes the engine record alloc
	// seqs, so the victim's entry carries a REAL alloc seq (the
	// preserved-interval claim is vacuous over alloc 0).
	warm := p.Snapshot()
	wstp := warm.Acquire()
	prev := churn(t, p)
	prev = churn(t, p, prev)
	if !p.trackAllocs {
		t.Fatal("tracking did not engage")
	}
	victim := churn(t, p, prev) // victim has a recorded alloc seq
	warm.Release(wstp)

	// Pin the state that references victim, then retire victim: its
	// entry's interval covers the pin.
	s := p.Snapshot()
	stp := s.Acquire()
	released := false
	defer func() {
		if !released {
			s.Release(stp)
		}
	}()
	prev = churn(t, p, victim)

	// Churn forces pulls past the blocked entry; it must cycle to the
	// tail with alloc preserved, never surface as an allocation.
	for i := 0; i < 30; i++ {
		next := churn(t, p, prev)
		if next == victim {
			t.Fatalf("blocked page %d reused while its interval covers the pin", victim)
		}
		prev = next
	}
	// The victim's run must still be listed somewhere with its alloc
	// seq intact (nonzero and below the retire seq).
	found := false
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		if e.first <= victim && victim < e.first+node.UnitID(e.count) {
			found = true
			if e.alloc == 0 || e.alloc >= e.seq {
				t.Fatalf("blocked entry lost its interval: alloc=%d seq=%d", e.alloc, e.seq)
			}
		}
	})
	if !found {
		t.Fatalf("blocked page %d fell out of the log (conservation)", victim)
	}

	// The re-listed chain must survive a reboot: re-stamping blocked
	// entries under the consuming seq is what keeps the segment's
	// non-decreasing RetireSeq order — an entry carried forward under
	// its old seq quarantines the segment at open.
	s.Release(stp)
	released = true
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	defer rp.Close()
	if q := rp.Quarantined(); q != 0 {
		t.Fatalf("reboot quarantined %d segments — the re-listed chain is malformed on disk", q)
	}
}

// TestAllocTrackingToggle pins REQ-reclaim-alloc-tracking's gating:
// recording engages only under a lagging pin and the map clears when
// the last one goes.
func TestAllocTrackingToggle(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	prev := churn(t, p)
	prev = churn(t, p, prev)
	if p.trackAllocs {
		t.Fatal("tracking on with no pins")
	}
	s := p.Snapshot()
	stp := s.Acquire()
	prev = churn(t, p, prev) // pin lags; compose flips tracking on...
	prev = churn(t, p, prev)
	if !p.trackAllocs {
		t.Fatal("tracking did not engage under a lagging pin")
	}
	prev = churn(t, p, prev) // ...and recording starts the NEXT batch
	if len(p.allocSeqs) == 0 {
		t.Fatal("tracking on but nothing recorded")
	}
	s.Release(stp)
	prev = churn(t, p, prev)
	churn(t, p, prev)
	if p.trackAllocs || len(p.allocSeqs) != 0 {
		t.Fatalf("tracking did not disengage after release: on=%v map=%d", p.trackAllocs, len(p.allocSeqs))
	}
}

// TestCoalesceMergesOldestAlloc pins the merge rule for retired runs:
// adjacent pages born in DIFFERENT batches coalesce into one entry
// carrying the OLDEST member's alloc seq. Taking the newest instead
// narrows the run's live interval — a pin taken between the two
// births would stop covering the older page and its bytes could be
// handed out while still referenced.
func TestCoalesceMergesOldestAlloc(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	churn(t, p)
	s := p.Snapshot()
	stp := s.Acquire()
	defer s.Release(stp)
	// No-retire batches: nothing enters the free pool, so successive
	// allocations stay on the frontier (adjacent ids), and composeRPL
	// early-returns (no blocked churn to disturb the chain).
	churn(t, p)
	churn(t, p)
	if !p.trackAllocs {
		t.Fatal("tracking did not engage under the lagging pin")
	}

	a := churn(t, p) // born batch i
	b := churn(t, p) // born batch i+1
	if b != a+1 {
		t.Fatalf("frontier allocations not adjacent: a=%d b=%d", a, b)
	}
	allocA, allocB := p.allocSeqs[a], p.allocSeqs[b]
	if allocA == 0 || allocB == 0 || allocA >= allocB {
		t.Fatalf("births not in distinct recorded batches: allocA=%d allocB=%d", allocA, allocB)
	}

	churn(t, p, a, b) // retire together: one merged run
	found := false
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		if e.first == a && e.count == 2 {
			found = true
			if e.alloc != allocA {
				t.Fatalf("merged run alloc=%d, want oldest member's %d (newest is %d)", e.alloc, allocA, allocB)
			}
		}
	})
	if !found {
		t.Fatalf("retired run [%d,%d] not listed as one merged entry", a, b)
	}
}

// TestReclaimIntervalProperty is the for-all witness for the interval
// rule (REQ-reclaim-interval), blocked re-listing
// (REQ-reclaim-consume), and targeted consumption
// (REQ-reclaim-targeted): under a randomized schedule of single- and
// multi-page churn, whole-run retirement, pin acquisition, and
// release, a page handed back out by the allocator never has a live
// pin inside its true [alloc, retire) interval (the model tracks
// every page's real birth and retirement seqs — a lost or narrowed
// interval anywhere in the coalesce / re-list / consume / targeted
// path surfaces here as an unsafe hand-out), no live page is ever
// double-allocated (a marker failing to suppress its consumed target
// surfaces exactly here), and once every pin is released the backlog
// recycles (the frontier stops growing under drain). Multi-page
// demand is what drives the bounded chase and marker-recorded takes
// under the oracle.
func TestReclaimIntervalProperty(t *testing.T) {
	drained := 0
	for seed := int64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			v := newMemVFS()
			p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			born := map[node.UnitID]uint64{}       // live pages -> birth seq
			retired := map[node.UnitID][2]uint64{} // retired, not yet reused -> [alloc, retire)
			type pin struct {
				s   *Snap
				stp int
				seq uint64
			}
			var pins []pin

			step := func(n int, retire ...node.UnitID) node.UnitID {
				id, buf := p.AllocRun(n)
				buf[0] = 0x01
				for j := 0; j < n; j++ {
					pid := id + node.UnitID(j)
					if _, live := born[pid]; live {
						t.Fatalf("live page %d handed out again", pid)
					}
					if iv, was := retired[pid]; was {
						for _, pn := range pins {
							if iv[0] <= pn.seq && pn.seq < iv[1] {
								t.Fatalf("page %d reused with live pin %d inside its interval [%d,%d)", pid, pn.seq, iv[0], iv[1])
							}
						}
						delete(retired, pid)
					}
				}
				p.Retire(retire...)
				if err := p.Commit(id); err != nil {
					t.Fatal(err)
				}
				seq := p.Snapshot().Seq()
				for j := 0; j < n; j++ {
					born[id+node.UnitID(j)] = seq
				}
				for _, r := range retire {
					retired[r] = [2]uint64{born[r], seq}
					delete(born, r)
				}
				return id
			}

			// Live multi-page runs: retired whole so the log lists big
			// contiguous entries — the candidates targeted takes serve.
			runs := map[node.UnitID]int{}
			member := map[node.UnitID]node.UnitID{}
			// Every random pick draws from a SORTED key list: map
			// iteration order would make the seeded schedule
			// unreproducible — a failing seed must replay.
			sortedKeys := func(m map[node.UnitID]uint64) []node.UnitID {
				ks := make([]node.UnitID, 0, len(m))
				for k := range m {
					ks = append(ks, k)
				}
				sort.Slice(ks, func(i, j int) bool { return ks[i] < ks[j] })
				return ks
			}

			step(1) // seed
			for i := 0; i < 300; i++ {
				switch op := rng.Intn(12); {
				case op < 2 && len(pins) < 4: // acquire
					s := p.Snapshot()
					pins = append(pins, pin{s: s, stp: s.Acquire(), seq: s.Seq()})
				case op == 2 && len(pins) > 0: // release
					j := rng.Intn(len(pins))
					pins[j].s.Release(pins[j].stp)
					pins = append(pins[:j], pins[j+1:]...)
				case op == 3: // multi-page churn (chase + targeted demand)
					n := 2 + rng.Intn(7)
					id := step(n)
					runs[id] = n
					for j := 0; j < n; j++ {
						member[id+node.UnitID(j)] = id
					}
				case op == 4 && len(runs) > 0: // retire one whole run
					firsts := make([]node.UnitID, 0, len(runs))
					for f := range runs {
						firsts = append(firsts, f)
					}
					sort.Slice(firsts, func(i, j int) bool { return firsts[i] < firsts[j] })
					first := firsts[rng.Intn(len(firsts))]
					rt := make([]node.UnitID, runs[first])
					for j := range rt {
						rt[j] = first + node.UnitID(j)
						delete(member, first+node.UnitID(j))
					}
					delete(runs, first)
					step(1, rt...)
				default: // churn, retiring a random subset of live singles
					var rt []node.UnitID
					for _, id := range sortedKeys(born) {
						if _, inRun := member[id]; inRun {
							continue
						}
						if rng.Intn(3) == 0 {
							rt = append(rt, id)
						}
						if len(rt) == 6 {
							break
						}
					}
					step(1, rt...)
				}
			}

			for _, pn := range pins {
				pn.s.Release(pn.stp)
			}
			pins = nil
			if len(retired) < 40 {
				return // not enough backlog for a meaningful drain check
			}
			drained++
			// Drain: with no pins, the backlog must recycle — churn is
			// served from reclaimed pages, not the frontier.
			last := sortedKeys(born)[0]
			step(1, last) // flush the release into a commit
			hw := p.highWater
			for i := 0; i < 30; i++ {
				last = sortedKeys(born)[0]
				step(1, last)
			}
			if grown := int(p.highWater - hw); grown > 8 {
				t.Fatalf("frontier grew %d pages during pin-free drain — backlog not recycling", grown)
			}
		})
	}
	// The drain leg is schedule-dependent (backlog size varies by
	// seed); it must not be silently skipped across the whole sweep.
	if drained == 0 {
		t.Fatal("no seed exercised the pin-free drain leg — the recycling property went unchecked")
	}
}

// TestMaintBoundClipsStraddler pins the compaction bound's placement
// bar on a straddling run (REQ-maint-compact: nothing is placed at or
// above the target boundary): the run serves only its prefix below
// the bound — the judge, the pooled pre-flight and the take agree —
// and nothing past the bound ever serves.
func TestMaintBoundClipsStraddler(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(60)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.SetMaintBound(32)
	defer p.ClearMaintPlacement()
	// A run straddling the bound by two units, and one wholly above.
	setPool(p, []freeRun{{first: 26, n: 8}, {first: 40, n: 4}})
	if p.poolHas(7) || p.MaintCanAllocPooled(7, 0, 1) {
		t.Fatal("seven units judged servable: the straddler's six below the bound plus one above")
	}
	if _, ok := p.poolTake(7); ok {
		t.Fatal("poolTake(7) served across the bound")
	}
	if !p.poolHas(6) || !p.MaintCanAllocPooled(6, 0, 1) {
		t.Fatal("the straddler's six-unit prefix below the bound not judged servable")
	}
	if id, ok := p.poolTake(6); !ok || id != 26 {
		t.Fatalf("poolTake(6) = %d,%v, want the straddler's prefix at 26", id, ok)
	}
	// Only barred space remains: the straddler's tail at the bound
	// and the run above it.
	if _, ok := p.poolTake(1); ok {
		t.Fatal("poolTake(1) served at or above the bound")
	}
}

// TestCircuitWindowClipsPool pins the defrag window's placement bar
// (REQ-maint-defrag: nothing is allocated into the window being
// vacated): pool runs inside the window serve nothing, straddlers
// serve only their prefix below it, and runs past its end serve
// fully.
func TestCircuitWindowClipsPool(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Real frontier above the crafted runs (the pool never serves at
	// or past highWater).
	id, buf := p.AllocRun(60)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.SetCircuitExclusions([]node.UnitRange{{Lo: 28, Hi: 36}})
	defer p.SetCircuitExclusions(nil)
	setPool(p, []freeRun{{first: 40, n: 4}, {first: 26, n: 8}})

	// In-window space must never serve: the straddler's in-window
	// tail (28..34) cannot satisfy the demand, so the run past the
	// window's end serves — lowest-first would otherwise place at 28.
	if id, ok := p.poolTake(4); !ok || id != 40 {
		t.Fatalf("poolTake(4) = %d,%v — in-window space served (want 40)", id, ok)
	}
	// The straddler serves only its below-window prefix (26..28).
	if id, ok := p.poolTake(2); !ok || id != 26 {
		t.Fatalf("poolTake(2) = %d,%v, want the straddler's prefix at 26", id, ok)
	}
	if _, ok := p.poolTake(3); ok {
		t.Fatal("poolTake(3) served — only in-window space (or a 2-page prefix remnant) remains")
	}
	// Clearing the window restores in-window space: the lowest
	// remaining run is the straddler's remnant at 28, previously
	// unservable.
	p.SetCircuitExclusions(nil)
	if id, ok := p.poolTake(4); !ok || id != 28 {
		t.Fatalf("post-clear poolTake(4) = %d,%v, want the previously excluded 28", id, ok)
	}
}

// TestPoolDrainRegionSplitsStraddlers pins PoolDrainRegion's
// conservation contract directly: a run straddling BOTH ends of the
// region splits into two kept parts plus the drained middle, with
// every other run intact — one input producing two outputs must not
// displace an unread neighbor (the in-place-filter defect dropped
// the neighbor and kept a part twice: a leak and an alias).
func TestPoolDrainRegionSplitsStraddlers(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	setPool(p, []freeRun{{first: 10, n: 100}, {first: 200, n: 5}})
	ids := p.PoolDrainRegion(20, 30)
	if len(ids) != 10 || ids[0] != 20 || ids[9] != 29 {
		t.Fatalf("drained %v, want exactly [20..29]", ids)
	}
	want := []freeRun{{first: 10, n: 10}, {first: 30, n: 80}, {first: 200, n: 5}}
	if len(p.freePool) != len(want) {
		t.Fatalf("pool = %v, want %v", p.freePool, want)
	}
	for i, r := range want {
		if p.freePool[i] != r {
			t.Fatalf("pool[%d] = %v, want %v (full pool %v)", i, p.freePool[i], r, p.freePool)
		}
	}
}

// TestDefragTargetDeterministicTieBreak pins the chooser's selection
// rule: equal reclaimable counts resolve to the LOWEST window,
// deterministically — the engine's behavior must be a pure function
// of its inputs (the DST tier's ground rule), and map-iteration
// order picking the target was a caught defect. Also pins the
// exclusions: a wholly-reclaimable window and the meta window are
// never targets.
func TestDefragTargetDeterministicTieBreak(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(300)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// Two windows of 8 with EQUAL free counts (4 each), a wholly
	// free window (8/8), and meta-window frees.
	setPool(p, []freeRun{
		{first: 80, n: 4},  // window 10
		{first: 160, n: 4}, // window 20
		{first: 240, n: 8}, // window 30 — wholly reclaimable, excluded
		{first: 1, n: 1},   // window 0 — meta window, excluded
	})
	for i := 0; i < 32; i++ {
		lo, free, ok := p.DefragTarget(8)
		if !ok || lo != 80 || free != 4 {
			t.Fatalf("iteration %d: DefragTarget = (%d, %d, %v), want the LOWEST tied window (80, 4, true)", i, lo, free, ok)
		}
	}
}

// TestPoolTakeLedgerTrimsOnConsumption pins the arbitration's final
// shape: ordinary demand serves lowest-first over every run — packs
// included, since absorption IS consumption (a class that deferred
// packs behind transient churn starved the pin residual forever) —
// and consuming part of a pack TRIMS its ledger entry: the consumed
// range re-opens, the contiguous remainder stays ledgered (never
// re-chosen, still barred to defrag placement).
func TestPoolTakeLedgerTrimsOnConsumption(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(120)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.MarkPacked(20, 60)
	setPool(p, []freeRun{{first: 20, n: 40}, {first: 80, n: 4}})

	// Lowest-first, pack included: the pack's prefix serves.
	if got, ok := p.poolTake(4); !ok || got != 20 {
		t.Fatalf("poolTake(4) = %d,%v, want the pack's prefix at 20", got, ok)
	}
	// The consumed prefix left the ledger; the remainder is still on
	// it — trimmed, not dropped.
	if p.inPacked(20, 24) {
		t.Fatal("the consumed prefix is still ledgered")
	}
	if !p.inPacked(24, 60) {
		t.Fatal("the pack's remainder fell off the ledger — a nibble dropped the whole entry")
	}
	// An interior consumption splits the entry (fresh-slice, not
	// in-place: one input, two outputs).
	p.strikePacked(30, 40)
	if p.inPacked(30, 40) {
		t.Fatal("interior strike left the consumed range ledgered")
	}
	if !p.inPacked(24, 30) || !p.inPacked(40, 60) {
		t.Fatal("interior strike lost a flank")
	}
	// Defrag placement still never draws from ledgered space, and it
	// picks the smallest fitting subrange: the struck interior 30..40
	// is servable but larger than the exact 4-run at 80, so 80 is the
	// one right answer — a refusal, a take out of a ledgered flank, or
	// a first-fit landing in the interior is wrong.
	p.SetBestFitPlacement()
	defer p.ClearMaintPlacement()
	if got, ok := p.poolTake(4); !ok || got != 80 {
		t.Fatalf("poolTake(4) under the defrag slice = %d,%v, want the exact run at 80", got, ok)
	}
}

// TestPackedLedgerRestoresAcrossRollback pins the ledger's batch
// scoping (both by-value copies): a strike inside a savepoint or an
// uncommitted batch rolls back WITH the batch — an aliased snapshot
// would compact through the shared array and restore a stale tail
// (the struck entry lost, a survivor duplicated).
func TestPackedLedgerRestoresAcrossRollback(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(120)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	strike := func() {
		setPool(p, []freeRun{{first: 20, n: 8}})
		if got, ok := p.poolTake(8); !ok || got != 20 {
			t.Fatalf("poolTake = %d,%v, want the in-ledger run at 20", got, ok)
		}
		if p.inPacked(20, 28) {
			t.Fatal("take did not strike")
		}
	}
	assertLedger := func(when string) {
		t.Helper()
		if !p.inPacked(20, 60) || !p.inPacked(70, 100) {
			t.Fatalf("%s: ledger not restored (packed=%v)", when, p.packed)
		}
		if len(p.packed) != 2 {
			t.Fatalf("%s: ledger holds %d entries, want the 2 originals (%v)", when, len(p.packed), p.packed)
		}
	}

	// Savepoint leg: mark, save, strike, roll back.
	p.MarkPacked(20, 60)
	p.MarkPacked(70, 100)
	sp := p.Save()
	strike()
	p.RollbackTo(sp)
	assertLedger("after RollbackTo")

	// Abort leg: the two marks become stable at a publish; a later
	// batch's strike aborts away.
	id2, buf2 := p.AllocRun(1)
	buf2[0] = 0x01
	if err := p.Commit(id2); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()
	strike()
	p.Abort()
	assertLedger("after Abort")
}

// TestCircuitExclusionCompactionExempt pins the arbitration between
// the circuit's allocation bar and REQ-maint-compact: ordinary
// demand (no maintenance bound) is barred from circuit windows;
// compaction placement (bound set) is exempt — barring it starved
// releases self-lockingly, and a window compaction allocates into
// merely fails its completion verification.
func TestCircuitExclusionCompactionExempt(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(120)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.SetCircuitExclusions([]node.UnitRange{{Lo: 20, Hi: 60}})
	defer p.SetCircuitExclusions(nil)
	setPool(p, []freeRun{{first: 24, n: 8}})

	// Ordinary demand: barred.
	if id, ok := p.poolTake(4); ok {
		t.Fatalf("ordinary demand served %d from a circuit window", id)
	}
	// Compaction placement (bound set): exempt.
	p.SetMaintBound(100)
	if id, ok := p.poolTake(4); !ok || id != 24 {
		t.Fatalf("compaction placement = %d,%v, want the circuit-window run at 24", id, ok)
	}
	p.ClearMaintPlacement()
	if _, ok := p.poolTake(4); ok {
		t.Fatal("bar did not re-engage after the compaction bound cleared")
	}
}

// TestLaggingReleaseLatch pins the acceleration edge
// (REQ-maint-loop): the tracking flag's false-going transition — the
// last LAGGING pin's release, exact because a lagging pin can never
// stop lagging while it lives — latches sticky until taken; a
// non-lagging pin's churn never sets it.
func TestLaggingReleaseLatch(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Non-lagging pin: acquired on the newest state and released
	// before it ever lags — no edge.
	prev := churn(t, p)
	s := p.Snapshot()
	stp := s.Acquire()
	s.Release(stp)
	prev = churn(t, p, prev)
	if p.TakeLaggingReleased() {
		t.Fatal("a non-lagging pin's release latched the acceleration edge")
	}

	// Lagging pin: hold it while the anchor passes, then release —
	// the next compose observes the false-going transition.
	s = p.Snapshot()
	stp = s.Acquire()
	prev = churn(t, p, prev)
	prev = churn(t, p, prev)
	if !p.trackAllocs {
		t.Fatal("fixture: tracking did not engage")
	}
	if p.TakeLaggingReleased() {
		t.Fatal("latched while the lagging pin still lives")
	}
	s.Release(stp)
	prev = churn(t, p, prev)
	if !p.TakeLaggingReleased() {
		t.Fatal("the lagging pin's release did not latch")
	}
	if p.TakeLaggingReleased() {
		t.Fatal("the latch did not clear on take")
	}
	churn(t, p, prev)
}

// TestDefragTargetExcludesAboveAnchor pins the circuit's anchor bound
// (the reclaim gate's, shared with the chase and the take): under
// anchored sync a run retired after the last checkpoint is listed but
// not reclaimable — the anchor state still references it — and the
// target's reclaimable count, public through DefragTarget, must not
// count it. The lower window holds only such a run; the higher one
// an anchored run; the target is the higher one.
func TestDefragTargetExcludesAboveAnchor(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS(), Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(300)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// An unanchored listed run in the lower window 10: retired in a
	// commit the anchor does not cover, so the chase never pulls it
	// (a listed run below the anchor would be pulled by the next
	// commit's reserve prefill and re-listed under that commit). Five
	// pages, one more than the anchored window holds, so a count
	// that included it would win on count alone, not on a tie.
	p.Retire(80, 81, 82, 83, 84)
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if p.anchorSeq() >= p.meta.Seq {
		t.Fatal("fixture: the lower run's retirement is anchored")
	}
	// A reclaimable run in the higher window 20, pooled (the pool is
	// counted as is, the listed walk is what the gate filters), and a
	// wholly reclaimable window as placement headroom for the
	// target's live pages (never a target itself).
	setPool(p, []freeRun{{first: 160, n: 4}, {first: 240, n: 8}})
	lo, free, ok := p.DefragTarget(8)
	if !ok || lo != 160 || free != 4 {
		t.Fatalf("DefragTarget = (%d, %d, %v), want the anchored window (160, 4, true): a run the anchor state still references was counted", lo, free, ok)
	}
}

// TestStepPlacementBindsDefragAlone pins REQ-maint-defrag's "binds
// the defrag step alone": the clear takes best-fit with it, so the
// next ordinary take serves lowest-first again; and a compaction
// bound places lowest-first too, packs included — a bound that also
// barred the ledger and placed best-fit would starve compaction.
func TestStepPlacementBindsDefragAlone(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(120)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	// The clear lifts best-fit: lowest-first serves the larger run
	// at 20 over the exact fit at 40.
	p.SetBestFitPlacement()
	p.ClearMaintPlacement()
	setPool(p, []freeRun{{first: 20, n: 8}, {first: 40, n: 4}})
	if got, ok := p.poolTake(4); !ok || got != 20 {
		t.Fatalf("poolTake(4) after the clear = %d,%v, want lowest-first at 20", got, ok)
	}
	// A compaction bound places lowest-first, the pack's prefix
	// included: a bound that engaged best-fit and the ledger bar
	// would skip the pack for the exact fit at 50.
	p.MarkPacked(20, 40)
	setPool(p, []freeRun{{first: 20, n: 20}, {first: 50, n: 4}})
	p.SetMaintBound(100)
	defer p.ClearMaintPlacement()
	if got, ok := p.poolTake(4); !ok || got != 20 {
		t.Fatalf("poolTake(4) under a compaction bound = %d,%v, want the pack's prefix at 20", got, ok)
	}
	if p.inPacked(20, 24) {
		t.Fatal("the compaction take did not trim the ledger")
	}
}

// TestBestFitPlacementSkipsPackedWindow pins the step placement's
// ledger bar: a defrag slice places best-fit over the pool with
// packed-ledger runs excluded, so the smallest fitting run — inside a
// packed window — is passed over for the next servable one, and the
// ledger is untouched; with the step cleared, ordinary demand serves
// the pack's prefix lowest-first and trims the ledger.
func TestBestFitPlacementSkipsPackedWindow(t *testing.T) {
	v := newMemVFS()
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf := p.AllocRun(120)
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	p.Snapshot()

	p.MarkPacked(20, 60)
	setPool(p, []freeRun{{first: 20, n: 4}, {first: 80, n: 40}})
	p.SetBestFitPlacement()
	if got, ok := p.poolTake(4); !ok || got != 80 {
		t.Fatalf("best-fit poolTake(4) = %d,%v, want the run outside the pack at 80", got, ok)
	}
	if !p.inPacked(20, 60) {
		t.Fatal("a best-fit take disturbed the packed ledger")
	}
	p.ClearMaintPlacement()
	if got, ok := p.poolTake(4); !ok || got != 20 {
		t.Fatalf("ordinary poolTake(4) = %d,%v, want the pack's prefix at 20", got, ok)
	}
	if p.inPacked(20, 24) {
		t.Fatal("ordinary demand did not trim the ledger")
	}
}

// TestBarredAgreesWithTheSelection pins the servable walk's fast
// path to its selection: over every step kind, with and without
// circuit windows, with and without a packed ledger, barred answers
// exactly "a view is non-empty" — a false no would skip a bar
// silently, a false yes only runs the passes.
func TestBarredAgreesWithTheSelection(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	steps := []struct {
		name string
		set  func()
	}{
		{"none", p.ClearMaintPlacement},
		{"compaction", func() { p.SetMaintBound(64) }},
		{"defrag", p.SetBestFitPlacement},
	}
	for _, st := range steps {
		for _, windows := range []bool{false, true} {
			for _, ledger := range []bool{false, true} {
				st.set()
				p.SetCircuitExclusions(nil)
				if windows {
					p.SetCircuitExclusions([]node.UnitRange{{Lo: 16, Hi: 24}})
				}
				p.packed = nil
				if ledger {
					p.MarkPacked(32, 40)
				}
				want := len(p.windowBars())+len(p.ledgerBars()) > 0
				if got := p.barred(); got != want {
					t.Fatalf("%s windows=%v ledger=%v: barred=%v, the selection says %v", st.name, windows, ledger, got, want)
				}
			}
		}
	}
}

// TestServableWalkLedgerBisectionMatchesTheScan pins the servable
// walk's bisecting ledger passes against the scan they replaced: over
// seeded sorted, disjoint ledgers under a defrag slice, with and
// without circuit windows, the subrange the walk serves for a probe
// equals the one a linear pass over every bar serves.
func TestServableWalkLedgerBisectionMatchesTheScan(t *testing.T) {
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	p.SetBestFitPlacement()
	defer p.ClearMaintPlacement()
	linear := func(first, hi node.UnitID) (node.UnitID, node.UnitID) {
		bars := append(append([]node.UnitRange(nil), p.circuitExcl...), p.packed...)
		s := first
		for changed := true; changed; {
			changed = false
			for _, r := range bars {
				if s >= r.Lo && s < r.Hi {
					s = r.Hi
					changed = true
				}
			}
		}
		if s >= hi {
			return hi, hi
		}
		e := hi
		for _, r := range bars {
			if r.Lo > s && r.Lo < e {
				e = r.Lo
			}
		}
		return s, e
	}
	rng := rand.New(rand.NewSource(0x5E12B15E))
	for set := 0; set < 300; set++ {
		p.packed = p.packed[:0]
		next := node.UnitID(16 + rng.Intn(8))
		for n := rng.Intn(24); n > 0; n-- {
			lo := next + node.UnitID(rng.Intn(6))
			hi := lo + 1 + node.UnitID(rng.Intn(12))
			p.MarkPacked(lo, hi)
			next = hi // abutting packs when the gap rolls zero
		}
		for i := 1; i < len(p.packed); i++ {
			if p.packed[i].Lo < p.packed[i-1].Hi {
				t.Fatalf("set %d: the ledger is not sorted and disjoint after in-order marks: %v", set, p.packed)
			}
		}
		p.SetCircuitExclusions(nil)
		if rng.Intn(2) == 0 {
			wlo := node.UnitID(16 + rng.Intn(int(next)+8))
			p.SetCircuitExclusions([]node.UnitRange{{Lo: wlo, Hi: wlo + 1 + node.UnitID(rng.Intn(20))}})
		}
		for probe := 0; probe < 40; probe++ {
			first := node.UnitID(16 + rng.Intn(int(next)+16))
			hi := first + 1 + node.UnitID(rng.Intn(40))
			gs, ge := p.maintServable(first, hi)
			ws, we := linear(first, hi)
			if gs != ws || ge != we {
				t.Fatalf("set %d probe [%d,%d): walk [%d,%d), scan [%d,%d); ledger %v windows %v", set, first, hi, gs, ge, ws, we, p.packed, p.circuitExcl)
			}
		}
	}
	p.SetCircuitExclusions(nil)
	p.packed = nil
}

// TestBlockedRelistPreservesEmptyInterval pins the blocked-form
// re-list transform's two classes (REQ-reclaim-consume): a
// pin-blocked entry's real interval survives the cycle (original
// alloc), while an established-safe entry re-lists EMPTY — freezing
// its alloc would fabricate a widening interval on established-free
// pages and later pins would wrongly block them.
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

func TestFailedCommitPreservesLiveAllocSeq(t *testing.T) {
	// Small MaxSize (32 units = 128 KiB) so an oversized batch fails Commit
	// at the MaxSize check right after composeRPL runs.
	p, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 32 * UnitSize, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Seed commit 1 and hold a lagging snapshot pin at seq 1.
	r1, b1 := p.AllocRun(1)
	b1[0] = 1
	if err := p.Commit(r1); err != nil {
		t.Fatal(err)
	}
	lagSnap := p.Snapshot()
	lagStamp := lagSnap.Acquire()
	defer lagSnap.Release(lagStamp)

	// Commit 2 advances anchor to 2; Commit 3's composeRPL observes
	// lagSnap (seq 1 < anchor 2) and arms trackAllocs for Commit 4.
	r2, b2 := p.AllocRun(1)
	b2[0] = 2
	p.Retire(r1)
	if err := p.Commit(r2); err != nil {
		t.Fatal(err)
	}
	r3, b3 := p.AllocRun(1)
	b3[0] = 3
	p.Retire(r2)
	if err := p.Commit(r3); err != nil {
		t.Fatal(err)
	}
	if !p.trackAllocs {
		t.Fatal("premise: lagging pin did not engage alloc tracking")
	}

	// Commit 4 allocates tracked unit u while tracking is active.
	u, bu := p.AllocRun(1)
	bu[0] = 4
	p.Retire(r3)
	if err := p.Commit(u); err != nil {
		t.Fatal(err)
	}
	bornSeq := p.Snapshot().Seq()
	if got := p.allocSeqs[u]; got != bornSeq {
		t.Fatalf("premise: allocSeqs[%d] = %d, want %d", u, got, bornSeq)
	}

	// Failed batch: retires u and allocates past MaxSize so Commit fails
	// with ErrMaxSize after composeRPL; Abort rolls the batch back while u
	// remains live in committed state.
	p.Retire(u)
	big, _ := p.AllocRun(40)
	if err := p.Commit(big); !errors.Is(err, ErrMaxSize) {
		t.Fatalf("oversized commit err = %v, want ErrMaxSize", err)
	}
	p.Abort()

	if got := p.allocSeqs[u]; got != bornSeq {
		t.Fatalf("failed Commit + Abort erased allocSeqs[%d]: got %d, want %d", u, got, bornSeq)
	}

	// Subsequent valid commit retiring u must stamp u's real bornSeq
	// (leaving u eligible past lagSnap at seq 1, never pin-blocked at 0).
	r4, b4 := p.AllocRun(1)
	b4[0] = 4
	p.Retire(u)
	if err := p.Commit(r4); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, seg := range p.rpl {
		for _, e := range seg.entries {
			if !e.isMarker() && u >= e.first && u < e.first+node.UnitID(e.count) {
				found = true
				if e.alloc != bornSeq {
					t.Fatalf("retired unit %d listed with alloc=%d, want %d", u, e.alloc, bornSeq)
				}
			}
		}
	}
	if !found {
		t.Fatalf("retired unit %d not found in RPL", u)
	}
}
