package pager

import (
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestSubBlockPairingClosesPhaseGap pins the sub-block serving tier's
// convergence: single-page churn at a sub-block unit under a LIVE
// lagging pin splits every acquired block into a used head and a
// flushed remainder that list one batch apart — the coalescing phase
// gap that grew the file one quartet per batch unboundedly (nothing
// pin-blocked; pure phase). With mate pairing and the peel's
// servable-block demand, the file reaches a steady state: high water
// is EXACTLY flat over the second half of the run.
func TestSubBlockPairingClosesPhaseGap(t *testing.T) {
	p, err := Open("", Options{UnitSize: 1024, MaxSize: 1 << 24, VFS: newMemVFS()})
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

// TestSubBlockPairingConvergesFragChurn pins mate pairing against the
// measured staggered-churn starvation (the frag witness): mixed-size
// runs with half a generation retired one commit late, over a seeded
// fragmented pool at a sub-block unit. Without pairing the width-1
// pool runs accumulate linearly and the file grows with conservation
// intact; with it the pool reaches a steady state — high water is
// flat over the run's second half.
func TestSubBlockPairingConvergesFragChurn(t *testing.T) {
	p, err := Open("", Options{UnitSize: 2048, MaxSize: 1 << 26, VFS: newMemVFSSized(1 << 26)})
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
	hw0 := p.HighWater()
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
	// hundreds of units per thousand iterations.
	if grew := int(p.HighWater() - hwMid); grew > 32 {
		t.Fatalf("high water grew %d units over %d steady-state iterations — sub-block coalescing is starving", grew, iters/2)
	}
	// Mate pairing bounds the TRANSIENT: without it the same run
	// converges only after ~17x the growth (measured 2150 vs 124
	// units) behind a pool twice as deep — the phase gap absorbed
	// slowly by luck instead of being closed.
	if total := int(p.HighWater() - hw0); total > 500 {
		t.Fatalf("high water grew %d units total — the pairing transient bound (~124 measured) is gone", total)
	}
}

// TestPairMatesChargesTheBlockedBudget pins pairing's per-commit
// bound: pairings charge the SAME blocked budget as blocked-entry
// relocation (REQ-reclaim-consume: re-listed bytes bounded by budget x
// entry size), so a batch facing more stranded pairs than the budget
// pairs exactly up to it and leaves the rest listed for later commits.
func TestPairMatesChargesTheBlockedBudget(t *testing.T) {
	p, err := Open("", Options{UnitSize: 1024, MaxSize: 1 << 26, VFS: newMemVFSSized(1 << 26)})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// List one mate unit per block across MORE blocks than the budget:
	// each commit retires the last unit of one block.
	const pairs = rplBlockedBudget + 40
	base, buf := p.AllocRun(4 * pairs)
	for i := range buf {
		buf[i] = 0x01
	}
	if err := p.Commit(base); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < pairs; i++ {
		p.Retire(base + node.UnitID(4*i+3))
		id, b := p.AllocRun(1)
		b[0] = 0x01
		if err := p.Commit(id); err != nil {
			t.Fatal(err)
		}
	}
	// Pool the three-unit fragments so every listed mate is wanted.
	// WHITE-BOX: these pooled pages alias LIVE committed data, and
	// pairMates is called outside a commit — sound only because
	// nothing commits afterwards (the pager closes without another
	// publish); adding a commit here would serve live pages.
	for i := 0; i < pairs; i++ {
		p.poolAdd(base+node.UnitID(4*i), 3)
	}
	p.pairMates()
	charged := p.blockedUsed
	if p.blockedUsed > rplBlockedBudget {
		t.Fatalf("blocked budget overrun: %d > %d", p.blockedUsed, rplBlockedBudget)
	}
	if charged == 0 {
		t.Fatal("no pairings at all: the fixture stranded nothing")
	}
}

// TestBlockedRelistPreservesEmptyInterval pins the blocked-form
// re-list transform's two classes: a pin-blocked entry's real interval
// survives the cycle (original alloc), while an established-safe
// entry (the empty interval — reachable through mate pairing) re-lists
// EMPTY — freezing its alloc would fabricate a widening interval on
// established-free pages and later pins would wrongly block them.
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
	p, err := Open("", Options{UnitSize: 1024, MaxSize: 1 << 24, VFS: v})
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
	if _, err := Open("", Options{UnitSize: 4096, MaxSize: 1 << 24, VFS: v.reboot()}); err == nil {
		t.Fatal("an explicit 4096 opened a 1024-unit file by silent adoption")
	}
	p2, err := Open("", Options{MaxSize: 1 << 24, VFS: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	if p2.UnitSize() != 1024 {
		t.Fatalf("unset unit adopted %d, want the file's 1024", p2.UnitSize())
	}
}
