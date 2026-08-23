package pager

import (
	"slices"

	"github.com/greatliontech/pando/internal/node"
)

// The defrag step's pager tier (REQ-maint-defrag): choosing the
// window whose stranded free space is worth packing, draining the
// pool's in-window frees so the step can re-retire them unified with
// the pages its relocation vacates (one entry class, so adjacency
// created by the relocation survives batch-side coalescing into
// contiguous listed runs), and the packed-window ledger that makes
// packs durable. Without the ledger the chooser and the placer
// couple into a cycle: once packing has consumed the stranded
// singles, the smallest fitting run IS a packed run; breaking one
// leaves that window with the file's highest non-wholly-free count,
// which is exactly the chooser's selection rule — the step
// dismantles its own products forever. A completed pack therefore
// enters the ledger: the chooser skips ledger windows and defrag
// placement never draws from them. Normal demand consuming a packed
// run is the pack's whole point — that consumption strikes the
// entry, and the window becomes legitimately re-packable when its
// pages fragment again.

// pageRange is a half-open [lo, hi) window on the ledger.
type pageRange struct{ lo, hi node.UnitID }

// DefragTarget scans the reclaimable landscape — the free pool plus
// every eligible listed entry at or after the cursor — and returns
// the aligned window of `window` pages with the most reclaimable
// pages that is still worth packing: at least half the window
// reclaimable (the relocation cost is the window's live count, the
// payoff its size — below half, the step moves more than it packs;
// the reviewed degenerate case spent 62 relocations for a 2-page
// payoff), not already wholly reclaimable (nothing to do), not on
// the packed ledger, and containing no retired-page-log chain page
// (chain pages belong to no tree; a window holding one can never
// fully vacate through tree relocation). Pin-blocked entries count
// as unavailable, not reclaimable. Write-path callers only.
func (p *Pager) DefragTarget(window int) (lo node.UnitID, free int, ok bool) {
	ws, counts := p.defragTargets(window, 1)
	if len(ws) == 0 {
		return 0, 0, false
	}
	return ws[0].Lo, counts[ws[0].Lo/node.UnitID(window)], true
}

// defragScan builds the per-window reclaimable histogram and the
// total in ONE pass over the pool and the eligible listed entries.
// defragScan's counts are a reclaimable-DENSITY heuristic for target
// choice: at sub-block units some counted fragments are unservable
// until coalescing promotes them, which only mis-ranks candidate
// windows — every actual placement is judged by MaintCanAlloc's
// block-honest arithmetic, so a poorly-ranked window wastes a
// circuit, never correctness.
func (p *Pager) defragScan(window int) (map[node.UnitID]int, int) {
	if window <= 0 || p.highWater <= p.metaUnits() {
		return nil, 0
	}
	w := node.UnitID(window)
	counts := map[node.UnitID]int{}
	add := func(first node.UnitID, n int) {
		for id := first; id < first+node.UnitID(n); id++ {
			counts[id/w] += 1
		}
	}
	for _, r := range p.poolRuns() {
		if r.n > 0 {
			add(r.first, r.n)
		}
	}
	if !p.gateValid {
		p.gateAnchor, p.gatePins = p.reclaimGate()
		p.gateValid = true
	}
	anchor, pins := p.gateAnchor, p.gatePins
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		if e.seq > anchor || pinBlocked(e, pins) {
			return
		}
		add(e.first, int(e.count))
	})
	for _, seg := range p.rpl {
		// A segment is a whole blockUnits-long run: every window it
		// overlaps is unusable, not just its head's (identity at
		// unit == block).
		for win := seg.id / w; win*w < seg.id+node.UnitID(p.blockUnits()); win++ {
			counts[win] = -1 << 30
		}
	}
	counts[0] = -1 << 30 // the meta window is never a target
	for _, r := range p.packed {
		for win := r.lo / w; win*w < r.hi; win++ {
			counts[win] = -1 << 30 // packed ledger: off the candidate list
		}
	}
	total := 0
	for _, n := range counts {
		if n > 0 {
			total += n
		}
	}
	return counts, total
}

// Window is an exported half-open [Lo, Hi) page window — the defrag
// circuit's currency between the pager and its driver.
type Window struct{ Lo, Hi node.UnitID }

// SetCircuitExclusions installs the defrag circuit's chosen windows
// as a cross-batch allocation bar (REQ-maint-defrag); nil clears.
// Circuit-driver-owned; survives batches, never batch state.
func (p *Pager) SetCircuitExclusions(ws []Window) {
	p.circuitExcl = p.circuitExcl[:0]
	// A bar change invalidates the targeted scan's memo (its cached
	// placeability was judged under the old bars).
	p.scanValid = false
	for _, w := range ws {
		p.circuitExcl = append(p.circuitExcl, pageRange{lo: w.Lo, hi: w.Hi})
	}
}

// DefragTargets returns up to m pack-worthy aligned windows, best
// (most reclaimable) first, deterministic: counts descending, lowest
// window on ties. Same qualification rules as DefragTarget.
// CircuitExclusionCount reports the installed circuit-bar windows —
// observability for the circuit driver's tests.
func (p *Pager) CircuitExclusionCount() int { return len(p.circuitExcl) }

// DefragTargets also enforces placement headroom: each chosen
// window's LIVE pages must relocate into reclaimable space OUTSIDE
// every chosen window, so the running external-capacity balance
// (total reclaimable minus the chosen windows' frees minus their
// lives) must stay non-negative — a circuit that chose every
// fragmented window would have nowhere to put the lives and wedge
// on space.
func (p *Pager) DefragTargets(window, m int) []Window {
	ws, _ := p.defragTargets(window, m)
	return ws
}

// defragTargets is the shared single-scan body: the chosen windows
// plus the histogram they were chosen from (DefragTarget's count
// answer rides the same scan).
func (p *Pager) defragTargets(window, m int) ([]Window, map[node.UnitID]int) {
	counts, total := p.defragScan(window)
	chosen := map[node.UnitID]int{}
	w := node.UnitID(window)
	var out []Window
	external := total
	for len(out) < m {
		// Deterministic selection over the ONE scan: highest count,
		// lowest window on ties (map iteration must never pick).
		bestW, bestN := node.UnitID(0), 0
		for win, n := range counts {
			if n < (window+1)/2 || n >= window || (win+1)*w > p.highWater {
				continue
			}
			if n > bestN || (n == bestN && win < bestW) {
				bestW, bestN = win, n
			}
		}
		if bestN == 0 {
			break
		}
		live := window - bestN
		if external-bestN-live < 0 {
			break
		}
		external -= bestN + live
		out = append(out, Window{Lo: bestW * w, Hi: bestW*w + w})
		chosen[bestW] = bestN
		delete(counts, bestW)
	}
	return out, chosen
}

// PoolDrainRegion removes every pool-held page inside [lo, hi) and
// returns their ids, splitting straddling runs; the parts outside
// stay pooled. The caller re-retires the returned ids in the same
// batch (REQ-maint-defrag's unified re-entry) — removal here is what
// keeps each page listed exactly once (REQ-reclaim-conservation).
func (p *Pager) PoolDrainRegion(lo, hi node.UnitID) []node.UnitID {
	// No normalization needed: the excise conserves per run in any
	// pool shape (stale-head-safe, tombstone-dropping), and the
	// drained ids' durable listing is canonicalized downstream —
	// re-retirement routes through coalesce, which sorts and
	// maximally coalesces regardless of pool order.
	var ids []node.UnitID
	p.poolExcise(lo, hi, func(first node.UnitID, n int) {
		for id := first; id < first+node.UnitID(n); id++ {
			ids = append(ids, id)
		}
	})
	return ids
}

// MarkPacked enters a completed pack's window on the ledger: the
// chooser will not re-choose it and defrag placement will not draw
// from it — the durable half of REQ-maint-defrag's non-undo clause.
// In-memory only: after a reboot the ledger is empty and windows
// re-qualify at the bootstrap cadence, which is correct (their
// contents may have any shape by then).
func (p *Pager) MarkPacked(lo, hi node.UnitID) {
	// Sorted insertion. Non-overlap is guaranteed by the CHOOSER, not
	// here: DefragTarget excludes every window overlapping a ledger
	// entry, so a mark's range can never span a live one (being
	// wholly re-retired says nothing about pre-existing entries).
	// inPacked binary-searches, and the ledger is consulted on
	// allocation paths hot enough that a linear scan measured 69% of
	// all CPU under churn.
	i, _ := slices.BinarySearchFunc(p.packed, lo, func(r pageRange, k node.UnitID) int {
		return int(r.lo) - int(k)
	})
	p.packed = slices.Insert(p.packed, i, pageRange{lo: lo, hi: hi})
}

// inPacked reports whether the run [first, hi) overlaps a ledger
// window — consulted by defrag placement (barred) and by the ledger
// tests; ordinary demand consumes packs like any run (absorption IS
// consumption) and TRIMS the ledger as it does.
func (p *Pager) inPacked(first, hi node.UnitID) bool {
	// Binary search over the sorted, non-overlapping ledger: the only
	// candidate is the last entry starting at or before hi.
	i, _ := slices.BinarySearchFunc(p.packed, hi, func(r pageRange, k node.UnitID) int {
		return int(r.lo) - int(k)
	})
	// p.packed[i-1].lo < hi (all entries before i start below hi);
	// overlap iff that entry extends past first.
	return i > 0 && p.packed[i-1].hi > first
}

// RetiredInRange counts the open batch's retired ids inside
// [lo, hi) — at a circuit's completion these are the completing
// slice's own vacated pages, already in the retire set (they unify
// with the drained frees at compose) but invisible to the pool
// drain, and the completion check must count them.
func (p *Pager) RetiredInRange(lo, hi node.UnitID) int {
	n := 0
	for _, id := range p.retired {
		if id >= lo && id < hi {
			n++
		}
	}
	return n
}

// strikePacked TRIMS ledger entries by the consumed range [lo, hi):
// prefix (or suffix) consumption of a pack leaves the remainder run
// contiguous, so the remainder stays on the ledger — still skipped
// by the chooser (no re-pack churn from a nibble), still barred to
// defrag placement — while the consumed part re-opens. An interior
// consumption splits one entry into two (one input, two outputs —
// the fresh-slice pattern, per PoolDrainRegion's aliasing lesson).
// Dropping entries whole on a 1-page nibble was what forced demand
// into a last-resort class that then starved absorption entirely:
// packs lost every preference contest to transient churn and the
// pin residual never drained.
func (p *Pager) strikePacked(lo, hi node.UnitID) {
	kept := make([]pageRange, 0, len(p.packed)+1)
	for _, r := range p.packed {
		if r.hi <= lo || r.lo >= hi {
			kept = append(kept, r)
			continue
		}
		if r.lo < lo {
			kept = append(kept, pageRange{lo: r.lo, hi: lo})
		}
		if r.hi > hi {
			kept = append(kept, pageRange{lo: hi, hi: r.hi})
		}
	}
	p.packed = kept
}
