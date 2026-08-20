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
type pageRange struct{ lo, hi node.PageID }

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
func (p *Pager) DefragTarget(window int) (lo node.PageID, free int, ok bool) {
	if window <= 0 || p.highWater <= node.PageID(metaPages) {
		return 0, 0, false
	}
	w := node.PageID(window)
	counts := map[node.PageID]int{}
	add := func(first node.PageID, n int) {
		for id := first; id < first+node.PageID(n); id++ {
			counts[id/w] += 1
		}
	}
	for _, r := range p.freePool {
		add(r.first, r.n)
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
		counts[seg.id/w] = -1 << 30 // chain page: window unusable
	}
	counts[0] = -1 << 30 // the meta window is never a target
	for _, r := range p.packed {
		for win := r.lo / w; win*w < r.hi; win++ {
			counts[win] = -1 << 30 // packed ledger: off the candidate list
		}
	}
	// Deterministic selection: highest count, lowest window on ties.
	// Map iteration order must never pick the target — the engine is
	// deterministic under the DST tier, and an arbitrary tie-break
	// would also unmoor the lowest-first placement drift the pool's
	// heuristic maintains.
	bestW, bestN := node.PageID(0), 0
	for win, n := range counts {
		if n >= window || (win+1)*w > p.highWater {
			continue
		}
		if n > bestN || (n == bestN && n >= 2 && win < bestW) {
			bestW, bestN = win, n
		}
	}
	if bestN < (window+1)/2 {
		return 0, 0, false
	}
	return bestW * w, bestN, true
}

// PoolDrainRegion removes every pool-held page inside [lo, hi) and
// returns their ids, splitting straddling runs; the parts outside
// stay pooled. The caller re-retires the returned ids in the same
// batch (REQ-maint-defrag's unified re-entry) — removal here is what
// keeps each page listed exactly once (REQ-reclaim-conservation).
func (p *Pager) PoolDrainRegion(lo, hi node.PageID) []node.PageID {
	var ids []node.PageID
	// A fresh slice, not an in-place filter: a run straddling BOTH
	// ends splits into two kept parts — one input, two outputs — and
	// an in-place filter would overwrite the next unread element
	// (dropping a run leaks its pages; keeping one twice aliases
	// them to two future allocations).
	kept := make([]freeRun, 0, len(p.freePool)+1)
	for _, r := range p.freePool {
		rHi := r.first + node.PageID(r.n)
		if rHi <= lo || r.first >= hi {
			kept = append(kept, r)
			continue
		}
		if r.first < lo {
			kept = append(kept, freeRun{first: r.first, n: int(lo - r.first)})
		}
		for id := max(r.first, lo); id < min(rHi, hi); id++ {
			ids = append(ids, id)
		}
		if rHi > hi {
			kept = append(kept, freeRun{first: hi, n: int(rHi - hi)})
		}
	}
	p.freePool = kept
	return ids
}

// MarkPacked enters a completed pack's window on the ledger: the
// chooser will not re-choose it and defrag placement will not draw
// from it — the durable half of REQ-maint-defrag's non-undo clause.
// In-memory only: after a reboot the ledger is empty and windows
// re-qualify at the bootstrap cadence, which is correct (their
// contents may have any shape by then).
func (p *Pager) MarkPacked(lo, hi node.PageID) {
	// Sorted insertion. Non-overlap is guaranteed by the CHOOSER, not
	// here: DefragTarget excludes every window overlapping a ledger
	// entry, so a mark's range can never span a live one (being
	// wholly re-retired says nothing about pre-existing entries).
	// inPacked binary-searches, and the ledger is consulted on
	// allocation paths hot enough that a linear scan measured 69% of
	// all CPU under churn.
	i, _ := slices.BinarySearchFunc(p.packed, lo, func(r pageRange, k node.PageID) int {
		return int(r.lo) - int(k)
	})
	p.packed = slices.Insert(p.packed, i, pageRange{lo: lo, hi: hi})
}

// inPacked reports whether the run [first, hi) overlaps a ledger
// window — consulted by defrag placement (barred) and by the ledger
// tests; ordinary demand consumes packs like any run (absorption IS
// consumption) and TRIMS the ledger as it does.
func (p *Pager) inPacked(first, hi node.PageID) bool {
	// Binary search over the sorted, non-overlapping ledger: the only
	// candidate is the last entry starting at or before hi.
	i, _ := slices.BinarySearchFunc(p.packed, hi, func(r pageRange, k node.PageID) int {
		return int(r.lo) - int(k)
	})
	// p.packed[i-1].lo < hi (all entries before i start below hi);
	// overlap iff that entry extends past first.
	return i > 0 && p.packed[i-1].hi > first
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
func (p *Pager) strikePacked(lo, hi node.PageID) {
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
