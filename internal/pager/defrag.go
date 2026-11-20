package pager

import (
	"cmp"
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
	var outBuf [1]node.UnitRange
	ws, free0 := p.defragTargetsInto(outBuf[:0], window, 1)
	if len(ws) == 0 {
		return 0, 0, false
	}
	return ws[0].Lo, free0, true
}

// defragScan builds the per-window reclaimable histogram into p.defragCounts
// and returns the slice and total in ONE pass over the pool and eligible
// listed entries using O(spanned_windows) range arithmetic.
func (p *Pager) defragScan(window int) ([]int, int) {
	if window <= 0 || p.highWater <= metaUnits {
		return nil, 0
	}
	w := node.UnitID(window)
	nWins := int((p.highWater + w - 1) / w)
	var counts []int
	if cap(p.defragCounts) >= nWins {
		counts = p.defragCounts[:nWins]
		clear(counts)
	} else {
		counts = make([]int, nWins)
		p.defragCounts = counts
	}
	add := func(first node.UnitID, n int) {
		if n <= 0 || first >= p.highWater {
			return
		}
		hi := first + node.UnitID(n)
		if hi > p.highWater || hi < first {
			hi = p.highWater
		}
		lo := first
		for lo < hi {
			win := lo / w
			winEnd := min((win+1)*w, hi)
			counts[win] += int(winEnd - lo)
			lo = winEnd
		}
	}
	for _, r := range p.poolRuns() {
		if r.n > 0 {
			add(r.first, r.n)
		}
	}
	anchor, pins := p.gate()
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		if gateBlocks(e, anchor, pins) {
			return
		}
		add(e.first, int(e.count))
	})
	for _, seg := range p.rpl {
		if win := int(seg.id / w); win < len(counts) {
			counts[win] = -1 << 30
		}
	}
	counts[0] = -1 << 30 // the meta window is never a target
	for _, r := range p.packed {
		startWin := int(r.Lo / w)
		for win := startWin; win < len(counts) && node.UnitID(win)*w < r.Hi; win++ {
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

// SetCircuitExclusions installs the defrag circuit's chosen windows
// as a cross-batch allocation bar (REQ-maint-defrag); nil clears.
// Circuit-driver-owned; survives batches, never batch state.
func (p *Pager) SetCircuitExclusions(ws []node.UnitRange) {
	p.circuitExcl = append(p.circuitExcl[:0], ws...)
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
func (p *Pager) DefragTargets(window, m int) []node.UnitRange {
	if m <= 0 {
		return nil
	}
	ws, _ := p.defragTargetsInto(nil, window, m)
	return ws
}

// defragTargetsInto selects up to m pack-worthy aligned windows in
// deterministic (count desc, window asc) order over p.defragCounts, returning
// the selected ranges and the first selected window's reclaimable count.
func (p *Pager) defragTargetsInto(dst []node.UnitRange, window, m int) ([]node.UnitRange, int) {
	if m <= 0 {
		return dst, 0
	}
	counts, total := p.defragScan(window)
	if len(counts) == 0 {
		return dst, 0
	}
	w := node.UnitID(window)
	minQual := (window + 1) / 2
	fullWins := int(p.highWater / w)
	if fullWins > len(counts) {
		fullWins = len(counts)
	}
	out := dst
	firstFree := 0
	external := total
	for len(out) < m {
		bestW, bestN := 0, 0
		for win := 1; win < fullWins; win++ {
			n := counts[win]
			if n < minQual || n >= window {
				continue
			}
			if n > bestN {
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
		if len(out) == 0 {
			firstFree = bestN
		}
		bw := node.UnitID(bestW)
		out = append(out, node.UnitRange{Lo: bw * w, Hi: bw*w + w})
		counts[bestW] = -1 << 30
	}
	return out, firstFree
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
	// inPacked bisects, and the ledger is consulted on allocation
	// paths hot enough that a linear scan measured 69% of all CPU
	// under churn.
	i, _ := slices.BinarySearchFunc(p.packed, lo, func(r node.UnitRange, k node.UnitID) int {
		return cmp.Compare(r.Lo, k)
	})
	p.packed = slices.Insert(p.packed, i, node.UnitRange{Lo: lo, Hi: hi})
}

// inPacked reports whether the run [first, hi) overlaps a ledger
// window — consulted by defrag placement (barred) and by the ledger
// tests; ordinary demand consumes packs like any run (absorption IS
// consumption) and TRIMS the ledger as it does.
func (p *Pager) inPacked(first, hi node.UnitID) bool {
	return node.Overlaps(p.packed, first, hi)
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
	kept := make([]node.UnitRange, 0, len(p.packed)+1)
	for _, r := range p.packed {
		if r.Hi <= lo || r.Lo >= hi {
			kept = append(kept, r)
			continue
		}
		if r.Lo < lo {
			kept = append(kept, node.UnitRange{Lo: r.Lo, Hi: lo})
		}
		if r.Hi > hi {
			kept = append(kept, node.UnitRange{Lo: hi, Hi: r.Hi})
		}
	}
	p.packed = kept
}
