package pager

import (
	"cmp"
	"slices"
	"sort"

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

// CircuitExclusionCount reports the installed circuit-bar windows —
// observability for the circuit driver's tests.
func (p *Pager) CircuitExclusionCount() int { return len(p.circuitExcl) }

// DefragTargetsScratch returns up to m pack-worthy aligned windows, best
// (most reclaimable) first, deterministic: counts descending, lowest
// window on ties, backed by committer-owned scratch storage on p (valid
// until the next DefragTargetsScratch call on p). It also enforces
// placement headroom: each chosen window's LIVE pages must relocate into
// reclaimable space OUTSIDE every chosen window, so the running
// external-capacity balance (total reclaimable minus the chosen windows'
// frees minus their lives) must stay non-negative — a circuit that chose
// every fragmented window would have nowhere to put the lives and wedge
// on space.
func (p *Pager) DefragTargetsScratch(window, m int) []node.UnitRange {
	if m <= 0 {
		return nil
	}
	var dst []node.UnitRange
	if p.defragTargets != nil {
		dst = p.defragTargets[:0]
	}
	ws, _ := p.defragTargetsInto(dst, window, m)
	if ws != nil {
		p.defragTargets = ws[:0]
	}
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
			if out == nil {
				out = make([]node.UnitRange, 0, min(m, fullWins))
			}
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
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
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
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	// Sorted insertion. Non-overlap is guaranteed by the CHOOSER, not
	// here: defragScan excludes every window overlapping a ledger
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

// stepPlacement is one maintenance step's placement, held whole: a
// sum of the step kinds, so no step composes two. A compaction step
// bars reuse allocation from handing back ids at or above its bound
// — its target boundary (REQ-maint-compact; open-ended to the top).
// A defrag slice places best-fit: poolTake prefers the SMALLEST
// fitting run instead of the lowest, so relocation destinations fill
// stranded singles first and never break a contiguous run while a
// smaller one fits — the non-undo clause of REQ-maint-defrag (a
// step's placement must not dismantle the contiguity earlier packs
// created) — and, through the servable walk, the packed ledger is
// barred from the slice's own placement. The kinds compose with the
// circuit's window bar by precedence in that walk: a compaction
// bound is the compaction exemption and displaces the circuit's
// windows; the ledger bar rides the defrag kind alone. A step sets
// its placement once and clears it with the step; the zero value
// places nothing.
type stepPlacement struct {
	kind stepKind
	bar  [1]node.UnitRange // stepCompaction's one bar, [bound, top); zero under the other kinds
}

// stepKind names the maintenance step a placement serves.
type stepKind uint8

const (
	stepNone       stepKind = iota // no step: nothing barred, lowest-first
	stepCompaction                 // reuse barred at or above the bound
	stepDefrag                     // best-fit placement, the packed ledger barred
)

// bestFit reports whether the step places best-fit — a defrag slice —
// which also bars the packed ledger from the step's placement.
func (s stepPlacement) bestFit() bool { return s.kind == stepDefrag }

// bounded reports whether the step is a compaction step: its bound
// bars reuse at or above it and displaces the circuit's windows —
// the compaction exemption.
func (s stepPlacement) bounded() bool { return s.kind == stepCompaction }

// SetMaintBound makes the step a compaction step: reuse allocation
// is barred from ids at or above bound. ClearMaintPlacement lifts
// the step's placement whole (before the step's commit — placement
// governs relocation, not the commit machinery). MaintCanAlloc reports
// whether a contiguous run of n pages plus extra further single
// pages can be served below the bound, pulling eligible log entries
// as needed — the step's pre-flight check before each relocation
// item (extra carries the walk's ancestor-shadow reservation).
func (p *Pager) SetMaintBound(bound node.UnitID) {
	p.step = stepPlacement{kind: stepCompaction, bar: [1]node.UnitRange{{Lo: bound, Hi: ^node.UnitID(0)}}}
}

func (p *Pager) ClearMaintPlacement() { p.step = stepPlacement{} }

// SetBestFitPlacement makes the step a defrag slice: best-fit over
// the pool with packed-ledger runs excluded (the servable model) —
// never lowest-first, which would break packs. Cleared by
// ClearMaintPlacement. The circuit's cross-batch window bar is
// SetCircuitExclusions, not step state.
func (p *Pager) SetBestFitPlacement() { p.step = stepPlacement{kind: stepDefrag} }

// maintServable returns the FIRST servable subrange [s, e) of the
// candidate range [first, hi) under the bars binding this allocation
// — the compaction exemption and the best-fit-only ledger bar (which
// applies here even without circuit windows, the direction
// REQ-maint-defrag requires; the retired prefix model skipped it in
// that shape) — and a run that STARTS
// inside an interior bar serves its unbarred remainder instead of
// nothing: prefix-only clipping annihilated exactly the space
// in-pool coalescing manufactures when a merge crosses a bar's
// edge, re-creating the whole-log chase over free space the spec
// never barred. s == e means nothing servable.
func (p *Pager) maintServable(first, hi node.UnitID) (node.UnitID, node.UnitID) {
	if !p.barred() {
		return first, hi
	}
	// Advance s past every bar containing it (repeat until stable —
	// bars may abut), then cap e at the first bar start past s. The
	// bound is one bar and the circuit's windows a handful, scanned;
	// the packed ledger grows with completed packs until demand
	// consumes them and joins under defrag alone — sorted and
	// disjoint, so each pass bisects it: the range containing the
	// cursor is the last one starting at or before it, the cap the
	// first one starting past it.
	wins, ledger := p.windowBars(), p.ledgerBars()
	s := first
	for changed := true; changed; {
		changed = false
		for _, r := range wins {
			if s >= r.Lo && s < r.Hi {
				s = r.Hi
				changed = true
			}
		}
		if i := ledgerPast(ledger, s); i > 0 && ledger[i-1].Hi > s {
			s = ledger[i-1].Hi
			changed = true
		}
	}
	if s >= hi {
		return hi, hi
	}
	e := hi
	for _, r := range wins {
		if r.Lo > s && r.Lo < e {
			e = r.Lo
		}
	}
	if i := ledgerPast(ledger, s); i < len(ledger) && ledger[i].Lo < e {
		e = ledger[i].Lo
	}
	return s, e
}

// ledgerPast is the index of the first ledger range starting past
// unit u — the ranges before it start at or before u, and the ledger
// is sorted and disjoint, so the one before the index is the only
// range that can hold u.
func ledgerPast(ledger []node.UnitRange, u node.UnitID) int {
	return sort.Search(len(ledger), func(i int) bool { return ledger[i].Lo > u })
}

// barred reports whether the walk's selection holds any bar — the
// servable walk's fast path, run once per pool run judged or placed,
// so it asks the step's two predicates and two lengths rather than
// taking the views (whose slice headers cost on that path).
func (p *Pager) barred() bool {
	return p.step.bounded() || len(p.circuitExcl) > 0 || (p.step.bestFit() && len(p.packed) > 0)
}

// windowBars and ledgerBars are the servable walk's one selection of
// its bars, as half-open ranges the walk's two passes range over in
// place: a compaction bound (one bar, open to the top) displaces the
// circuit's windows and the packed ledger joins under a defrag slice
// alone — the step's two predicates decide, here and in barred.
// Views, never copies: the walk runs per pool run judged or placed,
// and both a visitor callback and a per-call materialized list
// measured as regressions there. The compaction bar is viewed in the
// placement itself — one element always, so a compaction step
// without its bar is not a state the type can hold.
func (p *Pager) windowBars() []node.UnitRange {
	if p.step.bounded() {
		return p.step.bar[:]
	}
	return p.circuitExcl
}

func (p *Pager) ledgerBars() []node.UnitRange {
	if p.step.bestFit() {
		return p.packed
	}
	return nil
}

// servableSubranges visits every servable subrange of the run
// [first, first+count) in address order — the ONE walk everything
// that judges or places against the pool's servable space shares
// (poolHas, poolTake, targetedTake, maintWindow). A judge and a
// placer walking different copies of this loop is a divergence bug
// class: the judge claims space the placer refuses (chase stall) or
// refuses space the placer would serve (frontier growth past an
// eligible target). The run is clamped at the frontier here, so no
// judge or placer can omit the clamp — the belt for the frontier
// invariant: the pool must never serve an id at or above highWater
// (a released straddler would alias fresh growth; the enforced fix
// is doRelease's run split, this clips defensively). Stops early
// when f returns false.
func (p *Pager) servableSubranges(first node.UnitID, count int, f func(s, e node.UnitID) bool) {
	hi := first + node.UnitID(count)
	if hi > p.highWater {
		hi = p.highWater
	}
	for lo := max(first, metaUnits); lo < hi; {
		s, e := p.maintServable(lo, hi)
		if s >= e {
			return
		}
		if !f(s, e) {
			return
		}
		lo = e
	}
}

// servableFit reports a placement for n pages inside the run
// [first, first+count), clamped at the frontier like every walk: the
// first fitting servable subrange in address order, or under bestFit
// the SMALLEST fitting one (REQ-maint-defrag binds the preservation
// to servable subranges as much as to runs). fitLen == 0 means no
// fit; for pure existence the first-fit form is exact under either
// placement mode (the bar model itself always reads live state).
// Its inlining into the judge and the placer is load-bearing (the
// judge path refuses a call boundary, measured at poolHas) and sits
// exactly at the compiler's budget: a node added here de-inlines it
// at every hot site, so any change to its body pairs the judges.
func (p *Pager) servableFit(first node.UnitID, count, n int, bestFit bool) (start node.UnitID, fitLen int) {
	p.servableSubranges(first, count, func(s, e node.UnitID) bool {
		if w := int(e - s); w >= n {
			if !bestFit {
				start, fitLen = s, w
				return false
			}
			if fitLen == 0 || w < fitLen {
				start, fitLen = s, w
			}
		}
		return true
	})
	return start, fitLen
}

func (p *Pager) MaintCanAlloc(n, reserveFrames, frameUnits int) bool {
	if p.hasPendingRPL {
		panic("pager: mutation or savepoint after prepareCommit")
	}
	for {
		if p.maintWindow(n, reserveFrames, frameUnits) {
			return true
		}
		if p.pullOne() != pulled {
			return false
		}
	}
}

// MaintCanAllocPooled is MaintCanAlloc against ALREADY-POOLED space
// only — it never pulls the log (REQ-maint-compact).
func (p *Pager) MaintCanAllocPooled(n, reserveFrames, frameUnits int) bool {
	return p.maintWindow(n, reserveFrames, frameUnits)
}

// maintWindow reports whether the pool's below-bound servable subranges
// can host one n-unit item and still leave at least reserveFrames disjoint
// frameUnits-sized contiguous slots for ancestor unwind shadows.
func (p *Pager) maintWindow(n, reserveFrames, frameUnits int) bool {
	if !p.poolSorted || p.poolDeadN >= poolNormEvery {
		p.poolNorm()
	}
	if frameUnits < 1 {
		frameUnits = 1
	}
	hasRun := false
	totalSlots := 0
	maxLoss := 0
	for _, r := range p.poolRuns() {
		if r.n == 0 {
			continue
		}
		p.servableSubranges(r.first, r.n, func(s, e node.UnitID) bool {
			w := int(e - s)
			slots := w / frameUnits
			totalSlots += slots
			if w >= n {
				hasRun = true
				loss := slots - (w-n)/frameUnits
				if loss > maxLoss {
					maxLoss = loss
				}
			}
			return true
		})
	}
	return hasRun && totalSlots-maxLoss >= reserveFrames
}
