package pager

// ReclaimMetrics is one point-in-time reading of the reclaim economy —
// the observability surface the sub-block cost analysis reads as a
// per-commit series. Every field is a plain snapshot of committer
// state; call from the write path (or between commits) only.
type ReclaimMetrics struct {
	// Chain shape. Listed* is the true backlog — the same filtered
	// sense as Stats().ReclaimBacklogUnits (markers and marker-named
	// entries excluded); Chain* is the raw walk length (suppressed
	// entries included), the per-commit walk-cost driver.
	Segments      int // chain segments
	ListedEntries int // live (unsuppressed, non-marker) entries at or after the cursor
	ListedUnits   int // units those entries list
	ChainEntries  int // ALL non-marker entries at or after the cursor, suppressed included
	ChainUnits    int // units those entries name
	Markers       int // live marker entries at or after the cursor

	// Pool shape.
	PoolRuns  int // live pool runs
	PoolUnits int // units they hold

	// Cumulative work counters (monotone; diff consecutive samples
	// for per-window rates).
	Pulls          uint64 // entries pulled into the pool
	BlockedMoves   uint64 // blocked-entry relocations (pin-blocked cycles)
	FrontierAllocs uint64 // unit demands that fell through to the frontier
	PoolServes     uint64 // unit demands served from the pool
}

// Metrics reads the current reclaim economy: two full O(chain)
// walks plus a pool scan — an observability call, not a hot-path
// one. It walks from the IN-MEMORY cursor, which coincides with the
// durable cursor (Stats().ReclaimBacklogUnits' walk) only between
// batches — adoption and abort both reset it.
func (p *Pager) Metrics() ReclaimMetrics {
	var m ReclaimMetrics
	m.Segments = len(p.rpl)
	// The filtered backlog rides the one canonical listed walk.
	p.walkListed(p.cursorSeg, p.cursorEnt, func(e rplEntry) {
		m.ListedEntries++
		m.ListedUnits += int(e.count)
	})
	for si := p.cursorSeg; si < len(p.rpl); si++ {
		start := 0
		if si == p.cursorSeg {
			start = p.cursorEnt
		}
		for _, e := range p.rpl[si].entries[start:] {
			if e.isMarker() {
				m.Markers++
				continue
			}
			m.ChainEntries++
			m.ChainUnits += int(e.count)
		}
	}
	for _, r := range p.poolRuns() {
		if r.n > 0 {
			m.PoolRuns++
			m.PoolUnits += r.n
		}
	}
	m.Pulls = p.mPulls
	m.BlockedMoves = p.mBlockedMoves
	m.FrontierAllocs = p.mFrontierAllocs
	m.PoolServes = p.mPoolServes
	return m
}
