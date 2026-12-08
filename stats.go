package pando

import (
	"sync"
	"sync/atomic"

	"github.com/greatliontech/pando/internal/tree"
)

type dbStats struct {
	commits, batches, parallelBatches, updates, updateErrors atomic.Uint64
	applyNanos, syncNanos                                    atomic.Uint64
	retiredUnits                                             atomic.Uint64
	sweptUnits, scrubbedUnits, scrubFaults, relocatedUnits   atomic.Uint64
	// skips is the leak signal lenient drops arm: one record per
	// published batch with a fault, against the batch's commit seq,
	// cleared by a sweep that completed over states none of which
	// precedes that seq (REQ-reclaim-drop-lenient). Under skipsMu.
	skipsMu                   sync.Mutex
	skips                     []leakSkip
	maintSteps                atomic.Uint64
	maintTicks                atomic.Uint64 // loop-private: cadenced ticks only, carries the loop's bootstrap window
	maintCalls                atomic.Uint64 // explicit CompactStep calls only, carries their drain amortization window
	defragTicks               atomic.Uint64 // loop-private: cadenced defrag ticks, carries its bootstrap window
	defragPacked              atomic.Uint64 // units re-entered contiguous by completed circuits (vacated units count in relocatedUnits per slice)
	maintIdle                 atomic.Bool   // last step produced no frontier release
	maintSkips, maintTailFree atomic.Uint64
	reusedUnits               atomic.Uint64
	applying                  atomic.Uint64
	waiters                   atomic.Uint64
	maintErrors               atomic.Uint64
}

// Stats is a point-in-time snapshot of database telemetry and counters.
// Cumulative counters measure activity since this DB handle was opened, while
// gauges (Quarantined, SkippedUnits, OpenPins, PinnedStates, OldestPinnedSeq,
// WriteBacklog, WriteWaiters, ReclaimBacklogUnits, FrontierUnits) reflect
// instantaneous state.
type Stats struct {
	Commits         uint64 // committed root swaps
	Batches         uint64 // write batches executed (>= Commits: all-failed batches publish nothing)
	ParallelBatches uint64 // batches whose scoped updates partitioned into parallel worker groups
	Updates         uint64 // Update closures executed
	UpdateErrors    uint64 // closures that failed, panicked, or rolled back due to transaction poisoning
	ApplyNanos      uint64 // cumulative nanoseconds spent executing update closures
	SyncNanos       uint64 // cumulative nanoseconds spent in commit I/O (writes, sync barriers, meta slots)
	RetiredUnits    uint64 // 4 KiB units retired by committed batches
	ReusedUnits     uint64 // 4 KiB units served from reclaimed space during this open
	Quarantined     uint64 // retired-page-log truncations pending SweepLeaked
	SkippedUnits    uint64 // 4 KiB units skipped by DropTreeLenient pending SweepLeaked

	// Instantaneous snapshot-pin accounting.
	OpenPins        uint64 // live pins: open Snapshots plus in-flight Views
	PinnedStates    uint64 // distinct committed states held by live pins
	OldestPinnedSeq uint64 // oldest pinned commit sequence (0 when nothing is pinned)

	// Instantaneous write-queue pressure and storage frontier gauges.
	WriteBacklog        uint64 // updates and checkpoints queued or in the currently applying batch
	WriteWaiters        uint64 // callers currently blocked waiting for a free write-queue slot
	WriteSlots          uint64 // write queue capacity
	ReclaimBacklogUnits uint64 // retired 4 KiB units awaiting reuse or tail release
	FrontierUnits       uint64 // file allocation frontier in 4 KiB units at the last published state
	MaxSizeUnits        uint64 // configured MaxSize bound in 4 KiB units (MaxSize / UnitSize)
	WrittenBytes        uint64 // cumulative physical bytes written during this open

	// Cumulative per-tree write attribution during this open (units allocated,
	// not live tree size).
	TreeUnits         map[string]uint64    // cumulative 4 KiB units allocated per named tree
	RegistryUnits     uint64               // cumulative 4 KiB units allocated by the internal tree registry
	RPLUnits          uint64               // cumulative 4 KiB units allocated by retired-page-log segments
	TreeUnitKinds     map[string]UnitKinds // per-tree allocation breakdown by page kind
	RegistryUnitKinds UnitKinds            // registry allocation breakdown by page kind

	// Cumulative maintenance counters during this open.
	SweptUnits     uint64 // leaked 4 KiB units reclaimed by SweepLeaked
	ScrubbedUnits  uint64 // node 4 KiB units verified by Scrub
	ScrubFaults    uint64 // integrity/structural faults reported by Scrub
	RelocatedUnits uint64 // 4 KiB units vacated by CompactStep and DefragStep
	ReleasedUnits  uint64 // 4 KiB units lowered from the allocation frontier (truncating/decommitting once unpinned)
	MaintErrors    uint64 // background maintenance loop operations that returned an error
	MaintSteps     uint64 // total compaction and defragmentation steps run
	MaintSkips     uint64 // background loop ticks skipped by idle cadence or live snapshot pins
	MaintTailFree  uint64 // compaction steps whose tail probe observed releasable space
	DefragPacked   uint64 // 4 KiB units coalesced by completed defragmentation circuits
}

// treeUnitCounter returns the per-tree write-attribution counter for
// name, creating it on first use.
func (db *DB) treeUnitCounter(name string) *tree.UnitCounters {
	db.treeUnitsMu.Lock()
	defer db.treeUnitsMu.Unlock()
	if db.treeUnits == nil {
		db.treeUnits = make(map[string]*tree.UnitCounters)
	}
	c := db.treeUnits[name]
	if c == nil {
		c = new(tree.UnitCounters)
		db.treeUnits[name] = c
	}
	return c
}

// UnitKinds breaks down cumulative 4 KiB units allocated by page kind
// (Stats.TreeUnitKinds and Stats.RegistryUnitKinds).
type UnitKinds struct {
	Leaf     uint64 // leaf node pages
	Branch   uint64 // interior branch pages (including buffered branch churn)
	Sidecar  uint64 // BranchBuffered message-buffer sidecar pages
	Overflow uint64 // key and value overflow extent runs
	Bulk     uint64 // pages built by Tree.Load
}

// Total returns the sum of all page-kind columns.
func (k UnitKinds) Total() uint64 {
	return tree.UnitKinds(k).Total()
}

// WritePressure holds instantaneous write-queue admission gauges without
// allocating maps (see DB.WritePressure).
type WritePressure struct {
	Backlog uint64 // updates and checkpoints queued or currently applying
	Waiters uint64 // callers blocked waiting for a free queue slot
	Slots   uint64 // write queue capacity
}

// WritePressure reads the write path's admission state with zero locks and
// zero allocations. Safe to call during or after DB.Close.
func (db *DB) WritePressure() WritePressure {
	return WritePressure{
		Backlog: uint64(len(db.writeq)) + db.stats.applying.Load(),
		Waiters: db.stats.waiters.Load(),
		Slots:   uint64(cap(db.writeq)),
	}
}

// Stats returns a snapshot of the database's telemetry and counters. Safe to
// call concurrently and during or after DB.Close (after Close completes, live
// load gauges read 0 and storage gauges reflect the final committed state).
func (db *DB) Stats() Stats {
	pressure := db.WritePressure()
	pins, states, oldest := db.p.PinStats()
	db.treeUnitsMu.Lock()
	perTree := make(map[string]uint64, len(db.treeUnits))
	perKind := make(map[string]UnitKinds, len(db.treeUnits))
	for name, c := range db.treeUnits {
		k := UnitKinds(c.Snapshot())
		perTree[name] = k.Total()
		perKind[name] = k
	}
	regKinds := UnitKinds(db.regUnits.Snapshot())
	db.treeUnitsMu.Unlock()
	return Stats{
		TreeUnits:           perTree,
		TreeUnitKinds:       perKind,
		RegistryUnitKinds:   regKinds,
		RegistryUnits:       regKinds.Total(),
		RPLUnits:            db.p.RPLUnits(),
		OpenPins:            pins,
		WriteBacklog:        pressure.Backlog,
		WriteWaiters:        pressure.Waiters,
		WriteSlots:          pressure.Slots,
		MaintErrors:         db.stats.maintErrors.Load(),
		ReclaimBacklogUnits: db.p.ListedUnits(),
		FrontierUnits:       db.committed.Load().Meta().HighWater,
		MaxSizeUnits:        db.p.MaxUnits(),
		WrittenBytes:        db.p.WrittenBytes(),
		PinnedStates:        states,
		OldestPinnedSeq:     oldest,
		Commits:             db.stats.commits.Load(),
		Batches:             db.stats.batches.Load(),
		ParallelBatches:     db.stats.parallelBatches.Load(),
		Updates:             db.stats.updates.Load(),
		UpdateErrors:        db.stats.updateErrors.Load(),
		ApplyNanos:          db.stats.applyNanos.Load(),
		SyncNanos:           db.stats.syncNanos.Load(),
		RetiredUnits:        db.stats.retiredUnits.Load(),
		ReusedUnits:         db.stats.reusedUnits.Load(),
		Quarantined:         db.p.Quarantined(),
		SkippedUnits:        db.skippedUnits(),

		SweptUnits:     db.stats.sweptUnits.Load(),
		ScrubbedUnits:  db.stats.scrubbedUnits.Load(),
		ScrubFaults:    db.stats.scrubFaults.Load(),
		RelocatedUnits: db.stats.relocatedUnits.Load(),
		ReleasedUnits:  db.p.ReleasedUnits(),
		MaintSteps:     db.stats.maintSteps.Load(),
		MaintSkips:     db.stats.maintSkips.Load(),
		MaintTailFree:  db.stats.maintTailFree.Load(),
		DefragPacked:   db.stats.defragPacked.Load(),
	}
}

// leakSkip is one published lenient drop's leak signal: the commit it
// published with and the units it left to the sweep.
type leakSkip struct {
	seq   uint64
	units int
}

func (db *DB) recordSkip(seq uint64, units int) {
	db.stats.skipsMu.Lock()
	db.stats.skips = append(db.stats.skips, leakSkip{seq: seq, units: units})
	db.stats.skipsMu.Unlock()
}

func (db *DB) leakArmed() bool {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	return len(db.stats.skips) > 0
}

func (db *DB) newestSkip() (seq uint64, ok bool) {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	for _, s := range db.stats.skips {
		if s.seq >= seq {
			seq, ok = s.seq, true
		}
	}
	return seq, ok
}

func (db *DB) skippedUnits() uint64 {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	var n uint64
	for _, s := range db.stats.skips {
		n += uint64(s.units)
	}
	return n
}

func (db *DB) clearSkipsThrough(oldestMarked uint64) {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	kept := db.stats.skips[:0]
	for _, s := range db.stats.skips {
		if s.seq > oldestMarked {
			kept = append(kept, s)
		}
	}
	for i := len(kept); i < len(db.stats.skips); i++ {
		db.stats.skips[i] = leakSkip{}
	}
	db.stats.skips = kept
}
