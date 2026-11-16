package pando

import (
	"sync"
	"sync/atomic"

	"github.com/greatliontech/pando/internal/pager"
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

// Stats is a snapshot of the engine's counters. ApplyNanos and
// SyncNanos split the write path at the apply/publication boundary.
type Stats struct {
	Commits         uint64 // durable root swaps
	Batches         uint64 // write batches (>= Commits: all-failed batches publish nothing)
	ParallelBatches uint64 // batches whose scoped updates partitioned into parallel groups
	Updates         uint64 // Update closures run
	UpdateErrors    uint64 // closures that returned an error (rolled back)
	ApplyNanos      uint64 // time applying closures
	SyncNanos       uint64 // time in commit I/O (write + fsync + meta)
	RetiredUnits    uint64 // units handed to reclamation by committed batches
	ReusedUnits     uint64 // units served from the retired-page log this open
	Quarantined     uint64 // retired-page-log truncations found at open
	SkippedUnits    uint64 // units lenient drops left to the sweep

	// Open-snapshot accounting (instantaneous).
	OpenPins        uint64 // live pins: public Snapshots plus in-flight Views
	PinnedStates    uint64 // distinct committed states those pins hold
	OldestPinnedSeq uint64 // oldest pinned commit seq; 0 = nothing pinned

	// Write pressure (REQ-batch-write-pressure) and the reclaim
	// backlog (REQ-reclaim-backlog).
	WriteBacklog        uint64 // updates queued or in the applying batch
	WriteWaiters        uint64 // callers blocked at admission: the saturation edge
	WriteSlots          uint64 // the write queue's slots
	ReclaimBacklogUnits uint64 // log-listed units awaiting reuse or release
	FrontierUnits       uint64 // allocation frontier in units at the last published state
	MaxSizeUnits        uint64 // mapping bound in units (MaxSize / 4096)
	WrittenBytes        uint64 // physical bytes written this open (slab/window writes + meta slots)

	// Per-tree write attribution (this open).
	TreeUnits         map[string]uint64
	RegistryUnits     uint64
	RPLUnits          uint64
	TreeUnitKinds     map[string]UnitKinds
	RegistryUnitKinds UnitKinds

	// Maintenance counters (this open).
	SweptUnits     uint64 // leaked units a sweep re-entered into reclamation
	ScrubbedUnits  uint64 // node units a scrub re-verified
	ScrubFaults    uint64 // faults scrubs surfaced
	RelocatedUnits uint64 // units maintenance relocation vacated
	ReleasedUnits  uint64 // units released by frontier lowering
	MaintErrors    uint64 // background-loop operations that failed (REQ-maint-loop-failure)
	MaintSteps     uint64 // compaction/defrag steps run — loop ticks and explicit calls
	MaintSkips     uint64 // loop ticks the idle cadences declined
	MaintTailFree  uint64 // steps whose tail-free probe reported releasable
	DefragPacked   uint64 // units re-entered contiguous by completed defrag circuits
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

// UnitKinds is one tree's write-attribution decomposition
// (Stats.TreeUnitKinds): units by the node kind produced, with Total()
// deriving the whole count from the same reading.
type UnitKinds = tree.UnitKinds

// WritePressure is the write path's admission state alone
// (REQ-batch-write-pressure).
type WritePressure struct {
	Backlog uint64 // updates queued or in the applying batch
	Waiters uint64 // callers blocked at admission: the saturation edge
	Slots   uint64 // the queue's slots: the bound each half of Backlog obeys
}

// WritePressure reads the write path's admission state: three loads,
// no mutex, no allocation.
func (db *DB) WritePressure() WritePressure {
	return WritePressure{
		Backlog: uint64(len(db.writeq)) + db.stats.applying.Load(),
		Waiters: db.stats.waiters.Load(),
		Slots:   uint64(cap(db.writeq)),
	}
}

// Stats returns a snapshot of the engine's counters.
func (db *DB) Stats() Stats {
	pressure := db.WritePressure()
	pins, states, oldest := db.p.PinStats()
	db.treeUnitsMu.Lock()
	perTree := make(map[string]uint64, len(db.treeUnits))
	perKind := make(map[string]UnitKinds, len(db.treeUnits))
	for name, c := range db.treeUnits {
		k := c.Snapshot()
		perTree[name] = k.Total()
		perKind[name] = k
	}
	regKinds := db.regUnits.Snapshot()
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

// ReclaimMetrics is one reading of the reclaim economy — chain and
// pool shape plus monotone work counters.
type ReclaimMetrics = pager.ReclaimMetrics

// ReclaimMetricsNow reads the reclaim economy, serialized on the
// write path.
func (db *DB) ReclaimMetricsNow() (ReclaimMetrics, error) {
	var m ReclaimMetrics
	err := db.Update(func(tx *Tx) error {
		m = db.p.Metrics()
		return nil
	})
	return m, err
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
