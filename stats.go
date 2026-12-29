package pando

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/greatliontech/pando/internal/node"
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
	skippedUnits              atomic.Uint64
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

	// Cumulative scalar write attribution during this open (units allocated,
	// not live tree size; per-tree maps are served by DB.TreeStats so DB.Stats
	// allocates zero heap memory).
	DroppedTreeUnits     uint64    // cumulative 4 KiB units allocated by trees dropped during this open
	DroppedTreeUnitKinds UnitKinds // dropped-tree allocation breakdown by page kind
	RegistryUnits        uint64    // cumulative 4 KiB units allocated by the internal tree registry
	RegistryUnitKinds    UnitKinds // registry allocation breakdown by page kind
	RPLUnits             uint64    // cumulative 4 KiB units allocated by retired-page-log segments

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

type treeUnitEntry struct {
	units   *tree.UnitCounters
	liveSeq uint64
}

// lookupTreeUnitCounter returns the committed per-tree write-attribution
// counter for name (or nil if name has no live counter installed yet),
// advancing its liveSeq floor to at least minLiveSeq so a lagging
// cross-process reader pinned below minLiveSeq cannot fold name while a
// transaction based at minLiveSeq writes through the returned counter.
func (db *DB) lookupTreeUnitCounter(name string, minLiveSeq uint64) *tree.UnitCounters {
	db.treeUnitsMu.Lock()
	defer db.treeUnitsMu.Unlock()
	e, ok := db.treeUnits[name]
	if !ok {
		return nil
	}
	if e.liveSeq < minLiveSeq {
		e.liveSeq = minLiveSeq
		db.treeUnits[name] = e
	}
	return e.units
}

// UnitKinds breaks down cumulative 4 KiB units allocated by page kind
// (TreeStats.TreeUnitKinds, Stats/TreeStats.DroppedTreeUnitKinds, and
// Stats/TreeStats.RegistryUnitKinds).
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

// WritePressure holds lock-free, zero-allocation instantaneous write-queue
// admission gauges (see DB.WritePressure; DB.Stats is also zero-allocation
// while reading snapshot-pin and pager state, whereas DB.TreeStats allocates
// per-tree attribution maps).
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

// TreeStats is a point-in-time snapshot of cumulative per-tree write
// attribution during this open (4 KiB units allocated, not live tree size).
// Allocations made by trees whose drop committed during this open are folded
// into DroppedTreeUnits and DroppedTreeUnitKinds and removed from TreeUnits
// and TreeUnitKinds so map size stays bounded by live trees.
type TreeStats struct {
	TreeUnits            map[string]uint64    // cumulative 4 KiB units allocated per live named tree
	TreeUnitKinds        map[string]UnitKinds // per-tree allocation breakdown by page kind
	DroppedTreeUnits     uint64               // cumulative 4 KiB units allocated by trees dropped during this open
	DroppedTreeUnitKinds UnitKinds            // dropped-tree allocation breakdown by page kind
	RegistryUnits        uint64               // cumulative 4 KiB units allocated by the internal tree registry
	RegistryUnitKinds    UnitKinds            // registry allocation breakdown by page kind
	RPLUnits             uint64               // cumulative 4 KiB units allocated by retired-page-log segments
}

// TreeStats returns a snapshot of cumulative per-tree, dropped-tree, registry,
// and retired-page-log unit allocations during this open. Safe to call
// concurrently and during or after DB.Close.
func (db *DB) TreeStats() TreeStats {
	db.treeUnitsMu.Lock()
	perTree := make(map[string]uint64, len(db.treeUnits))
	perKind := make(map[string]UnitKinds, len(db.treeUnits))
	for name, e := range db.treeUnits {
		k := UnitKinds(e.units.Snapshot())
		perTree[name] = k.Total()
		perKind[name] = k
	}
	droppedKinds := UnitKinds(db.droppedUnits.Snapshot())
	regKinds := UnitKinds(db.regUnits.Snapshot())
	db.treeUnitsMu.Unlock()
	return TreeStats{
		TreeUnits:            perTree,
		TreeUnitKinds:        perKind,
		DroppedTreeUnits:     droppedKinds.Total(),
		DroppedTreeUnitKinds: droppedKinds,
		RegistryUnits:        regKinds.Total(),
		RegistryUnitKinds:    regKinds,
		RPLUnits:             db.p.RPLUnits(),
	}
}

func (db *DB) bumpTreeUnitLiveSeqLocked(name string, newSeq uint64) {
	if e, ok := db.treeUnits[name]; ok && e.liveSeq < newSeq {
		e.liveSeq = newSeq
		db.treeUnits[name] = e
	}
}

func (db *DB) advanceOpenLiveSeqLocked(tx *Tx, newSeq uint64) {
	if tx.open0 != nil {
		db.bumpTreeUnitLiveSeqLocked(tx.open0Name, newSeq)
	}
	for i := range tx.openRest {
		db.bumpTreeUnitLiveSeqLocked(tx.openRest[i].name, newSeq)
	}
	for name := range tx.open {
		db.bumpTreeUnitLiveSeqLocked(name, newSeq)
	}
	for i := range tx.folded {
		db.bumpTreeUnitLiveSeqLocked(tx.folded[i].name, newSeq)
	}
}

func (db *DB) commitTreeUnits(tx *Tx, newSeq uint64) {
	if len(tx.pendingUnits) == 0 && len(tx.dropped) == 0 && db.coord == nil {
		db.treeUnitsSeq.Store(newSeq)
		return
	}
	for i := range tx.pendingUnits {
		pu := &tx.pendingUnits[i]
		if pu.folded {
			continue
		}
		h, open := tx.getOpen(pu.name)
		pu.surviving = open
		if pu.units.Snapshot() == (tree.UnitKinds{}) {
			if !open {
				pu.units = nil
			} else if !pu.created && !h.t.Dirty() {
				h.ent.units = nil
				pu.units = nil
			}
		}
	}
	db.treeUnitsMu.Lock()
	defer db.treeUnitsMu.Unlock()
	for _, pu := range tx.pendingUnits {
		if pu.units == nil {
			continue
		}
		if pu.surviving {
			if db.treeUnits == nil {
				db.treeUnits = make(map[string]treeUnitEntry)
			}
			if prev, ok := db.treeUnits[pu.name]; ok && prev.units != nil && prev.units != pu.units {
				db.droppedUnits.AddKinds(prev.units.Snapshot())
			}
			db.treeUnits[pu.name] = treeUnitEntry{units: pu.units, liveSeq: newSeq}
		} else {
			db.droppedUnits.AddKinds(pu.units.Snapshot())
		}
	}
	for i, name := range tx.dropped {
		if slices.Contains(tx.dropped[:i], name) {
			continue
		}
		if _, open := tx.getOpen(name); open {
			continue
		}
		if e, ok := db.treeUnits[name]; ok {
			delete(db.treeUnits, name)
			db.droppedUnits.AddKinds(e.units.Snapshot())
		}
	}
	if db.coord != nil {
		db.advanceOpenLiveSeqLocked(tx, newSeq)
	}
	if cur := db.treeUnitsSeq.Load(); cur >= tx.seq && newSeq > cur {
		db.treeUnitsSeq.Store(newSeq)
	}
}

func (db *DB) reconcileAdoptedTreeUnits(r tree.PageReader, regRoot node.UnitID, seq uint64) {
	if seq <= db.treeUnitsSeq.Load() {
		return
	}
	db.treeUnitsMu.Lock()
	if seq <= db.treeUnitsSeq.Load() {
		db.treeUnitsMu.Unlock()
		return
	}
	if regRoot == 0 {
		for name, e := range db.treeUnits {
			if e.liveSeq < seq {
				delete(db.treeUnits, name)
				db.droppedUnits.AddKinds(e.units.Snapshot())
			}
		}
		db.treeUnitsSeq.Store(seq)
		db.treeUnitsMu.Unlock()
		return
	}
	var names []string
	for name, e := range db.treeUnits {
		if e.liveSeq < seq {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		db.treeUnitsSeq.Store(seq)
		db.treeUnitsMu.Unlock()
		return
	}
	db.treeUnitsMu.Unlock()

	var reg tree.Tree
	db.resetRegistry(&reg, regRoot, r, nil)
	defer reg.ReleasePages()
	var dead, alive []string
	complete := true
	for _, name := range names {
		_, ok, err := reg.Get([]byte(name))
		if err != nil {
			complete = false
		} else if !ok {
			dead = append(dead, name)
		} else {
			alive = append(alive, name)
		}
	}
	if !complete && len(dead) == 0 && len(alive) == 0 {
		return
	}

	db.treeUnitsMu.Lock()
	defer db.treeUnitsMu.Unlock()
	for _, name := range dead {
		if e, ok := db.treeUnits[name]; ok && e.liveSeq < seq {
			delete(db.treeUnits, name)
			db.droppedUnits.AddKinds(e.units.Snapshot())
		}
	}
	for _, name := range alive {
		if e, ok := db.treeUnits[name]; ok && e.liveSeq < seq {
			e.liveSeq = seq
			db.treeUnits[name] = e
		}
	}
	if complete && seq > db.treeUnitsSeq.Load() {
		db.treeUnitsSeq.Store(seq)
	}
}

// Stats returns a zero-allocation snapshot of the database's scalar telemetry
// and counters. Use TreeStats for per-tree allocation maps. Safe to call
// concurrently and during or after DB.Close (after Close completes, live load
// gauges read 0 and storage gauges reflect the final committed state).
func (db *DB) Stats() Stats {
	pressure := db.WritePressure()
	pins, states, oldest := db.p.PinStats()
	droppedKinds := UnitKinds(db.droppedUnits.Snapshot())
	regKinds := UnitKinds(db.regUnits.Snapshot())
	return Stats{
		DroppedTreeUnits:     droppedKinds.Total(),
		DroppedTreeUnitKinds: droppedKinds,
		RegistryUnitKinds:    regKinds,
		RegistryUnits:        regKinds.Total(),
		RPLUnits:             db.p.RPLUnits(),
		OpenPins:             pins,
		WriteBacklog:         pressure.Backlog,
		WriteWaiters:         pressure.Waiters,
		WriteSlots:           pressure.Slots,
		MaintErrors:          db.stats.maintErrors.Load(),
		ReclaimBacklogUnits:  db.p.ListedUnits(),
		FrontierUnits:        db.committed.Load().Meta().HighWater,
		MaxSizeUnits:         db.p.MaxUnits(),
		WrittenBytes:         db.p.WrittenBytes(),
		PinnedStates:         states,
		OldestPinnedSeq:      oldest,
		Commits:              db.stats.commits.Load(),
		Batches:              db.stats.batches.Load(),
		ParallelBatches:      db.stats.parallelBatches.Load(),
		Updates:              db.stats.updates.Load(),
		UpdateErrors:         db.stats.updateErrors.Load(),
		ApplyNanos:           db.stats.applyNanos.Load(),
		SyncNanos:            db.stats.syncNanos.Load(),
		RetiredUnits:         db.stats.retiredUnits.Load(),
		ReusedUnits:          db.stats.reusedUnits.Load(),
		Quarantined:          db.p.Quarantined(),
		SkippedUnits:         db.stats.skippedUnits.Load(),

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
	db.stats.skippedUnits.Add(uint64(units))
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

func (db *DB) clearSkipsThrough(oldestMarked uint64) {
	db.stats.skipsMu.Lock()
	defer db.stats.skipsMu.Unlock()
	kept := db.stats.skips[:0]
	var n uint64
	for _, s := range db.stats.skips {
		if s.seq > oldestMarked {
			kept = append(kept, s)
			n += uint64(s.units)
		}
	}
	for i := len(kept); i < len(db.stats.skips); i++ {
		db.stats.skips[i] = leakSkip{}
	}
	db.stats.skips = kept
	db.stats.skippedUnits.Store(n)
}
