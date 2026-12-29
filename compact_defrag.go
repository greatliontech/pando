package pando

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// CompactReport summarizes one DB.CompactStep call.
type CompactReport struct {
	Moved    int    // live 4 KiB units relocated off the file tail in this step (may exceed budget for one oversized run)
	Done     bool   // true when all trees finished within the step budget
	Released uint64 // cumulative 4 KiB units lowered from the allocation frontier during this open
}

// CompactStep advances tail compaction by one step using a relocation budget
// of up to budget 4 KiB units (budget must be > 0, and one single oversized run
// larger than budget may still be relocated from already-pooled space).
//
// Relocation and frontier lowering alternate across steps: one step relocates
// live units off the file tail and retires them, and a follow-up step drains
// the retired-page log, checkpoints durably, and lowers the allocation
// frontier (shrinking the file once no pinned snapshots reference the freed
// tail). Call repeatedly while rep.Moved > 0 or rep.Released increases (or
// until Stats.FrontierUnits reaches your target), or enable automatic
// compaction via Options.Maintenance.
//
// ctx is honored before the relocation transaction begins (with ErrClosed,
// ErrFaulted, ErrReadOnly, and budget validation taking precedence) and before
// the follow-up Checkpoint begins.
func (db *DB) CompactStep(ctx context.Context, budget int) (CompactReport, error) {
	return db.compactStep(ctx, budget, false, false)
}

func (db *DB) compactStep(ctx context.Context, budget int, cadenced, accelerated bool) (CompactReport, error) {
	var rep CompactReport
	if err := db.checkWritable(); err != nil {
		return rep, err
	}
	if budget <= 0 {
		return rep, fmt.Errorf("pando: compaction budget %d", budget)
	}
	relBefore := db.p.ReleasedUnits()
	skipped, owed := false, false
	err := db.Update(ctx, func(tx *Tx) error {
		db.stats.maintSteps.Add(1)
		if hook := db.maintCompactHook.Load(); hook != nil {
			(*hook)()
		}
		if cadenced && db.p.TakeLaggingReleased() {
			db.sched.accelQuota = maintAccelQuota
		}
		var window uint64
		if cadenced {
			window = db.stats.maintTicks.Add(1)
		} else {
			window = db.stats.maintCalls.Add(1)
		}
		tailFree := db.p.MaintTailFree()
		if tailFree {
			db.stats.maintTailFree.Add(1)
		}
		if cadenced && !accelerated && db.stats.maintIdle.Load() && !tailFree && window%maintCompactPassEvery != 0 {
			db.stats.maintSkips.Add(1)
			skipped, owed = true, db.p.ReleaseOwed()
			return nil
		}
		db.p.ArmRelease()
		names, err := tx.Trees(nil, nil)
		if err != nil {
			return err
		}
		hw := db.p.HighWater()
		remaining := budget
		done := true
		esc := &tree.RelocEscalation{CanPlace: db.p.MaintCanAllocPooled}
		for span := node.UnitID(budget); span >= 1; span /= 2 {
			bound := node.UnitID(0)
			if span < hw {
				bound = hw - span
			}
			if bound <= db.p.MetaUnitCount() {
				bound = db.p.MetaUnitCount() + 1
			}
			if bound >= hw {
				break
			}
			movedBefore := rep.Moved
			attemptDone := true
			attempt := func() error {
				db.p.SetMaintBound(bound)
				defer db.p.ClearMaintPlacement()
				moved, d, err := relocateAll(tx, names, bound, ^node.UnitID(0), remaining, db.p.MaintCanAlloc, esc)
				rep.Moved += moved
				remaining -= moved
				attemptDone = d
				return err
			}
			if err := attempt(); err != nil {
				return err
			}
			done = attemptDone
			if rep.Moved > movedBefore || attemptDone || remaining <= 0 {
				break
			}
		}
		drained := false
		if tailFree || accelerated || window%maintDrainEvery == 0 {
			db.p.MaintDrainLog()
			drained = true
		}
		if rep.Moved > 0 || drained || db.p.ReleaseOwed() {
			tx.reg().Touch()
		}
		rep.Done = done
		return nil
	})
	if err != nil {
		return CompactReport{Released: db.p.ReleasedUnits()}, err
	}
	db.stats.relocatedUnits.Add(uint64(rep.Moved))
	if !skipped || owed {
		if cerr := db.followUpCheckpoint(ctx); cerr != nil {
			err = cerr
		}
	}
	if err == nil {
		db.stats.maintIdle.Store(db.p.ReleasedUnits() == relBefore)
	}
	rep.Released = db.p.ReleasedUnits()
	return rep, err
}

func (db *DB) followUpCheckpoint(ctx context.Context) error {
	if !db.p.Anchored() && db.coord == nil && !db.p.ReleaseOwedAtomic() {
		if err := db.checkWritable(); err != nil {
			return err
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return nil
	}
	return db.Checkpoint(ctx)
}

// relocateAll runs one budgeted relocation pass over every named
// tree (through its transaction handle, so roots flow into the
// registry flush) and then the registry itself, targeting the window
// [lo, hi).
func relocateAll(tx *Tx, names []string, lo, hi node.UnitID, budget int, canAlloc func(n, reserveFrames, frameUnits int) bool, esc *tree.RelocEscalation) (moved int, done bool, err error) {
	remaining := budget
	done = true
	for _, name := range names {
		if remaining <= 0 {
			done = false
			break
		}
		_, alreadyOpen := tx.getOpen(name)
		h, usedScratch, err := tx.openExistingTree(name, true)
		if err != nil {
			return moved, false, err
		}
		m, d, err := h.t.RelocateRange(lo, hi, remaining, canAlloc, esc)
		moved += m
		remaining -= m
		if !d {
			done = false
		}
		tx.finishMaintTree(name, h, alreadyOpen, usedScratch)
		if err != nil {
			return moved, false, err
		}
	}
	if remaining <= 0 {
		return moved, false, nil
	}
	m, d, err := tx.reg().RelocateRange(lo, hi, remaining, canAlloc, esc)
	moved += m
	if !d {
		done = false
	}
	if err != nil {
		return moved, false, err
	}
	return moved, done, nil
}

// DefragReport summarizes one DB.DefragStep slice.
type DefragReport struct {
	Windows     int      // number of fragmented regions targeted by the active circuit (0 when none needed)
	Moved       int      // live 4 KiB units vacated from target regions in this slice
	Packed      int      // 4 KiB units coalesced into contiguous free runs at circuit completion
	Marked      int      // target regions verified wholly free and packed at completion
	Chosen      []uint64 // starting unit IDs of target regions (populated on the circuit-starting slice only)
	CircuitDone bool     // true when this slice finished the active defragmentation circuit
}

type defragCircuit struct {
	windows   []node.UnitRange
	winSize   int
	names     []string
	base      int   // rotation offset the names were built with
	treeIdx   int   // index into names (len(names) = the registry's turn)
	resume    []int // current tree's paused child-index path
	slices    int   // slices this circuit has run (the duration cap)
	wedged    int   // consecutive no-progress same-position slices
	completed bool  // unifying slice finished, awaiting end-of-batch exclusion teardown
}

type defragSavepoint struct {
	hasCircuit bool
	circuit    defragCircuit
	rot        int
}

func (db *DB) saveDefragInto(sp *defragSavepoint) {
	sp.rot = db.defragRot
	if db.defrag == nil {
		sp.hasCircuit = false
		return
	}
	sp.hasCircuit = true
	wins := append(sp.circuit.windows[:0], db.defrag.windows...)
	res := append(sp.circuit.resume[:0], db.defrag.resume...)
	sp.circuit = *db.defrag
	sp.circuit.windows = wins
	sp.circuit.resume = res
}

func (db *DB) restoreDefrag(sp *defragSavepoint) {
	db.defragRot = sp.rot
	if !sp.hasCircuit {
		if db.defrag != nil {
			db.defrag = nil
			db.p.SetCircuitExclusions(nil)
		}
		return
	}
	if db.defrag == nil {
		db.defrag = &defragCircuit{}
	}
	wins := append(db.defrag.windows[:0], sp.circuit.windows...)
	res := append(db.defrag.resume[:0], sp.circuit.resume...)
	*db.defrag = sp.circuit
	db.defrag.windows = wins
	db.defrag.resume = res
	db.p.SetCircuitExclusions(db.defrag.windows)
}

const (
	maintCircuitSliceCap    = 64
	maintWedgeSlices        = 3
	maintVisitsPerBudget    = 16
	defragWindowsPerCircuit = 8
)

func (c *defragCircuit) wedgeAdvance(moved int, paused []int) bool {
	if moved == 0 && slices.Equal(paused, c.resume) {
		c.wedged++
		return c.wedged >= maintWedgeSlices
	}
	c.wedged = 0
	return false
}

// DefragStep advances incremental free-space defragmentation by one bounded
// slice of up to budget 4 KiB units (budget must be > 0). A defragmentation
// circuit evacuates live pages from fragmented regions across one or more
// calls so reclaimed space coalesces into contiguous multi-unit runs for large
// nodes and overflow extents. Use CompactStep to shrink file size and
// DefragStep to reduce internal fragmentation (both run automatically when
// Options.Maintenance is enabled).
//
// ctx is honored before the defragmentation transaction begins (with ErrClosed,
// ErrFaulted, ErrReadOnly, and budget validation taking precedence) and before
// the follow-up Checkpoint begins.
func (db *DB) DefragStep(ctx context.Context, budget int) (DefragReport, error) {
	return db.defragStep(ctx, budget, false, false)
}

func (db *DB) defragStep(ctx context.Context, budget int, cadenced, accelerated bool) (DefragReport, error) {
	var rep DefragReport
	if err := db.checkWritable(); err != nil {
		return rep, err
	}
	if budget <= 0 {
		return rep, fmt.Errorf("pando: defrag budget %d", budget)
	}
	skipped, owed := false, false
	err := db.Update(ctx, func(tx *Tx) error {
		db.stats.maintSteps.Add(1)
		if db.defrag != nil && db.defrag.completed {
			if cadenced {
				db.stats.maintSkips.Add(1)
			}
			skipped, owed = true, db.p.ReleaseOwed()
			return nil
		}
		if cadenced {
			if db.p.LivePins() {
				if db.defrag != nil {
					db.p.SetCircuitExclusions(nil)
					db.defrag = nil
				}
				db.stats.maintSkips.Add(1)
				skipped, owed = true, db.p.ReleaseOwed()
				return nil
			}
			if db.defrag == nil && !accelerated {
				tick := db.stats.defragTicks.Add(1)
				if tick%maintDefragStartEvery != 0 {
					db.stats.maintSkips.Add(1)
					skipped, owed = true, db.p.ReleaseOwed()
					return nil
				}
			}
		}
		if db.defrag == nil {
			wins := db.p.DefragTargetsScratch(budget, defragWindowsPerCircuit)
			if len(wins) == 0 {
				if cadenced {
					db.sched.accelQuota = 0
				}
				return nil
			}
			names, err := tx.Trees(nil, nil)
			if err != nil {
				return err
			}
			if n := len(names); n > 0 {
				rot := db.defragRot % n
				names = append(append([]string(nil), names[rot:]...), names[:rot]...)
			}
			c := &defragCircuit{winSize: budget, names: names, base: db.defragRot}
			c.windows = append(c.windows, wins...)
			db.p.SetCircuitExclusions(wins)
			db.defrag = c
			for _, w := range wins {
				rep.Chosen = append(rep.Chosen, uint64(w.Lo))
			}
		}
		c := db.defrag
		rep.Windows = len(c.windows)
		db.p.SetBestFitPlacement()
		defer db.p.ClearMaintPlacement()
		visits := budget * maintVisitsPerBudget
		relocBudget := budget
		esc := &tree.RelocEscalation{CanPlace: db.p.MaintCanAllocPooled}
		for c.treeIdx <= len(c.names) && visits > 0 && relocBudget > 0 {
			var (
				tr          *tree.Tree
				h           *Tree
				name        string
				alreadyOpen bool
				usedScratch bool
			)
			if c.treeIdx == len(c.names) {
				tr = tx.reg()
			} else {
				name = c.names[c.treeIdx]
				_, alreadyOpen = tx.getOpen(name)
				var err error
				h, usedScratch, err = tx.openExistingTree(name, true)
				if err != nil {
					if !errors.Is(err, ErrTreeNotFound) {
						return err
					}
					c.treeIdx++
					c.resume = nil
					continue
				}
				tr = h.t
			}
			moved, visited, paused, done, err := tr.RelocateCircuitSlice(c.windows, relocBudget, visits, c.resume, db.p.MaintCanAlloc, esc)
			if h != nil {
				tx.finishMaintTree(name, h, alreadyOpen, usedScratch)
			}
			rep.Moved += moved
			relocBudget -= moved
			visits -= visited
			if err != nil {
				return err
			}
			if done {
				c.treeIdx++
				c.resume = nil
				continue
			}
			if c.wedgeAdvance(moved, paused) {
				db.defragRot = c.base + c.treeIdx + 1
				c.treeIdx = len(c.names) + 1
				c.resume = nil
				break
			}
			c.resume = paused
			break
		}
		c.slices++
		if c.slices >= maintCircuitSliceCap && c.treeIdx <= len(c.names) {
			db.defragRot = c.base + c.treeIdx
			c.treeIdx = len(c.names) + 1
			c.resume = nil
		}
		if c.treeIdx > len(c.names) {
			db.p.MaintDrainLog()
			for _, w := range c.windows {
				already := db.p.RetiredInRange(node.UnitID(w.Lo), node.UnitID(w.Hi))
				ids := db.p.PoolDrainRegion(node.UnitID(w.Lo), node.UnitID(w.Hi))
				db.p.Retire(ids...)
				rep.Packed += len(ids) + already
				if len(ids)+already > c.winSize {
					return fmt.Errorf("pando: window [%d,%d) accounted %d pages of %d — double-listed pages", w.Lo, w.Hi, len(ids)+already, c.winSize)
				}
				if len(ids)+already == c.winSize {
					db.p.MarkPacked(node.UnitID(w.Lo), node.UnitID(w.Hi))
					rep.Marked++
				}
			}
			c.completed = true
			rep.CircuitDone = true
		}
		if rep.Moved > 0 || rep.Packed > 0 {
			tx.reg().Touch()
		}
		return nil
	})
	if err != nil {
		return DefragReport{}, err
	}
	if rep.CircuitDone {
		db.stats.defragPacked.Add(uint64(rep.Packed))
		if cadenced && rep.Marked == 0 {
			db.sched.accelQuota = 0
		}
	}
	db.stats.relocatedUnits.Add(uint64(rep.Moved))
	if !skipped || owed {
		if cerr := db.followUpCheckpoint(ctx); cerr != nil {
			err = cerr
		}
	}
	return rep, err
}
