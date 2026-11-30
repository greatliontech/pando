package pando

import (
	"errors"
	"fmt"
	"slices"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// CompactReport summarizes one compaction step.
type CompactReport struct {
	Moved    int    // units vacated off the tail this step
	Done     bool   // every tree finished under the budget
	Released uint64 // units released by frontier lowering, lifetime
}

// CompactStep relocates up to budget live units off the file's tail
// (the region above highWater-budget) to reclaimed low space, then
// arms a release: a wholly free tail lowers the allocation frontier
// and shrinks the file at the next slot-writing commit
// (REQ-maint-compact).
func (db *DB) CompactStep(budget int) (CompactReport, error) {
	return db.compactStep(budget, false, false)
}

func (db *DB) compactStep(budget int, cadenced, accelerated bool) (CompactReport, error) {
	var rep CompactReport
	if err := db.checkWritable(); err != nil {
		return rep, err
	}
	if budget <= 0 {
		return rep, fmt.Errorf("pando: compaction budget %d", budget)
	}
	relBefore := db.p.ReleasedUnits()
	skipped, owed := false, false
	err := db.Update(func(tx *Tx) error {
		db.stats.maintSteps.Add(1)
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
		if cerr := db.Checkpoint(); cerr != nil {
			err = cerr
		}
	}
	if err == nil {
		db.stats.maintIdle.Store(db.p.ReleasedUnits() == relBefore)
	}
	rep.Released = db.p.ReleasedUnits()
	return rep, err
}

// relocateAll runs one budgeted relocation pass over every named
// tree (through its transaction handle, so roots flow into the
// registry flush) and then the registry itself, targeting the window
// [lo, hi).
func relocateAll(tx *Tx, names []string, lo, hi node.UnitID, budget int, canAlloc func(n, reserveFrames, frameUnits int) bool, esc *tree.RelocEscalation) (moved int, done bool, err error) {
	remaining := budget
	done = true
	relocate := func(t *tree.Tree) error {
		if remaining <= 0 {
			done = false
			return nil
		}
		m, d, err := t.RelocateRange(lo, hi, remaining, canAlloc, esc)
		moved += m
		remaining -= m
		if !d {
			done = false
		}
		return err
	}
	for _, name := range names {
		h, err := tx.Tree(name)
		if err != nil {
			return moved, false, err
		}
		if err := relocate(h.t); err != nil {
			return moved, false, err
		}
	}
	if err := relocate(tx.reg()); err != nil {
		return moved, false, err
	}
	return moved, done, nil
}

// DefragReport is one defragmentation slice's outcome.
type DefragReport struct {
	Windows     int      // windows the ACTIVE circuit targets; 0 = no circuit and no pack-worthy window
	Moved       int      // live units vacated by this slice
	Packed      int      // units re-entered unified at circuit completion
	Marked      int      // windows verified wholly reclaimable and ledgered at completion
	Chosen      []uint64 // window start unit ids, set on the circuit-STARTING slice only
	CircuitDone bool     // this slice completed the circuit
}

type defragCircuit struct {
	windows   []node.UnitRange
	winSize   int
	names     []string
	base      int   // rotation offset the names were built with
	treeIdx   int   // index into names; len(names) = the registry's turn
	resume    []int // current tree's paused child-index path
	slices    int   // slices this circuit has run (the duration cap)
	wedged    int   // consecutive no-progress same-position slices
	completed bool  // unifying slice finished; awaiting end-of-batch exclusion teardown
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

// DefragStep advances defragmentation by ONE bounded slice
// (REQ-maint-defrag).
func (db *DB) DefragStep(budget int) (DefragReport, error) {
	return db.defragStep(budget, false, false)
}

func (db *DB) defragStep(budget int, cadenced, accelerated bool) (DefragReport, error) {
	var rep DefragReport
	if err := db.checkWritable(); err != nil {
		return rep, err
	}
	if budget <= 0 {
		return rep, fmt.Errorf("pando: defrag budget %d", budget)
	}
	skipped, owed := false, false
	err := db.Update(func(tx *Tx) error {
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
			var tr *tree.Tree
			if c.treeIdx == len(c.names) {
				tr = tx.reg()
			} else {
				h, err := tx.Tree(c.names[c.treeIdx])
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
		if cerr := db.Checkpoint(); cerr != nil {
			err = cerr
		}
	}
	return rep, err
}
