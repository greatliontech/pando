package pando

import (
	"fmt"
	"sync"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// Maintenance: the three operations of the reclamation spec's
// Maintenance section, plus the optional background loop composing
// them. Sweep and CompactStep ride the serialized write path as
// ordinary updates and publish as normal commits; Scrub is read-only
// over a pinned snapshot.

// MaintenanceOptions configures the engine-owned background loop —
// off unless set. Each tick runs a leak-reclaim sweep when leaked
// segments are surfaced, then a compaction step; scrubs run on their
// own (typically much longer) cadence.
type MaintenanceOptions struct {
	// Interval between maintenance ticks.
	Interval time.Duration
	// CompactBudget is the per-tick relocation budget in pages
	// (default 256; negative disables compaction).
	CompactBudget int
	// ScrubEvery runs a full scrub every n ticks (0 = never).
	ScrubEvery int
}

// SweepLeaked reclaims leaked pages: everything allocated but
// unreachable from every acquirable state (current, anchor, pinned
// snapshots), not accounted by the retired-page log, and not meta.
// The leaked pages re-enter reclamation through this call's own
// commit; the surfaced quarantine count resets. Returns the number of
// pages reclaimed.
func (db *DB) SweepLeaked() (int, error) {
	swept := 0
	err := db.Update(func(tx *Tx) error {
		mark, err := db.markAcquirable(tx)
		if err != nil {
			return err
		}
		// RPL footprint and the pool: accounted, not leaked.
		db.p.RPLReach(
			func(id node.PageID) { mark.page(id) },
			func(first node.PageID, count int) { mark.run(first, count) },
		)
		// The open batch's own footprint: a group-commit batch can
		// hold EARLIER updates' work — pages they allocated (published
		// by this very commit) and pages they retired (listed by it).
		// Sweeping either class would double-account live or listed
		// pages.
		db.p.BatchReach(func(first node.PageID, count int) { mark.run(first, count) })
		var leaked []node.PageID
		for id := db.p.MetaPageCount(); id < db.p.HighWater(); id++ {
			if !mark.has(id) {
				leaked = append(leaked, id)
			}
		}
		if len(leaked) > 0 {
			tx.w.Retire(leaked...)
			// Retire alone does not dirty the transaction; the batch
			// must still publish the re-entered pages.
			tx.reg.Touch()
		}
		swept = len(leaked)
		return nil
	})
	if err == nil {
		// Completion only: a failed batch rolled the retirements back,
		// and clearing the surfaced count then would stop the
		// background loop from ever retrying the sweep.
		db.p.ResetQuarantined()
		db.stats.sweptPages.Add(uint64(swept))
	}
	return swept, err
}

// markSet is the sweep's reachability bitmap over [0, highWater).
type markSet struct {
	bits []uint64
	hw   node.PageID
}

func newMarkSet(hw node.PageID) *markSet {
	return &markSet{bits: make([]uint64, (int(hw)+63)/64), hw: hw}
}
func (m *markSet) page(id node.PageID) {
	if id < m.hw {
		m.bits[id>>6] |= 1 << (id & 63)
	}
}
func (m *markSet) run(first node.PageID, count int) {
	for i := 0; i < count; i++ {
		m.page(first + node.PageID(i))
	}
}
func (m *markSet) has(id node.PageID) bool {
	return m.bits[id>>6]&(1<<(id&63)) != 0
}

// markAcquirable marks every page reachable from every acquirable
// state, plus the meta region.
func (db *DB) markAcquirable(tx *Tx) (*markSet, error) {
	mark := newMarkSet(db.p.HighWater())
	mark.run(0, int(db.p.MetaPageCount()))
	states := db.p.MaintStates()
	seen := map[uint64]struct{}{}
	for _, m := range states {
		if _, ok := seen[m.Seq]; ok {
			continue
		}
		seen[m.Seq] = struct{}{}
		if err := db.markState(m, mark); err != nil {
			return nil, err
		}
	}
	// The transaction's own view needs no separate walk: earlier
	// same-batch updates' state is covered by BatchReach above (their
	// allocations and retirements), and everything older is committed
	// state the metas cover.
	_ = tx
	return mark, nil
}

// markState marks one state's full reachable set: its registry tree
// and every named tree.
func (db *DB) markState(m file.Meta, mark *markSet) error {
	regLeaf, regBranch := tree.RegistryLayouts()
	cfg := tree.RegistryConfig(db.p.PageSize(), db.p.Checksums())
	var reg tree.Tree
	reg.ResetReader(cfg, regLeaf, regBranch, node.PageID(m.Root), db.p)
	if err := reg.Reach(mark.page, mark.run); err != nil {
		return err
	}
	return db.eachTree(&reg, db.p, func(name string, rec tree.RegRecord, t *tree.Tree) error {
		return t.Reach(mark.page, mark.run)
	})
}

// eachTree decodes every registry entry of reg and hands a reader
// tree per entry to f.
func (db *DB) eachTree(reg *tree.Tree, r tree.PageReader, f func(name string, rec tree.RegRecord, t *tree.Tree) error) error {
	c := reg.Cursor()
	var recs []struct {
		name string
		rec  tree.RegRecord
	}
	for ok := c.First(); ok; ok = c.Next() {
		v, err := c.Value()
		if err != nil {
			return err
		}
		rec, err := tree.DecodeRegRecord(v)
		if err != nil {
			return err
		}
		recs = append(recs, struct {
			name string
			rec  tree.RegRecord
		}{string(c.Key()), rec})
	}
	if err := c.Err(); err != nil {
		return err
	}
	for _, e := range recs {
		l, b, err := layoutsOf(e.rec)
		if err != nil {
			return err
		}
		var t tree.Tree
		t.ResetReader(db.maintNodeConfig(e.rec), l, b, e.rec.Root, r)
		if err := f(e.name, e.rec, &t); err != nil {
			return err
		}
	}
	return nil
}

// maintNodeConfig is nodeConfig without a transaction.
func (db *DB) maintNodeConfig(rec tree.RegRecord) node.Config {
	return node.Config{
		PageSize:     db.p.PageSize(),
		GroupTarget:  int(rec.GroupTarget),
		SuffixWidth:  int(rec.SuffixWidth),
		Checksums:    db.p.Checksums(),
		BufferFence:  rec.Policy&tree.PolicyFence != 0,
		Sidecar:      rec.Policy&tree.PolicySidecar != 0,
		DrainFullest: rec.Policy&tree.PolicyDrainFullest != 0,
	}
}

// ScrubFault is one digest mismatch a scrub surfaced.
type ScrubFault struct {
	Page node.PageID // page id, or the run's head
	Err  error
}

// ScrubReport summarizes a scrub pass.
type ScrubReport struct {
	Pages  int // node pages verified
	Runs   int // extent runs verified
	Faults []ScrubFault
}

// Scrub re-verifies the digest of every page and extent run reachable
// from the current committed state, verification caches
// notwithstanding (ScrubPage/ScrubRun re-hash unconditionally).
// Read-only; mismatches are collected, never fatal. A tree whose
// structure cannot even be walked (a corrupt interior page) records
// one fault carrying the walk error and the pass continues with the
// remaining trees.
func (db *DB) Scrub() (ScrubReport, error) {
	var rep ScrubReport
	err := db.View(func(tx *Tx) error {
		regLeaf, regBranch := tree.RegistryLayouts()
		cfg := tree.RegistryConfig(db.p.PageSize(), db.p.Checksums())
		var reg tree.Tree
		reg.ResetReader(cfg, regLeaf, regBranch, tx.regRoot, tx.r)
		// Every read below goes through the pinned snapshot's mapping
		// view — never Pager.Page, whose dirty-map probe races the
		// live write path (a concurrent-map fatal would halt the
		// engine, the exact thing REQ-maint-scrub forbids).
		snap, ok := tx.r.(*pager.Snap)
		if !ok {
			return fmt.Errorf("pando: scrub requires a snapshot reader")
		}
		scrubTree := func(t *tree.Tree) {
			err := t.Reach(
				func(id node.PageID) {
					rep.Pages++
					if err := snap.ScrubPage(id); err != nil {
						rep.Faults = append(rep.Faults, ScrubFault{Page: id, Err: err})
					}
				},
				func(head node.PageID, pages int) {
					rep.Runs++
					if err := snap.ScrubRun(head, pages); err != nil {
						rep.Faults = append(rep.Faults, ScrubFault{Page: head, Err: err})
					}
				},
			)
			if err != nil {
				rep.Faults = append(rep.Faults, ScrubFault{Err: err})
			}
		}
		scrubTree(&reg)
		return db.eachTree(&reg, tx.r, func(name string, rec tree.RegRecord, t *tree.Tree) error {
			scrubTree(t)
			return nil
		})
	})
	db.stats.scrubbedPages.Add(uint64(rep.Pages))
	db.stats.scrubFaults.Add(uint64(len(rep.Faults)))
	return rep, err
}

// CompactReport summarizes one compaction step.
type CompactReport struct {
	Moved    int    // pages vacated off the tail this step
	Done     bool   // every tree finished under the budget
	Released uint64 // pages released by frontier lowering, lifetime
}

// maintFullPassEvery is the loop cadence's bootstrap window: after an
// idle tick, the full candidate-hunting pass (and the whole-log drain
// bootstrapping segment migration) runs only every this-many loop
// ticks. The window rides a loop-private tick counter — explicit
// CompactStep calls are unconditional and must not shift it.
// Numerically equal to the pager's segment reserve by coincidence —
// the two are unrelated knobs.
const maintFullPassEvery = 8

// CompactStep relocates up to budget live pages off the file's tail
// (the region above highWater-budget) to reclaimed low space, then
// arms a release: a wholly free tail lowers the allocation frontier
// and shrinks the file at the next slot-writing commit. Incremental —
// repeated steps converge as the log cycles tail entries into reach.
// Unconditional: every call runs its full pass (REQ-maint-compact);
// the background loop's cadence policy lives in its private tick,
// never here.
func (db *DB) CompactStep(budget int) (CompactReport, error) {
	return db.compactStep(budget, false)
}

// compactStep is CompactStep's body. cadenced (the background loop's
// private mode) permits declining the candidate walk while idle: a
// prior step that produced no frontier release marks the cadence
// idle — motion alone is not progress; under steady churn with low
// free space available a walk can relocate its full budget forever
// while fresh growth re-populates the tail, injecting a budget-sized
// commit per tick without bound — and idle ticks then skip the walk
// (and the commit) until a release or the tail-free probe restores
// full speed, with a full pass every maintFullPassEvery ticks as the
// bootstrap.
func (db *DB) compactStep(budget int, cadenced bool) (CompactReport, error) {
	var rep CompactReport
	if budget <= 0 {
		return rep, fmt.Errorf("pando: compaction budget %d", budget)
	}
	relBefore := db.p.ReleasedPages()
	err := db.Update(func(tx *Tx) error {
		// A skipped tick verified nothing and must not claim
		// completion: Done stays false (the next full pass renders
		// the real verdict).
		db.stats.maintSteps.Add(1)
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
		if cadenced && db.stats.maintIdle.Load() && !tailFree && window%maintFullPassEvery != 0 {
			db.stats.maintSkips.Add(1)
			return nil
		}
		// Arm before this step's own commit: prior steps' retirements
		// may already sit pooled at the tail, releasable now.
		db.p.ArmRelease()
		names, err := treeNames(tx)
		if err != nil {
			return err
		}
		// Adaptive depth: a bound of hw-budget can demand more
		// below-bound space than the file holds free (dense files) —
		// halve the span until the walk makes progress or the span
		// bottoms out. Each attempt is safe on its own; a stalled one
		// moves nothing.
		hw := db.p.HighWater()
		remaining := budget
		done := true
		for span := node.PageID(budget); span >= 1; span /= 2 {
			bound := node.PageID(0)
			if span < hw {
				bound = hw - span
			}
			if bound <= db.p.MetaPageCount() {
				bound = db.p.MetaPageCount() + 1
			}
			if bound >= hw {
				break
			}
			movedBefore := rep.Moved
			attemptDone := true
			attempt := func() error {
				db.p.SetMaintBound(bound)
				// Deferred so a panicking closure cannot leave the
				// bound clipping every later batch's reuse.
				defer db.p.ClearMaintBound()
				relocate := func(t *tree.Tree) error {
					if remaining <= 0 {
						attemptDone = false
						return nil
					}
					moved, d, err := t.Relocate(bound, remaining, db.p.MaintCanAlloc)
					rep.Moved += moved
					remaining -= moved
					if !d {
						attemptDone = false
					}
					return err
				}
				// Every named tree through its transaction handle
				// (roots flow into the registry flush), then the
				// registry itself.
				for _, name := range names {
					h, err := tx.Tree(name)
					if err != nil {
						return err
					}
					if err := relocate(h.t); err != nil {
						return err
					}
				}
				return relocate(&tx.reg)
			}
			if err := attempt(); err != nil {
				return err
			}
			done = attemptDone
			if rep.Moved > movedBefore || attemptDone || remaining <= 0 {
				break // progress, completion, or budget spent
			}
		}
		// Drain the whole eligible log before this step's commit ONLY
		// when the frontier's top page is reclaimable at all: the
		// release computes its boundary over pool-held pages and
		// demand pulls never surface the tail, but when live content
		// pins the frontier no drain can help, and the drain's
		// full-accounting cycle is pure cost.
		// The migration cadence: log segments sit at the tip after
		// fresh growth and only the drain-and-re-retire cycle (with
		// lowest-first placement) moves them down, so a pinned tip is
		// not always final — the maintFullPassEvery cadence drains
		// regardless, bootstrapping the migration at a fraction of its
		// cost. The tail-free probe catches the ready-to-release case
		// exactly.
		drained := false
		// The drain's %-cadence rides each population's own private
		// counter: a cadenced bootstrap tick (the same window that
		// forces its full pass) must also carry the drain, or the two
		// windows desync and the loop's full passes never bootstrap
		// the segment migration; explicit calls amortize over their
		// own counter, un-shiftable by loop ticks — and vice versa —
		// by construction.
		if tailFree || window%maintFullPassEvery == 0 {
			db.p.MaintDrainLog()
			drained = true
		}
		// Publish only when there is something to publish: moved
		// content, a drained pool for the armed release, or owed
		// release state. A genuinely idle step (frontier pinned,
		// nothing moved) skips the commit entirely — the fsync is the
		// step's dominant cost, and paying it to publish nothing is
		// pure per-step overhead under steady churn.
		if rep.Moved > 0 || drained || db.p.ReleaseOwed() {
			tx.reg.Touch()
		}
		rep.Done = done
		return nil
	})
	if err == nil {
		// The checkpoint advances the anchor (and so the reclaim
		// floor) past this step's retirements, letting the NEXT
		// step's commit pull and release them; it also applies any
		// shrink whose naming slot just became durable. The arm
		// itself is set only inside the step's closure — pager
		// maintenance state is the write path's.
		if cerr := db.Checkpoint(); cerr != nil {
			err = cerr
		}
	}
	if err == nil {
		// After the checkpoint: in anchored sync the release applies
		// inside it, and storing earlier would record every releasing
		// anchored step as idle. An errored step never records idle —
		// the retry runs at full cadence.
		//
		// Idle is measured against the step's OBJECTIVE — a frontier
		// release — never against motion (see compactStep's doc). A
		// genuinely converging drain releases (or trips the tail-free
		// probe) and keeps full cadence through those signals alone.
		db.stats.maintIdle.Store(db.p.ReleasedPages() == relBefore)
	}
	db.stats.relocatedPages.Add(uint64(rep.Moved))
	rep.Released = db.p.ReleasedPages()
	return rep, err
}

// treeNames lists every registry entry name in the transaction's view.
func treeNames(tx *Tx) ([]string, error) {
	c := tx.reg.Cursor()
	var names []string
	for ok := c.First(); ok; ok = c.Next() {
		names = append(names, string(c.Key()))
	}
	return names, c.Err()
}

// maintLoop is the background scheduler over the three operations.
type maintLoop struct {
	stop chan struct{}
	wg   sync.WaitGroup
}

func (db *DB) startMaintenance(opt MaintenanceOptions) {
	if opt.Interval <= 0 {
		opt.Interval = time.Minute
	}
	if opt.CompactBudget == 0 {
		opt.CompactBudget = 256
	}
	db.maint = &maintLoop{stop: make(chan struct{})}
	db.maint.wg.Add(1)
	go func() {
		defer db.maint.wg.Done()
		tick := time.NewTicker(opt.Interval)
		defer tick.Stop()
		n := 0
		for {
			select {
			case <-db.maint.stop:
				return
			case <-tick.C:
			}
			n++
			if db.Stats().Quarantined > 0 {
				_, _ = db.SweepLeaked()
			}
			if opt.CompactBudget > 0 {
				_, _ = db.compactStep(opt.CompactBudget, true)
			}
			if opt.ScrubEvery > 0 && n%opt.ScrubEvery == 0 {
				_, _ = db.Scrub()
			}
		}
	}()
}

func (db *DB) stopMaintenance() {
	if db.maint == nil {
		return
	}
	close(db.maint.stop)
	db.maint.wg.Wait()
	db.maint = nil
}
