package pando

import (
	"errors"
	"fmt"
	"slices"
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
// off unless set. Each tick runs a leak-reclaim sweep when a leak is
// surfaced — quarantined retired-page-log segments, or units a
// lenient drop left to the sweep — then a compaction step; scrubs
// run on their own (typically much longer) cadence.
type MaintenanceOptions struct {
	// Interval between maintenance ticks.
	Interval time.Duration
	// CompactBudget is the per-tick relocation budget in units
	// (default 256; negative disables compaction).
	CompactBudget int
	// ScrubEvery runs a full scrub every n ticks (0 = never).
	ScrubEvery int
}

// SweepLeaked reclaims leaked units: everything allocated but
// unreachable from every acquirable state (current, anchor, pinned
// snapshots), not accounted by the retired-page log, and not meta.
// The leaked units re-enter reclamation through this call's own
// commit; the surfaced quarantine count resets, and so does a lenient
// drop's signal when every state this sweep marked is the drop's
// commit or later — a sweep over an older state that still reaches
// the dropped tree settles nothing of it. Returns the number of
// units reclaimed.
func (db *DB) SweepLeaked() (int, error) {
	swept := 0
	var oldestMarked uint64
	err := db.Update(func(tx *Tx) error {
		mark, oldest, err := db.markAcquirable()
		if err != nil {
			return err
		}
		oldestMarked = oldest
		// This sweep settles every standing signal when no marked
		// state precedes the newest drop and this batch holds no new
		// drop: its commit clears the meta's mark.
		if newest, ok := db.newestSkip(); (!ok || newest <= oldest) && tx.skipFaults == 0 && db.p.LeakPending() {
			// The settle rides this batch's commit: a sweep that found
			// nothing to reclaim must still publish, or the mark would
			// outlive every record and arm a full sweep at every open.
			db.p.SettleLeak()
			tx.reg.Touch()
		}
		// RPL footprint and the pool: accounted, not leaked.
		db.p.RPLReach(func(first node.UnitID, count int) { mark.run(first, count) })
		// The open batch's own footprint: a group-commit batch can
		// hold EARLIER updates' work — pages they allocated (published
		// by this very commit) and pages they retired (listed by it).
		// Sweeping either class would double-account live or listed
		// pages.
		db.p.BatchReach(func(first node.UnitID, count int) { mark.run(first, count) })
		var leaked []node.UnitID
		for id := db.p.MetaUnitCount(); id < db.p.HighWater(); id++ {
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
		db.clearSkipsThrough(oldestMarked)
		db.stats.sweptUnits.Add(uint64(swept))
	}
	return swept, err
}

// markSet is the sweep's reachability bitmap over [0, highWater).
type markSet struct {
	bits []uint64
	hw   node.UnitID
}

func newMarkSet(hw node.UnitID) *markSet {
	return &markSet{bits: make([]uint64, (int(hw)+63)/64), hw: hw}
}
func (m *markSet) page(id node.UnitID) {
	if id < m.hw {
		m.bits[id>>6] |= 1 << (id & 63)
	}
}
func (m *markSet) run(first node.UnitID, count int) {
	for i := 0; i < count; i++ {
		m.page(first + node.UnitID(i))
	}
}
func (m *markSet) has(id node.UnitID) bool {
	return m.bits[id>>6]&(1<<(id&63)) != 0
}

// markAcquirable marks every page reachable from every acquirable
// state, plus the meta region, and reports the oldest marked state's
// commit seq — what a lenient drop's signal is settled against.
func (db *DB) markAcquirable() (*markSet, uint64, error) {
	mark := newMarkSet(db.p.HighWater())
	mark.run(0, int(db.p.MetaUnitCount()))
	states := db.p.MaintStates()
	seen := map[uint64]struct{}{}
	oldest := ^uint64(0)
	for _, m := range states {
		if m.Seq < oldest {
			oldest = m.Seq
		}
		if _, ok := seen[m.Seq]; ok {
			continue
		}
		seen[m.Seq] = struct{}{}
		if err := db.markState(m, mark); err != nil {
			return nil, 0, err
		}
	}
	// The sweeping transaction's own view needs no separate walk:
	// earlier same-batch updates' state is covered by the caller's
	// BatchReach (their allocations and retirements), and everything
	// older is committed state the metas cover.
	return mark, oldest, nil
}

// markState marks one state's full reachable set: its registry tree
// and every named tree (walkReach).
func (db *DB) markState(m file.Meta, mark *markSet) error {
	// The marks derive from page content — a branch's children, a
	// registry leaf's records — so every frame the walk reads is
	// re-verified with the verification cache bypassed: a frame
	// rotted after the open verified it would mispoint the marks and
	// the sweep would re-enter live pages under committed data. A
	// mismatch ends the marking with the fault and the sweep frees
	// nothing; extent runs carry no structure and keep their marks
	// unverified. Every state's pages lie in the file the committed
	// snapshot's view maps, so one view verifies them all.
	return db.walkReach(node.UnitID(m.Root), db.p, reachWalk{
		mark:   mark,
		verify: db.committed.Load().ScrubFrame,
	})
}

// reachWalk parameterizes walkReach: the mark set every reached unit
// enters; the frame verifier (a view's ScrubFrame — the walk's own
// reads trust the open's verified set, so a frame rotted since the
// open verified it is caught here, caches notwithstanding); and the
// extent-run action beyond marking (nil to mark alone).
type reachWalk struct {
	mark   *markSet
	verify func(id node.UnitID, units int) error
	run    func(head node.UnitID, units int) error
}

// walkReach marks every unit the state rooted at root reaches through
// r: the registry's frames, every named tree's frames and sidecar
// chains, and every extent run — the one walk the sweep's marking and
// the clone's reach share. Frames are reported by head id and marked
// over their whole unit run (REQ-maint-scrub's reach-marking
// granularity): head-only marking would read a live frame's tail
// units as unreachable. The first fault ends the walk — a frame the
// verifier refuses, a page whose structure refuses to parse, a tree
// the registry cannot serve (nil onUnserved: a skipped tree's pages
// would read as unreachable) — and a faulted walk's marks are never
// consumed: the sweep refuses and the clone refuses, so whether a
// rejected frame was marked is immaterial (it is, as defence in
// depth).
func (db *DB) walkReach(root node.UnitID, r tree.PageReader, w reachWalk) error {
	var fault error
	frame := func(id node.UnitID, units int) error {
		w.mark.run(id, units)
		if err := w.verify(id, units); err != nil {
			if fault == nil {
				fault = err
			}
			return err
		}
		return nil
	}
	run := func(head node.UnitID, units int) {
		w.mark.run(head, units)
		if w.run != nil {
			if err := w.run(head, units); err != nil && fault == nil {
				fault = err
			}
		}
	}
	var reg tree.Tree
	db.resetRegistry(&reg, root, r, nil)
	err := reg.ReachRecords(frame, run, nil, nil)
	if fault != nil {
		return fault
	}
	if err != nil {
		return err
	}
	err = db.eachTree(&reg, r, nil, func(name string, t *tree.Tree) error {
		if err := t.ReachRecords(frame, run, nil, nil); err != nil {
			return err
		}
		return fault
	})
	if fault != nil {
		return fault
	}
	return err
}

// eachTree walks every registry entry of reg in one pass — decoding
// the record, serving it (the ONE geometry derivation,
// geometryConfig) and handing f a reader tree under the registry
// cursor. f must not mutate reg — a registry write invalidates the
// cursor the walk runs under; the record is decoded from the
// cursor's borrowed value, so no copy of the registry is taken. A
// record that cannot become a servable tree (decode, geometry, or
// layout failure) aborts the walk unless onUnserved is non-nil, in
// which case the record is handed to it and the walk skips the tree
// and continues. Callers whose pass acts on reachability MUST abort
// (a skipped tree's pages look unreachable); observation-only
// passes record and continue.
func (db *DB) eachTree(reg *tree.Tree, r tree.PageReader, onUnserved func(name string, err error), f func(name string, t *tree.Tree) error) error {
	return walkRegistry(reg, nil, nil, func(name string, raw []byte) error {
		ent, rec, err := db.serveRecord(raw)
		if err == nil {
			var t tree.Tree
			ent.reader(&t, rec.Root, r)
			return f(name, &t)
		}
		if onUnserved == nil {
			return err
		}
		onUnserved(name, err)
		return nil
	})
}

// serveRecord decodes one registry record's bytes and serves it — the
// one classification of an unservable record (decode, geometry or
// layout failure) every record walk shares, the cursor's and the
// scrub's structural one.
func (db *DB) serveRecord(raw []byte) (catEntry, tree.RegRecord, error) {
	rec, err := tree.DecodeRegRecord(raw)
	if err != nil {
		return catEntry{}, tree.RegRecord{}, err
	}
	ent, err := db.serve(rec)
	return ent, rec, err
}

// geometryConfig derives a tree's node configuration from its
// registry record — the ONE site where the record's geometry becomes
// a node size (REQ-format-node-geometry: node = unit x 2^NodeSizeExp)
// and the reader's unit-relative rejection point: an exponent whose
// node size leaves the 64 KiB offset domain for THIS database's unit
// refuses as corrupt.
func (db *DB) geometryConfig(rec tree.RegRecord) (node.Config, error) {
	if err := geometryDomainCheck(db.p.UnitSize(), rec.NodeSizeExp); err != nil {
		return node.Config{}, fmt.Errorf("%w: %v", tree.ErrCorrupt, err)
	}
	return db.nodeConfig(rec), nil
}

// geometryDomainCheck is the ONE derivation of the exponent's domain:
// the structural cap first (keeping the shift wrap-free), then the
// unit-relative 64 KiB bound. Callers wrap the plain error in their
// own class — the reader's ErrCorrupt (geometryConfig), CreateTree's
// input validation — so the two sites cannot drift.
func geometryDomainCheck(unitSize int, exp uint8) error {
	if exp > tree.MaxNodeSizeExp {
		return fmt.Errorf("node-size exponent %d beyond the structural cap %d", exp, tree.MaxNodeSizeExp)
	}
	if size := unitSize << exp; size > 65536 {
		return fmt.Errorf("node size unit x 2^%d = %d exceeds the 64 KiB offset domain", exp, size)
	}
	return nil
}

// nodeConfig is geometryConfig's unchecked core; every caller goes
// through the checked form.
func (db *DB) nodeConfig(rec tree.RegRecord) node.Config {
	return node.Config{
		PageSize:     db.p.UnitSize() << rec.NodeSizeExp,
		UnitSize:     db.p.UnitSize(),
		GroupTarget:  int(rec.GroupTarget),
		SuffixWidth:  int(rec.SuffixWidth),
		Checksums:    db.p.Checksums(),
		BufferFence:  rec.Policy&tree.PolicyFence != 0,
		SpillDepth:   int(rec.SpillDepth),
		DrainFullest: rec.Policy&tree.PolicyDrainFullest != 0,
	}
}

// ScrubFault is one fault a scrub surfaced: a digest mismatch
// (ErrDigest) or a structure the digest accepted that refuses to
// parse (ErrStructure), each against the page or the run's head that
// holds it — a tree whose walk failed as a whole against its root;
// Page is zero when no page is named (a registry record that cannot
// be served).
type ScrubFault struct {
	Page node.UnitID // page id, or the run's head; 0 = no page named
	Err  error
}

// ScrubReport summarizes a scrub pass.
type ScrubReport struct {
	Units  int // node units verified — a node counts its whole frame run (REQ-maint-scrub)
	Runs   int // extent runs verified (runs, not units — their unit spans are extent-sized)
	Faults []ScrubFault
}

// Scrub re-verifies the digest of every node and extent run reachable
// from the current committed state, verification caches
// notwithstanding (ScrubFrame/ScrubRun re-hash unconditionally).
// Read-only; mismatches are collected, never fatal, with one
// exception: a registry whose root the scrub's verdict rejects, or
// whose root cannot be read, leaves no tree reachable, and the pass
// returns that error instead. A tree whose root is rejected, or whose
// structure cannot be walked, records one fault and the pass
// continues with the remaining trees.
func (db *DB) Scrub() (ScrubReport, error) {
	var rep ScrubReport
	err := db.View(func(tx *Tx) error {
		// The view's own registry reader (tx.reg, over the pinned
		// snapshot) is the registry the scrub walks.
		reg := &tx.reg
		// Every read below goes through the pinned snapshot's mapping
		// view — never Pager.Page, whose dirty-map probe races the
		// live write path (a concurrent-map fatal would halt the
		// engine, the exact thing REQ-maint-scrub forbids).
		snap, ok := tx.r.(*pager.Snap)
		if !ok {
			return fmt.Errorf("pando: scrub requires a snapshot reader")
		}
		// Every walk below judges each frame before parsing it (a
		// rotten frame's bytes index nowhere): the verdict is the
		// frame's re-verified digest, a rejected frame is one fault
		// and nothing under it is reached, a rejected root ends that
		// tree's walk — for a named tree one fault and the pass
		// continues, for the registry the pass returns the error,
		// nothing being reachable.
		verify := func(id node.UnitID, units int) error {
			// A multi-unit node's verification charges its WHOLE unit
			// run (REQ-maint-scrub).
			rep.Units += units
			err := snap.ScrubFrame(id, units)
			if err != nil {
				rep.Faults = append(rep.Faults, ScrubFault{Page: id, Err: err})
			}
			return err
		}
		verifyRun := func(head node.UnitID, units int) {
			rep.Runs++
			if err := snap.ScrubRun(head, units); err != nil {
				rep.Faults = append(rep.Faults, ScrubFault{Page: head, Err: err})
			}
		}
		unreadable := func(id node.UnitID, err error) bool {
			rep.Faults = append(rep.Faults, ScrubFault{Page: id, Err: err})
			return true
		}
		scrubTree := func(t *tree.Tree) {
			err := t.ReachRecords(verify, verifyRun, nil, unreadable)
			if err != nil && !errors.Is(err, tree.ErrRootRejected) {
				// A root the verdict rejected is already the recorded
				// fault; any other walk failure — the root's own
				// structure refusing, a walk past its depth bound — is
				// one fault of its own, against the tree's root.
				rep.Faults = append(rep.Faults, ScrubFault{Page: t.Root(), Err: err})
			}
		}
		// The registry is walked once, structurally: a leaf's records
		// are decoded and their trees scrubbed only when the leaf's
		// own verdict accepted it — a leaf rotted after the open
		// verified it (the verification cache would serve it) is
		// reported with its records unverified, none served, and the
		// walk continues over the leaves after it, as it does past a
		// rejected branch (nothing under it reached) or a page that
		// cannot be read at all. Scrub observes: an unservable record
		// is one recorded fault and the pass continues over the
		// remaining trees.
		regLeaf, _ := tree.RegistryLayouts()
		regCfg := tree.RegistryConfig(db.p.UnitSize(), db.p.Checksums())
		var kb []byte
		return reg.ReachRecords(
			func(id node.UnitID, units int) error {
				if err := verify(id, units); err != nil {
					rep.Faults[len(rep.Faults)-1] = ScrubFault{Page: id, Err: fmt.Errorf("registry page %d: its records unverified, none served, nothing under it reached: %w", id, err)}
					return err
				}
				return nil
			},
			verifyRun,
			func(id node.UnitID, b []byte) {
				// The leaf's records are served only once the whole leaf
				// has decoded: a decode that refuses part-way makes the
				// page untrusted, its earlier records included — one
				// rule with the leaf whose references refuse, which
				// hands out nothing.
				type record struct {
					name string
					v    []byte
					ext  bool
				}
				var records []record
				err := regLeaf.DecodeAll(&regCfg, b, &kb, func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef) {
					// A name past the inline bound shows its resident
					// prefix; a record value is never an extent. Both
					// copied: the decoder's views last only until its
					// next sink call.
					records = append(records, record{name: string(k), v: append([]byte(nil), v...), ext: ve != nil})
				})
				if err != nil {
					rep.Faults = append(rep.Faults, ScrubFault{Page: id, Err: fmt.Errorf("registry page %d malformed, its records unverified, none served: %w", id, err)})
					return
				}
				for _, r := range records {
					if r.ext {
						rep.Faults = append(rep.Faults, ScrubFault{Err: fmt.Errorf("tree %q: %w: registry record carried as an extent", r.name, tree.ErrCorrupt)})
						continue
					}
					ent, rec, err := db.serveRecord(r.v)
					if err != nil {
						rep.Faults = append(rep.Faults, ScrubFault{Err: fmt.Errorf("tree %q: %w", r.name, err)})
						continue
					}
					var t tree.Tree
					ent.reader(&t, rec.Root, tx.r)
					scrubTree(&t)
				}
			},
			func(id node.UnitID, err error) bool {
				// A page whose read failed, or whose structure refused
				// before any record was served.
				rep.Faults = append(rep.Faults, ScrubFault{Page: id, Err: fmt.Errorf("registry page %d unreadable or malformed, its records unverified, none served: %w", id, err)})
				return true
			},
		)
	})
	db.stats.scrubbedUnits.Add(uint64(rep.Units))
	db.stats.scrubFaults.Add(uint64(len(rep.Faults)))
	return rep, err
}

// CompactReport summarizes one compaction step.
type CompactReport struct {
	Moved    int    // units vacated off the tail this step
	Done     bool   // every tree finished under the budget
	Released uint64 // units released by frontier lowering, lifetime
}

// The bootstrap windows: after an idle tick, the full
// candidate-hunting pass, the whole-log drain bootstrapping segment
// migration, and defrag circuit starts each run only every
// this-many ticks of their own population's private counter —
// explicit calls are unconditional and must not shift the loop's
// windows, and vice versa. One constant per population, deliberately
// separate (REQ-maint-loop schedules each objective by its own
// signals; a shared constant re-couples them silently). All equal
// today; numerically equal to the pager's segment reserve by
// coincidence — unrelated knobs.
const (
	maintCompactPassEvery = 8
	maintDrainEvery       = 8
	maintDefragStartEvery = 8
)

// maintAccelFactor is acceleration's batching bound: at most this
// many EXTRA ordinary step-pairs per tick, each its own commit —
// never a tick-rate change (REQ-maint-loop's bootstrap-window
// factor). maintAccelQuota bounds the accelerated extra pairs per
// ARMING: the per-arming work expiry that keeps the costly mode
// finite even against a wrong edge; re-armed only by a new edge.
const (
	maintAccelFactor = maintCompactPassEvery // the spec binds batching to the bootstrap-window factor
	maintAccelQuota  = 64
)

// CompactStep relocates up to budget live units off the file's tail
// (the region above highWater-budget) to reclaimed low space, then
// arms a release: a wholly free tail lowers the allocation frontier
// and shrinks the file at the next slot-writing commit. Incremental —
// repeated steps converge as the log cycles tail entries into reach.
// Unconditional: every call runs its full pass (REQ-maint-compact);
// the background loop's cadence policy lives in its private tick,
// never here.
func (db *DB) CompactStep(budget int) (CompactReport, error) {
	return db.compactStep(budget, false, false)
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
func (db *DB) compactStep(budget int, cadenced, accelerated bool) (CompactReport, error) {
	var rep CompactReport
	if budget <= 0 {
		return rep, fmt.Errorf("pando: compaction budget %d", budget)
	}
	relBefore := db.p.ReleasedUnits()
	skipped, owed := false, false
	err := db.Update(func(tx *Tx) error {
		// A skipped tick verified nothing and must not claim
		// completion: Done stays false (the next full pass renders
		// the real verdict).
		db.stats.maintSteps.Add(1)
		if cadenced && db.p.TakeLaggingReleased() {
			// The acceleration edge (REQ-maint-loop): the last LAGGING
			// pin released — the only pin kind that strands a residue.
			// Read at the tick's top, before any objective gating, so
			// an edge latched while another gate would skip is armed,
			// not lost; the arming persists as loop state until
			// progress or the per-arming expiry retires it.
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
		// Arm before this step's own commit: prior steps' retirements
		// may already sit pooled at the tail, releasable now.
		db.p.ArmRelease()
		names, err := tx.trees(nil, nil, true)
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
		// The step's over-budget escalation slot (REQ-maint-compact):
		// at most one admission across every attempt and tree of THIS
		// step, placement pre-checked against already-pooled space.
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
				// Deferred so a panicking closure cannot leave the
				// bound clipping every later batch's reuse.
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
		// Accelerated steps drain unconditionally — up to the batching
		// factor of whole-log drains per tick while armed. That IS the
		// mechanism (each drain-and-checkpoint round advances the
		// anchor past the last step's retirements), and the per-arming
		// quota bounds it.
		if tailFree || accelerated || window%maintDrainEvery == 0 {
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
	if err == nil && (!skipped || owed) {
		// The checkpoint advances the anchor (and so the reclaim
		// floor) past this step's retirements, letting the NEXT
		// step's commit pull and release them; it also applies any
		// shrink whose naming slot just became durable. The arm
		// itself is set only inside the step's closure — pager
		// maintenance state is the write path's. A skipped tick
		// committed nothing and skips the fsync too — unless a
		// release is owed, which only a slot-writing moment can
		// apply.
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
		db.stats.maintIdle.Store(db.p.ReleasedUnits() == relBefore)
	}
	db.stats.relocatedUnits.Add(uint64(rep.Moved))
	rep.Released = db.p.ReleasedUnits()
	return rep, err
}

// relocateAll runs one budgeted relocation pass over every named
// tree (through its transaction handle, so roots flow into the
// registry flush) and then the registry itself, targeting the window
// [lo, hi). done=false when any tree stopped early on budget or
// space. The ONE per-tree relocation loop both maintenance steps
// share (compaction is the open-ended window special case).
func relocateAll(tx *Tx, names []string, lo, hi node.UnitID, budget int, canAlloc func(n, extra int) bool, esc *tree.RelocEscalation) (moved int, done bool, err error) {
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
		h, err := tx.tree(name)
		if err != nil {
			return moved, false, err
		}
		if err := relocate(h.t); err != nil {
			return moved, false, err
		}
	}
	if err := relocate(&tx.reg); err != nil {
		return moved, false, err
	}
	return moved, done, nil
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
	// Arm acceleration once at open (REQ-maint-loop): a residue
	// stranded by a prior process lifetime has no release edge to
	// observe; the progress stand-down retires the arming immediately
	// on a clean file.
	db.sched.accelQuota = maintAccelQuota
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
			db.maintTick(opt, n)
		}
	}()
}

// maintTick is one loop tick's dispatch — extracted from the loop
// goroutine so the batching semantics are unit-testable; called only
// from that goroutine (sched is its confined state).
func (db *DB) maintTick(opt MaintenanceOptions, n int) {
	failed := func(err error) {
		if err != nil {
			db.stats.maintErrors.Add(1)
		}
	}
	refused := db.sched.sweepRefusedAt
	leak := db.p.Quarantined() > 0 || db.leakArmed()
	if leak && (refused == 0 || (n-refused)%maintDrainEvery == 0) {
		_, err := db.SweepLeaked()
		failed(err)
		db.sched.sweepRefusedAt = 0
		if errors.Is(err, node.ErrCorrupt) {
			db.sched.sweepRefusedAt = n
		}
	}
	// due reports whether a step last refused on a corruption verdict
	// at tick refusedAt is due: never refused, or the bootstrap
	// cadence come round (REQ-maint-loop-failure). A step refused
	// this tick is not due again this tick: the rot stands, and every
	// further run would walk to it again.
	due := func(refusedAt int) bool {
		return refusedAt == 0 || (n-refusedAt)%maintDrainEvery == 0
	}
	runC, runD := due(db.sched.compactRefusedAt), due(db.sched.defragRefusedAt)
	if opt.CompactBudget > 0 && (runC || runD) {
		if runC {
			db.sched.compactRefusedAt = 0
		}
		if runD {
			db.sched.defragRefusedAt = 0
		}
		// pair runs one compaction-and-defragmentation pair, each
		// step while it is due; false once neither is.
		pair := func(accelerated bool) bool {
			if runC && db.sched.compactRefusedAt == 0 {
				_, err := db.compactStep(opt.CompactBudget, true, accelerated)
				failed(err)
				if errors.Is(err, node.ErrCorrupt) {
					db.sched.compactRefusedAt = n
				}
			}
			if runD && db.sched.defragRefusedAt == 0 {
				_, err := db.defragStep(opt.CompactBudget, true, accelerated)
				failed(err)
				if errors.Is(err, node.ErrCorrupt) {
					db.sched.defragRefusedAt = n
				}
			}
			return (runC && db.sched.compactRefusedAt == 0) || (runD && db.sched.defragRefusedAt == 0)
		}
		// The base pair, accelerated while an arming is live; then
		// acceleration's batching: up to maintAccelFactor-1 EXTRA
		// ordinary step-pairs, each its own commit, the per-arming
		// quota decrementing per extra pair (REQ-maint-loop: bounded
		// batching, never a tick-rate change; every other duty's
		// schedule untouched — scrub cadence counts ticks, not
		// steps).
		acc := db.sched.accelQuota > 0
		if acc {
			// The base pair spends quota like every accelerated pair:
			// the per-arming expiry must hold even at a batching
			// factor of 1.
			db.sched.accelQuota--
		}
		ok := pair(acc)
		for i := 1; ok && i < maintAccelFactor && db.sched.accelQuota > 0; i++ {
			db.sched.accelQuota--
			ok = pair(true)
		}
	}
	if opt.ScrubEvery > 0 && n%opt.ScrubEvery == 0 {
		_, err := db.Scrub()
		failed(err)
	}
}

func (db *DB) stopMaintenance() {
	if db.maint == nil {
		return
	}
	close(db.maint.stop)
	db.maint.wg.Wait()
	db.maint = nil
	// An in-flight defrag circuit must not outlive its driver: its
	// allocation bar would hold the most-reclaimable windows off
	// every future allocation for the process lifetime. Abandonment
	// through the write path (an Update closure) keeps the pager
	// state committer-confined; the circuit's partial work is safe
	// by construction (the walk only relocates; unmarked windows
	// re-qualify).
	if db.defrag != nil || db.p.CircuitExclusionCount() > 0 {
		// Gate on the BAR too, not ownership alone: a failed
		// completion follow-up leaves exclusions installed with
		// db.defrag already cleared.
		_ = db.Update(func(tx *Tx) error {
			db.p.SetCircuitExclusions(nil)
			db.defrag = nil
			return nil
		})
	}
}

// DefragReport is one defragmentation slice's outcome.
type DefragReport struct {
	Windows     int           // windows the ACTIVE circuit targets; 0 = no circuit and no pack-worthy window
	Moved       int           // live units vacated by this slice
	Packed      int           // units re-entered unified at circuit completion (this slice only when CircuitDone)
	Marked      int           // windows verified wholly reclaimable and ledgered at completion
	Chosen      []node.UnitID // window start unit ids, set on the circuit-STARTING slice only
	CircuitDone bool          // this slice completed the circuit (completion check ran)
}

// defragCircuit is the maintenance loop's in-flight circuit
// (REQ-maint-defrag): the chosen windows (allocation-barred for the
// circuit's duration via the pager's circuit exclusions), a sorted
// snapshot of the tree names, and the resume cursor. In-memory only;
// a reopen simply starts fresh.
type defragCircuit struct {
	windows []node.UnitRange
	winSize int
	names   []string
	base    int   // rotation offset the names were built with
	treeIdx int   // index into names; len(names) = the registry's turn
	resume  []int // current tree's paused child-index path
	slices  int   // slices this circuit has run (the duration cap)
	wedged  int   // consecutive no-progress same-position slices
}

// maintCircuitSliceCap bounds a circuit's lifetime in slices: the
// allocation bar over its windows, and the per-tick commit+fsync an
// active circuit costs, must not persist unbounded on a tree too
// large for the visit budget to circle — a capped circuit
// force-completes, verification marks whatever it covered, and the
// remainder re-qualifies. (A rotating cross-circuit cursor for
// huge-tree coverage is the objective-predicate design's to add.)
const maintCircuitSliceCap = 64

// maintWedgeSlices is the consecutive no-progress-same-position
// slice count that declares a circuit wedged (typically placement
// space) and force-completes it; transient same-position pauses
// (observed in compaction interleavings) recover on their own.
const maintWedgeSlices = 3

// wedgeAdvance folds one slice outcome into the wedge hysteresis and
// reports whether the circuit should force-complete: only
// maintWedgeSlices CONSECUTIVE no-progress pauses at the same
// position count; any progress resets.
func (c *defragCircuit) wedgeAdvance(moved int, paused []int) bool {
	if moved == 0 && slices.Equal(paused, c.resume) {
		c.wedged++
		return c.wedged >= maintWedgeSlices
	}
	c.wedged = 0
	return false
}

// maintVisitsPerBudget scales a slice's visit bound off the caller's
// relocation budget: header-only visits are ~two orders cheaper than
// relocations, so a slice may inspect this many nodes per budgeted
// page without the walk dominating the tick.
const maintVisitsPerBudget = 16

// defragWindowsPerCircuit bounds a circuit's target set — and with
// it the free space the circuit's allocation bar withholds from
// demand while it runs.
const defragWindowsPerCircuit = 8

// DefragStep advances defragmentation by ONE bounded slice
// (REQ-maint-defrag): with no circuit in flight it chooses a window
// set — barring allocation into it until the circuit ends — and
// every call advances the walk under the visit budget until the
// completing slice verifies and re-enters each window
// (rep.CircuitDone). STATEFUL between calls: a caller that starts a
// circuit drives it to completion (loop until CircuitDone or
// Windows == 0); an abandoned mid-flight circuit holds its
// allocation bar until the maintenance loop stops or a pin arrives.
// Unconditional: every call advances; the background loop's cadence
// policy lives in its private tick, never here.
func (db *DB) DefragStep(budget int) (DefragReport, error) {
	return db.defragStep(budget, false, false)
}

// defragStep is DefragStep's body. cadenced (the background loop's
// private mode) gates circuit STARTS at the bootstrap cadence —
// never per-tick (REQ-maint-loop): packing is a repair job over
// STRANDED fragmentation (a pin episode's residue), and a per-tick
// cadence turned transient churn fragmentation into make-work whose
// whole-log drain and scans measured a 40x throughput collapse at
// scale (churn re-fragments faster than packing pays off, and
// demand would have consumed the transient frees anyway). A pin
// defers the pass without consuming the bootstrap slot. The
// bootstrap drain rate is
// CompactBudget / (maintDefragStartEvery x Interval) — both terms
// the consumer's — and the ARMED accelerated mode (accelerated:
// circuit starts skip the bootstrap gate; the loop batches whole
// step-pairs) multiplies it by the batching factor while a
// lagging-pin release's residue is in flight, bounded by the
// per-arming quota and the progress stand-downs.
func (db *DB) defragStep(budget int, cadenced, accelerated bool) (DefragReport, error) {
	var rep DefragReport
	if budget <= 0 {
		return rep, fmt.Errorf("pando: defrag budget %d", budget)
	}
	skipped, owed := false, false
	err := db.Update(func(tx *Tx) error {
		db.stats.maintSteps.Add(1)
		if cadenced {
			// ANY live pin blocks every entry a pack would emit:
			// the pack's merged runs carry conservative alloc seqs
			// (drained frees are absent from the tracking map, so
			// alloc 0 — the interval then covers every pin at or
			// below the commit seq, head pins included). The pack is
			// pure cost until release, so the loop defers — without
			// consuming the bootstrap window or touching the idle
			// flag. Explicit calls remain the caller's choice.
			// The pin check runs FIRST so a deferred tick does not
			// consume its bootstrap slot: release is followed by a
			// bootstrap tick within one window, not two.
			if db.p.LivePins() {
				// A live pin also ABANDONS any active circuit rather
				// than freezing it: a deferred circuit would hold its
				// allocation bar — the lowest free windows — for the
				// pin's whole life, starving placement into frontier
				// growth (measured 2.4x the during-pin slope).
				// Abandonment is safe by construction: the walk only
				// relocates, nothing is mid-listed, and unmarked
				// windows re-qualify after release.
				if db.defrag != nil {
					db.p.SetCircuitExclusions(nil)
					db.defrag = nil
				}
				db.stats.maintSkips.Add(1)
				skipped, owed = true, db.p.ReleaseOwed()
				return nil
			}
			// Only circuit STARTS are bootstrap-gated: an active
			// circuit advances a cheap bounded slice every tick, and
			// stretching it across bootstrap windows would multiply
			// the time its allocation bar withholds the chosen
			// windows from demand.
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
			// No circuit in flight: choose one. The chooser runs
			// over the listed walk and whatever is pooled — no
			// drain; a pass with no target must stay a no-op (the
			// whole-log drain re-lists the entire backlog under the
			// current seq, pure churn against the anchored
			// eligibility window when nothing proceeds).
			wins := db.p.DefragTargets(budget, defragWindowsPerCircuit)
			if len(wins) == 0 {
				if cadenced {
					// A chooser with no target stands acceleration
					// down (REQ-maint-loop's conservative stand-down).
					db.sched.accelQuota = 0
				}
				return nil
			}
			names, err := tx.trees(nil, nil, true)
			if err != nil {
				return err
			}
			// Cross-circuit rotation: a force-completed circuit's next
			// sibling starts where coverage stopped instead of
			// re-walking from the first tree — huge-tree coverage under
			// the slice cap (the registry stays last regardless).
			if n := len(names); n > 0 {
				rot := db.defragRot % n
				names = append(append([]string(nil), names[rot:]...), names[:rot]...)
			}
			c := &defragCircuit{winSize: budget, names: names, base: db.defragRot}
			c.windows = append(c.windows, wins...)
			// The circuit's allocation bar spans every batch until
			// completion: mid-circuit consumption of a chosen window
			// would fail its completion check for no gain.
			db.p.SetCircuitExclusions(wins)
			db.defrag = c
			for _, w := range wins {
				rep.Chosen = append(rep.Chosen, w.Lo)
			}
		}
		c := db.defrag
		rep.Windows = len(c.windows)
		// One bounded slice: advance the walk under the visit budget,
		// spanning tree boundaries while it lasts. Placement inside
		// the slice is best-fit with the ledger barred (slice-scoped;
		// workload batches never see it).
		db.p.SetBestFitPlacement()
		defer db.p.ClearMaintPlacement()
		visits := budget * maintVisitsPerBudget
		relocBudget := budget
		// The slice's escalation slot (REQ-maint-compact binds every
		// consumer of the relocation machinery): one over-budget
		// admission per slice, pool-only placement check.
		esc := &tree.RelocEscalation{CanPlace: db.p.MaintCanAllocPooled}
		for c.treeIdx <= len(c.names) && visits > 0 && relocBudget > 0 {
			var tr *tree.Tree
			if c.treeIdx == len(c.names) {
				tr = &tx.reg
			} else {
				h, err := tx.tree(c.names[c.treeIdx])
				if err != nil {
					// A dropped tree leaves the snapshot: skip it.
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
			// No relocation progress at the same pause position: a
			// wedge candidate (typically placement space — the
			// headroom check counts pages, not contiguity, and not
			// the repoint reserve, so space stalls are reachable).
			// Hysteresis distinguishes the persistent wedge from the
			// transient same-position pauses compaction
			// interleavings produce: after maintWedgeSlices
			// consecutive ones, force the completion check —
			// unmarked windows re-qualify when space returns.
			if c.wedgeAdvance(moved, paused) {
				// Rotation records PAST the wedged tree: a wedge is
				// persistent placement starvation, and resuming AT it
				// would spend every future circuit's life on the same
				// stuck tree (the slice-cap path below resumes at its
				// tree instead — it ran out of slices, nothing stuck).
				db.defragRot = c.base + c.treeIdx + 1
				c.treeIdx = len(c.names) + 1
				c.resume = nil
				break
			}
			c.resume = paused
			break
		}
		// The duration cap: a circuit that cannot circle its trees
		// within the slice budget force-completes rather than holding
		// its allocation bar (and paying a commit per tick) unbounded.
		c.slices++
		if c.slices >= maintCircuitSliceCap && c.treeIdx <= len(c.names) {
			db.defragRot = c.base + c.treeIdx
			c.treeIdx = len(c.names) + 1
			c.resume = nil
		}
		// Completion: every tree (registry included) traversed.
		if c.treeIdx > len(c.names) {
			// Drain once, then verify and re-enter each window: the
			// unified re-entry — the window's pooled frees retire in
			// THIS commit, one entry class with the vacated pages, so
			// adjacency coalesces into contiguous listed runs. A
			// window short of wholly reclaimable (pin-blocked holes,
			// drain budget truncation, coverage lost to a staled
			// resume) is released unmarked and re-qualifies.
			db.p.MaintDrainLog()
			for _, w := range c.windows {
				// The window's reclaimable population at completion
				// has TWO parts: pool-drained frees, and the
				// completing slice's own vacated pages — already in
				// the batch's retire set (they unify with the drained
				// frees at compose) but invisible to the pool drain.
				// Counting only the pool shorted every window by its
				// final-slice lives.
				already := db.p.RetiredInRange(node.UnitID(w.Lo), node.UnitID(w.Hi))
				ids := db.p.PoolDrainRegion(node.UnitID(w.Lo), node.UnitID(w.Hi))
				db.p.Retire(ids...)
				rep.Packed += len(ids) + already
				if len(ids)+already > c.winSize {
					// More pool pages than the window holds: a page
					// is double-listed somewhere — surface the
					// conservation violation instead of silently
					// never marking.
					return fmt.Errorf("pando: window [%d,%d) accounted %d pages of %d — double-listed pages", w.Lo, w.Hi, len(ids)+already, c.winSize)
				}
				if len(ids)+already == c.winSize {
					db.p.MarkPacked(node.UnitID(w.Lo), node.UnitID(w.Hi))
					rep.Marked++
				}
			}
			db.stats.defragPacked.Add(uint64(rep.Packed))
			rep.CircuitDone = true
			if cadenced && rep.Marked == 0 {
				// A completed circuit that marked nothing: acceleration
				// stands down (REQ-maint-loop's progress sustain).
				db.sched.accelQuota = 0
			}
		}
		if rep.Moved > 0 || rep.Packed > 0 {
			tx.reg.Touch()
		}
		return nil
	})
	if err == nil && rep.CircuitDone {
		// The bar clears AFTER the completing commit: its own
		// machinery (RPL segments, the registry flush) allocates
		// under the bar per REQ-maint-defrag — clearing inside the
		// closure let the machinery nibble a window marked moments
		// earlier. A follow-up committer-confined closure drops it;
		// the one-batch overhang on marked windows is harmless
		// (poolTake trims the ledger when demand reaches them).
		err = db.Update(func(tx *Tx) error {
			// db.defrag clears INSIDE the closure with the bar: the
			// field is committer-confined like every other access,
			// and clearing it on the caller goroutine after a FAILED
			// follow-up would orphan the bar (no owner, teardown
			// gated on ownership) — the round-1 leak reborn.
			db.p.SetCircuitExclusions(nil)
			db.defrag = nil
			return nil
		})
	}
	if err == nil && (!skipped || owed) {
		// A skipped tick committed nothing; the fsync is spent only
		// when a release is owed (a slot-writing moment applies it).
		if cerr := db.Checkpoint(); cerr != nil {
			err = cerr
		}
	}
	db.stats.relocatedUnits.Add(uint64(rep.Moved))
	return rep, err
}

// ReclaimMetrics is one reading of the reclaim economy — chain and
// pool shape plus monotone work counters — the observability surface
// behind the sub-block cost analysis. Diff consecutive readings for
// per-window rates.
type ReclaimMetrics = pager.ReclaimMetrics

// ReclaimMetricsNow reads the reclaim economy, serialized on the
// write path (between batches, where the in-memory and durable
// cursors coincide). Two full O(chain) walks per call: an
// observability call for sampled series — calling it per commit
// reintroduces exactly the per-commit whole-chain cost the reclaim
// design avoids.
func (db *DB) ReclaimMetricsNow() (ReclaimMetrics, error) {
	var m ReclaimMetrics
	err := db.Update(func(tx *Tx) error {
		m = db.p.Metrics()
		return nil
	})
	return m, err
}
