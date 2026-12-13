package pando

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestCompactEscalatesOversizedRun pins the budget escalation
// (REQ-maint-compact): an extent run larger than the whole step
// budget — refused at every step forever before the escalation, the
// frontier pinned above it — relocates whole once pooled space can
// host it, and the tail releases.
func TestCompactEscalatesOversizedRun(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()

	// Low filler the drop will free, then one value whose extent run
	// (64KB ~ 16+ pages) exceeds the step budget (8).
	filler := make([]byte, 3000)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("fill", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 200; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("f/%06d", i)), filler); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// A patterned fill: a relocation that copied zeroed or wrong pages
	// would still have the right LENGTH.
	big := make([]byte, 64<<10)
	for i := range big {
		big[i] = byte(i*7 + i>>8)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("big"), big)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error { return tx.DropTree("fill") }); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	done := false
	for i := 0; i < 80 && !done; i++ {
		rep, err := db.CompactStep(context.Background(), 8)
		if err != nil {
			t.Fatal(err)
		}
		done = rep.Done && rep.Moved == 0 && i > 2
	}
	if !done {
		t.Fatal("compaction never completed — the oversized run is still refused")
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("file did not shrink (%d -> %d) — the tail never released past the oversized run", before.Size(), after.Size())
	}
	// The value survives its relocation byte-identically.
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("big"))
		if err != nil || !ok || !bytes.Equal(v, big) {
			return fmt.Errorf("big value damaged: ok=%v err=%v len=%d", ok, err, len(v))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestAccelerationSchedule pins the loop's predicate transitions
// (REQ-maint-loop): a lagging pin's release arms the per-arming
// quota at the tick's top; an empty chooser stands it down; and
// maintTick's batching spends the quota as extra whole step-pairs,
// each its own commit, bounded by the batching factor.
func TestAccelerationSchedule(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	seedMaint(t, db, 1, 300)
	db.sched.accelQuota = 0

	// A lagging pin: hold a snapshot while commits pass it, release,
	// then one commit for the compose that observes the transition.
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	for i := 0; i < 3; i++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t0")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("churn/%d", i)), []byte("x"))
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		return tr.Put([]byte("churn/after"), []byte("x"))
	}); err != nil {
		t.Fatal(err)
	}

	// The cadenced step's top reads the latch and arms.
	if _, err := db.compactStep(context.Background(), 64, true, false); err != nil {
		t.Fatal(err)
	}
	if db.sched.accelQuota != maintAccelQuota {
		t.Fatalf("lagging release did not arm: quota %d, want %d", db.sched.accelQuota, maintAccelQuota)
	}

	// An empty chooser stands acceleration down. The loop runs the
	// base pair accelerated while armed, which is also what carries
	// the step past the bootstrap start gate to the chooser.
	if _, err := db.defragStep(context.Background(), 64, true, true); err != nil {
		t.Fatal(err)
	}
	if db.sched.accelQuota != 0 {
		t.Fatalf("empty chooser did not stand acceleration down: quota %d", db.sched.accelQuota)
	}

	// Batching: with quota set and stand-down not firing on the base
	// pair's chooser (quota re-zeroed by it regardless), maintTick
	// runs the base pair plus min(quota, factor-1) extra pairs —
	// observable as step-count delta and quota consumption.
	db.sched.accelQuota = 3
	before := db.Stats().MaintSteps
	db.maintTick(MaintenanceOptions{CompactBudget: 64}, 1)
	delta := db.Stats().MaintSteps - before
	if db.sched.accelQuota != 0 {
		t.Fatalf("quota not consumed or stood down: %d", db.sched.accelQuota)
	}
	if delta < 2 {
		t.Fatalf("maintTick ran %d steps, want at least the base pair", delta)
	}
	if delta > uint64(2*maintAccelFactor) {
		t.Fatalf("maintTick ran %d steps — batching exceeded the factor bound", delta)
	}

	// Batching against a LIVE circuit: stranded fragmentation keeps
	// the chooser supplied and a small budget keeps the circuit in
	// flight, so no stand-down fires and the per-arming quota ALONE
	// bounds the extras — base pair plus exactly quota extra pairs.
	big := make([]byte, 3000)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("frag", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 120; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("frag")
		if err != nil {
			return err
		}
		for i := 0; i < 120; i += 2 {
			if _, err := tr.Delete([]byte(fmt.Sprintf("k/%06d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.sched.accelQuota = 3
	before = db.Stats().MaintSteps
	db.maintTick(MaintenanceOptions{CompactBudget: 4}, 2)
	delta = db.Stats().MaintSteps - before
	if db.defrag == nil {
		t.Fatal("fixture: circuit completed within the tick — the quota-only bound went unexercised")
	}
	if delta != 2*3 {
		t.Fatalf("maintTick ran %d steps with a live circuit, want exactly %d (accelerated pairs = the quota, base included)", delta, 2*3)
	}
	if db.sched.accelQuota != 0 {
		t.Fatalf("quota %d after the extras, want 0", db.sched.accelQuota)
	}
	// Drive the circuit out so its bar does not outlive the test.
	for i := 0; i < 400 && db.defrag != nil; i++ {
		if _, err := db.DefragStep(context.Background(), 4); err != nil {
			t.Fatal(err)
		}
	}
}

// TestDefragRotationStartsWhereRecorded pins the cross-circuit
// rotation's creation half: a recorded rotation offset makes the
// next circuit's walk begin at that tree, registry last as always.
func TestDefragRotationStartsWhereRecorded(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	big := make([]byte, 3000)
	for ti := 0; ti < 3; ti++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree(fmt.Sprintf("t%d", ti), TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 120; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Strand fragmentation so the chooser has targets: delete every
	// second key of t0.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		for i := 0; i < 120; i += 2 {
			if _, err := tr.Delete([]byte(fmt.Sprintf("k/%06d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.defragRot = 1
	// A small budget keeps the circuit alive across calls (the visit
	// bound scales off it), so the in-flight state is observable.
	rep, err := db.DefragStep(context.Background(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Windows == 0 {
		t.Fatal("fixture: chooser found no pack-worthy window — rotation unexercised")
	}
	if db.defrag == nil || len(db.defrag.names) == 0 {
		t.Fatal("no circuit in flight after a starting step")
	}
	if db.defrag.names[0] != "t1" {
		t.Fatalf("rotated circuit starts at %q, want t1", db.defrag.names[0])
	}
	if db.defrag.base != 1 {
		t.Fatalf("circuit base %d, want the rotation it was built with", db.defrag.base)
	}
	// Drive to completion so no bar outlives the test.
	for i := 0; i < 400; i++ {
		rep, err := db.DefragStep(context.Background(), 4)
		if err != nil {
			t.Fatal(err)
		}
		if rep.CircuitDone || rep.Windows == 0 {
			break
		}
	}
}

// TestMarklessCircuitStandsAccelerationDown pins the progress
// sustain (REQ-maint-loop): a cadenced circuit completing with ZERO
// marked windows stands acceleration down. The markless completion
// is manufactured deterministically: the chosen windows hold live
// pages of a tree DROPPED mid-circuit — the walk skips a vanished
// tree, so those pages are never relocated and no window verifies
// wholly reclaimable.
func TestMarklessCircuitStandsAccelerationDown(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	big := make([]byte, 3000)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("victim", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 120; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Strand fragmentation inside victim's page range so the chooser
	// targets windows still holding its live pages.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("victim")
		if err != nil {
			return err
		}
		for i := 0; i < 120; i += 2 {
			if _, err := tr.Delete([]byte(fmt.Sprintf("k/%06d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	db.sched.accelQuota = maintAccelQuota
	// Start the circuit (accelerated start skips the bootstrap gate);
	// a small budget keeps it in flight.
	if _, err := db.defragStep(context.Background(), 4, true, true); err != nil {
		t.Fatal(err)
	}
	if db.defrag == nil {
		t.Fatal("fixture: no circuit started — the geometry no longer produces targets")
	}
	// Force a deterministic markless completion: retarget the circuit
	// at a window of pages KNOWN live (the first pages past the meta
	// head hold the registry and the first tree — never pooled, never
	// retired here) and run the completion check before any
	// relocation. No window verifies wholly reclaimable. (A dropped
	// tree cannot manufacture this: its pages RETIRE and the windows
	// mark wholesale; and a chooser-picked set may legitimately hold
	// fully-free windows that mark with zero relocation.)
	liveLo := db.p.MetaUnitCount() + 1
	db.defrag.windows = []node.UnitRange{{Lo: liveLo, Hi: liveLo + 4}}
	db.defrag.winSize = 4
	db.defrag.treeIdx = len(db.defrag.names) + 1
	rep, err := db.defragStep(context.Background(), 4, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.CircuitDone {
		t.Fatal("forced completion did not complete")
	}
	if rep.Marked != 0 {
		t.Fatalf("windows with live pages marked (%d) — the completion check is broken", rep.Marked)
	}
	if db.sched.accelQuota != 0 {
		t.Fatalf("markless circuit did not stand acceleration down: quota %d", db.sched.accelQuota)
	}
}

// TestForceCompletionRecordsRotation pins the recording half of the
// cross-circuit rotation: the slice-cap path resumes AT the tree it
// ran out of slices on, and the wedge path resumes PAST the wedged
// tree (a wedge is persistent placement starvation — resuming at it
// would spend every future circuit on the same stuck tree).
func TestForceCompletionRecordsRotation(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	big := make([]byte, 3000)
	for ti := 0; ti < 2; ti++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree(fmt.Sprintf("t%d", ti), TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 120; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		for i := 0; i < 120; i += 2 {
			if _, err := tr.Delete([]byte(fmt.Sprintf("k/%06d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Slice-cap half: white-box the slice counter to the brink; the
	// next slice force-completes and records base + treeIdx.
	if _, err := db.DefragStep(context.Background(), 4); err != nil {
		t.Fatal(err)
	}
	if db.defrag == nil {
		t.Fatal("fixture: no circuit started — the geometry no longer produces targets")
	}
	db.defrag.slices = maintCircuitSliceCap - 1
	if db.defrag.treeIdx != 0 {
		t.Fatalf("fixture: first slice advanced past tree 0 (treeIdx %d) — the exact-recording pin needs a pause inside it", db.defrag.treeIdx)
	}
	wantBase := db.defrag.base
	rep, err := db.DefragStep(context.Background(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.CircuitDone {
		t.Fatal("the capped slice did not force-complete")
	}
	// The capped slice pauses inside tree 0 (its node count is far
	// beyond the visit budget), so treeIdx at recording is 0 and the
	// slice-cap path must record EXACTLY the base — it resumes AT the
	// tree it ran out of slices on, never past it (that is the wedge
	// path's rule, and the two must not swap).
	if db.defragRot != wantBase {
		t.Fatalf("slice-cap recording landed at %d, want the base %d exactly", db.defragRot, wantBase)
	}
}

// runMaintTickWithBacklogAfterPairs advances maintTick across exact
// pairsBeforeBacklog (compactStep, defragStep) pairs (4 batches per
// non-skipped live-circuit pair) and plants two foreground writes in
// writeq before the final Checkpoint batch returns so WritePressure's
// Backlog is strictly positive across every possible goroutine
// schedule when maintTick evaluates its extra-pair loop condition.
func runMaintTickWithBacklogAfterPairs(t *testing.T, db *DB, opt MaintenanceOptions, tickN, pairsBeforeBacklog int, scoped []string) {
	t.Helper()
	enqueueStall := func() (started <-chan struct{}, release func(), done <-chan struct{}) {
		st := make(chan struct{})
		gate := make(chan struct{})
		dn := make(chan struct{})
		go func() {
			defer close(dn)
			_ = db.Update(context.Background(), func(*Tx) error {
				close(st)
				<-gate
				return nil
			})
		}()
		var once sync.Once
		return st, func() { once.Do(func() { close(gate) }) }, dn
	}

	curRelease, curDone := stallCommitter(db)
	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		db.maintTick(opt, tickN)
	}()

	batchesPerPair := 2
	if db.p.Anchored() || db.coord != nil {
		batchesPerPair = 4
	}
	totalBatches := batchesPerPair * pairsBeforeBacklog
	wait := func(cond func() bool, what string) {
		for !cond() {
			select {
			case <-tickDone:
				curRelease()
				t.Fatalf("maintTick exited early before step (%s)", what)
			default:
			}
			runtime.Gosched()
		}
	}
	for step := 1; step <= totalBatches; step++ {
		wait(func() bool { return db.WritePressure().Backlog >= 2 }, fmt.Sprintf("step %d/%d backlog>=2", step, totalBatches))
		if len(db.writeq) == 1 {
			midStarted, midRelease, midDone := enqueueStall()
			for len(db.writeq) < 2 {
				runtime.Gosched()
			}
			curRelease()
			<-curDone
			<-midStarted
			curRelease, curDone = midRelease, midDone
		}
		if step < totalBatches {
			if step%batchesPerPair == 0 {
				// Pair boundary: let this pair's final step return
				// with WritePressure().Backlog == 0 so maintTick enters
				// the next accelerated pair, then deterministically pause
				// that pair's compactStep.Update via maintCompactHook so
				// we can enqueue the next committer stall before it commits.
				nextRelease, nextDone := func() (func(), <-chan struct{}) {
					entered := make(chan struct{})
					gate := make(chan struct{})
					var enterOnce, closeOnce sync.Once
					releaseGate := func() { closeOnce.Do(func() { close(gate) }) }
					hook := func() {
						enterOnce.Do(func() {
							close(entered)
							<-gate
						})
					}
					db.maintCompactHook.Store(&hook)
					defer func() {
						db.maintCompactHook.Store(nil)
						releaseGate()
					}()
					curRelease()
					<-curDone
					select {
					case <-entered:
					case <-tickDone:
						t.Fatalf("maintTick exited early before step (pair %d compactStep)", step/batchesPerPair+1)
					}
					nextStarted, nextRel, nextDn := enqueueStall()
					for len(db.writeq) < 1 {
						runtime.Gosched()
					}
					db.maintCompactHook.Store(nil)
					releaseGate()
					<-nextStarted
					return nextRel, nextDn
				}()
				curRelease, curDone = nextRelease, nextDone
				step++ // compactStep.Update of the new pair just completed
				continue
			}
			nextStarted, nextRelease, nextDone := enqueueStall()
			for len(db.writeq) < 1 {
				runtime.Gosched()
			}
			curRelease()
			<-curDone
			<-nextStarted
			curRelease, curDone = nextRelease, nextDone
			continue
		}

		// Final batch of pair pairsBeforeBacklog is currently held inside
		// runBatch by curRelease. Queue two foreground writes (the first
		// gated until maintTick exits) before releasing curRelease so
		// len(writeq) + applying >= 1 holds even across preemption between
		// channel receive and applying.Add(1) in committer().
		fgStarted := make(chan struct{})
		holdGate := make(chan struct{})
		fgErrs := make(chan error, 2)
		submitFG := func(fn func(*Tx) error) {
			if scoped != nil {
				fgErrs <- db.UpdateScoped(context.Background(), scoped, fn)
				return
			}
			fgErrs <- db.Update(context.Background(), fn)
		}
		go submitFG(func(tx *Tx) error {
			close(fgStarted)
			<-holdGate
			if len(scoped) > 0 {
				tr, err := tx.Tree(scoped[0])
				if err != nil {
					return err
				}
				return tr.Put([]byte("fg"), []byte("1"))
			}
			return nil
		})
		for len(db.writeq) < 1 {
			runtime.Gosched()
		}
		go submitFG(func(tx *Tx) error {
			if len(scoped) > 0 {
				tr, err := tx.Tree(scoped[0])
				if err != nil {
					return err
				}
				return tr.Put([]byte("fg"), []byte("2"))
			}
			return nil
		})
		for len(db.writeq) < 2 {
			runtime.Gosched()
		}
		curRelease()
		<-curDone
		<-fgStarted
		for {
			select {
			case <-tickDone:
				goto yielded
			default:
			}
			if db.WritePressure().Backlog > 2 {
				// maintTick failed to yield and submitted a further step
				// (either sitting in writeq or co-batched into applying);
				// release holdGate so the caller's step-count assertion
				// fails immediately rather than deadlocking until test timeout.
				break
			}
			runtime.Gosched()
		}
	yielded:
		close(holdGate)
		<-tickDone
		for i := 0; i < 2; i++ {
			if err := <-fgErrs; err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestMaintTickYieldsAccelerationUnderWriteBacklog pins foreground
// write-backlog yielding in maintTick (REQ-maint-loop):
//  1. The tick's initial step pair always runs, then yields at i == 1
//     without decrementing remaining accelQuota when Update backlog is
//     present.
//  2. Foreground UpdateScoped backlog arriving mid-burst after two
//     pairs stops further pairs while preserving remaining accelQuota,
//     which a subsequent idle maintTick drains completely.
//  3. Mid-tick TakeLaggingReleased arming under backlog preserves the
//     full maintAccelQuota untouched.
//  4. Explicit CompactStep and DefragStep calls remain unaffected.
func TestMaintTickYieldsAccelerationUnderWriteBacklog(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()

	// Seed a fragmented tree large enough that a small budget (4) keeps
	// its defrag circuit in flight across all ticks below, plus a
	// disjoint tree for UpdateScoped foreground writers.
	big := make([]byte, 3000)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if _, err := tx.CreateTree("fg", TreeConfig{}); err != nil {
			return err
		}
		tr, err := tx.CreateTree("frag", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 1600; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("frag")
		if err != nil {
			return err
		}
		for i := 0; i < 1600; i += 2 {
			if _, err := tr.Delete([]byte(fmt.Sprintf("k/%06d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DefragStep(context.Background(), 4); err != nil {
		t.Fatal(err)
	}
	if db.defrag == nil {
		t.Fatal("fixture: defrag circuit did not start")
	}

	// 1. Pre-armed accelQuota = 5 with unscoped Update backlog after
	//    the initial pair: exactly 1 pair (2 steps) runs and quota 4
	//    remains preserved.
	db.sched.accelQuota = 5
	before := db.Stats().MaintSteps
	runMaintTickWithBacklogAfterPairs(t, db, MaintenanceOptions{CompactBudget: 4}, 1, 1, nil)
	if got := db.Stats().MaintSteps - before; got != 2 {
		t.Fatalf("initial-pair yield ran %d steps, want 2", got)
	}
	if db.sched.accelQuota != 4 {
		t.Fatalf("accelQuota after initial-pair yield = %d, want 4", db.sched.accelQuota)
	}
	if db.defrag == nil {
		t.Fatal("fixture: circuit finished prematurely after case 1")
	}

	// 2. Mid-burst UpdateScoped arrival after 2 pairs with quota = 5:
	//    2 pairs (4 steps) run, quota 3 survives, and the next idle
	//    tick drains all 3 preserved pairs (6 steps) to quota 0.
	db.sched.accelQuota = 5
	before = db.Stats().MaintSteps
	runMaintTickWithBacklogAfterPairs(t, db, MaintenanceOptions{CompactBudget: 4}, 2, 2, []string{"fg"})
	if got := db.Stats().MaintSteps - before; got != 4 {
		t.Fatalf("mid-burst yield ran %d steps, want 4", got)
	}
	if db.sched.accelQuota != 3 {
		t.Fatalf("accelQuota after mid-burst yield = %d, want 3", db.sched.accelQuota)
	}
	if db.defrag == nil {
		t.Fatal("fixture: circuit finished prematurely after case 2 yield")
	}

	before = db.Stats().MaintSteps
	db.maintTick(MaintenanceOptions{CompactBudget: 4}, 3)
	if got := db.Stats().MaintSteps - before; got != 6 {
		t.Fatalf("idle drain tick ran %d steps, want 6", got)
	}
	if db.sched.accelQuota != 0 {
		t.Fatalf("accelQuota after idle drain = %d, want 0", db.sched.accelQuota)
	}
	if db.defrag == nil {
		t.Fatal("fixture: circuit finished prematurely after case 2 drain")
	}

	// 3. Mid-tick TakeLaggingReleased arming with entry accelQuota == 0
	//    under foreground backlog: initial unaccelerated pair arms
	//    maintAccelQuota and i == 1 yields immediately, preserving the
	//    entire maintAccelQuota.
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	for i := 0; i < 3; i++ {
		if err := db.UpdateScoped(context.Background(), []string{"fg"}, func(tx *Tx) error {
			tr, err := tx.Tree("fg")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("lag/%d", i)), []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap.Close()
	if err := db.UpdateScoped(context.Background(), []string{"fg"}, func(tx *Tx) error {
		tr, err := tx.Tree("fg")
		if err != nil {
			return err
		}
		return tr.Put([]byte("lag/after"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	db.sched.accelQuota = 0
	db.stats.maintIdle.Store(false)
	before = db.Stats().MaintSteps
	runMaintTickWithBacklogAfterPairs(t, db, MaintenanceOptions{CompactBudget: 4}, 4, 1, []string{"fg"})
	if got := db.Stats().MaintSteps - before; got != 2 {
		t.Fatalf("mid-tick arming yield ran %d steps, want 2", got)
	}
	if db.sched.accelQuota != maintAccelQuota {
		t.Fatalf("accelQuota after mid-tick arming yield = %d, want %d", db.sched.accelQuota, maintAccelQuota)
	}

	// 4. Explicit CompactStep / DefragStep calls neither consult nor
	//    consume accelQuota even when submitted behind write backlog.
	rel, done := stallCommitter(db)
	explicitErrs := make(chan error, 2)
	go func() {
		_, err := db.CompactStep(context.Background(), 4)
		explicitErrs <- err
	}()
	go func() {
		_, err := db.DefragStep(context.Background(), 4)
		explicitErrs <- err
	}()
	for len(db.writeq) < 2 {
		runtime.Gosched()
	}
	rel()
	<-done
	for i := 0; i < 2; i++ {
		if err := <-explicitErrs; err != nil {
			t.Fatal(err)
		}
	}
	if db.sched.accelQuota != maintAccelQuota {
		t.Fatalf("explicit maintenance mutated accelQuota: got %d, want %d", db.sched.accelQuota, maintAccelQuota)
	}

	// Drain the circuit cleanly before Close.
	for i := 0; i < 800 && db.defrag != nil; i++ {
		if _, err := db.DefragStep(context.Background(), 4); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMaintTickYieldsAccelerationUnderWriteBacklogAnchored(t *testing.T) {
	db, _ := openTemp(t, Options{Anchored: true})
	defer db.Close()

	seedMaint(t, db, 1, 200)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("fg", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}

	db.sched.accelQuota = 2
	db.stats.maintIdle.Store(false)
	before := db.Stats().MaintSteps
	runMaintTickWithBacklogAfterPairs(t, db, MaintenanceOptions{CompactBudget: 4}, 4, 1, []string{"fg"})
	if got := db.Stats().MaintSteps - before; got != 2 {
		t.Fatalf("anchored backlog yield ran %d steps, want 2", got)
	}
	if db.sched.accelQuota != 1 {
		t.Fatalf("anchored accelQuota after 1 pair = %d, want 1", db.sched.accelQuota)
	}
}
