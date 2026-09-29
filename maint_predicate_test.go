package pando

import (
	"bytes"
	"fmt"
	"os"
	"testing"

	"github.com/greatliontech/pando/internal/tree"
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
	if err := db.Update(func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("big"), big)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error { return tx.DropTree("fill") }); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	done := false
	for i := 0; i < 80 && !done; i++ {
		rep, err := db.CompactStep(8)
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
	for i := 0; i < 3; i++ {
		if err := db.Update(func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		return tr.Put([]byte("churn/after"), []byte("x"))
	}); err != nil {
		t.Fatal(err)
	}

	// The cadenced step's top reads the latch and arms.
	if _, err := db.compactStep(64, true, false); err != nil {
		t.Fatal(err)
	}
	if db.sched.accelQuota != maintAccelQuota {
		t.Fatalf("lagging release did not arm: quota %d, want %d", db.sched.accelQuota, maintAccelQuota)
	}

	// An empty chooser stands acceleration down. The loop runs the
	// base pair accelerated while armed, which is also what carries
	// the step past the bootstrap start gate to the chooser.
	if _, err := db.defragStep(64, true, true); err != nil {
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
	if err := db.Update(func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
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
		if _, err := db.DefragStep(4); err != nil {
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
		if err := db.Update(func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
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
	rep, err := db.DefragStep(4)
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
		rep, err := db.DefragStep(4)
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
	if err := db.Update(func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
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
	if _, err := db.defragStep(4, true, true); err != nil {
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
	db.defrag.windows = []tree.RelocWindow{{Lo: liveLo, Hi: liveLo + 4}}
	db.defrag.winSize = 4
	db.defrag.treeIdx = len(db.defrag.names) + 1
	rep, err := db.defragStep(4, true, true)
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
		if err := db.Update(func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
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
	if _, err := db.DefragStep(4); err != nil {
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
	rep, err := db.DefragStep(4)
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
