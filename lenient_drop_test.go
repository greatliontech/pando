package pando

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// lenientDrop runs DropTreeLenient on name in one Update and returns
// its report.
func lenientDrop(t *testing.T, db *DB, name string) DropReport {
	t.Helper()
	var rep DropReport
	if err := db.Update(func(tx *Tx) error {
		var err error
		rep, err = tx.DropTreeLenient(name)
		return err
	}); err != nil {
		t.Fatalf("the lenient drop of %s: %v", name, err)
	}
	return rep
}

// rottedChildFixture builds trees c, b, a (c dropped so a sits at the
// tail), rots a's first child frame — its content, so the judge
// rejects it — and returns a's root, its first child and b's root.
func rottedChildFixture(t *testing.T, db *DB, path string) (root, child, bRoot node.UnitID) {
	t.Helper()
	branchRoot(t, db, "c", 3000)
	bRoot = node.UnitID(branchRoot(t, db, "b", 3000))
	root = node.UnitID(branchRoot(t, db, "a", 3000))
	if err := db.Update(func(tx *Tx) error { return tx.DropTree("c") }); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		raw, _, err := tx.reg().Get([]byte("a"))
		if err != nil {
			return err
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		child = node.BranchPlain{}.Ptr0(ptrTo(db.nodeConfig(rec)), tx.r.Run(root, 1))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rotAt(t, path, child, 20, []byte{0xAA, 0xBB, 0xCC, 0xDD}) // the child's content, past its header
	return root, child, bRoot
}

func treeAbsent(t *testing.T, db *DB, name string) {
	t.Helper()
	err := db.View(func(tx *Tx) error { _, err := tx.Tree(name); return err })
	if !errors.Is(err, ErrTreeNotFound) {
		t.Fatalf("the dropped tree %s: %v, want ErrTreeNotFound", name, err)
	}
}

// TestLenientDropSkipsARottedFrame: a tree whose child frame rotted
// after its verification — the strict drop refuses it — drops
// leniently: the rotted frame is skipped with its run's units and
// reported, the root and every other child retired, the registry
// entry removed, the neighbouring tree untouched; the skipped units
// surface in Stats and a sweep reclaims them and resets the count
// (REQ-reclaim-drop-lenient).
func TestLenientDropSkipsARottedFrame(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	_, child, _ := rottedChildFixture(t, db, path)
	if err := db.Update(func(tx *Tx) error { return tx.DropTree("a") }); !errors.Is(err, ErrDigest) {
		t.Fatalf("the strict drop over the rotted frame = %v, want the digest verdict", err)
	}
	rep := lenientDrop(t, db, "a")
	if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(child) || rep.Faults[0].Units != 1 || !errors.Is(rep.Faults[0].Err, ErrDigest) || rep.SkippedUnits != 1 {
		t.Fatalf("the report = %+v, want the rotted child %d once with its one unit and the digest verdict", rep, child)
	}
	if s := db.Stats(); s.SkippedUnits != 1 {
		t.Fatalf("Stats.SkippedUnits after the published drop = %d, want 1", s.SkippedUnits)
	}
	treeAbsent(t, db, "a")
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("b")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("b-002999"))
		if err != nil || !ok || len(v) != 100 {
			return fmt.Errorf("the neighbouring tree after the lenient drop: ok %v err %v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	swept, err := db.SweepLeaked()
	if err != nil {
		t.Fatalf("the sweep after the lenient drop: %v", err)
	}
	if swept < 1 {
		t.Fatalf("the sweep reclaimed %d units, want the skipped frame at least", swept)
	}
	if s := db.Stats(); s.SkippedUnits != 0 {
		t.Fatalf("Stats.SkippedUnits after a completed sweep = %d, want 0", s.SkippedUnits)
	}
	// The tree can be made again under its name.
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("a", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
}

// TestLenientDropSkipsTheRottedRoot: a root the judge rejects skips
// the whole tree — one fault, the root's run — nothing retired, the
// registry entry removed, and the sweep reclaims every unit the tree
// held.
func TestLenientDropSkipsTheRottedRoot(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	branchRoot(t, db, "b", 3000)
	root := node.UnitID(branchRoot(t, db, "a", 3000))
	rotAt(t, path, root, 20, []byte{0xAA, 0xBB, 0xCC, 0xDD})
	before := db.Stats().RetiredUnits
	rep := lenientDrop(t, db, "a")
	if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(root) || rep.Faults[0].Units != 1 || rep.SkippedUnits != 1 {
		t.Fatalf("the report = %+v, want the root %d once with its one unit", rep, root)
	}
	// The drop's commit retires only the registry's own rewritten
	// page: nothing of the tree.
	if retired := db.Stats().RetiredUnits - before; retired > 1 {
		t.Fatalf("a lenient drop of a rejected root retired %d units, want the registry's one page at most", retired)
	}
	treeAbsent(t, db, "a")
	swept, err := db.SweepLeaked()
	if err != nil {
		t.Fatal(err)
	}
	// 3000 keys of ~110 bytes fill at least 70 leaves of 4 KiB; the
	// sweep reclaims them all with the root.
	if swept < 70 {
		t.Fatalf("the sweep reclaimed %d units, want the whole tree (its root and every leaf)", swept)
	}
}

// TestLenientDropSkipsARefusedExtentRun: on a store without checksums
// a reference whose length disagrees with its run's head refuses the
// retirement under a strict drop; the lenient drop skips that run,
// reported with the units the reference names, retires the rest, and
// the sweep reclaims the real run.
func TestLenientDropSkipsARefusedExtentRun(t *testing.T) {
	db, path := openTemp(t, Options{NoChecksums: true})
	defer db.Close()
	longerReferenceFixture(t, db, path)
	rep := lenientDrop(t, db, "t")
	// The reference says 12000 bytes: three or four 4 KiB units as
	// it reads (the head's capacity decides), the real run's two
	// never retired.
	if len(rep.Faults) != 1 || rep.Faults[0].Units < 3 || rep.Faults[0].Units > 4 || !strings.Contains(rep.Faults[0].Err.Error(), "the retiring reference says 12000") {
		t.Fatalf("the report = %+v, want the one refused run with the units its reference names", rep)
	}
	if s := db.Stats(); int(s.SkippedUnits) != rep.SkippedUnits {
		t.Fatalf("Stats.SkippedUnits = %d, want the report's %d", s.SkippedUnits, rep.SkippedUnits)
	}
	treeAbsent(t, db, "t")
	swept, err := db.SweepLeaked()
	if err != nil {
		t.Fatal(err)
	}
	if swept < 1 {
		t.Fatalf("the sweep reclaimed %d units, want the refused run", swept)
	}
}

// TestLenientDropOfAHealthyTreeReportsNothing: a sound tree drops
// leniently exactly as it drops strictly — no fault, no skipped
// unit, nothing armed.
func TestLenientDropOfAHealthyTreeReportsNothing(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	branchRoot(t, db, "a", 3000)
	rep := lenientDrop(t, db, "a")
	if len(rep.Faults) != 0 || rep.SkippedUnits != 0 {
		t.Fatalf("a healthy tree's lenient drop reported %+v", rep)
	}
	if s := db.Stats(); s.SkippedUnits != 0 {
		t.Fatalf("Stats.SkippedUnits = %d after a healthy drop", s.SkippedUnits)
	}
	treeAbsent(t, db, "a")
}

// TestLenientDropSkipPublishesWithTheBatch: the skipped count arms
// nothing for a closure that rolled back — the tree stands, the
// signal stays zero — and publishes with a scoped (parallel-apply)
// closure as with a serial one.
func TestLenientDropSkipPublishesWithTheBatch(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	rottedChildFixture(t, db, path)
	errAfter := errors.New("the closure refused after the drop")
	err := db.Update(func(tx *Tx) error {
		if _, err := tx.DropTreeLenient("a"); err != nil {
			return err
		}
		return errAfter
	})
	if !errors.Is(err, errAfter) {
		t.Fatalf("the refusing closure: %v", err)
	}
	if s := db.Stats(); s.SkippedUnits != 0 {
		t.Fatalf("a rolled-back lenient drop armed %d units", s.SkippedUnits)
	}
	if err := db.View(func(tx *Tx) error { _, err := tx.Tree("a"); return err }); err != nil {
		t.Fatalf("the tree after the rolled-back drop: %v", err)
	}
	// A scoped lenient drop co-batched with a disjoint scoped closure
	// runs under parallel apply: its count folds into the leader's and
	// publishes with the batch.
	for attempt := 0; attempt < 20; attempt++ {
		db2, path2 := openTemp(t, Options{})
		rottedChildFixture(t, db2, path2)
		var rep DropReport
		partitioned := runCoScoped(t, db2, []func() error{
			func() error {
				return db2.UpdateScoped([]string{"a"}, func(tx *Tx) error {
					var err error
					rep, err = tx.DropTreeLenient("a")
					return err
				})
			},
			func() error {
				return db2.UpdateScoped([]string{"b"}, func(tx *Tx) error {
					tr, err := tx.Tree("b")
					if err != nil {
						return err
					}
					return tr.Put([]byte("b-000000"), []byte("w"))
				})
			},
		})
		if !partitioned {
			db2.Close()
			continue
		}
		if rep.SkippedUnits != 1 {
			t.Fatalf("the scoped lenient drop reported %+v, want one skipped unit", rep)
		}
		if s := db2.Stats(); s.SkippedUnits != 1 {
			t.Fatalf("Stats.SkippedUnits after the parallel batch = %d, want the folded 1", s.SkippedUnits)
		}
		treeAbsent(t, db2, "a")
		db2.Close()
		return
	}
	t.Fatal("scoped updates never co-batched in 20 attempts")
}

// TestLenientDropSweepWaitsForThePinnedState: a snapshot pinned before
// the lenient drop still reaches the rotted frame, so a sweep refuses
// with the fault (its marking judges what it reads) and the count
// stays armed; once the snapshot is released the sweep reclaims and
// resets it.
func TestLenientDropSweepWaitsForThePinnedState(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	rottedChildFixture(t, db, path)
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	released := false
	defer func() { // before db.Close: a failed assertion must not leave the drain gate held
		if !released {
			snap.Close()
		}
	}()
	lenientDrop(t, db, "a")
	if _, err := db.SweepLeaked(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("a sweep over a pinned state that reaches the rotted frame = %v, want the corruption verdict", err)
	}
	if s := db.Stats(); s.SkippedUnits != 1 {
		t.Fatalf("Stats.SkippedUnits after the refused sweep = %d, want still 1", s.SkippedUnits)
	}
	released = true
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	swept, err := db.SweepLeaked()
	if err != nil {
		t.Fatalf("the sweep after the release: %v", err)
	}
	if swept < 1 || db.Stats().SkippedUnits != 0 {
		t.Fatalf("after the release the sweep reclaimed %d units, SkippedUnits %d", swept, db.Stats().SkippedUnits)
	}
}

// TestLenientDropArmsTheSweep: with the maintenance loop on and no
// quarantined segment, the loop sweeps on the skipped-unit signal
// alone — the leak reclaimed and the count reset without an explicit
// call (REQ-reclaim-drop-lenient).
func TestLenientDropArmsTheSweep(t *testing.T) {
	db, path := openTemp(t, Options{Maintenance: &MaintenanceOptions{Interval: 2 * time.Millisecond, CompactBudget: -1}})
	defer db.Close()
	rottedChildFixture(t, db, path)
	lenientDrop(t, db, "a")
	deadline := time.Now().Add(10 * time.Second)
	for {
		s := db.Stats()
		if s.SweptUnits > 0 && s.SkippedUnits == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the loop never swept the skipped units: %+v", s)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestLenientDropSignalStandsUntilNoOlderStateIsMarked: a refused
// extent run leaves every frame sound, so a sweep over a pinned
// snapshot that still reaches the dropped tree completes — marking
// the run live and reclaiming nothing of it — and the signal stands;
// once the snapshot is released, a sweep reclaims the run and clears
// it (REQ-reclaim-drop-lenient).
func TestLenientDropSignalStandsUntilNoOlderStateIsMarked(t *testing.T) {
	db, path := openTemp(t, Options{NoChecksums: true})
	defer db.Close()
	longerReferenceFixture(t, db, path)
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	released := false
	defer func() { // before db.Close: a failed assertion must not leave the drain gate held
		if !released {
			snap.Close()
		}
	}()
	rep := lenientDrop(t, db, "t")
	swept, err := db.SweepLeaked()
	if err != nil {
		t.Fatalf("a sweep over a pinned state with sound frames: %v", err)
	}
	if s := db.Stats(); int(s.SkippedUnits) != rep.SkippedUnits {
		t.Fatalf("Stats.SkippedUnits after a sweep that marked an older state = %d, want the signal standing at %d (swept %d)", s.SkippedUnits, rep.SkippedUnits, swept)
	}
	released = true
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	swept, err = db.SweepLeaked()
	if err != nil {
		t.Fatal(err)
	}
	if swept < 2 || db.Stats().SkippedUnits != 0 {
		t.Fatalf("after the release the sweep reclaimed %d units, SkippedUnits %d; want the run reclaimed and the signal cleared", swept, db.Stats().SkippedUnits)
	}
}

// TestLenientDropOfAFailedClosureArmsNothingInItsBatch: a closure
// that dropped leniently and then failed is rolled back; a sibling
// closure publishes the batch, and the failed drop's faults arm
// nothing — the tree stands.
func TestLenientDropOfAFailedClosureArmsNothingInItsBatch(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	rottedChildFixture(t, db, path)
	errAfter := errors.New("the closure refused after the drop")
	runCoScoped(t, db, []func() error{
		func() error {
			err := db.Update(func(tx *Tx) error {
				if _, err := tx.DropTreeLenient("a"); err != nil {
					return err
				}
				return errAfter
			})
			if errors.Is(err, errAfter) {
				return nil
			}
			return fmt.Errorf("the refusing closure: %v", err)
		},
		func() error {
			return db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("b")
				if err != nil {
					return err
				}
				return tr.Put([]byte("b-000000"), []byte("w"))
			})
		},
	})
	if s := db.Stats(); s.SkippedUnits != 0 || db.leakArmed() {
		t.Fatalf("a rolled-back lenient drop armed the signal: %d units, armed %v", s.SkippedUnits, db.leakArmed())
	}
	if err := db.View(func(tx *Tx) error { _, err := tx.Tree("a"); return err }); err != nil {
		t.Fatalf("the tree after the rolled-back drop: %v", err)
	}
}

// TestLenientDropArmsTheSweepOnAZeroUnitFault: a fault that names no
// units — a leaf the walk accepted but could not parse, holding a
// value extent its refused parse leaves unreached — still arms the
// loop's sweep: the signal is the fault, not the count; the sweep
// reclaims the extent.
func TestLenientDropArmsTheSweepOnAZeroUnitFault(t *testing.T) {
	db, path := openTemp(t, Options{NoChecksums: true, Maintenance: &MaintenanceOptions{Interval: 2 * time.Millisecond, CompactBudget: -1}})
	defer db.Close()
	branchRoot(t, db, "a", 3000)
	// The first leaf gains a value extent: what a refused parse of
	// that leaf leaves to the sweep.
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("a")
		if err != nil {
			return err
		}
		return tr.Put([]byte("a-000000"), bytes.Repeat([]byte{'x'}, 6000))
	}); err != nil {
		t.Fatal(err)
	}
	root := treeRoot(t, db, "a")
	var child node.UnitID
	if err := db.View(func(tx *Tx) error {
		raw, _, err := tx.reg().Get([]byte("a"))
		if err != nil {
			return err
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		child = node.BranchPlain{}.Ptr0(ptrTo(db.nodeConfig(rec)), tx.r.Run(root, 1))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rotAt(t, path, child, 4, []byte{0xFF, 0xFF}) // the leaf's restart count, past its content: the parse refuses
	rep := lenientDrop(t, db, "a")
	if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(child) || rep.Faults[0].Units != 0 || rep.SkippedUnits != 0 {
		t.Fatalf("the report = %+v, want the malformed leaf %d once with no units", rep, child)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		// The sweep reclaimed the leaf's extent (two units at least)
		// and cleared the signal.
		if s := db.Stats(); s.SweptUnits >= 2 && !db.leakArmed() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the loop never swept on a zero-unit fault: %+v", db.Stats())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestLenientDropSignalOutlivesTheOpen: a lenient drop closed before
// any sweep leaves its mark in the meta, so a reopen arms the loop —
// the leak swept without an explicit call — and the settling sweep's
// commit clears the mark: a third open arms nothing
// (REQ-reclaim-drop-lenient, REQ-format-file-head).
func TestLenientDropSignalOutlivesTheOpen(t *testing.T) {
	db, path := openTemp(t, Options{})
	rottedChildFixture(t, db, path)
	lenientDrop(t, db, "a")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	newest := func() file.Meta {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		m, _, err := file.Recover(raw[:file.SlotSize], raw[file.SlotBOffset:file.SlotBOffset+file.SlotSize])
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	if newest().Flags&file.FlagLeakPending == 0 {
		t.Fatal("the closed store's meta carries no leak mark after a lenient drop")
	}
	db, err := Open(path, Options{Maintenance: &MaintenanceOptions{Interval: 2 * time.Millisecond, CompactBudget: -1}})
	if err != nil {
		t.Fatal(err)
	}
	if !db.leakArmed() {
		t.Fatal("the reopened store did not arm the sweep from the meta's mark")
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if s := db.Stats(); s.SweptUnits >= 1 && !db.leakArmed() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the loop never swept after the reopen: %+v", db.Stats())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if newest().Flags&file.FlagLeakPending != 0 {
		t.Fatal("the settling sweep's commit left the leak mark standing")
	}
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.leakArmed() {
		t.Fatal("a settled store armed the sweep at open")
	}
}

// TestLenientDropSettleCommitsWhenNothingLeaked: a fault that leaks
// nothing — a malformed leaf of inline values, retired itself — still
// marks the meta; the settling sweep reclaims nothing yet publishes
// its commit, so the mark clears and a reopen arms nothing.
func TestLenientDropSettleCommitsWhenNothingLeaked(t *testing.T) {
	db, path := openTemp(t, Options{NoChecksums: true})
	root := node.UnitID(branchRoot(t, db, "a", 3000))
	var child node.UnitID
	if err := db.View(func(tx *Tx) error {
		raw, _, err := tx.reg().Get([]byte("a"))
		if err != nil {
			return err
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		child = node.BranchPlain{}.Ptr0(ptrTo(db.nodeConfig(rec)), tx.r.Run(root, 1))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rotAt(t, path, child, 4, []byte{0xFF, 0xFF})
	rep := lenientDrop(t, db, "a")
	if len(rep.Faults) != 1 || rep.SkippedUnits != 0 {
		t.Fatalf("the report = %+v, want one fault with no units", rep)
	}
	if !db.p.LeakPending() {
		t.Fatal("the drop's commit did not mark the meta")
	}
	swept, err := db.SweepLeaked()
	if err != nil || swept != 0 {
		t.Fatalf("the sweep = %d, %v; want nothing reclaimed and no error", swept, err)
	}
	if db.p.LeakPending() || db.leakArmed() {
		t.Fatalf("after the settling sweep: mark %v, armed %v; want both clear", db.p.LeakPending(), db.leakArmed())
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.p.LeakPending() || db.leakArmed() {
		t.Fatal("the reopened store carries a mark the settling sweep should have cleared")
	}
}

// TestSweepWithNoMarkPublishesNothing: a sweep on a store with no
// lenient drop's mark standing, finding nothing to reclaim, publishes
// no commit — the settle rides a commit only while a mark stands.
func TestSweepWithNoMarkPublishesNothing(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	branchRoot(t, db, "a", 300)
	c := db.Stats().Commits
	swept, err := db.SweepLeaked()
	if err != nil || swept != 0 {
		t.Fatalf("the sweep = %d, %v; want nothing reclaimed and no error", swept, err)
	}
	if got := db.Stats().Commits; got != c {
		t.Fatalf("a sweep with nothing to settle published %d commits", got-c)
	}
}
