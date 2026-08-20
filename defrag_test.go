package pando

import (
	"fmt"
	"testing"
)

// TestDefragPacksStrandedFragmentation pins REQ-maint-defrag end to
// end on the observable that matters: stranded single-page frees
// cannot serve multi-page demand (extent runs need contiguity, so
// large writes grow the file even while free space accumulates), and
// a completed defrag pass converts them into contiguous runs that
// do. The disease and the cure are both asserted.
func TestDefragPacksStrandedFragmentation(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()

	// Build scattered fragmentation deterministically: 200 one-page
	// extent values, then overwrite every other one with a tiny value
	// — its extent page retires, leaving ~100 free singles strictly
	// alternating with live ones.
	big := make([]byte, 3000)
	for i := range big {
		big[i] = 0x7E
	}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 200; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 200; i += 2 {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte("tiny")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// One more commit so the retirements are behind the anchor and
	// eligible.
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("settle"), []byte("x"))
	}); err != nil {
		t.Fatal(err)
	}

	wide := make([]byte, 40*4096)
	for i := range wide {
		wide[i] = 0x11
	}
	// The disease: a 40-page extent cannot be served by the scattered
	// singles — the frontier grows by at least the run.
	hwBefore := db.p.HighWater()
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("wide/0"), wide)
	}); err != nil {
		t.Fatal(err)
	}
	if grown := int(db.p.HighWater() - hwBefore); grown < 40 {
		t.Fatalf("the fragmented pool served a 40-page extent (frontier grew %d) — the disease this test needs is absent", grown)
	}
	// wide/0 stays LIVE from here on: its pages can never re-enter
	// the pool, so the cure below cannot be served by them — only a
	// packed window can supply a contiguous run this large.

	// The cure: pack a window. 64 pages of window against ~100
	// stranded singles alternating with lives — the chooser finds a
	// window with ~32 frees, relocates ~32 lives out, packs.
	rep, err := db.DefragStep(64)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Size == 0 {
		t.Fatal("no pack-worthy window found over ~100 stranded singles")
	}
	if !rep.Done {
		t.Fatalf("the pass did not complete its window (moved=%d packed=%d)", rep.Moved, rep.Packed)
	}
	if rep.Packed == 0 {
		t.Fatal("a completed pass packed nothing — the unified re-entry did not run")
	}
	// Eligibility: the re-retired window needs the anchor past its
	// seq — one settling commit.
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("settle2"), []byte("y"))
	}); err != nil {
		t.Fatal(err)
	}

	// A window-sized extent is now served from reclaimed space: the
	// frontier must not grow by the run (the packed window covers
	// it). Sized window minus the segment reserve: the pack's run
	// can be nibbled by up to maintSegReserve pages of the step's
	// own commit machinery before the wide value allocates, so the
	// demand is what the pack is GUARANTEED to still hold.
	wide2 := make([]byte, (64-8)*4096)
	for i := range wide2 {
		wide2[i] = 0x22
	}
	hwBefore = db.p.HighWater()
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("wide/1"), wide2)
	}); err != nil {
		t.Fatal(err)
	}
	if grown := int(db.p.HighWater() - hwBefore); grown >= 64-8 {
		t.Fatalf("post-pack %d-page extent still grew the frontier by %d — the packed window did not serve it", 64-8, grown)
	}
}

// TestDefragCadenceBootstrapOnly pins the loop cadence's contract:
// cadenced defrag ticks run only at the bootstrap cadence (every
// maintFullPassEvery-th tick) — packing is a repair job over
// stranded fragmentation, and a per-tick cadence measured a 40x
// throughput collapse under churn at scale (whole-log drain and
// backlog scans per 50ms tick over transient fragmentation demand
// would have consumed anyway). The public DefragStep is
// unconditional throughout.
func TestDefragCadenceBootstrapOnly(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Ticks 1..N-1 skip regardless of state; tick N runs its pass.
	for i := 1; i < maintFullPassEvery; i++ {
		skipsBefore := db.Stats().MaintSkips
		if _, err := db.defragStep(64, true); err != nil {
			t.Fatal(err)
		}
		if got := db.Stats().MaintSkips; got != skipsBefore+1 {
			t.Fatalf("tick %d ran its pass mid-window: skips %d -> %d, want +1", i, skipsBefore, got)
		}
	}
	skipsBefore := db.Stats().MaintSkips
	if _, err := db.defragStep(64, true); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaintSkips; got != skipsBefore {
		t.Fatalf("the bootstrap tick skipped its pass: skips %d -> %d", skipsBefore, got)
	}

	// An explicit call stays unconditional mid-window.
	if _, err := db.defragStep(64, true); err != nil { // tick N+1: skips
		t.Fatal(err)
	}
	skipsBefore = db.Stats().MaintSkips
	if _, err := db.DefragStep(64); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaintSkips; got != skipsBefore {
		t.Fatalf("explicit DefragStep declined mid-window: skips %d -> %d", skipsBefore, got)
	}
}

// TestDefragConvergesQuiescent pins the non-undo clause end to end:
// on a quiescent database, repeated DefragSteps must reach "no
// pack-worthy window" and STOP — each pack's contiguity survives the
// next step's placement (best-fit destinations fill singles, never
// break packed runs), so the stranded-singles population strictly
// shrinks. The reviewed defect: lowest-first placement dropped each
// pack's relocated pages into the PREVIOUS pack, ping-ponging two
// windows forever with Done=true reading as progress.
func TestDefragConvergesQuiescent(t *testing.T) {
	// The key counts span the regimes that mattered: 200 converges
	// trivially; 300 was the first self-undo regime under
	// best-fit-only placement (the ledger-less defect fired at step
	// 6); 600 ping-ponged without bound. The net must hold across
	// all of them, not at one tuned size.
	for _, keys := range []int{200, 300, 600, 1000, 1500} {
		t.Run(fmt.Sprintf("keys=%d", keys), func(t *testing.T) {
			testDefragConvergesQuiescent(t, keys)
		})
	}
}

func testDefragConvergesQuiescent(t *testing.T, keys int) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	big := make([]byte, 3000)
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < keys; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < keys; i += 2 {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte("tiny")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// No other writes from here: the pack population is finite, so
	// the step sequence must terminate. 40 steps is far beyond what
	// ~100 singles can justify; the ping-pong ran forever.
	converged := false
	completed := map[uint64]bool{}
	for i := 0; i < 80; i++ {
		rep, err := db.DefragStep(64)
		if err != nil {
			t.Fatal(err)
		}
		if rep.Moved > 64 {
			t.Fatalf("step %d exceeded its budget: moved %d > 64", i, rep.Moved)
		}
		if rep.Size == 0 {
			converged = true
			break
		}
		// A COMPLETED pack permanently retires its window from
		// candidacy on a quiescent database — nothing but defrag
		// itself writes, so a re-choice means a later step's
		// placement dismantled the pack (the self-undo defect).
		// Partial packs (budget stop) may legitimately continue.
		if completed[uint64(rep.Window)] {
			t.Fatalf("step %d re-chose window %d after its pack completed — the step is undoing its own packs", i, rep.Window)
		}
		if rep.Done {
			completed[uint64(rep.Window)] = true
		}
	}
	if !converged {
		t.Fatal("80 quiescent DefragSteps never ran out of pack-worthy windows — the step is undoing its own packs")
	}
	// And stays converged: the terminal state is stable.
	packedAt := db.Stats().DefragPacked
	for i := 0; i < 3; i++ {
		rep, err := db.DefragStep(64)
		if err != nil {
			t.Fatal(err)
		}
		if rep.Size != 0 {
			t.Fatalf("post-convergence step found a window again (size=%d) — packs are being dismantled", rep.Size)
		}
	}
	if got := db.Stats().DefragPacked; got != packedAt {
		t.Fatalf("DefragPacked moved %d -> %d after convergence", packedAt, got)
	}
}

// TestDefragCadenceDefersUnderPin pins the pin deferral: a live pin
// defers even the bootstrap tick (the pack's entries would be born
// blocked — pure cost until release), and release restores it. The
// public DefragStep stays the caller's choice.
func TestDefragCadenceDefersUnderPin(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	big := make([]byte, 3000)
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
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
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 120; i += 2 {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte("tiny")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !db.p.LivePins() {
		t.Fatal("no live pin — gate signal not constructed")
	}

	// Advance to the bootstrap tick under the pin: it must defer.
	for i := 1; i < maintFullPassEvery; i++ {
		if _, err := db.defragStep(64, true); err != nil {
			t.Fatal(err)
		}
	}
	skipsBefore := db.Stats().MaintSkips
	if _, err := db.defragStep(64, true); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaintSkips; got != skipsBefore+1 {
		t.Fatalf("the bootstrap tick under a live pin ran its pass: skips %d -> %d, want +1", skipsBefore, got)
	}

	// Release; the next bootstrap tick runs and finds the pinned-era
	// fragmentation.
	snap.Close()
	for i := 1; i < maintFullPassEvery; i++ {
		if _, err := db.defragStep(64, true); err != nil {
			t.Fatal(err)
		}
	}
	skipsBefore = db.Stats().MaintSkips
	rep, err := db.defragStep(64, true)
	if err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaintSkips; got != skipsBefore {
		t.Fatalf("post-release bootstrap tick still deferred (skips +%d)", got-skipsBefore)
	}
	if rep.Size == 0 {
		t.Fatal("post-release pass found no window over the pinned-era fragmentation")
	}
}

// TestDefragCoexistsWithCompaction pins the arbitration between the
// two maintenance objectives (both spec MUSTs): adding the defrag
// step must not starve compaction. The reviewed wedge: the packed
// ledger's placement bar applied to compaction's below-bound pool —
// which IS the packed low space — so MaintCanAlloc failed forever,
// releases froze, and no strike could ever clear the ledger (52%
// larger file than compaction alone). The ledger bars only defrag
// itself; compaction joins normal demand's prefer-then-last-resort
// class and strikes what it consumes.
func TestDefragCoexistsWithCompaction(t *testing.T) {
	build := func(t *testing.T) *DB {
		db, _ := openTemp(t, Options{})
		big := make([]byte, 3000)
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 600; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			for i := 0; i < 600; i += 2 {
				if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte("tiny")); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return db
	}

	dbA := build(t) // compaction alone — the control
	defer dbA.Close()
	for i := 0; i < 40; i++ {
		if _, err := dbA.CompactStep(64); err != nil {
			t.Fatal(err)
		}
	}
	dbB := build(t) // the pair, alternating like the loop
	defer dbB.Close()
	for i := 0; i < 40; i++ {
		if _, err := dbB.CompactStep(64); err != nil {
			t.Fatal(err)
		}
		if _, err := dbB.DefragStep(64); err != nil {
			t.Fatal(err)
		}
	}

	relA, relB := dbA.Stats().ReleasedPages, dbB.Stats().ReleasedPages
	hwA, hwB := dbA.p.HighWater(), dbB.p.HighWater()
	// The pair may trade some release for packing, but a starved
	// compactor collapses both numbers together (measured: released
	// halved AND the file 52% larger). Require the pair to stay in
	// the control's neighborhood on both.
	if relB*2 < relA {
		t.Fatalf("the pair released %d vs compaction-alone %d — compaction is starved", relB, relA)
	}
	if hwB*10 > hwA*12 {
		t.Fatalf("the pair's file is %d pages vs compaction-alone %d — over 20%% larger, compaction is starved", hwB, hwA)
	}
}
