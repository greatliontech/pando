package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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

	// The cure: drive a full defrag circuit (bounded slices until
	// CircuitDone). 64-page windows against ~100 stranded singles —
	// the chooser finds pack-worthy windows; the completing slice
	// verifies and re-enters them.
	var last DefragReport
	for i := 0; ; i++ {
		if i > 200 {
			t.Fatal("200 slices without completing a circuit")
		}
		rep, err := db.DefragStep(context.Background(), 64)
		if err != nil {
			t.Fatal(err)
		}
		if rep.Windows == 0 {
			t.Fatal("no pack-worthy window found over ~100 stranded singles")
		}
		if rep.CircuitDone {
			last = rep
			break
		}
	}
	if last.Packed == 0 {
		t.Fatal("a completed circuit packed nothing — the unified re-entry did not run")
	}
	if last.Marked == 0 {
		t.Fatal("a completed circuit marked no window — every completion check failed")
	}
	// Eligibility: the re-retired window needs the anchor past its
	// seq — one settling commit.
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	// demand is what the pack is GUARANTEED to still hold. The 8 IS
	// maintSegReserve, exact only because the engine tier runs at
	// the 4096 unit, where a segment costs one unit; a finer engine
	// unit makes the reserve cost blockUnits units per segment.
	wide2 := make([]byte, (64-8)*4096)
	for i := range wide2 {
		wide2[i] = 0x22
	}
	hwBefore = db.p.HighWater()
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
// maintDefragStartEvery-th tick) — packing is a repair job over
// stranded fragmentation, and a per-tick cadence measured a 40x
// throughput collapse under churn at scale (whole-log drain and
// backlog scans per 50ms tick over transient fragmentation demand
// would have consumed anyway). The public DefragStep is
// unconditional throughout.
func TestDefragCadenceBootstrapOnly(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Ticks 1..N-1 skip regardless of state; tick N runs its pass.
	for i := 1; i < maintDefragStartEvery; i++ {
		skipsBefore := db.Stats().MaintSkips
		if _, err := db.defragStep(context.Background(), 64, true, false); err != nil {
			t.Fatal(err)
		}
		if got := db.Stats().MaintSkips; got != skipsBefore+1 {
			t.Fatalf("tick %d ran its pass mid-window: skips %d -> %d, want +1", i, skipsBefore, got)
		}
	}
	skipsBefore := db.Stats().MaintSkips
	if _, err := db.defragStep(context.Background(), 64, true, false); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaintSkips; got != skipsBefore {
		t.Fatalf("the bootstrap tick skipped its pass: skips %d -> %d", skipsBefore, got)
	}

	// An explicit call stays unconditional mid-window.
	if _, err := db.defragStep(context.Background(), 64, true, false); err != nil { // tick N+1: skips
		t.Fatal(err)
	}
	skipsBefore = db.Stats().MaintSkips
	if _, err := db.DefragStep(context.Background(), 64); err != nil {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	// the circuit sequence must terminate at no-pack-worthy-window.
	// A window whose circuit MARKED it (completion verified) may
	// never be chosen by a later circuit on a quiescent database —
	// only defrag itself writes, so re-choice means a later slice's
	// placement dismantled a pack (self-undo). Windows chosen but
	// NOT marked (short pack) may legitimately re-qualify.
	converged := false
	marked := map[uint64]bool{}
	var chosenThisCircuit []uint64
	for i := 0; i < 400; i++ {
		rep, err := db.DefragStep(context.Background(), 64)
		if err != nil {
			t.Fatal(err)
		}
		if rep.Moved > 64 {
			t.Fatalf("slice %d exceeded its budget: moved %d > 64", i, rep.Moved)
		}
		for _, lo := range rep.Chosen {
			if marked[lo] {
				t.Fatalf("slice %d: circuit re-chose window %d after a completed pack marked it — packs are being dismantled", i, lo)
			}
			chosenThisCircuit = append(chosenThisCircuit, lo)
		}
		if rep.CircuitDone {
			// Conservative attribution: when every chosen window was
			// marked, record them all; a partial mark can't be
			// attributed per-window from the report, so record none
			// (the invariant stays sound, merely weaker on partial
			// circuits).
			if rep.Marked == rep.Windows {
				for _, lo := range chosenThisCircuit {
					marked[lo] = true
				}
			}
			chosenThisCircuit = chosenThisCircuit[:0]
		}
		if rep.Windows == 0 {
			converged = true
			break
		}
	}
	if !converged {
		t.Fatal("400 quiescent DefragStep slices never ran out of pack-worthy windows — the step is undoing its own packs")
	}
	// And stays converged: the terminal state is stable.
	packedAt := db.Stats().DefragPacked
	for i := 0; i < 3; i++ {
		rep, err := db.DefragStep(context.Background(), 64)
		if err != nil {
			t.Fatal(err)
		}
		if rep.Windows != 0 {
			t.Fatalf("post-convergence slice started a circuit (windows=%d) — packs are being dismantled", rep.Windows)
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	for i := 1; i < maintDefragStartEvery; i++ {
		if _, err := db.defragStep(context.Background(), 64, true, false); err != nil {
			t.Fatal(err)
		}
	}
	skipsBefore := db.Stats().MaintSkips
	if _, err := db.defragStep(context.Background(), 64, true, false); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaintSkips; got != skipsBefore+1 {
		t.Fatalf("the bootstrap tick under a live pin ran its pass: skips %d -> %d, want +1", skipsBefore, got)
	}

	// Release; the next bootstrap tick runs and finds the pinned-era
	// fragmentation.
	snap.Close()
	for i := 1; i < maintDefragStartEvery; i++ {
		if _, err := db.defragStep(context.Background(), 64, true, false); err != nil {
			t.Fatal(err)
		}
	}
	skipsBefore = db.Stats().MaintSkips
	rep, err := db.defragStep(context.Background(), 64, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaintSkips; got != skipsBefore {
		t.Fatalf("post-release bootstrap tick still deferred (skips +%d)", got-skipsBefore)
	}
	if rep.Windows == 0 {
		t.Fatal("post-release slice started no circuit over the pinned-era fragmentation")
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
		if err := db.Update(context.Background(), func(tx *Tx) error {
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
		if _, err := dbA.CompactStep(context.Background(), 64); err != nil {
			t.Fatal(err)
		}
	}
	dbB := build(t) // the pair, alternating like the loop
	defer dbB.Close()
	for i := 0; i < 40; i++ {
		if _, err := dbB.CompactStep(context.Background(), 64); err != nil {
			t.Fatal(err)
		}
		if _, err := dbB.DefragStep(context.Background(), 64); err != nil {
			t.Fatal(err)
		}
	}
	// Steady state, not mid-circuit: an in-flight circuit's
	// allocation bar withholds its windows and its packs are not yet
	// listed — finish it, then let compaction settle, before
	// comparing end states.
	for i := 0; i < 200; i++ {
		rep, err := dbB.DefragStep(context.Background(), 64)
		if err != nil {
			t.Fatal(err)
		}
		if rep.Windows == 0 {
			break
		}
	}
	for i := 0; i < 20; i++ {
		if _, err := dbB.CompactStep(context.Background(), 64); err != nil {
			t.Fatal(err)
		}
	}
	// The control gets the same extra compaction allowance.
	for i := 0; i < 20; i++ {
		if _, err := dbA.CompactStep(context.Background(), 64); err != nil {
			t.Fatal(err)
		}
	}

	relA, relB := dbA.Stats().ReleasedUnits, dbB.Stats().ReleasedUnits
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

// TestDefragCompletionVerifiesWholly pins the completion check
// against the one reachable short-drain shape: REQ-maint-compact's
// placement is EXEMPT from the circuit bar, so a mid-circuit
// compaction step may place live pages into chosen windows — the
// completing drain then cannot pool the whole window, and marking
// it anyway would strand it permanently (unchoosable, unpackable,
// holding live pages). Short windows must go unmarked and
// re-qualify.
func TestDefragCompletionVerifiesWholly(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	big := make([]byte, 3000)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 300; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 300; i += 2 {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte("tiny")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Start a circuit, then interleave compaction (exempt from the
	// bar; its lowest-first placement lands in the chosen windows —
	// the lowest free space) while driving the circuit to done.
	rep, err := db.DefragStep(context.Background(), 64)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Windows == 0 || rep.CircuitDone {
		t.Fatalf("no multi-slice circuit constructed (windows=%d done=%v)", rep.Windows, rep.CircuitDone)
	}
	windows := rep.Windows
	var final DefragReport
	for i := 0; i < 200; i++ {
		if _, err := db.CompactStep(context.Background(), 64); err != nil {
			t.Fatal(err)
		}
		rep, err := db.DefragStep(context.Background(), 64)
		if err != nil {
			t.Fatal(err)
		}
		if rep.CircuitDone {
			final = rep
			break
		}
	}
	if !final.CircuitDone {
		t.Fatal("200 interleaved slices never completed the circuit")
	}
	// The arithmetic pin: a marked window contributed EXACTLY winSize
	// drained pages, so Marked x 64 can never exceed Packed. Marking
	// a short window (the stranding defect: unchoosable, unpackable,
	// live pages inside "packed" space) violates it whenever any
	// short exists — which the compaction interference constructs.
	if final.Marked*64 > final.Packed {
		t.Fatalf("completing slice marked %d windows but drained only %d pages (%d marked-claimed) — short packs were ledgered", final.Marked, final.Packed, final.Marked*64)
	}
	if final.Marked == windows && final.Packed == windows*64 {
		t.Skipf("compaction placed outside every chosen window — the short-window shape was not constructed this run")
	}
}

// TestDefragPinAbandonsCircuit pins the pin-arrival rule: a live pin
// makes the next cadenced tick ABANDON an active circuit — dropping
// its allocation bar — rather than freezing it (a frozen circuit
// held the lowest free windows for the pin's whole life).
func TestDefragPinAbandonsCircuit(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	big := make([]byte, 3000)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 300; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 300; i += 2 {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte("tiny")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Start a circuit (explicit slice) — the bar is installed.
	rep, err := db.DefragStep(context.Background(), 64)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Windows == 0 || rep.CircuitDone {
		t.Skipf("no multi-slice circuit constructed (windows=%d done=%v)", rep.Windows, rep.CircuitDone)
	}
	if db.p.CircuitExclusionCount() == 0 {
		t.Fatal("active circuit installed no allocation bar")
	}

	// A pin arrives; the next cadenced tick must abandon: bar gone.
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if _, err := db.defragStep(context.Background(), 64, true, false); err != nil {
		t.Fatal(err)
	}
	if got := db.p.CircuitExclusionCount(); got != 0 {
		t.Fatalf("cadenced tick under a live pin left the circuit's bar installed (%d windows)", got)
	}
}

// TestDefragCircuitTeardownOnStop pins the exclusion-leak fix: an
// in-flight circuit's allocation bar must not survive the
// maintenance surface shutting down — a leaked bar would hold the
// most-reclaimable windows off every allocation for the process
// lifetime.
func TestDefragCircuitTeardownOnStop(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	big := make([]byte, 3000)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 300; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 300; i += 2 {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte("tiny")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rep, err := db.DefragStep(context.Background(), 64)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Windows == 0 || rep.CircuitDone {
		t.Fatalf("no multi-slice circuit constructed (windows=%d done=%v)", rep.Windows, rep.CircuitDone)
	}
	if db.p.CircuitExclusionCount() == 0 {
		t.Fatal("active circuit installed no bar")
	}
	db.startMaintenance(MaintenanceOptions{Interval: time.Hour})
	db.stopMaintenance()
	if got := db.p.CircuitExclusionCount(); got != 0 {
		t.Fatalf("stopMaintenance left the circuit's bar installed (%d windows)", got)
	}
}

// TestWedgeAdvanceTable pins the wedge hysteresis in isolation: only
// maintWedgeSlices CONSECUTIVE no-progress pauses at the SAME
// position force-complete; progress or a moved position resets.
func TestWedgeAdvanceTable(t *testing.T) {
	c := &defragCircuit{resume: []int{2, 5}}
	same := []int{2, 5}
	other := []int{3}
	// Two same-position no-progress slices: not yet.
	if c.wedgeAdvance(0, same) || c.wedgeAdvance(0, same) {
		t.Fatal("wedge fired before the hysteresis threshold")
	}
	// Progress resets.
	if c.wedgeAdvance(4, same) {
		t.Fatal("a productive slice fired the wedge")
	}
	if c.wedged != 0 {
		t.Fatalf("progress did not reset the counter (%d)", c.wedged)
	}
	// A moved pause position resets too.
	c.wedgeAdvance(0, same)
	if c.wedgeAdvance(0, other) {
		t.Fatal("a moved pause position fired the wedge")
	}
	c.resume = other
	// Three consecutive: fires exactly at the threshold.
	if c.wedgeAdvance(0, other) {
		t.Fatal("fired at 1")
	}
	if c.wedgeAdvance(0, other) {
		t.Fatal("fired at 2")
	}
	if !c.wedgeAdvance(0, other) {
		t.Fatal("did not fire at the threshold")
	}
}

// TestStopClearsABarLeftWithoutACircuit pins the stop's gate on the
// bar itself: an allocation bar left installed after the circuit
// that owned it was cleared (a failed completion follow-up) is torn
// down by the stop, not kept for the process lifetime.
func TestStopClearsABarLeftWithoutACircuit(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	db.p.SetCircuitExclusions([]node.UnitRange{{Lo: db.p.MetaUnitCount() + 8, Hi: db.p.MetaUnitCount() + 12}})
	if db.defrag != nil || db.p.CircuitExclusionCount() == 0 {
		t.Fatal("fixture: a bar without a circuit")
	}
	db.startMaintenance(MaintenanceOptions{Interval: time.Hour})
	db.stopMaintenance()
	if got := db.p.CircuitExclusionCount(); got != 0 {
		t.Fatalf("stop left %d barred windows with no circuit owning them", got)
	}
}

// TestStopWithoutABarIssuesNoUpdate pins the stop's other edge: with
// no circuit and no bar there is nothing to tear down, and the stop
// runs no update through the write path.
func TestStopWithoutABarIssuesNoUpdate(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	db.startMaintenance(MaintenanceOptions{Interval: time.Hour})
	before := db.Stats()
	db.stopMaintenance()
	if after := db.Stats(); after.Updates != before.Updates || after.Batches != before.Batches {
		t.Fatalf("stop with nothing to tear down ran %d updates in %d batches", after.Updates-before.Updates, after.Batches-before.Batches)
	}
}

// TestWedgePathAdvancesRotation pins cross-circuit rotation past a
// placement-starved tree (base + treeIdx + 1): "a_wedged" uses 16 KiB
// nodes (NodeSizeExp: 2, 4 units/node) at height 2 so relocating its
// straddling leaf out of W_A requires canAlloc(4, 4) = 8 unbarred units,
// while "b_unwedged" uses 4 KiB nodes at height 1 requiring canAlloc(1, 0) = 1
// unit and unbarred external free space sits in [2, 7] units. Circuit 1
// wedges on "a_wedged" with zero shadow writes and must advance
// defragRot = base + treeIdx + 1 so Circuit 2 starts at "b_unwedged",
// vacates W_B, and marks W_B packed.
func TestWedgePathAdvancesRotation(t *testing.T) {
	db, _ := openTemp(t, Options{WriteWindows: WriteWindowsOff})
	defer db.Close()

	// Step 1: Create height-2 "a_wedged" (Node16KiB -> 4-unit nodes; two
	// 10 KiB inline entries split into 2 leaves under 1 root branch) with its
	// second leaf placed at [W_A-3, W_A+1), followed by 3 droppable units at
	// W_A+1..3, and "b_unwedged" (1-unit root leaf at W_B+0 + 3 droppable units
	// at W_B+1..3).
	if err := db.Update(context.Background(), func(tx *Tx) error {
		a, err := tx.CreateTree("a_wedged", TreeConfig{NodeSize: Node16KiB, GroupTarget: 1})
		if err != nil {
			return err
		}
		if err := a.Put([]byte("k1"), bytes.Repeat([]byte{'A'}, 7000)); err != nil {
			return err
		}
		if err := a.Put([]byte("k2"), bytes.Repeat([]byte{'B'}, 7000)); err != nil {
			return err
		}
		zk, err := tx.CreateTree("z_keep", TreeConfig{})
		if err != nil {
			return err
		}
		if err := zk.Put([]byte("warm"), []byte("1")); err != nil {
			return err
		}
		return a.Put([]byte("k3"), bytes.Repeat([]byte{'C'}, 7000))
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Update(context.Background(), func(tx *Tx) error {
		a, err := tx.Tree("a_wedged")
		if err != nil {
			return err
		}
		zk, err := tx.Tree("z_keep")
		if err != nil {
			return err
		}
		// Warm "a_wedged"'s root branch (on "k3") and "z_keep"'s root leaf into writable memory.
		if err := a.Put([]byte("k3"), bytes.Repeat([]byte{'C'}, 7000)); err != nil {
			return err
		}
		if err := zk.Put([]byte("warm"), []byte("2")); err != nil {
			return err
		}
		// Consume any prior RPL units so HighWater allocations below are contiguous.
		for i := 0; db.p.Metrics().ListedUnits+db.p.Metrics().PoolUnits > 0; i++ {
			zp, err := tx.CreateTree(fmt.Sprintf("z_eat_%02d", i), TreeConfig{})
			if err != nil {
				return err
			}
			if err := zp.Put([]byte("e"), []byte("1")); err != nil {
				return err
			}
		}
		for p := 0; db.p.HighWater()%4 != 1; p++ {
			zp, err := tx.CreateTree(fmt.Sprintf("z_pad_%d", p), TreeConfig{})
			if err != nil {
				return err
			}
			if err := zp.Put([]byte("p"), []byte("1")); err != nil {
				return err
			}
		}
		// "k1"'s 4-unit leaf lands at [4m+1, 4m+5), placing its last unit at W_A+0!
		if err := a.Put([]byte("k1"), bytes.Repeat([]byte{'A'}, 7000)); err != nil {
			return err
		}
		if db.p.HighWater()%4 != 1 {
			t.Fatalf("expected HighWater == 1 mod 4 at W_A+1, got %d", db.p.HighWater())
		}
		if err := zk.Put([]byte("drop-wa"), make([]byte, 8192)); err != nil {
			return err
		}
		// W_B (aligned): 1-unit root leaf of "b_unwedged" + 3-unit droppable run.
		if db.p.HighWater()%4 != 0 {
			t.Fatalf("expected HighWater == 0 mod 4 at W_B, got %d", db.p.HighWater())
		}
		b, err := tx.CreateTree("b_unwedged", TreeConfig{})
		if err != nil {
			return err
		}
		if err := b.Put([]byte("k"), []byte("v")); err != nil {
			return err
		}
		if err := zk.Put([]byte("drop-wb"), make([]byte, 8192)); err != nil {
			return err
		}
		// One droppable 1-unit tree for an extra external single (keeping external in [3, 6]).
		tmp, err := tx.CreateTree("tmp_ext", TreeConfig{})
		if err != nil {
			return err
		}
		if err := tmp.Put([]byte("k"), []byte("v")); err != nil {
			return err
		}
		return zk.Put([]byte("guard"), make([]byte, 12288))
	}); err != nil {
		t.Fatal(err)
	}

	// Drain any RPL units retired by Step 2 using 1-unit leaves so zero
	// 4-unit runs survive outside [W_A, W_B].
	if db.Stats().ReclaimBacklogUnits > 0 {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			for s := 0; db.p.Metrics().ListedUnits+db.p.Metrics().PoolUnits > 0; s++ {
				zs, err := tx.CreateTree(fmt.Sprintf("z_sink_%02d", s), TreeConfig{})
				if err != nil {
					return err
				}
				if err := zs.Put([]byte("s"), []byte("1")); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	if err := db.Update(context.Background(), func(tx *Tx) error {
		zk, err := tx.Tree("z_keep")
		if err != nil {
			return err
		}
		if _, err := zk.Delete([]byte("drop-wa")); err != nil {
			return err
		}
		if _, err := zk.Delete([]byte("drop-wb")); err != nil {
			return err
		}
		return tx.DropTree("tmp_ext")
	}); err != nil {
		t.Fatal(err)
	}

	// Circuit 1 starts at "a_wedged" and wedges after maintWedgeSlices
	// no-progress slices because no unbarred 2-unit run exists outside [W_A, W_B].
	var c1Done bool
	for i := 0; i < maintWedgeSlices+2; i++ {
		rep, err := db.DefragStep(context.Background(), 4)
		if err != nil {
			t.Fatal(err)
		}
		if rep.Moved != 0 {
			t.Fatalf("circuit 1 slice %d unexpectedly moved %d units", i, rep.Moved)
		}
		if rep.CircuitDone {
			c1Done = true
			if rep.Marked != 0 {
				t.Fatalf("circuit 1 marked %d windows despite wedging on tree 0", rep.Marked)
			}
			break
		}
	}
	if !c1Done {
		t.Fatal("circuit 1 did not complete via wedge advance")
	}

	// Circuit 2 must start rotated at "b_unwedged", relocate its 1-unit
	// leaf out of W_B on slice 0, and mark W_B packed on completion.
	totalMoved := 0
	var c2Final DefragReport
	for i := 0; i < maintWedgeSlices+3; i++ {
		rep, err := db.DefragStep(context.Background(), 4)
		if err != nil {
			t.Fatal(err)
		}
		totalMoved += rep.Moved
		if rep.CircuitDone {
			c2Final = rep
			break
		}
	}
	if !c2Final.CircuitDone || totalMoved == 0 || c2Final.Marked != 1 {
		t.Fatalf("circuit 2 after wedge rotation: done=%v moved=%d marked=%d, want true, >=1, 1",
			c2Final.CircuitDone, totalMoved, c2Final.Marked)
	}
	if rep, err := db.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
		t.Fatalf("Scrub after wedge rotation: err=%v faults=%v", err, rep.Faults)
	}
}

func TestCloseClearsInFlightDefragCircuitAndScrubMalformedRootRegistry(t *testing.T) {
	t.Run("close-clears-circuit-with-and-without-loop", func(t *testing.T) {
		for _, withLoop := range []bool{false, true} {
			db, _ := openTemp(t, Options{})
			if withLoop {
				db.startMaintenance(MaintenanceOptions{Interval: time.Hour})
			}
			db.p.SetCircuitExclusions([]node.UnitRange{{Lo: db.p.MetaUnitCount() + 4, Hi: db.p.MetaUnitCount() + 8}})
			db.defrag = &defragCircuit{}
			if err := db.Close(); err != nil {
				t.Fatalf("withLoop=%v Close: %v", withLoop, err)
			}
			if db.defrag != nil || db.p.CircuitExclusionCount() != 0 {
				t.Fatalf("withLoop=%v Close left defrag=%v excl=%d", withLoop, db.defrag, db.p.CircuitExclusionCount())
			}
		}
	})

	t.Run("scrub-malformed-nochecksums-registry-root-and-nonroot-validate", func(t *testing.T) {
		// 1. Single-page registry root: corrupt pageDataEnd [6:8] to 13 (which
		// ExtentRefs at ExtentCount==0 and DecodeAll both accept, so ONLY
		// reg.ScrubRecordsContext's Validate catches it).
		db, path := openTemp(t, Options{NoChecksums: true})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("only", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
		root := db.committed.Load().Root()
		rotAt(t, path, root, 6, []byte{0x0D, 0x00})
		rep, err := db.Scrub(context.Background())
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
			t.Fatalf("Scrub on malformed NoChecksums registry root = %v, want ErrCorrupt+ErrStructure", err)
		}
		if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(root) {
			t.Fatalf("Scrub faults = %+v, want 1 fault on root %d", rep.Faults, root)
		}

		// 2. Multi-page registry non-root leaf: corrupt pageDataEnd [6:8] on
		// leaves[1] so Validate rejects leaves[1] while continuing across siblings.
		db2, path2 := openTemp(t, Options{NoChecksums: true})
		defer db2.Close()
		seedWideRegistry(t, db2, 900)
		leaves := registryLeaves(t, db2)
		if len(leaves) < 3 {
			t.Fatalf("expected >= 3 registry leaves, got %d", len(leaves))
		}
		rotAt(t, path2, leaves[1], 6, []byte{0x0D, 0x00})
		rep2, err2 := db2.Scrub(context.Background())
		if !errors.Is(err2, ErrCorrupt) || !errors.Is(err2, ErrStructure) {
			t.Fatalf("non-root registry Validate err = %v, want ErrCorrupt+ErrStructure", err2)
		}
		if len(rep2.Faults) != 1 || rep2.Faults[0].Page != uint64(leaves[1]) || !errors.Is(rep2.Faults[0].Err, ErrStructure) {
			t.Fatalf("non-root registry Validate faults = %+v, want 1 ErrStructure on %d", rep2.Faults, leaves[1])
		}
	})

	t.Run("encrypted-scrub-sweep-and-clone-bypass-plaincache", func(t *testing.T) {
		key := bytes.Repeat([]byte{0x5A}, 32)
		db, path := openTemp(t, Options{EncryptionKey: key})
		defer db.Close()
		// NodeSizeExp: 1 (2 units/frame) + multi-leaf registry (200 small trees)
		// so rep.Units pins exact multi-unit and registry unit charging across
		// non-root tree frames, tree roots, non-root registry leaves, and regRoot.
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("enc", TreeConfig{NodeSize: Node8KiB, Branch: BranchBuffered, SidecarDepth: 2})
			if err != nil {
				return err
			}
			for i := 0; i < 2000; i++ {
				k := fmt.Sprintf("ek/%08x", i*2654435761)
				if err := tr.Put([]byte(k), bytes.Repeat([]byte("V"), 64)); err != nil {
					return err
				}
			}
			for i := 0; i < 350; i++ {
				st, err := tx.CreateTree(fmt.Sprintf("sub-%04d", i), TreeConfig{})
				if err != nil {
					return err
				}
				if err := st.Put([]byte("k"), []byte("v")); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		db.p.ClearPlainCache()
		if got := db.p.PlainCacheEntries(); got != 0 {
			t.Fatalf("PlainCacheEntries after clear = %d, want 0", got)
		}

		cleanRep, err := db.Scrub(context.Background())
		if err != nil || len(cleanRep.Faults) != 0 || cleanRep.Units == 0 {
			t.Fatalf("encrypted Scrub = (%+v, %v)", cleanRep, err)
		}
		if got := db.p.PlainCacheEntries(); got != 0 {
			t.Fatalf("encrypted Scrub populated %d plainCache entries, want 0", got)
		}

		if _, err := db.SweepLeaked(context.Background()); err != nil {
			t.Fatalf("encrypted SweepLeaked: %v", err)
		}
		if got := db.p.PlainCacheEntries(); got != 0 {
			t.Fatalf("encrypted SweepLeaked populated %d plainCache entries, want 0", got)
		}

		sn, err := db.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		clonePath := filepath.Join(t.TempDir(), "enc-clone.pando")
		if err := sn.CloneTo(context.Background(), clonePath); err != nil {
			_ = sn.Close()
			t.Fatalf("encrypted CloneTo: %v", err)
		}
		if err := sn.Close(); err != nil {
			t.Fatal(err)
		}
		if got := db.p.PlainCacheEntries(); got != 0 {
			t.Fatalf("encrypted CloneTo populated %d plainCache entries, want 0", got)
		}

		// Locate encRoot, a non-root leaf of enc, and a non-root registry leaf.
		var encRoot, encLeaf node.UnitID
		var regLeaves []node.UnitID
		if err := db.View(func(tx *Tx) error {
			h, err := tx.Tree("enc")
			if err != nil {
				return err
			}
			encRoot = h.t.Root()
			if err := h.t.Reach(func(id node.UnitID, units int) {
				if id != encRoot && encLeaf == 0 {
					if b, ferr := tx.r.Frame(id, units); ferr == nil && node.TypeOf(b) == node.PageLeafInterleaved {
						encLeaf = id
					}
				}
			}, func(node.UnitID, int) {}); err != nil {
				return err
			}
			regRootID := tx.reg().Root()
			return tx.reg().Reach(func(id node.UnitID, _ int) {
				if id != regRootID {
					regLeaves = append(regLeaves, id)
				}
			}, func(node.UnitID, int) {})
		}); err != nil {
			t.Fatal(err)
		}
		if encRoot == 0 || encLeaf == 0 || len(regLeaves) < 2 {
			t.Fatalf("fixture: encRoot=%d encLeaf=%d regLeaves=%d", encRoot, encLeaf, len(regLeaves))
		}

		flipAt := func(u node.UnitID, off int64) {
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			pos := int64(u)*4096 + off
			var b [1]byte
			if _, err := f.ReadAt(b[:], pos); err != nil {
				t.Fatal(err)
			}
			b[0] ^= 0xFF
			if _, err := f.WriteAt(b[:], pos); err != nil {
				t.Fatal(err)
			}
		}
		flip := func(u node.UnitID) { flipAt(u, 16) }
		assertClean := func(stage string) {
			rep, err := db.Scrub(context.Background())
			if err != nil || len(rep.Faults) != 0 || rep.Units != cleanRep.Units {
				t.Fatalf("%s restore Scrub = (%+v, %v), want clean Units=%d", stage, rep, err, cleanRep.Units)
			}
		}

		// 1. Tamper non-root 2-unit leaf of enc: rep.Units must still equal
		// cleanRep.Units (since a leaf has no children beneath it and its own
		// 2 units are charged on ErrPageDigest). Fix back afterward.
		flip(encLeaf)
		repLeaf, err := db.Scrub(context.Background())
		flip(encLeaf)
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) || len(repLeaf.Faults) != 1 || repLeaf.Faults[0].Page != uint64(encLeaf) || repLeaf.Units != cleanRep.Units {
			t.Fatalf("tampered encrypted leaf: rep=%+v err=%v, want ErrCorrupt+ErrDigest Units=%d on %d", repLeaf, err, cleanRep.Units, encLeaf)
		}
		assertClean("encLeaf")

		// 2. Tamper encRoot (2-unit root): encRoot's own 2 units are charged,
		// its descendants skipped.
		var encTotalUnits int
		_ = db.View(func(tx *Tx) error {
			h, _ := tx.Tree("enc")
			return h.t.Reach(func(_ node.UnitID, u int) { encTotalUnits += u }, func(node.UnitID, int) {})
		})
		flip(encRoot)
		repTreeRoot, err := db.Scrub(context.Background())
		flip(encRoot)
		wantTreeRootUnits := cleanRep.Units - encTotalUnits + 2
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) || len(repTreeRoot.Faults) != 1 || repTreeRoot.Faults[0].Page != uint64(encRoot) || repTreeRoot.Units != wantTreeRootUnits {
			t.Fatalf("tampered encrypted tree root: rep=%+v err=%v, want ErrCorrupt+ErrDigest Units=%d on %d", repTreeRoot, err, wantTreeRootUnits, encRoot)
		}
		assertClean("encRoot")

		// 3. Tamper non-root registry leaf: its 1 unit is charged, its records
		// are skipped, and sibling registry leaves continue.
		var regLeafRecords int
		_ = db.View(func(tx *Tx) error {
			b, err := tx.r.Frame(regLeaves[0], 1)
			if err != nil {
				t.Fatal(err)
			}
			regLeafCodec, _ := tree.RegistryLayouts()
			cfg := tree.RegistryConfig(false, true)
			var kb []byte
			return regLeafCodec.DecodeAll(&cfg, b, &kb, func(k, _ []byte, _ *node.KeyExtentRef, _ *node.ExtentRef) {
				if string(k) == "enc" {
					regLeafRecords += encTotalUnits
				} else {
					regLeafRecords++
				}
			})
		})
		flip(regLeaves[0])
		repRegLeaf, err := db.Scrub(context.Background())
		flip(regLeaves[0])
		wantRegLeafUnits := cleanRep.Units - regLeafRecords
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) || len(repRegLeaf.Faults) != 1 || repRegLeaf.Faults[0].Page != uint64(regLeaves[0]) || repRegLeaf.Units != wantRegLeafUnits {
			t.Fatalf("tampered encrypted non-root registry leaf: rep=%+v err=%v, want ErrCorrupt+ErrDigest Units=%d on %d", repRegLeaf, err, wantRegLeafUnits, regLeaves[0])
		}
		assertClean("regLeaf")

		// 4. Clear plainCache, warm it from restored disk bytes via View, then
		// tamper registry root ciphertext on disk: Scrub must still bypass
		// plainCache, detect ErrDigest, and report Units==1.
		db.p.ClearPlainCache()
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("enc")
			if err != nil {
				return err
			}
			_, _, err = tr.Get([]byte(fmt.Sprintf("ek/%08x", 0)))
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if db.p.PlainCacheEntries() == 0 {
			t.Fatal("expected View to warm plainCache")
		}
		regRoot := db.committed.Load().Root()
		flipAt(regRoot, 0)
		repRot, errRot := db.Scrub(context.Background())
		if !errors.Is(errRot, ErrCorrupt) || !errors.Is(errRot, ErrDigest) {
			t.Fatalf("encrypted Scrub over tampered warm registry root = %v, want ErrCorrupt+ErrDigest", errRot)
		}
		if len(repRot.Faults) != 1 || repRot.Faults[0].Page != uint64(regRoot) || repRot.Units != 1 {
			t.Fatalf("encrypted Scrub tampered root report = %+v, want 1 fault on %d and Units=1", repRot, regRoot)
		}
	})
}

func TestCompactAndDefragRollbackStateAndCountersOnFailure(t *testing.T) {
	flipByte := func(t *testing.T, path string, u node.UnitID, off int64) {
		t.Helper()
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		pos := int64(u)*4096 + off
		var b [1]byte
		if _, err := f.ReadAt(b[:], pos); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 0xFF
		if _, err := f.WriteAt(b[:], pos); err != nil {
			t.Fatal(err)
		}
	}

	openFaultDB := func(t *testing.T) (*DB, string, *faultVFS) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "fault.pando")
		osv, err := pager.CreateOSVFS(path)
		if err != nil {
			t.Fatal(err)
		}
		fv := &faultVFS{VFS: osv}
		db, err := openOrCreateWithVFS(path, Options{}, fv)
		if err != nil {
			_ = osv.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db, path, fv
	}

	t.Run("compactStep-mid-walk-and-commit-failures-zero-report-and-stats", func(t *testing.T) {
		db, path, fv := openFaultDB(t)
		val := bytes.Repeat([]byte("C"), 2800)
		// Create "00-spacer" first (low units), "b" second (middle units), and "a" third
		// (high tail units, while "a" < "b" lexicographically so relocateAll walks "a"
		// first and relocates Moved > 0 units into "00-spacer"'s freed low space before
		// hitting "b").
		for _, name := range []string{"00-spacer", "b", "a"} {
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.CreateTree(name, TreeConfig{})
				if err != nil {
					return err
				}
				for i := 0; i < 40; i++ {
					if err := tr.Put([]byte(fmt.Sprintf("k/%04d", i)), val); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree("00-spacer")
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			trB, err := tx.Tree("b")
			if err != nil {
				return err
			}
			return trB.Put([]byte("bump"), []byte("1"))
		}); err != nil {
			t.Fatal(err)
		}
		var bTail node.UnitID
		if err := db.View(func(tx *Tx) error {
			trB, err := tx.Tree("b")
			if err != nil {
				return err
			}
			bTail = trB.t.Root()
			return nil
		}); err != nil || bTail == 0 {
			t.Fatalf("locate bTail: id=%d err=%v", bTail, err)
		}

		// 1. Mid-walk ErrCorrupt on tree "b" after relocating pages of tree "a":
		// flip byte 0 (page type) so t.nodePage(bTail) rejects even with pageVerified set.
		flipByte(t, path, bTail, 0)
		rep, err := db.CompactStep(context.Background(), 128)
		flipByte(t, path, bTail, 0)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("CompactStep on corrupt tree b = %v, want ErrCorrupt", err)
		}
		if rep.Moved != 0 || rep.Done {
			t.Fatalf("failed CompactStep report = %+v, want Moved=0 Done=false", rep)
		}
		if got := db.Stats().RelocatedUnits; got != 0 {
			t.Fatalf("failed CompactStep incremented RelocatedUnits to %d, want 0", got)
		}

		// 2. Commit-time ErrNoSpace after the closure relocated pages cleanly.
		fv.failWrites.Store(true)
		repSpace, errSpace := db.CompactStep(context.Background(), 64)
		fv.failWrites.Store(false)
		if !errors.Is(errSpace, ErrNoSpace) {
			t.Fatalf("CompactStep under failWrites = %v, want ErrNoSpace", errSpace)
		}
		if repSpace.Moved != 0 || repSpace.Done {
			t.Fatalf("Commit-failed CompactStep report = %+v, want Moved=0 Done=false", repSpace)
		}
		if got := db.Stats().RelocatedUnits; got != 0 {
			t.Fatalf("Commit-failed CompactStep incremented RelocatedUnits to %d, want 0", got)
		}

		// Restored store compacts cleanly afterward.
		repOK, err := db.CompactStep(context.Background(), 64)
		if err != nil || repOK.Moved == 0 {
			t.Fatalf("CompactStep after restore = (%+v, %v), want Moved > 0", repOK, err)
		}
		if got := db.Stats().RelocatedUnits; got != uint64(repOK.Moved) {
			t.Fatalf("RelocatedUnits after clean CompactStep = %d, want %d", got, repOK.Moved)
		}
	})

	t.Run("defragStep-rolls-back-circuit-exclusions-and-counters-on-slice-and-commit-errors", func(t *testing.T) {
		db, path, fv := openFaultDB(t)
		val := bytes.Repeat([]byte("D"), 3000)
		if err := db.Update(context.Background(), func(tx *Tx) error {
			t1, err := tx.CreateTree("01-first", TreeConfig{})
			if err != nil {
				return err
			}
			if err := t1.Put([]byte("k"), []byte("v")); err != nil {
				return err
			}
			t2, err := tx.CreateTree("02-victim", TreeConfig{})
			if err != nil {
				return err
			}
			if err := t2.Put([]byte("k"), []byte("v")); err != nil {
				return err
			}
			trA, err := tx.CreateTree("a", TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 90; i++ {
				if err := trA.Put([]byte(fmt.Sprintf("k/%04d", i)), val); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// Delete 3 of every 4 entries in "a" to create 4-unit pack-worthy windows with 1 live page.
		if err := db.Update(context.Background(), func(tx *Tx) error {
			trA, err := tx.Tree("a")
			if err != nil {
				return err
			}
			for i := 0; i < 90; i++ {
				if i%4 != 0 {
					if _, err := trA.Delete([]byte(fmt.Sprintf("k/%04d", i))); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// Advance one commit so retired pages become eligible in DefragTargetsScratch.
		if err := db.Update(context.Background(), func(tx *Tx) error {
			t2, err := tx.Tree("02-victim")
			if err != nil {
				return err
			}
			return t2.Put([]byte("bump"), []byte("1"))
		}); err != nil {
			t.Fatal(err)
		}

		var bLeaf node.UnitID
		if err := db.View(func(tx *Tx) error {
			t2, err := tx.Tree("02-victim")
			if err != nil {
				return err
			}
			bLeaf = t2.t.Root()
			return nil
		}); err != nil || bLeaf == 0 {
			t.Fatalf("locate bLeaf: id=%d err=%v", bLeaf, err)
		}

		// 1. Circuit-opening failure: corrupt 02-victim type byte so slice 1 finishes "01-first"
		// (c.treeIdx: 0->1) and fails with ErrCorrupt on "02-victim". db.defrag and circuitExcl must roll back to nil/0!
		flipByte(t, path, bLeaf, 0)
		repFailOpen, err := db.DefragStep(context.Background(), 4)
		flipByte(t, path, bLeaf, 0)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("DefragStep opening failure = %v, want ErrCorrupt", err)
		}
		if repFailOpen.Windows != 0 || repFailOpen.Moved != 0 || len(repFailOpen.Chosen) != 0 || repFailOpen.CircuitDone {
			t.Fatalf("failed opening DefragStep report = %+v, want zero DefragReport", repFailOpen)
		}
		if db.defrag != nil || db.p.CircuitExclusionCount() != 0 {
			t.Fatalf("failed opening DefragStep leaked circuit state: defrag=%v excl=%d", db.defrag, db.p.CircuitExclusionCount())
		}
		if st := db.Stats(); st.RelocatedUnits != 0 || st.DefragPacked != 0 {
			t.Fatalf("failed opening DefragStep mutated stats: Relocated=%d Packed=%d", st.RelocatedUnits, st.DefragPacked)
		}

		// 2. Open a multi-slice circuit cleanly on "00-big" + "01-first" + "02-victim" + "a"
		// where "00-big" (~85 inline leaves > 64 visit budget) pauses mid-tree on slice 1,
		// then inject mid-circuit failure on slice 2 and verify exact cursor restoration.
		inlineVal := bytes.Repeat([]byte("I"), 500)
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr0, err := tx.CreateTree("00-big", TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 500; i++ {
				if err := tr0.Put([]byte(fmt.Sprintf("k/%04d", i)), inlineVal); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rep1, err := db.DefragStep(context.Background(), 4)
		if err != nil || rep1.Windows == 0 || rep1.CircuitDone || db.defrag == nil || db.defrag.treeIdx != 0 || len(db.defrag.resume) == 0 {
			t.Fatalf("slice 1 = (%+v, %v), defrag=%+v; want paused inside 00-big", rep1, err, db.defrag)
		}
		wantTreeIdx := db.defrag.treeIdx
		wantResume := append([]int(nil), db.defrag.resume...)
		wantSlices := db.defrag.slices
		wantExcl := db.p.CircuitExclusionCount()
		relocAfter1 := db.Stats().RelocatedUnits

		// Slice 2 finishes 00-big (treeIdx 0->1), finishes 01-first (1->2), and hits 02-victim!
		flipByte(t, path, bLeaf, 0)
		repMidFail, err := db.DefragStep(context.Background(), 4)
		flipByte(t, path, bLeaf, 0)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("mid-circuit DefragStep on corrupt b = %v, want ErrCorrupt", err)
		}
		if repMidFail.Moved != 0 || repMidFail.Packed != 0 || repMidFail.CircuitDone {
			t.Fatalf("failed mid-circuit report = %+v, want zeroed", repMidFail)
		}
		if db.defrag == nil || db.defrag.treeIdx != wantTreeIdx || !slices.Equal(db.defrag.resume, wantResume) || db.defrag.slices != wantSlices || db.defrag.completed {
			t.Fatalf("mid-circuit rollback mismatch: got %+v, want treeIdx=%d resume=%v slices=%d", db.defrag, wantTreeIdx, wantResume, wantSlices)
		}
		if got := db.p.CircuitExclusionCount(); got != wantExcl {
			t.Fatalf("CircuitExclusionCount after mid-circuit rollback = %d, want %d", got, wantExcl)
		}
		if got := db.Stats().RelocatedUnits; got != relocAfter1 {
			t.Fatalf("RelocatedUnits after mid-circuit rollback = %d, want %d", got, relocAfter1)
		}

		// 3. Commit-time ErrNoSpace on the circuit-completing slice: advance to
		// c.slices == maintCircuitSliceCap-1 so the next DefragStep force-completes
		// (setting c.completed=true, rep.Packed > 0, tx.reg().Touch()), then fail
		// Commit via fv.failWrites. Abort + restoreDefrag must roll back circuit,
		// defragRot, RelocatedUnits, and DefragPacked!
		db.defrag.slices = maintCircuitSliceCap - 1
		preIdx := db.defrag.treeIdx
		preResume := slices.Clone(db.defrag.resume)
		preSlices := db.defrag.slices
		preRot := db.defragRot
		prePacked := db.Stats().DefragPacked
		preReloc := db.Stats().RelocatedUnits

		fv.failWrites.Store(true)
		repCommitFail, cerr := db.DefragStep(context.Background(), 4)
		fv.failWrites.Store(false)
		if !errors.Is(cerr, ErrNoSpace) {
			t.Fatalf("Commit-failed DefragStep = %v, want ErrNoSpace", cerr)
		}
		if repCommitFail.Packed != 0 || repCommitFail.Moved != 0 || repCommitFail.CircuitDone {
			t.Fatalf("Commit-failed DefragStep report = %+v, want zeroed", repCommitFail)
		}
		if db.Stats().DefragPacked != prePacked || db.Stats().RelocatedUnits != preReloc {
			t.Fatalf("Commit-failed DefragStep leaked stats: Packed %d->%d Reloc %d->%d",
				prePacked, db.Stats().DefragPacked, preReloc, db.Stats().RelocatedUnits)
		}
		if db.defrag == nil || db.defrag.treeIdx != preIdx || !slices.Equal(db.defrag.resume, preResume) || db.defrag.slices != preSlices || db.defrag.completed || db.defragRot != preRot {
			t.Fatalf("Commit-failed DefragStep did not restore circuit/rot: %+v rot=%d (want idx=%d resume=%v slices=%d rot=%d)",
				db.defrag, db.defragRot, preIdx, preResume, preSlices, preRot)
		}

		// Now co-batch a completing DefragStep(4) followed by a cadenced defragStep(4, true, false)
		// behind stallCommitter: call 1 completes the circuit (c.completed=true, CircuitDone=true),
		// call 2 in the same batch hits db.defrag.completed, increments MaintSkips by 1 without
		// clearing circuitExcl before composeRPL, and runBatch tears down db.defrag and circuitExcl on commit.
		skipsBefore := db.Stats().MaintSkips
		relStall, stallDone := stallCommitter(db)
		type stepRes struct {
			rep DefragReport
			err error
		}
		res1Ch := make(chan stepRes, 1)
		res2Ch := make(chan stepRes, 1)
		go func() {
			r, e := db.DefragStep(context.Background(), 4)
			res1Ch <- stepRes{r, e}
		}()
		deadline := time.Now().Add(5 * time.Second)
		for len(db.writeq) < 1 {
			if time.Now().After(deadline) {
				relStall()
				<-stallDone
				t.Fatalf("timed out waiting for 1st co-batched DefragStep (writeq=%d)", len(db.writeq))
			}
			runtime.Gosched()
		}
		go func() {
			r, e := db.defragStep(context.Background(), 4, true, false)
			res2Ch <- stepRes{r, e}
		}()
		for len(db.writeq) < 2 {
			if time.Now().After(deadline) {
				relStall()
				<-stallDone
				t.Fatalf("timed out waiting for 2nd co-batched defragStep (writeq=%d)", len(db.writeq))
			}
			runtime.Gosched()
		}
		relStall()
		<-stallDone
		rA, rB := <-res1Ch, <-res2Ch
		if rA.err != nil || rB.err != nil {
			t.Fatalf("co-batched completing DefragStep errors: %v, %v", rA.err, rB.err)
		}
		doneRep, otherRep := rA.rep, rB.rep
		if !doneRep.CircuitDone || otherRep.CircuitDone || otherRep.Windows != 0 {
			t.Fatalf("co-batched DefragStep reports = (%+v, %+v), want CircuitDone on 1st and no-op skip on 2nd", doneRep, otherRep)
		}
		if got := db.Stats().MaintSkips; got != skipsBefore+1 {
			t.Fatalf("MaintSkips after co-batched cadenced skip = %d, want %d", got, skipsBefore+1)
		}
		if db.defrag != nil || db.p.CircuitExclusionCount() != 0 {
			t.Fatalf("completed circuit left defrag=%v excl=%d", db.defrag, db.p.CircuitExclusionCount())
		}
		if got := db.Stats().DefragPacked; got != prePacked+uint64(doneRep.Packed) {
			t.Fatalf("DefragPacked after completion = %d, want %d", got, prePacked+uint64(doneRep.Packed))
		}
		if rep, err := db.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
			t.Fatalf("Scrub after defrag rollback recovery: err=%v faults=%v", err, rep.Faults)
		}
	})

	t.Run("defragStep-corrupt-registry-leaf-aborts-instead-of-skipping-tree", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		defer db.Close()
		seedWideRegistry(t, db, 400)
		val := bytes.Repeat([]byte("R"), 3000)
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t000")
			if err != nil {
				return err
			}
			for i := 0; i < 60; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k/%04d", i)), val); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t000")
			if err != nil {
				return err
			}
			for i := 0; i < 60; i++ {
				if i%4 != 0 {
					if _, err := tr.Delete([]byte(fmt.Sprintf("k/%04d", i))); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t001")
			if err != nil {
				return err
			}
			return tr.Put([]byte("bump"), []byte("1"))
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t399")
			if err != nil {
				return err
			}
			inlineVal := bytes.Repeat([]byte("Z"), 500)
			for i := 0; i < 500; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("z/%04d", i)), inlineVal); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rep1, err := db.DefragStep(context.Background(), 4)
		if err != nil || rep1.Windows == 0 || rep1.CircuitDone {
			t.Fatalf("slice 1 on wide registry = (%+v, %v)", rep1, err)
		}
		// Drop "t001" (exercising ErrTreeNotFound skip) and clear db.cat so
		// subsequent tx.Tree calls must walk the registry leaves.
		if err := db.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree("t001")
		}); err != nil {
			t.Fatal(err)
		}
		db.cat.Store(nil)
		leaves := registryLeaves(t, db)
		if len(leaves) < 3 {
			t.Fatalf("expected >= 3 registry leaves, got %d", len(leaves))
		}
		// Corrupt byte 0 (page type) of the middle registry leaf (leaves[1]) so tx.Tree(name)
		// fails with ErrCorrupt during circuit traversal BEFORE reaching t399 on leaves[len-1].
		targetLeaf := leaves[1]
		flipByte(t, path, targetLeaf, 0)
		var regErr error
		for i := 0; i < 32; i++ {
			r, serr := db.DefragStep(context.Background(), 4)
			if serr != nil {
				regErr = serr
				break
			}
			if r.CircuitDone || (db.defrag != nil && db.defrag.treeIdx < len(db.defrag.names) && db.defrag.names[db.defrag.treeIdx] == "t399") {
				flipByte(t, path, targetLeaf, 0)
				t.Fatalf("DefragStep skipped corrupt middle registry leaf (done=%v, treeIdx=%d)", r.CircuitDone, db.defrag.treeIdx)
			}
		}
		flipByte(t, path, targetLeaf, 0)
		if !errors.Is(regErr, ErrCorrupt) {
			t.Fatalf("DefragStep over corrupt non-root registry leaf = %v, want ErrCorrupt", regErr)
		}
		if db.defrag == nil || db.defrag.treeIdx >= len(db.defrag.names) {
			t.Fatalf("expected circuit still positioned inside named trees after registry leaf error, got %+v", db.defrag)
		}
	})
}
