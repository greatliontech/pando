package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// seedMaint fills a db with several trees, extent-heavy values, and
// churn (deletes + range deletes) so the retired-page log carries real
// free space. The last tree is buffered with a sidecar chain, armed by
// scattered churn (clustered writes drain before spilling) — the
// maintenance walks must enumerate chain pages exactly like node
// pages, and a healthy sweep finding "leaks" on this tree is the walk
// missing the chain.
func seedMaint(t *testing.T, db *DB, trees, n int) map[string]map[string]string {
	t.Helper()
	oracle := map[string]map[string]string{}
	for ti := 0; ti < trees; ti++ {
		name := fmt.Sprintf("t%d", ti)
		chained := ti == trees-1
		oracle[name] = map[string]string{}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			cfg := TreeConfig{}
			if chained {
				cfg = TreeConfig{Branch: BranchBuffered, SidecarDepth: 3}
			}
			tr, err := tx.CreateTree(name, cfg)
			if err != nil {
				return err
			}
			for i := 0; i < n; i++ {
				k := fmt.Sprintf("k/%06d", i)
				v := fmt.Sprintf("v/%d/", i)
				if i%5 == 0 {
					v += string(make([]byte, 3000)) // extent values
				}
				if err := tr.Put([]byte(k), []byte(v)); err != nil {
					return err
				}
				oracle[name][k] = v
			}
			if chained {
				for i := 0; i < 6000; i++ {
					k := fmt.Sprintf("post/%016x", uint64(i)*0x9E3779B97F4A7C15)
					v := fmt.Sprintf("p%d", i)
					if err := tr.Put([]byte(k), []byte(v)); err != nil {
						return err
					}
					oracle[name][k] = v
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return oracle
}

func verifyOracle(db *DB, oracle map[string]map[string]string) error {
	return db.View(func(tx *Tx) error {
		for name, m := range oracle {
			tr, err := tx.Tree(name)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			for k, want := range m {
				v, ok, err := tr.Get([]byte(k))
				if err != nil || !ok || string(v) != want {
					return fmt.Errorf("%s/%s = %v,%v,%d", name, k, ok, err, len(v))
				}
			}
		}
		return nil
	})
}

func checkOracle(t *testing.T, db *DB, oracle map[string]map[string]string) {
	t.Helper()
	if err := verifyOracle(db, oracle); err != nil {
		t.Fatal(err)
	}
}

// TestSweepHealthyFindsNothing: on an intact database — churn,
// retirements, pinned reader mid-sweep included — the sweep reclaims
// ZERO pages. This is REQ-maint-sweep's safety half: nothing
// acquirable is ever swept.
func TestSweepHealthyFindsNothing(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	oracle := seedMaint(t, db, 3, 800)
	// Churn: deletes feed the RPL so listed/pooled accounting is live.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("k/000100"), []byte("k/000400"))
	}); err != nil {
		t.Fatal(err)
	}
	for k := range oracle["t0"] {
		if k >= "k/000100" && k < "k/000400" {
			delete(oracle["t0"], k)
		}
	}
	// A reader holds a pin while the sweep runs.
	pinHeld := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_ = db.View(func(tx *Tx) error {
			close(pinHeld)
			<-release
			return nil
		})
	}()
	<-pinHeld
	swept, err := db.SweepLeaked(context.Background())
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	if swept != 0 {
		t.Fatalf("healthy database swept %d pages", swept)
	}
	checkOracle(t, db, oracle)
}

// TestSweepReclaimsLeak: pages allocated and never referenced (the
// quarantine class) are exactly what the sweep re-enters — and they
// become reusable.
func TestSweepReclaimsLeak(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	oracle := seedMaint(t, db, 2, 500)
	const leak = 7
	if err := db.Update(context.Background(), func(tx *Tx) error {
		// Fabricate the leak: allocate pages and lose them (written,
		// unreferenced, unlisted — the quarantined-page shape).
		for i := 0; i < leak; i++ {
			_, b := tx.w.AllocFrames(1, 1)
			b[0] = 0x7F // arbitrary bytes; nothing will read them
		}
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		return tr.Put([]byte("anchor"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	oracle["t0"]["anchor"] = "v"
	swept, err := db.SweepLeaked(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if swept != leak {
		t.Fatalf("swept %d, want %d", swept, leak)
	}
	if got := db.Stats().SweptUnits; got != leak {
		t.Fatalf("SweptUnits %d, want %d", got, leak)
	}
	// A second sweep finds nothing: the first one's own commit is
	// clean and the reclaimed pages are accounted.
	swept2, err := db.SweepLeaked(context.Background())
	if err != nil || swept2 != 0 {
		t.Fatalf("second sweep: %d, %v", swept2, err)
	}
	checkOracle(t, db, oracle)
}

// TestScrubCleanAndCorrupt: a clean database scrubs fault-free over
// every reachable page and run; an on-disk bitflip in a reachable
// page surfaces as a fault without halting the engine.
func TestScrubCleanAndCorrupt(t *testing.T) {
	db, path := openTemp(t, Options{})
	oracle := seedMaint(t, db, 2, 600)
	// A segregated-leaf tree carries the corruption target: the
	// registry's own leaves are interleaved, so flipping segregated
	// pages can never corrupt the registry (whose failure would stop
	// tree enumeration instead of exercising collect-and-continue).
	// A sidecar-armed buffered tree rides along so the scrub walk
	// covers sidecar pages end to end.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("seg", TreeConfig{Leaf: LeafSegregated})
		if err != nil {
			return err
		}
		for i := 0; i < 400; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("s/%06d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
				return err
			}
		}
		side, err := tx.CreateTree("side", TreeConfig{Branch: BranchBuffered, SidecarDepth: 1})
		if err != nil {
			return err
		}
		for i := 0; i < 6000; i++ {
			if err := side.Put([]byte(fmt.Sprintf("post/%08x", i*2654435761)), []byte("sv")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rep, err := db.Scrub(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Faults) != 0 {
		t.Fatalf("clean scrub found %d faults: %v", len(rep.Faults), rep.Faults[0])
	}
	if rep.Units == 0 || rep.Runs == 0 {
		t.Fatalf("scrub covered %d units, %d runs — fixture exercises nothing", rep.Units, rep.Runs)
	}
	checkOracle(t, db, oracle)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Corrupt one reachable node page on disk: find a leaf by type.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a content byte in EVERY segregated-leaf page: stale copies
	// of retired leaves also carry the type byte, so corrupting just
	// the first hit can miss the reachable set entirely; flipping all
	// of them guarantees a reachable hit without touching the
	// (interleaved) registry.
	ps := 4096
	corrupted, runsCorrupted := 0, 0
	sidecarIDs := map[uint64]bool{}
	for off := 2 * ps; off+ps <= len(raw); off += ps {
		switch node.TypeOf(raw[off : off+ps]) {
		case (node.LeafSegregated{}).Type():
			raw[off+100] ^= 0xFF
			corrupted++
		case node.PageBufferSidecar:
			// Sidecar chain pages are first-class scrub coverage: a
			// walk that skips the chain would miss these faults, so
			// the corrupt half asserts at least one surfaces (stale
			// retired copies also carry the type byte and may not be
			// reachable — flipping all guarantees a reachable hit).
			raw[off+100] ^= 0xFF
			sidecarIDs[uint64(off/ps)] = true
		case node.PageOverflowHead:
			// Flip a CONTENT byte in the follower: the run digest,
			// not the head's page digest, must catch it.
			if off+2*ps <= len(raw) {
				raw[off+ps+50] ^= 0xFF
				runsCorrupted++
			}
		}
	}
	if corrupted == 0 || runsCorrupted == 0 || len(sidecarIDs) == 0 {
		t.Fatalf("fixture corrupted %d leaves, %d runs, %d sidecars — all three classes required", corrupted, runsCorrupted, len(sidecarIDs))
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rep2, err := db2.Scrub(context.Background())
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
		t.Fatalf("scrub over corrupted pages err = %v, want ErrCorrupt+ErrDigest", err)
	}
	pageFaults, runFaults, sidecarFaults := 0, 0, 0
	for _, f := range rep2.Faults {
		if f.Err != nil && strings.Contains(f.Err.Error(), "extent run") {
			runFaults++
		} else {
			pageFaults++
		}
		if sidecarIDs[f.Page] {
			sidecarFaults++
		}
	}
	if pageFaults == 0 || runFaults == 0 || sidecarFaults == 0 {
		t.Fatalf("scrub faults: %d page-class, %d run-class, %d sidecar — all classes required (of %d total)", pageFaults, runFaults, sidecarFaults, len(rep2.Faults))
	}
	if db2.Stats().ScrubFaults == 0 {
		t.Fatal("ScrubFaults counter did not move")
	}
}

// TestScrubCatchesOverflowHeadRot: an overflow run's head page carries
// a trailing page digest of its own, over its fields and reserved
// bytes (REQ-format-overflow-head); a read of the value trips it, and
// so must the scrub. A flip in the head's reserved bytes touches
// neither the content the run digest covers nor the fields the length
// cross-check reads, so only the head's digest can surface it; a flip
// in the type byte must surface as the digest fault too — the digest
// is checked before any field is trusted, on the read and on the
// scrub alike.
func TestScrubCatchesOverflowHeadRot(t *testing.T) {
	const bigs = 4
	big := func(k int) []byte { return bytes.Repeat([]byte{byte('a' + k)}, 32<<10) }
	for _, flip := range []struct {
		name string
		off  int
	}{{"reserved", 200}, {"type", 0}} {
		t.Run(flip.name, func(t *testing.T) {
			db, path := openTemp(t, Options{})
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.CreateTree("big", TreeConfig{})
				if err != nil {
					return err
				}
				for k := 0; k < bigs; k++ {
					if err := tr.Put([]byte(fmt.Sprintf("big/%d", k)), big(k)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			ps := 4096
			heads := map[uint64]bool{}
			for off := 2 * ps; off+ps <= len(raw); off += ps {
				if node.TypeOf(raw[off:off+ps]) == node.PageOverflowHead {
					raw[off+flip.off] ^= 0xFF
					heads[uint64(off/ps)] = true
				}
			}
			if len(heads) < bigs {
				t.Fatalf("fixture found %d overflow heads, want at least %d", len(heads), bigs)
			}
			if err := os.WriteFile(path, raw, 0o644); err != nil {
				t.Fatal(err)
			}
			db2, err := openOrCreate(path, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db2.Close()
			if err := db2.View(func(tx *Tx) error {
				tr, err := tx.Tree("big")
				if err != nil {
					return err
				}
				_, _, err = tr.Get([]byte("big/0"))
				return err
			}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
				t.Fatalf("a read through the rotten head answered %v, want the head's digest fault", err)
			}
			rep, err := db2.Scrub(context.Background())
			if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
				t.Fatalf("scrub over rotten overflow heads err = %v, want ErrCorrupt+ErrDigest", err)
			}
			headFaults := 0
			for _, f := range rep.Faults {
				if heads[f.Page] && errors.Is(f.Err, pager.ErrPageDigest) {
					headFaults++
				}
			}
			if headFaults != bigs {
				t.Fatalf("scrub reported %d head digest faults of %d rotten heads (faults %v)", headFaults, bigs, rep.Faults)
			}
		})
	}
}

// TestCompactShrinksFile: after churn frees the file's tail region,
// compaction steps relocate the surviving content down and the file
// physically shrinks — with every key intact and the database
// reopenable on the shrunk file.
func TestCompactShrinksFile(t *testing.T) {
	db, path := openTemp(t, Options{})
	oracle := seedMaint(t, db, 3, 1200)
	// Free the bulk: drop two of the three trees.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if err := tx.DropTree("t1"); err != nil {
			return err
		}
		return tx.DropTree("t2")
	}); err != nil {
		t.Fatal(err)
	}
	delete(oracle, "t1")
	delete(oracle, "t2")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	var released uint64
	for i := 0; i < 60; i++ {
		rep, err := db.CompactStep(context.Background(), 512)
		if err != nil {
			t.Fatal(err)
		}
		released = rep.Released
		if rep.Done && rep.Moved == 0 && i > 2 {
			break
		}
	}
	if released == 0 {
		t.Fatal("no pages released")
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("file did not shrink: %d -> %d (released %d)", before.Size(), after.Size(), released)
	}
	if got := db.Stats().RelocatedUnits; got == 0 {
		t.Fatal("no pages relocated")
	}
	checkOracle(t, db, oracle)
	// Conservation witness: compaction leaked nothing — a sweep over
	// the compacted state finds zero unaccounted pages (orphaned
	// relocation targets would surface exactly here).
	if swept, err := db.SweepLeaked(context.Background()); err != nil || swept != 0 {
		t.Fatalf("post-compaction sweep: %d leaked, %v", swept, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatalf("reopen on the shrunk file: %v", err)
	}
	defer db2.Close()
	checkOracle(t, db2, oracle)
	// Clean scrub on the compacted file: relocation preserved every
	// digest and reference.
	rep, err := db2.Scrub(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Faults) != 0 {
		t.Fatalf("post-compaction scrub: %d faults: %v", len(rep.Faults), rep.Faults[0])
	}
}

// TestMaintenanceLoop: the background loop sweeps a surfaced leak and
// runs compaction on its own cadence.
func TestMaintenanceLoop(t *testing.T) {
	db, _ := openTemp(t, Options{Maintenance: &MaintenanceOptions{
		Interval:      20 * time.Millisecond,
		CompactBudget: 128,
	}})
	defer db.Close()
	seedMaint(t, db, 1, 300)
	deadline := time.Now().Add(5 * time.Second)
	for db.Stats().RelocatedUnits == 0 && db.Stats().Batches < 200 {
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The loop ran (each tick's step attempts a batch; the seeded tree
	// gives the first full passes real relocation work to commit).
	if db.Stats().Batches < 3 {
		t.Fatalf("maintenance loop inactive: %d batches", db.Stats().Batches)
	}
}

// TestCompactConvergesInteriorFree: free space carved from the tree's
// INTERIOR (a range delete) still converges — relocation drains the
// tail into the freed space, log segments migrate low under
// address-ordered reuse instead of pinning the tail, and repeated
// steps shrink the frontier to near the live size.
func TestCompactConvergesInteriorFree(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	oracle := seedMaint(t, db, 1, 1200)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("k/000200"), []byte("k/000700"))
	}); err != nil {
		t.Fatal(err)
	}
	for k := range oracle["t0"] {
		if k >= "k/000200" && k < "k/000700" {
			delete(oracle["t0"], k)
		}
	}
	start := db.p.HighWater()
	for i := 0; i < 40; i++ {
		if _, err := db.CompactStep(context.Background(), 256); err != nil {
			t.Fatal(err)
		}
	}
	end := db.p.HighWater()
	if end > start*13/20 {
		t.Fatalf("frontier converged %d -> %d; interior-free compaction stalled", start, end)
	}
	checkOracle(t, db, oracle)
	rep, err := db.Scrub(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Faults) != 0 {
		t.Fatalf("post-compaction scrub: %v", rep.Faults[0])
	}
}

// TestSweepSharesBatch: a sweep co-batched with ordinary updates must
// account the batch's OWN work — pages sibling updates allocated
// (published by the very commit the sweep rides) and pages they
// retired (listed by it). Sweeping either class double-accounts and,
// once the floor passes, hands live pages to reuse.
func TestSweepSharesBatch(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	oracle := seedMaint(t, db, 1, 400)
	var swept int
	runCoBatched(t, db, []func() error{
		func() error { // co-batched writer: allocates AND retires in the batch ahead of SweepLeaked
			return db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				for i := 0; i < 200; i++ {
					k := fmt.Sprintf("mix/%06d", i)
					if err := tr.Put([]byte(k), []byte(fmt.Sprintf("mv/%d", i))); err != nil {
						return err
					}
					oracle["t0"][k] = fmt.Sprintf("mv/%d", i)
				}
				return nil
			})
		},
		func() error {
			var err error
			swept, err = db.SweepLeaked(context.Background())
			return err
		},
	})
	if swept != 0 {
		t.Fatalf("co-batched sweep reclaimed %d pages of the batch's own work", swept)
	}
	// Churn past the floor so a wrongly-listed live page would be
	// reused and the loss become visible, then verify everything.
	for r := 0; r < 5; r++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t0")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("churn/%d", r)), []byte("x"))
		}); err != nil {
			t.Fatal(err)
		}
	}
	checkOracle(t, db, oracle)
}

// TestCompactReleaseAnchored: in anchored sync the release rides the
// checkpoint — relocation steps plus a Checkpoint must lower the
// frontier and shrink the file, and anchored recovery reopens the
// shrunk file cleanly.
func TestCompactReleaseAnchored(t *testing.T) {
	db, path := openTemp(t, Options{Anchored: true})
	oracle := seedMaint(t, db, 3, 1200)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if err := tx.DropTree("t1"); err != nil {
			return err
		}
		return tx.DropTree("t2")
	}); err != nil {
		t.Fatal(err)
	}
	delete(oracle, "t1")
	delete(oracle, "t2")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		if _, err := db.CompactStep(context.Background(), 512); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().ReleasedUnits; got == 0 {
		t.Fatal("anchored sync released nothing")
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("file did not shrink: %d -> %d", before.Size(), after.Size())
	}
	checkOracle(t, db, oracle)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := openOrCreate(path, Options{Anchored: true})
	if err != nil {
		t.Fatalf("anchored reopen on the shrunk file: %v", err)
	}
	defer db2.Close()
	checkOracle(t, db2, oracle)
}

// TestScrubBesideWrites: the scrub reads only its pinned snapshot's
// mapping view, so it runs clean beside a live write path — no
// concurrent-map fatal, no false faults from in-flight batch state.
func TestScrubBesideWrites(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	seedMaint(t, db, 1, 500)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				return tr.Put([]byte(fmt.Sprintf("live/%06d", i)), []byte("w"))
			}); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for i := 0; i < 10; i++ {
		rep, err := db.Scrub(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(rep.Faults) != 0 {
			t.Fatalf("scrub beside writes reported %d faults: %v", len(rep.Faults), rep.Faults[0])
		}
	}
	close(stop)
	wg.Wait()
}

// TestSweepQuarantineCycle: a REAL quarantine event — an RPL segment
// corrupted on disk, truncating the chain at open — followed by the
// sweep that re-enters the leaked pages and resets the surfaced
// count; the reclaimed space is reusable and nothing live is touched.
func TestSweepQuarantineCycle(t *testing.T) {
	db, path := openTemp(t, Options{})
	oracle := seedMaint(t, db, 2, 600)
	// Churn so the retired-page log carries a real chain.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("k/000100"), []byte("k/000300"))
	}); err != nil {
		t.Fatal(err)
	}
	for k := range oracle["t0"] {
		if k >= "k/000100" && k < "k/000300" {
			delete(oracle["t0"], k)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	rotRPLSegments(t, path)
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatalf("open must survive RPL corruption: %v", err)
	}
	defer db2.Close()
	if db2.Stats().Quarantined == 0 {
		t.Fatal("corrupted chain surfaced no quarantine")
	}
	swept, err := db2.SweepLeaked(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if swept == 0 {
		t.Fatal("sweep reclaimed nothing from a quarantined chain")
	}
	if db2.Stats().Quarantined != 0 {
		t.Fatal("sweep did not reset the surfaced count")
	}
	if got := db2.Stats().SweptUnits; uint64(swept) != got {
		t.Fatalf("SweptUnits %d != swept %d", got, swept)
	}
	checkOracle(t, db2, oracle)
	// The reclaimed space is genuinely reusable: churn and verify.
	if err := db2.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		for i := 0; i < 300; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("re/%06d", i)), []byte("rv")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rep, err := db2.Scrub(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Faults) != 0 {
		t.Fatalf("post-sweep scrub: %v", rep.Faults[0])
	}
}

// TestCompactSkipReportsUnfinished: the loop cadence's skipped
// ticks verified nothing and must not claim completion — Done stays
// false on a skip, and the cadence's next full pass renders the real
// verdict. The skip's very occurrence also pins the release-feasibility
// probe: a probe answering "free" on a churn-pinned tail would never
// let the cadence engage. Cadence is loop-private (compactStep with
// cadenced=true); the public CompactStep never declines.
func TestCompactSkipReportsUnfinished(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	seedMaint(t, db, 1, 400)
	// Drive to convergence. The first skip proves the engine judged
	// itself idle (a full pass that produced no frontier release).
	sawSkip := false
	for i := 0; i < 400 && !sawSkip; i++ {
		before := db.stats.maintSkips.Load()
		rep, err := db.compactStep(context.Background(), 64, true, false)
		if err != nil {
			t.Fatal(err)
		}
		if db.stats.maintSkips.Load() > before {
			sawSkip = true
			if rep.Done {
				t.Fatal("skipped step claimed Done")
			}
			if rep.Moved != 0 {
				t.Fatalf("skipped step reported %d moved", rep.Moved)
			}
		}
	}
	if !sawSkip {
		t.Fatal("cadence never engaged: no step skipped after convergence")
	}
	// The cadence never wedges: within one full interval a real pass
	// runs (the %-cadence escape), and no skipped step ever claims
	// completion. (A converged-but-dense pass may honestly report
	// Done=false — relocation is space-starved — so only the skip
	// side of the verdict is asserted.)
	sawFull := false
	for i := 0; i < maintCompactPassEvery+1; i++ {
		before := db.stats.maintSkips.Load()
		rep, err := db.compactStep(context.Background(), 64, true, false)
		if err != nil {
			t.Fatal(err)
		}
		if db.stats.maintSkips.Load() > before {
			if rep.Done {
				t.Fatal("skipped step claimed Done")
			}
		} else {
			sawFull = true
		}
	}
	if !sawFull {
		t.Fatal("no full pass ran within the cadence interval")
	}
}

// TestCompactIdleWithoutRelease pins the loop cadence's objective:
// a tick that relocates pages but produces no frontier release is
// IDLE — the immediately following tick skips its candidate walk.
// Motion-as-progress instead runs another full walk there: the
// relocation treadmill (under steady churn the walk finds movable
// pages every tick and relocates without bound, a budget-sized
// commit injected per tick; the measured cost rides the 16b bench
// files and commit message). The public CompactStep is unconditional
// and takes no part in the cadence.
func TestCompactIdleWithoutRelease(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	seedMaint(t, db, 2, 1200)
	// Churn overwrites: retirements enter the log and reuse pools low
	// space, so a relocation attempt has somewhere to move pages to,
	// while both trees stay live (no droppable bulk, no releasable
	// tail).
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, name := range []string{"t0", "t1"} {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			for i := 0; i < 1200; i += 2 {
				k := fmt.Sprintf("k/%06d", i)
				if err := tr.Put([]byte(k), []byte("rewritten")); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// A tiny budget cannot clear the live tail, so the tick moves
	// pages and releases nothing — the treadmill's one-step shape.
	// The shape is deterministic (fixed seed, fixed geometry): its
	// absence is a broken net, not an environment to tolerate.
	// (Release checks use lifetime-counter deltas — CompactReport's
	// Released is lifetime, not per-step.)
	relBefore := db.Stats().ReleasedUnits
	rep, err := db.compactStep(context.Background(), 8, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Moved == 0 {
		t.Fatal("relocation found nothing to move — the treadmill shape this net guards was not constructed")
	}
	if db.Stats().ReleasedUnits != relBefore {
		t.Fatal("the step released — not the fruitless shape this net guards")
	}
	st := db.Stats()
	skipsBefore := st.MaintSkips

	// The discriminator is the IMMEDIATE next tick: objective-based
	// idleness marks the moved-but-releaseless step idle, so this
	// tick skips its candidate walk; motion-as-progress runs another
	// full walk here — the treadmill's second revolution. This is
	// loop tick 2 of a fresh DB (the public leg below consumes no
	// tick number), safely inside the maintCompactPassEvery window, so
	// the bootstrap pass cannot mask the verdict.
	if _, err := db.compactStep(context.Background(), 8, true, false); err != nil {
		t.Fatal(err)
	}
	st = db.Stats()
	if st.MaintSkips != skipsBefore+1 {
		t.Fatalf("the tick after a fruitless (moved=%d, released=0) step ran its walk: skips %d -> %d, want +1", rep.Moved, skipsBefore, st.MaintSkips)
	}

	// The PUBLIC primitive is unconditional (REQ-maint-compact's
	// MUST): with the cadence idle and mid-window — exactly where a
	// loop tick declines — an explicit CompactStep still runs its
	// full pass.
	skipsBeforePublic := st.MaintSkips
	if _, err := db.CompactStep(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaintSkips; got != skipsBeforePublic {
		t.Fatalf("explicit CompactStep declined its walk while the loop cadence was idle: skips %d -> %d", skipsBeforePublic, got)
	}

	// The restoration direction (M-tier mutant target): a tick that
	// DOES release must clear idle, so the next tick runs its walk
	// again. Dropping most of one tree makes tail space droppable;
	// drive private ticks until a release fires, then assert the
	// very next tick is not skipped.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return tx.DropTree("t1")
	}); err != nil {
		t.Fatal(err)
	}
	released := false
	relBase := db.Stats().ReleasedUnits
	for i := 0; i < 200 && !released; i++ {
		if _, err := db.compactStep(context.Background(), 256, true, false); err != nil {
			t.Fatal(err)
		}
		released = db.Stats().ReleasedUnits > relBase
	}
	if !released {
		t.Fatal("drop-fed compaction never released — restoration leg not exercised")
	}
	st = db.Stats()
	skipsAfterRelease := st.MaintSkips
	if _, err := db.compactStep(context.Background(), 256, true, false); err != nil {
		t.Fatal(err)
	}
	st = db.Stats()
	if st.MaintSkips != skipsAfterRelease {
		t.Fatal("the tick after a releasing step skipped its walk — release did not restore full cadence")
	}
}

// TestCadenceWindowUnshiftable pins the loop cadence's bootstrap
// guarantee against explicit-caller interference: the every-N full
// pass rides a loop-private tick counter, so an application
// compacting on its own schedule (public CompactStep interleaved
// 1:1 with loop ticks — the parity-pinning shape) cannot shift the
// window into a phase where idle loop ticks decline forever.
func TestCadenceWindowUnshiftable(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	seedMaint(t, db, 1, 400)
	// Reach idle: a fruitless cadenced tick under steady state.
	for i := 0; i < 2*maintCompactPassEvery; i++ {
		if _, err := db.compactStep(context.Background(), 64, true, false); err != nil {
			t.Fatal(err)
		}
	}
	if !db.stats.maintIdle.Load() {
		t.Fatal("cadence not idle after convergence — the net is broken, not the environment")
	}
	// The phase-forcing below assumes an even window: with 1:1
	// alternation over a SHARED counter, ticks pin to one parity, and
	// only an even modulus makes the odd parity starve. An odd window
	// would let the shared-counter mutant cycle through residues and
	// survive — the net would guard nothing.
	if maintCompactPassEvery%2 != 0 {
		t.Fatal("phase-forcing assumes an even maintCompactPassEvery — rework the alignment")
	}
	// Force the unlucky phase: with a shared counter and 1:1
	// alternation, ticks pin to one parity of the step numbers; odd
	// parity never satisfies %maintCompactPassEvery (even modulus). An
	// extra public call aligns the phase so a shared-counter cadence
	// would decline every tick — under the private tick counter the
	// alignment is inert.
	if db.stats.maintSteps.Load()%2 == 0 {
		if _, err := db.CompactStep(context.Background(), 64); err != nil {
			t.Fatal(err)
		}
	}
	// Interleave: public call, then loop tick, for a full window.
	skipsBefore := db.Stats().MaintSkips
	for i := 0; i < maintCompactPassEvery; i++ {
		if _, err := db.CompactStep(context.Background(), 64); err != nil {
			t.Fatal(err)
		}
		if _, err := db.compactStep(context.Background(), 64, true, false); err != nil {
			t.Fatal(err)
		}
	}
	if skips := db.Stats().MaintSkips - skipsBefore; skips >= maintCompactPassEvery {
		t.Fatalf("every loop tick in a full window declined (%d skips) — the bootstrap window was shifted by explicit calls", skips)
	}
}

// TestSweepSparesPinnedOlderState: pages reachable only from a
// pinned OLDER state — a tree dropped after the pin was taken — are
// acquirable, never leaked (REQ-maint-sweep's safety half over the
// pinned class): the sweep reclaims nothing while the pin lives, and
// the pinned view still serves the dropped tree's content after it.
func TestSweepSparesPinnedOlderState(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	oracle := seedMaint(t, db, 2, 400)
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error { return tx.DropTree("t0") }); err != nil {
		t.Fatal(err)
	}
	swept, err := db.SweepLeaked(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if swept != 0 {
		t.Fatalf("sweep reclaimed %d pages reachable from a pinned older state", swept)
	}
	if err := sn.View(func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		for k, want := range oracle["t0"] {
			v, ok, err := tr.Get([]byte(k))
			if err != nil || !ok || string(v) != want {
				return fmt.Errorf("pinned read of dropped tree: %s = %q,%v,%v want %q", k, v, ok, err, want)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	delete(oracle, "t0")
	checkOracle(t, db, oracle)
}

// registryLeaves lists the registry's leaf frames in walk order.
func registryLeaves(t *testing.T, db *DB) []node.UnitID {
	t.Helper()
	regLeaf, _ := tree.RegistryLayouts()
	var leaves []node.UnitID
	if err := db.View(func(tx *Tx) error {
		return tx.reg().Reach(func(id node.UnitID, _ int) {
			if node.TypeOf(tx.r.Run(id, 1)) == regLeaf.Type() {
				leaves = append(leaves, id)
			}
		}, func(node.UnitID, int) {})
	}); err != nil {
		t.Fatal(err)
	}
	return leaves
}

// seedWideRegistry creates enough one-entry trees that the registry
// spans several leaves under a branch root.
func seedWideRegistry(t *testing.T, db *DB, trees int) {
	t.Helper()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for i := 0; i < trees; i++ {
			tr, err := tx.CreateTree(fmt.Sprintf("t%03d", i), TreeConfig{})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte(fmt.Sprintf("v%03d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScrubRejectsARegistryLeafRottedAfterOpen pins the scrub's
// posture toward the registry: a registry leaf rotted after the open
// verified it — the verification cache would serve it as sound — is
// reported by the scrub as its own fault with its records unverified
// and none served, and the scrub continues over the leaves after it:
// a tree under a later leaf whose root rotted too has its fault
// surfaced. Three rots: inside the leaf's content (the frame is
// readable, its digest fails), in its header (a restart count a
// decoder would index past the page with — the scrub must not parse
// it) and on its type byte (the page is unreadable). A leaf rotted
// before the open refuses the open, which is the open's walk and
// stays so.
func TestScrubRejectsARegistryLeafRottedAfterOpen(t *testing.T) {
	const trees = 900
	regLeaf, _ := tree.RegistryLayouts()
	for _, arm := range []struct {
		name string
		off  int
	}{{"content", 1000}, {"header", 5}, {"type", 0}} {
		t.Run(arm.name, func(t *testing.T) {
			db, path := openTemp(t, Options{})
			defer db.Close()
			seedWideRegistry(t, db, trees)
			leaves := registryLeaves(t, db)
			if len(leaves) < 3 {
				t.Fatalf("fixture: the registry spans %d leaves, want at least 3", len(leaves))
			}
			rotten := leaves[1]
			// A tree under a later leaf: the first record of leaves[2];
			// and the rotten leaf's own record count, which the scrub
			// must leave out — every tree here is one leaf of one unit,
			// so the units verified are the registry's frames plus one
			// per tree served.
			var laterName string
			var laterRoot node.UnitID
			var underRotten, regFrames int
			if err := db.View(func(tx *Tx) error {
				cfg := tree.RegistryConfig(db.p.Checksums(), db.p.Encrypted())
				var kb []byte
				regLeaf.DecodeAll(&cfg, tx.r.Run(leaves[2], 1), &kb, func(k, v []byte, _ *node.KeyExtentRef, _ *node.ExtentRef) {
					if laterName != "" {
						return
					}
					rec, err := tree.DecodeRegRecord(v)
					if err != nil {
						t.Fatal(err)
					}
					laterName, laterRoot = string(k), rec.Root
				})
				regLeaf.DecodeAll(&cfg, tx.r.Run(rotten, 1), &kb, func([]byte, []byte, *node.KeyExtentRef, *node.ExtentRef) { underRotten++ })
				return tx.reg().Reach(func(_ node.UnitID, units int) { regFrames += units }, func(node.UnitID, int) {})
			}); err != nil {
				t.Fatal(err)
			}
			if underRotten == 0 {
				t.Fatal("fixture: the rotten leaf holds no record")
			}
			rotAt(t, path, rotten, arm.off, []byte{0xFF})
			rotAt(t, path, laterRoot, 512, []byte{0xFF, 0xFF, 0xFF, 0xFF})
			rep, err := db.Scrub(context.Background())
			if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
				t.Fatalf("scrub over rotten registry leaf err = %v, want ErrCorrupt+ErrDigest", err)
			}
			if arm.off == 0 && !errors.Is(err, ErrStructure) {
				t.Fatalf("scrub over mixed structure+digest faults err = %v, want both ErrStructure and ErrDigest", err)
			}
			byPage := map[uint64][]error{}
			for _, f := range rep.Faults {
				byPage[f.Page] = append(byPage[f.Page], f.Err)
			}
			if len(rep.Faults) != 2 || len(byPage[uint64(rotten)]) != 1 || len(byPage[uint64(laterRoot)]) != 1 {
				t.Fatalf("faults %v: want exactly the rotten leaf %d (its records unverified) and the later tree %q's root %d", rep.Faults, rotten, laterName, laterRoot)
			}
			if msg := byPage[uint64(rotten)][0].Error(); !strings.Contains(msg, "records unverified") || !strings.Contains(msg, "none served") {
				t.Fatalf("the rotten leaf's fault = %q, want its records reported unverified and unserved", msg)
			}
			if err := byPage[uint64(laterRoot)][0]; !errors.Is(err, pager.ErrPageDigest) || !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
				t.Fatalf("the later tree's root fault = %v, want the digest fault under the public verdict", err)
			}
			// The unreadable leaf's own unit is not verified (its frame
			// never reached the verdict); the readable one's is. No
			// tree here carries an extent run.
			want := regFrames + trees - underRotten
			if arm.off == 0 {
				want--
			}
			if rep.Units != want || rep.Runs != 0 {
				t.Fatalf("scrub verified %d units and %d runs, want %d and 0: the registry's frames plus one per tree outside the rotten leaf", rep.Units, rep.Runs, want)
			}
		})
	}
	t.Run("root", func(t *testing.T) {
		// The registry's root rejected: nothing is reachable, the pass
		// returns the fault and scrubs no tree through it.
		db, path := openTemp(t, Options{})
		defer db.Close()
		seedWideRegistry(t, db, trees)
		root := db.committed.Load().Root()
		rotAt(t, path, root, 700, []byte{0xFF, 0xFF})
		rep, err := db.Scrub(context.Background())
		if !errors.Is(err, tree.ErrRootRejected) || !errors.Is(err, pager.ErrPageDigest) {
			t.Fatalf("scrub over a rotted registry root = %v, want the root rejected with its digest fault", err)
		}
		if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(root) || rep.Units != 1 {
			t.Fatalf("faults %v, units %d: want the root's fault alone and no tree verified through it", rep.Faults, rep.Units)
		}
	})
	t.Run("before-open", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		seedWideRegistry(t, db, trees)
		leaves := registryLeaves(t, db)
		if len(leaves) < 3 {
			t.Fatalf("fixture: the registry spans %d leaves, want at least 3", len(leaves))
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		rotAt(t, path, leaves[1], 1000, []byte{0xFF})
		db2, err := openOrCreate(path, Options{})
		if err == nil {
			db2.Close()
			t.Fatal("the open accepted a registry whose leaf rotted while it was closed")
		}
	})
}

// TestSweepRefusesARegistryRottedAfterOpen pins the sweep's trust in
// the pages its marks derive from: a registry leaf rotted after the
// open verified it — one record's root redirected at another live
// tree's, or its header rotted so a decoder would index past the
// page — would leave the redirected tree's pages unmarked and the
// sweep would re-enter them into reclamation under committed data,
// or crash the marking. The marking must verify what it reads, cache
// notwithstanding, and a sweep that met a mismatch frees nothing and
// returns the fault.
func TestSweepRefusesARegistryRottedAfterOpen(t *testing.T) {
	const trees = 900
	regLeaf, _ := tree.RegistryLayouts()
	for _, arm := range []string{"redirected", "header"} {
		t.Run(arm, func(t *testing.T) {
			db, path := openTemp(t, Options{})
			defer db.Close()
			seedWideRegistry(t, db, trees)
			leaves := registryLeaves(t, db)
			if len(leaves) < 3 {
				t.Fatalf("fixture: the registry spans %d leaves, want at least 3", len(leaves))
			}
			leaf := leaves[1]
			// The first record of the second registry leaf, its root sent
			// to the second record's tree: the rot a stale verification
			// cache hides from a reader.
			var victim string
			var patchOff int
			var patch []byte
			if err := db.View(func(tx *Tx) error {
				page := tx.r.Run(leaf, 1)
				cfg := tree.RegistryConfig(db.p.Checksums(), db.p.Encrypted())
				var kb []byte
				var recs []tree.RegRecord
				var raws [][]byte
				var names []string
				regLeaf.DecodeAll(&cfg, page, &kb, func(k, v []byte, _ *node.KeyExtentRef, _ *node.ExtentRef) {
					rec, err := tree.DecodeRegRecord(v)
					if err != nil {
						t.Fatal(err)
					}
					recs, raws, names = append(recs, rec), append(raws, v), append(names, string(k))
				})
				if len(recs) < 2 {
					t.Fatal("fixture: the leaf holds fewer than two records")
				}
				victim = names[0]
				redirected := recs[0]
				redirected.Root = recs[1].Root
				patch = tree.EncodeRegRecord(redirected)
				patchOff = bytes.Index(page, raws[0])
				if patchOff < 0 || len(patch) != len(raws[0]) {
					t.Fatalf("fixture: record not located in its page (%d, %d vs %d)", patchOff, len(patch), len(raws[0]))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if arm == "header" {
				patchOff, patch = 5, []byte{0xFF}
			}
			rotAt(t, path, leaf, patchOff, patch)
			swept, err := db.SweepLeaked(context.Background())
			if err == nil {
				t.Fatalf("a sweep over a rotted registry completed and re-entered %d units", swept)
			}
			if !errors.Is(err, pager.ErrPageDigest) || !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
				t.Fatalf("sweep over a rotted registry = %v, want the digest fault under the public verdict", err)
			}
			if swept != 0 {
				t.Fatalf("the refused sweep re-entered %d units", swept)
			}
			if st := db.Stats(); st.SweptUnits != 0 {
				t.Fatalf("the refused sweep counted %d swept units", st.SweptUnits)
			}
			// The redirected record's own tree is untouched: nothing of
			// it was re-entered (its record is what rotted, not its
			// pages). Not for the header arm: resolving a name through
			// a leaf whose header rotted is the reader's own exposure
			// to rot after verification, outside the sweep's contract.
			if arm == "header" {
				return
			}
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree(victim)
				if err != nil {
					return err
				}
				_, _, err = tr.Get([]byte("k"))
				return err
			}); err != nil {
				t.Fatalf("the redirected tree after the refused sweep: %v", err)
			}
		})
	}
}

// TestSweepRefusesATreeBranchRottedAfterOpen is the sweep's other
// structural input: a tree's branch page rotted after the open — its
// children pointers no longer trusted — ends the marking with the
// fault, and the sweep re-enters nothing.
func TestSweepRefusesATreeBranchRottedAfterOpen(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 2000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var root node.UnitID
	if err := db.View(func(tx *Tx) error {
		raw, ok, err := tx.reg().Get([]byte("t"))
		if err != nil || !ok {
			return fmt.Errorf("registry read: %v %v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		root = rec.Root
		if node.TypeOf(tx.r.Run(root, 1)) != node.PageBranchPlain {
			t.Fatal("fixture: the tree's root is not a branch")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rotAt(t, path, root, 700, []byte{0xFF, 0xFF})
	swept, err := db.SweepLeaked(context.Background())
	if !errors.Is(err, pager.ErrPageDigest) || swept != 0 {
		t.Fatalf("sweep over a rotted branch = %d, %v; want nothing re-entered and the digest fault", swept, err)
	}
}

// TestScrubRejectsAnInteriorBranchRottedAfterOpen pins the verdict on
// a branch below the root: a tree deep enough that the root's
// children are branches, one of them rotted after the open — its
// header, so a decoder would index past it — is one fault, nothing
// under it is reached, the frames outside its subtree are verified,
// and the sweep refuses on it.
func TestScrubRejectsAnInteriorBranchRottedAfterOpen(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 120000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var interior node.UnitID
	var treeFrames, subtreeFrames, regFrames int
	if err := db.View(func(tx *Tx) error {
		if err := tx.reg().Reach(func(_ node.UnitID, units int) { regFrames += units }, func(node.UnitID, int) {}); err != nil {
			return err
		}
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		root := tr.t.Root()
		if err := tr.t.Reach(func(id node.UnitID, units int) {
			treeFrames += units
			if interior == 0 && id != root && node.TypeOf(tx.r.Run(id, 1)) == node.PageBranchPlain {
				interior = id
			}
		}, func(node.UnitID, int) {}); err != nil {
			return err
		}
		if interior == 0 {
			t.Fatal("fixture: the tree has no branch below its root")
		}
		var sub tree.Tree
		sub.ResetReader(db.nodeConfig(tr.ent.rec), tr.ent.leaf.impl, tr.ent.branch.impl, interior, tx.r)
		return sub.Reach(func(_ node.UnitID, units int) { subtreeFrames += units }, func(node.UnitID, int) {})
	}); err != nil {
		t.Fatal(err)
	}
	rotAt(t, path, interior, 5, []byte{0xFF})
	rep, err := db.Scrub(context.Background())
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
		t.Fatalf("scrub over rotten interior branch err = %v, want ErrCorrupt+ErrDigest", err)
	}
	if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(interior) || !errors.Is(rep.Faults[0].Err, pager.ErrPageDigest) {
		t.Fatalf("faults %v: want exactly the rotten branch %d's digest fault", rep.Faults, interior)
	}
	// The rotten branch's own frame is counted (it reached the
	// verdict); nothing under it is.
	if want := regFrames + treeFrames - (subtreeFrames - 1); rep.Units != want {
		t.Fatalf("scrub verified %d units, want %d: every frame outside the rotten branch's subtree", rep.Units, want)
	}
	swept, err := db.SweepLeaked(context.Background())
	if !errors.Is(err, pager.ErrPageDigest) || swept != 0 {
		t.Fatalf("sweep over a rotted interior branch = %d, %v; want nothing re-entered and the digest fault", swept, err)
	}
}

// TestScrubRejectsASidecarRottedAfterOpen pins the verdict on a
// buffered branch's sidecar chain: the chain's head rotted after the
// open — its link, so the verdict rejects it, or its type byte, so it
// cannot be read — is one fault, the chain ends there with the pages
// behind it unreached, and the branch's children are still verified;
// a link read from the rejected bytes would send the walk to a
// garbage page and leave the subtree unverified.
func TestScrubRejectsASidecarRottedAfterOpen(t *testing.T) {
	for _, arm := range []struct {
		name string
		off  int
	}{{"link", 12}, {"type", 0}} {
		t.Run(arm.name, func(t *testing.T) {
			db, path := openTemp(t, Options{})
			defer db.Close()
			seedMaint(t, db, 1, 800) // one buffered tree with an armed sidecar chain
			// The head of the longest chain, and the pages behind it.
			var head node.UnitID
			var behind, total int
			if err := db.View(func(tx *Tx) error {
				if err := tx.reg().Reach(func(_ node.UnitID, units int) { total += units }, func(node.UnitID, int) {}); err != nil {
					return err
				}
				tr, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				chained := map[node.UnitID]bool{}
				return tr.t.Reach(func(id node.UnitID, units int) {
					total += units
					if chained[id] || node.TypeOf(tx.r.Run(id, 1)) != node.PageBufferSidecar {
						return
					}
					n := 0
					for next := node.SidecarNext(tx.r.Run(id, 1)); next != 0; next = node.SidecarNext(tx.r.Run(next, 1)) {
						chained[next] = true
						n++
					}
					if head == 0 || n > behind {
						head, behind = id, n
					}
				}, func(node.UnitID, int) {})
			}); err != nil {
				t.Fatal(err)
			}
			if head == 0 || behind == 0 {
				t.Fatalf("fixture: no sidecar chain of two or more pages (head %d, behind %d)", head, behind)
			}
			rotAt(t, path, head, arm.off, bytes.Repeat([]byte{0xFF}, 8))
			rep, err := db.Scrub(context.Background())
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("scrub over rotten sidecar err = %v, want ErrCorrupt", err)
			}
			if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(head) {
				t.Fatalf("faults %v: want exactly the rotten chain head %d's", rep.Faults, head)
			}
			// The rejected head is counted (it reached the verdict); the
			// unreadable one is not; the pages behind are unreached and
			// the branch's children verified either way.
			want := total - behind
			if arm.off == 0 {
				want--
			} else if !errors.Is(rep.Faults[0].Err, pager.ErrPageDigest) {
				t.Fatalf("the rejected head's fault = %v, want the digest fault", rep.Faults[0].Err)
			}
			if rep.Units != want {
				t.Fatalf("scrub verified %d units, want %d: the chain ends at the rotten head, the branch's children are still walked", rep.Units, want)
			}
		})
	}
}

// rotRPLSegments flips a byte in every retired-page-log segment page
// of the closed store, so the next open truncates the log and
// surfaces a quarantine.
func rotRPLSegments(t *testing.T, path string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	segs := 0
	for off := 2 * 4096; off+4096 <= len(raw); off += 4096 {
		if raw[off] == pager.PageRPLSegment {
			raw[off+40] ^= 0xFF
			segs++
		}
	}
	if segs == 0 {
		t.Fatal("no RPL segment page found to corrupt")
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestLoopCountsFailuresAndRetriesARefusedSweepAtCadence pins the
// loop's failure accounting (REQ-maint-loop-failure): a sweep the
// quarantine count calls for, refused on a corruption verdict — the
// registry's root rotted after the open — counts one failure and
// re-enters nothing; the ticks that follow skip it until the
// bootstrap cadence comes round, when it is tried again (and fails
// again, the rot standing); a scrub the loop runs over the same rot
// counts its own failure.
func TestLoopCountsFailuresAndRetriesARefusedSweepAtCadence(t *testing.T) {
	db, path := openTemp(t, Options{})
	seedMaint(t, db, 2, 600)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("k/000100"), []byte("k/000300"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	rotRPLSegments(t, path)
	db2, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatalf("open must survive RPL corruption: %v", err)
	}
	defer db2.Close()
	if db2.Stats().Quarantined == 0 {
		t.Fatal("fixture: the truncated log surfaced no quarantine")
	}
	// The registry's root rotted under the open: the sweep's marking
	// refuses on it.
	rotAt(t, path, db2.committed.Load().Root(), 700, []byte{0xFF, 0xFF})
	opt := MaintenanceOptions{Interval: time.Hour, CompactBudget: -1}
	db2.startMaintenance(opt)
	defer db2.stopMaintenance()
	for n := 1; n < 1+maintDrainEvery; n++ {
		db2.maintTick(opt, n)
	}
	st := db2.Stats()
	if st.MaintErrors != 1 {
		t.Fatalf("%d ticks over a refused sweep counted %d failures, want 1: the refusal is retried only at the bootstrap cadence", maintDrainEvery, st.MaintErrors)
	}
	db2.maintTick(opt, 1+maintDrainEvery)
	if st := db2.Stats(); st.MaintErrors != 2 {
		t.Fatalf("the cadence tick counted %d failures in all, want 2: the refused sweep is retried there", st.MaintErrors)
	}
	if st := db2.Stats(); st.SweptUnits != 0 || st.Quarantined == 0 {
		t.Fatalf("the refused sweeps re-entered %d units and left quarantine %d", st.SweptUnits, st.Quarantined)
	}
	scrubbing := MaintenanceOptions{Interval: time.Hour, CompactBudget: -1, ScrubEvery: 1}
	db2.maintTick(scrubbing, 2+maintDrainEvery)
	if st := db2.Stats(); st.MaintErrors != 3 {
		t.Fatalf("a scrub over the rotten root counted %d failures in all, want 3", st.MaintErrors)
	}
}

// TestLoopCountsCompactionAndDefragFailures pins the loop's failure
// accounting for the two steps that ride the write path: under the
// fault latch (a failed barrier, until reopen) a tick's compaction
// and defrag steps are refused at admission, and each refusal counts
// — two for the base pair with no acceleration armed.
func TestLoopCountsCompactionAndDefragFailures(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	osv, err := pager.CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := openOrCreateWithVFS(path, Options{Anchored: true}, fv)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	fv.failSync.Store(true)
	if err := db.Checkpoint(context.Background()); !errors.Is(err, ErrFaulted) {
		t.Fatalf("checkpoint under the fault = %v, want ErrFaulted", err)
	}
	fv.failSync.Store(false)
	opt := MaintenanceOptions{Interval: time.Hour, CompactBudget: 1}
	db.startMaintenance(opt)
	defer db.stopMaintenance()
	db.sched.accelQuota = 0
	db.maintTick(opt, 1)
	if st := db.Stats(); st.MaintErrors != 2 {
		t.Fatalf("a tick under the fault latch counted %d failures, want 2: the compaction and the defrag step each refused", st.MaintErrors)
	}
}

// TestLoopRetriesARefusedCompactionAtCadence pins the loop's failure
// accounting for a compaction step refused on a corruption verdict
// (REQ-maint-loop-failure): a frame the relocation judges rotten
// refuses the step, which counts one failure; the ticks that follow
// hold off the refused step alone — the defragmentation step keeps
// its schedule — until the bootstrap cadence comes round, when it is
// tried again (and refused again, the rot standing).
func TestLoopRetriesARefusedCompactionAtCadence(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	branchRoot(t, db, "b", 3000)
	root := branchRoot(t, db, "a", 3000)
	rotAt(t, path, node.UnitID(root), 200, []byte{0xFF, 0xFF})
	opt := MaintenanceOptions{Interval: time.Hour, CompactBudget: 64}
	db.startMaintenance(opt)
	defer db.stopMaintenance()
	db.maintTick(opt, 1)
	steps := db.Stats().MaintSteps
	for n := 2; n < 1+maintDrainEvery; n++ {
		db.maintTick(opt, n)
		// The defragmentation step keeps its schedule: only the
		// refused step is held off.
		if st := db.Stats(); st.MaintSteps <= steps {
			t.Fatalf("tick %d ran no step: the refusal held off the whole pair, not the refused step", n)
		}
		steps = db.Stats().MaintSteps
	}
	if st := db.Stats(); st.MaintErrors != 1 {
		t.Fatalf("%d ticks over a refused compaction counted %d failures, want 1: the refusal is retried only at the bootstrap cadence", maintDrainEvery, st.MaintErrors)
	}
	db.maintTick(opt, 1+maintDrainEvery)
	if st := db.Stats(); st.MaintErrors != 2 {
		t.Fatalf("the cadence tick counted %d failures in all, want 2: the refused compaction is retried there", st.MaintErrors)
	}
}

// TestSweepRefusesAStructurallyRottenRoot pins the sweep's refusal
// where a tree's root refuses to parse while its bytes verify (a
// checksum-free store, the root's entry count impossible): the sweep
// ends with the fault and re-enters nothing — every unit the tree
// reached before the rot, root and leaves, is untouched by the reuse
// that follows — and the tree reads as corrupt rather than vanishing.
func TestSweepRefusesAStructurallyRottenRoot(t *testing.T) {
	db, path := openTemp(t, Options{NoChecksums: true})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, name := range []string{"sound", "rotten"} {
			tr, err := tx.CreateTree(name, TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 40; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("%s-%03d", name, i)), bytes.Repeat([]byte{byte(i)}, 300)); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The tree's footprint before the rot: its root and every unit
	// its frames and runs cover — what a sweep that swallowed the
	// fault would re-enter.
	var root node.UnitID
	var footprint []node.UnitID
	if err := db.View(func(tx *Tx) error {
		raw, ok, err := tx.reg().Get([]byte("rotten"))
		if err != nil || !ok {
			return fmt.Errorf("registry read: %v %v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		root = rec.Root
		tr, err := tx.Tree("rotten")
		if err != nil {
			return err
		}
		add := func(first node.UnitID, units int) error {
			for i := 0; i < units; i++ {
				footprint = append(footprint, first+node.UnitID(i))
			}
			return nil
		}
		return tr.t.ReachDedupContext(nil, add, add, nil, nil, nil)
	}); err != nil {
		t.Fatal(err)
	}
	if len(footprint) < 3 {
		t.Fatalf("fixture: the tree covers %d units, want a root and leaves", len(footprint))
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	off := int64(root) * 4096
	raw[off+2], raw[off+3] = 0xff, 0xff // an entry count no page can hold
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	before := map[node.UnitID][]byte{}
	for _, id := range footprint {
		before[id] = bytes.Clone(raw[int64(id)*4096 : int64(id+1)*4096])
	}
	db2, err := openOrCreate(path, Options{NoChecksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	readRotten := func() error {
		return db2.View(func(tx *Tx) error {
			tr, err := tx.Tree("rotten")
			if err != nil {
				return err
			}
			_, _, err = tr.Get([]byte("rotten-000"))
			return err
		})
	}
	if err := readRotten(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("fixture: the rotten root reads %v, want ErrCorrupt", err)
	}
	if swept, err := db2.SweepLeaked(context.Background()); !errors.Is(err, ErrCorrupt) || swept != 0 {
		t.Fatalf("the sweep over a tree whose root refuses to parse = %d, %v; want ErrCorrupt and nothing re-entered", swept, err)
	}
	// Reuse after the refused sweep: no allocation lands on any unit
	// the tree reached.
	for i := 0; i < 20; i++ {
		if err := db2.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("sound")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("more-%03d", i)), bytes.Repeat([]byte{0x5a}, 3000))
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range footprint {
		if !bytes.Equal(db2.p.Run(id, 1), before[id]) {
			t.Fatalf("unit %d of the rotten tree was reclaimed and rewritten", id)
		}
	}
	if err := readRotten(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("after the sweep the rotten tree reads %v, want ErrCorrupt", err)
	}
}

func TestCompactAndDefragFollowUpCheckpointPolicyAndPrecedence(t *testing.T) {
	// 1. Single-process every-commit mode skips redundant follow-up Checkpoint:
	// CompactStep and DefragStep advance commit Seq by at most 1 (the Update itself).
	t.Run("every-commit-skips-noop-checkpoint", func(t *testing.T) {
		db, _ := openTemp(t, Options{})
		defer db.Close()
		seedMaint(t, db, 1, 250)

		var seqBefore uint64
		_ = db.View(func(tx *Tx) error { seqBefore = tx.Seq(); return nil })
		if _, err := db.CompactStep(context.Background(), 8); err != nil {
			t.Fatal(err)
		}
		var seqAfterCompact uint64
		_ = db.View(func(tx *Tx) error { seqAfterCompact = tx.Seq(); return nil })
		if seqAfterCompact-seqBefore > 1 {
			t.Fatalf("every-commit CompactStep advanced Seq by %d (%d -> %d), want <= 1",
				seqAfterCompact-seqBefore, seqBefore, seqAfterCompact)
		}

		if _, err := db.DefragStep(context.Background(), 8); err != nil {
			t.Fatal(err)
		}
		var seqAfterDefrag uint64
		_ = db.View(func(tx *Tx) error { seqAfterDefrag = tx.Seq(); return nil })
		if seqAfterDefrag-seqAfterCompact > 1 {
			t.Fatalf("every-commit DefragStep advanced Seq by %d (%d -> %d), want <= 1",
				seqAfterDefrag-seqAfterCompact, seqAfterCompact, seqAfterDefrag)
		}
	})

	// 2. Anchored mode runs follow-up Checkpoint even when ReleaseOwed is false
	// (e.g. DefragStep), making unanchored prior writes durable on disk immediately
	// without relying on Close's final checkpoint.
	t.Run("anchored-runs-followup-checkpoint", func(t *testing.T) {
		db, path := openTemp(t, Options{Anchored: true})
		defer db.Close()
		oracle := seedMaint(t, db, 1, 250)
		if err := db.Checkpoint(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t0")
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("anchored-k"), bytes.Repeat([]byte{'A'}, 200)); err != nil {
				return err
			}
			oracle["t0"]["anchored-k"] = strings.Repeat("A", 200)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.DefragStep(context.Background(), 16); err != nil {
			t.Fatal(err)
		}
		// Copy raw on-disk bytes BEFORE db.Close() (simulating power loss right after DefragStep).
		crashSnap, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		crashPath := filepath.Join(t.TempDir(), "crash.pando")
		if err := os.WriteFile(crashPath, crashSnap, 0o644); err != nil {
			t.Fatal(err)
		}
		dbCrash, err := openOrCreate(crashPath, Options{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer dbCrash.Close()
		checkOracle(t, dbCrash, oracle)
	})

	// 3. Context cancellation occurring inside maintCompactHook (before followUpCheckpoint)
	// returns context.Canceled even when follow-up Checkpoint is skipped, while ErrClosed wins.
	t.Run("followup-context-and-closed-precedence", func(t *testing.T) {
		db, _ := openTemp(t, Options{})
		defer db.Close()
		seedMaint(t, db, 1, 100)

		ctx, cancel := context.WithCancel(context.Background())
		hook := func() { cancel() }
		db.maintCompactHook.Store(&hook)
		_, err := db.CompactStep(ctx, 4)
		db.maintCompactHook.Store(nil)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CompactStep with mid-step cancel = %v, want context.Canceled", err)
		}

		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := db.CompactStep(ctx, 4); !errors.Is(err, ErrClosed) {
			t.Fatalf("CompactStep on closed DB with canceled ctx = %v, want ErrClosed", err)
		}
	})
}

func TestSweepLeakedMultiSnapshotDeduplicationAndCorruptPages(t *testing.T) {
	db, path := openTemp(t, Options{Anchored: true})
	// Create two trees with distinct strategies so both regSeen/seenRecords and
	// per-strategy treeSeen deduplication are exercised across multiple snapshots.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		t1, err := tx.CreateTree("seg", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
		if err != nil {
			return err
		}
		t2, err := tx.CreateTree("buf", TreeConfig{Leaf: LeafInterleaved, Branch: BranchBuffered, SidecarDepth: 2})
		if err != nil {
			return err
		}
		val := bytes.Repeat([]byte{'S'}, 180)
		for i := 0; i < 400; i++ {
			k := fmt.Appendf(nil, "k/%06d", i)
			if err := t1.Put(k, val); err != nil {
				return err
			}
			if err := t2.Put(k, val); err != nil {
				return err
			}
		}
		// Create a third tree and DropTreeLenient it later to produce genuine leaked units!
		tDrop, err := tx.CreateTree("dropme", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 120; i++ {
			if err := tDrop.Put(fmt.Appendf(nil, "d/%06d", i), bytes.Repeat([]byte{'D'}, 600)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Drop "dropme" into the RPL, checkpoint, close, and rot the RPL segment on disk
	// so reopening quarantines dropme's units as genuine leaked space, then pin multiple
	// live snapshots sharing ~98% of "seg" and "buf" COW pages before running SweepLeaked.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return tx.DropTree("dropme")
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	rotRPLSegments(t, path)
	db, err := openOrCreate(path, Options{Anchored: true})
	if err != nil {
		t.Fatal(err)
	}

	snap2, err := db.Snapshot()
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		t1, err := tx.Tree("seg")
		if err != nil {
			return err
		}
		return t1.Put([]byte("k/000001"), bytes.Repeat([]byte{'U'}, 180))
	}); err != nil {
		snap2.Close()
		db.Close()
		t.Fatal(err)
	}
	snap3, err := db.Snapshot()
	if err != nil {
		snap2.Close()
		db.Close()
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		t2, err := tx.Tree("buf")
		if err != nil {
			return err
		}
		return t2.Put([]byte("k/000002"), bytes.Repeat([]byte{'V'}, 180))
	}); err != nil {
		snap2.Close()
		snap3.Close()
		db.Close()
		t.Fatal(err)
	}

	// Positive control: 4 acquirable states (current, anchor, snap2, snap3) -> distinct > 1!
	// SweepLeaked deduplicates shared registry/tree subtrees while reclaiming dropme's leaked units
	// and preserving every pinned snapshot page!
	swept, err := db.SweepLeaked(context.Background())
	if err != nil || swept < 10 {
		snap2.Close()
		snap3.Close()
		db.Close()
		t.Fatalf("multi-snapshot SweepLeaked = (%d, %v), want (>=10, nil)", swept, err)
	}
	// Second immediate SweepLeaked must find 0 remaining leaks, and Scrub must find 0 faults.
	if swept2, err := db.SweepLeaked(context.Background()); err != nil || swept2 != 0 {
		snap2.Close()
		snap3.Close()
		t.Fatalf("second SweepLeaked = (%d, %v), want (0, nil)", swept2, err)
	}
	for idx, sn := range []*Snapshot{snap2, snap3} {
		if err := sn.View(func(tx *Tx) error {
			tr, err := tx.Tree("seg")
			if err != nil {
				return err
			}
			v, ok, err := tr.Get([]byte("k/000200"))
			if err != nil || !ok || len(v) != 180 {
				return fmt.Errorf("snap%d Get: len=%d ok=%v err=%v", idx+2, len(v), ok, err)
			}
			return nil
		}); err != nil {
			snap2.Close()
			snap3.Close()
			t.Fatal(err)
		}
	}
	snap2.Close()
	snap3.Close()
	assertScrubClean(t, db)

	// Negative control: corrupt a shared user-tree root frame on disk while
	// multiple acquirable states exist (anchor + newer unanchored commit) ->
	// verify multi-state SweepLeaked detects the digest fault with ErrCorrupt + ErrDigest
	// and reclaims 0 units!
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	var targetRoot node.UnitID
	if err := db.View(func(tx *Tx) error {
		rawRec, ok, err := tx.reg().Get([]byte("seg"))
		if err != nil || !ok {
			return fmt.Errorf("registry get seg: ok=%v err=%v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(rawRec)
		if err != nil {
			return err
		}
		targetRoot = rec.Root
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Flip 1 payload byte inside targetRoot's 4 KiB frame (digest mismatch, meta slots intact!).
	raw[int64(targetRoot)*4096+64] ^= 0xff
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	dbCorrupt, err := openOrCreate(path, Options{Anchored: true})
	if err != nil {
		t.Fatal(err)
	}
	defer dbCorrupt.Close()
	// Advance "buf" without checkpointing so distinct == 2 (anchor + current) share "seg"'s targetRoot!
	if err := dbCorrupt.Update(context.Background(), func(tx *Tx) error {
		t2, err := tx.Tree("buf")
		if err != nil {
			return err
		}
		return t2.Put([]byte("k/000003"), bytes.Repeat([]byte{'W'}, 180))
	}); err != nil {
		t.Fatal(err)
	}
	if sweptBad, err := dbCorrupt.SweepLeaked(context.Background()); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) || sweptBad != 0 {
		t.Fatalf("SweepLeaked over rotted frame = (%d, %v), want (0, ErrCorrupt+ErrDigest)", sweptBad, err)
	}
}

func TestColdOpenTypeByteRotReportsErrDigestAndChargesScrubUnits(t *testing.T) {
	// Flipping byte 0 (Type) or zeroing a 4 KiB frame on disk BEFORE opening a
	// checksummed unencrypted store must fail with ErrCorrupt + ErrDigest (never
	// ErrStructure) across Scrub, SweepLeaked, and CloneTo, and ScrubReport.Units
	// must charge the digest-checked frame.
	for _, target := range []string{"node", "sidecar"} {
		t.Run(target, func(t *testing.T) {
			db, path := openTemp(t, Options{})
			seedMaint(t, db, 1, 800)
			cleanRep, err := db.Scrub(context.Background())
			if err != nil || len(cleanRep.Faults) != 0 {
				db.Close()
				t.Fatalf("clean Scrub: rep=%+v err=%v", cleanRep, err)
			}

			var victim node.UnitID
			var behind int
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				if target == "node" {
					// Pick a leaf of t0 (0 descendants beneath it, so cleanRep.Units == badRep.Units!).
					return tr.t.Reach(func(id node.UnitID, _ int) {
						b := tx.r.Run(id, 1)
						if victim == 0 && (node.TypeOf(b) == node.PageLeafInterleaved || node.TypeOf(b) == node.PageLeafSegregated) {
							victim = id
						}
					}, func(node.UnitID, int) {})
				}
				// Pick head sidecar of t0 and count chain pages behind it.
				chained := map[node.UnitID]bool{}
				return tr.t.Reach(func(id node.UnitID, _ int) {
					if chained[id] || node.TypeOf(tx.r.Run(id, 1)) != node.PageBufferSidecar {
						return
					}
					n := 0
					for next := node.SidecarNext(tx.r.Run(id, 1)); next != 0; next = node.SidecarNext(tx.r.Run(next, 1)) {
						chained[next] = true
						n++
					}
					if victim == 0 || n > behind {
						victim, behind = id, n
					}
				}, func(node.UnitID, int) {})
			}); err != nil {
				db.Close()
				t.Fatal(err)
			}
			if victim == 0 {
				db.Close()
				t.Fatalf("no %s victim found", target)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			// Zero byte 0 (Type -> 0x00) on disk before cold reopen!
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			raw[int64(victim)*4096] = 0x00
			if err := os.WriteFile(path, raw, 0o644); err != nil {
				t.Fatal(err)
			}

			// 1. Cold open -> Scrub
			dbScrub, err := openOrCreate(path, Options{})
			if err != nil {
				t.Fatal(err)
			}
			rep, serr := dbScrub.Scrub(context.Background())
			_ = dbScrub.Close()
			if !errors.Is(serr, ErrCorrupt) || !errors.Is(serr, ErrDigest) {
				t.Fatalf("cold Scrub(%s) err = %v, want ErrCorrupt+ErrDigest", target, serr)
			}
			if len(rep.Faults) != 1 || rep.Faults[0].Page != uint64(victim) || !errors.Is(rep.Faults[0].Err, ErrDigest) {
				t.Fatalf("cold Scrub(%s) faults = %+v, want page %d ErrDigest", target, rep.Faults, victim)
			}
			wantUnits := cleanRep.Units - behind
			if rep.Units != wantUnits {
				t.Fatalf("cold Scrub(%s) Units = %d, want %d (rotted frame charged)", target, rep.Units, wantUnits)
			}

			// 2. Cold open -> SweepLeaked
			dbSweep, err := openOrCreate(path, Options{})
			if err != nil {
				t.Fatal(err)
			}
			swept, swErr := dbSweep.SweepLeaked(context.Background())
			_ = dbSweep.Close()
			if !errors.Is(swErr, ErrCorrupt) || !errors.Is(swErr, ErrDigest) || swept != 0 {
				t.Fatalf("cold SweepLeaked(%s) = (%d, %v), want (0, ErrCorrupt+ErrDigest)", target, swept, swErr)
			}

			// 3. Cold open -> CloneTo
			dbClone, err := openOrCreate(path, Options{})
			if err != nil {
				t.Fatal(err)
			}
			sn, err := dbClone.Snapshot()
			if err != nil {
				dbClone.Close()
				t.Fatal(err)
			}
			cloneDst := filepath.Join(t.TempDir(), "cloned.pando")
			clErr := sn.CloneTo(context.Background(), cloneDst)
			sn.Close()
			_ = dbClone.Close()
			if !errors.Is(clErr, ErrCorrupt) || !errors.Is(clErr, ErrDigest) {
				t.Fatalf("cold CloneTo(%s) = %v, want ErrCorrupt+ErrDigest", target, clErr)
			}
		})
	}

	// Group-committed SweepLeaked alongside a sibling Update in the same batch:
	// markAcquirable walks committed MaintStates() via db.committed.Load() (never
	// overlaying sibling uncommitted db.p.dirty allocations onto committed states)
	// while BatchReach preserves the sibling's newly allocated units!
	t.Run("group-commit-sibling-dirty-isolation", func(t *testing.T) {
		db, _ := openTemp(t, Options{})
		defer db.Close()
		oracle := seedMaint(t, db, 1, 200)

		rel, done := stallCommitter(db)
		var wg sync.WaitGroup
		errCh := make(chan error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			errCh <- db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				for i := 0; i < 80; i++ {
					k := fmt.Sprintf("sib/%04d", i)
					if err := tr.Put([]byte(k), bytes.Repeat([]byte{'G'}, 256)); err != nil {
						return err
					}
				}
				return nil
			})
		}()
		go func() {
			defer wg.Done()
			swept, err := db.SweepLeaked(context.Background())
			if err == nil && swept != 0 {
				err = fmt.Errorf("healthy group-committed SweepLeaked swept %d units, want 0", swept)
			}
			errCh <- err
		}()
		for len(db.writeq) < 2 {
			time.Sleep(time.Millisecond)
		}
		rel()
		<-done
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < 80; i++ {
			oracle["t0"][fmt.Sprintf("sib/%04d", i)] = strings.Repeat("G", 256)
		}
		checkOracle(t, db, oracle)
		assertScrubClean(t, db)
	})
}

// TestMarkSetBounds pins the mark set's geometry: one word per 64
// units of the high water, rounded up; a page at the high water's
// edge marks, a page beyond it is ignored without being indexed.
func TestMarkSetBounds(t *testing.T) {
	for _, hw := range []node.UnitID{1, 63, 64, 65, 130} {
		m := newMarkSet(hw)
		if want := (int(hw) + 63) / 64; len(m.bits) != want {
			t.Fatalf("hw %d: %d words, want %d", hw, len(m.bits), want)
		}
		m.page(hw - 1)
		m.page(hw)
		for id := node.UnitID(0); id < hw; id++ {
			if got, want := m.has(id), id == hw-1; got != want {
				t.Fatalf("hw %d: has(%d) = %v, want %v", hw, id, got, want)
			}
		}
	}
}

// TestMarkAcquirableCoversTheMetaRegion pins the sweep's first marks:
// the meta units are reachable from no tree, and a sweep that did not
// mark them would free the file's head.
func TestMarkAcquirableCoversTheMetaRegion(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	mark, _, err := db.markAcquirable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for id := node.UnitID(0); id < db.p.MetaUnitCount(); id++ {
		if !mark.has(id) {
			t.Fatalf("meta unit %d unmarked", id)
		}
	}
}

// TestMarkAcquirableCoversEveryState pins the acquirable-state walk
// against a duplicate in its input: under the anchored mode a
// Checkpoint makes the anchor the published state, so the states
// list carries the same sequence twice before any pinned snapshot —
// a walk that stopped at the duplicate instead of skipping it would
// leave the older pinned state unmarked. The oracle is the union of
// every state's own marks: each must be inside the walk's.
func TestMarkAcquirableCoversEveryState(t *testing.T) {
	db, _ := openTemp(t, Options{Anchored: true})
	defer db.Close()
	seedMaint(t, db, 2, 400)
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error { return tx.DropTree("t0") }); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	states, err := db.p.MaintStates()
	if err != nil {
		t.Fatal(err)
	}
	if len(states) < 3 || states[0].Seq != states[1].Seq || states[2].Seq >= states[0].Seq {
		t.Fatalf("fixture: states %v, want the published state twice then an older pinned one", seqsOf(states))
	}
	mark, _, err := db.markAcquirable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for i, m := range states {
		own := newMarkSet(db.p.HighWater())
		if err := db.markState(m, own); err != nil {
			t.Fatal(err)
		}
		marked := 0
		for id := node.UnitID(0); id < db.p.HighWater(); id++ {
			if own.has(id) {
				marked++
				if !mark.has(id) {
					t.Fatalf("state %d (seq %d): unit %d reachable from it is unmarked by the walk", i, m.Seq, id)
				}
			}
		}
		if marked == 0 {
			t.Fatalf("state %d (seq %d) reaches nothing", i, m.Seq)
		}
	}
}

func (db *DB) markState(m file.Meta, mark *markSet) error {
	return db.walkReach(context.Background(), node.UnitID(m.Root), db.p, &reachWalk{
		mark:   mark,
		verify: db.committed.Load().ScrubFrame,
	})
}

func seqsOf(states []file.Meta) []uint64 {
	out := make([]uint64, len(states))
	for i, m := range states {
		out[i] = m.Seq
	}
	return out
}

func createMaintTestTree(tx *Tx, name, prefix string, cfg TreeConfig, keys, valSize int) error {
	tr, err := tx.CreateTree(name, cfg)
	if err != nil {
		return err
	}
	val := strings.Repeat("x", valSize)
	for i := range keys {
		if err := tr.Put(fmt.Appendf(nil, "%s-%04d", prefix, i), []byte(val)); err != nil {
			return err
		}
	}
	return nil
}

// TestCompactAndDefragRecycleCleanHandlesAndStopOnBudgetExhaustion verifies:
//  1. CompactStep(ctx, 8) over a 256-tree reopened store where tree 0 exhausts
//     the relocation budget stops early (Done == false) without opening the
//     remaining 255 trees, keeps writeTx freelists bounded, and attributes
//     relocated units strictly to tree 0 without polluting TreeStats.TreeUnits
//     with 0-unit entries for untouched cold trees.
//  2. DefragStep and CompactStep scanning hundreds of clean non-overlapping
//     trees recycle clean handles immediately (reusing 1 handle slot with
//     writeTx.open == nil and zero 0-unit TreeStats entries for untouched trees).
func TestCompactAndDefragRecycleCleanHandlesAndStopOnBudgetExhaustion(t *testing.T) {
	const nTrees = 256
	path := filepath.Join(t.TempDir(), "maint-handles.pando")
	db, err := Create(path, Options{}, func(tx *Tx) error {
		// Create hole-donor tree first so freeing it leaves ample contiguous low
		// free space below the tail for multi-unit relocations.
		if cerr := createMaintTestTree(tx, "000-hole", "hk", TreeConfig{NodeSize: Node16KiB}, 200, 512); cerr != nil {
			return cerr
		}
		// Create 256 cold trees t-001..t-256 near the front of the file.
		for i := 1; i <= nTrees; i++ {
			tr, terr := tx.CreateTree(fmt.Sprintf("t-%03d", i), TreeConfig{})
			if terr != nil {
				return terr
			}
			if perr := tr.Put([]byte("k"), fmt.Appendf(nil, "v-%03d", i)); perr != nil {
				return perr
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Drop 000-hole and checkpoint so low free units are reusable, EXCEPT keep a pin
	// while writing t-000 so t-000 is forced onto the high-water tail!
	snPin, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return tx.DropTree("000-hole")
	}); err != nil {
		_ = snPin.Close()
		t.Fatal(err)
	}
	// Place t-000 (4-unit Node16KiB frames) at the very tail while snPin holds low units,
	// so two 4-unit Node16KiB frames overlap [hw-8, hw) (straddling the 2 trailing registry
	// units) and exhaust budget=8 on t-000 alone ("t-000" sorts before "t-001".."t-256")!
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return createMaintTestTree(tx, "t-000", "tk", TreeConfig{NodeSize: Node16KiB}, 160, 512)
	}); err != nil {
		_ = snPin.Close()
		t.Fatal(err)
	}
	if err := snPin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen cold so db.treeUnits starts empty and db.writeTx has fresh empty freelists.
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	rep, err := db.CompactStep(context.Background(), 8)
	if err != nil {
		t.Fatalf("CompactStep(8): %v", err)
	}
	if rep.Moved < 8 || rep.Done {
		t.Fatalf("CompactStep(8) = %+v, want Moved >= 8 and Done == false when tree 0 exhausts budget", rep)
	}
	if !freshHandles {
		if len(db.writeTx.freeH) > 1 || len(db.writeTx.freeT) > 1 || db.writeTx.open != nil {
			t.Fatalf("early-exit CompactStep allocated excess handles: freeH=%d freeT=%d open=%v",
				len(db.writeTx.freeH), len(db.writeTx.freeT), db.writeTx.open)
		}
	}
	ts := db.TreeStats()
	if ts.TreeUnits["t-000"] == 0 {
		t.Fatalf("expected relocated units attributed to t-000, got TreeUnits=%v", ts.TreeUnits)
	}
	if len(ts.TreeUnits) != 1 {
		t.Fatalf("expected ONLY t-000 in TreeStats.TreeUnits after early budget exit, got %d entries: %v",
			len(ts.TreeUnits), ts.TreeUnits)
	}

	// Now place a new tail tree "z-tail" sorting AFTER all 256 "t-XXX" trees so
	// CompactStep scans 257 clean trees before relocating "z-tail": clean-handle
	// recycling must reuse 1 handle slot instead of accumulating 257 open handles,
	// and untouched cold trees t-001..t-256 must STILL have zero entries in TreeUnits!
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return createMaintTestTree(tx, "z-tail", "zk", TreeConfig{}, 40, 256)
	}); err != nil {
		t.Fatal(err)
	}
	// Reset writeTx freelists to measure the scan over all 257 trees cleanly.
	if !freshHandles {
		db.writeTx.freeH = nil
		db.writeTx.freeT = nil
	}
	if _, err := db.CompactStep(context.Background(), 32); err != nil {
		t.Fatalf("CompactStep(32): %v", err)
	}
	if !freshHandles {
		if len(db.writeTx.freeH) > 2 || len(db.writeTx.freeT) > 2 || db.writeTx.open != nil {
			t.Fatalf("full-scan CompactStep failed to recycle clean handles: freeH=%d freeT=%d open=%v",
				len(db.writeTx.freeH), len(db.writeTx.freeT), db.writeTx.open)
		}
	}
	ts2 := db.TreeStats()
	for i := 1; i <= nTrees; i++ {
		name := fmt.Sprintf("t-%03d", i)
		if u, ok := ts2.TreeUnits[name]; ok {
			t.Fatalf("untouched cold tree %s polluted TreeStats.TreeUnits with %d", name, u)
		}
	}

	// Fragment a contiguous high-water region of "a-frag" (keys 0..95 drain and
	// fill all earlier low-pool holes 100% live; keys 96..143 alternate free/live;
	// keys 144..159 cap the tail window 100% live) plus external donor headroom
	// so DefragStep(ctx, 16) opens a qualifying circuit, relocates live units
	// strictly from "a-frag", and scans across all 256 clean non-overlapping trees
	// through CircuitDone using recycled handles (len(writeTx.freeH) <= 2,
	// writeTx.open == nil, zero cold TreeUnits entries).
	// Advance the anchor past CompactStep(32)'s retirements so "a-frag"'s leading
	// keys consume and seal every pre-existing free unit before seeding the
	// fragmented high-water windows and external donor headroom.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		zt, terr := tx.Tree("z-tail")
		if terr != nil {
			return terr
		}
		return zt.Put([]byte("settle"), []byte("1"))
	}); err != nil {
		t.Fatal(err)
	}
	fragExtent := bytes.Repeat([]byte{'F'}, 3000)
	donorExtent := bytes.Repeat([]byte{'D'}, 64<<10)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		frag, cerr := tx.CreateTree("a-frag", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		for i := range 160 {
			if perr := frag.Put(fmt.Appendf(nil, "fk-%04d", i), fragExtent); perr != nil {
				return perr
			}
		}
		donor, cerr := tx.CreateTree("a-donor", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		for i := range 12 {
			if perr := donor.Put(fmt.Appendf(nil, "dk-%02d", i), donorExtent); perr != nil {
				return perr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if derr := tx.DropTree("a-donor"); derr != nil {
			return derr
		}
		frag, terr := tx.Tree("a-frag")
		if terr != nil {
			return terr
		}
		for i := 96; i < 144; i += 2 {
			if perr := frag.Put(fmt.Appendf(nil, "fk-%04d", i), []byte("tiny")); perr != nil {
				return perr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Advance the every-commit anchor past the retirements so both the
	// alternating interior frees and the external donor headroom are eligible.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		frag, terr := tx.Tree("a-frag")
		if terr != nil {
			return terr
		}
		return frag.Put([]byte("fk-0159"), fragExtent)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !freshHandles {
		db.writeTx.freeH = nil
		db.writeTx.freeT = nil
	}
	sawWindows := false
	sawCircuitDone := false
	totalMoved := 0
	totalPacked := 0
	totalMarked := 0
	for range 16 {
		drep, derr := db.DefragStep(context.Background(), 16)
		if derr != nil {
			t.Fatalf("DefragStep: %v", derr)
		}
		if !freshHandles && (len(db.writeTx.freeH) > 2 || db.writeTx.open != nil) {
			t.Fatalf("DefragStep failed to recycle clean handles: freeH=%d open=%v",
				len(db.writeTx.freeH), db.writeTx.open)
		}
		if drep.Windows > 0 {
			sawWindows = true
		}
		totalMoved += drep.Moved
		totalPacked += drep.Packed
		totalMarked += drep.Marked
		if drep.CircuitDone {
			sawCircuitDone = true
			break
		}
	}
	if !sawWindows || !sawCircuitDone || totalMoved == 0 || totalPacked == 0 || totalMarked == 0 {
		t.Fatalf("DefragStep did not open and complete a full defrag circuit: sawWindows=%v sawCircuitDone=%v moved=%d packed=%d marked=%d",
			sawWindows, sawCircuitDone, totalMoved, totalPacked, totalMarked)
	}
	ts3 := db.TreeStats()
	if ts3.TreeUnits["a-frag"] == 0 {
		t.Fatalf("expected DefragStep relocations attributed to a-frag, got %v", ts3.TreeUnits)
	}
	for i := 1; i <= nTrees; i++ {
		name := fmt.Sprintf("t-%03d", i)
		if u, ok := ts3.TreeUnits[name]; ok {
			t.Fatalf("DefragStep polluted untouched cold tree %s in TreeStats.TreeUnits with %d", name, u)
		}
	}
	assertScrubClean(t, db)

	// Verify CompactStep(ctx, 4) over 256 trees when tree 0's tail frame
	// exhausts budget=4 (with a damaged record on unvisited t-256 proving the
	// loop breaks at remaining==0 without opening unvisited trees), AND verify
	// single-tree exact budget exhaustion where the names loop ends naturally
	// with done==true and remaining==0 before tx.reg().
	t.Run("budget4-and-single-tree-post-loop-guard", func(t *testing.T) {
		p4 := filepath.Join(t.TempDir(), "b4.pando")
		opt4 := Options{NoChecksums: true}
		d4, cerr := Create(p4, opt4, func(tx *Tx) error {
			hole, herr := tx.CreateTree("000-hole", TreeConfig{})
			if herr != nil {
				return herr
			}
			if perr := hole.Put([]byte("h"), make([]byte, 64<<10)); perr != nil {
				return perr
			}
			for i := 1; i <= nTrees; i++ {
				tr, terr := tx.CreateTree(fmt.Sprintf("t-%03d", i), TreeConfig{})
				if terr != nil {
					return terr
				}
				if perr := tr.Put([]byte("k"), []byte("v")); perr != nil {
					return perr
				}
			}
			return nil
		})
		if cerr != nil {
			t.Fatal(cerr)
		}
		// Poison unvisited t-256's RegRecord so any failure to break at remaining<=0
		// after t-000 exhausts budget=4 would open t-256 and fail with ErrCorrupt.
		if uerr := d4.Update(context.Background(), func(tx *Tx) error {
			bad := tree.RegRecord{GroupTarget: 16, LeafType: 0xFF, BranchType: node.PageBranchPlain}
			return tx.reg().Put([]byte("t-256"), tree.EncodeRegRecord(bad))
		}); uerr != nil {
			t.Fatal(uerr)
		}
		pin4, perr := d4.Snapshot()
		if perr != nil {
			t.Fatal(perr)
		}
		if uerr := d4.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree("000-hole")
		}); uerr != nil {
			_ = pin4.Close()
			t.Fatal(uerr)
		}
		if uerr := d4.Update(context.Background(), func(tx *Tx) error {
			t0, terr := tx.CreateTree("t-000", TreeConfig{NodeSize: Node16KiB})
			if terr != nil {
				return terr
			}
			return t0.Put([]byte("k"), []byte("v"))
		}); uerr != nil {
			_ = pin4.Close()
			t.Fatal(uerr)
		}
		_ = pin4.Close()
		if kerr := d4.Checkpoint(context.Background()); kerr != nil {
			t.Fatal(kerr)
		}
		_ = d4.Close()

		d4, cerr = Open(p4, opt4)
		if cerr != nil {
			t.Fatal(cerr)
		}
		defer d4.Close()
		r4, cserr := d4.CompactStep(context.Background(), 4)
		if cserr != nil {
			t.Fatalf("CompactStep(4): %v", cserr)
		}
		if r4.Moved != 4 || r4.Done {
			t.Fatalf("CompactStep(4) = %+v, want Moved == 4 and Done == false", r4)
		}
		if got := d4.TreeStats(); len(got.TreeUnits) != 1 || got.TreeUnits["t-000"] == 0 {
			t.Fatalf("CompactStep(4) TreeUnits = %v, want only t-000", got.TreeUnits)
		}

		// Single-tree database where "only" finishes its own relocation (d == true)
		// at remaining == 0 while tx.reg()'s trailing unit remains in [bound, hw).
		p1 := filepath.Join(t.TempDir(), "single.pando")
		d1, cerr := Create(p1, Options{}, func(tx *Tx) error {
			return createMaintTestTree(tx, "000-hole", "hk", TreeConfig{NodeSize: Node16KiB}, 80, 512)
		})
		if cerr != nil {
			t.Fatal(cerr)
		}
		pin1, perr := d1.Snapshot()
		if perr != nil {
			t.Fatal(perr)
		}
		if uerr := d1.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree("000-hole")
		}); uerr != nil {
			_ = pin1.Close()
			t.Fatal(uerr)
		}
		if uerr := d1.Update(context.Background(), func(tx *Tx) error {
			// Populate two 4-unit Node16KiB leaves + 1 branch = 12 units; the two
			// rightmost 4-unit frames (8 units) overlap [hw-8, hw) and finish "only"
			// with d == true and remaining == 0 before tx.reg() is reached.
			return createMaintTestTree(tx, "only", "ok", TreeConfig{NodeSize: Node16KiB}, 48, 512)
		}); uerr != nil {
			_ = pin1.Close()
			t.Fatal(uerr)
		}
		_ = pin1.Close()
		if kerr := d1.Checkpoint(context.Background()); kerr != nil {
			t.Fatal(kerr)
		}
		r1, cserr := d1.CompactStep(context.Background(), 8)
		if cserr != nil {
			t.Fatalf("single-tree CompactStep(8): %v", cserr)
		}
		if r1.Moved != 8 || r1.Done {
			t.Fatalf("single-tree CompactStep(8) = %+v, want Moved == 8 and Done == false", r1)
		}
		_ = d1.Close()

		// Corrupt 16-byte RegRecord in CompactStep fails openExistingTree with ErrCorrupt.
		pBadRec := filepath.Join(t.TempDir(), "badrec.pando")
		dBad, cerr := Create(pBadRec, Options{NoChecksums: true}, func(tx *Tx) error {
			return createMaintTestTree(tx, "good", "gk", TreeConfig{}, 10, 64)
		})
		if cerr != nil {
			t.Fatal(cerr)
		}
		if uerr := dBad.Update(context.Background(), func(tx *Tx) error {
			bad := tree.RegRecord{GroupTarget: 16, LeafType: 0xFF, BranchType: node.PageBranchPlain}
			return tx.reg().Put([]byte("corrupt-rec"), tree.EncodeRegRecord(bad))
		}); uerr != nil {
			t.Fatal(uerr)
		}
		_ = dBad.Close()
		dBad, cerr = Open(pBadRec, Options{NoChecksums: true})
		if cerr != nil {
			t.Fatal(cerr)
		}
		if _, cserr := dBad.CompactStep(context.Background(), 4); !errors.Is(cserr, ErrCorrupt) {
			_ = dBad.Close()
			t.Fatalf("CompactStep over corrupt RegRecord err = %v, want ErrCorrupt", cserr)
		}
		_ = dBad.Close()

		// Checksummed registry leaf at the tail rotted while open (after runVerified
		// cached it): tx.Trees succeeds from runVerified, and tx.reg().RelocateRange
		// rejects the rotted registry frame via ReadJudged with ErrCorrupt+ErrDigest.
		pRotReg := filepath.Join(t.TempDir(), "rotreg.pando")
		dRot, cerr := Create(pRotReg, Options{}, func(tx *Tx) error {
			if kerr := createMaintTestTree(tx, "000-keep", "kk", TreeConfig{}, 1, 16); kerr != nil {
				return kerr
			}
			return createMaintTestTree(tx, "001-hole", "hk", TreeConfig{}, 40, 256)
		})
		if cerr != nil {
			t.Fatal(cerr)
		}
		if uerr := dRot.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree("001-hole")
		}); uerr != nil {
			t.Fatal(uerr)
		}
		if kerr := dRot.Checkpoint(context.Background()); kerr != nil {
			t.Fatal(kerr)
		}
		regRootUnit := dRot.committed.Load().Root()
		// Corrupt the trailing XXH3-64 digest on the live registry root leaf on disk
		// so tx.Trees reads the already-verified page cleanly while RelocateRange's
		// ReadJudged re-verifies the digest and fails with ErrCorrupt+ErrDigest.
		rotAt(t, pRotReg, regRootUnit, UnitSize-8, []byte{0xde, 0xad, 0xbe, 0xef})
		if _, cserr := dRot.CompactStep(context.Background(), 4); !errors.Is(cserr, ErrCorrupt) || !errors.Is(cserr, ErrDigest) {
			_ = dRot.Close()
			t.Fatalf("CompactStep over rotted registry leaf err = %v, want ErrCorrupt+ErrDigest", cserr)
		}
		_ = dRot.Close()
	})
}
