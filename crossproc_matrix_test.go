package pando

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
)

func openLockFileRWForTest(lockPath string) (*os.File, error) {
	return os.OpenFile(lockPath, os.O_RDWR, 0)
}

// TestCrossProcessCloneToUnderPeerChurnAndShrink verifies REQ-core-clone ×
// REQ-core-cross-process across plain and encrypted stores: while a peer
// handle holds a pinned Snapshot and runs CloneTo, another handle concurrently
// churns updates, reuses retired units, and compacts/arms frontier release;
// the cloned store opens cleanly in SingleProcess, ReadOnly, and CrossProcess
// modes holding the exact pinned state with zero corruption faults.
func TestCrossProcessCloneToUnderPeerChurnAndShrink(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		modeName := "plain"
		var key []byte
		if encrypted {
			modeName = "encrypted"
			key = bytes.Repeat([]byte{0x6C}, 32)
		}
		t.Run(modeName, func(t *testing.T) {
			dir := t.TempDir()
			srcPath := filepath.Join(dir, "src.pando")
			cpOpt := Options{
				EncryptionKey: key,
				CrossProcess: &CrossProcessOptions{
					MaxReaders:    8,
					RetryInterval: 2 * time.Millisecond,
				},
			}

			bigTail := bytes.Repeat([]byte("TAIL-EXTENT-PAYLOAD-"), 900) // ~18 KiB
			dbA, err := Create(srcPath, cpOpt, func(tx *Tx) error {
				plain, err := tx.CreateTree("plain", TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
				if err != nil {
					return err
				}
				bufTree, err := tx.CreateTree("buf", TreeConfig{
					Leaf:         LeafInterleaved,
					Branch:       BranchBuffered,
					BufferFence:  true,
					SidecarDepth: 1,
					NodeSize:     Node8KiB,
				})
				if err != nil {
					return err
				}
				for i := 0; i < 120; i++ {
					k := []byte(fmt.Sprintf("k/%04d", i))
					v := []byte(fmt.Sprintf("init-%04d", i))
					if err := plain.Put(k, v); err != nil {
						return err
					}
					if err := bufTree.Put(k, v); err != nil {
						return err
					}
				}
				for i := 0; i < 6; i++ {
					if err := plain.Put([]byte(fmt.Sprintf("tail/%d", i)), bigTail); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer dbA.Close()

			dbB, err := Open(srcPath, cpOpt)
			if err != nil {
				t.Fatal(err)
			}
			defer dbB.Close()

			sn, err := dbB.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if sn != nil {
					_ = sn.Close()
				}
			}()

			// Concurrently churn, delete tail extents, and compact on dbA while dbB runs sn.CloneTo.
			clonePath := filepath.Join(dir, "cloned.pando")
			var wg sync.WaitGroup
			errCh := make(chan error, 2)

			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := dbA.Update(context.Background(), func(tx *Tx) error {
					plain, err := tx.Tree("plain")
					if err != nil {
						return err
					}
					for i := 0; i < 6; i++ {
						if _, err := plain.Delete([]byte(fmt.Sprintf("tail/%d", i))); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					errCh <- err
					return
				}
				for step := 0; step < 12; step++ {
					if err := dbA.Update(context.Background(), func(tx *Tx) error {
						plain, err := tx.Tree("plain")
						if err != nil {
							return err
						}
						bufTree, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						k := []byte(fmt.Sprintf("k/%04d", step*5))
						nv := []byte(fmt.Sprintf("mutated-%d", step))
						if err := plain.Put(k, nv); err != nil {
							return err
						}
						if err := plain.Put([]byte(fmt.Sprintf("after/%02d", step)), nv); err != nil {
							return err
						}
						return bufTree.Put(k, nv)
					}); err != nil {
						errCh <- err
						return
					}
					if step%3 == 2 {
						if _, err := dbA.CompactStep(context.Background(), 64); err != nil {
							errCh <- err
							return
						}
					}
				}
			}()

			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := sn.CloneTo(context.Background(), clonePath); err != nil {
					errCh <- fmt.Errorf("CloneTo: %w", err)
				}
			}()

			wg.Wait()
			close(errCh)
			for e := range errCh {
				if e != nil {
					t.Fatal(e)
				}
			}

			// Release pinned snapshot so dbA can physically settle any deferred shrink.
			if err := sn.Close(); err != nil {
				t.Fatal(err)
			}
			sn = nil
			for i := 0; i < 3; i++ {
				if _, err := dbA.CompactStep(context.Background(), 128); err != nil {
					t.Fatal(err)
				}
			}

			verifyPinnedState := func(cdb *DB) {
				t.Helper()
				if err := cdb.View(func(tx *Tx) error {
					for _, tname := range []string{"plain", "buf"} {
						tr, err := tx.Tree(tname)
						if err != nil {
							return err
						}
						for i := 0; i < 120; i++ {
							k := []byte(fmt.Sprintf("k/%04d", i))
							want := fmt.Sprintf("init-%04d", i)
							got, ok, err := tr.Get(k)
							if err != nil || !ok || string(got) != want {
								return fmt.Errorf("%s Get(%s) = (%q, %v, %v), want %q", tname, k, got, ok, err, want)
							}
						}
					}
					plain, _ := tx.Tree("plain")
					for i := 0; i < 6; i++ {
						got, ok, err := plain.Get([]byte(fmt.Sprintf("tail/%d", i)))
						if err != nil || !ok || !bytes.Equal(got, bigTail) {
							return fmt.Errorf("tail/%d missing or altered in clone (ok=%v len=%d err=%v)", i, ok, len(got), err)
						}
					}
					if _, ok, err := plain.Get([]byte("after/00")); err != nil || ok {
						return fmt.Errorf("post-pin key leaked into clone: ok=%v err=%v", ok, err)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}

			// 1. Open clone in ReadOnly mode first (before SweepLeaked mutates it).
			roDB, err := Open(clonePath, Options{ReadOnly: true, EncryptionKey: key})
			if err != nil {
				t.Fatalf("Open(ReadOnly) clone: %v", err)
			}
			verifyPinnedState(roDB)
			if rep, err := roDB.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
				_ = roDB.Close()
				t.Fatalf("ReadOnly clone Scrub = (%+v, %v)", rep, err)
			}
			if err := roDB.Close(); err != nil {
				t.Fatal(err)
			}

			// 2. Open clone in SingleProcess mode, run SweepLeaked + Scrub, and verify.
			spDB, err := Open(clonePath, Options{EncryptionKey: key})
			if err != nil {
				t.Fatalf("Open(SingleProcess) clone: %v", err)
			}
			if _, err := spDB.SweepLeaked(context.Background()); err != nil {
				_ = spDB.Close()
				t.Fatalf("clone SweepLeaked: %v", err)
			}
			verifyPinnedState(spDB)
			if rep, err := spDB.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
				_ = spDB.Close()
				t.Fatalf("SingleProcess clone Scrub = (%+v, %v)", rep, err)
			}
			if err := spDB.Close(); err != nil {
				t.Fatal(err)
			}

			// 3. Open clone in CrossProcess mode and verify.
			cpClone, err := Open(clonePath, cpOpt)
			if err != nil {
				t.Fatalf("Open(CrossProcess) clone: %v", err)
			}
			verifyPinnedState(cpClone)
			if err := cpClone.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestCrossProcessUpdateScopedAndDefragCircuitPeerInterruption covers
// CrossProcess × UpdateScoped parallel disjoint-scope batches (including
// per-closure savepoint rollback) and mid-circuit DefragStep interruption by
// both a peer commit (adopted) and a peer Snapshot (LivePins).
func TestCrossProcessUpdateScopedAndDefragCircuitPeerInterruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scoped-defrag.pando")
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{
			MaxReaders:    8,
			RetryInterval: 2 * time.Millisecond,
		},
	}

	hA, err := Create(path, cpOpt, func(tx *Tx) error {
		for i := 0; i < 4; i++ {
			tr, err := tx.CreateTree(fmt.Sprintf("s%d", i), TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("seed"), []byte("0")); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hA.Close()

	hB, err := Open(path, cpOpt)
	if err != nil {
		t.Fatal(err)
	}
	defer hB.Close()

	// 1. Concurrent disjoint-scope UpdateScoped batches across both handles,
	// including a deliberately failing closure on s3 whose mutations must roll back
	// without disturbing sibling parallel scopes s0..s2.
	errIntentional := errors.New("intentional scoped rollback")
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			h := hA
			if g >= 4 {
				h = hB
			}
			scopeName := fmt.Sprintf("s%d", g%4)
			for r := 0; r < 6; r++ {
				failThis := g == 3 && r == 2
				uerr := h.UpdateScoped(context.Background(), []string{scopeName}, func(tx *Tx) error {
					tr, err := tx.Tree(scopeName)
					if err != nil {
						return err
					}
					// Out-of-scope trees remain readable, while mutations must fail with ErrOutOfScope.
					other := fmt.Sprintf("s%d", (g+1)%4)
					otr, oerr := tx.Tree(other)
					if oerr != nil {
						return fmt.Errorf("read out-of-scope tree %s: %w", other, oerr)
					}
					if sv, ok, err := otr.Get([]byte("seed")); err != nil || !ok || string(sv) != "0" {
						return fmt.Errorf("out-of-scope Get(%s) = (%q, %v, %v)", other, sv, ok, err)
					}
					if perr := otr.Put([]byte("forbidden"), []byte("x")); !errors.Is(perr, ErrOutOfScope) {
						return fmt.Errorf("expected ErrOutOfScope on Put(%s), got %v", other, perr)
					}
					if _, cerr := tx.CreateTree("unscoped-new", TreeConfig{}); !errors.Is(cerr, ErrOutOfScope) {
						return fmt.Errorf("expected ErrOutOfScope on CreateTree, got %v", cerr)
					}
					if failThis {
						if err := tr.Put([]byte("rolled-back"), []byte("bad")); err != nil {
							return err
						}
						return errIntentional
					}
					return tr.Put([]byte(fmt.Sprintf("g%d/r%d", g, r)), []byte("ok"))
				})
				if failThis {
					if !errors.Is(uerr, errIntentional) {
						t.Errorf("failing UpdateScoped = %v, want errIntentional", uerr)
					}
				} else if uerr != nil {
					t.Errorf("UpdateScoped(%s): %v", scopeName, uerr)
				}
			}
		}(g)
	}
	wg.Wait()

	for _, h := range []*DB{hA, hB} {
		if err := h.View(func(tx *Tx) error {
			for g := 0; g < 8; g++ {
				scopeName := fmt.Sprintf("s%d", g%4)
				tr, err := tx.Tree(scopeName)
				if err != nil {
					return err
				}
				if _, ok, err := tr.Get([]byte("rolled-back")); err != nil || ok {
					return fmt.Errorf("%s leaked rolled-back key: ok=%v err=%v", scopeName, ok, err)
				}
				for r := 0; r < 6; r++ {
					if g == 3 && r == 2 {
						continue
					}
					k := []byte(fmt.Sprintf("g%d/r%d", g, r))
					v, ok, err := tr.Get(k)
					if err != nil || !ok || string(v) != "ok" {
						return fmt.Errorf("%s Get(%s) = (%q, %v, %v)", scopeName, k, v, ok, err)
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 2. Fragment interior space on hA so DefragStep(4) deterministically opens a
	// multi-slice circuit (>4 live units across 8 selected 4-unit windows), then
	// interrupt it mid-circuit via (a) peer commit on hB and (b) peer Snapshot pin on hB.
	buildFragmented := func(tag string) {
		val := bytes.Repeat([]byte("F"), 1150) // 3 entries per 4 KiB leaf
		if err := hA.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree(tag, TreeConfig{})
			if err != nil {
				return err
			}
			for leaf := 0; leaf < 96; leaf++ {
				for j := 0; j < 3; j++ {
					k := fmt.Sprintf("f/%03d/%d", leaf, j)
					if err := tr.Put([]byte(k), val); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := hA.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree(tag)
			if err != nil {
				return err
			}
			// In leaves 0..47 keep only every 4th leaf (3 free + 1 live per 4-unit window);
			// delete leaves 48..79 completely to supply external placement headroom, while
			// keeping tail leaves 80..95 live so CompactStep cannot truncate the headroom!
			for leaf := 0; leaf < 80; leaf++ {
				if leaf < 48 && leaf%4 == 0 {
					continue
				}
				for j := 0; j < 3; j++ {
					k := fmt.Sprintf("f/%03d/%d", leaf, j)
					if _, err := tr.Delete([]byte(k)); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	buildFragmented("fragA")
	rep1, err := hA.DefragStep(context.Background(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if rep1.Windows == 0 || rep1.CircuitDone {
		t.Fatalf("expected multi-slice defrag circuit on fragA: Windows=%d Moved=%d CircuitDone=%v",
			rep1.Windows, rep1.Moved, rep1.CircuitDone)
	}
	if hA.defrag == nil || hA.p.CircuitExclusionCount() == 0 {
		t.Fatalf("expected active defrag circuit after slice 1: defrag=%v excl=%d", hA.defrag != nil, hA.p.CircuitExclusionCount())
	}
	// (a) Peer commit on hB must cause hA's next write to adopt and clear the stale circuit!
	if err := hB.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("s0")
		if err != nil {
			return err
		}
		return tr.Put([]byte("peer-interrupt"), []byte("v1"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := hA.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("s0")
		if err != nil {
			return err
		}
		return tr.Put([]byte("after-adopt"), []byte("v2"))
	}); err != nil {
		t.Fatal(err)
	}
	if hA.defrag != nil || hA.p.CircuitExclusionCount() != 0 {
		t.Fatalf("peer commit adoption failed to clear defrag circuit: defrag=%v excl=%d", hA.defrag != nil, hA.p.CircuitExclusionCount())
	}

	// (b) Re-open a circuit, then pin a peer Snapshot on hB and verify cadenced defragStep aborts it
	// while explicit DefragStep preserves hB's pinned Snapshot intact!
	buildFragmented("fragB")
	rep2, err := hA.DefragStep(context.Background(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.Windows == 0 || rep2.CircuitDone {
		t.Fatalf("expected multi-slice defrag circuit on fragB: Windows=%d Moved=%d CircuitDone=%v",
			rep2.Windows, rep2.Moved, rep2.CircuitDone)
	}
	peerSnap, err := hB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	skipsBefore := hA.Stats().MaintSkips
	if _, err := hA.defragStep(context.Background(), 4, true, true); err != nil {
		_ = peerSnap.Close()
		t.Fatal(err)
	}
	if hA.defrag != nil || hA.p.CircuitExclusionCount() != 0 || hA.Stats().MaintSkips <= skipsBefore {
		_ = peerSnap.Close()
		t.Fatalf("cadenced defragStep under peer Snapshot did not abort/skip: defrag=%v excl=%d skips=%d->%d",
			hA.defrag != nil, hA.p.CircuitExclusionCount(), skipsBefore, hA.Stats().MaintSkips)
	}
	// Explicit DefragStep while peerSnap is held must never corrupt peerSnap's view.
	for i := 0; i < 4; i++ {
		if _, err := hA.DefragStep(context.Background(), 32); err != nil {
			_ = peerSnap.Close()
			t.Fatal(err)
		}
	}
	if err := peerSnap.View(func(tx *Tx) error {
		tr, err := tx.Tree("fragB")
		if err != nil {
			return err
		}
		for leaf := 0; leaf < 48; leaf += 4 {
			v, ok, err := tr.Get([]byte(fmt.Sprintf("f/%03d/0", leaf)))
			if err != nil || !ok || len(v) != 1150 {
				return fmt.Errorf("peerSnap Get(f/%03d/0) = (len=%d, %v, %v)", leaf, len(v), ok, err)
			}
		}
		return nil
	}); err != nil {
		_ = peerSnap.Close()
		t.Fatal(err)
	}
	_ = peerSnap.Close()

	if srep, err := hB.Scrub(context.Background()); err != nil || len(srep.Faults) != 0 {
		t.Fatalf("final Scrub = (%+v, %v)", srep, err)
	}
}

// TestCrossProcessMultiGeometryStrategiesAndDualMaintenance exercises
// CrossProcess across 8..64 KiB frames (NodeSizeExp 1..4), BranchBuffered
// sidecars, SuffixWidth + SetSuffixBounds + EstimateSpan + Load + DeleteRange +
// strict DropTree, and two simultaneously active Options.Maintenance loops.
func TestCrossProcessMultiGeometryStrategiesAndDualMaintenance(t *testing.T) {
	path := filepath.Join(t.TempDir(), "multi-geom.pando")
	mkOpt := func() Options {
		return Options{
			CrossProcess: &CrossProcessOptions{
				MaxReaders:    8,
				RetryInterval: 2 * time.Millisecond,
			},
			Maintenance: &MaintenanceOptions{
				Interval:      4 * time.Millisecond,
				CompactBudget: 16,
				ScrubEvery:    2,
			},
		}
	}

	hA, err := Create(path, mkOpt(), func(tx *Tx) error {
		for exp := uint8(1); exp <= 4; exp++ {
			cfg := TreeConfig{
				NodeSize:    NodeSize(exp),
				SuffixWidth: 8,
				Leaf:        LeafLayout(exp % 2),
				Branch:      BranchSegregated,
			}
			if exp%2 == 1 {
				cfg.Branch = BranchBuffered
				cfg.BufferFence = true
				cfg.SidecarDepth = 2
			}
			if _, err := tx.CreateTree(fmt.Sprintf("g%d", exp), cfg); err != nil {
				return err
			}
		}
		_, err := tx.CreateTree("dropme", TreeConfig{NodeSize: Node16KiB, Branch: BranchBuffered, SidecarDepth: 1})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hA.Close()

	hB, err := Open(path, mkOpt())
	if err != nil {
		t.Fatal(err)
	}
	defer hB.Close()

	mkKey := func(i int, ver uint64) []byte {
		var b [20]byte
		copy(b[:12], fmt.Sprintf("item/%07d", i))
		binary.BigEndian.PutUint64(b[12:20], ver)
		return b[:]
	}

	// Bulk Load g2 (16 KiB) and g4 (64 KiB) from hA, and populate g1 (8 KiB) and g3 (32 KiB) from hB.
	if err := hA.Update(context.Background(), func(tx *Tx) error {
		for _, tn := range []string{"g2", "g4"} {
			tr, err := tx.Tree(tn)
			if err != nil {
				return err
			}
			idx := 0
			if err := tr.Load(func() ([]byte, []byte, bool, error) {
				if idx >= 160 {
					return nil, nil, false, nil
				}
				i, ver := idx/2, uint64(1+(idx%2)*5)
				idx++
				return mkKey(i, ver), bytes.Repeat([]byte{byte('A' + i%26)}, 96), true, nil
			}); err != nil {
				return err
			}
		}
		dm, err := tx.Tree("dropme")
		if err != nil {
			return err
		}
		for i := 0; i < 40; i++ {
			if err := dm.Put([]byte(fmt.Sprintf("d/%03d", i)), bytes.Repeat([]byte("D"), 300)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := hB.Update(context.Background(), func(tx *Tx) error {
		for _, tn := range []string{"g1", "g3"} {
			tr, err := tx.Tree(tn)
			if err != nil {
				return err
			}
			for i := 0; i < 80; i++ {
				for _, ver := range []uint64{1, 6} {
					if err := tr.Put(mkKey(i, ver), bytes.Repeat([]byte{byte('a' + i%26)}, 96)); err != nil {
						return err
					}
				}
			}
		}
		// DeleteRange [20, 40) across g1..g4 and strict DropTree("dropme")!
		for exp := 1; exp <= 4; exp++ {
			tr, err := tx.Tree(fmt.Sprintf("g%d", exp))
			if err != nil {
				return err
			}
			if err := tr.DeleteRange(mkKey(20, 0), mkKey(40, 0)); err != nil {
				return err
			}
		}
		return tx.DropTree("dropme")
	}); err != nil {
		t.Fatal(err)
	}

	// Let both background maintenance loops tick concurrently while running Views with SetSuffixBounds + EstimateSpan.
	deadline := time.Now().Add(2 * time.Second)
	for (hA.Stats().MaintSteps == 0 || hB.Stats().MaintSteps == 0) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	stA, stB := hA.Stats(), hB.Stats()
	if stA.MaintErrors != 0 || stB.MaintErrors != 0 {
		t.Fatalf("background maintenance recorded errors: hA=%d hB=%d", stA.MaintErrors, stB.MaintErrors)
	}
	if stA.MaintSteps == 0 || stB.MaintSteps == 0 {
		t.Fatalf("background maintenance loops did not tick: hA=%d hB=%d", stA.MaintSteps, stB.MaintSteps)
	}

	var minSfx, maxSfx [8]byte
	binary.BigEndian.PutUint64(minSfx[:], 5)
	binary.BigEndian.PutUint64(maxSfx[:], 8)

	for _, h := range []*DB{hA, hB} {
		if err := h.View(func(tx *Tx) error {
			if _, err := tx.Tree("dropme"); !errors.Is(err, ErrTreeNotFound) {
				return fmt.Errorf("dropme still exists: %v", err)
			}
			for exp := 1; exp <= 4; exp++ {
				tn := fmt.Sprintf("g%d", exp)
				tr, err := tx.Tree(tn)
				if err != nil {
					return err
				}
				fullSpan, err := tr.EstimateSpan(nil, nil)
				if err != nil || fullSpan != 1 {
					return fmt.Errorf("%s EstimateSpan(nil,nil) = (%v, %v), want (1, nil)", tn, fullSpan, err)
				}
				subSpan, err := tr.EstimateSpan(mkKey(0, 0), mkKey(20, 0))
				if err != nil || subSpan < 0 || subSpan > 1 {
					return fmt.Errorf("%s EstimateSpan sub = (%v, %v)", tn, subSpan, err)
				}

				// Filtered suffix scan [5, 8] must return exactly the 60 surviving items (0..19 and 40..79) at ver >= 5!
				c := tr.Cursor()
				c.SetSuffixBounds(minSfx[:], maxSfx[:])
				var gotIDs []int
				for ok := c.First(); ok; ok = c.Next() {
					var id int
					if _, serr := fmt.Sscanf(string(c.Key()[:12]), "item/%07d", &id); serr != nil {
						return serr
					}
					gotIDs = append(gotIDs, id)
				}
				if err := c.Err(); err != nil {
					return err
				}
				var wantIDs []int
				for i := 0; i < 80; i++ {
					if i < 20 || i >= 40 {
						wantIDs = append(wantIDs, i)
					}
				}
				if !slices.Equal(gotIDs, wantIDs) {
					return fmt.Errorf("%s SetSuffixBounds count=%d, want %d", tn, len(gotIDs), len(wantIDs))
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	rep, err := hA.Scrub(context.Background())
	if err != nil || len(rep.Faults) != 0 {
		t.Fatalf("Scrub after dual maintenance = (%+v, %v)", rep, err)
	}
}

// TestCrossProcessCorruptLiveReaderSlotSweepAndStats verifies that corrupt or
// adversarial values written into an OS-locked live reader slot in <db>.lock
// (odd Gen, Root = 1 inside meta region, Root >= HighWater, Seq = ^uint64(0))
// never hang ActiveReaders/Stats/CompactStep and cause SweepLeaked to refuse
// invalid roots cleanly with ErrCorrupt + ErrStructure.
func TestCrossProcessCorruptLiveReaderSlotSweepAndStats(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt-slot.pando")
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{
			MaxReaders:    4,
			RetryInterval: 2 * time.Millisecond,
		},
	}

	dbA, err := Create(path, cpOpt, func(tx *Tx) error {
		tr, err := tx.CreateTree("kv", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dbA.Close()

	dbB, err := Open(path, cpOpt)
	if err != nil {
		t.Fatal(err)
	}
	defer dbB.Close()

	// Hold a real OS-locked reader slot via dbB.coord so dbA cannot reap it.
	slotIdx, err := dbB.coord.AcquireReaderSlot()
	if err != nil {
		t.Fatal(err)
	}
	defer dbB.coord.ReleaseReaderSlot(slotIdx)

	lockFile, err := openLockFileRWForTest(path + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	defer lockFile.Close()

	// Overwrite (Gen, Seq, Root) directly in <path>.lock's unified page cache.
	setRawSlot := func(gen, seq, root uint64) {
		var raw [24]byte
		// Write odd Gen first so concurrent readers never see torn even Gen.
		odd := (gen &^ 1) | 1
		binary.NativeEndian.PutUint64(raw[0:8], odd)
		binary.NativeEndian.PutUint64(raw[8:16], seq)
		binary.NativeEndian.PutUint64(raw[16:24], root)
		base := pager.CoordSlotOffset(slotIdx)
		if _, werr := lockFile.WriteAt(raw[:], base); werr != nil {
			t.Fatal(werr)
		}
		if gen&1 == 0 {
			var gBuf [8]byte
			binary.NativeEndian.PutUint64(gBuf[:], gen)
			if _, werr := lockFile.WriteAt(gBuf[:], base); werr != nil {
				t.Fatal(werr)
			}
		}
	}

	// 1. Stuck odd Gen on a live OS-locked slot:
	//  - Stats(), Update(), CompactStep(), and DefragStep() must complete without hanging;
	//  - SweepLeaked() must refuse with ErrCorrupt + ErrStructure rather than blindly
	//    skipping an unreadable live reader's Root;
	//  - Under active interval tracking (lagging pin at Seq=2 + live Snapshot at Seq=4
	//    whose slot Gen is corrupted odd after its units are retired at Seq=5),
	//    subsequent Update/CompactStep/DefragStep commits must NOT reuse Seq=4's units!
	snLag, err := dbB.Snapshot() // pins Seq=1 on slot 0 -> enables trackAllocs on dbA
	if err != nil {
		t.Fatal(err)
	}
	defer snLag.Close()

	// Advance dbA so trackAllocs is active, then write Seq=4's payload and pin it on dbB!
	for step := 0; step < 2; step++ {
		if err := dbA.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("step/%d", step)), bytes.Repeat([]byte{'S'}, 4200))
		}); err != nil {
			t.Fatal(err)
		}
	}
	pinnedPayload := bytes.Repeat([]byte("PINNED-UNSETTLED-SLOT-PAYLOAD-"), 200) // ~6 KiB extent
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("kv")
		if err != nil {
			return err
		}
		return tr.Put([]byte("victim"), pinnedPayload)
	}); err != nil {
		t.Fatal(err)
	}
	snVictim, err := dbB.Snapshot() // pins victim state on another reader slot
	if err != nil {
		t.Fatal(err)
	}
	defer snVictim.Close()

	// Retire "victim"'s units on dbA (born at AllocSeq >= 4, retired at Seq >= 5).
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("kv")
		if err != nil {
			return err
		}
		_, err = tr.Delete([]byte("victim"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Corrupt snVictim's live OS-locked slot so its Gen is stuck odd, and release snLag
	// so ONLY the unsettled slot stands between dbA's allocator and snVictim's retired units!
	victimSlot := snVictim.slotIdx
	victimBase := pager.CoordSlotOffset(victimSlot)
	var oddBuf [8]byte
	binary.NativeEndian.PutUint64(oddBuf[:], 7)
	if _, werr := lockFile.WriteAt(oddBuf[:], victimBase); werr != nil {
		t.Fatal(werr)
	}
	_ = snLag.Close()

	// Also mark slotIdx odd to verify multiple unsettled slots.
	setRawSlot(7, 1, 2)
	st := dbA.Stats()
	if st.OpenPins < 2 {
		t.Fatalf("stuck odd Gen on locked slots reported OpenPins=%d, want >=2", st.OpenPins)
	}
	if _, serr := dbA.SweepLeaked(context.Background()); !errors.Is(serr, ErrCorrupt) || !errors.Is(serr, ErrStructure) {
		t.Fatalf("SweepLeaked with unsettled live slot = %v, want ErrCorrupt+ErrStructure", serr)
	}
	for round := 0; round < 6; round++ {
		if err := dbA.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("overwrite/%d", round)), bytes.Repeat([]byte{'X'}, 6000))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := dbA.CompactStep(context.Background(), 16); err != nil {
		t.Fatalf("CompactStep with stuck odd Gen slot: %v", err)
	}
	if _, err := dbA.DefragStep(context.Background(), 16); err != nil {
		t.Fatalf("DefragStep with stuck odd Gen slot: %v", err)
	}
	// snVictim's borrowed mmap payload MUST remain 100% intact!
	if err := snVictim.View(func(tx *Tx) error {
		tr, err := tx.Tree("kv")
		if err != nil {
			return err
		}
		got, ok, err := tr.Get([]byte("victim"))
		if err != nil || !ok || !bytes.Equal(got, pinnedPayload) {
			return fmt.Errorf("snVictim Get(victim) corrupted under unsettled slot: ok=%v err=%v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Heal snVictim's slot Gen back to even before testing bad Root values.
	binary.NativeEndian.PutUint64(oddBuf[:], 8)
	if _, werr := lockFile.WriteAt(oddBuf[:], victimBase); werr != nil {
		t.Fatal(werr)
	}
	_ = snVictim.Close()

	// 2. Even Gen with Root = 1 (meta slot B, illegal tree root) and Root = 999999 (>= HighWater):
	// SweepLeaked must refuse with ErrCorrupt + ErrStructure without panicking!
	for _, badRoot := range []uint64{1, 999999} {
		setRawSlot(8, 1, badRoot)
		_, serr := dbA.SweepLeaked(context.Background())
		if !errors.Is(serr, ErrCorrupt) || !errors.Is(serr, ErrStructure) {
			t.Fatalf("SweepLeaked with corrupt live slot Root=%d = %v, want ErrCorrupt+ErrStructure", badRoot, serr)
		}
	}

	// 3. Seq = ^uint64(0) with Root = 0: Stats(), CompactStep(), and WaitCommit(immediate) must not panic or overflow!
	setRawSlot(10, ^uint64(0), 0)
	_ = dbA.Stats()
	if _, err := dbA.CompactStep(context.Background(), 8); err != nil {
		t.Fatalf("CompactStep with Seq=MaxUint64: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	gotSeq, werr := dbA.WaitCommit(ctx, 0)
	cancel()
	if werr != nil || gotSeq < 10 || gotSeq == ^uint64(0) {
		t.Fatalf("WaitCommit(afterSeq=0) with reader slot Seq=MaxUint64 = (%d, %v), want (committedSeq >= 10, nil)", gotSeq, werr)
	}

	// Restore clean slot state before deferred release.
	dbB.coord.PublishReaderSlot(slotIdx, 1, 0)
}

func TestCrossProcessRPLQuarantineSurvivesPeerSyncUntilSweep(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quarantine-sync.pando")
	seed, err := Create(path, Options{CrossProcess: &CrossProcessOptions{}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	val := bytes.Repeat([]byte("Q"), 3200)
	if err := seed.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("q", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 220; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%04d", i)), val); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	// Hold a snapshot at seq 2 and run 160 distinct commits (distinct RetireSeqs
	// never coalesce across commits), forcing >= 2 RPL segments (> 145 entries).
	pin, err := seed.Snapshot()
	if err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	for step := 0; step < 160; step++ {
		if err := seed.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("q")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("k/%04d", step)), []byte("small"))
		}); err != nil {
			_ = pin.Close()
			_ = seed.Close()
			t.Fatal(err)
		}
	}
	if err := pin.Close(); err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	meta := seed.p.Meta()
	if meta.RPLHead == 0 || meta.RPLTail == 0 || meta.RPLHead == meta.RPLTail {
		_ = seed.Close()
		t.Fatalf("expected multi-segment RPL chain, got head=%d tail=%d", meta.RPLHead, meta.RPLTail)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt the older RPLHead segment on disk so Open quarantines it while keeping RPLTail.
	rotAt(t, path, node.UnitID(meta.RPLHead), 0, []byte{0xFF})

	dbA, err := Open(path, Options{CrossProcess: &CrossProcessOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	defer dbA.Close()
	dbB, err := Open(path, Options{CrossProcess: &CrossProcessOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	defer dbB.Close()

	if qA, qB := dbA.Stats().Quarantined, dbB.Stats().Quarantined; qA == 0 || qB == 0 {
		t.Fatalf("expected Quarantined > 0 on both handles at open, got dbA=%d dbB=%d", qA, qB)
	}

	// Peer dbB commits a write, publishing the truncated RPL chain on disk.
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("q")
		if err != nil {
			return err
		}
		return tr.Put([]byte("peer-after-quarantine"), []byte("ok"))
	}); err != nil {
		t.Fatal(err)
	}

	// dbA commits its own foreground write, running SyncFromDiskForWrite -> loadRPL()
	// over dbB's clean truncated RPL chain. Quarantined must remain > 0 until SweepLeaked succeeds!
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("q")
		if err != nil {
			return err
		}
		return tr.Put([]byte("local-after-peer"), []byte("ok"))
	}); err != nil {
		t.Fatal(err)
	}
	if got := dbA.Stats().Quarantined; got == 0 {
		t.Fatal("SyncFromDiskForWrite wiped dbA.Stats().Quarantined before SweepLeaked ran")
	}

	// A SweepLeaked on dbA reclaims the orphaned RPL units and clears Quarantined.
	swept, err := dbA.SweepLeaked(context.Background())
	if err != nil {
		t.Fatalf("dbA.SweepLeaked: %v", err)
	}
	if swept == 0 {
		t.Fatal("expected SweepLeaked to reclaim orphaned units from quarantined RPL segment")
	}
	if got := dbA.Stats().Quarantined; got != 0 {
		t.Fatalf("dbA.Stats().Quarantined after SweepLeaked = %d, want 0", got)
	}
	// Peer dbB's subsequent SweepLeaked adopts dbA's swept state cleanly (0 newly swept) and clears its Quarantined.
	sweptB, err := dbB.SweepLeaked(context.Background())
	if err != nil {
		t.Fatalf("dbB.SweepLeaked: %v", err)
	}
	if sweptB != 0 {
		t.Fatalf("dbB.SweepLeaked swept = %d, want 0 after adopting dbA's sweep", sweptB)
	}
	if got := dbB.Stats().Quarantined; got != 0 {
		t.Fatalf("dbB.Stats().Quarantined after SweepLeaked = %d, want 0", got)
	}

	// Verify lagging-pin quarantine retention & conservation: seed "lag/%04d" (val)
	// first so those extent units are LIVE at lagSnap, acquire lagSnap on dbA, then
	// overwrite "lag/%04d" across 160 commits on dbB (retiring lagSnap's units into
	// meta2.RPLHead), corrupt meta2.RPLHead on disk, and have dbA adopt via Update.
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("q")
		if err != nil {
			return err
		}
		for i := 0; i < 160; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("lag/%04d", i)), val); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	lagSnap, err := dbA.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 160; i++ {
		if err := dbB.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("q")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("lag/%04d", i)), []byte("tiny"))
		}); err != nil {
			_ = lagSnap.Close()
			t.Fatal(err)
		}
	}
	meta2 := dbB.p.Meta()
	if meta2.RPLHead == 0 || meta2.RPLHead == meta2.RPLTail {
		_ = lagSnap.Close()
		t.Fatalf("expected 2nd multi-segment RPL chain on dbB, got head=%d tail=%d", meta2.RPLHead, meta2.RPLTail)
	}
	rotAt(t, path, node.UnitID(meta2.RPLHead), 0, []byte{0xEE})
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("q")
		if err != nil {
			return err
		}
		return tr.Put([]byte("adopt-corrupt-rpl"), []byte("1"))
	}); err != nil {
		_ = lagSnap.Close()
		t.Fatal(err)
	}
	if got := dbA.Stats().Quarantined; got == 0 {
		_ = lagSnap.Close()
		t.Fatal("expected dbA.Stats().Quarantined > 0 after adopting corrupt RPLHead")
	}
	// SweepLeaked while lagSnap (oldestMarked < qNewestSeq) is open marks lagSnap's
	// still-live extents and MUST retain Quarantined > 0 until lagSnap closes!
	if _, err := dbA.SweepLeaked(context.Background()); err != nil {
		_ = lagSnap.Close()
		t.Fatalf("dbA.SweepLeaked under lagSnap: %v", err)
	}
	if got := dbA.Stats().Quarantined; got == 0 {
		_ = lagSnap.Close()
		t.Fatal("SweepLeaked cleared Quarantined while lagging snapshot preceded qNewestSeq")
	}
	if err := lagSnap.Close(); err != nil {
		t.Fatal(err)
	}
	sweptAfter, err := dbA.SweepLeaked(context.Background())
	if err != nil {
		t.Fatalf("dbA.SweepLeaked after lagSnap close: %v", err)
	}
	if sweptAfter == 0 {
		t.Fatal("expected second SweepLeaked after lagSnap.Close() to reclaim the previously pinned quarantined units")
	}
	if got := dbA.Stats().Quarantined; got != 0 {
		t.Fatalf("dbA.Stats().Quarantined after lagSnap close + SweepLeaked = %d, want 0", got)
	}

	if rep, err := dbA.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
		t.Fatalf("Scrub after quarantine sweep: err=%v faults=%v", err, rep.Faults)
	}
}

// TestSingleProcessZeroCrossProcessTax enforces the single-process zero-tax
// contract (REQ-core-cross-process): when Options.CrossProcess == nil, zero
// coordinator state or sidecars are created across any operation, warm
// single-process DB.View and Snapshot.View allocate 0 objects/op across both
// 1-tree and 7-tree schemas (when !freshHandles), and UpdateContext with an
// uncancellable context incurs zero allocation overhead over Update.
func TestSingleProcessZeroCrossProcessTax(t *testing.T) {
	for _, tc := range []struct {
		name  string
		opt   Options
		trees int
	}{
		{name: "every-commit-1tree", opt: Options{}, trees: 1},
		{name: "every-commit-7trees", opt: Options{}, trees: 7},
		{name: "anchored-7trees", opt: Options{Anchored: true}, trees: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "store.pando")
			treeNames := make([]string, tc.trees)
			for i := range treeNames {
				treeNames[i] = fmt.Sprintf("t%d", i)
			}

			db, err := Create(path, tc.opt, func(tx *Tx) error {
				for _, name := range treeNames {
					tr, err := tx.CreateTree(name, TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated})
					if err != nil {
						return err
					}
					for k := range 32 {
						if err := tr.Put(fmt.Appendf(nil, "k/%04d", k), fmt.Appendf(nil, "v/%s/%04d", name, k)); err != nil {
							return err
						}
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			if db.coord != nil || db.p.Coordinator() != nil {
				t.Fatal("single-process DB initialized a non-nil Coordinator")
			}

			assertSingleStoreFile := func(stage string) {
				t.Helper()
				ents, err := os.ReadDir(dir)
				if err != nil {
					t.Fatal(err)
				}
				if len(ents) != 1 || ents[0].Name() != "store.pando" {
					t.Fatalf("%s left unexpected directory entries: %v", stage, ents)
				}
			}
			assertSingleStoreFile("after Create")

			probeKey := []byte("k/0015")
			viewFn := func(tx *Tx) error {
				for _, name := range treeNames {
					tr, err := tx.Tree(name)
					if err != nil {
						return err
					}
					v, ok, err := tr.Get(probeKey)
					if err != nil || !ok || len(v) == 0 {
						return fmt.Errorf("%s get failed: (%q, %v, %v)", name, v, ok, err)
					}
				}
				return nil
			}
			for range 4 {
				if err := db.View(viewFn); err != nil {
					t.Fatal(err)
				}
			}
			sn, err := db.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer sn.Close()
			if err := sn.View(viewFn); err != nil {
				t.Fatal(err)
			}

			if !freshHandles {
				if allocs := testing.AllocsPerRun(100, func() {
					if err := db.View(viewFn); err != nil {
						t.Fatal(err)
					}
				}); allocs != 0 {
					t.Fatalf("warm single-process DB.View(%d trees) allocated %.2f objects/op, want 0", tc.trees, allocs)
				}
				if allocs := testing.AllocsPerRun(100, func() {
					if err := sn.View(viewFn); err != nil {
						t.Fatal(err)
					}
				}); allocs != 0 {
					t.Fatalf("warm single-process Snapshot.View(%d trees) allocated %.2f objects/op, want 0", tc.trees, allocs)
				}

				noopWrite := func(*Tx) error { return nil }
				baseAllocs := testing.AllocsPerRun(50, func() {
					if err := db.Update(nil, noopWrite); err != nil {
						t.Fatal(err)
					}
				})
				ctxAllocs := testing.AllocsPerRun(50, func() {
					if err := db.Update(context.Background(), noopWrite); err != nil {
						t.Fatal(err)
					}
				})
				if ctxAllocs > baseAllocs {
					t.Fatalf("Update(Background) allocated %.2f objects/op > Update(nil) %.2f", ctxAllocs, baseAllocs)
				}
			}
			_ = sn.Close()

			if err := db.UpdateScoped(context.Background(), []string{treeNames[0]}, func(tx *Tx) error {
				tr, err := tx.Tree(treeNames[0])
				if err != nil {
					return err
				}
				return tr.Put([]byte("k/extra"), []byte("val"))
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Checkpoint(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.CompactStep(context.Background(), 8); err != nil {
				t.Fatal(err)
			}
			if _, err := db.DefragStep(context.Background(), 8); err != nil {
				t.Fatal(err)
			}
			if _, err := db.SweepLeaked(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Scrub(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.WaitCommit(context.Background(), 0); err != nil {
				t.Fatal(err)
			}
			assertSingleStoreFile("after all operations")

			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			assertSingleStoreFile("after Close")
		})
	}
}

// TestCrossProcessSlotCacheBitrotAndRPLChurn verifies that mapped-slot reading
// (readSlotsFast) and Coordinator.verifiedSlots caching across plain and
// XAES-256-GCM stores never serve stale metadata across multi-handle churn,
// RPL multi-segment retirement/compaction, or on-disk meta-slot bitrot.
func TestCrossProcessSlotCacheBitrotAndRPLChurn(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x5A}, 32)
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{name: "plain", key: nil},
		{name: "encrypted", key: encKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cp-cache.pando")
			cpOpt := Options{
				EncryptionKey: tc.key,
				CrossProcess:  &CrossProcessOptions{MaxReaders: 16, RetryInterval: 5 * time.Millisecond},
			}
			trees := []string{"refs", "layeridx", "mounts", "uppers", "localimages", "ops", "gc"}

			h0, err := Create(path, cpOpt, func(tx *Tx) error {
				for _, name := range trees {
					if _, err := tx.CreateTree(name, TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated}); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer h0.Close()

			h1, err := Open(path, cpOpt)
			if err != nil {
				t.Fatal(err)
			}
			defer h1.Close()

			h2, err := Open(path, cpOpt)
			if err != nil {
				t.Fatal(err)
			}
			defer h2.Close()

			handles := []*DB{h0, h1, h2}
			payload := bytes.Repeat([]byte{'x'}, 512)

			for step := range 15 {
				writer := handles[step%len(handles)]
				reader := handles[(step+1)%len(handles)]
				if err := writer.Update(context.Background(), func(tx *Tx) error {
					tr, err := tx.Tree(trees[step%len(trees)])
					if err != nil {
						return err
					}
					for k := range 40 {
						if err := tr.Put(fmt.Appendf(nil, "s%02d/k%03d", step, k), payload); err != nil {
							return err
						}
					}
					if step >= 2 {
						prevTr, err := tx.Tree(trees[(step-2)%len(trees)])
						if err != nil {
							return err
						}
						if err := prevTr.DeleteRange(
							fmt.Appendf(nil, "s%02d/", step-2),
							fmt.Appendf(nil, "s%02d/~", step-2),
						); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatalf("step %d Update: %v", step, err)
				}

				if err := reader.Update(context.Background(), func(*Tx) error { return nil }); err != nil {
					t.Fatalf("step %d noop Update: %v", step, err)
				}
				if step%5 == 4 {
					if _, err := reader.CompactStep(context.Background(), 32); err != nil {
						t.Fatalf("step %d CompactStep: %v", step, err)
					}
					if err := handles[(step+2)%len(handles)].Checkpoint(context.Background()); err != nil {
						t.Fatalf("step %d Checkpoint: %v", step, err)
					}
				}

				for range 2 {
					if err := reader.View(func(tx *Tx) error {
						names, err := tx.Trees(nil, nil)
						if err != nil {
							return err
						}
						want := slices.Clone(trees)
						slices.Sort(want)
						if !slices.Equal(names, want) {
							return fmt.Errorf("trees = %v, want %v", names, want)
						}
						tr, err := tx.Tree(trees[step%len(trees)])
						if err != nil {
							return err
						}
						v, ok, err := tr.Get(fmt.Appendf(nil, "s%02d/k000", step))
						if err != nil || !ok || !bytes.Equal(v, payload) {
							return fmt.Errorf("step %d reader missed fresh write", step)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
			}

			for i, h := range handles {
				if swept, err := h.SweepLeaked(context.Background()); err != nil || swept != 0 {
					t.Fatalf("h%d SweepLeaked = (%d, %v)", i, swept, err)
				}
				if rep, err := h.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
					t.Fatalf("h%d Scrub = (%+v, %v)", i, rep, err)
				}
			}

			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, off := range []int64{88, file.SlotBOffset + 88} {
				var b [1]byte
				if _, err := f.ReadAt(b[:], off); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				b[0] ^= 0xFF
				if _, err := f.WriteAt(b[:], off); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
			}
			_ = f.Close()

			if err := h1.View(func(*Tx) error { return nil }); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
				t.Fatalf("h1.View after dual-slot bitrot with warm cache = %v, want ErrCorrupt+ErrDigest", err)
			}
			if _, err := h1.p.ReadDurableSeq(); !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) {
				t.Fatalf("h1.ReadDurableSeq after dual-slot bitrot with warm cache = %v, want ErrCorrupt+ErrDigest", err)
			}
		})
	}
}
