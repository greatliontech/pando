package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
	"pgregory.net/rapid"
)

func mkdirAllProp(dir string) error {
	return os.MkdirAll(dir, 0o755)
}

func genValidTreeConfig(t *rapid.T, label string) TreeConfig {
	branch := BranchLayout(rapid.IntRange(0, 2).Draw(t, label+".branch"))
	exp := rapid.SampledFrom([]int{0, 1, 2, 3, 4}).Draw(t, label+".exp")
	if testing.Short() && exp >= 2 {
		exp = 1
	}
	cfg := TreeConfig{
		SuffixWidth: rapid.SampledFrom([]int{0, 4, 8, 13}).Draw(t, label+".sfx"),
		GroupTarget: rapid.SampledFrom([]int{0, 2, 8, 16}).Draw(t, label+".gt"),
		Leaf:        LeafLayout(rapid.IntRange(0, 1).Draw(t, label+".leaf")),
		Branch:      branch,
		NodeSize:    NodeSize(exp),
	}
	if branch == BranchBuffered {
		cfg.BufferFence = rapid.Bool().Draw(t, label+".fence")
		cfg.SidecarDepth = uint8(rapid.IntRange(0, 2).Draw(t, label+".sidecar"))
		cfg.Drain = DrainPolicy(rapid.IntRange(0, 1).Draw(t, label+".drain"))
	}
	return cfg
}

// TestPropDBMultiTreeSnapshotMaintAndClone exercises root pando.DB across
// Anchored/every-commit sync, checksums on/off, multi-tree CreateTree/DropTree/
// DropTreeLenient, Snapshot isolation, CloneTo, CompactStep, DefragStep, Scrub,
// SweepLeaked, unit attribution, and Close+Open recovery against a reference model.
func TestPropDBMultiTreeSnapshotMaintAndClone(t *testing.T) {
	baseDir := t.TempDir()
	var iter int
	rapid.Check(t, func(t *rapid.T) {
		if testing.Short() && rapid.IntRange(0, 2).Draw(t, "shortSample") != 0 {
			return
		}
		opt := Options{
			Anchored:     rapid.Bool().Draw(t, "anchored"),
			NoChecksums:  rapid.Bool().Draw(t, "noChecksums"),
			WriteWindows: rapid.SampledFrom([]WriteWindowPolicy{WriteWindowsOff, WriteWindowsAuto}).Draw(t, "windows"),
		}
		iter++
		dir := filepath.Join(baseDir, fmt.Sprintf("run-%d", iter))
		if err := mkdirAllProp(dir); err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		path := filepath.Join(dir, "prop.pando")

		t0Cfg := genValidTreeConfig(t, "t0")
		db, err := Create(path, opt, func(tx *Tx) error {
			_, err := tx.CreateTree("t0", t0Cfg)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = db.Close()
			}
		}()

		normalizeCfg := func(c TreeConfig) TreeConfig {
			if c.GroupTarget == 0 {
				c.GroupTarget = 16
			}
			return c
		}
		curTrees := map[string]map[string]string{
			"t0": {},
		}
		curConfigs := map[string]TreeConfig{
			"t0": normalizeCfg(t0Cfg),
		}
		cloneTrees := func(src map[string]map[string]string) map[string]map[string]string {
			out := make(map[string]map[string]string, len(src))
			for tn, kv := range src {
				out[tn] = maps.Clone(kv)
			}
			return out
		}

		type pinnedView struct {
			snap  *Snapshot
			state map[string]map[string]string
		}
		var pins []pinnedView
		defer func() {
			for _, pv := range pins {
				_ = pv.snap.Close()
			}
		}()

		verifyTx := func(tx *Tx, want map[string]map[string]string, checkCfgs bool) error {
			names, err := tx.Trees(nil, nil)
			if err != nil {
				return err
			}
			wantNames := slices.Sorted(maps.Keys(want))
			if !slices.Equal(names, wantNames) {
				return fmt.Errorf("Trees=%v, want %v", names, wantNames)
			}
			for _, tn := range wantNames {
				tr, err := tx.Tree(tn)
				if err != nil {
					return err
				}
				if checkCfgs && tr.Config() != curConfigs[tn] {
					return fmt.Errorf("tree %s Config=%+v, want %+v", tn, tr.Config(), curConfigs[tn])
				}
				got := map[string]string{}
				c := tr.Cursor()
				for ok := c.First(); ok; ok = c.Next() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					got[string(c.Key())] = string(v)
				}
				if c.Err() != nil {
					return c.Err()
				}
				if !maps.Equal(got, want[tn]) {
					return fmt.Errorf("tree %s keys=%d, want %d", tn, len(got), len(want[tn]))
				}
				est, err := tr.EstimateSpan(nil, nil)
				if err != nil {
					return err
				}
				if (len(want[tn]) == 0 && est != 0) || (len(want[tn]) > 0 && est != 1) {
					return fmt.Errorf("tree %s EstimateSpan(nil,nil)=%v (keys=%d)", tn, est, len(want[tn]))
				}
				var revKeys []string
				for ok := c.Last(); ok; ok = c.Prev() {
					revKeys = append(revKeys, string(c.Key()))
				}
				if c.Err() != nil {
					return c.Err()
				}
				slices.Reverse(revKeys)
				if !slices.Equal(revKeys, slices.Sorted(maps.Keys(want[tn]))) {
					return fmt.Errorf("tree %s reverse Cursor mismatch (%d vs %d)", tn, len(revKeys), len(want[tn]))
				}
				if checkCfgs && curConfigs[tn].SuffixWidth > 0 {
					sw := curConfigs[tn].SuffixWidth
					minB := make([]byte, sw)
					maxB := bytes.Repeat([]byte{'5'}, sw)
					c.SetSuffixBounds(minB, maxB)
					var gotLog []string
					for ok := c.First(); ok; ok = c.NextLogical() {
						gotLog = append(gotLog, string(c.Key()))
					}
					if c.Err() != nil {
						return c.Err()
					}
					var wantLog []string
					for _, wk := range slices.Sorted(maps.Keys(want[tn])) {
						if len(wk) < sw {
							continue
						}
						sfx := []byte(wk)[len(wk)-sw:]
						if bytes.Compare(sfx, minB) < 0 || bytes.Compare(sfx, maxB) > 0 {
							continue
						}
						if len(wantLog) == 0 || !node.SameLogicalKey([]byte(wantLog[len(wantLog)-1]), []byte(wk), sw) {
							wantLog = append(wantLog, wk)
						}
					}
					if !slices.Equal(gotLog, wantLog) {
						return fmt.Errorf("tree %s SetSuffixBounds+NextLogical got=%q, want=%q", tn, gotLog, wantLog)
					}
				}
			}
			return nil
		}

		nSteps := rapid.IntRange(8, 18).Draw(t, "steps")
		for step := 0; step < nSteps; step++ {
			op := rapid.IntRange(0, 7).Draw(t, fmt.Sprintf("op%d", step))
			switch op {
			case 0, 1, 2:
				// Mutate an existing tree (Put inline/empty/overflow, burst Put, Load, Delete, DeleteRange, UpdateScoped).
				if len(curTrees) == 0 {
					continue
				}
				names := slices.Sorted(maps.Keys(curTrees))
				tn := names[rapid.IntRange(0, len(names)-1).Draw(t, fmt.Sprintf("tn%d", step))]
				subOp := rapid.IntRange(0, 5).Draw(t, fmt.Sprintf("sub%d", step))
				useScoped := rapid.Bool().Draw(t, fmt.Sprintf("scoped%d", step))
				runMut := func(fn func(*Tx) error) error {
					return db.Update(context.Background(), fn)
				}
				if useScoped {
					runMut = func(fn func(*Tx) error) error {
						return db.UpdateScoped(context.Background(), []string{tn}, fn)
					}
				}
				kIdx := rapid.IntRange(0, 15).Draw(t, fmt.Sprintf("k%d", step))
				var k string
				if kIdx == 0 {
					k = ""
				} else {
					k = fmt.Sprintf("row/%02d/%013d", kIdx, kIdx%3)
				}
				val := fmt.Sprintf("v/%d/%d", step, kIdx)
				if rapid.IntRange(0, 5).Draw(t, fmt.Sprintf("big%d", step)) == 0 {
					val = string(bytes.Repeat([]byte{byte('A' + step%26)}, 4300))
				}
				if err := runMut(func(tx *Tx) error {
					tr, err := tx.Tree(tn)
					if err != nil {
						return err
					}
					switch subOp {
					case 0, 1:
						return tr.Put([]byte(k), []byte(val))
					case 2:
						_, err := tr.Delete([]byte(k))
						return err
					case 3:
						return tr.DeleteRange([]byte("row/04/"), []byte("row/09/"))
					case 4:
						for b := 0; b < 14; b++ {
							bk := fmt.Appendf(nil, "row/%02d/%013d", b+1, (step+b)%7)
							bv := bytes.Repeat([]byte{byte('a' + (step+b)%26)}, 160)
							if err := tr.Put(bk, bv); err != nil {
								return err
							}
						}
						return nil
					default:
						sortedKeys := slices.Sorted(maps.Keys(curTrees[tn]))
						idx := 0
						return tr.Load(func() ([]byte, []byte, bool, error) {
							if idx >= len(sortedKeys) {
								return nil, nil, false, nil
							}
							lk := sortedKeys[idx]
							idx++
							return []byte(lk), []byte(curTrees[tn][lk]), true, nil
						})
					}
				}); err != nil {
					t.Fatalf("Update step %d: %v", step, err)
				}
				switch subOp {
				case 0, 1:
					curTrees[tn][k] = val
				case 2:
					delete(curTrees[tn], k)
				case 3:
					for ek := range curTrees[tn] {
						if ek >= "row/04/" && ek < "row/09/" {
							delete(curTrees[tn], ek)
						}
					}
				case 4:
					for b := 0; b < 14; b++ {
						bk := fmt.Sprintf("row/%02d/%013d", b+1, (step+b)%7)
						bv := string(bytes.Repeat([]byte{byte('a' + (step+b)%26)}, 160))
						curTrees[tn][bk] = bv
					}
				}

			case 3:
				// Create or drop a tree (exercising both DropTree and DropTreeLenient).
				cand := rapid.SampledFrom([]string{"t0", "t1", "t2"}).Draw(t, fmt.Sprintf("cand%d", step))
				if _, exists := curTrees[cand]; !exists {
					cfg := genValidTreeConfig(t, fmt.Sprintf("cfg%d", step))
					if err := db.Update(context.Background(), func(tx *Tx) error {
						_, err := tx.CreateTree(cand, cfg)
						return err
					}); err != nil {
						t.Fatalf("CreateTree(%s): %v", cand, err)
					}
					curTrees[cand] = map[string]string{}
					curConfigs[cand] = normalizeCfg(cfg)
				} else if len(curTrees) > 1 {
					lenient := rapid.Bool().Draw(t, fmt.Sprintf("lenient%d", step))
					if err := db.Update(context.Background(), func(tx *Tx) error {
						if lenient {
							rep, err := tx.DropTreeLenient(cand)
							if err != nil {
								return err
							}
							if len(rep.Faults) != 0 {
								return fmt.Errorf("clean tree lenient drop faults: %v", rep.Faults)
							}
							return nil
						}
						return tx.DropTree(cand)
					}); err != nil {
						t.Fatalf("Drop(%s): %v", cand, err)
					}
					delete(curTrees, cand)
					delete(curConfigs, cand)
				}

			case 4:
				// Snapshot pin or release.
				if len(pins) < 3 && rapid.Bool().Draw(t, fmt.Sprintf("pinAct%d", step)) {
					sn, err := db.Snapshot()
					if err != nil {
						t.Fatal(err)
					}
					pins = append(pins, pinnedView{snap: sn, state: cloneTrees(curTrees)})
				} else if len(pins) > 0 {
					idx := rapid.IntRange(0, len(pins)-1).Draw(t, fmt.Sprintf("unpin%d", step))
					if err := pins[idx].snap.Close(); err != nil {
						t.Fatal(err)
					}
					pins = append(pins[:idx], pins[idx+1:]...)
				}

			case 5:
				// Online CompactStep or DefragStep.
				if rapid.Bool().Draw(t, fmt.Sprintf("maintKind%d", step)) {
					if _, err := db.CompactStep(context.Background(), 8); err != nil {
						t.Fatalf("CompactStep: %v", err)
					}
				} else {
					if _, err := db.DefragStep(context.Background(), 8); err != nil {
						t.Fatalf("DefragStep: %v", err)
					}
				}

			case 6:
				if err := db.Checkpoint(context.Background()); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}

			case 7:
				// Scrub + unit-attribution sum invariant (REQ-format-unit-attribution).
				rep, err := db.Scrub(context.Background())
				if err != nil || len(rep.Faults) != 0 {
					t.Fatalf("Scrub err=%v faults=%v", err, rep.Faults)
				}
				st := db.Stats()
				ts := db.TreeStats()
				for tn, uk := range ts.TreeUnitKinds {
					sum := uk.Leaf + uk.Branch + uk.Sidecar + uk.Overflow + uk.Bulk
					if ts.TreeUnits[tn] != sum {
						t.Fatalf("tree %s TreeUnits=%d != kind sum %d (%+v)", tn, ts.TreeUnits[tn], sum, uk)
					}
					if _, live := curTrees[tn]; !live {
						t.Fatalf("dropped tree %s retained in TreeStats.TreeUnits", tn)
					}
				}
				if ts.DroppedTreeUnits != ts.DroppedTreeUnitKinds.Total() || st.DroppedTreeUnits != st.DroppedTreeUnitKinds.Total() ||
					ts.DroppedTreeUnits != st.DroppedTreeUnits || ts.DroppedTreeUnitKinds != st.DroppedTreeUnitKinds {
					t.Fatalf("DroppedTreeUnits sum mismatch: Stats=%+v TreeStats=%+v", st.DroppedTreeUnitKinds, ts.DroppedTreeUnitKinds)
				}
				rk := st.RegistryUnitKinds
				if st.RegistryUnits != rk.Leaf+rk.Branch+rk.Sidecar+rk.Overflow+rk.Bulk || ts.RegistryUnits != ts.RegistryUnitKinds.Total() ||
					ts.RegistryUnits != st.RegistryUnits || ts.RegistryUnitKinds != st.RegistryUnitKinds {
					t.Fatalf("RegistryUnits=%d != kind sum (%+v)", st.RegistryUnits, rk)
				}
				if ts.RPLUnits != st.RPLUnits || ts.RPLUnits != db.p.RPLUnits() {
					t.Fatalf("RPLUnits mismatch: Stats=%d TreeStats=%d pager=%d", st.RPLUnits, ts.RPLUnits, db.p.RPLUnits())
				}
			}

			if err := db.View(func(tx *Tx) error { return verifyTx(tx, curTrees, true) }); err != nil {
				t.Fatalf("live View step %d: %v", step, err)
			}
			for pi, pv := range pins {
				if err := pv.snap.View(func(tx *Tx) error { return verifyTx(tx, pv.state, false) }); err != nil {
					t.Fatalf("pinned Snapshot[%d] step %d: %v", pi, step, err)
				}
			}
		}

		// Verify Snapshot.CloneTo + SweepLeaked + Close/Open reopen!
		sn, err := db.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		clonePath := filepath.Join(dir, "cloned.pando")
		if err := sn.CloneTo(context.Background(), clonePath); err != nil {
			_ = sn.Close()
			t.Fatalf("CloneTo: %v", err)
		}
		_ = sn.Close()
		for _, pv := range pins {
			_ = pv.snap.Close()
		}
		pins = nil

		if err := db.Checkpoint(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := db.SweepLeaked(context.Background()); err != nil {
			t.Fatalf("SweepLeaked: %v", err)
		}
		closed = true
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopened, err := Open(path, opt)
		if err != nil {
			t.Fatalf("reopen Open: %v", err)
		}
		defer reopened.Close()
		if err := reopened.View(func(tx *Tx) error { return verifyTx(tx, curTrees, true) }); err != nil {
			t.Fatalf("reopened View: %v", err)
		}

		clonedDB, err := Open(clonePath, Options{WriteWindows: WriteWindowsOff})
		if err != nil {
			t.Fatalf("open clone: %v", err)
		}
		defer clonedDB.Close()
		if err := clonedDB.View(func(tx *Tx) error { return verifyTx(tx, curTrees, true) }); err != nil {
			t.Fatalf("cloned View: %v", err)
		}
	})
}

// TestPropGroupCommitBatchEquivalence uses rapid to draw multi-closure batches
// mixing disjoint/intersecting/empty UpdateScoped and unscoped Update calls
// with errors, panics, out-of-scope writes, and poisoned Load rollbacks,
// proving exact equivalence to arrival-ordered serial execution.
func TestPropGroupCommitBatchEquivalence(t *testing.T) {
	baseDir := t.TempDir()
	var iter int
	rapid.Check(t, func(t *rapid.T) {
		if testing.Short() && rapid.IntRange(0, 2).Draw(t, "shortBatch") != 0 {
			return
		}
		iter++
		dir := filepath.Join(baseDir, fmt.Sprintf("batch-%d", iter))
		if err := mkdirAllProp(dir); err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)

		withCheckpoint := rapid.Bool().Draw(t, "withCheckpoint")
		nClosures := rapid.IntRange(3, 8).Draw(t, "nClosures")
		specs := make([]batchEquivSpec, nClosures)
		for i := 0; i < nClosures; i++ {
			specs[i] = batchEquivSpec{
				scopeKind: rapid.IntRange(0, 6).Draw(t, fmt.Sprintf("sk%d", i)),
				behavior:  rapid.IntRange(0, 7).Draw(t, fmt.Sprintf("bh%d", i)),
				keyIdx:    rapid.IntRange(0, 7).Draw(t, fmt.Sprintf("ki%d", i)),
				idx:       i,
			}
		}
		hasOOS := false
		for _, sp := range specs {
			if sp.scopeKind == 4 || (sp.behavior == 4 && sp.scopeKind <= 3) {
				hasOOS = true
				break
			}
		}
		if !hasOOS {
			specs[0].scopeKind = 0
			specs[0].behavior = 4
		}
		runBatchEquivalence(t, dir, specs, withCheckpoint)
	})
}

type testFataller interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}

type batchEquivSpec struct {
	scopeKind int // 0=a, 1=b, 2=c, 3={a,b}, 4=empty[], 5=unscoped, 6={dyn}
	behavior  int // 0=Put, 1=Delete, 2=returnErr, 3=panic, 4=outOfScope, 5=poisonLoad, 6=DeleteRange, 7=CreateAndDropDyn
	keyIdx    int
	idx       int
}

func runBatchEquivalence(t testFataller, dir string, specs []batchEquivSpec, withCheckpoint bool) {
	t.Helper()
	treeNames := []string{"a", "b", "c"}
	treeCfgs := map[string]TreeConfig{
		"a": {},
		"b": {Leaf: LeafSegregated, Branch: BranchSegregated},
		"c": {Leaf: LeafInterleaved, Branch: BranchBuffered, BufferFence: true, SidecarDepth: 1},
	}
	initFn := func(tx *Tx) error {
		donor, err := tx.CreateTree("donor", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 36; i++ {
			if err := donor.Put(fmt.Appendf(nil, "donor/%03d", i), bytes.Repeat([]byte{'d'}, 180)); err != nil {
				return err
			}
		}
		for _, n := range treeNames {
			tr, err := tx.CreateTree(n, treeCfgs[n])
			if err != nil {
				return err
			}
			// Seed multi-leaf initial state across plain, segregated, and buffered layouts.
			for i := 0; i < 8; i++ {
				if err := tr.Put(fmt.Appendf(nil, "k/%d", i), fmt.Appendf(nil, "init/%s/%d", n, i)); err != nil {
					return err
				}
			}
			for i := 0; i < 20; i++ {
				if err := tr.Put(fmt.Appendf(nil, "seed/%03d", i), bytes.Repeat([]byte{byte('a' + i%26)}, 180)); err != nil {
					return err
				}
			}
		}
		pin, err := tx.CreateTree("z_pin", TreeConfig{})
		if err != nil {
			return err
		}
		return pin.Put([]byte("tail"), []byte("1"))
	}
	dbBatch, err := Create(filepath.Join(dir, "batch.pando"), Options{Anchored: true, WriteWindows: WriteWindowsOff}, initFn)
	if err != nil {
		t.Fatal(err)
	}
	defer dbBatch.Close()

	dbSerial, err := Create(filepath.Join(dir, "serial.pando"), Options{Anchored: true, WriteWindows: WriteWindowsOff}, initFn)
	if err != nil {
		t.Fatal(err)
	}
	defer dbSerial.Close()

	// Drop "donor" and Checkpoint on both stores so the RPL holds eligible retired runs
	// for FIFO reuse across co-batched closures and savepoint rollbacks.
	for _, d := range []*DB{dbBatch, dbSerial} {
		if err := d.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree("donor")
		}); err != nil {
			t.Fatal(err)
		}
		if err := d.Checkpoint(context.Background()); err != nil {
			t.Fatal(err)
		}
	}

	scopeFor := func(sp batchEquivSpec) (bool, []string) {
		switch sp.scopeKind {
		case 0:
			return true, []string{"a"}
		case 1:
			return true, []string{"b"}
		case 2:
			return true, []string{"c"}
		case 3:
			return true, []string{"a", "b"}
		case 4:
			return true, []string{}
		case 6:
			return true, []string{fmt.Sprintf("dyn_%d", sp.idx)}
		default:
			return false, nil
		}
	}
	targetTree := func(sk int) string {
		switch sk {
		case 1:
			return "b"
		case 2:
			return "c"
		default:
			return "a"
		}
	}

	var orderMu sync.Mutex
	treeOrder := map[string][]int{}
	activeTree := map[string]*atomic.Int32{
		"a": {}, "b": {}, "c": {},
	}
	errAbort := errors.New("abort closure")
	var violOnce sync.Once
	var contractViol error
	recordViol := func(e error) {
		violOnce.Do(func() { contractViol = e })
	}

	makeFn := func(sp batchEquivSpec, calls *atomic.Int32, recOrder bool) func(*Tx) error {
		return func(tx *Tx) error {
			calls.Add(1)
			if sp.scopeKind == 4 {
				tr, err := tx.Tree("a")
				if err != nil {
					return err
				}
				if werr := tr.Put([]byte("x"), []byte("y")); !errors.Is(werr, ErrOutOfScope) {
					recordViol(fmt.Errorf("empty scope Put=%v, want ErrOutOfScope", werr))
				}
				if _, cerr := tx.CreateTree("forbidden_tree", TreeConfig{}); !errors.Is(cerr, ErrOutOfScope) {
					recordViol(fmt.Errorf("empty scope CreateTree=%v, want ErrOutOfScope", cerr))
				}
				return nil
			}
			scoped, sc := scopeFor(sp)
			if recOrder {
				for _, tn := range treeNames {
					if !scoped || slices.Contains(sc, tn) {
						if n := activeTree[tn].Add(1); n != 1 {
							recordViol(fmt.Errorf("concurrent overlapping execution on tree %q (active=%d)", tn, n))
						}
					}
				}
				defer func() {
					for _, tn := range treeNames {
						if !scoped || slices.Contains(sc, tn) {
							activeTree[tn].Add(-1)
						}
					}
				}()
				orderMu.Lock()
				for _, tn := range treeNames {
					if !scoped || slices.Contains(sc, tn) {
						treeOrder[tn] = append(treeOrder[tn], sp.idx)
					}
				}
				orderMu.Unlock()
			}
			if sp.scopeKind == 6 || sp.behavior == 7 {
				dynName := fmt.Sprintf("dyn_%d", sp.idx)
				if scoped && !slices.Contains(sc, dynName) {
					if _, cerr := tx.CreateTree(dynName, TreeConfig{}); !errors.Is(cerr, ErrOutOfScope) {
						recordViol(fmt.Errorf("out-of-scope CreateTree(%s)=%v, want ErrOutOfScope", dynName, cerr))
					}
					return nil
				}
				dtr, cerr := tx.CreateTree(dynName, TreeConfig{})
				if cerr != nil {
					return cerr
				}
				if err := dtr.Put([]byte("dk"), fmt.Appendf(nil, "dv/%d", sp.idx)); err != nil {
					return err
				}
				switch sp.keyIdx % 3 {
				case 0:
					if err := tx.DropTree(dynName); err != nil {
						return err
					}
				case 1:
					if rep, err := tx.DropTreeLenient(dynName); err != nil {
						return err
					} else if len(rep.Faults) != 0 {
						return fmt.Errorf("unexpected lenient drop faults: %v", rep.Faults)
					}
				}
				if sp.behavior == 2 {
					return errAbort
				}
				if sp.behavior == 3 {
					panic("dyn closure panic")
				}
				return nil
			}
			tr, err := tx.Tree(targetTree(sp.scopeKind))
			if err != nil {
				return err
			}
			k := fmt.Appendf(nil, "k/%d", sp.keyIdx)
			v := fmt.Appendf(nil, "v/%d", sp.idx)
			// Exercise correlated Get hints and live write-tx Cursor reads under RPL reuse & savepoints.
			for off := 0; off < 2; off++ {
				if _, _, gerr := tr.Get(fmt.Appendf(nil, "k/%d", (sp.keyIdx+off)%8)); gerr != nil {
					return gerr
				}
			}
			cur := tr.Cursor()
			if cur.SeekGE(k) {
				if _, verr := cur.Value(); verr != nil {
					return verr
				}
				if cur.Next() {
					if _, verr := cur.Value(); verr != nil {
						return verr
					}
				}
			}
			if cerr := cur.Err(); cerr != nil {
				return cerr
			}
			putScoped := func() error {
				if sp.scopeKind == 3 {
					tb, err := tx.Tree("b")
					if err != nil {
						return err
					}
					pa, _, err := tr.Get(k)
					if err != nil {
						return err
					}
					pb, _, err := tb.Get(k)
					if err != nil {
						return err
					}
					joint := fmt.Appendf(nil, "%s|a=%s|b=%s", v, pa, pb)
					if err := tb.Put(k, joint); err != nil {
						return err
					}
					return tr.Put(k, joint)
				}
				return tr.Put(k, v)
			}
			switch sp.behavior {
			case 0:
				return putScoped()
			case 1:
				if sp.scopeKind == 3 {
					tb, err := tx.Tree("b")
					if err != nil {
						return err
					}
					if _, err := tb.Delete(k); err != nil {
						return err
					}
				}
				_, err := tr.Delete(k)
				return err
			case 2:
				_ = tr.Put(k, []byte("rollback-err"))
				if sp.scopeKind == 3 {
					if tb, err := tx.Tree("b"); err == nil {
						_ = tb.Put(k, []byte("rollback-err-b"))
					}
				}
				return errAbort
			case 3:
				_ = tr.Put(k, []byte("rollback-panic"))
				if sp.scopeKind == 3 {
					if tb, err := tx.Tree("b"); err == nil {
						_ = tb.Put(k, []byte("rollback-panic-b"))
					}
				}
				panic("closure panic")
			case 4:
				if sp.scopeKind <= 3 {
					other := "c"
					if sp.scopeKind == 2 {
						other = "a"
					}
					otr, err := tx.Tree(other)
					if err != nil {
						return err
					}
					if werr := otr.Put([]byte("bad"), []byte("bad")); !errors.Is(werr, ErrOutOfScope) {
						recordViol(fmt.Errorf("out-of-scope Put=%v, want ErrOutOfScope", werr))
					}
				}
				return putScoped()
			case 6:
				lo := fmt.Appendf(nil, "k/%d", min(sp.keyIdx, 3))
				hi := fmt.Appendf(nil, "k/%d", max(sp.keyIdx, 5))
				if sp.keyIdx%2 == 0 {
					// Collapse multi-leaf seeded tree down to at most one leaf!
					lo, hi = []byte("k/2"), []byte("z")
				}
				if sp.scopeKind == 3 {
					tb, err := tx.Tree("b")
					if err != nil {
						return err
					}
					if err := tb.DeleteRange(lo, hi); err != nil {
						return err
					}
				}
				return tr.DeleteRange(lo, hi)
			default:
				n := 0
				_ = tr.Load(func() ([]byte, []byte, bool, error) {
					n++
					if n == 1 {
						return []byte("z"), []byte("1"), true, nil
					}
					return []byte("a"), []byte("2"), true, nil
				})
				return nil
			}
		}
	}

	release, stalled := stallCommitter(dbBatch)
	defer func() {
		release()
		<-stalled
	}()

	waitWriteQ := func(want int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for len(dbBatch.writeq) < want {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for writeq len >= %d (got %d)", want, len(dbBatch.writeq))
			}
			runtime.Gosched()
		}
	}

	batchCalls := make([]atomic.Int32, len(specs))
	batchErrs := make([]error, len(specs))
	batchPanics := make([]any, len(specs))
	var wg sync.WaitGroup
	for i, sp := range specs {
		wg.Add(1)
		go func(i int, sp batchEquivSpec) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					batchPanics[i] = r
				}
			}()
			scoped, sc := scopeFor(sp)
			fn := makeFn(sp, &batchCalls[i], true)
			if scoped {
				batchErrs[i] = dbBatch.UpdateScoped(context.Background(), sc, fn)
			} else {
				batchErrs[i] = dbBatch.Update(context.Background(), fn)
			}
		}(i, sp)
		waitWriteQ(i + 1)
	}
	var ckptWG sync.WaitGroup
	var ckptErr error
	if withCheckpoint {
		ckptWG.Add(1)
		go func() {
			defer ckptWG.Done()
			ckptErr = dbBatch.Checkpoint(context.Background())
		}()
		waitWriteQ(len(specs) + 1)
	}
	release()
	<-stalled
	wg.Wait()
	ckptWG.Wait()
	if ckptErr != nil {
		t.Fatalf("co-batched Checkpoint failed: %v", ckptErr)
	}
	if contractViol != nil {
		t.Fatal(contractViol)
	}

	serialCalls := make([]atomic.Int32, len(specs))
	for i, sp := range specs {
		if got := batchCalls[i].Load(); got != 1 {
			t.Fatalf("closure %d ran %d times, want 1", i, got)
		}
		var serErr error
		var serPanic any
		func() {
			defer func() {
				if r := recover(); r != nil {
					serPanic = r
				}
			}()
			scoped, sc := scopeFor(sp)
			fn := makeFn(sp, &serialCalls[i], false)
			if scoped {
				serErr = dbSerial.UpdateScoped(context.Background(), sc, fn)
			} else {
				serErr = dbSerial.Update(context.Background(), fn)
			}
		}()
		if got := serialCalls[i].Load(); got != 1 {
			t.Fatalf("serial closure %d ran %d times, want 1", i, got)
		}
		if (batchPanics[i] != nil) != (serPanic != nil) {
			t.Fatalf("closure %d panic mismatch: batch=%v serial=%v", i, batchPanics[i], serPanic)
		}
		if (batchErrs[i] != nil) != (serErr != nil) {
			t.Fatalf("closure %d err mismatch: batch=%v serial=%v", i, batchErrs[i], serErr)
		}
	}
	for tn, ord := range treeOrder {
		if !slices.IsSorted(ord) {
			t.Fatalf("tree %s intersecting arrival order violated: %v", tn, ord)
		}
	}
	dump := func(d *DB) map[string]map[string]string {
		out := map[string]map[string]string{}
		if err := d.View(func(tx *Tx) error {
			allNames, err := tx.Trees(nil, nil)
			if err != nil {
				return err
			}
			for _, tn := range allNames {
				tr, err := tx.Tree(tn)
				if err != nil {
					return err
				}
				kv := map[string]string{}
				c := tr.Cursor()
				for ok := c.First(); ok; ok = c.Next() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					kv[string(c.Key())] = string(v)
				}
				if err := c.Err(); err != nil {
					return err
				}
				out[tn] = kv
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	bState, sState := dump(dbBatch), dump(dbSerial)
	if !maps.EqualFunc(bState, sState, maps.Equal) {
		t.Fatalf("batch vs serial state diverged: batch=%v serial=%v", bState, sState)
	}
	for _, pair := range []struct {
		label string
		d     *DB
		live  map[string]map[string]string
	}{
		{"batch", dbBatch, bState},
		{"serial", dbSerial, sState},
	} {
		ts := pair.d.TreeStats()
		st := pair.d.Stats()
		if len(ts.TreeUnits) != len(ts.TreeUnitKinds) {
			t.Fatalf("%s TreeUnits len=%d != TreeUnitKinds len=%d", pair.label, len(ts.TreeUnits), len(ts.TreeUnitKinds))
		}
		for tn, u := range ts.TreeUnits {
			if _, ok := pair.live[tn]; !ok {
				t.Fatalf("%s non-live/rolled-back tree %q leaked into TreeStats.TreeUnits (%v)", pair.label, tn, ts.TreeUnits)
			}
			if got := ts.TreeUnitKinds[tn].Total(); got != u {
				t.Fatalf("%s tree %q TreeUnits=%d != TreeUnitKinds.Total()=%d", pair.label, tn, u, got)
			}
		}
		if ts.DroppedTreeUnits != ts.DroppedTreeUnitKinds.Total() || st.DroppedTreeUnits != ts.DroppedTreeUnits ||
			st.DroppedTreeUnitKinds != ts.DroppedTreeUnitKinds {
			t.Fatalf("%s dropped unit mismatch: Stats=%+v TreeStats=%+v", pair.label, st.DroppedTreeUnitKinds, ts.DroppedTreeUnitKinds)
		}
		if ts.RegistryUnits != ts.RegistryUnitKinds.Total() || st.RegistryUnits != ts.RegistryUnits ||
			st.RegistryUnitKinds != ts.RegistryUnitKinds || ts.RPLUnits != st.RPLUnits {
			t.Fatalf("%s registry/RPL unit mismatch: Stats=%+v TreeStats=%+v", pair.label, st, ts)
		}
	}
	assertScrubClean(t, dbBatch)
	assertScrubClean(t, dbSerial)
}

// TestDBContractBoundaryTable pins PrefixEnd, Options & TreeConfig validation,
// View ErrReadOnly refusals, and corrupt registry GroupTarget=0 refusal via
// deterministic tables.
func TestDBContractBoundaryTable(t *testing.T) {
	// 1. PrefixEnd truth table (including non-aliasing / non-mutation of input).
	pfxCases := []struct {
		name string
		in   []byte
		want []byte
	}{
		{"nil", nil, nil},
		{"empty", []byte{}, nil},
		{"all-0xff-1", []byte{0xff}, nil},
		{"all-0xff-3", []byte{0xff, 0xff, 0xff}, nil},
		{"zero-byte", []byte{0x00}, []byte{0x01}},
		{"ascii", []byte("abc"), []byte("abd")},
		{"trailing-0xff-carries", []byte{'a', 'b', 0xff, 0xff}, []byte{'a', 'c'}},
	}
	for _, pc := range pfxCases {
		t.Run("PrefixEnd/"+pc.name, func(t *testing.T) {
			orig := bytes.Clone(pc.in)
			got := PrefixEnd(pc.in)
			if !bytes.Equal(pc.in, orig) {
				t.Fatalf("PrefixEnd mutated input %x -> %x", orig, pc.in)
			}
			if (got == nil) != (pc.want == nil) || !bytes.Equal(got, pc.want) {
				t.Fatalf("PrefixEnd(%x) = %x, want %x", pc.in, got, pc.want)
			}
		})
	}

	// 2. Options validation table.
	for _, oc := range []struct {
		name string
		opt  Options
	}{
		{"neg-window-policy", Options{WriteWindows: WriteWindowPolicy(-1)}},
		{"unknown-window-policy", Options{WriteWindows: WriteWindowPolicy(99)}},
	} {
		t.Run("Options/"+oc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "badopt.pando")
			if db, err := Create(p, oc.opt, nil); err == nil {
				_ = db.Close()
				t.Fatalf("Create accepted invalid Options %+v", oc.opt)
			}
		})
	}

	// 3. TreeConfig validation table + View ErrReadOnly + corrupt registry GroupTarget=0.
	db, err := Create(filepath.Join(t.TempDir(), "contract.pando"), Options{WriteWindows: WriteWindowsOff}, func(tx *Tx) error {
		tr, err := tx.CreateTree("ok", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	badTreeCfgs := []struct {
		name string
		cfg  TreeConfig
	}{
		{"unknown-leaf", TreeConfig{Leaf: LeafLayout(9)}},
		{"unknown-branch", TreeConfig{Branch: BranchLayout(9)}},
		{"unknown-drain", TreeConfig{Branch: BranchBuffered, Drain: DrainPolicy(9)}},
		{"neg-suffix", TreeConfig{SuffixWidth: -1}},
		{"over-u16-suffix", TreeConfig{SuffixWidth: 70000}},
		{"neg-group-target", TreeConfig{GroupTarget: -1}},
		{"over-u8-group-target", TreeConfig{GroupTarget: 256}},
		{"exp-5", TreeConfig{NodeSize: NodeSize(5)}},
		{"fence-on-plain", TreeConfig{Branch: BranchPlain, BufferFence: true}},
		{"sidecar-on-segregated", TreeConfig{Branch: BranchSegregated, SidecarDepth: 1}},
		{"drain-fullest-on-plain", TreeConfig{Branch: BranchPlain, Drain: DrainFullest}},
	}
	for _, bc := range badTreeCfgs {
		t.Run("TreeConfig/"+bc.name, func(t *testing.T) {
			err := db.Update(context.Background(), func(tx *Tx) error {
				_, err := tx.CreateTree("bad", bc.cfg)
				return err
			})
			if err == nil || errors.Is(err, ErrCorrupt) {
				t.Fatalf("CreateTree(%+v) = %v, want non-ErrCorrupt config error", bc.cfg, err)
			}
		})
	}

	// 4. Every write verb inside View returns ErrReadOnly.
	if err := db.View(func(tx *Tx) error {
		if _, err := tx.CreateTree("ro", TreeConfig{}); !errors.Is(err, ErrReadOnly) {
			t.Fatalf("View CreateTree = %v, want ErrReadOnly", err)
		}
		if err := tx.DropTree("ok"); !errors.Is(err, ErrReadOnly) {
			t.Fatalf("View DropTree = %v, want ErrReadOnly", err)
		}
		if _, err := tx.DropTreeLenient("ok"); !errors.Is(err, ErrReadOnly) {
			t.Fatalf("View DropTreeLenient = %v, want ErrReadOnly", err)
		}
		tr, err := tx.Tree("ok")
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("x"), []byte("y")); !errors.Is(err, ErrReadOnly) {
			t.Fatalf("View Put = %v, want ErrReadOnly", err)
		}
		if _, err := tr.Delete([]byte("k")); !errors.Is(err, ErrReadOnly) {
			t.Fatalf("View Delete = %v, want ErrReadOnly", err)
		}
		if err := tr.DeleteRange(nil, nil); !errors.Is(err, ErrReadOnly) {
			t.Fatalf("View DeleteRange = %v, want ErrReadOnly", err)
		}
		if err := tr.Load(func() ([]byte, []byte, bool, error) { return nil, nil, false, nil }); !errors.Is(err, ErrReadOnly) {
			t.Fatalf("View Load = %v, want ErrReadOnly", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// 5. Corrupt registry record with GroupTarget == 0 is refused as ErrCorrupt + ErrStructure,
	// while Scrub reports 1 fault and continues verifying healthy "ok".
	if err := db.Update(context.Background(), func(tx *Tx) error {
		raw := tree.EncodeRegRecord(tree.RegRecord{
			GroupTarget: 0,
			LeafType:    node.PageLeafInterleaved,
			BranchType:  node.PageBranchPlain,
		})
		return tx.reg().Put([]byte("0badgt"), raw)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		_, err := tx.Tree("0badgt")
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
			t.Fatalf("tx.Tree(GroupTarget=0) = %v, want ErrCorrupt+ErrStructure", err)
		}
		tr, err := tx.Tree("ok")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "v" {
			t.Fatalf("healthy tree unaffected check: (%q, %v, %v)", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	srep, err := db.Scrub(context.Background())
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) || len(srep.Faults) != 1 || !errors.Is(srep.Faults[0].Err, ErrStructure) {
		t.Fatalf("Scrub over GroupTarget=0 record: err=%v faults=%v", err, srep.Faults)
	}

	// 6. UpdateScoped(nil, fn) declares the empty read-only scope (u.scope != nil),
	// NOT unscoped whole-DB Update, so co-batching it with two disjoint scoped
	// updates still partitions into ParallelBatches!
	t.Run("nil-scope-partitions-with-disjoint-scopes", func(t *testing.T) {
		pdb, err := Create(filepath.Join(t.TempDir(), "part.pando"), Options{Anchored: true, WriteWindows: WriteWindowsOff}, func(tx *Tx) error {
			for _, tn := range []string{"a", "b"} {
				if _, err := tx.CreateTree(tn, TreeConfig{}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer pdb.Close()

		if !runCoScoped(t, pdb, []func() error{
			func() error {
				return pdb.UpdateScoped(context.Background(), nil, func(tx *Tx) error {
					_, err := tx.Tree("a")
					return err
				})
			},
			func() error {
				return pdb.UpdateScoped(context.Background(), []string{"a"}, func(tx *Tx) error {
					tr, err := tx.Tree("a")
					if err != nil {
						return err
					}
					return tr.Put([]byte("k"), []byte("va"))
				})
			},
			func() error {
				return pdb.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
					tr, err := tx.Tree("b")
					if err != nil {
						return err
					}
					return tr.Put([]byte("k"), []byte("vb"))
				})
			},
		}) {
			t.Fatal("UpdateScoped(nil, ...) prevented disjoint scoped batch from partitioning")
		}
	})
}

// TestPropConcurrentReadersAndScopedWriters races concurrent View, Snapshot,
// Cursor, EstimateSpan, SetSuffixBounds, Stats, and WritePressure readers
// against concurrent multi-tree atomic Update, disjoint UpdateScoped,
// CompactStep, DefragStep, and Checkpoint writers.
func TestPropConcurrentReadersAndScopedWriters(t *testing.T) {
	baseDir := t.TempDir()
	var iter int
	rapid.Check(t, func(t *rapid.T) {
		if testing.Short() && rapid.IntRange(0, 3).Draw(t, "shortSample") != 0 {
			return
		} else if !testing.Short() && rapid.IntRange(0, 1).Draw(t, "fullSample") != 0 {
			return
		}
		anchored := rapid.Bool().Draw(t, "anchored")
		nWriters := rapid.IntRange(2, 3).Draw(t, "nWriters")
		nReaders := rapid.IntRange(2, 3).Draw(t, "nReaders")
		opsPerWorker := rapid.IntRange(4, 8).Draw(t, "opsPerWorker")

		iter++
		dir := filepath.Join(baseDir, fmt.Sprintf("conc-%d", iter))
		if err := mkdirAllProp(dir); err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)

		db, err := Create(filepath.Join(dir, "conc.pando"), Options{Anchored: anchored, WriteWindows: WriteWindowsOff}, func(tx *Tx) error {
			for _, name := range []string{"t0", "t1", "t2", "t3"} {
				cfg := TreeConfig{}
				if name == "t1" {
					cfg = TreeConfig{Leaf: LeafSegregated, Branch: BranchBuffered, SuffixWidth: 4, BufferFence: true, SidecarDepth: 1}
				}
				tr, err := tx.CreateTree(name, cfg)
				if err != nil {
					return err
				}
				if name == "t0" {
					if err := tr.Put([]byte("epoch"), []byte("000000")); err != nil {
						return err
					}
				}
				if name == "t1" {
					if err := tr.Put([]byte("epoch\x00\x00\x00\x01"), []byte("000000")); err != nil {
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

		var epochGen atomic.Uint64
		var errOnce sync.Once
		var firstErr error
		recordErr := func(e error) {
			if e != nil {
				errOnce.Do(func() { firstErr = e })
			}
		}

		var wg sync.WaitGroup
		for w := 0; w < nWriters; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for op := 0; op < opsPerWorker; op++ {
					switch (w + op) % 4 {
					case 0, 1:
						// Multi-tree atomic Update stamping identical epoch into t0 and t1!
						if err := db.Update(context.Background(), func(tx *Tx) error {
							ep := fmt.Sprintf("%06d", epochGen.Add(1))
							t0, err := tx.Tree("t0")
							if err != nil {
								return err
							}
							if err := t0.Put([]byte("epoch"), []byte(ep)); err != nil {
								return err
							}
							if err := t0.Put(fmt.Appendf(nil, "k/%02d", (w*7+op)%16), []byte(ep)); err != nil {
								return err
							}
							t1, err := tx.Tree("t1")
							if err != nil {
								return err
							}
							return t1.Put([]byte("epoch\x00\x00\x00\x01"), []byte(ep))
						}); err != nil {
							recordErr(err)
							return
						}
					case 2:
						// Disjoint scoped write on t2 or t3.
						scTree := "t2"
						if w%2 == 1 {
							scTree = "t3"
						}
						if err := db.UpdateScoped(context.Background(), []string{scTree}, func(tx *Tx) error {
							tr, err := tx.Tree(scTree)
							if err != nil {
								return err
							}
							return tr.Put(fmt.Appendf(nil, "s/%02d", op), []byte("val"))
						}); err != nil {
							recordErr(err)
							return
						}
					default:
						if op%2 == 0 {
							_, err := db.CompactStep(context.Background(), 4)
							recordErr(err)
						} else {
							recordErr(db.Checkpoint(context.Background()))
						}
					}
				}
			}(w)
		}

		for r := 0; r < nReaders; r++ {
			wg.Add(1)
			go func(r int) {
				defer wg.Done()
				prevEpoch := ""
				for op := 0; op < opsPerWorker*2; op++ {
					var observed string
					if err := db.View(func(tx *Tx) error {
						t0, err := tx.Tree("t0")
						if err != nil {
							return err
						}
						t1, err := tx.Tree("t1")
						if err != nil {
							return err
						}
						v0, ok0, err := t0.Get([]byte("epoch"))
						if err != nil || !ok0 {
							return fmt.Errorf("t0 epoch missing: ok=%v err=%v", ok0, err)
						}
						v1, ok1, err := t1.Get([]byte("epoch\x00\x00\x00\x01"))
						if err != nil || !ok1 {
							return fmt.Errorf("t1 epoch missing: ok=%v err=%v", ok1, err)
						}
						if !bytes.Equal(v0, v1) {
							return fmt.Errorf("torn multi-tree view: t0=%q != t1=%q", v0, v1)
						}
						observed = string(v0)

						span, err := t0.EstimateSpan([]byte("a"), []byte("z"))
						if err != nil || span < 0 || span > 1 {
							return fmt.Errorf("EstimateSpan=(%v, %v)", span, err)
						}
						c := t1.Cursor()
						c.SetSuffixBounds([]byte{0, 0, 0, 0}, []byte{0, 0, 0, 2})
						for ok := c.First(); ok; ok = c.Next() {
							if _, verr := c.Value(); verr != nil {
								return verr
							}
						}
						return c.Err()
					}); err != nil {
						recordErr(err)
						return
					}
					if observed < prevEpoch {
						recordErr(fmt.Errorf("non-monotonic View epoch: %q < %q", observed, prevEpoch))
						return
					}
					prevEpoch = observed

					if op%4 == 0 {
						sn, err := db.Snapshot()
						if err != nil {
							recordErr(err)
							return
						}
						var snapEp string
						err = sn.View(func(tx *Tx) error {
							t0, err := tx.Tree("t0")
							if err != nil {
								return err
							}
							v, ok, err := t0.Get([]byte("epoch"))
							if err != nil || !ok {
								return fmt.Errorf("snap epoch ok=%v err=%v", ok, err)
							}
							snapEp = string(v)
							return nil
						})
						if err == nil {
							err = sn.View(func(tx *Tx) error {
								t1, err := tx.Tree("t1")
								if err != nil {
									return err
								}
								v, ok, err := t1.Get([]byte("epoch\x00\x00\x00\x01"))
								if err != nil || !ok || string(v) != snapEp {
									return fmt.Errorf("snap isolation violated: %q vs %q (err=%v)", v, snapEp, err)
								}
								return nil
							})
						}
						_ = sn.Close()
						if err != nil {
							recordErr(err)
							return
						}
					}
					_ = db.WritePressure()
					st := db.Stats()
					if st.DroppedTreeUnits != st.DroppedTreeUnitKinds.Total() || st.RegistryUnits != st.RegistryUnitKinds.Total() {
						recordErr(fmt.Errorf("Stats scalar kind sum mismatch: %+v", st))
						return
					}
					ts := db.TreeStats()
					stAfter := db.Stats()
					if ts.DroppedTreeUnits != ts.DroppedTreeUnitKinds.Total() || ts.RegistryUnits != ts.RegistryUnitKinds.Total() ||
						ts.RPLUnits < st.RPLUnits || stAfter.RPLUnits < ts.RPLUnits {
						recordErr(fmt.Errorf("TreeStats aggregate/RPL mismatch: before=%+v TreeStats=%+v after=%+v", st, ts, stAfter))
						return
					}
					for tn, uk := range ts.TreeUnitKinds {
						if ts.TreeUnits[tn] != uk.Leaf+uk.Branch+uk.Sidecar+uk.Overflow+uk.Bulk {
							recordErr(fmt.Errorf("TreeStats kind sum mismatch on %s", tn))
							return
						}
					}
				}
			}(r)
		}
		wg.Wait()
		if firstErr != nil {
			t.Fatal(firstErr)
		}
		st := db.Stats()
		ts := db.TreeStats()
		if ts.DroppedTreeUnits != st.DroppedTreeUnits || ts.DroppedTreeUnitKinds != st.DroppedTreeUnitKinds ||
			ts.RegistryUnits != st.RegistryUnits || ts.RegistryUnitKinds != st.RegistryUnitKinds ||
			ts.RPLUnits != st.RPLUnits {
			t.Fatalf("quiescent TreeStats vs Stats attribution mismatch: TreeStats=%+v Stats=%+v", ts, st)
		}
	})
}

// FuzzDBCorruptPageAndSlotVerdicts corrupts bytes of a populated store on disk
// (under both checksums-on and NoChecksums modes) and verifies that Open, View,
// Cursor, EstimateSpan, Scrub, and DropTreeLenient never panic and wrap every
// storage fault in ErrCorrupt.
func FuzzDBCorruptPageAndSlotVerdicts(f *testing.F) {
	f.Add(byte(0x00), []byte{0x20, 0x00, 0xff})
	f.Add(byte(0x01), []byte{0x20, 0x05, 0x7f, 0x30, 0x10, 0xaa})
	f.Add(byte(0x02), []byte{0x00, 0x10, 0xff, 0x10, 0x10, 0xff})
	f.Add(byte(0x0f), []byte("(\x01\x01"))

	f.Fuzz(func(t *testing.T, mode byte, flips []byte) {
		if len(flips) < 3 {
			return
		}
		noChecksums := mode&1 != 0
		dir := t.TempDir()
		path := filepath.Join(dir, "rot.pando")
		db, err := Create(path, Options{NoChecksums: noChecksums, WriteWindows: WriteWindowsOff}, func(tx *Tx) error {
			t0, err := tx.CreateTree("t0", TreeConfig{})
			if err != nil {
				return err
			}
			t1, err := tx.CreateTree("t1", TreeConfig{
				Leaf: LeafSegregated, Branch: BranchBuffered,
				SuffixWidth: 4, BufferFence: true, SidecarDepth: 1,
			})
			if err != nil {
				return err
			}
			for i := 0; i < 16; i++ {
				k := fmt.Appendf(nil, "k/%02d\x00\x00\x00%c", i, byte(i+1))
				v := bytes.Repeat([]byte{byte('a' + i)}, 64)
				if i == 0 {
					v = bytes.Repeat([]byte{'X'}, 4500)
				}
				if err := t0.Put(k, v); err != nil {
					return err
				}
				if err := t1.Put(k, v); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}

		raw, err := os.ReadFile(path)
		if err != nil || len(raw) == 0 {
			t.Fatalf("ReadFile: %v", err)
		}
		for i := 0; i+2 < len(flips); i += 3 {
			off := (int(flips[i])<<16 | int(flips[i+1])<<4) % len(raw)
			if flips[i+2] == 0 {
				raw[off] ^= 0x01
			} else {
				raw[off] ^= flips[i+2]
			}
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}

		odb, err := Open(path, Options{WriteWindows: WriteWindowsOff})
		if err != nil {
			if !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrMaxSize) && !strings.Contains(err.Error(), "unrecognized format version") {
				t.Fatalf("Open returned unexpected non-verdict error: %v", err)
			}
			return
		}
		defer odb.Close()

		_ = odb.View(func(tx *Tx) error {
			names, err := tx.Trees(nil, nil)
			if err != nil {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("Trees non-ErrCorrupt fault: %v", err)
				}
				return nil
			}
			if !slices.IsSorted(names) {
				t.Fatalf("Trees returned unsorted slice under corruption: %q", names)
			}
			for _, n := range names {
				tr, err := tx.Tree(n)
				if err != nil {
					if !errors.Is(err, ErrCorrupt) && !(noChecksums && errors.Is(err, ErrTreeNotFound)) {
						t.Fatalf("Tree(%q) unexpected fault (noChecksums=%v): %v", n, noChecksums, err)
					}
					continue
				}
				if _, _, err := tr.Get([]byte("k/00\x00\x00\x00\x01")); err != nil && !errors.Is(err, ErrCorrupt) {
					t.Fatalf("Get non-ErrCorrupt fault: %v", err)
				}
				if _, err := tr.EstimateSpan([]byte("a"), []byte("z")); err != nil && !errors.Is(err, ErrCorrupt) {
					t.Fatalf("EstimateSpan non-ErrCorrupt fault: %v", err)
				}
				c := tr.Cursor()
				for step := 0; step < 32 && (step == 0 && c.First() || step > 0 && c.Next()); step++ {
					if _, verr := c.Value(); verr != nil && !errors.Is(verr, ErrCorrupt) {
						t.Fatalf("Cursor.Value non-ErrCorrupt fault: %v", verr)
					}
				}
				if c.Err() != nil && !errors.Is(c.Err(), ErrCorrupt) {
					t.Fatalf("Cursor.Err non-ErrCorrupt fault: %v", c.Err())
				}
			}
			return nil
		})

		srep, serr := odb.Scrub(context.Background())
		if serr != nil && !errors.Is(serr, ErrCorrupt) {
			t.Fatalf("Scrub returned non-ErrCorrupt error: %v", serr)
		}
		for _, flt := range srep.Faults {
			if !errors.Is(flt.Err, ErrCorrupt) {
				t.Fatalf("ScrubFault non-ErrCorrupt: %+v", flt)
			}
		}

		derr := odb.Update(context.Background(), func(tx *Tx) error {
			drep, err := tx.DropTreeLenient("t0")
			if err != nil {
				return err
			}
			for _, flt := range drep.Faults {
				if !errors.Is(flt.Err, ErrCorrupt) {
					t.Fatalf("DropTreeLenient fault non-ErrCorrupt: %+v", flt)
				}
			}
			return nil
		})
		if derr != nil && !errors.Is(derr, ErrCorrupt) && !(noChecksums && errors.Is(derr, ErrTreeNotFound)) {
			t.Fatalf("DropTreeLenient returned non-ErrCorrupt error: %v", derr)
		}

		// Exercise mutation verbs, strict DropTree, maintenance, SweepLeaked, and CloneTo
		// on the corrupted store to guarantee zero panics and strict ErrCorrupt wrapping.
		checkMutErr := func(where string, merr error) {
			if merr == nil {
				return
			}
			if !errors.Is(merr, ErrCorrupt) && !(noChecksums && errors.Is(merr, ErrTreeNotFound)) {
				t.Fatalf("%s returned non-ErrCorrupt error (noChecksums=%v): %v", where, noChecksums, merr)
			}
		}
		checkMutErr("Update(t1.mutations)", odb.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t1")
			if err != nil {
				return err
			}
			switch mode % 6 {
			case 0:
				if err := tr.Put([]byte("fuzz\x00\x00\x00\x01"), []byte("val")); err != nil {
					return err
				}
				_, err = tr.Delete([]byte("k/01\x00\x00\x00\x02"))
				return err
			case 1:
				return tr.DeleteRange([]byte("k/02"), []byte("k/08"))
			case 2:
				sent := false
				return tr.Load(func() ([]byte, []byte, bool, error) {
					if sent {
						return nil, nil, false, nil
					}
					sent = true
					return []byte("loaded\x00\x00\x00\x01"), []byte("v"), true, nil
				})
			case 3:
				// Write-tx correlated Get probes + retained write-tx Cursor steps/Value() + collapse DeleteRange!
				for i := 0; i < 2; i++ {
					if _, _, gerr := tr.Get([]byte("k/00\x00\x00\x00\x01")); gerr != nil {
						return gerr
					}
				}
				c := tr.Cursor()
				for step := 0; step < 8 && (step == 0 && c.First() || step > 0 && c.Next()); step++ {
					if _, verr := c.Value(); verr != nil {
						return verr
					}
				}
				if cerr := c.Err(); cerr != nil {
					return cerr
				}
				return tr.DeleteRange([]byte("k/01"), nil)
			case 4:
				// Unary collapse followed by Put on the surviving root!
				if err := tr.DeleteRange([]byte("k/01"), nil); err != nil {
					return err
				}
				return tr.Put([]byte("k/00\x00\x00\x00\x09"), []byte("after-collapse"))
			default:
				return tx.DropTree("t1")
			}
		}))
		_, cerr := odb.CompactStep(context.Background(), 4)
		checkMutErr("CompactStep", cerr)
		_, dfErr := odb.DefragStep(context.Background(), 4)
		checkMutErr("DefragStep", dfErr)
		_, swErr := odb.SweepLeaked(context.Background())
		checkMutErr("SweepLeaked", swErr)
		if sn, snErr := odb.Snapshot(); snErr == nil {
			clErr := sn.CloneTo(context.Background(), filepath.Join(dir, "cloned.pando"))
			_ = sn.Close()
			checkMutErr("CloneTo", clErr)
		} else {
			checkMutErr("Snapshot", snErr)
		}
	})
}

// TestRegistryCorruptSeparatorAndPtr0Verdicts pins walkRegistry's Ptr0 first-leaf
// descent (when BranchPlain sep0's KeyLen rots to 0) and lower-bound check (when
// BranchPlain sep0 rots above hi) on multi-leaf NoChecksums stores.
func TestRegistryCorruptSeparatorAndPtr0Verdicts(t *testing.T) {
	buildMultiLeafRegistry := func(t *testing.T) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "regrot.pando")
		db, err := Create(path, Options{NoChecksums: true, WriteWindows: WriteWindowsOff}, func(tx *Tx) error {
			for i := 0; i < 160; i++ {
				name := fmt.Sprintf("tree_%04d_padding_for_branch_split", i)
				if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("sep0-keylen-zero-does-not-skip-ptr0", func(t *testing.T) {
		path := buildMultiLeafRegistry(t)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// Locate the plain branch page (0x03) of the registry, advance sep0's cell
		// offset past its resident key bytes with KeyLen = 0 (making sep0 == "" while
		// preserving sep0's child pointer to leaf1), and corrupt leaf0's page type byte
		// so Open fails iff Ptr0 is actually visited.
		foundBranch := false
		for u := 2; u*4096 < len(raw); u++ {
			p := raw[u*4096 : (u+1)*4096]
			if p[0] == node.PageBranchPlain && (int(p[2])|int(p[3])<<8) >= 1 {
				ptr0 := int(p[12]) | int(p[13])<<8 | int(p[14])<<16 | int(p[15])<<24
				cellOff := int(p[20]) | int(p[21])<<8
				keyLen := (int(p[22]) | int(p[23])<<8) & 0x7fff
				newOff := cellOff + keyLen
				p[20], p[21] = byte(newOff), byte(newOff>>8)
				p[22], p[23] = 0, 0 // sep0 == "" with intact Ptr1!
				raw[ptr0*4096] = 0xff
				foundBranch = true
				break
			}
		}
		if !foundBranch {
			t.Fatal("expected multi-leaf registry with plain branch root")
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		odb, err := Open(path, Options{WriteWindows: WriteWindowsOff})
		if !errors.Is(err, ErrCorrupt) {
			if odb != nil {
				_ = odb.Close()
			}
			t.Fatalf("Open with corrupt leaf0 behind sep0=\"\" = %v, want ErrCorrupt (Ptr0 must not be skipped)", err)
		}
	})

	t.Run("misrouted-seek-below-lo-returns-corrupt", func(t *testing.T) {
		path := buildMultiLeafRegistry(t)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for u := 2; u*4096 < len(raw); u++ {
			p := raw[u*4096 : (u+1)*4096]
			if p[0] == node.PageBranchPlain && (int(p[2])|int(p[3])<<8) >= 1 {
				// Overwrite sep0's resident key byte at cellOff with 'z' so probes
				// like "t~" route left into leaf0 ("tree_0000..") < "t~"!
				cellOff := int(p[20]) | int(p[21])<<8
				p[cellOff] = 'z'
				break
			}
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		odb, err := Open(path, Options{WriteWindows: WriteWindowsOff})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer odb.Close()
		err = odb.View(func(tx *Tx) error {
			names, err := tx.Trees([]byte("tz"), []byte("u0"))
			if !errors.Is(err, ErrCorrupt) {
				return fmt.Errorf("Trees([tz, u0)) = (%q, %v), want ErrCorrupt", names, err)
			}
			names, err = tx.Trees([]byte("u0"), []byte("tz"))
			if !errors.Is(err, ErrCorrupt) {
				return fmt.Errorf("Trees([u0, tz)) = (%q, %v), want ErrCorrupt", names, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}
