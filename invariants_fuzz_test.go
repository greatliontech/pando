package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/tree"
)

// FuzzCoreCOWCommitAndSnapshotIsolation quantifies REQ-core-cow,
// REQ-core-commit-atomic, REQ-core-commit-order,
// REQ-core-snapshot-isolation, and REQ-core-reclaim-safety across
// multi-tree commits, snapshots, checkpoints, drops, and compactions.
func FuzzCoreCOWCommitAndSnapshotIsolation(f *testing.F) {
	f.Add([]byte{0x00, 0x01, 0x10, 0x02, 0x20, 0x03, 0x04, 0x00, 0x30})
	f.Add([]byte{0x01, 0x00, 0xaa, 0x01, 0xbb, 0x02, 0xcc, 0x03, 0x05, 0x00, 0xdd})
	f.Add([]byte{0x00, 0x01, 0x04, 0x00, 0x00, 0x02, 0x05, 0x00, 0x00, 0x03})
	// 64 KiB + 32 KiB mixed geometry (exp0=4, exp1=3 -> 24 = 0x18) + Put + Snapshot + DeleteRange (6) + DefragStep (7).
	f.Add([]byte{0x18, 0x00, 0x01, 0x01, 0x82, 0x02, 0x00, 0x06, 0x21, 0x07, 0x00, 0x04, 0x00, 0x03, 0x00, 0x05, 0x00})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 3 {
			return
		}
		dir := t.TempDir()
		path := filepath.Join(dir, "cow.pando")
		exp0 := uint8(data[0] % 5)
		exp1 := uint8((data[0] >> 3) % 5)
		db, err := Create(path, Options{Anchored: true, MaxSize: 64 << 20, Windows: WindowsOff}, func(tx *Tx) error {
			for _, name := range []string{"t0", "t1"} {
				cfg := TreeConfig{NodeSizeExp: exp0}
				if name == "t1" {
					cfg = TreeConfig{
						NodeSizeExp:  exp1,
						Leaf:         LeafSegregated,
						Branch:       BranchBuffered,
						BufferFence:  true,
						SidecarDepth: 1,
					}
				}
				if _, err := tx.CreateTree(name, cfg); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		// Ground-truth logical state: tree -> key -> val.
		curState := map[string]map[string]string{
			"t0": {},
			"t1": {},
		}
		cloneState := func(src map[string]map[string]string) map[string]map[string]string {
			out := make(map[string]map[string]string, len(src))
			for tn, kv := range src {
				out[tn] = maps.Clone(kv)
			}
			return out
		}

		// Capture raw mmap bytes of every reachable unit + RPL segment at a
		// committed state to prove zero in-place modification (REQ-core-cow)
		// and zero premature overwrite while pinned or anchored
		// (REQ-core-reclaim-safety).
		capturePhysical := func() map[node.UnitID][]byte {
			snap := db.committed.Load()
			pages := map[node.UnitID][]byte{}
			saveRun := func(first node.UnitID, units int) {
				for u := 0; u < units; u++ {
					id := first + node.UnitID(u)
					if _, exists := pages[id]; !exists {
						pages[id] = bytes.Clone(snap.Run(id, 1))
					}
				}
			}
			rw := reachWalk{
				mark: newMarkSet(snap.HighWater()),
				verify: func(id node.UnitID, units int) error {
					saveRun(id, units)
					return nil
				},
				run: func(head node.UnitID, units int) error {
					saveRun(head, units)
					return nil
				},
			}
			if err := db.walkReach(node.UnitID(snap.Meta().Root), snap, &rw); err != nil {
				t.Fatalf("walkReach: %v", err)
			}
			return pages
		}
		verifyPhysical := func(label string, pages map[node.UnitID][]byte) {
			snap := db.committed.Load()
			for id, want := range pages {
				got := snap.Run(id, 1)
				if !bytes.Equal(got, want) {
					t.Fatalf("%s: reachable unit %d modified in place or prematurely reused", label, id)
				}
			}
		}
		verifyLogicalView := func(tx *Tx, want map[string]map[string]string) error {
			names, err := tx.Trees(nil, nil)
			if err != nil {
				return err
			}
			wantNames := slices.Sorted(maps.Keys(want))
			if !slices.Equal(names, wantNames) {
				return fmt.Errorf("trees=%v, want %v", names, wantNames)
			}
			for _, tn := range wantNames {
				tr, err := tx.Tree(tn)
				if err != nil {
					return err
				}
				got := map[string]string{}
				c := tr.Cursor()
				for ok := c.First(); ok; ok = c.Next() {
					v, verr := c.Value()
					if verr != nil {
						return verr
					}
					got[string(c.Key())] = string(v)
				}
				if c.Err() != nil {
					return c.Err()
				}
				if !maps.Equal(got, want[tn]) {
					return fmt.Errorf("tree %s mismatch: got %d keys, want %d", tn, len(got), len(want[tn]))
				}
			}
			return nil
		}

		type heldSnap struct {
			snap     *Snapshot
			seq      uint64
			logical  map[string]map[string]string
			physical map[node.UnitID][]byte
		}
		var held []heldSnap
		defer func() {
			for _, h := range held {
				_ = h.snap.Close()
			}
		}()

		anchorPages := capturePhysical()
		lastSeq := db.committed.Load().Seq()

		for i := 1; i+1 < len(data); i += 2 {
			op, arg := data[i]%8, data[i+1]
			switch op {
			case 0, 1:
				// Multi-tree atomic commit touching both t0 and t1.
				k0 := fmt.Sprintf("k/%02d", arg%16)
				v0 := fmt.Sprintf("v0/%d/%d", i, arg)
				k1 := fmt.Sprintf("idx/%02d", (arg*3)%16)
				v1 := fmt.Sprintf("v1/%d/%d", i, arg)
				if arg&0x80 != 0 {
					v0 = string(bytes.Repeat([]byte{arg}, 4200)) // overflow extent
				}
				if err := db.Update(func(tx *Tx) error {
					t0, err := tx.Tree("t0")
					if err != nil {
						return err
					}
					if err := t0.Put([]byte(k0), []byte(v0)); err != nil {
						return err
					}
					t1, err := tx.Tree("t1")
					if err != nil {
						return err
					}
					if arg&0x40 != 0 {
						_, err = t1.Delete([]byte(k1))
						return err
					}
					return t1.Put([]byte(k1), []byte(v1))
				}); err != nil {
					t.Fatalf("Update: %v", err)
				}
				curState["t0"][k0] = v0
				if arg&0x40 != 0 {
					delete(curState["t1"], k1)
				} else {
					curState["t1"][k1] = v1
				}
				newSeq := db.committed.Load().Seq()
				if newSeq != lastSeq+1 {
					t.Fatalf("commit order non-consecutive: %d -> %d", lastSeq, newSeq)
				}
				lastSeq = newSeq

			case 2:
				// Pin a snapshot.
				if len(held) >= 4 {
					continue
				}
				sn, err := db.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				held = append(held, heldSnap{
					snap:     sn,
					seq:      db.committed.Load().Seq(),
					logical:  cloneState(curState),
					physical: capturePhysical(),
				})

			case 3:
				// Close one held snapshot to advance the reclaim floor.
				if len(held) > 0 {
					idx := int(arg) % len(held)
					if err := held[idx].snap.Close(); err != nil {
						t.Fatal(err)
					}
					held = append(held[:idx], held[idx+1:]...)
				}

			case 4:
				// Advance durable anchor via Checkpoint.
				if err := db.Checkpoint(); err != nil {
					t.Fatal(err)
				}
				anchorPages = capturePhysical()

			case 5:
				// Online compaction step (exercises relocation under pins/anchor and checkpoints on exit).
				if _, err := db.CompactStep(8); err != nil {
					t.Fatal(err)
				}
				anchorPages = capturePhysical()
				lastSeq = db.committed.Load().Seq()

			case 6:
				// DeleteRange across both plain (t0) and BranchBuffered (t1) geometries.
				loIdx := int(arg & 0x0f)
				hiIdx := loIdx + int(1+(arg>>4)%6)
				lo0, hi0 := fmt.Sprintf("k/%02d", loIdx), fmt.Sprintf("k/%02d", hiIdx)
				lo1, hi1 := fmt.Sprintf("idx/%02d", loIdx), fmt.Sprintf("idx/%02d", hiIdx)
				if err := db.Update(func(tx *Tx) error {
					t0, err := tx.Tree("t0")
					if err != nil {
						return err
					}
					if err := t0.DeleteRange([]byte(lo0), []byte(hi0)); err != nil {
						return err
					}
					t1, err := tx.Tree("t1")
					if err != nil {
						return err
					}
					return t1.DeleteRange([]byte(lo1), []byte(hi1))
				}); err != nil {
					t.Fatalf("DeleteRange: %v", err)
				}
				for k := range curState["t0"] {
					if k >= lo0 && k < hi0 {
						delete(curState["t0"], k)
					}
				}
				for k := range curState["t1"] {
					if k >= lo1 && k < hi1 {
						delete(curState["t1"], k)
					}
				}
				newSeq := db.committed.Load().Seq()
				if newSeq < lastSeq || newSeq > lastSeq+1 {
					t.Fatalf("DeleteRange seq jump: %d -> %d", lastSeq, newSeq)
				}
				lastSeq = newSeq

			case 7:
				// Online defragmentation step (checkpoints on exit like CompactStep and must preserve live snapshots).
				if _, err := db.DefragStep(8); err != nil {
					t.Fatalf("DefragStep: %v", err)
				}
				anchorPages = capturePhysical()
				lastSeq = db.committed.Load().Seq()
			}

			// Verify current state, anchor physical pages, and every live snapshot!
			if err := db.View(func(tx *Tx) error { return verifyLogicalView(tx, curState) }); err != nil {
				t.Fatalf("live View mismatch: %v", err)
			}
			verifyPhysical("anchor", anchorPages)
			for _, h := range held {
				verifyPhysical(fmt.Sprintf("snap@%d", h.seq), h.physical)
				if err := h.snap.View(func(tx *Tx) error { return verifyLogicalView(tx, h.logical) }); err != nil {
					t.Fatalf("Snapshot@%d isolation violated: %v", h.seq, err)
				}
			}
		}
	})
}

// FuzzBatchEquivalenceIsolationAndScopes quantifies
// REQ-batch-serial-equivalence, REQ-batch-exactly-once,
// REQ-batch-failure-isolation, REQ-batch-scope-write, and
// REQ-batch-scope-order by queueing mixed Update / UpdateScoped closures
// into one group-commit batch and comparing the result against strict
// one-at-a-time arrival-order execution.
func FuzzBatchEquivalenceIsolationAndScopes(f *testing.F) {
	f.Add([]byte{0x01, 0x10, 0x02, 0x20, 0x03, 0x30, 0x04, 0x40, 0x05, 0x50})
	f.Add([]byte{0x00, 0x01, 0x06, 0x02, 0x07, 0x03, 0x02, 0x04, 0x01, 0x05})
	// Exercises valid Puts, closure error rollback (24), panic rollback (33),
	// non-empty out-of-scope write (43), poisoned Load rollback (50), empty
	// read-only scope (4), and unscoped write (5) in one group-commit batch.
	f.Add([]byte{0x00, 0x01, 24, 0x01, 33, 0x02, 43, 0x03, 50, 0x04, 4, 0x05, 5, 0x01})
	// Exercises overlapping multi-tree scope union ({a}, {b}, {a,b}, {c}).
	f.Add([]byte{0x00, 0x07, 0x01, 0x07, 0x03, 0x07, 0x02, 0x07})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 4 {
			return
		}
		treeNames := []string{"a", "b", "c"}
		initTrees := func(tx *Tx) error {
			for _, n := range treeNames {
				if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
					return err
				}
			}
			return nil
		}

		dir := t.TempDir()
		dbBatch, err := Create(filepath.Join(dir, "batch.pando"), Options{Anchored: true, Windows: WindowsOff}, initTrees)
		if err != nil {
			t.Fatal(err)
		}
		defer dbBatch.Close()

		dbSerial, err := Create(filepath.Join(dir, "serial.pando"), Options{Anchored: true, Windows: WindowsOff}, initTrees)
		if err != nil {
			t.Fatal(err)
		}
		defer dbSerial.Close()

		type opSpec struct {
			scopeKind byte // 0=a, 1=b, 2=c, 3={a,b}, 4=empty[], 5=unscoped(nil)
			behavior  byte // 0..2=valid Put, 3=return err, 4=panic, 5=out-of-scope write, 6=poison Load
			keyByte   byte
			idx       int
		}
		var specs []opSpec
		for i := 0; i+1 < len(data) && len(specs) < 10; i += 2 {
			specs = append(specs, opSpec{
				scopeKind: data[i] % 6,
				behavior:  (data[i] >> 3) % 7,
				keyByte:   data[i+1],
				idx:       len(specs),
			})
		}
		if len(specs) == 0 {
			return
		}

		scopeFor := func(sk byte) (scoped bool, names []string) {
			switch sk {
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
			default:
				return false, nil
			}
		}
		primaryTree := func(sk byte) string {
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
		treeOrder := map[string][]int{} // tree -> arrival indices that executed against it
		activeTree := map[string]*atomic.Int32{
			"a": {}, "b": {}, "c": {},
		}
		errIntentional := errors.New("intentional abort")

		runClosure := func(sp opSpec, calls *atomic.Int32, recordOrder bool) func(tx *Tx) error {
			return func(tx *Tx) error {
				calls.Add(1)
				if sp.scopeKind == 4 {
					// Empty read-only scope: any write must fail with ErrOutOfScope!
					tr, err := tx.Tree("a")
					if err != nil {
						return err
					}
					if werr := tr.Put([]byte("forbidden"), []byte("x")); !errors.Is(werr, ErrOutOfScope) {
						t.Errorf("empty scope Put = %v, want ErrOutOfScope", werr)
					}
					if _, cerr := tx.CreateTree("forbidden_tree", TreeConfig{}); !errors.Is(cerr, ErrOutOfScope) {
						t.Errorf("empty scope CreateTree = %v, want ErrOutOfScope", cerr)
					}
					return nil
				}

				tn := primaryTree(sp.scopeKind)
				scoped, sc := scopeFor(sp.scopeKind)
				if recordOrder {
					for _, touched := range []string{"a", "b", "c"} {
						if !scoped || slices.Contains(sc, touched) {
							if n := activeTree[touched].Add(1); n != 1 {
								t.Errorf("concurrent overlapping execution on tree %q (active=%d)", touched, n)
							}
						}
					}
					defer func() {
						for _, touched := range []string{"a", "b", "c"} {
							if !scoped || slices.Contains(sc, touched) {
								activeTree[touched].Add(-1)
							}
						}
					}()
					orderMu.Lock()
					for _, touched := range []string{"a", "b", "c"} {
						if !scoped || slices.Contains(sc, touched) {
							treeOrder[touched] = append(treeOrder[touched], sp.idx)
						}
					}
					orderMu.Unlock()
				}

				tr, err := tx.Tree(tn)
				if err != nil {
					return err
				}
				k := []byte{sp.keyByte & 0x0f}
				v := fmt.Appendf(nil, "val-%d-%d", sp.idx, sp.keyByte)
				putScoped := func() error {
					if sp.scopeKind == 3 {
						tb, err := tx.Tree("b")
						if err != nil {
							return err
						}
						prevA, _, err := tr.Get(k)
						if err != nil {
							return err
						}
						prevB, _, err := tb.Get(k)
						if err != nil {
							return err
						}
						joint := fmt.Appendf(nil, "%s|a=%s|b=%s", v, prevA, prevB)
						if err := tb.Put(k, joint); err != nil {
							return err
						}
						return tr.Put(k, joint)
					}
					return tr.Put(k, v)
				}

				switch sp.behavior {
				case 3:
					_ = tr.Put(k, []byte("must-rollback-err"))
					if sp.scopeKind == 3 {
						if tb, err := tx.Tree("b"); err == nil {
							_ = tb.Put(k, []byte("must-rollback-err-b"))
						}
					}
					return errIntentional
				case 4:
					_ = tr.Put(k, []byte("must-rollback-panic"))
					if sp.scopeKind == 3 {
						if tb, err := tx.Tree("b"); err == nil {
							_ = tb.Put(k, []byte("must-rollback-panic-b"))
						}
					}
					panic("intentional closure panic")
				case 5:
					if sp.scopeKind <= 3 {
						outTree := "c"
						if sp.scopeKind == 2 {
							outTree = "a"
						}
						otr, err := tx.Tree(outTree)
						if err != nil {
							return err
						}
						if werr := otr.Put([]byte("oos"), []byte("bad")); !errors.Is(werr, ErrOutOfScope) {
							t.Errorf("out-of-scope Put on %s = %v, want ErrOutOfScope", outTree, werr)
						}
					}
					return putScoped()
				case 6:
					// Poison via unsorted Load and swallow the error: batch must isolate & roll back!
					step := 0
					_ = tr.Load(func() ([]byte, []byte, bool, error) {
						step++
						if step == 1 {
							return []byte("z"), []byte("1"), true, nil
						}
						return []byte("a"), []byte("2"), true, nil
					})
					return nil
				default:
					return putScoped()
				}
			}
		}

		// Hold dbBatch's write loop inside a blocker closure so all specs queue
		// in deterministic arrival order and execute as ONE multi-closure batch!
		releaseGate := make(chan struct{})
		gateEntered := make(chan struct{})
		var gateWG sync.WaitGroup
		gateWG.Add(1)
		go func() {
			defer gateWG.Done()
			_ = dbBatch.Update(func(tx *Tx) error {
				close(gateEntered)
				<-releaseGate
				return nil
			})
		}()
		<-gateEntered

		batchCalls := make([]atomic.Int32, len(specs))
		batchErrs := make([]error, len(specs))
		batchPanics := make([]any, len(specs))
		var wg sync.WaitGroup
		for idx, sp := range specs {
			wg.Add(1)
			admitted := make(chan struct{})
			go func(idx int, sp opSpec) {
				defer wg.Done()
				defer func() {
					if r := recover(); r != nil {
						batchPanics[idx] = r
					}
				}()
				scoped, sc := scopeFor(sp.scopeKind)
				fn := runClosure(sp, &batchCalls[idx], true)
				close(admitted)
				if scoped {
					batchErrs[idx] = dbBatch.UpdateScoped(sc, fn)
				} else {
					batchErrs[idx] = dbBatch.Update(fn)
				}
			}(idx, sp)
			<-admitted
			// Wait until this goroutine is parked in dbBatch's write backlog
			// so arrival order strictly equals idx 0, 1, ..., len(specs)-1.
			for int(dbBatch.WritePressure().Backlog) < idx+2 {
				runtime.Gosched()
			}
		}
		close(releaseGate)
		gateWG.Wait()
		wg.Wait()

		// Execute the exact same specs sequentially one at a time on dbSerial.
		serialCalls := make([]atomic.Int32, len(specs))
		for idx, sp := range specs {
			if got := batchCalls[idx].Load(); got != 1 {
				t.Fatalf("closure %d invoked %d times in batch, want 1 (REQ-batch-exactly-once)", idx, got)
			}
			var serPanic any
			var serErr error
			func() {
				defer func() {
					if r := recover(); r != nil {
						serPanic = r
					}
				}()
				scoped, sc := scopeFor(sp.scopeKind)
				fn := runClosure(sp, &serialCalls[idx], false)
				if scoped {
					serErr = dbSerial.UpdateScoped(sc, fn)
				} else {
					serErr = dbSerial.Update(fn)
				}
			}()
			if (batchPanics[idx] != nil) != (serPanic != nil) {
				t.Fatalf("closure %d panic mismatch: batch=%v serial=%v", idx, batchPanics[idx], serPanic)
			}
			if (batchErrs[idx] != nil) != (serErr != nil) {
				t.Fatalf("closure %d err mismatch: batch=%v serial=%v", idx, batchErrs[idx], serErr)
			}
		}

		// Verify intersecting scopes executed in strict arrival order (REQ-batch-scope-order).
		for tn, seq := range treeOrder {
			if !slices.IsSorted(seq) {
				t.Fatalf("tree %s intersecting closures ran out of arrival order: %v", tn, seq)
			}
		}

		// Verify published states of dbBatch and dbSerial are identical (REQ-batch-serial-equivalence).
		dumpDB := func(d *DB) map[string]map[string]string {
			out := map[string]map[string]string{}
			if err := d.View(func(tx *Tx) error {
				for _, tn := range treeNames {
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
					out[tn] = kv
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			return out
		}
		gotBatch, gotSerial := dumpDB(dbBatch), dumpDB(dbSerial)
		for _, tn := range treeNames {
			if !maps.Equal(gotBatch[tn], gotSerial[tn]) {
				t.Fatalf("tree %s state diverged: batch=%v serial=%v", tn, gotBatch[tn], gotSerial[tn])
			}
		}
	})
}

// FuzzStrategyConfigAndWalkCompleteness quantifies REQ-strat-registry-config
// and REQ-strat-walk-complete across all per-tree strategy axes, node sizes,
// overflow extents, sidecar chains, CloneTo, Scrub, SweepLeaked, CompactStep,
// and DropTree.
func FuzzStrategyConfigAndWalkCompleteness(f *testing.F) {
	f.Add([]byte{0x00, 0x01, 0x02, 0x03})
	f.Add([]byte{0xff, 0x55, 0xaa, 0x12, 0x34, 0x56})
	f.Add([]byte{0x2a, 0x81, 0x44, 0x99, 0x10, 0x20, 0x30})
	// BranchBuffered (b0>>5 == 2) with BufferFence, SidecarDepth=2, DrainFullest, NodeSizeExp=1.
	f.Add([]byte{0x5a, 0x1d, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05})
	// BranchBuffered with BufferFence=false, SidecarDepth=1, DrainFull, NodeSizeExp=2.
	f.Add([]byte{0x41, 0x22, 0x00, 0x01, 0x02, 0x05, 0x08})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 3 {
			return
		}
		b0, b1 := data[0], data[1]
		sfxChoices := []int{0, 4, 13}
		grpChoices := []int{0, 2, 16}
		inCfg := TreeConfig{
			SuffixWidth:  sfxChoices[int(b0)%len(sfxChoices)],
			GroupTarget:  grpChoices[int(b0>>2)%len(grpChoices)],
			Leaf:         LeafLayout((b0 >> 4) & 1),
			Branch:       BranchLayout(int(b0>>5) % 3),
			BufferFence:  b1&1 != 0,
			SidecarDepth: (b1 >> 1) & 0x03,
			Drain:        DrainPolicy((b1 >> 3) & 1),
			NodeSizeExp:  (b1 >> 4) % 3, // 4, 8, or 16 KiB nodes
		}
		hasBufOpts := inCfg.BufferFence || inCfg.SidecarDepth != 0 || inCfg.Drain != DrainFull
		validCfg := inCfg
		if validCfg.Branch != BranchBuffered {
			validCfg.BufferFence = false
			validCfg.SidecarDepth = 0
			validCfg.Drain = DrainFull
		}
		wantCfg := validCfg
		if wantCfg.GroupTarget == 0 {
			wantCfg.GroupTarget = 16
		}

		dir := t.TempDir()
		path := filepath.Join(dir, "strat.pando")
		db, err := Create(path, Options{Anchored: true, Windows: WindowsOff}, func(tx *Tx) error {
			if inCfg.Branch != BranchBuffered && hasBufOpts {
				if _, rerr := tx.CreateTree("bad", inCfg); rerr == nil {
					return fmt.Errorf("CreateTree accepted buffer knobs on non-buffered branch %+v", inCfg)
				}
			}
			tr, err := tx.CreateTree("s", validCfg)
			if err != nil {
				return err
			}
			if got := tr.Config(); got != wantCfg {
				return fmt.Errorf("Create Config()=%+v, want %+v", got, wantCfg)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		firstClosed := false
		defer func() {
			if !firstClosed {
				_ = db.Close()
			}
		}()

		oracle := map[string][]byte{}
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("s")
			if err != nil {
				return err
			}
			nodeBytes := 4096 << int(wantCfg.NodeSizeExp)
			for i := 2; i < len(data); i++ {
				x := data[i]
				var k, v []byte
				switch x % 3 {
				case 0:
					k = fmt.Appendf(nil, "k/%02d/%013d", x&0x1f, i)
					v = bytes.Repeat([]byte{x}, 24)
				case 1:
					// Overflow key past DeriveInlineT at any 4..16 KiB node size.
					k = append(bytes.Repeat([]byte{'K'}, nodeBytes), byte(i), x)
					v = []byte{x}
				default:
					// Multi-unit overflow value.
					k = fmt.Appendf(nil, "big/%02d/%013d", x&0x0f, i)
					v = bytes.Repeat([]byte{x}, nodeBytes+500)
				}
				if err := tr.Put(k, v); err != nil {
					return err
				}
				oracle[string(k)] = v
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		// Exercise DeleteRange over a subrange to create retired RPL runs below
		// HighWater and verify range-delete walk completeness (REQ-strat-walk-complete).
		if len(oracle) > 1 {
			lo, hi := []byte("big/"), []byte("k/08/")
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("s")
				if err != nil {
					return err
				}
				return tr.DeleteRange(lo, hi)
			}); err != nil {
				t.Fatal(err)
			}
			for k := range oracle {
				if k >= string(lo) && k < string(hi) {
					delete(oracle, k)
				}
			}
		}

		// Close and reopen: persisted 16-byte registry record alone must
		// restore exact normalized TreeConfig and contents (REQ-strat-registry-config).
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		firstClosed = true
		db, err = Open(path, Options{Anchored: true, Windows: WindowsOff})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		checkContents := func(d *DB) {
			if err := d.View(func(tx *Tx) error {
				tr, err := tx.Tree("s")
				if err != nil {
					return err
				}
				if got := tr.Config(); got != wantCfg {
					return fmt.Errorf("reopened Config()=%+v, want %+v", got, wantCfg)
				}
				gotMap := map[string][]byte{}
				c := tr.Cursor()
				for ok := c.First(); ok; ok = c.Next() {
					v, err := c.Value()
					if err != nil {
						return err
					}
					gotMap[string(c.Key())] = bytes.Clone(v)
				}
				if c.Err() != nil {
					return c.Err()
				}
				if len(gotMap) != len(oracle) {
					return fmt.Errorf("got %d keys, want %d", len(gotMap), len(oracle))
				}
				for k, v := range oracle {
					if !bytes.Equal(gotMap[k], v) {
						return fmt.Errorf("value mismatch on key len %d", len(k))
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		checkContents(db)

		// Walk completeness across Scrub, SweepLeaked, CloneTo, CompactStep,
		// and DropTree (REQ-strat-walk-complete).
		scrubRep, err := db.Scrub()
		if err != nil || len(scrubRep.Faults) != 0 {
			t.Fatalf("Scrub err=%v faults=%v", err, scrubRep.Faults)
		}
		runUnits := 1 << int(wantCfg.NodeSizeExp)
		if len(oracle) > 0 && (scrubRep.Units < 1+runUnits || (scrubRep.Units-1)%runUnits != 0) {
			t.Fatalf("Scrub Units=%d incompatible with registry(1) + k*%d node runs", scrubRep.Units, runUnits)
		}

		swept, err := db.SweepLeaked()
		if err != nil || swept != 0 {
			t.Fatalf("SweepLeaked on clean store: reclaimed=%d err=%v", swept, err)
		}

		snap, err := db.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		clonePath := filepath.Join(dir, "clone.pando")
		if err := snap.CloneTo(clonePath); err != nil {
			_ = snap.Close()
			t.Fatalf("CloneTo: %v", err)
		}
		_ = snap.Close()
		cloned, err := Open(clonePath, Options{Windows: WindowsOff})
		if err != nil {
			t.Fatalf("open clone: %v", err)
		}
		checkContents(cloned)
		_ = cloned.Close()

		if _, err := db.CompactStep(16); err != nil {
			t.Fatalf("CompactStep: %v", err)
		}
		checkContents(db)

		if err := db.Update(func(tx *Tx) error { return tx.DropTree("s") }); err != nil {
			t.Fatalf("DropTree: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		sweptAfterDrop, err := db.SweepLeaked()
		if err != nil || sweptAfterDrop != 0 {
			t.Fatalf("DropTree leaked %d units (err=%v) — walk incomplete", sweptAfterDrop, err)
		}
	})
}

// TestPublicSurfaceNoMergeAndSingleAmortizer inspects every exported type
// in root pando via reflect to pin REQ-core-no-merge (zero read-modify-write
// merge or read-time combiner callbacks in options, configs, or methods) and
// REQ-strat-amortizer-exclusive (TreeConfig exposes at most one write-path
// amortizer axis, BranchBuffered, with non-buffered branches rejecting/clearing
// buffer knobs).
func TestPublicSurfaceNoMergeAndSingleAmortizer(t *testing.T) {
	// Compile-time proof that every exported sentinel and constant in package
	// pando is an immutable Go constant (never a mutable `var`).
	const (
		_ = UnitSize
		_ = ErrClosed
		_ = ErrFaulted
		_ = ErrCorrupt
		_ = ErrDigest
		_ = ErrStructure
		_ = ErrLocked
		_ = ErrNoSpace
		_ = ErrMaxSize
		_ = ErrInvalidKey
		_ = ErrReadersFull
		_ = ErrReadOnly
		_ = ErrOutOfScope
		_ = ErrSnapshotClosed
		_ = ErrTreeNotFound
		_ = ErrTreeExists
		_ = ErrUnsorted
	)

	// 1. Struct fields across all exported configuration, report, and handle
	// types must carry zero function/callback fields (REQ-core-no-merge), and
	// no exported type, promoted field, method signature, or package function
	// may expose an unexported named type or any internal/* package type.
	errInterface := reflect.TypeFor[error]()
	ctxInterface := reflect.TypeFor[context.Context]()
	allowedPkgPaths := map[string]bool{
		"":                                true,
		"context":                         true,
		"time":                            true,
		"github.com/greatliontech/pando":  true,
	}
	visitedTypes := map[reflect.Type]bool{}
	var checkPublicPkgPath func(where string, rt reflect.Type)
	checkPublicPkgPath = func(where string, rt reflect.Type) {
		if rt == nil || visitedTypes[rt] {
			return
		}
		visitedTypes[rt] = true
		pkg := rt.PkgPath()
		if !allowedPkgPaths[pkg] {
			t.Fatalf("%s exposes non-public package type %s (PkgPath=%q)", where, rt, pkg)
		}
		if pkg != "" && !token.IsExported(rt.Name()) {
			t.Fatalf("%s exposes unexported named type %s (PkgPath=%q)", where, rt, pkg)
		}
		switch rt.Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Chan:
			checkPublicPkgPath(where, rt.Elem())
		case reflect.Map:
			checkPublicPkgPath(where+"[key]", rt.Key())
			checkPublicPkgPath(where+"[val]", rt.Elem())
		case reflect.Func:
			for i := 0; i < rt.NumIn(); i++ {
				checkPublicPkgPath(fmt.Sprintf("%s.in[%d]", where, i), rt.In(i))
			}
			for i := 0; i < rt.NumOut(); i++ {
				checkPublicPkgPath(fmt.Sprintf("%s.out[%d]", where, i), rt.Out(i))
			}
		case reflect.Interface:
			for i := 0; i < rt.NumMethod(); i++ {
				im := rt.Method(i)
				checkPublicPkgPath(where+"."+im.Name, im.Type)
			}
		case reflect.Struct:
			if pkg == "" || pkg == "github.com/greatliontech/pando" {
				prefix := where
				if rt.Name() != "" {
					prefix = rt.Name()
				}
				for _, sf := range reflect.VisibleFields(rt) {
					if sf.IsExported() {
						checkPublicPkgPath(prefix+"."+sf.Name, sf.Type)
					}
				}
			}
		}
	}

	checkNoCallback := func(where string, root reflect.Type, allowIface reflect.Type) {
		seen := map[reflect.Type]bool{}
		var walk func(at string, rt reflect.Type)
		walk = func(at string, rt reflect.Type) {
			if rt == nil || seen[rt] {
				return
			}
			seen[rt] = true
			if rt.Kind() == reflect.Func || (rt.Kind() == reflect.Interface && rt != allowIface) {
				t.Fatalf("%s has callback/interface type %s (violates REQ-core-no-merge)", at, rt)
			}
			switch rt.Kind() {
			case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Chan:
				walk(at, rt.Elem())
			case reflect.Map:
				walk(at+"[key]", rt.Key())
				walk(at+"[val]", rt.Elem())
			case reflect.Struct:
				if rt.PkgPath() == "" || rt.PkgPath() == "github.com/greatliontech/pando" {
					for _, sf := range reflect.VisibleFields(rt) {
						if sf.IsExported() {
							walk(at+"."+sf.Name, sf.Type)
						}
					}
				}
			}
		}
		walk(where, root)
	}

	checkAllowedClosure := func(where string, fn reflect.Type) {
		for i := 0; i < fn.NumIn(); i++ {
			checkNoCallback(fmt.Sprintf("%s.in[%d]", where, i), fn.In(i), ctxInterface)
		}
		for r := 0; r < fn.NumOut(); r++ {
			checkNoCallback(fmt.Sprintf("%s.out[%d]", where, r), fn.Out(r), errInterface)
		}
	}

	// 2. Exported methods on all exported types may accept func parameters
	// ONLY on the single trailing closure of transaction methods (View, Update,
	// UpdateScoped) and sorted stream bulk replacement (Tree.Load) — never a
	// merge or value-combining callback.
	allowedFuncMethods := map[string]bool{
		"*pando.DB.View":         true,
		"*pando.DB.Update":       true,
		"*pando.DB.UpdateScoped": true,
		"*pando.Snapshot.View":   true,
		"*pando.Tree.Load":       true,
	}
	checkMethodSet := func(pt reflect.Type) {
		for i := 0; i < pt.NumMethod(); i++ {
			m := pt.Method(i)
			mt := m.Type
			key := pt.String() + "." + m.Name
			for p := 1; p < mt.NumIn(); p++ {
				in := mt.In(p)
				at := fmt.Sprintf("%s.in[%d]", key, p)
				checkPublicPkgPath(at, in)
				if allowedFuncMethods[key] && p == mt.NumIn()-1 && in.Kind() == reflect.Func {
					checkAllowedClosure(at, in)
				} else {
					checkNoCallback(at, in, ctxInterface)
				}
			}
			for r := 0; r < mt.NumOut(); r++ {
				out := mt.Out(r)
				checkPublicPkgPath(fmt.Sprintf("%s.out[%d]", key, r), out)
				checkNoCallback(fmt.Sprintf("%s.out[%d]", key, r), out, errInterface)
			}
		}
	}

	dataTypes := []reflect.Type{
		reflect.TypeFor[Options](),
		reflect.TypeFor[CrossProcessOptions](),
		reflect.TypeFor[MapHints](),
		reflect.TypeFor[MaintenanceOptions](),
		reflect.TypeFor[TreeConfig](),
		reflect.TypeFor[Stats](),
		reflect.TypeFor[UnitKinds](),
		reflect.TypeFor[WritePressure](),
		reflect.TypeFor[CompactReport](),
		reflect.TypeFor[DefragReport](),
		reflect.TypeFor[ScrubReport](),
		reflect.TypeFor[ScrubFault](),
		reflect.TypeFor[DropReport](),
		reflect.TypeFor[DropFault](),
	}
	enumTypes := []reflect.Type{
		reflect.TypeFor[WindowPolicy](),
		reflect.TypeFor[LeafLayout](),
		reflect.TypeFor[BranchLayout](),
		reflect.TypeFor[DrainPolicy](),
	}
	for _, rt := range dataTypes {
		checkPublicPkgPath(rt.Name(), rt)
		checkNoCallback(rt.Name(), rt, errInterface)
		checkMethodSet(reflect.PointerTo(rt))
	}
	for _, et := range enumTypes {
		checkPublicPkgPath(et.Name(), et)
		checkMethodSet(reflect.PointerTo(et))
	}

	handleTypes := []reflect.Type{
		reflect.TypeFor[*DB](),
		reflect.TypeFor[*Snapshot](),
		reflect.TypeFor[*Tx](),
		reflect.TypeFor[*Tree](),
		reflect.TypeFor[*Cursor](),
	}
	for _, ht := range handleTypes {
		checkPublicPkgPath(ht.Elem().Name(), ht.Elem())
		checkNoCallback(ht.Elem().Name(), ht.Elem(), errInterface)
		checkMethodSet(ht)
	}
	allowedFuncPkgFuncs := map[string]bool{
		"Create":       true,
		"OpenOrCreate": true,
	}
	pkgFuncs := map[string]reflect.Type{
		"Open":         reflect.TypeOf(Open),
		"Create":       reflect.TypeOf(Create),
		"OpenOrCreate": reflect.TypeOf(OpenOrCreate),
		"PrefixEnd":    reflect.TypeOf(PrefixEnd),
	}
	for name, ft := range pkgFuncs {
		checkPublicPkgPath("pando."+name, ft)
		for p := 0; p < ft.NumIn(); p++ {
			in := ft.In(p)
			at := fmt.Sprintf("pando.%s.in[%d]", name, p)
			if allowedFuncPkgFuncs[name] && p == ft.NumIn()-1 && in.Kind() == reflect.Func {
				checkAllowedClosure(at, in)
			} else {
				checkNoCallback(at, in, ctxInterface)
			}
		}
		for r := 0; r < ft.NumOut(); r++ {
			checkNoCallback(fmt.Sprintf("pando.%s.out[%d]", name, r), ft.Out(r), errInterface)
		}
	}

	// Parse root package non-test .go files to verify that:
	//  - every exported TypeSpec in package pando is covered above and is not a type alias;
	//  - every exported top-level FuncDecl in package pando is covered above;
	//  - zero exported top-level `var` declarations exist (all sentinels must be `const`).
	inspectedTypes := map[string]bool{}
	for _, rt := range dataTypes {
		inspectedTypes[rt.Name()] = true
	}
	for _, et := range enumTypes {
		inspectedTypes[et.Name()] = true
	}
	for _, ht := range handleTypes {
		inspectedTypes[ht.Elem().Name()] = true
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, de := range entries {
		name := de.Name()
		if de.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range af.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if !s.Name.IsExported() {
							continue
						}
						if s.Assign.IsValid() {
							t.Fatalf("%s: exported type %s is a type alias; define public types directly in package pando", name, s.Name.Name)
						}
						if !inspectedTypes[s.Name.Name] {
							t.Fatalf("%s: exported type %s missing from TestPublicSurfaceNoMergeAndSingleAmortizer reflect list", name, s.Name.Name)
						}
					case *ast.ValueSpec:
						if d.Tok == token.VAR {
							for _, id := range s.Names {
								if id.IsExported() {
									t.Fatalf("%s: exported var %s must be an immutable const", name, id.Name)
								}
							}
						}
					}
				}
			case *ast.FuncDecl:
				if d.Recv == nil && d.Name.IsExported() && pkgFuncs[d.Name.Name] == nil {
					t.Fatalf("%s: exported function %s missing from TestPublicSurfaceNoMergeAndSingleAmortizer pkgFuncs", name, d.Name.Name)
				}
			}
		}
	}

	// 3. TreeConfig field inventory & single-amortizer exclusivity
	// (REQ-strat-amortizer-exclusive).
	tcType := reflect.TypeFor[TreeConfig]()
	var gotFields []string
	for i := 0; i < tcType.NumField(); i++ {
		gotFields = append(gotFields, tcType.Field(i).Name)
	}
	wantFields := []string{
		"SuffixWidth", "GroupTarget", "Leaf", "Branch",
		"BufferFence", "SidecarDepth", "Drain", "NodeSizeExp",
	}
	if !slices.Equal(gotFields, wantFields) {
		t.Fatalf("TreeConfig fields = %v, want %v", gotFields, wantFields)
	}
	// Persisted registry decoders reject non-zero Policy or SpillDepth on
	// non-buffered branches, so buffered message runs cannot coexist with
	// non-0x05 branch encodings or any second amortizer.
	for _, br := range []byte{node.PageBranchPlain, node.PageBranchSegBase} {
		raw := tree.EncodeRegRecord(tree.RegRecord{
			GroupTarget: 16,
			LeafType:    node.PageLeafInterleaved,
			BranchType:  br,
		})
		raw[13] = 1 // Policy bit 0 set on non-buffered branch
		if _, err := tree.DecodeRegRecord(raw); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("non-buffered branch %#x accepted Policy=1: %v", br, err)
		}
	}
}
