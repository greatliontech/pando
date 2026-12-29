package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// TestStatsTreeUnits pins the per-tree write-attribution surface:
// pages count under the tree that produced them via TreeStats, the
// registry's and dropped trees' pages count separately on both Stats
// and TreeStats, reads attribute nothing, and the counts conserve
// against the engine's total physical bytes — every attributed page is
// written at least once, so with no aborts or savepoint rollbacks
// pageSize*(sum(TreeUnits)+DroppedTreeUnits+RegistryUnits) never
// exceeds WrittenBytes.
func TestStatsTreeUnits(t *testing.T) {
	db, err := openOrCreate(filepath.Join(t.TempDir(), "db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, name := range []string{"big", "small", "ext"} {
			if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
				return err
			}
		}
		// A buffered tree with sidecars exercises the buffered
		// allocation sites (fresh sidecars and sidecar shadows); the
		// ext tree's large values exercise the extent run site.
		_, err := tx.CreateTree("buf", TreeConfig{Branch: BranchBuffered, BufferFence: true, SidecarDepth: 1})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// The same 80 keys re-written across 25 batches: after the first
	// batch every touched page is committed state, so each batch's
	// writes are nearly all SHADOW copies — the dominant counting
	// site under real workloads, and the one a single-batch test
	// exercises almost never (in-batch pages stay writable in
	// place). The per-batch stamp forces real rewrites.
	val := make([]byte, 512)
	for b := range 25 {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			big, err := tx.Tree("big")
			if err != nil {
				return err
			}
			val[0] = byte(b)
			for i := range 80 {
				if err := big.Put([]byte{byte(i >> 8), byte(i), 'b'}, val); err != nil {
					return err
				}
			}
			buf, err := tx.Tree("buf")
			if err != nil {
				return err
			}
			// Scattered appends over a wide buffered tree: the
			// buffered allocation sites (fresh sidecars, sidecar
			// shadows) run under real pressure. Their per-site drift
			// is bounded small at any tested shape (the counter is a
			// documented upper-bound approximation); the floor below
			// catches gross buffered-path drops.
			for i := range 800 {
				h := uint32(b*800+i) * 2654435761
				if err := buf.Put([]byte{byte(h >> 24), byte(h >> 16), byte(h >> 8), byte(b)}, val[:32]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		small, err := tx.Tree("small")
		if err != nil {
			return err
		}
		if err := small.Put([]byte("one"), val); err != nil {
			return err
		}
		ext, err := tx.Tree("ext")
		if err != nil {
			return err
		}
		wide := make([]byte, 64<<10)
		for i := range 8 {
			if err := ext.Put([]byte{byte(i)}, wide); err != nil {
				return err
			}
		}
		// The bulk loader's run allocation is its own counting site.
		ld, err := tx.CreateTree("loaded", TreeConfig{})
		if err != nil {
			return err
		}
		i := 0
		return ld.Load(func() ([]byte, []byte, bool, error) {
			if i >= 4000 {
				return nil, nil, false, nil
			}
			i++
			return []byte{byte(i >> 8), byte(i), 'l'}, val[:64], true, nil
		})
	}); err != nil {
		t.Fatal(err)
	}

	rawStats := db.Stats()
	st := db.TreeStats()
	if st.TreeUnits["big"] == 0 || st.TreeUnits["small"] == 0 {
		t.Fatalf("expected both trees attributed, got %v", st.TreeUnits)
	}
	if st.DroppedTreeUnits != 0 || st.DroppedTreeUnitKinds != (UnitKinds{}) ||
		rawStats.DroppedTreeUnits != 0 || rawStats.DroppedTreeUnitKinds != (UnitKinds{}) {
		t.Fatalf("unexpected dropped units before any drop: Stats=%+v TreeStats=%+v", rawStats, st)
	}
	// The surface identity: every tree's total IS its decomposition's
	// Total() — both must come from one snapshot, and any later edit
	// re-splitting the read (or dropping the registry's columns)
	// breaks this here.
	for n, total := range st.TreeUnits {
		if got := st.TreeUnitKinds[n].Total(); got != total {
			t.Fatalf("tree %s: TreeUnits=%d but TreeUnitKinds.Total()=%d", n, total, got)
		}
	}
	if st.RegistryUnitKinds.Total() == 0 || st.RegistryUnits != st.RegistryUnitKinds.Total() ||
		rawStats.RegistryUnits != st.RegistryUnits || rawStats.RegistryUnitKinds != st.RegistryUnitKinds {
		t.Fatalf("registry decomposition: Stats=%+v TreeStats=%+v", rawStats.RegistryUnitKinds, st.RegistryUnitKinds)
	}
	if st.RPLUnits == 0 || st.RPLUnits != db.p.RPLUnits() || rawStats.RPLUnits != st.RPLUnits {
		t.Fatalf("RPL attribution mismatch: Stats=%d TreeStats=%d pager=%d", rawStats.RPLUnits, st.RPLUnits, db.p.RPLUnits())
	}
	if st.TreeUnits["big"] <= st.TreeUnits["small"] {
		t.Fatalf("2000 puts attributed %d pages, 1 put %d — attribution not tracking work", st.TreeUnits["big"], st.TreeUnits["small"])
	}
	if st.RegistryUnits == 0 {
		t.Fatal("registry writes (tree creation) attributed nothing")
	}
	// The ext tree wrote 8 x 64KB through extent runs: its count must
	// reflect the runs (>= 8 * 16 pages), not just the node pages.
	if st.TreeUnits["ext"] < 128 {
		t.Fatalf("extent writes under-attributed: ext=%d pages for 512KB of extents", st.TreeUnits["ext"])
	}
	if st.TreeUnits["buf"] < 1000 {
		t.Fatalf("buffered tree attributed %d pages for 20000 scattered puts — the buffered allocation paths are under-counted", st.TreeUnits["buf"])
	}
	if st.TreeUnits["loaded"] == 0 {
		t.Fatal("bulk-loaded tree attributed nothing")
	}
	// Column semantics at the public surface: the extent tree's
	// volume must land in Overflow and the loaded tree's in Bulk — a
	// column swap in the TreeStats copy preserves the sums and only these
	// per-kind expectations catch it.
	if k := st.TreeUnitKinds["ext"]; k.Overflow < 128 {
		t.Fatalf("ext tree kinds %+v: 512KB of extent runs not in the Overflow column", k)
	}
	if k := st.TreeUnitKinds["loaded"]; k.Bulk == 0 || k.Leaf != 0 {
		t.Fatalf("loaded tree kinds %+v: bulk runs not in the Bulk column", k)
	}
	if k := st.TreeUnitKinds["buf"]; k.Sidecar == 0 {
		t.Fatalf("buf tree kinds %+v: scattered buffered puts produced no Sidecar pages", k)
	}
	// Shadowing dominates the overwrite workload: 25 batches
	// re-writing the same 80 keys shadow the touched pages every
	// batch, while fresh allocations stop after the first. With the
	// shadow site dropped the count collapses to those first-batch
	// allocations (~a dozen); healthy it is hundreds.
	if st.TreeUnits["big"] < 100 {
		t.Fatalf("big=%d pages across 25 overwrite batches — shadow copies not attributed", st.TreeUnits["big"])
	}
	var sum uint64
	for _, p := range st.TreeUnits {
		sum += p
	}
	attributed := (sum + st.DroppedTreeUnits + st.RegistryUnits) * 4096
	if attributed > rawStats.WrittenBytes {
		t.Fatalf("attributed bytes %d exceed physical WrittenBytes %d — attribution counts pages the engine never wrote", attributed, rawStats.WrittenBytes)
	}
	// Tightness: with no aborts, attributed pages plus the RPL
	// column account for nearly all physical bytes (the residual is
	// meta slots + checkpoint republication; measured ~0.5% at this
	// shape). This is the integration-tier conservation net — the
	// EXACT per-site enforcement lives one tier down
	// (internal/tree TestUnitAttributionExact, counter == pager
	// frontier, no floors).
	attributed += st.RPLUnits * 4096
	if attributed*100 < rawStats.WrittenBytes*95 {
		t.Fatalf("attributed bytes %d below 95%% of WrittenBytes %d — attribution and the residual identity have drifted", attributed, rawStats.WrittenBytes)
	}

	// Parallel-apply shards attribute through the same wiring: scoped
	// batches over disjoint trees must land their pages under their
	// trees (a future scoped fast-path bypassing Tx.Tree would report
	// zero here, silently, in the workload shape the comparison
	// drives).
	beforeBig, beforeSmall := st.TreeUnits["big"], st.TreeUnits["small"]
	done := make(chan error, 2)
	go func() {
		done <- db.UpdateScoped(context.Background(), []string{"big"}, func(tx *Tx) error {
			tr, err := tx.Tree("big")
			if err != nil {
				return err
			}
			for i := range 200 {
				if err := tr.Put([]byte{0xF0, byte(i), 'p'}, val); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	go func() {
		done <- db.UpdateScoped(context.Background(), []string{"small"}, func(tx *Tx) error {
			tr, err := tx.Tree("small")
			if err != nil {
				return err
			}
			for i := range 200 {
				if err := tr.Put([]byte{0xF0, byte(i), 'q'}, val); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	st = db.TreeStats()
	if st.TreeUnits["big"] <= beforeBig || st.TreeUnits["small"] <= beforeSmall {
		t.Fatalf("scoped batches attributed nothing: big %d->%d small %d->%d",
			beforeBig, st.TreeUnits["big"], beforeSmall, st.TreeUnits["small"])
	}

	// Reads attribute nothing.
	beforeRead := st.TreeUnits["big"]
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("big")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		for ok := c.First(); ok; ok = c.Next() {
			if _, err := c.Value(); err != nil {
				return err
			}
		}
		return c.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if got := db.TreeStats().TreeUnits["big"]; got != beforeRead {
		t.Fatalf("a read view moved the attribution counter: %d -> %d", beforeRead, got)
	}
}

// TestStatsReadOnlyOpenAttributesNothing pins the attribution's
// reader side: a tree opened only through a read-only view has no
// entry in TreeUnits at all — the counter set exists for a tree once
// a writer opens it, never for a read (an entry with zero units would
// be an observable claim that the tree produced pages this open).
func TestStatsReadOnlyOpenAttributesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openOrCreate(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		_, _, err = tr.Get([]byte("k"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if units, ok := db.TreeStats().TreeUnits["t"]; ok {
		t.Fatalf("a read-only open attributed %d units under %q: want no entry", units, "t")
	}
}

// TestTreeStatsDroppedTreeFoldingAndConservation verifies committed DropTree
// and DropTreeLenient unit folding, rollback preservation, same-batch
// DropTree+CreateTree retention without double-counting, same-batch
// DropTree+CreateTree+DropTree deduplication, elided vs committed parallel
// UpdateScoped create+write+drop attribution conservation, and concurrent
// TreeStats snapshot atomicity.
func TestTreeStatsDroppedTreeFoldingAndConservation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "drop-fold.pando")
	db, err := Create(path, Options{NoChecksums: true}, func(tx *Tx) error {
		a, err := tx.CreateTree("a", TreeConfig{Branch: BranchBuffered, SidecarDepth: 1})
		if err != nil {
			return err
		}
		for i := range 400 {
			h := uint32(i) * 2654435761
			if err := a.Put([]byte{byte(h >> 24), byte(h >> 16), byte(h >> 8), byte(i)}, bytes.Repeat([]byte{'a'}, 48)); err != nil {
				return err
			}
		}
		b, err := tx.CreateTree("b", TreeConfig{})
		if err != nil {
			return err
		}
		if err := b.Put([]byte("ext"), bytes.Repeat([]byte{'b'}, 32<<10)); err != nil {
			return err
		}
		c, err := tx.CreateTree("c", TreeConfig{})
		if err != nil {
			return err
		}
		i := 0
		if err := c.Load(func() ([]byte, []byte, bool, error) {
			if i >= 300 {
				return nil, nil, false, nil
			}
			i++
			return fmt.Appendf(nil, "ck-%04d", i), bytes.Repeat([]byte{'c'}, 64), true, nil
		}); err != nil {
			return err
		}
		d, err := tx.CreateTree("d", TreeConfig{})
		if err != nil {
			return err
		}
		return d.Put([]byte("dk"), []byte("dv"))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ts0 := db.TreeStats()
	kindsA := ts0.TreeUnitKinds["a"]
	kindsB := ts0.TreeUnitKinds["b"]
	kindsC := ts0.TreeUnitKinds["c"]
	kindsD := ts0.TreeUnitKinds["d"]
	if kindsA.Total() == 0 || kindsB.Overflow == 0 || kindsC.Bulk == 0 || kindsD.Leaf == 0 {
		t.Fatalf("unexpected initial kinds: a=%+v b=%+v c=%+v d=%+v", kindsA, kindsB, kindsC, kindsD)
	}

	// 1. Rolled-back DropTree and rolled-back DropTreeLenient MUST NOT remove or fold TreeUnits.
	errAbort := errors.New("abort-drop")
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if derr := tx.DropTree("a"); derr != nil {
			return derr
		}
		if _, derr := tx.DropTreeLenient("b"); derr != nil {
			return derr
		}
		return errAbort
	}); !errors.Is(err, errAbort) {
		t.Fatalf("rolled-back drop err = %v, want errAbort", err)
	}
	tsAfterAbort := db.TreeStats()
	if tsAfterAbort.DroppedTreeUnits != 0 || tsAfterAbort.DroppedTreeUnitKinds != (UnitKinds{}) {
		t.Fatalf("rolled-back drop folded units: %+v", tsAfterAbort)
	}
	if tsAfterAbort.TreeUnitKinds["a"] != kindsA || tsAfterAbort.TreeUnitKinds["b"] != kindsB {
		t.Fatalf("rolled-back drop altered TreeUnitKinds: got a=%+v b=%+v", tsAfterAbort.TreeUnitKinds["a"], tsAfterAbort.TreeUnitKinds["b"])
	}

	// 2. Committed DropTree removes "a" from TreeUnits/TreeUnitKinds and folds exact kinds into DroppedTreeUnitKinds.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return tx.DropTree("a")
	}); err != nil {
		t.Fatal(err)
	}
	ts1 := db.TreeStats()
	st1 := db.Stats()
	if _, ok := ts1.TreeUnits["a"]; ok {
		t.Fatalf("dropped tree 'a' remained in TreeUnits: %v", ts1.TreeUnits)
	}
	if _, ok := ts1.TreeUnitKinds["a"]; ok {
		t.Fatalf("dropped tree 'a' remained in TreeUnitKinds: %v", ts1.TreeUnitKinds)
	}
	if ts1.DroppedTreeUnitKinds != kindsA || ts1.DroppedTreeUnits != kindsA.Total() ||
		st1.DroppedTreeUnitKinds != kindsA || st1.DroppedTreeUnits != kindsA.Total() {
		t.Fatalf("after dropping 'a': Stats=(%d, %+v) TreeStats=(%d, %+v), want (%d, %+v)",
			st1.DroppedTreeUnits, st1.DroppedTreeUnitKinds, ts1.DroppedTreeUnits, ts1.DroppedTreeUnitKinds, kindsA.Total(), kindsA)
	}
	if ts1.RPLUnits == 0 || ts1.RPLUnits != db.p.RPLUnits() || st1.RPLUnits != ts1.RPLUnits {
		t.Fatalf("after dropping 'a' RPL attribution mismatch: Stats=%d TreeStats=%d pager=%d", st1.RPLUnits, ts1.RPLUnits, db.p.RPLUnits())
	}

	// 3. Committed DropTreeLenient (even over a corrupted page) folds exact kinds into DroppedTreeUnitKinds.
	var bRoot node.UnitID
	if err := db.View(func(tx *Tx) error {
		bh, verr := tx.Tree("b")
		if verr != nil {
			return verr
		}
		bRoot = bh.t.Root()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	mutateDiskFrame(t, path, Options{NoChecksums: true}, bRoot, 1, func(plain []byte) {
		plain[0] = 0xFF // corrupt root type byte so DropTree refuses and DropTreeLenient skips it
	})
	db, err = Open(path, Options{NoChecksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Seed fresh allocations into "b" wouldn't work since its root is corrupt, so seed "b2"
	// with overflow + leaf units, corrupt a child or drop "b2" via DropTreeLenient!
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if _, lerr := tx.DropTreeLenient("b"); lerr != nil {
			return lerr
		}
		b2, cerr := tx.CreateTree("b2", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		return b2.Put([]byte("ext"), bytes.Repeat([]byte{'x'}, 16<<10))
	}); err != nil {
		t.Fatal(err)
	}
	kindsB2 := db.TreeStats().TreeUnitKinds["b2"]
	if kindsB2.Overflow == 0 || kindsB2.Leaf == 0 {
		t.Fatalf("expected b2 leaf+overflow allocations, got %+v", kindsB2)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, lerr := tx.DropTreeLenient("b2")
		return lerr
	}); err != nil {
		t.Fatal(err)
	}
	ts2 := db.TreeStats()
	if _, ok := ts2.TreeUnits["b2"]; ok {
		t.Fatalf("leniently dropped tree 'b2' remained in TreeUnits: %v", ts2.TreeUnits)
	}
	if ts2.DroppedTreeUnitKinds != kindsB2 || db.Stats().DroppedTreeUnitKinds != kindsB2 {
		t.Fatalf("after DropTreeLenient('b2'): got %+v, want %+v", ts2.DroppedTreeUnitKinds, kindsB2)
	}

	// 4. Same-batch DropTree + CreateTree of the same name retains live TreeUnits without folding into DroppedTreeUnits.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		d, terr := tx.Tree("d")
		if terr != nil {
			return terr
		}
		return d.Put([]byte("dk2"), []byte("dv2"))
	}); err != nil {
		t.Fatal(err)
	}
	beforeRecreate := db.TreeStats().TreeUnitKinds["d"]
	if beforeRecreate.Total() == 0 {
		t.Fatal("expected non-zero units on 'd' before recreate")
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if derr := tx.DropTree("d"); derr != nil {
			return derr
		}
		dNew, cerr := tx.CreateTree("d", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		return dNew.Put([]byte("recreated"), []byte("val"))
	}); err != nil {
		t.Fatal(err)
	}
	ts3 := db.TreeStats()
	if ts3.DroppedTreeUnitKinds != kindsB2 {
		t.Fatalf("same-batch DropTree+CreateTree folded recreated tree into DroppedTreeUnitKinds: got %+v, want %+v", ts3.DroppedTreeUnitKinds, kindsB2)
	}
	if ts3.TreeUnits["d"] <= beforeRecreate.Total() {
		t.Fatalf("recreated tree 'd' units = %d, want > %d", ts3.TreeUnits["d"], beforeRecreate.Total())
	}

	// 5. Same-batch DropTree + CreateTree + Put + DropTree deduplicates tx.dropped and folds once.
	var midKindsD UnitKinds
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if derr := tx.DropTree("d"); derr != nil {
			return derr
		}
		dMid, cerr := tx.CreateTree("d", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		if perr := dMid.Put([]byte("mid"), []byte("val")); perr != nil {
			return perr
		}
		midKindsD = db.TreeStats().TreeUnitKinds["d"]
		return tx.DropTree("d")
	}); err != nil {
		t.Fatal(err)
	}
	wantDropped := addUnitKinds(kindsB2, midKindsD)
	ts4 := db.TreeStats()
	if _, ok := ts4.TreeUnits["d"]; ok {
		t.Fatalf("twice-dropped tree 'd' remained in TreeUnits: %v", ts4.TreeUnits)
	}
	if ts4.DroppedTreeUnitKinds != wantDropped || db.Stats().DroppedTreeUnitKinds != wantDropped {
		t.Fatalf("after Drop+Create+Drop('d'): got %+v, want %+v", ts4.DroppedTreeUnitKinds, wantDropped)
	}

	// 6. Parallel UpdateScoped transient create+write+drop attribution:
	// (a) An elided net-clean parallel batch (co-batched with a read-only sibling,
	//     taking db.p.Abort() without advancing WrittenBytes) neither leaks into
	//     TreeUnits nor attributes unwritten units to DroppedTreeUnits.
	// (b) A committed parallel batch (co-batched with a mutating sibling, taking
	//     db.p.Commit()) folds physically written transient shard units into
	//     DroppedTreeUnits without leaking into TreeUnits.
	totalAttributedUnits := func(ts TreeStats) uint64 {
		var live uint64
		for _, u := range ts.TreeUnits {
			live += u
		}
		return live + ts.DroppedTreeUnits + ts.RegistryUnits
	}
	runParallelTransientDrop := func(label string, target *DB, transientName string, siblingOp func(*Tree) error) {
		t.Helper()
		par := runCoScoped(t, target, []func() error{
			func() error {
				return target.UpdateScoped(context.Background(), []string{transientName}, func(tx *Tx) error {
					tr, cerr := tx.CreateTree(transientName, TreeConfig{})
					if cerr != nil {
						return cerr
					}
					if perr := tr.Put([]byte("pk"), bytes.Repeat([]byte{'p'}, 16<<10)); perr != nil {
						return perr
					}
					return tx.DropTree(transientName)
				})
			},
			func() error {
				return target.UpdateScoped(context.Background(), []string{"c"}, func(tx *Tx) error {
					tr, terr := tx.Tree("c")
					if terr != nil {
						return terr
					}
					return siblingOp(tr)
				})
			},
		})
		if !par {
			t.Fatalf("expected co-batched parallel UpdateScoped execution (%s)", label)
		}
	}

	stBeforeElided := db.Stats()
	attrBeforeElided := totalAttributedUnits(ts4)
	runParallelTransientDrop("elided", db, "transient-par", func(tr *Tree) error {
		_, _, gerr := tr.Get([]byte("ck-0001"))
		return gerr
	})
	ts5a := db.TreeStats()
	st5a := db.Stats()
	if _, ok := ts5a.TreeUnits["transient-par"]; ok {
		t.Fatalf("elided net-clean parallel transient tree leaked into TreeUnits: %v", ts5a.TreeUnits)
	}
	if _, ok := ts5a.TreeUnitKinds["transient-par"]; ok {
		t.Fatalf("elided net-clean parallel transient tree leaked into TreeUnitKinds: %v", ts5a.TreeUnitKinds)
	}
	if st5a.WrittenBytes != stBeforeElided.WrittenBytes || st5a.Commits != stBeforeElided.Commits ||
		st5a.RPLUnits != stBeforeElided.RPLUnits || ts5a.RPLUnits != st5a.RPLUnits {
		t.Fatalf("elided net-clean parallel batch advanced storage counters: WrittenBytes %d->%d Commits %d->%d RPLUnits %d->(%d,%d)",
			stBeforeElided.WrittenBytes, st5a.WrittenBytes, stBeforeElided.Commits, st5a.Commits, stBeforeElided.RPLUnits, st5a.RPLUnits, ts5a.RPLUnits)
	}
	if ts5a.DroppedTreeUnitKinds != wantDropped || ts5a.DroppedTreeUnits != wantDropped.Total() ||
		st5a.DroppedTreeUnitKinds != wantDropped || totalAttributedUnits(ts5a) != attrBeforeElided {
		t.Fatalf("elided net-clean parallel batch attributed unwritten units: TreeStats=%+v Stats=%+v wantDropped=%+v",
			ts5a, st5a, wantDropped)
	}
	if gotBytes := totalAttributedUnits(ts5a) * UnitSize; gotBytes > st5a.WrittenBytes {
		t.Fatalf("attributed bytes %d exceed WrittenBytes %d after elided parallel batch", gotBytes, st5a.WrittenBytes)
	}

	// Verify the conservation ceiling on a fresh cold-reopened store as well
	// (where WrittenBytes is just the 96-byte open slot sync, so attributing
	// discarded 16 KiB shard slabs would immediately exceed WrittenBytes).
	freshPath := filepath.Join(t.TempDir(), "elided-fresh.pando")
	freshSeed, err := Create(freshPath, Options{}, func(tx *Tx) error {
		tr, cerr := tx.CreateTree("c", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		return tr.Put([]byte("ck"), []byte("cv"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := freshSeed.Close(); err != nil {
		t.Fatal(err)
	}
	freshDB, err := Open(freshPath, Options{})
	if err != nil {
		t.Fatal(err)
	}
	freshBeforeWB := freshDB.Stats().WrittenBytes
	runParallelTransientDrop("fresh-elided", freshDB, "transient-par", func(tr *Tree) error {
		_, _, gerr := tr.Get([]byte("ck"))
		return gerr
	})
	freshTS := freshDB.TreeStats()
	freshST := freshDB.Stats()
	if cerr := freshDB.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if freshST.WrittenBytes != freshBeforeWB || totalAttributedUnits(freshTS) != 0 ||
		totalAttributedUnits(freshTS)*UnitSize > freshST.WrittenBytes {
		t.Fatalf("freshDB elided parallel batch violated WrittenBytes conservation: attributedUnits=%d WrittenBytes=%d (before=%d)",
			totalAttributedUnits(freshTS), freshST.WrittenBytes, freshBeforeWB)
	}

	runParallelTransientDrop("committed", db, "transient-par-committed", func(tr *Tree) error {
		return tr.Put([]byte("ck-par"), []byte("cv-par"))
	})
	ts5b := db.TreeStats()
	st5b := db.Stats()
	if _, ok := ts5b.TreeUnits["transient-par-committed"]; ok {
		t.Fatalf("committed parallel transient tree leaked into TreeUnits: %v", ts5b.TreeUnits)
	}
	if _, ok := ts5b.TreeUnitKinds["transient-par-committed"]; ok {
		t.Fatalf("committed parallel transient tree leaked into TreeUnitKinds: %v", ts5b.TreeUnitKinds)
	}
	if st5b.Commits != st5a.Commits+1 || st5b.WrittenBytes <= st5a.WrittenBytes {
		t.Fatalf("committed parallel batch failed to advance storage counters: WrittenBytes %d->%d Commits %d->%d",
			st5a.WrittenBytes, st5b.WrittenBytes, st5a.Commits, st5b.Commits)
	}
	if ts5b.DroppedTreeUnits <= ts5a.DroppedTreeUnits ||
		ts5b.DroppedTreeUnitKinds.Leaf <= wantDropped.Leaf ||
		ts5b.DroppedTreeUnitKinds.Overflow < wantDropped.Overflow+4 ||
		ts5b.DroppedTreeUnits != ts5b.DroppedTreeUnitKinds.Total() ||
		st5b.DroppedTreeUnitKinds != ts5b.DroppedTreeUnitKinds ||
		ts5b.RPLUnits == 0 || st5b.RPLUnits != ts5b.RPLUnits {
		t.Fatalf("committed parallel transient tree units did not fold properly: TreeStats=%+v Stats=%+v prev=%+v",
			ts5b, st5b, wantDropped)
	}
	if gotBytes := totalAttributedUnits(ts5b) * UnitSize; gotBytes > st5b.WrittenBytes {
		t.Fatalf("attributed bytes %d exceed WrittenBytes %d after committed parallel batch", gotBytes, st5b.WrittenBytes)
	}

	// 7. Concurrent TreeStats() readers racing sequential DropTree commits observe atomic conservation
	// (no tree's fixed pre-allocated units are ever missed or double-counted).
	const raceTrees = 48
	baseDropped := db.TreeStats().DroppedTreeUnits
	var expectedPerTree uint64
	var totalExpected uint64
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for i := range raceTrees {
			tr, cerr := tx.CreateTree(fmt.Sprintf("rt-%02d", i), TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := tr.Put([]byte("k"), []byte("v")); perr != nil {
				return perr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	preRace := db.TreeStats()
	for i := range raceTrees {
		u := preRace.TreeUnits[fmt.Sprintf("rt-%02d", i)]
		if u == 0 {
			t.Fatalf("rt-%02d allocated 0 units", i)
		}
		expectedPerTree = u
		totalExpected += u
	}
	_ = expectedPerTree

	stop := make(chan struct{})
	var readerWg sync.WaitGroup
	for g := range 4 {
		readerWg.Add(1)
		go func(g int) {
			defer readerWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				snap := db.TreeStats()
				var liveRace uint64
				for i := range raceTrees {
					liveRace += snap.TreeUnits[fmt.Sprintf("rt-%02d", i)]
				}
				foldedRace := snap.DroppedTreeUnits - baseDropped
				if liveRace+foldedRace != totalExpected {
					t.Errorf("reader %d observed non-atomic fold conservation: live=%d + folded=%d != %d",
						g, liveRace, foldedRace, totalExpected)
					return
				}
			}
		}(g)
	}
	for i := range raceTrees {
		name := fmt.Sprintf("rt-%02d", i)
		if err := db.Update(context.Background(), func(tx *Tx) error {
			return tx.DropTree(name)
		}); err != nil {
			close(stop)
			readerWg.Wait()
			t.Fatal(err)
		}
	}
	close(stop)
	readerWg.Wait()

	finalTS := db.TreeStats()
	if finalTS.DroppedTreeUnits-baseDropped != totalExpected {
		t.Fatalf("final folded race units = %d, want %d", finalTS.DroppedTreeUnits-baseDropped, totalExpected)
	}
}

func addUnitKinds(a, b UnitKinds) UnitKinds {
	return UnitKinds{
		Leaf:     a.Leaf + b.Leaf,
		Branch:   a.Branch + b.Branch,
		Sidecar:  a.Sidecar + b.Sidecar,
		Overflow: a.Overflow + b.Overflow,
		Bulk:     a.Bulk + b.Bulk,
	}
}

// TestTreeStatsStagedAttributionRollbackAndIsolation verifies transaction-staged
// per-tree unit attribution across rolled-back creates/drops, multi-closure
// partial savepoint rollbacks, batch commit publication failures, concurrent
// TreeStats polling during uncommitted creates, and pure read-only opens inside
// Update and UpdateScoped followed by later mutations.
func TestTreeStatsStagedAttributionRollbackAndIsolation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "staged-units.pando")
	db, err := Create(path, Options{}, func(tx *Tx) error {
		for _, name := range []string{"cold-serial", "cold-oos", "cold-recreate", "cold-drop-recreate-empty", "cold-del-last", "cold-par-del-last", "hot", "hot2"} {
			tr, cerr := tx.CreateTree(name, TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := tr.Put([]byte("k"), []byte("v")); perr != nil {
				return perr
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

	// Reopen cold so db.treeUnits starts empty while db.cat is pre-seeded with nil units.
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	assertNoTreeEntry := func(where string, names ...string) {
		t.Helper()
		ts := db.TreeStats()
		for _, name := range names {
			if u, ok := ts.TreeUnits[name]; ok {
				t.Fatalf("%s: unexpected TreeUnits[%q] = %d (all=%v)", where, name, u, ts.TreeUnits)
			}
			if k, ok := ts.TreeUnitKinds[name]; ok {
				t.Fatalf("%s: unexpected TreeUnitKinds[%q] = %+v", where, name, k)
			}
		}
	}

	// 1. Rolled-back CreateTree (empty, with Put, poisoned Load, and Put + DropTree)
	// leaves zero phantom entries in TreeUnits/TreeUnitKinds and zero DroppedTreeUnits.
	errAbort := errors.New("abort-staging")
	for _, tc := range []struct {
		name string
		fn   func(tx *Tx) error
	}{
		{
			name: "empty",
			fn: func(tx *Tx) error {
				if _, cerr := tx.CreateTree("staging-empty", TreeConfig{}); cerr != nil {
					return cerr
				}
				return errAbort
			},
		},
		{
			name: "put",
			fn: func(tx *Tx) error {
				return abortAfterCreateAndPut(tx, "staging-put", 16<<10, errAbort)
			},
		},
		{
			name: "poisoned-load",
			fn: func(tx *Tx) error {
				tr, cerr := tx.CreateTree("staging-poison", TreeConfig{})
				if cerr != nil {
					return cerr
				}
				step := 0
				_ = tr.Load(func() ([]byte, []byte, bool, error) {
					step++
					switch step {
					case 1:
						return []byte("b"), []byte("1"), true, nil
					case 2:
						return []byte("a"), []byte("2"), true, nil // unsorted -> poisons tx
					default:
						return nil, nil, false, nil
					}
				})
				return nil
			},
		},
		{
			name: "put-and-drop",
			fn: func(tx *Tx) error {
				tr, cerr := tx.CreateTree("staging-drop", TreeConfig{})
				if cerr != nil {
					return cerr
				}
				if perr := tr.Put([]byte("k"), []byte("v")); perr != nil {
					return perr
				}
				if derr := tx.DropTree("staging-drop"); derr != nil {
					return derr
				}
				return errAbort
			},
		},
	} {
		if uerr := db.Update(context.Background(), tc.fn); uerr == nil {
			t.Fatalf("rolled-back %s unexpectedly succeeded", tc.name)
		}
		assertNoTreeEntry("after rolled-back "+tc.name, "staging-empty", "staging-put", "staging-poison", "staging-drop")
		if ts := db.TreeStats(); ts.DroppedTreeUnits != 0 || db.Stats().DroppedTreeUnits != 0 {
			t.Fatalf("rolled-back %s leaked DroppedTreeUnits: %+v", tc.name, ts)
		}
	}

	// 2. Concurrent TreeStats() during an uncommitted CreateTree("uncommitted")
	// must NOT observe "uncommitted" until the batch commits.
	inClosure := make(chan struct{})
	finishClosure := make(chan struct{})
	updateDone := make(chan error, 1)
	go func() {
		updateDone <- db.Update(context.Background(), func(tx *Tx) error {
			tr, cerr := tx.CreateTree("uncommitted", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := tr.Put([]byte("uk"), []byte("uv")); perr != nil {
				return perr
			}
			close(inClosure)
			<-finishClosure
			return nil
		})
	}()
	<-inClosure
	assertNoTreeEntry("while uncommitted closure is blocked", "uncommitted")
	close(finishClosure)
	if uerr := <-updateDone; uerr != nil {
		t.Fatal(uerr)
	}
	if got := db.TreeStats().TreeUnits["uncommitted"]; got == 0 {
		t.Fatalf("committed 'uncommitted' tree missing or zero in TreeStats: %v", db.TreeStats().TreeUnits)
	}

	// 3. Pure read-only tx.Tree("cold-serial") inside Update and out-of-scope
	// tx.Tree("cold-oos") inside parallel UpdateScoped (with another dirty tree
	// advancing db.cat), followed by a later Update mutating both cold trees.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		cold, terr := tx.Tree("cold-serial")
		if terr != nil {
			return terr
		}
		if v, ok, gerr := cold.Get([]byte("k")); gerr != nil || !ok || string(v) != "v" {
			return fmt.Errorf("cold-serial Get = (%q, %v, %v)", v, ok, gerr)
		}
		// Cold empty CreateTree + DropTree in the same serial batch (0 units) must neither leak nor fold.
		if _, cerr := tx.CreateTree("transient-empty-serial", TreeConfig{}); cerr != nil {
			return cerr
		}
		if derr := tx.DropTree("transient-empty-serial"); derr != nil {
			return derr
		}
		// Emptying cold-del-last via DeleteRange(nil, nil) allocates 0 tree units while dirtying the tree.
		delLast, terr := tx.Tree("cold-del-last")
		if terr != nil {
			return terr
		}
		if derr := delLast.DeleteRange(nil, nil); derr != nil {
			return fmt.Errorf("cold-del-last DeleteRange: %w", derr)
		}
		// Cold existing tree dropped and recreated empty in the same batch upgrades pending created=true.
		if derr := tx.DropTree("cold-drop-recreate-empty"); derr != nil {
			return derr
		}
		if _, cerr := tx.CreateTree("cold-drop-recreate-empty", TreeConfig{}); cerr != nil {
			return cerr
		}
		hot, terr := tx.Tree("hot")
		if terr != nil {
			return terr
		}
		return hot.Put([]byte("hk1"), []byte("hv1"))
	}); err != nil {
		t.Fatal(err)
	}
	assertNoTreeEntry("after serial read-only open", "cold-serial", "transient-empty-serial")
	if ent := db.cat.Load().lookup("cold-serial"); ent == nil || ent.units != nil {
		t.Fatalf("serial read-only open cached non-nil units in db.cat for cold-serial: %+v", ent)
	}
	if u, ok := db.TreeStats().TreeUnits["cold-del-last"]; !ok || u != 0 {
		t.Fatalf("dirty 0-allocation DeleteRange on cold-del-last = (%d, %v), want (0, true)", u, ok)
	}
	if _, ok := db.TreeStats().TreeUnits["cold-drop-recreate-empty"]; !ok {
		t.Fatalf("cold drop + empty recreate missing from TreeUnits: %v", db.TreeStats().TreeUnits)
	}

	par := runCoScoped(t, db, []func() error{
		func() error {
			return db.UpdateScoped(context.Background(), []string{"hot", "transient-empty-par"}, func(tx *Tx) error {
				cold, terr := tx.Tree("cold-oos")
				if terr != nil {
					return terr
				}
				if v, ok, gerr := cold.Get([]byte("k")); gerr != nil || !ok || string(v) != "v" {
					return fmt.Errorf("cold-oos Get = (%q, %v, %v)", v, ok, gerr)
				}
				if werr := cold.Put([]byte("bad"), []byte("bad")); !errors.Is(werr, ErrOutOfScope) {
					return fmt.Errorf("cold-oos Put = %v, want ErrOutOfScope", werr)
				}
				if _, cerr := tx.CreateTree("transient-empty-par", TreeConfig{}); cerr != nil {
					return cerr
				}
				if derr := tx.DropTree("transient-empty-par"); derr != nil {
					return derr
				}
				// Create + Drop + Create + Drop in parallel shard exercises foldInto duplicate-drop skip,
				// and Trees(nil, nil) exercises deferRegistry's closed-created skip.
				if _, cerr := tx.CreateTree("transient-empty-par", TreeConfig{}); cerr != nil {
					return cerr
				}
				if derr := tx.DropTree("transient-empty-par"); derr != nil {
					return derr
				}
				if names, lerr := tx.Trees(nil, nil); lerr != nil {
					return lerr
				} else if slices.Contains(names, "transient-empty-par") {
					return fmt.Errorf("dropped deferred tree listed in Trees: %v", names)
				}
				hot, terr := tx.Tree("hot")
				if terr != nil {
					return terr
				}
				return hot.Put([]byte("hk2"), []byte("hv2"))
			})
		},
		func() error {
			return db.UpdateScoped(context.Background(), []string{"hot2", "empty-live-par", "cold-par-del-last"}, func(tx *Tx) error {
				if _, cerr := tx.CreateTree("empty-live-par", TreeConfig{}); cerr != nil {
					return cerr
				}
				if bounded, lerr := tx.Trees([]byte("hot"), []byte("hot3")); lerr != nil {
					return lerr
				} else if slices.Contains(bounded, "empty-live-par") || !slices.Contains(bounded, "hot2") {
					return fmt.Errorf("bounded deferred Trees = %v, want hot2 without empty-live-par", bounded)
				}
				delPar, terr := tx.Tree("cold-par-del-last")
				if terr != nil {
					return terr
				}
				if derr := delPar.DeleteRange(nil, nil); derr != nil {
					return fmt.Errorf("cold-par-del-last DeleteRange: %w", derr)
				}
				hot2, terr := tx.Tree("hot2")
				if terr != nil {
					return terr
				}
				return hot2.Put([]byte("h2k"), []byte("h2v"))
			})
		},
	})
	if !par {
		t.Fatal("expected co-batched parallel UpdateScoped execution")
	}
	assertNoTreeEntry("after parallel out-of-scope read-only open", "cold-oos", "transient-empty-par")
	if ent := db.cat.Load().lookup("cold-oos"); ent == nil || ent.units != nil {
		t.Fatalf("parallel read-only open cached non-nil units in db.cat for cold-oos: %+v", ent)
	}
	if _, ok := db.TreeStats().TreeUnits["empty-live-par"]; !ok {
		t.Fatalf("parallel empty CreateTree missing from TreeUnits: %v", db.TreeStats().TreeUnits)
	}
	if u, ok := db.TreeStats().TreeUnits["cold-par-del-last"]; !ok || u != 0 {
		t.Fatalf("parallel dirty 0-allocation DeleteRange = (%d, %v), want (0, true)", u, ok)
	}

	// Subsequent mutation on both previously read-only cold trees MUST install and attribute them!
	if err := db.Update(context.Background(), func(tx *Tx) error {
		cs, terr := tx.Tree("cold-serial")
		if terr != nil {
			return terr
		}
		if perr := cs.Put([]byte("mutated"), []byte("now-attributed")); perr != nil {
			return perr
		}
		co, terr := tx.Tree("cold-oos")
		if terr != nil {
			return terr
		}
		emitted := false
		return co.Load(func() ([]byte, []byte, bool, error) {
			if emitted {
				return nil, nil, false, nil
			}
			emitted = true
			return []byte("bulk-key"), []byte("bulk-val"), true, nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	afterColdMut := db.TreeStats()
	if afterColdMut.TreeUnitKinds["cold-serial"].Leaf == 0 || afterColdMut.TreeUnitKinds["cold-oos"].Bulk == 0 {
		t.Fatalf("subsequent mutations failed to attribute expected kinds: %+v", afterColdMut.TreeUnitKinds)
	}
	if db.cat.Load().lookup("cold-serial").units == nil || db.cat.Load().lookup("cold-oos").units == nil {
		t.Fatal("subsequent mutations on cold trees failed to cache units in db.cat")
	}

	// 4. Multi-closure single-batch partial savepoint rollback:
	// - Closure 1 creates "batch-keep" + Put (1 leaf) and opens "cold-recreate" read-only.
	// - Closure 2 (co-batched in the same serial batch!) creates "batch-abort" + Put,
	//   drops+recreates "batch-keep" + extra Put, and drops+recreates "cold-recreate" + Put,
	//   then fails with errAbort (triggering tx.restore(ts) to after Closure 1!).
	// - Closure 3 verifies "batch-keep" still sees Closure 1's key and commits.
	var wantKeepUnits uint64
	batchErrs := runCoBatchedUpdates(t, db, []func(*Tx) error{
		func(tx *Tx) error {
			keep, cerr := tx.CreateTree("batch-keep", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := keep.Put([]byte("k1"), []byte("v1")); perr != nil {
				return perr
			}
			wantKeepUnits = keep.ent.units.Snapshot().Total()
			coldRec, terr := tx.Tree("cold-recreate")
			if terr != nil {
				return terr
			}
			_, _, gerr := coldRec.Get([]byte("k"))
			return gerr
		},
		func(tx *Tx) error {
			ab, cerr := tx.CreateTree("batch-abort", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := ab.Put([]byte("ak"), bytes.Repeat([]byte{'a'}, 8<<10)); perr != nil {
				return perr
			}
			if derr := tx.DropTree("batch-keep"); derr != nil {
				return derr
			}
			keep2, cerr := tx.CreateTree("batch-keep", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := keep2.Put([]byte("k2"), bytes.Repeat([]byte{'x'}, 16<<10)); perr != nil {
				return perr
			}
			if derr := tx.DropTree("cold-recreate"); derr != nil {
				return derr
			}
			cr2, cerr := tx.CreateTree("cold-recreate", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := cr2.Put([]byte("ck"), []byte("cv")); perr != nil {
				return perr
			}
			return errAbort
		},
		func(tx *Tx) error {
			keep, terr := tx.Tree("batch-keep")
			if terr != nil {
				return terr
			}
			v, ok, gerr := keep.Get([]byte("k1"))
			if gerr != nil || !ok || string(v) != "v1" {
				return fmt.Errorf("restored batch-keep Get(k1) = (%q, %v, %v)", v, ok, gerr)
			}
			return nil
		},
	})
	if batchErrs[0] != nil || !errors.Is(batchErrs[1], errAbort) || batchErrs[2] != nil {
		t.Fatalf("multi-closure errs = %v", batchErrs)
	}
	assertNoTreeEntry("after multi-closure partial rollback", "batch-abort", "cold-recreate")
	if got := db.TreeStats().TreeUnits["batch-keep"]; got == 0 || got != wantKeepUnits {
		t.Fatalf("batch-keep units after partial rollback = %d, want %d", got, wantKeepUnits)
	}
	if db.TreeStats().DroppedTreeUnits != 0 {
		t.Fatalf("partial rollback leaked DroppedTreeUnits = %d", db.TreeStats().DroppedTreeUnits)
	}

	// Committed serial CreateTree + Put + DropTree folds non-zero transient units into DroppedTreeUnits.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, cerr := tx.CreateTree("transient-put-serial", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		if perr := tr.Put([]byte("tk"), []byte("tv")); perr != nil {
			return perr
		}
		return tx.DropTree("transient-put-serial")
	}); err != nil {
		t.Fatal(err)
	}
	assertNoTreeEntry("after serial transient put+drop", "transient-put-serial")
	if db.TreeStats().DroppedTreeUnits == 0 {
		t.Fatal("serial CreateTree+Put+DropTree failed to fold transient units into DroppedTreeUnits")
	}

	// 5. Batch commit publication failure (commitErr != nil):
	// In a parallel UpdateScoped batch on a tight MaxSize store, Shard 0 succeeds
	// with CreateTree("pubfail-temp")->Put->DropTree("pubfail-temp") and
	// CreateTree("pubfail-live")->Put while Shard 1 creates trees whose deferred
	// registry fold overflows MaxSize during applyParallel/foldInto -> commitErr != nil!
	smallDB, err := Create("", Options{Memory: true, MaxSize: 32 << 10}, func(tx *Tx) error {
		base, cerr := tx.CreateTree("base", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		return base.Put([]byte("bk"), bytes.Repeat([]byte{'b'}, 2048))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer smallDB.Close()
	baseDroppedBefore := smallDB.TreeStats().DroppedTreeUnits

	var pfErr0, pfErr1 error
	pfScope1 := make([]string, 96)
	for i := range pfScope1 {
		pfScope1[i] = fmt.Sprintf("pf-reg-%03d-%s", i, bytes.Repeat([]byte{'r'}, 64))
	}
	parFail := runCoScoped(t, smallDB, []func() error{
		func() error {
			pfErr0 = smallDB.UpdateScoped(context.Background(), []string{"pubfail-temp", "pubfail-live"}, func(tx *Tx) error {
				tmp, cerr := tx.CreateTree("pubfail-temp", TreeConfig{})
				if cerr != nil {
					return cerr
				}
				if perr := tmp.Put([]byte("tk"), []byte("tv")); perr != nil {
					return perr
				}
				if derr := tx.DropTree("pubfail-temp"); derr != nil {
					return derr
				}
				live, cerr := tx.CreateTree("pubfail-live", TreeConfig{})
				if cerr != nil {
					return cerr
				}
				return live.Put([]byte("lk"), []byte("lv"))
			})
			return nil
		},
		func() error {
			pfErr1 = smallDB.UpdateScoped(context.Background(), pfScope1, func(tx *Tx) error {
				for _, name := range pfScope1 {
					if _, cerr := tx.CreateTree(name, TreeConfig{}); cerr != nil {
						return cerr
					}
				}
				return nil
			})
			return nil
		},
	})
	if !parFail {
		t.Fatal("expected co-batched parallel UpdateScoped execution on smallDB")
	}
	if !errors.Is(pfErr0, ErrMaxSize) || !errors.Is(pfErr1, ErrMaxSize) {
		t.Fatalf("expected ErrMaxSize batch publication failure, got (%v, %v)", pfErr0, pfErr1)
	}
	pfTS := smallDB.TreeStats()
	for _, forbidden := range append([]string{"pubfail-temp", "pubfail-live"}, pfScope1...) {
		if u, ok := pfTS.TreeUnits[forbidden]; ok {
			t.Fatalf("failed batch leaked %q (%d units) into TreeStats.TreeUnits", forbidden, u)
		}
	}
	if pfTS.DroppedTreeUnits != baseDroppedBefore {
		t.Fatalf("failed batch folded transient drop into DroppedTreeUnits: got %d, want %d",
			pfTS.DroppedTreeUnits, baseDroppedBefore)
	}

	// 6. Parallel foldInto registry-mutation failures (leaderReg.Delete and empty-tree
	// leaderReg.Put returning ErrCorrupt after sibling shard allocates donorLeaf)
	// must abort the batch without folding DroppedTreeUnits or leaking TreeUnits,
	// and walkRegistry must surface corrupt registry overflow values at Open.
	for _, foldOp := range []string{"drop", "create-empty"} {
		foldPath := filepath.Join(t.TempDir(), "fold-err-"+foldOp+".pando")
		foldOpt := Options{NoChecksums: true}
		fdb, ferr := Create(foldPath, foldOpt, func(tx *Tx) error {
			if _, cerr := tx.CreateTree("b", TreeConfig{}); cerr != nil {
				return cerr
			}
			for i := range 160 {
				if _, cerr := tx.CreateTree(fmt.Sprintf("m-pad-%04d-%s", i, strings.Repeat("p", 32)), TreeConfig{}); cerr != nil {
					return cerr
				}
			}
			zd, cerr := tx.CreateTree("z_drop", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := zd.Put([]byte("zk"), []byte("zv")); perr != nil {
				return perr
			}
			zdRec := zd.ent.rec
			zdRec.Root = zd.t.Root()
			donor, cerr := tx.CreateTree("donor", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := donor.Put([]byte("z_drop"), tree.EncodeRegRecord(zdRec)); perr != nil {
				return perr
			}
			tail, cerr := tx.CreateTree("z_tail", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			return tail.Put([]byte("t"), []byte("pin"))
		})
		if ferr != nil {
			t.Fatal(ferr)
		}
		var donorLeaf, regRoot node.UnitID
		var regCfg node.Config
		if verr := fdb.View(func(tx *Tx) error {
			dh, terr := tx.Tree("donor")
			if terr != nil {
				return terr
			}
			donorLeaf = dh.t.Root()
			return nil
		}); verr != nil {
			t.Fatal(verr)
		}
		if uerr := fdb.Update(context.Background(), func(tx *Tx) error { return tx.DropTree("donor") }); uerr != nil {
			t.Fatal(uerr)
		}
		if verr := fdb.View(func(tx *Tx) error {
			regRoot, regCfg = tx.reg().Root(), fdb.regCfg
			return nil
		}); verr != nil {
			t.Fatal(verr)
		}
		if cerr := fdb.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		mutateDiskFrame(t, foldPath, foldOpt, regRoot, 1, func(plain []byte) {
			sc := (node.BranchPlain{}).SepCount(&regCfg, plain)
			(node.BranchPlain{}).SetChild(&regCfg, plain, sc-1, donorLeaf)
		})

		fdb2, ferr := Open(foldPath, foldOpt)
		if ferr != nil {
			t.Fatal(ferr)
		}
		if foldOp == "drop" {
			// Touch z_drop first so z_drop has a live counter in fdb2.treeUnits before the failing parallel drop.
			if uerr := fdb2.Update(context.Background(), func(tx *Tx) error {
				tr, terr := tx.Tree("z_drop")
				if terr != nil {
					return terr
				}
				return tr.Put([]byte("zk2"), []byte("zv2"))
			}); uerr != nil {
				_ = fdb2.Close()
				t.Fatal(uerr)
			}
		}
		wantZDropUnits := fdb2.TreeStats().TreeUnits["z_drop"]
		w0CheckedReg := make(chan struct{})
		var e0, e1 error
		scope0 := []string{"z_drop"}
		if foldOp == "create-empty" {
			scope0 = []string{"z_empty_new"}
		}
		runCoScoped(t, fdb2, []func() error{
			func() error {
				e0 = fdb2.UpdateScoped(context.Background(), scope0, func(tx *Tx) error {
					defer close(w0CheckedReg)
					if foldOp == "drop" {
						return tx.DropTree("z_drop")
					}
					_, cerr := tx.CreateTree("z_empty_new", TreeConfig{})
					return cerr
				})
				return nil
			},
			func() error {
				e1 = fdb2.UpdateScoped(context.Background(), []string{"b"}, func(tx *Tx) error {
					<-w0CheckedReg
					trB, terr := tx.Tree("b")
					if terr != nil {
						return terr
					}
					for i := 0; i < 128 && tx.w.MaxAllocEpoch(donorLeaf, 1) < 2; i++ {
						if perr := trB.Put(fmt.Appendf(nil, "kb-%04d", i), bytes.Repeat([]byte{'B'}, 512)); perr != nil {
							return perr
						}
					}
					return nil
				})
				return nil
			},
		})
		if !errors.Is(e0, ErrCorrupt) || !errors.Is(e1, ErrCorrupt) {
			_ = fdb2.Close()
			t.Fatalf("foldInto(%s) errs = (%v, %v), want ErrCorrupt", foldOp, e0, e1)
		}
		gotTS := fdb2.TreeStats()
		if gotTS.DroppedTreeUnits != 0 || gotTS.TreeUnits["z_drop"] != wantZDropUnits {
			_ = fdb2.Close()
			t.Fatalf("foldInto(%s) failure mutated TreeStats: got %+v, want z_drop=%d dropped=0",
				foldOp, gotTS, wantZDropUnits)
		}
		if _, leaked := gotTS.TreeUnits["z_empty_new"]; leaked {
			_ = fdb2.Close()
			t.Fatalf("foldInto(%s) failure leaked z_empty_new into TreeUnits", foldOp)
		}
		_ = fdb2.Close()
	}

	// Corrupt overflow-valued registry entry surfaces c.Value() ErrCorrupt in walkRegistry on Open.
	ovRegPath := filepath.Join(t.TempDir(), "corrupt-reg-overflow.pando")
	ovDB, err := Create(ovRegPath, Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var ovRegRoot node.UnitID
	var ovHW uint64
	if err := ovDB.Update(context.Background(), func(tx *Tx) error {
		if perr := tx.reg().Put([]byte("corrupt-overflow"), bytes.Repeat([]byte{'V'}, 3000)); perr != nil {
			return perr
		}
		ovRegRoot = tx.reg().Root()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ovHW = ovDB.Stats().FrontierUnits
	if err := ovDB.Close(); err != nil {
		t.Fatal(err)
	}
	// Corrupt the overflow extent unit (any data unit >= 2 other than ovRegRoot and the RPL tail).
	f, err := os.OpenFile(ovRegPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	corruptedExtent := false
	var hdr [1]byte
	for uid := uint64(2); uid < ovHW; uid++ {
		if node.UnitID(uid) == ovRegRoot {
			continue
		}
		if _, rerr := f.ReadAt(hdr[:], int64(uid)*UnitSize); rerr == nil && hdr[0] == node.PageOverflowHead {
			if _, werr := f.WriteAt([]byte{0xAA}, int64(uid)*UnitSize+64); werr != nil {
				_ = f.Close()
				t.Fatal(werr)
			}
			corruptedExtent = true
			break
		}
	}
	_ = f.Close()
	if !corruptedExtent {
		t.Fatal("failed to locate registry overflow extent frame")
	}
	if badDB, oerr := Open(ovRegPath, Options{}); !errors.Is(oerr, ErrCorrupt) {
		if badDB != nil {
			_ = badDB.Close()
		}
		t.Fatalf("Open over corrupt registry overflow extent = %v, want ErrCorrupt", oerr)
	}
}

type gatedPageReader struct {
	tree.PageReader
	frames  atomic.Int64
	onFrame func()
}

func (g *gatedPageReader) Frame(first node.UnitID, n int) ([]byte, error) {
	g.frames.Add(1)
	if g.onFrame != nil {
		g.onFrame()
	}
	return g.PageReader.Frame(first, n)
}

func runCoBatchedUpdates(t *testing.T, db *DB, fns []func(*Tx) error) []error {
	t.Helper()
	holdBatch := make(chan struct{})
	releaseHold := make(chan struct{})
	errs := make([]error, len(fns))
	var holdErr error
	var wg sync.WaitGroup
	wg.Add(1 + len(fns))
	go func() {
		defer wg.Done()
		holdErr = db.Update(context.Background(), func(*Tx) error {
			close(holdBatch)
			<-releaseHold
			return nil
		})
	}()
	<-holdBatch
	for i, fn := range fns {
		queued := len(db.writeq)
		go func(idx int, f func(*Tx) error) {
			defer wg.Done()
			errs[idx] = db.Update(context.Background(), f)
		}(i, fn)
		for len(db.writeq) <= queued {
			runtime.Gosched()
		}
	}
	close(releaseHold)
	wg.Wait()
	if holdErr != nil {
		t.Fatalf("co-batch holder Update failed: %v", holdErr)
	}
	return errs
}

func flipUnitByteAt(t *testing.T, f *os.File, uid node.UnitID) (int64, byte) {
	t.Helper()
	off := int64(uid) * UnitSize
	var orig [1]byte
	if _, err := f.ReadAt(orig[:], off); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{orig[0] ^ 0xFF}, off); err != nil {
		t.Fatal(err)
	}
	return off, orig[0]
}

func abortAfterCreateAndPut(tx *Tx, name string, valLen int, abortErr error) error {
	tr, err := tx.CreateTree(name, TreeConfig{})
	if err != nil {
		return err
	}
	if err := tr.Put([]byte("staged"), bytes.Repeat([]byte{'s'}, valLen)); err != nil {
		return err
	}
	return abortErr
}

// TestCrossProcessTreeStatsPeerDropReconciliation verifies that CrossProcess
// handles reconcile per-tree write attribution (TreeStats.TreeUnits /
// TreeUnitKinds -> DroppedTreeUnits / DroppedTreeUnitKinds and Stats.DroppedTree*)
// across peer DropTree / DropTreeLenient commits on View, Snapshot, and Update
// (including empty-registry regRoot == 0 fast paths, pure-reader zero-tree fast
// paths, transient registry read faults, rolled-back CreateTree staging after a
// peer drop, and concurrent lagging/current reader reconciliation races).
func TestCrossProcessTreeStatsPeerDropReconciliation(t *testing.T) {
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{
			MaxReaders:    16,
			RetryInterval: 2 * time.Millisecond,
		},
	}
	path := filepath.Join(t.TempDir(), "cp-tree-stats.pando")
	dbA, err := Create(path, cpOpt, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer dbA.Close()

	dbB, err := Open(path, cpOpt)
	if err != nil {
		t.Fatal(err)
	}
	defer dbB.Close()

	dbReader, err := Open(path, cpOpt)
	if err != nil {
		t.Fatal(err)
	}
	defer dbReader.Close()

	// Seed four distinct page-kind profiles on dbA.
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		tv, cerr := tx.CreateTree("t-view", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		if perr := tv.Put([]byte("kv"), bytes.Repeat([]byte{'v'}, 256)); perr != nil {
			return perr
		}
		ts, cerr := tx.CreateTree("t-snap", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		if perr := ts.Put([]byte("ks"), bytes.Repeat([]byte{'s'}, 16<<10)); perr != nil {
			return perr
		}
		tu, cerr := tx.CreateTree("t-upd", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		idx := 0
		if lerr := tu.Load(func() ([]byte, []byte, bool, error) {
			if idx >= 120 {
				return nil, nil, false, nil
			}
			idx++
			return fmt.Appendf(nil, "ku-%04d", idx), bytes.Repeat([]byte{'u'}, 48), true, nil
		}); lerr != nil {
			return lerr
		}
		tl, cerr := tx.CreateTree("t-last", TreeConfig{Branch: BranchBuffered, SidecarDepth: 1})
		if cerr != nil {
			return cerr
		}
		for i := range 220 {
			h := uint32(i) * 2654435761
			if perr := tl.Put([]byte{byte(h >> 24), byte(h >> 16), byte(h >> 8), byte(i)}, bytes.Repeat([]byte{'l'}, 48)); perr != nil {
				return perr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	initTS := dbA.TreeStats()
	kView := initTS.TreeUnitKinds["t-view"]
	kSnap := initTS.TreeUnitKinds["t-snap"]
	kUpd := initTS.TreeUnitKinds["t-upd"]
	kLast := initTS.TreeUnitKinds["t-last"]
	if kView.Leaf == 0 || kSnap.Overflow == 0 || kUpd.Bulk == 0 || kLast.Sidecar == 0 {
		t.Fatalf("unexpected initial kinds: view=%+v snap=%+v upd=%+v last=%+v", kView, kSnap, kUpd, kLast)
	}

	assertReconciled := func(where string, wantDropped UnitKinds, wantLive ...string) {
		t.Helper()
		ts := dbA.TreeStats()
		st := dbA.Stats()
		if len(ts.TreeUnits) != len(wantLive) || len(ts.TreeUnitKinds) != len(wantLive) {
			t.Fatalf("%s: live tree map len = (%d, %d), want %v (got %v)",
				where, len(ts.TreeUnits), len(ts.TreeUnitKinds), wantLive, ts.TreeUnits)
		}
		for _, live := range wantLive {
			if u, ok := ts.TreeUnits[live]; !ok || u == 0 || ts.TreeUnitKinds[live].Total() != u {
				t.Fatalf("%s: live tree %q missing or inconsistent in %+v", where, live, ts)
			}
		}
		if ts.DroppedTreeUnitKinds != wantDropped || ts.DroppedTreeUnits != wantDropped.Total() ||
			st.DroppedTreeUnitKinds != wantDropped || st.DroppedTreeUnits != wantDropped.Total() {
			t.Fatalf("%s: dropped = TreeStats(%d, %+v) Stats(%d, %+v), want (%d, %+v)",
				where, ts.DroppedTreeUnits, ts.DroppedTreeUnitKinds,
				st.DroppedTreeUnits, st.DroppedTreeUnitKinds, wantDropped.Total(), wantDropped)
		}
	}
	peerDrop := func(name string, lenient bool) {
		t.Helper()
		if uerr := dbB.Update(context.Background(), func(tx *Tx) error {
			if lenient {
				_, derr := tx.DropTreeLenient(name)
				return derr
			}
			return tx.DropTree(name)
		}); uerr != nil {
			t.Fatalf("peer drop %q: %v", name, uerr)
		}
	}

	// Pure-reader handle (len(treeUnits) == 0) advances treeUnitsSeq in 0 allocs and 0 dropped units.
	if err := dbReader.View(func(tx *Tx) error {
		names, terr := tx.Trees(nil, nil)
		if terr != nil || len(names) != 4 {
			return fmt.Errorf("reader trees = (%v, %v)", names, terr)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if rts := dbReader.TreeStats(); len(rts.TreeUnits) != 0 || rts.DroppedTreeUnits != 0 || dbReader.treeUnitsSeq.Load() != 2 {
		t.Fatalf("pure reader post-View state = (%+v, seq=%d)", rts, dbReader.treeUnitsSeq.Load())
	}

	// 1. Peer drop reconciled via dbA.View, followed by lock-free fast path verification.
	snPreDrop, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	peerDrop("t-view", false)
	assertReconciled("before dbA observes t-view drop", UnitKinds{}, "t-view", "t-snap", "t-upd", "t-last")
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		_ = snPreDrop.Close()
		t.Fatal(err)
	}
	wantDropped := kView
	assertReconciled("after dbA.View reconciles t-view", wantDropped, "t-snap", "t-upd", "t-last")

	// Verify lock-free fast path when seq <= dbA.treeUnitsSeq.Load() (both < and ==):
	// holding treeUnitsMu on the same goroutine must not deadlock warm View or a
	// lagging-seq reconciliation against a real earlier pinned snapshot.
	dbA.treeUnitsMu.Lock()
	dbA.reconcileAdoptedTreeUnits(snPreDrop.s, snPreDrop.s.Root(), snPreDrop.Seq())
	ferr := dbA.View(func(*Tx) error { return nil })
	dbA.treeUnitsMu.Unlock()
	if cerr := snPreDrop.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if ferr != nil {
		t.Fatal(ferr)
	}

	// 2. Peer drop reconciled via dbA.Snapshot.
	peerDrop("t-snap", false)
	sn, err := dbA.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if cerr := sn.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	wantDropped = addUnitKinds(wantDropped, kSnap)
	assertReconciled("after dbA.Snapshot reconciles t-snap", wantDropped, "t-upd", "t-last")

	// 3. Peer drop reconciled via dbA.Update, combined with a rolled-back CreateTree("t-upd") + Put.
	peerDrop("t-upd", true)
	errAbort := errors.New("abort-recreate-after-peer-drop")
	if uerr := dbA.Update(context.Background(), func(tx *Tx) error {
		return abortAfterCreateAndPut(tx, "t-upd", 12<<10, errAbort)
	}); !errors.Is(uerr, errAbort) {
		t.Fatalf("rolled-back CreateTree after peer drop = %v, want errAbort", uerr)
	}
	wantDropped = addUnitKinds(wantDropped, kUpd)
	assertReconciled("after dbA.Update reconciles t-upd and rolls back CreateTree", wantDropped, "t-last")

	// 4. Peer drops the last remaining tree ("t-last" -> regRoot == 0): reconciled in 0 allocs and 0 page reads.
	peerDrop("t-last", false)
	snEmpty, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snEmpty.s.Root() != 0 {
		_ = snEmpty.Close()
		t.Fatalf("expected regRoot == 0 after dropping all trees, got %d", snEmpty.s.Root())
	}
	zeroReader := &gatedPageReader{PageReader: snEmpty.s}
	if !freshHandles {
		preEmptySeq := dbA.treeUnitsSeq.Load()
		var zeroCounter tree.UnitCounters
		allocs := testing.AllocsPerRun(10, func() {
			dbA.treeUnits["t-last"] = treeUnitEntry{units: &zeroCounter, liveSeq: preEmptySeq}
			dbA.treeUnitsSeq.Store(preEmptySeq)
			dbA.reconcileAdoptedTreeUnits(zeroReader, 0, snEmpty.Seq())
		})
		// Restore live counter for the real single reconciliation via dbA.View below.
		realLast := new(tree.UnitCounters)
		realLast.AddKinds(tree.UnitKinds(kLast))
		dbA.treeUnits["t-last"] = treeUnitEntry{units: realLast, liveSeq: preEmptySeq}
		dbA.treeUnitsSeq.Store(preEmptySeq)
		if allocs != 0 {
			_ = snEmpty.Close()
			t.Fatalf("regRoot == 0 reconciliation allocated %v objects, want 0", allocs)
		}
	}
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		_ = snEmpty.Close()
		t.Fatal(err)
	}
	if cerr := snEmpty.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if zeroReader.frames.Load() != 0 {
		t.Fatalf("regRoot == 0 reconciliation read %d frames, want 0", zeroReader.frames.Load())
	}
	wantDropped = addUnitKinds(wantDropped, kLast)
	assertReconciled("after regRoot == 0 reconciles t-last", wantDropped)

	// 5. Incomplete registry probes leave treeUnitsSeq unstamped for same-sequence
	// retry once transient faults clear, partial multi-leaf/overflow probes fold
	// confirmed drops without double-folding on retry, and uncommitted/committed
	// CreateTree updates over unreconciled entries preserve exact conservation.
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if cerr := createMaintTestTree(tx, "t-guard", "g", TreeConfig{}, 8, 64); cerr != nil {
			return cerr
		}
		return createMaintTestTree(tx, "t-keep", "k", TreeConfig{}, 8, 64)
	}); err != nil {
		t.Fatal(err)
	}
	kGuard := dbA.TreeStats().TreeUnitKinds["t-guard"]
	kKeep := dbA.TreeStats().TreeUnitKinds["t-keep"]
	if kGuard.Total() == 0 || kKeep.Total() == 0 {
		t.Fatalf("expected attributed units on t-guard/t-keep, got %+v / %+v", kGuard, kKeep)
	}
	peerDrop("t-guard", false)
	dropSeq := dbB.p.Meta().Seq
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	regByteOff, origByte := flipUnitByteAt(t, f, dbB.p.Root())
	// View observes corrupt registry root during reconcileAdoptedTreeUnits and inside tx.Trees:
	// neither t-guard nor t-keep may be falsely folded, and treeUnitsSeq must NOT advance to dropSeq.
	if verr := dbA.View(func(tx *Tx) error {
		_, terr := tx.Trees(nil, nil)
		return terr
	}); !errors.Is(verr, ErrCorrupt) {
		t.Fatalf("View over corrupt registry root = %v, want ErrCorrupt", verr)
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq >= dropSeq {
		t.Fatalf("incomplete registry probe stamped treeUnitsSeq = %d, want < %d", gotSeq, dropSeq)
	}
	assertReconciled("after transient registry corruption skip", wantDropped, "t-guard", "t-keep")

	// Repair the flipped byte on disk WITHOUT advancing seq via any peer commit:
	// the next dbA.View at the SAME sequence dropSeq must retry reconcileAdoptedTreeUnits,
	// fold t-guard into DroppedTreeUnits, and stamp treeUnitsSeq = dropSeq.
	if _, werr := f.WriteAt([]byte{origByte}, regByteOff); werr != nil {
		t.Fatal(werr)
	}
	if verr := dbA.View(func(tx *Tx) error {
		names, terr := tx.Trees(nil, nil)
		if terr != nil {
			return terr
		}
		if len(names) != 1 || names[0] != "t-keep" {
			return fmt.Errorf("post-repair Trees = %v, want [t-keep]", names)
		}
		return nil
	}); verr != nil {
		t.Fatal(verr)
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != dropSeq {
		t.Fatalf("same-seq post-repair View treeUnitsSeq = %d, want %d", gotSeq, dropSeq)
	}
	wantDropped = addUnitKinds(wantDropped, kGuard)
	assertReconciled("after same-seq post-repair View reconciles t-guard", wantDropped, "t-keep")

	// Partial registry probe failure (len(dead) > 0 && !complete): "a-short" in the left
	// registry leaf resolves as missing without touching the corrupted right registry leaf
	// covering "zz-dead", folding "a-short" once while keeping treeUnitsSeq unstamped so
	// same-seq retry after repair folds "zz-dead" without double-folding "a-short".
	fillNames := []string{
		"m-fill-1-" + strings.Repeat("m", 1100),
		"m-fill-2-" + strings.Repeat("n", 1100),
		"z-fill-1-" + strings.Repeat("y", 1100),
		"z-fill-2-" + strings.Repeat("z", 1100),
	}
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		for _, fn := range fillNames {
			if _, cerr := tx.CreateTree(fn, TreeConfig{}); cerr != nil {
				return cerr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	nonDropSeq := dbB.p.Meta().Seq
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != nonDropSeq {
		t.Fatalf("complete zero-drop probe treeUnitsSeq = %d, want %d", gotSeq, nonDropSeq)
	}
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if cerr := createMaintTestTree(tx, "a-short", "a", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		return createMaintTestTree(tx, "zz-dead", "d", TreeConfig{}, 4, 64)
	}); err != nil {
		t.Fatal(err)
	}
	kAShort := dbA.TreeStats().TreeUnitKinds["a-short"]
	kZDead := dbA.TreeStats().TreeUnitKinds["zz-dead"]
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		if derr := tx.DropTree("a-short"); derr != nil {
			return derr
		}
		return tx.DropTree("zz-dead")
	}); err != nil {
		t.Fatal(err)
	}
	partialSeq := dbB.p.Meta().Seq
	rootFrame, err := dbB.p.Frame(dbB.p.Root(), 1)
	if err != nil {
		t.Fatal(err)
	}
	leftLeafPage, err := (node.BranchPlain{}).Descend(&dbB.regCfg, rootFrame, []byte("t-keep"), nil)
	if err != nil || leftLeafPage == 0 {
		t.Fatalf("registry root Descend(t-keep) = (%d, %v)", leftLeafPage, err)
	}
	rightLeafPage, err := (node.BranchPlain{}).Descend(&dbB.regCfg, rootFrame, []byte("zz-dead"), nil)
	if err != nil || rightLeafPage == 0 || rightLeafPage == leftLeafPage {
		t.Fatalf("registry root Descend(zz-dead) = (%d, %v), left=%d", rightLeafPage, err, leftLeafPage)
	}
	rightLeafOff, origRightLeaf := flipUnitByteAt(t, f, rightLeafPage)
	if verr := dbA.View(func(*Tx) error { return nil }); verr != nil {
		t.Fatal(verr)
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq >= partialSeq {
		t.Fatalf("partial registry probe stamped treeUnitsSeq = %d, want < %d", gotSeq, partialSeq)
	}
	wantDropped = addUnitKinds(wantDropped, kAShort)
	assertReconciled("after partial registry probe folds a-short only", wantDropped, "zz-dead", "t-keep")

	// Repair rightLeafPage and transiently corrupt leftLeafPage's type byte: because the
	// first partial probe already verified "t-keep" alive at partialSeq (advancing its
	// liveSeq to partialSeq), the same-seq retry via dbA.View must probe only "zz-dead"
	// without re-probing leftLeafPage, fold "zz-dead", and stamp treeUnitsSeq = partialSeq.
	if _, werr := f.WriteAt([]byte{origRightLeaf}, rightLeafOff); werr != nil {
		t.Fatal(werr)
	}
	leftLeafOff, origLeftLeaf := flipUnitByteAt(t, f, leftLeafPage)
	verrRetry := dbA.View(func(*Tx) error { return nil })
	if _, werr := f.WriteAt([]byte{origLeftLeaf}, leftLeafOff); werr != nil {
		t.Fatal(werr)
	}
	if verrRetry != nil {
		t.Fatal(verrRetry)
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != partialSeq {
		t.Fatalf("post-repair partial retry treeUnitsSeq = %d, want %d", gotSeq, partialSeq)
	}
	wantDropped = addUnitKinds(wantDropped, kZDead)
	assertReconciled("after same-seq retry folds zz-dead without double-folding a-short", wantDropped, "t-keep")
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		for _, fn := range fillNames {
			if derr := tx.DropTree(fn); derr != nil {
				return derr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Pre-batch transient registry fault during Update (reconcileAdoptedTreeUnits fails before
	// tx runs, then disk read fault clears inside the Update closure):
	// (a) Rolled-back CreateTree + DropTree + CreateTree leaves unreconciled dbA.treeUnits unmutated;
	// (b) Multi-closure partial rollback (CreateTree -> rolled-back DropTree+CreateTree -> Put)
	//     followed by commit folds the unreconciled pre-drop counter in commitTreeUnits without
	//     mutating it during rollback and without masking remaining peer-dropped trees.
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if cerr := createMaintTestTree(tx, "t-recreate", "r", TreeConfig{}, 6, 64); cerr != nil {
			return cerr
		}
		return createMaintTestTree(tx, "t-peer-dead", "p", TreeConfig{}, 6, 64)
	}); err != nil {
		t.Fatal(err)
	}
	kRecreateOld := dbA.TreeStats().TreeUnitKinds["t-recreate"]
	kPeerDead := dbA.TreeStats().TreeUnitKinds["t-peer-dead"]
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		if derr := tx.DropTree("t-recreate"); derr != nil {
			return derr
		}
		return tx.DropTree("t-peer-dead")
	}); err != nil {
		t.Fatal(err)
	}
	peerSeq := dbB.p.Meta().Seq
	peerRegOff, origPeerByte := flipUnitByteAt(t, f, dbB.p.Root())

	// (a) Whole-Update rollback after CreateTree + Put + DropTree + CreateTree + Put.
	if uerr := dbA.Update(context.Background(), func(tx *Tx) error {
		if _, werr := f.WriteAt([]byte{origPeerByte}, peerRegOff); werr != nil {
			return werr
		}
		tr1, cerr := tx.CreateTree("t-recreate", TreeConfig{})
		if cerr != nil {
			return cerr
		}
		if perr := tr1.Put([]byte("k1"), bytes.Repeat([]byte{'a'}, 8<<10)); perr != nil {
			return perr
		}
		if derr := tx.DropTree("t-recreate"); derr != nil {
			return derr
		}
		if err := abortAfterCreateAndPut(tx, "t-recreate", 16<<10, errAbort); !errors.Is(err, errAbort) {
			return err
		}
		if _, werr := f.WriteAt([]byte{origPeerByte ^ 0xFF}, peerRegOff); werr != nil {
			return werr
		}
		return errAbort
	}); !errors.Is(uerr, errAbort) {
		t.Fatalf("rolled-back Create+Drop+Create(t-recreate) = %v, want errAbort", uerr)
	}
	if got := dbA.TreeStats().TreeUnitKinds["t-recreate"]; got != kRecreateOld {
		t.Fatalf("rolled-back Create+Drop+Create mutated unreconciled entry: got %+v, want %+v", got, kRecreateOld)
	}
	assertReconciled("after rolled-back Create+Drop+Create over unreconciled entry",
		wantDropped, "t-recreate", "t-peer-dead", "t-keep")

	// (b) Multi-closure co-batched Update: Closure 1 repairs disk and creates t-recreate;
	// Closure 2 drops+recreates t-recreate with 16 KiB overflow Put and rolls back via tx.restore;
	// Closure 3 writes to restored t-recreate and commits.
	var wantRecreateNew UnitKinds
	coErrs := runCoBatchedUpdates(t, dbA, []func(*Tx) error{
		func(tx *Tx) error {
			if _, werr := f.WriteAt([]byte{origPeerByte}, peerRegOff); werr != nil {
				return werr
			}
			tr, cerr := tx.CreateTree("t-recreate", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			return tr.Put([]byte("k1"), []byte("v1"))
		},
		func(tx *Tx) error {
			if derr := tx.DropTree("t-recreate"); derr != nil {
				return derr
			}
			return abortAfterCreateAndPut(tx, "t-recreate", 16<<10, errAbort)
		},
		func(tx *Tx) error {
			tr, terr := tx.Tree("t-recreate")
			if terr != nil {
				return terr
			}
			if v, ok, gerr := tr.Get([]byte("k1")); gerr != nil || !ok || string(v) != "v1" {
				return fmt.Errorf("restored t-recreate Get(k1) = (%q, %v, %v)", v, ok, gerr)
			}
			if perr := tr.Put([]byte("k3"), bytes.Repeat([]byte{'n'}, 8<<10)); perr != nil {
				return perr
			}
			wantRecreateNew = UnitKinds(tr.ent.units.Snapshot())
			return nil
		},
	})
	if coErrs[0] != nil || !errors.Is(coErrs[1], errAbort) || coErrs[2] != nil {
		t.Fatalf("co-batched CreateTree over unreconciled entry errs = %v", coErrs)
	}
	commitSeq := dbA.p.Meta().Seq
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq >= peerSeq {
		t.Fatalf("commit over unreconciled base stamped treeUnitsSeq = %d, want < %d", gotSeq, peerSeq)
	}
	if got := dbA.TreeStats().TreeUnitKinds["t-recreate"]; got != wantRecreateNew || wantRecreateNew.Overflow == 0 {
		t.Fatalf("committed recreated t-recreate kinds = %+v, want %+v (Overflow > 0)", got, wantRecreateNew)
	}
	wantDropped = addUnitKinds(wantDropped, kRecreateOld)
	assertReconciled("after committed CreateTree folds unreconciled pre-drop counter",
		wantDropped, "t-recreate", "t-peer-dead", "t-keep")

	// Subsequent View at commitSeq reconciles the remaining peer-dropped tree ("t-peer-dead")
	// without double-folding t-recreate and stamps treeUnitsSeq = commitSeq.
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != commitSeq {
		t.Fatalf("post-commit View treeUnitsSeq = %d, want %d", gotSeq, commitSeq)
	}
	wantDropped = addUnitKinds(wantDropped, kPeerDead)
	assertReconciled("after post-commit View reconciles t-peer-dead", wantDropped, "t-recreate", "t-keep")

	peerDrop("t-recreate", false)
	peerDrop("t-keep", false)
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	wantDropped = addUnitKinds(addUnitKinds(wantDropped, wantRecreateNew), kKeep)
	assertReconciled("after dropping t-recreate and t-keep", wantDropped)

	// 6. Per-entry liveSeq provenance under lagging CrossProcess readers and
	//    incomplete pre-batch reconciliation (both regRoot != 0 and regRoot == 0),
	//    catalog unit-pointer non-orphaning, advanceOpenLiveSeqLocked across
	//    open0/openRest/open/folded, and real peer-committed S1 < S2 first-lock
	//    monotonicity without timers or synthetic sequence numbers.

	// (a) Non-empty registry (regRoot != 0): lagging readers pinned at real peer
	// commits S1 (where "t-recreate" is still alive and "t-old-s1" was dropped)
	// and S1_5 (where "t-recreate" and "t-old-s15" were dropped) run after
	// dbA.Update commits brand-new "a-brand-new" and recreates "t-recreate" at
	// S2 > S1_5 > S1 under an incomplete pre-batch reconciliation (treeUnitsSeq < S1).
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if cerr := createMaintTestTree(tx, "t-old-s1", "o1", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		if cerr := createMaintTestTree(tx, "t-old-s15", "o2", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		if cerr := createMaintTestTree(tx, "t-recreate", "rv1", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		return createMaintTestTree(tx, "t-stay", "st", TreeConfig{}, 4, 64)
	}); err != nil {
		t.Fatal(err)
	}
	tsSeed6a := dbA.TreeStats()
	kOldS1 := tsSeed6a.TreeUnitKinds["t-old-s1"]
	kOldS15 := tsSeed6a.TreeUnitKinds["t-old-s15"]
	kRecV1 := tsSeed6a.TreeUnitKinds["t-recreate"]
	baseSeq6a := dbA.treeUnitsSeq.Load()

	// Peer drops "t-old-s1" at S1 ("t-recreate", "t-old-s15", and "t-stay" remain alive at S1).
	peerDrop("t-old-s1", false)
	snLagS1, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snLagS1.Close()

	lag1Paused := make(chan struct{})
	lag1Resume := make(chan struct{})
	var lag1Once sync.Once
	rLag1 := &gatedPageReader{
		PageReader: snLagS1.s,
		onFrame: func() {
			lag1Once.Do(func() {
				close(lag1Paused)
				<-lag1Resume
			})
		},
	}
	lag1Done := make(chan struct{})
	go func() {
		defer close(lag1Done)
		dbA.reconcileAdoptedTreeUnits(rLag1, snLagS1.s.Root(), snLagS1.Seq())
	}()
	<-lag1Paused

	// Peer drops "t-recreate" and "t-old-s15" at S1_5 ("t-stay" keeps regRoot != 0).
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		if derr := tx.DropTree("t-recreate"); derr != nil {
			return derr
		}
		return tx.DropTree("t-old-s15")
	}); err != nil {
		close(lag1Resume)
		<-lag1Done
		t.Fatal(err)
	}
	snLagS15, err := dbB.Snapshot()
	if err != nil {
		close(lag1Resume)
		<-lag1Done
		t.Fatal(err)
	}
	defer snLagS15.Close()

	lag15Paused := make(chan struct{})
	lag15Resume := make(chan struct{})
	var lag15Once sync.Once
	rLag15 := &gatedPageReader{
		PageReader: snLagS15.s,
		onFrame: func() {
			lag15Once.Do(func() {
				close(lag15Paused)
				<-lag15Resume
			})
		},
	}
	lag15Done := make(chan struct{})
	go func() {
		defer close(lag15Done)
		dbA.reconcileAdoptedTreeUnits(rLag15, snLagS15.s.Root(), snLagS15.Seq())
	}()
	<-lag15Paused

	// Peer commits S1_8 with a transient root fault so dbA.Update's pre-batch
	// reconcileAdoptedTreeUnits stays incomplete (treeUnitsSeq == baseSeq6a < S1),
	// then dbA.Update repairs disk, creates "a-brand-new", recreates "t-recreate",
	// and updates "t-stay" at newSeq = S2 > S1_5 > S1.
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		_, cerr := tx.CreateTree("t-peer-anchor", TreeConfig{})
		return cerr
	}); err != nil {
		close(lag1Resume)
		close(lag15Resume)
		<-lag1Done
		<-lag15Done
		t.Fatal(err)
	}
	faultOff6a, origByte6a := flipUnitByteAt(t, f, dbB.p.Root())
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if _, werr := f.WriteAt([]byte{origByte6a}, faultOff6a); werr != nil {
			return werr
		}
		if cerr := createMaintTestTree(tx, "a-brand-new", "bn", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		if cerr := createMaintTestTree(tx, "t-recreate", "rv2", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		st, terr := tx.Tree("t-stay")
		if terr != nil {
			return terr
		}
		return st.Put([]byte("st-s2"), bytes.Repeat([]byte{'S'}, 128))
	}); err != nil {
		close(lag1Resume)
		close(lag15Resume)
		<-lag1Done
		<-lag15Done
		t.Fatal(err)
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != baseSeq6a {
		close(lag1Resume)
		close(lag15Resume)
		<-lag1Done
		<-lag15Done
		t.Fatalf("expected incomplete pre-batch probe to keep treeUnitsSeq=%d, got %d", baseSeq6a, gotSeq)
	}
	wantDropped = addUnitKinds(wantDropped, kRecV1)
	tsAtS2 := dbA.TreeStats()
	kBrandNewV1 := tsAtS2.TreeUnitKinds["a-brand-new"]
	kRecV2 := tsAtS2.TreeUnitKinds["t-recreate"]
	if kBrandNewV1.Total() == 0 || kRecV2.Total() == 0 {
		close(lag1Resume)
		close(lag15Resume)
		<-lag1Done
		<-lag15Done
		t.Fatalf("expected live units on a-brand-new and t-recreate at S2, got %+v / %+v", kBrandNewV1, kRecV2)
	}

	// Resume S1 first: "t-old-s1" (liveSeq < S1) folds once, "t-old-s15" advances
	// liveSeq to S1, and "a-brand-new", "t-recreate", and "t-stay" (liveSeq == S2 > S1)
	// must NOT be deleted or have their liveSeq regressed back to S1.
	close(lag1Resume)
	<-lag1Done
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != snLagS1.Seq() {
		close(lag15Resume)
		<-lag15Done
		t.Fatalf("after S1 lagging reconciliation treeUnitsSeq = %d, want %d", gotSeq, snLagS1.Seq())
	}
	wantDropped = addUnitKinds(wantDropped, kOldS1)
	assertReconciled("after S1 lagging reader finishes post-S2",
		wantDropped, "a-brand-new", "t-recreate", "t-old-s15", "t-stay")

	// Before resuming paused rLag15, run a fresh reconciliation at S1_5 so first-lock
	// names collection filters strictly on e.liveSeq < S1_5 (selecting ONLY "t-old-s15"
	// at liveSeq == S1, while skipping "a-brand-new", "t-recreate", and "t-stay" at S2).
	dbA.reconcileAdoptedTreeUnits(snLagS15.s, snLagS15.s.Root(), snLagS15.Seq())
	wantDropped = addUnitKinds(wantDropped, kOldS15)
	assertReconciled("after fresh S1_5 reconciliation filters names by liveSeq < S1_5",
		wantDropped, "a-brand-new", "t-recreate", "t-stay")

	// Advance treeUnitsSeq to S2 via dbA.View, then resume paused rLag15 (whose
	// pre-S2 dead list held both "t-old-s15" and "t-recreate"): "t-old-s15" is
	// already absent (!ok), "t-recreate" has liveSeq == S2 > S1_5, and
	// treeUnitsSeq must not regress from S2 back to S1_5.
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		close(lag15Resume)
		<-lag15Done
		t.Fatal(err)
	}
	s2Seq6a := dbA.treeUnitsSeq.Load()
	if s2Seq6a <= snLagS15.Seq() {
		close(lag15Resume)
		<-lag15Done
		t.Fatalf("expected dbA.View to advance treeUnitsSeq (%d) past S1_5 (%d)", s2Seq6a, snLagS15.Seq())
	}
	close(lag15Resume)
	<-lag15Done
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != s2Seq6a {
		t.Fatalf("stale second-lock reader regressed treeUnitsSeq: got %d, want %d", gotSeq, s2Seq6a)
	}
	assertReconciled("after mid-probe S1_5 lagging reader finishes post-S2",
		wantDropped, "a-brand-new", "t-recreate", "t-stay")
	if got := dbA.TreeStats(); got.TreeUnitKinds["a-brand-new"] != kBrandNewV1 || got.TreeUnitKinds["t-recreate"] != kRecV2 {
		t.Fatalf("lagging readers altered S2 live counters: got %+v / %+v, want %+v / %+v",
			got.TreeUnitKinds["a-brand-new"], got.TreeUnitKinds["t-recreate"], kBrandNewV1, kRecV2)
	}

	// Subsequent dbA.Update opens "a-brand-new" and "t-recreate" from db.cat at S2
	// and allocates overflow extents: TreeStats.TreeUnits must reflect the new writes
	// (proving db.cat cached unit pointers were never orphaned from db.treeUnits).
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		bn, terr := tx.Tree("a-brand-new")
		if terr != nil {
			return terr
		}
		if perr := bn.Put([]byte("cat-check"), bytes.Repeat([]byte{'B'}, 16<<10)); perr != nil {
			return perr
		}
		rc, terr := tx.Tree("t-recreate")
		if terr != nil {
			return terr
		}
		return rc.Put([]byte("cat-check"), bytes.Repeat([]byte{'R'}, 16<<10))
	}); err != nil {
		t.Fatal(err)
	}
	tsAfterCat6a := dbA.TreeStats()
	kBrandNewV2 := tsAfterCat6a.TreeUnitKinds["a-brand-new"]
	kRecV3 := tsAfterCat6a.TreeUnitKinds["t-recreate"]
	kStayFinal := tsAfterCat6a.TreeUnitKinds["t-stay"]
	if kBrandNewV2.Overflow <= kBrandNewV1.Overflow || kRecV3.Overflow <= kRecV2.Overflow {
		t.Fatalf("post-lagging Put did not increment live TreeUnits via db.cat: brand-new %+v->%+v recreate %+v->%+v",
			kBrandNewV1, kBrandNewV2, kRecV2, kRecV3)
	}
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		for _, dn := range []string{"a-brand-new", "t-recreate", "t-stay", "t-peer-anchor"} {
			if derr := tx.DropTree(dn); derr != nil {
				return derr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	wantDropped = addUnitKinds(addUnitKinds(addUnitKinds(wantDropped, kBrandNewV2), kRecV3), kStayFinal)
	assertReconciled("after cleaning up 6a trees", wantDropped)

	// (b) Empty registry (regRoot == 0): lagging reader pinned at real empty-registry
	// peer commit S1 runs after dbA.Update commits "a-brand-new-z" and recreates
	// "t-recreate-z" at S2 > S1 under an incomplete pre-batch reconciliation.
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if cerr := createMaintTestTree(tx, "t-empty-old", "eo", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		return createMaintTestTree(tx, "t-recreate-z", "rz1", TreeConfig{}, 4, 64)
	}); err != nil {
		t.Fatal(err)
	}
	tsSeed6b := dbA.TreeStats()
	kEmptyOld := tsSeed6b.TreeUnitKinds["t-empty-old"]
	kRecZV1 := tsSeed6b.TreeUnitKinds["t-recreate-z"]
	baseSeq6b := dbA.treeUnitsSeq.Load()

	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		if derr := tx.DropTree("t-empty-old"); derr != nil {
			return derr
		}
		return tx.DropTree("t-recreate-z")
	}); err != nil {
		t.Fatal(err)
	}
	snEmptyLag, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snEmptyLag.Close()
	if snEmptyLag.s.Root() != 0 {
		t.Fatalf("expected regRoot == 0 at snEmptyLag, got %d", snEmptyLag.s.Root())
	}

	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		_, cerr := tx.CreateTree("t-fault-z", TreeConfig{})
		return cerr
	}); err != nil {
		t.Fatal(err)
	}
	faultOff6b, origByte6b := flipUnitByteAt(t, f, dbB.p.Root())
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if _, werr := f.WriteAt([]byte{origByte6b}, faultOff6b); werr != nil {
			return werr
		}
		if cerr := createMaintTestTree(tx, "a-brand-new-z", "bnz", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		return createMaintTestTree(tx, "t-recreate-z", "rz2", TreeConfig{}, 4, 64)
	}); err != nil {
		t.Fatal(err)
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != baseSeq6b {
		t.Fatalf("expected incomplete pre-batch probe to keep treeUnitsSeq=%d, got %d", baseSeq6b, gotSeq)
	}
	wantDropped = addUnitKinds(wantDropped, kRecZV1)
	kBrandNewZV1 := dbA.TreeStats().TreeUnitKinds["a-brand-new-z"]
	kRecZV2 := dbA.TreeStats().TreeUnitKinds["t-recreate-z"]

	// Lagging reader at snEmptyLag (regRoot == 0, seq == S1 < S2) folds ONLY
	// "t-empty-old" (liveSeq < S1) while preserving "a-brand-new-z" and "t-recreate-z".
	dbA.reconcileAdoptedTreeUnits(snEmptyLag.s, snEmptyLag.s.Root(), snEmptyLag.Seq())
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != snEmptyLag.Seq() {
		t.Fatalf("after empty-registry lagging reconciliation treeUnitsSeq = %d, want %d", gotSeq, snEmptyLag.Seq())
	}
	wantDropped = addUnitKinds(wantDropped, kEmptyOld)
	assertReconciled("after regRoot == 0 lagging reader finishes post-S2",
		wantDropped, "a-brand-new-z", "t-recreate-z")

	// Verify db.cat non-orphaning after regRoot == 0 lagging reconciliation.
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		bn, terr := tx.Tree("a-brand-new-z")
		if terr != nil {
			return terr
		}
		if perr := bn.Put([]byte("cat-z"), bytes.Repeat([]byte{'Z'}, 16<<10)); perr != nil {
			return perr
		}
		rc, terr := tx.Tree("t-recreate-z")
		if terr != nil {
			return terr
		}
		return rc.Put([]byte("cat-z"), bytes.Repeat([]byte{'Y'}, 16<<10))
	}); err != nil {
		t.Fatal(err)
	}
	tsAfterCat6b := dbA.TreeStats()
	kBrandNewZV2 := tsAfterCat6b.TreeUnitKinds["a-brand-new-z"]
	kRecZV3 := tsAfterCat6b.TreeUnitKinds["t-recreate-z"]
	if kBrandNewZV2.Overflow <= kBrandNewZV1.Overflow || kRecZV3.Overflow <= kRecZV2.Overflow {
		t.Fatalf("post-empty-lagging Put did not increment live TreeUnits via db.cat: %+v->%+v, %+v->%+v",
			kBrandNewZV1, kBrandNewZV2, kRecZV2, kRecZV3)
	}
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		for _, dn := range []string{"a-brand-new-z", "t-recreate-z", "t-fault-z"} {
			if derr := tx.DropTree(dn); derr != nil {
				return derr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	wantDropped = addUnitKinds(addUnitKinds(wantDropped, kBrandNewZV2), kRecZV3)
	assertReconciled("after cleaning up 6b trees", wantDropped)

	// (c) advanceOpenLiveSeqLocked across tx.open0, tx.openRest, tx.open (33 open
	// trees in one serial Update), and tx.folded (disjoint parallel UpdateScoped):
	// immediately after each commit over an incomplete pre-batch probe, every
	// tracked entry's liveSeq equals the new commit sequence so reconciliation at
	// that sequence takes the len(names) == 0 zero-read exit.
	wideFill := []string{
		"p-fill-1-" + strings.Repeat("p", 1100),
		"p-fill-2-" + strings.Repeat("q", 1100),
		"y-fill-1-" + strings.Repeat("x", 1100),
		"y-fill-2-" + strings.Repeat("y", 1100),
	}
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		for _, fn := range wideFill {
			if _, cerr := tx.CreateTree(fn, TreeConfig{}); cerr != nil {
				return cerr
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	const leftOpenCount = 32 // 1 in open0 + 31 in openRest; 33rd ("zz-open-32") lands in tx.open and right leaf
	rightOpenName := "zz-open-32"
	leftScope := make([]string, leftOpenCount)
	for i := range leftOpenCount {
		leftScope[i] = fmt.Sprintf("a-open-%02d", i)
	}
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		for _, name := range leftScope {
			tr, cerr := tx.CreateTree(name, TreeConfig{})
			if cerr != nil {
				return cerr
			}
			if perr := tr.Put([]byte("k0"), []byte("v0")); perr != nil {
				return perr
			}
		}
		tr, cerr := tx.CreateTree(rightOpenName, TreeConfig{})
		if cerr != nil {
			return cerr
		}
		return tr.Put([]byte("k0"), []byte("v0"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		_, cerr := tx.CreateTree("zz-peer-bump-1", TreeConfig{})
		return cerr
	}); err != nil {
		t.Fatal(err)
	}
	wideRootFrame, err := dbB.p.Frame(dbB.p.Root(), 1)
	if err != nil {
		t.Fatal(err)
	}
	wideRightLeaf, err := (node.BranchPlain{}).Descend(&dbB.regCfg, wideRootFrame, []byte(rightOpenName), nil)
	if err != nil || wideRightLeaf == 0 {
		t.Fatalf("registry Descend(%s) = (%d, %v)", rightOpenName, wideRightLeaf, err)
	}
	wideRightOff, origWideRight := flipUnitByteAt(t, f, wideRightLeaf)

	// 1. Serial Update opens all 33 trees (open0 + openRest + open) after pre-batch
	// probe fails on flipped wideRightLeaf (leaving treeUnitsSeq < S1).
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if _, werr := f.WriteAt([]byte{origWideRight}, wideRightOff); werr != nil {
			return werr
		}
		for _, name := range leftScope {
			tr, terr := tx.Tree(name)
			if terr != nil {
				return terr
			}
			if perr := tr.Put([]byte("k1"), []byte("v1")); perr != nil {
				return perr
			}
		}
		tr, terr := tx.Tree(rightOpenName)
		if terr != nil {
			return terr
		}
		return tr.Put([]byte("k1"), []byte("v1"))
	}); err != nil {
		t.Fatal(err)
	}
	snAfterSerial, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snAfterSerial.Close()
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq >= snAfterSerial.Seq() {
		t.Fatalf("expected treeUnitsSeq (%d) < snAfterSerial (%d) before serial len(names)==0 probe",
			gotSeq, snAfterSerial.Seq())
	}
	rSerialLive := &gatedPageReader{PageReader: snAfterSerial.s}
	dbA.reconcileAdoptedTreeUnits(rSerialLive, snAfterSerial.s.Root(), snAfterSerial.Seq())
	if rSerialLive.frames.Load() != 0 || dbA.treeUnitsSeq.Load() != snAfterSerial.Seq() {
		t.Fatalf("serial open0/openRest/open len(names)==0 probe read %d frames (seq=%d, want %d)",
			rSerialLive.frames.Load(), dbA.treeUnitsSeq.Load(), snAfterSerial.Seq())
	}

	// 2. Parallel UpdateScoped mutates all 33 trees across two disjoint shards
	// (populating leader.folded with open0 == nil) after pre-batch probe fails on
	// flipped wideRightLeaf2 (leaving treeUnitsSeq < S2).
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		_, cerr := tx.CreateTree("zz-peer-bump-2", TreeConfig{})
		return cerr
	}); err != nil {
		t.Fatal(err)
	}
	wideRootFrame2, err := dbB.p.Frame(dbB.p.Root(), 1)
	if err != nil {
		t.Fatal(err)
	}
	wideRightLeaf2, err := (node.BranchPlain{}).Descend(&dbB.regCfg, wideRootFrame2, []byte(rightOpenName), nil)
	if err != nil || wideRightLeaf2 == 0 {
		t.Fatalf("registry Descend(%s) #2 = (%d, %v)", rightOpenName, wideRightLeaf2, err)
	}
	wideRightOff2, origWideRight2 := flipUnitByteAt(t, f, wideRightLeaf2)

	repairedRight := make(chan struct{})
	parWide := runCoScoped(t, dbA, []func() error{
		func() error {
			return dbA.UpdateScoped(context.Background(), leftScope, func(tx *Tx) error {
				if _, werr := f.WriteAt([]byte{origWideRight2}, wideRightOff2); werr != nil {
					close(repairedRight)
					return werr
				}
				close(repairedRight)
				for _, name := range leftScope {
					tr, terr := tx.Tree(name)
					if terr != nil {
						return terr
					}
					if perr := tr.Put([]byte("k2"), []byte("v2")); perr != nil {
						return perr
					}
				}
				return nil
			})
		},
		func() error {
			return dbA.UpdateScoped(context.Background(), []string{rightOpenName}, func(tx *Tx) error {
				<-repairedRight
				tr, terr := tx.Tree(rightOpenName)
				if terr != nil {
					return terr
				}
				return tr.Put([]byte("k2"), []byte("v2"))
			})
		},
	})
	if !parWide {
		t.Fatal("expected co-batched parallel UpdateScoped over leftScope and rightOpenName")
	}
	snAfterFolded, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snAfterFolded.Close()
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq >= snAfterFolded.Seq() {
		t.Fatalf("expected treeUnitsSeq (%d) < snAfterFolded (%d) before folded len(names)==0 probe",
			gotSeq, snAfterFolded.Seq())
	}
	rFoldedLive := &gatedPageReader{PageReader: snAfterFolded.s}
	dbA.reconcileAdoptedTreeUnits(rFoldedLive, snAfterFolded.s.Root(), snAfterFolded.Seq())
	if rFoldedLive.frames.Load() != 0 || dbA.treeUnitsSeq.Load() != snAfterFolded.Seq() {
		t.Fatalf("parallel folded len(names)==0 probe read %d frames (seq=%d, want %d)",
			rFoldedLive.frames.Load(), dbA.treeUnitsSeq.Load(), snAfterFolded.Seq())
	}
	var wideDropKinds UnitKinds
	tsWide := dbA.TreeStats()
	for _, name := range leftScope {
		wideDropKinds = addUnitKinds(wideDropKinds, tsWide.TreeUnitKinds[name])
	}
	wideDropKinds = addUnitKinds(wideDropKinds, tsWide.TreeUnitKinds[rightOpenName])
	if err := dbB.Update(context.Background(), func(tx *Tx) error {
		for _, name := range leftScope {
			if derr := tx.DropTree(name); derr != nil {
				return derr
			}
		}
		if derr := tx.DropTree(rightOpenName); derr != nil {
			return derr
		}
		for _, fn := range wideFill {
			if derr := tx.DropTree(fn); derr != nil {
				return derr
			}
		}
		if derr := tx.DropTree("zz-peer-bump-1"); derr != nil {
			return derr
		}
		return tx.DropTree("zz-peer-bump-2")
	}); err != nil {
		t.Fatal(err)
	}
	if err := dbA.View(func(*Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	wantDropped = addUnitKinds(wantDropped, wideDropKinds)
	assertReconciled("after cleaning up 6c open0/openRest/open/folded trees", wantDropped)

	// (d) Real peer-committed sequence progression (S1 < S2) exercising:
	//     - overlapping S1 and S2 probes where S1 deletes "d1" before S2 folds "d2", and
	//     - first-lock seq <= db.treeUnitsSeq.Load() (both seq == S4 and seq < S4 at S3)
	//       deterministically via FIFO handoff from a real empty-registry dbA.View at S4.
	if err := dbA.Update(context.Background(), func(tx *Tx) error {
		if cerr := createMaintTestTree(tx, "d1", "a", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		if cerr := createMaintTestTree(tx, "d2", "b", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		if cerr := createMaintTestTree(tx, "d3", "c", TreeConfig{}, 4, 64); cerr != nil {
			return cerr
		}
		return createMaintTestTree(tx, "d4", "e", TreeConfig{}, 4, 64)
	}); err != nil {
		t.Fatal(err)
	}
	tsSeed6d := dbA.TreeStats()
	kD1 := tsSeed6d.TreeUnitKinds["d1"]
	kD2 := tsSeed6d.TreeUnitKinds["d2"]
	kD3 := tsSeed6d.TreeUnitKinds["d3"]
	kD4 := tsSeed6d.TreeUnitKinds["d4"]

	peerDrop("d1", false)
	snD1, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snD1.Close()

	peerDrop("d2", false)
	snD2, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snD2.Close()

	sn2EnteredProbe := make(chan struct{})
	sn1Finished := make(chan struct{})
	var sn2Once sync.Once
	rOverlap2 := &gatedPageReader{
		PageReader: snD2.s,
		onFrame: func() {
			sn2Once.Do(func() {
				close(sn2EnteredProbe)
				<-sn1Finished
			})
		},
	}
	overlapDone := make(chan struct{})
	go func() {
		defer close(overlapDone)
		dbA.reconcileAdoptedTreeUnits(rOverlap2, snD2.s.Root(), snD2.Seq())
	}()
	<-sn2EnteredProbe
	dbA.reconcileAdoptedTreeUnits(snD1.s, snD1.s.Root(), snD1.Seq())
	close(sn1Finished)
	<-overlapDone
	wantDropped = addUnitKinds(addUnitKinds(wantDropped, kD1), kD2)
	assertReconciled("after overlapping lagging+current reader reconciliation", wantDropped, "d3", "d4")

	// Peer drops "d3" at real commit S3 (pinned by snS3, regRoot != 0), then drops
	// "d4" at real commit S4 (regRoot == 0). Queue three waiters on treeUnitsMu in
	// FIFO order while treeUnitsSeq < S3:
	//   1. dbA.View at S4 (regRoot == 0: folds d3+d4 and stores treeUnitsSeq = S4 in first lock),
	//   2. dbA.View at S4 (wakes 2nd and hits first-lock seq == treeUnitsSeq),
	//   3. reconcileAdoptedTreeUnits at pinned snS3 (wakes 3rd and hits first-lock seq < treeUnitsSeq with 0 frame reads).
	peerDrop("d3", false)
	snS3, err := dbB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snS3.Close()
	peerDrop("d4", false)
	s4Seq := dbB.p.Meta().Seq

	pinsBeforeWaiters := dbA.Stats().OpenPins
	dbA.treeUnitsMu.Lock()

	w1Err := make(chan error, 1)
	go func() {
		w1Err <- dbA.View(func(tx *Tx) error {
			if tx.Seq() != s4Seq {
				return fmt.Errorf("w1 tx.Seq = %d, want %d", tx.Seq(), s4Seq)
			}
			return nil
		})
	}()
	for dbA.committed.Load().Seq() != s4Seq || dbA.Stats().OpenPins < pinsBeforeWaiters+1 {
		runtime.Gosched()
	}
	for range 64 {
		runtime.Gosched()
	}

	w2Err := make(chan error, 1)
	go func() {
		w2Err <- dbA.View(func(tx *Tx) error {
			if tx.Seq() != s4Seq {
				return fmt.Errorf("w2 tx.Seq = %d, want %d", tx.Seq(), s4Seq)
			}
			return nil
		})
	}()
	for dbA.Stats().OpenPins < pinsBeforeWaiters+2 {
		runtime.Gosched()
	}
	for range 64 {
		runtime.Gosched()
	}

	rStaleFirstLock := &gatedPageReader{PageReader: snS3.s}
	w3Entered := make(chan struct{})
	w3Done := make(chan struct{})
	go func() {
		defer close(w3Done)
		close(w3Entered)
		dbA.reconcileAdoptedTreeUnits(rStaleFirstLock, snS3.s.Root(), snS3.Seq())
	}()
	<-w3Entered
	for range 64 {
		runtime.Gosched()
	}

	dbA.treeUnitsMu.Unlock()
	if err := <-w1Err; err != nil {
		t.Fatal(err)
	}
	if err := <-w2Err; err != nil {
		t.Fatal(err)
	}
	<-w3Done
	if rStaleFirstLock.frames.Load() != 0 {
		t.Fatalf("first-lock stale-seq guard at S3 < S4 read %d frames, want 0", rStaleFirstLock.frames.Load())
	}
	if gotSeq := dbA.treeUnitsSeq.Load(); gotSeq != s4Seq {
		t.Fatalf("final treeUnitsSeq = %d, want %d", gotSeq, s4Seq)
	}
	wantDropped = addUnitKinds(addUnitKinds(wantDropped, kD3), kD4)
	assertReconciled("after S3 < S4 first-lock monotonicity verification", wantDropped)

	// (e) Opening an existing tree at S2 > S1 via tx.Tree advances liveSeq to
	// tx.seq inside lookupTreeUnitCounter before the Update closure returns, so
	// a lagging S1 reader (Snapshot at regRoot == 0 or View at multi-tree S1)
	// completing reconciliation mid-closure folds genuinely dropped S1 trees
	// without deleting "t2" or orphaning db.cat's cached unit counter at S3.
	testCrossProcessLiveSeqBumpMidUpdate(t, cpOpt)
}

type preadSlotGate struct {
	seq    uint64
	paused chan struct{}
	resume chan struct{}
}

type preadHookVFS struct {
	pager.VFS
	rw    *os.File
	coord *pager.Coordinator
	gate  atomic.Pointer[preadSlotGate]
}

func (v *preadHookVFS) Pread(b []byte, off int64) (int, error) {
	n, err := v.rw.ReadAt(b, off)
	if errors.Is(err, io.EOF) && n == len(b) {
		err = nil
	}
	if err == nil && off == file.SlotBOffset {
		if g := v.gate.Load(); g != nil && v.coord != nil {
			for _, pin := range v.coord.ActiveReaders(nil, 0) {
				if pin.Seq == g.seq && v.gate.CompareAndSwap(g, nil) {
					close(g.paused)
					<-g.resume
					break
				}
			}
		}
	}
	return n, err
}

func (v *preadHookVFS) Pwrite(b []byte, off int64) error {
	_, err := v.rw.WriteAt(b, off)
	return err
}

func (v *preadHookVFS) Sync() error { return v.rw.Sync() }

func (v *preadHookVFS) Size() (int64, error) {
	st, err := v.rw.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (v *preadHookVFS) Truncate(size int64) error {
	if pager.WindowsShrinkGate {
		const winGran = 64 << 10
		aligned := (size + winGran - 1) &^ (winGran - 1)
		if err := v.rw.Truncate(aligned); err != nil {
			return err
		}
		return v.EnsureMapped(size)
	}
	return v.rw.Truncate(size)
}

func (v *preadHookVFS) EnsureMapped(size int64) error {
	if mv, ok := v.VFS.(interface{ EnsureMapped(int64) error }); ok {
		return mv.EnsureMapped(size)
	}
	return nil
}

func (v *preadHookVFS) Close() error {
	return errors.Join(v.rw.Close(), v.VFS.Close())
}

func testCrossProcessLiveSeqBumpMidUpdate(t *testing.T, cpOpt Options) {
	t.Helper()
	type lagOutcome struct {
		cleanup func()
		err     error
	}
	cases := []struct {
		name        string
		keepSibling bool
		lagRead     func(db *DB, wantSeq uint64) (func(), error)
	}{
		{
			name:        "empty-reg-snapshot",
			keepSibling: false,
			lagRead: func(db *DB, wantSeq uint64) (func(), error) {
				sn, err := db.Snapshot()
				if err != nil {
					return nil, err
				}
				if sn.Seq() != wantSeq {
					_ = sn.Close()
					return nil, fmt.Errorf("lagging Snapshot.Seq = %d, want %d", sn.Seq(), wantSeq)
				}
				return func() { _ = sn.Close() }, nil
			},
		},
		{
			name:        "multi-tree-view",
			keepSibling: true,
			lagRead: func(db *DB, wantSeq uint64) (func(), error) {
				err := db.View(func(tx *Tx) error {
					if tx.Seq() != wantSeq {
						return fmt.Errorf("lagging View tx.Seq = %d, want %d", tx.Seq(), wantSeq)
					}
					names, terr := tx.Trees(nil, nil)
					if terr != nil {
						return terr
					}
					if len(names) != 1 || names[0] != "t-keep-live" {
						return fmt.Errorf("lagging View Trees = %v, want [t-keep-live]", names)
					}
					return nil
				})
				return nil, err
			},
		},
	}

	for _, tc := range cases {
		subPath := filepath.Join(t.TempDir(), "cp-live-seq-"+tc.name+".pando")
		seedDB, err := Create(subPath, Options{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := seedDB.Close(); err != nil {
			t.Fatal(err)
		}
		roOSV, err := pager.OpenReadOnlyOSVFS(subPath)
		if err != nil {
			t.Fatal(err)
		}
		rwFile, err := os.OpenFile(subPath, os.O_RDWR, 0)
		if err != nil {
			_ = roOSV.Close()
			t.Fatal(err)
		}
		hv := &preadHookVFS{VFS: roOSV, rw: rwFile}
		dbHook, err := openWithVFS(subPath, Options{WriteWindows: WriteWindowsOff}, hv)
		if err != nil {
			_ = hv.Close()
			t.Fatal(err)
		}
		if err := dbHook.p.AttachCoordinator(subPath, pager.CoordinatorOptions{
			MaxReaders:    cpOpt.CrossProcess.MaxReaders,
			RetryInterval: cpOpt.CrossProcess.RetryInterval,
		}); err != nil {
			_ = dbHook.Close()
			t.Fatal(err)
		}
		dbHook.coord = dbHook.p.Coordinator()
		hv.coord = dbHook.coord

		dbPeer, err := Open(subPath, cpOpt)
		if err != nil {
			_ = dbHook.Close()
			t.Fatal(err)
		}

		// S0: dbHook creates and writes "t2" (and "t-old-dead", plus optional
		// "t-keep-live" for the non-empty registry S1 case).
		if err := dbHook.Update(context.Background(), func(tx *Tx) error {
			if cerr := createMaintTestTree(tx, "t-old-dead", "od", TreeConfig{}, 4, 64); cerr != nil {
				return cerr
			}
			if tc.keepSibling {
				if cerr := createMaintTestTree(tx, "t-keep-live", "kl", TreeConfig{}, 4, 64); cerr != nil {
					return cerr
				}
			}
			tr2, cerr := tx.CreateTree("t2", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			return tr2.Put([]byte("k-s0"), bytes.Repeat([]byte{'0'}, 8<<10))
		}); err != nil {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatal(err)
		}
		s0Seq := dbHook.treeUnitsSeq.Load()
		tsS0 := dbHook.TreeStats()
		kOldDead := tsS0.TreeUnitKinds["t-old-dead"]
		kT2S0 := tsS0.TreeUnitKinds["t2"]
		if kOldDead.Total() == 0 || kT2S0.Overflow == 0 {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: unexpected S0 kinds old=%+v t2=%+v", tc.name, kOldDead, kT2S0)
		}

		// S1: peer drops "t-old-dead" and "t2" (regRoot == 0 when !tc.keepSibling).
		if err := dbPeer.Update(context.Background(), func(tx *Tx) error {
			if derr := tx.DropTree("t-old-dead"); derr != nil {
				return derr
			}
			return tx.DropTree("t2")
		}); err != nil {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatal(err)
		}
		s1Seq := dbPeer.p.Meta().Seq
		s1Root := dbPeer.p.Root()
		if !tc.keepSibling && s1Root != 0 {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: expected regRoot == 0 at S1, got %d", tc.name, s1Root)
		}

		gate := &preadSlotGate{
			seq:    s1Seq,
			paused: make(chan struct{}),
			resume: make(chan struct{}),
		}
		hv.gate.Store(gate)
		lagCh := make(chan lagOutcome, 1)
		go func() {
			cleanup, lerr := tc.lagRead(dbHook, s1Seq)
			lagCh <- lagOutcome{cleanup: cleanup, err: lerr}
		}()
		<-gate.paused

		// S2 > S1: peer recreates "t2".
		if err := dbPeer.Update(context.Background(), func(tx *Tx) error {
			tr2, cerr := tx.CreateTree("t2", TreeConfig{})
			if cerr != nil {
				return cerr
			}
			return tr2.Put([]byte("k-peer-s2"), []byte("v-peer-s2"))
		}); err != nil {
			close(gate.resume)
			if out := <-lagCh; out.cleanup != nil {
				out.cleanup()
			}
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatal(err)
		}
		if dbPeer.p.Root() == s1Root {
			close(gate.resume)
			if out := <-lagCh; out.cleanup != nil {
				out.cleanup()
			}
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: expected S2 registry root (%d) != S1 root (%d)", tc.name, dbPeer.p.Root(), s1Root)
		}
		s2FaultOff, s2OrigByte := flipUnitByteAt(t, rwFile, dbPeer.p.Root())

		// S3: dbHook.Update starts at tx.seq = S2 with transient pre-batch
		// reconcileAdoptedTreeUnits fault (keeping liveSeq == S0), repairs the
		// fault, opens and writes "t2", and unblocks the lagging S1 reader to
		// complete reconcileAdoptedTreeUnits at S1 BEFORE returning to commitTreeUnits.
		var lagRes lagOutcome
		uerr := dbHook.Update(context.Background(), func(tx *Tx) error {
			if _, werr := rwFile.WriteAt([]byte{s2OrigByte}, s2FaultOff); werr != nil {
				return werr
			}
			if gotSeq := dbHook.treeUnitsSeq.Load(); gotSeq != s0Seq {
				return fmt.Errorf("expected faulted pre-batch probe to leave treeUnitsSeq=%d, got %d", s0Seq, gotSeq)
			}
			tr2, terr := tx.Tree("t2")
			if terr != nil {
				return terr
			}
			if perr := tr2.Put([]byte("k-s3"), bytes.Repeat([]byte{'3'}, 16<<10)); perr != nil {
				return perr
			}
			close(gate.resume)
			lagRes = <-lagCh
			return lagRes.err
		})
		if lagRes.cleanup != nil {
			lagRes.cleanup()
		}
		if uerr != nil {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: S3 Update failed: %v", tc.name, uerr)
		}

		tsS3 := dbHook.TreeStats()
		stS3 := dbHook.Stats()
		kT2S3, ok := tsS3.TreeUnitKinds["t2"]
		if !ok || tsS3.TreeUnits["t2"] != kT2S3.Total() || kT2S3.Overflow <= kT2S0.Overflow {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: t2 missing or unattributed after S3 commit: TreeStats=%+v (S0=%+v)", tc.name, tsS3, kT2S0)
		}
		if tsS3.DroppedTreeUnitKinds != kOldDead || stS3.DroppedTreeUnitKinds != kOldDead {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: S1 lagging reconciliation dropped kinds = (%+v, %+v), want %+v",
				tc.name, tsS3.DroppedTreeUnitKinds, stS3.DroppedTreeUnitKinds, kOldDead)
		}
		assertCatalogInvariants(t, dbHook)
		if cat := dbHook.cat.Load(); cat == nil || cat.lookup("t2") == nil || cat.lookup("t2").units == nil {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: expected non-nil cached units for t2 in db.cat after S3", tc.name)
		}

		// S4: subsequent dbHook.Update mutates "t2" via db.cat and increments TreeStats.TreeUnits["t2"].
		if err := dbHook.Update(context.Background(), func(tx *Tx) error {
			tr2, terr := tx.Tree("t2")
			if terr != nil {
				return terr
			}
			return tr2.Put([]byte("k-s4"), bytes.Repeat([]byte{'4'}, 16<<10))
		}); err != nil {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: S4 Update failed: %v", tc.name, err)
		}
		tsS4 := dbHook.TreeStats()
		kT2S4 := tsS4.TreeUnitKinds["t2"]
		if tsS4.TreeUnits["t2"] != kT2S4.Total() || kT2S4.Overflow <= kT2S3.Overflow {
			_ = dbHook.Close()
			_ = dbPeer.Close()
			t.Fatalf("%s: S4 Update did not increment TreeStats.TreeUnits[t2]: S3=%+v S4=%+v", tc.name, kT2S3, kT2S4)
		}
		assertCatalogInvariants(t, dbHook)

		if err := dbHook.Close(); err != nil {
			_ = dbPeer.Close()
			t.Fatal(err)
		}
		if err := dbPeer.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
