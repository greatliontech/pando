package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
)

// cloneFixture fills db with a shape worth cloning: trees of every
// layout pair with suffix widths, inline and extent values, overflow
// keys, sidecar-bearing buffered branches, and a churn of overwrites
// and deletes so retired units and a log exist.
func cloneFixture(t *testing.T, db *DB) {
	t.Helper()
	shapes := []TreeConfig{
		{Leaf: LeafSegregated, Branch: BranchPlain, SuffixWidth: 8},
		{Leaf: LeafInterleaved, Branch: BranchSegregated},
		{Leaf: LeafSegregated, Branch: BranchBuffered, SuffixWidth: 4, SidecarDepth: 2},
		{Leaf: LeafInterleaved, Branch: BranchBuffered},
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for i, cfg := range shapes {
			tr, err := tx.CreateTree(fmt.Sprintf("tree%d", i), cfg)
			if err != nil {
				return err
			}
			for k := 0; k < 300; k++ {
				key := []byte(fmt.Sprintf("key-%04d-%s", k, bytes.Repeat([]byte{byte('a' + i)}, 8)))
				val := bytes.Repeat([]byte{byte(k)}, 40+k%200)
				if k%37 == 0 {
					val = bytes.Repeat([]byte{byte(k)}, 3*4096+k) // extents
				}
				if k%53 == 0 {
					key = append(key, bytes.Repeat([]byte{0x7a}, 2200)...) // overflow keys
				}
				if err := tr.Put(key, val); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 4; round++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			for i := range shapes {
				tr, err := tx.Tree(fmt.Sprintf("tree%d", i))
				if err != nil {
					return err
				}
				for k := round; k < 300; k += 5 {
					key := []byte(fmt.Sprintf("key-%04d-%s", k, bytes.Repeat([]byte{byte('a' + i)}, 8)))
					if k%53 == 0 {
						key = append(key, bytes.Repeat([]byte{0x7a}, 2200)...)
					}
					if k%3 == 0 {
						if _, err := tr.Delete(key); err != nil {
							return err
						}
					} else if err := tr.Put(key, bytes.Repeat([]byte{byte(round)}, 50+k%100)); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// dumpState reads every tree's config and every entry through tx.
func dumpState(tx *Tx) (map[string]TreeConfig, map[string][][2][]byte, error) {
	names, err := tx.Trees(nil, nil)
	if err != nil {
		return nil, nil, err
	}
	cfgs := map[string]TreeConfig{}
	ents := map[string][][2][]byte{}
	for _, name := range names {
		tr, err := tx.Tree(name)
		if err != nil {
			return nil, nil, err
		}
		cfgs[name] = tr.Config()
		c := tr.Cursor()
		for ok := c.First(); ok; ok = c.Next() {
			v, err := c.Value()
			if err != nil {
				return nil, nil, err
			}
			ents[name] = append(ents[name], [2][]byte{bytes.Clone(c.Key()), bytes.Clone(v)})
		}
		if c.Err() != nil {
			return nil, nil, c.Err()
		}
	}
	return cfgs, ents, nil
}

func sameState(t *testing.T, aCfg, bCfg map[string]TreeConfig, aEnt, bEnt map[string][][2][]byte) {
	t.Helper()
	if len(aCfg) != len(bCfg) {
		t.Fatalf("tree counts differ: %d vs %d", len(aCfg), len(bCfg))
	}
	for name, cfg := range aCfg {
		if bCfg[name] != cfg {
			t.Fatalf("tree %s config differs: %+v vs %+v", name, cfg, bCfg[name])
		}
		a, b := aEnt[name], bEnt[name]
		if len(a) != len(b) {
			t.Fatalf("tree %s: %d entries vs %d", name, len(a), len(b))
		}
		for i := range a {
			if !bytes.Equal(a[i][0], b[i][0]) || !bytes.Equal(a[i][1], b[i][1]) {
				t.Fatalf("tree %s entry %d differs", name, i)
			}
		}
	}
}

// TestCloneToIsTheSnapshotsState pins the clone's identity under
// churn: a commit lands after the pin before the clone starts, a
// second snapshot pins the newer state, and writers overwrite and
// delete throughout the clone (the first of them committed before
// the clone begins, the maintenance loop sweeping beside them); the
// image opens to exactly the registry, configurations and entries a
// View of the cloned snapshot observes; the source goes on
// unaffected.
func TestCloneToIsTheSnapshotsState(t *testing.T) {
	for _, noSum := range []bool{false, true} {
		t.Run(fmt.Sprintf("checksums=%v", !noSum), func(t *testing.T) {
			db, path := openTemp(t, Options{NoChecksums: noSum, Maintenance: &MaintenanceOptions{Interval: time.Millisecond}})
			defer db.Close()
			cloneFixture(t, db)
			snap, err := db.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()
			var wantCfg map[string]TreeConfig
			var wantEnt map[string][][2][]byte
			if err := snap.View(func(tx *Tx) error {
				wantCfg, wantEnt, err = dumpState(tx)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			// A state past the pin, committed before the clone starts,
			// and a second pin on it: the image must hold neither.
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.CreateTree("after-pin", TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("x"), []byte("y"))
			}); err != nil {
				t.Fatal(err)
			}
			later, err := db.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer later.Close()
			// Churn while the clone runs: its first commit lands before
			// the clone begins, so the overlap is not left to timing.
			stop := make(chan struct{})
			first := make(chan struct{})
			var wg sync.WaitGroup
			var churn atomic.Int64
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					_ = db.Update(context.Background(), func(tx *Tx) error {
						tr, err := tx.Tree("tree1")
						if err != nil {
							return err
						}
						k := []byte(fmt.Sprintf("key-%04d-bbbbbbbb", i%300))
						if i%2 == 0 {
							_, err = tr.Delete(k)
							return err
						}
						return tr.Put(k, bytes.Repeat([]byte{0xcc}, 4096+i%300))
					})
					if churn.Add(1) == 1 {
						close(first)
					}
				}
			}()
			<-first
			clonePath := filepath.Join(filepath.Dir(path), "clone.pando")
			if err := snap.CloneTo(context.Background(), clonePath); err != nil {
				close(stop)
				wg.Wait()
				t.Fatal(err)
			}
			close(stop)
			wg.Wait()
			if left, _ := filepath.Glob(pager.TempGlob(clonePath)); len(left) != 0 {
				t.Fatalf("temporaries left beside the clone: %v", left)
			}
			// The snapshot still reads the same state after the churn.
			if err := snap.View(func(tx *Tx) error {
				cfg, ent, err := dumpState(tx)
				if err != nil {
					return err
				}
				sameState(t, wantCfg, cfg, wantEnt, ent)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			c, err := openOrCreate(clonePath, Options{NoChecksums: noSum})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if got := c.committed.Load().Seq(); got != snap.Seq() {
				t.Fatalf("clone seq %d, snapshot seq %d", got, snap.Seq())
			}
			if err := c.View(func(tx *Tx) error {
				cfg, ent, err := dumpState(tx)
				if err != nil {
					return err
				}
				sameState(t, wantCfg, cfg, wantEnt, ent)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			rep, err := c.Scrub(context.Background())
			if err != nil || len(rep.Faults) != 0 {
				t.Fatalf("scrub of the clone: %v %+v", err, rep.Faults)
			}
			// The image names no retired-page log and carries the leak
			// mark: the holes are leaks its sweep returns to the pool
			// and settles the mark; the clone takes writes afterwards.
			m := c.committed.Load().Meta()
			if m.RPLHead != 0 || m.RPLTail != 0 || m.RPLHeadSkip != 0 {
				t.Fatalf("the image carries a retired-page log: head %d tail %d skip %d", m.RPLHead, m.RPLTail, m.RPLHeadSkip)
			}
			srcID := db.committed.Load().Meta().StoreID
			if srcID == ([16]byte{}) || m.StoreID != srcID {
				t.Fatalf("clone StoreID = %x, source StoreID = %x (want equal non-zero)", m.StoreID, srcID)
			}
			if !c.p.LeakPending() {
				t.Fatal("the image's leak mark is not set")
			}
			if swept, err := c.SweepLeaked(context.Background()); err != nil || swept == 0 {
				t.Fatalf("the clone's sweep: %d, %v", swept, err)
			}
			if c.p.LeakPending() {
				t.Fatal("the sweep did not settle the image's leak mark")
			}
			if err := c.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("tree0")
				if err != nil {
					return err
				}
				return tr.Put([]byte("after-clone"), []byte("1"))
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestCloneToRefusesAnExistingPath: the path is refused as the
// creation refuses it, before anything is written, no temporary left.
func TestCloneToRefusesAnExistingPath(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	other := filepath.Join(filepath.Dir(path), "taken")
	if err := os.WriteFile(other, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := snap.CloneTo(context.Background(), other); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("clone onto an existing path = %v, want fs.ErrExist", err)
	}
	if raw, _ := os.ReadFile(other); string(raw) != "x" {
		t.Fatal("the existing file was touched")
	}
	if left, _ := filepath.Glob(pager.TempGlob(other)); len(left) != 0 {
		t.Fatalf("temporaries left: %v", left)
	}
	// The source still clones elsewhere.
	if err := snap.CloneTo(context.Background(), filepath.Join(filepath.Dir(path), "fine")); err != nil {
		t.Fatal(err)
	}
}

// TestCloneOfAnUnanchoredState: in anchored mode a published state no
// checkpoint has anchored clones, the image durable on its own; the
// source's anchor is unmoved.
func TestCloneOfAnUnanchoredState(t *testing.T) {
	db, path := openTemp(t, Options{Anchored: true})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("a"), []byte("1"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	ms0, err := db.p.MaintStates()
	if err != nil {
		t.Fatal(err)
	}
	anchored := ms0[1].Seq // the anchor's meta
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("b"), []byte("2"))
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if snap.Seq() == anchored {
		t.Fatal("fixture: the pinned state is the anchored one")
	}
	clonePath := filepath.Join(filepath.Dir(path), "clone.pando")
	if err := snap.CloneTo(context.Background(), clonePath); err != nil {
		t.Fatal(err)
	}
	ms1, err := db.p.MaintStates()
	if err != nil {
		t.Fatal(err)
	}
	if got := ms1[1].Seq; got != anchored {
		t.Fatalf("the clone moved the source's anchor: %d, want %d", got, anchored)
	}
	c, err := openOrCreate(clonePath, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if v, ok, _ := tr.Get([]byte("b")); !ok || string(v) != "2" {
			return fmt.Errorf("the unanchored commit is missing from the clone: %q %v", v, ok)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestCloneOfARottenSourceRefuses: a frame or an extent run rotted
// refuses the clone with ErrCorrupt and leaves nothing at the path or
// beside it — rotted before the open (the open's verified set cold)
// and rotted after the open verified it (the set warm: the clone's
// own re-verification is what refuses).
func TestCloneOfARottenSourceRefuses(t *testing.T) {
	for _, rot := range []struct {
		name string
		want byte // the page type the rot lands in (a follower: the page after a head)
	}{{"leaf", node.PageLeafSegregated}, {"extent-follower", node.PageOverflowHead}} {
		for _, warm := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/after-open=%v", rot.name, warm), func(t *testing.T) {
				testCloneOfARottenSourceRefuses(t, rot.want, warm)
			})
		}
	}
}

func testCloneOfARottenSourceRefuses(t *testing.T, want byte, warm bool) {
	db, path := openTemp(t, Options{})
	cloneFixture(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	var db2 *DB
	if warm {
		// Reopen first and read everything, so every reached frame
		// sits in the open's verified set before the rot lands.
		var err error
		if db2, err = openOrCreate(path, Options{}); err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		if err := db2.View(func(tx *Tx) error { _, _, err := dumpState(tx); return err }); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rotted := false
	for off := 2 * 4096; off+2*4096 <= len(raw); off += 4096 {
		if node.TypeOf(raw[off:off+4096]) == want {
			if want == node.PageOverflowHead {
				raw[off+4096+200] ^= 0xff // the first follower's bytes
			} else {
				raw[off+200] ^= 0xff
			}
			rotted = true
			break
		}
	}
	if !rotted {
		t.Fatal("fixture: nothing to rot")
	}
	// Through a second descriptor: the page cache the open maps.
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(raw, 0); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if !warm {
		if db2, err = openOrCreate(path, Options{}); err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
	}
	snap, err := db2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	clonePath := filepath.Join(filepath.Dir(path), "clone.pando")
	if err := snap.CloneTo(context.Background(), clonePath); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("clone of a rotten source = %v, want ErrCorrupt", err)
	}
	if _, err := os.Stat(clonePath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a refused clone left the path: %v", err)
	}
	if left, _ := filepath.Glob(pager.TempGlob(clonePath)); len(left) != 0 {
		t.Fatalf("temporaries left: %v", left)
	}
}

// TestCloneCostIsTheReachedUnits: a source whose file holds far more
// unreached than reached units clones into an image whose allocated
// blocks are the reached units' alone, its logical size the frontier.
func TestCloneCostIsTheReachedUnits(t *testing.T) {
	db, path := openTemp(t, Options{})
	defer db.Close()
	big := bytes.Repeat([]byte{0xee}, 64*4096)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 64; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("big%02d", i)), big); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Retire almost everything: the frontier stays, the reached set
	// shrinks to a few units.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 1; i < 64; i++ {
			if _, err := tr.Delete([]byte(fmt.Sprintf("big%02d", i))); err != nil {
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
	defer snap.Close()
	clonePath := filepath.Join(filepath.Dir(path), "clone.pando")
	if err := snap.CloneTo(context.Background(), clonePath); err != nil {
		t.Fatal(err)
	}
	size, allocated, hasBlocks := statCloneSizeAndAllocated(t, clonePath)
	frontier := int64(db.Stats().FrontierUnits) * 4096
	if size != frontier {
		t.Fatalf("image size %d, want the frontier %d", size, frontier)
	}
	if hasBlocks {
		if allocated > frontier/8 {
			t.Fatalf("image allocates %d bytes of a %d-byte frontier: the holes were written", allocated, frontier)
		}
		if allocated < 64*4096 {
			t.Fatalf("image allocates %d bytes, less than the one live value", allocated)
		}
	}
}

//gofresh:pure
func BenchmarkCloneTo(b *testing.B) {
	dir := benchDir(b)
	path := filepath.Join(dir, "db.pando")
	db, err := Create(path, Options{}, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	val := bytes.Repeat([]byte{0x5a}, 200)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 20000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), val); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	snap, err := db.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	const pool = 256
	dstPaths := make([]string, pool)
	for i := range dstPaths {
		dstPaths[i] = filepath.Join(dir, fmt.Sprintf("clone-%d.pando", i))
	}
	b.SetBytes(int64(db.Stats().FrontierUnits) * 4096)
	b.ReportAllocs()
	b.ResetTimer()
	next := 0
	for i := 0; i < b.N; i++ {
		if next == len(dstPaths) {
			b.StopTimer()
			for _, p := range dstPaths {
				if err := os.Remove(p); err != nil {
					b.Fatal(err)
				}
			}
			next = 0
			b.StartTimer()
		}
		dst := dstPaths[next]
		next++
		if err := snap.CloneTo(context.Background(), dst); err != nil {
			b.Fatal(err)
		}
	}
}

// TestMarkSetRuns pins the mark set's run iterator: maximal ascending
// runs, a run touching the frontier included, across word boundaries,
// and nothing from an empty set.
func TestMarkSetRuns(t *testing.T) {
	collect := func(m *markSet) [][2]int {
		var got [][2]int
		if err := m.runs(func(first node.UnitID, n int) error {
			got = append(got, [2]int{int(first), n})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	m := newMarkSet(200)
	if got := collect(m); len(got) != 0 {
		t.Fatalf("empty set yields %v", got)
	}
	m.run(3, 2)    // [3,5)
	m.page(5)      // extends to [3,6)
	m.run(62, 5)   // across the first word boundary: [62,67)
	m.run(128, 1)  // a lone unit at a word start
	m.run(190, 10) // touches the frontier: [190,200)
	want := [][2]int{{3, 3}, {62, 5}, {128, 1}, {190, 10}}
	got := collect(m)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("runs = %v, want %v", got, want)
	}
	stop := errors.New("stop")
	calls := 0
	if err := m.runs(func(node.UnitID, int) error { calls++; return stop }); !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("a yield error ends the walk: err %v after %d calls", err, calls)
	}
}

// TestCloneAndScrubOverflowCorruptionRefusal exercises Snapshot.CloneTo and
// DB.Scrub when an overflow extent body is corrupted on the underlying VFS,
// verifying CloneTo aborts with ErrCorrupt + ErrDigest and leaves destination
// path absent.
func TestCloneAndScrubOverflowCorruptionRefusal(t *testing.T) {
	sv := newSimVFS(16 << 20)
	db, err := createWithVFS("", Options{MaxSize: 16 << 20}, sv, func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("big"), bytes.Repeat([]byte{0x44}, 16_384))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Close()

	corruptOff := (int64(db.Stats().FrontierUnits) - 1) * 4096
	sv.CorruptDurableAt(corruptOff+128, 0xFF)

	dstPath := filepath.Join(t.TempDir(), "should-not-exist.pando")
	cerr := sn.CloneTo(context.Background(), dstPath)
	if !errors.Is(cerr, ErrCorrupt) || !errors.Is(cerr, ErrDigest) {
		t.Fatalf("CloneTo over rotted overflow run = %v, want ErrCorrupt+ErrDigest", cerr)
	}
	if _, err := os.Stat(dstPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed CloneTo left destination file at %s: %v", dstPath, err)
	}

	rep, serr := db.Scrub(context.Background())
	if !errors.Is(serr, ErrCorrupt) {
		t.Fatalf("Scrub err = %v, want ErrCorrupt", serr)
	}
	if len(rep.Faults) == 0 {
		t.Fatal("Scrub reported 0 faults on corrupted overflow run")
	}
}
