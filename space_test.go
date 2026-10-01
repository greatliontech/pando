package pando

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/pager"
)

// TestDiskRefusalFailsTheBatchAndLatchesNothing pins the disk's edge
// (REQ-reclaim-space-edges): a full disk answers at the batch's
// commit — at the slab write, or at the data barrier on a filesystem
// that allocates there — and every update co-batched with the one
// that grew the store fails with ErrNoSpace, nothing latches, the
// store holds none of the batch's writes, and the next batch commits
// once the disk has room again. Both write paths run: whole-block
// units and sub-block units, whose blocks are composed before the
// one write.
func TestDiskRefusalFailsTheBatchAndLatchesNothing(t *testing.T) {
	for _, arm := range []struct {
		name   string
		unit   int
		refuse func(fv *faultVFS, on bool)
	}{
		{"slab-write-unit-4096", 4096, func(fv *faultVFS, on bool) { fv.failWrites.Store(on) }},
		{"slab-write-unit-1024", 1024, func(fv *faultVFS, on bool) { fv.failWrites.Store(on) }},
		{"data-barrier", 4096, func(fv *faultVFS, on bool) { fv.failSyncSpace.Store(on) }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			diskRefusalFailsTheBatch(t, arm.unit, arm.refuse)
		})
	}
}

func diskRefusalFailsTheBatch(t *testing.T, unit int, refuse func(fv *faultVFS, on bool)) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	osv, err := pager.OpenOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := Open(path, Options{vfs: fv, UnitSize: unit})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	release, stalled := stallCommitter(db)
	batches := db.Stats().Batches
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			results <- db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v"))
			})
		}()
	}
	for db.Stats().WriteBacklog < 3 {
		runtime.Gosched()
	}
	refuse(fv, true)
	release()
	<-stalled
	for i := 0; i < 2; i++ {
		err := <-results
		if !errors.Is(err, ErrNoSpace) || errors.Is(err, ErrCorrupt) || errors.Is(err, ErrFaulted) {
			t.Fatalf("a co-batched update under a full disk = %v, want ErrNoSpace alone", err)
		}
	}
	refuse(fv, false)
	// One batch carried both.
	if got := db.Stats().Batches - batches; got != 1 {
		t.Fatalf("the two updates ran in %d batches after the stall's, want 1", got)
	}
	// Nothing of the refused batch is in the store, live or durable.
	absent := func(db *DB, when string) {
		t.Helper()
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			if _, ok, err := tr.Get([]byte("k")); err != nil || ok {
				return fmt.Errorf("the refused batch's write is visible %s: %v %v", when, ok, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rep, err := db.Scrub()
		if err != nil || len(rep.Faults) != 0 {
			t.Fatalf("scrub %s: %v, faults %v", when, err, rep.Faults)
		}
	}
	absent(db, "after the abort")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{UnitSize: unit})
	if err != nil {
		t.Fatalf("reopen after the refusal: %v", err)
	}
	defer db.Close()
	absent(db, "after a reopen")
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatalf("the batch after the disk refusal = %v: the refusal latched", err)
	}
}

// TestSlotBarrierRefusalLatchesWithItsCause pins the one disk refusal
// that latches: met by the slot barrier, after the data barrier
// passed, it is the fault latch's — ErrFaulted wrapping ErrNoSpace,
// both reachable — and the store refuses until reopen.
func TestSlotBarrierRefusalLatchesWithItsCause(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	osv, err := pager.OpenOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := Open(path, Options{vfs: fv})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	fv.skipSyncs.Store(1) // the data barrier passes, the slot's refuses
	fv.failSyncSpace.Store(true)
	err = db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	})
	if !errors.Is(err, ErrFaulted) || !errors.Is(err, ErrNoSpace) {
		t.Fatalf("a slot barrier refused by the disk = %v, want ErrFaulted wrapping ErrNoSpace", err)
	}
	fv.failSyncSpace.Store(false)
	if err := db.Update(func(*Tx) error { return nil }); !errors.Is(err, ErrFaulted) {
		t.Fatalf("after the latched refusal = %v, want ErrFaulted until reopen", err)
	}
}

// TestCreationRefusalLeavesNoResidue pins the disk's edge at
// creation: a fresh store whose slot writes or their barrier the
// disk refuses fails to open with ErrNoSpace and leaves nothing
// behind — the next open, with room, creates the store; a crash-torn
// creation is the malformed file the open's extent rule judges, this
// is not that.
func TestCreationRefusalLeavesNoResidue(t *testing.T) {
	for _, arm := range []struct {
		name   string
		refuse func(fv *faultVFS)
	}{
		{"slot-a", func(fv *faultVFS) { fv.failWrites.Store(true) }},
		{"slot-b", func(fv *faultVFS) { fv.skipWrites.Store(1); fv.failWrites.Store(true) }},
		{"barrier", func(fv *faultVFS) { fv.failSyncSpace.Store(true) }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			osv, err := pager.OpenOSVFS(path)
			if err != nil {
				t.Fatal(err)
			}
			fv := &faultVFS{VFS: osv}
			arm.refuse(fv)
			db, err := Open(path, Options{vfs: fv})
			if err == nil {
				db.Close()
				t.Fatal("a creation the disk refused opened")
			}
			if !errors.Is(err, ErrNoSpace) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("a creation the disk refused = %v, want ErrNoSpace and no verdict", err)
			}
			// The seam's handle is the test's to close (the engine
			// owns only a handle it opened itself); the next open
			// takes its own.
			if err := osv.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = Open(path, Options{})
			if err != nil {
				t.Fatalf("the open after the refused creation = %v: the refusal left a file the open judges", err)
			}
			db.Close()
		})
	}
	t.Run("undo-refused", func(t *testing.T) {
		// The undo itself refused: the open's error names both the
		// refusal and the residue it could not take back, and the
		// next open judges that residue as a creation torn before it
		// was durable.
		path := filepath.Join(t.TempDir(), "db")
		osv, err := pager.OpenOSVFS(path)
		if err != nil {
			t.Fatal(err)
		}
		fv := &faultVFS{VFS: osv}
		fv.failWrites.Store(true) // the first slot is refused: nothing valid is ever written
		fv.skipTruncates.Store(1) // the creation's grow passes, the undo is refused
		fv.failTruncate.Store(true)
		db, err := Open(path, Options{vfs: fv})
		if err == nil {
			db.Close()
			t.Fatal("a creation the disk refused opened")
		}
		if !errors.Is(err, ErrNoSpace) || !strings.Contains(err.Error(), "undoing the refused creation") {
			t.Fatalf("a creation whose undo was refused = %v, want ErrNoSpace naming the residue", err)
		}
		if err := osv.Close(); err != nil {
			t.Fatal(err)
		}
		db, err = Open(path, Options{})
		if err == nil {
			db.Close()
			t.Fatal("the residue of a refused undo opened")
		}
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) {
			t.Fatalf("the open over the residue = %v, want the torn creation's structure verdict", err)
		}
	})
}

// TestRecoveryRefusalFailsTheOpen pins the disk's edge at recovery:
// the adopted slot's write-back, or its barrier, refused by the disk
// fails the open with ErrNoSpace and no verdict, and the store opens
// intact once the disk has room.
func TestRecoveryRefusalFailsTheOpen(t *testing.T) {
	for _, arm := range []struct {
		name   string
		refuse func(fv *faultVFS)
	}{
		{"write-back", func(fv *faultVFS) { fv.failWrites.Store(true) }},
		{"barrier", func(fv *faultVFS) { fv.failSyncSpace.Store(true) }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			db, err := Open(path, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Update(func(tx *Tx) error {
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
			osv, err := pager.OpenOSVFS(path)
			if err != nil {
				t.Fatal(err)
			}
			fv := &faultVFS{VFS: osv}
			arm.refuse(fv)
			db, err = Open(path, Options{vfs: fv})
			if err == nil {
				db.Close()
				t.Fatal("a recovery the disk refused opened")
			}
			if !errors.Is(err, ErrNoSpace) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("a recovery the disk refused = %v, want ErrNoSpace and no verdict", err)
			}
			if err := osv.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = Open(path, Options{})
			if err != nil {
				t.Fatalf("the open after the refused recovery: %v", err)
			}
			defer db.Close()
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				v, ok, err := tr.Get([]byte("k"))
				if err != nil || !ok || string(v) != "v" {
					return fmt.Errorf("the store after the refused recovery: %q %v %v", v, ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestMappingBoundRefusesTheBatchAndTheOpen pins the mapping bound's
// edge: a batch whose allocation frontier would pass MaxSize fails
// with ErrMaxSize, every update of it, nothing latching — a smaller
// batch commits after it — and an open whose recovered frontier
// exceeds the bound it is given refuses with ErrMaxSize as a
// configuration refusal, never a corruption verdict.
func TestMappingBoundRefusesTheBatchAndTheOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, Options{MaxSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	big := bytes.Repeat([]byte{0xb1}, 64<<10)
	// Two updates co-batched behind a stall: the one that grows past
	// the bound and a small one — the batch fails whole.
	release, stalled := stallCommitter(db)
	results := make(chan error, 2)
	go func() {
		results <- db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			for i := 0; i < 32; i++ { // 2 MiB of extents against a 1 MiB bound
				if err := tr.Put([]byte{byte(i)}, big); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	go func() {
		results <- db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte("small-too"), []byte("v"))
		})
	}()
	for db.Stats().WriteBacklog < 3 {
		runtime.Gosched()
	}
	release()
	<-stalled
	for i := 0; i < 2; i++ {
		if err := <-results; !errors.Is(err, ErrMaxSize) || errors.Is(err, ErrCorrupt) || errors.Is(err, ErrFaulted) {
			t.Fatalf("an update of the batch past the mapping bound = %v, want ErrMaxSize alone", err)
		}
	}
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("small"), []byte("v"))
	}); err != nil {
		t.Fatalf("the batch after the bound's refusal = %v: the refusal latched", err)
	}
	// Grow within the bound, then reopen under a smaller one.
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 4; i++ {
			if err := tr.Put([]byte{0x80 + byte(i)}, big); err != nil {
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
	db2, err := Open(path, Options{MaxSize: 1 << 17})
	if err == nil {
		db2.Close()
		t.Fatal("an open under a bound below the recovered frontier succeeded")
	}
	if !errors.Is(err, ErrMaxSize) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("the open under a bound below the frontier = %v, want ErrMaxSize and no corruption verdict", err)
	}
	db2, err = Open(path, Options{MaxSize: 1 << 20})
	if err != nil {
		t.Fatalf("the reopen under the original bound: %v", err)
	}
	db2.Close()
}
