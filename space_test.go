package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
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
// once the disk has room again.
func TestDiskRefusalFailsTheBatchAndLatchesNothing(t *testing.T) {
	for _, arm := range []struct {
		name   string
		refuse func(fv *faultVFS, on bool)
	}{
		{"slab-write", func(fv *faultVFS, on bool) { fv.failWrites.Store(on) }},
		{"data-barrier", func(fv *faultVFS, on bool) { fv.failSyncSpace.Store(on) }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			diskRefusalFailsTheBatch(t, arm.refuse)
		})
	}
}

func diskRefusalFailsTheBatch(t *testing.T, refuse func(fv *faultVFS, on bool)) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	osv, err := pager.CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := openOrCreateWithVFS(path, Options{}, fv)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
			results <- db.Update(context.Background(), func(tx *Tx) error {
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
		rep, err := db.Scrub(context.Background())
		if err != nil || len(rep.Faults) != 0 {
			t.Fatalf("scrub %s: %v, faults %v", when, err, rep.Faults)
		}
	}
	absent(db, "after the abort")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openOrCreate(path, Options{})
	if err != nil {
		t.Fatalf("reopen after the refusal: %v", err)
	}
	defer db.Close()
	absent(db, "after a reopen")
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	osv, err := pager.CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := openOrCreateWithVFS(path, Options{}, fv)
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
	fv.skipSyncs.Store(1) // the data barrier passes, the slot's refuses
	fv.failSyncSpace.Store(true)
	err = db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(*Tx) error { return nil }); !errors.Is(err, ErrFaulted) {
		t.Fatalf("after the latched refusal = %v, want ErrFaulted until reopen", err)
	}
}

// TestCreationRefusalLeavesNoResidue pins the disk's edge at
// creation: a fresh store whose initializing commit the disk refuses
// — its slot write, its data barrier, its slot barrier — fails to
// create with ErrNoSpace and leaves nothing behind: the temporary
// removed, nothing ever at the path, so the next create, with room,
// is refused by nothing (REQ-reclaim-space-edges, REQ-core-create).
func TestCreationRefusalLeavesNoResidue(t *testing.T) {
	for _, arm := range []struct {
		name   string
		refuse func(fv *faultVFS)
	}{
		{"slot-write", func(fv *faultVFS) { fv.failWrites.Store(true) }},
		{"data-barrier", func(fv *faultVFS) { fv.failSyncSpace.Store(true) }},
		{"slot-barrier", func(fv *faultVFS) { fv.skipSyncs.Store(1); fv.failSyncSpace.Store(true) }},
		// The install's directory barrier refused after its rename:
		// the undo removes the store from the path it reached — a
		// caller told the creation failed never meets its store.
		{"install-barrier", func(fv *faultVFS) { fv.failInstallBarrier.Store(true) }},
	} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			osv, err := pager.CreateOSVFS(path)
			if err != nil {
				t.Fatal(err)
			}
			fv := &faultVFS{VFS: osv}
			arm.refuse(fv)
			db, err := createWithVFS(path, Options{}, fv, nil)
			if err == nil {
				db.Close()
				t.Fatal("a creation the disk refused opened")
			}
			if !errors.Is(err, ErrNoSpace) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("a creation the disk refused = %v, want ErrNoSpace and no verdict", err)
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("a creation the disk refused left %v", err)
			}
			noTemporaries(t, path)
			db, err = Create(path, Options{}, nil)
			if err != nil {
				t.Fatalf("the create after the refused creation = %v: the refusal left something behind", err)
			}
			db.Close()
		})
	}
	t.Run("undo-refused", func(t *testing.T) {
		// The undo itself refused: the creation's error names both
		// the refusal and the temporary it could not remove; the
		// temporary stays beside the path, which names nothing — the
		// next open finds it absent and the next create is refused by
		// nothing.
		path := filepath.Join(t.TempDir(), "db")
		osv, err := pager.CreateOSVFS(path)
		if err != nil {
			t.Fatal(err)
		}
		fv := &faultVFS{VFS: osv}
		fv.failWrites.Store(true) // the slot write is refused: nothing valid is ever written
		fv.failRemove.Store(true) // the undo is refused
		db, err := createWithVFS(path, Options{}, fv, nil)
		if err == nil {
			db.Close()
			t.Fatal("a creation the disk refused opened")
		}
		if !errors.Is(err, ErrNoSpace) || !strings.Contains(err.Error(), "removing the refused creation") {
			t.Fatalf("a creation whose undo was refused = %v, want ErrNoSpace naming the residue", err)
		}
		if db, err := Open(path, Options{}); !errors.Is(err, fs.ErrNotExist) {
			if db != nil {
				db.Close()
			}
			t.Fatalf("the open beside a refused undo = %v, want fs.ErrNotExist", err)
		}
		if left, _ := filepath.Glob(pager.TempGlob(path)); len(left) != 1 {
			t.Fatalf("the refused undo's temporary: %v, want exactly one beside the path", left)
		}
		db, err = Create(path, Options{}, nil)
		if err != nil {
			t.Fatalf("the create beside the residue = %v: the temporary refuses nothing", err)
		}
		db.Close()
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
			osv, err := pager.OpenOSVFS(path)
			if err != nil {
				t.Fatal(err)
			}
			fv := &faultVFS{VFS: osv}
			arm.refuse(fv)
			db, err = openOrCreateWithVFS(path, Options{}, fv)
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
			db, err = openOrCreate(path, Options{})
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
	db, err := openOrCreate(path, Options{MaxSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
		results <- db.Update(context.Background(), func(tx *Tx) error {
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
		results <- db.Update(context.Background(), func(tx *Tx) error {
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
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("small"), []byte("v"))
	}); err != nil {
		t.Fatalf("the batch after the bound's refusal = %v: the refusal latched", err)
	}
	// Grow within the bound, then reopen under a smaller one.
	if err := db.Update(context.Background(), func(tx *Tx) error {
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
	db2, err := openOrCreate(path, Options{MaxSize: 1 << 17})
	if err == nil {
		db2.Close()
		t.Fatal("an open under a bound below the recovered frontier succeeded")
	}
	if !errors.Is(err, ErrMaxSize) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("the open under a bound below the frontier = %v, want ErrMaxSize and no corruption verdict", err)
	}
	db2, err = openOrCreate(path, Options{MaxSize: 1 << 20})
	if err != nil {
		t.Fatalf("the reopen under the original bound: %v", err)
	}
	db2.Close()
}
