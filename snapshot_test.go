package pando

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/pager"
)

// TestSnapshotStability: a long-lived snapshot observes exactly its
// pinned state while churn — updates, deletes, compaction, releases —
// rewrites the world around it.
func TestSnapshotStability(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 800; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte(fmt.Sprintf("v1/%d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Close()
	pinnedSeq := sn.Seq()
	// Churn hard: overwrite everything, range-delete, compact.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 800; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte(fmt.Sprintf("v2/%d", i))); err != nil {
				return err
			}
		}
		return tr.DeleteRange([]byte("k/000100"), []byte("k/000200"))
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := db.CompactStep(context.Background(), 256); err != nil {
			t.Fatal(err)
		}
	}
	// The snapshot still answers with v1 content, deletions unseen.
	if err := sn.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 800; i++ {
			k := fmt.Sprintf("k/%06d", i)
			v, ok, err := tr.Get([]byte(k))
			if err != nil || !ok || string(v) != fmt.Sprintf("v1/%d", i) {
				return fmt.Errorf("%s = %q,%v,%v want v1", k, v, ok, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if sn.Seq() != pinnedSeq {
		t.Fatalf("snapshot seq moved: %d -> %d", pinnedSeq, sn.Seq())
	}
	// Stats see the pin — and with a second snapshot on the newer
	// state, the multi-state facets: two distinct pinned states, the
	// oldest being ours.
	sn2, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sn2.Close() }()
	if sn2.Seq() == pinnedSeq {
		t.Fatal("fixture: second snapshot pinned the same state")
	}
	st := db.Stats()
	if st.OpenPins < 2 || st.PinnedStates != 2 || st.OldestPinnedSeq != pinnedSeq {
		t.Fatalf("multi-state pin stats wrong: %+v (want 2 states, oldest %d)", st, pinnedSeq)
	}
	if err := sn2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sn.Close(); err != nil {
		t.Fatal("second Close must be a no-op, got", err)
	}
	if err := sn.View(func(*Tx) error { return nil }); err == nil {
		t.Fatal("View on a closed snapshot succeeded")
	}
	if st := db.Stats(); st.OpenPins != 0 {
		t.Fatalf("pin leaked after Close: %+v", st)
	}
}

// TestSnapshotDrainGatesClose: DB.Close blocks until the last open
// snapshot releases, and new snapshots refuse once closing began.
func TestSnapshotDrainGatesClose(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(context.Background(), func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sn.Close() }()
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned with an open snapshot: %v", err)
	case <-db.closing:
	case <-time.After(5 * time.Second):
		t.Fatal("Close never entered closing gate")
	}
	select {
	case err := <-closed:
		t.Fatalf("Close returned before open snapshot closed: %v", err)
	default:
	}
	// New snapshots refuse while closing.
	if sn2, err := db.Snapshot(); err == nil {
		_ = sn2.Close()
		t.Fatal("Snapshot succeeded during Close")
	}
	// The snapshot still reads while Close waits.
	if err := sn.View(func(tx *Tx) error {
		_, err := tx.Tree("t")
		return err
	}); err != nil {
		t.Fatalf("read under a draining close: %v", err)
	}
	if err := sn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close after drain: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close never completed after the last snapshot released")
	}
}

// TestSnapshotHoldsFloor: space behind an open snapshot is neither
// reused nor released; both resume after Close.
func TestSnapshotHoldsFloor(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	oracle := seedMaint(t, db, 2, 800)
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sn.Close() }()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return tx.DropTree("t1")
	}); err != nil {
		t.Fatal(err)
	}
	delete(oracle, "t1")
	for i := 0; i < 10; i++ {
		if _, err := db.CompactStep(context.Background(), 256); err != nil {
			t.Fatal(err)
		}
	}
	if got := db.Stats().ReleasedUnits; got != 0 {
		t.Fatalf("released %d pages behind an open snapshot", got)
	}
	// The pinned state still reads t1 in full.
	if err := sn.View(func(tx *Tx) error {
		tr, err := tx.Tree("t1")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k/000000"))
		if err != nil || !ok || len(v) == 0 {
			return fmt.Errorf("pinned t1 unreadable: %v %v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := sn.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20 && db.Stats().ReleasedUnits == 0; i++ {
		if _, err := db.CompactStep(context.Background(), 256); err != nil {
			t.Fatal(err)
		}
	}
	if db.Stats().ReleasedUnits == 0 {
		t.Fatal("release never resumed after the snapshot closed")
	}
	checkOracle(t, db, oracle)
}

// TestSnapshotViewCloseRace: a View that began before a concurrent
// Close completes under the pin — the closing goroutine waits, and
// the reader's borrowed slices stay valid to the closure's end even
// while churn recycles the state's pages behind it.
func TestSnapshotViewCloseRace(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 500; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte(fmt.Sprintf("v1/%d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sn.Close() }()
	inView := make(chan struct{})
	unblock := make(chan struct{})
	var unblockOnce sync.Once
	unblockView := func() { unblockOnce.Do(func() { close(unblock) }) }
	defer unblockView()
	viewDone := make(chan error, 1)
	go func() {
		viewDone <- sn.View(func(tx *Tx) error {
			close(inView)
			<-unblock
			// After the racing Close attempt and heavy churn: the
			// pinned content must still read back exactly.
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			for i := 0; i < 500; i++ {
				k := fmt.Sprintf("k/%06d", i)
				v, ok, err := tr.Get([]byte(k))
				if err != nil || !ok || string(v) != fmt.Sprintf("v1/%d", i) {
					return fmt.Errorf("%s = %q,%v,%v want v1", k, v, ok, err)
				}
			}
			return nil
		})
	}()
	<-inView
	closeDone := make(chan error, 1)
	go func() { closeDone <- sn.Close() }()
	// Churn hard while the View is parked and the Close is racing.
	for r := 0; r < 6; r++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			for i := 0; i < 500; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte(fmt.Sprintf("v2/%d/%d", r, i))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.CompactStep(context.Background(), 256); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-closeDone:
		t.Fatalf("Close completed under an in-flight View: %v", err)
	default:
	}
	unblockView()
	if err := <-viewDone; err != nil {
		t.Fatal(err)
	}
	if err := <-closeDone; err != nil {
		t.Fatal(err)
	}
	if err := sn.View(func(*Tx) error { return nil }); !errors.Is(err, ErrSnapshotClosed) {
		t.Fatalf("post-close View: %v, want ErrSnapshotClosed", err)
	}
}

// TestSnapshotViewRefusesAfterFault pins the snapshot's read path
// under the fault latch: a barrier that failed after the snapshot was
// taken refuses its Views with ErrFaulted, as it refuses every other
// read, until reopen.
func TestSnapshotViewRefusesAfterFault(t *testing.T) {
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
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Close()
	if err := sn.View(func(tx *Tx) error { _, err := tx.Tree("t"); return err }); err != nil {
		t.Fatalf("view before the fault: %v", err)
	}
	fv.failSync.Store(true)
	if err := db.Checkpoint(context.Background()); !errors.Is(err, ErrFaulted) {
		t.Fatalf("checkpoint under the fault = %v, want ErrFaulted", err)
	}
	fv.failSync.Store(false)
	if err := sn.View(func(*Tx) error { return nil }); !errors.Is(err, ErrFaulted) {
		t.Fatalf("snapshot view after the fault = %v, want ErrFaulted", err)
	}
}
