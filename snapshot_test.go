package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/greatliontech/pando/internal/node"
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

// inMapping reports whether every byte of v lies inside a committed
// unit of the pager's mapping — the borrowed-reference contract's
// observable: a copy lives on the heap, outside every unit.
func inMapping(db *DB, v []byte) bool {
	if len(v) == 0 {
		return false
	}
	first := uintptr(unsafe.Pointer(unsafe.SliceData(v)))
	last := first + uintptr(len(v)) - 1
	hw := db.p.HighWater()
	var lo, hi uintptr
	for id := node.UnitID(0); id < hw; id++ {
		u := db.p.Run(id, 1)
		if len(u) == 0 {
			continue
		}
		base := uintptr(unsafe.Pointer(unsafe.SliceData(u)))
		if first >= base && first < base+uintptr(len(u)) {
			lo = base
		}
		if last >= base && last < base+uintptr(len(u)) {
			hi = base + uintptr(len(u))
		}
	}
	return lo != 0 && hi != 0
}

// TestReadsBorrowTheMapping pins the zero-copy contract on a tree with
// no stored-byte transform: an inline value and an overflow value read
// through Get are slices into the memory-mapped file, not copies, and
// the bytes a pinned snapshot borrowed stay valid — unchanged — across
// later commits that retire and reuse the pages the snapshot no longer
// shares, for as long as the snapshot is held.
func TestReadsBorrowTheMapping(t *testing.T) {
	for _, leaf := range []LeafLayout{LeafSegregated, LeafInterleaved} {
		t.Run(fmt.Sprintf("leaf%d", leaf), func(t *testing.T) { testReadsBorrowTheMapping(t, leaf) })
	}
}

func testReadsBorrowTheMapping(t *testing.T, leaf LeafLayout) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	inline := bytes.Repeat([]byte{0x5c}, 100)
	big := bytes.Repeat([]byte{0xa7}, 3*4096+17)
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{Leaf: leaf})
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("inline"), inline); err != nil {
			return err
		}
		return tr.Put([]byte("big"), big)
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var gotInline, gotBig []byte
	if err := snap.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("inline"))
		if err != nil || !ok {
			return fmt.Errorf("inline: %v %v", ok, err)
		}
		gotInline = v
		v, ok, err = tr.Get([]byte("big"))
		if err != nil || !ok {
			return fmt.Errorf("big: %v %v", ok, err)
		}
		gotBig = v
		// The cursor's values borrow the same way.
		c := tr.Cursor()
		visited := 0
		for ok := c.First(); ok; ok = c.Next() {
			cv, err := c.Value()
			if err != nil {
				return err
			}
			if !inMapping(db, cv) {
				return fmt.Errorf("cursor value for %q was copied", c.Key())
			}
			visited++
		}
		if visited != 2 {
			return fmt.Errorf("cursor visited %d values, want 2", visited)
		}
		return c.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if !inMapping(db, gotInline) {
		t.Fatal("the inline value was copied: its bytes lie outside the mapping")
	}
	if !inMapping(db, gotBig) {
		t.Fatal("the overflow value was copied or is not one contiguous mapped range")
	}
	// Overwrite both keys repeatedly: the old pages retire, and reuse
	// would rewrite them were the snapshot not pinning its state.
	for i := 0; i < 8; i++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("inline"), bytes.Repeat([]byte{byte(i)}, 100)); err != nil {
				return err
			}
			return tr.Put([]byte("big"), bytes.Repeat([]byte{byte(0x10 + i)}, len(big)))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(gotInline, inline) {
		t.Fatal("a borrowed inline value changed under a held snapshot")
	}
	if !bytes.Equal(gotBig, big) {
		t.Fatal("a borrowed overflow value changed under a held snapshot")
	}
}
