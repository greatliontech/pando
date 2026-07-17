package pando

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/tree"
)

// TestSwallowedErrorRollsBack: a closure that ignores a failed mutation
// and returns nil is rolled back anyway — the half-applied state is
// abort-only and must never commit. The failure is staged by corrupting
// an overflow key's extent on disk between opens.
func TestSwallowedErrorRollsBack(t *testing.T) {
	db, path := openTemp(t, Options{})
	// A key past the derived inline threshold gets a key extent.
	bigKey := append(bytes.Repeat([]byte{'K'}, 3000), []byte("-tail")...)
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		if err := tr.Put(bigKey, []byte("payload")); err != nil {
			return err
		}
		return tr.Put([]byte("witness"), []byte("intact"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Stomp every non-meta page whose type byte says overflow head.
	// (Offsets: page id * page size; the head's type byte is its first.)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stomped := false
	for off := 2 * 4096; off < len(raw); off += 4096 {
		if raw[off] == 0x06 {
			raw[off] = 0x7f
			stomped = true
		}
	}
	if !stomped {
		t.Fatal("no overflow head found to corrupt")
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	// The closure's second mutation fails (the upsert ties through the
	// corrupt extent) — and the closure swallows it.
	err = db2.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("witness"), []byte("clobbered")); err != nil {
			return err
		}
		_ = tr.Put(bigKey, []byte("replacement")) // error swallowed
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "rolled back") {
		t.Fatalf("swallowed mutation failure did not roll the update back: %v", err)
	}
	if !errors.Is(err, tree.ErrCorrupt) {
		t.Fatalf("rollback error does not carry the cause: %v", err)
	}
	if err := db2.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if v, ok, _ := tr.Get([]byte("witness")); !ok || string(v) != "intact" {
			return fmt.Errorf("poisoned batch leaked: witness = %q,%v", v, ok)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestCloseUpdateRace: Close racing concurrent Updates never strands a
// waiter — every Update returns (committed or ErrClosed) and Close
// returns. Regression for the buffered-send-after-drain hang.
func TestCloseUpdateRace(t *testing.T) {
	for round := 0; round < 20; round++ {
		db, _ := openTemp(t, Options{})
		if err := db.Update(func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; ; i++ {
					err := db.Update(func(tx *Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte(fmt.Sprintf("w%d-%d", w, i)), []byte("v"))
					})
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil {
						t.Errorf("update: %v", err)
						return
					}
				}
			}(w)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		wg.Wait() // hangs here if a waiter was stranded (test timeout catches it)
		if err := db.Close(); !errors.Is(err, ErrClosed) {
			t.Fatalf("second close: %v", err)
		}
	}
}

// TestCloseWaitsForViews: Close must not unmap while a View holds
// borrowed mapping slices — it blocks until live Views return.
func TestCloseWaitsForViews(t *testing.T) {
	db, _ := openTemp(t, Options{})
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	inView := make(chan struct{})
	release := make(chan struct{})
	viewDone := make(chan struct{})
	go func() {
		defer close(viewDone)
		_ = db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			v, _, _ := tr.Get([]byte("k"))
			close(inView)
			<-release
			if string(v) != "v" { // borrowed slice still alive under a pending Close
				t.Errorf("borrowed value changed under pending close: %q", v)
			}
			return nil
		})
	}()
	<-inView
	closed := make(chan struct{})
	go func() { db.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned under a live View")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-viewDone
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not complete after the View returned")
	}
	if err := db.View(func(tx *Tx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("View after close: %v", err)
	}
}

// TestRunDigestCatchesFollowerCorruption: an extent follower corrupted
// on disk between opens fails the run-digest check on the fresh open —
// followers carry no page digest of their own, so the run digest is
// their only net.
func TestRunDigestCatchesFollowerCorruption(t *testing.T) {
	db, path := openTemp(t, Options{})
	big := bytes.Repeat([]byte{0xd7}, 2*4096+33)
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("big"), big)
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
	// Find the overflow head, corrupt one byte in its second follower.
	stomped := false
	for off := 2 * 4096; off+3*4096 <= len(raw); off += 4096 {
		if raw[off] == 0x06 {
			raw[off+2*4096+70] ^= 0xff
			stomped = true
			break
		}
	}
	if !stomped {
		t.Fatal("no overflow head found")
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	err = db2.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		_, _, err = tr.Get([]byte("big"))
		return err
	})
	if !errors.Is(err, tree.ErrCorrupt) {
		t.Fatalf("corrupt follower read: %v, want ErrCorrupt", err)
	}
}
