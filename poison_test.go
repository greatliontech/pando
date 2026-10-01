package pando

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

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

// TestPoisonKeepsTheFirstFailure pins the transaction's poisoning:
// a mutating operation's failure is returned to the caller AND
// recorded, the record keeps the FIRST failure when a later
// operation fails or succeeds, and an update whose closure swallows
// the failures is refused with that first failure.
func TestPoisonKeepsTheFirstFailure(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		for _, n := range []string{"t", "u", "w"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	errBoom := errors.New("boom")
	unsorted := func() func() ([]byte, []byte, bool, error) {
		keys := [][]byte{[]byte("b"), []byte("a")}
		i := 0
		return func() ([]byte, []byte, bool, error) {
			if i >= len(keys) {
				return nil, nil, false, nil
			}
			k := keys[i]
			i++
			return k, []byte("v"), true, nil
		}
	}
	failing := func() ([]byte, []byte, bool, error) { return nil, nil, false, errBoom }
	err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		if err := tr.Load(unsorted()); !errors.Is(err, tree.ErrUnsorted) {
			return fmt.Errorf("the first failure returned %v to the caller, want ErrUnsorted", err)
		}
		// A second, different failure on another tree (the first
		// tree's own write state is abort-only after its failure).
		u, err := tx.Tree("u")
		if err != nil {
			return err
		}
		if err := u.Load(failing); !errors.Is(err, errBoom) {
			return fmt.Errorf("the second failure returned %v to the caller, want boom", err)
		}
		w, err := tx.Tree("w")
		if err != nil {
			return err
		}
		if err := w.Put([]byte("k"), []byte("v")); err != nil {
			return fmt.Errorf("a write on a healthy tree after the failures: %v", err)
		}
		return nil // swallowed
	})
	if !errors.Is(err, tree.ErrUnsorted) || errors.Is(err, errBoom) {
		t.Fatalf("update with swallowed failures = %v, want the first failure (ErrUnsorted) and not the second", err)
	}
	if err := db.View(func(tx *Tx) error {
		w, err := tx.Tree("w")
		if err != nil {
			return err
		}
		if _, ok, err := w.Get([]byte("k")); err != nil || ok {
			return fmt.Errorf("the refused update's healthy write committed: %v %v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
