package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/greatliontech/pando/internal/tree"
)

// TestPublicCursorReverse pins the public cursor's reverse half: Last
// lands on the greatest key, Prev walks back to the first and reports
// exhaustion past it, SeekLT lands on the strict predecessor and
// reports a miss at or below the smallest key, and Valid tracks every
// position — false before positioning, true on an entry, false past
// either end — with Err nil throughout: a miss is exhaustion, not
// failure.
func TestPublicCursorReverse(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	const n = 1000
	key := func(i int) []byte { return []byte(fmt.Sprintf("k%05d", i)) }
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < n; i++ {
			if err := tr.Put(key(i), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		cur := tr.Cursor()
		if cur.Valid() {
			return errors.New("valid before positioning")
		}
		if !cur.Last() || !cur.Valid() || !bytes.Equal(cur.Key(), key(n-1)) {
			return fmt.Errorf("Last = %q, valid %v", cur.Key(), cur.Valid())
		}
		seen := 1
		for cur.Prev() {
			if !cur.Valid() {
				return errors.New("Prev reported an entry the cursor does not stand on")
			}
			if want := key(n - 1 - seen); !bytes.Equal(cur.Key(), want) {
				return fmt.Errorf("Prev step %d = %q, want %q", seen, cur.Key(), want)
			}
			seen++
		}
		if seen != n || cur.Valid() {
			return fmt.Errorf("reverse walk saw %d of %d, valid past the front %v", seen, n, cur.Valid())
		}
		if err := cur.Err(); err != nil {
			return fmt.Errorf("exhaustion reported as failure: %v", err)
		}
		type seek struct {
			probe []byte
			want  []byte // nil: a miss
		}
		for _, s := range []seek{
			{key(500), key(499)},          // an exact hit lands strictly below
			{[]byte("k00500x"), key(500)}, // between keys: the greatest below
			{[]byte("z"), key(n - 1)},     // above everything: the last
			{key(0), nil},                 // the smallest key has no predecessor
			{[]byte("a"), nil},            // below everything: a miss
		} {
			ok := cur.SeekLT(s.probe)
			if s.want == nil {
				if ok || cur.Valid() {
					return fmt.Errorf("SeekLT(%q) positioned at %q, want a miss", s.probe, cur.Key())
				}
				continue
			}
			if !ok || !cur.Valid() || !bytes.Equal(cur.Key(), s.want) {
				return fmt.Errorf("SeekLT(%q) = %q (ok %v), want %q", s.probe, cur.Key(), ok, s.want)
			}
		}
		if err := cur.Err(); err != nil {
			return fmt.Errorf("a miss reported as failure: %v", err)
		}
		// Forward from a reverse position: Next after SeekLT lands on
		// the probe's own entry.
		if !cur.SeekLT(key(10)) || !cur.Next() || !bytes.Equal(cur.Key(), key(10)) {
			return fmt.Errorf("Next after SeekLT(k10) = %q", cur.Key())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestPublicCursorErrReportsARottenPage pins Err's half of the
// Valid/Err contract at the public surface: a cursor whose read
// fails — the tree's root rotted on disk after the write — reports
// the failure through Err and stands on nothing, on every
// positioning call. (That the failure is sticky past a later read
// that would succeed is the tree tier's contract, pinned there.)
func TestPublicCursorErrReportsARottenPage(t *testing.T) {
	db, path := openTemp(t, Options{})
	var root uint64
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 1000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		raw, ok, err := tx.reg().Get([]byte("t"))
		if err != nil || !ok {
			return fmt.Errorf("registry read: %v %v", ok, err)
		}
		rec, err := tree.DecodeRegRecord(raw)
		if err != nil {
			return err
		}
		root = uint64(rec.Root)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Mid-content of the root's first unit; 4096 is openTemp's unit.
	if _, err := f.WriteAt([]byte{0xFF, 0xFF, 0xFF, 0xFF}, int64(root)*4096+512); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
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
		cur := tr.Cursor()
		if cur.First() || cur.Valid() {
			return errors.New("First positioned on a rotten root")
		}
		if err := cur.Err(); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrDigest) {
			return fmt.Errorf("Err after the failed read = %v, want ErrCorrupt with the digest kind", err)
		}
		if cur.Last() || cur.SeekGE([]byte("k")) || cur.Valid() {
			return errors.New("a failed cursor positioned on a later call")
		}
		if err := cur.Err(); !errors.Is(err, ErrCorrupt) {
			return fmt.Errorf("Err not sticky: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
