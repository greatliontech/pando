package pando

import (
	"errors"
	"testing"
)

// TestReaderDeleteReportsAbsent pins the refused delete's whole
// result: a read-only transaction's Delete returns ErrReadOnly and
// reports the entry as not deleted — never a true alongside the
// refusal.
func TestReaderDeleteReportsAbsent(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		ok, err := tr.Delete([]byte("k"))
		if !errors.Is(err, ErrReadOnly) {
			t.Fatalf("reader Delete = %v, want ErrReadOnly", err)
		}
		if ok {
			t.Fatal("reader Delete reported the entry deleted")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
