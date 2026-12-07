package pando

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// TestReadClosuresRefuseEveryWrite pins the read closure's refusal
// (REQ-batch-read-only): under a View and under a snapshot's View,
// every write a closure can attempt — creating or dropping a tree, a
// put, a bulk load, a delete, a range delete — returns ErrReadOnly,
// a refused delete reports nothing deleted, and the state is
// untouched afterwards.
func TestReadClosuresRefuseEveryWrite(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Close()
	attempts := func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for name, op := range map[string]func() error{
			"CreateTree":  func() error { _, err := tx.CreateTree("u", TreeConfig{}); return err },
			"DropTree":    func() error { return tx.DropTree("t") },
			"Put":         func() error { return tr.Put([]byte("k"), []byte("w")) },
			"Load":        func() error { return tr.Load(func() ([]byte, []byte, bool, error) { return nil, nil, false, nil }) },
			"DeleteRange": func() error { return tr.DeleteRange([]byte("a"), []byte("z")) },
		} {
			if err := op(); !errors.Is(err, ErrReadOnly) {
				return fmt.Errorf("%s in a read closure = %v, want ErrReadOnly", name, err)
			}
		}
		ok, err := tr.Delete([]byte("k"))
		if !errors.Is(err, ErrReadOnly) || ok {
			return fmt.Errorf("Delete in a read closure = %v, %v; want ErrReadOnly and nothing deleted", ok, err)
		}
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "v" {
			return fmt.Errorf("the state after the refused writes: %q %v %v", v, ok, err)
		}
		return nil
	}
	if err := db.View(attempts); err != nil {
		t.Fatal(err)
	}
	if err := sn.View(attempts); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		if _, err := tx.Tree("u"); !errors.Is(err, ErrTreeNotFound) {
			return fmt.Errorf("a refused create left a tree: %v", err)
		}
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "v" {
			return fmt.Errorf("the state after the read closures: %q %v %v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
