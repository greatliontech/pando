//go:build dst

package pando_test

import (
	"errors"
	"fmt"
	"testing"
	"testing/simulation"
	"time"

	"github.com/greatliontech/pando"
)

// TestDSTLockReleasedByCrash: a process holding the store open excludes
// a second process on the same host (ErrLocked, REQ-core-single-open);
// when the holder dies in a process crash without closing — the host
// stays up, its filesystem and page cache intact — the lock goes with
// the process, and a restarted process opens the store in the same boot
// and reads what the holder committed.
func TestDSTLockReleasedByCrash(t *testing.T) {
	open := func() (*pando.DB, error) { return pando.Open(dstPath, pando.Options{MaxSize: 1 << 26}) }
	create := func() (*pando.DB, error) { return pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil) }
	for _, seed := range dstSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				held := make(chan error, 1)
				simulation.Host("db", simulation.HostConfig{}, func() {
					go simulation.Process("holder", func() {
						db, err := create()
						if err == nil {
							err = db.Update(func(tx *pando.Tx) error {
								tr, err := tx.CreateTree("t", pando.TreeConfig{})
								if err != nil {
									return err
								}
								return tr.Put([]byte("k"), []byte("v"))
							})
						}
						held <- err
						select {} // hold the store until the crash
					})
				})
				select {
				case err := <-held:
					if err != nil {
						t.Fatalf("the holder: %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the holder never committed")
				}
				second := make(chan error, 1)
				simulation.Host("db", simulation.HostConfig{}, func() {
					go simulation.Process("contender", func() {
						db, err := open()
						if err == nil {
							db.Close()
						}
						second <- err
					})
				})
				if err := <-second; !errors.Is(err, pando.ErrLocked) {
					t.Fatalf("a second process opened a held store: %v, want ErrLocked", err)
				}
				simulation.Crash("holder")
				restart := make(chan error, 1)
				simulation.Host("db", simulation.HostConfig{}, func() {
					go simulation.Process("holder", func() {
						db, err := open()
						if err != nil {
							restart <- fmt.Errorf("the restart could not open the store: %w", err)
							return
						}
						defer db.Close()
						restart <- db.View(func(tx *pando.Tx) error {
							tr, err := tx.Tree("t")
							if err != nil {
								return err
							}
							v, ok, err := tr.Get([]byte("k"))
							if err != nil || !ok || string(v) != "v" {
								return fmt.Errorf("restart read %q %v %v", v, ok, err)
							}
							return nil
						})
					})
				})
				if err := <-restart; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
