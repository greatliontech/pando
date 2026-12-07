//go:build dst

package pando_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/simulation"

	"github.com/greatliontech/pando"
	"github.com/greatliontech/pando/internal/pager"
)

// TestDSTCloneCrash cuts the power at every operation of a clone —
// the temporary's create and sizing, the reached runs' writes, the
// data barrier, the slot write and its barrier, the install's rename
// and the directory barrier — while the source keeps committing
// beside it on its own goroutine, in both sync modes, and asserts
// the image's atomicity and identity (REQ-core-clone): the reboot
// finds at the clone's path either nothing (temporaries beside it at
// most, which a later clone is not refused by) or a store holding
// exactly the pinned state — the initializer's keys, none of the
// commits after the pin — and the source still opens to a state
// holding the initializer's keys. Two eras are witnessed: cuts
// inside the clone and cuts after it returned.
func TestDSTCloneCrash(t *testing.T) {
	const keys = 48
	const after = 6
	clonePath := "/clone.pando"
	init := func(tx *pando.Tx) error {
		tr, err := tx.CreateTree("t", pando.TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < keys; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%03d", i))); err != nil {
				return err
			}
		}
		return nil
	}
	// verify asserts a store holds exactly the initializer's keys and
	// reports how many of the commits after the pin it holds.
	verify := func(t *testing.T, db *pando.DB, what string) int64 {
		t.Helper()
		var landed int64
		if err := db.View(func(tx *pando.Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			for i := 0; i < keys; i++ {
				v, ok, err := tr.Get([]byte(fmt.Sprintf("k%03d", i)))
				if err != nil || !ok || string(v) != fmt.Sprintf("v%03d", i) {
					return fmt.Errorf("key %d: %q %v %v", i, v, ok, err)
				}
			}
			for i := 0; i < after; i++ {
				if _, ok, err := tr.Get([]byte(fmt.Sprintf("after%d", i))); err != nil {
					return err
				} else if ok {
					landed++
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		return landed
	}
	var runs, inside, afterReturn atomic.Int64
	// Both eras must be hit across the sweep's 4×seeds runs (two sync
	// modes, two tear policies): cuts inside the clone and cuts after
	// it returned.
	defer dstEraWitness(t, &runs, &inside, int64(4*len(dstSeeds())), "inside CloneTo")
	defer dstEraWitness(t, &runs, &afterReturn, int64(4*len(dstSeeds())), "after CloneTo returned")
	for _, anchored := range []bool{false, true} {
		opt := pando.Options{Anchored: anchored, MaxSize: 1 << 26}
		for _, seed := range dstSeeds() {
			t.Run(fmt.Sprintf("anchored=%v/seed=%d", anchored, seed), func(t *testing.T) {
				dstSim(t, seed, func(t *testing.T) {
					// 0 before the clone; 1 inside it; 2 returned.
					var progress atomic.Int64
					dstSlowHost(func() {
						go func() {
							db, err := pando.Create(dstPath, opt, init)
							if err != nil {
								return
							}
							snap, err := db.Snapshot()
							if err != nil {
								return
							}
							// The source commits beside the clone, on its
							// own goroutine: the image must hold none of them.
							go func() {
								for i := 0; i < after; i++ {
									if err := db.Update(context.Background(), func(tx *pando.Tx) error {
										tr, err := tx.Tree("t")
										if err != nil {
											return err
										}
										return tr.Put([]byte(fmt.Sprintf("after%d", i)), []byte("1"))
									}); err != nil {
										return
									}
								}
							}()
							progress.Store(1)
							if err := snap.CloneTo(context.Background(), clonePath); err != nil {
								return
							}
							progress.Store(2)
						}()
					})
					// The creation's own operations come first; the cut
					// walks the clone's: the temporary's create and sizing,
					// the run writes, the two barriers, the rename and the
					// directory barrier, the source's commits interleaved.
					dstCut(t, seed, 16*dstDiskLatency, 18*dstDiskLatency, progress.Load, 0, 3)
					at := progress.Load()
					runs.Add(1)
					if at == 1 {
						inside.Add(1)
					}
					if at >= 2 {
						afterReturn.Add(1)
					}
					simulation.Host("db", func() {
						src, err := pando.Open(dstPath, opt)
						if errors.Is(err, fs.ErrNotExist) && at == 0 {
							// The cut fell inside the source's own creation:
							// nothing of the clone ran (the creation's
							// schedule has its own test).
							t.Logf("cut before the source was created")
							return
						}
						if err != nil {
							t.Fatalf("the source after the cut: %v", err)
						}
						verify(t, src, "the source")
						src.Close()
						c, err := pando.Open(clonePath, pando.Options{MaxSize: 1 << 26})
						switch {
						case err == nil:
							if landed := verify(t, c, "the image"); landed != 0 {
								t.Fatalf("the image holds %d commits after the pin", landed)
							}
							c.Close()
							t.Logf("the image is whole (cut at %d)", at)
						case errors.Is(err, fs.ErrNotExist):
							if at >= 2 {
								t.Fatalf("CloneTo returned, the reboot finds no image")
							}
							left, _ := filepath.Glob(pager.TempGlob(clonePath))
							// A later clone is not refused by the temporaries.
							src, err := pando.Open(dstPath, opt)
							if err != nil {
								t.Fatal(err)
							}
							snap, err := src.Snapshot()
							if err != nil {
								t.Fatal(err)
							}
							if err := snap.CloneTo(context.Background(), clonePath); err != nil {
								t.Fatalf("the clone after a crashed clone (%d temporaries left): %v", len(left), err)
							}
							snap.Close()
							src.Close()
							t.Logf("the install never became durable (%d temporaries left, cut at %d)", len(left), at)
						default:
							t.Fatalf("the reboot's open of the image: %v", err)
						}
					})
				})
			})
		}
	}
}
