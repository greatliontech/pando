//go:build dst

package pando_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/simulation"

	"github.com/greatliontech/pando"
	"github.com/greatliontech/pando/internal/pager"
)

// TestDSTCreateCrash: the power fails at every operation of a creation
// — the temporary's create, the initializer's page writes, the data
// barrier, the slot write and its barrier (in anchored sync, the
// checkpoint's), the install's rename and the directory barrier —
// and then inside the commits after it. The contract
// (REQ-core-create): before Create returned, the reboot finds the
// path absent — a create there serves, whatever temporary was left
// beside it — or exactly the initializer's state (the install
// persisted: a complete store, never a partial one, never a
// corruption verdict); once Create returned, the initializer's state
// at least, in either sync mode. Under both crash policies.
func TestDSTCreateCrash(t *testing.T) {
	const keys = 64
	const after = 4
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
	// verify asserts the open store holds exactly the initializer's
	// keys and returns how many of the commits after it landed.
	verify := func(t *testing.T, db *pando.DB) int64 {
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
				_, ok, err := tr.Get([]byte(fmt.Sprintf("after%d", i)))
				if err != nil {
					return err
				}
				if ok {
					if int64(i) != landed {
						return fmt.Errorf("commit after%d landed without after%d", i, landed)
					}
					landed++
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("the recovered store: %v", err)
		}
		return landed
	}
	// The returned-creation era — its state durable at least — is
	// tested only by cuts after Create returned; a whole sweep that
	// never gets there has tested nothing of it.
	var runs, afterReturn atomic.Int64
	defer dstEraWitness(t, &runs, &afterReturn, int64(4*len(dstSeeds())), "after Create returned")
	for _, anchored := range []bool{false, true} {
		opt := pando.Options{Anchored: anchored, MaxSize: 1 << 26}
		for _, seed := range dstSeeds() {
			t.Run(fmt.Sprintf("anchored=%v/seed=%d", anchored, seed), func(t *testing.T) {
				dstSim(t, seed, func(t *testing.T) {
					// 0 creating; 1 created; 1+i the i-th commit after it returned.
					var progress atomic.Int64
					dstSlowHost(func() {
						go func() {
							db, err := pando.Create(dstPath, opt, init)
							if err != nil {
								return
							}
							progress.Store(1)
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
								progress.Store(int64(2 + i))
							}
						}()
					})
					// The creation's operations walked by the seeds: the
					// temporary's create, the initializer's page writes, the
					// data barrier, the slot write and its barrier, the
					// install's rename and the directory barrier; the
					// commits after it absorb the late cuts.
					dstCut(t, seed, 0, 20*dstDiskLatency, progress.Load, 0, 1+after)
					at := progress.Load()
					runs.Add(1)
					if at >= 1 {
						afterReturn.Add(1)
					}
					simulation.Host("db", func() {
						db, err := pando.Open(dstPath, opt)
						switch {
						case err == nil:
							landed := verify(t, db)
							db.Close()
							// at-1 commits returned after the creation; the
							// one in flight at the cut may have persisted its
							// slot early (an early commit under subset
							// persistence), never one beyond it.
							if at >= 2 && !anchored && landed < at-1 {
								t.Fatalf("%d commits returned after the creation, %d recovered", at-1, landed)
							}
							if landed > max(at, 0) {
								t.Fatalf("%d commits recovered after the creation, only %d were started", landed, max(at, 0))
							}
							t.Logf("recovered the initializer's state and %d later commits (cut at %d)", landed, at)
						case errors.Is(err, fs.ErrNotExist):
							if at != 0 {
								t.Fatalf("Create returned, the reboot finds no file")
							}
							// Nothing at the path; whatever temporary the crash
							// left beside it refuses nothing: a create serves.
							left, _ := filepath.Glob(pager.TempGlob(dstPath))
							db, err := pando.Create(dstPath, opt, init)
							if err != nil {
								t.Fatalf("the create after a crashed creation (%d temporaries left): %v", len(left), err)
							}
							verify(t, db)
							db.Close()
							t.Logf("the install never became durable (%d temporaries left)", len(left))
						default:
							t.Fatalf("the reboot's open: %v", err)
						}
					})
				})
			})
		}
	}
}

// TestDSTCreateUndoIsDurable: a creation whose initializer failed
// has returned its error, and the power fails after — the undo's
// unlink of the temporary survives the reboot: nothing is left beside
// the path, which named nothing throughout (REQ-core-create). Before
// Create returned, the reboot may find the temporary the undo had not
// yet removed — never anything at the path, never a store: a failed
// initializer's batch publishes nothing.
func TestDSTCreateUndoIsDurable(t *testing.T) {
	errInit := errors.New("the initializer refused")
	// The durability claim is tested only by cuts after Create
	// returned; a whole sweep that never gets there has tested
	// nothing (a filtered run is not judged).
	var runs, afterReturn atomic.Int64
	defer dstEraWitness(t, &runs, &afterReturn, int64(2*len(dstSeeds())), "after Create returned its error")
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				// 0 creating; 1 Create returned its error; 1+i after the
				// i-th unrelated write that spends the clock after it.
				var progress atomic.Int64
				const spends = 8
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, func(tx *pando.Tx) error {
							if _, err := tx.CreateTree("t", pando.TreeConfig{}); err != nil {
								return err
							}
							return errInit
						})
						if !errors.Is(err, errInit) {
							if db != nil {
								db.Close()
							}
							return
						}
						progress.Store(1)
						for i := 0; i < spends; i++ {
							if err := os.WriteFile(fmt.Sprintf("/spend%d", i), []byte("x"), 0o644); err != nil {
								return
							}
							progress.Store(int64(2 + i))
						}
					}()
				})
				// The creation's operations and its undo, walked by the
				// seeds; the unrelated writes after it absorb late cuts.
				dstCut(t, seed, 0, 8*dstDiskLatency, progress.Load, 0, 1+spends)
				at := progress.Load()
				runs.Add(1)
				if at >= 1 {
					afterReturn.Add(1)
				}
				simulation.Host("db", func() {
					db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					if !errors.Is(err, fs.ErrNotExist) {
						if db != nil {
							db.Close()
						}
						t.Fatalf("the reboot's open after a failed creation (cut at %d): %v, want fs.ErrNotExist", at, err)
					}
					left, _ := filepath.Glob(pager.TempGlob(dstPath))
					if at >= 1 && len(left) != 0 {
						t.Fatalf("Create returned its error, the reboot finds its temporary: %v", left)
					}
					t.Logf("absent (cut at %d, %d temporaries left)", at, len(left))
				})
			})
		})
	}
}

// dstEraWitness fails a schedule whose whole sweep never cut inside
// the era it exists to test: a vacuous sweep passes for the wrong
// reason. Judged only when every run of the sweep happened (a
// filtered run tests what it tests) and nothing already failed.
func dstEraWitness(t *testing.T, runs, hits *atomic.Int64, want int64, era string) {
	t.Helper()
	if t.Failed() || runs.Load() != want {
		return
	}
	if hits.Load() == 0 {
		t.Fatalf("no cut landed %s: that era was never exercised", era)
	}
	t.Logf("%d of %d cuts landed %s", hits.Load(), want, era)
}

// TestDSTExploreOptionsMemoryConcurrencyAndClone exercises Options{Memory: true}
// under godst systematic DPOR schedule exploration (testing anonymous mmap,
// mprotect windows, madvise shrink decommit, concurrent UpdateScopedContext +
// View + Snapshot.CloneTo export into simulated OS storage, and Close).
func TestDSTExploreOptionsMemoryConcurrencyAndClone(t *testing.T) {
	simulation.ExploreTest(t, 37, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 32,
	}, func() error {
		var viol dstViol
		simulation.Host("mem", func() {
			db, err := pando.OpenOrCreate("", pando.Options{
				Memory:  true,
				MaxSize: 32 << 20,
			}, func(tx *pando.Tx) error {
				for _, tn := range []string{"a", "b"} {
					tr, err := tx.CreateTree(tn, pando.TreeConfig{Leaf: pando.LeafSegregated, Branch: pando.BranchSegregated})
					if err != nil {
						return err
					}
					if err := tr.Put([]byte("seed"), []byte("init")); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				viol.record(err)
				return
			}

			var wg sync.WaitGroup
			for w := 0; w < 2; w++ {
				wg.Add(1)
				treeName := "a"
				if w == 1 {
					treeName = "b"
				}
				go func(tn string) {
					defer wg.Done()
					if uerr := db.UpdateScoped(context.Background(), []string{tn}, func(tx *pando.Tx) error {
						tr, err := tx.Tree(tn)
						if err != nil {
							return err
						}
						for i := 0; i < 6; i++ {
							if err := tr.Put(fmt.Appendf(nil, "k/%d", i), []byte("val-payload")); err != nil {
								return err
							}
						}
						return nil
					}); uerr != nil {
						viol.record(uerr)
					}
				}(treeName)
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				if verr := db.View(func(tx *pando.Tx) error {
					tr, err := tx.Tree("a")
					if err != nil {
						return err
					}
					v, ok, err := tr.Get([]byte("seed"))
					if err != nil || !ok || string(v) != "init" {
						return fmt.Errorf("seed = (%q, %v, %v)", v, ok, err)
					}
					return nil
				}); verr != nil {
					viol.record(verr)
				}
			}()

			wg.Wait()
			if _, cerr := db.CompactStep(context.Background(), 16); cerr != nil {
				viol.record(cerr)
			}
			sn, serr := db.Snapshot()
			if serr != nil {
				viol.record(serr)
			} else {
				if cerr := sn.CloneTo(context.Background(), dstPath); cerr != nil {
					viol.record(cerr)
				}
				_ = sn.Close()
			}
			if cerr := db.Close(); cerr != nil {
				viol.record(cerr)
				return
			}

			diskDB, oerr := pando.Open(dstPath, pando.Options{ReadOnly: true, MaxSize: 32 << 20})
			if oerr != nil {
				viol.record(oerr)
				return
			}
			defer diskDB.Close()
			if verr := diskDB.View(func(tx *pando.Tx) error {
				trA, err := tx.Tree("a")
				if err != nil {
					return err
				}
				_, ok, err := trA.Get([]byte("k/5"))
				if err != nil || !ok {
					return fmt.Errorf("cloned a/k/5 = (%v, %v)", ok, err)
				}
				return nil
			}); verr != nil {
				viol.record(verr)
			}
		})
		return viol.err
	})
}
