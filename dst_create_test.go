//go:build dst

package pando_test

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync/atomic"
	"testing"
	"testing/simulation"

	"github.com/greatliontech/pando"
)

// TestDSTCreateCrash: the power fails at every operation of a creation
// — the exclusive create, the directory barrier, the initializer's
// page writes, the data barrier, the slot write and its barrier (in
// anchored sync, the checkpoint's) — and then inside the commits
// after it. The contract (REQ-core-create): before Create returned,
// the reboot finds no store — the path absent, or a file the open
// refuses with the corruption verdict, which a create at the path is
// refused by and a removal clears — or exactly the initializer's
// state (its slot persisted early: an early commit, never a partial
// one); once Create returned, the initializer's state at least, in
// either sync mode. Under both crash policies.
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
	defer dstEraWitness(t, &runs, &afterReturn, int64(4*len(dstSeeds)), "after Create returned")
	for _, anchored := range []bool{false, true} {
		opt := pando.Options{Anchored: anchored, MaxSize: 1 << 26}
		for _, seed := range dstSeeds {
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
								if err := db.Update(func(tx *pando.Tx) error {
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
					// create and the directory barrier, the initializer's
					// page writes, the data barrier, the slot write and its
					// barrier; the commits after it absorb the late cuts.
					dstCut(t, seed, 0, 12*dstDiskLatency, progress.Load, 0, 1+after)
					at := progress.Load()
					runs.Add(1)
					if at >= 1 {
						afterReturn.Add(1)
					}
					simulation.Host("db", simulation.HostConfig{}, func() {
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
							t.Log("the name never became durable")
						case errors.Is(err, pando.ErrCorrupt):
							if at != 0 {
								t.Fatalf("Create returned, the reboot refuses the store: %v", err)
							}
							// The residue: a create is refused by it, a
							// removal clears it, and the next create serves.
							if db, err := pando.Create(dstPath, opt, nil); !errors.Is(err, fs.ErrExist) {
								if db != nil {
									db.Close()
								}
								t.Fatalf("Create over a torn creation's residue = %v, want fs.ErrExist", err)
							}
							if err := os.Remove(dstPath); err != nil {
								t.Fatal(err)
							}
							db, err := pando.Create(dstPath, opt, init)
							if err != nil {
								t.Fatalf("the create after the residue's removal: %v", err)
							}
							verify(t, db)
							db.Close()
							t.Logf("the torn creation refused: %v", err)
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
// unlink survives the reboot as the creation's name would have: the
// path is absent, never a residue the caller was told is not there
// (REQ-core-create). Before Create returned, the reboot may find the
// residue the undo had not yet removed, but never a store: a failed
// initializer's batch publishes nothing.
func TestDSTCreateUndoIsDurable(t *testing.T) {
	errInit := errors.New("the initializer refused")
	// The durability claim is tested only by cuts after Create
	// returned; a whole sweep that never gets there has tested
	// nothing (a filtered run is not judged).
	var runs, afterReturn atomic.Int64
	defer dstEraWitness(t, &runs, &afterReturn, int64(2*len(dstSeeds)), "after Create returned its error")
	for _, seed := range dstSeeds {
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
				simulation.Host("db", simulation.HostConfig{}, func() {
					db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					switch {
					case errors.Is(err, fs.ErrNotExist):
						t.Logf("absent (cut at %d)", at)
					case errors.Is(err, pando.ErrCorrupt) && at == 0:
						t.Logf("the residue the undo had not removed: %v", err)
					case err == nil:
						db.Close()
						t.Fatalf("a failed creation's file opened as a store (cut at %d)", at)
					default:
						t.Fatalf("the reboot's open (cut at %d): %v", at, err)
					}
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
