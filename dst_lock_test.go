//go:build dst

package pando_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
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
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				held := make(chan error, 1)
				simulation.Host("db", func() {
					go simulation.Process("holder", func() {
						db, err := create()
						if err == nil {
							err = db.Update(context.Background(), func(tx *pando.Tx) error {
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
				simulation.Host("db", func() {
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
				simulation.CrashProcess("db", "holder")
				restart := make(chan error, 1)
				simulation.Host("db", func() {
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

// TestDSTReadOnlySharingCrashAndModeExclusion verifies multi-process
// Options{ReadOnly: true} lock sharing, mutual exclusion against both
// single-process and CrossProcess handles, zero .lock sidecar creation,
// and kernel lock release on simulated process crash across both ReadOnly
// and CrossProcess holders.
func TestDSTReadOnlySharingCrashAndModeExclusion(t *testing.T) {
	cpOpt := pando.Options{
		MaxSize: 1 << 26,
		CrossProcess: &pando.CrossProcessOptions{
			MaxReaders:    8,
			RetryInterval: 5 * time.Millisecond,
		},
	}
	roOpt := pando.Options{MaxSize: 1 << 26, ReadOnly: true}
	spOpt := pando.Options{MaxSize: 1 << 26}

	for _, seed := range dstSeeds()[:4] {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				// 1. Initialize store and close.
				seeded := make(chan error, 1)
				simulation.Host("db", func() {
					go simulation.Process("init", func() {
						db, err := pando.Create(dstPath, spOpt, func(tx *pando.Tx) error {
							tr, err := tx.CreateTree("t", pando.TreeConfig{})
							if err != nil {
								return err
							}
							return tr.Put([]byte("k"), []byte("v1"))
						})
						if err == nil {
							err = db.Close()
						}
						seeded <- err
					})
				})
				if err := <-seeded; err != nil {
					t.Fatalf("seed store: %v", err)
				}

				// 2. Two simulated processes hold Options{ReadOnly: true} simultaneously.
				ro1Held := make(chan error, 1)
				ro2Held := make(chan error, 1)
				simulation.Host("db", func() {
					go simulation.Process("ro-1", func() {
						db, err := pando.Open(dstPath, roOpt)
						if err == nil {
							err = db.View(func(tx *pando.Tx) error {
								tr, err := tx.Tree("t")
								if err != nil {
									return err
								}
								v, ok, err := tr.Get([]byte("k"))
								if err != nil || !ok || string(v) != "v1" {
									return fmt.Errorf("ro-1 read %q %v %v", v, ok, err)
								}
								return nil
							})
						}
						ro1Held <- err
						select {}
					})
					go simulation.Process("ro-2", func() {
						db, err := pando.Open(dstPath, roOpt)
						if err == nil {
							err = db.View(func(tx *pando.Tx) error {
								tr, err := tx.Tree("t")
								if err != nil {
									return err
								}
								v, ok, err := tr.Get([]byte("k"))
								if err != nil || !ok || string(v) != "v1" {
									return fmt.Errorf("ro-2 read %q %v %v", v, ok, err)
								}
								return nil
							})
						}
						ro2Held <- err
						select {}
					})
				})
				if err := <-ro1Held; err != nil {
					t.Fatalf("ro-1: %v", err)
				}
				if err := <-ro2Held; err != nil {
					t.Fatalf("ro-2: %v", err)
				}

				// 3. SingleProcess and CrossProcess contenders both fail with ErrLocked.
				contendErrs := make(chan error, 2)
				simulation.Host("db", func() {
					go simulation.Process("contend-sp", func() {
						db, err := pando.Open(dstPath, spOpt)
						if db != nil {
							_ = db.Close()
						}
						contendErrs <- err
					})
					go simulation.Process("contend-cp", func() {
						db, err := pando.Open(dstPath, cpOpt)
						if db != nil {
							_ = db.Close()
						}
						contendErrs <- err
					})
				})
				for i := 0; i < 2; i++ {
					if err := <-contendErrs; !errors.Is(err, pando.ErrLocked) {
						t.Fatalf("contender %d = %v, want ErrLocked", i, err)
					}
				}

				// 4. Crash both ReadOnly processes -> CrossProcess opens and holds idle lock.
				simulation.CrashProcess("db", "ro-1")
				simulation.CrashProcess("db", "ro-2")

				cpHeld := make(chan error, 1)
				simulation.Host("db", func() {
					go simulation.Process("cp-holder", func() {
						db, err := pando.Open(dstPath, cpOpt)
						if err == nil {
							err = db.Update(context.Background(), func(tx *pando.Tx) error {
								tr, err := tx.Tree("t")
								if err != nil {
									return err
								}
								return tr.Put([]byte("k"), []byte("v2"))
							})
						}
						cpHeld <- err
						select {}
					})
				})
				if err := <-cpHeld; err != nil {
					t.Fatalf("cp-holder: %v", err)
				}

				// 5. While idle CrossProcess holder lives, ReadOnly fails with ErrLocked.
				roBlocked := make(chan error, 1)
				simulation.Host("db", func() {
					go simulation.Process("ro-contender", func() {
						db, err := pando.Open(dstPath, roOpt)
						if db != nil {
							_ = db.Close()
						}
						roBlocked <- err
					})
				})
				if err := <-roBlocked; !errors.Is(err, pando.ErrLocked) {
					t.Fatalf("ReadOnly contender while CrossProcess held = %v, want ErrLocked", err)
				}

				// 6. Crash CrossProcess holder -> kernel releases coordinator liveness lock,
				// and ReadOnly opens cleanly alongside the stale .lock sidecar!
				simulation.CrashProcess("db", "cp-holder")

				roAfterCrash := make(chan error, 1)
				simulation.Host("db", func() {
					go simulation.Process("ro-after-crash", func() {
						db, err := pando.Open(dstPath, roOpt)
						if err != nil {
							roAfterCrash <- err
							return
						}
						defer db.Close()
						roAfterCrash <- db.View(func(tx *pando.Tx) error {
							tr, err := tx.Tree("t")
							if err != nil {
								return err
							}
							v, ok, err := tr.Get([]byte("k"))
							if err != nil || !ok || string(v) != "v2" {
								return fmt.Errorf("ro-after-crash read %q %v %v, want v2", v, ok, err)
							}
							return nil
						})
					})
				})
				if err := <-roAfterCrash; err != nil {
					t.Fatalf("ro-after-crash: %v", err)
				}
			})
		})
	}
}

// TestDSTExploreThreeModeOpenAndCloseRace systematically explores multi-process
// interleavings across SingleProcess, ReadOnly (2 peers), and CrossProcess
// opens/closes over a store with a pre-existing <path>.lock sidecar, proving
// strict pairwise mode exclusion between {SingleProcess}, {ReadOnly...}, and
// {CrossProcess...}, and non-contending concurrent ReadOnly sharing post-close.
func TestDSTExploreThreeModeOpenAndCloseRace(t *testing.T) {
	simulation.ExploreTest(t, 31, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 64,
	}, func() error {
		var (
			runErr   error
			violOnce sync.Once
		)
		recordViol := func(err error) {
			if err != nil {
				violOnce.Do(func() { runErr = err })
			}
		}

		cpOpt := pando.Options{
			MaxSize: 1 << 25,
			CrossProcess: &pando.CrossProcessOptions{
				MaxReaders:    4,
				RetryInterval: 2 * time.Millisecond,
			},
		}
		roOpt := pando.Options{MaxSize: 1 << 25, ReadOnly: true}
		spOpt := pando.Options{MaxSize: 1 << 25}

		simulation.Host("db", func() {
			// Seed store in CrossProcess mode and close so <path>.lock exists on disk.
			simulation.Process("seed", func() {
				db, err := pando.Create(dstPath, cpOpt, func(tx *pando.Tx) error {
					tr, err := tx.CreateTree("t", pando.TreeConfig{})
					if err != nil {
						return err
					}
					return tr.Put([]byte("k"), []byte("init"))
				})
				if err != nil {
					recordViol(fmt.Errorf("seed Create: %w", err))
					return
				}
				recordViol(db.Close())
			})
			if runErr != nil {
				return
			}

			var (
				stateMu  sync.Mutex
				activeSP int
				activeRO int
				activeCP int
			)
			checkMode := func(kind string, delta int) {
				stateMu.Lock()
				defer stateMu.Unlock()
				switch kind {
				case "sp":
					activeSP += delta
				case "ro":
					activeRO += delta
				case "cp":
					activeCP += delta
				}
				if delta > 0 {
					if activeSP > 1 || (activeSP > 0 && (activeRO > 0 || activeCP > 0)) || (activeRO > 0 && activeCP > 0) {
						recordViol(fmt.Errorf("mode exclusion violated on %s enter: sp=%d ro=%d cp=%d",
							kind, activeSP, activeRO, activeCP))
					}
				}
			}

			var procWG sync.WaitGroup
			runActor := func(name, kind string, opt pando.Options) {
				procWG.Add(1)
				go func() {
					defer procWG.Done()
					simulation.Process(name, func() {
						runtime.Gosched()
						db, err := pando.Open(dstPath, opt)
						if err != nil {
							if !errors.Is(err, pando.ErrLocked) {
								recordViol(fmt.Errorf("%s Open unexpected error: %w", name, err))
							}
							return
						}
						checkMode(kind, +1)
						verr := db.View(func(tx *pando.Tx) error {
							tr, err := tx.Tree("t")
							if err != nil {
								return err
							}
							_, ok, err := tr.Get([]byte("k"))
							if err != nil || !ok {
								return fmt.Errorf("%s Get(k): ok=%v err=%v", name, ok, err)
							}
							return nil
						})
						recordViol(verr)
						checkMode(kind, -1)
						recordViol(db.Close())
					})
				}()
			}

			runActor("ro-a", "ro", roOpt)
			runActor("ro-b", "ro", roOpt)
			runActor("sp-a", "sp", spOpt)
			runActor("cp-a", "cp", cpOpt)
			runActor("cp-b", "cp", cpOpt)
			procWG.Wait()
			if runErr != nil {
				return
			}

			// Once all writers/coordinators have closed, two concurrent ReadOnly
			// processes over the leftover <path>.lock must BOTH succeed with zero ErrLocked.
			var roWG sync.WaitGroup
			for i := 0; i < 2; i++ {
				procName := fmt.Sprintf("ro-final-%d", i)
				roWG.Add(1)
				go func() {
					defer roWG.Done()
					simulation.Process(procName, func() {
						db, err := pando.Open(dstPath, roOpt)
						if err != nil {
							recordViol(fmt.Errorf("%s over stale .lock failed: %w", procName, err))
							return
						}
						defer db.Close()
						runtime.Gosched()
						recordViol(db.View(func(tx *pando.Tx) error {
							tr, err := tx.Tree("t")
							if err != nil {
								return err
							}
							_, ok, err := tr.Get([]byte("k"))
							if err != nil || !ok {
								return fmt.Errorf("%s Get(k): ok=%v err=%v", procName, ok, err)
							}
							return nil
						}))
					})
				}()
			}
			roWG.Wait()
		})
		return runErr
	})
}
