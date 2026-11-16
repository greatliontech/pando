//go:build dst

package pando_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/simulation"
	"time"

	"github.com/greatliontech/pando"
)

// TestDSTExploreGroupCommitSnapshotAndCloseRace uses systematic DPOR schedule
// exploration (simulation.ExploreTest) to interleave concurrent multi-tree
// Update, UpdateScoped, lock-free Snapshot pin/revalidation, and Close,
// verifying zero torn views, clean ErrClosed boundaries, and intact
// post-Close reopen.
func TestDSTExploreGroupCommitSnapshotAndCloseRace(t *testing.T) {
	simulation.ExploreTest(t, 11, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 64,
	}, func() error {
		var runErr error
		simulation.Host("db", func() {
			db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 25, Anchored: true}, func(tx *pando.Tx) error {
				for _, name := range []string{"t0", "t1", "s"} {
					tr, err := tx.CreateTree(name, pando.TreeConfig{})
					if err != nil {
						return err
					}
					if name == "t0" || name == "t1" {
						if err := tr.Put([]byte("ep"), []byte("000")); err != nil {
							return err
						}
					}
				}
				return nil
			})
			if err != nil {
				runErr = err
				return
			}

			var epGen atomic.Int32
			var violOnce sync.Once
			recordViol := func(e error) {
				if e != nil && !errors.Is(e, pando.ErrClosed) {
					violOnce.Do(func() { runErr = e })
				}
			}

			var wg sync.WaitGroup
			// Concurrent multi-tree atomic writer.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 3; i++ {
					runtime.Gosched()
					err := db.Update(func(tx *pando.Tx) error {
						ep := fmt.Sprintf("%03d", epGen.Add(1))
						t0, err := tx.Tree("t0")
						if err != nil {
							return err
						}
						t1, err := tx.Tree("t1")
						if err != nil {
							return err
						}
						if err := t0.Put([]byte("ep"), []byte(ep)); err != nil {
							return err
						}
						return t1.Put([]byte("ep"), []byte(ep))
					})
					recordViol(err)
				}
			}()

			// Concurrent scoped writer.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 3; i++ {
					runtime.Gosched()
					err := db.UpdateScoped([]string{"s"}, func(tx *pando.Tx) error {
						tr, err := tx.Tree("s")
						if err != nil {
							return err
						}
						return tr.Put([]byte(fmt.Sprintf("k/%d", i)), []byte("v"))
					})
					recordViol(err)
				}
			}()

			// Concurrent Snapshot pin/revalidation + View reader.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 3; i++ {
					runtime.Gosched()
					sn, err := db.Snapshot()
					if err != nil {
						recordViol(err)
						return
					}
					verr := sn.View(func(tx *pando.Tx) error {
						t0, err := tx.Tree("t0")
						if err != nil {
							return err
						}
						t1, err := tx.Tree("t1")
						if err != nil {
							return err
						}
						v0, ok0, err := t0.Get([]byte("ep"))
						if err != nil || !ok0 {
							return fmt.Errorf("snap t0 ep missing: ok=%v err=%v", ok0, err)
						}
						v1, ok1, err := t1.Get([]byte("ep"))
						if err != nil || !ok1 {
							return fmt.Errorf("snap t1 ep missing: ok=%v err=%v", ok1, err)
						}
						if !bytes.Equal(v0, v1) {
							return fmt.Errorf("torn snapshot: t0=%q != t1=%q", v0, v1)
						}
						return nil
					})
					_ = sn.Close()
					if verr != nil {
						violOnce.Do(func() { runErr = verr })
						return
					}
				}
			}()

			// Concurrent Close racing active writers & readers after initial progress.
			wg.Add(1)
			go func() {
				defer wg.Done()
				runtime.Gosched()
				runtime.Gosched()
				if cerr := db.Close(); cerr != nil && !errors.Is(cerr, pando.ErrClosed) {
					violOnce.Do(func() { runErr = cerr })
				}
			}()

			wg.Wait()
			_ = db.Close()
			if runErr != nil {
				return
			}

			// Reopen must recover a consistent state where t0["ep"] == t1["ep"].
			rdb, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 25})
			if err != nil {
				runErr = fmt.Errorf("reopen after close race: %w", err)
				return
			}
			defer rdb.Close()
			runErr = rdb.View(func(tx *pando.Tx) error {
				t0, err := tx.Tree("t0")
				if err != nil {
					return err
				}
				t1, err := tx.Tree("t1")
				if err != nil {
					return err
				}
				v0, ok0, err := t0.Get([]byte("ep"))
				if err != nil || !ok0 {
					return fmt.Errorf("reopen t0 ok=%v err=%v", ok0, err)
				}
				v1, ok1, err := t1.Get([]byte("ep"))
				if err != nil || !ok1 {
					return fmt.Errorf("reopen t1 ok=%v err=%v", ok1, err)
				}
				if !bytes.Equal(v0, v1) {
					return fmt.Errorf("reopen torn ep: %q != %q", v0, v1)
				}
				return nil
			})
		})
		return runErr
	})
}

// TestDSTExploreMultiProcessCreateAndOpenRace explores multi-process OS races
// between two concurrent pando.Create calls and a racing pando.Open call on the
// same target path (REQ-core-create, REQ-core-single-open, REQ-core-corruption-verdict).
func TestDSTExploreMultiProcessCreateAndOpenRace(t *testing.T) {
	const raceDir = "/store"
	const racePath = "/store/db.pando"
	simulation.ExploreTest(t, 19, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 64,
	}, func() error {
		var winners atomic.Int32
		var violOnce sync.Once
		var runErr error
		recordViol := func(e error) {
			violOnce.Do(func() { runErr = e })
		}

		simulation.Host("db", func() {
			if err := os.MkdirAll(raceDir, 0o755); err != nil {
				recordViol(err)
				return
			}
			var wg sync.WaitGroup
			for ci := 0; ci < 2; ci++ {
				procName := fmt.Sprintf("creator-%d", ci)
				tag := fmt.Sprintf("winner-%d", ci)
				wg.Add(1)
				go func() {
					defer wg.Done()
					simulation.Process(procName, func() {
						db, err := pando.Create(racePath, pando.Options{MaxSize: 1 << 24}, func(tx *pando.Tx) error {
							tr, err := tx.CreateTree("meta", pando.TreeConfig{})
							if err != nil {
								return err
							}
							return tr.Put([]byte("who"), []byte(tag))
						})
						if err == nil {
							winners.Add(1)
							_ = db.Close()
							return
						}
						if !errors.Is(err, fs.ErrExist) {
							recordViol(fmt.Errorf("%s unexpected Create error: %w", procName, err))
						}
					})
				}()
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				simulation.Process("opener", func() {
					runtime.Gosched()
					db, err := pando.Open(racePath, pando.Options{MaxSize: 1 << 24})
					if err != nil {
						if errors.Is(err, pando.ErrCorrupt) {
							recordViol(fmt.Errorf("racing Open observed ErrCorrupt: %w", err))
						} else if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, pando.ErrLocked) {
							recordViol(fmt.Errorf("racing Open unexpected error: %w", err))
						}
						return
					}
					defer db.Close()
					if verr := db.View(func(tx *pando.Tx) error {
						tr, err := tx.Tree("meta")
						if err != nil {
							return err
						}
						v, ok, err := tr.Get([]byte("who"))
						if err != nil || !ok || len(v) == 0 {
							return fmt.Errorf("racing Open saw incomplete initializer state (%q, %v, %v)", v, ok, err)
						}
						return nil
					}); verr != nil {
						recordViol(verr)
					}
				})
			}()
			wg.Wait()

			if got := winners.Load(); got != 1 {
				recordViol(fmt.Errorf("concurrent Creates produced %d winners, want 1", got))
				return
			}
			// Final verification: store opens cleanly with 0 leaked temp files in /store.
			entries, err := os.ReadDir(raceDir)
			if err != nil {
				recordViol(err)
				return
			}
			for _, ent := range entries {
				if ent.Name() != "db.pando" {
					recordViol(fmt.Errorf("leftover temporary file after Create race: %s", ent.Name()))
					return
				}
			}
			db, err := pando.Open(racePath, pando.Options{MaxSize: 1 << 24})
			if err != nil {
				recordViol(fmt.Errorf("final Open: %w", err))
				return
			}
			_ = db.Close()
		})
		return runErr
	})
}

// TestDSTLenientDropLeakSweepAcrossCorruptCrash verifies REQ-reclaim-drop-lenient
// across real simulated corruption, pinned snapshots, and mid-flight power loss
// under both CrashTear policies: FlagLeakPending persists across an in-flight
// crash while a lagging Snapshot pin remains open, and SweepLeaked reclaims the
// stranded units after reboot.
func TestDSTLenientDropLeakSweepAcrossCorruptCrash(t *testing.T) {
	for _, seed := range []uint64{1, 5, 21} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var committed atomic.Int64
				var heldPin *pando.Snapshot
				simulation.Host("db", func() {
					db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 25}, func(tx *pando.Tx) error {
						h, err := tx.CreateTree("healthy", pando.TreeConfig{})
						if err != nil {
							return err
						}
						if err := h.Put([]byte("hk"), []byte("hv")); err != nil {
							return err
						}
						rot, err := tx.CreateTree("rotted", pando.TreeConfig{})
						if err != nil {
							return err
						}
						return rot.Put([]byte("big"), bytes.Repeat([]byte{'R'}, 16384))
					})
					if err != nil {
						t.Fatal(err)
					}
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}

					// Corrupt "rotted"'s root leaf page on disk so DropTreeLenient
					// skips its stranded 4-unit overflow run and sets FlagLeakPending.
					f, err := os.OpenFile(dstPath, os.O_RDWR, 0)
					if err != nil {
						t.Fatal(err)
					}
					st, err := f.Stat()
					if err != nil {
						t.Fatal(err)
					}
					raw := make([]byte, st.Size())
					if _, err := f.ReadAt(raw, 0); err != nil {
						t.Fatal(err)
					}
					corrupted := false
					for u := 2; u*4096 < len(raw); u++ {
						page := raw[u*4096 : (u+1)*4096]
						if page[0] == 0x01 && bytes.Contains(page, []byte("big")) {
							page[20] ^= 0xff
							if _, err := f.WriteAt(page, int64(u*4096)); err != nil {
								t.Fatal(err)
							}
							corrupted = true
							break
						}
					}
					if !corrupted {
						t.Fatal("failed to locate rotted root leaf")
					}
					if err := f.Sync(); err != nil {
						t.Fatal(err)
					}
					_ = f.Close()

					// Reopen, keep a Snapshot pin open across the crash (no Close),
					// execute DropTreeLenient("rotted"), then charge disk latency and
					// drive concurrent commits cut mid-flight by CrashHost!
					db2, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 25})
					if err != nil {
						t.Fatal(err)
					}
					heldPin, err = db2.Snapshot()
					if err != nil {
						t.Fatal(err)
					}

					var dropFaults int
					if err := db2.Update(func(tx *pando.Tx) error {
						rep, err := tx.DropTreeLenient("rotted")
						if err != nil {
							return err
						}
						dropFaults = len(rep.Faults)
						return nil
					}); err != nil {
						t.Fatalf("DropTreeLenient: %v", err)
					}
					if dropFaults == 0 {
						t.Fatal("expected DropTreeLenient to report corrupt root fault")
					}

					simulation.SlowDisk("db", dstDiskLatency)
					go func() {
						for step := int64(1); step <= 180; step++ {
							if err := db2.Update(func(tx *pando.Tx) error {
								h, err := tx.Tree("healthy")
								if err != nil {
									return err
								}
								return h.Put([]byte("epoch"), []byte(fmt.Sprintf("%d", step)))
							}); err != nil {
								return
							}
							committed.Store(step)
						}
					}()
				})

				time.Sleep(3*time.Millisecond + time.Duration(seed)*410*time.Microsecond)
				simulation.CrashHost("db")
				_ = heldPin
				got := committed.Load()
				if got < 1 || got >= 180 {
					t.Fatalf("crash cut at %d of 180, want mid-flight [1, 180)", got)
				}

				simulation.Host("db", func() {
					rdb, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 25})
					if err != nil {
						t.Fatalf("post-crash Open: %v", err)
					}
					defer rdb.Close()

					reclaimed, err := rdb.SweepLeaked()
					if err != nil {
						t.Fatalf("post-crash SweepLeaked: %v", err)
					}
					if reclaimed == 0 {
						t.Fatalf("expected post-crash SweepLeaked to reclaim stranded rotted units, got 0")
					}
					srep, err := rdb.Scrub()
					if err != nil || len(srep.Faults) != 0 {
						t.Fatalf("post-sweep Scrub: err=%v faults=%v", err, srep.Faults)
					}
					if err := rdb.View(func(tx *pando.Tx) error {
						h, err := tx.Tree("healthy")
						if err != nil {
							return err
						}
						v, ok, err := h.Get([]byte("hk"))
						if err != nil || !ok || string(v) != "hv" {
							return fmt.Errorf("healthy tree hk = (%q, %v, %v)", v, ok, err)
						}
						ev, eok, eerr := h.Get([]byte("epoch"))
						if eerr != nil || !eok {
							return fmt.Errorf("healthy tree epoch = (%q, %v, %v)", ev, eok, eerr)
						}
						var recovered int64
						if _, err := fmt.Sscanf(string(ev), "%d", &recovered); err != nil || recovered < got {
							return fmt.Errorf("recovered epoch %q < committed %d", ev, got)
						}
						_, err = tx.Tree("rotted")
						if !errors.Is(err, pando.ErrTreeNotFound) {
							return fmt.Errorf("rotted tree still present: %v", err)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				})
			})
		})
	}
}

// TestDSTBlockedPinTargetedTakeAndSidecarCascade drives >512 non-coalesced
// pin-blocked RPL entries under a live lagging Snapshot pin so rplBlockedBudget
// stops the FIFO chase and executes targetedTake (writing on-disk CONSUMED
// markers verified via ReusedUnits) alongside SidecarDepth=2 buffered branch
// cascades, cutting mid-flight under both CrashTear policies.
func TestDSTBlockedPinTargetedTakeAndSidecarCascade(t *testing.T) {
	for _, seed := range []uint64{1, 8, 34} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var committedEpoch atomic.Int64
				var heldPin *pando.Snapshot
				simulation.Host("db", func() {
					db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, func(tx *pando.Tx) error {
						if _, err := tx.CreateTree("pin_churn", pando.TreeConfig{}); err != nil {
							return err
						}
						if _, err := tx.CreateTree("multi", pando.TreeConfig{
							Leaf:         pando.LeafSegregated,
							Branch:       pando.BranchBuffered,
							BufferFence:  true,
							SidecarDepth: 2,
							NodeSizeExp:  1, // 8 KiB 2-unit node frames
						}); err != nil {
							return err
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}

					// Insert 1,080 2-unit overflow extents in "pin_churn", take a Snapshot
					// pin held open across the crash, and delete only the 540 EVEN keys:
					// the 540 live odd keys keep intervening unit runs occupied so
					// coalesceRetired cannot merge the deleted runs, producing >= 540
					// distinct pin-blocked RPL entries (> rplBlockedBudget = 512).
					if err := db.Update(func(tx *pando.Tx) error {
						tr, err := tx.Tree("pin_churn")
						if err != nil {
							return err
						}
						bigVal := bytes.Repeat([]byte{'P'}, 4200)
						for i := 0; i < 1080; i++ {
							if err := tr.Put([]byte(fmt.Sprintf("p/%04d", i)), bigVal); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}

					heldPin, err = db.Snapshot()
					if err != nil {
						t.Fatal(err)
					}

					if err := db.Update(func(tx *pando.Tx) error {
						tr, err := tx.Tree("pin_churn")
						if err != nil {
							return err
						}
						for i := 0; i < 1080; i += 2 {
							if _, err := tr.Delete([]byte(fmt.Sprintf("p/%04d", i))); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}

					// Create and retire born-after 2-unit runs behind the >=540 pin-blocked
					// entries, then verify ReusedUnits advances on the next multi-unit write
					// (proving pullFree hit rplBlockedBudget=512 and targetedTake emitted
					// on-disk CONSUMED markers!).
					if err := db.Update(func(tx *pando.Tx) error {
						m, err := tx.Tree("multi")
						if err != nil {
							return err
						}
						big := bytes.Repeat([]byte{'B'}, 4200)
						for j := 0; j < 24; j++ {
							if err := m.Put([]byte(fmt.Sprintf("born/%02d", j)), big); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if err := db.Update(func(tx *pando.Tx) error {
						m, err := tx.Tree("multi")
						if err != nil {
							return err
						}
						return m.DeleteRange([]byte("born/"), []byte("born~"))
					}); err != nil {
						t.Fatal(err)
					}
					reusedBefore := db.Stats().ReusedUnits
					if err := db.Update(func(tx *pando.Tx) error {
						m, err := tx.Tree("multi")
						if err != nil {
							return err
						}
						big := bytes.Repeat([]byte{'C'}, 4200)
						for j := 0; j < 8; j++ {
							if err := m.Put([]byte(fmt.Sprintf("take/%02d", j)), big); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if reusedAfter := db.Stats().ReusedUnits; reusedAfter <= reusedBefore {
						t.Fatalf("expected targetedTake behind >512 pin-blocked entries to advance ReusedUnits (before=%d, after=%d)", reusedBefore, reusedAfter)
					}

					// Now charge disk latency and drive concurrent SidecarDepth=2 cascades +
					// targetedTake allocations cut mid-flight by CrashHost while heldPin stays live!
					simulation.SlowDisk("db", dstDiskLatency)
					go func() {
						for step := int64(1); step <= 140; step++ {
							if err := db.Update(func(tx *pando.Tx) error {
								m, err := tx.Tree("multi")
								if err != nil {
									return err
								}
								for j := 0; j < 20; j++ {
									k := []byte(fmt.Sprintf("m/%02d/%03d", step%4, j))
									v := bytes.Repeat([]byte{byte(step + int64(j))}, 96)
									if simulation.Sometimes("targeted.big-val", 0.15) {
										v = bytes.Repeat([]byte{byte(step)}, 8500)
									}
									if err := m.Put(k, v); err != nil {
										return err
									}
								}
								return m.Put([]byte("epoch"), []byte(fmt.Sprintf("%d", step)))
							}); err != nil {
								return
							}
							committedEpoch.Store(step)
						}
					}()
				})

				time.Sleep(4*time.Millisecond + time.Duration(seed)*370*time.Microsecond)
				simulation.CrashHost("db")
				_ = heldPin
				got := committedEpoch.Load()
				if got < 1 || got >= 140 {
					t.Fatalf("crash cut at %d of 140, want mid-flight [1, 140)", got)
				}

				simulation.Host("db", func() {
					rdb, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					if err != nil {
						t.Fatalf("post-crash Open: %v", err)
					}
					defer rdb.Close()
					if q := rdb.Stats().Quarantined; q != 0 {
						t.Fatalf("post-crash Quarantined = %d, want 0", q)
					}
					srep, err := rdb.Scrub()
					if err != nil || len(srep.Faults) != 0 {
						t.Fatalf("post-crash Scrub: err=%v faults=%v", err, srep.Faults)
					}
					if err := rdb.View(func(tx *pando.Tx) error {
						m, err := tx.Tree("multi")
						if err != nil {
							return err
						}
						v, ok, err := m.Get([]byte("epoch"))
						if err != nil || !ok {
							return fmt.Errorf("epoch = (%q, %v, %v)", v, ok, err)
						}
						var recovered int64
						if _, err := fmt.Sscanf(string(v), "%d", &recovered); err != nil || recovered < got {
							return fmt.Errorf("recovered epoch %q < committed %d", v, got)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				})
			})
		})
	}
}
