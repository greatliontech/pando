//go:build dst

package pando_test

import (
	"bytes"
	"context"
	"encoding/binary"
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
		var viol dstViol
		simulation.Host("db", func() {
			db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 25, Anchored: true}, func(tx *pando.Tx) error {
				return dstInitAtomicPair(tx, "s")
			})
			if err != nil {
				viol.record(err)
				return
			}

			var epGen atomic.Int32

			var wg sync.WaitGroup
			// Concurrent multi-tree atomic writer.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 3; i++ {
					runtime.Gosched()
					viol.recordIgnoreClosed(db.Update(context.Background(), func(tx *pando.Tx) error {
						return dstPutAtomicPair(tx, &epGen)
					}))
				}
			}()

			// Concurrent scoped writer.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 3; i++ {
					runtime.Gosched()
					viol.recordIgnoreClosed(db.UpdateScoped(context.Background(), []string{"s"}, func(tx *pando.Tx) error {
						tr, err := tx.Tree("s")
						if err != nil {
							return err
						}
						return tr.Put([]byte(fmt.Sprintf("k/%d", i)), []byte("v"))
					}))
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
						viol.recordIgnoreClosed(err)
						return
					}
					verr := sn.View(func(tx *pando.Tx) error {
						_, err := dstReadAtomicPair(tx, "snap")
						return err
					})
					_ = sn.Close()
					if verr != nil {
						viol.record(verr)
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
				viol.recordIgnoreClosed(db.Close())
			}()

			wg.Wait()
			_ = db.Close()
			if viol.err != nil {
				return
			}

			// Reopen must recover a consistent state where t0["ep"] == t1["ep"].
			rdb, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 25})
			if err != nil {
				viol.record(fmt.Errorf("reopen after close race: %w", err))
				return
			}
			defer rdb.Close()
			viol.record(rdb.View(func(tx *pando.Tx) error {
				_, err := dstReadAtomicPair(tx, "reopen")
				return err
			}))
		})
		return viol.err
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
					if err := db2.Update(context.Background(), func(tx *pando.Tx) error {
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
							if err := db2.Update(context.Background(), func(tx *pando.Tx) error {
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

					reclaimed, err := rdb.SweepLeaked(context.Background())
					if err != nil {
						t.Fatalf("post-crash SweepLeaked: %v", err)
					}
					if reclaimed == 0 {
						t.Fatalf("expected post-crash SweepLeaked to reclaim stranded rotted units, got 0")
					}
					srep, err := rdb.Scrub(context.Background())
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
							NodeSize:     pando.Node8KiB, // 8 KiB 2-unit node frames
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
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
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

					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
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
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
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
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						m, err := tx.Tree("multi")
						if err != nil {
							return err
						}
						return m.DeleteRange([]byte("born/"), []byte("born~"))
					}); err != nil {
						t.Fatal(err)
					}
					reusedBefore := db.Stats().ReusedUnits
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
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
							if err := db.Update(context.Background(), func(tx *pando.Tx) error {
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
					srep, err := rdb.Scrub(context.Background())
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

// TestDSTEncryptedCrashTearAndMaintenance drives encrypted stores (multi-unit
// 16 KiB nodes, overflow runs, BranchBuffered sidecars, held snapshots, and
// CloneTo) through simulated host crashes with mid-frame 4 KiB block tears.
func TestDSTEncryptedCrashTearAndMaintenance(t *testing.T) {
	key := bytes.Repeat([]byte{0x73}, 32)
	wrongKey := bytes.Repeat([]byte{0x74}, 32)
	for _, seed := range []uint64{1, 8, 34} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var committedEpoch atomic.Int64
				var heldPin *pando.Snapshot

				simulation.Host("db", func() {
					db, err := pando.Create(dstPath, pando.Options{
						MaxSize:       1 << 26,
						EncryptionKey: key,
					}, func(tx *pando.Tx) error {
						if _, err := tx.CreateTree("rows", pando.TreeConfig{
							NodeSize:    pando.Node16KiB, // 16 KiB (4 units) so 4 KiB block tears split frames!
							SuffixWidth: 8,
							Leaf:        pando.LeafSegregated,
							Branch:      pando.BranchSegregated,
						}); err != nil {
							return err
						}
						_, err := tx.CreateTree("idx", pando.TreeConfig{
							NodeSize:     pando.Node8KiB, // 8 KiB (2 units)
							Leaf:         pando.LeafInterleaved,
							Branch:       pando.BranchBuffered,
							BufferFence:  true,
							SidecarDepth: 2,
						})
						return err
					})
					if err != nil {
						t.Fatal(err)
					}

					// Seed initial committed state and hold a live Snapshot across the crash.
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						rows, err := tx.Tree("rows")
						if err != nil {
							return err
						}
						for i := 0; i < 60; i++ {
							k := []byte(fmt.Sprintf("row/%04d\x00\x00\x00\x00\x00\x00\x00\x01", i))
							if err := rows.Put(k, bytes.Repeat([]byte{'S'}, 300)); err != nil {
								return err
							}
						}
						return rows.Put([]byte("epoch___\x00\x00\x00\x00\x00\x00\x00\x00"), []byte("0"))
					}); err != nil {
						t.Fatal(err)
					}
					heldPin, err = db.Snapshot()
					if err != nil {
						t.Fatal(err)
					}

					simulation.SlowDisk("db", dstDiskLatency)
					go func() {
						for step := int64(1); step <= 100; step++ {
							if err := db.Update(context.Background(), func(tx *pando.Tx) error {
								rows, err := tx.Tree("rows")
								if err != nil {
									return err
								}
								idx, err := tx.Tree("idx")
								if err != nil {
									return err
								}
								for j := 0; j < 12; j++ {
									var sfx [8]byte
									binary.BigEndian.PutUint64(sfx[:], ^uint64(step))
									rk := append([]byte(fmt.Sprintf("row/%04d", (int(step)*7+j)%80)), sfx[:]...)
									val := bytes.Repeat([]byte{byte(step + int64(j))}, 180)
									if simulation.Sometimes("enc.overflow", 0.15) {
										val = bytes.Repeat([]byte{byte(step)}, 6200)
									}
									if err := rows.Put(rk, val); err != nil {
										return err
									}
									ik := []byte(fmt.Sprintf("idx/%02d/%04d", step%5, j))
									if err := idx.Put(ik, []byte("CANARY-SECRET-DST-INDEX")); err != nil {
										return err
									}
								}
								return rows.Put([]byte("epoch___\x00\x00\x00\x00\x00\x00\x00\x00"), []byte(fmt.Sprintf("%d", step)))
							}); err != nil {
								return
							}
							committedEpoch.Store(step)
						}
					}()
				})

				time.Sleep(4*time.Millisecond + time.Duration(seed)*410*time.Microsecond)
				simulation.CrashHost("db")
				_ = heldPin
				got := committedEpoch.Load()
				if got < 1 || got >= 100 {
					t.Fatalf("crash cut at %d of 100, want mid-flight [1, 100)", got)
				}

				simulation.Host("db", func() {
					rawBytes, err := os.ReadFile(dstPath)
					if err != nil {
						t.Fatal(err)
					}
					if bytes.Contains(rawBytes, []byte("CANARY-SECRET-DST-INDEX")) {
						t.Fatal("plaintext canary leaked into crashed store file")
					}
					// Missing or wrong key must fail with ErrInvalidKey, never ErrCorrupt!
					if _, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26}); !errors.Is(err, pando.ErrInvalidKey) || errors.Is(err, pando.ErrCorrupt) {
						t.Fatalf("post-crash Open without key = %v, want ErrInvalidKey", err)
					}
					if _, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26, EncryptionKey: wrongKey}); !errors.Is(err, pando.ErrInvalidKey) || errors.Is(err, pando.ErrCorrupt) {
						t.Fatalf("post-crash Open with wrong key = %v, want ErrInvalidKey", err)
					}

					rdb, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26, EncryptionKey: key})
					if err != nil {
						t.Fatalf("post-crash encrypted Open: %v", err)
					}
					defer rdb.Close()

					srep, err := rdb.Scrub(context.Background())
					if err != nil || len(srep.Faults) != 0 {
						t.Fatalf("post-crash Scrub: err=%v faults=%v", err, srep.Faults)
					}
					if _, err := rdb.SweepLeaked(context.Background()); err != nil {
						t.Fatalf("post-crash SweepLeaked: %v", err)
					}
					if err := rdb.View(func(tx *pando.Tx) error {
						rows, err := tx.Tree("rows")
						if err != nil {
							return err
						}
						v, ok, err := rows.Get([]byte("epoch___\x00\x00\x00\x00\x00\x00\x00\x00"))
						if err != nil || !ok {
							return fmt.Errorf("epoch = (%q, %v, %v)", v, ok, err)
						}
						var recovered int64
						if _, err := fmt.Sscanf(string(v), "%d", &recovered); err != nil || recovered != got {
							return fmt.Errorf("every-commit recovered epoch %q != committed %d", v, got)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}

					sn, err := rdb.Snapshot()
					if err != nil {
						t.Fatal(err)
					}
					defer sn.Close()
					clonePath := dstPath + ".clone"
					if err := sn.CloneTo(context.Background(), clonePath); err != nil {
						t.Fatalf("CloneTo: %v", err)
					}
					cdb, err := pando.Open(clonePath, pando.Options{MaxSize: 1 << 26, EncryptionKey: key})
					if err != nil {
						t.Fatalf("Open cloned encrypted store: %v", err)
					}
					defer cdb.Close()
					crep, err := cdb.Scrub(context.Background())
					if err != nil || len(crep.Faults) != 0 {
						t.Fatalf("cloned Scrub: err=%v faults=%v", err, crep.Faults)
					}
				})
			})
		})
	}
}

// TestDSTExploreStripedGateNestedViewAndClose systematically explores schedules
// where a nested db.View(func { db.View(...) }) races concurrent db.Snapshot(),
// db.Update(...), and db.Close(), proving stripedCloseGate never deadlocks on
// re-entrant View even when Close sets shutting between outer and inner enter.
func TestDSTExploreStripedGateNestedViewAndClose(t *testing.T) {
	simulation.ExploreTest(t, 23, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 64,
	}, func() error {
		var runErr error
		var violOnce sync.Once
		recordViol := func(e error) {
			if e != nil && !errors.Is(e, pando.ErrClosed) {
				violOnce.Do(func() { runErr = e })
			}
		}

		simulation.Host("db", func() {
			db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 24, Anchored: true}, func(tx *pando.Tx) error {
				tr, err := tx.CreateTree("t", pando.TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("v0"))
			})
			if err != nil {
				runErr = err
				return
			}

			var wg sync.WaitGroup
			// Nested View reader (outer View -> Gosched -> inner View).
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := db.View(func(outer *pando.Tx) error {
					runtime.Gosched()
					innerErr := db.View(func(inner *pando.Tx) error {
						tr, err := inner.Tree("t")
						if err != nil {
							return err
						}
						_, ok, err := tr.Get([]byte("k"))
						if err != nil || !ok {
							return fmt.Errorf("inner Get=(%v, %v)", ok, err)
						}
						return nil
					})
					if innerErr != nil && !errors.Is(innerErr, pando.ErrClosed) {
						return innerErr
					}
					tr, err := outer.Tree("t")
					if err != nil {
						return err
					}
					_, ok, err := tr.Get([]byte("k"))
					if err != nil || !ok {
						return fmt.Errorf("outer Get=(%v, %v)", ok, err)
					}
					return nil
				})
				recordViol(err)
			}()

			// Concurrent writer + Snapshot + Close.
			wg.Add(1)
			go func() {
				defer wg.Done()
				runtime.Gosched()
				recordViol(db.Update(context.Background(), func(tx *pando.Tx) error {
					tr, err := tx.Tree("t")
					if err != nil {
						return err
					}
					return tr.Put([]byte("k"), []byte("v1"))
				}))
			}()

			wg.Add(1)
			go func() {
				defer wg.Done()
				runtime.Gosched()
				if sn, err := db.Snapshot(); err == nil {
					runtime.Gosched()
					_ = sn.Close()
				} else {
					recordViol(err)
				}
			}()

			wg.Add(1)
			go func() {
				defer wg.Done()
				runtime.Gosched()
				if cerr := db.Close(); cerr != nil && !errors.Is(cerr, pando.ErrClosed) {
					violOnce.Do(func() { runErr = cerr })
				}
			}()

			wg.Wait()
			_ = db.Close()
		})
		return runErr
	})
}

// TestDSTEncryptedAnchoredFaultsAndBackgroundMaint exercises an XAES-256-GCM
// encrypted store in Anchored sync mode with the background Maintenance loop
// active, combining LimitDisk (ErrNoSpace), UpdateScoped, mid-circuit DefragStep,
// explicit Checkpoint, FailWriteback fault + same-boot reopen, and CrashHost.
func TestDSTEncryptedAnchoredFaultsAndBackgroundMaint(t *testing.T) {
	key := bytes.Repeat([]byte{0x9b}, 32)
	for _, seed := range []uint64{1, 13, 29} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var checkpointedEpoch int64
				simulation.Host("db", func() {
					opt := pando.Options{
						MaxSize:       1 << 26,
						Anchored:      true,
						EncryptionKey: key,
						Maintenance: &pando.MaintenanceOptions{
							Interval:      2 * time.Millisecond,
							CompactBudget: 16,
							ScrubEvery:    4,
						},
					}
					db, err := pando.Create(dstPath, opt, func(tx *pando.Tx) error {
						for _, name := range []string{"a", "b"} {
							if _, err := tx.CreateTree(name, pando.TreeConfig{
								Leaf:         pando.LeafSegregated,
								Branch:       pando.BranchBuffered,
								BufferFence:  true,
								SidecarDepth: 1,
							}); err != nil {
								return err
							}
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}

					// Seed baseline + Checkpoint epoch 1.
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						ta, err := tx.Tree("a")
						if err != nil {
							return err
						}
						for i := 0; i < 40; i++ {
							if err := ta.Put([]byte(fmt.Sprintf("k/%03d", i)), bytes.Repeat([]byte{'A'}, 512)); err != nil {
								return err
							}
						}
						return ta.Put([]byte("ckpt"), []byte("1"))
					}); err != nil {
						t.Fatal(err)
					}
					if err := db.Checkpoint(context.Background()); err != nil {
						t.Fatal(err)
					}
					checkpointedEpoch = 1

					// Exercise tight LimitDisk ErrNoSpace abort without latching ErrFaulted.
					hw := db.Stats().FrontierUnits
					simulation.LimitDisk("db", int64(hw+1)*4096)
					limErr := db.Update(context.Background(), func(tx *pando.Tx) error {
						ta, err := tx.Tree("a")
						if err != nil {
							return err
						}
						for i := 0; i < 32; i++ {
							if err := ta.Put([]byte(fmt.Sprintf("big/%03d", i)), bytes.Repeat([]byte{'Z'}, 4500)); err != nil {
								return err
							}
						}
						return nil
					})
					simulation.UnlimitDisk("db")
					if !errors.Is(limErr, pando.ErrNoSpace) || errors.Is(limErr, pando.ErrFaulted) {
						t.Fatalf("LimitDisk Update = %v, want ErrNoSpace without ErrFaulted", limErr)
					}

					// Exercise FailWriteback on Checkpoint -> ErrFaulted -> Close + same-boot Open!
					if err := db.UpdateScoped(context.Background(), []string{"b"}, func(tx *pando.Tx) error {
						tb, err := tx.Tree("b")
						if err != nil {
							return err
						}
						return tb.Put([]byte("transient"), []byte("unanchored"))
					}); err != nil {
						t.Fatal(err)
					}
					simulation.FailWriteback("db")
					fErr := db.Checkpoint(context.Background())
					simulation.HealWriteback("db")
					if !errors.Is(fErr, pando.ErrFaulted) {
						t.Fatalf("Checkpoint under FailWriteback = %v, want ErrFaulted", fErr)
					}
					_ = db.Close()

					db, err = pando.Open(dstPath, opt)
					if err != nil {
						t.Fatalf("same-boot Open after failed anchored Checkpoint: %v", err)
					}

					// Advance to epoch 2 via disjoint UpdateScoped + DefragStep + Checkpoint,
					// then leave unanchored epoch 3 + background maintenance running across CrashHost!
					errs := make(chan error, 2)
					go func() {
						errs <- db.UpdateScoped(context.Background(), []string{"a"}, func(tx *pando.Tx) error {
							ta, err := tx.Tree("a")
							if err != nil {
								return err
							}
							if err := ta.DeleteRange([]byte("k/005"), []byte("k/025")); err != nil {
								return err
							}
							return ta.Put([]byte("ckpt"), []byte("2"))
						})
					}()
					go func() {
						errs <- db.UpdateScoped(context.Background(), []string{"b"}, func(tx *pando.Tx) error {
							tb, err := tx.Tree("b")
							if err != nil {
								return err
							}
							return tb.Put([]byte("b_anchored"), []byte("SECRET-ANCHORED-B"))
						})
					}()
					for range 2 {
						if err := <-errs; err != nil {
							t.Fatal(err)
						}
					}
					if _, err := db.DefragStep(context.Background(), 16); err != nil {
						t.Fatal(err)
					}
					if err := db.Checkpoint(context.Background()); err != nil {
						t.Fatal(err)
					}
					checkpointedEpoch = 2

					// Unanchored writes + active background Maintenance ticks cut by CrashHost!
					_ = db.Update(context.Background(), func(tx *pando.Tx) error {
						ta, err := tx.Tree("a")
						if err != nil {
							return err
						}
						return ta.Put([]byte("ckpt"), []byte("3"))
					})
					time.Sleep(6 * time.Millisecond)
				})

				simulation.CrashHost("db")

				simulation.Host("db", func() {
					rawBytes, err := os.ReadFile(dstPath)
					if err != nil {
						t.Fatal(err)
					}
					if bytes.Contains(rawBytes, []byte("SECRET-ANCHORED-B")) {
						t.Fatal("plaintext leaked onto crashed anchored encrypted store")
					}
					rdb, err := pando.Open(dstPath, pando.Options{
						MaxSize:       1 << 26,
						Anchored:      true,
						EncryptionKey: key,
					})
					if err != nil {
						t.Fatalf("post-crash Open: %v", err)
					}
					defer rdb.Close()
					rep, err := rdb.Scrub(context.Background())
					if err != nil || len(rep.Faults) != 0 {
						t.Fatalf("post-crash Scrub: err=%v faults=%v", err, rep.Faults)
					}
					if err := rdb.View(func(tx *pando.Tx) error {
						ta, err := tx.Tree("a")
						if err != nil {
							return err
						}
						v, ok, err := ta.Get([]byte("ckpt"))
						if err != nil || !ok {
							return fmt.Errorf("ckpt=(%q,%v,%v)", v, ok, err)
						}
						var got int64
						if _, err := fmt.Sscanf(string(v), "%d", &got); err != nil || got < checkpointedEpoch {
							return fmt.Errorf("recovered ckpt=%q < checkpointed %d", v, checkpointedEpoch)
						}
						tb, err := tx.Tree("b")
						if err != nil {
							return err
						}
						bv, bok, berr := tb.Get([]byte("b_anchored"))
						if berr != nil || !bok || string(bv) != "SECRET-ANCHORED-B" {
							return fmt.Errorf("b_anchored=(%q,%v,%v)", bv, bok, berr)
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

// TestDSTExploreSingleProcessWaitCommitAndCloseRace systematically explores
// single-process DB.WaitCommit (lazy waitCh CAS allocation, commit broadcast
// Swap(nil) + re-park across epochs, and Close broadcast) racing concurrent
// Update commits and DB.Close(), verifying zero hangs and valid (seq, nil) or
// (0, ErrClosed) outcomes.
func TestDSTExploreSingleProcessWaitCommitAndCloseRace(t *testing.T) {
	simulation.ExploreTest(t, 37, simulation.ExploreOptions{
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

		simulation.Host("db", func() {
			db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 25}, func(tx *pando.Tx) error {
				tr, err := tx.CreateTree("kv", pando.TreeConfig{})
				if err != nil {
					return err
				}
				return tr.Put([]byte("k"), []byte("0"))
			})
			if err != nil {
				recordViol(err)
				return
			}

			var wg sync.WaitGroup
			wg.Add(4)

			// Waiter 1: afterSeq=1 wakes on either the first Update or DB.Close().
			go func() {
				defer wg.Done()
				seq, werr := db.WaitCommit(context.Background(), 1)
				if werr == nil {
					if seq <= 1 {
						recordViol(fmt.Errorf("WaitCommit(1) returned seq=%d", seq))
					}
				} else if !errors.Is(werr, pando.ErrClosed) {
					recordViol(fmt.Errorf("WaitCommit(1): %w", werr))
				}
			}()

			// Waiter 2: afterSeq=999 wakes on Update broadcasts, re-allocates a fresh
			// waitCh, and must wake cleanly with (0, ErrClosed) when Close() runs.
			go func() {
				defer wg.Done()
				seq, werr := db.WaitCommit(context.Background(), 999)
				if !errors.Is(werr, pando.ErrClosed) || seq != 0 {
					recordViol(fmt.Errorf("WaitCommit(999) = (%d, %v), want (0, ErrClosed)", seq, werr))
				}
			}()

			// Writer: 2 sequential Update commits racing both waiters and Close().
			go func() {
				defer wg.Done()
				for i := 1; i <= 2; i++ {
					runtime.Gosched()
					uerr := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("kv")
						if err != nil {
							return err
						}
						return tr.Put([]byte("k"), []byte(fmt.Sprintf("%d", i)))
					})
					if uerr != nil && !errors.Is(uerr, pando.ErrClosed) {
						recordViol(fmt.Errorf("Update(%d): %w", i, uerr))
					}
				}
			}()

			// Closer: races active waitCh waiters and writer.
			go func() {
				defer wg.Done()
				runtime.Gosched()
				runtime.Gosched()
				if cerr := db.Close(); cerr != nil && !errors.Is(cerr, pando.ErrClosed) {
					recordViol(fmt.Errorf("Close: %w", cerr))
				}
			}()

			wg.Wait()
			_ = db.Close()
		})
		return runErr
	})
}

// TestDSTExploreUpdateContextCancelAndClose uses godst DPOR schedule
// exploration to interleave UpdateContext cancellation, uncanceled Update,
// and DB.Close(), verifying that every closure either commits durably (and
// never reports Canceled when committed) or returns Canceled / ErrClosed
// without executing or racing on pooled update structs.
func TestDSTExploreUpdateContextCancelAndClose(t *testing.T) {
	simulation.ExploreTest(t, 37, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 64,
	}, func() error {
		var runErr error
		var errMu sync.Mutex
		recordViol := func(err error) {
			errMu.Lock()
			if runErr == nil {
				runErr = err
			}
			errMu.Unlock()
		}

		simulation.Host("db", func() {
			opt := pando.Options{MaxSize: 1 << 24}
			pando.SetWriteQueueCapForTest(&opt, 1)
			db, err := pando.Create(dstPath, opt, func(tx *pando.Tx) error {
				_, err := tx.CreateTree("kv", pando.TreeConfig{})
				return err
			})
			if err != nil {
				recordViol(fmt.Errorf("Create: %w", err))
				return
			}

			var ctxRan atomic.Bool
			var ctxResult error
			ctx, cancel := context.WithCancel(context.Background())

			var wg sync.WaitGroup
			wg.Add(5)

			go func() {
				defer wg.Done()
				runtime.Gosched()
				ctxResult = db.Update(ctx, func(tx *pando.Tx) error {
					ctxRan.Store(true)
					tr, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					return tr.Put([]byte("c"), []byte("1"))
				})
			}()

			go func() {
				defer wg.Done()
				runtime.Gosched()
				cancel()
			}()

			for w := range 2 {
				go func() {
					defer wg.Done()
					runtime.Gosched()
					uerr := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("kv")
						if err != nil {
							return err
						}
						return tr.Put([]byte(fmt.Sprintf("u-%d", w)), []byte("1"))
					})
					if uerr != nil && !errors.Is(uerr, pando.ErrClosed) {
						recordViol(fmt.Errorf("Update(%d): %w", w, uerr))
					}
				}()
			}

			go func() {
				defer wg.Done()
				runtime.Gosched()
				runtime.Gosched()
				if cerr := db.Close(); cerr != nil && !errors.Is(cerr, pando.ErrClosed) {
					recordViol(fmt.Errorf("Close: %w", cerr))
				}
			}()

			wg.Wait()
			_ = db.Close()

			if ctxResult != nil && !errors.Is(ctxResult, context.Canceled) && !errors.Is(ctxResult, pando.ErrClosed) {
				recordViol(fmt.Errorf("UpdateContext = %v", ctxResult))
				return
			}
			if ctxRan.Load() && errors.Is(ctxResult, context.Canceled) {
				recordViol(fmt.Errorf("UpdateContext ran closure yet reported Canceled"))
				return
			}

			reopen, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 24, ReadOnly: true})
			if err != nil {
				recordViol(fmt.Errorf("reopen: %w", err))
				return
			}
			defer reopen.Close()
			if verr := reopen.View(func(tx *pando.Tx) error {
				tr, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				_, hasC, err := tr.Get([]byte("c"))
				if err != nil {
					return err
				}
				if (ctxResult == nil) != hasC {
					return fmt.Errorf("ctxResult=%v disagreed with durable presence hasC=%v", ctxResult, hasC)
				}
				return nil
			}); verr != nil {
				recordViol(verr)
			}
		})
		return runErr
	})
}

// TestDSTExploreGroupCommitCollapseRollbackAndReuse uses systematic DPOR schedule
// exploration (simulation.ExploreTest) to explore concurrent multi-closure
// group-commit schedules combining dropped-donor RPL reuse, unary root collapse,
// error/panic savepoint rollbacks, CompactStep/DefragStep, concurrent Snapshot
// readers, and reopen + Scrub verification.
func TestDSTExploreGroupCommitCollapseRollbackAndReuse(t *testing.T) {
	errIntentionalRollback := errors.New("intentional group-commit rollback")
	simulation.ExploreTest(t, 23, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 48,
	}, func() error {
		var viol dstViol
		simulation.Host("db", func() {
			db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 25, Anchored: true}, func(tx *pando.Tx) error {
				donor, err := tx.CreateTree("donor", pando.TreeConfig{})
				if err != nil {
					return err
				}
				for i := 0; i < 32; i++ {
					if err := donor.Put([]byte(fmt.Sprintf("d/%03d", i)), bytes.Repeat([]byte{'d'}, 180)); err != nil {
						return err
					}
				}
				ta, err := tx.CreateTree("a", pando.TreeConfig{})
				if err != nil {
					return err
				}
				tb, err := tx.CreateTree("b", pando.TreeConfig{
					Branch:       pando.BranchBuffered,
					BufferFence:  true,
					SidecarDepth: 1,
				})
				if err != nil {
					return err
				}
				for i := 0; i < 24; i++ {
					k := []byte(fmt.Sprintf("row/%03d", i))
					v := bytes.Repeat([]byte{byte('a' + i%26)}, 160)
					if err := ta.Put(k, v); err != nil {
						return err
					}
					if err := tb.Put(k, v); err != nil {
						return err
					}
				}
				if _, err := tx.CreateTree("scratch", pando.TreeConfig{}); err != nil {
					return err
				}
				pin, err := tx.CreateTree("z_pin", pando.TreeConfig{})
				if err != nil {
					return err
				}
				return pin.Put([]byte("pin"), []byte("1"))
			})
			if err != nil {
				viol.record(err)
				return
			}
			// Drop donor and Checkpoint so RPL holds eligible retired runs for FIFO reuse.
			if err := db.Update(context.Background(), func(tx *pando.Tx) error {
				return tx.DropTree("donor")
			}); err != nil {
				_ = db.Close()
				viol.record(err)
				return
			}
			if err := db.Checkpoint(context.Background()); err != nil {
				_ = db.Close()
				viol.record(err)
				return
			}

			var wg sync.WaitGroup

			// Writer 1: collapses "a" and "b" to 1 leaf via DeleteRange, probes Get hints
			// and write-tx Cursor, and re-populates using donor's RPL runs.
			wg.Add(1)
			go func() {
				defer wg.Done()
				runtime.Gosched()
				viol.record(db.Update(context.Background(), func(tx *pando.Tx) error {
					ta, err := tx.Tree("a")
					if err != nil {
						return err
					}
					if err := ta.DeleteRange([]byte("row/001"), nil); err != nil {
						return err
					}
					for i := 0; i < 2; i++ {
						if _, ok, gerr := ta.Get([]byte("row/000")); gerr != nil || !ok {
							return fmt.Errorf("ta Get(row/000) after collapse = (ok=%v, err=%v)", ok, gerr)
						}
					}
					c := ta.Cursor()
					if !c.First() {
						return fmt.Errorf("ta Cursor.First() = false: %v", c.Err())
					}
					if _, verr := c.Value(); verr != nil {
						return verr
					}
					tb, err := tx.Tree("b")
					if err != nil {
						return err
					}
					if err := tb.DeleteRange([]byte("row/001"), nil); err != nil {
						return err
					}
					for i := 0; i < 8; i++ {
						k := []byte(fmt.Sprintf("reused/%02d", i))
						v := bytes.Repeat([]byte{'R'}, 180)
						if err := ta.Put(k, v); err != nil {
							return err
						}
						if err := tb.Put(k, v); err != nil {
							return err
						}
					}
					return nil
				}))
			}()

			// Writer 2: co-batches error and panic savepoint rollbacks (including DropTreeLenient rollback!).
			wg.Add(1)
			go func() {
				defer wg.Done()
				for round := 0; round < 2; round++ {
					runtime.Gosched()
					if round == 0 {
						uerr := db.Update(context.Background(), func(tx *pando.Tx) error {
							if _, err := tx.DropTreeLenient("scratch"); err != nil {
								return err
							}
							ta, err := tx.Tree("a")
							if err != nil {
								return err
							}
							if err := ta.Put([]byte("leaked/err"), []byte("no")); err != nil {
								return err
							}
							return errIntentionalRollback
						})
						if !errors.Is(uerr, errIntentionalRollback) {
							viol.record(fmt.Errorf("round 0 rollback err = %v", uerr))
							return
						}
					} else {
						func() {
							defer func() {
								if r := recover(); r == nil {
									viol.record(fmt.Errorf("expected panic propagation"))
								}
							}()
							_ = db.Update(context.Background(), func(tx *pando.Tx) error {
								tb, err := tx.Tree("b")
								if err != nil {
									return err
								}
								_ = tb.Put([]byte("leaked/panic"), []byte("no"))
								panic("intentional panic rollback")
							})
						}()
					}
				}
			}()

			// Writer 3: online CompactStep + DefragStep + Checkpoint.
			wg.Add(1)
			go func() {
				defer wg.Done()
				runtime.Gosched()
				if _, err := db.CompactStep(context.Background(), 6); err != nil {
					viol.record(fmt.Errorf("CompactStep: %w", err))
					return
				}
				if _, err := db.DefragStep(context.Background(), 6); err != nil {
					viol.record(fmt.Errorf("DefragStep: %w", err))
					return
				}
				viol.record(db.Checkpoint(context.Background()))
			}()

			// Concurrent Snapshot reader verifying zero leaked rollback keys and valid values.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 2; i++ {
					runtime.Gosched()
					sn, err := db.Snapshot()
					if err != nil {
						viol.record(err)
						return
					}
					verr := sn.View(func(tx *pando.Tx) error {
						for _, tn := range []string{"a", "b"} {
							tr, err := tx.Tree(tn)
							if err != nil {
								return err
							}
							if _, ok, err := tr.Get([]byte("leaked/err")); err != nil || ok {
								return fmt.Errorf("%s leaked/err=(%v, %v)", tn, ok, err)
							}
							if _, ok, err := tr.Get([]byte("leaked/panic")); err != nil || ok {
								return fmt.Errorf("%s leaked/panic=(%v, %v)", tn, ok, err)
							}
							if _, ok, err := tr.Get([]byte("row/000")); err != nil || !ok {
								return fmt.Errorf("%s missing row/000=(%v, %v)", tn, ok, err)
							}
						}
						// "scratch" must never disappear (its lenient drop rolled back).
						if _, err := tx.Tree("scratch"); err != nil {
							return fmt.Errorf("scratch missing: %w", err)
						}
						return nil
					})
					_ = sn.Close()
					if verr != nil {
						viol.record(verr)
						return
					}
				}
			}()

			wg.Wait()
			if viol.err != nil {
				_ = db.Close()
				return
			}
			rep, serr := db.Scrub(context.Background())
			if serr != nil || len(rep.Faults) != 0 {
				_ = db.Close()
				viol.record(fmt.Errorf("live Scrub err=%v faults=%v", serr, rep.Faults))
				return
			}
			if err := db.Close(); err != nil {
				viol.record(fmt.Errorf("Close: %w", err))
				return
			}

			rdb, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 25})
			if err != nil {
				viol.record(fmt.Errorf("reopen: %w", err))
				return
			}
			defer rdb.Close()
			rep2, serr2 := rdb.Scrub(context.Background())
			if serr2 != nil || len(rep2.Faults) != 0 {
				viol.record(fmt.Errorf("reopened Scrub err=%v faults=%v", serr2, rep2.Faults))
				return
			}
			viol.record(rdb.View(func(tx *pando.Tx) error {
				for _, tn := range []string{"a", "b"} {
					tr, err := tx.Tree(tn)
					if err != nil {
						return err
					}
					if _, ok, err := tr.Get([]byte("reused/07")); err != nil || !ok {
						return fmt.Errorf("reopened %s missing reused/07=(%v, %v)", tn, ok, err)
					}
					if _, ok, err := tr.Get([]byte("leaked/err")); err != nil || ok {
						return fmt.Errorf("reopened %s leaked/err=(%v, %v)", tn, ok, err)
					}
				}
				_, err := tx.Tree("scratch")
				return err
			}))
		})
		return viol.err
	})
}
