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
	"github.com/greatliontech/pando/internal/pager"
)

// TestDSTExploreCrossProcessWriterReadersAndWaitCommit systematically explores
// multi-process interleavings (OpenOrCreate race, contended CrossProcess
// Updates, Snapshot/View dual-slot stabilization, and SYS_FUTEX WaitCommit)
// via godst's DPOR scheduler, verifying atomic multi-tree visibility across
// simulated OS processes with zero !dst shims.
func TestDSTExploreCrossProcessWriterReadersAndWaitCommit(t *testing.T) {
	simulation.ExploreTest(t, 23, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 64,
	}, func() error {
		var viol dstViol

		cpOpt := pando.Options{
			MaxSize: 1 << 25,
			CrossProcess: &pando.CrossProcessOptions{
				MaxReaders:    8,
				RetryInterval: 2 * time.Millisecond,
			},
		}
		initFn := func(tx *pando.Tx) error {
			if tx.Seq() != 1 {
				return fmt.Errorf("init Tx.Seq() = %d, want 1", tx.Seq())
			}
			return dstInitAtomicPair(tx)
		}

		var epGen atomic.Int32

		simulation.Host("db", func() {
			var procWG sync.WaitGroup
			procWG.Add(3)

			// Process 0: races OpenOrCreate, then performs 2 atomic multi-tree commits.
			go func() {
				defer procWG.Done()
				simulation.Process("p0", func() {
					db, err := pando.OpenOrCreate(dstPath, cpOpt, initFn)
					if err != nil {
						viol.record(fmt.Errorf("p0 OpenOrCreate: %w", err))
						return
					}
					defer db.Close()
					for i := 0; i < 2; i++ {
						runtime.Gosched()
						viol.record(db.Update(context.Background(), func(tx *pando.Tx) error {
							return dstPutAtomicPair(tx, &epGen)
						}))
					}
				})
			}()

			// Process 1: races OpenOrCreate, takes a cross-process Snapshot, and commits 1 atomic update.
			go func() {
				defer procWG.Done()
				simulation.Process("p1", func() {
					db, err := pando.OpenOrCreate(dstPath, cpOpt, initFn)
					if err != nil {
						viol.record(fmt.Errorf("p1 OpenOrCreate: %w", err))
						return
					}
					defer db.Close()

					sn, serr := db.Snapshot()
					if serr != nil {
						viol.record(fmt.Errorf("p1 Snapshot: %w", serr))
						return
					}
					verr := sn.View(func(tx *pando.Tx) error {
						_, err := dstReadAtomicPair(tx, "p1 snap")
						return err
					})
					_ = sn.Close()
					viol.record(verr)

					viol.record(db.Update(context.Background(), func(tx *pando.Tx) error {
						return dstPutAtomicPair(tx, &epGen)
					}))
				})
			}()

			// Process 2: races OpenOrCreate, waits via SYS_FUTEX WaitCommit(afterSeq=1), and verifies Views.
			go func() {
				defer procWG.Done()
				simulation.Process("p2", func() {
					db, err := pando.OpenOrCreate(dstPath, cpOpt, initFn)
					if err != nil {
						viol.record(fmt.Errorf("p2 OpenOrCreate: %w", err))
						return
					}
					defer db.Close()

					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					seq, werr := db.WaitCommit(ctx, 1)
					cancel()
					if werr != nil {
						viol.record(fmt.Errorf("p2 WaitCommit: %w", werr))
						return
					}
					if seq < 2 {
						viol.record(fmt.Errorf("p2 WaitCommit seq = %d, want >= 2", seq))
						return
					}
					for i := 0; i < 2; i++ {
						runtime.Gosched()
						viol.record(db.View(func(tx *pando.Tx) error {
							_, err := dstReadAtomicPair(tx, "p2 view")
							return err
						}))
					}
				})
			}()

			procWG.Wait()
			if viol.err != nil {
				return
			}

			// Verify converged store state across all 3 simulated processes (1 init + 3 Updates -> Seq == 4).
			simulation.Process("verifier", func() {
				db, err := pando.Open(dstPath, cpOpt)
				if err != nil {
					viol.record(fmt.Errorf("verifier Open: %w", err))
					return
				}
				defer db.Close()
				if verr := db.View(func(tx *pando.Tx) error {
					if tx.Seq() != 4 {
						return fmt.Errorf("verifier final Seq() = %d, want 4", tx.Seq())
					}
					v0, err := dstReadAtomicPair(tx, "verifier")
					if err != nil {
						return err
					}
					if string(v0) != "003" {
						return fmt.Errorf("verifier final ep = %q, want \"003\"", v0)
					}
					return nil
				}); verr != nil {
					viol.record(verr)
					return
				}
				if rep, serr := db.Scrub(context.Background()); serr != nil || len(rep.Faults) != 0 {
					viol.record(fmt.Errorf("verifier Scrub = (%+v, %v)", rep, serr))
				}
			})
		})

		return viol.err
	})
}

// TestDSTCrossProcessCrashTearShrinkEncryptionAndReap exercises CrossProcess
// mode across simulated processes under both clean and byte-torn CrashHost
// power cuts, CrashProcess OFD reader-lock reaping, ShrinkSeq frontier
// truncation, and XAES-256-GCM store encryption.
func TestDSTCrossProcessCrashTearShrinkEncryptionAndReap(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x5A}, 32)
	for _, enc := range []bool{false, true} {
		modeName := "checksums"
		var key []byte
		if enc {
			modeName = "encrypted"
			key = encKey
		}
		t.Run(modeName, func(t *testing.T) {
			for _, seed := range dstSeeds()[:4] {
				t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
					dstSim(t, seed, func(t *testing.T) {
						cpOpt := pando.Options{
							MaxSize:       1 << 26,
							EncryptionKey: key,
							CrossProcess: &pando.CrossProcessOptions{
								MaxReaders:    2,
								RetryInterval: 3 * time.Millisecond,
							},
						}

						victimPinned := make(chan error, 1)
						phase1Done := make(chan error, 1)
						var durableStep atomic.Int64
						var phase2Views atomic.Int64

						dstSlowHost(func() {
							// 1. Writer initializes store with inline + overflow extent values.
							go simulation.Process("writer", func() {
								db, err := pando.Create(dstPath, cpOpt, func(tx *pando.Tx) error {
									tr, err := tx.CreateTree("kv", pando.TreeConfig{})
									if err != nil {
										return err
									}
									if err := tr.Put([]byte("step"), []byte("0")); err != nil {
										return err
									}
									return tr.Put([]byte("blob"), bytes.Repeat([]byte("A"), 18*1024))
								})
								if err != nil {
									phase1Done <- fmt.Errorf("writer Create: %w", err)
									return
								}

								// Spawn victim reader in a second process holding 1 of 2 OFD reader slots.
								go simulation.Process("victim", func() {
									rdb, oerr := pando.Open(dstPath, cpOpt)
									if oerr != nil {
										victimPinned <- oerr
										return
									}
									sn, serr := rdb.Snapshot()
									if serr != nil {
										victimPinned <- serr
										return
									}
									_ = sn
									victimPinned <- nil
									select {} // hold OFD lock until CrashProcess
								})

								if verr := <-victimPinned; verr != nil {
									_ = db.Close()
									phase1Done <- fmt.Errorf("victim pin: %w", verr)
									return
								}

								// Grow tail with large values while victim pins Seq 1, then kill victim and shrink!
								for step := int64(1); step <= 4; step++ {
									if uerr := db.Update(context.Background(), func(tx *pando.Tx) error {
										tr, err := tx.Tree("kv")
										if err != nil {
											return err
										}
										if err := tr.Put([]byte("step"), []byte(fmt.Sprintf("%d", step))); err != nil {
											return err
										}
										return tr.Put([]byte(fmt.Sprintf("tail-%d", step)), bytes.Repeat([]byte("T"), 16*1024))
									}); uerr != nil {
										_ = db.Close()
										phase1Done <- fmt.Errorf("grow step %d: %w", step, uerr)
										return
									}
									durableStep.Store(step)
								}

								simulation.CrashProcess("db", "victim")
								grownInfo, stErr := os.Stat(dstPath)
								if stErr != nil {
									_ = db.Close()
									phase1Done <- fmt.Errorf("stat grown store: %w", stErr)
									return
								}

								// Reader process verifies crashed victim slot was reaped, reads latest state, and runs concurrent Views during shrink!
								readerDone := make(chan error, 1)
								stopReader := make(chan struct{})
								go simulation.Process("reader", func() {
									rdb, oerr := pando.Open(dstPath, cpOpt)
									if oerr != nil {
										readerDone <- oerr
										return
									}
									defer rdb.Close()
									// Acquire both reader slots to prove victim's OFD lock was reaped!
									s1, err := rdb.Snapshot()
									if err != nil {
										readerDone <- fmt.Errorf("post-reap s1: %w", err)
										return
									}
									s2, err := rdb.Snapshot()
									if err != nil {
										_ = s1.Close()
										readerDone <- fmt.Errorf("post-reap s2: %w", err)
										return
									}
									_ = s1.Close()
									_ = s2.Close()

									for {
										select {
										case <-stopReader:
											readerDone <- nil
											return
										default:
										}
										if verr := rdb.View(func(tx *pando.Tx) error {
											tr, err := tx.Tree("kv")
											if err != nil {
												return err
											}
											_, ok, err := tr.Get([]byte("step"))
											if err != nil || !ok {
												return fmt.Errorf("reader Get(step): ok=%v err=%v", ok, err)
											}
											return nil
										}); verr != nil && !errors.Is(verr, pando.ErrReadersFull) {
											readerDone <- verr
											return
										}
										time.Sleep(200 * time.Microsecond)
									}
								})

								// Delete tail values and compact/shrink while reader process runs concurrent Views!
								if uerr := db.Update(context.Background(), func(tx *pando.Tx) error {
									tr, _ := tx.Tree("kv")
									for step := int64(1); step <= 4; step++ {
										_, _ = tr.Delete([]byte(fmt.Sprintf("tail-%d", step)))
									}
									return tr.Put([]byte("step"), []byte("5"))
								}); uerr != nil {
									close(stopReader)
									<-readerDone
									_ = db.Close()
									phase1Done <- uerr
									return
								}
								durableStep.Store(5)
								for c := 0; c < 4; c++ {
									if _, cerr := db.CompactStep(context.Background(), 128); cerr != nil {
										close(stopReader)
										<-readerDone
										_ = db.Close()
										phase1Done <- cerr
										return
									}
								}
								close(stopReader)
								if rerr := <-readerDone; rerr != nil {
									_ = db.Close()
									phase1Done <- rerr
									return
								}
								// Settle any shrink deferred while reader held a transient pre-stabilize slot.
								if cerr := db.Checkpoint(context.Background()); cerr != nil {
									_ = db.Close()
									phase1Done <- cerr
									return
								}
								shrunkInfo, stErr := os.Stat(dstPath)
								if stErr != nil {
									_ = db.Close()
									phase1Done <- fmt.Errorf("stat shrunk store: %w", stErr)
									return
								}
								if shrunkInfo.Size() >= grownInfo.Size() {
									_ = db.Close()
									phase1Done <- fmt.Errorf("store did not shrink after victim reap + CompactStep: shrunk=%d >= grown=%d", shrunkInfo.Size(), grownInfo.Size())
									return
								}

								// Spawn a concurrent Phase 2 reader process exercising Views + WaitCommit until CrashHost!
								phase2Ready := make(chan error, 1)
								go simulation.Process("phase2-reader", func() {
									rdb, oerr := pando.Open(dstPath, cpOpt)
									if oerr != nil {
										phase2Ready <- fmt.Errorf("phase2-reader Open: %w", oerr)
										return
									}
									defer rdb.Close()
									var lastSeq uint64
									announced := false
									for {
										if verr := rdb.View(func(tx *pando.Tx) error {
											lastSeq = tx.Seq()
											tr, err := tx.Tree("kv")
											if err != nil {
												return err
											}
											vStep, ok, err := tr.Get([]byte("step"))
											if err != nil || !ok {
												return fmt.Errorf("phase2 Get(step): ok=%v err=%v", ok, err)
											}
											var s int64
											if _, serr := fmt.Sscanf(string(vStep), "%d", &s); serr != nil {
												return fmt.Errorf("phase2 Sscanf(%q): %w", vStep, serr)
											}
											if s >= 6 {
												vBlob, okB, berr := tr.Get([]byte("blob"))
												want := bytes.Repeat([]byte{byte('A' + s%26)}, 18*1024)
												if berr != nil || !okB || !bytes.Equal(vBlob, want) {
													return fmt.Errorf("phase2-reader torn view at step %d (ok=%v len=%d err=%v)", s, okB, len(vBlob), berr)
												}
											}
											return nil
										}); verr != nil {
											panic(fmt.Sprintf("phase2-reader View failed: %v", verr))
										}
										phase2Views.Add(1)
										if !announced {
											announced = true
											phase2Ready <- nil
										}
										ctx, cancel := context.WithTimeout(context.Background(), 500*time.Microsecond)
										_, werr := rdb.WaitCommit(ctx, lastSeq)
										cancel()
										if werr != nil && !errors.Is(werr, context.DeadlineExceeded) {
											panic(fmt.Sprintf("phase2-reader WaitCommit failed: %v", werr))
										}
									}
								})

								if perr := <-phase2Ready; perr != nil {
									_ = db.Close()
									phase1Done <- perr
									return
								}
								phase1Done <- nil

								// Phase 2: continuous CrossProcess commits cut mid-flight by CrashHost!
								const maxStep = 80
								for step := int64(6); step <= maxStep; step++ {
									if uerr := db.Update(context.Background(), func(tx *pando.Tx) error {
										tr, err := tx.Tree("kv")
										if err != nil {
											return err
										}
										if err := tr.Put([]byte("step"), []byte(fmt.Sprintf("%d", step))); err != nil {
											return err
										}
										return tr.Put([]byte("blob"), bytes.Repeat([]byte{byte('A' + step%26)}, 18*1024))
									}); uerr != nil {
										panic(fmt.Sprintf("phase2 writer Update step %d failed: %v", step, uerr))
									}
									durableStep.Store(step)
								}
							})
						})

						if err := <-phase1Done; err != nil {
							t.Fatal(err)
						}
						// Cut host power mid-CrossProcess-commit (both clean and byte-torn page-cache policies).
						time.Sleep(1500*time.Microsecond + time.Duration(seed%7)*300*time.Microsecond)
						simulation.CrashHost("db")
						if gotViews := phase2Views.Load(); gotViews < 1 {
							t.Fatalf("phase2-reader completed %d Views, want >= 1", gotViews)
						}
						floorStep := durableStep.Load()
						if floorStep < 6 || floorStep >= 80 {
							t.Fatalf("power cut landed at step %d, want in-flight [6, 80)", floorStep)
						}

						// Reboot host: corrupt, ahead-CommittedSeq, or untouched <path>.lock is
						// reconciled/replaced automatically, every acknowledged commit <= floorStep
						// is intact, and Scrub reports 0 faults!
						verifyDone := make(chan error, 1)
						simulation.Host("db", func() {
							go simulation.Process("reboot", func() {
								switch seed {
								case 2:
									// Exercise torn/corrupt <path>.lock replacement on reboot.
									_ = os.WriteFile(dstPath+".lock", []byte("torn-lockfile-after-power-loss"), 0o644)
								case 3:
									// Exercise ahead-CommittedSeq stale sidecar replacement on reboot.
									lockBuf, rerr := os.ReadFile(dstPath + ".lock")
									if rerr != nil || len(lockBuf) < pager.CoordHeaderSize {
										verifyDone <- fmt.Errorf("read <path>.lock for ahead-CommittedSeq patch: len=%d err=%v", len(lockBuf), rerr)
										return
									}
									binary.NativeEndian.PutUint64(lockBuf[pager.CoordCommittedSeqOffset:pager.CoordCommittedSeqOffset+8], 1<<30)
									if werr := os.WriteFile(dstPath+".lock", lockBuf, 0o644); werr != nil {
										verifyDone <- fmt.Errorf("write ahead-CommittedSeq <path>.lock: %w", werr)
										return
									}
								}
								db, err := pando.Open(dstPath, cpOpt)
								if err != nil {
									verifyDone <- fmt.Errorf("reboot Open: %w", err)
									return
								}
								defer db.Close()

								err = db.View(func(tx *pando.Tx) error {
									tr, err := tx.Tree("kv")
									if err != nil {
										return err
									}
									vStep, ok, err := tr.Get([]byte("step"))
									if err != nil || !ok {
										return fmt.Errorf("reboot Get(step): ok=%v err=%v", ok, err)
									}
									var gotStep int64
									if _, serr := fmt.Sscanf(string(vStep), "%d", &gotStep); serr != nil {
										return serr
									}
									if gotStep < floorStep {
										return fmt.Errorf("recovered step %d < acknowledged durable floor %d", gotStep, floorStep)
									}
									if gotStep >= 6 {
										vBlob, okB, berr := tr.Get([]byte("blob"))
										wantBlob := bytes.Repeat([]byte{byte('A' + gotStep%26)}, 18*1024)
										if berr != nil || !okB || !bytes.Equal(vBlob, wantBlob) {
											return fmt.Errorf("reboot blob mismatch at step %d (ok=%v len=%d err=%v)", gotStep, okB, len(vBlob), berr)
										}
									}
									return nil
								})
								if err != nil {
									verifyDone <- err
									return
								}
								rep, serr := db.Scrub(context.Background())
								if serr != nil || len(rep.Faults) != 0 {
									verifyDone <- fmt.Errorf("reboot Scrub = (%+v, %v)", rep, serr)
									return
								}
								if _, lerr := db.SweepLeaked(context.Background()); lerr != nil {
									verifyDone <- fmt.Errorf("reboot SweepLeaked: %w", lerr)
									return
								}
								verifyDone <- db.Update(context.Background(), func(tx *pando.Tx) error {
									tr, err := tx.Tree("kv")
									if err != nil {
										return err
									}
									return tr.Put([]byte("post-reboot"), []byte("ok"))
								})
							})
						})
						if err := <-verifyDone; err != nil {
							t.Fatal(err)
						}
					})
				})
			}
		})
	}
}

// TestDSTCrossProcessLimitDiskRecovery verifies that sparse disk exhaustion
// (ENOSPC) during a CrossProcess Update rolls back cleanly without faulting
// either handle or advancing <path>.lock's CommittedSeq, preserving peer
// process Views and resuming commits across processes once space is freed.
func TestDSTCrossProcessLimitDiskRecovery(t *testing.T) {
	simulation.Test(t, 7, func(t *testing.T) {
		cpOpt := pando.Options{
			MaxSize: 1 << 26,
			CrossProcess: &pando.CrossProcessOptions{
				MaxReaders:    4,
				RetryInterval: 2 * time.Millisecond,
			},
		}
		done := make(chan error, 1)
		simulation.Host("db", func() {
			go simulation.Process("writer", func() {
				dbW, err := pando.Create(dstPath, cpOpt, func(tx *pando.Tx) error {
					tr, err := tx.CreateTree("kv", pando.TreeConfig{})
					if err != nil {
						return err
					}
					return tr.Put([]byte("k"), []byte("v1"))
				})
				if err != nil {
					done <- fmt.Errorf("Create: %w", err)
					return
				}
				defer dbW.Close()

				peerDone := make(chan error, 1)
				peerStep := make(chan struct{})
				peerViewed := make(chan struct{})
				peerResumed := make(chan struct{})

				go simulation.Process("peer", func() {
					dbR, err := pando.Open(dstPath, cpOpt)
					if err != nil {
						peerDone <- fmt.Errorf("peer Open: %w", err)
						return
					}
					defer dbR.Close()
					<-peerStep
					// Peer View under active LimitDisk must still observe clean Seq=1 ("v1").
					if verr := dbR.View(func(tx *pando.Tx) error {
						if tx.Seq() != 1 {
							return fmt.Errorf("peer Seq after ENOSPC = %d, want 1", tx.Seq())
						}
						tr, err := tx.Tree("kv")
						if err != nil {
							return err
						}
						v, ok, err := tr.Get([]byte("k"))
						if err != nil || !ok || string(v) != "v1" {
							return fmt.Errorf("peer Get(k) = (%q, %v, %v), want v1", v, ok, err)
						}
						return nil
					}); verr != nil {
						peerDone <- verr
						return
					}
					close(peerViewed)
					<-peerResumed
					// Peer Update after UnlimitDisk must adopt Seq=1 and commit Seq=2 cleanly!
					if uerr := dbR.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("kv")
						if err != nil {
							return err
						}
						return tr.Put([]byte("k"), []byte("v2-from-peer"))
					}); uerr != nil {
						peerDone <- fmt.Errorf("peer Update after UnlimitDisk: %w", uerr)
						return
					}
					peerDone <- nil
				})

				// Clamp disk below the 256 KiB payload so writer's Update fails with ErrNoSpace!
				st, err := os.Stat(dstPath)
				if err != nil {
					done <- err
					return
				}
				simulation.LimitDisk("db", st.Size()+32*1024)
				uerr := dbW.Update(context.Background(), func(tx *pando.Tx) error {
					tr, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					return tr.Put([]byte("big"), bytes.Repeat([]byte("X"), 256*1024))
				})
				if !errors.Is(uerr, pando.ErrNoSpace) || errors.Is(uerr, pando.ErrCorrupt) {
					done <- fmt.Errorf("Update under LimitDisk = %v, want ErrNoSpace without ErrCorrupt", uerr)
					return
				}
				close(peerStep)
				select {
				case perr := <-peerDone:
					done <- perr
					return
				case <-peerViewed:
				}

				simulation.UnlimitDisk("db")
				close(peerResumed)
				if perr := <-peerDone; perr != nil {
					done <- perr
					return
				}

				// Original writer handle adopts peer's Seq=2 commit and scrubs with 0 faults!
				if verr := dbW.View(func(tx *pando.Tx) error {
					if tx.Seq() != 2 {
						return fmt.Errorf("writer View Seq = %d, want 2", tx.Seq())
					}
					tr, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					v, ok, err := tr.Get([]byte("k"))
					if err != nil || !ok || string(v) != "v2-from-peer" {
						return fmt.Errorf("writer View Get(k) = (%q, %v, %v)", v, ok, err)
					}
					return nil
				}); verr != nil {
					done <- verr
					return
				}
				rep, serr := dbW.Scrub(context.Background())
				if serr != nil || len(rep.Faults) != 0 {
					done <- fmt.Errorf("Scrub = (%+v, %v)", rep, serr)
					return
				}
				done <- nil
			})
		})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

// TestDSTExploreCrossProcessCloseRacingWaitCommitAndOps uses godst DPOR
// exploration to interleave DB.Close() on one CrossProcess handle against
// in-flight WaitCommit, View, Snapshot, and Update calls while a peer process
// concurrently commits and reads, verifying zero hangs, clean ErrClosed
// boundaries, and intact post-close peer operation.
func TestDSTExploreCrossProcessCloseRacingWaitCommitAndOps(t *testing.T) {
	simulation.ExploreTest(t, 41, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 64,
	}, func() error {
		var viol dstViol

		cpOpt := pando.Options{
			MaxSize: 1 << 25,
			CrossProcess: &pando.CrossProcessOptions{
				MaxReaders:    8,
				RetryInterval: 2 * time.Millisecond,
			},
		}

		var epGen atomic.Int32

		simulation.Host("db", func() {
			bootDone := make(chan error, 1)
			go simulation.Process("boot", func() {
				db, err := pando.Create(dstPath, cpOpt, func(tx *pando.Tx) error {
					return dstInitAtomicPair(tx)
				})
				if err != nil {
					bootDone <- err
					return
				}
				bootDone <- db.Close()
			})
			if err := <-bootDone; err != nil {
				viol.record(fmt.Errorf("boot: %w", err))
				return
			}

			p0Closed := make(chan struct{})
			var procWG sync.WaitGroup
			procWG.Add(2)

			// Process p0: races WaitCommit, View+Snapshot, Update, and Close on one handle.
			go func() {
				defer procWG.Done()
				simulation.Process("p0", func() {
					defer close(p0Closed)
					db0, err := pando.Open(dstPath, cpOpt)
					if err != nil {
						viol.record(fmt.Errorf("p0 Open: %w", err))
						return
					}

					var wg sync.WaitGroup
					wg.Add(5)

					// Waiter 1: waits for any commit after Seq 1, or Close.
					go func() {
						defer wg.Done()
						seq, werr := db0.WaitCommit(context.Background(), 1)
						if werr == nil {
							if seq <= 1 {
								viol.record(fmt.Errorf("p0 WaitCommit(1) returned seq=%d", seq))
							}
						} else if !errors.Is(werr, pando.ErrClosed) {
							viol.record(fmt.Errorf("p0 WaitCommit(1): %w", werr))
						}
					}()

					// Waiter 2: unreachable afterSeq=999 must park across commits and wake with ErrClosed on Close.
					go func() {
						defer wg.Done()
						seq, werr := db0.WaitCommit(context.Background(), 999)
						if !errors.Is(werr, pando.ErrClosed) || seq != 0 {
							viol.record(fmt.Errorf("p0 WaitCommit(999) = (%d, %v), want (0, ErrClosed)", seq, werr))
						}
					}()

					// Reader: View + Snapshot racing Close.
					go func() {
						defer wg.Done()
						runtime.Gosched()
						if verr := db0.View(func(tx *pando.Tx) error {
							_, err := dstReadAtomicPair(tx, "p0 View")
							return err
						}); verr != nil && !errors.Is(verr, pando.ErrClosed) {
							viol.record(fmt.Errorf("p0 View: %w", verr))
						}
						sn, serr := db0.Snapshot()
						if serr != nil {
							if !errors.Is(serr, pando.ErrClosed) {
								viol.record(fmt.Errorf("p0 Snapshot: %w", serr))
							}
							return
						}
						sverr := sn.View(func(tx *pando.Tx) error {
							_, err := dstReadAtomicPair(tx, "p0 Snap")
							return err
						})
						_ = sn.Close()
						if sverr != nil && !errors.Is(sverr, pando.ErrClosed) {
							viol.record(fmt.Errorf("p0 Snap.View: %w", sverr))
						}
					}()

					// Writer on db0 racing Close.
					go func() {
						defer wg.Done()
						runtime.Gosched()
						uerr := db0.Update(context.Background(), func(tx *pando.Tx) error {
							return dstPutAtomicPair(tx, &epGen)
						})
						if uerr != nil && !errors.Is(uerr, pando.ErrClosed) {
							viol.record(fmt.Errorf("p0 Update: %w", uerr))
						}
					}()

					// Closer on db0.
					go func() {
						defer wg.Done()
						runtime.Gosched()
						runtime.Gosched()
						if cerr := db0.Close(); cerr != nil && !errors.Is(cerr, pando.ErrClosed) {
							viol.record(fmt.Errorf("p0 Close: %w", cerr))
						}
					}()

					wg.Wait()
					_ = db0.Close()
				})
			}()

			// Process p1: commits concurrently with p0's Close, then verifies clean post-close state.
			go func() {
				defer procWG.Done()
				simulation.Process("p1", func() {
					db1, err := pando.Open(dstPath, cpOpt)
					if err != nil {
						viol.record(fmt.Errorf("p1 Open: %w", err))
						return
					}
					defer db1.Close()

					for i := 0; i < 2; i++ {
						runtime.Gosched()
						if uerr := db1.Update(context.Background(), func(tx *pando.Tx) error {
							return dstPutAtomicPair(tx, &epGen)
						}); uerr != nil {
							viol.record(fmt.Errorf("p1 Update %d: %w", i, uerr))
							return
						}
					}

					<-p0Closed
					if uerr := db1.Update(context.Background(), func(tx *pando.Tx) error {
						return dstPutAtomicPair(tx, &epGen)
					}); uerr != nil {
						viol.record(fmt.Errorf("p1 post-p0-Close Update: %w", uerr))
						return
					}
					rep, serr := db1.Scrub(context.Background())
					if serr != nil || len(rep.Faults) != 0 {
						viol.record(fmt.Errorf("p1 Scrub = (%+v, %v)", rep, serr))
					}
				})
			}()

			procWG.Wait()
		})
		return viol.err
	})
}

// TestDSTCrossProcessCloneUnderPeerChurnShrinkAndCrash exercises Snapshot.CloneTo
// on a CrossProcess peer handle while another process churns commits and
// CompactStep file-shrinks on both plain and encrypted stores, cutting mid-flight
// with CrashHost across both CrashTear policies.
func TestDSTCrossProcessCloneUnderPeerChurnShrinkAndCrash(t *testing.T) {
	const clonePath = "/cp-clone.pando"
	encKey := bytes.Repeat([]byte{0x6c}, 32)
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{name: "plain"},
		{name: "encrypted", key: encKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sawPreInstall, sawCompleted atomic.Int32
			for _, seed := range []uint64{1, 19} {
				t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
					dstSim(t, seed, func(t *testing.T) {
						cpOpt := pando.Options{
							MaxSize:       1 << 26,
							EncryptionKey: tc.key,
							CrossProcess: &pando.CrossProcessOptions{
								MaxReaders:    8,
								RetryInterval: 2 * time.Millisecond,
							},
						}
						pinnedOracle := make(map[string][]byte)
						setupErr := make(chan error, 4)
						readyCh := make(chan struct{})
						pinnedCh := make(chan struct{})
						churnedCh := make(chan struct{})
						cloneStarted := make(chan struct{})

						simulation.Host("db", func() {
							go simulation.Process("writer", func() {
								dbW, err := pando.Create(dstPath, cpOpt, func(tx *pando.Tx) error {
									kv, err := tx.CreateTree("kv", pando.TreeConfig{})
									if err != nil {
										return err
									}
									for i := 0; i < 48; i++ {
										k := fmt.Sprintf("k/%03d", i)
										v := bytes.Repeat([]byte{byte('a' + i%26)}, 5000) // multi-unit extent per key
										if err := kv.Put([]byte(k), v); err != nil {
											return err
										}
									}
									// Add high-water filler keys to delete after pin so CompactStep attempts shrink.
									for i := 0; i < 24; i++ {
										if err := kv.Put([]byte(fmt.Sprintf("z/%03d", i)), bytes.Repeat([]byte{'F'}, 4500)); err != nil {
											return err
										}
									}
									return nil
								})
								if err != nil {
									setupErr <- fmt.Errorf("writer Create: %w", err)
									return
								}
								// Delete odd k/%03d keys BEFORE pin so the pinned snapshot spans
								// ~24 non-contiguous runs (multiple Pwrite calls inside CloneTo!).
								if err := dbW.Update(context.Background(), func(tx *pando.Tx) error {
									kv, err := tx.Tree("kv")
									if err != nil {
										return err
									}
									for i := 1; i < 48; i += 2 {
										if _, err := kv.Delete([]byte(fmt.Sprintf("k/%03d", i))); err != nil {
											return err
										}
									}
									return nil
								}); err != nil {
									setupErr <- fmt.Errorf("writer fragment pre-pin: %w", err)
									return
								}
								close(readyCh)
								<-pinnedCh

								if err := dbW.Update(context.Background(), func(tx *pando.Tx) error {
									kv, err := tx.Tree("kv")
									if err != nil {
										return err
									}
									if err := kv.DeleteRange([]byte("z/"), []byte("z~")); err != nil {
										return err
									}
									for i := 0; i < 24; i += 2 {
										if err := kv.Put([]byte(fmt.Sprintf("k/%03d", i)), []byte("mutated-after-pin")); err != nil {
											return err
										}
									}
									return nil
								}); err != nil {
									setupErr <- fmt.Errorf("writer post-pin Update: %w", err)
									return
								}
								if _, err := dbW.CompactStep(context.Background(), 32); err != nil {
									setupErr <- fmt.Errorf("writer post-pin CompactStep: %w", err)
									return
								}
								simulation.SlowDisk("db", dstDiskLatency)
								close(churnedCh)

								for step := 0; step < 60; step++ {
									if err := dbW.Update(context.Background(), func(tx *pando.Tx) error {
										kv, err := tx.Tree("kv")
										if err != nil {
											return err
										}
										return kv.Put([]byte(fmt.Sprintf("churn/%03d", step)), bytes.Repeat([]byte{'M'}, 2048))
									}); err != nil {
										return
									}
									if step%4 == 0 {
										_, _ = dbW.CompactStep(context.Background(), 16)
									}
								}
							})

							go simulation.Process("cloner", func() {
								<-readyCh
								dbC, err := pando.Open(dstPath, cpOpt)
								if err != nil {
									setupErr <- fmt.Errorf("cloner Open: %w", err)
									return
								}
								sn, err := dbC.Snapshot()
								if err != nil {
									setupErr <- fmt.Errorf("cloner Snapshot: %w", err)
									return
								}
								if err := sn.View(func(tx *pando.Tx) error {
									kv, err := tx.Tree("kv")
									if err != nil {
										return err
									}
									cur := kv.Cursor()
									for cur.First(); cur.Valid(); cur.Next() {
										val, verr := cur.Value()
										if verr != nil {
											return verr
										}
										pinnedOracle[string(cur.Key())] = append([]byte(nil), val...)
									}
									return cur.Err()
								}); err != nil {
									setupErr <- fmt.Errorf("cloner Snap.View: %w", err)
									return
								}
								close(pinnedCh)
								<-churnedCh
								close(cloneStarted)
								_ = sn.CloneTo(context.Background(), clonePath)
							})
						})

						select {
						case err := <-setupErr:
							t.Fatal(err)
						case <-cloneStarted:
						}
						// seed=1 cuts 150µs into SlowDisk CloneTo (mid-flight before Install);
						// seed=19 sleeps 10ms so CloneTo completes atomic Install under peer churn.
						cutDelay := 150 * time.Microsecond
						if seed != 1 {
							cutDelay = 10 * time.Millisecond
						}
						time.Sleep(cutDelay)
						simulation.CrashHost("db")

						simulation.Host("db", func() {
							srcDB, err := pando.Open(dstPath, cpOpt)
							if err != nil {
								t.Fatalf("post-crash source Open: %v", err)
							}
							defer srcDB.Close()
							if rep, serr := srcDB.Scrub(context.Background()); serr != nil || len(rep.Faults) != 0 {
								t.Fatalf("post-crash source Scrub = (%+v, %v)", rep, serr)
							}

							singleOpt := pando.Options{
								MaxSize:       1 << 26,
								EncryptionKey: tc.key,
							}
							if _, statErr := os.Stat(clonePath); errors.Is(statErr, fs.ErrNotExist) {
								sawPreInstall.Add(1)
								// Crash cut before atomic rename: retry CloneTo into the same target path
								// to verify leftover temporary artifacts never block subsequent clones.
								sn2, err := srcDB.Snapshot()
								if err != nil {
									t.Fatalf("post-crash Snapshot: %v", err)
								}
								if err := sn2.CloneTo(context.Background(), clonePath); err != nil {
									_ = sn2.Close()
									t.Fatalf("retry CloneTo after interrupted clone: %v", err)
								}
								_ = sn2.Close()
								cdb, err := pando.Open(clonePath, singleOpt)
								if err != nil {
									t.Fatalf("Open retried clone: %v", err)
								}
								defer cdb.Close()
								if rep, serr := cdb.Scrub(context.Background()); serr != nil || len(rep.Faults) != 0 {
									t.Fatalf("retried clone Scrub = (%+v, %v)", rep, serr)
								}
								return
							} else if statErr != nil {
								t.Fatalf("stat clonePath: %v", statErr)
							}

							sawCompleted.Add(1)
							// Clone completed atomic rename before crash: must match pinnedOracle exactly!
							cdb, err := pando.Open(clonePath, singleOpt)
							if err != nil {
								t.Fatalf("Open completed clone: %v", err)
							}
							defer cdb.Close()
							if rep, serr := cdb.Scrub(context.Background()); serr != nil || len(rep.Faults) != 0 {
								t.Fatalf("completed clone Scrub = (%+v, %v)", rep, serr)
							}
							if err := cdb.View(func(tx *pando.Tx) error {
								kv, err := tx.Tree("kv")
								if err != nil {
									return err
								}
								got := 0
								cur := kv.Cursor()
								for cur.First(); cur.Valid(); cur.Next() {
									got++
									val, verr := cur.Value()
									if verr != nil {
										return verr
									}
									want, ok := pinnedOracle[string(cur.Key())]
									if !ok || !bytes.Equal(val, want) {
										return fmt.Errorf("clone key %q mismatch (ok=%v)", cur.Key(), ok)
									}
								}
								if err := cur.Err(); err != nil {
									return err
								}
								if got != len(pinnedOracle) {
									return fmt.Errorf("clone key count = %d, want %d", got, len(pinnedOracle))
								}
								return nil
							}); err != nil {
								t.Fatalf("verify completed clone: %v", err)
							}
						})
					})
				})
			}
			if sawPreInstall.Load() == 0 || sawCompleted.Load() == 0 {
				t.Fatalf("vacuous clone crash sweep: preInstall=%d completed=%d (both must be >0)",
					sawPreInstall.Load(), sawCompleted.Load())
			}
		})
	}
}

// TestDSTExploreCrossProcessIntraHandleWriterAndReader explores schedules where
// multiple goroutines inside the same OS process share a single CrossProcess *DB
// handle (concurrently running Update vs View/Snapshot/Scrub) while a peer
// process also updates the store.
func TestDSTExploreCrossProcessIntraHandleWriterAndReader(t *testing.T) {
	simulation.ExploreTest(t, 41, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 48,
	}, func() error {
		var viol dstViol
		cpOpt := pando.Options{
			MaxSize: 1 << 25,
			CrossProcess: &pando.CrossProcessOptions{
				MaxReaders:    8,
				RetryInterval: 2 * time.Millisecond,
			},
		}
		initFn := func(tx *pando.Tx) error {
			return dstInitAtomicPair(tx)
		}
		var epGen atomic.Int32

		simulation.Host("db", func() {
			var procWG sync.WaitGroup
			procWG.Add(2)

			go func() {
				defer procWG.Done()
				simulation.Process("p0", func() {
					db, err := pando.OpenOrCreate(dstPath, cpOpt, initFn)
					if err != nil {
						viol.record(fmt.Errorf("p0 OpenOrCreate: %w", err))
						return
					}
					defer db.Close()

					var innerWG sync.WaitGroup
					innerWG.Add(2)
					go func() {
						defer innerWG.Done()
						for i := 0; i < 2; i++ {
							runtime.Gosched()
							viol.record(db.Update(context.Background(), func(tx *pando.Tx) error {
								return dstPutAtomicPair(tx, &epGen)
							}))
						}
					}()
					go func() {
						defer innerWG.Done()
						for i := 0; i < 2; i++ {
							runtime.Gosched()
							viol.record(db.View(func(tx *pando.Tx) error {
								_, err := dstReadAtomicPair(tx, "p0 intra view")
								return err
							}))
							sn, serr := db.Snapshot()
							if serr != nil {
								viol.record(serr)
								continue
							}
							verr := sn.View(func(tx *pando.Tx) error {
								_, err := dstReadAtomicPair(tx, "p0 intra snap")
								return err
							})
							_ = sn.Close()
							viol.record(verr)
						}
						if rep, serr := db.Scrub(context.Background()); serr != nil || len(rep.Faults) != 0 {
							viol.record(fmt.Errorf("p0 intra Scrub: %+v, %v", rep, serr))
						}
					}()
					innerWG.Wait()
				})
			}()

			go func() {
				defer procWG.Done()
				simulation.Process("p1", func() {
					db, err := pando.OpenOrCreate(dstPath, cpOpt, initFn)
					if err != nil {
						viol.record(fmt.Errorf("p1 OpenOrCreate: %w", err))
						return
					}
					defer db.Close()
					viol.record(db.Update(context.Background(), func(tx *pando.Tx) error {
						return dstPutAtomicPair(tx, &epGen)
					}))
				})
			}()

			procWG.Wait()
		})
		return viol.err
	})
}

// TestDSTExploreCrossProcessSaturatedQueueCancelAndClose uses writeQueueCap=1
// under godst DPOR so 3 updates on p0 saturate writeq into WriteWaiters while
// peer process p1 holds <path>.lock's writer grant and p0 concurrently cancels
// UpdateContext and calls Close().
func TestDSTExploreCrossProcessSaturatedQueueCancelAndClose(t *testing.T) {
	simulation.ExploreTest(t, 53, simulation.ExploreOptions{
		Mode:         simulation.Exhaustive,
		MaxSchedules: 64,
	}, func() error {
		var viol dstViol

		cpOpt := pando.Options{
			MaxSize: 1 << 25,
			CrossProcess: &pando.CrossProcessOptions{
				MaxReaders:    8,
				RetryInterval: 2 * time.Millisecond,
			},
		}
		pando.SetWriteQueueCapForTest(&cpOpt, 1)

		simulation.Host("db", func() {
			bootDone := make(chan error, 1)
			go simulation.Process("boot", func() {
				db, err := pando.Create(dstPath, cpOpt, func(tx *pando.Tx) error {
					_, err := tx.CreateTree("kv", pando.TreeConfig{})
					return err
				})
				if err != nil {
					bootDone <- err
					return
				}
				bootDone <- db.Close()
			})
			if err := <-bootDone; err != nil {
				viol.record(fmt.Errorf("boot: %w", err))
				return
			}

			p0Done := make(chan struct{})
			var openWG sync.WaitGroup
			openWG.Add(2)
			var procWG sync.WaitGroup
			procWG.Add(2)

			go func() {
				defer procWG.Done()
				simulation.Process("p1", func() {
					db1, err := pando.Open(dstPath, cpOpt)
					openWG.Done()
					if err != nil {
						viol.record(fmt.Errorf("p1 Open: %w", err))
						return
					}
					defer db1.Close()
					openWG.Wait()
					viol.record(db1.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("kv")
						if err != nil {
							return err
						}
						if err := tr.Put([]byte("p1"), []byte("v")); err != nil {
							return err
						}
						<-p0Done
						return nil
					}))
				})
			}()

			go func() {
				defer procWG.Done()
				simulation.Process("p0", func() {
					defer close(p0Done)
					db0, err := pando.Open(dstPath, cpOpt)
					openWG.Done()
					if err != nil {
						viol.record(fmt.Errorf("p0 Open: %w", err))
						return
					}
					openWG.Wait()

					ctx, cancel := context.WithCancel(context.Background())
					var wg sync.WaitGroup
					wg.Add(5)

					for i := range 2 {
						go func() {
							defer wg.Done()
							uerr := db0.Update(context.Background(), func(tx *pando.Tx) error {
								tr, err := tx.Tree("kv")
								if err != nil {
									return err
								}
								return tr.Put([]byte(fmt.Sprintf("p0-%d", i)), []byte("v"))
							})
							if uerr != nil && !errors.Is(uerr, pando.ErrClosed) {
								viol.record(fmt.Errorf("p0 Update(%d): %w", i, uerr))
							}
						}()
					}

					go func() {
						defer wg.Done()
						uerr := db0.Update(ctx, func(tx *pando.Tx) error {
							tr, err := tx.Tree("kv")
							if err != nil {
								return err
							}
							return tr.Put([]byte("p0-ctx"), []byte("v"))
						})
						if uerr != nil && !errors.Is(uerr, context.Canceled) && !errors.Is(uerr, pando.ErrClosed) {
							viol.record(fmt.Errorf("p0 UpdateContext: %w", uerr))
						}
					}()

					go func() {
						defer wg.Done()
						runtime.Gosched()
						cancel()
					}()

					go func() {
						defer wg.Done()
						runtime.Gosched()
						runtime.Gosched()
						if cerr := db0.Close(); cerr != nil && !errors.Is(cerr, pando.ErrClosed) {
							viol.record(fmt.Errorf("p0 Close: %w", cerr))
						}
					}()

					wg.Wait()
					_ = db0.Close()
				})
			}()

			procWG.Wait()
		})
		return viol.err
	})
}
