//go:build dst

package pando_test

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/simulation"
	"time"

	"github.com/greatliontech/pando"
)

// The deterministic-simulation tier: the real engine — mmap, pwrite,
// fsync, flock-free single-process recovery — runs unmodified inside a
// godst simulation bubble on a simulated host filesystem. CrashHost
// tears that filesystem back to its durable image (fsync-committed
// bytes survive byte-exactly, everything else is lost, like power
// loss losing the page cache), and a fresh Host declaration is the
// reboot. Seeds vary the goroutine schedule, so a seed sweep varies
// where inside the engine's write path the power fails.
//
// Run under the godst fork toolchain: scripts/test-dst.sh
// (CGO_ENABLED=0, -tags dst).

const dstPath = "/db.pando"

// dstSeeds is the bring-up sweep width; the soak pattern widens it.
var dstSeeds = []uint64{1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233}

// workload state shared with the crashing root: the engine's
// goroutines publish progress through atomics (bubble memory is one
// space; host identity governs syscalls and scheduling, not loads).
type dstProgress struct {
	committed  atomic.Int64 // highest i whose Update returned
	checkpoint atomic.Int64 // highest i covered by a returned Checkpoint
}

// dstWorkload churns updates: each Update i writes k/i = v/i and
// latest = i, deletes an older key (retire pressure), and every few
// commits rewrites a range (reuse pressure). In anchored mode a
// concurrent checkpointer runs Checkpoint between batches.
func dstWorkload(db *pando.DB, p *dstProgress, n int, anchored bool) {
	if anchored {
		go func() {
			for {
				before := p.committed.Load()
				if err := db.Checkpoint(); err != nil {
					return // closed or crashed mid-flight
				}
				// Everything committed before the call is now anchored.
				for {
					cur := p.checkpoint.Load()
					if cur >= before || p.checkpoint.CompareAndSwap(cur, before) {
						break
					}
				}
				time.Sleep(3 * time.Millisecond)
			}
		}()
	}
	for i := int64(1); i <= int64(n); i++ {
		err := db.Update(func(tx *pando.Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte(fmt.Sprintf("v/%d", i))); err != nil {
				return err
			}
			if i > 20 {
				// Delete-and-rewrite churn keeps the retired-page log
				// fed and reuse active while the crash approaches.
				if _, err := tr.Delete([]byte(fmt.Sprintf("k/%06d", i-20))); err != nil {
					return err
				}
				if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i-20)), []byte(fmt.Sprintf("v/%d", i-20))); err != nil {
					return err
				}
			}
			return tr.Put([]byte("latest"), []byte(fmt.Sprintf("%d", i)))
		})
		if err != nil {
			return // crashed underneath us
		}
		p.committed.Store(i)
	}
}

// dstVerify reopens the crashed image and checks the recovery
// contract: a consistent prefix state — latest = s for some s, every
// k/j with j <= s present and correct (reads exercise page and run
// digests), none beyond s — with s bounded below by floor.
func dstVerify(t *testing.T, floor int64, anchored bool) int64 {
	t.Helper()
	db, err := pando.Open(dstPath, pando.Options{Anchored: anchored, MaxSize: 1 << 26})
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}
	defer db.Close()
	if q := db.Stats().Quarantined; q != 0 {
		t.Fatalf("crash alone quarantined %d segments", q)
	}
	var s int64
	if err := db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			if errors.Is(err, pando.ErrTreeNotFound) && floor == 0 {
				return nil // crashed before the setup commit anchored
			}
			return err
		}
		v, ok, err := tr.Get([]byte("latest"))
		if err != nil {
			return err
		}
		if !ok {
			if floor > 0 {
				return fmt.Errorf("latest missing with durability floor %d", floor)
			}
			return nil
		}
		if _, err := fmt.Sscanf(string(v), "%d", &s); err != nil {
			return fmt.Errorf("latest corrupt: %q", v)
		}
		if s < floor {
			return fmt.Errorf("recovered state %d below the durability floor %d", s, floor)
		}
		for j := int64(1); j <= s; j++ {
			k := []byte(fmt.Sprintf("k/%06d", j))
			v, ok, err := tr.Get(k)
			if err != nil || !ok || string(v) != fmt.Sprintf("v/%d", j) {
				return fmt.Errorf("recovered state %d: %s = %q,%v,%v", s, k, v, ok, err)
			}
		}
		// Nothing beyond the recovered state leaks through.
		if _, ok, _ := tr.Get([]byte(fmt.Sprintf("k/%06d", s+1))); ok && s+1 <= 400 {
			return fmt.Errorf("key beyond recovered state %d is visible", s)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

// TestDSTCrashRecoveryEveryCommit: in every-commit sync a returned
// Update is durable — the crash loses nothing accepted. The seed
// varies where inside the write path the power fails.
func TestDSTCrashRecoveryEveryCommit(t *testing.T) {
	for _, seed := range dstSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				var p dstProgress
				simulation.Host("db", simulation.HostConfig{}, func() {
					go func() {
						db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
						if err != nil {
							return
						}
						if err := db.Update(func(tx *pando.Tx) error {
							_, err := tx.CreateTree("t", pando.TreeConfig{})
							return err
						}); err != nil {
							return
						}
						dstWorkload(db, &p, 400, false)
					}()
				})
				// Let the schedule run the workload some seed-determined
				// distance, then pull the plug.
				time.Sleep(50 * time.Millisecond)
				simulation.CrashHost("db")
				simulation.Host("db", simulation.HostConfig{}, func() {
					// Every returned Update survives: the floor is the
					// last accepted commit.
					s := dstVerify(t, p.committed.Load(), false)
					_ = s
				})
			})
		})
	}
}

// TestDSTAnchoredBound: in anchored sync the crash recovers to a state
// at or past the last returned Checkpoint — never past what was
// committed, never an inconsistent state — while delete-and-rewrite
// churn keeps page reuse active between anchors. This is the anchored
// reclaim bound under schedule exploration: with the floor's anchor
// term replaced by the committed seq (the un-anchored bound — see the
// pager's mutation partner), reuse overwrites pages the anchor state
// still references and recovery lands on corruption.
func TestDSTAnchoredBound(t *testing.T) {
	for _, seed := range dstSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				var p dstProgress
				simulation.Host("db", simulation.HostConfig{}, func() {
					go func() {
						db, err := pando.Open(dstPath, pando.Options{Anchored: true, MaxSize: 1 << 26})
						if err != nil {
							return
						}
						if err := db.Update(func(tx *pando.Tx) error {
							// Buffered: drain cascades ride the same
							// crash schedules as everything else.
							_, err := tx.CreateTree("t", pando.TreeConfig{Branch: pando.BranchBuffered})
							return err
						}); err != nil {
							return
						}
						dstWorkload(db, &p, 400, true)
					}()
				})
				time.Sleep(50 * time.Millisecond)
				simulation.CrashHost("db")
				simulation.Host("db", simulation.HostConfig{}, func() {
					dstVerify(t, p.checkpoint.Load(), true)
				})
			})
		})
	}
}

// TestDSTReadersUnderChurn: concurrent Views pin snapshots while the
// writer churns and reuses pages; the deterministic scheduler explores
// the pin/publish/floor interleavings that a wall-clock race test
// samples blindly. Every View must observe one consistent state.
// Bounded iterations on both sides: instrumented execution makes
// unbounded polling loops prohibitively slow in wall time.
func TestDSTReadersUnderChurn(t *testing.T) {
	for _, seed := range dstSeeds[:6] {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				simulation.Host("db", simulation.HostConfig{}, func() {
					db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					defer db.Close()
					if err := db.Update(func(tx *pando.Tx) error {
						tr, err := tx.CreateTree("t", pando.TreeConfig{})
						if err != nil {
							return err
						}
						for i := 0; i < 24; i++ {
							if err := tr.Put([]byte(fmt.Sprintf("k/%03d", i)), []byte("v0")); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					viewErr := make(chan error, 3)
					var genChanges atomic.Int64
					for r := 0; r < 3; r++ {
						go func() {
							last := ""
							for it := 0; it < 20; it++ {
								time.Sleep(time.Millisecond)
								if err := db.View(func(tx *pando.Tx) error {
									tr, err := tx.Tree("t")
									if err != nil {
										return err
									}
									// One generation per snapshot: all keys
									// must agree.
									var gen string
									for i := 0; i < 24; i += 5 {
										v, ok, err := tr.Get([]byte(fmt.Sprintf("k/%03d", i)))
										if err != nil || !ok {
											return fmt.Errorf("k/%03d: %v %v", i, ok, err)
										}
										if gen == "" {
											gen = string(v)
										} else if gen != string(v) {
											return fmt.Errorf("torn snapshot: %q vs %q", gen, v)
										}
									}
									if last != "" && gen != last {
										genChanges.Add(1)
									}
									last = gen
									return nil
								}); err != nil {
									viewErr <- err
									return
								}
							}
							viewErr <- nil
						}()
					}
					for round := 1; round <= 6; round++ {
						if err := db.Update(func(tx *pando.Tx) error {
							tr, err := tx.Tree("t")
							if err != nil {
								return err
							}
							for i := 0; i < 24; i++ {
								if err := tr.Put([]byte(fmt.Sprintf("k/%03d", i)), []byte(fmt.Sprintf("v%d", round))); err != nil {
									return err
								}
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}
						time.Sleep(2 * time.Millisecond)
					}
					for r := 0; r < 3; r++ {
						if err := <-viewErr; err != nil {
							t.Fatal(err)
						}
					}
					// Vacuity guard: at least one reader must have observed
					// the state advance across its snapshots — a schedule
					// that serialized every View between commits would
					// leave the isolation property un-exercised.
					if genChanges.Load() == 0 {
						t.Fatal("no reader observed a generation change; the schedule exercised nothing")
					}
				})
			})
		})
	}
}
