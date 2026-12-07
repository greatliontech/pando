//go:build dst

package pando_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/simulation"
	"time"

	"github.com/greatliontech/pando"
)

// The deterministic-simulation tier: the real engine — mmap, pwrite,
// fsync, flock-free single-process recovery — runs unmodified inside a
// godst simulation bubble on a simulated host filesystem, under BOTH
// crash policies. With CrashTear off, CrashHost tears the filesystem
// back to its durable image (fsync-committed bytes survive
// byte-exactly, everything else is lost). With CrashTear on, power
// loss persists a SUBSET: each dirty page independently reaches the
// platter, does not, or tears at a byte boundary — drawn from the
// run's fault RNG, deterministic per seed. Every recovery invariant
// here is a lower-bound floor plus consistency, so the same
// verifiers must hold under both policies (subset persistence only
// ADDS durability; it must never add inconsistency). A fresh Host
// declaration is the reboot. Seeds vary the goroutine schedule, so a
// seed sweep varies where inside the engine's write path the power
// fails — and, under tear, which bytes it leaves behind.
//
// Run under the godst fork toolchain: scripts/test-dst.sh
// (CGO_ENABLED=0, -tags dst).

const dstPath = "/db.pando"

// dstDiskLatency is the per-operation cost the simulated disk charges
// in every crash schedule. Without it the disk costs no virtual time:
// a sleepless workload completes at t=0 and a crash placed by a sleep
// lands after all of it, so the schedule cuts nothing (dstCut fails
// on exactly that). With it every disk operation advances the clock
// the cut is placed on.
const dstDiskLatency = 50 * time.Microsecond

// dstSlowHost declares the workload host with the disk latency charged.
func dstSlowHost(f func()) { dstSlowHostAt(dstDiskLatency, f) }

// dstSlowHostAt declares the workload host with a chosen per-operation
// disk cost.
func dstSlowHostAt(perOp time.Duration, f func()) {
	simulation.Host("db", func() {
		simulation.SlowDisk("db", perOp)
		f()
	})
}

// dstCut places the power loss at base plus an offset that walks one
// unit of the schedule's progress (span: what one commit, generation,
// or round costs in disk operations at dstDiskLatency), so the seeds
// cut at different operations of the write path rather than the same
// one — with a single writer the clock moves only inside disk
// operations, and a fixed cut time would land before the same
// operation of the same unit on every seed. The offset is stratified
// by the seed's position in the sweep (an even walk of the span, no
// two seeds sharing a stratum) plus a seed-derived jitter inside the
// stratum. It then asserts the cut fell inside [min, n) of the
// schedule's progress: a cut after completion tests nothing, and a cut
// before min misses the era the schedule exists to cover. Logs where
// the cut fell.
func dstCut(t *testing.T, seed uint64, base, span time.Duration, progress func() int64, min, n int64) {
	t.Helper()
	seeds := dstSeeds()
	stratum := span / time.Duration(len(seeds))
	idx := slices.Index(seeds, seed)
	if idx < 0 {
		t.Fatalf("seed %d is not in the sweep", seed)
	}
	offset := time.Duration(idx)*stratum + time.Duration(seed*37)*time.Microsecond%stratum
	time.Sleep(base + offset)
	simulation.CrashHost("db")
	got := progress()
	if got >= n {
		t.Fatalf("the cut landed after the workload completed (%d of %d)", got, n)
	}
	if got < min {
		t.Fatalf("the cut landed at %d, before the era the schedule covers (from %d)", got, min)
	}
	t.Logf("cut at %d of %d", got, n)
}

// dstSim runs f under both crash policies at one seed — the all-lost
// restore and page-granular subset persistence. Every crash test's
// recovery contract is a lower-bound floor plus consistency, so one
// verifier serves both arms; the tear arm's extra persisted bytes may
// only ever move recovery FORWARD, never into inconsistency.
func dstSim(t *testing.T, seed uint64, f func(*testing.T)) {
	for _, tear := range dstTears() {
		// Named on the OUTER t (the bubble's t forbids subtests) so a
		// failure says which policy arm it fell in.
		t.Run(fmt.Sprintf("tear=%v", tear), func(t *testing.T) {
			simulation.TestWith(t, seed, simulation.Options{CrashTear: tear}, f)
		})
	}
}

// dstSeeds returns the bring-up sweep width without a writable global.
func dstSeeds() []uint64 { return []uint64{1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233} }

// dstTears returns the crash-policy axis: all-lost durable-image restore
// and page-granular subset persistence (Options.CrashTear).
func dstTears() []bool { return []bool{false, true} }

type dstViol struct {
	once sync.Once
	err  error
}

func (v *dstViol) record(err error) {
	if err != nil {
		v.once.Do(func() { v.err = err })
	}
}

func (v *dstViol) recordIgnoreClosed(err error) {
	if err != nil && !errors.Is(err, pando.ErrClosed) {
		v.once.Do(func() { v.err = err })
	}
}

func dstInitAtomicPair(tx *pando.Tx, extraTrees ...string) error {
	for _, name := range []string{"t0", "t1"} {
		tr, err := tx.CreateTree(name, pando.TreeConfig{})
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("ep"), []byte("000")); err != nil {
			return err
		}
	}
	for _, name := range extraTrees {
		if _, err := tx.CreateTree(name, pando.TreeConfig{}); err != nil {
			return err
		}
	}
	return nil
}

func dstPutAtomicPair(tx *pando.Tx, epGen *atomic.Int32) error {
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
}

func dstReadAtomicPair(tx *pando.Tx, where string) ([]byte, error) {
	t0, err := tx.Tree("t0")
	if err != nil {
		return nil, err
	}
	t1, err := tx.Tree("t1")
	if err != nil {
		return nil, err
	}
	v0, ok0, err := t0.Get([]byte("ep"))
	if err != nil || !ok0 {
		return nil, fmt.Errorf("%s t0 missing: ok=%v err=%v", where, ok0, err)
	}
	v1, ok1, err := t1.Get([]byte("ep"))
	if err != nil || !ok1 {
		return nil, fmt.Errorf("%s t1 missing: ok=%v err=%v", where, ok1, err)
	}
	if !bytes.Equal(v0, v1) {
		return nil, fmt.Errorf("%s torn ep: %q != %q", where, v0, v1)
	}
	return v0, nil
}

// workload state shared with the crashing root: the engine's
// goroutines publish progress through atomics (bubble memory is one
// space; host identity governs syscalls and scheduling, not loads).
type dstProgress struct {
	committed  atomic.Int64 // highest i whose Update returned
	checkpoint atomic.Int64 // highest i covered by a returned Checkpoint
}

// dstCommitStep is the churn commit body on the workload's tree "t"
// (dstCommitStepOn), shared by the every-commit, anchored, fault,
// maintenance-era and multi-tree schedules; the bulk-load, scoped, and
// reader schedules build their own shapes.
func dstCommitStep(tx *pando.Tx, i int64) error { return dstCommitStepOn(tx, "t", i) }

// dstCommitStepOn is the commit body on a named tree: commit i writes
// k/i = v/i and latest = i, and past the first twenty deletes and
// rewrites k/(i-20) so the retired-page log stays fed and reuse stays
// active while the fault or the cut approaches.
func dstCommitStepOn(tx *pando.Tx, name string, i int64) error {
	tr, err := tx.Tree(name)
	if err != nil {
		return err
	}
	if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte(fmt.Sprintf("v/%d", i))); err != nil {
		return err
	}
	if i > 20 {
		if _, err := tr.Delete([]byte(fmt.Sprintf("k/%06d", i-20))); err != nil {
			return err
		}
		if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i-20)), []byte(fmt.Sprintf("v/%d", i-20))); err != nil {
			return err
		}
	}
	return tr.Put([]byte("latest"), []byte(fmt.Sprintf("%d", i)))
}

// dstWorkload drives dstCommitStep for commits 1..n, publishing
// progress as each returns; in anchored mode a concurrent
// checkpointer runs Checkpoint between batches.
func dstWorkload(db *pando.DB, p *dstProgress, n int, anchored bool) {
	if anchored {
		go func() {
			for {
				before := p.committed.Load()
				if err := db.Checkpoint(context.Background()); err != nil {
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
		err := db.Update(context.Background(), func(tx *pando.Tx) error { return dstCommitStep(tx, i) })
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
		var err error
		s, err = dstVerifyTree(tx, "t", floor, 400)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

// dstVerifyTree audits one recovered tree against its durability
// floor: latest >= floor, every key up to latest intact, nothing past
// the recovered state visible (bounded by cap, the workload's width).
func dstVerifyTree(tx *pando.Tx, name string, floor int64, cap int64) (int64, error) {
	tr, err := tx.Tree(name)
	if err != nil {
		if errors.Is(err, pando.ErrTreeNotFound) && floor == 0 {
			return 0, nil // crashed before the setup commit anchored
		}
		return 0, err
	}
	v, ok, err := tr.Get([]byte("latest"))
	if err != nil {
		return 0, err
	}
	if !ok {
		if floor > 0 {
			return 0, fmt.Errorf("%s: latest missing with durability floor %d", name, floor)
		}
		return 0, nil
	}
	var s int64
	if _, err := fmt.Sscanf(string(v), "%d", &s); err != nil {
		return 0, fmt.Errorf("%s: latest corrupt: %q", name, v)
	}
	if s < floor {
		return 0, fmt.Errorf("%s: recovered state %d below the durability floor %d", name, s, floor)
	}
	for j := int64(1); j <= s; j++ {
		k := []byte(fmt.Sprintf("k/%06d", j))
		v, ok, err := tr.Get(k)
		if err != nil || !ok || string(v) != fmt.Sprintf("v/%d", j) {
			return 0, fmt.Errorf("%s: recovered state %d: %s = %q,%v,%v", name, s, k, v, ok, err)
		}
	}
	// Nothing beyond the recovered state leaks through.
	if _, ok, _ := tr.Get([]byte(fmt.Sprintf("k/%06d", s+1))); ok && s+1 <= cap {
		return 0, fmt.Errorf("%s: key beyond recovered state %d is visible", name, s)
	}
	return s, nil
}

// TestDSTCrashRecoveryEveryCommit: in every-commit sync a returned
// Update is durable — the crash loses nothing accepted. The seed
// varies where inside the write path the power fails.
func TestDSTCrashRecoveryEveryCommit(t *testing.T) {
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstProgress
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(context.Background(), func(tx *pando.Tx) error {
							_, err := tx.CreateTree("t", pando.TreeConfig{})
							return err
						}); err != nil {
							return
						}
						dstWorkload(db, &p, 400, false)
					}()
				})
				// One every-commit commit: page writes, the data barrier, the
				// slot write, its barrier.
				dstCut(t, seed, 50*time.Millisecond, 6*dstDiskLatency, p.committed.Load, 0, 400)
				simulation.Host("db", func() {
					// Every returned Update survives: the floor is the
					// last accepted commit.
					s := dstVerify(t, p.committed.Load(), false)
					t.Logf("recovered %d", s)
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
	for si, seed := range dstSeeds() {
		// Rotate the flush policy by seed: sidecar spills intercept
		// fills before the fullest-band check, so each variant needs
		// its own crash-schedule coverage — the zero-policy default,
		// sidecar spills with full drains, and fullest-band drains.
		cfg := pando.TreeConfig{Branch: pando.BranchBuffered}
		switch si % 4 {
		case 1:
			cfg = pando.TreeConfig{Branch: pando.BranchBuffered, BufferFence: true, SidecarDepth: 1}
		case 2:
			cfg = pando.TreeConfig{Branch: pando.BranchBuffered, BufferFence: true, Drain: pando.DrainFullest}
		case 3:
			// The sidecar-chain shape: crash schedules over spill
			// chains (deep per-tree buffering).
			cfg = pando.TreeConfig{Branch: pando.BranchBuffered, BufferFence: true, SidecarDepth: 4}
		}
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstProgress
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{Anchored: true, MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(context.Background(), func(tx *pando.Tx) error {
							// Buffered with a flush policy: drain
							// cascades, spills, and fullest-band
							// drains ride the same crash schedules as
							// everything else.
							_, err := tx.CreateTree("t", cfg)
							return err
						}); err != nil {
							return
						}
						dstWorkload(db, &p, 400, true)
					}()
				})
				// One anchored commit: page writes only; the checkpointer's
				// barriers interleave.
				dstCut(t, seed, 50*time.Millisecond, 4*dstDiskLatency, p.committed.Load, 0, 400)
				simulation.Host("db", func() {
					s := dstVerify(t, p.checkpoint.Load(), true)
					t.Logf("recovered %d, checkpointed %d", s, p.checkpoint.Load())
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
	for _, seed := range dstSeeds()[:6] {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				simulation.Host("db", func() {
					db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					defer db.Close()
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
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
						if err := db.Update(context.Background(), func(tx *pando.Tx) error {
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

// TestDSTBulkLoadUnderCrash: repeated bulk loads (each replacing the
// tree with generation g's contents, plus a "gen" marker put in the
// same commit) under crash schedules. Recovery lands on a whole
// generation — every key of gen g present with gen g's values, no key
// of any other generation visible — never a torn build: an in-flight
// load is unreferenced until its commit's root swap, exercising the
// real fallocate + mprotect map-write window path under simulated
// crash/tear policies.
func TestDSTBulkLoadUnderCrash(t *testing.T) {
	const perGen = 3000
	gen := func(g int64) ([]string, func(string) string) {
		keys := make([]string, 0, perGen)
		for i := 0; i < perGen; i++ {
			keys = append(keys, fmt.Sprintf("g%03d/%06d", g, i))
		}
		return keys, func(k string) string { return fmt.Sprintf("v/%d/%s", g, k) }
	}
	// Vacuity witness: the schedules must reach committed generations,
	// or the sweep proves nothing about torn builds.
	var maxGen atomic.Int64
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var committed atomic.Int64
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(context.Background(), func(tx *pando.Tx) error {
							_, err := tx.CreateTree("t", pando.TreeConfig{})
							return err
						}); err != nil {
							return
						}
						for g := int64(1); g <= 40; g++ {
							keys, val := gen(g)
							i := 0
							var kb, vb []byte
							src := func() ([]byte, []byte, bool, error) {
								if i == len(keys) {
									return nil, nil, false, nil
								}
								kb = append(kb[:0], keys[i]...)
								vb = append(vb[:0], val(keys[i])...)
								i++
								return kb, vb, true, nil
							}
							if err := db.Update(context.Background(), func(tx *pando.Tx) error {
								tr, err := tx.Tree("t")
								if err != nil {
									return err
								}
								if err := tr.Load(src); err != nil {
									return err
								}
								return tr.Put([]byte("gen"), []byte(fmt.Sprintf("%d", g)))
							}); err != nil {
								return
							}
							committed.Store(g)
						}
					}()
				})
				// One bulk-loaded generation: fallocate + mprotect map-write
				// window for the leaf/branch build, slab writes for registry
				// and RPL, then the commit's barriers and meta slot.
				dstCut(t, seed, 5*time.Millisecond, 8*dstDiskLatency, committed.Load, 0, 40)
				simulation.Host("db", func() {
					db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					if err != nil {
						t.Fatalf("recovery failed: %v", err)
					}
					defer db.Close()
					floor := committed.Load()
					if err := db.View(func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							if errors.Is(err, pando.ErrTreeNotFound) && floor == 0 {
								return nil
							}
							return err
						}
						v, ok, err := tr.Get([]byte("gen"))
						if err != nil {
							return err
						}
						var g int64
						if ok {
							if _, err := fmt.Sscanf(string(v), "%d", &g); err != nil {
								return fmt.Errorf("gen marker corrupt: %q", v)
							}
						}
						if g < floor {
							return fmt.Errorf("recovered gen %d below the durability floor %d", g, floor)
						}
						if g > maxGen.Load() {
							maxGen.Store(g)
						}
						// The tree holds exactly gen g's keys with gen g's
						// values (plus the marker); a scan proves no other
						// generation leaks.
						keys, val := gen(g)
						c := tr.Cursor()
						i := 0
						for ok := c.First(); ok; ok = c.Next() {
							if string(c.Key()) == "gen" {
								continue
							}
							if g == 0 {
								return fmt.Errorf("key %q visible with no generation committed", c.Key())
							}
							if i >= len(keys) || string(c.Key()) != keys[i] {
								return fmt.Errorf("gen %d: scan diverges at %d: %q", g, i, c.Key())
							}
							cv, err := c.Value()
							if err != nil || string(cv) != val(keys[i]) {
								return fmt.Errorf("gen %d: value at %q: %q %v", g, c.Key(), cv, err)
							}
							i++
						}
						if c.Err() != nil {
							return c.Err()
						}
						if g > 0 && i != len(keys) {
							return fmt.Errorf("gen %d: %d of %d keys recovered", g, i, len(keys))
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				})
			})
		})
	}
	if maxGen.Load() < 2 {
		t.Fatalf("vacuous sweep: highest recovered generation %d", maxGen.Load())
	}
}

// dstScopedProgress: per-tree accepted and checkpoint-covered floors
// for the scoped-parallel workload.
type dstScopedProgress struct {
	committed  [2]atomic.Int64
	checkpoint [2]atomic.Int64
}

// dstScopedWorkload runs rounds that CONSTRUCT the shape under test: a
// stall update holds the committer while two disjoint scoped writers
// and a Checkpoint enqueue together, so they land in one partitioned
// batch with the checkpoint riding it. The checkpoint floor advances
// only on rounds whose partitioning is confirmed by the stats delta —
// a split checkpoint still anchors, but the floor stays conservative
// so the recovery bound witnesses exactly the partitioned rider.
func dstScopedWorkload(db *pando.DB, p *dstScopedProgress, rounds int) {
	names := [2]string{"a", "b"}
	for i := int64(1); i <= int64(rounds); i++ {
		st := db.Stats()
		slowStarted := make(chan struct{})
		var wg sync.WaitGroup
		var errs [4]error
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[0] = db.Update(context.Background(), func(tx *pando.Tx) error {
				close(slowStarted)
				time.Sleep(2 * time.Millisecond)
				return nil
			})
		}()
		select {
		case <-slowStarted:
		case <-time.After(time.Second):
			return // crashed before the stall ran
		}
		for w := 0; w < 2; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				errs[1+w] = db.UpdateScoped(context.Background(), []string{names[w]}, func(tx *pando.Tx) error {
					tr, err := tx.Tree(names[w])
					if err != nil {
						return err
					}
					if err := tr.Put([]byte(fmt.Sprintf("k/%06d", i)), []byte(fmt.Sprintf("v/%d", i))); err != nil {
						return err
					}
					return tr.Put([]byte("latest"), []byte(fmt.Sprintf("%d", i)))
				})
			}(w)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[3] = db.Checkpoint(context.Background())
		}()
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return // crash mid-flight
			}
		}
		for w := 0; w < 2; w++ {
			p.committed[w].Store(i)
		}
		// The floor advances only when the round's shape is proven:
		// exactly two batches (the solo stall, then one combined batch)
		// of which one partitioned — so a, b, AND the checkpoint shared
		// the partitioned batch and the rider anchored round i. A
		// ParallelBatches delta alone would also count a split like
		// {ckpt} then {a,b}, whose anchor covers only round i-1 —
		// advancing the floor there fails recovery with no engine bug.
		st2 := db.Stats()
		if st2.Batches-st.Batches == 2 && st2.ParallelBatches > st.ParallelBatches {
			for w := 0; w < 2; w++ {
				p.checkpoint[w].Store(i)
			}
		}
	}
}

// TestDSTScopedAnchoredBound: the checkpoint rider through PARTITIONED
// batches — in anchored sync, a Checkpoint that returned from a batch
// whose scoped updates applied in parallel bounds the crash: each tree
// recovers to a state at or past the confirmed per-tree floor. A rider
// dropped on the partitioned path (or a fold that loses a group's
// writes) recovers below the floor.
func TestDSTScopedAnchoredBound(t *testing.T) {
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstScopedProgress
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{Anchored: true, MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(context.Background(), func(tx *pando.Tx) error {
							for _, n := range []string{"a", "b"} {
								if _, err := tx.CreateTree(n, pando.TreeConfig{}); err != nil {
									return err
								}
							}
							return nil
						}); err != nil {
							return
						}
						dstScopedWorkload(db, &p, 200)
					}()
				})
				// One scoped round: the stall update, two scoped writers, the
				// checkpoint.
				dstCut(t, seed, 50*time.Millisecond, 48*dstDiskLatency, p.committed[0].Load, 0, 200)
				simulation.Host("db", func() {
					db, err := pando.Open(dstPath, pando.Options{Anchored: true, MaxSize: 1 << 26})
					if err != nil {
						t.Fatalf("recovery failed: %v", err)
					}
					defer db.Close()
					if q := db.Stats().Quarantined; q != 0 {
						t.Fatalf("crash alone quarantined %d segments", q)
					}
					// Vacuity guard: every observed schedule confirms
					// every completed round, so a zero floor means the
					// gate (or the workload) broke and the rider
					// witness is silently disabled — fail loudly
					// rather than pass vacuously.
					if p.committed[0].Load() > 0 && p.checkpoint[0].Load() == 0 {
						t.Fatal("no round confirmed a partitioned checkpoint batch: the rider witness is vacuous")
					}
					if err := db.View(func(tx *pando.Tx) error {
						for w, name := range [2]string{"a", "b"} {
							s, err := dstVerifyTree(tx, name, p.checkpoint[w].Load(), 200)
							if err != nil {
								return err
							}
							// Upper bound: nothing beyond the accepted
							// rounds (plus at most the in-flight round
							// published before its acceptance returned)
							// can be durable.
							if c := p.committed[w].Load(); s > c+1 {
								return fmt.Errorf("%s: recovered state %d beyond accepted %d", name, s, c)
							}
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

// TestDSTMaintenanceCrash: maintenance under power loss — a workload
// churns while compaction steps (relocation + frontier release) and
// sweeps run between batches; the crash tears the schedule anywhere,
// including mid-release (ftruncate) and mid-relocation. Recovery must
// land on a consistent state at or past the durability floor, with
// zero quarantined residue introduced by maintenance itself.
func TestDSTMaintenanceCrash(t *testing.T) {
	for si, seed := range dstSeeds() {
		// Odd seeds run ANCHORED: releases and frontier shrinks become
		// durable only at checkpoint slots, and the crash must never
		// recover a state whose ledger and frontier disagree (a
		// released page reachable, or an allocation beyond the file).
		anchored := si%2 == 1
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstProgress
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{Anchored: anchored, MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(context.Background(), func(tx *pando.Tx) error {
							_, err := tx.CreateTree("t", pando.TreeConfig{})
							return err
						}); err != nil {
							return
						}
						// A long-lived snapshot pinned early must
						// stay stable through churn, compaction, and
						// releases until it closes mid-run; the cut
						// lands past the close, in the era where
						// compaction and release run unpinned again.
						var pinned *pando.Snapshot
						var pinnedAt int64
						// Maintenance interleaves with the churn
						// explicitly (simulated time advances only at
						// sleeps, so a timer goroutine would never
						// overlap the sleepless workload): every 20
						// commits, a compaction step and a sweep run,
						// and a short sleep hands the scheduler a
						// crash window inside the maintenance era.
						for i := int64(1); i <= 4000; i++ {
							err := db.Update(context.Background(), func(tx *pando.Tx) error { return dstCommitStep(tx, i) })
							if err != nil {
								return // crash mid-flight
							}
							if !anchored {
								p.committed.Store(i)
							}
							if i == 200 {
								pinned, err = db.Snapshot()
								if err != nil {
									return
								}
								pinnedAt = i
							}
							if i%20 == 0 {
								if _, err := db.CompactStep(context.Background(), 64); err != nil {
									return
								}
								if _, err := db.SweepLeaked(context.Background()); err != nil {
									return
								}
								if anchored {
									// CompactStep's tail checkpointed:
									// everything up to i is durable now.
									p.committed.Store(i)
								}
								if pinned != nil {
									// The pinned state answers with its
									// own latest, regardless of churn.
									err := pinned.View(func(tx *pando.Tx) error {
										tr, err := tx.Tree("t")
										if err != nil {
											return err
										}
										v, ok, err := tr.Get([]byte("latest"))
										if err != nil || !ok || string(v) != fmt.Sprintf("%d", pinnedAt) {
											return fmt.Errorf("pinned latest = %q,%v,%v want %d", v, ok, err, pinnedAt)
										}
										return nil
									})
									if err != nil {
										panic(err) // fails the seed loudly inside the bubble
									}
									if i >= 400 {
										_ = pinned.Close()
										pinned = nil
									}
								}
								time.Sleep(time.Millisecond)
							}
						}
					}()
				})
				// One maintenance batch at its slower (unanchored) cost:
				// twenty commits, a compaction step, a sweep; the cut must
				// fall past the snapshot's close at 400.
				dstCut(t, seed, 200*time.Millisecond, 160*dstDiskLatency, p.committed.Load, 400, 4000)
				simulation.Host("db", func() {
					db, err := pando.Open(dstPath, pando.Options{Anchored: anchored, MaxSize: 1 << 26})
					if err != nil {
						t.Fatalf("recovery failed: %v", err)
					}
					defer db.Close()
					if q := db.Stats().Quarantined; q != 0 {
						t.Fatalf("maintenance-era crash quarantined %d segments", q)
					}
					if err := db.View(func(tx *pando.Tx) error {
						_, err := dstVerifyTree(tx, "t", p.committed.Load(), 4000)
						return err
					}); err != nil {
						t.Fatal(err)
					}
					// The recovered engine still sweeps clean: nothing
					// the crash orphaned escapes the reachability
					// argument (a stale relocation target is exactly a
					// leaked page the sweep must re-enter).
					swept, err := db.SweepLeaked(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					_ = swept // any count is legal; the sweep itself must succeed
					if _, err := db.CompactStep(context.Background(), 64); err != nil {
						t.Fatal(err)
					}
					if err := db.View(func(tx *pando.Tx) error {
						_, err := dstVerifyTree(tx, "t", p.committed.Load(), 4000)
						return err
					}); err != nil {
						t.Fatal(err)
					}
				})
			})
		})
	}
}

// TestDSTMixedGeometry: crash recovery over a MIXED-geometry tree set
// — node sizes 1x, 2x, and 4x the unit in one database, every update
// writing all three under one commit. Recovery must land each tree on
// the same consistent prefix at or past the accepted floor: a torn
// multi-unit frame, a digest at the wrong granularity, or a
// mis-framed read all surface here as recovery or read failures.
func TestDSTMixedGeometry(t *testing.T) {
	names := []string{"g0", "g1", "g2"}
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstProgress
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(context.Background(), func(tx *pando.Tx) error {
							for e, n := range names {
								if _, err := tx.CreateTree(n, pando.TreeConfig{NodeSize: pando.NodeSize(e)}); err != nil {
									return err
								}
							}
							return nil
						}); err != nil {
							return
						}
						for i := int64(1); i <= 300; i++ {
							err := db.Update(context.Background(), func(tx *pando.Tx) error {
								for _, n := range names {
									if err := dstCommitStepOn(tx, n, i); err != nil {
										return err
									}
								}
								return nil
							})
							if err != nil {
								return // crashed underneath us
							}
							p.committed.Store(i)
						}
					}()
				})
				// One mixed-geometry commit: three trees' page writes at 4, 8,
				// and 16 KiB frame sizes, plus the barriers.
				dstCut(t, seed, 50*time.Millisecond, 12*dstDiskLatency, p.committed.Load, 0, 300)
				simulation.Host("db", func() {
					db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					if err != nil {
						t.Fatalf("recovery failed: %v", err)
					}
					defer db.Close()
					floor := p.committed.Load()
					if err := db.View(func(tx *pando.Tx) error {
						for _, n := range names {
							if _, err := dstVerifyTree(tx, n, floor, 300); err != nil {
								return err
							}
						}
						// The recovered registry enumerates exactly the
						// trees the crashed run created — the same
						// state the reads above observed.
						got, err := tx.Trees(nil, nil)
						if err != nil {
							return err
						}
						// The creating commit is atomic: the recovered
						// registry names all of them or none.
						if !slices.Equal(got, names) && (floor > 0 || len(got) != 0) {
							return fmt.Errorf("recovered enumeration %q, want %q or none", got, names)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					// The recovered image also sweeps clean: no live
					// multi-unit frame's tail reads as leaked. swept==0
					// is exact HERE (unlike the maintenance-crash arm's
					// any-count contract): no maintenance ran, so a
					// crash alone cannot orphan pages — anything swept
					// is a live unit misread as leaked.
					if swept, err := db.SweepLeaked(context.Background()); err != nil || swept != 0 {
						t.Fatalf("post-recovery sweep: swept=%d err=%v", swept, err)
					}
				})
			})
		})
	}
}

// TestDSTMixedGeometryDeleteRangeAndDefragCrash exercises all 5 frame sizes
// (NodeSizeExp 0..4 = 4, 8, 16, 32, and 64 KiB, mixing plain and BranchBuffered
// layouts) inside one store while interleaving Put, DeleteRange, and DefragStep
// across power-loss tears.
func TestDSTMixedGeometryDeleteRangeAndDefragCrash(t *testing.T) {
	names := []string{"g0", "g1", "g2", "g3", "g4"}
	for _, seed := range []uint64{1, 8, 34, 144} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var committed atomic.Int64
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{MaxSize: 128 << 20}, func(tx *pando.Tx) error {
							for e, name := range names {
								cfg := pando.TreeConfig{
									NodeSize: pando.NodeSize(e),
									Leaf:     pando.LeafSegregated,
									Branch:   pando.BranchSegregated,
								}
								if e%2 == 1 {
									cfg.Branch = pando.BranchBuffered
									cfg.BufferFence = true
									cfg.SidecarDepth = 1
								}
								if _, err := tx.CreateTree(name, cfg); err != nil {
									return err
								}
							}
							return nil
						})
						if err != nil {
							return
						}

						for step := int64(1); step <= 120; step++ {
							if err := db.Update(context.Background(), func(tx *pando.Tx) error {
								for _, name := range names {
									tr, err := tx.Tree(name)
									if err != nil {
										return err
									}
									// Insert 2 permanent epoch keys + 2 transient range-deleted keys.
									for j := 0; j < 2; j++ {
										if err := tr.Put([]byte(fmt.Sprintf("keep/%04d/%d", step, j)), bytes.Repeat([]byte{'K'}, 256)); err != nil {
											return err
										}
										if err := tr.Put([]byte(fmt.Sprintf("tmp/%04d/%d", step, j)), bytes.Repeat([]byte{'T'}, 384)); err != nil {
											return err
										}
									}
									if step%3 == 0 {
										lo := fmt.Sprintf("tmp/%04d/", step-2)
										hi := fmt.Sprintf("tmp/%04d/", step+1)
										if err := tr.DeleteRange([]byte(lo), []byte(hi)); err != nil {
											return err
										}
									}
									if err := tr.Put([]byte("epoch"), []byte(fmt.Sprintf("%d", step))); err != nil {
										return err
									}
								}
								return nil
							}); err != nil {
								return
							}
							committed.Store(step)

							if step%5 == 0 {
								if _, err := db.DefragStep(context.Background(), 32); err != nil {
									return
								}
								time.Sleep(500 * time.Microsecond)
							}
						}
					}()
				})

				dstCut(t, seed, 80*time.Millisecond, 32*dstDiskLatency, committed.Load, 3, 120)

				simulation.Host("db", func() {
					rdb, err := pando.Open(dstPath, pando.Options{MaxSize: 128 << 20})
					if err != nil {
						t.Fatalf("post-crash Open: %v", err)
					}
					defer rdb.Close()

					rep, err := rdb.Scrub(context.Background())
					if err != nil || len(rep.Faults) != 0 {
						t.Fatalf("post-crash Scrub = (%+v, %v)", rep, err)
					}
					if swept, err := rdb.SweepLeaked(context.Background()); err != nil || swept != 0 {
						t.Fatalf("post-crash SweepLeaked = (%d, %v), want (0, nil)", swept, err)
					}

					floor := committed.Load()
					if err := rdb.View(func(tx *pando.Tx) error {
						var commonEpoch int64 = -1
						for _, name := range names {
							tr, err := tx.Tree(name)
							if err != nil {
								return err
							}
							ev, ok, err := tr.Get([]byte("epoch"))
							if err != nil || !ok {
								return fmt.Errorf("%s epoch = (%q, %v, %v)", name, ev, ok, err)
							}
							var got int64
							if _, err := fmt.Sscanf(string(ev), "%d", &got); err != nil {
								return err
							}
							if got < floor || got > floor+1 {
								return fmt.Errorf("%s recovered epoch %d outside [%d, %d]", name, got, floor, floor+1)
							}
							if commonEpoch == -1 {
								commonEpoch = got
							} else if got != commonEpoch {
								return fmt.Errorf("multi-tree atomicity broken: %s=%d != %d", name, got, commonEpoch)
							}
							for s := int64(1); s <= got; s++ {
								if _, ok, err := tr.Get([]byte(fmt.Sprintf("keep/%04d/0", s))); err != nil || !ok {
									return fmt.Errorf("%s missing keep/%04d/0: ok=%v err=%v", name, s, ok, err)
								}
							}
							// Every completed step%3 DeleteRange at or below got must have erased its tmp window!
							for s := int64(3); s <= got; s += 3 {
								for victim := s - 2; victim <= s; victim++ {
									if _, ok, err := tr.Get([]byte(fmt.Sprintf("tmp/%04d/0", victim))); err != nil || ok {
										return fmt.Errorf("%s retained deleted tmp/%04d/0: ok=%v err=%v", name, victim, ok, err)
									}
								}
							}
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
