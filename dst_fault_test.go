//go:build dst

package pando_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/simulation"
	"time"

	"github.com/greatliontech/pando"
)

// The disk-fault schedules: the real engine under godst's disk
// faults — writeback failure (the fsyncgate shape: every fsync under
// the fault returns EIO and, as Linux does, drops the file's dirty
// pages from the writeback set, so a later sync that succeeds has
// nothing of theirs to write), whole-disk and per-file operation
// failure, silent platter corruption, and a full disk. Each
// schedule's verdict is its pin: a demonstrated fault stays red until
// the engine's response lands.

// dstFaultProgress is dstProgress plus the count of Updates and
// Checkpoints that failed under an injected fault — the schedules'
// evidence that the fault reached a barrier.
type dstFaultProgress struct {
	dstProgress
	faults          atomic.Int64
	retrySeq        atomic.Int64 // the commit seq the same-boot reopen recovered
	wrongAnswer     atomic.Int64 // a step whose answer was not the contract's (0 = none)
	reopenErr       atomic.Pointer[error]
	committedAtLast atomic.Int64 // progress when the last fault or failed operation was seen
}

// dstWorkloadThroughFaults is dstWorkload over commits [from, n] for
// schedules that inject a
// writeback fault mid-run: an Update or Checkpoint that fails under
// the fault is retried rather than ending the workload, so the
// engine's behavior AFTER a failed barrier — the retried checkpoint,
// the next commit over units the failed batch touched — is what the
// schedule exercises. Progress counts only returned successes, so the
// verifier's floor is exactly what the engine promised durable.
// The fault is armed from inside the workload at commit faultAt (a
// concurrent goroutine that yields a seed-varied number of times
// first, so across seeds it lands at different points of the write
// path — between a commit's data barrier and its slot barrier
// included) and healed healAfter commits later.
func dstWorkloadThroughFaults(db *pando.DB, p *dstFaultProgress, from, n int64, anchored bool, stop <-chan struct{}, faultAt, healAfter int64, yields int) {
	if anchored {
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				before := p.committed.Load()
				if err := db.Checkpoint(context.Background()); err != nil {
					if errors.Is(err, pando.ErrClosed) {
						return
					}
					p.faults.Add(1)
					time.Sleep(time.Millisecond) // failed under the fault: retry
					continue
				}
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
	attempts := int64(0)
	for i := from; i <= n; i++ {
		select {
		case <-stop:
			return
		default:
		}
		if faultAt > 0 && i == faultAt && attempts == 0 {
			go func() {
				for k := 0; k < yields; k++ {
					runtime.Gosched()
				}
				simulation.FailWriteback("db")
			}()
		}
		if faultAt > 0 && i == faultAt+healAfter && attempts == 0 {
			simulation.HealWriteback("db")
		}
		attempts++
		err := db.Update(context.Background(), func(tx *pando.Tx) error { return dstCommitStep(tx, i) })
		if err != nil {
			if errors.Is(err, pando.ErrClosed) {
				return
			}
			p.faults.Add(1)
			if healAfter >= 1<<30 {
				return // the caller ends the engine's use under the fault
			}
			if attempts > 50 {
				// The fault is still up (the heal point is ahead of
				// this commit): heal now rather than spin forever.
				simulation.HealWriteback("db")
			}
			i-- // failed under the fault: retry the same commit
			time.Sleep(time.Millisecond)
			continue
		}
		attempts = 0
		p.committed.Store(i)
	}
}

// TestDSTAnchoredCheckpointAfterFailedBarrier: in anchored sync,
// commits publish unsynced and a Checkpoint's data barrier fails
// under a writeback fault. The engine must refuse every checkpoint,
// read, and write from then on — healed or not — and Close must
// report the fault; a same-boot reopen recovers the last returned
// checkpoint's anchor and serves again; power then fails inside the
// resumed workload, and recovery lands at or past that anchor. A
// retried checkpoint that returned success would have sealed dropped
// pages under a durable meta (REQ-format-failed-barrier).
func TestDSTAnchoredCheckpointAfterFailedBarrier(t *testing.T) {
	var runs, faulted atomic.Int64 // across the sweep: the pulse must land inside a barrier somewhere
	defer dstEraWitness(t, &runs, &faulted, int64(2*len(dstSeeds())), "on a barrier under the writeback pulse")
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				runs.Add(1)
				var p dstFaultProgress
				stop := make(chan struct{})
				retried := make(chan struct{})
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{Anchored: true, MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(context.Background(), func(tx *pando.Tx) error {
							_, err := tx.CreateTree("t", pando.TreeConfig{})
							return err
						}); err != nil {
							return
						}
						// Phase one commits with no checkpointer, so the
						// checkpoint issued under the fault has unanchored
						// state to barrier — a no-op checkpoint would return
						// nil without touching the disk and prove nothing.
						n1 := int64(30 + seed%40)
						dstWorkloadThroughFaults(db, &p, 1, n1, false, stop, 0, 0, 0)
						// One checkpoint returns: the anchor the engine
						// must recover, whatever happens next.
						if err := db.Checkpoint(context.Background()); err != nil {
							return
						}
						p.checkpoint.Store(p.committed.Load())
						dstWorkloadThroughFaults(db, &p, n1+1, n1+10, false, stop, 0, 0, 0)
						// The failed barrier: every fsync under the fault
						// returns EIO and — as Linux does — drops the file's
						// dirty pages from the writeback set. The engine
						// must refuse from here on, healed or not: a retry
						// that returned success would seal a state the
						// platter never held.
						simulation.FailWriteback("db")
						if err := db.Checkpoint(context.Background()); err == nil {
							simulation.HealWriteback("db")
							return // no barrier failed: the guard reports it
						}
						p.faults.Add(1)
						simulation.HealWriteback("db")
						if err := db.Checkpoint(context.Background()); !errors.Is(err, pando.ErrFaulted) {
							p.wrongAnswer.Store(1)
							return
						}
						if err := db.View(func(*pando.Tx) error { return nil }); !errors.Is(err, pando.ErrFaulted) {
							p.wrongAnswer.Store(2)
							return
						}
						if err := db.Close(); !errors.Is(err, pando.ErrFaulted) {
							p.wrongAnswer.Store(3)
							return
						}
						// The same boot: the reopen recovers the anchor the
						// returned checkpoint made durable, and serves again.
						db, err = pando.Open(dstPath, pando.Options{Anchored: true, MaxSize: 1 << 26})
						if err != nil {
							p.wrongAnswer.Store(4)
							return
						}
						if sn, err := db.Snapshot(); err == nil {
							p.retrySeq.Store(int64(sn.Seq()))
							sn.Close()
						}
						// The commits after the returned checkpoint were
						// unanchored and are gone with the fault: the
						// workload resumes from the anchor it recovered.
						p.committed.Store(n1)
						close(retried)
						// Phase two: the checkpointer runs again; the cut
						// lands somewhere inside it.
						dstWorkloadThroughFaults(db, &p, n1+1, 400, true, stop, 0, 0, 0)
					}()
				})
				// Power fails a seed-varied moment after the retried
				// checkpoint returned — with commits since it possibly
				// in flight, exactly the anchored bound's shape.
				select {
				case <-retried:
				case <-time.After(5 * time.Second):
				}
				time.Sleep(time.Duration(seed%5) * time.Millisecond)
				close(stop)
				simulation.CrashHost("db")
				if w := p.wrongAnswer.Load(); w != 0 {
					t.Fatalf("step %d after the failed barrier did not answer the contract (1 checkpoint, 2 view, 3 close, 4 reopen)", w)
				}
				simulation.Host("db", func() {
					dstVerify(t, p.checkpoint.Load(), true)
				})
				t.Logf("same-boot reopen recovered seq %d", p.retrySeq.Load())
				t.Logf("committed %d, checkpointed %d, failed barriers %d", p.committed.Load(), p.checkpoint.Load(), p.faults.Load())
				faulted.Add(p.faults.Load())
			})
		})
	}
}

// TestDSTEveryCommitReopenAfterFailedBarrier: in every-commit sync a
// batch's barrier fails under a writeback fault — at the data barrier
// or, on the seeds where the fault lands between the two, at the slot
// barrier after the data barrier returned — and the batch is aborted;
// the engine is closed WHILE THE FAULT IS UP and reopened in the same
// boot after the heal (the page cache survives a process, not a
// power loss), so a slot the platter never received is what the
// reopen finds; commits continue and power fails. Recovery must be
// consistent and at or past every returned commit: the reopen made
// the adopted slot durable (REQ-format-adopted-meta), so the units
// that state freed and the next commits reused are never the
// platter's live pages.
func TestDSTEveryCommitReopenAfterFailedBarrier(t *testing.T) {
	var runs, faulted atomic.Int64
	defer dstEraWitness(t, &runs, &faulted, int64(2*len(dstSeeds())), "on an every-commit barrier under the writeback pulse")
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				runs.Add(1)
				var p dstFaultProgress
				stop := make(chan struct{})
				reopened := make(chan struct{})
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
						// The fault is armed at a seed-chosen commit and
						// never healed by the workload: the first failed
						// batch ends the process's use of the engine.
						dstWorkloadThroughFaults(db, &p, 1, 120, false, stop, int64(30+seed%40), 1<<30, int(seed%13))
						// The same boot, the fault still up: close (the
						// cache keeps whatever the failed barrier dropped),
						// heal, reopen, keep committing.
						_ = db.Close()
						simulation.HealWriteback("db")
						db, err = pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
						if err != nil {
							p.wrongAnswer.Store(4)
							return
						}
						close(reopened)
						dstWorkloadThroughFaults(db, &p, p.committed.Load()+1, 400, false, stop, 0, 0, 0)
					}()
				})
				select {
				case <-reopened:
				case <-time.After(2 * time.Second):
				}
				time.Sleep(40 * time.Millisecond)
				close(stop)
				simulation.CrashHost("db")
				if w := p.wrongAnswer.Load(); w != 0 {
					t.Fatalf("the same-boot reopen under the healed fault failed (step %d)", w)
				}
				simulation.Host("db", func() {
					dstVerify(t, p.committed.Load(), false)
				})
				t.Logf("committed %d, failed barriers %d", p.committed.Load(), p.faults.Load())
				faulted.Add(p.faults.Load())
			})
		})
	}
}

// dstReopen reopens the store in the same boot, retrying while the
// medium is still failing: Open barriers the slot it adopts and refuses
// under an active fault, which is the contract, not a failure of the
// schedule. Returns nil when the fault outlasts the attempts.
//
// The reopened store sets the floors, bounded on both sides by what
// the workload returned. It may serve PAST the last returned state —
// by exactly the faulted step: every-commit, the commit whose slot
// reached the cache is adopted and made durable (REQ-format-adopted-
// meta); anchored, the faulted checkpoint covered the returned
// commits and no more — so the floors rise to what it serves and a
// reopen that failed to make its slot durable cannot hide behind a
// lower one, while a state above that bound is one no returned step
// produced (a discarded batch's meta published). It may never serve
// BELOW a returned state — every-commit: below the last returned
// commit; anchored: below the last returned checkpoint — and a reopen
// that does is a wrong answer, not a floor to resume from (a driver
// resuming from it would re-commit the lost keys byte-identical and
// heal the loss unseen). In anchored mode the returned-but-unanchored
// commits are legitimately gone, so committed drops to what the store
// serves; a store recovered from before the tree's own (unanchored)
// creation serves state 0 — owed only while no checkpoint returned —
// and the tree is recreated so the driver can resume from 1.
func dstReopen(p *dstFaultProgress, anchored bool) *pando.DB {
	var last error
	prior := p.committed.Load()
	upper := prior + 1 // every-commit: the faulted commit may be adopted
	if anchored {
		upper = prior // the faulted checkpoint covered the returned commits, no more
	}
	for attempt := 0; attempt < 200; attempt++ {
		db, err := pando.Open(dstPath, pando.Options{Anchored: anchored, MaxSize: 1 << 26})
		if err != nil {
			last = err
			time.Sleep(time.Millisecond)
			continue
		}
		latest, hasTree, rerr := dstLatest(db)
		switch {
		case rerr != nil:
			p.wrongAnswer.CompareAndSwap(0, 9) // the reopened store refused a read
			return db
		case !hasTree && (!anchored || p.checkpoint.Load() > 0):
			p.wrongAnswer.CompareAndSwap(0, 7) // the tree's creation had returned (every-commit) or been anchored
			return db
		case anchored && latest < p.checkpoint.Load(), !anchored && latest < prior:
			p.wrongAnswer.CompareAndSwap(0, 7)
			return db
		case latest > upper:
			p.wrongAnswer.CompareAndSwap(0, 8)
			return db
		}
		if !hasTree {
			if err := db.Update(context.Background(), func(tx *pando.Tx) error {
				_, err := tx.CreateTree("t", pando.TreeConfig{})
				return err
			}); err != nil {
				last = err
				_ = db.Close()
				time.Sleep(time.Millisecond)
				continue
			}
		}
		if anchored {
			p.checkpoint.Store(latest)
		}
		p.committed.Store(latest)
		return db
	}
	p.reopenErr.Store(&last)
	return nil
}

// dstLatest reads the store's latest commit index (0 when no commit
// is served) and whether the workload's tree exists; an error other
// than the tree's absence is the store refusing the read.
func dstLatest(db *pando.DB) (latest int64, hasTree bool, err error) {
	err = db.View(func(tx *pando.Tx) error {
		tr, err := tx.Tree("t")
		if errors.Is(err, pando.ErrTreeNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		hasTree = true
		v, ok, err := tr.Get([]byte("latest"))
		if err != nil {
			return err
		}
		if ok {
			fmt.Sscanf(string(v), "%d", &latest)
		}
		return nil
	})
	return latest, hasTree, err
}

// dstReopeningWorkload commits [1, n] through whatever the disk does,
// in either sync mode. A commit that fails with the medium's EIO (a
// failed data barrier in every-commit sync, a failed page write in
// either) retries after a short sleep; the fault (ErrFaulted — a
// failed slot write or barrier, or in anchored sync a failed
// checkpoint barrier) closes the engine and reopens it in the same
// boot, then resumes from what the reopen serves (dstReopen sets the
// floors); any other error is a wrong answer. Anchored: an inline
// Checkpoint every five commits anchors them and may answer only nil
// or the fault. Progress counts only returned commits.
func dstReopeningWorkload(db *pando.DB, p *dstFaultProgress, n int64, anchored bool) {
	i := int64(1)
	for i <= n {
		err := db.Update(context.Background(), func(tx *pando.Tx) error { return dstCommitStep(tx, i) })
		if err == nil {
			p.committed.Store(i)
			i++
			if anchored && i%5 == 0 {
				before := p.committed.Load()
				switch cerr := db.Checkpoint(context.Background()); {
				case cerr == nil:
					p.checkpoint.Store(before)
				case errors.Is(cerr, pando.ErrFaulted):
					err = cerr
				default:
					p.wrongAnswer.CompareAndSwap(0, 6) // Checkpoint answers nil or the fault, nothing else
					return
				}
			}
		}
		switch {
		case err == nil:
		case errors.Is(err, pando.ErrClosed):
			return
		case errors.Is(err, pando.ErrFaulted):
			p.faults.Add(1)
			p.committedAtLast.Store(p.committed.Load())
			_ = db.Close()
			next := dstReopen(p, anchored)
			if next == nil {
				p.wrongAnswer.CompareAndSwap(0, 4)
				return
			}
			if p.wrongAnswer.Load() != 0 {
				return
			}
			db = next
			// Progress after the fault is owed past what the reopen
			// serves — an adopted faulted commit raised the floor
			// without any commit returning after the fault.
			p.committedAtLast.Store(p.committed.Load())
			i = p.committed.Load() + 1
		case errors.Is(err, syscall.EIO):
			p.faults.Add(1)
			p.committedAtLast.Store(p.committed.Load())
			time.Sleep(time.Millisecond) // the medium refused; retry the same commit
		default:
			p.wrongAnswer.CompareAndSwap(0, 5)
			return
		}
	}
}

// dstFaultOutcome fails the subtest on any step whose answer was not
// the contract's, and on a workload that never made progress after
// the last fault it saw — a driver spinning on a persistent error
// until the cut would pass a frozen floor otherwise. The pulses stop
// well before the cut, so progress after the last heal is owed.
func dstFaultOutcome(t *testing.T, p *dstFaultProgress) {
	t.Helper()
	switch w := p.wrongAnswer.Load(); w {
	case 0:
	case 4:
		err := "medium never healed"
		if e := p.reopenErr.Load(); e != nil && *e != nil {
			err = (*e).Error()
		}
		t.Fatalf("the same-boot reopen never succeeded: %s", err)
	case 5:
		t.Fatal("a commit failed with an error that is neither the fault nor the medium's EIO")
	case 6:
		t.Fatal("a checkpoint answered something other than nil or the fault")
	case 7:
		t.Fatal("the same-boot reopen served a state below a returned one (or without the tree whose creation returned)")
	case 8:
		t.Fatal("the same-boot reopen served a state past the faulted step — one no returned step produced")
	case 9:
		t.Fatal("the reopened store refused a read")
	default:
		t.Fatalf("step %d did not answer the contract", w)
	}
	if p.faults.Load() > 0 && p.committed.Load() <= p.committedAtLast.Load() {
		t.Fatalf("no commit returned after the last fault (progress %d then %d)", p.committedAtLast.Load(), p.committed.Load())
	}
}

// dstPulses toggles a host fault on and off inside the running
// workload — on for one to three milliseconds, off for eight to
// eighteen, from a seed-varied start — until the given duration has
// elapsed; the schedule's cut lands later, so the workload runs on a
// healed medium before the cut. Every fsync under a writeback fault
// returns EIO and drops the dirty pages; every disk operation under
// a disk (or per-file) fault returns EIO.
func dstPulses(fail, heal func(string), seed uint64, until time.Duration) {
	start := time.Now()
	time.Sleep(time.Duration(5+seed%17) * time.Millisecond)
	for time.Since(start) < until {
		fail("db")
		time.Sleep(time.Duration(1+seed%3) * time.Millisecond)
		heal("db")
		time.Sleep(time.Duration(8+seed%11) * time.Millisecond)
	}
}

// TestDSTEveryCommitThroughWritebackPulses: every-commit sync under
// intermittent writeback failure. A pulse that lands on a data barrier
// discards the batch, which is retried after the heal and lands on
// fresh units (REQ-format-failed-barrier's every-commit arm); a pulse
// that lands on a slot write or its barrier faults the engine, which
// the workload closes and reopens in the same boot before continuing
// (the reopen makes the adopted slot durable, REQ-format-adopted-meta).
// Power then fails. Every returned commit survives, and recovery is a
// consistent prefix.
func TestDSTEveryCommitThroughWritebackPulses(t *testing.T) {
	var runs, faulted atomic.Int64
	defer dstEraWitness(t, &runs, &faulted, int64(2*len(dstSeeds())), "on a barrier during writeback pulses")
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				runs.Add(1)
				var p dstFaultProgress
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
						go dstPulses(simulation.FailWriteback, simulation.HealWriteback, seed, 45*time.Millisecond)
						dstReopeningWorkload(db, &p, 400, false)
					}()
				})
				dstCut(t, seed, 60*time.Millisecond, 6*dstDiskLatency, p.committed.Load, 0, 400) // the crash ends the workload
				dstFaultOutcome(t, &p)
				simulation.HealWriteback("db") // the fault survives a power cycle; recovery runs on a healed medium
				simulation.Host("db", func() {
					dstVerify(t, p.committed.Load(), false)
				})
				t.Logf("committed %d, failed barriers %d", p.committed.Load(), p.faults.Load())
				faulted.Add(p.faults.Load())
			})
		})
	}
}

// TestDSTDiskFailurePulses: the filesystem-shutdown shape — every read,
// write, and fsync on the host's disk fails with EIO for the pulse —
// under both sync modes. Page writes and barriers fail and the batch is
// discarded or the engine faults exactly as under a writeback fault
// (reads through the mapping are no disk operation and keep serving
// while the engine is healthy; after a fault, admission refuses).
// Half the seeds fail the whole disk, half the store file alone
// (FailFile — directory operations stay healthy). Power then fails;
// every returned commit survives.
func TestDSTDiskFailurePulses(t *testing.T) {
	var runs, faulted atomic.Int64
	defer dstEraWitness(t, &runs, &faulted, int64(2*len(dstSeeds())), "on a disk operation during failure pulses")
	for si, seed := range dstSeeds() {
		anchored, perFile := si%2 == 1, si%4 >= 2
		t.Run(fmt.Sprintf("seed=%d/anchored=%v/perFile=%v", seed, anchored, perFile), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				runs.Add(1)
				var p dstFaultProgress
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
						fail, heal := simulation.FailDisk, simulation.HealDisk
						if perFile {
							fail = func(h string) { simulation.FailFile(h, dstPath) }
							heal = func(h string) { simulation.HealFile(h, dstPath) }
						}
						go dstPulses(fail, heal, seed, 45*time.Millisecond)
						dstReopeningWorkload(db, &p, 400, anchored)
					}()
				})
				dstCut(t, seed, 60*time.Millisecond, 6*dstDiskLatency, p.committed.Load, 0, 400) // the crash ends the workload
				dstFaultOutcome(t, &p)
				simulation.HealDisk("db")
				simulation.HealFile("db", dstPath)
				simulation.Host("db", func() {
					if anchored {
						dstVerify(t, p.checkpoint.Load(), true)
					} else {
						dstVerify(t, p.committed.Load(), false)
					}
				})
				t.Logf("committed %d, checkpointed %d, failed operations %d", p.committed.Load(), p.checkpoint.Load(), p.faults.Load())
				faulted.Add(p.faults.Load())
			})
		})
	}
}

// TestDSTBitRotSurfacesLoudly: silent media corruption — a bit flip on
// the platter that the page cache never shows — surfaces at the next
// power cycle. Every affected read must be LOUD: a rotten page reads as
// a digest or structure fault, never as a wrong value and never as a
// missing key (the store closed cleanly in every-commit sync, so every
// key is owed), Scrub names a fault whenever a read does, and a
// refused open refuses for that reason, and when no read saw the rot
// Scrub sees none either. One flip per seed over a file with branches
// and overflow runs; a flip on a free page is invisible and the store
// verifies clean. The sweep must hit a live data page — one a key's
// read goes through, the registry alone does not count — on some
// seed, or it proves nothing.
func TestDSTBitRotSurfacesLoudly(t *testing.T) {
	const commits, bigs = 600, 6
	var runs, dataRot atomic.Int64
	defer dstEraWitness(t, &runs, &dataRot, int64(len(dstSeeds())), "on a live data page")
	loudErr := func(err error) bool {
		return errors.Is(err, pando.ErrCorrupt)
	}
	big := func(k int) []byte { return bytes.Repeat([]byte{byte('a' + k)}, 32<<10) }
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				runs.Add(1)
				var p dstProgress
				dstSlowHost(func() {
					db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.CreateTree("t", pando.TreeConfig{})
						if err != nil {
							return err
						}
						for k := 0; k < bigs; k++ {
							if err := tr.Put([]byte(fmt.Sprintf("big/%d", k)), big(k)); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					dstWorkload(db, &p, commits, false)
					db.Close()
					simulation.CorruptFile("db", dstPath)
				})
				simulation.CrashHost("db")
				simulation.Host("db", func() {
					db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					if err != nil {
						if !loudErr(err) {
							t.Fatalf("open refused for a reason that is not the rot: %v", err)
						}
						t.Logf("open refused loudly: %v", err)
						return
					}
					defer db.Close()
					rep, serr := db.Scrub(context.Background())
					if serr != nil && !loudErr(serr) {
						t.Fatalf("scrub failed for a reason that is not the rot: %v", serr)
					}
					for _, f := range rep.Faults {
						if !loudErr(f.Err) || !errors.Is(f.Err, pando.ErrDigest) {
							t.Fatalf("scrub fault %v is not the planted rot's verdict (a flipped byte is the medium's)", f)
						}
					}
					reads := 0       // key reads that surfaced the rot
					walkRot := false // the walk itself (the registry, the tree root) refused loudly
					var loud error   // the first loud error, for the log
					err = db.View(func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						check := func(k []byte, want []byte) error {
							v, ok, err := tr.Get(k)
							if err != nil {
								if loudErr(err) {
									if !errors.Is(err, pando.ErrDigest) {
										return fmt.Errorf("%s: %v: the planted flip reached the read as something other than the medium's verdict", k, err)
									}
									if reads == 0 {
										loud = fmt.Errorf("%s: %w", k, err)
									}
									reads++
									return nil
								}
								return fmt.Errorf("%s: %v (not the rot)", k, err)
							}
							if !ok {
								return fmt.Errorf("%s: missing — rot served as silent loss", k)
							}
							if !bytes.Equal(v, want) {
								return fmt.Errorf("%s: rot served as a wrong value", k)
							}
							return nil
						}
						for j := int64(1); j <= commits; j++ {
							if err := check([]byte(fmt.Sprintf("k/%06d", j)), []byte(fmt.Sprintf("v/%d", j))); err != nil {
								return err
							}
						}
						for k := 0; k < bigs; k++ {
							if err := check([]byte(fmt.Sprintf("big/%d", k)), big(k)); err != nil {
								return err
							}
						}
						return check([]byte("latest"), []byte(fmt.Sprintf("%d", commits)))
					})
					switch {
					case err == nil:
					case loudErr(err):
						walkRot, loud = true, err
					default:
						t.Fatal(err)
					}
					if reads > 0 {
						dataRot.Add(1)
					}
					switch {
					case reads > 0 || walkRot:
						if serr == nil && len(rep.Faults) == 0 {
							t.Fatalf("%d reads surfaced the rot (first %v) but Scrub reported nothing", reads, loud)
						}
					case serr != nil || len(rep.Faults) != 0:
						t.Fatalf("no read saw any rot but Scrub reported %v / %v", rep.Faults, serr)
					}
					t.Logf("rot: key reads surfaced %d, walk refused %v (first %v), scrub faults %v, scrub error %v", reads, walkRot, loud, rep.Faults, serr)
				})
			})
		})
	}
}

// TestDSTFullDiskRefusesCreate: a store cannot be created on a full
// disk — Create refuses with ErrNoSpace, leaves nothing at the target
// path or temporary sibling, and succeeds once disk space is available.
func TestDSTFullDiskRefusesCreate(t *testing.T) {
	simulation.Test(t, 1, func(t *testing.T) {
		simulation.Host("db", func() {
			simulation.LimitDisk("db", 0)
			if _, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil); !errors.Is(err, pando.ErrNoSpace) || errors.Is(err, pando.ErrCorrupt) {
				t.Fatalf("Create on a 0-byte disk = %v, want ErrNoSpace without ErrCorrupt", err)
			}
			if _, err := os.Stat(dstPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the refused create left %v behind", err)
			}
			simulation.UnlimitDisk("db")
			db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
			if err != nil {
				t.Fatalf("open after the disk freed: %v", err)
			}
			db.Close()
		})
	})
}

// TestDSTSparseLimitDiskMidCommitENOSPC exercises sparse 4 KiB block-quota
// exhaustion across Create's initializer, WindowOpen fallocate fallback and
// RPL pool return, mid-Commit slab pwrite ENOSPC into fresh sparse holes,
// sparse Snapshot.CloneTo below HighWater*4096, and CrashHost recovery.
func TestDSTSparseLimitDiskMidCommitENOSPC(t *testing.T) {
	// Arm 1: Create mid-initializer ENOSPC unlinks .create-* and frees all
	// allocated 4 KiB blocks so a smaller Create under the exact same quota
	// succeeds immediately.
	t.Run("create-mid-init-cleanup", func(t *testing.T) {
		simulation.Test(t, 1, func(t *testing.T) {
			simulation.Host("db", func() {
				const quota = 12 * 4096 // 12 allocated 4 KiB blocks
				simulation.LimitDisk("db", quota)
				_, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, func(tx *pando.Tx) error {
					tr, err := tx.CreateTree("t", pando.TreeConfig{})
					if err != nil {
						return err
					}
					payload := bytes.Repeat([]byte{'x'}, 2048)
					for i := 0; i < 40; i++ {
						if err := tr.Put([]byte(fmt.Sprintf("k/%03d", i)), payload); err != nil {
							return err
						}
					}
					return nil
				})
				if !errors.Is(err, pando.ErrNoSpace) || errors.Is(err, pando.ErrCorrupt) || errors.Is(err, pando.ErrFaulted) {
					t.Fatalf("mid-init Create ENOSPC = %v, want ErrNoSpace alone", err)
				}
				if _, stErr := os.Stat(dstPath); !errors.Is(stErr, os.ErrNotExist) {
					t.Fatalf("failed Create left target stat = %v", stErr)
				}
				entries, rdErr := os.ReadDir("/")
				if rdErr != nil {
					t.Fatalf("ReadDir(/): %v", rdErr)
				}
				for _, ent := range entries {
					if strings.Contains(ent.Name(), "db.pando") {
						t.Fatalf("failed Create left %q in /", ent.Name())
					}
				}
				db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, func(tx *pando.Tx) error {
					tr, err := tx.CreateTree("t", pando.TreeConfig{})
					if err != nil {
						return err
					}
					return tr.Put([]byte("ok"), []byte("1"))
				})
				if err != nil {
					t.Fatalf("small Create under same %dB quota failed (leaked blocks?): %v", quota, err)
				}
				if err := db.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}
			})
		})
	})

	// Arm 2: Mid-commit ENOSPC, WindowOpen fallocate fallback (including RPL
	// pool return), sparse CloneTo under tight block quota, and crash recovery.
	for _, seed := range dstSeeds()[:6] {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				const clonePath = "/clone.pando"
				simulation.Host("db", func() {
					db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, func(tx *pando.Tx) error {
						tr, err := tx.CreateTree("t", pando.TreeConfig{})
						if err != nil {
							return err
						}
						for i := 0; i < 32; i++ {
							if err := tr.Put([]byte(fmt.Sprintf("base/%02d", i)), []byte(fmt.Sprintf("v/%02d", i))); err != nil {
								return err
							}
						}
						return nil
					})
					if err != nil {
						t.Fatalf("create: %v", err)
					}
					defer func() {
						if t.Failed() {
							_ = db.Close()
						}
					}()

					// Inflate HighWater via a large second tree, then drop it so
					// the store has a high frontier, eligible RPL runs, and small
					// live reachable state.
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.CreateTree("dropme", pando.TreeConfig{})
						if err != nil {
							return err
						}
						big := bytes.Repeat([]byte{'B'}, 1024)
						for i := 0; i < 600; i++ {
							if err := tr.Put([]byte(fmt.Sprintf("d/%04d", i)), big); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatalf("populate dropme: %v", err)
					}
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						return tx.DropTree("dropme")
					}); err != nil {
						t.Fatalf("drop dropme: %v", err)
					}
					// Advance one small commit so the dropped runs sit at or below
					// the reclaim floor and become eligible for RPL reuse.
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte("marker"), []byte("1"))
					}); err != nil {
						t.Fatalf("advance floor: %v", err)
					}

					st := db.Stats()
					if st.FrontierUnits < 120 {
						t.Fatalf("expected inflated FrontierUnits >= 120, got %d", st.FrontierUnits)
					}

					// Sparse CloneTo: source HighWater*4096 is >= 480 KiB, and the
					// source file itself holds ~st.FrontierUnits allocated blocks.
					// Cap the whole disk at (st.FrontierUnits + 24) blocks — far
					// below 2 * st.FrontierUnits — proving CloneTo leaves unreached
					// units below HighWater as sparse holes.
					sn, err := db.Snapshot()
					if err != nil {
						t.Fatalf("Snapshot: %v", err)
					}
					simulation.LimitDisk("db", int64(st.FrontierUnits+24)*4096)
					if err := sn.CloneTo(context.Background(), clonePath); err != nil {
						t.Fatalf("sparse CloneTo failed under tight block quota: %v", err)
					}
					sn.Close()
					simulation.UnlimitDisk("db")

					cloned, err := pando.Open(clonePath, pando.Options{MaxSize: 1 << 26})
					if err != nil {
						t.Fatalf("open clone: %v", err)
					}
					clonedClosed := false
					defer func() {
						if !clonedClosed {
							_ = cloned.Close()
						}
					}()
					// SweepLeaked enters the clone's unreached sparse-hole units into
					// its RPL; advancing one commit makes that >=32-unit sparse-hole
					// run floor-eligible. Then cap the disk to exact current usage +
					// 16 blocks (<32 free blocks): Load's 32-unit WindowOpen fallocate
					// over the RPL-served sparse-hole run hits ENOSPC, returns the run
					// to the pool (poolReturn), falls back to slab AllocFrames(32, 1),
					// and aborts cleanly as ErrNoSpace when Commit's pwrite exhausts
					// the 16 blocks — leaving the RPL run intact so a 1-unit Put under
					// the same LimitDisk reuses it and commits cleanly.
					if _, err := cloned.SweepLeaked(context.Background()); err != nil {
						t.Fatalf("clone SweepLeaked: %v", err)
					}
					if err := cloned.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte("marker"), []byte("2"))
					}); err != nil {
						t.Fatalf("clone advance floor: %v", err)
					}
					statBlocks := func(p string) int64 {
						f, err := os.Open(p)
						if err != nil {
							t.Fatalf("open %s: %v", p, err)
						}
						defer f.Close()
						var s syscall.Stat_t
						if err := syscall.Fstat(int(f.Fd()), &s); err != nil {
							t.Fatalf("fstat %s: %v", p, err)
						}
						return s.Blocks
					}
					simulation.LimitDisk("db", (statBlocks(dstPath)+statBlocks(clonePath))*512+16*4096)
					cIdx := 0
					err = cloned.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Load(func() ([]byte, []byte, bool, error) {
							if cIdx >= 80 {
								return nil, nil, false, nil
							}
							k := []byte(fmt.Sprintf("cl/%03d", cIdx))
							cIdx++
							return k, []byte("small-slab-fallback"), true, nil
						})
					})
					if !errors.Is(err, pando.ErrNoSpace) || errors.Is(err, pando.ErrFaulted) {
						t.Fatalf("clone 32-unit Load under 16-block headroom = %v, want ErrNoSpace alone", err)
					}
					// Reset quota to current usage + 8 blocks (since the aborted Commit's
					// pwrites materialized up to 16 hole blocks before failing) and prove
					// a 1-unit Put reuses the intact RPL run without growing FrontierUnits.
					stBeforePut := cloned.Stats()
					simulation.LimitDisk("db", (statBlocks(dstPath)+statBlocks(clonePath))*512+8*4096)
					if err := cloned.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte("cl-small"), bytes.Repeat([]byte{'R'}, 8192))
					}); err != nil {
						t.Fatalf("clone small Put after RPL WindowOpen ENOSPC abort: %v", err)
					}
					stAfterPut := cloned.Stats()
					if stAfterPut.FrontierUnits != stBeforePut.FrontierUnits || stAfterPut.ReclaimBacklogUnits >= stBeforePut.ReclaimBacklogUnits {
						t.Fatalf("clone Put did not reuse RPL run cleanly: frontier %d->%d, backlog %d->%d",
							stBeforePut.FrontierUnits, stAfterPut.FrontierUnits,
							stBeforePut.ReclaimBacklogUnits, stAfterPut.ReclaimBacklogUnits)
					}

					// Directly pin WindowOpen ENOSPC poolReturn within a single committing
					// batch: drain all but ~40 sparse-hole RPL units into slab overflow
					// frames (<64 remaining so only ONE 32-unit run exists), let t2.Load's
					// 32-unit WindowOpen hit fallocate ENOSPC under 16-block LimitDisk and
					// fall back to AllocFrames(32, 1) via poolReturn, then UnlimitDisk so
					// Commit's pwrites succeed with zero FrontierUnits growth.
					hwBeforeRescue := stAfterPut.FrontierUnits
					remBacklog := int(stAfterPut.ReclaimBacklogUnits)
					if remBacklog < 40 {
						t.Fatalf("expected >=40 sparse RPL units left on clone, got %d", remBacklog)
					}
					simulation.LimitDisk("db", (statBlocks(dstPath)+statBlocks(clonePath))*512+16*4096)
					if err := cloned.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						if drain := remBacklog - 40; drain > 1 {
							if err := tr.Put([]byte("cl-drain"), make([]byte, (drain-1)*4096)); err != nil {
								return err
							}
						}
						t2, err := tx.CreateTree("t2", pando.TreeConfig{})
						if err != nil {
							return err
						}
						rIdx := 0
						if err := t2.Load(func() ([]byte, []byte, bool, error) {
							if rIdx >= 20 {
								return nil, nil, false, nil
							}
							k := []byte(fmt.Sprintf("r/%03d", rIdx))
							rIdx++
							return k, []byte("rescued-by-poolReturn"), true, nil
						}); err != nil {
							return err
						}
						simulation.UnlimitDisk("db")
						return nil
					}); err != nil {
						t.Fatalf("clone in-batch WindowOpen ENOSPC -> poolReturn -> AllocFrames commit: %v", err)
					}
					if gotHW := cloned.Stats().FrontierUnits; gotHW != hwBeforeRescue {
						t.Fatalf("missing poolReturn grew FrontierUnits %d -> %d", hwBeforeRescue, gotHW)
					}
					clonedClosed = true
					if err := cloned.Close(); err != nil {
						t.Fatalf("close clone: %v", err)
					}
					if err := os.Remove(clonePath); err != nil {
						t.Fatalf("remove clone: %v", err)
					}
					// Make the unlink of clonePath durable in "/" so CrashHost below does
					// not resurrect clonePath's allocated blocks on reboot.
					if dirF, err := os.Open("/"); err != nil {
						t.Fatalf("open /: %v", err)
					} else {
						if err := dirF.Sync(); err != nil {
							_ = dirF.Close()
							t.Fatalf("sync /: %v", err)
						}
						_ = dirF.Close()
					}

					// Now cap disk at (st.FrontierUnits + 3) blocks: only 3 fresh
					// 4 KiB blocks above the already-allocated frontier can be
					// materialized. A huge bulk Load exceeds both the RPL pool and
					// those 3 blocks: WindowOpen fallocate hits ENOSPC and falls
					// back to slab buffers, and Commit's pwrite hits ENOSPC mid-way
					// through the fresh holes without engaging ErrFaulted.
					simulation.LimitDisk("db", int64(st.FrontierUnits+3)*4096)
					pinBefore, err := db.Snapshot()
					if err != nil {
						t.Fatalf("Snapshot before ENOSPC: %v", err)
					}
					defer pinBefore.Close()

					loadIdx := 0
					loadVal := bytes.Repeat([]byte{'L'}, 1024)
					err = db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Load(func() ([]byte, []byte, bool, error) {
							if loadIdx >= 1200 {
								return nil, nil, false, nil
							}
							k := []byte(fmt.Sprintf("over/%05d", loadIdx))
							loadIdx++
							return k, loadVal, true, nil
						})
					})
					if !errors.Is(err, pando.ErrNoSpace) || errors.Is(err, pando.ErrFaulted) || errors.Is(err, pando.ErrCorrupt) {
						t.Fatalf("oversized Load under LimitDisk = %v, want ErrNoSpace alone", err)
					}

					// Also test large overflow extent WindowOpen (>= 64 KiB) ENOSPC
					// fallback -> mid-commit slab pwrite ENOSPC (exceeding both the
					// RPL pool and the 3-block fresh quota).
					bigExt := bytes.Repeat([]byte{'E'}, int(st.FrontierUnits+16)*4096)
					err = db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte("huge-ext"), bigExt)
					})
					if !errors.Is(err, pando.ErrNoSpace) || errors.Is(err, pando.ErrFaulted) || errors.Is(err, pando.ErrCorrupt) {
						t.Fatalf("oversized extent Put under LimitDisk = %v, want ErrNoSpace alone", err)
					}

					// Live View and pre-fault Snapshot both observe the exact intact
					// state, and a small commit reusing already-allocated RPL blocks
					// succeeds on the same open DB while LimitDisk remains active.
					checkBase := func(tx *pando.Tx, wantSmall bool) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						for i := 0; i < 32; i++ {
							k := []byte(fmt.Sprintf("base/%02d", i))
							v, ok, err := tr.Get(k)
							if err != nil || !ok || string(v) != fmt.Sprintf("v/%02d", i) {
								return fmt.Errorf("%s = %q,%v,%v", k, v, ok, err)
							}
						}
						if _, ok, err := tr.Get([]byte("huge-ext")); err != nil || ok {
							return fmt.Errorf("aborted huge-ext leaked: ok=%v err=%v", ok, err)
						}
						if _, ok, err := tr.Get([]byte("over/00000")); err != nil || ok {
							return fmt.Errorf("aborted Load leaked: ok=%v err=%v", ok, err)
						}
						v, ok, err := tr.Get([]byte("small-reuse"))
						if err != nil || ok != wantSmall || (wantSmall && string(v) != "reused") {
							return fmt.Errorf("small-reuse = %q,%v,%v (want %v)", v, ok, err, wantSmall)
						}
						return nil
					}
					if err := db.View(func(tx *pando.Tx) error { return checkBase(tx, false) }); err != nil {
						t.Fatalf("live View after mid-commit ENOSPC: %v", err)
					}
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte("small-reuse"), []byte("reused"))
					}); err != nil {
						t.Fatalf("small RPL-reusing Update failed under active LimitDisk: %v", err)
					}
					if err := pinBefore.View(func(tx *pando.Tx) error { return checkBase(tx, false) }); err != nil {
						t.Fatalf("pinned Snapshot mutated across ENOSPC + reuse: %v", err)
					}
					if err := db.View(func(tx *pando.Tx) error { return checkBase(tx, true) }); err != nil {
						t.Fatalf("live View after reuse commit: %v", err)
					}

					// Trigger one more mid-commit ENOSPC immediately before CrashHost
					// so CrashTear exercises unreferenced hole-filling dirty pages
					// written by an aborted commit past HighWater.
					err = db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte("huge-ext-2"), bigExt)
					})
					if !errors.Is(err, pando.ErrNoSpace) || errors.Is(err, pando.ErrFaulted) {
						t.Fatalf("pre-crash ENOSPC = %v, want ErrNoSpace alone", err)
					}
				})

				simulation.CrashHost("db")

				simulation.Host("db", func() {
					simulation.UnlimitDisk("db")
					db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					if err != nil {
						t.Fatalf("post-crash Open after mid-commit ENOSPC: %v", err)
					}
					defer db.Close()
					rep, err := db.Scrub(context.Background())
					if err != nil || len(rep.Faults) != 0 {
						t.Fatalf("post-crash Scrub = %v, faults=%v", err, rep.Faults)
					}
					if err := db.View(func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						v, ok, err := tr.Get([]byte("small-reuse"))
						if err != nil || !ok || string(v) != "reused" {
							return fmt.Errorf("recovered small-reuse = %q,%v,%v", v, ok, err)
						}
						if _, ok, err := tr.Get([]byte("huge-ext-2")); err != nil || ok {
							return fmt.Errorf("aborted huge-ext-2 survived crash: ok=%v err=%v", ok, err)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte("post-unlimit"), bytes.Repeat([]byte{'P'}, 96<<10))
					}); err != nil {
						t.Fatalf("Update after UnlimitDisk + reopen failed: %v", err)
					}
					// CompactStep shrinks the inflated frontier and Truncate releases
					// physical 4 KiB blocks back to the host quota.
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						_, err = tr.Delete([]byte("post-unlimit"))
						return err
					}); err != nil {
						t.Fatalf("delete post-unlimit: %v", err)
					}
					for range 8 {
						if _, err := db.CompactStep(context.Background(), 64); err != nil {
							t.Fatalf("CompactStep shrink: %v", err)
						}
					}
					if shrunk := db.Stats().FrontierUnits; shrunk >= 64 {
						t.Fatalf("expected CompactStep to shrink frontier below 64, got %d", shrunk)
					}
					simulation.LimitDisk("db", 96*4096)
					if err := db.Update(context.Background(), func(tx *pando.Tx) error {
						tr, err := tx.Tree("t")
						if err != nil {
							return err
						}
						return tr.Put([]byte("after-shrink"), bytes.Repeat([]byte{'S'}, 64<<10))
					}); err != nil {
						t.Fatalf("Update under 96-block quota after CompactStep shrink failed: %v", err)
					}
				})
			})
		})
	}
}

// TestDSTSometimesMixedNemesis exercises unmodified pando (REQ-core-simulation-seam)
// under simulation.Sometimes-driven workload and nemesis schedules — mixing
// versioned (SuffixWidth=13) and zero-suffix trees, buffered sidecars/drains,
// EstimateSpan monotonicity checks, SetSuffixBounds oracle scans, Load,
// DeleteRange, CompactStep, DefragStep, SweepLeaked, transient LimitDisk
// pulses, CrashHost recovery, and DPOR schedule exploration.
func TestDSTSometimesMixedNemesis(t *testing.T) {
	const sfxW = 13
	makeVerKey := func(logical string, ver uint64) string {
		b := make([]byte, len(logical)+sfxW)
		copy(b, logical)
		sfx := b[len(logical):]
		binary.BigEndian.PutUint64(sfx[:8], ^ver)
		binary.BigEndian.PutUint32(sfx[8:12], ^uint32(ver*7))
		sfx[12] = ^byte(ver)
		return string(b)
	}
	suffixOf := func(k string) []byte {
		return []byte(k[len(k)-sfxW:])
	}

	verifyVersionedOracle := func(tr *pando.Tree, model map[string]string, minSfx, maxSfx []byte) error {
		sorted := slices.Sorted(maps.Keys(model))
		c := tr.Cursor()
		c.SetSuffixBounds(minSfx, maxSfx)
		var got []string
		for ok := c.First(); ok; ok = c.Next() {
			k := string(c.Key())
			v, err := c.Value()
			if err != nil {
				return fmt.Errorf("cursor Value(%x): %w", k, err)
			}
			if want, exists := model[k]; !exists || string(v) != want {
				return fmt.Errorf("cursor entry %x = %q, model has (%q, %v)", k, v, want, exists)
			}
			got = append(got, k)
		}
		if err := c.Err(); err != nil {
			return fmt.Errorf("cursor forward Err: %w", err)
		}
		var want []string
		for _, k := range sorted {
			if len(k) < sfxW {
				continue
			}
			sfx := suffixOf(k)
			if minSfx != nil && bytes.Compare(sfx, minSfx) < 0 {
				continue
			}
			if maxSfx != nil && bytes.Compare(sfx, maxSfx) > 0 {
				continue
			}
			want = append(want, k)
		}
		if !slices.Equal(got, want) {
			return fmt.Errorf("SetSuffixBounds([%x, %x]) got %d keys, want %d", minSfx, maxSfx, len(got), len(want))
		}

		// Check EstimateSpan bounds and range-inclusion monotonicity.
		eAll, err := tr.EstimateSpan(nil, nil)
		if err != nil {
			return fmt.Errorf("EstimateSpan(nil, nil): %w", err)
		}
		if len(model) == 0 && eAll != 0 {
			return fmt.Errorf("empty tree EstimateSpan(nil, nil) = %v, want 0", eAll)
		}
		if len(model) > 0 && eAll != 1 {
			return fmt.Errorf("non-empty tree EstimateSpan(nil, nil) = %v, want 1", eAll)
		}
		eInner, err := tr.EstimateSpan([]byte("k/08"), []byte("k/16"))
		if err != nil {
			return err
		}
		eOuter, err := tr.EstimateSpan([]byte("k/04"), []byte("k/24"))
		if err != nil {
			return err
		}
		if eInner < 0 || eInner > eOuter || eOuter > 1 {
			return fmt.Errorf("EstimateSpan monotonicity violated: inner=%v outer=%v", eInner, eOuter)
		}
		return nil
	}

	for si, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				model := make(map[string]string)
				anchoredModel := make(map[string]string)
				modelHistory := []map[string]string{maps.Clone(anchoredModel)}
				anchoredIdx := 0
				winPolicy := pando.WriteWindowsAuto
				if si%3 == 2 {
					winPolicy = pando.WriteWindowsOff
				}
				anchored := si%2 == 1

				simulation.Host("db", func() {
					vCfg := pando.TreeConfig{
						SuffixWidth: sfxW,
						Leaf:        pando.LeafSegregated,
						Branch:      pando.BranchSegregated,
					}
					if simulation.Sometimes("nemesis.buffered-tree", 0.7) {
						vCfg.Branch = pando.BranchBuffered
						vCfg.BufferFence = simulation.Sometimes("nemesis.buffer-fence", 0.7)
						if simulation.Sometimes("nemesis.sidecar-spill", 0.6) {
							vCfg.SidecarDepth = 2
						}
						if simulation.Sometimes("nemesis.drain-fullest", 0.5) {
							vCfg.Drain = pando.DrainFullest
						}
					}
					if simulation.Sometimes("nemesis.multi-unit-nodes", 0.4) {
						vCfg.NodeSize = pando.Node8KiB
					}

					db, err := pando.Create(dstPath, pando.Options{
						MaxSize:      1 << 26,
						Anchored:     anchored,
						WriteWindows: winPolicy,
					}, func(tx *pando.Tx) error {
						_, err := tx.CreateTree("mvcc", vCfg)
						return err
					})
					if err != nil {
						t.Fatalf("create: %v", err)
					}

					var ver uint64 = 1
					for step := 0; step < 36; step++ {
						diskLimited := false
						if simulation.Sometimes("nemesis.tight-disk-pulse", 0.2) {
							hw := db.Stats().FrontierUnits
							simulation.LimitDisk("db", int64(hw+1)*4096)
							diskLimited = true
						}

						staged := maps.Clone(model)
						err := db.Update(context.Background(), func(tx *pando.Tx) error {
							tr, err := tx.Tree("mvcc")
							if err != nil {
								return err
							}
							if step > 0 && simulation.Sometimes("workload.bulk-reload", 0.12) {
								clear(staged)
								for k := 0; k < 28; k++ {
									ver++
									fk := makeVerKey(fmt.Sprintf("k/%02d", k), ver)
									fv := fmt.Sprintf("load/%d/%d", step, k)
									staged[fk] = fv
								}
								keys := slices.Sorted(maps.Keys(staged))
								idx := 0
								return tr.Load(func() ([]byte, []byte, bool, error) {
									if idx >= len(keys) {
										return nil, nil, false, nil
									}
									k := keys[idx]
									idx++
									return []byte(k), []byte(staged[k]), true, nil
								})
							}
							if simulation.Sometimes("workload.delete-range", 0.2) {
								lo := fmt.Sprintf("k/%02d", (step*3)%20)
								hi := fmt.Sprintf("k/%02d", (step*3)%20+5)
								if err := tr.DeleteRange([]byte(lo), []byte(hi)); err != nil {
									return err
								}
								for k := range staged {
									if k >= lo && k < hi {
										delete(staged, k)
									}
								}
							}
							writes := 6
							if diskLimited {
								writes = 24
							}
							for w := 0; w < writes; w++ {
								ver++
								lk := fmt.Sprintf("k/%02d", (step*5+w)%32)
								fk := makeVerKey(lk, ver)
								fv := fmt.Sprintf("val/%d/%d", step, ver)
								if diskLimited {
									fv = string(bytes.Repeat([]byte{'D'}, 1536))
								}
								if err := tr.Put([]byte(fk), []byte(fv)); err != nil {
									return err
								}
								staged[fk] = fv
							}
							return nil
						})

						if diskLimited {
							simulation.UnlimitDisk("db")
						}
						if err != nil {
							if diskLimited && errors.Is(err, pando.ErrNoSpace) && !errors.Is(err, pando.ErrFaulted) {
								// Aborted cleanly: live state must still match model.
							} else {
								t.Fatalf("step %d Update failed unexpectedly (limited=%v): %v", step, diskLimited, err)
							}
						} else {
							model = staged
							modelHistory = append(modelHistory, maps.Clone(model))
							if !anchored {
								anchoredModel = maps.Clone(model)
								anchoredIdx = len(modelHistory) - 1
							}
						}

						if simulation.Sometimes("nemesis.maint-compact", 0.25) {
							if _, err := db.CompactStep(context.Background(), 8); err != nil {
								t.Fatalf("CompactStep: %v", err)
							}
						}
						if simulation.Sometimes("nemesis.maint-defrag", 0.25) {
							if _, err := db.DefragStep(context.Background(), 8); err != nil {
								t.Fatalf("DefragStep: %v", err)
							}
						}
						if simulation.Sometimes("nemesis.maint-sweep", 0.15) {
							if _, err := db.SweepLeaked(context.Background()); err != nil {
								t.Fatalf("SweepLeaked: %v", err)
							}
						}
						if anchored && simulation.Sometimes("nemesis.checkpoint", 0.35) {
							if err := db.Checkpoint(context.Background()); err != nil {
								t.Fatalf("Checkpoint: %v", err)
							}
							anchoredModel = maps.Clone(model)
							anchoredIdx = len(modelHistory) - 1
						}

						if err := db.View(func(tx *pando.Tx) error {
							tr, err := tx.Tree("mvcc")
							if err != nil {
								return err
							}
							minB := make([]byte, sfxW)
							maxB := bytes.Repeat([]byte{0xff}, sfxW)
							// Encoded suffixes invert ver (^ver) in sfx[:8], so newer versions have
							// smaller 8-byte prefixes and older untouched pages prune via matchPage.
							binary.BigEndian.PutUint64(minB[:8], ^ver)
							binary.BigEndian.PutUint64(maxB[:8], ^(ver / 2))
							return verifyVersionedOracle(tr, model, minB, maxB)
						}); err != nil {
							t.Fatalf("step %d live oracle: %v", step, err)
						}
					}
				})

				simulation.CrashHost("db")

				simulation.Host("db", func() {
					db, err := pando.Open(dstPath, pando.Options{
						MaxSize:      1 << 26,
						Anchored:     anchored,
						WriteWindows: winPolicy,
					})
					if err != nil {
						t.Fatalf("reopen: %v", err)
					}
					defer db.Close()
					rep, err := db.Scrub(context.Background())
					if err != nil || len(rep.Faults) != 0 {
						t.Fatalf("reopen Scrub = %v, faults=%v", err, rep.Faults)
					}
					if err := db.View(func(tx *pando.Tx) error {
						tr, err := tx.Tree("mvcc")
						if err != nil {
							return err
						}
						if !anchored {
							return verifyVersionedOracle(tr, anchoredModel, nil, nil)
						}
						// In anchored mode with CrashTear, subset persistence may
						// advance to a complete committed prefix at or ahead of the
						// last returned Checkpoint (anchoredIdx); verify exact match
						// against one of modelHistory[anchoredIdx:].
						for idx := anchoredIdx; idx < len(modelHistory); idx++ {
							if verifyVersionedOracle(tr, modelHistory[idx], nil, nil) == nil {
								return nil
							}
						}
						return fmt.Errorf("anchored recovery matched none of modelHistory[%d:%d] (last err: %v)",
							anchoredIdx, len(modelHistory), verifyVersionedOracle(tr, anchoredModel, nil, nil))
					}); err != nil {
						t.Fatal(err)
					}
				})
			})
		})
	}

	// Systematic schedule exploration over concurrent UpdateScoped writers
	// and View readers calling EstimateSpan + SetSuffixBounds.
	t.Run("explore-concurrent-views-and-scoped-writes", func(t *testing.T) {
		simulation.ExploreTest(t, 7, simulation.ExploreOptions{
			Mode:         simulation.Exhaustive,
			MaxSchedules: 16,
		}, func() error {
			var runErr error
			simulation.Host("db", func() {
				db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 25, Anchored: true}, func(tx *pando.Tx) error {
					for _, name := range []string{"a", "b"} {
						tr, err := tx.CreateTree(name, pando.TreeConfig{
							SuffixWidth: sfxW,
							Branch:      pando.BranchBuffered,
							BufferFence: true,
						})
						if err != nil {
							return err
						}
						for i := 0; i < 6; i++ {
							if err := tr.Put([]byte(makeVerKey(fmt.Sprintf("k/%02d", i), 1)), []byte("v1")); err != nil {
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
				defer db.Close()

				errCh := make(chan error, 3)
				for wi, scope := range []string{"a", "b"} {
					ver := uint64(10 + wi*10)
					go func() {
						runtime.Gosched()
						errCh <- db.UpdateScoped(context.Background(), []string{scope}, func(tx *pando.Tx) error {
							tr, err := tx.Tree(scope)
							if err != nil {
								return err
							}
							for i := 0; i < 4; i++ {
								if err := tr.Put([]byte(makeVerKey(fmt.Sprintf("k/%02d", i), ver+uint64(i))), []byte("v2")); err != nil {
									return err
								}
							}
							return nil
						})
					}()
				}
				go func() {
					runtime.Gosched()
					errCh <- db.View(func(tx *pando.Tx) error {
						for _, name := range []string{"a", "b"} {
							tr, err := tx.Tree(name)
							if err != nil {
								return err
							}
							e, err := tr.EstimateSpan([]byte("k/01"), []byte("k/05"))
							if err != nil {
								return err
							}
							if e < 0 || e > 1 {
								return fmt.Errorf("%s EstimateSpan = %v", name, e)
							}
							minB := make([]byte, sfxW)
							c := tr.Cursor()
							c.SetSuffixBounds(minB, nil)
							for ok := c.First(); ok; ok = c.Next() {
								if _, err := c.Value(); err != nil {
									return err
								}
							}
							if err := c.Err(); err != nil {
								return err
							}
						}
						return nil
					})
				}()
				for range 3 {
					if e := <-errCh; e != nil && runErr == nil {
						runErr = e
					}
				}
			})
			return runErr
		})
	})
}

// TestDSTCrashRecoverySlowDisk is the every-commit crash schedule over
// a disk twenty times slower: the same cut time lands within the first
// commits, where the file head and the registry are still young.
func TestDSTCrashRecoverySlowDisk(t *testing.T) {
	const perOp = 20 * dstDiskLatency
	for _, seed := range dstSeeds() {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstProgress
				dstSlowHostAt(perOp, func() {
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
				dstCut(t, seed, 50*time.Millisecond, 6*perOp, p.committed.Load, 0, 400)
				simulation.Host("db", func() {
					dstVerify(t, p.committed.Load(), false)
				})
			})
		})
	}
}

// TestDSTEncryptedMaintCrashTear drives an encrypted every-commit store across
// both CrashTear policies while CompactStep (relocation + ftruncate shrink) and
// DefragStep interleave with multi-unit/overflow updates, cutting mid-flight
// and verifying post-crash recovery, zero plaintext leakage, zero Scrub faults,
// and zero leaked units.
func TestDSTEncryptedMaintCrashTear(t *testing.T) {
	key := bytes.Repeat([]byte{0xd3}, 32)
	canary := []byte("ENC-MAINT-CRASH-SECRET-CANARY")
	for _, seed := range []uint64{1, 8, 34, 144} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var committed atomic.Int64
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{
							MaxSize:       1 << 26,
							EncryptionKey: key,
						}, func(tx *pando.Tx) error {
							kv, err := tx.CreateTree("kv", pando.TreeConfig{
								NodeSize: pando.Node8KiB,
								Leaf:     pando.LeafSegregated,
								Branch:   pando.BranchSegregated,
							})
							if err != nil {
								return err
							}
							buf, err := tx.CreateTree("buf", pando.TreeConfig{
								NodeSize:     pando.Node8KiB,
								Leaf:         pando.LeafSegregated,
								Branch:       pando.BranchBuffered,
								BufferFence:  true,
								SidecarDepth: 1,
							})
							if err != nil {
								return err
							}
							// Seed low-unit filler deleted in epoch 1 so CompactStep relocates and shrinks!
							for i := 0; i < 20; i++ {
								if err := kv.Put([]byte(fmt.Sprintf("pad/%02d", i)), append(bytes.Repeat([]byte{'P'}, 4500), canary...)); err != nil {
									return err
								}
							}
							return buf.Put([]byte("init"), canary)
						})
						if err != nil {
							return
						}

						for i := int64(1); i <= 160; i++ {
							if err := db.Update(context.Background(), func(tx *pando.Tx) error {
								kv, err := tx.Tree("kv")
								if err != nil {
									return err
								}
								buf, err := tx.Tree("buf")
								if err != nil {
									return err
								}
								if i == 1 {
									if err := kv.DeleteRange([]byte("pad/"), []byte("pad~")); err != nil {
										return err
									}
								}
								val := append([]byte(fmt.Sprintf("v/%d:", i)), canary...)
								if i%7 == 0 {
									val = append(bytes.Repeat([]byte{byte(i)}, 5000), canary...)
								}
								if err := kv.Put([]byte(fmt.Sprintf("k/%04d", i)), val); err != nil {
									return err
								}
								if err := buf.Put([]byte(fmt.Sprintf("b/%04d", i)), val); err != nil {
									return err
								}
								return kv.Put([]byte("epoch"), []byte(fmt.Sprintf("%d", i)))
							}); err != nil {
								return
							}
							committed.Store(i)

							if i%4 == 0 {
								if _, err := db.CompactStep(context.Background(), 32); err != nil {
									return
								}
								time.Sleep(500 * time.Microsecond)
							} else if i%4 == 2 {
								if _, err := db.DefragStep(context.Background(), 32); err != nil {
									return
								}
								time.Sleep(500 * time.Microsecond)
							}
						}
					}()
				})

				dstCut(t, seed, 60*time.Millisecond, 24*dstDiskLatency, committed.Load, 4, 160)

				simulation.Host("db", func() {
					rawBytes, err := os.ReadFile(dstPath)
					if err != nil {
						t.Fatal(err)
					}
					if bytes.Contains(rawBytes, canary) {
						t.Fatal("plaintext canary leaked onto crashed encrypted store")
					}

					rdb, err := pando.Open(dstPath, pando.Options{
						MaxSize:       1 << 26,
						EncryptionKey: key,
					})
					if err != nil {
						t.Fatalf("post-crash encrypted Open: %v", err)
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
						kv, err := tx.Tree("kv")
						if err != nil {
							return err
						}
						buf, err := tx.Tree("buf")
						if err != nil {
							return err
						}
						ev, ok, err := kv.Get([]byte("epoch"))
						if err != nil || !ok {
							return fmt.Errorf("epoch = (%q, %v, %v)", ev, ok, err)
						}
						var got int64
						if _, err := fmt.Sscanf(string(ev), "%d", &got); err != nil {
							return err
						}
						if got < floor || got > floor+1 {
							return fmt.Errorf("recovered epoch %d outside [%d, %d]", got, floor, floor+1)
						}
						for j := int64(1); j <= got; j++ {
							if _, ok, err := kv.Get([]byte(fmt.Sprintf("k/%04d", j))); err != nil || !ok {
								return fmt.Errorf("kv missing k/%04d: ok=%v err=%v", j, ok, err)
							}
							if _, ok, err := buf.Get([]byte(fmt.Sprintf("b/%04d", j))); err != nil || !ok {
								return fmt.Errorf("buf missing b/%04d: ok=%v err=%v", j, ok, err)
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
