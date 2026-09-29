//go:build dst

package pando_test

import (
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/simulation"
	"time"

	"github.com/greatliontech/pando"
)

// The disk-fault schedules: the real engine under godst's writeback
// failure, the fsyncgate shape — every fsync under the fault returns
// EIO and, as Linux does, drops the file's dirty pages from the
// writeback set, so a later sync that succeeds has nothing of theirs
// to write. Each schedule's verdict is its pin: a demonstrated fault
// stays red until the engine's response lands.

// dstFaultProgress is dstProgress plus the count of Updates and
// Checkpoints that failed under an injected fault — the schedules'
// evidence that the fault reached a barrier.
type dstFaultProgress struct {
	dstProgress
	faults      atomic.Int64
	retrySeq    atomic.Int64 // the commit seq the same-boot reopen recovered
	wrongAnswer atomic.Int64 // a step whose answer was not the contract's (0 = none)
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
				if err := db.Checkpoint(); err != nil {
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
		err := db.Update(func(tx *pando.Tx) error {
			tr, err := tx.Tree("t")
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
		})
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
	var faulted int64 // across the sweep: the pulse must land inside a barrier somewhere
	defer func() {
		if faulted == 0 {
			t.Fatal("no seed failed a barrier under the writeback pulse; the schedule exercised nothing")
		}
	}()
	for _, seed := range dstSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstFaultProgress
				stop := make(chan struct{})
				retried := make(chan struct{})
				dstSlowHost(func() {
					go func() {
						db, err := pando.Open(dstPath, pando.Options{Anchored: true, MaxSize: 1 << 26})
						if err != nil {
							return
						}
						if err := db.Update(func(tx *pando.Tx) error {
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
						if err := db.Checkpoint(); err != nil {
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
						if err := db.Checkpoint(); err == nil {
							simulation.HealWriteback("db")
							return // no barrier failed: the guard reports it
						}
						p.faults.Add(1)
						simulation.HealWriteback("db")
						if err := db.Checkpoint(); !errors.Is(err, pando.ErrFaulted) {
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
				simulation.Host("db", simulation.HostConfig{}, func() {
					dstVerify(t, p.checkpoint.Load(), true)
				})
				t.Logf("same-boot reopen recovered seq %d", p.retrySeq.Load())
				t.Logf("committed %d, checkpointed %d, failed barriers %d", p.committed.Load(), p.checkpoint.Load(), p.faults.Load())
				faulted += p.faults.Load()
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
	var faulted int64
	defer func() {
		if faulted == 0 {
			t.Fatal("no seed failed a barrier under the writeback pulse; the schedule exercised nothing")
		}
	}()
	for _, seed := range dstSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstFaultProgress
				stop := make(chan struct{})
				reopened := make(chan struct{})
				dstSlowHost(func() {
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
				simulation.Host("db", simulation.HostConfig{}, func() {
					dstVerify(t, p.committed.Load(), false)
				})
				t.Logf("committed %d, failed barriers %d", p.committed.Load(), p.faults.Load())
				faulted += p.faults.Load()
			})
		})
	}
}
