//go:build dst

package pando_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"runtime"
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
		err := db.Update(func(tx *pando.Tx) error { return dstCommitStep(tx, i) })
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
						db, err := pando.Create(dstPath, pando.Options{Anchored: true, MaxSize: 1 << 26}, nil)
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
						db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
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
			if err := db.Update(func(tx *pando.Tx) error {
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
		err := db.Update(func(tx *pando.Tx) error { return dstCommitStep(tx, i) })
		if err == nil {
			p.committed.Store(i)
			i++
			if anchored && i%5 == 0 {
				before := p.committed.Load()
				switch cerr := db.Checkpoint(); {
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
	var faulted int64
	defer func() {
		if faulted == 0 {
			t.Fatal("no seed saw a failed barrier; the schedule exercised nothing")
		}
	}()
	for _, seed := range dstSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstFaultProgress
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(func(tx *pando.Tx) error {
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
				simulation.Host("db", simulation.HostConfig{}, func() {
					dstVerify(t, p.committed.Load(), false)
				})
				t.Logf("committed %d, failed barriers %d", p.committed.Load(), p.faults.Load())
				faulted += p.faults.Load()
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
	var faulted int64
	defer func() {
		if faulted == 0 {
			t.Fatal("no seed saw a failed disk operation; the schedule exercised nothing")
		}
	}()
	for si, seed := range dstSeeds {
		anchored, perFile := si%2 == 1, si%4 >= 2
		t.Run(fmt.Sprintf("seed=%d/anchored=%v/perFile=%v", seed, anchored, perFile), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstFaultProgress
				dstSlowHost(func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{Anchored: anchored, MaxSize: 1 << 26}, nil)
						if err != nil {
							return
						}
						if err := db.Update(func(tx *pando.Tx) error {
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
				simulation.Host("db", simulation.HostConfig{}, func() {
					if anchored {
						dstVerify(t, p.checkpoint.Load(), true)
					} else {
						dstVerify(t, p.committed.Load(), false)
					}
				})
				t.Logf("committed %d, checkpointed %d, failed operations %d", p.committed.Load(), p.checkpoint.Load(), p.faults.Load())
				faulted += p.faults.Load()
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
	dataRot := 0
	defer func() {
		if dataRot == 0 {
			t.Fatal("no seed's rot hit a live data page; the schedule exercised nothing")
		}
	}()
	loudErr := func(err error) bool {
		return errors.Is(err, pando.ErrCorrupt)
	}
	big := func(k int) []byte { return bytes.Repeat([]byte{byte('a' + k)}, 32<<10) }
	for _, seed := range dstSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			simulation.Test(t, seed, func(t *testing.T) {
				var p dstProgress
				dstSlowHost(func() {
					db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					if err := db.Update(func(tx *pando.Tx) error {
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
				simulation.Host("db", simulation.HostConfig{}, func() {
					db, err := pando.Open(dstPath, pando.Options{MaxSize: 1 << 26})
					if err != nil {
						if !loudErr(err) {
							t.Fatalf("open refused for a reason that is not the rot: %v", err)
						}
						t.Logf("open refused loudly: %v", err)
						return
					}
					defer db.Close()
					rep, serr := db.Scrub()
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
						dataRot++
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
// disk — Create refuses with the filesystem's error and leaves
// nothing behind. Harness cap: godst's LimitDisk charges logical bytes and
// never fails a write into a hole, and this build's writes are all
// slab pwrites into a sparse grow, so the full-disk edge inside a
// commit is unreachable here; that edge belongs to the pager's own vfs
// seam, outside the simulator.
func TestDSTFullDiskRefusesCreate(t *testing.T) {
	simulation.Test(t, 1, func(t *testing.T) {
		simulation.Host("db", simulation.HostConfig{}, func() {
			simulation.LimitDisk("db", 0)
			if _, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil); err == nil {
				t.Fatal("a store was created on a full disk")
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

// TestDSTCrashRecoverySlowDisk is the every-commit crash schedule over
// a disk twenty times slower: the same cut time lands within the first
// commits, where the file head and the registry are still young.
func TestDSTCrashRecoverySlowDisk(t *testing.T) {
	const perOp = 20 * dstDiskLatency
	for _, seed := range dstSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			dstSim(t, seed, func(t *testing.T) {
				var p dstProgress
				dstSlowHostAt(perOp, func() {
					go func() {
						db, err := pando.Create(dstPath, pando.Options{MaxSize: 1 << 26}, nil)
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
				dstCut(t, seed, 50*time.Millisecond, 6*perOp, p.committed.Load, 0, 400)
				simulation.Host("db", simulation.HostConfig{}, func() {
					dstVerify(t, p.committed.Load(), false)
				})
			})
		})
	}
}
