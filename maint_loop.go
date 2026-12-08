package pando

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/greatliontech/pando/internal/file"
)

// MaintenanceOptions configures the engine-owned background maintenance loop
// enabled via Options.Maintenance.
type MaintenanceOptions struct {
	// Interval is the duration between maintenance ticks (<= 0 defaults to 1m).
	Interval time.Duration
	// CompactBudget is the per-tick relocation budget in 4 KiB units for both
	// compaction and defragmentation (0 defaults to 256, and a negative value
	// disables both background compaction and background defragmentation while
	// still allowing leak sweeps and scrubs).
	CompactBudget int
	// ScrubEvery runs a full DB.Scrub every n ticks (<= 0 disables background
	// scrubs).
	ScrubEvery int
}

const (
	maintCompactPassEvery = 8
	maintDrainEvery       = 8
	maintDefragStartEvery = 8

	maintAccelFactor = maintCompactPassEvery
	maintAccelQuota  = 64
)

// maintLoop is the background scheduler over sweep, compact, defrag, and scrub.
type maintLoop struct {
	ctx    context.Context
	cancel context.CancelFunc
	stop   chan struct{}
	wg     sync.WaitGroup
}

func (db *DB) startMaintenance(opt MaintenanceOptions) {
	if opt.Interval <= 0 {
		opt.Interval = time.Minute
	}
	if opt.CompactBudget == 0 {
		opt.CompactBudget = 256
	}
	db.sched.accelQuota = maintAccelQuota
	mctx, cancel := context.WithCancel(context.Background())
	db.maint = &maintLoop{ctx: mctx, cancel: cancel, stop: make(chan struct{})}
	db.maint.wg.Add(1)
	go func() {
		defer db.maint.wg.Done()
		tick := time.NewTicker(opt.Interval)
		defer tick.Stop()
		n := 0
		for {
			select {
			case <-db.maint.stop:
				return
			case <-mctx.Done():
				return
			case <-tick.C:
			}
			n++
			db.maintTick(opt, n)
		}
	}()
}

// maintTick is one loop tick's dispatch — extracted from the loop
// goroutine so the batching semantics are unit-testable, and called only
// from that goroutine (sched is its confined state).
func (db *DB) maintTick(opt MaintenanceOptions, n int) {
	ctx := context.Background()
	if db.maint != nil && db.maint.ctx != nil {
		ctx = db.maint.ctx
	}
	shuttingDown := func() bool {
		return ctx.Err() != nil || db.gate.closing.Load()
	}
	if shuttingDown() {
		return
	}
	if db.coord != nil {
		db.coord.ReapStaleReaders()
	}
	failed := func(err error) {
		if err != nil {
			// Normal shutdown cancellation or closure from Close()/stopMaintenance() is not a maintenance fault.
			if errors.Is(err, ErrClosed) || (ctx.Err() != nil && errors.Is(err, context.Canceled)) {
				return
			}
			db.stats.maintErrors.Add(1)
		}
	}
	refused := db.sched.sweepRefusedAt
	leak := db.p.Quarantined() > 0 || db.leakArmed() || db.committed.Load().Meta().Flags&file.FlagLeakPending != 0
	if !leak && db.coord != nil && opt.CompactBudget <= 0 && db.coord.CommittedSeq() > db.committed.Load().Seq() {
		// When compaction is disabled, sync with peer commits on ticks where
		// <path>.lock advanced so peer-armed FlagLeakPending or RPL quarantine
		// still triggers SweepLeaked.
		failed(db.Update(ctx, func(*Tx) error { return nil }))
		if shuttingDown() {
			return
		}
		leak = db.p.Quarantined() > 0 || db.leakArmed() || db.committed.Load().Meta().Flags&file.FlagLeakPending != 0
	}
	if leak && (refused == 0 || (n-refused)%maintDrainEvery == 0) {
		_, err := db.SweepLeaked(ctx)
		failed(err)
		if shuttingDown() {
			return
		}
		db.sched.sweepRefusedAt = 0
		if errors.Is(err, ErrCorrupt) {
			db.sched.sweepRefusedAt = n
		}
	}
	due := func(refusedAt int) bool {
		return refusedAt == 0 || (n-refusedAt)%maintDrainEvery == 0
	}
	runC, runD := due(db.sched.compactRefusedAt), due(db.sched.defragRefusedAt)
	if opt.CompactBudget > 0 && (runC || runD) {
		if runC {
			db.sched.compactRefusedAt = 0
		}
		if runD {
			db.sched.defragRefusedAt = 0
		}
		pair := func(accelerated bool) bool {
			if shuttingDown() {
				return false
			}
			if runC && db.sched.compactRefusedAt == 0 {
				_, err := db.compactStep(ctx, opt.CompactBudget, true, accelerated)
				failed(err)
				if shuttingDown() {
					return false
				}
				if errors.Is(err, ErrCorrupt) {
					db.sched.compactRefusedAt = n
				}
			}
			if runD && db.sched.defragRefusedAt == 0 {
				_, err := db.defragStep(ctx, opt.CompactBudget, true, accelerated)
				failed(err)
				if shuttingDown() {
					return false
				}
				if errors.Is(err, ErrCorrupt) {
					db.sched.defragRefusedAt = n
				}
			}
			return (runC && db.sched.compactRefusedAt == 0) || (runD && db.sched.defragRefusedAt == 0)
		}
		acc := db.sched.accelQuota > 0
		if acc {
			db.sched.accelQuota--
		}
		ok := pair(acc)
		// Yield extra burst pairs under foreground write backlog
		// (REQ-maint-loop) without spending remaining accelQuota.
		for i := 1; ok && i < maintAccelFactor && db.sched.accelQuota > 0 && db.WritePressure().Backlog == 0; i++ {
			db.sched.accelQuota--
			ok = pair(true)
		}
	}
	if shuttingDown() {
		return
	}
	if opt.ScrubEvery > 0 && n%opt.ScrubEvery == 0 {
		_, err := db.Scrub(ctx)
		failed(err)
	}
}

func (db *DB) stopMaintenance() {
	if db.maint == nil {
		return
	}
	db.maint.cancel()
	close(db.maint.stop)
	db.maint.wg.Wait()
	db.maint = nil
	if !db.gate.closing.Load() && (db.defrag != nil || db.p.CircuitExclusionCount() > 0) {
		_ = db.Update(context.Background(), func(tx *Tx) error {
			db.p.SetCircuitExclusions(nil)
			db.defrag = nil
			return nil
		})
	}
}
