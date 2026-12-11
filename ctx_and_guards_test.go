package pando

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

func openFaultyDB(t *testing.T, opt Options) (*DB, *faultVFS) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fault.pando")
	osv, err := pager.CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	fv := &faultVFS{VFS: osv}
	db, err := openOrCreateWithVFS(path, opt, fv)
	if err != nil {
		t.Fatal(err)
	}
	return db, fv
}

// cancelAfterContext wraps a cancelable parent context and automatically
// cancels it once Err() has been polled n times, enabling deterministic
// mid-walk and mid-write cancellation tests without timing races.
type cancelAfterContext struct {
	context.Context
	cancel context.CancelFunc
	limit  int64
	calls  atomic.Int64
}

func newCancelAfterContext(limit int64) (*cancelAfterContext, context.CancelFunc) {
	base, cancel := context.WithCancel(context.Background())
	return &cancelAfterContext{
		Context: base,
		cancel:  cancel,
		limit:   limit,
	}, cancel
}

func (c *cancelAfterContext) Err() error {
	if c.calls.Add(1) >= c.limit {
		c.cancel()
	}
	return c.Context.Err()
}

type uncomparableCtxErr struct {
	tags []string
}

func (uncomparableCtxErr) Error() string { return "custom uncomparable cancel" }

// customErrCancelContext wraps cancelAfterContext and returns a caller-supplied
// error on every Err() call once canceled, exercising fresh wrapped errors and
// uncomparable error types without interface equality panics.
type customErrCancelContext struct {
	*cancelAfterContext
	makeErr func() error
}

func (c *customErrCancelContext) Err() error {
	if c.cancelAfterContext.Err() != nil {
		return c.makeErr()
	}
	return nil
}

func TestCloneToContextCancellationAndPrecedence(t *testing.T) {
	for _, mode := range []struct {
		name string
		opt  Options
		mem  bool
	}{
		{"plain", Options{}, false},
		{"encrypted", Options{EncryptionKey: bytes.Repeat([]byte{0x33}, 32)}, false},
		{"memory", Options{Memory: true}, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			var db *DB
			var err error
			if mode.mem {
				db, err = Create("", mode.opt, nil)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				db, _ = openTemp(t, mode.opt)
			}
			defer db.Close()

			if err := db.Update(context.Background(), func(tx *Tx) error {
				for ti := 0; ti < 4; ti++ {
					tr, err := tx.CreateTree(fmt.Sprintf("t%d", ti), TreeConfig{
						Branch:       BranchBuffered,
						SidecarDepth: 2,
					})
					if err != nil {
						return err
					}
					for k := 0; k < 120; k++ {
						val := bytes.Repeat([]byte{byte('a' + ti)}, 64)
						if k%30 == 0 {
							val = bytes.Repeat([]byte{byte('A' + ti)}, 5000) // overflow run
						}
						if err := tr.Put([]byte(fmt.Sprintf("k%04d", k)), val); err != nil {
							return err
						}
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			sn, err := db.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer sn.Close()

			// 1. Pre-canceled context (Canceled and DeadlineExceeded): leaves dir empty.
			preDir := t.TempDir()
			canceled, cancel := context.WithCancel(context.Background())
			cancel()
			if err := sn.CloneTo(canceled, filepath.Join(preDir, "canceled.pando")); !errors.Is(err, context.Canceled) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("CloneTo(canceled) = %v, want context.Canceled (not ErrCorrupt)", err)
			}
			expired, cancelExp := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancelExp()
			if err := sn.CloneTo(expired, filepath.Join(preDir, "expired.pando")); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("CloneTo(expired) = %v, want context.DeadlineExceeded", err)
			}
			if entries, err := os.ReadDir(preDir); err != nil || len(entries) != 0 {
				t.Fatalf("pre-canceled CloneTo touched dir: entries=%v err=%v", entries, err)
			}

			// 2. Measure total Err() polls on a full CloneTo using a high limit so we can
			// deterministically fire cancellation both mid-walk (reachOf) and mid-write (WriteImage).
			probeDir := t.TempDir()
			probeCtx, probeCancel := newCancelAfterContext(1 << 30)
			defer probeCancel()
			if err := sn.CloneTo(probeCtx, filepath.Join(probeDir, "full.pando")); err != nil {
				t.Fatalf("full CloneTo probe: %v", err)
			}
			totalPolls := probeCtx.calls.Load()
			if totalPolls < 10 {
				t.Fatalf("expected >= 10 ctx.Err() checkpoints during CloneTo, got %d", totalPolls)
			}

			// Mid-walk (early) and mid-write (near end, inside WriteImage) cancellation points.
			for _, tc := range []struct {
				label string
				at    int64
			}{
				{"mid-walk", max(2, totalPolls/4)},
				{"mid-write", totalPolls - 2},
				{"pre-install", totalPolls},
			} {
				dir := t.TempDir()
				dst := filepath.Join(dir, tc.label+".pando")
				cctx, ccancel := newCancelAfterContext(tc.at)
				err := sn.CloneTo(cctx, dst)
				ccancel()
				if !errors.Is(err, context.Canceled) || errors.Is(err, ErrCorrupt) {
					t.Fatalf("%s CloneTo(at=%d/%d) = %v, want context.Canceled (not ErrCorrupt)", tc.label, tc.at, totalPolls, err)
				}
				if entries, rerr := os.ReadDir(dir); rerr != nil || len(entries) != 0 {
					t.Fatalf("%s canceled CloneTo leaked files: entries=%v err=%v", tc.label, entries, rerr)
				}
			}

			// 3. Snapshot remains fully usable after repeated cancellations; nil ctx also works.
			okPath := filepath.Join(t.TempDir(), "ok.pando")
			if err := sn.CloneTo(nil, okPath); err != nil {
				t.Fatalf("CloneTo(nil) after cancellations: %v", err)
			}
			reopenOpt := Options{ReadOnly: true, EncryptionKey: mode.opt.EncryptionKey}
			rdb, err := Open(okPath, reopenOpt)
			if err != nil {
				t.Fatalf("Open cloned file: %v", err)
			}
			if _, err := rdb.Scrub(context.Background()); err != nil {
				rdb.Close()
				t.Fatalf("Scrub cloned file: %v", err)
			}
			rdb.Close()

			// 4. Precedence: closed Snapshot beats canceled ctx.
			if err := sn.Close(); err != nil {
				t.Fatal(err)
			}
			if err := sn.CloneTo(canceled, filepath.Join(t.TempDir(), "closed.pando")); !errors.Is(err, ErrSnapshotClosed) {
				t.Fatalf("CloneTo(canceled) on closed Snapshot = %v, want ErrSnapshotClosed", err)
			}
		})
	}

	t.Run("faulted-precedence", func(t *testing.T) {
		db, fv := openFaultyDB(t, Options{Anchored: true})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
		sn, err := db.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer sn.Close()
		fv.failSync.Store(true)
		if err := db.Checkpoint(context.Background()); !errors.Is(err, ErrFaulted) {
			t.Fatalf("Checkpoint under fault = %v, want ErrFaulted", err)
		}
		fv.failSync.Store(false)

		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		if err := sn.CloneTo(canceled, filepath.Join(t.TempDir(), "fault.pando")); !errors.Is(err, ErrFaulted) {
			t.Fatalf("CloneTo(canceled) on faulted DB = %v, want ErrFaulted", err)
		}
	})
}

func TestScrubContextCancellationAndFaultVerdicts(t *testing.T) {
	t.Run("cancel-mid-walk-plain-and-encrypted", func(t *testing.T) {
		for _, enc := range []bool{false, true} {
			name := "plain"
			opt := Options{}
			if enc {
				name = "encrypted"
				opt.EncryptionKey = bytes.Repeat([]byte{0x77}, 32)
			}
			t.Run(name, func(t *testing.T) {
				db, _ := openTemp(t, opt)
				defer db.Close()
				if err := db.Update(context.Background(), func(tx *Tx) error {
					for ti := 0; ti < 6; ti++ {
						tr, err := tx.CreateTree(fmt.Sprintf("t%d", ti), TreeConfig{
							Branch:       BranchBuffered,
							SidecarDepth: 2,
						})
						if err != nil {
							return err
						}
						for k := 0; k < 150; k++ {
							val := bytes.Repeat([]byte{byte('a' + ti)}, 64)
							if k%50 == 0 {
								val = bytes.Repeat([]byte{byte('Z' - ti)}, 5000)
							}
							if err := tr.Put([]byte(fmt.Sprintf("k%04d", k)), val); err != nil {
								return err
							}
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}

				// Clean baseline with nil ctx and full poll count.
				fullRep, err := db.Scrub(nil)
				if err != nil || len(fullRep.Faults) != 0 || fullRep.Units < 10 {
					t.Fatalf("Scrub(nil) = (%+v, %v), want clean report with >=10 units", fullRep, err)
				}
				probeCtx, probeCancel := newCancelAfterContext(1 << 30)
				defer probeCancel()
				if _, err := db.Scrub(probeCtx); err != nil {
					t.Fatalf("Scrub(probe): %v", err)
				}
				totalPolls := probeCtx.calls.Load()

				// Pre-canceled context: returns ctx.Err(), zero units verified.
				unitsBefore := db.Stats().ScrubbedUnits
				preCtx, preCancel := context.WithCancel(context.Background())
				preCancel()
				preRep, err := db.Scrub(preCtx)
				if !errors.Is(err, context.Canceled) || errors.Is(err, ErrCorrupt) {
					t.Fatalf("pre-canceled Scrub = %v, want context.Canceled (not ErrCorrupt)", err)
				}
				if preRep.Units != 0 || preRep.Runs != 0 || len(preRep.Faults) != 0 || db.Stats().ScrubbedUnits != unitsBefore {
					t.Fatalf("pre-canceled Scrub did work: rep=%+v unitsBefore=%d after=%d", preRep, unitsBefore, db.Stats().ScrubbedUnits)
				}

				// Mid-walk cancellation: returns partial rep + context.Canceled, zero ScrubFaults!
				midCtx, midCancel := newCancelAfterContext(max(3, totalPolls/3))
				midRep, err := db.Scrub(midCtx)
				midCancel()
				if !errors.Is(err, context.Canceled) || errors.Is(err, ErrCorrupt) {
					t.Fatalf("mid-walk Scrub = %v, want context.Canceled (not ErrCorrupt)", err)
				}
				if len(midRep.Faults) != 0 {
					t.Fatalf("mid-walk canceled Scrub polluted Faults: %+v", midRep.Faults)
				}
				if midRep.Units >= fullRep.Units {
					t.Fatalf("mid-walk canceled Scrub verified %d >= full %d units", midRep.Units, fullRep.Units)
				}
			})
		}
	})

	t.Run("precedence-closed-and-faulted", func(t *testing.T) {
		db, fv := openFaultyDB(t, Options{Anchored: true})
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
		fv.failSync.Store(true)
		if err := db.Checkpoint(context.Background()); !errors.Is(err, ErrFaulted) {
			t.Fatalf("Checkpoint = %v, want ErrFaulted", err)
		}
		fv.failSync.Store(false)

		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := db.Scrub(canceled); !errors.Is(err, ErrFaulted) {
			t.Fatalf("Scrub(canceled) on faulted DB = %v, want ErrFaulted", err)
		}
		_ = db.Close()
		if _, err := db.Scrub(canceled); !errors.Is(err, ErrClosed) {
			t.Fatalf("Scrub(canceled) on closed DB = %v, want ErrClosed", err)
		}
	})

	t.Run("mixed-faults-and-maint-loop-attribution", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("good", TreeConfig{})
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte("v")); err != nil {
				return err
			}
			// Plant an undecodable registry record (ErrStructure) alongside a live tree.
			bad := plantedRecord()
			bad.Policy = tree.PolicyFence
			return tx.reg().Put([]byte("bad"), tree.EncodeRegRecord(bad))
		}); err != nil {
			t.Fatal(err)
		}
		var goodRoot node.UnitID
		if err := db.View(func(tx *Tx) error {
			raw, _, err := tx.reg().Get([]byte("good"))
			if err != nil {
				return err
			}
			rec, err := tree.DecodeRegRecord(raw)
			if err != nil {
				return err
			}
			goodRoot = rec.Root
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// Corrupt good's root page (ErrDigest) so Scrub sees BOTH ErrStructure and ErrDigest!
		rotAt(t, path, goodRoot, 64, []byte{0xFF, 0xFF})

		rep, err := db.Scrub(context.Background())
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrStructure) || !errors.Is(err, ErrDigest) {
			t.Fatalf("mixed-fault Scrub err = %v, want ErrCorrupt + ErrStructure + ErrDigest", err)
		}
		if len(rep.Faults) != 2 {
			t.Fatalf("mixed-fault Scrub len(Faults) = %d, want 2 (%+v)", len(rep.Faults), rep.Faults)
		}

		// Background maintTick with ScrubEvery=1 must now count tree/record scrub faults in MaintErrors!
		errBefore := db.Stats().MaintErrors
		db.maintTick(MaintenanceOptions{CompactBudget: -1, ScrubEvery: 1}, 1)
		if got := db.Stats().MaintErrors; got != errBefore+1 {
			t.Fatalf("maintTick ScrubEvery on corrupt tree: MaintErrors=%d, want %d", got, errBefore+1)
		}
	})

	t.Run("cancel-after-earlier-fault-reports-canceled-with-partial-faults", func(t *testing.T) {
		db, path := openTemp(t, Options{})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			for ti := 0; ti < 4; ti++ {
				tr, err := tx.CreateTree(fmt.Sprintf("t%d", ti), TreeConfig{})
				if err != nil {
					return err
				}
				for k := 0; k < 60; k++ {
					if err := tr.Put([]byte(fmt.Sprintf("k%04d", k)), bytes.Repeat([]byte{'v'}, 64)); err != nil {
						return err
					}
				}
			}
			// Plant a corrupt record early in sort order ("0bad") so it is hit before t0..t3.
			bad := plantedRecord()
			bad.Policy = tree.PolicyFence
			return tx.reg().Put([]byte("0bad"), tree.EncodeRegRecord(bad))
		}); err != nil {
			t.Fatal(err)
		}
		_ = path
		probeCtx, probeCancel := newCancelAfterContext(1 << 30)
		defer probeCancel()
		fullRep, fullErr := db.Scrub(probeCtx)
		if !errors.Is(fullErr, ErrCorrupt) || len(fullRep.Faults) != 1 {
			t.Fatalf("full scrub = (%+v, %v), want 1 fault + ErrCorrupt", fullRep, fullErr)
		}
		// Cancel halfway through t0..t3 after "0bad" was already recorded.
		midCtx, midCancel := newCancelAfterContext(max(4, probeCtx.calls.Load()/2))
		midRep, err := db.Scrub(midCtx)
		midCancel()
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrCorrupt) {
			t.Fatalf("mid-cancel after earlier fault = %v, want context.Canceled (not ErrCorrupt)", err)
		}
		if len(midRep.Faults) != 1 || !errors.Is(midRep.Faults[0].Err, ErrStructure) {
			t.Fatalf("mid-cancel partial Faults = %+v, want earlier ErrStructure fault preserved", midRep.Faults)
		}
		if midRep.Units >= fullRep.Units {
			t.Fatalf("mid-cancel Units=%d >= full=%d", midRep.Units, fullRep.Units)
		}
	})

	t.Run("stop-maintenance-cancel-does-not-inflate-maint-errors", func(t *testing.T) {
		// 1. Real DB.Close() must cancel an in-flight maintTick BEFORE waiting on
		// active updates/views to drain, and neither cancellation nor ErrClosed may
		// inflate Stats.MaintErrors.
		db, _ := openTemp(t, Options{
			Maintenance: &MaintenanceOptions{Interval: time.Hour, CompactBudget: 16, ScrubEvery: 1},
		})
		entered := make(chan struct{})
		release := make(chan struct{})
		stallDone := make(chan error, 1)
		go func() {
			stallDone <- db.Update(context.Background(), func(tx *Tx) error {
				close(entered)
				<-release
				return nil
			})
		}()
		<-entered

		tickDone := make(chan struct{})
		go func() {
			defer close(tickDone)
			db.maintTick(MaintenanceOptions{CompactBudget: 16, ScrubEvery: 1}, 1)
		}()
		deadline := time.Now().Add(2 * time.Second)
		for db.WritePressure().Backlog < 2 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}

		// Close() runs concurrently while the stalled Update holds the committer:
		// Close's onClosing hook must cancel maint.ctx immediately so maintTick
		// exits BEFORE release is closed (otherwise Close waited for committer
		// before canceling maintenance).
		closeDone := make(chan error, 1)
		go func() {
			closeDone <- db.Close()
		}()
		select {
		case <-tickDone:
		case <-time.After(2 * time.Second):
			close(release)
			<-closeDone
			t.Fatal("DB.Close did not cancel in-flight maintTick before waiting on committer")
		}
		close(release)
		if err := <-stallDone; err != nil {
			t.Fatalf("stall Update: %v", err)
		}
		if err := <-closeDone; err != nil {
			t.Fatalf("DB.Close: %v", err)
		}
		if got := db.Stats().MaintErrors; got != 0 {
			t.Fatalf("DB.Close interrupting in-flight maintTick incremented MaintErrors to %d, want 0", got)
		}

		// 2. Post-Close tick exits immediately without bumping MaintErrors.
		db.maintTick(MaintenanceOptions{CompactBudget: 16, ScrubEvery: 1}, 2)
		if got := db.Stats().MaintErrors; got != 0 {
			t.Fatalf("post-Close maintTick incremented MaintErrors to %d, want 0", got)
		}

		// 3. Live background maintenance loop running frequent Scrubs shuts down
		// cleanly under Close() with MaintErrors == 0.
		db2, _ := openTemp(t, Options{
			Maintenance: &MaintenanceOptions{Interval: time.Millisecond, CompactBudget: -1, ScrubEvery: 1},
		})
		if err := db2.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 200; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k%04d", i)), bytes.Repeat([]byte{'x'}, 128)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = db2.Close()
			t.Fatal(err)
		}
		waitScrub := time.Now().Add(2 * time.Second)
		for db2.Stats().ScrubbedUnits == 0 && time.Now().Before(waitScrub) {
			time.Sleep(time.Millisecond)
		}
		if err := db2.Close(); err != nil {
			t.Fatalf("db2.Close: %v", err)
		}
		if got := db2.Stats().MaintErrors; got != 0 {
			t.Fatalf("live background Scrub Close incremented MaintErrors to %d, want 0", got)
		}
	})

	t.Run("custom-wrapped-and-uncomparable-ctx-errors", func(t *testing.T) {
		db, _ := openTemp(t, Options{})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			for ti := 0; ti < 3; ti++ {
				tr, err := tx.CreateTree(fmt.Sprintf("t%d", ti), TreeConfig{})
				if err != nil {
					return err
				}
				for k := 0; k < 100; k++ {
					if err := tr.Put([]byte(fmt.Sprintf("k%04d", k)), bytes.Repeat([]byte{'v'}, 64)); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		probeCtx, probeCancel := newCancelAfterContext(1 << 30)
		defer probeCancel()
		if _, err := db.Scrub(probeCtx); err != nil {
			t.Fatal(err)
		}
		mid := max(4, probeCtx.calls.Load()/2)

		for _, tc := range []struct {
			name    string
			makeErr func() error
		}{
			{"fresh-wrapped-canceled", func() error { return fmt.Errorf("aborted: %w", context.Canceled) }},
			{"uncomparable-custom", func() error { return uncomparableCtxErr{tags: []string{"abort"}} }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				base, cancel := newCancelAfterContext(mid)
				defer cancel()
				cctx := &customErrCancelContext{cancelAfterContext: base, makeErr: tc.makeErr}
				rep, err := db.Scrub(cctx)
				if err == nil || errors.Is(err, ErrCorrupt) {
					t.Fatalf("Scrub(%s) = (%+v, %v), want non-nil non-ErrCorrupt cancellation error", tc.name, rep, err)
				}
				if len(rep.Faults) != 0 {
					t.Fatalf("Scrub(%s) polluted rep.Faults: %+v", tc.name, rep.Faults)
				}
			})
		}
	})
}

func TestMaintenanceStepsContextCancellationAndPrecedence(t *testing.T) {
	t.Run("pre-canceled-and-precedence", func(t *testing.T) {
		db, fv := openFaultyDB(t, Options{Anchored: true})
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}

		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		expired, cancelExp := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancelExp()

		if _, err := db.SweepLeaked(canceled); !errors.Is(err, context.Canceled) {
			t.Fatalf("SweepLeaked(canceled) = %v, want context.Canceled", err)
		}
		if _, err := db.SweepLeaked(expired); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("SweepLeaked(expired) = %v, want context.DeadlineExceeded", err)
		}
		if _, err := db.CompactStep(canceled, 16); !errors.Is(err, context.Canceled) {
			t.Fatalf("CompactStep(canceled, 16) = %v, want context.Canceled", err)
		}
		if _, err := db.CompactStep(canceled, 0); err == nil || errors.Is(err, context.Canceled) {
			t.Fatalf("CompactStep(canceled, 0) = %v, want budget validation error before ctx", err)
		}
		if _, err := db.DefragStep(canceled, 16); !errors.Is(err, context.Canceled) {
			t.Fatalf("DefragStep(canceled, 16) = %v, want context.Canceled", err)
		}
		if _, err := db.DefragStep(canceled, 0); err == nil || errors.Is(err, context.Canceled) {
			t.Fatalf("DefragStep(canceled, 0) = %v, want budget validation error before ctx", err)
		}

		// Faulted beats canceled ctx.
		fv.failSync.Store(true)
		if err := db.Checkpoint(context.Background()); !errors.Is(err, ErrFaulted) {
			t.Fatalf("Checkpoint = %v, want ErrFaulted", err)
		}
		fv.failSync.Store(false)
		if _, err := db.SweepLeaked(canceled); !errors.Is(err, ErrFaulted) {
			t.Fatalf("SweepLeaked(canceled) faulted = %v, want ErrFaulted", err)
		}
		if _, err := db.CompactStep(canceled, 16); !errors.Is(err, ErrFaulted) {
			t.Fatalf("CompactStep(canceled) faulted = %v, want ErrFaulted", err)
		}
		if _, err := db.DefragStep(canceled, 16); !errors.Is(err, ErrFaulted) {
			t.Fatalf("DefragStep(canceled) faulted = %v, want ErrFaulted", err)
		}

		// Closed beats canceled ctx and faulted.
		_ = db.Close()
		if _, err := db.SweepLeaked(canceled); !errors.Is(err, ErrClosed) {
			t.Fatalf("SweepLeaked(canceled) closed = %v, want ErrClosed", err)
		}
		if _, err := db.CompactStep(canceled, 16); !errors.Is(err, ErrClosed) {
			t.Fatalf("CompactStep(canceled) closed = %v, want ErrClosed", err)
		}
		if _, err := db.DefragStep(canceled, 16); !errors.Is(err, ErrClosed) {
			t.Fatalf("DefragStep(canceled) closed = %v, want ErrClosed", err)
		}
	})

	t.Run("queued-cancel-and-mid-mark-sweep-cancel", func(t *testing.T) {
		db, _ := openTemp(t, Options{Anchored: true})
		defer db.Close()
		if err := db.Update(context.Background(), func(tx *Tx) error {
			for ti := 0; ti < 4; ti++ {
				tr, err := tx.CreateTree(fmt.Sprintf("t%d", ti), TreeConfig{})
				if err != nil {
					return err
				}
				for k := 0; k < 100; k++ {
					if err := tr.Put([]byte(fmt.Sprintf("k%04d", k)), bytes.Repeat([]byte{'v'}, 64)); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		// Block the committer inside a stalled Update, queue CompactStep / DefragStep / SweepLeaked,
		// cancel them while queued, and confirm all 3 return context.Canceled before release.
		entered := make(chan struct{})
		release := make(chan struct{})
		stallDone := make(chan error, 1)
		go func() {
			stallDone <- db.Update(context.Background(), func(tx *Tx) error {
				close(entered)
				<-release
				return nil
			})
		}()
		<-entered

		c1, cancel1 := context.WithCancel(context.Background())
		c2, cancel2 := context.WithCancel(context.Background())
		c3, cancel3 := context.WithCancel(context.Background())
		d1 := make(chan error, 1)
		d2 := make(chan error, 1)
		d3 := make(chan error, 1)
		go func() { _, err := db.CompactStep(c1, 16); d1 <- err }()
		go func() { _, err := db.DefragStep(c2, 16); d2 <- err }()
		go func() { _, err := db.SweepLeaked(c3); d3 <- err }()

		deadline := time.Now().Add(2 * time.Second)
		for db.WritePressure().Backlog < 4 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		cancel1()
		cancel2()
		cancel3()

		for name, ch := range map[string]chan error{"CompactStep": d1, "DefragStep": d2, "SweepLeaked": d3} {
			select {
			case err := <-ch:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("queued canceled %s = %v, want context.Canceled", name, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("queued canceled %s did not return promptly", name)
			}
		}
		close(release)
		if err := <-stallDone; err != nil {
			t.Fatalf("stall Update: %v", err)
		}

		// Mid-mark-walk SweepLeaked cancellation: rolls back cleanly with 0 swept units.
		// Measure polls on a clean SweepLeaked first, then cancel halfway through markAcquirable.
		probeCtx, probeCancel := newCancelAfterContext(1 << 30)
		defer probeCancel()
		if _, err := db.SweepLeaked(probeCtx); err != nil {
			t.Fatalf("SweepLeaked(probe): %v", err)
		}
		totalPolls := probeCtx.calls.Load()
		if totalPolls < 6 {
			t.Fatalf("expected >= 6 ctx.Err() polls during SweepLeaked, got %d", totalPolls)
		}
		midCtx, midCancel := newCancelAfterContext(totalPolls / 2)
		swept, err := db.SweepLeaked(midCtx)
		midCancel()
		if !errors.Is(err, context.Canceled) || swept != 0 {
			t.Fatalf("mid-mark SweepLeaked = (%d, %v), want (0, context.Canceled)", swept, err)
		}
		// Follow-up nil-ctx calls all work cleanly (zero-overhead fast path).
		if err := db.Update(nil, func(tx *Tx) error { return nil }); err != nil {
			t.Fatalf("Update(nil): %v", err)
		}
		if err := db.UpdateScoped(nil, []string{"t0"}, func(tx *Tx) error { return nil }); err != nil {
			t.Fatalf("UpdateScoped(nil): %v", err)
		}
		if err := db.Checkpoint(nil); err != nil {
			t.Fatalf("Checkpoint(nil): %v", err)
		}
		if _, err := db.SweepLeaked(nil); err != nil {
			t.Fatalf("SweepLeaked(nil): %v", err)
		}
		if _, err := db.CompactStep(nil, 16); err != nil {
			t.Fatalf("CompactStep(nil): %v", err)
		}
		if _, err := db.DefragStep(nil, 16); err != nil {
			t.Fatalf("DefragStep(nil): %v", err)
		}
	})

	t.Run("post-relocate-pre-checkpoint-cancel", func(t *testing.T) {
		db, _ := openTemp(t, Options{Anchored: true})
		defer db.Close()
		// Seed data, delete early keys to create pooled holes, then write tail data so
		// CompactStep has live tail units to relocate into lower pooled units.
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			for i := 0; i < 300; i++ {
				if err := tr.Put([]byte(fmt.Sprintf("k%04d", i)), bytes.Repeat([]byte{'a'}, 128)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Checkpoint(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.DeleteRange([]byte("k0000"), []byte("k0200"))
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Checkpoint(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Measure exact Err() polls performed by one Update(ctx, ...), then cancel on
		// the very next poll so Update succeeds and follow-up Checkpoint(ctx) cancels.
		probeCtx, probeCancel := newCancelAfterContext(1 << 30)
		defer probeCancel()
		if err := db.Update(probeCtx, func(tx *Tx) error { return nil }); err != nil {
			t.Fatal(err)
		}
		updatePolls := probeCtx.calls.Load()
		if updatePolls == 0 {
			t.Fatalf("expected >0 ctx.Err() polls in Update")
		}

		compactCtx, compactCancel := newCancelAfterContext(updatePolls + 1)
		crep, cerr := db.CompactStep(compactCtx, 32)
		compactCancel()
		if !errors.Is(cerr, context.Canceled) {
			t.Fatalf("CompactStep canceled at follow-up Checkpoint = (%+v, %v), want context.Canceled", crep, cerr)
		}
		if crep.Moved == 0 {
			t.Fatalf("CompactStep canceled at follow-up Checkpoint lost Moved count: %+v", crep)
		}

		defragCtx, defragCancel := newCancelAfterContext(updatePolls + 1)
		_, derr := db.DefragStep(defragCtx, 16)
		defragCancel()
		if !errors.Is(derr, context.Canceled) {
			t.Fatalf("DefragStep canceled at follow-up Checkpoint = %v, want context.Canceled", derr)
		}

		// A subsequent Checkpoint and Scrub succeed cleanly.
		if err := db.Checkpoint(context.Background()); err != nil {
			t.Fatalf("follow-up Checkpoint: %v", err)
		}
		if rep, err := db.Scrub(context.Background()); err != nil || len(rep.Faults) != 0 {
			t.Fatalf("follow-up Scrub = (%+v, %v)", rep, err)
		}
	})
}

func TestCursorInvalidatedErrAndValueBeforeNextStep(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  TreeConfig
	}{
		{"plain-interleaved", TreeConfig{Leaf: LeafInterleaved, Branch: BranchPlain}},
		{"buffered-segregated", TreeConfig{Leaf: LeafSegregated, Branch: BranchBuffered, SidecarDepth: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Create("", Options{Memory: true}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			if err := db.Update(context.Background(), func(tx *Tx) error {
				a, err := tx.CreateTree("a", tc.cfg)
				if err != nil {
					return err
				}
				b, err := tx.CreateTree("b", tc.cfg)
				if err != nil {
					return err
				}
				if err := a.Put([]byte("k1"), []byte("v1")); err != nil {
					return err
				}
				if err := a.Put([]byte("k2"), bytes.Repeat([]byte{'X'}, 5000)); err != nil {
					return err
				}
				return b.Put([]byte("b1"), []byte("bv1"))
			}); err != nil {
				t.Fatal(err)
			}

			// Mutating a different tree in the same Update must NOT invalidate cursor on "a".
			if err := db.Update(context.Background(), func(tx *Tx) error {
				a, _ := tx.Tree("a")
				b, _ := tx.Tree("b")
				c := a.Cursor()
				if !c.First() {
					return fmt.Errorf("a.First failed: %v", c.Err())
				}
				if err := b.Put([]byte("b2"), []byte("bv2")); err != nil {
					return err
				}
				if !c.Valid() || c.Err() != nil {
					return fmt.Errorf("mutating unrelated tree invalidated cursor: Valid=%v Err=%v", c.Valid(), c.Err())
				}
				if v, err := c.Value(); err != nil || string(v) != "v1" {
					return fmt.Errorf("Value after unrelated tree mutation = (%q, %v), want (v1, nil)", v, err)
				}
				if !c.Next() || string(c.Key()) != "k2" {
					return fmt.Errorf("Next after unrelated tree mutation failed: valid=%v key=%q err=%v", c.Valid(), c.Key(), c.Err())
				}
				// Normal exhaustion leaves Err() == nil and Value() == (nil, nil).
				if c.Next() {
					return fmt.Errorf("expected exhaustion after k2")
				}
				if c.Valid() || c.Err() != nil {
					return fmt.Errorf("exhausted cursor: Valid=%v Err=%v, want false nil", c.Valid(), c.Err())
				}
				if v, err := c.Value(); v != nil || err != nil {
					return fmt.Errorf("exhausted cursor Value() = (%q, %v), want (nil, nil)", v, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			// Mutating the SAME tree via Put, Delete, DeleteRange, or Load must make
			// Valid()==false, Key()==nil, Err()==ErrCursorInvalidated, and Value()==(nil, ErrCursorInvalidated)
			// IMMEDIATELY — even before calling Next()/Prev()/Seek*().
			for _, mut := range []struct {
				name string
				run  func(a *Tree) error
			}{
				{"Put", func(a *Tree) error { return a.Put([]byte("k3"), []byte("v3")) }},
				{"Delete", func(a *Tree) error { _, err := a.Delete([]byte("k1")); return err }},
				{"DeleteRange", func(a *Tree) error { return a.DeleteRange([]byte("k1"), []byte("k2")) }},
				{"Load", func(a *Tree) error {
					done := false
					return a.Load(func() ([]byte, []byte, bool, error) {
						if done {
							return nil, nil, false, nil
						}
						done = true
						return []byte("m1"), []byte("mv1"), true, nil
					})
				}},
			} {
				for _, pos := range []struct {
					label string
					seek  func(c *Cursor) bool
				}{
					{"inline", func(c *Cursor) bool { return c.First() }},
					{"overflow", func(c *Cursor) bool { return c.SeekGE([]byte("k2")) }},
				} {
					t.Run(mut.name+"/"+pos.label, func(t *testing.T) {
						err := db.Update(context.Background(), func(tx *Tx) error {
							a, _ := tx.Tree("a")
							c := a.Cursor()
							if !pos.seek(c) {
								return fmt.Errorf("%s seek failed: %v", pos.label, c.Err())
							}
							if err := mut.run(a); err != nil {
								return err
							}
							if c.Valid() {
								return fmt.Errorf("Valid() = true after %s", mut.name)
							}
							if c.Key() != nil {
								return fmt.Errorf("Key() = %q after %s, want nil", c.Key(), mut.name)
							}
							if !errors.Is(c.Err(), ErrCursorInvalidated) {
								return fmt.Errorf("pre-step Err() after %s = %v, want ErrCursorInvalidated", mut.name, c.Err())
							}
							if v, verr := c.Value(); v != nil || !errors.Is(verr, ErrCursorInvalidated) {
								return fmt.Errorf("pre-step Value() after %s = (%q, %v), want (nil, ErrCursorInvalidated)", mut.name, v, verr)
							}
							if c.Next() {
								return fmt.Errorf("Next() succeeded after %s", mut.name)
							}
							if !errors.Is(c.Err(), ErrCursorInvalidated) {
								return fmt.Errorf("post-Next Err() after %s = %v, want ErrCursorInvalidated", mut.name, c.Err())
							}
							return errors.New("rollback fixture mutation")
						})
						if err == nil || err.Error() != "rollback fixture mutation" {
							t.Fatalf("unexpected error: %v", err)
						}
					})
				}
			}
		})
	}
}

func TestReleasedAndDroppedHandleExplicitPanics(t *testing.T) {
	expectPandoPanic := func(t *testing.T, label string, fn func()) {
		t.Helper()
		defer func() {
			r := recover()
			if r == nil {
				t.Fatalf("%s: expected panic, got none", label)
			}
			s, ok := r.(string)
			if !ok || !strings.HasPrefix(s, "pando:") {
				t.Fatalf("%s: panic = %T(%v), want explicit \"pando:\" string panic (not raw nil deref)", label, r, r)
			}
		}()
		fn()
	}

	checkTreePanics := func(t *testing.T, prefix string, tr *Tree) {
		expectPandoPanic(t, prefix+".Config", func() { _ = tr.Config() })
		expectPandoPanic(t, prefix+".Get", func() { _, _, _ = tr.Get([]byte("k")) })
		expectPandoPanic(t, prefix+".EstimateSpan", func() { _, _ = tr.EstimateSpan(nil, nil) })
		expectPandoPanic(t, prefix+".Put", func() { _ = tr.Put([]byte("k"), []byte("v")) })
		expectPandoPanic(t, prefix+".Load", func() {
			_ = tr.Load(func() ([]byte, []byte, bool, error) { return nil, nil, false, nil })
		})
		expectPandoPanic(t, prefix+".DeleteRange", func() { _ = tr.DeleteRange(nil, nil) })
		expectPandoPanic(t, prefix+".Delete", func() { _, _ = tr.Delete([]byte("k")) })
		expectPandoPanic(t, prefix+".Cursor", func() { _ = tr.Cursor() })
	}

	checkCursorPanics := func(t *testing.T, prefix string, c *Cursor) {
		expectPandoPanic(t, prefix+".First", func() { _ = c.First() })
		expectPandoPanic(t, prefix+".Last", func() { _ = c.Last() })
		expectPandoPanic(t, prefix+".SeekGE", func() { _ = c.SeekGE([]byte("k")) })
		expectPandoPanic(t, prefix+".SeekLT", func() { _ = c.SeekLT([]byte("k")) })
		expectPandoPanic(t, prefix+".Next", func() { _ = c.Next() })
		expectPandoPanic(t, prefix+".Prev", func() { _ = c.Prev() })
		expectPandoPanic(t, prefix+".NextLogical", func() { _ = c.NextLogical() })
		expectPandoPanic(t, prefix+".SetBounds", func() { c.SetBounds(nil, nil) })
		expectPandoPanic(t, prefix+".SetPrefix", func() { c.SetPrefix(nil) })
		expectPandoPanic(t, prefix+".SetSuffixBounds", func() { c.SetSuffixBounds(nil, nil) })
		expectPandoPanic(t, prefix+".Valid", func() { _ = c.Valid() })
		expectPandoPanic(t, prefix+".Err", func() { _ = c.Err() })
		expectPandoPanic(t, prefix+".Key", func() { _ = c.Key() })
		expectPandoPanic(t, prefix+".Value", func() { _, _ = c.Value() })
	}

	// Nil receivers fail loudly with explicit pando panic messages.
	var nilTx *Tx
	expectPandoPanic(t, "nilTx.Seq", func() { _ = nilTx.Seq() })
	expectPandoPanic(t, "nilTx.Tree", func() { _, _ = nilTx.Tree("t") })
	expectPandoPanic(t, "nilTx.Trees", func() { _, _ = nilTx.Trees(nil, nil) })
	expectPandoPanic(t, "nilTx.CreateTree", func() { _, _ = nilTx.CreateTree("t", TreeConfig{}) })
	expectPandoPanic(t, "nilTx.DropTree", func() { _ = nilTx.DropTree("t") })
	expectPandoPanic(t, "nilTx.DropTreeLenient", func() { _, _ = nilTx.DropTreeLenient("t") })
	checkTreePanics(t, "nilTree", nil)
	checkCursorPanics(t, "nilCursor", nil)

	db, err := Create("", Options{Memory: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}

	// Dropped tree and its cursor inside the same Update fail loudly with explicit pando panics.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		cur := tr.Cursor()
		if !cur.First() {
			return fmt.Errorf("First failed")
		}
		if err := tx.DropTree("t"); err != nil {
			return err
		}
		checkTreePanics(t, "droppedTree", tr)
		checkCursorPanics(t, "droppedCursor", cur)
		return errors.New("rollback drop")
	}); err == nil || err.Error() != "rollback drop" {
		t.Fatalf("unexpected err: %v", err)
	}

	// Released handles after View closure returns fail loudly with explicit pando panics.
	var staleTx *Tx
	var staleTree *Tree
	var staleCur *Cursor
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		cur := tr.Cursor()
		cur.First()
		staleTx, staleTree, staleCur = tx, tr, cur
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	expectPandoPanic(t, "releasedTx.Seq", func() { _ = staleTx.Seq() })
	expectPandoPanic(t, "releasedTx.Tree", func() { _, _ = staleTx.Tree("t") })
	expectPandoPanic(t, "releasedTx.Trees", func() { _, _ = staleTx.Trees(nil, nil) })
	expectPandoPanic(t, "releasedTx.CreateTree", func() { _, _ = staleTx.CreateTree("x", TreeConfig{}) })
	expectPandoPanic(t, "releasedTx.DropTree", func() { _ = staleTx.DropTree("t") })
	expectPandoPanic(t, "releasedTx.DropTreeLenient", func() { _, _ = staleTx.DropTreeLenient("t") })
	checkTreePanics(t, "releasedTree", staleTree)
	checkCursorPanics(t, "releasedCursor", staleCur)
}
