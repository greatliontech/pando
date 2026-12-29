package pando

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// TestWriteWaitersCountBlockedCallers pins the saturation edge
// (REQ-batch-write-pressure): with the committer stalled and the queue
// full, a further caller is a waiter — counted as one, admitted to no
// backlog — until the stall releases, and the backlog counts exactly
// the admitted updates, queued plus applying.
func TestWriteWaitersCountBlockedCallers(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	release, stalled := stallCommitter(db)
	defer release() // a failed assertion must not leave Close waiting on the stall
	queued := cap(db.writeq)
	results := make(chan error, queued+1)
	for i := 0; i < queued; i++ {
		go func() { results <- db.Update(context.Background(), func(*Tx) error { return nil }) }()
	}
	deadline := time.Now().Add(10 * time.Second)
	for db.Stats().WriteBacklog < uint64(queued)+1 {
		if time.Now().After(deadline) {
			t.Fatalf("backlog %d: the queue never filled behind the stalled batch", db.Stats().WriteBacklog)
		}
		time.Sleep(time.Millisecond)
	}
	if st := db.Stats(); st.WriteWaiters != 0 {
		t.Fatalf("a full queue with no further caller shows %d waiters", st.WriteWaiters)
	}
	go func() { results <- db.Update(context.Background(), func(*Tx) error { return nil }) }()
	for db.Stats().WriteWaiters < 1 {
		if time.Now().After(deadline) {
			t.Fatal("the caller past the queue's capacity never became a waiter")
		}
		time.Sleep(time.Millisecond)
	}
	if st := db.Stats(); st.WriteWaiters != 1 || st.WriteBacklog != uint64(queued)+1 {
		t.Fatalf("waiters %d, backlog %d: want 1 and %d — the waiter is not admitted, the backlog is queued plus applying", st.WriteWaiters, st.WriteBacklog, queued+1)
	}
	release()
	<-stalled
	for i := 0; i < queued+1; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if st := db.Stats(); st.WriteWaiters != 0 || st.WriteBacklog != 0 {
		t.Fatalf("after the drain: waiters %d, backlog %d, want 0 and 0", st.WriteWaiters, st.WriteBacklog)
	}
}

// TestUpdatesCountEveryClosureOfAPartitionedBatch pins the updates
// counter under parallel apply: every worker's closures count, once
// each, exactly as serial ones do.
func TestUpdatesCountEveryClosureOfAPartitionedBatch(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		for _, n := range []string{"a", "b"} {
			if _, err := tx.CreateTree(n, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 20; attempt++ {
		before := db.Stats().Updates
		scoped := func(name string) func() error {
			return func() error {
				return db.UpdateScoped(context.Background(), []string{name}, func(tx *Tx) error {
					tr, err := tx.Tree(name)
					if err != nil {
						return err
					}
					return tr.Put([]byte("k"), []byte("v"))
				})
			}
		}
		ok := runCoScoped(t, db, []func() error{scoped("a"), scoped("b"), scoped("a"), scoped("b")})
		// The stall update and the four scoped ones.
		if got := db.Stats().Updates - before; got != 5 {
			t.Fatalf("a batch of a stall and four scoped closures counted %d updates, want 5", got)
		}
		if ok {
			return
		}
	}
	t.Fatal("scoped updates never co-batched in 20 attempts")
}

// TestReclaimBacklogUnitsAreTheLogsListedUnits pins the reclaim
// backlog (REQ-reclaim-backlog): the count is the retired-page log's
// listed units at the last published state — zero for a fresh store,
// the retired units once churn lists them, and the pager's own count
// at every reading.
func TestReclaimBacklogUnitsAreTheLogsListedUnits(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if st := db.Stats(); st.ReclaimBacklogUnits != 0 {
		t.Fatalf("a fresh store reports %d backlog units", st.ReclaimBacklogUnits)
	}
	seedMaint(t, db, 1, 400)
	// A pin held across the churn: the retired entries are blocked
	// behind it and still counted.
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t0")
		if err != nil {
			return err
		}
		return tr.DeleteRange([]byte("k/000100"), []byte("k/000300"))
	}); err != nil {
		t.Fatal(err)
	}
	st := db.Stats()
	if st.ReclaimBacklogUnits == 0 {
		t.Fatal("churn listed nothing in the backlog")
	}
	if listed := db.p.ListedUnits(); st.ReclaimBacklogUnits != listed {
		t.Fatalf("backlog %d, the log lists %d", st.ReclaimBacklogUnits, listed)
	}
	if st.ReclaimBacklogUnits > st.RetiredUnits {
		t.Fatalf("backlog %d exceeds the %d units retired", st.ReclaimBacklogUnits, st.RetiredUnits)
	}
}

// TestWriteSlotsBoundTheBacklog pins the denominator
// (REQ-batch-write-pressure): WriteSlots is the queue's capacity, and
// the backlog — queued plus the applying batch, each at most the
// slots — never exceeds twice it; under a stalled committer with the
// queue full it reads the slots plus the one applying.
func TestWriteSlotsBoundTheBacklog(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if s := db.Stats(); s.WriteSlots != uint64(cap(db.writeq)) || s.WriteSlots == 0 {
		t.Fatalf("WriteSlots = %d, want the queue's capacity %d", s.WriteSlots, cap(db.writeq))
	}
	release, stalled := stallCommitter(db)
	defer release()
	slots := int(db.Stats().WriteSlots)
	results := make(chan error, slots)
	for i := 0; i < slots; i++ {
		go func() { results <- db.Update(context.Background(), func(*Tx) error { return nil }) }()
	}
	deadline := time.Now().Add(10 * time.Second)
	for db.Stats().WriteBacklog < uint64(slots)+1 {
		if time.Now().After(deadline) {
			t.Fatalf("backlog %d: the queue never filled behind the stalled batch", db.Stats().WriteBacklog)
		}
		time.Sleep(time.Millisecond)
	}
	if s := db.Stats(); s.WriteBacklog != uint64(slots)+1 || s.WriteBacklog > 2*s.WriteSlots {
		t.Fatalf("backlog %d with %d slots: want the slots plus the applying one, within twice the slots", s.WriteBacklog, s.WriteSlots)
	}
	release()
	<-stalled
	for i := 0; i < slots; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

// TestWritePressureIsStatsWithoutTheMaps pins the cheap read: the
// pressure read equals Stats' three admission numbers at every
// instant a test can compare — idle, under a stalled full queue with
// a waiter, after the drain, and after Close — and allocates nothing.
func TestWritePressureIsStatsWithoutTheMaps(t *testing.T) {
	db, _ := openTemp(t, Options{})
	same := func(what string) {
		t.Helper()
		p, s := db.WritePressure(), db.Stats()
		if p.Backlog != s.WriteBacklog || p.Waiters != s.WriteWaiters || p.Slots != s.WriteSlots {
			t.Fatalf("%s: WritePressure %+v, Stats backlog %d waiters %d slots %d", what, p, s.WriteBacklog, s.WriteWaiters, s.WriteSlots)
		}
	}
	same("idle")
	if n := testing.AllocsPerRun(100, func() { db.WritePressure() }); n != 0 {
		t.Fatalf("WritePressure allocates %v per call, want none", n)
	}
	if !freshHandles {
		if n := testing.AllocsPerRun(100, func() { _ = db.Stats() }); n != 0 {
			t.Fatalf("Stats allocates %v per call on idle DB, want 0", n)
		}
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		if err := createMaintTestTree(tx, "live", "l", TreeConfig{}, 4, 32); err != nil {
			return err
		}
		return createMaintTestTree(tx, "drop", "d", TreeConfig{}, 4, 32)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		return tx.DropTree("drop")
	}); err != nil {
		t.Fatal(err)
	}
	if !freshHandles {
		if n := testing.AllocsPerRun(100, func() { _ = db.Stats() }); n != 0 {
			t.Fatalf("Stats allocates %v per call with live and dropped trees, want 0", n)
		}
	}
	release, stalled := stallCommitter(db)
	slots := cap(db.writeq)
	results := make(chan error, slots+1)
	for i := 0; i < slots+1; i++ {
		go func() { results <- db.Update(context.Background(), func(*Tx) error { return nil }) }()
	}
	deadline := time.Now().Add(10 * time.Second)
	for db.WritePressure().Waiters < 1 {
		if time.Now().After(deadline) {
			release()
			t.Fatal("the caller past the queue's capacity never became a waiter")
		}
		time.Sleep(time.Millisecond)
	}
	same("a full queue with a waiter") // quiescent: the stall holds every count
	if p := db.WritePressure(); p.Backlog != uint64(slots)+1 || p.Waiters != 1 {
		t.Fatalf("under the stall: %+v, want backlog %d and one waiter", p, slots+1)
	}
	release()
	<-stalled
	for i := 0; i < slots+1; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	same("after the drain")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	same("after Close")
	if p := db.WritePressure(); p.Backlog != 0 || p.Waiters != 0 || p.Slots == 0 {
		t.Fatalf("after Close: %+v, want no load and the slots standing", p)
	}
}

// TestFrontierAndBoundUnits pins the space denominators
// (REQ-reclaim-backlog): MaxSizeUnits is MaxSize over the unit size,
// FrontierUnits the published frontier — growing with commits, never
// past the bound, equal across a close and reopen — and the two
// match the pager's own numbers.
func TestFrontierAndBoundUnits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	opt := Options{MaxSize: 1 << 26}
	db, err := Create(path, opt, nil)
	if err != nil {
		t.Fatal(err)
	}
	s0 := db.Stats()
	if s0.MaxSizeUnits != (1<<26)/4096 || s0.FrontierUnits != db.p.Meta().HighWater || s0.FrontierUnits == 0 {
		t.Fatalf("fresh: frontier %d, bound %d; want the published frontier and %d", s0.FrontierUnits, s0.MaxSizeUnits, (1<<26)/4096)
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		for i := 0; i < 2000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	s1 := db.Stats()
	if s1.FrontierUnits <= s0.FrontierUnits || s1.FrontierUnits > s1.MaxSizeUnits || s1.FrontierUnits != db.p.Meta().HighWater || s1.MaxSizeUnits != s0.MaxSizeUnits {
		t.Fatalf("after a commit: frontier %d (was %d), bound %d; want grown, within the bound, the published frontier", s1.FrontierUnits, s0.FrontierUnits, s1.MaxSizeUnits)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if s2 := db.Stats(); s2.FrontierUnits != s1.FrontierUnits || s2.MaxSizeUnits != s1.MaxSizeUnits {
		t.Fatalf("after a reopen: frontier %d bound %d, want %d and %d", s2.FrontierUnits, s2.MaxSizeUnits, s1.FrontierUnits, s1.MaxSizeUnits)
	}
}

// TestStatsRacesAPublishingCommit: Stats read from any goroutine
// while commits publish — the frontier from the published snapshot,
// never the pager's live field — holds under the race detector.
func TestStatsRacesAPublishingCommit(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error { _, err := tx.CreateTree("t", TreeConfig{}); return err }); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		var last uint64
		for {
			select {
			case <-stop:
				return
			default:
			}
			s := db.Stats()
			if s.FrontierUnits < last {
				t.Errorf("the published frontier went backwards: %d after %d", s.FrontierUnits, last)
				return
			}
			last = s.FrontierUnits
		}
	}()
	for i := 0; i < 100; i++ {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 2000))
		}); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	<-done
}

// TestApplyingBatchIsAtMostTheSlots pins the other half of the bound
// (REQ-batch-write-pressure): with the queue full and a waiter, the
// batch the committer collects holds at most the slots — the extra
// update stays queued — observed while that batch's first closure
// holds.
func TestApplyingBatchIsAtMostTheSlots(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	release, stalled := stallCommitter(db)
	defer release()
	slots := cap(db.writeq)
	entered := make(chan struct{})
	hold := make(chan struct{})
	defer func() { // before db.Close: a failed assertion must not leave the committer held
		select {
		case <-hold:
		default:
			close(hold)
		}
	}()
	results := make(chan error, slots+1)
	// The first queued closure holds the next batch open once it runs.
	go func() {
		results <- db.Update(context.Background(), func(*Tx) error {
			close(entered)
			<-hold
			return nil
		})
	}()
	deadline := time.Now().Add(10 * time.Second)
	for db.Stats().WriteBacklog < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the holding closure never queued")
		}
		time.Sleep(time.Millisecond)
	}
	for i := 1; i < slots+1; i++ {
		go func() { results <- db.Update(context.Background(), func(*Tx) error { return nil }) }()
	}
	for db.Stats().WriteWaiters < 1 {
		if time.Now().After(deadline) {
			t.Fatal("the caller past the queue's capacity never became a waiter")
		}
		time.Sleep(time.Millisecond)
	}
	release()
	<-stalled
	<-entered
	// The next batch is applying, its first closure held: it holds at
	// most the slots, the extra update still queued behind it.
	if applying := db.stats.applying.Load(); applying > uint64(slots) || applying == 0 {
		t.Fatalf("the applying batch holds %d updates, want at most the %d slots", applying, slots)
	}
	if s := db.Stats(); s.WriteBacklog != uint64(slots)+1 {
		t.Fatalf("backlog %d, want the %d queued-plus-applying with the extra update queued", s.WriteBacklog, slots+1)
	}
	close(hold)
	for i := 0; i < slots+1; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

// TestFrontierIsThePublishedState: inside a closure that has
// allocated past the published frontier, Stats still reports the
// published one — the live frontier moves mid-batch, the level does
// not (REQ-reclaim-backlog).
func TestFrontierIsThePublishedState(t *testing.T) {
	db, _ := openTemp(t, Options{})
	defer db.Close()
	if err := db.Update(context.Background(), func(tx *Tx) error { _, err := tx.CreateTree("t", TreeConfig{}); return err }); err != nil {
		t.Fatal(err)
	}
	before := db.Stats().FrontierUnits
	var inside, live uint64
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		for i := 0; i < 2000; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("k%06d", i)), bytes.Repeat([]byte{'v'}, 100)); err != nil {
				return err
			}
		}
		inside, live = db.Stats().FrontierUnits, uint64(db.p.HighWater())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if inside != before || live <= before {
		t.Fatalf("inside the batch: reported %d (published %d), live %d; want the published frontier reported while the live one has moved", inside, before, live)
	}
	if after := db.Stats().FrontierUnits; after <= before {
		t.Fatalf("after the commit the frontier reads %d, want past %d", after, before)
	}
}
