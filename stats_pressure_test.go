package pando

import (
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
		go func() { results <- db.Update(func(*Tx) error { return nil }) }()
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
	go func() { results <- db.Update(func(*Tx) error { return nil }) }()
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
	if err := db.Update(func(tx *Tx) error {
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
				return db.UpdateScoped([]string{name}, func(tx *Tx) error {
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
	if err := db.Update(func(tx *Tx) error {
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
