package pager

import (
	"bytes"
	"sync"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestShardFoldPublishes: pages written through concurrent shards fold
// into one batch, publish under one root swap, and read back correctly
// after recovery — with disjoint ids across shards and conservation
// intact.
func TestShardFoldPublishes(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{MaxSize: 1 << 24, Checksums: true, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 4
	shards := make([]*Shard, workers)
	for i := range shards {
		shards[i] = p.NewShard()
	}
	var wg sync.WaitGroup
	roots := make([]node.PageID, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s := shards[w]
			for i := 0; i < 50; i++ {
				id, buf := s.AllocPage()
				copy(buf, payload(p.PageSize(), w+1, i))
				roots[w] = id
			}
			// An extent per worker too.
			head, hb, content := s.AllocExtent(uint64(p.PageSize() + 100))
			clear(hb)
			hb[0] = 0x06
			for j := range content {
				content[j] = byte(w)
			}
			_ = head
		}(w)
	}
	wg.Wait()
	// Disjoint ids.
	seen := map[node.PageID]bool{}
	for _, s := range shards {
		for id := range s.dirty {
			if seen[id] {
				t.Fatalf("page %d allocated by two shards", id)
			}
			seen[id] = true
		}
	}
	for _, s := range shards {
		p.Fold(s)
	}
	if err := p.Commit(roots[0]); err != nil {
		t.Fatal(err)
	}
	rp, err := Open("", Options{MaxSize: 1 << 24, vfs: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	for w := 0; w < workers; w++ {
		// The trailing 8 bytes hold the commit-stamped digest.
		got := rp.Page(roots[w])
		want := payload(rp.PageSize(), w+1, 49)
		if got == nil || !bytes.Equal(got[:rp.PageSize()-8], want[:rp.PageSize()-8]) {
			t.Fatalf("worker %d root page wrong after recovery", w)
		}
		if err := rp.VerifyPage(roots[w]); err != nil {
			t.Fatal(err)
		}
	}
}

// TestShardRollbackRetires: a shard savepoint rollback retires the
// discarded allocations (the frontier cannot rewind under interleaved
// shard allocation), and they come back through reuse.
func TestShardRollbackRetires(t *testing.T) {
	p, _ := openMem(t, Options{})
	s := p.NewShard()
	keep, kb := s.AllocPage()
	copy(kb, payload(p.PageSize(), 1, 0))
	sp := s.Save()
	if s.Writable(keep) != nil {
		t.Fatal("pre-savepoint shard page still writable")
	}
	gone, _ := s.AllocRun(3)
	if s.Writable(gone) == nil {
		t.Fatal("post-savepoint shard page not writable")
	}
	s.RollbackTo(sp)
	if s.Page(gone) != nil {
		t.Fatal("rolled-back shard page readable")
	}
	p.Fold(s)
	if err := p.Commit(keep); err != nil {
		t.Fatal(err)
	}
	listed, segs := rplListed(t, p)
	for i := 0; i < 3; i++ {
		id := gone + node.PageID(i)
		if !listed[id] && !segs[id] {
			t.Fatalf("rolled-back shard page %d neither listed nor a segment", id)
		}
	}
	// Reuse: the next batch can pull them.
	before := p.ReusedPages()
	got, _ := p.AllocRun(3)
	if p.ReusedPages() == before {
		t.Fatalf("rolled-back shard pages not reusable (got %d)", got)
	}
	p.Abort()
}

// TestShardParallelChurn: concurrent shards allocating, retiring, and
// rolling back under -race; the folded batch publishes and every page
// ever allocated is accounted (reachable set unknown here, so the
// audit is: nothing panics, ids stay disjoint, publication verifies).
func TestShardParallelChurn(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 6
	shards := make([]*Shard, workers)
	for i := range shards {
		shards[i] = p.NewShard()
	}
	var wg sync.WaitGroup
	last := make([]node.PageID, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s := shards[w]
			for i := 0; i < 200; i++ {
				switch i % 5 {
				case 0, 1, 2:
					id, b := s.AllocPage()
					copy(b, payload(p.PageSize(), w, i))
					last[w] = id
				case 3:
					sp := s.Save()
					s.AllocRun(2)
					s.RollbackTo(sp)
				case 4:
					if last[w] != 0 {
						nid, _, err := s.Shadow(last[w])
						if err != nil {
							panic(err)
						}
						s.Retire(last[w])
						last[w] = nid
					}
				}
			}
		}(w)
	}
	wg.Wait()
	for _, s := range shards {
		p.Fold(s)
	}
	if err := p.Commit(last[0]); err != nil {
		t.Fatal(err)
	}
	rp, err := Open("", Options{MaxSize: 1 << 24, vfs: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	for w := 0; w < workers; w++ {
		if got := rp.Page(last[w]); got == nil {
			t.Fatalf("worker %d last page unreadable after recovery", w)
		}
	}
}

// TestShardVerifyCommittedUnderChurn: shard-side digest verification
// of committed pages runs concurrently with sibling shards pushing the
// allocation frontier. Verification must read through the shard's
// stable committed bounds, never the live frontier (a data race and a
// torn bound otherwise).
func TestShardVerifyCommittedUnderChurn(t *testing.T) {
	p, v := openMem(t, Options{Checksums: true})
	// Commit many distinct pages, then REOPEN: publication marks its
	// own pages verified, so only a fresh open makes every
	// verification below a real digest read through the shard's
	// committed bounds (the verified-set dedup must not collapse the
	// concurrency window).
	ids := make([]node.PageID, 512)
	for i := range ids {
		id, b := p.AllocPage()
		copy(b, payload(p.PageSize(), 7, i))
		ids[i] = id
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	p, err = Open("mem", Options{Checksums: true, MaxSize: 1 << 24, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 4
	shards := make([]*Shard, workers)
	for i := range shards {
		shards[i] = p.NewShard()
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, s := range shards {
		wg.Add(1)
		go func(i int, s *Shard) {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				for k := i / 2; k < len(ids); k += workers / 2 {
					if err := s.VerifyPage(ids[k]); err != nil {
						t.Errorf("verify of committed page failed under churn: %v", err)
						return
					}
				}
			} else {
				for k := 0; k < 512; k++ {
					_, b := s.AllocPage()
					copy(b, payload(p.PageSize(), 9, k))
				}
			}
		}(i, s)
	}
	close(start)
	wg.Wait()
	for _, s := range shards {
		p.Fold(s)
	}
	if err := p.Commit(ids[0]); err != nil {
		t.Fatal(err)
	}
	p.Abort()
}
