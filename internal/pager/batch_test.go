package pager

import (
	"bytes"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

func openMem(t *testing.T, opt Options) (*Pager, *memVFS) {
	t.Helper()
	v := newMemVFS()
	opt.vfs = v
	if opt.MaxSize == 0 {
		opt.MaxSize = 1 << 24 // memVFS capacity
	}
	p, err := Open("mem", opt)
	if err != nil {
		t.Fatal(err)
	}
	return p, v
}

// TestRetireBatchScoped: the retire accumulator is batch state — commit
// consumes it, abort discards it, savepoint rollback truncates it. A
// sticky retire would hand reclamation pages the durable state still
// references.
func TestRetireBatchScoped(t *testing.T) {
	p, _ := openMem(t, Options{})
	id, _ := p.AllocPage()
	p.Retire(7, 8)
	sp := p.Save()
	p.Retire(9)
	if got := len(p.Retired()); got != 3 {
		t.Fatalf("retired %d, want 3", got)
	}
	p.RollbackTo(sp)
	if got := len(p.Retired()); got != 2 {
		t.Fatalf("after rollback: retired %d, want 2", got)
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if got := len(p.Retired()); got != 0 {
		t.Fatalf("after commit: retired %d, want 0", got)
	}
	p.Retire(11)
	p.Abort()
	if got := len(p.Retired()); got != 0 {
		t.Fatalf("after abort: retired %d, want 0", got)
	}
}

// TestSavepointRollback: pages allocated after a savepoint vanish on
// rollback — unreadable, not writable, allocation frontier rewound —
// while pre-savepoint batch pages freeze (shadow-only) and survive.
func TestSavepointRollback(t *testing.T) {
	p, _ := openMem(t, Options{})
	pre, preBuf := p.AllocPage()
	preBuf[0] = 0x11
	sp := p.Save()
	if p.Writable(pre) != nil {
		t.Fatal("pre-savepoint page still writable after Save — the freeze is what makes rollback structural")
	}
	post, postBuf := p.AllocPage()
	postBuf[0] = 0x22
	if p.Writable(post) == nil {
		t.Fatal("post-savepoint page not writable")
	}
	p.RollbackTo(sp)
	if p.Page(post) != nil {
		t.Fatalf("rolled-back page %d still readable", post)
	}
	if got := p.Page(pre); got == nil || got[0] != 0x11 {
		t.Fatalf("pre-savepoint page lost: %v", got)
	}
	if p.Writable(pre) == nil {
		t.Fatal("pre-savepoint page not writable again after rollback restored the frontier")
	}
	// The next allocation reuses the rolled-back id range.
	again, _ := p.AllocPage()
	if again != post {
		t.Fatalf("allocation frontier not rewound: got %d want %d", again, post)
	}
}

// TestExtentFollowersUnstamped: commit must not write trailing page
// digests into overflow follower pages — their last 8 bytes are extent
// content. This is the regression net for the digest-stamp loop.
func TestExtentFollowersUnstamped(t *testing.T) {
	p, _ := openMem(t, Options{Checksums: true})
	// Content exactly two follower pages, every byte 0x5A — including
	// the followers' trailing 8 bytes.
	content := bytes.Repeat([]byte{0x5a}, 2*p.PageSize())
	head, headBuf, buf := p.AllocExtent(uint64(len(content)))
	for i := range headBuf {
		headBuf[i] = 0
	}
	headBuf[0] = 0x06
	copy(buf, content)
	if err := p.Commit(head); err != nil {
		t.Fatal(err)
	}
	got := p.Run(head+1, 2)
	if got == nil {
		t.Fatal("committed run unreadable")
	}
	if !bytes.Equal(got, content) {
		for i := range got {
			if got[i] != content[i] {
				t.Fatalf("extent content differs first at byte %d (page %d, offset %d): %#x",
					i, int(head)+1+i/p.PageSize(), i%p.PageSize(), got[i])
			}
		}
	}
	// The head page, by contrast, is digest-stamped and verifies.
	if err := p.VerifyPage(head); err != nil {
		t.Fatalf("head page digest: %v", err)
	}
}

// TestRunBatchAndCommitted: Run resolves batch-local runs through their
// slab buffer (any starting page inside the run) and committed runs
// through the mapping, as one contiguous slice either way.
func TestRunBatchAndCommitted(t *testing.T) {
	p, _ := openMem(t, Options{})
	id, buf := p.AllocRun(4)
	for i := range buf {
		buf[i] = byte(i)
	}
	mid := p.Run(id+1, 2)
	if mid == nil {
		t.Fatal("batch-local mid-run unreadable")
	}
	if &mid[0] != &buf[p.PageSize():][0] {
		t.Fatal("batch-local Run did not alias the slab buffer")
	}
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	all := p.Run(id, 4)
	if all == nil || !bytes.Equal(all, buf) {
		t.Fatal("committed run does not match written bytes")
	}
	if p.Run(id+2, 4) != nil {
		t.Fatal("run past the frontier must be unreadable")
	}
	if p.Run(0, 1) != nil {
		t.Fatal("meta-head run must be unreadable")
	}
	_ = node.PageID(0)
}

// TestVerifyOncePerVersion pins the digest cadence: a page verifies on
// its first read this open and never re-hashes (corruption arriving
// AFTER a successful verification is invisible until reopen — the
// accepted trade of the per-version cadence); a fresh open sees it. A
// batch's own pages are verified by construction at commit, and
// reallocating an id clears its verified state.
func TestVerifyOncePerVersion(t *testing.T) {
	v := newMemVFS()
	p, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, Checksums: true, vfs: v})
	if err != nil {
		t.Fatal(err)
	}
	id, buf := p.AllocPage()
	buf[0] = 0x01
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	// Commit marked it verified: the first VerifyPage is the cached path
	// even though we corrupt the durable bytes first.
	v.corrupt(int64(id)*4096 + 100)
	if err := p.VerifyPage(id); err != nil {
		t.Fatalf("verified-by-construction page re-hashed: %v", err)
	}
	// A fresh open has fresh verified state and must catch it.
	rp, err := Open("", Options{PageSize: 4096, MaxSize: 1 << 24, vfs: v.reboot()})
	if err != nil {
		t.Fatal(err)
	}
	if err := rp.VerifyPage(id); err == nil {
		t.Fatal("fresh open did not verify the corrupt page")
	}
	// Reallocation clears verified state.
	p.pageVerified.set(77)
	if !p.pageVerified.has(77) {
		t.Fatal("set/has roundtrip")
	}
	for p.highWater < 77 {
		p.AllocPage()
	}
	id2, _ := p.AllocPage()
	if id2 != 77 {
		t.Fatalf("expected to reallocate id 77, got %d", id2)
	}
	if p.pageVerified.has(77) {
		t.Fatal("reallocation did not clear the verified bit")
	}
}
