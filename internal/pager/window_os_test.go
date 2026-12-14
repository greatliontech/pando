package pager

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// writable probes whether the byte at addr can be written, through the
// kernel's own answer: with SetPanicOnFault a write into a PROT_READ
// mapping surfaces as a recoverable panic instead of a crash. The byte
// is restored when the write succeeds.
func writable(b []byte) (ok bool) {
	old := debug.SetPanicOnFault(true)
	defer debug.SetPanicOnFault(old)
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	v := b[0]
	b[0] = v ^ 0xFF
	b[0] = v
	return true
}

// TestWindowProtectionLifecycleOS pins the protection invariant on the
// real VFS: only the window range is ever writable, and commit protects
// it back before publication — verified by faulting probes against the
// kernel's protection, not our own bookkeeping.
func TestWindowProtectionLifecycleOS(t *testing.T) {
	path := filepath.Join(t.TempDir(), "win.db")
	p, err := openOrCreate(path, Options{poisonRecycled: true, MaxSize: 1 << 26})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, ok := p.f.(windowedVFS); !ok {
		t.Skip("OS VFS does not expose map-write windows on this platform")
	}

	id, buf, ok := p.AllocWindowRun(2)
	if !ok {
		t.Fatal("window refused on the real VFS")
	}
	winOff := int64(id) * int64(p.UnitSize())
	if !writable(buf) {
		t.Fatal("open window not writable")
	}
	if writable(p.m[0:1]) {
		t.Fatal("meta page writable while a window is open")
	}
	// The page right after the run — a live neighbour under reuse —
	// must not be writable: the window is exactly the run.
	after := p.m[winOff+int64(len(buf)) : winOff+int64(len(buf))+1]
	if writable(after) {
		t.Fatal("page after the window run writable")
	}

	pattern := bytes.Repeat([]byte{0xC7, 0x11}, p.UnitSize())
	copy(buf, pattern)
	if err := p.Commit(id); err != nil {
		t.Fatal(err)
	}
	if writable(p.m[winOff : winOff+1]) {
		t.Fatal("window still writable after commit")
	}
	got := p.Run(id, 1)
	if got == nil || !bytes.Equal(got, pattern[:p.UnitSize()]) {
		t.Fatal("window content wrong through the mapping after commit")
	}

	// The file really grew to cover the run (fallocate, not a sparse
	// courtesy of commit's Truncate: the run was the frontier, so
	// commit's grow was a no-op on an already-extended file).
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(id+2) * int64(p.UnitSize()); st.Size() < want {
		t.Fatalf("file size %d below the window run's end %d", st.Size(), want)
	}
}

// failingOSVFS wraps the real VFS with injected Sync failures — the
// commit-retry shape on real protection.
type failingOSVFS struct {
	*osVFS
	failSyncs int
}

func (f *failingOSVFS) Sync() error {
	if f.failSyncs > 0 {
		f.failSyncs--
		return errTransient
	}
	return f.osVFS.Sync()
}

// TestWindowCommitRetryOS: a retried commit on the real VFS must not
// touch closed window pages — the memVFS cannot see a byte-identical
// re-stamp into a protected page, the kernel can (SIGSEGV). Checksums
// on so a stamp is attempted; the injected failure is the data barrier,
// which runs after the windows closed.
func TestWindowCommitRetryOS(t *testing.T) {
	path := filepath.Join(t.TempDir(), "retry.db")
	osv, err := CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := any(osv).(windowedVFS); !ok {
		_ = osv.Remove()
		_ = osv.Close()
		t.Skip("OS VFS does not expose map-write windows on this platform")
	}
	fv := &failingOSVFS{osVFS: osv}
	p, err := openOrCreate(path, Options{poisonRecycled: true, MaxSize: 1 << 26, Checksums: true, VFS: fv})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	id, buf, ok := p.AllocWindowRun(1)
	if !ok {
		t.Fatal("window refused on the real VFS")
	}
	for i := range buf {
		buf[i] = 0x3C
	}
	fv.failSyncs = 1
	if err := p.Commit(id); err == nil {
		t.Fatal("commit succeeded through the injected failure")
	}
	if err := p.Commit(id); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if _, err := p.Frame(id, 1); err != nil {
		t.Fatal(err)
	}
	if got := p.Run(id, 1); got == nil || got[0] != 0x3C {
		t.Fatal("window content wrong after retried commit")
	}

	// Pre-savepoint window allocation across failed Sync + RollbackTo + in-place Writable mutation:
	// without demoteClosedWindows in RollbackTo, mutBuf points into a PROT_READ mapping and faults with SIGSEGV!
	spOuter := p.Save()
	wAct, wbAct, ok := p.AllocWindowFrames(1, 1)
	if !ok {
		t.Fatal("window refused on real VFS")
	}
	clear(wbAct)
	wbAct[0] = node.PageLeafInterleaved
	wbAct[16] = 0x51
	spInner := p.Save()
	_, wbDisc, ok := p.AllocWindowFrames(1, 1)
	if !ok {
		t.Fatal("inner window refused on real VFS")
	}
	clear(wbDisc)
	wbDisc[0] = node.PageLeafInterleaved
	fv.failSyncs = 1
	if err := p.Commit(wAct); !errors.Is(err, errTransient) {
		t.Fatalf("expected errTransient on real VFS failSyncs, got %v", err)
	}
	p.RollbackTo(spInner)
	mutBuf := p.Writable(wAct, 1)
	if mutBuf == nil || !writable(mutBuf) {
		t.Fatal("expected wAct Writable in demoted slab memory after RollbackTo(spInner)")
	}
	mutBuf[16] = 0xD4 // writes into demoted slab; would SIGSEGV if still pointing at PROT_READ mmap!
	_ = spOuter
	if err := p.Commit(wAct); err != nil {
		t.Fatalf("Commit(wAct) on real VFS: %v", err)
	}
	fr, err := p.Frame(wAct, 1)
	if err != nil || fr[16] != 0xD4 {
		t.Fatalf("real VFS Frame(wAct) = (byte16=%#x, err=%v), want (0xD4, nil)", fr[16], err)
	}
}
