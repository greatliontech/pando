package pager

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

// TestReadOnlyPagerZeroWritesAndRefusals pins pager-level Options.ReadOnly
// semantics over both simulated memVFS and OpenReadOnlyOSVFS: recovery
// skips adopted-slot write-back, zero mutating/sync/truncate VFS operations
// execute across Open -> Snapshot -> Verify -> Close, mutating methods
// return ErrReadOnly, and incompatible option combinations are refused.
func TestReadOnlyPagerZeroWritesAndRefusals(t *testing.T) {
	// 1. Refusal matrix on Create, CreateInstalled, Anchored, and CrossProcess.
	dir := t.TempDir()
	missingPath := filepath.Join(dir, "missing.pando")
	if _, err := Create(missingPath, Options{ReadOnly: true, MaxSize: 1 << 24}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Create(ReadOnly) = %v, want ErrReadOnly", err)
	}
	if err := CreateInstalled(missingPath, Options{ReadOnly: true, MaxSize: 1 << 24}, func(*Pager, func(func() error)) error {
		t.Fatal("build callback ran under ReadOnly")
		return nil
	}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("CreateInstalled(ReadOnly) = %v, want ErrReadOnly", err)
	}
	if _, err := Open(missingPath, Options{ReadOnly: true, Anchored: true, MaxSize: 1 << 24}); err == nil || errors.Is(err, node.ErrCorrupt) {
		t.Fatalf("Open(ReadOnly, Anchored) = %v, want configuration refusal", err)
	}
	if _, err := Open(missingPath, Options{ReadOnly: true, CrossProcess: &CoordinatorOptions{}, MaxSize: 1 << 24}); err == nil || errors.Is(err, node.ErrCorrupt) {
		t.Fatalf("Open(ReadOnly, CrossProcess) = %v, want configuration refusal", err)
	}

	// 2. Simulated memVFS zero-write witness across Open -> Snapshot -> Verify -> Close.
	mv := newMemVFS()
	wp, err := openOrCreate("", Options{poisonRecycled: true, MaxSize: 1 << 24, Checksums: true, VFS: mv})
	if err != nil {
		t.Fatal(err)
	}
	root, rbuf := wp.AllocFrames(1, 1)
	copy(rbuf[:64], []byte("readonly-pager-root-payload"))
	retired := retireCommit(t, wp)
	wp.Retire(retired)
	if err := wp.Commit(root); err != nil {
		t.Fatal(err)
	}
	wantListed := wp.ListedUnits()
	if err := wp.Close(); err != nil {
		t.Fatal(err)
	}

	rv := mv.reboot()
	opsBefore, pwroteBefore := rv.ops, rv.pwrote
	rp, err := Open("", Options{ReadOnly: true, MaxSize: 1 << 24, VFS: rv, Hints: MapHints{Populate: true, Cold: true, Prefetch: true}})
	if err != nil {
		t.Fatalf("Open(ReadOnly, memVFS): %v", err)
	}
	if !rp.ReadOnly() {
		t.Fatal("ReadOnly() = false, want true")
	}
	if got := rp.ListedUnits(); got != wantListed {
		t.Fatalf("ListedUnits = %d, want %d", got, wantListed)
	}
	sn := rp.Snapshot()
	stp := sn.Acquire()
	if got := sn.Run(root, 1); got == nil || !bytes.HasPrefix(got, []byte("readonly-pager-root-payload")) {
		t.Fatalf("Snap.Run(root) mismatch")
	}
	if _, err := rp.Frame(root, 1); err != nil {
		t.Fatalf("Verify(root): %v", err)
	}
	sn.Release(stp)

	if err := rp.Commit(root); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Commit on ReadOnly pager = %v, want ErrReadOnly", err)
	}
	if err := rp.Checkpoint(); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Checkpoint on ReadOnly pager = %v, want ErrReadOnly", err)
	}
	if err := rp.Close(); err != nil {
		t.Fatalf("Close(ReadOnly, memVFS): %v", err)
	}
	if rv.ops != opsBefore || rv.pwrote != pwroteBefore {
		t.Fatalf("ReadOnly lifecycle performed VFS writes/barriers: ops %d->%d, pwrote %d->%d",
			opsBefore, rv.ops, pwroteBefore, rv.pwrote)
	}

	// 3. Real OS VFS read-only open on a 0444 store file with non-64KiB-aligned length (12 KiB).
	osPath := filepath.Join(dir, "unaligned.pando")
	var createdPager *Pager
	err = CreateInstalled(osPath, Options{MaxSize: 1 << 24, Checksums: true}, func(p *Pager, _ func(func() error)) error {
		createdPager = p
		id, buf := p.AllocFrames(1, 1)
		copy(buf[:32], []byte("os-readonly-unaligned"))
		return p.Commit(id)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := createdPager.Close(); err != nil {
		t.Fatal(err)
	}
	rawBefore, err := os.ReadFile(osPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(rawBefore)%(64<<10) == 0 {
		t.Fatalf("fixture size %d is 64 KiB aligned; want unaligned length to exercise non-truncating read-only mapping", len(rawBefore))
	}
	if err := os.Chmod(osPath, 0o444); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(osPath, 0o644) })

	osv1, err := OpenReadOnlyOSVFS(osPath)
	if err != nil {
		t.Fatalf("OpenReadOnlyOSVFS #1: %v", err)
	}
	defer osv1.Close()

	osRP, err := Open(osPath, Options{ReadOnly: true, MaxSize: 1 << 24})
	if err != nil {
		t.Fatalf("concurrent Open(ReadOnly): %v", err)
	}
	if _, err := osRP.Frame(osRP.Root(), 1); err != nil {
		t.Fatalf("Verify on OS ReadOnly pager: %v", err)
	}
	if err := osRP.Close(); err != nil {
		t.Fatalf("Close OS ReadOnly pager: %v", err)
	}

	// Restore 0644 so OpenOSVFS(O_RDWR) passes open(2) and hits osv1's shared OS lock -> ErrLocked.
	if err := os.Chmod(osPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if rwVFS, err := OpenOSVFS(osPath); !errors.Is(err, ErrLocked) {
		if rwVFS != nil {
			_ = rwVFS.Close()
		}
		t.Fatalf("OpenOSVFS while ReadOnly VFS held = %v, want ErrLocked", err)
	}
	if err := osv1.Close(); err != nil {
		t.Fatal(err)
	}

	rawAfter, err := os.ReadFile(osPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rawBefore, rawAfter) {
		t.Fatalf("store bytes changed across ReadOnly open/close (%d -> %d bytes)", len(rawBefore), len(rawAfter))
	}
}
