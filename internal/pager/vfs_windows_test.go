//go:build windows

package pager

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/windows"
)

func TestWindowsLongPathAndOpenStoreFileSharing(t *testing.T) {
	short := `C:\tmp\db.pando`
	if got := winLongPath(short); got != short {
		t.Fatalf("winLongPath(short) = %q, want %q", got, short)
	}
	dev := `\\.\` + strings.Repeat("d", 260)
	if got := winLongPath(dev); got != dev {
		t.Fatalf("winLongPath(device) = %q, want unchanged %q", got, dev)
	}
	// Relative path < 248 chars whose resolved absolute path >= 248 chars must still be prefixed.
	relUnder248 := strings.Repeat("r", 245) + ".db"
	if gotRel := winLongPath(relUnder248); !strings.HasPrefix(gotRel, `\\?\`) {
		t.Fatalf("winLongPath(relUnder248) = %q, want \\\\?\\ prefix", gotRel)
	}
	longRel := filepath.Join(t.TempDir(), strings.Repeat("a", 250)+".pando")
	gotLong := winLongPath(longRel)
	if !strings.HasPrefix(gotLong, `\\?\`) {
		t.Fatalf("winLongPath(long) = %q, want \\\\?\\ prefix", gotLong)
	}

	// Open handle via openStoreFile permits MoveFileExW and os.Remove while open.
	p1 := filepath.Join(t.TempDir(), "s1.tmp")
	p2 := filepath.Join(t.TempDir(), "s2.tmp")
	f, err := openStoreFile(p1, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := renameNoReplace(p1, p2); err != nil {
		t.Fatalf("renameNoReplace while open: %v", err)
	}
	if err := os.Remove(p2); err != nil {
		t.Fatalf("os.Remove while open: %v", err)
	}
	unlinked, err := fileUnlinked(f, p2)
	if err != nil || !unlinked {
		t.Fatalf("fileUnlinked after Remove = (%v, %v), want (true, nil)", unlinked, err)
	}
}

func TestWindowsPlaceholderMappingGrowShrinkAndUnpad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "map.pando")
	v, err := CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = v.Close()
		_ = os.Remove(path)
	}()

	// Non-64KiB MaxSize (82 * 4096 = 335,872 B = 5 * 64 KiB + 8 KiB).
	const maxSize = 82 * UnitSize
	m, err := v.Map(maxSize)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(m)) != maxSize || int64(cap(m)) != maxSize {
		t.Fatalf("len/cap = %d/%d, want %d/%d", len(m), cap(m), maxSize, maxSize)
	}

	// Grow to 3 units (12,288 B), then to 40 units (163,840 B > 2 * 64 KiB),
	// then grow via Pwrite + EnsureMapped to 50 units (204,800 B).
	if err := v.Truncate(3 * UnitSize); err != nil {
		t.Fatalf("Truncate(3 units): %v", err)
	}
	sentinel := bytes.Repeat([]byte{0x5A}, UnitSize)
	if err := v.Pwrite(sentinel, 2*UnitSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m[2*UnitSize:3*UnitSize], sentinel) {
		t.Fatal("mapped bytes mismatch after 3-unit grow")
	}

	if err := v.Truncate(40 * UnitSize); err != nil {
		t.Fatalf("Truncate(40 units): %v", err)
	}
	if err := v.Pwrite(sentinel, 39*UnitSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m[39*UnitSize:40*UnitSize], sentinel) {
		t.Fatal("mapped bytes mismatch after 40-unit grow")
	}
	if err := v.Pwrite(sentinel, 49*UnitSize); err != nil {
		t.Fatal(err)
	}
	if err := v.EnsureMapped(50 * UnitSize); err != nil {
		t.Fatalf("EnsureMapped(50 units): %v", err)
	}
	if !bytes.Equal(m[49*UnitSize:50*UnitSize], sentinel) {
		t.Fatal("mapped bytes mismatch after EnsureMapped")
	}

	// Pin an external section view so SetEndOfFile fails with ERROR_USER_MAPPED_FILE -> errShrinkBusy,
	// verifying local view coverage is restored cleanly!
	sec, err := windows.CreateFileMapping(windows.Handle(v.f.Fd()), nil, windows.PAGE_READONLY, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	extAddr, err := windows.MapViewOfFile(sec, windows.FILE_MAP_READ, 0, 0, winAllocGranularity)
	if err != nil {
		_ = windows.CloseHandle(sec)
		t.Fatal(err)
	}
	errBusy := v.Truncate(3 * UnitSize)
	_ = windows.UnmapViewOfFile(extAddr)
	_ = windows.CloseHandle(sec)
	if !isShrinkBusy(errBusy) {
		t.Fatalf("Truncate under external view = %v, want errShrinkBusy", errBusy)
	}
	if !bytes.Equal(m[39*UnitSize:40*UnitSize], sentinel) {
		t.Fatal("restored mapping coverage corrupted after errShrinkBusy")
	}

	// Shrink succeeds once external view is released, and Unmap trims 64 KiB slack to 3 * UnitSize.
	if err := v.Truncate(3 * UnitSize); err != nil {
		t.Fatalf("Truncate shrink after external unmap: %v", err)
	}
	if !bytes.Equal(m[2*UnitSize:3*UnitSize], sentinel) {
		t.Fatal("mapped prefix lost after shrink")
	}
	if err := v.Install(); err != nil {
		t.Fatal(err)
	}
	if err := v.Unmap(m); err != nil {
		t.Fatal(err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != 3*UnitSize {
		t.Fatalf("closed store length = %d, want exact logical size %d", st.Size(), 3*UnitSize)
	}
}

// TestWindowsOpenDoesNotTruncatePreLockGrowth verifies that newOSVFS does not
// snapshot file size before h.lock acquires the exclusive store lock: if a
// concurrent writer grows the store between openStoreFile and lockStoreFile,
// Map -> Unmap -> Close must preserve the post-lock grown length rather than
// truncating back to the pre-lock size.
func TestWindowsOpenDoesNotTruncatePreLockGrowth(t *testing.T) {
	path := filepath.Join(t.TempDir(), "grow.pando")
	const initialLen = 16 * UnitSize
	const grownLen = 50 * UnitSize // non-64KiB-aligned so Map pads to 256 KiB and Unmap trims back to logicalSize
	if err := os.WriteFile(path, make([]byte, initialLen), 0o644); err != nil {
		t.Fatal(err)
	}

	grew := false
	v, err := openOSVFSOpts(path, osOpenOptions{}, osHooks{
		lock: func(f *os.File, exclusive bool) error {
			// Simulate a concurrent writer extending the store before this opener
			// acquires the exclusive lock (between newOSVFS and h.lock).
			w, werr := openStoreFile(path, false)
			if werr != nil {
				return werr
			}
			terr := w.Truncate(grownLen)
			cerr := w.Close()
			if terr != nil {
				return terr
			}
			if cerr != nil {
				return cerr
			}
			grew = true
			return lockStoreFile(f, exclusive)
		},
	})
	if err != nil {
		t.Fatalf("openOSVFSOpts: %v", err)
	}
	if !grew {
		_ = v.Close()
		t.Fatal("lock hook did not run")
	}

	m, err := v.Map(1 << 20)
	if err != nil {
		_ = v.Close()
		t.Fatalf("Map: %v", err)
	}
	if err := v.Unmap(m); err != nil {
		_ = v.Close()
		t.Fatalf("Unmap: %v", err)
	}
	if err := v.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != grownLen {
		t.Fatalf("closed store length = %d, want post-lock grown size %d (must not truncate to pre-lock %d)", st.Size(), grownLen, initialLen)
	}
}
