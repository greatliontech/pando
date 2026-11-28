package pager

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

func openOSVFS(path string, create bool, hooks osHooks) (*osVFS, error) {
	return openOSVFSOpts(path, osOpenOptions{create: create}, hooks)
}

// TestCopyOnWriteFilesystemsByType pins the allocation report's type
// table: btrfs, zfs and bcachefs allocate copy-on-write; the common
// in-place filesystems do not.
func TestCopyOnWriteFilesystemsByType(t *testing.T) {
	for _, c := range []struct {
		name string
		typ  uint32
		cow  bool
	}{
		{"btrfs", 0x9123683E, true},
		{"zfs", 0x2FC12FC1, true},
		{"bcachefs", 0xCA451A4E, true},
		{"ext4", 0xEF53, false},
		{"xfs", 0x58465342, false},
		{"tmpfs", 0x01021994, false},
	} {
		if got := cowFilesystem(c.typ); got != c.cow {
			t.Fatalf("%s (%#x): copy-on-write %v, want %v", c.name, c.typ, got, c.cow)
		}
	}
}

// TestOSVFSReportsCopyOnWriteByType pins the OS vfs's allocation
// report through the statfs hook it makes at open: a btrfs type reports
// copy-on-write, a tmpfs type does not, and a statfs that fails
// reports nothing.
func TestOSVFSReportsCopyOnWriteByType(t *testing.T) {
	for _, c := range []struct {
		name string
		typ  uint32
		err  error
		cow  bool
	}{
		{"btrfs", 0x9123683E, nil, true},
		{"tmpfs", 0x01021994, nil, false},
		{"statfs refused", 0x9123683E, syscall.ENOSYS, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			v, err := openOSVFS(filepath.Join(t.TempDir(), "db"), true, osHooks{statfs: func(*os.File) (uint32, error) {
				return c.typ, c.err
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer v.Close()
			if got := v.AllocationIsCopyOnWrite(); got != c.cow {
				t.Fatalf("copy-on-write %v, want %v", got, c.cow)
			}
		})
	}
}

// TestOSVFSSharedAndExclusiveLockExclusion verifies mode-exclusive store
// locking: shared locks coexist with shared locks while refusing exclusive
// opens with ErrLocked, and exclusive locks refuse both shared and exclusive
// opens with ErrLocked.
func TestOSVFSSharedAndExclusiveLockExclusion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	vCreate, err := openOSVFSOpts(path, osOpenOptions{create: true, noFullFsync: true}, osHooks{})
	if err != nil {
		t.Fatal(err)
	}
	if err := vCreate.Pwrite(make([]byte, 2*UnitSize), 0); err != nil {
		t.Fatal(err)
	}
	if err := vCreate.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := vCreate.Install(); err != nil {
		t.Fatal(err)
	}
	// While exclusive lock is held, both shared and exclusive opens fail with ErrLocked.
	for _, sh := range []bool{false, true} {
		if v2, err := openOSVFSOpts(path, osOpenOptions{shared: sh}, osHooks{}); !errors.Is(err, ErrLocked) {
			if v2 != nil {
				v2.Close()
			}
			t.Fatalf("open(shared=%v) while exclusive held = %v, want ErrLocked", sh, err)
		}
	}
	if err := vCreate.Close(); err != nil {
		t.Fatal(err)
	}

	// Two shared opens coexist cleanly and exclude an exclusive open.
	s1, err := openOSVFSOpts(path, osOpenOptions{shared: true}, osHooks{})
	if err != nil {
		t.Fatalf("first shared open: %v", err)
	}
	defer s1.Close()
	s2, err := openOSVFSOpts(path, osOpenOptions{shared: true, noFullFsync: true}, osHooks{})
	if err != nil {
		t.Fatalf("second shared open: %v", err)
	}
	if vEx, err := openOSVFSOpts(path, osOpenOptions{shared: false}, osHooks{}); !errors.Is(err, ErrLocked) {
		if vEx != nil {
			vEx.Close()
		}
		t.Fatalf("exclusive open while shared held = %v, want ErrLocked", err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// Exclusive open succeeds once all shared handles close.
	vEx, err := OpenOSVFS(path)
	if err != nil {
		t.Fatalf("exclusive open after shared release: %v", err)
	}
	_ = vEx.Close()
}

type panicOnUseVFS struct{ VFS }

func (panicOnUseVFS) Size() (int64, error) {
	panic("VFS touched before MaxSize validation")
}

func TestOpenRejectsInvalidMaxSizeBounds(t *testing.T) {
	for _, bad := range []int64{-1, -UnitSize, maxAllowedMaxSize + UnitSize} {
		if p, err := Create("", Options{MaxSize: bad, VFS: panicOnUseVFS{}}); err == nil || !strings.Contains(err.Error(), "invalid MaxSize") {
			if p != nil {
				_ = p.Close()
			}
			t.Fatalf("Create(MaxSize=%d) = %v, want invalid MaxSize before touching VFS", bad, err)
		}
		if p, err := Open("", Options{MaxSize: bad, VFS: panicOnUseVFS{}}); err == nil || !strings.Contains(err.Error(), "invalid MaxSize") {
			if p != nil {
				_ = p.Close()
			}
			t.Fatalf("Open(MaxSize=%d) = %v, want invalid MaxSize before touching VFS", bad, err)
		}
	}
}

func TestOpenRefusalNeverMutatesUnalignedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "foreign.bin")
	orig := bytes.Repeat([]byte("not-a-pando-store"), 731) // 12,427 B (unaligned)
	if err := os.WriteFile(path, orig, 0o644); err != nil {
		t.Fatal(err)
	}
	if p, err := Open(path, Options{MaxSize: 1 << 24}); !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
		if p != nil {
			_ = p.Close()
		}
		t.Fatalf("Open(foreign) = %v, want ErrCorrupt+ErrStructure", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, orig) {
		t.Fatalf("refused Open mutated foreign file length %d -> %d", len(orig), len(got))
	}
}
