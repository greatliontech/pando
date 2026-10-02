package pager

import (
	"path/filepath"
	"syscall"
	"testing"
)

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
// report through the fstatfs it makes at open: a btrfs type reports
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
			v, err := openOSVFS(filepath.Join(t.TempDir(), "db"), true, osHooks{fstatfs: func(_ int, st *syscall.Statfs_t) error {
				setStatfsType(&st.Type, c.typ)
				return c.err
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

// setStatfsType stores a filesystem magic into the statfs type field
// whatever its width and signedness on the building architecture.
func setStatfsType[T ~int32 | ~int64 | ~uint32 | ~uint64](dst *T, typ uint32) {
	*dst = T(typ)
}
