//go:build linux

package pager

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// TestMadviseConstants: hint errors are ignored by design (advisory),
// so a wrong advice value would be silently absorbed — the constants
// must match the kernel ABI exactly, pinned against x/sys.
func TestMadviseConstants(t *testing.T) {
	if madvCold != unix.MADV_COLD {
		t.Fatalf("madvCold = %d, want unix.MADV_COLD = %d", madvCold, unix.MADV_COLD)
	}
	if madvPopulateRead != unix.MADV_POPULATE_READ {
		t.Fatalf("madvPopulateRead = %d, want unix.MADV_POPULATE_READ = %d", madvPopulateRead, unix.MADV_POPULATE_READ)
	}
}

func TestLinuxStatfsTypeLiveFD(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "probe"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	typ, err := statfsType(f)
	if err != nil {
		t.Fatalf("statfsType: %v", err)
	}
	if typ == 0 {
		t.Fatal("statfsType returned 0 magic on Linux filesystem")
	}
}
