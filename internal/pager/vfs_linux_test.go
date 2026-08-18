//go:build linux

package pager

import (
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
