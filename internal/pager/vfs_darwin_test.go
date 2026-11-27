//go:build darwin

package pager

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestDarwinPlatformSyncModesAndFallback(t *testing.T) {
	// Closed descriptor distinguishes F_FULLFSYNC (noFullFsync=false)
	// from direct fsync(2) (noFullFsync=true) via PathError.Op.
	closed, err := os.Create(filepath.Join(t.TempDir(), "closed"))
	if err != nil {
		t.Fatal(err)
	}
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}

	errFull := platformSync(closed, false)
	var peFull *os.PathError
	if !errors.As(errFull, &peFull) || peFull.Op != "fcntl(F_FULLFSYNC)" {
		t.Fatalf("platformSync(noFullFsync=false) on closed fd = %v, want PathError Op=fcntl(F_FULLFSYNC)", errFull)
	}

	errPlain := platformSync(closed, true)
	var pePlain *os.PathError
	if !errors.As(errPlain, &pePlain) || pePlain.Op != "fsync" {
		t.Fatalf("platformSync(noFullFsync=true) on closed fd = %v, want PathError Op=fsync", errPlain)
	}

	if fullFsyncUnsupported(unix.EIO) || fullFsyncUnsupported(unix.ENOSPC) {
		t.Fatal("fullFsyncUnsupported must never swallow EIO or ENOSPC")
	}
	for _, code := range []error{unix.ENOTSUP, unix.EOPNOTSUPP, unix.EINVAL, unix.ENOTTY} {
		if !fullFsyncUnsupported(code) {
			t.Fatalf("fullFsyncUnsupported(%v) = false, want true", code)
		}
	}

	if cowStatfsName("apfs") == 0 || cowStatfsName("zfs") == 0 || cowStatfsName("hfs") != 0 {
		t.Fatal("cowStatfsName classification mismatch")
	}
}
