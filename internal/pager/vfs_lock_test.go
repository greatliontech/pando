package pager

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// TestOpenRefusesWhenTheLockCannotBeTaken: an open that cannot take the
// store lock for a reason other than contention refuses — with a wrapped
// error that is not ErrLocked — and closes the file it opened; a
// creation so refused removes the file it made, so the path creates
// again (REQ-core-single-open, REQ-core-create).
func TestOpenRefusesWhenTheLockCannotBeTaken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	var fd uintptr
	var info os.FileInfo
	v, err := openOSVFS(path, true, osHooks{lock: func(f *os.File, _ bool) error {
		fd = f.Fd()
		var serr error
		if info, serr = f.Stat(); serr != nil {
			t.Fatal(serr)
		}
		return syscall.ENOLCK
	}})
	if err == nil {
		v.Close()
		t.Fatal("an open that could not take the lock succeeded")
	}
	if errors.Is(err, ErrLocked) || !errors.Is(err, syscall.ENOLCK) {
		t.Fatalf("refusal %v: want the lock failure wrapped, not ErrLocked", err)
	}
	assertClosedFD(t, fd, info)
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused creation left %v", err)
	}
	noTemporaries(t, path)
	v, err = CreateOSVFS(path)
	if err != nil {
		t.Fatalf("create after the refused one: %v", err)
	}
	v.Remove()
	v.Close()
}
