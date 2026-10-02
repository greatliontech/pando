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
	var fd int
	var st syscall.Stat_t // the refused open's file, identified by device and inode
	v, err := openOSVFS(path, true, osHooks{flock: func(f int, how int) error {
		fd = f
		if err := syscall.Fstat(f, &st); err != nil {
			t.Fatal(err)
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
	// Closed: the descriptor is gone, or its number was reused by some
	// other file — never still the store file.
	var now syscall.Stat_t
	if err := syscall.Fstat(fd, &now); err == nil && now.Dev == st.Dev && now.Ino == st.Ino {
		t.Fatal("the refused open left its descriptor open")
	} else if err != nil && !errors.Is(err, syscall.EBADF) {
		t.Fatalf("fstat of the refused descriptor: %v", err)
	}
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
