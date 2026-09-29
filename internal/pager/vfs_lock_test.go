package pager

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"
)

// TestOpenRefusesWhenTheLockCannotBeTaken: an open that cannot take the
// store lock for a reason other than contention refuses — with a wrapped
// error that is not ErrLocked — and closes the file it opened
// (REQ-core-single-open).
func TestOpenRefusesWhenTheLockCannotBeTaken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	saved := flock
	defer func() { flock = saved }()
	var fd int
	var st syscall.Stat_t // the refused open's file, identified by device and inode
	flock = func(f int, how int) error {
		fd = f
		if err := syscall.Fstat(f, &st); err != nil {
			t.Fatal(err)
		}
		return syscall.ENOLCK
	}
	v, err := OpenOSVFS(path)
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
	flock = saved
	v, err = OpenOSVFS(path)
	if err != nil {
		t.Fatalf("open after the refused one: %v", err)
	}
	v.Close()
}
