//go:build unix

package pager

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

func assertClosedFD(t *testing.T, fd uintptr, prev os.FileInfo) {
	t.Helper()
	prevSys := prev.Sys().(*syscall.Stat_t)
	var now syscall.Stat_t
	if err := syscall.Fstat(int(fd), &now); err == nil && now.Dev == prevSys.Dev && now.Ino == prevSys.Ino {
		t.Fatal("the refused open left its descriptor open")
	} else if err != nil && !errors.Is(err, syscall.EBADF) {
		t.Fatalf("fstat of the refused descriptor: %v", err)
	}
}

func dupHeldHandle(t *testing.T, f *os.File) uintptr {
	t.Helper()
	dupFD, err := syscall.Dup(int(f.Fd()))
	if err != nil {
		t.Fatalf("dup store fd: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Close(dupFD) })
	return uintptr(dupFD)
}
