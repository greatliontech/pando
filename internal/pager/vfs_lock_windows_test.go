//go:build windows

package pager

import (
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

func assertClosedFD(t *testing.T, fd uintptr, _ os.FileInfo) {
	t.Helper()
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(fd), &info); err == nil {
		t.Fatal("the refused open left its handle open")
	} else if !errors.Is(err, windows.ERROR_INVALID_HANDLE) {
		t.Fatalf("GetFileInformationByHandle of refused handle: %v", err)
	}
}

func dupHeldHandle(t *testing.T, f *os.File) uintptr {
	t.Helper()
	curr := windows.CurrentProcess()
	var dup windows.Handle
	if err := windows.DuplicateHandle(curr, windows.Handle(f.Fd()), curr, &dup, 0, false, windows.DUPLICATE_SAME_ACCESS); err != nil {
		t.Fatalf("DuplicateHandle store handle: %v", err)
	}
	t.Cleanup(func() { _ = windows.CloseHandle(dup) })
	return uintptr(dup)
}
