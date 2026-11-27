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
