//go:build windows

package pando

import (
	"os"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

var procGetCompressedFileSizeW = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetCompressedFileSizeW")

func statCloneSizeAndAllocated(t *testing.T, path string) (size, allocated int64, hasBlocks bool) {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	p16, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	attrs, err := windows.GetFileAttributes(p16)
	if err != nil {
		t.Fatal(err)
	}
	if attrs&windows.FILE_ATTRIBUTE_SPARSE_FILE == 0 {
		return st.Size(), 0, false
	}
	var high uint32
	r1, _, callErr := procGetCompressedFileSizeW.Call(
		uintptr(unsafe.Pointer(p16)),
		uintptr(unsafe.Pointer(&high)),
	)
	low := uint32(r1)
	if low == 0xFFFFFFFF && callErr != nil && callErr != windows.ERROR_SUCCESS {
		t.Fatalf("GetCompressedFileSizeW(%s): %v", path, callErr)
	}
	return st.Size(), int64(uint64(high)<<32 | uint64(low)), true
}
