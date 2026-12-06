//go:build windows

package pager

import (
	"unsafe"

	"golang.org/x/sys/windows"
)

func memReserve(size int64) ([]byte, error) {
	addr, err := windows.VirtualAlloc(0, uintptr(size), windows.MEM_RESERVE, windows.PAGE_NOACCESS)
	if err != nil {
		return nil, err
	}
	return unsafe.Slice(addrToBytePtr(addr), int(size)), nil
}

func memCommit(region []byte) error {
	_, err := windows.VirtualAlloc(
		uintptr(unsafe.Pointer(&region[0])),
		uintptr(len(region)),
		windows.MEM_COMMIT,
		windows.PAGE_READWRITE,
	)
	return err
}

func memDecommit(region []byte) error {
	return windows.VirtualFree(
		uintptr(unsafe.Pointer(&region[0])),
		uintptr(len(region)),
		windows.MEM_DECOMMIT,
	)
}

func memRelease(raw []byte) error {
	return windows.VirtualFree(
		uintptr(unsafe.Pointer(&raw[0])),
		0,
		windows.MEM_RELEASE,
	)
}
