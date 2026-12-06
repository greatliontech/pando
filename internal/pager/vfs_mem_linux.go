//go:build linux

package pager

import "syscall"

func memReserve(size int64) ([]byte, error) {
	return syscall.Mmap(-1, 0, int(size), syscall.PROT_NONE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
}

func memCommit(region []byte) error {
	return syscall.Mprotect(region, syscall.PROT_READ|syscall.PROT_WRITE)
}

func memDecommit(region []byte) error {
	if err := syscall.Madvise(region, syscall.MADV_DONTNEED); err != nil {
		return err
	}
	return syscall.Mprotect(region, syscall.PROT_NONE)
}

func memRelease(raw []byte) error {
	return syscall.Munmap(raw)
}
