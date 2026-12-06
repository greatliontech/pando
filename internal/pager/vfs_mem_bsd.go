//go:build darwin || freebsd

package pager

import "golang.org/x/sys/unix"

func memReserve(size int64) ([]byte, error) {
	return unix.Mmap(-1, 0, int(size), unix.PROT_NONE, unix.MAP_PRIVATE|unix.MAP_ANON)
}

func memCommit(region []byte) error {
	return unix.Mprotect(region, unix.PROT_READ|unix.PROT_WRITE)
}

func memDecommit(region []byte) error {
	// Zero before MADV_FREE + PROT_NONE because BSD MADV_FREE reclaims lazily:
	// if the range is re-committed before pageout, stale bytes cannot resurface.
	clear(region)
	_ = unix.Madvise(region, unix.MADV_FREE)
	return unix.Mprotect(region, unix.PROT_NONE)
}

func memRelease(raw []byte) error {
	return unix.Munmap(raw)
}
