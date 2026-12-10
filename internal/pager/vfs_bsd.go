//go:build darwin || freebsd

package pager

import (
	"errors"
	"fmt"
	"math"
	"os"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

// osVFS is the macOS and FreeBSD implementation over one *os.File.
// Map-write windows (windowedVFS) are deliberately omitted so writes
// always take the slab path; reads use a single persistent read-only
// MAP_SHARED reservation up to MaxSize.
type osVFS struct {
	f           *os.File
	name        string
	path        string
	dirSync     func(dir string) error
	rename      func(oldpath, newpath string) error
	cow         bool
	noFullFsync bool
	locked      atomic.Bool
}

func newOSVFS(f *os.File, name, path string, opts osOpenOptions, h osHooks, _ bool) *osVFS {
	return &osVFS{
		f:           f,
		name:        name,
		path:        path,
		dirSync:     h.dirSync,
		rename:      h.rename,
		noFullFsync: opts.noFullFsync,
	}
}

func lockStoreFile(f *os.File, exclusive bool) error {
	how := unix.LOCK_SH | unix.LOCK_NB
	if exclusive {
		how = unix.LOCK_EX | unix.LOCK_NB
	}
	return unix.Flock(int(f.Fd()), how)
}

func (v *osVFS) downgradeToSharedLock() error {
	return unix.Flock(int(v.f.Fd()), unix.LOCK_SH|unix.LOCK_NB)
}

func (v *osVFS) unlockStoreFile() error {
	return unix.Flock(int(v.f.Fd()), unix.LOCK_UN)
}

func isLockContended(err error) bool {
	return errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN)
}

// cStringName extracts a NUL-terminated filesystem type name across BSD
// Statfs_t definitions whose Fstypename element type is int8 or uint8.
func cStringName[T ~int8 | ~uint8](raw []T) string {
	buf := make([]byte, 0, len(raw))
	for _, c := range raw {
		if c == 0 {
			break
		}
		buf = append(buf, byte(c))
	}
	return string(buf)
}

func cowStatfsName(fstype string) uint32 {
	switch fstype {
	case "apfs", "zfs", "btrfs", "hammer2":
		return zfsSuperMagic
	}
	return 0
}

func statfsType(f *os.File) (uint32, error) {
	var sfs unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &sfs); err != nil {
		return 0, err
	}
	return cowStatfsName(cStringName(sfs.Fstypename[:])), nil
}

func syncDir(dir string, noFullFsync bool) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = platformSync(d, noFullFsync)
	d.Close()
	return err
}

func isPlatformAlreadyExists(err error) bool {
	return errors.Is(err, unix.EEXIST)
}

func isPlatformUnsupportedRename(err error) bool {
	return errors.Is(err, unix.EINVAL) ||
		errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.EOPNOTSUPP)
}

func isPlatformNoSpace(err error) bool {
	return errors.Is(err, unix.ENOSPC)
}

func (v *osVFS) Sync() error {
	return platformSync(v.f, v.noFullFsync)
}

func (v *osVFS) Map(maxSize int64) ([]byte, error) {
	if maxSize <= 0 || maxSize > math.MaxInt {
		return nil, fmt.Errorf("pager: invalid mmap size %d", maxSize)
	}
	m, err := unix.Mmap(int(v.f.Fd()), 0, int(maxSize), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("pager: mmap %d bytes: %w", maxSize, err)
	}
	return m, nil
}

func (v *osVFS) Unmap(m []byte) error { return unix.Munmap(m) }

// Populate is a no-op where MADV_POPULATE_READ is unavailable.
func (v *osVFS) Populate([]byte) error { return nil }

// Cold advises the clean file-backed pages are unlikely to be needed soon.
func (v *osVFS) Cold(region []byte) error {
	return unix.Madvise(region, unix.MADV_DONTNEED)
}

// Prefetch advises an imminent read of the region (MADV_WILLNEED).
func (v *osVFS) Prefetch(region []byte) error {
	return unix.Madvise(region, unix.MADV_WILLNEED)
}
