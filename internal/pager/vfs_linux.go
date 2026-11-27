//go:build linux

package pager

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// osVFS is the Linux implementation over one *os.File. It speaks the
// std syscall package for mmap/munmap/mprotect/fallocate/fdatasync/flock
// because the deterministic-simulation toolchain models managed entry
// points there, and x/sys/unix for renameat2(RENAME_NOREPLACE), which
// the simulated host also models.
type osVFS struct {
	f       *os.File
	name    string                              // current name: temporary until Install, then path
	path    string                              // target store path
	dirSync func(dir string) error              // directory barrier (osHooks)
	rename  func(oldpath, newpath string) error // exclusive rename (osHooks)
	cow     bool                                // filesystem allocates copy-on-write (fstatfs at open)
}

func newOSVFS(f *os.File, name, path string, _ osOpenOptions, h osHooks, _ bool) *osVFS {
	return &osVFS{
		f:       f,
		name:    name,
		path:    path,
		dirSync: h.dirSync,
		rename:  h.rename,
	}
}

func openStoreFile(path string, excl bool) (*os.File, error) {
	if excl {
		return os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	}
	return os.OpenFile(path, os.O_RDWR, 0)
}

func openStoreFileReadOnly(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY, 0)
}

func lockStoreFile(f *os.File, exclusive bool) error {
	how := syscall.LOCK_SH | syscall.LOCK_NB
	if exclusive {
		how = syscall.LOCK_EX | syscall.LOCK_NB
	}
	return syscall.Flock(int(f.Fd()), how)
}

func (v *osVFS) downgradeToSharedLock() error {
	return syscall.Flock(int(v.f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
}

func isLockContended(err error) bool {
	return errors.Is(err, syscall.EWOULDBLOCK)
}

func fileUnlinked(f *os.File, _ string) (bool, error) {
	var st syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &st); err != nil {
		return false, err
	}
	return st.Nlink == 0, nil
}

func statfsType(f *os.File) (uint32, error) {
	var sfs syscall.Statfs_t
	if err := syscall.Fstatfs(int(f.Fd()), &sfs); err != nil {
		return 0, err
	}
	// Low 32 bits: the field is a signed long on some architectures, and
	// a magic with its high bit set would sign-extend out of the table.
	return uint32(sfs.Type), nil
}

// renameNoReplace is the exclusive rename: renameat2 with
// RENAME_NOREPLACE, EEXIST when newpath exists — atomic, never a
// replacing rename, never a second link.
func renameNoReplace(oldpath, newpath string) error {
	return unix.Renameat2(unix.AT_FDCWD, oldpath, unix.AT_FDCWD, newpath, unix.RENAME_NOREPLACE)
}

func syncDir(dir string, _ bool) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	d.Close()
	return err
}

func (v *osVFS) syncParentEntry() error {
	return v.dirSync(filepath.Dir(v.path))
}

func isPlatformAlreadyExists(error) bool     { return false }
func isPlatformUnsupportedRename(error) bool { return false }
func isPlatformNoSpace(error) bool           { return false }
func isShrinkBusy(error) bool                { return false }

func (v *osVFS) Sync() error {
	return syscall.Fdatasync(int(v.f.Fd()))
}

func (v *osVFS) Truncate(size int64) error { return v.f.Truncate(size) }

func (v *osVFS) Map(maxSize int64) ([]byte, error) {
	if maxSize <= 0 || maxSize > math.MaxInt {
		return nil, fmt.Errorf("pager: invalid mmap size %d", maxSize)
	}
	m, err := syscall.Mmap(int(v.f.Fd()), 0, int(maxSize), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("pager: mmap %d bytes: %w", maxSize, err)
	}
	return m, nil
}

func (v *osVFS) Unmap(m []byte) error { return syscall.Munmap(m) }

func (v *osVFS) OSPageSize() int64 { return int64(os.Getpagesize()) }

// WindowOpen allocates backing blocks for the range (mode 0: real
// allocation, extending the file if needed — the SIGBUS guard), then
// opens the write window over the shared mapping.
func (v *osVFS) WindowOpen(m []byte, off, length int64) error {
	if err := syscall.Fallocate(int(v.f.Fd()), 0, off, length); err != nil {
		return fmt.Errorf("pager: fallocate window [%d,+%d): %w", off, length, err)
	}
	if err := syscall.Mprotect(m[off:off+length], syscall.PROT_READ|syscall.PROT_WRITE); err != nil {
		return fmt.Errorf("pager: mprotect window [%d,+%d): %w", off, length, err)
	}
	return nil
}

// WindowClose protects the range back to read-only.
func (v *osVFS) WindowClose(m []byte, off, length int64) error {
	return syscall.Mprotect(m[off:off+length], syscall.PROT_READ)
}

// Madvise advice values missing from the std syscall constants: COLD
// (5.4+) and POPULATE_READ (5.14+). An older kernel returns EINVAL,
// which the advisory hint path ignores.
const (
	madvCold         = 20
	madvPopulateRead = 22
)

// Populate pages the region in ahead of first access
// (MADV_POPULATE_READ; faults the range read-only without touching it
// from userspace).
func (v *osVFS) Populate(region []byte) error {
	return syscall.Madvise(region, madvPopulateRead)
}

// Cold advises the region unlikely to be accessed again soon.
func (v *osVFS) Cold(region []byte) error {
	return syscall.Madvise(region, madvCold)
}

// Prefetch advises an imminent read of the region (MADV_WILLNEED).
func (v *osVFS) Prefetch(region []byte) error {
	return syscall.Madvise(region, syscall.MADV_WILLNEED)
}
