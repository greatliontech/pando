//go:build linux || darwin || freebsd

package pager

import (
	"os"
	"path/filepath"
	"syscall"
)

func openStoreFile(path string, excl bool) (*os.File, error) {
	if excl {
		return os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	}
	return os.OpenFile(path, os.O_RDWR, 0)
}

func openStoreFileReadOnly(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY, 0)
}

func fileUnlinked(f *os.File, _ string) (bool, error) {
	var st syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &st); err != nil {
		return false, err
	}
	return st.Nlink == 0, nil
}

func (v *osVFS) syncParentEntry() error {
	return v.dirSync(filepath.Dir(v.path))
}

func isShrinkBusy(error) bool { return false }

func (v *osVFS) Size() (int64, error) {
	var st syscall.Stat_t
	if err := syscall.Fstat(int(v.f.Fd()), &st); err != nil {
		return 0, err
	}
	return int64(st.Size), nil
}

func (v *osVFS) Truncate(size int64) error { return v.f.Truncate(size) }
