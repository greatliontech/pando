//go:build freebsd

package pager

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func platformSync(f *os.File, _ bool) error {
	return f.Sync()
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

// renameNoReplace installs oldpath at newpath atomically without
// overwriting an existing target via hard link + unlink. If newpath
// exists, unix.Link fails with EEXIST; if the filesystem lacks hard
// links (e.g. msdosfs), unix.Link fails with EOPNOTSUPP and is caught
// at Create's rename probe.
func renameNoReplace(oldpath, newpath string) error {
	if err := unix.Link(oldpath, newpath); err != nil {
		return err
	}
	if err := unix.Unlink(oldpath); err != nil && !errors.Is(err, unix.ENOENT) {
		_ = unix.Unlink(newpath)
		return err
	}
	return nil
}

func statfsType(f *os.File) (uint32, error) {
	var sfs unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &sfs); err != nil {
		return 0, err
	}
	return cowStatfsName(cStringName(sfs.Fstypename[:])), nil
}
