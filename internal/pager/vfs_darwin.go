//go:build darwin

package pager

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// darwinFsync calls fsync(2) directly (never (*os.File).Sync, which on
// Go's darwin stdlib invokes F_FULLFSYNC) with EINTR retry.
func darwinFsync(f *os.File) error {
	fd := int(f.Fd())
	var err error
	for {
		err = unix.Fsync(fd)
		if err != unix.EINTR {
			break
		}
	}
	runtime.KeepAlive(f)
	if err != nil {
		return &os.PathError{Op: "fsync", Path: f.Name(), Err: err}
	}
	return nil
}

// platformSync enforces full media durability via F_FULLFSYNC on macOS
// unless noFullFsync opts down to host-buffer fsync(2). Only filesystems
// that reject F_FULLFSYNC (ENOTSUP/EOPNOTSUPP/EINVAL/ENOTTY) fall back to
// fsync(2); real flush failures (EIO/ENOSPC) propagate untouched.
func platformSync(f *os.File, noFullFsync bool) error {
	if noFullFsync {
		return darwinFsync(f)
	}
	fd := f.Fd()
	var err error
	for {
		_, err = unix.FcntlInt(fd, unix.F_FULLFSYNC, 0)
		if err != unix.EINTR {
			break
		}
	}
	runtime.KeepAlive(f)
	if err == nil {
		return nil
	}
	if fullFsyncUnsupported(err) {
		return darwinFsync(f)
	}
	return &os.PathError{Op: "fcntl(F_FULLFSYNC)", Path: f.Name(), Err: err}
}

func fullFsyncUnsupported(err error) bool {
	return errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.EINVAL) ||
		errors.Is(err, unix.ENOTTY)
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

func renameNoReplace(oldpath, newpath string) error {
	return unix.RenamexNp(oldpath, newpath, unix.RENAME_EXCL)
}

func statfsType(f *os.File) (uint32, error) {
	var sfs unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &sfs); err != nil {
		return 0, err
	}
	return cowStatfsName(cStringName(sfs.Fstypename[:])), nil
}
