//go:build linux || darwin || freebsd

package pager

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

func mmapCoordRW(fd uintptr, size int64) ([]byte, error) {
	return syscall.Mmap(int(fd), 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
}

func munmapCoord(m []byte) error {
	if len(m) == 0 {
		return nil
	}
	return syscall.Munmap(m)
}

func isPlatformTransientCoordOpenErr(error) bool { return false }

func sameCoordPathFile(f *os.File, path string) (bool, error) {
	var fst syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &fst); err != nil {
		return false, err
	}
	if fst.Nlink == 0 {
		return false, nil
	}
	pst, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if ps, ok := pst.Sys().(*syscall.Stat_t); ok {
		return fst.Dev == ps.Dev && fst.Ino == ps.Ino, nil
	}
	fInfo, err := f.Stat()
	if err != nil {
		return false, err
	}
	return os.SameFile(fInfo, pst), nil
}

func sameCoordFiles(a, b *os.File) (bool, error) {
	var sa, sb syscall.Stat_t
	if err := syscall.Fstat(int(a.Fd()), &sa); err != nil {
		return false, err
	}
	if err := syscall.Fstat(int(b.Fd()), &sb); err != nil {
		return false, err
	}
	return sa.Dev == sb.Dev && sa.Ino == sb.Ino && sb.Nlink > 0, nil
}

func replaceCoordFile(tmpPath, lockPath string, noFullFsync bool) error {
	if err := os.Rename(tmpPath, lockPath); err != nil {
		return err
	}
	return syncDir(filepath.Dir(lockPath), noFullFsync)
}
