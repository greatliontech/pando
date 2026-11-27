//go:build linux

package pager

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	linuxFutexWait = 0
	linuxFutexWake = 1
)

type coordPlatform struct{}

func mmapCoordRW(fd uintptr, size int64) ([]byte, error) {
	return syscall.Mmap(int(fd), 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
}

func munmapCoord(m []byte) error {
	if len(m) == 0 {
		return nil
	}
	return syscall.Munmap(m)
}

func tryLockCoordWriter(f *os.File) error {
	return ofdLockRange(f.Fd(), unix.F_WRLCK, 0, 1)
}

func trySharedLockCoordWriter(f *os.File) error {
	return ofdLockRange(f.Fd(), unix.F_RDLCK, 0, 1)
}

func unlockCoordWriter(f *os.File) error {
	return ofdLockRange(f.Fd(), unix.F_UNLCK, 0, 1)
}

const coordProbeNeedsHeader = false

func isCoordLockContended(err error) bool {
	return isOFDContended(err)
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

func syncCoordFile(f *os.File, _ bool) error {
	return syscall.Fdatasync(int(f.Fd()))
}

func prepareCoordPlatformSidecar(string, uint64) error { return nil }
func cleanupOldPlatformSidecar(string, uint64)         {}

func replaceCoordFile(tmpPath, lockPath string, noFullFsync bool) error {
	if err := os.Rename(tmpPath, lockPath); err != nil {
		return err
	}
	return syncDir(filepath.Dir(lockPath), noFullFsync)
}

func (c *Coordinator) initPlatform(uint64, bool) error {
	// Byte [1, 2) holds a shared OFD liveness lock on readerFile for the
	// Coordinator's lifetime so ReadOnly openers can query liveness via
	// F_OFD_GETLK without acquiring any lock on <path>.lock.
	return ofdLockRange(c.readerFile.Fd(), unix.F_RDLCK, 1, 1)
}

func (c *Coordinator) closePlatform() {
	if c.readerFile != nil {
		_ = ofdLockRange(c.readerFile.Fd(), unix.F_UNLCK, 1, 1)
	}
}

func probeCoordPeerLiveness(_ string, lf *os.File, _ coordHeader) (bool, error) {
	lk := unix.Flock_t{
		Type:   unix.F_WRLCK,
		Whence: 0,
		Start:  1,
		Len:    1,
	}
	if err := unix.FcntlFlock(lf.Fd(), unix.F_OFD_GETLK, &lk); err != nil {
		return false, err
	}
	return lk.Type != unix.F_UNLCK, nil
}

func ofdSlotRange(idx int) (off, length int64) {
	return coordHeaderSize + int64(idx)*coordSlotSize, coordSlotSize
}

func ofdLockRange(fd uintptr, typ int16, off, length int64) error {
	return unix.FcntlFlock(fd, unix.F_OFD_SETLK, &unix.Flock_t{
		Type:   typ,
		Whence: 0,
		Start:  off,
		Len:    length,
	})
}

func isOFDContended(err error) bool {
	return errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EACCES)
}

func (c *Coordinator) tryLockOSSlot(idx int) (contended bool, err error) {
	off, length := ofdSlotRange(idx)
	err = ofdLockRange(c.readerFile.Fd(), unix.F_WRLCK, off, length)
	if err == nil {
		return false, nil
	}
	if isOFDContended(err) {
		return true, nil
	}
	return false, err
}

func (c *Coordinator) unlockOSSlot(idx int) {
	off, length := ofdSlotRange(idx)
	_ = ofdLockRange(c.readerFile.Fd(), unix.F_UNLCK, off, length)
}

func (c *Coordinator) tryReapOSSlot(idx int, clearFn func()) bool {
	off, length := ofdSlotRange(idx)
	if err := ofdLockRange(c.lockFile.Fd(), unix.F_WRLCK, off, length); err != nil {
		return false
	}
	clearFn()
	_ = ofdLockRange(c.lockFile.Fd(), unix.F_UNLCK, off, length)
	return true
}

func (c *Coordinator) wakeFutex(addr *uint32) {
	_, _, _ = syscall.Syscall6(
		syscall.SYS_FUTEX,
		uintptr(unsafe.Pointer(addr)),
		linuxFutexWake,
		1<<30,
		0, 0, 0,
	)
}

func futexWaitTimeout(addr *uint32, val uint32, timeout time.Duration) syscall.Errno {
	ts := syscall.NsecToTimespec(timeout.Nanoseconds())
	_, _, errno := syscall.Syscall6(
		syscall.SYS_FUTEX,
		uintptr(unsafe.Pointer(addr)),
		linuxFutexWait,
		uintptr(val),
		uintptr(unsafe.Pointer(&ts)),
		0, 0,
	)
	return errno
}

func (c *Coordinator) waitCommitLoop(
	ctx context.Context,
	closeCh <-chan struct{},
	afterSeq uint64,
	checkDiskSeq func() (uint64, error),
) (uint64, error) {
	hdr := c.header()

	stopCtx := context.AfterFunc(ctx, func() {
		if c.enterOp() {
			atomic.AddUint32(&c.header().FutexSeq, 1)
			c.wakeFutex(&c.header().FutexSeq)
			c.exitOp()
		}
	})
	defer stopCtx()

	doneWait := make(chan struct{})
	defer close(doneWait)
	if closeCh != nil {
		go func() {
			select {
			case <-closeCh:
				if c.enterOp() {
					atomic.AddUint32(&c.header().FutexSeq, 1)
					c.wakeFutex(&c.header().FutexSeq)
					c.exitOp()
				}
			case <-doneWait:
			case <-c.closing:
			}
		}()
	}

	const pollCap = 50 * time.Millisecond
	lastCheck := time.Now()
	for {
		fseq := atomic.LoadUint32(&hdr.FutexSeq)
		if cur := atomic.LoadUint64(&hdr.CommittedSeq); cur > afterSeq {
			return cur, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-closeCh:
			return 0, ErrCoordinatorClosed
		case <-c.closing:
			return 0, ErrCoordinatorClosed
		default:
		}
		errno := futexWaitTimeout(&hdr.FutexSeq, fseq, pollCap)
		if cur := atomic.LoadUint64(&hdr.CommittedSeq); cur > afterSeq {
			return cur, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-closeCh:
			return 0, ErrCoordinatorClosed
		case <-c.closing:
			return 0, ErrCoordinatorClosed
		default:
		}
		// Check durable meta (and local Faulted state) on timeout, elapsed
		// time under repeated EINTR, or explicit WakeWaiters FutexSeq bump.
		if checkDiskSeq != nil && (errno == syscall.ETIMEDOUT || time.Since(lastCheck) >= pollCap || atomic.LoadUint32(&hdr.FutexSeq) != fseq) {
			lastCheck = time.Now()
			if dseq, err := checkDiskSeq(); err != nil {
				return 0, err
			} else if dseq > afterSeq {
				c.PublishCommit(dseq)
				return dseq, nil
			}
		}
	}
}
