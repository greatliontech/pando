//go:build windows

package pager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	winCoordWriterLow  = 0xFFFFFFFF
	winCoordWriterHigh = 0x7FFFFFFF

	// Reader-slot 1-byte handle locks sit at [1 GiB + idx, 1 GiB + idx + 1),
	// well above <path>.lock's maximum 32 MiB size so mandatory range locks
	// never overlap ReadFile/WriteFile on the header or table.
	winCoordSlotBase uint64 = 1 << 30
)

type coordPlatform struct{}

func mmapCoordRW(fd uintptr, size int64) ([]byte, error) {
	section, err := windows.CreateFileMapping(
		windows.Handle(fd),
		nil,
		windows.PAGE_READWRITE,
		uint32(uint64(size)>>32),
		uint32(uint64(size)&0xFFFFFFFF),
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("pager: CreateFileMapping lockfile %d: %w", size, err)
	}
	defer windows.CloseHandle(section)
	addr, err := windows.MapViewOfFile(
		section,
		windows.FILE_MAP_READ|windows.FILE_MAP_WRITE,
		0, 0,
		uintptr(size),
	)
	if err != nil {
		return nil, fmt.Errorf("pager: MapViewOfFile lockfile %d: %w", size, err)
	}
	return unsafe.Slice(addrToBytePtr(addr), size), nil
}

func munmapCoord(m []byte) error {
	if len(m) == 0 {
		return nil
	}
	return windows.UnmapViewOfFile(uintptr(unsafe.Pointer(&m[0])))
}

func coordWriterOverlapped() *windows.Overlapped {
	return &windows.Overlapped{
		Offset:     winCoordWriterLow,
		OffsetHigh: winCoordWriterHigh,
	}
}

func coordSlotOverlapped(idx int) *windows.Overlapped {
	off := winCoordSlotBase + uint64(idx)
	return &windows.Overlapped{
		Offset:     uint32(off),
		OffsetHigh: uint32(off >> 32),
	}
}

func tryLockCoordWriter(f *os.File) error {
	return windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0,
		coordWriterOverlapped(),
	)
}

func unlockCoordWriter(f *os.File) error {
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, coordWriterOverlapped())
}

func isCoordLockContended(err error) bool {
	return errors.Is(err, windows.ERROR_LOCK_VIOLATION)
}

// isPlatformTransientCoordOpenErr reports transient Windows delete-pending
// ERROR_ACCESS_DENIED on non-directory lockfiles (directory ERROR_ACCESS_DENIED
// has already been converted to syscall.EISDIR by openStoreFile).
func isPlatformTransientCoordOpenErr(err error) bool {
	return errors.Is(err, windows.ERROR_ACCESS_DENIED)
}

func sameCoordPathFile(f *os.File, path string) (bool, error) {
	unlinked, err := fileUnlinked(f, path)
	if err != nil {
		return false, err
	}
	return !unlinked, nil
}

func sameCoordFiles(a, b *os.File) (bool, error) {
	var stdB winFileStandardInfo
	if err := windows.GetFileInformationByHandleEx(
		windows.Handle(b.Fd()),
		windows.FileStandardInfo,
		(*byte)(unsafe.Pointer(&stdB)),
		uint32(unsafe.Sizeof(stdB)),
	); err == nil && (stdB.DeletePending != 0 || stdB.NumberOfLinks == 0) {
		return false, nil
	}
	sa, err := a.Stat()
	if err != nil {
		return false, err
	}
	sb, err := b.Stat()
	if err != nil {
		return false, err
	}
	return os.SameFile(sa, sb), nil
}

func syncCoordFile(f *os.File, _ bool) error {
	return windows.FlushFileBuffers(windows.Handle(f.Fd()))
}

func prepareCoordPlatformSidecar(string, uint64) error { return nil }
func cleanupOldPlatformSidecar(string, uint64)          {}

// replaceCoordFile atomically replaces lockPath with tmpPath via os.Root.Rename
// (which uses FILE_RENAME_REPLACE_IF_EXISTS | FILE_RENAME_POSIX_SEMANTICS on
// Windows 10+ so open peer handles never leave lockPath missing or in classic
// DELETE_PENDING, falling back to move-aside + MoveFileEx on non-POSIX volumes).
func replaceCoordFile(tmpPath, lockPath string, _ bool) error {
	dir := filepath.Dir(lockPath)
	renamed := false
	if root, rerr := os.OpenRoot(dir); rerr == nil {
		err := root.Rename(filepath.Base(tmpPath), filepath.Base(lockPath))
		_ = root.Close()
		if err == nil {
			renamed = true
		}
	}
	if !renamed {
		stalePath, err := tempName(lockPath + ".stale")
		if err == nil {
			if lp16, lerr := winPathPtr(lockPath); lerr == nil {
				if sp16, serr := winPathPtr(stalePath); serr == nil {
					if merr := windows.MoveFileEx(lp16, sp16, windows.MOVEFILE_REPLACE_EXISTING); merr == nil {
						_ = os.Remove(stalePath)
					}
				}
			}
		}
		from16, err := winPathPtr(tmpPath)
		if err != nil {
			return err
		}
		to16, err := winPathPtr(lockPath)
		if err != nil {
			return err
		}
		if err := windows.MoveFileEx(from16, to16, windows.MOVEFILE_REPLACE_EXISTING); err != nil {
			return err
		}
	}
	f, err := openStoreFile(lockPath, false)
	if err != nil {
		return err
	}
	serr := windows.FlushFileBuffers(windows.Handle(f.Fd()))
	_ = f.Close()
	return serr
}

func (c *Coordinator) initPlatform(uint64, bool) error { return nil }
func (c *Coordinator) closePlatform()                  {}

func (c *Coordinator) tryLockOSSlot(idx int) (contended bool, err error) {
	err = windows.LockFileEx(
		windows.Handle(c.readerFile.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0,
		coordSlotOverlapped(idx),
	)
	if err == nil {
		return false, nil
	}
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return true, nil
	}
	return false, err
}

func (c *Coordinator) unlockOSSlot(idx int) {
	_ = windows.UnlockFileEx(windows.Handle(c.readerFile.Fd()), 0, 1, 0, coordSlotOverlapped(idx))
}

func (c *Coordinator) tryReapOSSlot(idx int, clearFn func()) bool {
	ov := coordSlotOverlapped(idx)
	err := windows.LockFileEx(
		windows.Handle(c.lockFile.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0,
		ov,
	)
	if err != nil {
		return false
	}
	clearFn()
	_ = windows.UnlockFileEx(windows.Handle(c.lockFile.Fd()), 0, 1, 0, ov)
	return true
}

func (c *Coordinator) wakeFutex(*uint32) {}

func (c *Coordinator) waitCommitLoop(
	ctx context.Context,
	closeCh <-chan struct{},
	afterSeq uint64,
	checkDiskSeq func() (uint64, error),
) (uint64, error) {
	hdr := c.header()
	delay := 250 * time.Microsecond
	const maxDelay = 5 * time.Millisecond
	timer := time.NewTimer(delay)
	defer timer.Stop()

	ticks := 0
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
		case <-timer.C:
		}
		if cur := atomic.LoadUint64(&hdr.CommittedSeq); cur > afterSeq {
			return cur, nil
		}
		ticks++
		if checkDiskSeq != nil && (ticks%8 == 0 || atomic.LoadUint32(&hdr.FutexSeq) != fseq) {
			if dseq, err := checkDiskSeq(); err != nil {
				return 0, err
			} else if dseq > afterSeq {
				c.PublishCommit(dseq)
				return dseq, nil
			}
		}
		if delay < maxDelay {
			delay = min(delay*2, maxDelay)
		}
		timer.Reset(delay)
	}
}
