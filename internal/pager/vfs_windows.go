//go:build windows

package pager

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	memReservePlaceholder  = 0x00040000 // MEM_RESERVE_PLACEHOLDER
	memReplacePlaceholder  = 0x00004000 // MEM_REPLACE_PLACEHOLDER
	memPreservePlaceholder = 0x00000002 // MEM_PRESERVE_PLACEHOLDER
	memCoalescePlaceholder = 0x00000001 // MEM_COALESCE_PLACEHOLDERS

	// winAllocGranularity is the Windows virtual-memory placeholder and
	// view alignment granularity (64 KiB across amd64 and arm64).
	winAllocGranularity = 64 << 10

	// Store-lock sentinels above maxAllowedMaxSize (never overlapping
	// [0, MaxSize) mandatory-locked I/O):
	//   - Exclusive lock: 2 bytes at [2^63 - 2, 2^63)
	//   - Shared lock:    1 byte  at [2^63 - 1, 2^63)
	// Overlapping ranges let downgradeToSharedLock acquire the 1-byte shared
	// lock on the same HANDLE before unlocking the 2-byte exclusive range,
	// leaving zero unlocked gap where a SingleProcess contender could slip in.
	winStoreExclLow   = 0xFFFFFFFE
	winStoreSharedLow = 0xFFFFFFFF
	winStoreLockHigh  = 0x7FFFFFFF
)

const errShrinkBusy Error = "pager: file mapping busy during shrink"

var (
	modkernelbase        = windows.NewLazySystemDLL("kernelbase.dll")
	procVirtualAlloc2    = modkernelbase.NewProc("VirtualAlloc2")
	procMapViewOfFile3   = modkernelbase.NewProc("MapViewOfFile3")
	procUnmapViewOfFile2 = modkernelbase.NewProc("UnmapViewOfFile2")
)

type winFileStandardInfo struct {
	AllocationSize int64
	EndOfFile      int64
	NumberOfLinks  uint32
	DeletePending  byte
	Directory      byte
	_              [2]byte
}

type winMapping struct {
	base        uintptr
	reservation int64
	coverage    int64
	viewStarts  []int64
}

// osVFS is the Windows implementation over one *os.File using a
// persistent MaxSize VirtualAlloc2 placeholder reservation populated by
// 64 KiB-aligned read-only MapViewOfFile3 views (Windows 10 1803+ /
// Windows Server 2019+). Map-write windows are omitted so writes always
// take the slab path.
type osVFS struct {
	f             *os.File
	name          string
	path          string
	dirSync       func(dir string) error
	rename        func(oldpath, newpath string) error
	cow           bool
	shared        bool
	readOnly      bool
	customDirSync bool
	locked        atomic.Bool

	mu          sync.Mutex
	wm          winMapping
	roAddr      uintptr
	logicalSize int64
}

func newOSVFS(f *os.File, name, path string, opts osOpenOptions, h osHooks, customDirSync bool) *osVFS {
	// Keep newOSVFS pure (zero pre-lock syscalls): Map initializes logicalSize
	// from the locked file's actual size before aligning to 64 KiB, preventing a
	// TOCTOU race where a pre-lock size read could truncate concurrent growth
	// on Close.
	return &osVFS{
		f:             f,
		name:          name,
		path:          path,
		dirSync:       h.dirSync,
		rename:        h.rename,
		shared:        opts.shared,
		readOnly:      opts.readOnly,
		customDirSync: customDirSync,
	}
}

func fileSizeByHandle(f *os.File) (int64, error) {
	var stdInfo winFileStandardInfo
	if err := windows.GetFileInformationByHandleEx(
		windows.Handle(f.Fd()),
		windows.FileStandardInfo,
		(*byte)(unsafe.Pointer(&stdInfo)),
		uint32(unsafe.Sizeof(stdInfo)),
	); err == nil {
		return stdInfo.EndOfFile, nil
	}
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (v *osVFS) Size() (int64, error) {
	return fileSizeByHandle(v.f)
}

func ceilWinG(n int64) int64 {
	return (n + winAllocGranularity - 1) &^ (winAllocGranularity - 1)
}

// winLongPath prefixes resolved paths >= 248 characters with \\?\ (or
// \\?\UNC\ for UNC shares) so Win32 file/rename calls succeed regardless
// of whether LongPathsEnabled is set in the host registry, while leaving
// existing \\?\, \??\, and \\.\ device prefixes untouched.
func winLongPath(path string) string {
	if strings.HasPrefix(path, `\\?\`) || strings.HasPrefix(path, `\??\`) || strings.HasPrefix(path, `\\.\`) {
		return path
	}
	if filepath.IsAbs(path) && len(path) < 248 {
		return path
	}
	abs, err := filepath.Abs(path)
	if err != nil || len(abs) < 248 {
		return path
	}
	if strings.HasPrefix(abs, `\\`) {
		return `\\?\UNC\` + abs[2:]
	}
	return `\\?\` + abs
}

func winPathPtr(path string) (*uint16, error) {
	return windows.UTF16PtrFromString(winLongPath(path))
}

// openStoreFile opens path with FILE_SHARE_READ | FILE_SHARE_WRITE |
// FILE_SHARE_DELETE (unlike stdlib os.OpenFile on Windows, which omits
// FILE_SHARE_DELETE) so MoveFileExW and DeleteFileW succeed while the
// store handle is open, while requesting only GENERIC_READ|GENERIC_WRITE
// in DesiredAccess so external os.Open / os.ReadFile readers remain
// compatible.
func openStoreFile(path string, excl bool) (*os.File, error) {
	access := uint32(windows.GENERIC_READ | windows.GENERIC_WRITE)
	createmode := uint32(windows.OPEN_EXISTING)
	attrs := uint32(windows.FILE_ATTRIBUTE_NORMAL)
	if excl {
		createmode = windows.CREATE_NEW
		attrs |= windows.FILE_FLAG_OPEN_REPARSE_POINT
	}
	return openWinFile(path, access, createmode, attrs)
}

func openStoreFileReadOnly(path string) (*os.File, error) {
	return openWinFile(path, windows.GENERIC_READ, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL)
}

func openWinFile(path string, access, createmode, attrs uint32) (*os.File, error) {
	p16, err := winPathPtr(path)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	share := uint32(windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE)
	h, err := windows.CreateFile(p16, access, share, nil, createmode, attrs, 0)
	if err != nil {
		if err == windows.ERROR_ACCESS_DENIED {
			if fa, aerr := windows.GetFileAttributes(p16); aerr == nil && fa&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
				err = syscall.EISDIR
			}
		}
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}

func storeExclOverlapped() *windows.Overlapped {
	return &windows.Overlapped{
		Offset:     winStoreExclLow,
		OffsetHigh: winStoreLockHigh,
	}
}

func storeSharedOverlapped() *windows.Overlapped {
	return &windows.Overlapped{
		Offset:     winStoreSharedLow,
		OffsetHigh: winStoreLockHigh,
	}
}

func lockStoreFile(f *os.File, exclusive bool) error {
	if exclusive {
		return windows.LockFileEx(
			windows.Handle(f.Fd()),
			windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
			0, 2, 0,
			storeExclOverlapped(),
		)
	}
	return windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0,
		storeSharedOverlapped(),
	)
}

func (v *osVFS) downgradeToSharedLock() error {
	if err := lockStoreFile(v.f, false); err != nil {
		if isLockContended(err) {
			return ErrLocked
		}
		return err
	}
	if err := windows.UnlockFileEx(windows.Handle(v.f.Fd()), 0, 2, 0, storeExclOverlapped()); err != nil {
		_ = windows.UnlockFileEx(windows.Handle(v.f.Fd()), 0, 1, 0, storeSharedOverlapped())
		return err
	}
	v.mu.Lock()
	v.shared = true
	v.mu.Unlock()
	return nil
}

func (v *osVFS) unlockStoreFile() error {
	v.mu.Lock()
	shared := v.shared
	v.mu.Unlock()
	if shared {
		return windows.UnlockFileEx(windows.Handle(v.f.Fd()), 0, 1, 0, storeSharedOverlapped())
	}
	return windows.UnlockFileEx(windows.Handle(v.f.Fd()), 0, 2, 0, storeExclOverlapped())
}

func isLockContended(err error) bool {
	return errors.Is(err, windows.ERROR_LOCK_VIOLATION)
}

func fileUnlinked(f *os.File, name string) (bool, error) {
	var stdInfo winFileStandardInfo
	if err := windows.GetFileInformationByHandleEx(
		windows.Handle(f.Fd()),
		windows.FileStandardInfo,
		(*byte)(unsafe.Pointer(&stdInfo)),
		uint32(unsafe.Sizeof(stdInfo)),
	); err == nil {
		if stdInfo.DeletePending != 0 || stdInfo.NumberOfLinks == 0 {
			return true, nil
		}
	} else {
		var info windows.ByHandleFileInformation
		if berr := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); berr != nil {
			return false, berr
		}
		if info.NumberOfLinks == 0 {
			return true, nil
		}
	}
	st, err := os.Lstat(winLongPath(name))
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	fInfo, err := f.Stat()
	if err != nil {
		return false, err
	}
	return !os.SameFile(st, fInfo), nil
}

func statfsType(*os.File) (uint32, error) {
	return 0, nil
}

func renameNoReplace(oldpath, newpath string) error {
	from16, err := winPathPtr(oldpath)
	if err != nil {
		return err
	}
	to16, err := winPathPtr(newpath)
	if err != nil {
		return err
	}
	// Flags == 0 omits MOVEFILE_REPLACE_EXISTING: atomic and
	// non-replacing on NTFS/ReFS/FAT, failing with ERROR_ALREADY_EXISTS
	// or ERROR_FILE_EXISTS when newpath exists.
	return windows.MoveFileEx(from16, to16, 0)
}

// syncDir is a no-op on Windows (FlushFileBuffers rejects directory
// handles with ERROR_ACCESS_DENIED); Open and Install commit the NTFS
// namespace metadata record by flushing the store file handle directly
// in syncParentEntry, while injected test hooks still run.
func syncDir(string, bool) error { return nil }

func (v *osVFS) syncParentEntry() error {
	if v.readOnly {
		return nil
	}
	if err := windows.FlushFileBuffers(windows.Handle(v.f.Fd())); err != nil {
		return err
	}
	if v.customDirSync {
		return v.dirSync(filepath.Dir(v.path))
	}
	return nil
}

func isPlatformAlreadyExists(err error) bool {
	return errors.Is(err, windows.ERROR_ALREADY_EXISTS) || errors.Is(err, windows.ERROR_FILE_EXISTS)
}

func isPlatformUnsupportedRename(err error) bool {
	return errors.Is(err, windows.ERROR_NOT_SUPPORTED) || errors.Is(err, windows.ERROR_INVALID_FUNCTION)
}

func isPlatformNoSpace(err error) bool {
	return errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL)
}

func isShrinkBusy(err error) bool {
	return errors.Is(err, errShrinkBusy)
}

func (v *osVFS) Sync() error {
	return windows.FlushFileBuffers(windows.Handle(v.f.Fd()))
}

// SetSparse marks the file sparse on NTFS/ReFS ahead of WriteImage
// sizing so unreached units remain unallocated holes; filesystems that
// do not implement FSCTL_SET_SPARSE (FAT/exFAT) ignore the request.
func (v *osVFS) SetSparse() error {
	var ret uint32
	err := windows.DeviceIoControl(windows.Handle(v.f.Fd()), windows.FSCTL_SET_SPARSE, nil, 0, nil, 0, &ret, nil)
	if err != nil && !errors.Is(err, windows.ERROR_INVALID_FUNCTION) && !errors.Is(err, windows.ERROR_NOT_SUPPORTED) {
		return err
	}
	return nil
}

func findPlaceholderAPIs() error {
	for _, p := range []*windows.LazyProc{procVirtualAlloc2, procMapViewOfFile3, procUnmapViewOfFile2} {
		if err := p.Find(); err != nil {
			return fmt.Errorf("pager: windows placeholder mapping requires Windows 10 1803+ / Server 2019+: %w", err)
		}
	}
	return nil
}

func (wm *winMapping) mapExtent(fd uintptr, from, to int64) error {
	split := false
	if to < wm.reservation {
		if err := windows.VirtualFree(wm.base+uintptr(from), uintptr(to-from),
			windows.MEM_RELEASE|memPreservePlaceholder); err != nil {
			return fmt.Errorf("pager: split placeholder [%d,%d): %w", from, to, err)
		}
		split = true
	}
	unsplit := func(cause error) error {
		if !split {
			return cause
		}
		if err := windows.VirtualFree(wm.base+uintptr(from),
			uintptr(wm.reservation-from),
			windows.MEM_RELEASE|memCoalescePlaceholder); err != nil {
			return fmt.Errorf("pager: coalesce placeholder [%d,%d) after failed map: %w (cause: %v)",
				from, wm.reservation, err, cause)
		}
		return cause
	}
	section, err := windows.CreateFileMapping(windows.Handle(fd), nil,
		windows.PAGE_READONLY, uint32(uint64(to)>>32), uint32(uint64(to)&0xFFFFFFFF), nil)
	if err != nil {
		return unsplit(fmt.Errorf("pager: CreateFileMapping to %d: %w", to, err))
	}
	defer windows.CloseHandle(section)
	addr, _, callErr := procMapViewOfFile3.Call(
		uintptr(section),
		uintptr(windows.CurrentProcess()),
		wm.base+uintptr(from),
		uintptr(uint64(from)),
		uintptr(to-from),
		memReplacePlaceholder,
		windows.PAGE_READONLY,
		0, 0)
	if addr == 0 {
		return unsplit(fmt.Errorf("pager: MapViewOfFile3 [%d,%d): %w", from, to, callErr))
	}
	wm.viewStarts = append(wm.viewStarts, from)
	wm.coverage = to
	return nil
}

func (wm *winMapping) unmapFrom(from int64) error {
	placeholders := 0
	if wm.coverage < wm.reservation {
		placeholders = 1
	}
	var unmapErr error
	for len(wm.viewStarts) > 0 {
		last := len(wm.viewStarts) - 1
		start := wm.viewStarts[last]
		if wm.coverage <= from {
			break
		}
		r1, _, callErr := procUnmapViewOfFile2.Call(
			uintptr(windows.CurrentProcess()),
			wm.base+uintptr(start),
			memPreservePlaceholder)
		if r1 == 0 {
			unmapErr = fmt.Errorf("pager: UnmapViewOfFile2 at %d: %w", start, callErr)
			break
		}
		wm.viewStarts = wm.viewStarts[:last]
		wm.coverage = start
		placeholders++
	}
	// Always re-coalesce freed trailing placeholders even if an earlier
	// view failed to unmap so [wm.coverage, wm.reservation) remains a
	// single contiguous placeholder for recovery.
	if placeholders >= 2 {
		if cerr := windows.VirtualFree(wm.base+uintptr(wm.coverage),
			uintptr(wm.reservation-wm.coverage),
			windows.MEM_RELEASE|memCoalescePlaceholder); cerr != nil {
			if unmapErr != nil {
				return fmt.Errorf("%w (coalesce [%d,%d): %v)", unmapErr, wm.coverage, wm.reservation, cerr)
			}
			return fmt.Errorf("pager: coalesce placeholders [%d,%d): %w",
				wm.coverage, wm.reservation, cerr)
		}
	}
	return unmapErr
}

func addrToBytePtr(addr uintptr) *byte {
	return *(**byte)(unsafe.Pointer(&addr))
}

func (v *osVFS) Map(maxSize int64) ([]byte, error) {
	if maxSize <= 0 || maxSize > math.MaxInt-winAllocGranularity {
		return nil, fmt.Errorf("pager: invalid mmap size %d", maxSize)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.wm.base != 0 || v.roAddr != 0 {
		return nil, fmt.Errorf("pager: mapping already established")
	}
	if v.readOnly {
		st, err := v.f.Stat()
		if err != nil {
			return nil, err
		}
		fileLen := st.Size()
		mapLen := min(fileLen, maxSize)
		if mapLen <= 0 {
			res := ceilWinG(maxSize)
			addr, verr := windows.VirtualAlloc(0, uintptr(res), windows.MEM_RESERVE, windows.PAGE_NOACCESS)
			if verr != nil {
				return nil, fmt.Errorf("pager: VirtualAlloc reserve %d: %w", res, verr)
			}
			v.wm = winMapping{base: addr, reservation: res}
			return unsafe.Slice(addrToBytePtr(addr), res)[:0:0], nil
		}
		section, err := windows.CreateFileMapping(windows.Handle(v.f.Fd()), nil, windows.PAGE_READONLY, 0, 0, nil)
		if err != nil {
			return nil, fmt.Errorf("pager: CreateFileMapping read-only %d: %w", fileLen, err)
		}
		defer windows.CloseHandle(section)
		var numBytes uintptr
		if mapLen < fileLen {
			numBytes = uintptr(mapLen)
		}
		addr, err := windows.MapViewOfFile(section, windows.FILE_MAP_READ, 0, 0, numBytes)
		if err != nil {
			return nil, fmt.Errorf("pager: MapViewOfFile read-only %d: %w", mapLen, err)
		}
		v.roAddr = addr
		return unsafe.Slice(addrToBytePtr(addr), mapLen), nil
	}
	if err := findPlaceholderAPIs(); err != nil {
		return nil, err
	}
	res := ceilWinG(maxSize)
	r1, _, callErr := procVirtualAlloc2.Call(
		uintptr(windows.CurrentProcess()),
		0,
		uintptr(res),
		windows.MEM_RESERVE|memReservePlaceholder,
		windows.PAGE_NOACCESS,
		0, 0)
	if r1 == 0 {
		return nil, fmt.Errorf("pager: VirtualAlloc2 reserve %d: %w", res, callErr)
	}
	wm := winMapping{base: r1, reservation: res}
	var err error
	for attempt := 0; attempt < 4; attempt++ {
		var st os.FileInfo
		st, err = v.f.Stat()
		if err != nil {
			break
		}
		fileLen := st.Size()
		if v.logicalSize == 0 && fileLen > 0 {
			v.logicalSize = fileLen
		}
		if fileLen%winAllocGranularity != 0 {
			aligned := ceilWinG(fileLen)
			if terr := v.f.Truncate(aligned); terr != nil {
				err = classSpace(fmt.Errorf("pager: align store length %d -> %d: %w", fileLen, aligned, terr))
				break
			}
			fileLen = aligned
		}
		cover := min(fileLen, res)
		if cover == 0 {
			err = nil
			break
		}
		if err = wm.mapExtent(v.f.Fd(), 0, cover); err == nil {
			break
		}
	}
	if err != nil {
		_ = windows.VirtualFree(r1, uintptr(res), windows.MEM_RELEASE|memCoalescePlaceholder)
		_ = windows.VirtualFree(r1, 0, windows.MEM_RELEASE)
		return nil, err
	}
	v.wm = wm
	full := unsafe.Slice(addrToBytePtr(r1), res)
	return full[:maxSize:maxSize], nil
}

func (v *osVFS) Unmap(m []byte) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.readOnly {
		if v.roAddr != 0 {
			addr := v.roAddr
			v.roAddr = 0
			return windows.UnmapViewOfFile(addr)
		}
		if v.wm.base != 0 {
			base := v.wm.base
			v.wm = winMapping{}
			return windows.VirtualFree(base, 0, windows.MEM_RELEASE)
		}
		return nil
	}
	if len(m) == 0 {
		return nil
	}
	if v.wm.base == 0 {
		return nil
	}
	if err := v.wm.unmapFrom(0); err != nil {
		return err
	}
	err := windows.VirtualFree(v.wm.base, 0, windows.MEM_RELEASE)
	v.wm = winMapping{}
	// In exclusive single-process mode, trim any 64 KiB view-alignment
	// slack back to the exact logical store length once all views are
	// released so closed files carry zero alignment padding.
	if err == nil && !v.shared && v.logicalSize > 0 {
		if st, serr := v.f.Stat(); serr == nil && st.Size() > v.logicalSize {
			_ = v.f.Truncate(v.logicalSize)
		}
	}
	return err
}

// EnsureMapped extends read-only placeholder views to cover at least
// size bytes (rounded up to 64 KiB and capped at MaxSize reservation)
// when an already-grown file is observed.
func (v *osVFS) EnsureMapped(size int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.wm.base == 0 || size <= 0 {
		return nil
	}
	target := min(ceilWinG(size), v.wm.reservation)
	if target > v.wm.coverage {
		st, err := v.f.Stat()
		if err != nil {
			return err
		}
		if st.Size() < size {
			// A concurrent peer writer shrank the file underneath this probe;
			// return without re-growing so the ShrinkSeq seqlock loop retries.
			return nil
		}
		if st.Size() < target {
			if terr := v.f.Truncate(target); terr != nil {
				return classSpace(fmt.Errorf("pager: align store length %d -> %d: %w", st.Size(), target, terr))
			}
		}
		if err := v.wm.mapExtent(v.f.Fd(), v.wm.coverage, target); err != nil {
			return err
		}
	}
	if size > v.logicalSize {
		v.logicalSize = size
	}
	return nil
}

func (v *osVFS) Truncate(size int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.wm.base == 0 {
		if err := v.f.Truncate(size); err != nil {
			return err
		}
		v.logicalSize = size
		return nil
	}
	target := min(ceilWinG(size), v.wm.reservation)
	if target > v.wm.coverage {
		if err := v.f.Truncate(target); err != nil {
			return err
		}
		if err := v.wm.mapExtent(v.f.Fd(), v.wm.coverage, target); err != nil {
			return err
		}
		v.logicalSize = size
		return nil
	}
	if target == v.wm.coverage {
		v.logicalSize = size
		return nil
	}

	// Shrink: Windows refuses SetEndOfFile while any view is mapped.
	// Unmap local views, truncate, and remap [0, target); restore
	// previous coverage on any failure so live mapping reads never tear.
	prev := v.wm.coverage
	restore := func(cause error, to int64) error {
		if to > v.wm.coverage {
			if rerr := v.wm.mapExtent(v.f.Fd(), v.wm.coverage, to); rerr != nil {
				panic(fmt.Sprintf("pager: unrestorable mapping coverage to %d after shrink failure (%v): %v", to, cause, rerr))
			}
		}
		return cause
	}
	if err := v.wm.unmapFrom(0); err != nil {
		return restore(err, prev)
	}
	if err := v.f.Truncate(target); err != nil {
		if errors.Is(err, windows.ERROR_USER_MAPPED_FILE) {
			return restore(fmt.Errorf("%w: %w", errShrinkBusy, err), prev)
		}
		return restore(err, prev)
	}
	if target > 0 {
		if err := v.wm.mapExtent(v.f.Fd(), 0, target); err != nil {
			if rerr := v.wm.mapExtent(v.f.Fd(), v.wm.coverage, target); rerr != nil {
				panic(fmt.Sprintf("pager: unrestorable mapping coverage to %d after truncate (%v): %v", target, err, rerr))
			}
		}
	}
	v.logicalSize = size
	return nil
}
