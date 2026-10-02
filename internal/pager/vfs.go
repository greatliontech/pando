package pager

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// VFS is the pager's seam to the operating system: every externally
// effectful operation — page writes, sync barriers, growth, the mapping —
// goes through it, so a test implementation can drive crash schedules and
// inject faults (torn writes, a crash at every schedule point) without a
// bespoke simulator. The real implementation is a thin syscall shim.
type VFS interface {
	// Pwrite writes b at off. A torn write on crash may persist any
	// prefix of it.
	Pwrite(b []byte, off int64) error
	// Sync is the durability barrier (fdatasync): after it returns, all
	// prior writes survive a crash, INCLUDING the size metadata needed
	// to retrieve them — the commit ordering's recovery argument leans
	// on that (a durable meta naming a grown HighWater implies the
	// growth itself is durable). An implementation whose barrier did not
	// cover size would silently break recovery.
	Sync() error
	// Truncate grows (or shrinks) the file to size.
	Truncate(size int64) error
	// Map establishes the single read-only shared mapping of the file's
	// first maxSize bytes. Mapping beyond EOF is legal; pages past EOF
	// fault only if touched.
	Map(maxSize int64) ([]byte, error)
	// Unmap releases the mapping.
	Unmap(m []byte) error
	// Size reports the current file size.
	Size() (int64, error)
	Close() error
	// Install publishes a created file at its path once it is a store
	// — until then the path names nothing; a no-op for a file opened
	// under its path. Refuses with fs.ErrExist when the path exists.
	Install() error
	// Remove unlinks the file by its current name — a creation's undo,
	// taken while the file is still open and locked.
	Remove() error
}

// windowedVFS is the optional fresh-region write capability: making a
// range of the read-only mapping writable so a builder writes its pages
// in place instead of through slab buffers and pwrite. Soundness rides
// on the caller's discipline — a window covers only in-flight pages,
// never anything a committed meta reaches — and on WindowOpen ensuring
// backing storage exists before the first map write: a write fault on
// an unallocatable hole is SIGBUS, an unrecoverable crash in Go, where
// the slab path's pwrite would return ENOSPC as an error. A vfs that
// does not implement this (or a build that disables it) falls back to
// the slab path with identical semantics.
// (Second axis of the no-window layering documented in window.go.)
type windowedVFS interface {
	// OSPageSize is the protection granularity: a window's offset and
	// length must be multiples of it, or mprotect would round the range
	// outward over neighbouring pages that may be live.
	OSPageSize() int64
	// WindowOpen makes m[off:off+length] writable with backing storage
	// allocated. On error nothing is writable and the caller falls back.
	WindowOpen(m []byte, off, length int64) error
	// WindowClose protects the range back to read-only. Called before
	// the commit's data barrier, so nothing publishable is writable.
	WindowClose(m []byte, off, length int64) error
}

// cowVFS is the optional allocation report: a filesystem whose data
// allocation is copy-on-write (btrfs, zfs, bcachefs) reserves space
// at the write fault or its writeback, fallocate's extents
// notwithstanding, so a full disk answers a map-write window with
// SIGBUS at the fault or a failed barrier later, never the slab
// path's ErrNoSpace — the window policy's automatic refusal keys off
// it. A thin-provisioned block device is invisible here and is the
// caller's to declare.
type cowVFS interface {
	AllocationIsCopyOnWrite() bool
}

// osVFS is the production implementation over one *os.File. It speaks
// the std syscall package, not x/sys: the deterministic-simulation
// toolchain models mmap/munmap only through syscall's managed entry
// points (a raw trampoline mmap cannot be given a simulated mapping),
// and fdatasync through either — std keeps the whole surface on the
// modeled path, and the engine's dependency posture prefers it anyway.
// The linux-first posture is load-bearing here: syscall.Fdatasync is
// linux-only, so a darwin port needs a build-tagged vfs (F_FULLFSYNC).
type osVFS struct {
	f       *os.File
	name    string                              // the file's current name: a creation's temporary until Install, then path
	path    string                              // the store path
	dirSync func(dir string) error              // the directory barrier (osHooks)
	rename  func(oldpath, newpath string) error // the exclusive rename (osHooks)
	cow     bool                                // the file's filesystem allocates copy-on-write (fstatfs at open)
}

// AllocationIsCopyOnWrite reports the filesystem type's allocation
// (cowVFS), read once at open.
func (v *osVFS) AllocationIsCopyOnWrite() bool { return v.cow }

// Filesystem type magics whose data allocation is copy-on-write
// (linux/magic.h; zfs and bcachefs publish theirs).
const (
	btrfsSuperMagic    = 0x9123683E
	zfsSuperMagic      = 0x2FC12FC1
	bcachefsSuperMagic = 0xCA451A4E
)

// cowFilesystem reports whether a statfs type names a filesystem
// whose allocation is copy-on-write.
func cowFilesystem(typ uint32) bool {
	switch typ {
	case btrfsSuperMagic, zfsSuperMagic, bcachefsSuperMagic:
		return true
	}
	return false
}

// OpenOSVFS opens the real OS-backed VFS over the EXISTING file at
// path — the seam the engine uses by default, exported so upper-tier
// tests can wrap it with fault injection; a missing path is refused
// (fs.ErrNotExist), never created. CreateOSVFS is the creating twin.
// The concrete return keeps a failed open's nil a REAL nil (no
// typed-nil interface for callers to mishandle).
//
// It takes an exclusive, non-blocking flock on the store file before
// anything else touches it (REQ-core-single-open): two live pagers
// over one shadow-paged file interleave root swaps and recovery
// write-backs, so a second open — in this process or another — is
// refused with ErrLocked, and an open that cannot take the lock for
// any other reason refuses too. flock, not fcntl: its lock belongs to
// the open file description, so a refused open closing its own
// descriptor leaves the holder's lock intact (an fcntl lock is the
// process's and would drop on any close of the file), and it is the
// kind other tools observe with flock(1). The kernel releases it when
// the descriptor and the mapping are gone — Close, or process death.
func OpenOSVFS(path string) (*osVFS, error) {
	return openOSVFS(path, false, osHooks{})
}

// CreateOSVFS makes the file of a store being created at path: a
// path that exists, whatever it holds, is refused with fs.ErrExist
// before anything is written; otherwise the file is created
// exclusively under a temporary name beside the path
// (`.<name>.create-<random>`, the name's first 200 bytes) and locked
// as OpenOSVFS locks, and the exclusive rename the install needs is
// probed — a filesystem without it refuses here, wrapping
// errors.ErrUnsupported. The path itself names nothing until Install
// publishes the file there — an open racing the creation finds the
// path absent, never a file that is not yet a store — and a creation
// refused at any later step removes the temporary (REQ-core-create).
// A crash leaves at most the temporary, which no open or create is
// refused by.
func CreateOSVFS(path string) (*osVFS, error) {
	return openOSVFS(path, true, osHooks{})
}

// osHooks are the OS calls the opener makes, each replaceable by the
// package's tests — the lock refusing for a reason other than
// contention, the create, the install or the directory barrier
// answering as a full disk — without a seam the whole package
// shares; a nil hook is the OS call.
type osHooks struct {
	flock   func(fd, how int) error
	open    func(path string, excl bool) (*os.File, error)
	rename  func(oldpath, newpath string) error // exclusive: EEXIST when newpath exists
	dirSync func(dir string) error
	fstatfs func(fd int, st *syscall.Statfs_t) error
}

func (h osHooks) withDefaults() osHooks {
	if h.flock == nil {
		h.flock = syscall.Flock
	}
	if h.fstatfs == nil {
		h.fstatfs = syscall.Fstatfs
	}
	if h.open == nil {
		h.open = func(path string, excl bool) (*os.File, error) {
			if excl {
				return os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
			}
			return os.OpenFile(path, os.O_RDWR, 0)
		}
	}
	if h.rename == nil {
		h.rename = renameNoReplace
	}
	if h.dirSync == nil {
		h.dirSync = syncDir
	}
	return h
}

// renameNoReplace is the exclusive rename: renameat2 with
// RENAME_NOREPLACE, EEXIST when newpath exists — atomic, never a
// replacing rename, never a second link (x/sys/unix's entry point,
// which the simulated host models; std syscall carries no renameat2
// on every architecture).
func renameNoReplace(oldpath, newpath string) error {
	return unix.Renameat2(unix.AT_FDCWD, oldpath, unix.AT_FDCWD, newpath, unix.RENAME_NOREPLACE)
}

// syncDir is the directory barrier: the fsync that makes a name's
// creation, installation or removal durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	d.Close()
	return err
}

// tempBase is the longest prefix of the store's name a temporary
// carries: the temporary adds 25 bytes to it, and a store name may
// run to the filesystem's 255.
const tempBase = 200

// tempStem is the temporary's name without its random suffix:
// hidden, beside the path, carrying the store's name (its first
// tempBase bytes).
func tempStem(path string) (dir, stem string) {
	dir, base := filepath.Split(path)
	if len(base) > tempBase {
		base = base[:tempBase]
	}
	return dir, "." + base + ".create-"
}

// tempName is the name a creation builds its file under: the stem
// and a random suffix, so concurrent creations of one path never
// share it.
func tempName(path string) (string, error) {
	var r [8]byte
	if _, err := rand.Read(r[:]); err != nil {
		return "", fmt.Errorf("pager: temporary name: %w", err)
	}
	dir, stem := tempStem(path)
	return filepath.Join(dir, stem+hex.EncodeToString(r[:])), nil
}

// TempGlob is the pattern every temporary of a creation of path
// matches — the tests' and an operator's handle on what a crash may
// leave beside the path.
func TempGlob(path string) string {
	dir, stem := tempStem(path)
	return filepath.Join(dir, stem+"*")
}

// unsupportedRename reports a rename refusal that says the exclusive
// form is unavailable — the syscall missing, or the filesystem
// refusing its flag — as opposed to a refusal of this rename.
func unsupportedRename(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP)
}

// openOSVFS is OpenOSVFS (create false) and CreateOSVFS (create true)
// over the OS hooks it takes. The disk's refusal at the create — the
// name — at the install or at the directory barrier that makes the
// name durable is the creation's edge (REQ-reclaim-space-edges),
// named here before any pager exists to name it.
func openOSVFS(path string, create bool, hooks osHooks) (*osVFS, error) {
	h := hooks.withDefaults()
	name := path
	if create {
		// Refused before anything is written: the install's exclusive
		// rename is the decision, this the early answer for a path
		// that already exists.
		if _, err := os.Lstat(path); err == nil {
			return nil, fmt.Errorf("pager: store file %s: %w", path, fs.ErrExist)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("pager: stat store path: %w", err)
		}
	}
	var f *os.File
	for attempt := 0; ; attempt++ {
		if create {
			var err error
			if name, err = tempName(path); err != nil {
				return nil, err
			}
		}
		var err error
		if f, err = h.open(name, create); err == nil {
			break
		}
		if create && errors.Is(err, fs.ErrExist) && attempt < 4 {
			continue // a random suffix collided with a live creation's
		}
		return nil, classSpace(err)
	}
	v := &osVFS{f: f, name: name, path: path, dirSync: h.dirSync, rename: h.rename}
	// A creation refused past the create removes what it made: the
	// temporary is this call's alone, and a leftover is space nothing
	// reclaims (REQ-core-create). Unlinked before the descriptor
	// closes.
	fail := func(err error) (*osVFS, error) {
		if create {
			if rerr := v.Remove(); rerr != nil {
				err = errors.Join(err, fmt.Errorf("pager: removing the refused creation: %w", rerr))
			}
		}
		f.Close()
		return nil, err
	}
	if err := h.flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fail(ErrLocked)
		}
		return fail(fmt.Errorf("pager: lock store file: %w", err))
	}
	// The lock holds an inode, not a name: an open that reached the
	// file before its removal unlinked it would lock the orphan once
	// the remover let go, and recover whatever its page cache still
	// holds into a store no path names. A name that is gone by the
	// time the lock is held refuses as absent — and never removes:
	// the path may by now name another file, held and checked by its
	// own opener. (An NFS client silly-renames an open file instead
	// of unlinking it, so the check is a local filesystem's; flock
	// over NFS is outside the exclusion anyway.)
	var st syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &st); err != nil {
		return fail(fmt.Errorf("pager: stat store file: %w", err))
	}
	if st.Nlink == 0 {
		f.Close()
		return nil, fmt.Errorf("pager: store file %s: %w", path, fs.ErrNotExist)
	}
	if create {
		// The install's exclusive rename, probed now — the temporary
		// renamed once onto another temporary name — so a filesystem
		// without it refuses the creation before the caller's
		// initializer runs, typed as unsupported, never a replacing
		// rename later.
		for attempt := 0; ; attempt++ {
			probe, err := tempName(path)
			if err != nil {
				return fail(err)
			}
			err = h.rename(v.name, probe)
			if err == nil {
				v.name = probe
				break
			}
			if errors.Is(err, syscall.EEXIST) && attempt < 4 {
				continue // the probe's suffix collided with a live creation's
			}
			if unsupportedRename(err) {
				return fail(fmt.Errorf("pager: create store file %s: the filesystem offers no exclusive rename (%v): %w", path, err, errors.ErrUnsupported))
			}
			return fail(classSpace(fmt.Errorf("pager: create store file %s: %w", path, err)))
		}
	} else {
		// Directory barrier: the data barriers make the file's BYTES
		// durable, but a file's NAME lives in the parent directory —
		// without fsyncing it, a crash after any number of synced
		// commits can lose the whole database (found by the
		// simulation tier's first crash schedule). At every open: a
		// store put in place by a copy (REQ-core-offline-copy) has a
		// name nothing of the engine's made durable. A creation's
		// barrier is the install's. One syscall per open.
		if err := h.dirSync(filepath.Dir(path)); err != nil {
			return fail(classSpace(fmt.Errorf("pager: directory barrier: %w", err)))
		}
	}
	if vfsWindowsEnabled {
		// The allocation report the window policy keys off; a vfs
		// that cannot read it reports nothing (the window path then
		// stands, as it does on every other filesystem).
		var st syscall.Statfs_t
		if err := h.fstatfs(int(f.Fd()), &st); err == nil {
			// The type's low 32 bits: the field is a signed long on
			// some architectures, and a magic with its high bit set
			// would sign-extend out of the table.
			v.cow = cowFilesystem(uint32(st.Type))
		}
	}
	return v, nil
}

func (v *osVFS) Pwrite(b []byte, off int64) error {
	_, err := v.f.WriteAt(b, off)
	return err
}

func (v *osVFS) Sync() error {
	return syscall.Fdatasync(int(v.f.Fd()))
}

func (v *osVFS) Truncate(size int64) error { return v.f.Truncate(size) }

func (v *osVFS) Map(maxSize int64) ([]byte, error) {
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
// opens the write window over the shared mapping. Both syscalls are
// linux-first like Fdatasync above.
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

func (v *osVFS) Size() (int64, error) {
	st, err := v.f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (v *osVFS) Close() error { return v.f.Close() }

// Install publishes a created file at its path: an exclusive rename
// of the temporary onto the path — EEXIST when the path exists by
// now (fs.ErrExist: a concurrent creation won), never a replacing
// rename, a filesystem without the exclusive form refused typed —
// then the directory barrier that makes the name durable. The file
// must already be a store: the path names it from the rename on. A
// no-op for a file opened under its path.
func (v *osVFS) Install() error {
	if v.name == v.path {
		return nil
	}
	if err := v.rename(v.name, v.path); err != nil {
		switch {
		case errors.Is(err, syscall.EEXIST):
			return fmt.Errorf("pager: store file %s: %w", v.path, fs.ErrExist)
		case unsupportedRename(err):
			return fmt.Errorf("pager: install store file %s: the filesystem offers no exclusive rename (%v): %w", v.path, err, errors.ErrUnsupported)
		}
		return classSpace(fmt.Errorf("pager: install store file %s: %w", v.path, err))
	}
	v.name = v.path
	if err := v.dirSync(filepath.Dir(v.path)); err != nil {
		return classSpace(fmt.Errorf("pager: directory barrier: %w", err))
	}
	return nil
}

// Remove unlinks the file under its current name — a creation's
// temporary, or the path once installed — and makes the removal
// durable with the directory barrier: a creation undone is undone
// past a crash too, not a temporary left as space nothing reclaims.
func (v *osVFS) Remove() error {
	if err := os.Remove(v.name); err != nil {
		return err
	}
	if err := v.dirSync(filepath.Dir(v.name)); err != nil {
		// The file is gone, its removal not yet durable: said so,
		// and classed as the creation's barrier is.
		return classSpace(fmt.Errorf("pager: the removal's directory barrier: %w", err))
	}
	return nil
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
