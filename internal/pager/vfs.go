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
	// Sync is the durability barrier: after it returns, all prior writes
	// survive a crash, INCLUDING the size metadata needed to retrieve
	// them — the commit ordering's recovery argument leans on that (a
	// durable meta naming a grown HighWater implies the growth itself is
	// durable). An implementation whose barrier did not cover size would
	// silently break recovery.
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
// allocation is copy-on-write (btrfs, zfs, bcachefs, apfs) reserves space
// at the write fault or its writeback, fallocate's extents
// notwithstanding, so a full disk answers a map-write window with
// SIGBUS at the fault or a failed barrier later, never the slab
// path's ErrNoSpace — the window policy's automatic refusal keys off
// it. A thin-provisioned block device is invisible here and is the
// caller's to declare.
type cowVFS interface {
	AllocationIsCopyOnWrite() bool
}

// preadVFS is the optional mapping-free positional read capability used
// during recovery before Map runs, avoiding temporary head mappings (and
// avoiding Windows 64 KiB view-alignment truncation before store headers,
// keys, and MaxSize bounds have been validated).
type preadVFS interface {
	Pread(b []byte, off int64) (int, error)
}

// sparseVFS is the optional sparse-file capability invoked by WriteImage
// (Snapshot.CloneTo) ahead of sizing the destination image so unreached
// units remain unallocated holes on filesystems that default to dense
// zero-filling (such as NTFS and ReFS).
type sparseVFS interface {
	SetSparse() error
}

// mappedGrowthVFS is the optional placeholder view-extension capability
// used on Windows when a cross-process handle observes a store file grown
// by a peer writer.
type mappedGrowthVFS interface {
	EnsureMapped(size int64) error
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

// osOpenOptions configures openOSVFSOpts across exclusive/shared/read-only
// locking and platform barrier options.
type osOpenOptions struct {
	create      bool
	shared      bool
	readOnly    bool
	noFullFsync bool
}

// OpenOSVFS opens the real OS-backed VFS over the EXISTING file at
// path — the seam the engine uses by default, exported so upper-tier
// tests can wrap it with fault injection; a missing path is refused
// (fs.ErrNotExist), never created. CreateOSVFS is the creating twin.
// The concrete return keeps a failed open's nil a REAL nil (no
// typed-nil interface for callers to mishandle).
//
// It takes an exclusive, non-blocking OS lock on the store file before
// anything else touches it (REQ-core-single-open): two live pagers
// over one shadow-paged file interleave root swaps and recovery
// write-backs, so a second open — in this process or another — is
// refused with ErrLocked, and an open that cannot take the lock for
// any other reason refuses too. Close explicitly releases the advisory
// lock before closing the descriptor so a concurrent fork/clone child
// transiently inheriting the open file description prior to execve
// cannot keep the lock pinned past Close; the kernel also releases it
// on process death.
func OpenOSVFS(path string) (*osVFS, error) {
	return openOSVFSOpts(path, osOpenOptions{}, osHooks{})
}

// OpenReadOnlyOSVFS opens the real OS-backed VFS over the existing store
// file at path in read-only mode (O_RDONLY / GENERIC_READ) under a shared,
// non-blocking OS advisory lock, refusing with ErrLocked if an exclusive
// writer or cross-process coordinator holds the store, without creating
// sidecars or executing any write, truncate, or sync syscalls.
func OpenReadOnlyOSVFS(path string) (*osVFS, error) {
	return openOSVFSOpts(path, osOpenOptions{shared: true, readOnly: true}, osHooks{})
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
	return openOSVFSOpts(path, osOpenOptions{create: true}, osHooks{})
}

// osHooks are the OS calls the opener makes, each replaceable by the
// package's tests — the lock refusing for a reason other than
// contention, the create, the install or the directory barrier
// answering as a full disk — without a seam the whole package
// shares; a nil hook is the OS call.
type osHooks struct {
	lock    func(f *os.File, exclusive bool) error
	open    func(path string, excl bool) (*os.File, error)
	rename  func(oldpath, newpath string) error // exclusive: fs.ErrExist / EEXIST when newpath exists
	dirSync func(dir string) error
	statfs  func(f *os.File) (uint32, error)
}

func (h osHooks) withDefaults(noFullFsync bool) (osHooks, bool) {
	customDirSync := h.dirSync != nil
	if h.lock == nil {
		h.lock = lockStoreFile
	}
	if h.statfs == nil {
		h.statfs = statfsType
	}
	if h.open == nil {
		h.open = openStoreFile
	}
	if h.rename == nil {
		h.rename = renameNoReplace
	}
	if h.dirSync == nil {
		h.dirSync = func(dir string) error {
			return syncDir(dir, noFullFsync)
		}
	}
	return h, customDirSync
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
	return errors.Is(err, syscall.EINVAL) ||
		errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.ENOTSUP) ||
		errors.Is(err, syscall.EOPNOTSUPP) ||
		isPlatformUnsupportedRename(err)
}

func isAlreadyExists(err error) bool {
	return errors.Is(err, fs.ErrExist) || errors.Is(err, syscall.EEXIST) || isPlatformAlreadyExists(err)
}

// openOSVFSOpts is OpenOSVFS (opts.create false) and CreateOSVFS
// (opts.create true) over the OS hooks it takes. The disk's refusal at
// the create — the name — at the install or at the directory barrier
// that makes the name durable is the creation's edge
// (REQ-reclaim-space-edges), named here before any pager exists to
// name it.
func openOSVFSOpts(path string, opts osOpenOptions, hooks osHooks) (*osVFS, error) {
	customOpen := hooks.open != nil
	if opts.readOnly {
		opts.shared = true
	}
	h, customDirSync := hooks.withDefaults(opts.noFullFsync)
	name := path
	if opts.create {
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
		if opts.create {
			var err error
			if name, err = tempName(path); err != nil {
				return nil, err
			}
		}
		var err error
		if opts.readOnly && !customOpen {
			f, err = openStoreFileReadOnly(name)
		} else {
			f, err = h.open(name, opts.create)
		}
		if err == nil {
			break
		}
		if opts.create && isAlreadyExists(err) && attempt < 4 {
			continue // a random suffix collided with a live creation's
		}
		return nil, classSpace(err)
	}
	v := newOSVFS(f, name, path, opts, h, customDirSync)
	// A creation refused past the create removes what it made: the
	// temporary is this call's alone, and a leftover is space nothing
	// reclaims (REQ-core-create). Unlinked before the lock releases
	// and the descriptor closes.
	fail := func(err error) (*osVFS, error) {
		if opts.create {
			undoCreate(v, v.Close, &err)
			return nil, err
		}
		_ = v.Close()
		return nil, err
	}
	if err := h.lock(f, !opts.shared); err != nil {
		if isLockContended(err) {
			return fail(ErrLocked)
		}
		return fail(fmt.Errorf("pager: lock store file: %w", err))
	}
	v.locked.Store(true)
	// The lock holds an inode, not a name: an open that reached the
	// file before its removal unlinked it would lock the orphan once
	// the remover let go, and recover whatever its page cache still
	// holds into a store no path names. A name that is gone by the
	// time the lock is held refuses as absent — and never removes:
	// the path may by now name another file, held and checked by its
	// own opener.
	unlinked, err := fileUnlinked(f, name)
	if err != nil {
		return fail(fmt.Errorf("pager: stat store file: %w", err))
	}
	if unlinked {
		_ = v.Close()
		return nil, fmt.Errorf("pager: store file %s: %w", path, fs.ErrNotExist)
	}
	if opts.readOnly {
		if active, cerr := hasLiveCoordinator(path); cerr != nil {
			return fail(fmt.Errorf("pager: probe coordinator lock: %w", cerr))
		} else if active {
			return fail(ErrLocked)
		}
	} else if opts.create {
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
			if isAlreadyExists(err) && attempt < 4 {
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
		// without syncing it, a crash after any number of synced
		// commits can lose the whole database (found by the
		// simulation tier's first crash schedule). At every open: a
		// store put in place by a copy (REQ-core-offline-copy) has a
		// name nothing of the engine's made durable. A creation's
		// barrier is the install's. One syscall per open.
		if err := v.syncParentEntry(); err != nil {
			return fail(classSpace(fmt.Errorf("pager: directory barrier: %w", err)))
		}
	}
	// The allocation report the window policy keys off; a vfs that
	// cannot read it reports nothing (the window path then stands, as
	// it does on every other filesystem).
	if typ, err := h.statfs(f); err == nil {
		v.cow = cowFilesystem(typ)
	}
	return v, nil
}

func (v *osVFS) Pread(b []byte, off int64) (int, error) {
	return v.f.ReadAt(b, off)
}

func (v *osVFS) Pwrite(b []byte, off int64) error {
	_, err := v.f.WriteAt(b, off)
	return err
}

func (v *osVFS) Close() error {
	// Explicitly release this open file description's advisory lock before
	// closing the descriptor. Relying on close(2) leaves an OFD flock held
	// until every duplicated descriptor closes — including transient copies
	// held by a concurrent fork/clone child between clone and execve — which
	// breaks Pager.Close's invariant that the store lock drops before the
	// coordinator liveness lock releases and causes immediate post-Close
	// opens to fail with ErrLocked.
	if v.locked.Swap(false) {
		_ = v.unlockStoreFile()
	}
	return v.f.Close()
}

// Install publishes a created file at its path: an exclusive rename
// of the temporary onto the path — fs.ErrExist when the path exists by
// now (a concurrent creation won), never a replacing rename, a
// filesystem without the exclusive form refused typed — then the
// directory barrier that makes the name durable. The file must already
// be a store: the path names it from the rename on. A no-op for a file
// opened under its path.
func (v *osVFS) Install() error {
	if v.name == v.path {
		return nil
	}
	if err := v.renameToPath(); err != nil {
		return err
	}
	return v.syncInstalledDir()
}

func (v *osVFS) renameToPath() error {
	if v.name == v.path {
		return nil
	}
	if err := v.rename(v.name, v.path); err != nil {
		switch {
		case isAlreadyExists(err):
			return fmt.Errorf("pager: store file %s: %w", v.path, fs.ErrExist)
		case unsupportedRename(err):
			return fmt.Errorf("pager: install store file %s: the filesystem offers no exclusive rename (%v): %w", v.path, err, errors.ErrUnsupported)
		}
		return classSpace(fmt.Errorf("pager: install store file %s: %w", v.path, err))
	}
	v.name = v.path
	return nil
}

func (v *osVFS) syncInstalledDir() error {
	if err := v.syncParentEntry(); err != nil {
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
