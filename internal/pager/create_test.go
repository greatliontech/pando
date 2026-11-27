package pager

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/greatliontech/pando/internal/file"
)

// TestCreatedStoreAlternatesFromSlotA: a creation writes no slot; the
// first commit writes slot A, the second slot B, and a reopen derives
// the same alternation — the third commit lands in slot A again
// (REQ-format-file-head).
func TestCreatedStoreAlternatesFromSlotA(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	var storeID [file.StoreIDSize]byte
	slots := func(want ...uint64) {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for i, w := range want {
			var m file.Meta
			var ok bool
			if off := i * file.SlotBOffset; off+file.SlotSize <= len(raw) {
				m, ok = file.DecodeMeta(raw[off : off+file.SlotSize])
			}
			if w == 0 && ok {
				t.Fatalf("slot %d holds seq %d, want no valid meta", i, m.Seq)
			}
			if w != 0 && (!ok || m.Seq != w) {
				t.Fatalf("slot %d valid=%v seq %d, want seq %d", i, ok, m.Seq, w)
			}
			if w != 0 && m.StoreID != storeID {
				t.Fatalf("slot %d StoreID %x, want %x", i, m.StoreID, storeID)
			}
		}
	}
	p, err := Create(path, Options{poisonRecycled: true})
	if err != nil {
		t.Fatal(err)
	}
	storeID = p.Meta().StoreID
	if storeID == ([file.StoreIDSize]byte{}) {
		t.Fatal("Create minted all-zero StoreID")
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the path names something before the install: %v", err)
	}
	if err := p.Commit(0); err != nil {
		t.Fatal(err)
	}
	if err := p.Install(); err != nil {
		t.Fatal(err)
	}
	slots(1, 0)
	if err := p.Commit(0); err != nil {
		t.Fatal(err)
	}
	slots(1, 2)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p, err = Open(path, Options{poisonRecycled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if p.Meta().Seq != 2 || p.Meta().StoreID != storeID {
		t.Fatalf("reopened at seq=%d storeID=%x, want 2/%x", p.Meta().Seq, p.Meta().StoreID, storeID)
	}
	if err := p.Commit(0); err != nil {
		t.Fatal(err)
	}
	slots(3, 2)

	path2 := filepath.Join(t.TempDir(), "db2")
	p2, err := Create(path2, Options{poisonRecycled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	if p2.Meta().StoreID == ([file.StoreIDSize]byte{}) || p2.Meta().StoreID == storeID {
		t.Fatalf("second Create StoreID %x collided with %x", p2.Meta().StoreID, storeID)
	}
}

// noTemporaries fails when a creation's temporary is left beside path.
func noTemporaries(t *testing.T, path string) {
	t.Helper()
	left, _ := filepath.Glob(TempGlob(path))
	if len(left) != 0 {
		t.Fatalf("a creation left its temporary: %v", left)
	}
}

// TestCreateRefusedLeavesNoFile: a creation the pager itself refuses
// past the create — a MaxSize below the fresh frontier — removes the
// file it made: nothing is left at the path or beside it.
func TestCreateRefusedLeavesNoFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	p, err := Create(path, Options{poisonRecycled: true, MaxSize: 4096})
	if err == nil {
		p.Close()
		t.Fatal("a create with a MaxSize below the meta region succeeded")
	}
	if !errors.Is(err, ErrMaxSize) {
		t.Fatalf("the refusal = %v, want ErrMaxSize", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused creation left %v", err)
	}
	noTemporaries(t, path)
	p, err = Create(path, Options{poisonRecycled: true})
	if err != nil {
		t.Fatalf("the create after the refused one: %v", err)
	}
	p.Close()
}

// TestInstallMakesTheNameDurable: a creation's file lives under its
// temporary until Install renames it onto the path and runs the
// directory barrier — one barrier, at the install, none at the
// temporary's creation — and the file is then at the path, the
// temporary gone; a second Install is a no-op.
func TestInstallMakesTheNameDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	var barriers []string
	v, err := openOSVFS(path, true, osHooks{dirSync: func(dir string) error {
		barriers = append(barriers, dir)
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the path names something before the install: %v", err)
	}
	if v.name == path || filepath.Dir(v.name) != filepath.Dir(path) {
		t.Fatalf("the temporary %q is not beside the path", v.name)
	}
	if len(barriers) != 0 {
		t.Fatalf("barriers before the install: %v", barriers)
	}
	if err := v.Install(); err != nil {
		t.Fatal(err)
	}
	if len(barriers) != 1 || barriers[0] != filepath.Dir(path) {
		t.Fatalf("barriers at the install: %v, want one over the directory", barriers)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the installed file: %v", err)
	}
	noTemporaries(t, path)
	if err := v.Install(); err != nil || len(barriers) != 1 {
		t.Fatalf("a second install: %v, barriers %v", err, barriers)
	}
}

// TestInstallRefusesAnOccupiedPath: a path taken between the creation
// and its install — a concurrent creation that won — refuses the
// install with fs.ErrExist and leaves the occupant untouched; a
// filesystem without the exclusive rename refuses typed, never a
// replacing rename.
func TestInstallRefusesAnOccupiedPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	v, err := openOSVFS(path, true, osHooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	occupant := []byte("the winner's store")
	if err := os.WriteFile(path, occupant, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := v.Install(); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("an install onto an occupied path = %v, want fs.ErrExist", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != string(occupant) {
		t.Fatalf("the occupant after the refused install: %q %v", got, err)
	}
	if err := v.Remove(); err != nil {
		t.Fatal(err)
	}
	noTemporaries(t, path)
}

// TestCreateRefusesAFilesystemWithoutTheExclusiveRename: the install's
// rename is probed at the creation, so a filesystem without the
// exclusive form — the flag refused, or the syscall missing — refuses
// the creation before anything else runs, wrapping
// errors.ErrUnsupported (not a space edge, not fs.ErrExist), with
// nothing at the path and no temporary left; a refusal of the probe
// for another reason is that reason's.
func TestCreateRefusesAFilesystemWithoutTheExclusiveRename(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.EINVAL, syscall.ENOSYS, syscall.EOPNOTSUPP} {
		t.Run(errno.Error(), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			v, err := openOSVFS(path, true, osHooks{rename: func(string, string) error { return errno }})
			if err == nil {
				v.Remove()
				v.Close()
				t.Fatal("a creation without the exclusive rename succeeded")
			}
			if !errors.Is(err, errors.ErrUnsupported) || errors.Is(err, fs.ErrExist) || errors.Is(err, ErrNoSpace) {
				t.Fatalf("the refusal = %v, want errors.ErrUnsupported alone", err)
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("a refused creation put something at the path: %v", err)
			}
			noTemporaries(t, path)
		})
	}
}

// TestTemporaryNameRetriesACollision: a temporary whose random
// suffix collides with a live creation's — at the create, or at the
// probe rename — is tried again under another name, never refused as
// an existing path.
func TestTemporaryNameRetriesACollision(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	var names, probes []string
	v, err := openOSVFS(path, true, osHooks{
		open: func(name string, excl bool) (*os.File, error) {
			names = append(names, name)
			if len(names) == 1 {
				return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EEXIST}
			}
			return os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		},
		rename: func(o, n string) error {
			probes = append(probes, n)
			if len(probes) == 1 {
				return syscall.EEXIST
			}
			return renameNoReplace(o, n)
		},
	})
	if err != nil {
		t.Fatalf("a creation whose temporary names collided: %v", err)
	}
	defer v.Close()
	defer v.Remove()
	if len(names) != 2 || names[0] == names[1] || len(probes) != 2 || probes[0] == probes[1] {
		t.Fatalf("names tried: %v, probes %v; want two distinct of each", names, probes)
	}
	for _, n := range append(names, probes...) {
		if ok, _ := filepath.Match(TempGlob(path), n); !ok {
			t.Fatalf("temporary %q does not match the contract's pattern %q", n, TempGlob(path))
		}
	}
	if v.name != probes[1] {
		t.Fatalf("the file's name %q, want the probe that succeeded %q", v.name, probes[1])
	}
}

// TestCreateFitsALongStoreName: a store name near the filesystem's
// limit creates — the temporary carries only the name's first 200
// bytes — and installs at the full name.
func TestCreateFitsALongStoreName(t *testing.T) {
	path := filepath.Join(t.TempDir(), strings.Repeat("n", 250))
	p, err := Create(path, Options{poisonRecycled: true})
	if err != nil {
		t.Fatalf("a creation under a 250-byte name: %v", err)
	}
	defer p.Close()
	if err := p.Commit(0); err != nil {
		t.Fatal(err)
	}
	if err := p.Install(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the installed store: %v", err)
	}
	noTemporaries(t, path)
}

// TestRemoveMakesTheUnlinkDurable: the creation's undo runs the
// directory barrier after the unlink — the removal survives a crash
// — so one barrier is taken over a created-then-removed temporary,
// and none remains.
func TestRemoveMakesTheUnlinkDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	var barriers []string
	v, err := openOSVFS(path, true, osHooks{dirSync: func(dir string) error {
		barriers = append(barriers, dir)
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Remove(); err != nil {
		t.Fatal(err)
	}
	v.Close()
	if len(barriers) != 1 || barriers[0] != filepath.Dir(path) {
		t.Fatalf("directory barriers over a created-then-removed temporary: %v, want one at the removal", barriers)
	}
	noTemporaries(t, path)
}

// TestOpenRefusesAFileUnlinkedBeforeItsLock: the lock holds an inode,
// not a name — an open that reached the file before a creation's
// undo unlinked it must not serve the orphan: a file with no name by
// the time the lock is held is refused as absent, its descriptor
// closed (REQ-core-create, REQ-core-single-open).
func TestOpenRefusesAFileUnlinkedBeforeItsLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	if err := os.WriteFile(path, make([]byte, 8192), 0o644); err != nil {
		t.Fatal(err)
	}
	v, err := openOSVFS(path, false, osHooks{flock: func(fd, how int) error {
		// The undo lands between this open's open(2) and its lock.
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		return syscall.Flock(fd, how)
	}})
	if err == nil {
		v.Close()
		t.Fatal("an open over a file unlinked before its lock succeeded")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the refusal = %v, want fs.ErrNotExist", err)
	}
	// A creation so refused removes nothing: by the time the lock is
	// held its temporary may name another file.
	other := []byte("another file")
	var tmp string
	v, err = openOSVFS(path, true, osHooks{
		open: func(name string, excl bool) (*os.File, error) {
			tmp = name
			return os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		},
		flock: func(fd, how int) error {
			if err := os.Remove(tmp); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(tmp, other, 0o644); err != nil {
				t.Fatal(err)
			}
			return syscall.Flock(fd, how)
		},
	})
	if err == nil {
		v.Close()
		t.Fatal("a creation whose file was unlinked before its lock succeeded")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the creation's refusal = %v, want fs.ErrNotExist", err)
	}
	if got, err := os.ReadFile(tmp); err != nil || string(got) != string(other) {
		t.Fatalf("the refused creation removed another file: %q %v", got, err)
	}
}

// TestCreateInstalledLeavesUnadoptedInjectedVFSUntouched verifies that when
// CreateInstalled refuses to adopt a caller-supplied VFS (e.g. non-empty file
// or invalid MaxSize), it neither unlinks nor closes the caller's handle.
func TestCreateInstalledLeavesUnadoptedInjectedVFSUntouched(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	v, err := CreateOSVFS(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = v.Remove()
		_ = v.Close()
	}()
	// Seed 4 KiB into v so open(..., fresh=true) refuses "create over a 4096-byte file".
	if err := v.Truncate(UnitSize); err != nil {
		t.Fatal(err)
	}
	err = CreateInstalled(path, Options{VFS: v}, func(*Pager, func(func() error)) error {
		t.Fatal("build must not run when open refuses")
		return nil
	})
	if err == nil {
		t.Fatal("CreateInstalled over non-empty injected VFS succeeded")
	}
	// Caller's handle must remain open and still present under its temp name.
	sz, serr := v.Size()
	if serr != nil || sz != UnitSize {
		t.Fatalf("caller VFS after refused CreateInstalled: size=%d err=%v, want %d nil", sz, serr, UnitSize)
	}
	matches, _ := filepath.Glob(TempGlob(path))
	if len(matches) != 1 {
		t.Fatalf("temp files = %v, want caller's temporary intact", matches)
	}
}
