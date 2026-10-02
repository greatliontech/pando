package pager

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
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
		}
	}
	p, err := Create(path, Options{poisonRecycled: true})
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || info.Size() != 0 {
		t.Fatalf("a creation wrote %v %v before its first commit", info, err)
	}
	if err := p.Commit(0); err != nil {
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
	if p.Meta().Seq != 2 {
		t.Fatalf("reopened at seq %d, want 2", p.Meta().Seq)
	}
	if err := p.Commit(0); err != nil {
		t.Fatal(err)
	}
	slots(3, 2)
}

// TestCreateRefusedLeavesNoFile: a creation the pager itself refuses
// past the create — a MaxSize below the fresh frontier — removes the
// file it made: nothing is left for a later create to be refused by.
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
	p, err = Create(path, Options{poisonRecycled: true})
	if err != nil {
		t.Fatalf("the create after the refused one: %v", err)
	}
	p.Close()
}

// TestRemoveMakesTheUnlinkDurable: the creation's undo runs the
// directory barrier after the unlink — the removal survives a crash
// as the creation's name did — so the barrier is taken twice over a
// created-then-removed file, at the creation and at the removal.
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
	if len(barriers) != 2 || barriers[0] != filepath.Dir(path) || barriers[1] != filepath.Dir(path) {
		t.Fatalf("directory barriers over a created-then-removed file: %v, want one at the creation and one at the removal", barriers)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the removed file: %v", err)
	}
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
	// An exclusive creation so refused removes nothing: the path may
	// by now name another creator's file.
	other := []byte("another creator's file")
	v, err = openOSVFS(path, true, osHooks{flock: func(fd, how int) error {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, other, 0o644); err != nil {
			t.Fatal(err)
		}
		return syscall.Flock(fd, how)
	}})
	if err == nil {
		v.Close()
		t.Fatal("a creation whose file was unlinked before its lock succeeded")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the creation's refusal = %v, want fs.ErrNotExist", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != string(other) {
		t.Fatalf("the refused creation removed another creator's file: %q %v", got, err)
	}
}
