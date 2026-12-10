package pager

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// TestOpenRefusesWhenTheLockCannotBeTaken: an open that cannot take the
// store lock for a reason other than contention refuses — with a wrapped
// error that is not ErrLocked — and closes the file it opened; a
// creation so refused removes the file it made, so the path creates
// again (REQ-core-single-open, REQ-core-create).
func TestOpenRefusesWhenTheLockCannotBeTaken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	var fd uintptr
	var info os.FileInfo
	v, err := openOSVFS(path, true, osHooks{lock: func(f *os.File, _ bool) error {
		fd = f.Fd()
		var serr error
		if info, serr = f.Stat(); serr != nil {
			t.Fatal(serr)
		}
		return syscall.ENOLCK
	}})
	if err == nil {
		v.Close()
		t.Fatal("an open that could not take the lock succeeded")
	}
	if errors.Is(err, ErrLocked) || !errors.Is(err, syscall.ENOLCK) {
		t.Fatalf("refusal %v: want the lock failure wrapped, not ErrLocked", err)
	}
	assertClosedFD(t, fd, info)
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused creation left %v", err)
	}
	noTemporaries(t, path)
	v, err = CreateOSVFS(path)
	if err != nil {
		t.Fatalf("create after the refused one: %v", err)
	}
	v.Remove()
	v.Close()
}

func createLockTestStore(t *testing.T, path string) {
	t.Helper()
	var created *Pager
	if err := CreateInstalled(path, Options{MaxSize: 1 << 20, Checksums: true}, func(p *Pager, _ func(func() error)) error {
		created = p
		id, _ := p.AllocFrames(1, 1)
		return p.Commit(id)
	}); err != nil {
		t.Fatalf("seed CreateInstalled %s: %v", path, err)
	}
	if err := created.Close(); err != nil {
		t.Fatalf("seed Close %s: %v", path, err)
	}
}

func assertProbeExclusiveLockFree(t *testing.T, probe *os.File) {
	t.Helper()
	if err := lockStoreFile(probe, true); err != nil {
		t.Fatalf("probe exclusive lock remained held: %v", err)
	}
	if err := (&osVFS{f: probe}).unlockStoreFile(); err != nil {
		t.Fatalf("probe unlock: %v", err)
	}
}

// TestOSVFSCloseExplicitlyReleasesLockWithDupHandle verifies that osVFS.Close
// (and every openOSVFSOpts error/rollback path after acquiring the store lock)
// explicitly unlocks the store handle before closing it, so a duplicated
// descriptor/handle referencing the same open file description (such as a
// concurrent fork/clone child between clone and execve) cannot keep the store
// locked past Close (REQ-core-single-open, REQ-core-cross-process).
func TestOSVFSCloseExplicitlyReleasesLockWithDupHandle(t *testing.T) {
	modes := []struct {
		name      string
		openOpts  osOpenOptions
		downgrade bool
	}{
		{name: "exclusive", openOpts: osOpenOptions{}},
		{name: "shared", openOpts: osOpenOptions{shared: true}},
		{name: "downgraded", openOpts: osOpenOptions{}, downgrade: true},
		{name: "readonly", openOpts: osOpenOptions{shared: true, readOnly: true}},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.pando")
			createLockTestStore(t, path)

			v, err := openOSVFSOpts(path, tc.openOpts, osHooks{})
			if err != nil {
				t.Fatalf("open %s: %v", tc.name, err)
			}
			if tc.downgrade {
				if err := v.downgradeToSharedLock(); err != nil {
					_ = v.Close()
					t.Fatalf("downgradeToSharedLock: %v", err)
				}
				// Verify downgrade actually reached shared mode (admitting a peer shared open).
				peer, err := openOSVFSOpts(path, osOpenOptions{shared: true}, osHooks{})
				if err != nil {
					_ = v.Close()
					t.Fatalf("shared peer open after downgradeToSharedLock: %v", err)
				}
				if err := peer.Close(); err != nil {
					_ = v.Close()
					t.Fatalf("close shared peer: %v", err)
				}
			}
			dup := dupHeldHandle(t, v.f)

			// Negative control: while v is open, an incompatible exclusive open refuses with ErrLocked.
			if blocked, err := OpenOSVFS(path); !errors.Is(err, ErrLocked) {
				if blocked != nil {
					_ = blocked.Close()
				}
				_ = v.Close()
				t.Fatalf("negative control: exclusive open while %s held = %v, want ErrLocked", tc.name, err)
			}

			if err := v.Close(); err != nil {
				t.Fatalf("close %s: %v", tc.name, err)
			}

			// Positive control: even though dup still references v's open file description,
			// Close must have unlocked it so an immediate exclusive open succeeds.
			v2, err := OpenOSVFS(path)
			if err != nil {
				t.Fatalf("exclusive open after %s Close with dup=%d still open: %v", tc.name, dup, err)
			}
			defer v2.Close()

			// Double-Close on v must fail cleanly without disturbing v2's distinct handle lock.
			if err := v.Close(); err == nil {
				t.Fatalf("second Close on %s unexpectedly returned nil", tc.name)
			}
			if blocked, err := OpenOSVFS(path); !errors.Is(err, ErrLocked) {
				if blocked != nil {
					_ = blocked.Close()
				}
				t.Fatalf("exclusive open while v2 held after v double-Close = %v, want ErrLocked", err)
			}
		})
	}

	t.Run("open-error-rollback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db.pando")
		createLockTestStore(t, path)

		var dup uintptr
		var dupCreated bool
		v, err := openOSVFSOpts(path, osOpenOptions{}, osHooks{
			lock: func(f *os.File, exclusive bool) error {
				if lerr := lockStoreFile(f, exclusive); lerr != nil {
					return lerr
				}
				dup = dupHeldHandle(t, f)
				dupCreated = true
				return nil
			},
			dirSync: func(string) error { return syscall.EIO },
		})
		if err == nil || !errors.Is(err, syscall.EIO) {
			if v != nil {
				_ = v.Close()
			}
			t.Fatalf("open with failing dirSync = %v, want EIO", err)
		}
		if !dupCreated {
			t.Fatal("lock hook did not acquire lock and duplicate handle")
		}
		v2, err := OpenOSVFS(path)
		if err != nil {
			t.Fatalf("exclusive open after failed open rollback with dup=%d still open: %v", dup, err)
		}
		_ = v2.Close()
	})

	t.Run("create-error-rollback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db.pando")
		var tmpPath string
		var probe *os.File
		var dupCreated bool
		v, err := openOSVFSOpts(path, osOpenOptions{create: true}, osHooks{
			open: func(name string, excl bool) (*os.File, error) {
				tmpPath = name
				return openStoreFile(name, excl)
			},
			lock: func(f *os.File, exclusive bool) error {
				if lerr := lockStoreFile(f, exclusive); lerr != nil {
					return lerr
				}
				var perr error
				probe, perr = openStoreFile(tmpPath, false)
				if perr != nil {
					t.Fatalf("open probe on temp file: %v", perr)
				}
				t.Cleanup(func() { _ = probe.Close() })
				_ = dupHeldHandle(t, f)
				dupCreated = true
				return nil
			},
			rename: func(string, string) error { return syscall.EIO },
		})
		if err == nil || !errors.Is(err, syscall.EIO) {
			if v != nil {
				_ = v.Close()
			}
			t.Fatalf("create with failing rename probe = %v, want EIO", err)
		}
		if !dupCreated || probe == nil {
			t.Fatal("lock hook did not acquire lock and duplicate handle")
		}
		assertProbeExclusiveLockFree(t, probe)
	})

	t.Run("unlinked-rollback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db.pando")
		createLockTestStore(t, path)

		probe, err := openStoreFile(path, false)
		if err != nil {
			t.Fatalf("open probe: %v", err)
		}
		defer probe.Close()

		var dupCreated bool
		v, err := openOSVFSOpts(path, osOpenOptions{}, osHooks{
			lock: func(f *os.File, exclusive bool) error {
				if rerr := os.Remove(path); rerr != nil {
					t.Fatalf("remove %s: %v", path, rerr)
				}
				if lerr := lockStoreFile(f, exclusive); lerr != nil {
					return lerr
				}
				_ = dupHeldHandle(t, f)
				dupCreated = true
				return nil
			},
		})
		if !errors.Is(err, fs.ErrNotExist) {
			if v != nil {
				_ = v.Close()
			}
			t.Fatalf("open on unlinked file = %v, want fs.ErrNotExist", err)
		}
		if !dupCreated {
			t.Fatal("lock hook did not acquire lock and duplicate handle")
		}
		assertProbeExclusiveLockFree(t, probe)
	})

	t.Run("readonly-coordinator-active-rollback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db.pando")
		createLockTestStore(t, path)

		cp, err := Open(path, Options{MaxSize: 1 << 20, CrossProcess: &CoordinatorOptions{}})
		if err != nil {
			t.Fatalf("CrossProcess Open: %v", err)
		}

		var roDup uintptr
		var roDupCreated bool
		ro, err := openOSVFSOpts(path, osOpenOptions{shared: true, readOnly: true}, osHooks{
			lock: func(f *os.File, exclusive bool) error {
				if lerr := lockStoreFile(f, exclusive); lerr != nil {
					return lerr
				}
				roDup = dupHeldHandle(t, f)
				roDupCreated = true
				return nil
			},
		})
		if !errors.Is(err, ErrLocked) {
			if ro != nil {
				_ = ro.Close()
			}
			_ = cp.Close()
			t.Fatalf("ReadOnly open while CrossProcess active = %v, want ErrLocked", err)
		}
		if !roDupCreated {
			_ = cp.Close()
			t.Fatal("ReadOnly lock hook did not acquire shared lock before coordinator liveness refusal")
		}
		if err := cp.Close(); err != nil {
			t.Fatalf("CrossProcess Close: %v", err)
		}

		v2, err := OpenOSVFS(path)
		if err != nil {
			t.Fatalf("exclusive open after ReadOnly ErrLocked rollback with dup=%d still open: %v", roDup, err)
		}
		_ = v2.Close()
	})

	t.Run("crossprocess-close-reopen", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db.pando")
		createLockTestStore(t, path)

		cpOpt := Options{MaxSize: 1 << 20, CrossProcess: &CoordinatorOptions{}}
		p1, err := Open(path, cpOpt)
		if err != nil {
			t.Fatalf("CrossProcess Open #1: %v", err)
		}
		osv, ok := p1.f.(*osVFS)
		if !ok {
			_ = p1.Close()
			t.Fatalf("expected *osVFS backing CrossProcess pager, got %T", p1.f)
		}
		dup := dupHeldHandle(t, osv.f)

		if err := p1.Close(); err != nil {
			t.Fatalf("CrossProcess Close #1: %v", err)
		}

		p2, err := Open(path, cpOpt)
		if err != nil {
			t.Fatalf("CrossProcess Open #2 with dup=%d still open: %v", dup, err)
		}
		if err := p2.Close(); err != nil {
			t.Fatalf("CrossProcess Close #2: %v", err)
		}

		p3, err := Open(path, Options{MaxSize: 1 << 20})
		if err != nil {
			t.Fatalf("SingleProcess Open after CrossProcess Close with dup=%d still open: %v", dup, err)
		}
		if err := p3.Close(); err != nil {
			t.Fatalf("SingleProcess Close: %v", err)
		}

		p4, err := Open(path, Options{MaxSize: 1 << 20, ReadOnly: true})
		if err != nil {
			t.Fatalf("ReadOnly Open after Close with dup=%d still open: %v", dup, err)
		}
		if err := p4.Close(); err != nil {
			t.Fatalf("ReadOnly Close: %v", err)
		}
	})
}
