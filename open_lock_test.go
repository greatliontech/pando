package pando

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testSubproc struct {
	Cmd    *exec.Cmd
	Stdin  *os.File
	stdout *os.File
	Out    *bufio.Reader
}

func spawnTestSubproc(testPattern string, extraEnv ...string) (*testSubproc, error) {
	cmd := exec.Command(os.Args[0], "-test.run="+testPattern)
	cmd.Env = append(os.Environ(), extraEnv...)
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		_ = inR.Close()
		_ = inW.Close()
		return nil, err
	}
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		_ = inR.Close()
		_ = inW.Close()
		_ = outR.Close()
		_ = outW.Close()
		return nil, fmt.Errorf("start %s: %w", testPattern, err)
	}
	_ = inR.Close()
	_ = outW.Close()
	return &testSubproc{
		Cmd:    cmd,
		Stdin:  inW,
		stdout: outR,
		Out:    bufio.NewReader(outR),
	}, nil
}

func startTestSubproc(t *testing.T, testPattern string, extraEnv ...string) *testSubproc {
	t.Helper()
	p, err := spawnTestSubproc(testPattern, extraEnv...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func (p *testSubproc) Close() {
	_ = p.Stdin.Close()
	if p.Cmd.Process != nil {
		_ = p.Cmd.Process.Kill()
		_ = p.Cmd.Wait()
	}
	_ = p.stdout.Close()
}

func (p *testSubproc) ReadLine(t *testing.T) string {
	t.Helper()
	line, err := p.Out.ReadString('\n')
	if err != nil {
		t.Fatalf("subprocess read line: %v (partial=%q)", err, line)
	}
	return strings.TrimSpace(line)
}

// TestSecondOpenRefused: while a store file is open, a second open in
// the same process refuses with ErrLocked — and keeps refusing: the
// refused open closing its own descriptor must not release the
// holder's lock (the per-descriptor flock kind, not the per-process
// fcntl kind). The holder keeps serving; after its Close the file
// opens again (REQ-core-single-open).
func TestSecondOpenRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	db, err := Create(path, Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	dbInit := db
	t.Cleanup(func() { _ = dbInit.Close() })
	for i := 0; i < 2; i++ {
		if db2, err := Open(path, Options{}); !errors.Is(err, ErrLocked) {
			if db2 != nil {
				db2.Close()
			}
			t.Fatalf("second open %d: %v, want ErrLocked", i, err)
		}
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("t", TreeConfig{})
		if err != nil {
			return err
		}
		return tr.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatalf("holder after refused opens: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatalf("reopen after close: %v", err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "v" {
			t.Fatalf("reopened read: %q %v %v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestStoreLockIsObservableFlock: the exclusion is an exclusive OS lock
// on the store file itself, so another tool probing a shared lock on
// the file sees it held while the store is open and free after Close.
func TestStoreLockIsObservableFlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	db, err := Create(path, Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	dbInit := db
	t.Cleanup(func() { _ = dbInit.Close() })
	probe := func() (bool, error) {
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		return probeStoreSharedLock(f)
	}
	if contended, err := probe(); !contended || err != nil {
		t.Fatalf("lock probe on an open store: contended=%v err=%v, want true/<nil>", contended, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if contended, err := probe(); contended || err != nil {
		t.Fatalf("lock probe after Close: contended=%v err=%v, want false/<nil>", contended, err)
	}
}

func TestOptionsNoFullFsyncLifecycle(t *testing.T) {
	for _, anchored := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "nofullfsync.pando")
		db, err := Create(path, Options{NoFullFsync: true, Anchored: anchored}, func(tx *Tx) error {
			tr, err := tx.CreateTree("t", TreeConfig{})
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		})
		if err != nil {
			t.Fatal(err)
		}
		dbInit := db
		t.Cleanup(func() { _ = dbInit.Close() })
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte("k2"), []byte("v2"))
		}); err != nil {
			t.Fatal(err)
		}
		if anchored {
			if err := db.Checkpoint(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db, err = Open(path, Options{NoFullFsync: true, Anchored: anchored})
		if err != nil {
			t.Fatal(err)
		}
		dbReopen := db
		t.Cleanup(func() { _ = dbReopen.Close() })
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			v, ok, err := tr.Get([]byte("k2"))
			if err != nil || !ok || string(v) != "v2" {
				t.Fatalf("anchored=%v reopened Get(k2) = (%q, %v, %v), want (\"v2\", true, nil)", anchored, v, ok, err)
			}
			return nil
		}); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestOpenRefusedAcrossProcesses: a store held open by another process
// refuses this process's open with ErrLocked; once that process dies —
// killed, never closing — the file opens again, the kernel having
// released the lock with the process.
func TestOpenRefusedAcrossProcesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.pando")
	if db, err := Create(path, Options{}, nil); err != nil {
		t.Fatal(err)
	} else if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	sub := startTestSubproc(t, "^TestHelperHoldOpen$", "PANDO_HOLD_OPEN="+path)
	if got := sub.ReadLine(t); got != "held" {
		t.Fatalf("helper did not report holding the store: %q", got)
	}
	if db, err := Open(path, Options{}); !errors.Is(err, ErrLocked) {
		if db != nil {
			db.Close()
		}
		t.Fatalf("open while another process holds the store: %v, want ErrLocked", err)
	}
	if err := sub.Cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = sub.Cmd.Wait()
	// The kernel drops the lock with the file's last reference, and the
	// dead process's mapping holds one: when another task pins the dead
	// process's address space (a /proc reader on a busy host), the
	// mapping — and with it the lock — goes shortly after the reap, not
	// at it. Released by death, not synchronously with wait: bounded
	// retry.
	start := time.Now()
	deadline := start.Add(5 * time.Second)
	for {
		db, err := Open(path, Options{})
		if err == nil {
			db.Close()
			if d := time.Since(start); d > time.Millisecond {
				t.Logf("the dead holder's lock dropped %v after the reap", d)
			}
			return
		}
		if !errors.Is(err, ErrLocked) || time.Now().After(deadline) {
			t.Fatalf("open after the holder died: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestHelperHoldOpen is TestOpenRefusedAcrossProcesses's other
// process: it opens the store named by PANDO_HOLD_OPEN, reports
// "held", and blocks until killed. A no-op in a normal run.
func TestHelperHoldOpen(t *testing.T) {
	path := os.Getenv("PANDO_HOLD_OPEN")
	if path == "" {
		t.Skip("helper process only")
	}
	db, err := Open(path, Options{})
	if err != nil {
		os.Stdout.WriteString("error: " + err.Error() + "\n")
		os.Exit(2)
	}
	_ = db
	os.Stdout.WriteString("held\n")
	var b [1]byte
	os.Stdin.Read(b[:]) // blocks until the parent kills this process
	os.Exit(0)
}
