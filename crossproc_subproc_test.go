package pando

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestCrossProcessSubprocessSIGKILLRecovery spawns real OS child processes to
// verify kernel lock release and crash recovery across SIGKILL / TerminateProcess:
//  1. Two reader subprocesses saturate MaxReaders=2 while holding Snapshots at
//     Seq=1; killing child 1 without Close() releases its OS reader-slot lock so
//     the parent reaps the slot, while surviving child 2's Snapshot remains
//     protected across parent churn commits.
//  2. A writer subprocess commits batches observed via parent DB.WaitCommit,
//     then holds the exclusive writer lock inside an Update and is killed; the
//     kernel releases the writer lock and the parent immediately commits and
//     scrubs cleanly.
func TestCrossProcessSubprocessSIGKILLRecovery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "subproc.pando")
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{
			MaxReaders:    2,
			RetryInterval: 5 * time.Millisecond,
		},
	}

	db, err := OpenOrCreate(path, cpOpt, func(tx *Tx) error {
		tr, err := tx.CreateTree("kv", TreeConfig{})
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("k"), []byte("init-v1")); err != nil {
			return err
		}
		return tr.Put([]byte("big"), bytes.Repeat([]byte("1"), 16*1024))
	})
	if err != nil {
		t.Fatalf("OpenOrCreate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	startHelper := func(mode string) (*exec.Cmd, *os.File, *bufio.Reader) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperCrossProcessWorker$")
		cmd.Env = append(os.Environ(),
			"PANDO_CP_HELPER_PATH="+path,
			"PANDO_CP_HELPER_MODE="+mode,
		)
		inR, inW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		outR, outW, err := os.Pipe()
		if err != nil {
			_ = inR.Close()
			_ = inW.Close()
			t.Fatal(err)
		}
		cmd.Stdin = inR
		cmd.Stdout = outW
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			_ = inR.Close()
			_ = inW.Close()
			_ = outR.Close()
			_ = outW.Close()
			t.Fatalf("start helper %s: %v", mode, err)
		}
		_ = inR.Close()
		_ = outW.Close()
		t.Cleanup(func() {
			_ = inW.Close()
			_ = outR.Close()
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		return cmd, inW, bufio.NewReader(outR)
	}

	// 1. Two reader subprocesses each hold 1 Snapshot at Seq=1 (filling MaxReaders=2).
	cmdR1, _, outR1 := startHelper("hold-reader")
	if line, err := outR1.ReadString('\n'); err != nil || strings.TrimSpace(line) != "reader-held" {
		t.Fatalf("reader 1 ready = (%q, %v)", line, err)
	}
	cmdR2, inR2, outR2 := startHelper("hold-reader")
	if line, err := outR2.ReadString('\n'); err != nil || strings.TrimSpace(line) != "reader-held" {
		t.Fatalf("reader 2 ready = (%q, %v)", line, err)
	}

	// All 2 reader slots are held by OS child processes -> parent View returns ErrReadersFull,
	// while parent Update still commits cleanly!
	if err := db.View(func(*Tx) error { return nil }); !errors.Is(err, ErrReadersFull) {
		t.Fatalf("parent View while 2 child readers hold slots = %v, want ErrReadersFull", err)
	}

	// SIGKILL child reader 1 without Close()!
	if err := cmdR1.Process.Kill(); err != nil {
		t.Fatalf("kill reader 1: %v", err)
	}
	_ = cmdR1.Wait()

	// Bounded retry for kernel fd/mmap teardown to release child 1's reader-slot lock.
	reapDeadline := time.Now().Add(5 * time.Second)
	for {
		verr := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			v, ok, err := tr.Get([]byte("k"))
			if err != nil || !ok || string(v) != "init-v1" {
				return fmt.Errorf("Get(k) = (%q, %v, %v)", v, ok, err)
			}
			return nil
		})
		if verr == nil {
			break
		}
		if !errors.Is(verr, ErrReadersFull) || time.Now().After(reapDeadline) {
			t.Fatalf("parent View after killing reader 1 = %v", verr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Churn 12 parent commits while child reader 2 STILL holds its Seq=1 Snapshot!
	for i := 0; i < 12; i++ {
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			if err := tr.Put([]byte("k"), []byte(fmt.Sprintf("churn-%d", i))); err != nil {
				return err
			}
			return tr.Put([]byte("big"), bytes.Repeat([]byte{byte('A' + i)}, 16*1024))
		}); err != nil {
			t.Fatalf("parent churn %d: %v", i, err)
		}
	}

	// Signal surviving child reader 2 to verify its pinned Seq=1 Snapshot and exit cleanly!
	if _, err := inR2.Write([]byte("verify\n")); err != nil {
		t.Fatalf("signal reader 2: %v", err)
	}
	if line, err := outR2.ReadString('\n'); err != nil || strings.TrimSpace(line) != "verified-ok" {
		t.Fatalf("surviving reader 2 verify = (%q, %v), want verified-ok", line, err)
	}
	if err := cmdR2.Wait(); err != nil {
		t.Fatalf("reader 2 exit: %v", err)
	}

	// 2. Spawn writer subprocess: commits 5 updates waking parent WaitCommit, then holds writer lock and gets SIGKILLed!
	var curSeq uint64
	if err := db.View(func(tx *Tx) error {
		curSeq = tx.Seq()
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	cmdW, _, outW := startHelper("commit-then-hold-writer")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	wokeSeq, err := db.WaitCommit(ctx, curSeq)
	cancel()
	if err != nil || wokeSeq <= curSeq {
		t.Fatalf("parent WaitCommit across subprocess writer = (%d, %v), want > %d", wokeSeq, err, curSeq)
	}

	if line, err := outW.ReadString('\n'); err != nil || strings.TrimSpace(line) != "writer-holding" {
		t.Fatalf("writer subprocess status = (%q, %v), want writer-holding", line, err)
	}
	if err := cmdW.Process.Kill(); err != nil {
		t.Fatalf("kill writer subprocess: %v", err)
	}
	_ = cmdW.Wait()

	// Confirm the killed writer left ShrinkSeq odd at [40:48] of <path>.lock,
	// then verify a reader View heals odd ShrinkSeq before any writer runs!
	lockRaw, err := os.ReadFile(path + ".lock")
	if err != nil || len(lockRaw) < 48 {
		t.Fatalf("read <path>.lock after writer SIGKILL: len=%d err=%v", len(lockRaw), err)
	}
	if preHeal := binary.NativeEndian.Uint64(lockRaw[40:48]); preHeal&1 == 0 {
		t.Fatalf("ShrinkSeq right after writer SIGKILL = %d, want odd", preHeal)
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("kv")
		if err != nil {
			return err
		}
		if _, ok, err := tr.Get([]byte("uncommitted-before-sigkill")); err != nil || ok {
			return fmt.Errorf("Get(uncommitted-before-sigkill) = (ok=%v, err=%v), want absent", ok, err)
		}
		v, ok, err := tr.Get([]byte("subproc-writer"))
		if err != nil || !ok || string(v) != "step-5" {
			return fmt.Errorf("Get(subproc-writer) = (%q, %v, %v), want step-5", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatalf("parent View healing odd ShrinkSeq after writer SIGKILL: %v", err)
	}
	lockRaw, err = os.ReadFile(path + ".lock")
	if err != nil || len(lockRaw) < 48 {
		t.Fatalf("re-read <path>.lock after View heal: len=%d err=%v", len(lockRaw), err)
	}
	if postHeal := binary.NativeEndian.Uint64(lockRaw[40:48]); postHeal&1 != 0 || postHeal == 0 {
		t.Fatalf("ShrinkSeq after reader View heal = %d, want non-zero even", postHeal)
	}

	// Parent immediately acquires the released writer lock, adopts subprocess commits, writes, and scrubs!
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.Tree("kv")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("subproc-writer"))
		if err != nil || !ok || string(v) != "step-5" {
			return fmt.Errorf("Get(subproc-writer) = (%q, %v, %v), want step-5", v, ok, err)
		}
		return tr.Put([]byte("after-writer-sigkill"), []byte("recovered"))
	}); err != nil {
		t.Fatalf("parent Update after writer SIGKILL: %v", err)
	}

	rep, err := db.Scrub()
	if err != nil || len(rep.Faults) != 0 {
		t.Fatalf("Scrub after subprocess SIGKILLs = (%+v, %v), want 0 faults", rep, err)
	}
}

func TestHelperCrossProcessWorker(t *testing.T) {
	path := os.Getenv("PANDO_CP_HELPER_PATH")
	mode := os.Getenv("PANDO_CP_HELPER_MODE")
	if path == "" {
		t.Skip("subprocess helper only")
	}
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{
			MaxReaders:    2,
			RetryInterval: 5 * time.Millisecond,
		},
	}
	db, err := OpenOrCreate(path, cpOpt, nil)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stdout, "open-err: %v\n", err)
		os.Exit(2)
	}

	switch mode {
	case "hold-reader":
		sn, err := db.Snapshot()
		if err != nil {
			_, _ = fmt.Fprintf(os.Stdout, "snap-err: %v\n", err)
			os.Exit(2)
		}
		_, _ = os.Stdout.WriteString("reader-held\n")
		_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
		verr := sn.View(func(tx *Tx) error {
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			v, ok, err := tr.Get([]byte("k"))
			if err != nil || !ok || string(v) != "init-v1" {
				return fmt.Errorf("k=(%q,%v,%v)", v, ok, err)
			}
			big, okB, err := tr.Get([]byte("big"))
			if err != nil || !okB || !bytes.Equal(big, bytes.Repeat([]byte("1"), 16*1024)) {
				return fmt.Errorf("big=(len=%d,%v,%v)", len(big), okB, err)
			}
			return nil
		})
		_ = sn.Close()
		_ = db.Close()
		if verr != nil {
			_, _ = fmt.Fprintf(os.Stdout, "verify-err: %v\n", verr)
			os.Exit(3)
		}
		_, _ = os.Stdout.WriteString("verified-ok\n")
		os.Exit(0)

	case "commit-then-hold-writer":
		for step := 1; step <= 5; step++ {
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				return tr.Put([]byte("subproc-writer"), []byte(fmt.Sprintf("step-%d", step)))
			}); err != nil {
				_, _ = fmt.Fprintf(os.Stdout, "write-err: %v\n", err)
				os.Exit(2)
			}
		}
		// Hold <path>.lock's exclusive writer lock inside an uncommitted Update until parent SIGKILLs us!
		_ = db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			_ = tr.Put([]byte("uncommitted-before-sigkill"), []byte("never-durable"))
			// Also leave ShrinkSeq odd to verify odd-ShrinkSeq crash healing across real SIGKILL!
			db.coord.BeginShrink()
			_, _ = os.Stdout.WriteString("writer-holding\n")
			var b [1]byte
			_, _ = os.Stdin.Read(b[:])
			return nil
		})
		os.Exit(0)
	}
}
