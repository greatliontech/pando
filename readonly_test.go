package pando

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/pager"
)

// forbidWriteVFS wraps a pager.VFS and fails the test if any write, sync,
// truncate, window, sparse, install, or remove operation is invoked.
type forbidWriteVFS struct {
	pager.VFS
	t      *testing.T
	writes atomic.Int64
}

func (v *forbidWriteVFS) Pwrite(b []byte, off int64) error {
	v.writes.Add(1)
	v.t.Errorf("unexpected VFS.Pwrite(%d bytes at %d) in ReadOnly mode", len(b), off)
	return errors.New("forbidWriteVFS: Pwrite forbidden")
}

func (v *forbidWriteVFS) Sync() error {
	v.writes.Add(1)
	v.t.Errorf("unexpected VFS.Sync() in ReadOnly mode")
	return errors.New("forbidWriteVFS: Sync forbidden")
}

func (v *forbidWriteVFS) Truncate(size int64) error {
	v.writes.Add(1)
	v.t.Errorf("unexpected VFS.Truncate(%d) in ReadOnly mode", size)
	return errors.New("forbidWriteVFS: Truncate forbidden")
}

func (v *forbidWriteVFS) Install() error {
	v.writes.Add(1)
	v.t.Errorf("unexpected VFS.Install() in ReadOnly mode")
	return errors.New("forbidWriteVFS: Install forbidden")
}

func (v *forbidWriteVFS) Remove() error {
	v.writes.Add(1)
	v.t.Errorf("unexpected VFS.Remove() in ReadOnly mode")
	return errors.New("forbidWriteVFS: Remove forbidden")
}

func (v *forbidWriteVFS) SetSparse() error {
	v.writes.Add(1)
	v.t.Errorf("unexpected VFS.SetSparse() in ReadOnly mode")
	return errors.New("forbidWriteVFS: SetSparse forbidden")
}

func (v *forbidWriteVFS) OSPageSize() int64 { return 4096 }

func (v *forbidWriteVFS) WindowOpen(_ []byte, off, length int64) error {
	v.writes.Add(1)
	v.t.Errorf("unexpected VFS.WindowOpen([%d,+%d)) in ReadOnly mode", off, length)
	return errors.New("forbidWriteVFS: WindowOpen forbidden")
}

func (v *forbidWriteVFS) WindowClose(_ []byte, off, length int64) error {
	v.writes.Add(1)
	v.t.Errorf("unexpected VFS.WindowClose([%d,+%d)) in ReadOnly mode", off, length)
	return errors.New("forbidWriteVFS: WindowClose forbidden")
}

func verifyOracle(db *DB, oracle map[string]map[string]string) error {
	return db.View(func(tx *Tx) error {
		for name, m := range oracle {
			tr, err := tx.Tree(name)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			for k, want := range m {
				v, ok, err := tr.Get([]byte(k))
				if err != nil || !ok || string(v) != want {
					return fmt.Errorf("%s/%s = %v,%v,%d", name, k, ok, err, len(v))
				}
			}
		}
		return nil
	})
}

func seedReadOnlyFixture(t *testing.T, path string, key []byte, smallUnaligned bool) map[string]map[string]string {
	t.Helper()
	oracle := map[string]map[string]string{}
	db, err := Create(path, Options{EncryptionKey: key}, func(tx *Tx) error {
		tr, err := tx.CreateTree("kv", TreeConfig{})
		if err != nil {
			return err
		}
		oracle["kv"] = map[string]string{}
		if smallUnaligned {
			for i := 0; i < 8; i++ {
				k := fmt.Sprintf("k/%03d", i)
				val := fmt.Sprintf("val-%03d", i)
				if err := tr.Put([]byte(k), []byte(val)); err != nil {
					return err
				}
				oracle["kv"][k] = val
			}
			return nil
		}
		for i := 0; i < 200; i++ {
			k := fmt.Sprintf("k/%05d", i)
			val := fmt.Sprintf("v-%05d", i)
			if i%17 == 0 {
				val += ":" + strings.Repeat("X", 20*1024) // overflow extent run
			}
			if err := tr.Put([]byte(k), []byte(val)); err != nil {
				return err
			}
			oracle["kv"][k] = val
		}
		bufTr, err := tx.CreateTree("buf", TreeConfig{Branch: BranchBuffered, SidecarDepth: 2, SuffixWidth: 8})
		if err != nil {
			return err
		}
		oracle["buf"] = map[string]string{}
		for i := 0; i < 400; i++ {
			k := fmt.Sprintf("bk/%04d/%08d", i, 1000-i)
			val := fmt.Sprintf("bv-%04d", i)
			if err := bufTr.Put([]byte(k), []byte(val)); err != nil {
				return err
			}
			oracle["buf"][k] = val
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Create fixture: %v", err)
	}
	if !smallUnaligned {
		// Add a second commit with deletes so Slot B and RPL segments are populated.
		if err := db.Update(func(tx *Tx) error {
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			for i := 0; i < 40; i++ {
				k := fmt.Sprintf("k/%05d", i)
				if _, err := tr.Delete([]byte(k)); err != nil {
					return err
				}
				delete(oracle["kv"], k)
			}
			return nil
		}); err != nil {
			t.Fatalf("Update fixture: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close fixture: %v", err)
	}
	return oracle
}

// TestReadOnlyPermissionsEncryptedCloneScrubAndZeroWrites verifies that
// Options{ReadOnly: true} opens 0444 store files inside 0555 read-only
// directories (both unencrypted and XAES-256-GCM encrypted, including
// non-64KiB-aligned store sizes) with zero sidecars and zero disk writes,
// supporting View, Snapshot, Snapshot.CloneTo, Scrub, Stats, WritePressure,
// WaitCommit, and OpenOrCreate on existing stores.
func TestReadOnlyPermissionsEncryptedCloneScrubAndZeroWrites(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x42}, 32)
	for _, tc := range []struct {
		name           string
		key            []byte
		smallUnaligned bool
	}{
		{name: "unencrypted-full", key: nil, smallUnaligned: false},
		{name: "encrypted-full", key: encKey, smallUnaligned: false},
		{name: "unencrypted-unaligned", key: nil, smallUnaligned: true},
		{name: "encrypted-unaligned", key: encKey, smallUnaligned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			roDir := filepath.Join(t.TempDir(), "rodir")
			if err := os.MkdirAll(roDir, 0o755); err != nil {
				t.Fatal(err)
			}
			storePath := filepath.Join(roDir, "store.pando")
			oracle := seedReadOnlyFixture(t, storePath, tc.key, tc.smallUnaligned)

			rawBefore, err := os.ReadFile(storePath)
			if err != nil {
				t.Fatal(err)
			}
			if tc.smallUnaligned && len(rawBefore)%(64<<10) == 0 {
				t.Fatalf("unaligned fixture size %d is a multiple of 64 KiB", len(rawBefore))
			}

			// Lock down file (0444) and parent directory (0555) to emulate read-only media.
			t.Cleanup(func() {
				_ = os.Chmod(roDir, 0o755)
				_ = os.Chmod(storePath, 0o644)
			})
			if err := os.Chmod(storePath, 0o444); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(roDir, 0o555); err != nil {
				t.Fatal(err)
			}

			if runtime.GOOS != "windows" && os.Geteuid() != 0 {
				if f, werr := os.Create(filepath.Join(roDir, "probe")); werr == nil {
					_ = f.Close()
					t.Fatal("0555 directory unexpectedly permitted file creation")
				}
			}

			roOpt := Options{
				ReadOnly:      true,
				EncryptionKey: tc.key,
				Hints:         MapHints{Populate: true, Cold: true, Prefetch: true},
			}

			// 1. VFS-level zero-write witness over OpenReadOnlyOSVFS.
			osv, err := pager.OpenReadOnlyOSVFS(storePath)
			if err != nil {
				t.Fatalf("OpenReadOnlyOSVFS: %v", err)
			}
			fw := &forbidWriteVFS{VFS: osv, t: t}
			wdb, err := openWithVFS(storePath, roOpt, fw)
			if err != nil {
				_ = osv.Close()
				t.Fatalf("openWithVFS(ReadOnly): %v", err)
			}
			checkOracle(t, wdb, oracle)
			if rep, err := wdb.Scrub(); err != nil || len(rep.Faults) != 0 || rep.Units == 0 {
				t.Fatalf("Scrub on wrapped ReadOnly DB = (%+v, %v)", rep, err)
			}
			if err := wdb.Close(); err != nil {
				t.Fatalf("Close wrapped ReadOnly DB: %v", err)
			}
			if n := fw.writes.Load(); n != 0 {
				t.Fatalf("forbidWriteVFS recorded %d forbidden calls", n)
			}

			// 2. Public Open + concurrent OpenOrCreate on the 0444/0555 store.
			db, err := Open(storePath, roOpt)
			if err != nil {
				t.Fatalf("Open(ReadOnly) on 0444/0555: %v", err)
			}
			defer db.Close()

			db2, err := OpenOrCreate(storePath, roOpt, func(*Tx) error {
				t.Fatal("OpenOrCreate invoked init on an existing ReadOnly store")
				return nil
			})
			if err != nil {
				t.Fatalf("OpenOrCreate(ReadOnly) on existing 0444/0555 store: %v", err)
			}
			checkOracle(t, db2, oracle)
			if err := db2.Close(); err != nil {
				t.Fatalf("Close second ReadOnly handle: %v", err)
			}

			// 3. View, Cursor forward/reverse, Trees, EstimateSpan, Snapshot, and CloneTo.
			var pinnedSeq uint64
			if err := db.View(func(tx *Tx) error {
				pinnedSeq = tx.Seq()
				names, err := tx.Trees(nil, nil)
				if err != nil || len(names) != len(oracle) {
					return fmt.Errorf("Trees = (%v, %v), want %d trees", names, err, len(oracle))
				}
				tr, err := tx.Tree("kv")
				if err != nil {
					return err
				}
				span, err := tr.EstimateSpan(nil, nil)
				if err != nil || span != 1 {
					return fmt.Errorf("EstimateSpan = (%v, %v), want (1, nil)", span, err)
				}
				c := tr.Cursor()
				count := 0
				for ok := c.First(); ok; ok = c.Next() {
					valBytes, verr := c.Value()
					if verr != nil {
						return verr
					}
					got := string(valBytes)
					want, exists := oracle["kv"][string(c.Key())]
					if !exists || got != want {
						return fmt.Errorf("cursor key %q mismatch", c.Key())
					}
					count++
				}
				if err := c.Err(); err != nil {
					return err
				}
				if count != len(oracle["kv"]) {
					return fmt.Errorf("cursor count = %d, want %d", count, len(oracle["kv"]))
				}
				return nil
			}); err != nil {
				t.Fatalf("View on ReadOnly DB: %v", err)
			}

			sn, err := db.Snapshot()
			if err != nil {
				t.Fatalf("Snapshot on ReadOnly DB: %v", err)
			}
			if sn.Seq() != pinnedSeq {
				t.Fatalf("Snapshot.Seq() = %d, want %d", sn.Seq(), pinnedSeq)
			}
			cloneDest := filepath.Join(t.TempDir(), "cloned.pando")
			if err := sn.CloneTo(cloneDest); err != nil {
				_ = sn.Close()
				t.Fatalf("Snapshot.CloneTo from ReadOnly DB: %v", err)
			}
			if err := sn.Close(); err != nil {
				t.Fatalf("Snapshot.Close: %v", err)
			}

			clonedDB, err := Open(cloneDest, Options{EncryptionKey: tc.key})
			if err != nil {
				t.Fatalf("Open cloned store: %v", err)
			}
			checkOracle(t, clonedDB, oracle)
			if _, err := clonedDB.SweepLeaked(); err != nil {
				_ = clonedDB.Close()
				t.Fatalf("SweepLeaked on cloned store: %v", err)
			}
			if rep, err := clonedDB.Scrub(); err != nil || len(rep.Faults) != 0 {
				_ = clonedDB.Close()
				t.Fatalf("Scrub on cloned store: (%+v, %v)", rep, err)
			}
			if err := clonedDB.Close(); err != nil {
				t.Fatal(err)
			}

			// 4. Stats, WritePressure, Scrub, and WaitCommit on ReadOnly DB.
			st := db.Stats()
			wp := db.WritePressure()
			if st.WrittenBytes != 0 || st.Commits != 0 || st.Batches != 0 || st.FrontierUnits == 0 {
				t.Fatalf("unexpected ReadOnly Stats: %+v", st)
			}
			if wp.Backlog != 0 || wp.Waiters != 0 || wp.Slots != 0 || st.WriteSlots != 0 {
				t.Fatalf("unexpected ReadOnly WritePressure=%+v WriteSlots=%d", wp, st.WriteSlots)
			}
			if rep, err := db.Scrub(); err != nil || len(rep.Faults) != 0 || rep.Units == 0 {
				t.Fatalf("Scrub on ReadOnly DB = (%+v, %v)", rep, err)
			}

			if gotSeq, err := db.WaitCommit(context.Background(), pinnedSeq-1); err != nil || gotSeq != pinnedSeq {
				t.Fatalf("WaitCommit(pinnedSeq-1) = (%d, %v), want (%d, nil)", gotSeq, err, pinnedSeq)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
			_, werr := db.WaitCommit(ctx, pinnedSeq)
			cancel()
			if !errors.Is(werr, context.DeadlineExceeded) {
				t.Fatalf("WaitCommit(pinnedSeq) = %v, want DeadlineExceeded", werr)
			}

			if err := db.Close(); err != nil {
				t.Fatalf("Close ReadOnly DB: %v", err)
			}

			// Verify zero sidecars/temporaries and byte-identical store file.
			entries, err := os.ReadDir(roDir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Name() != "store.pando" {
				t.Fatalf("ReadOnly lifecycle left extra directory entries: %v", entries)
			}
			rawAfter, err := os.ReadFile(storePath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(rawBefore, rawAfter) {
				t.Fatalf("store bytes mutated under ReadOnly mode")
			}
		})
	}
}

// TestReadOnlyConfigAndMutationRefusals pins configuration refusals for
// Create, OpenOrCreate (missing path), and Open with Anchored / CrossProcess /
// Maintenance, and verifies that every mutating DB operation returns
// ErrReadOnly without invoking any closure while open, and ErrClosed after Close.
func TestReadOnlyConfigAndMutationRefusals(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.pando")
	existing := filepath.Join(dir, "existing.pando")
	oracle := seedReadOnlyFixture(t, existing, nil, true)

	neverCalled := func(*Tx) error {
		t.Error("closure invoked under ReadOnly refusal")
		return nil
	}

	// 1. Create and missing-path OpenOrCreate refuse Options.ReadOnly with ErrReadOnly.
	if db, err := Create(missing, Options{ReadOnly: true}, neverCalled); !errors.Is(err, ErrReadOnly) || errors.Is(err, ErrCorrupt) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("Create(missing, ReadOnly) = %v, want ErrReadOnly", err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused Create left file at %s: %v", missing, err)
	}
	if db, err := Create(existing, Options{ReadOnly: true}, neverCalled); !errors.Is(err, ErrReadOnly) || errors.Is(err, ErrCorrupt) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("Create(existing, ReadOnly) = %v, want ErrReadOnly", err)
	}
	if db, err := OpenOrCreate(missing, Options{ReadOnly: true}, neverCalled); !errors.Is(err, ErrReadOnly) || errors.Is(err, ErrCorrupt) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("OpenOrCreate(missing, ReadOnly) = %v, want ErrReadOnly", err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused OpenOrCreate left file at %s: %v", missing, err)
	}

	// 2. Open with ReadOnly rejects Anchored, CrossProcess, and Maintenance.
	for _, bad := range []struct {
		name string
		opt  Options
	}{
		{name: "Anchored", opt: Options{ReadOnly: true, Anchored: true}},
		{name: "CrossProcess", opt: Options{ReadOnly: true, CrossProcess: &CrossProcessOptions{}}},
		{name: "Maintenance", opt: Options{ReadOnly: true, Maintenance: &MaintenanceOptions{Interval: time.Second}}},
	} {
		t.Run("bad-opt-"+bad.name, func(t *testing.T) {
			db, err := Open(existing, bad.opt)
			if err == nil || errors.Is(err, ErrCorrupt) {
				if db != nil {
					_ = db.Close()
				}
				t.Fatalf("Open(%s) = %v, want non-corruption configuration refusal", bad.name, err)
			}
			db, err = OpenOrCreate(existing, bad.opt, neverCalled)
			if err == nil || errors.Is(err, ErrCorrupt) {
				if db != nil {
					_ = db.Close()
				}
				t.Fatalf("OpenOrCreate(%s) = %v, want non-corruption configuration refusal", bad.name, err)
			}
		})
	}

	// 3. Every mutating method on an open ReadOnly DB returns ErrReadOnly immediately.
	db, err := Open(existing, Options{ReadOnly: true})
	if err != nil {
		t.Fatalf("Open(ReadOnly): %v", err)
	}

	if err := db.Update(neverCalled); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Update = %v, want ErrReadOnly", err)
	}
	if err := db.UpdateScoped([]string{"kv"}, neverCalled); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("UpdateScoped(kv) = %v, want ErrReadOnly", err)
	}
	if err := db.UpdateScoped(nil, neverCalled); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("UpdateScoped(nil) = %v, want ErrReadOnly", err)
	}
	if err := db.Checkpoint(); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Checkpoint = %v, want ErrReadOnly", err)
	}
	if _, err := db.CompactStep(16); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("CompactStep(16) = %v, want ErrReadOnly", err)
	}
	if _, err := db.CompactStep(0); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("CompactStep(0) = %v, want ErrReadOnly", err)
	}
	if _, err := db.DefragStep(16); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("DefragStep(16) = %v, want ErrReadOnly", err)
	}
	if _, err := db.DefragStep(0); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("DefragStep(0) = %v, want ErrReadOnly", err)
	}
	if swept, err := db.SweepLeaked(); !errors.Is(err, ErrReadOnly) || swept != 0 {
		t.Fatalf("SweepLeaked = (%d, %v), want (0, ErrReadOnly)", swept, err)
	}
	checkOracle(t, db, oracle)

	// 4. After Close(), ErrClosed takes precedence over ErrReadOnly on all operations.
	waitDone := make(chan error, 1)
	go func() {
		_, werr := db.WaitCommit(context.Background(), ^uint64(0)-1)
		waitDone <- werr
	}()
	deadline := time.Now().Add(5 * time.Second)
	for db.waitCh.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if werr := <-waitDone; !errors.Is(werr, ErrClosed) {
		t.Fatalf("parked WaitCommit on Close = %v, want ErrClosed", werr)
	}

	for _, op := range []struct {
		name string
		call func() error
	}{
		{"Update", func() error { return db.Update(neverCalled) }},
		{"UpdateScoped", func() error { return db.UpdateScoped([]string{"kv"}, neverCalled) }},
		{"Checkpoint", db.Checkpoint},
		{"CompactStep(16)", func() error { _, err := db.CompactStep(16); return err }},
		{"CompactStep(0)", func() error { _, err := db.CompactStep(0); return err }},
		{"DefragStep(16)", func() error { _, err := db.DefragStep(16); return err }},
		{"DefragStep(0)", func() error { _, err := db.DefragStep(0); return err }},
		{"SweepLeaked", func() error { _, err := db.SweepLeaked(); return err }},
		{"View", func() error { return db.View(neverCalled) }},
		{"Snapshot", func() error { _, err := db.Snapshot(); return err }},
		{"Scrub", func() error { _, err := db.Scrub(); return err }},
		{"WaitCommit", func() error { _, err := db.WaitCommit(context.Background(), 0); return err }},
		{"Close", db.Close},
	} {
		if err := op.call(); !errors.Is(err, ErrClosed) {
			t.Fatalf("%s after Close = %v, want ErrClosed", op.name, err)
		}
	}
	if st := db.Stats(); st.WriteBacklog != 0 || st.WriteWaiters != 0 || st.OpenPins != 0 {
		t.Fatalf("Stats after Close on ReadOnly DB: %+v", st)
	}
}

// TestReadOnlyLockSharingAndThreeModeExclusion verifies the full 3-mode OS
// lock compatibility matrix across both in-process handles and real child
// subprocesses:
//   - N ReadOnly handles share <path> concurrently;
//   - ReadOnly excludes SingleProcess writers and CrossProcess coordinators
//     (leaving zero .lock sidecars behind);
//   - SingleProcess writers and CrossProcess coordinators (both idle and
//     active) exclude ReadOnly handles;
//   - stale leftover <path>.lock sidecars after CrossProcess closes (even on
//     0444/0555 read-only permissions) do NOT block ReadOnly opens;
//   - concurrent multi-goroutine mode-transition races never admit two
//     incompatible modes simultaneously.
func TestReadOnlyLockSharingAndThreeModeExclusion(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "modes.pando")
	oracle := seedReadOnlyFixture(t, path, nil, false)
	cpOpt := Options{
		MaxSize:      1 << 25,
		CrossProcess: &CrossProcessOptions{MaxReaders: 8, RetryInterval: 5 * time.Millisecond},
	}
	roSmallOpt := Options{ReadOnly: true, MaxSize: 1 << 25}

	spawnSubproc := func(mode string) (*exec.Cmd, *os.File, *os.File, *bufio.Reader, error) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperReadOnlyLockWorker$")
		cmd.Env = append(os.Environ(),
			"PANDO_RO_HELPER_PATH="+path,
			"PANDO_RO_HELPER_MODE="+mode,
		)
		inR, inW, err := os.Pipe()
		if err != nil {
			return nil, nil, nil, nil, err
		}
		outR, outW, err := os.Pipe()
		if err != nil {
			_ = inR.Close()
			_ = inW.Close()
			return nil, nil, nil, nil, err
		}
		cmd.Stdin = inR
		cmd.Stdout = outW
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			_ = inR.Close()
			_ = inW.Close()
			_ = outR.Close()
			_ = outW.Close()
			return nil, nil, nil, nil, fmt.Errorf("start helper %s: %w", mode, err)
		}
		_ = inR.Close()
		_ = outW.Close()
		return cmd, inW, outR, bufio.NewReader(outR), nil
	}

	startSubproc := func(mode string) (*exec.Cmd, *os.File, *bufio.Reader) {
		t.Helper()
		cmd, inW, outFile, outR, err := spawnSubproc(mode)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
			_ = inW.Close()
			_ = outFile.Close()
		})
		return cmd, inW, outR
	}

	runSubprocProbe := func(mode string) string {
		t.Helper()
		cmd, inW, outR := startSubproc(mode)
		line, err := outR.ReadString('\n')
		_ = inW.Close()
		_ = cmd.Wait()
		if err != nil {
			t.Fatalf("probe %s output err: %v (line=%q)", mode, err, line)
		}
		return strings.TrimSpace(line)
	}

	// 1. N concurrent ReadOnly handles (in-process + subprocess) coexist and
	// block both SingleProcess and CrossProcess opens without creating .lock.
	const numRO = 6
	roHandles := make([]*DB, numRO)
	for i := 0; i < numRO; i++ {
		h, err := Open(path, roSmallOpt)
		if err != nil {
			t.Fatalf("Open ReadOnly #%d: %v", i, err)
		}
		roHandles[i] = h
	}
	subCmd, subIn, subOut := startSubproc("hold-ro")
	if line, err := subOut.ReadString('\n'); err != nil || strings.TrimSpace(line) != "held-ro" {
		t.Fatalf("subprocess hold-ro = (%q, %v)", line, err)
	}

	var rwg sync.WaitGroup
	roErrs := make(chan error, numRO)
	for i := 0; i < numRO; i++ {
		rwg.Add(1)
		go func(h *DB) {
			defer rwg.Done()
			if err := verifyOracle(h, oracle); err != nil {
				roErrs <- err
			}
		}(roHandles[i])
	}
	rwg.Wait()
	close(roErrs)
	for rerr := range roErrs {
		t.Fatal(rerr)
	}

	if db, err := Open(path, Options{MaxSize: 1 << 25}); !errors.Is(err, ErrLocked) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("SingleProcess Open while ReadOnly held = %v, want ErrLocked", err)
	}
	if db, err := Open(path, cpOpt); !errors.Is(err, ErrLocked) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("CrossProcess Open while ReadOnly held = %v, want ErrLocked", err)
	}
	if got := runSubprocProbe("probe-sp"); got != "err-locked" {
		t.Fatalf("subprocess probe-sp while ReadOnly held = %q, want err-locked", got)
	}
	if got := runSubprocProbe("probe-cp"); got != "err-locked" {
		t.Fatalf("subprocess probe-cp while ReadOnly held = %q, want err-locked", got)
	}
	if _, err := os.Stat(path + ".lock"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused CrossProcess Open created .lock sidecar: %v", err)
	}

	// Close in-process ReadOnly handles; subprocess still holds ReadOnly -> SIGKILL releases lock!
	for _, h := range roHandles {
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if db, err := Open(path, Options{MaxSize: 1 << 25}); !errors.Is(err, ErrLocked) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("SingleProcess Open while subprocess ReadOnly held = %v, want ErrLocked", err)
	}
	if err := subCmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = subCmd.Wait()
	_ = subIn.Close()

	// Bounded wait for kernel fd teardown after SIGKILL, then SingleProcess writer succeeds!
	var spDB *DB
	reapDeadline := time.Now().Add(5 * time.Second)
	for {
		var err error
		spDB, err = Open(path, Options{MaxSize: 1 << 25})
		if err == nil {
			break
		}
		if !errors.Is(err, ErrLocked) || time.Now().After(reapDeadline) {
			t.Fatalf("SingleProcess Open after ReadOnly SIGKILL: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// 2. While SingleProcess writer is held, ReadOnly fails with ErrLocked (in-process & subprocess).
	if ro, err := Open(path, roSmallOpt); !errors.Is(err, ErrLocked) {
		if ro != nil {
			_ = ro.Close()
		}
		t.Fatalf("ReadOnly Open while SingleProcess held = %v, want ErrLocked", err)
	}
	if got := runSubprocProbe("probe-ro"); got != "err-locked" {
		t.Fatalf("subprocess probe-ro while SingleProcess held = %q, want err-locked", got)
	}
	if err := spDB.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. While CrossProcess is open (even completely IDLE with zero active readers/writers!),
	// ReadOnly fails with ErrLocked (in-process & subprocess).
	cpDB1, err := Open(path, cpOpt)
	if err != nil {
		t.Fatalf("Open CrossProcess #1: %v", err)
	}
	if ro, err := Open(path, roSmallOpt); !errors.Is(err, ErrLocked) {
		if ro != nil {
			_ = ro.Close()
		}
		t.Fatalf("ReadOnly Open while idle CrossProcess held = %v, want ErrLocked", err)
	}
	if got := runSubprocProbe("probe-ro"); got != "err-locked" {
		t.Fatalf("subprocess probe-ro while idle CrossProcess held = %q, want err-locked", got)
	}
	// Second CrossProcess handle coexists cleanly while still blocking ReadOnly.
	cpDB2, err := Open(path, cpOpt)
	if err != nil {
		_ = cpDB1.Close()
		t.Fatalf("Open CrossProcess #2: %v", err)
	}
	if err := cpDB1.Close(); err != nil {
		_ = cpDB2.Close()
		t.Fatal(err)
	}
	if ro, err := Open(path, roSmallOpt); !errors.Is(err, ErrLocked) {
		if ro != nil {
			_ = ro.Close()
		}
		_ = cpDB2.Close()
		t.Fatalf("ReadOnly Open while second CrossProcess peer still held = %v, want ErrLocked", err)
	}
	if err := cpDB2.Close(); err != nil {
		t.Fatal(err)
	}

	// 4. Stale leftover <path>.lock (even chmod 0444 inside a 0555 directory!)
	// admits N concurrent ReadOnly opens (in-process + subprocesses) with zero
	// false ErrLocked contention and is never modified!
	lockBefore, err := os.ReadFile(path + ".lock")
	if err != nil {
		t.Fatalf("expected leftover <path>.lock after CrossProcess close: %v", err)
	}
	restorePerms := func() {
		_ = os.Chmod(dir, 0o755)
		_ = os.Chmod(path, 0o644)
		_ = os.Chmod(path+".lock", 0o644)
	}
	t.Cleanup(restorePerms)
	if err := os.Chmod(path, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path+".lock", 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}

	const staleROPeers = 16
	staleBarrier := make(chan struct{})
	staleErrs := make(chan error, staleROPeers+2)
	var staleWG sync.WaitGroup
	for i := 0; i < staleROPeers; i++ {
		staleWG.Add(1)
		go func() {
			defer staleWG.Done()
			<-staleBarrier
			h, oerr := Open(path, roSmallOpt)
			if oerr != nil {
				staleErrs <- oerr
				return
			}
			verr := verifyOracle(h, oracle)
			cerr := h.Close()
			if verr != nil {
				staleErrs <- verr
			} else if cerr != nil {
				staleErrs <- cerr
			}
		}()
	}
	for s := 0; s < 2; s++ {
		staleWG.Add(1)
		go func() {
			defer staleWG.Done()
			<-staleBarrier
			cmd, inW, outFile, outR, serr := spawnSubproc("hold-ro")
			if serr != nil {
				staleErrs <- serr
				return
			}
			line, rerr := outR.ReadString('\n')
			_ = inW.Close()
			werr := cmd.Wait()
			_ = outFile.Close()
			if rerr != nil || strings.TrimSpace(line) != "held-ro" {
				staleErrs <- fmt.Errorf("subprocess hold-ro over stale .lock = (%q, %v, %v)", line, rerr, werr)
			}
		}()
	}
	close(staleBarrier)
	staleWG.Wait()
	close(staleErrs)
	for serr := range staleErrs {
		t.Fatalf("concurrent ReadOnly Open over 0444 stale <path>.lock failed: %v", serr)
	}
	restorePerms()
	lockAfter, err := os.ReadFile(path + ".lock")
	if err != nil || !bytes.Equal(lockBefore, lockAfter) {
		t.Fatalf("ReadOnly Open mutated stale <path>.lock")
	}

	// 5. Concurrent multi-goroutine 3-mode race: verify mutual-exclusion invariant
	// across SingleProcess, CrossProcess, and ReadOnly at every instant.
	var (
		stateMu  sync.Mutex
		activeSP int
		activeCP int
		activeRO int
		succSP   atomic.Int64
		succCP   atomic.Int64
		succRO   atomic.Int64
	)
	var raceWG sync.WaitGroup
	for g := 0; g < 9; g++ {
		mode := g % 3
		raceWG.Add(1)
		go func(mode int) {
			defer raceWG.Done()
			for iter := 0; iter < 40; iter++ {
				var (
					h   *DB
					err error
				)
				switch mode {
				case 0:
					h, err = Open(path, roSmallOpt)
				case 1:
					h, err = Open(path, Options{MaxSize: 1 << 25})
				case 2:
					h, err = Open(path, cpOpt)
				}
				if err != nil {
					if !errors.Is(err, ErrLocked) {
						t.Errorf("mode %d unexpected open error: %v", mode, err)
						return
					}
					runtime.Gosched()
					continue
				}
				stateMu.Lock()
				switch mode {
				case 0:
					activeRO++
					succRO.Add(1)
					if activeSP > 0 || activeCP > 0 {
						t.Errorf("ReadOnly coexisted with activeSP=%d activeCP=%d", activeSP, activeCP)
					}
				case 1:
					activeSP++
					succSP.Add(1)
					if activeSP > 1 || activeCP > 0 || activeRO > 0 {
						t.Errorf("SingleProcess coexisted with activeSP=%d activeCP=%d activeRO=%d", activeSP, activeCP, activeRO)
					}
				case 2:
					activeCP++
					succCP.Add(1)
					if activeSP > 0 || activeRO > 0 {
						t.Errorf("CrossProcess coexisted with activeSP=%d activeRO=%d", activeSP, activeRO)
					}
				}
				stateMu.Unlock()

				_ = h.View(func(tx *Tx) error {
					tr, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					_, _, err = tr.Get([]byte("k/00050"))
					return err
				})

				// Decrement active count BEFORE Close releases the OS lock so a
				// peer waking inside h.Close() never observes a stale test count.
				stateMu.Lock()
				switch mode {
				case 0:
					activeRO--
				case 1:
					activeSP--
				case 2:
					activeCP--
				}
				stateMu.Unlock()

				if cerr := h.Close(); cerr != nil {
					t.Errorf("mode %d Close: %v", mode, cerr)
					return
				}
			}
		}(mode)
	}
	raceWG.Wait()
	if succRO.Load()+succSP.Load()+succCP.Load() == 0 {
		t.Fatal("zero successful opens in concurrent 3-mode race")
	}
}

func TestHelperReadOnlyLockWorker(t *testing.T) {
	path := os.Getenv("PANDO_RO_HELPER_PATH")
	mode := os.Getenv("PANDO_RO_HELPER_MODE")
	if path == "" {
		t.Skip("subprocess helper only")
	}
	cpOpt := Options{CrossProcess: &CrossProcessOptions{MaxReaders: 8, RetryInterval: 5 * time.Millisecond}}
	switch mode {
	case "hold-ro":
		db, err := Open(path, Options{ReadOnly: true})
		if err != nil {
			_, _ = fmt.Fprintf(os.Stdout, "err: %v\n", err)
			os.Exit(2)
		}
		_, _ = os.Stdout.WriteString("held-ro\n")
		var b [1]byte
		_, _ = os.Stdin.Read(b[:])
		_ = db.Close()
		os.Exit(0)
	case "probe-ro":
		db, err := Open(path, Options{ReadOnly: true})
		if errors.Is(err, ErrLocked) {
			_, _ = os.Stdout.WriteString("err-locked\n")
			os.Exit(0)
		}
		if db != nil {
			_ = db.Close()
		}
		_, _ = fmt.Fprintf(os.Stdout, "got: %v\n", err)
		os.Exit(0)
	case "probe-sp":
		db, err := Open(path, Options{})
		if errors.Is(err, ErrLocked) {
			_, _ = os.Stdout.WriteString("err-locked\n")
			os.Exit(0)
		}
		if db != nil {
			_ = db.Close()
		}
		_, _ = fmt.Fprintf(os.Stdout, "got: %v\n", err)
		os.Exit(0)
	case "probe-cp":
		db, err := Open(path, cpOpt)
		if errors.Is(err, ErrLocked) {
			_, _ = os.Stdout.WriteString("err-locked\n")
			os.Exit(0)
		}
		if db != nil {
			_ = db.Close()
		}
		_, _ = fmt.Fprintf(os.Stdout, "got: %v\n", err)
		os.Exit(0)
	}
}
