package pando

import (
	"context"
	"encoding/binary"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/zeebo/xxh3"
)

// openOrCreate is the fixtures' store: a fresh file — an empty
// injected vfs, or a missing path — is created with no initializer,
// anything else opened. The tests' convenience over the two verbs,
// whose own contracts (Open never creates, Create refuses what
// exists) their own tests pin.
func openOrCreate(path string, opt Options) (*DB, error) {
	return openOrCreateWithVFS(path, opt, nil)
}

func openOrCreateWithVFS(path string, opt Options, vfs pager.VFS) (*DB, error) {
	if vfs != nil {
		size, err := vfs.Size()
		if err != nil {
			return nil, err
		}
		if size == 0 {
			return createWithVFS(path, opt, vfs, nil)
		}
		return openWithVFS(path, opt, vfs)
	}
	if opt.Memory {
		return Create(path, opt, nil)
	}
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return Create(path, opt, nil)
	}
	return Open(path, opt)
}

func openTemp(t *testing.T, opt Options) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db.pando")
	db, err := Create(path, opt, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

// mutateDiskFrame reads an n-unit frame at firstUnit from a closed store file,
// authenticates/decrypts it (when encrypted), lets fn mutate the plaintext
// payload in place, re-computes its XXH3 frame digest or XAES-256-GCM AEAD
// trailer, and writes it back to disk so structural invariants can be tested
// across plain, checksummed, and encrypted stores without tripping digest checks.
func mutateDiskFrame(t *testing.T, path string, opt Options, firstUnit node.UnitID, unitCount int, fn func(plain []byte)) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	frameBytes := unitCount * UnitSize
	off := int(firstUnit) * UnitSize
	src := raw[off : off+frameBytes]

	if len(opt.EncryptionKey) > 0 {
		_, _, ciph, err := file.RecoverStore(
			raw[:file.EncryptedSlotSize],
			raw[file.SlotBOffset:file.SlotBOffset+file.EncryptedSlotSize],
			opt.EncryptionKey,
		)
		if err != nil {
			t.Fatalf("RecoverStore: %v", err)
		}
		plain := make([]byte, frameBytes)
		if err := ciph.OpenFrame(plain, src, uint64(firstUnit), uint32(unitCount)); err != nil {
			t.Fatalf("OpenFrame(%d+%d): %v", firstUnit, unitCount, err)
		}
		fn(plain)
		sealed := make([]byte, frameBytes)
		if err := ciph.SealFrame(sealed, plain, uint64(firstUnit), uint32(unitCount)); err != nil {
			t.Fatalf("SealFrame(%d+%d): %v", firstUnit, unitCount, err)
		}
		copy(src, sealed)
	} else {
		fn(src)
		if !opt.NoChecksums {
			d := xxh3.Hash(src[:frameBytes-8])
			binary.LittleEndian.PutUint64(src[frameBytes-8:], d)
		}
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

// rotAt writes b into the closed-or-open store's unit at off through
// the file: the mapping is shared, so an open store reads the rot too,
// while its per-open verification cache still answers sound.
func rotAt(t *testing.T, path string, unit node.UnitID, off int, b []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(b, int64(unit)*4096+int64(off)); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// stallCommitter occupies the committer with an update that waits
// for release: everything submitted after it queues behind it.
// Returns once the stall is running; stalled closes when the stall
// update has returned.
func stallCommitter(db *DB) (release func(), stalled <-chan struct{}) {
	started := make(chan struct{})
	gate := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = db.Update(context.Background(), func(*Tx) error {
			close(started)
			<-gate
			return nil
		})
	}()
	<-started
	var once sync.Once
	return func() { once.Do(func() { close(gate) }) }, done
}

// runCoBatched queues fns behind a stalled committer one at a time,
// waiting until each enters db.writeq before starting the next so all
// fns land in a single batch in exact arrival order.
func runCoBatched(t *testing.T, db *DB, fns []func() error) {
	t.Helper()
	if len(fns) > cap(db.writeq) {
		t.Fatalf("runCoBatched: %d closures exceeds writeq capacity %d", len(fns), cap(db.writeq))
	}
	batches := db.Stats().Batches
	release, stalled := stallCommitter(db)
	defer func() {
		release()
		<-stalled
	}()
	var wg sync.WaitGroup
	wg.Add(len(fns))
	for i, fn := range fns {
		go func(fn func() error) {
			defer wg.Done()
			if err := fn(); err != nil {
				t.Error(err)
			}
		}(fn)
		deadline := time.Now().Add(5 * time.Second)
		for len(db.writeq) < i+1 {
			if time.Now().After(deadline) {
				t.Fatalf("runCoBatched: timed out waiting for closure %d/%d to enter writeq (len=%d)", i+1, len(fns), len(db.writeq))
			}
			runtime.Gosched()
		}
	}
	release()
	<-stalled
	wg.Wait()
	if got := db.Stats().Batches - batches; got != 2 {
		t.Fatalf("runCoBatched: expected 2 batches (1 stall + 1 co-batched), got %d", got)
	}
}

// runCoScoped queues the given scoped updates so they land in one
// batch in exact arrival order via runCoBatched, returning true when
// the batch partitioned into parallel worker groups.
func runCoScoped(t *testing.T, db *DB, fns []func() error) bool {
	t.Helper()
	pb := db.Stats().ParallelBatches
	runCoBatched(t, db, fns)
	return db.Stats().ParallelBatches > pb
}

// assertScrubClean runs a full Scrub on db and fails t if Scrub returns an
// error or reports any fault.
func assertScrubClean(t testFataller, db *DB) {
	t.Helper()
	rep, err := db.Scrub(context.Background())
	if err != nil || len(rep.Faults) != 0 {
		t.Fatalf("Scrub: err=%v faults=%v", err, rep.Faults)
	}
}
