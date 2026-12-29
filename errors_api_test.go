package pando

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// nonComparableErr is a non-comparable dynamic error type used to ensure
// translateErr never panics on uncomparable concrete error values.
type nonComparableErr []byte

func (e nonComparableErr) Error() string { return string(e) }

func TestPublicSentinelErrorsAndTranslation(t *testing.T) {
	allSentinels := []Error{
		ErrClosed,
		ErrFaulted,
		ErrCorrupt,
		ErrDigest,
		ErrStructure,
		ErrLocked,
		ErrNoSpace,
		ErrMaxSize,
		ErrInvalidKey,
		ErrReadersFull,
		ErrReadOnly,
		ErrOutOfScope,
		ErrTreeNotFound,
		ErrTreeExists,
		ErrSnapshotClosed,
		ErrUnsorted,
		ErrCursorInvalidated,
	}
	seen := make(map[string]bool, len(allSentinels))
	for _, s := range allSentinels {
		msg := s.Error()
		if !strings.HasPrefix(msg, "pando: ") {
			t.Fatalf("sentinel %q lacks %q prefix", msg, "pando: ")
		}
		if seen[msg] {
			t.Fatalf("duplicate sentinel message %q", msg)
		}
		seen[msg] = true
		if s == ErrDigest || s == ErrStructure {
			if !errors.Is(s, ErrCorrupt) {
				t.Fatalf("%q must unwrap to ErrCorrupt", s)
			}
		} else if s != ErrCorrupt {
			if errors.Is(s, ErrCorrupt) {
				t.Fatalf("%q must not unwrap to ErrCorrupt", s)
			}
		}
	}
	if errors.Is(ErrCorrupt, ErrDigest) || errors.Is(ErrCorrupt, ErrStructure) {
		t.Fatal("ErrCorrupt must not match ErrDigest or ErrStructure")
	}

	if translateErr(nil) != nil {
		t.Fatal("translateErr(nil) != nil")
	}
	callerErr := errors.New("caller error")
	if translateErr(callerErr) != callerErr {
		t.Fatal("translateErr modified unrelated caller error")
	}
	// Non-comparable dynamic error must not panic and must pass through untouched.
	dynErr := nonComparableErr("custom")
	if got := translateErr(dynErr); got == nil || got.Error() != "custom" {
		t.Fatalf("translateErr(nonComparableErr) = %v, want custom", got)
	}

	// Bare internal sentinels translate directly to public Error constants.
	bareCases := []struct {
		in   error
		want Error
	}{
		{pager.ErrFaulted, ErrFaulted},
		{pager.ErrLocked, ErrLocked},
		{pager.ErrNoSpace, ErrNoSpace},
		{pager.ErrMaxSize, ErrMaxSize},
		{pager.ErrInvalidKey, ErrInvalidKey},
		{pager.ErrReadersFull, ErrReadersFull},
		{pager.ErrReadOnly, ErrReadOnly},
		{node.ErrCorrupt, ErrCorrupt},
		{node.ErrDigest, ErrDigest},
		{node.ErrStructure, ErrStructure},
		{tree.ErrUnsorted, ErrUnsorted},
		{tree.ErrCursorInvalidated, ErrCursorInvalidated},
		{tree.ErrReadOnly, ErrReadOnly},
	}
	for _, tc := range bareCases {
		got := translateErr(tc.in)
		if got != tc.want {
			t.Fatalf("translateErr(%T %v) = %T(%v), want %T(%v)", tc.in, tc.in, got, got, tc.want, tc.want)
		}
		if translateErr(got) != got {
			t.Fatalf("translateErr not idempotent on bare %v", got)
		}
		if errors.Is(got, errors.New(tc.want.Error())) {
			t.Fatalf("errors.Is(%v, errors.New(%q)) unexpectedly true", got, tc.want.Error())
		}
	}

	// Wrapped combined errors preserve all public sentinels, original text, errors.As, and stdlib causes.
	combined := fmt.Errorf("%w: %w: %w", pager.ErrFaulted, pager.ErrNoSpace, syscall.ENOSPC)
	gotCombined := translateErr(combined)
	if gotCombined.Error() != combined.Error() {
		t.Fatalf("wrapped message changed: got %q want %q", gotCombined.Error(), combined.Error())
	}
	if !errors.Is(gotCombined, ErrFaulted) || !errors.Is(gotCombined, ErrNoSpace) || !errors.Is(gotCombined, syscall.ENOSPC) {
		t.Fatalf("combined translation lost target: %v", gotCombined)
	}
	var asPub Error
	if !errors.As(gotCombined, &asPub) || asPub != ErrFaulted {
		t.Fatalf("errors.As(gotCombined, &Error) = (%v, %q), want (true, ErrFaulted)", asPub != "", asPub)
	}
	if errors.Is(gotCombined, ErrCorrupt) {
		t.Fatalf("space+fault error unexpectedly matched ErrCorrupt: %v", gotCombined)
	}
	if translateErr(gotCombined) != gotCombined {
		t.Fatal("translateErr was not idempotent on wrapped error")
	}

	// Wrapped bare node.ErrCorrupt (without ErrDigest or ErrStructure) translates to ErrCorrupt alone.
	bareCorrupt := translateErr(fmt.Errorf("corrupt root: %w", node.ErrCorrupt))
	if !errors.Is(bareCorrupt, ErrCorrupt) || errors.Is(bareCorrupt, ErrDigest) || errors.Is(bareCorrupt, ErrStructure) {
		t.Fatalf("wrapped bare node.ErrCorrupt translation wrong: %v", bareCorrupt)
	}

	// DigestError, StructError, and joined Digest+Structure.
	dig := translateErr(fmt.Errorf("read page 7: %w", node.DigestError("page")))
	if !errors.Is(dig, ErrDigest) || !errors.Is(dig, ErrCorrupt) || errors.Is(dig, ErrStructure) {
		t.Fatalf("DigestError translation wrong: %v", dig)
	}
	str := translateErr(fmt.Errorf("decode: %w", node.StructError("short frame")))
	if !errors.Is(str, ErrStructure) || !errors.Is(str, ErrCorrupt) || errors.Is(str, ErrDigest) {
		t.Fatalf("StructError translation wrong: %v", str)
	}
	digAndStr := translateErr(errors.Join(node.ErrDigest, node.ErrStructure))
	if !errors.Is(digAndStr, ErrDigest) || !errors.Is(digAndStr, ErrStructure) || !errors.Is(digAndStr, ErrCorrupt) {
		t.Fatalf("joined Digest+Structure translation wrong: %v", digAndStr)
	}
	both := translateErr(errors.Join(pager.ErrReadOnly, tree.ErrReadOnly, fs.ErrNotExist))
	if !errors.Is(both, ErrReadOnly) || !errors.Is(both, fs.ErrNotExist) {
		t.Fatalf("joined ReadOnly+ErrNotExist translation wrong: %v", both)
	}

	// Joining every translatable internal sentinel simultaneously exercises matched[11] capacity.
	allJoined := translateErr(errors.Join(
		pager.ErrFaulted,
		pager.ErrLocked,
		pager.ErrNoSpace,
		pager.ErrMaxSize,
		pager.ErrInvalidKey,
		pager.ErrReadersFull,
		pager.ErrReadOnly,
		tree.ErrReadOnly,
		tree.ErrUnsorted,
		tree.ErrCursorInvalidated,
		node.ErrDigest,
		node.ErrStructure,
		node.ErrCorrupt,
	))
	for _, want := range []Error{
		ErrFaulted, ErrLocked, ErrNoSpace, ErrMaxSize, ErrInvalidKey,
		ErrReadersFull, ErrReadOnly, ErrUnsorted, ErrCursorInvalidated,
		ErrDigest, ErrStructure, ErrCorrupt,
	} {
		if !errors.Is(allJoined, want) {
			t.Fatalf("allJoined missing %q", want)
		}
	}

	// End-to-end Cursor.Err() surfaces ErrCursorInvalidated directly on tree mutation.
	db, err := Create("", Options{Memory: true}, func(tx *Tx) error {
		tr, err := tx.CreateTree("items", TreeConfig{})
		if err != nil {
			return err
		}
		if err := tr.Put([]byte("a"), []byte("1")); err != nil {
			return err
		}
		return tr.Put([]byte("b"), []byte("2"))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("items")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		if !c.First() {
			return fmt.Errorf("First failed: %v", c.Err())
		}
		if err := tr.Put([]byte("c"), []byte("3")); err != nil {
			return err
		}
		if c.Next() {
			return errors.New("cursor stayed valid after tree mutation")
		}
		if c.Err() != ErrCursorInvalidated || !errors.Is(c.Err(), ErrCursorInvalidated) {
			return fmt.Errorf("cursor.Err() = %T(%v), want ErrCursorInvalidated", c.Err(), c.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// End-to-end ErrUnsorted via Tree.Load.
	err = db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("items")
		if err != nil {
			return err
		}
		n := 0
		return tr.Load(func() ([]byte, []byte, bool, error) {
			n++
			switch n {
			case 1:
				return []byte("b"), []byte("1"), true, nil
			case 2:
				return []byte("a"), []byte("2"), true, nil
			default:
				return nil, nil, false, nil
			}
		})
	})
	if !errors.Is(err, ErrUnsorted) {
		t.Fatalf("unsorted Load = %v, want ErrUnsorted", err)
	}
}

func TestNodeSizeHelpersAndConfigRoundTrip(t *testing.T) {
	wantBytes := []struct {
		sz   NodeSize
		want int
	}{
		{Node4KiB, 4096},
		{Node8KiB, 8192},
		{Node16KiB, 16384},
		{Node32KiB, 32768},
		{Node64KiB, 65536},
		{NodeSize(5), 0},
		{NodeSize(255), 0},
	}
	for _, tc := range wantBytes {
		if got := tc.sz.Bytes(); got != tc.want {
			t.Fatalf("NodeSize(%d).Bytes() = %d, want %d", tc.sz, got, tc.want)
		}
	}

	path := filepath.Join(t.TempDir(), "nodesize.pando")
	db, err := Create(path, Options{}, func(tx *Tx) error {
		if _, err := tx.CreateTree("invalid", TreeConfig{NodeSize: NodeSize(5)}); err == nil {
			return errors.New("CreateTree accepted invalid NodeSize(5)")
		}
		for _, sz := range []NodeSize{Node4KiB, Node8KiB, Node16KiB, Node32KiB, Node64KiB} {
			tr, err := tx.CreateTree(fmt.Sprintf("n%d", sz), TreeConfig{NodeSize: sz})
			if err != nil {
				return err
			}
			if got := tr.Config().NodeSize; got != sz {
				return fmt.Errorf("Create Config.NodeSize = %d, want %d", got, sz)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		for _, sz := range []NodeSize{Node4KiB, Node8KiB, Node16KiB, Node32KiB, Node64KiB} {
			tr, err := tx.Tree(fmt.Sprintf("n%d", sz))
			if err != nil {
				return err
			}
			if got := tr.Config().NodeSize; got != sz {
				return fmt.Errorf("reopened Config.NodeSize = %d, want %d", got, sz)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointContextCancellationAndPrecedence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ckptctx.pando")
	db, err := Create(path, Options{Anchored: true, writeQueueCap: 4}, func(tx *Tx) error {
		for _, name := range []string{"t", "t2"} {
			if _, err := tx.CreateTree(name, TreeConfig{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	anchorSeq := func() uint64 {
		t.Helper()
		seq, err := db.p.ReadDurableSeq()
		if err != nil {
			t.Fatalf("ReadDurableSeq: %v", err)
		}
		return seq
	}

	// Produce an un-anchored commit in Anchored mode.
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		return tr.Put([]byte("k0"), []byte("v0"))
	}); err != nil {
		t.Fatal(err)
	}
	anchorBefore := anchorSeq()
	if cur := db.committed.Load().Seq(); cur <= anchorBefore {
		t.Fatalf("expected un-anchored commit: seq=%d anchor=%d", cur, anchorBefore)
	}

	// Pre-canceled and expired contexts return ctx.Err() without advancing the anchor.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := db.Checkpoint(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled CheckpointContext = %v, want context.Canceled", err)
	}
	dlCtx, dlCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer dlCancel()
	if err := db.Checkpoint(dlCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired CheckpointContext = %v, want context.DeadlineExceeded", err)
	}
	if got := anchorSeq(); got != anchorBefore {
		t.Fatalf("canceled CheckpointContext advanced anchor from %d to %d", anchorBefore, got)
	}

	// Co-batched Update + CheckpointContext where CheckpointContext cancels while the
	// co-batched Update is running: Update commits, CheckpointContext returns
	// context.Canceled, and the durable anchor MUST NOT advance (exercises claimUpdate
	// right before db.p.Checkpoint inside runBatch).
	release, stalled := stallCommitter(db)
	coStarted := make(chan struct{})
	coRelease := make(chan struct{})
	coUpdateErr := make(chan error, 1)
	go func() {
		coUpdateErr <- db.Update(context.Background(), func(tx *Tx) error {
			close(coStarted)
			<-coRelease
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte("k1"), []byte("v1"))
		})
	}()
	coCtx, coCancel := context.WithCancel(context.Background())
	coCkptErr := make(chan error, 1)
	go func() {
		coCkptErr <- db.Checkpoint(coCtx)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for db.WritePressure().Backlog < 3 {
		if time.Now().After(deadline) {
			release()
			close(coRelease)
			t.Fatal("co-batched Update + CheckpointContext did not enqueue behind stall")
		}
		time.Sleep(time.Millisecond)
	}
	release()
	<-stalled
	<-coStarted
	// Cancel CheckpointContext while the co-batched Update is mid-execution (before
	// commit/checkpoint phase).
	coCancel()
	select {
	case err := <-coCkptErr:
		if !errors.Is(err, context.Canceled) {
			close(coRelease)
			t.Fatalf("co-batched canceled CheckpointContext = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		close(coRelease)
		t.Fatal("co-batched canceled CheckpointContext did not return promptly")
	}
	close(coRelease)
	if err := <-coUpdateErr; err != nil {
		t.Fatalf("co-batched Update failed: %v", err)
	}
	if got := anchorSeq(); got != anchorBefore {
		t.Fatalf("co-batched canceled CheckpointContext advanced anchor from %d to %d", anchorBefore, got)
	}

	// Live cancelable context (ctx.Done() != nil) executes db.p.Checkpoint and
	// advances durable meta seq BEFORE Close.
	liveCtx, liveCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer liveCancel()
	if err := db.Checkpoint(liveCtx); err != nil {
		t.Fatalf("live cancelable CheckpointContext = %v", err)
	}
	if got, want := anchorSeq(), db.committed.Load().Seq(); got != want {
		t.Fatalf("live cancelable CheckpointContext anchor = %d, want committed seq %d", got, want)
	}
	if err := db.Checkpoint(context.Background()); err != nil {
		t.Fatalf("Background CheckpointContext = %v", err)
	}
	if err := db.Checkpoint(nil); err != nil {
		t.Fatalf("nil-ctx CheckpointContext = %v", err)
	}

	// Co-batched parallel UpdateScoped + two CheckpointContexts (one canceled, one live):
	// live one anchors the parallel batch and returns nil, canceled one returns context.Canceled.
	rel2, st2 := stallCommitter(db)
	pErr1 := make(chan error, 1)
	pErr2 := make(chan error, 1)
	cLiveErr := make(chan error, 1)
	cCancErr := make(chan error, 1)
	pLiveCtx, pLiveCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer pLiveCancel()
	pCancCtx, pCancCancel := context.WithCancel(context.Background())
	go func() {
		pErr1 <- db.UpdateScoped(context.Background(), []string{"t"}, func(tx *Tx) error {
			tr, err := tx.Tree("t")
			if err != nil {
				return err
			}
			return tr.Put([]byte("k"), []byte("v"))
		})
	}()
	go func() {
		pErr2 <- db.UpdateScoped(context.Background(), []string{"t2"}, func(tx *Tx) error {
			tr, err := tx.Tree("t2")
			if err != nil {
				return err
			}
			return tr.Put([]byte("k2"), []byte("v2"))
		})
	}()
	go func() { cLiveErr <- db.Checkpoint(pLiveCtx) }()
	go func() { cCancErr <- db.Checkpoint(pCancCtx) }()
	deadline = time.Now().Add(5 * time.Second)
	for db.WritePressure().Backlog < 5 {
		if time.Now().After(deadline) {
			rel2()
			t.Fatal("parallel co-batch did not fill queue")
		}
		time.Sleep(time.Millisecond)
	}
	// Saturate queue with one more CheckpointContext waiter, then cancel it to check WriteWaiters.
	satCtx, satCancel := context.WithCancel(context.Background())
	satErr := make(chan error, 1)
	go func() { satErr <- db.Checkpoint(satCtx) }()
	deadline = time.Now().Add(5 * time.Second)
	for db.WritePressure().Waiters < 1 {
		if time.Now().After(deadline) {
			rel2()
			t.Fatal("saturated CheckpointContext did not block as waiter")
		}
		time.Sleep(time.Millisecond)
	}
	satCancel()
	if err := <-satErr; !errors.Is(err, context.Canceled) {
		rel2()
		t.Fatalf("saturated CheckpointContext = %v, want context.Canceled", err)
	}
	if w := db.WritePressure().Waiters; w != 0 {
		rel2()
		t.Fatalf("WriteWaiters after saturated cancel = %d, want 0", w)
	}
	pCancCancel()
	if err := <-cCancErr; !errors.Is(err, context.Canceled) {
		rel2()
		t.Fatalf("co-batched canceled CheckpointContext = %v, want context.Canceled", err)
	}
	rel2()
	<-st2
	if err := <-pErr1; err != nil {
		t.Fatalf("parallel UpdateScoped t = %v", err)
	}
	if err := <-pErr2; err != nil {
		t.Fatalf("parallel UpdateScoped t2 = %v", err)
	}
	if err := <-cLiveErr; err != nil {
		t.Fatalf("co-batched live CheckpointContext = %v", err)
	}
	if got, want := anchorSeq(), db.committed.Load().Seq(); got != want {
		t.Fatalf("parallel co-batched live CheckpointContext anchor = %d, want %d", got, want)
	}

	// Closed precedence beats canceled context.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(canceledCtx); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed CheckpointContext(canceled) = %v, want ErrClosed", err)
	}

	// ReadOnly precedence beats canceled context, and persisted data survived.
	ro, err := Open(path, Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if err := ro.Checkpoint(canceledCtx); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly CheckpointContext(canceled) = %v, want ErrReadOnly", err)
	}
	if err := ro.View(func(tx *Tx) error {
		tr, err := tx.Tree("t")
		if err != nil {
			return err
		}
		v, ok, err := tr.Get([]byte("k"))
		if err != nil || !ok || string(v) != "v" {
			return fmt.Errorf("got (%q, %v, %v), want (v, true, nil)", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// ErrFaulted precedence over canceled context: queued behind a faulting batch,
	// co-batched with a faulting commit, and on entry after latch.
	t.Run("faulted-precedence", func(t *testing.T) {
		sv := newSimVFS(16 << 20)
		fdb, err := createWithVFS("", Options{MaxSize: 16 << 20, writeQueueCap: 4}, sv, func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = fdb.Close() }()

		inClosure, relClosure := make(chan struct{}), make(chan struct{})
		b1Err := make(chan error, 1)
		go func() {
			b1Err <- fdb.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				close(inClosure)
				<-relClosure
				return tr.Put([]byte("k"), []byte("fault"))
			})
		}()
		<-inClosure

		qCtx, qCancel := context.WithCancel(context.Background())
		qErr := make(chan error, 1)
		go func() { qErr <- fdb.Checkpoint(qCtx) }()
		for fdb.WritePressure().Backlog < 2 {
			time.Sleep(time.Millisecond)
		}

		// Fail the slot barrier (2nd fsync in every-commit mode), latching ErrFaulted.
		sv.SetFsyncGate(1, 1)
		close(relClosure)
		if err := <-b1Err; !errors.Is(err, ErrFaulted) {
			t.Fatalf("faulting commit = %v, want ErrFaulted", err)
		}
		qCancel()
		if err := <-qErr; !errors.Is(err, ErrFaulted) {
			t.Fatalf("queued CheckpointContext behind fault = %v, want ErrFaulted", err)
		}
		if err := fdb.Checkpoint(canceledCtx); !errors.Is(err, ErrFaulted) {
			t.Fatalf("entry CheckpointContext(canceled) on faulted DB = %v, want ErrFaulted", err)
		}
	})

	t.Run("faulted-precedence-cobatched", func(t *testing.T) {
		sv := newSimVFS(16 << 20)
		fdb, err := createWithVFS("", Options{MaxSize: 16 << 20, writeQueueCap: 4}, sv, func(tx *Tx) error {
			_, err := tx.CreateTree("t", TreeConfig{})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = fdb.Close() }()

		relStall, stStall := stallCommitter(fdb)
		coIn, coRel := make(chan struct{}), make(chan struct{})
		coUpErr := make(chan error, 1)
		coCtx, coCancel := context.WithCancel(context.Background())
		coCkptErr := make(chan error, 1)
		go func() {
			coUpErr <- fdb.Update(context.Background(), func(tx *Tx) error {
				tr, err := tx.Tree("t")
				if err != nil {
					return err
				}
				close(coIn)
				<-coRel
				return tr.Put([]byte("k"), []byte("fault-cobatch"))
			})
		}()
		go func() { coCkptErr <- fdb.Checkpoint(coCtx) }()
		for fdb.WritePressure().Backlog < 3 {
			time.Sleep(time.Millisecond)
		}
		// Release the stall so Update + CheckpointContext land in the SAME batch.
		relStall()
		<-stStall
		<-coIn
		// Arm the slot-barrier failure (2nd fsync) before Commit runs, then release
		// the closure so Commit latches ErrFaulted before CheckpointContext is claimed.
		sv.SetFsyncGate(1, 1)
		close(coRel)
		if err := <-coUpErr; !errors.Is(err, ErrFaulted) {
			t.Fatalf("co-batched faulting Update = %v, want ErrFaulted", err)
		}
		coCancel()
		if err := <-coCkptErr; !errors.Is(err, ErrFaulted) {
			t.Fatalf("co-batched CheckpointContext with faulting commit = %v, want ErrFaulted", err)
		}
	})

	// CrossProcess writer-lock contention honors CheckpointContext cancellation.
	cpPath := filepath.Join(t.TempDir(), "cp-ckpt.pando")
	cpOpt := Options{CrossProcess: &CrossProcessOptions{RetryInterval: 5 * time.Millisecond}}
	h1, err := Create(cpPath, cpOpt, func(tx *Tx) error {
		_, err := tx.CreateTree("t", TreeConfig{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h1.Close()
	h2, err := Open(cpPath, cpOpt)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()

	rel1, st1 := stallCommitter(h1)
	defer func() {
		rel1()
		<-st1
	}()
	cpCtx, cpCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cpCancel()
	if err := h2.Checkpoint(cpCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CrossProcess contended CheckpointContext = %v, want context.DeadlineExceeded", err)
	}
}

func TestPostReleaseTxAndTreeConfigPanic(t *testing.T) {
	panicked := func(fn func()) (p bool) {
		defer func() { p = recover() != nil }()
		fn()
		return false
	}

	db, err := Create("", Options{Memory: true}, func(tx *Tx) error {
		_, err := tx.CreateTree("keep", TreeConfig{NodeSize: Node8KiB})
		if err != nil {
			return err
		}
		_, err = tx.CreateTree("drop", TreeConfig{NodeSize: Node16KiB})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var releasedWriteTx *Tx
	var releasedWriteTree *Tree
	var droppedTree *Tree
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("keep")
		if err != nil {
			return err
		}
		dtr, err := tx.Tree("drop")
		if err != nil {
			return err
		}
		if err := tx.DropTree("drop"); err != nil {
			return err
		}
		if !panicked(func() { _ = dtr.Config() }) {
			return errors.New("dropped Tree.Config() did not panic")
		}
		releasedWriteTx = tx
		releasedWriteTree = tr
		droppedTree = dtr
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var releasedViewTx *Tx
	var releasedViewTree *Tree
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("keep")
		if err != nil {
			return err
		}
		releasedViewTx = tx
		releasedViewTree = tr
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		tx   *Tx
		tr   *Tree
	}{
		{"update", releasedWriteTx, releasedWriteTree},
		{"view", releasedViewTx, releasedViewTree},
	} {
		if !panicked(func() { _ = tc.tx.Seq() }) {
			t.Fatalf("released %s Tx.Seq() did not panic", tc.name)
		}
		if !panicked(func() { _, _ = tc.tx.CreateTree("x", TreeConfig{}) }) {
			t.Fatalf("released %s Tx.CreateTree() did not panic", tc.name)
		}
		if !panicked(func() { _ = tc.tx.DropTree("keep") }) {
			t.Fatalf("released %s Tx.DropTree() did not panic", tc.name)
		}
		if !panicked(func() { _, _ = tc.tx.DropTreeLenient("keep") }) {
			t.Fatalf("released %s Tx.DropTreeLenient() did not panic", tc.name)
		}
		if !panicked(func() { _ = tc.tr.Config() }) {
			t.Fatalf("released %s Tree.Config() did not panic", tc.name)
		}
	}
	if !panicked(func() { _ = droppedTree.Config() }) {
		t.Fatal("dropped Tree.Config() did not panic after closure")
	}
}

func TestWarmWriteCatalogReusesUnitCounters(t *testing.T) {
	// Exercise both Tier 1 (slice, <= 32 trees) and Tier 2 (HAMT, > 32 trees):
	// reopen and clear db.cat -> View warms db.cat from cold with units == nil ->
	// Update opens View-warmed trees read-only alongside a sibling public-API
	// write (keeping units == nil and omitting 0-unit TreeUnits entries for the
	// read-only trees) -> a dirty empty public-API write (empty Load keeping
	// rec.Root == 0 unchanged) installs counters and advanceCatalog upgrades
	// units from nil to non-nil across both catalog tiers.
	for _, treeCount := range []int{4, 36} {
		t.Run(fmt.Sprintf("trees=%d", treeCount), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cat-units.pando")
			db, err := Create(path, Options{}, func(tx *Tx) error {
				for i := range treeCount {
					if _, err := tx.CreateTree(fmt.Sprintf("t%02d", i), TreeConfig{}); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			// After Create, all entries already carry cached non-nil units pointers.
			cat := db.cat.Load()
			if cat == nil {
				t.Fatal("expected populated catalog after Create")
			}
			ent0 := cat.lookup("t00")
			if ent0 == nil || ent0.units == nil {
				t.Fatalf("catalog entry t00 missing cached units after Create: %+v", ent0)
			}
			// Concurrent read-path publishCatEntry with units==nil must not clear cached units.
			db.publishCatEntry(cat.seq, "t00", catEntry{
				rec:    ent0.rec,
				cfg:    ent0.cfg,
				leaf:   ent0.leaf,
				branch: ent0.branch,
				bb:     ent0.bb,
			})
			if after := db.cat.Load().lookup("t00"); after == nil || after.units != ent0.units {
				t.Fatal("publishCatEntry cleared cached units for t00")
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			// Reopen and clear the verify-seeded catalog so View warms every tree
			// into db.cat from cold with units == nil.
			db, err = Open(path, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.cat.Store(nil)
			if err := db.View(func(tx *Tx) error {
				for i := range treeCount {
					if _, err := tx.Tree(fmt.Sprintf("t%02d", i)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if ent := db.cat.Load().lookup("t00"); ent == nil || ent.units != nil {
				t.Fatalf("cold View-warmed entry t00 = %+v, want non-nil entry with nil units", ent)
			}

			// Pure read-only opens inside a write transaction (committed via a
			// public-API write on sibling t02) keep units == nil in db.cat and
			// omit 0-unit entries for the read-only trees from TreeStats.
			if err := db.Update(context.Background(), func(tx *Tx) error {
				if _, err := tx.Tree("t00"); err != nil {
					return err
				}
				if _, err := tx.Tree("t01"); err != nil {
					return err
				}
				t02, err := tx.Tree("t02")
				if err != nil {
					return err
				}
				return t02.Put([]byte("k"), []byte("v"))
			}); err != nil {
				t.Fatal(err)
			}
			for _, roName := range []string{"t00", "t01"} {
				if roEnt := db.cat.Load().lookup(roName); roEnt == nil || roEnt.units != nil {
					t.Fatalf("read-only write-tx open polluted catalog units for %s (trees=%d): %+v", roName, treeCount, roEnt)
				}
			}
			roStats := db.TreeStats()
			if _, ok := roStats.TreeUnits["t00"]; ok {
				t.Fatalf("read-only write-tx open polluted TreeUnits for t00: %v", roStats.TreeUnits)
			}
			if _, ok := roStats.TreeUnits["t01"]; ok {
				t.Fatalf("read-only write-tx open polluted TreeUnits for t01: %v", roStats.TreeUnits)
			}
			if roStats.TreeUnits["t02"] == 0 || len(roStats.TreeUnits) != 1 {
				t.Fatalf("TreeUnits after sibling t02 write = %v, want only non-zero t02", roStats.TreeUnits)
			}

			// Empty public-API bulk loads on t00 and t01 mark them dirty while
			// allocating 0 units and keeping rec.Root == 0 unchanged
			// (catEntrySpecEqual == true && catEntryEqual == false), installing
			// their counters and upgrading both Tier 1 slice and Tier 2 HAMT
			// catalog entries from units == nil to units != nil.
			emptyStream := func() ([]byte, []byte, bool, error) { return nil, nil, false, nil }
			if err := db.Update(context.Background(), func(tx *Tx) error {
				tr0, err := tx.Tree("t00")
				if err != nil {
					return err
				}
				tr1, err := tx.Tree("t01")
				if err != nil {
					return err
				}
				if err := tr0.Load(emptyStream); err != nil {
					return err
				}
				return tr1.Load(emptyStream)
			}); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"t00", "t01"} {
				upgraded := db.cat.Load().lookup(name)
				if upgraded == nil || upgraded.units == nil {
					t.Fatalf("advanceCatalog failed to upgrade units for %s (trees=%d): %+v", name, treeCount, upgraded)
				}
			}
			emptyDirtyStats := db.TreeStats()
			for _, name := range []string{"t00", "t01"} {
				if u, ok := emptyDirtyStats.TreeUnits[name]; !ok || u != 0 {
					t.Fatalf("TreeUnits[%q] after empty Load = (%d, %v), want (0, true)", name, u, ok)
				}
			}

			// Parallel disjoint UpdateScoped batches reuse cached counters and attribute per tree.
			targets := []string{"t00", "t01", "t02"}
			errCh := make(chan error, len(targets))
			for _, name := range targets {
				go func(treeName string) {
					errCh <- db.UpdateScoped(context.Background(), []string{treeName}, func(tx *Tx) error {
						tr, err := tx.Tree(treeName)
						if err != nil {
							return err
						}
						for i := range 30 {
							if err := tr.Put(fmt.Appendf(nil, "k%03d", i), []byte("value")); err != nil {
								return err
							}
						}
						return nil
					})
				}(name)
			}
			for range targets {
				if err := <-errCh; err != nil {
					t.Fatal(err)
				}
			}

			st := db.TreeStats()
			for _, name := range targets {
				if st.TreeUnits[name] == 0 {
					t.Fatalf("expected non-zero TreeUnits for %q, got %v", name, st.TreeUnits)
				}
				if st.TreeUnits[name] != st.TreeUnitKinds[name].Total() {
					t.Fatalf("TreeUnits[%q]=%d != TreeUnitKinds.Total()=%d", name, st.TreeUnits[name], st.TreeUnitKinds[name].Total())
				}
			}
		})
	}
}
