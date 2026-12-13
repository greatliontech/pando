package tree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/greatliontech/pando/internal/node"
)

func TestCursorMidWindowPoisonSetRootResetBoundAndEncryptedWalkScrub(t *testing.T) {
	// 1. Mid-leaf window (0 < c.idx < c.plainWin) cursor invalidation when t poisons
	// without advancing low gen bits ((c.gen ^ c.t.gen) == genPoisonBit), plus post-poison SetRoot!
	for _, buffered := range []bool{false, true} {
		mode := "plain"
		var branch Branch = node.BranchPlain{}
		if buffered {
			mode = "buffered"
			branch = node.BranchBuffered{}
		}
		t.Run("poison-cursor/"+mode, func(t *testing.T) {
			cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true, SpillDepth: 1}
			m := newMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, branch, 0, m, nil)
			// Insert enough keys to span multiple leaves and populate a >= 4-entry restart group.
			for i := 0; i < 120; i++ {
				k := fmt.Appendf(nil, "k/%04d", i)
				v := fmt.Appendf(nil, "v/%04d", i)
				if err := tr.Put(k, v); err != nil {
					t.Fatal(err)
				}
			}
			savedRoot := tr.Root()
			m.commitAll()
			tr = NewWriter(cfg, node.LeafInterleaved{}, branch, savedRoot, m, nil)

			// Position two cursors mid-window (index >= 1 inside a multi-entry leaf/merge run).
			cFwd := tr.Cursor()
			if !cFwd.First() || !cFwd.Next() {
				t.Fatal("failed to position cFwd at entry 1")
			}
			cRev := tr.Cursor()
			if !cRev.First() || !cRev.Next() || !cRev.Next() {
				t.Fatal("failed to position cRev at entry 2")
			}
			if !cFwd.Valid() || !cRev.Valid() || string(cFwd.Key()) != "k/0001" || string(cRev.Key()) != "k/0002" {
				t.Fatalf("unexpected pre-poison cursor keys: %q %q", cFwd.Key(), cRev.Key())
			}

			// Inject a judge fault on savedRoot so Drop() fails mid-walk before reaching drop.go's t.gen++,
			// flipping ONLY genPoisonBit on t.gen while leaving low 63 bits unchanged!
			lowGenBefore := tr.gen &^ genPoisonBit
			m.judgeErr = map[node.UnitID]error{savedRoot: fmt.Errorf("injected digest rot: %w", node.ErrStructure)}
			dropErr := tr.Drop()
			if dropErr == nil || tr.Poisoned() == nil {
				t.Fatalf("expected Drop to fail and poison tree, got err=%v poisoned=%v", dropErr, tr.Poisoned())
			}
			if (tr.gen&^genPoisonBit) != lowGenBefore || tr.gen&genPoisonBit == 0 {
				t.Fatalf("expected pure genPoisonBit flip (low=%d -> %d, raw=%#x)", lowGenBefore, tr.gen&^genPoisonBit, tr.gen)
			}

			// Valid(), Key(), Err(), and pre-step Value() must immediately refuse with ErrPoisoned despite standing mid-window!
			if cFwd.Valid() || cFwd.Key() != nil {
				t.Fatalf("mid-window cFwd stayed Valid=%v Key=%q under genPoisonBit", cFwd.Valid(), cFwd.Key())
			}
			if !errors.Is(cFwd.Err(), ErrPoisoned) || errors.Is(cFwd.Err(), ErrCursorInvalidated) {
				t.Fatalf("pre-step cFwd.Err() under genPoisonBit = %v, want ErrPoisoned (not ErrCursorInvalidated)", cFwd.Err())
			}
			if val, verr := cFwd.Value(); val != nil || !errors.Is(verr, ErrPoisoned) {
				t.Fatalf("pre-step cFwd.Value() under genPoisonBit = (%q, %v), want (nil, ErrPoisoned)", val, verr)
			}
			if val, verr := cRev.Value(); val != nil || !errors.Is(verr, ErrPoisoned) {
				t.Fatalf("pre-step cRev.Value() under genPoisonBit = (%q, %v), want (nil, ErrPoisoned)", val, verr)
			}
			// Next() and Prev() must NOT take the in-window fast path (c.gen != c.t.gen due to genPoisonBit),
			// must enter liveSlow, and must latch ErrPoisoned (never ErrCursorInvalidated)!
			if cFwd.Next() {
				t.Fatal("cFwd.Next() succeeded on poisoned tree")
			}
			if !errors.Is(cFwd.Err(), ErrPoisoned) || errors.Is(cFwd.Err(), ErrCursorInvalidated) {
				t.Fatalf("cFwd.Err() = %v, want ErrPoisoned (not ErrCursorInvalidated)", cFwd.Err())
			}
			if _, verr := cFwd.Value(); !errors.Is(verr, ErrPoisoned) {
				t.Fatalf("post-fail cFwd.Value() err = %v, want ErrPoisoned", verr)
			}
			if cRev.Prev() {
				t.Fatal("cRev.Prev() succeeded on poisoned tree")
			}
			if !errors.Is(cRev.Err(), ErrPoisoned) || errors.Is(cRev.Err(), ErrCursorInvalidated) {
				t.Fatalf("cRev.Err() = %v, want ErrPoisoned (not ErrCursorInvalidated)", cRev.Err())
			}

			// Open a cursor WHILE tr is poisoned (captures tr.gen &^ genPoisonBit), clear pager fault,
			// then rewind via SetRoot(savedRoot, false): SetRoot clears poison and increments low gen bits,
			// so the cursor opened during poison fails with ErrCursorInvalidated while fresh reads succeed!
			cDuringPoison := tr.Cursor()
			delete(m.verifyErr, savedRoot)
			delete(m.judgeErr, savedRoot)
			tr.SetRoot(savedRoot, false)
			if tr.Poisoned() != nil || tr.Dirty() {
				t.Fatalf("SetRoot did not clear poison/dirty: poisoned=%v dirty=%v", tr.Poisoned(), tr.Dirty())
			}
			if cDuringPoison.First() || !errors.Is(cDuringPoison.Err(), ErrCursorInvalidated) {
				t.Fatalf("cursor opened during poison after SetRoot = %v, want ErrCursorInvalidated", cDuringPoison.Err())
			}
			gotVal, ok, err := tr.Get([]byte("k/0001"))
			if err != nil || !ok || string(gotVal) != "v/0001" {
				t.Fatalf("Get after SetRoot recovery = (%q, %v, %v)", gotVal, ok, err)
			}
		})
	}

	// 2. Direct ResetReader stale-InlineT recomputation + ResetReaderBound / ResetWriterBound handle reuse.
	t.Run("reset-bound-reuse", func(t *testing.T) {
		m := newMemPager()
		var handle Tree

		// Passing mismatched LeafType/BranchType + bogus InlineT=777 to ResetReader must recompute InlineT from actual layouts!
		skewedCfg := node.Config{
			PageSize:    65536,
			GroupTarget: 16,
			LeafType:    node.PageLeafSegregated,
			BranchType:  node.PageBranchSegBase,
			InlineT:     777,
		}
		handle.ResetReader(skewedCfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m)
		wantPlainT := (&node.Config{
			PageSize:    65536,
			GroupTarget: 16,
			LeafType:    node.PageLeafInterleaved,
			BranchType:  node.PageBranchPlain,
		}).InlineThreshold()
		if handle.inlineT != wantPlainT {
			t.Fatalf("ResetReader retained stale InlineT=%d, want recomputed %d", handle.inlineT, wantPlainT)
		}

		// Reuse the same Tree handle across ResetWriterBound (buffered) -> ResetWriterBound (unbuffered) -> ResetReaderBound.
		bufCfg := node.Config{
			PageSize:    4096,
			GroupTarget: 16,
			Checksums:   true,
			LeafType:    node.PageLeafInterleaved,
			BranchType:  node.PageBranchSegBuffer,
			SpillDepth:  1,
		}
		bufCfg.InlineT = bufCfg.InlineThreshold()
		var bb BufferedBranch = node.BranchBuffered{}
		var ctrs UnitCounters
		handle.ResetWriterBound(bufCfg, node.LeafInterleaved{}, node.BranchBuffered{}, bb, 0, m, &ctrs)
		staleCur := handle.Cursor()
		if err := handle.Put([]byte("buf-k"), []byte("buf-v")); err != nil {
			t.Fatal(err)
		}
		bufRoot := handle.Root()
		m.commitAll()

		plainCfg := node.Config{
			PageSize:    4096,
			GroupTarget: 16,
			Checksums:   true,
			LeafType:    node.PageLeafSegregated,
			BranchType:  node.PageBranchPlain,
		}
		plainCfg.InlineT = plainCfg.InlineThreshold()
		handle.ResetWriterBound(plainCfg, node.LeafSegregated{}, node.BranchPlain{}, nil, 0, m, nil)
		if handle.bb != nil || handle.inlineT != plainCfg.InlineT {
			t.Fatalf("ResetWriterBound(unbuffered) left bb=%v inlineT=%d", handle.bb, handle.inlineT)
		}
		if staleCur.First() || !errors.Is(staleCur.Err(), ErrCursorInvalidated) {
			t.Fatalf("cursor across ResetWriterBound = %v, want ErrCursorInvalidated", staleCur.Err())
		}
		if err := handle.Put([]byte("plain-k"), []byte("plain-v")); err != nil {
			t.Fatal(err)
		}
		plainRoot := handle.Root()
		m.commitAll()

		// Switch back to buffered reader via ResetReaderBound and verify w == nil and data intact;
		// then switch to plain reader via ResetReaderBound.
		handle.ResetReaderBound(bufCfg, node.LeafInterleaved{}, node.BranchBuffered{}, bb, bufRoot, m)
		if handle.w != nil || handle.bb == nil {
			t.Fatalf("ResetReaderBound(buffered) w=%v bb=%v", handle.w, handle.bb)
		}
		if v, ok, err := handle.Get([]byte("buf-k")); err != nil || !ok || string(v) != "buf-v" {
			t.Fatalf("buffered Get via ResetReaderBound = (%q, %v, %v)", v, ok, err)
		}
		handle.ResetReaderBound(plainCfg, node.LeafSegregated{}, node.BranchPlain{}, nil, plainRoot, m)
		if handle.w != nil || handle.bb != nil {
			t.Fatalf("ResetReaderBound(plain) w=%v bb=%v", handle.w, handle.bb)
		}
		if v, ok, err := handle.Get([]byte("plain-k")); err != nil || !ok || string(v) != "plain-v" {
			t.Fatalf("plain Get via ResetReaderBound = (%q, %v, %v)", v, ok, err)
		}
		handle.ReleasePages()
	})

	// 3. Real multi-subtree encrypted Relocate and Drop walks failing mid-walk after populating
	// ALL FOUR encrypted scratch buffers (jbufs, sbuf, extHeadBuf, extBodyBuf): ReleasePages()
	// after rollback must zero every byte up to cap across all four buffers and clear encDirty!
	t.Run("encrypted-failed-walk-scrub", func(t *testing.T) {
		cfg := node.Config{
			PageSize:    4096,
			GroupTarget: 16,
			Checksums:   true,
			Encrypted:   true,
			SpillDepth:  2,
		}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)

		// Leftmost key "0000/ext" holds a 12 KiB overflow value (<= MaxPageSize -> populates extHeadBuf + extBodyBuf),
		// while scattered "m/<hex>" keys across commits form a linked buffered sidecar chain (populates jbufs + sbuf),
		// and rightmost "zzzz/..." keys give a late leaf that aborts the walk after all 4 buffers hold plaintext!
		extSecret := bytes.Repeat([]byte{0xE7}, 12*1024)
		if err := tr.Put([]byte("0000/ext"), extSecret); err != nil {
			t.Fatal(err)
		}
		rng := rand.New(rand.NewPCG(0xC4A1, 9))
		for commit := 0; commit < 8; commit++ {
			for i := 0; i < 350; i++ {
				k := fmt.Appendf(nil, "m/%016x", rng.Uint64())
				if err := tr.Put(k, bytes.Repeat([]byte{0xB4}, 48)); err != nil {
					t.Fatal(err)
				}
			}
			if commit == 0 {
				for i := 0; i < 80; i++ {
					if err := tr.Put(fmt.Appendf(nil, "zzzz/%04d", i), bytes.Repeat([]byte{0xC5}, 96)); err != nil {
						t.Fatal(err)
					}
				}
			}
			m.commitAll()
			if len(branchChains(t, tr)) > 0 {
				hasSidecar := false
				for _, ch := range branchChains(t, tr) {
					if len(ch) > 0 {
						hasSidecar = true
						break
					}
				}
				if hasSidecar && commit >= 2 {
					break
				}
			}
		}
		committedRoot := tr.Root()

		rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, committedRoot, m)
		cur := rd.Cursor()
		if !cur.Last() {
			t.Fatal("empty tree")
		}
		lastLeafID := cur.mc.leafID
		if lastLeafID == 0 {
			t.Fatal("failed to locate rightmost leaf unit")
		}
		m.judgeErr = map[node.UnitID]error{lastLeafID: fmt.Errorf("mid-walk leaf tamper: %w", node.ErrStructure)}

		hasNonZero := func(b []byte) bool {
			for _, x := range b[:cap(b)] {
				if x != 0 {
					return true
				}
			}
			return false
		}

		// 3a. Failed encrypted Relocate walk populates extHeadBuf + extBodyBuf on "0000/ext" before failing on lastLeafID;
		// SetRoot + failed encrypted Drop walk on the same handle populates jbufs + sbuf before failing on lastLeafID.
		walkTr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, committedRoot, m, nil)
		if _, _, reloErr := walkTr.Relocate(0, 1<<30, func(int, int, int) bool { return true }); !errors.Is(reloErr, ErrCorrupt) {
			t.Fatalf("Relocate over mid-walk tampered leaf = %v, want ErrCorrupt", reloErr)
		}
		if !walkTr.encDirty || cap(walkTr.extHeadBuf) == 0 || cap(walkTr.extBodyBuf) == 0 {
			t.Fatalf("expected Relocate to populate extHeadBuf/extBodyBuf and set encDirty: dirty=%v headCap=%d bodyCap=%d",
				walkTr.encDirty, cap(walkTr.extHeadBuf), cap(walkTr.extBodyBuf))
		}
		walkTr.SetRoot(committedRoot, false)
		if dropErr := walkTr.Drop(); !errors.Is(dropErr, ErrCorrupt) {
			t.Fatalf("Drop over mid-walk tampered leaf = %v, want ErrCorrupt", dropErr)
		}
		if !walkTr.encDirty || len(walkTr.jbufs) == 0 || cap(walkTr.jbufs[0]) == 0 || cap(walkTr.sbuf) == 0 {
			t.Fatalf("expected Drop to populate jbufs/sbuf and keep encDirty: dirty=%v jbufs=%d sbufCap=%d",
				walkTr.encDirty, len(walkTr.jbufs), cap(walkTr.sbuf))
		}

		for name, buf := range map[string][]byte{
			"jbufs[0]":   walkTr.jbufs[0],
			"sbuf":       walkTr.sbuf,
			"extHeadBuf": walkTr.extHeadBuf,
			"extBodyBuf": walkTr.extBodyBuf,
		} {
			if !hasNonZero(buf) {
				t.Fatalf("fixture premise broken: %s held all zeros before ReleasePages", name)
			}
		}

		walkTr.SetRoot(committedRoot, false)
		walkTr.ReleasePages()
		if walkTr.encDirty {
			t.Fatal("ReleasePages did not clear encDirty")
		}
		for i, jb := range walkTr.jbufs {
			if hasNonZero(jb) {
				t.Fatalf("jbufs[%d] retained non-zero plaintext after ReleasePages", i)
			}
		}
		for name, buf := range map[string][]byte{
			"sbuf":       walkTr.sbuf,
			"extHeadBuf": walkTr.extHeadBuf,
			"extBodyBuf": walkTr.extBodyBuf,
		} {
			if hasNonZero(buf) {
				t.Fatalf("%s retained non-zero plaintext after ReleasePages", name)
			}
		}

		// Encrypted Cursor.ReleasePages must also scrub suffixFilter (minBuf, maxBuf, qMinU64, qMaxU64)
		// and keyBounds (loBuf, hiBuf) completely.
		sfxCfg := cfg
		sfxCfg.SuffixWidth = 13
		sfxRd := NewReader(sfxCfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m)
		sfxCur := sfxRd.Cursor()
		sfxCur.SetBounds([]byte("secret-lo-bound"), []byte("secret-hi-bound"))
		sfxCur.SetSuffixBounds([]byte("1234567890123"), []byte("9876543210987"))
		if sfxCur.sfx == nil || sfxCur.sfx.qMinU64 == 0 || sfxCur.sfx.qMaxU64 == 0 {
			t.Fatal("expected non-zero qMinU64/qMaxU64 after SetSuffixBounds")
		}
		sfxCur.ReleasePages()
		if sfxCur.sfx.qMinU64 != 0 || sfxCur.sfx.qMaxU64 != 0 || len(sfxCur.sfx.minBuf) != 0 || len(sfxCur.sfx.maxBuf) != 0 {
			t.Fatalf("suffixFilter retained state after ReleasePages: qMin=%#x qMax=%#x lenMin=%d lenMax=%d",
				sfxCur.sfx.qMinU64, sfxCur.sfx.qMaxU64, len(sfxCur.sfx.minBuf), len(sfxCur.sfx.maxBuf))
		}
		for name, buf := range map[string][]byte{
			"sfx.minBuf":   sfxCur.sfx.minBuf,
			"sfx.maxBuf":   sfxCur.sfx.maxBuf,
			"bounds.loBuf": sfxCur.bounds.loBuf,
			"bounds.hiBuf": sfxCur.bounds.hiBuf,
		} {
			if hasNonZero(buf) {
				t.Fatalf("%s retained non-zero plaintext after Cursor.ReleasePages", name)
			}
		}

		// Poisoned encrypted writer (e.g., unsorted Load formatting plaintext keys into
		// t.poisoned) must also release poisoned, tcErr, and units on ReleasePages().
		var poisonCtrs UnitCounters
		poisonTr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, &poisonCtrs)
		loadStep := 0
		if err := poisonTr.Load(func() ([]byte, []byte, bool, error) {
			loadStep++
			switch loadStep {
			case 1:
				return []byte("secret-z"), []byte("v1"), true, nil
			case 2:
				return []byte("secret-a"), []byte("v2"), true, nil
			default:
				return nil, nil, false, nil
			}
		}); !errors.Is(err, ErrUnsorted) {
			t.Fatalf("expected ErrUnsorted, got %v", err)
		}
		if poisonTr.poisoned == nil || poisonTr.units == nil {
			t.Fatal("expected non-nil poisoned and units before ReleasePages")
		}
		poisonTr.tcErr = errors.New("parked-secret-key")
		poisonTr.ReleasePages()
		if poisonTr.poisoned != nil || poisonTr.tcErr != nil || poisonTr.units != nil {
			t.Fatalf("ReleasePages retained error/counter refs: poisoned=%v tcErr=%v units=%v",
				poisonTr.poisoned, poisonTr.tcErr, poisonTr.units)
		}
	})
}

func TestVisitContextCancellationStopsBeforeNextPage(t *testing.T) {
	cfg := node.Config{PageSize: 4096, GroupTarget: 16, Checksums: true}
	m := newMemPager()
	tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, nil)
	for i := 0; i < 400; i++ {
		if err := tr.Put(fmt.Appendf(nil, "k%05d", i), bytes.Repeat([]byte{'v'}, 80)); err != nil {
			t.Fatal(err)
		}
	}
	m.commitAll()
	rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchPlain{}, tr.Root(), m)

	for _, name := range []string{"scrub", "reach"} {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				label     string
				stopAt    int
				rejectErr error
			}{
				{"root-clean", 1, nil},
				{"leaf-clean", 2, nil},
				{"leaf-rejected", 2, ErrCorrupt},
			} {
				ctx, cancel := context.WithCancel(context.Background())
				calls := 0
				pageFn := func(node.UnitID, int) error {
					calls++
					if calls == tc.stopAt {
						cancel()
						return tc.rejectErr
					}
					return nil
				}
				var err error
				if name == "scrub" {
					err = rd.ScrubRecordsContext(ctx, pageFn, func(node.UnitID, int) {}, nil, nil)
				} else {
					err = rd.ReachRecordsContext(ctx, pageFn, func(node.UnitID, int) {}, nil, nil)
				}
				cancel()
				if !errors.Is(err, context.Canceled) || errors.Is(err, ErrCorrupt) || errors.Is(err, ErrRootRejected) {
					t.Fatalf("%s(%s) = %v, want raw context.Canceled", name, tc.label, err)
				}
				if calls != tc.stopAt {
					t.Fatalf("%s(%s) visited %d pages after cancel, want %d", name, tc.label, calls, tc.stopAt)
				}
			}
		})
	}
}
