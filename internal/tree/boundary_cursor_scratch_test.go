package tree

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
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
			tr.SetRoot(savedRoot, false, 0)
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
		if _, _, reloErr := walkTr.RelocateRange(0, ^node.UnitID(0), 1<<30, func(int, int, int) bool { return true }, nil); !errors.Is(reloErr, ErrCorrupt) {
			t.Fatalf("RelocateRange over mid-walk tampered leaf = %v, want ErrCorrupt", reloErr)
		}
		if !walkTr.encDirty || cap(walkTr.extHeadBuf) == 0 || cap(walkTr.extBodyBuf) == 0 {
			t.Fatalf("expected Relocate to populate extHeadBuf/extBodyBuf and set encDirty: dirty=%v headCap=%d bodyCap=%d",
				walkTr.encDirty, cap(walkTr.extHeadBuf), cap(walkTr.extBodyBuf))
		}
		walkTr.SetRoot(committedRoot, false, 0)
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

		walkTr.SetRoot(committedRoot, false, 0)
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
	for _, enc := range []bool{false, true} {
		mode := "checksums"
		if enc {
			mode = "encrypted"
		}
		t.Run(mode, func(t *testing.T) {
			cfg := node.Config{
				PageSize:    4096,
				GroupTarget: 16,
				Checksums:   !enc,
				Encrypted:   enc,
				BufferFence: true,
				SpillDepth:  2,
			}
			m := newMemPager()
			tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
			// Build a multi-leaf buffered tree and spill messages onto root's 0x07 sidecar
			// so page visit order is: 1=root branch, 2=linked sidecar, 3..=child leaves!
			for i := 0; i < 40; i++ {
				if err := tr.Put(fmt.Appendf(nil, "seed/%04d", i), bytes.Repeat([]byte{'s'}, 200)); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < 120; i++ {
				if _, has, _ := (node.BranchBuffered{}).Sidecar(&tr.cfg, m.arenaAt(tr.Root())); has {
					break
				}
				if err := tr.Put(fmt.Appendf(nil, "msg/%04d", i), bytes.Repeat([]byte{'m'}, 96)); err != nil {
					t.Fatal(err)
				}
			}
			m.commitAll()
			if _, has, serr := (node.BranchBuffered{}).Sidecar(&tr.cfg, m.arenaAt(tr.Root())); serr != nil || !has {
				t.Fatalf("expected root to carry a linked sidecar: has=%v err=%v", has, serr)
			}
			rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, tr.Root(), m)

			for _, name := range []string{"scrub", "reach"} {
				t.Run(name, func(t *testing.T) {
					for _, tc := range []struct {
						label     string
						stopAt    int
						rejectErr error
					}{
						{"root-clean", 1, nil},
						{"root-rejected", 1, ErrCorrupt},
						{"sidecar-clean", 2, nil},
						{"sidecar-rejected", 2, ErrCorrupt},
						{"leaf-clean", 3, nil},
						{"leaf-rejected", 3, ErrCorrupt},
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
							err = rd.ReachDedupContext(ctx, pageFn, func(node.UnitID, int) error { return nil }, nil, nil, nil)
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
		})
	}
}

func TestDelPlainFastPathBatchEpochReachDirtyScrubAndEndpoints(t *testing.T) {
	t.Run("delPlain-writable-and-partial", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
		m := newMemPager()
		var ctrs UnitCounters
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m, &ctrs)

		const total = 180
		for i := 0; i < total; i++ {
			k := fmt.Appendf(nil, "k%05d", i)
			v := fmt.Appendf(nil, "v%05d-%s", i, bytes.Repeat([]byte{'x'}, 40))
			if i == 17 {
				k = append(append([]byte("k00017/"), bytes.Repeat([]byte{'K'}, 2000)...), '!')
			}
			if i == 42 {
				v = bytes.Repeat([]byte{'V'}, 5000)
			}
			if err := tr.Put(k, v); err != nil {
				t.Fatal(err)
			}
		}
		if tr.rootMaxEpoch < 2 {
			t.Fatalf("expected writable rootMaxEpoch=2, got %d", tr.rootMaxEpoch)
		}

		// 1a. Absent delete on fully writable multi-level tree allocates and retires nothing.
		nextBefore, retiredBefore, ctrsBefore := m.next, len(m.retired), ctrs.Snapshot()
		if ok, err := tr.Delete([]byte("k00099-absent")); err != nil || ok {
			t.Fatalf("Delete(absent) on writable tree = (%v, %v), want (false, nil)", ok, err)
		}
		if m.next != nextBefore || len(m.retired) != retiredBefore || ctrs.Snapshot() != ctrsBefore {
			t.Fatalf("absent Delete mutated allocations: next %d->%d retired %d->%d ctrs %+v->%+v",
				nextBefore, m.next, retiredBefore, len(m.retired), ctrsBefore, ctrs.Snapshot())
		}

		// 1b. Present overflow KeyExt + ValExt deletes on fully writable tree retire extents in place.
		ovfKey := append(append([]byte("k00017/"), bytes.Repeat([]byte{'K'}, 2000)...), '!')
		retBeforeOvf := len(m.retired)
		if ok, err := tr.Delete(ovfKey); err != nil || !ok {
			t.Fatalf("Delete(ovfKey) = (%v, %v), want (true, nil)", ok, err)
		}
		if ok, err := tr.Delete([]byte("k00042")); err != nil || !ok {
			t.Fatalf("Delete(ovfVal) = (%v, %v), want (true, nil)", ok, err)
		}
		if len(m.retired) < retBeforeOvf+2 {
			t.Fatalf("expected overflow KeyExt+ValExt retirements, got %d -> %d", retBeforeOvf, len(m.retired))
		}
		if _, found, err := tr.Get(ovfKey); err != nil || found {
			t.Fatalf("Get(ovfKey) after Delete = (%v, %v)", found, err)
		}

		// 1c. Partially writable path: commit tree, shadow only leftmost leaf (leaving rightmost committed),
		// then verify absent rightmost Delete allocates nothing while present rightmost Delete shadows & removes.
		m.commitAll()
		committedRoot := tr.Root()
		pw := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, committedRoot, m, nil)
		if err := pw.Put([]byte("k00000"), []byte("updated-left")); err != nil {
			t.Fatal(err)
		}
		if pw.rootMaxEpoch != 2 {
			t.Fatalf("expected pw.rootMaxEpoch=2 after Put, got %d", pw.rootMaxEpoch)
		}
		nextPartial := m.next
		if ok, err := pw.Delete([]byte("k99999-absent")); err != nil || ok {
			t.Fatalf("partial-writable Delete(absent) = (%v, %v), want (false, nil)", ok, err)
		}
		if m.next != nextPartial {
			t.Fatalf("partial-writable absent Delete shadowed committed subtree: next %d -> %d", nextPartial, m.next)
		}
		if ok, err := pw.Delete([]byte("k00175")); err != nil || !ok {
			t.Fatalf("partial-writable Delete(present) = (%v, %v), want (true, nil)", ok, err)
		}
		if m.next == nextPartial {
			t.Fatal("partial-writable present Delete did not shadow committed leaf")
		}
		if _, found, err := pw.Get([]byte("k00175")); err != nil || found {
			t.Fatalf("Get(k00175) after partial-writable Delete = (%v, %v)", found, err)
		}

		// 1d. Drain all remaining keys on fully writable tree down to empty root via removeEmpty.
		m2 := newMemPager()
		trEmpty := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, m2, nil)
		for i := 0; i < 90; i++ {
			if err := trEmpty.Put(fmt.Appendf(nil, "e%04d", i), bytes.Repeat([]byte{'z'}, 64)); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < 90; i++ {
			if ok, err := trEmpty.Delete(fmt.Appendf(nil, "e%04d", i)); err != nil || !ok {
				t.Fatalf("Delete(%d) = (%v, %v)", i, ok, err)
			}
		}
		if trEmpty.Root() != 0 {
			t.Fatalf("expected empty root=0 after deleting all entries, got %d", trEmpty.Root())
		}

		// 1e. Causal negative controls on writable delPlain fast path:
		// sibling uncommitted epoch-2 child, foreign writable root page, and writable branch cycle.
		bp := newMemPager()
		bp.markSiblingUnits(777, 1)
		trSib := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, bp, nil)
		for i := 0; i < 80; i++ {
			if err := trSib.Put(fmt.Appendf(nil, "s%04d", i), bytes.Repeat([]byte{'a'}, 64)); err != nil {
				t.Fatal(err)
			}
		}
		rootBuf := bp.Writable(trSib.Root(), 1)
		(node.BranchPlain{}).SetChild(&trSib.cfg, rootBuf, 0, 777)
		if _, err := trSib.Delete([]byte("s9999")); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("writable branch pointing to sibling epoch-2 child err = %v, want errCommittedRefsWritable", err)
		}

		mForeign := newMemPager()
		trForeign := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mForeign, nil)
		if err := trForeign.Put([]byte("a"), []byte("1")); err != nil {
			t.Fatal(err)
		}
		mForeign.Writable(trForeign.Root(), 1)[0] = node.PageOverflowHead
		if _, err := trForeign.Delete([]byte("a")); !errors.Is(err, ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
			t.Fatalf("foreign writable page Delete err = %v, want ErrCorrupt+ErrStructure", err)
		}

		mCycle := newMemPager()
		trCycle := NewWriter(cfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mCycle, nil)
		for i := 0; i < 80; i++ {
			if err := trCycle.Put(fmt.Appendf(nil, "c%04d", i), bytes.Repeat([]byte{'b'}, 64)); err != nil {
				t.Fatal(err)
			}
		}
		(node.BranchPlain{}).SetChild(&trCycle.cfg, mCycle.Writable(trCycle.Root(), 1), 0, trCycle.Root())
		if _, err := trCycle.Delete([]byte("c9999")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cyclic writable branch Delete err = %v, want ErrCorrupt", err)
		}

		// 1f. Uncommitted writable branch & writable leaf checkTC() tail-compare park controls
		// (REQ-format-tail-compare-park): absent probes that hit a corrupt KeyExt during
		// DescendIdx or leaf binary search must fail with ErrCorrupt+ErrDigest and poison the tree.
		tcCfg := node.Config{
			PageSize:    4096,
			GroupTarget: 8,
			LeafType:    node.PageLeafInterleaved,
			BranchType:  node.PageBranchPlain,
			Checksums:   true,
		}
		it := node.DeriveInlineT(&tcCfg)
		tcCfg.InlineT = it
		buildExt := func(mp *memPager, payload []byte) node.UnitID {
			return NewWriter(tcCfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mp, nil).writeExtent(payload)
		}
		longPfx := append([]byte("m/"), bytes.Repeat([]byte{'P'}, it-2)...)
		ovfK1 := append(bytes.Clone(longPfx), bytes.Repeat([]byte{'1'}, 40)...)
		ovfK2 := append(bytes.Clone(longPfx), bytes.Repeat([]byte{'5'}, 40)...)
		ovfProbeHi := append(bytes.Clone(longPfx), bytes.Repeat([]byte{'9'}, 40)...)
		ovfProbeMid := append(bytes.Clone(longPfx), bytes.Repeat([]byte{'3'}, 40)...)

		// Writable branch DescendIdx checkTC() negative control (absent key ties corrupt overflow separator).
		mTCBranch := newMemPager()
		extSep := buildExt(mTCBranch, ovfK2[it:])
		lb0, lb0Buf := mTCBranch.AllocFrames(1, 1)
		(node.LeafInterleaved{}).Build(&tcCfg, lb0Buf, []node.Entry{{Key: []byte("a/0"), Val: []byte("v0")}})
		lb1, lb1Buf := mTCBranch.AllocFrames(1, 1)
		lb1Buf[0] = node.PageOverflowHead // misrouted right child would return ErrStructure if checkTC did not abort first!
		brID, brBuf := mTCBranch.AllocFrames(1, 1)
		(node.BranchPlain{}).Build(&tcCfg, brBuf, []node.Sep{
			{Key: ovfK2[:it], KeyExt: &node.KeyExtentRef{Page: extSep, Len: uint32(len(ovfK2))}, Ptr: lb1},
		}, lb0)
		mTCBranch.verifyErr = map[node.UnitID]error{extSep: node.DigestError("sep keyext rot")}
		trTCBranch := NewWriter(tcCfg, node.LeafInterleaved{}, node.BranchPlain{}, brID, mTCBranch, nil)
		if ok, err := trTCBranch.Delete(ovfProbeMid); !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) || ok || trTCBranch.Poisoned() == nil {
			t.Fatalf("writable branch checkTC Delete=(%v, %v) poisoned=%v, want (false, ErrCorrupt+ErrDigest) poisoned!=nil",
				ok, err, trTCBranch.Poisoned())
		}

		// Writable leaf Delete checkTC() negative control (absent probe > healthy ovfK2 after binary search probes corrupt midpoint ovfK1).
		mTCLeaf := newMemPager()
		extL1 := buildExt(mTCLeaf, ovfK1[it:])
		extL2 := buildExt(mTCLeaf, ovfK2[it:])
		lfID, lfBuf := mTCLeaf.AllocFrames(1, 1)
		(node.LeafInterleaved{}).Build(&tcCfg, lfBuf, []node.Entry{
			{Key: []byte("a/0"), Val: []byte("va")},
			{Key: ovfK1[:it], KeyExt: &node.KeyExtentRef{Page: extL1, Len: uint32(len(ovfK1))}, Val: []byte("vk1")},
			{Key: ovfK2[:it], KeyExt: &node.KeyExtentRef{Page: extL2, Len: uint32(len(ovfK2))}, Val: []byte("vk2")},
		})
		mTCLeaf.verifyErr = nil
		trTCLeaf := NewWriter(tcCfg, node.LeafInterleaved{}, node.BranchPlain{}, lfID, mTCLeaf, nil)
		if v, found, err := trTCLeaf.Get(ovfK2); err != nil || !found || string(v) != "vk2" {
			t.Fatalf("healthy ovfK2 pre-check Get=(%q, %v, %v)", v, found, err)
		}
		mTCLeaf.verifyErr = map[node.UnitID]error{extL1: node.DigestError("leaf keyext rot")}
		if ok, err := trTCLeaf.Delete(ovfProbeHi); !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) || ok || trTCLeaf.Poisoned() == nil {
			t.Fatalf("writable leaf checkTC Delete=(%v, %v) poisoned=%v, want (false, ErrCorrupt+ErrDigest) poisoned!=nil",
				ok, err, trTCLeaf.Poisoned())
		}
	})

	t.Run("memPager-savepoint-rpl-clone-and-overrides", func(t *testing.T) {
		mp := newMemPager()
		mp.reuseRPL = true
		u1, b1 := mp.AllocFrames(1, 1)
		u2, b2 := mp.AllocFrames(1, 1)
		b1[0], b2[0] = 0x11, 0x22
		mp.commitAll()
		if mp.MaxAllocEpoch(u1, 1) != 0 || mp.Writable(u1, 1) != nil {
			t.Fatal("committed unit must be epoch 0 and unwritable")
		}

		// Retire u1 in batch 2 and commit -> u1 enters FIFO freeQueue.
		mp.RetireRun(u1, 1)
		mp.commitAll()
		if len(mp.freeQueue) != 1 || mp.freeQueue[0] != u1 {
			t.Fatalf("freeQueue = %v, want [%d]", mp.freeQueue, u1)
		}

		// Batch 3: pop u1 from freeQueue (epoch 2) + allocate frontier u3 (epoch 2).
		r1, rb1 := mp.AllocFrames(1, 1)
		if r1 != u1 || rb1[0] != 0xAA || mp.MaxAllocEpoch(r1, 1) != 2 || mp.Writable(r1, 1) == nil {
			t.Fatalf("reused u1 state: r1=%d byte=%#x ep=%d writable=%v", r1, rb1[0], mp.MaxAllocEpoch(r1, 1), mp.Writable(r1, 1) != nil)
		}
		u3, _ := mp.AllocFrames(1, 1)
		sp1 := mp.pushSavepoint()
		// Both reused r1 and pre-savepoint frontier u3 freeze to epoch 1 (Writable == nil).
		if mp.MaxAllocEpoch(r1, 1) != 1 || mp.Writable(r1, 1) != nil || mp.MaxAllocEpoch(u3, 1) != 1 || mp.Writable(u3, 1) != nil {
			t.Fatal("sp1 did not freeze pre-savepoint reused and frontier units to epoch 1")
		}

		u4, _ := mp.AllocFrames(1, 1)
		mp.Retire(u2)
		sp2 := mp.pushSavepoint()
		if mp.MaxAllocEpoch(u4, 1) != 1 || mp.Writable(u4, 1) != nil {
			t.Fatal("sp2 did not freeze u4 to epoch 1")
		}
		u5, _ := mp.AllocFrames(1, 1)
		if mp.MaxAllocEpoch(u5, 1) != 2 || mp.Writable(u5, 1) == nil {
			t.Fatal("post-sp2 u5 must be epoch 2 and writable")
		}

		// Rollback inner sp2: u5 disappears, u4 unfreezes back to epoch 2, r1 & u3 stay at epoch 1.
		mp.rollbackSavepoint(sp2)
		if mp.next != u5 || mp.MaxAllocEpoch(u4, 1) != 2 || mp.Writable(u4, 1) == nil || mp.MaxAllocEpoch(r1, 1) != 1 || mp.MaxAllocEpoch(u3, 1) != 1 {
			t.Fatal("rollbackSavepoint(sp2) epoch restoration mismatch")
		}

		// Rollback outer sp1: u4 & retirement of u2 unwind, r1 & u3 unfreeze back to epoch 2.
		mp.rollbackSavepoint(sp1)
		if mp.next != u4 || mp.retired[u2] != 0 || mp.MaxAllocEpoch(r1, 1) != 2 || mp.Writable(r1, 1) == nil || mp.MaxAllocEpoch(u3, 1) != 2 || mp.Writable(u3, 1) == nil {
			t.Fatal("rollbackSavepoint(sp1) epoch/retirement unwind mismatch")
		}

		// Huge untrusted n (O(min(n, len(overrides)))) must run instantaneously without iterating 0..n-1,
		// and clone() must fork arena + metadata independently.
		mp.markSiblingUnits(9999, 1)
		if got := mp.MaxAllocEpoch(1, 1<<30); got != 2 {
			t.Fatalf("huge span MaxAllocEpoch = %d, want 2", got)
		}
		fork := mp.clone()
		fork.arenaAt(u2)[0] = 0xEE
		if mp.arenaAt(u2)[0] != 0x22 {
			t.Fatal("clone() aliased parent chunk buffer")
		}
	})

	t.Run("checkNodeFrameRefs-batch-epoch-and-relocate-unmarked", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
		bp := newMemPager()
		tr := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, 0, bp, nil)
		for i := 0; i < 320; i++ {
			if err := tr.Put(fmt.Appendf(nil, "pfx/%05d", i), bytes.Repeat([]byte{'v'}, 48)); err != nil {
				t.Fatal(err)
			}
		}
		bp.commitAll()
		baseRoot := tr.Root()

		// Clean shadow invokes FirstAllocEpochAbove on branch children.
		bp.batchEpochCalls = 0
		wClean := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, bp, nil)
		if err := wClean.Put([]byte("pfx/00001"), []byte("updated")); err != nil {
			t.Fatal(err)
		}
		if bp.batchEpochCalls == 0 {
			t.Fatal("expected checkNodeFrameRefs to invoke batchEpochChecker.FirstAllocEpochAbove")
		}

		// Corrupt committed root's last child to an uncommitted sibling unit -> FirstAllocEpochAbove rejects.
		sibID, _ := bp.AllocFrames(1, 1)
		bp.markSiblingUnits(sibID, 1)
		rawRoot := bp.slice(baseRoot, 1)
		savedRoot := bytes.Clone(rawRoot)
		nSep := node.Count(rawRoot)
		if nSep < 3 {
			t.Fatalf("fixture premise broken: need nSep >= 3, got %d", nSep)
		}
		(node.BranchSegregated{}).SetChild(&wClean.cfg, rawRoot, nSep-1, sibID)
		wBad := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, bp, nil)
		if err := wBad.Put([]byte("pfx/00001"), []byte("x")); !errors.Is(err, errCommittedRefsWritable) {
			t.Fatalf("batchEpochChecker bad child err = %v, want errCommittedRefsWritable", err)
		}
		copy(rawRoot, savedRoot)

		// shadowNID == 0 (Relocate) must still run SepExtentRefs even when !hasMarked,
		// catching an unmarked inverted directory entry on an unvalidated 0x04 frame.
		// Layout of 0x04 directory: branchStart(cfg) + 4*nSep, with nSep+1 u16 offsets.
		dirBase := 20 + 4*nSep // Checksums=true, SuffixWidth=0 -> header 12 + Ptr0 8 = 20
		binary.LittleEndian.PutUint16(rawRoot[dirBase+2*1:], 100)
		binary.LittleEndian.PutUint16(rawRoot[dirBase+2*2:], 10)
		// Use canAlloc=false overlapping baseRoot so shadowNode stops cleanly with
		// errMaintSpace (-> nil) before writableChild or remapExtents, isolating checkNodeFrameRefs(id, 0, ...).
		wRelo := NewWriter(cfg, node.LeafSegregated{}, node.BranchSegregated{}, baseRoot, bp, nil)
		if _, _, _, _, err := wRelo.RelocateCircuitSlice([]node.UnitRange{{Lo: 0, Hi: 1 << 30}}, 1, 0, nil, func(int, int, int) bool { return false }, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("RelocateCircuitSlice(canAlloc=false) over unmarked inverted 0x04 directory = %v, want ErrCorrupt", err)
		}
		copy(rawRoot, savedRoot)
	})

	t.Run("Reach-zero-alloc-and-reentrant-panic-restore", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true, SpillDepth: 3}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
		// Sorted Load of 750 x 1500B entries (plus KeyExt at i=5 and ValExt at i=9)
		// builds ~375 leaves -> height >= 3 (>= 2 branch levels), then 70 x 120B puts
		// spill a >= 2-hop sidecar chain on the root without draining to leaves.
		loadIdx := 0
		baseVal := bytes.Repeat([]byte{'r'}, 1500)
		bigKey := append(append([]byte("rk/000005/"), bytes.Repeat([]byte{'L'}, 2000)...), 'z')
		bigVal := bytes.Repeat([]byte{'B'}, 4500)
		if err := tr.Load(func() ([]byte, []byte, bool, error) {
			if loadIdx >= 750 {
				return nil, nil, false, nil
			}
			i := loadIdx
			loadIdx++
			if i == 5 {
				return bigKey, baseVal, true, nil
			}
			k := fmt.Appendf(nil, "rk/%06d", i)
			if i == 9 {
				return k, bigVal, true, nil
			}
			return k, baseVal, true, nil
		}); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 70; i++ {
			k := fmt.Appendf(nil, "rk/%06d/buf", (i*11)%750)
			if err := tr.Put(k, bytes.Repeat([]byte{'m'}, 120)); err != nil {
				t.Fatal(err)
			}
		}
		m.commitAll()
		rd := NewReader(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, tr.Root(), m)

		// Verify fixture has height >= 3 (root -> interior branch -> leaf) and a 2-hop sidecar chain.
		sidecarCount := 0
		maxBranchDepth := 0
		var measureDepth func(id node.UnitID, d int)
		measureDepth = func(id node.UnitID, d int) {
			b := m.arenaAt(id)
			if node.TypeOf(b) == node.PageBranchSegBuffer {
				if d > maxBranchDepth {
					maxBranchDepth = d
				}
				if sid, has, err := (node.BranchBuffered{}).Sidecar(&rd.cfg, b); err == nil && has {
					hops := 0
					for cur := sid; cur != 0; cur = node.SidecarNext(m.arenaAt(cur)) {
						hops++
					}
					if hops > sidecarCount {
						sidecarCount = hops
					}
				}
				kids, err := (node.BranchBuffered{}).AppendChildren(&rd.cfg, b, nil)
				if err != nil {
					t.Fatal(err)
				}
				for _, kid := range kids {
					measureDepth(kid, d+1)
				}
			}
		}
		measureDepth(tr.Root(), 0)
		if maxBranchDepth < 1 || sidecarCount < 2 {
			t.Fatalf("fixture premise broken: maxBranchDepth=%d (want >=1 for height>=3) sidecarHops=%d (want >=2)",
				maxBranchDepth, sidecarCount)
		}

		type reachSpan struct {
			id    node.UnitID
			units int
		}
		var wantPages, wantRuns []reachSpan
		if err := rd.Reach(
			func(id node.UnitID, u int) { wantPages = append(wantPages, reachSpan{id, u}) },
			func(id node.UnitID, u int) { wantRuns = append(wantRuns, reachSpan{id, u}) },
		); err != nil {
			t.Fatal(err)
		}
		if len(wantPages) < 10 || len(wantRuns) < 2 {
			t.Fatalf("unexpected fixture counts: pages=%d runs=%d", len(wantPages), len(wantRuns))
		}
		if rd.reachPage != nil || rd.reachRun != nil {
			t.Fatal("Reach retained callback references after return")
		}

		nop := func(node.UnitID, int) {}
		if allocs := testing.AllocsPerRun(20, func() {
			if err := rd.Reach(nop, nop); err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("Reach allocated %.2f allocs/op, want 0", allocs)
		}

		// Re-entrant Reach triggered at every page ordinal across root, 2-hop sidecars,
		// level-1 branches, and level-2 leaves must preserve exact ordered sequences.
		for triggerAt := 1; triggerAt <= min(len(wantPages), 12); triggerAt++ {
			var outerPages, outerRuns, innerPages, innerRuns []reachSpan
			step := 0
			if err := rd.Reach(
				func(id node.UnitID, u int) {
					step++
					outerPages = append(outerPages, reachSpan{id, u})
					if step == triggerAt {
						if err := rd.Reach(
							func(iid node.UnitID, iu int) { innerPages = append(innerPages, reachSpan{iid, iu}) },
							func(iid node.UnitID, iu int) { innerRuns = append(innerRuns, reachSpan{iid, iu}) },
						); err != nil {
							t.Fatalf("inner Reach at ordinal %d failed: %v", triggerAt, err)
						}
					}
				},
				func(id node.UnitID, u int) { outerRuns = append(outerRuns, reachSpan{id, u}) },
			); err != nil {
				t.Fatalf("outer Reach at ordinal %d failed: %v", triggerAt, err)
			}
			if !slices.Equal(outerPages, wantPages) || !slices.Equal(outerRuns, wantRuns) ||
				!slices.Equal(innerPages, wantPages) || !slices.Equal(innerRuns, wantRuns) {
				t.Fatalf("reentrant Reach at ordinal %d diverged: outerP=%d innerP=%d wantP=%d",
					triggerAt, len(outerPages), len(innerPages), len(wantPages))
			}
			if rd.reachPage != nil || rd.reachRun != nil || len(rd.visitKids) != 0 || len(rd.walkIDs) != 0 {
				t.Fatalf("reentrant Reach at ordinal %d left state: visitKids=%d walkIDs=%d",
					triggerAt, len(rd.visitKids), len(rd.walkIDs))
			}
		}

		// Panic inside callback must also clear reachPage / reachRun and unwind visitKids / walkIDs via defer.
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected panic from Reach callback")
				}
			}()
			step := 0
			_ = rd.Reach(func(node.UnitID, int) {
				step++
				if step == 4 {
					panic("boom")
				}
			}, nop)
		}()
		if rd.reachPage != nil || rd.reachRun != nil || len(rd.visitKids) != 0 || len(rd.walkIDs) != 0 {
			t.Fatalf("panicking Reach retained state: reachPage=%v visitKids=%d walkIDs=%d",
				rd.reachPage != nil, len(rd.visitKids), len(rd.walkIDs))
		}

		// Re-entrant encrypted ScrubRecordsContext (exercising judgedPage LIFO jSlot and judgedSidecar LIFO sbufTop)
		// across a height-3+ encrypted buffered tree with a >= 2-hop sidecar chain, KeyExt, and ValExt.
		encWalkCfg := node.Config{PageSize: 4096, GroupTarget: 8, Encrypted: true, SpillDepth: 3}
		mEncWalk := newMemPager()
		trEncWalk := NewWriter(encWalkCfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mEncWalk, nil)
		encLoadIdx := 0
		if err := trEncWalk.Load(func() ([]byte, []byte, bool, error) {
			if encLoadIdx >= 750 {
				return nil, nil, false, nil
			}
			i := encLoadIdx
			encLoadIdx++
			if i == 5 {
				return bigKey, baseVal, true, nil
			}
			k := fmt.Appendf(nil, "rk/%06d", i)
			if i == 9 {
				return k, bigVal, true, nil
			}
			return k, baseVal, true, nil
		}); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 70; i++ {
			k := fmt.Appendf(nil, "rk/%06d/buf", (i*11)%750)
			if err := trEncWalk.Put(k, bytes.Repeat([]byte{'m'}, 120)); err != nil {
				t.Fatal(err)
			}
		}
		mEncWalk.commitAll()
		rdEncWalk := NewReader(encWalkCfg, node.LeafInterleaved{}, node.BranchBuffered{}, trEncWalk.Root(), mEncWalk)
		var wantEncPages, wantEncRuns []reachSpan
		if err := rdEncWalk.ScrubRecordsContext(
			nil,
			func(id node.UnitID, u int) error { wantEncPages = append(wantEncPages, reachSpan{id, u}); return nil },
			func(id node.UnitID, u int) { wantEncRuns = append(wantEncRuns, reachSpan{id, u}) },
			nil, nil,
		); err != nil {
			t.Fatal(err)
		}
		if len(wantEncPages) < 10 || len(wantEncRuns) < 2 {
			t.Fatalf("encrypted ScrubRecordsContext unexpected counts: got (%d,%d)", len(wantEncPages), len(wantEncRuns))
		}
		for triggerAt := 1; triggerAt <= min(len(wantEncPages), 12); triggerAt++ {
			var outerP, outerR, innerP, innerR []reachSpan
			step := 0
			if err := rdEncWalk.ScrubRecordsContext(
				nil,
				func(id node.UnitID, u int) error {
					step++
					outerP = append(outerP, reachSpan{id, u})
					if step == triggerAt {
						if err := rdEncWalk.ScrubRecordsContext(
							nil,
							func(iid node.UnitID, iu int) error { innerP = append(innerP, reachSpan{iid, iu}); return nil },
							func(iid node.UnitID, iu int) { innerR = append(innerR, reachSpan{iid, iu}) },
							nil, nil,
						); err != nil {
							t.Fatalf("inner encrypted ScrubRecordsContext at ordinal %d failed: %v", triggerAt, err)
						}
					}
					return nil
				},
				func(id node.UnitID, u int) { outerR = append(outerR, reachSpan{id, u}) },
				nil, nil,
			); err != nil {
				t.Fatalf("outer encrypted ScrubRecordsContext at ordinal %d failed: %v", triggerAt, err)
			}
			if !slices.Equal(outerP, wantEncPages) || !slices.Equal(outerR, wantEncRuns) ||
				!slices.Equal(innerP, wantEncPages) || !slices.Equal(innerR, wantEncRuns) {
				t.Fatalf("reentrant encrypted ScrubRecordsContext at ordinal %d diverged: outerP=%d innerP=%d wantP=%d",
					triggerAt, len(outerP), len(innerP), len(wantEncPages))
			}
			if rdEncWalk.jbufTop != 0 || rdEncWalk.sbufTop != 0 {
				t.Fatalf("encrypted ScrubRecordsContext leaked scratch tops: jbufTop=%d sbufTop=%d", rdEncWalk.jbufTop, rdEncWalk.sbufTop)
			}
		}

		// DropLenient skip callback re-entering Reach mid-ExtentRefs must preserve hasRetireEpoch/retireMaxEpoch
		// so a subsequent extent ref on the same committed leaf pointing to an uncommitted sibling epoch-2 unit
		// is rejected rather than retired!
		bpDrop := newMemPager()
		dropCfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
		wDrop := NewWriter(dropCfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, bpDrop, nil)
		if err := wDrop.Put([]byte("a/bad"), bytes.Repeat([]byte{'A'}, 5000)); err != nil {
			t.Fatal(err)
		}
		if err := wDrop.Put([]byte("b/sib"), bytes.Repeat([]byte{'B'}, 5000)); err != nil {
			t.Fatal(err)
		}
		bpDrop.commitAll()
		dropRoot := wDrop.Root()
		// Collect the two committed ValExt head IDs on dropRoot, inject verify/judge fault on the first,
		// and remap the second to a live uncommitted sibling epoch-2 unit!
		var extHeads []node.UnitID
		_ = (node.LeafInterleaved{}).ExtentRefs(&wDrop.cfg, bpDrop.arenaAt(dropRoot), func(node.KeyExtentRef) {}, func(ve node.ExtentRef) {
			extHeads = append(extHeads, ve.Page)
		})
		if len(extHeads) != 2 {
			t.Fatalf("expected 2 ValExt refs on dropRoot, got %d", len(extHeads))
		}
		sibExt, _, _ := bpDrop.AllocExtent(5000)
		bpDrop.markSiblingUnits(sibExt, 3)
		_, _ = (node.LeafInterleaved{}).RemapExtents(&wDrop.cfg, bpDrop.arenaAt(dropRoot), func(id node.UnitID) (node.UnitID, bool) {
			if id == extHeads[1] {
				return sibExt, true
			}
			return 0, false
		})
		// Corrupt extHeads[0] to an out-of-range unit so retireExtent #0 triggers skip -> re-entrant Reach!
		_, _ = (node.LeafInterleaved{}).RemapExtents(&wDrop.cfg, bpDrop.arenaAt(dropRoot), func(id node.UnitID) (node.UnitID, bool) {
			if id == extHeads[0] {
				return 999999, true
			}
			return 0, false
		})
		dropTr := &Tree{}
		dropTr.ResetWriterBound(wDrop.cfg, node.LeafInterleaved{}, node.BranchPlain{}, nil, dropRoot, bpDrop, nil)
		var dropErrs []error
		if err := dropTr.DropLenient(func(_ node.UnitID, _ int, ferr error) {
			dropErrs = append(dropErrs, ferr)
			_ = dropTr.Reach(nop, nop)
		}); err != nil {
			t.Fatalf("DropLenient failed: %v", err)
		}
		if bpDrop.retired[sibExt] != 0 {
			t.Fatalf("DropLenient retired sibling uncommitted unit %d (%d times) after reentrant Reach!", sibExt, bpDrop.retired[sibExt])
		}
		foundEpochFault := false
		for _, ferr := range dropErrs {
			if errors.Is(ferr, errCommittedRefsWritable) {
				foundEpochFault = true
			}
		}
		if !foundEpochFault {
			t.Fatalf("DropLenient skip errors %v missing errCommittedRefsWritable on ref #1", dropErrs)
		}
	})

	t.Run("Cursor-dirty-highwater-and-encDirty-latch", func(t *testing.T) {
		// Encrypted plain tree first so plain Cursor populates non-empty kbuf before attachMC parks it into plainKbuf!
		encPlainCfg := node.Config{PageSize: 4096, GroupTarget: 8, Encrypted: true}
		mEncPlain := newMemPager()
		wEncPlain := NewWriter(encPlainCfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mEncPlain, nil)
		for i := 0; i < 60; i++ {
			if err := wEncPlain.Put(fmt.Appendf(nil, "enc-plain-key-%05d", i), bytes.Repeat([]byte{'E'}, 32)); err != nil {
				t.Fatal(err)
			}
		}
		mEncPlain.commitAll()
		rdEncPlain := NewReader(encPlainCfg, node.LeafInterleaved{}, node.BranchPlain{}, wEncPlain.Root(), mEncPlain)

		encCfg := node.Config{PageSize: 4096, GroupTarget: 8, Encrypted: true, SpillDepth: 2}
		mEnc := newMemPager()
		wEnc := NewWriter(encCfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, mEnc, nil)
		for i := 0; i < 320; i++ {
			if err := wEnc.Put(fmt.Appendf(nil, "secret-key-%05d", i), fmt.Appendf(nil, "secret-val-%05d-%s", i, bytes.Repeat([]byte{'S'}, 48))); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < 60; i++ {
			if err := wEnc.Put(fmt.Appendf(nil, "secret-key-%05d/m", (i*11)%320), bytes.Repeat([]byte{'M'}, 40)); err != nil {
				t.Fatal(err)
			}
		}
		mEnc.commitAll()
		rdEnc := NewReader(encCfg, node.LeafInterleaved{}, node.BranchBuffered{}, wEnc.Root(), mEnc)

		// Height-3+ unencrypted plain tree so cur.stackDirty genuinely reaches >= 2.
		plainCfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
		mPlain := newMemPager()
		wPlain := NewWriter(plainCfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mPlain, nil)
		plainIdx := 0
		plainVal := bytes.Repeat([]byte{'p'}, 1500)
		if err := wPlain.Load(func() ([]byte, []byte, bool, error) {
			if plainIdx >= 750 {
				return nil, nil, false, nil
			}
			k := fmt.Appendf(nil, "plain-key-%06d", plainIdx)
			plainIdx++
			return k, plainVal, true, nil
		}); err != nil {
			t.Fatal(err)
		}
		mPlain.commitAll()
		rdPlain := NewReader(plainCfg, node.LeafInterleaved{}, node.BranchPlain{}, wPlain.Root(), mPlain)

		mTiny := newMemPager()
		wTiny := NewWriter(plainCfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mTiny, nil)
		if err := wTiny.Put([]byte("only"), []byte("one")); err != nil {
			t.Fatal(err)
		}
		mTiny.commitAll()
		rdTiny := NewReader(plainCfg, node.LeafInterleaved{}, node.BranchPlain{}, wTiny.Root(), mTiny)

		// 1. Scan encrypted plain tree first to populate cur.kbuf with encrypted plaintext,
		// then Reset onto encrypted buffered tree so attachMC stashes that backing slice into cur.plainKbuf!
		cur := rdEncPlain.Cursor()
		if !cur.First() || !cur.Next() {
			t.Fatal("rdEncPlain scan failed")
		}
		cur.Reset(rdEnc)
		// Drive multiple seeks + Next/Prev on encrypted buffered tree so resolveBuffered -> attachMC
		// stashes cur.kbuf into cur.plainKbuf and mergeCursor populates lv, runs, curLowBuf/nextLowBuf, earena, and merged runs.
		for i := 0; i < 120; i++ {
			_ = cur.SeekGE(fmt.Appendf(nil, "secret-key-%05d", (i*7)%320))
			if cur.Valid() {
				_ = cur.Next()
			}
		}
		if cap(cur.plainKbuf) == 0 {
			t.Fatal("fixture premise broken: attachMC did not populate cur.plainKbuf")
		}
		if !cur.Last() || !cur.Prev() {
			t.Fatal("rdEnc reverse step failed")
		}
		// 2. Reset onto height-3+ unencrypted plain tree (populating stackDirty >= 2, entsDirty >= 8),
		// then Reset onto 1-entry single-leaf unencrypted tree WITHOUT calling ReleasePages in between!
		cur.Reset(rdPlain)
		if !cur.First() || !cur.Last() {
			t.Fatal("rdPlain scan failed")
		}
		if cur.stackDirty < 2 || cur.entsDirty < 4 {
			t.Fatalf("fixture premise broken: stackDirty=%d (want >=2) entsDirty=%d (want >=4)",
				cur.stackDirty, cur.entsDirty)
		}
		cur.Reset(rdTiny)
		if !cur.First() {
			t.Fatal("rdTiny First failed")
		}
		if !cur.encDirty || cur.mcPool == nil || !cur.mcPool.encDirty {
			t.Fatalf("encDirty latch lost across unencrypted Reset: cur=%v mc=%v", cur.encDirty, cur.mcPool.encDirty)
		}
		for name, c := range map[string]int{
			"cur.kbuf":      cap(cur.kbuf),
			"cur.plainKbuf": cap(cur.plainKbuf),
			"mc.earena":     cap(cur.mcPool.earena),
			"mc.key":        cap(cur.mcPool.key),
		} {
			if c == 0 {
				t.Fatalf("fixture premise broken: %s had cap=0 before ReleasePages", name)
			}
		}
		hadCurLow, hadNextLow := false, false
		for _, lv := range cur.mcPool.lv[:cap(cur.mcPool.lv)] {
			hadCurLow = hadCurLow || cap(lv.curLowBuf) > 0
			hadNextLow = hadNextLow || cap(lv.nextLowBuf) > 0
		}
		if !hadCurLow || !hadNextLow {
			t.Fatalf("fixture premise broken: curLowBuf=%v nextLowBuf=%v before ReleasePages", hadCurLow, hadNextLow)
		}

		cur.ReleasePages()

		for i, lv := range cur.stack[:cap(cur.stack)] {
			if lv.page != nil {
				t.Fatalf("cur.stack[%d] retained page slice", i)
			}
		}
		for i, e := range cur.ents[:cap(cur.ents)] {
			if e.val != nil || e.kl != 0 {
				t.Fatalf("cur.ents[%d] retained entry %+v", i, e)
			}
		}
		mc := cur.mcPool
		for i, lv := range mc.lv[:cap(mc.lv)] {
			if lv.page != nil || lv.curLow != nil || lv.nextLow != nil || lv.effLow != nil || lv.effHigh != nil {
				t.Fatalf("mc.lv[%d] retained slice refs", i)
			}
			for j, msg := range lv.merged[:cap(lv.merged)] {
				if msg.Key != nil || msg.Val != nil {
					t.Fatalf("mc.lv[%d].merged[%d] retained msg slice", i, j)
				}
			}
			for _, b := range lv.curLowBuf[:cap(lv.curLowBuf)] {
				if b != 0 {
					t.Fatalf("mc.lv[%d].curLowBuf retained plaintext", i)
				}
			}
			for _, b := range lv.nextLowBuf[:cap(lv.nextLowBuf)] {
				if b != 0 {
					t.Fatalf("mc.lv[%d].nextLowBuf retained plaintext", i)
				}
			}
		}
		for i, rs := range mc.runs[:cap(mc.runs)] {
			if rs.run.page != nil || rs.run.msgs != nil || rs.cur.Key != nil || rs.prev.Key != nil {
				t.Fatalf("mc.runs[%d] retained run/msg refs", i)
			}
		}
		for name, buf := range map[string][]byte{
			"cur.kbuf":      cur.kbuf,
			"cur.plainKbuf": cur.plainKbuf,
			"mc.earena":     mc.earena,
			"mc.key":        mc.key,
		} {
			for _, b := range buf[:cap(buf)] {
				if b != 0 {
					t.Fatalf("%s retained non-zero plaintext after latched ReleasePages", name)
				}
			}
		}

		// Direct standalone mergeCursor.releasePages(false) after encrypted reset followed by
		// unencrypted reset must still honor m.encDirty on its own without Cursor's enc arg.
		var standaloneMC mergeCursor
		standaloneMC.reset(rdEnc)
		if !standaloneMC.First() {
			t.Fatal("standaloneMC.First on rdEnc failed")
		}
		standaloneMC.reset(rdPlain)
		standaloneMC.releasePages(false)
		for _, b := range standaloneMC.earena[:cap(standaloneMC.earena)] {
			if b != 0 {
				t.Fatal("standaloneMC.earena retained plaintext when releasePages(false) relied on m.encDirty")
			}
		}

		// ReleasePages while attached to mergeCursor (c.kbuf aliases mc.curKey, distinct from c.plainKbuf)
		// must explicitly scrub c.plainKbuf's separate backing array.
		curAttached := rdEncPlain.Cursor()
		if !curAttached.First() {
			t.Fatal("curAttached.First on rdEncPlain failed")
		}
		curAttached.Reset(rdEnc)
		if !curAttached.First() || curAttached.mc == nil || cap(curAttached.plainKbuf) == 0 {
			t.Fatal("curAttached failed to attach mergeCursor with stashed plainKbuf")
		}
		curAttached.ReleasePages()
		for _, b := range curAttached.plainKbuf[:cap(curAttached.plainKbuf)] {
			if b != 0 {
				t.Fatal("curAttached.plainKbuf retained plaintext when released while mc != nil")
			}
		}

		// Multi-Reset attachMC replacement: when c.plainKbuf holds a small encrypted backing array B1,
		// then unencrypted plain scan reallocates c.kbuf to a larger backing array B2, the next attachMC
		// must scrub outgoing B1 before overwriting c.plainKbuf = B2[:0].
		mBigPlain := newMemPager()
		wBigPlain := NewWriter(plainCfg, node.LeafInterleaved{}, node.BranchPlain{}, 0, mBigPlain, nil)
		for i := 0; i < 8; i++ {
			if err := wBigPlain.Put(fmt.Appendf(nil, "public-large-key-%02d-%s", i, bytes.Repeat([]byte{'P'}, 300)), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		mBigPlain.commitAll()
		rdBigPlain := NewReader(plainCfg, node.LeafInterleaved{}, node.BranchPlain{}, wBigPlain.Root(), mBigPlain)

		curGrow := rdEncPlain.Cursor()
		if !curGrow.First() {
			t.Fatal("curGrow.First on rdEncPlain failed")
		}
		curGrow.Reset(rdEnc)
		if !curGrow.First() || cap(curGrow.plainKbuf) == 0 {
			t.Fatal("curGrow failed initial attachMC")
		}
		oldB1 := curGrow.plainKbuf[:cap(curGrow.plainKbuf)]
		hadSecret := false
		for _, b := range oldB1 {
			if b != 0 {
				hadSecret = true
				break
			}
		}
		if !hadSecret {
			t.Fatal("fixture premise broken: oldB1 held no encrypted plaintext bytes")
		}
		curGrow.Reset(rdBigPlain)
		if !curGrow.First() || cap(curGrow.kbuf) <= len(oldB1) {
			t.Fatalf("fixture premise broken: rdBigPlain did not grow kbuf (%d <= %d)", cap(curGrow.kbuf), len(oldB1))
		}
		curGrow.Reset(rdEnc)
		if !curGrow.First() {
			t.Fatal("curGrow second attachMC failed")
		}
		for _, b := range oldB1 {
			if b != 0 {
				t.Fatal("attachMC dropped outgoing encrypted plainKbuf backing array without scrubbing")
			}
		}
		curGrow.ReleasePages()
	})

	t.Run("runView-Endpoints-count-divergence-and-validation", func(t *testing.T) {
		cfg := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
		m := newMemPager()
		tr := NewWriter(cfg, node.LeafInterleaved{}, node.BranchBuffered{}, 0, m, nil)
		sentinel := node.Msg{Op: 0xAA, Key: []byte("untouched-k"), Val: []byte("untouched-v")}
		same := func(a, b node.Msg) bool {
			return a.Op == b.Op && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Val, b.Val)
		}

		// 1. Slice-backed runView count mismatch & empty count.
		vEmpty := runView{t: tr, id: 1, msgs: []node.Msg{}, n: 0}
		f, l := sentinel, sentinel
		if err := vEmpty.Endpoints(&f, &l); err != nil || !same(f, sentinel) || !same(l, sentinel) {
			t.Fatalf("empty slice runView.Endpoints err=%v f=%+v l=%+v", err, f, l)
		}
		vStaleSlice := runView{
			t:    tr,
			id:   1,
			msgs: []node.Msg{{Op: opPut, Key: []byte("a"), Val: []byte("1")}},
			n:    2,
		}
		if err := vStaleSlice.Endpoints(&f, &l); !errors.Is(err, errRunCountChanged) || !same(f, sentinel) || !same(l, sentinel) {
			t.Fatalf("stale slice runView.Endpoints err=%v, want errRunCountChanged with untouched outputs", err)
		}

		// 2. In-page 0x05 and sidecar 0x07 post-view count divergence & invalid last-message op.
		var bb node.BranchBuffered
		bPage := make([]byte, cfg.PageSize)
		bb.Build(&tr.cfg, bPage, []node.Sep{{Key: []byte("m"), Ptr: 3}}, 2)
		if ok, err := bb.AppendMessage(&tr.cfg, bPage, node.Msg{Op: opPut, Key: []byte("a"), Val: []byte("1")}); err != nil || !ok {
			t.Fatalf("AppendMessage 1: %v %v", ok, err)
		}
		if ok, err := bb.AppendMessage(&tr.cfg, bPage, node.Msg{Op: opPut, Key: []byte("b"), Val: []byte("2")}); err != nil || !ok {
			t.Fatalf("AppendMessage 2: %v %v", ok, err)
		}
		vIn, err := tr.inPageRun(10, bPage)
		if err != nil || vIn.n != 2 {
			t.Fatalf("inPageRun=(%d, %v)", vIn.n, err)
		}
		var fOK, lOK node.Msg
		if err := vIn.Endpoints(&fOK, &lOK); err != nil || string(fOK.Key) != "a" || string(lOK.Key) != "b" {
			t.Fatalf("valid inPageRun.Endpoints=(%v, %q, %q)", err, fOK.Key, lOK.Key)
		}
		// Mutate bPage by appending a 3rd message after vIn captured n=2.
		if ok, err := bb.AppendMessage(&tr.cfg, bPage, node.Msg{Op: opPut, Key: []byte("c"), Val: []byte("3")}); err != nil || !ok {
			t.Fatalf("AppendMessage 3: %v %v", ok, err)
		}
		f, l = sentinel, sentinel
		if err := vIn.Endpoints(&f, &l); !errors.Is(err, errRunCountChanged) || !same(f, sentinel) || !same(l, sentinel) {
			t.Fatalf("mutated in-page count Endpoints err=%v, want errRunCountChanged with untouched outputs", err)
		}

		// Sidecar runView count divergence + corrupt validateMsg on last message leaves firstOut untouched.
		sPage := make([]byte, cfg.PageSize)
		node.InitSidecar(&tr.cfg, sPage)
		// Spill from a fresh 2-msg branch into sPage via ArmSidecar so sPage holds 2 valid messages.
		bPage2 := make([]byte, cfg.PageSize)
		bb.Build(&tr.cfg, bPage2, []node.Sep{{Key: []byte("m"), Ptr: 3}}, 2)
		_, _ = bb.AppendMessage(&tr.cfg, bPage2, node.Msg{Op: opPut, Key: []byte("a"), Val: []byte("1")})
		_, _ = bb.AppendMessage(&tr.cfg, bPage2, node.Msg{Op: opPut, Key: []byte("b"), Val: []byte("2")})
		if ok, err := bb.ArmSidecar(&tr.cfg, bPage2, sPage, 20, &tr.sc, node.Msg{Op: opPut, Key: []byte("c"), Val: []byte("3")}); err != nil || !ok {
			t.Fatalf("ArmSidecar: ok=%v err=%v", ok, err)
		}
		vSideStale := runView{t: tr, id: 20, page: sPage, side: true, n: 1}
		f, l = sentinel, sentinel
		if err := vSideStale.Endpoints(&f, &l); !errors.Is(err, errRunCountChanged) || !same(f, sentinel) || !same(l, sentinel) {
			t.Fatalf("stale sidecar count Endpoints err=%v, want errRunCountChanged with untouched outputs", err)
		}

		// Corrupt last message's Op byte in slice-backed runView: validateMsg(last) fails and firstOut stays untouched!
		vBadLast := runView{
			t: tr, id: 21, n: 2,
			msgs: []node.Msg{
				{Op: opPut, Key: []byte("a"), Val: []byte("1")},
				{Op: 99, Key: []byte("b"), Val: []byte("2")},
			},
		}
		f, l = sentinel, sentinel
		if err := vBadLast.Endpoints(&f, &l); !errors.Is(err, ErrCorrupt) || !same(f, sentinel) || !same(l, sentinel) {
			t.Fatalf("bad last message Endpoints err=%v, want ErrCorrupt with untouched firstOut/lastOut", err)
		}
	})
}
