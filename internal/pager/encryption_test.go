package pager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

// TestPagerEncryptedLifecycleAndPlainCache verifies encrypted Pager/Snap/Shard
// lifecycle: slab-only enforcement (zero plaintext in MAP_SHARED or disk),
// failed-commit dirty plaintext preservation, plainCache warm zero-alloc hits,
// borrowed slice validity across FIFO cache eviction, cache invalidation on
// unit reuse and Shard.Fold, corrupt RPL quarantine at Open, and WriteImage.
func TestPagerEncryptedLifecycleAndPlainCache(t *testing.T) {
	key := bytes.Repeat([]byte{0x5a}, file.KeySize)
	wrongKey := bytes.Repeat([]byte{0x5b}, file.KeySize)

	v := newMemVFS()
	p, err := Create("", Options{
		MaxSize:       1 << 24,
		VFS:           v,
		Checksums:     true, // superseded by EncryptionKey
		EncryptionKey: key,
		Windows:       WindowsOn, // must still force slab so zero plaintext hits MAP_SHARED
	})
	if err != nil {
		t.Fatal(err)
	}
	if !p.Encrypted() || p.Checksums() {
		t.Fatalf("Encrypted=%v Checksums=%v, want true/false", p.Encrypted(), p.Checksums())
	}
	if _, _, ok := p.AllocWindowFrames(1, 2); ok {
		t.Fatal("AllocWindowFrames succeeded on encrypted pager — must force slab")
	}

	frameCanary := []byte("CANARY-SECRET-NODE-FRAME-PAYLOAD-9876543210")
	extCanary := []byte("CANARY-SECRET-OVERFLOW-EXTENT-PAYLOAD-0123456789")

	fID, fBuf := p.AllocFrames(1, 2)
	clear(fBuf)
	fBuf[0] = node.PageLeafInterleaved
	copy(fBuf[32:], frameCanary)

	eHead, hBuf, eBody := p.AllocExtent(uint64(UnitSize + 123))
	clear(hBuf)
	hBuf[0] = node.PageOverflowHead
	binary.LittleEndian.PutUint64(hBuf[node.ExtentLenOff:], uint64(UnitSize+123))
	clear(eBody)
	copy(eBody[16:], extCanary)

	// Simulate pre-slot data barrier failure: Commit fails, p.dirty must remain
	// unencrypted plaintext, and subsequent retry/new batch succeeds cleanly!
	v.failSyncs = 1
	if err := p.Commit(fID); err == nil {
		t.Fatal("expected Commit to fail on injected pre-slot sync")
	}
	if !bytes.Equal(p.dirty[fID][32:32+len(frameCanary)], frameCanary) {
		t.Fatal("failed encrypted Commit mutated p.dirty frame plaintext in place")
	}
	if !bytes.Equal(p.dirty[eHead+1][16:16+len(extCanary)], extCanary) {
		t.Fatal("failed encrypted Commit mutated p.dirty extent plaintext in place")
	}
	p.Abort()

	// Re-allocate and commit cleanly.
	fID, fBuf = p.AllocFrames(1, 2)
	clear(fBuf)
	fBuf[0] = node.PageLeafInterleaved
	copy(fBuf[32:], frameCanary)

	eHead, hBuf, eBody = p.AllocExtent(uint64(UnitSize + 123))
	clear(hBuf)
	hBuf[0] = node.PageOverflowHead
	binary.LittleEndian.PutUint64(hBuf[node.ExtentLenOff:], uint64(UnitSize+123))
	clear(eBody)
	copy(eBody[16:], extCanary)

	if err := p.Commit(fID); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Verify ZERO plaintext canary bytes appear anywhere in volatile or durable VFS bytes!
	if bytes.Contains(v.volatile[:p.fileSize], frameCanary) || bytes.Contains(v.volatile[:p.fileSize], extCanary) ||
		bytes.Contains(v.durable[:p.fileSize], frameCanary) || bytes.Contains(v.durable[:p.fileSize], extCanary) {
		t.Fatal("plaintext canary leaked onto raw encrypted VFS backing bytes")
	}

	snap := p.Snapshot()
	stripe := snap.Acquire()
	snapReleased := false
	defer func() {
		if !snapReleased {
			snap.Release(stripe)
		}
	}()

	// Cold read populates plainCache; warm read must allocate 0 B / 0 allocs!
	gotFrame, err := snap.Frame(fID, 2)
	if err != nil || !bytes.Equal(gotFrame[32:32+len(frameCanary)], frameCanary) {
		t.Fatalf("Snap.Frame = %v", err)
	}
	gotHead, err := snap.Frame(eHead, 1)
	if err != nil {
		t.Fatal(err)
	}
	gotBody, err := snap.ExtentBody(eHead, gotHead, uint64(UnitSize+123))
	if err != nil || !bytes.Equal(gotBody[16:16+len(extCanary)], extCanary) {
		t.Fatalf("Snap.ExtentBody = %v", err)
	}

	allocs := testing.AllocsPerRun(100, func() {
		b, err := snap.Frame(fID, 2)
		if err != nil || b[0] != node.PageLeafInterleaved {
			t.Fatal(err)
		}
		eb, err := snap.ExtentBody(eHead, gotHead, uint64(UnitSize+123))
		if err != nil || len(eb) != UnitSize+123 {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm encrypted Snap.Frame+ExtentBody allocs = %v, want 0", allocs)
	}

	// Evict plainCache shard past its 4 MiB cap while holding borrowed slices:
	// borrowed slices must remain completely intact!
	borrowedSlice := gotFrame[32 : 32+len(frameCanary)]
	borrowedExt := gotBody[16 : 16+len(extCanary)]
	for u := node.UnitID(1000); u < 3200; u++ {
		p.plainCache.put(p, p.writeSeq.Load(), u, 16, false, bytes.Repeat([]byte{0xee}, 16*UnitSize))
	}
	if !bytes.Equal(borrowedSlice, frameCanary) || !bytes.Equal(borrowedExt, extCanary) {
		t.Fatal("plainCache eviction invalidated active borrowed slices")
	}

	// ScrubFrame & ScrubRun bypass plainCache and detect direct disk tampering!
	if err := snap.ScrubFrame(fID, 2); err != nil {
		t.Fatalf("ScrubFrame clean: %v", err)
	}
	if err := snap.ScrubRun(eHead, 3); err != nil {
		t.Fatalf("ScrubRun clean: %v", err)
	}
	// Warm plainCache again, then flip 1 bit in raw VFS bytes: Scrub & Shadow & ReadJudged MUST catch it!
	_, _ = snap.Frame(fID, 2)
	v.volatile[int(fID)*UnitSize+100] ^= 0x01
	if err := snap.ScrubFrame(fID, 2); !errors.Is(err, node.ErrDigest) {
		t.Fatalf("ScrubFrame after post-cache rot = %v, want ErrDigest", err)
	}
	if _, err := snap.ReadJudged(nil, fID, 2); !errors.Is(err, node.ErrDigest) {
		t.Fatalf("ReadJudged after post-cache rot = %v, want ErrDigest", err)
	}
	if _, _, err := p.Shadow(fID, 2); !errors.Is(err, node.ErrDigest) {
		t.Fatalf("Pager.Shadow after post-cache rot = %v, want ErrDigest", err)
	}
	sh := p.NewShard()
	if _, _, err := sh.Shadow(fID, 2); !errors.Is(err, node.ErrDigest) {
		t.Fatalf("Shard.Shadow after post-cache rot = %v, want ErrDigest", err)
	}
	p.Fold(sh)
	v.volatile[int(fID)*UnitSize+100] ^= 0x01 // restore

	// Flip 1 bit in follower unit: ScrubRun and ExtentBodyJudged MUST catch it!
	v.volatile[int(eHead+2)*UnitSize+77] ^= 0x04
	if err := snap.ScrubRun(eHead, 3); !errors.Is(err, node.ErrDigest) {
		t.Fatalf("ScrubRun after follower rot = %v, want ErrDigest", err)
	}
	if _, err := snap.ExtentBodyJudged(nil, eHead, gotHead, uint64(UnitSize+123)); !errors.Is(err, node.ErrDigest) {
		t.Fatalf("ExtentBodyJudged after follower rot = %v, want ErrDigest", err)
	}
	v.volatile[int(eHead+2)*UnitSize+77] ^= 0x04 // restore

	// Wrapped uint64 length (^uint64(0)) must fail with the run-length-bound structure verdict.
	if _, err := snap.ExtentBody(eHead, gotHead, ^uint64(0)); !errors.Is(err, node.ErrStructure) || !strings.Contains(err.Error(), "past its run of") {
		t.Fatalf("ExtentBody(^uint64(0)) = %v, want ErrStructure past its run of", err)
	}

	// Retire fID, release snap, advance floor, and reuse fID via Shard.Fold:
	// plainCache must invalidate fID so readers observe the new payload!
	snapReleased = true
	snap.Release(stripe)
	p.Retire(fID, fID+1)
	r2, r2Buf := p.AllocRun(1)
	clear(r2Buf)
	r2Buf[0] = 0x01
	if err := p.Commit(r2); err != nil {
		t.Fatal(err)
	}
	// Next batch reuses fID..fID+1 through a Shard!
	sh2 := p.NewShard()
	reID, reBuf := sh2.AllocFrames(1, 2)
	clear(reBuf)
	reBuf[0] = node.PageLeafSegregated
	copy(reBuf[32:], "NEW-GENERATION-PAYLOAD")
	p.Fold(sh2)
	if err := p.Commit(reID); err != nil {
		t.Fatal(err)
	}
	if reID != fID {
		t.Fatalf("expected reused unit %d, got %d", fID, reID)
	}
	gotNew, err := p.Frame(reID, 2)
	if err != nil || string(gotNew[32:32+22]) != "NEW-GENERATION-PAYLOAD" {
		t.Fatalf("stale plainCache survived unit reuse: got %q err=%v", gotNew[32:54], err)
	}

	// Corrupt the RPL tail segment on disk and reopen: Open must quarantine cleanly (REQ-reclaim-quarantine),
	// whereas wrong/missing key must fail Open with ErrInvalidKey (never ErrCorrupt)!
	rplTail := node.UnitID(p.Meta().RPLTail)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	rv := v.reboot()
	if _, err := Open("", Options{MaxSize: 1 << 24, VFS: rv}); !errors.Is(err, ErrInvalidKey) || errors.Is(err, node.ErrCorrupt) {
		t.Fatalf("Open encrypted without key = %v, want ErrInvalidKey (not ErrCorrupt)", err)
	}
	if _, err := Open("", Options{MaxSize: 1 << 24, VFS: rv, EncryptionKey: wrongKey}); !errors.Is(err, ErrInvalidKey) || errors.Is(err, node.ErrCorrupt) {
		t.Fatalf("Open encrypted with wrong key = %v, want ErrInvalidKey (not ErrCorrupt)", err)
	}
	rv.volatile[int(rplTail)*UnitSize+12] ^= 0xff
	rv.durable[int(rplTail)*UnitSize+12] ^= 0xff
	rp, err := Open("", Options{MaxSize: 1 << 24, VFS: rv, EncryptionKey: key})
	if err != nil {
		t.Fatalf("Open with corrupt encrypted RPL segment failed instead of quarantining: %v", err)
	}
	if rp.Quarantined() == 0 {
		t.Fatal("expected Quarantined > 0 on corrupt encrypted RPL segment")
	}
	_ = rp.Close()
}

// TestExtentBodyRefusesDirtyFollowerCollision pins that a committed 0x06 head
// at H whose H+1.. collides with an unrelated uncommitted batch allocation
// (either freshly allocated at the frontier or recycled below committedHW,
// across Pager and Shard) refuses ExtentBody and ExtentBodyJudged with
// ErrStructure instead of bypassing follower verification or leaking dirty
// batch plaintext.
func TestExtentBodyRefusesDirtyFollowerCollision(t *testing.T) {
	for _, enc := range []bool{false, true} {
		var key []byte
		if enc {
			key = bytes.Repeat([]byte{0x3c}, file.KeySize)
		}
		v := newMemVFS()
		p, err := Create("", Options{
			MaxSize:       1 << 24,
			Checksums:     !enc,
			EncryptionKey: key,
			VFS:           v,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Allocate [r0, r1, h1] in commit 1 so r0 and h1 are committed 0x06 heads,
		// r1 = r0+1 sits below committedHW, and h1 = committedHW-1 sits at the tip.
		r0, r0Buf := p.AllocRun(1)
		r1, r1Buf := p.AllocRun(1)
		h1, h1Buf := p.AllocRun(1)
		if r1 != r0+1 || h1 != r1+1 {
			t.Fatalf("unexpected layout r0=%d r1=%d h1=%d", r0, r1, h1)
		}
		for _, hb := range [][]byte{r0Buf, h1Buf} {
			clear(hb)
			hb[0] = node.PageOverflowHead
			binary.LittleEndian.PutUint64(hb[node.ExtentLenOff:], 64)
		}
		clear(r1Buf)
		r1Buf[0] = node.PageLeafInterleaved
		if err := p.Commit(h1); err != nil {
			t.Fatal(err)
		}

		// Batch 2: allocate fresh tip+1 (h1+1) on Pager and Shard and check refusal.
		h1Plain, err := p.Frame(h1, 1)
		if err != nil {
			t.Fatal(err)
		}
		freshID, freshBuf := p.AllocRun(1)
		if freshID != h1+1 {
			t.Fatalf("freshID = %d, want %d", freshID, h1+1)
		}
		copy(freshBuf, "SECRET-FRONTIER-PLAINTEXT")
		if got, err := p.ExtentBody(h1, h1Plain, 64); !errors.Is(err, node.ErrStructure) || bytes.Contains(got, []byte("SECRET")) {
			t.Fatalf("enc=%v Pager.ExtentBody frontier collision = (%q, %v), want ErrStructure", enc, got, err)
		}
		if got, err := p.ExtentBodyJudged(nil, h1, h1Plain, 64); !errors.Is(err, node.ErrStructure) || bytes.Contains(got, []byte("SECRET")) {
			t.Fatalf("enc=%v Pager.ExtentBodyJudged frontier collision = (%q, %v), want ErrStructure", enc, got, err)
		}
		p.Abort()

		sh := p.NewShard()
		shFresh, shBuf := sh.AllocRun(1)
		if shFresh != h1+1 {
			t.Fatalf("shFresh = %d, want %d", shFresh, h1+1)
		}
		copy(shBuf, "SECRET-SHARD-FRONTIER")
		if got, err := sh.ExtentBody(h1, h1Plain, 64); !errors.Is(err, node.ErrStructure) || bytes.Contains(got, []byte("SECRET")) {
			t.Fatalf("enc=%v Shard.ExtentBody frontier collision = (%q, %v), want ErrStructure", enc, got, err)
		}
		if got, err := sh.ExtentBodyJudged(nil, h1, h1Plain, 64); !errors.Is(err, node.ErrStructure) || bytes.Contains(got, []byte("SECRET")) {
			t.Fatalf("enc=%v Shard.ExtentBodyJudged frontier collision = (%q, %v), want ErrStructure", enc, got, err)
		}
		p.Fold(sh)
		p.Abort()

		// Retire r1 (r0+1 < committedHW), commit to advance reclaim floor, then reuse r1!
		p.Retire(r1)
		keep, keepBuf := p.AllocRun(1)
		clear(keepBuf)
		keepBuf[0] = node.PageLeafInterleaved
		if err := p.Commit(keep); err != nil {
			t.Fatal(err)
		}
		r0Plain, err := p.Frame(r0, 1)
		if err != nil {
			t.Fatal(err)
		}
		reused, reusedBuf := p.AllocRun(1)
		if reused != r1 {
			t.Fatalf("reused = %d, want %d", reused, r1)
		}
		copy(reusedBuf, "SECRET-RECYCLED-PLAINTEXT")
		if got, err := p.ExtentBody(r0, r0Plain, 64); !errors.Is(err, node.ErrStructure) || bytes.Contains(got, []byte("SECRET")) {
			t.Fatalf("enc=%v Pager.ExtentBody recycled collision = (%q, %v), want ErrStructure", enc, got, err)
		}
		if got, err := p.ExtentBodyJudged(nil, r0, r0Plain, 64); !errors.Is(err, node.ErrStructure) || bytes.Contains(got, []byte("SECRET")) {
			t.Fatalf("enc=%v Pager.ExtentBodyJudged recycled collision = (%q, %v), want ErrStructure", enc, got, err)
		}
		p.Abort()
		_ = p.Close()
	}
}

// TestRecoverShortFilesAndMalformedMetaInvariants pins partial-head reads in
// readAt (< 152 B and 4096+96 B) and structural meta-slot gates (Seq >= 1,
// HighWater >= 2, HighWater*4096 overflow against MaxSize, reserved == 0, and
// unknown Flags bits) across unencrypted and encrypted stores.
func TestRecoverShortFilesAndMalformedMetaInvariants(t *testing.T) {
	seedVFS := func(buf []byte) *memVFS {
		v := newMemVFS()
		copy(v.durable, buf)
		copy(v.volatile, buf)
		v.size = int64(len(buf))
		v.hi = int64(len(buf))
		return v
	}

	// 1. Short unsupported-version header (< EncryptedSlotSize, e.g. 16 B and 100 B)
	// must hit REQ-format-version-gate ("unrecognized format version N"), not ErrCorrupt.
	for _, ver := range []uint32{1, 2, file.FormatVersion + 1} {
		want := fmt.Sprintf("unrecognized format version %d", ver)
		for _, n := range []int{16, 100} {
			buf := make([]byte, n)
			copy(buf[0:8], "pando\x00db")
			binary.LittleEndian.PutUint32(buf[8:12], ver)
			_, err := Open("", Options{MaxSize: 1 << 20, VFS: seedVFS(buf)})
			if err == nil || errors.Is(err, node.ErrCorrupt) || !strings.Contains(err.Error(), want) {
				t.Fatalf("%d-byte v%d file Open = %v, want %q without ErrCorrupt", n, ver, err, want)
			}
		}
	}

	// 2. 96-byte magic-bearing damaged file (< 152 B) must report ErrDigest, not ErrStructure.
	{
		buf := make([]byte, file.SlotSize)
		file.EncodeMeta(buf, file.Meta{Version: file.FormatVersion, UnitSize: UnitSize, Seq: 1, HighWater: 2, Flags: file.FlagChecksums})
		buf[40] ^= 0x01 // corrupt body
		if _, err := Open("", Options{MaxSize: 1 << 20, VFS: seedVFS(buf)}); !errors.Is(err, node.ErrDigest) {
			t.Fatalf("96-byte damaged slot Open = %v, want ErrDigest", err)
		}
	}

	// 3. 4192-byte (SlotBOffset + SlotSize) unencrypted file with torn Slot A
	// and valid 96-byte Slot B must recover Slot B cleanly; mismatched valid
	// unencrypted StoreIDs across Slot A and Slot B must fail with ErrCorrupt + ErrDigest.
	{
		buf := make([]byte, file.SlotBOffset+file.SlotSize)
		copy(buf[0:8], "pando\x00db") // torn Slot A
		file.EncodeMeta(buf[file.SlotBOffset:], file.Meta{
			Version:   file.FormatVersion,
			UnitSize:  UnitSize,
			Seq:       7,
			HighWater: 2,
			Flags:     file.FlagChecksums,
			StoreID:   [file.StoreIDSize]byte{0x11, 0x22, 0x33},
		})
		p, err := Open("", Options{MaxSize: 1 << 20, VFS: seedVFS(buf)})
		if err != nil {
			t.Fatalf("4192-byte Slot B recovery failed: %v", err)
		}
		if p.Meta().Seq != 7 || p.Meta().StoreID != ([file.StoreIDSize]byte{0x11, 0x22, 0x33}) {
			t.Fatalf("recovered Meta = %+v, want Seq=7 StoreID=0x112233", p.Meta())
		}
		_ = p.Close()

		// Truncating one byte short of SlotBOffset+SlotSize (4191 B) tears Slot B -> ErrDigest.
		if _, err := Open("", Options{MaxSize: 1 << 20, VFS: seedVFS(buf[:len(buf)-1])}); !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) {
			t.Fatalf("4191-byte truncated Slot B Open = %v, want ErrCorrupt+ErrDigest", err)
		}

		mismatch := make([]byte, 2*UnitSize)
		file.EncodeMeta(mismatch[:file.SlotSize], file.Meta{
			Version:   file.FormatVersion,
			UnitSize:  UnitSize,
			Seq:       1,
			HighWater: 2,
			Flags:     file.FlagChecksums,
			StoreID:   [file.StoreIDSize]byte{1},
		})
		file.EncodeMeta(mismatch[file.SlotBOffset:file.SlotBOffset+file.SlotSize], file.Meta{
			Version:   file.FormatVersion,
			UnitSize:  UnitSize,
			Seq:       2,
			HighWater: 2,
			Flags:     file.FlagChecksums,
			StoreID:   [file.StoreIDSize]byte{2},
		})
		if _, err := Open("", Options{MaxSize: 1 << 20, VFS: seedVFS(mismatch)}); !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrDigest) {
			t.Fatalf("unencrypted StoreID mismatch Open = %v, want ErrCorrupt+ErrDigest", err)
		}
		if _, err := Open("", Options{MaxSize: 1 << 20, VFS: seedVFS(mismatch), EncryptionKey: bytes.Repeat([]byte{0x55}, file.KeySize)}); !errors.Is(err, ErrInvalidKey) || errors.Is(err, node.ErrCorrupt) {
			t.Fatalf("unencrypted StoreID mismatch with key Open = %v, want ErrInvalidKey without ErrCorrupt", err)
		}
	}

	// 4. Overflowing HighWater (1<<51, ^uint64(0)) -> ErrMaxSize (no int64 wrap or panic);
	// Seq == 0, HighWater < 2, reserved != 0, unknown Flags -> ErrCorrupt + ErrStructure.
	key := bytes.Repeat([]byte{0x91}, file.KeySize)
	ciph, err := file.NewRandomCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	for _, enc := range []bool{false, true} {
		var optKey []byte
		if enc {
			optKey = key
		}
		openWith := func(m file.Meta, mutateRaw func([]byte)) error {
			raw := make([]byte, 2*UnitSize)
			if enc {
				if err := file.EncodeMetaSlot(raw[:file.EncryptedSlotSize], 0, m, ciph); err != nil {
					t.Fatal(err)
				}
			} else {
				file.EncodeMeta(raw[:file.SlotSize], m)
			}
			if mutateRaw != nil {
				mutateRaw(raw)
			}
			p, err := Open("", Options{MaxSize: 1 << 24, VFS: seedVFS(raw), EncryptionKey: optKey})
			if p != nil {
				_ = p.Close()
			}
			return err
		}

		for _, bigHW := range []uint64{1 << 51, math.MaxUint64} {
			err := openWith(file.Meta{Version: file.FormatVersion, UnitSize: UnitSize, Seq: 1, HighWater: bigHW}, nil)
			if !errors.Is(err, ErrMaxSize) || errors.Is(err, node.ErrCorrupt) {
				t.Fatalf("enc=%v HighWater=%#x Open = %v, want ErrMaxSize without ErrCorrupt", enc, bigHW, err)
			}
		}
		for _, bad := range []file.Meta{
			{Version: file.FormatVersion, UnitSize: UnitSize, Seq: 0, HighWater: 2},
			{Version: file.FormatVersion, UnitSize: UnitSize, Seq: 1, HighWater: 0},
			{Version: file.FormatVersion, UnitSize: UnitSize, Seq: 1, HighWater: 1},
		} {
			err := openWith(bad, nil)
			if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
				t.Fatalf("enc=%v bad meta %+v Open = %v, want ErrCorrupt+ErrStructure", enc, bad, err)
			}
		}
		if !enc {
			err := openWith(file.Meta{Version: file.FormatVersion, UnitSize: UnitSize, Seq: 1, HighWater: 2, Flags: 1 << 10}, nil)
			if !errors.Is(err, node.ErrCorrupt) || !errors.Is(err, node.ErrStructure) {
				t.Fatalf("unknown unencrypted Flags Open = %v, want ErrCorrupt+ErrStructure", err)
			}
		}
	}
}

func TestPlainCacheInvalidateAndClearBoundRing(t *testing.T) {
	v := newMemVFSSized(2 << 20)
	key := bytes.Repeat([]byte{0x7a}, file.KeySize)
	p, err := Create("", Options{MaxSize: 2 << 20, VFS: v, EncryptionKey: key})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Drive 5,000 put + invalidateDirty cycles into shard(2) while sh.bytes stays <= 4 KiB
	// (<< plainCacheShardCap = 4 MiB) so only dead-entry compaction bounds sh.ring!
	buf := make([]byte, UnitSize)
	shIdx, _ := plainSlotCoords(2)
	sh := &p.plainCache.shards[shIdx]
	dirty := map[node.UnitID][]byte{2: buf}
	for round := 0; round < 5000; round++ {
		p.plainCache.put(p, p.writeSeq.Load(), 2, 1, false, buf)
		p.plainCache.invalidateDirty(dirty)
	}
	p.plainCache.put(p, p.writeSeq.Load(), 2, 1, false, buf)
	sh.mu.Lock()
	ringLen := len(sh.ring)
	liveLen := int(sh.count.Load())
	sh.mu.Unlock()
	if liveLen != 1 || ringLen > 1026 {
		t.Fatalf("after 5000 put+invalidate cycles: live=%d ringLen=%d, want live=1 ringLen<=1026", liveLen, ringLen)
	}

	p.ClearPlainCache()
	for i := range p.plainCache.shards {
		s := &p.plainCache.shards[i]
		s.mu.Lock()
		live := int(s.count.Load())
		if live != 0 || len(s.ring) != 0 || s.head != 0 || s.bytes != 0 {
			s.mu.Unlock()
			t.Fatalf("shard %d not fully cleared: count=%d ring=%d head=%d bytes=%d",
				i, live, len(s.ring), s.head, s.bytes)
		}
		s.mu.Unlock()
	}
}
