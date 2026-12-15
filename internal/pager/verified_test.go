package pager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
	"github.com/zeebo/xxh3"
	"pgregory.net/rapid"
)

func TestVerifiedSetChunkBoundariesAndConcurrency(t *testing.T) {
	// 1. verifiedChunksFor and presize exact chunk-boundary matrix.
	for _, tc := range []struct {
		units node.UnitID
		want  int
	}{
		{0, 0},
		{1, 1},
		{65535, 1},
		{65536, 1},
		{65537, 2},
		{131072, 2},
		{131073, 3},
	} {
		if got := verifiedChunksFor(tc.units); got != tc.want {
			t.Fatalf("verifiedChunksFor(%d) = %d, want %d", tc.units, got, tc.want)
		}
	}

	var s verifiedSet
	// Unallocated has / clear must be safe no-ops across all chunks.
	for _, id := range []node.UnitID{0, 63, 64, 65535, 65536, 200000} {
		if s.has(id) {
			t.Fatalf("empty verifiedSet reported has(%d) == true", id)
		}
		s.clear(id)
	}
	s.presize(0)
	if s.chunks.Load() != nil {
		t.Fatal("presize(0) allocated chunks")
	}

	// Presizing 65536 allocates exactly 1 chunk; out-of-range has/clear at 65536 remain safe.
	s.presize(65536)
	cs1 := s.chunks.Load()
	if cs1 == nil || len(*cs1) != 1 {
		t.Fatalf("presize(65536) allocated %v chunks, want 1", cs1)
	}
	chunk0Ptr := (*cs1)[0]
	if s.has(65536) {
		t.Fatal("has(65536) == true with only 1 chunk allocated")
	}
	s.clear(65536)

	// 2. Seam bit addressing at [0, 63, 64, 65535 | 65536] and lazy set -> grow.
	s.set(0)
	s.set(63)
	s.set(64)
	s.set(65535)
	for _, setID := range []node.UnitID{0, 63, 64, 65535} {
		if !s.has(setID) {
			t.Fatalf("has(%d) == false after set", setID)
		}
	}
	for _, unsetID := range []node.UnitID{1, 62, 65, 65534, 65536} {
		if s.has(unsetID) {
			t.Fatalf("adjacent unset bit %d became set", unsetID)
		}
	}

	// Lazy set(65536) grows to 2 chunks while preserving chunk 0's pointer and bits.
	s.set(65536)
	cs2 := s.chunks.Load()
	if cs2 == nil || len(*cs2) != 2 {
		t.Fatalf("lazy set(65536) resulted in %v chunks, want 2", cs2)
	}
	if (*cs2)[0] != chunk0Ptr {
		t.Fatal("grow relocated chunk 0 instead of preserving *verifiedChunk pointer")
	}
	if !s.has(65535) || !s.has(65536) || s.has(65537) {
		t.Fatalf("seam bits after set(65536): 65535=%v 65536=%v 65537=%v", s.has(65535), s.has(65536), s.has(65537))
	}

	// Idempotent presize when len(*cs) >= need must not reallocate outer slice.
	s.presize(65536)
	s.presize(65537)
	if s.chunks.Load() != cs2 {
		t.Fatal("presize with len(*cs) >= need reallocated chunks slice")
	}

	// 3. Multi-chunk jump (id == 196608 -> chunk 3) and cross-chunk run [65534, 65538) clear.
	s.set(196608)
	cs4 := s.chunks.Load()
	if cs4 == nil || len(*cs4) != 4 || (*cs4)[1] == nil || (*cs4)[2] == nil || (*cs4)[3] == nil {
		t.Fatalf("multi-chunk jump set(196608) failed to populate 4 non-nil chunks: %v", cs4)
	}
	for id := node.UnitID(65534); id < 65538; id++ {
		s.set(id)
	}
	for id := node.UnitID(65534); id < 65538; id++ {
		if !s.has(id) {
			t.Fatalf("cross-chunk set missed %d", id)
		}
		s.clear(id)
		if s.has(id) {
			t.Fatalf("cross-chunk clear failed on %d", id)
		}
	}
	if !s.has(196608) || !s.has(0) {
		t.Fatal("cross-chunk clear disturbed unrelated chunks")
	}

	s.clearAll()
	if s.chunks.Load() != nil || s.has(0) || s.has(196608) {
		t.Fatal("clearAll left verified bits populated")
	}
	s.set(65536)
	if !s.has(65536) || s.has(0) {
		t.Fatal("re-growth after clearAll failed")
	}

	// 4. Concurrent grow (chunks 1..16) racing clear/has on chunk 0 under -race:
	// non-relocating *verifiedChunk guarantees zero lost clears on chunk 0.
	var raceSet verifiedSet
	raceSet.presize(65536)
	const clearKeys = 4096
	for i := 0; i < clearKeys; i++ {
		raceSet.set(node.UnitID(i * 15))
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for i := worker; i < clearKeys; i += 4 {
				id := node.UnitID(i * 15)
				raceSet.clear(id)
				if raceSet.has(id) {
					t.Errorf("concurrent clear(%d) lost under racing grow", id)
				}
			}
		}(g)
	}
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for c := 1 + worker; c <= 16; c += 4 {
				base := node.UnitID(c * 65536)
				raceSet.set(base)
				raceSet.set(base + 65535)
			}
		}(g)
	}
	close(start)
	wg.Wait()
	for i := 0; i < clearKeys; i++ {
		if id := node.UnitID(i * 15); raceSet.has(id) {
			t.Fatalf("bit %d remained set after concurrent clear + grow", id)
		}
	}
	for c := 1; c <= 16; c++ {
		base := node.UnitID(c * 65536)
		if !raceSet.has(base) || !raceSet.has(base+65535) {
			t.Fatalf("chunk %d bits missing after concurrent grow", c)
		}
	}

	// 5. End-to-end Pager verification & post-reclaim invalidation straddling 65535 | 65536
	// over a sparse OS file (zero 256 MiB heap allocation), exercising AllocWindowFrames
	// lazy verifiedSet growth on Commit when supported as well as Frame digest re-verification.
	sparsePath := filepath.Join(t.TempDir(), "seam.pando")
	sid, err := file.NewStoreID()
	if err != nil {
		t.Fatal(err)
	}
	var slotA [file.SlotSize]byte
	file.EncodeMeta(slotA[:], file.Meta{
		Version:   file.FormatVersion,
		UnitSize:  UnitSize,
		Seq:       1,
		HighWater: 65534,
		Flags:     file.FlagChecksums,
		StoreID:   sid,
	})
	f, err := os.OpenFile(sparsePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(slotA[:], 0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Truncate(65534 * UnitSize); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	p, err := Open(sparsePath, Options{
		MaxSize:     300 << 20,
		Checksums:   true,
		NoFullFsync: true,
		Windows:     WindowsOn,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })

	if cs := p.pageVerified[0].chunks.Load(); cs == nil || len(*cs) != 1 {
		t.Fatalf("Open at HighWater=65534 pre-sized %v pageVerified[0] chunks, want 1", cs)
	}
	for cls := 1; cls < slabClasses; cls++ {
		if cs := p.pageVerified[cls].chunks.Load(); cs != nil {
			t.Fatalf("Open pre-sized pageVerified[%d] = %v, want nil on 4 KiB-only open", cls, cs)
		}
	}
	if rcs := p.runVerified.bits.chunks.Load(); rcs == nil || len(*rcs) != 1 {
		t.Fatalf("Open at HighWater=65534 pre-sized %v runVerified chunks, want 1", rcs)
	}

	// Allocate 4 single-unit frames [65534, 65535, 65536, 65537] straddling the chunk seam,
	// plus an overflow extent rooted at >= 65538 in chunk 1 to exercise p.runVerified across chunk 1!
	first, buf, ok := p.AllocWindowFrames(4, 1)
	if !ok {
		first, buf = p.AllocFrames(4, 1)
	}
	if first != 65534 {
		t.Fatalf("allocated first unit = %d, want 65534", first)
	}
	for i := 0; i < 4; i++ {
		frame := buf[i*UnitSize : (i+1)*UnitSize]
		clear(frame)
		frame[0] = byte(node.PageLeafInterleaved)
		frame[8] = byte(0x40 + i)
	}
	extHead, extHB, extBody := p.AllocExtent(uint64(UnitSize + 64))
	if extHead < 65536 {
		t.Fatalf("expected extHead in chunk 1 (>= 65536), got %d", extHead)
	}
	clear(extHB)
	extHB[0] = node.PageOverflowHead
	clear(extBody)
	if err := p.Commit(first); err != nil {
		t.Fatal(err)
	}
	if !p.RunVerified(extHead) {
		t.Fatalf("post-commit RunVerified(%d) == false in chunk 1", extHead)
	}
	for i := 0; i < 4; i++ {
		id := first + node.UnitID(i)
		if !p.pageVerified.has(id, 1) {
			t.Fatalf("post-commit pageVerified.has(%d, 1) == false across chunk seam", id)
		}
		got, ferr := p.Frame(id, 1)
		if ferr != nil || got[8] != byte(0x40+i) {
			t.Fatalf("Frame(%d) = (%v, %v)", id, got, ferr)
		}
	}

	// Retire [65534, 65538) AND the 3-unit extent at extHead, commit to advance ReclaimFloor,
	// then reallocate via Pager.AllocFrames AND Shard + Fold to verify both clear pageVerified and runVerified in chunk 1!
	p.RetireRun(first, 4)
	p.RetireRun(extHead, 3)
	root2, rbuf := p.AllocFrames(1, 1)
	clear(rbuf)
	rbuf[0] = byte(node.PageLeafInterleaved)
	if err := p.Commit(root2); err != nil {
		t.Fatal(err)
	}
	reusedID, reusedBuf := p.AllocFrames(4, 1)
	if reusedID != 65534 {
		t.Fatalf("expected reclaimed seam run 65534, got %d", reusedID)
	}
	for i := 0; i < 4; i++ {
		id := reusedID + node.UnitID(i)
		if p.pageVerified.has(id, 1) {
			t.Fatalf("reallocation failed to clear pageVerified(%d, 1)", id)
		}
		frame := reusedBuf[i*UnitSize : (i+1)*UnitSize]
		clear(frame)
		frame[0] = byte(node.PageLeafInterleaved)
		frame[8] = byte(0x80 + i)
	}
	sh := p.NewShard()
	shReusedExt, shBuf := sh.AllocFrames(3, 1)
	if shReusedExt != extHead {
		t.Fatalf("expected Shard to reclaim extHead=%d, got %d", extHead, shReusedExt)
	}
	for i := 0; i < 3; i++ {
		fr := shBuf[i*UnitSize : (i+1)*UnitSize]
		clear(fr)
		fr[0] = byte(node.PageLeafInterleaved)
	}
	p.Fold(sh)
	if p.RunVerified(extHead) {
		t.Fatalf("Shard.Fold failed to clear RunVerified(%d) in chunk 1", extHead)
	}
	if err := p.Commit(reusedID); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt byte 8 of unit 65536 (chunk 1, bit 0) on disk; cold reopen Frame(65536, 1) must reject with ErrPageDigest.
	rf, err := os.OpenFile(sparsePath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var b1 [1]byte
	if _, err := rf.ReadAt(b1[:], 65536*UnitSize+8); err != nil {
		_ = rf.Close()
		t.Fatal(err)
	}
	b1[0] ^= 0xff
	if _, err := rf.WriteAt(b1[:], 65536*UnitSize+8); err != nil {
		_ = rf.Close()
		t.Fatal(err)
	}
	_ = rf.Close()

	p2, err := Open(sparsePath, Options{MaxSize: 300 << 20, Checksums: true, NoFullFsync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p2.Close() })
	if _, err := p2.Frame(65535, 1); err != nil {
		t.Fatalf("untampered Frame(65535) failed: %v", err)
	}
	if _, err := p2.Frame(65536, 1); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("tampered Frame(65536) in chunk 1 = %v, want ErrPageDigest", err)
	}
}

func TestExemptFollowerFrameRejectionAndMaxAllocEpoch(t *testing.T) {
	// 1. On the same open checksummed Pager, committing a multi-unit overflow
	// extent (both direct Pager.AllocExtent and Shard.AllocExtent + Fold) whose
	// follower unit carries forged 0x01 leaf bytes without a valid trailing XXH3
	// frame digest must leave followers unmarked in pageVerified so Pager.Frame
	// and Snap.Frame reject H+1 immediately with ErrPageDigest.
	t.Run("same-open-committed-follower-not-page-verified", func(t *testing.T) {
		p, _ := openMem(t, Options{poisonRecycled: true, Checksums: true})
		t.Cleanup(func() { _ = p.Close() })

		root, rbuf := p.AllocFrames(1, 1)
		clear(rbuf)
		rbuf[0] = byte(node.PageLeafInterleaved)

		contentLen := uint64(UnitSize + 128) // 1 head + 2 followers = 3 units
		stampExtent := func(hb, body []byte, seed byte) []byte {
			clear(hb)
			hb[0] = node.PageOverflowHead
			binary.LittleEndian.PutUint64(hb[node.ExtentLenOff:], contentLen)
			clear(body)
			body[0] = byte(node.PageLeafInterleaved) // forged 0x01 leaf header in follower 1!
			for i := 16; i < int(contentLen); i++ {
				body[i] = seed ^ byte(i)
			}
			binary.LittleEndian.PutUint64(hb[node.ExtentRunDigestOff:], xxh3.Hash(body[:contentLen]))
			return bytes.Clone(body[:contentLen])
		}

		h1, hb1, body1 := p.AllocExtent(contentLen)
		want1 := stampExtent(hb1, body1, 0x33)

		sh := p.NewShard()
		h2, hb2, body2 := sh.AllocExtent(contentLen)
		want2 := stampExtent(hb2, body2, 0x77)
		p.Fold(sh)

		if err := p.Commit(root); err != nil {
			t.Fatal(err)
		}
		sn := p.Snapshot()
		stripe := sn.Acquire()
		defer sn.Release(stripe)

		for _, tc := range []struct {
			name string
			head node.UnitID
			want []byte
		}{
			{"pager-extent", h1, want1},
			{"shard-extent", h2, want2},
		} {
			if !p.pageVerified.has(tc.head, 1) {
				t.Fatalf("%s: head %d not marked pageVerified at width 1", tc.name, tc.head)
			}
			if p.pageVerified.has(tc.head, 2) {
				t.Fatalf("%s: 1-unit extent head %d erroneously marked pageVerified at width 2", tc.name, tc.head)
			}
			for _, f := range []node.UnitID{tc.head + 1, tc.head + 2} {
				if p.pageVerified.has(f, 1) {
					t.Fatalf("%s: exempt follower %d erroneously marked pageVerified", tc.name, f)
				}
				if _, err := p.Frame(f, 1); !errors.Is(err, ErrPageDigest) {
					t.Fatalf("%s: Pager.Frame(%d, 1) = %v, want ErrPageDigest", tc.name, f, err)
				}
				if _, err := sn.Frame(f, 1); !errors.Is(err, ErrPageDigest) {
					t.Fatalf("%s: Snap.Frame(%d, 1) = %v, want ErrPageDigest", tc.name, f, err)
				}
			}
			// Cached and judged multi-unit frame reads [head, head+2) spanning head + follower fail digest verification.
			if _, err := p.Frame(tc.head, 2); !errors.Is(err, ErrPageDigest) {
				t.Fatalf("%s: Pager.Frame(%d, 2) = %v, want ErrPageDigest", tc.name, tc.head, err)
			}
			if _, err := sn.Frame(tc.head, 2); !errors.Is(err, ErrPageDigest) {
				t.Fatalf("%s: Snap.Frame(%d, 2) = %v, want ErrPageDigest", tc.name, tc.head, err)
			}
			if _, err := p.ReadJudged(nil, tc.head, 2); !errors.Is(err, ErrPageDigest) {
				t.Fatalf("%s: Pager.ReadJudged(%d, 2) = %v, want ErrPageDigest", tc.name, tc.head, err)
			}
			if _, err := sn.ReadJudged(nil, tc.head, 2); !errors.Is(err, ErrPageDigest) {
				t.Fatalf("%s: Snap.ReadJudged(%d, 2) = %v, want ErrPageDigest", tc.name, tc.head, err)
			}
			// Legitimate head + ExtentBody reads succeed on both Pager and Snap.
			hbRead, err := p.Frame(tc.head, 1)
			if err != nil {
				t.Fatalf("%s: Pager.Frame(head=%d, 1): %v", tc.name, tc.head, err)
			}
			gotP, err := p.ExtentBody(tc.head, hbRead, contentLen)
			if err != nil || !bytes.Equal(gotP, tc.want) {
				t.Fatalf("%s: Pager.ExtentBody = (len=%d, %v)", tc.name, len(gotP), err)
			}
			gotS, err := sn.ExtentBody(tc.head, hbRead, contentLen)
			if err != nil || !bytes.Equal(gotS, tc.want) {
				t.Fatalf("%s: Snap.ExtentBody = (len=%d, %v)", tc.name, len(gotS), err)
			}
		}
	})

	// 2. Across plain, checksummed, and encrypted stores on both Pager and Shard,
	// verify 3-tier MaxAllocEpoch (0 committed, 1 savepoint-frozen, 2 active;
	// fresh and reused units; huge n and ^UnitID(0) wraparound clamping) and
	// exempt follower frame rejection before and after SaveInto while ExtentBody
	// and ExtentBodyJudged succeed.
	encKey := bytes.Repeat([]byte{0x6b}, 32)
	modes := []struct {
		name      string
		opt       Options
		wantFrame error
	}{
		{"plain", Options{poisonRecycled: true}, node.ErrStructure},
		{"checksums", Options{poisonRecycled: true, Checksums: true}, ErrPageDigest},
		{"encrypted", Options{poisonRecycled: true, EncryptionKey: encKey}, ErrPageDigest},
	}

	type rwSurface interface {
		Readable(first node.UnitID, n int) bool
		Run(first node.UnitID, n int) []byte
		Frame(first node.UnitID, n int) ([]byte, error)
		ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error)
		ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error)
		ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error)
		Writable(id node.UnitID, n int) []byte
		MaxAllocEpoch(first node.UnitID, n int) uint8
		Shadow(id node.UnitID, n int) (node.UnitID, []byte, error)
		AllocFrames(frames, frameUnits int) (node.UnitID, []byte)
		AllocExtent(contentLen uint64) (node.UnitID, []byte, []byte)
	}

	for _, m := range modes {
		for _, useShard := range []bool{false, true} {
			surfName := "pager"
			if useShard {
				surfName = "shard"
			}
			t.Run(fmt.Sprintf("%s/%s", m.name, surfName), func(t *testing.T) {
				p, _ := openMem(t, m.opt)
				t.Cleanup(func() { _ = p.Close() })

				// Seed committed pages + 4 retired reusable units so reuse paths
				// (p.sinceReused on Pager, s.allocAt on Shard) are exercised!
				committedFrame, cbuf := p.AllocFrames(1, 1)
				clear(cbuf)
				cbuf[0] = byte(node.PageLeafInterleaved)
				reclaimBase, rbuf := p.AllocFrames(4, 1)
				clear(rbuf)
				if err := p.Commit(committedFrame); err != nil {
					t.Fatal(err)
				}
				p.RetireRun(reclaimBase, 4)
				anchor2, abuf := p.AllocFrames(1, 1)
				clear(abuf)
				abuf[0] = byte(node.PageLeafInterleaved)
				if err := p.Commit(anchor2); err != nil {
					t.Fatal(err)
				}

				var rw rwSurface = p
				var sh *Shard
				if useShard {
					sh = p.NewShard()
					rw = sh
				}
				save := func() (spP Savepoint, spS ShardSavepoint) {
					if useShard {
						sh.SaveInto(&spS)
					} else {
						p.SaveInto(&spP)
					}
					return
				}
				rollback := func(spP Savepoint, spS ShardSavepoint) {
					if useShard {
						sh.RollbackTo(spS)
					} else {
						p.RollbackTo(spP)
					}
				}

				// Empty dirty set fast path & non-positive n.
				if got := rw.MaxAllocEpoch(committedFrame, 1); got != 0 {
					t.Fatalf("empty dirty MaxAllocEpoch = %d, want 0", got)
				}
				if got := rw.MaxAllocEpoch(committedFrame, 0); got != 0 {
					t.Fatalf("n=0 MaxAllocEpoch = %d, want 0", got)
				}

				// Reused single-unit allocation + multi-unit allocation + 3-unit overflow extent.
				reused1, rb1 := rw.AllocFrames(1, 1)
				if reused1 != reclaimBase {
					t.Fatalf("expected reused unit %d, got %d", reclaimBase, reused1)
				}
				clear(rb1)
				rb1[0] = byte(node.PageLeafInterleaved)

				extLen := uint64(UnitSize + 200) // 1 head + 2 followers = 3 units
				extHead, extHB, extBody := rw.AllocExtent(extLen)
				clear(extHB)
				extHB[0] = node.PageOverflowHead
				binary.LittleEndian.PutUint64(extHB[node.ExtentLenOff:], extLen)
				clear(extBody)
				extBody[0] = byte(node.PageLeafInterleaved)
				for i := 8; i < int(extLen); i++ {
					extBody[i] = byte(0xA0 + (i & 0x1f))
				}
				if m.opt.Checksums {
					binary.LittleEndian.PutUint64(extHB[node.ExtentRunDigestOff:], xxh3.Hash(extBody[:extLen]))
				}
				wantExt := bytes.Clone(extBody[:extLen])

				fresh2, fb2 := rw.AllocFrames(2, 2) // two 2-unit fresh frames [fresh2, fresh2+4) in one slab
				clear(fb2)
				fb2[0] = byte(node.PageLeafInterleaved)
				fb2[2*UnitSize] = byte(node.PageLeafInterleaved)
				if rw.Writable(fresh2, 2) == nil || rw.Writable(fresh2+2, 2) == nil {
					t.Fatalf("aligned 2-unit frame heads in multi-frame slab must be Writable")
				}
				if rw.Writable(fresh2+1, 2) != nil || rw.Run(fresh2+1, 2) != nil {
					t.Fatalf("unaligned straddling span [fresh2+1, fresh2+3) must not be Writable or Run-addressable")
				}
				if _, err := rw.Frame(fresh2+1, 2); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("Frame(fresh2+1, 2) = %v, want ErrStructure", err)
				}

				// Active post-savepoint checks (epoch 2).
				for _, u := range []node.UnitID{reused1, extHead, extHead + 1, extHead + 2, fresh2, fresh2 + 1} {
					if got := rw.MaxAllocEpoch(u, 1); got != 2 {
						t.Fatalf("active unit %d MaxAllocEpoch = %d, want 2", u, got)
					}
				}
				if got := rw.MaxAllocEpoch(committedFrame, 1); got != 0 {
					t.Fatalf("committed unit %d MaxAllocEpoch = %d, want 0", committedFrame, got)
				}
				if got := rw.MaxAllocEpoch(1, math.MaxInt/UnitSize); got != 2 {
					t.Fatalf("huge span MaxAllocEpoch = %d, want 2", got)
				}
				if got := rw.MaxAllocEpoch(^node.UnitID(0)-2, 16); got != 0 {
					t.Fatalf("top-of-uint64 span wrapped to dirty units: MaxAllocEpoch = %d, want 0", got)
				}
				if got := rw.MaxAllocEpoch(reused1, 0); got != 0 {
					t.Fatalf("n=0 on dirty unit MaxAllocEpoch = %d, want 0", got)
				}
				if got := rw.MaxAllocEpoch(reused1, -5); got != 0 {
					t.Fatalf("n=-5 on dirty unit MaxAllocEpoch = %d, want 0", got)
				}

				checkExemptGuards := func(phase string, headWritable bool) {
					t.Helper()
					if (rw.Writable(extHead, 1) != nil) != headWritable {
						t.Fatalf("%s: Writable(extHead=%d, 1) non-nil=%v, want %v", phase, extHead, rw.Writable(extHead, 1) != nil, headWritable)
					}
					if rw.Writable(extHead+1, 1) != nil {
						t.Fatalf("%s: Writable(follower=%d, 1) must be nil", phase, extHead+1)
					}
					if rw.Writable(extHead, 2) != nil {
						t.Fatalf("%s: Writable([head, follower]=%d+2) must be nil", phase, extHead)
					}
					if rw.Run(extHead+1, 1) != nil {
						t.Fatalf("%s: Run(follower=%d, 1) must be nil", phase, extHead+1)
					}
					if rw.Run(extHead, 2) != nil {
						t.Fatalf("%s: Run([head, follower]=%d+2) must be nil", phase, extHead)
					}
					if _, err := rw.Frame(extHead+1, 1); !errors.Is(err, m.wantFrame) {
						t.Fatalf("%s: Frame(follower, 1) = %v, want %v", phase, err, m.wantFrame)
					}
					if _, err := rw.Frame(extHead, 2); !errors.Is(err, m.wantFrame) {
						t.Fatalf("%s: Frame([head, follower], 2) = %v, want %v", phase, err, m.wantFrame)
					}
					if _, err := rw.ReadJudged(nil, extHead+1, 1); !errors.Is(err, m.wantFrame) {
						t.Fatalf("%s: ReadJudged(follower, 1) = %v, want %v", phase, err, m.wantFrame)
					}
					if _, err := rw.ReadJudged(nil, extHead, 2); !errors.Is(err, m.wantFrame) {
						t.Fatalf("%s: ReadJudged([head, follower], 2) = %v, want %v", phase, err, m.wantFrame)
					}
					if _, _, err := rw.Shadow(extHead+1, 1); !errors.Is(err, m.wantFrame) {
						t.Fatalf("%s: Shadow(follower, 1) = %v, want %v", phase, err, m.wantFrame)
					}
					if _, _, err := rw.Shadow(extHead, 2); !errors.Is(err, m.wantFrame) {
						t.Fatalf("%s: Shadow([head, follower], 2) = %v, want %v", phase, err, m.wantFrame)
					}
					// Legitimate head + ExtentBody / ExtentBodyJudged / Readable succeed!
					if !rw.Readable(extHead, 3) {
						t.Fatalf("%s: Readable(extHead, 3) = false, want true", phase)
					}
					hbRead, err := rw.Frame(extHead, 1)
					if err != nil {
						t.Fatalf("%s: Frame(extHead, 1): %v", phase, err)
					}
					gotBody, err := rw.ExtentBody(extHead, hbRead, extLen)
					if err != nil || !bytes.Equal(gotBody, wantExt) {
						t.Fatalf("%s: ExtentBody = (len=%d, %v)", phase, len(gotBody), err)
					}
					gotJudged, err := rw.ExtentBodyJudged(nil, extHead, hbRead, extLen)
					if err != nil || !bytes.Equal(gotJudged, wantExt) {
						t.Fatalf("%s: ExtentBodyJudged = (len=%d, %v)", phase, len(gotJudged), err)
					}
				}

				checkExemptGuards("pre-savepoint", true)

				// Open savepoint: earlier allocations freeze to epoch 1!
				spP, spS := save()
				for _, u := range []node.UnitID{reused1, extHead, extHead + 1, extHead + 2, fresh2, fresh2 + 1} {
					if got := rw.MaxAllocEpoch(u, 1); got != 1 {
						t.Fatalf("frozen unit %d MaxAllocEpoch = %d, want 1", u, got)
					}
				}
				if got := rw.MaxAllocEpoch(1, math.MaxInt/UnitSize); got != 1 {
					t.Fatalf("frozen huge span MaxAllocEpoch = %d, want 1", got)
				}
				checkExemptGuards("post-savepoint", false)

				// Allocate fresh post-savepoint frame -> epoch 2 while frozen stays epoch 1.
				postFresh, pfb := rw.AllocFrames(1, 1)
				clear(pfb)
				pfb[0] = byte(node.PageLeafInterleaved)
				if got := rw.MaxAllocEpoch(postFresh, 1); got != 2 {
					t.Fatalf("post-savepoint fresh MaxAllocEpoch = %d, want 2", got)
				}
				if got := rw.MaxAllocEpoch(fresh2, 2); got != 1 {
					t.Fatalf("frozen fresh2 MaxAllocEpoch = %d, want 1", got)
				}
				loSpan := min(fresh2, postFresh)
				hiSpan := max(fresh2, postFresh)
				if got := rw.MaxAllocEpoch(loSpan, int(hiSpan-loSpan)+1); got != 2 {
					t.Fatalf("mixed epoch 1+2 span MaxAllocEpoch = %d, want 2", got)
				}
				if got := rw.MaxAllocEpoch(1, math.MaxInt/UnitSize); got != 2 {
					t.Fatalf("mixed huge span MaxAllocEpoch = %d, want 2", got)
				}

				// Rollback post-savepoint allocation: postFresh disappears (0), frozen remains dirty.
				rollback(spP, spS)
				if !useShard {
					if got := rw.MaxAllocEpoch(postFresh, 1); got != 0 {
						t.Fatalf("rolled-back postFresh MaxAllocEpoch = %d, want 0", got)
					}
				}
				p.Abort()
			})
		}
	}
}

func TestDirtyExactFrameBoundsAndSlabCoalescing(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x5a}, 32)
	modes := []struct {
		name string
		opt  Options
	}{
		{"plain", Options{poisonRecycled: true, Windows: WindowsOff}},
		{"checksums", Options{poisonRecycled: true, Checksums: true, Windows: WindowsOff}},
		{"encrypted", Options{poisonRecycled: true, EncryptionKey: encKey, Windows: WindowsOff}},
	}

	type rwSurface interface {
		Readable(first node.UnitID, n int) bool
		Run(first node.UnitID, n int) []byte
		Frame(first node.UnitID, n int) ([]byte, error)
		ReadJudged(dst []byte, first node.UnitID, n int) ([]byte, error)
		ExtentBody(head node.UnitID, hb []byte, length uint64) ([]byte, error)
		ExtentBodyJudged(dst []byte, head node.UnitID, hb []byte, length uint64) ([]byte, error)
		Writable(id node.UnitID, n int) []byte
		Shadow(id node.UnitID, n int) (node.UnitID, []byte, error)
		AllocFrames(frames, frameUnits int) (node.UnitID, []byte)
		AllocExtent(contentLen uint64) (node.UnitID, []byte, []byte)
	}

	for _, m := range modes {
		for _, useShard := range []bool{false, true} {
			surf := "pager"
			if useShard {
				surf = "shard"
			}
			t.Run(fmt.Sprintf("%s/%s", m.name, surf), func(t *testing.T) {
				rv := &recordingVFS{memVFS: newMemVFSSized(32 << 20)}
				opt := m.opt
				opt.MaxSize = 32 << 20
				opt.VFS = rv
				p, err := Create("", opt)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = p.Close() })

				var rw rwSurface = p
				var sh *Shard
				if useShard {
					sh = p.NewShard()
					rw = sh
				}

				// 1. Multi-frame 4 KiB slab AllocFrames(32, 1): each head [s4+i, s4+i+1)
				// answers only at n == 1; n == 2 straddles and ExtentBody are rejected.
				s4, b4 := rw.AllocFrames(32, 1)
				clear(b4)
				for i := 0; i < 32; i++ {
					b4[i*UnitSize] = byte(node.PageLeafInterleaved)
					b4[i*UnitSize+8] = byte(i + 1)
				}
				for _, idx := range []int{0, 1, 15, 30, 31} {
					id := s4 + node.UnitID(idx)
					if !rw.Readable(id, 1) || rw.Writable(id, 1) == nil || rw.Run(id, 1) == nil {
						t.Fatalf("4 KiB frame %d not readable/writable at n=1", id)
					}
					if f, err := rw.Frame(id, 1); err != nil || f[8] != byte(idx+1) {
						t.Fatalf("Frame(%d, 1) = (%v, %v)", id, len(f), err)
					}
					for _, badN := range []int{-1, 0, 2, 4, 32, 1 << 52, (1 << 52) + 1} {
						if rw.Readable(id, badN) {
							t.Fatalf("Readable(%d, %d) == true on 1-unit frame in 32-frame slab", id, badN)
						}
						if rw.Writable(id, badN) != nil {
							t.Fatalf("Writable(%d, %d) != nil on 1-unit frame in 32-frame slab", id, badN)
						}
						if rw.Run(id, badN) != nil {
							t.Fatalf("Run(%d, %d) != nil on 1-unit frame in 32-frame slab", id, badN)
						}
						if _, err := rw.Frame(id, badN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("Frame(%d, %d) = %v, want ErrStructure", id, badN, err)
						}
						if _, err := rw.ReadJudged(nil, id, badN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("ReadJudged(%d, %d) = %v, want ErrStructure", id, badN, err)
						}
						if _, _, err := rw.Shadow(id, badN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("Shadow(%d, %d) = %v, want ErrStructure", id, badN, err)
						}
					}
				}
				// Multi-frame node slab must NOT masquerade as an overflow extent body.
				if _, err := rw.ExtentBody(s4, b4[:UnitSize], 128); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("ExtentBody on node slab = %v, want ErrStructure", err)
				}
				if _, err := rw.ExtentBodyJudged(nil, s4, b4[:UnitSize], 128); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("ExtentBodyJudged on node slab = %v, want ErrStructure", err)
				}

				// 2. Multi-frame 8 KiB slab AllocFrames(16, 2): frame heads answer only at n == 2
				// (rejecting prefix n == 1 and straddle n == 4); interiors W+1 reject every n.
				s8, b8 := rw.AllocFrames(16, 2)
				clear(b8)
				for i := 0; i < 16; i++ {
					b8[i*2*UnitSize] = byte(node.PageLeafInterleaved)
					b8[i*2*UnitSize+8] = byte(0x80 + i)
				}
				for _, fIdx := range []int{0, 1, 7, 15} {
					head := s8 + node.UnitID(fIdx*2)
					interior := head + 1
					if !rw.Readable(head, 2) || rw.Writable(head, 2) == nil || rw.Run(head, 2) == nil {
						t.Fatalf("8 KiB frame head %d not readable/writable at n=2", head)
					}
					if f, err := rw.Frame(head, 2); err != nil || len(f) != 2*UnitSize || f[8] != byte(0x80+fIdx) {
						t.Fatalf("Frame(%d, 2) = (len=%d, %v)", head, len(f), err)
					}
					for _, badHeadN := range []int{-1, 0, 1, 3, 4, 32, 1 << 52, (1 << 52) + 2} {
						if rw.Readable(head, badHeadN) || rw.Writable(head, badHeadN) != nil || rw.Run(head, badHeadN) != nil {
							t.Fatalf("8 KiB head %d accepted bad width %d", head, badHeadN)
						}
						if _, err := rw.Frame(head, badHeadN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("Frame(head=%d, %d) = %v, want ErrStructure", head, badHeadN, err)
						}
						if _, err := rw.ReadJudged(nil, head, badHeadN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("ReadJudged(head=%d, %d) = %v, want ErrStructure", head, badHeadN, err)
						}
						if _, _, err := rw.Shadow(head, badHeadN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("Shadow(head=%d, %d) = %v, want ErrStructure", head, badHeadN, err)
						}
					}
					for _, intN := range []int{-1, 0, 1, 2, 4, 1 << 52, (1 << 52) + 1} {
						if rw.Readable(interior, intN) || rw.Writable(interior, intN) != nil || rw.Run(interior, intN) != nil {
							t.Fatalf("8 KiB interior %d accepted width %d", interior, intN)
						}
						if _, err := rw.Frame(interior, intN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("Frame(interior=%d, %d) = %v, want ErrStructure", interior, intN, err)
						}
						if _, err := rw.ReadJudged(nil, interior, intN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("ReadJudged(interior=%d, %d) = %v, want ErrStructure", interior, intN, err)
						}
						if _, _, err := rw.Shadow(interior, intN); !errors.Is(err, node.ErrStructure) {
							t.Fatalf("Shadow(interior=%d, %d) = %v, want ErrStructure", interior, intN, err)
						}
					}
				}

				// 3. Real 3-unit overflow extent still passes Readable(extHead, 1..3) and ExtentBody.
				extLen := uint64(UnitSize + 333)
				extHead, extHB, extBody := rw.AllocExtent(extLen)
				clear(extHB)
				extHB[0] = node.PageOverflowHead
				binary.LittleEndian.PutUint64(extHB[node.ExtentLenOff:], extLen)
				for i := 0; i < int(extLen); i++ {
					extBody[i] = byte(0x31 + (i % 97))
				}
				if m.opt.Checksums {
					binary.LittleEndian.PutUint64(extHB[node.ExtentRunDigestOff:], xxh3.Hash(extBody[:extLen]))
				}
				for _, okN := range []int{1, 2, 3} {
					if !rw.Readable(extHead, okN) {
						t.Fatalf("Readable(extHead=%d, %d) = false, want true", extHead, okN)
					}
				}
				if rw.Readable(extHead, 4) || rw.Readable(extHead+1, 1) || rw.Readable(extHead+1, 2) {
					t.Fatal("Readable accepted past-end or follower start on overflow extent")
				}
				if got, err := rw.ExtentBody(extHead, extHB, extLen); err != nil || !bytes.Equal(got, extBody[:extLen]) {
					t.Fatalf("ExtentBody on dirty extent = (len=%d, %v)", len(got), err)
				}

				// 4. Commit and verify unencrypted multi-frame slabs coalesce into 1 Pwrite per slab!
				if useShard {
					p.Fold(sh)
				}
				rv.resetRecording(0)
				if err := p.Commit(s4); err != nil {
					t.Fatalf("Commit: %v", err)
				}
				if len(m.opt.EncryptionKey) == 0 {
					pw := rv.snapshotPwrites()
					// Three contiguous slab allocations: s4 (32 units), s8 (32 units), extHead (3 units) -> exactly 3 data Pwrites!
					if len(pw) != 3 || pw[0].n != 32*UnitSize || pw[1].n != 32*UnitSize || pw[2].n != 3*UnitSize {
						t.Fatalf("unencrypted slab Pwrites = %+v, want [32*4096, 32*4096, 3*4096]", pw)
					}
				}
				// Verify committed frames decode at their declared geometry after Commit.
				if f, err := p.Frame(s4+31, 1); err != nil || f[8] != 32 {
					t.Fatalf("committed 4 KiB frame = (len=%d, %v)", len(f), err)
				}
				if f, err := p.Frame(s8+30, 2); err != nil || f[8] != 0x80+15 {
					t.Fatalf("committed 8 KiB frame = (len=%d, %v)", len(f), err)
				}
			})
		}
	}
}

func TestFrameVerifiedWidthClassesCrossGeometryAndPartialReuse(t *testing.T) {
	// 1. Direct frameVerified unit checks: presize only fv[0], non-power-of-two widths
	// are no-ops, clearRange(0, 1) clamps cleanly without uint64 underflow, and clearRange(pid, 1)
	// invalidates every wider class frame [h, h+(1<<cls)) covering pid without touching neighbours.
	var fv frameVerified
	fv.presize(1024)
	if fv[0].chunks.Load() == nil {
		t.Fatal("presize did not initialize fv[0]")
	}
	for cls := 1; cls < slabClasses; cls++ {
		if fv[cls].chunks.Load() != nil {
			t.Fatalf("presize initialized fv[%d]", cls)
		}
	}
	for _, badW := range []int{-1, 0, 3, 5, 7, 12, 32} {
		fv.set(10, badW)
		if fv.has(10, badW) {
			t.Fatalf("invalid frame width %d reported verified", badW)
		}
	}
	// Low-address underflow boundary at pid == 0 and pid == 1 across all classes 1,2,4,8,16.
	for _, w := range []int{1, 2, 4, 8, 16} {
		fv.set(0, w)
		fv.set(1, w)
		fv.set(20, w)
	}
	fv.clearRange(0, 1)
	for _, w := range []int{1, 2, 4, 8, 16} {
		if fv.has(0, w) {
			t.Fatalf("clearRange(0, 1) left has(0, %d) == true", w)
		}
		if !fv.has(1, w) || !fv.has(20, w) {
			t.Fatalf("clearRange(0, 1) disturbed disjoint frame at width %d", w)
		}
	}
	// Interior unit pid == 35 belongs to [20, 36) at width 16 (20 + 15 == 35),
	// [28, 36) at width 8, [32, 36) at width 4, [34, 36) at width 2, and [35, 36) at width 1,
	// while [19, 35) at width 16 ends at 34 and MUST remain verified!
	fv.set(19, 16)
	fv.set(36, 16)
	fv.set(34, 2)
	fv.set(33, 2)
	fv.clearRange(35, 1)
	if fv.has(20, 16) || fv.has(34, 2) {
		t.Fatalf("clearRange(35, 1) failed to clear straddling frames: has(20,16)=%v has(34,2)=%v", fv.has(20, 16), fv.has(34, 2))
	}
	if !fv.has(19, 16) || !fv.has(36, 16) || !fv.has(33, 2) {
		t.Fatalf("clearRange(35, 1) cleared non-overlapping frames: (19,16)=%v (36,16)=%v (33,2)=%v",
			fv.has(19, 16), fv.has(36, 16), fv.has(33, 2))
	}
	fv.reset()
	for _, w := range []int{1, 2, 4, 8, 16} {
		if fv.has(1, w) || fv.has(19, w) {
			t.Fatalf("reset left verified bit at width %d", w)
		}
	}

	// 2. Same-open checksummed Pager & Snap cross-geometry rejection + partial reuse invalidation.
	v := newMemVFS()
	p, err := Create("", Options{poisonRecycled: true, Checksums: true, MaxSize: 16 << 20, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })

	cfg4K := node.Config{PageSize: 4096, GroupTarget: 8, Checksums: true}
	cfg8K := node.Config{PageSize: 8192, GroupTarget: 8, Checksums: true}

	// Valid 4 KiB 0x03 BranchPlain followed immediately by another valid 4 KiB leaf unit!
	leaf4K, leaf4KBuf := p.AllocFrames(1, 1)
	clear(leaf4KBuf)
	(node.LeafInterleaved{}).Build(&cfg4K, leaf4KBuf, []node.Entry{{Key: []byte("a"), Val: []byte("1")}})

	branch4K, branch4KBuf := p.AllocFrames(1, 1)
	clear(branch4KBuf)
	(node.BranchPlain{}).Build(&cfg4K, branch4KBuf, []node.Sep{{Key: []byte("m"), Ptr: leaf4K}}, leaf4K)

	follow4K, follow4KBuf := p.AllocFrames(1, 1)
	clear(follow4KBuf)
	(node.LeafInterleaved{}).Build(&cfg4K, follow4KBuf, []node.Entry{{Key: []byte("z"), Val: []byte("2")}})
	if follow4K != branch4K+1 {
		t.Fatalf("expected follow4K=%d adjacent to branch4K=%d", follow4K, branch4K+1)
	}

	// Valid 8 KiB (2-unit) leaf frame [frame8K, frame8K+2) AND a second 8 KiB frame [ret8K, ret8K+2) for partial reuse.
	frame8K, frame8KBuf := p.AllocFrames(1, 2)
	clear(frame8KBuf)
	(node.LeafInterleaved{}).Build(&cfg8K, frame8KBuf, []node.Entry{{Key: []byte("wide"), Val: bytes.Repeat([]byte{'W'}, 900)}})

	ret8K, ret8KBuf := p.AllocFrames(1, 2)
	clear(ret8KBuf)
	(node.LeafInterleaved{}).Build(&cfg8K, ret8KBuf, []node.Entry{{Key: []byte("ret"), Val: bytes.Repeat([]byte{'R'}, 900)}})

	if err := p.Commit(branch4K); err != nil {
		t.Fatal(err)
	}
	sn := p.Snapshot()
	stripe := sn.Acquire()

	// Exact geometry succeeds on both Pager and Snap.
	if _, err := p.Frame(branch4K, 1); err != nil {
		t.Fatalf("Pager.Frame(branch4K, 1): %v", err)
	}
	if _, err := sn.Frame(branch4K, 1); err != nil {
		t.Fatalf("Snap.Frame(branch4K, 1): %v", err)
	}
	if _, err := p.Frame(frame8K, 2); err != nil {
		t.Fatalf("Pager.Frame(frame8K, 2): %v", err)
	}
	if _, err := sn.Frame(frame8K, 2); err != nil {
		t.Fatalf("Snap.Frame(frame8K, 2): %v", err)
	}

	// Cross-geometry reads MUST run digestOf and fail with ErrPageDigest on the same open Pager and Snap!
	if _, err := p.Frame(branch4K, 2); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("Pager.Frame(branch4K, 2) = %v, want ErrPageDigest", err)
	}
	if _, err := sn.Frame(branch4K, 2); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("Snap.Frame(branch4K, 2) = %v, want ErrPageDigest", err)
	}
	if _, err := p.Frame(frame8K, 1); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("Pager.Frame(frame8K, 1) = %v, want ErrPageDigest", err)
	}
	if _, err := sn.Frame(frame8K, 1); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("Snap.Frame(frame8K, 1) = %v, want ErrPageDigest", err)
	}
	sn.Release(stripe)

	// 3. Partial reuse of ONLY interior unit ret8K+1 from retired 8 KiB [ret8K, ret8K+2) MUST clear has(ret8K, 2)!
	if !p.pageVerified.has(ret8K, 2) {
		t.Fatalf("expected ret8K=%d verified at width 2 after Commit", ret8K)
	}
	// Retire ONLY ret8K+1 (simulating partial reclamation / interior unit reallocation) and advance ReclaimFloor.
	p.Retire(ret8K + 1)
	anchor, abuf := p.AllocFrames(1, 1)
	clear(abuf)
	abuf[0] = byte(node.PageLeafInterleaved)
	if err := p.Commit(anchor); err != nil {
		t.Fatal(err)
	}
	reusedTail, rtBuf := p.AllocFrames(1, 1)
	if reusedTail != ret8K+1 {
		t.Fatalf("expected to reclaim ret8K+1=%d, got %d", ret8K+1, reusedTail)
	}
	if p.pageVerified.has(ret8K, 2) {
		t.Fatalf("reallocating interior unit %d left pageVerified.has(%d, 2) == true", ret8K+1, ret8K)
	}
	clear(rtBuf)
	(node.LeafInterleaved{}).Build(&cfg4K, rtBuf, []node.Entry{{Key: []byte("new4k"), Val: []byte("v")}})
	if err := p.Commit(reusedTail); err != nil {
		t.Fatal(err)
	}
	// Now [ret8K, ret8K+2) has old first unit + new 4 KiB second unit -> Frame(ret8K, 2) MUST fail with ErrPageDigest!
	if _, err := p.Frame(ret8K, 2); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("Pager.Frame(ret8K=%d, 2) after interior unit reuse = %v, want ErrPageDigest", ret8K, err)
	}
	sn2 := p.Snapshot()
	st2 := sn2.Acquire()
	defer sn2.Release(st2)
	if _, err := sn2.Frame(ret8K, 2); !errors.Is(err, ErrPageDigest) {
		t.Fatalf("Snap.Frame(ret8K=%d, 2) after interior unit reuse = %v, want ErrPageDigest", ret8K, err)
	}
}

func TestExtentVerifiedAndPlainCacheMultiUnitStraddleInvalidation(t *testing.T) {
	// 1. Direct extentVerified boundary matrix: totalUnits <= 0 ignored, 1-unit vs
	// 2..16-unit (spans only) vs >= 17-unit (spans + large), span width replacement,
	// clearRange(0/1, 1) low-address bounds, ^UnitID(0) wraparound safety, and reset().
	var ev extentVerified
	for _, bad := range []int{-3, 0} {
		ev.set(10, bad)
		if ev.has(10) || len(ev.spans) != 0 || len(ev.large) != 0 {
			t.Fatalf("extentVerified.set(10, %d) mutated state", bad)
		}
	}
	// Low-address underflow check at pid == 0 and pid == 1.
	ev.set(0, 2)
	ev.set(2, 1)
	ev.clearRange(1, 1)
	if ev.has(0) || len(ev.spans) != 0 || !ev.has(2) {
		t.Fatalf("clearRange(1, 1) on [0,2) + [2,3): has(0)=%v spans=%v has(2)=%v", ev.has(0), ev.spans, ev.has(2))
	}
	ev.set(0, 3)
	ev.clearRange(0, 1)
	if ev.has(0) || len(ev.spans) != 0 || !ev.has(2) {
		t.Fatalf("clearRange(0, 1) left state: has(0)=%v spans=%v has(2)=%v", ev.has(0), ev.spans, ev.has(2))
	}

	// Replacement 20 -> 4 -> 1 cleans up ev.large and ev.spans.
	ev.set(50, 20)
	if len(ev.large) != 1 || ev.spans[50] != 20 {
		t.Fatalf("set(50, 20): spans=%v large=%v", ev.spans, ev.large)
	}
	ev.set(50, 4)
	if len(ev.large) != 0 || ev.spans[50] != 4 || !ev.has(50) {
		t.Fatalf("set(50, 4) downgrade: spans=%v large=%v", ev.spans, ev.large)
	}
	ev.set(50, 1)
	if len(ev.large) != 0 || len(ev.spans) != 0 || !ev.has(50) {
		t.Fatalf("set(50, 1) downgrade: spans=%v large=%v", ev.spans, ev.large)
	}

	// Exact 16-unit boundary [10, 26) (spans only) and 17-unit boundary [40, 57) (spans + large),
	// near-head clearRange(62, 1) on 20-unit [60, 80) removing from both spans and large,
	// cross-chunk extent [65530, 65550) cleared via chunk-1 follower 65549, and clearRange(^UnitID(0), 1).
	ev.set(10, 16)
	ev.set(40, 17)
	ev.set(60, 20)
	seamHead := node.UnitID(65530)
	ev.set(seamHead, 20)

	ev.clearRange(26, 1)              // first unit past [10, 26)
	ev.clearRange(57, 1)              // first unit past [40, 57)
	ev.clearRange(65550, 1)           // first unit past [65530, 65550)
	ev.clearRange(^node.UnitID(0), 1) // out-of-range clearRange safe no-op
	if !ev.has(10) || !ev.has(40) || !ev.has(seamHead) {
		t.Fatalf("past-end clearRange disturbed spans: 10=%v 40=%v seam=%v", ev.has(10), ev.has(40), ev.has(seamHead))
	}
	ev.clearRange(25, 1)    // last unit of [10, 26)
	ev.clearRange(56, 1)    // last unit of [40, 57)
	ev.clearRange(62, 1)    // within 15 units of [60, 80) -> must clear both spans[60] and large[60]
	ev.clearRange(65549, 1) // chunk-1 follower of chunk-0 head 65530!
	if ev.has(10) || ev.has(40) || ev.has(60) || ev.has(seamHead) || len(ev.spans) != 0 || len(ev.large) != 0 {
		t.Fatalf("follower clearRange left residue: 10=%v 40=%v 60=%v seam=%v spans=%v large=%v",
			ev.has(10), ev.has(40), ev.has(60), ev.has(seamHead), ev.spans, ev.large)
	}
	ev.set(100, 18)
	ev.reset()
	if ev.has(2) || ev.has(50) || ev.has(100) || len(ev.spans) != 0 || len(ev.large) != 0 {
		t.Fatalf("reset left residue: spans=%v large=%v", ev.spans, ev.large)
	}

	// 2. Checksummed Pager + Snap partial follower reuse of 3-unit [H, H+3) and
	// 18-unit [H18, H18+18) overflow extents (leaving 0x06 heads untouched on disk!).
	t.Run("checksums-partial-follower-reuse", func(t *testing.T) {
		v := newMemVFS()
		p, err := Create("", Options{poisonRecycled: true, Checksums: true, MaxSize: 16 << 20, VFS: v})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })

		root, rbuf := p.AllocFrames(1, 1)
		clear(rbuf)
		rbuf[0] = byte(node.PageLeafInterleaved)

		len3 := uint64(UnitSize + 250) // 1 head + 2 followers = 3 units
		h3, hb3, body3 := p.AllocExtent(len3)
		clear(hb3)
		hb3[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hb3[node.ExtentLenOff:], len3)
		for i := 0; i < int(len3); i++ {
			body3[i] = byte(0x41 + (i % 53))
		}
		binary.LittleEndian.PutUint64(hb3[node.ExtentRunDigestOff:], xxh3.Hash(body3[:len3]))

		len18 := uint64(16*UnitSize + 500) // 1 head + 17 followers = 18 units (> 16 -> large!)
		h18, hb18, body18 := p.AllocExtent(len18)
		clear(hb18)
		hb18[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hb18[node.ExtentLenOff:], len18)
		for i := 0; i < int(len18); i++ {
			body18[i] = byte(0x61 + (i % 47))
		}
		binary.LittleEndian.PutUint64(hb18[node.ExtentRunDigestOff:], xxh3.Hash(body18[:len18]))

		if err := p.Commit(root); err != nil {
			t.Fatal(err)
		}
		if !p.RunVerified(h3) || !p.RunVerified(h18) {
			t.Fatalf("expected post-commit RunVerified true for %d and %d", h3, h18)
		}

		// Reset runVerified to also prove cold Snap.ExtentBody verifies XXH3 and
		// records the full span in extentVerified (while MarkRunVerified is a no-op).
		p.runVerified.reset()
		sn := p.Snapshot()
		st := sn.Acquire()
		p.MarkRunVerified(h3)
		sn.MarkRunVerified(h3)
		shNoop := p.NewShard()
		shNoop.MarkRunVerified(h3)
		p.Fold(shNoop)
		if p.RunVerified(h3) || sn.RunVerified(h3) {
			t.Fatal("MarkRunVerified must be a no-op on Pager, Shard, and Snap")
		}

		hb3Read, err := sn.Frame(h3, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sn.ExtentBody(h3, hb3Read, len3); err != nil {
			t.Fatalf("cold Snap.ExtentBody(h3): %v", err)
		}
		hb18Read, err := sn.Frame(h18, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sn.ExtentBody(h18, hb18Read, len18); err != nil {
			t.Fatalf("cold Snap.ExtentBody(h18): %v", err)
		}
		if !p.RunVerified(h3) || !p.RunVerified(h18) {
			t.Fatal("ExtentBody did not populate span-tracked runVerified")
		}
		sn.Release(st)

		// Retire ONLY tail followers [h3+1, h3+3) and h18+17, leaving 0x06 heads h3 and h18 untouched!
		p.Retire(h3+1, h3+2, h18+17)
		adv, advBuf := p.AllocFrames(1, 1)
		clear(advBuf)
		advBuf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(adv); err != nil {
			t.Fatal(err)
		}

		reused, reusedBuf := p.AllocFrames(2, 1)
		if reused != h3+1 {
			t.Fatalf("expected reused follower run at %d, got %d", h3+1, reused)
		}
		// Allocate one more 1-unit frame to consume h18+17.
		reused18, reused18Buf := p.AllocFrames(1, 1)
		if reused18 != h18+17 {
			t.Fatalf("expected reused tail follower %d, got %d", h18+17, reused18)
		}
		for i := 0; i < 2; i++ {
			clear(reusedBuf[i*UnitSize : (i+1)*UnitSize])
			reusedBuf[i*UnitSize] = byte(node.PageLeafInterleaved)
			reusedBuf[i*UnitSize+16] = 0xCC
		}
		clear(reused18Buf)
		reused18Buf[0] = byte(node.PageLeafInterleaved)
		reused18Buf[16] = 0xDD
		if p.RunVerified(h3) || p.RunVerified(h18) {
			t.Fatalf("follower reallocation left RunVerified true: h3=%v h18=%v", p.RunVerified(h3), p.RunVerified(h18))
		}
		if err := p.Commit(reused); err != nil {
			t.Fatal(err)
		}
		if p.RunVerified(h3) || p.RunVerified(h18) {
			t.Fatalf("Commit after follower reuse re-set RunVerified on untouched heads: h3=%v h18=%v", p.RunVerified(h3), p.RunVerified(h18))
		}

		sn2 := p.Snapshot()
		st2 := sn2.Acquire()
		defer sn2.Release(st2)
		for _, tc := range []struct {
			head node.UnitID
			len  uint64
		}{
			{h3, len3},
			{h18, len18},
		} {
			// Head 0x06 frame itself is untouched and still passes Frame(head, 1)!
			hbStillOK, ferr := p.Frame(tc.head, 1)
			if ferr != nil {
				t.Fatalf("untouched 0x06 head %d Frame failed: %v", tc.head, ferr)
			}
			if _, err := p.ExtentBody(tc.head, hbStillOK, tc.len); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("Pager.ExtentBody(%d) after follower reuse = %v, want ErrExtentRunDigest", tc.head, err)
			}
			if _, err := sn2.ExtentBody(tc.head, hbStillOK, tc.len); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("Snap.ExtentBody(%d) after follower reuse = %v, want ErrExtentRunDigest", tc.head, err)
			}
		}
	})

	// 3. Encrypted plainCache multi-unit straddle invalidation (both 8 KiB frame [U, U+2)
	// reusing only U+1 and 3-unit overflow extent [H, H+3) reusing only H+2, including
	// cross-shard hitMask==0 && multiCount>0, replacement, ring eviction, and ClearPlainCache).
	t.Run("encrypted-plaincache-multi-unit-straddle", func(t *testing.T) {
		// Verify cross-shard direct unit test on plainCache where dirty unit hashes to a
		// different shard (with 0 cached entries -> hitMask == 0!) than the multi-unit head.
		pc := newPlainCache()
		var crossHead node.UnitID
		for id := node.UnitID(10); ; id++ {
			sh0, _ := plainSlotCoords(id)
			sh1, _ := plainSlotCoords(id + 1)
			if sh0 != sh1 {
				crossHead = id
				break
			}
		}
		sh0, _ := plainSlotCoords(crossHead)
		pc.put(nil, 0, crossHead, 2, false, make([]byte, 2*UnitSize))
		if pc.shards[sh0].multiCount.Load() != 1 {
			t.Fatalf("multiCount after 2-unit put = %d, want 1", pc.shards[sh0].multiCount.Load())
		}
		// Invalidating ONLY crossHead+1 (in shard sh1 != sh0, where sh1 is empty -> hitMask == 0!)
		// MUST evict (crossHead, 2, false) from shard sh0 and drop multiCount back to 0!
		pc.invalidateDirty(map[node.UnitID][]byte{crossHead + 1: nil})
		if pc.getFrame(crossHead, 2) != nil || pc.shards[sh0].multiCount.Load() != 0 {
			t.Fatalf("cross-shard straddle invalidation failed: got=%v multiCount=%d",
				pc.getFrame(crossHead, 2), pc.shards[sh0].multiCount.Load())
		}
		// Replacement of 2-unit entry with 1-unit entry at same id must also decrement multiCount to 0.
		pc.put(nil, 0, crossHead, 2, true, make([]byte, 2*UnitSize))
		pc.put(nil, 0, crossHead, 1, false, make([]byte, UnitSize))
		if pc.shards[sh0].multiCount.Load() != 0 {
			t.Fatalf("2-unit -> 1-unit replacement left multiCount = %d, want 0", pc.shards[sh0].multiCount.Load())
		}

		// End-to-end encrypted Pager + Snap partial reuse of U+1 in [U, U+2) and H+2 in [H, H+3).
		encKey := bytes.Repeat([]byte{0x4E}, file.KeySize)
		v := newMemVFS()
		p, err := Create("", Options{MaxSize: 16 << 20, EncryptionKey: encKey, VFS: v})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })

		u8, u8Buf := p.AllocFrames(1, 2)
		clear(u8Buf)
		u8Buf[0] = byte(node.PageLeafInterleaved)
		copy(u8Buf[32:], "WIDE-8K-FRAME")

		extLen := uint64(UnitSize + 321) // 1 head + 2 followers [hExt+1, hExt+3)
		hExt, hbExt, bodyExt := p.AllocExtent(extLen)
		clear(hbExt)
		hbExt[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hbExt[node.ExtentLenOff:], extLen)
		for i := 0; i < int(extLen); i++ {
			bodyExt[i] = byte(0x90 + (i % 61))
		}
		if err := p.Commit(u8); err != nil {
			t.Fatal(err)
		}

		// Warm plainCache for both (u8, 2, false) and (hExt+1, 2, true).
		if _, err := p.Frame(u8, 2); err != nil {
			t.Fatal(err)
		}
		hbDec, err := p.Frame(hExt, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.ExtentBody(hExt, hbDec, extLen); err != nil {
			t.Fatal(err)
		}
		var hExtAuth [file.AEADOverhead]byte
		copy(hExtAuth[:], hbDec[node.ExtentBodyAuthOff:node.ExtentBodyAuthOff+file.AEADOverhead])
		if p.plainCache.getFrame(u8, 2) == nil || p.plainCache.getBody(hExt+1, 2, hExtAuth[:]) == nil {
			t.Fatal("expected multi-unit frame and overflow body in plainCache")
		}

		// Retire ONLY u8+1 and hExt+2 (leaving u8, hExt, and hExt+1 untouched on disk!).
		p.Retire(u8+1, hExt+2)
		adv, advBuf := p.AllocFrames(1, 1)
		clear(advBuf)
		advBuf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(adv); err != nil {
			t.Fatal(err)
		}

		r1, r1Buf := p.AllocFrames(1, 1)
		r2, r2Buf := p.AllocFrames(1, 1)
		if r1 != u8+1 || r2 != hExt+2 {
			t.Fatalf("reused units = (%d, %d), want (%d, %d)", r1, r2, u8+1, hExt+2)
		}
		clear(r1Buf)
		r1Buf[0] = byte(node.PageLeafInterleaved)
		clear(r2Buf)
		r2Buf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(r1); err != nil {
			t.Fatal(err)
		}

		if p.plainCache.getFrame(u8, 2) != nil {
			t.Fatal("stale 8 KiB frame (u8, 2, false) survived interior unit u8+1 reuse")
		}
		if p.plainCache.getBody(hExt+1, 2, hExtAuth[:]) != nil {
			t.Fatal("stale 2-follower overflow body (hExt+1, 2, true) survived tail follower hExt+2 reuse")
		}
		for i := range p.plainCache.shards {
			if mc := p.plainCache.shards[i].multiCount.Load(); mc != 0 {
				t.Fatalf("shard %d multiCount = %d after straddle eviction, want 0", i, mc)
			}
		}

		sn := p.Snapshot()
		st := sn.Acquire()
		defer sn.Release(st)
		if _, err := p.Frame(u8, 2); !errors.Is(err, ErrPageDigest) {
			t.Fatalf("Pager.Frame(u8, 2) after interior reuse = %v, want ErrPageDigest", err)
		}
		if _, err := sn.Frame(u8, 2); !errors.Is(err, ErrPageDigest) {
			t.Fatalf("Snap.Frame(u8, 2) after interior reuse = %v, want ErrPageDigest", err)
		}
		hbStillOK, err := p.Frame(hExt, 1)
		if err != nil {
			t.Fatalf("untouched encrypted 0x06 head %d failed: %v", hExt, err)
		}
		if _, err := p.ExtentBody(hExt, hbStillOK, extLen); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("Pager.ExtentBody(hExt) after tail follower reuse = %v, want ErrExtentRunDigest", err)
		}
		if _, err := sn.ExtentBody(hExt, hbStillOK, extLen); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("Snap.ExtentBody(hExt) after tail follower reuse = %v, want ErrExtentRunDigest", err)
		}

		// Also verify ClearPlainCache resets multi and multiCount.
		p.plainCache.put(p, p.writeSeq.Load(), 500, 4, false, make([]byte, 4*UnitSize))
		p.ClearPlainCache()
		for i := range p.plainCache.shards {
			sh := &p.plainCache.shards[i]
			sh.mu.Lock()
			mc, mlen := sh.multiCount.Load(), len(sh.multi)
			sh.mu.Unlock()
			if mc != 0 || mlen != 0 {
				t.Fatalf("ClearPlainCache left shard %d multiCount=%d len(multi)=%d", i, mc, mlen)
			}
		}
	})
}

func TestWriteSeqFenceMidBatchRepopulationAndFailedWritebackCleanup(t *testing.T) {
	// 1. Direct writeSeq seqlock fence checks for cacheFrameVerified, cacheRunVerified, and plainCache.put.
	t.Run("seqlock-fence-drops-odd-and-stale-inserts", func(t *testing.T) {
		pChk, _ := openMem(t, Options{Checksums: true})
		t.Cleanup(func() { _ = pChk.Close() })

		seq0 := pChk.writeSeq.Load()
		if seq0&1 != 0 {
			t.Fatalf("initial writeSeq = %d, want even", seq0)
		}
		pChk.beginMapWrite()
		seqOdd := pChk.writeSeq.Load()
		if seqOdd != seq0+1 || seqOdd&1 == 0 {
			t.Fatalf("beginMapWrite writeSeq = %d, want odd %d", seqOdd, seq0+1)
		}
		// Odd seq0 (active map write) and pre-write seq0 (stale) must both drop insertions.
		pChk.cacheFrameVerified(10, 2, seqOdd)
		pChk.cacheFrameVerified(12, 1, seq0)
		pChk.cacheRunVerified(20, 3, seqOdd)
		pChk.cacheRunVerified(25, 2, seq0)
		if pChk.pageVerified.has(10, 2) || pChk.pageVerified.has(12, 1) || pChk.RunVerified(20) || pChk.RunVerified(25) {
			t.Fatal("cacheFrameVerified/cacheRunVerified accepted odd or stale seq0 during active map write")
		}

		pChk.endMapWrite()
		seqEven2 := pChk.writeSeq.Load()
		if seqEven2 != seq0+2 || seqEven2&1 != 0 {
			t.Fatalf("endMapWrite writeSeq = %d, want even %d", seqEven2, seq0+2)
		}
		// Stale even seq0 (< seqEven2) must still be dropped; current seqEven2 succeeds.
		pChk.cacheFrameVerified(12, 1, seq0)
		pChk.cacheRunVerified(25, 2, seq0)
		if pChk.pageVerified.has(12, 1) || pChk.RunVerified(25) {
			t.Fatal("cacheFrameVerified/cacheRunVerified accepted stale even seq0 after endMapWrite")
		}
		pChk.cacheFrameVerified(12, 1, seqEven2)
		pChk.cacheRunVerified(25, 2, seqEven2)
		if !pChk.pageVerified.has(12, 1) || !pChk.RunVerified(25) {
			t.Fatal("cacheFrameVerified/cacheRunVerified rejected current quiescent seqEven2")
		}

		// Encrypted plainCache.put seqlock checks.
		encKey := bytes.Repeat([]byte{0x3C}, file.KeySize)
		pEnc, _ := openMem(t, Options{EncryptionKey: encKey})
		t.Cleanup(func() { _ = pEnc.Close() })

		eSeq0 := pEnc.writeSeq.Load()
		pEnc.beginMapWrite()
		eOdd := pEnc.writeSeq.Load()
		payload := bytes.Repeat([]byte{0x7A}, 2*UnitSize)
		if got := pEnc.plainCache.put(pEnc, eOdd, 30, 2, false, payload); !bytes.Equal(got, payload) {
			t.Fatal("plainCache.put with odd seq did not return caller buffer")
		}
		if got := pEnc.plainCache.put(pEnc, eSeq0, 32, 2, true, payload); !bytes.Equal(got, payload) {
			t.Fatal("plainCache.put with stale seq did not return caller buffer")
		}
		var zeroAuth [file.AEADOverhead]byte
		if pEnc.plainCache.getFrame(30, 2) != nil || pEnc.plainCache.getBody(32, 2, zeroAuth[:]) != nil || pEnc.PlainCacheEntries() != 0 {
			t.Fatal("plainCache.put cached entry under odd or stale writeSeq")
		}
		pEnc.endMapWrite()
		eEven2 := pEnc.writeSeq.Load()
		pEnc.plainCache.put(pEnc, eSeq0, 30, 2, false, payload)
		if pEnc.plainCache.getFrame(30, 2) != nil {
			t.Fatal("plainCache.put cached entry under stale even writeSeq")
		}
		pEnc.plainCache.put(pEnc, eEven2, 30, 2, false, payload)
		if pEnc.plainCache.getFrame(30, 2) == nil {
			t.Fatal("plainCache.put rejected current quiescent writeSeq")
		}
	})

	// 2. Mid-batch reader re-population on checksummed and encrypted Pager, plus
	// rolled-back/aborted mmap windows and failed mid-Commit Pwrite / pre-slot Sync cleanup.
	t.Run("mid-batch-repopulation-window-rollback-and-failed-commit", func(t *testing.T) {
		rv := &recordingVFS{memVFS: newMemVFSSized(16 << 20)}
		p, err := Create("", Options{MaxSize: 16 << 20, Checksums: true, Windows: WindowsOn, VFS: rv})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })

		// Commit valid 1-unit frame u1, 2-unit frame [w2, w2+2), and 3-unit extent [h3, h3+3).
		u1, u1Buf := p.AllocFrames(1, 1)
		clear(u1Buf)
		u1Buf[0] = byte(node.PageLeafInterleaved)
		w2, w2Buf := p.AllocFrames(1, 2)
		clear(w2Buf)
		w2Buf[0] = byte(node.PageLeafInterleaved)
		extLen := uint64(UnitSize + 100)
		h3, hb3, body3 := p.AllocExtent(extLen)
		clear(hb3)
		hb3[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hb3[node.ExtentLenOff:], extLen)
		for i := 0; i < int(extLen); i++ {
			body3[i] = 0x5B
		}
		binary.LittleEndian.PutUint64(hb3[node.ExtentRunDigestOff:], xxh3.Hash(body3[:extLen]))
		if err := p.Commit(u1); err != nil {
			t.Fatal(err)
		}

		// Capture a Snap referencing Seq 1's geometry (for whitebox corrupt-reference simulation
		// after releasing its pin so u1, w2+1, and h3+2 pass ReclaimFloor!).
		oldSnap := p.Snapshot()

		p.Retire(u1, w2+1, h3+2)
		adv, advBuf := p.AllocFrames(1, 1)
		clear(advBuf)
		advBuf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(adv); err != nil {
			t.Fatal(err)
		}

		// (a) Window reuse + nested Save/RollbackTo + Abort:
		// Open window 1 reusing u1 BEFORE Save, and window 2 reusing w2+1 AFTER Save!
		win1, win1Buf, ok1 := p.AllocWindowFrames(1, 1)
		if !ok1 || win1 != u1 {
			t.Fatalf("AllocWindowFrames(1,1) = (%d, %v), want (%d, true)", win1, ok1, u1)
		}
		if p.writeSeq.Load()&1 == 0 {
			t.Fatal("openWindow did not transition writeSeq to odd")
		}
		sp := p.Save()
		win2, win2Buf, ok2 := p.AllocWindowFrames(1, 1)
		if !ok2 || win2 != w2+1 {
			t.Fatalf("AllocWindowFrames(1,1) #2 = (%d, %v), want (%d, true)", win2, ok2, w2+1)
		}
		// While windows are open (writeSeq odd!), oldSnap reads valid bytes before we clobber win2Buf:
		// writeSeq fence must prevent oldSnap from re-setting pageVerified(w2, 2)!
		if _, err := oldSnap.Frame(w2, 2); err != nil {
			t.Fatalf("oldSnap.Frame(w2, 2) before window clobber: %v", err)
		}
		if p.pageVerified.has(w2, 2) {
			t.Fatal("Snap.Frame re-populated pageVerified while write window was open (odd writeSeq)")
		}
		// Now clobber win2Buf in place (no digest!) and RollbackTo(sp):
		win2Buf[0] = 0x77
		win2Buf[100] ^= 0xFF
		p.RollbackTo(sp)
		// Window 1 is STILL open before sp, so writeSeq must still be odd!
		if p.writeSeq.Load()&1 == 0 {
			t.Fatal("RollbackTo cleared odd writeSeq while pre-savepoint window 1 remained open")
		}
		// Clobber win1Buf in place and Abort(): closes window 1, restores writeSeq to even, and leaves u1 & w2 unverified!
		win1Buf[0] = 0x77
		win1Buf[100] ^= 0xFF
		p.Abort()
		if p.writeSeq.Load()&1 != 0 {
			t.Fatal("Abort left writeSeq odd after closing all windows")
		}
		if p.pageVerified.has(u1, 1) || p.pageVerified.has(w2, 2) {
			t.Fatalf("aborted window writes left verified bits set: u1=%v w2=%v", p.pageVerified.has(u1, 1), p.pageVerified.has(w2, 2))
		}
		if _, err := oldSnap.Frame(u1, 1); !errors.Is(err, ErrPageDigest) {
			t.Fatalf("Frame(u1, 1) after aborted window clobber = %v, want ErrPageDigest", err)
		}
		if _, err := oldSnap.Frame(w2, 2); !errors.Is(err, ErrPageDigest) {
			t.Fatalf("Frame(w2, 2) after rolled-back window clobber = %v, want ErrPageDigest", err)
		}

		// Restore valid committed bytes at u1 and w2+1 so we can test slab mid-batch reader re-population + failed Pwrite!
		fix1, fix1Buf := p.AllocFrames(1, 1)
		fix2, fix2Buf := p.AllocFrames(1, 1)
		fix3, fix3Buf := p.AllocFrames(1, 1)
		if fix1 != u1 || fix2 != w2+1 || fix3 != h3+2 {
			t.Fatalf("reused = (%d, %d, %d), want (%d, %d, %d)", fix1, fix2, fix3, u1, w2+1, h3+2)
		}
		clear(fix1Buf)
		fix1Buf[0] = byte(node.PageLeafInterleaved)
		clear(fix2Buf)
		fix2Buf[0] = byte(node.PageLeafInterleaved)
		clear(fix3Buf)
		fix3Buf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(fix1); err != nil {
			t.Fatal(err)
		}

		// Now commit fresh victim run [vHead, vHead+2) + 8K [vw8, vw8+2) + 3-unit extent [vh3, vh3+3),
		// retire vHead+1, vw8+1, vh3+2, and advance ReclaimFloor!
		vPair, vPairBuf := p.AllocFrames(2, 1)
		clear(vPairBuf)
		vPairBuf[0] = byte(node.PageLeafInterleaved)
		vPairBuf[UnitSize] = byte(node.PageLeafInterleaved)
		vw8, vw8Buf := p.AllocFrames(1, 2)
		clear(vw8Buf)
		vw8Buf[0] = byte(node.PageLeafInterleaved)
		vh3, vhb3, vbody3 := p.AllocExtent(extLen)
		clear(vhb3)
		vhb3[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(vhb3[node.ExtentLenOff:], extLen)
		for i := 0; i < int(extLen); i++ {
			vbody3[i] = 0x3E
		}
		binary.LittleEndian.PutUint64(vhb3[node.ExtentRunDigestOff:], xxh3.Hash(vbody3[:extLen]))
		if err := p.Commit(vPair); err != nil {
			t.Fatal(err)
		}
		midSnap := p.Snapshot()

		p.Retire(vPair, vPair+1, vw8+1, vh3+2)
		adv2, adv2Buf := p.AllocFrames(1, 1)
		clear(adv2Buf)
		adv2Buf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(adv2); err != nil {
			t.Fatal(err)
		}

		// (b) Failed mid-Commit Pwrite after 1st Pwrite overwrote [vPair, vPair+2) with an exempt follower
		// AND after midSnap re-populated pageVerified(vPair+1, 1) mid-batch!
		allocUntil := func(targets ...node.UnitID) node.UnitID {
			need := map[node.UnitID]bool{}
			for _, id := range targets {
				need[id] = true
			}
			var last node.UnitID
			for i := 0; i < 16 && len(need) > 0; i++ {
				id, b := p.AllocFrames(1, 1)
				clear(b)
				b[0] = byte(node.PageLeafInterleaved)
				b[24] = 0xEE
				delete(need, id)
				last = id
			}
			if len(need) > 0 {
				t.Fatalf("failed to reclaim expected target units: remaining=%v", need)
			}
			return last
		}

		eReused, ehb, ebody := p.AllocExtent(1000) // 2 units -> reuses [vPair, vPair+2), making vPair+1 an exempt follower!
		if eReused != vPair {
			t.Fatalf("AllocExtent reused %d, want %d", eReused, vPair)
		}
		clear(ehb)
		ehb[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(ehb[node.ExtentLenOff:], 1000)
		clear(ebody)
		ebody[0] = byte(node.PageLeafInterleaved) // forged leaf byte without trailing frame digest!
		binary.LittleEndian.PutUint64(ehb[node.ExtentRunDigestOff:], xxh3.Hash(ebody[:1000]))

		rW8 := allocUntil(vw8 + 1)

		// Mid-batch (before Commit!), reset & re-populate pageVerified via midSnap reading old on-disk bytes!
		p.pageVerified.reset()
		p.runVerified.reset()
		if _, err := midSnap.Frame(vPair+1, 1); err != nil {
			t.Fatalf("mid-batch Snap.Frame(vPair+1): %v", err)
		}
		if _, err := midSnap.Frame(vw8, 2); err != nil {
			t.Fatalf("mid-batch Snap.Frame(vw8, 2): %v", err)
		}
		if !p.pageVerified.has(vPair+1, 1) || !p.pageVerified.has(vw8, 2) {
			t.Fatal("mid-batch Snap read did not populate pageVerified")
		}

		// Fail 2nd data Pwrite (after 1st Pwrite already overwrote lowest dirty run on disk; note vPair > prior RPL seg,
		// so fail after vPair's Pwrite by failing the last Pwrite in the batch!):
		rv.resetRecording(len(p.batchAllocs))
		if err := p.Commit(rW8); !errors.Is(err, errTransient) {
			t.Fatalf("expected mid-Commit Pwrite failure, got %v", err)
		}
		if p.writeSeq.Load()&1 != 0 {
			t.Fatal("failed Commit left writeSeq odd")
		}
		if p.pageVerified.has(vPair+1, 1) || p.pageVerified.has(vw8, 2) {
			t.Fatal("failed mid-Commit Pwrite left partially written dirty units marked verified")
		}
		p.Abort()

		// (c) Full mid-batch re-population followed by successful Commit across frame (1 & 2 units) and extent run!
		eReused2, ehb2, ebody2 := p.AllocExtent(1000)
		if eReused2 != vPair {
			t.Fatalf("AllocExtent #2 reused %d, want %d", eReused2, vPair)
		}
		clear(ehb2)
		ehb2[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(ehb2[node.ExtentLenOff:], 1000)
		clear(ebody2)
		ebody2[0] = byte(node.PageLeafInterleaved)
		binary.LittleEndian.PutUint64(ehb2[node.ExtentRunDigestOff:], xxh3.Hash(ebody2[:1000]))
		rW82 := allocUntil(vw8+1, vh3+2)

		// Mid-batch Snap reads old valid disk bytes for vw8 and vh3, re-populating pageVerified(vw8, 2) and runVerified(vh3)!
		if _, err := midSnap.Frame(vw8, 2); err != nil {
			t.Fatalf("mid-batch Snap.Frame(vw8, 2): %v", err)
		}
		vhbRead, err := midSnap.Frame(vh3, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := midSnap.ExtentBody(vh3, vhbRead, extLen); err != nil {
			t.Fatalf("mid-batch Snap.ExtentBody(vh3): %v", err)
		}
		if !p.pageVerified.has(vw8, 2) || !p.RunVerified(vh3) {
			t.Fatal("expected mid-batch Snap to re-populate pageVerified(vw8,2) and RunVerified(vh3)")
		}

		rv.resetRecording(0)
		if err := p.Commit(rW82); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if p.pageVerified.has(vPair+1, 1) || p.pageVerified.has(vw8, 2) || p.RunVerified(vh3) {
			t.Fatalf("post-Commit invalidation missed mid-batch re-populated bits: follower=%v w8=%v h3=%v",
				p.pageVerified.has(vPair+1, 1), p.pageVerified.has(vw8, 2), p.RunVerified(vh3))
		}
		if _, err := midSnap.Frame(vPair+1, 1); !errors.Is(err, ErrPageDigest) {
			t.Fatalf("post-Commit Frame(vPair+1, 1) = %v, want ErrPageDigest", err)
		}
		if _, err := midSnap.Frame(vw8, 2); !errors.Is(err, ErrPageDigest) {
			t.Fatalf("post-Commit Frame(vw8, 2) = %v, want ErrPageDigest", err)
		}
		if _, err := midSnap.ExtentBody(vh3, vhbRead, extLen); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("post-Commit ExtentBody(vh3) = %v, want ErrExtentRunDigest", err)
		}
	})
}

func TestPlainCacheVerifyMuFenceAndFailedWindowCloseParity(t *testing.T) {
	// 1. dirtyMask vs stale pre-lock hitMask inside plainCache.invalidateDirty:
	// when multiMask != 0 forces shard acquisition after the pre-lock scan saw hitMask == 0,
	// single-unit dirty entries inserted before sh.mu.Lock() must still be unlinked.
	t.Run("invalidate-dirty-uses-dirty-mask-not-stale-hit-mask", func(t *testing.T) {
		pc := newPlainCache()
		var uShard0Dirty, uMidMulti, uTarget, uTargetMulti node.UnitID
		const midShard = 1
		const targetShard = 2
		for id := node.UnitID(10); ; id++ {
			shIdx, _ := plainSlotCoords(id)
			if shIdx == 0 && uShard0Dirty == 0 {
				uShard0Dirty = id
			} else if shIdx == midShard && uMidMulti == 0 {
				uMidMulti = id
			} else if shIdx == targetShard && uTarget == 0 {
				uTarget = id
			} else if uTarget != 0 && shIdx == targetShard && id > uTarget+4 {
				uTargetMulti = id
				break
			}
		}
		// Pre-populate uShard0Dirty in shard 0 (unlocked), a 2-unit entry in shard 1 (locked below),
		// and a non-overlapping 2-unit entry in shard 2 (so shard 2 is in multiMask while hitMask
		// for shard 2 is 0 during the pre-lock scan).
		pc.put(nil, 0, uShard0Dirty, 1, false, []byte("shard0-canary"))
		pc.put(nil, 0, uMidMulti, 2, false, make([]byte, 2*UnitSize))
		pc.put(nil, 0, uTargetMulti, 2, false, make([]byte, 2*UnitSize))

		pc.shards[midShard].mu.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			pc.invalidateDirty(map[node.UnitID][]byte{
				uShard0Dirty: nil,
				uTarget:      nil,
			})
		}()
		// Once uShard0Dirty has been unlinked from shard 0, invalidateDirty is guaranteed
		// to have completed its pre-lock scan (observing hitMask bit 2 == 0) and is parked
		// on shard 1's mutex strictly before reaching shard 2.
		for pc.getFrame(uShard0Dirty, 1) != nil {
			runtime.Gosched()
		}
		pc.put(nil, 0, uTarget, 1, false, []byte("late-single"))
		pc.shards[midShard].mu.Unlock()
		<-done

		if got := pc.getFrame(uTarget, 1); got != nil {
			t.Fatalf("invalidateDirty skipped single-unit dirty key due to stale pre-lock hitMask: %q", got)
		}
		if got := pc.getFrame(uTargetMulti, 2); got == nil {
			t.Fatal("non-overlapping multi-unit entry was unexpectedly evicted")
		}
	})

	// 2. plainCache.putNode verifyMu.RLock vs sealAndWriteEncrypted and Abort verifyMu.Lock:
	// an in-flight reader miss that passed writeSeq == seq0 before Commit/Abort began must
	// complete before invalidateDirty runs so stale pre-overwrite plaintext never survives.
	t.Run("put-node-verifymu-fence-across-encrypted-commit-and-abort", func(t *testing.T) {
		encKey := bytes.Repeat([]byte{0x6C}, file.KeySize)
		rv := &recordingVFS{memVFS: newMemVFSSized(16 << 20)}
		p, err := Create("", Options{MaxSize: 16 << 20, EncryptionKey: encKey, VFS: rv})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })

		waitReaderRLock := func(onFail func()) {
			deadline := time.Now().Add(5 * time.Second)
			for {
				if !p.verifyMu.TryLock() {
					return
				}
				p.verifyMu.Unlock()
				if time.Now().After(deadline) {
					onFail()
					t.Fatal("putNode did not acquire p.verifyMu.RLock before shard lock")
				}
				runtime.Gosched()
			}
		}

		u1, u1Buf := p.AllocFrames(1, 1)
		clear(u1Buf)
		u1Buf[0] = byte(node.PageLeafInterleaved)
		u1Buf[32] = 0x11
		w2, w2Buf := p.AllocFrames(1, 2)
		clear(w2Buf)
		w2Buf[0] = byte(node.PageLeafInterleaved)
		w2Buf[32] = 0x22
		if err := p.Commit(u1); err != nil {
			t.Fatal(err)
		}
		oldSnap := p.Snapshot()

		p.Retire(u1, w2+1)
		adv, advBuf := p.AllocFrames(1, 1)
		clear(advBuf)
		advBuf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(adv); err != nil {
			t.Fatal(err)
		}
		p.ClearPlainCache()

		// (a) Single-unit reuse u1: park reader inside putNode holding verifyMu.RLock, then verify
		// encrypted Commit blocks on p.verifyMu.Lock() (!TryRLock()) before evicting stale1.
		r1, r1Buf := p.AllocFrames(1, 1)
		r2, r2Buf := p.AllocFrames(1, 1)
		if r1 != u1 || r2 != w2+1 {
			t.Fatalf("reused (%d, %d), want (%d, %d)", r1, r2, u1, w2+1)
		}
		clear(r1Buf)
		r1Buf[0] = byte(node.PageLeafInterleaved)
		r1Buf[32] = 0x99
		clear(r2Buf)
		r2Buf[0] = byte(node.PageLeafInterleaved)
		r2Buf[32] = 0x88

		seq0 := p.writeSeq.Load()
		shIdx1, _ := plainSlotCoords(u1)
		sh1 := &p.plainCache.shards[shIdx1]
		stale1 := make([]byte, UnitSize)
		stale1[0] = byte(node.PageLeafInterleaved)
		stale1[32] = 0x11

		sh1.mu.Lock()
		var r1WG sync.WaitGroup
		r1WG.Add(1)
		go func() {
			defer r1WG.Done()
			p.plainCache.put(p, seq0, u1, 1, false, stale1)
		}()
		waitReaderRLock(func() {
			sh1.mu.Unlock()
			r1WG.Wait()
		})

		commitErr := make(chan error, 1)
		go func() {
			commitErr <- p.Commit(r1)
		}()
		for {
			select {
			case err := <-commitErr:
				sh1.mu.Unlock()
				r1WG.Wait()
				t.Fatalf("encrypted Commit returned (%v) while reader putNode still held p.verifyMu.RLock", err)
			default:
			}
			if !p.verifyMu.TryRLock() {
				break
			}
			p.verifyMu.RUnlock()
			runtime.Gosched()
		}

		sh1.mu.Unlock()
		r1WG.Wait()
		if err := <-commitErr; err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if got := p.PlainCacheEntries(); got != 0 {
			t.Fatalf("PlainCacheEntries after Commit = %d, want 0 (stale putNode survived invalidateDirty)", got)
		}
		gotU1, err := oldSnap.Frame(u1, 1)
		if err != nil {
			t.Fatalf("post-Commit Frame(u1, 1): %v", err)
		}
		if gotU1[32] != 0x99 {
			t.Fatalf("Frame(u1, 1)[32] = %#x, want new committed byte 0x99", gotU1[32])
		}
		if _, err := oldSnap.Frame(w2, 2); !errors.Is(err, ErrPageDigest) {
			t.Fatalf("post-Commit Frame(w2, 2) = %v, want ErrPageDigest after w2+1 reuse", err)
		}

		// (b) 2-unit straddling reader (w2, 2) across Commit reusing w2+1, followed by Abort():
		p.ClearPlainCache()
		p.Retire(r1, r2)
		adv2, adv2Buf := p.AllocFrames(1, 1)
		clear(adv2Buf)
		adv2Buf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(adv2); err != nil {
			t.Fatal(err)
		}
		p.ClearPlainCache()

		ab1, ab1Buf := p.AllocFrames(1, 1)
		ab2, ab2Buf := p.AllocFrames(1, 1)
		if ab1 != u1 || ab2 != w2+1 {
			t.Fatalf("reused (%d, %d), want (%d, %d)", ab1, ab2, u1, w2+1)
		}
		clear(ab1Buf)
		ab1Buf[0] = byte(node.PageLeafInterleaved)
		clear(ab2Buf)
		ab2Buf[0] = byte(node.PageLeafInterleaved)

		// Force p.mapDirtied = true via a failed Commit Pwrite, then park a straddling 2-unit
		// reader putNode across p.Abort() to verify Abort holds p.verifyMu.Lock() across invalidateDirty.
		rv.resetRecording(1)
		if err := p.Commit(ab1); !errors.Is(err, errTransient) {
			t.Fatalf("expected failed Pwrite, got %v", err)
		}
		rv.resetRecording(0)

		seqAbort := p.writeSeq.Load()
		shIdx2, _ := plainSlotCoords(w2)
		sh2 := &p.plainCache.shards[shIdx2]
		stale2 := make([]byte, 2*UnitSize)
		stale2[0] = byte(node.PageLeafInterleaved)
		stale2[32] = 0x22

		sh2.mu.Lock()
		var abortReader sync.WaitGroup
		abortReader.Add(1)
		go func() {
			defer abortReader.Done()
			p.plainCache.put(p, seqAbort, w2, 2, false, stale2)
		}()
		waitReaderRLock(func() {
			sh2.mu.Unlock()
			abortReader.Wait()
		})

		abortDone := make(chan struct{})
		go func() {
			defer close(abortDone)
			p.Abort()
		}()
		for {
			select {
			case <-abortDone:
				sh2.mu.Unlock()
				abortReader.Wait()
				t.Fatal("Abort returned while reader putNode still held p.verifyMu.RLock")
			default:
			}
			if !p.verifyMu.TryRLock() {
				break
			}
			p.verifyMu.RUnlock()
			runtime.Gosched()
		}

		sh2.mu.Unlock()
		abortReader.Wait()
		<-abortDone
		if got := p.PlainCacheEntries(); got != 0 {
			t.Fatalf("PlainCacheEntries after Abort = %d, want 0", got)
		}
	})

	// 3. Failed WindowClose during RollbackTo and Abort must not leave writeSeq stuck odd
	// once the discarded window allocations are truncated out of p.batchAllocs.
	t.Run("failed-window-close-on-rollback-and-abort-restores-even-writeseq", func(t *testing.T) {
		v := newMemVFSSized(16 << 20)
		p, err := Create("", Options{MaxSize: 16 << 20, Checksums: true, Windows: WindowsOn, VFS: v})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })

		baseID, baseBuf := p.AllocFrames(1, 1)
		clear(baseBuf)
		baseBuf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(baseID); err != nil {
			t.Fatal(err)
		}
		sn := p.Snapshot()
		defer sn.Release(sn.Acquire())

		// (a) Zero pre-savepoint windows + failed WindowClose on RollbackTo(sp):
		sp0 := p.Save()
		if _, _, ok := p.AllocWindowFrames(1, 1); !ok {
			t.Fatal("expected post-savepoint window allocation")
		}
		if p.writeSeq.Load()&1 == 0 {
			t.Fatal("expected odd writeSeq while window is open")
		}
		v.failClose = 1
		p.RollbackTo(sp0)
		if p.mapWriteOpen || p.writeSeq.Load()&1 != 0 {
			t.Fatalf("RollbackTo with failed post-sp WindowClose left mapWriteOpen=%v writeSeq=%d (want false, even)",
				p.mapWriteOpen, p.writeSeq.Load())
		}
		p.pageVerified.reset()
		if _, err := sn.Frame(baseID, 1); err != nil {
			t.Fatalf("Snap.Frame(baseID): %v", err)
		}
		if !p.pageVerified.has(baseID, 1) {
			t.Fatal("pageVerified caching remained disabled after RollbackTo with failed WindowClose")
		}
		p.Abort()

		// (b) Pre-savepoint window stays open across RollbackTo(sp) even when post-sp WindowClose fails,
		// and subsequent Abort() with failed WindowClose still restores even writeSeq!
		if _, _, ok := p.AllocWindowFrames(1, 1); !ok {
			t.Fatal("expected pre-savepoint window allocation")
		}
		sp1 := p.Save()
		if _, _, ok := p.AllocWindowFrames(1, 1); !ok {
			t.Fatal("expected post-savepoint window allocation")
		}
		v.failClose = 1
		p.RollbackTo(sp1)
		if !p.mapWriteOpen || p.writeSeq.Load()&1 == 0 {
			t.Fatalf("RollbackTo cleared odd writeSeq while pre-savepoint window remained open: mapWriteOpen=%v writeSeq=%d",
				p.mapWriteOpen, p.writeSeq.Load())
		}

		v.failClose = 1
		p.Abort()
		if p.mapWriteOpen || p.writeSeq.Load()&1 != 0 {
			t.Fatalf("Abort with failed WindowClose left mapWriteOpen=%v writeSeq=%d (want false, even)",
				p.mapWriteOpen, p.writeSeq.Load())
		}
		p.pageVerified.reset()
		if _, err := sn.Frame(baseID, 1); err != nil {
			t.Fatalf("Snap.Frame(baseID) after Abort: %v", err)
		}
		if !p.pageVerified.has(baseID, 1) {
			t.Fatal("pageVerified caching remained disabled after Abort with failed WindowClose")
		}
	})

	// 4. Encrypted overflow-extent plainCache entries: head-only unit reuse invalidation
	// (both 1-follower and multi-follower), BodyAuth verification on cache hit, collision-chain
	// prefix-clone auth preservation, and short hb refusal without panicking.
	t.Run("encrypted-extent-body-head-reuse-auth-binding-and-short-hb", func(t *testing.T) {
		encKey := bytes.Repeat([]byte{0x4E}, file.KeySize)
		p, err := Create("", Options{MaxSize: 16 << 20, EncryptionKey: encKey, VFS: newMemVFSSized(16 << 20)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })

		const (
			len1 = uint64(512)            // 1 follower: [h1, h1+2)
			len2 = uint64(UnitSize + 512) // 2 followers: [h2, h2+3)
		)
		h1, hb1, b1 := p.AllocExtent(len1)
		clear(hb1)
		hb1[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hb1[node.ExtentLenOff:], len1)
		for i := range b1[:len1] {
			b1[i] = 0xA5
		}
		h2, hb2, b2 := p.AllocExtent(len2)
		clear(hb2)
		hb2[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hb2[node.ExtentLenOff:], len2)
		for i := range b2[:len2] {
			b2[i] = 0x5A
		}
		if err := p.Commit(h1); err != nil {
			t.Fatal(err)
		}
		sn := p.Snapshot()
		defer sn.Release(sn.Acquire())

		hb1Dec, err := p.Frame(h1, 1)
		if err != nil {
			t.Fatal(err)
		}
		hb2Dec, err := p.Frame(h2, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.ExtentBody(h1, hb1Dec, len1); err != nil {
			t.Fatal(err)
		}
		if _, err := p.ExtentBody(h2, hb2Dec, len2); err != nil {
			t.Fatal(err)
		}

		var auth1, auth2 [file.AEADOverhead]byte
		copy(auth1[:], hb1Dec[node.ExtentBodyAuthOff:node.ExtentBodyAuthOff+file.AEADOverhead])
		copy(auth2[:], hb2Dec[node.ExtentBodyAuthOff:node.ExtentBodyAuthOff+file.AEADOverhead])
		if p.plainCache.getBody(h1+1, 1, auth1[:]) == nil || p.plainCache.getBody(h2+1, 2, auth2[:]) == nil {
			t.Fatal("expected 1-follower and 2-follower overflow bodies cached in plainCache")
		}

		// (a) Short hb slices refuse with ErrExtentRunDigest (warm cache, cold cache, and judged).
		for _, shortLen := range []int{0, 24, node.ExtentBodyAuthOff + file.AEADOverhead - 1} {
			if _, err := p.ExtentBody(h1, hb1Dec[:shortLen], len1); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("encrypted warm ExtentBody with len(hb)=%d = %v, want ErrExtentRunDigest", shortLen, err)
			}
			if _, err := sn.ExtentBody(h1, hb1Dec[:shortLen], len1); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("encrypted Snap.ExtentBody with len(hb)=%d = %v, want ErrExtentRunDigest", shortLen, err)
			}
			if _, err := p.ExtentBodyJudged(nil, h1, hb1Dec[:shortLen], len1); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("encrypted ExtentBodyJudged with len(hb)=%d = %v, want ErrExtentRunDigest", shortLen, err)
			}
		}

		// (b) Tampered BodyAuth bytes in hb must fail authentication even when plainCache is warm,
		// while untampered hb1Dec continues hitting the cached plaintext.
		for _, off := range []int{node.ExtentBodyAuthOff, node.ExtentBodyAuthOff + file.AEADOverhead - 1} {
			badHB := bytes.Clone(hb1Dec)
			badHB[off] ^= 0x01
			if _, err := p.ExtentBody(h1, badHB, len1); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("warm Pager.ExtentBody accepted tampered BodyAuth at byte %d: %v", off, err)
			}
			if _, err := sn.ExtentBody(h1, badHB, len1); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("warm Snap.ExtentBody accepted tampered BodyAuth at byte %d: %v", off, err)
			}
		}
		if got, err := p.ExtentBody(h1, hb1Dec, len1); err != nil || len(got) != int(len1) || got[0] != 0xA5 {
			t.Fatalf("untampered warm ExtentBody failed after tampered probe: len=%d err=%v", len(got), err)
		}

		// (c) Head-only unit reuse: retire ONLY hh1 and hh2 (leaving hh1+1, hh2+1, hh2+2 untouched on disk!),
		// advance ReclaimFloor, and reuse ONLY hh1 and hh2 as forged 0x06 overflow heads with zeroed BodyAuth.
		p2, err := Create("", Options{MaxSize: 16 << 20, EncryptionKey: encKey, VFS: newMemVFSSized(16 << 20)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p2.Close() })
		hh1, hhb1, bb1 := p2.AllocExtent(len1)
		clear(hhb1)
		hhb1[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hhb1[node.ExtentLenOff:], len1)
		for i := range bb1[:len1] {
			bb1[i] = 0xCC
		}
		hh2, hhb2, bb2 := p2.AllocExtent(len2)
		clear(hhb2)
		hhb2[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hhb2[node.ExtentLenOff:], len2)
		for i := range bb2[:len2] {
			bb2[i] = 0xDD
		}
		if err := p2.Commit(hh1); err != nil {
			t.Fatal(err)
		}
		hhb1Dec, err := p2.Frame(hh1, 1)
		if err != nil {
			t.Fatal(err)
		}
		hhb2Dec, err := p2.Frame(hh2, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p2.ExtentBody(hh1, hhb1Dec, len1); err != nil {
			t.Fatal(err)
		}
		if _, err := p2.ExtentBody(hh2, hhb2Dec, len2); err != nil {
			t.Fatal(err)
		}
		var p2Auth1, p2Auth2 [file.AEADOverhead]byte
		copy(p2Auth1[:], hhb1Dec[node.ExtentBodyAuthOff:node.ExtentBodyAuthOff+file.AEADOverhead])
		copy(p2Auth2[:], hhb2Dec[node.ExtentBodyAuthOff:node.ExtentBodyAuthOff+file.AEADOverhead])

		// Retire ONLY the head units hh1 and hh2 (followers hh1+1, hh2+1, hh2+2 stay untouched!).
		p2.Retire(hh1, hh2)
		advID, advBuf := p2.AllocFrames(1, 1)
		clear(advBuf)
		advBuf[0] = byte(node.PageLeafInterleaved)
		if err := p2.Commit(advID); err != nil {
			t.Fatal(err)
		}

		// Reuse ONLY hh1 and hh2 as 1-unit frames carrying forged 0x06 overflow-head bytes (zero BodyAuth).
		f1, fb1 := p2.AllocFrames(1, 1)
		f2, fb2 := p2.AllocFrames(1, 1)
		if f1 != hh1 || f2 != hh2 {
			t.Fatalf("reused (%d, %d), want (%d, %d)", f1, f2, hh1, hh2)
		}
		clear(fb1)
		fb1[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(fb1[node.ExtentLenOff:], len1)
		clear(fb2)
		fb2[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(fb2[node.ExtentLenOff:], len2)
		if err := p2.Commit(f1); err != nil {
			t.Fatal(err)
		}

		// Both (hh1+1, 1, true) and (hh2+1, 2, true) MUST be evicted from plainCache on head-only reuse!
		if p2.plainCache.getBody(hh1+1, 1, p2Auth1[:]) != nil {
			t.Fatal("1-follower overflow body survived head-only unit reuse in plainCache")
		}
		if p2.plainCache.getBody(hh2+1, 2, p2Auth2[:]) != nil {
			t.Fatal("2-follower overflow body survived head-only unit reuse in plainCache")
		}
		for i := range p2.plainCache.shards {
			if mc := p2.plainCache.shards[i].multiCount.Load(); mc != 0 {
				t.Fatalf("shard %d multiCount = %d after head-only reuse eviction, want 0", i, mc)
			}
		}
		forgedHB1, err := p2.Frame(hh1, 1)
		if err != nil {
			t.Fatal(err)
		}
		forgedHB2, err := p2.Frame(hh2, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p2.ExtentBody(hh1, forgedHB1, len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("ExtentBody(hh1) with reused head and forged BodyAuth = %v, want ErrExtentRunDigest", err)
		}
		if _, err := p2.ExtentBody(hh2, forgedHB2, len2); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("ExtentBody(hh2) with reused head and forged BodyAuth = %v, want ErrExtentRunDigest", err)
		}

		// (d) Collision-chain prefix clone in unlinkLocked preserves non-zero auth,
		// and checksummed ExtentBody / ExtentBodyJudged enforce short hb (< 16 B),
		// warm tampered RunDigest / mismatched length rejection, and post-commit follower rot detection.
		cols := findCollidingUnits(4, 19, 2)
		pc := newPlainCache()
		var customAuth [file.AEADOverhead]byte
		for i := range customAuth {
			customAuth[i] = byte(0x31 + i)
		}
		pc.put(nil, 0, cols[0], 1, false, []byte("older-tail"))
		pc.putAuth(nil, 0, cols[1], 1, true, customAuth, []byte("newer-head-body"))
		// Unlinking cols[0] clones the prefix node cols[1].
		pc.invalidateDirty(map[node.UnitID][]byte{cols[0]: nil})
		if got := pc.getBody(cols[1], 1, customAuth[:]); !bytes.Equal(got, []byte("newer-head-body")) {
			t.Fatalf("prefix-cloned node lost auth binding: got %q", got)
		}
		var zeroBodyAuth [file.AEADOverhead]byte
		if got := pc.getBody(cols[1], 1, zeroBodyAuth[:]); got != nil {
			t.Fatalf("prefix-cloned node matched zero auth: %q", got)
		}

		vChk := newMemVFSSized(16 << 20)
		pChk, err := Create("", Options{MaxSize: 16 << 20, Checksums: true, VFS: vChk})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pChk.Close() })
		hc, hbc, bc := pChk.AllocExtent(len1)
		clear(hbc)
		hbc[0] = node.PageOverflowHead
		binary.LittleEndian.PutUint64(hbc[node.ExtentLenOff:], len1)
		for i := range bc[:len1] {
			bc[i] = 0x73
		}
		binary.LittleEndian.PutUint64(hbc[node.ExtentRunDigestOff:], xxh3.Hash(bc[:len1]))
		hc0, hbc0, _ := pChk.AllocExtent(0)
		clear(hbc0)
		hbc0[0] = node.PageOverflowHead
		if err := pChk.Commit(hc); err != nil {
			t.Fatal(err)
		}
		snChk := pChk.Snapshot()
		defer snChk.Release(snChk.Acquire())

		hbcRead, err := pChk.Frame(hc, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pChk.ExtentBody(hc, hbcRead, len1); err != nil {
			t.Fatal(err)
		}
		if !pChk.RunVerified(hc) {
			t.Fatal("expected hc marked RunVerified")
		}
		// Short hb (< 16 B) refused on warm ExtentBody and ExtentBodyJudged across Pager and Snap.
		if _, err := pChk.ExtentBody(hc, hbcRead[:node.ExtentRunDigestOff+7], len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("checksummed warm ExtentBody with short hb = %v, want ErrExtentRunDigest", err)
		}
		if _, err := pChk.ExtentBodyJudged(nil, hc, hbcRead[:node.ExtentRunDigestOff+7], len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("checksummed Pager.ExtentBodyJudged with short hb = %v, want ErrExtentRunDigest", err)
		}
		if _, err := snChk.ExtentBodyJudged(nil, hc, hbcRead[:node.ExtentRunDigestOff+7], len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("checksummed Snap.ExtentBodyJudged with short hb = %v, want ErrExtentRunDigest", err)
		}
		// Tampered RunDigest in hb and mismatched length within same follower count refused even when RunVerified(hc) is warm.
		badChkHB := bytes.Clone(hbcRead)
		badChkHB[node.ExtentRunDigestOff] ^= 0x01
		if _, err := pChk.ExtentBody(hc, badChkHB, len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("warm checksummed Pager.ExtentBody accepted tampered RunDigest: %v", err)
		}
		if _, err := snChk.ExtentBody(hc, badChkHB, len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("warm checksummed Snap.ExtentBody accepted tampered RunDigest: %v", err)
		}
		if _, err := pChk.ExtentBodyJudged(nil, hc, badChkHB, len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("checksummed Pager.ExtentBodyJudged accepted tampered RunDigest: %v", err)
		}
		if _, err := pChk.ExtentBody(hc, hbcRead, len1-1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("warm checksummed Pager.ExtentBody accepted mismatched length: %v", err)
		}
		// Valid 0-length committed and dirty extents succeed, while meta-slot / unallocated / wrapping heads fail with ErrStructure.
		if got0, err := pChk.ExtentBody(hc0, nil, 0); err != nil || len(got0) != 0 {
			t.Fatalf("valid committed 0-length ExtentBody = (%d, %v), want (0, nil)", len(got0), err)
		}
		if got0, err := snChk.ExtentBodyJudged(nil, hc0, nil, 0); err != nil || len(got0) != 0 {
			t.Fatalf("valid committed 0-length ExtentBodyJudged = (%d, %v), want (0, nil)", len(got0), err)
		}
		for _, badHead := range []node.UnitID{0, 1, pChk.HighWater(), ^node.UnitID(0)} {
			for _, l := range []uint64{0, len1} {
				if _, err := pChk.ExtentBody(badHead, hbcRead, l); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("Pager.ExtentBody(head=%d, len=%d) = %v, want ErrStructure", badHead, l, err)
				}
				if _, err := pChk.ExtentBodyJudged(nil, badHead, hbcRead, l); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("Pager.ExtentBodyJudged(head=%d, len=%d) = %v, want ErrStructure", badHead, l, err)
				}
				if _, err := snChk.ExtentBody(badHead, hbcRead, l); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("Snap.ExtentBody(head=%d, len=%d) = %v, want ErrStructure", badHead, l, err)
				}
				if _, err := snChk.ExtentBodyJudged(nil, badHead, hbcRead, l); !errors.Is(err, node.ErrStructure) {
					t.Fatalf("Snap.ExtentBodyJudged(head=%d, len=%d) = %v, want ErrStructure", badHead, l, err)
				}
			}
		}
		// Post-commit follower bitrot must be caught by ExtentBodyJudged across Pager, Snap, and Shard even when RunVerified(hc) is warm.
		vChk.volatile[int64(hc+1)*UnitSize] ^= 0x80
		if _, err := pChk.ExtentBodyJudged(nil, hc, hbcRead, len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("Pager.ExtentBodyJudged missed follower bitrot on warm run: %v", err)
		}
		if _, err := snChk.ExtentBodyJudged(nil, hc, hbcRead, len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("Snap.ExtentBodyJudged missed follower bitrot on warm run: %v", err)
		}
		shChk := pChk.NewShard()
		if _, err := shChk.ExtentBodyJudged(nil, hc, hbcRead, len1); !errors.Is(err, node.ErrExtentRunDigest) {
			t.Fatalf("Shard.ExtentBodyJudged missed follower bitrot on warm run: %v", err)
		}

		// (e) 32-bit uint32 truncation guards on plainCache and encrypted AEAD readers (64-bit int platforms).
		pc.put(nil, 0, cols[0], 1, false, []byte("live-1u-frame"))
		if pc.getFrame(cols[0], 1) == nil {
			t.Fatal("expected live 1-unit frame cached in cols[0]")
		}
		for _, outOfBoundsUnits := range []int{-1, 0, plainCacheMaxUnits + 1} {
			if pc.getFrame(cols[0], outOfBoundsUnits) != nil || pc.getBody(cols[1], outOfBoundsUnits, customAuth[:]) != nil {
				t.Fatalf("plainCache accepted out-of-bounds units=%d", outOfBoundsUnits)
			}
		}
		if bits.UintSize == 64 {
			wrap1 := (1 << (bits.UintSize - 32)) + 1 // uint32(wrap1) == 1
			if pc.getFrame(cols[0], wrap1) != nil || pc.getBody(cols[1], wrap1, customAuth[:]) != nil {
				t.Fatalf("plainCache truncated 64-bit units=%d to 1 and matched 1-unit entry", wrap1)
			}
			pc.put(nil, 0, 777, wrap1, false, make([]byte, UnitSize))
			if pc.getFrame(777, 1) != nil || pc.getFrame(777, wrap1) != nil {
				t.Fatal("plainCache.put cached out-of-range 64-bit unit count")
			}

			rawFrame := p.rawRun(h1, 1)
			rawExt := p.rawRun(h1, 2)
			if _, err := readFrameCommitted(p, rawFrame, h1, wrap1); !errors.Is(err, ErrPageDigest) {
				t.Fatalf("readFrameCommitted with n=(1<<32)+1 = %v, want ErrPageDigest", err)
			}
			if _, err := readJudgedCommitted(p, nil, rawFrame, h1, wrap1); !errors.Is(err, ErrPageDigest) {
				t.Fatalf("readJudgedCommitted with n=(1<<32)+1 = %v, want ErrPageDigest", err)
			}
			if _, err := readExtentBodyCommitted(p, rawExt, hb1Dec, h1, wrap1, len1); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("readExtentBodyCommitted with followers=(1<<32)+1 = %v, want ErrExtentRunDigest", err)
			}
			if _, err := readExtentBodyJudgedCommitted(p, nil, rawExt, hb1Dec, h1, wrap1, len1); !errors.Is(err, node.ErrExtentRunDigest) {
				t.Fatalf("readExtentBodyJudgedCommitted with followers=(1<<32)+1 = %v, want ErrExtentRunDigest", err)
			}
		}
	})
}

func TestDirtyBoundsAndRangeClearInvariants(t *testing.T) {
	t.Run("dirty-bounds-savepoint-shard-fold", func(t *testing.T) {
		p, err := openOrCreate("", Options{
			MaxSize:   1 << 24,
			Checksums: true,
			Windows:   WindowsOff,
			VFS:       newFastMemVFS(1 << 24),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		// Seed 8 committed 1-unit frames [2..9] and retire [3, 8] across an anchor so reuse yields non-monotonic IDs.
		var ids [8]node.UnitID
		for i := range ids {
			id, buf := p.AllocFrames(1, 1)
			clear(buf)
			buf[0] = node.PageLeafInterleaved
			buf[8] = byte(i + 1)
			ids[i] = id
		}
		if err := p.Commit(ids[0]); err != nil {
			t.Fatal(err)
		}
		if p.dirtyMin != 0 || p.dirtyMax != 0 || p.MaxAllocEpoch(ids[0], 1) != 0 || p.Writable(ids[0], 1) != nil {
			t.Fatalf("post-Commit dirty bounds not reset: min=%d max=%d", p.dirtyMin, p.dirtyMax)
		}

		p.Retire(ids[1], ids[6], ids[7]) // units 3, 8, and 9
		anchorID, abuf := p.AllocFrames(1, 1)
		clear(abuf)
		abuf[0] = node.PageLeafInterleaved
		if err := p.Commit(anchorID); err != nil {
			t.Fatal(err)
		}

		spEmpty := p.Save()
		uLow, bLow := p.AllocFrames(1, 1) // reuses unit 3
		clear(bLow)
		bLow[0] = node.PageLeafInterleaved
		if uLow != ids[1] || p.dirtyMin != uLow || p.dirtyMax != uLow {
			t.Fatalf("after first reuse uLow=%d: min=%d max=%d", uLow, p.dirtyMin, p.dirtyMax)
		}
		if p.MaxAllocEpoch(ids[0], 1) != 0 || p.MaxAllocEpoch(ids[7], 1) != 0 || p.MaxAllocEpoch(uLow, 1) != 2 {
			t.Fatalf("unexpected MaxAllocEpoch around single dirty unit %d", uLow)
		}
		if p.MaxAllocEpoch(ids[0], 3) != 2 || p.MaxAllocEpoch(ids[2], 4) != 0 {
			t.Fatalf("unexpected multi-unit MaxAllocEpoch around %d", uLow)
		}

		spOne := p.Save() // freezes uLow (epoch 1)
		if p.MaxAllocEpoch(uLow, 1) != 1 || p.Writable(uLow, 1) != nil {
			t.Fatalf("frozen uLow epoch=%d writable=%v", p.MaxAllocEpoch(uLow, 1), p.Writable(uLow, 1) != nil)
		}
		uHigh, bHigh := p.AllocFrames(1, 1) // reuses unit 8
		clear(bHigh)
		bHigh[0] = node.PageLeafInterleaved
		uFresh, bFresh := p.AllocFrames(2, 1) // fresh [11, 12]
		clear(bFresh)
		bFresh[0] = node.PageLeafInterleaved
		bFresh[UnitSize] = node.PageLeafInterleaved
		if p.dirtyMin != uLow || p.dirtyMax != uFresh+1 {
			t.Fatalf("expanded dirty bounds = [%d, %d], want [%d, %d]", p.dirtyMin, p.dirtyMax, uLow, uFresh+1)
		}
		if p.MaxAllocEpoch(ids[0], 10) != 2 || p.MaxAllocEpoch(uLow, 2) != 1 || p.Writable(uHigh, 1) == nil {
			t.Fatal("MaxAllocEpoch / Writable mismatch across mixed frozen + active span")
		}

		// Roll back to spOne: dirty bounds must shrink back to [uLow, uLow], and uLow (allocated after spEmpty)
		// must return to active epoch 2 (Writable != nil)!
		p.RollbackTo(spOne)
		if p.dirtyMin != uLow || p.dirtyMax != uLow || p.MaxAllocEpoch(uHigh, 1) != 0 || p.MaxAllocEpoch(uLow, 1) != 2 || p.Writable(uLow, 1) == nil {
			t.Fatalf("post-RollbackTo(spOne) bounds=[%d,%d] ep(uHigh)=%d ep(uLow)=%d writable(uLow)=%v",
				p.dirtyMin, p.dirtyMax, p.MaxAllocEpoch(uHigh, 1), p.MaxAllocEpoch(uLow, 1), p.Writable(uLow, 1) != nil)
		}
		// Nested savepoint check with two reused units: uLow frozen by spMid (epoch 1), uHigh active after spMid (epoch 2),
		// and a third allocation after spTop rolled back -> uLow stays epoch 1 while uHigh returns to epoch 2!
		spMid := p.Save()                     // freezes uLow
		uHigh2, bHigh2 := p.AllocFrames(1, 1) // reuses unit 8
		clear(bHigh2)
		bHigh2[0] = node.PageLeafInterleaved
		spTop := p.Save() // freezes uHigh2 too
		uTop, bTop := p.AllocFrames(1, 1)
		clear(bTop)
		bTop[0] = node.PageLeafInterleaved
		if p.MaxAllocEpoch(uLow, 1) != 1 || p.MaxAllocEpoch(uHigh2, 1) != 1 || p.MaxAllocEpoch(uTop, 1) != 2 {
			t.Fatal("unexpected epochs before RollbackTo(spTop)")
		}
		p.RollbackTo(spTop)
		if p.MaxAllocEpoch(uTop, 1) != 0 || p.MaxAllocEpoch(uLow, 1) != 1 || p.Writable(uLow, 1) != nil ||
			p.MaxAllocEpoch(uHigh2, 1) != 2 || p.Writable(uHigh2, 1) == nil {
			t.Fatalf("nested reused RollbackTo(spTop) split epoch: ep(uLow)=%d ep(uHigh2)=%d writable(uHigh2)=%v",
				p.MaxAllocEpoch(uLow, 1), p.MaxAllocEpoch(uHigh2, 1), p.Writable(uHigh2, 1) != nil)
		}
		p.RollbackTo(spMid)
		// Roll back to spEmpty: dirty bounds must reset to [0, 0].
		p.RollbackTo(spEmpty)
		if len(p.dirty) != 0 || p.dirtyMin != 0 || p.dirtyMax != 0 || p.MaxAllocEpoch(uLow, 1) != 0 {
			t.Fatalf("post-RollbackTo(spEmpty) len=%d bounds=[%d,%d]", len(p.dirty), p.dirtyMin, p.dirtyMax)
		}

		// Also verify upward dirtyMin restoration on RollbackTo: allocate fresh (> ids[1]) before savepoint,
		// then reuse lower unit ids[1] after savepoint (pulling dirtyMin down), then roll back!
		p.freePool = p.freePool[:0]
		p.poolLo, p.poolSorted, p.poolDirtyN, p.poolDeadN, p.poolMaxRun = 0, true, 0, 0, 0
		uPreHigh, bPreHigh := p.allocFresh(1)
		clear(bPreHigh)
		bPreHigh[0] = node.PageLeafInterleaved
		if p.dirtyMin != uPreHigh || p.dirtyMax != uPreHigh {
			t.Fatalf("after allocFresh(%d): bounds=[%d,%d]", uPreHigh, p.dirtyMin, p.dirtyMax)
		}
		spUp := p.Save()
		uPostLow, bPostLow := p.AllocFrames(1, 1) // reuses unit 3 < uPreHigh!
		clear(bPostLow)
		bPostLow[0] = node.PageLeafInterleaved
		if uPostLow >= uPreHigh || p.dirtyMin != uPostLow || p.dirtyMax != uPreHigh {
			t.Fatalf("after lower reuse uPostLow=%d: bounds=[%d,%d], want [%d,%d]",
				uPostLow, p.dirtyMin, p.dirtyMax, uPostLow, uPreHigh)
		}
		p.RollbackTo(spUp)
		if p.dirtyMin != uPreHigh || p.dirtyMax != uPreHigh || p.MaxAllocEpoch(uPostLow, 1) != 0 || p.MaxAllocEpoch(uPreHigh, 1) != 2 {
			t.Fatalf("upward dirtyMin RollbackTo(spUp) failed: bounds=[%d,%d] ep(low)=%d ep(high)=%d",
				p.dirtyMin, p.dirtyMax, p.MaxAllocEpoch(uPostLow, 1), p.MaxAllocEpoch(uPreHigh, 1))
		}
		p.RollbackTo(spEmpty)

		// Exercise Shard dirty bounds, nested ShardSavepoint rollback (frozen pre-savepoint vs active post-pop), and Fold.
		sh1 := p.NewShard()
		shSP0 := sh1.Save()
		s1pre, sb1pre := sh1.AllocFrames(1, 1)
		clear(sb1pre)
		sb1pre[0] = node.PageLeafInterleaved
		shSP1 := sh1.Save() // freezes s1pre
		s1a, sb1a := sh1.AllocFrames(1, 1)
		clear(sb1a)
		sb1a[0] = node.PageLeafInterleaved
		sh1.Retire(ids[2])  // logical retirement inside shSP1 scope: must unwind when Rolling back shSP1!
		shSP2 := sh1.Save() // freezes s1a as well
		s1b, sb1b := sh1.AllocFrames(2, 1)
		clear(sb1b)
		if sh1.dirtyMin != min(s1pre, min(s1a, s1b)) || sh1.dirtyMax != max(max(s1pre, s1a), s1b+1) {
			t.Fatalf("sh1 bounds=[%d,%d] after s1pre=%d s1a=%d s1b=%d+2", sh1.dirtyMin, sh1.dirtyMax, s1pre, s1a, s1b)
		}
		if sh1.MaxAllocEpoch(s1pre, 1) != 1 || sh1.MaxAllocEpoch(s1a, 1) != 1 || sh1.MaxAllocEpoch(s1b, 2) != 2 || sh1.MaxAllocEpoch(ids[0], 1) != 0 {
			t.Fatal("Shard.MaxAllocEpoch mismatch before rollback")
		}
		sh1.RollbackTo(shSP2) // pops shSP2: s1b discarded, s1a returns to epoch 2, s1pre remains frozen at epoch 1!
		wantMin1 := min(s1pre, s1a)
		wantMax1 := max(s1pre, s1a)
		if sh1.dirtyMin != wantMin1 || sh1.dirtyMax != wantMax1 || sh1.MaxAllocEpoch(s1b, 1) != 0 || sh1.MaxAllocEpoch(s1a, 1) != 2 || sh1.MaxAllocEpoch(s1pre, 1) != 1 {
			t.Fatalf("sh1 post-RollbackTo(shSP2) bounds=[%d,%d] ep(s1pre)=%d ep(s1a)=%d",
				sh1.dirtyMin, sh1.dirtyMax, sh1.MaxAllocEpoch(s1pre, 1), sh1.MaxAllocEpoch(s1a, 1))
		}
		sh1.RollbackTo(shSP1) // pops shSP1: s1a discarded, logical Retire(ids[2]) unwound, s1pre returns to epoch 2
		if len(sh1.retired) != 0 || len(sh1.discarded) != 3 {
			t.Fatalf("sh1 post-RollbackTo(shSP1) retired=%d (want 0) discarded=%d (want 3: s1b[2]+s1a[1])",
				len(sh1.retired), len(sh1.discarded))
		}
		if sh1.dirtyMin != s1pre || sh1.dirtyMax != s1pre || sh1.MaxAllocEpoch(s1a, 1) != 0 || sh1.MaxAllocEpoch(s1pre, 1) != 2 {
			t.Fatalf("sh1 post-RollbackTo(shSP1) bounds=[%d,%d] ep(s1pre)=%d",
				sh1.dirtyMin, sh1.dirtyMax, sh1.MaxAllocEpoch(s1pre, 1))
		}
		sh1.RollbackTo(shSP0)
		if len(sh1.dirty) != 0 || sh1.dirtyMin != 0 || sh1.dirtyMax != 0 || len(sh1.retired) != 0 || len(sh1.discarded) != 4 {
			t.Fatalf("sh1 post-RollbackTo(shSP0) len=%d bounds=[%d,%d] retired=%d discarded=%d",
				len(sh1.dirty), sh1.dirtyMin, sh1.dirtyMax, len(sh1.retired), len(sh1.discarded))
		}
		s1c, sb1c := sh1.AllocFrames(1, 1)
		clear(sb1c)
		sb1c[0] = node.PageLeafInterleaved

		sh2 := p.NewShard()
		s2a, sb2a := sh2.AllocFrames(3, 1)
		clear(sb2a)
		for k := 0; k < 3; k++ {
			sb2a[k*UnitSize] = node.PageLeafInterleaved
		}

		p.Fold(sh2)
		if p.dirtyMin != s2a || p.dirtyMax != s2a+2 {
			t.Fatalf("after first Fold bounds=[%d,%d], want [%d,%d]", p.dirtyMin, p.dirtyMax, s2a, s2a+2)
		}
		p.Fold(sh1)
		wantMin := min(s1c, s2a)
		wantMax := max(s1c, s2a+2)
		if p.dirtyMin != wantMin || p.dirtyMax != wantMax {
			t.Fatalf("after second Fold bounds=[%d,%d], want [%d,%d]", p.dirtyMin, p.dirtyMax, wantMin, wantMax)
		}
		if s1c >= p.frozen {
			t.Fatalf("expected sh1 allocation s1c=%d to reuse unit below p.frozen=%d", s1c, p.frozen)
		}
		if p.MaxAllocEpoch(s1c, 1) != 2 || p.Writable(s1c, 1) == nil || p.MaxAllocEpoch(s2a, 3) != 2 {
			t.Fatalf("folded reused shard unit s1c=%d lost epoch 2 / writability: ep=%d writable=%v",
				s1c, p.MaxAllocEpoch(s1c, 1), p.Writable(s1c, 1) != nil)
		}
		// Commit the folded batch (instead of only aborting!) to verify REQ-reclaim-conservation holds across
		// nested Shard.RollbackTo compensation retirements (s1pre, s1a, s1b[0..1] all accounted in RPL, ids[2] NOT retired!).
		if err := p.Commit(s2a); err != nil {
			t.Fatalf("Commit after nested Shard.RollbackTo + Fold: %v", err)
		}
		// Live pages across commits so far:
		// Commit 1 allocated 8 units [2..9]; Commit 2 retired 3 units (3,8,9 -> 5 live from Commit 1 + 1 anchorID = 6 live);
		// Commit 3 (this commit) kept those 6 live + added s1c (1) + s2a (3) = 10 live units!
		const wantLiveAfterFold = 10
		gotAccounted := uint64(wantLiveAfterFold) + uint64(len(p.rpl)) + p.ListedUnits()
		wantTotal := uint64(p.HighWater() - metaUnits)
		if gotAccounted != wantTotal {
			t.Fatalf("nested Shard.RollbackTo violated conservation: live(%d)+rplChain(%d)+listed(%d)=%d, want HighWater-2=%d",
				wantLiveAfterFold, len(p.rpl), p.ListedUnits(), gotAccounted, wantTotal)
		}
		// Pop recycled shards from p.shardPool and verify dirty bounds & maps are clean.
		for range 2 {
			recycled := p.NewShard()
			if len(recycled.dirty) != 0 || len(recycled.allocAt) != 0 || len(recycled.discarded) != 0 || recycled.dirtyMin != 0 || recycled.dirtyMax != 0 {
				t.Fatalf("recycled Shard dirty state not clean: len=%d discarded=%d bounds=[%d,%d]",
					len(recycled.dirty), len(recycled.discarded), recycled.dirtyMin, recycled.dirtyMax)
			}
			if recycled.MaxAllocEpoch(s1c, 1) != 0 || recycled.MaxAllocEpoch(s2a, 3) != 0 || recycled.Writable(s1c, 1) != nil {
				t.Fatal("recycled Shard reported non-zero epoch or writable buffer for prior batch IDs")
			}
		}

		// Paired ArmRelease + Abort vs ArmRelease + Commit check:
		// retire a large tail run (>= 32 units > segReserveUnits), advance anchor so it's eligible,
		// then verify ArmRelease() + Abort() clears releaseArmed so an unarmed Commit pulling the tail into freePool does NOT release it,
		// whereas a subsequent explicit ArmRelease() + Commit() DOES lower HighWater!
		tailRun, tailBuf := p.AllocFrames(32, 1)
		clear(tailBuf)
		for k := 0; k < 32; k++ {
			tailBuf[k*UnitSize] = node.PageLeafInterleaved
		}
		if err := p.Commit(s2a); err != nil {
			t.Fatal(err)
		}
		p.RetireRun(tailRun, 32)
		if err := p.Commit(s2a); err != nil {
			t.Fatal(err)
		}
		hwWithTail := p.HighWater()
		relBefore := p.ReleasedUnits()
		p.ArmRelease()
		p.Abort()
		if p.releaseArmed {
			t.Fatal("Abort() failed to clear p.releaseArmed")
		}
		// Unarmed batch allocates 1 unit (pulling tailRun into freePool, leaving 31 tail units in freePool) and commits:
		// must NOT lower HighWater or increment ReleasedUnits!
		unarmed1, ub1 := p.AllocFrames(1, 1)
		clear(ub1)
		ub1[0] = node.PageLeafInterleaved
		if err := p.Commit(s2a); err != nil {
			t.Fatal(err)
		}
		if p.HighWater() != hwWithTail || p.ReleasedUnits() != relBefore {
			t.Fatalf("unarmed Commit after ArmRelease+Abort released frontier: hw=%d (want %d) released=%d (want %d)",
				p.HighWater(), hwWithTail, p.ReleasedUnits(), relBefore)
		}
		// Positive control: explicit ArmRelease() on next batch DOES lower HighWater!
		p.Retire(unarmed1)
		if err := p.Commit(s2a); err != nil {
			t.Fatal(err)
		}
		pos1, pb1 := p.AllocFrames(1, 1)
		clear(pb1)
		pb1[0] = node.PageLeafInterleaved
		_ = pos1
		p.ArmRelease()
		if err := p.Commit(s2a); err != nil {
			t.Fatal(err)
		}
		if p.HighWater() >= hwWithTail || p.ReleasedUnits() <= relBefore {
			t.Fatalf("explicit ArmRelease positive control did not lower HighWater: hw=%d (was %d) released=%d (was %d)",
				p.HighWater(), hwWithTail, p.ReleasedUnits(), relBefore)
		}
	})

	t.Run("range-clear-bitmap-and-extent-modes", func(t *testing.T) {
		var fv frameVerified
		// Multi-word (> 64 units) and cross-chunk (65536) clearRange coverage, plus multi-unit width class back-clearing.
		for id := node.UnitID(10); id < 220; id++ {
			fv.set(id, 1)
		}
		for id := node.UnitID(65520); id < 65560; id++ {
			fv.set(id, 1)
		}
		fv.set(500, 4) // 16 KiB frame [500..503]
		fv.set(504, 4) // 16 KiB frame [504..507]

		fv.clearRange(20, 150) // clears [20..169] across 3 uint64 words
		for id := node.UnitID(10); id < 220; id++ {
			want := id < 20 || id >= 170
			if got := fv.has(id, 1); got != want {
				t.Fatalf("fv.has(%d, 1) = %v, want %v", id, got, want)
			}
		}
		fv.clearRange(65530, 16) // clears [65530..65545] across chunk 0 -> chunk 1 seam
		for id := node.UnitID(65520); id < 65560; id++ {
			want := id < 65530 || id >= 65546
			if got := fv.has(id, 1); got != want {
				t.Fatalf("seam fv.has(%d, 1) = %v, want %v", id, got, want)
			}
		}
		// Clearing interior unit 503 must clear [500..503] (4-unit frame at 500) while preserving [504..507]!
		fv.clearRange(503, 1)
		if fv.has(500, 4) || !fv.has(504, 4) {
			t.Fatalf("4-unit interior clear: has(500,4)=%v has(504,4)=%v", fv.has(500, 4), fv.has(504, 4))
		}
		// Signed-int span overflow branch (n + int(back) < n when n == math.MaxInt and back > 0):
		// must clear both [first-back, first) and [first, last] without disturbing < first-back!
		fv.set(176, 16) // [176..191]: below lo = 205 - 15 = 190 -> survives!
		fv.set(192, 16) // [192..207]: starts in [190, 205) -> cleared!
		fv.set(256, 16) // [256..271]: starts in [205, last] -> cleared!
		fv.clearRange(205, math.MaxInt)
		if !fv.has(176, 16) || fv.has(192, 16) || fv.has(256, 16) {
			t.Fatalf("math.MaxInt span-overflow clearRange: has(176,16)=%v has(192,16)=%v has(256,16)=%v",
				fv.has(176, 16), fv.has(192, 16), fv.has(256, 16))
		}

		// extentVerified: cover hasAny fast-skip, small-map iteration branch, large-map probe-window branch, and >16-unit ev.large branch.
		var ev extentVerified
		if ev.hasAny.Load() {
			t.Fatal("fresh extentVerified hasAny == true")
		}
		ev.clearRange(10, 5) // no-op when !hasAny

		// Small-map mode (len(ev.spans) == 2 < 16 probe window):
		ev.set(100, 4) // [100..103]
		ev.set(200, 3) // [200..202]
		ev.clearRange(103, 1)
		if ev.has(100) || !ev.has(200) {
			t.Fatalf("small-map follower clear: has(100)=%v has(200)=%v", ev.has(100), ev.has(200))
		}

		// Large-map probe-window mode (len(ev.spans) >= 24 > 16 probe window) + >16-unit ev.large head below loProbe!
		ev.reset()
		if ev.hasAny.Load() {
			t.Fatal("reset extentVerified kept hasAny == true")
		}
		ev.set(10, 32) // [10..41] -> stored in ev.large; clearing unit 35 has loProbe = 20 > 10!
		for h := node.UnitID(100); h < 300; h += 4 {
			ev.set(h, 3) // 50 entries in ev.spans
		}
		ev.clearRange(35, 1)  // must hit ev.large loop (10 < loProbe=20, hEnd=41 >= 35)
		ev.clearRange(142, 1) // follower of [140..142] -> must hit loProbe..last direct lookup while keeping 136 and 144!
		if ev.has(10) {
			t.Fatal("probe-window clearRange missed >16-unit ev.large extent [10..41] when clearing follower 35")
		}
		if ev.has(140) || !ev.has(136) || !ev.has(144) {
			t.Fatalf("probe-window clearRange(142): has(140)=%v has(136)=%v has(144)=%v", ev.has(140), ev.has(136), ev.has(144))
		}
		// Exact 16-vs-17 loProbe boundary (loProbe = first - 15) + last == ^UnitID(0) probe-window termination:
		ev.set(50, 16) // [50..65] (spans only): clearing tail unit 65 has loProbe = 50 -> hits probe loop at h=50!
		ev.set(70, 17) // [70..86] (spans + large): clearing tail unit 86 has loProbe = 71 > 70 -> hits ev.large loop!
		ev.clearRange(65, 1)
		ev.clearRange(86, 1)
		if ev.has(50) || ev.has(70) {
			t.Fatalf("16-vs-17 tail follower clear failed: has(50)=%v has(70)=%v", ev.has(50), ev.has(70))
		}
		ev.clearRange(^node.UnitID(0)-2, 16) // enters probe-window loop with last == ^UnitID(0); must terminate cleanly!

		// plainCache: putAuth rejects non-zero auth on !isBody so getFrame never aliases authenticated body tags.
		rawPC := newPlainCache()
		var nonZeroAuth [file.AEADOverhead]byte
		nonZeroAuth[0] = 1
		rawPC.putAuth(nil, 0, 55, 1, false, nonZeroAuth, []byte("bad-frame-auth"))
		if rawPC.getFrame(55, 1) != nil || rawPC.getBody(55, 1, nonZeroAuth[:]) != nil || rawPC.shards[0].count.Load() != 0 {
			t.Fatal("plainCache.putAuth cached !isBody entry with non-zero auth")
		}
		for i := range rawPC.shards {
			if rawPC.shards[i].count.Load() != 0 {
				t.Fatalf("plainCache shard %d count = %d after rejected !isBody putAuth", i, rawPC.shards[i].count.Load())
			}
		}
	})
}

func TestPropPagerSavepointEpochAndWindowRollback(t *testing.T) {
	type modelFrame struct {
		first node.UnitID
		units int
		tag   byte
	}
	type modelSave struct {
		sp       Savepoint
		allocLen int
		prevSave int
		retLen   int
	}

	rapid.Check(t, func(rt *rapid.T) {
		v := newMemVFSSized(8 << 20)
		encrypted := rapid.Bool().Draw(rt, "encrypted")
		var encKey []byte
		if encrypted {
			encKey = bytes.Repeat([]byte{0x4B}, 32)
		}
		p, err := Create("", Options{
			MaxSize:        8 << 20,
			Checksums:      !encrypted,
			EncryptionKey:  encKey,
			Windows:        WindowsOn,
			poisonRecycled: true,
			VFS:            v,
		})
		if err != nil {
			rt.Fatal(err)
		}
		defer p.Close()

		committed := map[node.UnitID]modelFrame{}
		var committedOrder []node.UnitID
		var batch []modelFrame
		var batchRetired []node.UnitID
		var saves []modelSave
		savedIdx := 0
		var rootID node.UnitID
		nextTag := byte(1)

		initFrameBuf := func(buf []byte, units int, tag byte) {
			clear(buf)
			buf[0] = node.PageLeafInterleaved
			buf[16] = tag
			if units*UnitSize >= 64 {
				buf[units*UnitSize-16] = tag ^ 0x5A
			}
		}

		verifyBatchInvariants := func(step string) {
			// Every batchAlloc must be either an open window (slab == nil) or a slab (!window && !open && slab != nil).
			for i, a := range p.batchAllocs {
				if a.window {
					if !a.open || a.slab != nil {
						rt.Fatalf("%s: batchAllocs[%d] invalid window state: window=%v open=%v slabNil=%v",
							step, i, a.window, a.open, a.slab == nil)
					}
				} else if a.open || a.slab == nil {
					rt.Fatalf("%s: batchAllocs[%d] invalid slab state: window=%v open=%v slabNil=%v",
						step, i, a.window, a.open, a.slab == nil)
				}
			}
			// Check exact ground-truth MaxAllocEpoch and Writable for every batch frame and committed frame.
			batchUnitEpoch := map[node.UnitID]uint8{}
			var minU, maxU node.UnitID
			for idx, mf := range batch {
				wantEp := uint8(2)
				if idx < savedIdx {
					wantEp = 1
				}
				for k := 0; k < mf.units; k++ {
					u := mf.first + node.UnitID(k)
					batchUnitEpoch[u] = wantEp
					if len(batchUnitEpoch) == 1 {
						minU, maxU = u, u
					} else {
						minU = min(minU, u)
						maxU = max(maxU, u)
					}
				}
				if got := p.MaxAllocEpoch(mf.first, mf.units); got != wantEp {
					rt.Fatalf("%s: frame %d+%d MaxAllocEpoch=%d, want %d (savedIdx=%d idx=%d frozen=%d)",
						step, mf.first, mf.units, got, wantEp, savedIdx, idx, p.frozen)
				}
				wb := p.Writable(mf.first, mf.units)
				if (wb != nil) != (wantEp == 2) {
					rt.Fatalf("%s: frame %d+%d Writable non-nil=%v, want %v (ep=%d)",
						step, mf.first, mf.units, wb != nil, wantEp == 2, wantEp)
				}
			}
			if len(batchUnitEpoch) == 0 {
				if p.dirtyMin != 0 || p.dirtyMax != 0 {
					rt.Fatalf("%s: empty dirty bounds=[%d,%d], want [0,0]", step, p.dirtyMin, p.dirtyMax)
				}
			} else if p.dirtyMin > minU || p.dirtyMax < maxU {
				rt.Fatalf("%s: dirty bounds [%d,%d] fail to cover [%d,%d]",
					step, p.dirtyMin, p.dirtyMax, minU, maxU)
			}
			for _, id := range committedOrder {
				mf := committed[id]
				var wantMax uint8
				for k := 0; k < mf.units; k++ {
					wantMax = max(wantMax, batchUnitEpoch[mf.first+node.UnitID(k)])
				}
				if got := p.MaxAllocEpoch(mf.first, mf.units); got != wantMax {
					rt.Fatalf("%s: committed %d+%d MaxAllocEpoch=%d, want %d", step, mf.first, mf.units, got, wantMax)
				}
				if wantMax == 0 && p.Writable(mf.first, mf.units) != nil {
					rt.Fatalf("%s: committed %d+%d unexpectedly Writable", step, mf.first, mf.units)
				}
				if wantMax == 0 {
					fr, ferr := p.Frame(mf.first, mf.units)
					if ferr != nil || fr[16] != mf.tag {
						rt.Fatalf("%s: clean committed %d+%d Frame err=%v tag=%#x want=%#x", step, mf.first, mf.units, ferr, fr[16], mf.tag)
					}
				}
			}
			// Verify FirstAllocEpochAbove batch probe equivalence against MaxAllocEpoch across unit sizes and thresholds
			// on both Pager and a read-only NewShard probe!
			probeShard := p.NewShard()
			for _, u := range []int{1, 2, 4} {
				var probeIDs []node.UnitID
				for _, cid := range committedOrder {
					if committed[cid].units == u {
						probeIDs = append(probeIDs, cid)
					}
				}
				for _, mf := range batch {
					if mf.units == u {
						probeIDs = append(probeIDs, mf.first)
					}
				}
				for _, maxEp := range []uint8{0, 1, 2} {
					var wantID, wantShardID node.UnitID
					var wantOK, wantShardOK bool
					for _, pid := range probeIDs {
						if !wantOK && p.MaxAllocEpoch(pid, u) > maxEp {
							wantID, wantOK = pid, true
						}
						if !wantShardOK && probeShard.MaxAllocEpoch(pid, u) > maxEp {
							wantShardID, wantShardOK = pid, true
						}
					}
					gotID, gotOK := p.FirstAllocEpochAbove(probeIDs, u, maxEp)
					if gotOK != wantOK || gotID != wantID {
						rt.Fatalf("%s: FirstAllocEpochAbove(u=%d, maxEp=%d) = (%d, %v), want (%d, %v)",
							step, u, maxEp, gotID, gotOK, wantID, wantOK)
					}
					sID, sOK := probeShard.FirstAllocEpochAbove(probeIDs, u, maxEp)
					if sOK != wantShardOK || sID != wantShardID {
						rt.Fatalf("%s: Shard.FirstAllocEpochAbove(u=%d, maxEp=%d) = (%d, %v), want (%d, %v)",
							step, u, maxEp, sID, sOK, wantShardID, wantShardOK)
					}
				}
			}
		}

		steps := rapid.IntRange(18, 45).Draw(rt, "steps")
		for stepIdx := 0; stepIdx < steps; stepIdx++ {
			op := rapid.IntRange(0, 8).Draw(rt, "op")
			switch op {
			case 0, 1: // AllocFrames or AllocWindowFrames on Pager
				units := 1 << rapid.IntRange(0, 2).Draw(rt, "exp")
				tag := nextTag
				nextTag++
				var id node.UnitID
				var buf []byte
				if op == 1 {
					var ok bool
					id, buf, ok = p.AllocWindowFrames(1, units)
					if !ok {
						id, buf = p.AllocFrames(1, units)
					}
				} else {
					id, buf = p.AllocFrames(1, units)
				}
				initFrameBuf(buf, units, tag)
				batch = append(batch, modelFrame{first: id, units: units, tag: tag})
			case 2: // Savepoint push (up to depth 4)
				if len(saves) < 4 {
					var sp Savepoint
					p.SaveInto(&sp)
					saves = append(saves, modelSave{
						sp:       sp,
						allocLen: len(batch),
						prevSave: savedIdx,
						retLen:   len(batchRetired),
					})
					savedIdx = len(batch)
				}
			case 3: // Savepoint RollbackTo
				if len(saves) > 0 {
					top := saves[len(saves)-1]
					saves = saves[:len(saves)-1]
					p.RollbackTo(top.sp)
					batch = batch[:top.allocLen]
					savedIdx = top.prevSave
					batchRetired = batchRetired[:top.retLen]
				}
			case 4: // Shard allocations + optional 1-or-2-level nested Shard save/rollback + Fold
				if len(saves) == 0 {
					sh := p.NewShard()
					u1 := 1 << rapid.IntRange(0, 1).Draw(rt, "shExp1")
					t1 := nextTag
					nextTag++
					id1, b1 := sh.AllocFrames(1, u1)
					initFrameBuf(b1, u1, t1)
					if rapid.Bool().Draw(rt, "shRollback") {
						sspOuter := sh.Save()
						_, bMid := sh.AllocFrames(1, 1)
						initFrameBuf(bMid, 1, 0xDD)
						if len(committedOrder) > 0 {
							// Logical retire inside outer shard savepoint; must unwind if outer savepoint rolls back.
							sh.Retire(committedOrder[0])
						}
						sspInner := sh.Save()
						_, bDrop := sh.AllocFrames(1, 1)
						initFrameBuf(bDrop, 1, 0xEE)
						sh.RollbackTo(sspInner)
						sh.RollbackTo(sspOuter)
					}
					p.Fold(sh)
					batch = append(batch, modelFrame{first: id1, units: u1, tag: t1})
				}
			case 5: // Mutate an active (epoch-2) frame in place via Writable
				if len(batch) > savedIdx {
					idx := rapid.IntRange(savedIdx, len(batch)-1).Draw(rt, "mutIdx")
					mf := &batch[idx]
					wb := p.Writable(mf.first, mf.units)
					if wb == nil {
						rt.Fatalf("step %d: active frame %d+%d returned nil Writable", stepIdx, mf.first, mf.units)
					}
					mf.tag = nextTag
					nextTag++
					initFrameBuf(wb, mf.units, mf.tag)
				}
			case 6: // Retire one live committed frame not yet retired in this batch
				if len(committedOrder) > 1 {
					pick := rapid.IntRange(0, len(committedOrder)-1).Draw(rt, "retPick")
					cand := committedOrder[pick]
					already := false
					for _, r := range batchRetired {
						if r == cand {
							already = true
							break
						}
					}
					if !already {
						mf := committed[cand]
						p.RetireRun(mf.first, mf.units)
						batchRetired = append(batchRetired, cand)
					}
				}
			case 7: // Commit (either clean, or injected Sync/WindowClose failure followed by RollbackTo or retry!)
				if len(batch) == 0 {
					continue
				}
				candRoot := batch[len(batch)-1].first
				failMode := rapid.IntRange(0, 2).Draw(rt, "failMode")
				if failMode == 1 {
					v.failSyncs = 1
					if err := p.Commit(candRoot); !errors.Is(err, errTransient) {
						rt.Fatalf("step %d: expected errTransient on failSyncs, got %v", stepIdx, err)
					}
					if len(saves) > 0 && rapid.Bool().Draw(rt, "rollbackAfterFail") {
						top := saves[len(saves)-1]
						saves = saves[:len(saves)-1]
						p.RollbackTo(top.sp)
						batch = batch[:top.allocLen]
						savedIdx = top.prevSave
						batchRetired = batchRetired[:top.retLen]
						break
					}
				} else if failMode == 2 && p.openWindows() > 0 {
					v.failClose = 1
					if err := p.Commit(candRoot); !errors.Is(err, errTransient) {
						rt.Fatalf("step %d: expected errTransient on failClose, got %v", stepIdx, err)
					}
				}
				if err := p.Commit(candRoot); err != nil {
					rt.Fatalf("step %d: Commit(%d) failed: %v", stepIdx, candRoot, err)
				}
				if v.wroteAfterClose {
					rt.Fatalf("step %d: wroteAfterClose tripped", stepIdx)
				}
				rootID = candRoot
				for _, r := range batchRetired {
					delete(committed, r)
					for i, cid := range committedOrder {
						if cid == r {
							committedOrder = append(committedOrder[:i], committedOrder[i+1:]...)
							break
						}
					}
				}
				for _, mf := range batch {
					if _, exists := committed[mf.first]; !exists {
						committedOrder = append(committedOrder, mf.first)
					}
					committed[mf.first] = mf
				}
				batch = batch[:0]
				batchRetired = batchRetired[:0]
				saves = saves[:0]
				savedIdx = 0
				// Verify exact REQ-reclaim-conservation after every Commit!
				var liveUnits uint64
				for _, mf := range committed {
					liveUnits += uint64(mf.units)
				}
				if got, want := liveUnits+uint64(len(p.rpl))+p.ListedUnits(), uint64(p.HighWater()-metaUnits); got != want {
					rt.Fatalf("step %d: unit conservation violated after Commit: live(%d)+rplChain(%d)+listed(%d)=%d, want HighWater-2=%d",
						stepIdx, liveUnits, len(p.rpl), p.ListedUnits(), got, want)
				}
			case 8: // ArmRelease + prepareCommit under active savepoint, then RollbackTo(preSP) or Abort!
				if len(batch) == 0 && len(batchRetired) == 0 {
					continue
				}
				for p.pullOne() == pulled {
				}
				p.ArmRelease()
				p.prepareCommit()
				cHW := p.committedReadableHW()
				metaHW := node.UnitID(p.Meta().HighWater)
				roShard := p.NewShard()
				if cHW < metaHW {
					for u := cHW; u < metaHW; u++ {
						if got := p.MaxAllocEpoch(u, 1); got != 2 {
							rt.Fatalf("step %d: released tail unit %d MaxAllocEpoch=%d, want 2", stepIdx, u, got)
						}
						if bad, ok := p.FirstAllocEpochAbove([]node.UnitID{u}, 1, 1); !ok || bad != u {
							rt.Fatalf("step %d: FirstAllocEpochAbove(released=%d) = (%d, %v), want (%d, true)", stepIdx, u, bad, ok, u)
						}
						if got := roShard.MaxAllocEpoch(u, 1); got != 2 {
							rt.Fatalf("step %d: Shard.MaxAllocEpoch(released=%d)=%d, want 2", stepIdx, u, got)
						}
						if bad, ok := roShard.FirstAllocEpochAbove([]node.UnitID{u}, 1, 1); !ok || bad != u {
							rt.Fatalf("step %d: Shard.FirstAllocEpochAbove(released=%d)=(%d, %v), want (%d, true)", stepIdx, u, bad, ok, u)
						}
						if _, isDirty := p.dirty[u]; !isDirty {
							if p.Readable(u, 1) || p.Run(u, 1) != nil || roShard.Readable(u, 1) {
								rt.Fatalf("step %d: released tail unit %d remained readable", stepIdx, u)
							}
							if _, ferr := p.Frame(u, 1); !errors.Is(ferr, node.ErrCorrupt) {
								rt.Fatalf("step %d: Frame(released=%d) = %v, want node.ErrCorrupt", stepIdx, u, ferr)
							}
						}
					}
				}
				if p.hasPendingRPL && p.pendingRPL.tail != 0 {
					tailU := node.UnitID(p.pendingRPL.tail)
					if _, isDirty := p.dirty[tailU]; isDirty {
						if got := p.MaxAllocEpoch(tailU, 1); got != 2 {
							rt.Fatalf("step %d: prepared RPL tail %d MaxAllocEpoch=%d, want 2", stepIdx, tailU, got)
						}
					}
				}
				if len(saves) > 0 && rapid.Bool().Draw(rt, "unwindPrepareToSP") {
					top := saves[len(saves)-1]
					saves = saves[:len(saves)-1]
					p.RollbackTo(top.sp)
					batch = batch[:top.allocLen]
					savedIdx = top.prevSave
					batchRetired = batchRetired[:top.retLen]
				} else {
					p.Abort()
					batch = batch[:0]
					batchRetired = batchRetired[:0]
					saves = saves[:0]
					savedIdx = 0
				}
			}
			verifyBatchInvariants(fmt.Sprintf("step-%d-op-%d", stepIdx, op))
		}

		if len(batch) > 0 {
			candRoot := batch[len(batch)-1].first
			if err := p.Commit(candRoot); err != nil {
				rt.Fatalf("final Commit: %v", err)
			}
			rootID = candRoot
			for _, r := range batchRetired {
				delete(committed, r)
			}
			for _, mf := range batch {
				committed[mf.first] = mf
			}
		}
		if v.wroteAfterClose {
			rt.Fatal("final wroteAfterClose tripped")
		}
		if rootID != 0 {
			rp, err := Open("", Options{MaxSize: 8 << 20, Checksums: !encrypted, EncryptionKey: encKey, VFS: v.reboot()})
			if err != nil {
				rt.Fatalf("reboot Open: %v", err)
			}
			defer rp.Close()
			for _, mf := range committed {
				fr, err := rp.Frame(mf.first, mf.units)
				if err != nil {
					rt.Fatalf("reboot Frame(%d, %d): %v", mf.first, mf.units, err)
				}
				if fr[16] != mf.tag {
					rt.Fatalf("reboot Frame(%d, %d)[16] = %#x, want %#x", mf.first, mf.units, fr[16], mf.tag)
				}
			}
		}
	})
}
