package pager

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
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

	if cs := p.pageVerified.chunks.Load(); cs == nil || len(*cs) != 1 {
		t.Fatalf("Open at HighWater=65534 pre-sized %v pageVerified chunks, want 1", cs)
	}
	if rcs := p.runVerified.chunks.Load(); rcs == nil || len(*rcs) != 1 {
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
		if !p.pageVerified.has(id) {
			t.Fatalf("post-commit pageVerified.has(%d) == false across chunk seam", id)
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
		if p.pageVerified.has(id) {
			t.Fatalf("reallocation failed to clear pageVerified(%d)", id)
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
