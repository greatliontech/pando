package pager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

func initTestOverflowHead(hb []byte, length uint64) {
	clear(hb)
	hb[0] = node.PageOverflowHead
	binary.LittleEndian.PutUint64(hb[node.ExtentLenOff:], length)
}

func findCollidingUnits(targetShard, targetBkt uint64, count int) []node.UnitID {
	out := make([]node.UnitID, 0, count)
	for id := node.UnitID(2); len(out) < count; id++ {
		sh, bkt := plainSlotCoords(id)
		if sh == targetShard && bkt == targetBkt {
			out = append(out, id)
		}
	}
	return out
}

func findShardUnits(targetShard uint64, count int) []node.UnitID {
	out := make([]node.UnitID, 0, count)
	for id := node.UnitID(2); len(out) < count; id++ {
		sh, _ := plainSlotCoords(id)
		if sh == targetShard {
			out = append(out, id)
		}
	}
	return out
}

func TestPlainCacheCollisionChainCompactionAndCrossKindInvalidation(t *testing.T) {
	// 1. >= 4-node collision chain in one (shardIdx, bkt): unlink middle, tail, and head
	// nodes under concurrent lock-free readers holding borrowed slices (-race).
	c := newPlainCache()
	cols := findCollidingUnits(3, 17, 4) // inserted order -> chain head is cols[3] -> cols[2] -> cols[1] -> cols[0]
	payloads := make([][]byte, 4)
	for i, id := range cols {
		payloads[i] = bytes.Repeat([]byte{byte(0x21 + i)}, UnitSize)
		got := c.put(nil, 0, id, 1, false, slicesClone(payloads[i]))
		if !bytes.Equal(got, payloads[i]) {
			t.Fatalf("put(%d) mismatch", id)
		}
	}
	sh3 := &c.shards[3]
	if sh3.count.Load() != 4 || sh3.bytes != 4*UnitSize {
		t.Fatalf("collision chain count=%d bytes=%d, want 4, %d", sh3.count.Load(), sh3.bytes, 4*UnitSize)
	}

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			close(stopReaders)
			readerWG.Wait()
		})
	}
	defer stop()
	for r := 0; r < 4; r++ {
		readerWG.Add(1)
		go func(idx int) {
			defer readerWG.Done()
			id := cols[idx]
			want := byte(0x21 + idx)
			for {
				select {
				case <-stopReaders:
					return
				default:
					if b := c.getFrame(id, 1); b != nil {
						if len(b) != UnitSize || b[0] != want || b[UnitSize-1] != want {
							t.Errorf("corrupted borrowed slice for %d: got %#x, want %#x", id, b[0], want)
							return
						}
					}
				}
			}
		}(r)
	}

	// Unlink middle node cols[1], then tail node cols[0], then new middle node cols[2], leaving cols[3].
	c.invalidateDirty(map[node.UnitID][]byte{cols[1]: nil})
	if c.getFrame(cols[1], 1) != nil || c.getFrame(cols[0], 1) == nil || c.getFrame(cols[2], 1) == nil || c.getFrame(cols[3], 1) == nil {
		t.Fatal("middle-node unlink corrupted surviving collision-chain entries")
	}
	c.invalidateDirty(map[node.UnitID][]byte{cols[0]: nil})
	if c.getFrame(cols[0], 1) != nil || c.getFrame(cols[2], 1) == nil || c.getFrame(cols[3], 1) == nil {
		t.Fatal("tail-node unlink corrupted surviving collision-chain entries")
	}
	c.invalidateDirty(map[node.UnitID][]byte{cols[2]: nil})
	if c.getFrame(cols[2], 1) != nil || !bytes.Equal(c.getFrame(cols[3], 1), payloads[3]) {
		t.Fatal("second unlink corrupted head entry")
	}
	stop()
	if sh3.count.Load() != 1 || sh3.bytes != UnitSize {
		t.Fatalf("after 3 unlinks: count=%d bytes=%d, want 1, %d", sh3.count.Load(), sh3.bytes, UnitSize)
	}

	// 2a. Oversized (> 4 MiB == plainCacheShardCap) bypasses caching cleanly.
	var zeroAuth [file.AEADOverhead]byte
	huge := bytes.Repeat([]byte{0x7E}, plainCacheShardCap+UnitSize)
	ret := c.put(nil, 0, cols[0], (plainCacheShardCap/UnitSize)+1, true, huge)
	if !bytes.Equal(ret, huge) || c.getBody(cols[0], (plainCacheShardCap/UnitSize)+1, zeroAuth[:]) != nil {
		t.Fatal("oversized buffer (> plainCacheShardCap) was unexpectedly cached")
	}

	// 2b. Stale ring generation skip (matchGen && p.gen != gen) + re-insertion with different kind/units:
	// Insert u0 first (at ring[0] with gen=1), fill sh5IDs[1..1023] behind it, then replace u0 with isBody=true
	// (bumping u0's gen to 1025 at the ring tail while stale {u0, gen=1} sits at ring[0]). Inserting sh5IDs[1024]
	// pops {u0, gen=1} (skipped because current u0 has gen=1025!), then pops sh5IDs[1] to free 4 KiB!
	sh5IDs := findShardUnits(5, 1030)
	u0 := sh5IDs[0]
	c.put(nil, 0, u0, 1, false, bytes.Repeat([]byte{0xA1}, UnitSize))
	if c.getBody(u0, 1, zeroAuth[:]) != nil {
		t.Fatal("mismatched isBody returned cached frame")
	}
	for i := 1; i <= 1023; i++ {
		c.put(nil, 0, sh5IDs[i], 1, false, make([]byte, UnitSize))
	}
	// Replace u0 under lock with (units=1, isBody=true) via putNode path (cache.go:184-189).
	c.put(nil, 0, u0, 1, true, bytes.Repeat([]byte{0xA2}, UnitSize))
	if c.getFrame(u0, 1) != nil || !bytes.Equal(c.getBody(u0, 1, zeroAuth[:]), bytes.Repeat([]byte{0xA2}, UnitSize)) {
		t.Fatal("kind replacement did not swap cached entry cleanly")
	}
	c.put(nil, 0, sh5IDs[1024], 1, false, make([]byte, UnitSize))
	if got := c.getBody(u0, 1, zeroAuth[:]); !bytes.Equal(got, bytes.Repeat([]byte{0xA2}, UnitSize)) {
		t.Fatal("stale ring item wrongly evicted re-inserted newer generation of u0")
	}
	if c.getFrame(sh5IDs[1], 1) != nil {
		t.Fatal("oldest live entry sh5IDs[1] was not evicted at shard capacity")
	}

	// 2c. Ring compaction arm 1: sh.head > 1024 && sh.head*2 >= len(sh.ring) (cache.go:197-201).
	// At i=2048, sh.head == 1025 && len == 2048 -> shifts 1023 live entries to [0..1023) and appends 2048 (len=1024);
	// at i=2049, evicts sh6IDs[1025] (head=1) and appends 2049 (len=1025, count=1024).
	sh6IDs := findShardUnits(6, 2060)
	for i := 0; i < 2050; i++ {
		c.put(nil, 0, sh6IDs[i], 1, false, make([]byte, UnitSize))
	}
	sh6 := &c.shards[6]
	sh6.mu.Lock()
	head6, len6, count6 := sh6.head, len(sh6.ring), sh6.count.Load()
	sh6.mu.Unlock()
	if head6 != 1 || len6 != 1025 || count6 != 1024 {
		t.Fatalf("shard 6 ring shift compaction state = (head=%d len=%d count=%d), want (1, 1025, 1024)", head6, len6, count6)
	}
	if c.getFrame(sh6IDs[1025], 1) != nil || c.getFrame(sh6IDs[1026], 1) == nil || c.getFrame(sh6IDs[2048], 1) == nil {
		t.Fatal("shard 6 ring shift compaction broke FIFO survival order")
	}

	// 2d. Ring compaction arm 2: sh.head == len(sh.ring) when sh.head <= 1024 (cache.go:202-204).
	sh7IDs := findShardUnits(7, 12)
	for i := 0; i < 10; i++ {
		c.put(nil, 0, sh7IDs[i], 1, false, make([]byte, UnitSize))
	}
	// Single 4 MiB entry evicts all 10 prior entries (sh.head == 10 == len(sh.ring) <= 1024) -> resets ring to [:0], then appends 1.
	c.put(nil, 0, sh7IDs[10], plainCacheShardCap/UnitSize, true, make([]byte, plainCacheShardCap))
	sh7 := &c.shards[7]
	sh7.mu.Lock()
	head7, len7, count7, bytes7 := sh7.head, len(sh7.ring), sh7.count.Load(), sh7.bytes
	sh7.mu.Unlock()
	if head7 != 0 || len7 != 1 || count7 != 1 || bytes7 != plainCacheShardCap {
		t.Fatalf("shard 7 full-drain ring reset failed: head=%d len=%d count=%d bytes=%d", head7, len7, count7, bytes7)
	}

	// 2e. Ring compaction arm 3: tombstone-dominated compaction when sh.bytes stays below plainCacheShardCap
	// (active := len(sh.ring) - sh.head; active > max(2*live, 1024) in cache.go:248-262).
	sh8IDs := findShardUnits(8, 1110)
	for i := 0; i < 1100; i++ {
		c.put(nil, 0, sh8IDs[i], 1, false, bytes.Repeat([]byte{byte(i)}, 64))
	}
	dead8 := make(map[node.UnitID][]byte, 1090)
	for i := 10; i < 1100; i++ {
		dead8[sh8IDs[i]] = nil
	}
	c.invalidateDirty(dead8) // unlinks 1090 nodes without advancing sh8.head (live=10, active=1100 > 1024)
	c.put(nil, 0, sh8IDs[1100], 1, false, bytes.Repeat([]byte{0xEE}, 64))
	sh8 := &c.shards[8]
	sh8.mu.Lock()
	head8, len8, count8 := sh8.head, len(sh8.ring), sh8.count.Load()
	sh8.mu.Unlock()
	if head8 != 0 || len8 != 11 || count8 != 11 {
		t.Fatalf("shard 8 tombstone ring compaction = (head=%d len=%d count=%d), want (0, 11, 11)", head8, len8, count8)
	}
	for i := 0; i < 10; i++ {
		if got := c.getFrame(sh8IDs[i], 1); len(got) != 64 || got[0] != byte(i) {
			t.Fatalf("shard 8 live survivor %d lost after tombstone compaction", i)
		}
	}
	if c.getFrame(sh8IDs[10], 1) != nil || len(c.getFrame(sh8IDs[1100], 1)) != 64 {
		t.Fatal("shard 8 tombstone compaction misclassified dead vs newly inserted entry")
	}

	// 3. End-to-end encrypted Pager cross-kind invalidation (isBody=true <-> isBody=false)
	// across both serial Pager.Commit and parallel Shard.Fold!
	encKey := bytes.Repeat([]byte{0x5A}, file.KeySize)
	v := newMemVFS()
	p, err := Create("", Options{MaxSize: 16 << 20, EncryptionKey: encKey, VFS: v})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })

	// 3a. Extent body (isBody=true) units reused as node frames (isBody=false) via Pager.Commit:
	extLen := uint64(3*UnitSize - 100) // 1 head + 3 followers
	extHead, hb, body := p.AllocExtent(extLen)
	initTestOverflowHead(hb, extLen)
	for i := range body {
		body[i] = 0xCC
	}
	if err := p.Commit(extHead); err != nil {
		t.Fatal(err)
	}
	hbRead, err := p.Frame(extHead, 1)
	if err != nil {
		t.Fatal(err)
	}
	gotBody, err := p.ExtentBody(extHead, hbRead, extLen)
	if err != nil || len(gotBody) != int(extLen) || gotBody[0] != 0xCC {
		t.Fatalf("ExtentBody initial read = (len=%d, %v)", len(gotBody), err)
	}
	var extAuth [file.AEADOverhead]byte
	copy(extAuth[:], hbRead[node.ExtentBodyAuthOff:node.ExtentBodyAuthOff+file.AEADOverhead])
	if p.plainCache.getBody(extHead+1, 3, extAuth[:]) == nil {
		t.Fatal("expected overflow body cached under (extHead+1, 3, isBody=true)")
	}

	// Retire the 4-unit extent, advance ReclaimFloor, then reallocate all 4 units as 1-unit node frames via Commit!
	p.RetireRun(extHead, 4)
	anchorRoot, abuf := p.AllocFrames(1, 1)
	clear(abuf)
	abuf[0] = byte(node.PageLeafInterleaved)
	if err := p.Commit(anchorRoot); err != nil {
		t.Fatal(err)
	}
	reusedFrames, fbuf := p.AllocFrames(4, 1)
	if reusedFrames != extHead {
		t.Fatalf("expected reclaimed extent units %d, got %d", extHead, reusedFrames)
	}
	for i := 0; i < 4; i++ {
		fr := fbuf[i*UnitSize : (i+1)*UnitSize]
		clear(fr)
		fr[0] = byte(node.PageLeafInterleaved)
		fr[8] = byte(0xD0 + i)
	}
	if err := p.Commit(reusedFrames); err != nil {
		t.Fatal(err)
	}
	if p.plainCache.getBody(extHead+1, 3, extAuth[:]) != nil {
		t.Fatal("stale isBody=true entry survived reallocation as node frames on Commit")
	}
	for i := 0; i < 4; i++ {
		fr, err := p.Frame(reusedFrames+node.UnitID(i), 1)
		if err != nil || fr[8] != byte(0xD0+i) {
			t.Fatalf("reused frame %d read = (%v, %v)", i, fr, err)
		}
	}

	// 3b. Cached node frames (isBody=false) reused as an AllocExtent (isBody=true) via Shard.Fold!
	p.RetireRun(reusedFrames, 4)
	anchorRoot2, abuf2 := p.AllocFrames(1, 1)
	clear(abuf2)
	abuf2[0] = byte(node.PageLeafInterleaved)
	if err := p.Commit(anchorRoot2); err != nil {
		t.Fatal(err)
	}
	if p.plainCache.getFrame(reusedFrames+1, 1) == nil {
		t.Fatal("expected node frame cached before Shard reallocation")
	}
	sh := p.NewShard()
	shExtHead, shHB, shBody := sh.AllocExtent(extLen)
	if shExtHead != reusedFrames {
		t.Fatalf("Shard.AllocExtent got %d, want reclaimed %d", shExtHead, reusedFrames)
	}
	initTestOverflowHead(shHB, extLen)
	for i := range shBody {
		shBody[i] = 0xEE
	}
	p.Fold(sh)
	if err := p.Commit(anchorRoot2); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if p.plainCache.getFrame(reusedFrames+node.UnitID(i), 1) != nil {
			t.Fatalf("stale isBody=false frame %d survived Shard.Fold AllocExtent reuse", i)
		}
	}
	shHBRead, err := p.Frame(shExtHead, 1)
	if err != nil {
		t.Fatal(err)
	}
	shGotBody, err := p.ExtentBody(shExtHead, shHBRead, extLen)
	if err != nil || shGotBody[0] != 0xEE || shGotBody[len(shGotBody)-1] != 0xEE {
		t.Fatalf("ExtentBody after Shard.Fold reuse = (%v, %v)", shGotBody[:4], err)
	}
}

func slicesClone(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

type pwriteCall struct {
	off int64
	n   int
}

type recordingVFS struct {
	*memVFS
	mu          sync.Mutex
	dataPwrites []pwriteCall
	failDataIdx int // 1-based data Pwrite call index to fail transiently (0 = never)
	dataCount   int
}

func (r *recordingVFS) Pwrite(b []byte, off int64) error {
	if off >= int64(metaUnits)*UnitSize {
		r.mu.Lock()
		r.dataCount++
		idx := r.dataCount
		if r.failDataIdx > 0 && idx == r.failDataIdx {
			r.mu.Unlock()
			return errTransient
		}
		r.dataPwrites = append(r.dataPwrites, pwriteCall{off: off, n: len(b)})
		r.mu.Unlock()
	}
	return r.memVFS.Pwrite(b, off)
}

func (r *recordingVFS) resetRecording(failIdx int) {
	r.mu.Lock()
	r.dataPwrites = nil
	r.dataCount = 0
	r.failDataIdx = failIdx
	r.mu.Unlock()
}

func (r *recordingVFS) snapshotPwrites() []pwriteCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]pwriteCall, len(r.dataPwrites))
	copy(out, r.dataPwrites)
	return out
}

func TestPagerPwriteCoalescingAndMidCommitFailure(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x91}, file.KeySize)

	// 1. Encrypted sealAndWriteEncrypted coalescing & 2nd-batch Pwrite failure:
	t.Run("encrypted", func(t *testing.T) {
		rv := &recordingVFS{memVFS: newMemVFSSized(32 << 20)}
		p, err := Create("", Options{MaxSize: 32 << 20, EncryptionKey: encKey, VFS: rv})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })

		// 1a. 20 contiguous 4 KiB frames (80 KiB) -> splits into 64 KiB (16 units) + 16 KiB (4 units),
		// followed by a 0-follower inline-in-head extent (1 unit, clearing auth) and a 2-follower extent (3 units),
		// followed by a single 64 KiB multi-unit frame (a.frame == 16 == maxStageUnits).
		rv.resetRecording(0)
		run20, buf20 := p.AllocFrames(20, 1)
		for i := 0; i < 20; i++ {
			fr := buf20[i*UnitSize : (i+1)*UnitSize]
			clear(fr)
			fr[0] = byte(node.PageLeafInterleaved)
			fr[8] = byte(i + 1)
		}
		ext0, hb0, body0 := p.AllocExtent(0) // 0 followers -> auth region zeroed!
		if len(body0) != 0 {
			t.Fatalf("0-length extent returned %d body bytes", len(body0))
		}
		for i := range hb0 {
			hb0[i] = 0xFF // fill non-zero to prove sealAndWriteEncrypted clears auth bytes
		}
		initTestOverflowHead(hb0, 0)
		for i := 0; i < file.AEADOverhead; i++ {
			hb0[node.ExtentBodyAuthOff+i] = 0xEE // poison auth region before Commit; 0-follower branch must clear it!
		}
		ext2, hb2, body2 := p.AllocExtent(uint64(2*UnitSize - 32))
		initTestOverflowHead(hb2, uint64(2*UnitSize-32))
		for i := range body2 {
			body2[i] = 0x55
		}
		bigFrame, bigBuf := p.AllocFrames(1, 16) // 64 KiB frame
		clear(bigBuf)
		bigBuf[0] = byte(node.PageLeafInterleaved)
		bigBuf[8] = 0x77

		if err := p.Commit(run20); err != nil {
			t.Fatal(err)
		}
		calls := rv.snapshotPwrites()
		// Expected data Pwrites before RPL segment (if any):
		// [0] run20[0..16): 64 KiB at run20*UnitSize
		// [1] run20[16..20): 16 KiB at (run20+16)*UnitSize (flushed before ext0!)
		// [2] ext0: 4 KiB at ext0*UnitSize
		// [3] ext2: 12 KiB at ext2*UnitSize
		// [4] bigFrame: 64 KiB at bigFrame*UnitSize
		if len(calls) < 5 {
			t.Fatalf("expected >= 5 data Pwrites, got %v", calls)
		}
		wantPrefix := []pwriteCall{
			{off: int64(run20) * UnitSize, n: 16 * UnitSize},
			{off: int64(run20+16) * UnitSize, n: 4 * UnitSize},
			{off: int64(ext0) * UnitSize, n: 1 * UnitSize},
			{off: int64(ext2) * UnitSize, n: 3 * UnitSize},
			{off: int64(bigFrame) * UnitSize, n: 16 * UnitSize},
		}
		for i, w := range wantPrefix {
			if calls[i] != w {
				t.Fatalf("encrypted Pwrite[%d] = %+v, want %+v (all=%v)", i, calls[i], w, calls)
			}
		}
		// Verify 0-follower extent head decrypted cleanly with zeroed auth bytes.
		hb0Dec, err := p.Frame(ext0, 1)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < file.AEADOverhead; i++ {
			if hb0Dec[node.ExtentBodyAuthOff+i] != 0 {
				t.Fatalf("0-follower extent auth byte %d = %#x, want 0", i, hb0Dec[node.ExtentBodyAuthOff+i])
			}
		}
		if _, err := p.Frame(bigFrame, 16); err != nil {
			t.Fatalf("64 KiB encrypted frame read failed: %v", err)
		}

		// 1b. Non-contiguous gap splits staged encrypted batches:
		// Retire run20[1] and run20[3] (non-adjacent single units!), advance ReclaimFloor, then allocate 2 single-unit frames.
		p.Retire(run20+1, run20+3)
		gapAnchor, gab := p.AllocFrames(1, 1)
		clear(gab)
		gab[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(gapAnchor); err != nil {
			t.Fatal(err)
		}
		rv.resetRecording(0)
		g1, gb1 := p.AllocFrames(1, 1)
		g2, gb2 := p.AllocFrames(1, 1)
		if g2 == g1+1 {
			t.Fatalf("expected non-contiguous reused ids, got %d and %d", g1, g2)
		}
		clear(gb1)
		gb1[0] = byte(node.PageLeafInterleaved)
		clear(gb2)
		gb2[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(g1); err != nil {
			t.Fatal(err)
		}
		gapCalls := rv.snapshotPwrites()
		if len(gapCalls) < 2 || gapCalls[0] != (pwriteCall{off: int64(g1) * UnitSize, n: UnitSize}) || gapCalls[1] != (pwriteCall{off: int64(g2) * UnitSize, n: UnitSize}) {
			t.Fatalf("non-contiguous encrypted frames did not flush separately: %v", gapCalls)
		}

		// 1c. Mid-commit 2nd-batch Pwrite failure on 20 contiguous frames (batch 1 = 64 KiB succeeds, batch 2 = 16 KiB fails!):
		// Populate plainCache for g1 first, retire g1 + advance floor so next batch reuses g1 + allocates 20 contiguous frames,
		// proving defer p.plainCache.invalidateDirty runs even on Pwrite failure, p.dirty plaintext stays intact,
		// p.headPlain is zeroed, WrittenBytes charges only batch 1, and Abort + fresh Commit recovers cleanly!
		if _, err := p.Frame(g1, 1); err != nil {
			t.Fatal(err)
		}
		if p.plainCache.getFrame(g1, 1) == nil {
			t.Fatal("expected g1 in plainCache")
		}
		p.Retire(g1)
		adv, advBuf := p.AllocFrames(1, 1)
		clear(advBuf)
		advBuf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(adv); err != nil {
			t.Fatal(err)
		}

		wbBefore := p.WrittenBytes()
		seqBefore := p.Meta().Seq
		reusedG1, rgb1 := p.AllocFrames(1, 1)
		if reusedG1 != g1 {
			t.Fatalf("expected reused g1=%d, got %d", g1, reusedG1)
		}
		clear(rgb1)
		rgb1[0] = byte(node.PageLeafInterleaved)
		rgb1[8] = 0x33

		failRun, failBuf := p.AllocFrames(20, 1)
		for i := 0; i < 20; i++ {
			fr := failBuf[i*UnitSize : (i+1)*UnitSize]
			clear(fr)
			fr[0] = byte(node.PageLeafInterleaved)
			fr[8] = byte(0xA0 + i)
		}
		// Data Pwrites in this commit: #1 = reusedG1 (4 KiB), #2 = RPL segment (4 KiB),
		// #3 = failRun[0..16) (64 KiB), #4 = failRun[16..20) (16 KiB -> FAIL!).
		rv.resetRecording(4)
		err = p.Commit(failRun)
		if !errors.Is(err, errTransient) {
			t.Fatalf("2nd-batch encrypted Pwrite failure = %v, want errTransient", err)
		}
		if p.Faulted() != nil || p.Meta().Seq != seqBefore {
			t.Fatalf("failed data Pwrite faulted pager or advanced Seq: fault=%v seq=%d", p.Faulted(), p.Meta().Seq)
		}
		donePwrites := rv.snapshotPwrites()
		if len(donePwrites) != 3 || donePwrites[2].n != 16*UnitSize {
			t.Fatalf("expected 3 completed Pwrites ending with 64 KiB batch 1, got %v", donePwrites)
		}
		var wantDelta uint64
		for _, pc := range donePwrites {
			wantDelta += uint64(pc.n)
		}
		if gotDelta := p.WrittenBytes() - wbBefore; gotDelta != wantDelta {
			t.Fatalf("WrittenBytes delta on 4th-Pwrite failure = %d, want %d", gotDelta, wantDelta)
		}
		if p.plainCache.getFrame(g1, 1) != nil {
			t.Fatal("defer plainCache.invalidateDirty did not run on failed encrypted Commit")
		}
		for i, b := range p.headPlain {
			if b != 0 {
				t.Fatalf("headPlain[%d] = %#x, want 0", i, b)
			}
		}
		for i, ca := range p.commitAllocs[:cap(p.commitAllocs)] {
			if ca.slab != nil {
				t.Fatalf("commitAllocs[%d] retained non-nil slab after failed encrypted Commit", i)
			}
		}
		// Plaintext in p.dirty must still be intact before Abort!
		for i := 0; i < 20; i++ {
			if got := p.dirty[failRun+node.UnitID(i)][8]; got != byte(0xA0+i) {
				t.Fatalf("dirty frame %d clobbered in place: got %#x", i, got)
			}
		}
		p.Abort()
		rv.resetRecording(0)
		okRoot, okBuf := p.AllocFrames(2, 1)
		clear(okBuf)
		okBuf[0] = byte(node.PageLeafInterleaved)
		okBuf[UnitSize] = byte(node.PageLeafInterleaved)
		if err := p.Commit(okRoot); err != nil {
			t.Fatalf("Commit after Abort failed: %v", err)
		}
		for i, ca := range p.commitAllocs[:cap(p.commitAllocs)] {
			if ca.slab != nil {
				t.Fatalf("commitAllocs[%d] retained non-nil slab after succeeded encrypted Commit", i)
			}
		}
	})

	// 2. Unencrypted Commit coalescing (same-slab run vs cross-slab adjacent UnitIDs vs interleaved winPages + mid-loop Pwrite failure):
	t.Run("unencrypted", func(t *testing.T) {
		rv := &recordingVFS{memVFS: newMemVFSSized(32 << 20)}
		p, err := Create("", Options{MaxSize: 32 << 20, Checksums: true, VFS: rv})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })

		// Allocate:
		// - slab run A: AllocFrames(3, 1) -> 12 KiB single slab buffer -> 1 Pwrite
		// - slab run B: AllocFrames(2, 1) -> adjacent UnitIDs, distinct slab buffer -> separate 8 KiB Pwrite!
		// - window run W: AllocWindowFrames(2, 1) -> in winPages -> skipped by pwrite loop!
		// - slab run C: AllocFrames(2, 1) -> after window run -> separate 8 KiB Pwrite!
		rv.resetRecording(0)
		sA, bA := p.AllocFrames(3, 1)
		sB, bB := p.AllocFrames(2, 1)
		sW, bW, winOK := p.AllocWindowFrames(2, 1)
		if !winOK {
			t.Fatal("expected AllocWindowFrames to succeed on memVFS")
		}
		sC, bC := p.AllocFrames(2, 1)
		for _, slice := range [][]byte{bA, bB, bW, bC} {
			for off := 0; off < len(slice); off += UnitSize {
				clear(slice[off : off+UnitSize])
				slice[off] = byte(node.PageLeafInterleaved)
			}
		}
		if sB != sA+3 || sW != sB+2 || sC != sW+2 {
			t.Fatalf("unexpected unit layout: sA=%d sB=%d sW=%d sC=%d", sA, sB, sW, sC)
		}
		if err := p.Commit(sA); err != nil {
			t.Fatal(err)
		}
		calls := rv.snapshotPwrites()
		want := []pwriteCall{
			{off: int64(sA) * UnitSize, n: 3 * UnitSize},
			{off: int64(sB) * UnitSize, n: 2 * UnitSize},
			{off: int64(sC) * UnitSize, n: 2 * UnitSize},
		}
		if len(calls) < len(want) {
			t.Fatalf("expected >= %d data Pwrites, got %v", len(want), calls)
		}
		for i, w := range want {
			if calls[i] != w {
				t.Fatalf("unencrypted Pwrite[%d] = %+v, want %+v (all=%v)", i, calls[i], w, calls)
			}
		}

		// Mid-loop Pwrite failure on 2nd slab batch: charges only 1st batch, leaves Seq unchanged, and recovers after Abort!
		wbBefore := p.WrittenBytes()
		seqBefore := p.Meta().Seq
		f1, fb1 := p.AllocFrames(2, 1)
		f2, fb2 := p.AllocFrames(3, 1)
		for _, slice := range [][]byte{fb1, fb2} {
			for off := 0; off < len(slice); off += UnitSize {
				clear(slice[off : off+UnitSize])
				slice[off] = byte(node.PageLeafInterleaved)
			}
		}
		rv.resetRecording(2)
		if err := p.Commit(f1); !errors.Is(err, errTransient) {
			t.Fatalf("2nd-slab Pwrite failure = %v, want errTransient (f2=%d)", err, f2)
		}
		if p.Faulted() != nil || p.Meta().Seq != seqBefore {
			t.Fatalf("unencrypted Pwrite failure faulted or advanced Seq: %v %d", p.Faulted(), p.Meta().Seq)
		}
		if gotDelta := p.WrittenBytes() - wbBefore; gotDelta != 2*UnitSize {
			t.Fatalf("WrittenBytes delta = %d, want %d", gotDelta, 2*UnitSize)
		}
		p.Abort()
		rv.resetRecording(0)
		okID, okBuf := p.AllocFrames(1, 1)
		clear(okBuf)
		okBuf[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(okID); err != nil {
			t.Fatalf("Commit after unencrypted Abort failed: %v", err)
		}
	})
}

func TestWrittenBytesAdoptedSlotsAndWindowFailures(t *testing.T) {
	encKey := bytes.Repeat([]byte{0x6B}, file.KeySize)

	// 1. Writable Open vs ReadOnly Open + fault-injected writeBackAdoptedSlot across plain and encrypted stores.
	for _, tc := range []struct {
		name    string
		key     []byte
		slotLen uint64
	}{
		{name: "plain", key: nil, slotLen: file.SlotSize},
		{name: "encrypted", key: encKey, slotLen: file.EncryptedSlotSize},
	} {
		t.Run("open-"+tc.name, func(t *testing.T) {
			v := newMemVFS()
			p0, err := Create("", Options{
				MaxSize:       16 << 20,
				Checksums:     len(tc.key) == 0,
				EncryptionKey: tc.key,
				VFS:           v,
			})
			if err != nil {
				t.Fatal(err)
			}
			id, buf := p0.AllocFrames(1, 1)
			clear(buf)
			buf[0] = byte(node.PageLeafInterleaved)
			if err := p0.Commit(id); err != nil {
				t.Fatal(err)
			}
			if got, want := p0.WrittenBytes(), uint64(UnitSize)+tc.slotLen; got != want || uint64(v.pwrote) != want {
				t.Fatalf("Create+Commit(1) WrittenBytes=%d pwrote=%d, want %d", got, v.pwrote, want)
			}
			if err := p0.Close(); err != nil {
				t.Fatal(err)
			}

			// ReadOnly Open: 0 writes, WrittenBytes == 0.
			pwBeforeRO := v.pwrote
			ro, err := Open("", Options{
				MaxSize:       16 << 20,
				ReadOnly:      true,
				Checksums:     len(tc.key) == 0,
				EncryptionKey: tc.key,
				VFS:           v,
			})
			if err != nil {
				t.Fatal(err)
			}
			if ro.WrittenBytes() != 0 || v.pwrote != pwBeforeRO {
				t.Fatalf("ReadOnly Open WrittenBytes=%d pwroteDelta=%d, want 0, 0", ro.WrittenBytes(), v.pwrote-pwBeforeRO)
			}
			if err := ro.Close(); err != nil {
				t.Fatal(err)
			}

			// Faulted adopted-slot Pwrite during recover: +0 B.
			pFailWrite := newBasePager(v, v.size, Options{
				MaxSize:       16 << 20,
				Checksums:     len(tc.key) == 0,
				EncryptionKey: tc.key,
			})
			pwBeforeFailW := v.pwrote
			v.failNext(1)
			if err := pFailWrite.recover(tc.key); !errors.Is(err, errTransient) {
				t.Fatalf("recover with failed Pwrite = %v, want errTransient", err)
			}
			if pFailWrite.WrittenBytes() != 0 || v.pwrote != pwBeforeFailW {
				t.Fatalf("failed-Pwrite recover WrittenBytes=%d pwroteDelta=%d, want 0, 0",
					pFailWrite.WrittenBytes(), v.pwrote-pwBeforeFailW)
			}

			// Succeeded adopted-slot Pwrite + failed Sync during recover: +slotLen B.
			pFailSync := newBasePager(v, v.size, Options{
				MaxSize:       16 << 20,
				Checksums:     len(tc.key) == 0,
				EncryptionKey: tc.key,
			})
			pwBeforeFailS := v.pwrote
			v.failSyncs = 1
			if err := pFailSync.recover(tc.key); !errors.Is(err, errTransient) {
				t.Fatalf("recover with failed Sync = %v, want errTransient", err)
			}
			if got := pFailSync.WrittenBytes(); got != tc.slotLen || uint64(v.pwrote-pwBeforeFailS) != tc.slotLen {
				t.Fatalf("failed-Sync recover WrittenBytes=%d pwroteDelta=%d, want %d",
					got, v.pwrote-pwBeforeFailS, tc.slotLen)
			}

			// Clean writable Open: counts slotLen once at open, and does not rewrite on Commit.
			pwBeforeRW := v.pwrote
			rw, err := Open("", Options{
				MaxSize:       16 << 20,
				Checksums:     len(tc.key) == 0,
				EncryptionKey: tc.key,
				VFS:           v,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer rw.Close()
			if got := rw.WrittenBytes(); got != tc.slotLen || uint64(v.pwrote-pwBeforeRW) != tc.slotLen {
				t.Fatalf("writable Open WrittenBytes=%d pwroteDelta=%d, want %d", got, v.pwrote-pwBeforeRW, tc.slotLen)
			}
			id2, buf2 := rw.AllocFrames(1, 1)
			clear(buf2)
			buf2[0] = byte(node.PageLeafInterleaved)
			if err := rw.Commit(id2); err != nil {
				t.Fatal(err)
			}
			wantAfterCommit := tc.slotLen + UnitSize + tc.slotLen
			if got := rw.WrittenBytes(); got != wantAfterCommit || uint64(v.pwrote-pwBeforeRW) != wantAfterCommit {
				t.Fatalf("writable Open+Commit(1) WrittenBytes=%d pwroteDelta=%d, want %d",
					got, v.pwrote-pwBeforeRW, wantAfterCommit)
			}
		})
	}

	// 2. Write-window WrittenBytes accounting across RollbackTo, Abort, WindowClose failure,
	// post-closeWindows data-sync failure, meta-slot Pwrite/Sync failures, and Anchored Commit.
	t.Run("window-rollback-abort-and-close-fail", func(t *testing.T) {
		v := newMemVFS()
		p, err := Create("", Options{MaxSize: 16 << 20, Checksums: true, Windows: WindowsOn, VFS: v})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		// Save + AllocWindowFrames + RollbackTo before Commit -> 0 B.
		sp := p.Save()
		if _, wbuf, ok := p.AllocWindowFrames(2, 1); !ok {
			t.Fatal("expected window allocation")
		} else {
			wbuf[0] = byte(node.PageLeafInterleaved)
		}
		p.RollbackTo(sp)
		if p.WrittenBytes() != 0 {
			t.Fatalf("WrittenBytes after RollbackTo = %d, want 0", p.WrittenBytes())
		}

		// AllocWindowFrames + Abort before Commit -> 0 B.
		if _, wbuf, ok := p.AllocWindowFrames(3, 1); !ok {
			t.Fatal("expected window allocation")
		} else {
			wbuf[0] = byte(node.PageLeafInterleaved)
		}
		p.Abort()
		if p.WrittenBytes() != 0 {
			t.Fatalf("WrittenBytes after pre-Commit Abort = %d, want 0", p.WrittenBytes())
		}

		// Slab Pwrite failure before closeWindows(0, true) -> 0 window B charged.
		sID, sBuf := p.AllocFrames(1, 1)
		clear(sBuf)
		sBuf[0] = byte(node.PageLeafInterleaved)
		if _, wbuf, ok := p.AllocWindowFrames(2, 1); !ok {
			t.Fatal("expected window allocation")
		} else {
			clear(wbuf)
			wbuf[0] = byte(node.PageLeafInterleaved)
			wbuf[UnitSize] = byte(node.PageLeafInterleaved)
		}
		v.failNext(1) // Truncate grow fails or Pwrite fails before closeWindows
		if err := p.Commit(sID); !errors.Is(err, errTransient) {
			t.Fatalf("Commit before closeWindows = %v, want errTransient", err)
		}
		if p.WrittenBytes() != 0 {
			t.Fatalf("WrittenBytes when failing before closeWindows = %d, want 0", p.WrittenBytes())
		}
		p.Abort()

		// WindowClose failure -> 0 B; retry on same open batch charges window bytes exactly once.
		wID, wBuf, ok := p.AllocWindowFrames(3, 1)
		if !ok {
			t.Fatal("expected window allocation")
		}
		for off := 0; off < len(wBuf); off += UnitSize {
			clear(wBuf[off : off+UnitSize])
			wBuf[off] = byte(node.PageLeafInterleaved)
		}
		v.failClose = 1
		if err := p.Commit(wID); !errors.Is(err, errTransient) {
			t.Fatalf("Commit with WindowClose failure = %v, want errTransient", err)
		}
		if p.WrittenBytes() != 0 {
			t.Fatalf("WrittenBytes on WindowClose failure = %d, want 0", p.WrittenBytes())
		}
		if err := p.Commit(wID); err != nil {
			t.Fatalf("Commit retry after WindowClose failure: %v", err)
		}
		if got, want := p.WrittenBytes(), uint64(3*UnitSize+file.SlotSize); got != want {
			t.Fatalf("WrittenBytes after WindowClose retry = %d, want %d", got, want)
		}

		// Pre-slot data sync failure after closeWindows(0, true) succeeds:
		// retains 3*4096 window bytes across Abort, then charges next batch cleanly!
		wbBeforeDataSyncFail := p.WrittenBytes()
		w2, wb2, ok := p.AllocWindowFrames(3, 1)
		if !ok {
			t.Fatal("expected window allocation")
		}
		for off := 0; off < len(wb2); off += UnitSize {
			clear(wb2[off : off+UnitSize])
			wb2[off] = byte(node.PageLeafInterleaved)
		}
		v.failSyncs = 1
		if err := p.Commit(w2); !errors.Is(err, errTransient) {
			t.Fatalf("Commit with data Sync failure = %v, want errTransient", err)
		}
		if p.Faulted() != nil {
			t.Fatalf("pre-slot data Sync failure unexpectedly faulted store: %v", p.Faulted())
		}
		p.Abort()
		if got, want := p.WrittenBytes()-wbBeforeDataSyncFail, uint64(3*UnitSize); got != want {
			t.Fatalf("WrittenBytes delta after post-closeWindows data Sync failure + Abort = %d, want %d", got, want)
		}

		// Clean window commit right after Abort verifies per-window open tracking charges cleanly.
		wbBeforeClean := p.WrittenBytes()
		w3, wb3, ok := p.AllocWindowFrames(1, 1)
		if !ok {
			t.Fatal("expected window allocation")
		}
		clear(wb3)
		wb3[0] = byte(node.PageLeafInterleaved)
		if err := p.Commit(w3); err != nil {
			t.Fatalf("clean Commit after aborted window batch: %v", err)
		}
		if got, want := p.WrittenBytes()-wbBeforeClean, uint64(UnitSize+file.SlotSize); got != want {
			t.Fatalf("WrittenBytes delta on post-Abort window Commit = %d, want %d", got, want)
		}

		// Savepoint RollbackTo after pre-slot data-sync failure (without Abort), with a pre-savepoint
		// retirement so composeRPL allocates a 1-unit RPL segment during the failed Commit, followed by
		// a new window allocation and Commit: RollbackTo must discard pendingRPL so w5 never aliases RPLTail,
		// and WrittenBytes charges the failed Commit's 1-unit RPL segment + closed first window + post-rollback
		// RPL segment + post-rollback window + meta slot!
		p.Retire(w3)
		wbBeforeSP := p.WrittenBytes()
		sp2 := p.Save()
		w4, wb4, ok := p.AllocWindowFrames(2, 1)
		if !ok {
			t.Fatal("expected window allocation")
		}
		for off := 0; off < len(wb4); off += UnitSize {
			clear(wb4[off : off+UnitSize])
			wb4[off] = byte(node.PageLeafInterleaved)
		}
		v.failSyncs = 1
		if err := p.Commit(w4); !errors.Is(err, errTransient) {
			t.Fatalf("Commit(w4) with data Sync failure = %v, want errTransient", err)
		}
		p.RollbackTo(sp2)
		w5, wb5, ok := p.AllocWindowFrames(3, 1)
		if !ok {
			t.Fatal("expected window allocation")
		}
		for off := 0; off < len(wb5); off += UnitSize {
			clear(wb5[off : off+UnitSize])
			wb5[off] = byte(node.PageLeafInterleaved)
		}
		if err := p.Commit(w5); err != nil {
			t.Fatalf("Commit(w5) after RollbackTo: %v", err)
		}
		tailID := node.UnitID(p.Meta().RPLTail)
		if tailID == 0 || (tailID >= w5 && tailID < w5+3) {
			t.Fatalf("post-RollbackTo RPLTail=%d aliased live window allocation [%d,%d)", tailID, w5, w5+3)
		}
		if got, want := p.WrittenBytes()-wbBeforeSP, uint64((1+2+1+3)*UnitSize+file.SlotSize); got != want {
			t.Fatalf("WrittenBytes delta across data-sync fail + RollbackTo + Commit = %d, want %d", got, want)
		}

		// Pre-savepoint window allocation across failed pre-slot Sync + RollbackTo + in-place Writable mutation + Commit + reboot:
		// demoteClosedWindows must convert wPre from a PROT_READ closed window into a writable slab so Writable does not
		// trip wroteAfterClose, stampFrames re-stamps the mutated payload, pwrite re-dirties v.dirty, and reboot recovers it!
		wFrozen, wbFrozen, ok := p.AllocWindowFrames(1, 1)
		if !ok {
			t.Fatal("expected outer pre-savepoint window allocation")
		}
		clear(wbFrozen)
		wbFrozen[0] = byte(node.PageLeafInterleaved)
		wbFrozen[16] = 0x41
		spOuter := p.Save() // freezes wFrozen (epoch 1)

		wActive, wbActive, ok := p.AllocWindowFrames(2, 1)
		if !ok {
			t.Fatal("expected active window allocation")
		}
		for off := 0; off < len(wbActive); off += UnitSize {
			clear(wbActive[off : off+UnitSize])
			wbActive[off] = byte(node.PageLeafInterleaved)
			wbActive[off+16] = 0x52
		}
		spInner := p.Save() // freezes wActive too while spInner is open
		wDiscard, wbDiscard, ok := p.AllocWindowFrames(1, 1)
		if !ok {
			t.Fatal("expected inner window allocation")
		}
		clear(wbDiscard)
		wbDiscard[0] = byte(node.PageLeafInterleaved)
		v.failSyncs = 1
		if err := p.Commit(wDiscard); !errors.Is(err, errTransient) {
			t.Fatalf("Commit(wDiscard) with data Sync failure = %v, want errTransient", err)
		}
		p.RollbackTo(spInner)
		// wFrozen (allocated before spOuter) must remain frozen (epoch 1, Writable == nil),
		// while wActive (allocated after spOuter) returns to active epoch 2 (Writable != nil)!
		if p.MaxAllocEpoch(wFrozen, 1) != 1 || p.Writable(wFrozen, 1) != nil {
			t.Fatalf("wFrozen after RollbackTo(spInner): epoch=%d writable=%v", p.MaxAllocEpoch(wFrozen, 1), p.Writable(wFrozen, 1) != nil)
		}
		if p.MaxAllocEpoch(wActive, 1) != 2 {
			t.Fatalf("wActive epoch after RollbackTo(spInner) = %d, want 2", p.MaxAllocEpoch(wActive, 1))
		}
		mutBuf := p.Writable(wActive, 1)
		if mutBuf == nil {
			t.Fatal("expected wActive to be Writable after RollbackTo(spInner)")
		}
		mutBuf[16] = 0x9E // mutates after prior digest stamp; next Commit must re-stamp!
		_ = spOuter
		if err := p.Commit(wActive); err != nil {
			t.Fatalf("Commit(wActive) after Writable mutation: %v", err)
		}
		if v.wroteAfterClose {
			t.Fatal("wroteAfterClose tripped on Writable mutation of demoted window")
		}
		rp, err := Open("", Options{MaxSize: 16 << 20, Checksums: true, VFS: v.reboot()})
		if err != nil {
			t.Fatalf("Open after reboot: %v", err)
		}
		defer rp.Close()
		for _, chk := range []struct {
			id   node.UnitID
			want byte
		}{
			{wFrozen, 0x41},
			{wActive, 0x9E},
			{wActive + 1, 0x52},
		} {
			fr, err := rp.Frame(chk.id, 1)
			if err != nil {
				t.Fatalf("reboot Frame(%d, 1) failed digest/read: %v", chk.id, err)
			}
			if fr[16] != chk.want {
				t.Fatalf("reboot Frame(%d, 1)[16] = %#x, want %#x", chk.id, fr[16], chk.want)
			}
		}

		// Also verify that immediately after RollbackTo (before any subsequent Commit), closed windows
		// are already demoted out of p.winPages so p.Writable returns a slab slice rather than a closed window slice.
		spOut2 := p.Save()
		wAct2, wbAct2, ok := p.AllocWindowFrames(1, 1)
		if !ok {
			t.Fatal("expected wAct2 window allocation")
		}
		clear(wbAct2)
		wbAct2[0] = byte(node.PageLeafInterleaved)
		wbAct2[16] = 0x63
		spIn2 := p.Save()
		_, wbDisc2, ok := p.AllocWindowFrames(1, 1)
		if !ok {
			t.Fatal("expected inner window allocation")
		}
		clear(wbDisc2)
		wbDisc2[0] = byte(node.PageLeafInterleaved)
		v.failSyncs = 1
		if err := p.Commit(wAct2); !errors.Is(err, errTransient) {
			t.Fatalf("Commit(wAct2) failSyncs = %v, want errTransient", err)
		}
		p.RollbackTo(spIn2)
		if _, stillWin := p.winPages[wAct2]; stillWin {
			t.Fatal("RollbackTo left closed window wAct2 in p.winPages")
		}
		mut2 := p.Writable(wAct2, 1)
		if mut2 == nil {
			t.Fatal("expected wAct2 Writable after RollbackTo")
		}
		mut2[16] = 0xC7
		_ = spOut2
		if err := p.Commit(wAct2); err != nil {
			t.Fatalf("Commit(wAct2): %v", err)
		}
		frAct2, err := p.Frame(wAct2, 1)
		if err != nil || frAct2[16] != 0xC7 {
			t.Fatalf("Frame(wAct2) = (byte16=%#x, err=%v), want (0xC7, nil)", frAct2[16], err)
		}
	})

	for _, tc := range []struct {
		name      string
		failSlotW bool
		wantDelta uint64
	}{
		{name: "window-slot-pwrite-fails", failSlotW: true, wantDelta: 2 * UnitSize},
		{name: "window-slot-sync-fails", failSlotW: false, wantDelta: 2*UnitSize + file.SlotSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := newMemVFS()
			p, err := Create("", Options{MaxSize: 16 << 20, Checksums: true, Windows: WindowsOn, VFS: v})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			seedID, seedBuf := p.AllocFrames(2, 1)
			for off := 0; off < len(seedBuf); off += UnitSize {
				clear(seedBuf[off : off+UnitSize])
				seedBuf[off] = byte(node.PageLeafInterleaved)
			}
			if err := p.Commit(seedID); err != nil {
				t.Fatal(err)
			}

			wbBefore := p.WrittenBytes()
			wID, wBuf, ok := p.AllocWindowFrames(2, 1)
			if !ok {
				t.Fatal("expected window allocation")
			}
			for off := 0; off < len(wBuf); off += UnitSize {
				clear(wBuf[off : off+UnitSize])
				wBuf[off] = byte(node.PageLeafInterleaved)
			}
			// Pre-update p.fileSize after WindowOpen's grow so Commit issues zero Truncate
			// and zero slab Pwrites; the only Pwrite in Commit is writeSlot's meta-slot write.
			p.fileSize = v.size
			p.liveFileSize.Store(v.size)
			if tc.failSlotW {
				v.failOps = 1 // consumed by writeSlot's Pwrite
			} else {
				v.skipSyncs = 1 // data Sync succeeds
				v.failSyncs = 1 // meta-slot Sync fails after slot Pwrite succeeded
			}
			err = p.Commit(wID)
			if !errors.Is(err, ErrFaulted) {
				t.Fatalf("Commit = %v, want ErrFaulted", err)
			}
			if got := p.WrittenBytes() - wbBefore; got != tc.wantDelta {
				t.Fatalf("WrittenBytes delta = %d, want %d", got, tc.wantDelta)
			}
		})
	}

	t.Run("window-anchored-no-double-count", func(t *testing.T) {
		v := newMemVFS()
		p, err := Create("", Options{MaxSize: 16 << 20, Checksums: true, Anchored: true, Windows: WindowsOn, VFS: v})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		wID, wBuf, ok := p.AllocWindowFrames(2, 1)
		if !ok {
			t.Fatal("expected window allocation")
		}
		for off := 0; off < len(wBuf); off += UnitSize {
			clear(wBuf[off : off+UnitSize])
			wBuf[off] = byte(node.PageLeafInterleaved)
		}
		if err := p.Commit(wID); err != nil {
			t.Fatal(err)
		}
		if got, want := p.WrittenBytes(), uint64(2*UnitSize); got != want {
			t.Fatalf("Anchored window Commit WrittenBytes = %d, want %d", got, want)
		}
		if err := p.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got, want := p.WrittenBytes(), uint64(2*UnitSize+file.SlotSize); got != want {
			t.Fatalf("Anchored window Checkpoint WrittenBytes = %d, want %d", got, want)
		}
	})
}
