package pager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/zeebo/xxh3"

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

	// 2c. Circular ring wraparound at steady-state 1024-item capacity:
	// First 1024 items fill the 1024-slot power-of-two ring (head=0, rlen=1024);
	// the next 1026 items evict 1026 entries in FIFO order and wrap head to
	// 1026 & 1023 == 2 without growing len(sh6.ring) past 1024.
	sh6IDs := findShardUnits(6, 2060)
	for i := 0; i < 2050; i++ {
		c.put(nil, 0, sh6IDs[i], 1, false, make([]byte, UnitSize))
	}
	sh6 := &c.shards[6]
	sh6.mu.Lock()
	head6, rlen6, cap6, count6 := sh6.head, sh6.rlen, len(sh6.ring), sh6.count.Load()
	sh6.mu.Unlock()
	if head6 != 2 || rlen6 != 1024 || cap6 != 1024 || count6 != 1024 {
		t.Fatalf("shard 6 circular ring state = (head=%d rlen=%d cap=%d count=%d), want (2, 1024, 1024, 1024)", head6, rlen6, cap6, count6)
	}
	if c.getFrame(sh6IDs[1025], 1) != nil || c.getFrame(sh6IDs[1026], 1) == nil || c.getFrame(sh6IDs[2049], 1) == nil {
		t.Fatal("shard 6 circular ring wraparound broke FIFO survival order")
	}

	// 2d. Full-drain ring reset: when a 4 MiB entry evicts all 10 prior entries,
	// rlen reaches 0 and resets head to 0 before inserting the new entry.
	sh7IDs := findShardUnits(7, 12)
	for i := 0; i < 10; i++ {
		c.put(nil, 0, sh7IDs[i], 1, false, make([]byte, UnitSize))
	}
	c.put(nil, 0, sh7IDs[10], plainCacheShardCap/UnitSize, true, make([]byte, plainCacheShardCap))
	sh7 := &c.shards[7]
	sh7.mu.Lock()
	head7, rlen7, count7, bytes7 := sh7.head, sh7.rlen, sh7.count.Load(), sh7.bytes
	sh7.mu.Unlock()
	if head7 != 0 || rlen7 != 1 || count7 != 1 || bytes7 != plainCacheShardCap {
		t.Fatalf("shard 7 full-drain ring reset failed: head=%d rlen=%d count=%d bytes=%d", head7, rlen7, count7, bytes7)
	}

	// 2e. Tombstone-dominated compaction when sh.bytes stays below plainCacheShardCap
	// (sh.rlen > max(2*live, 1024)), both at head == 0 and at wrapped head > 0.
	sh8IDs := findShardUnits(8, 1110)
	for i := 0; i < 1100; i++ {
		c.put(nil, 0, sh8IDs[i], 1, false, bytes.Repeat([]byte{byte(i)}, 64))
	}
	dead8 := make(map[node.UnitID][]byte, 1090)
	for i := 10; i < 1100; i++ {
		dead8[sh8IDs[i]] = nil
	}
	c.invalidateDirty(dead8) // unlinks 1090 nodes without advancing sh8.head (live=10, rlen=1100 > 1024)
	c.put(nil, 0, sh8IDs[1100], 1, false, bytes.Repeat([]byte{0xEE}, 64))
	sh8 := &c.shards[8]
	sh8.mu.Lock()
	head8, rlen8, count8 := sh8.head, sh8.rlen, sh8.count.Load()
	sh8.mu.Unlock()
	if head8 != 0 || rlen8 != 11 || count8 != 11 {
		t.Fatalf("shard 8 tombstone ring compaction = (head=%d rlen=%d count=%d), want (0, 11, 11)", head8, rlen8, count8)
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
		// are already demoted to slab-backed batchAllocs so p.Writable returns a slab slice rather than a closed window slice.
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
		if p.isWindowUnit(wAct2) {
			t.Fatal("RollbackTo left closed window wAct2 marked as window in batchAllocs")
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

func TestPagerDirtyBloomLazySavepointAndExtentHitPaths(t *testing.T) {
	t.Run("wrapped-ring-tombstone-compaction-and-touched-clear", func(t *testing.T) {
		v := newMemVFS()
		key := bytes.Repeat([]byte{0x4b}, file.KeySize)
		p, err := Create("", Options{MaxSize: 16 << 20, EncryptionKey: key, VFS: v})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		c := p.plainCache
		ids := findShardUnits(9, 2300)
		// 1. Insert 1100 x 64-byte items so len(sh9.ring) grows to 2048 (head=0, rlen=1100).
		for i := 0; i < 1100; i++ {
			c.put(nil, 0, ids[i], 1, false, bytes.Repeat([]byte{byte(i)}, 64))
		}
		// 2. Insert one large entry leaving room for exactly 10 x 64-byte survivors (ids[1090..1099]),
		// advancing sh9.head to 1090 while len(sh9.ring) stays 2048, then invalidate the large entry.
		bigID := ids[2200]
		c.put(nil, 0, bigID, (plainCacheShardCap-640)/UnitSize, true, make([]byte, plainCacheShardCap-640))
		c.invalidateDirty(map[node.UnitID][]byte{bigID: nil})
		// 3. Insert 1040 more 64-byte items (wrapping around index 2047 -> 0 without resizing ring)
		// and invalidate them so sh9.head == 1090 != 0, live == 10, and sh9.rlen == 1051 > 1024.
		dead := make(map[node.UnitID][]byte, 1040)
		for i := 1100; i < 2140; i++ {
			c.put(nil, 0, ids[i], 1, false, bytes.Repeat([]byte{byte(i)}, 64))
			dead[ids[i]] = nil
		}
		c.invalidateDirty(dead)
		sh9 := &c.shards[9]
		sh9.mu.Lock()
		wrappedHead, preRlen := sh9.head, sh9.rlen
		sh9.mu.Unlock()
		if wrappedHead != 1090 || preRlen <= 1024 {
			t.Fatalf("expected wrapped ring before compaction: head=%d rlen=%d", wrappedHead, preRlen)
		}
		c.put(nil, 0, ids[2201], 1, false, bytes.Repeat([]byte{0xCC}, 64))
		sh9.mu.Lock()
		head9, rlen9, count9 := sh9.head, sh9.rlen, sh9.count.Load()
		sh9.mu.Unlock()
		if head9 != 0 || rlen9 != 11 || count9 != 11 {
			t.Fatalf("wrapped tombstone compaction = (head=%d rlen=%d count=%d), want (0, 11, 11)", head9, rlen9, count9)
		}
		for i := 1090; i < 1100; i++ {
			if got := c.getFrame(ids[i], 1); !bytes.Equal(got, bytes.Repeat([]byte{byte(i)}, 64)) {
				t.Fatalf("surviving entry ids[%d] lost across wrapped compaction", i)
			}
		}
		p.ClearPlainCache()
		if p.PlainCacheEntries() != 0 || sh9.touched.Load() {
			t.Fatalf("after ClearPlainCache: entries=%d touched=%v", p.PlainCacheEntries(), sh9.touched.Load())
		}
		// Second ClearPlainCache hits the untouched fast path cleanly; re-insertion re-arms touched.
		p.ClearPlainCache()
		c.put(nil, 0, ids[0], 1, false, bytes.Repeat([]byte{0x7A}, 64))
		if p.PlainCacheEntries() != 1 || !sh9.touched.Load() {
			t.Fatalf("re-insert after ClearPlainCache: entries=%d touched=%v", p.PlainCacheEntries(), sh9.touched.Load())
		}

		// Wrapped circular-ring growth (sh.rlen == len(sh.ring) with sh.head > 0 -> firstPart < sh.rlen)
		// followed by post-ClearPlainCache multi-step in-place power-of-two reslice growth (0 -> 64 -> 128).
		p.ClearPlainCache()
		sh10IDs := findShardUnits(10, 200)
		// Fill 20 x 64-byte entries into initial 64-slot ring, evict 10 via one large entry (head == 10 > 0),
		// invalidate the large entry, then insert 54 more 64-byte entries to wrap and reach rlen == 64 at head == 10;
		// inserting one more entry triggers wrapped growth 64 -> 128 copying both [10..64) and [0..10)!
		for i := 0; i < 20; i++ {
			c.put(nil, 0, sh10IDs[i], 1, false, bytes.Repeat([]byte{byte(i)}, 64))
		}
		big10 := sh10IDs[199]
		c.put(nil, 0, big10, (plainCacheShardCap-640)/UnitSize, true, make([]byte, plainCacheShardCap-640))
		c.invalidateDirty(map[node.UnitID][]byte{big10: nil})
		for i := 20; i < 73; i++ {
			c.put(nil, 0, sh10IDs[i], 1, false, bytes.Repeat([]byte{byte(i)}, 64))
		}
		sh10 := &c.shards[10]
		sh10.mu.Lock()
		hPre, rPre, capPre := sh10.head, sh10.rlen, len(sh10.ring)
		sh10.mu.Unlock()
		if hPre != 10 || rPre != 64 || capPre != 64 {
			t.Fatalf("pre-wrapped-growth shard 10 = (head=%d rlen=%d len=%d), want (10, 64, 64)", hPre, rPre, capPre)
		}
		// Trigger wrapped growth 64 -> 128!
		c.put(nil, 0, sh10IDs[73], 1, false, bytes.Repeat([]byte{73}, 64))
		sh10.mu.Lock()
		hPost, rPost, capPost := sh10.head, sh10.rlen, len(sh10.ring)
		sh10.mu.Unlock()
		if hPost != 0 || rPost != 65 || capPost != 128 {
			t.Fatalf("post-wrapped-growth shard 10 = (head=%d rlen=%d len=%d), want (0, 65, 128)", hPost, rPost, capPost)
		}
		// Verify FIFO order across BOTH unwrapped segments:
		// 1) Evict firstPart down to 11 x 64-byte survivors (sh10IDs[63..73]), proving sh10IDs[62] (end of firstPart)
		//    evicts while sh10IDs[63] (start of copied wrapped suffix fresh[54:64]) survives.
		evict1 := sh10IDs[198]
		c.put(nil, 0, evict1, 1, false, make([]byte, plainCacheShardCap-11*64))
		if c.getFrame(sh10IDs[62], 1) != nil || !bytes.Equal(c.getFrame(sh10IDs[63], 1), bytes.Repeat([]byte{63}, 64)) {
			t.Fatal("wrapped ring growth broke boundary between firstPart and wrapped suffix")
		}
		// 2) Invalidate evict1 and evict across fresh[54:64] down to 1 x 64-byte survivor (sh10IDs[73]),
		//    proving every slot of the copied wrapped suffix unlinks its live entry in FIFO order.
		c.invalidateDirty(map[node.UnitID][]byte{evict1: nil})
		evict2 := sh10IDs[197]
		c.put(nil, 0, evict2, 1, false, make([]byte, plainCacheShardCap-64))
		if c.getFrame(sh10IDs[63], 1) != nil || c.getFrame(sh10IDs[72], 1) != nil || !bytes.Equal(c.getFrame(sh10IDs[73], 1), bytes.Repeat([]byte{73}, 64)) {
			t.Fatal("wrapped ring growth failed to unlink wrapped suffix entries in FIFO order")
		}
		// ClearPlainCache retains cap(sh10.ring) >= 128 while setting len == 0; inserting 65 items reslices 0 -> 64 -> 128
		// in place without reallocating the backing array, and preserves FIFO eviction across the resliced slots.
		p.ClearPlainCache()
		sh10.mu.Lock()
		ringBase := &sh10.ring[:1][0]
		sh10.mu.Unlock()
		for i := 0; i < 65; i++ {
			c.put(nil, 0, sh10IDs[i], 1, false, bytes.Repeat([]byte{byte(i)}, 64))
		}
		sh10.mu.Lock()
		reslicedLen := len(sh10.ring)
		sameBacking := reslicedLen == 128 && &sh10.ring[0] == ringBase
		sh10.mu.Unlock()
		if !sameBacking {
			t.Fatalf("in-place power-of-two reslice growth reallocated or mis-sized ring: len=%d sameBacking=%v", reslicedLen, sameBacking)
		}
		c.put(nil, 0, sh10IDs[196], 1, false, make([]byte, plainCacheShardCap-64))
		if c.getFrame(sh10IDs[0], 1) != nil || c.getFrame(sh10IDs[63], 1) != nil || !bytes.Equal(c.getFrame(sh10IDs[64], 1), bytes.Repeat([]byte{64}, 64)) {
			t.Fatal("resliced ring FIFO eviction mismatch")
		}
	})

	t.Run("multi-unit-clean-head-dirty-follower-rejection", func(t *testing.T) {
		v := newMemVFS()
		p, err := Create("", Options{MaxSize: 16 << 20, Checksums: true, VFS: v})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		// Commit two adjacent 1-unit frames at u0, u0+1 AND one 2-unit frame at u2.
		u0, b0 := p.AllocFrames(2, 1)
		b0[0] = byte(node.PageLeafInterleaved)
		b0[UnitSize] = byte(node.PageLeafInterleaved)
		u2, b2 := p.AllocFrames(1, 2)
		b2[0] = byte(node.PageLeafSegregated)
		if err := p.Commit(u0); err != nil {
			t.Fatal(err)
		}
		// Retire and reallocate u0+1 so u0 is clean committed while u0+1 is dirty!
		p.RetireRun(u0+1, 1)
		if err := p.Commit(u0); err != nil {
			t.Fatal(err)
		}
		reusedID, rb := p.AllocFrames(1, 1)
		if reusedID != u0+1 {
			t.Fatalf("reusedID = %d, want %d", reusedID, u0+1)
		}
		rb[0] = byte(node.PageLeafInterleaved)

		// Positive control: 1-unit committed u0 and 2-unit committed u2 remain readable.
		if !p.Readable(u0, 1) || !p.Readable(u2, 2) {
			t.Fatalf("clean committed frames unexpectedly unreadable: u0=%v u2=%v", p.Readable(u0, 1), p.Readable(u2, 2))
		}
		// Negative control: 2-unit span [u0, u0+2) has clean head u0 and dirty follower u0+1.
		if p.Readable(u0, 2) || p.Run(u0, 2) != nil {
			t.Fatal("Pager allowed committed 2-unit read straddling dirty follower u0+1")
		}
		if _, err := p.Frame(u0, 2); !errors.Is(err, node.ErrStructure) {
			t.Fatalf("Pager.Frame(u0, 2) = %v, want ErrStructure", err)
		}
		if _, err := p.ReadJudged(nil, u0, 2); !errors.Is(err, node.ErrStructure) {
			t.Fatalf("Pager.ReadJudged(u0, 2) = %v, want ErrStructure", err)
		}
		if _, _, err := p.Shadow(u0, 2); !errors.Is(err, node.ErrStructure) {
			t.Fatalf("Pager.Shadow(u0, 2) = %v, want ErrStructure", err)
		}
		p.Abort()

		// Mirror on Shard: retire u0+1, commit, then allocate u0+1 on a Shard.
		p.RetireRun(u0+1, 1)
		if err := p.Commit(u0); err != nil {
			t.Fatal(err)
		}
		sh := p.NewShard()
		shID, shBuf := sh.AllocFrames(1, 1)
		if shID != u0+1 {
			t.Fatalf("Shard reusedID = %d, want %d", shID, u0+1)
		}
		shBuf[0] = byte(node.PageLeafInterleaved)
		if !sh.Readable(u0, 1) || sh.Readable(u0, 2) || sh.Run(u0, 2) != nil {
			t.Fatal("Shard clean-head/dirty-follower visibility mismatch")
		}
		if _, err := sh.Frame(u0, 2); !errors.Is(err, node.ErrStructure) {
			t.Fatalf("Shard.Frame(u0, 2) = %v, want ErrStructure", err)
		}
		if _, _, err := sh.Shadow(u0, 2); !errors.Is(err, node.ErrStructure) {
			t.Fatalf("Shard.Shadow(u0, 2) = %v, want ErrStructure", err)
		}
		p.Fold(sh)
		p.Abort()
	})

	t.Run("lazy-savepoint-reused-epoch-transitions-and-unordered-writeback", func(t *testing.T) {
		rec := &pwriteOrderVFS{memVFS: newMemVFS()}
		p, err := Create("", Options{MaxSize: 16 << 20, Checksums: true, Windows: WindowsOff, VFS: rec})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		// Seed 4 units so we can retire a low ID and a higher ID and reallocate out of order.
		base, baseBuf := p.AllocFrames(4, 1)
		for i := 0; i < 4; i++ {
			baseBuf[i*UnitSize] = byte(node.PageLeafInterleaved)
		}
		if err := p.Commit(base); err != nil {
			t.Fatal(err)
		}
		p.RetireRun(base+1, 1)
		if err := p.Commit(base); err != nil {
			t.Fatal(err)
		}

		// Empty savepoint keeps savedAllocLen == 0; reused allocation below p.frozen stays
		// writable (epoch 2) without touching p.sinceReused.
		sp0 := p.Save()
		if p.savedAllocLen != 0 {
			t.Fatalf("savedAllocLen after empty Save = %d, want 0", p.savedAllocLen)
		}
		r1, rb1 := p.AllocFrames(1, 1)
		if r1 != base+1 || r1 >= p.frozen {
			t.Fatalf("expected reused unit < frozen (%d vs %d)", r1, p.frozen)
		}
		rb1[0] = byte(node.PageLeafInterleaved)
		rb1[16] = 0x31
		if len(p.sinceReused) != 0 || p.Writable(r1, 1) == nil || p.MaxAllocEpoch(r1, 1) != 2 {
			t.Fatalf("savedAllocLen==0 reused state: sinceReused=%d writable=%v ep=%d", len(p.sinceReused), p.Writable(r1, 1) != nil, p.MaxAllocEpoch(r1, 1))
		}

		// Non-empty Save freezes r1 (epoch 1, Writable == nil); subsequent frontier alloc f2 is > r1.
		sp1 := p.Save()
		if p.savedAllocLen != 1 || p.Writable(r1, 1) != nil || p.MaxAllocEpoch(r1, 1) != 1 {
			t.Fatalf("after sp1: savedAllocLen=%d writable=%v ep=%d", p.savedAllocLen, p.Writable(r1, 1) != nil, p.MaxAllocEpoch(r1, 1))
		}
		f2, fb2 := p.AllocFrames(1, 1)
		fb2[0] = byte(node.PageLeafInterleaved)
		fb2[16] = 0x32
		if p.MaxAllocEpoch(r1, int(f2-r1+1)) != 2 || p.MaxAllocEpoch(r1, 1) != 1 {
			t.Fatal("span MaxAllocEpoch across frozen+active mismatch")
		}

		// Rollback sp1 restores savedAllocLen == 0 so r1 becomes writable (epoch 2) again!
		p.RollbackTo(sp1)
		if p.savedAllocLen != 0 || len(p.sinceReused) != 0 || p.Writable(r1, 1) == nil || p.MaxAllocEpoch(r1, 1) != 2 {
			t.Fatalf("after RollbackTo(sp1): savedAllocLen=%d sinceReused=%d writable=%v ep=%d",
				p.savedAllocLen, len(p.sinceReused), p.Writable(r1, 1) != nil, p.MaxAllocEpoch(r1, 1))
		}
		_ = sp0
		if err := p.Commit(r1); err != nil {
			t.Fatal(err)
		}

		// Out-of-order batchAllocs writeback: allocate frontier unit first, then fold a shard
		// carrying a lower reused unit so batchAllocs[1].first < batchAllocs[0].first.
		p.RetireRun(base+2, 1)
		if err := p.Commit(r1); err != nil {
			t.Fatal(err)
		}
		// Consume a frontier unit directly via allocFresh-equivalent high-water after shard grabs reused base+2.
		shLow := p.NewShard()
		shHigh := p.NewShard()
		lowID, lowBuf := shLow.AllocFrames(1, 1)
		lowBuf[0] = byte(node.PageLeafInterleaved)
		lowBuf[16] = 0xAA
		// Test lazy allocAt backfill on shLow across nested SaveInto / RollbackTo.
		if shLow.allocAtReady || len(shLow.allocAt) != 0 || shLow.Writable(lowID, 1) == nil || shLow.MaxAllocEpoch(lowID, 1) != 2 {
			t.Fatal("Shard pre-SaveInto lazy allocAt invariant broken")
		}
		shSP := shLow.Save()
		if !shLow.allocAtReady || len(shLow.allocAt) != 1 || shLow.Writable(lowID, 1) != nil || shLow.MaxAllocEpoch(lowID, 1) != 1 {
			t.Fatal("Shard SaveInto backfill invariant broken")
		}
		extraID, extraBuf := shLow.AllocFrames(1, 1)
		extraBuf[0] = byte(node.PageLeafInterleaved)
		if shLow.Writable(extraID, 1) == nil || shLow.MaxAllocEpoch(lowID, int(extraID-lowID+1)) != 2 {
			t.Fatal("Shard post-SaveInto active epoch invariant broken")
		}
		// Nested inner savepoint freezes extraID while keeping lowID frozen; rolling back
		// shInner restores extraID to active epoch 2 while lowID stays frozen at epoch 1!
		shInner := shLow.Save()
		innerID, _ := shLow.AllocFrames(1, 1)
		if shLow.Writable(extraID, 1) != nil || shLow.MaxAllocEpoch(extraID, 1) != 1 || shLow.Writable(innerID, 1) == nil {
			t.Fatal("Shard nested SaveInto freeze invariant broken")
		}
		shLow.RollbackTo(shInner)
		if shLow.Writable(lowID, 1) != nil || shLow.MaxAllocEpoch(lowID, 1) != 1 || shLow.Writable(extraID, 1) == nil || shLow.MaxAllocEpoch(extraID, 1) != 2 {
			t.Fatal("Shard RollbackTo(shInner) freeze/unfreeze mismatch")
		}
		// Rolling back outer shSP unwinds back to saved == 0 so lowID returns to active epoch 2!
		shLow.RollbackTo(shSP)
		if shLow.saved != 0 || shLow.Writable(lowID, 1) == nil || shLow.MaxAllocEpoch(lowID, 1) != 2 {
			t.Fatal("Shard RollbackTo(shSP) did not restore pre-savepoint writable epoch")
		}

		highID, highBuf := shHigh.AllocFrames(1, 1)
		highBuf[0] = byte(node.PageLeafInterleaved)
		highBuf[16] = 0xBB
		if !(lowID < highID) {
			t.Fatalf("expected lowID (%d) < highID (%d)", lowID, highID)
		}
		// Fold shHigh FIRST, then shLow so p.batchAllocs is [highID, lowID] (out of order!).
		p.Fold(shHigh)
		p.Fold(shLow)
		rec.offs = rec.offs[:0]
		if err := p.Commit(lowID); err != nil {
			t.Fatal(err)
		}
		// Data pwrites (before meta slot at offset 0 or 4096) must be strictly ascending!
		var dataOffs []int64
		for _, off := range rec.offs {
			if off >= metaBytes {
				dataOffs = append(dataOffs, off)
			}
		}
		if len(dataOffs) < 2 || dataOffs[0] != int64(lowID)*UnitSize || dataOffs[1] != int64(highID)*UnitSize {
			t.Fatalf("unordered batchAllocs data pwrite offsets = %v, want [%d, %d, ...]", dataOffs, int64(lowID)*UnitSize, int64(highID)*UnitSize)
		}

		// Fold with active outer Pager savepoint (p.savedAllocLen > 0): pre-savepoint allocation freezes at epoch 1,
		// while a folded Shard carrying a reused unit < p.frozen enters p.sinceReused (epoch 2, Writable != nil)
		// and survives an inner Save + RollbackTo!
		p.RetireRun(base, 1)
		p.RetireRun(base+3, 1)
		if err := p.Commit(lowID); err != nil {
			t.Fatal(err)
		}
		preFoldID, preFoldBuf := p.AllocFrames(1, 1)
		preFoldBuf[0] = byte(node.PageLeafInterleaved)
		spActive := p.Save()
		if p.savedAllocLen == 0 {
			t.Fatal("expected p.savedAllocLen > 0 after non-empty Save")
		}
		shFold := p.NewShard()
		foldReusedID, foldReusedBuf := shFold.AllocFrames(1, 1)
		foldReusedBuf[0] = byte(node.PageLeafInterleaved)
		if foldReusedID >= p.frozen {
			t.Fatalf("expected folded shard unit to reuse ID < frozen (%d vs %d)", foldReusedID, p.frozen)
		}
		p.Fold(shFold)
		if p.Writable(preFoldID, 1) != nil || p.MaxAllocEpoch(preFoldID, 1) != 1 {
			t.Fatal("pre-savepoint unit should stay frozen across Fold")
		}
		if p.Writable(foldReusedID, 1) == nil || p.MaxAllocEpoch(foldReusedID, 1) != 2 {
			t.Fatal("folded reused unit < p.frozen failed to enter p.sinceReused under p.savedAllocLen > 0")
		}
		spNested := p.Save()
		_, _ = p.AllocFrames(1, 1)
		p.RollbackTo(spNested)
		if p.Writable(preFoldID, 1) != nil || p.Writable(foldReusedID, 1) == nil || p.MaxAllocEpoch(foldReusedID, 1) != 2 {
			t.Fatal("folded reused unit lost writable epoch after nested Save + RollbackTo")
		}
		_ = spActive
		if err := p.Commit(foldReusedID); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("snap-extent-body-warm-fast-paths-and-tamper-rejection", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			checksums bool
			encrypted bool
		}{
			{name: "plain-no-checksums", checksums: false, encrypted: false},
			{name: "plain-checksums", checksums: true, encrypted: false},
			{name: "encrypted", checksums: false, encrypted: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var key []byte
				if tc.encrypted {
					key = bytes.Repeat([]byte{0x6d}, file.KeySize)
				}
				p, err := Create("", Options{
					MaxSize:       16 << 20,
					Checksums:     tc.checksums,
					EncryptionKey: key,
					VFS:           newMemVFS(),
				})
				if err != nil {
					t.Fatal(err)
				}
				defer p.Close()

				const extLen = 6000
				head, hb, body := p.AllocExtent(extLen)
				for i := 0; i < extLen; i++ {
					body[i] = byte(i*13 + 7)
				}
				initTestOverflowHead(hb, extLen)
				if tc.checksums {
					binary.LittleEndian.PutUint64(hb[node.ExtentRunDigestOff:], xxh3.Hash(body[:extLen]))
				}
				if err := p.Commit(head); err != nil {
					t.Fatal(err)
				}
				sn := p.Snapshot()
				headFrame, err := sn.Frame(head, 1)
				if err != nil {
					t.Fatal(err)
				}
				// Cold read populates runVerified / plainCache; second read exercises warm Snap.ExtentBody fast path.
				gotCold, err := sn.ExtentBody(head, headFrame, extLen)
				if err != nil || len(gotCold) != extLen {
					t.Fatalf("cold ExtentBody: len=%d err=%v", len(gotCold), err)
				}
				gotWarm, err := sn.ExtentBody(head, headFrame, extLen)
				if err != nil || !bytes.Equal(gotWarm, gotCold) {
					t.Fatalf("warm ExtentBody mismatch: err=%v", err)
				}
				// Zero-length extent request returns empty zero-cap slice cleanly.
				if z, err := sn.ExtentBody(head, headFrame, 0); err != nil || len(z) != 0 {
					t.Fatalf("zero-length ExtentBody = (len=%d, err=%v)", len(z), err)
				}
				// Tampered header bytes must NOT take the warm hit fast path without catching the mismatch!
				badHB := slicesClone(headFrame)
				if tc.encrypted {
					badHB[node.ExtentBodyAuthOff] ^= 0x01
					if _, err := sn.ExtentBody(head, badHB, extLen); !errors.Is(err, node.ErrExtentRunDigest) {
						t.Fatalf("encrypted tampered auth ExtentBody = %v, want ErrExtentRunDigest", err)
					}
				} else if tc.checksums {
					badHB[node.ExtentRunDigestOff] ^= 0x01
					if _, err := sn.ExtentBody(head, badHB, extLen); !errors.Is(err, node.ErrExtentRunDigest) {
						t.Fatalf("checksummed tampered digest ExtentBody = %v, want ErrExtentRunDigest", err)
					}
				}
			})
		}

		// Prefetch syscall discipline (Hints.Prefetch, run >= prefetchMinPages = 4 units):
		// cold read issues at most 1 Prefetch (never double-prefetching across warm -> cold fallback),
		// and warm encrypted plainCache hits issue 0 Prefetch calls on ciphertext mapping bytes.
		for _, encrypted := range []bool{false, true} {
			hv := &hintRecorder{VFS: newMemVFS()}
			var key []byte
			if encrypted {
				key = bytes.Repeat([]byte{0x5e}, file.KeySize)
			}
			p, err := Create("", Options{
				MaxSize:       16 << 20,
				Checksums:     !encrypted,
				EncryptionKey: key,
				Hints:         MapHints{Prefetch: true},
				VFS:           hv,
			})
			if err != nil {
				t.Fatal(err)
			}
			const bigExt = 16 << 10 // 1 head + 4 followers = 5 units >= prefetchMinPages
			head, hb, body := p.AllocExtent(bigExt)
			for i := 0; i < bigExt; i++ {
				body[i] = byte(i)
			}
			initTestOverflowHead(hb, bigExt)
			if !encrypted {
				binary.LittleEndian.PutUint64(hb[node.ExtentRunDigestOff:], xxh3.Hash(body[:bigExt]))
			}
			if err := p.Commit(head); err != nil {
				t.Fatal(err)
			}
			if encrypted {
				p.ClearPlainCache()
			} else {
				p.runVerified.reset()
			}
			sn := p.Snapshot()
			headFrame, err := sn.Frame(head, 1)
			if err != nil {
				t.Fatal(err)
			}
			hv.prefetched = nil
			if _, err := sn.ExtentBody(head, headFrame, bigExt); err != nil {
				t.Fatal(err)
			}
			if len(hv.prefetched) != 1 {
				t.Fatalf("encrypted=%v cold Snap.ExtentBody prefetched %d times, want 1", encrypted, len(hv.prefetched))
			}
			hv.prefetched = nil
			if _, err := sn.ExtentBody(head, headFrame, bigExt); err != nil {
				t.Fatal(err)
			}
			wantWarm := 1
			if encrypted {
				wantWarm = 0
			}
			if len(hv.prefetched) != wantWarm {
				t.Fatalf("encrypted=%v warm Snap.ExtentBody prefetched %d times, want %d", encrypted, len(hv.prefetched), wantWarm)
			}
			_ = p.Close()
		}
	})
}

type pwriteOrderVFS struct {
	*memVFS
	offs []int64
}

func (v *pwriteOrderVFS) Pwrite(b []byte, off int64) error {
	v.offs = append(v.offs, off)
	return v.memVFS.Pwrite(b, off)
}

func TestFirstAllocEpochAbovePagerAndShard(t *testing.T) {
	type epochChecker interface {
		MaxAllocEpoch(first node.UnitID, n int) uint8
		FirstAllocEpochAbove(ids []node.UnitID, n int, maxEpoch uint8) (node.UnitID, bool)
	}
	verifyOracle := func(t *testing.T, label string, ec epochChecker, probes [][]node.UnitID) {
		t.Helper()
		for _, n := range []int{-1, 0, 1, 2, 4} {
			for _, maxEp := range []uint8{0, 1, 2, 3, 255} {
				for _, ids := range probes {
					gotID, gotOK := ec.FirstAllocEpochAbove(ids, n, maxEp)
					var wantID node.UnitID
					var wantOK bool
					if n > 0 {
						for _, id := range ids {
							if ec.MaxAllocEpoch(id, n) > maxEp {
								wantID, wantOK = id, true
								break
							}
						}
					}
					if gotOK != wantOK || gotID != wantID {
						t.Fatalf("%s n=%d maxEp=%d ids=%v: FirstAllocEpochAbove=(%d, %v), want (%d, %v)",
							label, n, maxEp, ids, gotID, gotOK, wantID, wantOK)
					}
				}
			}
		}
	}

	// 1. Pager: clean, empty-outer-savepoint (savedAllocLen==0 with dirty reused unit < frozen!),
	// savepoint-frozen (epoch 1), post-savepoint reused below frozen (sinceReused, epoch 2),
	// post-savepoint clean gap >= frozen with dirtyBloom collision, nested inner savepoint
	// rollback (rebuilding sinceReused while savedAllocLen > 0), and outer rollbacks.
	p2, err := Create("", Options{MaxSize: 16 << 20, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p2.Close() }()
	// Allocate 3 frames [low1, keepSep, low2] and retire only low1 and low2 so they stay
	// two non-adjacent 1-unit RPL runs.
	lowTriplet, lbuf := p2.AllocFrames(3, 1)
	for i := 0; i < 3; i++ {
		clear(lbuf[i*UnitSize : (i+1)*UnitSize])
		lbuf[i*UnitSize] = byte(node.PageLeafInterleaved)
	}
	low1, keepSep, low2 := lowTriplet, lowTriplet+1, lowTriplet+2
	if err := p2.Commit(keepSep); err != nil {
		t.Fatal(err)
	}
	p2.RetireRun(low1, 1)
	p2.RetireRun(low2, 1)
	midRoot, mbuf := p2.AllocFrames(600, 1)
	clear(mbuf)
	for i := 0; i < 600; i++ {
		mbuf[i*UnitSize] = byte(node.PageLeafInterleaved)
	}
	if err := p2.Commit(midRoot); err != nil {
		t.Fatal(err)
	}

	// Clean batch state (len(p2.dirty) == 0).
	verifyOracle(t, "pager-clean", p2, [][]node.UnitID{
		nil,
		{},
		{0, low1, low2, midRoot, 999, ^node.UnitID(0) - 1},
	})

	// Empty outer savepoint sp0 advances p2.frozen to highWater (> low2) while leaving
	// p2.savedAllocLen == 0. Reclaiming 1-unit low1 (< p2.frozen) now produces a dirty
	// epoch-2 unit < p2.frozen that is NOT in sinceReused (exercising || p.savedAllocLen == 0).
	sp0 := p2.Save()
	reusedPreSP, rpBuf := p2.AllocFrames(1, 1)
	clear(rpBuf)
	if reusedPreSP != low1 || reusedPreSP >= p2.frozen || p2.savedAllocLen != 0 {
		t.Fatalf("expected reusedPreSP=%d < frozen=%d with savedAllocLen=0, got id=%d savedAllocLen=%d",
			low1, p2.frozen, reusedPreSP, p2.savedAllocLen)
	}
	// 2-unit demand skips 1-unit low2 (leaving low2 unallocated in freePool) and allocates at highWater.
	preSP, pbuf := p2.AllocFrames(1, 2)
	clear(pbuf)
	probesP := [][]node.UnitID{
		nil,
		{},
		{0, midRoot},
		{reusedPreSP},
		{midRoot, reusedPreSP, preSP, preSP + 1},
		{midRoot, preSP + 1, preSP, reusedPreSP},
		{preSP - 1, midRoot},
		{^node.UnitID(0) - 1, reusedPreSP},
	}
	verifyOracle(t, "pager-pre-savepoint-with-reused-below-frozen", p2, probesP)

	sp1 := p2.Save() // savedAllocLen > 0; freezes reusedPreSP and preSP at epoch 1
	verifyOracle(t, "pager-frozen-only", p2, probesP)

	// Post-sp1 1-unit demand takes low2 (< p2.frozen!) from freePool into sinceReused (epoch 2).
	reusedBelowFrozen, rbfBuf := p2.AllocFrames(1, 1)
	clear(rbfBuf)
	if reusedBelowFrozen != low2 || reusedBelowFrozen >= p2.frozen {
		t.Fatalf("expected reused ID %d < frozen %d, got %d", low2, p2.frozen, reusedBelowFrozen)
	}
	// Fold a shard that rolled back 600 units >= p2.frozen before allocating 64 higher frames,
	// creating 600 clean units strictly inside [p2.frozen, p2.dirtyMax] so dirtyBloom collisions
	// >= p2.frozen must be rejected by the p.dirty[id] map lookup!
	shGap := p2.NewShard()
	gsp := shGap.Save()
	gapStart, _ := shGap.AllocFrames(600, 1)
	shGap.RollbackTo(gsp)
	wideStart, wBuf := shGap.AllocFrames(64, 1)
	clear(wBuf)
	p2.Fold(shGap)
	postFresh := wideStart + 63
	if gapStart < p2.frozen || postFresh != p2.dirtyMax {
		t.Fatalf("unexpected gap geometry: gapStart=%d frozen=%d postFresh=%d dirtyMax=%d",
			gapStart, p2.frozen, postFresh, p2.dirtyMax)
	}

	var lowBloomDecoy, highBloomDecoy node.UnitID
	for cand := midRoot; cand < midRoot+600; cand++ {
		if _, dirty := p2.dirty[cand]; !dirty && cand >= p2.dirtyMin && cand <= p2.dirtyMax && p2.dirtyBloom.mayHave(cand) {
			lowBloomDecoy = cand
			break
		}
	}
	for cand := gapStart; cand < gapStart+600; cand++ {
		if _, dirty := p2.dirty[cand]; !dirty && cand >= p2.frozen && cand <= p2.dirtyMax && p2.dirtyBloom.mayHave(cand) {
			highBloomDecoy = cand
			break
		}
	}
	if lowBloomDecoy == 0 || highBloomDecoy == 0 {
		t.Fatalf("expected clean dirtyBloom decoys (<frozen=%d, >=frozen=%d)", lowBloomDecoy, highBloomDecoy)
	}

	probesMixed := [][]node.UnitID{
		nil,
		{0, midRoot},
		{lowBloomDecoy},
		{highBloomDecoy},
		{lowBloomDecoy, highBloomDecoy, midRoot},
		{highBloomDecoy, reusedPreSP, preSP},
		{lowBloomDecoy, highBloomDecoy, preSP, reusedBelowFrozen, postFresh},
		{highBloomDecoy, reusedBelowFrozen, preSP, postFresh},
		{highBloomDecoy, postFresh, reusedBelowFrozen, preSP},
		{reusedBelowFrozen, preSP},
		{reusedPreSP, preSP},
		{postFresh}, // exact dirtyMax boundary
		{midRoot - 1, midRoot},
		{^node.UnitID(0), reusedBelowFrozen},
	}
	verifyOracle(t, "pager-mixed-frozen-sinceReused-fresh", p2, probesMixed)

	// Nested inner savepoint sp2 -> allocate -> rollback to sp2 while p2.savedAllocLen > 0!
	sp2 := p2.Save()
	innerID, ibuf := p2.AllocFrames(2, 1)
	clear(ibuf)
	probesInner := append(append([][]node.UnitID(nil), probesMixed...), []node.UnitID{highBloomDecoy, innerID, innerID + 1})
	verifyOracle(t, "pager-nested-sp2-live", p2, probesInner)
	p2.RollbackTo(sp2)
	verifyOracle(t, "pager-after-nested-rollback-to-sp2", p2, probesInner)

	p2.RollbackTo(sp1)
	verifyOracle(t, "pager-after-rollback-to-sp1", p2, probesInner)
	p2.RollbackTo(sp0)
	verifyOracle(t, "pager-after-rollback-to-sp0", p2, probesInner)

	// Also cover id == p2.dirtyMin at epoch 2 while p2.savedAllocLen > 0:
	// allocate 2-unit hiPre first (skipping 1-unit low1/low2 into freePool, dirtyMin = hiPre),
	// freeze via spMin (savedAllocLen == 1 > 0), then reclaim low1 (< hiPre), lowering dirtyMin to low1!
	hiPre, hiBuf := p2.AllocFrames(1, 2)
	clear(hiBuf)
	spMin := p2.Save()
	lowPost, lpBuf := p2.AllocFrames(1, 1)
	clear(lpBuf)
	if lowPost != low1 || p2.dirtyMin != lowPost || p2.savedAllocLen == 0 {
		t.Fatalf("expected lowPost=%d == dirtyMin=%d with savedAllocLen>0, got lowPost=%d dirtyMin=%d savedAllocLen=%d",
			low1, p2.dirtyMin, lowPost, p2.dirtyMin, p2.savedAllocLen)
	}
	verifyOracle(t, "pager-post-spMin-dirtyMin-epoch2", p2, [][]node.UnitID{
		{lowPost},
		{lowPost, hiPre},
		{hiPre, lowPost},
	})
	p2.RollbackTo(spMin)
	verifyOracle(t, "pager-after-rollback-to-spMin-elevated-dirtyMin", p2, [][]node.UnitID{
		{lowPost},
		{lowPost, hiPre},
		{hiPre},
		{hiPre + 1},
	})

	// 2. Shard: clean, pre-savepoint (!allocAtReady + interior bloom decoy + exact dirtyMax),
	// savepoint-frozen (epoch 1), post-savepoint (idx >= saved + exact dirtyMax), nested inner
	// savepoint rollback (saved > 0), rollback to first savepoint, and rollback to empty (!allocAtReady).
	p3, err := Create("", Options{MaxSize: 16 << 20, VFS: newMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p3.Close() }()
	shLow, slBuf := p3.AllocFrames(1, 1)
	clear(slBuf)
	slBuf[0] = byte(node.PageLeafInterleaved)
	if err := p3.Commit(shLow); err != nil {
		t.Fatal(err)
	}
	p3.RetireRun(shLow, 1)
	shMid, smBuf := p3.AllocFrames(600, 1)
	clear(smBuf)
	for i := 0; i < 600; i++ {
		smBuf[i*UnitSize] = byte(node.PageLeafInterleaved)
	}
	if err := p3.Commit(shMid); err != nil {
		t.Fatal(err)
	}

	sh := p3.NewShard()
	verifyOracle(t, "shard-clean", sh, [][]node.UnitID{nil, {}, {0, shLow, shMid, 999}})

	// Check !allocAtReady before any Save() on sh!
	shFirst, sfBuf := sh.AllocFrames(1, 1) // reclaims shLow (< shMid) -> s.dirtyMin = shLow
	clear(sfBuf)
	shA, saBuf := sh.AllocFrames(64, 1) // fresh -> s.dirtyMax = shA + 63
	clear(saBuf)
	shADMax := shA + 63
	var shardBloomDecoy node.UnitID
	for cand := shMid; cand < shMid+600; cand++ {
		if _, dirty := sh.dirty[cand]; !dirty && cand >= sh.dirtyMin && cand <= sh.dirtyMax && sh.dirtyBloom.mayHave(cand) {
			shardBloomDecoy = cand
			break
		}
	}
	if shardBloomDecoy == 0 {
		t.Fatal("expected at least one interior clean dirtyBloom collision on Shard")
	}
	probesS := [][]node.UnitID{
		nil,
		{},
		{0, shMid},
		{shardBloomDecoy},
		{shardBloomDecoy, shMid},
		{shADMax}, // exact dirtyMax under !allocAtReady
		{shardBloomDecoy, shADMax, shFirst},
		{shardBloomDecoy, shFirst, shA},
		{shA - 1, shMid},
		{^node.UnitID(0) - 1, shADMax},
	}
	verifyOracle(t, "shard-pre-savepoint", sh, probesS)

	ssp1 := sh.Save()
	verifyOracle(t, "shard-frozen-only", sh, probesS)

	shB, sbBuf := sh.AllocFrames(2, 1) // s.dirtyMax = shB + 1
	clear(sbBuf)
	shBDMax := shB + 1
	probesSMixed := [][]node.UnitID{
		nil,
		{0, shMid},
		{shardBloomDecoy},
		{shardBloomDecoy, shMid},
		{shADMax},
		{shBDMax}, // exact dirtyMax under allocAtReady
		{shardBloomDecoy, shADMax, shBDMax},
		{shardBloomDecoy, shBDMax, shA},
		{shFirst},
		{shA},
		{shB},
		{shB - 1, shA},
		{^node.UnitID(0), shBDMax},
	}
	verifyOracle(t, "shard-mixed-frozen-and-post", sh, probesSMixed)

	// Nested inner savepoint on Shard (sh.saved > 0 after rollback) + full empty Shard savepoint rollback.
	ssp2 := sh.Save()
	shC, scBuf := sh.AllocFrames(2, 1)
	clear(scBuf)
	probesSInner := append(append([][]node.UnitID(nil), probesSMixed...), []node.UnitID{shardBloomDecoy, shC + 1})
	verifyOracle(t, "shard-nested-ssp2-live", sh, probesSInner)
	sh.RollbackTo(ssp2)
	verifyOracle(t, "shard-after-nested-rollback-to-ssp2", sh, probesSInner)

	sh.RollbackTo(ssp1)
	verifyOracle(t, "shard-after-rollback-to-ssp1", sh, probesSInner)

	shEmpty := p3.NewShard()
	sspEmpty := shEmpty.Save()
	shE, seBuf := shEmpty.AllocFrames(2, 1)
	clear(seBuf)
	verifyOracle(t, "shard-from-empty-savepoint-live", shEmpty, [][]node.UnitID{
		{0, shE},
		{0, shE + 1},
		{shE, shE + 1},
	})
	shEmpty.RollbackTo(sspEmpty)
	verifyOracle(t, "shard-after-rollback-to-empty", shEmpty, [][]node.UnitID{{0, shE, shE + 1}})
}
