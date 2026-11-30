package pager

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

const (
	plainCacheShards     = 16
	plainCacheShardBits  = 4
	plainShardBuckets    = 512
	plainShardBucketBits = 9
	// plainCacheShardCap bounds each shard to 4 MiB (64 MiB total across 16 shards).
	plainCacheShardCap = 4 << 20
)

// plainNode is an immutable entry in a plainShard hash bucket chain.
// Once published into sh.buckets[bkt], none of its fields (including next and
// buf) are ever mutated, allowing 100% lock-free concurrent readers.
type plainNode struct {
	id     node.UnitID
	units  uint32
	isBody bool
	gen    uint64
	buf    []byte
	next   *plainNode
}

type plainRingItem struct {
	id  node.UnitID
	gen uint64
}

type plainShard struct {
	buckets [plainShardBuckets]atomic.Pointer[plainNode]
	count   atomic.Int64
	mu      sync.Mutex
	ring    []plainRingItem
	head    int
	bytes   int
	gen     uint64
	_       [64]byte // pad shards onto distinct cache lines
}

// plainCache caches decrypted, authenticated immutable frame and overflow-body
// slices across views on encrypted stores. Because cached slices and bucket
// nodes are never mutated or pooled after insertion, evicting an entry under
// memory pressure never invalidates slices already borrowed by active View or
// Snapshot callers. Unit reallocation invalidates entries only after
// ReclaimFloor has passed the prior version's RetireSeq.
type plainCache struct {
	shards [plainCacheShards]plainShard
}

// scrubBuf holds a pooled 64 KiB + TagSize transient plaintext buffer for
// cache-bypassing ScrubFrame, ScrubRun, and decodeRPLSeg verification so
// encrypted scrubs, clones, and opens do not allocate per frame.
type scrubBuf struct {
	b [node.MaxPageSize + file.TagSize]byte
}

func (p *Pager) getScrubBuf() *scrubBuf {
	if p == nil {
		return new(scrubBuf)
	}
	if v := p.scrubPool.Get(); v != nil {
		return v.(*scrubBuf)
	}
	return new(scrubBuf)
}

func (p *Pager) putScrubBuf(sb *scrubBuf, used int) {
	clear(sb.b[:used])
	if p != nil {
		p.scrubPool.Put(sb)
	}
}

func newPlainCache() *plainCache {
	return &plainCache{}
}

func plainSlotCoords(id node.UnitID) (shardIdx, bkt uint64) {
	// Fibonacci hash avoids power-of-two node-alignment clustering across
	// both shard selection (top 4 bits) and bucket selection (next 9 bits).
	h := uint64(id) * 0x9e3779b97f4a7c15
	shardIdx = h >> (64 - plainCacheShardBits)
	bkt = (h >> (64 - plainCacheShardBits - plainShardBucketBits)) & (plainShardBuckets - 1)
	return shardIdx, bkt
}

func (sh *plainShard) lookup(bkt uint64, id node.UnitID) *plainNode {
	for p := sh.buckets[bkt].Load(); p != nil; p = p.next {
		if p.id == id {
			return p
		}
	}
	return nil
}

func (sh *plainShard) hasGenLocked(id node.UnitID, gen uint64) bool {
	_, bkt := plainSlotCoords(id)
	p := sh.lookup(bkt, id)
	return p != nil && p.gen == gen
}

func (sh *plainShard) unlinkLocked(bkt uint64, id node.UnitID, matchGen bool, gen uint64) *plainNode {
	head := sh.buckets[bkt].Load()
	for p := head; p != nil; p = p.next {
		if p.id != id {
			continue
		}
		if matchGen && p.gen != gen {
			return nil
		}
		if p == head {
			sh.buckets[bkt].Store(p.next)
		} else {
			var newHead, tail *plainNode
			for cur := head; cur != p; cur = cur.next {
				cp := &plainNode{
					id:     cur.id,
					units:  cur.units,
					isBody: cur.isBody,
					gen:    cur.gen,
					buf:    cur.buf,
				}
				if newHead == nil {
					newHead = cp
				} else {
					tail.next = cp
				}
				tail = cp
			}
			tail.next = p.next
			sh.buckets[bkt].Store(newHead)
		}
		sh.bytes -= len(p.buf)
		sh.count.Add(-1)
		return p
	}
	return nil
}

func (c *plainCache) get(first node.UnitID, units int, isBody bool) []byte {
	if c == nil {
		return nil
	}
	shIdx, bkt := plainSlotCoords(first)
	for p := c.shards[shIdx].buckets[bkt].Load(); p != nil; p = p.next {
		if p.id == first {
			if p.units == uint32(units) && p.isBody == isBody {
				return p.buf
			}
			return nil
		}
	}
	return nil
}

func (c *plainCache) put(first node.UnitID, units int, isBody bool, buf []byte) []byte {
	buf = buf[:len(buf):len(buf)]
	if c == nil || len(buf) > plainCacheShardCap {
		return buf
	}
	shIdx, bkt := plainSlotCoords(first)
	sh := &c.shards[shIdx]
	if ent := sh.lookup(bkt, first); ent != nil && ent.units == uint32(units) && ent.isBody == isBody {
		return ent.buf
	}
	return c.putNode(sh, bkt, &plainNode{
		id:     first,
		units:  uint32(units),
		isBody: isBody,
		buf:    buf,
	})
}

func (c *plainCache) putNode(sh *plainShard, bkt uint64, nd *plainNode) []byte {
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if ent := sh.lookup(bkt, nd.id); ent != nil {
		if ent.units == nd.units && ent.isBody == nd.isBody {
			return ent.buf
		}
		sh.unlinkLocked(bkt, nd.id, false, 0)
	}
	for sh.bytes+len(nd.buf) > plainCacheShardCap && sh.head < len(sh.ring) {
		v := sh.ring[sh.head]
		sh.head++
		_, evBkt := plainSlotCoords(v.id)
		sh.unlinkLocked(evBkt, v.id, true, v.gen)
	}
	live := int(sh.count.Load())
	if sh.head > 1024 && sh.head*2 >= len(sh.ring) {
		rem := copy(sh.ring, sh.ring[sh.head:])
		clear(sh.ring[rem:])
		sh.ring = sh.ring[:rem]
		sh.head = 0
	} else if sh.head == len(sh.ring) {
		sh.ring = sh.ring[:0]
		sh.head = 0
	} else if active := len(sh.ring) - sh.head; active > max(2*live, 1024) {
		// Reclaim-driven invalidations unlink bucket nodes without advancing
		// sh.head; compact dead ring slots when stale tombstones dominate
		// even while sh.bytes stays below plainCacheShardCap.
		kept := 0
		for _, v := range sh.ring[sh.head:] {
			if sh.hasGenLocked(v.id, v.gen) {
				sh.ring[kept] = v
				kept++
			}
		}
		clear(sh.ring[kept:])
		sh.ring = sh.ring[:kept]
		sh.head = 0
	}
	sh.gen++
	nd.gen = sh.gen
	nd.next = sh.buckets[bkt].Load()
	sh.buckets[bkt].Store(nd)
	sh.bytes += len(nd.buf)
	sh.count.Add(1)
	sh.ring = append(sh.ring, plainRingItem{id: nd.id, gen: sh.gen})
	return nd.buf
}

// ClearPlainCache evicts all cached decrypted frames and overflow bodies.
func (p *Pager) ClearPlainCache() {
	if p.plainCache == nil {
		return
	}
	for i := range p.plainCache.shards {
		sh := &p.plainCache.shards[i]
		sh.mu.Lock()
		if sh.count.Load() > 0 {
			for b := range sh.buckets {
				if sh.buckets[b].Load() != nil {
					sh.buckets[b].Store(nil)
				}
			}
			sh.count.Store(0)
		}
		if len(sh.ring) > 0 || sh.head != 0 || sh.bytes != 0 {
			clear(sh.ring)
			sh.ring = sh.ring[:0]
			sh.head = 0
			sh.bytes = 0
		}
		sh.mu.Unlock()
	}
}

// PlainCacheEntries reports the current number of cached decrypted frames and
// overflow bodies across all shards (0 on unencrypted stores).
func (p *Pager) PlainCacheEntries() int {
	if p.plainCache == nil {
		return 0
	}
	var n int64
	for i := range p.plainCache.shards {
		n += p.plainCache.shards[i].count.Load()
	}
	return int(n)
}

func (c *plainCache) invalidateDirty(dirty map[node.UnitID][]byte) {
	if c == nil || len(dirty) == 0 {
		return
	}
	var hitMask uint16
	for id := range dirty {
		shIdx, bkt := plainSlotCoords(id)
		if hitMask&(1<<shIdx) != 0 {
			continue
		}
		if c.shards[shIdx].lookup(bkt, id) != nil {
			hitMask |= 1 << shIdx
		}
	}
	if hitMask == 0 {
		return
	}
	for idx := range plainCacheShards {
		if hitMask&(1<<idx) == 0 {
			continue
		}
		sh := &c.shards[idx]
		sh.mu.Lock()
		if sh.count.Load() > 0 {
			for id := range dirty {
				shIdx, bkt := plainSlotCoords(id)
				if shIdx != uint64(idx) {
					continue
				}
				sh.unlinkLocked(bkt, id, false, 0)
			}
		}
		sh.mu.Unlock()
	}
}

func sliceCommitted(m []byte, first, hw node.UnitID, n int, fsize, live int64) []byte {
	if n <= 0 || first < metaUnits || first >= hw || uint64(n) > uint64(hw-first) {
		return nil
	}
	if int64(n) > math.MaxInt64/UnitSize {
		return nil
	}
	off := int64(first) * UnitSize
	end := off + int64(n)*UnitSize
	if end < off || end > fsize || end > live || end > int64(len(m)) {
		return nil
	}
	return m[off:end:end]
}

func sliceDirty(b []byte, n int) []byte {
	if n > 0 && n <= cap(b)/UnitSize {
		return b[: n*UnitSize : n*UnitSize]
	}
	return nil
}

func dirtyOverlaps(dirty map[node.UnitID][]byte, first node.UnitID, n int) bool {
	if n <= 0 || len(dirty) == 0 {
		return false
	}
	if n <= len(dirty) {
		for i := 0; i < n; i++ {
			if _, ok := dirty[first+node.UnitID(i)]; ok {
				return true
			}
		}
		return false
	}
	for id := range dirty {
		if id >= first && uint64(id-first) < uint64(n) {
			return true
		}
	}
	return false
}

func extentFollowers(head node.UnitID, length uint64) (int, error) {
	followers, ok := node.ExtentFollowers(length)
	if !ok {
		return 0, fmt.Errorf("%w: extent %d: length %d past its run of 0 bytes", node.ErrStructure, head, length)
	}
	return followers, nil
}

func readFrameCommitted(
	cipher *file.Cipher,
	pc *plainCache,
	checksums bool,
	pv *verifiedSet,
	raw []byte,
	first node.UnitID,
	n int,
) ([]byte, error) {
	if raw == nil {
		return nil, errUnreadable("read", first, n)
	}
	if cipher != nil {
		if b := pc.get(first, n, false); b != nil {
			return b[:len(b):len(b)], nil
		}
		plain := make([]byte, len(raw))
		if err := cipher.OpenFrame(plain, raw, uint64(first), uint32(n)); err != nil {
			return nil, fmt.Errorf("%w: frame %d", ErrPageDigest, first)
		}
		plain = pc.put(first, n, false, plain)
		return plain[:len(plain):len(plain)], nil
	}
	if checksums && !pv.has(first) {
		if err := digestOf(first, raw); err != nil {
			return nil, err
		}
		pv.set(first)
	}
	return raw, nil
}

func readJudgedCommitted(
	cipher *file.Cipher,
	checksums bool,
	pv *verifiedSet,
	dst, raw []byte,
	first node.UnitID,
	n int,
) ([]byte, error) {
	if raw == nil {
		return nil, errUnreadable("read", first, n)
	}
	if cap(dst) < len(raw) {
		dst = make([]byte, len(raw))
	} else {
		dst = dst[:len(raw)]
	}
	if cipher != nil {
		if err := cipher.OpenFrame(dst, raw, uint64(first), uint32(n)); err != nil {
			return nil, fmt.Errorf("%w: frame %d", ErrPageDigest, first)
		}
		return dst, nil
	}
	copy(dst, raw)
	if checksums {
		if err := digestOf(first, dst); err != nil {
			return nil, err
		}
		pv.set(first)
	}
	return dst, nil
}

func readExtentBodyCommitted(
	cipher *file.Cipher,
	pc *plainCache,
	raw, hb []byte,
	head node.UnitID,
	followers int,
	length uint64,
) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	if raw == nil {
		return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
	}
	if uint64(len(raw)) < length {
		return nil, fmt.Errorf("%w: extent %d: length %d past its run of %d bytes", node.ErrStructure, head, length, len(raw))
	}
	if cipher != nil {
		if b := pc.get(head+1, followers, true); b != nil {
			return b[:length:length], nil
		}
		plain := make([]byte, len(raw), len(raw)+file.TagSize)
		auth := hb[node.ExtentBodyAuthOff : node.ExtentBodyAuthOff+file.AEADOverhead]
		if err := cipher.OpenOverflowBody(plain, raw, auth, uint64(head+1), uint32(followers)); err != nil {
			return nil, fmt.Errorf("extent %d: %w", head, node.ErrExtentRunDigest)
		}
		plain = pc.put(head+1, followers, true, plain[:len(raw):len(raw)])
		return plain[:length:length], nil
	}
	return raw[:length:length], nil
}

func readExtentBodyJudgedCommitted(
	cipher *file.Cipher,
	dst, raw, hb []byte,
	head node.UnitID,
	followers int,
	length uint64,
) ([]byte, error) {
	if length == 0 {
		return dst[:0], nil
	}
	if raw == nil {
		return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
	}
	if uint64(len(raw)) < length {
		return nil, fmt.Errorf("%w: extent %d: length %d past its run of %d bytes", node.ErrStructure, head, length, len(raw))
	}
	if cipher != nil {
		if cap(dst) < len(raw)+file.TagSize {
			dst = make([]byte, len(raw), len(raw)+file.TagSize)
		} else {
			dst = dst[:len(raw)]
		}
		auth := hb[node.ExtentBodyAuthOff : node.ExtentBodyAuthOff+file.AEADOverhead]
		if err := cipher.OpenOverflowBody(dst, raw, auth, uint64(head+1), uint32(followers)); err != nil {
			return nil, fmt.Errorf("extent %d: %w", head, node.ErrExtentRunDigest)
		}
		return dst[:length], nil
	}
	if cap(dst) < int(length) {
		dst = make([]byte, length)
	} else {
		dst = dst[:length]
	}
	copy(dst, raw[:length])
	return dst, nil
}
