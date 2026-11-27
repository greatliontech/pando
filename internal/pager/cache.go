package pager

import (
	"fmt"
	"math"
	"sync"

	"github.com/greatliontech/pando/internal/file"
	"github.com/greatliontech/pando/internal/node"
)

const (
	plainCacheShards    = 16
	plainCacheShardBits = 4
	// plainCacheShardCap bounds each shard to 4 MiB (64 MiB total across 16 shards).
	plainCacheShardCap = 4 << 20
)

type plainEntry struct {
	units  uint32
	isBody bool
	gen    uint64
	buf    []byte // strictly immutable once published into plainCache
}

type plainRingItem struct {
	id  node.UnitID
	gen uint64
}

type plainShard struct {
	mu    sync.RWMutex
	m     map[node.UnitID]plainEntry
	ring  []plainRingItem
	head  int
	bytes int
	gen   uint64
	_     [64]byte // pad shards onto distinct cache lines
}

// plainCache caches decrypted, authenticated immutable frame and overflow-body
// slices across views on encrypted stores. Because cached slices are never
// mutated or pooled after insertion, evicting an entry under memory pressure
// never invalidates slices already borrowed by active View or Snapshot callers.
// Unit reallocation invalidates entries only after ReclaimFloor has passed the
// prior version's RetireSeq.
type plainCache struct {
	shards [plainCacheShards]plainShard
}

// scrubBuf holds a pooled 64 KiB + TagSize transient plaintext buffer for
// cache-bypassing ScrubFrame, ScrubRun, and decodeRPLSeg verification so
// encrypted scrubs, clones, and opens do not allocate per frame.
type scrubBuf struct {
	b [node.MaxPageSize + file.TagSize]byte
}

var scrubBufPool = sync.Pool{
	New: func() any { return new(scrubBuf) },
}

func getScrubBuf() *scrubBuf {
	return scrubBufPool.Get().(*scrubBuf)
}

func putScrubBuf(sb *scrubBuf, used int) {
	clear(sb.b[:used])
	scrubBufPool.Put(sb)
}

func newPlainCache() *plainCache {
	return &plainCache{}
}

func (c *plainCache) shard(id node.UnitID) *plainShard {
	// Fibonacci hash avoids power-of-two node-alignment clustering across shards.
	idx := (uint64(id) * 0x9e3779b97f4a7c15) >> (64 - plainCacheShardBits)
	return &c.shards[idx]
}

func (c *plainCache) get(first node.UnitID, units int, isBody bool) []byte {
	if c == nil {
		return nil
	}
	sh := c.shard(first)
	sh.mu.RLock()
	ent, ok := sh.m[first]
	sh.mu.RUnlock()
	if ok && ent.units == uint32(units) && ent.isBody == isBody {
		return ent.buf
	}
	return nil
}

func (c *plainCache) put(first node.UnitID, units int, isBody bool, buf []byte) []byte {
	if c == nil || len(buf) > plainCacheShardCap {
		return buf
	}
	sh := c.shard(first)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if ent, ok := sh.m[first]; ok {
		if ent.units == uint32(units) && ent.isBody == isBody {
			return ent.buf
		}
		sh.bytes -= len(ent.buf)
		delete(sh.m, first)
	}
	for sh.bytes+len(buf) > plainCacheShardCap && sh.head < len(sh.ring) {
		v := sh.ring[sh.head]
		sh.head++
		if cur, ok := sh.m[v.id]; ok && cur.gen == v.gen {
			sh.bytes -= len(cur.buf)
			delete(sh.m, v.id)
		}
	}
	if sh.head > 1024 && sh.head*2 >= len(sh.ring) {
		rem := copy(sh.ring, sh.ring[sh.head:])
		clear(sh.ring[rem:])
		sh.ring = sh.ring[:rem]
		sh.head = 0
	} else if sh.head == len(sh.ring) {
		sh.ring = sh.ring[:0]
		sh.head = 0
	} else if active := len(sh.ring) - sh.head; active > max(2*len(sh.m), 1024) {
		// Reclaim-driven invalidations delete from sh.m without advancing
		// sh.head; compact dead ring slots when stale tombstones dominate
		// even while sh.bytes stays below plainCacheShardCap.
		kept := 0
		for _, v := range sh.ring[sh.head:] {
			if cur, ok := sh.m[v.id]; ok && cur.gen == v.gen {
				sh.ring[kept] = v
				kept++
			}
		}
		clear(sh.ring[kept:])
		sh.ring = sh.ring[:kept]
		sh.head = 0
	}
	if sh.m == nil {
		sh.m = make(map[node.UnitID]plainEntry, 64)
	}
	sh.gen++
	sh.m[first] = plainEntry{
		units:  uint32(units),
		isBody: isBody,
		gen:    sh.gen,
		buf:    buf,
	}
	sh.bytes += len(buf)
	sh.ring = append(sh.ring, plainRingItem{id: first, gen: sh.gen})
	return buf
}

// ClearPlainCache evicts all cached decrypted frames and overflow bodies.
func (p *Pager) ClearPlainCache() {
	if p.plainCache == nil {
		return
	}
	for i := range p.plainCache.shards {
		sh := &p.plainCache.shards[i]
		sh.mu.Lock()
		clear(sh.m)
		clear(sh.ring)
		sh.ring = sh.ring[:0]
		sh.head = 0
		sh.bytes = 0
		sh.mu.Unlock()
	}
}

// PlainCacheEntries reports the current number of cached decrypted frames and
// overflow bodies across all shards (0 on unencrypted stores).
func (p *Pager) PlainCacheEntries() int {
	if p.plainCache == nil {
		return 0
	}
	n := 0
	for i := range p.plainCache.shards {
		sh := &p.plainCache.shards[i]
		sh.mu.RLock()
		n += len(sh.m)
		sh.mu.RUnlock()
	}
	return n
}

func (c *plainCache) invalidate(id node.UnitID) {
	if c == nil {
		return
	}
	sh := c.shard(id)
	sh.mu.RLock()
	_, ok := sh.m[id]
	sh.mu.RUnlock()
	if !ok {
		return
	}
	sh.mu.Lock()
	if old, ok := sh.m[id]; ok {
		sh.bytes -= len(old.buf)
		delete(sh.m, id)
	}
	sh.mu.Unlock()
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
