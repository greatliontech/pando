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
	plainShardBuckets    = 2048
	plainShardBucketBits = 11
	// plainCacheShardCap bounds each shard to 4 MiB (64 MiB total across 16 shards).
	plainCacheShardCap = 4 << 20
	plainCacheMaxUnits = plainCacheShardCap / UnitSize
)

// dirtyBloom is a compact 512-bit (64-byte, single cache line) two-bit batch
// dirty-unit filter embedded in Pager and Shard so committed page reads and
// epoch checks inside [dirtyMin, dirtyMax] reject clean unit IDs without
// probing Go hash maps.
type dirtyBloom [8]uint64

func (b *dirtyBloom) add(id node.UnitID) {
	h := uint64(id) * 0x9e3779b97f4a7c15
	b[(h>>61)&7] |= (uint64(1) << ((h >> 55) & 63)) | (uint64(1) << ((h >> 49) & 63))
}

func (b *dirtyBloom) addRange(first node.UnitID, n int) {
	for i := 0; i < n; i++ {
		b.add(first + node.UnitID(i))
	}
}

func (b *dirtyBloom) merge(other *dirtyBloom) {
	for i := range b {
		b[i] |= other[i]
	}
}

func (b *dirtyBloom) mayHave(id node.UnitID) bool {
	h := uint64(id) * 0x9e3779b97f4a7c15
	mask := (uint64(1) << ((h >> 55) & 63)) | (uint64(1) << ((h >> 49) & 63))
	return b[(h>>61)&7]&mask == mask
}

// plainNode is an immutable 64-byte (single cache line) entry in a plainShard
// hash bucket chain. Once published into sh.buckets[bkt], none of its fields
// (including next, auth, and buf) are ever mutated, allowing 100% lock-free
// concurrent readers. Frame entries carry auth == nil; overflow-body entries
// carry non-nil auth pointing to their immutable 40-byte AEAD header record.
type plainNode struct {
	id    node.UnitID
	units uint32
	auth  *[file.AEADOverhead]byte
	gen   uint64
	buf   []byte
	next  *plainNode
}

type plainBodyNode struct {
	nd   plainNode
	auth [file.AEADOverhead]byte
}

func plainRingPow2Cap(minItems int) int {
	c := 64
	for c < minItems {
		c <<= 1
	}
	return c
}

type plainRingItem struct {
	id  node.UnitID
	gen uint64
}

type plainMultiKey struct {
	id     node.UnitID
	isBody bool
}

type plainShard struct {
	buckets    [plainShardBuckets]atomic.Pointer[plainNode]
	count      atomic.Int64
	multiCount atomic.Int64
	touched    atomic.Bool
	mu         sync.Mutex
	multi      map[plainMultiKey]uint32
	ring       []plainRingItem
	head       int
	rlen       int
	bytes      int
	gen        uint64
	_          [64]byte // pad shards onto distinct cache lines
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
// cache-bypassing ScrubFrame, ScrubRun, and decodeRPLSegInto verification so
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
	// both shard selection (top 4 bits) and bucket selection (next 11 bits).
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
				cp := *cur
				cp.next = nil
				if newHead == nil {
					newHead = &cp
				} else {
					tail.next = &cp
				}
				tail = &cp
			}
			tail.next = p.next
			sh.buckets[bkt].Store(newHead)
		}
		sh.bytes -= len(p.buf)
		sh.count.Add(-1)
		if p.units > 1 || p.auth != nil {
			k := plainMultiKey{id: p.id, isBody: p.auth != nil}
			if _, ok := sh.multi[k]; ok {
				delete(sh.multi, k)
				sh.multiCount.Add(-1)
			}
		}
		return p
	}
	return nil
}

func (c *plainCache) getFrame(first node.UnitID, units int) []byte {
	if c != nil {
		h := uint64(first) * 0x9e3779b97f4a7c15
		for p := c.shards[h>>(64-plainCacheShardBits)].buckets[(h>>(64-plainCacheShardBits-plainShardBucketBits))&(plainShardBuckets-1)].Load(); p != nil; p = p.next {
			if p.id == first && int(p.units) == units && p.auth == nil {
				return p.buf
			}
		}
	}
	return nil
}

func (c *plainCache) getBody(first node.UnitID, units int, auth []byte) []byte {
	if c != nil && len(auth) == file.AEADOverhead {
		h := uint64(first) * 0x9e3779b97f4a7c15
		for p := c.shards[h>>(64-plainCacheShardBits)].buckets[(h>>(64-plainCacheShardBits-plainShardBucketBits))&(plainShardBuckets-1)].Load(); p != nil; p = p.next {
			if p.id == first && int(p.units) == units && p.auth != nil && *p.auth == *(*[file.AEADOverhead]byte)(auth) {
				return p.buf
			}
		}
	}
	return nil
}

func (c *plainCache) put(p *Pager, seq0 uint64, first node.UnitID, units int, isBody bool, buf []byte) []byte {
	return c.putAuth(p, seq0, first, units, isBody, [file.AEADOverhead]byte{}, buf)
}

func (c *plainCache) putAuth(p *Pager, seq0 uint64, first node.UnitID, units int, isBody bool, auth [file.AEADOverhead]byte, buf []byte) []byte {
	buf = buf[:len(buf):len(buf)]
	if !isBody && auth != ([file.AEADOverhead]byte{}) {
		return buf
	}
	if c == nil || units <= 0 || units > plainCacheMaxUnits || len(buf) > plainCacheShardCap {
		return buf
	}
	if p != nil && (seq0&1 != 0 || p.writeSeq.Load() != seq0) {
		return buf
	}
	shIdx, bkt := plainSlotCoords(first)
	sh := &c.shards[shIdx]
	if !isBody {
		if ent := sh.lookup(bkt, first); ent != nil && ent.units == uint32(units) && ent.auth == nil {
			return ent.buf
		}
		return c.putNode(p, seq0, sh, bkt, &plainNode{
			id:    first,
			units: uint32(units),
			buf:   buf,
		})
	}
	if ent := sh.lookup(bkt, first); ent != nil && ent.units == uint32(units) && ent.auth != nil && *ent.auth == auth {
		return ent.buf
	}
	bn := &plainBodyNode{
		nd: plainNode{
			id:    first,
			units: uint32(units),
			buf:   buf,
		},
		auth: auth,
	}
	bn.nd.auth = &bn.auth
	return c.putNode(p, seq0, sh, bkt, &bn.nd)
}

func (c *plainCache) putNode(p *Pager, seq0 uint64, sh *plainShard, bkt uint64, nd *plainNode) []byte {
	if p != nil {
		if seq0&1 != 0 || p.writeSeq.Load() != seq0 {
			return nd.buf
		}
		p.verifyMu.RLock()
		defer p.verifyMu.RUnlock()
		if p.writeSeq.Load() != seq0 {
			return nd.buf
		}
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if ent := sh.lookup(bkt, nd.id); ent != nil {
		sameAuth := (nd.auth == nil && ent.auth == nil) || (nd.auth != nil && ent.auth != nil && *ent.auth == *nd.auth)
		if ent.units == nd.units && sameAuth {
			return ent.buf
		}
		sh.unlinkLocked(bkt, nd.id, false, 0)
	}
	if rcap := len(sh.ring); rcap > 0 {
		mask := rcap - 1
		for sh.bytes+len(nd.buf) > plainCacheShardCap && sh.rlen > 0 {
			v := sh.ring[sh.head]
			sh.head = (sh.head + 1) & mask
			sh.rlen--
			_, evBkt := plainSlotCoords(v.id)
			sh.unlinkLocked(evBkt, v.id, true, v.gen)
		}
	}
	if sh.rlen == 0 {
		sh.head = 0
	} else if live := int(sh.count.Load()); sh.rlen > max(2*live, 1024) {
		// Reclaim-driven invalidations unlink bucket nodes without advancing
		// sh.head; compact dead ring slots and resize the active power-of-two
		// window down to fit the surviving entries.
		mask := len(sh.ring) - 1
		targetCap := plainRingPow2Cap(max(2*live, 1) + 1)
		kept := 0
		if sh.head != 0 || targetCap > cap(sh.ring) {
			fresh := make([]plainRingItem, targetCap)
			for i := 0; i < sh.rlen; i++ {
				v := sh.ring[(sh.head+i)&mask]
				if sh.hasGenLocked(v.id, v.gen) {
					fresh[kept] = v
					kept++
				}
			}
			sh.ring = fresh
		} else {
			for i := 0; i < sh.rlen; i++ {
				v := sh.ring[i]
				if sh.hasGenLocked(v.id, v.gen) {
					sh.ring[kept] = v
					kept++
				}
			}
			sh.ring = sh.ring[:targetCap]
		}
		sh.head = 0
		sh.rlen = kept
	}
	if sh.rlen == len(sh.ring) {
		newCap := max(64, len(sh.ring)*2)
		if sh.head == 0 && newCap <= cap(sh.ring) && (cap(sh.ring)&(cap(sh.ring)-1)) == 0 {
			sh.ring = sh.ring[:newCap]
		} else {
			fresh := make([]plainRingItem, newCap)
			if sh.rlen > 0 {
				firstPart := copy(fresh, sh.ring[sh.head:])
				if firstPart < sh.rlen {
					copy(fresh[firstPart:], sh.ring[:sh.rlen-firstPart])
				}
			}
			sh.ring = fresh
			sh.head = 0
		}
	}
	if !sh.touched.Load() {
		sh.touched.Store(true)
	}
	sh.gen++
	nd.gen = sh.gen
	nd.next = sh.buckets[bkt].Load()
	sh.buckets[bkt].Store(nd)
	sh.bytes += len(nd.buf)
	sh.count.Add(1)
	if nd.units > 1 || nd.auth != nil {
		if sh.multi == nil {
			sh.multi = make(map[plainMultiKey]uint32)
		}
		k := plainMultiKey{id: nd.id, isBody: nd.auth != nil}
		if _, exists := sh.multi[k]; !exists {
			sh.multiCount.Add(1)
		}
		sh.multi[k] = nd.units
	}
	sh.ring[(sh.head+sh.rlen)&(len(sh.ring)-1)] = plainRingItem{id: nd.id, gen: sh.gen}
	sh.rlen++
	return nd.buf
}

// ClearPlainCache evicts all cached decrypted frames and overflow bodies.
func (p *Pager) ClearPlainCache() {
	if p.plainCache == nil {
		return
	}
	for i := range p.plainCache.shards {
		sh := &p.plainCache.shards[i]
		if !sh.touched.Load() {
			continue
		}
		sh.mu.Lock()
		if sh.count.Load() > 0 {
			for b := range sh.buckets {
				if sh.buckets[b].Load() != nil {
					sh.buckets[b].Store(nil)
				}
			}
			sh.count.Store(0)
		}
		if sh.multiCount.Load() > 0 || len(sh.multi) > 0 {
			clear(sh.multi)
			sh.multiCount.Store(0)
		}
		sh.ring = sh.ring[:0]
		sh.head = 0
		sh.rlen = 0
		sh.bytes = 0
		sh.touched.Store(false)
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
	var dirtyMask, hitMask, multiMask uint16
	for idx := range plainCacheShards {
		if c.shards[idx].multiCount.Load() > 0 {
			multiMask |= 1 << idx
		}
	}
	for id := range dirty {
		shIdx, bkt := plainSlotCoords(id)
		dirtyMask |= 1 << shIdx
		if hitMask&(1<<shIdx) != 0 {
			continue
		}
		if c.shards[shIdx].lookup(bkt, id) != nil {
			hitMask |= 1 << shIdx
		}
	}
	workMask := hitMask | multiMask
	if workMask == 0 {
		return
	}
	for idx := range plainCacheShards {
		if workMask&(1<<idx) == 0 {
			continue
		}
		sh := &c.shards[idx]
		sh.mu.Lock()
		if sh.count.Load() > 0 {
			if dirtyMask&(1<<idx) != 0 {
				for id := range dirty {
					shIdx, bkt := plainSlotCoords(id)
					if shIdx != uint64(idx) {
						continue
					}
					sh.unlinkLocked(bkt, id, false, 0)
				}
			}
			for k, u := range sh.multi {
				first, span := k.id, int(u)
				if k.isBody && first > 0 {
					first--
					span++
				}
				if dirtyOverlaps(dirty, first, span) {
					_, bkt := plainSlotCoords(k.id)
					sh.unlinkLocked(bkt, k.id, false, 0)
				}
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
	if n > 0 && len(b)/UnitSize == n {
		return b[:len(b):len(b)]
	}
	return nil
}

func clampUnitSpan(first node.UnitID, n int) (rem uint64, last node.UnitID) {
	rem = uint64(n)
	maxRem := ^uint64(0) - uint64(first)
	if rem-1 > maxRem {
		rem = maxRem + 1
	}
	return rem, first + node.UnitID(rem-1)
}

func dirtyOverlaps(dirty map[node.UnitID][]byte, first node.UnitID, n int) bool {
	return dirtyOverlapsBounded(dirty, nil, 0, ^node.UnitID(0), first, n)
}

func dirtyOverlapsBounded(dirty map[node.UnitID][]byte, bloom *dirtyBloom, dirtyMin, dirtyMax, first node.UnitID, n int) bool {
	if n <= 0 || len(dirty) == 0 {
		return false
	}
	if n == 1 {
		if first < dirtyMin || first > dirtyMax || (bloom != nil && !bloom.mayHave(first)) {
			return false
		}
		_, ok := dirty[first]
		return ok
	}
	rem, last := clampUnitSpan(first, n)
	if last < dirtyMin || first > dirtyMax {
		return false
	}
	if rem <= uint64(len(dirty)) {
		for i := uint64(0); i < rem; i++ {
			id := first + node.UnitID(i)
			if id < dirtyMin || id > dirtyMax || (bloom != nil && !bloom.mayHave(id)) {
				continue
			}
			if _, ok := dirty[id]; ok {
				return true
			}
		}
		return false
	}
	for id := range dirty {
		if id >= first && id <= last {
			return true
		}
	}
	return false
}

func exemptOverlaps(exempt map[node.UnitID]struct{}, first node.UnitID, n int) bool {
	if n <= 0 || len(exempt) == 0 {
		return false
	}
	rem, last := clampUnitSpan(first, n)
	if rem <= uint64(len(exempt)) {
		for i := uint64(0); i < rem; i++ {
			if _, ok := exempt[first+node.UnitID(i)]; ok {
				return true
			}
		}
		return false
	}
	for id := range exempt {
		if id >= first && id <= last {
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
	p *Pager,
	raw []byte,
	first node.UnitID,
	n int,
) ([]byte, error) {
	if raw != nil {
		if p.cipher == nil {
			if !p.checksums || p.pageVerified.has(first, n) {
				return raw, nil
			}
		} else if b := p.plainCache.getFrame(first, n); b != nil {
			return b[:len(b):len(b)], nil
		}
	}
	b, _, err := readFrameCommittedCold(p, raw, first, n)
	return b, err
}

func readFrameCommittedTrack(
	p *Pager,
	raw []byte,
	first node.UnitID,
	n int,
) ([]byte, bool, error) {
	if raw != nil {
		if p.cipher == nil {
			if !p.checksums || p.pageVerified.has(first, n) {
				return raw, false, nil
			}
		} else if b := p.plainCache.getFrame(first, n); b != nil {
			return b[:len(b):len(b)], false, nil
		}
	}
	return readFrameCommittedCold(p, raw, first, n)
}

func readFrameCommittedCold(
	p *Pager,
	raw []byte,
	first node.UnitID,
	n int,
) ([]byte, bool, error) {
	if raw == nil {
		return nil, false, errUnreadable("read", first, n)
	}
	if p.cipher != nil {
		if uint64(n) > math.MaxUint32 {
			return nil, false, fmt.Errorf("%w: frame %d", ErrPageDigest, first)
		}
		if b := p.plainCache.getFrame(first, n); b != nil {
			return b[:len(b):len(b)], false, nil
		}
		seq0 := p.writeSeq.Load()
		plain := make([]byte, len(raw))
		if err := p.cipher.OpenFrame(plain, raw, uint64(first), uint32(n)); err != nil {
			return nil, false, fmt.Errorf("%w: frame %d", ErrPageDigest, first)
		}
		plain = p.plainCache.put(p, seq0, first, n, false, plain)
		return plain[:len(plain):len(plain)], false, nil
	}
	fresh := false
	if p.checksums && !p.pageVerified.has(first, n) {
		seq0 := p.writeSeq.Load()
		if err := digestOf(first, raw); err != nil {
			return nil, false, err
		}
		p.cacheFrameVerified(first, n, seq0)
		fresh = true
	}
	return raw, fresh, nil
}

func readJudgedCommitted(
	p *Pager,
	dst, raw []byte,
	first node.UnitID,
	n int,
) ([]byte, error) {
	if raw == nil {
		return nil, errUnreadable("read", first, n)
	}
	if p.cipher != nil && uint64(n) > math.MaxUint32 {
		return nil, fmt.Errorf("%w: frame %d", ErrPageDigest, first)
	}
	if cap(dst) < len(raw) {
		dst = make([]byte, len(raw))
	} else {
		dst = dst[:len(raw)]
	}
	if p.cipher != nil {
		if err := p.cipher.OpenFrame(dst, raw, uint64(first), uint32(n)); err != nil {
			return nil, fmt.Errorf("%w: frame %d", ErrPageDigest, first)
		}
		return dst, nil
	}
	var seq0 uint64
	if p.checksums {
		seq0 = p.writeSeq.Load()
	}
	copy(dst, raw)
	if p.checksums {
		if err := digestOf(first, dst); err != nil {
			return nil, err
		}
		p.cacheFrameVerified(first, n, seq0)
	}
	return dst, nil
}

func readExtentBodyCommitted(
	p *Pager,
	full, hb []byte,
	head node.UnitID,
	followers int,
	length uint64,
) ([]byte, error) {
	if len(full) < UnitSize {
		return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
	}
	if length == 0 {
		var empty [0]byte
		return empty[:0:0], nil
	}
	committedHB := full[:UnitSize]
	raw := full[UnitSize:]
	if uint64(len(raw)) < length {
		return nil, fmt.Errorf("%w: extent %d: length %d past its run of %d bytes", node.ErrStructure, head, length, len(raw))
	}
	if p.cipher != nil {
		if uint64(followers) > math.MaxUint32 || len(hb) < node.ExtentBodyAuthOff+file.AEADOverhead {
			return nil, fmt.Errorf("extent %d: %w", head, node.ErrExtentRunDigest)
		}
		auth := hb[node.ExtentBodyAuthOff : node.ExtentBodyAuthOff+file.AEADOverhead]
		if b := p.plainCache.getBody(head+1, followers, auth); b != nil {
			return b[:length:length], nil
		}
		return decryptExtentBodyCold(p, raw, auth, head, followers, length)
	}
	if p.checksums {
		if len(hb) < node.ExtentRunDigestOff+8 {
			return nil, fmt.Errorf("extent %d: %w", head, node.ErrExtentRunDigest)
		}
		matchesCommitted := node.ExtentRunDigest(hb) == node.ExtentRunDigest(committedHB) && node.ExtentLen(committedHB) == length
		if !p.runVerified.has(head) || !matchesCommitted {
			seq0 := p.writeSeq.Load()
			if err := node.VerifyRunDigest(hb, raw[:length]); err != nil {
				return nil, fmt.Errorf("extent %d: %w", head, err)
			}
			if matchesCommitted {
				p.cacheRunVerified(head, 1+followers, seq0)
			}
		}
	}
	return raw[:length:length], nil
}

func decryptExtentBodyCold(
	p *Pager,
	raw, auth []byte,
	head node.UnitID,
	followers int,
	length uint64,
) ([]byte, error) {
	seq0 := p.writeSeq.Load()
	plain := make([]byte, len(raw), len(raw)+file.TagSize)
	if err := p.cipher.OpenOverflowBody(plain, raw, auth, uint64(head+1), uint32(followers)); err != nil {
		return nil, fmt.Errorf("extent %d: %w", head, node.ErrExtentRunDigest)
	}
	plain = p.plainCache.putAuth(p, seq0, head+1, followers, true, *(*[file.AEADOverhead]byte)(auth), plain[:len(raw):len(raw)])
	return plain[:length:length], nil
}

func readExtentBodyJudgedCommitted(
	p *Pager,
	dst, full, hb []byte,
	head node.UnitID,
	followers int,
	length uint64,
) ([]byte, error) {
	if len(full) < UnitSize {
		return nil, fmt.Errorf("%w: extent %d run unreadable", node.ErrStructure, head)
	}
	if length == 0 {
		return dst[:0], nil
	}
	committedHB := full[:UnitSize]
	raw := full[UnitSize:]
	if uint64(len(raw)) < length {
		return nil, fmt.Errorf("%w: extent %d: length %d past its run of %d bytes", node.ErrStructure, head, length, len(raw))
	}
	if p.cipher != nil {
		if uint64(followers) > math.MaxUint32 || len(hb) < node.ExtentBodyAuthOff+file.AEADOverhead {
			return nil, fmt.Errorf("extent %d: %w", head, node.ErrExtentRunDigest)
		}
		if cap(dst) < len(raw)+file.TagSize {
			dst = make([]byte, len(raw), len(raw)+file.TagSize)
		} else {
			dst = dst[:len(raw)]
		}
		auth := hb[node.ExtentBodyAuthOff : node.ExtentBodyAuthOff+file.AEADOverhead]
		if err := p.cipher.OpenOverflowBody(dst, raw, auth, uint64(head+1), uint32(followers)); err != nil {
			return nil, fmt.Errorf("extent %d: %w", head, node.ErrExtentRunDigest)
		}
		return dst[:length], nil
	}
	var seq0 uint64
	if p.checksums {
		if len(hb) < node.ExtentRunDigestOff+8 {
			return nil, fmt.Errorf("extent %d: %w", head, node.ErrExtentRunDigest)
		}
		seq0 = p.writeSeq.Load()
	}
	if cap(dst) < int(length) {
		dst = make([]byte, length)
	} else {
		dst = dst[:length]
	}
	copy(dst, raw[:length])
	if p.checksums {
		if err := node.VerifyRunDigest(hb, dst); err != nil {
			return nil, fmt.Errorf("extent %d: %w", head, err)
		}
		if node.ExtentRunDigest(hb) == node.ExtentRunDigest(committedHB) && node.ExtentLen(committedHB) == length {
			p.cacheRunVerified(head, 1+followers, seq0)
		}
	}
	return dst, nil
}
