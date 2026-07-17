package node

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
)

// Page type bytes. The first byte of every node and overflow head page
// identifies the page's type and layout variant; a reader rejects a page
// whose type byte it does not recognize.
const (
	PageLeafInterleaved = 0x01
	PageLeafSegregated  = 0x02
	PageBranchPlain     = 0x03
	PageBranchSegBase   = 0x04
	PageBranchSegBuffer = 0x05
	PageOverflowHead    = 0x06
	PageBufferSidecar   = 0x07
)

const (
	// digestSize is the per-page XXH3-64 reserve when checksums are enabled.
	digestSize = 8

	// headerSize is the fixed node-page header. Two slots carry
	// per-class meanings:
	//
	//	[0]     Type     u8
	//	[1]     Flags    u8   (0x05 pages: bit 0 = fence present,
	//	                       bit 1 = sidecar linked, bit 2 = fence armed)
	//	[2:4]   Count    u16
	//	[4:6]   leaves: Restarts u16 | branches: PrefixLen u16
	//	[6:8]   DataEnd  u16
	//	[8:10]  leaves: VBase u16 (segregated; 0 when emptied)
	//	        branches: CellTop u16 (plain; 0 when empty)
	//	[10:12] reserved u16
	headerSize = 12

	// suffixBoundsSize is the per-page min/max pair over the bound regions
	// of the resident version suffixes, present only when the tree declares
	// a version suffix. Each bound is the suffix's leading min(W, 8) bytes,
	// left-aligned and zero-padded to 8 bytes.
	suffixBoundsSize = 16

	// restartSize is one restart-table record: Offset u16 | Count u8 | pad u8.
	restartSize = 4
)

var le = binary.LittleEndian

// Config carries the per-tree facts every page operation needs. It is
// plain data: one value per open tree, shared read-only across operations.
type Config struct {
	PageSize    int  // power of two in [4096, 65536]
	GroupTarget int  // restart-group size target; on-disk counts make it freely tunable
	SuffixWidth int  // declared version-suffix width W; 0 = no suffix
	Checksums   bool // page digests enabled: the last 8 page bytes are reserved
	BufferFence bool // buffered branches carry the key-prefix fence band
}

// Validate reports the first violated constraint on c.
func (c *Config) Validate() error {
	if c.PageSize < 4096 || c.PageSize > 65536 || bits.OnesCount(uint(c.PageSize)) != 1 {
		return fmt.Errorf("node: page size %d not a power of two in [4KiB, 64KiB]", c.PageSize)
	}
	if c.GroupTarget < 1 || c.GroupTarget > 255 {
		return fmt.Errorf("node: group target %d outside [1, 255]", c.GroupTarget)
	}
	if c.SuffixWidth < 0 {
		return fmt.Errorf("node: negative suffix width %d", c.SuffixWidth)
	}
	return nil
}

// contentEnd is the first byte past usable page content: the digest
// reserve, when enabled, is excluded. The restart table packs backward
// from here.
func (c *Config) contentEnd() int {
	if c.Checksums {
		return c.PageSize - digestSize
	}
	return c.PageSize
}

// contentStart is the first byte of entry data: the fixed header plus the
// suffix-bounds pair when the tree declares a version suffix.
func (c *Config) contentStart() int {
	if c.SuffixWidth > 0 {
		return headerSize + suffixBoundsSize
	}
	return headerSize
}

// Entry is one key/value pair. Keys are unique and sorted where a slice of
// entries feeds a builder.
type Entry struct {
	Key, Val []byte
}

// Leaf is the leaf half of the node algebra: the page-granular operations
// the tree tier requires of any leaf layout. It grows with the algebra;
// every operation works on one page's bytes and nothing else.
type Leaf interface {
	// Type is the layout's page type byte.
	Type() byte
	// Build encodes as many of es as fit into page and returns how many
	// it consumed. es is sorted and unique.
	Build(c *Config, page []byte, es []Entry) int
	// Search returns the value stored under key; the slice borrows the
	// page. kb is the caller's key-reconstruction buffer.
	Search(c *Config, page []byte, key []byte, kb *[]byte) ([]byte, bool)
	// Insert splices e into sorted position; false (page unchanged) when
	// it does not fit. e.Key must be absent.
	Insert(c *Config, page []byte, sc *Scratch, e Entry) bool
	// Delete splices key out; false when key is absent.
	Delete(c *Config, page []byte, sc *Scratch, key []byte) bool
	// DecodeAll walks every entry in order; the key slice passed to sink
	// is valid only until the next call.
	DecodeAll(c *Config, page []byte, kb *[]byte, sink func(k, v []byte))
}

// Scratch owns the reusable buffers a splice needs. One Scratch belongs to
// one writer at a time; operations sharing a Scratch must not run
// concurrently.
type Scratch struct {
	key   []byte  // full key of the entry under the cursor
	prev  []byte  // its predecessor's full key
	del   []byte  // saved copy of a key about to be overwritten
	succ  []byte  // saved copy of a successor key
	val   []byte  // saved copy of a value
	uns   []byte  // unshared-bytes assembly
	nb    []byte  // replacement-block assembly
	tmp   []byte  // single-entry encode buffer
	blob  []byte  // rebuild: flattened key/value bytes
	spans []span  // rebuild: blob offsets per entry
	ents  []Entry // rebuild: entry views over blob
	page  []byte  // rebuild: staging page
	arena []byte  // spill merge: flattened message bytes
	msgs  []Msg   // spill merge: message views over arena
}

type span struct{ ko, kl, vo, vl int }

func (sc *Scratch) ensure(c *Config) {
	if cap(sc.tmp) < c.PageSize {
		sc.tmp = make([]byte, c.PageSize)
	}
	sc.tmp = sc.tmp[:cap(sc.tmp)]
}

// groupCap is the group size at which an insert re-groups the page. The
// hard wire bound is 255 (Count is u8); staying near the group-size target
// also keeps group scans short. Rebuild cost amortizes: a group must
// absorb ~3x its target in inserts to trigger again.
func groupCap(c *Config) int {
	return min(255, 4*c.GroupTarget)
}

// rebuildWithInsert re-encodes the whole page with e added, staged so a
// failure leaves the page untouched. This is the group-cap escape: Build
// re-groups at the target and recomputes suffix bounds exactly. Returns
// false when the page's entries plus e no longer fit.
func rebuildWithInsert(c *Config, l Leaf, page []byte, sc *Scratch, e Entry) bool {
	sc.blob = sc.blob[:0]
	sc.spans = sc.spans[:0]
	l.DecodeAll(c, page, &sc.prev, func(k, v []byte) {
		ko := len(sc.blob)
		sc.blob = append(sc.blob, k...)
		vo := len(sc.blob)
		sc.blob = append(sc.blob, v...)
		sc.spans = append(sc.spans, span{ko, len(k), vo, len(v)})
	})
	sc.ents = sc.ents[:0]
	inserted := false
	for _, sp := range sc.spans {
		k := sc.blob[sp.ko : sp.ko+sp.kl]
		if !inserted && bytes.Compare(e.Key, k) < 0 {
			sc.ents = append(sc.ents, e)
			inserted = true
		}
		sc.ents = append(sc.ents, Entry{Key: k, Val: sc.blob[sp.vo : sp.vo+sp.vl]})
	}
	if !inserted {
		sc.ents = append(sc.ents, e)
	}
	if cap(sc.page) < c.PageSize {
		sc.page = make([]byte, c.PageSize)
	}
	sc.page = sc.page[:c.PageSize]
	if l.Build(c, sc.page, sc.ents) != len(sc.ents) {
		return false
	}
	copy(page[:c.PageSize], sc.page)
	return true
}

// Header accessors. DataEnd names the byte where the last group ends;
// groups pack contiguously in table order from contentStart.

func pageType(p []byte) byte     { return p[0] }
func pageCount(p []byte) int     { return int(le.Uint16(p[2:])) }
func pageRestarts(p []byte) int  { return int(le.Uint16(p[4:])) }
func pageDataEnd(p []byte) int   { return int(le.Uint16(p[6:])) }
func vbase(p []byte) int         { return int(le.Uint16(p[8:])) }
func putVBase(p []byte, v int)   { le.PutUint16(p[8:], uint16(v)) }
func putPageType(p []byte, t byte) { p[0] = t }

func putHeader(p []byte, count, restarts, dataEnd int) {
	le.PutUint16(p[2:], uint16(count))
	le.PutUint16(p[4:], uint16(restarts))
	le.PutUint16(p[6:], uint16(dataEnd))
}

// Restart-table accessors. The table lives at descending addresses from
// contentEnd, slot j at contentEnd - restartSize*(j+1).

func restartOff(c *Config, p []byte, j int) int {
	return int(le.Uint16(p[c.contentEnd()-restartSize*(j+1):]))
}

func restartCnt(c *Config, p []byte, j int) int {
	return int(p[c.contentEnd()-restartSize*(j+1)+2])
}

func putRestart(c *Config, p []byte, j, off, cnt int) {
	base := c.contentEnd() - restartSize*(j+1)
	le.PutUint16(p[base:], uint16(off))
	p[base+2] = uint8(cnt)
	p[base+3] = 0
}

func bumpRestartCnt(c *Config, p []byte, j, delta int) {
	p[c.contentEnd()-restartSize*(j+1)+2] = uint8(restartCnt(c, p, j) + delta)
}

// removeGroupSlot deletes restart-table slot j; slot values are preserved
// (the table lives at descending addresses, lower-index slots higher).
func removeGroupSlot(c *Config, p []byte, j int) {
	ce := c.contentEnd()
	nR := pageRestarts(p)
	copy(p[ce-restartSize*(nR-1):ce-restartSize*j],
		p[ce-restartSize*nR:ce-restartSize*(j+1)])
}

// shiftData moves page data [from, dataEnd) by delta and adds delta to the
// restart offsets of groups >= fromGroup.
func shiftData(c *Config, p []byte, from, dataEnd, delta, fromGroup int) {
	if delta != 0 && dataEnd > from {
		copy(p[from+delta:dataEnd+delta], p[from:dataEnd])
	}
	if delta == 0 {
		return
	}
	ce := c.contentEnd()
	nR := pageRestarts(p)
	for g := fromGroup; g < nR; g++ {
		base := ce - restartSize*(g+1)
		le.PutUint16(p[base:], uint16(int(le.Uint16(p[base:]))+delta))
	}
}

func lcp(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// compareLCP compares a against b and also reports their common prefix
// length.
func compareLCP(a, b []byte) (cmp, l int) {
	n := min(len(a), len(b))
	for l < n {
		if a[l] != b[l] {
			if a[l] < b[l] {
				return -1, l
			}
			return 1, l
		}
		l++
	}
	switch {
	case len(a) < len(b):
		return -1, l
	case len(a) > len(b):
		return 1, l
	}
	return 0, l
}

// phase1 binary-searches the restart table for the last group whose restart
// key is <= key. rk must return group j's full restart key.
func phase1(p []byte, key []byte, rk func(j int) []byte) int {
	lo, hi, j := 0, pageRestarts(p)-1, -1
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if bytes.Compare(rk(m), key) <= 0 {
			j = m
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return j
}
