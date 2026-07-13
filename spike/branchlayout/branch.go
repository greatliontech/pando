// Package branchlayout is the branch-page measurement spike: candidate
// encodings for pando's interior pages, benchmarked on separator-shaped
// corpora. Branch economics differ from leaves: fanout compounds into tree
// depth, the per-entry "value" is a fixed 8-byte child pointer, and stored
// keys are minimized separators (short), so fixed per-cell overhead
// dominates density.
package branchlayout

import (
	"bytes"
	"encoding/binary"
)

const (
	PageSize   = 4096
	ContentEnd = PageSize - 8 // checksum reserve, as in the leaf spike

	// Common header: Count u16 | DataEnd u16 | PrefixLen u16 | reserved u16,
	// then Ptr0 u64 — the child for keys below the first separator.
	headerSize = 16
)

var le = binary.LittleEndian

// Sep is one separator and the child covering keys >= it (up to the next
// separator).
type Sep struct {
	Key []byte
	Ptr uint64
}

// Branch is one candidate encoding. Build fills page from sorted separators
// and returns how many fit. Descend returns the child pointer for key: the
// pointer of the last separator <= key, or ptr0 when key precedes them all.
type Branch interface {
	Name() string
	Build(page []byte, ps []Sep, ptr0 uint64) int
	Descend(page []byte, key []byte) uint64
}

func pageCount(p []byte) int  { return int(le.Uint16(p[0:])) }
func pagePrefix(p []byte) int { return int(le.Uint16(p[4:])) }
func ptr0(p []byte) uint64    { return le.Uint64(p[8:]) }

func putHeader(p []byte, count, dataEnd, prefixLen int, p0 uint64) {
	le.PutUint16(p[0:], uint16(count))
	le.PutUint16(p[2:], uint16(dataEnd))
	le.PutUint16(p[4:], uint16(prefixLen))
	le.PutUint64(p[8:], p0)
}

func lcp(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// gatePrefix routes key against the page-wide prefix region: cmp < 0 means
// every separator exceeds key (ptr0 side), cmp > 0 means key exceeds every
// separator (last child), cmp == 0 means binary-search the suffixes with
// key[len(prefix):].
func gatePrefix(key, prefix []byte) int {
	n := min(len(key), len(prefix))
	if c := bytes.Compare(key[:n], prefix[:n]); c != 0 {
		return c
	}
	if len(key) < len(prefix) {
		return -1 // key is a strict prefix of the shared prefix: below all
	}
	return 0
}
