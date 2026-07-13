// Package leaflayout is a measurement spike: candidate on-page encodings for
// pando's prefix-compressed leaf, benchmarked against each other on
// representative key corpora. It is not production code; the winning layout
// gets pinned in docs/specs and this package is deleted when the real
// implementation lands.
package leaflayout

import (
	"bytes"
	"encoding/binary"
)

const (
	// PageSize and the 8-byte checksum reserve mirror the real engine frame
	// so measured densities transfer.
	PageSize   = 4096
	ContentEnd = PageSize - 8

	headerSize  = 8 // Count u16 | RestartCount u16 | DataEnd u16 | reserved u16
	restartSize = 4 // Offset u16 | Count u8 | pad u8
)

// groupTarget is variable so the K sweep can re-derive the default for the
// winning layout; per-tree configurability is the engines' existing shape.
var groupTarget = 16

var le = binary.LittleEndian

// Entry is one key/value pair fed to a builder. Keys are unique and sorted.
type Entry struct {
	Key, Val []byte
}

// Layout is one candidate encoding. Build fills page with as many entries as
// fit and returns how many it consumed. Search returns the value for key.
// DecodeAll walks every entry in order; the key slice passed to sink is only
// valid until the next call.
type Layout interface {
	Name() string
	Build(page []byte, es []Entry) int
	Search(page []byte, key []byte, kb *[]byte) ([]byte, bool)
	DecodeAll(page []byte, kb *[]byte, sink func(k, v []byte))
}

func pageCount(p []byte) int    { return int(le.Uint16(p[0:])) }
func pageRestarts(p []byte) int { return int(le.Uint16(p[2:])) }
func restartOff(p []byte, j int) int {
	return int(le.Uint16(p[ContentEnd-restartSize*(j+1):]))
}
func restartCnt(p []byte, j int) int {
	return int(p[ContentEnd-restartSize*(j+1)+2])
}

func putHeader(p []byte, count, restarts, dataEnd int) {
	le.PutUint16(p[0:], uint16(count))
	le.PutUint16(p[2:], uint16(restarts))
	le.PutUint16(p[4:], uint16(dataEnd))
}

func putRestart(p []byte, j, off, cnt int) {
	base := ContentEnd - restartSize*(j+1)
	le.PutUint16(p[base:], uint16(off))
	p[base+2] = uint8(cnt)
	p[base+3] = 0
}

func lcp(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// compareLCP compares a against b and also reports their common prefix length.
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
