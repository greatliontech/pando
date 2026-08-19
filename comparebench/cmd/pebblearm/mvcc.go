// The arm's MVCC engine configuration: a faithful specialization of
// protodb's production Pebble setup, replicated because protodb's
// implementation is module-internal
// (protodb/internal/storage/kv/pebblekv/comparer.go — the
// split-aware comparer, cockroachkvs shape; blockprops.go — the HLC
// block-property collector; pebble.go — prefix bloom). Replicating
// rather than approximating is the charter's encoding-fidelity
// requirement: without the split comparer Pebble loses prefix-bloom
// point reads and NextPrefix version-collapse — a strawman rival.
// Specialized to the arm's closed key universe (trace/encode.go):
// versioned keyspaces are exactly "doc/" and "idx/", framed
// `logical ∥ 0x00 ∥ HLC(12B plain BE) ∥ 0x0d`; every other keyspace
// is plain. The comparer name is this arm's own (its stores are
// never opened by protodb).
package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/sstable"

	"github.com/greatliontech/pando/comparebench/trace"
)

const mvccFrameLen = 14 // 0x00 ∥ HLC(12) ∥ 0x0d; Split keeps the sentinel in the prefix

// mvccPrefixes is derived from the trace's own keyspace table — the
// versioned-keyspace fact has ONE home (trace.Keyspace.Versioned);
// an independently written prefix list here could silently disagree
// the day a keyspace is added (frame written, Split blind → versions
// sort oldest-first with no error).
var mvccPrefixes = func() [][]byte {
	var ps [][]byte
	for _, ks := range trace.Keyspaces() {
		if ks.Versioned() {
			ps = append(ps, []byte(trace.PebblePrefix(ks)))
		}
	}
	return ps
}()

// isMVCCKey reports whether k lives in a versioned keyspace.
func isMVCCKey(k []byte) bool {
	for _, p := range mvccPrefixes {
		if len(k) >= len(p) && bytes.Equal(k[:len(p)], p) {
			return true
		}
	}
	return false
}

// mvccSplit is the Comparer.Split: the version suffix is HLC ∥
// lenByte (13 bytes) — the sentinel stays in the Split-prefix, so a
// bare `logical ∥ 0x00` bound has an empty suffix and sorts before
// every version of logical. A key without a well-formed frame is
// no-version (Split == len).
func mvccSplit(k []byte) int {
	if isMVCCKey(k) && len(k) >= mvccFrameLen &&
		k[len(k)-1] == trace.PebbleVersionLenByte &&
		k[len(k)-mvccFrameLen] == trace.PebbleVersionSentinel {
		return len(k) - (mvccFrameLen - 1)
	}
	return len(k)
}

// mvccCompareSuffix orders version suffixes: empty (no-version)
// first, then REVERSED byte order so a larger plain HLC sorts
// earlier ("latest version first"). Fixed-width canonical suffixes
// need no normalization; the trailing length byte is constant and
// never decides.
func mvccCompareSuffix(a, b []byte) int {
	if len(a) == 0 || len(b) == 0 {
		return len(a) - len(b)
	}
	return bytes.Compare(b, a)
}

// mvccComparerPrefix strips a key to the bare logical part the
// prefix-relative hooks delegate on: the Split-prefix minus its
// trailing sentinel (present exactly on framed stored keys).
func mvccComparerPrefix(k []byte) []byte {
	p := k[:mvccSplit(k)]
	if isMVCCKey(k) && len(p) > 0 && p[len(p)-1] == trace.PebbleVersionSentinel {
		return p[:len(p)-1]
	}
	return p
}

// mvccComparer replicates protodb.mvcc-comparer.v1's semantics over
// the arm's key universe: split-aware Compare (prefix byte-wise,
// then reversed suffix), prefix-hashed AbbreviatedKey, and
// wrap-and-delegate prefix-relative hooks that keep synthesized keys
// Split-safe by re-appending the sentinel when a shortened result
// lands in a versioned keyspace.
var mvccComparer = &pebble.Comparer{
	Name:  "comparebench.mvcc-comparer.v1",
	Split: mvccSplit,

	Compare: func(a, b []byte) int {
		an, bn := mvccSplit(a), mvccSplit(b)
		if c := bytes.Compare(a[:an], b[:bn]); c != 0 {
			return c
		}
		return mvccCompareSuffix(a[an:], b[bn:])
	},
	Equal: func(a, b []byte) bool {
		an, bn := mvccSplit(a), mvccSplit(b)
		return bytes.Equal(a[:an], b[:bn]) && mvccCompareSuffix(a[an:], b[bn:]) == 0
	},
	ComparePointSuffixes: mvccCompareSuffix,
	CompareRangeSuffixes: mvccCompareSuffix,
	FormatKey:            pebble.DefaultComparer.FormatKey,

	AbbreviatedKey: func(k []byte) uint64 {
		return pebble.DefaultComparer.AbbreviatedKey(k[:mvccSplit(k)])
	},

	Separator: func(dst, a, b []byte) []byte {
		aPfx, bPfx := mvccComparerPrefix(a), mvccComparerPrefix(b)
		if len(aPfx) == 0 || len(bPfx) == 0 || bytes.Equal(aPfx, bPfx) {
			return append(dst, a...)
		}
		n := len(dst)
		dst = pebble.DefaultComparer.Separator(dst, aPfx, bPfx)
		sep := dst[n:]
		if bytes.Equal(sep, aPfx) {
			return append(dst[:n], a...)
		}
		if isMVCCKey(sep) {
			return append(dst, trace.PebbleVersionSentinel)
		}
		return dst
	},

	Successor: func(dst, a []byte) []byte {
		aPfx := mvccComparerPrefix(a)
		if len(aPfx) == 0 {
			return append(dst, a...)
		}
		n := len(dst)
		dst = pebble.DefaultComparer.Successor(dst, aPfx)
		suc := dst[n:]
		if bytes.Equal(suc, aPfx) {
			return append(dst[:n], a...)
		}
		if isMVCCKey(suc) {
			return append(dst, trace.PebbleVersionSentinel)
		}
		return dst
	},

	ImmediateSuccessor: func(dst, a []byte) []byte {
		// Pebble guarantees a is a bare prefix; the immediate
		// successor is the logical key with a zero-length version —
		// one more sentinel byte.
		return append(append(dst, a...), trace.PebbleVersionSentinel)
	},
}

// hlcIntervalMapper feeds the per-block HLC-range property
// (replicating pebblekv/blockprops.go): each versioned key maps to
// its wall's half-open interval [w, w+1); plain keys map to the
// empty interval and are ignored. Registered on every store the arm
// opens, matching production WRITE-path cost. No read attaches the
// corresponding block-property FILTER — faithful to protodb today,
// whose read paths do not wire newHLCBlockPropertyFilter either
// (PR1's read side is a tracked unbuilt axis in the charter): the
// past-ts numbers are today's-protodb numbers, not Pebble's
// pruning ceiling.
type hlcIntervalMapper struct{}

func (hlcIntervalMapper) MapPointKey(key sstable.InternalKey, _ []byte) (sstable.BlockInterval, error) {
	uk := key.UserKey
	if !isMVCCKey(uk) {
		return sstable.BlockInterval{}, nil
	}
	n := mvccSplit(uk)
	if n == len(uk) {
		// A versioned-keyspace key without a frame cannot occur for a
		// stored point key; if one ever reaches here, make its block
		// never-prunable rather than silently droppable. (The bulk
		// corpus's inverted-suffix doc/ keys would land here on every
		// key — bulk mode must not adopt these options until its
		// re-encode, per the charter's unbuilt list.)
		return sstable.BlockInterval{Lower: 0, Upper: math.MaxUint64}, nil
	}
	w := binary.BigEndian.Uint64(uk[n : n+8])
	return sstable.BlockInterval{Lower: w, Upper: w + 1}, nil
}

func (hlcIntervalMapper) MapRangeKeys(sstable.Span) (sstable.BlockInterval, error) {
	return sstable.BlockInterval{}, nil
}

const hlcBlockPropertyName = "comparebench.hlc-range.v1"

// mvccSelfCheck asserts the comparer's ordering contract on a tiny
// synthetic key set at startup — a wrong Split or suffix compare
// would silently produce plausible-looking numbers, so the ordering
// invariants (bare prefix first, newest version next, logical keys
// byte-ascending, plain keyspaces suffix-free, prefix-relative hooks
// Split-safe) are checked where a violation panics loudly.
func mvccSelfCheck() {
	for _, ks := range []trace.Keyspace{trace.KSData, trace.KSIndex} {
		logical := []byte("00000001")
		bare := trace.PebbleBarePrefix(nil, ks, logical)
		older := trace.PebbleVersionedSeek(nil, ks, logical, 100)
		newer := trace.PebbleVersionedSeek(nil, ks, logical, 200)
		nextLogical := trace.PebbleBarePrefix(nil, ks, []byte("00000002"))
		cmp := mvccComparer.Compare
		switch {
		case mvccSplit(newer) != len(newer)-13:
			panic("mvcc self-check: Split misses the version suffix")
		case mvccSplit(bare) != len(bare):
			panic("mvcc self-check: Split misreads a bare prefix as versioned")
		case cmp(bare, newer) >= 0:
			panic("mvcc self-check: bare prefix does not sort before its versions")
		case cmp(newer, older) >= 0:
			panic("mvcc self-check: newer version does not sort before older")
		case cmp(older, nextLogical) >= 0:
			panic("mvcc self-check: version run does not sort before the next logical key")
		case !mvccComparer.Equal(newer, newer) || mvccComparer.Equal(newer, older):
			panic("mvcc self-check: Equal disagrees with Compare")
		case mvccComparer.AbbreviatedKey(newer) != mvccComparer.AbbreviatedKey(older):
			panic("mvcc self-check: versions of one logical key abbreviate differently")
		}
		// Prefix-relative hooks: ordered per Pebble's contract, and a
		// SYNTHESIZED (shortened) result in a versioned keyspace must
		// be bare — the re-appended sentinel makes it Split-free; a
		// hook legally returning its input unchanged returns a framed
		// key, which is already Split-safe.
		sep := mvccComparer.Separator(nil, older, nextLogical)
		if cmp(older, sep) > 0 || cmp(sep, nextLogical) >= 0 {
			panic("mvcc self-check: Separator result out of bounds")
		}
		if !bytes.Equal(sep, older) && mvccSplit(sep) != len(sep) {
			panic("mvcc self-check: synthesized Separator result is not bare (missing sentinel re-append)")
		}
		suc := mvccComparer.Successor(nil, older)
		if cmp(suc, older) < 0 {
			panic("mvcc self-check: Successor result below its input")
		}
		if !bytes.Equal(suc, older) && mvccSplit(suc) != len(suc) {
			panic("mvcc self-check: synthesized Successor result is not bare (missing sentinel re-append)")
		}
		imm := mvccComparer.ImmediateSuccessor(nil, bare)
		if mvccSplit(imm) != len(imm) || cmp(imm, bare) <= 0 {
			panic("mvcc self-check: ImmediateSuccessor result unsafe or not above its input")
		}
	}
	// Plain keyspaces must never split — intent/ shares idx/'s first
	// byte, and a chg body legitimately ends in ANY byte (BE HLC +
	// seq), including ones that look like a frame's tail. The probe
	// body is LONGER than a full frame and shaped exactly like one
	// (sentinel at len-14, length byte last): a shorter body would
	// pass through mvccSplit's length guard without ever exercising
	// the keyspace gate, leaving this assertion vacuous.
	frameLike := make([]byte, 16)
	frameLike[len(frameLike)-mvccFrameLen] = trace.PebbleVersionSentinel
	frameLike[len(frameLike)-1] = trace.PebbleVersionLenByte
	for _, ks := range []trace.Keyspace{trace.KSMeta, trace.KSChg, trace.KSIntent, trace.KSTxn} {
		k := trace.PebbleKey(nil, trace.Op{KS: ks, Logical: frameLike})
		if len(k) < mvccFrameLen {
			panic("mvcc self-check: plain-keyspace probe shorter than a frame — the check would be vacuous")
		}
		if mvccSplit(k) != len(k) {
			panic("mvcc self-check: plain-keyspace key mis-split as versioned")
		}
	}
}

// mvccAssertInstalled asserts the composed options actually took
// effect — the failure class where a correct comparer/policy object
// exists but ordering or defaulting left it inert (the bloom filter
// was exactly this: a nil-guard AFTER EnsureDefaults never fires,
// because EnsureDefaults stamps a non-nil NoFilterPolicy).
func mvccAssertInstalled(opts *pebble.Options) {
	want := bloom.FilterPolicy(10).Name()
	for i := range opts.Levels {
		fp := opts.Levels[i].FilterPolicy
		if fp == nil || fp.Name() != want {
			panic(fmt.Sprintf("mvcc options: L%d filter policy is %v, want %s — bloom did not propagate", i, fp, want))
		}
	}
	if len(opts.BlockPropertyCollectors) == 0 {
		panic("mvcc options: HLC block-property collector not registered")
	}
	if opts.Comparer != mvccComparer {
		panic("mvcc options: comparer not installed")
	}
}

// mvccOptions composes the arm's engine-owned Pebble options the way
// protodb's composePebbleOptions does: the split comparer, prefix
// bloom (10 bits/key set on L0 BEFORE EnsureDefaults — the call
// order is load-bearing: EnsureDefaults inherits L1+ options from a
// set L0 but stamps NoFilterPolicy, a NON-nil sentinel, onto every
// unset level, so a nil-guard after it can never fire), and the HLC
// block-property collector.
func mvccOptions() *pebble.Options {
	mvccSelfCheck()
	opts := &pebble.Options{
		Comparer:           mvccComparer,
		FormatMajorVersion: pebble.FormatNewest,
	}
	opts.Levels[0].FilterPolicy = bloom.FilterPolicy(10)
	opts.BlockPropertyCollectors = append(opts.BlockPropertyCollectors,
		func() pebble.BlockPropertyCollector {
			return sstable.NewBlockIntervalCollector(hlcBlockPropertyName, hlcIntervalMapper{}, nil)
		})
	opts.EnsureDefaults()
	mvccAssertInstalled(opts)
	return opts
}
