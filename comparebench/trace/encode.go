// Per-arm key encoders — kv-contract K2's two licensed routes, one
// function each, so the workload stays logical and every arm is
// charged exactly the bytes its engine's production encoding makes
// it carry.
//
//   - pando (byte-lex engine): bare bit-inverted fixed-width 12-byte
//     HLC suffix appended to the class-local logical key; keyspaces
//     are separate trees, so no class prefix rides the key.
//   - Pebble (comparator engine): protodb's production layout — one
//     shared keyspace with class prefixes, versioned keys framed
//     `logical ∥ 0x00 ∥ HLC(12B, plain BE) ∥ 0x0d` (mvcc.md §"Key
//     suffix"); the bespoke split comparer owns version ordering.
//
// Both encodings persist a 12-byte HLC core of wall(8B BE) ∥
// logical(4B BE); the trace clock is one counter carried in the wall
// field with logical zero.
package trace

import "encoding/binary"

// PandoSuffix appends the bare inverted 12-byte HLC suffix for ts.
// Inversion makes newer timestamps sort earlier under plain byte
// order — the byte-lex route to "latest version first".
func PandoSuffix(dst []byte, ts uint64) []byte {
	var s [12]byte
	binary.BigEndian.PutUint64(s[:8], ^ts)
	binary.BigEndian.PutUint32(s[8:], ^uint32(0))
	return append(dst, s[:]...)
}

// PandoKey encodes op for the pando arm: Logical ∥ invertedHLC for
// versioned keyspaces, Logical alone for plain ones. The keyspace
// maps to a tree (PandoTree), not to key bytes.
func PandoKey(dst []byte, op Op) []byte {
	dst = append(dst, op.Logical...)
	if op.KS.Versioned() {
		dst = PandoSuffix(dst, op.TS)
	}
	return dst
}

// PandoTree names the pando tree an op lands in.
func PandoTree(ks Keyspace) string {
	switch ks {
	case KSData:
		return "data"
	case KSIndex:
		return "index"
	case KSMeta:
		return "meta"
	case KSChg:
		return "chg"
	case KSIntent:
		return "intent"
	case KSTxn:
		return "txn"
	}
	panic("trace: unknown keyspace")
}

// Pebble framing constants (mvcc.md §"Key suffix"): sentinel + 12B
// plain HLC + trailing length byte. The suffix the comparer Splits
// off is HLC ∥ lenByte (13 bytes); the sentinel stays in the prefix.
const (
	PebbleVersionSentinel = 0x00
	PebbleVersionLenByte  = 0x0d
)

// PebblePrefix is the class prefix the merged-keyspace layout puts in
// front of a class-local logical key.
func PebblePrefix(ks Keyspace) string {
	switch ks {
	case KSData:
		return "doc/"
	case KSIndex:
		return "idx/"
	case KSMeta:
		return "meta/"
	case KSChg:
		return "c/"
	case KSIntent:
		return "intent/"
	case KSTxn:
		return "txn/"
	}
	panic("trace: unknown keyspace")
}

// Keyspaces enumerates every keyspace the trace can emit — the one
// canonical list consumers derive per-class tables from.
func Keyspaces() []Keyspace {
	return []Keyspace{KSData, KSIndex, KSMeta, KSChg, KSIntent, KSTxn}
}

// PebblePrefixEnd is the exclusive upper bound of a class's keyspan
// in the merged layout: the class prefix with its last byte
// incremented — derived, so a scan bound cannot drift from the
// prefix it bounds.
func PebblePrefixEnd(ks Keyspace) []byte {
	p := []byte(PebblePrefix(ks))
	p[len(p)-1]++
	return p
}

// PebbleKey encodes op for the Pebble arm: class prefix ∥ Logical,
// plus the version frame for versioned keyspaces.
func PebbleKey(dst []byte, op Op) []byte {
	dst = append(dst, PebblePrefix(op.KS)...)
	dst = append(dst, op.Logical...)
	if op.KS.Versioned() {
		dst = PebbleFrame(dst, op.TS)
	}
	return dst
}

// PebbleFrame appends the self-describing version frame for ts:
// 0x00 ∥ wall(8B BE) ∥ logical(4B BE) ∥ 0x0d.
func PebbleFrame(dst []byte, ts uint64) []byte {
	var s [14]byte
	s[0] = PebbleVersionSentinel
	binary.BigEndian.PutUint64(s[1:9], ts)
	binary.BigEndian.PutUint32(s[9:13], 0)
	s[13] = PebbleVersionLenByte
	return append(dst, s[:]...)
}

// PebbleBarePrefix appends the Split-safe bare logical bound for a
// versioned key: prefix ∥ logical ∥ 0x00. Under the split comparer an
// empty version suffix sorts before every version, so this is the
// inclusive lower bound of logical's version run (kv-contract K2) —
// the seek target for "newest version" scans and the SeekPrefixGE
// prefix for point reads.
func PebbleBarePrefix(dst []byte, ks Keyspace, logical []byte) []byte {
	dst = append(dst, PebblePrefix(ks)...)
	dst = append(dst, logical...)
	return append(dst, PebbleVersionSentinel)
}

// PandoDecodeVersioned splits a pando versioned key into its logical
// part and timestamp — the inverse of PandoKey for versioned
// keyspaces, kept beside the encoder so a frame change cannot leave
// a hand-inlined slice in an arm silently mis-slicing.
func PandoDecodeVersioned(k []byte) (logical []byte, ts uint64) {
	return k[:len(k)-12], ^binary.BigEndian.Uint64(k[len(k)-12 : len(k)-4])
}

// PebbleDecodeVersioned splits a framed Pebble versioned key into
// its class-local logical part and timestamp — the inverse of
// PebbleKey for versioned keyspaces.
func PebbleDecodeVersioned(ks Keyspace, k []byte) (logical []byte, ts uint64) {
	p := len(PebblePrefix(ks))
	return k[p : len(k)-14], binary.BigEndian.Uint64(k[len(k)-13 : len(k)-5])
}

// PebbleRangeSuffix returns the 13-byte Split-suffix (HLC ∥ length
// byte, no sentinel) for ts — the encoding RangeKeyMasking.Suffix
// and every point key's Split-suffix share.
func PebbleRangeSuffix(ts uint64) []byte {
	var s [13]byte
	binary.BigEndian.PutUint64(s[:8], ts)
	s[12] = PebbleVersionLenByte
	return append([]byte(nil), s[:]...)
}

// PebbleVersionedSeek builds the Pebble seek key for "newest version
// with ts' <= ts of logical": prefix ∥ logical ∥ frame(ts) — the
// reversed suffix comparator sorts versions newest-first, so a
// forward SeekGE from ts lands on the newest version at or below it
// (mvcc.md §"Snapshot reads").
func PebbleVersionedSeek(dst []byte, ks Keyspace, logical []byte, ts uint64) []byte {
	dst = append(dst, PebblePrefix(ks)...)
	dst = append(dst, logical...)
	return PebbleFrame(dst, ts)
}
