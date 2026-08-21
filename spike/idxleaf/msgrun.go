package idxleaf

import "encoding/binary"

// The message-run candidate.
//
// THE MODEL (one form, a design heuristic pending end-to-end
// measurement — no anchor below is treated as validation): a buffered
// parent accumulates C messages, then a drain delivers them over its
// F children; expected distinct children touched is touched(F, C)
// (density_test.go), so child COWs per delivered entry are
// touched(F, C)/C. At the leaf-parent level the children are leaves —
// that ratio is the leaf-COW rate the index tree's write volume
// follows. On-page arithmetic from the wire spec (4096-byte page, 12B
// header, 16B suffix bounds, 8B digest ≈ 4060B usable; a 22-byte
// separator costs ~31B across suffix heap, directory, and pointer
// array): the buffer gap is what the separator load leaves — at
// F≈100, roughly 900B ≈ 17 control-encoded messages — and the single
// sidecar adds ~76 more. C and F share the page, so C cannot be
// raised by encoding alone past the gap the fanout leaves: the
// STRUCTURAL lever is sidecar capacity (a chain of d spill pages
// scales the sidecar term by d), and any run-encoding factor
// multiplies only the share of C it applies to.
//
// WHERE DELTA ENCODING CAN APPLY: only where run bytes are written
// sorted in one pass — the sidecar run (REQ-format-buffer-sidecar:
// built at spill as a merged sorted run) and drain-time rebuilds. The
// IN-PAGE run is append-only arrival-order bytes under a key-sorted
// offset table (REQ-format-message-encoding), and delta-encoding it
// would turn every O(1) append into an O(run) re-encode — that
// candidate shape is retired here, at the design stage, on the append
// cost alone.
//
// MEASUREMENT (msgrun_test.go): the capacity factor is read from
// DISTINCT-BODY windows — one message per distinct logical key body
// over a contiguous range slice, the residency a real buffer window
// holds (versions of one key arrive thousands of batches apart, and
// a contiguous slice of the fully-versioned corpus overstates
// adjacent full-key repeats ~10x) — at the candidate's own unit, one
// sidecar page's run. The contiguous-versioned and root-mix windows
// are labeled brackets.
//
// VERDICT — retired as a standalone lever. At the sidecar-page unit
// the delta form's gain over the flat form is ~2% on the
// hash-scattered arm (header savings, not compression), net ~1.0x at
// root-mix, and 1.1-1.6x only on contract-shaped corpora; against
// that, a delta run trades the shipped zero-copy binary search
// (runSearch over borrowed page bytes) for a group seek plus
// up-to-groupTarget decode-and-copy per probe on every buffered
// descent that reaches a sidecar — an unpriced read regression on
// the read-dominated consumer. The codec survives only as an
// OPTIONAL in-situ element of the sidecar-chain structural design
// (chain pages are written sorted at spill, where the append
// objection does not apply), re-measured there or not at all.
type deltaRunCodec struct {
	groupTarget int
}

// Msg is one buffered message as the run codecs see it.
type Msg struct {
	Op       byte
	Key, Val []byte
}

// encode appends the run's wire form: [Count u16][Bytes u16] then
// groups — restarts every groupTarget messages carry the full key
// plus a 2-byte group-table slot (seekability parity at group
// granularity); the rest delta against their predecessor, all
// lengths uvarint. Prototype bounds: Count and Bytes are u16 and
// SILENTLY TRUNCATE past 65535 — callers keep runs page-scale.
func (c deltaRunCodec) encode(dst []byte, msgs []Msg) []byte {
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0) // run meta, patched below
	var prev []byte
	for i, m := range msgs {
		dst = append(dst, m.Op)
		if i%c.groupTarget == 0 {
			dst = binary.AppendUvarint(dst, uint64(len(m.Key)))
			dst = binary.AppendUvarint(dst, uint64(len(m.Val)))
			dst = append(dst, m.Key...)
			dst = append(dst, m.Val...)
			dst = append(dst, 0, 0) // group-table slot (accounting only; not a demonstrated seek path)
		} else {
			sh := sharedPrefix(prev, m.Key)
			dst = binary.AppendUvarint(dst, uint64(sh))
			dst = binary.AppendUvarint(dst, uint64(len(m.Key)-sh))
			dst = binary.AppendUvarint(dst, uint64(len(m.Val)))
			dst = append(dst, m.Key[sh:]...)
			dst = append(dst, m.Val...)
		}
		prev = m.Key
	}
	binary.LittleEndian.PutUint16(dst[start:], uint16(len(msgs)))
	binary.LittleEndian.PutUint16(dst[start+2:], uint16(len(dst)-start))
	return dst
}

// decode walks the run back out; the caller's sink receives each
// message with a key valid until the next call.
func (c deltaRunCodec) decode(run []byte, sink func(m Msg)) {
	n := int(binary.LittleEndian.Uint16(run))
	off := 4
	var kb []byte
	for i := 0; i < n; i++ {
		op := run[off]
		off++
		if i%c.groupTarget == 0 {
			kl, w := binary.Uvarint(run[off:])
			off += w
			vl, w := binary.Uvarint(run[off:])
			off += w
			kb = append(kb[:0], run[off:off+int(kl)]...)
			off += int(kl)
			sink(Msg{Op: op, Key: kb, Val: run[off : off+int(vl)]})
			off += int(vl) + 2 // group-table slot
		} else {
			sh, w := binary.Uvarint(run[off:])
			off += w
			un, w := binary.Uvarint(run[off:])
			off += w
			vl, w := binary.Uvarint(run[off:])
			off += w
			kb = append(kb[:int(sh)], run[off:off+int(un)]...)
			off += int(un)
			sink(Msg{Op: op, Key: kb, Val: run[off : off+int(vl)]})
			off += int(vl)
		}
	}
}

// flatBytes is the no-delta form at the same header discipline
// (uvarint lengths, no offset table): the baseline that separates
// "delta compression pays" from "uvarint beats u16" — the density
// gate compares the candidate against THIS, not only the shipped
// wire.
func flatBytes(msgs []Msg) int {
	n := 4
	for _, m := range msgs {
		n += 1 + uvarintLen(len(m.Key)) + uvarintLen(len(m.Val)) + len(m.Key) + len(m.Val)
	}
	return n
}

// controlBytes is the shipped wire's exact size for the same run:
// run meta + u16 offset per message + 5B header + key + val each
// (REQ-format-message-encoding).
func controlBytes(msgs []Msg) int {
	n := 4
	for _, m := range msgs {
		n += 2 + 5 + len(m.Key) + len(m.Val)
	}
	return n
}

func uvarintLen(v int) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func sharedPrefix(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}
