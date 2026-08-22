package file

import (
	"bytes"
	"testing"
)

// TestMetaRoundTrip pins the slot wire form and its self-check.
func TestMetaRoundTrip(t *testing.T) {
	m := Meta{Version: 1, UnitSize: 8192, Seq: 42, HighWater: 7,
		Root: 5, RPLHead: 9, RPLTail: 11, RPLHeadSkip: 3, Flags: FlagChecksums}
	buf := make([]byte, SlotSize)
	EncodeMeta(buf, m)
	got, ok := DecodeMeta(buf)
	if !ok || got != m {
		t.Fatalf("roundtrip: %+v ok=%v", got, ok)
	}
	// Torn at every byte: any single-byte damage fails the check.
	for i := 0; i < SlotSize; i++ {
		torn := bytes.Clone(buf)
		torn[i] ^= 0xff
		if _, ok := DecodeMeta(torn); ok {
			t.Fatalf("byte %d damage went undetected", i)
		}
	}
	// Truncated slots and foreign bytes decode invalid.
	if _, ok := DecodeMeta(buf[:SlotSize-1]); ok {
		t.Fatal("short slot decoded")
	}
	if _, ok := DecodeMeta(make([]byte, SlotSize)); ok {
		t.Fatal("zero slot decoded")
	}
}

// TestRecoverSelection: newest valid slot wins and its index is
// reported (the last-written slot — the next write targets the other);
// single-valid falls through; none is ErrNoValidMeta.
func TestRecoverSelection(t *testing.T) {
	mk := func(seq uint64) []byte {
		b := make([]byte, SlotSize)
		EncodeMeta(b, Meta{Version: 1, UnitSize: 4096, Seq: seq})
		return b
	}
	if m, slot, err := Recover(mk(3), mk(4)); err != nil || m.Seq != 4 || slot != 1 {
		t.Fatalf("got %v slot=%d %v", m.Seq, slot, err)
	}
	if m, slot, err := Recover(mk(5), mk(4)); err != nil || m.Seq != 5 || slot != 0 {
		t.Fatalf("got %v slot=%d %v", m.Seq, slot, err)
	}
	torn := mk(9)
	torn[20] ^= 1
	if m, slot, err := Recover(torn, mk(4)); err != nil || m.Seq != 4 || slot != 1 {
		t.Fatalf("torn A: got %v slot=%d %v", m.Seq, slot, err)
	}
	if _, _, err := Recover(torn, make([]byte, SlotSize)); err == nil {
		t.Fatal("no valid slot must error")
	}
}
