package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
)

func TestLeafGroupCountsPageTypes(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 2, Checksums: true}
	for _, l := range fullLeafLayouts() {
		t.Run(leafName(l), func(t *testing.T) {
			empty := make([]byte, cfg.PageSize)
			l.Build(cfg, empty, nil)
			counts, ok := LeafGroupCounts(cfg, empty, nil)
			if !ok || len(counts) != 0 {
				t.Fatalf("empty leaf: got (%v, %v), want ([], true)", counts, ok)
			}

			es := []Entry{
				{Key: []byte("ka1"), Val: []byte("v1")},
				{Key: []byte("ka2"), Val: []byte("v2")},
				{Key: []byte("kb1"), Val: []byte("v3")},
			}
			page := make([]byte, cfg.PageSize)
			if n := l.Build(cfg, page, es); n != len(es) {
				t.Fatalf("build consumed %d, want %d", n, len(es))
			}
			counts, ok = LeafGroupCounts(cfg, page, nil)
			if !ok || !bytes.Equal(counts, []uint8{2, 1}) {
				t.Fatalf("LeafGroupCounts = (%v, %v), want ([2 1], true)", counts, ok)
			}

			// Corrupt table geometry (Aux restart count overflows page) must return false.
			bad := bytes.Clone(page)
			le.PutUint16(bad[4:6], 5000)
			if got, ok := LeafGroupCounts(cfg, bad, counts[:0]); ok || got != nil {
				t.Fatalf("corrupt table accepted: (%v, %v)", got, ok)
			}
		})
	}

	for _, typ := range []byte{
		0x00,
		PageBranchPlain,
		PageBranchSegBase,
		PageBranchSegBuffer,
		PageOverflowHead,
		PageBufferSidecar,
		0x7f,
		0xff,
	} {
		page := make([]byte, cfg.PageSize)
		page[0] = typ
		if got, ok := LeafGroupCounts(cfg, page, []uint8{9}); ok || got != nil {
			t.Fatalf("type %#x: LeafGroupCounts = (%v, %v), want (nil, false)", typ, got, ok)
		}
	}
	if got, ok := LeafGroupCounts(cfg, make([]byte, headerSize-1), nil); ok || got != nil {
		t.Fatalf("short page: LeafGroupCounts = (%v, %v), want (nil, false)", got, ok)
	}
}

type fullLeaf interface {
	leaf
	Validate(c *Config, page []byte) error
	ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) error
	RemapExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error)
}

func fullLeafLayouts() []fullLeaf {
	return []fullLeaf{LeafInterleaved{}, LeafSegregated{}}
}

// assertAllLeafWalkersReject runs every read, skip, extent, and validation
// walker against a rotted leaf page and asserts each surfaces ErrStructure
// (never panicking and never silently returning wrong data).
func assertAllLeafWalkersReject(
	t *testing.T,
	cfg *Config,
	l fullLeaf,
	rotted []byte,
	probeKeys [][]byte,
	versionKey []byte,
	versionGroup int,
	checkExtWalks bool,
) {
	t.Helper()
	tc := func(KeyExtentRef, []byte) int { return 0 }

	if err := l.Validate(cfg, rotted); !errors.Is(err, ErrStructure) {
		t.Fatalf("Validate: got %v, want ErrStructure", err)
	}

	var kb []byte
	anySearchErr := false
	for _, k := range probeKeys {
		_, _, _, _, err := l.Search(cfg, rotted, k, &kb, tc)
		if err != nil {
			if !errors.Is(err, ErrStructure) {
				t.Fatalf("Search(%q): got %v, want ErrStructure", k, err)
			}
			anySearchErr = true
		}
	}
	if !anySearchErr {
		t.Fatalf("Search accepted every probe key %q without ErrStructure", probeKeys)
	}

	if err := l.DecodeGroup(cfg, rotted, versionGroup, &kb, func([]byte, []byte, *KeyExtentRef, *ExtentRef) {}); !errors.Is(err, ErrStructure) {
		t.Fatalf("DecodeGroup(%d): got %v, want ErrStructure", versionGroup, err)
	}

	if err := l.DecodeAll(cfg, rotted, &kb, func([]byte, []byte, *KeyExtentRef, *ExtentRef) {}); !errors.Is(err, ErrStructure) {
		t.Fatalf("DecodeAll: got %v, want ErrStructure", err)
	}

	if _, _, err := l.VersionRunEnd(cfg, rotted, versionGroup, versionKey); !errors.Is(err, ErrStructure) {
		t.Fatalf("VersionRunEnd(%d): got %v, want ErrStructure", versionGroup, err)
	}

	if checkExtWalks {
		if err := l.ExtentRefs(cfg, rotted, func(KeyExtentRef) {}, func(ExtentRef) {}); !errors.Is(err, ErrStructure) {
			t.Fatalf("ExtentRefs: got %v, want ErrStructure", err)
		}
		if _, err := l.RemapExtents(cfg, bytes.Clone(rotted), func(id UnitID) (UnitID, bool) { return id + 100, true }); !errors.Is(err, ErrStructure) {
			t.Fatalf("RemapExtents: got %v, want ErrStructure", err)
		}
	}
}

func TestLeafEntryHeaderGuardsMatrix(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 3, SuffixWidth: 4, InlineT: 32, Checksums: true}
	ve1 := ExtentRef{Page: 10, Len: 5000}
	ve2 := ExtentRef{Page: 20, Len: 6000}
	keOvf := KeyExtentRef{Page: 30, Len: 64}

	verKey := func(logical string, ver uint32) []byte {
		b := make([]byte, len(logical)+4)
		copy(b, logical)
		binary.BigEndian.PutUint32(b[len(logical):], ver)
		return b
	}

	k0 := verKey("acct/alpha", 1)
	k1 := verKey("acct/alpha", 2)
	k2 := verKey("acct/alpha", 3)
	k3 := verKey("acct/bravo", 4)
	k4 := verKey("acct/bravo", 5)

	es := []Entry{
		{Key: k0, Val: []byte("val-alpha-1")},
		{Key: k1, ValExt: &ve1},
		{Key: k2, Val: []byte("val-alpha-3")},
		{Key: k3, ValExt: &ve2},
		{Key: k4, Val: []byte("val-bravo-5")},
	}

	for _, l := range fullLeafLayouts() {
		t.Run(leafName(l), func(t *testing.T) {
			basePage := make([]byte, cfg.PageSize)
			if n := l.Build(cfg, basePage, es); n != len(es) {
				t.Fatalf("Build consumed %d, want %d", n, len(es))
			}
			if err := l.Validate(cfg, basePage); err != nil {
				t.Fatalf("baseline Validate: %v", err)
			}

			// Helper locating group j's restart metadata byte and entry header offsets.
			groupOffsets := func(p []byte, j int) (metaCntOff, restartHdrOff, delta1HdrOff int) {
				if l.Type() == PageLeafInterleaved {
					base := cfg.contentEnd() - restartSize*(j+1)
					off := int(le.Uint16(p[base:]))
					kl := int(le.Uint16(p[off+1:]))
					vl := int(le.Uint32(p[off+3:]))
					pos := off + 7 + kl
					if p[off]&entryKeyExt != 0 {
						pos += keyExtSize
					}
					pos += vl
					return base + 2, off, pos
				}
				_, _, lim, _, _, ok := segLeafTable(cfg, p)
				if !ok {
					t.Fatal("segLeafTable failed")
				}
				base := lim + restartSize*j
				off := int(le.Uint16(p[base:]))
				kl := int(le.Uint16(p[off+1:]))
				return base + 2, off, off + 5 + kl
			}

			t.Run("restart-count-zero", func(t *testing.T) {
				// Specifically guards against LeafSegregated concatenating sibling
				// delta values into the restart entry when RestartMeta[0].Count == 0.
				rot := bytes.Clone(basePage)
				cntOff, _, _ := groupOffsets(rot, 0)
				rot[cntOff] = 0

				var kb []byte
				v, _, _, found, err := l.Search(cfg, rot, k0, &kb, nil)
				if !errors.Is(err, ErrStructure) || found || v != nil {
					t.Fatalf("Search(k0) on cnt==0: got (val=%q, found=%v, err=%v), want ErrStructure", v, found, err)
				}
				assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{k0, k1, k2}, k0, 0, true)
			})

			for _, badFlag := range []struct {
				name string
				flag byte
			}{
				{"missing-restart-bit", 0x00},
				{"unknown-bit-0x08", entryRestart | 0x08},
				{"unknown-bit-0x80", entryRestart | 0x80},
				{"non-singleton-key-ext", entryRestart | entryKeyExt},
			} {
				t.Run("restart-"+badFlag.name, func(t *testing.T) {
					rot := bytes.Clone(basePage)
					_, rOff, _ := groupOffsets(rot, 0)
					rot[rOff] = badFlag.flag
					assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{k0, k1, k2}, k0, 0, true)
				})
			}

			for _, badDelta := range []struct {
				name string
				flag byte
			}{
				{"delta-key-ext", entryKeyExt},
				{"delta-key-and-val-ext", entryKeyExt | entryValExt},
				{"delta-restart-bit", entryRestart},
				{"delta-unknown-bit-0x08", 0x08},
				{"delta-unknown-bit-0x80", 0x80},
			} {
				t.Run(badDelta.name, func(t *testing.T) {
					rot := bytes.Clone(basePage)
					_, _, d1Off := groupOffsets(rot, 0)
					rot[d1Off] = badDelta.flag
					// Probe both k1 (the rotted delta) and k2 (requiring Search to skip past k1).
					assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{k1, k2}, k0, 0, true)

					var kb []byte
					if _, _, _, _, err := l.Search(cfg, rot, k1, &kb, nil); !errors.Is(err, ErrStructure) {
						t.Fatalf("Search(k1) accepted %s: %v", badDelta.name, err)
					}
					if _, _, _, _, err := l.Search(cfg, rot, k2, &kb, nil); !errors.Is(err, ErrStructure) {
						t.Fatalf("Search(k2) skipped past %s without ErrStructure: %v", badDelta.name, err)
					}
				})
			}

			t.Run("restart-valext-bad-length", func(t *testing.T) {
				for _, badLen := range []int{0, valExtSize - 1, valExtSize + 1} {
					t.Run(fmt.Sprintf("len-%d", badLen), func(t *testing.T) {
						rot := bytes.Clone(basePage)
						_, rOff, d1Off := groupOffsets(rot, 1) // group 1's restart (k3) has ValExt
						if l.Type() == PageLeafInterleaved {
							le.PutUint32(rot[rOff+3:], uint32(badLen))
						} else {
							voff := int(le.Uint16(rot[rOff+3:]))
							le.PutUint16(rot[d1Off+5:], uint16(voff+badLen))
						}
						assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{k3, k4}, k3, 1, true)
						// Also verify VersionRunEnd rejects when logical key does NOT match group 1's restart!
						if _, _, err := l.VersionRunEnd(cfg, rot, 1, k0); !errors.Is(err, ErrStructure) {
							t.Fatalf("VersionRunEnd(non-matching key) accepted bad restart valExt len %d: %v", badLen, err)
						}
					})
				}
			})

			t.Run("delta-valext-bad-length", func(t *testing.T) {
				for _, badLen := range []int{0, valExtSize - 1, valExtSize + 1} {
					t.Run(fmt.Sprintf("len-%d", badLen), func(t *testing.T) {
						rot := bytes.Clone(basePage)
						_, _, d1Off := groupOffsets(rot, 0) // group 0's delta 1 (k1) has ValExt
						if l.Type() == PageLeafInterleaved {
							le.PutUint32(rot[d1Off+5:], uint32(badLen))
						} else {
							kl1 := int(le.Uint16(rot[d1Off+3:]))
							d2Off := d1Off + 7 + kl1
							voff1 := int(le.Uint16(rot[d1Off+5:]))
							le.PutUint16(rot[d2Off+5:], uint16(voff1+badLen))
						}
						assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{k1, k2}, k0, 0, true)
						var kb []byte
						if _, _, _, _, err := l.Search(cfg, rot, k1, &kb, nil); !errors.Is(err, ErrStructure) {
							t.Fatalf("Search(k1) accepted delta valExt len %d: %v", badLen, err)
						}
						if _, _, _, _, err := l.Search(cfg, rot, k2, &kb, nil); !errors.Is(err, ErrStructure) {
							t.Fatalf("Search(k2) skipped delta valExt len %d: %v", badLen, err)
						}
					})
				}
			})

			t.Run("delta-shared-exceeds-predecessor", func(t *testing.T) {
				rot := bytes.Clone(basePage)
				_, _, d1Off := groupOffsets(rot, 0)
				le.PutUint16(rot[d1Off+1:], 999)
				assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{k1, k2}, k0, 0, true)
			})

			if l.Type() == PageLeafSegregated {
				t.Run("segregated-voff-inversion", func(t *testing.T) {
					rot := bytes.Clone(basePage)
					_, rOff, d1Off := groupOffsets(rot, 0)
					voff0 := int(le.Uint16(rot[rOff+3:]))
					le.PutUint16(rot[d1Off+5:], uint16(voff0-1))
					assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{k0, k1, k2}, k0, 0, true)
				})

				t.Run("segregated-keyext-valext-combined-bad-slot", func(t *testing.T) {
					ovfKey := append(bytes.Repeat([]byte("x"), 48), []byte{0, 0, 0, 1}...)
					ovfPage := make([]byte, cfg.PageSize)
					ovfEntries := []Entry{
						{Key: ovfKey, KeyExt: &keOvf, ValExt: &ve1},
						{Key: verKey("zzzz/tail", 1), Val: []byte("after")},
					}
					if n := l.Build(cfg, ovfPage, ovfEntries); n != 2 {
						t.Fatalf("Build consumed %d, want 2", n)
					}
					if err := l.Validate(cfg, ovfPage); err != nil {
						t.Fatalf("baseline ovf Validate: %v", err)
					}
					// Bloating group 1's restart VOff by +1 makes group 0's combined
					// KeyExt+ValExt slot 29 bytes instead of keyExtSize+valExtSize (28).
					rot := bytes.Clone(ovfPage)
					_, r0Off, _ := groupOffsets(rot, 0)
					_, r1Off, _ := groupOffsets(rot, 1)
					voff0 := int(le.Uint16(rot[r0Off+3:]))
					le.PutUint16(rot[r1Off+3:], uint16(voff0+keyExtSize+valExtSize+1))
					assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{ovfKey}, ovfKey, 0, true)
				})

				t.Run("segregated-keyext-only-overlapping-next-voff", func(t *testing.T) {
					// flags == entryRestart|entryKeyExt (0x05, inline empty value):
					// shrinking group 1's VOff to voff0+keyExtSize-1 overlaps the 12B
					// KeyExt slot while remaining < lim. Even a non-matching probe
					// (cmp != 0) landing on group 0 must reject with ErrStructure.
					ovfKey := append(bytes.Repeat([]byte("m"), 48), []byte{0, 0, 0, 1}...)
					tailKey := verKey("zzzz/tail", 1)
					ovfPage := make([]byte, cfg.PageSize)
					ovfEntries := []Entry{
						{Key: ovfKey, KeyExt: &keOvf, Val: nil},
						{Key: tailKey, Val: []byte("after-1234567890")},
					}
					if n := l.Build(cfg, ovfPage, ovfEntries); n != 2 {
						t.Fatalf("Build consumed %d, want 2", n)
					}
					if err := l.Validate(cfg, ovfPage); err != nil {
						t.Fatalf("baseline keyext-only Validate: %v", err)
					}
					rot := bytes.Clone(ovfPage)
					_, r0Off, _ := groupOffsets(rot, 0)
					_, r1Off, _ := groupOffsets(rot, 1)
					voff0 := int(le.Uint16(rot[r0Off+3:]))
					le.PutUint16(rot[r1Off+3:], uint16(voff0+keyExtSize-1))
					nonMatchProbe := verKey("n/between", 1) // ovfKey < nonMatchProbe < tailKey -> lands on group 0 with cmp < 0
					var kb []byte
					if _, _, _, _, err := l.Search(cfg, rot, nonMatchProbe, &kb, func(KeyExtentRef, []byte) int { return 0 }); !errors.Is(err, ErrStructure) {
						t.Fatalf("Search(non-matching probe) accepted overlapping KeyExt-only slot: %v", err)
					}
					assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{nonMatchProbe, ovfKey}, ovfKey, 0, true)
				})
			}
		})
	}
}

func TestHeaderReservedZeroAndSidecarGuards(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: 8, BufferFence: true, SpillDepth: 2, Checksums: true}

	t.Run("sidecar-header-bytes-1..11", func(t *testing.T) {
		bb := BranchBuffered{}
		emptySide := make([]byte, cfg.PageSize)
		InitSidecar(cfg, emptySide)

		base := make([]byte, cfg.PageSize)
		InitSidecar(cfg, base)
		if !runAppend(base, sidecarRunLo, cfg.contentEnd(), Msg{Op: 1, Key: []byte("k1"), Val: []byte("v1")}) {
			t.Fatal("runAppend failed")
		}
		if err := ValidateSidecarMessages(cfg, base, nil); err != nil {
			t.Fatalf("baseline ValidateSidecarMessages: %v", err)
		}

		branchPage := make([]byte, cfg.PageSize)
		if n := bb.Build(cfg, branchPage, []Sep{{Key: []byte("m"), Ptr: 2}}, 1); n != 1 {
			t.Fatalf("Build branch: %d", n)
		}
		if ok, err := bb.SetSidecar(cfg, branchPage, emptySide, 99); err != nil || !ok {
			t.Fatalf("SetSidecar: (%v, %v)", ok, err)
		}

		if !SidecarHeaderOK(base) || SidecarHeaderOK(base[:headerSize-1]) {
			t.Fatal("SidecarHeaderOK baseline mismatch")
		}

		var sc Scratch
		for idx := 1; idx < headerSize; idx++ {
			for _, mask := range []byte{0x01, 0x80, 0xff} {
				rot := bytes.Clone(base)
				rot[idx] ^= mask
				if SidecarHeaderOK(rot) {
					t.Fatalf("side[%d]=%#x: SidecarHeaderOK returned true", idx, rot[idx])
				}
				if err := ValidateSidecarMessages(cfg, rot, nil); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: ValidateSidecarMessages(nil) got %v, want ErrStructure", idx, rot[idx], err)
				}
				if err := ValidateSidecarMessages(cfg, rot, func(Msg) error { return nil }); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: ValidateSidecarMessages got %v, want ErrStructure", idx, rot[idx], err)
				}
				if _, err := SidecarCount(cfg, rot); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: SidecarCount got %v, want ErrStructure", idx, rot[idx], err)
				}
				if _, err := SidecarAt(cfg, rot, 0); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: SidecarAt got %v, want ErrStructure", idx, rot[idx], err)
				}
				if _, _, _, err := SidecarSeek(cfg, rot, 1, []byte("k1"), nil, nil, nil); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: SidecarSeek got %v, want ErrStructure", idx, rot[idx], err)
				}
				if _, _, err := SidecarRead(cfg, rot, []byte("k1")); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: SidecarRead got %v, want ErrStructure", idx, rot[idx], err)
				}
				rotEmpty := bytes.Clone(emptySide)
				if !SetSidecarNext(rotEmpty, 555) || SidecarNext(rotEmpty) != 555 {
					t.Fatal("baseline SetSidecarNext failed")
				}
				rotEmpty[idx] ^= mask
				if got := SidecarNext(rotEmpty); got != 0 {
					t.Fatalf("side[%d]=%#x: SidecarNext = %d, want 0", idx, rotEmpty[idx], got)
				}
				snapEmpty := bytes.Clone(rotEmpty)
				if SetSidecarNext(rotEmpty, 777) || !bytes.Equal(rotEmpty, snapEmpty) {
					t.Fatalf("side[%d]=%#x: SetSidecarNext accepted malformed sidecar header", idx, rotEmpty[idx])
				}
				unlinkedBranch := make([]byte, cfg.PageSize)
				bb.Build(cfg, unlinkedBranch, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
				if _, err := bb.SetSidecar(cfg, unlinkedBranch, rotEmpty, 99); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: SetSidecar got %v, want ErrStructure", idx, rotEmpty[idx], err)
				}
				if _, err := bb.SpillMessage(cfg, bytes.Clone(branchPage), bytes.Clone(rot), &sc, Msg{Op: 1, Key: []byte("k2"), Val: []byte("v2")}); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: SpillMessage got %v, want ErrStructure", idx, rot[idx], err)
				}
				if _, err := bb.MergedRun(cfg, branchPage, []ChainPage{{ID: 99, Buf: rot}}, &sc, nil); !errors.Is(err, ErrStructure) {
					t.Fatalf("side[%d]=%#x: MergedRun got %v, want ErrStructure", idx, rot[idx], err)
				}
			}
		}
	})

	t.Run("0x01-leaf-interleaved-reserved", func(t *testing.T) {
		l := LeafInterleaved{}
		p := make([]byte, cfg.PageSize)
		l.Build(cfg, p, []Entry{{Key: []byte("abcdefgh12345678"), Val: []byte("v")}})
		if err := l.Validate(cfg, p); err != nil {
			t.Fatal(err)
		}
		padOff := cfg.contentEnd() - restartSize + 3
		for _, off := range []int{1, 8, 9, padOff} {
			rot := bytes.Clone(p)
			rot[off] = 1
			if err := l.Validate(cfg, rot); !errors.Is(err, ErrStructure) {
				t.Fatalf("0x01 byte %d non-zero accepted: %v", off, err)
			}
		}
	})

	t.Run("0x02-leaf-segregated-reserved", func(t *testing.T) {
		l := LeafSegregated{}
		p := make([]byte, cfg.PageSize)
		l.Build(cfg, p, []Entry{{Key: []byte("abcdefgh12345678"), Val: []byte("v")}})
		if err := l.Validate(cfg, p); err != nil {
			t.Fatal(err)
		}
		_, _, lim, _, _, ok := segLeafTable(cfg, p)
		if !ok {
			t.Fatal("segLeafTable")
		}
		for _, off := range []int{1, lim + 3} {
			rot := bytes.Clone(p)
			rot[off] = 1
			if err := l.Validate(cfg, rot); !errors.Is(err, ErrStructure) {
				t.Fatalf("0x02 byte %d non-zero accepted: %v", off, err)
			}
		}
	})

	t.Run("0x03-branch-plain-reserved", func(t *testing.T) {
		b := BranchPlain{}
		p := make([]byte, cfg.PageSize)
		b.Build(cfg, p, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
		if err := b.Validate(cfg, p); err != nil {
			t.Fatal(err)
		}
		for _, off := range []int{1, 4, 5, 10, 11} {
			rot := bytes.Clone(p)
			rot[off] = 1
			if err := b.Validate(cfg, rot); !errors.Is(err, ErrStructure) {
				t.Fatalf("0x03 byte %d non-zero accepted: %v", off, err)
			}
		}
	})

	t.Run("0x04-branch-segregated-reserved", func(t *testing.T) {
		b := BranchSegregated{}
		p := make([]byte, cfg.PageSize)
		b.Build(cfg, p, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
		if err := b.Validate(cfg, p); err != nil {
			t.Fatal(err)
		}
		for _, off := range []int{1, 8, 9, 10, 11} {
			rot := bytes.Clone(p)
			rot[off] = 1
			if err := b.Validate(cfg, rot); !errors.Is(err, ErrStructure) {
				t.Fatalf("0x04 byte %d non-zero accepted: %v", off, err)
			}
		}
	})

	t.Run("0x05-branch-buffered-reserved", func(t *testing.T) {
		b := BranchBuffered{}
		p := make([]byte, cfg.PageSize)
		b.Build(cfg, p, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
		if err := b.Validate(cfg, p); err != nil {
			t.Fatal(err)
		}
		for _, mask := range []byte{0x10, 0x20, 0x40, 0x80} {
			rot := bytes.Clone(p)
			rot[1] |= mask
			if err := b.Validate(cfg, rot); !errors.Is(err, ErrStructure) {
				t.Fatalf("0x05 flags mask %#x accepted: %v", mask, err)
			}
		}
		for _, off := range []int{8, 9, 10, 11} {
			rot := bytes.Clone(p)
			rot[off] = 1
			if err := b.Validate(cfg, rot); !errors.Is(err, ErrStructure) {
				t.Fatalf("0x05 byte %d non-zero accepted: %v", off, err)
			}
		}
	})
}

func TestBranchBufferedFenceLinkAndSinglePassValidateRun(t *testing.T) {
	bb := BranchBuffered{}

	t.Run("spill-depth-zero-rejects-linked-flag", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, BufferFence: true, SpillDepth: 0, Checksums: true}
		p := make([]byte, cfg.PageSize)
		bb.Build(cfg, p, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
		if err := bb.Validate(cfg, p); err != nil {
			t.Fatal(err)
		}

		// Link the page under SpillDepth: 1, then validate under SpillDepth: 0.
		cfgLinked := *cfg
		cfgLinked.SpillDepth = 1
		side := make([]byte, cfg.PageSize)
		InitSidecar(&cfgLinked, side)
		linked := bytes.Clone(p)
		if ok, err := bb.SetSidecar(&cfgLinked, linked, side, 42); err != nil || !ok {
			t.Fatalf("SetSidecar: (%v, %v)", ok, err)
		}
		if err := bb.Validate(&cfgLinked, linked); err != nil {
			t.Fatalf("valid under SpillDepth=1: %v", err)
		}
		if err := bb.Validate(cfg, linked); !errors.Is(err, ErrStructure) {
			t.Fatalf("SpillDepth=0 accepted linked branch: %v", err)
		}
	})

	t.Run("fence-armed-and-coverage-invariants", func(t *testing.T) {
		// Unfenced configuration must reject flagFenceArmed.
		cfgUnfenced := &Config{PageSize: 4096, BufferFence: false, SpillDepth: 1, Checksums: true}
		unfenced := make([]byte, cfgUnfenced.PageSize)
		bb.Build(cfgUnfenced, unfenced, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
		unfenced[1] |= flagFenceArmed
		if err := bb.Validate(cfgUnfenced, unfenced); !errors.Is(err, ErrStructure) {
			t.Fatalf("unfenced armed accepted: %v", err)
		}

		// Fenced, unlinked, empty buffer must reject flagFenceArmed.
		cfg := &Config{PageSize: 4096, BufferFence: true, SpillDepth: 1, Checksums: true}
		empty := make([]byte, cfg.PageSize)
		bb.Build(cfg, empty, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
		empty[1] |= flagFenceArmed
		if err := bb.Validate(cfg, empty); !errors.Is(err, ErrStructure) {
			t.Fatalf("fenced unlinked cnt==0 armed accepted: %v", err)
		}

		// Fenced, linked, cnt==0 allows armed both false and true.
		side := make([]byte, cfg.PageSize)
		InitSidecar(cfg, side)
		linkedEmpty := make([]byte, cfg.PageSize)
		bb.Build(cfg, linkedEmpty, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
		if ok, err := bb.SetSidecar(cfg, linkedEmpty, side, 77); err != nil || !ok {
			t.Fatalf("SetSidecar: (%v, %v)", ok, err)
		}
		if err := bb.Validate(cfg, linkedEmpty); err != nil {
			t.Fatalf("linked empty unarmed rejected: %v", err)
		}
		linkedArmed := bytes.Clone(linkedEmpty)
		lg, lok, lerr := bufGeometry(cfg, linkedArmed)
		if lerr != nil || !lok {
			t.Fatalf("bufGeometry: (%v, %v)", lok, lerr)
		}
		fenceWiden(linkedArmed, lg.fenceOff(), []byte("sidecar-key"))
		if err := bb.Validate(cfg, linkedArmed); err != nil {
			t.Fatalf("linked empty armed rejected: %v", err)
		}

		// Fenced, cnt > 0 (both cnt == 1 and cnt == 3): must be armed and cover [firstKey, lastKey].
		for _, msgs := range [][]Msg{
			{{Op: 1, Key: []byte("key/0200"), Val: []byte("v1")}},
			{
				{Op: 1, Key: []byte("key/0100"), Val: []byte("v1")},
				{Op: 1, Key: []byte("key/0200"), Val: []byte("v2")},
				{Op: 2, Key: []byte("key/0300")},
			},
		} {
			p := make([]byte, cfg.PageSize)
			bb.Build(cfg, p, []Sep{{Key: []byte("m"), Ptr: 2}}, 1)
			for _, m := range msgs {
				ok, err := bb.AppendMessage(cfg, p, m)
				if err != nil || !ok {
					t.Fatalf("AppendMessage: (%v, %v)", ok, err)
				}
			}
			if err := bb.Validate(cfg, p); err != nil {
				t.Fatalf("baseline cnt=%d Validate: %v", len(msgs), err)
			}

			// Unarming a non-empty fenced buffer must fail Validate.
			unarmed := bytes.Clone(p)
			unarmed[1] &^= flagFenceArmed
			if err := bb.Validate(cfg, unarmed); !errors.Is(err, ErrStructure) {
				t.Fatalf("cnt=%d unarmed accepted: %v", len(msgs), err)
			}

			g, ok, err := bufGeometry(cfg, p)
			if err != nil || !ok {
				t.Fatalf("bufGeometry: (%v, %v)", ok, err)
			}
			fb := g.fenceOff()

			// Raise minFence above firstKey -> must fail Validate.
			badMin := bytes.Clone(p)
			badMin[fb] = 8
			copy(badMin[fb+2:fb+10], []byte("key/0250"))
			if len(msgs) == 1 {
				badMin[fb+1] = 8
				copy(badMin[fb+2+fenceLen:fb+2+fenceLen+8], []byte("key/0300"))
			}
			if err := bb.Validate(cfg, badMin); !errors.Is(err, ErrStructure) {
				t.Fatalf("cnt=%d minFence > firstKey accepted: %v", len(msgs), err)
			}

			// Lower maxFence below lastKey -> must fail Validate.
			badMax := bytes.Clone(p)
			badMax[fb+1] = 8
			copy(badMax[fb+2+fenceLen:fb+2+fenceLen+8], []byte("key/0150"))
			if len(msgs) == 1 {
				badMax[fb] = 8
				copy(badMax[fb+2:fb+10], []byte("key/0100"))
			}
			if err := bb.Validate(cfg, badMax); !errors.Is(err, ErrStructure) {
				t.Fatalf("cnt=%d maxFence < lastKey accepted: %v", len(msgs), err)
			}
		}
	})

	t.Run("validateRun-right-sized-tiers-and-single-pass-check", func(t *testing.T) {
		sentinel := errors.New("bad message op")

		// Tier 0: cnt == 0 with non-zero used rejected.
		cfg4 := &Config{PageSize: 4096, Checksums: true}
		side0 := make([]byte, cfg4.PageSize)
		InitSidecar(cfg4, side0)
		hi4 := cfg4.contentEnd()
		le.PutUint16(side0[hi4-2:], 1)
		if err := ValidateSidecarMessages(cfg4, side0, nil); !errors.Is(err, ErrStructure) {
			t.Fatalf("cnt==0 used==1 accepted: %v", err)
		}

		// Tier 1: cnt == 1 fast path (off != 0, trailing slack n != used, and callback check).
		side1 := make([]byte, cfg4.PageSize)
		InitSidecar(cfg4, side1)
		if !runAppend(side1, sidecarRunLo, hi4, Msg{Op: 7, Key: []byte("only"), Val: []byte("v")}) {
			t.Fatal("runAppend failed")
		}
		var seen1 []string
		err := ValidateSidecarMessages(cfg4, side1, func(m Msg) error {
			seen1 = append(seen1, string(m.Key))
			if m.Op == 7 {
				return sentinel
			}
			return nil
		})
		if !errors.Is(err, sentinel) || len(seen1) != 1 || seen1[0] != "only" {
			t.Fatalf("cnt==1 check: err=%v seen=%v", err, seen1)
		}
		badOff1 := bytes.Clone(side1)
		le.PutUint16(badOff1[hi4-6:], 1)
		if err := ValidateSidecarMessages(cfg4, badOff1, func(Msg) error { return sentinel }); !errors.Is(err, ErrStructure) {
			t.Fatalf("cnt==1 off==1: got %v, want ErrStructure", err)
		}
		badUsed1 := bytes.Clone(side1)
		le.PutUint16(badUsed1[hi4-2:], le.Uint16(badUsed1[hi4-2:])+1)
		if err := ValidateSidecarMessages(cfg4, badUsed1, nil); !errors.Is(err, ErrStructure) {
			t.Fatalf("cnt==1 trailing slack accepted: %v", err)
		}

		// Tier 2 (used <= UnitSize) & Tier 3 (used > UnitSize on 16 KiB frame).
		for _, pageSize := range []int{4096, 16384} {
			t.Run(fmt.Sprintf("page-%d", pageSize), func(t *testing.T) {
				cfg := &Config{PageSize: pageSize, BufferFence: true, SpillDepth: 1, Checksums: true}
				side := make([]byte, cfg.PageSize)
				InitSidecar(cfg, side)
				valSize := 120
				wantCount := 10
				if pageSize == 16384 {
					valSize = 600
					wantCount = 12 // 12 * ~615 B > 7300 B > UnitSize (4096) -> exercises validateRunLarge
				}
				// Insert out of key order so physical record order != sorted table order.
				for i := wantCount - 1; i >= 0; i-- {
					op := uint8(1)
					if i == 3 || i == 7 {
						op = 99
					}
					k := []byte(fmt.Sprintf("k-%04d", i))
					if !runAppend(side, sidecarRunLo, cfg.contentEnd(), Msg{Op: op, Key: k, Val: bytes.Repeat([]byte{'v'}, valSize)}) {
						t.Fatalf("runAppend(%d) failed", i)
					}
				}
				_, used := runMeta(side, cfg.contentEnd())
				if pageSize == 16384 && used <= UnitSize {
					t.Fatalf("expected used > UnitSize, got %d", used)
				}

				var visited []string
				err := ValidateSidecarMessages(cfg, side, func(m Msg) error {
					visited = append(visited, string(m.Key))
					if m.Op == 99 {
						return fmt.Errorf("%w: %s", sentinel, m.Key)
					}
					return nil
				})
				// Callback stops at the first message error in sorted table order (k-0003, the 4th sorted key),
				// while validateRun continues verifying the remaining layout offsets.
				wantVisited := []string{"k-0000", "k-0001", "k-0002", "k-0003"}
				if !errors.Is(err, sentinel) || len(visited) != len(wantVisited) {
					t.Fatalf("ValidateSidecarMessages: err=%v visited=%v", err, visited)
				}
				for idx, wk := range wantVisited {
					if visited[idx] != wk {
						t.Fatalf("visited[%d] = %q, want %q", idx, visited[idx], wk)
					}
				}
				// Layout corruption later in the table (swapping sorted offsets of k-0008 and k-0009)
				// must still take precedence over an earlier message-op check error!
				swapped := bytes.Clone(side)
				hi := cfg.contentEnd()
				off8 := le.Uint16(swapped[hi-4-2*9:])
				off9 := le.Uint16(swapped[hi-4-2*10:])
				le.PutUint16(swapped[hi-4-2*9:], off9)
				le.PutUint16(swapped[hi-4-2*10:], off8)
				if err := ValidateSidecarMessages(cfg, swapped, func(Msg) error { return sentinel }); !errors.Is(err, ErrStructure) {
					t.Fatalf("layout error lost precedence to message check: %v", err)
				}
			})
		}
	})
}

func TestOverflowSuffixBoundsNodeRecompute(t *testing.T) {
	emptyMin := [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	emptyMax := [8]byte{}
	fullMin := [8]byte{}
	fullMax := [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	oracleBounds := func(cfg *Config, fullKeys [][]byte) (mn, mx [8]byte) {
		mn, mx = emptyMin, emptyMax
		for _, k := range fullKeys {
			var reg [8]byte
			if !boundRegion(cfg, k, &reg) {
				continue
			}
			if bytes.Compare(reg[:], mn[:]) < 0 {
				mn = reg
			}
			if bytes.Compare(reg[:], mx[:]) > 0 {
				mx = reg
			}
		}
		return mn, mx
	}

	for _, l := range fullLeafLayouts() {
		t.Run(leafName(l), func(t *testing.T) {
			// Case 1: T < L < W -> key carries no suffix; Build and RecomputeSuffixBounds
			// keep exact empty [0xFF..FF, 0x00..00] with zero KeyTail calls.
			t.Run("case1-no-suffix-ovf-key", func(t *testing.T) {
				cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 48, SuffixWidth: 72, Checksums: true}
				full := bytes.Repeat([]byte{'a'}, 60) // 48 < 60 < 72
				ke := KeyExtentRef{Page: 11, Len: uint32(len(full))}
				resident := Entry{Key: full[:cfg.InlineT], KeyExt: &ke, Val: []byte("v")}

				page := make([]byte, cfg.PageSize)
				if n := l.Build(cfg, page, []Entry{resident}); n != 1 {
					t.Fatalf("Build: %d", n)
				}
				mn, mx := SuffixBounds(cfg, page)
				if mn != emptyMin || mx != emptyMax {
					t.Fatalf("Build Case 1 bounds = [%x, %x], want empty", mn, mx)
				}
				calls := 0
				err := RecomputeSuffixBounds(cfg, page, []Entry{resident}, func(KeyExtentRef) ([]byte, error) {
					calls++
					return full[cfg.InlineT:], nil
				})
				if err != nil || calls != 0 {
					t.Fatalf("RecomputeSuffixBounds Case 1: err=%v calls=%d", err, calls)
				}
				mn, mx = SuffixBounds(cfg, page)
				if mn != emptyMin || mx != emptyMax {
					t.Fatalf("after Recompute Case 1 bounds = [%x, %x], want empty", mn, mx)
				}
			})

			// Case 2: L >= W && S+B <= R -> bound region lies wholly inside resident Key[:T];
			// Build computes exact bounds directly and RecomputeSuffixBounds performs 0 KeyTail calls.
			t.Run("case2-resident-suffix-region", func(t *testing.T) {
				cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 64, SuffixWidth: 24, Checksums: true}
				// L = 72, W = 24 -> S = 48, B = 8 -> S+B = 56 <= 64 (wholly resident!).
				full1 := make([]byte, 72)
				copy(full1, bytes.Repeat([]byte{'k'}, 48))
				copy(full1[48:56], []byte{0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0})
				copy(full1[56:], bytes.Repeat([]byte{0xee}, 16))
				ke1 := KeyExtentRef{Page: 21, Len: uint32(len(full1))}
				e1 := Entry{Key: full1[:cfg.InlineT], KeyExt: &ke1, Val: []byte("v1")}

				page := make([]byte, cfg.PageSize)
				if n := l.Build(cfg, page, []Entry{e1}); n != 1 {
					t.Fatalf("Build: %d", n)
				}
				wantMin, wantMax := oracleBounds(cfg, [][]byte{full1})
				mn, mx := SuffixBounds(cfg, page)
				if mn != wantMin || mx != wantMax {
					t.Fatalf("Build Case 2 bounds = [%x, %x], want [%x, %x]", mn, mx, wantMin, wantMax)
				}
				calls := 0
				err := RecomputeSuffixBounds(cfg, page, []Entry{e1}, func(KeyExtentRef) ([]byte, error) {
					calls++
					return full1[cfg.InlineT:], nil
				})
				if err != nil || calls != 0 {
					t.Fatalf("RecomputeSuffixBounds Case 2: err=%v calls=%d", err, calls)
				}
			})

			// Cases 3 & 4 across W < 8 (W=6, zero-padded) and W >= 8 (W=8, W=12):
			// straddling cut T (Case 3) and wholly in extent tail (Case 4), mixed with inline keys.
			for _, w := range []int{6, 8, 12} {
				t.Run(fmt.Sprintf("case3-and-case4-w%d", w), func(t *testing.T) {
					cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 64, SuffixWidth: w, Checksums: true}
					b := min(w, 8)
					tails := map[UnitID][]byte{}

					// Case 3: S = 64 - 3 = 61 < 64, S + B = 61 + b > 64 -> straddles cut 64!
					l3 := 61 + w
					full3 := make([]byte, l3)
					copy(full3, bytes.Repeat([]byte{'c'}, 61))
					suf3 := []byte{0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd}[:w]
					copy(full3[61:], suf3)
					ke3 := KeyExtentRef{Page: 31, Len: uint32(l3)}
					tails[31] = bytes.Clone(full3[cfg.InlineT:])

					// Case 4: S = 80 >= 64 -> suffix wholly inside extent tail!
					l4 := 80 + w
					full4 := make([]byte, l4)
					copy(full4, bytes.Repeat([]byte{'m'}, 80))
					suf4 := []byte{0x71, 0x72, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x11, 0x22, 0x33, 0x44}[:w]
					copy(full4[80:], suf4)
					ke4 := KeyExtentRef{Page: 41, Len: uint32(l4)}
					tails[41] = bytes.Clone(full4[cfg.InlineT:])

					// Bare prefix shorter than W (no suffix) + inline versioned key.
					bare := []byte("hi")
					inlineKey := append([]byte("inline/key/"), bytes.Repeat([]byte{0x50}, w)...)

					es := []Entry{
						{Key: full3[:cfg.InlineT], KeyExt: &ke3, Val: []byte("v3")},
						{Key: bare, Val: []byte("vb")},
						{Key: inlineKey, Val: []byte("vi")},
						{Key: full4[:cfg.InlineT], KeyExt: &ke4, Val: []byte("v4")},
					}

					page := make([]byte, cfg.PageSize)
					if n := l.Build(cfg, page, es); n != len(es) {
						t.Fatalf("Build: %d", n)
					}
					// Resident-truncated Case 3/4 entries cause Build alone to widen conservatively.
					mn, mx := SuffixBounds(cfg, page)
					if mn != fullMin || mx != fullMax {
						t.Fatalf("Build conservative bounds = [%x, %x], want full [00..00, ff..ff]", mn, mx)
					}
					// kt == nil preserves Build's conservative bounds.
					if err := RecomputeSuffixBounds(cfg, page, es, nil); err != nil {
						t.Fatalf("RecomputeSuffixBounds(nil): %v", err)
					}
					mn, mx = SuffixBounds(cfg, page)
					if mn != fullMin || mx != fullMax {
						t.Fatalf("nil kt altered conservative bounds: [%x, %x]", mn, mx)
					}

					kt := func(ref KeyExtentRef) ([]byte, error) {
						tail, ok := tails[ref.Page]
						if !ok {
							return nil, ErrExtentRunDigest
						}
						return tail, nil
					}
					if err := RecomputeSuffixBounds(cfg, page, es, kt); err != nil {
						t.Fatalf("RecomputeSuffixBounds: %v", err)
					}
					wantMin, wantMax := oracleBounds(cfg, [][]byte{full3, bare, inlineKey, full4})
					mn, mx = SuffixBounds(cfg, page)
					if mn != wantMin || mx != wantMax {
						t.Fatalf("w=%d exact bounds = [%x, %x], want [%x, %x] (b=%d)", w, mn, mx, wantMin, wantMax, b)
					}

					// Error atomicity: failed extent read or short tail leaves page[12:28] untouched!
					sentinelMin := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
					sentinelMax := [8]byte{9, 10, 11, 12, 13, 14, 15, 16}
					copy(page[12:20], sentinelMin[:])
					copy(page[20:28], sentinelMax[:])

					err := RecomputeSuffixBounds(cfg, page, es, func(ref KeyExtentRef) ([]byte, error) {
						if ref.Page == 41 {
							return nil, ErrExtentRunDigest
						}
						return tails[ref.Page], nil
					})
					if !errors.Is(err, ErrDigest) {
						t.Fatalf("digest fault: got %v, want ErrDigest", err)
					}
					mn, mx = SuffixBounds(cfg, page)
					if mn != sentinelMin || mx != sentinelMax {
						t.Fatalf("failed RecomputeSuffixBounds overwrote page[12:28]: [%x, %x]", mn, mx)
					}

					err = RecomputeSuffixBounds(cfg, page, es, func(ref KeyExtentRef) ([]byte, error) {
						if ref.Page == 41 {
							return tails[41][:1], nil // shorter than S+B-R
						}
						return tails[ref.Page], nil
					})
					if !errors.Is(err, ErrStructure) {
						t.Fatalf("short tail: got %v, want ErrStructure", err)
					}
					mn, mx = SuffixBounds(cfg, page)
					if mn != sentinelMin || mx != sentinelMax {
						t.Fatalf("short-tail RecomputeSuffixBounds overwrote page[12:28]: [%x, %x]", mn, mx)
					}

					// rebuildWithInsert via Scratch.KeyTail tightens stale widened bounds
					// and preserves page untouched on extent read failure.
					seedPage := make([]byte, cfg.PageSize)
					if n := l.Build(cfg, seedPage, []Entry{es[0]}); n != 1 {
						t.Fatalf("seed Build: %d", n)
					}
					// seedPage currently has conservative [00..00, ff..ff]; inserting inlineKey
					// adjacent to the overflow singleton triggers rebuildWithInsert!
					var sc Scratch
					sc.KeyTail = kt
					tc := func(ref KeyExtentRef, tail []byte) int {
						return bytes.Compare(tails[ref.Page], tail)
					}
					ok, err := l.Insert(cfg, seedPage, &sc, Entry{Key: inlineKey, Val: []byte("vi")}, tc)
					if err != nil || !ok {
						t.Fatalf("Insert rebuildWithInsert: (%v, %v)", ok, err)
					}
					wantRebuildMin, wantRebuildMax := oracleBounds(cfg, [][]byte{full3, inlineKey})
					mn, mx = SuffixBounds(cfg, seedPage)
					if mn != wantRebuildMin || mx != wantRebuildMax {
						t.Fatalf("rebuildWithInsert bounds = [%x, %x], want [%x, %x]", mn, mx, wantRebuildMin, wantRebuildMax)
					}

					beforeFault := bytes.Clone(seedPage)
					sc.KeyTail = func(KeyExtentRef) ([]byte, error) { return nil, ErrExtentRunDigest }
					// Key "ddd..." lands in group 0 right after the overflow singleton "ccc...",
					// forcing rebuildWithInsert (never an in-place delta splice into group 1).
					_, err = l.Insert(cfg, seedPage, &sc, Entry{Key: []byte("ddd" + string(bytes.Repeat([]byte{0x60}, w))), Val: []byte("vd")}, tc)
					if !errors.Is(err, ErrDigest) {
						t.Fatalf("Insert rebuildWithInsert fault: got %v, want ErrDigest", err)
					}
					if !bytes.Equal(seedPage, beforeFault) {
						t.Fatal("failed rebuildWithInsert mutated page")
					}
				})
			}
		})
	}
}

func TestOverflowKeyCutAndExtentLenGuards(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, SuffixWidth: 4, InlineT: 32, BufferFence: true, SpillDepth: 1, Checksums: true}
	tc := func(KeyExtentRef, []byte) int { return 0 }

	t.Run("0x01-leaf-interleaved", func(t *testing.T) {
		l := LeafInterleaved{}
		buildRaw := func(kl int, keLen uint32) []byte {
			pg := make([]byte, cfg.PageSize)
			putPageType(pg, PageLeafInterleaved)
			resetSuffixBounds(pg)
			cs, ce := cfg.contentStart(), cfg.contentEnd()
			val := []byte("val")
			pg[cs] = entryRestart | entryKeyExt
			le.PutUint16(pg[cs+1:], uint16(kl))
			le.PutUint32(pg[cs+3:], uint32(len(val)))
			copy(pg[cs+7:], bytes.Repeat([]byte{'m'}, kl))
			pos := cs + 7 + kl
			putKeyExt(pg[pos:], KeyExtentRef{Page: 99, Len: keLen})
			pos += keyExtSize
			copy(pg[pos:], val)
			pos += len(val)
			base := ce - restartSize
			le.PutUint16(pg[base:], uint16(cs))
			pg[base+2] = 1
			putHeader(pg, 1, 1, pos, 1)
			return pg
		}

		good := buildRaw(cfg.InlineT, 64)
		if err := l.Validate(cfg, good); err != nil {
			t.Fatalf("positive control Validate: %v", err)
		}

		probe := bytes.Repeat([]byte{'m'}, 48)
		for _, bad := range []struct {
			name  string
			kl    int
			keLen uint32
		}{
			{"kl-below-T", cfg.InlineT - 4, 64},
			{"kl-above-T", cfg.InlineT + 4, 64},
			{"keyext-len-eq-T", cfg.InlineT, uint32(cfg.InlineT)},
			{"keyext-len-below-T", cfg.InlineT, uint32(cfg.InlineT - 8)},
		} {
			t.Run(bad.name, func(t *testing.T) {
				rot := buildRaw(bad.kl, bad.keLen)
				assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{probe}, probe, 0, true)
				if _, err := l.SeekGroup(cfg, rot, probe, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("SeekGroup: got %v, want ErrStructure", err)
				}
				var sc Scratch
				if _, _, err := l.Delete(cfg, bytes.Clone(rot), &sc, probe, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("Delete: got %v, want ErrStructure", err)
				}
			})
		}
	})

	t.Run("0x02-leaf-segregated", func(t *testing.T) {
		l := LeafSegregated{}
		buildRaw := func(p, kl int, keLen uint32) []byte {
			pg := make([]byte, cfg.PageSize)
			putPageType(pg, PageLeafSegregated)
			resetSuffixBounds(pg)
			cs, ce := cfg.contentStart(), cfg.contentEnd()
			prefixBase := ce - segPrefixLenSize - p
			headsBase := prefixBase - head4Size
			lim := headsBase - restartSize
			if p > 0 {
				copy(pg[prefixBase:ce-segPrefixLenSize], bytes.Repeat([]byte{'A'}, p))
				le.PutUint16(pg[ce-segPrefixLenSize:], uint16(p))
			}
			voff := lim - keyExtSize
			putKeyExt(pg[voff:], KeyExtentRef{Page: 99, Len: keLen})
			suf := bytes.Repeat([]byte{'m'}, kl)
			pg[cs] = entryRestart | entryKeyExt
			le.PutUint16(pg[cs+1:], uint16(kl))
			le.PutUint16(pg[cs+3:], uint16(voff))
			copy(pg[cs+5:], suf)
			segPutRestart(pg, lim, 0, cs, 1)
			segPutHead(pg, headsBase, 0, suf)
			putHeader(pg, 1, 1, cs+5+kl, 1)
			putVBase(pg, voff)
			return pg
		}

		for _, okCase := range [][2]int{{0, 32}, {12, 20}, {28, 4}} {
			good := buildRaw(okCase[0], okCase[1], 64)
			if err := l.Validate(cfg, good); err != nil {
				t.Fatalf("positive control p=%d kl=%d Validate: %v", okCase[0], okCase[1], err)
			}
		}

		for _, bad := range []struct {
			name  string
			p, kl int
			keLen uint32
		}{
			{"kl-below-T-p0", 0, 28, 64},
			{"kl-above-T-p0", 0, 36, 64},
			{"resident-below-T-prefixed", 12, 16, 64},
			{"resident-above-T-prefixed", 12, 24, 64},
			{"prefix-above-T-minus-4", 29, 3, 64},
			{"keyext-len-eq-T", 12, 20, 32},
			{"keyext-len-below-T", 0, 32, 16},
		} {
			t.Run(bad.name, func(t *testing.T) {
				rot := buildRaw(bad.p, bad.kl, bad.keLen)
				tieProbe := append(bytes.Repeat([]byte{'A'}, bad.p), bytes.Repeat([]byte{'m'}, bad.kl)...)
				tieProbe = append(tieProbe, 0, 0, 0, 0, 'x')
				landProbe := append(bytes.Repeat([]byte{'A'}, bad.p), bytes.Repeat([]byte{'z'}, 12)...)
				assertAllLeafWalkersReject(t, cfg, l, rot, [][]byte{tieProbe}, tieProbe, 0, true)
				var kb []byte
				if _, _, _, _, err := l.Search(cfg, rot, tieProbe, &kb, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("Search(tieProbe): got %v, want ErrStructure", err)
				}
				if _, _, _, _, err := l.Search(cfg, rot, landProbe, &kb, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("Search(landProbe): got %v, want ErrStructure", err)
				}
				if _, err := l.SeekGroup(cfg, rot, tieProbe, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("SeekGroup: got %v, want ErrStructure", err)
				}
				var sc Scratch
				if _, _, err := l.Delete(cfg, bytes.Clone(rot), &sc, tieProbe, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("Delete: got %v, want ErrStructure", err)
				}
			})
		}
	})

	t.Run("0x03-branch-plain", func(t *testing.T) {
		b := BranchPlain{}
		buildRaw := func(kl int, keLen uint32) []byte {
			pg := make([]byte, cfg.PageSize)
			resetSuffixBounds(pg)
			bs, ce := branchStart(cfg), cfg.contentEnd()
			sz := kl + keyExtSize + 8
			top := ce - sz
			copy(pg[top:], bytes.Repeat([]byte{'m'}, kl))
			putKeyExt(pg[top+kl:], KeyExtentRef{Page: 99, Len: keLen})
			le.PutUint64(pg[top+kl+keyExtSize:], 10)
			le.PutUint16(pg[bs:], uint16(top))
			le.PutUint16(pg[bs+2:], uint16(kl)|ovfMark)
			putBranchHeader(cfg, pg, PageBranchPlain, 1, bs+plainDirEntry, 0, 5)
			putCellTop(pg, top)
			return pg
		}

		if err := b.Validate(cfg, buildRaw(cfg.InlineT, 64)); err != nil {
			t.Fatalf("positive control Validate: %v", err)
		}

		probe := bytes.Repeat([]byte{'m'}, 48)
		for _, bad := range []struct {
			name  string
			kl    int
			keLen uint32
		}{
			{"kl-below-T", cfg.InlineT - 4, 64},
			{"kl-above-T", cfg.InlineT + 4, 64},
			{"keyext-len-eq-T", cfg.InlineT, uint32(cfg.InlineT)},
			{"keyext-len-below-T", cfg.InlineT, uint32(cfg.InlineT - 8)},
		} {
			t.Run(bad.name, func(t *testing.T) {
				rot := buildRaw(bad.kl, bad.keLen)
				if err := b.Validate(cfg, rot); !errors.Is(err, ErrStructure) {
					t.Fatalf("Validate: got %v, want ErrStructure", err)
				}
				if _, err := b.Descend(cfg, rot, probe, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("Descend: got %v, want ErrStructure", err)
				}
				if _, _, err := b.DescendIdx(cfg, rot, probe, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("DescendIdx: got %v, want ErrStructure", err)
				}
				var kb []byte
				if _, err := b.SepAt(cfg, rot, 0, &kb); !errors.Is(err, ErrStructure) {
					t.Fatalf("SepAt: got %v, want ErrStructure", err)
				}
				if err := b.DecodeAll(cfg, rot, &kb, func(Sep) {}); !errors.Is(err, ErrStructure) {
					t.Fatalf("DecodeAll: got %v, want ErrStructure", err)
				}
				if err := b.SepExtentRefs(cfg, rot, func(KeyExtentRef) {}); !errors.Is(err, ErrStructure) {
					t.Fatalf("SepExtentRefs: got %v, want ErrStructure", err)
				}
				if _, err := b.RemapSepExtents(cfg, bytes.Clone(rot), func(id UnitID) (UnitID, bool) { return id + 1, true }); !errors.Is(err, ErrStructure) {
					t.Fatalf("RemapSepExtents: got %v, want ErrStructure", err)
				}
				if _, err := b.AppendChildren(cfg, rot, nil); !errors.Is(err, ErrStructure) {
					t.Fatalf("AppendChildren: got %v, want ErrStructure", err)
				}
				if _, err := b.InsertSep(cfg, bytes.Clone(rot), Sep{Key: []byte("z"), Ptr: 99}, tc); !errors.Is(err, ErrStructure) {
					t.Fatalf("InsertSep: got %v, want ErrStructure", err)
				}
			})
		}
	})

	for _, brCase := range []struct {
		name       string
		typ        byte
		headStride int
		validate   func(*Config, []byte) error
		br         branch
	}{
		{"0x04-branch-segregated", PageBranchSegBase, head4Size, (BranchSegregated{}).Validate, BranchSegregated{}},
		{"0x05-branch-buffered", PageBranchSegBuffer, 0, (BranchBuffered{}).Validate, BranchBuffered{}},
	} {
		t.Run(brCase.name, func(t *testing.T) {
			buildRaw := func(p, sufLen int, keLen uint32) []byte {
				pg := make([]byte, cfg.PageSize)
				resetSuffixBounds(pg)
				bs, ce := branchStart(cfg), cfg.contentEnd()
				const n = 2
				dirBase := bs + brCase.headStride*n
				hb := dirBase + 2*(n+1)
				ptrBase := segbPtrBase(ce, p, n)
				if p > 0 {
					copy(pg[ce-p:ce], bytes.Repeat([]byte{'A'}, p))
				}
				suf0 := bytes.Repeat([]byte{'m'}, sufLen)
				suf1 := []byte("zzzzzz")
				span0 := sufLen + keyExtSize
				span1 := len(suf1)
				if brCase.headStride > 0 {
					putHead4(pg[bs:], suf0)
					putHead4(pg[bs+head4Size:], suf1)
				}
				le.PutUint16(pg[dirBase:], ovfMark)
				le.PutUint16(pg[dirBase+2:], uint16(span0))
				le.PutUint16(pg[dirBase+4:], uint16(span0+span1))
				copy(pg[hb:], suf0)
				putKeyExt(pg[hb+sufLen:], KeyExtentRef{Page: 99, Len: keLen})
				copy(pg[hb+span0:], suf1)
				le.PutUint64(pg[ptrBase:], 10)
				le.PutUint64(pg[ptrBase+8:], 20)
				putBranchHeader(cfg, pg, brCase.typ, n, hb+span0+span1, p, 5)
				if brCase.typ == PageBranchSegBuffer {
					initBuffer(cfg, pg)
				}
				return pg
			}

			goodPairs := [][2]int{{0, 32}, {12, 20}, {28, 4}}
			if brCase.headStride == 0 {
				goodPairs = append(goodPairs, [2]int{32, 0})
			}
			for _, gp := range goodPairs {
				if err := brCase.validate(cfg, buildRaw(gp[0], gp[1], 64)); err != nil {
					t.Fatalf("positive control p=%d sufLen=%d Validate: %v", gp[0], gp[1], err)
				}
			}

			badCases := []struct {
				name      string
				p, sufLen int
				keLen     uint32
			}{
				{"suf-below-T-p0", 0, 28, 64},
				{"suf-above-T-p0", 0, 36, 64},
				{"resident-below-T-prefixed", 12, 16, 64},
				{"resident-above-T-prefixed", 12, 24, 64},
				{"keyext-len-eq-T", 12, 20, 32},
				{"keyext-len-below-T", 0, 32, 16},
			}
			if brCase.headStride > 0 {
				badCases = append(badCases, struct {
					name      string
					p, sufLen int
					keLen     uint32
				}{"prefix-above-T-minus-4", 29, 3, 64})
			} else {
				badCases = append(badCases, struct {
					name      string
					p, sufLen int
					keLen     uint32
				}{"prefix-above-T", 33, 0, 64})
			}

			for _, bad := range badCases {
				t.Run(bad.name, func(t *testing.T) {
					rot := buildRaw(bad.p, bad.sufLen, bad.keLen)
					tieProbe := append(bytes.Repeat([]byte{'A'}, bad.p), bytes.Repeat([]byte{'m'}, bad.sufLen)...)
					tieProbe = append(tieProbe, 0, 0, 0, 0, 'x')
					if err := brCase.validate(cfg, rot); !errors.Is(err, ErrStructure) {
						t.Fatalf("Validate: got %v, want ErrStructure", err)
					}
					if _, err := brCase.br.Descend(cfg, rot, tieProbe, tc); !errors.Is(err, ErrStructure) {
						t.Fatalf("Descend: got %v, want ErrStructure", err)
					}
					if _, _, err := brCase.br.DescendIdx(cfg, rot, tieProbe, tc); !errors.Is(err, ErrStructure) {
						t.Fatalf("DescendIdx: got %v, want ErrStructure", err)
					}
					var kb []byte
					if _, err := brCase.br.SepAt(cfg, rot, 0, &kb); !errors.Is(err, ErrStructure) {
						t.Fatalf("SepAt: got %v, want ErrStructure", err)
					}
					if err := brCase.br.DecodeAll(cfg, rot, &kb, func(Sep) {}); !errors.Is(err, ErrStructure) {
						t.Fatalf("DecodeAll: got %v, want ErrStructure", err)
					}
					if err := brCase.br.SepExtentRefs(cfg, rot, func(KeyExtentRef) {}); !errors.Is(err, ErrStructure) {
						t.Fatalf("SepExtentRefs: got %v, want ErrStructure", err)
					}
					if _, err := brCase.br.RemapSepExtents(cfg, bytes.Clone(rot), func(id UnitID) (UnitID, bool) { return id + 1, true }); !errors.Is(err, ErrStructure) {
						t.Fatalf("RemapSepExtents: got %v, want ErrStructure", err)
					}
				})
			}
		})
	}
}

func TestBranchPlainCellPackingAndSegbDirZeroGuards(t *testing.T) {
	t.Run("0x03-plain-branch-non-overlapping-cells", func(t *testing.T) {
		bp := BranchPlain{}
		for _, pageSize := range []int{4096, 16384} {
			t.Run(fmt.Sprintf("page-%d", pageSize), func(t *testing.T) {
				cfg := &Config{PageSize: pageSize, Checksums: true}
				count := 4
				keyLen := 20
				if pageSize == 16384 {
					// 24 * (200 + 8) = 4992 B > UnitSize (4096) -> exercises validatePlainCellsLarge.
					count = 24
					keyLen = 200
				}
				var seps []Sep
				for i := 1; i <= count; i++ {
					k := append([]byte(fmt.Sprintf("k/%04d/", i)), bytes.Repeat([]byte{'x'}, keyLen-7)...)
					seps = append(seps, Sep{Key: k, Ptr: UnitID(10 + i)})
				}
				page := make([]byte, cfg.PageSize)
				if n := bp.Build(cfg, page, seps, 1); n != count {
					t.Fatalf("Build: %d, want %d", n, count)
				}
				// Splice a separator at index 0 so physical cell order != sorted directory order.
				s0Key := append([]byte("k/0000/"), bytes.Repeat([]byte{'a'}, keyLen-7)...)
				if ok, err := bp.InsertSep(cfg, page, Sep{Key: s0Key, Ptr: 99}, nil); err != nil || !ok {
					t.Fatalf("InsertSep: (%v, %v)", ok, err)
				}
				if pageSize == 16384 && cfg.contentEnd()-cellTop(page) <= UnitSize {
					t.Fatalf("expected regionLen > UnitSize, got %d", cfg.contentEnd()-cellTop(page))
				}
				if err := bp.Validate(cfg, page); err != nil {
					t.Fatalf("baseline Validate: %v", err)
				}

				bs := branchStart(cfg)
				sz := keyLen + 8

				// (1) Exact duplicate cell offset with CellTop raised by sz so sum(sz_i) == ce - top still holds!
				dup := bytes.Clone(page)
				off1 := le.Uint16(dup[bs+plainDirEntry:])
				le.PutUint16(dup[bs:], off1) // record 0 (which held the lowest cell at CellTop) now aliases record 1!
				putCellTop(dup, cellTop(page)+sz)
				if err := bp.Validate(cfg, dup); !errors.Is(err, ErrStructure) {
					t.Fatalf("duplicate cell offset accepted: %v", err)
				}

				// (2) Partial 1-byte cell overlap + 1-byte unreferenced gap (sum(sz_i) == ce - top preserved!):
				partial := bytes.Clone(page)
				// Record 0 starts at CellTop and has length sz; shifting it up by +1 overlaps
				// the adjacent cell [CellTop+sz, ...) by 1 byte while leaving [CellTop, CellTop+1) empty.
				le.PutUint16(partial[bs:], uint16(cellTop(page)+1))
				if err := bp.Validate(cfg, partial); !errors.Is(err, ErrStructure) {
					t.Fatalf("1-byte overlapping cell accepted: %v", err)
				}

				// (3) Disjoint cells with 1-byte slack gap (CellTop lowered by 1 -> sum(sz_i) < ce - top):
				gapped := bytes.Clone(page)
				putCellTop(gapped, cellTop(page)-1)
				if err := bp.Validate(cfg, gapped); !errors.Is(err, ErrStructure) {
					t.Fatalf("gapped CellTop accepted: %v", err)
				}
			})
		}
	})

	t.Run("0x04-0x05-segb-dir0-must-be-zero", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, InlineT: 32, BufferFence: true, SpillDepth: 1, Checksums: true}
		for _, bc := range []struct {
			name       string
			headStride int
			br         branch
			validate   func(*Config, []byte) error
		}{
			{"0x04-segregated", head4Size, BranchSegregated{}, (BranchSegregated{}).Validate},
			{"0x05-buffered", 0, BranchBuffered{}, (BranchBuffered{}).Validate},
		} {
			t.Run(bc.name, func(t *testing.T) {
				// (a) n == 0 with non-zero dir[0] (unmarked 2 and marked ovfMark).
				empty := make([]byte, cfg.PageSize)
				bc.br.Build(cfg, empty, nil, 1)
				if err := bc.validate(cfg, empty); err != nil {
					t.Fatalf("baseline empty Validate: %v", err)
				}
				dirBase0 := branchStart(cfg)
				hb0 := dirBase0 + 2

				rotEmpty2 := bytes.Clone(empty)
				le.PutUint16(rotEmpty2[dirBase0:], 2)
				le.PutUint16(rotEmpty2[6:8], uint16(hb0+2))
				if bc.headStride == 0 {
					initBuffer(cfg, rotEmpty2)
				}
				if err := bc.validate(cfg, rotEmpty2); !errors.Is(err, ErrStructure) {
					t.Fatalf("n==0 dir[0]==2 accepted: %v", err)
				}

				rotEmptyMark := bytes.Clone(empty)
				le.PutUint16(rotEmptyMark[dirBase0:], ovfMark)
				if err := bc.validate(cfg, rotEmptyMark); !errors.Is(err, ErrStructure) {
					t.Fatalf("n==0 dir[0]==ovfMark accepted: %v", err)
				}

				// (b) n > 0 (inline sep 0) with dir[0] == 1, heap shifted +1 so SepHeads still match!
				inlinePage := make([]byte, cfg.PageSize)
				bc.br.Build(cfg, inlinePage, []Sep{{Key: []byte("alpha"), Ptr: 2}, {Key: []byte("omega"), Ptr: 3}}, 1)
				if err := bc.validate(cfg, inlinePage); err != nil {
					t.Fatalf("baseline inline Validate: %v", err)
				}
				dirBase2 := branchStart(cfg) + bc.headStride*2
				hb2 := dirBase2 + 6
				oldHeapEnd := int(le.Uint16(inlinePage[dirBase2+4:]))
				rotInline := bytes.Clone(inlinePage)
				copy(rotInline[hb2+1:hb2+1+oldHeapEnd], inlinePage[hb2:hb2+oldHeapEnd])
				for s := 0; s <= 2; s++ {
					le.PutUint16(rotInline[dirBase2+2*s:], le.Uint16(inlinePage[dirBase2+2*s:])+1)
				}
				le.PutUint16(rotInline[6:8], uint16(hb2+oldHeapEnd+1))
				if bc.headStride == 0 {
					initBuffer(cfg, rotInline)
				}
				if err := bc.validate(cfg, rotInline); !errors.Is(err, ErrStructure) {
					t.Fatalf("n>0 inline dir[0]==1 accepted: %v", err)
				}

				// (c) n > 0 (overflow sep 0) with dir[0] == 1|ovfMark, heap shifted +1 so SepHeads match!
				ovfKey := bytes.Repeat([]byte{'k'}, 48)
				ke := KeyExtentRef{Page: 77, Len: uint32(len(ovfKey))}
				ovfPage := make([]byte, cfg.PageSize)
				bc.br.Build(cfg, ovfPage, []Sep{{Key: ovfKey, KeyExt: &ke, Ptr: 2}, {Key: []byte("zzzzzz"), Ptr: 3}}, 1)
				if err := bc.validate(cfg, ovfPage); err != nil {
					t.Fatalf("baseline ovf Validate: %v", err)
				}
				oldOvfEnd := int(le.Uint16(ovfPage[dirBase2+4:]))
				rotOvf := bytes.Clone(ovfPage)
				copy(rotOvf[hb2+1:hb2+1+oldOvfEnd], ovfPage[hb2:hb2+oldOvfEnd])
				for s := 0; s <= 2; s++ {
					raw := le.Uint16(ovfPage[dirBase2+2*s:])
					mark := raw & ovfMark
					off := (raw &^ ovfMark) + 1
					le.PutUint16(rotOvf[dirBase2+2*s:], off|mark)
				}
				le.PutUint16(rotOvf[6:8], uint16(hb2+oldOvfEnd+1))
				if bc.headStride == 0 {
					initBuffer(cfg, rotOvf)
				}
				if err := bc.validate(cfg, rotOvf); !errors.Is(err, ErrStructure) {
					t.Fatalf("n>0 overflow dir[0]==1|ovfMark accepted: %v", err)
				}
			})
		}
	})
}

func TestEmptyLeafInsertAtomicity(t *testing.T) {
	cfg := &Config{PageSize: 4096, GroupTarget: 4, InlineT: 64, SuffixWidth: 8, Checksums: true}
	emptyMin := [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	for _, l := range fullLeafLayouts() {
		t.Run(leafName(l), func(t *testing.T) {
			page := make([]byte, cfg.PageSize)
			seedKey := append([]byte("seed/key/"), 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0)
			if n := l.Build(cfg, page, []Entry{{Key: seedKey, Val: []byte("seed")}}); n != 1 {
				t.Fatalf("seed Build: %d", n)
			}
			var sc Scratch
			freed, removed, err := l.Delete(cfg, page, &sc, seedKey, nil)
			if err != nil || !removed || len(freed) != 0 || Count(page) != 0 {
				t.Fatalf("Delete to empty: removed=%v count=%d err=%v", removed, Count(page), err)
			}
			// In-place Delete never narrows [12:28] suffix bounds, so page now has nR == 0
			// with non-empty widened suffix bounds [0x12..f0, 0x12..f0].
			mnBefore, mxBefore := SuffixBounds(cfg, page)
			if mnBefore == emptyMin {
				t.Fatalf("expected non-empty widened bounds after in-place Delete, got [%x, %x]", mnBefore, mxBefore)
			}
			snap := bytes.Clone(page)

			// (1) Oversized entry (Build != 1) returns (false, nil) leaving page byte-identical!
			oversized := Entry{
				Key: append([]byte("huge/key/"), 1, 2, 3, 4, 5, 6, 7, 8),
				Val: bytes.Repeat([]byte{'H'}, cfg.PageSize),
			}
			ok, err := l.Insert(cfg, page, &sc, oversized, nil)
			if err != nil || ok {
				t.Fatalf("oversized Insert on nR==0: got (%v, %v), want (false, nil)", ok, err)
			}
			if !bytes.Equal(page, snap) {
				t.Fatal("oversized Insert on nR==0 mutated page")
			}

			// (2) Overflow-key entry whose KeyTail fails returns (false, err) leaving page byte-identical!
			ovfFull := make([]byte, 96)
			copy(ovfFull, bytes.Repeat([]byte{'q'}, 88))
			wantSuf := [8]byte{0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48}
			copy(ovfFull[88:], wantSuf[:])
			ke := KeyExtentRef{Page: 88, Len: uint32(len(ovfFull))}
			ovfEntry := Entry{Key: ovfFull[:cfg.InlineT], KeyExt: &ke, Val: []byte("ovf-val")}

			sc.KeyTail = func(KeyExtentRef) ([]byte, error) { return nil, ErrExtentRunDigest }
			ok, err = l.Insert(cfg, page, &sc, ovfEntry, nil)
			if !errors.Is(err, ErrDigest) || ok {
				t.Fatalf("faulted KeyTail Insert on nR==0: got (%v, %v), want (false, ErrDigest)", ok, err)
			}
			if !bytes.Equal(page, snap) {
				t.Fatal("faulted KeyTail Insert on nR==0 mutated page")
			}

			// (3) Valid KeyTail succeeds, validates, and installs exact bounds for ovfEntry.
			sc.KeyTail = func(ref KeyExtentRef) ([]byte, error) {
				if ref.Page != 88 {
					return nil, ErrExtentRunDigest
				}
				return ovfFull[cfg.InlineT:], nil
			}
			ok, err = l.Insert(cfg, page, &sc, ovfEntry, nil)
			if err != nil || !ok {
				t.Fatalf("valid Insert on nR==0: got (%v, %v), want (true, nil)", ok, err)
			}
			if err := l.Validate(cfg, page); err != nil {
				t.Fatalf("Validate after nR==0 Insert: %v", err)
			}
			mnAfter, mxAfter := SuffixBounds(cfg, page)
			if mnAfter != wantSuf || mxAfter != wantSuf {
				t.Fatalf("bounds after nR==0 Insert = [%x, %x], want [%x, %x]", mnAfter, mxAfter, wantSuf, wantSuf)
			}
		})
	}
}

func TestSegregatedAndBufferedBranchDirectoryAndWindowGuards(t *testing.T) {
	tc := func(KeyExtentRef, []byte) int { return 0 }

	t.Run("0x05-buffered-apis-bound-against-directory-and-heap", func(t *testing.T) {
		bb := BranchBuffered{}
		for _, useFence := range []bool{false, true} {
			name := "plain"
			if useFence {
				name = "fenced"
			}
			t.Run(name, func(t *testing.T) {
				cfg := &Config{
					PageSize:    4096,
					InlineT:     32,
					BufferFence: useFence,
					SpillDepth:  1,
					Checksums:   true,
				}
				seps := []Sep{
					{Key: []byte("k/100"), Ptr: 0x1111111111111111},
					{Key: []byte("k/500"), Ptr: 0x2222222222222222},
				}

				unlinkedEmpty := make([]byte, cfg.PageSize)
				if n := bb.Build(cfg, unlinkedEmpty, seps, 0x0a0b0c0d0e0f1011); n != len(seps) {
					t.Fatalf("Build: %d", n)
				}

				unlinkedLoaded := bytes.Clone(unlinkedEmpty)
				for _, m := range []Msg{
					{Op: 1, Key: []byte("k/200"), Val: []byte("v200")},
					{Op: 1, Key: []byte("k/300"), Val: []byte("v300")},
				} {
					if ok, err := bb.AppendMessage(cfg, unlinkedLoaded, m); err != nil || !ok {
						t.Fatalf("AppendMessage: (%v, %v)", ok, err)
					}
				}

				emptySide := make([]byte, cfg.PageSize)
				InitSidecar(cfg, emptySide)

				linkedLoaded := bytes.Clone(unlinkedEmpty)
				if ok, err := bb.SetSidecar(cfg, linkedLoaded, emptySide, 77); err != nil || !ok {
					t.Fatalf("SetSidecar: (%v, %v)", ok, err)
				}
				if ok, err := bb.AppendMessage(cfg, linkedLoaded, Msg{Op: 1, Key: []byte("k/200"), Val: []byte("v-linked")}); err != nil || !ok {
					t.Fatalf("AppendMessage on linked: (%v, %v)", ok, err)
				}
				if err := bb.Validate(cfg, unlinkedLoaded); err != nil {
					t.Fatalf("baseline unlinkedLoaded Validate: %v", err)
				}
				if err := bb.Validate(cfg, linkedLoaded); err != nil {
					t.Fatalf("baseline linkedLoaded Validate: %v", err)
				}

				chainSide := bytes.Clone(emptySide)
				if !runAppend(chainSide, sidecarRunLo, cfg.contentEnd(), Msg{Op: 1, Key: []byte("k/150"), Val: []byte("v-side")}) {
					t.Fatal("chainSide runAppend failed")
				}

				rotCases := []struct {
					name string
					rot  func(p []byte)
				}{
					{
						name: "count-600-negative-ptrbase",
						rot: func(p []byte) {
							le.PutUint16(p[2:4], 600)
						},
					},
					{
						name: "count-500-hb-above-ptrbase",
						rot: func(p []byte) {
							le.PutUint16(p[2:4], 500)
						},
					},
					{
						name: "data-end-below-heap-end-forged-overlap",
						rot: func(p []byte) {
							g, ok, err := bufGeometry(cfg, p)
							if err != nil || !ok {
								t.Fatalf("baseline bufGeometry: (%v, %v)", ok, err)
							}
							cs := cfg.contentStart()
							le.PutUint16(p[6:8], uint16(cs))
							runReset(p, g.hi)
							if !runAppend(p, cs, g.hi, Msg{Op: 1, Key: []byte("k/200"), Val: []byte("forged-over-header")}) {
								t.Fatal("forged runAppend failed")
							}
							if g.fenced {
								fenceReset(p, g.fenceOff())
								fenceWiden(p, g.fenceOff(), []byte("k/200"))
							}
						},
					},
					{
						name: "data-end-below-heap-end-by-one",
						rot: func(p []byte) {
							le.PutUint16(p[6:8], uint16(pageDataEnd(p)-1))
						},
					},
					{
						name: "data-end-above-heap-end-by-two",
						rot: func(p []byte) {
							le.PutUint16(p[6:8], uint16(pageDataEnd(p)+2))
						},
					},
					{
						name: "heap-end-past-ptrbase-matching-data-end",
						rot: func(p []byte) {
							n, pfx := pageCount(p), pagePrefix(p)
							dirBase := branchStart(cfg)
							hb := dirBase + 2*(n+1)
							ptrBase := segbPtrBase(cfg.contentEnd(), pfx, n)
							le.PutUint16(p[dirBase+2*n:], uint16(ptrBase-hb+1))
							le.PutUint16(p[6:8], uint16(ptrBase+1))
						},
					},
					{
						name: "sentinel-marked",
						rot: func(p []byte) {
							n := pageCount(p)
							dirBase := branchStart(cfg)
							le.PutUint16(p[dirBase+2*n:], le.Uint16(p[dirBase+2*n:])|ovfMark)
						},
					},
				}

				for _, rc := range rotCases {
					t.Run(rc.name, func(t *testing.T) {
						rotUnlinkedEmpty := bytes.Clone(unlinkedEmpty)
						rc.rot(rotUnlinkedEmpty)

						rotLoaded := bytes.Clone(unlinkedLoaded)
						rc.rot(rotLoaded)

						rotLinked := bytes.Clone(linkedLoaded)
						rc.rot(rotLinked)

						for _, fixture := range []struct {
							label string
							p     []byte
						}{
							{"unlinked", rotLoaded},
							{"linked", rotLinked},
						} {
							p := fixture.p
							if err := bb.Validate(cfg, p); !errors.Is(err, ErrStructure) {
								t.Fatalf("%s Validate: got %v, want ErrStructure", fixture.label, err)
							}
							if n, err := bb.BufferCount(cfg, p); !errors.Is(err, ErrStructure) || n != 0 {
								t.Fatalf("%s BufferCount: got (%d, %v), want (0, ErrStructure)", fixture.label, n, err)
							}
							if m, found, err := bb.BufferRead(cfg, p, []byte("k/200")); !errors.Is(err, ErrStructure) || found || m.Key != nil {
								t.Fatalf("%s BufferRead: got (%v, %v, %v), want ErrStructure", fixture.label, m, found, err)
							}
							if m, err := bb.BufferAt(cfg, p, 0); !errors.Is(err, ErrStructure) || m.Key != nil {
								t.Fatalf("%s BufferAt: got (%v, %v), want ErrStructure", fixture.label, m, err)
							}

							wApp := bytes.Clone(p)
							if ok, err := bb.AppendMessage(cfg, wApp, Msg{Op: 1, Key: []byte("k/400"), Val: []byte("v4")}); !errors.Is(err, ErrStructure) || ok {
								t.Fatalf("%s AppendMessage: got (%v, %v), want (false, ErrStructure)", fixture.label, ok, err)
							}
							if !bytes.Equal(wApp, p) {
								t.Fatalf("%s AppendMessage mutated rotted page", fixture.label)
							}

							wRst := bytes.Clone(p)
							if sid, had, err := bb.ResetBuffer(cfg, wRst); !errors.Is(err, ErrStructure) || had || sid != 0 {
								t.Fatalf("%s ResetBuffer: got (%d, %v, %v), want (0, false, ErrStructure)", fixture.label, sid, had, err)
							}
							if !bytes.Equal(wRst, p) {
								t.Fatalf("%s ResetBuffer mutated rotted page", fixture.label)
							}

							var sc Scratch
							if msgs, err := bb.MergedRun(cfg, p, []ChainPage{{ID: 77, Buf: chainSide}}, &sc, nil); !errors.Is(err, ErrStructure) || len(msgs) != 0 {
								t.Fatalf("%s MergedRun: got (len=%d, %v), want ErrStructure", fixture.label, len(msgs), err)
							}
						}

						if sid, has, err := bb.Sidecar(cfg, rotLinked); !errors.Is(err, ErrStructure) || has || sid != 0 {
							t.Fatalf("Sidecar: got (%d, %v, %v), want (0, false, ErrStructure)", sid, has, err)
						}

						wSet := bytes.Clone(rotUnlinkedEmpty)
						wSide := bytes.Clone(emptySide)
						if ok, err := bb.SetSidecar(cfg, wSet, wSide, 88); !errors.Is(err, ErrStructure) || ok {
							t.Fatalf("SetSidecar: got (%v, %v), want (false, ErrStructure)", ok, err)
						}
						if !bytes.Equal(wSet, rotUnlinkedEmpty) || !bytes.Equal(wSide, emptySide) {
							t.Fatal("SetSidecar mutated rotted page or sidecar")
						}

						wRelink := bytes.Clone(rotLinked)
						if ok, err := bb.RelinkSidecar(cfg, wRelink, 99); !errors.Is(err, ErrStructure) || ok {
							t.Fatalf("RelinkSidecar: got (%v, %v), want (false, ErrStructure)", ok, err)
						}
						if !bytes.Equal(wRelink, rotLinked) {
							t.Fatal("RelinkSidecar mutated rotted page")
						}

						wSpillPg := bytes.Clone(rotLinked)
						wSpillSide := bytes.Clone(chainSide)
						var sc Scratch
						if ok, err := bb.SpillMessage(cfg, wSpillPg, wSpillSide, &sc, Msg{Op: 1, Key: []byte("k/900"), Val: []byte("v9")}); !errors.Is(err, ErrStructure) || ok {
							t.Fatalf("SpillMessage: got (%v, %v), want (false, ErrStructure)", ok, err)
						}
						if !bytes.Equal(wSpillPg, rotLinked) || !bytes.Equal(wSpillSide, chainSide) {
							t.Fatal("SpillMessage mutated rotted page or sidecar")
						}
					})
				}
			})
		}
	})

	t.Run("0x04-0x05-branch-walkers-reject-data-end-and-sentinel-rots", func(t *testing.T) {
		cfg := &Config{PageSize: 4096, InlineT: 32, BufferFence: false, SpillDepth: 1, Checksums: true}
		ovfKey := bytes.Repeat([]byte{'k'}, 48)
		ovfRef := KeyExtentRef{Page: 0x77, Len: uint32(len(ovfKey))}

		for _, bc := range []struct {
			name       string
			headStride int
			br         branch
			validate   func(*Config, []byte) error
		}{
			{"0x04-segregated", head4Size, BranchSegregated{}, (BranchSegregated{}).Validate},
			{"0x05-buffered", 0, BranchBuffered{}, (BranchBuffered{}).Validate},
		} {
			t.Run(bc.name, func(t *testing.T) {
				// Positive control: exact zero free gap (hb + heapEnd == ptrBase == DataEnd).
				exactGap := make([]byte, cfg.PageSize)
				bs, ce := branchStart(cfg), cfg.contentEnd()
				dirBase1 := bs + bc.headStride*1
				hb1 := dirBase1 + 4
				ptrBase1 := segbPtrBase(ce, 0, 1)
				exactKey := bytes.Repeat([]byte{'e'}, ptrBase1-hb1)
				if bc.headStride > 0 {
					putHead4(exactGap[bs:], exactKey)
				}
				le.PutUint16(exactGap[dirBase1:], 0)
				le.PutUint16(exactGap[dirBase1+2:], uint16(len(exactKey)))
				copy(exactGap[hb1:], exactKey)
				le.PutUint64(exactGap[ptrBase1:], 42)
				putBranchHeader(cfg, exactGap, bc.br.Type(), 1, ptrBase1, 0, 7)
				if err := bc.validate(cfg, exactGap); err != nil {
					t.Fatalf("exact zero-gap Validate: %v", err)
				}
				if got, err := bc.br.Descend(cfg, exactGap, exactKey, tc); err != nil || got != 42 {
					t.Fatalf("exact zero-gap Descend = (%d, %v), want (42, nil)", got, err)
				}
				var kb []byte
				if s, err := bc.br.SepAt(cfg, exactGap, 0, &kb); err != nil || s.Ptr != 42 || !bytes.Equal(s.Key, exactKey) {
					t.Fatalf("exact zero-gap SepAt = (%v, %v)", s, err)
				}
				var decoded int
				if err := bc.br.DecodeAll(cfg, exactGap, &kb, func(Sep) { decoded++ }); err != nil || decoded != 1 {
					t.Fatalf("exact zero-gap DecodeAll = (%d, %v)", decoded, err)
				}

				for _, fix := range []struct {
					name string
					seps []Sep
				}{
					{
						name: "inline",
						seps: []Sep{
							{Key: []byte("tenant/alpha"), Ptr: 11},
							{Key: []byte("tenant/omega"), Ptr: 22},
						},
					},
					{
						name: "overflow",
						seps: []Sep{
							{Key: ovfKey, KeyExt: &ovfRef, Ptr: 11},
							{Key: []byte("zzzzzzzz"), Ptr: 22},
						},
					},
				} {
					t.Run(fix.name, func(t *testing.T) {
						base := make([]byte, cfg.PageSize)
						if n := bc.br.Build(cfg, base, fix.seps, 5); n != len(fix.seps) {
							t.Fatalf("Build: %d", n)
						}
						// Fill the unused gap on 0x04 with 0xAA (which has bit 15 set in u16 words)
						// so an unguarded Count=600 scan in segbHasMarked cannot mask corruption.
						if bc.headStride > 0 {
							n, pfx := pageCount(base), pagePrefix(base)
							for off := pageDataEnd(base); off < segbPtrBase(ce, pfx, n); off++ {
								base[off] = 0xaa
							}
						}
						if err := bc.validate(cfg, base); err != nil {
							t.Fatalf("baseline Validate: %v", err)
						}

						n := pageCount(base)
						pfx := pagePrefix(base)
						dirBase := bs + bc.headStride*n
						hb := dirBase + 2*(n+1)
						ptrBase := segbPtrBase(ce, pfx, n)

						rots := []struct {
							name string
							fn   func(p []byte)
						}{
							{"count-600", func(p []byte) { le.PutUint16(p[2:4], 600) }},
							{"count-500", func(p []byte) { le.PutUint16(p[2:4], 500) }},
							{"data-end-at-content-start", func(p []byte) { le.PutUint16(p[6:8], uint16(cfg.contentStart())) }},
							{"data-end-minus-one", func(p []byte) { le.PutUint16(p[6:8], uint16(pageDataEnd(p)-1)) }},
							{"data-end-plus-one", func(p []byte) { le.PutUint16(p[6:8], uint16(pageDataEnd(p)+1)) }},
							{"data-end-plus-two", func(p []byte) { le.PutUint16(p[6:8], uint16(pageDataEnd(p)+2)) }},
							{"heap-end-past-ptrbase", func(p []byte) {
								le.PutUint16(p[dirBase+2*n:], uint16(ptrBase-hb+1))
								le.PutUint16(p[6:8], uint16(ptrBase+1))
							}},
							{"sentinel-marked", func(p []byte) {
								le.PutUint16(p[dirBase+2*n:], le.Uint16(p[dirBase+2*n:])|ovfMark)
							}},
						}

						for _, r := range rots {
							t.Run(r.name, func(t *testing.T) {
								rot := bytes.Clone(base)
								r.fn(rot)

								if err := bc.validate(cfg, rot); !errors.Is(err, ErrStructure) {
									t.Fatalf("Validate: got %v, want ErrStructure", err)
								}
								if _, err := bc.br.Descend(cfg, rot, []byte("tenant/mid"), tc); !errors.Is(err, ErrStructure) {
									t.Fatalf("Descend: got %v, want ErrStructure", err)
								}
								if _, _, err := bc.br.DescendIdx(cfg, rot, []byte("tenant/mid"), tc); !errors.Is(err, ErrStructure) {
									t.Fatalf("DescendIdx: got %v, want ErrStructure", err)
								}
								if _, err := bc.br.SepAt(cfg, rot, 0, &kb); !errors.Is(err, ErrStructure) {
									t.Fatalf("SepAt: got %v, want ErrStructure", err)
								}
								if err := bc.br.DecodeAll(cfg, rot, &kb, func(Sep) {}); !errors.Is(err, ErrStructure) {
									t.Fatalf("DecodeAll: got %v, want ErrStructure", err)
								}
								wIns := bytes.Clone(rot)
								if ok, err := bc.br.InsertSep(cfg, wIns, Sep{Key: []byte("tenant/mid"), Ptr: 99}, tc); !errors.Is(err, ErrStructure) || ok {
									t.Fatalf("InsertSep: got (%v, %v), want (false, ErrStructure)", ok, err)
								}
								if !bytes.Equal(wIns, rot) {
									t.Fatal("InsertSep mutated rotted page")
								}
								if _, err := bc.br.AppendChildren(cfg, rot, nil); !errors.Is(err, ErrStructure) {
									t.Fatalf("AppendChildren: got %v, want ErrStructure", err)
								}
								if err := bc.br.SepExtentRefs(cfg, rot, func(KeyExtentRef) {}); !errors.Is(err, ErrStructure) {
									t.Fatalf("SepExtentRefs: got %v, want ErrStructure", err)
								}
								wRemap := bytes.Clone(rot)
								if nRew, err := bc.br.RemapSepExtents(cfg, wRemap, func(id UnitID) (UnitID, bool) { return id + 1, true }); !errors.Is(err, ErrStructure) || nRew != 0 {
									t.Fatalf("RemapSepExtents: got (%d, %v), want (0, ErrStructure)", nRew, err)
								}
								if !bytes.Equal(wRemap, rot) {
									t.Fatal("RemapSepExtents mutated rotted page")
								}
							})
						}
					})
				}
			})
		}
	})
}
