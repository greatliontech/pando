package idxleaf

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/quick"
)

// TestDeltaRunRoundTrip is the candidate's identity oracle: any
// sorted message run decodes back byte-identically. The generator
// covers what the wire actually admits: multi-byte uvarint lengths
// (keys to ~300B, values past 127B), ZERO-length keys and values
// (legal per the fence rationale), adjacent equal keys, a tight
// alphabet for adversarial shared prefixes, all three restart
// cadences including groupTarget=1.
func TestDeltaRunRoundTrip(t *testing.T) {
	for _, gt := range []int{1, 4, 16} {
		c := deltaRunCodec{groupTarget: gt}
		f := func(seed uint64, n uint8) bool {
			rng := rand.New(rand.NewPCG(seed, 7))
			msgs := make([]Msg, int(n)+1)
			for i := range msgs {
				kl := rng.IntN(300) // 0-length legal; >127 exercises multi-byte uvarints
				k := make([]byte, kl)
				for j := range k {
					k[j] = byte(rng.UintN(4))
				}
				if i > 0 && rng.IntN(4) == 0 {
					k = append(k[:0], msgs[i-1].Key...) // adjacent-equal keys
				}
				v := make([]byte, rng.IntN(200))
				for j := range v {
					v[j] = byte(rng.UintN(256))
				}
				msgs[i] = Msg{Op: byte(rng.UintN(3)), Key: k, Val: v}
			}
			slices.SortFunc(msgs, func(a, b Msg) int { return bytes.Compare(a.Key, b.Key) })
			run := c.encode(nil, msgs)
			var got []Msg
			c.decode(run, func(m Msg) {
				got = append(got, Msg{Op: m.Op, Key: append([]byte(nil), m.Key...), Val: append([]byte(nil), m.Val...)})
			})
			if len(got) != len(msgs) {
				return false
			}
			for i := range msgs {
				if got[i].Op != msgs[i].Op || !bytes.Equal(got[i].Key, msgs[i].Key) || !bytes.Equal(got[i].Val, msgs[i].Val) {
					return false
				}
			}
			return true
		}
		if err := quick.Check(f, &quick.Config{MaxCount: 400}); err != nil {
			t.Fatalf("groupTarget=%d: %v", gt, err)
		}
	}
}

// TestMessageRunDensity measures the candidate's capacity factor per
// corpus arm over three window shapes, PRIMARY FIRST:
//
//   - distinct-body: one message per distinct logical key body over a
//     contiguous range slice — the residency a real buffer window
//     holds (versions of one key arrive thousands of batches apart, so
//     a buffer that fills in ~10^2 batches almost never holds two
//     versions of one key). THE decision column.
//   - contiguous-versioned: the raw sorted slice with all versions —
//     an upper-bound bracket only, never the decision column.
//   - root-mix: uniform sample across the keyspace — the lower
//     bracket.
//
// The window is the candidate's OWN unit — one sidecar page's run,
// (4088-12) usable bytes at the CONTROL encoding's per-message size —
// measured per arm; a window larger than the unit overstates the
// factor. The test asserts measurement sanity only; the
// keep/retire VERDICT is a spike conclusion recorded in msgrun.go
// and the commit record, not a threshold here (a knife-edge gate
// calibrates itself to the observation, not the claim).
func TestMessageRunDensity(t *testing.T) {
	const n = 50_000
	c := deltaRunCodec{groupTarget: 16}
	for _, arm := range Arms {
		for _, vs := range ValSizes {
			ents := arm.Gen(n, vs, 0xFACADE)
			toMsgs := func(es []Entry) []Msg {
				ms := make([]Msg, len(es))
				for i, e := range es {
					ms[i] = Msg{Op: 1, Key: e.Key, Val: e.Val}
				}
				return ms
			}
			measure := func(name string, ms []Msg) (vsCtrl, vsFlat float64) {
				ctrl := controlBytes(ms)
				flat := flatBytes(ms)
				cand := len(c.encode(nil, ms))
				vsCtrl = float64(ctrl) / float64(cand)
				vsFlat = float64(flat) / float64(cand)
				t.Logf("arm=%s val=%d %-20s: control %.1f, flat %.1f, delta %.1f B/msg — factor vs control %.2fx, vs flat %.2fx",
					arm.Name, vs, name, float64(ctrl)/float64(len(ms)), float64(flat)/float64(len(ms)), float64(cand)/float64(len(ms)), vsCtrl, vsFlat)
				return vsCtrl, vsFlat
			}

			// The sidecar-page unit for this arm's message size (the
			// 4B run meta amortizes to zero under the division).
			ctrlPerMsg := controlBytes(toMsgs(ents[:64])) / 64
			window := (4088 - 12) / ctrlPerMsg
			if window < 16 {
				t.Fatalf("degenerate window %d", window)
			}

			// Distinct-body window: first message per distinct body
			// within a contiguous range slice (bodies repeat only as
			// versions; body = key minus the 12B suffix).
			var distinct []Msg
			seen := map[string]bool{}
			for _, e := range ents[n/3:] {
				body := string(e.Key[:len(e.Key)-SuffixWidth])
				if seen[body] {
					continue
				}
				seen[body] = true
				distinct = append(distinct, Msg{Op: 1, Key: e.Key, Val: e.Val})
				if len(distinct) == window {
					break
				}
			}
			t.Logf("arm=%s val=%d: sidecar-page unit = %d messages", arm.Name, vs, window)
			dc, df := measure("distinct-body", distinct)
			measure("contiguous-versioned", toMsgs(ents[n/2:n/2+window]))
			var root []Msg
			for i := 0; i < n && len(root) < window; i += n / window {
				root = append(root, toMsgs(ents[i:i+1])...)
			}
			measure("root-mix", root)

			// Sanity only: a factor outside these bands means the
			// measurement (not the candidate) broke.
			if dc < 0.5 || dc > 10 || df < 0.5 || df > 10 {
				t.Fatalf("arm=%s val=%d: factor out of sanity band (vs control %.2fx, vs flat %.2fx)", arm.Name, vs, dc, df)
			}
		}
	}
}
