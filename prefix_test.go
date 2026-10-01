package pando

import (
	"bytes"
	"testing"
)

// TestPrefixEndCarriesPastTrailingFF pins the exclusive bound's carry:
// trailing 0xFF bytes drop and the first lower byte increments, an
// all-0xFF or empty prefix has no bound (nil), and the result never
// aliases the prefix.
func TestPrefixEndCarriesPastTrailingFF(t *testing.T) {
	for _, c := range []struct{ prefix, want []byte }{
		{[]byte("a"), []byte("b")},
		{[]byte("a\xff"), []byte("b")},
		{[]byte("ab\xff\xff"), []byte("ac")},
		{[]byte("\x00\xff"), []byte("\x01")},
		{[]byte("\xfe\xff\xff"), []byte("\xff")},
		{[]byte("\xff"), nil},
		{[]byte("\xff\xff"), nil},
		{nil, nil},
	} {
		in := append([]byte(nil), c.prefix...)
		got := PrefixEnd(in)
		if !bytes.Equal(got, c.want) || (c.want == nil) != (got == nil) {
			t.Errorf("PrefixEnd(%q) = %#v, want %#v", c.prefix, got, c.want)
		}
		if !bytes.Equal(in, c.prefix) {
			t.Errorf("PrefixEnd(%q) wrote into its argument: %q", c.prefix, in)
		}
	}
}
