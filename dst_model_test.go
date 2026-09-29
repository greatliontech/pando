//go:build dst

package pando_test

import (
	"bytes"
	"os"
	"syscall"
	"testing"
	"testing/simulation"
)

// TestDSTModelRewriteFromMapping pins the model fact the engine's
// failed-barrier repair rests on: after a data sync fails and drops
// the file's dirty pages from the writeback set, a shared mapping
// still serves the dropped content, and writing that content back
// through the write path dirties the pages again so the next sync
// lands them on the platter.
func TestDSTModelRewriteFromMapping(t *testing.T) {
	simulation.Test(t, 1, func(t *testing.T) {
		const page = 4096
		var recovered []byte
		simulation.Host("h", simulation.HostConfig{}, func() {
			f, err := os.OpenFile("/m", os.O_RDWR|os.O_CREATE, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			// The name lives in the directory: barrier it, or the crash
			// loses the file whatever its bytes' fate.
			d, err := os.Open("/")
			if err != nil {
				t.Fatal(err)
			}
			if err := d.Sync(); err != nil {
				t.Fatal(err)
			}
			d.Close()
			a := bytes.Repeat([]byte{'A'}, 2*page)
			if _, err := f.WriteAt(a, 0); err != nil {
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			m, err := syscall.Mmap(int(f.Fd()), 0, 2*page, syscall.PROT_READ, syscall.MAP_SHARED)
			if err != nil {
				t.Fatal(err)
			}
			b := bytes.Repeat([]byte{'B'}, 2*page)
			if _, err := f.WriteAt(b, 0); err != nil {
				t.Fatal(err)
			}
			if m[0] != 'B' || m[page] != 'B' {
				t.Fatalf("mapping after pwrite = %c%c, want BB", m[0], m[page])
			}
			simulation.FailWriteback("h")
			if err := f.Sync(); err == nil {
				t.Fatal("sync under the fault succeeded")
			}
			simulation.HealWriteback("h")
			if m[0] != 'B' || m[page] != 'B' {
				t.Fatalf("mapping after the dropped sync = %c%c, want BB", m[0], m[page])
			}
			// The repair: write the mapping's bytes back through the
			// write path, then sync.
			buf := make([]byte, 2*page)
			copy(buf, m)
			if _, err := f.WriteAt(buf, 0); err != nil {
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
		})
		simulation.CrashHost("h")
		simulation.Host("h", simulation.HostConfig{}, func() {
			var err error
			recovered, err = os.ReadFile("/m")
			if err != nil {
				t.Fatal(err)
			}
		})
		if recovered[0] != 'B' || recovered[page] != 'B' {
			t.Fatalf("platter after the repair = %c%c, want BB", recovered[0], recovered[page])
		}
	})
}

// TestDSTModelRewriteThenOverwrite: the two-writes shape the engine's
// repair produces — a page rewritten with its current bytes after a
// dropped sync and synced, then written again with new bytes and
// synced — must leave the NEW bytes on the platter.
func TestDSTModelRewriteThenOverwrite(t *testing.T) {
	simulation.Test(t, 1, func(t *testing.T) {
		const page = 4096
		var recovered []byte
		simulation.Host("h", simulation.HostConfig{}, func() {
			f, err := os.OpenFile("/m", os.O_RDWR|os.O_CREATE, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			d, err := os.Open("/")
			if err != nil {
				t.Fatal(err)
			}
			if err := d.Sync(); err != nil {
				t.Fatal(err)
			}
			d.Close()
			write := func(c byte) {
				if _, err := f.WriteAt(bytes.Repeat([]byte{c}, 2*page), 0); err != nil {
					t.Fatal(err)
				}
			}
			write('A')
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			m, err := syscall.Mmap(int(f.Fd()), 0, 2*page, syscall.PROT_READ, syscall.MAP_SHARED)
			if err != nil {
				t.Fatal(err)
			}
			write('B')
			simulation.FailWriteback("h")
			if err := f.Sync(); err == nil {
				t.Fatal("sync under the fault succeeded")
			}
			simulation.HealWriteback("h")
			buf := make([]byte, 2*page)
			copy(buf, m)
			if _, err := f.WriteAt(buf, 0); err != nil { // the repair: B again
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			write('C') // a later commit over the same page
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
		})
		simulation.CrashHost("h")
		simulation.Host("h", simulation.HostConfig{}, func() {
			var err error
			recovered, err = os.ReadFile("/m")
			if err != nil {
				t.Fatal(err)
			}
		})
		if recovered[0] != 'C' || recovered[page] != 'C' {
			t.Fatalf("platter = %c%c, want CC", recovered[0], recovered[page])
		}
	})
}
