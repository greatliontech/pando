//go:build dst

package pager

// The simulation toolchain models mmap only through its managed entry
// points; mprotect/fallocate over a simulated mapping are not modeled.
// dst builds take the slab path, which is semantically identical.
// (The full no-window layering — this const, the windowedVFS
// capability, the forceSlab override — is documented in window.go.)
const vfsWindowsEnabled = false

// The simulation toolchain does not model madvise over its managed
// mappings; hints are advisory, so compiling them out changes no
// semantics.
const vfsHintsEnabled = false
