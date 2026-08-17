//go:build dst

package pager

// The simulation toolchain models mmap only through its managed entry
// points; mprotect/fallocate over a simulated mapping are not modeled.
// dst builds take the slab path, which is semantically identical.
const vfsWindowsEnabled = false
