//go:build !dst

package pager

// vfsWindowsEnabled gates the map-write window path per build. The
// deterministic-simulation toolchain models mmap only through its
// managed entry points; mprotect and fallocate over the simulated
// mapping are not modeled, so dst builds run the slab path — which is
// semantically identical — and the window path's crash behavior is
// covered by the memVFS sweeps, whose mapping aliases its page-cache
// layer exactly like the real thing.
const vfsWindowsEnabled = true
