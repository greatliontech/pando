//go:build !dst

package pager

// vfsWindowsEnabled gates the map-write window path per build. The
// deterministic-simulation toolchain models mmap only through its
// managed entry points; mprotect and fallocate over the simulated
// mapping are not modeled, so dst builds run the slab path — which is
// semantically identical — and the window path's crash behavior is
// covered by the memVFS sweeps, whose mapping aliases its page-cache
// layer exactly like the real thing.
// (The full no-window layering — this const, the windowedVFS
// capability, the forceSlab override — is documented in window.go;
// vfsHintsEnabled below and hintVFS layer identically.)
const vfsWindowsEnabled = true

// vfsHintsEnabled gates the madvise hint path per build. The
// deterministic-simulation toolchain models mmap only through its
// managed entry points; madvise over the simulated mapping is not
// modeled, so dst builds compile the hints out — they are advisory,
// so absence changes no semantics.
const vfsHintsEnabled = true
