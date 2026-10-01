// Package node implements the node algebra: the closed set of
// page-granular operations the tree tier requires of any page layout —
// search, splice, split point, iterate, build, and the buffered-branch
// operations append-message and drain-buffer.
//
// The seam is the operation set, not the data. Drawing the btree/page
// boundary by noun makes both sides format-aware and each grows a
// shadow of the other; drawing it as an algebra keeps every layout
// decision inside this package and every structural decision above it.
//
// The package is byte-pure over one page's bytes: it imports nothing,
// never reads another page, and resolves comparisons that tie through
// a key's resident bytes via an injected tail comparator, so overflow
// access stays owned by the caller. Byte purity is what keeps every
// layout testable against plain byte slices.
//
// Dispatch is by interface and page-granular, settled by measurement
// rather than assumption: on the segregated skip search, interface
// dispatch cost ~2ns/op (~1.7%) over direct calls, while generics with
// realistic non-inlinable bodies ran ~7% slower — a gcshape dictionary
// call costs roughly four itab calls — and per-tree layout choice is
// runtime data, so the API must erase to interfaces regardless. The
// rule that keeps the cost bounded: dispatch frequency never exceeds
// page-operation frequency — no per-entry virtual operations enter the
// algebra. If the ~2ns ever matters, the escape hatches are
// profile-guided devirtualization (no code change) and mechanical
// codegen of instantiated trees from the closed operation set. The
// measurements are recoverable via `git log --all -- spike/`.
//
// Layouts share pure helpers (longest-common-prefix and friends) as
// plain functions; the large splice and scan bodies are duplicated per
// layout and kept honest by per-layout property tests. The duplication
// is deliberate — shared abstractions over inner loops trade a real
// cost for a false economy here.
//
// # Reading under rot
//
// A committed page's bytes can change under a reader at any instant:
// the medium rots and the page cache refaults the frame, long after
// the page's one verification this open. The readers therefore trust
// nothing they read from the page as an index until they have bounded
// it against the page they hold — every offset, length and count is
// checked from the local it was read into, never from a second read of
// the page — and answer ErrStructure for bytes they cannot parse as
// their layout. Validating a page once and indexing freely afterwards
// would be sound only over bytes that cannot change, which is the
// writers' situation: they run over the batch's private copies alone.
// The pager caps every committed run's capacity at its length, so a
// read the checks missed panics in the fuzzers instead of silently
// reading the neighbouring frame.
package node
