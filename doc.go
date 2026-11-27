// Package pando is an embedded key-value storage engine: copy-on-write
// B+/B-epsilon trees over a memory-mapped file, with zero-copy reads,
// shadow paging in place of a write-ahead log, zero-overhead exclusive
// single-process ownership by default, zero-write shared read-only access
// (Options.ReadOnly), and opt-in 1-writer + N-reader local cross-process
// coordination (Options.CrossProcess).
//
// This package is the engine's only public surface, its shape derived
// from its consumers' call lists; internally it wires the pager's page
// access into the interfaces the tree tier defines, the one place the
// two meet.
package pando
