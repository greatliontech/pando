// Package pando is a single-process embedded storage engine:
// copy-on-write B+/B-epsilon trees over a memory-mapped file, with
// zero-copy reads and shadow paging in place of a write-ahead log.
//
// This package is the engine's only public surface, its shape derived
// from its consumers' call lists; internally it wires the pager's page
// access into the interfaces the tree tier defines, the one place the
// two meet.
package pando
