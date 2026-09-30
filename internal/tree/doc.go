// Package tree owns tree structure: descent, copy-on-write
// orchestration, splits, empty-child collapse and the range delete's
// restructuring, cursors, and buffer-flush policy. It is format-blind
// — every page-level decision lives behind the node algebra — and
// storage-blind: it defines the page-access interfaces it consumes,
// the pager satisfies them, and the root
// package wires the two together. The tree never imports the pager;
// the inverted dependency keeps durability concerns strictly below the
// structural tier and lets the tree run against any page source in
// tests.
package tree
