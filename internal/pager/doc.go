// Package pager owns everything durability: the file mapping and
// write slab, page allocation, the retired-page log, snapshot epochs,
// and commit I/O with its write ordering. It satisfies the page-access
// interfaces the tree tier defines; nothing above this package sees
// mapping, allocation, or sync mechanics.
package pager
