package pando

import (
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// The tree tier declares the interfaces it consumes; the node layouts
// and the pager satisfy them implicitly. This is the one place
// conformance is pinned — the packages below never import tree.
var (
	_ tree.Leaf = node.LeafInterleaved{}
	_ tree.Leaf = node.LeafSegregated{}

	_ tree.Branch = node.BranchPlain{}
	_ tree.Branch = node.BranchSegregated{}
	_ tree.Branch = node.BranchBuffered{}

	_ tree.PageWriter = (*pager.Pager)(nil)
	_ tree.PageReader = (*pager.Snap)(nil)
)
