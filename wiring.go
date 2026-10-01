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
	// The buffered capability is detected by assertion at reset, so a
	// layout missing a method would silently lose it — pinned here.
	_ tree.BufferedBranch = node.BranchBuffered{}

	_ tree.PageWriter = (*pager.Pager)(nil)
	_ tree.PageReader = (*pager.Snap)(nil)
)
