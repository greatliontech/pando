package pando

import (
	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// The tree tier declares the interfaces it consumes, and the node layouts
// and the pager satisfy them implicitly — the packages below never
// import tree. The five layouts' conformance is pinned by the typed
// layout table (layoutRows), leaving here only the capability no
// table field asks for and the pager's two roles.
var (
	// The buffered capability is detected by assertion at reset, so a
	// layout missing a method would silently lose it — pinned here.
	_ tree.BufferedBranch = node.BranchBuffered{}

	_ tree.PageWriter = (*pager.Pager)(nil)
	_ tree.PageWriter = (*pager.Shard)(nil)
	_ tree.PageReader = (*pager.Snap)(nil)
)
