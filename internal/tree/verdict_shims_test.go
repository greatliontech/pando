package tree

import "github.com/greatliontech/pando/internal/node"

// The tests' pre-verdict shapes over the layouts: every reader and
// writer answers a structure verdict as an error now; a test over a
// well-formed page never meets one, so these shims take the old shape
// and fail loudly on a verdict.

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func search(l Leaf, c *node.Config, page []byte, key []byte, kb *[]byte, tc node.TailCompare) ([]byte, *node.ExtentRef, bool) {
	v, ve, hasVE, ok, err := l.Search(c, page, key, kb, tc)
	must(err)
	if hasVE {
		return v, &ve, ok
	}
	return v, nil, ok
}

func del(l Leaf, c *node.Config, page []byte, sc *node.Scratch, key []byte, tc node.TailCompare) ([]node.ExtentRef, bool) {
	freed, ok, err := l.Delete(c, page, sc, key, tc)
	must(err)
	return freed, ok
}

func decodeAll(l Leaf, c *node.Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *node.KeyExtentRef, ve *node.ExtentRef)) {
	must(l.DecodeAll(c, page, kb, sink))
}

func decodeSeps(b Branch, c *node.Config, page []byte, kb *[]byte, sink func(s node.Sep)) {
	must(b.DecodeAll(c, page, kb, sink))
}

func descend(b Branch, c *node.Config, page []byte, key []byte, tc node.TailCompare) node.UnitID {
	id, err := b.Descend(c, page, key, tc)
	must(err)
	return id
}

func sepAt(b Branch, c *node.Config, page []byte, i int, kb *[]byte) node.Sep {
	s, err := b.SepAt(c, page, i, kb)
	must(err)
	return s
}

func appendMessage(l BufferedBranch, c *node.Config, page []byte, m node.Msg) bool {
	ok, err := l.AppendMessage(c, page, m)
	must(err)
	return ok
}

func bufferCount(l BufferedBranch, c *node.Config, page []byte) int {
	n, err := l.BufferCount(c, page)
	must(err)
	return n
}

func bufferAt(l BufferedBranch, c *node.Config, page []byte, i int) node.Msg {
	m, err := l.BufferAt(c, page, i)
	must(err)
	return m
}

func sidecar(l BufferedBranch, c *node.Config, page []byte) (node.UnitID, bool) {
	id, ok, err := l.Sidecar(c, page)
	must(err)
	return id, ok
}

func resetBuffer(l BufferedBranch, c *node.Config, page []byte) (node.UnitID, bool) {
	id, ok, err := l.ResetBuffer(c, page)
	must(err)
	return id, ok
}

func setSidecar(l BufferedBranch, c *node.Config, page []byte, side []byte, id node.UnitID) bool {
	ok, err := l.SetSidecar(c, page, side, id)
	must(err)
	return ok
}

func spillMessage(l BufferedBranch, c *node.Config, page []byte, side []byte, sc *node.Scratch, m node.Msg) bool {
	ok, err := l.SpillMessage(c, page, side, sc, m)
	must(err)
	return ok
}

func sidecarCount(c *node.Config, side []byte) int {
	n, err := node.SidecarCount(c, side)
	must(err)
	return n
}
