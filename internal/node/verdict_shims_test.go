package node

// The tests' pre-verdict shapes: every reader and writer answers a
// structure verdict as an error now; a test over a well-formed page
// never meets one, so these shims take the old shape and fail loudly
// on a verdict. The verdict tests call the fallible forms directly.

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func search(l leaf, c *Config, page []byte, key []byte, kb *[]byte, tc TailCompare) ([]byte, *ExtentRef, bool) {
	v, ve, hasVE, ok, err := l.Search(c, page, key, kb, tc)
	must(err)
	if hasVE {
		return v, &ve, ok
	}
	return v, nil, ok
}

func insert(l leaf, c *Config, page []byte, sc *Scratch, e Entry, tc TailCompare) bool {
	ok, err := l.Insert(c, page, sc, e, tc)
	must(err)
	return ok
}

func del(l leaf, c *Config, page []byte, sc *Scratch, key []byte, tc TailCompare) ([]ExtentRef, bool) {
	freed, ok, err := l.Delete(c, page, sc, key, tc)
	must(err)
	return freed, ok
}

func decodeAll(l leaf, c *Config, page []byte, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) {
	must(l.DecodeAll(c, page, kb, sink))
}

func seekGroup(l leaf, c *Config, page []byte, key []byte, tc TailCompare) int {
	j, err := l.SeekGroup(c, page, key, tc)
	must(err)
	return j
}

func decodeGroup(l leaf, c *Config, page []byte, j int, kb *[]byte, sink func(k, v []byte, ke *KeyExtentRef, ve *ExtentRef)) {
	must(l.DecodeGroup(c, page, j, kb, sink))
}

type leafWalker interface {
	leaf
	extentWalker
}

type extentWalker interface {
	RemapExtents(c *Config, page []byte, remap func(UnitID) (UnitID, bool)) (int, error)
	ExtentRefs(c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) error
}

func remapExtents(l extentWalker, c *Config, page []byte, remap func(UnitID) (UnitID, bool)) int {
	n, err := l.RemapExtents(c, page, remap)
	must(err)
	return n
}

func extentRefs(l extentWalker, c *Config, page []byte, keyExt func(KeyExtentRef), valExt func(ExtentRef)) {
	must(l.ExtentRefs(c, page, keyExt, valExt))
}

func descend(b branch, c *Config, page []byte, key []byte, tc TailCompare) UnitID {
	id, err := b.Descend(c, page, key, tc)
	must(err)
	return id
}

func descendIdx(b branch, c *Config, page []byte, key []byte, tc TailCompare) (int, UnitID) {
	i, id, err := b.DescendIdx(c, page, key, tc)
	must(err)
	return i, id
}

func sepAt(b branch, c *Config, page []byte, i int, kb *[]byte) Sep {
	s, err := b.SepAt(c, page, i, kb)
	must(err)
	return s
}

func decodeSeps(b branch, c *Config, page []byte, kb *[]byte, sink func(s Sep)) {
	must(b.DecodeAll(c, page, kb, sink))
}

func insertSep(b branch, c *Config, page []byte, s Sep, tc TailCompare) bool {
	ok, err := b.InsertSep(c, page, s, tc)
	must(err)
	return ok
}

func remapSepExtents(b branch, c *Config, page []byte, remap func(UnitID) (UnitID, bool)) int {
	n, err := b.RemapSepExtents(c, page, remap)
	must(err)
	return n
}

func sepExtentRefs(b branch, c *Config, page []byte, keyExt func(KeyExtentRef)) {
	must(b.SepExtentRefs(c, page, keyExt))
}

func children(b branch, c *Config, page []byte, f func(UnitID)) {
	kids, err := b.AppendChildren(c, page, nil)
	must(err)
	for _, id := range kids {
		f(id)
	}
}

func appendMessage(l BranchBuffered, c *Config, page []byte, m Msg) bool {
	ok, err := l.AppendMessage(c, page, m)
	must(err)
	return ok
}

func bufferCount(l BranchBuffered, c *Config, page []byte) int {
	n, err := l.BufferCount(c, page)
	must(err)
	return n
}

func bufferAt(l BranchBuffered, c *Config, page []byte, i int) Msg {
	m, err := l.BufferAt(c, page, i)
	must(err)
	return m
}

func mergedRun(l BranchBuffered, c *Config, page []byte, chain []ChainPage, sc *Scratch, dst []Msg) []Msg {
	out, err := l.MergedRun(c, page, chain, sc, dst)
	must(err)
	return out
}

func bufferRead(l BranchBuffered, c *Config, page []byte, key []byte) (Msg, bool) {
	m, ok, err := l.BufferRead(c, page, key)
	must(err)
	return m, ok
}

func sidecar(l BranchBuffered, c *Config, page []byte) (UnitID, bool) {
	id, ok, err := l.Sidecar(c, page)
	must(err)
	return id, ok
}

func resetBuffer(l BranchBuffered, c *Config, page []byte) (UnitID, bool) {
	id, ok, err := l.ResetBuffer(c, page)
	must(err)
	return id, ok
}

func setSidecar(l BranchBuffered, c *Config, page []byte, side []byte, id UnitID) bool {
	ok, err := l.SetSidecar(c, page, side, id)
	must(err)
	return ok
}

func relinkSidecar(l BranchBuffered, c *Config, page []byte, id UnitID) bool {
	ok, err := l.RelinkSidecar(c, page, id)
	must(err)
	return ok
}

func spillMessage(l BranchBuffered, c *Config, page []byte, side []byte, sc *Scratch, m Msg) bool {
	ok, err := l.SpillMessage(c, page, side, sc, m)
	must(err)
	return ok
}

func sidecarCount(c *Config, side []byte) int {
	n, err := SidecarCount(c, side)
	must(err)
	return n
}

func sidecarRead(c *Config, side []byte, key []byte) (Msg, bool) {
	m, ok, err := SidecarRead(c, side, key)
	must(err)
	return m, ok
}

func mergedSeps(c *Config, b branch, page []byte, sc *Scratch, s *Sep, tc TailCompare) []Sep {
	out, err := MergedSeps(c, b, page, sc, s, tc)
	must(err)
	return out
}

func mergedEntries(c *Config, l leaf, page []byte, sc *Scratch, e *Entry, tc TailCompare) []Entry {
	out, err := MergedEntries(c, l, page, sc, e, tc)
	must(err)
	return out
}

// The window and offset helpers in their pre-struct shapes, for the
// tests that read a page's geometry piecewise.
func windowOf(c *Config, page []byte) (lo, hi int, ok bool, err error) {
	g, ok, err := bufWindow(c, page)
	return g.lo, g.hi, ok, err
}

func geometryOf(c *Config, page []byte) (lo, hi int, ok bool, err error) {
	g, ok, err := bufGeometry(c, page)
	return g.lo, g.hi, ok, err
}

func fenceOffOf(c *Config, page []byte) int {
	g, _, err := bufGeometry(c, page)
	must(err)
	return g.fenceOff()
}

func sidOffOf(c *Config, page []byte) int {
	g, _, err := bufGeometry(c, page)
	must(err)
	return g.sidOff()
}
