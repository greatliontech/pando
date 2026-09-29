# The segregated branch directory cannot address a 64 KiB node

REQ-format-node-geometry admits node sizes up to 64 KiB — "the u16
in-node offset domain" — for every layout, and the engine's geometry
check (`geometryDomainCheck`, maint.go) admits them at CreateTree.
REQ-format-branch-overflow-marker spends bit 15 of the segregated
branch's directory offset field on the overflow-separator marker
(`ovfMark`, internal/node/branch.go), which leaves 15 bits of heap
offset: 32 KiB. The two clauses contradict for the segregated and
buffered branch layouts (the buffered branch shares the segregated
bit layout through `segbBuildInto`) at node sizes above 32 KiB.

Mechanism: `segbBuildInto` writes each directory record as
`uint16(ho)`, `ho` relative to the directory's end, and ORs in
`ovfMark` for an overflow separator. At a heap offset of 32 KiB or
more, a plain separator's record is bit-identical to a marked one,
and `segbSlot` masks bit 15 off before using the offset, so the span
is read from the wrong place — as an overflow form, from 32 KiB too
low. The sentinel record past the last slot loses bit 15 the same
way, so the last separator's end is wrong even on a page with no
overflow separator. Every writer of the directory is affected:
`Build` (the split's right page, the rebuild after a refused
splice, the bulk loader's branch levels), the in-place separator
splice (`uint16(relOff)`, `uint16(o+sl)`), and the buffered branch.
A page holding a falsely marked slot refuses the splice
(`segbHasMarked`) and rebuilds through `Build`, which recreates the
fault.

Reproducer: a tree-tier writer with the interleaved or segregated
leaf and the segregated branch at `node.Config{PageSize: 65536,
GroupTarget: 16}`, fed keys `strings.Repeat("k", 1500) +
fmt.Sprintf("/%08d", r)` for random r in random order: the first
branch page whose heap passes 32 KiB panics in `segbCmp` (observed:
"slice bounds out of range [31694:433]"); the plain branch at the
same geometry runs clean. Reachable in-spec: a tree declared with a
segregated or buffered branch at unit × 2^exp = 64 KiB passes
`geometryDomainCheck` (maint.go) at CreateTree.

The fix is a wire-tier decision, spiked before it is specced:

- re-encode the segregated directory so it addresses the whole
  64 KiB domain (the marker moved out of the offset — a flag in the
  heap span, a marker bitmap, or 2-byte-granular offsets with
  aligned spans), keeping every layout at every admitted geometry;
- or cap the segregated and buffered branch layouts at 32 KiB in the
  geometry check and in REQ-format-node-geometry, which narrows the
  shapes a consumer can declare.

Scored on correctness, robustness, efficiency and quality: both
close the fault; the cap removes a declarable shape to fit the
encoding, which the shape-contract discipline (consumers declare,
the engine serves) weighs against unless a measurement shows no
shape wants the segregated branch above 32 KiB. Until it lands, the
tree-tier density-gap benchmark's large arm runs at 32 KiB.

Lands: 3 (docs/plans/consumer-asks.md — folded at the chunk-start
gate as its own change set after the split-pivot fix, before the
single-open work; the spike decides between the two directions, and
a genuine tie goes to the user with both measured).
