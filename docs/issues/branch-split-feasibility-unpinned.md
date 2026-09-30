# The branch split's lower feasibility bound is unpinned

`splitBranch` (`internal/tree/write.go`) bounds the promoted pivot
to the interval where both sides build: `mmax`, how many separators
the left page holds from the front, and `mmin`, the smallest pivot
whose right side fits, then clamps the weight-balanced pivot into
it and refuses an empty interval as corrupt. The upper clamp is
pinned: on segregated pages the weighted median overshoots the left
side's capacity and `TestByteBalancedSplit/seg-segb` fails without
it ("feasible left pivot failed to build"). The lower clamp and the
refusal are not: a mutant fixing `mmin` at 0 survives the tree
package, and so does one loosening the empty-interval refusal by
one — no fixture reaches a split where the balanced pivot's RIGHT
side overflows, or where no pivot fits at all.

Why, inferred from the probes: the balanced pivot halves the
separators' weight (key length plus a constant), and where a
fixture's stored cost diverges from that weight — the segregated
page's shared prefix, an overflow separator's resident prefix
against its stored extent reference — the divergence has loaded
the left side, where the upper clamp catches it. The lower clamp is
the mirror belt: it binds when the right side's stored cost exceeds
its weight share.

Failure mode the belt exists for: a pivot below the interval builds
its right side short — `Build` returns fewer than asked — and the
split's own check refuses it as corrupt ("feasible right pivot
failed to build", the mirror of the left-side error the pinned
clamp prevents), an in-spec write failing on a structurally sound
page. Unpinned, a change to the weight model or a layout's cost
cannot be seen to break that side.

Need: the mirror of the seg-segb fixture — cheap separators on the
left and costly ones on the right (long distinct suffixes past the
segregated prefix, or overflow separators massed at the high end)
with the balanced pivot's right side overflowing — asserting the
split lands inside the interval and both pages build; and one
where no pivot fits, asserting the refusal. Then the two mutants
die. Home: the split property suite (`split_pivot_test.go`).

Lands: 10 (docs/plans/consumer-asks.md — the chunk's close-out
mutation campaign lists these survivors; the fixtures land with the
campaign's disposition, or the survivors are attested with the
argument above and this note promoted to the split's comment).
