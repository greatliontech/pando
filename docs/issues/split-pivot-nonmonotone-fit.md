# A page split can choose a pivot whose half does not build

`Put` on a valid key sequence can fail with `ErrCorrupt` ("feasible
right pivot failed to build"). Reproducer, deterministic: the
`ivl-segb` layout (interleaved leaf, segregated branch) with the
`heavykeys` shape at 6000 entries — the oracle of
`TestLoadDifferential`'s `ivl-segb/heavykeys/n6000` case (keys drawn
from `rand.NewPCG(6000, 7)`), its keys sorted, then shuffled with
`rand.NewPCG(343, 343)` and put in that order into a fresh writer:
put number 2070 fails. The differential test itself puts the oracle
in Go map order, so it fails on the orders the runtime happens to
draw — once in a full-suite run, zero in thirty targeted reruns;
the shuffled order above fails every time.

Mechanism (hypothesis, to be confirmed at diagnosis): both split
sites (`internal/tree/write.go`, the leaf split's `kmin`/`kmax`
search and `splitBranch`'s `mmin`/`mmax` search) binary-search the
smallest suffix that fits one page under the claim that fitting is
monotone in the pivot — a suffix of a fitting suffix fits — and then
choose any pivot in `[min, max]`. Group cadence breaks that claim:
which entries are restarts (full keys) depends on the position
within the group sequence, so dropping the first entry of a fitting
suffix shifts every restart and a long key that was prefix-compressed
can become a restart, growing the suffix past the page. The binary
search then returns a `kmin` that fit while some pivot above it,
the balanced one, does not — exactly the failing build. The
segregated branch's shared-prefix encoding has the same
position-dependence. The error is loud and the batch is discarded
(copy-on-write; nothing reaches the file), so this is a refused
in-spec write, not silent corruption.

Fix sketch: make the pivot choice verify the chosen pivot's halves
and step toward `kmax`/`mmax` until both build (fit is monotone on
the prefix side, so a pivot that fits the left keeps fitting as it
moves right, and the suffix side is rechecked per candidate), or
drop the monotonicity claim and search the fitting set directly.
Land with the deterministic reproducer above as a regression test
and the differential test's map-order iteration replaced by a seeded
order so the case is reproducible on every run.

Lands: 3 (docs/plans/consumer-asks.md — folded at the chunk-start
gate as its own change set before the single-open work).
