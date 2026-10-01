# A consumer cannot recognize corruption at the public surface

A read that trips a stored digest — a page's trailing digest, an
overflow run's digest — or a structural check fails with the tree's
`ErrCorrupt`, which the public package neither exports nor wraps in
a sentinel of its own: `pando` exports `ErrClosed`, `ErrFaulted`,
`ErrTreeNotFound`, `ErrTreeExists`, `ErrReadOnly`, `ErrUnsorted`,
`ErrOutOfScope`, `ErrSnapshotClosed`, and nothing for a rotten or
malformed page. The tree wraps the pager's digest error with `%v`
(`internal/tree/tree.go`, `frame`), so even
`pager.ErrPageDigest` — itself internal — drops out of the chain,
and the run-digest mismatch in `internal/tree/extent.go` is plain
`ErrCorrupt` text. `Open` refusing a rotten registry is the same
shape.

Consequence: protodb and mindns cannot distinguish "the medium
rotted — restore, repair, or route around" from any other failed
Get or open; every such error is opaque text. The DST bit-rot
schedule and the scrub regression test can only tell because a
`pando_test` package imports the internal sentinels (a
`strings.Contains` on the digest error's text is load-bearing in
the type-byte arm of the head-rot test).

No spec clause states how a digest or structure fault reaches a
consumer: whether reads surface it under a public sentinel, whether
`errors.Is` must reach it through the public API, and whether the
scrub report's fault errors carry the same sentinel. That is a
missing failure mode in the consumer contract, not a fault in an
existing clause, so the spec-amend standing authority (correctness)
does not cover writing it: the clause is new public surface and
enters the spec through the spec-amend channel with the user's
approval at the chunk that lands it.

Need: one public sentinel (say `ErrCorrupt`) that every corruption
verdict — read, open, scrub fault — wraps such that `errors.Is`
reaches it, with the digest-versus-structure distinction preserved
beneath it or documented as not offered; the spec clause stating
it; and the head-rot test and the bit-rot schedule retargeted onto
the public sentinel.

A reachable failure mode the typing must cover: a node page verified
once this open — reads trust the per-open verification cache — whose
header rots afterwards is decoded by the next read as if sound, and
the node tier's decoders index past the page (observed: a registry
leaf's restart count rotted, a name resolved through it, `Search`
slicing at a negative offset); the reader's answer to rot after
verification is today a panic, not a verdict. The drop walk
(DropTree's retirement visit) and compaction's relocation descent
read pages the same way, without a verdict, and compaction runs on
the maintenance loop's goroutine; with checksums off every walk
does, since nothing re-verifies. The decision at the freeze:
bounds-checked decoders surfacing ErrCorrupt, or a stated contract
that reads trust a verified page for the open's life with the scrub
and the sweep's marking as the only detectors — a contract that
cannot excuse the loop's walks crashing the process — either way
the sentinel names it.

Lands: 8 (docs/plans/consumer-asks.md — the Stats contract chunk,
which already decides the typing of the reclaim backlog's ENOSPC
and MaxSize edges; the corruption verdict's typing is decided there
with them, the clause proposed to the user at that chunk).
