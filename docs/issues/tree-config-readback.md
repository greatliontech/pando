# A tree's persisted config is not readable through its handle

Filed from the protodb consumption work (the needs artifact is
protodb's `docs/substrate/kv-contract.md` E1 — "MVCC trees declare
`SuffixWidth = 13`" — and E2's directory encoding identity; this doc
is the work-queue entry on the engine side, per the operator's
instruction).

`Tx.CreateTree(name, cfg)` persists `TreeConfig` in the registry
record, and `Cursor.NextLogical` reads the persisted `SuffixWidth`
back to group versions. A consumer opening an EXISTING tree
(`Tx.Tree(name)`) has no way to read that config: `*Tree` exposes no
accessor. So the one fact — the tree's suffix width — lives in two
homes (the consumer's code constant it creates trees with, and the
persisted record it later walks with) with no way to check that
they agree at open.

Why it matters for protodb: its version suffix width changed once
already during the swap (12 → 13 bytes, the ordering sentinel). A
directory written under the old width is refused by protodb's
encoding-identity marker, which is a whole-directory discriminator
the consumer must remember to mint on every persisted-format break.
A per-tree agreement check (`declared == expected for this
keyspace`) at every open would make a stale tree unrepresentable
rather than caught by discipline, and would also refuse a tree
created by a foreign writer with the wrong width.

Need (need-level): a read of the persisted `TreeConfig` through the
handle — `(*Tree).Config() TreeConfig` or `Tx.TreeConfig(name)` —
returning the record as persisted (not the caller's cfg).

Lands (protodb side): the pandokv tree-open helpers gain the
agreement check with the dependency bump that carries the accessor.

Lands: 4 (docs/plans/consumer-asks.md — the registry surface chunk:
`(*Tree).Config()` returns the record as persisted, beside the
enumeration).
