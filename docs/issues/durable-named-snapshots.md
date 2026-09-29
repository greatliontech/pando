# Durable named snapshots — persistent pins inside the store file

Derived engine-side while deriving the clone verb (the physical
backup, docs/plans/consumer-asks.md chunk 6), not asked by a
consumer.

A `Snapshot` today is an in-memory pin: it dies with the process,
and reclamation's floor is computed from live pins alone. The
copy-on-write-native form of a backup is a pin that survives
restart: a named committed state recorded durably in the meta,
honored by the reclamation floor across process lifetimes, released
by an explicit drop. It buys two capabilities the clone alone does
not: restore to the named state by root swap (instant, in place —
the point-in-time form a consumer's PITR could build on) and
clone-at-leisure from a state that cannot be reclaimed underneath a
long-running copy. It costs a durable term in the reclamation
floor: every named state's pages stay off-limits to reuse and
compaction until dropped, across restarts, so the retention a
consumer configures becomes engine-visible space.

The clone verb does not foreclose this form — a clone takes any
pinned state, in-memory or durable — and this form must pass
Spec-first against the reclamation tier before design: the floor's
inputs gain a persisted term (meta layout, recovery, the RPL's
interval rule, quarantine of an unreadable name set).

Lands: when protodb's consumption contract records its EV2
backup/PITR decision (kv-contract.md E12, EV2 — a row a triage gate
reads): a decision consuming the clone alone closes this as not
needed; a decision asking for engine-side retention or restore by
root swap slots the build. The question it settles: persistent pins
IN ADDITION to the clone verb (retention as engine space, restore as
a root swap, backup copy off the critical path) or the clone alone
(the file as the unit of retention, each copy a full live-page
walk).
