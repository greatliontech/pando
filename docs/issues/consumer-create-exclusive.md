# An exclusive create verb: a fresh store created, initialized and installed by the engine

Filed from the protodb consumption work (the needs artifact is
protodb's `docs/substrate/kv-contract.md` §E4 "Single open"; this doc
is the work-queue entry on the engine side, per the operator's
instruction).

`Open` creates the store file with O_CREATE and takes the flock on it,
so a consumer that must stamp an identity into a fresh store before
anyone can open it — protodb writes an encoding marker into the meta
tree so a marker-less file at the store path is foreign by
construction — builds the store at a unique temp name, commits the
marker, closes, and installs the file by an exclusive hard link
(`link(2)`, EEXIST when a concurrent create won), then unlinks the
temp. That dance is the consumer re-deriving what an engine-side
create would own: the exclusivity, the residue class (a partial temp
from a crash mid-build; a second hard link from a crash between link
and unlink, aliasing the live store until swept), the directory fsync,
and a filesystem requirement (hard links) beyond the flock the engine
already requires.

Wanted: `Create(path string, opt Options, init func(*Tx) error)
(*DB, error)` — creates the file exclusively (O_EXCL), takes the lock,
runs `init` as the store's first committed Update, syncs the directory,
and returns the open handle; refuses typed when the path exists (the
consumer then opens it). With it the consumer's create collapses to
one call, no temp name, no residue class, no second filesystem
requirement, and REQ-core-single-open's exclusion covers the create
itself.

Re-derived from the layering axiom: the exclusivity, the directory
barrier and the first commit under the commit protocol are what
only the engine can do soundly at the store path; a consumer
building at a temp name re-derives them with a residue class and a
second filesystem requirement. Engine-side work. Clone (the next
chunk) writes a fresh store file under the same protocol — the
exclusive create with an initializing first commit is the mechanism
it rests on, so the verb lands first.

REQ-core-recovery's wording — an open yields the most recent durable
commit or fails when the configuration cannot serve it — does not
cover a store whose creation crashed before it was durable (today
refused as malformed, nothing lost); the verb's clause owns that
case alongside the refusal of a path that exists.

Lands: 10 (docs/plans/consumer-asks.md — its own chunk, before
clone).
