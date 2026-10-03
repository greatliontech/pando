# pando overview

pando is a single-process, embedded, ordered key-value storage engine for
Go: copy-on-write B+trees — with buffered, B-epsilon-style interior nodes
as a per-tree option — over a memory-mapped file allocated in fixed
units with per-tree node sizes,
prefix-compressed leaves with restart groups, snapshot reads that borrow
directly from the map, and shadow-paging durability with no log.

pando targets two concrete consumers. mindns, an authoritative DNS server:
read-dominated, values stored in DNS wire format and served without
copying, batchy zone updates, one short read view per query. protodb, a
protobuf database: layered multi-version concurrency control with
hybrid-logical-clock version suffixes, atomic multi-tree commits, ranged
tombstones, and background garbage collection, all built above the engine.
Two prior engines inform the design: grove, the single-process proof of
concept this engine replaces, and gmdb, the multi-process sibling whose
mechanisms carry over wherever they are not entangled with cross-process
coordination.

## How to read these specs

The settled design is split across `docs/specs/*.md`, compiled and
verified with stipulator. Each spec opens with a scope statement, declares
its load-bearing requirements explicitly, and is self-contained for a
reader scoped to that file. Coverage deferrals are stipulator gap records;
tracked work that is not requirement-shaped lives under `docs/issues/`.

## Terminology

**unit** (term): the fixed-size quantum of storage, allocation, and
reclamation accounting; every durable byte of a database belongs to
exactly one unit, and every durable reference is a unit id.

**page** (term): a contiguous run of units written and retired as
one thing — the grain of structure and copy-on-write. A tree's node
pages are node-size runs (a per-tree declaration over the unit);
the engine's own structures declare their runs where they are
specced — meta slots in a fixed head region, retired-log segments
at a fixed size, overflow runs unit-granular — so every "page" in
these specs reads as the run its owning contract sizes.

**tree** (term): one named, ordered keyspace within a database — a B+tree
of pages hanging from a per-tree root, published and versioned as part of
the database's single root swap.

**commit** (term): the act that makes a write transaction's changes
visible: flushing its freshly written pages and performing one root swap.

**root swap** (term): the atomic publication step of a commit — installing
a new meta root that references the new per-tree roots of every tree the
commit touched.

**snapshot** (term): a read view pinned to one committed root; the unit of
read isolation and of page-reclamation accounting.

**version suffix** (term): a per-tree, fixed-width trailing region of the
key that orders the versions of one logical key; byte order over the whole
key is version order, and the engine sees the suffix as structure, never
as semantics. Two keys hold versions of one logical key exactly when
their lengths are equal and their bytes before the suffix agree; a key
shorter than the width carries no suffix and is its own logical key.

**consumer** (term): a system embedding pando and owning every semantic
above ordered bytes — key encodings, version meaning, retention, and
indexing.

## Root requirements

**REQ-core-cow** (invariant): A page reachable from any committed meta
— through its root or any other pointer-reachable durable structure the
meta names — MUST NOT be modified in place; a mutation writes its result into freshly
allocated pages, so every committed state remains intact until
reclaimed.

**REQ-core-commit-atomic** (invariant): A commit MUST publish all of its
changes, across every tree it touched, through exactly one root swap — an
observer sees the whole commit or none of it.

**REQ-core-commit-order** (invariant): Commits MUST be totally ordered,
each producing the sole successor of the previous committed state;
concurrent write activity inside the engine never relaxes this order.

**REQ-core-snapshot-isolation** (invariant): A snapshot MUST observe
exactly the committed state it pinned, for its whole lifetime, regardless
of later commits.

**REQ-core-zero-copy** (behavior): Values returned by reads MUST be
borrowed slices referencing the memory-mapped file, valid until the owning
snapshot is released, for every tree declaring no stored-byte transform in
its storage strategy.

> Keys reconstructed from prefix-compressed pages may be served from a
> per-cursor buffer; the borrowed-reference contract covers values. The
> borrow contract is the per-tree default, never silently forfeited: a
> transform-bearing strategy declares owned-byte returns for its tree,
> priced at adoption (docs/specs/storage-strategies.md,
> REQ-strat-read-return).

**REQ-core-single-open** (behavior): Opening a store file MUST refuse,
with a typed error and before reading or writing it, while another open
of the same file is live in any process — the exclusion an exclusive
advisory lock of the flock kind on the store file itself, held for the
open's lifetime and released by close and by the holding process's
death — and an open that cannot take that lock for any reason refuses.

> Two live engines over one shadow-paged file interleave root swaps
> and recovery write-backs: corruption no consumer can see coming. The
> engine owns its structure, so the refusal is the engine's, at open,
> where it protects every consumer rather than only those that
> remember to wrap. The lock kind is contract because other tools
> observe it.

**REQ-core-create** (behavior): Creating a store MUST make a fresh
store at a path that does not exist — the file created exclusively
under a temporary name beside the path, the store lock taken before
any byte is written — run the caller's initializer as the store's
first committed update, make that commit durable in either sync
mode, no commit preceding it, and only then install the file at the
path by an exclusive rename and make the name durable by a directory
barrier, returning the open handle; where the path names nothing
before the install — an open racing the creation finds it absent,
never a file that is not yet a store — so a crash before the install
leaves nothing at the path, at most the temporary beside it, which
no open or creation is refused by; an initializer that fails, or a
creation refused at any step, removes the temporary and returns the
failure; a path that exists, whatever it holds, is refused with a
typed error before anything is written, and of concurrent creations
of one path exactly one installs, the others refused with that
error; and opening a store never creates one — a missing path is
refused with a typed error.

> The exclusivity of the path, the install as one rename made
> durable, and the first commit under the commit protocol before
> anything is installed are what only the engine can do soundly; a
> consumer building a store at a temporary name and installing it by
> an exclusive link re-derives them with a second link aliasing the
> live store until unlinked and a hard-link requirement on the
> directory. The
> creation writes no slot of its own because the first commit's slot
> is the one fact that makes the file a store, and the path names
> the file only once that slot is durable: a consumer that stamps its
> identity in the initializer never meets a store at its path it did
> not make, and an opener never judges a creation in flight. The
> install is a rename with no replacement (EEXIST when the path
> exists), never a replacing rename — which would lose an earlier
> installer's valid store — and never a second link, so no residue
> ever aliases the live store; a filesystem without the exclusive
> form refuses the creation, typed as unsupported and before the
> initializer runs (the install's rename is probed at the creation).
> The temporary is named `.<name>.create-<random>` beside the path —
> the name's first 200 bytes, so a store name up to the filesystem's
> limit still creates: a crash can leave one, as space, and its
> removal is an operator's — the engine cannot tell a leftover from
> a creation in flight. An open that created would turn a missing or
> mistaken path into an empty store that reads as success.

**REQ-core-recovery** (behavior): Opening a database after a crash MUST
either yield the state of the most recent durable commit, with no log
replay — the last durable meta root already denotes a complete,
consistent state — or, when the configuration cannot serve that state
(for instance, a mapping bound below the recovered allocation
frontier), fail with an error: never open partially or fault later.

**REQ-core-simulation-seam** (behavior): A consumer's deterministic
simulation MUST be able to drive the engine, unmodified, through the
host's machinery alone — a simulated filesystem's crash and fault
axes, process death, the clock — the engine exposing no crashpoint,
injection or scheduling surface of its own; what such a simulation
may assume is this contract and nothing finer: after a host crash,
the state REQ-core-recovery and REQ-format-crash-model name — in
every-commit sync every Update that returned nil, in anchored sync
at the least the state of the last Checkpoint or Close that returned
nil, never an inconsistent state, and more only as subset
persistence moves recovery forward; an Update, Checkpoint or Close
that returned the fault latch's error is in doubt — absent, or
adopted by the next reopen (REQ-format-adopted-meta), never past its
own commit and the commits that returned before it — and any other
Update that returned
an error, its closure's own or the engine's refusal, published
nothing of its closure (REQ-batch-failure-isolation,
REQ-batch-publication-failure); under an injected fault, the answers
REQ-format-failed-barrier, REQ-reclaim-space-edges,
REQ-batch-publication-failure and REQ-core-corruption-verdict name —
an Update refused whole, the store latched until reopened, an Open
refused with the edge's error, every verdict of untrusted bytes as
`ErrCorrupt`, never a partial publication; and across a process's
death, the store lock's release (REQ-core-single-open).

> The host-level simulation IS the seam: a crash the consumer
> schedules between its closure's return and its Update's return
> lands inside the commit's own I/O, which a simulated disk's
> latency makes a positive span of virtual time wherever the commit
> does disk I/O (every-commit sync's barriers, either mode's page
> writes), deterministic per seed; every point a consumer's recovery
> pin depends on reaching is a position in that span or a crash
> between two Updates — a point inside the consumer's own code
> before or after an Update is the consumer's to park at, and needs
> nothing of the engine — so no hook the engine would have to keep.
> The engine's own simulation tier runs this way (the `dst` build
> tag under the godst toolchain; README: Simulating the engine), and
> is the witness of what the clause states.

**REQ-core-offline-copy** (behavior): A byte-for-byte copy of a store
file taken while no engine holds it open — after a Close that
returned nil, before its next Open — MUST open to the state its
source was closed at: the file is the whole store, with no sidecar
file and no lock residue the copy carries (the lock is advisory and
released at close). A copy of a file an engine holds open is not a
store the engine vouches for — copy-on-write reuse overwrites units
in place while the meta slots advance — and a consistent copy of a
live store is producible only by the engine, through its clone verb.

**REQ-core-clone** (behavior): A held snapshot MUST be able to
produce, at a path that does not exist, a store file holding exactly
the state it pins — the pinned meta as the image's one slot, with
its seq, root, frontier and flags, and every unit the state reaches
through the complete structural walk (the registry, every tree's
node frames, sidecar chains and extent runs) byte-identical at the
same unit id, each frame and run verified against its digest as it
is read, so a rotten source refuses the clone as `ErrCorrupt` and
leaves nothing at the path — written under the creation discipline
(REQ-core-create: a temporary beside the path, the data barrier, the
slot, the slot barrier, the exclusive install, the directory
barrier), so the path names a complete store or nothing whatever
interrupts the clone, a path that exists refused as the creation
refuses it; where the source's writers, snapshots and maintenance
continue throughout and the image never observes them, the pin
holding every reached unit off reuse (REQ-reclaim-interval); the
image's units the state does not reach are holes the clone leaves
unwritten, its retired-page log empty and its leak mark set
(REQ-reclaim-drop-lenient's signal), so the clone's cost is the
reached units' and the image's first sweep returns every hole to its
pool; any published state is cloneable in either sync mode — the
image's durability is its own, independent of whether the source has
anchored the state — and a clone neither advances nor requires the
source's anchor; and opening the image yields a store whose
registry, per-tree configuration and every tree's keys and values
are those a reader of the snapshot observes.

> The image is verbatim rather than compacted because every pointer
> a page holds names a unit id: relocating units would rewrite every
> frame and re-digest it, a second encoder of the whole format; the
> holes cost no storage (the file is sparse) and the sweep already
> owns their reclamation. The log is dropped rather than copied
> because every unit it lists is unreachable from the pinned state,
> exactly what the sweep re-enters, and a copied chain would carry
> consumed-but-unused entries the source itself leaks until a sweep.
> A filesystem copy of a live store can produce neither: reuse
> rewrites units in place while the meta slots advance, so the copy
> carries the live header over a mix of states. The clone is a
> function of a pinned state — a verb of the snapshot, not of the
> store — so it forecloses no pin that outlives the process: a
> durable named state would clone through the same verb.

**REQ-core-corruption-verdict** (behavior): Every verdict that the
store cannot be trusted — a read that trips a stored digest or a
structural check, an open that refuses a rotten or malformed file,
every fault a scrub reports, a sweep refused on a mismatch — MUST
reach the consumer as one sentinel, `ErrCorrupt`, reachable through
`errors.Is` at the public surface and carrying beneath it which of
two kinds it is: `ErrDigest`, a stored digest did not match the
bytes (the medium changed them), or `ErrStructure`, the bytes are
not a well-formed page, record or file — the format violated, or an
invariant the engine's own structure should have upheld failed —
where a non-empty file in which no slot carries the store's magic
is malformed, and one whose slots carry it — whatever their version
bytes — but none verifies is the medium's (a store at its path always
holds a durable verifying slot, its first commit before the install
and then one slot per commit with the sibling untouched, and a crash
tears only the slot being replaced, so none verifying means a durable
slot was changed); a consumer's errors.Is reaches all three. An empty
file is malformed like any file in which no slot carries the magic —
never a store, nothing in it ever durable; a store being created is
absent from its path until it is one (REQ-core-create); an absent path
is refused as absent, never created.
The verdict is the engine's only answer to bytes it cannot parse: no
content of a page, record or file, however it rotted — before its
verification or after it, under a reader, a writer or a walk — makes the
engine fault its host or read outside the page it was given; a
reader's checks bound every read to that page, and content that
parses but is wrong is the once-per-version verification's accepted
exposure, never a crash — for a reader. A write re-verifies every
frame it shadows, at the copy, and every frame it reads a page name
from and retires or adopts without shadowing it, at the read —
caches notwithstanding, and before anything of the batch can
commit — so no commit shadows, retires, relocates or adopts a page
named by a frame rotted after its verification; a write's
navigation reads stay the reader's exposure.
A configuration the file cannot serve (a unit size other than the
file's, a mapping bound below its frontier, a format version other
than the engine's) is a refusal of the configuration, never a
corruption verdict.

> A consumer decides between restoring a medium and reporting an
> engine fault; opaque text decides nothing. The two kinds are what
> the engine already knows at the point of refusal, so withholding
> them would cost the consumer the decision for no saving.

**REQ-core-reclaim-safety** (invariant): A page MUST NOT be reallocated
while it is reachable from a live snapshot's meta or from the most
recent durable meta — through the root or any other pointer-reachable
durable structure the meta names.

> Under a relaxed sync mode the durable root lags the newest committed
> root; a crash recovers to that older state, so the pages it references
> stay off-limits even when no live snapshot pins them.

**REQ-core-tree-structure** (invariant): Every tree MUST be a
single-rooted B+tree in which byte-lexicographic descent routes each
leaf-resident key to exactly one leaf, every leaf lies at the same
depth, and each branch separator bounds the keys of the subtrees it
divides — for every build path: incremental writes, deletes, and bulk
load alike. A buffered tree's undelivered messages reside in interior
buffers along their keys' descent paths, above the leaf the same
routing will deliver them to.

> This is the invariant the commit and snapshot rules cannot see: a
> misrouted separator or an uneven collapse satisfies every durability
> clause while reads silently miss live keys. Uniform depth is also
> load-bearing for cost claims stated elsewhere (whole-tree walks and
> subtree retirement are proportional to pages, not to worst paths).

**REQ-core-write-completeness** (invariant): A write of any key and
value a tree's declared shape admits MUST NOT be refused for want of a
division of the tree's pages, under every insertion order: a full
leaf's merged entry set always divides into two pages the layout
builds, at a restart-group size no larger than the layout's cap.

> The B+tree contract is stated over reads; this is the write-side
> clause it presupposes. Page encodings make fit depend on where a
> restart group opens, so which divisions are buildable is not a
> contiguous range of pivots — a split that assumes one can refuse a
> valid write as corruption while every read-side clause still holds.

**REQ-core-tree-enumeration** (behavior): A transaction MUST enumerate,
in byte order, the consumer-openable tree names within a name range,
from the same state its reads observe — the committed state it started
from with its own creates and drops applied — on every transaction
kind: a read view, a write transaction, a snapshot's view, and a
scoped write transaction of a parallel apply, whichever registry mode
carries its creates and drops.

> The registry is the one truth of which trees exist. A consumer that
> keeps its own catalog and walks it instead carries a second source of
> truth and a consistency obligation the engine cannot see; a span
> walk that cuts across many trees enumerates the engine's own truth
> in the cost of the trees it meets.

**REQ-core-reserved-names** (behavior): Tree names carrying the byte
`0x00` are the engine's, and the engine MUST keep them out of a
consumer's reach: creating one is refused, opening one directly is
refused, enumeration omits them, and opening a database whose
registry holds a reserved-form record that is not a logical name
followed by the history suffix, with that logical tree present, fails
whole rather than opening partially.

> The reserved form is the whole pairing mechanism of a logical tree's
> split into hot and history trees (history-store.md): no record
> widening, no link field, no manifest. The namespace rule is a root
> clause because enumeration is the first code that rests on it.
> Reserving `0x00` in consumer names is a public-surface break, taken
> pre-v1 with no installed base (no consumer names a tree with it), and
> the open-time validation is what protects a database written before
> the rule or by a foreign writer. The engine's own walks — the
> maintenance loop's — serve reserved-form trees like any other; only
> a consumer's reach is refused.

**REQ-core-key-neutrality** (invariant): The engine MUST NOT interpret
key bytes beyond byte-lexicographic order and the tree's declared version
suffix width; clocks, retention, version semantics, and key encodings
belong to consumers.

**REQ-core-no-merge** (structural): The public API MUST NOT expose
user-defined merge operators or any read-time value-combination hook.

## Non-goals

Multi-process access. gmdb is the multi-process engine in this family;
pando trades that capability for the freedoms of a single address space —
in-process reader accounting, no cross-process sharing; open-time
exclusion only (REQ-core-single-open), no shared lock file.

Sustained high-rate small independent commits. Shadow paging pays a
root-path rewrite plus fsync per commit where a log-structured engine pays
an append; group commit and commit pipelining narrow the gap, and the
remainder is accepted. The boundary is revisited only if a real deployment
presents a sustained tiny-commit rate that group commit cannot absorb.

Engine-maintained secondary indexes. Consumers maintain their own indexes
through atomic multi-tree commits; an engine-level indexer would duplicate
that machinery without the consumer's semantics.

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Data structure | copy-on-write B+tree; per-tree buffered interior nodes (B-epsilon) as an option | unbuffered trees keep the pure zero-copy read path; buffering absorbs scattered small-write fan-out (postings, covers, multi-emit index entries) without changing the read contract |
| Durability | shadow paging — dual meta slots, atomic root swap, no write-ahead log | instant open with no replay; commit is one bounded publication step; recovery is reading the newest valid meta |
| Read path | read-only mmap, borrowed slices, restart-group prefix compression | zero-copy hot path; density from key compression rather than block compression, which would break borrowing |
| Write path | copy into slab buffers, pwrite at commit; a fresh-region builder may write through an mprotect window over its in-flight pages | pages reachable from the recovery anchor or any live snapshot — everything above the reclaim floor — are never writable through the map, and a window is exactly its run at the platform's protection granularity, so a stray write can corrupt only the in-flight build, which fails visibly; the slab path remains the one portable commit path, the window a Linux-gated bypass for bulk builds and large values |
| Concurrency | many snapshot readers, single serialized commit publication | readers never block and are never blocked; writer-side concurrency below the publication point stays an implementation freedom |
| Version storage | page-level via pinned roots and epoch-based reclamation; key-level via the consumer-declared version suffix | the engine stays semantics-free; protodb layers hybrid-logical clocks above it, mindns declares no suffix at all |
| Key order | byte-lexicographic, no pluggable comparators | consumers use order-preserving encodings (canonical DNS name codec, bit-inverted clock suffixes); prefix compression and restart groups stay valid |
| Checksums | 8-byte xxh3-64 page footers, on by default | bitrot defense proportional to a file format that is the single source of truth |
| Large keys and values | inline up to a threshold, overflow extents past it, for keys and values alike | key size never bounded by page size; comparisons resolve in the inline prefix except on deep ties |
