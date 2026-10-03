# Node page and overflow formats

This spec pins the on-disk encoding of tree node pages — leaves and
branches — and the overflow machinery for keys and values that exceed
their page-resident portions, plus the file head's meta slots. The
retired-page log and the reclamation contract are pinned in
`reclamation.md`. Layout choices here were settled
by measurement; the numbers and the losing candidates are recoverable via
`git log --all -- spike/leaflayout spike/branchlayout`.

## Terminology

**entry** (term): one key/value pair as encoded in a leaf page.

**restart group** (term): a run of consecutive entries opening with a
restart entry that stores its full key; each following entry stores only
the byte count it shares with its immediate predecessor plus its unshared
tail.

**separator** (term): a key stored by a branch page to divide two
children; the child at or above a separator covers keys from it up to the
next separator.

**extent** (term): the bytes of a key or value past its page-resident
portion, stored in an overflow run outside the node page.

**overflow run** (term): a physically contiguous sequence of pages holding
one extent — a head page followed by headerless follower pages.

**inline threshold** (term): the per-tree byte count, written `T`, above
which a key stores an extent; derived from the tree's node size and
declared layouts.

**segregated leaf** (term): the leaf layout that packs entry headers and
key bytes contiguously from the page front and value bytes, in entry
order, in a separate region below the restart table.

**interleaved leaf** (term): the leaf layout that stores each entry's
value bytes immediately after its key bytes, with every fixed-length field
preceding the variable bytes.

**plain branch** (term): the branch layout storing full separators in
cells addressed by an offset-and-length directory.

**segregated branch** (term): the branch layout storing one shared prefix
once, separator suffixes packed in a heap addressed by an offsets-only
directory, and child pointers in a separate array.

**message** (term): one buffered write — an operation byte, a key, and a
value — awaiting application further down the tree.

**message buffer** (term): the sorted run of messages a buffered branch
holds in its free gap, drained toward children when full.

## File head

**REQ-format-file-head** (wire): A database file MUST open with two meta
slots — slot A at byte offset 0, slot B at byte offset 4096, in
DISTINCT 4 KiB blocks regardless of unit size — each an 80-byte
record at its offset; a slot
write targets the slot NOT holding the newest valid state — the two
slots hold the two most recent durable states, and recovery
selects the valid slot with the higher `Seq`, slot A on a tie. A
creation writes no slot: the store's first commit writes slot A,
its second slot B, and the path names the file only once that commit
is durable (REQ-core-create), so a file at a store path holding no
valid slot was never a store; and a sound store's slots never tie — the
alternation gives them distinct seqs — so the tie rule is the
selection's determinism, not a state the engine produces.
Slot layout (little-endian):

| offset | field | meaning |
|---|---|---|
| 0:8 | `Magic` | `pando\0db` |
| 8:12 | `Version` u32 | format version — 1 (this contract; the prior page-denominated meaning of version 1 is dead history with no installed base, per the pre-v1 clean-break rule). Valid versions start at 1: zero is not a format version, and a magic-bearing slot carrying it is damage, never a version |
| 12:16 | `UnitSize` u32 | allocation unit, fixed at creation (REQ-format-units) |
| 16:24 | `Seq` u64 | commit sequence, monotone |
| 24:32 | `HighWater` u64 | first unallocated unit id |
| 32:40 | `Root` u64 | registry-tree root page (0 = empty database) |
| 40:48 | `RPLHead` u64 | oldest retired-page-log segment (0 = empty log) |
| 48:56 | `RPLTail` u64 | newest retired-page-log segment (0 = empty log) |
| 56:60 | `RPLHeadSkip` u32 | head-segment entries already consumed |
| 60:64 | reserved | zero |
| 64:72 | `Flags` u64 | bit 0: page digests enabled; bit 1: a leak signal stands — a lenient drop left units to the leak-reclaim sweep and no sweep has settled them (REQ-reclaim-drop-lenient) |
| 72:80 | `Digest` u64 | XXH3-64 over bytes 0:72 |

**REQ-format-crash-model** (behavior): Recovery MUST land on a
consistent committed state under the general crash model: at a crash,
each unsynced writeback unit (4 KiB page-cache page) is independently
persisted whole, lost entirely, or torn at an arbitrary byte boundary.
The recovered state is the newest fully durable committed state or an
older committed one — never a mix, never a loss of an older durable
state — and subset persistence of unsynced writes may only move
recovery FORWARD past the durable floor, never into inconsistency.
Bytes written through a map-write window are unsynced writes under
this model exactly like pwritten bytes; synced bytes are outside it
(a returned barrier is durable).

> This is the crash model REQ-core-recovery's selection contract is
> proven against, and the model both crash harnesses drive: the
> engine's safety under it rests on copy-on-write (early persistence
> of data pages is harmless — they are unreferenced until their meta
> lands), commit ordering (a meta slot is written only after its
> state's data barrier, so early meta persistence is an early
> commit), and the slot digest (a torn slot is self-evident and
> recovery falls back).

**REQ-format-failed-barrier** (behavior): After a barrier fails — a
checkpoint's barrier in anchored sync, a slot write or its barrier in
either sync mode — the engine MUST refuse every read and write until
it is reopened, and recovery lands on the newest durable anchor; a
failed data barrier in every-commit sync discards the batch whole,
nothing it wrote referenced.

> A failed writeback leaves the file's unsynced pages neither durable
> nor reliably cached: the kernel drops them from the writeback set
> and marks them clean, so a later barrier covers nothing of theirs
> and any of them may be evicted — after which the mapping serves the
> platter's old bytes. Published-but-unanchored state therefore has no
> copy the engine can vouch for, and a read could observe a page's
> pre-commit content. A failed slot barrier is the same hazard in
> every-commit sync: the slot's state is durable, but the cached slot
> page is valid and evictable, and the aborted batch's successor
> reuses the same units — a reopen adopting that slot over overwritten
> pages would be the corruption. Refusal is the only honest answer;
> the anchored contract already bounds the loss to the unanchored
> window. The residual, stated as the bound it is: writeback can fail
> in the background long before any barrier reports it, and the
> engine learns of it only at its next barrier — every read admitted
> from the failure until that barrier returns its error, and every
> read still in flight then, may observe evicted pages' old bytes; an
> anchored consumer bounds that window by its checkpoint interval. A
> failing medium is outside the crash model this tier proves against.
> Only a failed data barrier in every-commit sync is a clean discard:
> no slot was written, the batch's bytes live in its own buffers, and
> nothing references its units.

**REQ-format-adopted-meta** (behavior): The meta the engine adopts at
open MUST be made durable by a barrier of the engine's own before any
commit is accepted.

> The page cache may hold a slot the platter never received — its
> barrier failed and dropped it, and the process that saw the failure
> is gone. A recovery point the engine has not itself made durable is
> no recovery point: the next commit overwrites the sibling slot, the
> only durable one, and a crash then recovers an older meta over pages
> that state had freed and the commit reused. Writing the adopted slot
> back and barriering it makes the adopted state the platter's before
> anything builds on it; under eviction the read returns the platter's
> own slot and the write-back is a no-op.

> The three `RPL` fields are the retired-page log's chain authority;
> their contract lives in `reclamation.md`. Slots are written only at
> durable anchor points, which is why no anchor field exists — see the
> sync-mode requirement there.

> Alternating by last-written slot — not by `Seq` parity — means a torn
> meta write can only damage the slot being replaced, never the newest
> durable one recovery falls back to; the digest makes the tear
> self-evident. Seq parity would coincide in every-commit sync but
> breaks under anchored sync, where consecutive checkpoint seqs can
> share parity and a torn write would destroy the only recent slot.
> The fallback protects against the in-flight write's crash window,
> during which the fallback state is still the reclaim anchor and its
> pages are untouched; bitrot of an already-durable newest slot is a
> different posture — detected by digest, fallback best-effort. The
> fixed slot-B offset makes the two slots BLOCK-DISJOINT at every
> unit size — a torn block-0 writeback can never reach slot B, and
> the old ascending probe collapses to one fixed read. The meta
> region is the file's first 8 KiB (unit ids below 8192/UnitSize
> are never allocated), so no data byte shares a block with either
> slot, and every unit size places its slots identically to the
> prior 4 KiB layout. One digest
> family — XXH3-64 — serves
> the slots and the page digests.

> `Root` names the registry tree — the tree of trees: one entry per
> named tree carrying its root page and per-tree configuration
> (REQ-format-registry-record). Publishing the registry root IS the
> multi-tree root swap: every tree a commit touched becomes visible
> through this one field or not at all.

**REQ-format-registry-record** (wire): A registry entry's key MUST be
the tree's name and its value the 16-byte record (little-endian):

| offset | field | meaning |
|---|---|---|
| 0:8 | `Root` u64 | the tree's root page (0 = empty tree) |
| 8:10 | `SuffixWidth` u16 | declared version-suffix width (0 = none) |
| 10 | `GroupTarget` u8 | restart-group size target |
| 11 | `LeafType` u8 | leaf layout's page type byte |
| 12 | `BranchType` u8 | branch layout's page type byte |
| 13 | `Policy` u8 | flush-policy bits, below |
| 14 | `SpillDepth` u8 | sidecar chain bound: 0 = no sidecar, k = full in-page runs spill into a chain of at most k sidecar pages before a drain is forced |
| 15 | `NodeSizeExp` u8 | node-size exponent: the tree's node size is UnitSize × 2^NodeSizeExp (see §"Allocation units and node geometry") |

`Policy` bits (zero is the default behavior): bit 0 — buffered pages
carry the fence band; bit 2 — drains deliver only the fullest
child band (with a sidecar chain linked the forced drain is always
full). Bit 1 and bits 3-7 are reserved-zero (bit 1 once carried the
single-sidecar toggle; the `SpillDepth` byte is its sole successor —
one field, no agreement to maintain). A reader rejects unknown bits,
rejects a non-zero `Policy` on a non-buffered `BranchType`, and
rejects a non-zero `SpillDepth` on a non-buffered `BranchType`;
`NodeSizeExp` validity is the node-geometry requirement's
(§"Allocation units and node geometry").

The registry tree itself is fixed: interleaved leaves, plain branches,
no version suffix, group target 16, 4 KiB nodes.

## Allocation units and node geometry

Storage is accounted in one fixed quantum — the allocation unit —
and structured in per-tree node sizes above it. The unit is the
denomination of every reference and every reclamation interval; a
node is a contiguous run of units whose length the owning tree's
registry record declares. One unit everywhere keeps the whole
durability plane — allocation, the retired-page log, the free
pool's interval coalescing, defragmentation — single-unit interval
algebra: a vacated node returns to the pool as an ordinary
interval, adjacent frees coalesce into larger servable runs, and no
size-class structure exists to corrupt.

**REQ-format-units** (wire): Storage MUST be allocated, addressed,
and retired in fixed-size units — a power of two between 1 KiB and
4 KiB chosen at database creation and immutable for the database's
lifetime — with every durable reference (registry root, child and
sidecar pointers, overflow heads, high-water mark, retired-run
entries) a unit id resolving as byte offset = id × UnitSize. Every
public counter reporting storage is denominated in units; a counter
counting anything else — nodes, runs, segments, windows — says so
in its name.

**REQ-format-unit-attribution** (behavior): The engine MUST attribute
its physical writes per tree in units: `TreeUnits` the units each
named tree produced this open — shadow copies, fresh allocations,
extent runs — counted at allocation (an upper bound on durably
written units: a serial batch's rollback or abort discards
allocations already counted, a shard-applied batch retires them
instead and counts exactly; the same bound holds of `RPLUnits` when
a batch composed its segments and then aborted), `RegistryUnits`
the registry tree's and `RPLUnits` the retired-page log's segments,
and `TreeUnitKinds` (`RegistryUnitKinds` for the registry) each
count decomposed by the node kind produced — Leaf, Branch, Sidecar,
Overflow, Bulk — taken from one snapshot so the kinds sum to the
total.

**REQ-format-block-cohort** (invariant): Every write the engine
issues MUST cover only whole 4 KiB-aligned blocks composed entirely
of bytes the issuing batch owns — a written block never contains
committed bytes. Equivalently: free space — pooled intervals and
the allocation frontier alike — is servable to a batch
only in whole blocks (a freed sub-block interval becomes servable
when its block wholly frees — the pool's interval coalescing is
what promotes it; the frontier advances, and REQ-maint-release
lowers it, in whole blocks), while one batch may pack several of
its own
sub-block nodes into one block it writes once, composed. The ONE
exemption is the meta-slot write: it alone overwrites committed
bytes, and its torn-write safety is REQ-format-file-head's
dual-slot rule, which places the slots in distinct blocks. At
`UnitSize` = 4 KiB the rule is vacuous for data — today's
behavior. The 4 KiB block is the assumed device/filesystem
atomicity granule of the primary platform; a platform with a
larger granule raises the constant, a creation-time property like
the unit.

> This preserves the engine's device-level copy-on-write exactly: a
> torn or lost block can only damage the in-flight batch's own
> data, which the meta barrier keeps unreachable — never a
> committed neighbor, because committed bytes are never inside any
> written range. Without it, a sub-block write is a read-modify-
> write of its surrounding device block and power loss could damage
> committed co-resident units. Node runs LARGER than a block span
> whole blocks the batch owns and need no further alignment (the
> mapping is one contiguous VMA), as today's larger page sizes
> already do. Runs written through an mprotect map-write window
> (the fresh-region bulk path) additionally start and end on
> OS-page boundaries — on the primary platform the same 4 KiB
> granule, one shared alignment predicate in the allocator.

**REQ-format-node-geometry** (wire): A tree's node size MUST be
`UnitSize × 2^NodeSizeExp` for the exponent its registry record
carries (byte 15), at most 64 KiB — the u16 in-node offset domain,
with the emptied-page caveat REQ-format-page-header records at the
largest checksumless geometry — and a reader rejects an exponent
exceeding it; every
node-page requirement of this specification — the page header, the
digest, restart tables, suffix bounds, message-buffer windows, and
sidecar pages — applies over the node's whole unit run, each node a
self-contained frame. A tree's sidecar pages are NODE pages of that
tree — node-run-sized, their content end the node's, despite the
established "sidecar overflow page" naming — while overflow VALUE
and KEY extent runs are unit-granular for every tree (content
rounds up to units, not to node sizes).

> The exponent encoding makes a non-power-of-two node size
> unrepresentable rather than validated, and per-tree geometry is
> single-sourced in the registry record: a reader resolves every
> pointer of a tree at one declared node size — never
> part-one-size, part-another.

## Page frame

**REQ-format-page-type** (wire): The first byte of every node and overflow
head page MUST identify the page's type and layout variant, and a reader
rejects a page whose type byte it does not recognize:

| byte | page |
|---|---|
| `0x01` | interleaved leaf |
| `0x02` | segregated leaf |
| `0x03` | plain branch |
| `0x04` | segregated branch |
| `0x05` | segregated branch with a message buffer |
| `0x06` | overflow-run head |
| `0x07` | buffer sidecar |

(`0x08`, the retired-page-log segment, is the reclamation tier's;
docs/specs/reclamation.md.)

> The type byte is what keeps layout variants per-tree and future variants
> additive rather than format-breaking.

**REQ-format-page-digest** (wire): When the database enables page
checksums, every page except overflow-run follower pages and the meta
pages MUST end with an 8-byte XXH3-64 digest over the page bytes that
precede it; a meta page's slot carries its own digest, and its bytes
past the slot are semantically empty and unprotected. A digest is
verified on the first access to that committed page version within one
open of the database.

**REQ-format-version-gate** (behavior): Opening a database whose format
version is any version other than the current one MUST classify it by
its magic and version fields alone, without digest verification under
the current checksum family, and refuse by version name.

> A digest family can change between format versions; requiring the
> current family to verify a prior-family file misdiagnoses every old
> file as corrupt, by construction.

**REQ-format-page-header** (wire): Every node page MUST open with a
12-byte header:

| offset | field | meaning |
|---|---|---|
| 0 | `Type` u8 | page type and layout variant |
| 1 | `Flags` u8 | type-scoped bits (the buffered branch's fence/sidecar/armed bits are pinned in the message-buffer requirements) |
| 2:4 | `Count` u16 | entries (leaf) or separators (branch) |
| 4:6 | per-class u16 | leaf: restart-group count; branch: page-prefix length |
| 6:8 | `DataEnd` u16 | leaf: byte where the last content group ends; plain branch: the directory's end; segregated branch: the heap's end |
| 8:10 | per-class u16 | segregated leaf: value-region base; plain branch: lowest cell offset |
| 10:12 | reserved | zero |

The 16-byte suffix-bounds pair, when the tree declares a version
suffix, follows the header; on branch pages the 8-byte
below-first-separator child pointer follows next, and content begins
after it. An emptied page stores 0 in its [8:10] slot — the true region
end equals the content end, which exceeds the field at the largest
checksumless geometry.

## Leaf pages

**REQ-format-leaf-variants** (wire): Every leaf entry of a tree MUST be
encoded in the tree's declared leaf layout, either the segregated leaf or
the interleaved leaf.

**REQ-format-restart-table** (wire): A leaf page MUST encode its entries
in restart groups described by a table of fixed-size records at the
content end, one per group in key order, the table growing downward
from the content end — record `j` occupies the four bytes ending `4j`
bytes below the content end:

| field | size | meaning |
|---|---|---|
| `Offset` | u16 | page offset of the group's restart entry |
| `Count` | u8 | entries in the group |
| reserved | u8 | zero |

> Group sizes are explicit on disk, so a page outlives any change to the
> tree's configured group-size target.

**REQ-format-group-contiguity** (invariant): Leaf groups MUST pack
contiguously in table order from the fixed header, the recorded data end
naming the byte where the last group ends.

**REQ-format-interleaved-entry** (wire): Interleaved leaf entries MUST
place every fixed-length field before the variable bytes:

| form | encoding |
|---|---|
| restart | `Flags` u8, `KeyLen` u16, `ValueLen` u32, key bytes, value bytes |
| delta | `Flags` u8, `Shared` u16, `Unshared` u16, `ValueLen` u32, unshared bytes, value bytes |

A delta's `Shared` never exceeds its predecessor's key length, and an
entry whose value is an extent stores the 16-byte reference as its
value bytes with `ValueLen` 16.

**REQ-format-segregated-entry** (wire): Segregated leaf entries MUST store
headers and key bytes in the key region and locate their value by an
absolute u16 page offset, the value's length given by the next entry's
offset in entry order, or by the value region's end for the last entry:

| form | encoding |
|---|---|
| restart | `Flags` u8, `KeyLen` u16, `VOff` u16, key bytes |
| delta | `Flags` u8, `Shared` u16, `Unshared` u16, `VOff` u16, unshared bytes |

The value region is packed in entry order: the first entry's `VOff`
is the page's `VBase`, every later entry's is at or past its
predecessor's (past the predecessor's references, when it has them),
the last entry's content ends at the restart table, and the key
region's `DataEnd` is at or below `VBase`; a delta's `Shared` never
exceeds its predecessor's key length.

**REQ-format-voff-entry-order** (invariant): Any maintenance of segregated
value offsets MUST decide which entries to adjust by entry order, never by
comparing value addresses.

> Zero-length values make adjacent entries share a value address; an
> address rule misclassifies the boundary entry.

## Branch pages

**REQ-format-branch-variants** (wire): Every separator of a tree MUST be
encoded in the tree's declared branch layout — the plain branch, the
segregated branch, or the segregated branch with a message buffer.

**REQ-format-plain-branch** (wire): A plain branch page MUST hold a
below-first-separator child pointer, a forward directory of
(`Offset` u16, `KeyLen` u16) records in key order, and backward-packed
cells of full separator bytes followed by an 8-byte child pointer —
every cell at or above `CellTop`, which is 0 only on an empty page.

**REQ-format-segregated-branch** (wire): A segregated branch page MUST
hold the separators' shared prefix once at the content end, an
offsets-only directory of heap-relative u16 records with one sentinel
naming the heap's extent — the records non-decreasing in directory
order and the sentinel never marked — suffix bytes packed in key
order, and an 8-byte-per-child pointer array below the prefix.

> Offsets are heap-relative so growing the directory by one slot moves
> the heap base without rewriting stored offsets.

**REQ-format-segregated-heap-bound** (wire): A segregated branch's
suffix heap MUST end below 32 KiB at every node size, its directory
records' bit 15 being the overflow marker
(REQ-format-branch-overflow-marker).

> At or below 32 KiB nodes the page bounds the heap first; above, the
> offset domain does, and a node holds as many separators as it
> admits. A built page stores the separators' shared prefix once, so
> shared-prefix keys rarely approach the bound; a page grown by
> splicing from a single separator carries no prefix and reaches it
> sooner. The inline threshold's derivation keeps two worst-case
> overflow separators inside the same bound for trees that declare
> this branch.

## Message buffers

**REQ-format-buffered-branch** (wire): A buffered branch page MUST be a
bit-valid segregated branch whose message buffer occupies only the free
gap between the suffix heap and the pointer array, so that descending the
page never reads buffer state and an empty buffer costs nothing.

**REQ-format-buffer-window** (invariant): Buffer bookkeeping MUST occupy
only the gap; a page whose gap cannot hold the bookkeeping carries no
buffer state at all.

> The demonstrated violation: at high separator loads the gap shrinks
> below the bookkeeping size, and unguarded meta writes stomp the suffix
> heap — corrupting separators while the descend identity silently breaks.

**REQ-format-message-encoding** (wire): Buffered messages MUST be encoded
as a sorted run in key order, arrival-stable within a key — the order
established by the offset table: table slots are maintained in key
order while message bytes append in arrival order, so a table walk IS
the sorted run and an append never moves stored message bytes:

| field | encoding |
|---|---|
| run meta | `Count` u16, `Bytes` u16 at the region top |
| offset table | u16 per message, growing down from the meta |
| message | `Op` u8, `KLen` u16, `VLen` u16, key bytes, value bytes |

**REQ-format-buffer-fence** (wire): A message buffer MAY carry a fence — a
conservative key-prefix band of `MinLen` u8, `MaxLen` u8, and two 24-byte
prefixes — that reads consult before searching the run; the fence widens
on append and resets only when the buffer — including any linked
sidecar chain — empties. The fence's presence
is recorded in bit 0 of the page's flags byte, its validity in bit 2 —
armed by the first widen, cleared by every reset — and the fence block
sits directly below the pointer array.

> The armed bit exists because an all-zero band is ambiguous: zero-length
> message keys are legal, so a genuinely-armed empty-prefix band must
> stay distinguishable from a never-widened one — re-seeding over it
> could false-skip a buffered empty-key read.

**REQ-format-buffer-sidecar** (wire): A message buffer MAY extend into a
CHAIN of sidecar overflow pages, newest-first from the head id the
branch stores: each sidecar page holds one sorted run of messages,
carries its own type byte, an 8-byte next-sidecar id directly after
the fixed header (0 = chain end), and no suffix-bounds pair — its
messages are covered by the branch page's bounds, widened as messages
arrive — with its run occupying the bytes between the id field and
the content end. Run age is chain position: the in-page run holds
strictly newer messages than the head sidecar's, and each chain
page's run holds strictly newer messages than its next's; a drain
merges every run with the older run's entries first on equal keys.
The branch records the extension in bit 1 of its flags byte and
stores the chain head's page id as an 8-byte field at the top of the
buffer region, below the fence block when one is present. The head
sidecar absorbs spills (the in-page run merges into it) until it
cannot; a further spill then links a fresh empty head whose next is
the former head, and a spill that would exceed the tree's declared
`SpillDepth` forces a drain instead — the chain never grows past the
bound.

> Both flag bits change how the gap region parses (the run-meta position
> shifts by the fence block and the id field), so the page is
> self-describing: a reader derives the buffer window from the flags,
> count, prefix length, and data end alone. (The flags byte here is
> the BRANCH page's — its bit 1 marks the extension and is unrelated
> to the registry Policy byte's retired bit 1.) No chain page ever
> receives new MESSAGES except the head, and link fields are
> rewritten only on pages the writing batch owns (fresh allocations
> and shadows), never in place on a committed page — a spill epoch
> costs one head rewrite, not a chain rewrite, and buffered reads
> consult the in-page run and then the chain newest-first, so the
> first hit is the newest version.

## Page suffix bounds

**REQ-format-suffix-bounds** (wire): Every node page of a tree with a
declared version suffix MUST carry a 16-byte pair of the
byte-lexicographic minimum and maximum over the bound regions of every
suffix reachable through it — the bound region being the suffix's leading
`min(W, 8)` bytes for declared width `W`, each bound stored left-aligned
and zero-padded to 8 bytes — maintained conservatively: widened on
mutation, never narrowed in place, recomputed exactly on page rebuild.
A key shorter than `W` carries no suffix and contributes no region; a
page whose reachable entries contribute no regions stores the empty
interval — minimum all-`0xFF`, maximum all-`0x00`.

> The aggregation is structural: the engine compares raw suffix bytes and
> never interprets them (key neutrality). Under the intended consumer
> convention the leading 8 bytes are a wall clock stored bit-inverted, so
> the byte-minimum bound denotes the newest wall-clock time; a
> changed-since-T consumer maps its plain time window to inverted byte
> bounds, and the conservative over-cover semantics are unaffected. At
> the tree's fixed declared width the zero padding is uniform across
> bounds, so it never distorts their order.

> The bounds are a cold-subtree skipper for changed-since-T scans; under
> logical-key-major sort, warm pages span wide time ranges and
> point-in-time reads prune poorly. Per-child bounds were rejected on
> fanout arithmetic (8 to 24 bytes per child); per-page bounds cost 16
> bytes and copy-on-write path rewrites make interior maintenance free.

## Overflow

**REQ-format-value-extent** (wire): A value stored outside its page MUST
be represented by a 16-byte reference of `ExtPage` u64 and `TotalLen` u64
with an entry-header flag marking the form; the interleaved leaf stores
the reference in place of the inline value, and the segregated leaf
stores it as the entry's value-region content.

**REQ-format-key-extent** (wire): A key longer than the inline threshold
MUST store its first `T` bytes as the entry's resident key and the
remainder in an extent named by a 12-byte reference of `ExtPage` u64 and
`TotalLen` u32; the interleaved leaf places the reference after the
resident bytes, and the segregated leaf prepends it to the entry's
value-region content.

> Reference placement in the value region keeps the segregated search
> region pure key bytes; the reference is read only when a comparison
> ties through all resident bytes.

**REQ-format-tail-compare-park** (invariant): A tail comparison that
cannot read a key extent it requires MUST report equality, park the
failure, and have the failure surfaced by every operation whose walk
may have consumed the tie, before that operation's result is trusted.
Parked ties make stored-key order non-strict within the affected
walk; an operation never returns a silently wrong result under them.

**REQ-format-key-extent-cut** (invariant): The resident/extent cut of an
overflow key MUST fall at absolute key byte `T` regardless of the holding
page's state, so that moving the key between pages carries the extent by
reference.

**REQ-format-overflow-singleton** (invariant): An overflow-key leaf entry
MUST be the restart entry of a group of one; delta entries never share
bytes with or against a key whose bytes are not page-resident.

**REQ-format-branch-overflow-marker** (wire): A branch cell holding an
overflow separator MUST mark the form in bit 15 of its directory record —
the `KeyLen` field in the plain branch, the offset field in the
segregated branch — with the resident portion covering the separator from
the page prefix's end to `T`, immediately followed by the separator's
12-byte key-extent reference: in the plain branch between the resident
bytes and the child pointer, in the segregated branch as the trailing 12
bytes of the entry's heap span (excluded from resident-length arithmetic
by the marked adjacent offsets).

**REQ-format-inline-threshold** (wire): The inline threshold MUST be
derived from the tree's node size and declared leaf and branch
layouts such that every page type can always hold two entries of
worst-case overflow form.

**REQ-format-run-contiguity** (wire): An overflow run MUST occupy
physically consecutive pages, its follower pages carrying no header and
no digest footer, so a value of any size is one contiguous byte range.

> This is what keeps the zero-copy value contract unconditional: a
> per-page footer would punch holes through a multi-page value.

**REQ-format-overflow-head** (wire): An overflow run's head page MUST
hold no extent content — the extent bytes start at the first follower —
opening with (little-endian):

| offset | field | meaning |
|---|---|---|
| 0 | `Type` u8 | `0x06` |
| 1:8 | reserved | zero |
| 8:16 | `RunDigest` u64 | XXH3-64 over the extent bytes; zero when checksums are disabled |
| 16:24 | `Len` u64 | the extent's byte length |

The remainder is reserved to the trailing page digest, which the head —
unlike its followers — carries like any node page; a reader
cross-checks `Len` against the referencing entry's length and rejects a
mismatch.

> The three overflow constraints only compose this way: run contiguity
> demands the content be one unbroken range, the page-digest rule
> exempts only followers and meta pages, so a content-bearing head
> would either punch its trailing digest through the range or go
> digest-unprotected. The accepted cost is one page of overhead per
> extent — a one-byte overflow tail occupies two pages; the inline
> threshold keeps extents rare and large.

**REQ-format-run-digest** (wire): When the database enables page
checksums, an overflow run's head page MUST carry an XXH3-64 digest over
the extent bytes, verified on the first access to that committed page
version within one open of the database.

> Committed pages are immutable until reclaimed, so one verification per
> page version delivers the same bitrot defense as re-verifying per
> transaction at a fraction of the cost; reallocation of a reclaimed
> page id invalidates its verified state. The same cadence governs the
> trailing page digests.

**REQ-format-extent-conservation** (invariant): Every extent MUST be
referenced by exactly one live entry or separator, or be retired; a path
that removes or replaces entries without visiting them individually —
bulk subtree retirement, in-place displacement — retires the extents it
unreferences.

> The two demonstrated leak shapes are rewrite paths that displace an
> entry without freeing its extent, and whole-subtree retirement that
> frees interior pages without walking the separators they hold.

> A version suffix can fall inside a key's extent when the logical key
> alone exceeds `T`; comparisons between versions of such a key then
> resolve through extent reads. This degradation is accepted — it
> requires logical keys near the page-size scale — and the engine's
> statistics surface is expected to count extent-resolved comparisons so
> a workload that hits this path is visible in production.

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Leaf field order | fixed-length fields before variable bytes | next-entry arithmetic overlaps the key copy; measured faster on both tested microarchitectures, never slower |
| Leaf default layout | segregated | densest on every corpus, best full-page decode, top-tier point search; mutation pays a bounded splice premium borne by write-heavy trees, which pick interleaved |
| Delta base | immediate predecessor | anchored deltas provably never compress better (sorted-lcp) and their splice is not cheaper |
| Group-size default | 6 | search latency rises steadily with group size while density saturates at 6; explicit on-disk counts make the default freely tunable per tree |
| Branch default layout | plain for small hot trees, segregated for large trees | separator minimization already removes most compression opportunity; full keys are the latency floor, segregation buys up to +42% fanout where prefixes survive |
| Branch prefix truncation alone | rejected | dominated: identical to plain at zero prefix, slower than plain and less dense than segregated otherwise |
| Delta-compressed branches | rejected | probe-mix-sensitive latency, rebuild-class splice, narrow density niche |
| Key extent reference size | 12 bytes, u32 length | keys beyond 4 GiB are outside any consumer's space; 4 bytes matter in the interleaved search path |
| Value extent reference size | 16 bytes, u64 length | value refs never sit in a search path, so the width is free; no cap forced on value size |
| Run digest granularity | whole-run, head-resident | preserves follower contiguity; verification amortizes per transaction like page digests |
| Buffer organization | sorted run | beats append logs on the full message lifecycle and on reads, both measured rounds; child-tagged logs dominated |
| Buffer fence | optional | costs 11-16ns per message, buys ~8x on out-of-band reads; value depends on band width at the node's level |
| Buffer placement and flush policy | runtime choices, one wire shape | in-page and sidecar-extended buffers share the encoding; the tree-tier model prices the trade per workload (spill wins scattered and hot-spot streams, is unproven for burst-local ones) |
| Per-tree buffering | epsilon dial, including off | burst-local workloads measured net-negative under buffering — a geo-shaped tree declares no buffer and pays nothing by construction |
| Suffix bounds granularity | per page, not per child | per-child costs ~40% fanout on exactly the trees that want the property |
