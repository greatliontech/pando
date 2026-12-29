# File head, node page, and overflow formats

This spec defines the on-disk wire format of the database file head, registry records, fixed 4 KiB allocation units, per-tree node geometry, leaf and branch encodings, B-epsilon message buffers, per-page suffix bounds, and key/value overflow runs. Retired-page-log segments and reclamation rules live in `reclamation.md`.

## Terminology

**entry** (term): one key/value pair encoded inside a leaf page.

**restart group** (term): a run of consecutive leaf entries starting with a full-key restart entry followed by delta entries storing `(Shared, Unshared)` prefix lengths relative to the immediately preceding key.

**separator** (term): a routing key stored in a branch page dividing two adjacent child subtrees; child `i+1` covers keys at or above separator `i` up to separator `i+1`.

**extent** (term): the trailing bytes of an oversized key or value stored outside the node page in an overflow run.

**overflow run** (term): a physically contiguous run of 4 KiB units holding one extent — a 1-unit head page (`0x06`) followed by headerless, footerless follower units.

**inline threshold** (term): the per-tree byte count `T` above which a key stores its bytes past `T` in a key extent; derived from the tree's node size and declared leaf/branch layouts.

**segregated leaf** (term): leaf layout (`0x02`) packing post-prefix entry headers and keys forward from the page header, values in entry order in a contiguous region, and a page trailer holding ascending restart metadata, parallel 4-byte little-endian `u32` post-prefix restart key heads, a page-wide shared prefix, and its 2-byte length.

**interleaved leaf** (term): leaf layout (`0x01`) placing each entry's fixed-width header fields immediately before its key and inline value bytes.

**plain branch** (term): branch layout (`0x03`) storing full separator keys and child pointers in backward-packed cells indexed by a forward `(Offset, KeyLen)` directory.

**segregated branch** (term): branch layout (`0x04`) storing one page-wide shared prefix at content end, contiguous 4-byte little-endian `u32` post-prefix separator key heads ahead of heap-relative `u16` suffix offsets with a sentinel, packed separator suffixes, and a contiguous child-pointer array.

**message** (term): one inline buffered write operation (`Put` or `Delete`, full inline key, and inline value) awaiting delivery down a buffered tree (messages too large for an empty branch buffer window bypass message buffers directly to leaves).

**message buffer** (term): the key-ordered, arrival-stable run of messages stored in a buffered branch's free gap (`0x05`) and optional sidecar chain (`0x07`).

**page linkage** (term): every durable page reference carried by a tree's frames — branch child pointers, buffered-branch sidecar chains, and key or value overflow runs referenced by leaf entries and branch separators.

## File head

**REQ-format-file-head** (wire): A store file MUST begin with an 8 KiB meta region spanning two 4 KiB-disjoint meta slots — slot A at byte offset `0` (unit `0`) and slot B at byte offset `4096` (unit `1`), so data allocations start at unit ID `2` — with anchor writes alternating strictly to the slot not holding the current recovery state (commit `1` writing slot A before `Create` installs the path), recovery selecting the valid slot with the higher `Seq` (slot A on a synthetic tie) and rejecting outer-digest-valid slot pairs whose `StoreID` bytes disagree (`ErrCorrupt` + `ErrDigest`), and each slot holding a 96-byte little-endian record when unencrypted (`Flags` bit `2 == 0`) or a 152-byte encrypted envelope when encrypted (`Flags` bit `2 == 1`, `REQ-format-encryption`):

| offset | field | meaning |
|---|---|---|
| `0:8` | `Magic` | `"pando\x00db"` |
| `8:12` | `Version` `u32` | format version (`3`; `0` is invalid damage) |
| `12:16` | `UnitSize` `u32` | fixed allocation unit size (`4096`; `REQ-format-units`) |
| `16:24` | `Seq` `u64` | monotonic commit sequence (`>= 1`; encrypted in `[16:64]` when `Flags` bit `2 == 1`) |
| `24:32` | `HighWater` `u64` | first unallocated unit ID (`>= 2`) |
| `32:40` | `Root` `u64` | registry B+tree root unit ID (`0` = empty database) |
| `40:48` | `RPLHead` `u64` | oldest retired-page-log segment unit ID (`0` = empty) |
| `48:56` | `RPLTail` `u64` | newest retired-page-log segment unit ID (`0` = empty) |
| `56:60` | `RPLHeadSkip` `u32` | consumed entry count in `RPLHead` |
| `60:64` | reserved | `0` |
| `64:72` | `Flags` `u64` | bit `0`: page/run digests enabled (`0` when bit `2 == 1`); bit `1`: standing leak-sweep mark (`REQ-reclaim-drop-lenient`); bit `2`: store encrypted (`REQ-format-encryption`); bits `3..63`: `0` |
| `72:88` | `StoreID` `[16]u8` | per-store 16-byte CSPRNG identity minted at `Create` (also serves as XAES `Salt` when `Flags` bit `2 == 1`) |
| `88:96` | `Digest` `u64` | XXH3-64 over bytes `0:88` (unencrypted) or `0:88 \|\| 96:152` (encrypted) |
| `96:112` | `KeyCheck` `[16]u8` | `HMAC-SHA256(key, "pando-v1-keycheck" \|\| StoreID)[0:16]` (present iff `Flags` bit `2 == 1`) |
| `112:136` | `Nonce` `[24]u8` | `XAES-256-GCM` meta-slot 192-bit nonce (present iff `Flags` bit `2 == 1`) |
| `136:152` | `Tag` `[16]u8` | `XAES-256-GCM` meta-slot authentication tag (present iff `Flags` bit `2 == 1`) |

**REQ-format-crash-model** (behavior): Under crash or power loss — where each unsynced 4 KiB page-cache block (written via `pwrite` or a map-write window) is independently persisted whole, lost, or byte-torn — recovery MUST yield a complete committed state at or ahead of the last durable anchor and never expose torn or mixed state.

**REQ-format-failed-barrier** (behavior): If an anchor checkpoint barrier, meta-slot write, or meta-slot barrier fails in either sync mode, the engine MUST latch (`ErrFaulted`) and refuse all subsequent reads, writes, and checkpoints until reopened; in `every-commit` sync, a failed pre-slot data barrier aborts the batch cleanly without writing the meta slot or latching the store.

**REQ-format-adopted-meta** (behavior): An adopted meta slot (selected at writable `Open` or adopted from a cross-process peer) MUST be written back and synced by a barrier before the handle writes any commit or shrinks the store so an un-synced page-cached slot from a prior writer cannot be overwritten as the sole fallback.

**REQ-format-registry-record** (wire): Each entry in the registry B+tree (fixed at interleaved leaves, plain branches, `SuffixWidth = 0`, `GroupTarget = 16`, 4 KiB nodes) MUST map the tree's name bytes to a 16-byte little-endian record — with decoders rejecting unknown `LeafType` / `BranchType` values, `Policy` reserve codes above `19`, non-zero `Policy` or `SpillDepth` on non-buffered branches, and `NodeSizeExp > 4`:

| offset | field | meaning |
|---|---|---|
| `0:8` | `Root` `u64` | tree root unit ID (`0` = empty tree) |
| `8:10` | `SuffixWidth` `u16` | trailing version-suffix width in bytes (`0` = none) |
| `10` | `GroupTarget` `u8` | restart-group target (`>= 1`) |
| `11` | `LeafType` `u8` | leaf page type (`0x01` or `0x02`) |
| `12` | `BranchType` `u8` | branch page type (`0x03`, `0x04`, or `0x05`) |
| `13` | `Policy` `u8` | bit `0`: buffer fence enabled; bit `1`: for an enqueue-triggered drain without a linked sidecar, try the child band with the most message bytes first (`DrainFullest`); bits `2..7`: unsigned reserve code `0..19` in units of five percent of node size (`0` = no reserve) |
| `14` | `SpillDepth` `u8` | max buffered sidecar chain length (`0` = in-page only) |
| `15` | `NodeSizeExp` `u8` | node size exponent `0..4` (`4096 << NodeSizeExp`) |

## Allocation units and node geometry

**REQ-format-units** (wire): Storage MUST be allocated, addressed, and retired in fixed `4096`-byte (`4 KiB`) units (`Meta.UnitSize == 4096`, enforced at open), resolving every unit ID `id` to byte offset `id × 4096`, and denominating all public storage counters in 4 KiB units unless a field name explicitly names another unit (nodes, runs, segments, windows).

**REQ-format-unit-attribution** (behavior): `TreeStats` MUST attribute physical unit allocations per live tree (`TreeUnits`, `TreeUnitKinds` across `Leaf`, `Branch`, `Sidecar`, `Overflow`, and `Bulk`), for trees whose drop committed during this open (`DroppedTreeUnits`, `DroppedTreeUnitKinds`, folded atomically with removal from `TreeUnits` and `TreeUnitKinds`), for the registry (`RegistryUnits`, `RegistryUnitKinds`), and for retired-page-log segments (`RPLUnits`) from a consistent snapshot such that each live tree's, dropped-tree aggregate's, and registry's kind counts sum to its total, while `Stats` exposes the zero-allocation scalar `DroppedTreeUnits`, `DroppedTreeUnitKinds`, `RegistryUnits`, `RegistryUnitKinds`, and `RPLUnits` counters.

**REQ-format-node-geometry** (wire): A tree's node page size MUST be `4096 × 2^NodeSizeExp` bytes for `NodeSizeExp` in `0..4` (`4, 8, 16, 32, or 64 KiB`, i.e., `1..16` contiguous units), with `NodeSizeExp > 4` rejected as malformed; tree leaves, branches, and buffer sidecars occupy whole node runs, whereas key and value overflow runs are allocated in `4 KiB` unit multiples regardless of `NodeSizeExp`.

## Page frame

**REQ-format-page-type** (wire): Byte `0` of every node page, sidecar page, overflow head, and RPL segment MUST identify its page type from the table below, with decoders rejecting unrecognized type bytes:

| byte | page kind |
|---|---|
| `0x01` | interleaved leaf |
| `0x02` | segregated leaf |
| `0x03` | plain branch |
| `0x04` | segregated branch |
| `0x05` | buffered segregated branch |
| `0x06` | overflow-run head |
| `0x07` | buffer sidecar |
| `0x08` | retired-page-log segment (`reclamation.md`) |

**REQ-format-page-digest** (wire): When page checksums are enabled (`Meta.Flags` bit `0`, on unencrypted stores), every node page, sidecar page, overflow head, and RPL segment (all frames except meta pages and overflow follower units) MUST carry a trailing 8-byte little-endian XXH3-64 digest over all preceding bytes of the frame, verified on first access to that committed page version within an open.

**REQ-format-encryption** (wire): When a store is created with a non-empty `EncryptionKey` (required to be exactly 32 bytes, with any other non-zero key length failing `Create` and `Open` with `ErrInvalidKey`), the store MUST set `Meta.Flags` bit `2` (`FlagEncrypted`, clearing `FlagChecksums`), use the store's 16-byte CSPRNG `StoreID` (`[72:88]`) as the per-store salt, disable `MAP_SHARED` write windows so no plaintext enters the file mapping or OS page cache, and authenticate and encrypt all durable state with C2SP `XAES-256-GCM` (`24`-byte unique nonces, `16`-byte tags):
1. Each meta slot encrypts `[16:64]` (`Seq`, `HighWater`, `Root`, `RPLHead`, `RPLTail`, `RPLHeadSkip`, reserved `0`) under `AAD = "pnd1-meta" || StoreID[16] || slotIdx(u8) || Flags(u64) || UnitSize(u32) || Version(u32)`, stores `StoreID[16]` at `[72:88]` and `(KeyCheck[16], Nonce[24], Tag[16])` in `[96:152]`, and covers `[0:88] || [96:152]` with outer `Digest` at `[88:96]`; `Open` verifies outer `Digest` first (recovering from a healthy sibling on single-slot tear/rot, or failing with `ErrCorrupt` + `ErrDigest` when neither magic-bearing slot verifies), refuses encrypted/unencrypted key mismatches or failed `KeyCheck` with `ErrInvalidKey` (never `ErrCorrupt`), and refuses tampered ciphertext, mismatched dual-slot `StoreID`, or failed meta AEAD tags after `KeyCheck` with `ErrCorrupt` + `ErrDigest`.
2. Every node page, sidecar page, overflow head, and RPL segment (`0x01..0x08`) reserves its trailing `40` bytes (`Tag[16] || Nonce[24]`) and encrypts `[0 : frameBytes-40]` under 33-byte `AAD = "pnd1" || StoreID[16] || 0x01 || firstUnit(u64) || unitCount(u32)` so page swaps, unit-count truncation/extension, and cross-store transplants fail authentication with `ErrCorrupt` + `ErrDigest`.
3. Every overflow run with `F >= 1` follower units encrypts its `4096 × F` follower bytes into exact `4096 × F` ciphertext bytes at `head+1 .. head+F` under 33-byte `AAD = "pnd1" || StoreID[16] || 0x02 || (head+1)(u64) || F(u32)` and records `(BodyNonce[24], BodyTag[16])` in the plaintext `0x06` overflow head at `[24:64]` before sealing the head page itself.

**REQ-format-version-gate** (behavior): `Open` MUST inspect `Magic` and `Version` before verifying slot digests under format-version-3 rules and refuse any non-`3` non-zero `Version` as an unsupported format version rather than `ErrCorrupt`.

**REQ-format-page-header** (wire): Every node and sidecar page (`0x01..0x05`, `0x07`) MUST start with a 12-byte little-endian header — followed on node pages (`0x01..0x05`) by the 16-byte suffix-bounds pair at `[12:28]` when `SuffixWidth > 0`, and on branch pages (`0x03..0x05`) by the 8-byte child-0 unit ID immediately thereafter:

| offset | field | meaning |
|---|---|---|
| `0` | `Type` `u8` | page type (`REQ-format-page-type`) |
| `1` | `Flags` `u8` | type-specific flags (`0` unless specified) |
| `2:4` | `Count` `u16` | leaf: entry count; branch: separator count; sidecar: `0` (message count in the run trailer only, `REQ-format-message-encoding`) |
| `4:6` | `Aux` `u16` | leaf: restart-group count; segregated/buffered branch: shared prefix length; plain branch/sidecar: `0` |
| `6:8` | `DataEnd` `u16` | leaf/branch: end offset of forward-packed content (groups, directory, or suffix heap); sidecar: `0` |
| `8:10` | `RegionBase` `u16` | segregated leaf: `VBase` (`0` when empty); plain branch: `CellTop` (`0` when empty); others: `0` |
| `10:12` | `ExtOrZero` `u16` | leaf: overflow extent reference count (`REQ-format-leaf-extent-count`); branch/sidecar: `0` |

**REQ-format-leaf-extent-count** (wire): Leaf pages (`0x01`, `0x02`) MUST store in header bytes `[10:12]` (`u16`, little-endian) the exact number of overflow extent references (`KeyExt` plus `ValExt`, `0..2` per entry) present on the page, kept exact across `Build`, in-place `Insert`, and in-place `Delete`, checked against entry flags during full-page validation, and used by extent-reference walks to skip leaf entry decoding in `O(1)` when zero.

## Leaf pages

**REQ-format-leaf-variants** (wire): Every leaf of a tree MUST use the tree's declared `LeafType` (`0x01` interleaved or `0x02` segregated).

**REQ-format-restart-table** (wire): Leaf entries MUST be partitioned into restart groups indexed by 4-byte metadata records (`Offset u16`, `Count u8`, `0 u8`) — growing downward from the content end (`contentEnd - 4*(j+1)` for group `j`) on interleaved leaves (`0x01`), and packed on segregated leaves (`0x02`) as a content-end trailer storing `PrefixLen u16` at `[contentEnd-2 : contentEnd]` (`0` when `Count == 0`, capped at `<= T - 4` whenever any entry carries `KeyExt`), `SharedPrefix` (`PrefixLen` bytes) at `[prefixBase : contentEnd-2]`, ascending parallel 4-byte little-endian `u32` post-prefix restart key heads (`RestartHeads`, `nR × 4` bytes, each packing up to 4 leading post-prefix bytes in big-endian significance right-padded with `0x00`) at `[headsBase : prefixBase]`, and ascending 4-byte metadata records (`RestartMeta`, `nR × 4` bytes) at `[metaBase : headsBase]`.

**REQ-format-group-contiguity** (invariant): Restart groups on a leaf MUST pack contiguously in ascending key order from the end of the fixed header, with `DataEnd` equal to the byte immediately past the last group.

**REQ-format-interleaved-entry** (wire): Interleaved leaf (`0x01`) entries MUST place fixed fields before variable bytes — restart: `Flags u8, KeyLen u16, ValueLen u32, key, [keyExt 12B], valOrValExt`; delta: `Flags u8, Shared u16, Unshared u16, ValueLen u32, unsharedKey, [keyExt 12B], valOrValExt` — with `Shared` never exceeding the predecessor's key length and `ValueLen == 16` when the value is an extent reference.

**REQ-format-segregated-entry** (wire): Segregated leaf (`0x02`) entries MUST store keys stripped of the page's `PrefixLen`-byte `SharedPrefix` — packing `Flags u8, KeyLen u16, VOff u16, keySuffix` (restart) or `Flags u8, Shared u16, Unshared u16, VOff u16, unsharedSuffix` (delta, with `Shared` measured past `SharedPrefix`) in `[hdrEnd:DataEnd]` — and pack `[keyExt 12B] + valOrValExt` contiguously in entry order across `[VBase:metaBase]` with `DataEnd <= VBase` and each entry's payload bounded by the next entry's `VOff` (or `metaBase` for the final entry).

**REQ-format-voff-entry-order** (invariant): In-place splice maintenance of segregated leaf `VOff` slots MUST select adjusted entries strictly by entry index order rather than comparing `VOff` byte offsets so zero-length values sharing an offset are never misclassified.

## Branch pages and separator truncation

**REQ-format-branch-variants** (wire): Every branch of a tree MUST use the tree's declared `BranchType` (`0x03` plain, `0x04` segregated, or `0x05` buffered segregated).

**REQ-format-separator-truncation** (invariant): Every separator promoted between left maximum key `a` and right minimum key `b` (`a < b`) MUST be truncated to `b[:lcp(a, b)+1]` — with leaf splits and sorted bulk loads under `SuffixWidth > 0` choosing a feasible split point between distinct logical keys whenever one exists so version-suffix bytes do not enter branch separators unless a single logical key's versions fill an entire leaf.

**REQ-format-plain-branch** (wire): Plain branch (`0x03`) pages MUST store child `0` after the header, a forward directory of `(Offset u16, KeyLen u16)` records in ascending separator order ending at `DataEnd`, and backward-packed cells (`residentKey + [keyExt 12B] + childID u64`) in `[CellTop:contentEnd]`.

**REQ-format-segregated-branch** (wire): Segregated branch (`0x04`) pages MUST store the page-wide shared separator prefix at the top of content (`PrefixLen <= T - 4` whenever any overflow separator is present, `0` when `Count < 2`), an array of `Count` right-child `u64` unit IDs directly below it (with child `0` after the header), a contiguous array of `Count` 4-byte little-endian `u32` post-prefix separator key heads (`SepHeads`, each packing up to 4 leading post-prefix bytes in big-endian significance right-padded with `0x00`) immediately after child `0`, a forward directory of `Count + 1` heap-relative `u16` offsets (non-decreasing, final sentinel unmarked) directly after `SepHeads`, and packed separator suffixes in `[heapBase:DataEnd]`.

**REQ-format-segregated-heap-bound** (wire): Every segregated branch (`0x04`) and buffered branch (`0x05`) MUST keep its suffix heap length strictly below `32768` bytes (`0x8000`) at all node sizes so directory bit `15` unambiguously encodes the key-extent marker (`REQ-format-branch-overflow-marker`).

## Message buffers

**REQ-format-buffered-branch** (wire): Buffered branch (`0x05`) pages MUST store the page-wide shared separator prefix at the top of content (`PrefixLen <= T` whenever any overflow separator is present, `0` when `Count < 2`), an array of `Count` right-child `u64` unit IDs directly below it (with child `0` after the header), a forward directory of `Count + 1` heap-relative `u16` offsets (non-decreasing, final sentinel unmarked) immediately after child `0` (omitting `SepHeads`), and packed separator suffixes in `[heapBase:DataEnd]`, place all message-buffer structures strictly inside the free gap between the suffix heap (`DataEnd`) and the child-pointer array, and maintain conservative `Flags` bit `3` (`0x08`, `SubtreeBuffered`) set to `1` whenever the page carries any in-page message or linked sidecar OR any descendant `0x05` branch carries bit `3 == 1`, so `Flags & 0x08 == 0` guarantees an empty buffered subtree.

**REQ-format-buffer-window** (invariant): Message-buffer metadata, fence bytes, sidecar head pointer, offset table, and message payloads MUST fit wholly within the branch's free gap; if the gap cannot hold the required metadata, the page carries zero in-page messages without encroaching on the suffix heap.

**REQ-format-message-encoding** (wire): In-page and sidecar message runs MUST store `(Count u16, Bytes u16)` at the top of the run window, a downward-growing `u16` offset table sorted in ascending key order (arrival-stable on equal keys), and forward-appended inline records `Op u8, KLen u16, VLen u16, key, val` (`Op = 0x01` `Put`, `Op = 0x02` `Delete` with `VLen == 0`; messages too large for an empty branch buffer window bypass message buffers directly to leaves).

**REQ-format-buffer-fence** (wire): When enabled (`Flags` bit `0`), a buffered branch MUST store a 50-byte key-prefix fence (`MinLen u8, MaxLen u8, Min[24], Max[24]`) immediately below the child-pointer array, arming `Flags` bit `2` on first message append, widening conservatively across appends and sidecar spills, and resetting only when both the in-page run and any sidecar chain become empty.

**REQ-format-buffer-sidecar** (wire): A buffered branch MAY extend its message buffer (`Flags` bit `1`) via an 8-byte sidecar head unit ID at the top of the buffer region (below any fence) naming a newest-first singly linked chain of at most `SpillDepth` node-sized sidecar pages (`0x07`, 12-byte header followed by `Next u64` at `[12:20]` and one sorted message run); spills merge into the head sidecar or prepend a fresh head up to `SpillDepth`, forcing a child drain instead of exceeding `SpillDepth`, and never mutating committed chain pages in place.

## Page suffix bounds

**REQ-format-suffix-bounds** (wire): On every tree with `SuffixWidth W > 0`, every leaf and branch page MUST store at `[12:28]` the conservative `(Min[8], Max[8])` byte-lexicographic bounds over the leading `min(W, 8)` suffix bytes (left-aligned, zero-padded to 8 bytes) of all entries with `len(key) >= W` reachable through that page (including linked sidecar chains), using `(0xFF..FF, 0x00..00)` when no suffixed entry is reachable, widening on in-place mutation, and recomputing tightly on page rebuild.

## Overflow

**REQ-format-value-extent** (wire): An externalized leaf-entry value MUST be stored as a 16-byte reference (`ExtPage u64, TotalLen u64`) marked by the leaf entry's value-extent flag.

**REQ-format-key-extent** (wire): Any key strictly longer than inline threshold `T` MUST store `key[:T]` inline and `key[T:]` in an overflow run referenced by a 12-byte `(ExtPage u64, TotalLen u32)` record placed after `key[:T]` in interleaved leaves/plain branches and prepended to the entry's value-region slice in segregated leaves.

**REQ-format-tail-compare-park** (invariant): If reading a key extent fails during comparison, the comparator MUST report equality, record the error on the walk state, and abort the enclosing read or write operation with that error before returning any result that depended on the comparison.

**REQ-format-key-extent-cut** (invariant): The inline/extent boundary for overflow keys MUST sit at fixed tree-wide offset `T` regardless of page prefix length so relocating or promoting a separator reuses its key extent by reference.

**REQ-format-overflow-singleton** (invariant): Every leaf entry carrying a key extent MUST occupy its own single-entry restart group (`Count == 1`); delta entries never reference or follow an overflow key within a group.

**REQ-format-branch-overflow-marker** (wire): Branch directory entries carrying an overflow separator MUST set bit `15` (`KeyLen` bit `15` in plain branches; heap-offset bit `15` in segregated branches) and append the 12-byte key-extent reference immediately after the resident separator bytes.

**REQ-format-inline-threshold** (wire): `DeriveInlineT` MUST compute `T` from the tree's node size and declared leaf/branch layouts so every node page of that tree can hold at least two worst-case overflow entries or separators.

**REQ-format-run-contiguity** (wire): An overflow run MUST occupy `1 + ceil(Len / 4096)` physically contiguous 4 KiB units — a 1-unit head page (`0x06`) followed by raw, headerless, footerless follower units holding the contiguous extent bytes.

**REQ-format-overflow-head** (wire): An overflow head unit (`0x06`) MUST encode `Type u8 = 0x06`, `Reserved[1:8] = 0`, `RunDigest u64` at `[8:16]`, and `Len u64` at `[16:24]` — plus `(BodyNonce[24], BodyTag[16])` at `[24:64]` and trailing 40-byte frame AEAD trailer when encrypted (`REQ-format-encryption`), or trailing 8-byte page digest when checksums are enabled — with readers cross-checking `Len` against the referencing descriptor's expected extent byte length and rejecting any mismatch.

**REQ-format-run-digest** (wire): When checksums are enabled, `RunDigest` in `0x06` MUST hold the XXH3-64 digest over the follower extent bytes, verified once per committed run version within an open.

**REQ-format-extent-conservation** (invariant): Every allocated overflow run MUST be referenced by at most one live leaf entry or branch separator per committed state and retired exactly once when displaced, deleted, range-deleted, or dropped.

## Design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Leaf field order | Fixed-width fields precede variable bytes | Enables branchless offset computation ahead of key/value slice bounds |
| Leaf layouts | Segregated (`0x02`) for density/scans; interleaved (`0x01`) for write-hot trees | Tailors splice vs scan trade per tree |
| Leaf extent skip | `ExtentCount u16` in leaf header `[10:12]` | Skips entry-header scans on extent-free leaves in `O(1)` during sweep, drop, and range delete |
| Separator minimization | `b[:lcp(a, b)+1]` + distinct-logical-key split pivot preference | Prevents 13-byte version suffixes from bloating interior branches |
| Suffix bounds | 16-byte `(Min, Max)` per node page | Enables `O(1)` cold-subtree skipping at ~0.4% 4 KiB page overhead |
