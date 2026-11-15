# Consolidation candidates

Lands: 2 (`docs/plans/unified-engine.md`).

## Code collapses

- **Two enumerations of page layouts.** `internal/node.DeriveInlineT` names known leaf and branch type bytes in its predicates while the root package's layout table lists offered public layouts; export the node-tier layout enumeration and assert root-table completeness in `layouts_test.go`.
- **Logical-key predicate duplication.** Unify logical-key equality (`len(a) == len(b) && len(a) >= w && bytes.Equal(a[:len(a)-w], b[:len(b)-w])`, with `w == 0` never merging distinct keys and short keys standing alone) onto `node.SameLogicalKey` across leaf cursors, `mergeCursor.NextLogical`, leaf `VersionRunEnd`, and split pivot selection.
- **Double registry pass in `walkReach`.** Fold `walkReach` (sweep marking and clone reach) onto `Scrub`'s single-pass leaf-hook shape so registry frames are verified and records served in one structural walk.
- **Three create-then-install shapes.** Factor a shared temporary-beside-path create/cleanup/install helper in `internal/pager` behind `DB.Create`, `pager.Create`, and `pager.WriteImage`.

## Performance candidates

- **Zero-allocation warm `View` reads.** Eliminate the per-call heap allocations in warm `DB.View` + `tx.Tree` + `Get` / `Cursor` paths (bound method closures, cursor structs, and group-decode sinks) while preserving `-race` fresh-handle poisoning parity.
- **Leaf-header `ExtentCount`.** Store `uint16` count of overflow extent references in leaf header bytes `[10:12]` (`REQ-format-leaf-extent-count`) so extent walks skip leaf entry header scans in `O(1)` when `ExtentCount == 0`.
- **Validated-copy rebuild decode check.** Measure rebuild decode overhead on owned shadow copies during split/spill profiles and retain bounded decoders if the difference is within measurement noise.
