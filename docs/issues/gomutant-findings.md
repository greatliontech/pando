# gomutant/gofresh findings from the pando triage sessions

One file gathering every tool finding this repo's mutation-triage
work surfaced, for shipping upstream in batches. Items 1-6 and 9-10
land in the gomutant repo; item 7's clause strings live in gofresh
(dynamicstate.go, view.go, closure/maximal.go) and route there.
Each item names its evidence; claims verified against the tool's
own source during review are marked so.

## 1. Kill-evidence invalidation on test addition — RESOLVED upstream; confirm

Observed on the earlier installed build: adding tests invalidated
whole findings (a full-tree `run --plan` decomposed 682 targets as
415 never-measured, 21 target-closure, 2 dynamic-state, and 244
whose only staleness reason was `derived oracle changed (added:
...)`), forcing full re-measures after every test-adding session.

Review verified the mechanism already landed upstream: the
killer-drift carve-out (gomutant `8a4b678`, "feat(serve):
killer-drift composes grown oracle sets and flagged candidate
evidence"; `docs/specs/results.md`
"Derived oracle growth is the third carve-out"; decision line
"served: derived oracle grew by N tests"), and the currently
installed binary carries it — 279 of this repo's 304 records
already persist per-kill `Killer` evidence. Batch content: confirm
the carve-out serves as intended on this repo's next test-adding
cycle, and route any residue through gomutant's own
`docs/issues/fold-growth-into-generalized-drift.md`.

## 2. Layer promotion re-executes instead of re-pinning

Dirty-worktree measurement banks to the machine-local layer; after
a commit makes the tree identical to what was measured, promotion
required full clean-tree re-measures — the promotion runs observed
here re-executed the full candidate set (771 and 665 candidates
respectively; the counts ride commit messages `0f3bfa8` and
`cc76d64`'s bank notes). When the committed
tree's pins match the local records byte-for-byte, promotion could
be a pin comparison, not an execution. (Possibly subsumed by the
same drift machinery as item 1 — the batch should ask.)

## 3. Stale advisory content in the campaign lock file misleads readers

Review of gomutant's source refutes any lock defect: the lock is a
kernel-released flock, a crashed campaign never leaves a stale
LOCK, and a second live campaign already refuses by name
(campaignlock_unix.go). What remains: the lock FILE persists by
design (the unlink race), so its advisory pid/start-time content
outlives dead holders — this repo's `findings.json.campaign`
currently names a long-dead pid, and a human or agent reading the
file concludes a campaign is running. Batch content: a small ask —
mark or refresh the advisory content on read (e.g. the refusal path
alone rewrites it), or document that the file's content is
meaningless without the flock.

## 4. No attestation amendment path

`attest` refuses a duplicate ("already attested"), so a wrong or
hedged reason string cannot be corrected in-tool. Three review
rounds in this repo hit attestation record defects of distinct
kinds: a false mechanism (reservation where the equivalence held by
write order; commit `022995f`'s review trail), a reversed
inequality in a recorded argument (commit `befbb44`), and two
records filed against the wrong site entirely (mis-siting; commit
`0f3bfa8`). All repairs were direct edits of the machine-local
findings JSON, re-validated via `explain` — a path the tool neither
supports nor audits. Direction: an amend/replace verb (prior reason
retained in the record), refused only when the mutant is no longer
a survivor.

## 5. Survivor records do not carry the mutated text

`findings`/`explain` report operator + file:line:col; the generated
replacement text is not shown. Column arithmetic against source
mis-identifies operands. Concrete case: on

    if j >= iN || (i < sN && bytes.Compare(sc.msgs[sFirst+i].Key, sc.msgs[iFirst+j].Key) <= 0) {

the survivor "boolean operand: -> true" at col 28 mutates the whole
`bytes.Compare(...) <= 0` operand, while a reader at that column
sees the start of the call and probes the wrong sub-expression
(this repo misfired exactly that probe before `ephemeral`
disambiguated). Direction: store and display the replacement
snippet on the record, as `ephemeral` results already display their
edits.

## 6. never-executed bucketing on one switch-case guard operand

One mutant — file `meta.go:139:14`, "boolean operand: -> true" on
`case okA && okB:` in a recovery-selection switch — is bucketed
never-executed while its same-line sibling mutants were KILLED
(hence executed), and the oracle demonstrably drives every switch
row. Either the bucket means something subtler than "the mutated
position never executed" — then the advice string ("extend a test
to reach it") misleads — or attribution mis-buckets this
case-guard operand shape. Singular but reproducible on this repo's
banked record.

## 7. Verifiability clauses: dependency vars and callback receivers (gofresh)

Three clause strings (verbatim from gofresh: dynamicstate.go
"... escapes writable", view.go "subject accepts caller-supplied
dynamic behavior", closure/maximal.go "testing runtime value
escapes analyzable receiver") were hit:

- an in-repo bench sink (a package var written in init): a
  legitimate flag; fixed on the pando side by converting to a
  noinline function returning a local — the reference case.
- `github.com/zeebo/xxh3.key escapes writable`: an init-once,
  version-pinned DEPENDENCY variable — the documented `--vouch`
  case. Suggestion: the clause message could point at `--vouch`
  directly.
- "subject accepts caller-supplied dynamic behavior" (symbols
  taking comparator/callback parameters) and "testing runtime value
  escapes analyzable receiver": both leave records permanently
  unverifiable with no stated remediation path, and callback-taking
  APIs are much of a codebase's interesting surface. Ask: per-clause
  guidance on what discharges them, or a vouch-like caller
  assertion for callback parameters.

## 8. Caller-timeout ergonomics on long runs

A `run --timeout 0` killed by its caller's own deadline loses the
summary line; the incremental bank held (one campaign's results
were recovered across three separate launches — commit `825f1e1`),
but partial state is only discoverable by diffing the document. A
periodic checkpoint summary in the log (every N targets) would make
interrupted runs self-describing.

## 9. The 1-minute default oracle timeout under campaign load

Distinct from item 8: with the machine saturated by a campaign's
parallel mutants, a legitimately slow package baseline exceeded the
default 60s per-oracle ceiling and failed its baseline probe
(observed on this repo's tree-tier package; noted in commit
`825f1e1`'s campaign trail). Direction: scale the default with
observed baseline duration, or surface the failure as
"raise --oracle-timeout" rather than a bare baseline failure.

## 10. Module-root scoping excludes sibling-module test surface

gomutant roots at the module; a nested module in the same repo
(this repo's comparison-bench module) sits outside the mutation
domain, so probes touching it fell back to hand-run staged-copy
edits. Likely by design; the batch should ask whether multi-module
repos are in scope, and if not, get the boundary documented.

Lands: user decision (shipped upstream in batches)
