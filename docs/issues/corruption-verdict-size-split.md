# The corruption verdict's size split at a store path

REQ-core-corruption-verdict classes a file whose slots carry the
magic but none verifies by its size: malformed (`ErrStructure`) when
no larger than its meta region, the medium's (`ErrDigest`) when
larger. The split was justified by a creation torn before its first
commit was durable — a file at the path with a torn slot A and
nothing past the meta region. Since the create verb installs a store
at its path only once its first commit is durable, no such file
reaches a store path: a magic-bearing file there whose slots all fail
is a store that lost its one slot — by the clause's own definition
the medium's kind — and the split answers `ErrStructure`.

Reproducer: create with a nil initializer (an empty first commit
writes nothing past the meta region — the shape the pager's
TestOpenRefusesTwoRottedSlotsByTheFilesExtent/torn-first-commit pins
as `ErrStructure` today), flip one byte of slot A, Open:
`ErrStructure`, where the clause's definition of `ErrDigest` ("the
medium changed them") applies.

The fork (the user's call; a verdict flip is soundness-sensitive):

- Retire the split: a magic-bearing file with no verifying slot is
  always the medium's. True at every store path; a file holding a
  torn first commit is reachable only through an injected vfs or a
  temporary copied into place, which the clause need not serve.
- Keep the split: a consumer that copies or restores files by hand
  keeps the "nothing durable past the meta region is lost" hint at
  the cost of misnaming a store that lost its one slot.

Lands: user decision — the fork above.
