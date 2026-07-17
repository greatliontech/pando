# Read-side page validation

Lands: 3.

The write side of the page frame is built (type bytes written and
tested); the read side's rejection duties land where foreign bytes first
enter the process — the pager/file open and page-access path:

- **Type-byte rejection** (the reader half of REQ-format-page-type): a
  page whose type byte the reader does not recognize is an error, never
  a decode attempt.
- **Page-digest verification** (REQ-format-page-digest,
  REQ-format-run-digest): verify on first access per transaction when
  checksums are enabled; the node tier already reserves the trailing 8
  bytes via its content-end arithmetic.
- **Structural corruption bounds**: page-id reachability against the
  file extent, overflow-run cross-checks — corrupt input yields an
  error, never SIGBUS/OOM (the gmdb backport ledger carries the
  mechanism inventory).
