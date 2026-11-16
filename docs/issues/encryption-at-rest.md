# Store-level AEAD encryption-at-rest

Lands: Chunk 6 of `docs/plans/unified-engine.md`.

Implement optional store-level authenticated encryption-at-rest at the `file` / `pager` boundary using Go standard-library `crypto/aes` + `crypto/cipher` (`XAES-256-GCM` with 192-bit CSPRNG nonces and zero third-party dependencies):

- Encrypt whole node/sidecar/RPL frames, overflow runs (storing the follower extent nonce + GCM tag in the encrypted `0x06` overflow head so follower units retain exact 4 KiB geometry), and meta slots with domain-separated `AAD` binding `(storeSalt, kind, firstUnit, unitCount)` so page swaps, splices, and cross-store transplants fail authentication (`ErrCorrupt` wrapping `ErrDigest`).
- Include a per-store salt and key-commitment check in the meta envelope so missing/wrong keys fail `Open` cleanly with a typed configuration error (`ErrInvalidKey`) rather than `ErrCorrupt`.
- Disable `MAP_SHARED` write windows when encrypted so zero plaintext bytes enter the OS page cache or touch disk, and serve committed reads from an epoch-retired `Snap`-pinned plaintext frame cache (`0 B` RAM and `0.0%` overhead when unencrypted, preserving borrowed slice lifetimes across `View` and `Snapshot`).
