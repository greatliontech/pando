#!/usr/bin/env bash
# The deterministic-simulation tier: the real engine in godst bubbles
# (crash schedules over the simulated host filesystem, seed-swept
# goroutine scheduling). Runs under the godst fork toolchain with cgo
# off and the dst build tag; the fork's GOROOT rides the binary.
#
#   scripts/test-dst.sh [extra go-test args]
#
# The wrapper install is environment-specific (the developing
# machine); CI installs it from github.com/greatliontech/godst.
set -euo pipefail
GODST="${GODST:-godst}" # the fork wrapper on PATH (greatliontech/godst); override with a path
if ! command -v "$GODST" >/dev/null 2>&1; then
  echo "godst toolchain not found at $GODST (set GODST)" >&2
  exit 1
fi
cd "$(dirname "$0")/.."
# GOTOOLCHAIN=local: the fork binary IS the wanted toolchain — an
# environment- or user-level toolchain pin (e.g. a pinned release in
# ~/.config/go/env) would otherwise switch it to a standard release
# GOROOT that lacks testing/simulation.
CGO_ENABLED=0 GOTOOLCHAIN=local exec "$GODST" test -tags dst -count=1 -timeout 600s -run 'TestDST' "$@" .
