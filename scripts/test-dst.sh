#!/usr/bin/env bash
# The deterministic-simulation tier: the real engine in godst bubbles
# (crash schedules over the simulated host filesystem, seed-swept
# goroutine scheduling). Runs under the godst fork toolchain with cgo
# off and the dst build tag; the fork's GOROOT rides the binary.
#
#   scripts/test-dst.sh [extra go-test args]
#
# The fork checkout is environment-specific (the developing machine);
# CI installs it from github.com/thegrumpylion/go.
set -euo pipefail
GODST="${GODST:-$HOME/repos/github.com/thegrumpylion/go/bin/go}"
if [ ! -x "$GODST" ]; then
  echo "godst toolchain not found at $GODST (set GODST)" >&2
  exit 1
fi
cd "$(dirname "$0")/.."
CGO_ENABLED=0 exec "$GODST" test -tags dst -count=1 -timeout 600s -run 'TestDST' "$@" .
