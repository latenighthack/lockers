#!/usr/bin/env bash
# Fails when go/gen differs from a fresh generation.
set -euo pipefail
cd "$(dirname "$0")/.."
./scripts/gen.sh
cd ..
if ! git diff --exit-code --stat -- go/gen || [ -n "$(git ls-files --others --exclude-standard go/gen)" ]; then
  echo "go/gen is stale: run go/scripts/gen.sh and commit" >&2; exit 1
fi
want=$(sed -n 's/^| Descriptor set SHA-256 | `\(.*\)` |$/\1/p' go/BASELINE.md)
got=$(cat go/gen/DESCRIPTOR_SHA256)
[ "$want" = "$got" ] || { echo "BASELINE.md descriptor hash $want != $got" >&2; exit 1; }
echo "gen ok"
