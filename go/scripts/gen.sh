#!/usr/bin/env bash
# Regenerate go/gen from ../proto without editing the .proto files.
# Go import paths come from M mappings. google/protobuf/* maps to google.golang.org/protobuf.
set -euo pipefail
cd "$(dirname "$0")/.."
MOD=github.com/latenighthack/lockers/go
BIN="$PWD/.bin"
mkdir -p "$BIN"
GOBIN="$BIN" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
GOBIN="$BIN" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1
export PATH="$BIN:$PATH"

PROTOS=$(cd ../proto && find . -name '*.proto' -not -path './google/*' | sed 's|^\./||' | LC_ALL=C sort)
MAPS=()
for f in $PROTOS; do
  d=$(dirname "$f")                       # e.g. room/v1
  pkg=$(echo "$d" | awk -F/ '{print $(NF-1) $NF}')   # roomv1
  MAPS+=("M$f=$MOD/gen/$d;$pkg")
done
OPTS=$(IFS=,; echo "${MAPS[*]}")

rm -rf gen && mkdir gen
( cd ../proto && protoc -I. \
    --go_out="$OLDPWD/gen" --go_opt="paths=source_relative,$OPTS" \
    --go-grpc_out="$OLDPWD/gen" --go-grpc_opt="paths=source_relative,require_unimplemented_servers=true,$OPTS" \
    $PROTOS )

# Descriptor set (deterministic) and its hash.
( cd ../proto && protoc -I. --include_imports --descriptor_set_out=/tmp/lockers-descriptor.$$.bin $PROTOS )
shasum -a 256 /tmp/lockers-descriptor.$$.bin | awk '{print $1}' > gen/DESCRIPTOR_SHA256
rm -f /tmp/lockers-descriptor.$$.bin
