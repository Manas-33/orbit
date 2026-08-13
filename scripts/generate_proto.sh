#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

mkdir -p "${ROOT}/gen/orbit/v1"
mkdir -p "${ROOT}/worker/orbit_worker/stubs"

protoc \
  --proto_path="${ROOT}/api/proto" \
  --go_out="${ROOT}/gen/orbit/v1" \
  --go_opt=paths=source_relative \
  --go-grpc_out="${ROOT}/gen/orbit/v1" \
  --go-grpc_opt=paths=source_relative \
  "${ROOT}/api/proto/orbit.proto"

python3 -m grpc_tools.protoc \
  --proto_path="${ROOT}/api/proto" \
  --python_out="${ROOT}/worker/orbit_worker/stubs" \
  --grpc_python_out="${ROOT}/worker/orbit_worker/stubs" \
  "${ROOT}/api/proto/orbit.proto"

# grpc_tools.protoc emits top-level absolute imports for sibling stubs;
# rewrite them to package-relative so the generated files work inside
# orbit_worker.stubs.
GRPC_STUB="${ROOT}/worker/orbit_worker/stubs/orbit_pb2_grpc.py"
if [[ "$(uname)" == "Darwin" ]]; then
  sed -i '' 's/^import orbit_pb2 as /from . import orbit_pb2 as /' "${GRPC_STUB}"
else
  sed -i 's/^import orbit_pb2 as /from . import orbit_pb2 as /' "${GRPC_STUB}"
fi
