#!/usr/bin/env bash
# Generates Python stubs from proto/ledger.proto into gen/
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p gen && touch gen/__init__.py
python -m grpc_tools.protoc -I proto --python_out=gen --grpc_python_out=gen --pyi_out=gen proto/ledger.proto
# make the generated import package-relative
sed -i.bak 's/^import ledger_pb2 as/from . import ledger_pb2 as/' gen/ledger_pb2_grpc.py && rm -f gen/*.bak
echo "stubs in gen/"
