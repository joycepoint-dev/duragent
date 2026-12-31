#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$(go env GOPATH)/bin:${PATH}"

cd "${REPO_ROOT}/proto"
echo "Running buf lint..."
buf lint
echo "Running buf generate..."
buf generate
echo "Protobuf code generation succeeded."
