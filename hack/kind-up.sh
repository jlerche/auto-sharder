#!/usr/bin/env bash
set -euo pipefail

root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if kind get clusters | awk '$0 == "auto-sharder" { found = 1 } END { exit !found }'; then
  echo "kind cluster auto-sharder already exists"
  exit 0
fi

kind create cluster \
  --name auto-sharder \
  --config "${root_dir}/hack/kind-config.yaml" \
  --wait 60s
