#!/usr/bin/env bash
# Prints the CRDs, the operator and the admission policies as one YAML stream, with the operator image set to $1.
set -euo pipefail
cd "$(dirname "$0")/.."

image="${1:?usage: hack/install-manifest.sh IMAGE}"
for f in crd operator policy; do
  echo '---'
  sed "s#ghcr.io/lucarickli/repoint:latest#${image}#" "deploy/$f.yaml"
done
