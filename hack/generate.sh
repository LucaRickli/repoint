#!/usr/bin/env bash
# Regenerates the deepcopy functions and deploy/crd.yaml from api/.
set -euo pipefail
cd "$(dirname "$0")/.."

controller_gen=(go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0)
"${controller_gen[@]}" object paths=./api/...
"${controller_gen[@]}" crd paths=./api/... output:crd:stdout > deploy/crd.yaml
