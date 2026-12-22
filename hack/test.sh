#!/usr/bin/env bash
# Runs vet and the tests against a real kube-apiserver; 1.36 is the oldest Kubernetes repoint supports.
set -euo pipefail
cd "$(dirname "$0")/.."

KUBEBUILDER_ASSETS="$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.3 use "${K8S_VERSION:-1.36.x}" -p path)"
export KUBEBUILDER_ASSETS

go vet ./...
go test ./... "$@"
