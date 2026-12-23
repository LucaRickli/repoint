#!/usr/bin/env bash
# End-to-end test on a throwaway kind cluster: a successful rollout behind a PDB, a rollout whose target cannot be pulled, and
# Pod creations that admission denies.
set -euo pipefail
cd "$(dirname "$0")/.."

root="$PWD"
cluster=repoint-e2e
image=repoint:e2e
# Index digest of registry.k8s.io/pause:3.10; the target must be an index so every node platform works.
target=registry.k8s.io/pause@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a
missing=registry.k8s.io/pause@sha256:0000000000000000000000000000000000000000000000000000000000000000

# kind writes its temp files under TMPDIR; it must be a path the host docker can see.
mkdir -p "$root/.e2e/bin"
export TMPDIR="$root/.e2e"
export KUBECONFIG="$root/.e2e/kubeconfig"
if ! command -v kind >/dev/null; then
  GOBIN="$root/.e2e/bin" go install sigs.k8s.io/kind@v0.33.0
  export PATH="$root/.e2e/bin:$PATH"
fi

k() { kubectl --kubeconfig "$KUBECONFIG" "$@"; }

# wait_for SECONDS DESCRIPTION COMMAND...: polls COMMAND until it succeeds.
wait_for() {
  local deadline=$((SECONDS + $1)) what=$2
  shift 2
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS >= deadline)); then
      echo "FAIL: timed out waiting for $what" >&2
      return 1
    fi
    sleep 3
  done
  echo "ok: $what"
}

# pods_all NAMESPACE COUNT IMAGE: exactly COUNT live Pods, all Ready and on IMAGE.
pods_all() {
  local out
  out="$(k -n "$1" get pods -o jsonpath='{range .items[*]}{.spec.containers[0].image} {.metadata.deletionTimestamp}{.status.containerStatuses[0].ready}{"\n"}{end}')"
  [[ "$(wc -l <<<"$out")" -eq "$2" && "$(sort -u <<<"$out")" == "$3 true" ]]
}

patch_field() { [[ "$(k get imagepatch "$1" -o jsonpath="$2")" == "$3" ]]; }

# denied NAMESPACE IMAGE TEXT: admission denies a Pod on IMAGE there with TEXT (a server-side dry run, so nothing is created).
denied() {
  local out
  out="$(k -n "$1" run probe --image="$2" --restart=Never --dry-run=server 2>&1)" && return 1
  [[ "$out" == *"$3"* ]]
}

# pods_annotated NAMESPACE PATCH VALUE: all three Pods carry repoint.rickli.dev/PATCH=VALUE.
pods_annotated() {
  local out
  out="$(k -n "$1" get pods -o go-template="{{range .items}}{{index .metadata.annotations \"repoint.rickli.dev/$2\"}}{{\"\\n\"}}{{end}}")"
  [[ "$(wc -l <<<"$out")" -eq 3 && "$(sort -u <<<"$out")" == "$3" ]]
}

cleanup() {
  local rc=$?
  if ((rc != 0)) && kind get clusters 2>/dev/null | grep -qx "$cluster"; then
    echo "=== operator logs"
    k -n repoint-system logs deploy/repoint --tail=200 || true
    echo "=== imagepatches"
    k get imagepatch -o yaml || true
  fi
  kind delete cluster --name "$cluster" || true
  exit "$rc"
}
trap cleanup EXIT

kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 120s

docker build -t "$image" .
kind load docker-image "$image" --name "$cluster"
./hack/install-manifest.sh "$image" >"$root/.e2e/install.yaml"
k apply -f "$root/.e2e/install.yaml"
k -n repoint-system rollout status deploy/repoint --timeout=120s

# Scenario 1: three replicas behind a PDB end up on the target, the workload spec is untouched.
k create namespace e2e-ok
k apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: e2e-ok}
spec:
  replicas: 3
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      containers: [{name: pause, image: registry.k8s.io/pause:3.9}]
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: {name: web, namespace: e2e-ok}
spec:
  minAvailable: 2
  selector: {matchLabels: {app: web}}
EOF
wait_for 120 "e2e-ok on the source image" pods_all e2e-ok 3 registry.k8s.io/pause:3.9
k apply -f - <<EOF
apiVersion: repoint.rickli.dev/v1alpha1
kind: ImagePatch
metadata: {name: e2e-ok}
spec:
  source: registry.k8s.io/pause:3.9
  target: $target
  namespaces: [e2e-ok]
  rollout: {readyTimeout: 60s}
EOF
# 30s settle, then one eviction per 10s poll at best.
wait_for 400 "e2e-ok Pods on the target" pods_all e2e-ok 3 "$target"
wait_for 60 "e2e-ok Pods annotated with the source" pods_annotated e2e-ok e2e-ok registry.k8s.io/pause:3.9
wait_for 60 "e2e-ok status shows 3 patched" patch_field e2e-ok '{.status.patched}' 3
[[ "$(k -n e2e-ok get deploy web -o jsonpath='{.spec.template.spec.containers[0].image}')" == registry.k8s.io/pause:3.9 ]]
echo "ok: Deployment spec still on the source"

# Scenario 2: a target that cannot be pulled fails its namespace and the Pods return to the source.
k create namespace e2e-fail
k apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: e2e-fail}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      containers: [{name: pause, image: registry.k8s.io/pause:3.8}]
EOF
wait_for 120 "e2e-fail on the source image" pods_all e2e-fail 2 registry.k8s.io/pause:3.8
k apply -f - <<EOF
apiVersion: repoint.rickli.dev/v1alpha1
kind: ImagePatch
metadata: {name: e2e-fail}
spec:
  source: registry.k8s.io/pause:3.8
  target: $missing
  namespaces: [e2e-fail]
  rollout: {readyTimeout: 30s}
EOF
wait_for 300 "e2e-fail namespace marked failed" patch_field e2e-fail '{.status.failedNamespaces[*].name}' e2e-fail
wait_for 120 "e2e-fail Pods Ready on the source again" pods_all e2e-fail 2 registry.k8s.io/pause:3.8

# Scenario 3: admission denies the target, so swapped Pods are never created; the patch is paused, so no eviction is the cause.
k create namespace e2e-deny
k apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: e2e-deny}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      containers: [{name: pause, image: registry.k8s.io/pause:3.7}]
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata: {name: e2e-deny}
spec:
  matchConstraints:
    resourceRules:
      - {apiGroups: [""], apiVersions: [v1], operations: [CREATE], resources: [pods]}
  validations:
    - expression: "!object.spec.containers.exists(c, c.image == '$target')"
      message: "image $target is not allowed"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata: {name: e2e-deny}
spec:
  policyName: e2e-deny
  validationActions: [Deny]
  matchResources:
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: e2e-deny}}
EOF
wait_for 120 "e2e-deny on the source image" pods_all e2e-deny 2 registry.k8s.io/pause:3.7
k apply -f - <<EOF
apiVersion: repoint.rickli.dev/v1alpha1
kind: ImagePatch
metadata: {name: e2e-deny}
spec:
  source: registry.k8s.io/pause:3.7
  target: $target
  namespaces: [e2e-deny]
  paused: true
  rollout: {readyTimeout: 60s}
EOF
# Once admission swaps and then denies, a Pod the Deployment recreates is denied too.
wait_for 120 "e2e-deny admission swaps and denies" denied e2e-deny registry.k8s.io/pause:3.7 "image $target is not allowed"
k -n e2e-deny delete pod "$(k -n e2e-deny get pods -o jsonpath='{.items[0].metadata.name}')"
wait_for 120 "e2e-deny namespace marked failed" patch_field e2e-deny '{.status.failedNamespaces[*].name}' e2e-deny
[[ "$(k get imagepatch e2e-deny -o jsonpath='{.status.failedNamespaces[0].reason}')" == "ReplicaSet web-"*"image $target is not allowed"* ]]
echo "ok: e2e-deny reason names the ReplicaSet and the denial"
wait_for 180 "e2e-deny Pods Ready on the source again" pods_all e2e-deny 2 registry.k8s.io/pause:3.7
[[ "$(k -n repoint-system get pods -l app=repoint -o jsonpath='{.items[*].status.containerStatuses[0].restartCount}')" == 0 ]]
echo "ok: operator never restarted"
echo "e2e passed"
