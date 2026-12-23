#!/usr/bin/env bash
# End-to-end test on a throwaway kind cluster: a signature-verified rollout behind a PDB, and a rollout whose target cannot be pulled.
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

# untrusted PATCH TEXT: Active is False with reason Untrusted and a message containing TEXT.
untrusted() {
  [[ "$(k get imagepatch "$1" -o jsonpath='{.status.conditions[?(@.type=="Active")].reason} {.status.conditions[?(@.type=="Active")].message}')" == "Untrusted "*"$2"* ]]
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
    echo "=== trustedsigners"
    k get trustedsigner -o yaml || true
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

# signer SUBJECT: the TrustedSigner for registry.k8s.io's keyless signatures, with the given identity.
signer() {
  k apply -f - <<EOF
apiVersion: repoint.rickli.dev/v1alpha1
kind: TrustedSigner
metadata: {name: e2e}
spec:
  keyless: {issuer: https://accounts.google.com, subject: $1}
EOF
}

# Scenario 1: three replicas behind a PDB end up on the target once its signature verifies, the workload spec is untouched.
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
signer someone@example.com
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
# The identity check itself refused it, not a timeout.
wait_for 150 "e2e-ok untrusted with the wrong signer" untrusted e2e-ok "none of the expected identities matched"
# A Pod created now goes through admission: it must stay on the source.
k -n e2e-ok delete pod "$(k -n e2e-ok get pods -o jsonpath='{.items[0].metadata.name}')"
wait_for 120 "e2e-ok replacement Pod admitted on the source" pods_all e2e-ok 3 registry.k8s.io/pause:3.9
signer krel-trust@k8s-releng-prod.iam.gserviceaccount.com
# Up to 60s until the failed verification is retried, 30s settle, then one eviction per 10s poll at best.
wait_for 400 "e2e-ok Pods on the target" pods_all e2e-ok 3 "$target"
wait_for 60 "e2e-ok Pods annotated with the source" pods_annotated e2e-ok e2e-ok registry.k8s.io/pause:3.9
wait_for 60 "e2e-ok status shows 3 patched" patch_field e2e-ok '{.status.patched}' 3
patch_field e2e-ok '{.status.signedBy.name}' e2e
echo "ok: e2e-ok signed by e2e"
[[ "$(k -n e2e-ok get deploy web -o jsonpath='{.spec.template.spec.containers[0].image}')" == registry.k8s.io/pause:3.9 ]]
echo "ok: Deployment spec still on the source"

# Scenario 2: a target that cannot be pulled fails its namespace and the Pods return to the source.
k delete trustedsigner e2e # the missing digest carries no signature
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
[[ "$(k -n repoint-system get pods -l app=repoint -o jsonpath='{.items[*].status.containerStatuses[0].restartCount}')" == 0 ]]
echo "ok: operator never restarted"
echo "e2e passed"
