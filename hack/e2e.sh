#!/usr/bin/env bash
# End-to-end test on a throwaway kind cluster: a successful rollout behind a PDB, a rollout whose target cannot be pulled, Pod
# creations that admission denies, a rollout in kube-system, and a static Pod that is left alone.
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

# pods_all NAMESPACE COUNT IMAGE [SELECTOR]: exactly COUNT live Pods (that match SELECTOR), all Ready and on IMAGE.
pods_all() {
  local out sel=()
  [[ -z "${4:-}" ]] || sel=(-l "$4")
  out="$(k -n "$1" get pods "${sel[@]}" -o jsonpath='{range .items[*]}{.spec.containers[0].image} {.metadata.deletionTimestamp}{.status.containerStatuses[0].ready}{"\n"}{end}')"
  [[ "$(wc -l <<<"$out")" -eq "$2" && "$(sort -u <<<"$out")" == "$3 true" ]]
}

# patch_field KIND NAME JSONPATH VALUE: an ImagePatch lives in the namespace of its name; -n is ignored for a ClusterImagePatch.
patch_field() { [[ "$(k -n "$2" get "$1" "$2" -o jsonpath="$3")" == "$4" ]]; }

# denied NAMESPACE IMAGE TEXT: admission denies a Pod on IMAGE there with TEXT (a server-side dry run, so nothing is created).
denied() {
  local out
  out="$(k -n "$1" run probe --image="$2" --restart=Never --dry-run=server 2>&1)" && return 1
  [[ "$out" == *"$3"* ]]
}

# swapped NAMESPACE IMAGE TARGET: admission turns a Pod on IMAGE there into one on TARGET (a server-side dry run).
swapped() {
  [[ "$(k -n "$1" run probe --image="$2" --restart=Never --dry-run=server -o jsonpath='{.spec.containers[0].image}')" == "$3" ]]
}

# pods_annotated NAMESPACE COUNT KEY VALUE [SELECTOR]: all COUNT Pods (that match SELECTOR) carry the annotation KEY=VALUE.
pods_annotated() {
  local out sel=()
  [[ -z "${5:-}" ]] || sel=(-l "$5")
  out="$(k -n "$1" get pods "${sel[@]}" -o go-template="{{range .items}}{{index .metadata.annotations \"$3\"}}{{\"\\n\"}}{{end}}")"
  [[ "$(wc -l <<<"$out")" -eq "$2" && "$(sort -u <<<"$out")" == "$4" ]]
}

# recreated NAMESPACE POD UID: POD exists again under another UID.
recreated() {
  local uid
  uid="$(k -n "$1" get pod "$2" -o jsonpath='{.metadata.uid}')" && [[ -n "$uid" && "$uid" != "$3" ]]
}

cleanup() {
  local rc=$?
  if ((rc != 0)) && kind get clusters 2>/dev/null | grep -qx "$cluster"; then
    echo "=== operator logs"
    k -n repoint-system logs deploy/repoint --tail=200 || true
    echo "=== patches"
    k get clusterimagepatch,imagepatch -A -o yaml || true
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

# Scenario 1: three replicas behind a PDB end up on the target through an ImagePatch in their namespace, the workload spec is untouched.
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
metadata: {name: e2e-ok, namespace: e2e-ok}
spec:
  source: registry.k8s.io/pause:3.9
  target: $target
  rollout: {readyTimeout: 60s}
EOF
# 30s settle, then one eviction per 10s poll at best.
wait_for 400 "e2e-ok Pods on the target" pods_all e2e-ok 3 "$target"
wait_for 60 "e2e-ok Pods annotated with the source" pods_annotated e2e-ok 3 repoint.rickli.dev/e2e-ok registry.k8s.io/pause:3.9
wait_for 60 "e2e-ok status shows 3 patched" patch_field imagepatch e2e-ok '{.status.patched}' 3
[[ "$(k -n e2e-ok get deploy web -o jsonpath='{.spec.template.spec.containers[0].image}')" == registry.k8s.io/pause:3.9 ]]
echo "ok: Deployment spec still on the source"
# The admission policies act on the status, so the admin kubeconfig, with every RBAC permission, may not write it.
out="$(k -n e2e-ok patch imagepatch e2e-ok --subresource=status --type=merge -p '{"status":{"lastNamespace":"forged"}}' 2>&1)" && {
  echo "FAIL: the admin wrote the status of e2e-ok" >&2
  exit 1
}
[[ "$out" == *"only the repoint operator writes the status of a patch"* ]]
echo "ok: e2e-ok status refused to the admin"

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
kind: ClusterImagePatch
metadata: {name: e2e-fail}
spec:
  source: registry.k8s.io/pause:3.8
  target: $missing
  namespaces: [e2e-fail]
  rollout: {readyTimeout: 30s}
EOF
wait_for 300 "e2e-fail namespace marked failed" patch_field clusterimagepatch e2e-fail '{.status.failedNamespaces[*].name}' e2e-fail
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
kind: ClusterImagePatch
metadata: {name: e2e-deny}
spec:
  source: registry.k8s.io/pause:3.7
  target: $target
  namespaces: [e2e-deny]
  paused: true
EOF
# Once admission swaps and then denies, a Pod the Deployment recreates is denied too.
wait_for 120 "e2e-deny admission swaps and denies" denied e2e-deny registry.k8s.io/pause:3.7 "image $target is not allowed"
k -n e2e-deny delete pod "$(k -n e2e-deny get pods -o jsonpath='{.items[0].metadata.name}')"
wait_for 120 "e2e-deny namespace marked failed" patch_field clusterimagepatch e2e-deny '{.status.failedNamespaces[*].name}' e2e-deny
[[ "$(k get clusterimagepatch e2e-deny -o jsonpath='{.status.failedNamespaces[0].reason}')" == "ReplicaSet web-"*"image $target is not allowed"* ]]
echo "ok: e2e-deny reason names the ReplicaSet and the denial"
wait_for 180 "e2e-deny Pods Ready on the source again" pods_all e2e-deny 2 registry.k8s.io/pause:3.7

# Scenario 4: kube-system is patched like any other namespace, here by a ClusterImagePatch for every namespace.
k apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: {name: e2e-system, namespace: kube-system}
spec:
  replicas: 1
  selector: {matchLabels: {app: e2e-system}}
  template:
    metadata: {labels: {app: e2e-system}}
    spec:
      containers: [{name: pause, image: registry.k8s.io/pause:3.6}]
EOF
wait_for 120 "kube-system on the source image" pods_all kube-system 1 registry.k8s.io/pause:3.6 app=e2e-system
k apply -f - <<EOF
apiVersion: repoint.rickli.dev/v1alpha1
kind: ClusterImagePatch
metadata: {name: e2e-system}
spec:
  source: registry.k8s.io/pause:3.6
  target: $target
  rollout: {readyTimeout: 60s}
EOF
wait_for 180 "kube-system Pod on the target" pods_all kube-system 1 "$target" app=e2e-system
wait_for 60 "kube-system Pod annotated with the source" pods_annotated kube-system 1 cluster.repoint.rickli.dev/e2e-system registry.k8s.io/pause:3.6 app=e2e-system
# Not patched: the patch reaches every namespace, so it also counts the e2e-ok Pods on the same target.
wait_for 60 "e2e-system status shows nothing left to evict" patch_field clusterimagepatch e2e-system '{.status.matching}' 0

# Scenario 5: the kubelet creates a static Pod's mirror Pod again unswapped, although a patch for its image is live in kube-system.
scheduler="$(k -n kube-system get pods -l component=kube-scheduler -o jsonpath='{.items[0].metadata.name}')"
scheduler_image="$(k -n kube-system get pod "$scheduler" -o jsonpath='{.spec.containers[0].image}')"
k apply -f - <<EOF
apiVersion: repoint.rickli.dev/v1alpha1
kind: ClusterImagePatch
metadata: {name: e2e-static}
spec:
  source: $scheduler_image
  target: $target
  paused: true
EOF
wait_for 60 "e2e-static admission swaps the scheduler image in kube-system" swapped kube-system "$scheduler_image" "$target"
# Before the deletion below, which leaves gaps where no mirror Pod exists to be counted.
wait_for 60 "e2e-static counts no Pod" patch_field clusterimagepatch e2e-static '{.status.matching} {.status.skipped}' '0 0'
uid="$(k -n kube-system get pod "$scheduler" -o jsonpath='{.metadata.uid}')"
k -n kube-system delete pod "$scheduler"
wait_for 120 "scheduler mirror Pod created again" recreated kube-system "$scheduler" "$uid"
[[ "$(k -n kube-system get pod "$scheduler" -o jsonpath='{.spec.containers[0].image}')" == "$scheduler_image" ]]
[[ "$(k -n kube-system get pod "$scheduler" -o jsonpath='{.metadata.annotations}')" != *repoint.rickli.dev/* ]]
echo "ok: scheduler mirror Pod still on its image and not annotated"
[[ "$(k -n repoint-system get pods -l app=repoint -o jsonpath='{.items[*].status.containerStatuses[0].restartCount}')" == 0 ]]
echo "ok: operator never restarted"
echo "e2e passed"
