# repoint

A small Kubernetes operator that replaces a container image with a patched one: at once for new Pods, gradually for running ones, without touching Git or the workload spec.

You have a patched image (from [Copa](https://github.com/project-copacetic/copacetic), a vendor hotfix, a hardened equivalent) and workloads whose manifests you do not own. Admission policies alone only reach new Pods, and the GitOps route means a pull request per chart. repoint re-points the Pods themselves, so Flux and Argo CD see no drift.

## How it works

- **Declare.** An `ImagePatch` names the source image, the target image by digest, the scope and the rollout pace.
- **New Pods.** One static `MutatingAdmissionPolicy` takes the `ImagePatch` objects as parameters and swaps the image when a Pod is created. There is no webhook server and no certificate to run.
- **Running Pods.** The operator evicts Pods that still run the source image, a few at a time, through the Eviction API, so PodDisruptionBudgets are enforced by the API server. Their owners recreate them and the policy swaps the image.
- **Failure.** If a replacement is not ready within `readyTimeout` of being created, or a swapped Pod cannot pull the target, the patch is switched off for that namespace. For the next ten minutes, swapped Pods there that are not Ready are deleted, so they come back on the original image. Other namespaces carry on.
- **Record.** Every swapped Pod carries the annotation `repoint.rickli.dev/<patch name>` with its original image. Progress is in the `ImagePatch` status.

The operator never writes an image itself. It can evict and delete Pods and write `ImagePatch` status; nothing else.

## Requirements

Kubernetes 1.36 or later, where `MutatingAdmissionPolicy` is stable.

## Install

```sh
kubectl apply -f https://github.com/lucarickli/repoint/releases/latest/download/install.yaml
```

This installs the CRD, the operator in the namespace `repoint-system`, and the admission policy with its binding. Release images are multi-arch (amd64, arm64), signed with keyless cosign and carry build provenance; `install.yaml` pins the image by digest.

## Example

```yaml
apiVersion: repoint.rickli.dev/v1alpha1
kind: ImagePatch
metadata:
  name: nginx-cve-2026-0001
spec:
  # The exact string written in the Pod specs.
  source: docker.io/library/nginx:1.27.3
  # Always by digest, and an image index that covers every node platform.
  target: registry.example.com/patched/nginx@sha256:5f3c8e0b6d1a4c7e9b2f0a1d3c5e7f9a1b3d5f7a9c1e3b5d7f9a1c3e5b7d9f1a
  # Optional. Empty means every namespace except the excluded ones.
  namespaces: [team-a, team-b]
  # Optional. Pods must carry all of these labels.
  podLabels:
    app: web
  rollout:
    maxConcurrent: 1   # evictions whose replacement is not ready yet
    readyTimeout: 5m   # how long a swapped Pod may take to become ready
  paused: false        # true stops evictions; new Pods are still swapped
```

`kubectl get imagepatch` shows whether the patch is active and how far the rollout is. The status holds:

| Field | Meaning |
| --- | --- |
| condition `Active` | `True` once the operator has accepted this version of the spec. `False` with reason `Conflict` when an older `ImagePatch` has the same source, or its source or target chains into this one. |
| condition `Swapping` | `False` when the Pod that replaced an evicted one came back unswapped, which means the policy is not applying. The operator stops evicting for ten minutes. |
| `matching` | Pods still on the source that the rollout will evict. |
| `patched` | Pods running the target. |
| `blocked` | Pods whose eviction was refused, usually by a PodDisruptionBudget. |
| `skipped` | Matching Pods that are never evicted (see Limits). |
| `failedNamespaces` | Namespaces where the patch is switched off, with the Pod and reason. |
| `inFlight` | Evictions waiting for their replacement. |

Editing the spec switches the patch off until the operator has checked the new version. Unless the patch is paused, an edit also clears `failedNamespaces`. So pause to investigate a failure, and unpause to retry once the cause is fixed.

The namespaces `kube-system`, `kube-public`, `kube-node-lease` and `repoint-system` are never patched.

## Limits

- **The source is matched as an exact string.** `nginx:1.27.3` and `docker.io/library/nginx:1.27.3` are different sources and need two `ImagePatch` objects. A tenant can avoid a patch by spelling the image differently: repoint remediates, it does not enforce.
- **Only Pods of ReplicaSets, StatefulSets, DaemonSets and ReplicationControllers are evicted.** Bare Pods, Job Pods and Pods owned by anything else (Tekton, Argo Workflows, operators' own kinds) are swapped when they are created but never evicted, because nothing would recreate them.
- **Staged upgrades are left alone.** A StatefulSet Pod is not evicted while its StatefulSet holds back a template change, and Pods of `OnDelete` DaemonSets are never evicted, because evicting them would deploy that change. A DaemonSet with misscheduled Pods is not evicted either, because those Pods would not come back.
- **A replacement that cannot be scheduled** within `readyTimeout` fails its namespace like any other replacement that does not become ready. Set `readyTimeout` longer than a node scale-up takes.
- **`readyTimeout` must cover the old Pod's shutdown** where the replacement cannot start before the old Pod is gone, such as a single replica with a ReadWriteOnce volume or a namespace at its resource quota.
- **A workload with a Pod stuck terminating is not evicted further** until that Pod is gone. Its remaining Pods stay in `matching`.
- **A Pod whose PodDisruptionBudget never allows a disruption is not rolled.**
- **The target must be pullable everywhere in scope.** repoint does not add pull secrets. A namespace that cannot pull the target is switched off for the patch.
- **The target must cover every node platform.** A single-architecture digest breaks Pods on other architectures.
- **A validating policy that rejects the target** (a registry allowlist, a signature check) blocks creation of the swapped Pods until the operator has switched the namespace off.
- **Write access to `ImagePatch` is as powerful as cluster-admin**: it chooses the image that workloads run. Signature verification of the target is planned and not built yet. Limit which tenants a patch reaches with `namespaces`, not `podLabels`, since tenants set their own labels.
- **Ephemeral containers** are not swapped.

## Stopping and uninstalling

- To stop one patch, delete its `ImagePatch`. New Pods are no longer swapped; Pods that already run the target keep it until they are recreated.
- To stop all swapping, delete the `MutatingAdmissionPolicyBinding` named `repoint`.
- Scaling the operator to zero stops evictions but not swapping, and nothing then watches for failures.
- When uninstalling, delete the binding first.

## Development

```sh
./hack/test.sh      # vet and tests against a real Kubernetes 1.36 API server
./hack/e2e.sh       # full rollout and failure path on a throwaway kind cluster
./hack/generate.sh  # regenerate deepcopy code and deploy/crd.yaml after changing api/
```

## Licence

Apache-2.0.
