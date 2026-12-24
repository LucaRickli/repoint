# repoint

A small Kubernetes operator that replaces a container image with a patched one: at once for new Pods, gradually for running ones, without touching Git or the workload spec.

You have a patched image (from [Copa](https://github.com/project-copacetic/copacetic), a vendor hotfix, a hardened equivalent) and workloads whose manifests you do not own. Admission policies alone only reach new Pods, and the GitOps route means a pull request per chart. repoint re-points the Pods themselves, so Flux and Argo CD see no drift.

## How it works

- **Declare.** A `ClusterImagePatch` names the source image, the target image by digest, the scope and the rollout pace. An `ImagePatch` does the same for the namespace it lives in.
- **New Pods.** Two static `MutatingAdmissionPolicy` objects take the patches as parameters and swap the image when a Pod is created: `repoint-cluster` applies every `ClusterImagePatch`, and `repoint` applies an `ImagePatch` only to Pods of its own namespace. There is no webhook server and no certificate to run.
- **Running Pods.** The operator evicts Pods that still run the source image, a few at a time, through the Eviction API, so PodDisruptionBudgets are enforced by the API server. Their owners recreate them and the policy swaps the image.
- **Failure.** If a replacement is not ready within `readyTimeout` of being created, a swapped Pod cannot pull the target, or admission denies the swapped Pods of a Deployment, the patch is switched off for that namespace. For the next ten minutes, swapped Pods there that are not Ready are deleted, so they come back on the original image. Other namespaces carry on.
- **Record.** Every swapped Pod carries the annotation `cluster.repoint.rickli.dev/<name>` for a `ClusterImagePatch` or `repoint.rickli.dev/<name>` for an `ImagePatch`, with the source it replaced. Progress is in the patch's status.

The operator never writes an image itself. It can evict and delete Pods and write the status of both kinds; nothing else. Nobody else can write that status: a `ValidatingAdmissionPolicy` refuses it, because the admission policies act on what the status says. Only someone who can act as the operator's ServiceAccount or change or remove that policy gets past it.

## Requirements

Kubernetes 1.36 or later, where `MutatingAdmissionPolicy` is stable.

## Install

```sh
kubectl apply -f https://github.com/lucarickli/repoint/releases/latest/download/install.yaml
```

This installs the two CRDs, the operator in the namespace `repoint-system`, the two admission policies with their bindings, and a policy that keeps the status of a patch for the operator. Release images are multi-arch (amd64, arm64), signed with keyless cosign, and carry build provenance and an SBOM. Each release also publishes the SBOM as SPDX files, and `install.yaml` pins the image by digest.

[docs/install.md](docs/install.md) covers pinning a release and installing on Talos.

## Example

```yaml
apiVersion: repoint.rickli.dev/v1alpha1
kind: ClusterImagePatch
metadata:
  name: nginx-cve-2026-0001
spec:
  # The image as written in the Pod specs. A tag also matches the same string followed by @sha256:…
  source: docker.io/library/nginx:1.27.3
  # Always by digest, and an image index that covers every node platform.
  target: registry.example.com/patched/nginx@sha256:5f3c8e0b6d1a4c7e9b2f0a1d3c5e7f9a1b3d5f7a9c1e3b5d7f9a1c3e5b7d9f1a
  # Optional. Empty means every namespace except repoint-system.
  namespaces: [team-a, team-b]
  # Optional. Pods must carry all of these labels.
  podLabels:
    app: web
  rollout:
    maxConcurrent: 1   # evictions whose replacement is not ready yet, at most 100
    readyTimeout: 5m   # how long a swapped Pod may take to become ready
  paused: false        # true stops evictions; new Pods are still swapped
---
apiVersion: repoint.rickli.dev/v1alpha1
kind: ImagePatch
metadata:
  name: app-hotfix
  namespace: team-c
spec:
  # The same fields without namespaces: an ImagePatch applies to Pods in its own namespace only.
  source: registry.example.com/team-c/app:2.4.1
  target: registry.example.com/team-c/app@sha256:9b1d3f5a7c9e1b3d5f7a9c1e3b5d7f9a1c3e5b7d9f1a3c5e7b9d1f3a5c7e9b1d
```

`kubectl get clusterimagepatch` and `kubectl get imagepatch -A` show whether each patch is active and how far the rollout is. Both kinds have the same status:

| Field | Meaning |
| --- | --- |
| condition `Active` | `True` once the operator has accepted this version of the spec. `False` with reason `Conflict` when an earlier patch reaches one of its namespaces and has the same source, or its source or target chains into this one. Every `ClusterImagePatch` comes before every `ImagePatch`, and within a kind the older comes first. |
| condition `Swapping` | `False` when the Pod that replaced an evicted one came back unswapped, which means the policy is not applying. The operator stops evicting for ten minutes. |
| `matching` | Pods still on the source that the rollout will evict. |
| `patched` | Pods running the target. |
| `blocked` | Pods whose eviction was refused, usually by a PodDisruptionBudget. |
| `skipped` | Matching Pods that are never evicted (see Limits). |
| `failedNamespaces` | Namespaces where the patch is switched off, with the reason and, where one exists, the Pod. For an `ImagePatch`, at most its own. |
| `inFlight` | Evictions waiting for their replacement. |

Editing the spec switches the patch off until the operator has checked the new version. Unless the patch is paused, an edit also clears `failedNamespaces`. So pause to investigate a failure, and unpause to retry once the cause is fixed.

The namespace `repoint-system` is never patched, so a bad patch cannot take out the operator that rolls it back.

## Signature verification

repoint does not verify signatures. Whatever your cluster already uses to enforce them also covers the patched image:

- **Admission add-ons** such as Kyverno or Sigstore's policy-controller check a Pod after repoint's swap, so they verify the target, not the original image.
- **Runtime policies** such as CRI-O's signature policy, OpenShift's `ClusterImagePolicy` or a containerd image verifier refuse the target when it is pulled. The Pod then waits on a pull error, and repoint switches the namespace off as for any image that cannot be pulled.

A target that such a policy rejects is not refused up front. See "If an admission policy rejects the target" under Limits.

## Limits

- **The source is matched as an exact string.** `nginx:1.27.3` and `docker.io/library/nginx:1.27.3` are different sources and need two patches. A tenant can avoid a patch by spelling the image differently: repoint remediates, it does not enforce.
- **A tag also matches its pinned form.** A source with a tag, such as `registry.example.com/app:1.4`, also matches `registry.example.com/app:1.4@sha256:…`, the form that admission add-ons write when they pin tags to digests, as Kyverno and Sigstore's policy-controller do by default in Pods and in workload templates. A source without a tag, such as `nginx`, and a source with a digest match only that exact string.
- **Those add-ons can also rewrite the name.** A Docker Hub `nginx:1.27.3` becomes `docker.io/nginx:1.27.3@sha256:…` under Kyverno and `index.docker.io/library/nginx:1.27.3@sha256:…` under policy-controller, and a source written as `nginx:1.27.3` then matches nothing and reports nothing. Copy the source from a recently created Pod and drop the `@sha256:…` part.
- **A source is a name, not an image content.** repoint cannot tell which image a tag points at. Use it for version tags that are never re-pushed, such as `nginx:1.27.3`, which is what GitOps setups normally deploy: when the chart moves to a fixed version, the patch stops matching by itself. Do not use it for moving tags such as `latest` or `1.27`: if the tag is re-pushed with the fix, the patch keeps swapping to the older patched image until you delete it. A source that includes a digest is exact: it matches only where the workload's own spec carries that digest, and stops matching once the tag points elsewhere.
- **Static Pods are never patched.** The kubelet runs them from a file on the node, so changing their mirror Pod would change nothing that runs.
- **Only Pods of ReplicaSets, StatefulSets, DaemonSets and ReplicationControllers are evicted.** Bare Pods, Job Pods and Pods owned by anything else (Tekton, Argo Workflows, operators' own kinds) are swapped when they are created but never evicted, because nothing would recreate them.
- **Staged upgrades are left alone.** A StatefulSet Pod is not evicted while its StatefulSet holds back a template change, and Pods of `OnDelete` DaemonSets are never evicted, because evicting them would deploy that change. A DaemonSet with misscheduled Pods is not evicted either, because those Pods would not come back.
- **A replacement that cannot be scheduled** within `readyTimeout` fails its namespace like any other replacement that does not become ready. Set `readyTimeout` longer than a node scale-up takes.
- **`readyTimeout` must cover the old Pod's shutdown** where the replacement cannot start before the old Pod is gone, such as a single replica with a ReadWriteOnce volume or a namespace at its resource quota.
- **A workload with a Pod stuck terminating is not evicted further** until that Pod is gone. Its remaining Pods stay in `matching`.
- **A Pod whose PodDisruptionBudget never allows a disruption is not rolled.**
- **The target must be pullable everywhere in scope.** repoint does not add pull secrets. A namespace that cannot pull the target is switched off for the patch.
- **The target must cover every node platform.** A single-architecture digest breaks Pods on other architectures.
- **If an admission policy rejects the target** (a registry allowlist, a signature check), the swapped Pods cannot be created. For ReplicaSets, and so for Deployments, repoint reads the failure the ReplicaSet records and switches the namespace off: at once when the message names the target, as Kyverno's and policy-controller's do, otherwise once the failure has lasted `readyTimeout` while the patch was active. Any other creation failure of a matching ReplicaSet that lasts that long, such as an exhausted quota, switches the namespace off as well. The ReplicaSet then retries on its own schedule, so its Pods can take minutes to come back; let them come back before you retry the patch.
- **StatefulSets, DaemonSets and Jobs record no such failure, and repoint does not read the one ReplicationControllers record.** If admission rejects their swapped Pods, repoint only notices where it evicted a Pod itself. Pods they create for any other reason stay rejected until you delete the patch or narrow its scope: look for `FailedCreate` events on the workload.
- **A `ClusterImagePatch` wins where both kinds name the same source.** An `ImagePatch` that conflicts with one in its namespace is switched off whatever their ages, at its next pass, about ten seconds later. Until then both patches swap, so a Pod created in that time can get either target, or both on different containers; the same holds when an earlier patch is edited into a conflict with a later one. Pods the losing patch already swapped keep its target until they are recreated: the winner neither counts nor evicts them.
- **Write access to `ClusterImagePatch` is as powerful as cluster-admin**: it chooses the image that workloads run, within what your admission and runtime policies allow. Limit which tenants a patch reaches with `namespaces`, not `podLabels`, since tenants set their own labels. Write access to `ImagePatch` in a namespace is as powerful as creating Pods there.
- **Every patch costs the operator a pass every ten seconds, and every pass reads all patches.** A tenant can make one `ImagePatch` cost the operator about 12 MiB of memory on each pass. Where tenants may create `ImagePatch` objects, cap them in each such namespace with a ResourceQuota on `count/imagepatches.repoint.rickli.dev`, and give the operator a memory limit (256 MiB by default) that covers what all those quotas allow together: an operator that runs out of memory stops rolling back failures everywhere.
- **Ephemeral containers** are not swapped.

## Stopping and uninstalling

- To stop one patch, delete it. New Pods are no longer swapped; Pods that already run the target keep it until they are recreated.
- To stop all swapping, delete the two `MutatingAdmissionPolicyBinding` objects, `repoint-cluster` and `repoint`.
- Scaling the operator to zero stops evictions but not swapping, and nothing then watches for failures.
- When uninstalling, delete the bindings first.

## Development

```sh
./hack/test.sh      # vet and tests against a real Kubernetes 1.36 API server
./hack/e2e.sh       # full rollout and failure path on a throwaway kind cluster
./hack/generate.sh  # regenerate deepcopy code and deploy/crd.yaml after changing api/
```

## Licence

Apache-2.0.
