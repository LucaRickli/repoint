# repoint

A small Kubernetes operator that replaces a container image with a patched one: at once for new Pods, gradually for running ones, without touching Git or the workload spec.

You have a patched image (from [Copa](https://github.com/project-copacetic/copacetic), a vendor hotfix, a hardened equivalent) and workloads whose manifests you do not own. Admission policies alone only reach new Pods, and the GitOps route means a pull request per chart. repoint re-points the Pods themselves, so Flux and Argo CD see no drift.

## How it works

- **Declare.** An `ImagePatch` names the source image, the target image by digest, the scope and the rollout pace.
- **New Pods.** One static `MutatingAdmissionPolicy` takes the `ImagePatch` objects as parameters and swaps the image when a Pod is created. There is no webhook server and no certificate to run.
- **Running Pods.** The operator evicts Pods that still run the source image, a few at a time, through the Eviction API, so PodDisruptionBudgets are enforced by the API server. Their owners recreate them and the policy swaps the image.
- **Verify.** Optionally, a patch only becomes active once its target carries a [cosign](https://github.com/sigstore/cosign) signature from a signer you trust.
- **Failure.** If a replacement is not ready within `readyTimeout` of being created, or a swapped Pod cannot pull the target, the patch is switched off for that namespace. For the next ten minutes, swapped Pods there that are not Ready are deleted, so they come back on the original image. Other namespaces carry on.
- **Record.** Every swapped Pod carries the annotation `repoint.rickli.dev/<patch name>` with its original image. Progress is in the `ImagePatch` status.

The operator never writes an image itself. It can evict and delete Pods and write `ImagePatch` status; nothing else. It reads no Secrets through the API.

## Requirements

Kubernetes 1.36 or later, where `MutatingAdmissionPolicy` is stable.

## Install

```sh
kubectl apply -f https://github.com/lucarickli/repoint/releases/latest/download/install.yaml
```

This installs the CRDs, the operator in the namespace `repoint-system`, and the admission policy with its binding. Release images are multi-arch (amd64, arm64), signed with keyless cosign and carry build provenance; `install.yaml` pins the image by digest.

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
| condition `Active` | `True` once the operator has accepted this version of the spec. `False` with reason `Conflict` when an older `ImagePatch` has the same source, or its source or target chains into this one. `False` with reason `Untrusted` when no trusted signer's signature on the target could be verified: it is unsigned, signed by someone else, or the registry or Sigstore could not be reached. |
| condition `Swapping` | `False` when the Pod that replaced an evicted one came back unswapped, which means the policy is not applying. The operator stops evicting for ten minutes. |
| `matching` | Pods still on the source that the rollout will evict. |
| `patched` | Pods running the target. |
| `blocked` | Pods whose eviction was refused, usually by a PodDisruptionBudget. |
| `skipped` | Matching Pods that are never evicted (see Limits). |
| `failedNamespaces` | Namespaces where the patch is switched off, with the Pod and reason. |
| `inFlight` | Evictions waiting for their replacement. |
| `signedBy` | The `TrustedSigner` whose signature was found on the target. Absent when nothing was verified. |

Editing the spec switches the patch off until the operator has checked the new version. Unless the patch is paused, an edit also clears `failedNamespaces`. So pause to investigate a failure, and unpause to retry once the cause is fixed.

The namespaces `kube-system`, `kube-public`, `kube-node-lease` and `repoint-system` are never patched.

## Signature verification

Off until you create a `TrustedSigner`. From then on, an `ImagePatch` only becomes active if its target is signed with [cosign](https://github.com/sigstore/cosign) by one of your signers.

```yaml
apiVersion: repoint.rickli.dev/v1alpha1
kind: TrustedSigner
metadata:
  name: patch-pipeline
spec:
  # A keyless identity on the public Sigstore instance ...
  keyless:
    issuer: https://token.actions.githubusercontent.com
    # Use subject for an exact match. subjectRegExp must match the whole identity.
    subjectRegExp: https://github\.com/acme/patches/\.github/workflows/release\.yml@refs/tags/v.*
---
apiVersion: repoint.rickli.dev/v1alpha1
kind: TrustedSigner
metadata:
  name: vendor
spec:
  # ... or a cosign public key.
  key: |
    -----BEGIN PUBLIC KEY-----
    MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE...
    -----END PUBLIC KEY-----
```

- **Untrusted patches** show `Active=False` with reason `Untrusted` and the error per signer in the message. They are retried every minute, so signing the image or adding the signer is enough.
- **When it is checked.** When a patch is created or its target changes, and again when the signer that vouched for it is edited or deleted. A registry outage or an operator restart never switches off a patch that was verified.
- **Switching it on later** stops unsigned patches from swapping new Pods. Pods that were already swapped keep running the target.
- **Formats.** Both the bundle that cosign 3 attaches to the image and the older `sha256-<digest>.sig` tag are read. The signature must be in the target's own repository.
- **Private registries.** Put the credentials in a Secret named `repoint-registry` of type `kubernetes.io/dockerconfigjson` in `repoint-system`, then restart the operator. Only credentials stored in the file itself (`auths`) work; the image contains no credential helpers.
- **Network.** The operator needs outbound HTTPS to the target's registry, to the token and storage hosts that registry redirects to, and, for keyless signers, to `tuf-repo-cdn.sigstore.dev`. A registry at an RFC 1918 IPv4 address, `127.0.0.1`, `[::1]`, `localhost:<port>` or a `*.localhost` name may be contacted over plain HTTP when HTTPS fails or is slow to answer.
- **Access.** Let only cluster admins write `TrustedSigner`. Deleting the last one switches verification off. Write access to `imagepatches/status` (also granted by `imagepatches/*` or `*`) lets its holder mark any patch active and verified; grant it only to the operator.
- **Egress.** The operator contacts whatever host a target names. If people other than cluster admins can write `ImagePatch`, restrict the operator's egress with a NetworkPolicy.

## Limits

- **The source is matched as an exact string.** `nginx:1.27.3` and `docker.io/library/nginx:1.27.3` are different sources and need two `ImagePatch` objects. A tenant can avoid a patch by spelling the image differently: repoint remediates, it does not enforce.
- **The string is the one in the Pod, not the one in your manifest.** Admission add-ons that pin tags to digests, as Kyverno and Sigstore's policy-controller do by default, turn `nginx:1.27.3` into `nginx:1.27.3@sha256:…` in Pods and in workload templates. A patch whose source is the tag then matches nothing and reports nothing. Copy the source from a running Pod.
- **A source is a name, not an image content.** repoint cannot tell which image a tag points at. Use it for version tags that are never re-pushed, such as `nginx:1.27.3`, which is what GitOps setups normally deploy: when the chart moves to a fixed version, the patch stops matching by itself. Do not use it for moving tags such as `latest` or `1.27`: if the tag is re-pushed with the fix, the patch keeps swapping to the older patched image until you delete the `ImagePatch`. A source that includes a digest is exact, and stops matching once the tag points elsewhere.
- **Only Pods of ReplicaSets, StatefulSets, DaemonSets and ReplicationControllers are evicted.** Bare Pods, Job Pods and Pods owned by anything else (Tekton, Argo Workflows, operators' own kinds) are swapped when they are created but never evicted, because nothing would recreate them.
- **Staged upgrades are left alone.** A StatefulSet Pod is not evicted while its StatefulSet holds back a template change, and Pods of `OnDelete` DaemonSets are never evicted, because evicting them would deploy that change. A DaemonSet with misscheduled Pods is not evicted either, because those Pods would not come back.
- **A replacement that cannot be scheduled** within `readyTimeout` fails its namespace like any other replacement that does not become ready. Set `readyTimeout` longer than a node scale-up takes.
- **`readyTimeout` must cover the old Pod's shutdown** where the replacement cannot start before the old Pod is gone, such as a single replica with a ReadWriteOnce volume or a namespace at its resource quota.
- **A workload with a Pod stuck terminating is not evicted further** until that Pod is gone. Its remaining Pods stay in `matching`.
- **A Pod whose PodDisruptionBudget never allows a disruption is not rolled.**
- **The target must be pullable everywhere in scope.** repoint does not add pull secrets. A namespace that cannot pull the target is switched off for the patch.
- **The target must cover every node platform.** A single-architecture digest breaks Pods on other architectures.
- **If an admission policy rejects the target** (a registry allowlist, a signature check), the swapped Pods cannot be created. repoint only notices where it evicted a Pod itself, and switches that namespace off after `readyTimeout`. Pods created for any other reason, such as a scale-up, a new revision or a node drain, stay rejected until you delete the `ImagePatch` or narrow its scope, and its status does not show it: look for `FailedCreate` events on the workload. Try a new target in one namespace first.
- **Without a `TrustedSigner`, write access to `ImagePatch` is as powerful as cluster-admin**: it chooses the image that workloads run. With one, it can still choose any image a trusted signer has ever signed, including old ones. Limit which tenants a patch reaches with `namespaces`, not `podLabels`, since tenants set their own labels.
- **repoint does not check a key signature's timestamp or transparency-log entry.** A leaked key cannot be limited to a period; replace the `TrustedSigner`.
- **A bundle signature may not be found on a target with many attachments.** So that a hostile registry cannot exhaust it, the operator stops after 200 registry requests and 1 MiB per signature format, which is about 40 attachments, and skips the ones it did not reach. A signature in the `.sig` tag is not affected. Signatures larger than 32 KiB are ignored.
- **An untrusted patch still counts in the conflict rule.** An older untrusted patch blocks a newer one with the same source until it is deleted.
- **Not supported:** Notation signatures, private Sigstore instances, signatures stored in another repository.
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
