# Install

repoint needs Kubernetes 1.36 or later and nothing else: no webhook, no certificate, no feature gate. The operator Pod meets the `restricted` Pod Security Standard, so its namespace needs no label or exemption.

## With kubectl

```sh
kubectl apply -f https://github.com/lucarickli/repoint/releases/latest/download/install.yaml
kubectl -n repoint-system rollout status deploy/repoint
```

To pin a release, replace `latest/download` with `download/<version>`. The manifest pins the operator image by digest either way.

To upgrade, apply the manifest of the new release. To uninstall, see [Stopping and uninstalling](../README.md#stopping-and-uninstalling).

## On Talos

Talos needs no preparation, so the kubectl install above works as it is, and so does any GitOps tool. Talos' default Pod Security configuration (enforce `baseline`, warn and audit `restricted`) admits the operator without a warning.

Use kubectl or GitOps if you can. Talos can also install repoint from the machine config, as described below, but it only ever creates objects: it does not update or remove them by itself.

Everything in this section was tested on Talos 1.15.0 with Kubernetes 1.38.0 and one control-plane node. Any Talos release that runs Kubernetes 1.36 or later should work; see the [Talos support matrix](https://docs.siderolabs.com/talos/v1.15/getting-started/support-matrix).

### Through the machine config

Add this document to the machine config of the control-plane nodes.

```yaml
# repoint.yaml
apiVersion: v1alpha1
kind: KubeExternalManifestConfig
name: repoint
url: https://github.com/lucarickli/repoint/releases/download/<version>/install.yaml
```

For a new cluster, pass it as a control-plane config patch when you generate the configs. For a running cluster:

```sh
talosctl -n <control-plane-ip> patch mc --patch @repoint.yaml
```

Talos downloads and applies the manifest within seconds, without a reboot. On a new cluster it is applied while the cluster comes up.

- **Name a release in the URL.** Talos does not watch the URL: it downloads the file when this document changes or the node boots. With `latest/download` you would not know which release is running.
- **A URL that cannot be fetched is accepted without an error.** If repoint does not appear, look at `talosctl -n <control-plane-ip> logs controller-runtime`.
- **Do not manage the same objects with kubectl.** Talos does not recreate an object that was deleted with kubectl, and `kubectl apply --server-side` conflicts with Talos' ownership of the fields.
- **Older Talos releases** that do not know this document take the URL in the list `cluster.extraManifests` instead.

### Upgrading

Change the version in the URL and patch again. Talos then creates the objects that are new in that release, but leaves the existing ones, such as the operator Deployment and the admission policies, as they were. Sync them with the Kubernetes upgrade command, naming the version the cluster already runs:

```sh
talosctl -n <control-plane-ip> patch mc --patch @repoint.yaml
talosctl -n <control-plane-ip> upgrade-k8s --to <running Kubernetes version> --dry-run   # shows what would change
talosctl -n <control-plane-ip> upgrade-k8s --to <running Kubernetes version>
```

### Removing

```yaml
# repoint-delete.yaml
apiVersion: v1alpha1
kind: KubeExternalManifestConfig
name: repoint
$patch: delete
```

```sh
talosctl -n <control-plane-ip> patch mc --patch @repoint-delete.yaml
```

This alone removes nothing from the cluster: repoint keeps running. The next `talosctl upgrade-k8s`, including a routine Kubernetes upgrade, then deletes everything the manifest created: the operator, the admission policies, the CRDs and with them every `ClusterImagePatch` and `ImagePatch`. Run it right away if you want repoint gone. If you only want to stop Talos from managing repoint, first hand the objects over as the Talos guide on [upgrading Kubernetes](https://docs.siderolabs.com/kubernetes-guides/advanced-guides/upgrading-kubernetes) describes.

### Without access to GitHub

Where the control plane cannot reach GitHub, put the manifest into the machine config itself. To upgrade, build the file from the new `install.yaml` and patch again, then sync as above. To remove, use the delete document above with this `kind`.

```sh
{ printf 'apiVersion: v1alpha1\nkind: KubeInlineManifestConfig\nname: repoint\nmanifest: |\n'; sed 's/^/  /' install.yaml; } > repoint-inline.yaml
talosctl -n <control-plane-ip> patch mc --patch @repoint-inline.yaml
```
