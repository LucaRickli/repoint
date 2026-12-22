package controller

import (
	"slices"

	corev1 "k8s.io/api/core/v1"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

// ExcludedNamespaces are never patched; deploy/policy.yaml and the CRD carry the same list.
var ExcludedNamespaces = []string{"kube-system", "kube-public", "kube-node-lease", "repoint-system"}

// Matches is the match rule; deploy/policy.yaml holds the same rule in CEL.
func Matches(p *v1alpha1.ImagePatch, pod *corev1.Pod) bool {
	if slices.Contains(ExcludedNamespaces, pod.Namespace) {
		return false
	}
	if len(p.Spec.Namespaces) > 0 && !slices.Contains(p.Spec.Namespaces, pod.Namespace) {
		return false
	}
	for k, v := range p.Spec.PodLabels {
		if got, ok := pod.Labels[k]; !ok || got != v {
			return false
		}
	}
	isSource := func(c corev1.Container) bool { return c.Image == p.Spec.Source }
	return slices.ContainsFunc(pod.Spec.Containers, isSource) || slices.ContainsFunc(pod.Spec.InitContainers, isSource)
}
