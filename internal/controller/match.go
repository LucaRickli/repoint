package controller

import (
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

// ExcludedNamespaces are never patched; deploy/policy.yaml and the CRD carry the same list.
var ExcludedNamespaces = []string{"kube-system", "kube-public", "kube-node-lease", "repoint-system"}

// matchesSource reports whether image is source or, when source has a tag (a colon after the last slash) and no digest, source
// pinned to a digest, as signature add-ons rewrite it; deploy/policy.yaml and the CRD hold the same rule in CEL.
func matchesSource(image, source string) bool {
	tagged := !strings.Contains(source, "@") && strings.LastIndex(source, ":") > strings.LastIndex(source, "/")
	return image == source || tagged && strings.HasPrefix(image, source+"@sha256:")
}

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
	isSource := func(c corev1.Container) bool { return matchesSource(c.Image, p.Spec.Source) }
	return slices.ContainsFunc(pod.Spec.Containers, isSource) || slices.ContainsFunc(pod.Spec.InitContainers, isSource)
}
