package controller

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

// Case 8: every row gets its own active ImagePatch, and Matches and the policy must both give want.
func TestMatchRuleAgrees(t *testing.T) {
	web := map[string]string{"app": "web"}
	type row struct {
		name       string
		namespaces []string          // spec.namespaces
		podLabels  map[string]string // spec.podLabels
		ns         string            // Pod namespace
		labels     map[string]string // Pod labels
		init       bool              // source in an init container instead of a container
		other      bool              // Pod runs another image
		source     string            // spec.source when not the default tag
		image      string            // Pod image when not the source
		want       bool
	}
	pin := "@sha256:" + strings.Repeat("1", 64)
	rows := []row{
		{name: "in scope", namespaces: []string{"team-a"}, podLabels: web, ns: "team-a", labels: web, want: true},
		{name: "init container", namespaces: []string{"team-a"}, podLabels: web, ns: "team-a", labels: web, init: true, want: true},
		{name: "extra Pod labels", podLabels: web, ns: "team-a", labels: map[string]string{"app": "web", "tier": "x"}, want: true},
		{name: "namespace not listed", namespaces: []string{"team-a"}, ns: "team-b", want: false},
		{name: "label missing", podLabels: web, ns: "team-a", want: false},
		{name: "label differs", podLabels: web, ns: "team-a", labels: map[string]string{"app": "db"}, want: false},
		{name: "empty label value, label absent", podLabels: map[string]string{"tier": ""}, ns: "team-a", labels: web, want: false},
		{name: "empty label value, label present", podLabels: map[string]string{"tier": ""}, ns: "team-a", labels: map[string]string{"tier": ""}, want: true},
		{name: "other image", ns: "team-a", other: true, want: false},
		{name: "empty scope", ns: "team-b", want: true},
		{name: "tag source, pinned", source: "example.com/pin-tag:1", image: "example.com/pin-tag:1" + pin, ns: "team-a", want: true},
		{name: "tag source, pinned, init container", source: "example.com/pin-init:1", image: "example.com/pin-init:1" + pin, ns: "team-a", init: true, want: true},
		{name: "tag source, another tag pinned", source: "example.com/pin-other:1", image: "example.com/pin-other:2" + pin, ns: "team-a", want: false},
		{name: "tag source, a longer tag pinned", source: "example.com/pin-long:1", image: "example.com/pin-long:10" + pin, ns: "team-a", want: false},
		{name: "bare repository source, digest", source: "example.com/pin-bare", image: "example.com/pin-bare" + pin, ns: "team-a", want: false},
		{name: "port registry source without a tag, digest", source: "localhost:5000/pin-port", image: "localhost:5000/pin-port" + pin, ns: "team-a", want: false},
		{name: "port registry source with a tag, pinned", source: "localhost:5000/pin-port-tag:1", image: "localhost:5000/pin-port-tag:1" + pin, ns: "team-a", want: true},
		{name: "digest source, exact", source: "example.com/pin-exact:1" + pin, ns: "team-a", want: true},
		{name: "digest source, same digest under another tag", source: "example.com/pin-dig:1" + pin, image: "example.com/pin-dig:2" + pin, ns: "team-a", want: false},
		{name: "digest source, pinned again", source: "example.com/pin-again:1" + pin, image: "example.com/pin-again:1" + pin + pin, ns: "team-a", want: false},
	}
	for _, ns := range ExcludedNamespaces {
		rows = append(rows, row{name: "excluded " + ns, ns: ns, want: false})
	}

	patches := make([]*v1alpha1.ImagePatch, len(rows))
	for i, r := range rows {
		patches[i] = newPatch(t, fmt.Sprintf("match-%d", i), v1alpha1.ImagePatchSpec{Source: r.source, Namespaces: r.namespaces, PodLabels: r.podLabels})
		setActive(t, patches[i], metav1.ConditionTrue, patches[i].Generation)
	}
	settle(t)

	for i, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			p := patches[i]
			image := cmp.Or(r.image, p.Spec.Source)
			if r.other {
				image = "example.com/other:1"
			}
			pod := newPod(r.ns, r.labels, nil, image)
			if r.init {
				pod = newPod(r.ns, r.labels, []string{image}, "example.com/other:1")
			}
			if got := Matches(p, pod); got != r.want {
				t.Errorf("Matches %v, want %v", got, r.want)
			}
			if got := slices.Contains(images(admit(t, pod)), p.Spec.Target); got != r.want {
				t.Errorf("policy swapped %v, want %v", got, r.want)
			}
		})
	}
}
