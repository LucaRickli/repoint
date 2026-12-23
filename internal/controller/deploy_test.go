package controller

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	admv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

const digest = "@sha256:0000000000000000000000000000000000000000000000000000000000000000"

var (
	ctx    = context.Background()
	scheme = runtime.NewScheme()
	k8s    client.Client
)

func TestMain(m *testing.M) {
	env := &envtest.Environment{
		CRDInstallOptions:     envtest.CRDInstallOptions{Paths: []string{"../../deploy/crd.yaml"}},
		ErrorIfCRDPathMissing: true,
	}
	if _, err := env.Start(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	code := 1
	if err := setup(env); err != nil {
		fmt.Println(err)
	} else {
		code = m.Run()
	}
	if err := env.Stop(); err != nil {
		fmt.Println(err)
	}
	os.Exit(code)
}

func setup(env *envtest.Environment) error {
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return err
	}
	var err error
	if k8s, err = client.New(env.Config, client.Options{Scheme: scheme}); err != nil {
		return err
	}
	for _, ns := range []string{"team-a", "team-b", "team-c", "repoint-system"} {
		if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
			return err
		}
	}
	objs, err := policyManifests()
	if err != nil {
		return err
	}
	for _, obj := range objs {
		if err := k8s.Create(ctx, obj); err != nil {
			return err
		}
	}
	return nil
}

func policyManifests() ([]client.Object, error) {
	data, err := os.ReadFile("../../deploy/policy.yaml")
	if err != nil {
		return nil, err
	}
	var objs []client.Object
	for _, doc := range strings.Split(string(data), "\n---\n") {
		obj, _, err := serializer.NewCodecFactory(scheme).UniversalDeserializer().Decode([]byte(doc), nil, nil)
		if err != nil {
			return nil, err
		}
		objs = append(objs, obj.(client.Object))
	}
	return objs, nil
}

func src(name string) string { return "example.com/" + name + ":1" }
func dst(name string) string { return "registry.example.com/" + name + digest }

func newPatch(t *testing.T, name string, spec v1alpha1.ImagePatchSpec) *v1alpha1.ImagePatch {
	t.Helper()
	spec.Source, spec.Target = cmp.Or(spec.Source, src(name)), dst(name)
	p := &v1alpha1.ImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
	if err := k8s.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	return p
}

// setActive writes the Active condition the controller would write; observedGeneration 0 leaves the field out.
func setActive(t *testing.T, p *v1alpha1.ImagePatch, status metav1.ConditionStatus, observedGeneration int64) {
	t.Helper()
	p.Status.Conditions = []metav1.Condition{{
		Type: "Active", Status: status, Reason: "Activated", ObservedGeneration: observedGeneration, LastTransitionTime: metav1.Now(),
	}}
	if err := k8s.Status().Update(ctx, p); err != nil {
		t.Fatal(err)
	}
}

func newPod(ns string, labels map[string]string, initImages []string, images ...string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{GenerateName: "pod-", Namespace: ns, Labels: labels}}
	for i, image := range initImages {
		pod.Spec.InitContainers = append(pod.Spec.InitContainers, corev1.Container{Name: fmt.Sprintf("init%d", i), Image: image})
	}
	for i, image := range images {
		pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: fmt.Sprintf("c%d", i), Image: image})
	}
	return pod
}

// admit creates a copy of pod and returns it as admission left it.
func admit(t *testing.T, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	pod = pod.DeepCopy()
	if err := k8s.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

func images(pod *corev1.Pod) []string {
	var out []string
	for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		out = append(out, c.Image)
	}
	return out
}

// admitUntil polls because admission reads ImagePatches from an informer that lags behind writes.
func admitUntil(t *testing.T, pod *corev1.Pod, want ...string) *corev1.Pod {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := admit(t, pod)
		if slices.Equal(images(got), want) {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("images %v, want %v", images(got), want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

var canaries int

// settle waits until admission has seen every earlier ImagePatch write: the informer delivers events in order,
// so once a freshly activated canary swaps, all writes before it are visible too.
func settle(t *testing.T) {
	t.Helper()
	canaries++
	p := newPatch(t, fmt.Sprintf("canary-%d", canaries), v1alpha1.ImagePatchSpec{})
	setActive(t, p, metav1.ConditionTrue, p.Generation)
	admitUntil(t, newPod("team-a", nil, nil, p.Spec.Source), p.Spec.Target)
}

// Cases 1 and 2.
func TestSwap(t *testing.T) {
	p := newPatch(t, "swap", v1alpha1.ImagePatchSpec{
		Namespaces: []string{"team-a"},
		PodLabels:  map[string]string{"app": "web"},
	})
	setActive(t, p, metav1.ConditionTrue, p.Generation)

	pod := newPod("team-a", map[string]string{"app": "web"}, []string{src("swap"), "example.com/other-init:1"}, src("swap"), "example.com/other:1")
	got := admitUntil(t, pod, dst("swap"), "example.com/other-init:1", dst("swap"), "example.com/other:1")
	if a := got.Annotations["repoint.rickli.dev/swap"]; a != src("swap") {
		t.Errorf("annotation %q, want %q", a, src("swap"))
	}
}

// Case 3.
func TestNotSwapped(t *testing.T) {
	web := map[string]string{"app": "web"}
	scoped := newPatch(t, "scoped", v1alpha1.ImagePatchSpec{
		Namespaces: []string{"team-a", "team-b"},
		PodLabels:  web,
	})
	scoped.Status.FailedNamespaces = []v1alpha1.FailedNamespace{{Name: "team-b", Pod: "web-1", Reason: "test", Time: metav1.Now()}}
	setActive(t, scoped, metav1.ConditionTrue, scoped.Generation)
	everywhere := newPatch(t, "everywhere", v1alpha1.ImagePatchSpec{})
	setActive(t, everywhere, metav1.ConditionTrue, everywhere.Generation)
	newPatch(t, "no-status", v1alpha1.ImagePatchSpec{})
	inactive := newPatch(t, "inactive", v1alpha1.ImagePatchSpec{})
	setActive(t, inactive, metav1.ConditionFalse, inactive.Generation)

	stale := newPatch(t, "stale", v1alpha1.ImagePatchSpec{})
	setActive(t, stale, metav1.ConditionTrue, stale.Generation)
	admitUntil(t, newPod("team-a", nil, nil, src("stale")), dst("stale"))
	stale.Spec.Rollout.MaxConcurrent = 2 // a field the policy does not read
	if err := k8s.Update(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if c := stale.Status.Conditions[0]; c.Status != metav1.ConditionTrue || c.ObservedGeneration >= stale.Generation {
		t.Fatalf("spec edit should leave Active=True behind generation %d, got %+v", stale.Generation, c)
	}
	settle(t)

	for _, tc := range []struct {
		name    string
		pod     *corev1.Pod
		swapped bool
	}{
		{"control: scoped in scope", newPod("team-a", web, nil, src("scoped")), true},
		{"control: everywhere", newPod("team-c", nil, nil, src("everywhere")), true},
		{"namespace not in spec.namespaces", newPod("team-c", web, nil, src("scoped")), false},
		{"label missing", newPod("team-a", nil, nil, src("scoped")), false},
		{"label different", newPod("team-a", map[string]string{"app": "db"}, nil, src("scoped")), false},
		{"no status", newPod("team-a", nil, nil, src("no-status")), false},
		{"Active is False", newPod("team-a", nil, nil, src("inactive")), false},
		{"observedGeneration behind generation", newPod("team-a", nil, nil, src("stale")), false},
		{"namespace in status.failedNamespaces", newPod("team-b", web, nil, src("scoped")), false},
		{"kube-system", newPod("kube-system", nil, nil, src("everywhere")), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := admit(t, tc.pod)
			if swapped := !slices.Equal(images(got), images(tc.pod)); swapped != tc.swapped {
				t.Errorf("swapped %v, want %v (images %v)", swapped, tc.swapped, images(got))
			}
		})
	}
}

// Case 4.
func TestTwoPatches(t *testing.T) {
	for _, name := range []string{"pair-a", "pair-b"} {
		p := newPatch(t, name, v1alpha1.ImagePatchSpec{})
		setActive(t, p, metav1.ConditionTrue, p.Generation)
	}
	got := admitUntil(t, newPod("team-a", nil, nil, src("pair-a"), src("pair-b")), dst("pair-a"), dst("pair-b"))
	for _, name := range []string{"pair-a", "pair-b"} {
		if a := got.Annotations["repoint.rickli.dev/"+name]; a != src(name) {
			t.Errorf("annotation for %s %q, want %q", name, a, src(name))
		}
	}
}

// Case 5.
func TestFailOpen(t *testing.T) {
	// Active=True without observedGeneration makes the policy's CEL fail for this param.
	broken := newPatch(t, "broken", v1alpha1.ImagePatchSpec{})
	setActive(t, broken, metav1.ConditionTrue, 0)
	sibling := newPatch(t, "sibling", v1alpha1.ImagePatchSpec{})
	setActive(t, sibling, metav1.ConditionTrue, sibling.Generation)

	got := admitUntil(t, newPod("team-a", nil, nil, src("broken"), src("sibling")), src("broken"), dst("sibling"))
	if _, ok := got.Annotations["repoint.rickli.dev/broken"]; ok {
		t.Error("broken patch left an annotation")
	}
}

// Case 6.
func TestCRDRejects(t *testing.T) {
	type row struct {
		name   string
		path   []string
		value  any
		reject string // part of the expected error, empty when the object is valid
		source string // spec.source when not src("crd")
	}
	rows := []row{
		{name: "control: valid, name of 63", path: []string{"metadata", "name"}, value: strings.Repeat("a", 63)},
		{name: "target without digest", path: []string{"spec", "target"}, value: "registry.example.com/x:1", reject: "spec.target"},
		{name: "target with trailing newline", path: []string{"spec", "target"}, value: dst("crd") + "\n", reject: "spec.target"},
		{name: "target with trailing space", path: []string{"spec", "target"}, value: dst("crd") + " ", reject: "spec.target"},
		{name: "target with leading no-break space", path: []string{"spec", "target"}, value: "\u00a0" + dst("crd"), reject: "spec.target"},
		{name: "source equals target", path: []string{"spec", "source"}, value: dst("crd"), reject: "the target must not match the source"},
		{name: "target is the source pinned", path: []string{"spec", "target"}, value: src("crd") + digest, reject: "the target must not match the source"},
		{name: "target is the source pinned, port registry", path: []string{"spec", "target"}, value: "localhost:5000/crd:1" + digest, source: "localhost:5000/crd:1", reject: "the target must not match the source"},
		{name: "control: target is a bare source's digest", path: []string{"spec", "target"}, value: "example.com/crd" + digest, source: "example.com/crd"},
		{name: "control: target is a port registry source's digest", path: []string{"spec", "target"}, value: "localhost:5000/crd" + digest, source: "localhost:5000/crd"},
		{name: "control: target is another tag pinned", path: []string{"spec", "target"}, value: "example.com/crd:2" + digest},
		{name: "name longer than 63", path: []string{"metadata", "name"}, value: strings.Repeat("a", 64), reject: "at most 63 characters"},
		{name: "maxConcurrent 0", path: []string{"spec", "rollout", "maxConcurrent"}, value: int64(0), reject: "spec.rollout.maxConcurrent"},
		{name: "readyTimeout banana", path: []string{"spec", "rollout", "readyTimeout"}, value: "banana", reject: "spec.rollout.readyTimeout"},
		{name: "readyTimeout 1d", path: []string{"spec", "rollout", "readyTimeout"}, value: "1d", reject: "spec.rollout.readyTimeout"},
		{name: "readyTimeout 0s", path: []string{"spec", "rollout", "readyTimeout"}, value: "0s", reject: "spec.rollout.readyTimeout"},
	}
	for _, ns := range ExcludedNamespaces {
		rows = append(rows, row{name: "excluded namespace " + ns, path: []string{"spec", "namespaces"}, value: []any{"team-a", ns}, reject: "spec.namespaces"})
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			// Unstructured, because the Go types cannot hold some of the bad values.
			p := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "repoint.rickli.dev/v1alpha1",
				"kind":       "ImagePatch",
				"metadata":   map[string]any{"name": "crd"},
				"spec":       map[string]any{"source": cmp.Or(tc.source, src("crd")), "target": dst("crd")},
			}}
			if err := unstructured.SetNestedField(p.Object, tc.value, tc.path...); err != nil {
				t.Fatal(err)
			}
			err := k8s.Create(ctx, p, client.DryRunAll)
			switch {
			case tc.reject == "" && err != nil:
				t.Fatal(err)
			case tc.reject != "" && (!apierrors.IsInvalid(err) || !strings.Contains(err.Error(), tc.reject)):
				t.Fatalf("got %v, want Invalid mentioning %q", err, tc.reject)
			}
		})
	}
}

// Case 7.
func TestCreateStoresNoStatus(t *testing.T) {
	p := &v1alpha1.ImagePatch{
		ObjectMeta: metav1.ObjectMeta{Name: "with-status"},
		Spec:       v1alpha1.ImagePatchSpec{Source: src("with-status"), Target: dst("with-status")},
		Status: v1alpha1.ImagePatchStatus{
			Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Reason: "Activated", ObservedGeneration: 1, LastTransitionTime: metav1.Now()}},
			Matching:   3,
		},
	}
	if err := k8s.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	got := &v1alpha1.ImagePatch{}
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(p), got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Status, v1alpha1.ImagePatchStatus{}) {
		t.Errorf("status %+v, want none", got.Status)
	}
}

func TestDefaults(t *testing.T) {
	p := &v1alpha1.ImagePatch{
		ObjectMeta: metav1.ObjectMeta{Name: "defaults"},
		Spec:       v1alpha1.ImagePatchSpec{Source: src("defaults"), Target: dst("defaults")},
	}
	if err := k8s.Create(ctx, p, client.DryRunAll); err != nil {
		t.Fatal(err)
	}
	if r := p.Spec.Rollout; r.MaxConcurrent != 1 || r.ReadyTimeout.Duration != 5*time.Minute {
		t.Errorf("rollout %+v, want maxConcurrent 1 and readyTimeout 5m", r)
	}
}

// Case 9; case 6 and case 8 check the same lists against the API server.
func TestExcludedNamespacesAgree(t *testing.T) {
	objs, err := policyManifests()
	if err != nil {
		t.Fatal(err)
	}
	var binding []string
	for _, obj := range objs {
		if b, ok := obj.(*admv1.MutatingAdmissionPolicyBinding); ok {
			for _, e := range b.Spec.MatchResources.NamespaceSelector.MatchExpressions {
				if e.Key == "kubernetes.io/metadata.name" && e.Operator == metav1.LabelSelectorOpNotIn {
					binding = e.Values
				}
			}
		}
	}
	if !slices.Equal(binding, ExcludedNamespaces) {
		t.Errorf("binding excludes %v, Go excludes %v", binding, ExcludedNamespaces)
	}

	data, err := os.ReadFile("../../deploy/crd.yaml")
	if err != nil {
		t.Fatal(err)
	}
	crd := &apiextv1.CustomResourceDefinition{}
	if err := yaml.Unmarshal(data, crd); err != nil {
		t.Fatal(err)
	}
	rule := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["namespaces"].Items.Schema.XValidations[0].Rule
	if want := fmt.Sprintf("!(self in ['%s'])", strings.Join(ExcludedNamespaces, "', '")); rule != want {
		t.Errorf("CRD rule %q, want %q", rule, want)
	}
}
