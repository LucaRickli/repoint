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
	rbacv1 "k8s.io/api/rbac/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

const digest = "@sha256:0000000000000000000000000000000000000000000000000000000000000000"

var (
	ctx    = context.Background()
	scheme = runtime.NewScheme()
	cfg    *rest.Config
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
	cfg = env.Config
	if k8s, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		return err
	}
	for _, ns := range []string{"team-a", "team-b", "team-c", "repoint-system"} {
		if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
			return err
		}
	}
	objs, err := manifests("policy.yaml")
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

func manifests(file string) ([]client.Object, error) {
	data, err := os.ReadFile("../../deploy/" + file)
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

// newPatch creates the ClusterImagePatch name, limited to namespaces when there are any.
func newPatch(t *testing.T, name string, spec v1alpha1.ImagePatchSpec, namespaces ...string) *v1alpha1.ClusterImagePatch {
	t.Helper()
	spec.Source, spec.Target = cmp.Or(spec.Source, src(name)), dst(name)
	p := &v1alpha1.ClusterImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ClusterImagePatchSpec{ImagePatchSpec: spec, Namespaces: namespaces}}
	if err := k8s.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	return p
}

// newNSPatch creates the ImagePatch ns/name.
func newNSPatch(t *testing.T, ns, name string, spec v1alpha1.ImagePatchSpec) *v1alpha1.ImagePatch {
	t.Helper()
	spec.Source, spec.Target = cmp.Or(spec.Source, src(name)), dst(name)
	p := &v1alpha1.ImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Spec: spec}
	if err := k8s.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	return p
}

// setActive writes the Active condition the controller would write; observedGeneration 0 leaves the field out.
func setActive(t *testing.T, p client.Object, status metav1.ConditionStatus, observedGeneration int64) {
	t.Helper()
	view(p).status.Conditions = []metav1.Condition{{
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

// settle waits until admission has seen every earlier write of either kind: each kind's informer delivers events in order,
// so once a freshly activated canary of each kind swaps, all writes before it are visible too.
func settle(t *testing.T) {
	t.Helper()
	canaries++
	p := newPatch(t, fmt.Sprintf("canary-%d", canaries), v1alpha1.ImagePatchSpec{})
	setActive(t, p, metav1.ConditionTrue, p.Generation)
	q := newNSPatch(t, "team-a", fmt.Sprintf("ns-canary-%d", canaries), v1alpha1.ImagePatchSpec{})
	setActive(t, q, metav1.ConditionTrue, q.Generation)
	admitUntil(t, newPod("team-a", nil, nil, p.Spec.Source, q.Spec.Source), p.Spec.Target, q.Spec.Target)
}

// Cases 1 and 2; one name for both kinds, so the annotation keys must differ.
func TestSwap(t *testing.T) {
	p := newPatch(t, "swap", v1alpha1.ImagePatchSpec{PodLabels: map[string]string{"app": "web"}}, "team-a")
	setActive(t, p, metav1.ConditionTrue, p.Generation)
	q := newNSPatch(t, "team-a", "swap", v1alpha1.ImagePatchSpec{Source: src("swap-ns")})
	setActive(t, q, metav1.ConditionTrue, q.Generation)

	pod := newPod("team-a", map[string]string{"app": "web"}, []string{src("swap"), "example.com/other-init:1"}, src("swap"), "example.com/other:1", src("swap-ns"))
	got := admitUntil(t, pod, dst("swap"), "example.com/other-init:1", dst("swap"), "example.com/other:1", dst("swap"))
	for key, want := range map[string]string{"cluster.repoint.rickli.dev/swap": src("swap"), "repoint.rickli.dev/swap": src("swap-ns")} {
		if a := got.Annotations[key]; a != want {
			t.Errorf("annotation %s %q, want %q", key, a, want)
		}
	}
}

// Case 3.
func TestNotSwapped(t *testing.T) {
	web := map[string]string{"app": "web"}
	scoped := newPatch(t, "scoped", v1alpha1.ImagePatchSpec{PodLabels: web}, "team-a", "team-b")
	scoped.Status.FailedNamespaces = []v1alpha1.FailedNamespace{{Name: "team-b", Pod: "web-1", Reason: "test", Time: metav1.Now()}}
	setActive(t, scoped, metav1.ConditionTrue, scoped.Generation)
	everywhere := newPatch(t, "everywhere", v1alpha1.ImagePatchSpec{})
	setActive(t, everywhere, metav1.ConditionTrue, everywhere.Generation)
	newPatch(t, "no-status", v1alpha1.ImagePatchSpec{})
	inactive := newPatch(t, "inactive", v1alpha1.ImagePatchSpec{})
	setActive(t, inactive, metav1.ConditionFalse, inactive.Generation)
	newNSPatch(t, "team-a", "ns-no-status", v1alpha1.ImagePatchSpec{})
	nsInactive := newNSPatch(t, "team-a", "ns-inactive", v1alpha1.ImagePatchSpec{})
	setActive(t, nsInactive, metav1.ConditionFalse, nsInactive.Generation)
	nsFailed := newNSPatch(t, "team-a", "ns-failed", v1alpha1.ImagePatchSpec{})
	nsFailed.Status.FailedNamespaces = []v1alpha1.FailedNamespace{{Name: "team-a", Pod: "web-1", Reason: "test", Time: metav1.Now()}}
	setActive(t, nsFailed, metav1.ConditionTrue, nsFailed.Generation)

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
		{"kube-system is patched", newPod("kube-system", nil, nil, src("everywhere")), true},
		{"repoint-system", newPod("repoint-system", nil, nil, src("everywhere")), false},
		{"ImagePatch: no status", newPod("team-a", nil, nil, src("ns-no-status")), false},
		{"ImagePatch: Active is False", newPod("team-a", nil, nil, src("ns-inactive")), false},
		{"ImagePatch: namespace in status.failedNamespaces", newPod("team-a", nil, nil, src("ns-failed")), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := admit(t, tc.pod)
			if swapped := !slices.Equal(images(got), images(tc.pod)); swapped != tc.swapped {
				t.Errorf("swapped %v, want %v (images %v)", swapped, tc.swapped, images(got))
			}
		})
	}
}

// The repoint policy must not apply an ImagePatch outside its namespace even when a binding hands it one.
func TestForeignParams(t *testing.T) {
	objs, err := manifests("policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var policy *admv1.MutatingAdmissionPolicy
	var foreign *admv1.MutatingAdmissionPolicyBinding
	for _, obj := range objs {
		switch o := obj.(type) {
		case *admv1.MutatingAdmissionPolicy:
			if o.Name == "repoint" {
				policy = o
			}
		case *admv1.MutatingAdmissionPolicyBinding:
			if o.Name == "repoint" {
				foreign = o
			}
		}
	}
	// A second binding of the real policy that hands the ImagePatches of team-a to Pods of every namespace.
	foreign.Name = "foreign"
	foreign.Spec.ParamRef.Namespace = "team-a"
	// The control is the policy without its namespace condition, for labelled Pods only and bound the same way. It is created
	// after the binding above, so once it swaps a Pod, that binding is live too.
	control := policy.DeepCopy()
	control.Name = "control"
	control.Spec.MatchConditions = append(
		slices.DeleteFunc(control.Spec.MatchConditions, func(c admv1.MatchCondition) bool { return c.Name == "namespace" }),
		admv1.MatchCondition{Name: "control", Expression: "has(object.metadata.labels) && 'control' in object.metadata.labels"})
	controlBinding := foreign.DeepCopy()
	controlBinding.Name, controlBinding.Spec.PolicyName = "control", "control"
	for _, obj := range []client.Object{foreign, control, controlBinding} {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Error(err)
			}
		})
	}
	p := newNSPatch(t, "team-a", "foreign", v1alpha1.ImagePatchSpec{})
	setActive(t, p, metav1.ConditionTrue, p.Generation)

	admitUntil(t, newPod("team-b", map[string]string{"control": ""}, nil, p.Spec.Source), p.Spec.Target)
	if got := images(admit(t, newPod("team-b", nil, nil, p.Spec.Source))); !slices.Equal(got, []string{p.Spec.Source}) {
		t.Errorf("an ImagePatch in team-a swapped a Pod in team-b: images %v", got)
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
		if a := got.Annotations["cluster.repoint.rickli.dev/"+name]; a != src(name) {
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
	if _, ok := got.Annotations["cluster.repoint.rickli.dev/broken"]; ok {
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
		{name: "control: source of 1024 characters", path: []string{"spec", "source"}, value: strings.Repeat("a", 1024)},
		{name: "source of 1025 characters", path: []string{"spec", "source"}, value: strings.Repeat("a", 1025), reject: "spec.source"},
		{name: "control: target of 1024 characters", path: []string{"spec", "target"}, value: strings.Repeat("a", 1024-len(digest)) + digest},
		{name: "target of 1025 characters", path: []string{"spec", "target"}, value: strings.Repeat("a", 1025-len(digest)) + digest, reject: "spec.target"},
		{name: "name longer than 63", path: []string{"metadata", "name"}, value: strings.Repeat("a", 64), reject: "at most 63 characters"},
		{name: "maxConcurrent 0", path: []string{"spec", "rollout", "maxConcurrent"}, value: int64(0), reject: "spec.rollout.maxConcurrent"},
		{name: "control: maxConcurrent 100", path: []string{"spec", "rollout", "maxConcurrent"}, value: int64(100)},
		{name: "maxConcurrent 101", path: []string{"spec", "rollout", "maxConcurrent"}, value: int64(101), reject: "spec.rollout.maxConcurrent"},
		{name: "readyTimeout banana", path: []string{"spec", "rollout", "readyTimeout"}, value: "banana", reject: "spec.rollout.readyTimeout"},
		{name: "readyTimeout 1d", path: []string{"spec", "rollout", "readyTimeout"}, value: "1d", reject: "spec.rollout.readyTimeout"},
		{name: "readyTimeout 0s", path: []string{"spec", "rollout", "readyTimeout"}, value: "0s", reject: "spec.rollout.readyTimeout"},
	}
	cluster := slices.Clone(rows)
	for _, ns := range ExcludedNamespaces {
		cluster = append(cluster, row{name: "excluded namespace " + ns, path: []string{"spec", "namespaces"}, value: []any{"team-a", ns}, reject: "spec.namespaces"})
	}
	for _, ns := range []string{"kube-system", "kube-public", "kube-node-lease"} {
		cluster = append(cluster, row{name: "control: namespace " + ns, path: []string{"spec", "namespaces"}, value: []any{"team-a", ns}})
	}
	for _, k := range []struct {
		kind string
		rows []row
	}{{"ClusterImagePatch", cluster}, {"ImagePatch", rows}} {
		kind := k.kind
		for _, tc := range k.rows {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				// Unstructured, because the Go types cannot hold some of the bad values.
				p := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "repoint.rickli.dev/v1alpha1",
					"kind":       kind,
					"metadata":   map[string]any{"name": "crd"},
					"spec":       map[string]any{"source": cmp.Or(tc.source, src("crd")), "target": dst("crd")},
				}}
				if kind == "ImagePatch" {
					p.SetNamespace("team-a")
				}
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
}

// bothKinds returns a new ClusterImagePatch name and a new ImagePatch team-a/name, both with spec.
func bothKinds(name string, spec v1alpha1.ImagePatchSpec) []client.Object {
	return []client.Object{
		&v1alpha1.ClusterImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ClusterImagePatchSpec{ImagePatchSpec: spec}},
		&v1alpha1.ImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"}, Spec: spec},
	}
}

// Case 7.
func TestCreateStoresNoStatus(t *testing.T) {
	for _, p := range bothKinds("with-status", v1alpha1.ImagePatchSpec{Source: src("with-status"), Target: dst("with-status")}) {
		*view(p).status = v1alpha1.ImagePatchStatus{
			Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Reason: "Activated", ObservedGeneration: 1, LastTransitionTime: metav1.Now()}},
			Matching:   3,
		}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		got := p.DeepCopyObject().(client.Object)
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(p), got); err != nil {
			t.Fatal(err)
		}
		if st := *view(got).status; !reflect.DeepEqual(st, v1alpha1.ImagePatchStatus{}) {
			t.Errorf("%T status %+v, want none", p, st)
		}
	}
}

// Without the repoint-status policy, whoever controls a namespace can write its ImagePatch status, and every record costs each
// pass a scan of all Pods.
func TestStatusBounds(t *testing.T) {
	for _, p := range bothKinds("bounds", v1alpha1.ImagePatchSpec{Source: src("bounds"), Target: dst("bounds")}) {
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := k8s.Delete(ctx, p); err != nil {
				t.Error(err)
			}
		})
		for _, n := range []int{100, 101} {
			st := view(p).status
			st.InFlight = nil
			for i := range n {
				st.InFlight = append(st.InFlight, v1alpha1.InFlightEviction{
					Namespace: "team-a", Pod: fmt.Sprint(i), PodUID: "u", OwnerKind: "ReplicaSet", OwnerName: "o", OwnerUID: "u", Time: metav1.Now(),
				})
			}
			err := k8s.Status().Update(ctx, p)
			switch {
			case n == 100 && err != nil:
				t.Fatalf("%T with %d records: %v", p, n, err)
			case n == 101 && (!apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "status.inFlight")):
				t.Fatalf("%T with %d records: got %v, want Invalid mentioning status.inFlight", p, n, err)
			}
		}
	}
}

// The admission policies act on the status of a patch, so only the operator's ServiceAccount may write it, whatever RBAC on patches the writer holds.
func TestStatusOnlyByOperator(t *testing.T) {
	objs, err := manifests("operator.yaml")
	if err != nil {
		t.Fatal(err)
	}
	mine := map[string]string{"repoint-test": "status-only-by-operator"}
	var access []client.Object
	for _, obj := range objs {
		switch o := obj.(type) {
		case *rbacv1.ClusterRole, *rbacv1.ClusterRoleBinding, *admv1.ValidatingAdmissionPolicy:
			access = append(access, o)
		case *admv1.ValidatingAdmissionPolicyBinding:
			if o.Spec.MatchResources != nil {
				t.Fatalf("deploy/operator.yaml: the binding %s must match every patch, it has %+v", o.Name, o.Spec.MatchResources)
			}
			// Only this test's patches: the other tests write status as admin, also while a deleted binding lingers.
			o.Spec.MatchResources = &admv1.MatchResources{ObjectSelector: &metav1.LabelSelector{MatchLabels: mine}}
			access = append(access, o)
		}
	}
	if len(access) != 4 {
		t.Fatalf("deploy/operator.yaml has %d of the ClusterRole, the ClusterRoleBinding, the policy and its binding, want 4", len(access))
	}
	patches := bothKinds("status-only", v1alpha1.ImagePatchSpec{Source: src("status-only"), Target: dst("status-only")})
	for _, p := range patches {
		p.SetLabels(mine)
	}
	// A tenant's ServiceAccount with the operator's name and, in its own namespace, the operator's RBAC.
	tenantRBAC := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "status-only", Namespace: "team-a"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "repoint"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "repoint", Namespace: "team-a"}},
	}
	for _, obj := range slices.Concat(access, patches, []client.Object{tenantRBAC}) {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Error(err)
			}
		})
	}

	const refusal = "only the repoint operator writes the status of a patch"
	for _, p := range patches {
		// Polled, because the API server loads the policy from an informer; the refusal shows that it is live.
		deadline := time.Now().Add(30 * time.Second)
		for i := 0; ; i++ {
			if err := k8s.Get(ctx, client.ObjectKeyFromObject(p), p); err != nil {
				t.Fatal(err)
			}
			before := *view(p).status.DeepCopy()
			view(p).status.LastNamespace = fmt.Sprint("admin-", i)
			err := k8s.Status().Update(ctx, p)
			if err != nil && strings.Contains(err.Error(), refusal) {
				if err := k8s.Get(ctx, client.ObjectKeyFromObject(p), p); err != nil {
					t.Fatal(err)
				}
				if st := *view(p).status; !reflect.DeepEqual(st, before) {
					t.Errorf("%T status %+v after the refused write, want %+v", p, st, before)
				}
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if time.Now().After(deadline) {
				t.Fatalf("%T: the admin's status writes were never refused", p)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	op := rest.CopyConfig(cfg)
	op.Impersonate = rest.ImpersonationConfig{
		UserName: "system:serviceaccount:repoint-system:repoint",
		Groups:   []string{"system:serviceaccounts", "system:serviceaccounts:repoint-system", "system:authenticated"},
	}
	operator, err := client.New(op, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range patches {
		deadline := time.Now().Add(30 * time.Second)
		for {
			view(p).status.LastNamespace = "operator"
			err := operator.Status().Update(ctx, p)
			if err == nil {
				break
			}
			// Forbidden while the authorizer's informer has not seen the ClusterRoleBinding yet.
			if !apierrors.IsForbidden(err) || time.Now().After(deadline) {
				t.Fatalf("%T: the operator's status write: %v", p, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	tc := rest.CopyConfig(cfg)
	tc.Impersonate = rest.ImpersonationConfig{
		UserName: "system:serviceaccount:team-a:repoint",
		Groups:   []string{"system:serviceaccounts", "system:serviceaccounts:team-a", "system:authenticated"},
	}
	tenant, err := client.New(tc, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	p := patches[1] // the ImagePatch team-a/status-only
	deadline := time.Now().Add(30 * time.Second)
	for {
		view(p).status.LastNamespace = "tenant"
		err := tenant.Status().Update(ctx, p)
		if err != nil && strings.Contains(err.Error(), refusal) {
			break
		}
		// Forbidden while the authorizer's informer has not seen the RoleBinding yet.
		if !apierrors.IsForbidden(err) || time.Now().After(deadline) {
			t.Fatalf("the tenant's status write: got %v, want %q", err, refusal)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestDefaults(t *testing.T) {
	for _, p := range bothKinds("defaults", v1alpha1.ImagePatchSpec{Source: src("defaults"), Target: dst("defaults")}) {
		if err := k8s.Create(ctx, p, client.DryRunAll); err != nil {
			t.Fatal(err)
		}
		if r := view(p).spec.Rollout; r.MaxConcurrent != 1 || r.ReadyTimeout.Duration != 5*time.Minute {
			t.Errorf("%T rollout %+v, want maxConcurrent 1 and readyTimeout 5m", p, r)
		}
	}
}

// Case 9; case 6 and case 8 check the same lists against the API server.
func TestExcludedNamespacesAgree(t *testing.T) {
	objs, err := manifests("policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	bindings := 0
	for _, obj := range objs {
		if b, ok := obj.(*admv1.MutatingAdmissionPolicyBinding); ok {
			bindings++
			var excluded []string
			for _, e := range b.Spec.MatchResources.NamespaceSelector.MatchExpressions {
				if e.Key == "kubernetes.io/metadata.name" && e.Operator == metav1.LabelSelectorOpNotIn {
					excluded = e.Values
				}
			}
			if !slices.Equal(excluded, ExcludedNamespaces) {
				t.Errorf("binding %s excludes %v, Go excludes %v", b.Name, excluded, ExcludedNamespaces)
			}
		}
	}
	if bindings != 2 {
		t.Errorf("%d bindings, want 2", bindings)
	}

	data, err := os.ReadFile("../../deploy/crd.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd *apiextv1.CustomResourceDefinition
	for _, doc := range strings.Split(string(data), "\n---\n") {
		c := &apiextv1.CustomResourceDefinition{}
		if err := yaml.Unmarshal([]byte(doc), c); err != nil {
			t.Fatal(err)
		}
		if c.Name == "clusterimagepatches.repoint.rickli.dev" {
			crd = c
		}
	}
	if crd == nil {
		t.Fatal("deploy/crd.yaml has no ClusterImagePatch CRD")
	}
	rule := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["namespaces"].Items.Schema.XValidations[0].Rule
	if want := fmt.Sprintf("!(self in ['%s'])", strings.Join(ExcludedNamespaces, "', '")); rule != want {
		t.Errorf("CRD rule %q, want %q", rule, want)
	}
}
