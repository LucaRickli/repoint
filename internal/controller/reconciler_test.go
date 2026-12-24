package controller

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

// rig is a Reconciler whose clock the test moves; Reader is the live client, so the tests see no cache lag.
type rig struct {
	r   *Reconciler
	off time.Duration
}

func newRig() *rig {
	g := &rig{}
	g.r = &Reconciler{Client: k8s, Reader: k8s, Recorder: events.NewFakeRecorder(1000), Now: func() time.Time { return time.Now().Add(g.off) }}
	return g
}

// reconcile runs one reconcile. The rig's clock runs ahead of the API server's whenever off > 0.
func (g *rig) reconcile(t *testing.T, ns, name string) {
	t.Helper()
	if _, err := g.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}}); err != nil {
		t.Fatal(err)
	}
}

// step runs one reconcile of the ClusterImagePatch name.
func (g *rig) step(t *testing.T, name string) *v1alpha1.ClusterImagePatch {
	t.Helper()
	g.reconcile(t, "", name)
	return getPatch(t, name)
}

// stepNS runs one reconcile of the ImagePatch ns/name.
func (g *rig) stepNS(t *testing.T, ns, name string) *v1alpha1.ImagePatch {
	t.Helper()
	g.reconcile(t, ns, name)
	return getNSPatch(t, ns, name)
}

// activate runs the first reconcile and waits until admission sees the patch as active.
func (g *rig) activate(t *testing.T, name string) *v1alpha1.ClusterImagePatch {
	t.Helper()
	p := g.step(t, name)
	settle(t)
	return p
}

func (g *rig) activateNS(t *testing.T, ns, name string) *v1alpha1.ImagePatch {
	t.Helper()
	p := g.stepNS(t, ns, name)
	settle(t)
	return p
}

func getPatch(t *testing.T, name string) *v1alpha1.ClusterImagePatch {
	t.Helper()
	p := &v1alpha1.ClusterImagePatch{}
	if err := k8s.Get(ctx, client.ObjectKey{Name: name}, p); err != nil {
		t.Fatal(err)
	}
	return p
}

func getNSPatch(t *testing.T, ns, name string) *v1alpha1.ImagePatch {
	t.Helper()
	p := &v1alpha1.ImagePatch{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, p); err != nil {
		t.Fatal(err)
	}
	return p
}

func getPod(t *testing.T, ns, name string) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

func newNS(t *testing.T, name string) string {
	t.Helper()
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatal(err)
	}
	return name
}

// own is a controller ownerReference; the owner object need not exist unless the test reads it.
func own(kind, name string) *metav1.OwnerReference {
	apiVersion := "apps/v1"
	switch kind {
	case "ReplicationController", "ConfigMap":
		apiVersion = "v1"
	case "Job":
		apiVersion = "batch/v1"
	}
	return &metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name, UID: types.UID(kind + "-" + name), Controller: ptr.To(true)}
}

// ownerOf is the ownerReference of an object the test created.
func ownerOf(kind string, obj client.Object) *metav1.OwnerReference {
	o := own(kind, obj.GetName())
	o.UID = obj.GetUID()
	return o
}

// mkPod is a Pod with a node, so that eviction leaves it Terminating; an empty name means generated.
func mkPod(ns, name string, owner *metav1.OwnerReference, labels map[string]string, image string) *corev1.Pod {
	pod := newPod(ns, labels, nil, image)
	pod.Spec.NodeName = "node-1"
	if name != "" {
		pod.Name, pod.GenerateName = name, ""
	}
	if owner != nil {
		pod.OwnerReferences = []metav1.OwnerReference{*owner}
	}
	return pod
}

// kubelet writes the status a kubelet would: scheduled now, containers ready or not, optionally waiting.
func kubelet(t *testing.T, pod *corev1.Pod, ready bool, waiting string) *corev1.Pod {
	t.Helper()
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
		t.Fatal(err)
	}
	readyStatus := corev1.ConditionFalse
	if ready {
		readyStatus = corev1.ConditionTrue
	}
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
		{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
		{Type: corev1.PodReady, Status: readyStatus, LastTransitionTime: metav1.Now()},
	}}
	for _, c := range pod.Spec.Containers {
		cs := corev1.ContainerStatus{Name: c.Name, Image: c.Image, ImageID: "x", Ready: ready}
		if waiting != "" {
			cs.State.Waiting = &corev1.ContainerStateWaiting{Reason: waiting}
		}
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, cs)
	}
	if err := k8s.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

// running creates a Ready Pod; the patch is not active yet, so admission leaves it alone.
func running(t *testing.T, ns, name string, owner *metav1.OwnerReference, labels map[string]string, image string) *corev1.Pod {
	t.Helper()
	pod := mkPod(ns, name, owner, labels, image)
	if err := k8s.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	return kubelet(t, pod, true, "")
}

// replacement plays the owner: it creates a Pod that goes through the real policy and must come out on target.
func replacement(t *testing.T, ns string, owner *metav1.OwnerReference, source, target string) *corev1.Pod {
	t.Helper()
	return admitUntil(t, mkPod(ns, "", owner, nil, source), target)
}

// sneak creates pod on another image and switches it to image in place: admission sees only the CREATE.
func sneak(t *testing.T, pod *corev1.Pod, image string) *corev1.Pod {
	t.Helper()
	pod.Spec.Containers[0].Image = "example.com/other:1"
	if err := k8s.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.Spec.Containers[0].Image = image
	if err := k8s.Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

// unswapped creates pod without labels, so that a patch scoped by podLabels leaves it on the source, then adds the
// labels; unlike an image edited in place, that keeps the Pod at generation 1.
func unswapped(t *testing.T, pod *corev1.Pod, labels map[string]string) *corev1.Pod {
	t.Helper()
	pod.Labels = nil
	if err := k8s.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.Labels = labels
	if err := k8s.Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

// gone finishes a terminating Pod, as the kubelet would.
func gone(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	if err := k8s.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
}

func terminating(t *testing.T, ns, name string) bool {
	t.Helper()
	return getPod(t, ns, name).DeletionTimestamp != nil
}

func inFlight(p client.Object) []string {
	var out []string
	for _, rec := range view(p).status.InFlight {
		out = append(out, rec.Namespace+"/"+rec.Pod)
	}
	slices.Sort(out)
	return out
}

func wantInFlight(t *testing.T, p client.Object, want ...string) {
	t.Helper()
	slices.Sort(want)
	if got := inFlight(p); !slices.Equal(got, want) {
		t.Fatalf("inFlight %v, want %v", got, want)
	}
}

func failedNames(p client.Object) []string {
	var out []string
	for _, f := range view(p).status.FailedNamespaces {
		out = append(out, f.Name)
	}
	return out
}

func wantFailed(t *testing.T, p client.Object, want ...string) {
	t.Helper()
	if got := failedNames(p); !slices.Equal(got, want) {
		t.Fatalf("failedNamespaces %v, want %v", got, want)
	}
}

func active(t *testing.T, p client.Object, status metav1.ConditionStatus, reason string) *metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(view(p).status.Conditions, "Active")
	if c == nil || c.Status != status || c.Reason != reason || c.ObservedGeneration != p.GetGeneration() {
		t.Fatalf("Active condition %+v, want %s/%s at generation %d", c, status, reason, p.GetGeneration())
	}
	return c
}

func rolloutSpec(maxConcurrent int32) v1alpha1.ImagePatchSpec {
	return v1alpha1.ImagePatchSpec{Rollout: v1alpha1.Rollout{MaxConcurrent: maxConcurrent, ReadyTimeout: metav1.Duration{Duration: 5 * time.Minute}}}
}

// Case 1.
func TestActivation(t *testing.T) {
	g := newRig()
	newPatch(t, "act", rolloutSpec(1))
	p := g.step(t, "act")
	first := active(t, p, metav1.ConditionTrue, "Activated").LastTransitionTime

	p.Status.FailedNamespaces = []v1alpha1.FailedNamespace{{Name: "team-b", Pod: "x", Reason: "test", Time: metav1.Now()}}
	if err := k8s.Status().Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	g.off = time.Minute
	p = g.step(t, "act")
	wantFailed(t, p, "team-b") // same generation: kept
	if c := active(t, p, metav1.ConditionTrue, "Activated"); c.LastTransitionTime != first {
		t.Errorf("activation time moved to %v without a spec edit", c.LastTransitionTime)
	}

	p.Spec.Rollout.MaxConcurrent = 2
	if err := k8s.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	p = g.step(t, "act")
	if p.Generation != 2 {
		t.Fatalf("generation %d, want 2", p.Generation)
	}
	c := active(t, p, metav1.ConditionTrue, "Activated")
	wantFailed(t, p)
	if c.LastTransitionTime.Sub(first.Time) < 30*time.Second {
		t.Errorf("activation time %v did not restart (was %v)", c.LastTransitionTime, first)
	}
}

// Case 2.
func TestConflicts(t *testing.T) {
	g := newRig()
	mk := func(name, source, target string) {
		p := &v1alpha1.ClusterImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ClusterImagePatchSpec{ImagePatchSpec: v1alpha1.ImagePatchSpec{Source: source, Target: target}}}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	// Names sort in creation order, so (creationTimestamp, name) agrees however the seconds fall.
	mk("conf-1", src("conf"), dst("conf-1"))
	mk("conf-2", src("conf"), dst("conf-2"))   // same source as conf-1
	mk("conf-3", dst("conf-1"), dst("conf-3")) // source is conf-1's target
	mk("conf-4", src("conf-4"), dst("conf-4")) // no conflict
	mk("conf-6", dst("conf-7"), dst("conf-6")) // target of the later conf-7 is its source
	mk("conf-7", src("conf-7"), dst("conf-7"))

	active(t, g.step(t, "conf-1"), metav1.ConditionTrue, "Activated")
	active(t, g.step(t, "conf-2"), metav1.ConditionFalse, "Conflict")
	active(t, g.step(t, "conf-3"), metav1.ConditionFalse, "Conflict")
	active(t, g.step(t, "conf-4"), metav1.ConditionTrue, "Activated")
	active(t, g.step(t, "conf-6"), metav1.ConditionTrue, "Activated")
	active(t, g.step(t, "conf-7"), metav1.ConditionFalse, "Conflict")

	// Deleting the earlier patch activates the later one; conf-3 only conflicted with conf-1.
	if err := k8s.Delete(ctx, getPatch(t, "conf-1")); err != nil {
		t.Fatal(err)
	}
	active(t, g.step(t, "conf-2"), metav1.ConditionTrue, "Activated")
	active(t, g.step(t, "conf-3"), metav1.ConditionTrue, "Activated")
}

// A tag source also matches its pinned form, in both directions and against targets.
func TestConflictsPinned(t *testing.T) {
	g := newRig()
	mk := func(name, source, target string) {
		p := &v1alpha1.ClusterImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ClusterImagePatchSpec{ImagePatchSpec: v1alpha1.ImagePatchSpec{Source: source, Target: target}}}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	pin := "@sha256:" + strings.Repeat("1", 64)
	// Names sort in creation order, as in TestConflicts.
	mk("pin-1", "example.com/pin-a:1", dst("pin-1"))
	mk("pin-2", "example.com/pin-a:1"+pin, dst("pin-2")) // pin-1's source pinned
	mk("pin-3", "example.com/pin-b:1"+pin, dst("pin-3"))
	mk("pin-4", "example.com/pin-b:1", dst("pin-4")) // pin-3's source with the digest dropped
	mk("pin-5", "example.com/pin-c:1", dst("pin-5"))
	mk("pin-6", src("pin-6"), "example.com/pin-c:1"+pin) // targets pin-5's source pinned
	mk("pin-7", src("pin-7"), "example.com/pin-d:1"+pin)
	mk("pin-8", "example.com/pin-d:1", dst("pin-8")) // its source pinned is pin-7's target

	for _, name := range []string{"pin-1", "pin-3", "pin-5", "pin-7"} {
		active(t, g.step(t, name), metav1.ConditionTrue, "Activated")
	}
	for _, name := range []string{"pin-2", "pin-4", "pin-6", "pin-8"} {
		active(t, g.step(t, name), metav1.ConditionFalse, "Conflict")
	}
}

// Every ClusterImagePatch comes before every ImagePatch, and patches whose namespaces do not meet never conflict.
func TestConflictsAcrossKinds(t *testing.T) {
	g := newRig()
	a, b := newNS(t, "kinds-a"), newNS(t, "kinds-b")
	cluster := func(name, source, target string, namespaces ...string) {
		p := &v1alpha1.ClusterImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ClusterImagePatchSpec{
			ImagePatchSpec: v1alpha1.ImagePatchSpec{Source: source, Target: target}, Namespaces: namespaces,
		}}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	namespaced := func(ns, name, source, target string) {
		p := &v1alpha1.ImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Spec: v1alpha1.ImagePatchSpec{Source: source, Target: target}}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	conflict := func(p client.Object, with string) {
		t.Helper()
		if c := active(t, p, metav1.ConditionFalse, "Conflict"); c.Message != "conflicts with "+with {
			t.Errorf("%s: message %q, want it to name %s", p.GetName(), c.Message, with)
		}
	}
	namespaced(a, "kinds-old", src("kinds-1"), dst("kinds-old"))
	time.Sleep(time.Second) // so that the ImagePatch is older to the second
	cluster("kinds-1", src("kinds-1"), dst("kinds-1"), a)
	namespaced(a, "kinds-2", src("kinds-2"), dst("kinds-2a"))
	namespaced(b, "kinds-2", src("kinds-2"), dst("kinds-2b")) // same source, another namespace
	// Names sort in creation order, as in TestConflicts.
	namespaced(a, "kinds-3", src("kinds-3"), dst("kinds-3"))
	namespaced(a, "kinds-4", src("kinds-3"), dst("kinds-4")) // same source, same namespace
	cluster("kinds-5a", src("kinds-5"), dst("kinds-5a"), a)
	cluster("kinds-5b", src("kinds-5"), dst("kinds-5b"), b) // same source, other namespaces
	cluster("kinds-6", src("kinds-6"), dst("kinds-6"))
	namespaced(b, "kinds-6", dst("kinds-6"), dst("kinds-6b")) // its source is the ClusterImagePatch's target
	cluster("kinds-7", src("kinds-7"), dst("kinds-7"), b)
	namespaced(a, "kinds-7", src("kinds-7"), dst("kinds-7a")) // same source outside the ClusterImagePatch's namespaces

	conflict(g.stepNS(t, a, "kinds-old"), "ClusterImagePatch kinds-1")
	active(t, g.step(t, "kinds-1"), metav1.ConditionTrue, "Activated")
	active(t, g.stepNS(t, a, "kinds-2"), metav1.ConditionTrue, "Activated")
	active(t, g.stepNS(t, b, "kinds-2"), metav1.ConditionTrue, "Activated")
	active(t, g.stepNS(t, a, "kinds-3"), metav1.ConditionTrue, "Activated")
	conflict(g.stepNS(t, a, "kinds-4"), "ImagePatch kinds-a/kinds-3")
	active(t, g.step(t, "kinds-5a"), metav1.ConditionTrue, "Activated")
	active(t, g.step(t, "kinds-5b"), metav1.ConditionTrue, "Activated")
	active(t, g.step(t, "kinds-6"), metav1.ConditionTrue, "Activated")
	conflict(g.stepNS(t, b, "kinds-6"), "ClusterImagePatch kinds-6")
	active(t, g.step(t, "kinds-7"), metav1.ConditionTrue, "Activated")
	active(t, g.stepNS(t, a, "kinds-7"), metav1.ConditionTrue, "Activated")
}

// serialReader holds every reconcile in its first List for a moment, so that a reconcile running beside it shows.
type serialReader struct {
	client.Reader
	t       *testing.T
	running atomic.Int32
}

func (c *serialReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*v1alpha1.ClusterImagePatchList); ok {
		if c.running.Add(1) > 1 {
			c.t.Error("two reconciles at once")
		}
		time.Sleep(500 * time.Millisecond)
		c.running.Add(-1)
	}
	return c.Reader.List(ctx, list, opts...)
}

// The manager serves both kinds through one controller, whose one worker keeps reconciles from overlapping.
func TestOneController(t *testing.T) {
	mine := map[string]string{"repoint-test": "one-controller"}
	only := cache.ByObject{Label: labels.SelectorFromSet(mine)} // the other tests' patches are not this manager's
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{ByObject: map[client.Object]cache.ByObject{&v1alpha1.ClusterImagePatch{}: only, &v1alpha1.ImagePatch{}: only}},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := &Reconciler{Client: mgr.GetClient(), Reader: &serialReader{Reader: k8s, t: t}, Recorder: events.NewFakeRecorder(1000), Now: time.Now}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	patches := []client.Object{
		&v1alpha1.ClusterImagePatch{ObjectMeta: metav1.ObjectMeta{Name: "one", Labels: mine}, Spec: v1alpha1.ClusterImagePatchSpec{
			ImagePatchSpec: v1alpha1.ImagePatchSpec{Source: src("one"), Target: dst("one")},
		}},
		&v1alpha1.ImagePatch{ObjectMeta: metav1.ObjectMeta{Name: "one", Namespace: "team-a", Labels: mine}, Spec: v1alpha1.ImagePatchSpec{Source: src("one-ns"), Target: dst("one")}},
	}
	for _, p := range patches {
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	// A status time that Go cannot parse, which a typed cache of ImagePatches would never get past.
	junk := &unstructured.Unstructured{}
	junk.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("ImagePatch"))
	junk.SetNamespace("team-b")
	junk.SetName("one-junk")
	junk.SetLabels(mine)
	junk.Object["spec"] = map[string]any{"source": src("one-junk"), "target": dst("one-junk")}
	if err := k8s.Create(ctx, junk); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := k8s.Delete(ctx, junk); err != nil {
			t.Error(err)
		}
	}()
	junk.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True", "reason": "Activated", "message": "", "lastTransitionTime": "2020-01-01T00:00:00ZTx"}}}
	if err := k8s.Status().Update(ctx, junk); err != nil {
		t.Fatal(err)
	}
	mctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(mctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for _, p := range patches {
		deadline := time.Now().Add(30 * time.Second)
		for !meta.IsStatusConditionTrue(view(p).status.Conditions, "Active") {
			if time.Now().After(deadline) {
				t.Fatalf("%T %s was never reconciled", p, p.GetName())
			}
			time.Sleep(100 * time.Millisecond)
			if err := k8s.Get(ctx, client.ObjectKeyFromObject(p), p); err != nil {
				t.Fatal(err)
			}
		}
	}
}
