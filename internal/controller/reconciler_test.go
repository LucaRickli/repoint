package controller

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

// step runs one reconcile. The rig's clock runs ahead of the API server's whenever off > 0.
func (g *rig) step(t *testing.T, name string) *v1alpha1.ImagePatch {
	t.Helper()
	if _, err := g.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}); err != nil {
		t.Fatal(err)
	}
	return getPatch(t, name)
}

// activate runs the first reconcile and waits until admission sees the patch as active.
func (g *rig) activate(t *testing.T, name string) *v1alpha1.ImagePatch {
	t.Helper()
	p := g.step(t, name)
	settle(t)
	return p
}

func getPatch(t *testing.T, name string) *v1alpha1.ImagePatch {
	t.Helper()
	p := &v1alpha1.ImagePatch{}
	if err := k8s.Get(ctx, client.ObjectKey{Name: name}, p); err != nil {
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

func inFlight(p *v1alpha1.ImagePatch) []string {
	var out []string
	for _, rec := range p.Status.InFlight {
		out = append(out, rec.Namespace+"/"+rec.Pod)
	}
	slices.Sort(out)
	return out
}

func wantInFlight(t *testing.T, p *v1alpha1.ImagePatch, want ...string) {
	t.Helper()
	slices.Sort(want)
	if got := inFlight(p); !slices.Equal(got, want) {
		t.Fatalf("inFlight %v, want %v", got, want)
	}
}

func failedNames(p *v1alpha1.ImagePatch) []string {
	var out []string
	for _, f := range p.Status.FailedNamespaces {
		out = append(out, f.Name)
	}
	return out
}

func wantFailed(t *testing.T, p *v1alpha1.ImagePatch, want ...string) {
	t.Helper()
	if got := failedNames(p); !slices.Equal(got, want) {
		t.Fatalf("failedNamespaces %v, want %v", got, want)
	}
}

func active(t *testing.T, p *v1alpha1.ImagePatch, status metav1.ConditionStatus, reason string) *metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(p.Status.Conditions, "Active")
	if c == nil || c.Status != status || c.Reason != reason || c.ObservedGeneration != p.Generation {
		t.Fatalf("Active condition %+v, want %s/%s at generation %d", c, status, reason, p.Generation)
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
		p := &v1alpha1.ImagePatch{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ImagePatchSpec{Source: source, Target: target}}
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

// trusting stubs Verify: a signer whose key (or keyless subject) starts with "good" verifies any target; each call records that string.
func (g *rig) trusting() *[]string {
	calls := []string{}
	g.r.Verify = func(_ context.Context, _ string, s v1alpha1.TrustedSignerSpec) error {
		id := s.Key
		if s.Keyless != nil {
			id = s.Keyless.Subject
		}
		calls = append(calls, id)
		if strings.HasPrefix(id, "good") {
			return nil
		}
		return errors.New("no signature\nby " + id)
	}
	return &calls
}

func wantCalls(t *testing.T, calls *[]string, want ...string) {
	t.Helper()
	if !slices.Equal(*calls, want) {
		t.Fatalf("verified with %q, want %q", *calls, want)
	}
	*calls = (*calls)[:0]
}

// newSigner creates a key signer; the stub decides by key alone, so it need not be PEM.
func newSigner(t *testing.T, name, key string) *v1alpha1.TrustedSigner {
	t.Helper()
	return createSigner(t, &v1alpha1.TrustedSigner{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.TrustedSignerSpec{Key: key}})
}

// createSigner creates s and removes it, finalizers included, when the test ends: signers are cluster-wide, and one left
// behind would make every later test verify.
func createSigner(t *testing.T, s *v1alpha1.TrustedSigner) *v1alpha1.TrustedSigner {
	t.Helper()
	if err := k8s.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cur := &v1alpha1.TrustedSigner{}
		if err := k8s.Get(ctx, client.ObjectKey{Name: s.Name}, cur); err != nil {
			if !apierrors.IsNotFound(err) {
				t.Error(err)
			}
			return
		}
		if len(cur.Finalizers) > 0 {
			cur.Finalizers = nil
			if err := k8s.Update(ctx, cur); err != nil {
				t.Error(err)
			}
		}
		if err := client.IgnoreNotFound(k8s.Delete(ctx, cur)); err != nil {
			t.Error(err)
		}
	})
	return s
}

func wantSignedBy(t *testing.T, p *v1alpha1.ImagePatch, s *v1alpha1.TrustedSigner) {
	t.Helper()
	var want *v1alpha1.SignedBy
	if s != nil {
		want = &v1alpha1.SignedBy{Target: p.Spec.Target, Name: s.Name, UID: s.UID, Generation: s.Generation}
	}
	if got := p.Status.SignedBy; !reflect.DeepEqual(got, want) {
		t.Fatalf("signedBy %+v, want %+v", got, want)
	}
}

// Verification happens with a TrustedSigner only, and again only when the target or the vouching signer changes.
func TestTrust(t *testing.T) {
	g := newRig()
	calls := g.trusting()
	newPatch(t, "trust", rolloutSpec(1))
	p := g.step(t, "trust")
	active(t, p, metav1.ConditionTrue, "Activated")
	wantCalls(t, calls)

	a := newSigner(t, "trust-a", "bad")
	b := newSigner(t, "trust-b", "good")
	p = g.step(t, "trust")
	wantCalls(t, calls, "bad", "good")
	active(t, p, metav1.ConditionTrue, "Activated")
	wantSignedBy(t, p, b)
	g.step(t, "trust")
	wantCalls(t, calls)

	// Recreated under the same name, at the same generation.
	if err := k8s.Delete(ctx, b); err != nil {
		t.Fatal(err)
	}
	b = newSigner(t, "trust-b", "good-2")
	p = g.step(t, "trust")
	wantCalls(t, calls, "bad", "good-2")
	wantSignedBy(t, p, b)

	// Edited.
	b.Spec.Key = "good-3"
	if err := k8s.Update(ctx, b); err != nil {
		t.Fatal(err)
	}
	p = g.step(t, "trust")
	wantCalls(t, calls, "bad", "good-3")
	wantSignedBy(t, p, b)

	// A new target.
	p.Spec.Target = dst("trust-2")
	if err := k8s.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	p = g.step(t, "trust")
	wantCalls(t, calls, "bad", "good-3")
	active(t, p, metav1.ConditionTrue, "Activated")
	wantSignedBy(t, p, b)

	// Deleted.
	if err := k8s.Delete(ctx, b); err != nil {
		t.Fatal(err)
	}
	p = g.step(t, "trust")
	wantCalls(t, calls, "bad")
	active(t, p, metav1.ConditionFalse, "Untrusted")
	wantSignedBy(t, p, nil)

	// All deleted while one vouches: verification is off.
	c := newSigner(t, "trust-c", "good-c")
	g.off = 61 * time.Second
	wantSignedBy(t, g.step(t, "trust"), c)
	wantCalls(t, calls, "bad", "good-c")
	for _, s := range []*v1alpha1.TrustedSigner{a, c} {
		if err := k8s.Delete(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	p = g.step(t, "trust")
	wantCalls(t, calls)
	active(t, p, metav1.ConditionTrue, "Activated")
	wantSignedBy(t, p, nil)
}

// An untrusted patch is not swapped and not rolled, and gives up its evictions in flight.
func TestUntrusted(t *testing.T) {
	g := newRig()
	g.trusting()
	ns := newNS(t, "untrusted")
	running(t, ns, "a", own("ReplicaSet", "untrusted-a"), nil, src("untrusted"))
	running(t, ns, "b", own("ReplicaSet", "untrusted-b"), nil, src("untrusted"))
	newPatch(t, "untrusted", rolloutSpec(1))
	g.step(t, "untrusted")
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "untrusted"), ns+"/a")

	newSigner(t, "untrusted", "bad "+strings.Repeat("x", 2000))
	p := g.step(t, "untrusted")
	c := active(t, p, metav1.ConditionFalse, "Untrusted")
	if !strings.HasPrefix(c.Message, "untrusted: no signature by bad xxx") || strings.Contains(c.Message, "\n") || len(c.Message) > 1000 {
		t.Errorf("message %q, want one line of at most 1000 bytes", c.Message)
	}
	wantInFlight(t, p)
	if meta.FindStatusCondition(p.Status.Conditions, "Swapping") != nil {
		t.Errorf("conditions %+v, want no Swapping", p.Status.Conditions)
	}
	if e := g.events(); !strings.Contains(e, "Untrusted") {
		t.Errorf("events %q lack Untrusted", e)
	}

	g.off += 2 * time.Minute
	g.step(t, "untrusted")
	if terminating(t, ns, "b") {
		t.Fatal("evicted while untrusted")
	}
	settle(t)
	if got := admit(t, mkPod(ns, "", own("ReplicaSet", "untrusted-new"), nil, src("untrusted"))); images(got)[0] != src("untrusted") {
		t.Errorf("new Pod swapped to %v while untrusted", images(got))
	}
}

// A failed verification is retried after a minute, at once for a new generation, and never keeps a patch active.
func TestUntrustedRetry(t *testing.T) {
	g := newRig()
	calls := g.trusting()
	s := newSigner(t, "retry", "bad")
	newPatch(t, "retry", rolloutSpec(1))
	active(t, g.step(t, "retry"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls, "bad")
	g.off = 50 * time.Second
	active(t, g.step(t, "retry"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls)
	g.off = 61 * time.Second
	active(t, g.step(t, "retry"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls, "bad")

	p := getPatch(t, "retry")
	p.Spec.Rollout.MaxConcurrent = 2
	if err := k8s.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	active(t, g.step(t, "retry"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls, "bad")

	// Without a signer the patch is active, and one added within the minute is checked at once.
	if err := k8s.Delete(ctx, s); err != nil {
		t.Fatal(err)
	}
	active(t, g.step(t, "retry"), metav1.ConditionTrue, "Activated")
	newSigner(t, "retry", "bad")
	active(t, g.step(t, "retry"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls, "bad")
}

// A verified patch stays active and swapping through an edit that keeps its target, even while it could not be verified again.
func TestPauseDuringOutage(t *testing.T) {
	g := newRig()
	g.trusting()
	s := newSigner(t, "outage", "good")
	newPatch(t, "outage", rolloutSpec(1))
	wantSignedBy(t, g.step(t, "outage"), s)
	calls := 0
	g.r.Verify = func(context.Context, string, v1alpha1.TrustedSignerSpec) error {
		calls++
		return errors.New("registry unreachable")
	}
	p := getPatch(t, "outage")
	p.Spec.Paused = true
	if err := k8s.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	p = g.step(t, "outage")
	active(t, p, metav1.ConditionTrue, "Activated")
	wantSignedBy(t, p, s)
	if calls != 0 {
		t.Errorf("verified %d times with the target unchanged", calls)
	}
	settle(t)
	replacement(t, "team-a", own("ReplicaSet", "outage-new"), src("outage"), dst("outage"))
}

// A new target is verified at once, and the patch is off while that fails.
func TestNewTarget(t *testing.T) {
	g := newRig()
	g.trusting()
	s := newSigner(t, "retarget", "good")
	newPatch(t, "retarget", rolloutSpec(1))
	wantSignedBy(t, g.step(t, "retarget"), s)
	var targets []string
	g.r.Verify = func(_ context.Context, target string, _ v1alpha1.TrustedSignerSpec) error {
		targets = append(targets, target)
		return errors.New("no signature")
	}
	p := getPatch(t, "retarget")
	p.Spec.Target = dst("retarget-2")
	if err := k8s.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	p = g.step(t, "retarget")
	active(t, p, metav1.ConditionFalse, "Untrusted")
	wantSignedBy(t, p, nil)
	if !slices.Equal(targets, []string{dst("retarget-2")}) {
		t.Errorf("verified %q, want the new target once", targets)
	}
	settle(t)
	if got := admit(t, mkPod("team-a", "", own("ReplicaSet", "retarget-new"), nil, src("retarget"))); images(got)[0] != src("retarget") {
		t.Errorf("new Pod swapped to %v with an unverified target", images(got))
	}
}

// A target edit that lands in Conflict drops signedBy, which vouched for the old target only; going back checks it again.
func TestRetargetIntoConflict(t *testing.T) {
	g := newRig()
	calls := g.trusting()
	s := newSigner(t, "reconf", "good")
	older := &v1alpha1.ImagePatch{ObjectMeta: metav1.ObjectMeta{Name: "reconf-a"}, Spec: v1alpha1.ImagePatchSpec{Source: dst("reconf-2"), Target: dst("reconf-a")}}
	if err := k8s.Create(ctx, older); err != nil {
		t.Fatal(err)
	}
	newPatch(t, "reconf-b", rolloutSpec(1))
	wantSignedBy(t, g.step(t, "reconf-b"), s)
	wantCalls(t, calls, "good")
	retarget := func(target string) *v1alpha1.ImagePatch {
		p := getPatch(t, "reconf-b")
		p.Spec.Target = target
		if err := k8s.Update(ctx, p); err != nil {
			t.Fatal(err)
		}
		return g.step(t, "reconf-b")
	}
	p := retarget(dst("reconf-2")) // older's source
	active(t, p, metav1.ConditionFalse, "Conflict")
	wantSignedBy(t, p, nil)
	active(t, retarget(dst("reconf-b")), metav1.ConditionTrue, "Activated")
	wantCalls(t, calls, "good")
}

// A signer being deleted, held by a finalizer, no longer vouches, but still counts as a signer.
func TestTerminatingSigner(t *testing.T) {
	g := newRig()
	calls := g.trusting()
	a := newSigner(t, "term-a", "bad")
	b := createSigner(t, &v1alpha1.TrustedSigner{
		ObjectMeta: metav1.ObjectMeta{Name: "term-b", Finalizers: []string{"example.com/hold"}},
		Spec:       v1alpha1.TrustedSignerSpec{Key: "good"},
	})
	newPatch(t, "term", rolloutSpec(1))
	wantSignedBy(t, g.step(t, "term"), b)
	wantCalls(t, calls, "bad", "good")

	if err := k8s.Delete(ctx, b); err != nil {
		t.Fatal(err)
	}
	c := active(t, g.step(t, "term"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls, "bad")
	if !strings.Contains(c.Message, "term-b: being deleted") {
		t.Errorf("message %q lacks the signer being deleted", c.Message)
	}
	newPatch(t, "term-new", rolloutSpec(1))
	active(t, g.step(t, "term-new"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls, "bad")

	// The last signer, being deleted: verification stays on.
	if err := k8s.Delete(ctx, a); err != nil {
		t.Fatal(err)
	}
	g.off = 61 * time.Second
	active(t, g.step(t, "term"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls)
}

// Key signers go first, then keyless ones, each by name: a keyless signer may wait for the Sigstore root for the whole timeout.
func TestKeySignersFirst(t *testing.T) {
	g := newRig()
	calls := g.trusting()
	for _, name := range []string{"order-a", "order-c"} {
		createSigner(t, &v1alpha1.TrustedSigner{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.TrustedSignerSpec{
			Keyless: &v1alpha1.Keyless{Issuer: "https://issuer.example.com", Subject: "keyless-" + name},
		}})
	}
	newSigner(t, "order-b", "key-order-b")
	newSigner(t, "order-d", "key-order-d")
	newPatch(t, "order", rolloutSpec(1))
	active(t, g.step(t, "order"), metav1.ConditionFalse, "Untrusted")
	wantCalls(t, calls, "key-order-b", "key-order-d", "keyless-order-a", "keyless-order-c")
}

// The retry times of deleted patches are dropped.
func TestUntrustedAtPruned(t *testing.T) {
	g := newRig()
	g.trusting()
	newSigner(t, "prune", "bad")
	for _, name := range []string{"prune-1", "prune-2"} {
		newPatch(t, name, rolloutSpec(1))
		active(t, g.step(t, name), metav1.ConditionFalse, "Untrusted")
		if err := k8s.Delete(ctx, getPatch(t, name)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := g.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "prune-2"}}); err != nil {
		t.Fatal(err)
	}
	if n := len(g.r.untrustedAt); n != 0 {
		t.Errorf("%d retry times kept for deleted patches", n)
	}
}

// unsyncedSigners lists TrustedSigners like a cache that never syncs, as without list RBAC: it blocks until ctx ends.
type unsyncedSigners struct {
	client.Client
	t *testing.T
}

func (c unsyncedSigners) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*v1alpha1.TrustedSignerList); !ok {
		return c.Client.List(ctx, list, opts...)
	}
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > listTimeout {
		c.t.Error("TrustedSigners listed without a short deadline: the only worker would hang")
	}
	return context.DeadlineExceeded // where the wait would end
}

// A TrustedSigner read that does not complete fails the reconcile in bounded time: it never counts as no signer.
func TestSignerListError(t *testing.T) {
	g := newRig()
	g.r.Client = unsyncedSigners{k8s, t}
	newPatch(t, "listerr", rolloutSpec(1))
	if _, err := g.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "listerr"}}); err == nil {
		t.Fatal("reconciled without reading the TrustedSigners")
	}
	if c := meta.FindStatusCondition(getPatch(t, "listerr").Status.Conditions, "Active"); c != nil {
		t.Fatalf("Active condition %+v, want none", c)
	}
}
