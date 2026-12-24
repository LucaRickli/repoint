package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

// events drains what the recorder has seen.
func (g *rig) events() string {
	var out []string
	for {
		select {
		case e := <-g.r.Recorder.(*events.FakeRecorder).Events:
			out = append(out, e)
		default:
			return strings.Join(out, "\n")
		}
	}
}

// Case 3.
func TestSettleTime(t *testing.T) {
	g := newRig()
	ns := newNS(t, "settle")
	running(t, ns, "a", own("ReplicaSet", "settle-a"), nil, src("settle"))
	newPatch(t, "settle", rolloutSpec(1))
	g.step(t, "settle")
	g.off = 25 * time.Second
	wantInFlight(t, g.step(t, "settle"))
	if terminating(t, ns, "a") {
		t.Fatal("evicted before the patch had settled for 30s")
	}
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "settle"), ns+"/a")
}

// Cases 4 and 10 (the terminating half).
func TestHappyPath(t *testing.T) {
	g := newRig()
	ns := newNS(t, "happy")
	ownA, ownB := own("ReplicaSet", "happy-a"), own("ReplicaSet", "happy-b")
	running(t, ns, "a", ownA, nil, src("happy"))
	running(t, ns, "b", ownB, nil, src("happy"))
	newPatch(t, "happy", rolloutSpec(1))
	p := g.activate(t, "happy")
	if p.Status.Matching != 2 || p.Status.Patched != 0 {
		t.Fatalf("matching %d patched %d, want 2 and 0", p.Status.Matching, p.Status.Patched)
	}

	g.off = 31 * time.Second
	p = g.step(t, "happy")
	wantInFlight(t, p, ns+"/a")
	if rec := p.Status.InFlight[0]; rec.OwnerKind != "ReplicaSet" || rec.OwnerName != "happy-a" || rec.OwnerUID != ownA.UID || rec.PodUID == "" {
		t.Errorf("record %+v", rec)
	}
	if !terminating(t, ns, "a") || terminating(t, ns, "b") {
		t.Fatal("want only a evicted")
	}
	if e := g.events(); !strings.Contains(e, "Evicted") {
		t.Errorf("events %q lack Evicted", e)
	}

	// a still terminates: wait, and the slot stays taken.
	wantInFlight(t, g.step(t, "happy"), ns+"/a")
	if terminating(t, ns, "b") {
		t.Fatal("second eviction while one is in flight")
	}

	// a is gone and its replacement runs the target but is not Ready.
	gone(t, getPod(t, ns, "a"))
	ra := replacement(t, ns, ownA, src("happy"), dst("happy"))
	kubelet(t, ra, false, "")
	p = g.step(t, "happy")
	wantInFlight(t, p, ns+"/a")
	if terminating(t, ns, "b") || p.Status.Matching != 1 || p.Status.Patched != 1 {
		t.Fatalf("b terminating %v, matching %d patched %d, want false, 1, 1", terminating(t, ns, "b"), p.Status.Matching, p.Status.Patched)
	}

	// Ready: the record is dropped and b is next.
	kubelet(t, ra, true, "")
	wantInFlight(t, g.step(t, "happy"), ns+"/b")
	if !terminating(t, ns, "b") {
		t.Fatal("b not evicted")
	}
	gone(t, getPod(t, ns, "b"))
	kubelet(t, replacement(t, ns, ownB, src("happy"), dst("happy")), true, "")
	p = g.step(t, "happy")
	wantInFlight(t, p)
	if p.Status.Matching != 0 || p.Status.Patched != 2 {
		t.Fatalf("matching %d patched %d, want 0 and 2", p.Status.Matching, p.Status.Patched)
	}
}

// Case 5.
func TestMaxConcurrent(t *testing.T) {
	g := newRig()
	ns := newNS(t, "conc")
	ownA, ownB := own("ReplicaSet", "conc-a"), own("ReplicaSet", "conc-b")
	running(t, ns, "a1", ownA, nil, src("conc"))
	running(t, ns, "a2", ownA, nil, src("conc"))
	running(t, ns, "b1", ownB, nil, src("conc"))
	newPatch(t, "conc", rolloutSpec(2))
	g.step(t, "conc")
	time.Sleep(time.Second) // a2 must be older than a1's eviction to the second, or it passes for a1's replacement
	g.off = 31 * time.Second
	for range 2 {
		wantInFlight(t, g.step(t, "conc"), ns+"/a1", ns+"/b1")
	}
	if terminating(t, ns, "a2") {
		t.Fatal("two evictions for one owner")
	}
}

// Case 6.
func TestNeverEvicted(t *testing.T) {
	g := newRig()
	ns := newNS(t, "never")
	running(t, ns, "bare", nil, nil, src("never"))
	running(t, ns, "job", own("Job", "never-job"), nil, src("never"))
	running(t, ns, "cm", own("ConfigMap", "never-cm"), nil, src("never"))
	newPatch(t, "never", rolloutSpec(3))
	g.step(t, "never")
	g.off = 31 * time.Second
	p := g.step(t, "never")
	wantInFlight(t, p)
	if p.Status.Skipped != 3 || p.Status.Matching != 0 {
		t.Fatalf("skipped %d matching %d, want 3 and 0", p.Status.Skipped, p.Status.Matching)
	}
	for _, name := range []string{"bare", "job", "cm"} {
		if terminating(t, ns, name) {
			t.Errorf("%s was evicted", name)
		}
	}
}

// Case 7.
func TestStatefulSetAndDaemonSet(t *testing.T) {
	g := newRig()
	ns := newNS(t, "sts")
	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "x"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.com/x:1"}}},
	}
	sel := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns}, Spec: appsv1.StatefulSetSpec{Selector: sel, Template: tmpl, ServiceName: "web"}}
	ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: ns}, Spec: appsv1.DaemonSetSpec{
		Selector: sel, Template: tmpl, UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.OnDeleteDaemonSetStrategyType},
	}}
	moved := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "moved", Namespace: ns}, Spec: appsv1.DaemonSetSpec{Selector: sel, Template: tmpl}}
	for _, o := range []client.Object{sts, ds, moved} {
		if err := k8s.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	sts.Status.UpdateRevision = "rev2"
	if err := k8s.Status().Update(ctx, sts); err != nil {
		t.Fatal(err)
	}
	moved.Status.NumberMisscheduled = 1 // its Pods may sit on nodes it no longer targets
	if err := k8s.Status().Update(ctx, moved); err != nil {
		t.Fatal(err)
	}
	hash := func(h string) map[string]string { return map[string]string{"controller-revision-hash": h} }
	running(t, ns, "web-0", ownerOf("StatefulSet", sts), hash("rev1"), src("sts"))
	running(t, ns, "web-1", ownerOf("StatefulSet", sts), hash("rev2"), src("sts"))
	running(t, ns, "agent-x", ownerOf("DaemonSet", ds), hash("rev1"), src("sts"))
	running(t, ns, "moved-x", ownerOf("DaemonSet", moved), hash("rev1"), src("sts"))
	newPatch(t, "sts", rolloutSpec(4))
	g.step(t, "sts")
	g.off = 31 * time.Second
	p := g.step(t, "sts")
	wantInFlight(t, p, ns+"/web-1")
	if p.Status.Skipped != 3 || terminating(t, ns, "web-0") || terminating(t, ns, "agent-x") || terminating(t, ns, "moved-x") {
		t.Fatalf("skipped %d, want 3 with web-0, agent-x and moved-x untouched", p.Status.Skipped)
	}

	// The StatefulSet recreates web-1 under its name once the old Pod is gone; that is its replacement.
	wantInFlight(t, g.step(t, "sts"), ns+"/web-1")
	gone(t, getPod(t, ns, "web-1"))
	settle(t)
	kubelet(t, admitUntil(t, mkPod(ns, "web-1", ownerOf("StatefulSet", sts), hash("rev2"), src("sts")), dst("sts")), true, "")
	wantInFlight(t, g.step(t, "sts"))
}

// Case 8.
func TestPDBBlocked(t *testing.T) {
	g := newRig()
	ns := newNS(t, "pdb")
	running(t, ns, "a1", own("ReplicaSet", "pdb-a"), map[string]string{"app": "blocked"}, src("pdb"))
	running(t, ns, "b1", own("ReplicaSet", "pdb-b"), nil, src("pdb"))
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: "pdb", Namespace: ns}, Spec: policyv1.PodDisruptionBudgetSpec{
		MinAvailable: ptr.To(intstr.FromInt32(1)),
		Selector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "blocked"}},
	}}
	if err := k8s.Create(ctx, pdb); err != nil {
		t.Fatal(err)
	}
	pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, CurrentHealthy: 1, DesiredHealthy: 1, ExpectedPods: 1}
	if err := k8s.Status().Update(ctx, pdb); err != nil {
		t.Fatal(err)
	}
	newPatch(t, "pdb", rolloutSpec(1))
	g.step(t, "pdb")
	g.off = 31 * time.Second
	p := g.step(t, "pdb")
	wantInFlight(t, p, ns+"/b1")
	if terminating(t, ns, "a1") || p.Status.Blocked != 1 {
		t.Fatalf("a1 terminating %v blocked %d, want false and 1", terminating(t, ns, "a1"), p.Status.Blocked)
	}
}

// Case 9.
func TestRoundRobin(t *testing.T) {
	g := newRig()
	nss := []string{newNS(t, "rr-a"), newNS(t, "rr-b"), newNS(t, "rr-c")}
	for _, name := range []string{"rr1", "rr2"} {
		for _, ns := range nss {
			for _, i := range []string{"1", "2"} {
				running(t, ns, name+"-"+i, own("ReplicaSet", ns+name+i), nil, src(name))
			}
		}
	}
	newPatch(t, "rr1", rolloutSpec(2))
	p := newPatch(t, "rr2", rolloutSpec(1))
	p.Status.LastNamespace = "rr-a"
	if err := k8s.Status().Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	g.step(t, "rr1")
	g.step(t, "rr2")
	g.off = 31 * time.Second
	p = g.step(t, "rr1")
	wantInFlight(t, p, "rr-a/rr1-1", "rr-b/rr1-1") // one per namespace, not two in rr-a
	if p.Status.LastNamespace != "rr-b" {
		t.Errorf("lastNamespace %q, want rr-b", p.Status.LastNamespace)
	}
	p = g.step(t, "rr2")
	wantInFlight(t, p, "rr-b/rr2-1") // the pointer was at rr-a
	if p.Status.LastNamespace != "rr-b" {
		t.Errorf("lastNamespace %q, want rr-b", p.Status.LastNamespace)
	}
}

// Case 10.
func TestInFlightResolution(t *testing.T) {
	g := newRig()
	ns := newNS(t, "infl")
	alive := running(t, ns, "alive", own("ReplicaSet", "infl-a"), nil, src("infl"))
	dying := running(t, ns, "dying", own("ReplicaSet", "infl-b"), nil, src("infl"))
	spec := rolloutSpec(2)
	spec.Paused = true // resolution still runs, and nothing else is evicted
	newPatch(t, "infl", spec)
	p := g.step(t, "infl")
	for _, pod := range []*corev1.Pod{alive, dying} {
		o := pod.OwnerReferences[0]
		p.Status.InFlight = append(p.Status.InFlight, v1alpha1.InFlightEviction{
			Namespace: ns, Pod: pod.Name, PodUID: pod.UID, OwnerKind: o.Kind, OwnerName: o.Name, OwnerUID: o.UID, Time: metav1.Now(),
		})
	}
	if err := k8s.Status().Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(ctx, dying); err != nil { // graceful: stays Terminating
		t.Fatal(err)
	}
	g.off = 31 * time.Second
	// "alive" is still there without a deletionTimestamp, which may be the cache lagging behind its eviction...
	wantInFlight(t, g.step(t, "infl"), ns+"/alive", ns+"/dying")
	g.off = 61 * time.Second
	// ...but not for a minute: its eviction never happened.
	wantInFlight(t, g.step(t, "infl"), ns+"/dying")
}

// Case 11.
func TestFailedNamespace(t *testing.T) {
	g := newRig()
	bad, good := newNS(t, "fail"), newNS(t, "fail-ok")
	ownP, ownQ := own("ReplicaSet", "fail-p"), own("ReplicaSet", "fail-q")
	running(t, bad, "p1", ownP, nil, src("fail"))
	running(t, good, "q1", ownQ, nil, src("fail"))
	running(t, good, "q2", own("ReplicaSet", "fail-q2"), nil, src("fail"))
	newPatch(t, "fail", rolloutSpec(2))
	g.activate(t, "fail")

	// Target Pods in the failing namespace that the clean-up must and must not touch.
	keep := replacement(t, bad, own("ReplicaSet", "fail-keep"), src("fail"), dst("fail"))
	kubelet(t, keep, true, "")
	job := replacement(t, bad, own("Job", "fail-job"), src("fail"), dst("fail"))
	kubelet(t, job, false, "")
	noAnnotation := mkPod(bad, "plain", own("ReplicaSet", "fail-plain"), nil, dst("fail"))
	if err := k8s.Create(ctx, noAnnotation); err != nil {
		t.Fatal(err)
	}
	kubelet(t, noAnnotation, false, "")

	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "fail"), bad+"/p1", good+"/q1")
	gone(t, getPod(t, bad, "p1"))
	gone(t, getPod(t, good, "q1"))
	broken := replacement(t, bad, ownP, src("fail"), dst("fail"))
	kubelet(t, broken, false, "")
	kubelet(t, replacement(t, good, ownQ, src("fail"), dst("fail")), true, "")
	p := g.step(t, "fail")
	wantFailed(t, p)                          // created just now: no verdict
	wantInFlight(t, p, bad+"/p1", good+"/q2") // q1 succeeded at once and q2 took its slot

	g.off += 6 * time.Minute
	p = g.step(t, "fail")
	wantFailed(t, p, bad)
	wantInFlight(t, p) // q2 was never replaced and its owner is not short of Pods, so its record expired too
	if !terminating(t, bad, broken.Name) {
		t.Error("the unready replacement was not deleted")
	}
	for _, pod := range []*corev1.Pod{keep, job, noAnnotation} {
		if terminating(t, bad, pod.Name) {
			t.Errorf("%s was deleted", pod.Name)
		}
	}
	if e := g.events(); !strings.Contains(e, "NamespaceFailed") {
		t.Errorf("events %q lack NamespaceFailed", e)
	}

	settle(t)
	if got := admit(t, mkPod(bad, "", own("ReplicaSet", "fail-new"), nil, src("fail"))); images(got)[0] != src("fail") {
		t.Errorf("new Pod in the failed namespace was swapped to %v", images(got))
	}
	admitUntil(t, mkPod(good, "", own("ReplicaSet", "fail-new"), nil, src("fail")), dst("fail"))
}

// Case 12.
func TestNoReplacement(t *testing.T) {
	g := newRig()
	short, full := newNS(t, "norep-a"), newNS(t, "norep-b")
	sel := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}}
	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "x"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.com/x:1"}}},
	}
	var owners []*appsv1.ReplicaSet
	for _, ns := range []string{short, full} {
		rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "rs", Namespace: ns}, Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1)), Selector: sel, Template: tmpl}}
		if err := k8s.Create(ctx, rs); err != nil {
			t.Fatal(err)
		}
		owners = append(owners, rs)
		running(t, ns, "a", ownerOf("ReplicaSet", rs), nil, src("norep"))
	}
	owners[1].Status.Replicas = 1 // the second owner is not short of Pods
	if err := k8s.Status().Update(ctx, owners[1]); err != nil {
		t.Fatal(err)
	}
	newPatch(t, "norep", rolloutSpec(2))
	g.step(t, "norep")
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "norep"), short+"/a", full+"/a")
	gone(t, getPod(t, short, "a"))
	gone(t, getPod(t, full, "a"))
	p := g.step(t, "norep")
	wantFailed(t, p)
	wantInFlight(t, p, short+"/a", full+"/a")

	g.off += 6 * time.Minute
	p = g.step(t, "norep")
	wantFailed(t, p, short)
	wantInFlight(t, p)
}

// Case 13: readyTimeout counts from creation, scheduled or not.
func TestReplacementNotScheduled(t *testing.T) {
	g := newRig()
	ns, other := newNS(t, "unsched"), newNS(t, "unsched-b")
	ownA := own("ReplicaSet", "unsched-a")
	running(t, ns, "a", ownA, nil, src("unsched"))
	running(t, other, "b", own("ReplicaSet", "unsched-b"), nil, src("unsched"))
	newPatch(t, "unsched", rolloutSpec(1))
	g.activate(t, "unsched")
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "unsched"), ns+"/a")
	gone(t, getPod(t, ns, "a"))
	pending := mkPod(ns, "", ownA, nil, src("unsched"))
	pending.Spec.NodeName = ""
	admitUntil(t, pending, dst("unsched"))
	wantInFlight(t, g.step(t, "unsched"), ns+"/a")

	g.off += 6 * time.Minute
	p := g.step(t, "unsched")
	wantFailed(t, p, ns)
	wantInFlight(t, p, other+"/b") // the slot is free again
}

// Case 14: only the operator's own evictions are evidence that the policy is not swapping.
func TestStall(t *testing.T) {
	g := newRig()
	ns, tenant := newNS(t, "stall"), newNS(t, "stall-tenant")
	web := map[string]string{"app": "web"}
	ownA, ownB := own("ReplicaSet", "stall-a"), own("ReplicaSet", "stall-b")
	running(t, ns, "a", ownA, web, src("stall"))
	running(t, ns, "b", ownB, web, src("stall"))
	running(t, ns, "c", own("ReplicaSet", "stall-c"), web, src("stall"))
	spec := rolloutSpec(2)
	spec.PodLabels = web
	newPatch(t, "stall", spec)
	g.off = -time.Second // so that the tenant's Pod below is created after activation
	g.activate(t, "stall")

	// A Pod that a tenant switched to the source in place is no evidence.
	sneak(t, mkPod(tenant, "sneaky", nil, web, ""), src("stall"))
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "stall"), ns+"/a", ns+"/b")

	// a's replacement comes back on the source, as it would with the binding deleted.
	gone(t, getPod(t, ns, "a"))
	repl := unswapped(t, mkPod(ns, "", ownA, nil, src("stall")), web)
	p := g.step(t, "stall")
	c := meta.FindStatusCondition(p.Status.Conditions, "Swapping")
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != "PolicyNotApplied" || !strings.Contains(c.Message, repl.Name) || c.ObservedGeneration != 1 {
		t.Fatalf("Swapping condition %+v", c)
	}
	wantInFlight(t, p, ns+"/b")
	if e := g.events(); !strings.Contains(e, "PolicyNotApplied") {
		t.Errorf("events %q lack PolicyNotApplied", e)
	}

	// So does b's, 9 minutes later: new evidence restarts the stall window.
	g.off += 9 * time.Minute
	gone(t, getPod(t, ns, "b"))
	unswapped(t, mkPod(ns, "", ownB, nil, src("stall")), web)
	wantInFlight(t, g.step(t, "stall"))
	g.off += 9 * time.Minute
	wantInFlight(t, g.step(t, "stall"))
	if terminating(t, ns, "c") {
		t.Fatal("evicted while the policy was not swapping")
	}
	g.off += 2 * time.Minute
	p = g.step(t, "stall")
	wantInFlight(t, p, ns+"/c")
	if !meta.IsStatusConditionTrue(p.Status.Conditions, "Swapping") {
		t.Errorf("conditions %+v, want Swapping True after the stall window", p.Status.Conditions)
	}
}

// Case 15.
func TestPullError(t *testing.T) {
	g := newRig()
	ns := newNS(t, "pull")
	newPatch(t, "pull", rolloutSpec(1))
	g.activate(t, "pull")
	pod := replacement(t, ns, own("ReplicaSet", "pull-a"), src("pull"), dst("pull"))
	kubelet(t, pod, false, "ImagePullBackOff")
	// A container that ran before and now waits on a pull error: a registry blip, not a broken target.
	ran := kubelet(t, replacement(t, newNS(t, "pull-blip"), own("ReplicaSet", "pull-b"), src("pull"), dst("pull")), false, "ImagePullBackOff")
	ran.Status.ContainerStatuses[0].RestartCount = 1
	if err := k8s.Status().Update(ctx, ran); err != nil {
		t.Fatal(err)
	}
	g.off = 31 * time.Second
	wantFailed(t, g.step(t, "pull"))
	g.off += 6 * time.Minute
	p := g.step(t, "pull")
	wantFailed(t, p, ns)
	if r := p.Status.FailedNamespaces[0].Reason; !strings.Contains(r, "ImagePullBackOff") {
		t.Errorf("reason %q", r)
	}
}

// replicaFailure creates a ReplicaSet with a template on image and writes one condition, as its controller does.
func replicaFailure(t *testing.T, ns string, labels map[string]string, image string, c appsv1.ReplicaSetCondition) {
	t.Helper()
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns}, Spec: appsv1.ReplicaSetSpec{
		Selector: &metav1.LabelSelector{MatchLabels: labels},
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: image}}}},
	}}
	if err := k8s.Create(ctx, rs); err != nil {
		t.Fatal(err)
	}
	rs.Status.Conditions = []appsv1.ReplicaSetCondition{c}
	if err := k8s.Status().Update(ctx, rs); err != nil {
		t.Fatal(err)
	}
}

// failedCreate is the condition a ReplicaSet controller records when it cannot create a Pod.
func failedCreate(msg string, since time.Time) appsv1.ReplicaSetCondition {
	return appsv1.ReplicaSetCondition{Type: appsv1.ReplicaSetReplicaFailure, Status: corev1.ConditionTrue, Reason: "FailedCreate", Message: msg, LastTransitionTime: metav1.NewTime(since)}
}

// Case 17: admission denies a ReplicaSet's swapped Pods, so no Pod exists and only the ReplicaSet's condition tells.
func TestDeniedCreation(t *testing.T) {
	g := newRig()
	web := map[string]string{"app": "web"}
	named, quiet, scope, other := newNS(t, "deny-named"), newNS(t, "deny-quiet"), newNS(t, "deny-scope"), newNS(t, "deny-other")
	notTrue, deletion := newNS(t, "deny-false"), newNS(t, "deny-delete")
	spec := rolloutSpec(1)
	spec.PodLabels = web
	p := newPatch(t, "deny", spec)
	denial := `pods "web-x" is forbidden: image ` + p.Spec.Target + " is not allowed\n" + strings.Repeat("x", 600)
	replicaFailure(t, named, web, src("deny"), failedCreate(denial, time.Now()))
	replicaFailure(t, quiet, web, src("deny"), failedCreate(`pods "web-x" is forbidden: exceeded quota`, time.Now()))
	replicaFailure(t, scope, map[string]string{"app": "db"}, src("deny"), failedCreate(denial, time.Now()))
	replicaFailure(t, other, web, "example.com/other:1", failedCreate(denial, time.Now()))
	c := failedCreate(denial, time.Now())
	c.Status = corev1.ConditionFalse
	replicaFailure(t, notTrue, web, src("deny"), c)
	c = failedCreate("unable to delete pods: Pods in this namespace may not be deleted", time.Now())
	c.Reason = "FailedDelete" // the same condition type, for Pods it could not delete
	replicaFailure(t, deletion, web, src("deny"), c)

	p = g.step(t, "deny")
	wantFailed(t, p, named)
	if r := p.Status.FailedNamespaces[0].Reason; !strings.HasPrefix(r, "ReplicaSet web cannot create Pods: ") || !strings.Contains(r, p.Spec.Target) ||
		strings.Contains(r, "\n") || len(r) > 500 {
		t.Errorf("reason %q, want one line of at most 500 bytes naming the ReplicaSet and the target", r)
	}
	g.off = 5*time.Minute + time.Second
	wantFailed(t, g.step(t, "deny"), named, quiet) // the message does not name the target, so only after readyTimeout
}

// A condition that began before the patch counts from activation, unless it names the target.
func TestDeniedCreationBefore(t *testing.T) {
	g := newRig()
	web := map[string]string{"app": "web"}
	named, quiet := newNS(t, "before-named"), newNS(t, "before-quiet")
	spec := rolloutSpec(1)
	spec.PodLabels = web
	p := newPatch(t, "before", spec)
	hourAgo := time.Now().Add(-time.Hour)
	replicaFailure(t, named, web, src("before"), failedCreate("image "+p.Spec.Target+" is not allowed", hourAgo))
	replicaFailure(t, quiet, web, src("before"), failedCreate(`pods "web-x" is forbidden: exceeded quota`, hourAgo))
	wantFailed(t, g.step(t, "before"), named)
	g.off = 5*time.Minute + time.Second
	wantFailed(t, g.step(t, "before"), named, quiet)
}

// A paused or stalled patch still notices denied creations: they need no eviction.
func TestDeniedCreationNoRollout(t *testing.T) {
	for _, paused := range []bool{true, false} {
		name := map[bool]string{true: "deny-paused", false: "deny-stalled"}[paused]
		t.Run(name, func(t *testing.T) {
			g := newRig()
			ns := newNS(t, name)
			spec := rolloutSpec(1)
			spec.Paused = paused
			newPatch(t, name, spec)
			p := g.step(t, name)
			if !paused { // a replacement came back unswapped a moment ago
				meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{
					Type: "Swapping", Status: metav1.ConditionFalse, Reason: "PolicyNotApplied", ObservedGeneration: p.Generation, LastTransitionTime: metav1.Now(),
				})
				if err := k8s.Status().Update(ctx, p); err != nil {
					t.Fatal(err)
				}
			}
			replicaFailure(t, ns, map[string]string{"app": "web"}, src(name), failedCreate("image "+p.Spec.Target+" is not allowed", time.Now()))
			g.off = 31 * time.Second // settled, so only the pause or the stall stops the rollout
			wantFailed(t, g.step(t, name), ns)
		})
	}
}

// unsyncedReplicaSets lists ReplicaSets like a cache that never syncs, as without list RBAC: it blocks until ctx ends.
type unsyncedReplicaSets struct {
	client.Client
	t *testing.T
}

func (c unsyncedReplicaSets) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*appsv1.ReplicaSetList); !ok {
		return c.Client.List(ctx, list, opts...)
	}
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > requeue {
		c.t.Error("ReplicaSets listed without a short deadline: the only worker would hang")
	}
	return context.DeadlineExceeded // where the wait would end
}

// ReplicaSets that cannot be listed cost only the scan: the rollout goes on.
func TestReplicaSetsUnlisted(t *testing.T) {
	g := newRig()
	g.r.Client = unsyncedReplicaSets{k8s, t}
	ns := newNS(t, "unlisted")
	running(t, ns, "a", own("ReplicaSet", "unlisted-a"), nil, src("unlisted"))
	newPatch(t, "unlisted", rolloutSpec(1))
	g.step(t, "unlisted")
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "unlisted"), ns+"/a")
}

// Case 16.
func TestPaused(t *testing.T) {
	g := newRig()
	ns := newNS(t, "paused")
	running(t, ns, "a", own("ReplicaSet", "paused-a"), nil, src("paused"))
	spec := rolloutSpec(1)
	spec.Paused = true
	newPatch(t, "paused", spec)
	g.step(t, "paused")
	g.off = time.Hour
	p := g.step(t, "paused")
	wantInFlight(t, p)
	if terminating(t, ns, "a") || p.Status.Matching != 1 {
		t.Fatalf("a terminating %v matching %d, want false and 1", terminating(t, ns, "a"), p.Status.Matching)
	}
}

// Pausing is a spec edit that keeps failedNamespaces; unpausing is the retry.
func TestPauseKeepsFailedNamespaces(t *testing.T) {
	g := newRig()
	ns := newNS(t, "pausefail")
	newPatch(t, "pausefail", rolloutSpec(1))
	g.activate(t, "pausefail")
	kubelet(t, replacement(t, ns, own("ReplicaSet", "pausefail-a"), src("pausefail"), dst("pausefail")), false, "ImagePullBackOff")
	g.off = 6 * time.Minute
	wantFailed(t, g.step(t, "pausefail"), ns)

	pause := func(paused bool) *v1alpha1.ClusterImagePatch {
		p := getPatch(t, "pausefail")
		p.Spec.Paused = paused
		if err := k8s.Update(ctx, p); err != nil {
			t.Fatal(err)
		}
		return g.step(t, "pausefail")
	}
	wantFailed(t, pause(true), ns)
	settle(t)
	if got := admit(t, mkPod(ns, "", own("ReplicaSet", "pausefail-new"), nil, src("pausefail"))); images(got)[0] != src("pausefail") {
		t.Errorf("new Pod in the failed namespace was swapped to %v while paused", images(got))
	}
	wantFailed(t, pause(false))
}

// Two patches on different containers of one ReplicaSet: one eviction in flight for the owner across both.
func TestTwoPatchesOneOwner(t *testing.T) {
	g := newRig()
	ns := newNS(t, "two")
	rs := own("ReplicaSet", "two")
	for _, name := range []string{"p1", "p2"} {
		pod := mkPod(ns, name, rs, nil, src("two-app"))
		pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "sidecar", Image: src("two-side")})
		if err := k8s.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
		kubelet(t, pod, true, "")
	}
	newPatch(t, "two-app", rolloutSpec(1))
	newPatch(t, "two-side", rolloutSpec(1))
	g.step(t, "two-app")
	g.step(t, "two-side")
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "two-app"), ns+"/p1")
	wantInFlight(t, g.step(t, "two-side"))
	if terminating(t, ns, "p2") {
		t.Fatal("both Pods of one ReplicaSet evicted at once")
	}
}

// A tenant's Pod with a forged controller owner that cannot be read must not stop the reconcile for everyone.
func TestForgedOwner(t *testing.T) {
	g := newRig()
	victim, tenant := newNS(t, "forge-victim"), newNS(t, "forge-tenant")
	newPatch(t, "forge", rolloutSpec(1))
	g.activate(t, "forge")
	kubelet(t, replacement(t, victim, own("ReplicaSet", "forge-v"), src("forge"), dst("forge")), false, "ImagePullBackOff")
	forged := &metav1.OwnerReference{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "a/b", UID: "forged", Controller: ptr.To(true)}
	sneak(t, mkPod(tenant, "evil", forged, nil, ""), src("forge"))
	g.off = 10 * time.Minute
	p := g.step(t, "forge")
	wantFailed(t, p, victim)
	if p.Status.Skipped != 1 {
		t.Errorf("skipped %d, want 1 (the Pod with the forged owner)", p.Status.Skipped)
	}
}

// Clean-up in a failed namespace stops after cleanupWindow: a patched Pod that goes unready later is left alone.
func TestCleanupWindow(t *testing.T) {
	g := newRig()
	ns := newNS(t, "blip")
	newPatch(t, "blip", rolloutSpec(1))
	g.activate(t, "blip")
	healthy := replacement(t, ns, own("ReplicaSet", "blip-h"), src("blip"), dst("blip"))
	kubelet(t, healthy, true, "")
	kubelet(t, replacement(t, ns, own("ReplicaSet", "blip-b"), src("blip"), dst("blip")), false, "ImagePullBackOff")
	g.off = 6 * time.Minute
	wantFailed(t, g.step(t, "blip"), ns)
	if terminating(t, ns, healthy.Name) {
		t.Fatal("a Ready patched Pod was deleted")
	}
	g.off += 11 * time.Minute
	kubelet(t, healthy, false, "") // a readiness probe blips
	g.step(t, "blip")
	if terminating(t, ns, healthy.Name) {
		t.Error("a patched Pod that went unready after the clean-up window was deleted")
	}
}

// The operator's clock runs 2s ahead of the API server's; replacements are still recognised and judged.
func TestClockAhead(t *testing.T) {
	g := newRig()
	ns := newNS(t, "skew")
	ownA, ownB := own("ReplicaSet", "skew-a"), own("ReplicaSet", "skew-b")
	running(t, ns, "a", ownA, nil, src("skew"))
	running(t, ns, "b", ownB, nil, src("skew"))
	newPatch(t, "skew", rolloutSpec(1))
	g.off = -28 * time.Second // activated 30s before the clock below reads real time + 2s
	g.activate(t, "skew")
	g.off = 2 * time.Second
	wantInFlight(t, g.step(t, "skew"), ns+"/a")
	gone(t, getPod(t, ns, "a"))
	kubelet(t, replacement(t, ns, ownA, src("skew"), dst("skew")), true, "")
	wantInFlight(t, g.step(t, "skew"), ns+"/b") // a's replacement was recognised as Ready

	gone(t, getPod(t, ns, "b"))
	kubelet(t, replacement(t, ns, ownB, src("skew"), dst("skew")), false, "") // running, never Ready
	g.off += 6 * time.Minute
	wantFailed(t, g.step(t, "skew"), ns)
}

// Only a Pod its owner created on the source is evidence: not one planted under a StatefulSet Pod's name, nor an image edited in place.
func TestPlantedReplacements(t *testing.T) {
	g := newRig()
	ns := newNS(t, "plant")
	web := map[string]string{"app": "web"}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns}, Spec: appsv1.StatefulSetSpec{
		Selector: &metav1.LabelSelector{MatchLabels: web}, ServiceName: "web",
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: web}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.com/x:1"}}}},
	}}
	if err := k8s.Create(ctx, sts); err != nil {
		t.Fatal(err)
	}
	sts.Status.UpdateRevision = "rev1"
	if err := k8s.Status().Update(ctx, sts); err != nil {
		t.Fatal(err)
	}
	running(t, ns, "web-0", ownerOf("StatefulSet", sts), map[string]string{"app": "web", "controller-revision-hash": "rev1"}, src("plant"))
	ownX := own("ReplicaSet", "plant-x")
	running(t, ns, "x", ownX, web, src("plant"))
	running(t, ns, "y", own("ReplicaSet", "plant-y"), web, src("plant"))
	spec := rolloutSpec(2)
	spec.PodLabels = web
	newPatch(t, "plant", spec)
	g.activate(t, "plant")
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "plant"), ns+"/web-0", ns+"/x")

	// x's replacement had its image switched to the source in place.
	gone(t, getPod(t, ns, "x"))
	sneak(t, mkPod(ns, "", ownX, web, ""), src("plant"))
	// A tenant plants an unswapped Pod under the evicted StatefulSet Pod's name, without an owner and then with another one.
	gone(t, getPod(t, ns, "web-0"))
	for i, owner := range []*metav1.OwnerReference{nil, own("StatefulSet", "plant-other")} {
		planted := unswapped(t, mkPod(ns, "web-0", owner, nil, src("plant")), web)
		p := g.step(t, "plant")
		if c := meta.FindStatusCondition(p.Status.Conditions, "Swapping"); c == nil || c.Status != metav1.ConditionTrue {
			t.Fatalf("Swapping condition %+v", c)
		}
		if i == 0 {
			wantInFlight(t, p, ns+"/web-0", ns+"/y") // x's record was dropped and y took its slot
		}
		gone(t, planted)
	}
}

// An evicted Pod stuck terminating no longer holds its slot once its ReplicaSet's replacement is Ready; the owner stays busy.
func TestStuckTerminating(t *testing.T) {
	g := newRig()
	ns := newNS(t, "stuck")
	ownA := own("ReplicaSet", "stuck-a")
	running(t, ns, "a1", ownA, nil, src("stuck"))
	running(t, ns, "a2", ownA, nil, src("stuck"))
	running(t, ns, "b", own("ReplicaSet", "stuck-b"), nil, src("stuck"))
	newPatch(t, "stuck", rolloutSpec(1))
	g.activate(t, "stuck")
	time.Sleep(time.Second) // a2 must be older than a1's eviction to the second, or it passes for a1's replacement
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "stuck"), ns+"/a1")
	kubelet(t, replacement(t, ns, ownA, src("stuck"), dst("stuck")), true, "") // a1 never finishes terminating
	wantInFlight(t, g.step(t, "stuck"), ns+"/b")
	if terminating(t, ns, "a2") {
		t.Fatal("a2 evicted while a1 of the same ReplicaSet is still going away")
	}
}

// A StatefulSet replaces its Pod only once it is gone: one stuck terminating frees the slot after readyTimeout, without a verdict.
func TestStuckTerminatingStatefulSet(t *testing.T) {
	g := newRig()
	ns := newNS(t, "stuck-sts")
	sel := map[string]string{"app": "x"}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns}, Spec: appsv1.StatefulSetSpec{
		Selector: &metav1.LabelSelector{MatchLabels: sel}, ServiceName: "web",
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: sel}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.com/x:1"}}}},
	}}
	if err := k8s.Create(ctx, sts); err != nil {
		t.Fatal(err)
	}
	sts.Status.UpdateRevision = "rev1"
	if err := k8s.Status().Update(ctx, sts); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"web-0", "web-1"} {
		running(t, ns, name, ownerOf("StatefulSet", sts), map[string]string{"controller-revision-hash": "rev1"}, src("stuck-sts"))
	}
	newPatch(t, "stuck-sts", rolloutSpec(1))
	g.step(t, "stuck-sts")
	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "stuck-sts"), ns+"/web-0")
	g.off += 4 * time.Minute // within the 30s grace period plus readyTimeout
	wantInFlight(t, g.step(t, "stuck-sts"), ns+"/web-0")
	g.off += 2 * time.Minute
	p := g.step(t, "stuck-sts")
	wantInFlight(t, p)
	wantFailed(t, p)
	if terminating(t, ns, "web-1") {
		t.Fatal("web-1 evicted while web-0 of the same StatefulSet is still going away")
	}
}

// An ImagePatch rolls only its own namespace: the same image elsewhere is neither counted, evicted nor swapped.
func TestNamespacedRollout(t *testing.T) {
	g := newRig()
	ns, other := newNS(t, "nsr"), newNS(t, "nsr-other")
	ownA, ownB := own("ReplicaSet", "nsr-a"), own("ReplicaSet", "nsr-b")
	running(t, ns, "a", ownA, nil, src("nsr"))
	running(t, ns, "b", ownB, nil, src("nsr"))
	running(t, other, "c", own("ReplicaSet", "nsr-c"), nil, src("nsr"))
	newNSPatch(t, ns, "nsr", rolloutSpec(3))
	if p := g.activateNS(t, ns, "nsr"); p.Status.Matching != 2 {
		t.Fatalf("matching %d, want 2", p.Status.Matching)
	}

	g.off = 31 * time.Second
	wantInFlight(t, g.stepNS(t, ns, "nsr"), ns+"/a", ns+"/b")
	if terminating(t, other, "c") {
		t.Fatal("evicted a Pod in another namespace")
	}
	if e := g.events(); !strings.Contains(e, "Evicted") {
		t.Errorf("events %q lack Evicted", e)
	}
	for _, name := range []string{"a", "b"} {
		gone(t, getPod(t, ns, name))
	}
	for _, o := range []*metav1.OwnerReference{ownA, ownB} {
		repl := replacement(t, ns, o, src("nsr"), dst("nsr"))
		if a := repl.Annotations["repoint.rickli.dev/nsr"]; a != src("nsr") {
			t.Errorf("annotation %q, want %q", a, src("nsr"))
		}
		kubelet(t, repl, true, "")
	}
	p := g.stepNS(t, ns, "nsr")
	wantInFlight(t, p)
	if p.Status.Matching != 0 || p.Status.Patched != 2 {
		t.Fatalf("matching %d patched %d, want 0 and 2", p.Status.Matching, p.Status.Patched)
	}
	if got := admit(t, mkPod(other, "", own("ReplicaSet", "nsr-new"), nil, src("nsr"))); images(got)[0] != src("nsr") {
		t.Errorf("a Pod in another namespace was swapped to %v", images(got))
	}
}

// An ImagePatch whose replacement never becomes Ready switches off its namespace and puts the Pod back on the source.
func TestNamespacedFailure(t *testing.T) {
	g := newRig()
	ns := newNS(t, "nsf")
	ownA := own("ReplicaSet", "nsf-a")
	running(t, ns, "a", ownA, nil, src("nsf"))
	newNSPatch(t, ns, "nsf", rolloutSpec(1))
	g.activateNS(t, ns, "nsf")
	g.off = 31 * time.Second
	wantInFlight(t, g.stepNS(t, ns, "nsf"), ns+"/a")
	gone(t, getPod(t, ns, "a"))
	broken := replacement(t, ns, ownA, src("nsf"), dst("nsf"))
	kubelet(t, broken, false, "")

	g.off += 6 * time.Minute
	p := g.stepNS(t, ns, "nsf")
	wantFailed(t, p, ns)
	wantInFlight(t, p)
	if !terminating(t, ns, broken.Name) {
		t.Error("the unready replacement was not deleted")
	}
	if e := g.events(); !strings.Contains(e, "NamespaceFailed") {
		t.Errorf("events %q lack NamespaceFailed", e)
	}
	settle(t)
	if got := admit(t, mkPod(ns, "", own("ReplicaSet", "nsf-new"), nil, src("nsf"))); images(got)[0] != src("nsf") {
		t.Errorf("new Pod in the failed namespace was swapped to %v", images(got))
	}
}

// Without the repoint-status policy, whoever controls a namespace can write the status of its ImagePatch: records there that
// name another namespace are dropped before any patch reads them, and leave the stored status.
func TestForgedStatus(t *testing.T) {
	g := newRig()
	victim, tenant := newNS(t, "forged-victim"), newNS(t, "forged-tenant")
	ownV := own("ReplicaSet", "forged-v")
	pod := running(t, victim, "v", ownV, nil, src("forged"))
	// The shape of Pod that the clean-up of a failed namespace deletes for the tenant's patch.
	bait := mkPod(victim, "bait", own("ReplicaSet", "forged-bait"), nil, dst("forged-tenant"))
	bait.Annotations = map[string]string{"repoint.rickli.dev/forged-tenant": src("forged-tenant")}
	if err := k8s.Create(ctx, bait); err != nil {
		t.Fatal(err)
	}
	kubelet(t, bait, false, "")
	newPatch(t, "forged", rolloutSpec(1), victim)
	g.step(t, "forged")
	spec := rolloutSpec(1)
	spec.Paused = true // so that only the dropped records change its status
	newNSPatch(t, tenant, "forged-tenant", spec)
	q := g.stepNS(t, tenant, "forged-tenant")
	q.Status.InFlight = []v1alpha1.InFlightEviction{{
		Namespace: victim, Pod: pod.Name, PodUID: pod.UID, OwnerKind: "ReplicaSet", OwnerName: ownV.Name, OwnerUID: ownV.UID, Time: metav1.Now(),
	}}
	q.Status.FailedNamespaces = []v1alpha1.FailedNamespace{
		{Name: victim, Pod: bait.Name, Reason: "forged", Time: metav1.Now()},
		{Name: tenant, Pod: "x", Reason: "its own", Time: metav1.Now()},
	}
	if err := k8s.Status().Update(ctx, q); err != nil {
		t.Fatal(err)
	}

	g.off = 31 * time.Second
	wantInFlight(t, g.step(t, "forged"), victim+"/v") // the forged record does not keep the owner busy
	q = g.stepNS(t, tenant, "forged-tenant")
	wantInFlight(t, q)
	wantFailed(t, q, tenant) // the only check that needs confine: no other path acts on another namespace's entry
	// The patch's scope keeps the clean-up out of the victim's namespace even without confine.
	if terminating(t, victim, bait.Name) {
		t.Error("the tenant's patch deleted a Pod in another namespace")
	}
}

// A record in the tenant's own namespace that names a Pod elsewhere by UID must not read that Pod: here, by keeping the
// record and writing its deletion time into the status the tenant can read.
func TestForgedPodUID(t *testing.T) {
	g := newRig()
	victim, tenant := newNS(t, "uid-victim"), newNS(t, "uid-tenant")
	pod := running(t, victim, "v", own("ReplicaSet", "uid-v"), nil, "example.com/uid-other:1")
	if err := k8s.Delete(ctx, pod); err != nil { // graceful: stays Terminating
		t.Fatal(err)
	}
	spec := rolloutSpec(1)
	spec.Paused = true
	newNSPatch(t, tenant, "uid-tenant", spec)
	q := g.stepNS(t, tenant, "uid-tenant")
	q.Status.InFlight = []v1alpha1.InFlightEviction{{
		Namespace: tenant, Pod: "x", PodUID: pod.UID, OwnerKind: "ReplicaSet", OwnerName: "x", OwnerUID: "x", Time: metav1.NewTime(time.Now().Add(-time.Hour)),
	}}
	if err := k8s.Status().Update(ctx, q); err != nil {
		t.Fatal(err)
	}
	wantInFlight(t, g.stepNS(t, tenant, "uid-tenant")) // an hour old with no replacement in its namespace: void
}

// Without the repoint-status policy, whoever controls a namespace can store a time in its ImagePatch status that the API
// server accepts and Go cannot parse: that ImagePatch fails alone, and every other patch carries on, also one of the same name.
func TestUndecodableStatus(t *testing.T) {
	g := newRig()
	ns, other := newNS(t, "undecodable"), newNS(t, "undecodable-b")
	newPatch(t, "undecodable", rolloutSpec(1))
	newNSPatch(t, other, "undecodable", v1alpha1.ImagePatchSpec{Source: src("undecodable-b")}) // another source, or the ClusterImagePatch blocks it
	for i, when := range []string{"2020-01-01T00:00:00ZTx", "2020-01-01t00:00:00z", "2020-01-01T00:00:00a5Z", "2020-01-01T00:00:00+99:00"} {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("ImagePatch"))
		u.SetNamespace(ns)
		u.SetName(fmt.Sprintf("junk-%d", i))
		if i == 0 {
			u.SetName("undecodable") // the name of both patches above
		}
		u.Object["spec"] = map[string]any{"source": src("junk"), "target": dst("junk")}
		if err := k8s.Create(ctx, u); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := k8s.Delete(ctx, u); err != nil {
				t.Error(err)
			}
		})
		u.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True", "reason": "Activated", "message": "", "lastTransitionTime": when}}}
		if err := k8s.Status().Update(ctx, u); err != nil {
			t.Fatalf("%q: %v", when, err)
		}
		if _, err := g.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: u.GetName()}}); err == nil {
			t.Errorf("reconciled an ImagePatch whose lastTransitionTime is %q", when)
		}
	}
	active(t, g.step(t, "undecodable"), metav1.ConditionTrue, "Activated")
	active(t, g.stepNS(t, other, "undecodable"), metav1.ConditionTrue, "Activated")
	newNSPatch(t, ns, "undecodable-ok", v1alpha1.ImagePatchSpec{}) // beside the junk, under another name and source
	active(t, g.stepNS(t, ns, "undecodable-ok"), metav1.ConditionTrue, "Activated")
}
