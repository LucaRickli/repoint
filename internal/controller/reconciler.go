package controller

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

const (
	annotationPrefix = "repoint.rickli.dev/"
	settleTime       = 30 * time.Second // the admission policy's informer may lag behind the Active condition
	stallWindow      = 10 * time.Minute
	maxAttempts      = 10
	requeue          = 10 * time.Second
)

// ownerAPIVersion lists the controller owners whose Pods are evicted.
var ownerAPIVersion = map[string]string{"ReplicaSet": "apps/v1", "StatefulSet": "apps/v1", "DaemonSet": "apps/v1", "ReplicationController": "v1"}

var pullErrors = []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName"}

type Reconciler struct {
	Client   client.Client // cached: Pods and ImagePatches
	Reader   client.Reader // live: owners
	Recorder record.EventRecorder
	Now      func() time.Time
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Our own status writes must not trigger a reconcile, or a refused eviction would loop.
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ImagePatch{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Complete(r)
}

// pass is the state of one reconcile.
type pass struct {
	r      *Reconciler
	p      *v1alpha1.ImagePatch
	now    time.Time
	pods   []corev1.Pod
	owners map[string]client.Object // live owners read in this pass; nil when not found
	saved  v1alpha1.ImagePatchStatus
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var all v1alpha1.ImagePatchList
	if err := r.Client.List(ctx, &all); err != nil {
		return ctrl.Result{}, err
	}
	i := slices.IndexFunc(all.Items, func(q v1alpha1.ImagePatch) bool { return q.Name == req.Name })
	if i < 0 {
		return ctrl.Result{}, nil
	}
	p := &all.Items[i]
	s := &pass{r: r, p: p, now: r.Now(), owners: map[string]client.Object{}, saved: *p.Status.DeepCopy()}
	// shortcut: the 10s poll replaces Pod watches, so a rollout step takes up to 10s; upgrade when that is too slow.
	if err := s.run(ctx, blocker(all.Items, p)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

// blocker returns the earlier active ImagePatch that p conflicts with, or "".
func blocker(all []v1alpha1.ImagePatch, p *v1alpha1.ImagePatch) string {
	sorted := slices.SortedFunc(slices.Values(all), func(a, b v1alpha1.ImagePatch) int {
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	var active []*v1alpha1.ImagePatch
	for i, q := range sorted {
		by := ""
		for _, a := range active {
			if a.Spec.Source == q.Spec.Source || a.Spec.Source == q.Spec.Target || a.Spec.Target == q.Spec.Source {
				by = a.Name
				break
			}
		}
		if q.Name == p.Name {
			return by
		}
		if by == "" {
			active = append(active, &sorted[i])
		}
	}
	return ""
}

func (s *pass) run(ctx context.Context, blockedBy string) error {
	s.activate(blockedBy)
	if blockedBy != "" {
		meta.RemoveStatusCondition(&s.p.Status.Conditions, "Swapping")
		return s.save(ctx)
	}
	if err := s.rollout(ctx); err != nil {
		return err
	}
	if err := s.save(ctx); err != nil {
		return err
	}
	return s.cleanup(ctx)
}

// activate sets the Active condition; a new generation clears failedNamespaces and restarts the activation time.
func (s *pass) activate(blockedBy string) {
	p := s.p
	c := metav1.Condition{
		Type: "Active", Status: metav1.ConditionTrue, Reason: "Activated",
		ObservedGeneration: p.Generation, LastTransitionTime: metav1.NewTime(s.now),
	}
	if blockedBy != "" {
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, "Conflict", "conflicts with "+blockedBy
	}
	if old := meta.FindStatusCondition(p.Status.Conditions, "Active"); old == nil || old.ObservedGeneration != p.Generation {
		p.Status.FailedNamespaces = nil
		meta.RemoveStatusCondition(&p.Status.Conditions, "Active")
	}
	meta.SetStatusCondition(&p.Status.Conditions, c)
}

func (s *pass) save(ctx context.Context) error {
	if equality.Semantic.DeepEqual(s.saved, s.p.Status) {
		return nil
	}
	if err := s.r.Client.Status().Update(ctx, s.p); err != nil {
		return err
	}
	s.saved = *s.p.Status.DeepCopy()
	return nil
}

func (s *pass) rollout(ctx context.Context) error {
	var list corev1.PodList
	if err := s.r.Client.List(ctx, &list); err != nil {
		return err
	}
	s.pods = list.Items
	sort.Slice(s.pods, func(i, j int) bool {
		return s.pods[i].Namespace+"/"+s.pods[i].Name < s.pods[j].Namespace+"/"+s.pods[j].Name
	})
	if err := s.resolve(ctx); err != nil {
		return err
	}
	cands, err := s.count(ctx)
	if err != nil {
		return err
	}
	act := meta.FindStatusCondition(s.p.Status.Conditions, "Active").LastTransitionTime.Time
	if s.p.Spec.Paused || s.now.Sub(act) < settleTime {
		meta.RemoveStatusCondition(&s.p.Status.Conditions, "Swapping")
		return nil
	}
	if pod := s.stalled(act); pod != nil {
		s.setSwapping(metav1.ConditionFalse, "PolicyNotApplied", fmt.Sprintf("Pod %s/%s was created after activation but not swapped", pod.Namespace, pod.Name))
		return nil
	}
	s.setSwapping(metav1.ConditionTrue, "Swapping", "")
	return s.evict(ctx, cands)
}

func (s *pass) setSwapping(status metav1.ConditionStatus, reason, msg string) {
	changed := meta.SetStatusCondition(&s.p.Status.Conditions, metav1.Condition{
		Type: "Swapping", Status: status, Reason: reason, Message: msg,
		ObservedGeneration: s.p.Generation, LastTransitionTime: metav1.NewTime(s.now),
	})
	if changed && status == metav1.ConditionFalse {
		s.r.Recorder.Event(s.p, corev1.EventTypeWarning, reason, msg)
	}
}

// stalled returns a matching Pod created after activation that the policy should have swapped.
func (s *pass) stalled(act time.Time) *corev1.Pod {
	for i, pod := range s.pods {
		if pod.DeletionTimestamp == nil && !s.failed(pod.Namespace) && Matches(s.p, &pod) &&
			pod.CreationTimestamp.Unix() > act.Unix() && s.now.Sub(pod.CreationTimestamp.Time) < stallWindow {
			return &s.pods[i]
		}
	}
	return nil
}

func (s *pass) failed(ns string) bool {
	return slices.ContainsFunc(s.p.Status.FailedNamespaces, func(f v1alpha1.FailedNamespace) bool { return f.Name == ns })
}

func (s *pass) fail(ns, pod, reason string) {
	if s.failed(ns) {
		return
	}
	s.p.Status.FailedNamespaces = append(s.p.Status.FailedNamespaces, v1alpha1.FailedNamespace{Name: ns, Pod: pod, Reason: reason, Time: metav1.NewTime(s.now)})
	s.r.Recorder.Eventf(s.p, corev1.EventTypeWarning, "NamespaceFailed", "namespace %s: %s", ns, reason)
}

// runsTarget is Matches with the target as source: same scope, other image.
func runsTarget(p *v1alpha1.ImagePatch, pod *corev1.Pod) bool {
	q := *p
	q.Spec.Source = p.Spec.Target
	return Matches(&q, pod)
}

func podReady(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodRunning && slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func scheduledAt(pod *corev1.Pod) time.Time {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue {
			return c.LastTransitionTime.Time
		}
	}
	return time.Time{}
}

// swapped returns the statuses of the containers (and init containers) that run the target.
func (s *pass) swapped(pod *corev1.Pod) (statuses []corev1.ContainerStatus, ready bool) {
	names := map[string]bool{}
	for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		if c.Image == s.p.Spec.Target {
			names[c.Name] = true
		}
	}
	ready = true
	for _, cs := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		if names[cs.Name] {
			statuses = append(statuses, cs)
			ready = ready && cs.Ready
			delete(names, cs.Name)
		}
	}
	return statuses, ready && len(names) == 0
}

func controllerOf(pod *corev1.Pod) *metav1.OwnerReference {
	if o := metav1.GetControllerOf(pod); o != nil && ownerAPIVersion[o.Kind] == o.APIVersion {
		return o
	}
	return nil
}

func (s *pass) owner(ctx context.Context, ns, kind, name string) (client.Object, error) {
	key := ns + "/" + kind + "/" + name
	if o, ok := s.owners[key]; ok {
		return o, nil
	}
	var o client.Object
	switch kind {
	case "ReplicaSet":
		o = &appsv1.ReplicaSet{}
	case "StatefulSet":
		o = &appsv1.StatefulSet{}
	case "DaemonSet":
		o = &appsv1.DaemonSet{}
	case "ReplicationController":
		o = &corev1.ReplicationController{}
	}
	err := s.r.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, o)
	if apierrors.IsNotFound(err) {
		o, err = nil, nil
	}
	if err == nil {
		s.owners[key] = o
	}
	return o, err
}

// short reports whether the owner has fewer Pods than it wants.
func short(o client.Object) bool {
	switch o := o.(type) {
	case *appsv1.ReplicaSet:
		return ptr.Deref(o.Spec.Replicas, 1) > o.Status.Replicas
	case *appsv1.StatefulSet:
		return ptr.Deref(o.Spec.Replicas, 1) > o.Status.Replicas
	case *corev1.ReplicationController:
		return ptr.Deref(o.Spec.Replicas, 1) > o.Status.Replicas
	case *appsv1.DaemonSet:
		return o.Status.DesiredNumberScheduled > o.Status.CurrentNumberScheduled
	}
	return false
}

// evictable reports whether the rollout may evict a matching Pod: an owner that recreates it from the template the policy swaps.
func (s *pass) evictable(ctx context.Context, pod *corev1.Pod) (bool, error) {
	o := controllerOf(pod)
	if o == nil {
		return false, nil
	}
	if o.Kind != "StatefulSet" && o.Kind != "DaemonSet" {
		return true, nil
	}
	// shortcut: one live read per StatefulSet or DaemonSet per reconcile; upgrade when clusters have thousands of them.
	owner, err := s.owner(ctx, pod.Namespace, o.Kind, o.Name)
	switch owner := owner.(type) {
	case *appsv1.StatefulSet:
		return pod.Labels["controller-revision-hash"] == owner.Status.UpdateRevision, err
	case *appsv1.DaemonSet:
		return owner.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType, err
	}
	return false, err
}

// count fills the counters and returns the Pods that may be evicted now.
func (s *pass) count(ctx context.Context) ([]*corev1.Pod, error) {
	st := &s.p.Status
	st.Matching, st.Patched, st.Skipped = 0, 0, 0
	var cands []*corev1.Pod
	for i := range s.pods {
		pod := &s.pods[i]
		if pod.DeletionTimestamp != nil {
			continue
		}
		if runsTarget(s.p, pod) {
			st.Patched++
		}
		if !Matches(s.p, pod) || s.failed(pod.Namespace) {
			continue
		}
		ok, err := s.evictable(ctx, pod)
		if err != nil {
			return nil, err
		}
		switch {
		case !ok:
			st.Skipped++
		case podReady(pod):
			st.Matching++
			cands = append(cands, pod)
		default:
			st.Matching++
		}
	}
	if st.Matching == 0 {
		st.Blocked = 0
	}
	return cands, nil
}

// roundRobin orders pods by namespace, starting after last, one Pod per namespace per round.
func roundRobin(pods []*corev1.Pod, last string) []*corev1.Pod {
	byNS := map[string][]*corev1.Pod{}
	var nss []string
	for _, pod := range pods {
		if _, ok := byNS[pod.Namespace]; !ok {
			nss = append(nss, pod.Namespace)
		}
		byNS[pod.Namespace] = append(byNS[pod.Namespace], pod)
	}
	slices.Sort(nss) // pods arrive sorted, so each namespace's Pods are too
	start := slices.IndexFunc(nss, func(ns string) bool { return ns > last })
	if start > 0 {
		nss = slices.Concat(nss[start:], nss[:start])
	}
	var out []*corev1.Pod
	for len(out) < len(pods) {
		for _, ns := range nss {
			if len(byNS[ns]) > 0 {
				out = append(out, byNS[ns][0])
				byNS[ns] = byNS[ns][1:]
			}
		}
	}
	return out
}

func (s *pass) evict(ctx context.Context, cands []*corev1.Pod) error {
	st := &s.p.Status
	busy := map[types.UID]bool{}
	for _, rec := range st.InFlight {
		busy[rec.OwnerUID] = true
	}
	attempts, refused := 0, 0
	for _, pod := range roundRobin(cands, st.LastNamespace) {
		o := controllerOf(pod)
		if len(st.InFlight) >= int(s.p.Spec.Rollout.MaxConcurrent) || attempts >= maxAttempts {
			break
		}
		if busy[o.UID] {
			continue
		}
		attempts++
		st.LastNamespace = pod.Namespace
		st.InFlight = append(st.InFlight, v1alpha1.InFlightEviction{
			Namespace: pod.Namespace, Pod: pod.Name, PodUID: pod.UID,
			OwnerKind: o.Kind, OwnerName: o.Name, OwnerUID: o.UID, Time: metav1.NewTime(s.now),
		})
		// The record goes first: if this write conflicts, nothing is evicted.
		if err := s.save(ctx); err != nil {
			return err
		}
		err := s.r.Client.SubResource("eviction").Create(ctx, pod, &policyv1.Eviction{
			ObjectMeta:    metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
			DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}},
		})
		if err != nil {
			st.InFlight = st.InFlight[:len(st.InFlight)-1]
			refused++
			continue
		}
		busy[o.UID] = true
		s.r.Recorder.Eventf(s.p, corev1.EventTypeNormal, "Evicted", "evicted Pod %s/%s", pod.Namespace, pod.Name)
	}
	// shortcut: at most maxAttempts evictions per reconcile, so more than that many refused Pods in one namespace delay the rest; upgrade when PDB-heavy clusters show it.
	if attempts > 0 {
		st.Blocked = int32(refused)
	}
	return nil
}

// resolve settles the in-flight records and looks for pull errors.
func (s *pass) resolve(ctx context.Context) error {
	var keep []v1alpha1.InFlightEviction
	for i := range s.p.Status.InFlight {
		rec := &s.p.Status.InFlight[i]
		drop, err := s.settled(ctx, rec)
		if err != nil {
			return err
		}
		if !drop && !s.failed(rec.Namespace) {
			keep = append(keep, *rec)
		}
	}
	s.p.Status.InFlight = keep

	timeout := s.p.Spec.Rollout.ReadyTimeout.Duration
	for i := range s.pods {
		pod := &s.pods[i]
		if pod.DeletionTimestamp != nil || !runsTarget(s.p, pod) || scheduledAt(pod).IsZero() || s.now.Sub(scheduledAt(pod)) < timeout {
			continue
		}
		statuses, _ := s.swapped(pod)
		for _, cs := range statuses {
			if w := cs.State.Waiting; w != nil && slices.Contains(pullErrors, w.Reason) {
				s.fail(pod.Namespace, pod.Name, fmt.Sprintf("container %s waits on %s", cs.Name, w.Reason))
			}
		}
	}
	return nil
}

// settled reports whether the record is done (or void) and fails the namespace when the replacement does not come up.
func (s *pass) settled(ctx context.Context, rec *v1alpha1.InFlightEviction) (bool, error) {
	timeout := s.p.Spec.Rollout.ReadyTimeout.Duration
	var repl *corev1.Pod
	for i := range s.pods {
		pod := &s.pods[i]
		if pod.Namespace != rec.Namespace {
			continue
		}
		if pod.UID == rec.PodUID {
			if pod.DeletionTimestamp != nil && rec.OwnerKind == "StatefulSet" {
				rec.Time = metav1.NewTime(s.now) // it recreates the Pod only after this one is gone, so the wait for one starts then
			}
			return pod.DeletionTimestamp == nil, nil // still there without a deletionTimestamp: the eviction never happened
		}
		// Pod creationTimestamp has one-second resolution.
		if o := metav1.GetControllerOf(pod); o != nil && o.UID == rec.OwnerUID && pod.CreationTimestamp.Unix() >= rec.Time.Unix() &&
			(repl == nil || pod.CreationTimestamp.Before(&repl.CreationTimestamp)) {
			repl = pod
		}
	}
	if repl != nil {
		if !runsTarget(s.p, repl) {
			return true, nil // the stall check reports it
		}
		_, ready := s.swapped(repl)
		at := scheduledAt(repl)
		if ready {
			return true, nil
		}
		if !at.IsZero() && s.now.Sub(at) >= timeout {
			s.fail(rec.Namespace, repl.Name, fmt.Sprintf("replacement not ready %s after it was scheduled", timeout))
			return true, nil
		}
		return false, nil
	}
	// shortcut: the old Pod's end is taken to be the eviction time (StatefulSets restamp it above), so a slow termination under another owner shortens this wait; upgrade if that fires falsely.
	if s.now.Sub(rec.Time.Time) < timeout {
		return false, nil
	}
	owner, err := s.owner(ctx, rec.Namespace, rec.OwnerKind, rec.OwnerName)
	if err != nil {
		return false, err
	}
	if owner != nil && short(owner) {
		s.fail(rec.Namespace, rec.Pod, fmt.Sprintf("%s %s has no replacement for %s", rec.OwnerKind, rec.OwnerName, timeout))
	}
	return true, nil
}

// cleanup deletes (not evicts) the unready patched Pods of failed namespaces so their owners recreate them on the source.
func (s *pass) cleanup(ctx context.Context) error {
	for i := range s.pods {
		pod := &s.pods[i]
		if _, ok := pod.Annotations[annotationPrefix+s.p.Name]; !ok || pod.DeletionTimestamp != nil || !s.failed(pod.Namespace) ||
			controllerOf(pod) == nil || !runsTarget(s.p, pod) || podReady(pod) {
			continue
		}
		err := s.r.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID})
		if client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}
