package controller

import (
	"context"
	"errors"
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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

const (
	annotationPrefix = "repoint.rickli.dev/"
	settleTime       = 30 * time.Second // the admission policy's informer may lag behind the Active condition
	stallWindow      = 10 * time.Minute
	cleanupWindow    = 10 * time.Minute
	maxAttempts      = 10
	requeue          = 10 * time.Second
)

// ownerAPIVersion lists the controller owners whose Pods are evicted.
var ownerAPIVersion = map[string]string{"ReplicaSet": "apps/v1", "StatefulSet": "apps/v1", "DaemonSet": "apps/v1", "ReplicationController": "v1"}

var pullErrors = []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName", "SignatureValidationFailed"} // the last is a runtime signature policy refusing the image

type Reconciler struct {
	Client   client.Client // cached: Pods, ReplicaSets
	Reader   client.Reader // live: patches, owners, evicted Pods
	Recorder events.EventRecorder
	Now      func() time.Time
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Our own status writes must not trigger a reconcile, or a refused eviction would loop.
	changed := builder.WithPredicates(predicate.GenerationChangedPredicate{})
	// One controller, so one worker, for both kinds: evict() reads the other patches' in-flight records, so no two reconciles may overlap.
	// Metadata only for ImagePatches: a typed cache never syncs past one status that Go cannot decode (see Reconcile).
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ClusterImagePatch{}, changed).
		Watches(&v1alpha1.ImagePatch{}, &handler.EnqueueRequestForObject{}, changed, builder.OnlyMetadata).
		Complete(r)
}

// patch is a ClusterImagePatch or an ImagePatch as the rollout sees it.
type patch struct {
	*metav1.ObjectMeta
	obj        client.Object // for status writes and events
	spec       *v1alpha1.ImagePatchSpec
	status     *v1alpha1.ImagePatchStatus
	namespaces []string // empty means every namespace that is not excluded
	cluster    bool
}

func view(obj client.Object) *patch {
	switch o := obj.(type) {
	case *v1alpha1.ClusterImagePatch:
		return &patch{ObjectMeta: &o.ObjectMeta, obj: o, spec: &o.Spec.ImagePatchSpec, status: &o.Status, namespaces: o.Spec.Namespaces, cluster: true}
	case *v1alpha1.ImagePatch:
		return &patch{ObjectMeta: &o.ObjectMeta, obj: o, spec: &o.Spec, status: &o.Status, namespaces: []string{o.Namespace}}
	}
	panic(fmt.Sprintf("%T is not a patch", obj))
}

func (p *patch) String() string {
	if p.cluster {
		return "ClusterImagePatch " + p.Name
	}
	return "ImagePatch " + p.Namespace + "/" + p.Name
}

// confine drops the records of an ImagePatch that name another namespace: where the repoint-status policy is missing, whoever
// controls its namespace can write its status.
func (p *patch) confine() {
	if p.cluster {
		return
	}
	p.status.InFlight = slices.DeleteFunc(p.status.InFlight, func(rec v1alpha1.InFlightEviction) bool { return rec.Namespace != p.Namespace })
	p.status.FailedNamespaces = slices.DeleteFunc(p.status.FailedNamespaces, func(f v1alpha1.FailedNamespace) bool { return f.Name != p.Namespace })
}

// pass is the state of one reconcile.
type pass struct {
	r      *Reconciler
	p      *patch
	all    []*patch // every patch of both kinds; p is one of them
	now    time.Time
	pods   []corev1.Pod
	owners map[string]client.Object // live owners read in this pass; nil when not readable
	saved  v1alpha1.ImagePatchStatus
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var cluster v1alpha1.ClusterImagePatchList
	// Decoded one by one: where the repoint-status policy is missing, whoever controls a namespace can store an ImagePatch status
	// time that the API server accepts and Go cannot parse.
	var namespaced unstructured.UnstructuredList
	namespaced.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("ImagePatchList"))
	// Live, so that the other patches' in-flight records are current when evict() checks them.
	if err := r.Reader.List(ctx, &cluster); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.Reader.List(ctx, &namespaced); err != nil {
		return ctrl.Result{}, err
	}
	var all []*patch
	for i := range cluster.Items {
		all = append(all, view(&cluster.Items[i]))
	}
	for _, u := range namespaced.Items {
		if u.GetNamespace() == "" {
			continue // served by a cluster-scoped CRD, so not ours to write: confine() would drop its records and save() write that back
		}
		o := &v1alpha1.ImagePatch{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, o); err != nil {
			if u.GetNamespace() == req.Namespace && u.GetName() == req.Name {
				return ctrl.Result{}, err
			}
			continue // its own reconcile reports it
		}
		all = append(all, view(o))
	}
	// A ClusterImagePatch has no namespace, so the request's namespace tells the kinds apart.
	i := slices.IndexFunc(all, func(q *patch) bool { return q.Namespace == req.Namespace && q.Name == req.Name })
	if i < 0 {
		return ctrl.Result{}, nil
	}
	p := all[i]
	s := &pass{r: r, p: p, all: all, now: r.Now(), owners: map[string]client.Object{}, saved: *p.status.DeepCopy()}
	for _, q := range all {
		q.confine() // after saved, so that the next save drops the records from the stored status too
	}
	// shortcut: the 10s poll replaces Pod watches, so a rollout step takes up to 10s; upgrade when that is too slow.
	if err := s.run(ctx, blocker(all, p)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

// blocker returns the earlier active patch that p conflicts with, or "". Every ClusterImagePatch comes before every ImagePatch,
// so an ImagePatch never blocks one.
func blocker(all []*patch, p *patch) string {
	sorted := slices.SortedFunc(slices.Values(all), func(a, b *patch) int {
		if a.cluster != b.cluster {
			if a.cluster {
				return -1
			}
			return 1
		}
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})
	var active []*patch
	for _, q := range sorted {
		var by *patch
		for _, a := range active {
			// The images first: the scope test is the costly one.
			if (matchesSource(a.spec.Source, q.spec.Source) || matchesSource(q.spec.Source, a.spec.Source) ||
				matchesSource(q.spec.Target, a.spec.Source) || matchesSource(a.spec.Target, q.spec.Source)) && overlap(a, q) {
				by = a
				break
			}
		}
		if q == p {
			if by == nil {
				return ""
			}
			return by.String()
		}
		if by == nil {
			active = append(active, q)
		}
	}
	return ""
}

// overlap reports whether both patches can match Pods of one namespace.
func overlap(a, b *patch) bool {
	return len(a.namespaces) == 0 || len(b.namespaces) == 0 || slices.ContainsFunc(a.namespaces, func(ns string) bool { return slices.Contains(b.namespaces, ns) })
}

func (s *pass) run(ctx context.Context, blockedBy string) error {
	s.activate(blockedBy)
	if blockedBy != "" {
		meta.RemoveStatusCondition(&s.p.status.Conditions, "Swapping")
		s.p.status.InFlight = nil // nothing settles them while inactive, and they would keep their owners busy for every other patch
		return s.save(ctx)
	}
	if err := s.rollout(ctx); err != nil {
		return err
	}
	if err := s.save(ctx); err != nil {
		return err
	}
	s.cleanup(ctx)
	return nil
}

// activate sets the Active condition; a new generation restarts the activation time and, unless paused, clears failedNamespaces.
func (s *pass) activate(blockedBy string) {
	p := s.p
	c := metav1.Condition{
		Type: "Active", Status: metav1.ConditionTrue, Reason: "Activated",
		ObservedGeneration: p.Generation, LastTransitionTime: metav1.NewTime(s.now),
	}
	if blockedBy != "" {
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, "Conflict", "conflicts with "+blockedBy
	}
	if old := meta.FindStatusCondition(p.status.Conditions, "Active"); old == nil || old.ObservedGeneration != p.Generation {
		if !p.spec.Paused {
			p.status.FailedNamespaces = nil
		}
		meta.RemoveStatusCondition(&p.status.Conditions, "Active")
	}
	meta.SetStatusCondition(&p.status.Conditions, c)
}

func (s *pass) save(ctx context.Context) error {
	if equality.Semantic.DeepEqual(s.saved, *s.p.status) {
		return nil
	}
	if err := s.r.Client.Status().Update(ctx, s.p.obj); err != nil {
		return err
	}
	s.saved = *s.p.status.DeepCopy()
	return nil
}

func (s *pass) rollout(ctx context.Context) error {
	var list corev1.PodList
	// Without deep copies: the pass never mutates a listed Pod (sorting moves shallow copies in this slice only).
	if err := s.r.Client.List(ctx, &list, client.UnsafeDisableDeepCopy); err != nil {
		return err
	}
	s.pods = list.Items
	sort.Slice(s.pods, func(i, j int) bool {
		return s.pods[i].Namespace+"/"+s.pods[i].Name < s.pods[j].Namespace+"/"+s.pods[j].Name
	})
	var rss appsv1.ReplicaSetList
	// shortcut: this caches every ReplicaSet with its template; strip the templates in a cache transform when memory matters.
	lctx, cancel := context.WithTimeout(ctx, requeue) // the first List waits for the informer to sync, forever without list RBAC
	err := s.r.Client.List(lctx, &rss, client.UnsafeDisableDeepCopy)
	cancel()
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "listing ReplicaSets; denied Pod creations go unnoticed")
	}
	s.resolve(ctx, rss.Items)
	cands := s.count(ctx)
	act := meta.FindStatusCondition(s.p.status.Conditions, "Active").LastTransitionTime.Time
	if s.p.spec.Paused || s.now.Sub(act) < settleTime {
		meta.RemoveStatusCondition(&s.p.status.Conditions, "Swapping")
		return nil
	}
	if c := meta.FindStatusCondition(s.p.status.Conditions, "Swapping"); c != nil && c.Status == metav1.ConditionFalse && s.now.Sub(c.LastTransitionTime.Time) < stallWindow {
		return nil // a replacement came back unswapped (see settled), so the policy may not be swapping
	}
	s.setSwapping(metav1.ConditionTrue, "Swapping", "")
	return s.evict(ctx, cands)
}

func (s *pass) setSwapping(status metav1.ConditionStatus, reason, msg string) {
	changed := meta.SetStatusCondition(&s.p.status.Conditions, metav1.Condition{
		Type: "Swapping", Status: status, Reason: reason, Message: msg,
		ObservedGeneration: s.p.Generation, LastTransitionTime: metav1.NewTime(s.now),
	})
	if changed && status == metav1.ConditionFalse {
		s.r.Recorder.Eventf(s.p.obj, nil, corev1.EventTypeWarning, reason, "Stall", "%s", msg)
	}
}

func (s *pass) failed(ns string) bool {
	return slices.ContainsFunc(s.p.status.FailedNamespaces, func(f v1alpha1.FailedNamespace) bool { return f.Name == ns })
}

func (s *pass) fail(ns, pod, reason string) {
	if s.failed(ns) {
		return
	}
	s.p.status.FailedNamespaces = append(s.p.status.FailedNamespaces, v1alpha1.FailedNamespace{Name: ns, Pod: pod, Reason: reason, Time: metav1.NewTime(s.now)})
	s.r.Recorder.Eventf(s.p.obj, nil, corev1.EventTypeWarning, "NamespaceFailed", "FailNamespace", "namespace %s: %s", ns, reason)
}

// runsTarget is Matches with the target as source: same scope, other image.
func runsTarget(p *patch, pod *corev1.Pod) bool {
	spec := *p.spec
	spec.Source = p.spec.Target
	q := *p
	q.spec = &spec
	return Matches(&q, pod)
}

func podReady(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodRunning && slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

// swapped returns the statuses of the containers (and init containers) that run the target.
func (s *pass) swapped(pod *corev1.Pod) (statuses []corev1.ContainerStatus, ready bool) {
	names := map[string]bool{}
	for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		if c.Image == s.p.spec.Target {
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

// deletionRequested is when the Pod's deletion was requested, on the API server's clock, which also stamps the replacement's creationTimestamp.
func deletionRequested(pod *corev1.Pod) metav1.Time {
	return metav1.NewTime(pod.DeletionTimestamp.Add(-time.Duration(ptr.Deref(pod.DeletionGracePeriodSeconds, 0)) * time.Second))
}

func controllerOf(pod *corev1.Pod) *metav1.OwnerReference {
	if o := metav1.GetControllerOf(pod); o != nil && ownerAPIVersion[o.Kind] == o.APIVersion {
		return o
	}
	return nil
}

// owner reads a controller owner live; nil when it cannot be read, since anyone who creates Pods can forge the reference.
func (s *pass) owner(ctx context.Context, ns, kind, name string) client.Object {
	key := ns + "/" + kind + "/" + name
	if o, ok := s.owners[key]; ok {
		return o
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
	default:
		return nil
	}
	if err := s.r.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, o); err != nil {
		if !apierrors.IsNotFound(err) {
			ctrl.LoggerFrom(ctx).Error(err, "reading owner", "namespace", ns, "kind", kind, "name", name)
		}
		o = nil
	}
	s.owners[key] = o
	return o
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
func (s *pass) evictable(ctx context.Context, pod *corev1.Pod) bool {
	o := controllerOf(pod)
	if o == nil {
		return false
	}
	if o.Kind != "StatefulSet" && o.Kind != "DaemonSet" {
		return true
	}
	// shortcut: one live read per StatefulSet or DaemonSet per reconcile; upgrade when clusters have thousands of them.
	switch owner := s.owner(ctx, pod.Namespace, o.Kind, o.Name).(type) {
	case *appsv1.StatefulSet:
		return pod.Labels["controller-revision-hash"] == owner.Status.UpdateRevision
	case *appsv1.DaemonSet:
		// A misscheduled Pod sits on a node the DaemonSet no longer targets, so it would not be recreated.
		return owner.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType && owner.Status.NumberMisscheduled == 0
	}
	return false
}

// count fills the counters and returns the Pods that may be evicted now.
func (s *pass) count(ctx context.Context) []*corev1.Pod {
	st := s.p.status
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
		switch {
		case !s.evictable(ctx, pod):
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
	return cands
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
	st := s.p.status
	// Owners with an eviction in flight under any patch, or with a Pod still going away.
	// Keyed with the namespace, so a Pod forged in one namespace cannot keep another namespace's owner busy.
	busy := map[string]bool{}
	key := func(ns string, uid types.UID) string { return ns + "/" + string(uid) }
	for _, q := range s.all {
		for _, rec := range q.status.InFlight {
			busy[key(rec.Namespace, rec.OwnerUID)] = true
		}
	}
	for i := range s.pods {
		if o := metav1.GetControllerOf(&s.pods[i]); o != nil && s.pods[i].DeletionTimestamp != nil {
			busy[key(s.pods[i].Namespace, o.UID)] = true
		}
	}
	attempts, refused := 0, 0
	for _, pod := range roundRobin(cands, st.LastNamespace) {
		o := controllerOf(pod)
		if len(st.InFlight) >= int(s.p.spec.Rollout.MaxConcurrent) || attempts >= maxAttempts {
			break
		}
		if busy[key(pod.Namespace, o.UID)] {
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
		var refusal apierrors.APIStatus
		if errors.As(err, &refusal) && !apierrors.IsTimeout(err) && !apierrors.IsServerTimeout(err) {
			st.InFlight = st.InFlight[:len(st.InFlight)-1]
			refused++
			continue
		}
		if err != nil {
			// No answer, or a timeout: the Pod may be evicted, so keep the record; settled() voids it if the Pod stays.
			ctrl.LoggerFrom(ctx).Error(err, "evicting Pod", "namespace", pod.Namespace, "pod", pod.Name)
			break
		}
		busy[key(pod.Namespace, o.UID)] = true
		// shortcut: a Pod already gone keeps the operator's time, so clock skew can hide its replacement; upgrade if Pods with terminationGracePeriodSeconds 0 are rolled.
		var live corev1.Pod
		if err := s.r.Reader.Get(ctx, client.ObjectKeyFromObject(pod), &live); err == nil && live.DeletionTimestamp != nil {
			st.InFlight[len(st.InFlight)-1].Time = deletionRequested(&live)
		}
		s.r.Recorder.Eventf(s.p.obj, nil, corev1.EventTypeNormal, "Evicted", "Evict", "evicted Pod %s/%s", pod.Namespace, pod.Name)
	}
	// shortcut: at most maxAttempts evictions per reconcile, so more than that many refused Pods in one namespace delay the rest; upgrade when PDB-heavy clusters show it.
	if attempts > 0 {
		st.Blocked = int32(refused)
	}
	return nil
}

// resolve settles the in-flight records and looks for pull errors and for Pod creations that admission denied.
func (s *pass) resolve(ctx context.Context, rss []appsv1.ReplicaSet) {
	var keep []v1alpha1.InFlightEviction
	for i := range s.p.status.InFlight {
		rec := &s.p.status.InFlight[i]
		if !s.failed(rec.Namespace) && !s.settled(ctx, rec) {
			keep = append(keep, *rec)
		}
	}
	s.p.status.InFlight = keep

	timeout := s.p.spec.Rollout.ReadyTimeout.Duration
	for i := range s.pods {
		pod := &s.pods[i]
		if pod.DeletionTimestamp != nil || !runsTarget(s.p, pod) || s.now.Sub(pod.CreationTimestamp.Time) < timeout {
			continue
		}
		statuses, _ := s.swapped(pod)
		for _, cs := range statuses {
			// Only a container that never ran: a registry blip on a patched Pod that once ran says nothing about the target.
			if w := cs.State.Waiting; w != nil && slices.Contains(pullErrors, w.Reason) && cs.RestartCount == 0 && cs.LastTerminationState.Terminated == nil {
				s.fail(pod.Namespace, pod.Name, fmt.Sprintf("container %s waits on %s", cs.Name, w.Reason))
			}
		}
	}

	// A denied creation leaves no Pod, only the ReplicaSet's ReplicaFailure; a message that names the target is certain at once.
	for i := range rss {
		rs := &rss[i]
		template := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: rs.Namespace, Labels: rs.Spec.Template.Labels}, Spec: rs.Spec.Template.Spec}
		if s.failed(rs.Namespace) || !Matches(s.p, template) {
			continue
		}
		for _, c := range rs.Status.Conditions {
			// The condition is not refreshed while failures go on, so an older one counts from this version's activation.
			since := c.LastTransitionTime.Time
			if act := meta.FindStatusCondition(s.p.status.Conditions, "Active").LastTransitionTime.Time; act.After(since) {
				since = act
			}
			if c.Type == appsv1.ReplicaSetReplicaFailure && c.Status == corev1.ConditionTrue && c.Reason == "FailedCreate" &&
				(strings.Contains(c.Message, s.p.spec.Target) || s.now.Sub(since) >= timeout) {
				reason := strings.Join(strings.Fields(fmt.Sprintf("ReplicaSet %s cannot create Pods: %s", rs.Name, c.Message)), " ")
				if len(reason) > 500 {
					reason = strings.ToValidUTF8(reason[:500], "")
				}
				s.fail(rs.Namespace, "", reason) // no Pod exists
			}
		}
	}
}

// settled reports whether the record is done (or void) and fails the namespace when the replacement does not come up.
func (s *pass) settled(ctx context.Context, rec *v1alpha1.InFlightEviction) bool {
	timeout := s.p.spec.Rollout.ReadyTimeout.Duration
	// The namespace too: an ImagePatch status may name the UID of a Pod elsewhere.
	if i := slices.IndexFunc(s.pods, func(pod corev1.Pod) bool { return pod.Namespace == rec.Namespace && pod.UID == rec.PodUID }); i >= 0 {
		old := &s.pods[i]
		switch {
		case old.DeletionTimestamp == nil:
			return s.now.Sub(rec.Time.Time) >= time.Minute // the eviction never happened, unless the cache lags behind it
		case rec.OwnerKind == "StatefulSet":
			rec.Time = metav1.NewTime(s.now) // it recreates the Pod only after this one is gone, so the wait for one starts then
		default:
			rec.Time = deletionRequested(old) // as evict() sets it, in case that save failed or the eviction got no answer
		}
		if rec.OwnerKind == "StatefulSet" || rec.OwnerKind == "DaemonSet" {
			// They replace the Pod only once it is gone: one stuck terminating frees the slot after readyTimeout, without a verdict.
			return s.now.After(old.DeletionTimestamp.Add(timeout))
		}
	}
	var repl *corev1.Pod
	for i := range s.pods {
		pod := &s.pods[i]
		o := metav1.GetControllerOf(pod)
		if pod.Namespace != rec.Namespace || pod.UID == rec.PodUID || o == nil || o.UID != rec.OwnerUID {
			continue
		}
		isRepl := pod.Name == rec.Pod // a StatefulSet recreates the Pod under its name
		if rec.OwnerKind != "StatefulSet" {
			// shortcut: one-second resolution, so a sibling created in the eviction's second can pass for the replacement; upgrade if scale-ups during rollouts show it.
			isRepl = pod.CreationTimestamp.Unix() >= rec.Time.Unix()
		}
		if isRepl && (repl == nil || pod.CreationTimestamp.Before(&repl.CreationTimestamp)) {
			repl = pod
		}
	}
	if repl != nil {
		if Matches(s.p, repl) {
			if repl.Generation == 1 { // created on the source: an image edited in place bumps the generation
				meta.RemoveStatusCondition(&s.p.status.Conditions, "Swapping") // new evidence restarts the stall window
				s.setSwapping(metav1.ConditionFalse, "PolicyNotApplied", fmt.Sprintf("replacement Pod %s/%s was not swapped", repl.Namespace, repl.Name))
			}
			return true
		}
		if _, ready := s.swapped(repl); ready || !runsTarget(s.p, repl) {
			return true // ready, or out of scope (such as after label drift)
		}
		if s.now.Sub(repl.CreationTimestamp.Time) >= timeout {
			s.fail(rec.Namespace, repl.Name, fmt.Sprintf("replacement not ready %s after it was created", timeout))
			return true
		}
		return false
	}
	// shortcut: for owners other than StatefulSets the wait counts from the eviction on the API server's clock, so a slow termination or clock skew shortens it; upgrade if that fires falsely.
	if s.now.Sub(rec.Time.Time) < timeout {
		return false
	}
	if owner := s.owner(ctx, rec.Namespace, rec.OwnerKind, rec.OwnerName); owner != nil && short(owner) {
		s.fail(rec.Namespace, rec.Pod, fmt.Sprintf("%s %s has no replacement for %s", rec.OwnerKind, rec.OwnerName, timeout))
	}
	return true
}

// cleanup deletes (not evicts) the unready patched Pods of failed namespaces so their owners recreate them on the source.
func (s *pass) cleanup(ctx context.Context) {
	recent := map[string]bool{} // later, an unready patched Pod is more likely a healthy one blipping than a broken target
	for _, f := range s.p.status.FailedNamespaces {
		recent[f.Name] = s.now.Sub(f.Time.Time) < cleanupWindow
	}
	annotation := annotationPrefix + s.p.Name
	if s.p.cluster {
		annotation = "cluster." + annotation // the policies write different keys because names of the two kinds can collide
	}
	for i := range s.pods {
		pod := &s.pods[i]
		if _, ok := pod.Annotations[annotation]; !ok || pod.DeletionTimestamp != nil || !recent[pod.Namespace] ||
			controllerOf(pod) == nil || !runsTarget(s.p, pod) || podReady(pod) {
			continue
		}
		if err := s.r.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); client.IgnoreNotFound(err) != nil {
			ctrl.LoggerFrom(ctx).Error(err, "deleting Pod", "namespace", pod.Namespace, "pod", pod.Name)
		}
	}
}
