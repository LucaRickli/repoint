package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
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
	"k8s.io/client-go/tools/events"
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
	cleanupWindow    = 10 * time.Minute
	maxAttempts      = 10
	requeue          = 10 * time.Second
	verifyTimeout    = 30 * time.Second
	verifyRetry      = time.Minute
	listTimeout      = 10 * time.Second
)

// ownerAPIVersion lists the controller owners whose Pods are evicted.
var ownerAPIVersion = map[string]string{"ReplicaSet": "apps/v1", "StatefulSet": "apps/v1", "DaemonSet": "apps/v1", "ReplicationController": "v1"}

var pullErrors = []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName"}

type Reconciler struct {
	Client   client.Client // cached: Pods, TrustedSigners
	Reader   client.Reader // live: ImagePatches, owners, evicted Pods
	Recorder events.EventRecorder
	Now      func() time.Time
	Verify   func(ctx context.Context, target string, signer v1alpha1.TrustedSignerSpec) error

	untrustedAt map[types.UID]time.Time // last failed verification per ImagePatch; one reconcile worker, so no lock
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
	all    []v1alpha1.ImagePatch // every ImagePatch; p points into it
	now    time.Time
	pods   []corev1.Pod
	owners map[string]client.Object // live owners read in this pass; nil when not readable
	saved  v1alpha1.ImagePatchStatus
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var all v1alpha1.ImagePatchList
	// Live, so that the other patches' in-flight records are current when evict() checks them.
	if err := r.Reader.List(ctx, &all); err != nil {
		return ctrl.Result{}, err
	}
	maps.DeleteFunc(r.untrustedAt, func(uid types.UID, _ time.Time) bool {
		return !slices.ContainsFunc(all.Items, func(q v1alpha1.ImagePatch) bool { return q.UID == uid })
	})
	i := slices.IndexFunc(all.Items, func(q v1alpha1.ImagePatch) bool { return q.Name == req.Name })
	if i < 0 {
		return ctrl.Result{}, nil
	}
	p := &all.Items[i]
	s := &pass{r: r, p: p, all: all.Items, now: r.Now(), owners: map[string]client.Object{}, saved: *p.Status.DeepCopy()}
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
	if err := s.activate(ctx, blockedBy); err != nil {
		return err
	}
	if !meta.IsStatusConditionTrue(s.p.Status.Conditions, "Active") {
		meta.RemoveStatusCondition(&s.p.Status.Conditions, "Swapping")
		s.p.Status.InFlight = nil // nothing settles them while inactive, and they would keep their owners busy for every other patch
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

// activate sets the Active condition; a new generation restarts the activation time, drops a signedBy for another target
// and, unless paused, clears failedNamespaces. Other edits keep signedBy, which names the target it vouched for.
func (s *pass) activate(ctx context.Context, blockedBy string) error {
	p := s.p
	if old := meta.FindStatusCondition(p.Status.Conditions, "Active"); old == nil || old.ObservedGeneration != p.Generation {
		if !p.Spec.Paused {
			p.Status.FailedNamespaces = nil
		}
		if by := p.Status.SignedBy; by != nil && by.Target != p.Spec.Target {
			p.Status.SignedBy = nil // trust() does not run in Conflict
		}
		meta.RemoveStatusCondition(&p.Status.Conditions, "Active")
	}
	c := metav1.Condition{
		Type: "Active", Status: metav1.ConditionTrue, Reason: "Activated",
		ObservedGeneration: p.Generation, LastTransitionTime: metav1.NewTime(s.now),
	}
	if blockedBy != "" {
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, "Conflict", "conflicts with "+blockedBy
	} else if why, err := s.trust(ctx); err != nil {
		return err
	} else if why != "" {
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, "Untrusted", why
	}
	if meta.SetStatusCondition(&p.Status.Conditions, c) && c.Reason == "Untrusted" {
		s.r.Recorder.Eventf(p, nil, corev1.EventTypeWarning, "Untrusted", "Verify", "%s", c.Message)
	}
	return nil
}

// trust sets signedBy and returns why no TrustedSigner vouches for the target, or "" when one does or none exists.
func (s *pass) trust(ctx context.Context) (string, error) {
	p, r := s.p, s.r
	var signers v1alpha1.TrustedSignerList
	lctx, cancel := context.WithTimeout(ctx, listTimeout) // a cache that never syncs, as without list RBAC, blocks until ctx ends
	err := r.Client.List(lctx, &signers)
	cancel()
	if err != nil {
		return "", err // never "no signers", which would switch verification off
	}
	if len(signers.Items) == 0 { // signers being deleted count, so deleting the last one does not switch verification off early
		p.Status.SignedBy = nil
		return "", nil
	}
	if by := p.Status.SignedBy; by != nil && slices.ContainsFunc(signers.Items, func(t v1alpha1.TrustedSigner) bool {
		return by.Target == p.Spec.Target && t.UID == by.UID && t.Generation == by.Generation && t.DeletionTimestamp == nil
	}) {
		return "", nil
	}
	p.Status.SignedBy = nil
	// Only an Untrusted condition of this generation waits: activate dropped older ones, and anything else must not stay active.
	if c := meta.FindStatusCondition(p.Status.Conditions, "Active"); c != nil && c.Reason == "Untrusted" && s.now.Sub(r.untrustedAt[p.UID]) < verifyRetry {
		return c.Message, nil
	}
	// Key signers first: a keyless one may spend the whole timeout waiting for the Sigstore root.
	slices.SortFunc(signers.Items, func(a, b v1alpha1.TrustedSigner) int {
		if (a.Spec.Keyless == nil) != (b.Spec.Keyless == nil) {
			if a.Spec.Keyless == nil {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	// shortcut: verification runs in the single reconcile worker, so an unreachable registry delays every other patch by up to 30s per unverified patch per minute; move it to its own goroutine when that hurts.
	vctx, cancel := context.WithTimeout(ctx, verifyTimeout)
	defer cancel()
	var errs []string
	for _, t := range signers.Items {
		if t.DeletionTimestamp != nil {
			errs = append(errs, t.Name+": being deleted")
			continue
		}
		err := r.Verify(vctx, p.Spec.Target, t.Spec)
		if err == nil {
			p.Status.SignedBy = &v1alpha1.SignedBy{Target: p.Spec.Target, Name: t.Name, UID: t.UID, Generation: t.Generation}
			delete(r.untrustedAt, p.UID)
			return "", nil
		}
		errs = append(errs, t.Name+": "+err.Error())
	}
	if r.untrustedAt == nil {
		r.untrustedAt = map[types.UID]time.Time{}
	}
	r.untrustedAt[p.UID] = s.now
	msg := strings.Join(strings.Fields(strings.Join(errs, "; ")), " ") // one line
	if len(msg) > 1000 {
		msg = strings.ToValidUTF8(msg[:1000], "") // an Event note holds at most 1kB
	}
	return msg, nil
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
	// Without deep copies: the pass never mutates a listed Pod (sorting moves shallow copies in this slice only).
	if err := s.r.Client.List(ctx, &list, client.UnsafeDisableDeepCopy); err != nil {
		return err
	}
	s.pods = list.Items
	sort.Slice(s.pods, func(i, j int) bool {
		return s.pods[i].Namespace+"/"+s.pods[i].Name < s.pods[j].Namespace+"/"+s.pods[j].Name
	})
	s.resolve(ctx)
	cands := s.count(ctx)
	act := meta.FindStatusCondition(s.p.Status.Conditions, "Active").LastTransitionTime.Time
	if s.p.Spec.Paused || s.now.Sub(act) < settleTime {
		meta.RemoveStatusCondition(&s.p.Status.Conditions, "Swapping")
		return nil
	}
	if c := meta.FindStatusCondition(s.p.Status.Conditions, "Swapping"); c != nil && c.Status == metav1.ConditionFalse && s.now.Sub(c.LastTransitionTime.Time) < stallWindow {
		return nil // a replacement came back unswapped (see settled), so the policy may not be swapping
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
		s.r.Recorder.Eventf(s.p, nil, corev1.EventTypeWarning, reason, "Stall", "%s", msg)
	}
}

func (s *pass) failed(ns string) bool {
	return slices.ContainsFunc(s.p.Status.FailedNamespaces, func(f v1alpha1.FailedNamespace) bool { return f.Name == ns })
}

func (s *pass) fail(ns, pod, reason string) {
	if s.failed(ns) {
		return
	}
	s.p.Status.FailedNamespaces = append(s.p.Status.FailedNamespaces, v1alpha1.FailedNamespace{Name: ns, Pod: pod, Reason: reason, Time: metav1.NewTime(s.now)})
	s.r.Recorder.Eventf(s.p, nil, corev1.EventTypeWarning, "NamespaceFailed", "FailNamespace", "namespace %s: %s", ns, reason)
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
	st := &s.p.Status
	// Owners with an eviction in flight under any ImagePatch, or with a Pod still going away.
	// Keyed with the namespace, so a Pod forged in one namespace cannot keep another namespace's owner busy.
	busy := map[string]bool{}
	key := func(ns string, uid types.UID) string { return ns + "/" + string(uid) }
	for _, q := range s.all {
		for _, rec := range q.Status.InFlight {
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
		if len(st.InFlight) >= int(s.p.Spec.Rollout.MaxConcurrent) || attempts >= maxAttempts {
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
		s.r.Recorder.Eventf(s.p, nil, corev1.EventTypeNormal, "Evicted", "Evict", "evicted Pod %s/%s", pod.Namespace, pod.Name)
	}
	// shortcut: at most maxAttempts evictions per reconcile, so more than that many refused Pods in one namespace delay the rest; upgrade when PDB-heavy clusters show it.
	if attempts > 0 {
		st.Blocked = int32(refused)
	}
	return nil
}

// resolve settles the in-flight records and looks for pull errors.
func (s *pass) resolve(ctx context.Context) {
	var keep []v1alpha1.InFlightEviction
	for i := range s.p.Status.InFlight {
		rec := &s.p.Status.InFlight[i]
		if !s.failed(rec.Namespace) && !s.settled(ctx, rec) {
			keep = append(keep, *rec)
		}
	}
	s.p.Status.InFlight = keep

	timeout := s.p.Spec.Rollout.ReadyTimeout.Duration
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
}

// settled reports whether the record is done (or void) and fails the namespace when the replacement does not come up.
func (s *pass) settled(ctx context.Context, rec *v1alpha1.InFlightEviction) bool {
	timeout := s.p.Spec.Rollout.ReadyTimeout.Duration
	if i := slices.IndexFunc(s.pods, func(pod corev1.Pod) bool { return pod.UID == rec.PodUID }); i >= 0 {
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
				meta.RemoveStatusCondition(&s.p.Status.Conditions, "Swapping") // new evidence restarts the stall window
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
	for _, f := range s.p.Status.FailedNamespaces {
		recent[f.Name] = s.now.Sub(f.Time.Time) < cleanupWindow
	}
	for i := range s.pods {
		pod := &s.pods[i]
		if _, ok := pod.Annotations[annotationPrefix+s.p.Name]; !ok || pod.DeletionTimestamp != nil || !recent[pod.Namespace] ||
			controllerOf(pod) == nil || !runsTarget(s.p, pod) || podReady(pod) {
			continue
		}
		if err := s.r.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); client.IgnoreNotFound(err) != nil {
			ctrl.LoggerFrom(ctx).Error(err, "deleting Pod", "namespace", pod.Namespace, "pod", pod.Name)
		}
	}
}
