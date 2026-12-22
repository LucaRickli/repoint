package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

// staleClient lists ImagePatches from a snapshot, as a read that another status write overtook.
type staleClient struct {
	client.Client
	snap *v1alpha1.ImagePatchList
}

func (c staleClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if l, ok := list.(*v1alpha1.ImagePatchList); ok {
		c.snap.DeepCopyInto(l)
		return nil
	}
	return c.Client.List(ctx, list, opts...)
}

// The record is written before the eviction; when that write conflicts nothing is evicted.
func TestStaleStatusEvictsNothing(t *testing.T) {
	g := newRig()
	ns := newNS(t, "lagging")
	running(t, ns, "a", own("ReplicaSet", "lagging-a"), nil, src("lagging"))
	newPatch(t, "lagging", rolloutSpec(1))
	g.step(t, "lagging")
	g.off = 31 * time.Second

	snap := &v1alpha1.ImagePatchList{}
	if err := k8s.List(ctx, snap); err != nil {
		t.Fatal(err)
	}
	p := getPatch(t, "lagging")
	p.Status.LastNamespace = "elsewhere" // someone wrote the status after the snapshot
	if err := k8s.Status().Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	g.r.Reader = staleClient{Client: k8s, snap: snap}
	if _, err := g.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "lagging"}}); !apierrors.IsConflict(err) {
		t.Fatalf("got %v, want a conflict", err)
	}
	if terminating(t, ns, "a") {
		t.Fatal("evicted although the record could not be written")
	}
	wantInFlight(t, getPatch(t, "lagging"))
}

// lostEviction is a client whose evictions get no answer from the API server.
type lostEviction struct{ client.Client }

func (c lostEviction) SubResource(sub string) client.SubResourceClient {
	return lostSubResource{c.Client.SubResource(sub)}
}

type lostSubResource struct{ client.SubResourceClient }

func (lostSubResource) Create(context.Context, client.Object, client.Object, ...client.SubResourceCreateOption) error {
	return errors.New("connection reset by peer")
}

// An eviction without an answer may have happened: its record is kept and nothing else is evicted in that pass.
func TestUnansweredEvictionKeepsRecord(t *testing.T) {
	g := newRig()
	ns := newNS(t, "unanswered")
	running(t, ns, "a", own("ReplicaSet", "unanswered-a"), nil, src("unanswered"))
	running(t, ns, "b", own("ReplicaSet", "unanswered-b"), nil, src("unanswered"))
	newPatch(t, "unanswered", rolloutSpec(2))
	g.step(t, "unanswered")
	g.off = 31 * time.Second
	g.r.Client = lostEviction{k8s}
	wantInFlight(t, g.step(t, "unanswered"), ns+"/a")
}
