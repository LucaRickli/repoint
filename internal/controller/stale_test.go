package controller

import (
	"context"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

// staleClient lists ImagePatches from a snapshot, as a lagging cache would.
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
	g.r.Client = staleClient{Client: k8s, snap: snap}
	if _, err := g.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "lagging"}}); !apierrors.IsConflict(err) {
		t.Fatalf("got %v, want a conflict", err)
	}
	if terminating(t, ns, "a") {
		t.Fatal("evicted although the record could not be written")
	}
	wantInFlight(t, getPatch(t, "lagging"))
}
