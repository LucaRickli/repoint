// Package v1alpha1 contains the ClusterImagePatch and ImagePatch APIs.
// +kubebuilder:object:generate=true
// +groupName=repoint.rickli.dev
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

var (
	GroupVersion  = schema.GroupVersion{Group: "repoint.rickli.dev", Version: "v1alpha1"}
	SchemeBuilder = runtime.NewSchemeBuilder(func(s *runtime.Scheme) error {
		s.AddKnownTypes(GroupVersion, &ClusterImagePatch{}, &ClusterImagePatchList{}, &ImagePatch{}, &ImagePatchList{})
		metav1.AddToGroupVersion(s, GroupVersion)
		return nil
	})
	AddToScheme = SchemeBuilder.AddToScheme
)

// ClusterImagePatch replaces the image spec.source with spec.target in new Pods of the namespaces it lists and rolls running Pods.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Active",type=string,JSONPath=`.status.conditions[?(@.type=="Active")].status`
// +kubebuilder:printcolumn:name="Matching",type=integer,JSONPath=`.status.matching`
// +kubebuilder:printcolumn:name="Patched",type=integer,JSONPath=`.status.patched`
// +kubebuilder:printcolumn:name="Blocked",type=integer,JSONPath=`.status.blocked`
// +kubebuilder:printcolumn:name="Skipped",type=integer,JSONPath=`.status.skipped`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="name must be at most 63 characters because it becomes an annotation key"
type ClusterImagePatch struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ClusterImagePatchSpec `json:"spec"`
	Status ImagePatchStatus      `json:"status,omitzero"`
}

type ClusterImagePatchSpec struct {
	ImagePatchSpec `json:",inline"`

	// Namespaces limits the patch to these namespaces; empty means every namespace except repoint-system.
	// +kubebuilder:validation:items:XValidation:rule="!(self in ['repoint-system'])",message="this namespace is never patched"
	// +kubebuilder:validation:MaxItems=1000
	// +kubebuilder:validation:items:MaxLength=63
	// +optional
	Namespaces []string `json:"namespaces,omitempty"` // MaxItems and MaxLength keep the CEL rule within the CRD cost budget
}

// ImagePatch replaces the image spec.source with spec.target in new Pods of its own namespace and rolls running Pods.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Active",type=string,JSONPath=`.status.conditions[?(@.type=="Active")].status`
// +kubebuilder:printcolumn:name="Matching",type=integer,JSONPath=`.status.matching`
// +kubebuilder:printcolumn:name="Patched",type=integer,JSONPath=`.status.patched`
// +kubebuilder:printcolumn:name="Blocked",type=integer,JSONPath=`.status.blocked`
// +kubebuilder:printcolumn:name="Skipped",type=integer,JSONPath=`.status.skipped`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="name must be at most 63 characters because it becomes an annotation key"
type ImagePatch struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ImagePatchSpec   `json:"spec"`
	Status ImagePatchStatus `json:"status,omitzero"`
}

// +kubebuilder:validation:XValidation:rule="!(self.target == self.source || (!self.source.contains('@') && self.source.lastIndexOf(':') > self.source.lastIndexOf('/') && self.target.startsWith(self.source + '@sha256:')))",message="the target must not match the source"
type ImagePatchSpec struct {
	// Source is the image to replace, matched as the exact string written in the Pod spec; a source with a tag and no
	// digest also matches itself pinned to a digest (repo:tag@sha256:...).
	// +kubebuilder:validation:Pattern=`^\S+$`
	// +kubebuilder:validation:MaxLength=1024
	Source string `json:"source"` // MaxLength here and on Target bounds the admission policies' CEL work for each Pod created

	// Target is the replacement image, pinned by digest.
	// +kubebuilder:validation:Pattern=`^[\x21-\x3f\x41-\x7e]+@sha256:[a-f0-9]{64}$`
	// +kubebuilder:validation:MaxLength=1024
	Target string `json:"target"` // printable ASCII without @: RE2's \s misses Unicode spaces that Pod validation rejects after mutation

	// PodLabels limits the patch to Pods carrying all of these labels.
	// +optional
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// +kubebuilder:default={}
	// +optional
	Rollout Rollout `json:"rollout,omitzero"`

	// Paused stops evictions only; new Pods are still swapped.
	// +optional
	Paused bool `json:"paused,omitempty"`
}

type Rollout struct {
	// MaxConcurrent is the number of evictions whose replacement is not Ready yet.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxConcurrent int32 `json:"maxConcurrent,omitempty"` // status.inFlight holds up to this many records, so not above its MaxItems

	// ReadyTimeout is how long a swapped Pod may take to become Ready.
	// +kubebuilder:default="5m"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="readyTimeout must be a positive duration such as 5m"
	// +optional
	ReadyTimeout metav1.Duration `json:"readyTimeout,omitzero"`
}

type ImagePatchStatus struct {
	// Conditions: Active (reason Activated or Conflict), each with observedGeneration.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// FailedNamespaces are skipped by the admission policy until a new generation is observed.
	// +listType=map
	// +listMapKey=name
	// +optional
	FailedNamespaces []FailedNamespace `json:"failedNamespaces,omitempty"`

	// InFlight are evictions awaiting their replacement.
	// +kubebuilder:validation:MaxItems=100
	// +optional
	InFlight []InFlightEviction `json:"inFlight,omitempty"` // bounded: each record costs every pass a scan of all Pods, and without the repoint-status policy tenants write ImagePatch status

	// LastNamespace is the round-robin pointer of the rollout.
	// +optional
	LastNamespace string `json:"lastNamespace,omitempty"`

	// Matching counts Pods still on the source that the rollout will evict.
	// +optional
	Matching int32 `json:"matching"` // the counters have no omitempty so that kubectl shows 0 rather than a blank

	// Patched counts Pods running the target.
	// +optional
	Patched int32 `json:"patched"`

	// Blocked counts Pods whose eviction was refused.
	// +optional
	Blocked int32 `json:"blocked"`

	// Skipped counts matching Pods that are never evicted.
	// +optional
	Skipped int32 `json:"skipped"`
}

type FailedNamespace struct {
	Name   string      `json:"name"`
	Pod    string      `json:"pod"`
	Reason string      `json:"reason"`
	Time   metav1.Time `json:"time"`
}

type InFlightEviction struct {
	Namespace string      `json:"namespace"`
	Pod       string      `json:"pod"`
	PodUID    types.UID   `json:"podUID"`
	OwnerKind string      `json:"ownerKind"`
	OwnerName string      `json:"ownerName"`
	OwnerUID  types.UID   `json:"ownerUID"`
	Time      metav1.Time `json:"time"`
}

// +kubebuilder:object:root=true
type ClusterImagePatchList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ClusterImagePatch `json:"items"`
}

// +kubebuilder:object:root=true
type ImagePatchList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ImagePatch `json:"items"`
}
