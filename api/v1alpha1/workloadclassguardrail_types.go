/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// Constraints defines the guardrails for WorkloadClasses.
type Constraints struct {
	// Disruption defines the constraints within which WorkloadClasses can set disruption policies.
	Disruption Disruption `json:"disruption"`
}

// Disruption defines the constraints within which WorkloadClasses can set disruption policies.
type Disruption struct {
	// DaysOfWeek specifies days on which disruption can happen (Monday-Sunday).
	// +optional
	DaysOfWeek []string `json:"daysOfWeek,omitempty"`

	// MaxAllowedWindows sets the limit of how many windows workload owners can set.
	// This avoid complications where windows are too short or cases where there could be too many disruptions to workloads.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxAllowedWindows int32 `json:"maxAllowedWindows,omitempty"`

	// MaxNonDisruptionDurationDays is the limit for how long workload owners can go without having an open maintenance window.
	// +kubebuilder:validation:Minimum=1
	MaxNonDisruptionDurationDays int32 `json:"maxNonDisruptionDurationDays"`

	// EnforcedDisruptionTimeoutSeconds is the maximum time in seconds before a disruption is forced.
	// +optional
	// +kubebuilder:validation:Maximum=3600
	EnforcedDisruptionTimeoutSeconds int32 `json:"enforcedDisruptionTimeoutSeconds,omitempty"`

	// EmergencyOverride allows bypassing all constraints immediately.
	// +optional
	EmergencyOverride bool `json:"emergencyOverride,omitempty"`
}

// GuardrailSelector defines the scope of namespaces to which a WorkloadClassGuardrail applies.
// +kubebuilder:validation:MinProperties=1
type GuardrailSelector struct {
	// NamespaceSelector selects namespaces by their labels.
	// An empty label selector ({}) matches all namespaces.
	// +optional
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`
}

// WorkloadClassGuardrailSpec defines the desired state of WorkloadClassGuardrail
// +kubebuilder:validation:XValidation:rule="!has(self.selector) || !has(self.constraints.disruption.emergencyOverride) || !self.constraints.disruption.emergencyOverride",message="emergencyOverride is not supported on scoped guardrails. Use a cluster-wide guardrail, or set emergencyOverride on the affected WorkloadClasses."
type WorkloadClassGuardrailSpec struct {
	// Selector restricts which namespaces this guardrail applies to.
	// When unset, the guardrail applies cluster-wide.
	// +optional
	Selector *GuardrailSelector `json:"selector,omitempty"`

	// Contact is an optional team alias, email, or channel surfaced in WorkloadClass
	// violation messages so workload owners know who to contact without exposing guardrail names.
	// It must be a team alias or shared channel rather than a personal address.
	// +optional
	// +kubebuilder:validation:MaxLength=256
	Contact string `json:"contact,omitempty"`

	// Constraints defines the guardrails for WorkloadClasses.
	Constraints Constraints `json:"constraints"`
}

const (
	// ConditionTypeSelectorSupported indicates that the running controller understands
	// spec.selector on WorkloadClassGuardrail. Its Reason reports the effective scope
	// ("Scoped" or "ClusterWide") so admins can detect CRD/controller version skew.
	ConditionTypeSelectorSupported = "SelectorSupported"

	// ReasonSelectorScoped indicates that the guardrail has a selector and is enforced
	// only for matching namespaces.
	ReasonSelectorScoped = "Scoped"

	// ReasonSelectorClusterWide indicates that the guardrail has no selector and is
	// enforced cluster-wide.
	ReasonSelectorClusterWide = "ClusterWide"
)

// WorkloadClassGuardrailStatus defines the observed state of WorkloadClassGuardrail.
type WorkloadClassGuardrailStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// MatchedWorkloadClasses is the number of WorkloadClasses currently matched by this guardrail.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MatchedWorkloadClasses *int32 `json:"matchedWorkloadClasses,omitempty"`

	// For Kubernetes API conventions, see:
	// https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties

	// conditions represent the current state of the WorkloadClassGuardrail resource.
	// Each condition has a unique type and reflects the status of a specific aspect of the resource.
	//
	// Standard condition types include:
	// - "Available": the resource is fully functional
	// - "Progressing": the resource is being created or updated
	// - "Degraded": the resource failed to reach or maintain its desired state
	// - "SelectorSupported": the controller understands spec.selector (Reason: Scoped or ClusterWide)
	// - "EmergencyOverrideActive": a cluster-wide emergencyOverride is bypassing constraints
	//
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Matched",type="integer",JSONPath=".status.matchedWorkloadClasses",description="Number of WorkloadClasses matched by this guardrail"
// +kubebuilder:printcolumn:name="Overridden",type="string",JSONPath=".status.conditions[?(@.type=='EmergencyOverrideActive')].status",description="Whether an emergency override is active"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// WorkloadClassGuardrail is the Schema for the workloadclassguardrails API
type WorkloadClassGuardrail struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of WorkloadClassGuardrail
	// +required
	Spec WorkloadClassGuardrailSpec `json:"spec"`

	// status defines the observed state of WorkloadClassGuardrail
	// +optional
	Status WorkloadClassGuardrailStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// WorkloadClassGuardrailList contains a list of WorkloadClassGuardrail
type WorkloadClassGuardrailList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []WorkloadClassGuardrail `json:"items"`
}

func init() {
	SchemeBuilder.Register(&WorkloadClassGuardrail{}, &WorkloadClassGuardrailList{})
}
