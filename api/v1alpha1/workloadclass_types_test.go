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
	"encoding/json"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestAddToScheme(t *testing.T) {
	s := runtime.NewScheme()
	if err := AddToScheme(s); err != nil {
		t.Fatalf("AddToScheme failed: %v", err)
	}

	if GroupVersion.Group != "workloads.x-k8s.io" || GroupVersion.Version != "v1alpha1" {
		t.Errorf("unexpected GroupVersion: %v", GroupVersion)
	}

	if EnforcedWorkloadClassLabel != "workloads.x-k8s.io/enforced-class" {
		t.Errorf("unexpected EnforcedWorkloadClassLabel: %s", EnforcedWorkloadClassLabel)
	}

	if ReasonSelectorOverlap != "SelectorOverlap" {
		t.Errorf("unexpected ReasonSelectorOverlap: %s", ReasonSelectorOverlap)
	}

	if ConditionTypeSelectorSupported != "SelectorSupported" {
		t.Errorf("unexpected ConditionTypeSelectorSupported: %s", ConditionTypeSelectorSupported)
	}
	if ReasonSelectorScoped != "Scoped" || ReasonSelectorClusterWide != "ClusterWide" {
		t.Errorf("unexpected selector reasons: %s, %s", ReasonSelectorScoped, ReasonSelectorClusterWide)
	}
	if ConditionTypeEmergencyOverrideActive != "EmergencyOverrideActive" {
		t.Errorf("unexpected ConditionTypeEmergencyOverrideActive: %s", ConditionTypeEmergencyOverrideActive)
	}
	if ReasonClusterEmergencyOverride != "ClusterEmergencyOverride" ||
		ReasonWorkloadClassEmergencyOverride != "WorkloadClassEmergencyOverride" ||
		ReasonNoEmergencyOverride != "NoEmergencyOverride" {
		t.Errorf("unexpected emergency override reasons: %s, %s, %s",
			ReasonClusterEmergencyOverride, ReasonWorkloadClassEmergencyOverride, ReasonNoEmergencyOverride)
	}

	for _, obj := range []runtime.Object{
		&WorkloadClass{},
		&WorkloadClassList{},
		&WorkloadClassGuardrail{},
		&WorkloadClassGuardrailList{},
	} {
		gvks, _, err := s.ObjectKinds(obj)
		if err != nil {
			t.Fatalf("ObjectKinds(%T) failed: %v", obj, err)
		}
		if len(gvks) == 0 {
			t.Errorf("expected at least one GVK registered for %T", obj)
		}
	}
}

func TestWorkloadClassDeepCopy(t *testing.T) {
	now := metav1.NewTime(time.Now())
	orig := &WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "critical-batch",
			Namespace: "sample",
		},
		Spec: WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"role": "batch-processor"},
			},
			DisruptionPolicy: DisruptionPolicy{
				AllowedDisruptionWindows: []DisruptionWindow{
					{
						Name:       "weekend-maintenance",
						DaysOfWeek: []string{"Saturday", "Sunday"},
						TimeZone:   "America/Toronto",
						StartTime:  "00:00",
						EndTime:    "04:00",
					},
				},
				AllowedDisruptionsOutsideOfWindow: []Subject{
					{
						Kind:      "ServiceAccount",
						Name:      "vpa-updater",
						Namespace: "kube-system",
					},
				},
				MaxNonDisruptionDurationDays:    1,
				MinInitialRunDurationDays:       2,
				GraceTerminationDurationSeconds: 30,
				EmergencyOverride:               false,
			},
		},
		Status: WorkloadClassStatus{
			MaintenanceReadiness: ReadinessReady,
			LastDisruptionTime:   &now,
			Conditions: []metav1.Condition{
				{
					Type:   ConditionTypeValidated,
					Status: metav1.ConditionTrue,
					Reason: ReasonValidationPassed,
				},
			},
		},
	}

	copied := orig.DeepCopy()
	if copied == nil {
		t.Fatal("DeepCopy returned nil")
	}

	copied.Spec.DisruptionPolicy.AllowedDisruptionWindows[0].DaysOfWeek[0] = "Monday"
	if orig.Spec.DisruptionPolicy.AllowedDisruptionWindows[0].DaysOfWeek[0] != "Saturday" {
		t.Error("modifying copied DaysOfWeek mutated original")
	}

	copied.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow[0].Name = "changed"
	if orig.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow[0].Name != "vpa-updater" {
		t.Error("modifying copied AllowedDisruptionsOutsideOfWindow mutated original")
	}

	copied.Status.Conditions[0].Reason = ReasonValidationFailed
	if orig.Status.Conditions[0].Reason != ReasonValidationPassed {
		t.Error("modifying copied Conditions mutated original")
	}

	if obj := orig.DeepCopyObject(); obj == nil {
		t.Error("DeepCopyObject returned nil")
	}

	list := &WorkloadClassList{Items: []WorkloadClass{*orig}}
	listCopy := list.DeepCopy()
	listCopy.Items[0].Name = "mutated"
	if list.Items[0].Name != "critical-batch" {
		t.Error("modifying copied WorkloadClassList mutated original")
	}
	if obj := list.DeepCopyObject(); obj == nil {
		t.Error("WorkloadClassList.DeepCopyObject returned nil")
	}
}

func TestWorkloadClassGuardrailDeepCopy(t *testing.T) {
	matched := int32(3)
	orig := &WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{
			Name: "default",
		},
		Spec: WorkloadClassGuardrailSpec{
			Selector: &GuardrailSelector{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "performance"},
				},
			},
			Contact: "perf-platform@example.com",
			Constraints: Constraints{
				Disruption: Disruption{
					DaysOfWeek:                       []string{"Saturday", "Sunday"},
					MaxAllowedWindows:                2,
					MaxNonDisruptionDurationDays:     30,
					EnforcedDisruptionTimeoutSeconds: 600,
					EmergencyOverride:                false,
				},
			},
		},
		Status: WorkloadClassGuardrailStatus{
			MatchedWorkloadClasses: &matched,
			Conditions: []metav1.Condition{
				{
					Type:   ConditionTypeSelectorSupported,
					Status: metav1.ConditionTrue,
					Reason: ReasonSelectorScoped,
				},
			},
		},
	}

	copied := orig.DeepCopy()
	if copied == nil {
		t.Fatal("DeepCopy returned nil")
	}

	copied.Spec.Selector.NamespaceSelector.MatchLabels["tier"] = "standard"
	if orig.Spec.Selector.NamespaceSelector.MatchLabels["tier"] != "performance" {
		t.Error("modifying copied Selector.NamespaceSelector.MatchLabels mutated original")
	}

	*copied.Status.MatchedWorkloadClasses = 99
	if *orig.Status.MatchedWorkloadClasses != 3 {
		t.Error("modifying copied MatchedWorkloadClasses mutated original")
	}

	copied.Spec.Constraints.Disruption.DaysOfWeek[0] = "Friday"
	if orig.Spec.Constraints.Disruption.DaysOfWeek[0] != "Saturday" {
		t.Error("modifying copied DaysOfWeek mutated original")
	}

	copied.Status.Conditions[0].Status = metav1.ConditionFalse
	if orig.Status.Conditions[0].Status != metav1.ConditionTrue {
		t.Error("modifying copied Conditions mutated original")
	}

	if obj := orig.DeepCopyObject(); obj == nil {
		t.Error("DeepCopyObject returned nil")
	}

	list := &WorkloadClassGuardrailList{Items: []WorkloadClassGuardrail{*orig}}
	listCopy := list.DeepCopy()
	listCopy.Items[0].Name = "mutated"
	if list.Items[0].Name != "default" {
		t.Error("modifying copied WorkloadClassGuardrailList mutated original")
	}
	if obj := list.DeepCopyObject(); obj == nil {
		t.Error("WorkloadClassGuardrailList.DeepCopyObject returned nil")
	}
}

func TestWorkloadClassGuardrailJSONRoundTrip(t *testing.T) {
	matched := int32(0)
	orig := &WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: "perf-tier"},
		Spec: WorkloadClassGuardrailSpec{
			Selector: &GuardrailSelector{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "performance"},
					MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "env", Operator: metav1.LabelSelectorOpIn, Values: []string{"prod"}},
					},
				},
			},
			Contact: "perf-platform@example.com",
			Constraints: Constraints{
				Disruption: Disruption{
					DaysOfWeek:                   []string{"Monday", "Tuesday"},
					MaxAllowedWindows:            1,
					MaxNonDisruptionDurationDays: 14,
				},
			},
		},
		Status: WorkloadClassGuardrailStatus{
			MatchedWorkloadClasses: &matched,
		},
	}

	raw, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	var decoded WorkloadClassGuardrail
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}

	if decoded.Spec.Contact != orig.Spec.Contact {
		t.Errorf("Contact = %q, want %q", decoded.Spec.Contact, orig.Spec.Contact)
	}
	if decoded.Spec.Selector == nil || decoded.Spec.Selector.NamespaceSelector == nil {
		t.Fatal("decoded Selector.NamespaceSelector is nil")
	}
	if got := decoded.Spec.Selector.NamespaceSelector.MatchLabels["tier"]; got != "performance" {
		t.Errorf("MatchLabels[tier] = %q, want performance", got)
	}
	if decoded.Status.MatchedWorkloadClasses == nil || *decoded.Status.MatchedWorkloadClasses != 0 {
		t.Errorf("MatchedWorkloadClasses = %v, want pointer to 0", decoded.Status.MatchedWorkloadClasses)
	}
}
