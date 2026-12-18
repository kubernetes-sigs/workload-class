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

package controller

import (
	"context"
	"strings"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func TestPlacementPluginCondition(t *testing.T) {
	testCases := []struct {
		name           string
		wc             *workloadsv1alpha1.WorkloadClass
		wantNil        bool
		wantStatus     metav1.ConditionStatus
		wantReason     string
		wantMessageSub string
		wantGen        int64
	}{
		{
			name: "no_infrastructure_profile_ref_returns_nil",
			wc: &workloadsv1alpha1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "wc-no-ref",
					Namespace:  "default",
					Generation: 1,
				},
			},
			wantNil: true,
		},
		{
			name: "infrastructure_profile_ref_with_no_existing_condition_returns_plugin_pending",
			wc: &workloadsv1alpha1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "wc-pending",
					Namespace:  "default",
					Generation: 2,
				},
				Spec: workloadsv1alpha1.WorkloadClassSpec{
					InfrastructureProfileRef: &workloadsv1alpha1.InfrastructureProfileReference{
						Group: "workloads.x-k8s.io",
						Kind:  "GKESpotPlacementPolicy",
						Name:  "gke-t2d-spot",
					},
				},
			},
			wantNil:        false,
			wantStatus:     metav1.ConditionFalse,
			wantReason:     workloadsv1alpha1.ReasonPluginPending,
			wantMessageSub: "Waiting for plugin controller to reconcile GKESpotPlacementPolicy",
			wantGen:        2,
		},
		{
			name: "existing_condition_matching_generation_is_preserved",
			wc: &workloadsv1alpha1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "wc-attached",
					Namespace:  "default",
					Generation: 3,
				},
				Spec: workloadsv1alpha1.WorkloadClassSpec{
					InfrastructureProfileRef: &workloadsv1alpha1.InfrastructureProfileReference{
						Group: "workloads.x-k8s.io",
						Kind:  "GKESpotPlacementPolicy",
						Name:  "gke-t2d-spot",
					},
				},
				Status: workloadsv1alpha1.WorkloadClassStatus{
					Conditions: []metav1.Condition{
						{
							Type:               workloadsv1alpha1.ConditionTypePlacementPluginAttached,
							Status:             metav1.ConditionTrue,
							Reason:             workloadsv1alpha1.ReasonProfileResolved,
							Message:            "GKESpotPlacementPolicy gke-t2d-spot attached",
							ObservedGeneration: 3,
						},
					},
				},
			},
			wantNil:        false,
			wantStatus:     metav1.ConditionTrue,
			wantReason:     workloadsv1alpha1.ReasonProfileResolved,
			wantMessageSub: "GKESpotPlacementPolicy gke-t2d-spot attached",
			wantGen:        3,
		},
		{
			name: "existing_condition_with_stale_generation_resets_to_plugin_pending",
			wc: &workloadsv1alpha1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "wc-stale-gen",
					Namespace:  "default",
					Generation: 4,
				},
				Spec: workloadsv1alpha1.WorkloadClassSpec{
					InfrastructureProfileRef: &workloadsv1alpha1.InfrastructureProfileReference{
						Group: "workloads.x-k8s.io",
						Kind:  "GKESpotPlacementPolicy",
						Name:  "gke-t2d-spot",
					},
				},
				Status: workloadsv1alpha1.WorkloadClassStatus{
					Conditions: []metav1.Condition{
						{
							Type:               workloadsv1alpha1.ConditionTypePlacementPluginAttached,
							Status:             metav1.ConditionTrue,
							Reason:             workloadsv1alpha1.ReasonProfileResolved,
							Message:            "GKESpotPlacementPolicy gke-t2d-spot attached",
							ObservedGeneration: 3,
						},
					},
				},
			},
			wantNil:        false,
			wantStatus:     metav1.ConditionFalse,
			wantReason:     workloadsv1alpha1.ReasonPluginPending,
			wantMessageSub: "Waiting for plugin controller to reconcile GKESpotPlacementPolicy",
			wantGen:        4,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := placementPluginCondition(tc.wc)
			if tc.wantNil {
				if got != nil {
					t.Fatalf("placementPluginCondition() = %+v, want nil", got)
				}
				return
			}
			if got == nil {
				t.Fatal("placementPluginCondition() = nil, want non-nil condition")
			}
			if got.Type != workloadsv1alpha1.ConditionTypePlacementPluginAttached {
				t.Errorf("got Type = %q, want %q", got.Type, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
			}
			if got.Status != tc.wantStatus {
				t.Errorf("got Status = %q, want %q", got.Status, tc.wantStatus)
			}
			if got.Reason != tc.wantReason {
				t.Errorf("got Reason = %q, want %q", got.Reason, tc.wantReason)
			}
			if !strings.Contains(got.Message, tc.wantMessageSub) {
				t.Errorf("got Message = %q, want substring %q", got.Message, tc.wantMessageSub)
			}
			if got.ObservedGeneration != tc.wantGen {
				t.Errorf("got ObservedGeneration = %d, want %d", got.ObservedGeneration, tc.wantGen)
			}
		})
	}
}

func TestPlacementValidatedCondition(t *testing.T) {
	spotRef := &workloadsv1alpha1.InfrastructureProfileReference{
		Group: workloadsv1alpha1.GroupVersion.Group,
		Kind:  workloadsv1alpha1.GKESpotPlacementPolicyKind,
		Name:  "spot",
	}
	guardrail := func(raw string) workloadsv1alpha1.WorkloadClassGuardrail {
		return workloadsv1alpha1.WorkloadClassGuardrail{
			ObjectMeta: metav1.ObjectMeta{Name: "g"},
			Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Constraints: workloadsv1alpha1.Constraints{
					Placement: []workloadsv1alpha1.PluginConstraint{{
						Name:       workloadsv1alpha1.PluginNameGKESpotPlacement,
						Parameters: &apiextensionsv1.JSON{Raw: []byte(raw)},
					}},
				},
			},
		}
	}
	attached := &metav1.Condition{Type: workloadsv1alpha1.ConditionTypePlacementPluginAttached, Status: metav1.ConditionTrue}
	pending := &metav1.Condition{
		Type:    workloadsv1alpha1.ConditionTypePlacementPluginAttached,
		Status:  metav1.ConditionFalse,
		Reason:  workloadsv1alpha1.ReasonPluginPending,
		Message: "Waiting for plugin controller to reconcile GKESpotPlacementPolicy",
	}

	testCases := []struct {
		name        string
		spec        workloadsv1alpha1.WorkloadClassSpec
		guardrails  []workloadsv1alpha1.WorkloadClassGuardrail
		pluginCond  *metav1.Condition
		wantNil     bool
		wantStatus  metav1.ConditionStatus
		wantReason  string
		wantMessage string
	}{
		{
			name:       "no_placement_configuration_returns_nil",
			guardrails: []workloadsv1alpha1.WorkloadClassGuardrail{guardrail(`{"enforcementMode":"Allowed"}`)},
			wantNil:    true,
		},
		{
			name:        "required_guardrail_without_capacity_strategy_fails",
			guardrails:  []workloadsv1alpha1.WorkloadClassGuardrail{guardrail(`{"enforcementMode":"Required"}`)},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  workloadsv1alpha1.ReasonValidationFailed,
			wantMessage: "capacityStrategy is required when guardrail enforcementMode is Required",
		},
		{
			name:        "capacity_strategy_without_guardrails_reports_no_guardrails",
			spec:        workloadsv1alpha1.WorkloadClassSpec{CapacityStrategy: &workloadsv1alpha1.CapacityStrategy{}},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  workloadsv1alpha1.ReasonNoGuardrails,
			wantMessage: noGuardrailsMsg,
		},
		{
			name:        "compliant_capacity_strategy_with_attached_plugin_passes",
			spec:        workloadsv1alpha1.WorkloadClassSpec{CapacityStrategy: &workloadsv1alpha1.CapacityStrategy{SpotRatio: "80%"}, InfrastructureProfileRef: spotRef},
			guardrails:  []workloadsv1alpha1.WorkloadClassGuardrail{guardrail(`{"minSpotRatio":"50%"}`)},
			pluginCond:  attached,
			wantStatus:  metav1.ConditionTrue,
			wantReason:  workloadsv1alpha1.ReasonValidationPassed,
			wantMessage: validationPassedMsg,
		},
		{
			name:        "unattached_plugin_fails",
			spec:        workloadsv1alpha1.WorkloadClassSpec{CapacityStrategy: &workloadsv1alpha1.CapacityStrategy{}, InfrastructureProfileRef: spotRef},
			guardrails:  []workloadsv1alpha1.WorkloadClassGuardrail{guardrail(`{}`)},
			pluginCond:  pending,
			wantStatus:  metav1.ConditionFalse,
			wantReason:  workloadsv1alpha1.ReasonValidationFailed,
			wantMessage: placementUnattachedMsg + ": Waiting for plugin controller to reconcile GKESpotPlacementPolicy",
		},
		{
			name:        "unattached_plugin_appends_to_capacity_violations",
			spec:        workloadsv1alpha1.WorkloadClassSpec{CapacityStrategy: &workloadsv1alpha1.CapacityStrategy{SpotRatio: "10%"}, InfrastructureProfileRef: spotRef},
			guardrails:  []workloadsv1alpha1.WorkloadClassGuardrail{guardrail(`{"minSpotRatio":"50%"}`)},
			pluginCond:  pending,
			wantStatus:  metav1.ConditionFalse,
			wantReason:  workloadsv1alpha1.ReasonValidationFailed,
			wantMessage: "spotRatio 10% is less than guardrail minSpotRatio 50%; " + placementUnattachedMsg + ": Waiting for plugin controller to reconcile GKESpotPlacementPolicy",
		},
		{
			name: "invalid_pod_selector_fails",
			spec: workloadsv1alpha1.WorkloadClassSpec{
				PodSelector:      &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: "Bogus"}}},
				CapacityStrategy: &workloadsv1alpha1.CapacityStrategy{},
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  workloadsv1alpha1.ReasonValidationFailed,
			wantMessage: "`podSelector` must be a valid label selector",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			wc := &workloadsv1alpha1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{Name: "wc", Namespace: "default", Generation: 2},
				Spec:       tc.spec,
			}
			got := placementValidatedCondition(context.Background(), wc, tc.guardrails, tc.pluginCond)
			if tc.wantNil {
				if got != nil {
					t.Fatalf("placementValidatedCondition() = %+v, want nil", got)
				}
				return
			}
			if got == nil {
				t.Fatal("placementValidatedCondition() = nil, want a condition")
			}
			if got.Type != workloadsv1alpha1.ConditionTypePlacementValidated || got.ObservedGeneration != 2 {
				t.Errorf("got Type = %q, ObservedGeneration = %d", got.Type, got.ObservedGeneration)
			}
			if got.Status != tc.wantStatus || got.Reason != tc.wantReason {
				t.Errorf("got %s/%s, want %s/%s", got.Status, got.Reason, tc.wantStatus, tc.wantReason)
			}
			if !strings.HasPrefix(got.Message, tc.wantMessage) {
				t.Errorf("got Message = %q, want prefix %q", got.Message, tc.wantMessage)
			}
		})
	}
}

var _ = Describe("WorkloadClass placement status", func() {
	const namespace = "default"

	It("keeps conditions written concurrently by the placement plugin controller", func() {
		wc := &workloadsv1alpha1.WorkloadClass{
			ObjectMeta: metav1.ObjectMeta{Name: "placement-status", Namespace: namespace},
			Spec: workloadsv1alpha1.WorkloadClassSpec{
				PodSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"app": "placement-status"}},
				CapacityStrategy: &workloadsv1alpha1.CapacityStrategy{},
				InfrastructureProfileRef: &workloadsv1alpha1.InfrastructureProfileReference{
					Group: workloadsv1alpha1.GroupVersion.Group,
					Kind:  workloadsv1alpha1.GKESpotPlacementPolicyKind,
					Name:  "spot",
				},
			},
		}
		Expect(k8sClient.Create(ctx, wc)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, wc))).To(Succeed()) })
		key := client.ObjectKeyFromObject(wc)

		By("reporting PluginPending until the plugin attaches")
		r := &WorkloadClassReconciler{Client: k8sClient, APIReader: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, key, wc)).To(Succeed())
		attachedCond := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
		Expect(attachedCond).NotTo(BeNil())
		Expect(attachedCond.Reason).To(Equal(workloadsv1alpha1.ReasonPluginPending))
		Expect(meta.IsStatusConditionFalse(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementValidated)).To(BeTrue())
		// The stale copy also lacks the Validated condition, so that the reconcile below writes the status with a stale
		// resourceVersion and has to retry on the conflict.
		stale := wc.DeepCopy()
		meta.RemoveStatusCondition(&stale.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)

		By("attaching the plugin and reporting InFallback, as the placement plugin controllers do")
		meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
			Type: workloadsv1alpha1.ConditionTypePlacementPluginAttached, Status: metav1.ConditionTrue,
			Reason: workloadsv1alpha1.ReasonProfileResolved, Message: "attached", ObservedGeneration: wc.Generation,
		})
		meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
			Type: workloadsv1alpha1.ConditionTypeInFallback, Status: metav1.ConditionTrue,
			Reason: workloadsv1alpha1.ReasonFallbackActive, Message: "fallback", ObservedGeneration: wc.Generation,
		})
		Expect(k8sClient.Status().Update(ctx, wc)).To(Succeed())

		By("reconciling from a stale cache that has not seen the plugin conditions")
		live := &countingReader{Reader: k8sClient}
		r = &WorkloadClassReconciler{Client: &staleCacheClient{Client: k8sClient, stale: []client.Object{stale}}, APIReader: live, Scheme: k8sClient.Scheme()}
		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(live.gets).To(Equal(1))

		Expect(k8sClient.Get(ctx, key, wc)).To(Succeed())
		Expect(meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback)).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)).To(BeTrue())
		placementCond := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementValidated)
		Expect(placementCond).NotTo(BeNil())
		Expect(placementCond.Status).To(Equal(metav1.ConditionTrue))
		Expect(placementCond.Reason).To(Equal(workloadsv1alpha1.ReasonNoGuardrails))
	})
})
