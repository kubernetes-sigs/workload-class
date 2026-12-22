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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

var _ = Describe("GKESpotPlacementPolicy Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			policyName    = "test-spot-policy"
			wcName        = "test-wc-spot-ref"
			wcNamespace   = "default"
			guardrailName = "test-spot-guardrail"
		)

		ctx := context.Background()
		policyKey := types.NamespacedName{Name: policyName}
		wcKey := types.NamespacedName{Name: wcName, Namespace: wcNamespace}
		guardrailKey := types.NamespacedName{Name: guardrailName}

		var reconciler *GKESpotPlacementPolicyReconciler

		BeforeEach(func() {
			reconciler = &GKESpotPlacementPolicyReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			wc := &workloadsv1alpha1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wcName,
					Namespace: wcNamespace,
				},
				Spec: workloadsv1alpha1.WorkloadClassSpec{
					PodSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "spot-test"},
					},
					DisruptionPolicy: workloadsv1alpha1.DisruptionPolicy{
						MaxNonDisruptionDurationDays: 5,
					},
					InfrastructureProfileRef: &workloadsv1alpha1.InfrastructureProfileReference{
						Group: workloadsv1alpha1.GroupVersion.Group,
						Kind:  workloadsv1alpha1.GKESpotPlacementPolicyKind,
						Name:  policyName,
					},
				},
			}
			Expect(k8sClient.Create(ctx, wc)).To(Succeed())
		})

		AfterEach(func() {
			wc := &workloadsv1alpha1.WorkloadClass{}
			if err := k8sClient.Get(ctx, wcKey, wc); err == nil {
				Expect(k8sClient.Delete(ctx, wc)).To(Succeed())
			}

			policy := &workloadsv1alpha1.GKESpotPlacementPolicy{}
			if err := k8sClient.Get(ctx, policyKey, policy); err == nil {
				Expect(k8sClient.Delete(ctx, policy)).To(Succeed())
			}

			guardrail := &workloadsv1alpha1.WorkloadClassGuardrail{}
			if err := k8sClient.Get(ctx, guardrailKey, guardrail); err == nil {
				Expect(k8sClient.Delete(ctx, guardrail)).To(Succeed())
			}
		})

		It("should set PlacementPluginAttached=False on referencing WorkloadClasses when policy is not found", func() {
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: policyKey})
			Expect(err).NotTo(HaveOccurred())

			updatedWC := &workloadsv1alpha1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, wcKey, updatedWC)).To(Succeed())

			cond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(workloadsv1alpha1.ReasonPluginResolutionFailed))
			Expect(cond.Message).To(Equal("GKESpotPlacementPolicy 'test-spot-policy' not found"))
			Expect(cond.ObservedGeneration).To(Equal(updatedWC.Generation))
		})

		It("should validate policy with NoGuardrails and attach to referencing WorkloadClasses when no guardrails exist", func() {
			policy := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name: policyName,
				},
				Spec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
					Reversion: workloadsv1alpha1.SpotReversionPolicy{
						Action: workloadsv1alpha1.ActiveReversionAction,
					},
				},
			}
			Expect(k8sClient.Create(ctx, policy)).To(Succeed())

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: policyKey})
			Expect(err).NotTo(HaveOccurred())

			updatedPolicy := &workloadsv1alpha1.GKESpotPlacementPolicy{}
			Expect(k8sClient.Get(ctx, policyKey, updatedPolicy)).To(Succeed())
			policyCond := meta.FindStatusCondition(updatedPolicy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
			Expect(policyCond).NotTo(BeNil())
			Expect(policyCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(policyCond.Reason).To(Equal(workloadsv1alpha1.ReasonNoGuardrails))

			updatedWC := &workloadsv1alpha1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, wcKey, updatedWC)).To(Succeed())
			wcCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
			Expect(wcCond).NotTo(BeNil())
			Expect(wcCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(wcCond.Reason).To(Equal(workloadsv1alpha1.ReasonProfileResolved))
			Expect(wcCond.Message).To(Equal("GKESpotPlacementPolicy 'test-spot-policy' attached"))
		})

		It("should pass validation and attach when policy satisfies guardrail placement constraints", func() {
			guardrail := &workloadsv1alpha1.WorkloadClassGuardrail{
				ObjectMeta: metav1.ObjectMeta{
					Name: guardrailName,
				},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							MaxNonDisruptionDurationDays: 7,
						},
						Placement: []workloadsv1alpha1.PluginConstraint{
							{
								Name: workloadsv1alpha1.PluginNameGKESpotPlacement,
								Parameters: &apiextensionsv1.JSON{
									Raw: []byte(`{"enforcementMode":"Required","reversion":{"requiredReversionAction":"Active","maxFallbackDuration":"2h"}}`),
								},
							},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, guardrail)).To(Succeed())

			policy := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name: policyName,
				},
				Spec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
					Reversion: workloadsv1alpha1.SpotReversionPolicy{
						Action:                workloadsv1alpha1.ActiveReversionAction,
						MinDurationOnFallback: &metav1.Duration{Duration: 1 * time.Hour},
					},
				},
			}
			Expect(k8sClient.Create(ctx, policy)).To(Succeed())

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: policyKey})
			Expect(err).NotTo(HaveOccurred())

			updatedPolicy := &workloadsv1alpha1.GKESpotPlacementPolicy{}
			Expect(k8sClient.Get(ctx, policyKey, updatedPolicy)).To(Succeed())
			policyCond := meta.FindStatusCondition(updatedPolicy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
			Expect(policyCond).NotTo(BeNil())
			Expect(policyCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(policyCond.Reason).To(Equal(workloadsv1alpha1.ReasonValidationPassed))
			Expect(policyCond.Message).To(Equal("GKESpotPlacementPolicy adheres to all Guardrail constraints"))

			updatedWC := &workloadsv1alpha1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, wcKey, updatedWC)).To(Succeed())
			wcCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
			Expect(wcCond).NotTo(BeNil())
			Expect(wcCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(wcCond.Reason).To(Equal(workloadsv1alpha1.ReasonProfileResolved))
		})

		It("should fail validation and mark referencing WorkloadClasses as PluginResolutionFailed when policy violates guardrail placement constraints", func() {
			guardrail := &workloadsv1alpha1.WorkloadClassGuardrail{
				ObjectMeta: metav1.ObjectMeta{
					Name: guardrailName,
				},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							MaxNonDisruptionDurationDays: 7,
						},
						Placement: []workloadsv1alpha1.PluginConstraint{
							{
								Name: workloadsv1alpha1.PluginNameGKESpotPlacement,
								Parameters: &apiextensionsv1.JSON{
									Raw: []byte(`{"reversion":{"requiredReversionAction":"Active","maxFallbackDuration":"1h"}}`),
								},
							},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, guardrail)).To(Succeed())

			policy := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name: policyName,
				},
				Spec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
					Reversion: workloadsv1alpha1.SpotReversionPolicy{
						Action: workloadsv1alpha1.LazyReversionAction,
					},
				},
			}
			Expect(k8sClient.Create(ctx, policy)).To(Succeed())

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: policyKey})
			Expect(err).NotTo(HaveOccurred())

			updatedPolicy := &workloadsv1alpha1.GKESpotPlacementPolicy{}
			Expect(k8sClient.Get(ctx, policyKey, updatedPolicy)).To(Succeed())
			policyCond := meta.FindStatusCondition(updatedPolicy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
			Expect(policyCond).NotTo(BeNil())
			Expect(policyCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(policyCond.Reason).To(Equal(workloadsv1alpha1.ReasonValidationFailed))
			Expect(policyCond.Message).To(ContainSubstring("reversion action Lazy does not match guardrail requiredReversionAction Active"))

			updatedWC := &workloadsv1alpha1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, wcKey, updatedWC)).To(Succeed())
			wcCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
			Expect(wcCond).NotTo(BeNil())
			Expect(wcCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(wcCond.Reason).To(Equal(workloadsv1alpha1.ReasonPluginResolutionFailed))
			Expect(wcCond.Message).To(ContainSubstring("GKESpotPlacementPolicy 'test-spot-policy' is invalid"))
		})

		It("should enforce CRD schema validation on fallbackReservation", func() {
			emptyName := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "res-empty-name"},
				Spec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
					FallbackReservation: &workloadsv1alpha1.FallbackReservationPolicy{Name: ""},
				},
			}
			Expect(k8sClient.Create(ctx, emptyName)).To(HaveOccurred())

			validNoProject := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "res-valid-no-project"},
				Spec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
					FallbackReservation: &workloadsv1alpha1.FallbackReservationPolicy{Name: "res-1"},
				},
			}
			Expect(k8sClient.Create(ctx, validNoProject)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, validNoProject) })

			validWithProject := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "res-valid-with-project"},
				Spec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
					FallbackReservation: &workloadsv1alpha1.FallbackReservationPolicy{Name: "res-1", Project: "shared-host"},
				},
			}
			Expect(k8sClient.Create(ctx, validWithProject)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, validWithProject) })
		})

		It("should skip stale policy status update when spec generation changes concurrently", func() {
			policy := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: policyName},
				Spec:       workloadsv1alpha1.GKESpotPlacementPolicySpec{Reversion: workloadsv1alpha1.SpotReversionPolicy{Action: workloadsv1alpha1.ActiveReversionAction}},
			}
			Expect(k8sClient.Create(ctx, policy)).To(Succeed())
			stale := policy.DeepCopy()
			policy.Spec.Reversion.Action = workloadsv1alpha1.LazyReversionAction
			Expect(k8sClient.Update(ctx, policy)).To(Succeed())
			liveReader := &countingReader{Reader: k8sClient}
			r := &GKESpotPlacementPolicyReconciler{Client: &staleCacheClient{Client: k8sClient, stale: []client.Object{stale}}, APIReader: liveReader, Scheme: k8sClient.Scheme()}
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: policyKey})
			Expect(err).NotTo(HaveOccurred())
			Expect(liveReader.gets).To(Equal(1))
			updatedPolicy, updatedWC := &workloadsv1alpha1.GKESpotPlacementPolicy{}, &workloadsv1alpha1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, policyKey, updatedPolicy)).To(Succeed())
			Expect(k8sClient.Get(ctx, wcKey, updatedWC)).To(Succeed())
			Expect(updatedPolicy.Status.Conditions).To(BeEmpty())
			Expect(updatedWC.Status.Conditions).To(BeEmpty())
		})

		It("should not attach referencing WorkloadClasses when the policy is deleted after it is read", func() {
			policy := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: policyName},
				Spec:       workloadsv1alpha1.GKESpotPlacementPolicySpec{Reversion: workloadsv1alpha1.SpotReversionPolicy{Action: workloadsv1alpha1.ActiveReversionAction}},
			}
			Expect(k8sClient.Create(ctx, policy)).To(Succeed())
			Expect(k8sClient.Get(ctx, policyKey, policy)).To(Succeed())
			stale := policy.DeepCopy()
			Expect(k8sClient.Delete(ctx, policy)).To(Succeed())

			for name, c := range map[string]client.Client{
				// The status read in the retry loop observes the deletion.
				"status read": &staleOnceClient{Client: k8sClient, stale: []client.Object{stale}},
				// The status read is also stale, so the status update observes the deletion.
				"status update": &staleCacheClient{Client: k8sClient, stale: []client.Object{stale}},
			} {
				r := &GKESpotPlacementPolicyReconciler{Client: c, APIReader: k8sClient, Scheme: k8sClient.Scheme()}
				_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: policyKey})
				Expect(err).NotTo(HaveOccurred(), name)
				updatedWC := &workloadsv1alpha1.WorkloadClass{}
				Expect(k8sClient.Get(ctx, wcKey, updatedWC)).To(Succeed())
				Expect(updatedWC.Status.Conditions).To(BeEmpty(), name)
			}
		})

		It("should skip WorkloadClass status update when InfrastructureProfileRef changes concurrently", func() {
			staleWC := &workloadsv1alpha1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, wcKey, staleWC)).To(Succeed())
			liveWC := staleWC.DeepCopy()
			liveWC.Spec.InfrastructureProfileRef = nil
			Expect(k8sClient.Update(ctx, liveWC)).To(Succeed())
			liveReader := &countingReader{Reader: k8sClient}
			r := &GKESpotPlacementPolicyReconciler{Client: &staleCacheClient{Client: k8sClient, stale: []client.Object{staleWC}}, APIReader: liveReader, Scheme: k8sClient.Scheme()}
			Expect(r.updateWorkloadClassStatus(ctx, staleWC, statusOptions{
				Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonProfileResolved, Message: "attached",
			})).To(Succeed())
			Expect(liveReader.gets).To(Equal(1))
			updatedWC := &workloadsv1alpha1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, wcKey, updatedWC)).To(Succeed())
			Expect(updatedWC.Status.Conditions).To(BeEmpty())
		})

		It("should reject a GKESpotPlacementPolicy that combines customComputeClass and fallbackAllowedMachineFamilies", func() {
			policy := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name: "invalid-ccc-and-families",
				},
				Spec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
					CustomComputeClass:             "spot-first",
					FallbackAllowedMachineFamilies: []string{"e2"},
				},
			}
			err := k8sClient.Create(ctx, policy)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("fallbackAllowedMachineFamilies cannot be used with customComputeClass"))
		})

		It("should surface Validated=False for a legacy stored GKESpotPlacementPolicy combining customComputeClass and fallbackAllowedMachineFamilies", func() {
			legacy := &workloadsv1alpha1.GKESpotPlacementPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "legacy-both", Generation: 1},
				Spec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
					CustomComputeClass:             "spot-first",
					FallbackAllowedMachineFamilies: []string{"e2"},
				},
			}
			r := &GKESpotPlacementPolicyReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			cond, err := r.validateAgainstGuardrails(ctx, legacy)
			Expect(err).NotTo(HaveOccurred())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(workloadsv1alpha1.ReasonValidationFailed))
			Expect(cond.Message).To(ContainSubstring("fallbackAllowedMachineFamilies cannot be used with customComputeClass"))
		})
	})
})
