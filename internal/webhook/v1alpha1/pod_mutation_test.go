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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

const (
	testNamespace  = "team-a"
	testWLCName    = "batch"
	testPolicyName = "spot-policy"
)

// newSpotPolicy returns a GKESpotPlacementPolicy that the GKESpotPlacementPolicy controller has validated.
func newSpotPolicy(spec workloadsv1alpha1.GKESpotPlacementPolicySpec) *workloadsv1alpha1.GKESpotPlacementPolicy {
	return &workloadsv1alpha1.GKESpotPlacementPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: testPolicyName},
		Spec:       spec,
		Status: workloadsv1alpha1.GKESpotPlacementPolicyStatus{Conditions: []metav1.Condition{{
			Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed,
		}}},
	}
}
func newIncomingPod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "batch-", Namespace: testNamespace, Labels: map[string]string{"app": "batch"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
}
func preferredTerms(pod *corev1.Pod) []corev1.PreferredSchedulingTerm {
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.NodeAffinity == nil {
		return nil
	}
	return pod.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution
}
func requiredTerms(pod *corev1.Pod) []corev1.NodeSelectorTerm {
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.NodeAffinity == nil ||
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return nil
	}
	return pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
}
func expectOnDemand(pod *corev1.Pod) {
	ExpectWithOffset(1, utils.IsPodTargetedForSpot(pod)).To(BeFalse())
	terms := requiredTerms(pod)
	ExpectWithOffset(1, terms).NotTo(BeEmpty())
	for _, t := range terms {
		ExpectWithOffset(1, t.MatchExpressions).To(ContainElement(spotDoesNotExist()))
	}
}

var _ = Describe("Pod mutation helpers", func() {
	Context("mutateForOnDemand", func() {
		It("strips Spot targeting, keeps other tolerations, and requires non-Spot nodes", func() {
			other := corev1.Toleration{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "batch", Effect: corev1.TaintEffectNoSchedule}
			pod := newIncomingPod()
			setNodeSelector(pod, SpotLabelKey, SpotLabelValue)
			pod.Spec.Tolerations = []corev1.Toleration{other}
			ensureSpotToleration(pod)

			mutateForOnDemand(pod)

			expectOnDemand(pod)
			Expect(pod.Spec.Tolerations).To(Equal([]corev1.Toleration{other}))
		})

		It("ANDs new terms with existing required terms instead of ORing them", func() {
			zoneA := corev1.NodeSelectorRequirement{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}
			zoneB := corev1.NodeSelectorRequirement{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"b"}}
			pod := newIncomingPod()
			pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{MatchExpressions: []corev1.NodeSelectorRequirement{zoneA}},
					{MatchExpressions: []corev1.NodeSelectorRequirement{zoneB}},
				}},
			}}

			mutateForOnDemand(pod)

			Expect(requiredTerms(pod)).To(Equal([]corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{zoneA, spotDoesNotExist()}},
				{MatchExpressions: []corev1.NodeSelectorRequirement{zoneB, spotDoesNotExist()}},
			}))
		})

		It("preserves pre-existing Pod ComputeClass and avoids gke-spot affinity", func() {
			pod := newIncomingPod()
			setNodeSelector(pod, ComputeClassLabelKey, "user-ccc")

			mutateForOnDemand(pod)

			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{ComputeClassLabelKey: "user-ccc"}))
			Expect(pod.Spec.Tolerations).To(ContainElement(corev1.Toleration{
				Key: ComputeClassLabelKey, Operator: corev1.TolerationOpEqual, Value: "user-ccc", Effect: corev1.TaintEffectNoSchedule,
			}))
			Expect(requiredTerms(pod)).To(Equal([]corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{provisioningSpotNotIn()}},
			}))
		})
	})

	Context("mutateForSpot", func() {
		It("requires Spot when fallback action is Fail and does not duplicate the toleration", func() {
			pod := newIncomingPod()
			ensureSpotToleration(pod)

			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFail, nil)

			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{SpotLabelKey: SpotLabelValue}))
			Expect(pod.Spec.Tolerations).To(HaveLen(1))
			Expect(pod.Spec.Affinity).To(BeNil())
		})

		It("prefers Spot without required affinity when fallback is FallbackToOnDemand and there is no policy", func() {
			pod := newIncomingPod()

			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFallbackToOnDemand, nil)

			Expect(utils.IsPodTargetedForSpot(pod)).To(BeTrue())
			Expect(pod.Spec.NodeSelector).NotTo(HaveKey(SpotLabelKey))
			Expect(pod.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution).To(HaveLen(1))
			Expect(requiredTerms(pod)).To(BeEmpty())
		})

		It("restricts On-Demand fallback to the policy's machine families", func() {
			pod := newIncomingPod()
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{FallbackAllowedMachineFamilies: []string{"e2", "n2d"}})

			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFallbackToOnDemand, policy)

			Expect(requiredTerms(pod)).To(Equal([]corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{spotIn()}},
				{MatchExpressions: []corev1.NodeSelectorRequirement{
					spotDoesNotExist(),
					{Key: MachineFamilyLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"e2", "n2d"}},
				}},
			}))
		})

		It("does not share the policy's machine families slice with the Pod", func() {
			pod := newIncomingPod()
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{FallbackAllowedMachineFamilies: []string{"e2", "n2d"}})

			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFallbackToOnDemand, policy)
			requiredTerms(pod)[1].MatchExpressions[1].Values[0] = "mutated"

			Expect(policy.Spec.FallbackAllowedMachineFamilies).To(Equal([]string{"e2", "n2d"}))
		})

		It("removes a pre-existing gke-spot nodeSelector so FallbackToOnDemand can fall back", func() {
			pod := newIncomingPod()
			setNodeSelector(pod, SpotLabelKey, SpotLabelValue)
			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFallbackToOnDemand, nil)
			Expect(pod.Spec.NodeSelector).NotTo(HaveKey(SpotLabelKey))

			withClass := newIncomingPod()
			setNodeSelector(withClass, SpotLabelKey, SpotLabelValue)
			mutateForSpot(withClass, workloadsv1alpha1.FallbackActionFallbackToOnDemand,
				newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{CustomComputeClass: "spot-first"}))
			Expect(withClass.Spec.NodeSelector).To(Equal(map[string]string{ComputeClassLabelKey: "spot-first"}))
		})

		It("targets the policy's CustomComputeClass with toleration and Warden-safe gke-provisioning affinity", func() {
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{CustomComputeClass: "spot-first"})

			pod := newIncomingPod()
			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFail, policy)
			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{ComputeClassLabelKey: "spot-first"}))
			Expect(pod.Spec.NodeSelector).NotTo(HaveKey(SpotLabelKey))
			Expect(pod.Spec.Tolerations).To(ContainElement(corev1.Toleration{
				Key: ComputeClassLabelKey, Operator: corev1.TolerationOpEqual, Value: "spot-first", Effect: corev1.TaintEffectNoSchedule,
			}))
			Expect(requiredTerms(pod)).To(Equal([]corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{provisioningSpotIn()}},
			}))
			Expect(utils.IsPodTargetedForSpot(pod)).To(BeTrue())

			preset := newIncomingPod()
			setNodeSelector(preset, ComputeClassLabelKey, "user-choice")
			preset.Spec.Tolerations = []corev1.Toleration{{
				Key: ComputeClassLabelKey, Operator: corev1.TolerationOpEqual, Value: "stale", Effect: corev1.TaintEffectNoSchedule,
			}}
			mutateForSpot(preset, workloadsv1alpha1.FallbackActionFail, policy)
			Expect(preset.Spec.NodeSelector).To(Equal(map[string]string{ComputeClassLabelKey: "user-choice"}))
			Expect(preset.Spec.Tolerations).To(ContainElement(corev1.Toleration{
				Key: ComputeClassLabelKey, Operator: corev1.TolerationOpEqual, Value: "user-choice", Effect: corev1.TaintEffectNoSchedule,
			}))
			Expect(preset.Spec.Tolerations).NotTo(ContainElement(HaveField("Value", "stale")))
		})

		It("uses gke-provisioning preference and omits machine-family required affinity when FallbackToOnDemand has CustomComputeClass", func() {
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{
				CustomComputeClass:             "spot-first",
				FallbackAllowedMachineFamilies: []string{"e2"},
			})
			pod := newIncomingPod()
			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFallbackToOnDemand, policy)

			Expect(pod.Spec.NodeSelector).To(Equal(map[string]string{ComputeClassLabelKey: "spot-first"}))
			Expect(pod.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution).To(Equal([]corev1.PreferredSchedulingTerm{{
				Weight:     100,
				Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{provisioningSpotIn()}},
			}}))
			Expect(requiredTerms(pod)).To(BeEmpty())
		})

		It("prefers a specific GKE reservation (weight 50) below Spot (100) while keeping On-Demand fallback allowed", func() {
			pod := newIncomingPod()
			pod.Spec.Affinity = &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{MatchExpressions: []corev1.NodeSelectorRequirement{
								{Key: "kueue.x-k8s.io/pool", Operator: corev1.NodeSelectorOpIn, Values: []string{"gpu-pool"}},
							}},
						},
					},
				},
			}
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{
				FallbackAllowedMachineFamilies: []string{"a3"},
				FallbackReservation: &workloadsv1alpha1.FallbackReservationPolicy{
					Name:    "ml-a3-res",
					Project: "shared-host-proj",
				},
			})

			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFallbackToOnDemand, policy)

			kueueReq := corev1.NodeSelectorRequirement{Key: "kueue.x-k8s.io/pool", Operator: corev1.NodeSelectorOpIn, Values: []string{"gpu-pool"}}
			Expect(requiredTerms(pod)).To(Equal([]corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{kueueReq, spotIn()}},
				{MatchExpressions: []corev1.NodeSelectorRequirement{
					kueueReq,
					spotDoesNotExist(),
					{Key: MachineFamilyLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"a3"}},
				}},
			}))
			Expect(preferredTerms(pod)).To(Equal([]corev1.PreferredSchedulingTerm{
				{Weight: 100, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{spotIn()}}},
				{Weight: 50, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
					spotDoesNotExist(),
					{Key: ReservationAffinityLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"specific"}},
					{Key: ReservationNameLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"ml-a3-res"}},
					{Key: ReservationProjectLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"shared-host-proj"}},
				}}},
			}))
		})

		It("prefers a specific GKE reservation without project when project is omitted and leaves required terms unrestricted", func() {
			pod := newIncomingPod()
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{
				FallbackReservation: &workloadsv1alpha1.FallbackReservationPolicy{
					Name: "ml-a3-res",
				},
			})

			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFallbackToOnDemand, policy)

			Expect(requiredTerms(pod)).To(BeEmpty())
			Expect(preferredTerms(pod)).To(Equal([]corev1.PreferredSchedulingTerm{
				{Weight: 100, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{spotIn()}}},
				{Weight: 50, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
					spotDoesNotExist(),
					{Key: ReservationAffinityLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"specific"}},
					{Key: ReservationNameLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"ml-a3-res"}},
				}}},
			}))
		})

		It("combines customComputeClass with fallbackReservation preference on fallback", func() {
			pod := newIncomingPod()
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{
				CustomComputeClass: "spot-gpu-class",
				FallbackReservation: &workloadsv1alpha1.FallbackReservationPolicy{
					Name: "ml-a3-res",
				},
			})

			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFallbackToOnDemand, policy)

			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(ComputeClassLabelKey, "spot-gpu-class"))
			Expect(requiredTerms(pod)).To(BeEmpty())
			Expect(preferredTerms(pod)).To(HaveLen(2))
			Expect(preferredTerms(pod)[1].Weight).To(Equal(int32(50)))
		})

		It("ignores FallbackReservation when fallback action is Fail", func() {
			pod := newIncomingPod()
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{
				FallbackReservation: &workloadsv1alpha1.FallbackReservationPolicy{
					Name: "ml-a3-res",
				},
			})

			mutateForSpot(pod, workloadsv1alpha1.FallbackActionFail, policy)

			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(SpotLabelKey, SpotLabelValue))
			Expect(requiredTerms(pod)).To(BeEmpty())
			Expect(preferredTerms(pod)).To(BeEmpty())
		})
	})
})
