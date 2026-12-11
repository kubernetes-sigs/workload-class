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
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func newExistingPod(name, nodeName string, targetSpot bool) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Labels: map[string]string{"app": "batch"}},
		Spec:       corev1.PodSpec{NodeName: nodeName},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if targetSpot {
		ensureSpotToleration(p)
	}
	return p
}
func newNode(name string, spot bool) *corev1.Node {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{}}}
	if spot {
		n.Labels[SpotLabelKey] = SpotLabelValue
	}
	return n
}

var _ = Describe("Pod placement helpers", func() {
	Context("Pod state inspection", func() {
		var testCtx context.Context

		BeforeEach(func() {
			testCtx = context.Background()
		})

		It("counts only active Pods selected by the WorkloadClass", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, nil)
			succeeded := newExistingPod("batch-done", "spot-node", true)
			succeeded.Status.Phase = corev1.PodSucceeded
			unselected := newExistingPod("other", "spot-node", true)
			unselected.Labels = map[string]string{"app": "other"}

			d := newDefaulter(
				newExistingPod("batch-0", "spot-node", true),
				newExistingPod("batch-1", "od-node", false),
				newExistingPod("batch-pending", "", true), // unscheduled but targeted for Spot
				succeeded, unselected,
				newNode("spot-node", true), newNode("od-node", false),
			)

			spot, total := d.countExistingWorkloadClassPods(testCtx, newIncomingPod(), wlc)
			Expect(spot).To(Equal(2))
			Expect(total).To(Equal(3))
		})

		It("counts every Pod in the namespace for the namespace-enforced WorkloadClass, regardless of its PodSelector", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, nil)
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: testNamespace, Labels: map[string]string{"workloads.x-k8s.io/enforced-class": testWLCName},
			}}
			// Not matched by the WorkloadClass's app=batch selector, but it belongs to the namespace's enforced WorkloadClass.
			unlabeled := newExistingPod("other", "spot-node", true)
			unlabeled.Labels = map[string]string{"app": "other"}

			d := newDefaulter(
				ns, wlc,
				newExistingPod("batch-0", "spot-node", true),
				unlabeled,
				newNode("spot-node", true),
			)

			spot, total := d.countExistingWorkloadClassPods(testCtx, newIncomingPod(), wlc)
			Expect(spot).To(Equal(2))
			Expect(total).To(Equal(2))
		})

		It("detects fallback from the InFallback condition", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, []metav1.Condition{
				{Type: workloadsv1alpha1.ConditionTypeInFallback, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonFallbackActive},
			})
			Expect(newDefaulter().isWorkloadInFallback(testCtx, newIncomingPod(), wlc, nil)).To(BeTrue())
		})

		It("detects fallback when a Spot-targeted Pod runs on an On-Demand node", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, nil)
			d := newDefaulter(newExistingPod("batch-0", "od-node", true), newNode("od-node", false))
			Expect(d.isWorkloadInFallback(testCtx, newIncomingPod(), wlc, nil)).To(BeTrue())
		})

		It("does not report fallback when Spot-targeted Pods run on matching prepaid reservation nodes", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, nil)
			policy := newSpotPolicy(workloadsv1alpha1.GKESpotPlacementPolicySpec{
				FallbackReservation: &workloadsv1alpha1.FallbackReservationPolicy{Name: "ml-a3-res", Project: "host-proj"},
			})
			resNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name: "res-node",
				Labels: map[string]string{
					ReservationAffinityLabelKey: "specific",
					ReservationNameLabelKey:     "ml-a3-res",
					ReservationProjectLabelKey:  "host-proj",
				},
			}}
			d := newDefaulter(newExistingPod("batch-0", "res-node", true), resNode)
			Expect(d.isWorkloadInFallback(testCtx, newIncomingPod(), wlc, policy)).To(BeFalse())
		})

		It("does not report fallback when Spot-targeted Pods run on Spot nodes", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, nil)
			d := newDefaulter(newExistingPod("batch-0", "spot-node", true), newNode("spot-node", true))
			Expect(d.isWorkloadInFallback(testCtx, newIncomingPod(), wlc, nil)).To(BeFalse())
		})
	})
})
