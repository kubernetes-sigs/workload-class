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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func setPDBReplicaRole(pod *corev1.Pod, role string) {
	GinkgoHelper()
	patch := client.MergeFrom(pod.DeepCopy())
	pod.Labels["role"] = role
	Expect(k8sClient.Patch(ctx, pod, patch)).To(Succeed())
}

func expectSamePartition(before, after *policyv1.PodDisruptionBudget) {
	GinkgoHelper()
	Expect(after.Name).To(Equal(before.Name))
	Expect(after.UID).To(Equal(before.UID))
}

var _ = Describe("Workload PDBs with overlapping selectors", func() {
	// Names also put the older class first when the API server assigns both
	// classes the same creationTimestamp (one-second resolution).
	leader := map[string]string{"role": "leader"}
	frontend := map[string]string{"app": "frontend"}
	const overlap = workloadsv1alpha1.ConditionTypePodSelectorOverlap
	const unmanaged = "UnmanagedWorkloads"

	It("keeps exact partitions across role changes, removal of the base budget and restart", func() {
		s := newPDBScenario()
		// The complement of role=leader includes replicas with no role label.
		front := s.deployment("frontend", "frontend", leader, map[string]string{"role": "worker"}, nil)
		older := s.class("a-leaders", leader)
		s.start()
		before := s.budgets(pdbPartition{front, older, front.pods[:1]})[0]
		Expect(before.Name).To(Equal("wc-deployment-frontend"))

		By("excluding the older class from the newer class's budget")
		newer := s.class("b-default", frontend)
		for _, wc := range []*workloadsv1alpha1.WorkloadClass{older, newer} {
			expectPDBClassCondition(wc, overlap, metav1.ConditionTrue)
			expectPDBClassCondition(wc, unmanaged, metav1.ConditionFalse)
		}
		split := s.budgets(pdbPartition{front, older, front.pods[:1]}, pdbPartition{front, newer, front.pods[1:]})
		expectSamePartition(before, split[0])
		Expect(split[1].Name).To(MatchRegexp(`^wc-deployment-frontend-[a-z0-9-]+$`))

		By("moving a replica without changing either partition's identity")
		setPDBReplicaRole(front.pods[1], "leader")
		moved := s.budgets(pdbPartition{front, older, front.pods[:2]}, pdbPartition{front, newer, front.pods[2:]})
		expectSamePartition(split[0], moved[0])
		expectSamePartition(split[1], moved[1])

		By("retaining the suffixed partition when the base no longer has replicas")
		setPDBReplicaRole(front.pods[0], "worker")
		setPDBReplicaRole(front.pods[1], "worker")
		survivor := s.budgets(pdbPartition{front, newer, front.pods})[0]
		expectSamePartition(split[1], survivor)

		By("rediscovering the survivor with an empty controller cache")
		s.stop()
		// Force a visible repair so the assertion cannot pass before the new
		// manager has reconciled the existing partition.
		patch := client.MergeFrom(survivor.DeepCopy())
		survivor.Spec.MinAvailable = ptr.To(intstr.FromInt32(0))
		Expect(k8sClient.Patch(ctx, survivor, patch)).To(Succeed())
		s.start()
		expectSamePartition(split[1], s.budgets(pdbPartition{front, newer, front.pods})[0])

		By("allocating just the missing partition when a leader returns")
		setPDBReplicaRole(front.pods[0], "leader")
		again := s.budgets(pdbPartition{front, older, front.pods[:1]}, pdbPartition{front, newer, front.pods[1:]})
		expectSamePartition(split[1], again[1])
	})

	It("keeps a fully shadowed class valid and transfers the budget when the oldest class is deleted", func() {
		s := newPDBScenario()
		front := s.deployment("frontend", "frontend", nil, nil)
		older := s.class("a-first", frontend)
		newer := s.class("b-second", frontend)
		s.start()
		expectPDBClassCondition(older, overlap, metav1.ConditionTrue)
		expectPDBClassCondition(newer, overlap, metav1.ConditionTrue)
		before := s.budgets(pdbPartition{front, older, front.pods})[0]
		expectPDBAdmission(front.pods[0], newer.Name, false)

		Expect(k8sClient.Delete(ctx, older)).To(Succeed())
		expectPDBClassCondition(newer, overlap, metav1.ConditionFalse)
		expectSamePartition(before, s.budgets(pdbPartition{front, newer, front.pods})[0])
		expectPDBAdmission(front.pods[0], older.Name, false)
	})

	It("reports an inexact exclusion instead of broadening it and recovers when it becomes expressible", func() {
		s := newPDBScenario()
		front := s.deployment("frontend", "frontend",
			map[string]string{"role": "leader", "zone": "east"},
			map[string]string{"role": "leader", "zone": "west"},
			map[string]string{"role": "worker", "zone": "east"})
		older := s.class("a-east", map[string]string{"role": "leader", "zone": "east"})
		newer := s.class("b-default", frontend)
		s.start()

		By("leaving role!=leader OR zone!=east to admission alone")
		message := expectPDBClassCondition(newer, unmanaged, metav1.ConditionTrue)
		Expect(message).To(ContainSubstring(front.deployment.Name))
		expectPDBClassCondition(older, unmanaged, metav1.ConditionFalse)
		s.budgets(pdbPartition{front, older, front.pods[:1]})
		for _, pod := range front.pods[1:] {
			expectPDBAdmission(pod, newer.Name, true)
			expectPDBAdmission(pod, older.Name, false)
		}

		By("simplifying the older selector to one exclusion")
		patch := client.MergeFrom(older.DeepCopy())
		delete(older.Spec.PodSelector.MatchLabels, "zone")
		Expect(k8sClient.Patch(ctx, older, patch)).To(Succeed())
		s.budgets(pdbPartition{front, older, front.pods[:2]}, pdbPartition{front, newer, front.pods[2:]})
		Expect(expectPDBClassCondition(newer, unmanaged, metav1.ConditionFalse)).NotTo(ContainSubstring(front.deployment.Name))
	})

	It("skips both Deployments sharing a selector without dropping unrelated coverage", func() {
		s := newPDBScenario()
		left := s.deployment("left", "shared", nil)
		right := s.deployment("right", "shared", nil)
		back := s.deployment("backend", "backend", nil)
		wc := s.class("default", map[string]string{})
		s.start()
		message := expectPDBClassCondition(wc, unmanaged, metav1.ConditionTrue)
		for _, workload := range []pdbDeployment{left, right} {
			Expect(message).To(ContainSubstring(workload.deployment.Name))
			expectPDBAdmission(workload.pods[0], "ordinary-user", false)
		}
		Expect(message).NotTo(ContainSubstring(back.deployment.Name))
		before := s.budgets(pdbPartition{back, wc, back.pods})[0]

		By("restoring the surviving workload once the ambiguity disappears")
		Expect(k8sClient.Delete(ctx, right.pods[0], client.GracePeriodSeconds(0))).To(Succeed())
		Expect(k8sClient.Delete(ctx, right.deployment)).To(Succeed())
		after := s.budgets(pdbPartition{back, wc, back.pods}, pdbPartition{left, wc, left.pods})
		expectSamePartition(before, after[0])
		message = expectPDBClassCondition(wc, unmanaged, metav1.ConditionFalse)
		Expect(message).NotTo(ContainSubstring(left.deployment.Name))
		Expect(message).NotTo(ContainSubstring(right.deployment.Name))
	})
})
