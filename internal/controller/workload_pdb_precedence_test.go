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
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

var _ = Describe("Workload PDBs with user budget precedence", func() {
	const unmanaged = "UnmanagedWorkloads"

	It("suppresses every partition of a partially covered workload and follows the user selector", func() {
		s := newPDBScenario()
		leader := map[string]string{"role": "leader"}
		front := s.deployment("frontend", "frontend", leader, nil, nil)
		back := s.deployment("backend", "backend", map[string]string{"shard": "primary"}, nil)
		older := s.class("a-leaders", map[string]string{"app": "frontend", "role": "leader"})
		newer := s.class("b-default", map[string]string{"app": "frontend"})
		backend := s.class("backend", map[string]string{"app": "backend"})
		s.start()
		leaders := pdbPartition{front, older, front.pods[:1]}
		others := pdbPartition{front, newer, front.pods[1:]}
		unrelated := pdbPartition{back, backend, back.pods}
		before := s.budgets(leaders, others, unrelated)
		expectPDBClassCondition(older, "PodSelectorOverlap", metav1.ConditionTrue)

		By("suppressing both frontend partitions although the user selects only the leader")
		user := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Namespace: s.ns.Name, Name: "user"},
			Spec: policyv1.PodDisruptionBudgetSpec{
				Selector: &metav1.LabelSelector{MatchLabels: leader}, MinAvailable: ptr.To(intstr.FromInt32(1)),
			},
		}
		Expect(k8sClient.Create(ctx, user)).To(Succeed())
		for _, wc := range []*workloadsv1alpha1.WorkloadClass{older, newer} {
			Expect(expectPDBClassCondition(wc, unmanaged, metav1.ConditionTrue)).To(ContainSubstring(front.deployment.Name))
		}
		Expect(s.budgetsWithUser(user, unrelated)[0].UID).To(Equal(before[2].UID))
		expectPDBAdmission(front.pods[1], older.Name, false)

		By("retargeting the user PDB to one backend replica while the frontend roles change")
		pod := front.pods[1]
		patch := client.MergeFrom(pod.DeepCopy())
		pod.Labels["role"] = "leader"
		Expect(k8sClient.Patch(ctx, pod, patch)).To(Succeed())
		user.Spec.Selector.MatchLabels = map[string]string{"shard": "primary"}
		Expect(k8sClient.Update(ctx, user)).To(Succeed())
		leaders.pods, others.pods = front.pods[:2], front.pods[2:]
		restored := s.budgetsWithUser(user, leaders, others)
		for _, wc := range []*workloadsv1alpha1.WorkloadClass{older, newer} {
			Expect(expectPDBClassCondition(wc, unmanaged, metav1.ConditionFalse)).NotTo(ContainSubstring(front.deployment.Name))
		}
		Expect(expectPDBClassCondition(backend, unmanaged, metav1.ConditionTrue)).To(ContainSubstring(back.deployment.Name))

		By("restoring the backend on user PDB deletion without replacing either frontend partition")
		Expect(k8sClient.Delete(ctx, user)).To(Succeed())
		after := s.budgets(leaders, others, unrelated)
		Expect(after[0].UID).To(Equal(restored[0].UID))
		Expect(after[1].UID).To(Equal(restored[1].UID))
		expectPDBClassCondition(backend, unmanaged, metav1.ConditionFalse)
	})

	It("does not adopt a same-name user PDB with matching labels but no controller reference", func() {
		s := newPDBScenario()
		front := s.deployment("frontend", "frontend", map[string]string{"role": "leader"}, nil)
		wc := s.class("frontend-class", map[string]string{"app": "frontend"})
		user := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: s.ns.Name, Name: "wc-deployment-frontend",
				Labels: map[string]string{
					"workloads.x-k8s.io/managed-by":   "workloadclass",
					"workloads.x-k8s.io/workload-uid": string(front.deployment.UID),
				},
			},
			Spec: policyv1.PodDisruptionBudgetSpec{
				Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{"role": "leader"}},
				MaxUnavailable: ptr.To(intstr.FromInt32(1)),
			},
		}
		Expect(k8sClient.Create(ctx, user)).To(Succeed())
		s.start()
		Expect(expectPDBClassCondition(wc, unmanaged, metav1.ConditionTrue)).To(ContainSubstring(front.deployment.Name))
		s.budgetsWithUser(user)

		By("allocating a suffix when the foreign name still collides but its selector no longer matches")
		user.Spec.Selector.MatchLabels = map[string]string{"app": "elsewhere"}
		Expect(k8sClient.Update(ctx, user)).To(Succeed())
		partition := pdbPartition{front, wc, front.pods}
		managed := s.budgetsWithUser(user, partition)[0]
		Expect(managed.Name).To(MatchRegexp(`^wc-deployment-frontend-[a-z0-9-]+$`))
		Expect(managed.UID).NotTo(Equal(user.UID))
		expectPDBClassCondition(wc, unmanaged, metav1.ConditionFalse)

		By("keeping the surviving partition when the name is released")
		Expect(k8sClient.Delete(ctx, user)).To(Succeed())
		// Require a fresh reconciliation rather than reading the previous PDB immediately.
		patch := client.MergeFrom(managed.DeepCopy())
		managed.Spec.MinAvailable = ptr.To(intstr.FromInt32(0))
		Expect(k8sClient.Patch(ctx, managed, patch)).To(Succeed())
		Expect(s.budgets(partition)[0].UID).To(Equal(managed.UID))
	})
})
