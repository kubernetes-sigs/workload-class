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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func (s *pdbScenario) enforce(name string) {
	GinkgoHelper()
	patch := client.MergeFrom(s.ns.DeepCopy())
	if name == "" {
		delete(s.ns.Labels, workloadsv1alpha1.EnforcedWorkloadClassLabel)
	} else {
		metav1.SetMetaDataLabel(&s.ns.ObjectMeta, workloadsv1alpha1.EnforcedWorkloadClassLabel, name)
	}
	Expect(k8sClient.Patch(ctx, s.ns, patch)).To(Succeed())
}

var _ = Describe("Workload PDBs under namespace enforcement", func() {
	It("transfers each Deployment's budget in place when enforcement is added, switched and removed", func() {
		s := newPDBScenario()
		regular := map[string]string{"lane": "regular"}
		front := s.deployment("frontend", "frontend", regular, regular)
		back := s.deployment("backend", "backend", regular, regular)
		selected := s.class("selected", regular)
		other := s.class("other", map[string]string{"lane": "other"})
		noSelector := s.class("no-selector", nil)
		s.start()

		before := s.budgets(pdbPartition{front, selected, front.pods}, pdbPartition{back, selected, back.pods})
		Expect(before[0].Name).To(Equal("wc-deployment-frontend"))
		Expect(before[1].Name).To(Equal("wc-deployment-backend"))
		checkTransfer := func(owner, previous *workloadsv1alpha1.WorkloadClass, enforced bool) {
			GinkgoHelper()
			after := s.budgets(pdbPartition{front, owner, front.pods}, pdbPartition{back, owner, back.pods})
			for i, workload := range []pdbDeployment{front, back} {
				Expect(after[i].Name).To(Equal(before[i].Name))
				Expect(after[i].UID).To(Equal(before[i].UID))
				// A new replica without the class label is in scope only while enforced.
				selector, err := metav1.LabelSelectorAsSelector(after[i].Spec.Selector)
				Expect(err).NotTo(HaveOccurred())
				Expect(selector.Matches(labels.Set{"app": workload.deployment.Name})).To(Equal(enforced))
				expectPDBAdmission(workload.pods[0], previous.Name, false)
			}
		}

		By("ignoring the enforced class's nonmatching selector, but not the Deployment selector")
		s.enforce(other.Name)
		checkTransfer(other, selected, true)
		By("switching to a class with a nil selector")
		s.enforce(noSelector.Name)
		checkTransfer(noSelector, other, true)
		By("restoring selection and dropping the enforced class's permissions")
		s.enforce("")
		checkTransfer(selected, noSelector, false)
	})

	DescribeTable("does not fall back to Pod selectors when the enforced class is unavailable", func(deleting bool) {
		s := newPDBScenario()
		s.enforce("unavailable")
		if deleting {
			held := s.class("unavailable", nil)
			held.Finalizers = []string{"test.example.com/hold"}
			Expect(k8sClient.Update(ctx, held)).To(Succeed())
			DeferCleanup(func() {
				patch := client.MergeFrom(held.DeepCopy())
				held.Finalizers = nil
				Expect(k8sClient.Patch(ctx, held, patch)).To(Succeed())
			})
			Expect(k8sClient.Delete(ctx, held)).To(Succeed())
		}
		front := s.deployment("frontend", "frontend", nil, nil)
		fallback := s.class("fallback", map[string]string{"app": "frontend"})
		s.start()
		expectPDBClassCondition(fallback, "UnmanagedWorkloads", metav1.ConditionFalse)
		s.budgets()
		expectPDBAdmission(front.pods[0], "ordinary-user", true)

		By("resuming selector-based protection only after the label is removed")
		s.enforce("")
		s.budgets(pdbPartition{front, fallback, front.pods})
	}, Entry("missing class", false), Entry("deleting class", true))
})
