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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

var _ = Describe("WorkloadClassGuardrail Controller", func() {
	Context("When reconciling a resource", func() {
		const resourceName = "test-resource"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name: resourceName, // Cluster-scoped, no namespace
		}
		workloadclassguardrail := &workloadsv1alpha1.WorkloadClassGuardrail{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind WorkloadClassGuardrail")
			err := k8sClient.Get(ctx, typeNamespacedName, workloadclassguardrail)
			if err != nil && errors.IsNotFound(err) {
				resource := &workloadsv1alpha1.WorkloadClassGuardrail{
					ObjectMeta: metav1.ObjectMeta{
						Name: resourceName,
					},
					Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
						Constraints: workloadsv1alpha1.Constraints{
							Disruption: workloadsv1alpha1.Disruption{
								MaxNonDisruptionDurationDays: 1,
							},
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			resource := &workloadsv1alpha1.WorkloadClassGuardrail{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance WorkloadClassGuardrail")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})

		It("should successfully reconcile the resource", func() {
			By("Updating the resource with valid days")
			g := &workloadsv1alpha1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, g)).To(Succeed())

			validDays := []string{"Sunday", "Monday"}
			g.Spec.Constraints.Disruption.DaysOfWeek = validDays
			Expect(k8sClient.Update(ctx, g)).To(Succeed())

			By("Reconciling the created resource")
			controllerReconciler := &WorkloadClassGuardrailReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("checking the status for validated")
			updatedGuardrail := &workloadsv1alpha1.WorkloadClassGuardrail{}
			Eventually(func() bool {
				Expect(k8sClient.Get(ctx, typeNamespacedName, updatedGuardrail)).To(Succeed())
				for _, cond := range updatedGuardrail.Status.Conditions {
					if cond.Type == workloadsv1alpha1.ConditionTypeValidated {
						return cond.Status == metav1.ConditionTrue &&
							cond.Reason == workloadsv1alpha1.ReasonValidationPassed
					}
				}
				return false
			}, "10s", "1s").Should(BeTrue())
		})

		It("should fail validation if it contains an invalid day in DaysOfWeek", func() {
			By("updating the resource with an invalid day")
			g := &workloadsv1alpha1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, g)).To(Succeed())

			invalidDays := []string{"Christmas", "Eid", "Birthday"}
			g.Spec.Constraints.Disruption.DaysOfWeek = invalidDays
			Expect(k8sClient.Update(ctx, g)).To(Succeed())

			By("reconciling")
			controllerReconciler := &WorkloadClassGuardrailReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("checking the status for violations")
			updatedGuardrail := &workloadsv1alpha1.WorkloadClassGuardrail{}
			Eventually(func() bool {
				Expect(k8sClient.Get(ctx, typeNamespacedName, updatedGuardrail)).To(Succeed())
				for _, cond := range updatedGuardrail.Status.Conditions {
					if cond.Type == workloadsv1alpha1.ConditionTypeValidated {
						return cond.Status == metav1.ConditionFalse &&
							cond.Reason == workloadsv1alpha1.ReasonValidationFailed &&
							strings.Contains(cond.Message, "`daysOfWeek` must only contain")
					}
				}
				return false
			}, "10s", "1s").Should(BeTrue())
		})

		It("should pass validation when constraints.placement has valid gke-spot-placement parameters", func() {
			By("updating the resource with valid placement constraints")
			g := &workloadsv1alpha1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, g)).To(Succeed())

			g.Spec.Constraints.Placement = []workloadsv1alpha1.PluginConstraint{
				{
					Name:                  workloadsv1alpha1.PluginNameGKESpotPlacement,
					AllowedConfigTemplate: "K8sAllowedSpotRatio",
					Parameters: &apiextensionsv1.JSON{
						Raw: []byte(`{"enforcementMode":"Allowed","minSpotRatio":"80%","fallback":{"allowFallbackToOnDemand":true,"maxFallbackRatio":"20%"},"reversion":{"requiredReversionAction":"Active","maxFallbackDuration":"2h"}}`),
					},
				},
			}
			Expect(k8sClient.Update(ctx, g)).To(Succeed())

			By("reconciling")
			controllerReconciler := &WorkloadClassGuardrailReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			By("checking the status for validated")
			updatedGuardrail := &workloadsv1alpha1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedGuardrail)).To(Succeed())
			cond := meta.FindStatusCondition(updatedGuardrail.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal(workloadsv1alpha1.ReasonValidationPassed))
		})

		It("should fail validation when constraints.placement has invalid gke-spot-placement parameters", func() {
			By("updating the resource with invalid placement constraints")
			g := &workloadsv1alpha1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, g)).To(Succeed())

			g.Spec.Constraints.Placement = []workloadsv1alpha1.PluginConstraint{
				{
					Name: workloadsv1alpha1.PluginNameGKESpotPlacement,
					Parameters: &apiextensionsv1.JSON{
						Raw: []byte(`{"enforcementMode":"InvalidMode","minSpotRatio":"150%"}`),
					},
				},
			}
			Expect(k8sClient.Update(ctx, g)).To(Succeed())

			By("reconciling")
			controllerReconciler := &WorkloadClassGuardrailReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			By("checking the status for violations")
			updatedGuardrail := &workloadsv1alpha1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedGuardrail)).To(Succeed())
			cond := meta.FindStatusCondition(updatedGuardrail.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(workloadsv1alpha1.ReasonValidationFailed))
			Expect(cond.Message).To(ContainSubstring(`invalid enforcementMode "InvalidMode"`))
			Expect(cond.Message).To(ContainSubstring(`invalid minSpotRatio "150%"`))
		})
	})
})
