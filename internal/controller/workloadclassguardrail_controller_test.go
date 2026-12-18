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
	"k8s.io/apimachinery/pkg/api/errors"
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
	})

	Context("CRD schema and CEL validation", func() {
		ctx := context.Background()

		newGuardrail := func(name string, spec workloadsv1alpha1.WorkloadClassGuardrailSpec) *workloadsv1alpha1.WorkloadClassGuardrail {
			return &workloadsv1alpha1.WorkloadClassGuardrail{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec:       spec,
			}
		}

		It("allows emergencyOverride: true on a cluster-wide guardrail", func() {
			g := newGuardrail("cel-cluster-override", workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Constraints: workloadsv1alpha1.Constraints{
					Disruption: workloadsv1alpha1.Disruption{
						MaxNonDisruptionDurationDays: 30,
						EmergencyOverride:            true,
					},
				},
			})
			Expect(k8sClient.Create(ctx, g)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, g)
			})
		})

		It("rejects emergencyOverride: true on a scoped guardrail", func() {
			g := newGuardrail("cel-scoped-override", workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Selector: &workloadsv1alpha1.GuardrailSelector{
					NamespaceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"tier": "performance"},
					},
				},
				Constraints: workloadsv1alpha1.Constraints{
					Disruption: workloadsv1alpha1.Disruption{
						MaxNonDisruptionDurationDays: 14,
						EmergencyOverride:            true,
					},
				},
			})
			err := k8sClient.Create(ctx, g)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("emergencyOverride is not supported on scoped guardrails"))
		})

		It("allows emergencyOverride: false on a scoped guardrail", func() {
			g := newGuardrail("cel-scoped-no-override", workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Selector: &workloadsv1alpha1.GuardrailSelector{
					NamespaceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"tier": "performance"},
					},
				},
				Constraints: workloadsv1alpha1.Constraints{
					Disruption: workloadsv1alpha1.Disruption{
						MaxNonDisruptionDurationDays: 14,
						EmergencyOverride:            false,
					},
				},
			})
			Expect(k8sClient.Create(ctx, g)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, g)
			})
		})

		It("rejects an empty spec.selector ({}) via minProperties: 1", func() {
			g := newGuardrail("schema-empty-selector", workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Selector: &workloadsv1alpha1.GuardrailSelector{},
				Constraints: workloadsv1alpha1.Constraints{
					Disruption: workloadsv1alpha1.Disruption{
						MaxNonDisruptionDurationDays: 14,
					},
				},
			})
			Expect(k8sClient.Create(ctx, g)).To(HaveOccurred())
		})

		It("allows spec.selector with empty namespaceSelector ({})", func() {
			g := newGuardrail("schema-empty-ns-selector", workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Selector: &workloadsv1alpha1.GuardrailSelector{
					NamespaceSelector: &metav1.LabelSelector{},
				},
				Constraints: workloadsv1alpha1.Constraints{
					Disruption: workloadsv1alpha1.Disruption{
						MaxNonDisruptionDurationDays: 14,
					},
				},
			})
			Expect(k8sClient.Create(ctx, g)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, g)
			})
		})

		It("enforces maxLength=256 on spec.contact", func() {
			tooLong := newGuardrail("schema-contact-too-long", workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Contact: strings.Repeat("a", 257),
				Constraints: workloadsv1alpha1.Constraints{
					Disruption: workloadsv1alpha1.Disruption{
						MaxNonDisruptionDurationDays: 30,
					},
				},
			})
			Expect(k8sClient.Create(ctx, tooLong)).To(HaveOccurred())

			atLimit := newGuardrail("schema-contact-at-limit", workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Contact: strings.Repeat("a", 256),
				Constraints: workloadsv1alpha1.Constraints{
					Disruption: workloadsv1alpha1.Disruption{
						MaxNonDisruptionDurationDays: 30,
					},
				},
			})
			Expect(k8sClient.Create(ctx, atLimit)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, atLimit)
			})
		})

		It("enforces minimum=0 on status.matchedWorkloadClasses", func() {
			g := newGuardrail("schema-matched-count", workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Constraints: workloadsv1alpha1.Constraints{
					Disruption: workloadsv1alpha1.Disruption{
						MaxNonDisruptionDurationDays: 30,
					},
				},
			})
			Expect(k8sClient.Create(ctx, g)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, g)
			})

			neg := int32(-1)
			g.Status.MatchedWorkloadClasses = &neg
			Expect(k8sClient.Status().Update(ctx, g)).To(HaveOccurred())

			zero := int32(0)
			g.Status.MatchedWorkloadClasses = &zero
			Expect(k8sClient.Status().Update(ctx, g)).To(Succeed())
		})
	})
})
