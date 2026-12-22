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
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/webhook"
)

const pdbTimeout = 10 * time.Second

type pdbScenario struct {
	ns   *corev1.Namespace
	stop func()
}

func newPDBScenario() *pdbScenario {
	GinkgoHelper()
	s := &pdbScenario{ns: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "pdb-test-"}}}
	Expect(k8sClient.Create(ctx, s.ns)).To(Succeed())
	guardrail := &workloadsv1alpha1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: s.ns.Name},
		Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{Constraints: workloadsv1alpha1.Constraints{
			Disruption: workloadsv1alpha1.Disruption{MaxNonDisruptionDurationDays: 10},
		}},
	}
	Expect(k8sClient.Create(ctx, guardrail)).To(Succeed())
	DeferCleanup(func() {
		if s.stop != nil {
			s.stop()
		}
		// envtest has no garbage collector or namespace controller.
		for _, obj := range []client.Object{&workloadsv1alpha1.WorkloadClass{}, &policyv1.PodDisruptionBudget{},
			&corev1.Pod{}, &appsv1.ReplicaSet{}, &appsv1.Deployment{}} {
			Expect(k8sClient.DeleteAllOf(ctx, obj, client.InNamespace(s.ns.Name), client.GracePeriodSeconds(0))).To(Succeed())
		}
		Expect(k8sClient.Delete(ctx, guardrail)).To(Succeed())
		Expect(k8sClient.Delete(ctx, s.ns)).To(Succeed())
	})
	return s
}

func (s *pdbScenario) start() {
	GinkgoHelper()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	Expect(err).NotTo(HaveOccurred())
	r := &WorkloadClassReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), EnableWorkloadPDBs: true}
	Expect(r.SetupWithManager(mgr)).To(Succeed())
	mgrCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(mgrCtx) }()
	s.stop = func() {
		stop()
		s.stop = nil
		Eventually(done, pdbTimeout).Should(Receive(BeNil()))
	}
}

// Give each class a distinct allowed user and keep maintenance closed. Admission
// can then distinguish which class governs a replica independently of its PDB.
func (s *pdbScenario) class(name string, match map[string]string) *workloadsv1alpha1.WorkloadClass {
	GinkgoHelper()
	now := time.Now().UTC()
	wc := &workloadsv1alpha1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns.Name, Name: name},
		Spec: workloadsv1alpha1.WorkloadClassSpec{DisruptionPolicy: workloadsv1alpha1.DisruptionPolicy{
			MaxNonDisruptionDurationDays: 7,
			AllowedDisruptionWindows: []workloadsv1alpha1.DisruptionWindow{{
				Name: "later", TimeZone: "UTC", StartTime: now.Add(2 * time.Hour).Format("15:04"),
				EndTime: now.Add(3 * time.Hour).Format("15:04"),
			}},
			AllowedDisruptionsOutsideOfWindow: []workloadsv1alpha1.Subject{{Kind: rbacv1.UserKind, Name: name}},
		}},
	}
	if match != nil {
		wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: match}
	}
	Expect(k8sClient.Create(ctx, wc)).To(Succeed())
	return wc
}

func expectPDBClassCondition(wc *workloadsv1alpha1.WorkloadClass, kind string, status metav1.ConditionStatus) string {
	GinkgoHelper()
	current := &workloadsv1alpha1.WorkloadClass{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wc), current)).To(Succeed())
		g.Expect(current.Status.MaintenanceReadiness).To(Equal(workloadsv1alpha1.ReadinessNotReady))
		g.Expect(meta.FindStatusCondition(current.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)).
			To(HaveField("Reason", workloadsv1alpha1.ReasonValidationPassed))
		condition := meta.FindStatusCondition(current.Status.Conditions, kind)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.ObservedGeneration).To(Equal(current.Generation))
		g.Expect(condition.Status).To(Equal(status))
	}, pdbTimeout).Should(Succeed())
	return meta.FindStatusCondition(current.Status.Conditions, kind).Message
}

// envtest does not run the Deployment or ReplicaSet controllers. Create the
// owner chain with the UIDs assigned by the API server, not synthetic UIDs.
type pdbDeployment struct {
	deployment *appsv1.Deployment
	pods       []*corev1.Pod
}

func (s *pdbScenario) deployment(name, app string, replicas ...map[string]string) pdbDeployment {
	GinkgoHelper()
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}}
	template := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: selector.MatchLabels},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
	}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns.Name, Name: name},
		Spec:       appsv1.DeploymentSpec{Selector: selector, Template: template, Replicas: ptr.To(int32(len(replicas)))},
	}
	Expect(k8sClient.Create(ctx, dep)).To(Succeed())
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns.Name, Name: name + "-rs",
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(dep, appsv1.SchemeGroupVersion.WithKind("Deployment"))}},
		Spec: appsv1.ReplicaSetSpec{Selector: selector, Template: template, Replicas: dep.Spec.Replicas},
	}
	Expect(k8sClient.Create(ctx, rs)).To(Succeed())
	pods := make([]*corev1.Pod, len(replicas))
	for i, extra := range replicas {
		podLabels := maps.Clone(selector.MatchLabels)
		maps.Copy(podLabels, extra)
		pods[i] = &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: s.ns.Name, Name: fmt.Sprintf("%s-%d", name, i), Labels: podLabels,
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))}},
			Spec: template.Spec,
		}
		Expect(k8sClient.Create(ctx, pods[i])).To(Succeed())
	}
	return pdbDeployment{dep, pods}
}

type pdbPartition struct {
	workload pdbDeployment
	owner    *workloadsv1alpha1.WorkloadClass
	pods     []*corev1.Pod
}

// Check the entire set, not just one expected budget. Evaluate each selector
// against all live Pods, including replicas belonging to other workloads.
func (s *pdbScenario) budgets(want ...pdbPartition) []*policyv1.PodDisruptionBudget {
	GinkgoHelper()
	return s.budgetsWithUser(nil, want...)
}

func (s *pdbScenario) budgetsWithUser(user *policyv1.PodDisruptionBudget, want ...pdbPartition) []*policyv1.PodDisruptionBudget {
	GinkgoHelper()
	got := make([]*policyv1.PodDisruptionBudget, len(want))
	Eventually(func(g Gomega) {
		list := &policyv1.PodDisruptionBudgetList{}
		g.Expect(k8sClient.List(ctx, list, client.InNamespace(s.ns.Name))).To(Succeed())
		if user != nil {
			// envtest has no disruption controller writing status. An unchanged
			// resourceVersion rules out even temporary adoption or spec writes.
			index := slices.IndexFunc(list.Items, func(pdb policyv1.PodDisruptionBudget) bool { return pdb.UID == user.UID })
			g.Expect(index).NotTo(Equal(-1), "missing user PDB %s", user.Name)
			g.Expect(list.Items[index].ResourceVersion).To(Equal(user.ResourceVersion))
			list.Items = slices.Delete(list.Items, index, index+1)
		}
		g.Expect(list.Items).To(HaveLen(len(want)))
		pods := &corev1.PodList{}
		g.Expect(k8sClient.List(ctx, pods, client.InNamespace(s.ns.Name))).To(Succeed())
		clear(got)
		for i, part := range want {
			for j := range list.Items {
				pdb := &list.Items[j]
				if metav1.IsControlledBy(pdb, part.owner) && pdb.Labels["workloads.x-k8s.io/workload-uid"] == string(part.workload.deployment.UID) {
					got[i] = pdb
				}
			}
			g.Expect(got[i]).NotTo(BeNil(), "Deployment %s, class %s", part.workload.deployment.Name, part.owner.Name)
			part.check(g, got[i], pods.Items)
		}
	}, pdbTimeout).Should(Succeed())
	for _, part := range want {
		for _, pod := range part.pods {
			expectPDBAdmission(pod, part.owner.Name, true)
			expectPDBAdmission(pod, "ordinary-user", false)
		}
	}
	return got
}

func (p pdbPartition) check(g Gomega, pdb *policyv1.PodDisruptionBudget, pods []corev1.Pod) {
	g.Expect(pdb.DeletionTimestamp).To(BeNil())
	g.Expect(pdb.Labels).To(HaveKeyWithValue("workloads.x-k8s.io/managed-by", "workloadclass"))
	owner := metav1.GetControllerOf(pdb)
	g.Expect(owner.Kind).To(Equal("WorkloadClass"))
	g.Expect(owner.Name).To(Equal(p.owner.Name))
	g.Expect(pdb.Spec.MinAvailable).To(HaveValue(Equal(intstr.FromInt32(math.MaxInt32))))
	g.Expect(pdb.Spec.MaxUnavailable).To(BeNil())
	selector, err := metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(selector.Empty()).To(BeFalse())
	var selected []types.UID
	for i := range pods {
		if selector.Matches(labels.Set(pods[i].Labels)) {
			selected = append(selected, pods[i].UID)
		}
	}
	want := make([]types.UID, len(p.pods))
	for i, pod := range p.pods {
		want[i] = pod.UID
	}
	g.Expect(selected).To(ConsistOf(want), "PDB %s selector %s", pdb.Name, selector)
}

func expectPDBAdmission(pod *corev1.Pod, user string, allowed bool) {
	GinkgoHelper()
	handler := &webhook.DisruptionWebhook{Client: k8sClient}
	response := handler.Handle(ctx, admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: pod.Namespace, Name: pod.Name, SubResource: "eviction", DryRun: ptr.To(true),
		UserInfo: authv1.UserInfo{Username: user},
	}})
	Expect(response.Allowed).To(Equal(allowed), "Pod %s, user %s: %v", pod.Name, user, response.Result)
	if !allowed {
		Expect(response.Result.Code).To(Equal(int32(403)))
	}
}
