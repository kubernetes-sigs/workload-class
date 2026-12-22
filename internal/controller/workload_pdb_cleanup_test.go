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
	"errors"
	"fmt"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

const testEmptyWorkloadGrace = 5 * time.Minute

type cleanupFixture struct {
	client.WithWatch
	clock   *clocktesting.FakeClock
	set     *appsv1.StatefulSet
	pod     *corev1.Pod
	request reconcile.Request
}

func newCleanupFixture(t *testing.T) *cleanupFixture {
	t.Helper()
	g := NewWithT(t)
	s := runtime.NewScheme()
	g.Expect(scheme.AddToScheme(s)).To(Succeed())
	g.Expect(workloadsv1alpha1.AddToScheme(s)).To(Succeed())
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "cleanup"}}
	wc := &workloadsv1alpha1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "class", UID: "class-uid", Generation: 1},
		Spec:       workloadsv1alpha1.WorkloadClassSpec{PodSelector: &metav1.LabelSelector{}},
		Status: workloadsv1alpha1.WorkloadClassStatus{
			MaintenanceReadiness: workloadsv1alpha1.ReadinessNotReady,
			Conditions: []metav1.Condition{{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionTrue,
				Reason: workloadsv1alpha1.ReasonValidationPassed, ObservedGeneration: 1}},
		},
	}
	set := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "data", UID: "original"},
		Spec:       appsv1.StatefulSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "data"}}},
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: ns.Name, Name: "data-0", UID: "first", Labels: set.Spec.Selector.MatchLabels,
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(set, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))},
	}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	// The fake client doesn't assign UIDs or enforce UID delete preconditions.
	// Give each creation a distinct identity, even if it reuses a deleted name.
	created := 0
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(wc).
		WithObjects(ns, wc, set.DeepCopy(), pod.DeepCopy()).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if budget, ok := obj.(*policyv1.PodDisruptionBudget); ok {
				created++
				budget.UID = types.UID(fmt.Sprintf("budget-%d", created))
			}
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*policyv1.PodDisruptionBudget); ok {
				live := &policyv1.PodDisruptionBudget{}
				g.Expect(c.Get(ctx, client.ObjectKeyFromObject(obj), live)).To(Succeed())
				g.Expect(utils.IsManagedPDB(live)).To(BeTrue(), "must never delete a user budget")
				pre := (&client.DeleteOptions{}).ApplyOptions(opts).Preconditions
				g.Expect(pre).To(Equal(&metav1.Preconditions{UID: &live.UID, ResourceVersion: &live.ResourceVersion}))
			}
			return c.Delete(ctx, obj, opts...)
		},
	}).Build()
	return &cleanupFixture{WithWatch: c, set: set, pod: pod,
		clock:   clocktesting.NewFakeClock(time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)),
		request: reconcile.Request{NamespacedName: types.NamespacedName{Name: ns.Name}}}
}

// Reconstruct the reconciler to make sure a restart cannot reset the deadline.
func (f *cleanupFixture) reconciler() *WorkloadClassReconciler {
	return &WorkloadClassReconciler{Client: f.WithWatch, APIReader: f.WithWatch, Scheme: f.Scheme(), Clock: f.clock, EnableWorkloadPDBs: true}
}

func (f *cleanupFixture) sweep(t *testing.T) time.Duration {
	t.Helper()
	result, err := f.reconciler().reconcileBudgets(t.Context(), f.request)
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	return result.RequeueAfter
}

func (f *cleanupFixture) budgets(t *testing.T) []policyv1.PodDisruptionBudget {
	t.Helper()
	var list policyv1.PodDisruptionBudgetList
	NewWithT(t).Expect(f.List(t.Context(), &list, client.InNamespace(f.set.Namespace))).To(Succeed())
	return list.Items
}

func (f *cleanupFixture) budget(t *testing.T) policyv1.PodDisruptionBudget {
	t.Helper()
	items := f.budgets(t)
	g := NewWithT(t)
	g.Expect(items).To(HaveLen(1))
	g.Expect(items[0].Labels).To(HaveKeyWithValue(utils.WorkloadUIDLabel, string(f.set.UID)))
	g.Expect(items[0].UID).NotTo(BeEmpty())
	return items[0]
}

func TestBudgetCleanupScaleToZero(t *testing.T) {
	g := NewWithT(t)
	f := newCleanupFixture(t)
	f.sweep(t)
	uid := f.budget(t).UID
	g.Expect(f.Delete(t.Context(), f.pod)).To(Succeed())
	g.Expect(f.sweep(t)).To(Equal(testEmptyWorkloadGrace))
	f.clock.Step(testEmptyWorkloadGrace - time.Second)
	g.Expect(f.sweep(t)).To(Equal(time.Second))
	g.Expect(f.budget(t).UID).To(Equal(uid))

	// A returning replica cancels the deadline. A subsequent gap must start
	// a new grace period, even when it straddles the first deadline.
	f.pod.UID = "replacement"
	g.Expect(f.Create(t.Context(), f.pod)).To(Succeed())
	f.sweep(t)
	g.Expect(f.budget(t).UID).To(Equal(uid))
	g.Expect(f.Delete(t.Context(), f.pod)).To(Succeed())
	g.Expect(f.sweep(t)).To(Equal(testEmptyWorkloadGrace))
	f.clock.Step(testEmptyWorkloadGrace - time.Second)
	g.Expect(f.sweep(t)).To(Equal(time.Second))
	g.Expect(f.budget(t).UID).To(Equal(uid))
	f.clock.Step(time.Second)
	f.sweep(t)
	g.Expect(f.budgets(t)).To(BeEmpty())
}

func TestBudgetCleanupTerminatingSibling(t *testing.T) {
	g := NewWithT(t)
	f := newCleanupFixture(t)
	f.sweep(t)
	uid := f.budget(t).UID
	sibling := f.pod.DeepCopy()
	sibling.Name, sibling.UID = "data-1", "second"
	sibling.Finalizers = []string{"test.example.com/hold"}
	g.Expect(f.Create(t.Context(), sibling)).To(Succeed())
	g.Expect(f.Delete(t.Context(), sibling)).To(Succeed())
	f.sweep(t)
	f.clock.Step(2 * testEmptyWorkloadGrace)
	f.sweep(t)
	g.Expect(f.budget(t).UID).To(Equal(uid))
}

func TestBudgetCleanupDeletedParent(t *testing.T) {
	g := NewWithT(t)
	f := newCleanupFixture(t)
	f.sweep(t)
	original := f.budget(t)
	// Copy even the managed labels and annotations. Without the controller
	// reference this is not a managed object and must survive the sweep.
	user := original.DeepCopy()
	user.Name, user.UID, user.ResourceVersion = "user", "", ""
	user.OwnerReferences = nil
	user.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}}
	g.Expect(f.Create(t.Context(), user)).To(Succeed())
	g.Expect(f.Delete(t.Context(), f.set)).To(Succeed())
	// The Pod may still be in the cache. Deletion of its parent is definitive.
	f.sweep(t)
	remaining := f.budget(t)
	g.Expect(remaining.UID).To(Equal(user.UID))
	g.Expect(remaining.ResourceVersion).To(Equal(user.ResourceVersion))
}

func TestBudgetCleanupRecreatedParent(t *testing.T) {
	g := NewWithT(t)
	f := newCleanupFixture(t)
	f.sweep(t)
	old := f.budget(t)
	g.Expect(f.Delete(t.Context(), f.pod)).To(Succeed())
	g.Expect(f.sweep(t)).To(Equal(testEmptyWorkloadGrace))
	g.Expect(f.Delete(t.Context(), f.set)).To(Succeed())
	f.set.UID = "second-generation"
	g.Expect(f.Create(t.Context(), f.set)).To(Succeed())
	f.pod.UID = "new-pod"
	f.pod.OwnerReferences[0].UID = f.set.UID
	g.Expect(f.Create(t.Context(), f.pod)).To(Succeed())
	f.sweep(t)
	for _, budget := range f.budgets(t) {
		g.Expect(budget.UID).NotTo(Equal(old.UID), "a same-name replacement cannot inherit the old budget")
	}
	// Allow a second pass for controllers that wait for deletion before creation.
	f.sweep(t)
	g.Expect(f.budget(t).UID).NotTo(Equal(old.UID))
}

func TestBudgetCleanupLookupFailure(t *testing.T) {
	g := NewWithT(t)
	f := newCleanupFixture(t)
	f.sweep(t)
	g.Expect(f.Delete(t.Context(), f.pod)).To(Succeed())
	g.Expect(f.sweep(t)).To(Equal(testEmptyWorkloadGrace))
	original := f.budget(t)
	f.clock.Step(testEmptyWorkloadGrace)
	lookupErr := errors.New("workload lookup unavailable")
	r := f.reconciler()
	broken := interceptor.NewClient(f.WithWatch, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.StatefulSet); ok {
				return lookupErr
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r.Client, r.APIReader = broken, broken
	_, err := r.reconcileBudgets(t.Context(), f.request)
	g.Expect(err).To(MatchError(lookupErr))
	g.Expect(f.budget(t)).To(Equal(original))
}

func TestBudgetCleanupStaleOwnership(t *testing.T) {
	g := NewWithT(t)
	f := newCleanupFixture(t)
	f.sweep(t)
	cached := f.budget(t)
	g.Expect(f.Delete(t.Context(), f.set)).To(Succeed())
	live := cached.DeepCopy()
	live.OwnerReferences = nil
	g.Expect(f.Update(t.Context(), live)).To(Succeed())
	before := f.budget(t)
	// Simulate the stale informer observation that triggered this reconcile.
	// Only the uncached read sees the owner change before deletion.
	r := f.reconciler()
	r.Client = interceptor.NewClient(f.WithWatch, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if budget, ok := obj.(*policyv1.PodDisruptionBudget); ok && key == client.ObjectKeyFromObject(&cached) {
				cached.DeepCopyInto(budget)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if budgets, ok := list.(*policyv1.PodDisruptionBudgetList); ok {
				budgets.Items = []policyv1.PodDisruptionBudget{cached}
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	})
	_, err := r.reconcileBudgets(t.Context(), f.request)
	if err != nil && !apierrors.IsConflict(err) {
		t.Fatal(err)
	}
	g.Expect(f.budget(t)).To(Equal(before))
}

func TestEmptyBudgetDoesNotCoverAnotherWorkload(t *testing.T) {
	g := NewWithT(t)
	f := newCleanupFixture(t)
	f.sweep(t)
	original := f.budget(t)
	g.Expect(f.Delete(t.Context(), f.pod)).To(Succeed())
	g.Expect(f.sweep(t)).To(Equal(testEmptyWorkloadGrace))
	f.set.Name, f.set.UID = "other", "other-uid"
	g.Expect(f.Create(t.Context(), f.set)).To(Succeed())
	f.pod.Name, f.pod.UID = "other-0", "new-pod"
	f.pod.OwnerReferences[0] = *metav1.NewControllerRef(f.set, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))
	g.Expect(f.Create(t.Context(), f.pod)).To(Succeed())
	f.sweep(t)
	g.Expect(f.budget(t).UID).NotTo(Equal(original.UID))
}
