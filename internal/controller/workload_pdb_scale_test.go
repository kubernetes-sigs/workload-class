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
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

const scaleNamespace = "budget-scale"

// Count attempted writes from the WorkloadClass controller, not changes to
// resourceVersion: the disruption controller also writes PDB status.
type budgetWriteCounter struct {
	client.Client
	creates, updates, patches, deletes int
}

func (c *budgetWriteCounter) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if pdb, ok := obj.(*policyv1.PodDisruptionBudget); ok {
		c.creates++
		// Unlike the API server, the fake client doesn't allocate UIDs.
		pdb.UID = types.UID(fmt.Sprintf("budget-%d", c.creates))
	}
	return c.Client.Create(ctx, obj, opts...)
}

func (c *budgetWriteCounter) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if _, ok := obj.(*policyv1.PodDisruptionBudget); ok {
		c.updates++
	}
	return c.Client.Update(ctx, obj, opts...)
}

func (c *budgetWriteCounter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*policyv1.PodDisruptionBudget); ok {
		c.patches++
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *budgetWriteCounter) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*policyv1.PodDisruptionBudget); ok {
		c.deletes++
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func (c *budgetWriteCounter) writes() int {
	return c.creates + c.updates + c.patches + c.deletes
}

func scaleMeta(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: scaleNamespace, UID: types.UID(name)}
}

func scaleClass(name string, created int64, match map[string]string) *workloadsv1alpha1.WorkloadClass {
	wc := &workloadsv1alpha1.WorkloadClass{ObjectMeta: scaleMeta(name)}
	wc.CreationTimestamp = metav1.NewTime(time.Unix(created, 0))
	wc.Generation = 1
	wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: match}
	wc.Status.MaintenanceReadiness = workloadsv1alpha1.ReadinessNotReady
	wc.Status.Conditions = []metav1.Condition{{
		Type: workloadsv1alpha1.ConditionTypeValidated, ObservedGeneration: wc.Generation,
		Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed,
	}}
	return wc
}

func scaleReplicaSet(dep *appsv1.Deployment, revision string) *appsv1.ReplicaSet {
	rs := &appsv1.ReplicaSet{ObjectMeta: scaleMeta(dep.Name + "-" + revision)}
	rs.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(dep, appsv1.SchemeGroupVersion.WithKind("Deployment"))}
	rs.Spec.Selector = dep.Spec.Selector.DeepCopy()
	rs.Spec.Selector.MatchLabels["pod-template-hash"] = revision
	return rs
}

func scalePod(rs *appsv1.ReplicaSet, i int) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: scaleMeta(fmt.Sprintf("%s-%d", rs.Name, i))}
	pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))}
	pod.Labels = maps.Clone(rs.Spec.Selector.MatchLabels)
	pod.Status.Phase = corev1.PodRunning
	return pod
}

type scaleScenario struct {
	*budgetWriteCounter
	reconciler *WorkloadClassReconciler
}

func newScaleScenario(workloads, replicas int) *scaleScenario {
	s := runtime.NewScheme()
	utilruntime.Must(corev1.AddToScheme(s))
	utilruntime.Must(appsv1.AddToScheme(s))
	utilruntime.Must(policyv1.AddToScheme(s))
	utilruntime.Must(workloadsv1alpha1.AddToScheme(s))
	objects := make([]client.Object, 0, 2+(2+replicas)*workloads)
	objects = append(objects,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: scaleNamespace}},
		scaleClass("default", 20, map[string]string{}),
	)
	for i := range workloads {
		dep := &appsv1.Deployment{ObjectMeta: scaleMeta(fmt.Sprintf("app-%d", i))}
		dep.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": dep.Name}}
		dep.Spec.Replicas = ptr.To(int32(replicas))
		rs := scaleReplicaSet(dep, "v1")
		objects = append(objects, dep, rs)
		for j := range replicas {
			objects = append(objects, scalePod(rs, j))
		}
	}
	c := &budgetWriteCounter{Client: fake.NewClientBuilder().WithScheme(s).WithObjects(objects...).
		WithStatusSubresource(&workloadsv1alpha1.WorkloadClass{}).Build()}
	return &scaleScenario{c, &WorkloadClassReconciler{
		Client: c, Scheme: s, EnableWorkloadPDBs: true,
		Clock: clocktesting.NewFakeClock(time.Unix(100, 0)),
	}}
}

// Check the actual selected Pod UIDs, not only the number of budgets. A PDB
// selecting the wrong ReplicaSet, class or workload must not satisfy the test.
func (s *scaleScenario) check(t *testing.T, wantPods, wantBudgets int) map[string]types.UID {
	t.Helper()
	ctx := t.Context()
	key := reconcile.Request{NamespacedName: types.NamespacedName{Name: scaleNamespace}}
	if _, err := s.reconciler.reconcileBudgets(ctx, key); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	var budgets policyv1.PodDisruptionBudgetList
	if err := s.List(ctx, &pods, client.InNamespace(scaleNamespace)); err != nil {
		t.Fatal(err)
	}
	if err := s.List(ctx, &budgets, client.InNamespace(scaleNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != wantPods || len(budgets.Items) != wantBudgets {
		t.Fatalf("got %d pods, %d budgets; want %d pods, %d budgets", len(pods.Items), len(budgets.Items), wantPods, wantBudgets)
	}
	seen := map[types.UID]string{}
	uids := map[string]types.UID{}
	for i := range budgets.Items {
		pdb := &budgets.Items[i]
		owner := metav1.GetControllerOf(pdb)
		if owner == nil || pdb.UID == "" {
			t.Fatalf("PDB %s missing owner or UID", pdb.Name)
		}
		uids[pdb.Name] = pdb.UID
		selector, err := metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
		if err != nil {
			t.Fatal(err)
		}
		before := len(seen)
		for j := range pods.Items {
			pod := &pods.Items[j]
			if !selector.Matches(labels.Set(pod.Labels)) {
				continue
			}
			if other, found := seen[pod.UID]; found {
				t.Fatalf("Pod %s selected by both %s and %s", pod.UID, other, pdb.Name)
			}
			seen[pod.UID] = pdb.Name
			wantOwner := "default"
			if pod.Labels["role"] == "primary" {
				wantOwner = "primary"
			}
			if owner.UID != types.UID(wantOwner) || pdb.Labels[utils.WorkloadUIDLabel] != pod.Labels["app"] {
				t.Fatalf("Pod %s: PDB %s has wrong class or workload: %s, %v", pod.UID, pdb.Name, owner.UID, pdb.Labels)
			}
		}
		if len(seen) == before {
			t.Fatalf("PDB %s matched no Pods", pdb.Name)
		}
	}
	if len(seen) != wantPods {
		t.Fatalf("covered %d distinct Pods; want %d", len(seen), wantPods)
	}
	return uids
}

func TestWorkloadBudgetReplicaChurn(t *testing.T) {
	s := newScaleScenario(1, 3)
	original := s.check(t, 3, 1)
	if s.creates != 1 || s.writes() != 1 {
		t.Fatalf("initial reconcile: got %d writes, want one create", s.writes())
	}
	checkStable := func(count int) {
		t.Helper()
		if got := s.check(t, count, 1); !maps.Equal(got, original) || s.writes() != 1 {
			t.Fatalf("%d replicas: budgets %v, want %v; extra writes: create=%d update=%d patch=%d delete=%d",
				count, got, original, s.creates-1, s.updates, s.patches, s.deletes)
		}
	}
	ctx := t.Context()
	dep := &appsv1.Deployment{ObjectMeta: scaleMeta("app-0")}
	if err := s.Get(ctx, client.ObjectKeyFromObject(dep), dep); err != nil {
		t.Fatal(err)
	}
	old := scaleReplicaSet(dep, "v1")
	for _, count := range []int{5, 3} {
		dep.Spec.Replicas = ptr.To(int32(count))
		if err := s.Update(ctx, dep); err != nil {
			t.Fatal(err)
		}
		for i := 3; i < 5; i++ {
			pod := scalePod(old, i)
			if count == 5 {
				if err := s.Create(ctx, pod); err != nil {
					t.Fatal(err)
				}
			} else if err := s.Delete(ctx, pod); err != nil {
				t.Fatal(err)
			}
		}
		checkStable(count)
	}
	// Reconcile at peak surge and after each old Pod disappears. The PDB must
	// keep selecting both revisions through the entire rollout.
	next := scaleReplicaSet(dep, "v2")
	if err := s.Create(ctx, next); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := s.Create(ctx, scalePod(next, i)); err != nil {
			t.Fatal(err)
		}
		checkStable(4)
		if err := s.Delete(ctx, scalePod(old, i)); err != nil {
			t.Fatal(err)
		}
		checkStable(3)
	}
}

func TestWorkloadBudgetCardinality(t *testing.T) {
	for _, replicas := range []int{1, 100} {
		t.Run(fmt.Sprintf("%d replicas per Deployment", replicas), func(t *testing.T) {
			s := newScaleScenario(10, replicas)
			original := s.check(t, 10*replicas, 10)
			if s.creates != 10 || s.writes() != 10 {
				t.Fatalf("initial reconcile: got %d writes, want ten creates", s.writes())
			}
			if got := s.check(t, 10*replicas, 10); !maps.Equal(original, got) || s.writes() != 10 {
				t.Fatalf("repeated reconcile changed budgets: %v, %d total writes", got, s.writes())
			}
			if replicas == 1 {
				return
			}
			ctx := t.Context()
			if err := s.Create(ctx, scaleClass("primary", 10, map[string]string{"role": "primary"})); err != nil {
				t.Fatal(err)
			}
			pod := &corev1.Pod{ObjectMeta: scaleMeta("app-0-v1-0")}
			if err := s.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
				t.Fatal(err)
			}
			pod.Labels["role"] = "primary"
			if err := s.Update(ctx, pod); err != nil {
				t.Fatal(err)
			}
			split := s.check(t, 10*replicas, 11)
			writes := s.writes()
			if got := s.check(t, 10*replicas, 11); !maps.Equal(split, got) || s.writes() != writes {
				t.Fatalf("split did not converge: %v, %d additional writes", got, s.writes()-writes)
			}
		})
	}
}

func TestMalformedSiblingDoesNotBlockBudgetSync(t *testing.T) {
	s := newScaleScenario(1, 1)
	invalid := scaleClass("invalid", 1, nil)
	invalid.Spec.PodSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn}}}
	if err := s.Create(t.Context(), invalid); err != nil {
		t.Fatal(err)
	}
	s.check(t, 1, 1)
}
