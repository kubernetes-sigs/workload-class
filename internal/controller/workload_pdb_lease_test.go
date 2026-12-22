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
	"math"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/reference"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

type budgetLeaseFixture struct {
	*cleanupFixture
	requester, competitor api.Subject
	managerNamespace      string
}

func newBudgetLeaseFixture(t *testing.T) *budgetLeaseFixture {
	t.Helper()
	f := &budgetLeaseFixture{
		cleanupFixture:   newCleanupFixture(t),
		requester:        api.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "operations", Name: "drain"},
		competitor:       api.Subject{Kind: rbacv1.UserKind, Name: "other"},
		managerNamespace: "workload-class-system",
	}
	wc := f.currentClass(t)
	wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow = []api.Subject{f.requester, f.competitor}
	NewWithT(t).Expect(f.Update(t.Context(), wc)).To(Succeed())
	f.reconcileLease(t)
	expectUnleasedBudget(t, f.budget(t), math.MaxInt32)
	return f
}

func (f *budgetLeaseFixture) currentClass(t *testing.T) *api.WorkloadClass {
	t.Helper()
	wc := &api.WorkloadClass{}
	NewWithT(t).Expect(f.Get(t.Context(), client.ObjectKey{Namespace: f.set.Namespace, Name: "class"}, wc)).To(Succeed())
	return wc
}

// Reconstruct the reconciler each time: the PDB itself must carry the grant
// and the original deadline across leader changes.
func (f *budgetLeaseFixture) reconcileLease(t *testing.T) time.Duration {
	t.Helper()
	r := f.reconciler()
	r.LeaseManagerNamespace = f.managerNamespace
	result, err := r.reconcileBudgets(t.Context(), f.request)
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	return result.RequeueAfter
}

func (f *budgetLeaseFixture) hint(t *testing.T, name string, subject api.Subject) *eventsv1.Event {
	t.Helper()
	g := NewWithT(t)
	// Use the recorder's actual reference builder, including the live versions.
	pod := &corev1.Pod{}
	g.Expect(f.Get(t.Context(), client.ObjectKeyFromObject(f.pod), pod)).To(Succeed())
	budget := f.budget(t)
	regarding, err := reference.GetReference(f.Scheme(), pod)
	g.Expect(err).NotTo(HaveOccurred())
	related, err := reference.GetReference(f.Scheme(), &budget)
	g.Expect(err).NotTo(HaveOccurred())
	now := f.clock.Now()
	return &eventsv1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: name, UID: types.UID(name), CreationTimestamp: metav1.NewTime(now)},
		Regarding:  *regarding, Related: related, EventTime: metav1.NewMicroTime(now),
		ReportingController: LeaseReporter, ReportingInstance: LeaseReporter + "-test",
		Type: corev1.EventTypeNormal, Reason: LeaseRequestReason, Action: leaseRequestAction(subject, now),
	}
}

func expectUnleasedBudget(t *testing.T, budget policyv1.PodDisruptionBudget, minAvailable int32) {
	t.Helper()
	g := NewWithT(t)
	g.Expect(budget.Annotations).NotTo(HaveKey(utils.BypassOwnerAnnotation))
	g.Expect(budget.Annotations).NotTo(HaveKey(utils.BypassExpirationAnnotation))
	g.Expect(budget.Spec.MinAvailable).To(HaveValue(Equal(intstr.FromInt32(minAvailable))))
	g.Expect(budget.Spec.MaxUnavailable).To(BeNil())
}

func (f *budgetLeaseFixture) expectLease(t *testing.T, holder api.Subject, until time.Time) policyv1.PodDisruptionBudget {
	t.Helper()
	g := NewWithT(t)
	budget := f.budget(t)
	lease, active := utils.ActivePDBLease(&budget, f.clock.Now())
	g.Expect(active).To(BeTrue())
	g.Expect(lease.Owner).To(Equal(holder))
	g.Expect(lease.Expiration).To(BeTemporally("==", until))
	g.Expect(budget.Spec.MinAvailable).To(HaveValue(Equal(intstr.FromInt32(0))))
	g.Expect(budget.Spec.MaxUnavailable).To(BeNil())
	return budget
}

func TestBudgetLeaseDeadlineAcrossRestart(t *testing.T) {
	g := NewWithT(t)
	f := newBudgetLeaseFixture(t)
	sibling := f.pod.DeepCopy()
	sibling.Name, sibling.UID = "data-1", "second"
	sibling.Spec.TerminationGracePeriodSeconds = ptr.To(int64(45))
	g.Expect(f.Create(t.Context(), sibling)).To(Succeed())
	g.Expect(f.Create(t.Context(), f.hint(t, "request", f.requester))).To(Succeed())
	deadline := f.clock.Now().Add(45 * time.Second)
	g.Expect(f.reconcileLease(t)).To(Equal(45 * time.Second))
	opened := f.expectLease(t, f.requester, deadline)

	// Even fresh requests referencing the open budget cannot renew or preempt.
	f.clock.Step(5 * time.Second)
	g.Expect(f.Create(t.Context(), f.hint(t, "retry", f.requester))).To(Succeed())
	g.Expect(f.Create(t.Context(), f.hint(t, "competing", f.competitor))).To(Succeed())
	g.Expect(f.reconcileLease(t)).To(Equal(40 * time.Second))
	g.Expect(f.expectLease(t, f.requester, deadline).ResourceVersion).To(Equal(opened.ResourceVersion))
	f.clock.Step(39 * time.Second)
	g.Expect(f.reconcileLease(t)).To(Equal(time.Second))
	f.expectLease(t, f.requester, deadline)

	// Leave the old Events in the API server. Neither replay nor a restart
	// should reopen the budget when the exclusive deadline is reached.
	f.clock.Step(time.Second)
	f.reconcileLease(t)
	closed := f.budget(t)
	expectUnleasedBudget(t, closed, math.MaxInt32)
	g.Expect(closed.UID).To(Equal(opened.UID))
	f.reconcileLease(t)
	g.Expect(f.budget(t).ResourceVersion).To(Equal(closed.ResourceVersion))
}

func TestBudgetLeaseGraceAndSelector(t *testing.T) {
	for _, tc := range []struct {
		name         string
		first, other *int64
		want         time.Duration
	}{
		{"unset defaults to thirty seconds", nil, ptr.To(int64(4)), 30 * time.Second},
		{"zero only uses retry fallback", ptr.To(int64(0)), ptr.To(int64(0)), 30 * time.Second},
		{"positive maximum is not floored", ptr.To(int64(0)), ptr.To(int64(4)), 4 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newBudgetLeaseFixture(t)
			wc := f.currentClass(t)
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"role": "leader"}}
			g.Expect(f.Update(t.Context(), wc)).To(Succeed())
			other := f.pod.DeepCopy()
			other.Name, other.UID = "data-1", "second"
			other.Spec.TerminationGracePeriodSeconds = tc.other
			g.Expect(f.Create(t.Context(), other)).To(Succeed())
			pod := &corev1.Pod{}
			g.Expect(f.Get(t.Context(), client.ObjectKeyFromObject(f.pod), pod)).To(Succeed())
			pod.Labels["role"] = "leader"
			pod.Spec.TerminationGracePeriodSeconds = tc.first
			g.Expect(f.Update(t.Context(), pod)).To(Succeed())
			f.reconcileLease(t)

			// The other replica contributes to workload grace but is outside
			// this partition's selector, so cannot request this lease.
			wrong := f.hint(t, "outside", f.requester)
			ref, err := reference.GetReference(f.Scheme(), other)
			g.Expect(err).NotTo(HaveOccurred())
			wrong.Regarding = *ref
			g.Expect(f.Create(t.Context(), wrong)).To(Succeed())
			f.reconcileLease(t)
			expectUnleasedBudget(t, f.budget(t), math.MaxInt32)
			g.Expect(f.Create(t.Context(), f.hint(t, "inside", f.requester))).To(Succeed())
			g.Expect(f.reconcileLease(t)).To(Equal(tc.want))
			f.expectLease(t, f.requester, f.clock.Now().Add(tc.want))
			// A short lease can expire while the original hint is still fresh.
			f.clock.Step(tc.want)
			f.reconcileLease(t)
			expectUnleasedBudget(t, f.budget(t), math.MaxInt32)
		})
	}
}

func TestBudgetLeaseRejectsInvalidHints(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*budgetLeaseFixture, *eventsv1.Event)
	}{
		{"different Pod UID", func(_ *budgetLeaseFixture, e *eventsv1.Event) { e.Regarding.UID = "old-pod" }},
		{"different Pod version", func(_ *budgetLeaseFixture, e *eventsv1.Event) { e.Regarding.ResourceVersion = "old-version" }},
		{"different PDB UID", func(_ *budgetLeaseFixture, e *eventsv1.Event) { e.Related.UID = "old-pdb" }},
		{"different PDB namespace", func(_ *budgetLeaseFixture, e *eventsv1.Event) { e.Related.Namespace = "other" }},
		{"different PDB version", func(_ *budgetLeaseFixture, e *eventsv1.Event) { e.Related.ResourceVersion = "old-version" }},
		{"missing PDB reference", func(_ *budgetLeaseFixture, e *eventsv1.Event) { e.Related = nil }},
		{"wrong reporter", func(_ *budgetLeaseFixture, e *eventsv1.Event) { e.ReportingController = "other" }},
		{"wrong reason", func(_ *budgetLeaseFixture, e *eventsv1.Event) { e.Reason = "Unrelated" }},
		{"stale request", func(f *budgetLeaseFixture, _ *eventsv1.Event) { f.clock.Step(time.Hour) }},
		{"wrong service account namespace", func(f *budgetLeaseFixture, e *eventsv1.Event) {
			other := f.requester
			other.Namespace = "different"
			e.Action = leaseRequestAction(other, f.clock.Now())
		}},
		{"manager namespace", func(f *budgetLeaseFixture, _ *eventsv1.Event) { f.managerNamespace = f.set.Namespace }},
		{"leasing disabled", func(f *budgetLeaseFixture, _ *eventsv1.Event) { f.managerNamespace = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newBudgetLeaseFixture(t)
			hint := f.hint(t, "request", f.requester)
			tc.modify(f, hint)
			g.Expect(f.Create(t.Context(), hint)).To(Succeed())
			before := f.budget(t)
			f.reconcileLease(t)
			g.Expect(f.budget(t)).To(Equal(before))
		})
	}
}

func TestBudgetLeaseRevocation(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*api.WorkloadClass)
		min  int32
	}{
		{"holder removed", func(wc *api.WorkloadClass) {
			wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow = wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow[1:]
		}, math.MaxInt32},
		{"window opens", func(wc *api.WorkloadClass) { wc.Status.MaintenanceReadiness = api.ReadinessReady }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newBudgetLeaseFixture(t)
			g.Expect(f.Create(t.Context(), f.hint(t, "request", f.requester))).To(Succeed())
			f.reconcileLease(t)
			f.expectLease(t, f.requester, f.clock.Now().Add(30*time.Second))
			wc := f.currentClass(t)
			tc.edit(wc)
			status := wc.Status
			g.Expect(f.Update(t.Context(), wc)).To(Succeed())
			wc.Status = status
			g.Expect(f.Status().Update(t.Context(), wc)).To(Succeed())
			f.reconcileLease(t)
			expectUnleasedBudget(t, f.budget(t), tc.min)
		})
	}
}

func TestBudgetLeaseHandover(t *testing.T) {
	g := NewWithT(t)
	f := newBudgetLeaseFixture(t)
	g.Expect(f.Create(t.Context(), f.hint(t, "request", f.requester))).To(Succeed())
	f.reconcileLease(t)
	opened := f.expectLease(t, f.requester, f.clock.Now().Add(30*time.Second))

	// Even an identical allow list does not transfer a grant to a new owner.
	next := f.currentClass(t)
	next.ObjectMeta = metav1.ObjectMeta{Name: "next", Namespace: f.set.Namespace, UID: "next-class", Generation: 1}
	status := next.Status
	g.Expect(f.Create(t.Context(), next)).To(Succeed())
	next.Status = status
	g.Expect(f.Status().Update(t.Context(), next)).To(Succeed())
	ns := &corev1.Namespace{}
	g.Expect(f.Get(t.Context(), client.ObjectKey{Name: f.set.Namespace}, ns)).To(Succeed())
	metav1.SetMetaDataLabel(&ns.ObjectMeta, api.EnforcedWorkloadClassLabel, next.Name)
	g.Expect(f.Update(t.Context(), ns)).To(Succeed())
	writes := 0
	f.WithWatch = interceptor.NewClient(f.WithWatch, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if budget, ok := obj.(*policyv1.PodDisruptionBudget); ok {
				writes++
				g.Expect(budget.UID).To(Equal(opened.UID))
				g.Expect(budget.ResourceVersion).To(Equal(opened.ResourceVersion))
				g.Expect(metav1.IsControlledBy(budget, next)).To(BeTrue())
				expectUnleasedBudget(t, *budget, math.MaxInt32)
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	f.reconcileLease(t)
	f.reconcileLease(t)
	g.Expect(writes).To(Equal(1))
	g.Expect(f.budget(t).UID).To(Equal(opened.UID))
}

func TestBudgetLeaseEarliestRequestWins(t *testing.T) {
	g := NewWithT(t)
	f := newBudgetLeaseFixture(t)
	// The earlier request arrives last and also sorts after its competitor by name.
	first := f.hint(t, "z-first", f.requester)
	f.clock.Step(time.Second)
	g.Expect(f.Create(t.Context(), f.hint(t, "a-second", f.competitor))).To(Succeed())
	g.Expect(f.Create(t.Context(), first)).To(Succeed())
	f.reconcileLease(t)
	f.expectLease(t, f.requester, f.clock.Now().Add(30*time.Second))
}

func TestBudgetLeaseStaleClassCache(t *testing.T) {
	g := NewWithT(t)
	f := newBudgetLeaseFixture(t)
	g.Expect(f.Create(t.Context(), f.hint(t, "request", f.requester))).To(Succeed())
	// The cached plan sees an eligible subject, but the uncached read sees
	// that the allowed list has changed since this plan was built.
	r := f.reconciler()
	r.LeaseManagerNamespace = f.managerNamespace
	r.APIReader = interceptor.NewClient(f.WithWatch, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if wc, ok := obj.(*api.WorkloadClass); ok {
				wc.ResourceVersion = "newer"
				wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow = nil
			}
			return nil
		},
	})
	_, err := r.reconcileBudgets(t.Context(), f.request)
	g.Expect(err).NotTo(HaveOccurred())
	expectUnleasedBudget(t, f.budget(t), math.MaxInt32)
}

func TestBudgetLeaseConflictingGrant(t *testing.T) {
	g := NewWithT(t)
	f := newBudgetLeaseFixture(t)
	g.Expect(f.Create(t.Context(), f.hint(t, "request", f.requester))).To(Succeed())
	deadline := f.clock.Now().Add(15 * time.Second)
	inserted := false
	f.WithWatch = interceptor.NewClient(f.WithWatch, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if budget, ok := obj.(*policyv1.PodDisruptionBudget); ok && !inserted {
				inserted = true
				live := &policyv1.PodDisruptionBudget{}
				g.Expect(c.Get(ctx, client.ObjectKeyFromObject(budget), live)).To(Succeed())
				g.Expect(utils.SetPDBLease(live, f.competitor, deadline)).To(Succeed())
				g.Expect(c.Update(ctx, live)).To(Succeed())
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	r := f.reconciler()
	r.LeaseManagerNamespace = f.managerNamespace
	_, err := r.reconcileBudgets(t.Context(), f.request)
	if err != nil && !apierrors.IsConflict(err) {
		t.Fatal(err)
	}
	g.Expect(inserted).To(BeTrue())
	f.reconcileLease(t)
	f.expectLease(t, f.competitor, deadline)
}

func TestBudgetLeaseClosesDuringEmptyGrace(t *testing.T) {
	g := NewWithT(t)
	f := newBudgetLeaseFixture(t)
	g.Expect(f.Create(t.Context(), f.hint(t, "request", f.requester))).To(Succeed())
	f.reconcileLease(t)
	opened := f.expectLease(t, f.requester, f.clock.Now().Add(30*time.Second))
	g.Expect(f.Delete(t.Context(), f.pod)).To(Succeed())
	g.Expect(f.reconcileLease(t)).To(Equal(testEmptyWorkloadGrace))
	current := f.budget(t)
	g.Expect(current.UID).To(Equal(opened.UID))
	expectUnleasedBudget(t, current, math.MaxInt32)
}

func TestBudgetLeaseExpiresWithPendingSibling(t *testing.T) {
	g := NewWithT(t)
	f := newBudgetLeaseFixture(t)
	g.Expect(f.Create(t.Context(), f.hint(t, "request", f.requester))).To(Succeed())
	f.reconcileLease(t)
	f.clock.Step(10 * time.Second)
	g.Expect(f.Create(t.Context(), &api.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "new-class", Namespace: f.set.Namespace, UID: "pending"}})).To(Succeed())
	g.Expect(f.reconcileLease(t)).To(Equal(20 * time.Second))
	f.clock.Step(20 * time.Second)
	f.reconcileLease(t)
	expectUnleasedBudget(t, f.budget(t), math.MaxInt32)
}
