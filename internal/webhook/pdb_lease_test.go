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

package webhook

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	api "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

func TestLeaseAdmission(t *testing.T) {
	s := runtime.NewScheme()
	if err := scheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := api.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	user := api.Subject{Kind: "User", Name: "autoscaler"}
	group := api.Subject{Kind: "Group", Name: "drainers"}
	sa := api.Subject{Kind: "ServiceAccount", Namespace: "system", Name: "operator"}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "app"}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "frontend-1", UID: "pod-uid", Labels: map[string]string{"app": "frontend"}}}
	wc := &api.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "restricted", UID: "wc-uid", Generation: 2, ResourceVersion: "100"},
		Spec: api.WorkloadClassSpec{
			PodSelector:      &metav1.LabelSelector{},
			DisruptionPolicy: api.DisruptionPolicy{AllowedDisruptionsOutsideOfWindow: []api.Subject{user, group, sa}},
		},
		Status: api.WorkloadClassStatus{
			MaintenanceReadiness: api.ReadinessNotReady,
			Conditions:           []metav1.Condition{{Type: api.ConditionTypeValidated, Status: metav1.ConditionTrue, Reason: api.ReasonValidationPassed, ObservedGeneration: 2}},
		},
	}
	closed := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{
		Namespace: ns.Name, Name: utils.PDBName("Deployment", "frontend", ""), UID: "budget-uid", ResourceVersion: "123",
		Annotations:     map[string]string{utils.WorkloadKindAnnotation: "Deployment", utils.WorkloadNameAnnotation: "frontend"},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(wc, api.GroupVersion.WithKind("WorkloadClass"))},
	}}
	selector := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{"frontend"}}}}
	if err := utils.SyncPDBWithWorkloadClass(wc, closed, selector, "deployment-uid"); err != nil {
		t.Fatal(err)
	}
	expires := time.Now().UTC().Add(time.Hour)
	leased := func(holder api.Subject, expiration time.Time) *policyv1.PodDisruptionBudget {
		pdb := closed.DeepCopy()
		if err := utils.SetPDBLease(pdb, holder, expiration); err != nil {
			t.Fatal(err)
		}
		return pdb
	}
	userPDB := closed.DeepCopy()
	userPDB.Name = "manual"
	userPDB.OwnerReferences = nil
	userPDB.Spec.Selector = &metav1.LabelSelector{}
	foreign := closed.DeepCopy()
	foreign.Namespace = "other"
	unrelated := closed.DeepCopy()
	unrelated.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}}
	wrongOwner := closed.DeepCopy()
	wrongOwner.OwnerReferences[0].UID = "previous-class-uid"
	stale := leased(user, time.Now().Add(-time.Minute))
	malformed := leased(user, expires)
	malformed.Annotations[utils.BypassOwnerAnnotation] = "invalid"
	current := leased(sa, expires)
	checker := authv1.UserInfo{Username: user.Name}
	operator := authv1.UserInfo{Username: "system:serviceaccount:system:operator"}
	member := authv1.UserInfo{Username: user.Name, Groups: []string{group.Name}}

	// The API server already sees a leased budget and the new class revision,
	// while a lagging webhook replica may still observe an open window.
	liveWC := wc.DeepCopy()
	liveWC.ResourceVersion = "101"
	revoked := liveWC.DeepCopy()
	revoked.Generation++
	revoked.Status.Conditions[0].ObservedGeneration = revoked.Generation
	revoked.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow = []api.Subject{user}
	relabeled := pod.DeepCopy()
	relabeled.Labels["app"] = "other"
	relabeledBudget := current.DeepCopy()
	relabeledBudget.Spec.Selector = unrelated.Spec.Selector
	replacement := pod.DeepCopy()
	replacement.UID = "replacement-uid"
	adopted := pod.DeepCopy()
	adopted.OwnerReferences = []metav1.OwnerReference{{Name: "new-owner", UID: "owner-uid"}}
	enforced := ns.DeepCopy()
	enforced.Labels = map[string]string{api.EnforcedWorkloadClassLabel: "enforced"}
	otherClass := wc.DeepCopy()
	otherClass.Name = "enforced"
	otherClass.UID = "enforced-uid"
	otherClass.Spec.PodSelector = nil
	for _, tc := range []struct {
		name                         string
		caller                       authv1.UserInfo
		cached, live                 *policyv1.PodDisruptionBudget
		extra                        *policyv1.PodDisruptionBudget
		liveObjects                  []client.Object
		missingClass                 bool
		dryRun, disabled, failLookup bool
		readiness                    api.MaintenanceReadiness
		wantCode                     int32
		wantHint                     api.Subject
		message                      string
	}{
		{name: "first real request", caller: checker, cached: closed, wantCode: 429, wantHint: user},
		{name: "service account request", caller: operator, cached: closed, wantCode: 429, wantHint: sa},
		{name: "first matching subject", caller: member, cached: closed, wantCode: 429, wantHint: user},
		{name: "group request", caller: authv1.UserInfo{Username: "another", Groups: member.Groups}, cached: closed, wantCode: 429, wantHint: group},
		{name: "closed dry run", caller: checker, cached: closed, dryRun: true, wantCode: 200},
		{name: "expired dry run", caller: checker, cached: stale, dryRun: true, wantCode: 429},
		{name: "malformed dry run", caller: checker, cached: malformed, dryRun: true, wantCode: 429},
		{name: "expired real request", caller: checker, cached: stale, wantCode: 429, wantHint: user},
		{name: "holder retry", caller: operator, cached: current, wantCode: 200},
		{name: "holder dry run", caller: operator, cached: current, dryRun: true, wantCode: 200},
		{name: "second matching subject holds lease", caller: member, cached: leased(group, expires), wantCode: 200},
		{name: "competing subject", caller: checker, cached: current, wantCode: 403, message: "held by ServiceAccount system/operator until " + expires.Format(time.RFC3339Nano)},
		{name: "competing dry run", caller: checker, cached: current, dryRun: true, wantCode: 403},
		{name: "removed group holder", caller: member, cached: leased(api.Subject{Kind: "Group", Name: "removed"}, expires), wantCode: 403},
		{name: "same service account name in wrong namespace", caller: authv1.UserInfo{Username: "system:serviceaccount:other:operator"}, cached: current, wantCode: 403},
		{name: "no managed PDB", caller: checker, wantCode: 200},
		{name: "user PDB", caller: checker, cached: userPDB, wantCode: 200},
		{name: "nonmatching selector", caller: checker, cached: unrelated, wantCode: 200},
		{name: "another namespace", caller: checker, cached: foreign, wantCode: 200},
		{name: "overlap during transition", caller: checker, cached: closed, extra: userPDB, wantCode: 500},
		{name: "owner handover", caller: checker, cached: wrongOwner, wantCode: 429},
		{name: "cache missed budget", caller: checker, live: current, wantCode: 403},
		{name: "cached closed budget open for competitor", caller: checker, cached: closed, live: current, dryRun: true, wantCode: 403},
		{name: "cache has previous owner", caller: checker, cached: leased(user, expires), live: current, wantCode: 403},
		{name: "live lookup failure", caller: operator, cached: current, failLookup: true, wantCode: 500},
		{name: "no live lookup to request a closed budget", caller: checker, cached: closed, failLookup: true, wantCode: 429, wantHint: user},
		{name: "feature disabled", caller: checker, cached: current, disabled: true, wantCode: 200},
		{name: "unchanged holder", caller: operator, cached: current, live: current, liveObjects: []client.Object{ns, pod, wc}, wantCode: 200},
		{name: "window closed with lease for competitor", caller: checker, readiness: api.ReadinessReady, live: current, liveObjects: []client.Object{ns, pod, liveWC}, wantCode: 429},
		{name: "holder revoked", caller: operator, cached: current, live: current, liveObjects: []client.Object{ns, pod, revoked}, wantCode: 429},
		{name: "Pod relabeled into competitor's budget", caller: checker, live: relabeledBudget, liveObjects: []client.Object{ns, relabeled, wc}, dryRun: true, wantCode: 429},
		{name: "Pod replaced", caller: operator, cached: current, live: current, liveObjects: []client.Object{ns, replacement, wc}, wantCode: 429},
		{name: "Pod adopted", caller: operator, cached: current, live: current, liveObjects: []client.Object{ns, adopted, wc}, wantCode: 429},
		{name: "new enforced class", caller: checker, readiness: api.ReadinessReady, live: current, liveObjects: []client.Object{enforced, pod, wc, otherClass}, wantCode: 429},
		{name: "new matching class", caller: checker, missingClass: true, live: current, liveObjects: []client.Object{ns, pod, liveWC}, wantCode: 429},
		{name: "still no class", caller: checker, missingClass: true, liveObjects: []client.Object{ns, pod}, wantCode: 200},
		{name: "Pod lookup failure on cached allow", caller: checker, readiness: api.ReadinessReady, liveObjects: []client.Object{ns, wc}, wantCode: 500},
		{name: "cached policy denial needs no confirmation", caller: authv1.UserInfo{Username: "unlisted"}, failLookup: true, wantCode: 403},
		{name: "open window", caller: checker, cached: current, readiness: api.ReadinessReady, wantCode: 200},
		{name: "overdue", caller: checker, cached: current, readiness: api.ReadinessOverdue, wantCode: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := wc.DeepCopy()
			if tc.readiness != "" {
				w.Status.MaintenanceReadiness = tc.readiness
			}
			builder := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, pod)
			if !tc.missingClass {
				builder.WithObjects(w)
			}
			for _, pdb := range []*policyv1.PodDisruptionBudget{tc.cached, tc.extra} {
				if pdb != nil {
					builder.WithObjects(pdb)
				}
			}
			v := DisruptionWebhook{Client: builder.Build()}
			if tc.live != nil || tc.liveObjects != nil {
				live := fake.NewClientBuilder().WithScheme(s).WithObjects(tc.liveObjects...)
				if tc.live != nil {
					live.WithObjects(tc.live)
				}
				v.liveReader = live.Build()
			} else if tc.failLookup {
				v.liveReader = fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
					List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
						return errors.New("live read failed")
					},
				}).Build()
			}
			var hints []api.Subject
			if !tc.disabled {
				v.RequestLease = func(p *corev1.Pod, b *policyv1.PodDisruptionBudget, subject api.Subject) {
					if p.UID != pod.UID || b.UID != closed.UID || b.ResourceVersion != closed.ResourceVersion {
						t.Fatalf("hint references wrong objects: %v %v", p, b)
					}
					hints = append(hints, subject)
				}
			}
			req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Namespace: pod.Namespace, Name: pod.Name, SubResource: "eviction", UserInfo: tc.caller, DryRun: &tc.dryRun}}
			got := v.Handle(t.Context(), req)
			if got.Allowed != (tc.wantCode == http.StatusOK) || got.Result == nil || got.Result.Code != tc.wantCode || !strings.Contains(got.Result.Message, tc.message) {
				t.Fatalf("got %+v, want HTTP %d containing %q", got.Result, tc.wantCode, tc.message)
			}
			if tc.wantCode == http.StatusTooManyRequests && (got.Result.Reason != metav1.StatusReasonTooManyRequests || (got.Result.Details != nil && got.Result.Details.RetryAfterSeconds != 0)) {
				t.Errorf("unexpected retry response: %+v", got.Result)
			}
			var wantHints []api.Subject
			if tc.wantHint.Kind != "" {
				wantHints = []api.Subject{tc.wantHint}
			}
			if !slices.Equal(hints, wantHints) {
				t.Errorf("got hints %v, want %v", hints, wantHints)
			}
		})
	}
}
