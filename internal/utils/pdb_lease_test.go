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

package utils

import (
	"reflect"
	"strings"
	"testing"
	"time"

	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	api "sigs.k8s.io/workload-class/api/v1alpha1"
)

func TestPDBLeaseRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 15, 8, 30, 0, 123000000, time.FixedZone("UTC+2", 2*60*60))
	expiration := now.Add(30 * time.Second)
	for _, tt := range []struct {
		owner   api.Subject
		encoded string
	}{
		{api.Subject{Kind: "User", Name: "user@example.org"}, `{"kind":"User","name":"user@example.org"}`},
		{api.Subject{Kind: "Group", Name: "system:authenticated"}, `{"kind":"Group","name":"system:authenticated"}`},
		{api.Subject{Kind: "ServiceAccount", Namespace: "infra", Name: "node.drainer"}, `{"kind":"ServiceAccount","name":"node.drainer","namespace":"infra"}`},
	} {
		t.Run(tt.owner.Kind, func(t *testing.T) {
			pdb := managedPDBForTest()
			pdb.Annotations["example.org/other"] = "keep"
			pdb.Spec.Selector.MatchLabels = map[string]string{"app": "web"}
			old := intstr.FromString("10%")
			pdb.Spec.MaxUnavailable = &old
			policy := policyv1.AlwaysAllow
			pdb.Spec.UnhealthyPodEvictionPolicy = &policy
			want := pdb.DeepCopy()
			open := intstr.FromInt32(0)
			want.Spec.MinAvailable = &open
			want.Spec.MaxUnavailable = nil
			want.Annotations["workloads.x-k8s.io/bypass-owner"] = tt.encoded
			want.Annotations["workloads.x-k8s.io/bypass-expiration"] = "2026-12-15T06:30:30.123Z"
			if err := SetPDBLease(&pdb, tt.owner, expiration); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(&pdb, want) {
				t.Fatalf("leased PDB = %+v, want %+v", &pdb, want)
			}
			got, ok := ActivePDBLease(&pdb, expiration.Add(-time.Nanosecond))
			if !ok || got.Owner != tt.owner || !got.Expiration.Equal(expiration) {
				t.Fatalf("lease = (%+v, %t), want %v until %v", got, ok, tt.owner, expiration)
			}
			for _, instant := range []time.Time{expiration, expiration.Add(time.Minute)} {
				if _, active := ActivePDBLease(&pdb, instant); active {
					t.Errorf("expired lease still active at %v", instant)
				}
			}
			if !reflect.DeepEqual(&pdb, want) {
				t.Fatal("reading an active or expired lease mutated the PDB")
			}
			ClearPDBLease(&pdb)
			ClearPDBLease(&pdb)
			delete(want.Annotations, BypassOwnerAnnotation)
			delete(want.Annotations, BypassExpirationAnnotation)
			if !reflect.DeepEqual(&pdb, want) {
				t.Fatalf("clearing lease changed policy or unrelated metadata: %+v", &pdb)
			}
		})
	}
}

func TestActivePDBLeaseStrictMetadata(t *testing.T) {
	now := time.Date(2026, 12, 15, 8, 30, 0, 0, time.UTC)
	const owner = `{"name":"drainer", "kind":"User"}`
	const expiration = "2026-12-15T10:30:01+02:00"
	for _, tt := range []struct {
		name, raw, deadline string
		want                bool
	}{
		{"field order and offset", owner, expiration, true},
		{"no expiration", owner, "", false},
		{"invalid time", owner, "2026-12-15 10:30:01", false},
		{"invalid date", owner, "2026-12-32T10:30:01Z", false},
		{"single digit hour", owner, "2026-12-15T9:30:01Z", false},
		{"comma fraction", owner, "2026-12-15T10:30:01,01Z", false},
		{"invalid offset", owner, "2026-12-15T10:30:01-24:00", false},
		{"no owner", "", expiration, false},
		{"invalid JSON", `{"kind":"User","name":"drainer"`, expiration, false},
		{"not object", `[]`, expiration, false},
		{"trailing object", owner + `{}`, expiration, false},
		{"unknown field", `{"kind":"User","name":"drainer","extra":true}`, expiration, false},
		{"wrong case", `{"Kind":"User","name":"drainer"}`, expiration, false},
		{"duplicate field", `{"kind":"User","name":"other","name":"drainer"}`, expiration, false},
		{"null namespace", `{"kind":"User","name":"drainer","namespace":null}`, expiration, false},
		{"invalid name type", `{"kind":"User","name":3}`, expiration, false},
		{"no name", `{"kind":"User"}`, expiration, false},
		{"unnamespaced account", `{"kind":"ServiceAccount","name":"drainer"}`, expiration, false},
		{"namespaced group", `{"kind":"Group","name":"dev","namespace":"ns"}`, expiration, false},
		{"unknown kind", `{"kind":"Role","name":"drainer"}`, expiration, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pdb := managedPDBForTest()
			pdb.Annotations[BypassOwnerAnnotation] = tt.raw
			pdb.Annotations[BypassExpirationAnnotation] = tt.deadline
			if got, ok := ActivePDBLease(&pdb, now); ok != tt.want || (!ok && got != (PDBLease{})) {
				t.Fatalf("ActivePDBLease = (%+v, %t), want active=%t", got, ok, tt.want)
			}
		})
	}
}

func TestPDBLeaseRequiresManagedBudget(t *testing.T) {
	now := time.Date(2026, 12, 15, 8, 30, 0, 0, time.UTC)
	owner := api.Subject{Kind: "User", Name: "drainer"}
	pdb := managedPDBForTest()
	if err := SetPDBLease(&pdb, owner, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	deleting := pdb.DeepCopy()
	deleting.DeletionTimestamp = &metav1.Time{Time: now}
	pdb.OwnerReferences = nil
	for _, budget := range []*policyv1.PodDisruptionBudget{nil, &pdb, deleting} {
		before := budget.DeepCopy()
		if _, ok := ActivePDBLease(budget, now); ok {
			t.Fatal("unexpected active lease")
		}
		if err := SetPDBLease(budget, owner, now.Add(time.Hour)); err == nil {
			t.Fatal("expected lease rejection")
		}
		if budget != deleting {
			ClearPDBLease(budget)
		}
		if !reflect.DeepEqual(budget, before) {
			t.Fatalf("unexpected mutation: %+v", budget)
		}
	}
}

func TestSetPDBLeaseRejectsInvalidInput(t *testing.T) {
	owner := api.Subject{Kind: "User", Name: "drainer"}
	expiration := time.Date(2026, 12, 15, 8, 30, 0, 0, time.UTC)
	for _, tt := range []struct {
		owner    api.Subject
		deadline time.Time
	}{
		{owner, time.Time{}},
		{owner, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{api.Subject{Kind: "User", Name: " "}, expiration},
		{api.Subject{Kind: "User", Name: "drainer", Namespace: "ns"}, expiration},
		{api.Subject{Kind: "Group", Name: strings.Repeat("a", 254)}, expiration},
		{api.Subject{Kind: "ServiceAccount", Namespace: "ns", Name: "bad:account"}, expiration},
		{api.Subject{Kind: "ServiceAccount", Namespace: "bad.ns", Name: "drainer"}, expiration},
	} {
		pdb := managedPDBForTest()
		before := pdb.DeepCopy()
		if err := SetPDBLease(&pdb, tt.owner, tt.deadline); err == nil || !reflect.DeepEqual(&pdb, before) {
			t.Errorf("SetPDBLease(%+v, %v) must reject without mutation, got %v", tt.owner, tt.deadline, err)
		}
	}
}

func TestLeaseEligible(t *testing.T) {
	owner := api.Subject{Kind: "ServiceAccount", Name: "drainer", Namespace: "infra"}
	wc := &api.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Generation: 2}}
	wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow = []api.Subject{
		{Kind: "Group", Name: "ops"}, owner, {Kind: "ServiceAccount", Name: "broken"},
	}
	wc.Status.MaintenanceReadiness = api.ReadinessNotReady
	wc.Status.Conditions = []metav1.Condition{{Type: api.ConditionTypeValidated, Status: metav1.ConditionTrue,
		Reason: api.ReasonValidationPassed, ObservedGeneration: 2}}
	if !LeaseEligible(wc, owner) || LeaseEligible(nil, owner) {
		t.Fatal("expected only the current validated class to allow leasing")
	}
	for _, subject := range []api.Subject{
		{Kind: "ServiceAccount", Name: owner.Name, Namespace: "other"},
		{Kind: "User", Name: "ops"}, {Kind: "ServiceAccount", Name: "broken"},
	} {
		if LeaseEligible(wc, subject) {
			t.Errorf("ineligible subject accepted: %+v", subject)
		}
	}
	for _, tt := range []struct {
		name   string
		change func(*api.WorkloadClass)
	}{
		{"deleting", func(c *api.WorkloadClass) { now := metav1.Now(); c.DeletionTimestamp = &now }},
		{"ready", func(c *api.WorkloadClass) { c.Status.MaintenanceReadiness = api.ReadinessReady }},
		{"overdue", func(c *api.WorkloadClass) { c.Status.MaintenanceReadiness = api.ReadinessOverdue }},
		{"unknown readiness", func(c *api.WorkloadClass) { c.Status.MaintenanceReadiness = "" }},
		{"missing validation", func(c *api.WorkloadClass) { c.Status.Conditions = nil }},
		{"failed validation", func(c *api.WorkloadClass) { c.Status.Conditions[0].Status = metav1.ConditionFalse }},
		{"stale validation", func(c *api.WorkloadClass) { c.Generation++ }},
		{"no guardrails", func(c *api.WorkloadClass) { c.Status.Conditions[0].Reason = api.ReasonNoGuardrails }},
		{"revoked owner", func(c *api.WorkloadClass) { c.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow = nil }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			changed := wc.DeepCopy()
			tt.change(changed)
			if LeaseEligible(changed, owner) {
				t.Fatal("expected lease to be ineligible")
			}
		})
	}
}
