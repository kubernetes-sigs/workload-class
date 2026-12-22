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
	"math"
	"reflect"
	"strings"
	"testing"

	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func TestPDBName(t *testing.T) {
	for _, tt := range []struct {
		kind, name, partition, want string
	}{
		{"Deployment", "frontend", "", "wc-deployment-frontend"},
		{"Deployment", "frontend", "a1b2c3d4", "wc-deployment-frontend-a1b2c3d4"},
		{"StatefulSet", "frontend", "", "wc-statefulset-frontend"},
		{"LeaderWorkerSet", "train-0", "", "wc-leaderworkerset-train-0"},
		{"LeaderWorkerSet", "train-1", "", "wc-leaderworkerset-train-1"},
	} {
		if got := PDBName(tt.kind, tt.name, tt.partition); got != tt.want {
			t.Errorf("PDBName(%q, %q, %q) = %q, want %q", tt.kind, tt.name, tt.partition, got, tt.want)
		}
	}
}

func TestPDBNameTruncation(t *testing.T) {
	const suffix = "-a1b2c3d4"
	const limit = validation.DNS1123SubdomainMaxLength
	name := strings.Repeat("a", limit-len("wc-deployment-")-len(suffix))
	if got, want := PDBName("Deployment", name, suffix[1:]), "wc-deployment-"+name+suffix; got != want {
		t.Errorf("name at the length limit = %q, want %q", got, want)
	}

	// A truncation immediately after a dot must not leave an invalid '.-' sequence.
	const hashSuffixLen = len("-0123456789abcdef")
	prefix := strings.Repeat("a", len(name)-hashSuffixLen-1) + "." + strings.Repeat("b", 30)
	if got := PDBName("Deployment", name, "legacy_ID"); len(validation.IsDNS1123Subdomain(got)) > 0 {
		t.Errorf("invalid budget name for non-DNS partition label: %q", got)
	}
	for _, partition := range []string{"", suffix[1:]} {
		got := PDBName("Deployment", prefix+"x", partition)
		if errs := validation.IsDNS1123Subdomain(got); len(errs) != 0 {
			t.Errorf("invalid budget name %q: %v", got, errs)
		}
		if partition != "" && !strings.HasSuffix(got, suffix) {
			t.Errorf("lost partition in %q", got)
		}
		if got != PDBName("Deployment", prefix+"x", partition) {
			t.Error("name changed for identical inputs")
		}
		if got == PDBName("Deployment", prefix+"y", partition) {
			t.Error("names with a common prefix collided after truncation")
		}
	}
}

func TestSyncPDBWithWorkloadClass(t *testing.T) {
	for _, tt := range []struct {
		name      string
		readiness workloadsv1alpha1.MaintenanceReadiness
		validated metav1.ConditionStatus
		reason    string
		want      int32
	}{
		{"ready", workloadsv1alpha1.ReadinessReady, metav1.ConditionTrue, "", 0},
		{"overdue", workloadsv1alpha1.ReadinessOverdue, metav1.ConditionTrue, "", 0},
		{"not ready", workloadsv1alpha1.ReadinessNotReady, metav1.ConditionTrue, "", math.MaxInt32},
		{"unknown", "Unknown", metav1.ConditionUnknown, "", math.MaxInt32},
		{"unset", "", "", "", math.MaxInt32},
		{"invalid", workloadsv1alpha1.ReadinessNotReady, metav1.ConditionFalse, workloadsv1alpha1.ReasonValidationFailed, 0},
		{"no guardrails", workloadsv1alpha1.ReadinessNotReady, metav1.ConditionTrue, workloadsv1alpha1.ReasonNoGuardrails, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			wc := &workloadsv1alpha1.WorkloadClass{}
			wc.Status.MaintenanceReadiness = tt.readiness
			if tt.validated != "" {
				wc.Status.Conditions = []metav1.Condition{{Type: workloadsv1alpha1.ConditionTypeValidated, Status: tt.validated, Reason: tt.reason}}
			}
			selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}}
			pdb := &policyv1.PodDisruptionBudget{}
			if err := SyncPDBWithWorkloadClass(wc, pdb, selector, "workload-uid"); err != nil {
				t.Fatal(err)
			}
			if got := pdb.Spec.MinAvailable; got == nil || *got != intstr.FromInt32(tt.want) {
				t.Errorf("minAvailable = %v, want integer %d", got, tt.want)
			}
			if got := pdb.Spec.UnhealthyPodEvictionPolicy; got == nil || *got != policyv1.AlwaysAllow {
				t.Errorf("unhealthyPodEvictionPolicy = %v, want AlwaysAllow", got)
			}
			if pdb.Labels[ManagedByLabel] != ManagedByValue || pdb.Labels[WorkloadUIDLabel] != "workload-uid" {
				t.Errorf("missing workload labels: %v", pdb.Labels)
			}
		})
	}
}

func TestSyncPDBRepairsDrift(t *testing.T) {
	wc := &workloadsv1alpha1.WorkloadClass{}
	wc.Spec.PodSelector = &metav1.LabelSelector{}
	selector := &metav1.LabelSelector{
		MatchLabels:      map[string]string{"app": "frontend"},
		MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "role", Operator: metav1.LabelSelectorOpIn, Values: []string{"worker"}}},
	}
	stale := intstr.FromString("100%")
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ns", Name: "wc-deployment-frontend-a1b2c3d4", UID: "budget-uid",
			Labels: map[string]string{PartitionIDLabel: "a1b2c3d4", "other": "preserved"},
		},
		Spec: policyv1.PodDisruptionBudgetSpec{MaxUnavailable: &stale, Selector: &metav1.LabelSelector{}},
	}
	wantMeta := pdb.ObjectMeta.DeepCopy()
	wantMeta.Labels[ManagedByLabel] = ManagedByValue
	wantMeta.Labels[WorkloadUIDLabel] = "workload-uid"
	if err := SyncPDBWithWorkloadClass(wc, pdb, selector, "workload-uid"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(&pdb.ObjectMeta, wantMeta) {
		t.Errorf("metadata = %+v, want %+v", pdb.ObjectMeta, wantMeta)
	}
	if pdb.Spec.MaxUnavailable != nil || !reflect.DeepEqual(pdb.Spec.Selector, selector) {
		t.Fatalf("did not restore the exact workload selector and clear maxUnavailable: %+v", pdb.Spec)
	}
	before := pdb.DeepCopy()
	if err := SyncPDBWithWorkloadClass(wc, pdb, selector, "workload-uid"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(pdb, before) {
		t.Error("repeated sync changed the budget")
	}
	selector.MatchLabels["app"] = "mutated"
	selector.MatchExpressions[0].Values[0] = "mutated"
	if !reflect.DeepEqual(pdb.Spec.Selector, before.Spec.Selector) {
		t.Error("budget aliases caller's selector")
	}
}

func TestSyncPDBRejectsInvalidInputs(t *testing.T) {
	wc := &workloadsv1alpha1.WorkloadClass{}
	pdb := &policyv1.PodDisruptionBudget{}
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}}
	malformed := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "role", Operator: "Invalid"}}}
	for _, tt := range []struct {
		name     string
		wc       *workloadsv1alpha1.WorkloadClass
		pdb      *policyv1.PodDisruptionBudget
		selector *metav1.LabelSelector
		uid      types.UID
	}{
		{"nil class", nil, pdb, selector, "uid"},
		{"nil budget", wc, nil, selector, "uid"},
		{"nil selector", wc, pdb, nil, "uid"},
		{"empty selector", wc, pdb, &metav1.LabelSelector{}, "uid"},
		{"malformed selector", wc, pdb, malformed, "uid"},
		{"empty UID", wc, pdb, selector, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := SyncPDBWithWorkloadClass(tt.wc, tt.pdb, tt.selector, tt.uid); err == nil {
				t.Error("expected an error")
			}
			if !reflect.DeepEqual(pdb, &policyv1.PodDisruptionBudget{}) {
				t.Error("invalid input changed the budget")
			}
		})
	}
}

func managedPDBForTest() policyv1.PodDisruptionBudget {
	wc := &workloadsv1alpha1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "class", Namespace: "ns", UID: "class-uid"}}
	ref := metav1.NewControllerRef(wc, workloadsv1alpha1.GroupVersion.WithKind("WorkloadClass"))
	return policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: wc.Namespace, Name: PDBName("Deployment", "frontend", ""),
			Annotations:     map[string]string{WorkloadKindAnnotation: "Deployment", WorkloadNameAnnotation: "frontend"},
			Labels:          map[string]string{ManagedByLabel: ManagedByValue, WorkloadUIDLabel: "deployment-uid"},
			OwnerReferences: []metav1.OwnerReference{*ref},
		},
		Spec: policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{}},
	}
}

func TestIsManagedPDB(t *testing.T) {
	if IsManagedPDB(nil) {
		t.Error("nil PDB is not managed")
	}
	for _, tt := range []struct {
		name   string
		change func(*policyv1.PodDisruptionBudget)
		want   bool
	}{
		{"managed", nil, true},
		{"missing workload name", func(p *policyv1.PodDisruptionBudget) { delete(p.Annotations, WorkloadNameAnnotation) }, false},
		{"inconsistent partition", func(p *policyv1.PodDisruptionBudget) { p.Labels[PartitionIDLabel] = "2" }, false},
		{"another version", func(p *policyv1.PodDisruptionBudget) { p.OwnerReferences[0].APIVersion = "workloads.x-k8s.io/v1beta1" }, true},
		{"labels only", func(p *policyv1.PodDisruptionBudget) { p.OwnerReferences = nil }, false},
		{"owner only", func(p *policyv1.PodDisruptionBudget) { p.Labels = nil }, false},
		{"other manager", func(p *policyv1.PodDisruptionBudget) { p.Labels[ManagedByLabel] = "other" }, false},
		{"no workload UID", func(p *policyv1.PodDisruptionBudget) { delete(p.Labels, WorkloadUIDLabel) }, false},
		{"not controller", func(p *policyv1.PodDisruptionBudget) { *p.OwnerReferences[0].Controller = false }, false},
		{"missing owner UID", func(p *policyv1.PodDisruptionBudget) { p.OwnerReferences[0].UID = "" }, false},
		{"missing owner name", func(p *policyv1.PodDisruptionBudget) { p.OwnerReferences[0].Name = "" }, false},
		{"other kind", func(p *policyv1.PodDisruptionBudget) { p.OwnerReferences[0].Kind = "Deployment" }, false},
		{"other group", func(p *policyv1.PodDisruptionBudget) { p.OwnerReferences[0].APIVersion = "example.com/v1" }, false},
		{"invalid version", func(p *policyv1.PodDisruptionBudget) { p.OwnerReferences[0].APIVersion = "a/b/c" }, false},
		{"empty version", func(p *policyv1.PodDisruptionBudget) { p.OwnerReferences[0].APIVersion = "workloads.x-k8s.io/" }, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pdb := managedPDBForTest()
			if tt.change != nil {
				tt.change(&pdb)
			}
			if got := IsManagedPDB(&pdb); got != tt.want {
				t.Errorf("IsManagedPDB() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestUserPDBSelectors(t *testing.T) {
	user := func(name string, selector *metav1.LabelSelector) policyv1.PodDisruptionBudget {
		return policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
			Spec:       policyv1.PodDisruptionBudgetSpec{Selector: selector},
		}
	}
	managed := managedPDBForTest()
	partial := user(PDBName("Deployment", "frontend", "a1b2c3d4"), &metav1.LabelSelector{
		MatchLabels:      map[string]string{"app": "frontend"},
		MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "track", Operator: metav1.LabelSelectorOpIn, Values: []string{"canary"}}},
	})
	other := user("other", &metav1.LabelSelector{})
	other.Namespace = "other"
	invalid := user("invalid", &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "track", Operator: "Invalid"}}})
	for _, tt := range []struct {
		name    string
		pdbs    []policyv1.PodDisruptionBudget
		want    int
		wantErr bool
	}{
		{"none", nil, 0, false},
		{"managed only", []policyv1.PodDisruptionBudget{managed}, 0, false},
		{"nil selector", []policyv1.PodDisruptionBudget{user("nil", nil)}, 0, false},
		{"empty selector", []policyv1.PodDisruptionBudget{user("all", &metav1.LabelSelector{})}, 3, false},
		{"same-name foreign PDB selects one replica", []policyv1.PodDisruptionBudget{managed, partial}, 1, false},
		{"multiple user PDBs", []policyv1.PodDisruptionBudget{partial, user("db", &metav1.LabelSelector{MatchLabels: map[string]string{"app": "db"}})}, 2, false},
		{"mixed namespaces", []policyv1.PodDisruptionBudget{partial, other}, 0, true},
		{"invalid selector", []policyv1.PodDisruptionBudget{partial, invalid}, 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			selectors, err := UserPDBSelectors(tt.pdbs)
			if (err != nil) != tt.wantErr {
				t.Fatalf("UserPDBSelectors() error = %v, wantErr %t", err, tt.wantErr)
			}
			matched := 0
			for _, pod := range []labels.Set{
				{"app": "frontend", "track": "canary"},
				{"app": "frontend", "track": "stable"},
				{"app": "db", "track": "canary"},
			} {
				for _, selector := range selectors {
					if selector.Matches(pod) {
						matched++
						break
					}
				}
			}
			if matched != tt.want {
				t.Errorf("user selectors matched %d Pods, want %d", matched, tt.want)
			}
		})
	}
}
