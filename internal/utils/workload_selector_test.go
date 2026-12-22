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
	"slices"
	"strconv"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func partitionSelector(t *testing.T, text string) *metav1.LabelSelector {
	t.Helper()
	sel, err := metav1.ParseToLabelSelector(text)
	if err != nil {
		t.Fatal(err)
	}
	return sel
}

func partitionClass(name string, selector *metav1.LabelSelector) workloadsv1alpha1.WorkloadClass {
	return workloadsv1alpha1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec:       workloadsv1alpha1.WorkloadClassSpec{PodSelector: selector},
	}
}

func TestWorkloadSelector(t *testing.T) {
	workload := partitionSelector(t, "app=db")
	for _, tt := range []struct {
		name, class string
		older       []string
		want        string // Empty means no managed selector.
	}{
		{"empty class matches all", "", nil, "app=db"},
		{"workload and class", "tier=gold", nil, "app=db,tier=gold"},
		{"contradictory class", "app=web", nil, ""},
		{"self-contradiction", "tier=gold,!tier", nil, ""},
		{"disjoint older class", "tier=silver", []string{"tier=gold,role=primary"}, "app=db,tier=silver"},
		{"fully shadowed", "tier=gold", []string{"tier"}, ""},
		{"older matches all", "app=db", []string{""}, ""},
		{"workload shadowed", "", []string{"app=db"}, ""},
		{"older classes collectively shadow current class", "", []string{"role", "!role"}, ""},
		{"remaining disjunction", "app=db", []string{"app=db,role=primary,tier=gold"}, ""},
		{"implied In and Exists", "app=db", []string{"app in (db,cache),app,role=primary"}, "app=db,role notin (primary)"},
		{"implied NotIn", "app=db", []string{"app notin (web),role=primary"}, "app=db,role notin (primary)"},
		{"implied by absence", "!role", []string{"role notin (primary),tier"}, "app=db,!role,!tier"},
		{"two older classes", "app=db", []string{"role=primary", "role=readonly"}, "app=db,role notin (primary,readonly)"},
		{"fold repeated key", "", []string{"role in (a,b,c),role notin (c)"}, "app=db,role notin (a,b)"},
		{"intersect In and NotIn", "role in (a,b,c)", []string{"role in (a,c)"}, "app=db,role=b"},
		{"preserve Exists with NotIn", "role", []string{"role=primary"}, "app=db,role,role notin (primary)"},
		{"absent or primary needs OR", "", []string{"role,role notin (primary)"}, ""},
		{"Exists implied by class", "role", []string{"role,role notin (primary)"}, "app=db,role=primary"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			wc := partitionClass("current", partitionSelector(t, tt.class))
			classes := make([]workloadsv1alpha1.WorkloadClass, len(tt.older))
			for i, older := range tt.older {
				classes[i] = partitionClass("a-"+strconv.Itoa(i), partitionSelector(t, older))
			}
			got, err := WorkloadSelector(workload, &wc, classes, false)
			if err != nil {
				t.Fatal(err)
			}
			if tt.want == "" {
				if got != nil {
					t.Fatalf("got %v, want no managed selector", got)
				}
				return
			}
			want := partitionSelector(t, tt.want)
			if metav1.FormatLabelSelector(got) != metav1.FormatLabelSelector(want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func TestWorkloadSelectorPrecedence(t *testing.T) {
	workload := partitionSelector(t, "app=db")
	wc := partitionClass("current", partitionSelector(t, "app=db"))
	wc.CreationTimestamp = metav1.NewTime(time.Unix(10, 0))
	classes := []workloadsv1alpha1.WorkloadClass{
		partitionClass("z-older", partitionSelector(t, "role=primary")),
		partitionClass("a-tied", partitionSelector(t, "tier=gold")),
		partitionClass("z-tied", partitionSelector(t, "")),
		partitionClass("a-newer", partitionSelector(t, "")),
		partitionClass("deleted", partitionSelector(t, "")),
		partitionClass("other", partitionSelector(t, "")),
		partitionClass("none", nil),
		wc,
	}
	classes[1].CreationTimestamp = wc.CreationTimestamp
	classes[2].CreationTimestamp = wc.CreationTimestamp
	classes[3].CreationTimestamp = metav1.NewTime(time.Unix(20, 0))
	classes[4].DeletionTimestamp = &wc.CreationTimestamp
	classes[5].Namespace = "another"

	got, err := WorkloadSelector(workload, &wc, classes, false)
	if err != nil || got == nil {
		t.Fatalf("WorkloadSelector: got %v, %v", got, err)
	}
	want := partitionSelector(t, "app=db,role notin (primary),tier notin (gold)")
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	slices.Reverse(classes)
	again, err := WorkloadSelector(workload, &wc, classes, false)
	if err != nil || !reflect.DeepEqual(got, again) {
		t.Fatalf("reordered classes: got %v, %v, want %v", again, err, got)
	}
	got.MatchLabels["app"] = "changed"
	got.MatchExpressions[0].Values[0] = "changed"
	if workload.MatchLabels["app"] != "db" || wc.Spec.PodSelector.MatchLabels["app"] != "db" ||
		classes[len(classes)-1].Spec.PodSelector.MatchLabels["role"] != "primary" {
		t.Error("result aliases an input")
	}
}

// Compare the constructed selector to the per-Pod decision, including the
// difference between an absent label and a label whose value is empty.
func TestWorkloadSelectorMatchesWinningClass(t *testing.T) {
	workload := partitionSelector(t, "app=db")
	for _, text := range []string{"role=primary", "role in (primary,secondary)", "role notin (primary,secondary)", "role", "!role"} {
		t.Run(text, func(t *testing.T) {
			older := partitionClass("a", partitionSelector(t, text))
			wc := partitionClass("b", partitionSelector(t, ""))
			got, err := WorkloadSelector(workload, &wc, []workloadsv1alpha1.WorkloadClass{older}, false)
			if err != nil || got == nil {
				t.Fatalf("WorkloadSelector: got %v, %v", got, err)
			}
			pdb, err := metav1.LabelSelectorAsSelector(got)
			if err != nil {
				t.Fatal(err)
			}
			first, err := metav1.LabelSelectorAsSelector(older.Spec.PodSelector)
			if err != nil {
				t.Fatal(err)
			}
			for _, pod := range []labels.Set{
				{"app": "db"}, {"app": "db", "role": ""}, {"app": "db", "role": "primary"},
				{"app": "db", "role": "secondary"}, {"app": "db", "role": "other"}, {"app": "other"},
			} {
				want := pod["app"] == "db" && !first.Matches(pod)
				if pdb.Matches(pod) != want {
					t.Errorf("%v matches %v: want %v", got, pod, want)
				}
			}
		})
	}
}

func TestWorkloadSelectorInputs(t *testing.T) {
	workload := partitionSelector(t, "app=db")
	bad := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "role", Operator: metav1.LabelSelectorOpIn}}}
	wc := partitionClass("b", workload)
	none := partitionClass("b", nil)
	invalid := partitionClass("b", bad)
	deleting := wc
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
	for _, tt := range []struct {
		name                            string
		workload                        *metav1.LabelSelector
		wc                              *workloadsv1alpha1.WorkloadClass
		older                           *metav1.LabelSelector
		enforced, wantSelector, wantErr bool
	}{
		{"no class", workload, nil, nil, false, false, false},
		{"deleting class", workload, &deleting, nil, true, false, false},
		{"nil class selector", workload, &none, nil, false, false, false},
		{"no workload", nil, &wc, nil, false, false, false},
		{"empty workload", &metav1.LabelSelector{}, &wc, nil, true, false, false},
		{"invalid workload", bad, &wc, nil, true, false, true},
		{"invalid class", workload, &invalid, nil, false, false, true},
		{"invalid older class", workload, &wc, bad, false, false, true},
		{"enforcement ignores nil and older selectors", workload, &none, workload, true, true, false},
		{"enforcement ignores malformed class selectors", workload, &invalid, bad, true, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			classes := []workloadsv1alpha1.WorkloadClass{partitionClass("a", tt.older)}
			got, err := WorkloadSelector(tt.workload, tt.wc, classes, tt.enforced)
			if (err != nil) != tt.wantErr || (got != nil) != tt.wantSelector {
				t.Fatalf("got selector %v, error %v; want selector present %v, error present %v", got, err, tt.wantSelector, tt.wantErr)
			}
			if tt.wantSelector && metav1.FormatLabelSelector(got) != "app=db" {
				t.Fatalf("enforced selector %v not limited to workload", got)
			}
		})
	}
}
