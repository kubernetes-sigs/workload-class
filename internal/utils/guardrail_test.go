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
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func TestAllWeekdays(t *testing.T) {
	want := []string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"}
	got := AllWeekdays()
	if !slices.Equal(got, want) {
		t.Fatalf("AllWeekdays() = %v, want %v", got, want)
	}

	for d := time.Sunday; d <= time.Saturday; d++ {
		if got[d] != d.String() {
			t.Errorf("AllWeekdays()[%d] = %q, want time.Weekday.String() %q", d, got[d], d.String())
		}
	}

	// Each call must return a new slice so callers cannot modify the result of later calls.
	got[0] = "Funday"
	if AllWeekdays()[0] != "Sunday" {
		t.Errorf("AllWeekdays() returned a shared slice: modifying one result changed the next")
	}
}

func TestAllowedWindowsViolation(t *testing.T) {
	tests := []struct {
		name                 string
		maxAllowedWindows    int
		workloadClassWindows int
		want                 string
	}{
		{
			name:                 "guardrail does not limit windows",
			maxAllowedWindows:    0,
			workloadClassWindows: 10,
		},
		{
			name:                 "no windows",
			maxAllowedWindows:    2,
			workloadClassWindows: 0,
		},
		{
			name:                 "below limit",
			maxAllowedWindows:    2,
			workloadClassWindows: 1,
		},
		{
			name:                 "at limit",
			maxAllowedWindows:    2,
			workloadClassWindows: 2,
		},
		{
			name:                 "exceeds limit",
			maxAllowedWindows:    2,
			workloadClassWindows: 3,
			want:                 "`allowedDisruptionWindows` must have at most 2 items (guardrail limit), got 3",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := allowedWindowsViolation(tt.maxAllowedWindows, tt.workloadClassWindows); got != tt.want {
				t.Errorf("allowedWindowsViolation(%d, %d) = %q, want %q", tt.maxAllowedWindows, tt.workloadClassWindows, got, tt.want)
			}
		})
	}
}

func TestDisruptionDurationDaysViolation(t *testing.T) {
	tests := []struct {
		name          string
		workloadDays  int32
		guardrailDays int32
		want          string
	}{
		{
			name:          "guardrail does not set a limit",
			workloadDays:  100,
			guardrailDays: 0,
		},
		{
			name:          "neither sets a limit",
			workloadDays:  0,
			guardrailDays: 0,
		},
		{
			name:          "below limit",
			workloadDays:  7,
			guardrailDays: 30,
		},
		{
			name:          "at limit",
			workloadDays:  30,
			guardrailDays: 30,
		},
		{
			name:          "exceeds limit",
			workloadDays:  31,
			guardrailDays: 30,
			want:          "`maxNonDisruptionDurationDays` must be between 1 and 30, inclusive (guardrail limit), got 31 (0 means no limit)",
		},
		{
			name:          "workload class has no limit",
			workloadDays:  0,
			guardrailDays: 30,
			want:          "`maxNonDisruptionDurationDays` must be between 1 and 30, inclusive (guardrail limit), got 0 (0 means no limit)",
		},
		{
			name:          "negative workload class value is treated as no limit",
			workloadDays:  -1,
			guardrailDays: 30,
			want:          "`maxNonDisruptionDurationDays` must be between 1 and 30, inclusive (guardrail limit), got -1 (0 means no limit)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := disruptionDurationDaysViolation(tt.workloadDays, tt.guardrailDays); got != tt.want {
				t.Errorf("disruptionDurationDaysViolation(%d, %d) = %q, want %q", tt.workloadDays, tt.guardrailDays, got, tt.want)
			}
		})
	}
}

func TestDaysOfWeekViolation(t *testing.T) {
	window := func(name string, days ...string) workloadsv1alpha1.DisruptionWindow {
		return workloadsv1alpha1.DisruptionWindow{Name: name, DaysOfWeek: days}
	}
	weekend := []string{"Saturday", "Sunday"}

	tests := []struct {
		name       string
		daysOfWeek []string
		windows    []workloadsv1alpha1.DisruptionWindow
		want       string
	}{
		{
			name:    "guardrail does not restrict days",
			windows: []workloadsv1alpha1.DisruptionWindow{window("w", "Monday")},
		},
		{
			name:       "windows within allowed days",
			daysOfWeek: weekend,
			windows:    []workloadsv1alpha1.DisruptionWindow{window("sat", "Saturday"), window("sun", "Sunday")},
		},
		{
			name:       "omitted windows",
			daysOfWeek: weekend,
			want: "`allowedDisruptionWindows` must be specified, with `daysOfWeek` containing only 'Saturday', 'Sunday' " +
				"(guardrail limit); omitting it allows disruption on every day",
		},
		{
			name:       "omitted windows with every day allowed",
			daysOfWeek: AllWeekdays(),
		},
		{
			name:       "window with empty daysOfWeek",
			daysOfWeek: weekend,
			windows:    []workloadsv1alpha1.DisruptionWindow{window("w")},
			want: "`daysOfWeek` of disruption window 'w' must be specified and contain only 'Saturday', 'Sunday' " +
				"(guardrail limit); an empty `daysOfWeek` allows disruption on every day",
		},
		{
			name:       "window with empty daysOfWeek and every day allowed",
			daysOfWeek: AllWeekdays(),
			windows:    []workloadsv1alpha1.DisruptionWindow{window("w")},
		},
		{
			name:       "multiple violating windows are joined",
			daysOfWeek: weekend,
			windows: []workloadsv1alpha1.DisruptionWindow{
				window("mon", "Monday"), window("sat", "Saturday"), window("fri", "Friday"),
			},
			want: "`daysOfWeek` of disruption window 'mon' must contain only 'Saturday', 'Sunday' (guardrail limit), got 'Monday'; " +
				"`daysOfWeek` of disruption window 'fri' must contain only 'Saturday', 'Sunday' (guardrail limit), got 'Friday'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := daysOfWeekViolation(tt.daysOfWeek, tt.windows); got != tt.want {
				t.Errorf("daysOfWeekViolation() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestGuardrailViolations(t *testing.T) {
	window := func(name string, days ...string) workloadsv1alpha1.DisruptionWindow {
		return workloadsv1alpha1.DisruptionWindow{Name: name, DaysOfWeek: days, StartTime: "22:00", EndTime: "04:00"}
	}
	guardrail := func(d workloadsv1alpha1.Disruption) *workloadsv1alpha1.WorkloadClassGuardrail {
		return &workloadsv1alpha1.WorkloadClassGuardrail{
			Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
				Constraints: workloadsv1alpha1.Constraints{Disruption: d},
			},
		}
	}
	weekendOnly := workloadsv1alpha1.Disruption{
		DaysOfWeek:                   []string{"Saturday", "Sunday"},
		MaxAllowedWindows:            1,
		MaxNonDisruptionDurationDays: 30,
	}

	tests := []struct {
		name           string
		policy         workloadsv1alpha1.DisruptionPolicy
		guardrail      workloadsv1alpha1.Disruption
		wantViolations []string
	}{
		{
			name: "compliant",
			policy: workloadsv1alpha1.DisruptionPolicy{
				AllowedDisruptionWindows:     []workloadsv1alpha1.DisruptionWindow{window("w", "Saturday")},
				MaxNonDisruptionDurationDays: 7,
			},
			guardrail: weekendOnly,
		},
		{
			name: "window day not allowed",
			policy: workloadsv1alpha1.DisruptionPolicy{
				AllowedDisruptionWindows:     []workloadsv1alpha1.DisruptionWindow{window("w", "Saturday", "Monday")},
				MaxNonDisruptionDurationDays: 7,
			},
			guardrail:      weekendOnly,
			wantViolations: []string{"`daysOfWeek` of disruption window 'w' must contain only 'Saturday', 'Sunday' (guardrail limit), got 'Saturday', 'Monday'"},
		},
		{
			name: "window with empty daysOfWeek is active every day",
			policy: workloadsv1alpha1.DisruptionPolicy{
				AllowedDisruptionWindows:     []workloadsv1alpha1.DisruptionWindow{window("w")},
				MaxNonDisruptionDurationDays: 7,
			},
			guardrail:      weekendOnly,
			wantViolations: []string{"an empty `daysOfWeek` allows disruption on every day"},
		},
		{
			name:           "omitted windows allow disruption every day",
			policy:         workloadsv1alpha1.DisruptionPolicy{MaxNonDisruptionDurationDays: 7},
			guardrail:      weekendOnly,
			wantViolations: []string{"`allowedDisruptionWindows` must be specified"},
		},
		{
			name:      "omitted windows allowed when guardrail allows every day",
			policy:    workloadsv1alpha1.DisruptionPolicy{MaxNonDisruptionDurationDays: 7},
			guardrail: workloadsv1alpha1.Disruption{DaysOfWeek: AllWeekdays(), MaxNonDisruptionDurationDays: 30},
		},
		{
			name: "too many windows",
			policy: workloadsv1alpha1.DisruptionPolicy{
				AllowedDisruptionWindows: []workloadsv1alpha1.DisruptionWindow{
					window("sat", "Saturday"), window("sun", "Sunday"),
				},
				MaxNonDisruptionDurationDays: 7,
			},
			guardrail:      weekendOnly,
			wantViolations: []string{"`allowedDisruptionWindows` must have at most 1 items (guardrail limit), got 2"},
		},
		{
			name: "maxNonDisruptionDurationDays exceeds limit",
			policy: workloadsv1alpha1.DisruptionPolicy{
				AllowedDisruptionWindows:     []workloadsv1alpha1.DisruptionWindow{window("w", "Saturday")},
				MaxNonDisruptionDurationDays: 31,
			},
			guardrail:      weekendOnly,
			wantViolations: []string{"must be between 1 and 30, inclusive (guardrail limit), got 31"},
		},
		{
			name: "unset maxNonDisruptionDurationDays means no limit",
			policy: workloadsv1alpha1.DisruptionPolicy{
				AllowedDisruptionWindows: []workloadsv1alpha1.DisruptionWindow{window("w", "Saturday")},
			},
			guardrail:      weekendOnly,
			wantViolations: []string{"got 0 (0 means no limit)"},
		},
		{
			name: "unset optional guardrail constraints are not enforced",
			policy: workloadsv1alpha1.DisruptionPolicy{
				AllowedDisruptionWindows: []workloadsv1alpha1.DisruptionWindow{
					window("a"), window("b"), window("c"),
				},
				MaxNonDisruptionDurationDays: 7,
			},
			guardrail: workloadsv1alpha1.Disruption{MaxNonDisruptionDurationDays: 30},
		},
		{
			name:   "multiple violations",
			policy: workloadsv1alpha1.DisruptionPolicy{},
			guardrail: workloadsv1alpha1.Disruption{
				DaysOfWeek:                   []string{"Saturday"},
				MaxNonDisruptionDurationDays: 30,
			},
			wantViolations: []string{"`allowedDisruptionWindows` must be specified", "0 means no limit"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wc := &workloadsv1alpha1.WorkloadClass{Spec: workloadsv1alpha1.WorkloadClassSpec{DisruptionPolicy: tt.policy}}
			got := GuardrailViolations(wc, guardrail(tt.guardrail))
			if len(got) != len(tt.wantViolations) {
				t.Fatalf("GuardrailViolations() = %q, want %d violation(s) containing %q", got, len(tt.wantViolations), tt.wantViolations)
			}
			for i, want := range tt.wantViolations {
				if !strings.Contains(got[i], want) {
					t.Errorf("violation[%d] = %q, want it to contain %q", i, got[i], want)
				}
			}
		})
	}
}

func TestFilterMatchingGuardrails(t *testing.T) {
	perfNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "perf-ns", Labels: map[string]string{"tier": "performance"}},
	}
	stdNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "std-ns", Labels: map[string]string{"tier": "standard"}},
	}

	clusterWide := workloadsv1alpha1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-baseline"},
	}
	perfScoped := workloadsv1alpha1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: "perf-tier"},
		Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
			Selector: &workloadsv1alpha1.GuardrailSelector{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "performance"},
				},
			},
		},
	}
	batchScoped := workloadsv1alpha1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: "batch-tier"},
		Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
			Selector: &workloadsv1alpha1.GuardrailSelector{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "batch"},
				},
			},
		},
	}
	invalidScoped := workloadsv1alpha1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: "invalid-tier"},
		Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
			Selector: &workloadsv1alpha1.GuardrailSelector{
				NamespaceSelector: &metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "tier", Operator: metav1.LabelSelectorOpIn},
					},
				},
			},
		},
	}

	all := []workloadsv1alpha1.WorkloadClassGuardrail{clusterWide, perfScoped, batchScoped}

	t.Run("performance namespace gets cluster-wide and perf guardrail", func(t *testing.T) {
		got, err := FilterMatchingGuardrails(all, perfNS)
		if err != nil {
			t.Fatalf("FilterMatchingGuardrails() unexpected error: %v", err)
		}
		if len(got) != 2 || got[0].Name != "cluster-baseline" || got[1].Name != "perf-tier" {
			t.Fatalf("FilterMatchingGuardrails() = %v, want [cluster-baseline, perf-tier]", got)
		}
	})

	t.Run("standard namespace gets only cluster-wide guardrail", func(t *testing.T) {
		got, err := FilterMatchingGuardrails(all, stdNS)
		if err != nil {
			t.Fatalf("FilterMatchingGuardrails() unexpected error: %v", err)
		}
		if len(got) != 1 || got[0].Name != "cluster-baseline" {
			t.Fatalf("FilterMatchingGuardrails() = %v, want [cluster-baseline]", got)
		}
	})

	t.Run("invalid selector returns error", func(t *testing.T) {
		if _, err := FilterMatchingGuardrails([]workloadsv1alpha1.WorkloadClassGuardrail{clusterWide, invalidScoped}, perfNS); err == nil {
			t.Fatal("FilterMatchingGuardrails() expected error for invalid selector, got nil")
		}
	})
}

func TestMergeGuardrails(t *testing.T) {
	t.Run("empty list", func(t *testing.T) {
		got := MergeGuardrails(nil)
		if got.GuardrailCount != 0 || got.DisjointDaysOfWeek || len(got.Contacts) != 0 || len(got.Disruption.DaysOfWeek) != 0 {
			t.Errorf("MergeGuardrails(nil) = %+v, want zero value", got)
		}
	})

	t.Run("strictest wins across multiple guardrails with deduplicated sorted contacts", func(t *testing.T) {
		guardrails := []workloadsv1alpha1.WorkloadClassGuardrail{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-cluster"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Contact: " z-platform@example.com ",
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							DaysOfWeek:                       []string{"Monday", "Tuesday", "Wednesday", "Thursday", "Friday"},
							MaxAllowedWindows:                4,
							MaxNonDisruptionDurationDays:     30,
							EnforcedDisruptionTimeoutSeconds: 1800,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-perf"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Contact: "a-perf@example.com",
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							DaysOfWeek:                       []string{"Monday", "Tuesday", "Wednesday", "Thursday"},
							MaxAllowedWindows:                2,
							MaxNonDisruptionDurationDays:     14,
							EnforcedDisruptionTimeoutSeconds: 600,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-dup-contact"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Contact: "a-perf@example.com",
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							MaxAllowedWindows:            3,
							MaxNonDisruptionDurationDays: 21,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-unset-limits"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{},
					},
				},
			},
		}

		got := MergeGuardrails(guardrails)
		wantDays := []string{"Monday", "Tuesday", "Wednesday", "Thursday"}
		if !slices.Equal(got.Disruption.DaysOfWeek, wantDays) {
			t.Errorf("DaysOfWeek = %v, want %v", got.Disruption.DaysOfWeek, wantDays)
		}
		if got.DisjointDaysOfWeek {
			t.Errorf("DisjointDaysOfWeek = true, want false")
		}
		if got.Disruption.MaxAllowedWindows != 2 {
			t.Errorf("MaxAllowedWindows = %d, want 2", got.Disruption.MaxAllowedWindows)
		}
		if got.Disruption.MaxNonDisruptionDurationDays != 14 {
			t.Errorf("MaxNonDisruptionDurationDays = %d, want 14", got.Disruption.MaxNonDisruptionDurationDays)
		}
		if got.Disruption.EnforcedDisruptionTimeoutSeconds != 600 {
			t.Errorf("EnforcedDisruptionTimeoutSeconds = %d, want 600", got.Disruption.EnforcedDisruptionTimeoutSeconds)
		}
		wantContacts := []string{"a-perf@example.com", "z-platform@example.com"}
		if !slices.Equal(got.Contacts, wantContacts) {
			t.Errorf("Contacts = %v, want %v", got.Contacts, wantContacts)
		}
		if got.GuardrailCount != 4 {
			t.Errorf("GuardrailCount = %d, want 4", got.GuardrailCount)
		}
	})

	t.Run("disjoint daysOfWeek sets DisjointDaysOfWeek", func(t *testing.T) {
		guardrails := []workloadsv1alpha1.WorkloadClassGuardrail{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-weekend"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							DaysOfWeek:                   []string{"Saturday", "Sunday"},
							MaxNonDisruptionDurationDays: 30,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-weekday"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							DaysOfWeek:                   []string{"Monday", "Tuesday"},
							MaxNonDisruptionDurationDays: 14,
						},
					},
				},
			},
		}

		got := MergeGuardrails(guardrails)
		if !got.DisjointDaysOfWeek {
			t.Errorf("DisjointDaysOfWeek = false, want true")
		}
		if len(got.Disruption.DaysOfWeek) != 0 {
			t.Errorf("DaysOfWeek = %v, want empty", got.Disruption.DaysOfWeek)
		}
	})

	t.Run("cluster-wide emergencyOverride is honored", func(t *testing.T) {
		guardrails := []workloadsv1alpha1.WorkloadClassGuardrail{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-cluster-override"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							MaxNonDisruptionDurationDays: 30,
							EmergencyOverride:            true,
						},
					},
				},
			},
		}

		got := MergeGuardrails(guardrails)
		if !got.Disruption.EmergencyOverride {
			t.Errorf("EmergencyOverride = false, want true for cluster-wide guardrail")
		}
	})

	t.Run("scoped emergencyOverride is ignored as defense in depth", func(t *testing.T) {
		guardrails := []workloadsv1alpha1.WorkloadClassGuardrail{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-cluster"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							MaxNonDisruptionDurationDays: 30,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "g-scoped-override"},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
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
				},
			},
		}

		got := MergeGuardrails(guardrails)
		if got.Disruption.EmergencyOverride {
			t.Errorf("EmergencyOverride = true, want false when only a scoped guardrail sets emergencyOverride")
		}
		if got.Disruption.MaxNonDisruptionDurationDays != 14 {
			t.Errorf("MaxNonDisruptionDurationDays = %d, want 14", got.Disruption.MaxNonDisruptionDurationDays)
		}
	})
}

// TestMergeGuardrailsForNamespace_MonotonicTightening verifies across 200 deterministically
// generated guardrail sets that:
//  1. Merging cluster-wide + scoped guardrails for any namespace is always at least as strict
//     as merging cluster-wide guardrails alone.
//  2. Adding arbitrary out-of-scope guardrails produces zero change to the merged result.
func TestMergeGuardrailsForNamespace_MonotonicTightening(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 1337))
	weekdays := AllWeekdays()

	randomDisruption := func() workloadsv1alpha1.Disruption {
		var days []string
		if rng.IntN(4) != 0 { // 75% chance to restrict days
			for _, d := range weekdays {
				if rng.IntN(2) == 0 {
					days = append(days, d)
				}
			}
		}
		var maxWin int32
		if rng.IntN(3) != 0 {
			maxWin = int32(rng.IntN(6) + 1)
		}
		maxDur := int32(rng.IntN(60) + 1)
		var timeout int32
		if rng.IntN(3) != 0 {
			timeout = int32((rng.IntN(12) + 1) * 300)
		}
		return workloadsv1alpha1.Disruption{
			DaysOfWeek:                       days,
			MaxAllowedWindows:                maxWin,
			MaxNonDisruptionDurationDays:     maxDur,
			EnforcedDisruptionTimeoutSeconds: timeout,
		}
	}

	targetNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "tenant-perf",
			Labels: map[string]string{"tier": "performance", "env": "prod"},
		},
	}

	for iter := range 200 {
		nCluster := rng.IntN(4)
		clusterWide := make([]workloadsv1alpha1.WorkloadClassGuardrail, 0, nCluster)
		for i := range nCluster {
			clusterWide = append(clusterWide, workloadsv1alpha1.WorkloadClassGuardrail{
				ObjectMeta: metav1.ObjectMeta{Name: "cw-" + string(rune('a'+i))},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{Disruption: randomDisruption()},
				},
			})
		}

		nInScope := rng.IntN(4)
		inScope := make([]workloadsv1alpha1.WorkloadClassGuardrail, 0, nInScope)
		for i := range nInScope {
			inScope = append(inScope, workloadsv1alpha1.WorkloadClassGuardrail{
				ObjectMeta: metav1.ObjectMeta{Name: "in-" + string(rune('a'+i))},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Selector: &workloadsv1alpha1.GuardrailSelector{
						NamespaceSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "performance"},
						},
					},
					Constraints: workloadsv1alpha1.Constraints{Disruption: randomDisruption()},
				},
			})
		}

		nOut := rng.IntN(4) + 1
		outOfScope := make([]workloadsv1alpha1.WorkloadClassGuardrail, 0, nOut)
		for i := range nOut {
			outOfScope = append(outOfScope, workloadsv1alpha1.WorkloadClassGuardrail{
				ObjectMeta: metav1.ObjectMeta{Name: "out-" + string(rune('a'+i))},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Selector: &workloadsv1alpha1.GuardrailSelector{
						NamespaceSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "other"},
						},
					},
					Contact:     "other-team@example.com",
					Constraints: workloadsv1alpha1.Constraints{Disruption: randomDisruption()},
				},
			})
		}

		clusterOnly, err := MergeGuardrailsForNamespace(clusterWide, targetNS)
		if err != nil {
			t.Fatalf("iter %d: cluster-only merge failed: %v", iter, err)
		}

		clusterAndIn := append(slices.Clone(clusterWide), inScope...)
		mergedIn, err := MergeGuardrailsForNamespace(clusterAndIn, targetNS)
		if err != nil {
			t.Fatalf("iter %d: cluster+inScope merge failed: %v", iter, err)
		}

		all := append(slices.Clone(clusterAndIn), outOfScope...)
		mergedAll, err := MergeGuardrailsForNamespace(all, targetNS)
		if err != nil {
			t.Fatalf("iter %d: all merge failed: %v", iter, err)
		}

		// Out-of-scope guardrails must produce zero change.
		assertMergedGuardrailEqual(t, iter, mergedIn, mergedAll)

		// Merged limits must always be at least as strict as cluster-wide guardrails alone.
		assertMergedAtLeastAsStrict(t, iter, clusterOnly, mergedAll)
	}
}

func assertMergedGuardrailEqual(t *testing.T, iter int, want, got MergedGuardrail) {
	t.Helper()
	if !slices.Equal(got.Disruption.DaysOfWeek, want.Disruption.DaysOfWeek) ||
		got.Disruption.MaxAllowedWindows != want.Disruption.MaxAllowedWindows ||
		got.Disruption.MaxNonDisruptionDurationDays != want.Disruption.MaxNonDisruptionDurationDays ||
		got.Disruption.EnforcedDisruptionTimeoutSeconds != want.Disruption.EnforcedDisruptionTimeoutSeconds ||
		got.DisjointDaysOfWeek != want.DisjointDaysOfWeek ||
		!slices.Equal(got.Contacts, want.Contacts) ||
		got.GuardrailCount != want.GuardrailCount {
		t.Fatalf("iter %d: out-of-scope guardrails changed merged result:\nwithout out-of-scope: %+v\nwith out-of-scope:    %+v",
			iter, want, got)
	}
}

func assertMergedAtLeastAsStrict(t *testing.T, iter int, baseline, tighter MergedGuardrail) {
	t.Helper()
	if baseline.DisjointDaysOfWeek && !tighter.DisjointDaysOfWeek {
		t.Fatalf("iter %d: scoped guardrail relaxed disjoint daysOfWeek", iter)
	}
	if len(baseline.Disruption.DaysOfWeek) > 0 && !tighter.DisjointDaysOfWeek {
		if len(tighter.Disruption.DaysOfWeek) == 0 {
			t.Fatalf("iter %d: scoped guardrail removed daysOfWeek restriction %v", iter, baseline.Disruption.DaysOfWeek)
		}
		if !IsSubset(tighter.Disruption.DaysOfWeek, baseline.Disruption.DaysOfWeek) {
			t.Fatalf("iter %d: merged daysOfWeek %v is not a subset of cluster-wide %v",
				iter, tighter.Disruption.DaysOfWeek, baseline.Disruption.DaysOfWeek)
		}
	}
	if baseline.Disruption.MaxAllowedWindows > 0 {
		if tighter.Disruption.MaxAllowedWindows <= 0 || tighter.Disruption.MaxAllowedWindows > baseline.Disruption.MaxAllowedWindows {
			t.Fatalf("iter %d: MaxAllowedWindows relaxed from %d to %d",
				iter, baseline.Disruption.MaxAllowedWindows, tighter.Disruption.MaxAllowedWindows)
		}
	}
	if baseline.Disruption.MaxNonDisruptionDurationDays > 0 {
		if tighter.Disruption.MaxNonDisruptionDurationDays <= 0 || tighter.Disruption.MaxNonDisruptionDurationDays > baseline.Disruption.MaxNonDisruptionDurationDays {
			t.Fatalf("iter %d: MaxNonDisruptionDurationDays relaxed from %d to %d",
				iter, baseline.Disruption.MaxNonDisruptionDurationDays, tighter.Disruption.MaxNonDisruptionDurationDays)
		}
	}
	if baseline.Disruption.EnforcedDisruptionTimeoutSeconds > 0 {
		if tighter.Disruption.EnforcedDisruptionTimeoutSeconds <= 0 || tighter.Disruption.EnforcedDisruptionTimeoutSeconds > baseline.Disruption.EnforcedDisruptionTimeoutSeconds {
			t.Fatalf("iter %d: EnforcedDisruptionTimeoutSeconds relaxed from %d to %d",
				iter, baseline.Disruption.EnforcedDisruptionTimeoutSeconds, tighter.Disruption.EnforcedDisruptionTimeoutSeconds)
		}
	}
}

func TestFormatViolationMessage(t *testing.T) {
	tests := []struct {
		name       string
		violations []string
		contacts   []string
		want       string
	}{
		{
			name:       "no violations returns empty string",
			violations: nil,
			contacts:   []string{"perf-platform@example.com"},
			want:       "",
		},
		{
			name:       "single contact appended",
			violations: []string{"too many windows"},
			contacts:   []string{"perf-platform@example.com"},
			want:       "too many windows; contact: perf-platform@example.com",
		},
		{
			name:       "multiple contacts deduplicated, trimmed, and sorted",
			violations: []string{"violation 1", "violation 2"},
			contacts:   []string{" zeta@example.com ", "alpha@example.com", "zeta@example.com", "  "},
			want:       "violation 1; violation 2; contact: alpha@example.com, zeta@example.com",
		},
		{
			name:       "absent contact uses fallback message",
			violations: []string{"violation 1"},
			contacts:   nil,
			want:       "violation 1; Contact your cluster administrator.",
		},
		{
			name:       "whitespace-only contacts use fallback message",
			violations: []string{"violation 1"},
			contacts:   []string{"", "   "},
			want:       "violation 1; Contact your cluster administrator.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FormatViolationMessage(tt.violations, tt.contacts); got != tt.want {
				t.Errorf("FormatViolationMessage() = %q, want %q", got, tt.want)
			}
		})
	}

	t.Run("end-to-end violation message includes contact and never leaks guardrail names", func(t *testing.T) {
		secretClusterName := "internal-cluster-baseline-xyz"
		secretScopedName := "secret-perf-tier-guardrail-999"

		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "perf-app",
				Labels: map[string]string{"tier": "performance"},
			},
		}
		guardrails := []workloadsv1alpha1.WorkloadClassGuardrail{
			{
				ObjectMeta: metav1.ObjectMeta{Name: secretClusterName},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Contact: "platform-core@example.com",
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							DaysOfWeek:                   []string{"Monday", "Tuesday", "Wednesday", "Thursday", "Friday"},
							MaxAllowedWindows:            3,
							MaxNonDisruptionDurationDays: 30,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: secretScopedName},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Selector: &workloadsv1alpha1.GuardrailSelector{
						NamespaceSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"tier": "performance"},
						},
					},
					Contact: "perf-platform@example.com",
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							DaysOfWeek:                   []string{"Monday", "Tuesday", "Wednesday", "Thursday"},
							MaxAllowedWindows:            1,
							MaxNonDisruptionDurationDays: 14,
						},
					},
				},
			},
		}

		wc := &workloadsv1alpha1.WorkloadClass{
			ObjectMeta: metav1.ObjectMeta{Name: "payments", Namespace: "perf-app"},
			Spec: workloadsv1alpha1.WorkloadClassSpec{
				DisruptionPolicy: workloadsv1alpha1.DisruptionPolicy{
					AllowedDisruptionWindows: []workloadsv1alpha1.DisruptionWindow{
						{Name: "w1", DaysOfWeek: []string{"Friday"}},
						{Name: "w2", DaysOfWeek: []string{"Monday"}},
					},
					MaxNonDisruptionDurationDays: 20,
				},
			},
		}

		merged, err := MergeGuardrailsForNamespace(guardrails, ns)
		if err != nil {
			t.Fatalf("MergeGuardrailsForNamespace() failed: %v", err)
		}
		violations := EffectiveGuardrailViolations(wc, merged)
		if len(violations) == 0 {
			t.Fatal("expected violations, got none")
		}
		msg := FormatViolationMessage(violations, merged.Contacts)
		if !strings.Contains(msg, "contact: perf-platform@example.com, platform-core@example.com") {
			t.Errorf("formatted message missing expected contacts: %q", msg)
		}
		if strings.Contains(msg, secretClusterName) || strings.Contains(msg, secretScopedName) {
			t.Errorf("formatted message leaked guardrail name: %q", msg)
		}
	})

	t.Run("disjoint days violation includes contact and never leaks guardrail names", func(t *testing.T) {
		secretA := "secret-weekend-only"
		secretB := "secret-weekday-only"

		merged := MergeGuardrails([]workloadsv1alpha1.WorkloadClassGuardrail{
			{
				ObjectMeta: metav1.ObjectMeta{Name: secretA},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Contact: "ops@example.com",
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							DaysOfWeek:                   []string{"Saturday", "Sunday"},
							MaxNonDisruptionDurationDays: 30,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: secretB},
				Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1alpha1.Constraints{
						Disruption: workloadsv1alpha1.Disruption{
							DaysOfWeek:                   []string{"Monday"},
							MaxNonDisruptionDurationDays: 30,
						},
					},
				},
			},
		})

		wc := &workloadsv1alpha1.WorkloadClass{
			Spec: workloadsv1alpha1.WorkloadClassSpec{
				DisruptionPolicy: workloadsv1alpha1.DisruptionPolicy{
					MaxNonDisruptionDurationDays: 7,
				},
			},
		}

		violations := EffectiveGuardrailViolations(wc, merged)
		msg := FormatViolationMessage(violations, merged.Contacts)
		if !strings.Contains(msg, DisjointDaysOfWeekMessage) {
			t.Errorf("expected disjoint days message in %q", msg)
		}
		if !strings.Contains(msg, "contact: ops@example.com") {
			t.Errorf("expected contact in %q", msg)
		}
		if strings.Contains(msg, secretA) || strings.Contains(msg, secretB) {
			t.Errorf("disjoint message leaked guardrail name: %q", msg)
		}
	})
}
