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
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

const (
	// FallbackContactMessage is appended to violation messages when no matching guardrail sets spec.contact.
	FallbackContactMessage = "Contact your cluster administrator."

	// DisjointDaysOfWeekMessage is reported when matching guardrails restrict daysOfWeek to disjoint sets.
	DisjointDaysOfWeekMessage = "cluster guardrails restrict `daysOfWeek` to disjoint sets, so no disruption window can comply"
)

// MergedGuardrail holds the strictest effective disruption constraints merged across a set of
// matching WorkloadClassGuardrails, along with deduplicated contact strings in deterministic order.
type MergedGuardrail struct {
	// Disruption contains the merged strictest disruption constraints.
	Disruption workloadsv1alpha1.Disruption
	// DisjointDaysOfWeek is true when two or more guardrails restrict daysOfWeek to disjoint sets,
	// leaving no allowed day.
	DisjointDaysOfWeek bool
	// Contacts contains the sorted, deduplicated non-empty spec.contact values from the merged guardrails.
	Contacts []string
	// GuardrailCount is the number of guardrails merged into this result.
	GuardrailCount int
}

// FilterMatchingGuardrails returns only the guardrails that apply to the given namespace
// (all cluster-wide guardrails plus scoped guardrails whose namespaceSelector matches ns).
// It returns an error if any guardrail has an invalid namespaceSelector.
func FilterMatchingGuardrails(
	guardrails []workloadsv1alpha1.WorkloadClassGuardrail,
	ns *corev1.Namespace,
) ([]workloadsv1alpha1.WorkloadClassGuardrail, error) {
	var matched []workloadsv1alpha1.WorkloadClassGuardrail
	for i := range guardrails {
		ok, err := GuardrailMatchesNamespace(&guardrails[i], ns)
		if err != nil {
			return nil, fmt.Errorf("evaluating guardrail selector: %w", err)
		}
		if ok {
			matched = append(matched, guardrails[i])
		}
	}
	return matched, nil
}

// MergeGuardrails combines the given guardrails using strictest-wins semantics:
//   - DaysOfWeek: intersection of all restricting (non-empty) guardrail day lists.
//   - MaxAllowedWindows: minimum positive limit.
//   - MaxNonDisruptionDurationDays: minimum positive limit.
//   - EnforcedDisruptionTimeoutSeconds: minimum positive limit.
//   - EmergencyOverride: true if any merged cluster-wide guardrail sets emergencyOverride.
//   - Contacts: deduplicated, sorted non-empty spec.contact values.
func MergeGuardrails(guardrails []workloadsv1alpha1.WorkloadClassGuardrail) MergedGuardrail {
	if len(guardrails) == 0 {
		return MergedGuardrail{}
	}

	var (
		effectiveDays     = AllWeekdays()
		daysRestricted    bool
		minWindows        int32
		minDuration       int32
		minTimeout        int32
		emergencyOverride bool
		contactSet        = sets.New[string]()
	)

	for i := range guardrails {
		d := guardrails[i].Spec.Constraints.Disruption
		if len(d.DaysOfWeek) > 0 {
			daysRestricted = true
			allowed := sets.New(d.DaysOfWeek...)
			effectiveDays = slices.DeleteFunc(effectiveDays, func(day string) bool {
				return !allowed.Has(day)
			})
		}
		if d.MaxAllowedWindows > 0 && (minWindows == 0 || d.MaxAllowedWindows < minWindows) {
			minWindows = d.MaxAllowedWindows
		}
		if d.MaxNonDisruptionDurationDays > 0 && (minDuration == 0 || d.MaxNonDisruptionDurationDays < minDuration) {
			minDuration = d.MaxNonDisruptionDurationDays
		}
		if d.EnforcedDisruptionTimeoutSeconds > 0 && (minTimeout == 0 || d.EnforcedDisruptionTimeoutSeconds < minTimeout) {
			minTimeout = d.EnforcedDisruptionTimeoutSeconds
		}
		if d.EmergencyOverride && !IsScopedGuardrail(&guardrails[i]) {
			emergencyOverride = true
		}
		if c := strings.TrimSpace(guardrails[i].Spec.Contact); c != "" {
			contactSet.Insert(c)
		}
	}

	if !daysRestricted {
		effectiveDays = nil
	}
	disjoint := daysRestricted && len(effectiveDays) == 0

	var contacts []string
	if contactSet.Len() > 0 {
		contacts = sets.List(contactSet)
	}

	return MergedGuardrail{
		Disruption: workloadsv1alpha1.Disruption{
			DaysOfWeek:                       effectiveDays,
			MaxAllowedWindows:                minWindows,
			MaxNonDisruptionDurationDays:     minDuration,
			EnforcedDisruptionTimeoutSeconds: minTimeout,
			EmergencyOverride:                emergencyOverride,
		},
		DisjointDaysOfWeek: disjoint,
		Contacts:           contacts,
		GuardrailCount:     len(guardrails),
	}
}

// MergeGuardrailsForNamespace filters guardrails to those matching ns and merges them
// with strictest-wins semantics.
func MergeGuardrailsForNamespace(
	guardrails []workloadsv1alpha1.WorkloadClassGuardrail,
	ns *corev1.Namespace,
) (MergedGuardrail, error) {
	matched, err := FilterMatchingGuardrails(guardrails, ns)
	if err != nil {
		return MergedGuardrail{}, err
	}
	return MergeGuardrails(matched), nil
}

// EffectiveGuardrailViolations validates wlc against a merged set of guardrails.
// Guardrail names are never included in the returned violation descriptions.
func EffectiveGuardrailViolations(wlc *workloadsv1alpha1.WorkloadClass, merged MergedGuardrail) []string {
	if merged.GuardrailCount == 0 {
		return nil
	}

	var violations []string
	if merged.DisjointDaysOfWeek {
		violations = append(violations, DisjointDaysOfWeekMessage)
	}

	effective := workloadsv1alpha1.WorkloadClassGuardrail{
		Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
			Constraints: workloadsv1alpha1.Constraints{
				Disruption: merged.Disruption,
			},
		},
	}
	violations = append(violations, GuardrailViolations(wlc, &effective)...)
	return violations
}

// FormatViolationMessage formats guardrail violations into a single tenant-facing message.
// When contacts contains one or more non-empty values, they are trimmed, deduplicated, sorted,
// and appended as "; contact: <contacts>". Otherwise, FallbackContactMessage is appended.
// Guardrail names are never included.
func FormatViolationMessage(violations []string, contacts []string) string {
	if len(violations) == 0 {
		return ""
	}

	contactSet := sets.New[string]()
	for _, c := range contacts {
		if trimmed := strings.TrimSpace(c); trimmed != "" {
			contactSet.Insert(trimmed)
		}
	}

	base := strings.Join(violations, "; ")
	if contactSet.Len() > 0 {
		return base + "; contact: " + strings.Join(sets.List(contactSet), ", ")
	}
	return base + "; " + FallbackContactMessage
}

// AllWeekdays returns every day of the week, as formatted by time.Weekday.String() (e.g. "Monday").
func AllWeekdays() []string {
	return []string{
		time.Sunday.String(),
		time.Monday.String(),
		time.Tuesday.String(),
		time.Wednesday.String(),
		time.Thursday.String(),
		time.Friday.String(),
		time.Saturday.String(),
	}
}

// GuardrailViolations returns a description of each constraint of the WorkloadClassGuardrail that the
// WorkloadClass violates. It returns an empty slice if the WorkloadClass complies with the guardrail.
//
// Unset (zero-valued) optional guardrail constraints are not enforced. On the WorkloadClass:
//   - Omitting allowedDisruptionWindows allows disruption on every day of the week.
//   - A DisruptionWindow with an empty daysOfWeek is active on every day of the week.
//   - A maxNonDisruptionDurationDays of 0 means no limit, which exceeds any guardrail limit.
func GuardrailViolations(wlc *workloadsv1alpha1.WorkloadClass, g *workloadsv1alpha1.WorkloadClassGuardrail) []string {
	var (
		daysOfWeek                      = g.Spec.Constraints.Disruption.DaysOfWeek
		maxAllowedWindows               = g.Spec.Constraints.Disruption.MaxAllowedWindows
		maxNonDisruptionDurationDays    = g.Spec.Constraints.Disruption.MaxNonDisruptionDurationDays
		wlcMaxNonDisruptionDurationDays = wlc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays
		windows                         = wlc.Spec.DisruptionPolicy.AllowedDisruptionWindows
		violations                      = []string{}
	)

	if v := daysOfWeekViolation(daysOfWeek, windows); v != "" {
		violations = append(violations, v)
	}

	if v := allowedWindowsViolation(int(maxAllowedWindows), len(windows)); v != "" {
		violations = append(violations, v)
	}

	if v := disruptionDurationDaysViolation(wlcMaxNonDisruptionDurationDays, maxNonDisruptionDurationDays); v != "" {
		violations = append(violations, v)
	}

	return violations
}

// daysOfWeekViolation returns a description of how the WorkloadClass disruption windows violate the guardrail
// daysOfWeek, or an empty string if they comply. If several windows violate the guardrail, their descriptions
// are joined with "; ".
//
// An empty guardrail daysOfWeek does not restrict the days. Omitting the windows allows disruption on every day
// of the week, and a window with an empty daysOfWeek is active on every day of the week.
func daysOfWeekViolation(daysOfWeek []string, windows []workloadsv1alpha1.DisruptionWindow) string {
	if len(daysOfWeek) == 0 {
		return ""
	}

	if len(windows) == 0 {
		if IsSubset(AllWeekdays(), daysOfWeek) {
			return ""
		}
		return fmt.Sprintf(
			"`allowedDisruptionWindows` must be specified, with `daysOfWeek` containing only %s (guardrail limit); "+
				"omitting it allows disruption on every day",
			QuotedList(daysOfWeek))
	}

	var violations []string
	for _, dw := range windows {
		if len(dw.DaysOfWeek) == 0 {
			if !IsSubset(AllWeekdays(), daysOfWeek) {
				violations = append(violations, fmt.Sprintf(
					"`daysOfWeek` of disruption window '%s' must be specified and contain only %s (guardrail limit); "+
						"an empty `daysOfWeek` allows disruption on every day",
					dw.Name, QuotedList(daysOfWeek)))
			}
			continue
		}
		if !IsSubset(dw.DaysOfWeek, daysOfWeek) {
			violations = append(violations, fmt.Sprintf(
				"`daysOfWeek` of disruption window '%s' must contain only %s (guardrail limit), got %s",
				dw.Name, QuotedList(daysOfWeek), QuotedList(dw.DaysOfWeek)))
		}
	}
	return strings.Join(violations, "; ")
}

// allowedWindowsViolation returns a description of how the number of WorkloadClass disruption windows
// violates the guardrail maxAllowedWindows, or an empty string if it complies.
//
// A maxAllowedWindows of 0 means the guardrail does not limit the number of windows.
func allowedWindowsViolation(maxAllowedWindows, wlcWindows int) string {
	if maxAllowedWindows > 0 && wlcWindows > maxAllowedWindows {
		return fmt.Sprintf("`allowedDisruptionWindows` must have at most %d items (guardrail limit), got %d", maxAllowedWindows, wlcWindows)
	}
	return ""
}

// disruptionDurationDaysViolation returns a description of how the WorkloadClass maxNonDisruptionDurationDays
// violates the guardrail maxNonDisruptionDurationDays, or an empty string if it complies.
//
// A guardrail value of 0 means the guardrail does not set a limit. A WorkloadClass value of 0 (or less) means
// the WorkloadClass has no limit, which exceeds any guardrail limit.
func disruptionDurationDaysViolation(wlcMaxDays, guardrailMaxDays int32) string {
	if guardrailMaxDays > 0 &&
		(wlcMaxDays <= 0 || wlcMaxDays > guardrailMaxDays) {
		return fmt.Sprintf(
			"`maxNonDisruptionDurationDays` must be between 1 and %d, inclusive (guardrail limit), got %d (0 means no limit)",
			guardrailMaxDays, wlcMaxDays)
	}
	return ""
}
