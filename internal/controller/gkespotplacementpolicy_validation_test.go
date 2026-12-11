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
	"testing"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func TestValidateSpotPolicyAgainstGuardrails(t *testing.T) {
	dur1h := metav1.Duration{Duration: 1 * time.Hour}
	dur2h := metav1.Duration{Duration: 2 * time.Hour}

	tests := []struct {
		name           string
		policySpec     workloadsv1alpha1.GKESpotPlacementPolicySpec
		guardrailJSONs []string
		wantViolations []string
	}{
		{
			name:           "empty_policy_against_guardrail_with_no_placement_constraints_passes",
			policySpec:     workloadsv1alpha1.GKESpotPlacementPolicySpec{},
			guardrailJSONs: nil,
			wantViolations: nil,
		},
		{
			name:       "Forbidden_enforcementMode_fails",
			policySpec: workloadsv1alpha1.GKESpotPlacementPolicySpec{},
			guardrailJSONs: []string{
				`{"enforcementMode":"Forbidden"}`,
			},
			wantViolations: []string{
				"GKESpotPlacementPolicy is not allowed when guardrail enforcementMode is Forbidden",
			},
		},
		{
			name: "RequiredReversionAction_passes_when_matching",
			policySpec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
				Reversion: workloadsv1alpha1.SpotReversionPolicy{
					Action: workloadsv1alpha1.ActiveReversionAction,
				},
			},
			guardrailJSONs: []string{
				`{"reversion":{"requiredReversionAction":"Active"}}`,
			},
			wantViolations: nil,
		},
		{
			name: "RequiredReversionAction_fails_when_mismatched",
			policySpec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
				Reversion: workloadsv1alpha1.SpotReversionPolicy{
					Action: workloadsv1alpha1.LazyReversionAction,
				},
			},
			guardrailJSONs: []string{
				`{"reversion":{"requiredReversionAction":"Active"}}`,
			},
			wantViolations: []string{
				"reversion action Lazy does not match guardrail requiredReversionAction Active",
			},
		},
		{
			name: "MaxFallbackDuration_fails_when_reversion_action_is_None_or_default_empty",
			policySpec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
				Reversion: workloadsv1alpha1.SpotReversionPolicy{
					Action: workloadsv1alpha1.NoneReversionAction,
				},
			},
			guardrailJSONs: []string{
				`{"reversion":{"maxFallbackDuration":"2h"}}`,
			},
			wantViolations: []string{
				"reversion action cannot be None when guardrail specifies maxFallbackDuration",
			},
		},
		{
			name: "MaxFallbackDuration_fails_when_minDurationOnFallback_exceeds_it",
			policySpec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
				Reversion: workloadsv1alpha1.SpotReversionPolicy{
					Action:                workloadsv1alpha1.ActiveReversionAction,
					MinDurationOnFallback: &dur2h,
				},
			},
			guardrailJSONs: []string{
				`{"reversion":{"maxFallbackDuration":"1h"}}`,
			},
			wantViolations: []string{
				"minDurationOnFallback 2h0m0s exceeds guardrail maxFallbackDuration 1h0m0s",
			},
		},
		{
			name: "MaxFallbackDuration_passes_when_minDurationOnFallback_is_within_limit",
			policySpec: workloadsv1alpha1.GKESpotPlacementPolicySpec{
				Reversion: workloadsv1alpha1.SpotReversionPolicy{
					Action:                workloadsv1alpha1.ActiveReversionAction,
					MinDurationOnFallback: &dur1h,
				},
			},
			guardrailJSONs: []string{
				`{"reversion":{"maxFallbackDuration":"2h"}}`,
			},
			wantViolations: nil,
		},
		{
			name:       "multiple_guardrails_deduplicate_identical_violations_and_combine_distinct_ones",
			policySpec: workloadsv1alpha1.GKESpotPlacementPolicySpec{},
			guardrailJSONs: []string{
				`{"enforcementMode":"Forbidden"}`,
				`{"enforcementMode":"Forbidden","reversion":{"requiredReversionAction":"Active"}}`,
			},
			wantViolations: []string{
				"GKESpotPlacementPolicy is not allowed when guardrail enforcementMode is Forbidden",
				"reversion action None does not match guardrail requiredReversionAction Active",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			policy := &workloadsv1alpha1.GKESpotPlacementPolicy{
				Spec: tc.policySpec,
			}
			guardrails := make([]workloadsv1alpha1.WorkloadClassGuardrail, 0, len(tc.guardrailJSONs))
			for _, raw := range tc.guardrailJSONs {
				guardrails = append(guardrails, workloadsv1alpha1.WorkloadClassGuardrail{
					Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
						Constraints: workloadsv1alpha1.Constraints{
							Placement: []workloadsv1alpha1.PluginConstraint{
								{
									Name:       workloadsv1alpha1.PluginNameGKESpotPlacement,
									Parameters: &apiextensionsv1.JSON{Raw: []byte(raw)},
								},
							},
						},
					},
				})
			}

			got := validateSpotPolicyAgainstGuardrails(policy, guardrails)
			if len(got) != len(tc.wantViolations) {
				t.Fatalf("got %d violations (%v), want %d (%v)", len(got), got, len(tc.wantViolations), tc.wantViolations)
			}
			for i := range got {
				if got[i] != tc.wantViolations[i] {
					t.Errorf("violation[%d] = %q, want %q", i, got[i], tc.wantViolations[i])
				}
			}
		})
	}
}
