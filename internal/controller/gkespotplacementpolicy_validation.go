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
	"fmt"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

// validateSpotPolicyAgainstGuardrails returns the guardrail violations of a GKESpotPlacementPolicy: every
// gke-spot-placement entry in spec.constraints.placement must allow GKESpotPlacementPolicies (enforcementMode is not
// Forbidden) and its reversion constraints must be satisfied. Each distinct violation is reported once.
func validateSpotPolicyAgainstGuardrails(spotPolicy *workloadsv1alpha1.GKESpotPlacementPolicy, guardrails []workloadsv1alpha1.WorkloadClassGuardrail) []string {
	var violations []string
	seen := make(map[string]bool)

	reversionAction := spotPolicy.Spec.Reversion.Action
	if reversionAction == "" {
		reversionAction = workloadsv1alpha1.NoneReversionAction
	}

	for _, g := range guardrails {
		validateAgainstPlacementConstraints(g.Spec.Constraints.Placement, spotPolicy.Spec.Reversion, reversionAction, &violations, seen)
	}

	return violations
}

func validateAgainstPlacementConstraints(placement []workloadsv1alpha1.PluginConstraint, reversion workloadsv1alpha1.SpotReversionPolicy, reversionAction workloadsv1alpha1.ReversionAction, violations *[]string, seen map[string]bool) {
	for _, c := range placement {
		if c.Name != workloadsv1alpha1.PluginNameGKESpotPlacement || c.Parameters == nil || len(c.Parameters.Raw) == 0 {
			continue
		}

		params, err := utils.ParseGKESpotGuardrailParameters(c.Parameters.Raw)
		if err != nil {
			addViolation(fmt.Sprintf("invalid %s parameters: %v", workloadsv1alpha1.PluginNameGKESpotPlacement, err), seen, violations)
			continue
		}

		if params.EnforcementMode == workloadsv1alpha1.ForbiddenEnforcementMode {
			addViolation("GKESpotPlacementPolicy is not allowed when guardrail enforcementMode is Forbidden", seen, violations)
		}

		validateReversionConstraints(params.Reversion, reversion, reversionAction, seen, violations)
	}
}

func validateReversionConstraints(constraints *workloadsv1alpha1.GKESpotReversionConstraints, reversion workloadsv1alpha1.SpotReversionPolicy, reversionAction workloadsv1alpha1.ReversionAction, seen map[string]bool, violations *[]string) {
	if constraints == nil {
		return
	}

	if required := constraints.RequiredReversionAction; required != nil && reversionAction != *required {
		addViolation(fmt.Sprintf("reversion action %s does not match guardrail requiredReversionAction %s", reversionAction, *required), seen, violations)
	}

	if constraints.MaxFallbackDuration == nil {
		return
	}

	if reversionAction == workloadsv1alpha1.NoneReversionAction {
		addViolation("reversion action cannot be None when guardrail specifies maxFallbackDuration", seen, violations)
	}

	if reversion.MinDurationOnFallback != nil &&
		reversion.MinDurationOnFallback.Duration > constraints.MaxFallbackDuration.Duration {
		addViolation(fmt.Sprintf("minDurationOnFallback %s exceeds guardrail maxFallbackDuration %s", reversion.MinDurationOnFallback.Duration, constraints.MaxFallbackDuration.Duration), seen, violations)
	}
}

func addViolation(msg string, seen map[string]bool, violations *[]string) {
	if !seen[msg] {
		seen[msg] = true
		*violations = append(*violations, msg)
	}
}
