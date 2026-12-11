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
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/util/intstr"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

// validateCapacityStrategy validates WorkloadClass.Spec.CapacityStrategy against the aggregated
// capacity constraints across all WorkloadClassGuardrails.
//
// It aggregates the most restrictive constraints (EnforcementMode, MinSpotRatio, and whether
// fallback to OnDemand is allowed) and checks:
//   - If CapacityStrategy is omitted (nil), validation fails when EnforcementMode is Required.
//   - When EnforcementMode is Required, CapacityStrategy.Type must be Spot and SpotRatio cannot be 0%.
//   - When EnforcementMode is Forbidden, CapacityStrategy.Type cannot be Spot.
//   - SpotRatio must be greater than or equal to the guardrail MinSpotRatio.
//   - FallbackAction cannot be FallbackToOnDemand when guardrails disallow fallback to OnDemand.
func validateCapacityStrategy(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, guardrails []workloadsv1alpha1.WorkloadClassGuardrail) []string {
	if len(guardrails) == 0 {
		return nil
	}

	var violations []string
	enforcementMode, minSpotRatioPct, allowFallback, err := guardrailCapacityConstraints(ctx, guardrails)
	if err != nil {
		violations = append(violations, fmt.Sprintf("failed to parse guardrail parameters: %v", err))
	}

	if wc.Spec.CapacityStrategy == nil {
		if enforcementMode == workloadsv1alpha1.RequiredEnforcementMode {
			violations = append(violations, "capacityStrategy is required when guardrail enforcementMode is Required")
		}
		return violations
	}

	cs := wc.Spec.CapacityStrategy

	csType := cs.Type
	if csType == "" {
		csType = workloadsv1alpha1.SpotPlacementTypeSpot
	}

	spotRatio := 100
	spotRatioValid := true
	if csType == workloadsv1alpha1.SpotPlacementTypeOnDemand {
		spotRatio = 0
	} else if cs.SpotRatio != "" {
		parsed, err := utils.ParsePercentage(cs.SpotRatio)
		if err != nil {
			violations = append(violations, fmt.Sprintf("invalid spotRatio %q: %v", cs.SpotRatio, err))
			spotRatioValid = false
		} else {
			spotRatio = parsed
		}
	}

	fallbackAction := cs.FallbackAction
	if fallbackAction == "" {
		fallbackAction = workloadsv1alpha1.FallbackActionFail
	}

	switch enforcementMode {
	case workloadsv1alpha1.RequiredEnforcementMode:
		if csType != workloadsv1alpha1.SpotPlacementTypeSpot {
			violations = append(violations, fmt.Sprintf("capacityStrategy type %s is not allowed when guardrail enforcementMode is Required", csType))
		} else if spotRatioValid && spotRatio == 0 {
			violations = append(violations, "spotRatio cannot be 0% when guardrail enforcementMode is Required")
		}
	case workloadsv1alpha1.ForbiddenEnforcementMode:
		if csType == workloadsv1alpha1.SpotPlacementTypeSpot {
			violations = append(violations, fmt.Sprintf("capacityStrategy type %s is not allowed when guardrail enforcementMode is Forbidden", csType))
		}
	}

	if csType == workloadsv1alpha1.SpotPlacementTypeSpot && spotRatioValid && minSpotRatioPct > 0 && spotRatio < minSpotRatioPct {
		violations = append(violations, fmt.Sprintf("spotRatio %d%% is less than guardrail minSpotRatio %d%%", spotRatio, minSpotRatioPct))
	}

	if !allowFallback && fallbackAction == workloadsv1alpha1.FallbackActionFallbackToOnDemand {
		violations = append(violations, "fallback action FallbackToOnDemand is not allowed when guardrail disallows fallback to OnDemand")
	}

	return violations
}

// guardrailCapacityConstraints returns the most restrictive capacity strategy constraints from all WorkloadClassGuardrails.
// Capacity strategy constraints are: EnforcementMode, MinSpotRatio (as an integer percentage), and AllowFallbackToOnDemand.
// If there are no guardrails, default least-restrictive constraints (Allowed, 0, true) are returned.
func guardrailCapacityConstraints(ctx context.Context, guardrails []workloadsv1alpha1.WorkloadClassGuardrail) (workloadsv1alpha1.EnforcementMode, int, bool, error) {
	log := logf.FromContext(ctx)

	enforcementMode := workloadsv1alpha1.AllowedEnforcementMode
	minSpotRatioPct := 0
	allowFallback := true

	if len(guardrails) == 0 {
		log.Info("WorkloadClassGuardrailList is empty, returning default CapacityStrategy constraints")
		return enforcementMode, minSpotRatioPct, allowFallback, nil
	}

	var errs []error
	for _, g := range guardrails {
		if err := applyPlacementCapacityConstraints(ctx, g.Name, g.Spec.Constraints.Placement, &enforcementMode, &minSpotRatioPct, &allowFallback); err != nil {
			errs = append(errs, err)
		}
	}

	return enforcementMode, minSpotRatioPct, allowFallback, errors.Join(errs...)
}

// applyPlacementCapacityConstraints inspects the placement plugin constraints of a single WorkloadClassGuardrail,
// decodes any gke-spot-placement parameters, and updates the effective capacity constraints in-place to reflect
// the most restrictive settings seen so far:
//   - enforcementMode precedence: Forbidden > Required > Allowed
//   - minSpotRatioPct: highest minimum spot percentage (0 if enforcementMode is Forbidden)
//   - allowFallback: set to false if AllowFallbackToOnDemand is false or MaxFallbackRatio is 0 / "0%"
func applyPlacementCapacityConstraints(ctx context.Context, guardrailName string, placement []workloadsv1alpha1.PluginConstraint, enforcementMode *workloadsv1alpha1.EnforcementMode, minSpotRatioPct *int, allowFallback *bool) error {
	log := logf.FromContext(ctx)

	var errs []error
	for _, c := range placement {
		if c.Name != workloadsv1alpha1.PluginNameGKESpotPlacement || c.Parameters == nil || len(c.Parameters.Raw) == 0 {
			continue
		}

		params, err := utils.ParseGKESpotGuardrailParameters(c.Parameters.Raw)
		if err != nil {
			log.Error(err, "Failed to decode GKESpotGuardrailParameters", "guardrail", guardrailName)
			errs = append(errs, fmt.Errorf("guardrail %s: %w", guardrailName, err))
			continue
		}

		switch params.EnforcementMode {
		case "", workloadsv1alpha1.AllowedEnforcementMode:
		case workloadsv1alpha1.ForbiddenEnforcementMode:
			*enforcementMode = workloadsv1alpha1.ForbiddenEnforcementMode
			*minSpotRatioPct = 0
		case workloadsv1alpha1.RequiredEnforcementMode:
			if *enforcementMode != workloadsv1alpha1.ForbiddenEnforcementMode {
				*enforcementMode = workloadsv1alpha1.RequiredEnforcementMode
			}
		default:
			// Fail closed rather than treating an unknown mode as Allowed.
			errs = append(errs, fmt.Errorf("guardrail %s has invalid enforcementMode %q: must be one of Allowed, Required, Forbidden", guardrailName, params.EnforcementMode))
		}

		if params.MinSpotRatio != nil {
			parsed, err := utils.ParsePercentage(*params.MinSpotRatio)
			if err != nil {
				log.Error(err, "Failed to parse GKESpotGuardrailParameters minSpotRatio", "guardrail", guardrailName)
				errs = append(errs, fmt.Errorf("guardrail %s has invalid minSpotRatio %q: %w", guardrailName, *params.MinSpotRatio, err))
				continue
			}
			if *enforcementMode != workloadsv1alpha1.ForbiddenEnforcementMode && parsed > *minSpotRatioPct {
				*minSpotRatioPct = parsed
			}
		}

		if params.Fallback != nil {
			if params.Fallback.AllowFallbackToOnDemand != nil && !*params.Fallback.AllowFallbackToOnDemand {
				*allowFallback = false
			}
			if params.Fallback.MaxFallbackRatio != nil {
				mfr := params.Fallback.MaxFallbackRatio
				isZero := (mfr.Type == intstr.Int && mfr.IntVal == 0) || (mfr.Type == intstr.String && (mfr.StrVal == "0%" || mfr.StrVal == "0"))
				if isZero {
					*allowFallback = false
				}
			}
		}
	}

	return errors.Join(errs...)
}
