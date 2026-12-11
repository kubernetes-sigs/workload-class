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
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

const placementUnattachedMsg = "WorkloadClass references an infrastructure profile, but the plugin has not attached"

// placementPluginCondition returns the PlacementPluginAttached condition of the WorkloadClass if it was set for the
// current generation. Otherwise, it returns a PluginPending condition, so that the placement plugin controller attaches
// again after a spec change. If the WorkloadClass does not have an InfrastructureProfileRef, it returns nil.
func placementPluginCondition(wc *workloadsv1alpha1.WorkloadClass) *metav1.Condition {
	if wc.Spec.InfrastructureProfileRef == nil {
		return nil
	}

	if existing := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached); existing != nil && existing.ObservedGeneration == wc.Generation {
		cond := *existing
		return &cond
	}

	// The placement plugin has not attached for the current generation.
	return &metav1.Condition{
		Type:               workloadsv1alpha1.ConditionTypePlacementPluginAttached,
		Status:             metav1.ConditionFalse,
		Reason:             workloadsv1alpha1.ReasonPluginPending,
		Message:            fmt.Sprintf("Waiting for plugin controller to reconcile %s", wc.Spec.InfrastructureProfileRef.Kind),
		ObservedGeneration: wc.Generation,
	}
}

// placementValidatedCondition builds the PlacementValidated condition for the WorkloadClass.
//
// It validates spec.capacityStrategy against the placement constraints of the WorkloadClassGuardrails and fails if
// the placement plugin has not attached the referenced infrastructure profile (pluginCond). It is independent of the
// Validated condition: placement failures never stop the WorkloadClass from protecting its Pods. PodSelector overlap
// does not affect it either, because each Pod is placed according to its best-match WorkloadClass.
//
// It returns nil if the WorkloadClass sets neither spec.capacityStrategy nor spec.infrastructureProfileRef and no
// guardrail requires a capacityStrategy.
func placementValidatedCondition(
	ctx context.Context,
	wc *workloadsv1alpha1.WorkloadClass,
	guardrails []workloadsv1alpha1.WorkloadClassGuardrail,
	pluginCond *metav1.Condition,
) *metav1.Condition {
	violations := validateCapacityStrategy(ctx, wc, guardrails)
	if wc.Spec.CapacityStrategy == nil && wc.Spec.InfrastructureProfileRef == nil && len(violations) == 0 {
		return nil
	}
	if wc.Spec.PodSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(wc.Spec.PodSelector); err != nil {
			violations = append([]string{fmt.Sprintf("`podSelector` must be a valid label selector: %v", err)}, violations...)
		}
	}

	cond := metav1.Condition{
		Type:               workloadsv1alpha1.ConditionTypePlacementValidated,
		Status:             metav1.ConditionTrue,
		Reason:             workloadsv1alpha1.ReasonValidationPassed,
		Message:            validationPassedMsg,
		ObservedGeneration: wc.Generation,
	}
	switch {
	case len(violations) > 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = workloadsv1alpha1.ReasonValidationFailed
		cond.Message = truncateMessage(strings.Join(violations, "; "), maxConditionMessageLen)
	case len(guardrails) == 0:
		cond.Reason = workloadsv1alpha1.ReasonNoGuardrails
		cond.Message = noGuardrailsMsg
	}
	if pluginCond != nil && pluginCond.Status != metav1.ConditionTrue {
		addPlacementViolation(&cond, pluginCond)
	}
	return &cond
}

// addPlacementViolation marks the placement condition as failed because the placement plugin has not attached.
func addPlacementViolation(placement, plugin *metav1.Condition) {
	violationMsg := placementUnattachedMsg
	if plugin.Message != "" {
		violationMsg = fmt.Sprintf("%s: %s", placementUnattachedMsg, plugin.Message)
	}

	if placement.Status == metav1.ConditionFalse {
		placement.Message = truncateMessage(placement.Message+"; "+violationMsg, maxConditionMessageLen)
	} else {
		placement.Message = truncateMessage(violationMsg, maxConditionMessageLen)
	}
	placement.Status = metav1.ConditionFalse
	placement.Reason = workloadsv1alpha1.ReasonValidationFailed
}
