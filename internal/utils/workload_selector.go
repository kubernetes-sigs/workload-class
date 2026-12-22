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
	"maps"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// WorkloadSelector returns the part of a workload governed by wc, excluding Pods
// selected by older classes. When enforced is true, wc must be the namespace's
// enforced class, and only the workload selector applies. The caller must check
// separately that the workload selector does not select other workloads.
//
// A nil result without an error means no safe PDB: the workload has no selector,
// the partition is empty, or it cannot be expressed as one conjunction. Malformed
// selectors used in the calculation return an error. Inputs are not mutated.
func WorkloadSelector(
	workload *metav1.LabelSelector, wc *workloadsv1alpha1.WorkloadClass,
	classes []workloadsv1alpha1.WorkloadClass, enforced bool,
) (*metav1.LabelSelector, error) {
	if wc == nil || !wc.DeletionTimestamp.IsZero() || workload == nil ||
		len(workload.MatchLabels)+len(workload.MatchExpressions) == 0 {
		return nil, nil
	}
	class := wc.Spec.PodSelector
	if enforced {
		class = &metav1.LabelSelector{}
	}
	overlap, err := SelectorsOverlap(workload, class)
	if err != nil || !overlap {
		return nil, err
	}

	constraints := map[string]*keyConstraint{}
	addSelector(constraints, workload)
	addSelector(constraints, class)
	if !enforced {
		ok, err := excludeOlderClasses(constraints, wc, classes)
		if err != nil || !ok {
			return nil, err
		}
	}
	return selectorFromConstraints(constraints), nil
}

func excludeOlderClasses(
	constraints map[string]*keyConstraint, wc *workloadsv1alpha1.WorkloadClass, classes []workloadsv1alpha1.WorkloadClass,
) (bool, error) {
	exact := true
	for i := range classes {
		other := &classes[i]
		if other.Namespace != wc.Namespace || !other.DeletionTimestamp.IsZero() || other.Name == wc.Name {
			continue
		}
		if wc.CreationTimestamp.Before(&other.CreationTimestamp) ||
			(wc.CreationTimestamp.Equal(&other.CreationTimestamp) && wc.Name < other.Name) {
			continue
		}
		overlap, err := SelectorsOverlap(wc.Spec.PodSelector, other.Spec.PodSelector)
		if err != nil {
			return false, fmt.Errorf("WorkloadClass %s: %w", other.Name, err)
		}
		if !overlap {
			continue
		}
		exclusion, err := classExclusion(wc.Spec.PodSelector, other.Spec.PodSelector)
		if err != nil {
			return false, err
		}
		if exclusion == nil {
			exact = false
			continue
		}
		constraintFor(constraints, exclusion.Key).add(exclusion.Operator, exclusion.Values)
	}
	return exact, nil
}

// classExclusion negates the higher-priority selector relative to the class,
// independent of any particular workload or the order of sibling classes.
// A requirement is implied by the class if its opposite cannot overlap it.
// With no remaining requirements the class is shadowed; with two or more
// we'd need OR (e.g. not (a AND b)), which a LabelSelector cannot express.
func classExclusion(class, higher *metav1.LabelSelector) (*metav1.LabelSelectorRequirement, error) {
	constraints := map[string]*keyConstraint{}
	addSelector(constraints, higher)
	var exclusion *metav1.LabelSelectorRequirement
	for _, req := range normalizedRequirements(constraints) {
		switch req.Operator {
		case metav1.LabelSelectorOpIn:
			req.Operator = metav1.LabelSelectorOpNotIn
		case metav1.LabelSelectorOpNotIn:
			req.Operator = metav1.LabelSelectorOpIn
		case metav1.LabelSelectorOpExists:
			req.Operator = metav1.LabelSelectorOpDoesNotExist
		case metav1.LabelSelectorOpDoesNotExist:
			req.Operator = metav1.LabelSelectorOpExists
		}
		possible, err := SelectorsOverlap(class, &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{req}})
		if err != nil {
			return nil, err
		}
		if possible {
			if exclusion != nil {
				return nil, nil
			}
			exclusion = &req
		}
	}
	return exclusion, nil
}

// normalizedRequirements folds constraints on the same key and orders both
// keys and values so a different list order never causes a PDB update.
func normalizedRequirements(constraints map[string]*keyConstraint) []metav1.LabelSelectorRequirement {
	var result []metav1.LabelSelectorRequirement
	for _, key := range slices.Sorted(maps.Keys(constraints)) {
		c := constraints[key]
		add := func(op metav1.LabelSelectorOperator, values []string) {
			result = append(result, metav1.LabelSelectorRequirement{Key: key, Operator: op, Values: values})
		}
		switch {
		case c.notExists:
			add(metav1.LabelSelectorOpDoesNotExist, nil)
		case c.in != nil:
			add(metav1.LabelSelectorOpIn, sets.List(c.in.Difference(c.notIn)))
		default:
			if c.exists {
				add(metav1.LabelSelectorOpExists, nil)
			}
			// NotIn alone also matches absent labels, unlike Exists AND NotIn.
			if len(c.notIn) > 0 {
				add(metav1.LabelSelectorOpNotIn, sets.List(c.notIn))
			}
		}
	}
	return result
}

func selectorFromConstraints(constraints map[string]*keyConstraint) *metav1.LabelSelector {
	for _, c := range constraints {
		if !c.satisfiable() {
			return nil
		}
	}
	selector := &metav1.LabelSelector{}
	for _, req := range normalizedRequirements(constraints) {
		if req.Operator == metav1.LabelSelectorOpIn && len(req.Values) == 1 {
			if selector.MatchLabels == nil {
				selector.MatchLabels = make(map[string]string)
			}
			selector.MatchLabels[req.Key] = req.Values[0]
		} else {
			selector.MatchExpressions = append(selector.MatchExpressions, req)
		}
	}
	return selector
}
