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
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

const (
	fallbackActiveMsg = "One or more Spot-targeted Pods are running on On-Demand fallback nodes"
	spotTargetMetMsg  = "No Spot-targeted Pods are running on On-Demand fallback nodes"
	scaledToZeroMsg   = "The workload has no active Pods"
)

// workloadPods is the classification of a WorkloadClass's active (non-terminating, non-terminal) Pods by
// placement.
type workloadPods struct {
	// active is the number of active Pods selected by the WorkloadClass, including unscheduled ones.
	active int
	// spot is the number of Pods scheduled on Spot nodes.
	spot int
	// pendingSpot is the number of unscheduled Spot-targeted Pods. They are waiting for Spot capacity and
	// count as Spot for ratio purposes (as the Pod placement webhook does), so a scale-up doesn't look like a
	// Spot deficit.
	pendingSpot int
	// fallback holds the Spot-targeted Pods scheduled on non-Spot nodes: the Pods that have fallen back to
	// On-Demand and are candidates for reversion.
	fallback []corev1.Pod
}

// desiredFallbackCondition computes the InFallback condition the WorkloadClass should have. It returns
// (nil, false) when the condition should be absent, and (nil, true) when the current condition should be
// left untouched.
//
// The workload is in fallback when any Spot-targeted Pod (one carrying the Spot nodeSelector or toleration) is
// running on a non-Spot node. Pods placed on On-Demand on purpose (Type OnDemand, or to meet a SpotRatio below
// 100%) carry no Spot targeting, and unscheduled Pods are ignored, so scale-ups and rollouts don't register as
// fallback.
//
//   - Not applicable (no Spot targeting or FallbackAction is not FallbackToOnDemand): absent.
//   - In fallback: InFallback=True.
//   - Not in fallback: InFallback=False, except with reversion None, where InFallback=True is latched (so the
//     Pod placement webhook keeps new Pods on On-Demand) until the workload scales down to zero Pods.
func desiredFallbackCondition(wc *workloadsv1alpha1.WorkloadClass, pods workloadPods, reversion workloadsv1alpha1.ReversionAction) (cond *metav1.Condition, keep bool) {
	if !tracksFallback(wc) {
		return nil, false
	}

	c := &metav1.Condition{Type: workloadsv1alpha1.ConditionTypeInFallback, ObservedGeneration: wc.Generation}
	latched := meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback)

	switch {
	case len(pods.fallback) > 0:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, workloadsv1alpha1.ReasonFallbackActive, fallbackActiveMsg
	case latched && reversion == workloadsv1alpha1.NoneReversionAction && pods.active > 0:
		return nil, true
	case pods.active == 0:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, workloadsv1alpha1.ReasonSpotTargetMet, scaledToZeroMsg
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, workloadsv1alpha1.ReasonSpotTargetMet, spotTargetMetMsg
	}
	return c, false
}

// reconcileFallbackState computes and persists the InFallback condition for the WorkloadClass. policy is the
// WorkloadClass's attached GKESpotPlacementPolicy, or nil. It returns the classification of the
// WorkloadClass's Pods so later steps (reversion) can reuse it.
func (r *GKESpotPlacementReconciler) reconcileFallbackState(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, policy *workloadsv1alpha1.GKESpotPlacementPolicy) (workloadPods, error) {
	var pods workloadPods
	if tracksFallback(wc) {
		spotNodes, err := r.listSpotNodeNames(ctx)
		if err != nil {
			return pods, err
		}
		reservationNodes, err := r.listMatchingReservationNodeNames(ctx, policy)
		if err != nil {
			return pods, err
		}
		pods, err = r.classifyWorkloadPods(ctx, wc, spotNodes, reservationNodes)
		if err != nil {
			return pods, err
		}
	}

	desired, keep := desiredFallbackCondition(wc, pods, reversionActionFor(policy))
	if keep {
		return pods, nil
	}
	if err := r.setFallbackCondition(ctx, wc, desired); err != nil {
		return pods, err
	}
	return pods, nil
}

// clearFallbackState removes the InFallback condition, used when the WorkloadClass leaves the plugin's scope
// or is no longer validated (the Pod placement webhook doesn't act on it, so the condition would be stale).
func (r *GKESpotPlacementReconciler) clearFallbackState(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass) error {
	return r.setFallbackCondition(ctx, wc, nil)
}

// setFallbackCondition persists the InFallback condition (or removes it when desired is nil) on the latest
// WorkloadClass, retrying on conflicts and touching no other status fields. wc is updated in place on success.
func (r *GKESpotPlacementReconciler) setFallbackCondition(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, desired *metav1.Condition) error {
	key := client.ObjectKeyFromObject(wc)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &workloadsv1alpha1.WorkloadClass{}
		if err := r.Get(ctx, key, latest); err != nil {
			return client.IgnoreNotFound(err)
		}

		var changed bool
		if desired == nil {
			changed = meta.RemoveStatusCondition(&latest.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback)
		} else {
			changed = meta.SetStatusCondition(&latest.Status.Conditions, *desired)
		}
		if !changed {
			wc.Status.Conditions = latest.Status.Conditions
			return nil
		}

		if err := r.Status().Update(ctx, latest); err != nil {
			return err
		}
		wc.Status.Conditions = latest.Status.Conditions
		logf.FromContext(ctx).Info("Updated Spot fallback state", "inFallback", conditionStatus(desired))
		return nil
	})
}

func conditionStatus(c *metav1.Condition) string {
	if c == nil {
		return "<removed>"
	}
	return string(c.Status)
}

// attachedPolicy returns the GKESpotPlacementPolicy the WorkloadClass references, or nil if it references none,
// the policy has not attached (PlacementPluginAttached is not True), or the policy does not exist.
func (r *GKESpotPlacementReconciler) attachedPolicy(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass) (*workloadsv1alpha1.GKESpotPlacementPolicy, error) {
	ref := wc.Spec.InfrastructureProfileRef
	if !utils.ReferencesGKESpotPlacementPolicy(ref) ||
		!meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached) {
		return nil, nil
	}

	policy := &workloadsv1alpha1.GKESpotPlacementPolicy{}
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Name}, policy); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get GKESpotPlacementPolicy %s: %w", ref.Name, err)
	}
	return policy, nil
}

// reversionActionFor returns the effective reversion action for a policy: the policy's action, defaulting to
// None when unset. Without an attached policy there is no reversion configuration, and reversion is treated
// as Lazy (matching the Pod placement webhook).
func reversionActionFor(policy *workloadsv1alpha1.GKESpotPlacementPolicy) workloadsv1alpha1.ReversionAction {
	if policy == nil {
		return workloadsv1alpha1.LazyReversionAction
	}
	if policy.Spec.Reversion.Action == "" {
		return workloadsv1alpha1.NoneReversionAction
	}
	return policy.Spec.Reversion.Action
}

// listSpotNodeNames returns the names of all nodes labeled as GKE Spot nodes.
func (r *GKESpotPlacementReconciler) listSpotNodeNames(ctx context.Context) (map[string]bool, error) {
	nodes := &corev1.NodeList{}
	if err := r.List(ctx, nodes, client.MatchingLabels{utils.SpotLabelKey: utils.SpotLabelValue}); err != nil {
		return nil, fmt.Errorf("failed to list Spot nodes: %w", err)
	}

	spotNodes := make(map[string]bool, len(nodes.Items))
	for i := range nodes.Items {
		spotNodes[nodes.Items[i].Name] = true
	}
	return spotNodes, nil
}

// listMatchingReservationNodeNames returns the names of nodes carrying labels matching the
// policy's configured FallbackReservation. Pods scheduled onto these prepaid reservation nodes
// are not treated as On-Demand fallback and are skipped by Spot reversion.
func (r *GKESpotPlacementReconciler) listMatchingReservationNodeNames(ctx context.Context, policy *workloadsv1alpha1.GKESpotPlacementPolicy) (map[string]bool, error) {
	if policy == nil {
		return nil, nil
	}
	matchLabels := utils.ReservationNodeMatchLabels(policy.Spec.FallbackReservation)
	if len(matchLabels) == 0 {
		return nil, nil
	}
	nodes := &corev1.NodeList{}
	if err := r.List(ctx, nodes, client.MatchingLabels(matchLabels)); err != nil {
		return nil, fmt.Errorf("failed to list reservation nodes: %w", err)
	}
	reserved := make(map[string]bool, len(nodes.Items))
	for i := range nodes.Items {
		reserved[nodes.Items[i].Name] = true
	}
	return reserved, nil
}

// classifyWorkloadPods splits the active Pods governed by the WorkloadClass (see utils.GovernedPods) by placement.
// Each Pod is only counted for its best-matching WorkloadClass, matching the Pod placement webhook and the Pod watch
// mapper. Pods running on nodes in reservationNodes (matching the policy's prepaid FallbackReservation) are not
// added to fallback so Active/forced Spot reversion does not disrupt prepaid reserved capacity.
func (r *GKESpotPlacementReconciler) classifyWorkloadPods(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, spotNodes, reservationNodes map[string]bool) (workloadPods, error) {
	var result workloadPods

	pods, err := utils.GovernedPods(ctx, r.Client, wc)
	if err != nil {
		return result, err
	}

	for i := range pods {
		pod := &pods[i]
		if !utils.IsPodActive(pod) {
			continue
		}
		result.active++
		targeted := utils.IsPodTargetedForSpot(pod)
		switch {
		case pod.Spec.NodeName == "":
			if targeted {
				result.pendingSpot++
			}
		case spotNodes[pod.Spec.NodeName]:
			result.spot++
		case reservationNodes[pod.Spec.NodeName]:
			// Prepaid reservation capacity: not counted as On-Demand fallback and skipped by Spot reversion.
		case targeted:
			result.fallback = append(result.fallback, *pod)
		}
	}
	// Oldest fallback Pods first (breaking ties by name), so reversion is deterministic and evicts the
	// longest-running fallback first.
	slices.SortFunc(result.fallback, func(a, b corev1.Pod) int {
		return cmp.Or(
			podFallbackStartTime(&a).Compare(podFallbackStartTime(&b)),
			cmp.Compare(a.Name, b.Name),
		)
	})
	return result, nil
}

// podFallbackStartTime approximates when the Pod started running on its (On-Demand) node: its start time,
// else when it was scheduled, else its creation time.
func podFallbackStartTime(pod *corev1.Pod) time.Time {
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		return pod.Status.StartTime.Time
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
			return cond.LastTransitionTime.Time
		}
	}
	return pod.CreationTimestamp.Time
}
