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

package v1alpha1

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

// existingPodCounts holds placement counts for the active Pods currently selected by a WorkloadClass
// (excluding the incoming Pod being admitted).
type existingPodCounts struct {
	// total is the number of active Pods selected by the WorkloadClass.
	total int
	// effectiveSpot is the number of Pods counted as Spot for SpotRatio purposes (scheduled on a Spot node, or
	// targeted for Spot when unscheduled or the node cannot be fetched).
	effectiveSpot int
	// fallback is the number of Spot-targeted Pods scheduled on a known non-Spot, non-reservation On-Demand node.
	fallback int
}

// isWorkloadInFallback reports whether the WorkloadClass is currently running Pods on On-Demand fallback.
// It honors the InFallback condition when set and otherwise inspects existing Pods: a Pod that was
// targeted for Spot but is running on a non-Spot, non-reservation node indicates the workload has fallen back.
func (d *PodPlacementDefaulter) isWorkloadInFallback(ctx context.Context, incomingPod *corev1.Pod, wc *workloadsv1alpha1.WorkloadClass, spotPolicy *workloadsv1alpha1.GKESpotPlacementPolicy) bool {
	if meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback) {
		return true
	}

	counts, err := d.countWorkloadClassPods(ctx, incomingPod, wc, spotPolicy)
	if err != nil {
		podlog.Error(err, "Failed to list Pods to determine fallback state", "workloadClass", wc.Name, "namespace", incomingPod.Namespace)
		return false
	}
	return counts.fallback > 0
}

// countExistingWorkloadClassPods returns how many active Pods selected by the WorkloadClass are
// (or are targeted to be) on Spot, and the total number of active selected Pods.
func (d *PodPlacementDefaulter) countExistingWorkloadClassPods(ctx context.Context, incomingPod *corev1.Pod, wc *workloadsv1alpha1.WorkloadClass) (spotCount, totalCount int) {
	counts, err := d.countWorkloadClassPods(ctx, incomingPod, wc, nil)
	if err != nil {
		podlog.Error(err, "Failed to list Pods to compute Spot ratio", "workloadClass", wc.Name, "namespace", incomingPod.Namespace)
		return 0, 0
	}
	return counts.effectiveSpot, counts.total
}

// countWorkloadClassPods classifies the active Pods selected by the WorkloadClass (excluding the incoming Pod)
// in a single pass, caching node lookups so each distinct node is fetched at most once. Pods scheduled on
// nodes matching spotPolicy.Spec.FallbackReservation are running on prepaid reserved capacity and are not
// counted as On-Demand fallback.
func (d *PodPlacementDefaulter) countWorkloadClassPods(ctx context.Context, incomingPod *corev1.Pod, wc *workloadsv1alpha1.WorkloadClass, spotPolicy *workloadsv1alpha1.GKESpotPlacementPolicy) (existingPodCounts, error) {
	pods, err := d.listWorkloadClassPods(ctx, incomingPod, wc)
	if err != nil {
		return existingPodCounts{}, err
	}

	var fallbackRes *workloadsv1alpha1.FallbackReservationPolicy
	if spotPolicy != nil {
		fallbackRes = spotPolicy.Spec.FallbackReservation
	}

	nodes := make(map[string]podNodeClass)
	lookupNode := func(nodeName string) podNodeClass {
		if n, ok := nodes[nodeName]; ok {
			return n
		}
		info := d.classifyNode(ctx, nodeName, fallbackRes)
		nodes[nodeName] = info
		return info
	}

	var counts existingPodCounts
	for _, existing := range pods {
		counts.total++
		targeted := utils.IsPodTargetedForSpot(existing)
		if existing.Spec.NodeName == "" {
			if targeted {
				counts.effectiveSpot++
			}
			continue
		}
		info := lookupNode(existing.Spec.NodeName)
		switch {
		case info.known && info.isSpot:
			counts.effectiveSpot++
		case info.known && info.isReserved:
			// Prepaid reservation node: not Spot, and not On-Demand fallback.
		case info.known && !info.isSpot:
			if targeted {
				counts.fallback++
			}
		case targeted:
			counts.effectiveSpot++
		}
	}
	return counts, nil
}

// listWorkloadClassPods lists the active (non-terminating, non-terminal) Pods governed by the WorkloadClass (see
// utils.GovernedPods), excluding the incoming Pod itself. Each Pod is only counted for its best-matching
// WorkloadClass.
func (d *PodPlacementDefaulter) listWorkloadClassPods(ctx context.Context, incomingPod *corev1.Pod, wc *workloadsv1alpha1.WorkloadClass) ([]*corev1.Pod, error) {
	governed, err := utils.GovernedPods(ctx, d.Client, wc)
	if err != nil {
		return nil, err
	}

	var pods []*corev1.Pod
	for i := range governed {
		existing := &governed[i]
		if !utils.IsPodActive(existing) {
			continue
		}
		if incomingPod.Name != "" && existing.Name == incomingPod.Name {
			continue
		}
		pods = append(pods, existing)
	}
	return pods, nil
}

type podNodeClass struct {
	isSpot     bool
	isReserved bool
	known      bool
}

func (d *PodPlacementDefaulter) classifyNode(ctx context.Context, nodeName string, res *workloadsv1alpha1.FallbackReservationPolicy) podNodeClass {
	if nodeName == "" {
		return podNodeClass{}
	}
	node := &corev1.Node{}
	if err := d.Client.Get(ctx, types.NamespacedName{Name: nodeName}, node); err != nil {
		return podNodeClass{}
	}
	return podNodeClass{
		isSpot:     utils.IsSpotNode(node),
		isReserved: utils.IsMatchingReservationNode(node, res),
		known:      true,
	}
}
