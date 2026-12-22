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
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/workload-class/internal/utils"
)

const (
	emptySince = "workloads.x-k8s.io/empty-since"
	// Avoid deleting and re-creating PDBs across a brief scale-to-zero.
	emptyGrace = 5 * time.Minute
)

// Assign survivors before considering transfers. On a split the unchanged
// partition keeps its name; on a merge it may be the suffixed one.
func (p *budgetPlan) assign() map[budgetKey]*policyv1.PodDisruptionBudget {
	assigned := map[budgetKey]*policyv1.PodDisruptionBudget{}
	for id, group := range p.existing {
		slices.SortFunc(group, func(a, b *policyv1.PodDisruptionBudget) int { return strings.Compare(a.Name, b.Name) })
		unclaimed := group[:0]
		for _, b := range group {
			key := budgetKey{id, metav1.GetControllerOfNoCopy(b).UID}
			if _, wanted := p.desired[key]; wanted && assigned[key] == nil {
				assigned[key] = b
				continue
			}
			unclaimed = append(unclaimed, b)
		}
		p.existing[id] = unclaimed
	}
	return assigned
}

func (r *WorkloadClassReconciler) applyBudgets(ctx context.Context, p *budgetPlan) (time.Duration, error) {
	assigned := p.assign()
	p.partitions = make(map[workloadID]int)
	for key, t := range p.desired {
		if t.create || assigned[key] != nil {
			p.partitions[key.workloadID]++
		}
	}
	keys := slices.SortedFunc(maps.Keys(p.desired), func(a, b budgetKey) int {
		return strings.Compare(p.desired[a].wc.Name, p.desired[b].wc.Name)
	})
	// Add new partitions before retiring coverage. Updates of two selectors
	// can't be atomic; an overlap temporarily blocks eviction rather than
	// leaving a Pod without protection.
	for _, key := range keys {
		if assigned[key] != nil {
			continue
		}
		t := p.desired[key]
		if !t.create {
			continue
		}
		group := p.existing[key.workloadID]
		var previous *policyv1.PodDisruptionBudget
		if len(group) > 0 {
			previous = group[0]
			p.existing[key.workloadID] = group[1:]
		}
		if err := r.syncPartition(ctx, p, key, t, previous); err != nil {
			return 0, err
		}
	}
	for key, b := range assigned {
		if err := r.syncPartition(ctx, p, key, p.desired[key], b); err != nil {
			return 0, err
		}
	}
	var delay time.Duration
	for id, stale := range p.existing {
		for _, b := range stale {
			wait, err := r.retireBudget(ctx, p, id, b)
			if err != nil {
				return 0, err
			}
			delay = minPositiveDuration(delay, wait)
		}
	}
	return delay, nil
}

// Confirm object identity immediately before removing protection, not just
// when the cached plan was built. A status update can also change the version.
func (r *WorkloadClassReconciler) retireBudget(ctx context.Context, p *budgetPlan, id workloadID, b *policyv1.PodDisruptionBudget) (time.Duration, error) {
	current := &policyv1.PodDisruptionBudget{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(b), current); err != nil {
		return 0, client.IgnoreNotFound(err)
	}
	if current.UID != b.UID || current.ResourceVersion != b.ResourceVersion || !utils.IsManagedPDB(current) || !current.DeletionTimestamp.IsZero() {
		return time.Second, nil
	}
	// A grace period must never cause a retained budget to cover a
	// different workload that starts using the same labels.
	if !p.active[id] && !selectsForeignPod(current.Spec.Selector, id, p.members) {
		live, err := r.workloadExists(ctx, b.Namespace, id)
		if err != nil {
			return 0, err
		}
		if live {
			wait, err := r.waitForReplicas(ctx, current)
			if err != nil || wait > 0 {
				return wait, err
			}
		}
	}
	err := r.Delete(ctx, current, client.Preconditions{UID: &current.UID, ResourceVersion: &current.ResourceVersion})
	return 0, client.IgnoreNotFound(err)
}

func (r *WorkloadClassReconciler) workloadExists(ctx context.Context, ns string, id workloadID) (bool, error) {
	var owner client.Object
	switch id.kind {
	case "Deployment":
		owner = &appsv1.Deployment{}
	case "ReplicaSet":
		owner = &appsv1.ReplicaSet{}
	case "DaemonSet":
		owner = &appsv1.DaemonSet{}
	case "StatefulSet":
		owner = &appsv1.StatefulSet{}
	case "Job":
		owner = &batchv1.Job{}
	default:
		// Optional group controllers aren't required to be installed. Give
		// their members the same bounded grace without watching extra CRDs.
		return true, nil
	}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: ns, Name: id.name}, owner); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("checking workload %s/%s: %w", ns, id.name, err)
	}
	return owner.GetUID() == id.uid && owner.GetDeletionTimestamp().IsZero(), nil
}

// Persist the first observation so restart and repeated resync don't renew it.
func (r *WorkloadClassReconciler) waitForReplicas(ctx context.Context, b *policyv1.PodDisruptionBudget) (time.Duration, error) {
	now := r.now()
	first, err := time.Parse(time.RFC3339Nano, b.Annotations[emptySince])
	if err != nil || first.After(now) {
		// An empty workload can outlive its lease. Do not leave the next
		// replica an open budget during the scale-to-zero grace period.
		if b.Annotations[utils.BypassOwnerAnnotation] != "" || b.Annotations[utils.BypassExpirationAnnotation] != "" {
			utils.ClearPDBLease(b)
			minimum := intstr.FromInt32(math.MaxInt32)
			b.Spec.MinAvailable = &minimum
			b.Spec.MaxUnavailable = nil
		}
		metav1.SetMetaDataAnnotation(&b.ObjectMeta, emptySince, now.Format(time.RFC3339Nano))
		return emptyGrace, r.Update(ctx, b)
	}
	if remaining := first.Add(emptyGrace).Sub(now); remaining > 0 {
		return remaining, nil
	}
	// A returning Pod may not have reached our informer at the deadline.
	sel, err := metav1.LabelSelectorAsSelector(b.Spec.Selector)
	if err != nil {
		return 0, err
	}
	var pods corev1.PodList
	if err := r.APIReader.List(ctx, &pods, client.InNamespace(b.Namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return 0, err
	}
	for i := range pods.Items {
		if pods.Items[i].DeletionTimestamp.IsZero() && !isPodTerminal(&pods.Items[i]) {
			return time.Second, nil
		}
	}
	return 0, nil
}
