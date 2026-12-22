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

package webhook

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	api "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

// admitAuthorizedEviction runs only for a caller who matches a subject allowed
// outside the window. A shared budget can be open for a different subject.
func (v *DisruptionWebhook) admitAuthorizedEviction(ctx context.Context, req admission.Request, pod *corev1.Pod, wc *api.WorkloadClass, subject api.Subject) admission.Response {
	allowed := admission.Allowed(fmt.Sprintf("Disruption allowed for authorized user: %s", subject))
	if !utils.LeaseEligible(wc, subject) {
		return allowed
	}

	dryRun := req.DryRun != nil && *req.DryRun
	pdb, err := matchingLeaseBudget(ctx, v.Client, pod)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	// Never admit based on a cached absence or superseded grant. Even a dry
	// run must not pass through a budget opened for a different subject.
	// Real requests for closed budgets only send hints, checked by the leader.
	if v.liveReader != nil && (dryRun || pdb == nil || !closedBudget(pdb) || pdb.Annotations[utils.BypassOwnerAnnotation] != "") {
		pdb, err = matchingLeaseBudget(ctx, v.liveReader, pod)
		if err != nil {
			return admission.Errored(http.StatusInternalServerError, err)
		}
	}
	if pdb == nil {
		// No managed budget: the API server still enforces any user PDB.
		return allowed
	}
	owner := metav1.GetControllerOfNoCopy(pdb)
	if !pdb.DeletionTimestamp.IsZero() || owner.Name != wc.Name || owner.UID != wc.UID {
		return retryEviction("managed budget is changing ownership; retry eviction")
	}
	if lease, active := utils.ActivePDBLease(pdb, time.Now()); active {
		// The same caller may match several subjects. Check the actual holder,
		// not just the first matching subject in the WorkloadClass.
		matches, err := matchesIdentity(req.UserInfo, lease.Owner)
		if err == nil && matches && utils.LeaseEligible(wc, lease.Owner) {
			return allowed
		}
		name := lease.Owner.Name
		if lease.Owner.Namespace != "" {
			name = lease.Owner.Namespace + "/" + name
		}
		return admission.Denied(fmt.Sprintf("Bypass lease for %s is held by %s %s until %s", pdb.Name, lease.Owner.Kind, name, lease.Expiration.UTC().Format(time.RFC3339Nano)))
	}
	if dryRun {
		// Preserve native PDB dry-run behavior for the normal closed spec.
		// An expired or malformed lease can leave the PDB open until repair.
		if closedBudget(pdb) {
			return allowed
		}
		return retryEviction("managed budget is open without an active bypass lease; retry eviction")
	}
	v.RequestLease(pod, pdb, subject)
	return retryEviction("requested a bypass lease; retry eviction after the controller grants it")
}

func closedBudget(pdb *policyv1.PodDisruptionBudget) bool {
	return pdb.Spec.MinAvailable != nil && *pdb.Spec.MinAvailable == intstr.FromInt32(math.MaxInt32) && pdb.Spec.MaxUnavailable == nil
}

func retryEviction(message string) admission.Response {
	resp := admission.Response{}
	resp.Result = &apierrors.NewTooManyRequests(message, 0).ErrStatus
	return resp
}

// matchingLeaseBudget returns a budget only if a single PDB selects this Pod
// and the WorkloadClass controller manages it. Never request a lease during
// overlapping coverage (for example, a partition split or a new user PDB).
func matchingLeaseBudget(ctx context.Context, reader client.Reader, pod *corev1.Pod) (*policyv1.PodDisruptionBudget, error) {
	var budgets policyv1.PodDisruptionBudgetList
	if err := reader.List(ctx, &budgets, client.InNamespace(pod.Namespace)); err != nil {
		return nil, fmt.Errorf("failed to list PodDisruptionBudgets: %w", err)
	}
	var matched *policyv1.PodDisruptionBudget
	for i := range budgets.Items {
		pdb := &budgets.Items[i]
		selector, err := metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
		if err != nil {
			return nil, fmt.Errorf("invalid selector for PodDisruptionBudget %s: %w", pdb.Name, err)
		}
		if !selector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		if matched != nil {
			return nil, fmt.Errorf("multiple PodDisruptionBudgets select Pod %s/%s", pod.Namespace, pod.Name)
		}
		matched = pdb
	}
	if !utils.IsManagedPDB(matched) {
		return nil, nil
	}
	return matched, nil
}
