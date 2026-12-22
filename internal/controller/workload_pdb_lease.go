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
	"crypto/sha256"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

const (
	// LeaseReporter identifies the eviction webhook on every manager replica.
	LeaseReporter = "workloads.x-k8s.io/eviction"
	// LeaseRequestReason identifies best-effort hints, not grants.
	LeaseRequestReason = "PDBLeaseRequested"
	requestLifetime    = 30 * time.Second
	requestBatch       = 5 * time.Second
)

// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch;list;watch

// LeaseEventFilter keeps unrelated cluster Events out of the manager cache.
func LeaseEventFilter() fields.Selector {
	return fields.SelectorFromSet(fields.Set{"reason": LeaseRequestReason, "reportingController": LeaseReporter})
}

// Client-go aggregates Events by action and object references, ignoring the
// note. Separate subjects and let a retry create a fresh hint after a lost
// Event. The action is only a lookup key; it does not authenticate a caller.
func leaseRequestAction(subject api.Subject, now time.Time) string {
	id := sha256.Sum256([]byte(subject.Kind + "/" + subject.Namespace + "/" + subject.Name))
	return fmt.Sprintf("RequestLease-%x-%d", id[:16], now.Unix()/int64(requestBatch/time.Second))
}

// LeaseRequester records a Pod Event without synchronously writing to the API
// server during admission. Related binds the hint to this closed PDB revision.
func LeaseRequester(rec events.EventRecorder) func(*corev1.Pod, *policyv1.PodDisruptionBudget, api.Subject) {
	return func(pod *corev1.Pod, b *policyv1.PodDisruptionBudget, owner api.Subject) {
		rec.Eventf(pod, b, corev1.EventTypeNormal, LeaseRequestReason, leaseRequestAction(owner, time.Now()), "Requested a temporary eviction lease for PDB %s", b.Name)
	}
}

func (r *WorkloadClassReconciler) leasesEnabled(ns string) bool {
	return r.LeaseManagerNamespace != "" && ns != metav1.NamespaceSystem && ns != r.LeaseManagerNamespace
}

type leaseHints map[types.UID][]*eventsv1.Event

func (r *WorkloadClassReconciler) readLeaseHints(ctx context.Context, ns string) (leaseHints, error) {
	if !r.leasesEnabled(ns) {
		return nil, nil
	}
	var list eventsv1.EventList
	if err := r.List(ctx, &list, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	hints := make(leaseHints)
	now := r.now()
	for i := range list.Items {
		e := &list.Items[i]
		if e.Reason != LeaseRequestReason || e.ReportingController != LeaseReporter || e.Related == nil || e.Related.Kind != "PodDisruptionBudget" || e.Related.Namespace != ns || e.Regarding.Kind != "Pod" || e.Regarding.Namespace != ns {
			continue
		}
		if age := now.Sub(e.EventTime.Time); age < -requestBatch || age >= requestLifetime {
			continue
		}
		hints[e.Related.UID] = append(hints[e.Related.UID], e)
	}
	for _, group := range hints {
		slices.SortFunc(group, func(a, b *eventsv1.Event) int {
			if cmp := a.EventTime.Compare(b.EventTime.Time); cmp != 0 {
				return cmp
			}
			return strings.Compare(a.Name, b.Name)
		})
	}
	return hints, nil
}

// Pod grace is measured across the logical workload, not just the Pod that
// triggered the eviction. An all-zero workload still needs a retry interval.
func leaseDuration(seconds int64) time.Duration {
	if seconds <= 0 {
		seconds = corev1.DefaultTerminationGracePeriodSeconds
	}
	return time.Duration(min(seconds, int64((1<<63-1)/time.Second))) * time.Second
}

func (r *WorkloadClassReconciler) reconcileLease(ctx context.Context, p *budgetPlan, key budgetKey, t budgetTarget, previous, b *policyv1.PodDisruptionBudget) error {
	// The ordinary sync already restored the policy for the current readiness.
	// Never carry privileges across a handover or a change in selector scope.
	utils.ClearPDBLease(b)
	if !r.leasesEnabled(b.Namespace) || !t.create || !metav1.IsControlledBy(previous, t.wc) || !equality.Semantic.DeepEqual(previous.Spec.Selector, b.Spec.Selector) {
		return nil
	}
	now := r.now()
	lease, active := utils.ActivePDBLease(previous, now)
	if active {
		if !utils.LeaseEligible(t.wc, lease.Owner) {
			return nil
		}
	} else {
		owner, ok, err := r.requestedOwner(ctx, p, key, t, previous)
		if err != nil || !ok {
			return err
		}
		lease = utils.PDBLease{Owner: owner, Expiration: r.now().Add(leaseDuration(p.grace[key.workloadID]))}
	}
	if p.leaseDeadline.IsZero() || lease.Expiration.Before(p.leaseDeadline) {
		p.leaseDeadline = lease.Expiration
	}
	return utils.SetPDBLease(b, lease.Owner, lease.Expiration)
}

func (r *WorkloadClassReconciler) requestedOwner(ctx context.Context, p *budgetPlan, key budgetKey, t budgetTarget, b *policyv1.PodDisruptionBudget) (api.Subject, bool, error) {
	for _, e := range p.hints[b.UID] {
		// Even if a past Event is replayed, the grant, release and handover each
		// change the resourceVersion. The Update below has the same precondition.
		if e.Related.Name != b.Name || e.Related.ResourceVersion == "" || e.Related.ResourceVersion != b.ResourceVersion || e.Regarding.UID == "" || p.governed[e.Regarding.UID] != key {
			continue
		}
		for _, subject := range t.wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow {
			if !utils.LeaseEligible(t.wc, subject) || !matchesRequest(subject, e) {
				continue
			}
			ok, err := r.confirmRequest(ctx, e, t.wc, b)
			if err != nil || ok {
				return subject, ok, err
			}
		}
	}
	return api.Subject{}, false, nil
}

func matchesRequest(subject api.Subject, e *eventsv1.Event) bool {
	// The recorder can assign the timestamp just after a bucket boundary.
	return e.Action == leaseRequestAction(subject, e.EventTime.Time) || e.Action == leaseRequestAction(subject, e.EventTime.Add(-requestBatch))
}

// Only the elected writer reaches this point. Reject stale cache snapshots
// and replan on any conflicting write. Events alone never authorize eviction.
func (r *WorkloadClassReconciler) confirmRequest(ctx context.Context, e *eventsv1.Event, wc *api.WorkloadClass, b *policyv1.PodDisruptionBudget) (bool, error) {
	live := &policyv1.PodDisruptionBudget{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(b), live); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if live.UID != b.UID || live.ResourceVersion != b.ResourceVersion || !utils.IsManagedPDB(live) || !live.DeletionTimestamp.IsZero() || live.Spec.MinAvailable == nil || live.Spec.MinAvailable.IntValue() <= 0 {
		return false, nil
	}
	current := &api.WorkloadClass{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(wc), current); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if current.UID != wc.UID || current.ResourceVersion != wc.ResourceVersion {
		return false, nil
	}
	pod := &corev1.Pod{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: wc.Namespace, Name: e.Regarding.Name}, pod); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return r.now().Sub(e.EventTime.Time) < requestLifetime && pod.UID == e.Regarding.UID && pod.ResourceVersion == e.Regarding.ResourceVersion && pod.DeletionTimestamp.IsZero() && !isPodTerminal(pod), nil
}

// A single new or edited class can block namespace planning while its
// validation catches up. Existing grants still have an independent deadline.
func (r *WorkloadClassReconciler) expireWhilePending(ctx context.Context, classes []api.WorkloadClass, budgets []policyv1.PodDisruptionBudget) (ctrl.Result, error) {
	owners := make(map[types.UID]*api.WorkloadClass, len(classes))
	for i := range classes {
		owners[classes[i].UID] = &classes[i]
	}
	var next time.Time
	for i := range budgets {
		b := &budgets[i]
		if !utils.IsManagedPDB(b) || !b.DeletionTimestamp.IsZero() || (b.Annotations[utils.BypassOwnerAnnotation] == "" && b.Annotations[utils.BypassExpirationAnnotation] == "") {
			continue
		}
		wc := owners[metav1.GetControllerOfNoCopy(b).UID]
		lease, active := utils.ActivePDBLease(b, r.now())
		if active && r.leasesEnabled(b.Namespace) && utils.LeaseEligible(wc, lease.Owner) {
			if next.IsZero() || lease.Expiration.Before(next) {
				next = lease.Expiration
			}
			continue
		}
		utils.ClearPDBLease(b)
		// When the owner's status is stale, don't reopen using the old policy.
		minimum := intstr.FromInt32(math.MaxInt32)
		b.Spec.MinAvailable = &minimum
		b.Spec.MaxUnavailable = nil
		if wc != nil {
			c := meta.FindStatusCondition(wc.Status.Conditions, api.ConditionTypeValidated)
			if c != nil && c.ObservedGeneration == wc.Generation {
				if err := utils.SyncPDBWithWorkloadClass(wc, b, b.Spec.Selector, types.UID(b.Labels[utils.WorkloadUIDLabel])); err != nil {
					return ctrl.Result{}, err
				}
			}
		}
		if err := r.Update(ctx, b); err != nil {
			return ctrl.Result{}, err
		}
	}
	if next.IsZero() {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: max(time.Nanosecond, next.Sub(r.now()))}, nil
}
