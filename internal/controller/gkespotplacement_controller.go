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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

// GKESpotPlacementReconciler is the runtime half of the gke-spot-placement plugin. It is keyed on
// WorkloadClass and owns the GKE-specific Spot placement behavior that happens after a WorkloadClass has been
// validated and (if it references one) its GKESpotPlacementPolicy has attached:
//
//   - Spot capacity detection (kube-system/cluster-autoscaler-status, Spot node readiness).
//   - Tracking the InFallback condition on WorkloadClass status.
//   - Active reversion: evicting Pods from On-Demand fallback nodes once Spot capacity returns.
//
// The central WorkloadClassReconciler stays provider-agnostic (guardrail validation, PlacementPluginAttached
// bookkeeping, maintenance readiness, PDB management). The GKESpotPlacementPolicyReconciler validates policies
// and attaches them to WorkloadClasses. This reconciler handles the WorkloadClasses whose Spot placement the
// plugin is responsible for: those with a CapacityStrategy that reference a GKESpotPlacementPolicy or have no
// InfrastructureProfileRef at all (matching the Pod placement webhook).
type GKESpotPlacementReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder
}

// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=workloadclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=workloadclasses/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=gkespotplacementpolicies;workloadclassguardrails,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps;nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create

// Reconcile runs the GKE Spot placement runtime loop for a single WorkloadClass.
func (r *GKESpotPlacementReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	wc := &workloadsv1alpha1.WorkloadClass{}
	if err := r.Get(ctx, req.NamespacedName, wc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !utils.IsGKESpotManaged(wc) {
		// The predicate filters these out on events, but a WorkloadClass can be requeued from a watch mapping,
		// or have just left the plugin's scope via a spec change. Drop any status this plugin owns.
		return ctrl.Result{}, r.clearFallbackState(ctx, wc)
	}

	// Only act once the central controller has validated the WorkloadClass and, when a GKESpotPlacementPolicy
	// is referenced, once the policy controller has attached it. Until then the Pod placement webhook does not
	// mutate this WorkloadClass's Pods either, so any InFallback condition would be stale and is removed.
	//
	// The exception is PluginPending: the central controller resets PlacementPluginAttached to that state on
	// every generation bump until the policy controller reconciles the new generation. That is transient and
	// happens on any spec edit, so the condition (and with it a latched None fallback) is left untouched.
	if !isReady(wc) {
		if isPlacementPluginPending(wc) {
			log.V(1).Info("Placement plugin is pending; leaving GKE Spot placement state untouched")
			return ctrl.Result{}, nil
		}
		log.V(1).Info("WorkloadClass is not validated or its policy is not attached; clearing GKE Spot placement state")
		return ctrl.Result{}, r.clearFallbackState(ctx, wc)
	}

	var policy *workloadsv1alpha1.GKESpotPlacementPolicy
	if tracksFallback(wc) {
		var err error
		policy, err = r.attachedPolicy(ctx, wc)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	// Track whether Spot-targeted Pods have fallen back to On-Demand (InFallback condition).
	pods, err := r.reconcileFallbackState(ctx, wc, policy)
	if err != nil {
		log.Error(err, "Failed to reconcile Spot fallback state")
		return ctrl.Result{}, err
	}

	// Spot reversion: when Pods are running on On-Demand fallback, evict them once Spot capacity is back so
	// they are recreated on Spot. Gate eviction-based reversion on the Validated condition (the disruption policy
	// passed spec and guardrail validation), so that Active reversion never evicts Pods based on an invalid
	// disruption policy.
	if !meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated) {
		log.V(1).Info("Skipping Spot reversion evictions while the WorkloadClass is not Validated")
		return ctrl.Result{}, nil
	}
	requeue, err := r.reconcileSpotReversion(ctx, wc, policy, pods, time.Now().UTC())
	if err != nil {
		log.Error(err, "Failed to reconcile Spot reversion")
		return ctrl.Result{}, err
	}

	log.V(1).Info("Reconciled GKE Spot placement", "requeueAfter", requeue)
	return ctrl.Result{RequeueAfter: requeue}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *GKESpotPlacementReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&workloadsv1alpha1.WorkloadClass{}, builder.WithPredicates(gkeSpotManagedPredicate())).
		Watches(
			&workloadsv1alpha1.GKESpotPlacementPolicy{}, // Re-evaluate fallback/reversion when the referenced policy changes
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesForPolicy),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Watches(
			&workloadsv1alpha1.WorkloadClassGuardrail{}, // Re-evaluate maxFallbackDuration when guardrails change
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesForGuardrail),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Watches(
			&corev1.ConfigMap{}, // Re-check Spot capacity when kube-system/cluster-autoscaler-status changes
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesForClusterAutoscalerStatus),
			builder.WithPredicates(clusterAutoscalerStatusPredicate()),
		).
		Watches(
			&corev1.Node{}, // Re-check Spot capacity when a Spot node's schedulable+Ready state changes
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesForSpotNode),
			builder.WithPredicates(spotNodeReadinessPredicate()),
		).
		Watches(
			&corev1.Pod{}, // Re-evaluate InFallback when Pods are bound, terminate, or are deleted
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassForPod),
			builder.WithPredicates(podPlacementChangePredicate()),
		).
		Named("gkespotplacement").
		Complete(r)
}

// isReady reports whether the central controller has validated the WorkloadClass's placement configuration
// and, when it references a GKESpotPlacementPolicy, whether the policy controller has attached it. This is
// the same gate the Pod placement webhook applies before mutating Pods.
func isReady(wc *workloadsv1alpha1.WorkloadClass) bool {
	if !meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementValidated) {
		return false
	}
	return !utils.ReferencesGKESpotPlacementPolicy(wc.Spec.InfrastructureProfileRef) ||
		meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
}

// isPlacementPluginPending reports whether the WorkloadClass is waiting for its placement plugin to (re)attach,
// i.e. PlacementPluginAttached is False with reason PluginPending.
func isPlacementPluginPending(wc *workloadsv1alpha1.WorkloadClass) bool {
	cond := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
	return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == workloadsv1alpha1.ReasonPluginPending
}

// gkeSpotManagedPredicate passes WorkloadClass events for WorkloadClasses the gke-spot-placement plugin is
// responsible for. Updates also pass when a WorkloadClass stops being managed, so the reconciler can observe
// the transition (e.g. to clean up status it owns).
func gkeSpotManagedPredicate() predicate.Predicate {
	managed := func(obj client.Object) bool {
		wc, ok := obj.(*workloadsv1alpha1.WorkloadClass)
		return ok && utils.IsGKESpotManaged(wc)
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return managed(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return false },
		GenericFunc: func(e event.GenericEvent) bool { return managed(e.Object) },
		UpdateFunc:  func(e event.UpdateEvent) bool { return managed(e.ObjectOld) || managed(e.ObjectNew) },
	}
}

// tracksFallback reports whether the InFallback condition applies to the WorkloadClass: it targets Spot and
// allows falling back to On-Demand capacity.
func tracksFallback(wc *workloadsv1alpha1.WorkloadClass) bool {
	return utils.TargetsSpot(wc) && wc.Spec.CapacityStrategy.FallbackAction == workloadsv1alpha1.FallbackActionFallbackToOnDemand
}

// podPlacementChangePredicate passes Pod events that can change a workload's fallback state: Pods being bound
// to a node, starting to terminate, reaching a terminal phase, or being deleted.
func podPlacementChangePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pod, ok := e.Object.(*corev1.Pod)
			return ok && pod.Spec.NodeName != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, okOld := e.ObjectOld.(*corev1.Pod)
			newPod, okNew := e.ObjectNew.(*corev1.Pod)
			if !okOld || !okNew {
				return false
			}
			return oldPod.Spec.NodeName != newPod.Spec.NodeName ||
				utils.IsPodActive(oldPod) != utils.IsPodActive(newPod)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// findWorkloadClassForPod enqueues the Pod's best-matching WorkloadClass if the plugin tracks its fallback
// state. Namespaces without any WorkloadClass are skipped before the (more expensive) best-match lookup, so
// Pod churn in unrelated namespaces costs a single cached List.
func (r *GKESpotPlacementReconciler) findWorkloadClassForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}

	wcs := &workloadsv1alpha1.WorkloadClassList{}
	if err := r.List(ctx, wcs, client.InNamespace(pod.Namespace), client.Limit(1)); err != nil || len(wcs.Items) == 0 {
		return nil
	}

	wc, err := utils.BestMatchWorkloadClass(ctx, r.Client, pod)
	if err != nil {
		logf.FromContext(ctx).Error(err, "Failed to find WorkloadClass for Pod", "pod", client.ObjectKeyFromObject(pod))
		return nil
	}
	if wc == nil || !utils.IsGKESpotManaged(wc) || !tracksFallback(wc) {
		return nil
	}
	return []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(wc)}}
}

// findWorkloadClassesForPolicy enqueues all GKE-managed WorkloadClasses that reference the given
// GKESpotPlacementPolicy and track fallback (e.g. when reversion.action or minDurationOnFallback changes).
func (r *GKESpotPlacementReconciler) findWorkloadClassesForPolicy(ctx context.Context, obj client.Object) []reconcile.Request {
	policy, ok := obj.(*workloadsv1alpha1.GKESpotPlacementPolicy)
	if !ok || policy == nil {
		return nil
	}

	workloadClasses := &workloadsv1alpha1.WorkloadClassList{}
	if err := r.List(ctx, workloadClasses); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to list WorkloadClasses for GKESpotPlacementPolicy", "policy", policy.Name)
		return nil
	}

	var requests []reconcile.Request
	for i := range workloadClasses.Items {
		wc := &workloadClasses.Items[i]
		ref := wc.Spec.InfrastructureProfileRef
		if !utils.ReferencesGKESpotPlacementPolicy(ref) || ref.Name != policy.Name || !tracksFallback(wc) {
			continue
		}
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wc)})
	}
	return requests
}
