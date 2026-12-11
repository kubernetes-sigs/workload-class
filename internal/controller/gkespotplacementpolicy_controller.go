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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

// GKESpotPlacementPolicyReconciler reconciles a GKESpotPlacementPolicy object
type GKESpotPlacementPolicyReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for conflict-retry reads (e.g. mgr.GetAPIReader()).
	APIReader client.Reader
	Scheme    *runtime.Scheme
}

// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=gkespotplacementpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=gkespotplacementpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=gkespotplacementpolicies/finalizers,verbs=update

func (r *GKESpotPlacementPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	spotPolicy := &workloadsv1alpha1.GKESpotPlacementPolicy{}
	if err := r.Get(ctx, req.NamespacedName, spotPolicy); err != nil {
		if apierrors.IsNotFound(err) {
			// Get workloadClasses that reference this specific SpotPlacementPolicy and update their status
			if updateErr := r.updateReferencingWorkloadClasses(ctx, req.Name, statusOptions{
				Status:  metav1.ConditionFalse,
				Reason:  workloadsv1alpha1.ReasonPluginResolutionFailed,
				Message: fmt.Sprintf("GKESpotPlacementPolicy '%s' not found", req.Name),
			}); updateErr != nil {
				return ctrl.Result{}, updateErr
			}
			return ctrl.Result{}, nil
		}
		log.Error(err, "Failed to get GKESpotPlacementPolicy", "GKESpotPlacementPolicy", req.Name)
		return ctrl.Result{}, err
	}

	// Validate GKESpotPlacementPolicy against Guardrails
	validationCond, err := r.validateAgainstGuardrails(ctx, spotPolicy)
	if err != nil {
		log.Error(err, "Failed to validate GKESpotPlacementPolicy against guardrails", "GKESpotPlacementPolicy", spotPolicy.Name)
		return ctrl.Result{}, err
	}

	staleGeneration := false
	if err := utils.RetryOnConflictWithReader(r.Client, r.APIReader, func(rc client.Client) error {
		latest := &workloadsv1alpha1.GKESpotPlacementPolicy{}
		if getErr := rc.Get(ctx, req.NamespacedName, latest); getErr != nil {
			return client.IgnoreNotFound(getErr)
		}
		if latest.Generation != spotPolicy.Generation {
			staleGeneration = true
			return nil
		}
		if !meta.SetStatusCondition(&latest.Status.Conditions, validationCond) {
			return nil
		}
		return rc.Status().Update(ctx, latest)
	}); err != nil {
		return ctrl.Result{}, err
	}
	if staleGeneration {
		log.V(1).Info("GKESpotPlacementPolicy spec generation changed concurrently, skipping stale status update", "generation", spotPolicy.Generation)
		return ctrl.Result{}, nil
	}

	wcStatusOpts := statusOptions{
		Status:  metav1.ConditionTrue,
		Reason:  workloadsv1alpha1.ReasonProfileResolved,
		Message: fmt.Sprintf("GKESpotPlacementPolicy '%s' attached", spotPolicy.Name),
	}
	if validationCond.Status != metav1.ConditionTrue {
		wcStatusOpts = statusOptions{
			Status:  metav1.ConditionFalse,
			Reason:  workloadsv1alpha1.ReasonPluginResolutionFailed,
			Message: fmt.Sprintf("GKESpotPlacementPolicy '%s' is invalid: %s", spotPolicy.Name, validationCond.Message),
		}
	}

	if err := r.updateReferencingWorkloadClasses(ctx, spotPolicy.Name, wcStatusOpts); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *GKESpotPlacementPolicyReconciler) validateAgainstGuardrails(ctx context.Context, spotPolicy *workloadsv1alpha1.GKESpotPlacementPolicy) (metav1.Condition, error) {
	guardrails := &workloadsv1alpha1.WorkloadClassGuardrailList{}
	if err := r.List(ctx, guardrails); err != nil {
		return metav1.Condition{}, err
	}

	if spotPolicy.Spec.CustomComputeClass != "" && len(spotPolicy.Spec.FallbackAllowedMachineFamilies) > 0 {
		// Surface incompatible legacy policies persisted before the CEL rule took effect.
		guardrailViolations := validateSpotPolicyAgainstGuardrails(spotPolicy, guardrails.Items)
		violations := make([]string, 0, 1+len(guardrailViolations))
		violations = append(violations, "fallbackAllowedMachineFamilies cannot be used with customComputeClass")
		violations = append(violations, guardrailViolations...)
		return policyCondition(spotPolicy.Generation, violations), nil
	}

	if len(guardrails.Items) == 0 {
		return metav1.Condition{
			Type:               workloadsv1alpha1.ConditionTypeValidated,
			Status:             metav1.ConditionTrue,
			Reason:             workloadsv1alpha1.ReasonNoGuardrails,
			Message:            "No Guardrails found to validate against",
			ObservedGeneration: spotPolicy.Generation,
			LastTransitionTime: metav1.Now(),
		}, nil
	}

	violations := validateSpotPolicyAgainstGuardrails(spotPolicy, guardrails.Items)
	return policyCondition(spotPolicy.Generation, violations), nil
}

// policyCondition builds the Validated condition of a GKESpotPlacementPolicy from its guardrail violations.
func policyCondition(generation int64, violations []string) metav1.Condition {
	cond := condition(violations)
	cond.ObservedGeneration = generation
	return cond
}

type statusOptions struct {
	// Status that will be set in the WorkloadClass.Status
	Status metav1.ConditionStatus

	// Reason that will be set in the WorkloadClass.Status
	Reason string

	// Message that will be set in the WorkloadClass.Status
	Message string
}

func (r *GKESpotPlacementPolicyReconciler) updateReferencingWorkloadClasses(ctx context.Context, policyName string, options statusOptions) error {
	workloadClasses := &workloadsv1alpha1.WorkloadClassList{}
	if err := r.List(ctx, workloadClasses); err != nil {
		return err
	}

	var errs []error
	for i := range workloadClasses.Items {
		wc := &workloadClasses.Items[i]
		ref := wc.Spec.InfrastructureProfileRef
		if !utils.ReferencesGKESpotPlacementPolicy(ref) || ref.Name != policyName {
			continue
		}
		if err := r.updateWorkloadClassStatus(ctx, wc, options); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *GKESpotPlacementPolicyReconciler) updateWorkloadClassStatus(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, options statusOptions) error {
	key := client.ObjectKeyFromObject(wc)
	policyName := ""
	if wc.Spec.InfrastructureProfileRef != nil {
		policyName = wc.Spec.InfrastructureProfileRef.Name
	}
	return utils.RetryOnConflictWithReader(r.Client, r.APIReader, func(rc client.Client) error {
		latest := &workloadsv1alpha1.WorkloadClass{}
		if err := rc.Get(ctx, key, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		if policyName != "" && (!utils.ReferencesGKESpotPlacementPolicy(latest.Spec.InfrastructureProfileRef) || latest.Spec.InfrastructureProfileRef.Name != policyName) {
			return nil
		}
		cond := metav1.Condition{
			Type:               workloadsv1alpha1.ConditionTypePlacementPluginAttached,
			Status:             options.Status,
			Reason:             options.Reason,
			Message:            options.Message,
			ObservedGeneration: latest.Generation,
			LastTransitionTime: metav1.Now(),
		}
		if meta.SetStatusCondition(&latest.Status.Conditions, cond) {
			return rc.Status().Update(ctx, latest)
		}
		return nil
	})
}

// SetupWithManager sets up the controller with the Manager.
func (r *GKESpotPlacementPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&workloadsv1alpha1.GKESpotPlacementPolicy{}).
		Watches(
			&workloadsv1alpha1.WorkloadClass{},
			handler.EnqueueRequestsFromMapFunc(r.enqueueIfReferencesSpotPolicy),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Watches(
			&workloadsv1alpha1.WorkloadClassGuardrail{},
			handler.EnqueueRequestsFromMapFunc(r.findSpotPoliciesToReconcile),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Named("gkespotplacementpolicy").
		Complete(r)
}

func (r *GKESpotPlacementPolicyReconciler) enqueueIfReferencesSpotPolicy(ctx context.Context, obj client.Object) []reconcile.Request {
	wc, ok := obj.(*workloadsv1alpha1.WorkloadClass)
	if !ok {
		return nil
	}

	infraProfileRef := wc.Spec.InfrastructureProfileRef
	if !utils.ReferencesGKESpotPlacementPolicy(infraProfileRef) {
		return nil
	}

	return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: infraProfileRef.Name}}}
}

func (r *GKESpotPlacementPolicyReconciler) findSpotPoliciesToReconcile(ctx context.Context, _ client.Object) []reconcile.Request {
	policies := &workloadsv1alpha1.GKESpotPlacementPolicyList{}
	if err := r.List(ctx, policies); err != nil {
		return nil
	}

	requests := make([]reconcile.Request, len(policies.Items))
	for i, item := range policies.Items {
		requests[i] = reconcile.Request{
			NamespacedName: client.ObjectKey{
				Name: item.GetName(),
			},
		}
	}
	return requests
}
