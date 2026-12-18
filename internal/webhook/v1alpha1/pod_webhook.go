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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

// podlog is for logging in this package.
var podlog = logf.Log.WithName("pod-resource")

// SetupPodWebhookWithManager registers the webhook for Pod in the manager.
//
// It also registers the informers that the webhook reads on every Pod admission, so that they start and sync with the
// manager rather than lazily on the first admission request, which would add latency to Pod creation.
func SetupPodWebhookWithManager(mgr ctrl.Manager) error {
	for _, obj := range []client.Object{
		&corev1.Namespace{},
		&corev1.Pod{},
		&corev1.Node{},
		&workloadsv1alpha1.WorkloadClass{},
		&workloadsv1alpha1.GKESpotPlacementPolicy{},
	} {
		if _, err := mgr.GetCache().GetInformer(context.Background(), obj, cache.BlockUntilSynced(false)); err != nil {
			return fmt.Errorf("failed to register informer for %T: %w", obj, err)
		}
	}
	return ctrl.NewWebhookManagedBy(mgr, &corev1.Pod{}).
		WithDefaulter(&PodPlacementDefaulter{
			Client:   mgr.GetClient(),
			Recorder: mgr.GetEventRecorder("pod-placement-webhook"),
			Counts:   NewPodCountsCache(defaultPodCountsTTL),
		}).
		WithDefaulterCustomPath("/mutate-pod-placement").
		Complete()
}

// +kubebuilder:webhook:path=/mutate-pod-placement,mutating=true,failurePolicy=ignore,sideEffects=None,groups="",resources=pods,verbs=create,versions=v1,name=mpod-v1.kb.io,admissionReviewVersions=v1,timeoutSeconds=5
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods;namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups="";events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=workloadclasses;gkespotplacementpolicies;workloadclassguardrails,verbs=get;list;watch

// PodPlacementDefaulter mutates Pods on creation based on their best-matching WorkloadClass placement policy.
type PodPlacementDefaulter struct {
	Client   client.Client
	Recorder events.EventRecorder
	// Counts caches the existing Pod counts of each WorkloadClass. If nil, Pods are counted on every admission.
	Counts *PodCountsCache
}

// Default implements webhook.CustomDefaulter so a webhook will be registered for the Kind Pod.
//
// The Pod's placement is derived from its best-matching WorkloadClass's CapacityStrategy:
//   - If the WorkloadClass references a GKESpotPlacementPolicy, the policy must be attached
//     (PlacementPluginAttached=True) and its GKE-specific refinements (custom compute class, fallback
//     machine families, reversion behavior) are applied on top of the CapacityStrategy.
//   - If the WorkloadClass has no InfrastructureProfileRef, the CapacityStrategy is applied with GKE
//     defaults (no compute class or machine family restrictions; reversion treated as Lazy).
//   - If the WorkloadClass references a different infrastructure profile kind, the Pod is left to that
//     profile's placement plugin and is not mutated.
//
// The webhook fails open: if the WorkloadClass or GKESpotPlacementPolicy cannot be resolved, or the
// WorkloadClass is not ready, the Pod is admitted unmodified. The webhook configuration also uses
// failurePolicy=ignore with a short timeout, so Pod creation keeps working when the webhook is down or slow;
// such Pods are admitted without placement and are not steered to Spot.
func (d *PodPlacementDefaulter) Default(ctx context.Context, pod *corev1.Pod) error {
	log := podlog.WithValues("pod", podName(pod), "namespace", pod.Namespace)

	bestWLC, err := utils.BestMatchWorkloadClass(ctx, d.Client, pod)
	if err != nil {
		log.Error(err, "Failed to get best-matching WorkloadClass for Pod; Pod will not be mutated")
		return nil
	}
	if bestWLC == nil {
		log.V(1).Info("No best-matching WorkloadClass found for Pod; Pod will not be mutated")
		return nil
	}
	log = log.WithValues("workloadClass", bestWLC.Name)

	if bestWLC.Spec.CapacityStrategy == nil {
		log.V(1).Info("WorkloadClass has no CapacityStrategy; Pod will not be mutated")
		return nil
	}

	ipr := bestWLC.Spec.InfrastructureProfileRef
	usesSpotPolicy := utils.ReferencesGKESpotPlacementPolicy(ipr)
	if ipr != nil && !usesSpotPolicy {
		log.V(1).Info("WorkloadClass references a different infrastructure profile; Pod will not be mutated", "kind", ipr.Kind, "group", ipr.Group)
		return nil
	}

	// Only mutate once the WorkloadClass controller has confirmed that the WorkloadClass placement configuration is
	// valid against guardrails (PlacementValidated) and, when a GKESpotPlacementPolicy is referenced, that it has
	// attached. Missing, False, Unknown, or stale-generation conditions are treated as not ready.
	placementCond := meta.FindStatusCondition(bestWLC.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementValidated)
	switch {
	case placementCond == nil:
		log.Info("WorkloadClass condition is not set; Pod will not be mutated", "condition", workloadsv1alpha1.ConditionTypePlacementValidated)
		return nil
	case placementCond.Status != metav1.ConditionTrue:
		log.Info("WorkloadClass condition is not True; Pod will not be mutated", "condition", placementCond.Type, "reason", placementCond.Reason, "message", placementCond.Message)
		return nil
	case bestWLC.Generation > 0 && placementCond.ObservedGeneration != bestWLC.Generation:
		log.Info("WorkloadClass condition is stale; Pod will not be mutated", "condition", placementCond.Type,
			"observedGeneration", placementCond.ObservedGeneration, "generation", bestWLC.Generation)
		return nil
	}
	if usesSpotPolicy {
		c := meta.FindStatusCondition(bestWLC.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
		switch {
		case c == nil:
			log.Info("WorkloadClass condition is not set; Pod will not be mutated", "condition", workloadsv1alpha1.ConditionTypePlacementPluginAttached)
			return nil
		case c.Status != metav1.ConditionTrue:
			log.Info("WorkloadClass condition is not True; Pod will not be mutated", "condition", workloadsv1alpha1.ConditionTypePlacementPluginAttached, "reason", c.Reason, "message", c.Message)
			return nil
		case bestWLC.Generation > 0 && c.ObservedGeneration != bestWLC.Generation:
			log.Info("WorkloadClass condition is stale; Pod will not be mutated", "condition", workloadsv1alpha1.ConditionTypePlacementPluginAttached,
				"observedGeneration", c.ObservedGeneration, "generation", bestWLC.Generation)
			return nil
		}
	}

	var spotPolicy *workloadsv1alpha1.GKESpotPlacementPolicy
	if usesSpotPolicy {
		spotPolicy, err = d.fetchSpotPlacementPolicy(ctx, ipr)
		if err != nil {
			log.Error(err, "Failed to get GKESpotPlacementPolicy; Pod will not be mutated", "gkeSpotPlacementPolicy", ipr.Name)
			return nil
		}
		log = log.WithValues("gkeSpotPlacementPolicy", spotPolicy.Name)
		// The WorkloadClass generation does not change when the policy is edited, so check that the policy itself has
		// been validated against guardrails for its current generation and is not being deleted. Otherwise an edit that
		// violates a guardrail would be applied to Pods admitted before the policy controller detaches it.
		if notReady := spotPolicyNotReadyReason(spotPolicy); notReady != "" {
			log.Info("GKESpotPlacementPolicy is not ready; Pod will not be mutated", "reason", notReady)
			return nil
		}
	}

	if err := d.mutatePodPlacement(ctx, pod, bestWLC, spotPolicy); err != nil {
		log.Error(err, "Failed to compute Pod placement; Pod will not be mutated")
		return nil
	}

	targetsSpot := utils.IsPodTargetedForSpot(pod)
	if d.Counts != nil && !isDryRun(ctx) {
		d.Counts.record(newPodCountsKey(bestWLC, spotPolicy), targetsSpot)
	}
	log.Info("Mutated Pod placement", "targetSpot", targetsSpot)
	return nil
}

func (d *PodPlacementDefaulter) fetchSpotPlacementPolicy(ctx context.Context, ipr *workloadsv1alpha1.InfrastructureProfileReference) (*workloadsv1alpha1.GKESpotPlacementPolicy, error) {
	spotPlacementPolicy := &workloadsv1alpha1.GKESpotPlacementPolicy{}
	if err := d.Client.Get(ctx, types.NamespacedName{Name: ipr.Name}, spotPlacementPolicy); err != nil {
		return nil, err
	}
	return spotPlacementPolicy, nil
}

// spotPolicyNotReadyReason returns why the GKESpotPlacementPolicy must not be applied to Pods, or "" if it is ready:
// it must not be being deleted, and its Validated condition must be True for its current generation.
func spotPolicyNotReadyReason(p *workloadsv1alpha1.GKESpotPlacementPolicy) string {
	if !p.DeletionTimestamp.IsZero() {
		return "policy is being deleted"
	}
	c := meta.FindStatusCondition(p.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
	switch {
	case c == nil:
		return "Validated condition is not set"
	case c.Status != metav1.ConditionTrue:
		return fmt.Sprintf("Validated condition is %s: %s", c.Status, c.Message)
	case p.Generation > 0 && c.ObservedGeneration != p.Generation:
		return fmt.Sprintf("Validated condition is stale (observedGeneration %d, generation %d)", c.ObservedGeneration, p.Generation)
	}
	return ""
}

// mutatePodPlacement applies Spot or On-Demand placement to the Pod based on the WorkloadClass
// CapacityStrategy and, if referenced, the GKESpotPlacementPolicy (spotPolicy may be nil):
//   - Type OnDemand: the Pod is pinned to On-Demand nodes.
//   - Reversion None + FallbackToOnDemand + workload already in fallback: the Pod stays on On-Demand.
//   - SpotRatio < 100%: the Pod is placed on Spot while the existing Spot count is below SpotRatio of the
//     workload's Pods (including this one); otherwise it is placed on On-Demand.
//   - Otherwise the Pod targets Spot, either strictly (Fail) or preferentially (FallbackToOnDemand). A
//     FallbackToOnDemand Pod is downgraded to Fail when the workload is in fallback and a guardrail
//     maxFallbackRatio would be exceeded (see fallbackBudgetExhausted).
func (d *PodPlacementDefaulter) mutatePodPlacement(ctx context.Context, pod *corev1.Pod, wlc *workloadsv1alpha1.WorkloadClass, spotPolicy *workloadsv1alpha1.GKESpotPlacementPolicy) error {
	cs := wlc.Spec.CapacityStrategy

	// wlc comes from the informer cache, so defaults are applied to locals rather than written back into it.
	csType := cs.Type
	if csType == "" {
		csType = workloadsv1alpha1.SpotPlacementTypeSpot
	}
	if csType == workloadsv1alpha1.SpotPlacementTypeOnDemand {
		mutateForOnDemand(pod)
		return nil
	}

	spotRatio, err := utils.SpotRatioPercent(cs.SpotRatio)
	if err != nil {
		return err
	}
	if spotRatio == 0 {
		mutateForOnDemand(pod)
		return nil
	}

	fallbackAction := cs.Action
	if fallbackAction == "" {
		fallbackAction = workloadsv1alpha1.FallbackActionFail
	}

	// Without a GKESpotPlacementPolicy there is no reversion configuration; treat it as Lazy so new Pods
	// target Spot again (no fallback stickiness). With a policy, an unset action defaults to None.
	reversionAction := workloadsv1alpha1.LazyReversionAction
	if spotPolicy != nil {
		reversionAction = spotPolicy.Spec.Reversion.Action
		if reversionAction == "" {
			reversionAction = workloadsv1alpha1.NoneReversionAction
		}
	}

	var (
		counts       existingPodCounts
		countsLoaded bool
		countsErr    error
	)
	getCounts := func() (existingPodCounts, error) {
		if !countsLoaded {
			counts, countsErr = d.loadCounts(ctx, pod, wlc, spotPolicy)
			countsLoaded = true
		}
		return counts, countsErr
	}

	// If reversion action is None and the workload has already fallen back to On-Demand,
	// keep new/recreated Pods on On-Demand permanently after fallback.
	if reversionAction == workloadsv1alpha1.NoneReversionAction &&
		fallbackAction == workloadsv1alpha1.FallbackActionFallbackToOnDemand {
		inFallback := meta.IsStatusConditionTrue(wlc.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback)
		if !inFallback {
			c, err := getCounts()
			if err != nil {
				// Fail open: admit the Pod unmodified rather than guess the fallback state.
				return fmt.Errorf("failed to list Pods to determine fallback state: %w", err)
			}
			inFallback = c.fallback > 0
		}
		if inFallback {
			mutateForOnDemand(pod)
			return nil
		}
	}

	if spotRatio < 100 {
		c, err := getCounts()
		if err != nil {
			// Fail open: zero-valued counts would always choose Spot, so admit the Pod unmodified instead.
			return fmt.Errorf("failed to list Pods to compute Spot ratio: %w", err)
		}
		if !utils.ShouldUseSpot(c.effectiveSpot, c.total, spotRatio) {
			mutateForOnDemand(pod)
			return nil
		}
	}

	// Guardrail maxFallbackRatio: once the workload is in fallback and the On-Demand budget is used up, new
	// Pods must wait for Spot rather than add to the fallback footprint.
	if fallbackAction == workloadsv1alpha1.FallbackActionFallbackToOnDemand && d.fallbackBudgetExhausted(ctx, pod, wlc, getCounts) {
		fallbackAction = workloadsv1alpha1.FallbackActionFail
	}

	mutateForSpot(pod, fallbackAction, spotPolicy)
	return nil
}

// loadCounts returns the existing Pod counts of the WorkloadClass, from d.Counts when it is set.
//
// Cached counts are shared by every Pod admitted for the WorkloadClass, so they are computed without excluding any
// incoming Pod. A Pod being created is not in the informer cache yet, so this counts the same Pods.
func (d *PodPlacementDefaulter) loadCounts(ctx context.Context, pod *corev1.Pod, wlc *workloadsv1alpha1.WorkloadClass, spotPolicy *workloadsv1alpha1.GKESpotPlacementPolicy) (existingPodCounts, error) {
	if d.Counts == nil {
		return d.countWorkloadClassPods(ctx, pod, wlc, spotPolicy)
	}
	return d.Counts.get(ctx, newPodCountsKey(wlc, spotPolicy), func(ctx context.Context) (existingPodCounts, error) {
		return d.countWorkloadClassPods(ctx, &corev1.Pod{}, wlc, spotPolicy)
	})
}

// isDryRun reports whether the admission request in ctx is a dry run, whose Pod is never created.
func isDryRun(ctx context.Context) bool {
	req, err := admission.RequestFromContext(ctx)
	return err == nil && req.DryRun != nil && *req.DryRun
}

// podName returns the Pod's name, or its generateName prefix if the name is not yet assigned.
func podName(pod *corev1.Pod) string {
	if pod.Name != "" {
		return pod.Name
	}
	return pod.GenerateName
}
