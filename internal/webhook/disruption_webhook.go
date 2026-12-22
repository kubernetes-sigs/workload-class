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
	"net/http"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// DisruptionWebhookPath is the path the DisruptionWebhook is served on. It must match the path in the
// +kubebuilder:webhook marker below.
const DisruptionWebhookPath = "/validate-disruption"

// The webhook only receives pods/eviction requests, so a Pod delete that does not go through the Eviction API is
// never intercepted.
//
// Fail closed: a workload budget can be open for an authorized subject or absent
// entirely. Only the eviction webhook checks who may disrupt which Pods.
//
// The namespaceSelector that excludes kube-system and the controller's own namespace (so that draining the node of
// the controller Pod cannot deadlock on the webhook) is added in config/default, since the marker cannot express it.
//
// +kubebuilder:webhook:path=/validate-disruption,mutating=false,failurePolicy=fail,sideEffects=NoneOnDryRun,timeoutSeconds=5,groups="",resources=pods/eviction,verbs=create,versions=v1,name=vpoddisruption.workloads.x-k8s.io,admissionReviewVersions=v1

// The webhook reads the evicted Pod, its Namespace, and the WorkloadClasses in the Namespace from the manager's cache.
//
// +kubebuilder:rbac:groups="",resources=pods;namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=workloadclasses,verbs=get;list;watch

// LeaseRequester sends an asynchronous hint to the controller, not a grant.
// It must not block admission while waiting for the controller to reconcile.
type LeaseRequester func(*corev1.Pod, *policyv1.PodDisruptionBudget, workloadsv1alpha1.Subject)

// DisruptionWebhook handles Pod eviction requests.
type DisruptionWebhook struct {
	Client client.Client
	// RequestLease enables managed PDB bypass leases when non-nil.
	RequestLease LeaseRequester
	liveReader   client.Reader
}

// SetupDisruptionWebhookWithManager registers the DisruptionWebhook with the manager's webhook server.
func SetupDisruptionWebhookWithManager(mgr ctrl.Manager) error {
	return SetupDisruptionWebhookWithLeaseRequester(mgr, nil)
}

// SetupDisruptionWebhookWithLeaseRequester also watches managed budgets when lease requests are enabled.
func SetupDisruptionWebhookWithLeaseRequester(mgr ctrl.Manager, requestLease LeaseRequester) error {
	handler := &DisruptionWebhook{Client: mgr.GetClient(), RequestLease: requestLease}
	objects := []client.Object{&corev1.Pod{}, &corev1.Namespace{}, &workloadsv1alpha1.WorkloadClass{}}
	if requestLease != nil {
		handler.liveReader = mgr.GetAPIReader()
		objects = append(objects, &policyv1.PodDisruptionBudget{})
	}
	// Pre-register informers so the cache syncs at manager startup rather than lazily inside the 5s timeout of the
	// first pods/eviction request.
	synced := make([]func() bool, 0, len(objects))
	for _, obj := range objects {
		informer, err := mgr.GetCache().GetInformer(context.Background(), obj)
		if err != nil {
			return err
		}
		synced = append(synced, informer.HasSynced)
	}

	mgr.GetWebhookServer().Register(DisruptionWebhookPath, &admission.Webhook{
		Handler: handler,
	})
	started := mgr.GetWebhookServer().StartedChecker()
	return mgr.AddReadyzCheck("disruption-webhook", func(req *http.Request) error {
		for _, ready := range synced {
			if !ready() {
				return fmt.Errorf("eviction admission cache not synced")
			}
		}
		return started(req)
	})
}

// Handle handles admission requests for Pod evictions.
func (v *DisruptionWebhook) Handle(ctx context.Context, req admission.Request) admission.Response {
	log := logf.FromContext(ctx).WithValues("name", req.Name, "namespace", req.Namespace, "user", req.UserInfo.Username)

	// 1. Verify this is an eviction, not a standard pod create/delete
	if req.SubResource != "eviction" {
		return admission.Allowed("Not an eviction")
	}

	// 2. Identify the Pod
	pod := &corev1.Pod{}
	if err := v.Client.Get(ctx, client.ObjectKey{Name: req.Name, Namespace: req.Namespace}, pod); err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}

	// 3. Find matching WorkloadClass
	bestWC, err := bestMatchWorkloadClass(ctx, v.Client, pod)
	if err != nil {
		log.Error(err, "Failed to resolve WorkloadClass for Pod")
		return admission.Errored(http.StatusInternalServerError, err)
	}

	response := v.evaluateEviction(ctx, req, pod, bestWC)
	if response.Allowed && v.RequestLease != nil && v.liveReader != nil {
		current, err := admissionInputsCurrent(ctx, v.liveReader, pod, bestWC)
		if err != nil {
			return admission.Errored(http.StatusInternalServerError, err)
		}
		if !current {
			return retryEviction("Pod or governing WorkloadClass changed; retry eviction")
		}
	}
	return response
}

func (v *DisruptionWebhook) evaluateEviction(ctx context.Context, req admission.Request, pod *corev1.Pod, bestWC *workloadsv1alpha1.WorkloadClass) admission.Response {
	if bestWC == nil {
		// No WorkloadClass matches this pod or namespace, allow eviction by default.
		return admission.Allowed("No WorkloadClass matches this pod or namespace")
	}

	log := logf.FromContext(ctx).WithValues("workloadClass", bestWC.Name, "namespace", pod.Namespace, "name", pod.Name, "user", req.UserInfo.Username)

	// 4. Check Guardrail/spec validation (if it fails, we don't enforce constraints)
	// Readiness and validation are written in the same status patch. Don't
	// reuse an earlier generation's Ready or invalid status on a new spec.
	validated := meta.FindStatusCondition(bestWC.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
	if validated == nil || validated.ObservedGeneration != bestWC.Generation || validated.Status == metav1.ConditionUnknown {
		return admission.Denied(fmt.Sprintf("Eviction blocked: WorkloadClass %s is awaiting validation", bestWC.Name))
	}
	if validated.Status == metav1.ConditionFalse {
		return admission.Allowed("WorkloadClass failed Guardrail validation")
	}

	// 5. Request-specific check: Identity-Based Filtering
	for _, allowedSubject := range bestWC.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow {
		allowed, err := matchesIdentity(req.UserInfo, allowedSubject)
		if err != nil {
			log.Error(err, "Failed to check if UserInfo matches allowed Subject", "subject", allowedSubject)
		}
		if allowed {
			if v.RequestLease != nil {
				return v.admitAuthorizedEviction(ctx, req, pod, bestWC, allowedSubject)
			}
			return admission.Allowed(fmt.Sprintf("Disruption allowed for authorized user: %s", allowedSubject))
		}
	}

	// 6. Decide from the controller's MaintenanceReadiness status
	switch bestWC.Status.MaintenanceReadiness {
	case workloadsv1alpha1.ReadinessReady:
		return admission.Allowed("Eviction allowed by WorkloadClass policy")
	case workloadsv1alpha1.ReadinessOverdue:
		return admission.Allowed("Workload class is overdue for maintenance, bypassing constraints")
	default:
		for _, cond := range bestWC.Status.Conditions {
			if cond.Type == workloadsv1alpha1.ConditionTypeMaintenanceAllowed && cond.Message != "" {
				return admission.Denied(fmt.Sprintf("Eviction blocked for WorkloadClass %s: %s", bestWC.Name, cond.Message))
			}
		}
		return admission.Denied(fmt.Sprintf("Eviction blocked: WorkloadClass %s is not ready for maintenance", bestWC.Name))
	}
}
