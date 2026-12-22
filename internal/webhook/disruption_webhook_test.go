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
	"fmt"
	"net/http"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func TestHandle(t *testing.T) {
	const (
		eviction      = "eviction"
		adminUsername = "admin@mycompany.com"
		podName       = "podrick"
	)
	labels := map[string]string{testLabelKeyA: testLabelValA}

	wc := &workloadsv1alpha1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "wc", Namespace: testNamespace},
		Spec: workloadsv1alpha1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: labels},
			DisruptionPolicy: workloadsv1alpha1.DisruptionPolicy{
				AllowedDisruptionsOutsideOfWindow: []workloadsv1alpha1.Subject{{Kind: rbacv1.UserKind, Name: adminUsername}},
			},
		},
	}
	wcValFailed := &workloadsv1alpha1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "wc", Namespace: testNamespace},
		Spec:       workloadsv1alpha1.WorkloadClassSpec{PodSelector: &metav1.LabelSelector{MatchLabels: labels}},
		Status: workloadsv1alpha1.WorkloadClassStatus{
			Conditions: []metav1.Condition{{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionFalse}},
		},
	}
	wcNotReadyWithCondition := &workloadsv1alpha1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "wc", Namespace: testNamespace},
		Spec:       workloadsv1alpha1.WorkloadClassSpec{PodSelector: &metav1.LabelSelector{MatchLabels: labels}},
		Status: workloadsv1alpha1.WorkloadClassStatus{
			Conditions: []metav1.Condition{
				{
					Type:    workloadsv1alpha1.ConditionTypeMaintenanceAllowed,
					Status:  metav1.ConditionFalse,
					Message: "The current time is outside of every allowed disruption window",
				},
			},
		},
	}

	nsNoAnnotation := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: testNamespace, Annotations: map[string]string{"something-else": "true"}},
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace, Labels: labels}}

	evictionRequest := admissionv1.AdmissionRequest{
		Name: podName, Namespace: testNamespace, SubResource: eviction,
		UserInfo: authv1.UserInfo{Username: adminUsername},
	}
	evictionRequestNonMatchingUser := admissionv1.AdmissionRequest{
		Name: podName, Namespace: testNamespace, SubResource: eviction,
		UserInfo: authv1.UserInfo{Username: "something-else"},
	}

	testCases := []struct {
		name      string
		req       admissionv1.AdmissionRequest
		getPodErr error
		getNSErr  error
		enforced  bool
		listWCErr error
		getWCErr  error
		getWCResp *workloadsv1alpha1.WorkloadClass
		readiness workloadsv1alpha1.MaintenanceReadiness
		want      admission.Response
	}{
		{
			name: "errorGettingPod", req: evictionRequest, getPodErr: fmt.Errorf("error getting Pod"),
			readiness: workloadsv1alpha1.ReadinessReady,
			want:      admission.Errored(http.StatusInternalServerError, fmt.Errorf("error getting Pod")),
		},
		{
			name:      "notAnEviction",
			req:       admissionv1.AdmissionRequest{Name: adminUsername, Namespace: testNamespace, SubResource: "not-an-eviction"},
			readiness: workloadsv1alpha1.ReadinessNotReady,
			want:      admission.Allowed("Not an eviction"),
		},
		{
			name: "errorGettingNamespace", req: evictionRequest, getNSErr: fmt.Errorf("read failed"),
			getWCResp: wc, readiness: workloadsv1alpha1.ReadinessReady,
			want: admission.Errored(http.StatusInternalServerError, fmt.Errorf("failed to get Namespace %s: read failed", testNamespace)),
		},
		{
			name: "errorGettingEnforcedClass", req: evictionRequest, enforced: true, getWCErr: fmt.Errorf("read failed"),
			getWCResp: wc, readiness: workloadsv1alpha1.ReadinessReady,
			want: admission.Errored(http.StatusInternalServerError, fmt.Errorf("failed to get enforced WorkloadClass %s/wc: read failed", testNamespace)),
		},
		{
			name: "errorListingClasses", req: evictionRequest, listWCErr: fmt.Errorf("read failed"),
			want: admission.Errored(http.StatusInternalServerError, fmt.Errorf("failed to list WorkloadClasses: read failed")),
		},
		{
			name: "bestMatchWCIsNil", req: evictionRequest,
			readiness: workloadsv1alpha1.ReadinessNotReady,
			want:      admission.Allowed("No WorkloadClass matches this pod or namespace"),
		},
		{
			name: "guardrailValidationFailed", req: evictionRequestNonMatchingUser,
			getWCResp: wcValFailed, readiness: workloadsv1alpha1.ReadinessNotReady,
			want: admission.Allowed("WorkloadClass failed Guardrail validation"),
		},
		{
			name: "allowedUser", req: evictionRequest, getWCResp: wc,
			readiness: workloadsv1alpha1.ReadinessNotReady,
			want:      admission.Allowed(fmt.Sprintf("Disruption allowed for authorized user: %s", wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow[0])),
		},
		{
			name: "overdue", req: evictionRequestNonMatchingUser,
			readiness: workloadsv1alpha1.ReadinessOverdue, getWCResp: wc,
			want: admission.Allowed("Workload class is overdue for maintenance, bypassing constraints"),
		},
		{
			name: "notReadyWithoutConditionMessage", req: evictionRequestNonMatchingUser,
			getWCResp: wc, readiness: workloadsv1alpha1.ReadinessNotReady,
			want: admission.Denied(fmt.Sprintf("Eviction blocked: WorkloadClass %s is not ready for maintenance", wc.Name)),
		},
		{
			name: "notReadyWithMaintenanceAllowedConditionMessage", req: evictionRequestNonMatchingUser,
			getWCResp: wcNotReadyWithCondition, readiness: workloadsv1alpha1.ReadinessNotReady,
			want: admission.Denied(fmt.Sprintf("Eviction blocked for WorkloadClass %s: The current time is outside of every allowed disruption window", wc.Name)),
		},
		{
			name: "ready", req: evictionRequestNonMatchingUser, getWCResp: wc,
			readiness: workloadsv1alpha1.ReadinessReady,
			want:      admission.Allowed("Eviction allowed by WorkloadClass policy"),
		},
	}

	ctx := t.Context()
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var wcCopy *workloadsv1alpha1.WorkloadClass
			listResp := &workloadsv1alpha1.WorkloadClassList{}
			if tc.getWCResp != nil {
				wcCopy = tc.getWCResp.DeepCopy()
				wcCopy.Status.MaintenanceReadiness = tc.readiness
				if meta.FindStatusCondition(wcCopy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated) == nil {
					wcCopy.Status.Conditions = append(wcCopy.Status.Conditions, metav1.Condition{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionTrue})
				}
				listResp.Items = []workloadsv1alpha1.WorkloadClass{*wcCopy}
			}

			ns := nsNoAnnotation.DeepCopy()
			if tc.enforced {
				ns.Labels = map[string]string{workloadsv1alpha1.EnforcedWorkloadClassLabel: wc.Name}
			}
			v := &DisruptionWebhook{Client: createClient(tc.getNSErr, tc.getWCErr, tc.listWCErr, tc.getPodErr, ns, wcCopy, listResp, pod)}
			for _, dryRun := range []bool{false, true} {
				req := admission.Request{AdmissionRequest: tc.req}
				req.DryRun = &dryRun
				got := v.Handle(ctx, req)
				if got.Allowed != tc.want.Allowed || got.Result == nil || got.Result.Code != tc.want.Result.Code || got.Result.Message != tc.want.Result.Message {
					t.Errorf("Handle(dryRun=%t) = %v, want %v", dryRun, got, tc.want)
				}
			}
		})
	}
}
