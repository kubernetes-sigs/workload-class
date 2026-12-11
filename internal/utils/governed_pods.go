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

package utils

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// BestMatchWorkloadClass returns the WorkloadClass that applies to the Pod, reading the Pod's Namespace and the
// WorkloadClasses in it through c, or nil if none applies. The selection rules are those of
// BestMatchWorkloadClassForPod, so the result is the WorkloadClass that governs the Pod's PodDisruptionBudget.
func BestMatchWorkloadClass(ctx context.Context, c client.Reader, pod *corev1.Pod) (*workloadsv1alpha1.WorkloadClass, error) {
	enforcedWC, enforced, err := NamespaceEnforcedWorkloadClass(ctx, c, pod.Namespace)
	if err != nil {
		return nil, err
	}
	if enforced {
		return BestMatchWorkloadClassForPod(pod, enforcedWC, enforced, nil), nil
	}
	wcs := &workloadsv1alpha1.WorkloadClassList{}
	if err := c.List(ctx, wcs, client.InNamespace(pod.Namespace)); err != nil {
		return nil, fmt.Errorf("failed to list WorkloadClasses: %w", err)
	}
	return SelectorBestMatch(pod, wcs.Items), nil
}
