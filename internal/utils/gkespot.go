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

import workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

// ReferencesGKESpotPlacementPolicy reports whether the InfrastructureProfileReference points at a
// GKESpotPlacementPolicy. An empty Group is treated as the workloads.x-k8s.io group.
func ReferencesGKESpotPlacementPolicy(ref *workloadsv1alpha1.InfrastructureProfileReference) bool {
	return ref != nil &&
		ref.Kind == workloadsv1alpha1.GKESpotPlacementPolicyKind &&
		(ref.Group == "" || ref.Group == workloadsv1alpha1.GroupVersion.Group)
}
