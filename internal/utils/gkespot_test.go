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
	"testing"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func gkeRef(group string) *workloadsv1alpha1.InfrastructureProfileReference {
	return &workloadsv1alpha1.InfrastructureProfileReference{Group: group, Kind: workloadsv1alpha1.GKESpotPlacementPolicyKind, Name: "p"}
}

func TestReferencesGKESpotPlacementPolicy(t *testing.T) {
	testCases := []struct {
		name string
		ref  *workloadsv1alpha1.InfrastructureProfileReference
		want bool
	}{
		{name: "nil", ref: nil, want: false},
		{name: "GKE policy with group", ref: gkeRef(workloadsv1alpha1.GroupVersion.Group), want: true},
		{name: "GKE policy without group", ref: gkeRef(""), want: true},
		{name: "GKE policy kind in another group", ref: gkeRef("other.example.io"), want: false},
		{name: "other kind", ref: &workloadsv1alpha1.InfrastructureProfileReference{Kind: "KarpenterSpotPolicy", Name: "p"}, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ReferencesGKESpotPlacementPolicy(tc.ref); got != tc.want {
				t.Errorf("ReferencesGKESpotPlacementPolicy() = %v, want %v", got, tc.want)
			}
		})
	}
}
