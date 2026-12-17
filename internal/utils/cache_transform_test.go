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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestStripPodForPlacement(t *testing.T) {
	start := metav1.Now()
	deleted := metav1.Now()
	nodeAffinity := &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "cloud.google.com/gke-spot", Operator: corev1.NodeSelectorOpIn, Values: []string{"true"}}},
		}}},
	}
	meta := metav1.ObjectMeta{
		Name: "p", Namespace: "ns", UID: "uid", ResourceVersion: "7", Generation: 2,
		Labels:            map[string]string{"app": "batch"},
		OwnerReferences:   []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "rs", UID: "rs-uid"}},
		Finalizers:        []string{"f"},
		CreationTimestamp: start,
		DeletionTimestamp: &deleted,
	}
	pod := &corev1.Pod{
		TypeMeta: metav1.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: func() metav1.ObjectMeta {
			m := *meta.DeepCopy()
			m.Annotations = map[string]string{"big": "annotation"}
			m.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "kubectl"}}
			return m
		}(),
		Spec: corev1.PodSpec{
			NodeName:     "node-1",
			NodeSelector: map[string]string{"cloud.google.com/gke-spot": "true"},
			Tolerations:  []corev1.Toleration{{Key: "cloud.google.com/gke-spot", Operator: corev1.TolerationOpExists}},
			Affinity: &corev1.Affinity{
				NodeAffinity:    nodeAffinity,
				PodAntiAffinity: &corev1.PodAntiAffinity{},
			},
			Containers: []corev1.Container{{Name: "c", Image: "registry.k8s.io/pause:3.10", Env: []corev1.EnvVar{{Name: "A", Value: "B"}}}},
			Volumes:    []corev1.Volume{{Name: "v"}},
		},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			StartTime:         &start,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "c"}},
			PodIP:             "10.0.0.1",
		},
	}

	got, err := StripPodForPlacement(pod)
	if err != nil {
		t.Fatalf("StripPodForPlacement() error = %v", err)
	}
	want := &corev1.Pod{
		TypeMeta:   pod.TypeMeta,
		ObjectMeta: meta,
		Spec: corev1.PodSpec{
			NodeName:     "node-1",
			NodeSelector: pod.Spec.NodeSelector,
			Tolerations:  pod.Spec.Tolerations,
			Affinity:     &corev1.Affinity{NodeAffinity: nodeAffinity},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			StartTime:  &start,
			Conditions: pod.Status.Conditions,
		},
	}
	if !equality.Semantic.DeepEqual(want, got) {
		t.Errorf("StripPodForPlacement() = %+v, want %+v", got, want)
	}
}

func TestStripPodForPlacementWithoutNodeAffinity(t *testing.T) {
	pod := &corev1.Pod{Spec: corev1.PodSpec{Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{}}}}
	got, err := StripPodForPlacement(pod)
	if err != nil {
		t.Fatalf("StripPodForPlacement() error = %v", err)
	}
	if a := got.(*corev1.Pod).Spec.Affinity; a != nil {
		t.Errorf("Affinity = %+v, want nil when the Pod has no node affinity", a)
	}
}

func TestStripNodeForPlacement(t *testing.T) {
	meta := metav1.ObjectMeta{
		Name: "node-1", UID: "uid", ResourceVersion: "3",
		Labels:            map[string]string{"cloud.google.com/gke-spot": "true"},
		CreationTimestamp: metav1.Now(),
	}
	node := &corev1.Node{
		TypeMeta: metav1.TypeMeta{Kind: "Node", APIVersion: "v1"},
		ObjectMeta: func() metav1.ObjectMeta {
			m := *meta.DeepCopy()
			m.Annotations = map[string]string{"node.alpha.kubernetes.io/ttl": "0"}
			return m
		}(),
		Spec: corev1.NodeSpec{
			Taints:        []corev1.Taint{{Key: "cloud.google.com/gke-spot", Effect: corev1.TaintEffectNoSchedule}},
			Unschedulable: true,
			PodCIDR:       "10.0.0.0/24",
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Images:     []corev1.ContainerImage{{Names: []string{"a", "b"}, SizeBytes: 1}},
			Capacity:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
			Addresses:  []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.2"}},
		},
	}

	got, err := StripNodeForPlacement(node)
	if err != nil {
		t.Fatalf("StripNodeForPlacement() error = %v", err)
	}
	want := &corev1.Node{
		TypeMeta:   node.TypeMeta,
		ObjectMeta: meta,
		Spec:       corev1.NodeSpec{Taints: node.Spec.Taints, Unschedulable: true},
		Status:     corev1.NodeStatus{Conditions: node.Status.Conditions},
	}
	if !equality.Semantic.DeepEqual(want, got) {
		t.Errorf("StripNodeForPlacement() = %+v, want %+v", got, want)
	}
}

func TestStripTransformsIgnoreOtherObjects(t *testing.T) {
	cm := &corev1.ConfigMap{Data: map[string]string{"k": "v"}}
	for name, transform := range map[string]func(any) (any, error){
		"pod":  StripPodForPlacement,
		"node": StripNodeForPlacement,
	} {
		got, err := transform(cm)
		if err != nil {
			t.Fatalf("%s transform error = %v", name, err)
		}
		if got != any(cm) {
			t.Errorf("%s transform changed a ConfigMap", name)
		}
	}
}
