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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The manager caches every Pod and Node in the cluster for the Pod placement webhook and the Spot controllers, and
// every replica serves the webhook, so every replica holds these caches. The transforms below keep only the fields
// that code reads from cached Pods and Nodes. Nothing writes cached Pods or Nodes back to the API server, so dropping
// the other fields is safe. Add a field here before reading it from a cached object.

// StripPodForPlacement is a cache transform that keeps only the Pod fields used for placement and Spot tracking:
// identity, labels, owner references and timestamps; the node name and scheduling constraints; and the phase, start
// time and conditions.
func StripPodForPlacement(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	stripped := &corev1.Pod{
		TypeMeta:   pod.TypeMeta,
		ObjectMeta: stripObjectMeta(pod.ObjectMeta),
		Spec: corev1.PodSpec{
			NodeName:     pod.Spec.NodeName,
			NodeSelector: pod.Spec.NodeSelector,
			Tolerations:  pod.Spec.Tolerations,
		},
		Status: corev1.PodStatus{
			Phase:      pod.Status.Phase,
			StartTime:  pod.Status.StartTime,
			Conditions: pod.Status.Conditions,
		},
	}
	if pod.Spec.Affinity != nil && pod.Spec.Affinity.NodeAffinity != nil {
		stripped.Spec.Affinity = &corev1.Affinity{NodeAffinity: pod.Spec.Affinity.NodeAffinity}
	}
	return stripped, nil
}

// StripNodeForPlacement is a cache transform that keeps only the Node fields used for Spot capacity detection and
// Pod placement: identity, labels and timestamps; taints and the unschedulable flag; and the conditions. It drops
// the node's image list, addresses, capacity and system info.
func StripNodeForPlacement(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return obj, nil
	}
	return &corev1.Node{
		TypeMeta:   node.TypeMeta,
		ObjectMeta: stripObjectMeta(node.ObjectMeta),
		Spec: corev1.NodeSpec{
			Taints:        node.Spec.Taints,
			Unschedulable: node.Spec.Unschedulable,
		},
		Status: corev1.NodeStatus{
			Conditions: node.Status.Conditions,
		},
	}, nil
}

// stripObjectMeta keeps the identity, labels, owner references and timestamps of an object, and drops its
// annotations and managed fields.
func stripObjectMeta(m metav1.ObjectMeta) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:              m.Name,
		Namespace:         m.Namespace,
		UID:               m.UID,
		ResourceVersion:   m.ResourceVersion,
		Generation:        m.Generation,
		Labels:            m.Labels,
		OwnerReferences:   m.OwnerReferences,
		Finalizers:        m.Finalizers,
		CreationTimestamp: m.CreationTimestamp,
		DeletionTimestamp: m.DeletionTimestamp,
	}
}
