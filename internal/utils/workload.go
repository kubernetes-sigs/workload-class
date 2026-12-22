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
	"crypto/sha256"
	"fmt"
	"maps"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	jobSetNameLabel  = "jobset.sigs.k8s.io/jobset-name"
	jobSetUIDLabel   = "jobset.sigs.k8s.io/jobset-uid"
	lwsGroupKeyLabel = "leaderworkerset.sigs.k8s.io/group-key"
	lwsNameLabel     = "leaderworkerset.sigs.k8s.io/name"
	lwsIndexLabel    = "leaderworkerset.sigs.k8s.io/group-index"
)

// Workload identifies a logical workload within a namespace. Name includes the
// group for LeaderWorkerSets, whose groups share the same owner UID. Bare Pod
// groups have no owner; their UID is derived from the namespace and group labels.
type Workload struct {
	Kind, Name string
	UID        types.UID
	Selector   *metav1.LabelSelector
}

// ResolveWorkload reads the Pod's controller chain from a cache-backed reader.
// It returns (nil, nil) for unsupported or stale owners and Pods that cannot be
// selected safely. A read failure is not evidence that a workload is gone.
// Callers must still check for overlap with other workloads in the namespace.
func ResolveWorkload(ctx context.Context, reader client.Reader, pod *corev1.Pod) (*Workload, error) {
	if pod == nil {
		return nil, nil
	}
	ref := metav1.GetControllerOfNoCopy(pod)
	if ref == nil {
		return bareGroup(pod), nil
	}
	r := ownerReader{reader, pod.Namespace}
	switch schema.FromAPIVersionAndKind(ref.APIVersion, ref.Kind) {
	case appsv1.SchemeGroupVersion.WithKind("ReplicaSet"):
		rs := &appsv1.ReplicaSet{}
		if ok, err := r.get(ctx, ref, rs); !ok {
			return nil, err
		}
		if owner := metav1.GetControllerOfNoCopy(rs); isController(owner, appsv1.SchemeGroupVersion.WithKind("Deployment")) {
			return r.deployment(ctx, owner, pod)
		}
		return selectedWorkload(ref, rs.Spec.Selector, pod), nil
	case appsv1.SchemeGroupVersion.WithKind("Deployment"):
		return r.deployment(ctx, ref, pod)
	case appsv1.SchemeGroupVersion.WithKind("DaemonSet"):
		ds := &appsv1.DaemonSet{}
		if ok, err := r.get(ctx, ref, ds); !ok {
			return nil, err
		}
		return selectedWorkload(ref, ds.Spec.Selector, pod), nil
	case appsv1.SchemeGroupVersion.WithKind("StatefulSet"):
		return r.statefulSet(ctx, ref, pod)
	case batchv1.SchemeGroupVersion.WithKind("Job"):
		return r.job(ctx, ref, pod)
	default:
		return nil, nil
	}
}

type ownerReader struct {
	reader    client.Reader
	namespace string
}

func isController(ref *metav1.OwnerReference, gvk schema.GroupVersionKind) bool {
	return ref != nil && ref.Kind == gvk.Kind && ref.APIVersion == gvk.GroupVersion().String()
}

// Optional group owners are identified by their children's controller refs.
// Unlike object names and UIDs returned by the API server, reference fields
// need not be suitable as PDB names or label values.
func validGroupOwner(ref *metav1.OwnerReference) bool {
	return ref.UID != "" && len(content.IsLabelValue(string(ref.UID))) == 0 && len(validation.IsDNS1123Subdomain(ref.Name)) == 0
}

// get checks UID at every hop: the informer may already hold a same-name
// replacement even though the dependent still points at the previous owner.
func (r ownerReader) get(ctx context.Context, ref *metav1.OwnerReference, obj client.Object) (bool, error) {
	if ref.UID == "" || ref.Name == "" {
		return false, nil
	}
	key := client.ObjectKey{Namespace: r.namespace, Name: ref.Name}
	if err := r.reader.Get(ctx, key, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("get %s %s: %w", ref.Kind, key, err)
	}
	return obj.GetUID() == ref.UID && obj.GetDeletionTimestamp().IsZero(), nil
}

func (r ownerReader) deployment(ctx context.Context, ref *metav1.OwnerReference, pod *corev1.Pod) (*Workload, error) {
	dep := &appsv1.Deployment{}
	if ok, err := r.get(ctx, ref, dep); !ok {
		return nil, err
	}
	return selectedWorkload(ref, dep.Spec.Selector, pod), nil
}

func (r ownerReader) job(ctx context.Context, ref *metav1.OwnerReference, pod *corev1.Pod) (*Workload, error) {
	job := &batchv1.Job{}
	if ok, err := r.get(ctx, ref, job); !ok {
		return nil, err
	}
	owner := metav1.GetControllerOfNoCopy(job)
	if !isController(owner, schema.GroupVersionKind{Group: "jobset.x-k8s.io", Version: "v1alpha2", Kind: "JobSet"}) {
		return selectedWorkload(ref, job.Spec.Selector, pod), nil
	}
	// Use the verified Job's controller reference rather than requiring a
	// JobSet informer. Some versions also stamp the UID on Pods.
	if uid := pod.Labels[jobSetUIDLabel]; !validGroupOwner(owner) || (uid != "" && uid != string(owner.UID)) {
		return nil, nil
	}
	return selectedWorkload(owner, groupSelector(jobSetNameLabel, owner.Name), pod), nil
}

func (r ownerReader) statefulSet(ctx context.Context, ref *metav1.OwnerReference, pod *corev1.Pod) (*Workload, error) {
	sts := &appsv1.StatefulSet{}
	if ok, err := r.get(ctx, ref, sts); !ok {
		return nil, err
	}
	owner := metav1.GetControllerOfNoCopy(sts)
	group := lwsGroup(pod.Labels)
	if isController(owner, corev1.SchemeGroupVersion.WithKind("Pod")) && (group != nil || sts.Labels[lwsNameLabel] != "") {
		var err error
		owner, err = r.leaderOwner(ctx, owner, group)
		if err != nil || owner == nil {
			return nil, err
		}
	}
	if !isController(owner, schema.GroupVersionKind{Group: "leaderworkerset.x-k8s.io", Version: "v1", Kind: "LeaderWorkerSet"}) {
		return selectedWorkload(ref, sts.Spec.Selector, pod), nil
	}
	if group == nil || !validGroupOwner(owner) {
		return nil, nil
	}
	if name := pod.Labels[lwsNameLabel]; name != "" && name != owner.Name {
		return nil, nil
	}
	name := owner.Name + "-" + groupHash(r.namespace, group)
	if len(name) > validation.DNS1123SubdomainMaxLength {
		return nil, nil
	}
	return &Workload{Kind: owner.Kind, Name: name, UID: owner.UID, Selector: group}, nil
}

// A worker StatefulSet is controlled by the leader Pod. Follow that Pod's
// StatefulSet to reach the same LeaderWorkerSet as the leader itself.
func (r ownerReader) leaderOwner(ctx context.Context, ref *metav1.OwnerReference, group *metav1.LabelSelector) (*metav1.OwnerReference, error) {
	if group == nil {
		return nil, nil
	}
	leader := &corev1.Pod{}
	if ok, err := r.get(ctx, ref, leader); !ok {
		return nil, err
	}
	leaderGroup := lwsGroup(leader.Labels)
	if leaderGroup == nil || !maps.Equal(group.MatchLabels, leaderGroup.MatchLabels) {
		return nil, nil
	}
	leaderRef := metav1.GetControllerOfNoCopy(leader)
	if !isController(leaderRef, appsv1.SchemeGroupVersion.WithKind("StatefulSet")) {
		return nil, nil
	}
	leaderSTS := &appsv1.StatefulSet{}
	if ok, err := r.get(ctx, leaderRef, leaderSTS); !ok {
		return nil, err
	}
	return metav1.GetControllerOfNoCopy(leaderSTS), nil
}

func selectedWorkload(ref *metav1.OwnerReference, selector *metav1.LabelSelector, pod *corev1.Pod) *Workload {
	if !matchesPod(selector, pod) {
		return nil
	}
	return &Workload{Kind: ref.Kind, Name: ref.Name, UID: ref.UID, Selector: selector.DeepCopy()}
}

func matchesPod(selector *metav1.LabelSelector, pod *corev1.Pod) bool {
	s, err := metav1.LabelSelectorAsSelector(selector)
	return err == nil && !s.Empty() && s.Matches(labels.Set(pod.Labels))
}

func groupSelector(key, value string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: map[string]string{key: value}}
}

func lwsGroup(values map[string]string) *metav1.LabelSelector {
	if key := values[lwsGroupKeyLabel]; key != "" {
		return groupSelector(lwsGroupKeyLabel, key)
	}
	if name, index := values[lwsNameLabel], values[lwsIndexLabel]; name != "" && index != "" {
		return &metav1.LabelSelector{MatchLabels: map[string]string{lwsNameLabel: name, lwsIndexLabel: index}}
	}
	return nil
}

// Include label keys as well as values: two different gang APIs may use the
// same name. The sorted label string also preserves case and punctuation that
// would be lost by normalizing the label value to a DNS name.
func groupHash(namespace string, selector *metav1.LabelSelector) string {
	sum := sha256.Sum256([]byte(namespace + "\x00" + labels.Set(selector.MatchLabels).String()))
	return fmt.Sprintf("%x", sum[:12])
}

func bareGroup(pod *corev1.Pod) *Workload {
	group := lwsGroup(pod.Labels)
	if name := pod.Labels[jobSetNameLabel]; name != "" {
		group = groupSelector(jobSetNameLabel, name)
	}
	if group == nil {
		for _, key := range []string{"ray.io/cluster", "kueue.x-k8s.io/pod-group-name", "kueue.x-k8s.io/workload-name"} {
			if val := pod.Labels[key]; val != "" {
				group = groupSelector(key, val)
				break
			}
		}
	}
	if group == nil {
		return nil
	}
	id := groupHash(pod.Namespace, group)
	return &Workload{Kind: "PodGroup", Name: id, UID: types.UID("group-" + id), Selector: group}
}
