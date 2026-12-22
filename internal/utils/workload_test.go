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
	"errors"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func workloadRef(version, kind, name string, uid types.UID) metav1.OwnerReference {
	controller := true
	return metav1.OwnerReference{APIVersion: version, Kind: kind, Name: name, UID: uid, Controller: &controller}
}

func workloadMeta(name string, uid types.UID, refs ...metav1.OwnerReference) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: "ns", Name: name, UID: uid, OwnerReferences: refs}
}

func workloadPod(values map[string]string, refs ...metav1.OwnerReference) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: workloadMeta("pod", "pod-uid", refs...)}
	pod.Labels = values
	return pod
}

func resolve(t *testing.T, reader client.Reader, pod *corev1.Pod) *Workload {
	t.Helper()
	got, err := ResolveWorkload(t.Context(), reader, pod)
	if err != nil {
		t.Fatalf("ResolveWorkload: %v", err)
	}
	return got
}

func TestResolveWorkloadRollout(t *testing.T) {
	dep := &appsv1.Deployment{ObjectMeta: workloadMeta("web", "dep")}
	dep.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}
	ref := *metav1.NewControllerRef(dep, appsv1.SchemeGroupVersion.WithKind("Deployment"))
	rs := func(name string) *appsv1.ReplicaSet {
		return &appsv1.ReplicaSet{ObjectMeta: workloadMeta(name, types.UID(name), ref),
			Spec: appsv1.ReplicaSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web", "pod-template-hash": name}}}}
	}
	oldRS, newRS := rs("old"), rs("new")
	reader := fake.NewClientBuilder().WithObjects(dep, oldRS, newRS).Build()
	want := &Workload{Kind: "Deployment", Name: "web", UID: "dep", Selector: dep.Spec.Selector}
	for _, replicaSet := range []*appsv1.ReplicaSet{oldRS, newRS} {
		pod := workloadPod(replicaSet.Spec.Selector.MatchLabels, *metav1.NewControllerRef(replicaSet, appsv1.SchemeGroupVersion.WithKind("ReplicaSet")))
		if got := resolve(t, reader, pod); !reflect.DeepEqual(got, want) {
			t.Errorf("ReplicaSet %s resolved to %+v, want %+v", replicaSet.Name, got, want)
		}
	}
}

func TestResolveWorkloadDirectOwners(t *testing.T) {
	meta := workloadMeta("test", "test-uid")
	selector := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "role", Operator: metav1.LabelSelectorOpExists}}}
	reader := fake.NewClientBuilder().WithObjects(
		&appsv1.ReplicaSet{ObjectMeta: meta, Spec: appsv1.ReplicaSetSpec{Selector: selector}},
		&appsv1.StatefulSet{ObjectMeta: meta, Spec: appsv1.StatefulSetSpec{Selector: selector}},
		&appsv1.DaemonSet{ObjectMeta: meta, Spec: appsv1.DaemonSetSpec{Selector: selector}},
		&batchv1.Job{ObjectMeta: meta, Spec: batchv1.JobSpec{Selector: selector}},
	).Build()
	for _, ref := range []metav1.OwnerReference{
		workloadRef("apps/v1", "ReplicaSet", meta.Name, meta.UID),
		workloadRef("apps/v1", "StatefulSet", meta.Name, meta.UID),
		workloadRef("apps/v1", "DaemonSet", meta.Name, meta.UID),
		workloadRef("batch/v1", "Job", meta.Name, meta.UID),
	} {
		pod := workloadPod(map[string]string{"role": "web", "kueue.x-k8s.io/workload-name": "queue"}, ref)
		want := &Workload{Kind: ref.Kind, Name: ref.Name, UID: ref.UID, Selector: selector}
		if got := resolve(t, reader, pod); !reflect.DeepEqual(got, want) {
			t.Errorf("%s resolved to %+v, want %+v", ref.Kind, got, want)
		}
	}
}

func TestResolveWorkloadRejectsUnsafeOwners(t *testing.T) {
	ref := workloadRef("apps/v1", "ReplicaSet", "rs", "rs-uid")
	pod := workloadPod(map[string]string{"app": "web"}, ref)
	rs := &appsv1.ReplicaSet{ObjectMeta: workloadMeta(ref.Name, ref.UID)}
	rs.Spec.Selector = &metav1.LabelSelector{MatchLabels: pod.Labels}
	dep := &appsv1.Deployment{ObjectMeta: workloadMeta("web", "new-dep")}
	dep.Spec.Selector = rs.Spec.Selector
	for _, tt := range []struct {
		name   string
		change func(*appsv1.ReplicaSet, *corev1.Pod)
	}{
		{"not a controller", func(_ *appsv1.ReplicaSet, p *corev1.Pod) { p.OwnerReferences[0].Controller = nil }},
		{"unsupported owner group", func(_ *appsv1.ReplicaSet, p *corev1.Pod) { p.OwnerReferences[0].APIVersion = "other.io/v1" }},
		{"wrong namespace", func(_ *appsv1.ReplicaSet, p *corev1.Pod) { p.Namespace = "other" }},
		{"empty UID", func(_ *appsv1.ReplicaSet, p *corev1.Pod) { p.OwnerReferences[0].UID = "" }},
		{"replaced ReplicaSet", func(r *appsv1.ReplicaSet, _ *corev1.Pod) { r.UID = "new-rs" }},
		{"deleting ReplicaSet", func(r *appsv1.ReplicaSet, _ *corev1.Pod) {
			now := metav1.Now()
			r.DeletionTimestamp = &now
			r.Finalizers = []string{"test"}
		}},
		{"replaced Deployment", func(r *appsv1.ReplicaSet, _ *corev1.Pod) {
			r.OwnerReferences = []metav1.OwnerReference{workloadRef("apps/v1", "Deployment", "web", "old-dep")}
		}},
		{"nil selector", func(r *appsv1.ReplicaSet, _ *corev1.Pod) { r.Spec.Selector = nil }},
		{"empty selector", func(r *appsv1.ReplicaSet, _ *corev1.Pod) { r.Spec.Selector = &metav1.LabelSelector{} }},
		{"malformed selector", func(r *appsv1.ReplicaSet, _ *corev1.Pod) { r.Spec.Selector.MatchLabels["!"] = "bad" }},
		{"selector drift", func(_ *appsv1.ReplicaSet, p *corev1.Pod) { p.Labels = nil }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r, p := rs.DeepCopy(), pod.DeepCopy()
			tt.change(r, p)
			reader := fake.NewClientBuilder().WithObjects(r, dep).Build()
			if got := resolve(t, reader, p); got != nil {
				t.Fatalf("resolved unsafe workload: %+v", got)
			}
		})
	}
}

func TestResolveWorkloadReadError(t *testing.T) {
	readErr := errors.New("cache failed")
	reader := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return readErr
		},
	}).Build()
	pod := workloadPod(nil, workloadRef("apps/v1", "DaemonSet", "daemon", "uid"))
	if got, err := ResolveWorkload(t.Context(), reader, pod); got != nil || !errors.Is(err, readErr) {
		t.Fatalf("ResolveWorkload = (%+v, %v), want (nil, %v)", got, err, readErr)
	}
}

func TestResolveWorkloadJobSet(t *testing.T) {
	ref := workloadRef("jobset.x-k8s.io/v1alpha2", "JobSet", "train", "train-uid")
	job1 := &batchv1.Job{ObjectMeta: workloadMeta("train-a", "job-a", ref)}
	job2 := &batchv1.Job{ObjectMeta: workloadMeta("train-b", "job-b", ref)}
	reader := fake.NewClientBuilder().WithObjects(job1, job2).Build()
	want := &Workload{Kind: "JobSet", Name: ref.Name, UID: ref.UID,
		Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"jobset.sigs.k8s.io/jobset-name": "train"}}}
	for _, job := range []*batchv1.Job{job1, job2} {
		pod := workloadPod(map[string]string{jobSetNameLabel: ref.Name}, *metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job")))
		if got := resolve(t, reader, pod); !reflect.DeepEqual(got, want) {
			t.Fatalf("job %s resolved to %+v, want %+v", job.Name, got, want)
		}
		pod.Labels[jobSetUIDLabel] = "old-uid"
		if got := resolve(t, reader, pod); got != nil {
			t.Fatalf("mismatched JobSet UID resolved to %+v", got)
		}
		pod.Labels = map[string]string{jobSetNameLabel: "another-set"}
		if got := resolve(t, reader, pod); got != nil {
			t.Fatalf("mismatched JobSet name resolved to %+v", got)
		}
		pod.Labels = nil
		if got := resolve(t, reader, pod); got != nil {
			t.Fatalf("missing JobSet name resolved to %+v", got)
		}
	}
}

func TestResolveWorkloadLeaderWorkerSet(t *testing.T) {
	ref := workloadRef("leaderworkerset.x-k8s.io/v1", "LeaderWorkerSet", "model", "lws-uid")
	sts := &appsv1.StatefulSet{ObjectMeta: workloadMeta("leaders", "leaders-uid", ref)}
	leader := workloadPod(map[string]string{lwsNameLabel: ref.Name, lwsIndexLabel: "0", lwsGroupKeyLabel: "group-a"},
		*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet")))
	workers := &appsv1.StatefulSet{ObjectMeta: workloadMeta("workers", "workers-uid", *metav1.NewControllerRef(leader, corev1.SchemeGroupVersion.WithKind("Pod")))}
	worker := workloadPod(leader.Labels, *metav1.NewControllerRef(workers, appsv1.SchemeGroupVersion.WithKind("StatefulSet")))
	worker.Name, worker.UID = "worker", "worker-uid"
	reader := fake.NewClientBuilder().WithObjects(sts, leader, workers).Build()
	first := resolve(t, reader, leader)
	if first == nil || first.Kind != ref.Kind || first.UID != ref.UID || !reflect.DeepEqual(first.Selector.MatchLabels, map[string]string{lwsGroupKeyLabel: "group-a"}) {
		t.Fatalf("unexpected LeaderWorkerSet: %+v", first)
	}
	if got := resolve(t, reader, worker); !reflect.DeepEqual(got, first) {
		t.Fatalf("worker resolved to %+v, want %+v", got, first)
	}
	otherWorker := worker.DeepCopy()
	otherWorker.Labels[lwsGroupKeyLabel] = "other-group"
	if got := resolve(t, reader, otherWorker); got != nil {
		t.Fatalf("worker in different group from leader resolved to %+v", got)
	}
	replacement := leader.DeepCopy()
	replacement.UID = "replacement"
	if got := resolve(t, fake.NewClientBuilder().WithObjects(sts, replacement, workers).Build(), worker); got != nil {
		t.Fatalf("worker resolved via replacement leader to %+v", got)
	}
	other := leader.DeepCopy()
	other.Labels[lwsGroupKeyLabel] = "group-b"
	if got := resolve(t, reader, other); got == nil || got.Name == first.Name {
		t.Fatalf("distinct group key: %+v, first group %+v", got, first)
	}
	delete(other.Labels, lwsGroupKeyLabel)
	other.Labels[lwsIndexLabel] = "1"
	if got := resolve(t, reader, other); got == nil || !reflect.DeepEqual(got.Selector.MatchLabels, other.Labels) {
		t.Fatalf("missing name/index fallback: %+v", got)
	}
	delete(other.Labels, lwsIndexLabel)
	if got := resolve(t, reader, other); got != nil {
		t.Fatalf("missing group resolved to %+v", got)
	}
}

func TestResolveWorkloadBareGroups(t *testing.T) {
	seen := map[types.UID]bool{}
	for _, key := range []string{"kueue.x-k8s.io/pod-group-name", "kueue.x-k8s.io/workload-name", "ray.io/cluster"} {
		pod := workloadPod(map[string]string{key: "Same_Label"})
		got := resolve(t, nil, pod)
		if got == nil || seen[got.UID] || got.UID == "" || len(validation.IsDNS1123Subdomain(got.Name)) != 0 || !reflect.DeepEqual(got.Selector.MatchLabels, pod.Labels) {
			t.Fatalf("unexpected group for %q: %+v", key, got)
		}
		seen[got.UID] = true
		pod.UID = "replacement"
		if next := resolve(t, nil, pod); !reflect.DeepEqual(got, next) {
			t.Fatalf("replacement changed group: %+v vs %+v", got, next)
		}
		pod.Namespace = "other"
		if next := resolve(t, nil, pod); next == nil || next.UID == got.UID {
			t.Fatal("group identity not scoped to namespace")
		}
	}
	if got := resolve(t, nil, workloadPod(map[string]string{"app": "web"})); got != nil {
		t.Fatalf("ungrouped Pod resolved to %+v", got)
	}
}
