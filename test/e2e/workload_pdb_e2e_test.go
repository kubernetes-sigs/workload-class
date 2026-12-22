//go:build e2e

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

package e2e

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// Each spec uses its own namespace so that even a failed rollout or handover cannot
// leave Pods, classes, namespace labels or PDBs behind for another spec.
var _ = Describe("Per-workload PodDisruptionBudgets", Ordered, ContinueOnFailure, func() {
	var f budgetFixture
	var cfg *rest.Config

	BeforeAll(func(ctx SpecContext) {
		var err error
		cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{}).ClientConfig()
		Expect(err).NotTo(HaveOccurred())
		s := runtime.NewScheme()
		Expect(scheme.AddToScheme(s)).To(Succeed())
		Expect(workloadsv1alpha1.AddToScheme(s)).To(Succeed())
		f.Client, err = client.New(cfg, client.Options{Scheme: s})
		Expect(err).NotTo(HaveOccurred())

		guardrail := newGuardrail("wc-e2e-workload-pdb", workloadsv1alpha1.Disruption{MaxNonDisruptionDurationDays: 30})
		Expect(f.Create(ctx, guardrail)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(f.Delete(ctx, guardrail)).To(Succeed()) })
	})

	BeforeEach(func(ctx SpecContext) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "wc-pdb-"}}
		Expect(f.Create(ctx, ns)).To(Succeed())
		f.ns, f.timeout = ns.Name, pollTimeout
		DeferCleanup(func(ctx SpecContext) { Expect(f.Delete(ctx, ns)).To(Succeed()) })
	})

	It("keeps a single budget through scaling, a rollout with surge and a return from zero", func(ctx SpecContext) {
		wc := f.class(ctx, "web", map[string]string{"app": "frontend"}, false)
		dep := f.deploy(ctx, "frontend", 3)
		f.deploy(ctx, "unselected", 1)
		f.pods(ctx, "unselected", 1)
		check := func(n int) policyv1.PodDisruptionBudget {
			return f.budgets(ctx, wantBudget{wc, dep, f.pods(ctx, dep.Name, n), false})[0]
		}
		initial := check(3)
		Expect(initial.Name).To(Equal("wc-deployment-frontend"))
		// Status writes by the disruption controller change resourceVersion. Check
		// spec generation here; the controller tests count writes at the client.
		unchanged := func(n int) {
			pdb := check(n)
			Expect(pdb.UID).To(Equal(initial.UID))
			Expect(pdb.Generation).To(Equal(initial.Generation))
		}
		f.scale(ctx, dep, 5)
		unchanged(5)
		f.scale(ctx, dep, 3)
		unchanged(3)

		By("holding the rollout with three old replicas and one Ready but not yet Available replica")
		old := f.pods(ctx, dep.Name, 3)
		mustPatch("deployment", dep.Name, f.ns, `{"spec":{"minReadySeconds":180,
			"template":{"metadata":{"annotations":{"revision":"two"}}}}}`)
		unchanged(4)
		mustPatch("deployment", dep.Name, f.ns, `{"spec":{"minReadySeconds":0}}`)
		Eventually(func(g Gomega) {
			current := &appsv1.Deployment{}
			g.Expect(f.Get(ctx, client.ObjectKeyFromObject(dep), current)).To(Succeed())
			g.Expect(current.Status.ObservedGeneration).To(Equal(current.Generation))
			g.Expect(current.Status.UpdatedReplicas).To(Equal(int32(3)))
		}, pollTimeout, pollInterval).Should(Succeed())
		unchanged(3)
		for _, pod := range f.pods(ctx, dep.Name, 3) {
			Expect(pod.Annotations).To(HaveKeyWithValue("revision", "two"))
			Expect(podUIDs(old)).NotTo(ContainElement(pod.UID))
		}

		By("bringing the same workload back within the five-minute cleanup grace period")
		f.scale(ctx, dep, 0)
		unchanged(0)
		f.scale(ctx, dep, 3)
		unchanged(3)
		Expect(f.Delete(ctx, dep)).To(Succeed())
		f.budgets(ctx) // Confirmed workload deletion must not wait for the grace period.
	})

	It("rejects evictions at admission until the window opens, then protects the replacement", func(ctx SpecContext) {
		wc := f.class(ctx, "web", map[string]string{"app": "frontend"}, false)
		dep := f.deploy(ctx, "frontend", 3)
		pods := f.pods(ctx, dep.Name, 3)
		initial := f.budgets(ctx, wantBudget{wc, dep, pods, false})[0]
		err := f.evict(ctx, &pods[0])
		Expect(err).To(MatchError(SatisfyAll(ContainSubstring("admission webhook"), ContainSubstring("WorkloadClass web"))))

		mustPatch("workloadclass", wc.Name, f.ns, `{"spec":{"disruptionPolicy":{"allowedDisruptionWindows":[]}}}`)
		f.ready(ctx, wc, workloadsv1alpha1.ReadinessReady)
		Expect(f.budgets(ctx, wantBudget{wc, dep, pods, true})[0].UID).To(Equal(initial.UID))
		Eventually(func() error { return f.evict(ctx, &pods[0]) }, pollTimeout, pollInterval).Should(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(f.Get(ctx, client.ObjectKeyFromObject(&pods[0]), &corev1.Pod{}))
		}, pollTimeout, pollInterval).Should(BeTrue())
		replacements := f.pods(ctx, dep.Name, 3)
		Expect(podUIDs(replacements)).NotTo(ContainElement(pods[0].UID))
		Expect(f.budgets(ctx, wantBudget{wc, dep, replacements, true})[0].UID).To(Equal(initial.UID))
	})

	It("leases one workload to one authorized subject until the original deadline", func(ctx SpecContext) {
		exerciseWorkloadLease(ctx, f, cfg)
	})

	It("defers the entire workload to a user budget selecting just one replica", func(ctx SpecContext) {
		wc := f.class(ctx, "web", map[string]string{"app": "frontend"}, true)
		dep := f.deploy(ctx, "frontend", 3)
		pods := f.pods(ctx, dep.Name, 3)
		want := wantBudget{wc, dep, pods, true}
		f.budgets(ctx, want)
		mustPatch("pod", pods[0].Name, f.ns, `{"metadata":{"labels":{"protected":"yes"}}}`)
		user := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Name: "user", Namespace: f.ns},
			Spec: policyv1.PodDisruptionBudgetSpec{
				MinAvailable: ptr.To(intstr.FromInt32(1)),
				Selector:     &metav1.LabelSelector{MatchLabels: map[string]string{"protected": "yes"}},
			},
		}
		Expect(f.Create(ctx, user)).To(Succeed())
		Eventually(func(g Gomega) {
			list := &policyv1.PodDisruptionBudgetList{}
			g.Expect(f.List(ctx, list, client.InNamespace(f.ns))).To(Succeed())
			g.Expect(list.Items).To(HaveLen(1))
			got := list.Items[0]
			g.Expect(got.UID).To(Equal(user.UID))
			g.Expect(got.OwnerReferences).To(BeEmpty())
			g.Expect(got.Labels).To(BeEmpty())
			g.Expect(got.Spec).To(Equal(user.Spec))
			g.Expect(got.Status.ObservedGeneration).To(Equal(got.Generation))
			g.Expect(got.Status.CurrentHealthy).To(Equal(int32(1)))
			g.Expect(got.Status.DisruptionsAllowed).To(BeZero())
		}, pollTimeout, pollInterval).Should(Succeed())

		By("checking the API server rejects the eviction after the open class admits it")
		err := f.evict(ctx, &pods[0])
		Expect(apierrors.IsTooManyRequests(err)).To(BeTrue(), "eviction error: %v", err)
		Expect(err).To(MatchError(ContainSubstring("disruption budget")))
		Expect(f.Delete(ctx, user)).To(Succeed())
		f.budgets(ctx, want)
	})

	It("opens an invalid class's budget in place and garbage collects it on class deletion", func(ctx SpecContext) {
		wc := f.class(ctx, "web", map[string]string{"app": "frontend"}, false)
		dep := f.deploy(ctx, "frontend", 3)
		pods := f.pods(ctx, dep.Name, 3)
		initial := f.budgets(ctx, wantBudget{wc, dep, pods, false})[0]
		mustPatch("workloadclass", wc.Name, f.ns, `{"spec":{"disruptionPolicy":{"maxNonDisruptionDurationDays":40}}}`)
		Eventually(func(g Gomega) {
			current := &workloadsv1alpha1.WorkloadClass{}
			g.Expect(f.Get(ctx, client.ObjectKeyFromObject(wc), current)).To(Succeed())
			expectCondition(g, current, workloadsv1alpha1.ConditionTypeValidated,
				metav1.ConditionFalse, workloadsv1alpha1.ReasonValidationFailed)
		}, pollTimeout, pollInterval).Should(Succeed())
		Expect(f.budgets(ctx, wantBudget{wc, dep, pods, true})[0].UID).To(Equal(initial.UID))
		mustPatch("workloadclass", wc.Name, f.ns, `{"spec":{"disruptionPolicy":{"maxNonDisruptionDurationDays":10}}}`)
		Expect(f.budgets(ctx, wantBudget{wc, dep, pods, false})[0].UID).To(Equal(initial.UID))
		Expect(f.Delete(ctx, wc)).To(Succeed())
		f.budgets(ctx)
		Expect(podUIDs(f.pods(ctx, dep.Name, 3))).To(ConsistOf(podUIDs(pods)))
	})

	It("transfers each workload's PDB in place to a namespace-enforced class and back", func(ctx SpecContext) {
		wc := f.class(ctx, "web", map[string]string{"team": "web"}, false)
		enforced := f.class(ctx, "default", nil, true)
		frontend := f.deploy(ctx, "frontend", 3)
		backend := f.deploy(ctx, "backend", 2)
		a := wantBudget{wc, frontend, f.pods(ctx, frontend.Name, 3), false}
		b := wantBudget{wc, backend, f.pods(ctx, backend.Name, 2), false}
		initial := f.budgets(ctx, a, b)
		checkHandover := func(owner *workloadsv1alpha1.WorkloadClass, open bool) {
			a.owner, b.owner, a.open, b.open = owner, owner, open, open
			for i, pdb := range f.budgets(ctx, a, b) {
				Expect(pdb.Name).To(Equal(initial[i].Name))
				Expect(pdb.UID).To(Equal(initial[i].UID))
			}
		}
		// Start probing admission immediately; neither the webhook cache nor the
		// disruption controller is guaranteed to have observed the change yet.
		probe := func() error { return f.evict(ctx, &a.pods[0], client.DryRunAll) }
		key := workloadsv1alpha1.EnforcedWorkloadClassLabel
		mustPatch("namespace", f.ns, "", fmt.Sprintf(`{"metadata":{"labels":{"%s":"default"}}}`, key))
		Eventually(probe, pollTimeout, pollInterval).Should(Succeed())
		checkHandover(enforced, true)
		mustPatch("namespace", f.ns, "", fmt.Sprintf(`{"metadata":{"labels":{"%s":null}}}`, key))
		Eventually(probe, pollTimeout, pollInterval).Should(MatchError(ContainSubstring("WorkloadClass web")))
		checkHandover(wc, false)
	})

	It("keeps the suffixed partition when the last replica leaves the original class", func(ctx SpecContext) {
		canary := f.class(ctx, "canary", map[string]string{"tier": "canary"}, true)
		web := f.class(ctx, "web", map[string]string{"app": "frontend"}, false)
		dep := f.deploy(ctx, "frontend", 3)
		pods := f.pods(ctx, dep.Name, 3)
		base := f.budgets(ctx, wantBudget{web, dep, pods, false})[0]
		const labelCanary = `{"metadata":{"labels":{"tier":"canary"}}}`
		mustPatch("pod", pods[0].Name, f.ns, labelCanary)
		split := f.budgets(ctx, wantBudget{web, dep, pods[1:], false}, wantBudget{canary, dep, pods[:1], true})
		Expect(split[0].UID).To(Equal(base.UID))
		const partitionLabel = "workloads.x-k8s.io/partition-id"
		partition := split[1].Labels[partitionLabel]
		Expect(partition).NotTo(BeEmpty())
		Expect(split[1].Name).To(Equal(base.Name + "-" + partition))
		for _, pod := range pods[1:] {
			mustPatch("pod", pod.Name, f.ns, labelCanary)
		}
		survivor := f.budgets(ctx, wantBudget{canary, dep, pods, true})[0]
		Expect(survivor.UID).To(Equal(split[1].UID))
		Expect(survivor.Name).To(Equal(split[1].Name))
		Expect(survivor.Labels[partitionLabel]).To(Equal(partition))
	})

	It("covers all running replicas of a parallel batch/v1 Job with one budget", func(ctx SpecContext) {
		wc := f.class(ctx, "batch", map[string]string{"app": "workers"}, false)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "workers", Namespace: f.ns},
			Spec:       batchv1.JobSpec{Parallelism: ptr.To[int32](3), Template: pauseTemplate("workers")},
		}
		Expect(f.Create(ctx, job)).To(Succeed())
		pdb := f.budgets(ctx, wantBudget{wc, job, f.pods(ctx, job.Name, 3), false})[0]
		Expect(pdb.Name).To(Equal("wc-job-workers"))
	})

	It("groups backing Jobs under one JobSet", func(ctx SpecContext) {
		requireOptIn("E2E_JOBSET", "install the JobSet v1alpha2 CRD and controller on Kind before the suite")
		wc := f.class(ctx, "batch", map[string]string{"app": "workers"}, false)
		template := pauseTemplate("workers")
		pod, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&template)
		Expect(err).NotTo(HaveOccurred())
		js := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": "JobSet",
			"metadata": map[string]any{"name": "workers", "namespace": f.ns},
			"spec": map[string]any{"replicatedJobs": []any{map[string]any{
				"name": "worker", "replicas": int64(2),
				"template": map[string]any{"spec": map[string]any{
					"completions": int64(1), "parallelism": int64(1), "template": pod,
				}},
			}}},
		}}
		Expect(f.Create(ctx, js)).To(Succeed())
		pods := f.pods(ctx, "workers", 2)
		for i := range pods {
			ref := metav1.GetControllerOf(&pods[i])
			Expect(ref).NotTo(BeNil())
			Expect(ref.Kind).To(Equal("Job"))
		}
		Expect(metav1.GetControllerOf(&pods[0]).UID).NotTo(Equal(metav1.GetControllerOf(&pods[1]).UID))
		pdb := f.budgets(ctx, wantBudget{wc, js, pods, false})[0]
		Expect(pdb.Name).To(Equal("wc-jobset-workers"))
	})

	It("scales with workloads and partitions, not with replica count", func(ctx SpecContext) {
		requireOptIn("E2E_SCALE", "provide Kind capacity for 1,000 test Pods and extend the go test timeout")
		f.timeout = 10 * time.Minute // Allow time for the Kind nodes to start all 1,000 Pods.
		canary := f.class(ctx, "canary", map[string]string{"tier": "canary"}, true)
		web := f.class(ctx, "web", map[string]string{"team": "web"}, false)
		deps := make([]*appsv1.Deployment, 10)
		for i := range deps {
			deps[i] = f.deploy(ctx, fmt.Sprintf("frontend-%d", i), 1)
		}
		want := make([]wantBudget, len(deps), len(deps)+1)
		for i, dep := range deps {
			want[i] = wantBudget{web, dep, f.pods(ctx, dep.Name, 1), false}
		}
		initial := f.budgets(ctx, want...)
		for _, dep := range deps {
			f.scale(ctx, dep, 100)
		}
		for i, dep := range deps {
			want[i].pods = f.pods(ctx, dep.Name, 100)
		}
		for i, pdb := range f.budgets(ctx, want...) {
			Expect(pdb.UID).To(Equal(initial[i].UID))
		}
		first := want[0].pods[:1]
		mustPatch("pod", first[0].Name, f.ns, `{"metadata":{"labels":{"tier":"canary"}}}`)
		want[0].pods = want[0].pods[1:]
		f.budgets(ctx, append(want, wantBudget{canary, deps[0], first, true})...)
	})
})

func requireOptIn(name, prerequisite string) {
	GinkgoHelper()
	if os.Getenv(name) != "true" {
		Skip(fmt.Sprintf("%s, then set %s=true", prerequisite, name))
	}
}

type budgetFixture struct {
	client.Client
	ns      string
	timeout time.Duration
}

func (f budgetFixture) class(
	ctx context.Context, name string, match map[string]string, open bool, allowed ...workloadsv1alpha1.Subject,
) *workloadsv1alpha1.WorkloadClass {
	GinkgoHelper()
	wc := newWorkloadClass(name, match, withMaxNonDisruptionDays(10))
	wc.Namespace = f.ns
	wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow = allowed
	if match == nil {
		wc.Spec.PodSelector = nil
	}
	readiness := workloadsv1alpha1.ReadinessReady
	if !open {
		// Neither side of this overnight window can include now, even near midnight UTC.
		day := time.Now().UTC().AddDate(0, 0, 2).Weekday().String()
		wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1alpha1.DisruptionWindow{window("closed", day)}
		readiness = workloadsv1alpha1.ReadinessNotReady
	}
	Expect(f.Create(ctx, wc)).To(Succeed())
	f.ready(ctx, wc, readiness)
	return wc
}

func (f budgetFixture) ready(
	ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, want workloadsv1alpha1.MaintenanceReadiness,
) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		current := &workloadsv1alpha1.WorkloadClass{}
		g.Expect(f.Get(ctx, client.ObjectKeyFromObject(wc), current)).To(Succeed())
		expectCondition(g, current, workloadsv1alpha1.ConditionTypeValidated,
			metav1.ConditionTrue, workloadsv1alpha1.ReasonValidationPassed)
		g.Expect(current.Status.MaintenanceReadiness).To(Equal(want))
	}, pollTimeout, pollInterval).Should(Succeed())
}

func pauseTemplate(app string) corev1.PodTemplateSpec {
	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": app, "team": "web"}},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			TerminationGracePeriodSeconds: ptr.To[int64](0),
			Containers:                    []corev1.Container{{Name: "pause", Image: "registry.k8s.io/pause:3.10"}},
		},
	}
}

func (f budgetFixture) deploy(ctx context.Context, name string, n int32) *appsv1.Deployment {
	GinkgoHelper()
	return f.deployWithGrace(ctx, name, n, 0)
}

func (f budgetFixture) deployWithGrace(ctx context.Context, name string, n int32, grace int64) *appsv1.Deployment {
	GinkgoHelper()
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(n),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: pauseTemplate(name),
		},
	}
	dep.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyAlways
	dep.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To(grace)
	Expect(f.Create(ctx, dep)).To(Succeed())
	return dep
}

func (f budgetFixture) scale(ctx context.Context, dep *appsv1.Deployment, replicas int32) {
	GinkgoHelper()
	base := dep.DeepCopy()
	dep.Spec.Replicas = ptr.To(replicas)
	Expect(f.Patch(ctx, dep, client.MergeFrom(base))).To(Succeed())
}

func (f budgetFixture) evict(ctx context.Context, pod *corev1.Pod, opts ...client.SubResourceCreateOption) error {
	return f.SubResource("eviction").Create(ctx, pod, &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Name: pod.Name, Namespace: f.ns},
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}},
	}, opts...)
}

func (f budgetFixture) pods(ctx context.Context, app string, n int) []corev1.Pod {
	GinkgoHelper()
	var pods []corev1.Pod
	Eventually(func(g Gomega) {
		list := &corev1.PodList{}
		g.Expect(f.List(ctx, list, client.InNamespace(f.ns), client.MatchingLabels{"app": app})).To(Succeed())
		g.Expect(list.Items).To(HaveLen(n), "waiting for %s to have %d replicas", app, n)
		for _, pod := range list.Items {
			g.Expect(pod.DeletionTimestamp).To(BeNil(), pod.Name)
			g.Expect(slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
				return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
			})).To(BeTrue(), "Pod %s is not ready", pod.Name)
		}
		pods = list.Items
	}, f.timeout, pollInterval).Should(Succeed())
	return pods
}

func podUIDs(pods []corev1.Pod) []types.UID {
	uids := make([]types.UID, len(pods))
	for i := range pods {
		uids[i] = pods[i].UID
	}
	return uids
}

type wantBudget struct {
	owner    *workloadsv1alpha1.WorkloadClass
	workload client.Object
	pods     []corev1.Pod
	open     bool
}

// budgets checks the entire namespace, including ungoverned Pods and unexpected
// PDBs. Return objects in expectation order, independent of API list ordering.
func (f budgetFixture) budgets(ctx context.Context, want ...wantBudget) []policyv1.PodDisruptionBudget {
	GinkgoHelper()
	got := make([]policyv1.PodDisruptionBudget, len(want))
	Eventually(func(g Gomega) {
		list := &policyv1.PodDisruptionBudgetList{}
		g.Expect(f.List(ctx, list, client.InNamespace(f.ns))).To(Succeed())
		g.Expect(list.Items).To(HaveLen(len(want)))
		pods := &corev1.PodList{}
		g.Expect(f.List(ctx, pods, client.InNamespace(f.ns))).To(Succeed())
		for _, pod := range pods.Items {
			g.Expect(pod.Labels).NotTo(HaveKey("workloads.x-k8s.io/pod-uid"), pod.Name)
		}
		for i, expected := range want {
			index := slices.IndexFunc(list.Items, func(pdb policyv1.PodDisruptionBudget) bool {
				return metav1.IsControlledBy(&pdb, expected.owner) &&
					pdb.Labels["workloads.x-k8s.io/workload-uid"] == string(expected.workload.GetUID())
			})
			g.Expect(index).To(BeNumerically(">=", 0), "missing PDB for %s/%s", expected.owner.Name, expected.workload.GetName())
			got[i] = list.Items[index]
			expected.check(g, &got[i], pods.Items)
		}
	}, f.timeout, pollInterval).Should(Succeed())
	return got
}

func (w wantBudget) check(g Gomega, pdb *policyv1.PodDisruptionBudget, pods []corev1.Pod) {
	g.Expect(pdb.DeletionTimestamp).To(BeNil())
	ref := metav1.GetControllerOf(pdb)
	g.Expect(ref.Kind).To(Equal("WorkloadClass"))
	g.Expect(ref.Name).To(Equal(w.owner.Name))
	g.Expect(pdb.Labels).To(HaveKeyWithValue("workloads.x-k8s.io/managed-by", "workloadclass"))
	selector, err := metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(selector.Empty()).To(BeFalse(), "namespace-wide selector on %s", pdb.Name)
	selected := make([]types.UID, 0, len(w.pods))
	for _, pod := range pods {
		if selector.Matches(labels.Set(pod.Labels)) {
			selected = append(selected, pod.UID)
		}
	}
	g.Expect(selected).To(ConsistOf(podUIDs(w.pods)), "Pods selected by %s (%s)", pdb.Name, selector)
	minimum, allowed := int32(math.MaxInt32), int32(0)
	if w.open {
		minimum, allowed = 0, int32(len(w.pods))
	}
	g.Expect(pdb.Spec.MinAvailable).To(HaveValue(Equal(intstr.FromInt32(minimum))))
	g.Expect(pdb.Spec.MaxUnavailable).To(BeNil())
	g.Expect(pdb.Spec.UnhealthyPodEvictionPolicy).To(HaveValue(Equal(policyv1.AlwaysAllow)))
	g.Expect(pdb.Status.ObservedGeneration).To(Equal(pdb.Generation), "stale status on %s", pdb.Name)
	g.Expect(pdb.Status.ExpectedPods).To(Equal(int32(len(w.pods))))
	g.Expect(pdb.Status.CurrentHealthy).To(Equal(int32(len(w.pods))))
	g.Expect(pdb.Status.DisruptionsAllowed).To(Equal(allowed), "disruptionsAllowed for %s", pdb.Name)
}
