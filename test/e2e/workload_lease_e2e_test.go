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
	"encoding/json"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

const (
	leaseOwner      = "workloads.x-k8s.io/bypass-owner"
	leaseExpiration = "workloads.x-k8s.io/bypass-expiration"
)

func exerciseWorkloadLease(ctx context.Context, f budgetFixture, cfg *rest.Config) {
	GinkgoHelper()
	holder := workloadsv1alpha1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: f.ns, Name: "drainer-a"}
	other := workloadsv1alpha1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: f.ns, Name: "drainer-b"}
	a, b := leaseClients(ctx, f, cfg, holder, other)
	wc := f.class(ctx, "web", map[string]string{"team": "web"}, false, holder, other)
	const grace = 20 * time.Second
	web := f.deployWithGrace(ctx, "frontend", 3, int64(grace/time.Second))
	backend := f.deploy(ctx, "backend", 1)
	pods := f.pods(ctx, web.Name, 3)
	front := wantBudget{wc, web, pods, false}
	back := wantBudget{wc, backend, f.pods(ctx, backend.Name, 1), false}
	initial := f.budgets(ctx, front, back)

	By("checking both authorized dry-runs reach the closed PDB without acquiring a lease")
	for _, actor := range []rest.Interface{a, b} {
		Eventually(func(g Gomega) {
			err := evictOnce(ctx, actor, &pods[0], true)
			g.Expect(apierrors.IsTooManyRequests(err)).To(BeTrue(), "dry-run eviction: %v", err)
			g.Expect(err).To(MatchError(ContainSubstring("disruption budget")))
		}, pollTimeout, pollInterval).Should(Succeed())
	}
	Consistently(func(g Gomega) {
		for i := range initial {
			checkUnleased(g, ctx, f, &initial[i])
		}
	}, 3*time.Second, 250*time.Millisecond).Should(Succeed())
	events := &eventsv1.EventList{}
	Expect(f.List(ctx, events, client.InNamespace(f.ns))).To(Succeed())
	Expect(events.Items).NotTo(ContainElement(HaveField("Reason", "PDBLeaseRequested")))

	By("requesting the lease with a single real eviction and observing a retryable admission denial")
	requested := time.Now()
	err := evictOnce(ctx, a, &pods[0], false)
	Expect(apierrors.IsTooManyRequests(err)).To(BeTrue(), "first eviction: %v", err)
	Expect(err).To(MatchError(SatisfyAll(ContainSubstring("admission webhook"), ContainSubstring("lease"))))
	_, retryAfter := apierrors.SuggestsClientDelay(err)
	Expect(retryAfter).To(BeFalse(), "the client must see the 429, not transparently retry the request")

	front.open = true
	opened := f.budgets(ctx, front, back)
	Expect(opened[0].UID).To(Equal(initial[0].UID))
	var owner workloadsv1alpha1.Subject
	Expect(json.Unmarshal([]byte(opened[0].Annotations[leaseOwner]), &owner)).To(Succeed())
	Expect(owner).To(Equal(holder))
	expires := opened[0].Annotations[leaseExpiration]
	deadline, err := time.Parse(time.RFC3339Nano, expires)
	Expect(err).NotTo(HaveOccurred())
	Expect(deadline).To(BeTemporally(">=", requested.Add(grace-time.Second)))
	Expect(deadline).To(BeTemporally("<=", time.Now().Add(grace+time.Second)))

	By("rejecting the other authorized subject on a sibling even though the PDB is now open")
	Eventually(func(g Gomega) {
		err := evictOnce(ctx, b, &pods[2], false)
		g.Expect(apierrors.IsForbidden(err)).To(BeTrue(), "competing eviction: %v", err)
		g.Expect(err).To(MatchError(SatisfyAll(ContainSubstring(f.ns+"/"+holder.Name), ContainSubstring(expires))))
	}, grace/2, 250*time.Millisecond).Should(Succeed())

	By("retrying as the holder and evicting another replica under the same lease")
	for i := range 2 {
		Eventually(func() error { return evictOnce(ctx, a, &pods[i], false) }, grace/2, 250*time.Millisecond).
			Should(Succeed())
	}
	Expect(evictOnce(ctx, a, &pods[2], true)).To(Succeed(), "holder dry-run on the remaining replica")
	remaining := time.Until(deadline) - time.Second
	Expect(remaining).To(BeNumerically(">", 0))
	Consistently(func(g Gomega) {
		current := &policyv1.PodDisruptionBudget{}
		g.Expect(f.Get(ctx, client.ObjectKeyFromObject(&opened[0]), current)).To(Succeed())
		g.Expect(current.UID).To(Equal(opened[0].UID))
		g.Expect(current.Spec).To(Equal(opened[0].Spec))
		g.Expect(current.Annotations[leaseOwner]).To(Equal(opened[0].Annotations[leaseOwner]))
		g.Expect(current.Annotations[leaseExpiration]).To(Equal(expires))
		checkUnleased(g, ctx, f, &initial[1])
	}, remaining, time.Second).Should(Succeed())

	By("observing the original budget reclose on expiry without another eviction request")
	Eventually(func(g Gomega) {
		checkUnleased(g, ctx, f, &initial[0])
	}, 10*time.Second, 250*time.Millisecond).Should(Succeed())
	front.open = false
	front.pods = f.pods(ctx, web.Name, 3)
	Expect(podUIDs(front.pods)).To(ContainElement(pods[2].UID))
	for _, evicted := range pods[:2] {
		Expect(podUIDs(front.pods)).NotTo(ContainElement(evicted.UID))
	}
	f.budgets(ctx, front, back)
}

func checkUnleased(g Gomega, ctx context.Context, f budgetFixture, initial *policyv1.PodDisruptionBudget) {
	GinkgoHelper()
	current := &policyv1.PodDisruptionBudget{}
	g.Expect(f.Get(ctx, client.ObjectKeyFromObject(initial), current)).To(Succeed())
	g.Expect(current.UID).To(Equal(initial.UID))
	g.Expect(current.Spec).To(Equal(initial.Spec))
	g.Expect(current.Annotations).NotTo(HaveKey(leaseOwner))
	g.Expect(current.Annotations).NotTo(HaveKey(leaseExpiration))
	g.Expect(current.Status.ObservedGeneration).To(Equal(current.Generation))
	g.Expect(current.Status.DisruptionsAllowed).To(BeZero())
}

// Use short-lived ServiceAccounts with only the namespaced eviction permission.
// The suite deletes their namespace even if a spec fails while the lease is open.
func leaseClients(ctx context.Context, f budgetFixture, cfg *rest.Config,
	a, b workloadsv1alpha1.Subject,
) (rest.Interface, rest.Interface) {
	GinkgoHelper()
	role := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "evict", Namespace: f.ns},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""}, Resources: []string{"pods/eviction"}, Verbs: []string{"create"},
		}},
	}
	Expect(f.Create(ctx, role)).To(Succeed())
	Expect(f.Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: role.Name, Namespace: f.ns},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name},
		Subjects: []rbacv1.Subject{
			{Kind: a.Kind, Name: a.Name, Namespace: f.ns},
			{Kind: b.Kind, Name: b.Name, Namespace: f.ns},
		},
	})).To(Succeed())
	actor := func(name string) rest.Interface {
		sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.ns}}
		Expect(f.Create(ctx, sa)).To(Succeed())
		token := &authenticationv1.TokenRequest{
			Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](600)},
		}
		Expect(f.SubResource("token").Create(ctx, sa, token)).To(Succeed())
		config := rest.AnonymousClientConfig(cfg)
		config.BearerToken = token.Status.Token
		c, err := coreclient.NewForConfig(config)
		Expect(err).NotTo(HaveOccurred())
		return c.RESTClient()
	}
	return actor(a.Name), actor(b.Name)
}

// Disable client-go retries so the test observes the first 429, not a later successful eviction.
func evictOnce(ctx context.Context, actor rest.Interface, pod *corev1.Pod, dryRun bool) error {
	req := actor.Post().Namespace(pod.Namespace).Resource("pods").Name(pod.Name).SubResource("eviction").MaxRetries(0)
	if dryRun {
		req.Param("dryRun", metav1.DryRunAll)
	}
	return req.Body(&policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}},
	}).Do(ctx).Error()
}
