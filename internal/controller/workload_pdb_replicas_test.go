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

package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	eventsv1 "k8s.io/api/events/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"sigs.k8s.io/workload-class/internal/utils"
)

// Use two managers and the real events.k8s.io API. A process-local channel
// could pass all single-replica tests while losing requests on the standby.
var _ = Describe("Workload PDB lease handoff between manager replicas", func() {
	It("delivers a non-leader request and retains the original deadline through failover", func() {
		scenario := newPDBScenario()
		namespace := scenario.ns.Name
		wc := scenario.class("maintenance", map[string]string{"app": "web"})
		dep := scenario.deployment("web", "web", nil, nil)
		start := func() (ctrl.Manager, func()) {
			GinkgoHelper()
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
				Controller:     config.Controller{SkipNameValidation: ptr.To(true)},
				Cache:          cache.Options{ByObject: map[client.Object]cache.ByObject{&eventsv1.Event{}: {Field: LeaseEventFilter()}}},
				LeaderElection: true, LeaderElectionID: "workload-lease-test", LeaderElectionNamespace: namespace,
				LeaderElectionReleaseOnCancel: true, LeaseDuration: ptr.To(5 * time.Second), RenewDeadline: ptr.To(3 * time.Second), RetryPeriod: ptr.To(500 * time.Millisecond),
			})
			Expect(err).NotTo(HaveOccurred())
			r := &WorkloadClassReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), EnableWorkloadPDBs: true, LeaseManagerNamespace: "workload-class-system"}
			Expect(r.SetupWithManager(mgr)).To(Succeed())
			_, err = mgr.GetCache().GetInformer(ctx, &policyv1.PodDisruptionBudget{})
			Expect(err).NotTo(HaveOccurred())
			runCtx, cancelRun := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- mgr.Start(runCtx) }()
			stopped := false
			stop := func() {
				GinkgoHelper()
				if !stopped {
					stopped = true
					cancelRun()
					Eventually(done, pdbTimeout).Should(Receive(BeNil()))
				}
			}
			DeferCleanup(stop)
			return mgr, stop
		}
		leader, stopLeader := start()
		Eventually(leader.Elected(), pdbTimeout).Should(BeClosed())
		budget := scenario.budgets(pdbPartition{dep, wc, dep.pods})[0]
		standby, _ := start()
		key := client.ObjectKeyFromObject(budget)
		Eventually(func(g Gomega) {
			b := &policyv1.PodDisruptionBudget{}
			g.Expect(standby.GetClient().Get(ctx, key, b)).To(Succeed())
			g.Expect(b.ResourceVersion).To(Equal(budget.ResourceVersion))
		}, pdbTimeout).Should(Succeed())
		Expect(standby.Elected()).NotTo(BeClosed())
		owner := wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow[0]
		request := LeaseRequester(standby.GetEventRecorder(LeaseReporter))
		request(dep.pods[0], budget, owner)
		var expiry time.Time
		Eventually(func(g Gomega) {
			b := &policyv1.PodDisruptionBudget{}
			g.Expect(standby.GetClient().Get(ctx, key, b)).To(Succeed())
			lease, active := utils.ActivePDBLease(b, time.Now())
			g.Expect(active).To(BeTrue())
			g.Expect(lease.Owner).To(Equal(owner))
			expiry = lease.Expiration
		}, pdbTimeout).Should(Succeed())
		stopLeader()
		Eventually(standby.Elected(), pdbTimeout).Should(BeClosed())
		// Force a reconcile after failover. Repair drift without extending the lease.
		current := &policyv1.PodDisruptionBudget{}
		Expect(k8sClient.Get(ctx, key, current)).To(Succeed())
		current.Spec.UnhealthyPodEvictionPolicy = nil
		Expect(k8sClient.Update(ctx, current)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, current)).To(Succeed())
			g.Expect(current.Spec.UnhealthyPodEvictionPolicy).To(HaveValue(Equal(policyv1.AlwaysAllow)))
			lease, active := utils.ActivePDBLease(current, time.Now())
			g.Expect(active).To(BeTrue())
			g.Expect(lease.Owner).To(Equal(owner))
			g.Expect(lease.Expiration).To(BeTemporally("==", expiry))
		}, pdbTimeout).Should(Succeed())
	})
})
