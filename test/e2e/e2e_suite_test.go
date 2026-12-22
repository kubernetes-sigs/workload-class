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
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/test/utils"
)

var (
	// managerImage is the manager image to be built and loaded for testing.
	managerImage = "example.com/workload-class:v0.0.1"
	// shouldCleanupCertManager tracks whether cert-manager was installed by this suite.
	shouldCleanupCertManager = false

	// namespace is the namespace the controller manager is deployed in.
	namespace = "workload-class-system"
)

func init() {
	if v, ok := os.LookupEnv("IMG"); ok && v != "" {
		managerImage = v
	}
}

// TestE2E runs the e2e test suite against an isolated Kind cluster.
// The default setup requires Kind and cert-manager (used to issue the webhook serving certificate).
//
// To skip the cert-manager installation, set: CERT_MANAGER_INSTALL_SKIP=true
func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	_, _ = fmt.Fprintf(GinkgoWriter, "Starting workload-class e2e test suite\n")
	RunSpecs(t, "e2e suite")
}

var _ = BeforeSuite(func() {
	By("checking kubectl targets the isolated Kind cluster before modifying it")
	cluster := os.Getenv("KIND_CLUSTER")
	if cluster == "" {
		cluster = "kind"
	}
	current, err := utils.Run(exec.Command("kubectl", "config", "current-context"))
	Expect(err).NotTo(HaveOccurred())
	Expect(strings.TrimSpace(current)).To(Equal("kind-" + cluster))

	By("building the manager image")
	cmd := exec.Command("make", "docker-build", fmt.Sprintf("IMG=%s", managerImage))
	_, err = utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to build the manager image")

	By("loading the manager image on Kind")
	err = utils.LoadImageToKindClusterWithName(managerImage)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load the manager image into Kind")

	DeferCleanup(teardownCertManager)
	setupCertManager()

	By("creating the manager namespace")
	_, err = utils.Run(exec.Command("kubectl", "create", "ns", namespace))
	Expect(err).NotTo(HaveOccurred(), "Failed to create the manager namespace")
	DeferCleanup(func() {
		By("undeploying the controller manager")
		_, _ = utils.Run(exec.Command("make", "undeploy"))

		By("uninstalling CRDs")
		_, _ = utils.Run(exec.Command("make", "uninstall"))

		By("removing the manager namespace")
		_, _ = utils.Run(exec.Command("kubectl", "delete", "ns", namespace, "--ignore-not-found"))
	})

	By("labeling the manager namespace to enforce the restricted security policy")
	_, err = utils.Run(exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
		"pod-security.kubernetes.io/enforce=restricted"))
	Expect(err).NotTo(HaveOccurred(), "Failed to label the manager namespace")

	By("installing CRDs")
	_, err = utils.Run(exec.Command("make", "install"))
	Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

	By("deploying the controller manager")
	_, err = utils.Run(exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", managerImage)))
	Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller manager")

	By("waiting for the controller manager pods to be running")
	Eventually(func(g Gomega) {
		out, err := utils.Run(exec.Command("kubectl", "get", "pods", "-n", namespace,
			"-l", "control-plane=controller-manager",
			"-o", "jsonpath={.items[*].status.phase}"))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(strings.Fields(out)).To(HaveEach("Running"))
	}, 5*time.Minute, pollInterval).Should(Succeed())

	By("waiting for the WorkloadClassGuardrail webhook to serve requests")
	Eventually(func() error {
		_, err := apply(newGuardrail("wc-e2e-webhook-probe",
			workloadsv1alpha1.Disruption{MaxNonDisruptionDurationDays: 365}))
		return err
	}, pollTimeout, 5*time.Second).Should(Succeed())
	deleteTestGuardrails()
})

// setupCertManager installs cert-manager if needed for the webhook.
// Skips installation if CERT_MANAGER_INSTALL_SKIP=true or if it is already present.
func setupCertManager() {
	if os.Getenv("CERT_MANAGER_INSTALL_SKIP") == "true" {
		_, _ = fmt.Fprintf(GinkgoWriter, "Skipping cert-manager installation (CERT_MANAGER_INSTALL_SKIP=true)\n")
		return
	}

	By("checking if cert-manager is already installed")
	if utils.IsCertManagerCRDsInstalled() {
		_, _ = fmt.Fprintf(GinkgoWriter, "cert-manager is already installed. Skipping installation.\n")
		return
	}

	// Mark for cleanup before installation to handle interruptions and partial installs.
	shouldCleanupCertManager = true

	By("installing cert-manager")
	Expect(utils.InstallCertManager()).To(Succeed(), "Failed to install cert-manager")
}

// teardownCertManager uninstalls cert-manager if it was installed by setupCertManager.
func teardownCertManager() {
	if !shouldCleanupCertManager {
		_, _ = fmt.Fprintf(GinkgoWriter, "Skipping cert-manager cleanup (not installed by this suite)\n")
		return
	}

	By("uninstalling cert-manager")
	utils.UninstallCertManager()
}
