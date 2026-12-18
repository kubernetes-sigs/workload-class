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

package v1alpha1

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	"sigs.k8s.io/yaml"
)

// TestPodPlacementWebhookFailsOpen checks the generated webhook configuration: the Pod placement webhook intercepts
// every Pod creation in the namespaces it covers, so an unavailable or slow webhook must not block Pod creation.
func TestPodPlacementWebhookFailsOpen(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "config", "webhook", "manifests.yaml"))
	if err != nil {
		t.Fatalf("Failed to read webhook manifests: %v", err)
	}

	var found bool
	for doc := range bytes.SplitSeq(data, []byte("\n---")) {
		cfg := &admissionregistrationv1.MutatingWebhookConfiguration{}
		if err := yaml.Unmarshal(doc, cfg); err != nil {
			t.Fatalf("Failed to parse webhook manifest: %v", err)
		}
		if cfg.Kind != "MutatingWebhookConfiguration" {
			continue
		}
		for _, w := range cfg.Webhooks {
			if w.Name != "mpod-v1.kb.io" {
				continue
			}
			found = true
			if w.FailurePolicy == nil || *w.FailurePolicy != admissionregistrationv1.Ignore {
				t.Errorf("Pod placement webhook failurePolicy = %v, want Ignore", w.FailurePolicy)
			}
			if w.TimeoutSeconds == nil || *w.TimeoutSeconds > 5 {
				t.Errorf("Pod placement webhook timeoutSeconds = %v, want at most 5", w.TimeoutSeconds)
			}
		}
	}
	if !found {
		t.Fatal("Pod placement webhook mpod-v1.kb.io not found in config/webhook/manifests.yaml")
	}
}
