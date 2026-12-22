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
	"crypto/sha256"
	"fmt"
	"math"
	"strings"

	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

const (
	// WorkloadKindAnnotation and WorkloadNameAnnotation identify the selector source.
	WorkloadKindAnnotation = "workloads.x-k8s.io/workload-kind"
	WorkloadNameAnnotation = "workloads.x-k8s.io/workload-name"
	// ManagedByLabel and ManagedByValue mark budgets managed by the WorkloadClass controller.
	ManagedByLabel = "workloads.x-k8s.io/managed-by"
	ManagedByValue = "workloadclass"
	// WorkloadUIDLabel identifies the workload, not the governing WorkloadClass.
	WorkloadUIDLabel = "workloads.x-k8s.io/workload-uid"
	// PartitionIDLabel holds the persistent suffix allocated to an additional partition.
	PartitionIDLabel = "workloads.x-k8s.io/partition-id"
)

// PDBName returns a candidate budget name independent of the governing WorkloadClass.
// The resolved workload name includes the group identity for grouped workloads.
// The partition is empty for the base budget, or a short DNS label allocated once
// and retained across ownership changes. A name alone never proves ownership.
func PDBName(kind, name, partition string) string {
	base := "wc-" + strings.ToLower(kind) + "-" + name
	suffix := ""
	if partition != "" {
		// A persisted label value is not necessarily a valid DNS label.
		if len(validation.IsDNS1123Label(partition)) != 0 {
			partition = pdbNameHash(partition)
		}
		suffix = "-" + partition
	}
	if len(base)+len(suffix) <= validation.DNS1123SubdomainMaxLength {
		return base + suffix
	}

	// Keep the partition ID intact and distinguish workloads with a common prefix.
	suffix = "-" + pdbNameHash(base) + suffix
	prefix := strings.TrimRight(base[:validation.DNS1123SubdomainMaxLength-len(suffix)], "-.")
	return prefix + suffix
}

func pdbNameHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return fmt.Sprintf("%x", sum[:8])
}

// SyncPDBWithWorkloadClass applies the policy for one workload partition. The caller
// verifies ownership before updating and manages the name, namespace, partition ID
// and owner reference. Even under namespace enforcement, selector must be scoped to
// the workload, never the entire namespace.
func SyncPDBWithWorkloadClass(wc *workloadsv1alpha1.WorkloadClass, pdb *policyv1.PodDisruptionBudget, selector *metav1.LabelSelector, workloadUID types.UID) error {
	if wc == nil || pdb == nil {
		return fmt.Errorf("WorkloadClass and PDB are required")
	}
	if workloadUID == "" {
		return fmt.Errorf("workload UID is required")
	}
	if selector == nil || len(selector.MatchLabels)+len(selector.MatchExpressions) == 0 {
		return fmt.Errorf("a non-empty workload selector is required")
	}
	if _, err := metav1.LabelSelectorAsSelector(selector); err != nil {
		return fmt.Errorf("invalid workload selector: %w", err)
	}

	if pdb.Labels == nil {
		pdb.Labels = make(map[string]string)
	}
	pdb.Labels[ManagedByLabel] = ManagedByValue
	pdb.Labels[WorkloadUIDLabel] = string(workloadUID)

	// Integer minAvailable avoids depending on a scalable controller's desired
	// replica count. A rollout surge must not permit evictions while closed.
	minAvailable := intstr.FromInt32(math.MaxInt32)
	validated := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
	unprotected := validated != nil && (validated.Status == metav1.ConditionFalse || validated.Reason == workloadsv1alpha1.ReasonNoGuardrails)
	readiness := wc.Status.MaintenanceReadiness
	if unprotected || readiness == workloadsv1alpha1.ReadinessReady || readiness == workloadsv1alpha1.ReadinessOverdue {
		minAvailable = intstr.FromInt32(0)
	}

	// Always allow unready Pods to drain. Replace the spec to clear any stale
	// maxUnavailable, which is mutually exclusive with minAvailable.
	policy := policyv1.AlwaysAllow
	pdb.Spec = policyv1.PodDisruptionBudgetSpec{
		Selector:                   selector.DeepCopy(),
		MinAvailable:               &minAvailable,
		UnhealthyPodEvictionPolicy: &policy,
	}
	return nil
}

// IsManagedPDB reports whether a PDB carries both workload labels and a
// WorkloadClass controller reference. A matching name is not evidence of
// ownership. Before writing, callers must still verify the live owner and
// workload UIDs and the partition identity.
func IsManagedPDB(pdb *policyv1.PodDisruptionBudget) bool {
	if pdb == nil || pdb.Labels[ManagedByLabel] != ManagedByValue || pdb.Labels[WorkloadUIDLabel] == "" {
		return false
	}
	kind, name := pdb.Annotations[WorkloadKindAnnotation], pdb.Annotations[WorkloadNameAnnotation]
	if kind == "" || name == "" || pdb.Name != PDBName(kind, name, pdb.Labels[PartitionIDLabel]) {
		return false
	}
	owner := metav1.GetControllerOfNoCopy(pdb)
	if owner == nil || owner.Kind != "WorkloadClass" || owner.Name == "" || owner.UID == "" {
		return false
	}
	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	return err == nil && gv.Group == workloadsv1alpha1.GroupVersion.Group && gv.Version != ""
}

// UserPDBSelectors compiles user PDB selectors once for a single namespace.
// A nil policy/v1 selector matches nothing; an empty selector matches all Pods.
// The caller checks every replica against the result before partitioning a
// workload: even one match gives user PDBs precedence for the whole workload.
func UserPDBSelectors(pdbs []policyv1.PodDisruptionBudget) ([]labels.Selector, error) {
	selectors := make([]labels.Selector, 0, len(pdbs))
	for i := range pdbs {
		pdb := &pdbs[i]
		if pdb.Namespace != pdbs[0].Namespace {
			return nil, fmt.Errorf("cannot combine PDB selectors from namespaces %q and %q", pdbs[0].Namespace, pdb.Namespace)
		}
		if pdb.Spec.Selector == nil || IsManagedPDB(pdb) {
			continue
		}
		selector, err := metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
		if err != nil {
			return nil, fmt.Errorf("invalid selector for PDB %s/%s: %w", pdb.Namespace, pdb.Name, err)
		}
		selectors = append(selectors, selector)
	}
	return selectors, nil
}
