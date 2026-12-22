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
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	api "sigs.k8s.io/workload-class/api/v1alpha1"
)

const (
	// BypassOwnerAnnotation stores the allowed Subject as JSON.
	BypassOwnerAnnotation = "workloads.x-k8s.io/bypass-owner"
	// BypassExpirationAnnotation stores the exclusive RFC3339 deadline.
	BypassExpirationAnnotation = "workloads.x-k8s.io/bypass-expiration"
)

// PDBLease identifies the subject allowed to bypass a workload's closed window.
type PDBLease struct {
	Owner      api.Subject
	Expiration time.Time
}

// LeaseEligible checks the current class policy, including the subject's exact
// kind and namespace. An open window or an unvalidated class needs no lease.
func LeaseEligible(wc *api.WorkloadClass, subject api.Subject) bool {
	if wc == nil || !wc.DeletionTimestamp.IsZero() || wc.Status.MaintenanceReadiness != api.ReadinessNotReady {
		return false
	}
	validated := meta.FindStatusCondition(wc.Status.Conditions, api.ConditionTypeValidated)
	return validated != nil && validated.ObservedGeneration == wc.Generation &&
		validated.Status == metav1.ConditionTrue && validated.Reason == api.ReasonValidationPassed &&
		validLeaseOwner(subject) && slices.Contains(wc.Spec.DisruptionPolicy.AllowedDisruptionsOutsideOfWindow, subject)
}

func validLeaseOwner(owner api.Subject) bool {
	if !utf8.ValidString(owner.Name) || strings.TrimSpace(owner.Name) == "" || utf8.RuneCountInString(owner.Name) > 253 {
		return false
	}
	switch owner.Kind {
	case rbacv1.UserKind, rbacv1.GroupKind:
		return owner.Namespace == ""
	case rbacv1.ServiceAccountKind:
		return len(validation.ValidateNamespaceName(owner.Namespace, false)) == 0 &&
			len(validation.ValidateServiceAccountName(owner.Name, false)) == 0
	default:
		return false
	}
}

// parseLeaseOwner accepts only the Subject fields, each exactly once and with
// its declared spelling. Ordinary JSON unmarshaling silently accepts duplicate
// or case-insensitive keys, which could give one annotation multiple meanings.
func parseLeaseOwner(raw string) (api.Subject, bool) {
	dec := json.NewDecoder(strings.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') || !utf8.ValidString(raw) {
		return api.Subject{}, false
	}
	var owner api.Subject
	fields := map[string]*string{"kind": &owner.Kind, "name": &owner.Name, "namespace": &owner.Namespace}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return api.Subject{}, false
		}
		name, ok := key.(string)
		if !ok || fields[name] == nil {
			return api.Subject{}, false
		}
		value, err := dec.Token()
		text, ok := value.(string)
		if err != nil || !ok || text == "" {
			return api.Subject{}, false
		}
		*fields[name] = text
		delete(fields, name)
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') {
		return api.Subject{}, false
	}
	_, err := dec.Token()
	return owner, err == io.EOF && validLeaseOwner(owner)
}

// time.Parse also accepts single-digit hours, comma fractions and out-of-range
// zone offsets. Those are not RFC3339 deadlines and must not authorize a lease.
var leaseTimestamp = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]([01]\d|2[0-3]):[0-5]\d)$`)

// ActivePDBLease reads the lease, not the PDB's policy. Callers must separately
// verify that its owner remains eligible and that the PDB covers the workload.
func ActivePDBLease(pdb *policyv1.PodDisruptionBudget, now time.Time) (PDBLease, bool) {
	if !IsManagedPDB(pdb) || !pdb.DeletionTimestamp.IsZero() {
		return PDBLease{}, false
	}
	deadline := pdb.Annotations[BypassExpirationAnnotation]
	if !leaseTimestamp.MatchString(deadline) {
		return PDBLease{}, false
	}
	expiration, err := time.Parse(time.RFC3339Nano, deadline)
	if err != nil || !now.Before(expiration) {
		return PDBLease{}, false
	}
	owner, ok := parseLeaseOwner(pdb.Annotations[BypassOwnerAnnotation])
	if !ok {
		return PDBLease{}, false
	}
	return PDBLease{Owner: owner, Expiration: expiration}, true
}

// SetPDBLease prepares one update of both lease metadata and budget policy.
// The caller checks eligibility, arbitrates competing requests and persists
// the result with a resourceVersion precondition. Errors leave pdb untouched.
func SetPDBLease(pdb *policyv1.PodDisruptionBudget, owner api.Subject, expiration time.Time) error {
	if !IsManagedPDB(pdb) || !pdb.DeletionTimestamp.IsZero() {
		return fmt.Errorf("lease requires a live managed PDB")
	}
	if !validLeaseOwner(owner) {
		return fmt.Errorf("invalid lease owner")
	}
	if expiration.IsZero() {
		return fmt.Errorf("lease expiration is required")
	}
	deadline, err := expiration.UTC().MarshalText()
	if err != nil {
		return fmt.Errorf("invalid lease expiration: %w", err)
	}
	raw, err := json.Marshal(owner)
	if err != nil {
		return fmt.Errorf("marshal lease owner: %w", err)
	}
	metav1.SetMetaDataAnnotation(&pdb.ObjectMeta, BypassOwnerAnnotation, string(raw))
	metav1.SetMetaDataAnnotation(&pdb.ObjectMeta, BypassExpirationAnnotation, string(deadline))
	open := intstr.FromInt32(0)
	pdb.Spec.MinAvailable = &open
	pdb.Spec.MaxUnavailable = nil
	return nil
}

// ClearPDBLease removes only the lease metadata. The caller restores the
// current class policy in the same update, which may itself allow disruptions.
func ClearPDBLease(pdb *policyv1.PodDisruptionBudget) {
	if !IsManagedPDB(pdb) {
		return
	}
	delete(pdb.Annotations, BypassOwnerAnnotation)
	delete(pdb.Annotations, BypassExpirationAnnotation)
}
