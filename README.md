# workload-class

A high-level Kubernetes control layer for managing workload outcomes and disruption guardrails during maintenance.

## Overview

`workload-class` provides a two-tier API under `workloads.x-k8s.io/v1alpha1` that allows platform administrators and workload owners to collaborate on managing workload disruptions during cluster maintenance:

1. **`WorkloadClassGuardrail` (Cluster-scoped)**: Defined by platform engineers to enforce cluster-wide boundaries on disruption policies (such as allowed days of the week, maximum number of maintenance windows, and maximum non-disruption duration to prevent maintenance starvation).
2. **`WorkloadClass` (Namespace-scoped)**: Defined by workload owners to declare pod disruption policies (temporal maintenance windows, minimum initial run duration, graceful termination cool-down, and outside-of-window subject exceptions) within platform guardrails.

### Pod Selection & Namespace Enforced Class Precedence

A `WorkloadClass` is resolved for a Pod using the following order of precedence:

1. **Namespace-enforced class (`workloads.x-k8s.io/enforced-class`)**: If a `Namespace` carries the `workloads.x-k8s.io/enforced-class: <workload-class-name>` label (`EnforcedWorkloadClassLabel`), that `WorkloadClass` is enforced across all Pods in the namespace, overriding its own `spec.podSelector` as well as any other `WorkloadClass` in that namespace.
2. **Pod label selector (`spec.podSelector`)**: If no namespace-enforced class is set, Pods are matched by `spec.podSelector` in the same namespace. `WorkloadClass` selectors within a namespace should be non-overlapping. Overlapping `podSelector`s are reported through the informational `PodSelectorOverlap` condition on every `WorkloadClass` involved; they don't fail validation or turn off protection. A Pod selected by more than one `WorkloadClass` is governed by the oldest of them (by `creationTimestamp`, then name).

### Relationship to Upstream `scheduling.k8s.io` `Workload`

`workloads.x-k8s.io` `WorkloadClass` and upstream `scheduling.k8s.io` `Workload` (KEP-4671) address orthogonal layers of workload management:

- **`scheduling.k8s.io` `Workload`** models a **runtime scheduling unit and pod-group topology** (such as gang scheduling constraints for batch/AI jobs and gang disruption policies that define *what unit* must be disrupted together—e.g., whether evicting a single Pod requires disrupting and recreating the entire Pod group).
- **`workloads.x-k8s.io` `WorkloadClass`** defines **operational maintenance and disruption policies** (*when* and *under what organizational guardrails* disruptions are allowed—such as recurring time-zone-aware maintenance windows, minimum initial run durations, and starvation bounds via `maxNonDisruptionDurationDays`).

The two APIs are complementary: `scheduling.k8s.io` `Workload` governs structural pod-group scheduling and gang disruption scope, while `WorkloadClass` governs temporal readiness and guardrail enforcement for maintenance disruptions.

## Scoped Guardrails & Version-Skew Safety

> **Note:** The `spec.selector`, `spec.contact`, `status.matchedWorkloadClasses`, and `SelectorSupported` API/CRD schema and shared helper utilities are defined on `main`; controller and admission webhook enforcement of scoped guardrails and `SelectorSupported` status reporting follow in subsequent PRs.

A `WorkloadClassGuardrail` applies cluster-wide when `spec.selector` is omitted. Platform teams can optionally set `spec.selector.namespaceSelector` to tighten constraints for a specific tier of namespaces without affecting other tenants, and set `spec.contact` (a team alias or shared channel) so `WorkloadClass` violation messages direct workload owners without exposing guardrail names.

- **Strictest-wins per WorkloadClass:** For each `WorkloadClass`, the controller merges only the cluster-wide guardrails plus scoped guardrails matching that class's namespace. Scoped guardrails can only tighten and never relax cluster-wide limits.
- **No `emergencyOverride` on scoped guardrails:** The CRD enforces a CEL validation rule rejecting `spec.constraints.disruption.emergencyOverride: true` whenever `spec.selector` is set (including empty `selector: {}`). Use a cluster-wide guardrail override for cluster-wide relief, or set `emergencyOverride` on individual `WorkloadClass` resources for targeted relief.
- **Locking tier namespace labels (opt-in):** In clusters where tenants can edit labels on their own namespaces, install and customize the sample `ValidatingAdmissionPolicy` in [config/samples/tier_label_validating_admission_policy.yaml](config/samples/tier_label_validating_admission_policy.yaml) so only platform administrators can modify the tier namespace label.

### Version-Skew Protection

Because `spec.selector` is an optional field on `WorkloadClassGuardrail`, CRD/controller version skew can cause a scoped guardrail to be enforced cluster-wide if the API server prunes `spec.selector` (old CRD) or an older controller ignores it. Follow these operational practices:

1. **Apply guardrails with strict server-side validation:**
   ```bash
   kubectl apply --validate=strict -f my-scoped-guardrail.yaml
   ```
   Using `--validate=strict` causes the API server to reject `spec.selector` against an older CRD instead of silently dropping the field and turning the guardrail into a cluster-wide rule.
2. **Verify `SelectorSupported=True` and its effective scope reason:**
   Inspect `status.conditions` on every scoped `WorkloadClassGuardrail` after applying:
   - `SelectorSupported=True` with `reason: Scoped` confirms the running controller understands `spec.selector` and sees the stored selector.
   - `SelectorSupported=True` with `reason: ClusterWide` on a guardrail you authored with a `selector` indicates the API server dropped `spec.selector` (old CRD).
   - Absence of the `SelectorSupported` condition indicates an older controller is running against a newer CRD and will enforce the guardrail cluster-wide.
3. **Treat stale `observedGeneration` as pending for that resource's own `spec`:**
   On any `WorkloadClassGuardrail` or `WorkloadClass`, a status condition whose `observedGeneration` lags that object's `metadata.generation` means the controller has not yet reconciled that resource's own `spec` changes. Note that `observedGeneration == metadata.generation` on a `WorkloadClass` only confirms its own `spec` was observed—editing a `WorkloadClassGuardrail` increments the guardrail's generation (not the `WorkloadClass`'s), and relabeling a `Namespace` does not increment `metadata.generation` on either resource.
4. **Downgrade warning:**
   Before downgrading the CRD or controller to a version that does not support `spec.selector`, **delete or convert all scoped `WorkloadClassGuardrail` resources**. Rolling back the CRD schema while scoped guardrails exist can strip `spec.selector` and immediately enforce those guardrails cluster-wide.

## Community, discussion, contribution, and support

Learn how to engage with the Kubernetes community on the [community page](http://kubernetes.io/community/).

You can reach the maintainers of this project at:

- [Slack channel](https://kubernetes.slack.com/messages/sig-apps)
- [Mailing List](https://groups.google.com/a/kubernetes.io/g/sig-apps)

### Code of conduct

Participation in the Kubernetes community is governed by the [Kubernetes Code of Conduct](code-of-conduct.md).
