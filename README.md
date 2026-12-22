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

If the enforced class is missing or being deleted, no class governs the Pods; there is no selector fallback. Without enforcement, deleting classes are skipped. An omitted `podSelector` selects no Pods; `{}` selects all Pods in the namespace.

### Relationship to Upstream `scheduling.k8s.io` `Workload`

`workloads.x-k8s.io` `WorkloadClass` and upstream `scheduling.k8s.io` `Workload` (KEP-4671) address orthogonal layers of workload management:

- **`scheduling.k8s.io` `Workload`** models a **runtime scheduling unit and pod-group topology** (such as gang scheduling constraints for batch/AI jobs and gang disruption policies that define *what unit* must be disrupted together—e.g., whether evicting a single Pod requires disrupting and recreating the entire Pod group).
- **`workloads.x-k8s.io` `WorkloadClass`** defines **operational maintenance and disruption policies** (*when* and *under what organizational guardrails* disruptions are allowed—such as recurring time-zone-aware maintenance windows, minimum initial run durations, and starvation bounds via `maxNonDisruptionDurationDays`).

The two APIs are complementary: `scheduling.k8s.io` `Workload` governs structural pod-group scheduling and gang disruption scope, while `WorkloadClass` governs temporal readiness and guardrail enforcement for maintenance disruptions.

## Per-workload PodDisruptionBudgets

The default installation enables both the eviction webhook and managed PodDisruptionBudgets (PDBs). The controller creates **one PDB per workload and governing class** in a namespace, not one per replica. It uses existing selectors and never adds labels to Pods. Even a namespace-enforced class gets separate workload budgets.

### Which Pods share a budget?

- A Deployment includes its old and new ReplicaSets during a rollout. Standalone ReplicaSets, StatefulSets, DaemonSets and Jobs each form a workload.
- Jobs in a JobSet share a workload. Each LeaderWorkerSet replica group forms a separate workload. The controller uses owner references and existing group labels; neither extension is required for ordinary workloads.
- For Pods without a controller, the first available grouping wins: `jobset.sigs.k8s.io/jobset-name`, `leaderworkerset.sigs.k8s.io/group-key` (or `name` and `group-index` under that prefix), `ray.io/cluster`, `kueue.x-k8s.io/pod-group-name`, then `kueue.x-k8s.io/workload-name`.

Ungrouped bare Pods and unsupported owners get no managed PDB. The controller also skips a budget if its selector cannot isolate exactly the governed Pods, for example when two workloads share labels. Check the class's `UnmanagedWorkloads` condition for affected workloads and reasons. The eviction webhook still checks governed Pods in its scope.

**User PDBs take precedence.** If your PDB selects even one active replica, the controller removes its managed budgets for the **entire workload**, across all classes. Your PDB protects only the Pods it selects. Managed budgets return when no user PDB matches and the workload is eligible again. The controller never adopts or edits your PDB, even if its name collides with a managed name.

### When can a Pod be evicted?

| Class state | Managed PDB `minAvailable` |
| --- | --- |
| Validated with guardrails; `status.maintenanceReadiness` is `Ready` or `Overdue` | `0` (open) |
| Validated with guardrails; readiness is `NotReady`, `Unknown` or unset | `2147483647` (closed to healthy Pod evictions) |
| Validation failed or no `WorkloadClassGuardrail` exists | Open existing budgets; create none |

**Both admission and the PDB must permit eviction.** Managed budgets allow running, unready Pods to drain (`unhealthyPodEvictionPolicy: AlwaysAllow`). The webhook skips classes with `Validated=False`, but `NoGuardrails` alone does not disable it. `allowedDisruptionsOutsideOfWindow` exempts a subject from the webhook policy, not a closed PDB. Temporary bypass leases, disruption planning and migration-specific exceptions are not implemented.

The webhook checks `pods/eviction`, not direct Pod deletes. It excludes `kube-system` and the controller namespace (`workload-class-system` by default). Elsewhere it fails closed: a webhook outage can block drains even for Pods without a class. A successful lookup with no matching class allows eviction through the webhook; a lookup error does not.

### Ownership and cleanup

For Deployment `frontend`, class A owns `wc-deployment-frontend` via a controller reference. Scaling or replacing replicas does not require new budgets. If class B takes over the whole workload, the controller updates the live budget in place, preserving its name and UID and clearing any stale lease annotations.

If class C takes over a subset, it gets a separate partition such as `wc-deployment-frontend-a1b2c3d4`. The suffix stays with that partition even if the original budget disappears. A split is not atomic: Kubernetes can temporarily reject evictions while two budgets overlap. Deleting a class can also garbage-collect its budgets before another class takes ownership.

The controller waits five minutes after observing a live workload with no governed Pods before removing its budget. Returning Pods cancel the wait. Confirmed workload deletion and user PDB precedence do not wait for this timer.

### Inspect a sample

On a disposable cluster with the controller installed, apply the samples (including a cluster-wide guardrail). After reconciliation, expect one budget, `wc-deployment-test-deployment`, for all three replicas:

```sh
kubectl apply -k config/samples
kubectl scale -n sample deployment/test-deployment --replicas=3
kubectl get -n sample pdb -l workloads.x-k8s.io/managed-by=workloadclass
kubectl get -n sample workloadclass critical-batch -o yaml
```

### Upgrade and removal

Apply the updated CRDs, webhook configuration and RBAC together. Custom roles need read access to Pods, namespaces, Deployments, ReplicaSets, StatefulSets, DaemonSets and Jobs, plus read and write access to PDBs. No Pod patch permission is required. If upgrading from an experimental controller, inspect old budget selectors and ownership before enabling managed budgets. Check controller references and the `workloads.x-k8s.io/workload-uid` label rather than relying on names.

Before uninstalling, retire the classes and verify their managed budgets are gone. Keeping classes without a running controller can leave closed budgets blocking drains. Remove the eviction webhook registration before stopping its server.

## Community, discussion, contribution, and support

Learn how to engage with the Kubernetes community on the [community page](http://kubernetes.io/community/).

You can reach the maintainers of this project at:

- [Slack channel](https://kubernetes.slack.com/messages/sig-apps)
- [Mailing List](https://groups.google.com/a/kubernetes.io/g/sig-apps)

### Code of conduct

Participation in the Kubernetes community is governed by the [Kubernetes Code of Conduct](code-of-conduct.md).
