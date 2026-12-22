# workload-class

A high-level Kubernetes control layer for managing workload outcomes and disruption guardrails during maintenance.

## Overview

`workload-class` provides a two-tier API under `workloads.x-k8s.io/v1alpha1` that allows platform administrators and workload owners to collaborate on managing workload disruptions during cluster maintenance:

1. **`WorkloadClassGuardrail` (Cluster-scoped)**: Defined by platform engineers to enforce cluster-wide boundaries on disruption policies (such as allowed days of the week, maximum number of maintenance windows, and maximum non-disruption duration to prevent maintenance starvation).
2. **`WorkloadClass` (Namespace-scoped)**: Defined by workload owners to declare pod disruption policies (temporal maintenance windows, minimum initial run duration, graceful termination cool-down, and outside-of-window subject exceptions) within platform guardrails.

A `WorkloadClass` can also place its Pods on Spot capacity through placement plugins, with guardrails under `spec.constraints.placement` (see [Spot Placement](#spot-placement)).

### Pod Selection & Namespace Enforced Class Precedence

A `WorkloadClass` is resolved for a Pod using the following order of precedence:

1. **Namespace-enforced class (`workloads.x-k8s.io/enforced-class`)**: If a `Namespace` carries the `workloads.x-k8s.io/enforced-class: <workload-class-name>` label (`EnforcedWorkloadClassLabel`), that `WorkloadClass` is enforced across all Pods in the namespace, overriding its own `spec.podSelector` as well as any other `WorkloadClass` in that namespace.
2. **Pod label selector (`spec.podSelector`)**: If no namespace-enforced class is set, Pods are matched by `spec.podSelector` in the same namespace. `WorkloadClass` selectors within a namespace should be non-overlapping. Overlapping `podSelector`s are reported through the informational `PodSelectorOverlap` condition on every `WorkloadClass` involved; they don't fail validation or turn off protection. A Pod selected by more than one `WorkloadClass` is governed by the oldest of them (by `creationTimestamp`, then name).

### Relationship to Upstream `scheduling.k8s.io` `Workload`

`workloads.x-k8s.io` `WorkloadClass` and upstream `scheduling.k8s.io` `Workload` (KEP-4671) address orthogonal layers of workload management:

- **`scheduling.k8s.io` `Workload`** models a **runtime scheduling unit and pod-group topology** (such as gang scheduling constraints for batch/AI jobs and gang disruption policies that define *what unit* must be disrupted together—e.g., whether evicting a single Pod requires disrupting and recreating the entire Pod group).
- **`workloads.x-k8s.io` `WorkloadClass`** defines **operational maintenance and disruption policies** (*when* and *under what organizational guardrails* disruptions are allowed—such as recurring time-zone-aware maintenance windows, minimum initial run durations, and starvation bounds via `maxNonDisruptionDurationDays`).

The two APIs are complementary: `scheduling.k8s.io` `Workload` governs structural pod-group scheduling and gang disruption scope, while `WorkloadClass` governs temporal readiness and guardrail enforcement for maintenance disruptions.

## Spot Placement

WorkloadClass can also place a workload's Pods on Spot (preemptible) capacity, fall back to On-Demand capacity during a Spot stockout, and move Pods back to Spot once capacity returns. Spot placement is built as a **plugin architecture**: the core WorkloadClass API carries only cloud-agnostic intent, and provider-specific behavior lives in placement plugins. This repository ships the first plugin, `gke-spot-placement`, for [GKE Spot VMs](https://cloud.google.com/kubernetes-engine/docs/concepts/spot-vms).

### Plugin Architecture

**Provider-agnostic intent.** A workload owner describes *what* they want in `WorkloadClass.spec.capacityStrategy`: whether to use Spot, what share of Pods should run on Spot, and whether to wait or fall back to On-Demand during a stockout. None of these fields mention machine types, node labels, or a cloud provider. The same `capacityStrategy` works whether the cluster runs on GKE, another cloud, or on-premises.

**Provider-specific profiles.** *How* to realize that intent on a given platform lives in a separate infrastructure profile resource defined and owned by a plugin, such as `GKESpotPlacementPolicy` for GKE. The `WorkloadClass` points at the profile with `spec.infrastructureProfileRef` (`group`, `kind`, `name`). The `kind` selects the plugin, and the plugin owns everything provider-specific: node labels, compute classes, machine families, capacity signals, and reversion mechanics. Platform teams can publish a few standard profiles and let many WorkloadClasses reference them. Moving a workload to another provider means changing only the `infrastructureProfileRef`, not the `capacityStrategy`.

```mermaid
flowchart LR
  WC["WorkloadClass<br/>capacityStrategy (portable)"] -- infrastructureProfileRef --> P["Infrastructure profile<br/>e.g. GKESpotPlacementPolicy"]
  G["WorkloadClassGuardrail<br/>constraints.placement[name]"] -.-> PL
  P --> PL["Placement plugin<br/>e.g. gke-spot-placement"]
  PL -- "PlacementPluginAttached, InFallback" --> WC
  PL -- "mutates Pods, evicts for reversion" --> Pods["Workload Pods"]
```

**Plugin contract.** The core WorkloadClass controller has no provider-specific logic: no node labels, capacity signals, or evictions. It coordinates with plugins through `WorkloadClass.status.conditions`, and each controller writes only the conditions it owns:

| Step | Core WorkloadClass controller | Placement plugin |
| --- | --- | --- |
| Attach | Sees `infrastructureProfileRef`, sets `PlacementPluginAttached=False` (`PluginPending`), and holds `PlacementValidated=False` until a plugin attaches. Disruption validation (`Validated`) is not affected. | Resolves the referenced profile, validates it against its guardrail constraints, and sets `PlacementPluginAttached=True` (`ProfileResolved`) or `False` (`PluginResolutionFailed`). |
| Place Pods | Not involved. | Its webhook mutates new Pods of WorkloadClasses that reference its profile kind, and ignores the rest. |
| Runtime | Keeps validating the disruption policy. | Watches provider capacity signals, reports `InFallback`, and runs reversion. |
| Guardrails | Owns `spec.constraints.disruption`. Only checks that each `spec.constraints.placement` entry has a name and that its `parameters` are a JSON object. | Defines and validates the schema of `parameters` in the entry with its name, e.g. `gke-spot-placement`. |

If a WorkloadClass references a profile kind for which no plugin is installed, or a profile that doesn't exist, it stays in `PluginPending` or `PluginResolutionFailed`. Its Pods are then admitted unchanged rather than placed without the profile's rules.

> **NOTE:** Because `capacityStrategy` is portable, the core controller validates it against the portable limits in the `gke-spot-placement` guardrail entry: `enforcementMode`, `minSpotRatio`, and `allowFallbackToOnDemand`.

### The `gke-spot-placement` Plugin

The GKE plugin runs in the same controller manager as the core controller. It is responsible for WorkloadClasses that have a `capacityStrategy` and either reference a `GKESpotPlacementPolicy` or have no `infrastructureProfileRef` at all (in that case GKE defaults apply). Its resources:

| Resource | Scope | Owner | Purpose |
| --- | --- | --- | --- |
| `WorkloadClass` (`spec.capacityStrategy`) | Namespaced | Workload Owner | Portable intent: Spot vs. On-Demand, target Spot percentage, and what to do during a stockout. |
| `GKESpotPlacementPolicy` | Cluster | Platform Engineer | GKE infrastructure profile: Custom Compute Class, allowed fallback machine families, fallback reservation, and reversion behavior. One policy can be shared by many WorkloadClasses. |
| `WorkloadClassGuardrail` (`spec.constraints.placement`) | Cluster | Platform Engineer | Limits on what WorkloadClasses and policies may request, in the `gke-spot-placement` entry. |

Its components:

1. **`GKESpotPlacementPolicyReconciler`** validates each `GKESpotPlacementPolicy` against the guardrails and attaches it to the WorkloadClasses that reference it (`PlacementPluginAttached`).
2. A **mutating Pod webhook** (`/mutate-pod-placement`) runs when a Pod is created. It finds the Pod's best-matching WorkloadClass and adds Spot or On-Demand scheduling constraints. It acts whenever `PlacementValidated=True` (and `PlacementPluginAttached=True` when it references a policy) for the current generation, even if `Validated=False` because of a disruption validation failure. Otherwise it admits the Pod unchanged.
3. **`GKESpotPlacementReconciler`** watches the workload's Pods and the cluster autoscaler status (`kube-system/cluster-autoscaler-status`). It sets the `InFallback` condition when Spot-targeted Pods are running on On-Demand nodes, and runs reversion when Spot capacity returns.

### 1. Platform Engineer: Add Spot constraints to a Guardrail

Spot constraints go under `spec.constraints.placement`, next to `spec.constraints.disruption`, in an entry named `gke-spot-placement`:

```yaml
apiVersion: workloads.x-k8s.io/v1alpha1
kind: WorkloadClassGuardrail
metadata:
  name: default
spec:
  constraints:
    disruption:
      daysOfWeek:
        - Saturday
        - Sunday
      maxAllowedWindows: 2
      maxNonDisruptionDurationDays: 30
    placement:
      - name: gke-spot-placement
        parameters:
          enforcementMode: Allowed      # Allowed | Required | Forbidden
          minSpotRatio: "50%"
          fallback:
            allowFallbackToOnDemand: true
            maxFallbackRatio: "25%"     # or an absolute Pod count, e.g. 5
          reversion:
            requiredReversionAction: Active
            maxFallbackDuration: 12h
```

| Parameter | Effect (if omitted: no restriction) |
| --- | --- |
| `enforcementMode` | `Required`: WorkloadClasses must set a `capacityStrategy` with `type: Spot` and a non-zero `spotRatio`. `Forbidden`: WorkloadClasses can't use `type: Spot`, and GKESpotPlacementPolicies fail validation. `Allowed` (default): no restriction. |
| `minSpotRatio` | Minimum `spotRatio` a Spot WorkloadClass may set. |
| `fallback.allowFallbackToOnDemand` | `false` rejects WorkloadClasses with `action: FallbackToOnDemand`. |
| `fallback.maxFallbackRatio` | Caps how many of a WorkloadClass's Pods may run on On-Demand fallback at the same time, as a percentage or a Pod count. When a stockout hits the cap, new Pods are placed on Spot only and stay `Pending` (the WorkloadClass gets a `FallbackBudgetExhausted` event). `0` / `"0%"` disallows fallback. |
| `reversion.requiredReversionAction` | GKESpotPlacementPolicies must use this reversion action. |
| `reversion.maxFallbackDuration` | Upper bound on how long any Pod may stay on fallback. Once a Pod passes it and Spot capacity is available, the Pod is evicted under `Active` or `Lazy` reversion, regardless of `spotRatio`. Policies with reversion `None`, or with `minDurationOnFallback` above this value, fail validation. |

When several guardrails exist, the most restrictive value wins. The guardrail webhook rejects invalid or contradictory parameters, such as unknown fields, `enforcementMode: Forbidden` with a non-zero `minSpotRatio`, or `requiredReversionAction: None` with `maxFallbackDuration`.

### 2. Platform Engineer: Define a GKESpotPlacementPolicy

```yaml
apiVersion: workloads.x-k8s.io/v1alpha1
kind: GKESpotPlacementPolicy
metadata:
  name: gke-t2d-spot            # cluster-scoped
spec:
  customComputeClass: t2d-standard          # optional
  # fallbackAllowedMachineFamilies: ["n2d", "e2"]  # optional; mutually exclusive with customComputeClass
  fallbackReservation:          # optional
    name: ml-a3-reservation
    project: shared-host-project  # optional, for a shared reservation
  reversion:
    action: Active              # Active | Lazy | None (default)
    minDurationOnFallback: 15m  # optional, Active only
```

| Field | Effect |
| --- | --- |
| `customComputeClass` | Targets Spot Pods at this GKE Custom Compute Class, unless the Pod already selects one: adds the `cloud.google.com/compute-class` nodeSelector and the matching `cloud.google.com/compute-class=<name>:NoSchedule` toleration, and uses `cloud.google.com/gke-provisioning` instead of `cloud.google.com/gke-spot` for Spot affinity (see [Pod Mutations](#pod-mutations)). Mutually exclusive with `fallbackAllowedMachineFamilies`. |
| `fallbackAllowedMachineFamilies` | During fallback, restricts On-Demand nodes to these `cloud.google.com/machine-family` values. Spot nodes of any family remain allowed. Mutually exclusive with `customComputeClass` (the CRD rejects setting both). |
| `fallbackReservation` | During fallback, prefers nodes consuming this specific GCE reservation (`name`, and `project` for a shared reservation) before plain On-Demand nodes. Pods running on matching reservation nodes are prepaid capacity: they don't count as On-Demand fallback and are never evicted by reversion. |
| `reversion.action` | What happens to fallback Pods once Spot capacity returns (see [Fallback and Reversion](#fallback-and-reversion)). Default: `None`. |
| `reversion.minDurationOnFallback` | Minimum time a Pod must run on fallback before Active reversion evicts it. When omitted, a **5m** floor applies so a wrong capacity signal can't evict the same Pod in a loop. Set `0s` to opt out. Values above `0s` require `action: Active`. |

Check the policy with `kubectl get gkespotpolicy`. The `Validated` column shows whether the policy satisfies the guardrails.

### 3. Workload Owner: Add a Capacity Strategy to a WorkloadClass

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: spot-sample             # no workloads.x-k8s.io/enforced-class label, so podSelector applies
---
apiVersion: workloads.x-k8s.io/v1alpha1
kind: WorkloadClass
metadata:
  name: checkout-service
  namespace: spot-sample
spec:
  podSelector:
    matchLabels:
      app: checkout-service
  disruptionPolicy:
    allowedDisruptionWindows:
      - name: "weekend-maintenance"
        daysOfWeek:
          - Saturday
          - Sunday
        startTime: "02:00"
        endTime: "06:00"
        timeZone: "America/New_York"
    maxNonDisruptionDurationDays: 7
  capacityStrategy:
    type: Spot                  # Spot (default) | OnDemand
    spotRatio: "80%"            # default "100%"
    action: FallbackToOnDemand  # Fail (default) | FallbackToOnDemand
  infrastructureProfileRef:
    group: workloads.x-k8s.io   # optional, defaults to workloads.x-k8s.io
    kind: GKESpotPlacementPolicy
    name: gke-t2d-spot
```

| Field | Effect |
| --- | --- |
| `capacityStrategy.type` | `Spot` targets Spot capacity. `OnDemand` places every Pod on On-Demand nodes, letting a workload opt out of Spot. |
| `capacityStrategy.spotRatio` | Target share of Pods on Spot (integer percentage). New Pods go to Spot until the Spot share reaches the target, and the rest go On-Demand. For example, at `80%`, 4 of 5 Pods go to Spot. |
| `capacityStrategy.action` | `Fail`: Spot-targeted Pods can only run on Spot nodes and stay `Pending` during a stockout. `FallbackToOnDemand`: Spot-targeted Pods prefer Spot but can schedule on On-Demand nodes when Spot is unavailable. |
| `infrastructureProfileRef` | Optional. References a `GKESpotPlacementPolicy`. Without it, the `capacityStrategy` is applied with GKE defaults: no compute class, no machine-family restriction, and Lazy reversion. A reference to a different profile kind is left to that profile's plugin. |

Opting a single workload out of Spot (rejected if a guardrail sets `enforcementMode: Required`):

```yaml
apiVersion: workloads.x-k8s.io/v1alpha1
kind: WorkloadClass
metadata:
  name: payments-ledger
  namespace: spot-sample
spec:
  podSelector:
    matchLabels:
      app: payments-ledger
  capacityStrategy:
    type: OnDemand
```

### Pod Mutations

For each new Pod, the webhook picks a target and adds:

| Target | Mutation |
| --- | --- |
| Spot, `action: Fail` | Toleration `cloud.google.com/gke-spot=true:NoSchedule` and nodeSelector `cloud.google.com/gke-spot: "true"`. With a compute class (from `customComputeClass`, or already on the Pod): the `cloud.google.com/compute-class` nodeSelector and `cloud.google.com/compute-class=<name>:NoSchedule` toleration, and a required node affinity `cloud.google.com/gke-provisioning In [spot]` instead of the `gke-spot` nodeSelector. |
| Spot, `action: FallbackToOnDemand` | The Spot toleration and a preferred node affinity (weight 100) for `cloud.google.com/gke-spot In [true]` (`cloud.google.com/gke-provisioning In [spot]` with a compute class, plus the compute class nodeSelector and toleration). If `fallbackReservation` is set, a preferred node affinity (weight 50) for non-Spot nodes of that reservation (`cloud.google.com/reservation-affinity`, `cloud.google.com/reservation-name`, and `cloud.google.com/reservation-project` if set), so fallback prefers the reservation over plain On-Demand nodes. If `fallbackAllowedMachineFamilies` is set, a required node affinity that allows Spot nodes OR On-Demand nodes of those families. |
| On-Demand | Required node affinity `cloud.google.com/gke-spot DoesNotExist` (`cloud.google.com/gke-provisioning NotIn [spot]` if the Pod already selects a compute class), with any Spot nodeSelector and toleration removed. On-Demand Pods never get the policy's compute class. |

The Pod's existing required node affinity is preserved: the webhook ANDs its terms with the existing ones rather than replacing them.

### Status and Readiness

```sh
kubectl get workloadclass checkout-service -n spot-sample \
  -o custom-columns='NAME:.metadata.name,PLACEMENT:.status.conditions[?(@.type=="PlacementValidated")].status,ATTACHED:.status.conditions[?(@.type=="PlacementPluginAttached")].status,FALLBACK:.status.conditions[?(@.type=="InFallback")].status'
```

| Condition | Meaning |
| --- | --- |
| `PlacementValidated` | `True` when `spec.capacityStrategy` passes the placement guardrails and, if `infrastructureProfileRef` is set, the plugin has attached. Set only when `capacityStrategy` or `infrastructureProfileRef` is configured, or when a guardrail requires a `capacityStrategy`. Gates Pod placement webhook mutation and `InFallback` tracking. It is independent of `Validated`: a placement or plugin failure never fails `Validated`, and a disruption failure never stops Pod placement. `podSelector` overlap doesn't affect it. |
| `PlacementPluginAttached` | `True` (`ProfileResolved`) once the referenced policy exists and passes the guardrails. `False` with `PluginPending` (no plugin controller has attached it for the current generation yet) or `PluginResolutionFailed` (policy not found or invalid). Not set when there is no `infrastructureProfileRef`. |
| `InFallback` | `True` (`FallbackActive`) while any Spot-targeted Pod is running on an On-Demand node. Pods placed On-Demand on purpose to meet `spotRatio` don't count. |

`Validated` keeps its meaning: it reports only the disruption policy against the disruption guardrails. It also gates Spot reversion evictions.

If the WorkloadClass isn't ready, `kubectl describe workloadclass checkout-service -n spot-sample` shows the guardrail violation or policy problem in the condition message.

### Fallback and Reversion

When `action: FallbackToOnDemand` is set and Spot capacity runs out, Spot-targeted Pods land on On-Demand nodes and the WorkloadClass reports `InFallback=True`. Once Spot capacity is available again (a Spot node group in `cluster-autoscaler-status` is healthy and not in backoff), the policy's `reversion.action` decides what happens to those fallback Pods:

| Action | Behavior |
| --- | --- |
| `Active` | Evicts fallback Pods (oldest first) that have been on fallback for at least `minDurationOnFallback`, until the Spot share reaches `spotRatio` again. Their controllers recreate them, and the webhook targets Spot. |
| `Lazy` | Leaves running fallback Pods alone. New or recreated Pods target Spot again. |
| `None` (default) | Once a workload falls back, all new and recreated Pods are placed On-Demand. Guardrail `maxFallbackRatio` doesn't apply, so the workload isn't left split between On-Demand Pods and `Pending` Spot Pods. |

Reversion evictions go through the Eviction API, so they respect PodDisruptionBudgets and the WorkloadClass's `disruptionPolicy` wherever a PodDisruptionBudget or the disruption webhook enforces it. Reversion evictions pause while `Validated=False`, while `InFallback` status tracking continues whenever `PlacementValidated=True`. When an eviction is rejected outside an allowed disruption window, evictions wait for the next window; that deferral relies on a PodDisruptionBudget or the disruption webhook rejecting the eviction, and neither a WorkloadClass-managed PodDisruptionBudget nor the disruption webhook is enforced in this repository yet. Pods without a controller owner, and Pods on matching `fallbackReservation` nodes, are never evicted. A guardrail `maxFallbackDuration` applies under `Active` and `Lazy`: past that limit, a fallback Pod is evicted even if the `spotRatio` target is already met.

### Try It Out

After applying the guardrail, policy, and WorkloadClass above (the WorkloadClass manifest also creates the `spot-sample` namespace), create a Deployment whose Pods match the selector and inspect the scheduling constraints the webhook added:

```sh
kubectl create deployment checkout-service -n spot-sample --image=registry.k8s.io/pause:3.9 --replicas=5
kubectl get pods -n spot-sample -l app=checkout-service \
  -o custom-columns='NAME:.metadata.name,NODE:.spec.nodeName,SELECTOR:.spec.nodeSelector,TOLERATIONS:.spec.tolerations[*].key'
kubectl get pod -n spot-sample -l app=checkout-service -o jsonpath='{.items[0].spec.affinity.nodeAffinity}'
```

> **NOTE:** `kubectl create deployment` labels the Pods `app=checkout-service`, which matches the WorkloadClass selector. Pods in `kube-system`, `cert-manager`, and `workload-class-system` are never mutated. The cluster needs a Spot node pool (or a compute class that provisions Spot nodes) for Spot-targeted Pods to schedule.


## Community, discussion, contribution, and support

Learn how to engage with the Kubernetes community on the [community page](http://kubernetes.io/community/).

You can reach the maintainers of this project at:

- [Slack channel](https://kubernetes.slack.com/messages/sig-apps)
- [Mailing List](https://groups.google.com/a/kubernetes.io/g/sig-apps)

### Code of conduct

Participation in the Kubernetes community is governed by the [Kubernetes Code of Conduct](code-of-conduct.md).
