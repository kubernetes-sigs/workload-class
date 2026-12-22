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
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	api "sigs.k8s.io/workload-class/api/v1alpha1"
	"sigs.k8s.io/workload-class/internal/utils"
)

const (
	workloadKindKey    = utils.WorkloadKindAnnotation
	workloadNameKey    = utils.WorkloadNameAnnotation
	unmanagedCondition = "UnmanagedWorkloads"
)

// A single queue key per namespace serializes the choice of partition names
// across classes. Readiness remains on its own queue and owns its own timer.
// +kubebuilder:rbac:groups=apps,resources=deployments;replicasets;statefulsets;daemonsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=workloadclasses/finalizers,verbs=update

func (r *WorkloadClassReconciler) setupBudgets(mgr ctrl.Manager) error {
	r.APIReader = mgr.GetAPIReader()
	enqueue := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		ns := obj.GetNamespace()
		if _, ok := obj.(*corev1.Namespace); ok {
			ns = obj.GetName()
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: ns}}}
	})
	changed := predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		a, b := e.ObjectOld, e.ObjectNew
		return a.GetGeneration() != b.GetGeneration() || a.GetDeletionTimestamp().IsZero() != b.GetDeletionTimestamp().IsZero() ||
			!maps.Equal(a.GetLabels(), b.GetLabels()) || !maps.Equal(a.GetAnnotations(), b.GetAnnotations()) ||
			!equality.Semantic.DeepEqual(a.GetOwnerReferences(), b.GetOwnerReferences())
	}}
	b := ctrl.NewControllerManagedBy(mgr).Named("workload-pdb").
		Watches(&api.WorkloadClass{}, enqueue).
		Watches(&corev1.Namespace{}, enqueue, builder.WithPredicates(enforcedClassLabelChangedPredicate())).
		Watches(&corev1.Pod{}, enqueue, builder.WithPredicates(predicate.Or(podReadinessPredicate(), predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
			return !equality.Semantic.DeepEqual(e.ObjectOld.GetOwnerReferences(), e.ObjectNew.GetOwnerReferences())
		}}))).
		Watches(&policyv1.PodDisruptionBudget{}, enqueue, builder.WithPredicates(changed))
	for _, obj := range []client.Object{&appsv1.Deployment{}, &appsv1.ReplicaSet{}, &appsv1.DaemonSet{}, &appsv1.StatefulSet{}, &batchv1.Job{}} {
		b.Watches(obj, enqueue, builder.WithPredicates(changed))
	}
	if r.LeaseManagerNamespace != "" {
		b.Watches(&eventsv1.Event{}, enqueue, builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			e := obj.(*eventsv1.Event)
			return e.Reason == LeaseRequestReason && e.ReportingController == LeaseReporter && r.leasesEnabled(e.Namespace)
		})))
	}
	return b.Complete(reconcile.Func(r.reconcileBudgets))
}

// Replica groups of one LeaderWorkerSet have the same UID but distinct names.
type workloadID struct {
	kind, name string
	uid        types.UID
}
type budgetKey struct {
	workloadID
	class types.UID
}
type budgetTarget struct {
	wc       *api.WorkloadClass
	selector *metav1.LabelSelector
	create   bool
}
type budgetPlan struct {
	hints         leaseHints
	leaseDeadline time.Time
	grace         map[workloadID]int64
	governed      map[types.UID]budgetKey
	partitions    map[workloadID]int
	members       memberIndex
	userSelectors []labels.Selector
	desired       map[budgetKey]budgetTarget
	skipped       map[types.UID]map[string]bool
	active        map[workloadID]bool
	existing      map[workloadID][]*policyv1.PodDisruptionBudget
	names         map[string]bool
}

func (r *WorkloadClassReconciler) reconcileBudgets(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ns := req.Name
	var classes api.WorkloadClassList
	if err := r.List(ctx, &classes, client.InNamespace(ns)); err != nil {
		return ctrl.Result{}, err
	}
	if len(classes.Items) == 0 {
		return ctrl.Result{}, nil
	}
	var budgets policyv1.PodDisruptionBudgetList
	if err := r.List(ctx, &budgets, client.InNamespace(ns)); err != nil {
		return ctrl.Result{}, err
	}
	// A status event will requeue us. Don't hand off a budget using stale policy.
	for i := range classes.Items {
		wc := &classes.Items[i]
		cond := meta.FindStatusCondition(wc.Status.Conditions, api.ConditionTypeValidated)
		if wc.DeletionTimestamp.IsZero() && (cond == nil || cond.ObservedGeneration != wc.Generation) {
			return r.expireWhilePending(ctx, classes.Items, budgets.Items)
		}
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(ns)); err != nil {
		return ctrl.Result{}, err
	}
	userSelectors, err := utils.UserPDBSelectors(budgets.Items)
	if err != nil {
		return ctrl.Result{}, err
	}
	plan := newBudgetPlan(budgets.Items)
	plan.userSelectors = userSelectors
	if err := r.planBudgets(ctx, ns, plan, classes.Items, pods.Items); err != nil {
		return ctrl.Result{}, err
	}
	// A failed Event list must not delay release of an existing lease.
	hints, hintErr := r.readLeaseHints(ctx, ns)
	plan.hints = hints
	delay, err := r.applyBudgets(ctx, plan)
	if err != nil {
		return ctrl.Result{}, err
	}
	for i := range classes.Items {
		wc := &classes.Items[i]
		if wc.DeletionTimestamp.IsZero() {
			if err := r.reportCoverage(ctx, wc, plan.skipped[wc.UID]); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	if hintErr != nil {
		return ctrl.Result{}, hintErr
	}
	if !plan.leaseDeadline.IsZero() {
		delay = minPositiveDuration(delay, max(time.Nanosecond, plan.leaseDeadline.Sub(r.now())))
	}
	return ctrl.Result{RequeueAfter: delay}, nil
}

func newBudgetPlan(budgets []policyv1.PodDisruptionBudget) *budgetPlan {
	p := &budgetPlan{
		grace:    make(map[workloadID]int64),
		governed: make(map[types.UID]budgetKey),
		desired:  map[budgetKey]budgetTarget{},
		active:   map[workloadID]bool{},
		skipped:  map[types.UID]map[string]bool{},
		existing: map[workloadID][]*policyv1.PodDisruptionBudget{},
		names:    map[string]bool{},
	}
	for i := range budgets {
		b := &budgets[i]
		p.names[b.Name] = true
		if !utils.IsManagedPDB(b) || !b.DeletionTimestamp.IsZero() {
			continue
		}
		id := workloadID{b.Annotations[workloadKindKey], b.Annotations[workloadNameKey], types.UID(b.Labels[utils.WorkloadUIDLabel])}

		p.existing[id] = append(p.existing[id], b)
	}
	return p
}

func (p *budgetPlan) skip(wc *api.WorkloadClass, reason string) {
	if p.skipped[wc.UID] == nil {
		p.skipped[wc.UID] = map[string]bool{}
	}
	p.skipped[wc.UID][reason] = true
}

func (r *WorkloadClassReconciler) reportCoverage(ctx context.Context, wc *api.WorkloadClass, skipped map[string]bool) error {
	c := metav1.Condition{Type: unmanagedCondition, ObservedGeneration: wc.Generation, Status: metav1.ConditionFalse, Reason: "AllWorkloadsCovered", Message: "No workloads skipped"}
	if len(skipped) > 0 {
		names := slices.Sorted(maps.Keys(skipped))
		c.Status = metav1.ConditionTrue
		c.Reason = "CoverageSkipped"
		c.Message = fmt.Sprintf("Skipped %d: %s", len(names), strings.Join(names[:min(len(names), 5)], ", "))
	}
	before := wc.DeepCopy()
	if !meta.SetStatusCondition(&wc.Status.Conditions, c) {
		return nil
	}
	return r.Status().Patch(ctx, wc, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

// Check the actual matching set too: owner references are not expressible in
// label selectors. In particular, two controllers may use the same labels.
type budgetMember struct {
	id  workloadID
	pod *corev1.Pod
}
type budgetCandidate struct {
	wc       *api.WorkloadClass
	workload *utils.Workload
}

func (r *WorkloadClassReconciler) planBudgets(ctx context.Context, ns string, p *budgetPlan, classes []api.WorkloadClass, pods []corev1.Pod) error {
	enforcedWC, enforced, err := utils.NamespaceEnforcedWorkloadClass(ctx, r.Client, ns)
	if err != nil {
		return err
	}
	// SelectorBestMatch skips invalid selectors. They can't outrank a
	// valid class and must not stop reconciliation of unrelated budgets.
	classes = slices.DeleteFunc(slices.Clone(classes), func(wc api.WorkloadClass) bool {
		_, err := metav1.LabelSelectorAsSelector(wc.Spec.PodSelector)
		return err != nil
	})
	candidates := map[budgetKey]budgetCandidate{}
	userCovered := map[workloadID]bool{}
	members := memberIndex{byLabel: make(map[labelPair][]budgetMember)}
	for i := range pods {
		pod := &pods[i]
		if !pod.DeletionTimestamp.IsZero() || isPodTerminal(pod) {
			continue
		}
		wc := utils.BestMatchWorkloadClassForPod(pod, enforcedWC, enforced, classes)
		w, err := utils.ResolveWorkload(ctx, r.Client, pod)
		if err != nil {
			return err
		}
		var id workloadID
		if w != nil {
			id = workloadID{w.Kind, w.Name, w.UID}
			p.active[id] = true
			seconds := int64(corev1.DefaultTerminationGracePeriodSeconds)
			if pod.Spec.TerminationGracePeriodSeconds != nil {
				seconds = *pod.Spec.TerminationGracePeriodSeconds
			}
			p.grace[id] = max(p.grace[id], seconds)
			// Check all replicas, even those governed by another class or none.
			for _, user := range p.userSelectors {
				if user.Matches(labels.Set(pod.Labels)) {
					userCovered[id] = true
					break
				}
			}
			if wc != nil {
				key := budgetKey{id, wc.UID}
				candidates[key] = budgetCandidate{wc, w}
				p.governed[pod.UID] = key
			}
		} else if wc != nil {
			p.skip(wc, "Pod/"+pod.Name+" (no supported workload)")
		}
		members.add(budgetMember{id, pod})
	}
	p.members = members
	for key, c := range candidates {
		if userCovered[key.workloadID] {
			p.skip(c.wc, key.kind+"/"+key.name+" (user PDB)")
			continue
		}
		sel, err := utils.WorkloadSelector(c.workload.Selector, c.wc, classes, enforced)
		if err != nil {
			return err
		}
		if sel == nil || selectsForeignPod(sel, key.workloadID, members) {
			p.skip(c.wc, key.kind+"/"+key.name+" (ambiguous selector)")
			continue
		}
		v := meta.FindStatusCondition(c.wc.Status.Conditions, api.ConditionTypeValidated)
		p.desired[key] = budgetTarget{c.wc, sel, v != nil && v.Status == metav1.ConditionTrue && v.Reason == api.ReasonValidationPassed}
	}
	return nil
}

// Limit checks to the smallest matching label bucket when possible. This
// avoids scanning every Pod for each Deployment in the common case.
type labelPair struct{ key, value string }
type memberIndex struct {
	all     []budgetMember
	byLabel map[labelPair][]budgetMember
}

func (idx *memberIndex) add(m budgetMember) {
	idx.all = append(idx.all, m)
	for k, v := range m.pod.Labels {
		pair := labelPair{k, v}
		idx.byLabel[pair] = append(idx.byLabel[pair], m)
	}
}
func selectsForeignPod(sel *metav1.LabelSelector, id workloadID, idx memberIndex) bool {
	members := idx.all
	for k, v := range sel.MatchLabels {
		if bucket := idx.byLabel[labelPair{k, v}]; len(bucket) < len(members) {
			members = bucket
		}
	}
	selector, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil {
		return true
	}
	for _, m := range members {
		if m.id != id && selector.Matches(labels.Set(m.pod.Labels)) {
			return true
		}
	}
	return false
}

func (p *budgetPlan) allocate(key budgetKey, ns string) *policyv1.PodDisruptionBudget {
	suffix := ""
	for i := 1; ; i++ {
		name := utils.PDBName(key.kind, key.name, suffix)
		if !p.names[name] {
			p.names[name] = true
			b := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Annotations: map[string]string{workloadKindKey: key.kind, workloadNameKey: key.name}}}
			if suffix != "" {
				b.Labels = map[string]string{utils.PartitionIDLabel: suffix}
			}
			return b
		}
		suffix = strconv.Itoa(i)
	}
}

func (r *WorkloadClassReconciler) syncPartition(ctx context.Context, p *budgetPlan, key budgetKey, t budgetTarget, previous *policyv1.PodDisruptionBudget) error {
	var b *policyv1.PodDisruptionBudget
	if previous == nil {
		b = p.allocate(key, t.wc.Namespace)
	} else {
		b = previous.DeepCopy()
		delete(b.Annotations, emptySince)
		if !metav1.IsControlledBy(previous, t.wc) {
			// Transfer ownership and policy in one resourceVersion-guarded update.
			// A lease belongs to the previous owner, never to the workload name.
			b.OwnerReferences = slices.DeleteFunc(b.OwnerReferences, func(ref metav1.OwnerReference) bool { return ref.Controller != nil && *ref.Controller })
			utils.ClearPDBLease(b)
		}
	}
	// On a label change Kubernetes queues the Pod's new PDB, not the
	// one it left. Record changes to the partition layout so split and
	// merge also trigger a recount of the surviving budget. This does not
	// change on ordinary replica churn or require writing PDB status.
	const partitionCount = "workloads.x-k8s.io/partition-count"
	if count := p.partitions[key.workloadID]; count > 1 {
		b.Annotations[partitionCount] = strconv.Itoa(count)
	} else {
		delete(b.Annotations, partitionCount)
	}
	if err := controllerutil.SetControllerReference(t.wc, b, r.Scheme); err != nil {
		return err
	}
	if err := utils.SyncPDBWithWorkloadClass(t.wc, b, t.selector, key.uid); err != nil {
		return err
	}
	if previous == nil {
		return r.Create(ctx, b)
	}
	if err := r.reconcileLease(ctx, p, key, t, previous, b); err != nil {
		return err
	}
	if equality.Semantic.DeepEqual(previous, b) {
		return nil
	}
	return r.Update(ctx, b)
}
