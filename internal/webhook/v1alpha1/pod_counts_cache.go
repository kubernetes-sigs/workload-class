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
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

const (
	// defaultPodCountsTTL is how long cached Pod counts for a WorkloadClass are served before they are refreshed.
	defaultPodCountsTTL = 2 * time.Second
	// podCountsRefreshTimeout bounds a background refresh of cached Pod counts.
	podCountsRefreshTimeout = 30 * time.Second
	// maxPodCountsEntries caps the number of cached entries; stale entries are dropped once it is exceeded.
	maxPodCountsEntries = 1024
)

// podCountsKey identifies cached Pod counts. Counts depend on the WorkloadClass selector (its generation) and on the
// GKESpotPlacementPolicy fallback reservation (its resourceVersion), so a change to either uses a new entry.
type podCountsKey struct {
	classUID        types.UID
	classGeneration int64
	policyName      string
	policyVersion   string
}

func newPodCountsKey(wc *workloadsv1alpha1.WorkloadClass, spotPolicy *workloadsv1alpha1.GKESpotPlacementPolicy) podCountsKey {
	k := podCountsKey{classUID: wc.UID, classGeneration: wc.Generation}
	if spotPolicy != nil {
		k.policyName = spotPolicy.Name
		k.policyVersion = spotPolicy.ResourceVersion
	}
	return k
}

type podCountsEntry struct {
	counts     existingPodCounts
	computedAt time.Time
	refreshing bool
}

// PodCountsCache memoizes the existing Pod counts of each WorkloadClass for the Pod placement webhook, so that Pod
// creation latency does not grow with the size of the class. The first admission for a WorkloadClass counts
// synchronously; later admissions are served from memory, and counts older than the TTL are refreshed in the
// background while the previous counts (plus the Pods admitted since) keep being served. Decisions can therefore use
// counts up to about one TTL old, within the best-effort guarantees the webhook already gives for admission bursts.
type PodCountsCache struct {
	ttl time.Duration
	now func() time.Time

	mu          sync.Mutex
	entries     map[podCountsKey]*podCountsEntry
	refreshDone func() // Called after each background refresh, if set; used by tests.
}

// NewPodCountsCache returns a PodCountsCache that refreshes counts older than ttl.
func NewPodCountsCache(ttl time.Duration) *PodCountsCache {
	return &PodCountsCache{ttl: ttl, now: time.Now, entries: map[podCountsKey]*podCountsEntry{}}
}

// get returns the counts for key, computing them with compute on a miss and refreshing them in the background when
// they are stale.
func (c *PodCountsCache) get(ctx context.Context, key podCountsKey, compute func(context.Context) (existingPodCounts, error)) (existingPodCounts, error) {
	c.mu.Lock()
	if e, ok := c.entries[key]; ok {
		counts := e.counts
		if !e.refreshing && c.now().Sub(e.computedAt) >= c.ttl {
			e.refreshing = true
			go c.refresh(key, compute)
		}
		c.mu.Unlock()
		return counts, nil
	}
	c.mu.Unlock()

	counts, err := compute(ctx)
	if err != nil {
		return existingPodCounts{}, err
	}
	c.store(key, counts)
	return counts, nil
}

func (c *PodCountsCache) refresh(key podCountsKey, compute func(context.Context) (existingPodCounts, error)) {
	if c.refreshDone != nil {
		defer c.refreshDone()
	}
	ctx, cancel := context.WithTimeout(context.Background(), podCountsRefreshTimeout)
	defer cancel()
	counts, err := compute(ctx)

	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return
	}
	e.refreshing = false
	if err != nil {
		podlog.Error(err, "Failed to refresh cached Pod counts; serving previous counts")
		return
	}
	e.counts = counts
	e.computedAt = c.now()
}

func (c *PodCountsCache) store(key podCountsKey, counts existingPodCounts) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[key]; ok {
		// A concurrent miss already stored counts for this key; keep them and the Pods recorded since.
		return
	}
	if len(c.entries) >= maxPodCountsEntries {
		c.pruneLocked()
	}
	c.entries[key] = &podCountsEntry{counts: counts, computedAt: c.now()}
}

// pruneLocked drops entries that are stale and not being refreshed. c.mu must be held.
func (c *PodCountsCache) pruneLocked() {
	now := c.now()
	for k, e := range c.entries {
		if !e.refreshing && now.Sub(e.computedAt) >= c.ttl {
			delete(c.entries, k)
		}
	}
}

// record adds a Pod admitted for key to the cached counts, so that admissions served from the cache before the next
// refresh see it. A Pod that is not yet bound to a node counts as Spot only if it targets Spot, matching
// countWorkloadClassPods. It is a no-op if there are no cached counts for key.
func (c *PodCountsCache) record(key podCountsKey, targetsSpot bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return
	}
	e.counts.total++
	if targetsSpot {
		e.counts.effectiveSpot++
	}
}
