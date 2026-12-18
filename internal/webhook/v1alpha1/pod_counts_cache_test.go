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
	"errors"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// fakeCounter returns the configured counts or error and records how often it was called.
type fakeCounter struct {
	mu     sync.Mutex
	counts existingPodCounts
	err    error
	calls  int
}

func (f *fakeCounter) compute(context.Context) (existingPodCounts, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.counts, f.err
}

func (f *fakeCounter) set(counts existingPodCounts, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.counts, f.err = counts, err
}

func (f *fakeCounter) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// testTTL is the TTL of caches built by newTestCache.
const testTTL = time.Second

// newTestCache returns a cache with a testTTL TTL, a controllable clock, and a channel that receives after each
// background refresh.
func newTestCache() (*PodCountsCache, *time.Time, chan struct{}) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	done := make(chan struct{}, 10)
	c := NewPodCountsCache(testTTL)
	c.now = func() time.Time { return now }
	c.refreshDone = func() { done <- struct{}{} }
	return c, &now, done
}

func waitRefresh(t *testing.T, done chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Timed out waiting for the background refresh")
	}
}

var testKey = podCountsKey{classUID: "uid-1", classGeneration: 1}

func mustGet(t *testing.T, c *PodCountsCache, key podCountsKey, compute func(context.Context) (existingPodCounts, error)) existingPodCounts {
	t.Helper()
	got, err := c.get(context.Background(), key, compute)
	if err != nil {
		t.Fatalf("get() error = %v", err)
	}
	return got
}

func TestPodCountsCacheServesFreshCountsFromMemory(t *testing.T) {
	c, _, _ := newTestCache()
	f := &fakeCounter{counts: existingPodCounts{total: 10, effectiveSpot: 4}}

	for range 3 {
		got := mustGet(t, c, testKey, f.compute)
		if got != f.counts {
			t.Errorf("get() = %+v, want %+v", got, f.counts)
		}
	}
	if n := f.callCount(); n != 1 {
		t.Errorf("compute called %d times, want 1", n)
	}
}

func TestPodCountsCacheRefreshesStaleCountsInBackground(t *testing.T) {
	c, now, done := newTestCache()
	f := &fakeCounter{counts: existingPodCounts{total: 10, effectiveSpot: 4}}
	mustGet(t, c, testKey, f.compute)

	f.set(existingPodCounts{total: 20, effectiveSpot: 9, fallback: 1}, nil)
	*now = now.Add(2 * testTTL)

	// The stale counts are served while one refresh runs.
	got := mustGet(t, c, testKey, f.compute)
	if want := (existingPodCounts{total: 10, effectiveSpot: 4}); got != want {
		t.Errorf("get() on stale entry = %+v, want previous counts %+v", got, want)
	}
	waitRefresh(t, done)

	got = mustGet(t, c, testKey, f.compute)
	if want := (existingPodCounts{total: 20, effectiveSpot: 9, fallback: 1}); got != want {
		t.Errorf("get() after refresh = %+v, want %+v", got, want)
	}
	if n := f.callCount(); n != 2 {
		t.Errorf("compute called %d times, want 2", n)
	}
}

func TestPodCountsCacheStartsOneRefreshAtATime(t *testing.T) {
	c, now, done := newTestCache()
	block := make(chan struct{})
	var calls int
	var mu sync.Mutex
	compute := func(context.Context) (existingPodCounts, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n > 1 {
			<-block
		}
		return existingPodCounts{total: n}, nil
	}
	mustGet(t, c, testKey, compute)
	*now = now.Add(2 * testTTL)
	for range 5 {
		mustGet(t, c, testKey, compute)
	}
	close(block)
	waitRefresh(t, done)

	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Errorf("compute called %d times, want 2 (one miss, one refresh)", calls)
	}
}

func TestPodCountsCacheKeepsCountsWhenRefreshFails(t *testing.T) {
	c, now, done := newTestCache()
	f := &fakeCounter{counts: existingPodCounts{total: 10}}
	mustGet(t, c, testKey, f.compute)

	f.set(existingPodCounts{}, errors.New("list failed"))
	*now = now.Add(2 * testTTL)
	mustGet(t, c, testKey, f.compute)
	waitRefresh(t, done)

	got := mustGet(t, c, testKey, f.compute)
	if want := (existingPodCounts{total: 10}); got != want {
		t.Errorf("get() after failed refresh = %+v, want previous counts %+v", got, want)
	}
	// The entry is still stale, so the failed refresh is retried.
	waitRefresh(t, done)
	if n := f.callCount(); n != 3 {
		t.Errorf("compute called %d times, want 3", n)
	}
}

func TestPodCountsCacheReturnsErrorOnMiss(t *testing.T) {
	c, _, _ := newTestCache()
	f := &fakeCounter{err: errors.New("list failed")}
	if _, err := c.get(context.Background(), testKey, f.compute); err == nil {
		t.Fatal("get() error = nil, want error")
	}

	f.set(existingPodCounts{total: 3}, nil)
	got := mustGet(t, c, testKey, f.compute)
	if got.total != 3 {
		t.Errorf("get() = %+v, want total 3 (errors must not be cached)", got)
	}
}

func TestPodCountsCacheRecordAddsAdmittedPods(t *testing.T) {
	c, _, _ := newTestCache()
	f := &fakeCounter{counts: existingPodCounts{total: 10, effectiveSpot: 4, fallback: 2}}

	// Recording before any counts are cached is a no-op.
	c.record(testKey, true)
	mustGet(t, c, testKey, f.compute)

	c.record(testKey, true)
	c.record(testKey, false)
	got := mustGet(t, c, testKey, f.compute)
	if want := (existingPodCounts{total: 12, effectiveSpot: 5, fallback: 2}); got != want {
		t.Errorf("get() after record = %+v, want %+v", got, want)
	}
}

func TestPodCountsKeyChangesWithClassAndPolicy(t *testing.T) {
	wc := &workloadsv1alpha1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{UID: "uid-1", Generation: 1}}
	policy := &workloadsv1alpha1.GKESpotPlacementPolicy{ObjectMeta: metav1.ObjectMeta{Name: "p", ResourceVersion: "5"}}

	base := newPodCountsKey(wc, nil)
	withPolicy := newPodCountsKey(wc, policy)
	if base == withPolicy {
		t.Error("Key without policy equals key with policy")
	}

	wc2 := wc.DeepCopy()
	wc2.Generation = 2
	if newPodCountsKey(wc2, nil) == base {
		t.Error("Key did not change with the WorkloadClass generation")
	}

	policy2 := policy.DeepCopy()
	policy2.ResourceVersion = "6"
	if newPodCountsKey(wc, policy2) == withPolicy {
		t.Error("Key did not change with the GKESpotPlacementPolicy resourceVersion")
	}
}

func TestPodCountsCachePrunesStaleEntries(t *testing.T) {
	c, now, _ := newTestCache()
	f := &fakeCounter{}
	for i := range maxPodCountsEntries {
		mustGet(t, c, podCountsKey{classGeneration: int64(i)}, f.compute)
	}
	*now = now.Add(2 * testTTL)
	mustGet(t, c, podCountsKey{classGeneration: -1}, f.compute)

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) != 1 {
		t.Errorf("len(entries) = %d, want 1 after pruning stale entries", len(c.entries))
	}
}
