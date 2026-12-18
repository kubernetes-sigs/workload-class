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
	"reflect"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// staleCacheClient serves Get for the given objects from a stale copy, simulating an informer cache that has not
// observed the latest write, and delegates everything else to the wrapped client.
type staleCacheClient struct {
	client.Client
	stale []client.Object
}

func (c *staleCacheClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	for _, s := range c.stale {
		if reflect.TypeOf(s) == reflect.TypeOf(obj) && client.ObjectKeyFromObject(s) == key {
			reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(s.DeepCopyObject()).Elem())
			return nil
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// staleOnceClient serves only the first Get for each of the given objects from a stale copy, simulating an object
// that is deleted between two reads, and delegates everything else to the wrapped client.
type staleOnceClient struct {
	client.Client
	stale  []client.Object
	served map[client.ObjectKey]bool
}

func (c *staleOnceClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	for _, s := range c.stale {
		if reflect.TypeOf(s) == reflect.TypeOf(obj) && client.ObjectKeyFromObject(s) == key && !c.served[key] {
			if c.served == nil {
				c.served = map[client.ObjectKey]bool{}
			}
			c.served[key] = true
			reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(s.DeepCopyObject()).Elem())
			return nil
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// countingReader counts the Get calls made through it, to check when a reconciler bypasses the cache.
type countingReader struct {
	client.Reader
	gets int
}

func (r *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.gets++
	return r.Reader.Get(ctx, key, obj, opts...)
}
