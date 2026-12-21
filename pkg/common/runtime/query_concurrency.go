// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package runtime

import (
	"context"
	"sync/atomic"
)

// CNQueryConcurrencyTracker is the service-runtime key for the local CN
// query admission counter. The value is one tracker per CN service.
const CNQueryConcurrencyTracker = "cn-query-concurrency-tracker"

// QueryConcurrencyTracker counts admitted local queries without serializing
// their hot path. A query acquires one slot for its lifetime and releases it
// exactly once when its Compile generation is done.
type QueryConcurrencyTracker struct {
	active atomic.Int64
}

func NewQueryConcurrencyTracker() *QueryConcurrencyTracker {
	return &QueryConcurrencyTracker{}
}

// RegisterQueryConcurrencyTracker installs and returns the tracker owned by a
// CN service. Empty and unavailable service runtimes deliberately have no
// tracker so tests and non-CN callers retain the pre-admission behavior.
func RegisterQueryConcurrencyTracker(service string) *QueryConcurrencyTracker {
	if service == "" {
		return nil
	}
	rt := ServiceRuntime(service)
	if rt == nil {
		return nil
	}
	if value, ok := rt.GetGlobalVariables(CNQueryConcurrencyTracker); ok {
		if tracker, ok := value.(*QueryConcurrencyTracker); ok {
			return tracker
		}
	}
	tracker := NewQueryConcurrencyTracker()
	rt.SetGlobalVariables(CNQueryConcurrencyTracker, tracker)
	return tracker
}

// QueryConcurrencyTrackerForService returns the registered tracker, if any.
func QueryConcurrencyTrackerForService(service string) *QueryConcurrencyTracker {
	if service == "" {
		return nil
	}
	rt := ServiceRuntime(service)
	if rt == nil {
		return nil
	}
	value, ok := rt.GetGlobalVariables(CNQueryConcurrencyTracker)
	if !ok {
		return nil
	}
	tracker, _ := value.(*QueryConcurrencyTracker)
	return tracker
}

// Acquire increments the active query count and returns the resulting count.
func (t *QueryConcurrencyTracker) Acquire() int64 {
	if t == nil {
		return 0
	}
	return t.active.Add(1)
}

// Release decrements the active query count. Defensive saturation keeps a
// malformed caller from driving the counter negative while preserving the
// lock-free query path.
func (t *QueryConcurrencyTracker) Release() {
	if t == nil {
		return
	}
	for {
		current := t.active.Load()
		if current <= 0 {
			return
		}
		if t.active.CompareAndSwap(current, current-1) {
			return
		}
	}
}

func (t *QueryConcurrencyTracker) Active() int64 {
	if t == nil {
		return 0
	}
	return t.active.Load()
}

// QueryConcurrencyMarker is carried by the process top context so nested
// internal SQL reuses its parent's admission slot. Active is cleared before
// the tracker is released, making a stale context harmless to later work.
type QueryConcurrencyMarker struct {
	Tracker *QueryConcurrencyTracker
	Active  atomic.Bool
}

type queryConcurrencyMarkerKey struct{}

func WithQueryConcurrencyMarker(ctx context.Context, tracker *QueryConcurrencyTracker) (context.Context, *QueryConcurrencyMarker) {
	if ctx == nil || tracker == nil {
		return ctx, nil
	}
	marker := &QueryConcurrencyMarker{Tracker: tracker}
	marker.Active.Store(true)
	return context.WithValue(ctx, queryConcurrencyMarkerKey{}, marker), marker
}

func QueryConcurrencyMarkerFromContext(ctx context.Context) *QueryConcurrencyMarker {
	if ctx == nil {
		return nil
	}
	marker, _ := ctx.Value(queryConcurrencyMarkerKey{}).(*QueryConcurrencyMarker)
	if marker == nil || !marker.Active.Load() || marker.Tracker == nil {
		return nil
	}
	return marker
}
