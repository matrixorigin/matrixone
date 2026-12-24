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
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestQueryConcurrencyTrackerRegistrationAndLifecycle(t *testing.T) {
	service := t.Name()
	rt := NewRuntime(metadata.ServiceType_CN, service, nil)
	SetupServiceBasedRuntime(service, rt)
	t.Cleanup(func() { CompareAndDeleteServiceBasedRuntime(service, rt) })

	tracker := RegisterQueryConcurrencyTracker(service)
	require.NotNil(t, tracker)
	require.Same(t, tracker, RegisterQueryConcurrencyTracker(service))
	require.Same(t, tracker, QueryConcurrencyTrackerForService(service))
	require.Nil(t, RegisterQueryConcurrencyTracker(""))
	require.Nil(t, QueryConcurrencyTrackerForService(service+"-missing"))

	ctx, marker := WithQueryConcurrencyMarker(context.Background(), tracker)
	require.NotNil(t, marker)
	require.Same(t, marker, QueryConcurrencyMarkerFromContext(ctx))
	func() {
		active := tracker.Acquire()
		defer tracker.Release()
		require.EqualValues(t, 1, active)
		require.EqualValues(t, 1, tracker.Active())
		marker.Active.Store(false)
		require.Nil(t, QueryConcurrencyMarkerFromContext(ctx))
	}()
	require.Zero(t, tracker.Active())
	tracker.Release()
	require.Zero(t, tracker.Active(), "an unmatched release must saturate at zero")
}

func TestQueryConcurrencyTrackerConcurrentAcquireRelease(t *testing.T) {
	tracker := NewQueryConcurrencyTracker()
	const workers = 32
	const iterations = 1000
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				tracker.Acquire()
				tracker.Release()
			}
		}()
	}
	wg.Wait()
	require.Zero(t, tracker.Active())
}

func TestQueryConcurrencyMarkerGeneration(t *testing.T) {
	service := t.Name()
	rt := NewRuntime(metadata.ServiceType_CN, service, nil)
	SetupServiceBasedRuntime(service, rt)
	t.Cleanup(func() { CompareAndDeleteServiceBasedRuntime(service, rt) })
	old := RegisterQueryConcurrencyTracker(service)
	require.NotNil(t, old)
	old.Acquire()
	defer old.Release()
	ctx, parent := WithQueryConcurrencyMarker(t.Context(), old)
	require.NotNil(t, parent)
	defer parent.Active.Store(false)
	fresh := NewQueryConcurrencyTracker()
	rt.SetGlobalVariables(CNQueryConcurrencyTracker, fresh)
	require.Same(t, fresh, QueryConcurrencyTrackerForService(service))
	require.Same(t, old, QueryConcurrencyMarkerFromContext(ctx).Tracker)
	fresh.Acquire()
	defer fresh.Release()
	wrapped, child := WithQueryConcurrencyMarker(ctx, fresh)
	require.NotNil(t, child)
	require.Same(t, child, QueryConcurrencyMarkerFromContext(wrapped))
	child.Active.Store(false)
	require.Nil(t, QueryConcurrencyMarkerFromContext(wrapped), "inactive local marker must not reveal the old generation")
	require.Same(t, parent, QueryConcurrencyMarkerFromContext(ctx))
}
