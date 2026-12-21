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
	require.EqualValues(t, 1, tracker.Acquire())
	require.EqualValues(t, 1, tracker.Active())
	marker.Active.Store(false)
	require.Nil(t, QueryConcurrencyMarkerFromContext(ctx))
	tracker.Release()
	tracker.Release()
	require.Zero(t, tracker.Active())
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
