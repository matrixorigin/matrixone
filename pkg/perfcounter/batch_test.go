// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package perfcounter

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// counters returns every atomic counter of c found by reflection.
func counters(c *CounterSet) []*atomic.Int64 {
	var out []*atomic.Int64
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if p, ok := v.Addr().Interface().(*atomic.Int64); ok {
			out = append(out, p)
			return
		}
		if v.Kind() == reflect.Struct {
			for i := range v.NumField() {
				walk(v.Field(i))
			}
		}
	}
	walk(reflect.ValueOf(c).Elem())
	return out
}

func TestCounterSetFieldsCoverStruct(t *testing.T) {
	var src CounterSet
	all := counters(&src)
	require.Len(t, src.counterSetFields(), len(all), "counterSetFields must list every counter")
	require.True(t, src.isZero())
	for i, f := range all {
		f.Store(int64(i + 1))
	}
	require.False(t, src.isZero())
	var dst CounterSet
	src.addTo(&dst)
	src.addTo(&dst)
	for i, f := range counters(&dst) {
		require.Equal(t, 2*int64(i+1), f.Load(), "counter %d", i)
	}
}

func addRead(n int64) func(*CounterSet) {
	return func(c *CounterSet) { c.FileService.Cache.Read.Add(n) }
}

func reads(c *CounterSet) int64 { return c.FileService.Cache.Read.Load() }

func TestBatchDefersSharedSetsOnly(t *testing.T) {
	shared, extra, requester := new(CounterSet), new(CounterSet), new(CounterSet)
	ctx := AttachS3RequestKey(WithCounterSet(context.Background(), shared), requester)
	global0 := reads(globalCounterSet)

	var b Batch
	bound := b.Bind(ctx)
	Update(bound, addRead(3), extra)
	Update(bound, addRead(4), extra)
	Update(bound, addRead(5))

	// The requester reads its set per call, so it is never deferred.
	require.Equal(t, int64(12), reads(requester))
	require.Zero(t, reads(shared))
	require.Zero(t, reads(extra))
	require.Equal(t, int64(12), b.Pending(reads))

	b.Flush()
	require.Equal(t, int64(12), reads(shared))
	require.Equal(t, int64(7), reads(extra))
	require.Equal(t, int64(12), reads(requester))
	require.Equal(t, global0+12, reads(globalCounterSet))
	require.Zero(t, b.Pending(reads))

	// The same updates without a batch reach the same totals.
	Update(ctx, addRead(3), extra)
	Update(ctx, addRead(4), extra)
	Update(ctx, addRead(5))
	require.Equal(t, int64(24), reads(shared))
	require.Equal(t, int64(14), reads(extra))
	require.Equal(t, int64(24), reads(requester))
	require.Equal(t, global0+24, reads(globalCounterSet))
}

func TestBatchHiddenByAttachments(t *testing.T) {
	shared, other, requester := new(CounterSet), new(CounterSet), new(CounterSet)
	var b Batch
	bound := b.Bind(WithCounterSet(context.Background(), shared))
	defer b.Close()

	// A context that attaches other sets resolves to other targets: its
	// updates must not land in the batch bound for the parent's.
	Update(WithCounterSet(bound, other), addRead(1))
	require.Equal(t, int64(1), reads(shared))
	require.Equal(t, int64(1), reads(other))

	Update(AttachS3RequestKey(bound, requester), addRead(2))
	require.Equal(t, int64(3), reads(shared))
	require.Equal(t, int64(2), reads(requester))

	// Attaching sets already attached changes nothing, so it keeps deferring.
	Update(WithCounterSet(bound, shared), addRead(4))
	require.Equal(t, int64(3), reads(shared))
	require.Equal(t, int64(4), b.Pending(reads))

	// Unrelated values keep the batch.
	type unrelated struct{}
	Update(context.WithValue(bound, unrelated{}, 1), addRead(8))
	require.Equal(t, int64(12), b.Pending(reads))
}

func TestBatchRebindFlushesOnNewTargets(t *testing.T) {
	a, c := new(CounterSet), new(CounterSet)
	var b Batch
	Update(b.Bind(WithCounterSet(context.Background(), a)), addRead(1))
	// Equal sets in a new context (as a per-call context attaches) keep it.
	Update(b.Bind(WithCounterSet(context.Background(), a)), addRead(2))
	require.Zero(t, reads(a))
	require.Equal(t, int64(3), b.Pending(reads))

	Update(b.Bind(WithCounterSet(context.Background(), c)), addRead(4))
	require.Equal(t, int64(3), reads(a), "pending updates go to the sets they were made for")
	require.Zero(t, reads(c))
	b.Close()
	require.Equal(t, int64(3), reads(a))
	require.Equal(t, int64(4), reads(c))

	// A requester change is a new target too.
	r1, r2 := new(CounterSet), new(CounterSet)
	Update(b.Bind(AttachS3RequestKey(WithCounterSet(context.Background(), a), r1)), addRead(1))
	Update(b.Bind(AttachS3RequestKey(WithCounterSet(context.Background(), a), r2)), addRead(1))
	require.Equal(t, int64(4), reads(a))
	b.Close()
	require.Equal(t, int64(5), reads(a))
	require.Equal(t, int64(1), reads(r1))
	require.Equal(t, int64(1), reads(r2))
}

func TestBatchFlushInterval(t *testing.T) {
	a := new(CounterSet)
	ctx := WithCounterSet(context.Background(), a)
	var b Batch
	defer b.Close()
	for range BatchFlushInterval {
		Update(b.Bind(ctx), addRead(1))
	}
	require.Zero(t, reads(a))
	b.Bind(ctx)
	require.Equal(t, int64(BatchFlushInterval), reads(a))
}

func TestBatchCloseAppliesLaterUpdatesAtOnce(t *testing.T) {
	a := new(CounterSet)
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "batch_close_test"})
	var b Batch
	bound := b.Bind(WithCounterSet(context.Background(), a))
	Update(bound, addRead(1))
	AddMetric(bound, c, 2)
	require.Zero(t, testutil.ToFloat64(c))
	b.Close()
	require.Equal(t, int64(1), reads(a))
	require.Equal(t, float64(2), testutil.ToFloat64(c))

	// A context from before Close may still be in use, say by a prefetch.
	Update(bound, addRead(10))
	AddMetric(bound, c, 20)
	require.Equal(t, int64(11), reads(a))
	require.Equal(t, float64(22), testutil.ToFloat64(c))
	require.Zero(t, b.Pending(reads))
}

func TestAddMetricWithoutBatch(t *testing.T) {
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "batch_unbound_test"})
	AddMetric(context.Background(), c, 3)
	require.Equal(t, float64(3), testutil.ToFloat64(c))
}

func TestBatchTooManySetsIsNotDeferred(t *testing.T) {
	sets := make([]*CounterSet, 5)
	for i := range sets {
		sets[i] = new(CounterSet)
	}
	var b Batch
	Update(b.Bind(WithCounterSet(context.Background(), sets...)), addRead(1))
	for _, s := range sets {
		require.Equal(t, int64(1), reads(s))
	}
}

func TestBatchConcurrentUpdatesKeepTotals(t *testing.T) {
	a, requester := new(CounterSet), new(CounterSet)
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "batch_concurrent_test"})
	ctx := AttachS3RequestKey(WithCounterSet(context.Background(), a), requester)
	var b Batch
	bound := b.Bind(ctx)
	const workers, each = 8, 1000
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				Update(bound, addRead(1))
				AddMetric(bound, c, 1)
			}
		}()
	}
	for range 200 {
		b.Bind(ctx)
	}
	wg.Wait()
	b.Close()
	require.Equal(t, int64(workers*each), reads(a))
	require.Equal(t, int64(workers*each), reads(requester))
	require.Equal(t, float64(workers*each), testutil.ToFloat64(c))
}

func BenchmarkUpdateBatched(b *testing.B) {
	ctx := AttachS3RequestKey(WithCounterSet(context.Background(), new(CounterSet)), new(CounterSet))
	var batch Batch
	bound := batch.Bind(ctx)
	defer batch.Close()
	b.ResetTimer()
	for range b.N {
		Update(bound, addRead(1))
	}
}
