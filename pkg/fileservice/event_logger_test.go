// Copyright 2024 Matrix Origin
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

package fileservice

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestEventLogger(t *testing.T) {
	ctx := context.Background()
	ctx = WithEventLogger(ctx)
	LogEvent(ctx, str_to_cache_data_begin, 1)
	LogEvent(ctx, str_to_cache_data_end, 2, 3)
	LogSlowEvent(ctx, time.Nanosecond)
}

func TestEventLoggerPoolCleanup(t *testing.T) {
	// Use a large arg to verify it gets zeroed before pool return.
	type heavy struct {
		data [1024]byte
	}
	held := &heavy{}

	ctx := context.Background()
	ctx = WithEventLogger(ctx)
	LogEvent(ctx, str_to_cache_data_begin, held)
	LogEvent(ctx, str_to_cache_data_end, held)
	LogSlowEvent(ctx, time.Nanosecond) // returns slice to pool

	_ = held.data

	// Grab the slice back from the pool and check all args are nil.
	events := eventsPool.Get().(*[]event)
	for i, ev := range *events {
		if ev.args != nil {
			t.Errorf("event[%d].args = %v, want nil", i, ev.args)
		}
		for j, arg := range ev._args {
			if arg != nil {
				t.Errorf("event[%d]._args[%d] = %v, want nil", i, j, arg)
			}
		}
	}
}

func TestEventLoggerDropsAfterLimit(t *testing.T) {
	ctx := WithEventLogger(context.Background())
	logger := ctx.Value(EventLoggerKey).(*eventLogger)

	for i := 0; i < maxEventLoggerEvents+7; i++ {
		LogEvent(ctx, str_to_cache_data_begin, i)
	}

	logger.mu.Lock()
	if n := len(*logger.events); n != maxEventLoggerEvents {
		t.Fatalf("got %d events, want %d", n, maxEventLoggerEvents)
	}
	if logger.dropped != 7 {
		t.Fatalf("got %d dropped events, want 7", logger.dropped)
	}
	logger.mu.Unlock()

	LogSlowEvent(ctx, time.Hour)
}

func TestWithoutEventLogger(t *testing.T) {
	ctx := WithEventLogger(context.Background())
	logger := ctx.Value(EventLoggerKey).(*eventLogger)

	child := withoutEventLogger(ctx)
	LogEvent(child, str_to_cache_data_begin)

	logger.mu.Lock()
	if n := len(*logger.events); n != 0 {
		t.Fatalf("got %d parent events after child log, want 0", n)
	}
	logger.mu.Unlock()

	LogEvent(ctx, str_to_cache_data_begin)
	logger.mu.Lock()
	if n := len(*logger.events); n != 1 {
		t.Fatalf("got %d parent events after parent log, want 1", n)
	}
	logger.mu.Unlock()

	LogSlowEvent(ctx, time.Hour)
}

func BenchmarkEventLogger(b *testing.B) {
	for i := 0; i < b.N; i++ {
		ctx := context.Background()
		ctx = WithEventLogger(ctx)
		LogEvent(ctx, str_to_cache_data_begin, 1)
		LogEvent(ctx, str_to_cache_data_end, 2, 3)
		LogSlowEvent(ctx, time.Hour)
	}
}

func TestSlowReadSamplerConcurrent(t *testing.T) {
	sampler := newSlowReadSampler()
	for _, budget := range []*slowReadBudget{&sampler.ordinary, &sampler.severe, &sampler.failed, &sampler.canceled, &sampler.deadline} {
		var accepted atomic.Int32
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() {
				if budget.allow(0) {
					accepted.Add(1)
				}
			})
		}
		wg.Wait()
		if n := accepted.Load(); n != 1 {
			t.Fatalf("%s accepted %d events at one instant", budget.class, n)
		}
		if budget.allow(100*time.Millisecond-1) || !budget.allow(100*time.Millisecond) {
			t.Fatalf("%s expected a new sample exactly at 100ms", budget.class)
		}
	}
}

type slowReadArg struct{ formatted bool }

func (a *slowReadArg) String() string {
	a.formatted = true
	return "read"
}

func TestSlowReadLogBudget(t *testing.T) {
	sampler := newSlowReadSampler()
	if sampler.budget(5*time.Second-1, nil) != &sampler.ordinary || sampler.budget(5*time.Second, nil) != &sampler.severe {
		t.Fatal("severe read boundary must be inclusive at 5s")
	}
	for _, tc := range []struct {
		budget  *slowReadBudget
		elapsed time.Duration
		err     error
		cancel  bool
	}{
		{&sampler.ordinary, time.Second, nil, false},
		{&sampler.severe, 100 * time.Second, nil, false},
		{&sampler.failed, 10 * time.Second, io.ErrUnexpectedEOF, false},
		{&sampler.canceled, time.Second, nil, true},
		{&sampler.deadline, 100 * time.Second, errors.Join(context.DeadlineExceeded, io.EOF), false},
	} {
		t.Run(tc.budget.class, func(t *testing.T) {
			before := testutil.ToFloat64(tc.budget.suppressed)
			for _, want := range []bool{true, false} {
				ctx, stats := perfcounter.WithScanReadStats(WithEventLogger(t.Context()))
				ctx, cancel := context.WithCancel(ctx)
				if tc.cancel {
					cancel()
				}
				logger := ctx.Value(EventLoggerKey).(*eventLogger)
				logger.begin = time.Now().Add(-tc.elapsed)
				var arg slowReadArg
				LogEvent(ctx, str_to_cache_data_begin, &arg)
				if !want {
					tc.budget.next.Store(int64(time.Hour))
				}
				logSlowEvent(ctx, 500*time.Millisecond, sampler, tc.err)
				cancel()
				if timed := stats.Load(perfcounter.SlowLogNS) > 0; timed != want {
					t.Fatalf("slow log timed=%t, want %t", timed, want)
				}
				if arg.formatted != want || !logger.closed || logger.events != nil {
					t.Fatalf("formatted=%t want=%t closed=%t retained=%t", arg.formatted, want, logger.closed, logger.events != nil)
				}
			}
			if delta := testutil.ToFloat64(tc.budget.suppressed) - before; delta != 1 {
				t.Fatalf("suppressed %v traces, want 1", delta)
			}
		})
	}
}
