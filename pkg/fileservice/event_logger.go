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
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

type eventLogger struct {
	begin   time.Time
	mu      sync.Mutex
	events  *[]event
	dropped int
	closed  bool
}

const maxEventLoggerEvents = 1024

type event struct {
	time  time.Duration
	ev    stringRef
	args  []any
	_args [16]any
}

func newEventLogger() *eventLogger {
	return &eventLogger{
		begin:  time.Now(),
		events: eventsPool.Get().(*[]event),
	}
}

type eventLoggerKey struct{}

var EventLoggerKey eventLoggerKey

func WithEventLogger(ctx context.Context) context.Context {
	v := ctx.Value(EventLoggerKey)
	if v != nil {
		return ctx
	}
	ctx = context.WithValue(ctx, EventLoggerKey, newEventLogger())
	return ctx
}

func LogEvent(ctx context.Context, ev stringRef, args ...any) {
	v := ctx.Value(EventLoggerKey)
	logger, ok := v.(*eventLogger)
	if !ok || logger == nil {
		return
	}
	logger.emit(ev, args...)
}

func withoutEventLogger(ctx context.Context) context.Context {
	if ctx.Value(EventLoggerKey) == nil {
		return ctx
	}
	return context.WithValue(ctx, EventLoggerKey, nil)
}

func (e *eventLogger) emit(ev stringRef, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	if len(*e.events) >= maxEventLoggerEvents {
		e.dropped++
		return
	}
	*e.events = append(*e.events, event{})
	last := &((*e.events)[len(*e.events)-1])
	last.time = time.Since(e.begin)
	last.ev = ev
	last.args = last._args[:0]
	last.args = append(last.args, args...)
}

// Budget ordinary slow S3 reads across the process before formatting their
// event buffers. Failed and exceptionally slow reads never use this budget.
var slowS3Reads = slowReadSampler{start: time.Now()}

type slowReadSampler struct {
	start time.Time
	next  atomic.Int64
}

func (s *slowReadSampler) allow(now time.Time) bool {
	elapsed := now.Sub(s.start).Nanoseconds()
	next := s.next.Load()
	return elapsed >= next && s.next.CompareAndSwap(next, elapsed+int64(100*time.Millisecond))
}

func LogSlowEvent(ctx context.Context, threshold time.Duration) {
	logSlowEvent(ctx, threshold, nil, nil)
}

func logSlowEvent(ctx context.Context, threshold time.Duration, sampler *slowReadSampler, readErr error) {
	v := ctx.Value(EventLoggerKey)
	if v == nil {
		return
	}
	logger := v.(*eventLogger)

	logger.mu.Lock()
	defer func() {
		events := *logger.events
		for i := range events {
			events[i].args = nil
			for j := range events[i]._args {
				events[i]._args[j] = nil
			}
		}
		*logger.events = events[:0]
		if cap(*logger.events) <= maxEventLoggerEvents {
			eventsPool.Put(logger.events)
		}
		logger.events = nil
		logger.closed = true
		logger.mu.Unlock()
	}()

	now := time.Now()
	elapsed := now.Sub(logger.begin)
	if elapsed < threshold {
		return
	}

	if sampler != nil && readErr == nil && ctx.Err() == nil && elapsed < 5*time.Second && !sampler.allow(now) {
		metric.FSSlowReadLogsSuppressed.Inc()
		return
	}

	buf := stringsBuilderPool.Get().(*strings.Builder)
	defer func() {
		buf.Reset()
		stringsBuilderPool.Put(buf)
	}()

	for _, ev := range *logger.events {
		buf.WriteString("<")
		buf.WriteString(ev.time.String())
		buf.WriteString(" ")
		buf.WriteString(ev.ev.String())
		for _, arg := range ev.args {
			buf.WriteString(" ")
			fmt.Fprintf(buf, "%+v", arg)
		}
		buf.WriteString("> ")
	}

	logutil.Info("slow event",
		zap.String("events", buf.String()),
		zap.Int("dropped-events", logger.dropped),
	)
}

var eventsPool = sync.Pool{
	New: func() any {
		slice := make([]event, 0, 32)
		return &slice
	},
}

var stringsBuilderPool = sync.Pool{
	New: func() any {
		return new(strings.Builder)
	},
}
