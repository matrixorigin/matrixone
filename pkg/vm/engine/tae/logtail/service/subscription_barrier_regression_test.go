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

package service

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

// These tests check the sequence of explicitly triggered publication events.
// Keep normal periodic progress and transport probes outside the bounded test
// lifetime; otherwise a filtered event can legitimately publish progress while
// the read barrier is held, changing the expected wire sequence.
func newSubscriptionBarrierRegressionServer(t *testing.T, logtailer *controlledLogtailer) *LogtailServer {
	t.Helper()
	server := newUnitLogtailServerWithStart(t, logtailer, false)
	WithServerCollectInterval(time.Hour)(server)
	WithServerHeartbeatInterval(time.Hour)(server)
	startUnitLogtailServer(t, server, logtailer)
	return server
}

// Exercise the public server request handlers and the real publisher. The
// controlled logtailer only holds the read barrier reply until after a second
// subscription has advanced the session, as in #33515.
func TestDelayedReadBarrierAfterSubscription(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	initial := mockTimestamp(10, 0)
	target := mockTimestamp(15, 0)
	newer := mockTimestamp(20, 0)
	logtailer := &controlledLogtailer{
		barrierFn: func(ctx context.Context) (timestamp.Timestamp, error) {
			close(entered)
			select {
			case <-release:
				return target, nil
			case <-ctx.Done():
				return timestamp.Timestamp{}, ctx.Err()
			}
		},
	}
	server := newSubscriptionBarrierRegressionServer(t, logtailer)
	transport := newCaptureSession()
	stream := newCaptureStream(transport)
	tableA := mockTable(1, 1, 0)
	tableB := mockTable(1, 2, 0)
	require.NoError(t, server.onSubscription(ctx, stream, &logtail.SubscribeRequest{Table: &tableA}))
	require.NotNil(t, receiveCapturedLogtailResponse(t, transport).GetSubscribeResponse())
	require.NoError(t, logtailer.notify(timestamp.Timestamp{}, initial, nil, mockLogtail(tableA, initial)))
	update := receiveCapturedLogtailResponse(t, transport).GetUpdateResponse()
	require.NotNil(t, update)
	require.Equal(t, initial, *update.To)

	done := make(chan error, 1)
	go func() {
		done <- server.onReadBarrier(ctx, stream, &logtail.ReadBarrierRequest{BarrierId: 7})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("read barrier did not start")
	}
	filtered := make(chan struct{})
	require.NoError(t, logtailer.notify(initial, newer, func() { close(filtered) }, mockLogtail(tableB, newer)))
	select {
	case <-filtered:
	case <-ctx.Done():
		t.Fatal("filtered commit was not consumed")
	}
	logtailer.mu.Lock()
	logtailer.now = newer
	logtailer.mu.Unlock()
	require.NoError(t, server.onSubscription(ctx, stream, &logtail.SubscribeRequest{Table: &tableB}))
	snapshot := receiveCapturedLogtailResponse(t, transport).GetSubscribeResponse()
	require.NotNil(t, snapshot)
	require.Equal(t, newer, *snapshot.Logtail.Ts)
	close(release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("delayed read barrier did not complete")
	}
	response := receiveCapturedLogtailResponse(t, transport)
	require.Nil(t, response.GetUpdateResponse(), "barrier behind a newer subscription must not publish older progress")
	barrier := response.GetReadBarrierResponse()
	require.NotNil(t, barrier)
	require.Equal(t, uint64(7), barrier.BarrierId)
	require.Equal(t, target, *barrier.Timestamp)
	require.Empty(t, transport.writes)
}

// Enumerate 6^4 legal histories of snapshot admissions and delayed barrier
// responses. Distinct traces differ in event order, timestamp comparison and
// whether the new frontier crosses a logical/physical HLC boundary. Check
// actual wire messages as well as admission/transport frontiers, rather than
// replaying a single timestamp parameterization of the reproducer.
func TestSubscriptionBarrierAdmissionTraces(t *testing.T) {
	steps := []string{"same-snapshot", "logical-snapshot", "physical-snapshot", "past-barrier", "equal-barrier", "future-barrier"}
	for a := range steps {
		for b := range steps {
			for c := range steps {
				for d := range steps {
					trace := []int{a, b, c, d}
					name := fmt.Sprintf("%s/%s/%s/%s", steps[a], steps[b], steps[c], steps[d])
					t.Run(name, func(t *testing.T) {
						session, wire := newTransportProbeTestSession(t, timestamp.Timestamp{}, timestamp.Timestamp{})
						frontier := mockTimestamp(100, math.MaxUint32-2)
						subscribed := uint64(0)
						send := func() *LogtailResponse {
							result, err := session.sendProbeOrPending(int64(subscribed))
							require.NoError(t, err)
							require.Equal(t, probeWroteQueuedResponse, result)
							return receiveCapturedLogtailResponse(t, wire)
						}
						subscribe := func(ts timestamp.Timestamp) {
							subscribed++
							table := mockTable(2, subscribed+10, 0)
							id := MarshalTableID(&table)
							repeated, generation := session.RegisterWithGeneration(id, table)
							require.False(t, repeated)
							var released int
							sentBefore := session.sentThrough
							completed, err := session.CompleteSubscription(
								t.Context(), id, generation, mockLogtail(table, ts), func() { released++ },
							)
							require.NoError(t, err)
							require.True(t, completed)
							require.Equal(t, sentBefore, session.sentThrough, "admission is not a wire write")
							require.Zero(t, released)
							response := send().GetSubscribeResponse()
							require.NotNil(t, response)
							require.Equal(t, table.TbId, response.Logtail.Table.TbId)
							require.Equal(t, ts, *response.Logtail.Ts)
							require.Equal(t, 1, released)
						}
						subscribe(frontier)
						for _, event := range trace {
							switch event {
							case 0:
								subscribe(frontier)
							case 1:
								frontier = frontier.Next()
								subscribe(frontier)
							case 2:
								frontier = mockTimestamp(frontier.PhysicalTime+1, 0)
								subscribe(frontier)
							case 3, 4:
								barrier := frontier
								if event == 3 {
									barrier = frontier.Prev()
								}
								require.NoError(t, session.TrySendProgressResponse(t.Context(), barrier))
								require.Empty(t, session.sendChan, "old/equal barrier must not publish progress")
							case 5:
								barrier := frontier.Next()
								require.NoError(t, session.TrySendProgressResponse(t.Context(), barrier))
								require.Equal(t, frontier, session.sentThrough)
								progress := send().GetUpdateResponse()
								require.NotNil(t, progress)
								require.Equal(t, frontier, *progress.From)
								require.Equal(t, barrier, *progress.To)
								require.Empty(t, progress.LogtailList)
								frontier = barrier
							}
							require.Equal(t, frontier, session.exactFrom, "admission frontier")
							require.Equal(t, frontier, session.sentThrough, "successful transport frontier")
							require.Empty(t, wire.writes)
						}
					})
				}
			}
		}
	}
}

func TestFirstSubscriptionFailureLeavesAdmissionUninitialized(t *testing.T) {
	session, wire := newTransportProbeTestSession(t, timestamp.Timestamp{}, timestamp.Timestamp{})
	a := mockTable(3, 4, 0)
	aID := MarshalTableID(&a)
	repeated, generation := session.RegisterWithGeneration(aID, a)
	require.False(t, repeated)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var released int
	completed, err := session.CompleteSubscription(
		ctx, aID, generation, mockLogtail(a, mockTimestamp(30, 0)), func() { released++ },
	)
	require.True(t, completed)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, released)
	require.Zero(t, session.Active())
	require.Empty(t, session.sendChan)
	require.True(t, session.exactFrom.IsEmpty())
	require.True(t, session.sentThrough.IsEmpty())
	// The next generation can start from a smaller snapshot. The rejected
	// attempt did not consume publishInit or leave a falsely advanced horizon.
	repeated, generation = session.RegisterWithGeneration(aID, a)
	require.False(t, repeated)
	snapshot := mockTimestamp(10, 0)
	completed, err = session.CompleteSubscription(t.Context(), aID, generation, mockLogtail(a, snapshot), nil)
	require.NoError(t, err)
	require.True(t, completed)
	require.Equal(t, snapshot, session.exactFrom)
	result, err := session.sendProbeOrPending(0)
	require.NoError(t, err)
	require.Equal(t, probeWroteQueuedResponse, result)
	require.Equal(t, snapshot, *receiveCapturedLogtailResponse(t, wire).GetSubscribeResponse().Logtail.Ts)
	barrier := mockTimestamp(20, 0)
	require.NoError(t, session.TrySendProgressResponse(t.Context(), barrier))
	result, err = session.sendProbeOrPending(1)
	require.NoError(t, err)
	require.Equal(t, probeWroteQueuedResponse, result)
	progress := receiveCapturedLogtailResponse(t, wire).GetUpdateResponse()
	require.NotNil(t, progress)
	require.Equal(t, snapshot, *progress.From)
	require.Equal(t, barrier, *progress.To)
}

// A second independently subscribed CN session must keep its own admission
// frontier. A delayed barrier for one session cannot regress its snapshot or
// suppress progress for the other session.
func TestDelayedBarrierIsolatedAcrossTwoSubscribers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	var barrierCalls atomic.Int32
	initial := mockTimestamp(10, 0)
	target := mockTimestamp(15, 0)
	newer := mockTimestamp(20, 0)
	logtailer := &controlledLogtailer{
		barrierFn: func(ctx context.Context) (timestamp.Timestamp, error) {
			if barrierCalls.Add(1) == 1 {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return timestamp.Timestamp{}, ctx.Err()
				}
			}
			return target, nil
		},
	}
	server := newSubscriptionBarrierRegressionServer(t, logtailer)
	wireA, wireB := newCaptureSession(), newCaptureSession()
	streamA := newCaptureStream(wireA)
	streamB := mockMorpcStream(wireB, 2, 1024)
	base := mockTable(1, 1, 0)
	unseen := mockTable(1, 2, 0)
	for _, stream := range []morpcStream{streamA, streamB} {
		require.NoError(t, server.onSubscription(ctx, stream, &logtail.SubscribeRequest{Table: &base}))
	}
	for _, wire := range []*captureSession{wireA, wireB} {
		require.NotNil(t, receiveCapturedLogtailResponse(t, wire).GetSubscribeResponse())
	}
	require.NoError(t, logtailer.notify(timestamp.Timestamp{}, initial, nil, mockLogtail(base, initial)))
	for _, wire := range []*captureSession{wireA, wireB} {
		update := receiveCapturedLogtailResponse(t, wire).GetUpdateResponse()
		require.NotNil(t, update)
		require.Equal(t, initial, *update.To)
	}
	done := make(chan error, 1)
	go func() {
		done <- server.onReadBarrier(ctx, streamA, &logtail.ReadBarrierRequest{BarrierId: 1})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first barrier did not start")
	}
	filtered := make(chan struct{})
	require.NoError(t, logtailer.notify(initial, newer, func() { close(filtered) }, mockLogtail(unseen, newer)))
	select {
	case <-filtered:
	case <-ctx.Done():
		t.Fatal("filtered commit was not consumed")
	}
	logtailer.mu.Lock()
	logtailer.now = newer
	logtailer.mu.Unlock()
	require.NoError(t, server.onSubscription(ctx, streamA, &logtail.SubscribeRequest{Table: &unseen}))
	snapshot := receiveCapturedLogtailResponse(t, wireA).GetSubscribeResponse()
	require.NotNil(t, snapshot)
	require.Equal(t, newer, *snapshot.Logtail.Ts)
	require.Empty(t, wireB.writes, "the unrelated subscriber must not see the new subscription")
	close(release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("first barrier did not complete")
	}
	responseA := receiveCapturedLogtailResponse(t, wireA)
	require.Nil(t, responseA.GetUpdateResponse(), "the first subscriber is already past the old barrier")
	barrierA := responseA.GetReadBarrierResponse()
	require.NotNil(t, barrierA)
	require.Equal(t, uint64(1), barrierA.BarrierId)
	require.Equal(t, target, *barrierA.Timestamp)
	// The independent subscriber hasn't received the newer table snapshot.
	// It still needs its own progress update before the same barrier.
	require.NoError(t, server.onReadBarrier(ctx, streamB, &logtail.ReadBarrierRequest{BarrierId: 2}))
	progressB := receiveCapturedLogtailResponse(t, wireB).GetUpdateResponse()
	require.NotNil(t, progressB)
	require.Equal(t, initial, *progressB.From)
	require.Equal(t, target, *progressB.To)
	barrierB := receiveCapturedLogtailResponse(t, wireB).GetReadBarrierResponse()
	require.NotNil(t, barrierB)
	require.Equal(t, uint64(2), barrierB.BarrierId)
	require.Equal(t, target, *barrierB.Timestamp)
	// The next shared incremental payload starts from each session's own
	// successful protocol frontier, reaching the same new timestamp.
	latest := mockTimestamp(25, 0)
	require.NoError(t, logtailer.notify(newer, latest, nil, mockLogtail(base, latest)))
	for _, tc := range []struct {
		wire *captureSession
		from timestamp.Timestamp
	}{{wireA, newer}, {wireB, target}} {
		update := receiveCapturedLogtailResponse(t, tc.wire).GetUpdateResponse()
		require.NotNil(t, update)
		require.Equal(t, tc.from, *update.From)
		require.Equal(t, latest, *update.To)
		require.Len(t, update.LogtailList, 1)
		require.Equal(t, base.TbId, update.LogtailList[0].Table.TbId)
	}
}
