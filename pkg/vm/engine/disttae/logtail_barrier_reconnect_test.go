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

package disttae

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail/service"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type barrierReconnectStream struct {
	*closeRaceStream
	requests chan *service.LogtailRequest
	sendErr  func(*service.LogtailRequest) error
}

func newBarrierReconnectStream() *barrierReconnectStream {
	return newBarrierReconnectStreamWithBuf(1)
}

func newBarrierReconnectStreamWithBuf(buf int) *barrierReconnectStream {
	return &barrierReconnectStream{
		closeRaceStream: newCloseRaceStream(),
		requests:        make(chan *service.LogtailRequest, buf),
	}
}

func (s *barrierReconnectStream) Send(ctx context.Context, message morpc.Message) error {
	req := message.(*service.LogtailRequest)
	if s.sendErr != nil {
		if err := s.sendErr(req); err != nil {
			return err
		}
	}
	select {
	case s.requests <- req:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func sendBarrierResponseSegment(
	t *testing.T,
	stream *barrierReconnectStream,
	barrierID uint64,
	frontier *timestamp.Timestamp,
) {
	t.Helper()
	response := &service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{
		Response: &logtail.LogtailResponse_ReadBarrierResponse{ReadBarrierResponse: &logtail.ReadBarrierResponse{
			BarrierId: barrierID,
			Timestamp: frontier,
		}},
	}}
	payload, err := response.Marshal()
	require.NoError(t, err)
	stream.recv <- &service.LogtailResponseSegment{MessageSegment: logtail.MessageSegment{
		MessageSize: int32(len(payload)), Sequence: 1, MaxSequence: 1, Payload: payload,
	}}
}

type barrierReconnectResult struct {
	frontier timestamp.Timestamp
	err      error
}

func TestLogtailReadBarrierReconnectKeepsCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &PushClient{subscriber: newLogTailSubscriber()}
		owner := c.start(t.Context())
		oldStream := newBarrierReconnectStream()
		oldClient, err := service.NewLogtailClient(owner, oldStream)
		require.NoError(t, err)
		c.subscriber.swapClient(oldClient)
		c.subscriber.setReady()
		frontier := timestamp.Timestamp{PhysicalTime: 37, LogicalTime: 4}
		applyCalls := 0
		c.timestampWaiter = &barrierTimestampWaiter{get: func(ctx context.Context, target timestamp.Timestamp) (timestamp.Timestamp, error) {
			applyCalls++
			require.NoError(t, ctx.Err())
			require.Equal(t, frontier, target)
			return target.Next(), nil
		}}
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		result := make(chan barrierReconnectResult, 1)
		go func() {
			ts, err := c.AcquireLogtailReadBarrier(t.Context())
			result <- barrierReconnectResult{ts, err}
		}()
		request := <-oldStream.requests
		require.NotNil(t, request.GetReadBarrier())
		// Match init's generation handoff, before publishing the replacement.
		c.subscriber.setNotReady()
		require.Same(t, oldClient, c.subscriber.swapClient(nil))
		require.NoError(t, oldClient.Close())
		synctest.Wait()
		select {
		case got := <-result:
			t.Fatalf("live caller abandoned during reconnect: %v", got.err)
		default:
		}
		require.Zero(t, applyCalls, "retired generation must not publish an apply frontier")

		newStream := newBarrierReconnectStream()
		newClient, err := service.NewLogtailClient(owner, newStream)
		require.NoError(t, err)
		c.subscriber.swapClient(newClient)
		c.subscriber.setReady()
		receiveDone := make(chan struct{})
		go func() {
			_, _ = newClient.Receive(owner)
			close(receiveDone)
		}()
		request = <-newStream.requests
		response := &service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{
			Response: &logtail.LogtailResponse_ReadBarrierResponse{ReadBarrierResponse: &logtail.ReadBarrierResponse{
				BarrierId: request.GetReadBarrier().BarrierId, Timestamp: &frontier,
			}},
		}}
		payload, err := response.Marshal()
		require.NoError(t, err)
		newStream.recv <- &service.LogtailResponseSegment{MessageSegment: logtail.MessageSegment{
			MessageSize: int32(len(payload)), Sequence: 1, MaxSequence: 1, Payload: payload,
		}}
		got := <-result
		require.NoError(t, got.err)
		require.Equal(t, frontier, got.frontier)
		require.Equal(t, 1, applyCalls)
		require.NoError(t, c.Close())
		<-receiveDone
	})
}

func TestLogtailReadBarrierReconnectCancellation(t *testing.T) {
	for _, mode := range []string{"caller", "owner", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &PushClient{subscriber: newLogTailSubscriber()}
				owner := c.start(t.Context())
				stream := newBarrierReconnectStream()
				old, err := service.NewLogtailClient(owner, stream)
				require.NoError(t, err)
				c.subscriber.swapClient(old)
				c.subscriber.setReady()
				var applied atomic.Int32
				c.timestampWaiter = &barrierTimestampWaiter{get: func(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
					applied.Add(1)
					return ts, nil
				}}
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				ctx, cancel := context.WithCancel(t.Context())
				if mode == "deadline" {
					cancel()
					ctx, cancel = context.WithTimeout(t.Context(), time.Second)
				}
				defer cancel()
				result := make(chan error, 1)
				go func() { _, err := c.AcquireLogtailReadBarrier(ctx); result <- err }()
				<-stream.requests
				c.subscriber.setNotReady()
				c.subscriber.swapClient(nil)
				require.NoError(t, old.Close())
				synctest.Wait()
				select {
				case err := <-result:
					t.Fatalf("request exited before %s cancellation: %v", mode, err)
				default:
				}
				if mode == "owner" {
					require.NoError(t, c.Close())
				} else if mode == "caller" {
					cancel()
				}
				want := context.Canceled
				if mode == "deadline" {
					want = context.DeadlineExceeded
				}
				require.ErrorIs(t, <-result, want)
				require.Zero(t, applied.Load())
			})
		})
	}
}

func TestLogtailReadBarrierDoesNotRetryUnreplacedClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &PushClient{subscriber: newLogTailSubscriber()}
		owner := c.start(t.Context())
		stream := newBarrierReconnectStream()
		transport, err := service.NewLogtailClient(owner, stream)
		require.NoError(t, err)
		c.subscriber.swapClient(transport)
		c.subscriber.setReady()
		c.timestampWaiter = &barrierTimestampWaiter{get: func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error) {
			t.Error("failed transport must not reach the apply wait")
			return timestamp.Timestamp{}, nil
		}}
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		result := make(chan error, 1)
		go func() { _, err := c.AcquireLogtailReadBarrier(t.Context()); result <- err }()
		<-stream.requests
		require.NoError(t, transport.Close())
		require.ErrorIs(t, <-result, context.Canceled)
		require.NoError(t, owner.Err())
		require.Empty(t, stream.requests)
	})
}

func TestLogtailReadBarrierConcurrentReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const callers = 8
		c := &PushClient{subscriber: newLogTailSubscriber()}
		owner := c.start(t.Context())
		oldStream := newBarrierReconnectStream()
		old, err := service.NewLogtailClient(owner, oldStream)
		require.NoError(t, err)
		c.subscriber.swapClient(old)
		c.subscriber.setReady()
		frontier := timestamp.Timestamp{PhysicalTime: 83}
		var applied atomic.Int32
		c.timestampWaiter = &barrierTimestampWaiter{get: func(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
			applied.Add(1)
			if !ts.Equal(frontier) {
				t.Errorf("wrong generation frontier: %v", ts)
			}
			return ts, nil
		}}
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		result := make(chan barrierReconnectResult, callers)
		for range callers {
			go func() {
				ts, err := c.AcquireLogtailReadBarrier(t.Context())
				result <- barrierReconnectResult{ts, err}
			}()
		}
		for range callers {
			<-oldStream.requests
		}
		c.subscriber.setNotReady()
		c.subscriber.swapClient(nil)
		require.NoError(t, old.Close())
		synctest.Wait()
		require.Empty(t, result)
		require.Zero(t, applied.Load())
		newStream := newBarrierReconnectStream()
		transport, err := service.NewLogtailClient(owner, newStream)
		require.NoError(t, err)
		c.subscriber.swapClient(transport)
		c.subscriber.setReady()
		receiveDone := make(chan struct{})
		go func() { _, _ = transport.Receive(owner); close(receiveDone) }()
		for range callers {
			request := <-newStream.requests
			response := &service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{
				Response: &logtail.LogtailResponse_ReadBarrierResponse{ReadBarrierResponse: &logtail.ReadBarrierResponse{
					BarrierId: request.GetReadBarrier().BarrierId, Timestamp: &frontier,
				}},
			}}
			payload, err := response.Marshal()
			require.NoError(t, err)
			newStream.recv <- &service.LogtailResponseSegment{MessageSegment: logtail.MessageSegment{
				MessageSize: int32(len(payload)), Sequence: 1, MaxSequence: 1, Payload: payload,
			}}
		}
		for range callers {
			got := <-result
			require.NoError(t, got.err)
			require.Equal(t, frontier, got.frontier)
		}
		require.EqualValues(t, callers, applied.Load())
		require.NoError(t, c.Close())
		<-receiveDone
	})
}

func TestLogtailReadBarrierPeerDisconnectBeforeSwap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			queuedCallers = 48
			windowCallers = 8
			totalCallers  = queuedCallers + windowCallers
		)
		c := &PushClient{subscriber: newLogTailSubscriber()}
		owner := c.start(t.Context())
		oldStream := newBarrierReconnectStreamWithBuf(totalCallers)
		oldClient, err := service.NewLogtailClient(owner, oldStream)
		require.NoError(t, err)
		c.subscriber.swapClient(oldClient)
		c.subscriber.setReady()

		newFrontier := timestamp.Timestamp{PhysicalTime: 191, LogicalTime: 7}
		var applied atomic.Int32
		c.timestampWaiter = &barrierTimestampWaiter{get: func(ctx context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
			require.NoError(t, ctx.Err())
			require.Equal(t, newFrontier, ts)
			applied.Add(1)
			return ts.Next(), nil
		}}
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		oldReceiveDone := make(chan struct{})
		go func() {
			_, _ = oldClient.Receive(owner)
			close(oldReceiveDone)
		}()

		results := make(chan barrierReconnectResult, totalCallers)
		for range queuedCallers {
			go func() {
				ts, err := c.AcquireLogtailReadBarrier(t.Context())
				results <- barrierReconnectResult{ts, err}
			}()
		}
		for range queuedCallers {
			req := <-oldStream.requests
			require.NotNil(t, req.GetReadBarrier())
		}

		retryBefore := testutil.ToFloat64(v2.LogTailReadBarrierReconnectRetryCounter)

		// Peer-initiated disconnect closes oldClient.broken BEFORE the
		// reconnect goroutine has called setNotReady() or swapClient(nil).
		oldStream.recv <- nil
		<-oldReceiveDone
		synctest.Wait()

		require.Same(t, oldClient, c.subscriber.client(),
			"old client is still installed during the pre-swap window")
		require.True(t, oldClient.IsStreamBroken())
		require.False(t, c.subscriber.ready(),
			"broken stream must immediately demote subscriber readiness")
		c.subscriber.setReady()
		require.False(t, c.subscriber.ready(),
			"setReady must not republish a broken client")
		require.Empty(t, results, "queued callers must wait instead of failing with ErrStreamClosed")
		require.Empty(t, oldStream.requests, "broken stream must not receive retried barrier requests")
		require.Zero(t, applied.Load())

		// New callers arriving during the pre-swap window must also wait
		// without touching the broken stream.
		for range windowCallers {
			go func() {
				ts, err := c.AcquireLogtailReadBarrier(t.Context())
				results <- barrierReconnectResult{ts, err}
			}()
		}
		synctest.Wait()
		require.Empty(t, results)
		require.Empty(t, oldStream.requests)
		require.Zero(t, applied.Load())

		// Complete reconnect handoff with a fresh client generation.
		c.subscriber.setNotReady()
		require.Same(t, oldClient, c.subscriber.swapClient(nil))
		require.NoError(t, oldClient.Close())

		newStream := newBarrierReconnectStreamWithBuf(totalCallers)
		newClient, err := service.NewLogtailClient(owner, newStream)
		require.NoError(t, err)
		c.subscriber.swapClient(newClient)
		c.subscriber.setReady()
		require.True(t, c.subscriber.ready())

		newReceiveDone := make(chan struct{})
		go func() {
			_, _ = newClient.Receive(owner)
			close(newReceiveDone)
		}()

		for range totalCallers {
			req := <-newStream.requests
			sendBarrierResponseSegment(t, newStream, req.GetReadBarrier().BarrierId, &newFrontier)
		}

		for range totalCallers {
			got := <-results
			require.NoError(t, got.err)
			require.Equal(t, newFrontier, got.frontier)
		}
		require.EqualValues(t, totalCallers, applied.Load())
		require.GreaterOrEqual(
			t,
			testutil.ToFloat64(v2.LogTailReadBarrierReconnectRetryCounter)-retryBefore,
			float64(queuedCallers),
		)
		require.NoError(t, c.Close())
		<-newReceiveDone
	})
}

func TestLogtailReadBarrierBrokenStreamCancellationMatrix(t *testing.T) {
	triggers := []string{"peer-disconnect-nil", "peer-disconnect-closed", "send-failure"}
	modes := []string{"caller", "owner", "deadline"}
	for _, trigger := range triggers {
		for _, mode := range modes {
			t.Run(trigger+"/"+mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c := &PushClient{subscriber: newLogTailSubscriber()}
					owner := c.start(t.Context())
					stream := newBarrierReconnectStream()
					if trigger == "send-failure" {
						stream.sendErr = func(*service.LogtailRequest) error {
							return errors.New("injected stream send failure")
						}
					}
					oldClient, err := service.NewLogtailClient(owner, stream)
					require.NoError(t, err)
					c.subscriber.swapClient(oldClient)
					c.subscriber.setReady()
					var applied atomic.Int32
					c.timestampWaiter = &barrierTimestampWaiter{get: func(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
						applied.Add(1)
						return ts, nil
					}}
					t.Cleanup(func() { require.NoError(t, c.Close()) })

					var receiveDone chan struct{}
					if trigger != "send-failure" {
						receiveDone = make(chan struct{})
						go func() {
							_, _ = oldClient.Receive(owner)
							close(receiveDone)
						}()
					}

					ctx, cancel := context.WithCancel(t.Context())
					if mode == "deadline" {
						cancel()
						ctx, cancel = context.WithTimeout(t.Context(), time.Second)
					}
					defer cancel()

					result := make(chan error, 1)
					go func() {
						_, err := c.AcquireLogtailReadBarrier(ctx)
						result <- err
					}()

					switch trigger {
					case "peer-disconnect-nil":
						<-stream.requests
						stream.recv <- nil
						<-receiveDone
					case "peer-disconnect-closed":
						<-stream.requests
						require.NoError(t, stream.Close(true))
						<-receiveDone
					case "send-failure":
						// sendWorker breaks the stream asynchronously; wait for
						// readBarrier to observe the broken stream and block.
					}

					synctest.Wait()
					require.True(t, oldClient.IsStreamBroken())
					if mode != "deadline" {
						select {
						case err := <-result:
							t.Fatalf("caller exited before %s cancellation: %v", mode, err)
						default:
						}
					}

					switch mode {
					case "caller":
						cancel()
					case "owner":
						require.NoError(t, c.Close())
					case "deadline":
						// synctest advances its virtual clock once goroutines block.
					}

					want := context.Canceled
					if mode == "deadline" {
						want = context.DeadlineExceeded
					}
					require.ErrorIs(t, <-result, want)
					require.Zero(t, applied.Load())
				})
			})
		}
	}
}

func TestLogtailReadBarrierConsecutiveDisconnects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const callers = 6
		c := &PushClient{subscriber: newLogTailSubscriber()}
		owner := c.start(t.Context())
		streamA := newBarrierReconnectStreamWithBuf(callers)
		clientA, err := service.NewLogtailClient(owner, streamA)
		require.NoError(t, err)
		c.subscriber.swapClient(clientA)
		c.subscriber.setReady()

		frontierC := timestamp.Timestamp{PhysicalTime: 303, LogicalTime: 2}
		var applied atomic.Int32
		c.timestampWaiter = &barrierTimestampWaiter{get: func(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
			require.Equal(t, frontierC, ts)
			applied.Add(1)
			return ts, nil
		}}
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		recvADone := make(chan struct{})
		go func() { _, _ = clientA.Receive(owner); close(recvADone) }()

		results := make(chan barrierReconnectResult, callers)
		for range callers {
			go func() {
				ts, err := c.AcquireLogtailReadBarrier(t.Context())
				results <- barrierReconnectResult{ts, err}
			}()
		}
		for range callers {
			<-streamA.requests
		}

		// First disconnect: A breaks before swap.
		streamA.recv <- nil
		<-recvADone
		synctest.Wait()
		require.Empty(t, results)

		// Second generation B becomes ready and breaks before replying.
		c.subscriber.setNotReady()
		c.subscriber.swapClient(nil)
		require.NoError(t, clientA.Close())
		streamB := newBarrierReconnectStreamWithBuf(callers)
		clientB, err := service.NewLogtailClient(owner, streamB)
		require.NoError(t, err)
		c.subscriber.swapClient(clientB)
		c.subscriber.setReady()
		recvBDone := make(chan struct{})
		go func() { _, _ = clientB.Receive(owner); close(recvBDone) }()
		for range callers {
			<-streamB.requests
		}
		require.NoError(t, streamB.Close(true))
		<-recvBDone
		synctest.Wait()
		require.Empty(t, results)
		require.Zero(t, applied.Load())

		// Third generation C succeeds.
		c.subscriber.setNotReady()
		c.subscriber.swapClient(nil)
		require.NoError(t, clientB.Close())
		streamC := newBarrierReconnectStreamWithBuf(callers)
		clientC, err := service.NewLogtailClient(owner, streamC)
		require.NoError(t, err)
		c.subscriber.swapClient(clientC)
		c.subscriber.setReady()
		recvCDone := make(chan struct{})
		go func() { _, _ = clientC.Receive(owner); close(recvCDone) }()
		for range callers {
			req := <-streamC.requests
			sendBarrierResponseSegment(t, streamC, req.GetReadBarrier().BarrierId, &frontierC)
		}

		for range callers {
			got := <-results
			require.NoError(t, got.err)
			require.Equal(t, frontierC, got.frontier)
		}
		require.EqualValues(t, callers, applied.Load())
		require.NoError(t, c.Close())
		<-recvCDone
	})
}

func TestLogtailReadBarrierExceedsSlotCapAcrossReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			slotCap = 100
			callers = 110
		)
		c := &PushClient{subscriber: newLogTailSubscriber()}
		owner := c.start(t.Context())
		oldStream := newBarrierReconnectStreamWithBuf(callers)
		oldClient, err := service.NewLogtailClient(owner, oldStream)
		require.NoError(t, err)
		c.subscriber.swapClient(oldClient)
		c.subscriber.setReady()

		frontier := timestamp.Timestamp{PhysicalTime: 404}
		var applied atomic.Int32
		c.timestampWaiter = &barrierTimestampWaiter{get: func(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
			applied.Add(1)
			return ts, nil
		}}
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		oldReceiveDone := make(chan struct{})
		go func() { _, _ = oldClient.Receive(owner); close(oldReceiveDone) }()

		results := make(chan barrierReconnectResult, callers)
		for range callers {
			go func() {
				ts, err := c.AcquireLogtailReadBarrier(t.Context())
				results <- barrierReconnectResult{ts, err}
			}()
		}
		for range slotCap {
			<-oldStream.requests
		}
		synctest.Wait()
		require.Empty(t, oldStream.requests, "callers beyond slot cap must wait on readBarrierSlots")

		// Break the stream while 100 callers hold slots and 10 wait for slots.
		require.NoError(t, oldStream.Close(true))
		<-oldReceiveDone
		synctest.Wait()
		require.Empty(t, results)

		c.subscriber.setNotReady()
		c.subscriber.swapClient(nil)
		require.NoError(t, oldClient.Close())

		newStream := newBarrierReconnectStreamWithBuf(callers)
		newClient, err := service.NewLogtailClient(owner, newStream)
		require.NoError(t, err)
		c.subscriber.swapClient(newClient)
		c.subscriber.setReady()

		newReceiveDone := make(chan struct{})
		go func() { _, _ = newClient.Receive(owner); close(newReceiveDone) }()

		responderDone := make(chan struct{})
		go func() {
			defer close(responderDone)
			for range callers {
				req := <-newStream.requests
				sendBarrierResponseSegment(t, newStream, req.GetReadBarrier().BarrierId, &frontier)
			}
		}()

		for range callers {
			got := <-results
			require.NoError(t, got.err)
			require.Equal(t, frontier, got.frontier)
		}
		<-responderDone
		require.EqualValues(t, callers, applied.Load())
		require.NoError(t, c.Close())
		<-newReceiveDone
	})
}

func TestLogtailReadBarrierNonTransportErrorDoesNotRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &PushClient{subscriber: newLogTailSubscriber()}
		owner := c.start(t.Context())
		stream := newBarrierReconnectStream()
		client, err := service.NewLogtailClient(owner, stream)
		require.NoError(t, err)
		c.subscriber.swapClient(client)
		c.subscriber.setReady()
		c.timestampWaiter = &barrierTimestampWaiter{get: func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error) {
			t.Error("non-transport barrier error must not reach apply wait")
			return timestamp.Timestamp{}, nil
		}}
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		receiveDone := make(chan struct{})
		go func() { _, _ = client.Receive(owner); close(receiveDone) }()

		result := make(chan error, 1)
		go func() {
			_, err := c.AcquireLogtailReadBarrier(t.Context())
			result <- err
		}()
		req := <-stream.requests
		sendBarrierResponseSegment(t, stream, req.GetReadBarrier().BarrierId, nil)

		require.ErrorContains(t, <-result, "has no timestamp")
		require.Empty(t, stream.requests)
		require.NoError(t, c.Close())
		<-receiveDone
	})
}
