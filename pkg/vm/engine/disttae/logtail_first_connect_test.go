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
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail/service"
	"github.com/stretchr/testify/require"
)

func (s *logTailSubscriber) setReady() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setReadyLocked()
}

type firstConnectTxnClient struct {
	client.TxnClient
	resumes int
}

func (c *firstConnectTxnClient) Resume() { c.resumes++ }

func TestFirstConnectDisconnectHandoff(t *testing.T) {
	for _, phase := range []string{"before-completion", "delayed-pause", "after-completion"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tc := &firstConnectTxnClient{}
				e := &Engine{cli: tc}
				c := &e.pClient
				ctx := c.start(context.Background())
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				c.connector = newConnector(c, e)
				c.subscriber = newLogTailSubscriber()
				c.pauseC = make(chan bool, 1)
				c.resumeC = make(chan chan struct{})

				if phase == "after-completion" {
					c.completeFirstConnect(e)
					require.Equal(t, 1, tc.resumes)
					require.True(t, c.subscriber.ready())
				}
				// Also cover an error that reads first=true, then loses the CPU
				// until the successful first-connect handoff has completed.
				reconnect := !c.connector.first.Load()
				if phase == "delayed-pause" {
					c.completeFirstConnect(e)
				}
				c.pause(reconnect)
				resumed := make(chan bool, 1)
				c.runOwned(func() { resumed <- c.waitForResume(ctx, <-c.pauseC) })
				synctest.Wait()
				if phase == "before-completion" {
					require.Empty(t, c.connector.signal)
					c.completeFirstConnect(e)
					synctest.Wait()
					require.Zero(t, tc.resumes, "failed first connection must not admit transactions")
					require.False(t, c.receivedLogTailTime.ready.Load())
					require.False(t, c.subscriber.ready())
				}
				require.False(t, c.connector.first.Load())
				require.Len(t, c.connector.signal, 1)
				<-c.connector.signal
				synctest.Wait()
				require.Empty(t, c.connector.signal, "closed replay notification must not repeatedly reconnect")
				require.True(t, c.resume(ctx))
				require.True(t, <-resumed)
				require.False(t, c.mu.paused)
			})
		})
	}
}

func TestFirstConnectPauseRetryAndCancel(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		t.Run(map[bool]string{false: "retry-before-replay", true: "owner-cancel"}[cancelWait], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &PushClient{pauseC: make(chan bool, 1), resumeC: make(chan chan struct{})}
				ctx := c.start(context.Background())
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				c.connector = newConnector(c, nil)
				c.pause(false)
				resumed := make(chan bool, 1)
				c.runOwned(func() { resumed <- c.waitForResume(ctx, <-c.pauseC) })
				synctest.Wait()
				require.Empty(t, c.connector.signal)
				if cancelWait {
					require.NoError(t, c.Close())
					require.False(t, <-resumed)
				} else {
					require.True(t, c.resume(ctx))
					require.True(t, <-resumed)
					require.True(t, c.connector.first.Load(), "retry must not complete first replay")
				}
				require.Empty(t, c.connector.signal)
			})
		})
	}
}

func TestFirstConnectReceiverStreamFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc := &firstConnectTxnClient{}
		e := &Engine{cli: tc}
		c := &e.pClient
		ctx := c.start(context.Background())
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		c.connector = newConnector(c, e)
		c.subscriber = newLogTailSubscriber()
		c.pauseC = make(chan bool, 1)
		c.resumeC = make(chan chan struct{})
		stream := newCloseRaceStream()
		lc, err := service.NewLogtailClient(ctx, stream)
		require.NoError(t, err)
		c.subscriber.swapClient(lc)
		c.runOwned(func() { c.receiveLogtails(ctx, e) })
		require.NoError(t, stream.Close(true))
		synctest.Wait()
		require.True(t, c.mu.paused)
		require.Empty(t, c.connector.signal)
		c.completeFirstConnect(e)
		synctest.Wait()
		require.Len(t, c.connector.signal, 1, "real receiver must request recovery after first replay")
		require.Zero(t, tc.resumes)
		require.False(t, c.subscriber.ready())
	})
}

func TestResumeBeforeReceiverWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := &PushClient{pauseC: make(chan bool, 1), resumeC: make(chan chan struct{})}
		c.connector = newConnector(c, nil)
		c.connector.first.Store(false)
		c.pause(true)
		c.pause(true) // Repeated failures belong to the same pause.

		sent := make(chan bool, 1)
		go func() { sent <- c.resume(ctx) }()
		synctest.Wait()
		require.Empty(t, sent, "resume must wait until the receiver accepts it")
		require.True(t, c.mu.paused)

		received := make(chan bool, 1)
		go func() { received <- c.waitForResume(ctx, <-c.pauseC) }()
		require.True(t, <-received)
		require.True(t, <-sent)
		require.False(t, c.mu.paused)
		require.Len(t, c.connector.signal, 1)
		<-c.connector.signal

		// A duplicate resume must not be saved for a later pause.
		require.True(t, c.resume(ctx))
		c.pause(true)
		go func() { received <- c.waitForResume(ctx, <-c.pauseC) }()
		synctest.Wait()
		require.Empty(t, received)
		require.True(t, c.mu.paused)
		require.True(t, c.resume(ctx))
		require.True(t, <-received)
		require.False(t, c.mu.paused)
	})
}

func TestResumeCancellation(t *testing.T) {
	for _, receive := range []bool{false, true} {
		name := "before-receiver"
		if receive {
			name = "before-ack"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &PushClient{pauseC: make(chan bool, 1), resumeC: make(chan chan struct{})}
				ctx := c.start(context.Background())
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				c.pause(true)
				finished := make(chan bool, 1)
				require.True(t, c.runOwned(func() { finished <- c.resume(ctx) }))
				var ack chan struct{}
				if receive {
					ack = <-c.resumeC
				}
				synctest.Wait()
				require.Empty(t, finished)
				require.NoError(t, c.Close())
				require.False(t, <-finished)
				if ack != nil {
					close(ack)
				}
			})
		})
	}
}

type systemSubscribeStream struct {
	*closeRaceStream
	sendErr chan error
}

func (s *systemSubscribeStream) Send(ctx context.Context, _ morpc.Message) error {
	select {
	case err := <-s.sendErr:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestForcedSubscribeTableStreamLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &PushClient{subscriber: newLogTailSubscriber()}
		t.Cleanup(func() { require.NoError(t, c.subscriber.closeClient()) })
		c.subscribed.m = make(map[uint64]*subEntry)
		start := func(owner context.Context) (chan error, <-chan error) {
			stream := &systemSubscribeStream{newCloseRaceStream(), make(chan error)}
			err := c.subscriber.init(owner, "", "", func(context.Context, string, string, morpc.RPCClient) (morpc.RPCClient, morpc.Stream, error) {
				return nil, stream, nil
			})
			require.NoError(t, err)
			result := make(chan error, 1)
			go func() { result <- c.forcedSubscribeTable(t.Context(), 1, 1) }()
			synctest.Wait()
			require.Empty(t, result, "enqueue alone cannot complete the subscription")
			return stream.sendErr, result
		}

		// A reconnect can leave the subscriber without a published client.
		err := c.forcedSubscribeTable(t.Context(), 1, 1)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrStreamClosed))

		// Fail the asynchronous Send only after Subscribe has returned.
		send, result := start(t.Context())
		send <- moerr.NewStreamClosedNoCtx()
		synctest.Wait()
		require.Len(t, result, 1, "broken stream must wake the waiter without a timer tick")
		require.True(t, moerr.IsMoErrCode(<-result, moerr.ErrStreamClosed))

		// A subsequent request on the broken client must fail at enqueue.
		err = c.forcedSubscribeTable(t.Context(), 1, 1)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrStreamClosed))

		owner, cancel := context.WithCancel(t.Context())
		defer cancel()
		send, result = start(owner)
		send <- nil
		cancel()
		synctest.Wait()
		require.Len(t, result, 1, "closing a live stream must also wake the waiter")
		require.True(t, moerr.IsMoErrCode(<-result, moerr.ErrStreamClosed))

		// Keep the old client alive across the handoff. Only the new waiter
		// may accept the shared subscription flag for the same table.
		send, stale := start(t.Context())
		send <- nil
		old := c.subscriber.swapClient(nil)
		defer func() { require.NoError(t, old.Close()) }()
		send, result = start(t.Context())
		send <- nil
		c.SetSubscribeState(1, 1, Subscribed)
		require.True(t, moerr.IsMoErrCode(<-stale, moerr.ErrStreamClosed))
		require.NoError(t, <-result, "a replacement stream can finish the same subscription")
	})
}

func TestReconnectCompletionHonorsPauseAndBrokenStream(t *testing.T) {
	t.Run("closed before completion", func(t *testing.T) {
		tc := &firstConnectTxnClient{}
		e := &Engine{cli: tc}
		c := &e.pClient
		c.subscriber = newLogTailSubscriber()
		require.NoError(t, c.Close())
		require.False(t, c.completeReconnect(e))
		require.Zero(t, tc.resumes)
		require.False(t, c.receivedLogTailTime.ready.Load())
		require.False(t, c.subscriber.ready())
	})

	t.Run("paused before completion", func(t *testing.T) {
		tc := &firstConnectTxnClient{}
		e := &Engine{cli: tc}
		c := &e.pClient
		c.subscriber = newLogTailSubscriber()
		c.pauseC = make(chan bool, 1)
		c.resumeC = make(chan chan struct{})

		c.pause(true)
		require.False(t, c.completeReconnect(e))
		require.Zero(t, tc.resumes)
		require.False(t, c.subscriber.ready())
	})

	t.Run("stream broken before completion", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tc := &firstConnectTxnClient{}
			e := &Engine{cli: tc}
			c := &e.pClient
			ctx := c.start(context.Background())
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			c.subscriber = newLogTailSubscriber()
			c.pauseC = make(chan bool, 1)
			c.resumeC = make(chan chan struct{})

			stream := newCloseRaceStream()
			lc, err := service.NewLogtailClient(ctx, stream)
			require.NoError(t, err)
			c.subscriber.swapClient(lc)

			recvDone := make(chan struct{})
			go func() { _, _ = lc.Receive(ctx); close(recvDone) }()
			stream.recv <- nil
			<-recvDone
			require.True(t, lc.IsStreamBroken())

			require.False(t, c.completeReconnect(e))
			require.Zero(t, tc.resumes)
			require.False(t, c.subscriber.ready())
			require.True(t, c.mu.paused, "broken reconnect must pause so recovery retries")
			require.Len(t, c.pauseC, 1)
			require.True(t, <-c.pauseC)
		})
	})

	t.Run("healthy unpaused completes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tc := &firstConnectTxnClient{}
			e := &Engine{cli: tc}
			c := &e.pClient
			ctx := c.start(context.Background())
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			c.subscriber = newLogTailSubscriber()
			c.pauseC = make(chan bool, 1)
			c.resumeC = make(chan chan struct{})

			stream := newCloseRaceStream()
			lc, err := service.NewLogtailClient(ctx, stream)
			require.NoError(t, err)
			c.subscriber.swapClient(lc)

			require.True(t, c.completeReconnect(e))
			require.Equal(t, 1, tc.resumes)
			require.True(t, c.subscriber.ready())
		})
	})

	t.Run("first connect skips ready on broken stream", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tc := &firstConnectTxnClient{}
			e := &Engine{cli: tc}
			c := &e.pClient
			ctx := c.start(context.Background())
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			c.connector = newConnector(c, e)
			c.subscriber = newLogTailSubscriber()
			c.pauseC = make(chan bool, 1)
			c.resumeC = make(chan chan struct{})

			stream := newCloseRaceStream()
			lc, err := service.NewLogtailClient(ctx, stream)
			require.NoError(t, err)
			c.subscriber.swapClient(lc)

			recvDone := make(chan struct{})
			go func() { _, _ = lc.Receive(ctx); close(recvDone) }()
			require.NoError(t, stream.Close(true))
			<-recvDone

			c.completeFirstConnect(e)
			require.Zero(t, tc.resumes)
			require.False(t, c.subscriber.ready())
			require.True(t, c.mu.paused, "broken first connect must pause so recovery retries immediately")
			require.Len(t, c.pauseC, 1)
			require.True(t, <-c.pauseC)
		})
	})

	t.Run("setReady preserves nil and zero-value client compatibility", func(t *testing.T) {
		s := newLogTailSubscriber()
		s.setReady()
		require.True(t, s.ready())

		s.setNotReady()
		s.swapClient(&service.LogtailClient{})
		s.setReady()
		require.True(t, s.ready())
	})
}

func TestDisconnectWhilePublishingReadiness(t *testing.T) {
	for _, phase := range []string{"first", "reconnect"} {
		t.Run(phase, func(t *testing.T) {
			tc := &firstConnectTxnClient{}
			e := &Engine{cli: tc}
			c := &e.pClient
			ctx := c.start(t.Context())
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			c.connector = newConnector(c, e)
			c.connector.first.Store(phase == "first")
			c.subscriber = newLogTailSubscriber()
			c.pauseC = make(chan bool, 1)
			c.resumeC = make(chan chan struct{})
			stream := newCloseRaceStream()
			lc, err := service.NewLogtailClient(ctx, stream)
			require.NoError(t, err)
			c.subscriber.swapClient(lc)

			// Block the writer after completion has started but before it can
			// publish readiness. A pending writer excludes new readers.
			done := make(chan bool, 1)
			func() {
				e.RLock()
				defer e.RUnlock()
				go func() {
					if phase == "first" {
						c.completeFirstConnect(e)
						done <- c.subscriber.ready()
					} else {
						done <- c.completeReconnect(e)
					}
				}()
				require.Eventually(t, func() bool {
					if !e.TryRLock() {
						return true
					}
					e.RUnlock()
					return false
				}, 5*time.Second, time.Millisecond)
				require.NoError(t, stream.Close(true))
				require.Error(t, c.subscriber.receiveResponse(ctx).err)
				require.True(t, lc.IsStreamBroken())
			}()
			published := <-done
			require.Zero(t, tc.resumes)
			require.False(t, published)
			require.False(t, c.receivedLogTailTime.ready.Load())
			require.False(t, c.subscriber.ready())
			require.False(t, c.connector.first.Load())
			require.Len(t, c.pauseC, 1)
			require.True(t, <-c.pauseC)

			next, err := service.NewLogtailClient(ctx, newCloseRaceStream())
			require.NoError(t, err)
			require.NoError(t, c.subscriber.swapClient(next).Close())
			resumed := make(chan bool, 1)
			go func() { resumed <- c.waitForResume(ctx, true) }()
			require.True(t, c.resume(ctx))
			require.True(t, <-resumed)
			require.True(t, c.completeReconnect(e))
			require.Equal(t, 1, tc.resumes)
			require.True(t, c.receivedLogTailTime.ready.Load())
			require.True(t, c.subscriber.ready())
		})
	}
}
