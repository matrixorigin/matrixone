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
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail/service"
	"github.com/stretchr/testify/require"
)

func TestLogtailSubscriptionErrorReleasesWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const db, table = 1000, 9000
		c := &PushClient{subscriber: newLogTailSubscriber()}
		c.subscribed.m = make(map[uint64]*subEntry)
		owner := c.start(t.Context())
		stream := newBarrierReconnectStream()
		client, err := service.NewLogtailClient(owner, stream)
		require.NoError(t, err)
		c.subscriber.swapClient(client)
		c.subscriber.setReady()
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		wait := func() <-chan error {
			done := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				done <- c.TryToSubscribeTable(ctx, 0, db, table, "db", "orders")
			}()
			return done
		}
		reply := func(code uint16) {
			resp := &service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{Response: &logtail.LogtailResponse_Error{Error: &logtail.ErrorResponse{
				Table: &api.TableID{DbId: db, TbId: table}, Status: logtail.Status{Code: uint32(code), Message: "fixture pull error"},
			}}}}
			payload, err := resp.Marshal()
			require.NoError(t, err)
			go func() {
				stream.recv <- &service.LogtailResponseSegment{MessageSegment: logtail.MessageSegment{MessageSize: int32(len(payload)), Sequence: 1, MaxSequence: 1, Payload: payload}}
			}()
			require.NoError(t, c.receiveOneLogtail(t.Context(), nil))
		}
		a := wait()
		<-stream.requests
		b := wait()
		synctest.Wait()
		reply(moerr.ErrInternal)
		for _, res := range []<-chan error{a, b} {
			err := <-res
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "%v", err)
			require.ErrorContains(t, err, "database 1000 table 9000")
		}
		// Let the client rate limiter advance before the next request.
		x := wait()
		select {
		case <-stream.requests:
			reply(moerr.OkExpectedEOB)
			require.True(t, moerr.IsMoErrCode(<-x, moerr.ErrNoSuchTable))
		case err := <-x:
			t.Fatalf("retry returned before sending a request: %v", err)
		}
	})
}

// A replacement may already exist by the time the first waiter polls.
func TestLogtailSubscriptionErrorIsAttemptLocal(t *testing.T) {
	const db, table = 10, 100
	client := new(service.LogtailClient)
	c := &PushClient{subscriber: newLogTailSubscriber()}
	c.subscriber.swapClient(client)
	pending := &subEntry{dbID: db, state: Subscribing}
	c.subscribed.m = map[uint64]*subEntry{table: pending}

	c.failPendingSubscription(new(service.LogtailClient), db, table)
	c.failPendingSubscription(client, db+1, table)
	require.Same(t, pending, c.subscribed.m[table])
	c.failPendingSubscription(client, db, table)
	require.Empty(t, c.subscribed.m)

	replacement := &subEntry{dbID: db, state: Subscribing}
	c.subscribed.m[table] = replacement
	_, _, err := c.waitForSubscriptionChange(t.Context(), 0, db, table, Subscribing, pending)
	require.ErrorContains(t, err, "TN failed to collect logtail")
	require.False(t, replacement.retrySubscribe)
	for _, state := range []SubscribeState{SubRspReceived, Subscribed, Unsubscribing} {
		replacement.state = state
		c.failPendingSubscription(client, db, table)
		require.Same(t, replacement, c.subscribed.m[table])
		require.Equal(t, state, replacement.state)
	}
}
