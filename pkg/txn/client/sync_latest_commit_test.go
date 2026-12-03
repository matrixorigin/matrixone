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

package client

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/stretchr/testify/require"
)

func TestSyncLatestCommitTSCancellationAndSuccess(t *testing.T) {
	ts := timestamp.Timestamp{PhysicalTime: 100}
	waiter := &blockingTimestampWaiter{entered: make(chan struct{}, 1)}
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		alreadyCanceled, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, tc.SyncLatestCommitTS(alreadyCanceled, ts), context.Canceled)
		require.True(t, tc.GetLatestCommitTS().IsEmpty())

		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() { result <- tc.SyncLatestCommitTS(ctx, ts) }()
		select {
		case <-waiter.entered:
		case <-time.After(time.Second):
			t.Fatal("timestamp wait was not reached")
		}
		cancel()
		select {
		case err := <-result:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("timestamp wait did not observe cancellation")
		}
		require.Equal(t, ts, tc.GetLatestCommitTS())
		require.Zero(t, tc.GetSyncLatestCommitTSTimes())
	}, WithTimestampWaiter(waiter))

	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		require.NoError(t, tc.SyncLatestCommitTS(context.Background(), ts))
		require.Equal(t, ts, tc.GetLatestCommitTS())
		require.EqualValues(t, 1, tc.GetSyncLatestCommitTSTimes())
	}, WithTimestampWaiter(immediateTimestampWaiter{}))

	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		require.NoError(t, tc.SyncLatestCommitTS(context.Background(), ts))
		require.Equal(t, ts, tc.GetLatestCommitTS())
		require.EqualValues(t, 1, tc.GetSyncLatestCommitTSTimes())
	})
}

func TestSyncLatestCommitTSPreservesSelectedSuccess(t *testing.T) {
	waiter := &selectedSuccessTimestampWaiter{
		entered: make(chan struct{}), notify: make(chan struct{}),
		selected: make(chan struct{}), release: make(chan struct{}),
	}
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- tc.SyncLatestCommitTS(ctx, timestamp.Timestamp{PhysicalTime: 10}) }()
		<-waiter.entered
		close(waiter.notify)
		<-waiter.selected
		cancel()
		close(waiter.release)
		require.NoError(t, <-result)
		require.EqualValues(t, 1, tc.GetSyncLatestCommitTSTimes())
	}, WithTimestampWaiter(waiter))
}

type commitDeadlineWaiter struct {
	immediateTimestampWaiter
	observe func(context.Context, timestamp.Timestamp)
}

func (w commitDeadlineWaiter) GetTimestamp(ctx context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
	w.observe(ctx, ts)
	return ts, nil
}

func TestSyncLatestCommitTSBoundsVisibilityWait(t *testing.T) {
	ts := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 6}
	const limit = 5 * time.Minute
	for _, tc := range []struct {
		name   string
		budget time.Duration
	}{
		{name: "caller without deadline"},
		{name: "shorter caller deadline", budget: time.Minute},
		{name: "longer caller deadline", budget: time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.budget != 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.budget)
				defer cancel()
			}
			var deadline time.Time
			waiter := commitDeadlineWaiter{observe: func(waitCtx context.Context, wanted timestamp.Timestamp) {
				require.Equal(t, ts, wanted)
				var ok bool
				deadline, ok = waitCtx.Deadline()
				require.True(t, ok)
			}}

			RunTxnTests(func(tcClient TxnClient, _ rpc.TxnSender) {
				start := time.Now()
				require.NoError(t, tcClient.SyncLatestCommitTS(ctx, ts))
				if tc.budget > 0 && tc.budget < limit {
					parentDeadline, _ := ctx.Deadline()
					require.Equal(t, parentDeadline, deadline)
				} else {
					require.False(t, deadline.Before(start.Add(limit)))
					require.False(t, deadline.After(time.Now().Add(limit)))
				}
			}, WithTimestampWaiter(waiter))
		})
	}
}
