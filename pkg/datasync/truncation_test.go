// Copyright 2021 - 2024 Matrix Origin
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

package datasync

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blockingTruncateClient holds the worker until the test releases the call.
type blockingTruncateClient struct {
	logservice.StandbyClient
	entered chan truncateCall
	release chan struct{}
}

type truncateCall struct {
	ctx context.Context
	lsn logservice.Lsn
}

func (c *blockingTruncateClient) Truncate(ctx context.Context, lsn logservice.Lsn) error {
	select {
	case c.entered <- truncateCall{ctx: ctx, lsn: lsn}:
	default:
	}
	<-c.release
	return c.StandbyClient.Truncate(ctx, lsn)
}

func TestTruncation_Create(t *testing.T) {
	defer leaktest.AfterTest(t)()
	rt := runtime.DefaultRuntime()

	t.Run("ok", func(t *testing.T) {
		var syncedLsn atomic.Uint64
		tr := newTruncation(
			*newCommon().withLog(rt.Logger()),
			&syncedLsn,
			withTruncateInterval(time.Millisecond),
		)
		assert.NotNil(t, tr)
		defer tr.Close()
	})

	t.Run("fail", func(t *testing.T) {
		tr := newTruncation(
			*newCommon().withLog(rt.Logger()),
			nil,
			withTruncateInterval(time.Millisecond),
		)
		assert.Nil(t, tr)
	})
}

func TestTruncation_Start(t *testing.T) {
	defer leaktest.AfterTest(t)()
	rt := runtime.DefaultRuntime()

	t.Run("context canceled", func(t *testing.T) {
		fn := func(t *testing.T, s *logservice.Service, cfg logservice.ClientConfig, c logservice.Client) {
			var syncedLsn atomic.Uint64
			tr := newTruncation(
				*newCommon(),
				&syncedLsn,
				withTruncateInterval(time.Millisecond),
			)
			defer tr.Close()

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			tr.Start(ctx)
		}
		logservice.RunClientTest(t, false, nil, fn)
	})

	t.Run("truncate cancel", func(t *testing.T) {
		fn := func(t *testing.T, s *logservice.Service, cfg logservice.ClientConfig, c logservice.Client) {
			var syncedLsn atomic.Uint64
			tr := newTruncation(
				*newCommon().withLog(rt.Logger()),
				&syncedLsn,
				withTruncateInterval(time.Millisecond),
			)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			lsn, err := c.Append(ctx, c.GetLogRecord(1))
			require.NoError(t, err)
			require.NotZero(t, lsn)
			syncedLsn.Store(uint64(lsn))
			blocked := &blockingTruncateClient{
				StandbyClient: c.(logservice.StandbyClient),
				entered:       make(chan truncateCall, 1),
				release:       make(chan struct{}),
			}
			tr.(*truncation).client.client = blocked
			done := make(chan struct{})
			go func() {
				defer close(done)
				tr.Start(ctx)
			}()
			defer func() {
				cancel()
				close(blocked.release)
				// RunClientTest owns the same client and closes it on return.
				// Never return to it while the worker can still use the client.
				<-done
				tr.Close()
			}()
			select {
			case call := <-blocked.entered:
				require.Equal(t, lsn, call.lsn)
				cancel()
				require.ErrorIs(t, call.ctx.Err(), context.Canceled)
			case <-ctx.Done():
				t.Fatal("truncation worker did not enter the client")
			}
		}
		logservice.RunClientTest(t, false, nil, fn)
	})

	t.Run("truncate ok", func(t *testing.T) {
		fn := func(t *testing.T, s *logservice.Service, cfg logservice.ClientConfig, c logservice.Client) {
			var syncedLsn atomic.Uint64
			tr := newTruncation(
				*newCommon().withLog(rt.Logger()),
				&syncedLsn,
				withTruncateInterval(time.Millisecond),
			)
			defer tr.Close()
			tr.(*truncation).client.client = c.(logservice.StandbyClient)
			trun := tr.(*truncation)

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			lsn, err := c.Append(ctx, c.GetLogRecord(1))
			require.NoError(t, err)
			require.NotZero(t, lsn)
			trun.syncedLSN.Store(uint64(lsn))
			require.NoError(t, trun.truncate(ctx))
			assert.Equal(t, uint64(lsn), trun.lastTruncateLsn)
			truncated, err := trun.client.getTruncatedLsn(ctx)
			assert.NoError(t, err)
			assert.Equal(t, uint64(lsn), truncated)
		}
		logservice.RunClientTest(t, false, nil, fn)
	})
}
