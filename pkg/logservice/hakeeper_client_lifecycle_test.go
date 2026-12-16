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

package logservice

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/require"
)

type lifecycleRPCClient struct {
	morpc.RPCClient
	send  func(context.Context, morpc.Message) (*morpc.Future, error)
	close func() error
}

func (c *lifecycleRPCClient) Send(ctx context.Context, _ string, msg morpc.Message) (*morpc.Future, error) {
	return c.send(ctx, msg)
}

func (c *lifecycleRPCClient) Close() error { return c.close() }

func lifecycleHAKeeperClient(rpc morpc.RPCClient) *hakeeperClient {
	pool := &sync.Pool{}
	pool.New = func() any { return &RPCRequest{pool: pool} }
	return &hakeeperClient{client: rpc, pool: pool, addr: "test"}
}

func TestManagedHAKeeperCloseDuringRetry(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"native_reset", syscall.ECONNRESET},
		{"backend_closed", moerr.NewBackendClosedNoCtx()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				oldNew, oldSend, oldInterval := newHAKeeperClientFunc, sendCNAllocateIDFunc, hakeeperClientRetryInterval
				defer func() {
					newHAKeeperClientFunc, sendCNAllocateIDFunc, hakeeperClientRetryInterval = oldNew, oldSend, oldInterval
				}()
				hakeeperClientRetryInterval = time.Hour
				started := make(chan struct{})
				creates, sends := 0, 0
				newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
					creates++
					return &hakeeperClient{}, nil
				}
				sendCNAllocateIDFunc = func(_ *hakeeperClient, _ context.Context, _ string, _ uint64) (uint64, error) {
					sends++
					if sends == 1 {
						close(started)
					}
					return 0, tc.err
				}
				c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
				ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
				defer cancel()
				done := make(chan error, 1)
				go func() { _, err := c.AllocateID(ctx); done <- err }()
				<-started
				before := time.Now()
				require.NoError(t, c.Close())
				err := <-done
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), "%v", err)
				require.Equal(t, before, time.Now(), "Close must wake the retry without waiting for its timer")
				require.Equal(t, 1, creates)
				require.Equal(t, 1, sends)
				require.Nil(t, c.mu.client)
			})
		})
	}
}

func TestManagedHAKeeperAdmissionAfterClose(t *testing.T) {
	c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
	c.alloc.shared = allocID{nextID: 1, lastID: 2}
	c.alloc.byKey = map[string]*allocID{"key": {nextID: 1, lastID: 2}}
	require.NoError(t, c.Close())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := c.AllocateID(ctx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), "%v", err)
	_, err = c.AllocateIDByKeyWithBatch(ctx, "key", 1)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), "%v", err)
	_, err = c.AllocateIDByKeyWithRequestID(ctx, "key", 1, "request")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), "%v", err)
	_, err = c.GetClusterDetails(ctx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), "%v", err)
	require.NoError(t, c.Close())
}

func TestManagedHAKeeperCloseDuringSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, closed := make(chan struct{}), make(chan struct{})
		c := &managedHAKeeperClient{}
		c.mu.client = lifecycleHAKeeperClient(&lifecycleRPCClient{
			send: func(context.Context, morpc.Message) (*morpc.Future, error) {
				close(started)
				<-closed
				return nil, morpc.ErrClientClosing
			},
			close: func() error { close(closed); return nil },
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := c.AllocateIDByKeyWithBatch(ctx, "key", 1); done <- err }()
		<-started
		require.NoError(t, c.Close())
		require.True(t, moerr.IsMoErrCode(<-done, moerr.ErrClientClosed))
		require.Nil(t, c.mu.client)
	})
}

func TestManagedHAKeeperLateFailureKeepsReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldNew := newHAKeeperClientFunc
		defer func() { newHAKeeperClientFunc = oldNew }()
		firstStarted, secondStarted := make(chan struct{}), make(chan struct{})
		releaseFirst, releaseSecond := make(chan struct{}), make(chan struct{})
		rebuilding, publish := make(chan struct{}), make(chan struct{})
		defer func() {
			for _, ch := range []chan struct{}{releaseFirst, releaseSecond, publish} {
				select {
				case <-ch:
				default:
					close(ch)
				}
			}
		}()
		var sends, oldCloses, newCloses atomic.Int32
		oldRPC := &lifecycleRPCClient{
			send: func(context.Context, morpc.Message) (*morpc.Future, error) {
				switch sends.Add(1) {
				case 1:
					close(firstStarted)
					<-releaseFirst
				case 2:
					close(secondStarted)
					<-releaseSecond
					return nil, morpc.ErrClientClosing
				case 3:
					<-rebuilding
					return nil, moerr.NewClientClosedNoCtx()
				default:
					panic("unexpected old-generation request")
				}
				return nil, syscall.ECONNRESET
			},
			close: func() error { oldCloses.Add(1); return nil },
		}
		newRPC := &lifecycleRPCClient{
			send:  func(context.Context, morpc.Message) (*morpc.Future, error) { return nil, context.Canceled },
			close: func() error { newCloses.Add(1); return nil },
		}
		oldClient, newClient := lifecycleHAKeeperClient(oldRPC), lifecycleHAKeeperClient(newRPC)
		var creates atomic.Int32
		newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
			if creates.Add(1) != 1 {
				return nil, context.Canceled
			}
			close(rebuilding)
			<-publish
			return newClient, nil
		}
		c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
		c.mu.client = oldClient
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		firstDone, secondDone := make(chan error, 1), make(chan error, 1)
		go func() { _, err := c.GetClusterDetails(ctx); firstDone <- err }()
		<-firstStarted
		go func() { _, err := c.GetClusterDetails(ctx); secondDone <- err }()
		<-secondStarted
		// A failed reservation arrives while the replacement is still
		// being constructed. Its deadline must not wait for publication.
		short, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		reservation := make(chan error, 1)
		go func() { _, err := c.AllocateIDByKey(short, "conn"); reservation <- err }()
		synctest.Wait()
		require.EqualValues(t, 3, sends.Load())
		before := time.Now()
		close(releaseFirst)
		<-rebuilding
		require.Equal(t, hakeeperClientRetryInterval, time.Since(before), "reconstruction must back off")
		select {
		case err := <-reservation:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-ctx.Done():
			t.Fatal("stale failure waited for the replacement")
		}
		close(publish)
		require.ErrorIs(t, <-firstDone, context.Canceled)
		before = time.Now()
		close(releaseSecond)
		require.ErrorIs(t, <-secondDone, context.Canceled)
		require.Equal(t, before, time.Now(), "a published replacement is ready immediately")
		require.EqualValues(t, 1, oldCloses.Load())
		require.Zero(t, newCloses.Load())
		require.Same(t, newClient, c.mu.client)
		require.NoError(t, c.Close())
		require.EqualValues(t, 1, newCloses.Load())
	})
}

func TestManagedHAKeeperResetCleanupFailure(t *testing.T) {
	oldSend := sendCNAllocateIDFunc
	defer func() { sendCNAllocateIDFunc = oldSend }()
	cleanupErr := errors.New("injected close failure")
	var closes atomic.Int32
	rpc := &lifecycleRPCClient{close: func() error { closes.Add(1); return cleanupErr }}
	client := lifecycleHAKeeperClient(rpc)
	c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
	c.mu.client = client
	sendCNAllocateIDFunc = func(got *hakeeperClient, _ context.Context, _ string, _ uint64) (uint64, error) {
		require.Same(t, client, got)
		return 0, syscall.ECONNRESET
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := c.AllocateID(ctx)
	require.ErrorIs(t, err, syscall.ECONNRESET)
	require.Nil(t, c.mu.client)
	require.ErrorIs(t, c.Close(), cleanupErr)
	require.ErrorIs(t, c.Close(), cleanupErr)
	require.EqualValues(t, 1, closes.Load())
	_, err = c.AllocateID(ctx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), "%v", err)
}

func TestManagedHAKeeperConcurrentCloseJoinsCleanup(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	cleanupErr := errors.New("injected close failure")
	var closes atomic.Int32
	rpc := &lifecycleRPCClient{close: func() error { closes.Add(1); close(started); <-release; return cleanupErr }}
	c := &managedHAKeeperClient{}
	c.mu.client = lifecycleHAKeeperClient(rpc)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- c.Close() }()
	<-started
	secondStarted := make(chan struct{})
	go func() { close(secondStarted); second <- c.Close() }()
	<-secondStarted
	// New requests must see shutdown even while both Close calls are
	// waiting for the transport to finish cleanup.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := c.GetClusterDetails(ctx)
	close(release)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), "%v", err)
	require.ErrorIs(t, <-first, cleanupErr)
	require.ErrorIs(t, <-second, cleanupErr)
	require.ErrorIs(t, c.Close(), cleanupErr)
	require.EqualValues(t, 1, closes.Load())
}

func TestManagedHAKeeperCanceledConstructorCleansClient(t *testing.T) {
	for _, phase := range []string{"initial", "replacement"} {
		t.Run(phase, func(t *testing.T) {
			oldNew, oldSend := newHAKeeperClientFunc, sendCNAllocateIDFunc
			defer func() { newHAKeeperClientFunc, sendCNAllocateIDFunc = oldNew, oldSend }()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var closes atomic.Int32
			rpc := &lifecycleRPCClient{close: func() error { closes.Add(1); return nil }}
			newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
				cancel()
				return lifecycleHAKeeperClient(rpc), nil
			}
			sendCNAllocateIDFunc = func(*hakeeperClient, context.Context, string, uint64) (uint64, error) {
				t.Fatal("must not send after cancellation")
				return 0, nil
			}
			if phase == "initial" {
				c, err := newManagedHAKeeperClient(ctx, "", HAKeeperClientConfig{})
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, c)
			} else {
				c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
				_, err := c.AllocateID(ctx)
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, c.mu.client)
				require.NoError(t, c.Close())
			}
			require.EqualValues(t, 1, closes.Load())
		})
	}
}

func TestManagedHAKeeperCanceledAdmissionPreservesCache(t *testing.T) {
	c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
	c.alloc.shared = allocID{nextID: 1, lastID: 2}
	c.alloc.byKey = map[string]*allocID{"key": {nextID: 5, lastID: 6}}
	canceled, cancel := context.WithTimeout(context.Background(), time.Second)
	cancel()
	_, err := c.AllocateID(canceled)
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.AllocateIDByKeyWithBatch(canceled, "key", 1)
	require.ErrorIs(t, err, context.Canceled)
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	id, err := c.AllocateID(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(1), id)
	id, err = c.AllocateIDByKeyWithBatch(ctx, "key", 1)
	require.NoError(t, err)
	require.Equal(t, uint64(5), id)
	require.NoError(t, c.Close())
}

func TestManagedHAKeeperCompletedResultWinsCancellation(t *testing.T) {
	oldNew, oldSend := newHAKeeperClientFunc, sendCNAllocateIDFunc
	defer func() { newHAKeeperClientFunc, sendCNAllocateIDFunc = oldNew, oldSend }()
	newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
		return &hakeeperClient{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	sendCNAllocateIDFunc = func(*hakeeperClient, context.Context, string, uint64) (uint64, error) { cancel(); return 42, nil }
	c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
	id, err := c.AllocateID(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(42), id)
	require.NoError(t, c.Close())
}

func TestManagedHAKeeperHonorsBackendWaitDeadline(t *testing.T) {
	t.Run("selected_failure_is_returned_without_another_attempt", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"native_reset", syscall.ECONNRESET},
			{"backend_closed", moerr.NewBackendClosedNoCtx()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				oldNew, oldSend := newHAKeeperClientFunc, sendCNAllocateIDFunc
				defer func() { newHAKeeperClientFunc, sendCNAllocateIDFunc = oldNew, oldSend }()
				newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
					t.Fatal("must not start another client generation")
					return nil, nil
				}
				sends := 0
				sendCNAllocateIDFunc = func(*hakeeperClient, context.Context, string, uint64) (uint64, error) {
					sends++
					return 0, tc.err
				}
				parent, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				ctx := morpc.WithBackendWaitDeadline(parent, time.Now().Add(500*time.Millisecond))
				c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
				c.mu.client = &hakeeperClient{}
				_, err := c.AllocateID(ctx)
				require.ErrorIs(t, err, tc.err)
				require.Equal(t, 1, sends)
				require.NoError(t, parent.Err())
				require.NoError(t, c.Close())
			})
		}
	})
	t.Run("legacy_eof_retry_is_preserved", func(t *testing.T) {
		oldNew, oldSend, oldInterval := newHAKeeperClientFunc, sendCNAllocateIDFunc, hakeeperClientRetryInterval
		defer func() {
			newHAKeeperClientFunc, sendCNAllocateIDFunc, hakeeperClientRetryInterval = oldNew, oldSend, oldInterval
		}()
		hakeeperClientRetryInterval = 0
		newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
			return &hakeeperClient{}, nil
		}
		sends := 0
		sendCNAllocateIDFunc = func(*hakeeperClient, context.Context, string, uint64) (uint64, error) {
			sends++
			if sends == 1 {
				return 0, io.EOF
			}
			return 42, nil
		}
		parent, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		ctx := morpc.WithBackendWaitDeadline(parent, time.Now().Add(500*time.Millisecond))
		c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
		id, err := c.AllocateID(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(42), id)
		require.Equal(t, 2, sends)
		require.NoError(t, c.Close())
	})

	t.Run("expired_budget_rejects_construction_but_not_cached_id", func(t *testing.T) {
		oldNew := newHAKeeperClientFunc
		defer func() { newHAKeeperClientFunc = oldNew }()
		newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
			t.Fatal("must not construct a client after the backend budget")
			return nil, nil
		}
		parent, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		ctx := morpc.WithBackendWaitDeadline(parent, time.Now().Add(-time.Second))
		c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
		_, err := newManagedHAKeeperClient(ctx, "", HAKeeperClientConfig{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect), "%v", err)
		c.alloc.shared = allocID{nextID: 1, lastID: 1}
		id, err := c.AllocateID(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(1), id)
		require.NoError(t, c.Close())
	})
	t.Run("completed_close_or_cancel_precedes_failure", func(t *testing.T) {
		parent, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		ctx := morpc.WithBackendWaitDeadline(parent, time.Now().Add(-time.Second))
		c := &managedHAKeeperClient{}
		require.NoError(t, c.Close())
		err := c.waitRetry(ctx, syscall.ECONNRESET)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), "%v", err)
		cancel()
		require.ErrorIs(t, c.waitRetry(ctx, syscall.ECONNRESET), context.Canceled)
	})
	t.Run("inflight_request_keeps_parent_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			oldNew, oldSend := newHAKeeperClientFunc, sendCNAllocateIDFunc
			defer func() { newHAKeeperClientFunc, sendCNAllocateIDFunc = oldNew, oldSend }()
			newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
				return &hakeeperClient{}, nil
			}
			sendCNAllocateIDFunc = func(_ *hakeeperClient, requestCtx context.Context, _ string, _ uint64) (uint64, error) {
				time.Sleep(60 * time.Millisecond)
				require.NoError(t, requestCtx.Err(), "the backend wait budget must not cancel an in-flight request")
				return 42, nil
			}
			parent, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			ctx := morpc.WithBackendWaitDeadline(parent, time.Now().Add(30*time.Millisecond))
			c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
			id, err := c.AllocateID(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(42), id)
			require.NoError(t, c.Close())
		})
	})
}

type timeoutBackendFactory struct {
	started chan struct{}
	release chan struct{}
	starts  atomic.Int32
}

func (f *timeoutBackendFactory) Create(string, ...morpc.BackendOption) (morpc.Backend, error) {
	if f.starts.Add(1) == 1 {
		close(f.started)
	}
	<-f.release
	return nil, errors.New("test backend released")
}

func TestManagedHAKeeperHonorsMORPCCreateTimeout(t *testing.T) {
	f := &timeoutBackendFactory{started: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	rpc, err := morpc.NewClient("hakeeper-create-timeout-test", f,
		morpc.WithClientAutoCreateWaitTimeout(20*time.Millisecond),
		morpc.WithClientDisableCircuitBreaker())
	require.NoError(t, err)
	t.Cleanup(func() { releaseOnce.Do(func() { close(f.release) }); _ = rpc.Close() })
	wrapped := &lifecycleRPCClient{
		send:  func(ctx context.Context, msg morpc.Message) (*morpc.Future, error) { return rpc.Send(ctx, "test", msg) },
		close: func() error { releaseOnce.Do(func() { close(f.release) }); return rpc.Close() },
	}
	oldNew := newHAKeeperClientFunc
	defer func() { newHAKeeperClientFunc = oldNew }()
	attempts := 0
	newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
		attempts++
		return nil, context.Canceled
	}
	c := &managedHAKeeperClient{}
	c.mu.client = lifecycleHAKeeperClient(wrapped)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := c.GetClusterDetails(ctx); done <- err }()
	<-f.started
	err = <-done
	require.ErrorIs(t, err, morpc.ErrBackendCreateTimeout)
	require.Zero(t, attempts)
	require.EqualValues(t, 1, f.starts.Load())
	require.NoError(t, c.Close())
}

func TestHAKeeperDiscoveryPropagatesCancellation(t *testing.T) {
	original := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = original }()
	queryShardInfoRawFn = func(ctx context.Context, _ string, _ string, _ uint64, _ bool, _ bool) (pb.ShardInfoQueryResult, bool, error) {
		require.Empty(t, GetBackendOptions(ctx))
		require.Empty(t, GetClientOptions(ctx))
		return pb.ShardInfoQueryResult{}, false, ctx.Err()
	}
	parent := SetClientOptions(SetBackendOptions(context.Background(), morpc.WithBackendConnectTimeout(time.Second)), morpc.WithClientAutoCreateWaitTimeout(time.Second))
	ctx, cancel := context.WithCancel(parent)
	cancel()
	_, err := connectByReverseProxy(ctx, "", "discovery", HAKeeperClientConfig{})
	require.ErrorIs(t, err, context.Canceled)
}

func TestIDRefillIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := sendCNAllocateIDFunc
		defer func() { sendCNAllocateIDFunc = old }()
		c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
		c.mu.client = &hakeeperClient{}
		started, release := make(chan struct{}), make(chan struct{})
		sendCNAllocateIDFunc = func(_ *hakeeperClient, ctx context.Context, key string, _ uint64) (uint64, error) {
			if key == "slow" {
				close(started)
				<-release
				return 0, context.DeadlineExceeded
			}
			return 1, nil
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		id, err := c.AllocateIDByKey(ctx, "cached")
		require.NoError(t, err)
		require.Equal(t, uint64(1), id)
		allocate := func() <-chan error {
			done := make(chan error, 1)
			go func() {
				_, err := c.AllocateIDByKey(ctx, "slow")
				done <- err
			}()
			return done
		}
		owner := allocate()
		defer func() {
			close(release)
			require.ErrorIs(t, <-owner, context.DeadlineExceeded)
		}()
		<-started
		id, err = c.AllocateIDByKey(ctx, "cached")
		require.NoError(t, err)
		require.Equal(t, uint64(2), id)
		id, err = c.AllocateID(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(1), id)

		short, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		_, err = c.AllocateIDByKey(short, "slow")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		waiter := allocate()
		synctest.Wait()
		require.NoError(t, c.Close())
		require.True(t, moerr.IsMoErrCode(<-waiter, moerr.ErrClientClosed))
	})
}

func TestIDRefillBurstAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := sendCNAllocateIDFunc
		defer func() { sendCNAllocateIDFunc = old }()
		const batch, n = 16, 128
		c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: batch}}
		c.mu.client = &hakeeperClient{}
		var calls atomic.Uint64
		started, release := make(chan struct{}), make(chan struct{})
		sendCNAllocateIDFunc = func(_ *hakeeperClient, _ context.Context, _ string, size uint64) (uint64, error) {
			call := calls.Add(1)
			if call == 1 {
				close(started)
				<-release
				return 0, context.DeadlineExceeded
			}
			return 1 + (call-2)*size, nil
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		type result struct {
			id  uint64
			err error
		}
		results := make(chan result, n+1)
		allocate := func() {
			id, err := c.AllocateIDByKey(ctx, "conn")
			results <- result{id, err}
		}
		go allocate()
		<-started
		for range n {
			go allocate()
		}
		synctest.Wait()
		beforeRelease := calls.Load()
		close(release)
		require.Equal(t, uint64(1), beforeRelease)
		seen := make(map[uint64]bool)
		for range n + 1 {
			r := <-results
			if r.err != nil {
				require.ErrorIs(t, r.err, context.DeadlineExceeded)
				continue
			}
			require.True(t, r.id > 0 && r.id <= n)
			seen[r.id] = true
		}
		require.Len(t, seen, n)
		require.Equal(t, uint64(1+n/batch), calls.Load())
	})
}

func TestIDRefillDuringClientConstruction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := newHAKeeperClientFunc
		defer func() { newHAKeeperClientFunc = old }()
		started, release := make(chan struct{}), make(chan struct{})
		cleanupErr := errors.New("unpublished client cleanup failed")
		client := lifecycleHAKeeperClient(&lifecycleRPCClient{close: func() error { return cleanupErr }})
		newHAKeeperClientFunc = func(ctx context.Context, _ string, _ HAKeeperClientConfig) (*hakeeperClient, error) {
			close(started)
			select {
			case <-release:
				return client, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := c.AllocateIDByKey(ctx, "first")
			done <- err
		}()
		finish := sync.OnceFunc(func() { close(release) })
		defer finish()
		<-started
		short, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		_, err := c.AllocateIDByKey(short, "second")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, ctx.Err())

		// Shutdown must reject the unpublished client and join its cleanup.
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		synctest.Wait()
		select {
		case <-closed:
			t.Fatal("Close returned before construction finished")
		default:
		}
		finish()
		require.True(t, moerr.IsMoErrCode(<-done, moerr.ErrClientClosed))
		require.ErrorIs(t, <-closed, cleanupErr)
		require.ErrorIs(t, c.Close(), cleanupErr)
		require.Nil(t, c.mu.client)
	})
}

func TestIDRefillAfterPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldNew, oldSend := newHAKeeperClientFunc, sendCNAllocateIDFunc
		defer func() { newHAKeeperClientFunc, sendCNAllocateIDFunc = oldNew, oldSend }()
		c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		allocate := func() (uint64, error) { return c.AllocateIDByKey(ctx, "key") }
		newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
			panic("discovery")
		}
		require.PanicsWithValue(t, "discovery", func() { _, _ = allocate() })

		newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
			return &hakeeperClient{}, nil
		}
		var attempts atomic.Int32
		waiter := make(chan uint64, 1)
		sendCNAllocateIDFunc = func(*hakeeperClient, context.Context, string, uint64) (uint64, error) {
			if attempts.Add(1) == 1 {
				go func() {
					id, err := allocate()
					if err != nil {
						t.Errorf("waiting allocation failed: %v", err)
					}
					waiter <- id
				}()
				synctest.Wait()
				panic("send")
			}
			return 42, nil
		}
		require.PanicsWithValue(t, "send", func() { _, _ = allocate() })
		require.Equal(t, uint64(42), <-waiter)
		id, err := allocate()
		require.NoError(t, err)
		require.Equal(t, uint64(43), id)
		require.EqualValues(t, 2, attempts.Load())
	})
}
