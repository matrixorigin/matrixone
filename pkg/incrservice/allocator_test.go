// Copyright 2023 Matrix Origin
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

package incrservice

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/stretchr/testify/require"
)

func TestAlloc(t *testing.T) {
	runAllocatorTests(
		t,
		func(a valueAllocator) {
			ctx, cancel := context.WithCancel(defines.AttachAccountId(context.Background(), catalog.System_Account))
			defer cancel()

			cases := []struct {
				key        string
				count      int
				step       int
				expectFrom uint64
				expectTo   uint64
			}{
				{
					key:        "k1",
					count:      1,
					step:       1,
					expectFrom: 1,
					expectTo:   2,
				},
				{
					key:        "k1",
					count:      1,
					step:       1,
					expectFrom: 2,
					expectTo:   3,
				},
				{
					key:        "k1",
					count:      2,
					step:       1,
					expectFrom: 3,
					expectTo:   5,
				},
				{
					key:        "k2",
					count:      2,
					step:       3,
					expectFrom: 3,
					expectTo:   9,
				},
				{
					key:        "k2",
					count:      2,
					step:       3,
					expectFrom: 9,
					expectTo:   15,
				},
			}

			for _, c := range cases {
				require.NoError(t,
					a.(*allocator).store.Create(
						ctx,
						0,
						[]AutoColumn{
							{
								ColName: c.key,
								Offset:  0,
								Step:    uint64(c.step),
							},
						},
						nil))
				from, to, _, err := a.allocate(ctx, 0, c.key, c.count, nil)
				require.NoError(t, err)
				require.Equal(t, c.expectFrom, from)
				require.Equal(t, c.expectTo, to)
			}
		})
}

func TestAsyncAlloc(t *testing.T) {
	runAllocatorTests(
		t,
		func(a valueAllocator) {
			ctx, cancel := context.WithCancel(defines.AttachAccountId(context.Background(), catalog.System_Account))
			defer cancel()

			cases := []struct {
				key        string
				count      int
				step       int
				expectFrom uint64
				expectTo   uint64
			}{
				{
					key:        "k1",
					count:      1,
					step:       1,
					expectFrom: 1,
					expectTo:   2,
				},
				{
					key:        "k1",
					count:      1,
					step:       1,
					expectFrom: 2,
					expectTo:   3,
				},
				{
					key:        "k1",
					count:      2,
					step:       1,
					expectFrom: 3,
					expectTo:   5,
				},
				{
					key:        "k2",
					count:      2,
					step:       3,
					expectFrom: 3,
					expectTo:   9,
				},
				{
					key:        "k2",
					count:      2,
					step:       3,
					expectFrom: 9,
					expectTo:   15,
				},
			}

			for _, c := range cases {
				require.NoError(t,
					a.(*allocator).store.Create(
						ctx,
						0,
						[]AutoColumn{
							{
								ColName: c.key,
								Offset:  0,
								Step:    uint64(c.step),
							},
						},
						nil))
				var wg sync.WaitGroup
				wg.Add(1)
				a.asyncAllocate(
					ctx,
					0,
					c.key,
					c.count,
					nil,
					func(from, to uint64, allocateAt timestamp.Timestamp, err error) {
						defer wg.Done()
						require.NoError(t, err)
						require.Equal(t, c.expectFrom, from)
						require.Equal(t, c.expectTo, to)
					})
				wg.Wait()
			}
		})
}

func TestAllocatorEnqueueHoldsCloseLockUntilSendCompletes(t *testing.T) {
	a := &allocator{c: make(chan action, 1), done: make(chan struct{})}
	a.c <- action{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- a.enqueue(ctx, action{}) }()

	require.Eventually(t, func() bool {
		if a.mu.TryLock() {
			a.mu.Unlock()
			return false
		}
		return true
	}, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
}

func TestAllocatorCloseDrainsAcceptedActions(t *testing.T) {
	runAllocatorTests(t, func(va valueAllocator) {
		a := va.(*allocator)
		ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
		require.NoError(t, a.store.Create(ctx, 0, []AutoColumn{{ColName: "auto", Step: 1}}, nil))
		var completed atomic.Int64
		for range 100 {
			require.NoError(t, a.asyncAllocate(ctx, 0, "auto", 1, nil,
				func(uint64, uint64, timestamp.Timestamp, error) { completed.Add(1) }))
		}
		a.close()
		require.Equal(t, int64(100), completed.Load())
	})
}

type tableBlockingAllocateStore struct {
	IncrValueStore
	mu      sync.Mutex
	blockID uint64
	started chan struct{}
	release chan struct{}
	exited  atomic.Bool
}

func (s *tableBlockingAllocateStore) Allocate(
	ctx context.Context,
	tableID uint64,
	col string,
	count int,
	txnOp client.TxnOperator,
) (uint64, uint64, timestamp.Timestamp, error) {
	s.mu.Lock()
	shouldBlock := tableID == s.blockID && s.started != nil
	started := s.started
	release := s.release
	if shouldBlock {
		s.started = nil
	}
	s.mu.Unlock()
	if shouldBlock {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		defer s.exited.Store(true)
		if err := context.Cause(ctx); err != nil {
			return 0, 0, timestamp.Timestamp{}, err
		}
	}
	return s.IncrValueStore.Allocate(ctx, tableID, col, count, txnOp)
}

func TestAllocatorOwnerGatePerTableIsolationRefcountCleanupAndCloseJoin(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		base := NewMemStore()
		started := make(chan struct{})
		release := make(chan struct{})
		store := &tableBlockingAllocateStore{
			IncrValueStore: base,
			blockID:        10,
			started:        started,
			release:        release,
		}
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		require.NoError(t, base.Create(ctx, 10, []AutoColumn{{TableID: 10, ColName: "id", ColIndex: 0, Step: 1}}, op))
		require.NoError(t, base.Create(ctx, 20, []AutoColumn{{TableID: 20, ColName: "id", ColIndex: 0, Step: 1}}, op))

		a := newValueAllocator(ctx, "", store).(*allocator)
		defer a.close()

		// 1. Already-canceled caller must never be admitted and must not leak a gate.
		for range 32 {
			canceledCtx, cancel := context.WithCancel(ctx)
			cancel()
			_, _, err := a.admitOwner(canceledCtx, 99)
			require.ErrorIs(t, err, context.Canceled)
		}
		a.ownerMu.Lock()
		require.Empty(t, a.ownerGates)
		a.ownerMu.Unlock()

		// 2. Blocking owner operation on table 10 must not block table 20.
		t10Done := make(chan error, 1)
		go func() {
			_, _, _, e := a.allocate(ctx, 10, "id", 1, op)
			t10Done <- e
		}()
		<-started

		t20Done := make(chan error, 1)
		go func() {
			_, _, _, e := a.allocate(ctx, 20, "id", 1, op)
			t20Done <- e
		}()
		select {
		case err := <-t20Done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("unrelated table 20 owner op blocked behind table 10")
		}

		// Second waiter on table 10 serializes behind the first and cancels cleanly.
		waitCtx, cancelWait := context.WithCancel(ctx)
		t10Waiter := make(chan error, 1)
		go func() {
			_, _, _, e := a.allocate(waitCtx, 10, "id", 1, op)
			t10Waiter <- e
		}()
		require.Eventually(t, func() bool {
			a.ownerMu.Lock()
			defer a.ownerMu.Unlock()
			g := a.ownerGates[10]
			return g != nil && g.refs == 2
		}, 2*time.Second, time.Millisecond)
		cancelWait()
		require.ErrorIs(t, <-t10Waiter, context.Canceled)

		close(release)
		require.NoError(t, <-t10Done)
		a.ownerMu.Lock()
		require.Empty(t, a.ownerGates, "ownerGates must delete entries once refcount drops to 0")
		a.ownerMu.Unlock()

		// 3. allocator.close() interrupts and joins an in-flight owner operation.
		started2 := make(chan struct{})
		release2 := make(chan struct{})
		store.mu.Lock()
		store.blockID = 10
		store.started = started2
		store.release = release2
		store.exited.Store(false)
		store.mu.Unlock()

		inFlightDone := make(chan error, 1)
		go func() {
			_, _, _, e := a.allocate(ctx, 10, "id", 1, op)
			inFlightDone <- e
		}()
		<-started2

		closed := make(chan struct{})
		go func() {
			a.close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			close(release2)
			t.Fatal("allocator.close() did not interrupt and join in-flight owner op")
		}
		require.True(t, store.exited.Load(), "close returned before in-flight owner store op exited")
		err = <-inFlightDone
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		a.ownerMu.Lock()
		require.Empty(t, a.ownerGates)
		a.ownerMu.Unlock()
	})
}

func runAllocatorTests(
	t *testing.T,
	fn func(valueAllocator),
) {
	sid := ""
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			defer leaktest.AfterTest(t)()
			a := newValueAllocator(t.Context(), sid, nil)
			defer a.close()
			fn(a)
		},
	)
}
