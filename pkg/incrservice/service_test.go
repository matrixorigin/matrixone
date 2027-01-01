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
	"errors"
	"fmt"
	"maps"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type setOffsetStore struct {
	IncrValueStore

	t           *testing.T
	forceCalled bool
	tableID     uint64
	colIndex    int
	offset      uint64
}

type failingGetColumnsStore struct {
	IncrValueStore

	mu              sync.Mutex
	err             error
	getColumnsCalls atomic.Int64
}

type blockingGetColumnsStore struct {
	IncrValueStore

	mu              sync.Mutex
	block           bool
	started         chan struct{}
	release         chan struct{}
	getColumnsCalls atomic.Int64
}

type blockingAllocateStore struct {
	IncrValueStore

	mu            sync.Mutex
	block         bool
	started       chan struct{}
	release       chan struct{}
	allocateCalls atomic.Int64
}

type deadlineCheckingForceSetOffsetStore struct {
	IncrValueStore
	deadline chan time.Time
}

func (s *deadlineCheckingForceSetOffsetStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colIndex int,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	deadline, ok := ctx.Deadline()
	if !ok {
		return errors.New("ForceSetOffset context has no deadline")
	}
	s.deadline <- deadline
	return s.IncrValueStore.ForceSetOffset(ctx, tableID, colIndex, colName, offset, txnOp)
}

func (s *blockingAllocateStore) blockNext() (<-chan struct{}, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.block = true
	s.started = make(chan struct{})
	s.release = make(chan struct{})
	var once sync.Once
	return s.started, func() { once.Do(func() { close(s.release) }) }
}

func (s *blockingAllocateStore) Allocate(
	ctx context.Context,
	tableID uint64,
	col string,
	count int,
	txnOp client.TxnOperator,
) (uint64, uint64, timestamp.Timestamp, error) {
	s.allocateCalls.Add(1)
	s.mu.Lock()
	block := s.block
	started := s.started
	release := s.release
	if block {
		s.block = false
	}
	s.mu.Unlock()
	if block {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return 0, 0, timestamp.Timestamp{}, context.Cause(ctx)
		}
	}
	return s.IncrValueStore.Allocate(ctx, tableID, col, count, txnOp)
}

type countingAllocator struct {
	asyncCalls atomic.Int64
	asyncErr   error
}

type observedDoneContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *observedDoneContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func mustGetTableCache(
	t *testing.T,
	s *service,
	ctx context.Context,
	tableID uint64,
) incrTableCache {
	t.Helper()
	cache, err := s.getTableCache(ctx, tableID)
	require.NoError(t, err)
	return cache
}

type countingIncrTableCache struct {
	tableID  uint64
	acquires atomic.Int64
	releases atomic.Int64
	commits  atomic.Int64
	retires  atomic.Int64
	closes   atomic.Int64
	retired  atomic.Bool
}

type blockingRetireIncrTableCache struct {
	*countingIncrTableCache
	started       chan struct{}
	releaseRetire chan struct{}
	once          sync.Once
}

type blockingCommitIncrTableCache struct {
	*countingIncrTableCache
	started       chan struct{}
	releaseCommit chan struct{}
	once          sync.Once
}

type observedRetireCache struct {
	incrTableCache
	retires atomic.Int64
}

func (c *observedRetireCache) retire() {
	c.retires.Add(1)
	c.incrTableCache.retire()
}

func (c *countingIncrTableCache) table() uint64 { return c.tableID }
func (c *countingIncrTableCache) epoch() uint32 { return 0 }
func (c *countingIncrTableCache) acquire()      { c.acquires.Add(1) }
func (c *countingIncrTableCache) release()      { c.releases.Add(1) }
func (c *countingIncrTableCache) retire() {
	if c.retired.CompareAndSwap(false, true) {
		c.retires.Add(1)
		_ = c.close()
	}
}
func (c *countingIncrTableCache) commit()               { c.commits.Add(1) }
func (c *countingIncrTableCache) columns() []AutoColumn { return nil }
func (c *countingIncrTableCache) insertAutoValues(context.Context, uint64, []*vector.Vector, int, int64) (uint64, error) {
	return 0, nil
}
func (c *countingIncrTableCache) currentValue(context.Context, uint64, int, IncrValueStore) (uint64, error) {
	return 0, nil
}
func (c *countingIncrTableCache) getLastAllocateTS(context.Context, int) (timestamp.Timestamp, error) {
	return timestamp.Timestamp{}, nil
}
func (c *countingIncrTableCache) adjust(context.Context, []AutoColumn) error { return nil }
func (c *countingIncrTableCache) close() error {
	c.closes.Add(1)
	return nil
}

func (c *blockingRetireIncrTableCache) retire() {
	c.once.Do(func() {
		close(c.started)
		<-c.releaseRetire
		c.countingIncrTableCache.retire()
	})
}

func (c *blockingCommitIncrTableCache) commit() {
	c.once.Do(func() {
		close(c.started)
		<-c.releaseCommit
		c.countingIncrTableCache.commit()
	})
}

func (a *countingAllocator) allocatePlanned(context.Context, uint64, string, offsetPlan, client.TxnOperator) error {
	return nil
}

func (a *countingAllocator) allocate(context.Context, uint64, string, int, client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	return 0, 0, timestamp.Timestamp{}, nil
}

func (a *countingAllocator) asyncAllocate(context.Context, uint64, string, int, client.TxnOperator, func(uint64, uint64, timestamp.Timestamp, error)) error {
	a.asyncCalls.Add(1)
	return a.asyncErr
}

func (a *countingAllocator) updateMinValue(context.Context, uint64, string, uint64, client.TxnOperator) error {
	return nil
}

func (a *countingAllocator) forceSetOffset(context.Context, uint64, int, string, uint64, client.TxnOperator) error {
	return nil
}

func (a *countingAllocator) close() {}

func (s *blockingGetColumnsStore) blockNext() (<-chan struct{}, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.block = true
	s.started = make(chan struct{})
	s.release = make(chan struct{})
	var once sync.Once
	return s.started, func() { once.Do(func() { close(s.release) }) }
}

func (s *blockingGetColumnsStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) ([]AutoColumn, error) {
	s.getColumnsCalls.Add(1)
	s.mu.Lock()
	block := s.block
	started := s.started
	release := s.release
	if block {
		s.block = false
	}
	s.mu.Unlock()
	if block {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
	}
	return s.IncrValueStore.GetColumns(ctx, tableID, txnOp)
}

func (s *failingGetColumnsStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) ([]AutoColumn, error) {
	s.getColumnsCalls.Add(1)
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.IncrValueStore.GetColumns(ctx, tableID, txnOp)
}

func (s *failingGetColumnsStore) failWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *setOffsetStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) ([]AutoColumn, error) {
	s.t.Fatalf("SetOffset should not read committed columns")
	return nil, nil
}

func (s *setOffsetStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colIndex int,
	_ string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	s.forceCalled = true
	s.tableID = tableID
	s.colIndex = colIndex
	s.offset = offset
	return nil
}

func TestCreate(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator) {
			s := ss[0]
			op := ops[0]

			def := newTestTableDef(2)
			require.NoError(t, s.Create(ctx, 0, def, op))

			s.mu.Lock()
			assert.Equal(t, 1, len(s.mu.tables))
			assert.Equal(t, 1, len(s.mu.creates))
			assert.NotNil(t, s.mu.creates[privateResetKey{txnID: string(op.Txn().ID), tableID: 0}])
			assert.Equal(t, 2, len(s.mu.tables[0].columns()))
			s.mu.Unlock()
			checkStoreCachesUncommitted(t, s.store.(*memStore), op, 2)

			require.NoError(t, op.Commit(ctx))
			s.mu.Lock()
			assert.Equal(t, 1, len(s.mu.tables))
			assert.Equal(t, 0, len(s.mu.creates))
			s.mu.Unlock()
			checkStoreCachesCommitted(t, s.store.(*memStore), 2)
		})
}

func TestCreateOnOtherService(t *testing.T) {
	runServiceTests(
		t,
		2,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator) {
			s := ss[0]
			op := ops[0]
			def := newTestTableDef(2)
			require.NoError(t, s.Create(ctx, 0, def, op))
			require.NoError(t, op.Commit(ctx))

			s2 := ss[1]
			tc, err := s2.acquireCommittedTableCache(ctx, 0)
			require.NoError(t, err)
			tc.release()
			s2.mu.Lock()
			assert.Equal(t, 1, len(s2.mu.tables))
			assert.Equal(t, 0, len(s2.mu.creates))
			s2.mu.Unlock()
		})
}

func TestReloadIncrCache(t *testing.T) {
	runServiceTests(
		t,
		2,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			s := ss[0]
			op := ops[0]
			def := newTestTableDef(1)
			require.NoError(t, s.Create(ctx, 0, def, op))
			require.NoError(t, op.Commit(ctx))

			s2 := ss[1]
			tc, err := s2.acquireCommittedTableCache(ctx, 0)
			require.NoError(t, err)
			tc.release()

			v := uint64(100000000)
			s.mu.Lock()
			c := s.mu.tables[0].(*tableCache)
			s.mu.Unlock()

			c.mu.Lock()
			cc := c.mu.cols[def[0].ColName]
			c.mu.Unlock()
			err = cc.updateTo(
				ctx,
				0,
				v,
				nil,
			)
			require.NoError(t, err)

			require.NoError(t, s2.Reload(ctx, 0))
			tc, err = s2.acquireCommittedTableCache(
				ctx,
				0,
			)
			require.NoError(t, err)
			defer tc.release()

			c = tc.(*tableCache)
			c.mu.Lock()
			cc = c.mu.cols[def[0].ColName]
			c.mu.Unlock()

			require.Equal(t, v+1, cc.ranges.current())
		})
}

func TestCurrentValueDoesNotHoldServiceLockDuringGetColumns(t *testing.T) {
	store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
	testCurrentValueIOAllowsDelete(t, store, store.blockNext)
}

func TestCurrentValueDoesNotHoldServiceLockDuringAllocation(t *testing.T) {
	store := &blockingAllocateStore{IncrValueStore: NewMemStore()}
	testCurrentValueIOAllowsDelete(t, store, store.blockNext)
}

func TestConcurrentColdCurrentValueUsesSingleBuild(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		defines.AttachAccountId(context.Background(), catalog.System_Account),
		10*time.Second,
	)
	defer cancel()
	allocateStore := &blockingAllocateStore{IncrValueStore: NewMemStore()}
	store := &blockingGetColumnsStore{IncrValueStore: allocateStore}
	require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
	s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
	defer s.Close()

	started, release := store.blockNext()
	defer release()
	const callers = 8
	results := make(chan error, callers)
	go func() {
		_, err := s.CurrentValue(ctx, 0, 0)
		results <- err
	}()
	<-started

	waiting := make([]chan struct{}, 0, callers-1)
	for i := 1; i < callers; i++ {
		observed := make(chan struct{})
		waiting = append(waiting, observed)
		waiterCtx := &observedDoneContext{Context: ctx, observed: observed}
		go func() {
			_, err := s.CurrentValue(waiterCtx, 0, 0)
			results <- err
		}()
	}
	for _, observed := range waiting {
		<-observed
	}
	require.Equal(t, int64(1), store.getColumnsCalls.Load())

	release()
	for i := 0; i < callers; i++ {
		require.NoError(t, <-results)
	}
	require.Equal(t, int64(1), store.getColumnsCalls.Load())
	require.Equal(t, int64(1), allocateStore.allocateCalls.Load())
}

func TestColdCurrentValueWaiterCancellationDoesNotCancelBuild(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		defines.AttachAccountId(context.Background(), catalog.System_Account),
		10*time.Second,
	)
	defer cancel()
	store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
	require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
	s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
	defer s.Close()

	started, release := store.blockNext()
	defer release()
	ownerResult := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(ctx, 0, 0)
		ownerResult <- err
	}()
	<-started

	waiterBase, cancelWaiter := context.WithCancel(ctx)
	waiterCtx := &observedDoneContext{Context: waiterBase, observed: make(chan struct{})}
	waiterResult := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(waiterCtx, 0, 0)
		waiterResult <- err
	}()
	<-waiterCtx.observed
	cancelWaiter()
	require.ErrorIs(t, <-waiterResult, context.Canceled)
	select {
	case err := <-ownerResult:
		require.Failf(t, "owner returned before release", "error: %v", err)
	default:
	}

	release()
	require.NoError(t, <-ownerResult)
	require.Equal(t, int64(1), store.getColumnsCalls.Load())
}

func TestColdCurrentValueFailedBuildWakesWaitersAndCanRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		defines.AttachAccountId(context.Background(), catalog.System_Account),
		10*time.Second,
	)
	defer cancel()
	buildErr := errors.New("get columns failed")
	failing := &failingGetColumnsStore{IncrValueStore: NewMemStore()}
	require.NoError(t, failing.Create(ctx, 0, newTestTableDef(1), nil))
	failing.failWith(buildErr)
	store := &blockingGetColumnsStore{IncrValueStore: failing}
	s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
	defer s.Close()

	started, release := store.blockNext()
	defer release()
	ownerResult := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(ctx, 0, 0)
		ownerResult <- err
	}()
	<-started
	waiterCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
	waiterResult := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(waiterCtx, 0, 0)
		waiterResult <- err
	}()
	<-waiterCtx.observed

	release()
	require.ErrorIs(t, <-ownerResult, buildErr)
	require.ErrorIs(t, <-waiterResult, buildErr)
	require.Equal(t, int64(1), store.getColumnsCalls.Load())

	failing.failWith(nil)
	_, err := s.CurrentValue(ctx, 0, 0)
	require.NoError(t, err)
	require.Equal(t, int64(2), store.getColumnsCalls.Load())
}

func TestColdCurrentValueCanceledOwnerCanBeRebuilt(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		defines.AttachAccountId(context.Background(), catalog.System_Account),
		10*time.Second,
	)
	defer cancel()
	store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
	require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
	s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
	defer s.Close()

	started, release := store.blockNext()
	defer release()
	ownerCtx, cancelOwner := context.WithCancel(ctx)
	ownerResult := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(ownerCtx, 0, 0)
		ownerResult <- err
	}()
	<-started
	waiterCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
	waiterResult := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(waiterCtx, 0, 0)
		waiterResult <- err
	}()
	<-waiterCtx.observed

	cancelOwner()
	require.ErrorIs(t, <-ownerResult, context.Canceled)
	require.ErrorIs(t, <-waiterResult, context.Canceled)
	_, err := s.CurrentValue(ctx, 0, 0)
	require.NoError(t, err)
	require.Equal(t, int64(2), store.getColumnsCalls.Load())
}

func TestCurrentValueAcceptsAnyEpochPublishedDuringBuild(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		defines.AttachAccountId(context.Background(), catalog.System_Account),
		10*time.Second,
	)
	defer cancel()
	allocateStore := &blockingAllocateStore{IncrValueStore: NewMemStore()}
	store := &blockingGetColumnsStore{IncrValueStore: allocateStore}
	require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
	s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
	defer s.Close()

	started, release := store.blockNext()
	defer release()
	result := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(ctx, 0, 0)
		result <- err
	}()
	<-started

	_, err := s.GetLastAllocateTS(ctx, 0, 8, nil, 0)
	require.NoError(t, err)
	require.Equal(t, uint32(8), mustGetTableCache(t, s, ctx, 0).epoch())

	release()
	require.NoError(t, <-result)
	require.Equal(t, int64(2), store.getColumnsCalls.Load())
	require.Equal(t, int64(1), allocateStore.allocateCalls.Load())
}

func testCurrentValueIOAllowsDelete(
	t *testing.T,
	store IncrValueStore,
	blockNext func() (<-chan struct{}, func()),
) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()
		require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
		s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
		defer s.Close()

		started, release := blockNext()
		defer release()
		currentResult := make(chan error, 1)
		go func() {
			_, err := s.CurrentValue(ctx, 0, 0)
			currentResult <- err
		}()
		select {
		case <-started:
		case <-ctx.Done():
			require.FailNow(t, "CurrentValue did not reach blocked store I/O")
		}

		deleteTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		deleteResult := make(chan error, 1)
		go func() { deleteResult <- s.Delete(ctx, 1, deleteTxn) }()
		select {
		case err := <-deleteResult:
			require.NoError(t, err)
		case <-time.After(time.Second):
			release()
			<-deleteResult
			require.FailNow(t, "Delete blocked behind CurrentValue store I/O")
		}
		require.NoError(t, deleteTxn.Rollback(ctx))

		release()
		require.NoError(t, <-currentResult)
	})
}

func TestCurrentValueBuilderCannotReviveCacheAfterDelete(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()
		store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
		require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
		s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
		defer s.Close()

		started, release := store.blockNext()
		defer release()
		currentResult := make(chan error, 1)
		go func() {
			_, err := s.CurrentValue(ctx, 0, 0)
			currentResult <- err
		}()
		select {
		case <-started:
		case <-ctx.Done():
			require.FailNow(t, "CurrentValue did not reach blocked GetColumns")
		}
		waiterCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
		waiterResult := make(chan error, 1)
		go func() {
			_, err := s.CurrentValue(waiterCtx, 0, 0)
			waiterResult <- err
		}()
		<-waiterCtx.observed

		deleteTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Delete(ctx, 0, deleteTxn))
		require.NoError(t, deleteTxn.Commit(ctx))
		s.mu.Lock()
		_, installed := s.mu.tables[0]
		_, destroyed := s.mu.destroyed[0]
		s.mu.Unlock()
		require.False(t, installed)
		require.True(t, destroyed)
		require.True(t, moerr.IsMoErrCode(<-waiterResult, moerr.ErrTxnNeedRetryWithDefChanged))

		release()
		err = <-currentResult
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
		s.mu.Lock()
		_, installed = s.mu.tables[0]
		_, generationExists := s.mu.generation[0]
		_, generationBuildExists := s.mu.generationBuilds[0]
		s.mu.Unlock()
		require.False(t, installed)
		require.False(t, generationExists)
		require.False(t, generationBuildExists)

		_, err = s.CurrentValue(ctx, 0, 0)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})
}

func TestRolledBackDeleteKeepsCurrentValueBuilder(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()
		store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
		require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
		s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
		defer s.Close()

		started, release := store.blockNext()
		defer release()
		result := make(chan error, 1)
		go func() {
			_, err := s.CurrentValue(ctx, 0, 0)
			result <- err
		}()
		select {
		case <-started:
		case <-ctx.Done():
			require.FailNow(t, "CurrentValue did not reach blocked GetColumns")
		}

		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		op.AddWorkspace(&terminalDeleteWorkspace{deleted: map[uint64]bool{}})
		require.NoError(t, s.Delete(ctx, 0, op))
		require.NoError(t, op.Commit(ctx))

		release()
		require.NoError(t, <-result)
		s.mu.Lock()
		_, installed := s.mu.tables[0]
		_, destroyed := s.mu.destroyed[0]
		s.mu.Unlock()
		require.True(t, installed)
		require.False(t, destroyed)
		_, err = s.CurrentValue(ctx, 0, 0)
		require.NoError(t, err)
	})
}

func TestCurrentValueRejectsBuilderInvalidatedByReload(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		defines.AttachAccountId(context.Background(), catalog.System_Account),
		10*time.Second,
	)
	defer cancel()
	store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
	require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
	s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
	defer s.Close()

	started, release := store.blockNext()
	defer release()
	currentResult := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(ctx, 0, 0)
		currentResult <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		require.FailNow(t, "CurrentValue did not reach blocked GetColumns")
	}
	waiterCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
	waiterResult := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(waiterCtx, 0, 0)
		waiterResult <- err
	}()
	<-waiterCtx.observed

	require.NoError(t, s.Reload(ctx, 0))
	require.True(t, moerr.IsMoErrCode(<-waiterResult, moerr.ErrTxnNeedRetryWithDefChanged))
	release()
	err := <-currentResult
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
	s.mu.Lock()
	_, installed := s.mu.tables[0]
	_, generationExists := s.mu.generation[0]
	_, generationBuildExists := s.mu.generationBuilds[0]
	s.mu.Unlock()
	require.False(t, installed)
	require.False(t, generationExists)
	require.False(t, generationBuildExists)
}

func TestCurrentValueRejectsClosedServiceWithCachedTable(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	store := NewMemStore()
	require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
	s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
	_, err := s.CurrentValue(ctx, 0, 0)
	require.NoError(t, err)

	s.Close()
	_, err = s.CurrentValue(ctx, 0, 0)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
}

func TestCurrentValuePropagatesStoreRetryWithoutLooping(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	store := &failingGetColumnsStore{IncrValueStore: NewMemStore()}
	store.failWith(moerr.NewTxnNeedRetryWithDefChanged(ctx))
	s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
	defer s.Close()

	result := make(chan error, 1)
	go func() {
		_, err := s.CurrentValue(ctx, 0, 0)
		result <- err
	}()
	select {
	case err := <-result:
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
		require.Equal(t, int64(1), store.getColumnsCalls.Load())
	case <-time.After(time.Second):
		s.Close()
		<-result
		require.FailNow(t, "CurrentValue retried a store error indefinitely")
	}
}

func TestReloadDoesNotRetainGenerationWithoutActiveBuilder(t *testing.T) {
	s := NewIncrService("", NewMemStore(), Config{}).(*service)
	defer s.Close()
	for tableID := uint64(1); tableID <= 1000; tableID++ {
		require.NoError(t, s.Reload(context.Background(), tableID))
	}
	s.mu.Lock()
	generations := len(s.mu.generation)
	builds := len(s.mu.generationBuilds)
	s.mu.Unlock()
	require.Zero(t, generations)
	require.Zero(t, builds)
}

func TestSetOffset(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			s := ss[0]
			op := ops[0]
			def := newTestTableDef(1)
			require.NoError(t, s.Create(ctx, 0, def, op))
			require.NoError(t, op.Commit(ctx))

			require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 42, nil))

			store := s.store.(*memStore)
			store.Lock()
			require.Equal(t, uint64(42), store.caches[0][0].Offset)
			store.Unlock()
		})
}

func TestSetOffsetPreservesMaxUint64TerminalValue(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			s := ss[0]
			def := newTestTableDef(1)
			require.NoError(t, s.Create(ctx, 0, def, ops[0]))
			require.NoError(t, ops[0].Commit(ctx))

			require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, math.MaxUint64-1, nil))

			input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			last, err := s.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(math.MaxUint64), last)
			require.Equal(t, uint64(math.MaxUint64), vector.MustFixedColWithTypeCheck[uint64](input)[0])

			input = newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			_, err = s.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange))
		})
}

// #29903: only a user-visible auto_increment column may surface as LAST_INSERT_ID.
// InsertValues returns the first generated value among non-internal columns; the
// allocator-owned hidden fake primary key (isInternal) is still generated and the
// column populated, but its value must never be returned.
func TestInsertValuesExcludesInternalFakePKFromLastInsertID(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
			s := ss[0]
			op := ops[0]
			u64 := types.New(types.T_uint64, 0, 0)
			gen := func() *vector.Vector { return newTestVector[uint64](1, u64, nil, nil) }
			explicit := func(v uint64) *vector.Vector { return newTestVector[uint64](1, u64, []uint64{v}, []int{0}) }

			require.NoError(t, s.Create(ctx, 1,
				[]AutoColumn{{ColName: catalog.FakePrimaryKeyColName, ColIndex: 0, Step: 1, isInternal: true}}, op))
			require.NoError(t, s.Create(ctx, 2,
				[]AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op))
			require.NoError(t, s.Create(ctx, 3,
				[]AutoColumn{{ColName: catalog.FakePrimaryKeyColName, ColIndex: 0, Step: 1, isInternal: false}}, op))
			require.NoError(t, s.Create(ctx, 4, []AutoColumn{
				{ColName: "id", ColIndex: 0, Step: 1},
				{ColName: catalog.FakePrimaryKeyColName, ColIndex: 1, Step: 1, isInternal: true},
			}, op))
			require.NoError(t, op.Commit(ctx))

			// internal-only (a PK-less table's hidden fake primary key): not returned
			v := gen()
			last, err := s.InsertValues(ctx, 1, 0, nil, []*vector.Vector{v}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(0), last, "hidden fake PK must not surface as LAST_INSERT_ID")
			require.NotEqual(t, uint64(0), vector.MustFixedColWithTypeCheck[uint64](v)[0], "fake PK column still populated")

			// user-visible auto column: returned
			v = gen()
			last, err = s.InsertValues(ctx, 2, 0, nil, []*vector.Vector{v}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(1), last)

			// a user column named like the fake PK but visible (isInternal=false): returned (P2-1)
			v = gen()
			last, err = s.InsertValues(ctx, 3, 0, nil, []*vector.Vector{v}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(1), last, "a visible column named __mo_fake_pk_col must still surface")

			// mixed: user auto column given an explicit value, only the hidden fake PK
			// generates -> LAST_INSERT_ID stays unchanged (P2-2)
			idVec := explicit(100)
			fakeVec := gen()
			last, err = s.InsertValues(ctx, 4, 0, nil, []*vector.Vector{idVec, fakeVec}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(0), last, "when only the hidden fake PK generates, nothing surfaces")
			require.NotEqual(t, uint64(0), vector.MustFixedColWithTypeCheck[uint64](fakeVec)[0], "fake PK still populated")
		})
}

func TestIdleCachesAreDropped(t *testing.T) {
	runServiceTests(
		t,
		2,
		func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
			s := ss[0]
			hidden := []AutoColumn{{ColName: catalog.FakePrimaryKeyColName, Step: 1, isInternal: true}}
			const keyless, visible, uncommitted = 1, 2, 3
			require.NoError(t, s.Create(ctx, keyless, hidden, ops[0]))
			require.NoError(t, s.Create(ctx, visible, []AutoColumn{{ColName: "id", Step: 1}}, ops[0]))
			require.NoError(t, ops[0].Commit(ctx))
			require.NoError(t, s.Create(ctx, uncommitted, hidden, ops[1]))
			insert := func(table uint64) uint64 {
				v := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
				_, err := s.InsertValues(ctx, table, 0, nil, []*vector.Vector{v}, 1, 0)
				require.NoError(t, err)
				return vector.MustFixedColWithTypeCheck[uint64](v)[0]
			}
			sweep := func(n int) {
				for range n {
					s.sweepIdleCaches()
				}
			}
			cached := func() []uint64 {
				s.mu.Lock()
				defer s.mu.Unlock()
				return slices.Sorted(maps.Keys(s.mu.tables))
			}

			first := insert(keyless)
			sweep(idleCacheSweeps - 1)
			insert(keyless)
			sweep(idleCacheSweeps - 1)
			require.Equal(t, []uint64{keyless, visible, uncommitted}, cached(), "a use starts the count again")

			inUse, err := s.acquireCommittedTableCache(ctx, keyless)
			require.NoError(t, err)
			sweep(2 * idleCacheSweeps)
			require.Contains(t, cached(), uint64(keyless))
			inUse.release()

			sweep(idleCacheSweeps)
			require.Equal(t, []uint64{visible, uncommitted}, cached())
			require.Greater(t, insert(keyless), first)
			require.Equal(t, []uint64{keyless, visible, uncommitted}, cached())
			require.NoError(t, ops[1].Rollback(ctx))
		})
}

// The cache of an idle table with a visible column goes, and the next insert goes
// on with the values that it reserved.
func TestIdleVisibleColumnKeepsItsValues(t *testing.T) {
	runServiceTests(
		t,
		2,
		func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
			s, other := ss[0], ss[1]
			const table = 1
			require.NoError(t, s.Create(ctx, table, []AutoColumn{{ColName: "id", Step: 1}}, ops[0]))
			require.NoError(t, ops[0].Commit(ctx))
			mp := mpool.MustNew(t.Name())
			defer mpool.DeleteMPool(mp)
			defer func() { require.Zero(t, mp.CurrNB()) }()
			tryInsert := func(s *service, epoch uint32) (uint64, error) {
				v := vector.NewVec(types.T_uint64.ToType(), mp)
				defer v.Free(mp)
				if err := vector.AppendFixed[uint64](v, 0, true, mp); err != nil {
					return 0, err
				}
				if _, err := s.InsertValues(ctx, table, epoch, nil, []*vector.Vector{v}, 1, 0); err != nil {
					return 0, err
				}
				return vector.MustFixedColWithTypeCheck[uint64](v)[0], nil
			}
			insert := func(s *service, epoch uint32) uint64 {
				value, err := tryInsert(s, epoch)
				require.NoError(t, err)
				return value
			}
			parked := func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				_, ok := s.mu.tables[table].(*parkedTableCache)
				return ok
			}
			park := func() {
				// A prefetch in the background can delay it.
				require.Eventually(t, func() bool { s.sweepIdleCaches(); return parked() }, time.Minute, time.Millisecond)
			}

			last := insert(s, 0)
			for range 3 {
				park()
				next := insert(s, 0)
				require.Equal(t, last+1, next)
				require.False(t, parked())
				last = next
			}
			ts, err := s.GetLastAllocateTS(ctx, table, 0, nil, 0)
			require.NoError(t, err)
			park()
			same, err := s.GetLastAllocateTS(ctx, table, 0, nil, 0)
			require.NoError(t, err)
			require.Equal(t, ts, same)

			park()
			elsewhere := insert(other, 0)
			require.Greater(t, elsewhere, last+1, "the values stay reserved")
			value, err := s.CurrentValue(ctx, table, 0)
			require.NoError(t, err)
			require.Equal(t, last+1, value)

			// Many users at once get one cache, and each value once.
			park()
			values := make([]uint64, 20)
			var wg sync.WaitGroup
			for i := range values {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if value, err := tryInsert(s, 0); err == nil {
						values[i] = value
					}
				}()
			}
			wg.Wait()
			slices.Sort(values)
			require.Equal(t, last+1, values[0])
			require.Len(t, slices.Compact(slices.Clone(values)), len(values))
			require.NotContains(t, values, elsewhere)

			// ALTER TABLE AUTO_INCREMENT makes a new epoch, and the values are void.
			park()
			require.Greater(t, insert(s, 1), elsewhere)
			_, err = s.acquireTableCacheForEpoch(ctx, table, 0, nil)
			require.Error(t, err)

			// So does Reload.
			park()
			require.NoError(t, s.Reload(ctx, table))
			require.False(t, parked())
		})
}

// Another CN can take the last values of the column while the values of this CN are
// parked. This CN still owns them, and must use them all before the column is full.
func TestIdleVisibleColumnAtTheEndOfItsRange(t *testing.T) {
	const table, size, end = 1, 8, uint64(math.MaxUint64)
	for _, idle := range []bool{true, false} {
		t.Run(fmt.Sprintf("idle=%v", idle), func(t *testing.T) {
			runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
				first, second := ss[0], ss[1]
				first.cfg.CountPerAllocate, first.cfg.LowCapacity = size, 0
				require.NoError(t, first.Create(ctx, table, []AutoColumn{{ColName: "id", Step: 1, Offset: end - size - 1}}, ops[0]))
				require.NoError(t, ops[0].Commit(ctx))
				mp := mpool.MustNew(t.Name())
				defer mpool.DeleteMPool(mp)
				defer func() { require.Zero(t, mp.CurrNB()) }()
				insert := func(s *service) (uint64, error) {
					v := vector.NewVec(types.T_uint64.ToType(), mp)
					defer v.Free(mp)
					if err := vector.AppendFixed[uint64](v, 0, true, mp); err != nil {
						return 0, err
					}
					if _, err := s.InsertValues(ctx, table, 0, nil, []*vector.Vector{v}, 1, 0); err != nil {
						return 0, err
					}
					return vector.MustFixedColWithTypeCheck[uint64](v)[0], nil
				}
				value, err := insert(first)
				require.NoError(t, err)
				require.Equal(t, end-size, value)
				if idle {
					require.Eventually(t, func() bool {
						first.sweepIdleCaches()
						first.mu.Lock()
						defer first.mu.Unlock()
						_, ok := first.mu.tables[table].(*parkedTableCache)
						return ok
					}, 5*time.Second, time.Millisecond)
				}
				value, err = insert(second)
				require.NoError(t, err)
				require.Equal(t, end, value)

				for want := end - size + 1; want < end; want++ {
					value, err = insert(first)
					require.NoError(t, err)
					require.Equal(t, want, value)
				}
				for _, s := range ss {
					_, err = insert(s)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "got %v", err)
				}
			})
		})
	}
}

// TRUNCATE and DELETE without a condition replace the table. With keep, the counter
// goes on with the next value, also if the cache was idle and only its values stay.
func TestResetOfIdleTable(t *testing.T) {
	const oldTable, newTable = 1, 2
	for _, c := range []struct {
		name         string
		keep, commit bool
	}{{"keep", true, true}, {"keep, rollback", true, false}, {"start again", false, true}} {
		t.Run(c.name, func(t *testing.T) {
			runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
				s := ss[0]
				s.cfg.CountPerAllocate = 100
				require.NoError(t, s.Create(ctx, oldTable, []AutoColumn{{ColName: "id", Step: 1}}, ops[0]))
				require.NoError(t, ops[0].Commit(ctx))
				mp := mpool.MustNew(t.Name())
				defer mpool.DeleteMPool(mp)
				defer func() { require.Zero(t, mp.CurrNB()) }()
				insert := func(table uint64) uint64 {
					v := vector.NewVec(types.T_uint64.ToType(), mp)
					defer v.Free(mp)
					require.NoError(t, vector.AppendFixed[uint64](v, 0, true, mp))
					_, err := s.InsertValues(ctx, table, 0, nil, []*vector.Vector{v}, 1, 0)
					require.NoError(t, err)
					return vector.MustFixedColWithTypeCheck[uint64](v)[0]
				}
				require.EqualValues(t, 1, insert(oldTable))
				require.EqualValues(t, 2, insert(oldTable))
				require.Eventually(t, func() bool {
					s.sweepIdleCaches()
					s.mu.Lock()
					defer s.mu.Unlock()
					_, ok := s.mu.tables[oldTable].(*parkedTableCache)
					return ok
				}, 5*time.Second, time.Millisecond)

				// A transaction sees the committed counters, but not in this store.
				store := s.store.(*memStore)
				store.Lock()
				offset := store.caches[oldTable][0].Offset
				_, err := store.getOrCloneTxnTableLocked(ctx, oldTable, ops[1])
				store.Unlock()
				require.NoError(t, err)
				require.Greater(t, offset, uint64(2), "there are reserved values")
				require.NoError(t, s.Reset(ctx, oldTable, newTable, c.keep, ops[1]))
				if !c.commit {
					require.NoError(t, ops[1].Rollback(ctx))
					require.EqualValues(t, 3, insert(oldTable))
					return
				}
				require.NoError(t, ops[1].Commit(ctx))
				want := uint64(1)
				if c.keep {
					want = 3
				}
				require.Equal(t, want, insert(newTable))
			})
		})
	}
}

func TestSetOffsetDoesNotReadCommittedColumns(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	store := &setOffsetStore{t: t}
	allocator := newValueAllocator("", store)
	defer allocator.close()
	s := &service{store: store, allocator: allocator}

	require.NoError(t, s.SetOffset(ctx, 10, 0, "auto_col", 99, nil))
	require.True(t, store.forceCalled)
	require.Equal(t, uint64(10), store.tableID)
	require.Equal(t, 0, store.colIndex)
	require.Equal(t, uint64(99), store.offset)
}

func TestSetOffsetReturnsStoreError(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			s := ss[0]
			err := s.SetOffset(ctx, 42, 0, "auto_col", 42, ops[0])
			require.Error(t, err)
		})
}

func TestMemStoreSetOffset(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			store := ss[0].store.(*memStore)
			op := ops[0]
			def := newTestTableDef(1)
			require.NoError(t, store.Create(ctx, 0, def, op))

			require.NoError(t, store.SetOffset(ctx, 0, def[0].ColName, 77, op))
			require.NoError(t, store.SetOffset(ctx, 0, def[0].ColName, math.MaxUint64, op))

			store.Lock()
			require.Equal(t, uint64(math.MaxUint64), store.uncommitted[string(op.Txn().ID)][0][0].Offset)
			store.Unlock()
		})
}

func TestMemStoreSetOffsetReturnsError(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			store := ss[0].store.(*memStore)
			def := newTestTableDef(1)
			require.NoError(t, store.Create(ctx, 0, def, nil))

			require.Error(t, store.SetOffset(ctx, 1, def[0].ColName, 77, nil))
			require.Error(t, store.SetOffset(ctx, 0, "missing_col", 77, nil))

			op := ops[0]
			require.Error(t, store.SetOffset(ctx, 1, def[0].ColName, 77, op))
			store.Lock()
			_, exists := store.uncommitted[string(op.Txn().ID)]
			store.Unlock()
			require.False(t, exists)

			require.NoError(t, store.SetOffset(ctx, 0, def[0].ColName, 88, op))
			store.Lock()
			require.Equal(t, uint64(0), store.caches[0][0].Offset)
			require.Equal(t, uint64(88), store.uncommitted[string(op.Txn().ID)][0][0].Offset)
			store.Unlock()
		})
}

func TestMemStoreSetOffsetLowerThanPreAllocated(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			store := ss[0].store.(*memStore)
			def := newTestTableDef(1)
			// Simulate pre-allocation by advancing the offset to a high value
			def[0].Offset = 10000
			require.NoError(t, store.Create(ctx, 0, def, nil))

			// ForceSetOffset to a value LOWER than the current offset bypasses
			// the monotonic guard. Regular SetOffset would reject the decrease.
			require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 99, nil))

			store.Lock()
			require.Equal(t, uint64(99), store.caches[0][0].Offset)
			store.Unlock()
		})
}

func TestCreateWithTxnAborted(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator) {
			s := ss[0]
			op := ops[0]
			def := newTestTableDef(2)
			require.NoError(t, s.Create(ctx, 0, def, op))

			s.mu.Lock()
			assert.Equal(t, 1, len(s.mu.tables))
			assert.Equal(t, 1, len(s.mu.creates))
			assert.NotNil(t, s.mu.creates[privateResetKey{txnID: string(op.Txn().ID), tableID: 0}])
			assert.Equal(t, 2, len(s.mu.tables[0].columns()))
			s.mu.Unlock()
			checkStoreCachesUncommitted(t, s.store.(*memStore), op, 2)

			require.NoError(t, op.Rollback(ctx))
			s.mu.Lock()
			assert.Equal(t, 0, len(s.mu.creates))
			s.mu.Unlock()
			checkStoreCachesCommitted(t, s.store.(*memStore), 0)
			assert.Equal(t, 0, len(s.mu.tables))
		})
}

func TestDelete(t *testing.T) {
	lazyDeleteInterval = time.Millisecond * 10
	runServiceTests(
		t,
		2,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator) {
			s := ss[0]
			op := ops[0]

			def := newTestTableDef(2)
			require.NoError(t, s.Create(ctx, 0, def, op))
			require.NoError(t, op.Commit(ctx))
			checkStoreCachesCommitted(t, s.store.(*memStore), 2)

			s2 := ss[1]
			op2 := ops[1]
			require.NoError(t, s.Delete(ctx, 0, op2))
			require.NoError(t, op2.Commit(ctx))
			waitStoreCachesCommitted(t, s2.store.(*memStore), 0)
		})
}

func TestDeleteWithTxnAborted(t *testing.T) {
	lazyDeleteInterval = time.Millisecond * 10
	runServiceTests(
		t,
		2,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator) {
			s := ss[0]
			op := ops[0]

			def := newTestTableDef(2)
			require.NoError(t, s.Create(ctx, 0, def, op))
			require.NoError(t, op.Commit(ctx))
			checkStoreCachesCommitted(t, s.store.(*memStore), 2)

			op2 := ops[1]
			workspace := &terminalDeleteWorkspace{deleted: map[uint64]bool{0: true}}
			op2.AddWorkspace(workspace)
			require.NoError(t, s.Delete(ctx, 0, op2))
			require.NoError(t, op2.Rollback(ctx))
			require.Empty(t, workspace.reads)
			checkStoreCachesCommitted(t, s.store.(*memStore), 2)
		})
}

func TestDeleteStatementRollbackPreservesOnlyEarlierActions(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		store := s.store.(*memStore)
		for _, id := range []uint64{10, 11} {
			require.NoError(t, s.Create(ctx, id, newTestTableDef(1), ops[0]))
		}
		require.NoError(t, ops[0].Commit(ctx))
		for _, id := range []uint64{10, 11} {
			cols, err := store.GetColumns(ctx, id, nil)
			require.NoError(t, err)
			require.Len(t, cols, 1)
		}
		s.mu.Lock()
		original := s.mu.tables[11]
		s.mu.Unlock()

		txnOp := ops[1]
		callbacks := txnOp.(client.StatementCallbackOperator)
		callbacks.BeginStatementCallbacks()
		require.NoError(t, s.Delete(ctx, 10, txnOp)) // Successful statement A.
		callbacks.BeginStatementCallbacks()
		require.NoError(t, s.Delete(ctx, 11, txnOp)) // Failed statement B.
		require.NoError(t, callbacks.RollbackStatementCallbacks(ctx))
		require.NoError(t, txnOp.Commit(ctx))

		// The reaper can finish before this check. Snapshot storage and the
		// queue together so both queued and completed deletion are accepted.
		store.Lock()
		s.mu.Lock()
		_, firstCached := s.mu.tables[10]
		_, firstQueued := s.mu.destroyed[10]
		_, firstStored := store.caches[10]
		secondCache := s.mu.tables[11]
		_, secondQueued := s.mu.destroyed[11]
		_, secondStored := store.caches[11]
		s.mu.Unlock()
		store.Unlock()
		require.False(t, firstCached)
		require.True(t, firstQueued || !firstStored)
		require.Same(t, original, secondCache)
		require.True(t, secondStored)
		require.False(t, secondQueued)
		_, err := s.CurrentValue(ctx, 11, 0)
		require.NoError(t, err)
	})
}

func TestResetStatementRollbackKeepsOriginalCache(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		require.NoError(t, s.Create(ctx, 20, newTestTableDef(1), ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		s.mu.Lock()
		original := s.mu.tables[20]
		s.mu.Unlock()

		txnOp := ops[1]
		callbacks := txnOp.(client.StatementCallbackOperator)
		callbacks.BeginStatementCallbacks()
		require.NoError(t, s.Reset(ctx, 20, 21, false, txnOp))
		s.mu.Lock()
		replacement := &observedRetireCache{incrTableCache: s.mu.tables[21]}
		s.mu.tables[21] = replacement
		s.mu.Unlock()
		require.NoError(t, callbacks.RollbackStatementCallbacks(ctx))
		require.NoError(t, txnOp.Commit(ctx))

		s.mu.Lock()
		stillOriginal := s.mu.tables[20] == original
		_, replacementPresent := s.mu.tables[21]
		_, oldDestroyed := s.mu.destroyed[20]
		_, newDestroyed := s.mu.destroyed[21]
		s.mu.Unlock()
		require.True(t, stillOriginal)
		require.False(t, replacementPresent)
		require.False(t, oldDestroyed)
		require.False(t, newDestroyed)
		require.Equal(t, int64(1), replacement.retires.Load())
		// This test verifies cache lifecycle only: memStore models transaction
		// close, not statement-level catalog rollback for TRUNCATE.
	})
}

type terminalDeleteWorkspace struct {
	client.Workspace
	deleted   map[uint64]bool
	reads     []uint64
	commitErr error
	prepared  bool
	finalized bool
}

func (w *terminalDeleteWorkspace) Readonly() bool { return false }

func (w *terminalDeleteWorkspace) Commit(context.Context) ([]txn.TxnRequest, error) {
	if w.commitErr != nil {
		return nil, w.commitErr
	}
	w.prepared = true
	return nil, nil
}

func (w *terminalDeleteWorkspace) Rollback(context.Context) error { return nil }

func (w *terminalDeleteWorkspace) FinalizeCommit(context.Context) { w.finalized = true }

func (w *terminalDeleteWorkspace) IsTableDeletedAtTxnClose(id uint64) bool {
	if !w.prepared {
		panic("terminal deletion view read before workspace preparation")
	}
	if w.finalized {
		panic("terminal deletion view read after workspace finalization")
	}
	w.reads = append(w.reads, id)
	return w.deleted[id]
}

func TestDeletePreparationFailureDoesNotReadTerminalView(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		require.NoError(t, s.Create(ctx, 42, newTestTableDef(1), ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		prepareErr := errors.New("workspace preparation failed")
		workspace := &terminalDeleteWorkspace{
			deleted: map[uint64]bool{42: true}, commitErr: prepareErr,
		}
		op := ops[1]
		op.AddWorkspace(workspace)
		require.NoError(t, s.Delete(ctx, 42, op))
		require.ErrorIs(t, op.Commit(ctx), prepareErr)
		require.Empty(t, workspace.reads)
		s.mu.Lock()
		_, present := s.mu.tables[42]
		_, destroyed := s.mu.destroyed[42]
		s.mu.Unlock()
		require.True(t, present)
		require.False(t, destroyed)
	})
}

func TestDeletePublishesOnlySurvivingPhysicalDrops(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		for _, id := range []uint64{42, 43} {
			require.NoError(t, s.Create(ctx, id, newTestTableDef(1), ops[0]))
		}
		require.NoError(t, ops[0].Commit(ctx))
		s.mu.Lock()
		originalGeneration := s.mu.generation[43]
		s.mu.Unlock()

		op := ops[1]
		workspace := &terminalDeleteWorkspace{deleted: map[uint64]bool{42: true}}
		op.AddWorkspace(workspace)
		for _, id := range []uint64{42, 43} {
			require.NoError(t, s.Delete(ctx, id, op))
		}
		require.NoError(t, op.Commit(ctx))

		s.mu.Lock()
		defer s.mu.Unlock()
		_, droppedCache := s.mu.tables[42]
		_, restoredCache := s.mu.tables[43]
		_, restoredQueued := s.mu.destroyed[43]
		require.False(t, droppedCache)
		require.True(t, restoredCache)
		require.False(t, restoredQueued)
		require.Equal(t, originalGeneration, s.mu.generation[43])
		require.True(t, workspace.finalized)
		require.Equal(t, []uint64{42, 43}, workspace.reads)
	})
}

func TestCreateThenDeleteUsesSurvivingPhysicalDrop(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		t.Run(fmt.Sprintf("deleted=%t", deleted), func(t *testing.T) {
			runServiceTests(t, 1, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
				s, op := ss[0], ops[0]
				workspace := &terminalDeleteWorkspace{deleted: map[uint64]bool{42: deleted}}
				op.AddWorkspace(workspace)
				require.NoError(t, s.Create(ctx, 42, newTestTableDef(1), op))
				require.NoError(t, s.Delete(ctx, 42, op))
				require.NoError(t, op.Commit(ctx))
				s.mu.Lock()
				_, present := s.mu.tables[42]
				s.mu.Unlock()
				require.Equal(t, !deleted, present)
				require.Equal(t, []uint64{42}, workspace.reads)
			})
		})
	}
}

func TestResetRetiresOnlySurvivingOldPhysicalDrop(t *testing.T) {
	for _, capable := range []bool{false, true} {
		t.Run(fmt.Sprintf("capable=%t", capable), func(t *testing.T) {
			runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
				s := ss[0]
				require.NoError(t, s.Create(ctx, 42, newTestTableDef(1), ops[0]))
				require.NoError(t, ops[0].Commit(ctx))
				op := ops[1]
				if capable {
					op.AddWorkspace(&terminalDeleteWorkspace{deleted: map[uint64]bool{}})
				}
				require.NoError(t, s.Reset(ctx, 42, 44, false, op))
				require.NoError(t, op.Commit(ctx))
				s.mu.Lock()
				_, oldPresent := s.mu.tables[42]
				s.mu.Unlock()
				require.Equal(t, capable, oldPresent)
			})
		})
	}
}

func TestDeleteOnOtherService(t *testing.T) {
	lazyDeleteInterval = time.Millisecond * 10
	runServiceTests(
		t,
		2,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator) {
			s := ss[0]
			op := ops[0]

			def := newTestTableDef(2)
			require.NoError(t, s.Create(ctx, 0, def, op))
			require.NoError(t, op.Commit(ctx))
			checkStoreCachesCommitted(t, s.store.(*memStore), 2)

			s2 := ss[1]
			op2 := ops[1]
			require.NoError(t, s2.Delete(ctx, 0, op2))
			require.NoError(t, op2.Commit(ctx))
			waitStoreCachesCommitted(t, s2.store.(*memStore), 0)
		})
}

func TestDeleteDoesNotHoldServiceLockWhileRetiringCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()
		s := NewIncrService("", NewMemStore(), Config{}).(*service)
		defer s.Close()
		cache := &blockingRetireIncrTableCache{
			countingIncrTableCache: &countingIncrTableCache{tableID: 0},
			started:                make(chan struct{}),
			releaseRetire:          make(chan struct{}),
		}
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(cache.releaseRetire) }) }
		defer release()
		s.mu.Lock()
		s.mu.tables[0] = cache
		s.mu.Unlock()

		deleteTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Delete(ctx, 0, deleteTxn))
		commitResult := make(chan error, 1)
		go func() { commitResult <- deleteTxn.Commit(ctx) }()
		select {
		case <-cache.started:
		case <-ctx.Done():
			require.FailNow(t, "Delete did not reach cache retirement")
		}

		reloadResult := make(chan error, 1)
		go func() { reloadResult <- s.Reload(ctx, 1) }()
		select {
		case err := <-reloadResult:
			require.NoError(t, err)
		case <-time.After(time.Second):
			release()
			require.NoError(t, <-commitResult)
			<-reloadResult
			require.FailNow(t, "Reload blocked behind cache retirement")
		}

		release()
		require.NoError(t, <-commitResult)
		require.Equal(t, int64(1), cache.retires.Load())
		require.Equal(t, int64(1), cache.closes.Load())
	})
}

func readyCreateCallback(txnKey string, tableID uint64) *createCallback {
	ready := make(chan struct{})
	close(ready)
	return &createCallback{txnKey: txnKey, tableID: tableID, ready: ready}
}

func TestCreateTxnCloseRunsCacheLifecycleOutsideServiceLock(t *testing.T) {
	testCases := []struct {
		name         string
		status       txn.TxnStatus
		blockCommit  bool
		createdReset bool
	}{
		{name: "committed-create", status: txn.TxnStatus_Committed, blockCommit: true},
		{name: "aborted-create", status: txn.TxnStatus_Aborted},
		{name: "committed-created-reset", status: txn.TxnStatus_Committed, createdReset: true},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			s := NewIncrService("", NewMemStore(), Config{}).(*service)
			defer s.Close()
			txnID := []byte("create-txn-" + test.name)
			key := string(txnID)
			currentBase := &countingIncrTableCache{tableID: 1}
			var (
				current     incrTableCache = currentBase
				blockedBase *countingIncrTableCache
				started     = make(chan struct{})
				releaseC    = make(chan struct{})
			)
			if test.blockCommit {
				blockedBase = currentBase
				current = &blockingCommitIncrTableCache{
					countingIncrTableCache: currentBase,
					started:                started,
					releaseCommit:          releaseC,
				}
			} else if !test.createdReset {
				blockedBase = currentBase
				current = &blockingRetireIncrTableCache{
					countingIncrTableCache: currentBase,
					started:                started,
					releaseRetire:          releaseC,
				}
			}

			create := readyCreateCallback(key, 1)
			s.mu.Lock()
			s.mu.tables[1] = current
			s.mu.creates[privateResetKey{txnID: key, tableID: 1}] = create
			if test.createdReset {
				blockedBase = &countingIncrTableCache{tableID: 1}
				s.mu.createdResets[privateResetKey{txnID: key, tableID: 1}] =
					&blockingRetireIncrTableCache{
						countingIncrTableCache: blockedBase,
						started:                started,
						releaseRetire:          releaseC,
					}
			}
			s.mu.Unlock()

			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseC) }) }
			defer release()
			closed := make(chan error, 1)
			go func() {
				closed <- s.createClosed(ctx, nil, client.TxnEvent{Txn: txn.TxnMeta{
					ID: txnID, Status: test.status,
				}}, create)
			}()
			select {
			case <-started:
			case <-ctx.Done():
				require.FailNow(t, "CREATE close did not reach cache lifecycle action")
			}

			var sameTableResult chan error
			if test.status == txn.TxnStatus_Committed {
				waiterCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
				sameTableResult = make(chan error, 1)
				go func() {
					cache, err := s.acquireCommittedTableCache(waiterCtx, 1)
					if cache != nil {
						cache.release()
					}
					sameTableResult <- err
				}()
				select {
				case <-waiterCtx.observed:
				case err := <-sameTableResult:
					require.FailNowf(t, "same-table acquire did not wait for commit", "error: %v", err)
				case <-ctx.Done():
					require.FailNow(t, "same-table acquire did not observe pending commit")
				}
				select {
				case err := <-sameTableResult:
					require.FailNowf(t, "same-table acquire returned before commit", "error: %v", err)
				default:
				}
			}

			reloadResult := make(chan error, 1)
			go func() { reloadResult <- s.Reload(ctx, 99) }()
			select {
			case err := <-reloadResult:
				require.NoError(t, err)
			case <-time.After(time.Second):
				release()
				<-closed
				<-reloadResult
				require.FailNow(t, "Reload blocked behind CREATE cache lifecycle action")
			}

			release()
			require.NoError(t, <-closed)
			if sameTableResult != nil {
				require.NoError(t, <-sameTableResult)
			}
			s.mu.Lock()
			_, createTracked := s.mu.creates[privateResetKey{txnID: key, tableID: 1}]
			_, resetTracked := s.mu.createdResets[privateResetKey{txnID: key, tableID: 1}]
			_, commitPending := s.mu.pendingCommits[1]
			installed := s.mu.tables[1] == current
			s.mu.Unlock()
			require.False(t, createTracked)
			require.False(t, resetTracked)
			require.False(t, commitPending)
			require.Equal(t, test.status == txn.TxnStatus_Committed, installed)
			if test.status == txn.TxnStatus_Committed {
				require.Equal(t, int64(1), currentBase.commits.Load())
			} else {
				require.Equal(t, int64(1), currentBase.retires.Load())
			}
			if test.createdReset {
				require.Equal(t, int64(1), blockedBase.retires.Load())
			}
		})
	}
}

func TestCloseWaitsForPendingCreateCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := NewIncrService("", NewMemStore(), Config{}).(*service)
	txnID := []byte("create-txn-close")
	base := &countingIncrTableCache{tableID: 1}
	started := make(chan struct{})
	releaseCommit := make(chan struct{})
	cache := &blockingCommitIncrTableCache{
		countingIncrTableCache: base,
		started:                started,
		releaseCommit:          releaseCommit,
	}
	create := readyCreateCallback(string(txnID), 1)
	s.mu.Lock()
	s.mu.tables[1] = cache
	s.mu.creates[privateResetKey{txnID: string(txnID), tableID: 1}] = create
	s.mu.Unlock()

	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCommit) }) }
	defer release()
	txnClosedResult := make(chan error, 1)
	go func() {
		txnClosedResult <- s.createClosed(ctx, nil, client.TxnEvent{Txn: txn.TxnMeta{
			ID: txnID, Status: txn.TxnStatus_Committed,
		}}, create)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		require.FailNow(t, "CREATE close did not reach commit")
	}

	closeResult := make(chan struct{})
	go func() {
		s.Close()
		close(closeResult)
	}()
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.mu.closed
	}, time.Second, time.Millisecond)
	select {
	case <-closeResult:
		require.FailNow(t, "service Close returned while CREATE commit was pending")
	default:
	}

	release()
	require.NoError(t, <-txnClosedResult)
	select {
	case <-closeResult:
	case <-ctx.Done():
		require.FailNow(t, "service Close did not finish after CREATE commit")
	}
	require.Equal(t, int64(1), base.commits.Load())
	require.Equal(t, int64(1), base.retires.Load())
}

func TestForceSetOffset(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			s := ss[0]
			op := ops[0]
			def := newTestTableDef(1)
			require.NoError(t, s.Create(ctx, 0, def, op))
			require.NoError(t, op.Commit(ctx))

			// Simulate pre-allocation by advancing the store offset past the
			// desired value. CountPerAllocate defaults to 10000.
			store := s.store.(*memStore)
			store.Lock()
			store.caches[0][0].Offset = 10000
			store.Unlock()

			// SetOffset should detect the pre-allocation gap and use
			// ForceSetOffset to bypass the store-level monotonic guard.
			require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 100, nil))

			store.Lock()
			require.Equal(t, uint64(100), store.caches[0][0].Offset)
			store.Unlock()
		})
}

func TestReloadAfterSetOffsetDropsStalePreAllocatedRange(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore()
		cn1 := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		cn2 := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer cn1.Close()
		defer cn2.Close()

		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, cn1.Create(ctx, 0, def, op))
		require.NoError(t, op.Commit(ctx))

		vecType := types.New(types.T_uint64, 0, 0)
		input := newTestVector[uint64](1, vecType, nil, nil)
		last, err := cn1.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1), last)

		require.NoError(t, cn2.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 100, nil))
		require.NoError(t, cn1.Reload(ctx, 0))

		input = newTestVector[uint64](1, vecType, nil, nil)
		last, err = cn1.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(101), last)
	})
}

func TestSetOffsetRollbackKeepsCommittedOffsetAndSafelyRebuildsCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		require.NoError(t, createTxn.Commit(ctx))

		const autoIncrEpoch = 7
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		lastBeforeAlter, err := s.InsertValues(ctx, 0, autoIncrEpoch, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)

		// Drain any background pre-allocation before recording the durable
		// high-water mark that rollback must preserve.
		require.NoError(t, s.allocator.updateMinValue(ctx, 0, def[0].ColName, 0, nil))
		store.Lock()
		committedCols := append([]AutoColumn(nil), store.caches[0]...)
		store.Unlock()
		committedOffset := committedCols[0].Offset
		require.Greater(t, committedOffset, lastBeforeAlter)

		alterTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 50, alterTxn))

		store.Lock()
		uncommittedCols := append([]AutoColumn(nil), store.uncommitted[string(alterTxn.Txn().ID)][0]...)
		store.Unlock()
		// The private cache is lazy, so ALTER without subsequent DML leaves the
		// staged offset exactly at the requested reset value.
		require.Equal(t, uint64(50), uncommittedCols[0].Offset)
		require.NoError(t, alterTxn.Rollback(ctx))

		store.Lock()
		committedCols = append([]AutoColumn(nil), store.caches[0]...)
		store.Unlock()
		require.Equal(t, committedOffset, committedCols[0].Offset)

		input = newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		lastAfterRollback, err := s.InsertValues(ctx, 0, autoIncrEpoch, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Greater(t, lastAfterRollback, committedOffset)
		require.Greater(t, lastAfterRollback, lastBeforeAlter)
	})
}

func TestDiscardOffsetResetRestoresNextImplicitAllocation(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		require.NoError(t, createTxn.Commit(ctx))

		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.NoError(t, s.allocator.updateMinValue(ctx, 0, def[0].ColName, 0, nil))
		store.Lock()
		committedOffset := store.caches[0][0].Offset
		store.Unlock()

		alterTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, alterTxn))
		input = newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 1, alterTxn, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), last)

		require.NoError(t, s.DiscardOffsetReset(ctx, 0, alterTxn))
		input = newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err = s.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, committedOffset+1, last)
		require.NoError(t, alterTxn.Rollback(ctx))
	})
}

func TestSetOffsetTransactionPreservesStorageNameAfterRename(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		require.NoError(t, createTxn.Commit(ctx))

		alterTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		const renamedColumn = "renamed_id"
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, renamedColumn, 999, alterTxn))

		pending, err := store.GetColumns(ctx, 0, alterTxn)
		require.NoError(t, err)
		require.Equal(t, def[0].ColName, pending[0].ColName)
		_, err = s.GetLastAllocateTS(ctx, 0, 1, alterTxn, def[0].ColIndex)
		require.NoError(t, err)

		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 1, alterTxn, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), last)
	})
}

func TestSetOffsetOnNewTablePublishesFinalCacheAfterRepeatedResets(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()

		s := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(2)
		def[0].ColIndex = 0
		def[1].ColIndex = 1
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, createTxn))
		require.NoError(t, s.SetOffset(ctx, 0, def[1].ColIndex, def[1].ColName, 1999, createTxn))
		key := privateResetKey{txnID: string(createTxn.Txn().ID), tableID: 0}
		require.NoError(t, createTxn.Commit(ctx))
		s.mu.Lock()
		_, resetExists := s.mu.createdResets[key]
		s.mu.Unlock()
		require.False(t, resetExists)

		inputs := []*vector.Vector{
			newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil),
			newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil),
		}
		last, err := s.InsertValues(ctx, 0, 2, nil, inputs, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1100), last)
	})
}

func TestSetOffsetOnNewTableUsesPostResetEpochBeforeCommit(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()

		s := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, createTxn))

		_, err = s.GetLastAllocateTS(ctx, 0, 1, createTxn, def[0].ColIndex)
		require.NoError(t, err)
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 1, createTxn, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), last)
	})
}

func TestSetOffsetOnNewTableRejectsEpochOverflowBeforeMutation(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()

		store := NewMemStore()
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		mustGetTableCache(t, s, ctx, 0).(*tableCache).epochID = math.MaxUint32
		before, err := store.GetColumns(ctx, 0, createTxn)
		require.NoError(t, err)

		err = s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, createTxn)
		require.ErrorContains(t, err, "AUTO_INCREMENT epoch exhausted")
		cols, err := store.GetColumns(ctx, 0, createTxn)
		require.NoError(t, err)
		require.Equal(t, before[0].Offset, cols[0].Offset)
	})
}

func TestDiscardOffsetResetRestoresCreatedTableCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()

		s := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		original := mustGetTableCache(t, s, ctx, 0)

		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, createTxn))
		replacement := mustGetTableCache(t, s, ctx, 0)
		require.NotSame(t, original, replacement)
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 1, createTxn, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), last)
		key := privateResetKey{txnID: string(createTxn.Txn().ID), tableID: 0}
		s.mu.Lock()
		previous := s.mu.createdResets[key]
		s.mu.Unlock()
		require.Same(t, original, previous)

		require.NoError(t, s.DiscardOffsetReset(ctx, 0, createTxn))
		require.NoError(t, s.DiscardOffsetReset(ctx, 0, createTxn))
		require.Same(t, original, mustGetTableCache(t, s, ctx, 0))
		s.mu.Lock()
		_, exists := s.mu.createdResets[key]
		s.mu.Unlock()
		require.False(t, exists)
		cache := replacement.(*tableCache)
		cache.lifecycle.Lock()
		require.True(t, cache.lifecycle.retired)
		require.True(t, cache.lifecycle.closed)
		cache.lifecycle.Unlock()

		require.NoError(t, createTxn.Rollback(ctx))
		originalCache := original.(*tableCache)
		originalCache.lifecycle.Lock()
		require.True(t, originalCache.lifecycle.retired)
		require.True(t, originalCache.lifecycle.closed)
		originalCache.lifecycle.Unlock()
	})
}

func TestDiscardOffsetResetRestoresOriginalCreatedTableCacheAfterRepeatedResets(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()

		s := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(2)
		def[0].ColIndex = 0
		def[1].ColIndex = 1
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		original := mustGetTableCache(t, s, ctx, 0)

		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, createTxn))
		firstReplacement := mustGetTableCache(t, s, ctx, 0)
		require.NotSame(t, original, firstReplacement)
		require.NoError(t, s.SetOffset(ctx, 0, def[1].ColIndex, def[1].ColName, 1999, createTxn))
		secondReplacement := mustGetTableCache(t, s, ctx, 0)
		require.NotSame(t, firstReplacement, secondReplacement)
		firstCache := firstReplacement.(*tableCache)
		firstCache.lifecycle.Lock()
		require.True(t, firstCache.lifecycle.retired)
		require.True(t, firstCache.lifecycle.closed)
		firstCache.lifecycle.Unlock()

		key := privateResetKey{txnID: string(createTxn.Txn().ID), tableID: 0}
		s.mu.Lock()
		previous := s.mu.createdResets[key]
		s.mu.Unlock()
		require.Same(t, original, previous)

		require.NoError(t, s.DiscardOffsetReset(ctx, 0, createTxn))
		require.Same(t, original, mustGetTableCache(t, s, ctx, 0))
		secondCache := secondReplacement.(*tableCache)
		secondCache.lifecycle.Lock()
		require.True(t, secondCache.lifecycle.retired)
		require.True(t, secondCache.lifecycle.closed)
		secondCache.lifecycle.Unlock()
		_, err = s.GetLastAllocateTS(ctx, 0, 0, createTxn, def[0].ColIndex)
		require.NoError(t, err)
		require.NoError(t, createTxn.Rollback(ctx))
	})
}

func TestDiscardOffsetResetRestoresOriginalCreatedTableCacheAfterLaterResetFailure(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()

		store := &failingGetColumnsStore{IncrValueStore: NewMemStore()}
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(2)
		def[0].ColIndex = 0
		def[1].ColIndex = 1
		require.NoError(t, s.Create(ctx, 0, def, createTxn))
		original := mustGetTableCache(t, s, ctx, 0)

		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, createTxn))
		firstReplacement := mustGetTableCache(t, s, ctx, 0)
		loadErr := errors.New("load columns after later reset")
		store.failWith(loadErr)
		err = s.SetOffset(ctx, 0, def[1].ColIndex, def[1].ColName, 1999, createTxn)
		require.ErrorIs(t, err, loadErr)

		require.NoError(t, s.DiscardOffsetReset(ctx, 0, createTxn))
		require.Same(t, original, mustGetTableCache(t, s, ctx, 0))
		firstCache := firstReplacement.(*tableCache)
		firstCache.lifecycle.Lock()
		require.True(t, firstCache.lifecycle.retired)
		require.True(t, firstCache.lifecycle.closed)
		firstCache.lifecycle.Unlock()
		_, err = s.GetLastAllocateTS(ctx, 0, 0, createTxn, def[0].ColIndex)
		require.NoError(t, err)
		require.NoError(t, createTxn.Rollback(ctx))
	})
}

func TestSetOffsetWithoutInsertDoesNotReservePrivateRange(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))

		alterTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, alterTxn))

		store.Lock()
		staged := append([]AutoColumn(nil), store.uncommitted[string(alterTxn.Txn().ID)][0]...)
		store.Unlock()
		require.Equal(t, uint64(999), staged[0].Offset,
			"ALTER without DML must not reserve a range in its private transaction")
		require.NoError(t, alterTxn.Commit(ctx))

		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 1, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), last)
	})
}

type lazyLoadResult struct {
	cache incrTableCache
	err   error
}

func TestLazyPrivateTableCacheCanceledWaiterDoesNotStealBuild(t *testing.T) {
	buildStarted := make(chan struct{})
	releaseBuild := make(chan struct{})
	var buildCalls atomic.Int64
	candidate := &countingIncrTableCache{tableID: 1}
	lazy := newLazyPrivateTableCache(1, nil, func(context.Context) (incrTableCache, error) {
		buildCalls.Add(1)
		close(buildStarted)
		<-releaseBuild
		return candidate, nil
	}).(*lazyPrivateTableCache)

	builderResult := make(chan lazyLoadResult, 1)
	go func() {
		cache, err := lazy.load(context.Background())
		builderResult <- lazyLoadResult{cache: cache, err: err}
	}()
	<-buildStarted

	waiterBase, cancelWaiter := context.WithCancel(context.Background())
	waiterCtx := &observedDoneContext{Context: waiterBase, observed: make(chan struct{})}
	waiterResult := make(chan lazyLoadResult, 1)
	go func() {
		cache, err := lazy.load(waiterCtx)
		waiterResult <- lazyLoadResult{cache: cache, err: err}
	}()
	<-waiterCtx.observed
	cancelWaiter()

	waiter := <-waiterResult
	require.Nil(t, waiter.cache)
	require.ErrorIs(t, waiter.err, context.Canceled)
	require.Equal(t, int64(1), buildCalls.Load())
	select {
	case result := <-builderResult:
		require.Failf(t, "builder returned before release", "result: %+v", result)
	default:
	}

	close(releaseBuild)
	builder := <-builderResult
	require.NoError(t, builder.err)
	require.Same(t, candidate, builder.cache)
	builder.cache.release()
	lazy.retire()
	require.Equal(t, int64(1), candidate.acquires.Load())
	require.Equal(t, int64(1), candidate.releases.Load())
	require.Equal(t, int64(1), candidate.retires.Load())
	require.Equal(t, int64(1), candidate.closes.Load())
}

func TestLazyPrivateTableCacheBuildErrorWakesGenerationAndLaterRetries(t *testing.T) {
	firstBuildStarted := make(chan struct{})
	releaseFirstBuild := make(chan struct{})
	buildErr := errors.New("first build failed")
	var buildCalls atomic.Int64
	candidate := &countingIncrTableCache{tableID: 1}
	lazy := newLazyPrivateTableCache(1, nil, func(context.Context) (incrTableCache, error) {
		if buildCalls.Add(1) == 1 {
			close(firstBuildStarted)
			<-releaseFirstBuild
			return nil, buildErr
		}
		return candidate, nil
	}).(*lazyPrivateTableCache)

	firstResult := make(chan lazyLoadResult, 1)
	go func() {
		cache, err := lazy.load(context.Background())
		firstResult <- lazyLoadResult{cache: cache, err: err}
	}()
	<-firstBuildStarted

	waiterCtx := &observedDoneContext{Context: context.Background(), observed: make(chan struct{})}
	waiterResult := make(chan lazyLoadResult, 1)
	go func() {
		cache, err := lazy.load(waiterCtx)
		waiterResult <- lazyLoadResult{cache: cache, err: err}
	}()
	<-waiterCtx.observed
	close(releaseFirstBuild)

	for _, result := range []lazyLoadResult{<-firstResult, <-waiterResult} {
		require.Nil(t, result.cache)
		require.ErrorIs(t, result.err, buildErr)
	}
	require.Equal(t, int64(1), buildCalls.Load(), "same-generation waiter must not retry")

	cache, err := lazy.load(context.Background())
	require.NoError(t, err)
	require.Same(t, candidate, cache)
	cache.release()
	require.Equal(t, int64(2), buildCalls.Load())
	lazy.retire()
	require.Equal(t, int64(1), candidate.acquires.Load())
	require.Equal(t, int64(1), candidate.releases.Load())
	require.Equal(t, int64(1), candidate.retires.Load())
	require.Equal(t, int64(1), candidate.closes.Load())
}

func TestLazyPrivateTableCacheRetireRejectsBlockedCandidate(t *testing.T) {
	buildStarted := make(chan struct{})
	releaseBuild := make(chan struct{})
	candidate := &countingIncrTableCache{tableID: 1}
	lazy := newLazyPrivateTableCache(1, nil, func(context.Context) (incrTableCache, error) {
		close(buildStarted)
		<-releaseBuild
		return candidate, nil
	}).(*lazyPrivateTableCache)

	resultC := make(chan lazyLoadResult, 1)
	go func() {
		cache, err := lazy.load(context.Background())
		resultC <- lazyLoadResult{cache: cache, err: err}
	}()
	<-buildStarted
	lazy.retire()
	close(releaseBuild)

	result := <-resultC
	require.Nil(t, result.cache)
	require.True(t, moerr.IsMoErrCode(result.err, moerr.ErrTxnNeedRetryWithDefChanged))
	require.Nil(t, lazy.mu.cache)
	lazy.retire()
	require.Zero(t, candidate.acquires.Load())
	require.Equal(t, int64(1), candidate.retires.Load())
	require.Equal(t, int64(1), candidate.closes.Load())
}

func TestServiceCloseWaitsForAdmittedLazyBuilder(t *testing.T) {
	s := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 100}).(*service)
	buildAdmitted := make(chan struct{})
	releaseBuild := make(chan struct{})
	candidate := &countingIncrTableCache{tableID: 1}
	lazy := newLazyPrivateTableCache(1, nil, func(ctx context.Context) (incrTableCache, error) {
		return s.buildPrivateTableCache(ctx, func() (incrTableCache, error) {
			close(buildAdmitted)
			<-releaseBuild
			return candidate, nil
		})
	}).(*lazyPrivateTableCache)
	key := privateResetKey{txnID: "close-gate", tableID: 1}
	s.mu.Lock()
	s.mu.private[key] = lazy
	s.mu.Unlock()

	loadResult := make(chan lazyLoadResult, 1)
	go func() {
		cache, err := lazy.load(context.Background())
		loadResult <- lazyLoadResult{cache: cache, err: err}
	}()
	<-buildAdmitted

	closeResult := make(chan struct{})
	go func() {
		s.Close()
		close(closeResult)
	}()
	closedObserved := make(chan struct{})
	go func() {
		for {
			s.mu.Lock()
			closed := s.mu.closed
			s.mu.Unlock()
			if closed {
				close(closedObserved)
				return
			}
			runtime.Gosched()
		}
	}()
	<-closedObserved
	select {
	case <-closeResult:
		require.Fail(t, "Close returned while an admitted builder was blocked")
	default:
	}

	close(releaseBuild)
	result := <-loadResult
	require.Nil(t, result.cache)
	require.True(t, moerr.IsMoErrCode(result.err, moerr.ErrTxnNeedRetryWithDefChanged))
	<-closeResult
	require.Nil(t, lazy.mu.cache)
	require.Zero(t, candidate.acquires.Load())
	require.Equal(t, int64(1), candidate.retires.Load())
	require.Equal(t, int64(1), candidate.closes.Load())
	s.mu.Lock()
	_, exists := s.mu.private[key]
	s.mu.Unlock()
	require.False(t, exists)
}

func TestPrivateOffsetResetBuildsOneCacheForConcurrentUsers(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))
		txnOp, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.Create(ctx, 0, def, txnOp))
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, txnOp))
		require.True(t, txnOp.Txn().RequireAutoIncrEpochFenceCommit)

		key := privateResetKey{txnID: string(txnOp.Txn().ID), tableID: 0}
		s.mu.Lock()
		lazy := s.mu.private[key].(*lazyPrivateTableCache)
		s.mu.Unlock()

		const users = 8
		caches := make(chan incrTableCache, users)
		errs := make(chan error, users)
		var wg sync.WaitGroup
		for range users {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cache, err := lazy.load(ctx)
				if err == nil {
					cache.release()
				}
				caches <- cache
				errs <- err
			}()
		}
		wg.Wait()
		close(caches)
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
		var first incrTableCache
		for cache := range caches {
			if first == nil {
				first = cache
			} else {
				require.Same(t, first, cache)
			}
		}

		store.Lock()
		staged := append([]AutoColumn(nil), store.uncommitted[string(txnOp.Txn().ID)][0]...)
		store.Unlock()
		require.Equal(t, uint64(1099), staged[0].Offset,
			"concurrent users must reserve exactly one 100-value range")
	})
}

func TestOffsetResetCacheRetiredOnTransactionClose(t *testing.T) {
	for _, commit := range []bool{false, true} {
		name := "rollback"
		if commit {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
				defer cancel()

				store := NewMemStore().(*memStore)
				s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
				defer s.Close()
				def := newTestTableDef(1)
				require.NoError(t, store.Create(ctx, 0, def, nil))

				txnOp, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				require.NoError(t, store.Create(ctx, 0, def, txnOp))
				require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, txnOp))

				key := privateResetKey{txnID: string(txnOp.Txn().ID), tableID: 0}
				s.mu.Lock()
				private := s.mu.private[key]
				s.mu.Unlock()
				require.NotNil(t, private)

				if commit {
					require.NoError(t, txnOp.Commit(ctx))
				} else {
					require.NoError(t, txnOp.Rollback(ctx))
				}

				s.mu.Lock()
				_, exists := s.mu.private[key]
				s.mu.Unlock()
				require.False(t, exists)
				cache := private.(*lazyPrivateTableCache)
				cache.lifecycle.Lock()
				require.True(t, cache.lifecycle.retired)
				require.True(t, cache.lifecycle.closed)
				cache.lifecycle.Unlock()
			})
		})
	}
}

func TestDiscardOffsetResetRetiresPrivateCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))

		txnOp, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.Create(ctx, 0, def, txnOp))
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, txnOp))

		key := privateResetKey{txnID: string(txnOp.Txn().ID), tableID: 0}
		s.mu.Lock()
		private := s.mu.private[key]
		s.mu.Unlock()
		require.NotNil(t, private)

		require.NoError(t, s.DiscardOffsetReset(ctx, 0, txnOp))
		require.NoError(t, s.DiscardOffsetReset(ctx, 0, txnOp))

		s.mu.Lock()
		_, exists := s.mu.private[key]
		s.mu.Unlock()
		require.False(t, exists)
		cache := private.(*lazyPrivateTableCache)
		cache.lifecycle.Lock()
		require.True(t, cache.lifecycle.retired)
		require.True(t, cache.lifecycle.closed)
		cache.lifecycle.Unlock()
	})
}

func TestServiceCloseRetiresPrivateOffsetResetCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))

		txnOp, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.Create(ctx, 0, def, txnOp))
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, txnOp))

		key := privateResetKey{txnID: string(txnOp.Txn().ID), tableID: 0}
		s.mu.Lock()
		private := s.mu.private[key]
		s.mu.Unlock()
		require.NotNil(t, private)

		s.Close()
		cache := private.(*lazyPrivateTableCache)
		cache.lifecycle.Lock()
		require.True(t, cache.lifecycle.retired)
		require.True(t, cache.lifecycle.closed)
		cache.lifecycle.Unlock()
	})
}

func TestPrivateOffsetResetIsVisibleOnlyToOwningTransaction(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))

		owner, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.Create(ctx, 0, def, owner))
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 999, owner))
		other, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)

		otherInput := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		otherLast, err := s.InsertValues(ctx, 0, 1, other, []*vector.Vector{otherInput}, 1, 0)
		require.NoError(t, err)
		require.Less(t, otherLast, uint64(1000))

		key := privateResetKey{txnID: string(owner.Txn().ID), tableID: 0}
		s.mu.Lock()
		lazy := s.mu.private[key].(*lazyPrivateTableCache)
		s.mu.Unlock()
		loaded, err := lazy.load(ctx)
		require.NoError(t, err)
		private := loaded.(*tableCache)
		loaded.release()
		privateTS := timestamp.Timestamp{PhysicalTime: 42, LogicalTime: 7}
		private.mu.Lock()
		privateCol := private.mu.cols[def[0].ColName]
		private.mu.Unlock()
		privateCol.Lock()
		privateCol.ranges.allocatedAt[0] = privateTS
		privateCol.Unlock()
		gotTS, err := s.GetLastAllocateTS(ctx, 0, 1, owner, def[0].ColIndex)
		require.NoError(t, err)
		require.Equal(t, privateTS, gotTS)

		ownerInput := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		ownerLast, err := s.InsertValues(ctx, 0, 1, owner, []*vector.Vector{ownerInput}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), ownerLast)

		privateCol.Lock()
		privateCol.ranges.values = nil
		privateCol.ranges.allocatedAt = nil
		privateCol.overflow = true
		privateCol.Unlock()
		ownerInput = newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 0, 1, owner, []*vector.Vector{ownerInput}, 1, 0)
		require.Error(t, err, "a present private cache must never fall back to the committed cache")
	})
}

func TestFailedPrivateOffsetResetInstallRetiresCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))
		txnOp, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.Create(ctx, 0, def, txnOp))

		private, err := newTableCache(ctx, s.sid, 0, 0, def, s.cfg, s.allocator, txnOp, false)
		require.NoError(t, err)
		s.Close()
		require.Error(t, s.installPrivateReset(ctx, 0, txnOp, private))

		cache := private.(*tableCache)
		cache.lifecycle.Lock()
		require.True(t, cache.lifecycle.retired)
		require.True(t, cache.lifecycle.closed)
		cache.lifecycle.Unlock()
	})
}

func TestInsertValuesReplacesCacheOnAutoIncrementEpochChange(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore()
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()

		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, op))
		require.NoError(t, op.Commit(ctx))

		vecType := types.New(types.T_uint64, 0, 0)
		input := newTestVector[uint64](1, vecType, nil, nil)
		last, err := s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(101), last)

		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 1000, nil))
		input = newTestVector[uint64](1, vecType, nil, nil)
		last, err = s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1001), last)

		s.mu.Lock()
		cached := s.mu.tables[0]
		s.mu.Unlock()
		require.Equal(t, uint32(8), cached.epoch())
	})
}

func TestTwoServicesKeepStaleRangesAcrossTransactionalReset(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := NewMemStore().(*memStore)
		cn1 := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		cn2 := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer cn1.Close()
		defer cn2.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, cn1.Create(ctx, 0, def, createTxn))
		require.NoError(t, createTxn.Commit(ctx))

		const (
			oldEpoch        = uint32(7)
			newEpoch        = uint32(8)
			effectiveOffset = uint64(999)
		)

		vecType := types.New(types.T_uint64, 0, 0)
		input1 := newTestVector[uint64](1, vecType, nil, nil)
		last1, err := cn1.InsertValues(ctx, 0, oldEpoch, nil, []*vector.Vector{input1}, 1, 0)
		require.NoError(t, err)
		input2 := newTestVector[uint64](1, vecType, nil, nil)
		last2, err := cn2.InsertValues(ctx, 0, oldEpoch, nil, []*vector.Vector{input2}, 1, 0)
		require.NoError(t, err)
		// Create reserves the first range in its transaction; the first epoch-7
		// committed caches therefore start at 101 and 201 respectively.
		require.Equal(t, uint64(101), last1)
		require.Equal(t, uint64(201), last2)
		require.LessOrEqual(t, last1, effectiveOffset)
		require.LessOrEqual(t, last2, effectiveOffset)

		alterTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, cn1.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, effectiveOffset, alterTxn))
		require.NoError(t, alterTxn.Commit(ctx))

		// CN2 is deliberately not reloaded. Its known epoch-7 cache can still generate
		// a value below the effective offset; the TN fence test consumes this same
		// stale-value/epoch shape and proves that it cannot commit after ALTER.
		input2 = newTestVector[uint64](1, vecType, nil, nil)
		staleGenerated, err := cn2.InsertValues(ctx, 0, oldEpoch, nil, []*vector.Vector{input2}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(202), staleGenerated)
		require.LessOrEqual(t, staleGenerated, effectiveOffset)

		// A retry planned at epoch 8 replaces CN2's stale cache from durable metadata.
		input2 = newTestVector[uint64](1, vecType, nil, nil)
		retryGenerated, err := cn2.InsertValues(ctx, 0, newEpoch, nil, []*vector.Vector{input2}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), retryGenerated)
		require.Greater(t, retryGenerated, effectiveOffset)
	})
}

func TestInsertValuesFailedEpochReplacementPreservesOldCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := &failingGetColumnsStore{IncrValueStore: NewMemStore()}
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()

		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, op))
		require.NoError(t, op.Commit(ctx))

		vecType := types.New(types.T_uint64, 0, 0)
		input := newTestVector[uint64](1, vecType, nil, nil)
		last, err := s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)

		loadErr := errors.New("load version 8")
		store.failWith(loadErr)
		input = newTestVector[uint64](1, vecType, nil, nil)
		_, err = s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
		require.ErrorIs(t, err, loadErr)

		store.failWith(nil)
		input = newTestVector[uint64](1, vecType, nil, nil)
		next, err := s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, last+1, next)
	})
}

func TestTableCacheRetireWaitsForActiveUsers(t *testing.T) {
	c := &tableCache{}
	c.acquire()
	c.retire()

	c.lifecycle.Lock()
	require.False(t, c.lifecycle.closed)
	c.lifecycle.Unlock()

	c.release()
	c.lifecycle.Lock()
	require.True(t, c.lifecycle.closed)
	c.lifecycle.Unlock()
}

func TestInsertValuesRejectsOlderEpoch(t *testing.T) {
	runServiceTests(t, 1, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		vecType := types.New(types.T_uint64, 0, 0)
		input := newTestVector[uint64](1, vecType, nil, nil)
		_, err := s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)

		input = newTestVector[uint64](1, vecType, nil, nil)
		_, err = s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
		require.Equal(t, uint32(8), mustGetTableCache(t, s, ctx, 0).epoch())
	})
}

func TestInsertValuesRollbackDiscardsTxnInstalledNewerEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		s := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 10}).(*service)
		defer s.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Create(ctx, 0, newTestTableDef(1), createTxn))
		require.NoError(t, createTxn.Commit(ctx))

		vecType := types.New(types.T_uint64, 0, 0)
		input := newTestVector[uint64](1, vecType, nil, nil)
		_, err = s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)

		alterTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		input = newTestVector[uint64](1, vecType, nil, nil)
		_, err = s.InsertValues(ctx, 0, 8, alterTxn, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint32(8), mustGetTableCache(t, s, ctx, 0).epoch())
		require.NoError(t, alterTxn.Rollback(ctx))

		input = newTestVector[uint64](1, vecType, nil, nil)
		_, err = s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint32(7), mustGetTableCache(t, s, ctx, 0).epoch())
	})
}

func TestInsertValuesCommitKeepsTxnInstalledNewerEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		s := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 10}).(*service)
		defer s.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Create(ctx, 0, newTestTableDef(1), createTxn))
		require.NoError(t, createTxn.Commit(ctx))

		alterTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 0, 8, alterTxn, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.NoError(t, alterTxn.Commit(ctx))

		input = newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint32(8), mustGetTableCache(t, s, ctx, 0).epoch())
	})
}

func TestInsertValuesRejectsOlderBuilderFinishingAfterNewerEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
		s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
		defer s.Close()
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Create(ctx, 0, newTestTableDef(1), op))
		require.NoError(t, op.Commit(ctx))

		started, release := store.blockNext()
		defer release()
		oldErr := make(chan error, 1)
		go func() {
			input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			_, err := s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
			oldErr <- err
		}()
		<-started
		waiterCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
		waiterErr := make(chan error, 1)
		go func() {
			input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			_, err := s.InsertValues(waiterCtx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
			waiterErr <- err
		}()
		<-waiterCtx.observed

		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.True(t, moerr.IsMoErrCode(<-waiterErr, moerr.ErrTxnNeedRetryWithDefChanged))
		release()
		require.True(t, moerr.IsMoErrCode(<-oldErr, moerr.ErrTxnNeedRetryWithDefChanged))
		require.Equal(t, uint32(8), mustGetTableCache(t, s, ctx, 0).epoch())
	})
}

func TestInsertValuesBuilderCannotReviveCacheAfterReload(t *testing.T) {
	testBlockedBuilderInvalidation(t, false, false)
}

func TestInsertValuesBuilderCannotReviveCacheAfterClose(t *testing.T) {
	testBlockedBuilderInvalidation(t, true, false)
}

func TestSetOffsetWaitsForQueuedOldAllocation(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := &blockingAllocateStore{IncrValueStore: NewMemStore()}
		s := NewIncrService("", store, Config{CountPerAllocate: 2, LowCapacity: 1}).(*service)
		defer s.Close()
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, op))
		require.NoError(t, op.Commit(ctx))

		started, release := store.blockNext()
		defer release()
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1), last)
		<-started

		setResult := make(chan error, 1)
		go func() { setResult <- s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 99, nil) }()
		require.Eventually(t, func() bool {
			return len(s.allocator.(*allocator).c) == 1
		}, time.Second, time.Millisecond)
		release()
		require.NoError(t, <-setResult)

		input = newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err = s.InsertValues(ctx, 0, 1, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(100), last)
	})
}

func TestGetLastAllocateTSUsesRequestedEpochCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore()
		s := NewIncrService("", store, Config{CountPerAllocate: 2, LowCapacity: 1}).(*service)
		defer s.Close()
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, op))
		require.NoError(t, op.Commit(ctx))
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 99, nil))

		_, err = s.GetLastAllocateTS(ctx, 0, 1, nil, def[0].ColIndex)
		require.NoError(t, err)
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 1, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(100), last)
	})
}

func TestCanceledSetOffsetDoesNotRunQueuedForceUpdate(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		mem := NewMemStore().(*memStore)
		store := &blockingAllocateStore{IncrValueStore: mem}
		s := NewIncrService("", store, Config{CountPerAllocate: 2, LowCapacity: 1}).(*service)
		defer s.Close()
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		def := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 0, def, op))
		require.NoError(t, op.Commit(ctx))

		started, release := store.blockNext()
		defer release()
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		<-started

		setCtx, cancelSet := context.WithCancel(ctx)
		setResult := make(chan error, 1)
		go func() { setResult <- s.SetOffset(setCtx, 0, def[0].ColIndex, def[0].ColName, 99, nil) }()
		require.Eventually(t, func() bool {
			return len(s.allocator.(*allocator).c) == 1
		}, time.Second, time.Millisecond)
		cancelSet()
		require.ErrorIs(t, <-setResult, context.Canceled)
		release()

		require.NoError(t, s.allocator.updateMinValue(ctx, 0, def[0].ColName, 0, nil))
		mem.Lock()
		offset := mem.caches[0][0].Offset
		mem.Unlock()
		require.Equal(t, uint64(4), offset)
	})
}

func TestForceSetOffsetUsesBoundedContext(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	store := &deadlineCheckingForceSetOffsetStore{
		IncrValueStore: NewMemStore(),
		deadline:       make(chan time.Time, 1),
	}
	require.NoError(t, store.Create(ctx, 0, newTestTableDef(1), nil))
	allocator := newValueAllocator("", store).(*allocator)
	defer allocator.close()

	require.NoError(t, allocator.forceSetOffset(ctx, 0, 0, "auto_col", 99, nil))
	deadline := <-store.deadline
	remaining := time.Until(deadline)
	require.Positive(t, remaining)
	require.LessOrEqual(t, remaining, defaultForceSetOffsetTimeout)
}

func TestRetiredTableCacheCannotQueueAllocation(t *testing.T) {
	allocator := &countingAllocator{}
	col := &columnCache{
		col:       AutoColumn{TableID: 1, ColName: "auto", Step: 1},
		cfg:       Config{CountPerAllocate: 2, LowCapacity: 1},
		ranges:    &ranges{step: 1},
		allocator: allocator,
		committed: true,
	}
	c := &tableCache{}
	c.mu.cols = map[string]*columnCache{"auto": col}
	c.retire()
	col.preAllocate(context.Background(), 1, 2, nil, false)
	require.Zero(t, allocator.asyncCalls.Load())
}

func TestPreAllocateClearsStateWhenEnqueueFails(t *testing.T) {
	allocator := &countingAllocator{asyncErr: context.Canceled}
	col := &columnCache{
		col:       AutoColumn{TableID: 1, ColName: "auto", Step: 1},
		cfg:       Config{CountPerAllocate: 2, LowCapacity: 1},
		ranges:    &ranges{step: 1},
		allocator: allocator,
		committed: true,
	}
	col.preAllocate(context.Background(), 1, 2, nil, false)
	col.Lock()
	allocating := col.allocating
	col.Unlock()
	require.False(t, allocating)
}

func testBlockedBuilderInvalidation(t *testing.T, closeService, pkRetry bool) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
		s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
		if !closeService {
			defer s.Close()
		}
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Create(ctx, 0, newTestTableDef(1), op))
		require.NoError(t, op.Commit(ctx))

		if pkRetry {
			require.NoError(t, s.Reload(ctx, 0))
		}
		started, release := store.blockNext()
		defer release()
		result := make(chan error, 1)
		go func() {
			input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			_, err := s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
			result <- err
		}()
		<-started
		waiterCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
		waiterResult := make(chan error, 1)
		go func() {
			input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			_, err := s.InsertValues(waiterCtx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
			waiterResult <- err
		}()
		<-waiterCtx.observed
		if closeService {
			closed := make(chan struct{})
			go func() {
				s.Close()
				close(closed)
			}()
			require.Eventually(t, func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.mu.closed
			}, time.Second, time.Millisecond)
			require.True(t, moerr.IsMoErrCode(<-waiterResult, moerr.ErrTxnNeedRetryWithDefChanged))
			release()
			<-closed
		} else {
			if pkRetry {
				refreshed, err := s.ReloadForPKRetry(ctx, 0, 8, nil)
				require.NoError(t, err)
				require.True(t, refreshed)
			} else {
				require.NoError(t, s.Reload(ctx, 0))
			}
			require.True(t, moerr.IsMoErrCode(<-waiterResult, moerr.ErrTxnNeedRetryWithDefChanged))
			release()
		}
		require.True(t, moerr.IsMoErrCode(<-result, moerr.ErrTxnNeedRetryWithDefChanged))
		s.mu.Lock()
		cache, installed := s.mu.tables[0]
		_, generationExists := s.mu.generation[0]
		_, generationBuildExists := s.mu.generationBuilds[0]
		s.mu.Unlock()
		require.False(t, generationExists)
		require.False(t, generationBuildExists)
		if closeService {
			require.True(t, installed)
			require.Equal(t, uint32(0), cache.epoch())
		} else {
			require.False(t, installed)
		}
	})
}

func TestMemStoreForceSetOffset(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			store := ss[0].store.(*memStore)
			op := ops[0]
			def := newTestTableDef(1)
			require.NoError(t, store.Create(ctx, 0, def, op))

			// ForceSetOffset bypasses the monotonic guard, allowing any value.
			require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 50, op))

			store.Lock()
			require.Equal(t, uint64(50), store.uncommitted[string(op.Txn().ID)][0][0].Offset)
			store.Unlock()
		})
}

func TestMemStoreForceSetOffsetLowerThanCurrent(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(
			ctx context.Context,
			ss []*service,
			ops []client.TxnOperator,
		) {
			store := ss[0].store.(*memStore)
			op := ops[0]
			def := newTestTableDef(1)
			require.NoError(t, store.Create(ctx, 0, def, op))

			// Raise offset first with monotonic SetOffset.
			require.NoError(t, store.SetOffset(ctx, 0, def[0].ColName, 1000, op))

			// ForceSetOffset can lower it below the current value.
			require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 100, op))

			store.Lock()
			require.Equal(t, uint64(100), store.uncommitted[string(op.Txn().ID)][0][0].Offset)
			store.Unlock()
		})
}

func TestMemStoreForceSetOffsetCreatesTransactionPrivateState(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore().(*memStore)
		def := newTestTableDef(1)
		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.Create(ctx, 0, def, createTxn))
		require.NoError(t, createTxn.Commit(ctx))
		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 10, nil))

		rollbackTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 99, rollbackTxn))
		store.Lock()
		require.Equal(t, uint64(10), store.caches[0][0].Offset)
		require.Equal(t, uint64(99), store.uncommitted[string(rollbackTxn.Txn().ID)][0][0].Offset)
		store.Unlock()
		require.NoError(t, rollbackTxn.Rollback(ctx))
		store.Lock()
		require.Equal(t, uint64(10), store.caches[0][0].Offset)
		_, exists := store.uncommitted[string(rollbackTxn.Txn().ID)]
		store.Unlock()
		require.False(t, exists)

		commitTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColIndex, def[0].ColName, 77, commitTxn))
		require.NoError(t, commitTxn.Commit(ctx))
		store.Lock()
		require.Equal(t, uint64(77), store.caches[0][0].Offset)
		store.Unlock()
	})
}

func runServiceTests(
	t *testing.T,
	n int,
	fn func(ctx context.Context, ss []*service, ops []client.TxnOperator),
) {
	client.RunTxnTests(func(
		tc client.TxnClient,
		ts rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		ss := make([]*service, 0, n)
		ops := make([]client.TxnOperator, 0, n)
		store := NewMemStore()
		for i := 0; i < n; i++ {
			ss = append(ss, NewIncrService("", store, Config{CountPerAllocate: 1}).(*service))

			op, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			ops = append(ops, op)
		}
		defer func() {
			for _, s := range ss {
				s.Close()
			}
		}()

		fn(ctx, ss, ops)
	})
}

func newTestTableDef(autoCols int) []AutoColumn {
	var cols []AutoColumn
	for i := 0; i < autoCols; i++ {
		cols = append(cols, AutoColumn{
			ColName: fmt.Sprintf("auto_%d", i),
			Step:    1,
			Offset:  0,
		})
	}
	return cols
}

func waitStoreCachesCommitted(
	_ *testing.T,
	store *memStore,
	n int) {
	for {
		store.Lock()
		if len(store.caches[0]) == n {
			store.Unlock()
			return
		}
		store.Unlock()
		time.Sleep(time.Millisecond * 10)
	}
}

func checkStoreCachesCommitted(
	t *testing.T,
	store *memStore,
	n int) {
	store.Lock()
	defer store.Unlock()
	require.Equal(t, n, len(store.caches[0]))
}

func checkStoreCachesUncommitted(
	t *testing.T,
	store *memStore,
	txnOp client.TxnOperator,
	n int) {
	store.Lock()
	defer store.Unlock()
	require.Equal(t, n, len(store.uncommitted[string(txnOp.Txn().ID)][0]))
}
