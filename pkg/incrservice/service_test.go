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
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type setOffsetStore struct {
	IncrValueStore

	t           *testing.T
	forceCalled bool
	tableID     uint64
	colName     string
	offset      uint64
}

type failingGetColumnsStore struct {
	IncrValueStore

	mu  sync.Mutex
	err error
}

type blockingGetColumnsStore struct {
	IncrValueStore

	mu      sync.Mutex
	block   bool
	started chan struct{}
	release chan struct{}
}

type blockingAllocateStore struct {
	IncrValueStore

	mu      sync.Mutex
	block   bool
	started chan struct{}
	release chan struct{}
}

type deadlineCheckingForceSetOffsetStore struct {
	IncrValueStore
	deadline chan time.Time
}

func (s *deadlineCheckingForceSetOffsetStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	deadline, ok := ctx.Deadline()
	if !ok {
		return errors.New("ForceSetOffset context has no deadline")
	}
	s.deadline <- deadline
	return s.IncrValueStore.ForceSetOffset(ctx, tableID, colName, offset, txnOp)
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
		}
		if err := context.Cause(ctx); err != nil {
			return 0, 0, timestamp.Timestamp{}, err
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

type countingIncrTableCache struct {
	tableID  uint64
	acquires atomic.Int64
	releases atomic.Int64
	retires  atomic.Int64
	closes   atomic.Int64
	retired  atomic.Bool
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
func (c *countingIncrTableCache) commit()               {}
func (c *countingIncrTableCache) columns() []AutoColumn { return nil }
func (c *countingIncrTableCache) insertAutoValues(context.Context, uint64, []*vector.Vector, int, int64) (uint64, error) {
	return 0, nil
}
func (c *countingIncrTableCache) currentValue(context.Context, uint64, string) (uint64, error) {
	return 0, nil
}
func (c *countingIncrTableCache) getLastAllocateTS(context.Context, string) (timestamp.Timestamp, error) {
	return timestamp.Timestamp{}, nil
}
func (c *countingIncrTableCache) adjust(context.Context, []AutoColumn) error { return nil }
func (c *countingIncrTableCache) close() error {
	c.closes.Add(1)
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

func (a *countingAllocator) forceSetOffset(context.Context, uint64, string, uint64, client.TxnOperator) error {
	return nil
}

func (a *countingAllocator) close() {}

func (s *blockingGetColumnsStore) blockNext() (<-chan struct{}, chan<- struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.block = true
	s.started = make(chan struct{})
	s.release = make(chan struct{})
	return s.started, s.release
}

func (s *blockingGetColumnsStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) ([]AutoColumn, error) {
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
		}
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
	}
	return s.IncrValueStore.GetColumns(ctx, tableID, txnOp)
}

func (s *failingGetColumnsStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) ([]AutoColumn, error) {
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
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	s.forceCalled = true
	s.tableID = tableID
	s.colName = colName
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
			assert.Equal(t, 0, len(s.mu.deletes))
			assert.Equal(t, 1, len(s.mu.creates[string(op.Txn().ID)]))
			assert.Equal(t, 2, len(s.mu.tables[0].columns()))
			s.mu.Unlock()
			checkStoreCachesUncommitted(t, s.store.(*memStore), op, 2)

			require.NoError(t, op.Commit(ctx))
			s.mu.Lock()
			assert.Equal(t, 1, len(s.mu.tables))
			assert.Equal(t, 0, len(s.mu.creates))
			assert.Equal(t, 0, len(s.mu.deletes))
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
			tc, err := s2.acquireTableCacheForEpoch(ctx, 0, 0, nil)
			require.NoError(t, err)
			tc.release()
			s2.mu.Lock()
			assert.Equal(t, 1, len(s2.mu.tables))
			assert.Equal(t, 0, len(s2.mu.creates))
			assert.Equal(t, 0, len(s2.mu.deletes))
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
			tc, err := s2.acquireTableCacheForEpoch(ctx, 0, 0, nil)
			require.NoError(t, err)
			tc.release()

			v := uint64(100000000)
			s.mu.Lock()
			c := s.mu.tables[0].(*tableCache)
			s.mu.Unlock()

			c.mu.Lock()
			cc := c.mu.cols[def[0].ColName]
			c.mu.Unlock()
			err = cc.persistManualValue(ctx, 0, v, nil)
			require.NoError(t, err)

			require.NoError(t, s2.Reload(ctx, 0))
			tc, err = s2.acquireTableCacheForEpoch(ctx, 0, 0, nil)
			require.NoError(t, err)
			defer tc.release()

			c = tc.(*tableCache)
			c.mu.Lock()
			cc = c.mu.cols[def[0].ColName]
			c.mu.Unlock()

			require.Equal(t, v+1, cc.ranges.current())
		})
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

func TestVerifyResetOffset(t *testing.T) {
	ctx := context.Background()
	id := AutoColumn{ColName: "id", Offset: 499}
	other := AutoColumn{ColName: "other", Offset: 499}
	require.NoError(t, verifyResetOffset(ctx, 7, []AutoColumn{other, id}, "id", 499))
	require.Error(t, verifyResetOffset(ctx, 7, []AutoColumn{other}, "id", 499))
	require.Error(t, verifyResetOffset(ctx, 7, []AutoColumn{id, id}, "id", 499))
	require.Error(t, verifyResetOffset(ctx, 7, []AutoColumn{id}, "id", 99))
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

			require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 42, nil))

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

			require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, math.MaxUint64-1, nil))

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

func TestSetOffsetDoesNotReadCommittedColumns(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	store := &setOffsetStore{t: t}
	allocator := newValueAllocator(t.Context(), "", store)
	defer allocator.close()
	s := &service{store: store, allocator: allocator}

	require.NoError(t, s.SetOffset(ctx, 10, "auto_col", 99, nil))
	require.True(t, store.forceCalled)
	require.Equal(t, uint64(10), store.tableID)
	require.Equal(t, "auto_col", store.colName)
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
			err := s.SetOffset(ctx, 42, "auto_0", 42, ops[0])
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
			require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColName, 99, nil))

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
			assert.Equal(t, 0, len(s.mu.deletes))
			assert.Equal(t, 1, len(s.mu.creates[string(op.Txn().ID)]))
			assert.Equal(t, 2, len(s.mu.tables[0].columns()))
			s.mu.Unlock()
			checkStoreCachesUncommitted(t, s.store.(*memStore), op, 2)

			require.NoError(t, op.Rollback(ctx))
			s.mu.Lock()
			assert.Equal(t, 0, len(s.mu.creates))
			assert.Equal(t, 0, len(s.mu.deletes))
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
			require.NoError(t, s.Delete(ctx, 0, op2))
			require.NoError(t, op2.Rollback(ctx))
			checkStoreCachesCommitted(t, s.store.(*memStore), 2)
		})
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
		})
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
			require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 100, nil))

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

		require.NoError(t, cn2.SetOffset(ctx, 0, def[0].ColName, 100, nil))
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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 50, alterTxn))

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
		require.Equal(t, lastBeforeAlter+1, lastAfterRollback)
		require.LessOrEqual(t, lastAfterRollback, committedOffset)
	})
}

func TestSetOffsetTransactionUsesPendingOffsetForInsert(t *testing.T) {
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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, alterTxn))

		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 1, alterTxn, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), last)
	})
}

func TestSetOffsetOnNewTablePublishesFreshCacheAfterCommit(t *testing.T) {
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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, createTxn))
		key := privateResetKey{txnID: string(createTxn.Txn().ID), tableID: 0}
		require.NoError(t, createTxn.Commit(ctx))
		s.mu.Lock()
		_, resetExists := s.mu.createdResets[key]
		s.mu.Unlock()
		require.False(t, resetExists)

		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), last)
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
		original := s.getTableCache(0)

		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, createTxn))
		replacement := s.getTableCache(0)
		require.NotSame(t, original, replacement)
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 0, 0, createTxn, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), last)
		key := privateResetKey{txnID: string(createTxn.Txn().ID), tableID: 0}
		s.mu.Lock()
		previous := s.mu.createdResets[key]
		s.mu.Unlock()
		require.Same(t, original, previous)

		require.NoError(t, s.DiscardOffsetReset(ctx, 0, createTxn))
		require.NoError(t, s.DiscardOffsetReset(ctx, 0, createTxn))
		require.Same(t, original, s.getTableCache(0))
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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, alterTxn))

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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, txnOp))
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
				require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, txnOp))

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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, txnOp))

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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, txnOp))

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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 999, owner))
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
		gotTS, err := s.GetLastAllocateTS(ctx, 0, 1, owner, def[0].ColName)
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

		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColName, 1000, nil))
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
		require.NoError(t, cn1.SetOffset(ctx, 0, def[0].ColName, effectiveOffset, alterTxn))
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
		require.Equal(t, uint32(8), s.getTableCache(0).epoch())
	})
}

func TestInsertValuesRollbackDiscardsPrivateEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore()
		s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
		defer s.Close()
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))
		require.Equal(t, uint64(1), reviewInsertID[int64](t, ctx, s, nil, 7, types.T_int64))
		original := s.getTableCache(0)

		// Only an actual uncommitted reset belongs to the caller. Merely
		// observing a newer catalog epoch in a DML txn is a public lookup.
		alter, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer alter.Rollback(ctx)
		require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 8, alter), 0, def[0].ColName, 49, alter))
		require.Equal(t, uint64(50), reviewInsertID[int64](t, ctx, s, alter, 8, types.T_int64))
		require.Same(t, original, s.getTableCache(0))
		require.NoError(t, alter.Rollback(ctx))
		require.Same(t, original, s.getTableCache(0))
		require.Equal(t, uint64(2), reviewInsertID[int64](t, ctx, s, nil, 7, types.T_int64))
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
		require.Equal(t, uint32(8), s.getTableCache(0).epoch())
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
		oldErr := make(chan error, 1)
		go func() {
			input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			_, err := s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
			oldErr <- err
		}()
		<-started
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		close(release)
		require.True(t, moerr.IsMoErrCode(<-oldErr, moerr.ErrTxnNeedRetryWithDefChanged))
		require.Equal(t, uint32(8), s.getTableCache(0).epoch())
	})
}

func TestInsertValuesBuilderCannotReviveCacheAfterReload(t *testing.T) {
	testBlockedBuilderInvalidation(t, false)
}

func TestInsertValuesBuilderCannotReviveCacheAfterClose(t *testing.T) {
	testBlockedBuilderInvalidation(t, true)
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
		go func() { setResult <- s.SetOffset(ctx, 0, def[0].ColName, 99, nil) }()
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
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 99, nil))

		_, err = s.GetLastAllocateTS(ctx, 0, 1, nil, def[0].ColName)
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
		go func() { setResult <- s.SetOffset(setCtx, 0, def[0].ColName, 99, nil) }()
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
	allocator := newValueAllocator(t.Context(), "", store).(*allocator)
	defer allocator.close()

	require.NoError(t, allocator.forceSetOffset(ctx, 0, "auto_0", 99, nil))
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
	col.preAllocate(context.Background(), 1, 2, nil)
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
	col.preAllocate(context.Background(), 1, 2, nil)
	col.Lock()
	allocating := col.allocation != nil
	col.Unlock()
	require.False(t, allocating)
}

func testBlockedBuilderInvalidation(t *testing.T, closeService bool) {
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

		started, release := store.blockNext()
		result := make(chan error, 1)
		go func() {
			input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			_, err := s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
			result <- err
		}()
		<-started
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
			close(release)
			<-closed
		} else {
			require.NoError(t, s.Reload(ctx, 0))
			close(release)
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
			require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColName, 50, op))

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
			require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColName, 100, op))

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
		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColName, 10, nil))

		rollbackTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColName, 99, rollbackTxn))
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
		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColName, 77, commitTxn))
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

// ownershipStore models the SQL store's ownership read over committed rows: a column is internal only
// when the table GetColumns resolves ownership against (the replacement table under
// autoColumnPolicyTableKey) has a hidden __mo_fake_pk_col.
type ownershipStore struct {
	IncrValueStore
	hidden map[uint64]bool
}

func (s *ownershipStore) GetColumns(ctx context.Context, tableID uint64, _ client.TxnOperator) ([]AutoColumn, error) {
	// the committed rows: memStore keys a txn's view by its uncommitted writes only
	cols, err := s.IncrValueStore.GetColumns(ctx, tableID, nil)
	if err != nil {
		return nil, err
	}
	owner := tableID
	if replacement, ok := ctx.Value(autoColumnPolicyTableKey{}).(uint64); ok {
		owner = replacement
	}
	for i := range cols {
		cols[i].isInternal = cols[i].ColName == catalog.FakePrimaryKeyColName && s.hidden[owner]
	}
	return cols, nil
}

// TRUNCATE (DELETE optimized to truncate) recreates the table and Reset moves the
// counters to the new ID after the old catalog rows are gone. The hidden fake
// primary key must stay internal: an explicit user id then publishes nothing.
func TestResetResolvesFakePKOwnershipFromReplacementTable(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
		defer cancel()

		store := &ownershipStore{IncrValueStore: NewMemStore(), hidden: map[uint64]bool{5: true}}
		s := NewIncrService("", store, Config{CountPerAllocate: 1}).(*service)
		defer s.Close()

		u64 := types.New(types.T_uint64, 0, 0)
		gen := func() *vector.Vector { return newTestVector[uint64](1, u64, nil, nil) }
		explicit := func(v uint64) *vector.Vector { return newTestVector[uint64](1, u64, []uint64{v}, []int{0}) }

		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Create(ctx, 5, []AutoColumn{
			{ColName: "id", ColIndex: 0, Step: 1},
			{ColName: catalog.FakePrimaryKeyColName, ColIndex: 1, Step: 1, isInternal: true},
		}, op))
		require.NoError(t, op.Commit(ctx))

		last, err := s.InsertValues(ctx, 5, 0, nil, []*vector.Vector{gen(), gen()}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1), last)

		// the truncate removed table 5's catalog rows and created table 6
		store.hidden = map[uint64]bool{6: true}
		op, err = tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Reset(ctx, 5, 6, true, op))
		require.NoError(t, op.Commit(ctx))

		fakeVec := gen()
		last, err = s.InsertValues(ctx, 6, 0, nil, []*vector.Vector{explicit(100), fakeVec}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(0), last, "the hidden fake PK must not surface after reset")
		require.NotEqual(t, uint64(0), vector.MustFixedColWithTypeCheck[uint64](fakeVec)[0])
	})
}

// With several user auto_increment columns the statement reports the first
// generated value, as on main: an explicit value in an earlier column defers to a
// later generated one.
func TestInsertValuesReportsFirstGeneratedUserColumn(t *testing.T) {
	runServiceTests(
		t,
		1,
		func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
			s := ss[0]
			op := ops[0]
			u64 := types.New(types.T_uint64, 0, 0)
			gen := func() *vector.Vector { return newTestVector[uint64](1, u64, nil, nil) }
			explicit := func(v uint64) *vector.Vector { return newTestVector[uint64](1, u64, []uint64{v}, []int{0}) }

			require.NoError(t, s.Create(ctx, 7, []AutoColumn{
				{ColName: "a", ColIndex: 0, Step: 1, Offset: 10},
				{ColName: "b", ColIndex: 1, Step: 1, Offset: 20},
			}, op))
			require.NoError(t, op.Commit(ctx))

			last, err := s.InsertValues(ctx, 7, 0, nil, []*vector.Vector{gen(), gen()}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(11), last, "both generated: the first column")

			last, err = s.InsertValues(ctx, 7, 0, nil, []*vector.Vector{explicit(500), gen()}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(22), last, "first explicit: the later generated column")
		})
}

func reviewInsertID[T int8 | int64](t *testing.T, ctx context.Context, s *service, op client.TxnOperator, epoch uint32, typ types.T) uint64 {
	t.Helper()
	id, err := insertOneAutoValue[T](ctx, s, op, epoch, typ)
	require.NoError(t, err)
	return id
}

// Keep the worker path free of testing.T.Fatal so concurrent inserts report
// their errors to the parent before it checks the pair of generated IDs.
func insertOneAutoValue[T int8 | int64](ctx context.Context, s *service, op client.TxnOperator, epoch uint32, typ types.T) (uint64, error) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(typ.ToType())
	defer v.Free(mp)
	if err := vector.AppendFixed[T](v, 0, true, mp); err != nil {
		return 0, err
	}
	id, err := s.InsertValues(ctx, 0, epoch, op, []*vector.Vector{v}, 1, 0)
	if err == nil {
		if got := vector.MustFixedColWithTypeCheck[T](v)[0]; uint64(got) != id {
			return 0, fmt.Errorf("stored auto value %d differs from insert ID %d", got, id)
		}
	}
	return id, err
}

func TestReviewAutoIncrementMetadata(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore()
		warm := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
		defer warm.Close()
		cold := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
		defer cold.Close()
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))
		require.Equal(t, uint64(1), reviewInsertID[int64](t, ctx, warm, nil, 0, types.T_int64))
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		require.NoError(t, cold.SetOffset(ctx, 0, def[0].ColName, 499, op))
		v, err := cold.CurrentValue(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName)
		require.NoError(t, err)
		require.Equal(t, uint64(500), v)
		require.NoError(t, op.Commit(ctx))
		for _, s := range []*service{cold, warm, cold} {
			v, err = s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 0, def[0].ColName)
			require.NoError(t, err)
			require.Equal(t, uint64(500), v)
		}
		require.Nil(t, cold.getTableCache(0))
		require.Equal(t, uint64(500), reviewInsertID[int64](t, ctx, cold, nil, 1, types.T_int64))
		v, err = cold.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 0, def[0].ColName)
		require.NoError(t, err)
		require.Equal(t, uint64(501), v)
	})
}

func TestReviewTinyIntRollback(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore()
		s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
		defer s.Close()
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))
		require.Equal(t, uint64(1), reviewInsertID[int8](t, ctx, s, nil, 0, types.T_int8))
		original := s.getTableCache(0)
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 49, op))
		require.NoError(t, op.Rollback(ctx))
		require.Same(t, original, s.getTableCache(0))
		require.Equal(t, uint64(2), reviewInsertID[int8](t, ctx, s, nil, 0, types.T_int8))
		op, err = tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		require.NoError(t, s.SetOffset(ctx, 0, def[0].ColName, 49, op))
		require.NoError(t, op.Commit(ctx))
		require.Nil(t, s.getTableCache(0))
		require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
	})
}

func TestReviewCreatorResetEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore()
		s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
		defer s.Close()
		def := newTestTableDef(1)
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		require.NoError(t, s.Create(ctx, 0, def, op))
		require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName, 499, op))
		_, err = s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 0, def[0].ColName)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
		require.Equal(t, uint64(500), reviewInsertID[int64](t, ctx, s, op, 1, types.T_int64))
		require.NoError(t, op.Commit(ctx))
		require.Equal(t, uint32(1), s.getTableCache(0).epoch())

		// A subsequent COPY can reclaim only the unissued suffix of the reset epoch.
		cols, err := store.GetColumns(ctx, 0, nil)
		require.NoError(t, err)
		require.Len(t, cols, 1)
		require.Greater(t, cols[0].Offset, uint64(500))
		require.Equal(t, cols[0].Offset, AlterCopyOffset(s, 0, 0, 0, cols[0].Offset))
		require.Equal(t, uint64(500), AlterCopyOffset(s, 0, 1, 0, cols[0].Offset))
		require.Equal(t, uint64(501), reviewInsertID[int64](t, ctx, s, nil, 1, types.T_int64))
	})
}

func TestResetAfterTransactionalAlter(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name         string
			insert, keep bool
			want         uint64
		}{
			{"delete after alter", false, true, 500},
			{"delete after private allocation", true, true, 501},
			{"explicit truncate", true, false, 1},
		} {
			t.Run(tt.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer s.Close()
				def := newTestTableDef(1)
				require.NoError(t, store.Create(ctx, 0, def, nil))
				require.Equal(t, uint64(1), reviewInsertID[int64](t, ctx, s, nil, 0, types.T_int64))
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName, 499, op))
				if tt.insert {
					require.Equal(t, uint64(500), reviewInsertID[int64](t, ctx, s, op, 1, types.T_int64))
				}
				require.NoError(t, s.Reset(ctx, 0, 1, tt.keep, op))
				if !tt.insert {
					cols, err := store.GetColumns(ctx, 0, op)
					require.NoError(t, err)
					require.Equal(t, uint64(499), cols[0].Offset)
				}
				require.NoError(t, op.Commit(ctx))
				mp := mpool.MustNewZero()
				v := vector.NewVec(types.T_int64.ToType())
				defer v.Free(mp)
				require.NoError(t, vector.AppendFixed[int64](v, 0, true, mp))
				id, err := s.InsertValues(ctx, 1, 0, nil, []*vector.Vector{v}, 1, 0)
				require.NoError(t, err)
				require.Equal(t, tt.want, id)
			})
		}
	})
}

// The memStore publishes its writes in a ClosedEvent callback. Pause the
// next callback, after publication but before the service's reset callback,
// to model the real unlock-to-close window without relying on scheduling.
type delayedResetStore struct {
	IncrValueStore
	published chan struct{}
	resume    chan struct{}
}

func (s *delayedResetStore) ForceSetOffset(ctx context.Context, id uint64, col string, offset uint64, op client.TxnOperator) error {
	if err := s.IncrValueStore.ForceSetOffset(ctx, id, col, offset, op); err != nil {
		return err
	}
	op.AppendEventCallback(client.ClosedEvent, client.NewTxnEventCallback(
		func(ctx context.Context, _ client.TxnOperator, event client.TxnEvent, _ any) error {
			if event.Committed() {
				close(s.published)
				select {
				case <-s.resume:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}))
	return nil
}

func TestResetClosePreservesSuccessorEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name           string
			epoch          uint32
			block, private bool
		}{
			{"published successor", 1, false, false},
			{"published newer", 2, false, false},
			{"private block cannot replace newer", 2, false, true},
			{"private block awaiting publication", 1, false, true},
			{"successor building", 1, true, false},
			{"stale builder", 0, true, false},
		} {
			t.Run(tt.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				blocker := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
				store := &delayedResetStore{IncrValueStore: blocker, published: make(chan struct{}), resume: make(chan struct{})}
				s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer s.Close()
				def := newTestTableDef(1)
				require.NoError(t, store.Create(ctx, 0, def, nil))
				require.Equal(t, uint64(1), reviewInsertID[int8](t, ctx, s, nil, 0, types.T_int8))
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName, 49, op))
				if tt.private {
					require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, op, 1, types.T_int8))
				}
				resume := sync.OnceFunc(func() { close(store.resume) })
				defer resume()
				committed := make(chan error, 1)
				go func() { committed <- op.Commit(ctx) }()
				select {
				case <-store.published:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

				if tt.private && tt.epoch == 1 {
					// The epoch is visible, but the callback still owns 51..10049.
					// A public builder must wait instead of reserving 10050.
					done := waitForEpochPublication(t, ctx, s, def[0].ColName)
					// SHOW TABLE STATUS must see the same suffix as the waiting
					// allocator, without reserving an additional block.
					meta := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
					type metadata struct {
						value uint64
						err   error
					}
					value := make(chan metadata, 1)
					go func() {
						v, err := s.CurrentValue(WithAutoIncrementEpoch(meta, 1, nil), 0, def[0].ColName)
						value <- metadata{v, err}
					}()
					select {
					case <-meta.observed:
					case v := <-value:
						t.Fatalf("metadata returned before publication: %+v", v)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					resume()
					require.NoError(t, <-committed)
					require.NoError(t, <-done)
					got := <-value
					require.NoError(t, got.err)
					require.Equal(t, uint64(51), got.value)
					require.Equal(t, uint64(51), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
					cols, err := store.GetColumns(ctx, 0, nil)
					require.NoError(t, err)
					require.Equal(t, uint64(10049), cols[0].Offset)
					return
				}

				first := uint64(50)
				if tt.epoch > 1 {
					// Model the newer committed catalog row as well as its caller.
					first = 70
					require.NoError(t, blocker.ForceSetOffset(WithAutoIncrementEpoch(ctx, tt.epoch, nil), 0, def[0].ColName, first-1, nil))
				}
				if tt.block {
					require.NoError(t, s.Reload(ctx, 0))
					started, release := blocker.blockNext()
					unblock := sync.OnceFunc(func() { close(release) })
					defer unblock()
					done := make(chan error, 1)
					go func() {
						cache, err := s.acquireTableCacheForEpoch(ctx, 0, tt.epoch, nil)
						if err == nil {
							cache.release()
						}
						done <- err
					}()
					select {
					case <-started:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					resume()
					require.NoError(t, <-committed)
					unblock()
					err = <-done
					if tt.epoch == 0 {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
					} else {
						require.NoError(t, err)
					}
					require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
					return
				}

				require.Equal(t, first, reviewInsertID[int8](t, ctx, s, nil, tt.epoch, types.T_int8))
				successor := s.getTableCache(0)
				resume()
				require.NoError(t, <-committed)
				require.Same(t, successor, s.getTableCache(0))
				require.Equal(t, first+1, reviewInsertID[int8](t, ctx, s, nil, tt.epoch, types.T_int8))
			})
		}
	})
}

func TestDeleteAfterPeerAlter(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name  string
			epoch uint32
			want  uint64
		}{
			{"same epoch", 0, 2},
			{"peer reset", 1, 500},
		} {
			t.Run(tt.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				a := NewIncrService("", store, Config{}).(*service)
				defer a.Close()
				b := NewIncrService("", store, Config{}).(*service)
				defer b.Close()
				def := newTestTableDef(1)
				require.NoError(t, store.Create(ctx, 0, def, nil))
				require.Equal(t, uint64(1), reviewInsertID[int64](t, ctx, a, nil, 0, types.T_int64))
				if tt.epoch != 0 {
					alter, err := tc.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer alter.Rollback(ctx)
					require.NoError(t, b.SetOffset(WithAutoIncrementEpoch(ctx, tt.epoch, alter), 0, def[0].ColName, 499, alter))
					require.NoError(t, alter.Commit(ctx))
				}
				// The old cache on A still holds 2, even after B commits.
				next, err := a.CurrentValue(ctx, 0, def[0].ColName)
				require.NoError(t, err)
				require.Equal(t, uint64(2), next)
				del, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer del.Rollback(ctx)
				require.NoError(t, a.Reset(WithAutoIncrementEpoch(ctx, tt.epoch, del), 0, 1, true, del))
				require.NoError(t, del.Commit(ctx))
				mp := mpool.MustNewZero()
				v := vector.NewVec(types.T_int64.ToType())
				defer v.Free(mp)
				require.NoError(t, vector.AppendFixed[int64](v, 0, true, mp))
				id, err := a.InsertValues(ctx, 1, 0, nil, []*vector.Vector{v}, 1, 0)
				require.NoError(t, err)
				require.Equal(t, tt.want, id)
			})
		}
	})
}

func TestReservationAcrossEpochChange(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name       string
			buildEpoch uint32
		}{
			{"old builder after peer ALTER", 0},
			{"successor during late rollback", 1},
		} {
			t.Run(tt.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := &blockingAllocateStore{IncrValueStore: NewMemStore()}
				a := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer a.Close()
				peer := NewIncrService("", store.IncrValueStore, Config{}).(*service)
				defer peer.Close()
				def := newTestTableDef(1)
				require.NoError(t, store.Create(ctx, 0, def, nil))
				alter, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer alter.Rollback(ctx)
				old, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer old.Rollback(ctx)
				if tt.buildEpoch == 1 {
					require.Equal(t, uint64(1), reviewInsertID[int8](t, ctx, a, old, 0, types.T_int8))
				}
				require.NoError(t, peer.SetOffset(WithAutoIncrementEpoch(ctx, 1, alter), 0, def[0].ColName, 49, alter))
				if tt.buildEpoch == 1 {
					require.NoError(t, alter.Commit(ctx))
				}

				// Pause after the service check, at the store's Allocate entry.
				started, release := store.blockNext()
				defer release()
				done := make(chan error, 1)
				go func() {
					cache, err := a.acquireTableCacheForEpoch(ctx, 0, tt.buildEpoch, nil)
					if err == nil {
						cache.release()
					}
					done <- err
				}()
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if tt.buildEpoch == 0 {
					require.NoError(t, alter.Commit(ctx))
				} else {
					original := a.getTableCache(0)
					require.NoError(t, old.Rollback(ctx))
					require.Same(t, original, a.getTableCache(0), "public range survives DML rollback")
				}
				release()
				err = <-done
				cols, readErr := store.GetColumns(ctx, 0, nil)
				require.NoError(t, readErr)
				if tt.buildEpoch == 0 {
					require.Equal(t, uint64(49), cols[0].Offset, "stale allocation consumed the reset range")
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				} else {
					require.NoError(t, err)
					require.Equal(t, uint64(10049), cols[0].Offset)
				}
				require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, a, nil, 1, types.T_int8))
				require.Equal(t, uint64(51), reviewInsertID[int8](t, ctx, a, nil, 1, types.T_int8))
			})
		}
	})
}

// Both inserts see the newly committed epoch before a public cache exists.
// Hold the first reservation until the second insert has reached its wait.
func TestColdEpochSharesTinyIntReservation(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := &blockingAllocateStore{IncrValueStore: NewMemStore()}
		s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
		defer s.Close()
		def := newTestTableDef(1)
		require.NoError(t, store.Create(ctx, 0, def, nil))
		alter, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer alter.Rollback(ctx)
		require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, alter), 0, def[0].ColName, 49, alter))
		require.NoError(t, alter.Commit(ctx))

		type result struct {
			id  uint64
			err error
		}
		results := make(chan result, 2)
		var wg sync.WaitGroup
		defer wg.Wait()
		started, release := store.blockNext()
		defer release()
		insert := func(ctx context.Context) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				id, err := insertOneAutoValue[int8](ctx, s, nil, 1, types.T_int8)
				results <- result{id, err}
			}()
		}
		insert(ctx)
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		waiter := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
		insert(waiter)
		select {
		case <-waiter.observed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		release()
		a, b := <-results, <-results
		require.NoError(t, a.err)
		require.NoError(t, b.err)
		require.ElementsMatch(t, []uint64{50, 51}, []uint64{a.id, b.id})
		cols, err := store.GetColumns(ctx, 0, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(10049), cols[0].Offset, "only one block may be reserved")
	})
}

func TestTinyIntReservationAtTransactionClose(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name              string
			private, rollback bool
			want              uint64
		}{
			{"public DML rollback", false, true, 51},
			{"private ALTER and INSERT commit", true, false, 51},
			{"private ALTER and INSERT rollback", true, true, 2},
		} {
			t.Run(tt.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer s.Close()
				def := newTestTableDef(1)
				require.NoError(t, store.Create(ctx, 0, def, nil))
				require.Equal(t, uint64(1), reviewInsertID[int8](t, ctx, s, nil, 0, types.T_int8))
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName, 49, op))
				if !tt.private {
					require.NoError(t, op.Commit(ctx))
					op, err = tc.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer op.Rollback(ctx)
				}
				require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, op, 1, types.T_int8))
				if tt.rollback {
					require.NoError(t, op.Rollback(ctx))
				} else {
					require.NoError(t, op.Commit(ctx))
				}
				epoch := uint32(1)
				if tt.private && tt.rollback {
					epoch = 0
				}
				next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, epoch, nil), 0, def[0].ColName)
				require.NoError(t, err)
				require.Equal(t, tt.want, next)
				require.Equal(t, tt.want, reviewInsertID[int8](t, ctx, s, nil, epoch, types.T_int8))
				public := s.getTableCache(0).(*tableCache)
				require.Nil(t, public.getTxn())
				require.Equal(t, epoch, public.epoch())
				require.Equal(t, epoch, public.getColumnCache(def[0].ColName).col.epoch)
			})
		}
	})
}

func TestColdEpochWaiterLifecycle(t *testing.T) {
	for _, test := range []struct {
		scenario, phase string
	}{
		{scenario: "waiter canceled"},
		{scenario: "leader canceled"},
		{scenario: "leader canceled", phase: "allocation"},
		{scenario: "leader canceled", phase: "resume"},
		{scenario: "store error"},
		{scenario: "reload"},
		{scenario: "service close"},
		{scenario: "service close", phase: "allocation"},
		{scenario: "service close", phase: "resume"},
	} {
		name := test.scenario
		if test.phase != "" {
			name += "/" + test.phase
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
			defer cancel()
			base := &failingGetColumnsStore{IncrValueStore: NewMemStore()}
			columns := &blockingGetColumnsStore{IncrValueStore: base}
			failure := &failHiddenKeyStore{IncrValueStore: columns}
			store := &blockingAllocateStore{IncrValueStore: failure}
			s := NewIncrService("", store, Config{}).(*service)
			defer s.Close()
			def := newTestTableDef(1)
			if test.phase == "resume" {
				def = append(def, AutoColumn{ColName: catalog.FakePrimaryKeyColName, ColIndex: 1, Step: 1, isInternal: true})
			}
			require.NoError(t, store.Create(ctx, 0, def, nil))
			if test.phase == "resume" {
				// Leave the first grant installed so the next build resumes at the hidden key.
				failed := errors.New("hidden key allocation failed")
				failure.failure = failed
				_, err := s.GetLastAllocateTS(ctx, 0, 1, nil, def[0].ColName)
				require.ErrorIs(t, err, failed)
				partial := s.getTableCache(0).(*tableCache)
				require.Equal(t, 1, partial.reserved)
			}
			var started <-chan struct{}
			var release func()
			if test.phase == "" {
				var gate chan<- struct{}
				started, gate = columns.blockNext()
				release = sync.OnceFunc(func() { close(gate) })
			} else {
				started, release = store.blockNext()
			}
			defer release()
			acquire := func(ctx context.Context) <-chan error {
				done := make(chan error, 1)
				go func() {
					c, err := s.acquireTableCacheForEpoch(ctx, 0, 1, nil)
					if err == nil {
						c.release()
					}
					done <- err
				}()
				return done
			}
			leaderCtx, stopLeader := context.WithCancel(ctx)
			defer stopLeader()
			leader := acquire(leaderCtx)
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			waitCtx, stopWaiter := context.WithCancel(ctx)
			defer stopWaiter()
			waiting := &observedDoneContext{Context: waitCtx, observed: make(chan struct{})}
			waiter := acquire(waiting)
			select {
			case <-waiting.observed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			switch test.scenario {
			case "waiter canceled":
				stopWaiter()
				require.ErrorIs(t, <-waiter, context.Canceled)
				release()
				require.NoError(t, <-leader)
			case "leader canceled":
				stopLeader()
				require.ErrorIs(t, <-leader, context.Canceled)
				release()
				require.NoError(t, <-waiter)
			case "store error":
				failed := errors.New("failed to load columns")
				base.failWith(failed)
				release()
				require.ErrorIs(t, <-leader, failed)
				require.ErrorIs(t, <-waiter, failed)
				base.failWith(nil)
			case "reload":
				require.NoError(t, s.Reload(ctx, 0))
				// The new generation must progress before the old one exits.
				require.NoError(t, <-acquire(ctx))
				release()
				require.True(t, moerr.IsMoErrCode(<-leader, moerr.ErrTxnNeedRetryWithDefChanged))
				require.True(t, moerr.IsMoErrCode(<-waiter, moerr.ErrTxnNeedRetryWithDefChanged))
			case "service close":
				closed := make(chan struct{})
				go func() {
					s.Close()
					close(closed)
				}()
				defer func() {
					release()
					<-closed
				}()
				closeCtx, cancelClose := context.WithTimeout(ctx, 2*time.Second)
				defer cancelClose()
				select {
				case <-closed:
				case <-closeCtx.Done():
					t.Fatalf("Close did not interrupt the blocked build: %v", closeCtx.Err())
				}
				for _, caller := range []<-chan error{leader, waiter} {
					err := <-caller
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				}
			}
			if test.scenario != "service close" {
				if test.phase == "resume" {
					next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 0, def[0].ColName)
					require.NoError(t, err)
					require.Equal(t, uint64(1), next)
				} else {
					require.Equal(t, uint64(1), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
				}
			}
			s.mu.Lock()
			active := len(s.mu.coldBuilds)
			s.mu.Unlock()
			require.Zero(t, active)
		})
	}
}

func TestPrivateReservationReleasesWaiters(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, action := range []string{"rollback", "discard", "replace", "close"} {
			t.Run(action, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer s.Close()
				def := newTestTableDef(1)
				require.NoError(t, store.Create(ctx, 0, def, nil))
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName, 49, op))
				require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, op, 1, types.T_int8))

				// Simulate a reader joining a publication that will be withdrawn.
				done := waitForEpochPublication(t, ctx, s, def[0].ColName)
				switch action {
				case "rollback":
					require.NoError(t, op.Rollback(ctx))
				case "discard":
					require.NoError(t, s.DiscardOffsetReset(ctx, 0, op))
				case "replace":
					require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 2, op), 0, def[0].ColName, 69, op))
					require.Equal(t, uint64(70), reviewInsertID[int8](t, ctx, s, op, 2, types.T_int8))
					require.NoError(t, op.Commit(ctx))
					require.Equal(t, uint64(71), reviewInsertID[int8](t, ctx, s, nil, 2, types.T_int8))
				case "close":
					s.Close()
				}
				err = <-done
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				s.mu.Lock()
				active, generations := len(s.mu.coldBuilds), len(s.mu.generationBuilds)
				s.mu.Unlock()
				require.Zero(t, active)
				require.Zero(t, generations)
			})
		}
	})
}

func waitForEpochPublication(t *testing.T, ctx context.Context, s *service, col string) <-chan error {
	t.Helper()
	waiting := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := s.GetLastAllocateTS(waiting, 0, 1, nil, col)
		done <- err
	}()
	select {
	case <-waiting.observed:
	case err := <-done:
		t.Fatalf("reader returned before publication: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return done
}

// The store transaction has committed, but its reply has not reached the
// allocator yet. Canceling the requesting statement cannot undo the grant.
type delayedReservationStore struct {
	IncrValueStore
	once             sync.Once
	reserved, resume chan struct{}
}

func (s *delayedReservationStore) Allocate(ctx context.Context, tableID uint64, col string, count int, op client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	from, to, ts, err := s.IncrValueStore.Allocate(ctx, tableID, col, count, op)
	if op == nil && err == nil {
		s.once.Do(func() {
			close(s.reserved)
			<-s.resume
		})
	}
	return from, to, ts, err
}

func TestColdReservationSurvivesLeaderCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
	defer cancel()
	store := &delayedReservationStore{IncrValueStore: NewMemStore(), reserved: make(chan struct{}), resume: make(chan struct{})}
	s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
	defer s.Close()
	release := sync.OnceFunc(func() { close(store.resume) })
	defer release()
	def := newTestTableDef(1)
	require.NoError(t, store.Create(ctx, 0, def, nil))
	require.NoError(t, store.ForceSetOffset(WithAutoIncrementEpoch(ctx, 1, nil), 0, def[0].ColName, 49, nil))
	first, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := s.GetLastAllocateTS(first, 0, 1, nil, def[0].ColName)
		done <- err
	}()
	select {
	case <-store.reserved:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waiter := waitForEpochPublication(t, ctx, s, def[0].ColName)
	stop()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	release()
	require.NoError(t, <-waiter)
	require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
	require.Equal(t, uint64(51), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
}

type manualIDSQLStore struct {
	IncrValueStore
	sql *sqlStore
}

func (s *manualIDSQLStore) UpdateMinValue(ctx context.Context, tableID uint64, column string, value uint64, op client.TxnOperator) error {
	return s.sql.UpdateMinValue(ctx, tableID, column, value, op)
}

func TestUpdateMinValueRejectsStaleEpoch(t *testing.T) {
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
	defer cancel()
	ctrl := gomock.NewController(t)
	exec := mock_executor.NewMockSQLExecutor(ctrl)
	sqlTxn := mock_executor.NewMockTxnExecutor(ctrl)
	store := &manualIDSQLStore{IncrValueStore: NewMemStore(), sql: &sqlStore{exec: exec}}
	cfg := Config{CountPerAllocate: 10, LowCapacity: 1}
	a := NewIncrService("", store, cfg).(*service)
	defer a.Close()
	b := NewIncrService("", store, cfg)
	defer b.Close()
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	cols := newTestTableDef(1)
	require.NoError(t, store.Create(ctx, 0, cols, nil))
	require.EqualValues(t, 1, reviewInsertID[int64](t, ctx, a, nil, 0, types.T_int64))
	require.EqualValues(t, 0, a.getTableCache(0).epoch())

	exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(callCtx context.Context, fn func(executor.TxnExecutor) error, _ executor.Options) error {
			close(entered)
			select {
			case <-resume:
				return fn(sqlTxn)
			case <-callCtx.Done():
				return callCtx.Err()
			}
		})
	mp := mpool.MustNewZero()
	readEpoch := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mp)
	readEpoch.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendBytesRows(readEpoch, 0, [][]byte{api.MustMarshalTblExtra(&api.SchemaExtra{AutoIncrEpoch: 1})}))
	gomock.InOrder(
		sqlTxn.EXPECT().Exec("select offset from mo_increment_columns where table_id = 0 and col_name = 'auto_0' for update", gomock.Any()).
			Return(executor.Result{}, nil),
		sqlTxn.EXPECT().Exec("select extra_info from mo_tables where rel_id = 0", gomock.Any()).
			Return(readEpoch.GetResult(), nil),
	)

	input, err := vector.NewConstFixed(types.T_int64.ToType(), int64(1000), 1, mp)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		defer input.Free(mp)
		// InsertValues mutates the input vector, so this goroutine owns it
		// until the result has been received.
		_, err := a.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("stale CN did not enter manual allocation: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, b.SetOffset(WithAutoIncrementEpoch(ctx, 1, nil), 0, cols[0].ColName, 5, nil))
	release()
	select {
	case err := <-done:
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stored, err := store.GetColumns(ctx, 0, nil)
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.EqualValues(t, 1, stored[0].epoch)
	require.EqualValues(t, 5, stored[0].Offset)
}

type failHiddenKeyStore struct {
	IncrValueStore
	failure error
}

func (s *failHiddenKeyStore) Allocate(ctx context.Context, id uint64, col string, count int, op client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	if col == catalog.FakePrimaryKeyColName && s.failure != nil {
		err := s.failure
		s.failure = nil
		return 0, 0, timestamp.Timestamp{}, err
	}
	return s.IncrValueStore.Allocate(ctx, id, col, count, op)
}

func TestColdReservationSurvivesHiddenKeyFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
	defer cancel()
	failure := errors.New("hidden key allocation failed")
	store := &failHiddenKeyStore{IncrValueStore: NewMemStore(), failure: failure}
	s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
	defer s.Close()
	require.NoError(t, store.Create(ctx, 0, []AutoColumn{
		{ColName: "id", ColIndex: 0, Step: 1, Offset: 49},
		{ColName: catalog.FakePrimaryKeyColName, ColIndex: 1, Step: 1, isInternal: true},
	}, nil))

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	id := vector.NewVec(types.T_int8.ToType())
	defer id.Free(mp)
	hidden := vector.NewVec(types.T_uint64.ToType())
	defer hidden.Free(mp)
	require.NoError(t, vector.AppendFixed[int8](id, 0, true, mp))
	require.NoError(t, vector.AppendFixed[uint64](hidden, 0, true, mp))
	insert := func() (uint64, error) {
		return s.InsertValues(ctx, 0, 1, nil, []*vector.Vector{id, hidden}, 1, 0)
	}
	_, err := insert()
	require.ErrorIs(t, err, failure)
	require.True(t, id.IsNull(0), "a partial reservation must not consume a row")
	cols, err := store.GetColumns(ctx, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(10049), cols[0].Offset)
	require.Zero(t, cols[1].Offset)
	next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 0, "id")
	require.NoError(t, err)

	last, err := insert()
	require.NoError(t, err)
	require.Equal(t, uint64(50), next)
	require.Equal(t, uint64(50), last)
	require.Equal(t, int8(50), vector.MustFixedColWithTypeCheck[int8](id)[0])
	require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](hidden)[0])
	cols, err = store.GetColumns(ctx, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(10049), cols[0].Offset)
	require.Equal(t, uint64(10000), cols[1].Offset)
}

func TestCurrentValueMissInterruptedByClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		_, hasDeadline := ctx.Deadline()
		require.False(t, hasDeadline)
		store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
		s := NewIncrService("", store, Config{}).(*service)
		defer s.Close()
		started, release := store.blockNext()
		done := make(chan error, 1)
		go func() {
			_, err := s.CurrentValue(ctx, 0, "id")
			done <- err
		}()
		<-started

		closed := make(chan struct{})
		go func() {
			s.Close()
			close(closed)
		}()
		defer func() {
			close(release)
			<-closed
		}()
		// Let the stopper's polling timers run on the fake clock.
		select {
		case <-closed:
		case <-time.After(time.Second):
			t.Fatal("Close did not interrupt the blocked CurrentValue read")
		}
		err := <-done
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	})
}

func TestCurrentValueRechecksColdReservation(t *testing.T) {
	for _, scenario := range []string{"installed", "pending", "newer epoch", "reload"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
				reservation := &delayedReservationStore{IncrValueStore: store, reserved: make(chan struct{}), resume: make(chan struct{})}
				s := NewIncrService("", reservation, Config{CountPerAllocate: 10000}).(*service)
				defer s.Close()
				resume := sync.OnceFunc(func() { close(reservation.resume) })
				defer resume()
				require.NoError(t, store.Create(ctx, 0, []AutoColumn{{ColName: "id", Step: 1, Offset: 49}}, nil))
				started, gate := store.blockNext()
				release := sync.OnceFunc(func() { close(gate) })
				defer release()
				type result struct {
					value uint64
					err   error
				}
				done := make(chan result, 1)
				go func() {
					next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 0, "id")
					done <- result{next, err}
				}()
				<-started
				want := uint64(51)
				switch scenario {
				case "installed":
					resume()
					require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
				case "pending":
					// Storage has advanced, but publication is still in progress.
					reserved := make(chan error, 1)
					go func() {
						_, err := s.GetLastAllocateTS(ctx, 0, 1, nil, "id")
						reserved <- err
					}()
					<-reservation.reserved
					release()
					synctest.Wait()
					require.Empty(t, done, "SHOW must join the in-flight reservation")
					resume()
					require.NoError(t, <-reserved)
					want = 50
				case "newer epoch":
					resume()
					require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, nil, 2, types.T_int8))
				case "reload":
					require.NoError(t, s.Reload(ctx, 0))
				}
				release()
				got := <-done
				if scenario == "newer epoch" || scenario == "reload" {
					require.True(t, moerr.IsMoErrCode(got.err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", got.err)
					return
				}
				require.NoError(t, got.err)
				require.Equal(t, want, got.value)
				require.Equal(t, want, reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
			})
		})
	}
}
