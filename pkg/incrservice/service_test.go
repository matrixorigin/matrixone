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
func (c *countingIncrTableCache) insertAutoValues(context.Context, uint64, []*vector.Vector, int, int64) (GeneratedIDs, error) {
	return GeneratedIDs{}, nil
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

func (a *countingAllocator) allocateBatch(context.Context, uint64, string, func(uint64, uint64) (uint64, error), client.TxnOperator) (timestamp.Timestamp, error) {
	return timestamp.Timestamp{}, nil
}

func (a *countingAllocator) retainTable(uint64)    {}
func (a *countingAllocator) releaseTable(uint64)   {}
func (a *countingAllocator) tableBusy(uint64) bool { return false }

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

			s2 := ss[0]
			_, err := s2.getCommittedTableCache(ctx, 0)
			require.NoError(t, err)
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
			_, err := s2.getCommittedTableCache(ctx, 0)
			require.NoError(t, err)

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
			tc, err := s2.getCommittedTableCache(
				ctx,
				0,
			)
			require.NoError(t, err)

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
			require.Equal(t, uint64(math.MaxUint64), last.Last)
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
	allocator := newValueAllocator("", store)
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
		require.Equal(t, GeneratedIDs{First: 1, Last: 1}, last)

		require.NoError(t, cn2.SetOffset(ctx, 0, def[0].ColName, 100, nil))
		require.NoError(t, cn1.Reload(ctx, 0))

		input = newTestVector[uint64](1, vecType, nil, nil)
		last, err = cn1.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(101), last.Last)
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
		require.Greater(t, committedOffset, lastBeforeAlter.Last)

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
		require.Greater(t, lastAfterRollback.Last, committedOffset)
		require.Greater(t, lastAfterRollback.Last, lastBeforeAlter.Last)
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
		require.Equal(t, uint64(1000), last.Last)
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
		require.Equal(t, uint64(1000), last.Last)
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
		require.Equal(t, uint64(1000), last.Last)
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
		require.Equal(t, uint64(1000), last.Last)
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
		require.Less(t, otherLast.Last, uint64(1000))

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
		require.Equal(t, uint64(1000), ownerLast.Last)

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
		require.Equal(t, uint64(101), last.Last)

		require.NoError(t, store.ForceSetOffset(ctx, 0, def[0].ColName, 1000, nil))
		input = newTestVector[uint64](1, vecType, nil, nil)
		last, err = s.InsertValues(ctx, 0, 8, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1001), last.Last)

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
		require.Equal(t, uint64(101), last1.Last)
		require.Equal(t, uint64(201), last2.Last)
		require.LessOrEqual(t, last1.Last, effectiveOffset)
		require.LessOrEqual(t, last2.Last, effectiveOffset)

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
		require.Equal(t, uint64(202), staleGenerated.Last)
		require.LessOrEqual(t, staleGenerated.Last, effectiveOffset)

		// A retry planned at epoch 8 replaces CN2's stale cache from durable metadata.
		input2 = newTestVector[uint64](1, vecType, nil, nil)
		retryGenerated, err := cn2.InsertValues(ctx, 0, newEpoch, nil, []*vector.Vector{input2}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), retryGenerated.Last)
		require.Greater(t, retryGenerated.Last, effectiveOffset)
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
		require.Equal(t, last.Last+1, next.Last)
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
		require.Equal(t, uint32(8), s.getTableCache(0).epoch())
		require.NoError(t, alterTxn.Rollback(ctx))

		input = newTestVector[uint64](1, vecType, nil, nil)
		_, err = s.InsertValues(ctx, 0, 7, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint32(7), s.getTableCache(0).epoch())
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
		require.Equal(t, GeneratedIDs{First: 1, Last: 1}, last)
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
		require.Equal(t, uint64(100), last.Last)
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
		require.Equal(t, uint64(100), last.Last)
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
	allocator := newValueAllocator("", store).(*allocator)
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
	allocating := col.allocating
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
			require.Equal(t, GeneratedIDs{}, last, "hidden fake PK must not surface as LAST_INSERT_ID")
			require.NotEqual(t, uint64(0), vector.MustFixedColWithTypeCheck[uint64](v)[0], "fake PK column still populated")

			// user-visible auto column: returned
			v = gen()
			last, err = s.InsertValues(ctx, 2, 0, nil, []*vector.Vector{v}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, GeneratedIDs{First: 1, Last: 1}, last)

			// a user column named like the fake PK but visible (isInternal=false): returned (P2-1)
			v = gen()
			last, err = s.InsertValues(ctx, 3, 0, nil, []*vector.Vector{v}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, GeneratedIDs{First: 1, Last: 1}, last, "a visible column named __mo_fake_pk_col must still surface")

			// mixed: user auto column given an explicit value, only the hidden fake PK
			// generates -> LAST_INSERT_ID stays unchanged (P2-2)
			idVec := explicit(100)
			fakeVec := gen()
			last, err = s.InsertValues(ctx, 4, 0, nil, []*vector.Vector{idVec, fakeVec}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, GeneratedIDs{}, last, "when only the hidden fake PK generates, nothing surfaces")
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
		require.Equal(t, GeneratedIDs{First: 1, Last: 1}, last)

		// the truncate removed table 5's catalog rows and created table 6
		store.hidden = map[uint64]bool{6: true}
		op, err = tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Reset(ctx, 5, 6, true, op))
		require.NoError(t, op.Commit(ctx))

		fakeVec := gen()
		last, err = s.InsertValues(ctx, 6, 0, nil, []*vector.Vector{explicit(100), fakeVec}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, GeneratedIDs{}, last, "the hidden fake PK must not surface after reset")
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
			require.Equal(t, GeneratedIDs{First: 11, Last: 11}, last, "both generated: the first column")

			last, err = s.InsertValues(ctx, 7, 0, nil, []*vector.Vector{explicit(500), gen()}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, GeneratedIDs{First: 22, Last: 22}, last, "first explicit: the later generated column")
		})
}

func TestPeekCurrentValueDoesNotAllocateOnColdService(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		const tableID uint64 = 73
		// An INPLACE rename changes the SQL name, not the allocator key or ordinal.
		def := []AutoColumn{{ColName: "MiXeD", ColIndex: 2, catalogName: "renamed", Step: 1, Offset: 50}}
		require.NoError(t, ss[0].Create(ctx, tableID, def, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		defer func() { _ = ops[1].Rollback(ctx) }()

		store := ss[1].store
		before, err := store.GetColumns(ctx, tableID, nil)
		require.NoError(t, err)
		require.Len(t, before, 1)
		offset := before[0].Offset

		// The creating CN still has the first reserved ID. The cold CN must
		// instead read the next unreserved ID without advancing the store.
		local, err := ss[0].PeekCurrentValue(ctx, tableID, 0, nil, 2)
		require.NoError(t, err)
		require.Equal(t, uint64(51), local)
		for range 2 {
			got, err := ss[1].PeekCurrentValue(ctx, tableID, 7, nil, 2)
			require.NoError(t, err)
			require.Equal(t, offset+1, got)
		}
		got, err := ss[1].PeekCurrentValue(ctx, tableID, 7, nil, 0)
		require.NoError(t, err)
		require.Zero(t, got)
		ss[1].mu.Lock()
		n := len(ss[1].mu.tables)
		ss[1].mu.Unlock()
		require.Zero(t, n)
		after, err := store.GetColumns(ctx, tableID, nil)
		require.NoError(t, err)
		require.Equal(t, offset, after[0].Offset)
	})
}

func TestPeekCurrentValueDoesNotLoadPrivateReset(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		const tableID uint64 = 74
		s := ss[0]
		require.NoError(t, s.Create(ctx, tableID, newTestTableDef(1), ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		defer func() { _ = ops[1].Rollback(ctx) }()
		require.NoError(t, s.SetOffset(ctx, tableID, "auto_0", 50, ops[1]))

		key := privateResetKey{txnID: string(ops[1].Txn().ID), tableID: tableID}
		s.mu.Lock()
		private := s.mu.private[key]
		s.mu.Unlock()
		lazy, ok := private.(*lazyPrivateTableCache)
		require.True(t, ok)

		got, err := s.PeekCurrentValue(ctx, tableID, 7, ops[1], 0)
		require.NoError(t, err)
		require.Equal(t, uint64(51), got)
		lazy.mu.Lock()
		allocated := lazy.mu.cache != nil || lazy.mu.build != nil
		lazy.mu.Unlock()
		require.False(t, allocated)
		cols, err := s.store.GetColumns(ctx, tableID, ops[1])
		require.NoError(t, err)
		require.Len(t, cols, 1)
		require.Equal(t, uint64(50), cols[0].Offset)
	})
}

func TestServiceCurrentValue(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	mem := NewMemStore()
	require.NoError(t, mem.Create(ctx, 1, []AutoColumn{
		{TableID: 1, ColName: "id", Step: 1, Offset: 100},
	}, nil))
	s := NewIncrService("", mem, Config{CountPerAllocate: 10, LowCapacity: 1})
	defer s.Close()

	check := func(want uint64) {
		t.Helper()
		byName, err := s.CurrentValue(ctx, 1, "id")
		require.NoError(t, err)
		require.Equal(t, want, byName)
		byIndex, err := s.CurrentValueByIndex(ctx, 1, 0)
		require.NoError(t, err)
		require.Equal(t, want, byIndex)
	}
	check(101)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	input := vector.NewVec(types.T_int32.ToType())
	defer input.Free(mp)
	require.NoError(t, vector.AppendFixed(input, int32(0), true, mp))
	ids, err := s.InsertValues(ctx, 1, 0, nil, []*vector.Vector{input}, 1, 0)
	require.NoError(t, err)
	require.EqualValues(t, 101, ids.Last)
	check(102)
	cols, err := mem.GetColumns(ctx, 1, nil)
	require.NoError(t, err)
	require.EqualValues(t, 110, cols[0].Offset)
}

func TestServiceConcurrentColdCurrentValue(t *testing.T) {
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
	defer cancel()
	mem := NewMemStore()
	store := &blockingAllocateStore{IncrValueStore: mem}
	s := NewIncrService("", store, Config{CountPerAllocate: 10, LowCapacity: 1}).(*service)
	defer s.Close()
	const offset = uint64(math.MaxInt32 - 12)
	require.NoError(t, mem.Create(ctx, 2, []AutoColumn{
		{TableID: 2, ColName: "id", Offset: offset, Step: 1},
	}, nil))

	type result struct {
		value uint64
		err   error
	}
	started, release := store.blockNext()
	defer release()
	leader := make(chan result, 1)
	go func() {
		v, err := s.CurrentValueByIndex(ctx, 2, 0)
		leader <- result{v, err}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	followerCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
	follower := make(chan result, 1)
	go func() {
		v, err := s.CurrentValue(followerCtx, 2, "id")
		follower <- result{v, err}
	}()
	select {
	case <-followerCtx.observed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	epochCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
	epochResult := make(chan error, 1)
	go func() {
		_, err := s.GetLastAllocateTS(epochCtx, 2, 0, nil, "id")
		epochResult <- err
	}()
	select {
	case <-epochCtx.observed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancelCtx, cancelFollower := context.WithCancel(ctx)
	defer cancelFollower()
	waitCtx := &observedDoneContext{Context: cancelCtx, observed: make(chan struct{})}
	canceled := make(chan error, 1)
	go func() {
		_, err := s.CurrentValueByIndex(waitCtx, 2, 0)
		canceled <- err
	}()
	select {
	case <-waitCtx.observed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancelFollower()
	select {
	case err := <-canceled:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("canceled follower did not return while allocation was blocked")
	}
	select {
	case got := <-leader:
		t.Fatalf("leader returned before allocation release: %+v", got)
	default:
	}

	release()
	for _, ch := range []chan result{leader, follower} {
		select {
		case got := <-ch:
			require.NoError(t, got.err)
			require.Equal(t, offset+1, got.value)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case err := <-epochResult:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cols, err := mem.GetColumns(ctx, 2, nil)
	require.NoError(t, err)
	require.EqualValues(t, math.MaxInt32-2, cols[0].Offset)

	require.NoError(t, s.Reload(ctx, 2))
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(types.T_int32.ToType())
	defer vec.Free(mp)
	require.NoError(t, vector.AppendFixed(vec, int32(0), true, mp))
	ids, err := s.InsertValues(ctx, 2, 0, nil, []*vector.Vector{vec}, 1, 0)
	require.NoError(t, err)
	require.EqualValues(t, math.MaxInt32-1, ids.Last)
	require.EqualValues(t, math.MaxInt32-1, vector.MustFixedColWithTypeCheck[int32](vec)[0])
}

func TestServiceEpochlessColdReaderSupersededByInsert(t *testing.T) {
	for _, mode := range []string{
		"by-index", "by-name", "winner-error", "winner-canceled", "reader-canceled",
		"reload", "delete", "close", "explicit-zero", "stale-epoch",
	} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
			defer cancel()
			mem := NewMemStore()
			failing := &failingGetColumnsStore{IncrValueStore: mem}
			store := &blockingGetColumnsStore{IncrValueStore: failing}
			s := NewIncrService("", store, Config{CountPerAllocate: 10, LowCapacity: 1}).(*service)
			defer s.Close()
			require.NoError(t, mem.Create(ctx, 1, []AutoColumn{
				{TableID: 1, ColName: "id", ColIndex: 0, Step: 1, Offset: 100},
			}, nil))
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			input := vector.NewVec(types.T_int32.ToType())
			defer input.Free(mp)
			require.NoError(t, vector.AppendFixed(input, int32(0), true, mp))

			var workers sync.WaitGroup
			defer func() { cancel(); workers.Wait() }()
			await := func(ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			checkOffset := func(want uint64) {
				t.Helper()
				cols, err := mem.GetColumns(ctx, 1, nil)
				require.NoError(t, err)
				require.Len(t, cols, 1)
				require.Equal(t, want, cols[0].Offset)
			}

			readerCtx, cancelReader := context.WithCancel(ctx)
			defer cancelReader()
			started, release := store.blockNext()
			type result struct {
				value uint64
				err   error
			}
			reader := make(chan result, 1)
			workers.Go(func() {
				var r result
				switch mode {
				case "by-name":
					r.value, r.err = s.CurrentValue(readerCtx, 1, "id")
				case "explicit-zero":
					_, r.err = s.GetLastAllocateTS(readerCtx, 1, 0, nil, "id")
				case "stale-epoch":
					_, r.err = s.GetLastAllocateTS(readerCtx, 1, 7, nil, "id")
				default:
					r.value, r.err = s.CurrentValueByIndex(readerCtx, 1, 0)
				}
				reader <- r
			})
			await(started)
			checkOffset(100)

			epoch := uint32(1)
			if mode == "stale-epoch" {
				epoch = 8
			}
			insert := func(insertCtx context.Context) (GeneratedIDs, error) {
				return s.InsertValues(insertCtx, 1, epoch, nil, []*vector.Vector{input}, 1, 0)
			}
			var closeDone chan struct{}
			switch mode {
			case "winner-error":
				buildErr := errors.New("winning GetColumns failed")
				failing.failWith(buildErr)
				_, err := insert(ctx)
				require.ErrorIs(t, err, buildErr)
				failing.failWith(nil)
				checkOffset(100)
			case "winner-canceled":
				winnerCtx, cancelWinner := context.WithCancel(ctx)
				defer cancelWinner()
				winnerStarted, _ := store.blockNext()
				winner := make(chan error, 1)
				workers.Go(func() {
					_, err := insert(winnerCtx)
					winner <- err
				})
				await(winnerStarted)
				checkOffset(100)
				close(release)
				// The reader must relinquish its build before the winner exits.
				require.Eventually(t, func() bool {
					s.mu.Lock()
					defer s.mu.Unlock()
					return s.mu.generationBuilds[1] == 1
				}, 5*time.Second, time.Millisecond)
				cancelWinner()
				select {
				case err := <-winner:
					require.ErrorIs(t, err, context.Canceled)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			default:
				ids, err := insert(ctx)
				require.NoError(t, err)
				require.EqualValues(t, 101, ids.Last)
				checkOffset(110)
				switch mode {
				case "reader-canceled":
					cancelReader()
				case "reload":
					require.NoError(t, s.Reload(ctx, 1))
				case "delete":
					s.stopper.Stop()
					client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
						op, err := tc.New(ctx, timestamp.Timestamp{})
						require.NoError(t, err)
						require.NoError(t, s.Delete(ctx, 1, op))
						require.NoError(t, op.Commit(ctx))
					})
					s.destroyTablesOnce(ctx)
					checkOffset(110) // Physical deletion must wait for the displaced reader.
				case "close":
					closeDone = make(chan struct{})
					workers.Go(func() { s.Close(); close(closeDone) })
					require.Eventually(t, func() bool {
						s.mu.Lock()
						defer s.mu.Unlock()
						return s.mu.closed
					}, 5*time.Second, time.Millisecond)
					select {
					case <-closeDone:
						t.Fatal("Close returned before the displaced reader finished")
					default:
					}
				}
			}
			if mode != "winner-canceled" {
				close(release)
			}
			select {
			case got := <-reader:
				switch mode {
				case "winner-error", "winner-canceled":
					require.NoError(t, got.err)
					require.EqualValues(t, 101, got.value)
				case "reader-canceled":
					require.ErrorIs(t, got.err, context.Canceled)
				case "reload", "delete", "close", "explicit-zero", "stale-epoch":
					require.True(t, moerr.IsMoErrCode(got.err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", got.err)
				default:
					require.NoError(t, got.err)
					require.EqualValues(t, 102, got.value)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if closeDone != nil {
				await(closeDone)
			}
			checkOffset(110)
			s.mu.Lock()
			builds, generations, pending := len(s.mu.committedBuilds), len(s.mu.generation), len(s.mu.generationBuilds)
			s.mu.Unlock()
			require.Zero(t, builds)
			require.Zero(t, generations)
			require.Zero(t, pending)
			if mode == "reload" || mode == "delete" {
				require.Nil(t, s.getTableCache(1))
			}
			if mode == "delete" {
				s.destroyTablesOnce(ctx)
				cols, err := mem.GetColumns(ctx, 1, nil)
				require.NoError(t, err)
				require.Empty(t, cols)
			}
		})
	}
}

func TestServiceColdBuildWaiterInvalidation(t *testing.T) {
	for _, mode := range []string{"reload", "close", "cancel leader"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
			defer cancel()
			mem := NewMemStore()
			store := &blockingGetColumnsStore{IncrValueStore: mem}
			s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
			defer s.Close()
			require.NoError(t, mem.Create(ctx, 1, []AutoColumn{{TableID: 1, ColName: "id", Step: 1}}, nil))
			started, release := store.blockNext()
			var closeDone chan struct{}
			defer func() {
				if closeDone != nil {
					<-closeDone
				}
			}()
			leaderCtx, cancelLeader := context.WithCancel(ctx)
			defer cancelLeader()
			leader := make(chan error, 1)
			go func() {
				_, err := s.CurrentValueByIndex(leaderCtx, 1, 0)
				leader <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			waitCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
			follower := make(chan error, 1)
			go func() {
				_, err := s.CurrentValueByIndex(waitCtx, 1, 0)
				follower <- err
			}()
			select {
			case <-waitCtx.observed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			switch mode {
			case "reload":
				require.NoError(t, s.Reload(ctx, 1))
			case "close":
				closeDone = make(chan struct{})
				go func() {
					s.Close()
					close(closeDone)
				}()
			case "cancel leader":
				cancelLeader()
			}
			select {
			case err := <-follower:
				if mode == "close" {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				} else {
					require.NoError(t, err)
				}
			case <-ctx.Done():
				t.Fatal("follower did not wake after build invalidation or cancellation")
			}
			close(release)
			select {
			case err := <-leader:
				if mode == "cancel leader" {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cols, err := mem.GetColumns(ctx, 1, nil)
			require.NoError(t, err)
			if mode == "close" {
				require.Zero(t, cols[0].Offset)
			} else {
				require.EqualValues(t, 10, cols[0].Offset)
			}
			s.mu.Lock()
			builds, generations, pending := len(s.mu.committedBuilds), len(s.mu.generation), len(s.mu.generationBuilds)
			s.mu.Unlock()
			require.Zero(t, builds)
			require.Zero(t, generations)
			require.Zero(t, pending)
		})
	}
}

func TestNarrowAutoColumnCurrentValue(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
		a, b := services[0], services[1]
		col := AutoColumn{TableID: 1, ColName: "id", Step: 1, Offset: 19, onDemand: true}
		require.NoError(t, a.Create(ctx, 1, []AutoColumn{col}, ops[0]))
		check := func(s *service, want uint64) {
			t.Helper()
			next, err := s.CurrentValue(ctx, 1, "id")
			require.NoError(t, err)
			require.Equal(t, want, next)
			next, err = s.CurrentValueByIndex(ctx, 1, col.ColIndex)
			require.NoError(t, err)
			require.Equal(t, want, next)
		}
		check(a, 20)
		require.NoError(t, ops[0].Commit(ctx))
		check(a, 20)
		check(b, 20)
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		input := vector.NewVec(types.T_int8.ToType())
		defer input.Free(mp)
		require.NoError(t, vector.AppendFixed(input, int8(0), true, mp))
		ids, err := b.InsertValues(ctx, 1, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, GeneratedIDs{First: 20, Last: 20}, ids)
		check(a, 21)
		check(b, 21)
		require.NoError(t, a.Reload(ctx, 1))
		check(a, 21)
		require.NoError(t, ops[1].Rollback(ctx))
	})
}

// A controllable manual minimum update that has entered the allocator but
// hasn't changed the durable offset. Each test installs it before any work.
type demandManualStore struct {
	IncrValueStore
	started chan struct{}
	release chan struct{}
	fail    error
}

func (s *demandManualStore) UpdateMinValue(ctx context.Context, tableID uint64, name string, value uint64, txn client.TxnOperator) error {
	if value == 60 {
		close(s.started)
		select {
		case <-s.release:
			if s.fail != nil {
				return s.fail
			}
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	return s.IncrValueStore.UpdateMinValue(ctx, tableID, name, value, txn)
}

func TestNarrowAutoColumnManualTransition(t *testing.T) {
	for _, rebuilt := range []bool{false, true} {
		for _, mode := range []string{"error", "cancel", "success"} {
			t.Run(fmt.Sprintf("rebuilt=%t/%s", rebuilt, mode), func(t *testing.T) {
				runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
					a, b := services[0], services[1]
					injected := errors.New("manual update failed before write")
					wrapped := &demandManualStore{IncrValueStore: a.store, started: make(chan struct{}), release: make(chan struct{})}
					if mode == "error" {
						wrapped.fail = injected
					}
					a.allocator.(*allocator).store = wrapped
					col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
					require.NoError(t, a.Create(ctx, 1, []AutoColumn{col}, ops[0]))
					require.NoError(t, ops[0].Commit(ctx))
					require.NoError(t, ops[1].Rollback(ctx))
					if rebuilt {
						require.NoError(t, a.Reload(ctx, 1))
					}
					manualCtx, cancel := context.WithCancel(ctx)
					defer cancel()
					mp := mpool.MustNewZero()
					defer mpool.DeleteMPool(mp)
					manual, generated, second := vector.NewVec(types.T_uint16.ToType()), vector.NewVec(types.T_uint16.ToType()), vector.NewVec(types.T_uint16.ToType())
					defer manual.Free(mp)
					defer generated.Free(mp)
					defer second.Free(mp)
					require.NoError(t, vector.AppendFixed(manual, uint16(60), false, mp))
					require.NoError(t, vector.AppendFixed(generated, uint16(0), true, mp))
					require.NoError(t, vector.AppendFixed(second, uint16(0), true, mp))
					manualDone := make(chan error, 1)
					var workers sync.WaitGroup
					var release sync.Once
					defer func() {
						cancel()
						release.Do(func() { close(wrapped.release) })
						workers.Wait()
					}()
					workers.Add(1)
					go func() {
						defer workers.Done()
						_, err := a.InsertValues(manualCtx, 1, 0, nil, []*vector.Vector{manual}, 1, 0)
						manualDone <- err
					}()
					select {
					case <-wrapped.started:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					cc := a.getTableCache(1).(*tableCache).getColumnCache("id")
					// The manual transition owns the demand turn while its
					// store call is pending, but must leave the mutex available.
					require.True(t, cc.TryLock())
					cc.Unlock()
					require.Len(t, cc.demandTurn, 1)
					genDone := make(chan error, 1)
					workers.Add(1)
					go func() {
						defer workers.Done()
						_, err := a.InsertValues(ctx, 1, 0, nil, []*vector.Vector{generated}, 1, 0)
						genDone <- err
					}()
					// A separate CN can generate while A's minimum is in flight.
					ids, err := b.InsertValues(ctx, 1, 0, nil, []*vector.Vector{second}, 1, 0)
					require.NoError(t, err)
					require.Equal(t, uint64(1), ids.First)
					if mode == "cancel" {
						cancel()
						require.ErrorIs(t, <-manualDone, context.Canceled)
					} else {
						release.Do(func() { close(wrapped.release) })
						err := <-manualDone
						if mode == "error" {
							require.ErrorIs(t, err, injected)
						} else {
							require.NoError(t, err)
						}
					}
					require.NoError(t, <-genDone)
					want := uint16(2)
					if mode == "success" {
						want = 61
					}
					require.Equal(t, want, vector.MustFixedColWithTypeCheck[uint16](generated)[0])
					next, err := a.CurrentValue(ctx, 1, "id")
					require.NoError(t, err)
					require.Equal(t, uint64(want)+1, next)
				})
			})
		}
	}
}

func TestNarrowAutoColumnConcurrentCurrentValue(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			runServiceTests(t, 1, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
				s, op := services[0], ops[0]
				col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
				require.NoError(t, s.Create(ctx, 1, []AutoColumn{col}, op))
				if committed {
					require.NoError(t, op.Commit(ctx))
					op = nil
				} else {
					defer func() { require.NoError(t, op.Rollback(ctx)) }()
				}
				initial, err := s.store.GetColumns(ctx, 1, op)
				require.NoError(t, err)
				require.Zero(t, initial[0].Offset)
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				vec := vector.NewVec(types.T_uint16.ToType())
				defer vec.Free(mp)
				stop, started := make(chan struct{}), make(chan struct{})
				reader := make(chan error, 1)
				go func() {
					var last uint64
					close(started)
					for {
						select {
						case <-stop:
							reader <- nil
							return
						default:
						}
						next, err := s.CurrentValue(ctx, 1, "id")
						if err != nil || next < last || next == 0 {
							reader <- fmt.Errorf("CurrentValue %d after %d: %v", next, last, err)
							return
						}
						last = next
						next, err = s.CurrentValueByIndex(ctx, 1, col.ColIndex)
						if err != nil || next < last || next == 0 {
							reader <- fmt.Errorf("CurrentValueByIndex %d after %d: %v", next, last, err)
							return
						}
						last = next
					}
				}()
				defer func() {
					close(stop)
					require.NoError(t, <-reader)
				}()
				<-started
				for i := uint16(1); i <= 20; i++ {
					vec.CleanOnlyData()
					require.NoError(t, vector.AppendFixed(vec, 2*i, false, mp))
					_, err := s.InsertValues(ctx, 1, 0, op, []*vector.Vector{vec}, 1, 0)
					require.NoError(t, err)
					vec.CleanOnlyData()
					require.NoError(t, vector.AppendFixed(vec, uint16(0), true, mp))
					ids, err := s.InsertValues(ctx, 1, 0, op, []*vector.Vector{vec}, 1, 0)
					require.NoError(t, err)
					require.Equal(t, uint64(2*i+1), ids.First)
				}
				require.Zero(t, initial[0].Offset, "GetColumns must return an owned snapshot")
				next, err := s.CurrentValue(ctx, 1, "id")
				require.NoError(t, err)
				require.Equal(t, uint64(42), next)
			})
		})
	}
}

type timestampedDemandStore struct {
	IncrValueStore
	clock int64
}

func (s *timestampedDemandStore) Allocate(ctx context.Context, tableID uint64, name string, count int, txn client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	from, to, _, err := s.IncrValueStore.Allocate(ctx, tableID, name, count, txn)
	s.clock++
	return from, to, timestamp.Timestamp{PhysicalTime: s.clock}, err
}

func (s *timestampedDemandStore) AllocateBatch(ctx context.Context, tableID uint64, name string, plan func(uint64, uint64) (uint64, error), txn client.TxnOperator) (timestamp.Timestamp, error) {
	_, err := s.IncrValueStore.AllocateBatch(ctx, tableID, name, plan, txn)
	s.clock++
	return timestamp.Timestamp{PhysicalTime: s.clock}, err
}

func TestNarrowAutoColumnBatchAllocationTimestamp(t *testing.T) {
	runServiceTests(t, 1, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
		s := services[0]
		s.allocator.(*allocator).store = &timestampedDemandStore{IncrValueStore: s.store, clock: 100}
		col := AutoColumn{TableID: 1, ColName: "id", Step: 1, ColIndex: 1, onDemand: true}
		require.NoError(t, s.Create(ctx, 1, []AutoColumn{col}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		require.NoError(t, s.Reload(ctx, 1))
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := vector.NewVec(types.T_uint16.ToType())
		defer vec.Free(mp)
		// Both generated runs consume one locked batch reservation. Its
		// committed timestamp must be recorded for the generated column.
		require.NoError(t, vector.AppendFixed(vec, uint16(0), true, mp))
		require.NoError(t, vector.AppendFixed(vec, uint16(3), false, mp))
		require.NoError(t, vector.AppendFixed(vec, uint16(0), true, mp))
		ids, err := s.InsertValues(ctx, 1, 0, nil, []*vector.Vector{nil, vec}, 3, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1), ids.First)
		require.Equal(t, uint64(4), ids.Last)
		require.Equal(t, timestamp.Timestamp{PhysicalTime: 101}, ids.AllocationTimestamps[1])
		require.Equal(t, []uint16{1, 3, 4}, vector.MustFixedColWithTypeCheck[uint16](vec))

		// The next input batch requires its own reservation, not the previous
		// (already exhausted) range's timestamp.
		vec.CleanOnlyData()
		require.NoError(t, vector.AppendFixed(vec, uint16(0), true, mp))
		ids, err = s.InsertValues(ctx, 1, 0, nil, []*vector.Vector{nil, vec}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(5), ids.First)
		require.Equal(t, timestamp.Timestamp{PhysicalTime: 102}, ids.AllocationTimestamps[1])
	})
}

// Observe the waiter's context select after the warm cache has been acquired.
type demandWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (ctx *demandWaitContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}

func TestNarrowAutoColumnCanceledWaiter(t *testing.T) {
	runServiceTests(t, 1, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
		s := services[0]
		store := &demandManualStore{IncrValueStore: s.store, started: make(chan struct{}), release: make(chan struct{})}
		s.allocator.(*allocator).store = store
		col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
		require.NoError(t, s.Create(ctx, 1, []AutoColumn{col}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))

		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		manual, generated := vector.NewVec(types.T_uint16.ToType()), vector.NewVec(types.T_uint16.ToType())
		defer manual.Free(mp)
		defer generated.Free(mp)
		require.NoError(t, vector.AppendFixed(manual, uint16(60), false, mp))
		require.NoError(t, vector.AppendFixed(generated, uint16(0), true, mp))

		ownerDone, waiterDone := make(chan error, 1), make(chan error, 1)
		waitCtx, cancel := context.WithCancel(ctx)
		waiter := &demandWaitContext{Context: waitCtx, waiting: make(chan struct{})}
		var workers sync.WaitGroup
		var once sync.Once
		release := func() { once.Do(func() { close(store.release) }) }
		defer func() { cancel(); release(); workers.Wait() }()
		workers.Add(1)
		go func() {
			defer workers.Done()
			_, err := s.InsertValues(ctx, 1, 0, nil, []*vector.Vector{manual}, 1, 0)
			ownerDone <- err
		}()
		select {
		case <-store.started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			_, err := s.InsertValues(waiter, 1, 0, nil, []*vector.Vector{generated}, 1, 10000)
			waiterDone <- err
		}()
		guard, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		select {
		case <-waiter.waiting:
		case <-guard.Done():
			t.Fatal("waiter did not reach cancellable admission")
		}
		cancel()
		select {
		case err := <-waiterDone:
			require.ErrorIs(t, err, context.Canceled)
		case <-guard.Done():
			t.Fatal("canceled waiter remained blocked behind the store RPC")
		}
		select {
		case err := <-ownerDone:
			t.Fatalf("owner returned before release: %v", err)
		default:
		}
		cols, err := s.store.GetColumns(ctx, 1, nil)
		require.NoError(t, err)
		require.Zero(t, cols[0].Offset)
		release()
		require.NoError(t, <-ownerDone)
		generated.CleanOnlyData()
		require.NoError(t, vector.AppendFixed(generated, uint16(0), true, mp))
		ids, err := s.InsertValues(ctx, 1, 0, nil, []*vector.Vector{generated}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(61), ids.First)
	})
}

// Hold an accepted action before it touches the durable row, even if the
// caller has already canceled. The test releases it before closing the service.
type deleteDemandStore struct {
	IncrValueStore
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *deleteDemandStore) block() {
	s.once.Do(func() {
		close(s.started)
		<-s.release
	})
}

func (s *deleteDemandStore) Allocate(ctx context.Context, tableID uint64, name string, count int, txn client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	s.block()
	return s.IncrValueStore.Allocate(ctx, tableID, name, count, txn)
}

func (s *deleteDemandStore) UpdateMinValue(ctx context.Context, tableID uint64, name string, value uint64, txn client.TxnOperator) error {
	s.block()
	return s.IncrValueStore.UpdateMinValue(ctx, tableID, name, value, txn)
}

func (s *deleteDemandStore) AllocateBatch(ctx context.Context, tableID uint64, name string, plan func(uint64, uint64) (uint64, error), txn client.TxnOperator) (timestamp.Timestamp, error) {
	s.block()
	return s.IncrValueStore.AllocateBatch(ctx, tableID, name, plan, txn)
}

func TestNarrowAutoColumnConcurrentDelete(t *testing.T) {
	for _, mode := range []string{"allocate", "manual", "mixed"} {
		for _, canceled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/canceled=%t", mode, canceled), func(t *testing.T) {
				runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
					s := services[0]
					// Drive the real cleanup pass explicitly, independent of
					// the timer and the surrounding package's test order.
					s.stopper.Stop()
					wrapped := &deleteDemandStore{IncrValueStore: s.store, started: make(chan struct{}), release: make(chan struct{})}
					s.allocator.(*allocator).store = wrapped
					col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
					require.NoError(t, s.Create(ctx, 1, []AutoColumn{col}, ops[0]))
					require.NoError(t, ops[0].Commit(ctx))
					mp := mpool.MustNewZero()
					defer mpool.DeleteMPool(mp)
					vec := vector.NewVec(types.T_int16.ToType())
					defer vec.Free(mp)
					if mode != "manual" {
						require.NoError(t, vector.AppendFixed(vec, int16(0), true, mp))
					}
					if mode != "allocate" {
						require.NoError(t, vector.AppendFixed(vec, int16(7), false, mp))
					}
					insertCtx, cancel := context.WithCancel(ctx)
					var releaseOnce sync.Once
					release := func() { releaseOnce.Do(func() { close(wrapped.release) }) }
					done := make(chan error, 1)
					var worker sync.WaitGroup
					defer func() { cancel(); release(); worker.Wait() }()
					rows := vec.Length()
					worker.Go(func() {
						_, err := s.InsertValues(insertCtx, 1, 0, nil, []*vector.Vector{vec}, rows, 0)
						done <- err
					})
					select {
					case <-wrapped.started:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					if canceled {
						cancel()
						select {
						case err := <-done:
							require.ErrorIs(t, err, context.Canceled)
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}
						// The caller has dropped its pin, but the worker
						// still owns the durable record.
						worker.Wait()
						require.NoError(t, s.Reload(ctx, 1))
					}
					require.NoError(t, s.Delete(ctx, 1, ops[1]))
					require.NoError(t, ops[1].Commit(ctx))
					s.destroyTablesOnce(ctx)
					cols, err := s.store.GetColumns(ctx, 1, nil)
					require.NoError(t, err)
					require.Len(t, cols, 1, "delete overtook a live allocator action")
					_, err = s.InsertValues(ctx, 1, 0, nil, nil, 0, 0)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
					release()
					if !canceled {
						select {
						case err := <-done:
							require.NoError(t, err)
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}
					}
					worker.Wait()
					// The existing allocator close barrier drains accepted
					// callbacks, including those whose caller has canceled.
					s.allocator.close()
					require.False(t, s.allocator.tableBusy(1))
					s.destroyTablesOnce(ctx)
					cols, err = s.store.GetColumns(ctx, 1, nil)
					require.NoError(t, err)
					require.Empty(t, cols)
					_, err = s.InsertValues(ctx, 1, 0, nil, nil, 0, 0)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
				})
			})
		}
	}
}

// The physical counter is the shared generation boundary. A peer that has
// not entered the store yet must observe retirement, including queued work.
func TestNarrowAutoColumnPeerConcurrentDelete(t *testing.T) {
	for _, mode := range []string{"allocate", "manual", "mixed"} {
		for _, warm := range []bool{false, true} {
			for _, canceled := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/warm=%t/canceled=%t", mode, warm, canceled), func(t *testing.T) {
					runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
						a, b := services[0], services[1]
						b.stopper.Stop()
						col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
						require.NoError(t, a.Create(ctx, 1, []AutoColumn{col}, ops[0]))
						require.NoError(t, ops[0].Commit(ctx))
						if warm {
							value, err := b.CurrentValue(ctx, 1, "id")
							require.NoError(t, err)
							require.Equal(t, uint64(1), value)
						}
						wrapped := &deleteDemandStore{IncrValueStore: a.store, started: make(chan struct{}), release: make(chan struct{})}
						allocator := a.allocator.(*allocator)
						allocator.store = wrapped
						mp := mpool.MustNewZero()
						defer mpool.DeleteMPool(mp)
						vec := vector.NewVec(types.T_int16.ToType())
						defer vec.Free(mp)
						if mode != "manual" {
							require.NoError(t, vector.AppendFixed(vec, int16(0), true, mp))
						}
						if mode != "allocate" {
							require.NoError(t, vector.AppendFixed(vec, int16(7), false, mp))
						}
						insertCtx, cancel := context.WithCancel(ctx)
						defer cancel()
						done := make(chan error, 1)
						var worker sync.WaitGroup
						var releaseOnce sync.Once
						release := func() { releaseOnce.Do(func() { close(wrapped.release) }) }
						defer func() { release(); worker.Wait() }()
						worker.Go(func() {
							_, err := a.InsertValues(insertCtx, 1, 0, nil, []*vector.Vector{vec}, vec.Length(), 0)
							done <- err
						})
						select {
						case <-wrapped.started:
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}

						// All three action types are accepted while the first
						// action is held before its store call.
						queuedCtx, cancelQueued := context.WithCancel(ctx)
						defer cancelQueued()
						queued := make(chan error, 3)
						for _, kind := range []string{"allocate", "manual", "mixed"} {
							act := action{ctx: queuedCtx, accountID: catalog.System_Account, tableID: 1, col: "id", count: 1, minValue: 9,
								actionType: allocType, applyAllocate: func(_, _ uint64, _ timestamp.Timestamp, err error) { queued <- err }}
							switch kind {
							case "manual":
								act.actionType = updateType
								act.applyUpdate = func(err error) { queued <- err }
							case "mixed":
								act.plan = func(offset, step uint64) (uint64, error) { return offset + step, nil }
							}
							require.NoError(t, allocator.enqueue(queuedCtx, act))
						}
						if canceled {
							cancel()
							cancelQueued()
							require.ErrorIs(t, <-done, context.Canceled)
							worker.Wait()
						}
						require.NoError(t, b.Delete(ctx, 1, ops[1]))
						require.NoError(t, ops[1].Commit(ctx))
						b.destroyTablesOnce(ctx)
						cols, err := b.store.GetColumns(ctx, 1, nil)
						require.NoError(t, err)
						require.Empty(t, cols)
						release()
						if !canceled {
							err := <-done
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
						}
						worker.Wait()
						for range 3 {
							select {
							case err := <-queued:
								if canceled {
									require.ErrorIs(t, err, context.Canceled)
								} else {
									require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
								}
							case <-ctx.Done():
								t.Fatal(ctx.Err())
							}
						}
						allocator.close()
						require.False(t, allocator.tableBusy(1))
						require.NoError(t, a.Reload(ctx, 1))
						for _, s := range services {
							_, err := s.InsertValues(ctx, 1, 0, nil, nil, 0, 0)
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
						}
					})
				})
			}
		}
	}
}

type pausedAllocationResultStore struct {
	IncrValueStore
	started chan struct{}
	release chan struct{}
}

func (s *pausedAllocationResultStore) AllocateBatch(ctx context.Context, tableID uint64, name string, plan func(uint64, uint64) (uint64, error), txn client.TxnOperator) (timestamp.Timestamp, error) {
	ts, err := s.IncrValueStore.AllocateBatch(ctx, tableID, name, plan, txn)
	close(s.started)
	<-s.release
	return ts, err
}

func TestServiceCloseFlushesDeferredDelete(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
		s, peer := services[0], services[1]
		s.stopper.Stop()
		col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
		require.NoError(t, s.Create(ctx, 1, []AutoColumn{col}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))

		wrapped := &pausedAllocationResultStore{IncrValueStore: s.store, started: make(chan struct{}), release: make(chan struct{})}
		s.allocator.(*allocator).store = wrapped
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := vector.NewVec(types.T_int16.ToType())
		defer vec.Free(mp)
		require.NoError(t, vector.AppendFixed(vec, int16(0), true, mp))
		insertCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(wrapped.release) }) }
		defer release()
		insertDone := make(chan error, 1)
		go func() {
			_, err := s.InsertValues(insertCtx, 1, 0, nil, []*vector.Vector{vec}, 1, 0)
			insertDone <- err
		}()
		select {
		case <-wrapped.started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		cancel()
		require.ErrorIs(t, <-insertDone, context.Canceled)
		require.NoError(t, s.Delete(ctx, 1, ops[1]))
		require.NoError(t, ops[1].Commit(ctx))
		s.destroyTablesOnce(ctx)
		cols, err := peer.store.GetColumns(ctx, 1, nil)
		require.NoError(t, err)
		require.Len(t, cols, 1)
		require.Equal(t, uint64(1), cols[0].Offset)

		closed := make(chan struct{})
		go func() { s.Close(); close(closed) }()
		defer func() { release(); <-closed }()
		require.Eventually(t, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.mu.closed
		}, time.Second, time.Millisecond)
		select {
		case <-closed:
			t.Fatal("Close returned with an outstanding callback")
		default:
		}
		release()
		select {
		case <-closed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		cols, err = peer.store.GetColumns(ctx, 1, nil)
		require.NoError(t, err)
		require.Empty(t, cols)
	})
}

type pausePrivateTxnIdentity struct {
	client.TxnOperator
	armed   atomic.Bool
	started chan struct{}
	resume  chan struct{}
}

func (op *pausePrivateTxnIdentity) Txn() txn.TxnMeta {
	if op.armed.CompareAndSwap(true, false) {
		close(op.started)
		<-op.resume
	}
	return op.TxnOperator.Txn()
}

func TestPrivateMemStoreCanceledWriteRollback(t *testing.T) {
	for _, mode := range []string{"mixed", "manual"} {
		t.Run(mode, func(t *testing.T) {
			client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				s := NewIncrService("", store, Config{}).(*service)
				defer s.Close()
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				wrapped := &pausePrivateTxnIdentity{TxnOperator: op, started: make(chan struct{}), resume: make(chan struct{})}
				var resumeOnce sync.Once
				resume := func() { resumeOnce.Do(func() { close(wrapped.resume) }) }
				defer resume()
				op.AppendEventCallback(client.ClosedEvent, client.NewTxnEventCallback(
					func(context.Context, client.TxnOperator, client.TxnEvent, any) error { resume(); return nil }))
				require.NoError(t, s.Create(ctx, 1, []AutoColumn{{TableID: 1, ColName: "id", Step: 1, onDemand: true}}, wrapped))
				// Keep table 2 committed but cold. Its wide column must
				// preallocate on the worker paused in table 1's Txn().
				require.NoError(t, store.Create(ctx, 2, []AutoColumn{{TableID: 2, ColName: "id", Step: 1}}, nil))
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				vec := vector.NewVec(types.T_int16.ToType())
				defer vec.Free(mp)
				if mode == "mixed" {
					require.NoError(t, vector.AppendFixed(vec, int16(0), true, mp))
				}
				require.NoError(t, vector.AppendFixed(vec, int16(3), false, mp))
				insertCtx, stop := context.WithCancel(ctx)
				defer stop()
				wrapped.armed.Store(true)
				done := make(chan error, 1)
				go func() {
					_, err := s.InsertValues(insertCtx, 1, 0, op, []*vector.Vector{vec}, vec.Length(), 0)
					done <- err
				}()
				select {
				case <-wrapped.started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				stop()
				require.ErrorIs(t, <-done, context.Canceled)
				readCtx, cancelRead := context.WithCancel(ctx)
				defer cancelRead()
				readDone := make(chan error, 1)
				var value uint64
				go func() {
					var err error
					value, err = s.CurrentValueByIndex(readCtx, 2, 0)
					readDone <- err
				}()
				require.Eventually(t, func() bool {
					return s.allocator.tableBusy(2)
				}, time.Second, time.Millisecond)
				rolledBack := make(chan error, 1)
				go func() { rolledBack <- op.Rollback(ctx) }()
				select {
				case err := <-rolledBack:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("rollback blocked on private allocator")
				}
				select {
				case err := <-readDone:
					require.NoError(t, err)
					require.Equal(t, uint64(1), value)
				case <-ctx.Done():
					t.Fatal("cold CurrentValueByIndex blocked on rollback")
				}
				closed := make(chan struct{})
				go func() { s.Close(); close(closed) }()
				select {
				case <-closed:
				case <-ctx.Done():
					t.Fatal("Close blocked after rollback and cold read")
				}
				require.False(t, s.allocator.tableBusy(1))
				cols, err := store.GetColumns(ctx, 1, nil)
				require.NoError(t, err)
				require.Empty(t, cols)
				cols, err = store.GetColumns(ctx, 2, nil)
				require.NoError(t, err)
				require.Len(t, cols, 1)
				require.Positive(t, cols[0].Offset)
			})
		})
	}
}

func TestMemStoreDeleteRetiresPrivateCounter(t *testing.T) {
	runServiceTests(t, 3, func(ctx context.Context, services []*service, ops []client.TxnOperator) {
		a, b := services[0], services[1]
		b.stopper.Stop()
		col := AutoColumn{TableID: 1, ColName: "id", Step: 1, onDemand: true}
		require.NoError(t, a.Create(ctx, 1, []AutoColumn{col}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		// Model a transaction-local copy of the old physical generation.
		require.NoError(t, a.store.ForceSetOffset(ctx, 1, "id", 9, ops[2]))
		require.NoError(t, b.Delete(ctx, 1, ops[1]))
		require.NoError(t, ops[1].Commit(ctx))
		b.destroyTablesOnce(ctx)
		err := a.store.UpdateMinValue(ctx, 1, "id", 10, ops[2])
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		require.NoError(t, ops[2].Commit(ctx))
		cols, err := b.store.GetColumns(ctx, 1, nil)
		require.NoError(t, err)
		require.Empty(t, cols)
	})
}

// A first private offset write and physical retirement must leave neither
// a resurrectable counter nor an empty transaction map before ClosedEvent.
func TestMemStoreConcurrentFirstOffsetAndDelete(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		// The callback is registered and the first map is already
		// observable when prepareTxnMap returns. It must contain the
		// cloned table even before the offset mutation starts.
		store := NewMemStore().(*memStore)
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, store.Create(ctx, 1, []AutoColumn{{TableID: 1, ColName: "id", Step: 1}}, nil))
		key, err := store.prepareTxnMap(ctx, op, 1, false)
		require.NoError(t, err)
		store.Lock()
		cols := append([]AutoColumn(nil), store.uncommitted[key][1]...)
		store.Unlock()
		require.Len(t, cols, 1)
		_, err = store.Delete(ctx, 1, timestamp.Timestamp{})
		require.NoError(t, err)
		store.Lock()
		entries := len(store.uncommitted)
		store.Unlock()
		require.Zero(t, entries)
		require.NoError(t, op.Commit(ctx))

		for _, force := range []bool{false, true} {
			for range 20 {
				store := NewMemStore().(*memStore)
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				require.NoError(t, store.Create(ctx, 1, []AutoColumn{{TableID: 1, ColName: "id", Step: 1}}, nil))
				start := make(chan struct{})
				var wg sync.WaitGroup
				var writeErr, deleteErr error
				wg.Go(func() {
					<-start
					if force {
						writeErr = store.ForceSetOffset(ctx, 1, "id", 9, op)
					} else {
						writeErr = store.SetOffset(ctx, 1, "id", 9, op)
					}
				})
				wg.Go(func() {
					<-start
					_, deleteErr = store.Delete(ctx, 1, timestamp.Timestamp{})
				})
				close(start)
				wg.Wait()
				require.NoError(t, deleteErr)
				require.True(t, writeErr == nil || moerr.IsMoErrCode(writeErr, moerr.ErrTxnNeedRetryWithDefChanged), "%v", writeErr)
				store.Lock()
				entries := len(store.uncommitted)
				store.Unlock()
				require.Zero(t, entries)
				require.NoError(t, op.Commit(ctx))
				cols, err := store.GetColumns(ctx, 1, nil)
				require.NoError(t, err)
				require.Empty(t, cols)
			}
		}
	})
}
