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
	"strings"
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
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type setOffsetStore struct {
	IncrValueStore

	t               *testing.T
	getColumnsCalls int
	forceCalled     bool
	tableID         uint64
	colName         string
	offset          uint64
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

func (s *blockingAllocateStore) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txnOp client.TxnOperator,
) error {
	renamer, ok := s.IncrValueStore.(autoColumnRenamer)
	if !ok {
		return moerr.NewNotSupported(ctx, "auto-increment store cannot reconcile column rename")
	}
	return renamer.RenameColumn(ctx, tableID, oldName, newName, colIndex, txnOp)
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

func (s *blockingGetColumnsStore) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txnOp client.TxnOperator,
) error {
	renamer, ok := s.IncrValueStore.(autoColumnRenamer)
	if !ok {
		return moerr.NewNotSupported(ctx, "auto-increment store cannot reconcile column rename")
	}
	return renamer.RenameColumn(ctx, tableID, oldName, newName, colIndex, txnOp)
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
	s.getColumnsCalls++
	return []AutoColumn{{TableID: tableID, ColName: "auto_col", ColIndex: 0, Step: 1}}, nil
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
			require.Equal(t, uint64(math.MaxUint64), last.Last)
			require.Equal(t, uint64(math.MaxUint64), vector.MustFixedColWithTypeCheck[uint64](input)[0])

			input = newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
			_, err = s.InsertValues(ctx, 0, 0, nil, []*vector.Vector{input}, 1, 0)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange))
		})
}

func TestSetOffsetValidatesTargetAndSkipsReadbackWithoutTxn(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	store := &setOffsetStore{t: t}
	allocator := newValueAllocator(t.Context(), "", store)
	defer allocator.close()
	s := &service{store: store, allocator: allocator}

	require.Error(t, s.SetOffset(ctx, 10, "missing_col", 99, nil))
	require.Equal(t, 1, store.getColumnsCalls)
	require.False(t, store.forceCalled)

	require.NoError(t, s.SetOffset(ctx, 10, "auto_col", 99, nil))
	require.Equal(t, 2, store.getColumnsCalls, "without a txn, GetColumns runs once for pre-validation and skips post-write readback")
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
		require.Equal(t, lastBeforeAlter.Last+1, lastAfterRollback.Last)
		require.LessOrEqual(t, lastAfterRollback.Last, committedOffset)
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
	lazy := newLazyPrivateTableCache(1, nil, func(context.Context, []AutoColumn) (incrTableCache, error) {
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
	lazy := newLazyPrivateTableCache(1, nil, func(context.Context, []AutoColumn) (incrTableCache, error) {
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
	lazy := newLazyPrivateTableCache(1, nil, func(context.Context, []AutoColumn) (incrTableCache, error) {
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
	lazy := newLazyPrivateTableCache(1, nil, func(ctx context.Context, _ []AutoColumn) (incrTableCache, error) {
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

func TestReclaimPrivateOffsetConcurrentDiscard(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore()
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		const tableID, epoch = 10, 1
		const persisted = uint64(599)
		cols := []AutoColumn{{TableID: tableID, ColName: "id", ColIndex: 0, Step: 1}}
		require.NoError(t, store.Create(ctx, tableID, cols, nil))
		require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, epoch, op), tableID, "id", 499, op))
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		input := vector.NewVec(types.T_int64.ToType())
		defer input.Free(mp)
		require.NoError(t, vector.AppendFixed(input, int64(0), true, mp))
		ids, err := s.InsertValues(ctx, tableID, epoch, op, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.EqualValues(t, 500, ids.Last)
		key := privateResetKey{txnID: string(op.Txn().ID), tableID: tableID}
		s.mu.Lock()
		lazy := s.mu.private[key].(*lazyPrivateTableCache)
		s.mu.Unlock()
		built := lazy.acquireBuiltCache().(*tableCache)
		built.release()

		// Block column selection until both readers have pinned the built
		// cache, then detach the private generation while they are in flight.
		var wg sync.WaitGroup
		defer wg.Wait()
		built.mu.Lock()
		locked := true
		defer func() {
			if locked {
				built.mu.Unlock()
			}
		}()
		copyResult := make(chan uint64, 1)
		type reclaimResult struct {
			offset        uint64
			authoritative bool
		}
		reclaim := make(chan reclaimResult, 1)
		wg.Add(2)
		go func() {
			defer wg.Done()
			copyResult <- AlterCopyOffset(s, tableID, epoch, 0, persisted, op)
		}()
		go func() {
			defer wg.Done()
			offset, authoritative := ReclaimUnusedOffset(s, tableID, epoch, "id", 0, persisted, op)
			reclaim <- reclaimResult{offset, authoritative}
		}()
		require.Eventually(t, func() bool {
			built.lifecycle.Lock()
			defer built.lifecycle.Unlock()
			return built.lifecycle.users == 2
		}, 5*time.Second, time.Millisecond)

		discard := make(chan error, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			discard <- s.DiscardOffsetReset(ctx, tableID, op)
		}()
		require.Eventually(t, func() bool {
			lazy.lifecycle.Lock()
			defer lazy.lifecycle.Unlock()
			return lazy.lifecycle.retired
		}, 5*time.Second, time.Millisecond)
		built.mu.Unlock()
		locked = false
		wg.Wait()

		require.NoError(t, <-discard)
		require.Contains(t, []uint64{500, persisted}, <-copyResult)
		got := <-reclaim
		require.Contains(t, []reclaimResult{{500, true}, {persisted, false}}, got)
		require.Equal(t, persisted, AlterCopyOffset(s, tableID, epoch, 0, persisted, op))
		offset, authoritative := ReclaimUnusedOffset(s, tableID, epoch, "id", 0, persisted, op)
		require.Equal(t, persisted, offset)
		require.False(t, authoritative)

		func() {
			lazy.lifecycle.Lock()
			defer lazy.lifecycle.Unlock()
			require.Zero(t, lazy.lifecycle.users)
			require.True(t, lazy.lifecycle.retired)
			require.True(t, lazy.lifecycle.closed)
		}()
		func() {
			built.lifecycle.Lock()
			defer built.lifecycle.Unlock()
			require.Zero(t, built.lifecycle.users)
			require.True(t, built.lifecycle.retired)
			require.True(t, built.lifecycle.closed)
		}()
		require.NoError(t, op.Rollback(ctx))
	})
}

func TestDiscardOffsetResetRestoresSuccessfulStatement(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, insertAfterFirst := range []bool{false, true} {
			for _, action := range []string{"commit", "rollback", "service_close"} {
				name := fmt.Sprintf("insert=%t/%s", insertAfterFirst, action)
				t.Run(name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
					defer cancel()
					store := NewMemStore().(*memStore)
					s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
					if action != "service_close" {
						defer s.Close()
					}
					def := newTestTableDef(1)
					require.NoError(t, store.Create(ctx, 0, def, nil))
					op, err := tc.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)

					// Statement 1 succeeds and becomes the restore point for statement 2.
					require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName, 99, op))
					require.NoError(t, s.CommitOffsetReset(ctx, 0, op))
					key := privateResetKey{txnID: string(op.Txn().ID), tableID: 0}
					s.mu.Lock()
					first := s.mu.private[key]
					s.mu.Unlock()
					require.NotNil(t, first)
					insert := func(op client.TxnOperator, epoch uint32) uint64 {
						return reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64)
					}
					want := uint64(100)
					if insertAfterFirst {
						require.Equal(t, want, insert(op, 1))
						want++
					}
					stmt1Cols, err := store.GetColumns(ctx, 0, op)
					require.NoError(t, err)

					// Statement 2 installs a replacement, then its statement rollback
					// restores statement 1's durable offset before cache cleanup.
					require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 2, op), 0, def[0].ColName, 499, op))
					s.mu.Lock()
					second := s.mu.private[key]
					registration := s.mu.privateCallbacks[key]
					s.mu.Unlock()
					require.NotSame(t, first, second)
					require.Len(t, registration.previous, 1)
					require.NoError(t, store.ForceSetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName, stmt1Cols[0].Offset, op))
					require.NoError(t, s.DiscardOffsetReset(ctx, 0, op))

					s.mu.Lock()
					require.Same(t, first, s.mu.private[key])
					require.Empty(t, registration.previous)
					require.Equal(t, uint32(1), registration.resetEpoch)
					s.mu.Unlock()
					secondLazy := second.(*lazyPrivateTableCache)
					secondLazy.lifecycle.Lock()
					require.True(t, secondLazy.lifecycle.retired)
					require.True(t, secondLazy.lifecycle.closed)
					secondLazy.lifecycle.Unlock()
					firstLazy := first.(*lazyPrivateTableCache)
					firstLazy.lifecycle.Lock()
					require.False(t, firstLazy.lifecycle.retired)
					firstLazy.lifecycle.Unlock()

					next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, op), 0, def[0].ColName)
					require.NoError(t, err)
					require.Equal(t, want, next)
					require.Equal(t, want, insert(op, 1))
					require.Equal(t, want+1, insert(op, 1))

					switch action {
					case "commit":
						require.NoError(t, op.Commit(ctx))
						require.Equal(t, want+2, insert(nil, 1))
					case "rollback":
						require.NoError(t, op.Rollback(ctx))
						require.Equal(t, uint64(1), insert(nil, 0))
					case "service_close":
						s.Close()
					}
					firstLazy.lifecycle.Lock()
					require.True(t, firstLazy.lifecycle.retired)
					require.True(t, firstLazy.lifecycle.closed)
					firstLazy.lifecycle.Unlock()
					s.mu.Lock()
					_, privateExists := s.mu.private[key]
					_, callbackExists := s.mu.privateCallbacks[key]
					s.mu.Unlock()
					require.False(t, privateExists)
					require.False(t, callbackExists)
				})
			}
		}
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

func TestPrivateResetGenerationsRetireExactlyOnce(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, action := range []string{"statement_commit", "failed_statement", "service_close"} {
			t.Run(action, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				s := NewIncrService("", NewMemStore(), Config{}).(*service)
				if action != "service_close" {
					defer s.Close()
				}
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				key := privateResetKey{txnID: string(op.Txn().ID), tableID: 0}
				first := &countingIncrTableCache{}
				second := &countingIncrTableCache{}
				require.NoError(t, s.installPrivateReset(WithAutoIncrementEpoch(ctx, 1, op), 0, op, first))
				require.NoError(t, s.installPrivateReset(WithAutoIncrementEpoch(ctx, 2, op), 0, op, second))
				s.mu.Lock()
				require.Same(t, second, s.mu.private[key])
				require.Len(t, s.mu.privateCallbacks[key].previous, 1)
				require.Same(t, first, s.mu.privateCallbacks[key].previous[0].cache)
				s.mu.Unlock()

				switch action {

				case "statement_commit":
					require.NoError(t, s.CommitOffsetReset(ctx, 0, op))
					require.Equal(t, int64(1), first.retires.Load())
					require.Zero(t, second.retires.Load())
					require.NoError(t, op.Rollback(ctx))
				case "failed_statement":
					require.NoError(t, s.DiscardOffsetReset(ctx, 0, op))
					require.Equal(t, int64(1), second.retires.Load())
					require.Zero(t, first.retires.Load())
					require.NoError(t, op.Rollback(ctx))
				case "service_close":
					s.Close()
				}
				for _, cache := range []*countingIncrTableCache{first, second} {
					require.Equal(t, int64(1), cache.retires.Load())
					require.Equal(t, int64(1), cache.closes.Load())
				}
			})
		}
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

func TestColdBuilderFencedAfterDeleteCleanup(t *testing.T) {
	s := NewIncrService("", NewMemStore(), Config{}).(*service)
	defer s.Close()
	// A builder has read the old table. Complete the drop and sweep the
	// marker before checking whether its reservation may be published.
	s.mu.Lock()
	defer s.mu.Unlock()
	key := cacheBuildKey{tableID: 42, generation: s.mu.generation[42]}
	s.startGenerationBuildLocked(42)
	s.mu.deletes["drop"] = []deleteCtx{{tableID: 42}}
	s.handleDeletesLocked(txn.TxnMeta{ID: []byte("drop"), Status: txn.TxnStatus_Committed})
	delete(s.mu.destroyed, 42)
	_, err := s.checkBuildLocked(t.Context(), key)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
	s.finishGenerationBuildLocked(42)
	require.Empty(t, s.mu.generation)
	require.Empty(t, s.mu.generationBuilds)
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

func TestSetOffsetsBuildsOneReplacementForAllColumns(t *testing.T) {
	runServiceTests(t, 1, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		cols := []AutoColumn{
			{ColName: "a", ColIndex: 0, Step: 1},
			{ColName: "b", ColIndex: 1, Step: 1},
		}
		require.NoError(t, s.Create(ctx, 7, cols, ops[0]))
		require.NoError(t, s.SetOffsets(ctx, 7, []AutoColumnOffset{
			{ColName: "a", Offset: 49},
			{ColName: "b", Offset: 49},
		}, ops[0]))
		s.mu.Lock()
		cache := s.mu.tables[7].(*tableCache)
		s.mu.Unlock()
		cache.mu.RLock()
		require.Equal(t, uint64(50), cache.mu.cols["a"].ranges.current())
		require.Equal(t, uint64(50), cache.mu.cols["b"].ranges.current())
		cache.mu.RUnlock()
		require.NoError(t, ops[0].Rollback(ctx))
	})
}

func TestRenameColumnKeepsResidentAllocatorIdentity(t *testing.T) {
	runServiceTests(t, 1, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		cols := []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}
		require.NoError(t, s.Create(ctx, 8, cols, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		require.NoError(t, s.RenameColumn(ctx, 8, "id", "new_id", 0, nil))
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err := s.InsertValues(ctx, 8, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](input)[0])
	})
}

func TestRenameColumnRepeatedRollbackRestoresResidentCache(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		cols := []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}
		require.NoError(t, s.Create(ctx, 18, cols, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		require.NoError(t, s.RenameColumn(ctx, 18, "ID", "a", 0, ops[1]))
		require.NoError(t, s.RenameColumn(ctx, 18, "A", "b", 0, ops[1]))
		require.NoError(t, ops[1].Rollback(ctx))
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err := s.InsertValues(ctx, 18, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](input)[0])
		value, err := s.CurrentValue(ctx, 18, "ID")
		require.NoError(t, err)
		require.Equal(t, uint64(2), value)
	})
}

func TestRenameColumnNormalizesUnicodeLookup(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		sCold := ss[1]
		require.NoError(t, s.Create(ctx, 19, []AutoColumn{{ColName: "İD", ColIndex: 0, Step: 1}}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		require.NoError(t, s.RenameColumn(ctx, 19, "İD", "NewİD", 0, nil))

		// Resident tableCache.currentValue must match Unicode İ case-insensitively.
		next, err := s.CurrentValue(ctx, 19, "NEWİD")
		require.NoError(t, err)
		require.Equal(t, uint64(1), next)

		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 19, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](input)[0])
		_, err = s.GetLastAllocateTS(ctx, 19, 0, nil, "NEWİD")
		require.NoError(t, err)

		// Cold service CurrentValue (nextColumnValue) must also match Unicode İ.
		coldNext, err := sCold.CurrentValue(ctx, 19, "NEWİD")
		require.NoError(t, err)
		require.Greater(t, coldNext, uint64(1))
		require.Equal(t, uint64(50), nextColumnValue([]AutoColumn{{ColName: "NewİD", Offset: 49, Step: 1}}, "NEWİD"))
		require.Equal(t, uint64(50), nextColumnValue([]AutoColumn{{ColName: "newid", Offset: 49, Step: 1}}, "NEWİD"))
	})
}

func TestRenameColumnTransactionalIsolationConcurrencyAndCommit(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		require.NoError(t, s.Create(ctx, 21, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))

		// Stage chained renames in an uncommitted transaction.
		require.NoError(t, s.RenameColumn(ctx, 21, "ID", "a", 0, ops[1]))
		require.NoError(t, s.RenameColumn(ctx, 21, "A", "b", 0, ops[1]))

		// Concurrent snapshot readers MUST still observe the committed name "id"
		// and NEVER observe uncommitted "a" or "b".
		got, err := s.CurrentValue(ctx, 21, "id")
		require.NoError(t, err)
		require.Equal(t, uint64(1), got)
		gotNew, err := s.CurrentValue(ctx, 21, "b")
		require.NoError(t, err)
		require.Zero(t, gotNew)
		_, err = s.GetLastAllocateTS(ctx, 21, 0, nil, "id")
		require.NoError(t, err)
		_, err = s.GetLastAllocateTS(ctx, 21, 0, nil, "b")
		require.Error(t, err)

		// Same-txn operations observe "b" and reject stale "id"/"a".
		txnCtx := WithAutoIncrementEpoch(ctx, 0, ops[1])
		sameNext, err := s.CurrentValue(txnCtx, 21, "B")
		require.NoError(t, err)
		require.Equal(t, uint64(1), sameNext)
		oldNext, err := s.CurrentValue(txnCtx, 21, "id")
		require.NoError(t, err)
		require.Zero(t, oldNext)
		_, err = s.GetLastAllocateTS(ctx, 21, 0, ops[1], "b")
		require.NoError(t, err)
		_, err = s.GetLastAllocateTS(ctx, 21, 0, ops[1], "id")
		require.Error(t, err)

		// Hammer concurrent readers and AlterCopyOffset while committing the rename.
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
						_, _ = s.CurrentValue(ctx, 21, "id")
						_, _ = s.CurrentValue(ctx, 21, "b")
						_, _ = s.GetLastAllocateTS(ctx, 21, 0, nil, "id")
						_, _ = s.GetLastAllocateTS(ctx, 21, 0, nil, "b")
						_ = AlterCopyOffset(s, 21, 0, 0, 10000, nil)
					}
				}
			}()
		}
		require.NoError(t, ops[1].Commit(ctx))
		close(stop)
		wg.Wait()

		// After commit, resident cache carries the preserved range under "b".
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		_, err = s.InsertValues(ctx, 21, 0, nil, []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(1), vector.MustFixedColWithTypeCheck[uint64](input)[0])
		afterNext, err := s.CurrentValue(ctx, 21, "b")
		require.NoError(t, err)
		require.Equal(t, uint64(2), afterNext)
		_, err = s.GetLastAllocateTS(ctx, 21, 0, nil, "b")
		require.NoError(t, err)
	})
}

func TestRenameColumnSameTxnInsertAndCommit(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		require.NoError(t, s.Create(ctx, 22, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))

		require.NoError(t, s.RenameColumn(ctx, 22, "id", "a", 0, ops[1]))
		input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last, err := s.InsertValues(ctx, 22, 0, ops[1], []*vector.Vector{input}, 1, 0)
		require.NoError(t, err)
		require.Greater(t, last.Last, uint64(0))
		require.NoError(t, ops[1].Commit(ctx))

		// Post-commit insert continues monotonically from the promoted private suffix.
		input2 := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
		last2, err := s.InsertValues(ctx, 22, 0, nil, []*vector.Vector{input2}, 1, 0)
		require.NoError(t, err)
		require.Equal(t, last.Last+1, last2.Last)
		_, err = s.GetLastAllocateTS(ctx, 22, 0, nil, "a")
		require.NoError(t, err)
	})
}

func TestRenameColumnLazyPrivateTableCacheRepeatedRenameRollback(t *testing.T) {
	for _, buildBeforeRename := range []bool{false, true} {
		name := "unbuilt"
		if buildBeforeRename {
			name = "built"
		}
		t.Run(name, func(t *testing.T) {
			client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				op0, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				op1, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)

				require.NoError(t, s.Create(ctx, 23, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op0))
				require.NoError(t, op0.Commit(ctx))

				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op1), 23, "id", 49, op1))
				if buildBeforeRename {
					input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
					got, err := s.InsertValues(ctx, 23, 1, op1, []*vector.Vector{input}, 1, 0)
					require.NoError(t, err)
					require.Equal(t, uint64(50), got.Last)
				}

				// Concurrently read lazyPrivateTableCache while applying repeated renames.
				stop := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					txnCtx := WithAutoIncrementEpoch(ctx, 1, op1)
					for {
						select {
						case <-stop:
							return
						default:
							_, _ = s.CurrentValue(txnCtx, 23, "id")
							_, _ = s.CurrentValue(txnCtx, 23, "a")
							_, _ = s.CurrentValue(txnCtx, 23, "b")
							_, _ = s.CurrentValue(ctx, 23, "id")
						}
					}
				}()

				require.NoError(t, s.RenameColumn(ctx, 23, "id", "a", 0, op1))
				require.NoError(t, s.RenameColumn(ctx, 23, "a", "b", 0, op1))
				close(stop)
				wg.Wait()

				// Same-txn sees renamed private column "b"; concurrent reader sees resident "id".
				txnCtx := WithAutoIncrementEpoch(ctx, 1, op1)
				wantSame := uint64(50)
				if buildBeforeRename {
					wantSame = 51
				}
				sameVal, err := s.CurrentValue(txnCtx, 23, "b")
				require.NoError(t, err)
				require.Equal(t, wantSame, sameVal)
				resVal, err := s.CurrentValue(ctx, 23, "id")
				require.NoError(t, err)
				require.Equal(t, uint64(1), resVal)

				// Rollback must drop private state while leaving resident cache untouched.
				require.NoError(t, op1.Rollback(ctx))
				input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
				got, err := s.InsertValues(ctx, 23, 0, nil, []*vector.Vector{input}, 1, 0)
				require.NoError(t, err)
				require.Equal(t, uint64(1), got.Last)
				next, err := s.CurrentValue(ctx, 23, "id")
				require.NoError(t, err)
				require.Equal(t, uint64(2), next)
			})
		})
	}
}

type panickingCallbackTxnOp struct {
	client.TxnOperator
	panicOnCall int
	calls       int
}

func (p *panickingCallbackTxnOp) AppendEventCallback(event client.EventType, cbs ...client.TxnEventCallback) {
	p.calls++
	if p.calls == p.panicOnCall {
		panic("closed txn callback registration")
	}
	p.TxnOperator.AppendEventCallback(event, cbs...)
}

func TestRenameColumnCallbackPanicDoesNotLeakState(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		require.NoError(t, s.Create(ctx, 24, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))

		// Call #1 is memStore's transaction map registration; call #2 is
		// service.appendRenameColumnCallback which must recover cleanly.
		badOp := &panickingCallbackTxnOp{TxnOperator: ops[1], panicOnCall: 2}
		err := s.RenameColumn(ctx, 24, "id", "a", 0, badOp)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		require.Equal(t, 2, badOp.calls)

		s.mu.Lock()
		leaked := len(s.mu.renameStates)
		leakedBuilds := len(s.mu.generationBuilds)
		leakedGens := len(s.mu.generation)
		s.mu.Unlock()
		require.Zero(t, leaked)
		require.Zero(t, leakedBuilds)
		require.Zero(t, leakedGens)
		require.NoError(t, ops[1].Rollback(ctx))
	})
}

func TestRenameColumnPostCommitColdBuildNotEvicted(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		require.NoError(t, s.Create(ctx, 25, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		// Evict cache before rename so we simulate a cold table.
		require.NoError(t, s.Reload(ctx, 25))

		require.NoError(t, s.RenameColumn(ctx, 25, "id", "k", 0, ops[1]))
		// Pre-install a cache that already carries the post-rename name "k" as if
		// a concurrent reader cold-loaded after TN commit before ClosedEvent ran.
		fresh, err := newTableCache(ctx, s.sid, 25, 0, []AutoColumn{{TableID: 25, ColName: "k", ColIndex: 0, Step: 1}}, s.cfg, s.allocator, ops[1], false)
		require.NoError(t, err)
		fresh.commit()
		s.mu.Lock()
		s.mu.tables[25] = fresh
		s.mu.Unlock()

		require.NoError(t, ops[1].Commit(ctx))
		s.mu.Lock()
		cur := s.mu.tables[25]
		s.mu.Unlock()
		require.Same(t, fresh, cur, "already-renamed post-commit cache must not be evicted")
	})
}

type delayedRenameStore struct {
	IncrValueStore

	mu           sync.Mutex
	delayTxnID   string
	published    chan struct{}
	resume       chan struct{}
	hookAttached bool
}

func (s *delayedRenameStore) delayTxn(op client.TxnOperator) (<-chan struct{}, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delayTxnID = string(op.Txn().ID)
	s.published = make(chan struct{})
	s.resume = make(chan struct{})
	s.hookAttached = false
	resume := sync.OnceFunc(func() { close(s.resume) })
	return s.published, resume
}

func (s *delayedRenameStore) attachDelayHook(txnOp client.TxnOperator) {
	if txnOp == nil {
		return
	}
	s.mu.Lock()
	attach := !s.hookAttached && string(txnOp.Txn().ID) == s.delayTxnID
	published := s.published
	resume := s.resume
	if attach {
		s.hookAttached = true
	}
	s.mu.Unlock()
	if attach {
		txnOp.AppendEventCallback(client.ClosedEvent, client.NewTxnEventCallback(
			func(ctx context.Context, _ client.TxnOperator, event client.TxnEvent, _ any) error {
				if event.Committed() {
					close(published)
					select {
					case <-resume:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}))
	}
}

func (s *delayedRenameStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	if err := s.IncrValueStore.ForceSetOffset(ctx, tableID, colName, offset, txnOp); err != nil {
		return err
	}
	s.attachDelayHook(txnOp)
	return nil
}

func (s *delayedRenameStore) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txnOp client.TxnOperator,
) error {
	renamer, ok := s.IncrValueStore.(autoColumnRenamer)
	if !ok {
		return moerr.NewNotSupported(ctx, "auto-increment store cannot reconcile column rename")
	}
	if err := renamer.RenameColumn(ctx, tableID, oldName, newName, colIndex, txnOp); err != nil {
		return err
	}
	s.attachDelayHook(txnOp)
	return nil
}

// postAllocateBlockingStore pauses after the underlying store.Allocate succeeds,
// simulating a pre-commit cold build that has already read and reserved its
// block and is preempted immediately before buildCommittedTableCache publishes.
type postAllocateBlockingStore struct {
	IncrValueStore

	mu      sync.Mutex
	block   bool
	started chan struct{}
	release chan struct{}
}

func (s *postAllocateBlockingStore) blockNext() (<-chan struct{}, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.block = true
	s.started = make(chan struct{})
	s.release = make(chan struct{})
	release := s.release
	return s.started, sync.OnceFunc(func() { close(release) })
}

func (s *postAllocateBlockingStore) Allocate(
	ctx context.Context,
	tableID uint64,
	col string,
	count int,
	txnOp client.TxnOperator,
) (uint64, uint64, timestamp.Timestamp, error) {
	from, to, ts, err := s.IncrValueStore.Allocate(ctx, tableID, col, count, txnOp)
	if err != nil {
		return from, to, ts, err
	}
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
		if cause := context.Cause(ctx); cause != nil {
			return 0, 0, timestamp.Timestamp{}, cause
		}
	}
	return from, to, ts, nil
}

func (s *postAllocateBlockingStore) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txnOp client.TxnOperator,
) error {
	renamer, ok := s.IncrValueStore.(autoColumnRenamer)
	if !ok {
		return moerr.NewNotSupported(ctx, "auto-increment store cannot reconcile column rename")
	}
	return renamer.RenameColumn(ctx, tableID, oldName, newName, colIndex, txnOp)
}

func insertOneUint64(
	ctx context.Context,
	s *service,
	tableID uint64,
	epoch uint32,
	op client.TxnOperator,
) (uint64, error) {
	input := newTestVector[uint64](1, types.New(types.T_uint64, 0, 0), nil, nil)
	ids, err := s.InsertValues(ctx, tableID, epoch, op, []*vector.Vector{input}, 1, 0)
	return ids.Last, err
}

func assertNoRenameLifecycleLeaks(t *testing.T, s *service) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Empty(t, s.mu.renameStates)
	require.Empty(t, s.mu.generationBuilds)
	require.Empty(t, s.mu.generation)
	require.Empty(t, s.mu.private)
	require.Empty(t, s.mu.privateCallbacks)
}

func TestRenameClosePreservesSuccessorAutoIncrementReset(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name            string
			successorInsert bool
		}{
			{"published_successor_cache", true},
			{"alter_only_successor_without_insert", false},
		} {
			t.Run(tt.name, func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := &delayedRenameStore{IncrValueStore: NewMemStore()}
				s := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
				defer s.Close()

				op0, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				require.NoError(t, s.Create(ctx, 30, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op0))
				require.NoError(t, op0.Commit(ctx))
				v0, err := insertOneUint64(ctx, s, 30, 0, nil)
				require.NoError(t, err)
				require.Equal(t, uint64(1), v0)

				// Txn A: RENAME id->id2 + INSERT at epoch=0, delayed before renameColumnClosed.
				opA, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opA.Rollback(ctx)
				published, resume := store.delayTxn(opA)
				defer resume()
				require.NoError(t, s.RenameColumn(ctx, 30, "id", "id2", 0, opA))
				vA, err := insertOneUint64(ctx, s, 30, 0, opA)
				require.NoError(t, err)
				require.Equal(t, uint64(1001), vA)

				committedA := make(chan error, 1)
				go func() { committedA <- opA.Commit(ctx) }()
				select {
				case <-published:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

				// Txn B: successor AUTO_INCREMENT = 5000 (epoch=1) commits before Txn A closes.
				opB, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opB.Rollback(ctx)
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, opB), 30, "id2", 4999, opB))
				if tt.successorInsert {
					vB, err := insertOneUint64(ctx, s, 30, 1, opB)
					require.NoError(t, err)
					require.Equal(t, uint64(5000), vB)
				}
				require.NoError(t, opB.Commit(ctx))
				successor := s.getTableCache(30)
				if tt.successorInsert {
					require.NotNil(t, successor)
					require.Equal(t, uint32(1), successor.epoch())
				} else {
					require.Nil(t, successor)
				}

				// Release delayed Txn A ClosedEvent; it must NOT regress s.mu.tables[30] to epoch 0.
				resume()
				require.NoError(t, <-committedA)

				if tt.successorInsert {
					require.Same(t, successor, s.getTableCache(30))
					require.Equal(t, uint32(1), s.getTableCache(30).epoch())
					_, err = insertOneUint64(ctx, s, 30, 0, nil)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
					curVal, err := s.CurrentValue(ctx, 30, "id2")
					require.NoError(t, err)
					require.Equal(t, uint64(5001), curVal)
					nextVal, err := insertOneUint64(ctx, s, 30, 1, nil)
					require.NoError(t, err)
					require.Equal(t, uint64(5001), nextVal)
				} else {
					require.Nil(t, s.getTableCache(30))
					nextVal, err := insertOneUint64(ctx, s, 30, 1, nil)
					require.NoError(t, err)
					require.Equal(t, uint64(5000), nextVal)
				}
				assertNoRenameLifecycleLeaks(t, s)
			})
		}
	})
}

func TestRenameCloseDoesNotPoisonSuccessorRename(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name            string
			successorInsert bool
		}{
			{"successor_rename_only", false},
			{"successor_rename_with_insert", true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := &delayedRenameStore{IncrValueStore: NewMemStore()}
				s := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
				defer s.Close()

				op0, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				require.NoError(t, s.Create(ctx, 31, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op0))
				require.NoError(t, op0.Commit(ctx))
				v0, err := insertOneUint64(ctx, s, 31, 0, nil)
				require.NoError(t, err)
				require.Equal(t, uint64(1), v0)

				// Txn A: RENAME id->id2 + INSERT at epoch=0, delayed before renameColumnClosed.
				opA, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opA.Rollback(ctx)
				published, resume := store.delayTxn(opA)
				defer resume()
				require.NoError(t, s.RenameColumn(ctx, 31, "id", "id2", 0, opA))
				vA, err := insertOneUint64(ctx, s, 31, 0, opA)
				require.NoError(t, err)
				require.Equal(t, uint64(1001), vA)

				committedA := make(chan error, 1)
				go func() { committedA <- opA.Commit(ctx) }()
				select {
				case <-published:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

				// Txn B: successor RENAME id2->id3 (same epoch=0) commits and closes first.
				opB, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opB.Rollback(ctx)
				require.NoError(t, s.RenameColumn(ctx, 31, "id2", "id3", 0, opB))
				if tt.successorInsert {
					vB, err := insertOneUint64(ctx, s, 31, 0, opB)
					require.NoError(t, err)
					require.Equal(t, uint64(2001), vB)
				}
				require.NoError(t, opB.Commit(ctx))
				successor := s.getTableCache(31)

				// Release delayed Txn A ClosedEvent; it must NOT install stale "id2".
				resume()
				require.NoError(t, <-committedA)

				if tt.successorInsert {
					require.NotNil(t, successor)
					require.Same(t, successor, s.getTableCache(31))
				}
				_, err = s.GetLastAllocateTS(ctx, 31, 0, nil, "id3")
				require.NoError(t, err)
				_, err = s.GetLastAllocateTS(ctx, 31, 0, nil, "id2")
				require.Error(t, err)
				curVal, err := s.CurrentValue(ctx, 31, "id3")
				require.NoError(t, err)
				require.Greater(t, curVal, uint64(2000))
				staleVal, err := s.CurrentValue(ctx, 31, "id2")
				require.NoError(t, err)
				require.Zero(t, staleVal)
				nextVal, err := insertOneUint64(ctx, s, 31, 0, nil)
				require.NoError(t, err)
				if tt.successorInsert {
					require.Equal(t, uint64(2002), nextVal)
				} else {
					require.Equal(t, uint64(2001), nextVal)
				}
				assertNoRenameLifecycleLeaks(t, s)
			})
		}
	})
}

func TestRenameCloseDoesNotJumpBackwardsAfterColdPostCommitInsert(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := &delayedRenameStore{IncrValueStore: NewMemStore()}
		s := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
		defer s.Close()

		// Create the table directly in the store so it starts cold at offset 0 (baseCache == nil).
		require.NoError(t, store.Create(ctx, 32, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, nil))
		require.Nil(t, s.getTableCache(32))

		// Txn A: RENAME id->id2 + INSERT reserves [1, 1001), issues 1, holds [2, 1001).
		opA, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer opA.Rollback(ctx)
		published, resume := store.delayTxn(opA)
		defer resume()
		require.NoError(t, s.RenameColumn(ctx, 32, "id", "id2", 0, opA))
		vA, err := insertOneUint64(ctx, s, 32, 0, opA)
		require.NoError(t, err)
		require.Equal(t, uint64(1), vA)

		committedA := make(chan error, 1)
		go func() { committedA <- opA.Commit(ctx) }()
		select {
		case <-published:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		// Txn B runs a cold post-commit INSERT before Txn A's ClosedEvent runs,
		// reserving [1001, 2001) and issuing 1001.
		vB, err := insertOneUint64(ctx, s, 32, 0, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(1001), vB)
		coldCache := s.getTableCache(32)
		require.NotNil(t, coldCache)

		// Release delayed Txn A ClosedEvent; it must NOT replace [1002, 2001) with [2, 1001).
		resume()
		require.NoError(t, <-committedA)

		require.Same(t, coldCache, s.getTableCache(32))
		nextVal, err := insertOneUint64(ctx, s, 32, 0, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(1002), nextVal)
		curVal, err := s.CurrentValue(ctx, 32, "id2")
		require.NoError(t, err)
		require.Equal(t, uint64(1003), curVal)
		_, err = s.GetLastAllocateTS(ctx, 32, 0, nil, "id2")
		require.NoError(t, err)
		assertNoRenameLifecycleLeaks(t, s)
	})
}

func TestPeerRenameEpochRebuildsWarmCache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, concurrentReaders := range []bool{false, true} {
			for _, aba := range []bool{false, true} {
				name := fmt.Sprintf("concurrent_readers=%t/aba=%t", concurrentReaders, aba)
				t.Run(name, func(t *testing.T) {
					defer leaktest.AfterTest(t)()
					ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
					defer cancel()
					store := NewMemStore()
					// Keep the initial range warm without an in-flight refill at rename.
					cfg := Config{CountPerAllocate: 3, LowCapacity: 1}
					cn1 := NewIncrService("", store, cfg).(*service)
					defer cn1.Close()
					cn2 := NewIncrService("", store, cfg).(*service)

					defer cn2.Close()
					const tableID = uint64(0)
					def := []AutoColumn{{TableID: tableID, ColName: "id", ColIndex: 0, Step: 1}}
					require.NoError(t, store.Create(ctx, tableID, def, nil))

					// CN2 retains its epoch-7 "id" cache; CN1 never calls Reload on it.
					require.Equal(t, uint64(1), reviewInsertID[int64](t, ctx, cn2, nil, 7, types.T_int64))
					warm := cn2.getTableCache(tableID).(*tableCache)
					require.NotNil(t, warm.getColumnCache("id"))
					epoch := uint32(8)
					rename := func(oldName, newName string) {
						op, err := tc.New(ctx, timestamp.Timestamp{})
						require.NoError(t, err)
						require.NoError(t, cn1.RenameColumn(WithAutoIncrementEpoch(ctx, epoch, op), tableID, oldName, newName, 0, op))
						require.NoError(t, op.Commit(ctx))
						epoch++
					}
					rename("id", "id2")
					target, stale := "id2", "id"
					if aba {
						rename("id2", "id")
						target, stale = "id", "id2"
					}
					epoch--
					require.Equal(t, uint32(7), cn2.getTableCache(tableID).epoch())

					if concurrentReaders {
						// GetLastAllocateTS and CurrentValue race the same cold rebuild.
						var wg sync.WaitGroup
						errs := make(chan error, 2)
						wg.Add(2)
						go func() {
							defer wg.Done()
							_, err := cn2.GetLastAllocateTS(ctx, tableID, epoch, nil, target)
							errs <- err
						}()
						go func() {
							defer wg.Done()
							value, err := cn2.CurrentValue(WithAutoIncrementEpoch(ctx, epoch, nil), tableID, target)
							if err == nil && value < 4 {
								err = fmt.Errorf("stale current value %d for %q", value, target)
							}
							errs <- err
						}()
						wg.Wait()
						close(errs)
						for err := range errs {
							require.NoError(t, err)
						}
					}

					// The successor epoch must abandon IDs 2 and 3, then consume the
					// rebuilt range and refill against the renamed allocator row.
					for id := uint64(4); id <= 7; id++ {
						require.Equal(t, id, reviewInsertID[int64](t, ctx, cn2, nil, epoch, types.T_int64))
					}
					next, err := cn2.CurrentValue(WithAutoIncrementEpoch(ctx, epoch, nil), tableID, target)
					require.NoError(t, err)
					require.Equal(t, uint64(8), next)
					_, err = cn2.GetLastAllocateTS(ctx, tableID, epoch, nil, target)
					require.NoError(t, err)
					_, err = cn2.GetLastAllocateTS(ctx, tableID, epoch, nil, stale)
					require.Error(t, err)
					cached := cn2.getTableCache(tableID).(*tableCache)
					require.Equal(t, epoch, cached.epoch())
					require.NotNil(t, cached.getColumnCache(target))
					require.Nil(t, cached.getColumnCache(stale))
					assertNoRenameLifecycleLeaks(t, cn1)
					assertNoRenameLifecycleLeaks(t, cn2)
				})
			}
		}
	})
}

func TestRenameCloseWithoutPrivateDoesNotRevertSuccessorRenameBack(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name      string
			bumpEpoch bool
		}{
			{"same_epoch_rename_back", false},
			{"successor_rename_back_with_epoch_reset", true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := &delayedRenameStore{IncrValueStore: NewMemStore()}
				s := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
				defer s.Close()

				op0, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				require.NoError(t, s.Create(ctx, 33, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op0))
				require.NoError(t, op0.Commit(ctx))
				v0, err := insertOneUint64(ctx, s, 33, 0, nil)
				require.NoError(t, err)
				require.Equal(t, uint64(1), v0)

				// Txn A: RENAME id->id2 ONLY (private == nil), delayed before renameColumnClosed.
				opA, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opA.Rollback(ctx)
				published, resume := store.delayTxn(opA)
				defer resume()
				require.NoError(t, s.RenameColumn(WithAutoIncrementEpoch(ctx, 0, opA), 33, "id", "id2", 0, opA))

				committedA := make(chan error, 1)
				go func() { committedA <- opA.Commit(ctx) }()
				select {
				case <-published:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

				// Txn B: successor RENAME id2->id (and optional AUTO_INCREMENT reset to epoch=1).
				opB, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opB.Rollback(ctx)
				require.NoError(t, s.RenameColumn(WithAutoIncrementEpoch(ctx, 0, opB), 33, "id2", "id", 0, opB))
				if tt.bumpEpoch {
					require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, opB), 33, "id", 4999, opB))
					vB, err := insertOneUint64(ctx, s, 33, 1, opB)
					require.NoError(t, err)
					require.Equal(t, uint64(5000), vB)
				}
				require.NoError(t, opB.Commit(ctx))
				successor := s.getTableCache(33)

				// Release delayed Txn A ClosedEvent; it must NOT rename live "id" back to "id2".
				resume()
				require.NoError(t, <-committedA)

				wantEpoch := uint32(0)
				if tt.bumpEpoch {
					wantEpoch = 1
					require.NotNil(t, successor)
					require.Same(t, successor, s.getTableCache(33))
				}
				_, err = s.GetLastAllocateTS(ctx, 33, wantEpoch, nil, "id")
				require.NoError(t, err)
				_, err = s.GetLastAllocateTS(ctx, 33, wantEpoch, nil, "id2")
				require.Error(t, err)
				curVal, err := s.CurrentValue(ctx, 33, "id")
				require.NoError(t, err)
				staleVal, err := s.CurrentValue(ctx, 33, "id2")
				require.NoError(t, err)
				require.Zero(t, staleVal)
				nextVal, err := insertOneUint64(ctx, s, 33, wantEpoch, nil)
				require.NoError(t, err)
				if tt.bumpEpoch {
					require.Equal(t, uint64(5001), curVal)
					require.Equal(t, uint64(5001), nextVal)
				} else {
					require.Greater(t, curVal, uint64(1))
					require.Greater(t, nextVal, uint64(1))
				}
				assertNoRenameLifecycleLeaks(t, s)
			})
		}
	})
}

func TestAcquirePrivateRenameCacheDoesNotRepopulateAfterInstallPrivateReset(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, blockInAllocate := range []bool{false, true} {
			name := "blocked_in_get_columns"
			if blockInAllocate {
				name = "blocked_in_allocate"
			}
			t.Run(name, func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				getColBlocker := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
				allocBlocker := &blockingAllocateStore{IncrValueStore: getColBlocker}
				s := NewIncrService("", allocBlocker, Config{CountPerAllocate: 1000}).(*service)
				defer s.Close()

				op0, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				require.NoError(t, s.Create(ctx, 34, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op0))
				require.NoError(t, op0.Commit(ctx))
				v0, err := insertOneUint64(ctx, s, 34, 0, nil)
				require.NoError(t, err)
				require.Equal(t, uint64(1), v0)

				op1, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op1.Rollback(ctx)
				require.NoError(t, s.RenameColumn(ctx, 34, "id", "id2", 0, op1))

				// Block the leader acquirePrivateRenameCacheLocked build either in
				// store.GetColumns (pre-reserve) or in store.Allocate (post-reserve).
				var started <-chan struct{}
				var unblock func()
				if blockInAllocate {
					started, unblock = allocBlocker.blockNext()
				} else {
					var release chan<- struct{}
					started, release = getColBlocker.blockNext()
					unblock = sync.OnceFunc(func() { close(release) })
				}
				defer unblock()

				leaderErr := make(chan error, 1)
				go func() {
					_, err := insertOneUint64(ctx, s, 34, 0, op1)
					leaderErr <- err
				}()
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

				// Attach a concurrent waiter on rs.build to exercise the waiter guard path too.
				waiterCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
				waiterErr := make(chan error, 1)
				go func() {
					_, err := insertOneUint64(waiterCtx, s, 34, 0, op1)
					waiterErr <- err
				}()
				select {
				case <-waiterCtx.observed:
				case err := <-waiterErr:
					t.Fatalf("waiter returned before build completed: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

				// While the pre-reset rename cache build is in flight, installPrivateReset takes ownership.
				if blockInAllocate {
					// ownerGate serializes SetOffset's forceSetOffset behind an active owner
					// Allocate, so install the private reset directly to test the post-reserve
					// publish window where newTableCache returns after installPrivateReset ran.
					placeholder := newLazyPrivateTableCache(34, []AutoColumn{{TableID: 34, ColName: "id2", ColIndex: 0, Offset: 4999, Step: 1}},
						func(buildCtx context.Context, buildCols []AutoColumn) (incrTableCache, error) {
							return nil, moerr.NewTxnNeedRetryWithDefChanged(buildCtx)
						})
					require.NoError(t, s.installPrivateReset(WithAutoIncrementEpoch(ctx, 1, op1), 34, op1, placeholder))
				} else {
					require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op1), 34, "id2", 4999, op1))
				}

				// Unblock the in-flight rename cache build; neither leader nor waiter may repopulate rs.private.
				unblock()
				err = <-leaderErr
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				err = <-waiterErr
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)

				rkey := privateResetKey{txnID: string(op1.Txn().ID), tableID: 34}
				s.mu.Lock()
				rs := s.mu.renameStates[rkey]
				var rsPrivate incrTableCache
				if rs != nil {
					rsPrivate = rs.private
				}
				privReset := s.mu.private[rkey]
				s.mu.Unlock()
				require.Nil(t, rsPrivate, "in-flight rename build must not repopulate rs.private after installPrivateReset")
				require.NotNil(t, privReset)

				if blockInAllocate {
					// Now that ownerGate is free, run full SetOffset to install the real reset cache.
					require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op1), 34, "id2", 4999, op1))
				}

				// Same-txn insert uses the reset cache at epoch 1 and commit promotes it (not pre-reset cache).
				v1, err := insertOneUint64(ctx, s, 34, 1, op1)
				require.NoError(t, err)
				require.Equal(t, uint64(5000), v1)
				require.NoError(t, op1.Commit(ctx))

				promoted := s.getTableCache(34)
				require.NotNil(t, promoted)
				require.Equal(t, uint32(1), promoted.epoch())
				nextVal, err := insertOneUint64(ctx, s, 34, 1, nil)
				require.NoError(t, err)
				require.Equal(t, v1+1, nextVal)
				curVal, err := s.CurrentValue(ctx, 34, "id2")
				require.NoError(t, err)
				require.Equal(t, v1+2, curVal)
				_, err = s.GetLastAllocateTS(ctx, 34, 1, nil, "id2")
				require.NoError(t, err)
				assertNoRenameLifecycleLeaks(t, s)
			})
		}
	})
}

type observableCheckpointWorkspace struct {
	*statementTestWorkspace
	mu         sync.Mutex
	onRegister func()
}

func (w *observableCheckpointWorkspace) RegisterStatementRollback(key any, capture func() func()) {
	w.statementTestWorkspace.RegisterStatementRollback(key, capture)
	w.mu.Lock()
	fn := w.onRegister
	w.onRegister = nil
	w.mu.Unlock()
	if fn != nil {
		fn()
	}
}

type observableCheckpointTxn struct {
	*statementTestTxn
	workspace *observableCheckpointWorkspace
}

func (op *observableCheckpointTxn) GetWorkspace() client.Workspace { return op.workspace }

type renameNotifyStore struct {
	*memStore
	mu          sync.Mutex
	afterRename func()
}

func (s *renameNotifyStore) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txnOp client.TxnOperator,
) error {
	err := s.memStore.RenameColumn(ctx, tableID, oldName, newName, colIndex, txnOp)
	s.mu.Lock()
	fn := s.afterRename
	s.afterRename = nil
	s.mu.Unlock()
	if fn != nil {
		fn()
	}
	return err
}

func TestAcquirePrivateRenameCacheWarmConcurrentLifecycle(t *testing.T) {
	type scenario struct {
		caller string
		mode   string
	}
	scenarios := []scenario{
		{caller: "acquire", mode: "close"},
		{caller: "acquire", mode: "reset"},
		{caller: "acquire", mode: "second_rename"},
		{caller: "acquire", mode: "txn_rollback"},
		{caller: "acquire", mode: "statement_rollback"},
		{caller: "get_last_allocate_ts", mode: "close"},
		{caller: "get_last_allocate_ts", mode: "reset"},
		{caller: "get_last_allocate_ts", mode: "second_rename"},
		{caller: "get_last_allocate_ts", mode: "txn_rollback"},
		{caller: "get_last_allocate_ts", mode: "statement_rollback"},
		{caller: "insert_values", mode: "reset"},
		{caller: "insert_values", mode: "second_rename"},
		{caller: "insert_values", mode: "txn_rollback"},
		{caller: "insert_values", mode: "statement_rollback"},
	}

	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, sc := range scenarios {
			t.Run(sc.caller+"/"+sc.mode, func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(
					defines.AttachAccountId(t.Context(), catalog.System_Account),
					10*time.Second,
				)
				defer cancel()

				mem := NewMemStore().(*memStore)
				store := &renameNotifyStore{memStore: mem}
				svc := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
				defer svc.Close()

				rawOp, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				baseWS := &statementTestWorkspace{}
				obsWS := &observableCheckpointWorkspace{statementTestWorkspace: baseWS}
				op := &observableCheckpointTxn{
					statementTestTxn: &statementTestTxn{TxnOperator: rawOp, workspace: baseWS},
					workspace:        obsWS,
				}
				txnClosed := false
				defer func() {
					if !txnClosed {
						_ = op.Rollback(ctx)
					}
				}()

				const tableID, epoch = uint64(40), uint32(2)
				require.NoError(t, store.Create(ctx, tableID, []AutoColumn{
					{TableID: tableID, ColName: "id", ColIndex: 0, Offset: 30, Step: 1},
				}, nil))
				require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, epoch, op), tableID, "id", "k", 0, op))
				baseWS.nextStatement()

				firstVal, err := insertOneUint64(ctx, svc, tableID, epoch, op)
				require.NoError(t, err)
				require.Equal(t, uint64(31), firstVal)

				key := privateResetKey{txnID: string(op.Txn().ID), tableID: tableID}
				svc.mu.Lock()
				rs := svc.mu.renameStates[key]
				require.NotNil(t, rs)
				require.Nil(t, rs.build)
				priv, ok := rs.private.(*tableCache)
				svc.mu.Unlock()
				require.True(t, ok)
				require.NotNil(t, priv)
				cc := priv.getColumnCache("k")
				require.NotNil(t, cc)

				var rollbackStmt func()
				if sc.mode == "statement_rollback" {
					rollbackStmt = op.checkpoint(mem)
					svc.checkpointStatement(tableID, op, false)
				} else {
					baseWS.nextStatement()
				}

				afterCheckpoint := make(chan struct{})
				obsWS.mu.Lock()
				obsWS.onRegister = sync.OnceFunc(func() { close(afterCheckpoint) })
				obsWS.mu.Unlock()

				holdColLock := sc.caller != "acquire" && sc.mode != "second_rename"
				colLocked := false
				unlockCol := func() {
					if colLocked {
						cc.Unlock()
						colLocked = false
					}
				}
				defer unlockCol()

				// Hold priv.lifecycle.Lock so the warm caller enters
				// acquirePrivateRenameCacheLocked, holds svc.mu, and pauses inside
				// priv.acquire() directly before the svc.mu.Unlock() handoff.
				priv.lifecycle.Lock()
				lifecycleLocked := true
				unlockLifecycle := func() {
					if lifecycleLocked {
						priv.lifecycle.Unlock()
						lifecycleLocked = false
					}
				}
				defer unlockLifecycle()

				type acquireResult struct {
					cache incrTableCache
					err   error
				}
				type insertResult struct {
					val uint64
					err error
				}
				acqCh := make(chan acquireResult, 1)
				tsCh := make(chan error, 1)
				insCh := make(chan insertResult, 1)

				var wg sync.WaitGroup
				defer wg.Wait()
				wg.Add(1)
				go func() {
					defer wg.Done()
					switch sc.caller {
					case "acquire":
						c, err := svc.acquireTableCacheForEpoch(ctx, tableID, epoch, op)
						acqCh <- acquireResult{cache: c, err: err}
					case "get_last_allocate_ts":
						_, err := svc.GetLastAllocateTS(ctx, tableID, epoch, op, "k")
						tsCh <- err
					case "insert_values":
						v, err := insertOneUint64(ctx, svc, tableID, epoch, op)
						insCh <- insertResult{val: v, err: err}
					}
				}()

				select {
				case <-afterCheckpoint:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				require.Eventually(t, func() bool {
					if !svc.mu.TryLock() {
						return true
					}
					svc.mu.Unlock()
					return false
				}, 5*time.Second, time.Millisecond)

				// Now that checkpointStatement has finished snapshotting priv and the
				// warm caller is paused inside priv.acquire(), lock cc for modes that
				// detach rs.private under svc.mu before calling priv.retire(). This
				// keeps the caller pinned inside getLastAllocateTS/insertAutoValues
				// until the mutator has detached/replaced rs.private.
				if holdColLock {
					cc.Lock()
					colLocked = true
				}

				var storeRenamed chan struct{}
				if sc.mode == "second_rename" {
					storeRenamed = make(chan struct{})
					store.mu.Lock()
					store.afterRename = sync.OnceFunc(func() { close(storeRenamed) })
					store.mu.Unlock()
				}

				mutStarted := make(chan struct{})
				mutErrCh := make(chan error, 1)
				wg.Add(1)
				go func() {
					defer wg.Done()
					close(mutStarted)
					switch sc.mode {
					case "close":
						svc.Close()
						mutErrCh <- nil
					case "reset":
						mutErrCh <- svc.SetOffset(WithAutoIncrementEpoch(ctx, epoch+1, op), tableID, "k", 499, op)
					case "second_rename":
						mutErrCh <- svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, epoch, epoch+1, op), tableID, "k", "m", 0, op)
					case "txn_rollback":
						mutErrCh <- op.Rollback(ctx)
					case "statement_rollback":
						rollbackStmt()
						mutErrCh <- nil
					}
				}()

				select {
				case <-mutStarted:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if storeRenamed != nil {
					select {
					case <-storeRenamed:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				unlockLifecycle()

				if holdColLock {
					// Observe rs.private detached/replaced under svc.mu while the
					// warm caller still holds its pin and waits on cc.
					require.Eventually(t, func() bool {
						svc.mu.Lock()
						defer svc.mu.Unlock()
						curRS := svc.mu.renameStates[key]
						return curRS == nil || curRS.private != priv
					}, 5*time.Second, time.Millisecond)
					unlockCol()
				}

				mutErr := <-mutErrCh
				require.NoError(t, mutErr)
				if sc.mode == "txn_rollback" {
					txnClosed = true
				}

				var (
					replTable *tableCache
					resetLazy *lazyPrivateTableCache
				)
				svc.mu.Lock()
				switch sc.mode {
				case "reset":
					if curRS := svc.mu.renameStates[key]; curRS != nil {
						require.Nil(t, curRS.private)
					}
					resetLazy, _ = svc.mu.private[key].(*lazyPrivateTableCache)
				case "second_rename", "statement_rollback":
					if curRS := svc.mu.renameStates[key]; curRS != nil {
						replTable, _ = curRS.private.(*tableCache)
					}
				}
				svc.mu.Unlock()

				switch sc.caller {
				case "acquire":
					res := <-acqCh
					require.NoError(t, res.err)
					require.NotNil(t, res.cache)
					require.Same(t, priv, res.cache)

					priv.lifecycle.Lock()
					require.Equal(t, 1, priv.lifecycle.users)
					require.True(t, priv.lifecycle.retired)
					require.False(t, priv.lifecycle.closed)
					priv.lifecycle.Unlock()

					if replTable != nil {
						require.NotSame(t, priv, replTable)
						replTable.lifecycle.Lock()
						require.Zero(t, replTable.lifecycle.users)
						require.False(t, replTable.lifecycle.retired)
						require.False(t, replTable.lifecycle.closed)
						replTable.lifecycle.Unlock()
					}
					if resetLazy != nil {
						resetLazy.lifecycle.Lock()
						require.Zero(t, resetLazy.lifecycle.users)
						require.False(t, resetLazy.lifecycle.retired)
						require.False(t, resetLazy.lifecycle.closed)
						resetLazy.lifecycle.Unlock()
					}

					res.cache.release()

				case "get_last_allocate_ts":
					err := <-tsCh
					if sc.mode == "second_rename" {
						if err != nil {
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
						}
					} else {
						require.NoError(t, err)
					}

				case "insert_values":
					res := <-insCh
					if res.err != nil {
						require.True(t, moerr.IsMoErrCode(res.err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", res.err)
					} else {
						require.Equal(t, uint64(32), res.val)
					}
				}
				wg.Wait()

				priv.lifecycle.Lock()
				require.Zero(t, priv.lifecycle.users)
				require.True(t, priv.lifecycle.retired)
				require.True(t, priv.lifecycle.closed)
				priv.lifecycle.Unlock()

				switch sc.mode {
				case "reset":
					require.NotNil(t, resetLazy)
					resetLazy.lifecycle.Lock()
					require.Zero(t, resetLazy.lifecycle.users)
					require.False(t, resetLazy.lifecycle.retired)
					require.False(t, resetLazy.lifecycle.closed)
					resetLazy.lifecycle.Unlock()

					nextVal, err := insertOneUint64(ctx, svc, tableID, epoch+1, op)
					require.NoError(t, err)
					require.Equal(t, uint64(500), nextVal)
					builtReset := resetLazy.acquireBuiltCache().(*tableCache)
					builtReset.release()

					require.NoError(t, op.Rollback(ctx))
					txnClosed = true
					resetLazy.lifecycle.Lock()
					require.Zero(t, resetLazy.lifecycle.users)
					require.True(t, resetLazy.lifecycle.retired)
					require.True(t, resetLazy.lifecycle.closed)
					resetLazy.lifecycle.Unlock()
					builtReset.lifecycle.Lock()
					require.Zero(t, builtReset.lifecycle.users)
					require.True(t, builtReset.lifecycle.retired)
					require.True(t, builtReset.lifecycle.closed)
					builtReset.lifecycle.Unlock()

				case "second_rename":
					require.NotNil(t, replTable)
					require.NotSame(t, priv, replTable)
					replTable.lifecycle.Lock()
					require.Zero(t, replTable.lifecycle.users)
					require.False(t, replTable.lifecycle.retired)
					require.False(t, replTable.lifecycle.closed)
					replTable.lifecycle.Unlock()

					nextVal, err := insertOneUint64(ctx, svc, tableID, epoch+1, op)
					require.NoError(t, err)
					require.Contains(t, []uint64{32, 33}, nextVal)

					require.NoError(t, op.Rollback(ctx))
					txnClosed = true
					replTable.lifecycle.Lock()
					require.Zero(t, replTable.lifecycle.users)
					require.True(t, replTable.lifecycle.retired)
					require.True(t, replTable.lifecycle.closed)
					replTable.lifecycle.Unlock()

				case "statement_rollback":
					require.NotNil(t, replTable)
					require.NotSame(t, priv, replTable)
					replTable.lifecycle.Lock()
					require.Zero(t, replTable.lifecycle.users)
					require.False(t, replTable.lifecycle.retired)
					require.False(t, replTable.lifecycle.closed)
					replTable.lifecycle.Unlock()

					nextVal, err := insertOneUint64(ctx, svc, tableID, epoch, op)
					require.NoError(t, err)
					require.Equal(t, uint64(32), nextVal)

					require.NoError(t, op.Rollback(ctx))
					txnClosed = true
					replTable.lifecycle.Lock()
					require.Zero(t, replTable.lifecycle.users)
					require.True(t, replTable.lifecycle.retired)
					require.True(t, replTable.lifecycle.closed)
					replTable.lifecycle.Unlock()
				}

				if sc.mode != "close" {
					assertNoRenameLifecycleLeaks(t, svc)
				} else {
					svc.mu.Lock()
					require.Empty(t, svc.mu.renameStates)
					require.Empty(t, svc.mu.private)
					require.Empty(t, svc.mu.privateCallbacks)
					svc.mu.Unlock()
				}
			})
		}
	})
}

func TestRenameCloseMultiCNStaleBaseCacheDoesNotPoisonEpoch1Cache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name            string
			explicitEpoch   bool
			concurrentBuild bool
		}{
			{"concurrent_epoch1_build_with_explicit_epoch", true, true},
			{"concurrent_epoch1_build_without_explicit_epoch", false, true},
			{"no_concurrent_build_with_explicit_epoch_evicts_dead_epoch0", true, false},
		} {
			t.Run(tt.name, func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				cn1 := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
				defer cn1.Close()
				cn2 := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
				defer cn2.Close()

				// Create table on cn1 and warm cn1's resident cache at epoch 0.
				op0, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				require.NoError(t, cn1.Create(ctx, 35, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op0))
				require.NoError(t, op0.Commit(ctx))
				v0, err := insertOneUint64(ctx, cn1, 35, 0, nil)
				require.NoError(t, err)
				require.Equal(t, uint64(1), v0)
				require.NotNil(t, cn1.getTableCache(35))
				require.Equal(t, uint32(0), cn1.getTableCache(35).epoch())

				// cn2 resets AUTO_INCREMENT = 5000 (epoch 1); cn1 still holds stale baseCache(epoch=0).
				opReset, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opReset.Rollback(ctx)
				require.NoError(t, cn2.SetOffset(WithAutoIncrementEpoch(ctx, 1, opReset), 35, "id", 4999, opReset))
				require.NoError(t, opReset.Commit(ctx))
				require.Equal(t, uint32(0), cn1.getTableCache(35).epoch())

				// cn1 executes RENAME COLUMN id -> id2 at catalog epoch 1 while baseCache is still epoch 0.
				opA, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opA.Rollback(ctx)
				renameCtx := ctx
				if tt.explicitEpoch {
					renameCtx = WithAutoIncrementEpoch(ctx, 1, opA)
				}
				require.NoError(t, cn1.RenameColumn(renameCtx, 35, "id", "id2", 0, opA))

				if tt.concurrentBuild {
					// Before opA commits, a concurrent epoch-1 reader on cn1 cold-builds
					// c1("id", epoch=1) from the committed pre-rename store.
					v1, err := insertOneUint64(ctx, cn1, 35, 1, nil)
					require.NoError(t, err)
					require.Equal(t, uint64(5000), v1)
					c1 := cn1.getTableCache(35)
					require.NotNil(t, c1)
					require.Equal(t, uint32(1), c1.epoch())
				}

				require.NoError(t, opA.Commit(ctx))

				// Neither c1("id", epoch=1) nor dead c0(epoch=0) may remain resident after commit.
				require.Nil(t, cn1.getTableCache(35))
				_, err = cn1.GetLastAllocateTS(ctx, 35, 1, nil, "id2")
				require.NoError(t, err)
				_, err = cn1.GetLastAllocateTS(ctx, 35, 1, nil, "id")
				require.Error(t, err)
				curVal, err := cn1.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 35, "id2")
				require.NoError(t, err)
				staleVal, err := cn1.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 35, "id")
				require.NoError(t, err)
				require.Zero(t, staleVal)
				nextVal, err := insertOneUint64(ctx, cn1, 35, 1, nil)
				require.NoError(t, err)
				require.Equal(t, uint64(5000), curVal)
				require.Equal(t, uint64(5000), nextVal)
				assertNoRenameLifecycleLeaks(t, cn1)
				assertNoRenameLifecycleLeaks(t, cn2)
			})
		}
	})
}

func TestRenameCloseSingleCNDelayedResetPredecessorDoesNotPoisonEpoch1Cache(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, tt := range []struct {
			name          string
			warmBase      bool
			explicitEpoch bool
		}{
			{"warm_epoch0_base_with_explicit_epoch", true, true},
			{"cold_nil_base_with_explicit_epoch", false, true},
			{"warm_epoch0_base_without_explicit_epoch", true, false},
			{"cold_nil_base_without_explicit_epoch", false, false},
		} {
			t.Run(tt.name, func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := &delayedRenameStore{IncrValueStore: NewMemStore()}
				s := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
				defer s.Close()

				opCreate, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				require.NoError(t, s.Create(ctx, 36, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, opCreate))
				require.NoError(t, opCreate.Commit(ctx))
				if tt.warmBase {
					v0, err := insertOneUint64(ctx, s, 36, 0, nil)
					require.NoError(t, err)
					require.Equal(t, uint64(1), v0)
					require.NotNil(t, s.getTableCache(36))
				} else {
					require.NoError(t, s.Reload(ctx, 36))
					require.Nil(t, s.getTableCache(36))
				}

				// Predecessor Txn 0: epoch=1 reset + INSERT commits to store, delaying before privateResetClosed.
				opReset, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opReset.Rollback(ctx)
				publishedReset, resumeReset := store.delayTxn(opReset)
				defer resumeReset()
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, opReset), 36, "id", 4999, opReset))
				vReset, err := insertOneUint64(ctx, s, 36, 1, opReset)
				require.NoError(t, err)
				require.Equal(t, uint64(5000), vReset)

				committedReset := make(chan error, 1)
				go func() { committedReset <- opReset.Commit(ctx) }()
				select {
				case <-publishedReset:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

				// Txn A: epoch=1 RENAME COLUMN id -> id2 starts while baseCache is still warm c0(epoch=0) or cold nil.
				opRename, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer opRename.Rollback(ctx)
				renameCtx := ctx
				if tt.explicitEpoch {
					renameCtx = WithAutoIncrementEpoch(ctx, 1, opRename)
				}
				require.NoError(t, s.RenameColumn(renameCtx, 36, "id", "id2", 0, opRename))

				// Predecessor privateResetClosed now runs, raising minEpoch to 1 and installing c1("id", epoch=1).
				resumeReset()
				require.NoError(t, <-committedReset)
				c1 := s.getTableCache(36)
				require.NotNil(t, c1)
				require.Equal(t, uint32(1), c1.epoch())

				// Txn A commits: c1("id", epoch=1) must be evicted, never left poisoned.
				require.NoError(t, opRename.Commit(ctx))
				require.Nil(t, s.getTableCache(36))

				_, err = s.GetLastAllocateTS(ctx, 36, 1, nil, "id2")
				require.NoError(t, err)
				_, err = s.GetLastAllocateTS(ctx, 36, 1, nil, "id")
				require.Error(t, err)
				curVal, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 36, "id2")
				require.NoError(t, err)
				require.Greater(t, curVal, uint64(5000))
				staleVal, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 36, "id")
				require.NoError(t, err)
				require.Zero(t, staleVal)
				nextVal, err := insertOneUint64(ctx, s, 36, 1, nil)
				require.NoError(t, err)
				require.Greater(t, nextVal, uint64(5000))
				assertNoRenameLifecycleLeaks(t, s)
			})
		}
	})
}

func TestRenameCloseSubsequentCallAdvancesExplicitEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		defer leaktest.AfterTest(t)()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
		defer cancel()
		store := NewMemStore()
		s := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
		defer s.Close()

		op0, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, s.Create(ctx, 39, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op0))
		require.NoError(t, op0.Commit(ctx))
		v0, err := insertOneUint64(ctx, s, 39, 0, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(1), v0)

		opA, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer opA.Rollback(ctx)
		require.NoError(t, s.RenameColumn(WithAutoIncrementEpoch(ctx, 0, opA), 39, "id", "id2", 0, opA))
		// A later RenameColumn in the same txn with a higher explicit epoch must advance state.epoch.
		require.NoError(t, s.RenameColumn(WithAutoIncrementEpoch(ctx, 1, opA), 39, "id2", "id3", 0, opA))

		// Concurrently build c1("id", epoch=1) before opA commits.
		v1, err := insertOneUint64(ctx, s, 39, 1, nil)
		require.NoError(t, err)
		require.Greater(t, v1, uint64(1000))
		c1 := s.getTableCache(39)
		require.NotNil(t, c1)
		require.Equal(t, uint32(1), c1.epoch())

		require.NoError(t, opA.Commit(ctx))
		require.Nil(t, s.getTableCache(39), "state.epoch=1 must evict pre-rename c1(epoch=1)")
		_, err = s.GetLastAllocateTS(ctx, 39, 1, nil, "id3")
		require.NoError(t, err)
		_, err = s.GetLastAllocateTS(ctx, 39, 1, nil, "id")
		require.Error(t, err)
		assertNoRenameLifecycleLeaks(t, s)
	})
}

func TestRenameCloseGenMismatchFencesInFlightPreCommitColdBuild(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		t.Run("reload_gen_mismatch", func(t *testing.T) {
			defer leaktest.AfterTest(t)()
			ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
			defer cancel()
			postAlloc := &postAllocateBlockingStore{IncrValueStore: NewMemStore()}
			s := NewIncrService("", postAlloc, Config{CountPerAllocate: 1000}).(*service)
			defer s.Close()

			op0, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			require.NoError(t, s.Create(ctx, 37, []AutoColumn{{ColName: "id", ColIndex: 0, Step: 1}}, op0))
			require.NoError(t, op0.Commit(ctx))
			v0, err := insertOneUint64(ctx, s, 37, 0, nil)
			require.NoError(t, err)
			require.Equal(t, uint64(1), v0)

			// Txn A stages RENAME id->id2 at generation 0.
			opA, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer opA.Rollback(ctx)
			require.NoError(t, s.RenameColumn(WithAutoIncrementEpoch(ctx, 0, opA), 37, "id", "id2", 0, opA))

			// Reload bumps generation 0 -> 1 and evicts the resident cache while opA is uncommitted.
			require.NoError(t, s.Reload(ctx, 37))

			// A pre-commit cold build starts at intermediate generation 1, reads "id",
			// reserves a range, and pauses immediately before buildCommittedTableCache publishes.
			started, resumeCold := postAlloc.blockNext()
			defer resumeCold()
			coldErr := make(chan error, 1)
			go func() {
				_, err := insertOneUint64(ctx, s, 37, 0, nil)
				coldErr <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			// Txn A commits: renameColumnClosed hits genMismatch-only stale and must bump
			// generation 1 -> 2 to fence the paused pre-commit cold build.
			require.NoError(t, opA.Commit(ctx))

			resumeCold()
			err = <-coldErr
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			require.Nil(t, s.getTableCache(37), "paused pre-commit cold build must not poison s.mu.tables[37]")

			_, err = s.GetLastAllocateTS(ctx, 37, 0, nil, "id2")
			require.NoError(t, err)
			_, err = s.GetLastAllocateTS(ctx, 37, 0, nil, "id")
			require.Error(t, err)
			curVal, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 0, nil), 37, "id2")
			require.NoError(t, err)
			require.Greater(t, curVal, uint64(1000))
			staleVal, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 0, nil), 37, "id")
			require.NoError(t, err)
			require.Zero(t, staleVal)
			nextVal, err := insertOneUint64(ctx, s, 37, 0, nil)
			require.NoError(t, err)
			require.Greater(t, nextVal, uint64(1000))
			assertNoRenameLifecycleLeaks(t, s)
		})

		t.Run("sequential_rename_delayed_close_gen_mismatch", func(t *testing.T) {
			defer leaktest.AfterTest(t)()
			ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
			defer cancel()
			postAlloc := &postAllocateBlockingStore{IncrValueStore: NewMemStore()}
			store := &delayedRenameStore{IncrValueStore: postAlloc}
			s := NewIncrService("", store, Config{CountPerAllocate: 1000}).(*service)
			defer s.Close()

			// Start cold with column "a" directly in store.
			require.NoError(t, store.Create(ctx, 38, []AutoColumn{{ColName: "a", ColIndex: 0, Step: 1}}, nil))
			require.Nil(t, s.getTableCache(38))

			// Txn 1: RENAME a->b commits to store at generation 0, delaying before renameColumnClosed.
			op1, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer op1.Rollback(ctx)
			published1, resume1 := store.delayTxn(op1)
			defer resume1()
			require.NoError(t, s.RenameColumn(WithAutoIncrementEpoch(ctx, 0, op1), 38, "a", "b", 0, op1))

			committed1 := make(chan error, 1)
			go func() { committed1 <- op1.Commit(ctx) }()
			select {
			case <-published1:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			// Txn 2 starts RENAME b->c while generation is still 0 (before Txn 1 closes).
			op2, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer op2.Rollback(ctx)
			require.NoError(t, s.RenameColumn(WithAutoIncrementEpoch(ctx, 0, op2), 38, "b", "c", 0, op2))

			// Txn 1's delayed renameColumnClosed now runs, bumping generation 0 -> 1.
			resume1()
			require.NoError(t, <-committed1)

			// While Txn 2 is still uncommitted, a pre-commit cold build starts at
			// intermediate generation 1, reads "b", reserves a range, and pauses before publish.
			started, resumeCold := postAlloc.blockNext()
			defer resumeCold()
			coldErr := make(chan error, 1)
			go func() {
				_, err := insertOneUint64(ctx, s, 38, 0, nil)
				coldErr <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			// Txn 2 commits b->c: renameColumnClosed sees genMismatch (1 != 0) and must
			// bump generation 1 -> 2 to reject the paused "b" cold build.
			require.NoError(t, op2.Commit(ctx))

			resumeCold()
			err = <-coldErr
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			require.Nil(t, s.getTableCache(38), "paused pre-commit 'b' cold build must not poison s.mu.tables[38]")

			_, err = s.GetLastAllocateTS(ctx, 38, 0, nil, "c")
			require.NoError(t, err)
			_, err = s.GetLastAllocateTS(ctx, 38, 0, nil, "b")
			require.Error(t, err)
			curVal, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 0, nil), 38, "c")
			require.NoError(t, err)
			require.GreaterOrEqual(t, curVal, uint64(1))
			staleVal, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 0, nil), 38, "b")
			require.NoError(t, err)
			require.Zero(t, staleVal)
			nextVal, err := insertOneUint64(ctx, s, 38, 0, nil)
			require.NoError(t, err)
			require.Equal(t, curVal, nextVal)
			assertNoRenameLifecycleLeaks(t, s)
		})
	})
}

type failingColumnForceSetOffsetStore struct {
	IncrValueStore
	failCol string
	failErr error
}

func (s *failingColumnForceSetOffsetStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	if sameColumnName(colName, s.failCol) {
		return s.failErr
	}
	return s.IncrValueStore.ForceSetOffset(ctx, tableID, colName, offset, txnOp)
}

func TestSetOffsetsMultiColumnLaterFailureRollsBackEarlierColumn(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		base := NewMemStore()
		failErr := errors.New("second column write failed")
		store := &failingColumnForceSetOffsetStore{
			IncrValueStore: base,
			failCol:        "b",
			failErr:        failErr,
		}
		s := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
		defer s.Close()

		cols := []AutoColumn{
			{TableID: 30, ColName: "a", ColIndex: 0, Offset: 10, Step: 1},
			{TableID: 30, ColName: "b", ColIndex: 1, Offset: 20, Step: 1},
		}
		require.NoError(t, base.Create(ctx, 30, cols, nil))

		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)

		err = s.SetOffsets(ctx, 30, []AutoColumnOffset{
			{ColName: "a", Offset: 500},
			{ColName: "b", Offset: 600},
		}, op)
		require.ErrorIs(t, err, failErr)

		// Earlier column "a" must have been rolled back to its original offset 10.
		gotCols, err := base.GetColumns(ctx, 30, op)
		require.NoError(t, err)
		require.Len(t, gotCols, 2)
		require.Equal(t, uint64(10), gotCols[0].Offset)
		require.Equal(t, uint64(20), gotCols[1].Offset)
	})
}

type closeTrackingBlockingStore struct {
	*blockingGetColumnsStore
	inGetColumns atomic.Bool
	closedWhile  atomic.Bool
	storeClosed  atomic.Bool
}

func (s *closeTrackingBlockingStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) ([]AutoColumn, error) {
	s.inGetColumns.Store(true)
	defer s.inGetColumns.Store(false)
	return s.blockingGetColumnsStore.GetColumns(ctx, tableID, txnOp)
}

func (s *closeTrackingBlockingStore) Close() {
	if s.inGetColumns.Load() {
		s.closedWhile.Store(true)
	}
	s.storeClosed.Store(true)
	s.blockingGetColumnsStore.Close()
}

type deadlineErrGetColumnsStore struct {
	IncrValueStore
	started chan struct{}
}

func (s *deadlineErrGetColumnsStore) GetColumns(
	ctx context.Context,
	_ uint64,
	_ client.TxnOperator,
) ([]AutoColumn, error) {
	close(s.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestWaitForCreatorBlockedReadJoinedByCloseAndPreservesTimeoutCause(t *testing.T) {
	t.Run("service close joins GetColumns before store.Close", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
			base := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
			store := &closeTrackingBlockingStore{blockingGetColumnsStore: base}
			s := NewIncrService("", store, Config{}).(*service)
			defer s.Close()

			op, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer op.Rollback(ctx)
			require.NoError(t, s.Create(ctx, 31, []AutoColumn{{TableID: 31, ColName: "id", Step: 1}}, op))

			started, release := base.blockNext()
			done := make(chan error, 1)
			go func() {
				done <- s.waitForCreator(ctx, 31, "other-txn")
			}()
			<-started

			closed := make(chan struct{})
			go func() {
				s.Close()
				close(closed)
			}()
			defer func() {
				select {
				case <-closed:
				default:
					close(release)
					<-closed
				}
			}()
			select {
			case <-closed:
			case <-time.After(2 * time.Second):
				t.Fatal("Close did not interrupt and join blocked waitForCreator")
			}
			require.True(t, store.storeClosed.Load())
			require.False(t, store.closedWhile.Load(), "store.Close ran while waitForCreator GetColumns was still active")
			err = <-done
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		})
	})

	t.Run("caller cancel returns canceled", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
			store := &blockingGetColumnsStore{IncrValueStore: NewMemStore()}
			s := NewIncrService("", store, Config{}).(*service)
			defer s.Close()

			op, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer op.Rollback(ctx)
			require.NoError(t, s.Create(ctx, 32, []AutoColumn{{TableID: 32, ColName: "id", Step: 1}}, op))

			started, release := store.blockNext()
			defer close(release)
			callCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() {
				done <- s.waitForCreator(callCtx, 32, "other-txn")
			}()
			<-started
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
		})
	})

	t.Run("timeout preserves CauseDoAllocate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
			started := make(chan struct{})
			store := &deadlineErrGetColumnsStore{IncrValueStore: NewMemStore(), started: started}
			s := NewIncrService("", store, Config{}).(*service)
			defer s.Close()

			s.mu.Lock()
			s.mu.creators[33] = "creator"
			s.mu.creatorReady[33] = make(chan struct{})
			s.mu.Unlock()

			done := make(chan error, 1)
			go func() {
				done <- s.waitForCreator(ctx, 33, "other-txn")
			}()
			<-started
			time.Sleep(defaultAllocateTimeout + time.Second)
			err := <-done
			require.Error(t, err)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorIs(t, err, moerr.CauseDoAllocate)
		})
	})

	t.Run("service close during creatorReady wait does not deadlock", func(t *testing.T) {
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		store := NewMemStore()
		require.NoError(t, store.Create(ctx, 34, []AutoColumn{{TableID: 34, ColName: "id", Step: 1}}, nil))
		s := NewIncrService("", store, Config{}).(*service)
		defer s.Close()

		s.mu.Lock()
		s.mu.creators[34] = "creator"
		s.mu.creatorReady[34] = make(chan struct{})
		s.mu.Unlock()

		waitCtx := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			done <- s.waitForCreator(waitCtx, 34, "other-txn")
		}()
		<-waitCtx.observed

		closed := make(chan struct{})
		go func() {
			s.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("Close deadlocked while waitForCreator waited on creatorReady")
		}
		err := <-done
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	})
}

func TestPrivateAllocationBypassesBlockedPublicWorker(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		base := NewMemStore()
		store := &blockingAllocateStore{IncrValueStore: base}
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		cols := []AutoColumn{{TableID: 9, ColName: "id", ColIndex: 0, Step: 1}}
		require.NoError(t, base.Create(ctx, 9, cols, nil))
		require.NoError(t, base.Create(ctx, 9, cols, op))
		allocator := newValueAllocator(ctx, "", store).(*allocator)
		defer allocator.close()
		started, release := store.blockNext()
		publicDone := make(chan error, 1)
		go func() {
			_, _, _, e := allocator.allocate(ctx, 9, "id", 1, nil)
			publicDone <- e
		}()
		<-started
		privateDone := make(chan error, 1)
		go func() {
			_, _, _, e := allocator.allocate(ctx, 9, "id", 1, op)
			privateDone <- e
		}()
		select {
		case err = <-privateDone:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("private allocation remained behind public worker")
		}
		release()
		require.NoError(t, <-publicDone)
	})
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

func TestMetadataCurrentValueDoesNotAllocateOnColdService(t *testing.T) {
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
		local, err := ss[0].CurrentValueByIndex(WithAutoIncrementEpoch(ctx, 0, nil), tableID, 2)
		require.NoError(t, err)
		require.Equal(t, uint64(51), local)
		for range 2 {
			got, err := ss[1].CurrentValueByIndex(WithAutoIncrementEpoch(ctx, 7, nil), tableID, 2)
			require.NoError(t, err)
			require.Equal(t, offset+1, got)
		}
		got, err := ss[1].CurrentValueByIndex(WithAutoIncrementEpoch(ctx, 7, nil), tableID, 0)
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

func TestMetadataCurrentValueDoesNotLoadPrivateReset(t *testing.T) {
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

		got, err := s.CurrentValueByIndex(WithAutoIncrementEpoch(ctx, 7, ops[1]), tableID, 0)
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
				winnerStarted, winnerRelease := store.blockNext()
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
					key := cacheBuildKey{tableID: 1, generation: s.mu.generation[1], epoch: epoch}
					build := s.mu.coldBuilds[key]
					return s.mu.generationBuilds[1].count == 1 && build != nil && build.waiters == 2
				}, 5*time.Second, time.Millisecond)
				cancelWinner()
				select {
				case err := <-winner:
					require.ErrorIs(t, err, context.Canceled)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				// The epochless metadata reader remains admitted even after
				// the last allocation caller leaves.
				close(winnerRelease)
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
			if mode == "winner-canceled" {
				checkOffset(100)
			} else {
				checkOffset(110)
			}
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
				store := &blockingAllocateStore{IncrValueStore: NewMemStore()}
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
				// A cold read of the committed table needs a public allocation.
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
				select {
				case err := <-done:
					require.ErrorIs(t, err, context.Canceled)
				case <-ctx.Done():
					t.Fatal("canceled insert waited for the private allocation")
				}

				// The private writer and public worker run independently. Hold
				// the public allocation across rollback so they always overlap.
				started, release := store.blockNext()
				defer release()
				readDone := make(chan error, 1)
				var value uint64
				go func() {
					var err error
					value, err = s.CurrentValueByIndex(ctx, 2, 0)
					readDone <- err
				}()
				select {
				case <-started:
				case err := <-readDone:
					t.Fatalf("cold read returned before public allocation: %v", err)
				case <-ctx.Done():
					t.Fatal("public allocation blocked behind private writer")
				}
				rolledBack := make(chan error, 1)
				go func() { rolledBack <- op.Rollback(ctx) }()
				select {
				case err := <-rolledBack:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("rollback blocked while public allocation was in flight")
				}
				release()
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
				require.False(t, s.allocator.tableBusy(2))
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
		if got := vector.MustFixedColWithTypeCheck[T](v)[0]; uint64(got) != id.Last {
			return 0, fmt.Errorf("stored auto value %d differs from insert ID %d", got, id.Last)
		}
	}
	return id.Last, err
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
		require.Equal(t, cols[0].Offset, AlterCopyOffset(s, 0, 0, 0, cols[0].Offset, nil))
		require.Equal(t, uint64(500), AlterCopyOffset(s, 0, 1, 0, cols[0].Offset, nil))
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
				require.Equal(t, tt.want, id.Last)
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

func (s *delayedResetStore) RenameColumn(ctx context.Context, id uint64, oldName, newName string, index int, op client.TxnOperator) error {
	return s.IncrValueStore.(autoColumnRenamer).RenameColumn(ctx, id, oldName, newName, index, op)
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
				require.Equal(t, tt.want, id.Last)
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
	locked, lockedMP := newOffsetStepResult(t, [][]uint64{{5}}, [][]uint64{{1}})
	defer mpool.DeleteMPool(lockedMP)
	gomock.InOrder(
		sqlTxn.EXPECT().Txn().Return(&testTxnOperator{}),
		sqlTxn.EXPECT().Exec("select offset, step from mo_increment_columns where table_id = 0 and col_name = 'auto_0' for update", gomock.Any()).Return(locked, nil),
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
		ids, err := s.InsertValues(ctx, 0, 1, nil, []*vector.Vector{id, hidden}, 1, 0)
		return ids.Last, err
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

func TestR2LegacyResetRename(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, commit := range []bool{false, true} {
			t.Run(fmt.Sprint(commit), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				require.NoError(t, store.Create(ctx, 0, []AutoColumn{{ColName: "id", catalogName: "a", Step: 1}}, nil))
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, "a", 499, op))
				require.Equal(t, uint64(500), reviewInsertID[int64](t, ctx, s, op, 1, types.T_int64))
				_, err = s.GetLastAllocateTS(ctx, 0, 1, op, "a")
				require.NoError(t, err)
				require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 0, "a", "b", 0, op))
				if !commit {
					require.NoError(t, op.Rollback(ctx))
					require.Equal(t, uint64(1), reviewInsertID[int64](t, ctx, s, nil, 0, types.T_int64))
					next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 0, nil), 0, "a")
					require.NoError(t, err)
					require.Equal(t, uint64(2), next)
					return
				}
				next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 2, op), 0, "b")
				require.NoError(t, err)
				require.Equal(t, uint64(501), next)
				require.Equal(t, uint64(501), reviewInsertID[int64](t, ctx, s, op, 2, types.T_int64))
				require.NoError(t, op.Commit(ctx))
				next, err = s.CurrentValue(WithAutoIncrementEpoch(ctx, 2, nil), 0, "b")
				require.NoError(t, err)
				require.Equal(t, uint64(502), next)
				require.Equal(t, uint64(502), reviewInsertID[int64](t, ctx, s, nil, 2, types.T_int64))
			})
		}
	})
}

func TestR2RepeatedRenameEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, creator := range []bool{true, false} {
			t.Run(fmt.Sprint(creator), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, s.Create(ctx, 0, []AutoColumn{{ColName: "id", Step: 1}}, op))
				if !creator {
					require.NoError(t, op.Commit(ctx))
					op, err = tc.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer op.Rollback(ctx)
				}
				require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 0, "id", "a", 0, op))
				first := reviewInsertID[int64](t, ctx, s, op, 1, types.T_int64)
				privateNext, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, op), 0, "a")
				require.NoError(t, err)
				require.Equal(t, first+1, privateNext)
				require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 0, "a", "b", 0, op))
				require.Equal(t, first+1, reviewInsertID[int64](t, ctx, s, op, 2, types.T_int64))
				require.NoError(t, op.Commit(ctx))
				require.Equal(t, uint32(2), s.getTableCache(0).epoch())
				next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 2, nil), 0, "b")
				require.NoError(t, err)
				require.Equal(t, first+2, next)
				require.Equal(t, first+2, reviewInsertID[int64](t, ctx, s, nil, 2, types.T_int64))
			})
		}
	})
}

func TestR2ColdMetadataWaiter(t *testing.T) {
	for _, method := range []string{"index", "name", "epochless"} {
		for _, scenario := range []string{"leader canceled", "reader canceled", "store error", "reload", "close"} {
			t.Run(method+"/"+scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				base := &failingGetColumnsStore{IncrValueStore: NewMemStore()}
				store := &blockingGetColumnsStore{IncrValueStore: base}
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				require.NoError(t, store.Create(ctx, 0, []AutoColumn{{ColName: "id", Step: 1, Offset: 49}}, nil))
				require.NoError(t, store.ForceSetOffset(WithAutoIncrementEpoch(ctx, 1, nil), 0, "id", 49, nil))
				started, gate := store.blockNext()
				release := sync.OnceFunc(func() { close(gate) })
				defer release()
				leaderCtx, stopLeader := context.WithCancel(ctx)
				defer stopLeader()
				leader := make(chan error, 1)
				go func() { _, err := insertOneAutoValue[int64](leaderCtx, s, nil, 1, types.T_int64); leader <- err }()
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				readerCtx, stopReader := context.WithCancel(ctx)
				defer stopReader()
				wait := &observedDoneContext{Context: readerCtx, observed: make(chan struct{})}
				type result struct {
					next uint64
					err  error
				}
				reader := make(chan result, 1)
				go func() {
					var r result
					switch method {
					case "index":
						r.next, r.err = s.CurrentValueByIndex(WithAutoIncrementEpoch(wait, 1, nil), 0, 0)
					case "name":
						r.next, r.err = s.CurrentValue(WithAutoIncrementEpoch(wait, 1, nil), 0, "id")
					default:
						r.next, r.err = s.CurrentValueByIndex(wait, 0, 0)
					}
					reader <- r
				}()
				select {
				case <-wait.observed:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				s.mu.Lock()
				build := s.mu.coldBuilds[cacheBuildKey{tableID: 0, epoch: 1}]
				var waiters int
				if build != nil {
					waiters = build.waiters
				}
				s.mu.Unlock()
				require.Equal(t, 2, waiters)
				switch scenario {
				case "leader canceled":
					stopLeader()
					require.ErrorIs(t, <-leader, context.Canceled)
					release()
					got := <-reader
					require.NoError(t, got.err)
					require.Equal(t, uint64(50), got.next)
					cols, err := store.GetColumns(ctx, 0, nil)
					require.NoError(t, err)
					require.Equal(t, uint64(49), cols[0].Offset)
					require.Nil(t, s.getTableCache(0))
				case "reader canceled":
					stopReader()
					require.ErrorIs(t, (<-reader).err, context.Canceled)
					release()
					require.NoError(t, <-leader)
				case "store error":
					failure := errors.New("GetColumns failed")
					base.failWith(failure)
					release()
					require.ErrorIs(t, <-leader, failure)
					require.ErrorIs(t, (<-reader).err, failure)
				case "reload":
					require.NoError(t, s.Reload(ctx, 0))
					release()
					require.True(t, moerr.IsMoErrCode(<-leader, moerr.ErrTxnNeedRetryWithDefChanged))
					require.True(t, moerr.IsMoErrCode((<-reader).err, moerr.ErrTxnNeedRetryWithDefChanged))
				case "close":
					s.Close()
					require.True(t, moerr.IsMoErrCode(<-leader, moerr.ErrTxnNeedRetryWithDefChanged))
					require.True(t, moerr.IsMoErrCode((<-reader).err, moerr.ErrTxnNeedRetryWithDefChanged))
				}
				s.mu.Lock()
				waiters, allocWaiters := build.waiters, build.allocationWaiters
				s.mu.Unlock()
				require.Zero(t, waiters)
				require.Zero(t, allocWaiters)
			})
		}
	}
}

func TestR2RenameResetEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, startWithRename := range []bool{false, true} {
			t.Run(fmt.Sprint(startWithRename), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				require.NoError(t, store.Create(ctx, 0, []AutoColumn{{ColName: "id", Step: 1}}, nil))
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				name := "id"
				epoch := uint32(0)
				if startWithRename {
					require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 0, "id", "a", 0, op))
					name, epoch = "a", 1
				}
				epoch++
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, epoch, op), 0, name, 499, op))
				want := uint64(500)
				if startWithRename {
					require.Equal(t, want, reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64))
					want++
				}
				require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, epoch, epoch+1, op), 0, name, "b", 0, op))
				epoch++
				next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, epoch, op), 0, "b")
				require.NoError(t, err)
				require.Equal(t, want, next)
				require.Equal(t, want, reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64))
				require.NoError(t, op.Commit(ctx))
				require.Equal(t, epoch, s.getTableCache(0).epoch())
				require.Equal(t, want+1, reviewInsertID[int64](t, ctx, s, nil, epoch, types.T_int64))
			})
		}
	})
}

func TestR2ColdMetadataAfterReservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
	defer cancel()
	store := &delayedReservationStore{IncrValueStore: NewMemStore(), reserved: make(chan struct{}), resume: make(chan struct{})}
	s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
	defer s.Close()
	release := sync.OnceFunc(func() { close(store.resume) })
	defer release()
	require.NoError(t, store.Create(ctx, 0, []AutoColumn{{ColName: "id", Offset: 49, Step: 1}}, nil))
	require.NoError(t, store.ForceSetOffset(WithAutoIncrementEpoch(ctx, 1, nil), 0, "id", 49, nil))
	leaderCtx, stopLeader := context.WithCancel(ctx)
	defer stopLeader()
	leader := make(chan error, 1)
	go func() { _, err := insertOneAutoValue[int64](leaderCtx, s, nil, 1, types.T_int64); leader <- err }()
	select {
	case <-store.reserved:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	wait := &observedDoneContext{Context: ctx, observed: make(chan struct{})}
	type result struct {
		next uint64
		err  error
	}
	reader := make(chan result, 1)
	go func() {
		next, err := s.CurrentValueByIndex(WithAutoIncrementEpoch(wait, 1, nil), 0, 0)
		reader <- result{next, err}
	}()
	select {
	case <-wait.observed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopLeader()
	require.ErrorIs(t, <-leader, context.Canceled)
	release()
	got := <-reader
	require.NoError(t, got.err)
	require.Equal(t, uint64(50), got.next)
	cols, err := store.GetColumns(ctx, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(59), cols[0].Offset)
	require.Equal(t, uint64(50), reviewInsertID[int64](t, ctx, s, nil, 1, types.T_int64))
}

func TestR2RenameCacheReplacementFallback(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, owner := range []string{"creator", "rename", "reset"} {
			t.Run(owner, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore().(*memStore)
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)

				def := []AutoColumn{{ColName: "id", Step: 1}}
				name, epoch := "id", uint32(0)
				if owner == "creator" {
					require.NoError(t, s.Create(ctx, 0, def, op))
				} else {
					require.NoError(t, store.Create(ctx, 0, def, nil))
					epoch++
					if owner == "rename" {
						require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, epoch, op), 0, "id", "a", 0, op))
						name = "a"
					} else {
						require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, epoch, op), 0, name, 49, op))
					}
				}
				reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64)
				cols, err := store.GetColumns(ctx, 0, op)
				require.NoError(t, err)
				want := cols[0].Offset + 1

				// Simulate a cache unable to match the durable predecessor.
				// Its range must retire and the transaction must remain usable.
				require.NoError(t, store.RenameColumn(ctx, 0, name, "intermediate", 0, op))
				require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, epoch, epoch+1, op), 0, "intermediate", "b", 0, op))
				epoch++
				if owner != "rename" {
					next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, epoch, op), 0, "b")
					require.NoError(t, err)
					require.Equal(t, want, next)
				}
				require.Equal(t, want, reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64))
				require.NoError(t, op.Commit(ctx))
				next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, epoch, nil), 0, "b")
				require.NoError(t, err)
				require.Equal(t, want+1, next)
				require.Equal(t, want+1, reviewInsertID[int64](t, ctx, s, nil, epoch, types.T_int64))
			})
		}
	})
}

func TestR3CaseOnlyRenameEpoch(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, path := range []string{"creator", "private", "reset", "committed"} {
			for _, names := range [][]string{{"ID"}, {"ID", "a"}, {"a", "A"}} {
				t.Run(path+"/"+strings.Join(names, "/"), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
					defer cancel()
					store := NewMemStore()
					s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
					defer s.Close()
					op, err := tc.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer op.Rollback(ctx)
					cols := []AutoColumn{{ColName: "id", Step: 1}}
					if path == "creator" {
						require.NoError(t, s.Create(ctx, 0, cols, op))
					} else {
						require.NoError(t, store.Create(ctx, 0, cols, nil))
						require.Equal(t, uint64(1), reviewInsertID[int64](t, ctx, s, nil, 0, types.T_int64))
					}
					var epoch uint32
					if path == "reset" {
						epoch = 1
						require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, epoch, op), 0, "id", 49, op))
						require.Equal(t, uint64(50), reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64))
					}
					name := "id"
					var last uint64
					for _, nextName := range names {
						require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, epoch, epoch+1, op), 0, name, nextName, 0, op))
						name = nextName
						epoch++
						if path != "committed" {
							got := reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64)
							if last != 0 {
								require.Equal(t, last+1, got)
							}
							last = got
							next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, epoch, op), 0, name)
							require.NoError(t, err)
							require.Equal(t, last+1, next)
							next, err = s.CurrentValueByIndex(WithAutoIncrementEpoch(ctx, epoch, op), 0, 0)
							require.NoError(t, err)
							require.Equal(t, last+1, next)
						}
					}
					require.NoError(t, op.Commit(ctx))
					require.NotNil(t, s.getTableCache(0))
					require.Equal(t, epoch, s.getTableCache(0).epoch())
					if path == "committed" {
						last = 1
					}
					next, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, epoch, nil), 0, name)
					require.NoError(t, err)
					require.Equal(t, last+1, next)
					require.Equal(t, next, reviewInsertID[int64](t, ctx, s, nil, epoch, types.T_int64))
				})
			}
		}
	})
}

func TestR3LegacyMultiColumnRename(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, warm := range []bool{false, true} {
			t.Run(fmt.Sprint(warm), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore()
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				require.NoError(t, store.Create(ctx, 0, []AutoColumn{
					{ColName: "id", catalogName: "a", ColIndex: 0, Offset: 100, Step: 1},
					{ColName: "b", catalogName: "b", ColIndex: 1, Offset: 500, Step: 1},
				}, nil))
				insert := func(epoch uint32, first, second uint64) {
					t.Helper()
					mp := mpool.MustNewZero()
					defer mpool.DeleteMPool(mp)
					v1, v2 := vector.NewVec(types.T_int64.ToType()), vector.NewVec(types.T_int64.ToType())
					defer v1.Free(mp)
					defer v2.Free(mp)
					require.NoError(t, vector.AppendFixed[int64](v1, 0, true, mp))
					require.NoError(t, vector.AppendFixed[int64](v2, 0, true, mp))
					_, err := s.InsertValues(ctx, 0, epoch, nil, []*vector.Vector{v1, v2}, 1, 0)
					require.NoError(t, err)
					require.Equal(t, int64(first), vector.MustFixedColWithTypeCheck[int64](v1)[0])
					require.Equal(t, int64(second), vector.MustFixedColWithTypeCheck[int64](v2)[0])
				}
				offsets := []uint64{100, 500}
				next := []uint64{101, 501}
				if warm {
					insert(0, next[0], next[1])
					next = []uint64{102, 502}
					offsets = []uint64{110, 510}
				}
				assertColumns := func(op client.TxnOperator, first, second string) {
					t.Helper()
					cols, err := store.GetColumns(ctx, 0, op)
					require.NoError(t, err)
					require.Len(t, cols, 2)
					require.Equal(t, []string{first, second}, []string{cols[0].ColName, cols[1].ColName})
					require.Equal(t, offsets, []uint64{cols[0].Offset, cols[1].Offset})
				}
				for _, commit := range []bool{false, true} {
					op, err := tc.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer op.Rollback(ctx)
					require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 0, "b", "id", 1, op))
					assertColumns(op, "a", "id")
					if !commit {
						require.NoError(t, op.Rollback(ctx))
						assertColumns(nil, "id", "b")
					} else {
						require.NoError(t, op.Commit(ctx))
						assertColumns(nil, "a", "id")
					}
				}
				if warm {
					cache, ok := s.getTableCache(0).(*tableCache)
					require.True(t, ok)
					require.Equal(t, uint32(1), cache.epoch())
					require.NotNil(t, cache.mu.cols["a"])
					require.NotNil(t, cache.mu.cols["id"])
					require.NotSame(t, cache.mu.cols["a"], cache.mu.cols["id"])
				}
				insert(1, next[0], next[1])
				for slot, name := range []string{"a", "id"} {
					got, err := s.CurrentValue(WithAutoIncrementEpoch(ctx, 1, nil), 0, name)
					require.NoError(t, err)
					require.Equal(t, next[slot]+1, got)
				}
				require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, nil), 0, "id", "b", 1, nil))
				insert(2, next[0]+1, next[1]+1)
			})
		}
	})
}

func TestR3ClosePendingPromotionInsert(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, renamed := range []bool{false, true} {
			t.Run(fmt.Sprint(renamed), func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := &delayedResetStore{IncrValueStore: NewMemStore(), published: make(chan struct{}), resume: make(chan struct{})}
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				require.NoError(t, store.Create(ctx, 0, []AutoColumn{{ColName: "id", Step: 1}}, nil))
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, "id", 49, op))
				require.Equal(t, uint64(50), reviewInsertID[int64](t, ctx, s, op, 1, types.T_int64))
				epoch := uint32(1)
				if renamed {
					require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 0, "id", "a", 0, op))
					epoch++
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
				caller := &observedDoneContext{Context: defines.AttachAccountId(context.Background(), catalog.System_Account), observed: make(chan struct{})}
				inserted := make(chan error, 1)
				go func() {
					_, err := insertOneAutoValue[int64](caller, s, nil, epoch, types.T_int64)
					inserted <- err
				}()
				select {
				case <-caller.observed:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				s.mu.Lock()
				build := s.mu.coldBuilds[cacheBuildKey{tableID: 0, generation: s.mu.generation[0], epoch: epoch}]
				waiters := 0
				if build != nil {
					waiters = build.allocationWaiters
				}
				s.mu.Unlock()
				require.Equal(t, 1, waiters)
				closed := make(chan struct{})
				go func() { s.Close(); close(closed) }()
				select {
				case <-closed:
					require.True(t, moerr.IsMoErrCode(<-inserted, moerr.ErrTxnNeedRetryWithDefChanged))
				case <-time.After(time.Second):
					// Release the external callback even on the parent failure.
					resume()
					<-closed
					<-inserted
					t.Error("Close waited for the transaction ClosedEvent")
				}
				resume()
				require.NoError(t, <-committed)
				s.mu.Lock()
				pending := len(s.mu.coldBuilds)
				s.mu.Unlock()
				require.Zero(t, pending)
			})
		}
	})
}
