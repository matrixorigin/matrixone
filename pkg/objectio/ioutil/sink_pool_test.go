// Copyright 2021 Matrix Origin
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

package ioutil

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------- pipelineResult tests ----------

func TestPipelineResult_ErrorMethods(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	// initially no error
	require.False(t, r.hasError())
	require.NoError(t, r.getError())

	// set first error
	err1 := fmt.Errorf("first")
	r.setError(err1)
	require.True(t, r.hasError())
	require.ErrorIs(t, r.getError(), err1)

	// second error is ignored (first wins)
	err2 := fmt.Errorf("second")
	r.setError(err2)
	require.ErrorIs(t, r.getError(), err1)
}

func TestPipelineResult_SetErrorCancelsCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	r.setError(fmt.Errorf("boom"))
	select {
	case <-r.ctx.Done():
	default:
		t.Fatal("expected context to be cancelled after setError")
	}
}

// ---------- freeBatches tests ----------

func TestFreeBatches_NilEntries(t *testing.T) {
	// should not panic with nil entries
	freeBatches(nil, nil)
	freeBatches([]*batch.Batch{nil, nil}, nil)
}

func TestFreeBatches_WithBatches(t *testing.T) {
	mp, err := mpool.NewMPool("test_free_batches", 0, mpool.NoFixed)
	require.NoError(t, err)

	typs := []types.Type{types.T_int32.ToType()}
	bat := testutils.MockBatch(typs, 10, 0, nil)
	cnBat := containers.ToCNBatch(bat)

	// MockBatch allocates from its default pool.
	freeBatches([]*batch.Batch{cnBat}, cnBat.Vecs[0].MPool())
	_ = mp
}

// ---------- SinkPool lifecycle tests ----------

func TestNewSinkPool_CreateAndClose(t *testing.T) {
	pool := NewSinkPool(2, 1)
	require.NotNil(t, pool)
	pool.Close()
}

func TestGetDefaultSinkPool_ReturnsSameInstance(t *testing.T) {
	p1 := GetDefaultSinkPool()
	p2 := GetDefaultSinkPool()
	require.Same(t, p1, p2)
}

// ---------- mockFileSinker for unit testing ----------

type mockFileSinker struct {
	sinkedRows int
	sinkErr    error
	syncErr    error
	stats      objectio.ObjectStats
	activeName string
	closed     atomic.Bool
	syncStart  chan struct{}
	syncBlock  chan struct{}
}

type cancellablePoolSinker struct{ started chan struct{} }

func (s *cancellablePoolSinker) Sink(context.Context, *batch.Batch) error { return nil }
func (s *cancellablePoolSinker) Sync(ctx context.Context) (*objectio.ObjectStats, error) {
	if s.started != nil {
		close(s.started)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*cancellablePoolSinker) Reset()       {}
func (*cancellablePoolSinker) Close() error { return nil }

func TestCancelAllSinkersBeforeDrainingSharedPool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := NewSinkPool(1, 1)
		ctxA, cancelA := context.WithCancel(context.Background())
		ctxB, cancelB := context.WithCancel(context.Background())
		a := &Sinker{}
		b := &Sinker{}
		a.pipe.enabled, b.pipe.enabled = true, true
		a.pipe.result = &pipelineResult{ctx: ctxA, cancel: cancelA}
		b.pipe.result = &pipelineResult{ctx: ctxB, cancel: cancelB}
		defer func() {
			a.CancelPending()
			b.CancelPending()
			pool.Close()
		}()
		started := make(chan struct{})
		require.NoError(t, pool.Submit(&poolSinkJob{
			result: b.pipe.result,
			factory: func(*mpool.MPool, fileservice.FileService) FileSinker {
				return &cancellablePoolSinker{started: started}
			},
		}))
		<-started // B owns the only sync worker.
		require.NoError(t, pool.Submit(&poolSinkJob{
			result: a.pipe.result,
			factory: func(*mpool.MPool, fileservice.FileService) FileSinker {
				return &cancellablePoolSinker{}
			},
		}))
		synctest.Wait()
		require.Len(t, pool.syncChan, 1, "A must be queued behind B")
		a.CancelPending()
		done := make(chan struct{})
		go func() { a.AbandonAndRetainableNames(); close(done) }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("A cannot drain while B owns the only sync worker")
		default:
		}
		b.CancelPending()
		<-done
		b.AbandonAndRetainableNames()
	})
}

func (m *mockFileSinker) Sink(_ context.Context, bat *batch.Batch) error {
	if m.sinkErr != nil {
		return m.sinkErr
	}
	m.sinkedRows += bat.RowCount()
	return nil
}

func (m *mockFileSinker) Sync(_ context.Context) (*objectio.ObjectStats, error) {
	if m.syncStart != nil {
		close(m.syncStart)
	}
	if m.syncBlock != nil {
		<-m.syncBlock
	}
	if m.syncErr != nil {
		return nil, m.syncErr
	}
	return &m.stats, nil
}

func (m *mockFileSinker) Reset() {}

func (m *mockFileSinker) ActiveObjectName() string {
	return m.activeName
}

func (m *mockFileSinker) Close() error {
	m.closed.Store(true)
	return nil
}

func mockFactory(sinkErr, syncErr error) FileSinkerFactory {
	return func(mp *mpool.MPool, fs fileservice.FileService) FileSinker {
		return &mockFileSinker{sinkErr: sinkErr, syncErr: syncErr}
	}
}

// ---------- SinkPool.Submit tests ----------

func TestSinkPool_SubmitSuccess(t *testing.T) {
	pool := NewSinkPool(2, 1)
	defer pool.Close()

	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	typs := []types.Type{types.T_int32.ToType()}
	bat := testutils.MockBatch(typs, 10, 0, nil)
	cnBat := containers.ToCNBatch(bat)

	err = pool.Submit(&poolSinkJob{
		data:    []*batch.Batch{cnBat},
		factory: mockFactory(nil, nil),
		mp:      mp,
		fs:      nil,
		result:  r,
	})
	require.NoError(t, err)

	r.pending.Wait()
	require.NoError(t, r.getError())
	require.Len(t, r.persisted, 1)
}

func TestSinkPool_SubmitMultipleJobs(t *testing.T) {
	pool := NewSinkPool(3, 2)
	defer pool.Close()

	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	const numJobs = 5
	typs := []types.Type{types.T_int32.ToType()}

	for i := 0; i < numJobs; i++ {
		bat := testutils.MockBatch(typs, 10, 0, nil)
		cnBat := containers.ToCNBatch(bat)

		err = pool.Submit(&poolSinkJob{
			data:    []*batch.Batch{cnBat},
			factory: mockFactory(nil, nil),
			mp:      mp,
			fs:      nil,
			result:  r,
		})
		require.NoError(t, err)
	}

	r.pending.Wait()
	require.NoError(t, r.getError())
	require.Len(t, r.persisted, numJobs)
}

func TestSinkPool_SubmitSinkError(t *testing.T) {
	pool := NewSinkPool(2, 1)
	defer pool.Close()

	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	typs := []types.Type{types.T_int32.ToType()}
	bat := testutils.MockBatch(typs, 10, 0, nil)
	cnBat := containers.ToCNBatch(bat)

	sinkErr := fmt.Errorf("sink failure")
	err = pool.Submit(&poolSinkJob{
		data:    []*batch.Batch{cnBat},
		factory: mockFactory(sinkErr, nil),
		mp:      mp,
		fs:      nil,
		result:  r,
	})
	require.NoError(t, err)

	r.pending.Wait()
	require.ErrorContains(t, r.getError(), "sink failure")
}

func TestSinkPool_SubmitSyncError(t *testing.T) {
	pool := NewSinkPool(2, 1)
	defer pool.Close()

	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	typs := []types.Type{types.T_int32.ToType()}
	bat := testutils.MockBatch(typs, 10, 0, nil)
	cnBat := containers.ToCNBatch(bat)

	syncErr := fmt.Errorf("sync failure")
	activeName := objectio.MockObjectName().String()
	err = pool.Submit(&poolSinkJob{
		data: []*batch.Batch{cnBat},
		factory: func(*mpool.MPool, fileservice.FileService) FileSinker {
			return &mockFileSinker{syncErr: syncErr, activeName: activeName}
		},
		mp:     mp,
		fs:     nil,
		result: r,
	})
	require.NoError(t, err)

	r.pending.Wait()
	require.ErrorContains(t, r.getError(), "sync failure")
	r.mu.RLock()
	require.Equal(t, []string{activeName}, r.unpublished)
	r.mu.RUnlock()
}

func TestSinkPool_SubmitAfterError(t *testing.T) {
	pool := NewSinkPool(2, 1)
	defer pool.Close()

	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	// pre-set an error
	r.setError(fmt.Errorf("pre-existing error"))

	typs := []types.Type{types.T_int32.ToType()}
	bat := testutils.MockBatch(typs, 10, 0, nil)
	cnBat := containers.ToCNBatch(bat)

	err = pool.Submit(&poolSinkJob{
		data:    []*batch.Batch{cnBat},
		factory: mockFactory(nil, nil),
		mp:      mp,
		fs:      nil,
		result:  r,
	})
	require.Error(t, err)
	require.ErrorContains(t, err, "pre-existing error")
}

func TestSinkPool_SubmitContextCancelled(t *testing.T) {
	pool := NewSinkPool(1, 1)
	defer pool.Close()

	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	r := &pipelineResult{ctx: ctx, cancel: cancel}

	typs := []types.Type{types.T_int32.ToType()}

	bat := testutils.MockBatch(typs, 10, 0, nil)
	cnBat := containers.ToCNBatch(bat)

	err = pool.Submit(&poolSinkJob{
		data:    []*batch.Batch{cnBat},
		factory: mockFactory(nil, nil),
		mp:      mp,
		fs:      nil,
		result:  r,
	})
	require.Error(t, err)

	r.pending.Wait()
}

// ---------- Sink worker skips job on error ----------

func TestSinkPool_WorkerSkipsOnError(t *testing.T) {
	for _, queued := range []bool{false, true} {
		t.Run(map[bool]string{false: "failed_before_submit", true: "failed_while_queued"}[queued], func(t *testing.T) {
			pool := NewSinkPool(1, 1)
			defer pool.Close()
			// The mock batches allocate from the default pool.
			mp, err := common.DefaultAllocator, error(nil)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r := &pipelineResult{ctx: ctx, cancel: cancel}
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			releaseWorker := func() { releaseOnce.Do(func() { close(release) }) }
			defer releaseWorker() // Unblock the worker before pool.Close on FailNow.
			wantErr := fmt.Errorf("sink failure")
			first := &mockFileSinker{sinkErr: wantErr}
			makeBatch := func() *batch.Batch {
				return containers.ToCNBatch(testutils.MockBatch([]types.Type{types.T_int32.ToType()}, 1, 0, nil))
			}
			require.NoError(t, pool.Submit(&poolSinkJob{
				data: []*batch.Batch{makeBatch()}, mp: mp, result: r,
				factory: func(*mpool.MPool, fileservice.FileService) FileSinker {
					close(entered)
					<-release
					return first
				},
			}))
			select {
			case <-entered:
			case <-t.Context().Done():
				t.Fatal("sink worker did not start")
			}
			if !queued {
				releaseWorker()
				r.pending.Wait()
			}
			var secondCreated atomic.Bool
			err = pool.Submit(&poolSinkJob{
				data: []*batch.Batch{makeBatch()}, mp: mp, result: r,
				factory: func(*mpool.MPool, fileservice.FileService) FileSinker {
					secondCreated.Store(true)
					return &mockFileSinker{}
				},
			})
			if queued {
				require.NoError(t, err, "the second job must be accepted before the first fails")
			} else {
				require.ErrorIs(t, err, wantErr)
			}
			releaseWorker()
			r.pending.Wait()
			require.ErrorIs(t, r.getError(), wantErr)
			require.False(t, secondCreated.Load(), "failed work must not construct another sinker")
			require.True(t, first.closed.Load())
		})
	}
}

// ---------- SyncWorker skips on error ----------

func TestSinkPool_SyncWorkerSkipsOnError(t *testing.T) {
	pool := NewSinkPool(2, 1)
	defer pool.Close()

	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	typs := []types.Type{types.T_int32.ToType()}
	syncStart := make(chan struct{})
	syncBlock := make(chan struct{})
	var releaseOnce sync.Once
	releaseSync := func() { releaseOnce.Do(func() { close(syncBlock) }) }
	defer releaseSync()
	wantErr := fmt.Errorf("sync error")
	first := &mockFileSinker{syncErr: wantErr, syncStart: syncStart, syncBlock: syncBlock}
	second := &mockFileSinker{syncStart: make(chan struct{})}
	var factoryCount atomic.Int32
	factory := func(mp *mpool.MPool, fs fileservice.FileService) FileSinker {
		if factoryCount.Add(1) == 1 {
			return first
		}
		return second
	}

	// Submit 2 jobs: first has sync error, second should be skipped in sync worker
	bat1 := testutils.MockBatch(typs, 10, 0, nil)
	cnBat1 := containers.ToCNBatch(bat1)
	err = pool.Submit(&poolSinkJob{
		data:    []*batch.Batch{cnBat1},
		factory: factory,
		mp:      mp,
		fs:      nil,
		result:  r,
	})
	require.NoError(t, err)
	<-syncStart

	bat2 := testutils.MockBatch(typs, 10, 0, nil)
	cnBat2 := containers.ToCNBatch(bat2)
	err = pool.Submit(&poolSinkJob{
		data:    []*batch.Batch{cnBat2},
		factory: factory,
		mp:      mp,
		fs:      nil,
		result:  r,
	})
	require.NoError(t, err)
	// The first Sync is blocked, so only the test can receive the second job.
	// Return that same ownership token to the queue before releasing failure.
	var queued *poolSyncJob
	select {
	case queued = <-pool.syncChan:
	case <-t.Context().Done():
		t.Fatal("second sink job did not reach the sync queue")
	}
	pool.syncChan <- queued
	require.Same(t, second, queued.fSinker)
	releaseSync()
	r.pending.Wait()
	require.ErrorIs(t, r.getError(), wantErr)
	require.True(t, first.closed.Load())
	require.True(t, second.closed.Load(), "queued sinker must close even when its Sync is skipped")
	select {
	case <-second.syncStart:
		t.Fatal("a failed pipeline must not start another Sync")
	default:
	}
}

// ---------- Concurrent stress test ----------

func TestSinkPool_ConcurrentSubmit(t *testing.T) {
	pool := NewSinkPool(4, 2)
	defer pool.Close()

	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	r := &pipelineResult{ctx: ctx, cancel: cancel}

	typs := []types.Type{types.T_int32.ToType()}
	var wg sync.WaitGroup
	const goroutines = 8
	const jobsPerGoroutine = 3

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < jobsPerGoroutine; j++ {
				bat := testutils.MockBatch(typs, 5, 0, nil)
				cnBat := containers.ToCNBatch(bat)
				_ = pool.Submit(&poolSinkJob{
					data:    []*batch.Batch{cnBat},
					factory: mockFactory(nil, nil),
					mp:      mp,
					fs:      nil,
					result:  r,
				})
			}
		}()
	}

	wg.Wait()
	r.pending.Wait()
	require.NoError(t, r.getError())
	require.Len(t, r.persisted, goroutines*jobsPerGoroutine)
}

// ---------- Integration: Sinker with WithPipelineFlush ----------

func TestSinker_WithPipelineFlush_NoSortKey(t *testing.T) {
	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](
		proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	attrs, typs, seqnums := mockSchema(3, -1)

	factory := NewFSinkerImplFactory(
		seqnums,
		-1,    // no sort key
		false, // not primary key
		false,
		0,
	)

	sinker := NewSinker(
		-1,
		attrs,
		typs,
		factory,
		proc.Mp(),
		fs,
		WithMemorySizeThreshold(1), // force spill
		WithPipelineFlush(),
	)

	require.True(t, sinker.pipe.enabled)

	// write enough data to trigger spill
	for i := 0; i < 3; i++ {
		bat := testutils.MockBatch(typs, 8192, -1, nil)
		err = sinker.Write(context.Background(), containers.ToCNBatch(bat))
		assert.NoError(t, err)
	}

	err = sinker.Sync(context.Background())
	assert.NoError(t, err)

	rows := 0
	for j := 0; j < len(sinker.result.persisted); j++ {
		rows += int(sinker.result.persisted[j].Rows())
	}
	for j := 0; j < len(sinker.result.tail); j++ {
		rows += int(sinker.result.tail[j].RowCount())
	}
	require.Equal(t, 8192*3, rows)

	require.NoError(t, sinker.Close())
}

func TestSinker_WithPipelineFlush_WithSortKey(t *testing.T) {
	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](
		proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	attrs, typs, seqnums := mockSchema(3, 2)

	factory := NewFSinkerImplFactory(
		seqnums,
		2,
		true,
		false,
		0,
	)

	sinker := NewSinker(
		2,
		attrs,
		typs,
		factory,
		proc.Mp(),
		fs,
		WithMemorySizeThreshold(1), // force spill
		WithAllMergeSorted(),
		WithPipelineFlush(),
	)

	// Write only 1 batch so we get exactly 1 persisted object
	// (multiple persisted objects with merge sort is not yet implemented)
	bat := testutils.MockBatch(typs, 8192, 2, nil)
	err = sinker.Write(context.Background(), containers.ToCNBatch(bat))
	assert.NoError(t, err)

	err = sinker.Sync(context.Background())
	assert.NoError(t, err)

	rows := 0
	for j := 0; j < len(sinker.result.persisted); j++ {
		rows += int(sinker.result.persisted[j].Rows())
	}
	for j := 0; j < len(sinker.result.tail); j++ {
		rows += int(sinker.result.tail[j].RowCount())
	}
	require.Equal(t, 8192, rows)

	require.NoError(t, sinker.Close())
}

func TestSinker_WithPipelineFlush_WithSortKeyGroupsBlocks(t *testing.T) {
	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](
		proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	attrs, typs, seqnums := mockSchema(3, 2)

	factory := NewFSinkerImplFactory(
		seqnums,
		2,
		true,
		false,
		0,
	)

	sinker := NewSinker(
		2,
		attrs,
		typs,
		factory,
		proc.Mp(),
		fs,
		WithMemorySizeThreshold(1<<30),
		WithAllMergeSorted(),
		WithPipelineFlush(),
	)

	for i := 0; i < 3; i++ {
		bat := testutils.MockBatch(typs, 8192, 2, nil)
		err = sinker.Write(context.Background(), containers.ToCNBatch(bat))
		assert.NoError(t, err)
	}

	err = sinker.Sync(context.Background())
	assert.NoError(t, err)

	require.Len(t, sinker.result.persisted, 1)
	require.Equal(t, uint32(8192*3), sinker.result.persisted[0].Rows())
	require.Equal(t, uint32(3), sinker.result.persisted[0].BlkCnt())

	require.NoError(t, sinker.Close())
}

func TestSinker_WithPipelineFlush_Reset(t *testing.T) {
	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](
		proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	attrs, typs, seqnums := mockSchema(3, -1)

	factory := NewFSinkerImplFactory(
		seqnums,
		-1,
		false,
		false,
		0,
	)

	sinker := NewSinker(
		-1,
		attrs,
		typs,
		factory,
		proc.Mp(),
		fs,
		WithMemorySizeThreshold(1),
		WithPipelineFlush(),
	)

	// first round
	for i := 0; i < 2; i++ {
		bat := testutils.MockBatch(typs, 8192, -1, nil)
		err = sinker.Write(context.Background(), containers.ToCNBatch(bat))
		assert.NoError(t, err)
	}
	err = sinker.Sync(context.Background())
	assert.NoError(t, err)

	rows := 0
	for j := 0; j < len(sinker.result.persisted); j++ {
		rows += int(sinker.result.persisted[j].Rows())
	}
	for j := 0; j < len(sinker.result.tail); j++ {
		rows += int(sinker.result.tail[j].RowCount())
	}
	require.Equal(t, 8192*2, rows)

	// reset and do a second round
	sinker.Reset()
	require.Nil(t, sinker.pipe.result)

	for i := 0; i < 2; i++ {
		bat := testutils.MockBatch(typs, 8192, -1, nil)
		err = sinker.Write(context.Background(), containers.ToCNBatch(bat))
		assert.NoError(t, err)
	}
	err = sinker.Sync(context.Background())
	assert.NoError(t, err)

	rows = 0
	for j := 0; j < len(sinker.result.persisted); j++ {
		rows += int(sinker.result.persisted[j].Rows())
	}
	for j := 0; j < len(sinker.result.tail); j++ {
		rows += int(sinker.result.tail[j].RowCount())
	}
	require.Equal(t, 8192*2, rows)

	require.NoError(t, sinker.Close())
}

func TestSinkPool_SubmitCloseRace(t *testing.T) {
	// The mock batches allocate from the default pool.
	mp, err := common.DefaultAllocator, error(nil)
	require.NoError(t, err)

	typs := []types.Type{types.T_int32.ToType()}

	// Run multiple iterations to increase chance of exposing races.
	for iter := 0; iter < 50; iter++ {
		pool := NewSinkPool(2, 1)

		ctx, cancel := context.WithCancel(context.Background())
		r := &pipelineResult{ctx: ctx, cancel: cancel}

		var submitWg sync.WaitGroup
		const goroutines = 4

		for g := 0; g < goroutines; g++ {
			submitWg.Add(1)
			go func() {
				defer submitWg.Done()
				for i := 0; i < 10; i++ {
					bat := testutils.MockBatch(typs, 5, 0, nil)
					cnBat := containers.ToCNBatch(bat)
					_ = pool.Submit(&poolSinkJob{
						data:    []*batch.Batch{cnBat},
						factory: mockFactory(nil, nil),
						mp:      mp,
						fs:      nil,
						result:  r,
					})
				}
			}()
		}

		// Close concurrently with submitters
		pool.Close()
		submitWg.Wait()
		r.pending.Wait()
		cancel()
	}
}

func TestSinker_PipelineFlushKey(t *testing.T) {
	ctx := context.Background()

	// key not set
	val := ctx.Value(PipelineFlushKey)
	require.Nil(t, val)

	// key set to true
	ctx = context.WithValue(ctx, PipelineFlushKey, true)
	require.Equal(t, true, ctx.Value(PipelineFlushKey))
}

// Draining a pipeline does not finish the sinker lifecycle; it must remain
// usable for further writes. Close and Reset must release the derived context.
func TestSinkerPipelineContextLifecycle(t *testing.T) {
	for _, operation := range []string{"close", "reset"} {
		for _, failed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/failed=%t", operation, failed), func(t *testing.T) {
				parent, stop := context.WithCancel(context.Background())
				defer stop()
				ctx, cancel := context.WithCancel(parent)
				defer cancel()
				r := &pipelineResult{ctx: ctx, cancel: cancel}
				sinker := &Sinker{}
				sinker.pipe.enabled = true
				sinker.pipe.result = r
				var wantErr error
				if failed {
					wantErr = fmt.Errorf("pipeline failure")
					r.setError(wantErr)
				} else {
					require.NoError(t, sinker.drainPipeline())
					require.NoError(t, ctx.Err(), "a drain must allow subsequent writes")
				}
				if operation == "close" {
					require.ErrorIs(t, sinker.Close(), wantErr)
					require.ErrorIs(t, sinker.Close(), wantErr)
				} else {
					sinker.Reset()
					require.Nil(t, sinker.pipe.result)
					sinker.Reset()
				}
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				require.NoError(t, parent.Err(), "cleanup must not cancel the parent")
			})
		}
	}
}

func TestSinkerPipelineContextReleasedAfterWrite(t *testing.T) {
	for _, operation := range []string{"close", "reset"} {
		t.Run(operation, func(t *testing.T) {
			proc := testutil.NewProc(t)
			fs, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			attrs, typs, seqnums := mockSchema(3, 2)
			sinker := NewSinker(-1, attrs, typs,
				NewFSinkerImplFactory(seqnums, -1, false, false, 0), proc.Mp(), fs,
				WithPipelineFlush(), WithMemorySizeThreshold(1))
			t.Cleanup(func() { _ = sinker.Close() })
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			for i := 0; i < 2; i++ {
				bat := testutils.MockBatch(typs, 100, 2, nil)
				require.NoError(t, sinker.Write(parent, containers.ToCNBatch(bat)))
				bat.Close()
				r := sinker.pipe.result
				require.NotNil(t, r)
				require.NoError(t, sinker.Sync(parent))
				rows := 0
				for _, stats := range sinker.result.persisted {
					rows += int(stats.Rows())
				}
				require.Equal(t, 100, rows)
				if operation == "close" {
					require.NoError(t, sinker.Close())
				} else {
					sinker.Reset()
				}
				require.ErrorIs(t, r.ctx.Err(), context.Canceled)
				if operation == "close" {
					break
				}
			}
		})
	}
}
