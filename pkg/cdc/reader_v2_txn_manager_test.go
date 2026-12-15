// Copyright 2024 Matrix Origin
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

package cdc

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mockSinker for testing
type mockSinker struct {
	beginCalled    bool
	commitCalled   bool
	rollbackCalled bool
	dummyCalled    bool
	releaseCalled  bool
	clearCalled    bool
	err            error
	releaseErr     error
	rollbackErr    error // Error to return when SendRollback is called
}

func (m *mockSinker) Run(ctx context.Context, ar *ActiveRoutine)    {}
func (m *mockSinker) Sink(ctx context.Context, data *DecoderOutput) {}
func (m *mockSinker) Close()                                        {}

func (m *mockSinker) SendBegin() {
	m.beginCalled = true
}

func (m *mockSinker) SendCommit() {
	m.commitCalled = true
}

func (m *mockSinker) SendRollback() {
	m.rollbackCalled = true
	if m.rollbackErr != nil {
		m.err = m.rollbackErr
	}
}

func (m *mockSinker) SendDummy() {
	m.dummyCalled = true
}

func (m *mockSinker) releaseTargetOwnership() error {
	m.releaseCalled = true
	return m.releaseErr
}

func (m *mockSinker) Error() error {
	return m.err
}

func (m *mockSinker) ClearError() {
	m.clearCalled = true
	m.err = nil
}

func (m *mockSinker) Reset() {}

func (m *mockSinker) reset() {
	m.beginCalled = false
	m.commitCalled = false
	m.rollbackCalled = false
	m.dummyCalled = false
	m.releaseCalled = false
	m.clearCalled = false
	m.err = nil
	m.releaseErr = nil
	m.rollbackErr = nil
}

type recordingSinker struct {
	mu          sync.Mutex
	ops         []string
	err         error
	rollbackErr error
	commitErr   error
	beginErr    error
}

func newRecordingSinker() *recordingSinker {
	return &recordingSinker{}
}

func (s *recordingSinker) record(op string) {
	s.mu.Lock()
	s.ops = append(s.ops, op)
	s.mu.Unlock()
}

func (s *recordingSinker) opsSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]string, len(s.ops))
	copy(cp, s.ops)
	return cp
}

func (s *recordingSinker) resetOps() {
	s.mu.Lock()
	s.ops = nil
	s.mu.Unlock()
}

func (s *recordingSinker) setError(err error) {
	s.mu.Lock()
	s.err = err
	s.mu.Unlock()
}

func (s *recordingSinker) setCommitError(err error) {
	s.mu.Lock()
	s.commitErr = err
	s.mu.Unlock()
}

func (s *recordingSinker) setRollbackError(err error) {
	s.mu.Lock()
	s.rollbackErr = err
	s.mu.Unlock()
}

func (s *recordingSinker) setBeginError(err error) {
	s.mu.Lock()
	s.beginErr = err
	s.mu.Unlock()
}

func (s *recordingSinker) Run(context.Context, *ActiveRoutine)  {}
func (s *recordingSinker) Sink(context.Context, *DecoderOutput) {}
func (s *recordingSinker) Close()                               {}
func (s *recordingSinker) Reset()                               {}

func (s *recordingSinker) SendBegin() {
	var err error
	s.mu.Lock()
	s.ops = append(s.ops, "begin")
	err = s.beginErr
	s.mu.Unlock()
	if err != nil {
		s.setError(err)
	}
}

func (s *recordingSinker) SendCommit() {
	var err error
	s.mu.Lock()
	s.ops = append(s.ops, "commit")
	err = s.commitErr
	s.mu.Unlock()
	if err != nil {
		s.setError(err)
	}
}

func (s *recordingSinker) SendDummy() {
	s.record("dummy")
}

func (s *recordingSinker) SendRollback() {
	var rollbackErr error
	s.mu.Lock()
	rollbackErr = s.rollbackErr
	s.mu.Unlock()

	s.record("rollback")
	if rollbackErr != nil {
		s.setError(rollbackErr)
	}
}

func (s *recordingSinker) Error() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *recordingSinker) ClearError() {
	s.record("clear")
	s.setError(nil)
	// Note: We don't clear commitErr/rollbackErr/beginErr here because
	// these are test-injected errors that should persist across retries.
	// Only the current error state (s.err) is cleared.
}

// mockWatermarkUpdater for testing
type mockWatermarkUpdater struct {
	watermarks             map[string]types.TS
	updateCalled           bool
	updateOwnerFence       *OwnerFence
	updateSourceGeneration uint64
	getFromCacheErr        error

	onPublish func()
}

func newMockWatermarkUpdater() *mockWatermarkUpdater {
	return &mockWatermarkUpdater{
		watermarks: make(map[string]types.TS),
	}
}

func (m *mockWatermarkUpdater) RemoveCachedWM(
	ctx context.Context, key *WatermarkKey, mode WatermarkCleanupMode,
) error {
	delete(m.watermarks, m.keyString(key))
	return nil
}

func (m *mockWatermarkUpdater) UpdateWatermarkErrMsg(ctx context.Context, key *WatermarkKey, errMsg string, errorCtx *ErrorContext) error {
	return nil
}

func (m *mockWatermarkUpdater) GetFromCache(ctx context.Context, key *WatermarkKey) (types.TS, error) {
	if m.getFromCacheErr != nil {
		return types.TS{}, m.getFromCacheErr
	}
	ts, ok := m.watermarks[m.keyString(key)]
	if !ok {
		return types.TS{}, moerr.NewInternalError(ctx, "watermark not found")
	}
	return ts, nil
}

func (m *mockWatermarkUpdater) GetOrAddCommitted(ctx context.Context, key *WatermarkKey, watermark *types.TS) (types.TS, error) {
	keyStr := m.keyString(key)
	if ts, ok := m.watermarks[keyStr]; ok {
		return ts, nil
	}
	m.watermarks[keyStr] = *watermark
	return *watermark, nil
}

func (m *mockWatermarkUpdater) UpdateWatermarkOnly(ctx context.Context, key *WatermarkKey, watermark *types.TS) error {
	m.updateCalled = true
	m.updateOwnerFence, _ = ctx.Value(watermarkOwnerFenceContextKey{}).(*OwnerFence)
	m.updateSourceGeneration, _ = ctx.Value(watermarkSourceTableIDContextKey{}).(uint64)
	m.watermarks[m.keyString(key)] = *watermark
	if m.onPublish != nil {
		m.onPublish()
	}
	return nil
}

func (m *mockWatermarkUpdater) IsCircuitBreakerOpen(key *WatermarkKey) bool {
	return false
}

func (m *mockWatermarkUpdater) GetCommitFailureCount(key *WatermarkKey) uint32 {
	return 0
}

func (m *mockWatermarkUpdater) keyString(key *WatermarkKey) string {
	return key.TaskId + ":" + key.DBName + ":" + key.TableName
}

func TestNewTransactionManager(t *testing.T) {
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()

	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	assert.NotNil(t, tm)
	assert.Equal(t, sinker, tm.sinker)
	assert.Equal(t, updater, tm.watermarkUpdater)
	assert.Equal(t, uint64(1), tm.accountId)
	assert.Equal(t, "task1", tm.taskId)
	assert.Equal(t, "db1", tm.dbName)
	assert.Equal(t, "table1", tm.tableName)
	assert.Nil(t, tm.tracker)
}

func TestTransactionManager_BeginTransaction(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	err := tm.BeginTransaction(ctx, fromTs, toTs)

	assert.NoError(t, err)
	assert.True(t, sinker.beginCalled)
	assert.NotNil(t, tm.tracker)
	assert.True(t, tm.tracker.hasBegin)
	assert.False(t, tm.tracker.hasCommitted)
	assert.False(t, tm.tracker.hasRolledBack)
}

func TestTransactionManager_BeginTransaction_WithError(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	sinker.err = moerr.NewInternalError(ctx, "test error")
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	err := tm.BeginTransaction(ctx, fromTs, toTs)

	assert.Error(t, err)
	assert.True(t, sinker.beginCalled)
	// Tracker is created but not marked as begun due to error
	assert.NotNil(t, tm.tracker)
	assert.False(t, tm.tracker.hasBegin)
}

func TestTransactionManager_BeginTransaction_RollsBackUnfinished(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	oldFrom := types.TS{}
	oldTo := (&oldFrom).Next()
	pending := NewTransactionTracker(oldFrom, oldTo)
	pending.MarkBegin()
	tm.tracker = pending

	newFrom := oldTo
	newTo := (&newFrom).Next()
	err := tm.BeginTransaction(ctx, newFrom, newTo)
	require.NoError(t, err)

	require.NotEqual(t, pending, tm.tracker)
	require.NotNil(t, tm.tracker)
	assert.Equal(t, newFrom, tm.tracker.GetFromTs())
	assert.Equal(t, newTo, tm.tracker.GetToTs())

	require.Equal(t, []string{"clear", "rollback", "dummy", "begin", "dummy"}, sinker.opsSnapshot())
}

func TestTransactionManager_CommitTransaction(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin first
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)

	// Reset sinker state
	sinker.reset()

	// Commit
	err = tm.CommitTransaction(ctx)

	assert.NoError(t, err)
	assert.True(t, sinker.commitCalled)
	assert.True(t, sinker.dummyCalled)
	assert.True(t, updater.updateCalled)
	assert.True(t, sinker.releaseCalled)
	// Note: tracker is set to nil after successful commit, so we can't check its state
	// The commit success is verified by checking external effects (sinker, watermark)

	// Verify watermark was updated
	wm, err := updater.GetFromCache(ctx, tm.watermarkKey)
	assert.NoError(t, err)
	assert.Equal(t, toTs, wm)
}

func TestTransactionManager_CommitTransactionWithoutWatermark(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := types.BuildTS(2, 0)
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs))
	require.NoError(t, tm.CommitTransactionWithoutWatermark(ctx))

	assert.True(t, sinker.commitCalled)
	assert.True(t, sinker.dummyCalled)
	assert.False(t, updater.updateCalled)
	assert.True(t, sinker.releaseCalled)
	assert.Nil(t, tm.GetTracker())
	_, err := updater.GetFromCache(ctx, tm.watermarkKey)
	require.Error(t, err)
}

func TestTransactionManager_CommitPropagatesTargetReleaseFailure(t *testing.T) {
	ctx := context.Background()
	releaseErr := moerr.NewInternalError(ctx, "release target ownership")
	sinker := &mockSinker{releaseErr: releaseErr}
	tm := NewTransactionManager(
		sinker, newMockWatermarkUpdater(), 1, "task1", "db1", "table1")

	require.NoError(t, tm.BeginTransaction(ctx, types.TS{}, types.BuildTS(2, 0)))
	err := tm.CommitTransactionWithoutWatermark(ctx)
	require.ErrorIs(t, err, releaseErr)
	require.True(t, sinker.commitCalled)
	require.True(t, sinker.releaseCalled)
	require.NotNil(t, tm.GetTracker())
	require.True(t, tm.GetTracker().NeedsRollback())
}

func TestTransactionManagerCarriesOwnerFenceToWatermark(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")
	checks := 0
	fence := NewOwnerFenceForGeneration(time.UnixMicro(1), func(context.Context) error {
		checks++
		return nil
	})
	tm.SetOwnerFence(fence)
	tm.SetWatermarkGeneration(12)
	require.NoError(t, tm.BeginTransaction(ctx, types.TS{}, types.BuildTS(2, 0)))
	require.NoError(t, tm.CommitTransaction(ctx))
	require.True(t, sinker.commitCalled)
	require.True(t, updater.updateCalled)
	require.Same(t, fence, updater.updateOwnerFence)
	require.Equal(t, uint64(12), updater.updateSourceGeneration)
	require.True(t, sinker.releaseCalled)
	require.Zero(t, checks,
		"target-lock acquisition owns synchronous validation; commit must not add hot-path checks")
}

func TestTransactionManager_CommitTransaction_WithoutBegin(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	// Commit without begin should not error
	err := tm.CommitTransaction(ctx)

	assert.NoError(t, err)
	assert.False(t, sinker.commitCalled)
}

func TestTransactionManager_CommitTransaction_WithError(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin first
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)

	// Set error for commit
	sinker.err = moerr.NewInternalError(ctx, "commit error")

	// Commit should fail
	err = tm.CommitTransaction(ctx)

	assert.Error(t, err)
	assert.True(t, sinker.commitCalled)
	assert.True(t, sinker.releaseCalled)
	assert.False(t, tm.tracker.hasCommitted)
	assert.True(t, tm.tracker.NeedsRollback())
}

func TestTransactionManager_EnsureCleanup_AfterCommitFailure(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs))

	commitErr := moerr.NewInternalError(ctx, "commit error")
	sinker.setError(commitErr)

	err := tm.CommitTransaction(ctx)
	require.ErrorIs(t, err, commitErr)
	require.True(t, tm.tracker.NeedsRollback())

	err = tm.EnsureCleanup(ctx)
	require.NoError(t, err)
	require.False(t, tm.tracker.NeedsRollback())

	require.Equal(t, []string{
		"begin",
		"dummy",
		"commit",
		"dummy",
		"clear",
		"rollback",
		"dummy",
	}, sinker.opsSnapshot())
	require.NoError(t, sinker.Error())
}

func TestTransactionManager_RollbackTransaction(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin first
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)

	// Reset sinker state
	sinker.reset()

	// Rollback
	err = tm.RollbackTransaction(ctx)

	assert.NoError(t, err)
	assert.True(t, sinker.clearCalled)
	assert.True(t, sinker.rollbackCalled)
	assert.True(t, sinker.dummyCalled)
	assert.True(t, tm.tracker.hasRolledBack)
	assert.False(t, tm.tracker.NeedsRollback())
}

func TestTransactionManager_RollbackTransaction_WithoutBegin(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	// Rollback without begin should not error
	err := tm.RollbackTransaction(ctx)

	assert.NoError(t, err)
	assert.False(t, sinker.rollbackCalled)
}

func TestTransactionManager_RollbackTransaction_WithError(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin first
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)

	// Set error to be returned when SendRollback is called
	sinker.rollbackErr = moerr.NewInternalError(ctx, "rollback error")

	// Rollback should return error but still mark as rolled back
	err = tm.RollbackTransaction(ctx)

	assert.Error(t, err)
	assert.True(t, sinker.rollbackCalled)
	assert.True(t, tm.tracker.hasRolledBack)
}

func TestTransactionManager_EnsureCleanup_NoRollbackNeeded(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin and commit
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)

	err = tm.CommitTransaction(ctx)
	assert.NoError(t, err)

	// Reset sinker state
	sinker.reset()

	// Ensure cleanup should not rollback
	err = tm.EnsureCleanup(ctx)

	assert.NoError(t, err)
	assert.False(t, sinker.rollbackCalled)
}

func TestTransactionManager_EnsureCleanup_RollbackNeeded(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin but don't commit
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)

	// Reset sinker state
	sinker.reset()

	// Ensure cleanup should rollback
	err = tm.EnsureCleanup(ctx)

	assert.NoError(t, err)
	assert.True(t, sinker.rollbackCalled)
}

func TestTransactionManager_EnsureCleanup_GetFromCacheFails(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	updater.getFromCacheErr = moerr.NewInternalError(ctx, "cache error")
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin but don't commit
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)

	// Reset sinker state
	sinker.reset()

	// Ensure cleanup should still rollback based on tracker state
	err = tm.EnsureCleanup(ctx)

	assert.NoError(t, err)
	assert.True(t, sinker.rollbackCalled)
}

func TestTransactionManager_EnsureCleanup_WatermarkMismatch(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Initialize watermark with fromTs
	updater.UpdateWatermarkOnly(ctx, tm.watermarkKey, &fromTs)

	// Begin transaction
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)

	// Manually mark as committed (simulate crash after commit but before watermark update)
	tm.tracker.MarkCommit()

	// But don't update watermark to toTs
	// Reset sinker state
	sinker.reset()

	// Ensure cleanup should detect watermark mismatch and rollback
	err = tm.EnsureCleanup(ctx)

	assert.NoError(t, err)
	assert.True(t, sinker.rollbackCalled)
}

func TestTransactionManager_EnsureCleanup_WatermarkMismatch_Idempotent(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs))
	require.NoError(t, updater.UpdateWatermarkOnly(ctx, tm.watermarkKey, &fromTs))

	tm.tracker.MarkCommit()

	sinker.resetOps()

	err := tm.EnsureCleanup(ctx)
	require.NoError(t, err)
	require.False(t, tm.tracker.NeedsRollback())
	require.Equal(t, []string{"clear", "rollback", "dummy"}, sinker.opsSnapshot())

	err = tm.EnsureCleanup(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"clear", "rollback", "dummy"}, sinker.opsSnapshot())
}

func TestTransactionManager_Reset(t *testing.T) {
	ctx := context.Background()
	sinker := &mockSinker{}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin transaction
	err := tm.BeginTransaction(ctx, fromTs, toTs)
	assert.NoError(t, err)
	assert.NotNil(t, tm.tracker)

	// Reset
	tm.Reset()

	assert.Nil(t, tm.tracker)
}

// TestTransactionManager_BeginTransaction_Concurrent tests concurrent BeginTransaction calls
// Only one should succeed, others should handle rollback of previous transaction
func TestTransactionManager_BeginTransaction_Concurrent(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs1 := (&fromTs).Next()
	toTs2 := (&toTs1).Next()
	toTs3 := (&toTs2).Next()

	// Begin first transaction
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs1))
	sinker.resetOps()

	// Concurrently start multiple new transactions
	const numGoroutines = 10
	var wg sync.WaitGroup
	successCount := int32(0)
	errCh := make(chan error, numGoroutines)

	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func(idx int) {
			defer wg.Done()
			toTs := toTs2
			if idx%2 == 0 {
				toTs = toTs3
			}
			err := tm.BeginTransaction(ctx, toTs1, toTs)
			if err == nil {
				atomic.AddInt32(&successCount, 1)
			}
			errCh <- err
		}(i)
	}

	wg.Wait()
	close(errCh)

	// At least one should succeed, and all should handle rollback properly
	require.GreaterOrEqual(t, successCount, int32(1), "at least one BeginTransaction should succeed")
	require.LessOrEqual(t, successCount, int32(numGoroutines), "not all should succeed")

	// Verify all errors are nil (rollback succeeded)
	for err := range errCh {
		require.NoError(t, err, "all BeginTransaction calls should succeed after rollback")
	}

	// Verify operations: each successful Begin should have rollback + begin
	ops := sinker.opsSnapshot()
	rollbackCount := 0
	beginCount := 0
	for _, op := range ops {
		if op == "rollback" {
			rollbackCount++
		} else if op == "begin" {
			beginCount++
		}
	}

	require.Equal(t, beginCount, int(successCount), "begin count should match success count")
	require.GreaterOrEqual(t, rollbackCount, 1, "at least one rollback should occur")
}

// TestTransactionManager_EnsureCleanup_Concurrent tests concurrent EnsureCleanup calls
// Should be idempotent and not cause duplicate rollbacks
func TestTransactionManager_EnsureCleanup_Concurrent(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin transaction but don't commit
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs))
	sinker.resetOps()

	// Concurrently call EnsureCleanup
	const numGoroutines = 20
	var wg sync.WaitGroup
	errCh := make(chan error, numGoroutines)

	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			errCh <- tm.EnsureCleanup(ctx)
		}()
	}

	wg.Wait()
	close(errCh)

	// All should succeed
	for err := range errCh {
		require.NoError(t, err, "all EnsureCleanup calls should succeed")
	}

	// Verify only one rollback occurred (idempotent)
	ops := sinker.opsSnapshot()
	rollbackCount := 0
	for _, op := range ops {
		if op == "rollback" {
			rollbackCount++
		}
	}

	require.Equal(t, 1, rollbackCount, "only one rollback should occur despite concurrent calls")
	require.False(t, tm.tracker.NeedsRollback(), "tracker should be clean after EnsureCleanup")
}

// TestTransactionManager_BeginTransaction_NeedsRollback_RollbackFailure tests that
// when BeginTransaction detects NeedsRollback and attempts rollback, but rollback fails,
// the BeginTransaction should return the rollback error
func TestTransactionManager_BeginTransaction_NeedsRollback_RollbackFailure(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs1 := (&fromTs).Next()
	toTs2 := (&toTs1).Next()

	// Begin first transaction (this sets hasBegin=true)
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs1))
	sinker.resetOps()
	// Don't commit - tracker should need rollback (hasBegin && !hasCommitted && !hasRolledBack)
	require.True(t, tm.tracker.NeedsRollback(), "tracker should need rollback after begin without commit")

	// Set rollback to fail
	rollbackErr := moerr.NewInternalError(ctx, "rollback failed")
	sinker.setRollbackError(rollbackErr)

	// Try to begin new transaction - should fail due to rollback failure
	err := tm.BeginTransaction(ctx, toTs1, toTs2)
	require.Error(t, err)
	require.ErrorIs(t, err, rollbackErr)

	// Verify rollback was attempted
	ops := sinker.opsSnapshot()
	require.Contains(t, ops, "rollback", "rollback should be attempted")
	require.NotContains(t, ops, "begin", "new begin should not be called due to rollback failure")

	// Tracker should still need rollback (even though rollback failed, it was marked as rolled back to prevent retry loops)
	require.False(t, tm.tracker.NeedsRollback(), "tracker should be marked as rolled back even if rollback failed")
	require.True(t, tm.tracker.hasRolledBack, "tracker should have hasRolledBack=true after rollback attempt")
}

// TestTransactionManager_WatermarkMismatch_RollbackFailure tests that when
// EnsureCleanup detects watermark mismatch and attempts rollback, but rollback fails,
// the error is returned and state is consistent
func TestTransactionManager_WatermarkMismatch_RollbackFailure(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Initialize watermark with fromTs (not toTs)
	require.NoError(t, updater.UpdateWatermarkOnly(ctx, tm.watermarkKey, &fromTs))

	// Begin transaction and mark as committed (simulating crash after commit but before watermark update)
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs))
	tm.tracker.MarkCommit()
	tm.tracker.MarkWatermarkUpdated()
	sinker.resetOps()

	// Set rollback to fail
	rollbackErr := moerr.NewInternalError(ctx, "rollback failed")
	sinker.setRollbackError(rollbackErr)

	// EnsureCleanup should detect watermark mismatch and attempt rollback
	err := tm.EnsureCleanup(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, rollbackErr)

	// Verify rollback was attempted
	ops := sinker.opsSnapshot()
	require.Contains(t, ops, "rollback", "rollback should be attempted")
	require.Contains(t, ops, "clear", "clear should be called before rollback")

	// Tracker should still be marked as rolled back (even if rollback failed)
	// This prevents infinite retry loops
	require.True(t, tm.tracker.hasRolledBack, "tracker should be marked as rolled back even if rollback failed")
}

// TestTransactionManager_GetFromCacheFails_NeedsRollback_RollbackFailure tests that when
// EnsureCleanup's GetFromCache fails, it falls back to tracker state, but if rollback fails,
// the error is returned
func TestTransactionManager_GetFromCacheFails_NeedsRollback_RollbackFailure(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Begin transaction but don't commit
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs))
	sinker.resetOps()

	// Set GetFromCache to fail
	cacheErr := moerr.NewInternalError(ctx, "cache error")
	updater.getFromCacheErr = cacheErr

	// Set rollback to fail
	rollbackErr := moerr.NewInternalError(ctx, "rollback failed")
	sinker.setRollbackError(rollbackErr)

	// EnsureCleanup should fall back to tracker state and attempt rollback
	err := tm.EnsureCleanup(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, rollbackErr)

	// Verify rollback was attempted
	ops := sinker.opsSnapshot()
	require.Contains(t, ops, "rollback", "rollback should be attempted")

	// Tracker should be marked as rolled back
	require.True(t, tm.tracker.hasRolledBack, "tracker should be marked as rolled back")
}

// TestTransactionManager_EnsureCleanup_WatermarkMismatch_Concurrent tests concurrent
// EnsureCleanup calls when watermark mismatch is detected, verifying idempotency
func TestTransactionManager_EnsureCleanup_WatermarkMismatch_Concurrent(t *testing.T) {
	ctx := context.Background()
	sinker := newRecordingSinker()
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs := (&fromTs).Next()

	// Initialize watermark with fromTs (not toTs)
	require.NoError(t, updater.UpdateWatermarkOnly(ctx, tm.watermarkKey, &fromTs))

	// Begin transaction and mark as committed
	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs))
	tm.tracker.MarkCommit()
	tm.tracker.MarkWatermarkUpdated()
	sinker.resetOps()

	// Concurrently call EnsureCleanup
	const numGoroutines = 15
	var wg sync.WaitGroup
	errCh := make(chan error, numGoroutines)

	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			errCh <- tm.EnsureCleanup(ctx)
		}()
	}

	wg.Wait()
	close(errCh)

	// All should succeed
	for err := range errCh {
		require.NoError(t, err, "all EnsureCleanup calls should succeed")
	}

	// Verify only one rollback occurred (idempotent)
	ops := sinker.opsSnapshot()
	rollbackCount := 0
	for _, op := range ops {
		if op == "rollback" {
			rollbackCount++
		}
	}

	require.Equal(t, 1, rollbackCount, "only one rollback should occur despite concurrent calls and watermark mismatch")
	require.False(t, tm.tracker.NeedsRollback(), "tracker should be clean after EnsureCleanup")
}

// blockingRollbackSinker holds the first rollback until the test explicitly
// releases it, simulating a slow downstream without scheduler-dependent sleeps.
type blockingRollbackSinker struct {
	*recordingSinker
	rollbackEntered chan struct{}
	releaseRollback <-chan struct{}
	once            sync.Once
}

func (s *blockingRollbackSinker) SendRollback() {
	s.once.Do(func() {
		close(s.rollbackEntered)
		<-s.releaseRollback
	})
	s.recordingSinker.SendRollback()
}

// TestTransactionManager_SlowSinker_NoDeadlock ensures that even with a slow sinker,
// concurrent begins do not deadlock; at worst, they serialize and take slightly longer.
func TestTransactionManager_SlowSinker_NoDeadlock(t *testing.T) {
	t.Parallel()
	// This deadline is only a deadlock watchdog, not a throughput assertion.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	releaseRollback := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseRollback) }) }
	t.Cleanup(release)
	sinker := &blockingRollbackSinker{
		recordingSinker: newRecordingSinker(),
		rollbackEntered: make(chan struct{}),
		releaseRollback: releaseRollback,
	}
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task1", "db1", "table1")

	fromTs := types.TS{}
	toTs1 := (&fromTs).Next()
	toTs2 := (&toTs1).Next()

	require.NoError(t, tm.BeginTransaction(ctx, fromTs, toTs1))
	sinker.resetOps()

	const numGoroutines = 8
	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	done := make(chan struct{})
	start := make(chan struct{})
	errCh := make(chan error, numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			<-start
			// Repeatedly attempt begin on a new range; should not deadlock
			errCh <- tm.BeginTransaction(ctx, toTs1, toTs2)
		}()
	}
	close(start)

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-sinker.rollbackEntered:
	case <-ctx.Done():
		t.Fatal("concurrent begin did not reach rollback; possible recursive-lock deadlock")
	}
	// The slow rollback must retain the manager lock. No caller may finish
	// or emit another transaction operation until the downstream is released.
	if tm.mu.TryLock() {
		tm.mu.Unlock()
		t.Fatal("transaction manager lock was released during rollback")
	}
	require.Equal(t, []string{"clear"}, sinker.opsSnapshot())
	select {
	case err := <-errCh:
		t.Fatalf("begin completed before rollback was released: %v", err)
	default:
	}
	release()

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("timeout indicates potential deadlock with slow sinker")
	}
	for range numGoroutines {
		require.NoError(t, <-errCh)
	}
	expected := make([]string, 0, 5*numGoroutines)
	for range numGoroutines {
		expected = append(expected, "clear", "rollback", "dummy", "begin", "dummy")
	}
	require.Equal(t, expected, sinker.opsSnapshot(), "each begin must serialize rollback and its next begin")
	require.Equal(t, toTs1, tm.tracker.GetFromTs())
	require.Equal(t, toTs2, tm.tracker.GetToTs())
	require.True(t, tm.tracker.NeedsRollback(), "the final begin remains active")
}
