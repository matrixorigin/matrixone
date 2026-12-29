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

package gc

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mockFileService is a mock implementation of fileservice.FileService for testing
type mockFileService struct {
	fileservice.FileService
	deletedFiles      sync.Map // map[string]int to track delete count per file
	deleteCount       atomic.Int64
	deleteCalls       atomic.Int64
	deleteDelay       time.Duration
	deleteBarrier     chan struct{}
	deleteBarrierSize int64
}

func newMockFileService() *mockFileService {
	return &mockFileService{}
}

func (m *mockFileService) Delete(ctx context.Context, filePaths ...string) error {
	deleteCalls := m.deleteCalls.Add(1)
	if m.deleteBarrier != nil {
		if deleteCalls == m.deleteBarrierSize {
			close(m.deleteBarrier)
		}
		select {
		case <-m.deleteBarrier:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	if m.deleteDelay > 0 {
		time.Sleep(m.deleteDelay)
	}
	for _, path := range filePaths {
		m.deleteCount.Add(1)
		// Track how many times each file is deleted
		if val, ok := m.deletedFiles.Load(path); ok {
			m.deletedFiles.Store(path, val.(int)+1)
		} else {
			m.deletedFiles.Store(path, 1)
		}
	}
	return nil
}

func (m *mockFileService) getDeletedFiles() map[string]int {
	result := make(map[string]int)
	m.deletedFiles.Range(func(key, value interface{}) bool {
		result[key.(string)] = value.(int)
		return true
	})
	return result
}

// TestDeleterDeduplication tests that duplicate files are handled correctly
// This test verifies the fix for the issue where filesToGC contained duplicate files
func TestDeleterDeduplication(t *testing.T) {
	mockFS := newMockFileService()

	// Save original values and restore after test
	origBatchSize := deleteBatchSize
	origWorkerNum := deleteWorkerNum
	defer func() {
		deleteBatchSize = origBatchSize
		deleteWorkerNum = origWorkerNum
	}()

	SetDeleteBatchSize(10)
	SetDeleteWorkerNum(1)

	deleter := NewDeleter(mockFS)

	// Create a list with duplicate files (simulating the bug scenario)
	// In the original bug, the same object could appear multiple times
	// because it was referenced by multiple tables
	paths := []string{
		"object1.data",
		"object2.data",
		"object1.data", // duplicate
		"object3.data",
		"object2.data", // duplicate
		"object1.data", // duplicate
		"object4.data",
	}

	ctx := context.Background()
	err := deleter.DeleteMany(ctx, "test-dedup", paths)
	require.NoError(t, err)

	// Verify that all files were deleted (including duplicates in this case,
	// since deduplication should happen before calling DeleteMany)
	deletedFiles := mockFS.getDeletedFiles()

	// The deleter itself doesn't deduplicate - that's done in ExecuteGlobalCheckpointBasedGC
	// So we expect all 7 delete operations
	assert.Equal(t, int64(7), mockFS.deleteCount.Load())

	// Each unique file should have been deleted the number of times it appeared
	assert.Equal(t, 3, deletedFiles["object1.data"])
	assert.Equal(t, 2, deletedFiles["object2.data"])
	assert.Equal(t, 1, deletedFiles["object3.data"])
	assert.Equal(t, 1, deletedFiles["object4.data"])
}

// TestDeleterConcurrentDelete tests concurrent deletion with multiple workers
func TestDeleterConcurrentDelete(t *testing.T) {
	mockFS := newMockFileService()
	const batchCount = int64(4)
	mockFS.deleteBarrier = make(chan struct{})
	mockFS.deleteBarrierSize = batchCount

	// Save original values and restore after test
	origBatchSize := deleteBatchSize
	origWorkerNum := deleteWorkerNum
	defer func() {
		deleteBatchSize = origBatchSize
		deleteWorkerNum = origWorkerNum
	}()

	SetDeleteBatchSize(5)
	SetDeleteWorkerNum(4)

	deleter := NewDeleter(mockFS)

	// Create 20 files to delete (will be split into 4 batches of 5)
	paths := make([]string, 20)
	for i := 0; i < 20; i++ {
		paths[i] = fmt.Sprintf("object%d.data", i)
	}

	// No batch can finish until all four Delete calls have entered the barrier.
	// This proves that the batches overlap without relying on scheduler timing.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := deleter.DeleteMany(ctx, "test-concurrent", paths)

	require.NoError(t, err)

	// Verify all four batches ran and all files were deleted.
	assert.Equal(t, batchCount, mockFS.deleteCalls.Load())
	assert.Equal(t, int64(20), mockFS.deleteCount.Load())

	// Verify each file was deleted exactly once
	deletedFiles := mockFS.getDeletedFiles()
	for i := 0; i < 20; i++ {
		fileName := fmt.Sprintf("object%d.data", i)
		assert.Equal(t, 1, deletedFiles[fileName],
			"File %s should be deleted exactly once", fileName)
	}
}

// TestDeleterSingleWorker tests that single worker mode works correctly
func TestDeleterSingleWorker(t *testing.T) {
	mockFS := newMockFileService()

	// Save original values and restore after test
	origBatchSize := deleteBatchSize
	origWorkerNum := deleteWorkerNum
	defer func() {
		deleteBatchSize = origBatchSize
		deleteWorkerNum = origWorkerNum
	}()

	SetDeleteBatchSize(5)
	SetDeleteWorkerNum(1) // Single worker

	deleter := NewDeleter(mockFS)

	paths := make([]string, 10)
	for i := 0; i < 10; i++ {
		paths[i] = fmt.Sprintf("object%d.data", i)
	}

	ctx := context.Background()
	err := deleter.DeleteMany(ctx, "test-single-worker", paths)
	require.NoError(t, err)

	// Verify all files were deleted
	assert.Equal(t, int64(10), mockFS.deleteCount.Load())

	// Should have 2 delete calls (2 batches of 5)
	assert.Equal(t, int64(2), mockFS.deleteCalls.Load())
}

// TestDeleterContextCancellation tests that context cancellation is handled correctly
func TestDeleterContextCancellation(t *testing.T) {
	mockFS := newMockFileService()
	mockFS.deleteDelay = 50 * time.Millisecond

	// Save original values and restore after test
	origBatchSize := deleteBatchSize
	origWorkerNum := deleteWorkerNum
	defer func() {
		deleteBatchSize = origBatchSize
		deleteWorkerNum = origWorkerNum
	}()

	SetDeleteBatchSize(5)
	SetDeleteWorkerNum(2)

	deleter := NewDeleter(mockFS)

	paths := make([]string, 20)
	for i := 0; i < 20; i++ {
		paths[i] = fmt.Sprintf("object%d.data", i)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := deleter.DeleteMany(ctx, "test-cancel", paths)

	// Should return context error
	assert.Error(t, err)

	// Not all files should be deleted due to cancellation
	assert.Less(t, mockFS.deleteCount.Load(), int64(20))
}

// TestDeleterEmptyPaths tests handling of empty paths
func TestDeleterEmptyPaths(t *testing.T) {
	mockFS := newMockFileService()

	deleter := NewDeleter(mockFS)

	ctx := context.Background()
	err := deleter.DeleteMany(ctx, "test-empty", []string{})
	require.NoError(t, err)

	assert.Equal(t, int64(0), mockFS.deleteCount.Load())
}

func TestCheckpointCleanerDeleteFilesUsesBatchPolicy(t *testing.T) {
	mockFS := newMockFileService()

	origBatchSize := deleteBatchSize
	origWorkerNum := deleteWorkerNum
	defer func() {
		deleteBatchSize = origBatchSize
		deleteWorkerNum = origWorkerNum
	}()

	SetDeleteBatchSize(1)
	SetDeleteWorkerNum(1)

	cleaner := &checkpointCleaner{
		ctx: context.Background(),
		fs:  mockFS,
	}
	cleaner.deleter = NewDeleter(mockFS)

	err := cleaner.deleteFilesWithPolicy(context.Background(), "test-ckp-delete", []string{
		"ckp/meta1", "ckp/meta2", "ckp/meta3",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(3), mockFS.deleteCalls.Load())
	assert.Equal(t, int64(3), mockFS.deleteCount.Load())

	mockFS2 := newMockFileService()
	SetDeleteBatchSize(2)

	cleaner2 := &checkpointCleaner{
		ctx: context.Background(),
		fs:  mockFS2,
	}
	cleaner2.deleter = NewDeleter(mockFS2)

	err = cleaner2.deleteFilesWithPolicy(context.Background(), "test-ckp-delete-batch", []string{
		"ckp/meta1", "ckp/meta2", "ckp/meta3",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2), mockFS2.deleteCalls.Load())
	assert.Equal(t, int64(3), mockFS2.deleteCount.Load())
}

// TestDeleterWorkerNumValidation tests that invalid worker numbers are handled
func TestDeleterWorkerNumValidation(t *testing.T) {
	origWorkerNum := deleteWorkerNum
	defer func() {
		deleteWorkerNum = origWorkerNum
	}()

	// Setting 0 or negative should not change the value
	SetDeleteWorkerNum(0)
	assert.Equal(t, origWorkerNum, deleteWorkerNum)

	SetDeleteWorkerNum(-1)
	assert.Equal(t, origWorkerNum, deleteWorkerNum)

	// Setting positive value should work
	SetDeleteWorkerNum(8)
	assert.Equal(t, 8, deleteWorkerNum)
}

// partialDeleteFS models a failed request that already removed its first object.
type partialDeleteFS struct {
	fileservice.FileService
	files map[string]bool
	fail  string
}

func (fs *partialDeleteFS) Delete(_ context.Context, paths ...string) error {
	for _, name := range paths {
		if name == fs.fail {
			return context.DeadlineExceeded
		}
		delete(fs.files, name)
	}
	return nil
}

func TestDataDeletionUsesOnlyCurrentCandidates(t *testing.T) {
	ctx := t.Context()
	fs := &partialDeleteFS{files: map[string]bool{
		"a": true, "b": true, "next": true, "meta": true,
	}, fail: "b"}
	d := NewDeleter(fs)
	d.deleteBatchSize = 2
	d.workerNum = 1
	require.ErrorIs(t, d.DeleteDataFiles(ctx, "first", []string{"a", "b"}), context.DeadlineExceeded)
	require.False(t, fs.files["a"])

	// The same path can be recreated by sync between passes.
	mgr := NewSyncProtectionManager()
	require.NoError(t, mgr.RegisterSyncProtection("job", buildTestBF(t, []string{"a"}), time.Now().Add(time.Minute).UnixNano(), "sync"))
	fs.files["a"] = true
	fs.fail = "meta"
	require.ErrorIs(t, d.DeleteMany(ctx, "metadata", []string{"meta"}), context.DeadlineExceeded)
	require.True(t, fs.files["a"])

	fs.fail = ""
	next := mgr.FilterProtectedFiles([]string{"a"})
	require.Empty(t, next)
	require.NoError(t, d.DeleteDataFiles(ctx, "empty", next))
	require.NoError(t, d.DeleteDataFiles(ctx, "next", []string{"next"}))
	require.False(t, fs.files["next"])
	require.True(t, fs.files["meta"])
	require.NoError(t, d.DeleteMany(ctx, "retry metadata", nil))
	require.False(t, fs.files["meta"])
	require.True(t, fs.files["a"])
	require.True(t, fs.files["b"])

	// A fresh decision can still delete an earlier failed candidate.
	require.NoError(t, d.DeleteDataFiles(ctx, "reselected", []string{"b"}))
	require.False(t, fs.files["b"])
}
