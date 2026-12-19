// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/stretchr/testify/require"
)

type pendingDeleteFS struct {
	fileservice.FileService
	mu         sync.Mutex
	calls      [][]string
	deleteHook func(context.Context, []string, fileservice.FileService) error
	readHook   func(string) error
}

func newPendingDeleteFS(t *testing.T) *pendingDeleteFS {
	t.Helper()
	fs, err := fileservice.NewMemoryFS(t.Name(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	return &pendingDeleteFS{FileService: fs}
}

func (fs *pendingDeleteFS) Delete(ctx context.Context, paths ...string) error {
	fs.mu.Lock()
	fs.calls = append(fs.calls, append([]string(nil), paths...))
	hook := fs.deleteHook
	fs.mu.Unlock()
	if hook != nil {
		return hook(ctx, paths, fs.FileService)
	}
	return fs.FileService.Delete(ctx, paths...)
}

func (fs *pendingDeleteFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	fs.mu.Lock()
	hook := fs.readHook
	fs.mu.Unlock()
	if hook != nil {
		if err := hook(vector.FilePath); err != nil {
			return err
		}
	}
	return fs.FileService.Read(ctx, vector)
}

func (fs *pendingDeleteFS) setDeleteHook(
	hook func(context.Context, []string, fileservice.FileService) error,
) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.deleteHook = hook
}

func (fs *pendingDeleteFS) setReadHook(hook func(string) error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.readHook = hook
}

func (fs *pendingDeleteFS) deleteCalls() [][]string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	calls := make([][]string, len(fs.calls))
	for i := range fs.calls {
		calls[i] = append([]string(nil), fs.calls[i]...)
	}
	return calls
}

func writePendingDeleteFile(t *testing.T, fs fileservice.FileService, path string) {
	t.Helper()
	require.NoError(t, fs.Write(t.Context(), fileservice.IOVector{
		FilePath: path,
		Entries: []fileservice.IOEntry{{
			Offset: 0,
			Size:   1,
			Data:   []byte("x"),
		}},
	}))
}

func requirePendingDeleteFiles(t *testing.T, fs fileservice.FileService, paths ...string) {
	t.Helper()
	for _, path := range paths {
		_, err := fs.StatFile(t.Context(), path)
		require.NoError(t, err, path)
	}
	files, err := fileservice.SortedList(fs.List(t.Context(), ""))
	require.NoError(t, err)
	require.Len(t, files, len(paths))
}

func requireNoPendingDeleteFiles(t *testing.T, fs fileservice.FileService) {
	t.Helper()
	files, err := fileservice.SortedList(fs.List(t.Context(), ""))
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestDeleterRetriesOnlyUnfinishedPaths(t *testing.T) {
	t.Run("serial", func(t *testing.T) {
		fs := newPendingDeleteFS(t)
		for _, path := range []string{"a", "b", "c"} {
			writePendingDeleteFile(t, fs, path)
		}
		sentinel := errors.New("serial delete failure")
		var fail atomic.Bool
		fail.Store(true)
		fs.setDeleteHook(func(ctx context.Context, paths []string, delegate fileservice.FileService) error {
			if len(paths) == 1 && paths[0] == "b" && fail.CompareAndSwap(true, false) {
				return sentinel
			}
			return delegate.Delete(ctx, paths...)
		})
		deleter := NewDeleter(fs)
		deleter.deleteBatchSize = 1
		deleter.workerNum = 1

		err := deleter.DeleteMany(t.Context(), "serial", []string{"a", "b", "c"})
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, []string{"b", "c"}, deleter.toDeletePaths)
		require.Equal(t, [][]string{{"a"}, {"b"}}, fs.deleteCalls())
		requirePendingDeleteFiles(t, fs, "b", "c")

		require.NoError(t, deleter.DeleteMany(t.Context(), "retry", nil))
		require.Empty(t, deleter.toDeletePaths)
		require.Equal(t, [][]string{{"a"}, {"b"}, {"b"}, {"c"}}, fs.deleteCalls())
		requireNoPendingDeleteFiles(t, fs)

		require.NoError(t, deleter.DeleteMany(t.Context(), "drained", nil))
		require.Len(t, fs.deleteCalls(), 4)
	})

	t.Run("parallel", func(t *testing.T) {
		fs := newPendingDeleteFS(t)
		for _, path := range []string{"a", "b", "c"} {
			writePendingDeleteFile(t, fs, path)
		}
		sentinel := errors.New("parallel delete failure")
		var fail atomic.Bool
		fail.Store(true)
		fs.setDeleteHook(func(ctx context.Context, paths []string, delegate fileservice.FileService) error {
			if len(paths) == 1 && paths[0] == "b" && fail.CompareAndSwap(true, false) {
				return sentinel
			}
			return delegate.Delete(ctx, paths...)
		})
		deleter := NewDeleter(fs)
		deleter.deleteBatchSize = 1
		deleter.workerNum = 3

		err := deleter.DeleteMany(t.Context(), "parallel", []string{"a", "b", "c"})
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, []string{"b"}, deleter.toDeletePaths)
		require.Len(t, fs.deleteCalls(), 3)
		requirePendingDeleteFiles(t, fs, "b")

		require.NoError(t, deleter.DeleteMany(t.Context(), "retry", nil))
		require.Empty(t, deleter.toDeletePaths)
		require.Len(t, fs.deleteCalls(), 4)
		requireNoPendingDeleteFiles(t, fs)
	})
}

func TestDeleterCancellationRetainsOnlyUnfinishedPaths(t *testing.T) {
	t.Run("serial", func(t *testing.T) {
		fs := newPendingDeleteFS(t)
		for _, path := range []string{"a", "b", "c"} {
			writePendingDeleteFile(t, fs, path)
		}
		cause := errors.New("serial cancellation")
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		fs.setDeleteHook(func(ctx context.Context, paths []string, delegate fileservice.FileService) error {
			if err := delegate.Delete(ctx, paths...); err != nil {
				return err
			}
			if len(paths) == 1 && paths[0] == "a" {
				cancel(cause)
			}
			return nil
		})
		deleter := NewDeleter(fs)
		deleter.deleteBatchSize = 1
		deleter.workerNum = 1

		err := deleter.DeleteMany(ctx, "serial-cancel", []string{"a", "b", "c"})
		require.ErrorIs(t, err, cause)
		require.Equal(t, []string{"b", "c"}, deleter.toDeletePaths)
		require.NoError(t, deleter.DeleteMany(t.Context(), "retry", nil))
		require.Empty(t, deleter.toDeletePaths)
		requireNoPendingDeleteFiles(t, fs)
	})

	t.Run("parallel", func(t *testing.T) {
		fs := newPendingDeleteFS(t)
		for _, path := range []string{"a", "b", "c", "d"} {
			writePendingDeleteFile(t, fs, path)
		}
		cause := errors.New("parallel cancellation")
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		started := make(chan string, 2)
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })
		fs.setDeleteHook(func(_ context.Context, paths []string, delegate fileservice.FileService) error {
			started <- paths[0]
			<-release
			// The started operations complete successfully while the caller is
			// canceled, so their results must be consumed before retrying.
			return delegate.Delete(context.Background(), paths...)
		})
		deleter := NewDeleter(fs)
		deleter.deleteBatchSize = 1
		deleter.workerNum = 2
		done := make(chan error, 1)
		go func() {
			done <- deleter.DeleteMany(ctx, "parallel-cancel", []string{"a", "b", "c", "d"})
		}()
		for range 2 {
			select {
			case <-started:
			case <-time.After(10 * time.Second):
				t.Fatal("workers did not reach delete barrier")
			}
		}
		cancel(cause)
		releaseOnce.Do(func() { close(release) })
		select {
		case err := <-done:
			require.ErrorIs(t, err, cause)
		case <-time.After(10 * time.Second):
			t.Fatal("DeleteMany did not join canceled workers")
		}
		require.Equal(t, []string{"c", "d"}, deleter.toDeletePaths)
		require.Len(t, fs.deleteCalls(), 2)

		require.NoError(t, deleter.DeleteMany(t.Context(), "retry", nil))
		require.Empty(t, deleter.toDeletePaths)
		requireNoPendingDeleteFiles(t, fs)
	})
}

func TestDeleterPreCanceledContextDoesNotSchedule(t *testing.T) {
	fs := newPendingDeleteFS(t)
	paths := []string{"a", "b", "c", "d"}
	for _, path := range paths {
		writePendingDeleteFile(t, fs, path)
	}
	fs.setDeleteHook(func(_ context.Context, paths []string, delegate fileservice.FileService) error {
		return delegate.Delete(context.Background(), paths...)
	})
	cause := errors.New("pre-canceled delete")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	deleter := NewDeleter(fs)
	deleter.deleteBatchSize = 1
	deleter.workerNum = 2

	err := deleter.DeleteMany(ctx, "pre-canceled", paths)
	require.ErrorIs(t, err, cause)
	require.Empty(t, fs.deleteCalls())
	require.Equal(t, paths, deleter.toDeletePaths)

	require.NoError(t, deleter.DeleteMany(t.Context(), "retry", nil))
	require.Empty(t, deleter.toDeletePaths)
	require.Len(t, fs.deleteCalls(), len(paths))
	requireNoPendingDeleteFiles(t, fs)
}

func TestDeleterTreatsMissingFileAsCompleted(t *testing.T) {
	for name, workers := range map[string]int{"serial": 1, "parallel": 3} {
		t.Run(name, func(t *testing.T) {
			fs := newPendingDeleteFS(t)
			writePendingDeleteFile(t, fs, "b")
			fs.setDeleteHook(func(ctx context.Context, paths []string, delegate fileservice.FileService) error {
				if len(paths) == 1 && paths[0] == "a" {
					return moerr.NewFileNotFoundNoCtx("a")
				}
				return delegate.Delete(ctx, paths...)
			})
			deleter := NewDeleter(fs)
			deleter.deleteBatchSize = 1
			deleter.workerNum = workers
			require.NoError(t, deleter.DeleteMany(t.Context(), "missing", []string{"a", "b"}))
			require.Empty(t, deleter.toDeletePaths)
			requireNoPendingDeleteFiles(t, fs)
		})
	}
}

func writePendingGCMetadata(
	t *testing.T,
	fs fileservice.FileService,
	mp *mpool.MPool,
	start, end int64,
	stats ...objectio.ObjectStats,
) (string, string) {
	t.Helper()
	window := NewGCWindow(mp, fs)
	window.tsRange.start = types.BuildTS(start, 0)
	window.tsRange.end = types.BuildTS(end, 0)
	name, err := window.writeMetaForRemainings(t.Context(), stats)
	require.NoError(t, err)
	window.Close()
	return name, ioutil.MakeGCFullName(name)
}

func newPendingCheckpointCleaner(
	t *testing.T,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (*checkpointCleaner, string) {
	t.Helper()
	cleaner := NewCheckpointCleaner(t.Context(), "pending-delete", fs, nil, nil).(*checkpointCleaner)
	cleaner.mp = mp
	cleaner.deleter.deleteBatchSize = 1000
	cleaner.deleter.workerNum = 1
	current := NewGCWindow(mp, fs)
	current.tsRange.start = types.BuildTS(20, 0)
	current.tsRange.end = types.BuildTS(30, 0)
	t.Cleanup(current.Close)
	cleaner.mutation.scanned = current
	currentName := ioutil.EncodeGCMetadataName(current.tsRange.start, current.tsRange.end)
	return cleaner, currentName
}

func registerPendingCurrentWindow(cleaner *checkpointCleaner, name string) {
	cleaner.mutation.metaFiles[name] = ioutil.NewTSRangeFile(
		name,
		ioutil.GCMetaExt,
		types.BuildTS(20, 0),
		types.BuildTS(30, 0),
	)
}

func TestCKPMetaCleanupRetriesAfterAmbiguousDelete(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	fs := newPendingDeleteFS(t)
	cleaner, currentName := newPendingCheckpointCleaner(t, fs, mp)
	stats := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(stats, objectio.MockObjectName()))
	objectName := stats.ObjectName().String()
	writePendingDeleteFile(t, fs, objectName)
	staleName, staleFullName := writePendingGCMetadata(t, fs, mp, 1, 10, *stats)
	registerPendingCurrentWindow(cleaner, currentName)
	cleaner.mutation.metaFiles[staleName] = ioutil.NewTSRangeFile(
		staleName, ioutil.GCMetaExt, types.BuildTS(1, 0), types.BuildTS(10, 0),
	)

	sentinel := errors.New("ambiguous metadata delete")
	var fail atomic.Bool
	fail.Store(true)
	fs.setDeleteHook(func(ctx context.Context, paths []string, delegate fileservice.FileService) error {
		if err := delegate.Delete(ctx, paths...); err != nil {
			return err
		}
		if fail.CompareAndSwap(true, false) {
			return sentinel
		}
		return nil
	})

	err := cleaner.deleteStaleCKPMetaFileLocked()
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, []string{objectName, staleFullName}, cleaner.deleter.toDeletePaths)
	require.Contains(t, cleaner.mutation.metaFiles, staleName)
	require.Contains(t, cleaner.mutation.metaFiles, currentName)
	requireNoPendingDeleteFiles(t, fs)

	require.NoError(t, cleaner.deleteStaleCKPMetaFileLocked())
	require.Empty(t, cleaner.deleter.toDeletePaths)
	require.NotContains(t, cleaner.mutation.metaFiles, staleName)
	require.Contains(t, cleaner.mutation.metaFiles, currentName)
	require.Len(t, fs.deleteCalls(), 2)

	require.NoError(t, cleaner.deleteStaleCKPMetaFileLocked())
	require.Empty(t, cleaner.deleter.toDeletePaths)
	require.Len(t, fs.deleteCalls(), 2)
}

func TestCKPMetaCleanupRetryDoesNotMaskReadErrors(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	fs := newPendingDeleteFS(t)
	cleaner, currentName := newPendingCheckpointCleaner(t, fs, mp)
	stats := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(stats, objectio.MockObjectName()))
	objectName := stats.ObjectName().String()
	writePendingDeleteFile(t, fs, objectName)
	staleName, staleFullName := writePendingGCMetadata(t, fs, mp, 1, 10, *stats)
	registerPendingCurrentWindow(cleaner, currentName)
	cleaner.mutation.metaFiles[staleName] = ioutil.NewTSRangeFile(
		staleName, ioutil.GCMetaExt, types.BuildTS(1, 0), types.BuildTS(10, 0),
	)
	cleaner.deleter.toDeletePaths = []string{"pending"}
	writePendingDeleteFile(t, fs, "pending")
	sentinel := errors.New("metadata read failure")
	fs.setReadHook(func(path string) error {
		if path == staleFullName {
			return sentinel
		}
		return nil
	})

	err := cleaner.deleteStaleCKPMetaFileLocked()
	require.ErrorIs(t, err, sentinel)
	require.Empty(t, cleaner.deleter.toDeletePaths)
	require.Equal(t, [][]string{{"pending"}}, fs.deleteCalls())
	require.Contains(t, cleaner.mutation.metaFiles, staleName)
	require.Contains(t, cleaner.mutation.metaFiles, currentName)
	requirePendingDeleteFiles(t, fs, objectName, staleFullName)

	fs.setReadHook(nil)
	require.NoError(t, cleaner.deleteStaleCKPMetaFileLocked())
	require.Empty(t, cleaner.deleter.toDeletePaths)
	require.NotContains(t, cleaner.mutation.metaFiles, staleName)
	require.Contains(t, cleaner.mutation.metaFiles, currentName)
	requireNoPendingDeleteFiles(t, fs)
}

func TestCKPMetaCleanupRetryDoesNotRequeuePendingPaths(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	fs := newPendingDeleteFS(t)
	cleaner, currentName := newPendingCheckpointCleaner(t, fs, mp)
	registerPendingCurrentWindow(cleaner, currentName)

	statsA := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(statsA, objectio.MockObjectName()))
	staleNameA, staleFullNameA := writePendingGCMetadata(t, fs, mp, 1, 10, *statsA)
	statsB := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(statsB, objectio.MockObjectName()))
	objectNameB := statsB.ObjectName().String()
	writePendingDeleteFile(t, fs, objectNameB)
	staleNameB, staleFullNameB := writePendingGCMetadata(t, fs, mp, 10, 20, *statsB)
	for name, file := range map[string]ioutil.TSRangeFile{
		staleNameA: ioutil.NewTSRangeFile(
			staleNameA, ioutil.GCMetaExt, types.BuildTS(1, 0), types.BuildTS(10, 0)),
		staleNameB: ioutil.NewTSRangeFile(
			staleNameB, ioutil.GCMetaExt, types.BuildTS(10, 0), types.BuildTS(20, 0)),
	} {
		cleaner.mutation.metaFiles[name] = file
	}

	// This is the reachable state after A's metadata delete completed
	// ambiguously and B's paths were not attempted. B must not be discovered
	// and appended a second time while the original pending paths are retried.
	require.NoError(t, fs.FileService.Delete(t.Context(), staleFullNameA))
	cleaner.deleter.toDeletePaths = []string{staleFullNameA, objectNameB, staleFullNameB}
	require.NoError(t, cleaner.deleteStaleCKPMetaFileLocked())
	require.Empty(t, cleaner.deleter.toDeletePaths)
	require.Equal(t, [][]string{{staleFullNameA, objectNameB, staleFullNameB}}, fs.deleteCalls())
	require.NotContains(t, cleaner.mutation.metaFiles, staleNameA)
	require.NotContains(t, cleaner.mutation.metaFiles, staleNameB)
	require.Contains(t, cleaner.mutation.metaFiles, currentName)
	requireNoPendingDeleteFiles(t, fs)
}
