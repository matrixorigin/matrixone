// Copyright 2026 Matrix Origin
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

package txnentries

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/stretchr/testify/require"
)

type rejectingMergeCleanupScheduler struct{ tasks.TaskScheduler }

func (rejectingMergeCleanupScheduler) ScheduleScopedFn(*tasks.Context, tasks.TaskType, *common.ID, func() error) (tasks.Task, error) {
	return nil, tasks.ErrSchedule
}

type transientDeleteFS struct {
	fileservice.FileService
	target string
	calls  atomic.Int32
}

func (fs *transientDeleteFS) Delete(ctx context.Context, filePaths ...string) error {
	if len(filePaths) == 1 && filePaths[0] == fs.target && fs.calls.Add(1) == 1 {
		return moerr.NewInternalErrorNoCtx("injected rollback delete failure")
	}
	return fs.FileService.Delete(ctx, filePaths...)
}

func writeCleanupTestFile(t *testing.T, ctx context.Context) (fileservice.FileService, string, *objectio.ObjectStats) {
	fs, err := fileservice.NewMemoryFS("merge-cleanup", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	objID := objectio.NewObjectidWithSegmentIDAndNum(objectio.NewSegmentid(), 0)
	stats := objectio.NewObjectStats()
	objectio.SetObjectStatsLocation(stats, objectio.MockLocation(objectio.BuildObjectNameWithObjectID(objID)))
	name := stats.ObjectName().String()
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: name,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}))
	_, err = fs.StatFile(ctx, name)
	require.NoError(t, err)
	return fs, name, stats
}

func TestMergeRollbackRetriesDeleteWhenCleanupScheduleFails(t *testing.T) {
	ctx := context.Background()
	baseFS, name, stats := writeCleanupTestFile(t, ctx)
	fs := &transientDeleteFS{FileService: baseFS, target: name}

	rt := &dbutils.Runtime{Fs: fs, Scheduler: rejectingMergeCleanupScheduler{}}
	entry := &mergeObjectsEntry{
		createdObjs: []*catalog.ObjectEntry{catalog.MockObjectEntry(nil, stats, false, nil, types.TS{})},
		rt:          rt,
	}
	require.NoError(t, entry.PrepareRollback())
	require.Equal(t, int32(2), fs.calls.Load())
	_, err := fs.StatFile(ctx, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "stat error: %v", err)
}

func TestFlushRollbackRetriesDeleteWhenCleanupScheduleFails(t *testing.T) {
	ctx := context.Background()
	baseFS, name, _ := writeCleanupTestFile(t, ctx)
	fs := &transientDeleteFS{FileService: baseFS, target: name}

	rt := &dbutils.Runtime{Fs: fs, Scheduler: rejectingMergeCleanupScheduler{}}
	entry := &flushTableTailEntry{rt: rt, createdMergeFile: name}
	require.NoError(t, entry.PrepareRollback())
	require.Equal(t, int32(2), fs.calls.Load())
	_, err := fs.StatFile(ctx, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "stat error: %v", err)
}
