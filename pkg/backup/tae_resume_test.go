// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backup

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

func TestExecBackupFindsResumeFileList(t *testing.T) {
	ctx := t.Context()
	src, names, objectName := newResumeCheckpointFixture(t, ctx)
	readErr := errors.New("injected file_list read failure")

	for _, tc := range []struct {
		name              string
		writeFileList     bool
		writeEarlierEntry bool
		writeSimilarName  bool
		readErr           error
		wantFileListReads int
		wantObjectWrites  int
	}{
		{
			name:              "file list is first",
			writeFileList:     true,
			wantFileListReads: 1,
		},
		{
			name:              "earlier directory entry",
			writeFileList:     true,
			writeEarlierEntry: true,
			wantFileListReads: 1,
		},
		{
			name:             "no file list",
			wantObjectWrites: 1,
		},
		{
			name:             "similar name is not file list",
			writeSimilarName: true,
			wantObjectWrites: 1,
		},
		{
			name:              "file list read failure",
			writeFileList:     true,
			readErr:           readErr,
			wantFileListReads: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := &resumeTrackingFS{
				FileService: newBackupMemoryFS(t, "resume-dst"),
				reads:       make(map[string]int),
				writes:      make(map[string]int),
				readErr:     tc.readErr,
			}
			if tc.writeEarlierEntry {
				writeResumeEntry(t, ctx, dst, "aaa", []byte("earlier"))
			}
			if tc.writeSimilarName {
				writeResumeEntry(t, ctx, dst, "file_list.extra", []byte(objectName))
			}
			if tc.writeFileList {
				writeResumeEntry(t, ctx, dst, fileList, []byte(objectName))
			}

			err := execBackup(
				ctx, "", src, dst, names, 1, types.TS{}, "full",
				nil, nil, nil, backupFileCopier{},
			)
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
			} else {
				// This fixture intentionally has no destination checkpoint history.
				// Reaching the same later error isolates resume discovery and copying.
				require.EqualError(t, err, "file  is not found")
			}
			require.Equal(t, tc.wantFileListReads, dst.readCount(fileList))
			require.Equal(t, tc.wantObjectWrites, dst.writeCount(objectName))
		})
	}
}

func newResumeCheckpointFixture(
	t *testing.T,
	ctx context.Context,
) (fileservice.FileService, []string, string) {
	t.Helper()
	src := newBackupMemoryFS(t, "resume-src")
	objectID := objectio.NewObjectid()
	objectName := objectio.BuildObjectNameWithObjectID(&objectID)
	objectStats := objectio.NewObjectStatsWithObjectID(&objectID, false, false, false)
	require.NoError(t, objectio.SetObjectStatsLocation(
		objectStats,
		objectio.BuildLocation(objectName, objectio.NewExtent(0, 0, 1, 1), 1, 0),
	))
	require.NoError(t, objectio.SetObjectStatsBlkCnt(objectStats, 1))
	require.NoError(t, objectio.SetObjectStatsRowCnt(objectStats, 1))
	require.NoError(t, writeFile(ctx, src, objectName.String(), []byte("checkpoint object")))

	cat := catalog.MockCatalog(nil)
	defer cat.Close()
	dbEntry, err := cat.CreateDBEntry("backup_resume_test", "", "", nil)
	require.NoError(t, err)
	table, err := dbEntry.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)
	entry, err := table.CreateCommittedObject(
		types.BuildTS(5, 0),
		&objectio.CreateObjOpt{Stats: objectStats},
		nil,
	)
	require.NoError(t, err)
	checkpointStart := types.BuildTS(15, 0)
	checkpointEnd := types.BuildTS(30, 0)
	catalog.MockDroppedObjectEntry2List(entry, checkpointEnd)

	checkpointData, err := logtail.BackupCheckpointDataFactory(
		checkpointStart,
		checkpointEnd,
		src,
	)(cat)
	require.NoError(t, err)
	defer checkpointData.Close()
	checkpointLocation, _, err := checkpointData.Sync(ctx, src)
	require.NoError(t, err)
	location := fmt.Sprintf(
		"%s:%d:%s:%s:%s",
		checkpointLocation.String(),
		logtail.CheckpointCurrentVersion,
		checkpointEnd.ToString(),
		checkpointLocation.String(),
		checkpointStart.ToString(),
	)
	return src, []string{"2026-12-17 00:00:00", location}, objectName.String()
}

func writeResumeEntry(
	t *testing.T,
	ctx context.Context,
	fs fileservice.FileService,
	name string,
	data []byte,
) {
	t.Helper()
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: name,
		Entries: []fileservice.IOEntry{{
			Offset: 0,
			Size:   int64(len(data)),
			Data:   data,
		}},
	}))
}

type resumeTrackingFS struct {
	fileservice.FileService
	mu      sync.Mutex
	reads   map[string]int
	writes  map[string]int
	readErr error
}

func (f *resumeTrackingFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	f.mu.Lock()
	f.reads[vector.FilePath]++
	readErr := f.readErr
	f.mu.Unlock()
	if vector.FilePath == fileList && readErr != nil {
		return readErr
	}
	return f.FileService.Read(ctx, vector)
}

func (f *resumeTrackingFS) Write(ctx context.Context, vector fileservice.IOVector) error {
	f.mu.Lock()
	f.writes[vector.FilePath]++
	f.mu.Unlock()
	return f.FileService.Write(ctx, vector)
}

func (f *resumeTrackingFS) readCount(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads[name]
}

func (f *resumeTrackingFS) writeCount(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writes[name]
}
