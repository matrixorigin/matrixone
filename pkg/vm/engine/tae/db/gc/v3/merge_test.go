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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

type mergeMetaRecorder struct {
	checkpoint.Runner
	published int
}

func (r *mergeMetaRecorder) AddCheckpointMetaFile(string) { r.published++ }

func TestMergeCheckpointStreamsRetainedRows(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("merge", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	data := ckputil.NewObjectListBatch()
	defer data.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	filter := bloomfilter.New(1024, 0.001)
	defer filter.Free()

	// Force two physical runs with three rows, independent of the block size.
	start, end := types.BuildTS(1, 0), types.BuildTS(2, 0)
	add := func(tid uint64, nullAccount bool) {
		t.Helper()
		id := objectio.ObjectId{byte(tid)}
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		packer.Reset()
		ckputil.EncodeCluser(packer, tid, ckputil.ObjectType_Data, &id, false)
		v := data.Vecs
		require.NoError(t, vector.AppendFixed(v[ckputil.TableObjectsAttr_Accout_Idx], uint32(1), nullAccount, mp))
		require.NoError(t, vector.AppendFixed(v[ckputil.TableObjectsAttr_DB_Idx], uint64(2), false, mp))
		require.NoError(t, vector.AppendFixed(v[ckputil.TableObjectsAttr_Table_Idx], tid, false, mp))
		require.NoError(t, vector.AppendFixed(v[ckputil.TableObjectsAttr_ObjectType_Idx], ckputil.ObjectType_Data, false, mp))
		require.NoError(t, vector.AppendBytes(v[ckputil.TableObjectsAttr_ID_Idx], stats[:], false, mp))
		require.NoError(t, vector.AppendFixed(v[ckputil.TableObjectsAttr_CreateTS_Idx], start, false, mp))
		require.NoError(t, vector.AppendFixed(v[ckputil.TableObjectsAttr_DeleteTS_Idx], types.TS{}, false, mp))
		require.NoError(t, vector.AppendBytes(v[ckputil.TableObjectsAttr_Cluster_Idx], packer.Bytes(), false, mp))
		data.SetRowCount(data.RowCount() + 1)
	}
	sink := ckputil.NewDataSinker(mp, fs, ioutil.WithMemorySizeThreshold(1))
	defer sink.Close()
	add(42, true)
	filter.Add(data.Vecs[ckputil.TableObjectsAttr_ID_Idx])
	add(41, false) // Sorts before the retained row.
	require.NoError(t, sink.Write(ctx, data))
	data.CleanOnlyData()
	add(43, true)
	filter.Add(data.Vecs[ckputil.TableObjectsAttr_ID_Idx])
	require.NoError(t, sink.Write(ctx, data))
	loc, _, err := logtail.NewCheckpointDataWithSinker(sink, mp).Sync(ctx, fs)
	require.NoError(t, err)
	entry := createMockCheckpointEntry(1, 2)
	entry.SetLocation(loc, loc)
	runner := new(mergeMetaRecorder)

	cancelCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := errors.New("stop after first retained batch")
	visits := 0
	_, _, out, err := MergeCheckpoint(cancelCtx, "stop", "", []*checkpoint.CheckpointEntry{entry},
		&filter, &end, runner, mp, fs, func(b *batch.Batch) {
			visits++
			require.Equal(t, 1, b.RowCount())
			cancel(stop)
		})
	require.ErrorIs(t, err, stop)
	require.Nil(t, out)
	require.Equal(t, 1, visits)
	require.Zero(t, runner.published)

	var batches []int
	_, files, out, err := MergeCheckpoint(ctx, "retry", "", []*checkpoint.CheckpointEntry{entry},
		&filter, &end, runner, mp, fs, func(b *batch.Batch) { batches = append(batches, b.RowCount()) })
	require.NoError(t, err)
	require.Equal(t, []int{1, 1}, batches)
	require.Equal(t, 1, runner.published)
	require.Contains(t, files, out.GetLocation().Name().String())
	reader, err := logtail.GetCheckpointReader(ctx, "", fs, out.GetLocation(), out.GetVersion())
	require.NoError(t, err)
	var tables []uint64
	err = reader.ForEachBatch(ctx, func(b *batch.Batch) error {
		require.Equal(t, b.RowCount(), b.Vecs[ckputil.TableObjectsAttr_Accout_Idx].GetNulls().Count())
		tables = append(tables, vector.MustFixedColWithTypeCheck[uint64](b.Vecs[ckputil.TableObjectsAttr_Table_Idx])...)
		return nil
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []uint64{42, 43}, tables)

	failure := errors.New("metadata write failed")
	statErr := errors.New("stat failed")
	deleteErr := errors.New("delete failed")
	for i, tc := range []struct {
		name                         string
		writeErr, statErr, deleteErr error
		publish, keep                bool
	}{
		{name: "unpublished", writeErr: failure},
		{name: "lost reply", writeErr: failure, publish: true, keep: true},
		{name: "pending remote write", writeErr: fileservice.ErrWriteOutcomeUnknown, keep: true},
		{name: "unknown visibility", writeErr: failure, statErr: statErr, keep: true},
		{name: "cleanup failed", writeErr: failure, deleteErr: deleteErr, keep: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			until := types.BuildTS(int64(3+i), 0)
			fault := &mergeFailureFS{
				FileService: fs, manifest: ioutil.EncodeCompactCKPMetadataFullName(start, until),
				writeErr: tc.writeErr, statErr: tc.statErr, deleteErr: tc.deleteErr, publish: tc.publish,
			}
			r := new(mergeMetaRecorder)
			_, _, result, err := MergeCheckpoint(ctx, "fault", "", []*checkpoint.CheckpointEntry{entry},
				&filter, &until, r, mp, fault, func(*batch.Batch) {})
			require.ErrorIs(t, err, tc.writeErr)
			if tc.statErr != nil {
				require.ErrorIs(t, err, tc.statErr)
			}
			if tc.deleteErr != nil {
				require.ErrorIs(t, err, tc.deleteErr)
			}
			require.Nil(t, result)
			require.Zero(t, r.published)
			require.Len(t, fault.payload, 2) // Data object and table-range index.
			for _, path := range fault.payload {
				_, err = fs.StatFile(ctx, path)
				if tc.keep {
					require.NoError(t, err)
				} else {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
				}
			}
		})
	}
}

type mergeFailureFS struct {
	fileservice.FileService
	manifest                     string
	payload                      []string
	writeErr, statErr, deleteErr error
	publish                      bool
}

func (fs *mergeFailureFS) Write(ctx context.Context, v fileservice.IOVector) error {
	if v.FilePath != fs.manifest {
		fs.payload = append(fs.payload, v.FilePath)
		return fs.FileService.Write(ctx, v)
	}
	if !fileservice.GetFileServicePolicy(ctx).Any(fileservice.ReportAmbiguousWrites) {
		return errors.New("manifest write did not request remote outcome reporting")
	}
	if fs.publish {
		if err := fs.FileService.Write(ctx, v); err != nil {
			return err
		}
	}
	return fs.writeErr
}

func (fs *mergeFailureFS) StatFile(ctx context.Context, path string) (*fileservice.DirEntry, error) {
	if path == fs.manifest && fs.statErr != nil {
		return nil, fs.statErr
	}
	return fs.FileService.StatFile(ctx, path)
}

func (fs *mergeFailureFS) Delete(ctx context.Context, files ...string) error {
	if fs.deleteErr != nil {
		return fs.deleteErr
	}
	return fs.FileService.Delete(ctx, files...)
}
