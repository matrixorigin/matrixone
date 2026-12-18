// Copyright 2022 Matrix Origin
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

package disttae

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type localPrefetchProbe struct {
	transferPrefetchFS
	objects           chan string
	metadata          chan string
	queryMetadataRead atomic.Bool
}

func (fs *localPrefetchProbe) PrefetchObject(_ context.Context, req fileservice.ObjectPrefetch) error {
	fs.objects <- req.FilePath
	return nil
}

func (fs *localPrefetchProbe) Read(ctx context.Context, v *fileservice.IOVector) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, query := ctx.Deadline(); query {
		fs.queryMetadataRead.Store(true)
	}
	fs.metadata <- v.FilePath
	return fs.readErr
}

// Stop the foreground after Next has chosen and queued prefetch so its
// metadata read cannot win the shared metadata loader with the background job.
type cancelAfterLocalNext struct {
	*LocalDisttaeDataSource
	cancel context.CancelFunc
}

func (s cancelAfterLocalNext) Next(
	ctx context.Context, cols []string, typs []types.Type, seqs []uint16,
	pk int32, filter any, mp *mpool.MPool, out *batch.Batch,
) (*objectio.BlockInfo, engine.DataState, error) {
	info, state, err := s.LocalDisttaeDataSource.Next(ctx, cols, typs, seqs, pk, filter, mp, out)
	s.cancel()
	return info, state, err
}

func TestLocalReaderPrefetchUsesBoundProjection(t *testing.T) {
	sid := t.Name()
	runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
	ioutil.Start(sid)
	t.Cleanup(func() { ioutil.Stop(sid) })
	proc := &process.Process{Base: &process.BaseProcess{LockService: &prefetchTestLockService{id: sid}}}
	table := &txnTable{tableName: "wide_table", db: &txnDatabase{databaseName: "test"}}
	table.proc.Store(proc)
	def := &plan.TableDef{
		Name: table.tableName, TableType: catalog.SystemOrdinaryRel,
		Name2ColIndex: map[string]int32{"id": 0, "embedding": 1},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Cols: []*plan.ColDef{
			{Name: "id", Seqnum: 0, Primary: true, Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "embedding", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_array_float32), Width: 1024}},
		},
	}
	for _, tc := range []struct {
		name, col string
		knownSize bool
	}{
		{"file/narrow", "id", false}, {"file/vector", "embedding", false},
		{"object/narrow", "id", true}, {"object/vector", "embedding", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := tc.col
			obj := types.NewObjectid()
			name := objectio.BuildObjectNameWithObjectID(&obj)
			extent := objectio.NewExtent(compress.None, 16<<20, 64, 64)
			ranges := objectio.MakeBlockInfoSlice(0)
			for i := range uint16(4) {
				var blk objectio.BlockInfo
				blk.ConstructBlockID(name, i)
				blk.SetMetaLocation(objectio.BuildLocation(name, extent, 1, i))
				ranges.AppendBlockInfo(&blk)
			}
			fs := &localPrefetchProbe{
				transferPrefetchFS: transferPrefetchFS{calls: make(chan string, 8), readErr: errors.New("test object has no file")},
				objects:            make(chan string, 1),
				metadata:           make(chan string, 8),
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			local := &LocalDisttaeDataSource{
				table: table, fs: fs, rangeSlice: ranges, iteratePhase: engine.Persisted,
				pState: logtailreplay.NewPartitionState(sid, false, 0, false), tombstonePolicy: engine.Policy_SkipAll,
			}
			if tc.knownSize {
				stats := objectio.NewObjectStatsWithObjectID(&obj, false, false, false)
				require.NoError(t, objectio.SetObjectStatsExtent(stats, extent))
				require.NoError(t, objectio.SetObjectStatsSize(stats, 16<<20))
				require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 4))
				require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 4))
				local.pState.UpdateDuration(types.BuildTS(0, 0), types.MaxTs())
				require.NoError(t, local.pState.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{
					ObjectStats: *stats, CreateTime: types.BuildTS(1, 0),
				}, false))
			}
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			reader, err := readutil.NewReader(ctx, mp, nil, fs, def, timestamp.Timestamp{}, nil, cancelAfterLocalNext{local, cancel}, engine.FilterHint{})
			require.NoError(t, err)
			defer reader.Close()
			out := batch.NewWithSize(1)
			out.Vecs[0] = vector.NewVec(types.T(def.Cols[def.Name2ColIndex[col]].Typ.Id).ToType(), mp)
			defer out.Clean(mp)
			_, err = reader.Read(ctx, []string{col}, nil, mp, out)
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, fs.queryMetadataRead.Load(), "Next must not read the cold metadata synchronously")
			require.Equal(t, 1, local.rangesCursor)
			require.Equal(t, 4, local.rc.batchPrefetchCursor)

			wait, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			select {
			case file := <-fs.metadata:
				require.Equal(t, "id", col)
				require.Equal(t, name.String(), file)
			case file := <-fs.objects:
				require.True(t, tc.knownSize)
				require.Equal(t, "embedding", col)
				require.Equal(t, name.String(), file)
			case file := <-fs.calls:
				require.False(t, tc.knownSize)
				require.Equal(t, "embedding", col)
				require.Equal(t, name.String(), file)
			case <-wait.Done():
				t.Fatal("local prefetch did not reach file service")
			}
		})
	}
}
