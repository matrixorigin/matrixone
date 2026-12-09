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

package blockio

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/compare"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/stretchr/testify/require"
)

func BenchmarkIvfPersistedTopK(b *testing.B) {
	for _, ties := range []bool{false, true} {
		name := "distinct"
		if ties {
			name = "ties"
		}
		b.Run(name, func(b *testing.B) { benchmarkIvfPersistedTopK(b, ties) })
	}
}

func benchmarkIvfPersistedTopK(b *testing.B, ties bool) {
	const dimensions, rows, k = 1024, 1024, 260
	ctx := b.Context()
	cache := toml.ByteSize(64 << 20)
	fs, err := fileservice.NewLocalFS2(ctx, defines.SharedFileServiceName, b.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &cache}, nil)
	require.NoError(b, err)
	fs.SetAsyncUpdate(false)
	b.Cleanup(func() { fs.Close(ctx) })
	mp := mpool.MustNewZero()
	b.Cleanup(func() {
		require.Zero(b, mp.CurrNB())
		mpool.DeleteMPool(mp)
	})
	colTypes := []types.Type{types.T_int32.ToType(), types.T_array_float32.ToType()}
	cols := []uint16{0, 1}
	newBatch := func() *batch.Batch {
		out := batch.NewWithSize(len(cols))
		for i, typ := range colTypes {
			out.Vecs[i] = vector.NewVec(typ)
		}
		return out
	}
	var infos [2]objectio.BlockInfo
	for i := range infos {
		func() {
			in := newBatch()
			defer in.Clean(mp)
			v := make([]float32, dimensions)
			w := ioutil.ConstructWriter(0, cols, -1, false, false, fs)
			for row := range rows {
				require.NoError(b, vector.AppendFixed(in.Vecs[0], int32((1-i)*rows+rows-row), false, mp))
				v[0] = float32(i*rows + row + 1)
				if ties {
					v[0] = 1
				}
				require.NoError(b, vector.AppendBytes(in.Vecs[1], types.ArrayToBytes(v), false, mp))
			}
			in.SetRowCount(rows)
			_, err := w.WriteBatch(in)
			require.NoError(b, err)
			_, _, err = w.Sync(ctx)
			require.NoError(b, err)
			stats := w.GetObjectStats()
			infos[i] = stats.ConstructBlockInfo(0)
		}()
	}
	op := &objectio.IndexReaderTopOp{
		Typ: types.T_array_float32, ColPos: 1, Limit: k,
		NumVec: types.ArrayToBytes(make([]float32, dimensions)), MetricType: metric.Metric_L2sqDistance,
	}
	reset := bindIvfBenchmarkRank(op, colTypes[0])
	output := newBatch()
	b.Cleanup(func() { output.Clean(mp) })
	cacheVectors := containers.NewVectors(len(cols) + 1)
	ds := &blockReadTestDataSource{}
	countingFS := &ivfBenchKeyReads{FileService: fs, keyOffsets: make(map[string]int64)}
	for i := range infos {
		loc := infos[i].MetaLocation()
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		require.NoError(b, err)
		data := meta.MustGetMeta(objectio.SchemaData)
		extent := data.GetBlockMeta(uint32(loc.ID())).ColumnMeta(0).Location()
		countingFS.keyOffsets[loc.Name().UnsafeString()] = int64(extent.Offset())
	}
	read := func(fs fileservice.FileService) int {
		total := 0
		for i := range infos {
			output.CleanOnlyData()
			if err := BlockDataReadInner(ctx, &infos[i], ds, cols, colTypes, -1, types.TS{}, nil,
				op, fileservice.SkipFullFilePreloads, output, cacheVectors, mp, fs); err != nil {
				b.Fatal(err)
			}
			total += output.Vecs[0].Length()
		}
		reset()
		return total
	}
	warmRows := read(countingFS)
	require.GreaterOrEqual(b, warmRows, k)
	b.ResetTimer()
	for range b.N {
		read(fs)
	}
	b.StopTimer()
	b.ReportMetric(float64(warmRows), "candidate-rows/query")
	b.ReportMetric(float64(countingFS.reads), "key-reads/query")
}

type ivfBenchKeyReads struct {
	fileservice.FileService
	keyOffsets map[string]int64
	reads      int
}

func (fs *ivfBenchKeyReads) Read(ctx context.Context, vec *fileservice.IOVector) error {
	if offset, ok := fs.keyOffsets[vec.FilePath]; ok {
		for _, entry := range vec.Entries {
			if entry.Offset == offset {
				fs.reads++
			}
		}
	}
	return fs.FileService.Read(ctx, vec)
}

func bindIvfBenchmarkRank(op *objectio.IndexReaderTopOp, typ types.Type) func() {
	cmp := compare.NewOrder(typ, false, false)
	op.Ranked = &objectio.RankedVectorTop{KeyType: typ, Bind: cmp.Set, Compare: cmp.Compare}
	return op.Ranked.Reset
}
