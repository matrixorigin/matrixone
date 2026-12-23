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

package disttae

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	analyzestats "github.com/matrixorigin/matrixone/pkg/statistics/analyze"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// Appendable blocks take the read path that keeps a batch's old string buffer.
// The strings grow from block to block, so each block needs a larger one.
func TestAnalyzeStringBatchMemory(t *testing.T) {
	const blocks, chars = 32, 32
	tbl, eng, fs, _ := newPersistedPKCheckTable(t, types.T_varchar, false)
	tbl.getTxn().deletedBlocks = &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}
	ctx := tbl.proc.Load().Ctx
	typ := types.New(types.T_varchar, chars, 0)
	tbl.tableDef.Cols[0].Typ = typ.PlanType()

	writer := ioutil.ConstructWriter(0, []uint16{0, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT}, -1, false, false, fs)
	writer.SetAppendable()
	mp := tbl.proc.Load().Mp()
	for block := range blocks {
		bat := batch.NewWithTypes([]types.Type{typ, types.T_TS.ToType(), types.T_bool.ToType()}, mp)
		length := chars - (blocks-1-block)%(blocks/2)
		for row := range objectio.BlockMaxRows {
			value := strings.Repeat(string(rune(0x10000+row)), length)
			require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(value), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.TS{}, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[2], false, false, mp))
		}
		bat.SetRowCount(objectio.BlockMaxRows)
		_, err := writer.WriteBatch(bat)
		require.NoError(t, err)
		bat.Clean(mp)
	}
	_, _, err := writer.Sync(ctx)
	require.NoError(t, err)

	stats := writer.GetObjectStats(objectio.WithAppendable())
	data := readutil.NewBlockListRelationData(0, readutil.WithPartitionState(logtailreplay.NewPartitionState("", true, 0, false)))
	selected := make([]analyzeSelectedRange, blocks)
	for i := range selected {
		block := stats.ConstructBlockInfo(uint16(i))
		data.AppendBlockInfo(&block)
		selected[i] = analyzeSelectedRange{block: block, rowThresholdAll: true, incidenceAll: true}
	}
	loc := selected[0].block.MetaLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
	require.NoError(t, err)
	dataMeta, _ := meta.DataMeta()
	blockAt := make(map[int64]int)
	for i := range blocks {
		blockAt[int64(dataMeta.GetBlockMeta(uint32(i)).ColumnMeta(0).Location().Offset())] = i
	}

	type result struct {
		rows, bytes, nulls, size uint64
		ndv                      analyzestats.NDVEstimate
		distribution             any
		min, max                 string
	}
	const capacity = 8 << 20
	scan := func(workers int, exhaust bool) (result, uint64) {
		pool, err := mpool.NewMPool("analyze", capacity, mpool.NoFixed)
		require.NoError(t, err)
		proc := testutil.NewProcessWithOwnedMPool(t, "", pool)
		budget := process.MustNewExecutionResourceBudget(64<<20, 64<<20)
		g, err := budget.OpenGeneration(1)
		require.NoError(t, err)
		n, held, err := admitAnalyzeColumn(ctx, typ, workers, workers, blocks, g.ReserveTransientMemory, &analyzeDecisionCache{})
		require.NoError(t, err)
		require.Equal(t, workers, n)

		// Take all memory when the second worker reads its first block. Give it
		// back when a block is read again, which only the coordinator does.
		var mu sync.Mutex
		var hog []byte
		reads := make(map[int]int)
		eng.fs = tombstoneReadFS{FileService: fs, read: func(ctx context.Context, v *fileservice.IOVector) error {
			mu.Lock()
			defer mu.Unlock()
			for _, entry := range v.Entries {
				block, ok := blockAt[entry.Offset]
				if !ok {
					continue
				}
				reads[block]++
				if exhaust && block == blocks/2 && reads[block] == 1 {
					for size := capacity; hog == nil && size > 0; size -= 64 << 10 {
						hog, _ = pool.Alloc(size, true)
					}
				} else if reads[block] == 2 {
					pool.Free(hog)
					hog = nil
				}
			}
			return fs.Read(ctx, v)
		}}
		state := []analyzeColumnState{{
			name: "pk", typ: typ, zoneMap: index.NewZM(typ.Oid, 0),
			ndv:          analyzestats.NewNDVAccumulator(defaultAnalyzeDistinctValues),
			distribution: analyzestats.NewByteRangeSampler(2048),
		}}
		var r result
		if n == 1 {
			r.rows, r.bytes, _, err = tbl.scanAnalyzeColumnGroup(ctx, proc, data, selected, state, [32]byte{}, nil, nil)
		} else {
			r.rows, r.bytes, err = tbl.scanAnalyzeColumnParallel(ctx, proc, data, selected, state, [32]byte{}, n, nil, held.workers)
		}
		require.NoError(t, err)
		require.Equal(t, exhaust, reads[blocks/2] == 2)
		if exhaust {
			require.Equal(t, uint64(analyzeSketchCharge), g.Used(), "only the coordinator's state is left")
		}
		held.release()
		require.Zero(t, g.Used())
		require.Zero(t, pool.CurrNB())
		r.nulls, r.size = state[0].sampleNulls, state[0].sampleBytes
		r.ndv, err = state[0].ndv.Estimate(float64(r.rows), analyzestats.MustFraction(1, 1))
		require.NoError(t, err)
		r.distribution = state[0].distribution.Distribution(r.rows)
		r.min, r.max = string(state[0].zoneMap.GetMinBuf()), string(state[0].zoneMap.GetMaxBuf())
		return r, uint64(pool.Stats().HighWaterMark.Load())
	}
	want, peak := scan(1, false)
	require.EqualValues(t, blocks*objectio.BlockMaxRows, want.rows)
	require.LessOrEqual(t, peak, analyzeParallelBatchBytes(typ))
	got, peak := scan(2, false)
	require.Equal(t, want, got)
	require.LessOrEqual(t, peak, 2*analyzeParallelBatchBytes(typ))
	got, _ = scan(2, true)
	require.Equal(t, want, got)
}
