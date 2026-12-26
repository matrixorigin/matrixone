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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Appendable blocks take the read path that keeps a batch's old string buffer.
// Within a worker's range, each block has more rows and longer strings than the
// one before, so every column needs a larger buffer.
func TestAnalyzeBatchMemory(t *testing.T) {
	for _, typ := range []types.Type{types.New(types.T_varchar, 32, 0), types.T_int64.ToType()} {
		t.Run(typ.String(), func(t *testing.T) { testAnalyzeBatchMemory(t, typ) })
	}
}

func testAnalyzeBatchMemory(t *testing.T, typ types.Type) {
	const blocks = 32
	chars := int(typ.Width)
	tbl, eng, fs, _ := newPersistedPKCheckTable(t, typ.Oid, false)
	tbl.getTxn().deletedBlocks = &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}
	ctx := tbl.proc.Load().Ctx
	tbl.tableDef.Cols[0].Typ = typ.PlanType()

	mp := tbl.proc.Load().Mp()
	data := readutil.NewBlockListRelationData(0, readutil.WithPartitionState(logtailreplay.NewPartitionState("", true, 0, false)))
	selected := make([]analyzeSelectedRange, blocks)
	type column struct {
		file   string
		offset int64
	}
	blockOf := make(map[column]int)
	var rows uint64
	for i := range selected {
		left := (blocks - 1 - i) % (blocks / 2)
		length, blockRows := chars-left, objectio.BlockMaxRows-100*left
		rows += uint64(blockRows)
		bat := batch.NewWithTypes([]types.Type{typ, types.T_TS.ToType(), types.T_bool.ToType()}, mp)
		for row := range blockRows {
			null := row == blockRows-1
			if typ.Oid == types.T_varchar {
				value := strings.Repeat(string(rune(0x10000+row)), length)
				require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(value), null, mp))
			} else {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i*objectio.BlockMaxRows+row), null, mp))
			}
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.TS{}, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[2], false, false, mp))
		}
		bat.SetRowCount(blockRows)
		// Only the last block of an object can be short.
		writer := ioutil.ConstructWriter(0, []uint16{0, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT}, -1, false, false, fs)
		writer.SetAppendable()
		_, err := writer.WriteBatch(bat)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		bat.Clean(mp)

		stats := writer.GetObjectStats(objectio.WithAppendable())
		block := stats.ConstructBlockInfo(0)
		data.AppendBlockInfo(&block)
		selected[i] = analyzeSelectedRange{block: block, rowThresholdAll: true, incidenceAll: true}
		loc := block.MetaLocation()
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		require.NoError(t, err)
		dataMeta, _ := meta.DataMeta()
		blockOf[column{loc.Name().String(), int64(dataMeta.GetBlockMeta(0).ColumnMeta(0).Location().Offset())}] = i
	}

	if typ.Oid == types.T_int64 {
		t.Run("parallel domains include unsampled rows", func(t *testing.T) {
			// Two disjoint key ranges, each with a trailing NULL. Keep no
			// ordinary samples so the only evidence comes from the scan.
			ranges := append([]analyzeSelectedRange(nil), selected[:2]...)
			var population uint64
			for i := range ranges {
				ranges[i].rowThresholdAll = false
				population += uint64(ranges[i].block.MetaLocation().Rows())
			}
			state := []analyzeColumnState{{
				name: "pk", typ: typ, zoneMap: index.NewZM(typ.Oid, 0),
				ndv:    analyzestats.NewNDVAccumulator(defaultAnalyzeDistinctValues),
				domain: analyzestats.NewIntegerDomain(typ.Oid),
			}}
			sampled, _, err := tbl.scanAnalyzeColumnParallel(ctx, tbl.proc.Load(), data.DataSlice(0, 2), ranges, state, [32]byte{}, 2, nil, nil)
			require.NoError(t, err)
			require.Zero(t, sampled)
			d := state[0].domain.Distribution("pk", 0, population)
			ndv, ok := analyzestats.IntegerDomainNDV(d, population)
			require.True(t, ok)
			require.Equal(t, uint64(2), d.NullRows)
			require.Equal(t, population-2, ndv)
		})
	}

	type result struct {
		rows, bytes, nulls, size uint64
		ndv                      analyzestats.NDVEstimate
		distribution             any
		min, max                 string
	}
	const ample = 8 << 20
	scan := func(workers, capacity int, exhaust, freeBlocks bool) (result, uint64) {
		pool, err := mpool.NewMPool("analyze", ample, mpool.NoFixed)
		require.NoError(t, err)
		used, err := pool.Alloc(ample-capacity, true)
		require.NoError(t, err)
		proc := testutil.NewProcessWithOwnedMPool(t, "", pool)
		budget := process.MustNewExecutionResourceBudget(64<<20, 64<<20)
		g, err := budget.OpenGeneration(1)
		require.NoError(t, err)
		n, held, err := admitAnalyzeColumn(ctx, typ, workers, workers, blocks, g.ReserveTransientMemory, &analyzeDecisionCache{})
		require.NoError(t, err)
		require.Equal(t, workers, n)

		// No worker gets a batch until a block is read again, which only the
		// coordinator does after all workers have stopped.
		var mu sync.Mutex
		var hog []byte
		if exhaust {
			hog, err = pool.Alloc(capacity, true)
			require.NoError(t, err)
			defer func() { pool.Free(hog) }()
		}
		reads := make(map[int]int)
		eng.fs = tombstoneReadFS{FileService: fs, read: func(ctx context.Context, v *fileservice.IOVector) error {
			mu.Lock()
			defer mu.Unlock()
			for _, entry := range v.Entries {
				block, ok := blockOf[column{v.FilePath, entry.Offset}]
				if !ok {
					continue
				}
				reads[block]++
				if reads[block] == 2 {
					assert.Zero(t, g.Used(), "one worker reads the rest without a reservation")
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
			r.rows, r.bytes, _, err = tbl.scanAnalyzeColumnGroup(ctx, proc, data, selected, state, [32]byte{}, nil, nil, freeBlocks)
		} else {
			r.rows, r.bytes, err = tbl.scanAnalyzeColumnParallel(ctx, proc, data, selected, state, [32]byte{}, n, nil, held)
		}
		if exhaust && analyzeNeedsReservation(typ) {
			// Such a column is not scanned without its reservation.
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity), err)
			for _, n := range reads {
				require.Equal(t, 1, n)
			}
			held.Release()
			require.Zero(t, g.Used())
			pool.Free(hog)
			hog = nil
			pool.Free(used)
			require.Zero(t, pool.CurrNB())
			return r, 0
		}
		require.NoError(t, err)
		require.Len(t, reads, blocks)
		for block, n := range reads {
			if exhaust && block%(blocks/2) == 0 {
				require.Equal(t, 2, n, "the first block of each worker")
			} else {
				require.Equal(t, 1, n)
			}
		}
		held.Release()
		require.Zero(t, g.Used())
		pool.Free(used)
		require.Zero(t, pool.CurrNB())
		r.nulls, r.size = state[0].sampleNulls, state[0].sampleBytes
		r.ndv, err = state[0].ndv.Estimate(float64(r.rows), analyzestats.MustFraction(1, 1))
		require.NoError(t, err)
		r.distribution = state[0].distribution.Distribution(r.rows)
		r.min, r.max = string(state[0].zoneMap.GetMinBuf()), string(state[0].zoneMap.GetMaxBuf())
		return r, uint64(pool.Stats().HighWaterMark.Load())
	}
	want, serialPeak := scan(1, ample, false, false)
	require.Equal(t, rows, want.rows)
	// What one worker of a parallel scan holds is what it has reserved.
	got, peak := scan(1, ample, false, true)
	require.Equal(t, want, got)
	require.LessOrEqual(t, peak, analyzeParallelBatchBytes(typ))
	require.Greater(t, serialPeak, peak)
	got, _ = scan(2, ample, false, true)
	require.Equal(t, want, got)
	got, _ = scan(2, ample, true, true)
	if analyzeNeedsReservation(typ) {
		return // the scan has failed, as checked in scan
	}
	require.Equal(t, want, got)
	// One batch of the largest block suffices after a failure.
	got, _ = scan(2, int(peak), true, true)
	require.Equal(t, want, got)
}
