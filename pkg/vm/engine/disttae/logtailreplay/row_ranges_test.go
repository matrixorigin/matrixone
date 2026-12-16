// Copyright 2023 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logtailreplay

import (
	"context"
	"math"
	"runtime"
	"sync"
	"testing"
	"weak"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

type rangeRow struct {
	id   types.Rowid
	ts   int64
	v    int32
	null bool
}

func replayRangeRows(t *testing.T, p *PartitionState, rows []rangeRow) {
	t.Helper()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	packer := types.NewPacker()
	defer packer.Close()
	vs := make([]*vector.Vector, 0, 4)
	for _, k := range []types.T{types.T_Rowid, types.T_TS, types.T_int32, types.T_int64} {
		v := vector.NewVec(k.ToType(), mp)
		defer v.Free(mp)
		vs = append(vs, v)
	}
	for i, r := range rows {
		require.NoError(t, vector.AppendFixed(vs[0], r.id, false, mp))
		require.NoError(t, vector.AppendFixed(vs[1], types.BuildTS(r.ts, 0), false, mp))
		require.NoError(t, vector.AppendFixed(vs[2], r.v, r.null, mp))
		require.NoError(t, vector.AppendFixed(vs[3], int64(i), false, mp))
	}
	p.HandleRowsInsert(t.Context(), mustMarshalVectors(vs...), []string{"row", "time", "id", "pk"}, 1, packer, mp)
}

func rangeMatches(it *rowsIter, target int32) (rows []rangeRow) {
	defer it.Close()
	for it.Next() {
		e := it.Entry()
		v := e.Batch.Vecs[2]
		if !v.IsNull(uint64(e.Offset)) && vector.GetFixedAtNoTypeCheck[int32](v, int(e.Offset)) == target {
			rows = append(rows, rangeRow{e.RowID, e.Time.Physical(), target, false})
		}
	}
	return
}

func compareRangeRows(t *testing.T, p *PartitionState, ts int64, targets ...int32) {
	t.Helper()
	stamp := types.BuildTS(ts, 0)
	for _, v := range targets {
		pred := readutil.ReplayInt32Equal{Name: "id", Value: v}
		want := rangeMatches(p.NewRowsIter(stamp, nil, false), v)
		got := rangeMatches(p.NewPrunedRowsIter(t.Context(), stamp, pred), v)
		require.Equal(t, want, got, "ts=%d id=%d", ts, v)
	}
}

func TestReplayRangesVersions(t *testing.T) {
	p := NewPartitionState("", false, 42, false)
	sid := objectio.NewSegmentid()
	row := func(block uint16, offset uint32) types.Rowid {
		return objectio.NewRowid(objectio.NewBlockid(sid, block, 0), offset)
	}
	a, b, c, d := row(0, 5), row(1, 0), row(1, math.MaxUint32), row(2, 8191)
	replayRangeRows(t, p, []rangeRow{{a, 1, 7, false}, {b, 2, 8, false}, {row(0, 1), 1, -5, false}, {d, 3, 0, true}, {c, 2, 9, false}})
	old := p.Copy()
	replayRangeRows(t, p, []rangeRow{{a, 3, 9, false}, {b, 2, 10, false}, {c, 4, 11, false}})
	mp := mpool.MustNewZero()
	drainClusterPool(t, mp)
	packer := types.NewPacker()
	defer packer.Close()
	applyClusterDeletes(t, p, packer, mp, []clusterRow{{rowID: a, ts: types.BuildTS(4, 0)}, {rowID: c, ts: types.BuildTS(4, 0)}})
	replayRangeRows(t, p, []rangeRow{{a, 6, 10, false}})
	for _, ts := range []int64{1, 2, 3, 4, 6} {
		compareRangeRows(t, p, ts, -5, 0, 7, 8, 9, 10, 11, 12)
		compareRangeRows(t, old, ts, 7, 8, 9, 10)
	}
	it := p.NewPrunedRowsIter(t.Context(), types.MaxTs(), readutil.ReplayInt32Equal{Name: "other", Value: 99})
	require.Equal(t, rangeMatches(p.NewRowsIter(types.MaxTs(), nil, false), 10), rangeMatches(it, 10))
}

func TestReplayRangesChunkBoundaries(t *testing.T) {
	p := NewPartitionState("", false, 42, false)
	var block types.Blockid
	block[0] = 1
	rows := make([]rangeRow, 8192)
	for i := range rows {
		j := (i * 97) % len(rows)
		rows[i] = rangeRow{types.NewRowid(&block, uint32(j)), 1, int32(j), false}
	}
	replayRangeRows(t, p, rows[:100])
	replayRangeRows(t, p, rows[100:])
	compareRangeRows(t, p, 2, 0, 255, 256, 257, 511, 512, 7936, 8191, 8192)
	q := p.Copy()
	replayRangeRows(t, q, []rangeRow{{types.NewRowid(&block, 256), 2, -10, false}, {types.NewRowid(&block, math.MaxUint32), 3, 12345, false}})
	compareRangeRows(t, q, 4, -10, 256, 8191, 12345)
	compareRangeRows(t, p, 4, -10, 256, 8191, 12345)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	it := q.NewPrunedRowsIter(ctx, types.MaxTs(), readutil.ReplayInt32Equal{Name: "id", Value: 8191})
	defer it.Close()
	require.False(t, it.Next())
}

func flushRangeBlock(t *testing.T, p *PartitionState, block types.Blockid, ts int64) {
	t.Helper()
	oid := block.Object()
	stats := objectio.NewObjectStatsWithObjectID(oid, true, false, false)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 2))
	require.NoError(t, objectio.SetObjectStatsSize(stats, 4096))
	require.NoError(t, p.HandleObjectEntry(t.Context(), nil, objectio.ObjectEntry{ObjectStats: *stats, CreateTime: types.BuildTS(1, 0), DeleteTime: types.BuildTS(ts, 0)}, false))
}

func TestReplayRangesPartialGC(t *testing.T) {
	p := NewPartitionState("", false, 42, false)
	block := *objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
	replayRangeRows(t, p, []rangeRow{{types.NewRowid(&block, 0), 2, 1, false}, {types.NewRowid(&block, 1), 5, 7, false}})
	require.NotNil(t, p.blockRanges)
	flushRangeBlock(t, p, block, 3)
	require.Equal(t, 1, p.rows.Len())
	require.Nil(t, p.blockRanges)
	replayRangeRows(t, p, []rangeRow{{types.NewRowid(&block, 2), 7, 10, false}, {types.NewRowid(&block, 3), 8, 12, false}})
	require.Nil(t, p.blockRanges)
	compareRangeRows(t, p, 9, 1, 7, 10)
}

func TestReplayRangesSnapshotPublication(t *testing.T) {
	part := NewPartition("", nil, 0, 1, 42, nil)
	block := *objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
	p, publish := part.MutateState()
	p.start = types.BuildTS(1, 0)
	rows := make([]rangeRow, 600)
	for i := range rows {
		rows[i] = rangeRow{types.NewRowid(&block, uint32(i)), 2, int32(i), false}
	}
	replayRangeRows(t, p, rows)
	publish()
	old := part.Snapshot()
	pred := readutil.ReplayInt32Equal{Name: "id", Value: 599}
	ctx := t.Context()
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for range 200 {
			matches := rangeMatches(old.NewPrunedRowsIter(ctx, types.MaxTs(), pred), 599)
			if len(matches) != 1 || matches[0] != rows[599] {
				t.Errorf("pinned snapshot changed: %v", matches)
				return
			}
		}
	}()
	close(start)
	defer wg.Wait()
	mp := mpool.MustNewZero()
	drainClusterPool(t, mp)
	packer := types.NewPacker()
	defer packer.Close()
	for i := range 10 {
		p, publish = part.MutateState()
		replayRangeRows(t, p, []rangeRow{{rows[599].id, int64(4 + i), -7, false}})
		publish()
	}
	p, publish = part.MutateState()
	applyClusterDeletes(t, p, packer, mp, []clusterRow{{rowID: rows[0].id, ts: types.BuildTS(16, 0)}})
	publish()
	p, publish = part.MutateState()
	flushRangeBlock(t, p, block, 19)
	publish()
	p, publish = part.MutateState()
	p.truncate([2]uint64{1, 42}, types.BuildTS(20, 0))
	publish()
	require.Nil(t, part.Snapshot().blockRanges)
	compareRangeRows(t, old, 21, 0, 599, -7)
}

func TestReplayRangesRelease(t *testing.T) {
	ref := func() weak.Pointer[chunkRanges] {
		p := NewPartitionState("", false, 42, false)
		block := *objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
		rows := make([]rangeRow, 600)
		for i := range rows {
			rows[i] = rangeRow{types.NewRowid(&block, uint32(i)), 2, int32(i), false}
		}
		replayRangeRows(t, p, rows)
		s, _ := p.blockRanges.Min()
		require.NotNil(t, s.chunks)
		q := p.Copy()
		flushRangeBlock(t, q, block, 10)
		require.Nil(t, q.blockRanges)
		return weak.Make(s.chunks)
	}()
	runtime.GC()
	require.Nil(t, ref.Value())
}

func TestReplayRangesWork(t *testing.T) {
	p := NewPartitionState("", false, 42, false)
	rows := make([]rangeRow, 0, 10*1024)
	for b := range 10 {
		block := types.Blockid{byte(b + 1)}
		for j := range 1024 {
			rows = append(rows, rangeRow{types.NewRowid(&block, uint32(j)), 2, int32(len(rows) + 1), false})
		}
	}
	replayRangeRows(t, p, rows)
	for _, tc := range []struct {
		key                      int32
		steps, seeks, candidates int
	}{{-1, 10, 10, 0}, {257, 268, 12, 256}} {
		it := p.NewPrunedRowsIter(t.Context(), types.MaxTs(), readutil.ReplayInt32Equal{Name: "id", Value: tc.key})
		count := 0
		for it.Next() {
			count++
		}
		require.Equal(t, tc.candidates, count)
		require.Equal(t, tc.steps, it.prune.steps)
		require.Equal(t, tc.seeks, it.prune.seeks)
		require.NoError(t, it.Close())
	}
	scatter := NewPartitionState("", false, 42, false)
	for i := range rows {
		rows[i].v = int32(i%2) * 2
	}
	replayRangeRows(t, scatter, rows)
	it := scatter.NewPrunedRowsIter(t.Context(), types.MaxTs(), readutil.ReplayInt32Equal{Name: "id", Value: 1})
	defer it.Close()
	count := 0
	for it.Next() {
		count++
	}
	require.Equal(t, len(rows), count)
	require.Equal(t, replayChunkCount, it.prune.unproductive)
	require.Zero(t, it.prune.seeks)
}

func TestReplayRangesBudget(t *testing.T) {
	p := NewPartitionState("", false, 42, false)
	rows := make([]rangeRow, replayRangeBlocks+1)
	sid := objectio.NewSegmentid()
	for i := range rows {
		rows[i] = rangeRow{objectio.NewRowid(objectio.NewBlockid(sid, uint16(i), 0), 0), 1, int32(i), false}
	}
	replayRangeRows(t, p, rows)
	require.Equal(t, replayRangeBlocks, p.blockRanges.Len())
	compareRangeRows(t, p, 3, 0, replayRangeBlocks)
	p.dropRowRange(rows[0].id.CloneBlockID())
	last := rows[replayRangeBlocks].id.CloneBlockID()
	replayRangeRows(t, p, []rangeRow{{types.NewRowid(&last, 1), 2, 3, false}, {types.NewRowid(&last, 2), 2, 4, false}})
	compareRangeRows(t, p, 3, replayRangeBlocks)
	noData := NewPartitionState("", true, 42, false)
	replayRangeRows(t, noData, rows[:2])
	require.Nil(t, noData.blockRanges)
}

func TestReplayRangesGCBlockDedup(t *testing.T) {
	p := NewPartitionState("", false, 42, false)
	blockA := *objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
	blockB := *objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
	rows := make([]rangeRow, 0, 1200)
	for i := range 600 {
		rows = append(rows, rangeRow{types.NewRowid(&blockA, uint32(i)), 2, int32(i), false})
	}
	for i := range 600 {
		rows = append(rows, rangeRow{types.NewRowid(&blockB, uint32(i)), 2, int32(10000 + i), false})
	}
	replayRangeRows(t, p, rows)
	require.NotNil(t, p.blockRanges)
	require.Equal(t, 2, p.blockRanges.Len())

	// Directly verify rowRangeDropper collapses consecutive row deletes in the
	// same block into a single blockRanges B-tree delete while other blocks remain.
	q := p.Copy()
	var dropper rowRangeDropper
	iter := q.rows.Copy().Iter()
	for ok := iter.Seek(&RowEntry{BlockID: blockA}); ok; ok = iter.Next() {
		e := iter.Item()
		if e.BlockID != blockA {
			break
		}
		q.removeReplayRow(e, &dropper)
	}
	iter.Release()
	require.Equal(t, 1, dropper.drops)
	require.NotNil(t, q.blockRanges)
	require.Equal(t, 1, q.blockRanges.Len())
	_, okA := q.blockRanges.Get(&blockRangeSummary{block: blockA})
	_, okB := q.blockRanges.Get(&blockRangeSummary{block: blockB})
	require.False(t, okA)
	require.True(t, okB)
	compareRangeRows(t, q, 5, 0, 599, 10000, 10599, 99999)

	// Full HandleObjectEntry GC on blockA keeps blockB pruning intact.
	flushRangeBlock(t, p, blockA, 3)
	require.NotNil(t, p.blockRanges)
	require.Equal(t, 1, p.blockRanges.Len())
	compareRangeRows(t, p, 5, 0, 599, 10000, 10599, 99999)
	it := p.NewPrunedRowsIter(t.Context(), types.BuildTS(5, 0), readutil.ReplayInt32Equal{Name: "id", Value: 99999})
	defer it.Close()
	require.False(t, it.Next())
	require.Equal(t, 1, it.prune.seeks)
}

func columnMatches(it *rowsIter, seq uint16, name string, target int32) []rangeRow {
	defer it.Close()
	var rows []rangeRow
	for it.Next() {
		e := it.Entry()
		v := e.Batch.Int32Column(seq, name)
		if v == nil || (!v.IsNull(uint64(e.Offset)) && vector.GetFixedAtNoTypeCheck[int32](v, int(e.Offset)) == target) {
			val := target
			if v != nil && !v.IsNull(uint64(e.Offset)) {
				val = vector.GetFixedAtNoTypeCheck[int32](v, int(e.Offset))
			}
			rows = append(rows, rangeRow{e.RowID, e.Time.Physical(), val, false})
		}
	}
	return rows
}

func compareColumnRangeRows(t *testing.T, p *PartitionState, ts int64, seq uint16, name string, targets ...int32) {
	t.Helper()
	stamp := types.BuildTS(ts, 0)
	for _, target := range targets {
		pred := readutil.ReplayInt32Equal{Seq: seq, Name: name, Value: target}
		want := columnMatches(p.NewRowsIter(stamp, nil, false), seq, name, target)
		got := columnMatches(p.NewPrunedRowsIter(t.Context(), stamp, pred), seq, name, target)
		require.Equal(t, want, got, "ts=%d seq=%d name=%s target=%d", ts, seq, name, target)
	}
}

func replaySchemaBatch(
	t *testing.T,
	p *PartitionState,
	block types.Blockid,
	baseOffset uint32,
	ts int64,
	attrs []string,
	colTypes []types.T,
	pk int,
	fill func(mp *mpool.MPool, vs []*vector.Vector, i int),
	count int,
) {
	t.Helper()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	packer := types.NewPacker()
	defer packer.Close()
	vs := make([]*vector.Vector, 0, len(colTypes))
	for _, k := range colTypes {
		v := vector.NewVec(k.ToType(), mp)
		defer v.Free(mp)
		vs = append(vs, v)
	}
	for i := range count {
		require.NoError(t, vector.AppendFixed(vs[0], types.NewRowid(&block, baseOffset+uint32(i)), false, mp))
		require.NoError(t, vector.AppendFixed(vs[1], types.BuildTS(ts, 0), false, mp))
		fill(mp, vs, i)
	}
	p.HandleRowsInsert(t.Context(), mustMarshalVectors(vs...), attrs, pk, packer, mp)
}

func TestReplayRangesSchemaTransitions(t *testing.T) {
	p := NewPartitionState("", false, 42, false)
	block := *objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)

	// Batch 1: two eligible INT32 columns (a at seq=0, b at seq=1) + pk INT64 at seq=2.
	replaySchemaBatch(
		t, p, block, 0, 1,
		[]string{"row", "time", "a", "b", "pk"},
		[]types.T{types.T_Rowid, types.T_TS, types.T_int32, types.T_int32, types.T_int64},
		2,
		func(mp *mpool.MPool, vs []*vector.Vector, i int) {
			require.NoError(t, vector.AppendFixed(vs[2], int32(10+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[3], int32(100+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[4], int64(i), false, mp))
		},
		4,
	)
	require.NotNil(t, p.blockRanges)
	s1 := p.Copy()

	// Batch 2 on same block: rename b -> c at seq=1; slot 0 ("a") remains covered, slot 1 invalidated.
	replaySchemaBatch(
		t, p, block, 4, 2,
		[]string{"row", "time", "a", "c", "pk"},
		[]types.T{types.T_Rowid, types.T_TS, types.T_int32, types.T_int32, types.T_int64},
		2,
		func(mp *mpool.MPool, vs []*vector.Vector, i int) {
			require.NoError(t, vector.AppendFixed(vs[2], int32(20+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[3], int32(200+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[4], int64(10+i), false, mp))
		},
		4,
	)
	s2 := p.Copy()
	sum2, ok2 := s2.blockRanges.Get(&blockRangeSummary{block: block})
	require.True(t, ok2)
	require.Equal(t, "a", sum2.cols[0].name)
	require.Empty(t, sum2.cols[1].name)

	// Batch 3 on same block: restore (a, b); slot 1 ("b") MUST stay invalidated so historical rows are never skipped.
	replaySchemaBatch(
		t, p, block, 8, 3,
		[]string{"row", "time", "a", "b", "pk"},
		[]types.T{types.T_Rowid, types.T_TS, types.T_int32, types.T_int32, types.T_int64},
		2,
		func(mp *mpool.MPool, vs []*vector.Vector, i int) {
			require.NoError(t, vector.AppendFixed(vs[2], int32(30+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[3], int32(300+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[4], int64(20+i), false, mp))
		},
		4,
	)
	s3 := p.Copy()
	sum3, ok3 := s3.blockRanges.Get(&blockRangeSummary{block: block})
	require.True(t, ok3)
	require.Equal(t, "a", sum3.cols[0].name)
	require.Empty(t, sum3.cols[1].name)

	// Batch 4 on same block: type change on a (INT32 -> INT64) and drop b; whole block summary must invalidate.
	replaySchemaBatch(
		t, p, block, 12, 4,
		[]string{"row", "time", "a", "pk"},
		[]types.T{types.T_Rowid, types.T_TS, types.T_int64, types.T_int64},
		1,
		func(mp *mpool.MPool, vs []*vector.Vector, i int) {
			require.NoError(t, vector.AppendFixed(vs[2], int64(40+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[3], int64(30+i), false, mp))
		},
		4,
	)
	require.Nil(t, p.blockRanges)

	// Batch 5 on same block: revert to original (a, b) layout; block still has rows so summary MUST NOT re-initialize.
	replaySchemaBatch(
		t, p, block, 16, 5,
		[]string{"row", "time", "a", "b", "pk"},
		[]types.T{types.T_Rowid, types.T_TS, types.T_int32, types.T_int32, types.T_int64},
		2,
		func(mp *mpool.MPool, vs []*vector.Vector, i int) {
			require.NoError(t, vector.AppendFixed(vs[2], int32(50+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[3], int32(500+i), false, mp))
			require.NoError(t, vector.AppendFixed(vs[4], int64(40+i), false, mp))
		},
		4,
	)
	require.Nil(t, p.blockRanges)

	for _, snap := range []*PartitionState{s1, s2, s3, p} {
		for _, ts := range []int64{1, 2, 3, 4, 5} {
			compareColumnRangeRows(t, snap, ts, 0, "a", 10, 20, 30, 50, 999)
			compareColumnRangeRows(t, snap, ts, 1, "b", 100, 200, 300, 500, 999)
			compareColumnRangeRows(t, snap, ts, 1, "c", 100, 200, 300, 500, 999)
		}
	}
}
