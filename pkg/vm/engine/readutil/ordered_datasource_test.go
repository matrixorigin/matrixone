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

package readutil

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

func TestUsableOrderZoneMap(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_varbinary)}
	truncated := objectio.NewZM(types.T_varbinary, 0)
	index.UpdateZM(truncated, bytes.Repeat([]byte{0xff}, 31))
	require.True(t, truncated.MaxTruncated())
	require.True(t, UsableOrderZoneMap(truncated, typ, false))
	require.False(t, UsableOrderZoneMap(truncated, typ, true))
	require.False(t, UsableOrderZoneMap(nil, typ, false))
	require.False(t, UsableOrderZoneMap(truncated, plan.Type{Id: int32(types.T_int32)}, false))
	decimal := objectio.NewZM(types.T_decimal64, 2)
	index.UpdateZM(decimal, types.EncodeDecimal64(new(types.Decimal64)))
	require.True(t, UsableOrderZoneMap(decimal, plan.Type{Id: int32(types.T_decimal64), Scale: 2}, false))
	require.False(t, UsableOrderZoneMap(decimal, plan.Type{Id: int32(types.T_decimal64), Scale: 3}, false))
}

type orderedScanFailReadFS struct {
	fileservice.FileService
	err error
}

func (fs orderedScanFailReadFS) Read(context.Context, *fileservice.IOVector) error { return fs.err }

func TestRemoteDataSourceOrderedBlocks(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	})
	fs := testutil.NewSharedFS()
	t.Cleanup(func() { fs.Close(ctx) })
	writer := ioutil.ConstructWriter(0, []uint16{0}, -1, false, false, fs)
	// Eight rows suffice: a late winner, an equal boundary, a worse block,
	// and unknown metadata. No cluster or full storage-sized blocks are needed.
	for i, values := range [][]int64{{0, 1}, {9, 10}, {8, 9}, {0, 0}} {
		bat := batch.NewWithSize(1)
		t.Cleanup(func() { bat.Clean(mp) })
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		for _, value := range values {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, i == 3, mp))
		}
		bat.SetRowCount(len(values))
		_, err := writer.WriteBatch(bat)
		require.NoError(t, err)
	}
	_, _, err := writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	require.Equal(t, uint32(4), stats.BlkCnt())
	data := NewBlockListRelationData(0)
	for i := uint16(0); i < 4; i++ {
		blk := stats.ConstructBlockInfo(i)
		data.AppendBlockInfo(&blk)
	}
	order := func(flag plan.OrderBySpec_OrderByFlag, nullable bool) []*plan.OrderBySpec {
		return []*plan.OrderBySpec{{
			Expr: &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64), NotNullable: !nullable},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "db.t.k", ColPos: 5}}},
			Flag: flag,
		}}
	}
	next := func(ds *RemoteDataSource, callCtx context.Context) (*objectio.BlockInfo, engine.DataState, error) {
		return ds.Next(callCtx, []string{"k"}, []types.Type{types.T_int64.ToType()}, []uint16{0}, -1, nil, nil, nil)
	}
	threshold := func(value int64) objectio.ZoneMap {
		zm := objectio.NewZM(types.T_int64, 0)
		index.UpdateZM(zm, types.EncodeInt64(&value))
		return zm
	}

	t.Run("metadata_error", func(t *testing.T) {
		want := errors.New("ordered metadata read failed")
		ds := NewRemoteDataSource(ctx, orderedScanFailReadFS{FileService: fs, err: want}, timestamp.Timestamp{}, data)
		defer ds.Close()
		ds.SetOrderBy(order(plan.OrderBySpec_DESC, false))
		_, _, err := next(ds, ctx)
		require.ErrorIs(t, err, want)
		require.Zero(t, ds.cursor)
		require.Nil(t, ds.orderedBlocks)
	})

	t.Run("dotted_names", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			cols []string
			want []uint16
		}{
			{"t.1.k", []string{"pad", "k"}, []uint16{3, 1, 2}},
			{"t.x.k", []string{"k", "x.k"}, []uint16{3, 1, 2}},
			{"t.1.x.k", []string{"pad", "X.K"}, []uint16{3, 1, 2}},
			{"t.k", []string{"t.k", "k"}, []uint16{0, 1, 2, 3}}, // ambiguous
		} {
			ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, data)
			defer ds.Close()
			by := order(plan.OrderBySpec_DESC, false)
			by[0].Expr.GetCol().Name = tc.name
			ds.SetOrderBy(by)
			ds.SetFilterZM(threshold(9))
			var got []uint16
			for {
				// The first column has no zone map in the file.
				typs := []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}
				blk, state, err := ds.Next(ctx, tc.cols, typs, []uint16{5, 0}, -1, nil, nil, nil)
				require.NoError(t, err)
				if state == engine.End {
					break
				}
				got = append(got, blk.MetaLocation().ID())
			}
			require.Equal(t, tc.want, got, tc.name)
		}
	})

	t.Run("ordered_scan_asks_for_no_object_columns", func(t *testing.T) {
		rec := &objectPrefetchRecordingFS{FileService: fs}
		colCtx := fileservice.WithFileServicePolicy(ctx, fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)
		ds := NewRemoteDataSource(colCtx, rec, timestamp.Timestamp{}, data)
		defer ds.Close()
		ds.SetOrderBy(order(plan.OrderBySpec_DESC, false))
		for {
			_, state, err := next(ds, colCtx)
			require.NoError(t, err)
			if state == engine.End {
				break
			}
		}
		require.Empty(t, rec.requests(), "an ordered scan asks for no object's columns")
	})

	t.Run("appendable_blocks_are_not_pruned", func(t *testing.T) {
		appendableData := NewBlockListRelationData(0)
		for i := uint16(0); i < 4; i++ {
			blk := stats.ConstructBlockInfo(i)
			if i == 1 { // its old zonemap would otherwise be worse than 8
				blk.ObjectFlags |= objectio.ObjectFlag_Appendable
			}
			appendableData.AppendBlockInfo(&blk)
		}
		ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, appendableData)
		defer ds.Close()
		ds.SetOrderBy(order(plan.OrderBySpec_ASC, false))
		ds.SetFilterZM(threshold(8))
		var got []uint16
		for {
			blk, state, err := next(ds, ctx)
			require.NoError(t, err)
			if state == engine.End {
				break
			}
			got = append(got, blk.MetaLocation().ID())
		}
		require.ElementsMatch(t, []uint16{0, 1, 2, 3}, got)
	})

	for _, tc := range []struct {
		name     string
		flag     plan.OrderBySpec_OrderByFlag
		value    int64
		want     []uint16
		nullable bool
		unmapped bool
	}{
		{name: "descending_tie", flag: plan.OrderBySpec_DESC, value: 9, want: []uint16{3, 1, 2}},
		{name: "ascending_tie", value: 8, want: []uint16{3, 0, 2}},
		{name: "nullable_fallback", value: -1, nullable: true, want: []uint16{0, 1, 2, 3}},
		{name: "unmapped_fallback", value: -1, unmapped: true, want: []uint16{0, 1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, data)
			defer ds.Close()
			by := order(tc.flag, tc.nullable)
			if tc.unmapped {
				by[0].Expr.GetCol().Name = "absent"
			}
			ds.SetOrderBy(by)
			zm := threshold(tc.value)
			ds.SetFilterZM(zm)
			// A weaker later message must not loosen an already accepted bound.
			weaker := tc.value + 1
			if tc.flag&plan.OrderBySpec_DESC != 0 {
				weaker = tc.value - 1
			}
			ds.SetFilterZM(threshold(weaker))
			if !tc.nullable && !tc.unmapped {
				require.Equal(t, zm, ds.filterZM)
			}
			var got []uint16
			for {
				blk, state, err := next(ds, ctx)
				require.NoError(t, err)
				if state == engine.End {
					break
				}
				got = append(got, blk.MetaLocation().ID())
			}
			require.Equal(t, tc.want, got)
			for i := 0; i < 4; i++ {
				blk := data.GetBlockInfo(i)
				require.Equal(t, uint16(i), blk.MetaLocation().ID(), "不能修改共享输入排列")
			}
			ds.Close()
			require.Nil(t, ds.filterZM)
			require.Nil(t, ds.orderedBlocks)
			require.Zero(t, ds.cursor)
		})
	}

	for _, tc := range []struct {
		name      string
		orderName string
		cols      []string
	}{
		{name: "ambiguous_quoted_name_fallback", orderName: "t.k", cols: []string{"t.k", "k"}},
		{name: "distinct_unicode_names", orderName: "t.ς", cols: []string{"σ", "ς"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, data)
			defer ds.Close()
			by := order(plan.OrderBySpec_DESC, false)
			by[0].Expr.GetCol().Name = tc.orderName
			ds.SetOrderBy(by)
			ds.SetFilterZM(threshold(9))
			// The requested column has no metadata in this older object. Neither
			// qualification ambiguity nor Unicode case folding may select its neighbor.
			var got []uint16
			for {
				blk, state, err := ds.Next(ctx, tc.cols,
					[]types.Type{types.T_int64.ToType(), types.T_int64.ToType()}, []uint16{0, 1}, -1, nil, nil, nil)
				require.NoError(t, err)
				if state == engine.End {
					break
				}
				got = append(got, blk.MetaLocation().ID())
			}
			require.ElementsMatch(t, []uint16{0, 1, 2, 3}, got)
		})
	}

	t.Run("concurrent_readers", func(t *testing.T) {
		type result struct {
			desc bool
			ids  []uint16
			err  error
		}
		results := make(chan result, 2)
		var workers sync.WaitGroup
		for _, desc := range []bool{false, true} {
			workers.Go(func() {
				ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, data)
				defer ds.Close()
				flag := plan.OrderBySpec_ASC
				if desc {
					flag = plan.OrderBySpec_DESC
				}
				ds.SetOrderBy(order(flag, false))
				ds.SetFilterZM(threshold(8))
				got := result{desc: desc}
				for {
					blk, state, err := next(ds, ctx)
					if err != nil || state == engine.End {
						got.err = err
						break
					}
					got.ids = append(got.ids, blk.MetaLocation().ID())
				}
				results <- got
			})
		}
		workers.Wait()
		close(results)
		for got := range results {
			require.NoError(t, got.err)
			want := []uint16{3, 0, 2}
			if got.desc {
				want = []uint16{3, 1, 2}
			}
			require.Equal(t, want, got.ids)
		}
	})

	t.Run("cancel_then_reuse", func(t *testing.T) {
		ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, data)
		defer ds.Close()
		ds.SetOrderBy(order(plan.OrderBySpec_DESC, false))
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, _, err := next(ds, canceled)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, ds.cursor)
		ds.Close()
		blk, state, err := next(ds, ctx)
		require.NoError(t, err)
		require.Equal(t, engine.Persisted, state)
		require.Equal(t, uint16(3), blk.MetaLocation().ID())
	})
}

type objectPrefetchRecordingFS struct {
	fileservice.FileService
	mu   sync.Mutex
	reqs []fileservice.ObjectPrefetch
}

func (fs *objectPrefetchRecordingFS) PrefetchObject(_ context.Context, req fileservice.ObjectPrefetch) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.reqs = append(fs.reqs, req)
	return nil
}

func (fs *objectPrefetchRecordingFS) requests() []fileservice.ObjectPrefetch {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return slices.Clone(fs.reqs)
}

// metaGatedFS holds the reads of every object but open until gate closes or the read's
// context ends.
type metaGatedFS struct {
	*objectPrefetchRecordingFS
	open string
	gate chan struct{}
}

func (fs *metaGatedFS) Read(ctx context.Context, vec *fileservice.IOVector) error {
	if vec.FilePath != fs.open {
		select {
		case <-fs.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fs.objectPrefetchRecordingFS.Read(ctx, vec)
}

// writeColumnObjects writes objects of 3 blocks each, with an int32 column 0 and a vector
// column 1 whose ranges the objects record, and returns relation data over their blocks.
func writeColumnObjects(t *testing.T, fs fileservice.FileService, objects int) (engine.RelData, []objectio.ObjectStats) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	ctx := context.Background()
	const rows = 100
	data := NewBlockListRelationData(0)
	var stats []objectio.ObjectStats
	for o := 0; o < objects; o++ {
		id := objectio.NewObjectid()
		name := objectio.BuildObjectNameWithObjectID(&id)
		writer, err := objectio.NewObjectWriter(name, fs, 0, []uint16{0, 1}, nil)
		require.NoError(t, err)
		for blk := 0; blk < 3; blk++ {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
			bat.Vecs[1] = vector.NewVec(types.T_array_float32.ToType(), mp)
			for row := 0; row < rows; row++ {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(row), false, mp))
				require.NoError(t, vector.AppendArray(bat.Vecs[1], make([]float32, 32), false, mp))
			}
			bat.SetRowCount(rows)
			_, err := writer.Write(bat)
			require.NoError(t, err)
			bat.Clean(mp)
		}
		writer.WriteObjectMeta(ctx, 3*rows, []objectio.ColumnMeta{objectio.BuildObjectColumnMeta(), objectio.BuildObjectColumnMeta()})
		blocks, err := writer.WriteEnd(ctx)
		require.NoError(t, err)
		stats = append(stats, writer.GetObjectStats())
		for i, b := range blocks {
			loc := objectio.BuildLocation(name, b.GetExtent(), rows, uint16(i))
			block := objectio.BlockInfo{BlockID: *objectio.BuildObjectBlockid(name, uint16(i)), MetaLoc: objectio.ObjectLocation(loc)}
			data.AppendBlockInfo(&block)
		}
	}
	return data, stats
}

// A remote scan of some columns prefetches the ranges of those columns, once per object
// ahead of the scan and once due now when the scan enters the object, for the scan it
// closes; other scans do not.
func TestRemoteDataSourcePrefetchesColumns(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy fileservice.Policy
		want   bool
	}{
		{name: "column ranges", policy: fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch, want: true},
		{name: "whole objects", policy: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem, err := fileservice.NewMemoryFS("mem", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			fs := &objectPrefetchRecordingFS{FileService: mem}
			data, stats := writeColumnObjects(t, mem, 2)
			ctx := fileservice.WithFileServicePolicy(context.Background(), tc.policy)
			ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, data)
			for i := 0; i < data.DataCnt(); i++ {
				_, state, err := ds.Next(ctx, nil, nil, []uint16{0}, 0, nil, nil, nil)
				require.NoError(t, err)
				require.Equal(t, engine.Persisted, state)
			}
			_, state, err := ds.Next(ctx, nil, nil, []uint16{0}, 0, nil, nil, nil)
			require.NoError(t, err)
			require.Equal(t, engine.End, state)
			if !tc.want {
				require.Empty(t, fs.requests())
				ds.Close()
				return
			}
			require.Eventually(t, func() bool { return len(fs.requests()) == 2*len(stats) },
				10*time.Second, time.Millisecond)
			reqs := fs.requests()
			byObject := make(map[string][]fileservice.ObjectPrefetch)
			for _, req := range reqs {
				byObject[req.FilePath] = append(byObject[req.FilePath], req)
				require.Len(t, req.Ranges, 1)
				require.Equal(t, req.Ranges[0].Size, req.Size)
				require.NotNil(t, req.Scan)
				require.Same(t, reqs[0].Scan, req.Scan)
			}
			require.Len(t, byObject, len(stats))
			for _, st := range stats {
				reqs := byObject[st.ObjectName().String()]
				require.Len(t, reqs, 2, "ahead of the scan, and when the scan enters it")
				require.Equal(t, reqs[0].Ranges, reqs[1].Ranges)
				require.Less(t, reqs[0].Size, int64(st.Size()), "the columns not read are not downloaded")
				require.LessOrEqual(t, min(reqs[0].Due, reqs[1].Due), time.Now().UnixNano(), "due when the scan enters it")
			}
			ds.Close()
			require.Nil(t, ds.prefetch.scan, "the scan's prefetches end with it")
		})
	}
}

// A remote scan returns its first block while the metadata reads of the objects ahead of
// it wait, makes their prefetches once the reads go on, and stops waiting for them when it
// closes.
func TestRemoteDataSourceDoesNotWaitForMetadataAhead(t *testing.T) {
	for _, closeGated := range []bool{false, true} {
		name := "reads_go_on"
		if closeGated {
			name = "close_while_reads_wait"
		}
		t.Run(name, func(t *testing.T) {
			mem, err := fileservice.NewMemoryFS("mem", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			data, stats := writeColumnObjects(t, mem, 4)
			fs := &metaGatedFS{
				objectPrefetchRecordingFS: &objectPrefetchRecordingFS{FileService: mem},
				open:                      stats[0].ObjectName().String(),
				gate:                      make(chan struct{}),
			}
			var once sync.Once
			release := func() { once.Do(func() { close(fs.gate) }) }
			defer release()
			ctx := fileservice.WithFileServicePolicy(context.Background(), fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)
			ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, data)

			type result struct {
				blk   *objectio.BlockInfo
				state engine.DataState
				err   error
			}
			done := make(chan result, 1)
			go func() {
				blk, state, err := ds.Next(ctx, nil, nil, []uint16{0}, 0, nil, nil, nil)
				done <- result{blk, state, err}
			}()
			var res result
			select {
			case res = <-done:
			case <-time.After(10 * time.Second):
				release()
				<-done
				ds.Close()
				t.Fatal("the first block waited for the metadata of the objects ahead")
			}
			require.NoError(t, res.err)
			require.Equal(t, engine.Persisted, res.state)
			require.Equal(t, stats[0].ObjectName().String(), res.blk.MetaLocation().Name().String())
			for _, req := range fs.requests() {
				require.Equal(t, fs.open, req.FilePath, "no prefetch of an object whose metadata waits")
			}

			if closeGated {
				ds.Close()
				release()
				for _, req := range fs.requests() {
					require.Equal(t, fs.open, req.FilePath, "no prefetch after the scan closes")
				}
				return
			}
			release()
			require.Eventually(t, func() bool {
				objects := make(map[string]bool)
				for _, req := range fs.requests() {
					objects[req.FilePath] = true
				}
				return len(objects) == len(stats)
			}, 10*time.Second, time.Millisecond)
			ds.Close()
		})
	}
}

// A scan uses the pace of scans until it has read enough to measure its own, which then
// counts toward the pace of scans.
func TestScanPace(t *testing.T) {
	saved := scanPaces.Load()
	t.Cleanup(func() { scanPaces.Store(saved) })
	scanPaces.Store(math.Float64bits(100))

	now := time.Now()
	var p ScanPrefetch
	require.Equal(t, 100.0, p.Pace(now, 0), "nothing read yet")
	require.Equal(t, 100.0, p.Pace(now.Add(time.Second), scanPaceMinBlocks-1), "too few blocks")

	require.InDelta(t, 200.0, p.Pace(now.Add(2*time.Second), 400), 1e-9)
	require.InDelta(t, (1-scanPaceWeight)*100+scanPaceWeight*200, math.Float64frombits(scanPaces.Load()), 1e-9)
}
