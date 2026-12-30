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

package incrservice

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/stretchr/testify/require"
)

type narrowPlanStore struct {
	*autoIDCacheStore
	plans atomic.Int64
}

func (s *narrowPlanStore) AllocatePlanned(ctx context.Context, table uint64, col string, plan offsetPlan, op client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	s.plans.Add(1)
	return s.IncrValueStore.AllocatePlanned(ctx, table, col, plan, op)
}

func TestNarrowAutoColumnPolicyFromDefinition(t *testing.T) {
	for _, oid := range []types.T{types.T_int8, types.T_uint8, types.T_int16, types.T_uint16, types.T_int32, types.T_uint32, types.T_int64, types.T_uint64} {
		for _, hidden := range []bool{false, true} {
			for _, size := range []uint64{0, 1, 2, 10000} {
				t.Run(fmt.Sprintf("%s/hidden=%t/cache=%d", oid, hidden, size), func(t *testing.T) {
					def := &plan.TableDef{TblId: 42, AutoIdCache: size, Cols: []*plan.ColDef{
						{Name: "id", Hidden: hidden, Typ: plan.Type{Id: int32(oid), AutoIncr: true}},
					}}
					cols := GetAutoColumnFromDef(def)
					require.Len(t, cols, 1)
					isNarrow := oid == types.T_int8 || oid == types.T_uint8 || oid == types.T_int16 || oid == types.T_uint16
					require.Equal(t, !hidden && isNarrow, cols[0].narrow)
					require.Equal(t, size == 1 || (size == 0 && !hidden && isNarrow), cols[0].demandOnly())
					require.Equal(t, size, cols[0].CacheSize)
				})
			}
		}
	}
}

func TestNarrowAutoIDDefaultAcrossIndependentCaches(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		for _, oid := range []types.T{types.T_int8, types.T_uint8, types.T_int16, types.T_uint16} {
			for _, offset := range []uint64{0, 1, 10, 50, 100} {
				for _, batch := range []int{1, 2, 3, 7} {
					for _, capacity := range []int{0, 1, 10, 10000} {
						for _, hint := range []int64{0, math.MaxInt64 - 1} {
							t.Run(fmt.Sprintf("%s/offset=%d/batch=%d/capacity=%d/hint=%d", oid, offset, batch, capacity, hint), func(t *testing.T) {
								ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
								def := &plan.TableDef{TblId: 42, AutoIncrOffset: offset, Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(oid), AutoIncr: true}}}}
								cols := GetAutoColumnFromDef(def)
								store := &narrowPlanStore{autoIDCacheStore: &autoIDCacheStore{IncrValueStore: NewMemStore()}}
								require.NoError(t, store.Create(ctx, 42, cols, nil))
								cfg := Config{CountPerAllocate: capacity}
								cfg.adjust()
								mp := internalPrefetchTestMP(t)
								for cn := 0; cn < 2; cn++ {
									freshCols, err := store.GetColumns(ctx, 42, nil)
									require.NoError(t, err)
									a := newValueAllocator("", store)
									cache, err := newTableCache(ctx, "", 42, 0, freshCols, cfg, a, nil, true)
									require.NoError(t, err)
									before := offset + uint64(cn*batch)
									value, err := cache.currentValue(ctx, 42, 0, store)
									require.NoError(t, err)
									require.Equal(t, before+1, value)
									got, _, err := store.GetColumnValue(ctx, 42, "id", nil)
									require.NoError(t, err)
									require.Equal(t, before, got, "cold observation must not reserve a speculative range")
									switch oid {
									case types.T_int8:
										narrowAutoBatch[int8](t, ctx, cache, mp, oid, batch, hint, before)
									case types.T_uint8:
										narrowAutoBatch[uint8](t, ctx, cache, mp, oid, batch, hint, before)
									case types.T_int16:
										narrowAutoBatch[int16](t, ctx, cache, mp, oid, batch, hint, before)
									case types.T_uint16:
										narrowAutoBatch[uint16](t, ctx, cache, mp, oid, batch, hint, before)
									}
									got, _, err = store.GetColumnValue(ctx, 42, "id", nil)
									require.NoError(t, err)
									require.Equal(t, before+uint64(batch), got)
									require.NoError(t, cache.close())
									a.close()
								}
								require.Empty(t, store.requests(), "default narrow columns must not reserve speculative ranges")
								require.Equal(t, int64(2), store.plans.Load())
							})
						}
					}
				}
			}
		}
	})
}

func narrowAutoBatch[T ~int8 | ~uint8 | ~int16 | ~uint16](t *testing.T, ctx context.Context, cache incrTableCache, mp *mpool.MPool, oid types.T, count int, hint int64, offset uint64) {
	t.Helper()
	v := vector.NewVec(oid.ToType(), mp)
	defer v.Free(mp)
	for range count {
		require.NoError(t, vector.AppendFixed(v, T(0), true, mp))
	}
	_, err := cache.insertAutoValues(ctx, 42, []*vector.Vector{v}, count, hint)
	require.NoError(t, err)
	for i, got := range vector.MustFixedColWithTypeCheck[T](v) {
		require.Equal(t, T(offset+uint64(i)+1), got)
	}
}

func TestNarrowAutoColumnColdSQLMetadata(t *testing.T) {
	for _, oid := range []types.T{types.T_int8, types.T_uint8, types.T_int16, types.T_uint16, types.T_int32, types.T_uint32, types.T_int64, types.T_uint64} {
		for _, mode := range []string{"known", "unknown", "replacement", "missing", "corrupt"} {
			t.Run(fmt.Sprintf("%s/%s", oid, mode), func(t *testing.T) {
				mp := internalPrefetchTestMP(t)
				typ := oid.ToType()
				raw, err := typ.Marshal()
				require.NoError(t, err)
				if mode == "corrupt" {
					raw = []byte{0xff}
				}
				mem := executor.NewMemResult([]types.Type{types.T_varchar.ToType(), types.T_int32.ToType(), types.T_uint64.ToType(), types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_bool.ToType(), types.T_varchar.ToType()}, mp)
				mem.NewBatchWithRowCount(1)
				require.NoError(t, executor.AppendStringRows(mem, 0, []string{"id"}))
				require.NoError(t, executor.AppendFixedRows(mem, 1, []int32{1}))
				require.NoError(t, executor.AppendFixedRows(mem, 2, []uint64{3}))
				require.NoError(t, executor.AppendFixedRows(mem, 3, []uint64{1}))
				require.NoError(t, executor.AppendStringRows(mem, 4, []string{""}))
				require.NoError(t, executor.AppendFixedRows(mem, 5, []bool{false}))
				require.NoError(t, executor.AppendStringRows(mem, 6, []string{string(raw)}))
				result := mem.GetResult()
				if mode == "missing" {
					result.Batches[0].Vecs[6].SetNull(0)
				}
				ctx := t.Context()
				policyTable, allocatorTable := uint64(42), uint64(42)
				if mode == "known" {
					ctx = WithAutoIDCachePolicy(ctx, 42, 0)
				}
				if mode == "replacement" {
					policyTable = 99
					ctx = context.WithValue(ctx, autoColumnPolicyTableKey{}, policyTable)
				}
				exec := mock_executor.NewMockSQLExecutor(gomock.NewController(t))
				exec.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string, _ executor.Options) (executor.Result, error) {
					require.Contains(t, sql, fmt.Sprintf("c.att_relname_id = %d and c.attnum = col_index + 1", policyTable))
					require.Contains(t, sql, fmt.Sprintf("where table_id = %d", allocatorTable))
					require.Contains(t, sql, "c.att_is_hidden = 0")
					return result, nil
				})
				cols, err := (&sqlStore{exec: exec}).GetColumns(ctx, allocatorTable, nil)
				if mode == "corrupt" {
					require.Error(t, err)
					require.Nil(t, cols)
				} else {
					require.NoError(t, err)
					require.Len(t, cols, 1)
					want := mode != "missing" && (oid == types.T_int8 || oid == types.T_uint8 || oid == types.T_int16 || oid == types.T_uint16)
					require.Equal(t, want, cols[0].narrow)
					require.Equal(t, want, cols[0].demandOnly())
				}
			})
		}
	}
}

type narrowTestRow struct {
	value int64
	auto  bool
}

func TestNarrowAutoIDMixedRowOrder(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		for _, tc := range []struct {
			oid   types.T
			limit int64
		}{
			{types.T_int8, math.MaxInt8}, {types.T_uint8, math.MaxUint8},
			{types.T_int16, math.MaxInt16}, {types.T_uint16, math.MaxUint16},
		} {
			for _, offset := range []uint64{0, 1, 10, uint64(tc.limit - 2)} {
				for pattern, rows := range [][]narrowTestRow{
					{{0, true}, {3, false}, {0, true}, {6, false}, {0, true}, {tc.limit, false}},
					{{0, true}, {1, false}, {0, true}, {3, false}, {0, true}, {5, false}},
					{{10, false}, {0, true}, {1, false}, {0, true}},
					{{0, true}, {0, true}, {0, true}},
					{{tc.limit, false}, {0, true}},
					{{0, true}, {0, false}, {20, false}, {0, true}},
				} {
					for _, opt := range []AutoIncrementOptions{{Increment: 1, Offset: 1}, {Increment: 2, Offset: 1}, {Increment: 3, Offset: 2}} {
						t.Run(fmt.Sprintf("%s/start=%d/pattern=%d/inc=%d/off=%d", tc.oid, offset, pattern, opt.Increment, opt.Offset), func(t *testing.T) {
							switch tc.oid {
							case types.T_int8:
								runNarrowMixed[int8](t, tc.oid, rows, offset, uint64(tc.limit), opt)
							case types.T_uint8:
								runNarrowMixed[uint8](t, tc.oid, rows, offset, uint64(tc.limit), opt)
							case types.T_int16:
								runNarrowMixed[int16](t, tc.oid, rows, offset, uint64(tc.limit), opt)
							case types.T_uint16:
								runNarrowMixed[uint16](t, tc.oid, rows, offset, uint64(tc.limit), opt)
							}
						})
					}
				}
			}
		}
	})
}

func runNarrowMixed[T ~int8 | ~uint8 | ~int16 | ~uint16](t *testing.T, oid types.T, rows []narrowTestRow, offset, limit uint64, opt AutoIncrementOptions) {
	t.Helper()
	ctx := WithAutoIncrementOptions(defines.AttachAccountId(t.Context(), catalog.System_Account), opt.Increment, opt.Offset)
	store := &narrowPlanStore{autoIDCacheStore: &autoIDCacheStore{IncrValueStore: NewMemStore()}}
	col := AutoColumn{ColName: "id", Step: 1, Offset: offset, narrow: true}
	require.NoError(t, store.Create(ctx, 42, []AutoColumn{col}, nil))
	a := newValueAllocator("", store)
	defer a.close()
	c, err := newColumnCache(ctx, "", 42, col, Config{CountPerAllocate: 10000}, true, a, nil)
	require.NoError(t, err)
	defer c.close()
	mp := internalPrefetchTestMP(t)
	v := vector.NewVec(oid.ToType(), mp)
	defer v.Free(mp)
	manuals := make(map[uint64]bool)
	for _, r := range rows {
		require.NoError(t, vector.AppendFixed(v, T(r.value), r.auto, mp))
		if !r.auto && r.value > 0 {
			manuals[uint64(r.value)] = true
		}
	}
	// Independent, small integer oracle walks the integer domain rather than
	// using the allocator's modular range implementation.
	expected := make([]T, len(rows))
	watermark, first := offset, uint64(0)
	success := true
	for i, r := range rows {
		if !r.auto {
			expected[i] = T(r.value)
			watermark = max(watermark, uint64(r.value))
			continue
		}
		watermark++
		for watermark <= limit && (manuals[watermark] || watermark%opt.Increment != opt.Offset%opt.Increment) {
			watermark++
		}
		if watermark > limit {
			success = false
			break
		}
		expected[i] = T(watermark)
		if first == 0 {
			first = watermark
		}
	}
	gotFirst, err := c.insertAutoValues(ctx, 42, v, len(rows), nil)
	stored, _, readErr := store.GetColumnValue(ctx, 42, "id", nil)
	require.NoError(t, readErr)
	require.Empty(t, store.requests(), "one locked plan, not repeated range requests")
	require.Equal(t, int64(1), store.plans.Load())
	if !success {
		require.Error(t, err)
		require.Equal(t, offset, stored, "a rejected plan cannot publish a partial high-water mark")
		return
	}
	require.NoError(t, err)
	require.Equal(t, first, gotFirst)
	require.Equal(t, expected, vector.MustFixedColWithTypeCheck[T](v))
	require.Equal(t, watermark, stored)
}
