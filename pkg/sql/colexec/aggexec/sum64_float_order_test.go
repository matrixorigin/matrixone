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

package aggexec

import (
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// mixedFloat is a value of many magnitudes for row: sums of such values
// round differently in different orders.
func mixedFloat(row int) float64 {
	seed := uint64(row)*0x9E3779B97F4A7C15 + 7
	seed ^= seed >> 29
	seed *= 0xBF58476D1CE4E5B9
	return math.Ldexp(float64(seed>>11)/(1<<53)-0.5, int(seed>>3%80)-40)
}

// valueRow is the row of vec's values that holds row's value.
func valueRow(vec *vector.Vector, row int) int {
	if vec.IsConst() {
		return 0
	}
	return row
}

var floatSumArgs = []struct {
	typ   types.Type
	value func(row int) any
	get   func(vec *vector.Vector, row int) float64
}{
	{types.T_float32.ToType(), func(row int) any { return float32(mixedFloat(row)) },
		func(vec *vector.Vector, row int) float64 {
			return float64(vector.GetFixedAtNoTypeCheck[float32](vec, row))
		}},
	{types.T_float64.ToType(), func(row int) any { return mixedFloat(row) },
		func(vec *vector.Vector, row int) float64 {
			return vector.GetFixedAtNoTypeCheck[float64](vec, row)
		}},
}

// requireSums flushes exec and requires, bit for bit, want's sum for each
// group, NULL for a group missing from want.
func requireSums(t *testing.T, mp *mpool.MPool, exec AggFuncExec, groups int, want map[int]float64) {
	vecs, err := exec.Flush()
	require.NoError(t, err)
	group := 0
	for _, vec := range vecs {
		for row := range vec.Length() {
			w, ok := want[group]
			require.Equal(t, !ok, vec.IsNull(uint64(row)), "group %d", group)
			if ok {
				got := vector.GetFixedAtNoTypeCheck[float64](vec, row)
				require.Equal(t, math.Float64bits(w), math.Float64bits(got),
					"group %d: want %v, got %v", group, w, got)
			}
			group++
		}
		vec.Free(mp)
	}
	require.Equal(t, groups, group)
}

// TestGroupSumAddsFloatsPerFill: the group operator's SUM over FLOAT and
// DOUBLE adds as the executor makeAgg builds does: each fill sums its rows
// of a group in row order, from zero, and adds that to the group's sum. So
// it returns the same bits as that executor for fills of up to
// hashmap.UnitLimit rows, the most the group operator passes, over one
// state chunk or several, and for BulkFill and Fill. A longer fill adds as
// fills of hashmap.UnitLimit rows.
func TestGroupSumAddsFloatsPerFill(t *testing.T) {
	groupCounts := []int{1, 4, 300, AggBatchSize + 808}
	chunkSizes := []int{1, 7, 64, 256, AggBatchSize}
	if testing.Short() {
		groupCounts = []int{1, 300, AggBatchSize + 808}
		chunkSizes = []int{1, 64, 256, AggBatchSize}
	}
	for _, arg := range floatSumArgs {
		for _, groups := range groupCounts {
			for _, order := range []string{"random", "runs", "sorted"} {
				for _, mode := range []string{"plain", "nulls", "sparse", "constant"} {
					name := fmt.Sprintf("%s/groups=%d/%s/%s", arg.typ.String(), groups, order, mode)
					t.Run(name, func(t *testing.T) {
						t.Parallel()
						mp := mpool.MustNewZero()
						// Two batches cover cross-batch fills; large group counts still
						// exercise multiple state chunks and every chunk size.
						batches := sumInput(t, mp, arg.typ, arg.value, groups, max(2*AggBatchSize, 2*groups), order, mode)
						require.GreaterOrEqual(t, len(batches), 2)
						for _, chunk := range chunkSizes {
							name := fmt.Sprintf("chunk=%d", chunk)
							t.Run(name, func(t *testing.T) {
								got, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
								require.NoError(t, err)
								require.NoError(t, got.GroupGrow(groups))
								// The executor makeAgg builds keeps a table of the
								// groups of a fill, 255 at most: past that it adds
								// rows one by one, so compare only fills that can
								// hold no more groups.
								var main AggFuncExec
								if chunk <= 256 {
									main, err = MakeAgg(mp, AggIdOfSum, false, arg.typ)
									require.NoError(t, err)
									require.NoError(t, main.GroupGrow(groups))
								}
								want := map[int]float64{}
								for _, b := range batches {
									vectors := []*vector.Vector{b.vec}
									for offset := 0; offset < len(b.groups); offset += chunk {
										end := min(offset+chunk, len(b.groups))
										require.NoError(t, got.BatchFill(offset, b.groups[offset:end], vectors))
										if main != nil {
											require.NoError(t, main.BatchFill(offset, b.groups[offset:end], vectors))
										}
										for piece := offset; piece < end; piece += hashmap.UnitLimit {
											fill := map[int]float64{}
											for row := piece; row < min(piece+hashmap.UnitLimit, end); row++ {
												if group := b.groups[row]; group != GroupNotMatched && !b.vec.IsNull(uint64(row)) {
													fill[int(group-1)] += arg.get(b.vec, valueRow(b.vec, row))
												}
											}
											for group, sum := range fill {
												want[group] += sum
											}
										}
									}
								}
								requireSums(t, mp, got, groups, want)
								got.Free()
								if main != nil {
									requireSums(t, mp, main, groups, want)
									main.Free()
								}
							})
						}
						for _, b := range batches {
							b.vec.Free(mp)
						}
						require.Zero(t, mp.CurrNB())
					})
				}
			}
		}
		for _, mode := range []string{"plain", "nulls", "sparse", "constant"} {
			t.Run(arg.typ.String()+"/bulk-and-row/"+mode, func(t *testing.T) {
				mp := mpool.MustNewZero()
				batches := sumInput(t, mp, arg.typ, arg.value, 1, 3*AggBatchSize, "random", mode)
				exec, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
				require.NoError(t, err)
				require.NoError(t, exec.GroupGrow(1))
				want := map[int]float64{}
				for i, b := range batches {
					vectors := []*vector.Vector{b.vec}
					var fill float64
					for row := range b.groups {
						if !b.vec.IsNull(uint64(row)) {
							v := arg.get(b.vec, valueRow(b.vec, row))
							if i%2 == 0 {
								fill += v
							} else {
								want[0] += v
							}
						}
					}
					if i%2 == 0 {
						require.NoError(t, exec.BulkFill(0, vectors))
						want[0] += fill
					} else {
						for row := range b.groups {
							require.NoError(t, exec.Fill(0, row, vectors))
						}
					}
					b.vec.Free(mp)
				}
				requireSums(t, mp, exec, 1, want)
				exec.Free()
				require.Zero(t, mp.CurrNB())
			})
		}
	}
}

// TestGroupSumDoubleCancellation: finite DOUBLE values that cancel give the
// sum of the executor makeAgg builds, however they are filled. The values
// of one fill sum from zero, as one sum: -1e308, then 1e308 + 1e308 alone
// would be +Inf. Each fill's sum adds to the group's: 1e308, then 255 zeros,
// then a fill of 1e308, -1e308, 0, 0 stays 1e308, where adding the second
// 1e308 to the first would be +Inf. Fills of 3 rows split the first values
// into sums of -1e308, +Inf and -Inf, so both give NaN.
func TestGroupSumDoubleCancellation(t *testing.T) {
	boundary := make([]float64, 260)
	boundary[0], boundary[256], boundary[257] = 1e308, 1e308, -1e308
	for _, tc := range []struct {
		name   string
		values []float64
		chunk  int // rows per BatchFill; 0 for BulkFill, -1 for Fill
		want   float64
	}{
		{"cancel/batch", []float64{-1e308, 0, 0, 0, 1e308, 1e308, -1e308, -1e308}, 8, -1e308},
		{"cancel/batch=3", []float64{-1e308, 0, 0, 0, 1e308, 1e308, -1e308, -1e308}, 3, math.NaN()},
		{"cancel/bulk", []float64{-1e308, 0, 0, 0, 1e308, 1e308, -1e308, -1e308}, 0, -1e308},
		{"cancel/row", []float64{-1e308, 0, 0, 0, 1e308, 1e308, -1e308, -1e308}, -1, -1e308},
		{"boundary/batch=256", boundary, 256, 1e308},
		{"boundary/batch=128", boundary, 128, 1e308},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			vec := vector.NewVec(types.T_float64.ToType(), mp)
			require.NoError(t, vector.AppendFixedList(vec, tc.values, nil, mp))
			vectors := []*vector.Vector{vec}
			groups := make([]uint64, len(tc.values))
			for i := range groups {
				groups[i] = 1
			}
			var execs [2]AggFuncExec
			var err error
			execs[0], err = MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, types.T_float64.ToType())
			require.NoError(t, err)
			execs[1], err = MakeAgg(mp, AggIdOfSum, false, types.T_float64.ToType())
			require.NoError(t, err)
			for _, exec := range execs {
				require.NoError(t, exec.GroupGrow(1))
				switch {
				case tc.chunk > 0:
					for offset := 0; offset < len(groups); offset += tc.chunk {
						require.NoError(t, exec.BatchFill(offset, groups[offset:min(offset+tc.chunk, len(groups))], vectors))
					}
				case tc.chunk == 0:
					require.NoError(t, exec.BulkFill(0, vectors))
				default:
					for row := range groups {
						require.NoError(t, exec.Fill(0, row, vectors))
					}
				}
				if math.IsNaN(tc.want) {
					vecs, err := exec.Flush()
					require.NoError(t, err)
					require.True(t, math.IsNaN(vector.GetFixedAtNoTypeCheck[float64](vecs[0], 0)))
					vecs[0].Free(mp)
				} else {
					requireSums(t, mp, exec, 1, map[int]float64{0: tc.want})
				}
				exec.Free()
			}
			vec.Free(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
}

// Compare small live-group tables with the original full table, including
// fill boundaries, unmatched rows, and bit patterns of non-finite results.
func TestGroupSumFloatSmallTables(t *testing.T) {
	for _, arg := range []struct {
		name  string
		typ   types.Type
		value func(int) any
	}{
		{"float32", types.T_float32.ToType(), func(row int) any {
			return []float32{0, float32(math.Copysign(0, -1)), -1.25, 2.5,
				math.MaxFloat32, -math.MaxFloat32, float32(math.Inf(1)), float32(math.Inf(-1)),
				math.Float32frombits(0x7fc01234), math.Float32frombits(0x7f801234)}[row%10]
		}},
		{"float64", types.T_float64.ToType(), func(row int) any {
			return []float64{math.Copysign(0, -1), math.SmallestNonzeroFloat64, -1.25, 2.5,
				1e308, -1e308, math.Inf(1), math.Inf(-1),
				math.Float64frombits(0x7ff8000000001234), math.Float64frombits(0x7ff0000000001234)}[row%10]
		}},
	} {
		for _, groupCount := range []int{1, 2, 16, 17, 64, 65} {
			for _, mode := range []string{"plain", "nulls", "all-null", "constant", "const-null", "dict"} {
				t.Run(fmt.Sprintf("%s/groups=%d/%s", arg.name, groupCount, mode), func(t *testing.T) {
					mp := mpool.MustNewZero()
					defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
					inputMode := mode
					if mode == "dict" {
						inputMode = "nulls"
					}
					b := sumInput(t, mp, arg.typ, arg.value, groupCount, 2*hashmap.UnitLimit+19, "random", inputMode)[0]
					defer b.vec.Free(mp)
					gotVec, oldVec := b.vec, b.vec
					if mode == "dict" {
						gotVec, oldVec = vector.NewVec(arg.typ, mp), vector.NewVec(arg.typ, mp)
						defer gotVec.Free(mp)
						defer oldVec.Free(mp)
						ok, err := vector.EncodeDict(gotVec, b.vec, mp)
						require.NoError(t, err)
						require.True(t, ok)
						ok, err = vector.EncodeDict(oldVec, b.vec, mp)
						require.NoError(t, err)
						require.True(t, ok)
					}
					got, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
					require.NoError(t, err)
					defer got.Free()
					old, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
					require.NoError(t, err)
					defer old.Free()
					require.NoError(t, got.GroupGrow(groupCount))
					require.NoError(t, old.GroupGrow(groupCount))
					for _, span := range [][2]int{{0, 7}, {7, len(b.groups)}} {
						groups := b.groups[span[0]:span[1]]
						require.NoError(t, got.BatchFill(span[0], groups, []*vector.Vector{gotVec}))
						if oldVec.IsConstNull() {
							continue
						}
						for start := 0; start < len(groups); start += hashmap.UnitLimit {
							end := min(start+hashmap.UnitLimit, len(groups))
							var table [hashmap.UnitLimit]floatFillGroup
							ae := &old.(*groupAggExec).aggExec
							switch ae.argTypes[0].Oid {
							case types.T_float32:
								(&sum64Exec[float32, float64]{ae}).floatFill(span[0]+start, groups[start:end], oldVec, table[:0])
							case types.T_float64:
								(&sum64Exec[float64, float64]{ae}).floatFill(span[0]+start, groups[start:end], oldVec, table[:0])
							default:
								t.Fatal("unexpected SUM executor")
							}
						}
					}
					gotOut, err := got.Flush()
					require.NoError(t, err)
					defer gotOut[0].Free(mp)
					oldOut, err := old.Flush()
					require.NoError(t, err)
					defer oldOut[0].Free(mp)
					require.Equal(t, groupCount, gotOut[0].Length())
					for row := range groupCount {
						require.Equal(t, oldOut[0].IsNull(uint64(row)), gotOut[0].IsNull(uint64(row)), "row %d", row)
						if !oldOut[0].IsNull(uint64(row)) {
							require.Equal(t,
								math.Float64bits(vector.GetFixedAtNoTypeCheck[float64](oldOut[0], row)),
								math.Float64bits(vector.GetFixedAtNoTypeCheck[float64](gotOut[0], row)), "row %d", row)
						}
					}
				})
			}
		}
	}
	t.Run("non-finite-across-fills", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			values []float64
		}{
			{"opposite-infinities", []float64{math.Inf(1), math.Inf(-1)}},
			{"nan-payloads", []float64{math.Float64frombits(0x7ff8000000001234), math.Float64frombits(0x7ff8000000005678)}},
			{"signaling-nan", []float64{math.Float64frombits(0x7ff0000000001234), 1}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mp := mpool.MustNewZero()
				defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
				vec := vector.NewVec(types.T_float64.ToType(), mp)
				defer vec.Free(mp)
				require.NoError(t, vector.AppendFixedList(vec, tc.values, nil, mp))
				got := newDefExec(mp, AggIdOfSum, sum64Def[float64, float64](types.T_float64.ToType()))
				defer got.Free()
				old := newDefExec(mp, AggIdOfSum, sum64Def[float64, float64](types.T_float64.ToType()))
				defer old.Free()
				require.NoError(t, got.GroupGrow(1))
				require.NoError(t, old.GroupGrow(1))
				for row := range tc.values {
					groups := []uint64{1}
					require.NoError(t, got.BatchFill(row, groups, []*vector.Vector{vec}))
					var table [hashmap.UnitLimit]floatFillGroup
					(&sum64Exec[float64, float64]{&old.aggExec}).floatFill(row, groups, vec, table[:0])
				}
				gotOut, err := got.Flush()
				require.NoError(t, err)
				defer gotOut[0].Free(mp)
				oldOut, err := old.Flush()
				require.NoError(t, err)
				defer oldOut[0].Free(mp)
				gotValue := vector.GetFixedAtNoTypeCheck[float64](gotOut[0], 0)
				oldValue := vector.GetFixedAtNoTypeCheck[float64](oldOut[0], 0)
				require.True(t, math.IsNaN(gotValue))
				require.Equal(t, math.Float64bits(oldValue), math.Float64bits(gotValue))
			})
		}
	})
}

// TestGroupSumFloatFillHoldsNoMemory: a float BatchFill keeps the sums of
// its groups in a table on the stack, so even the first fill over groups
// that have sums allocates nothing, and the executor holds nothing beyond
// its state, whatever the fill's length; a fill longer than
// hashmap.UnitLimit rows takes the same path in pieces.
func TestGroupSumFloatFillHoldsNoMemory(t *testing.T) {
	for _, tc := range []struct{ rows, groups int }{
		{1, 1}, {16, 16}, {17, 17}, {64, 64}, {65, 65},
		{hashmap.UnitLimit, hashmap.UnitLimit}, {hashmap.UnitLimit + 44, hashmap.UnitLimit + 44},
		{hashmap.UnitLimit, 1},
	} {
		t.Run(fmt.Sprintf("rows=%d/groups=%d", tc.rows, tc.groups), func(t *testing.T) {
			mp := mpool.MustNewZero()
			batches := sumInput(t, mp, types.T_float64.ToType(), func(row int) any { return mixedFloat(row) }, tc.groups, tc.rows, "random", "nulls")
			b := batches[0]
			vectors := []*vector.Vector{b.vec}
			// AllocsPerRun runs the fill once more than it counts: one fresh
			// executor for each run, so that every counted fill is a first.
			const runs = 20
			execs := make([]AggFuncExec, runs+1)
			for i := range execs {
				exec, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, types.T_float64.ToType())
				require.NoError(t, err)
				require.NoError(t, exec.GroupGrow(tc.groups))
				// Values for the groups, added one row at a time: the fill
				// below is the first BatchFill over groups with sums.
				for row, group := range b.groups {
					if group != GroupNotMatched {
						require.NoError(t, exec.Fill(int(group-1), row, vectors))
					}
				}
				execs[i] = exec
			}
			before := mp.CurrNB()
			next := 0
			allocs := testing.AllocsPerRun(runs, func() {
				require.NoError(t, execs[next].BatchFill(0, b.groups, vectors))
				next++
			})
			require.Zero(t, allocs)
			require.Equal(t, before, mp.CurrNB())
			for _, exec := range execs {
				require.Zero(t, exec.(interface{ AdditionalMemorySize() int64 }).AdditionalMemorySize())
				exec.Free()
			}
			b.vec.Free(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
}
