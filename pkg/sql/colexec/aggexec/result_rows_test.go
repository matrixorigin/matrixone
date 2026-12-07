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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestResultsCarryNullsOfTheirRowsOnly: an aggregate whose groups start NULL
// marks every row of a state chunk's capacity NULL, for the groups still to
// come, and hands its state out as the result. The result has a NULL for each
// group without a value and no other, whether the chunk is full or not.
func TestResultsCarryNullsOfTheirRowsOnly(t *testing.T) {
	ints := func(t *testing.T, mp *mpool.MPool, typ types.Type, n int) *vector.Vector {
		vals := make([]int64, n)
		for i := range vals {
			vals[i] = int64(i + 1)
		}
		return buildFixedVec(t, mp, typ, vals)
	}
	strs := func(t *testing.T, mp *mpool.MPool, typ types.Type, n int) *vector.Vector {
		vals := make([]string, n)
		for i := range vals {
			vals[i] = fmt.Sprint(i)
		}
		return buildVarlenVec(t, mp, typ, vals)
	}
	tests := []struct {
		name string
		id   int64
		// A group without a value is not NULL in the result, but the
		// operator's neutral value.
		neutral bool
		params  []types.Type
		build   func(*testing.T, *mpool.MPool, int) []*vector.Vector
	}{
		{name: "sum-int8", id: AggIdOfSum, params: []types.Type{types.T_int8.ToType()},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				vals := make([]int8, n)
				for i := range vals {
					vals[i] = int8(i)
				}
				return []*vector.Vector{buildFixedVec(t, mp, types.T_int8.ToType(), vals)}
			}},
		{name: "sum-int64", id: AggIdOfSum, params: []types.Type{types.T_int64.ToType()},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				return []*vector.Vector{ints(t, mp, types.T_int64.ToType(), n)}
			}},
		{name: "sum-float64", id: AggIdOfSum, params: []types.Type{types.T_float64.ToType()},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				vals := make([]float64, n)
				for i := range vals {
					vals[i] = float64(i) / 2
				}
				return []*vector.Vector{buildFixedVec(t, mp, types.T_float64.ToType(), vals)}
			}},
		{name: "sum-decimal64", id: AggIdOfSum, params: []types.Type{types.New(types.T_decimal64, 15, 2)},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				vals := make([]types.Decimal64, n)
				for i := range vals {
					vals[i] = types.Decimal64(i)
				}
				return []*vector.Vector{buildFixedVec(t, mp, types.New(types.T_decimal64, 15, 2), vals)}
			}},
		{name: "sum-decimal128", id: AggIdOfSum, params: []types.Type{types.New(types.T_decimal128, 20, 2)},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				vals := make([]types.Decimal128, n)
				for i := range vals {
					vals[i] = types.Decimal128{B0_63: uint64(i)}
				}
				return []*vector.Vector{buildFixedVec(t, mp, types.New(types.T_decimal128, 20, 2), vals)}
			}},
		{name: "min-int64", id: AggIdOfMin, params: []types.Type{types.T_int64.ToType()},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				return []*vector.Vector{ints(t, mp, types.T_int64.ToType(), n)}
			}},
		{name: "max-varchar", id: AggIdOfMax, params: []types.Type{types.T_varchar.ToType()},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				return []*vector.Vector{strs(t, mp, types.T_varchar.ToType(), n)}
			}},
		{name: "any-int64", id: AggIdOfAny, params: []types.Type{types.T_int64.ToType()},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				return []*vector.Vector{ints(t, mp, types.T_int64.ToType(), n)}
			}},
		{name: "bit-and-uint64", id: AggIdOfBitAnd, neutral: true, params: []types.Type{types.T_uint64.ToType()},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				vals := make([]uint64, n)
				for i := range vals {
					vals[i] = uint64(i)
				}
				return []*vector.Vector{buildFixedVec(t, mp, types.T_uint64.ToType(), vals)}
			}},
		{name: "bit-or-binary", id: AggIdOfBitOr, neutral: true, params: []types.Type{types.New(types.T_binary, 4, 0)},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				vals := make([]string, n)
				for i := range vals {
					vals[i] = string([]byte{byte(i), 0, 0, 1})
				}
				return []*vector.Vector{buildVarlenVec(t, mp, types.New(types.T_binary, 4, 0), vals)}
			}},
		{name: "max-by", id: AggIdOfMaxBy,
			params: []types.Type{types.T_varchar.ToType(), types.T_int64.ToType(), types.T_int64.ToType()},
			build: func(t *testing.T, mp *mpool.MPool, n int) []*vector.Vector {
				ones := make([]int64, n)
				for i := range ones {
					ones[i] = 1
				}
				return []*vector.Vector{
					strs(t, mp, types.T_varchar.ToType(), n),
					ints(t, mp, types.T_int64.ToType(), n),
					buildFixedVec(t, mp, types.T_int64.ToType(), ones),
				}
			}},
	}

	for _, tc := range tests {
		// One group, three groups with one NULL, every group NULL, and two
		// chunks: a full one and a short one with NULLs.
		for _, n := range []int{1, 3, AggBatchSize + 5} {
			for _, allNull := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/groups=%d/allNull=%v", tc.name, n, allNull), func(t *testing.T) {
					mp := mpool.MustNewZero()
					exec, err := MakeGroupAgg(mp, tc.id, false, nil, nil, tc.params...)
					require.NoError(t, err)
					SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
					require.NoError(t, exec.GroupGrow(n))

					// Row i goes to group i+1, but every third group and,
					// with allNull, every group gets no row.
					vectors := tc.build(t, mp, n)
					groups := make([]uint64, n)
					nullGroups := make([]bool, n)
					for i := range groups {
						if allNull || i%3 == 1 {
							nullGroups[i] = true
							continue
						}
						groups[i] = uint64(i + 1)
					}
					for start := 0; start < n; start += AggBatchSize {
						batch := groups[start:min(n, start+AggBatchSize)]
						require.NoError(t, exec.PreflightBatchFill(start, batch, vectors))
						require.NoError(t, exec.BatchFill(start, batch, vectors))
					}
					for _, vec := range vectors {
						vec.Free(mp)
					}

					results, err := exec.Flush()
					require.NoError(t, err)
					group := 0
					for _, result := range results {
						want := 0
						for i := range result.Length() {
							isNull := nullGroups[group] && !tc.neutral
							require.Equal(t, isNull, result.IsNull(uint64(i)), "group %d", group)
							if isNull {
								want++
							}
							group++
						}
						require.Equal(t, want, result.NullCount())
						require.Equal(t, want > 0, result.HasNull())
						require.Equal(t, want, result.GetNulls().Count())

						// A row added to the result keeps its value: no mark
						// of a row the chunk never grew into is waiting there.
						for i := range result.Length() {
							if result.IsNull(uint64(i)) {
								continue
							}
							row, err := result.Dup(mp)
							require.NoError(t, err)
							require.NoError(t, result.UnionOne(row, int64(i), result.MPool()))
							require.False(t, result.IsNull(uint64(result.Length()-1)))
							row.Free(mp)
							break
						}
						result.Free(result.MPool())
					}
					require.Equal(t, n, group)
					exec.Free()
					require.Zero(t, mp.CurrNB())
				})
			}
		}
	}
}
