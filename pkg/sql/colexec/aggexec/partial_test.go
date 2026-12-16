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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestPartialColumnsLoadReplacesState sends a chunk with a group that got no
// row through partial columns, for a typed state (SUM), an Object state
// (BITMAP_CONSTRUCT_AGG) and a SavedArgs state (MEDIAN), into a target that
// already holds two chunks of other groups: the target ends with exactly the
// sent groups.
func TestPartialColumnsLoadReplacesState(t *testing.T) {
	for _, tc := range []struct {
		name  string
		id    int64
		typ   types.Type
		value func(int64) any
		check func(t *testing.T, result *vector.Vector)
	}{
		{
			name:  "typed",
			id:    AggIdOfSum,
			typ:   types.T_float64.ToType(),
			value: func(v int64) any { return float64(v) },
			check: func(t *testing.T, result *vector.Vector) {
				require.Equal(t, 3.0, vector.GetFixedAtNoTypeCheck[float64](result, 0))
				require.Equal(t, 5.0, vector.GetFixedAtNoTypeCheck[float64](result, 2))
			},
		},
		{
			name:  "object",
			id:    AggIdOfBitmapConstruct,
			typ:   types.T_uint64.ToType(),
			value: func(v int64) any { return uint64(v) },
			check: func(t *testing.T, result *vector.Vector) {
				checkBitmap(t, result, 0, []uint32{1, 2})
				checkBitmap(t, result, 2, []uint32{5})
			},
		},
		{
			name:  "saved-args",
			id:    AggIdOfMedian,
			typ:   types.T_int64.ToType(),
			value: func(v int64) any { return v },
			check: func(t *testing.T, result *vector.Vector) {
				require.Equal(t, 1.5, vector.GetFixedAtNoTypeCheck[float64](result, 0))
				require.Equal(t, 5.0, vector.GetFixedAtNoTypeCheck[float64](result, 2))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
			newExec := func() AggFuncExec {
				exec, err := MakeAgg(mp, tc.id, false, tc.typ)
				require.NoError(t, err)
				t.Cleanup(exec.Free)
				SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
				return exec
			}
			fill := func(exec AggFuncExec, groups []uint64, values ...int64) {
				vec := vector.NewVec(tc.typ, mp)
				defer vec.Free(mp)
				for _, value := range values {
					require.NoError(t, vector.AppendAny(vec, tc.value(value), false, mp))
				}
				in := []*vector.Vector{vec}
				require.NoError(t, exec.(BatchCapacityPreflight).PreflightBatchFill(0, groups, in))
				require.NoError(t, exec.BatchFill(0, groups, in))
			}

			// Group 2 gets no row: a NULL state, a nil object, no arguments.
			source := newExec()
			require.NoError(t, source.GroupGrow(3))
			fill(source, []uint64{1, 1, 3}, 1, 2, 5)

			target := newExec()
			require.NoError(t, target.GroupGrow(AggBatchSize+2))
			fill(target, []uint64{1, AggBatchSize + 2}, 7, 9)

			cols := partialColumns(t, source, 0, mp)
			defer freeVecs(cols, mp)
			require.Len(t, cols, len(source.PartialTypes()))
			for i, col := range cols {
				require.Equal(t, source.PartialTypes()[i], *col.GetType())
				require.Equal(t, 3, col.Length())
			}
			if tc.id == AggIdOfBitmapConstruct {
				// A group without an object sends a NULL object.
				require.True(t, cols[len(cols)-1].IsNull(1))
			}

			require.NoError(t, target.LoadPartial(cols, mp))
			results, err := target.Flush()
			require.NoError(t, err)
			defer func() {
				for _, result := range results {
					result.Free(result.MPool())
				}
			}()
			require.Len(t, results, 1)
			require.Equal(t, 3, results[0].Length())
			require.True(t, results[0].IsNull(1))
			tc.check(t, results[0])
		})
	}
}

func TestPartialFillRequiresExactSize(t *testing.T) {
	dst := make([]byte, 3)
	require.NoError(t, fill(dst, func(w *sliceWriter) error {
		_, err := w.Write([]byte("abc"))
		return err
	}))
	require.Equal(t, []byte("abc"), dst)
	require.ErrorContains(t, fill(dst, func(w *sliceWriter) error {
		_, err := w.Write([]byte("abcd"))
		return err
	}), "exceeds")
	require.ErrorContains(t, fill(dst, func(w *sliceWriter) error {
		_, err := w.Write([]byte("ab"))
		return err
	}), "shorter")
}
