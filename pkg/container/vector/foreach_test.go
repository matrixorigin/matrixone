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

package vector

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func foreachTestVectors(t *testing.T, mp *mpool.MPool) (ints, strs *Vector) {
	ints, strs = NewVec(types.T_int64.ToType(), mp), NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < 10; i++ {
		require.NoError(t, AppendFixed(ints, int64(i), i == 6, mp))
		require.NoError(t, AppendBytes(strs, make([]byte, 5*i), i == 6, mp))
	}
	return
}

func TestForeachSelections(t *testing.T) {
	mp := mpool.MustNewZero()
	ints, strs := foreachTestVectors(t, mp)
	sel, err := nulls.NewWithSize(1, mp)
	require.NoError(t, err)
	sel.Add(2, 6, 12)
	none, err := nulls.NewWithSize(1, mp)
	require.NoError(t, err)

	all := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	for _, tc := range []struct {
		sels *nulls.Nulls
		bias int
		want []int
	}{
		{nil, 0, all}, {none, 0, all}, {sel, 0, []int{2, 6}},
		// a window's rows and selection are its own
		{nil, 1, all[:9]}, {sel, 1, []int{2, 6}},
	} {
		i, err := ints.Window(tc.bias, 10)
		require.NoError(t, err)
		s, err := strs.Window(tc.bias, 10)
		require.NoError(t, err)
		var rows []int
		require.NoError(t, ForeachFixed(i, tc.sels, func(v int64, isNull bool, row int) error {
			rows = append(rows, row)
			require.Equal(t, row+tc.bias == 6, isNull)
			if !isNull {
				require.Equal(t, int64(row+tc.bias), v)
			}
			return nil
		}))
		require.Equal(t, tc.want, rows)
		rows = nil
		require.NoError(t, ForeachBytes(s, tc.sels, func(v []byte, isNull bool, row int) error {
			rows = append(rows, row)
			require.Equal(t, row+tc.bias == 6, isNull)
			if isNull {
				require.Nil(t, v)
			} else {
				require.Len(t, v, 5*(row+tc.bias))
			}
			return nil
		}))
		require.Equal(t, tc.want, rows)
	}

	// an error stops it
	stop := errors.New("stop")
	for _, sels := range []*nulls.Nulls{nil, sel} {
		calls := 0
		require.ErrorIs(t, ForeachFixed(ints, sels, func(int64, bool, int) error { calls++; return stop }), stop)
		require.ErrorIs(t, ForeachBytes(strs, sels, func([]byte, bool, int) error { calls++; return stop }), stop)
		require.Equal(t, 2, calls)
	}
	sel.Free()
	none.Free()
	ints.Free(mp)
	strs.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestForeachConst(t *testing.T) {
	mp := mpool.MustNewZero()
	sel, err := nulls.NewWithSize(1, mp)
	require.NoError(t, err)
	sel.Add(2)
	ci, err := NewConstFixed(types.T_int64.ToType(), int64(7), 4, mp)
	require.NoError(t, err)
	cs, err := NewConstBytes(types.T_varchar.ToType(), []byte("seven"), 4, mp)
	require.NoError(t, err)
	ni, ns := NewConstNull(types.T_int64.ToType(), 4, mp), NewConstNull(types.T_varchar.ToType(), 4, mp)
	for _, null := range []bool{false, true} {
		i, s := ci, cs
		if null {
			i, s = ni, ns
		}
		for _, sels := range []*nulls.Nulls{nil, sel} {
			var rows []int
			require.NoError(t, ForeachFixed(i, sels, func(v int64, isNull bool, row int) error {
				rows = append(rows, row)
				require.Equal(t, null, isNull)
				require.True(t, null || v == 7)
				return nil
			}))
			require.NoError(t, ForeachBytes(s, sels, func(v []byte, isNull bool, row int) error {
				rows = append(rows, row)
				require.Equal(t, null, isNull)
				require.True(t, null && v == nil || string(v) == "seven")
				return nil
			}))
			if sels == nil {
				require.Equal(t, []int{0, 1, 2, 3, 0, 1, 2, 3}, rows)
			} else {
				require.Equal(t, []int{2, 2}, rows)
			}
		}
		for _, vec := range []*Vector{i, s} {
			var rows []int
			require.NoError(t, ForeachRaw(vec, 1, 2, func(v []byte, isNull bool, row int) error {
				rows = append(rows, row)
				require.Equal(t, null, isNull)
				if null {
					require.Nil(t, v)
				} else {
					require.Equal(t, vec.GetRawBytesAt(row), v)
				}
				return nil
			}))
			require.Equal(t, []int{1, 2}, rows)
		}
	}
	for _, vec := range []*Vector{ci, cs, ni, ns} {
		vec.Free(mp)
	}
	sel.Free()
	require.Zero(t, mp.CurrNB())
}

func TestForeachRaw(t *testing.T) {
	mp := mpool.MustNewZero()
	ints, strs := foreachTestVectors(t, mp)
	stop := errors.New("stop")
	for _, vec := range []*Vector{ints, strs} {
		for _, w := range [][2]int{{0, 10}, {3, 5}, {6, 1}, {5, 0}} {
			next := w[0]
			require.NoError(t, ForeachRaw(vec, w[0], w[1], func(v []byte, isNull bool, row int) error {
				require.Equal(t, next, row)
				next++
				require.Equal(t, row == 6, isNull)
				if !isNull {
					require.Equal(t, vec.GetRawBytesAt(row), v)
				} else if vec == strs {
					require.Nil(t, v)
				}
				return nil
			}))
			require.Equal(t, w[0]+w[1], next)
		}
		calls := 0
		require.ErrorIs(t, ForeachRaw(vec, 0, 10, func([]byte, bool, int) error { calls++; return stop }), stop)
		require.Equal(t, 1, calls)
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}
