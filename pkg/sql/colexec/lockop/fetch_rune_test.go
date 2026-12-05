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

package lockop

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/stretchr/testify/require"
)

// TestFetchRuneRows: a RuneX key locks exactly what the CHAR / VARCHAR key
// it stands for locks: the same row keys, range bounds and table range.
func TestFetchRuneRows(t *testing.T) {
	mp := mpool.MustNewZero()
	texts := []string{"b", "", "中é", "a", " z"}
	for x := int32(2); x <= types.MaxRuneLen; x++ {
		typ, _ := types.NewRuneType(x, true, types.CharsetUTF8)
		require.True(t, colexec.SupportsTotalLockTableRange(typ))
		appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
		require.NoError(t, err)
		runes := vector.NewVec(typ, mp)
		strs := vector.NewVec(typ.RuneStringType(), mp)
		for _, s := range texts {
			require.NoError(t, appendText(runes, s, mp))
			require.NoError(t, vector.AppendBytes(strs, []byte(s), false, mp))
		}
		require.NoError(t, vector.AppendAny(runes, nil, true, mp))
		require.NoError(t, vector.AppendBytes(strs, nil, true, mp))

		fetchRune, fetchStr := GetFetchRowsFunc(typ), GetFetchRowsFunc(typ.RuneStringType())
		packer := types.NewPacker()
		odd := func(row int, _ []int32) bool { return row%2 == 1 }
		for _, c := range []struct {
			max       int
			lockTable bool
			filter    RowsFilter
		}{
			{max: 100}, {max: 2}, {max: 100, filter: odd}, {max: 1, filter: odd}, {lockTable: true},
		} {
			okR, rowsR, gR := fetchRune(runes, packer, typ, c.max, c.lockTable, c.filter, nil)
			okS, rowsS, gS := fetchStr(strs, packer, typ.RuneStringType(), c.max, c.lockTable, c.filter, nil)
			require.Equal(t, okS, okR)
			require.Equal(t, gS, gR)
			require.Equal(t, rowsS, rowsR, "%+v", c)
		}
		// one row, and only NULLs or filtered rows: nothing to lock
		one := vector.NewVec(typ, mp)
		require.NoError(t, appendText(one, "中é", mp))
		ok, rows, _ := fetchRune(one, packer, typ, 100, false, nil, nil)
		require.True(t, ok)
		oneStr, err := vector.NewConstBytes(typ.RuneStringType(), []byte("中é"), 1, mp)
		require.NoError(t, err)
		_, want, _ := fetchStr(oneStr, packer, typ.RuneStringType(), 100, false, nil, nil)
		require.Equal(t, want, rows)
		oneStr.Free(mp)
		none := func(int, []int32) bool { return false }
		ok, _, _ = fetchRune(runes, packer, typ, 1, false, none, nil)
		require.False(t, ok)
		ok, _, _ = fetchRune(runes, packer, typ, 100, false, none, nil)
		require.False(t, ok)

		packer.Close()
		one.Free(mp)
		runes.Free(mp)
		strs.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}
