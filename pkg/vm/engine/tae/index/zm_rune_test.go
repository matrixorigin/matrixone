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

package index

import (
	"bytes"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestRuneZoneMap: a RuneX zone map holds the min and max text of a batch,
// and AnyIn / ContainsKey / range tests answer by the text order.
func TestRuneZoneMap(t *testing.T) {
	mp := mpool.MustNewZero()
	typ, _ := types.NewRuneType(2, true, types.CharsetUTF8)
	appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
	require.NoError(t, err)
	vecOf := func(ss ...string) *vector.Vector {
		v := vector.NewVec(typ, mp)
		for _, s := range ss {
			require.NoError(t, appendText(v, s, mp))
		}
		return v
	}
	raw := func(s string) []byte {
		v, err := types.ParseValue(typ, s, time.UTC)
		require.NoError(t, err)
		return types.EncodeValue(v, typ.Oid)
	}
	data := vecOf("b", "é", "ab", "中")
	zm := NewZM(typ.Oid, typ.Scale)
	require.NoError(t, BatchUpdateZM(zm, data))
	require.Equal(t, raw("ab"), zm.GetMinBuf())
	require.Equal(t, raw("中"), zm.GetMaxBuf())

	for _, probe := range []string{"", "a", "ab", "b", "c", "中", "中a", "😀"} {
		in := bytes.Compare([]byte(probe), []byte("ab")) >= 0 && bytes.Compare([]byte(probe), []byte("中")) <= 0
		require.Equal(t, in, zm.ContainsKey(raw(probe)), "%q", probe)
		keys := vecOf(probe)
		require.Equal(t, in, zm.AnyIn(keys), "AnyIn %q", probe)
		keys.Free(mp)
	}
	// sorted keys, one inside
	keys := vecOf("a", "c", "😀")
	require.True(t, zm.AnyIn(keys))
	keys.Free(mp)
	keys = vecOf("", "a", "😀")
	require.False(t, zm.AnyIn(keys))
	keys.Free(mp)
	require.True(t, zm.AnyLTByValue(raw("b")))
	require.False(t, zm.AnyLTByValue(raw("ab")))
	require.True(t, zm.AnyGTByValue(raw("é")))
	require.False(t, zm.AnyGTByValue(raw("中")))
	data.Free(mp)
	require.Zero(t, mp.CurrNB())
}
