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

package readutil

import (
	"bytes"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// TestRunePrimaryKeyEncoding: a RuneX primary key packs as the key of its
// text, as a VARCHAR of that text does, from a value, from a vector (const or
// not) and from a filter bound; so packed keys order as the texts.
func TestRunePrimaryKeyEncoding(t *testing.T) {
	mp := mpool.MustNewZero()
	packer := types.NewPacker()
	defer packer.Close()
	texts := []string{"", "a", "a ", "ab", "b", "é", "中", "中😀"}
	for x := int32(2); x <= types.MaxRuneLen; x++ {
		typ, _ := types.NewRuneType(x, true, types.CharsetUTF8)
		appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
		require.NoError(t, err)
		vec := vector.NewVec(typ, mp)
		for _, s := range texts {
			require.NoError(t, appendText(vec, s, mp))
		}
		keys := EncodePrimaryKeyVector(vec, packer)
		require.Len(t, keys, len(texts))
		for i, s := range texts {
			want := bytes.Clone(EncodePrimaryKey([]byte(s), packer))
			require.Equal(t, want, keys[i], "%q", s)
			require.Equal(t, want, bytes.Clone(EncodePrimaryKey(vector.GetAny(vec, i, false), packer)), "%q", s)
			if i > 0 {
				require.Negative(t, bytes.Compare(keys[i-1], keys[i]), "%q < %q", texts[i-1], s)
			}
			// a filter bound, given as the raw value
			op, packed, _, ok := encodeMemSortKeySpecs(BasePKFilter{
				Valid: true, Op: function.EQUAL, Oid: typ.Oid, LB: vec.GetRawBytesAt(i),
			}, packer)
			require.True(t, ok)
			require.Equal(t, function.EQUAL, op)
			require.Equal(t, [][]byte{want}, packed, "%q", s)
		}
		// a constant vector packs once per row
		con := vector.NewVec(typ, mp)
		require.NoError(t, vector.GetConstSetFunction(typ, mp)(con, vec, 3, 3))
		require.True(t, con.IsConst())
		require.Equal(t, [][]byte{keys[3], keys[3], keys[3]}, EncodePrimaryKeyVector(con, packer))
		con.Free(mp)
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}
