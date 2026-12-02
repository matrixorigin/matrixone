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

package batch

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func TestDedupSorted(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, tc := range []struct {
		name string
		in   [][]string
		want [][]string
	}{
		{"none", nil, nil},
		{"unique", [][]string{{"a", "b"}, {"c"}}, [][]string{{"a", "b"}, {"c"}}},
		{"within", [][]string{{"a", "a", "b", "b", "b", "c"}}, [][]string{{"a", "b", "c"}}},
		{"across", [][]string{{"a", "b", "b"}, {"b", "b", "c"}, {"c", "c"}, {"d"}}, [][]string{{"a", "b"}, {"c"}, {}, {"d"}}},
		{"empty key after an empty batch", [][]string{{}, {"", "", "a"}}, [][]string{{}, {"", "a"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var bats []*Batch
			n := int64(0)
			for _, keys := range tc.in {
				bat := NewWithTypes([]types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}, mp)
				for _, key := range keys {
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], n, false, mp))
					require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(key), false, mp))
					n++
				}
				bat.SetRowCount(len(keys))
				bats = append(bats, bat)
			}
			require.NoError(t, DedupSorted(1, bats, mp))
			for i, bat := range bats {
				got := []string{}
				for row := 0; row < bat.RowCount(); row++ {
					got = append(got, bat.Vecs[1].GetStringAt(row))
				}
				require.Equal(t, tc.want[i], got)
				require.Equal(t, len(got), bat.Vecs[0].Length())
				bat.Clean(mp)
			}
			require.Zero(t, mp.CurrNB())
		})
	}
}
