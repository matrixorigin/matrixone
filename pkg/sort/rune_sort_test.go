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

package sort

import (
	"bytes"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestRuneSortOrders: a RuneX of general_ci sorts in that collation for SQL
// ORDER BY and by its bytes for storage; a bytewise RuneX sorts by its bytes
// for both.
func TestRuneSortOrders(t *testing.T) {
	mp := mpool.MustNewZero()
	values := []string{"b", "A", "a", "B", "", "\t", "é", "É", "中"}
	for _, charset := range []uint8{types.CharsetUTF8, types.CharsetLegacy} {
		for _, desc := range []bool{false, true} {
			typ, _ := types.NewRuneType(1, true, charset)
			appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
			require.NoError(t, err)
			vec := vector.NewVec(typ, mp)
			for _, v := range values {
				require.NoError(t, appendText(vec, v, mp))
			}
			sorted := func(sqlOrder bool) []int64 {
				os := make([]int64, len(values))
				for i := range os {
					os[i] = int64(i)
				}
				if sqlOrder {
					SortForSQLOrder(desc, false, false, os, vec)
				} else {
					Sort(desc, false, false, os, vec)
				}
				return os
			}
			check := func(os []int64, compare func(x, y []byte) int, what string) {
				for k := 1; k < len(os); k++ {
					c := compare([]byte(values[os[k-1]]), []byte(values[os[k]]))
					if desc {
						c = -c
					}
					require.LessOrEqual(t, c, 0, "%s charset=%d desc=%v: %q before %q", what, charset, desc, values[os[k-1]], values[os[k]])
				}
			}
			check(sorted(true), types.StringOrderCompare(typ.RuneStringType()), "sql")
			check(sorted(false), bytes.Compare, "storage")
			vec.Free(mp)
		}
	}
	// the two orders differ on these values, so both checks bite
	ci := types.New(types.T_varchar, 1, 0)
	ci.Charset = types.CharsetUTF8
	require.Zero(t, types.StringOrderCompare(ci)([]byte("a"), []byte("A")))
	require.NotZero(t, bytes.Compare([]byte("a"), []byte("A")))
	require.Zero(t, mp.CurrNB())
}
