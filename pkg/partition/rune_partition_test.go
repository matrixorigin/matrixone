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

package partition

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestRunePartitionForOrder: ORDER BY peers of a general_ci RuneX fold case,
// as for the VARCHAR it stands for; identity partitions (GROUP BY,
// PARTITION BY) and a bytewise RuneX keep 'a' and 'A' apart.
func TestRunePartitionForOrder(t *testing.T) {
	mp := mpool.MustNewZero()
	values := []string{"A", "a", "b", "B", "c"}
	for _, c := range []struct {
		charset     uint8
		orderGroups []int64
	}{
		{types.CharsetUTF8, []int64{0, 2, 4}},
		{types.CharsetLegacy, []int64{0, 1, 2, 3, 4}},
	} {
		typ, _ := types.NewRuneType(1, true, c.charset)
		appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
		require.NoError(t, err)
		vec := vector.NewVec(typ, mp)
		for _, v := range values {
			require.NoError(t, appendText(vec, v, mp))
		}
		sels := []int64{0, 1, 2, 3, 4}
		require.Equal(t, c.orderGroups, PartitionForOrder(sels, make([]bool, 5), nil, vec), "charset %d", c.charset)
		require.Equal(t, []int64{0, 1, 2, 3, 4}, Partition(sels, make([]bool, 5), nil, vec), "charset %d", c.charset)
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}
