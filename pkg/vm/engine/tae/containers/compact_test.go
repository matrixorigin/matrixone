// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package containers

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// Compact removes the deleted rows from every vector and keeps NULLs aligned.
func TestBatchCompactByDeletes(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_int32.ToType(), mp)
	for i := 0; i < 10; i++ {
		vec.MustAppendValue(int32(i), i == 4 || i == 5)
	}
	bat := batch.NewBatchWithDeletes(0)
	bat.AddVector(vec)
	bat.Delete(1, mp)
	bat.Delete(5, mp)
	bat.Delete(9, mp)

	bat.Compact()
	require.False(t, bat.HasDelete())
	require.Equal(t, 7, vec.Length())
	want := []int32{0, 2, 3, 4, 6, 7, 8}
	for i, w := range want {
		if w == 4 {
			require.True(t, vec.IsNull(uint64(i)))
			continue
		}
		require.False(t, vec.IsNull(uint64(i)), "row %d", i)
		require.Equal(t, w, vec.GetValue(i))
	}

	// No deletes leaves the vectors unchanged.
	bat.Compact()
	require.Equal(t, 7, vec.Length())

	bat.Close()
	require.Zero(t, mp.CurrNB())
}
