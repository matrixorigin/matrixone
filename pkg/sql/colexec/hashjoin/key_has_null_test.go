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

package hashjoin

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// A NULL past the logical length (a LIMIT shortened the vector) is not a NULL
// key of the batch.
func TestKeyHasNullStaysInsideTheLength(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(vec, []int32{1, 2, 0}, []bool{false, false, true}, mp))
	require.True(t, keyHasNull(vec))
	vec.SetLength(2)
	require.False(t, keyHasNull(vec))
	vec.Free(mp)
	require.False(t, keyHasNull(nil))
	null := vector.NewConstNull(types.T_int32.ToType(), 3, mp)
	require.True(t, keyHasNull(null))
	null.Free(mp)
	require.Zero(t, mp.CurrNB())
}
