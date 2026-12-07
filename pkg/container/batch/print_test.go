// Copyright 2021 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestMoBatchToString(t *testing.T) {
	require.Equal(t, "empty batch", MoBatchToString(nil, 10))
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	defer vec.Free(mp)
	for i := int64(1); i <= 3; i++ {
		require.NoError(t, vector.AppendFixed(vec, i, false, mp))
	}
	bat := &Batch{Vecs: []*vector.Vector{nil, vec}}
	require.Equal(t, "[col0] = nil\n[col1] = [3]: 1,2,3\n", MoBatchToString(bat, 10))
	require.Equal(t, "[col0] = nil\n[col1] = [3]: 1,2\n", MoBatchToString(bat, 2))
}
