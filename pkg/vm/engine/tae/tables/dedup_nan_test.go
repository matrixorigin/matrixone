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

package tables

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
)

// A NaN in the block, or as the key, equals no number.
func TestPersistedDedupNaN(t *testing.T) {
	nan := math.NaN()
	for _, c := range []struct {
		block []float64
		key   float64
		row   int // -1: no duplicate
	}{
		{[]float64{nan, nan, nan, 1, 9}, 5, -1},
		{[]float64{nan, nan, nan, 1, 9}, 9, 4},
		{[]float64{1, 2, 3}, nan, -1},
		{[]float64{1, 2, 3}, 2, 1},
	} {
		typ := types.T_float64.ToType()
		block := containers.MakeVector(typ, common.DefaultAllocator)
		defer containers.ReleaseVector(block)
		require.NoError(t, vector.AppendFixedList(block, c.block, nil, block.MPool()))
		keys := containers.MakeVector(typ, common.DefaultAllocator)
		defer containers.ReleaseVector(keys)
		keys.MustAppendValue(c.key, false)
		rowIDs := containers.MakeVector(types.T_Rowid.ToType(), common.DefaultAllocator)
		defer containers.ReleaseVector(rowIDs)
		rowIDs.MustAppendValue(nil, true)

		op := containers.MakeForeachVectorOp(typ.Oid, getDuplicatedRowIDNABlkFunctions, block, rowIDs, types.Blockid{})
		require.NoError(t, containers.ForeachVector(keys, op, nil))
		require.Equal(t, c.row < 0, rowIDs.IsNull(0), "%v in %v", c.key, c.block)
		if c.row >= 0 {
			rowID := vector.GetFixedAtNoTypeCheck[types.Rowid](rowIDs, 0)
			require.EqualValues(t, c.row, rowID.GetRowOffset())
		}
	}
}
