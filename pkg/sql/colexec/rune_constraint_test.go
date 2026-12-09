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

package colexec

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// TestRuneImplicitNotNullDefault: a NULL in a RuneX column takes the
// implicit default of the CHAR / VARCHAR it stands for, ”.
func TestRuneImplicitNotNullDefault(t *testing.T) {
	mp := mpool.MustNewZero()
	rt, ok := types.NewRuneType(3, true, types.CharsetUTF8)
	require.True(t, ok)
	x, err := types.ParseValue(rt, "xyz", nil)
	require.NoError(t, err)
	vec := vector.NewVec(rt, mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendAny(vec, x, false, mp))
	filled, err := setImplicitNotNullDefault(vec, 0, mp)
	require.NoError(t, err)
	require.True(t, filled)
	require.Equal(t, "", types.ValueText(rt, vector.GetAny(vec, 0, false)))
}

// TestRuneFoldedScalarBytes: a folded RuneX constant is its stored bytes.
func TestRuneFoldedScalarBytes(t *testing.T) {
	data := make([]byte, types.T_rune2.TypeLen())
	expr := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_rune2), Width: 2},
		Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: data}},
	}
	got, ok := foldedScalarBytes(expr)
	require.True(t, ok)
	require.Equal(t, data, got)
	expr.GetFold().Data = data[:1]
	_, ok = foldedScalarBytes(expr)
	require.False(t, ok)
}
