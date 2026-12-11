// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package preinsertunique

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// Issue #34329: INSERT ... SELECT ... ORDER BY ... ON DUPLICATE KEY UPDATE
// lifts a folded column default into the final projection. The literal
// executor returns VARCHAR(65535) (or a float without the column scale) while
// the plan keeps the column type, and the source check rejected the batch.
func TestODKUSourceAcceptsFoldedConstantDefaults(t *testing.T) {
	proc := testutil.NewProcess(t)
	ref := func(pos int32, typ plan.Type) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	int64Type := plan.Type{Id: int32(types.T_int64)}
	charType := plan.Type{Id: int32(types.T_char), Width: 12}
	varcharType := plan.Type{Id: int32(types.T_varchar), Width: 12}
	floatType := plan.Type{Id: int32(types.T_float32)}
	decimalType := plan.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}

	build := func(t *testing.T, vecs ...*vector.Vector) *batch.Batch {
		b := batch.NewWithSize(len(vecs))
		for i, v := range vecs {
			b.Vecs[i] = v
		}
		b.SetRowCount(3)
		t.Cleanup(func() { b.Clean(proc.Mp()) })
		return b
	}
	ints := func(t *testing.T) *vector.Vector {
		v := vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixedList(v, []int64{1, 2, 3}, nil, proc.Mp()))
		return v
	}
	constString := func(t *testing.T, s string) *vector.Vector {
		v, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(s), 3, proc.Mp())
		require.NoError(t, err)
		return v
	}
	constFloat := func(t *testing.T) *vector.Vector {
		v, err := vector.NewConstFixed(types.New(types.T_float32, 0, -1), float32(1.5), 3, proc.Mp())
		require.NoError(t, err)
		return v
	}
	operator := func(source plan.Type, key plan.Type) *PreInsertUnique {
		return &PreInsertUnique{PreInsertCtx: &plan.PreInsertUkCtx{OdkuActions: &plan.OdkuActionCtx{
			SourceColumns: []*plan.Expr{ref(0, int64Type), ref(1, source), ref(2, floatType)},
			Constraints:   []*plan.OdkuConstraint{{InputKey: ref(3, key), PriorTarget: ref(0, int64Type)}},
			SourceOrdinal: ref(4, int64Type),
		}}}
	}

	t.Run("char default", func(t *testing.T) {
		b := build(t, ints(t), constString(t, "destination"), constFloat(t), ints(t), ints(t))
		require.NoError(t, operator(charType, int64Type).validateODKUSource(proc, b))
		// Retained images and bulk output compare against the plan type.
		require.True(t, odkuKeyTypeEqual(*b.Vecs[1].GetType(), types.New(types.T_char, 12, 0)), b.Vecs[1].GetType().String())
		require.True(t, odkuKeyTypeEqual(*b.Vecs[2].GetType(), types.New(types.T_float32, 0, 0)))
		require.Equal(t, "destination", b.Vecs[1].GetStringAt(0))
	})
	t.Run("varchar default", func(t *testing.T) {
		b := build(t, ints(t), constString(t, "destination"), constFloat(t), ints(t), ints(t))
		require.NoError(t, operator(varcharType, int64Type).validateODKUSource(proc, b))
	})
	t.Run("non-constant source stays exact", func(t *testing.T) {
		v := vector.NewVec(types.T_varchar.ToType())
		for _, s := range []string{"a", "b", "c"} {
			require.NoError(t, vector.AppendBytes(v, []byte(s), false, proc.Mp()))
		}
		b := build(t, ints(t), v, constFloat(t), ints(t), ints(t))
		err := operator(charType, int64Type).validateODKUSource(proc, b)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "%v", err)
	})
	t.Run("constant key stays exact", func(t *testing.T) {
		b := build(t, ints(t), constString(t, "destination"), constFloat(t), constString(t, "k"), ints(t))
		err := operator(charType, varcharType).validateODKUSource(proc, b)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "%v", err)
	})
	t.Run("decimal scale stays exact", func(t *testing.T) {
		v, err := vector.NewConstFixed(types.New(types.T_decimal64, 10, 4), types.Decimal64(15000), 3, proc.Mp())
		require.NoError(t, err)
		b := build(t, ints(t), v, constFloat(t), ints(t), ints(t))
		err = operator(decimalType, int64Type).validateODKUSource(proc, b)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "%v", err)
	})
}
