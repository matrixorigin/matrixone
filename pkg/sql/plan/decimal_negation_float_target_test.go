// Copyright 2022 MatrixOrigin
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

package plan

import (
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestDecimalLiteralNegationToFloatTarget(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	t.Run("double target negative zero becomes positive zero", func(t *testing.T) {
		expr := bindDecimalLiteralForFloatTest(t, "select -0.0", types.T_float64)
		folded, err := ConstantFold(batch.EmptyForConstFoldBatch, expr, proc, false, true)
		require.NoError(t, err)
		require.NotNil(t, folded.GetLit())
		require.Equal(t, int32(types.T_float64), folded.Typ.Id)
		require.False(t, math.Signbit(folded.GetLit().GetDval()))
		require.Equal(t, float64(0), folded.GetLit().GetDval())
	})

	t.Run("float target negative zero becomes positive zero", func(t *testing.T) {
		expr := bindDecimalLiteralForFloatTest(t, "select -0.0", types.T_float32)
		folded, err := ConstantFold(batch.EmptyForConstFoldBatch, expr, proc, false, true)
		require.NoError(t, err)
		require.NotNil(t, folded.GetLit())
		require.Equal(t, int32(types.T_float32), folded.Typ.Id)
		require.False(t, math.Signbit(float64(folded.GetLit().GetFval())))
		require.Equal(t, float32(0), folded.GetLit().GetFval())
	})

	t.Run("double target keeps sign of nonzero decimal literal", func(t *testing.T) {
		expr := bindDecimalLiteralForFloatTest(t, "select -1.5", types.T_float64)
		folded, err := ConstantFold(batch.EmptyForConstFoldBatch, expr, proc, false, true)
		require.NoError(t, err)
		require.NotNil(t, folded.GetLit())
		require.True(t, math.Signbit(folded.GetLit().GetDval()))
		require.Equal(t, -1.5, folded.GetLit().GetDval())
	})

	t.Run("double target keeps sign of nonzero parameterized decimal literal", func(t *testing.T) {
		expr := bindDecimalLiteralForFloatTest(t, "select -0.5", types.T_float64)
		folded, err := ConstantFold(batch.EmptyForConstFoldBatch, expr, proc, false, true)
		require.NoError(t, err)
		require.NotNil(t, folded.GetLit())
		require.True(t, math.Signbit(folded.GetLit().GetDval()))
		require.Equal(t, -0.5, folded.GetLit().GetDval())
	})

	t.Run("double target preserves IEEE exponent negative zero", func(t *testing.T) {
		expr := bindDecimalLiteralForFloatTest(t, "select -0e0", types.T_float64)
		folded, err := ConstantFold(batch.EmptyForConstFoldBatch, expr, proc, false, true)
		require.NoError(t, err)
		require.NotNil(t, folded.GetLit())
		require.Equal(t, int32(types.T_float64), folded.Typ.Id)
		require.True(t, math.Signbit(folded.GetLit().GetDval()))
		require.Equal(t, float64(0), folded.GetLit().GetDval())
	})
}

func bindDecimalLiteralForFloatTest(t *testing.T, sql string, target types.T) *Expr {
	t.Helper()
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	typ := target.ToType()
	expr, err := NewDefaultBinder(context.Background(), nil, nil, makePlan2Type(&typ), nil).BindExpr(ast, 0, false)
	require.NoError(t, err)
	return expr
}
