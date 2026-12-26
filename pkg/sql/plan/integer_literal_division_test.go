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

package plan

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestIntegerLiteralDivisionRoundingConsumers(t *testing.T) {
	for _, tc := range []struct {
		scale int64
		sql   string
		want  string
	}{
		{4, "select if(1/32768, 10, 20)", "10"},
		{4, "select sign(sin(1/32768))", "1"},
		{4, "select sign(sin(-1/32768))", "-1"},
		{4, "select sign(sin(2/32768))", "1"},
		{4, "select sign(sin(0/32768))", "0"},
		{4, "select sign(atan2(1/32768,1))", "1"},
		{4, "select sign(tan(1/32768))", "1"},
		{4, "select sign(sin(cast(1/32768 as decimal(10,4))))", "0"},
		{4, "select sign(sin(cast(1/32768 as double)))", "1"},
		{4, "select sign(sin(cast(concat('',1/32768) as double)))", "0"},
		{4, "select sign(sqrt(1/32768))", "1"},
		{4, "select sign(sqrt(2/32768))", "1"},
		{4, "select floor(sqrt(32767/32768))", "0"},
		{4, "select floor(sqrt(32766/32768))", "0"},
		{4, "select if(cast(1/32768 as double),10,20)", "10"},
		{4, "select if(cast(2/32768 as double),10,20)", "10"},
		{4, "select if(cast(-1/32768 as double),10,20)", "10"},
		{4, "select if(cast(0/32768 as double),10,20)", "20"},
		{4, "select if(cast(1/32768 as decimal(10,4)),10,20)", "20"},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.sql, tc.scale), func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			ctx.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				if name == "div_precision_increment" && system && !global {
					return tc.scale, nil
				}
				return (&MockCompilerContext{}).ResolveVariable(name, system, global)
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			builder := &QueryBuilder{compCtx: ctx}
			binder := NewDefaultBinder(t.Context(), builder, NewBindContext(builder, nil), planpb.Type{}, nil)
			bound, err := binder.BindExpr(expr, 0, false)
			require.NoError(t, err)
			folded, err := ConstantFold(batch.EmptyForConstFoldBatch, bound, ctx.GetProcess(), false, true)
			require.NoError(t, err)
			require.Equal(t, tc.want, formatFoldedNumeric(t, folded))
		})
	}
}

func formatFoldedNumeric(t *testing.T, e *planpb.Expr) string {
	t.Helper()
	lit := e.GetLit()
	require.NotNil(t, lit, "expression was not folded: %v", e)
	switch v := lit.Value.(type) {
	case *planpb.Literal_Decimal128Val:
		return types.Decimal128{B0_63: uint64(v.Decimal128Val.A), B64_127: uint64(v.Decimal128Val.B)}.Format(e.Typ.Scale)
	case *planpb.Literal_Decimal64Val:
		return types.Decimal64(v.Decimal64Val.A).Format(e.Typ.Scale)
	case *planpb.Literal_Dval:
		return fmt.Sprint(v.Dval)
	case *planpb.Literal_I64Val:
		return fmt.Sprint(v.I64Val)
	default:
		t.Fatalf("unexpected literal %T", lit.Value)
		return ""
	}
}
