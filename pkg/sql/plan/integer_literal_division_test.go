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

func TestIntegerLiteralDivisionRoundsAtOutputScale(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		scale int32
		want  string
	}{
		{"select 50/101", 4, "0.4950"},
		{"select 1/32", 4, "0.0313"},
		{"select +2/3", 4, "0.6667"},
		{"select -2/3", 4, "-0.6667"},
		{"select 2/(-3)", 4, "-0.6667"},
		{"select -2/-3", 4, "0.6667"},
		{"select -(-(+1))/(-2)", 0, "0"},
		{"select -9223372036854775808/1", 4, "-9223372036854775808.0000"},
		{"select -18446744073709551615/+1", 4, "-18446744073709551615.0000"},
		{"select 2/-3", 30, "-0.666666666666666666666666666667"},
		{"select 50/101", 0, "0"},
		{"select 1/2", 0, "0"},
		{"select -5/3", 0, "-1"},
		{"select 2/3", 8, "0.66666667"},
		{"select 2/3", 9, "0.666666666"},
		{"select 2/3", 10, "0.6666666667"},
		{"select -2/3", 18, "-0.666666666666666666"},
		{"select 2/3", 27, "0.666666666666666666666666666"},
		{"select 50/101", 8, "0.49504950"},
		{"select 1/100000", 19, "0.0000100000000000000"},
		{"select 2/3", 30, "0.666666666666666666666666666667"},
		{"select 18446744073709551615/18446744073709551615", 30, "1.000000000000000000000000000000"},
		{"select 18446744073709551615/1", 18, "18446744073709551615.000000000000000000"},
		{"select 9223372036854775808/18446744073709551615", 18, "0.500000000000000000"},
	} {
		t.Run(tc.sql+"/"+tc.want, func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			ctx.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				if name == "div_precision_increment" && system && !global {
					return int64(tc.scale), nil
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
			require.Equal(t, int32(types.T_decimal128), bound.Typ.Id)
			require.Equal(t, tc.scale, bound.Typ.Scale)
			require.Equal(t, min(int32(38), 20+tc.scale), bound.Typ.Width)
			require.True(t, builder.hasUntrackedSessionDependency)

			folded, err := ConstantFold(batch.EmptyForConstFoldBatch, bound, ctx.GetProcess(), false, true)
			require.NoError(t, err)
			dec := folded.GetLit().GetDecimal128Val()
			require.NotNil(t, dec)
			actual := types.Decimal128{B0_63: uint64(dec.A), B64_127: uint64(dec.B)}
			require.Equal(t, tc.want, actual.Format(tc.scale))
		})
	}
}

// Functions that round or truncate on their own must see the working quotient,
// not the value already rounded at div_precision_increment. Expected values
// match MySQL 8.0.45. TRUNCATE keeps its operand scale in MatrixOne, so only
// its value is compared with MySQL (0.99, -0.99).
func TestIntegerLiteralDivisionRoundingConsumers(t *testing.T) {
	for _, tc := range []struct {
		scale int64
		sql   string
		want  string
	}{
		{4, "select floor(32767/32768)", "0"},
		{4, "select floor(32766/32768)", "0"},
		{4, "select floor(-1/32768)", "-1"},
		{4, "select ceil(1/32768)", "1"},
		{4, "select ceiling(-32767/32768)", "0"},
		{4, "select floor(1/3*3)", "0"},
		{4, "select floor(1/32768 + 32767/32768)", "0"},
		{4, "select floor(cast(32767/32768 as decimal(10,2)))", "1"},
		{4, "select abs(floor(32767/32768))", "0"},
		{4, "select floor(32767/32768) + 0", "0"},
		{4, "select floor(1/3) + 1/3", "0.3333"},
		{4, "select ceil(2/3) * (1/3)", "0.3333"},
		{4, "select round(32767/32768)", "1"},
		{4, "select round(1/2048, 3)", "0.000"},
		{4, "select round(-1/2048, 3)", "0.000"},
		{4, "select round(1/3, 2)", "0.33"},
		{4, "select round(1/3, 6)", "0.3333"},
		{4, "select round(2/3, 6)", "0.6667"},
		{4, "select round(1/3, 10)", "0.3333"},
		{4, "select round(1/3*3, 4)", "1.0000"},
		{4, "select truncate(32767/32768, 2)", "0.99"},
		{4, "select truncate(-32767/32768, 2)", "-0.99"},
		{4, "select truncate(1/3, 6)", "0.3333"},
		{4, "select sign(1/32768)", "1"},
		{4, "select sign(-1/32768)", "-1"},
		{4, "select sign(2/32768)", "1"},
		{4, "select sign(0/32768)", "0"},
		{4, "select sign(1/3)", "1"},
		{4, "select floor(coalesce(32767/32768, 32767/32768))", "0"},
		{4, "select floor(coalesce(32766/32768, 32766/32768))", "0"},
		{4, "select floor(if(1, 32767/32768, 0))", "0"},
		{4, "select sign(coalesce(1/32768, 2/32768))", "1"},
		{4, "select sign(coalesce(2/32768, 1/32768))", "1"},
		{4, "select sign(coalesce(-1/32768, 2/32768))", "-1"},
		{4, "select coalesce(1/3, 1/3) + 0", "0.3333"},
		{4, "select if(1/32768, 10, 20)", "10"},
		{4, "select (32767/32768) div 1", "0"},
		{4, "select (-32767/32768) div 1", "0"},
		{4, "select 1 div (32769/32768)", "0"},
		{4, "select (32769/32768) div 1", "1"},
		{4, "select sign(sin(1/32768))", "1"},
		{4, "select sign(sin(-1/32768))", "-1"},
		{4, "select sign(sin(cast(1/32768 as double)))", "1"},
		{4, "select sign(sin(cast(1/32768 as decimal(10,4))))", "0"},
		{4, "select sign(sin(concat('',1/32768)))", "0"},
		{4, "select sign(atan2(1/32768,1))", "1"},
		{4, "select sign(sqrt(1/32768))", "1"},
		{4, "select sign(sqrt(2/32768))", "1"},
		{4, "select floor(sqrt(32767/32768))", "0"},
		{4, "select floor(sqrt(32766/32768))", "0"},
		{4, "select cast(16383/32768 as signed)", "0"},
		{4, "select cast(-16383/32768 as signed)", "0"},
		{4, "select cast(16385/32768 as signed)", "1"},
		{4, "select cast(-16385/32768 as signed)", "-1"},
		{4, "select cast(16383/32768 as unsigned)", "0"},
		{4, "select cast(abs(-16383/32768) as signed)", "0"},
		{4, "select cast(cast(16383/32768 as decimal(10,4)) as signed)", "1"},
		{4, "select if(cast(1/32768 as double),10,20)", "10"},
		{4, "select if(cast(2/32768 as double),10,20)", "10"},
		{4, "select if(cast(-1/32768 as double),10,20)", "10"},
		{4, "select if(cast(0/32768 as double),10,20)", "20"},
		{4, "select if(cast(1/32768 as decimal(10,4)),10,20)", "20"},
		{4, "select if(2/32768, 10, 20)", "10"},
		{4, "select if(-1/32768, 10, 20)", "10"},
		{4, "select if(0/32768, 10, 20)", "20"},
		{0, "select floor(1/2)", "0"},
		{0, "select ceil(1/2)", "0"},
		{0, "select round(1/3, 2)", "0"},
		{12, "select floor(999999999999/1000000000000)", "0"},
		{12, "select round(1/3, 11)", "0.33333333333"},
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

// A text function must produce the same string in a projection and inside a
// comparison; only numeric consumers keep the working quotient.
func TestIntegerLiteralDivisionTextConsumersInComparisons(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{"select concat('', 16383/32768) = '0.5000'", true},
		{"select concat('q=', 1/3) = 'q=0.3333'", true},
		{"select concat('q=', 1/3) = 'q=0.333333333'", false},
		{"select concat('q=', -1/3) = 'q=-0.3333'", true},
		{"select concat('q=', 1/512) = 'q=0.0020'", true},
		{"select length(concat('', 1/3)) = 6", true},
		{"select length(concat('', 1/512)) = 6", true},
		// Numeric controls keep comparison precision.
		{"select 1/3 = 0.3333", false},
		{"select -1/3 = -0.333333333", true},
		{"select 1/32 between 0.031250 and 0.031250", true},
		{"select 0.031250 between 1/32 and 1/16", true},
		{"select sign(coalesce(1/32768, 2/32768)) = 1", true},
		{"select concat('q=', coalesce(1/3, 0)) = 'q=0.3333'", true},
		{"select if(1/32768, 10, 20) = 10", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			ctx.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				if name == "div_precision_increment" && system && !global {
					return int64(4), nil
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
			lit := folded.GetLit()
			require.NotNil(t, lit, "expression was not folded: %v", folded)
			require.Equal(t, tc.want, lit.GetBval())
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
	case *planpb.Literal_U64Val:
		return fmt.Sprint(v.U64Val)
	case *planpb.Literal_I64Val:
		return fmt.Sprint(v.I64Val)
	default:
		t.Fatalf("unexpected literal %T", lit.Value)
		return ""
	}
}
