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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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
		{"select 18446744073709551615/1", 18, "18446744073709551615.000000000000000000"},
		{"select 9223372036854775808/18446744073709551615", 18, "0.500000000000000000"},
		{"select 1/100000", 19, "0.0000100000000000000"},
		{"select 18446744073709551615/18446744073709551615", 30, "1.000000000000000000000000000000"},
		{"select 2/3", 30, "0.666666666666666666666666666667"},
		{"select 99999999/1", 30, "99999999.000000000000000000000000000000"},
	} {
		t.Run(tc.sql+"/"+tc.want, func(t *testing.T) {
			bound, folded := bindAndFoldDivision(t, tc.sql, tc.scale)
			require.Equal(t, int32(types.T_decimal128), bound.Typ.Id)
			require.Equal(t, tc.scale, bound.Typ.Scale)
			require.Equal(t, min(38, 20+tc.scale), bound.Typ.Width)
			dec := folded.GetLit().GetDecimal128Val()
			require.NotNil(t, dec)
			actual := types.Decimal128{B0_63: uint64(dec.A), B64_127: uint64(dec.B)}
			require.Equal(t, tc.want, actual.Format(tc.scale))
		})
	}
}

func TestIntegerLiteralDivisionSmallProductFolds(t *testing.T) {
	for _, sql := range []string{"select ceil(2/3) * (1/3)", "select (1/3) * ceil(2/3)"} {
		bound, folded := bindAndFoldDivision(t, sql, 4)
		require.Equal(t, int32(types.T_decimal128), bound.Typ.Id, sql)
		require.Equal(t, int32(4), bound.Typ.Scale, sql)
		dec := folded.GetLit().GetDecimal128Val()
		require.NotNil(t, dec, sql)
		actual := types.Decimal128{B0_63: uint64(dec.A), B64_127: uint64(dec.B)}
		require.Equal(t, "0.3333", actual.Format(4), sql)
	}
}

func TestIntegerLiteralDivisionRoundingConsumers(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want int64
	}{
		{"select if(1/32768, 10, 20)", 10},
		{"select cast(16383/32768 as signed)", 0},
		{"select cast(-16383/32768 as signed)", 0},
		{"select cast(16383/32768 as unsigned)", 0},
		{"select cast(16385/32768 as signed)", 1},
		{"select cast(-16385/32768 as signed)", -1},
		{"select cast(cast(16383/32768 as decimal(10,4)) as signed)", 1},
		{"select (32767/32768) div (32768/32768)", 0},
		{"select (-32767/32768) div (32768/32768)", 0},
		{"select (32768/32768) div (32769/32768)", 0},
		{"select (32769/32768) div (32768/32768)", 1},
		{"select sign(sin(1/32768))", 1},
		{"select sign(sin(-1/32768))", -1},
		{"select sign(sin(2/32768))", 1},
		{"select sign(sin(0/32768))", 0},
		{"select sign(atan2(1/32768,1))", 1},
		{"select sign(tan(1/32768))", 1},
		{"select sign(sin(cast(1/32768 as decimal(10,4))))", 0},
		{"select sign(sin(cast(1/32768 as double)))", 1},
		{"select sign(sin(cast(concat('',1/32768) as double)))", 0},
		{"select sign(atan2(1,1/32768)-pi()/2)", -1},
		{"select sign(asin(coalesce(1/32768,0)))", 1},
		{"select sign(tan(iff(1/32768,1/32768,0)))", 1},
		{"select sign(sin(concat('',1/32768)))", 0},
		{"select sign(sqrt(1/32768))", 1},
		{"select sign(sqrt(2/32768))", 1},
		{"select floor(sqrt(32767/32768))", 0},
		{"select floor(sqrt(32766/32768))", 0},
		{"select if(cast(1/32768 as double),10,20)", 10},
		{"select if(cast(2/32768 as double),10,20)", 10},
		{"select if(cast(-1/32768 as double),10,20)", 10},
		{"select if(cast(0/32768 as double),10,20)", 20},
		{"select if(cast(1/32768 as decimal(10,4)),10,20)", 20},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			_, folded := bindAndFoldDivision(t, tc.sql, 4)
			switch v := folded.GetLit().GetValue().(type) {
			case *plan.Literal_U64Val:
				require.Equal(t, uint64(tc.want), v.U64Val)
			case *plan.Literal_I64Val:
				require.Equal(t, tc.want, v.I64Val)
			case *plan.Literal_Dval:
				require.Equal(t, float64(tc.want), v.Dval)
			default:
				t.Fatalf("unexpected folded result %v", folded)
			}
		})
	}
}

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
			_, folded := bindAndFoldDivision(t, tc.sql, 4)
			lit := folded.GetLit()
			require.NotNil(t, lit, "expression was not folded: %v", folded)
			// GetBval also returns false for NULL and non-boolean literals.
			require.False(t, lit.GetIsnull())
			require.IsType(t, &plan.Literal_Bval{}, lit.GetValue())
			require.Equal(t, tc.want, lit.GetBval())
		})
	}
}

func TestDivisionResultColumns(t *testing.T) {
	// A comparison needs the guard digits, but neither the outer query nor
	// a second reference through an alias should expose them as metadata.
	for _, stmt := range []string{
		"select x, y from (select n_nationkey, 1/32 x, cast(1/32 as decimal(12,6)) y from nation) d where x=1/32",
		"with d as (select 1/32 x, cast(1/32 as decimal(12,6)) y from nation) select x as quotient, y from d having quotient",
	} {
		p, err := buildSingleStmt(NewMockOptimizer(true), t, stmt)
		require.NoError(t, err, stmt)
		cols := GetResultColumnsFromPlan(p)
		require.Len(t, cols, 2)
		require.Equal(t, int32(types.T_decimal128), cols[0].Typ.Id)
		require.Equal(t, int32(4), cols[0].Typ.Scale)
		require.Equal(t, int32(6), cols[1].Typ.Scale)
	}
}

func bindAndFoldDivision(t *testing.T, sql string, scale int32) (*plan.Expr, *plan.Expr) {
	t.Helper()
	ctx := NewMockCompilerContext(true)
	ctx.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
		if name == "div_precision_increment" && system && !global {
			return int64(scale), nil
		}
		return (&MockCompilerContext{}).ResolveVariable(name, system, global)
	}
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	builder := &QueryBuilder{compCtx: ctx}
	binder := NewDefaultBinder(t.Context(), builder, NewBindContext(builder, nil), plan.Type{}, nil)
	bound, err := binder.BindExpr(expr, 0, false)
	require.NoError(t, err)
	require.True(t, builder.hasUntrackedSessionDependency)

	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, bound, ctx.GetProcess(), false, true)
	require.NoError(t, err)
	return bound, folded
}
