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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineCR1CompileFloatZeroScale(t *testing.T) {
	ctx := t.Context()

	compile := func(t *testing.T, ddl string) string {
		t.Helper()
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, ddl, 1)
		require.NoError(t, err, ddl)
		defer stmt.Free()
		body, err := CompileSQLRoutine(ctx, stmt.(*tree.CreateFunction), "")
		require.NoError(t, err, ddl)
		expr, ok := splitSQLRoutine(body)
		require.True(t, ok, body)
		return expr
	}

	firstCastTarget := func(t *testing.T, exprSQL string) *tree.T {
		t.Helper()
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+exprSQL, 1)
		require.NoError(t, err, exprSQL)
		t.Cleanup(stmt.Free)
		sel := stmt.(*tree.Select).Select.(*tree.SelectClause)
		cast, ok := sel.Exprs[0].Expr.(*tree.CastExpr)
		require.True(t, ok, exprSQL)
		return cast.Type.(*tree.T)
	}

	t.Run("local_declarations", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			declType  string
			wantCast  string
			wantWidth int32
			wantScale int32
		}{
			{"float_8_0", "FLOAT(8,0)", "cast(1.75 as float(8, 0))", 8, 0},
			{"float_24_0", "FLOAT(24,0)", "cast(1.75 as float(24, 0))", 24, 0},
			{"double_10_0", "DOUBLE(10,0)", "cast(1.75 as double(10, 0))", 10, 0},
			{"double_precision_10_0", "DOUBLE PRECISION(10,0)", "cast(1.75 as double(10, 0))", 10, 0},
			{"real_10_0", "REAL(10,0)", "cast(1.75 as real(10, 0))", 10, 0},
			{"float_8_0_unsigned", "FLOAT(8,0) UNSIGNED", "cast(1.75 as float(8, 0) unsigned)", 8, 0},
			{"float_8_0_zerofill", "FLOAT(8,0) ZEROFILL", "cast(1.75 as float(8, 0) zerofill)", 8, 0},
			{"float_bare", "FLOAT", "cast(1.75 as float)", 0, tree.NotDefineDec},
			{"float_8_omitted", "FLOAT(8)", "cast(1.75 as float(8))", 8, tree.NotDefineDec},
			{"float_24_omitted", "FLOAT(24)", "cast(1.75 as float(24))", 24, tree.NotDefineDec},
			{"float_8_1_positive", "FLOAT(8,1)", "cast(1.75 as float(8, 1))", 8, 1},
			{"double_10_2_positive", "DOUBLE(10,2)", "cast(1.75 as double(10, 2))", 10, 2},
			{"decimal_10_0", "DECIMAL(10,0)", "cast(1.75 as decimal(10))", 10, 0},
			{"decimal_10_2", "DECIMAL(10,2)", "cast(1.75 as decimal(10, 2))", 10, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ddl := "create function f() returns double begin declare x " + tc.declType + " default 1.75; return x * 4; end"
				expr := compile(t, ddl)
				require.Contains(t, expr, tc.wantCast)
				target := firstCastTarget(t, tc.wantCast)
				require.Equal(t, tc.wantWidth, target.InternalType.DisplayWith)
				require.Equal(t, tc.wantScale, target.InternalType.Scale)
			})
		}
	})

	t.Run("parameter_and_return_declarations", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			ddl       string
			wantParam string
			wantRet   string
			retWidth  int32
			retScale  int32
		}{
			{
				name:      "float_8_0_param_and_return",
				ddl:       "create function f(p float(8,0)) returns float(8,0) begin return p * 4; end",
				wantParam: "cast($1 as float(8, 0))",
				wantRet:   "as float(8, 0))",
				retWidth:  8,
				retScale:  0,
			},
			{
				name:      "double_10_0_param_and_return",
				ddl:       "create function f(p double(10,0)) returns double(10,0) begin return p * 4; end",
				wantParam: "cast($1 as double(10, 0))",
				wantRet:   "as double(10, 0))",
				retWidth:  10,
				retScale:  0,
			},
			{
				name:      "real_10_0_param_and_return",
				ddl:       "create function f(p real(10,0)) returns real(10,0) begin return p * 4; end",
				wantParam: "cast($1 as real(10, 0))",
				wantRet:   "as real(10, 0))",
				retWidth:  10,
				retScale:  0,
			},
			{
				name:      "omitted_scale_controls",
				ddl:       "create function f(p float(8)) returns float(24) begin return p * 4; end",
				wantParam: "cast($1 as float(8))",
				wantRet:   "as float(24))",
				retWidth:  24,
				retScale:  tree.NotDefineDec,
			},
			{
				name:      "positive_scale_controls",
				ddl:       "create function f(p float(8,1)) returns double(10,2) begin return p * 4; end",
				wantParam: "cast($1 as float(8, 1))",
				wantRet:   "as double(10, 2))",
				retWidth:  10,
				retScale:  2,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				expr := compile(t, tc.ddl)
				require.Contains(t, expr, tc.wantParam)
				require.True(t, len(expr) >= len(tc.wantRet) && expr[len(expr)-len(tc.wantRet):] == tc.wantRet, expr)
				outer := firstCastTarget(t, expr)
				require.Equal(t, tc.retWidth, outer.InternalType.DisplayWith)
				require.Equal(t, tc.retScale, outer.InternalType.Scale)
			})
		}
	})

	t.Run("explicit_cast_in_routine_expression", func(t *testing.T) {
		expr := compile(t, "create function f() returns double begin return cast(1.75 as float(8,0)) * 4; end")
		require.Contains(t, expr, "cast(1.75 as float(8, 0))")
	})
}
