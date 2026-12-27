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
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineCR2SemanticFloatZeroScaleKey(t *testing.T) {
	ctx := t.Context()

	parseExprs := func(t *testing.T, sql string) []tree.Expr {
		t.Helper()
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err, sql)
		t.Cleanup(func() { stmt.Free() })
		clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
		out := make([]tree.Expr, len(clause.Exprs))
		for i, se := range clause.Exprs {
			out[i] = se.Expr
		}
		return out
	}

	t.Run("distinct_zero_vs_omitted_and_equal_same_type", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			zeroExpr    string
			omittedExpr string
			posExpr     string
			wantDisplay string
		}{
			{
				name:        "float_8",
				zeroExpr:    "cast(v as float(8,0))",
				omittedExpr: "cast(v as float(8))",
				posExpr:     "cast(v as float(8,1))",
				wantDisplay: "cast(v as float(8))",
			},
			{
				name:        "float_24",
				zeroExpr:    "cast(v as float(24,0))",
				omittedExpr: "cast(v as float(24))",
				posExpr:     "cast(v as float(24,1))",
				wantDisplay: "cast(v as float(24))",
			},
			{
				name:        "double_10",
				zeroExpr:    "cast(v as double(10,0))",
				omittedExpr: "cast(v as double(10))",
				posExpr:     "cast(v as double(10,1))",
				wantDisplay: "cast(v as double(10))",
			},
			{
				name:        "real_10",
				zeroExpr:    "cast(v as real(10,0))",
				omittedExpr: "cast(v as real(10))",
				posExpr:     "cast(v as real(10,1))",
				wantDisplay: "cast(v as real(10))",
			},
			{
				name:        "float_8_unsigned",
				zeroExpr:    "cast(v as float(8,0) unsigned)",
				omittedExpr: "cast(v as float(8) unsigned)",
				posExpr:     "cast(v as float(8,1) unsigned)",
				wantDisplay: "cast(v as float(8) unsigned)",
			},
			{
				name:        "sum_aggregate",
				zeroExpr:    "sum(cast(v as float(8,0)) * 4)",
				omittedExpr: "sum(cast(v as float(8)) * 4)",
				posExpr:     "sum(cast(v as float(8,1)) * 4)",
				wantDisplay: "sum(cast(v as float(8)) * 4)",
			},
			{
				name:        "window_aggregate",
				zeroExpr:    "sum(cast(v as float(8,0)) * 4) over (order by id)",
				omittedExpr: "sum(cast(v as float(8)) * 4) over (order by id)",
				posExpr:     "sum(cast(v as float(8,1)) * 4) over (order by id)",
				wantDisplay: "sum(cast(v as float(8)) * 4) over (order by id range unbounded preceding)",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exprs := parseExprs(t, "select "+tc.zeroExpr+", "+tc.zeroExpr+", "+tc.omittedExpr+", "+tc.posExpr+" from t")
				kZero1 := windowExprAstKey(exprs[0])
				kZero2 := windowExprAstKey(exprs[1])
				kOmitted := windowExprAstKey(exprs[2])
				kPos := windowExprAstKey(exprs[3])

				require.Equal(t, kZero1, kZero2)
				require.NotEqual(t, kZero1, kOmitted)
				require.NotEqual(t, kZero1, kPos)
				require.NotEqual(t, kOmitted, kPos)
				require.Equal(t, tc.wantDisplay, semanticAstDisplayName(kZero1))
				require.Equal(t, tc.wantDisplay, semanticAstDisplayName(kOmitted))
				require.Equal(t, tree.String(exprs[2], dialect.MYSQL), tree.String(exprs[0], dialect.MYSQL))
				require.Equal(t, tc.wantDisplay, kOmitted)
			})
		}
	})

	t.Run("param_offset_and_zero_scale_combine_cleanly", func(t *testing.T) {
		exprs := parseExprs(t, "select sum(cast(? as float(8,0))), sum(cast(? as float(8,0))), sum(cast(? as float(8))) from t")
		k1 := semanticAstKey(exprs[0])
		k2 := semanticAstKey(exprs[1])
		k3 := semanticAstKey(exprs[2])

		require.NotEqual(t, k1, k2)
		require.NotEqual(t, k1, k3)
		require.NotEqual(t, k2, k3)
		require.Equal(t, "sum(cast(? as float(8)))", semanticAstDisplayName(k1))
		require.Equal(t, "sum(cast(? as float(8)))", semanticAstDisplayName(k2))
		require.Equal(t, "sum(cast(? as float(8)))", semanticAstDisplayName(k3))

		// Verify same offset with different float scale still differs.
		pZero := parseExprs(t, "select sum(cast(? as float(8,0))) from t")[0]
		pOmitted := parseExprs(t, "select sum(cast(? as float(8))) from t")[0]
		require.NotEqual(t, semanticAstKey(pZero), semanticAstKey(pOmitted))
		require.Equal(t, "sum(cast(? as float(8)))", semanticAstDisplayName(semanticAstKey(pZero)))
		require.Equal(t, "sum(cast(? as float(8)))", semanticAstDisplayName(semanticAstKey(pOmitted)))
	})

	t.Run("decimal_controls_unchanged", func(t *testing.T) {
		exprs := parseExprs(t, "select cast(v as decimal(10,0)), cast(v as decimal(10)), cast(v as decimal(10,2)) from t")
		require.Equal(t, semanticAstKey(exprs[0]), semanticAstKey(exprs[1]))
		require.NotEqual(t, semanticAstKey(exprs[0]), semanticAstKey(exprs[2]))
		require.Equal(t, "cast(v as decimal(10))", semanticAstKey(exprs[0]))
	})
}

func TestMySQLRoutineCR3SemanticKeyFraming(t *testing.T) {
	ctx := t.Context()

	parseExprsWithMode := func(t *testing.T, sql, mode string) []tree.Expr {
		t.Helper()
		stmt, err := parsers.ParseOneWithSQLMode(ctx, dialect.MYSQL, sql, 1, mode)
		require.NoError(t, err, sql)
		t.Cleanup(func() { stmt.Free() })
		clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
		out := make([]tree.Expr, len(clause.Exprs))
		for i, se := range clause.Exprs {
			out[i] = se.Expr
		}
		return out
	}

	t.Run("zero_scale_cast_never_collides_with_nul_string_literal", func(t *testing.T) {
		const wantLiteral = "cast(1 as float(8, 0))\x00cast(1 as float(8))"
		exprs := parseExprsWithMode(t, `select cast(1 as float(8,0)), 'cast(1 as float(8, 0))\0cast(1 as float(8))', '\022\0cast(1 as float(8, 0))\0cast(1 as float(8))'`, "")
		kCast := semanticAstKey(exprs[0])
		kLit := semanticAstKey(exprs[1])
		kLookalike := semanticAstKey(exprs[2])

		require.NotEqual(t, kCast, kLit)
		require.NotEqual(t, kCast, kLookalike)
		require.NotEqual(t, kLit, kLookalike)
		require.Equal(t, "cast(1 as float(8))", semanticAstDisplayName(kCast))
		require.Equal(t, wantLiteral, semanticAstDisplayName(kLit))
		require.Equal(t, "\x0022\x00"+wantLiteral, semanticAstDisplayName(kLookalike))
	})

	t.Run("aggregate_and_window_keys_isolated_from_nul_literals", func(t *testing.T) {
		const aggLit = "sum(cast(v as float(8, 0)) * 4)\x00sum(cast(v as float(8)) * 4)"
		const winLit = "sum(cast(v as float(8, 0)) * 4) over (order by id range unbounded preceding)\x00sum(cast(v as float(8)) * 4) over (order by id range unbounded preceding)"
		exprs := parseExprsWithMode(t,
			`select sum(cast(v as float(8,0)) * 4), `+
				`'sum(cast(v as float(8, 0)) * 4)\0sum(cast(v as float(8)) * 4)', `+
				`sum(cast(v as float(8,0)) * 4) over (order by id), `+
				`'sum(cast(v as float(8, 0)) * 4) over (order by id range unbounded preceding)\0sum(cast(v as float(8)) * 4) over (order by id range unbounded preceding)' `+
				`from t`, "")

		kAgg := semanticAstKey(exprs[0])
		kAggLit := semanticAstKey(exprs[1])
		kWin := windowExprAstKey(exprs[2])
		kWinLit := windowExprAstKey(exprs[3])

		require.NotEqual(t, kAgg, kAggLit)
		require.NotEqual(t, kWin, kWinLit)
		require.Equal(t, "sum(cast(v as float(8)) * 4)", semanticAstDisplayName(kAgg))
		require.Equal(t, aggLit, semanticAstDisplayName(kAggLit))
		require.Equal(t, "sum(cast(v as float(8)) * 4) over (order by id range unbounded preceding)", semanticAstDisplayName(kWin))
		require.Equal(t, winLit, semanticAstDisplayName(kWinLit))
	})

	t.Run("no_backslash_escapes_literal_and_raw_nul", func(t *testing.T) {
		const mode = "NO_BACKSLASH_ESCAPES"
		exprsEsc := parseExprsWithMode(t, `select cast(1 as float(8,0)), 'cast(1 as float(8, 0))\0cast(1 as float(8))'`, mode)
		require.NotEqual(t, semanticAstKey(exprsEsc[0]), semanticAstKey(exprsEsc[1]))
		require.Equal(t, `cast(1 as float(8, 0))\\0cast(1 as float(8))`, semanticAstDisplayName(semanticAstKey(exprsEsc[1])))

		exprsRaw := parseExprsWithMode(t, "select cast(1 as float(8,0)), 'cast(1 as float(8, 0))\x00cast(1 as float(8))'", mode)
		require.NotEqual(t, semanticAstKey(exprsRaw[0]), semanticAstKey(exprsRaw[1]))
		require.Equal(t, "cast(1 as float(8, 0))\x00cast(1 as float(8))", semanticAstDisplayName(semanticAstKey(exprsRaw[1])))
	})

	t.Run("display_name_handles_plain_empty_and_malformed_keys", func(t *testing.T) {
		require.Equal(t, "", semanticAstDisplayName(""))
		require.Equal(t, "cast(v as float(8))", semanticAstDisplayName("cast(v as float(8))"))
		require.Equal(t, "\x00bad", semanticAstDisplayName("\x00bad"))
		require.Equal(t, "\x0099\x00short", semanticAstDisplayName("\x0099\x00short"))
		oversized := "\x00" + strconv.Itoa(math.MaxInt) + "\x00short"
		require.Equal(t, oversized, semanticAstDisplayName(oversized))
	})
}
