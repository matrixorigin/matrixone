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
