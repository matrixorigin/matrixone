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

package plan

import (
	"encoding/hex"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestReleasedJSONTextComparisonDeclaration(t *testing.T) {
	ctx := t.Context()
	// mo_columns.attr_generated from the official v4.2.9 server for the
	// declarations below. Numeric comparisons cast ->> to BIGINT / UINT64,
	// while a text NOT BETWEEN uses the ordinary split comparison.
	for _, tc := range []struct{ name, expr, saved string }{
		{"bit_rng", "i between lo and (j->>'$.x')", "0ae1010a02080a3ada010a0f20808080806042076265747765656e12150a0f0817204028ffffffffffffffffff012a02100112340a0208173a2e0a0d2080808080d00242046361737412150a0f080b200128ffffffffffffffffff012a02100212060a0208175a00127a0a0208173a740a0d2080808080d002420463617374125b0a06083d20ffff033a510a1520808080808020420c6a736f6e5f756e71756f746512380a02083e3a320a152080808080c01f420c6a736f6e5f6578747261637412080a02083e2a021003120f0a06083d1001200312055a03242e7812060a0208175a0012392869206265747765656e206c6f20616e6420286a736f6e5f756e71756f7465286a736f6e5f65787472616374286a2c2027242e7827292929291801"},
		{"bit_eq", "lo = (j->>'$.x')", "0abe010a02080a3ab7010a0342013d12340a02081c3a2e0a0d2080808080d00242046361737412150a0f080b200128ffffffffffffffffff012a02100212060a02081c5a00127a0a02081c3a740a0d2080808080d002420463617374125b0a06083d20ffff033a510a1520808080808020420c6a736f6e5f756e71756f746512380a02083e3a320a152080808080c01f420c6a736f6e5f6578747261637412080a02083e2a021003120f0a06083d1001200312055a03242e7812060a02081c5a00122d286c6f203d20286a736f6e5f756e71756f7465286a736f6e5f65787472616374286a2c2027242e7827292929291801"},
		{"txt_not", "j->>'$.x' not between '0' and 'A'", "0a92020a02080a3a8b020a0b2080808080a00242026f72127d0a02080a3a770a0920808080804042013c125b0a06083d20ffff033a510a1520808080808020420c6a736f6e5f756e71756f746512380a02083e3a320a152080808080c01f420c6a736f6e5f6578747261637412080a02083e2a021003120f0a06083d1001200312055a03242e78120d0a06083d1001200112035a0130127d0a02080a3a770a0920808080802042013e125b0a06083d20ffff033a510a1520808080808020420c6a736f6e5f756e71756f746512380a02083e3a320a152080808080c01f420c6a736f6e5f6578747261637412080a02083e2a021003120f0a06083d1001200312055a03242e78120d0a06083d1001200112035a0141123e286a736f6e5f756e71756f7465286a736f6e5f65787472616374286a2c2027242e78272929206e6f74206265747765656e2027302720616e6420274127291801"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "create table " + tc.name + "(id int primary key,i bigint,lo bit(1),j json,g bool as (" + tc.expr + ") stored)"
			source, err := buildTestCreateTableStmt(NewMockOptimizer(false), sql)
			require.NoError(t, err)
			data, err := hex.DecodeString(tc.saved)
			require.NoError(t, err)
			for _, released := range []bool{false, true} {
				table := DeepCopyTableDef(source, true)
				gen := FindColumn(table.Cols, "g").GeneratedCol
				if released {
					gen.Reset()
					require.NoError(t, gen.Unmarshal(data))
				}
				saved := DeepCopyExpr(gen.Expr)
				col := FindColumn(table.Cols, "g")
				_, verified := resolveGeneratedColumnOrigin(ctx, col, table.Cols, true)
				require.True(t, verified)
				mock := NewMockOptimizer(false)
				registerCopyTestTable(mock, table)
				alter, err := buildSingleStmt(mock, t, "alter table "+tc.name+" change lo lo bit(2), algorithm=copy")
				require.NoError(t, err)
				target := alter.GetDdl().GetAlterTable().CopyTableDef
				rebound := FindColumn(target.Cols, "g").GeneratedCol.Expr
				require.True(t, proto.Equal(saved, gen.Expr))
				// Widening BIT must preserve the comparison chosen at CREATE.
				// 2^53 + 1 rounds to 2^53 in REAL but remains distinct in BIGINT.
				row := map[string]string{"i": "9007199254740993", "lo": "1", "j": `{"x":"9007199254740992"}`}
				before, err := evalLegacyRow(t, table, saved, row)
				require.NoError(t, err)
				after, err := evalLegacyRow(t, target, rebound, row)
				require.NoError(t, err)
				require.Equal(t, before, after)
				if tc.name == "bit_rng" {
					require.Equal(t, !released, after == "true")
				}

				// Keep the saved SQL intact and change only the executable tree.
				bad := DeepCopyTableDef(table, true)
				require.NoError(t, visitPlanExprTree(FindColumn(bad.Cols, "g").GeneratedCol.Expr, func(node *Expr) error {
					if node.GetLit().GetSval() == "$.x" {
						node.GetLit().Value = makePlan2StringConstExprWithType("$.y").GetLit().Value
					}
					return nil
				}))
				_, verified = resolveGeneratedColumnOrigin(ctx, FindColumn(bad.Cols, "g"), bad.Cols, true)
				require.False(t, verified)
				bad = DeepCopyTableDef(table, true)
				FindColumn(bad.Cols, "g").GeneratedCol.Expr.GetF().Func.Obj = function.EncodeOverloadID(function.NOT_EQUAL, 0)
				_, verified = resolveGeneratedColumnOrigin(ctx, FindColumn(bad.Cols, "g"), bad.Cols, true)
				require.False(t, verified)
				if tc.name == "bit_rng" {
					bad = DeepCopyTableDef(table, true)
					cast, err := buildTestCreateTableStmt(NewMockOptimizer(false), "create table c(id int primary key,i bigint,lo bit(1),j json,g bool as (i between lo and cast(j->>'$.x' as char)) stored)")
					require.NoError(t, err)
					FindColumn(bad.Cols, "g").GeneratedCol.Expr = FindColumn(cast.Cols, "g").GeneratedCol.Expr
					_, verified = resolveGeneratedColumnOrigin(ctx, FindColumn(bad.Cols, "g"), bad.Cols, true)
					require.False(t, verified)
				}
			}
		})
	}
}
