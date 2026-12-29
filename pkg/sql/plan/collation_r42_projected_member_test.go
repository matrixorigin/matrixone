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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestR42ProjectedMemberCollationKeys(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	payload, encoding, err := types.EncodeEnumMembers([]string{"a", "A", ""})
	require.NoError(t, err)
	cols := mock.ctxt.tables["enum_order_t"].Cols
	cols[1].Typ.Enumvalues, cols[1].Typ.EnumEncoding, cols[1].Typ.EnumCollation = payload, encoding, types.EnumCollationGeneralCI
	cols[2].Typ.Enumvalues, cols[2].Typ.EnumCollation = "a,A", types.EnumCollationGeneralCI

	for _, source := range []struct {
		name, query string
	}{
		{"derived", "SELECT x, RANK() OVER w FROM (%s) d WINDOW w AS (PARTITION BY x ORDER BY x)"},
		{"cte", "WITH d AS (%s) SELECT x, RANK() OVER w FROM d WINDOW w AS (PARTITION BY x ORDER BY x)"},
		{"ordered", "SELECT x, RANK() OVER w FROM (%s ORDER BY id LIMIT 10) d WINDOW w AS (PARTITION BY x ORDER BY x)"},
		{"distinct", "SELECT x, RANK() OVER w FROM (SELECT DISTINCT id,x FROM (%s) q) d WINDOW w AS (PARTITION BY x ORDER BY x)"},
		{"union", "SELECT x, RANK() OVER w FROM (%s UNION ALL SELECT 0,NULL) d WINDOW w AS (PARTITION BY x ORDER BY x)"},
	} {
		for _, column := range []string{"e", "s"} {
			for _, tc := range []struct {
				collation, equality, order string
			}{
				{"utf8mb4_bin", "_collation_utf8_bin_key", "cast"},
				{"utf8mb4_general_ci", "_enum_general_ci_key", "cast"},
				{"utf8mb4_unicode_ci", "_unicode_ci_key", "_unicode_ci_order_key"},
				{"utf8mb4_0900_ai_ci", "_uca0900_ai_ci_key", "_uca0900_ai_ci_key"},
				{"utf8mb4_0900_as_cs", "_uca0900_ai_ci_key", "_uca0900_ai_ci_key"},
			} {
				t.Run(source.name+"/"+column+"/"+tc.collation, func(t *testing.T) {
					producer := "SELECT id," + column + " COLLATE " + tc.collation + " AS x FROM enum_order_t"
					p, err := buildSingleStmt(mock, t, fmt.Sprintf(source.query, producer))
					require.NoError(t, err)
					assertNoPlannerOnlyCollationInPlan(t, p)
					var partition, window *planpb.Node
					for _, node := range reachableIndexOrderNodes(p) {
						switch node.NodeType {
						case planpb.Node_PARTITION:
							partition = node
						case planpb.Node_WINDOW:
							window = node
						}
					}
					require.NotNil(t, partition)
					require.NotNil(t, window)
					spec := window.WinSpecList[0].GetW()
					require.Len(t, spec.PartitionBy, 1)
					require.Len(t, spec.OrderBy, 1)
					require.Len(t, partition.OrderBy, 1)
					for _, key := range []*planpb.Expr{spec.PartitionBy[0], partition.OrderBy[0].Expr, spec.OrderBy[0].Expr} {
						require.NotNil(t, key.GetF())
						require.True(t, types.T(key.GetF().Args[0].Typ.Id).IsMySQLString(), "key must consume the displayed label: %v", key)
					}
					require.Equal(t, tc.equality, spec.PartitionBy[0].GetF().Func.ObjName)
					require.Equal(t, tc.equality, partition.OrderBy[0].Expr.GetF().Func.ObjName)
					require.Equal(t, tc.order, spec.OrderBy[0].Expr.GetF().Func.ObjName)
					if tc.collation == "utf8mb4_0900_as_cs" {
						require.Len(t, spec.PartitionBy[0].GetF().Args, 2)
						require.True(t, spec.PartitionBy[0].GetF().Args[1].GetLit().GetBval())
						require.Len(t, spec.OrderBy[0].Expr.GetF().Args, 2)
						require.True(t, spec.OrderBy[0].Expr.GetF().Args[1].GetLit().GetBval())
					}
				})
			}
		}
	}
	for _, tc := range []struct {
		column string
		typ    types.T
	}{{"e", types.T_enum}, {"s", types.T_uint64}} {
		t.Run("plain_"+tc.column, func(t *testing.T) {
			for _, query := range []string{
				"SELECT RANK() OVER (ORDER BY x) FROM (SELECT " + tc.column + " AS x FROM enum_order_t) d",
				"WITH d AS (SELECT " + tc.column + " AS x FROM enum_order_t) SELECT RANK() OVER (ORDER BY x) FROM d",
			} {
				p, err := buildSingleStmt(mock, t, query)
				require.NoError(t, err)
				requireSingleWindowOrderKeyType(t, p, tc.typ)
			}
		})
	}
}
