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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestEnumLikeRespectsBinaryOperands(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  uint32
	}{
		{"select e like 'l%' from enum_order_t", types.EnumCollationGeneralCI},
		{"select e like binary 'l%' from enum_order_t", uint32(types.CharsetBinary)},
		{"select e like cast('l%' as binary) from enum_order_t", uint32(types.CharsetBinary)},
		{"select e like 'l#_%' escape binary '#' from enum_order_t", types.EnumCollationGeneralCI},
	} {
		t.Run(tc.query, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock()
			mock.ctxt.tables["enum_order_t"].Cols[1].Typ.EnumCollation = types.EnumCollationGeneralCI
			p, err := runOneStmt(mock, t, tc.query)
			require.NoError(t, err)
			var found []*planpb.Expr
			for _, n := range p.GetQuery().Nodes {
				for _, expr := range n.ProjectList {
					walkPlanExpr(expr, func(e *planpb.Expr) {
						if f := e.GetF(); f != nil && f.Func != nil && f.Func.ObjName == "like" {
							found = append(found, e)
						}
					})
				}
			}
			require.Len(t, found, 1)
			require.Equal(t, tc.want, found[0].GetF().Args[0].Typ.EnumEncoding)
		})
	}
}

func TestEnumInUsesBinaryCollationForTheWholeList(t *testing.T) {
	for _, query := range []string{
		"select e in (binary 'none', 'LOW') from enum_order_t",
		"select e not in ('LOW', binary 'none') from enum_order_t",
		"select e in (binary 'none', 'LOW', 1) from enum_order_t",
	} {
		t.Run(query, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock()
			mock.ctxt.tables["enum_order_t"].Cols[1].Typ.EnumCollation = types.EnumCollationGeneralCI
			p, err := runOneStmt(mock, t, query)
			require.NoError(t, err)
			require.Empty(t, groupedNumericFunctions(p, "_enum_general_ci_key"))
		})
	}
}
