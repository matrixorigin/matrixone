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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestLegacyInsertEnumNumericProjection(t *testing.T) {
	for _, tc := range []struct {
		name, source string
		want         types.T
	}{
		{"enum", "select e,e from enum_order_t", types.T_enum},
		{"text expression", "select concat(e,''),e from enum_order_t", types.T_varchar},
		{"union", "select e,e from (select e from enum_order_t union all select e from enum_order_t) q", types.T_varchar},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock()
			stmt, err := mysql.ParseOne(mock.CurrentContext().GetContext(), "insert into target(n,s) "+tc.source, 1)
			require.NoError(t, err)
			defer stmt.Free()
			table := &planpb.TableDef{
				Name: "target", TableType: catalog.SystemExternalRel,
				Cols: []*planpb.ColDef{
					{Name: "n", Typ: planpb.Type{Id: int32(types.T_float64)}},
					{Name: "s", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 64}},
				},
			}
			builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
			bindCtx := NewBindContext(builder, nil)
			info := &dmlSelectInfo{tblInfo: &dmlTableInfo{
				tableDefs: []*planpb.TableDef{table},
				objRef:    []*planpb.ObjectRef{{ObjName: "target"}},
			}}
			_, _, _, err = initInsertStmt(builder, bindCtx, stmt.(*tree.Insert), info)
			require.NoError(t, err)
			project := builder.qry.Nodes[info.rootId].ProjectList
			require.Len(t, project, 2)
			cast := project[0].GetF()
			require.NotNil(t, cast)
			require.Equal(t, int32(tc.want), cast.Args[0].Typ.Id)
			require.Equal(t, int32(types.T_varchar), project[1].Typ.Id)
		})
	}
}
