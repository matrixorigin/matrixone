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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestShowCreateMaterializedViewUsesPersistedDefinition(t *testing.T) {
	for _, sql := range []string{
		"show create table mv_show",
		"show create view mv_show",
	} {
		t.Run(sql, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			def, definition := testMaterializedViewTable(t, "mv_show")
			finalizeTestMaterializedView(t, def, 200)
			mock.ctxt.tables[def.Name] = def
			mock.ctxt.objects[def.Name] = &plan.ObjectRef{
				SchemaName: "tpch",
				ObjName:    def.Name,
				Db:         int64(def.DbId),
				Schema:     int64(def.DbId),
				Obj:        int64(def.TblId),
			}

			p, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			require.True(t, queryContainsStringLiteral(p.GetQuery(), definition.CreateSQL))
			target := showPrepareTargetDependency(t, p, def.Name)
			require.Equal(t, int64(def.TblId), target.GetObj())
		})
	}
}
