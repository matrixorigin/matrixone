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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

func TestShowMetaResultColumns(t *testing.T) {
	engines := []string{"Engine", "Support", "Comment", "Transactions", "XA", "Savepoints"}
	for _, tc := range []struct {
		sql     string
		columns []string
	}{
		{"show engines", engines},
		{"show storage engines", engines},
		{"show privileges", []string{"Privilege", "Context", "Comment"}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			ctx := NewMockOptimizer(false).CurrentContext()
			stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			cols := GetResultColumnsFromPlan(p)
			require.Len(t, cols, len(tc.columns))
			for i, col := range cols {
				require.Equal(t, tc.columns[i], col.Name)
				require.Equal(t, types.T_varchar, types.T(col.Typ.Id), col.Name)
			}

			// Static metadata must not consult the caller's catalog or grants.
			for _, node := range p.GetQuery().Nodes {
				require.NotEqual(t, plan.Node_TABLE_SCAN, node.NodeType)
			}
		})
	}
}

func TestShowMetaPrepareProcedureNoDatabase(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	ctx.SetDefaultDatabase("")
	for _, tc := range []struct {
		name      string
		missingDB bool
	}{
		{"p", true},
		{"d.p", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), "prepare ps from 'show create procedure "+tc.name+"'", 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
			if tc.missingDB {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB), "got %v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, plan.DataDefinition_SHOW_TARGET, p.GetDcl().GetPrepare().GetPlan().GetDdl().GetDdlType())
		})
	}
}
