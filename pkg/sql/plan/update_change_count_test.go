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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

type clientUpdateContext struct{ CompilerContext }

func (clientUpdateContext) ClientUpdateCounts() bool { return true }

func TestUpdateChangeCountProjection(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	for _, sql := range []string{
		"update nation set n_name='X',n_regionkey=7 where n_nationkey=1",
		"update nation set n_regionkey=n_regionkey",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(clientUpdateContext{ctx}, stmt, false)
			require.NoError(t, err)
			owners := 0
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType != planpb.Node_LOCK_OP || node.UpdateCountCtx == nil {
					continue
				}
				owners++
				col := int(node.UpdateCountCtx.Column)
				require.Less(t, col, len(node.ProjectList))
				require.Equal(t, int32(types.T_uint64), node.ProjectList[col].Typ.Id)
			}
			require.Equal(t, 1, owners)
		})
	}
}

func TestInternalUpdateKeepsMatchedCount(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, "update nation set n_regionkey=n_regionkey", 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == planpb.Node_LOCK_OP {
			require.Nil(t, node.UpdateCountCtx)
		}
	}
}

func TestUpdateChangeCountGeometry(t *testing.T) {
	for _, typ := range []types.T{types.T_geometry, types.T_geometry32} {
		t.Run(typ.String(), func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			for _, col := range ctx.tables["nation"].Cols {
				if col.Name == "n_comment" {
					col.Typ = makeSimplePlan2Type(typ)
				}
			}
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL,
				"update nation set n_comment=st_geomfromtext('POINT(1 2)') where n_nationkey=1", 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(clientUpdateContext{ctx}, stmt, false)
			require.NoError(t, err)
			owners := 0
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == planpb.Node_LOCK_OP && node.UpdateCountCtx != nil {
					owners++
				}
			}
			require.Equal(t, 1, owners)
		})
	}
}
