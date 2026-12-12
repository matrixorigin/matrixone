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

func TestUpdateChangeCountProjection(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	// Repeated target roles resolve each assignment through the catalog's
	// name map. The TPCH mock supplies only the ordered column definitions.
	nation := ctx.tables["nation"]
	nation.Name2ColIndex = make(map[string]int32, len(nation.Cols))
	for i, col := range nation.Cols {
		nation.Name2ColIndex[col.Name] = int32(i)
	}
	for sql, wantOwners := range map[string]int{
		"update nation n join region r on n.n_regionkey=r.r_regionkey set r.r_name=r.r_name":                             1,
		"update nation x join nation y on x.n_nationkey=y.n_nationkey set x.n_regionkey=x.n_regionkey,y.n_name=y.n_name": 1,
		"update nation set n_name='X',n_regionkey=7 where n_nationkey=1":                                                 1,
		"update nation set n_regionkey=n_regionkey":                                                                      1,
		"update nation n join region r on n.n_regionkey=r.r_regionkey set n.n_name=n.n_name,r.r_name=r.r_name":           2,
		"update nation n left join region r on n.n_regionkey=r.r_regionkey set n.n_name='X',r.r_name=r.r_name":           2,
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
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
			require.Equal(t, wantOwners, owners)
		})
	}
}

func TestImplicitOnUpdateUsesStoredChange(t *testing.T) {
	mock := NewMockOptimizer(true)
	setMockOnUpdateExpr(t, mock, "emp", "job", "automatic")
	for _, sql := range []string{"update emp set comm=comm", "update emp set comm=1"} {
		p, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		guarded := false
		for _, node := range p.GetQuery().Nodes {
			for _, expr := range node.ProjectList {
				if exprContainsStringLiteral(expr, "automatic") && exprContainsFuncName(expr, "if") && exprContainsFuncName(expr, "<=>") {
					guarded = true
				}
			}
		}
		require.True(t, guarded, sql)
	}
}

func TestDMLSourceCountBeforeDedup(t *testing.T) {
	for _, sql := range []string{
		"insert ignore into nation select * from nation",
		"replace into nation select * from nation",
	} {
		mock := NewMockOptimizer(true)
		p, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		seen := map[int32]bool{}
		owners := 0
		var visit func(int32)
		visit = func(id int32) {
			if seen[id] {
				return
			}
			seen[id] = true
			n := p.GetQuery().Nodes[id]
			if n.NodeType == planpb.Node_PROJECT && n.UpdateCountCtx != nil {
				require.Equal(t, CountSourceRows, n.UpdateCountCtx.Column)
				owners++
			}
			for _, child := range n.Children {
				visit(child)
			}
		}
		for _, root := range p.GetQuery().Steps {
			visit(root)
		}
		require.Equal(t, 1, owners, sql)
	}
}
