// Copyright 2021 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/stretchr/testify/require"
)

func TestReplaceConflictLookupUsesEquiJoins(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		wantUnion bool
	}{
		{
			name:      "primary and unique keys",
			sql:       "REPLACE INTO dept VALUES (1, 'Sales', 'NY')",
			wantUnion: true,
		},
		{
			name:      "primary and composite unique keys",
			sql:       "REPLACE INTO dept_composite_uk VALUES (1, 'Sales', 'NY')",
			wantUnion: true,
		},
		{
			name:      "single unique key on heap",
			sql:       "REPLACE INTO fake_pk_t VALUES (1, 'first'), (1, 'last')",
			wantUnion: false,
		},
		{
			name:      "primary key with inactive composite unique key",
			sql:       "REPLACE INTO dept_composite_uk VALUES (1, 'first', NULL), (1, 'last', NULL)",
			wantUnion: false,
		},
		{
			name:      "primary key only",
			sql:       "REPLACE INTO self_ref VALUES (1, NULL, 'root')",
			wantUnion: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)

			requireReplaceConflictLookupPlan(t, logicPlan.GetQuery(), test.wantUnion)
		})
	}
}

func requireReplaceConflictLookupPlan(t *testing.T, query *planpb.Query, wantBranchMerge bool) {
	t.Helper()
	require.NotNil(t, query)
	var semi, validation int
	for _, node := range query.Nodes {
		require.NotEqual(t, planpb.Node_UNION, node.NodeType,
			"victims must not depend on DISTINCT over source/old row pairs")
		if node.NodeType != planpb.Node_JOIN {
			continue
		}
		switch node.JoinType {
		case planpb.Node_SEMI:
			semi++
			require.Len(t, node.OnList, 1)
			require.Equal(t, "=", node.OnList[0].GetF().GetFunc().GetObjName())
		case planpb.Node_DEDUP:
			validation++
			ctx := node.GetDedupJoinCtx()
			require.Equal(t, !wantBranchMerge, ctx.GetDedupBuildKeepLast())
			if len(ctx.GetOldColCaptureList()) == 0 {
				require.Len(t, ctx.GetOldColList(), 1, "release the old key without retaining a delete for discarded inputs")
			}
		case planpb.Node_MARK:
			t.Fatal("a victim lookup must not turn into a correlated MARK join")
		}
		for _, condition := range node.OnList {
			require.False(t, expressionContainsFunction(condition, "or"),
				"REPLACE conflict lookup must not contain an OR join predicate")
		}
	}
	require.Positive(t, validation)
	if wantBranchMerge {
		require.GreaterOrEqual(t, semi, 2, "index and base row membership must each be checked once")
	} else {
		require.Zero(t, semi)
	}
}

func TestReplaceOwnersUseAllKeysOnlyForBatches(t *testing.T) {
	for _, tc := range []struct {
		sql      string
		wantKeys int
	}{
		{"replace into dept values (1,'a','x')", 0},
		{"replace into dept values (1,'a','x'),(2,'a','y'),(2,'b','z')", 2},
		{"replace into dept_composite_uk values (1,'a','x'),(2,'a','x'),(2,'a','y')", 2},
		{"replace into self_ref values (1,null,'a'),(1,null,'b')", 0},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			var ordinals, owners int
			for _, node := range p.GetQuery().Nodes {
				for _, spec := range node.WinSpecList {
					if spec.GetW().GetName() == "row_number" {
						ordinals++
					}
				}
				for _, agg := range node.AggList {
					if agg.GetF().GetFunc().GetObjName() == "max" {
						require.Len(t, node.GroupBy, 1)
						owners++
					}
				}
			}
			require.Equal(t, tc.wantKeys, owners)
			if tc.wantKeys > 0 {
				require.Equal(t, 1, ordinals)
			} else {
				require.Zero(t, ordinals)
			}
		})
	}
}

// A streaming input must be drained by the hash build while the other
// reader produces keys. Probing it would wait on the counts it feeds.
func TestReplacePayloadStaysOutOfKeyReplay(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t,
		"replace into dept values (1,'a','x'), (2,'a','y'), (2,'b','z')")
	require.NoError(t, err)
	q := p.GetQuery()
	var replays, builds, actionJoins int
	for _, n := range q.Nodes {
		if n.NodeType == planpb.Node_SINK && n.ExtraOptions == materialized.CTESinkOption {
			replays++
			require.Len(t, n.ProjectList, 3, "two keys and source position")
		}
		if n.NodeType != planpb.Node_JOIN {
			continue
		}
		switch n.JoinType {
		case planpb.Node_RIGHT:
			build := q.Nodes[n.Children[1]]
			if build.NodeType == planpb.Node_SINK_SCAN {
				require.True(t, n.IsRightJoin)
				require.Len(t, build.SourceStep, 1)
				input := q.Nodes[q.Steps[build.SourceStep[0]]]
				require.Empty(t, input.ExtraOptions)
				require.Len(t, input.ProjectList, 5, "three base columns, the encoded index key and source position")
				builds++
			}
		case planpb.Node_OUTER:
			actionJoins++
			require.Len(t, n.OnList, 1)
			require.Equal(t, "=", n.OnList[0].GetF().GetFunc().GetObjName())
		}
	}
	require.Equal(t, 1, replays)
	require.Equal(t, 1, builds)
	require.Equal(t, 1, actionJoins)
}

func TestReplacePKDeterminesRoute(t *testing.T) {
	integer := planpb.Type{Id: int32(types.T_int32)}
	table := &TableDef{
		Cols: []*ColDef{{Name: "g", Typ: integer}, {Name: "p", Typ: integer}, {Name: "i", Typ: integer}},
		Pkey: &planpb.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"i", "g"}},
	}
	require.True(t, replacePKDeterminesRoute(table, nil))
	require.True(t, replacePKDeterminesRoute(table, []int32{0}))
	require.True(t, replacePKDeterminesRoute(table, []int32{0, 2}))
	require.False(t, replacePKDeterminesRoute(table, []int32{0, 1}))
	table.Cols[0].Typ.Id = int32(types.T_float64)
	require.False(t, replacePKDeterminesRoute(table, []int32{0}), "SQL equality can collapse signed zeros")
	table.Pkey.Names = nil
	require.False(t, replacePKDeterminesRoute(table, []int32{2}), "missing composite key metadata")
}

func expressionContainsFunction(expr *planpb.Expr, name string) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if fn.Func != nil && fn.Func.ObjName == name {
		return true
	}
	for _, arg := range fn.Args {
		if expressionContainsFunction(arg, name) {
			return true
		}
	}
	return false
}
