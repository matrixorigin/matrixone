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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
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
			logicPlan := mustPlanSQL(t, test.sql)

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

func TestReplaceSpillableOwnersUseAllKeysOnlyForBatches(t *testing.T) {
	for _, tc := range []struct {
		sql       string
		wantKeys  int
		wantInput int
	}{
		{"replace into dept values (1,'a','x')", 0, 0},
		{"replace into dept values (1,'a','x'),(2,'a','y'),(2,'b','z')", 2, 0},
		{"replace into dept_composite_uk values (1,'a','x'),(2,'a','x'),(2,'a','y')", 2, 0},
		// The self-FK input is independent of arbitration among keys.
		{"replace into self_ref values (1,null,'a')", 0, 1},
		{"replace into self_ref values (1,null,'a'),(1,null,'b')", 0, 1},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			mock := newTestOptimizer(t)
			defaults := newTestCompiler(t, true)
			mock.ctxt.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				if name == "agg_spill_mem" {
					return int64(1 << 20), nil
				}
				return defaults.ResolveVariable(name, system, global)
			}
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			var ordinals, owners, inputs, counters int
			for _, node := range p.GetQuery().Nodes {
				if node.ExtraOptions == ReplaceWinnersOption {
					require.True(t, node.FilterIsBarrier)
					counters++
				}
				if node.ExtraOptions == ReplaceFKInput {
					require.Equal(t, planpb.Node_SINK, node.NodeType)
					inputs++
				}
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
			require.Equal(t, tc.wantInput, inputs)
			if tc.wantKeys > 0 {
				require.Equal(t, 1, counters)
			} else {
				require.Zero(t, counters)
			}
			if tc.wantKeys > 0 {
				require.Equal(t, 1, ordinals)
			} else {
				require.Zero(t, ordinals)
			}
		})
	}
}

// A streaming input must be drained by the hash build while the other
// reader produces keys. Probing it would wait on the winners it feeds.
func TestReplacePayloadStaysOutOfKeyReplay(t *testing.T) {
	p, err := runOneStmt(newTestOptimizer(t), t,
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
		case planpb.Node_SEMI:
			if q.Nodes[n.Children[0]].ExtraOptions != ReplaceWinnerScan {
				continue
			}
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

type replacePartitionCatalog struct {
	partitionservice.PartitionStorage
	meta partition.PartitionMetadata
}

func (s replacePartitionCatalog) GetMetadata(_ context.Context, id uint64, _ client.TxnOperator) (partition.PartitionMetadata, bool, error) {
	return s.meta, id == s.meta.TableID, nil
}

func TestReplaceTemporalInputValidation(t *testing.T) {
	const batch = "replace into dept select deptno, dname, loc from dept order by deptno"
	for _, tc := range []struct {
		name string
		typ  types.T
		sql  string
		want int
	}{
		{"date", types.T_date, batch, 1},
		{"datetime", types.T_datetime, batch, 1},
		{"timestamp", types.T_timestamp, batch, 1},
		{"time", types.T_time, batch, 0},
		{"year", types.T_year, batch, 0},
		{"integer", types.T_int32, batch, 0},
		{"single row", types.T_date, "replace into dept values (1, 'a', '2026-01-01')", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newTestOptimizer(t)
			table := mock.ctxt.tables["dept"]
			table.Indexes = nil // A primary key alone can displace an input.
			table.Cols[2].Typ = planpb.Type{Id: int32(tc.typ)}
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			var checks int
			for _, n := range p.GetQuery().Nodes {
				if n.NodeType == planpb.Node_PRE_INSERT {
					require.NotEqual(t, ValidatePartitionOption, n.ExtraOptions)
					checks++
				}
			}
			require.Equal(t, tc.want, checks)
		})
	}
}

func TestReplacePartitionMetadataUnavailable(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.Base.PartitionService = partitionservice.DisabledService
	mock := NewMockOptimizer(proc)
	mock.ctxt.tables["dept"].FeatureFlag |= features.Partitioned
	_, err := runOneStmt(mock, t, "replace into dept values (1,'a','x'),(2,'a','y')")
	require.ErrorContains(t, err, "partition metadata storage is unavailable")
}

func TestReplacePartitionRouting(t *testing.T) {
	for _, tc := range []struct {
		table, sql string
		columns    []int32
		move       bool
	}{
		{"dept", "replace into dept values (1,null,'A'),(1,null,'B')", []int32{2}, true},
		{"dept", "replace into dept values (1,null,'A')", []int32{0}, false},
		{"fake_pk_t", "replace into fake_pk_t values (1,'A'),(1,'B')", []int32{1}, true},
		{"fake_pk_comp", "replace into fake_pk_comp values (1,2,'A')", []int32{0, 1}, false},
		{"fake_pk_t", "replace into fake_pk_t values (7,'A')", []int32{0}, false},
		{"fake_pk_t", "replace into fake_pk_t values (null,'A')", []int32{1}, false},
		{"dept_composite_uk", "replace into dept_composite_uk values (1,null,'A')", []int32{0, 2}, true},
		{"dept", "replace into dept values (1,'x','A'),(1,'y','B')", []int32{2}, false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			mock := NewMockOptimizer(proc)
			table := mock.ctxt.tables[tc.table]
			table.FeatureFlag |= features.Partitioned
			table.Partition = &planpb.Partition{}
			for _, pos := range tc.columns {
				table.Partition.PartitionDefs = append(table.Partition.PartitionDefs, &planpb.PartitionDef{
					Def: GetColExpr(table.Cols[pos].Typ, 0, pos),
				})
			}
			method := partition.PartitionMethod_List
			if len(tc.columns) > 1 {
				method = partition.PartitionMethod_Key
			}
			proc.Base.PartitionService = partitionservice.NewService(partitionservice.Config{}, replacePartitionCatalog{
				meta: partition.PartitionMetadata{
					TableID: table.TblId, Method: method, Partitions: []partition.Partition{{Name: "p0"}},
				},
			})
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			var main *planpb.UpdateCtx
			for _, n := range p.GetQuery().Nodes {
				if n.NodeType == planpb.Node_MULTI_UPDATE && len(n.UpdateCtxList) > 0 && n.UpdateCtxList[0].TableDef.Name == tc.table {
					main = n.UpdateCtxList[0]
				}
			}
			require.NotNil(t, main)
			width := len(tc.columns)
			route := main.PartitionCols
			if tc.move || width > 1 {
				require.Len(t, route, 2*width)
				if tc.move {
					require.NotEqual(t, route[:width], route[width:])
					for i, pos := range tc.columns {
						require.Equal(t, main.InsertCols[pos], route[width+i])
					}
				} else {
					require.Equal(t, route[:width], route[width:])
					for i, pos := range tc.columns {
						require.Equal(t, main.InsertCols[pos], route[i])
					}
				}
			} else {
				require.Len(t, route, 1)
			}
		})
	}
}

func TestReplacePKDeterminesRoute(t *testing.T) {
	pk := replaceConflictKey{index: -1}
	integer := planpb.Type{Id: int32(types.T_int32)}
	table := &TableDef{
		Cols: []*ColDef{{Name: "g", Typ: integer}, {Name: "p", Typ: integer}, {Name: "i", Typ: integer}},
		Pkey: &planpb.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"i", "g"}},
	}
	require.True(t, pk.determinesRoute(table, nil))
	require.True(t, pk.determinesRoute(table, []int32{0}))
	require.True(t, pk.determinesRoute(table, []int32{0, 2}))
	require.False(t, pk.determinesRoute(table, []int32{0, 1}))
	table.Cols[0].Typ.Id = int32(types.T_float64)
	require.False(t, pk.determinesRoute(table, []int32{0}), "SQL equality can collapse signed zeros")
	table.Pkey.Names = nil
	require.False(t, pk.determinesRoute(table, []int32{2}), "missing composite key metadata")
}

func TestReplaceUniqueKeyDeterminesRoute(t *testing.T) {
	key := replaceConflictKey{index: 0}
	col := &ColDef{Name: "code", Typ: planpb.Type{Id: int32(types.T_varchar)}, Default: &planpb.Default{NullAbility: true}}
	idx := &planpb.IndexDef{Unique: true, TableExist: true, IndexTableName: "uk_code", Parts: []string{"code"}}
	table := &TableDef{Cols: []*ColDef{col}, Indexes: []*planpb.IndexDef{idx}}
	require.True(t, key.determinesRoute(table, []int32{0}), "a NULL unique key cannot match a victim")
	idx.IndexAlgoParams = `{"prefix_lengths":"code:2"}`
	require.False(t, key.determinesRoute(table, []int32{0}), "matching prefixes do not determine the full route")
	idx.IndexAlgoParams = ""
	idx.TableExist = false
	require.False(t, key.determinesRoute(table, []int32{0}), "incomplete index metadata")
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

func TestReplaceCheckedInputKeepsKeysAndOrdinal(t *testing.T) {
	mock := newTestOptimizer(t)
	addPositiveCheck(t, mock, "dept", "deptno")
	p, err := runOneStmt(mock, t, "replace into dept values (1,'a','x'),(2,'a','y'),(2,'b','z')")
	require.NoError(t, err)
	q := p.GetQuery()
	var checked bool
	for _, n := range q.Nodes {
		if n.NodeType != planpb.Node_SINK {
			continue
		}
		child := q.Nodes[n.Children[0]]
		for child.NodeType == planpb.Node_PROJECT {
			child = q.Nodes[child.Children[0]]
		}
		if child.NodeType != planpb.Node_ASSERT {
			continue
		}
		checked = true
		// The assertion reads just deptno. The sink still has to publish
		// three columns, the encoded key and the ordinal independently.
		require.Len(t, n.ProjectList, 5)
		for i, e := range n.ProjectList {
			require.NotNil(t, e.GetCol())
			require.Equal(t, int32(i), e.GetCol().ColPos)
		}
	}
	require.True(t, checked)
}
