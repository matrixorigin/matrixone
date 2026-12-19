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

package explain

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	planpkg "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func sqlJSONTestVarcharColumn(name string) *plan.ColDef {
	return &plan.ColDef{
		Name:       name,
		OriginName: name,
		Typ:        plan.Type{Id: int32(types.T_varchar), Width: 50},
	}
}

func sqlJSONTestString(value string) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_Sval{Sval: value},
		}},
	}
}

func sqlJSONTestFuncExpr(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
	t.Helper()
	var fid int32
	switch name {
	case "=":
		fid = function.EQUAL
	case ">":
		fid = function.GREAT_THAN
	case "in":
		fid = function.IN
	case "and":
		fid = function.AND
	case "prefix_eq":
		fid = function.PREFIX_EQ
	case "prefix_in":
		fid = function.PREFIX_IN
	case "serial_full":
		fid = function.SERIAL_FULL
	default:
		t.Fatalf("unsupported test function %q", name)
	}
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0), ObjName: name},
			Args: args,
		}},
	}
}

func TestBuildSQLJSONPlanQueryBlockIndexAndKeyMetadata(t *testing.T) {
	const (
		uniqueIdxTable = "__mo_index_unique_0193c536-0001-7000-8000-000000000001"
		secIdxTable    = "__mo_index_secondary_0193c536-0001-7000-8000-000000000002"
	)

	makeBaseTableDef := func() *plan.TableDef {
		return &plan.TableDef{
			DbName: "appdb",
			Name:   "t",
			Cols: []*plan.ColDef{
				sqlJSONTestColumn("id"),
				sqlJSONTestVarcharColumn("email"),
				sqlJSONTestVarcharColumn("label"),
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: "id",
				Names:       []string{"id"},
			},
			Indexes: []*plan.IndexDef{
				{
					IndexName:      "uq_email",
					TableExist:     true,
					Unique:         true,
					Parts:          []string{"email"},
					IndexTableName: uniqueIdxTable,
				},
				{
					IndexName:      "idx_label",
					TableExist:     true,
					Unique:         false,
					Parts:          []string{"label", catalog.AliasPrefix + "id"},
					IndexTableName: secIdxTable,
				},
			},
		}
	}

	makeIndexTableDef := func(tableName string) *plan.TableDef {
		return &plan.TableDef{
			DbName: "appdb",
			Name:   tableName,
			Cols: []*plan.ColDef{
				sqlJSONTestVarcharColumn(catalog.IndexTableIndexColName),
				sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
			},
		}
	}

	t.Run("covering unique index scan reports user table and logical key", func(t *testing.T) {
		query := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0},
			Nodes: []*plan.Node{
				{
					NodeId:   0,
					NodeType: plan.Node_PROJECT,
					Children: []int32{1},
				},
				{
					NodeId:       1,
					NodeType:     plan.Node_TABLE_SCAN,
					ObjRef:       &plan.ObjectRef{SchemaName: "appdb", ObjName: uniqueIdxTable},
					ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:     makeIndexTableDef(uniqueIdxTable),
					IndexScanInfo: plan.IndexScanInfo{
						IsIndexScan:    true,
						IndexName:      "uq_email",
						BelongToTable:  "t",
						Parts:          []string{"email"},
						IsUnique:       true,
						IndexTableName: uniqueIdxTable,
					},
					FilterList: []*plan.Expr{
						sqlJSONTestFuncExpr(t, "=",
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: catalog.IndexTableIndexColName}}},
							sqlJSONTestString("a@x"),
						),
					},
				},
			},
		}

		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		require.NotContains(t, string(data), "__mo_index_unique_")

		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.NotNil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		require.Equal(t, "t", decoded.QueryBlock.Table.TableName)
		require.Equal(t, "uq_email", decoded.QueryBlock.Table.Key)
		require.Equal(t, "const", decoded.QueryBlock.Table.AccessType)
		require.Equal(t, []string{"uq_email"}, decoded.QueryBlock.Table.PossibleKeys)
		require.Equal(t, IndexTableScan, decoded.MatrixOne.Nodes[1].Operator)
		require.Equal(t, "t.uq_email", decoded.MatrixOne.Nodes[1].TableName)
	})

	t.Run("non-covering Node_INDEX back-lookup join folds into single table with key", func(t *testing.T) {
		query := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0},
			Nodes: []*plan.Node{
				{
					NodeId:   0,
					NodeType: plan.Node_JOIN,
					JoinType: plan.Node_INDEX,
					Children: []int32{1, 2},
				},
				{
					NodeId:      1,
					NodeType:    plan.Node_TABLE_SCAN,
					ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:    makeBaseTableDef(),
					BindingTags: []int32{10},
					FilterList: []*plan.Expr{
						sqlJSONTestFuncExpr(t, "=",
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 10, ColPos: 1, Name: "t.email"}}},
							sqlJSONTestString("a@x"),
						),
					},
				},
				{
					NodeId:       2,
					NodeType:     plan.Node_TABLE_SCAN,
					ObjRef:       &plan.ObjectRef{SchemaName: "appdb", ObjName: uniqueIdxTable},
					ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:     makeIndexTableDef(uniqueIdxTable),
					BindingTags:  []int32{11},
					IndexScanInfo: plan.IndexScanInfo{
						IsIndexScan:    true,
						IndexName:      "uq_email",
						BelongToTable:  "t",
						Parts:          []string{"email"},
						IsUnique:       true,
						IndexTableName: uniqueIdxTable,
					},
					FilterList: []*plan.Expr{
						sqlJSONTestFuncExpr(t, "=",
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 11, ColPos: 0, Name: catalog.IndexTableIndexColName}}},
							sqlJSONTestString("a@x"),
						),
					},
				},
			},
		}

		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		require.NotContains(t, string(data), "__mo_index_unique_")

		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.NotNil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		require.Equal(t, "t", decoded.QueryBlock.Table.TableName)
		require.Equal(t, "uq_email", decoded.QueryBlock.Table.Key)
		require.Equal(t, "const", decoded.QueryBlock.Table.AccessType)
		require.Equal(t, []string{"uq_email"}, decoded.QueryBlock.Table.PossibleKeys)
		require.Contains(t, decoded.QueryBlock.Table.AttachedCondition, "t.email = 'a@x'")
	})

	t.Run("secondary index prefix_eq reports ref access type", func(t *testing.T) {
		query := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0},
			Nodes: []*plan.Node{
				{
					NodeId:   0,
					NodeType: plan.Node_JOIN,
					JoinType: plan.Node_INDEX,
					Children: []int32{1, 2},
				},
				{
					NodeId:      1,
					NodeType:    plan.Node_TABLE_SCAN,
					ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:    makeBaseTableDef(),
					BindingTags: []int32{10},
				},
				{
					NodeId:       2,
					NodeType:     plan.Node_TABLE_SCAN,
					ObjRef:       &plan.ObjectRef{SchemaName: "appdb", ObjName: secIdxTable},
					ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:     makeIndexTableDef(secIdxTable),
					BindingTags:  []int32{11},
					IndexScanInfo: plan.IndexScanInfo{
						IsIndexScan:    true,
						IndexName:      "idx_label",
						BelongToTable:  "t",
						Parts:          []string{"label", catalog.AliasPrefix + "id"},
						IsUnique:       false,
						IndexTableName: secIdxTable,
					},
					FilterList: []*plan.Expr{
						sqlJSONTestFuncExpr(t, "prefix_eq",
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 11, ColPos: 0, Name: catalog.IndexTableIndexColName}}},
							sqlJSONTestFuncExpr(t, "serial_full", sqlJSONTestString("draft")),
						),
					},
				},
			},
		}

		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		require.NotContains(t, string(data), "__mo_index_secondary_")

		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.NotNil(t, decoded.QueryBlock.Table)
		require.Equal(t, "t", decoded.QueryBlock.Table.TableName)
		require.Equal(t, "idx_label", decoded.QueryBlock.Table.Key)
		require.Equal(t, "ref", decoded.QueryBlock.Table.AccessType)
		require.Equal(t, []string{"idx_label"}, decoded.QueryBlock.Table.PossibleKeys)
	})

	t.Run("primary key equality and range lookups report PRIMARY", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			op         string
			wantAccess string
		}{
			{"pk equality", "=", "const"},
			{"pk range", ">", "range"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				query := &plan.Query{
					StmtType: plan.Query_SELECT,
					Steps:    []int32{0},
					Nodes: []*plan.Node{{
						NodeId:   0,
						NodeType: plan.Node_TABLE_SCAN,
						ObjRef:   &plan.ObjectRef{SchemaName: "appdb", ObjName: "t"},
						TableDef: makeBaseTableDef(),
						FilterList: []*plan.Expr{
							sqlJSONTestFuncExpr(t, tc.op,
								&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: "t.id"}}},
								sqlJSONTestInt32(1),
							),
						},
					}},
				}

				data, err := BuildSQLJSONPlan(context.Background(), query)
				require.NoError(t, err)
				var decoded sqlJSONPlan
				require.NoError(t, json.Unmarshal(data, &decoded))
				require.NotNil(t, decoded.QueryBlock.Table)
				require.Equal(t, "t", decoded.QueryBlock.Table.TableName)
				require.Equal(t, "PRIMARY", decoded.QueryBlock.Table.Key)
				require.Equal(t, tc.wantAccess, decoded.QueryBlock.Table.AccessType)
				require.Equal(t, []string{"PRIMARY"}, decoded.QueryBlock.Table.PossibleKeys)
			})
		}
	})

	t.Run("fake primary key does not report PRIMARY", func(t *testing.T) {
		tbl := &plan.TableDef{
			DbName: "appdb",
			Name:   "no_pk",
			Cols: []*plan.ColDef{
				sqlJSONTestColumn("a"),
				sqlJSONTestColumn(catalog.FakePrimaryKeyColName),
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.FakePrimaryKeyColName,
				Names:       []string{catalog.FakePrimaryKeyColName},
			},
		}
		query := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0},
			Nodes: []*plan.Node{{
				NodeId:   0,
				NodeType: plan.Node_TABLE_SCAN,
				ObjRef:   &plan.ObjectRef{SchemaName: "appdb", ObjName: "no_pk"},
				TableDef: tbl,
			}},
		}
		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.NotNil(t, decoded.QueryBlock.Table)
		require.Equal(t, "no_pk", decoded.QueryBlock.Table.TableName)
		require.Empty(t, decoded.QueryBlock.Table.Key)
		require.Equal(t, "ALL", decoded.QueryBlock.Table.AccessType)
	})

	t.Run("multi-table join emits nested_loop and folds inner Node_INDEX join", func(t *testing.T) {
		query := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0},
			Nodes: []*plan.Node{
				{
					NodeId:   0,
					NodeType: plan.Node_JOIN,
					JoinType: plan.Node_INNER,
					Children: []int32{1, 4},
					OnList: []*plan.Expr{
						sqlJSONTestFuncExpr(t, "=",
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 10, ColPos: 0, Name: "a.id"}}},
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 20, ColPos: 0, Name: "b.id"}}},
						),
					},
				},
				{
					NodeId:   1,
					NodeType: plan.Node_JOIN,
					JoinType: plan.Node_INDEX,
					Children: []int32{2, 3},
				},
				{
					NodeId:      2,
					NodeType:    plan.Node_TABLE_SCAN,
					ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:    makeBaseTableDef(),
					BindingTags: []int32{10},
					ProjectList: []*plan.Expr{
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 10, ColPos: 0, Name: "a.id"}}},
					},
				},
				{
					NodeId:       3,
					NodeType:     plan.Node_TABLE_SCAN,
					ObjRef:       &plan.ObjectRef{SchemaName: "appdb", ObjName: uniqueIdxTable},
					ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:     makeIndexTableDef(uniqueIdxTable),
					BindingTags:  []int32{11},
					IndexScanInfo: plan.IndexScanInfo{
						IsIndexScan:    true,
						IndexName:      "uq_email",
						BelongToTable:  "t",
						Parts:          []string{"email"},
						IsUnique:       true,
						IndexTableName: uniqueIdxTable,
					},
					FilterList: []*plan.Expr{
						sqlJSONTestFuncExpr(t, "=",
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 11, ColPos: 0, Name: catalog.IndexTableIndexColName}}},
							sqlJSONTestString("a@x"),
						),
					},
				},
				{
					NodeId:      4,
					NodeType:    plan.Node_TABLE_SCAN,
					ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:    makeBaseTableDef(),
					BindingTags: []int32{20},
					ProjectList: []*plan.Expr{
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 20, ColPos: 0, Name: "b.id"}}},
					},
				},
			},
		}

		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		require.NotContains(t, string(data), "__mo_index_unique_")

		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.Nil(t, decoded.QueryBlock.Table)
		require.Len(t, decoded.QueryBlock.NestedLoop, 2)
		require.Equal(t, "a", decoded.QueryBlock.NestedLoop[0].Table.TableName)
		require.Equal(t, "uq_email", decoded.QueryBlock.NestedLoop[0].Table.Key)
		require.Equal(t, "const", decoded.QueryBlock.NestedLoop[0].Table.AccessType)
		require.Equal(t, "b", decoded.QueryBlock.NestedLoop[1].Table.TableName)
		require.Equal(t, "PRIMARY", decoded.QueryBlock.NestedLoop[1].Table.Key)
		require.Equal(t, "eq_ref", decoded.QueryBlock.NestedLoop[1].Table.AccessType)
	})

	t.Run("union does not emit synthetic nested_loop", func(t *testing.T) {
		query := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0},
			Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_UNION, Children: []int32{1, 2}},
				{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, TableDef: makeBaseTableDef()},
				{NodeId: 2, NodeType: plan.Node_TABLE_SCAN, TableDef: makeBaseTableDef()},
			},
		}
		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.Nil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
	})

	t.Run("internal hidden DML index scan is excluded from query_block", func(t *testing.T) {
		query := &plan.Query{
			StmtType: plan.Query_DELETE,
			Steps:    []int32{0},
			Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT, Children: []int32{1, 2}},
				{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "t"}, TableDef: makeBaseTableDef()},
				{NodeId: 2, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: uniqueIdxTable}, TableDef: makeIndexTableDef(uniqueIdxTable)},
			},
		}
		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.NotNil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		require.Equal(t, "t", decoded.QueryBlock.Table.TableName)
	})

	t.Run("single-consumer SINK and SINK_SCAN does not duplicate step or drop table", func(t *testing.T) {
		query := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0, 2},
			Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_SINK, Children: []int32{1}},
				{
					NodeId:      1,
					NodeType:    plan.Node_TABLE_SCAN,
					ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:    makeBaseTableDef(),
					ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "t.id"}}}},
				},
				{
					NodeId:      2,
					NodeType:    plan.Node_SINK_SCAN,
					SourceStep:  []int32{0},
					ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "t.id"}}}},
				},
			},
		}
		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.NotNil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		require.Equal(t, "t", decoded.QueryBlock.Table.TableName)
	})

	t.Run("two-consumer self-joined materialized SINK emits two nested_loop entries and traces join key", func(t *testing.T) {
		query := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0, 2},
			Nodes: []*plan.Node{
				{
					NodeId:      0,
					NodeType:    plan.Node_SINK,
					Children:    []int32{1},
					ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "t.id"}}}},
				},
				{
					NodeId:      1,
					NodeType:    plan.Node_TABLE_SCAN,
					ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "t", Obj: 101},
					TableDef:    makeBaseTableDef(),
					ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "t.id"}}}},
				},
				{
					NodeId:   2,
					NodeType: plan.Node_JOIN,
					JoinType: plan.Node_INNER,
					Children: []int32{3, 4},
					OnList: []*plan.Expr{
						sqlJSONTestFuncExpr(t, "=",
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "a.id"}}},
							&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0, Name: "b.id"}}},
						),
					},
				},
				{
					NodeId:      3,
					NodeType:    plan.Node_SINK_SCAN,
					SourceStep:  []int32{0},
					ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "a.id"}}}},
				},
				{
					NodeId:      4,
					NodeType:    plan.Node_SINK_SCAN,
					SourceStep:  []int32{0},
					ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "b.id"}}}},
				},
			},
		}
		data, err := BuildSQLJSONPlan(context.Background(), query)
		require.NoError(t, err)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.Nil(t, decoded.QueryBlock.Table)
		require.Len(t, decoded.QueryBlock.NestedLoop, 2)
		require.Equal(t, "PRIMARY", decoded.QueryBlock.NestedLoop[1].Table.Key)
		require.Equal(t, "eq_ref", decoded.QueryBlock.NestedLoop[1].Table.AccessType)
	})
}

func TestBuildSQLJSONPlanWithRealPlannerSelectAndJoin(t *testing.T) {
	run := func(sql string) sqlJSONPlan {
		t.Helper()
		stmt, err := mysql.ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		opt := planpkg.NewMockOptimizer(true, newPlanTestProcess(t))
		p, err := planpkg.BuildPlan(opt.CurrentContext(), stmt, false, nil)
		require.NoError(t, err, sql)
		require.NotNil(t, p.GetQuery(), sql)

		data, err := BuildSQLJSONPlan(context.Background(), p.GetQuery())
		require.NoError(t, err, sql)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded), string(data))
		return decoded
	}

	single := run("EXPLAIN FORMAT=JSON SELECT n_name FROM nation WHERE n_nationkey = 1")
	require.Equal(t, 1, single.QueryBlock.SelectID)
	require.NotNil(t, single.QueryBlock.Table)
	require.Equal(t, "nation", strings.ToLower(single.QueryBlock.Table.TableName))
	require.Equal(t, "PRIMARY", single.QueryBlock.Table.Key)
	require.Equal(t, "const", single.QueryBlock.Table.AccessType)
	require.Contains(t, single.QueryBlock.Table.PossibleKeys, "PRIMARY")

	fullScan := run("EXPLAIN FORMAT=JSON SELECT n_name FROM nation")
	require.NotNil(t, fullScan.QueryBlock.Table)
	require.Equal(t, "nation", strings.ToLower(fullScan.QueryBlock.Table.TableName))
	require.Empty(t, fullScan.QueryBlock.Table.Key)
	require.Equal(t, "ALL", fullScan.QueryBlock.Table.AccessType)

	join := run("EXPLAIN FORMAT=JSON SELECT n.n_name, r.r_name FROM nation n LEFT JOIN region r ON n.n_regionkey = r.r_regionkey")
	require.Nil(t, join.QueryBlock.Table)
	require.Len(t, join.QueryBlock.NestedLoop, 2)
	require.Equal(t, "n", strings.ToLower(join.QueryBlock.NestedLoop[0].Table.TableName))
	require.Equal(t, "r", strings.ToLower(join.QueryBlock.NestedLoop[1].Table.TableName))
	require.Equal(t, "PRIMARY", join.QueryBlock.NestedLoop[1].Table.Key)
	require.Equal(t, "eq_ref", join.QueryBlock.NestedLoop[1].Table.AccessType)
	require.Contains(t, join.QueryBlock.NestedLoop[1].Table.PossibleKeys, "PRIMARY")

	prunedJoin := run("EXPLAIN FORMAT=JSON SELECT n.n_name, r.r_name FROM nation n LEFT JOIN region r ON n.n_regionkey = r.r_regionkey AND r.r_comment != ''")
	require.Nil(t, prunedJoin.QueryBlock.Table)
	require.Len(t, prunedJoin.QueryBlock.NestedLoop, 2)
	require.Equal(t, "r", strings.ToLower(prunedJoin.QueryBlock.NestedLoop[1].Table.TableName))
	require.Equal(t, "PRIMARY", prunedJoin.QueryBlock.NestedLoop[1].Table.Key)
	require.Equal(t, "eq_ref", prunedJoin.QueryBlock.NestedLoop[1].Table.AccessType)
	require.Contains(t, prunedJoin.QueryBlock.NestedLoop[1].Table.PossibleKeys, "PRIMARY")

	selfJoinCTE := run("EXPLAIN FORMAT=JSON WITH c AS (SELECT n_nationkey, n_name FROM nation) SELECT a.n_name, b.n_name FROM c a JOIN c b ON a.n_nationkey = b.n_nationkey")
	require.Nil(t, selfJoinCTE.QueryBlock.Table)
	require.Len(t, selfJoinCTE.QueryBlock.NestedLoop, 2)

	// Reversed literal equality still classifies as a primary-key const lookup
	// while preserving the MatrixOne plan graph.
	reversedLit := run("EXPLAIN FORMAT=JSON SELECT n_name FROM nation WHERE 1 = n_nationkey")
	require.NotNil(t, reversedLit.QueryBlock.Table)
	require.Equal(t, "nation", strings.ToLower(reversedLit.QueryBlock.Table.TableName))
	require.Equal(t, "PRIMARY", reversedLit.QueryBlock.Table.Key)
	require.Equal(t, "const", reversedLit.QueryBlock.Table.AccessType)
	require.Contains(t, reversedLit.QueryBlock.Table.PossibleKeys, "PRIMARY")
	require.NotEmpty(t, reversedLit.MatrixOne.Steps)
	require.NotEmpty(t, reversedLit.MatrixOne.Nodes)

	// Row-dependent and volatile filters on the primary key are not point or
	// range lookups in the planner, so EXPLAIN FORMAT=JSON must report ALL with
	// no chosen key while keeping the MatrixOne plan graph intact.
	for _, sql := range []string{
		"EXPLAIN FORMAT=JSON SELECT n_name FROM nation WHERE n_nationkey = n_regionkey + 1",
		"EXPLAIN FORMAT=JSON SELECT n_name FROM nation WHERE n_regionkey + 1 = n_nationkey",
		"EXPLAIN FORMAT=JSON SELECT n_name FROM nation WHERE n_nationkey > n_regionkey + 1",
		"EXPLAIN FORMAT=JSON SELECT n_name FROM nation WHERE n_nationkey IN (1, n_regionkey + 1)",
		"EXPLAIN FORMAT=JSON SELECT n_name FROM nation WHERE n_nationkey = CAST(RAND() AS INT)",
	} {
		decoded := run(sql)
		require.NotNil(t, decoded.QueryBlock.Table, sql)
		require.Equal(t, "nation", strings.ToLower(decoded.QueryBlock.Table.TableName), sql)
		require.Empty(t, decoded.QueryBlock.Table.Key, sql)
		require.Equal(t, "ALL", decoded.QueryBlock.Table.AccessType, sql)
		require.Empty(t, decoded.QueryBlock.Table.PossibleKeys, sql)
		require.NotEmpty(t, decoded.QueryBlock.Table.AttachedCondition, sql)
		require.NotEmpty(t, decoded.MatrixOne.Steps, sql)
		require.NotEmpty(t, decoded.MatrixOne.Nodes, sql)
	}
}

func sqlJSONTestCol(relPos, colPos int32, name string) *plan.Expr {
	return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: relPos, ColPos: colPos, Name: name}}}
}

// sqlJSONTestNamedFunc builds a function expression that only carries the
// operator name. The query-block classifiers dispatch on ObjName alone.
func sqlJSONTestNamedFunc(name string, args ...*plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name},
			Args: args,
		}},
	}
}

func sqlJSONTestBuilder(query *plan.Query) *sqlJSONPlanBuilder {
	b := &sqlJSONPlanBuilder{
		ctx:        context.Background(),
		query:      query,
		textOpts:   ExplainOptions{Format: EXPLAIN_FORMAT_TEXT, CompleteLiteralVectors: true},
		byID:       make(map[int32]*plan.Node, len(query.Nodes)),
		bindings:   make(map[int32][]*plan.Node),
		state:      make(map[int32]uint8),
		duplicates: make(map[int32]struct{}),
	}
	for _, node := range query.Nodes {
		if node != nil {
			b.byID[node.NodeId] = node
		}
	}
	return b
}

func sqlJSONTestCollector(b *sqlJSONPlanBuilder) *sqlJSONQueryBlockCollector {
	return &sqlJSONQueryBlockCollector{
		builder:       b,
		visited:       make(map[int32]bool),
		consumedSteps: make(map[int32]bool),
	}
}

func sqlJSONTestIndexScan(id int32, table, index, indexTable string, unique bool, parts ...string) *plan.Node {
	return &plan.Node{
		NodeId:       id,
		NodeType:     plan.Node_TABLE_SCAN,
		ObjRef:       &plan.ObjectRef{ObjName: indexTable},
		ParentObjRef: &plan.ObjectRef{ObjName: table},
		TableDef: &plan.TableDef{
			Name: indexTable,
			Cols: []*plan.ColDef{
				sqlJSONTestVarcharColumn(catalog.IndexTableIndexColName),
				sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
			},
		},
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan:    true,
			IndexName:      index,
			BelongToTable:  table,
			IndexTableName: indexTable,
			IsUnique:       unique,
			Parts:          parts,
		},
	}
}

func TestSQLJSONPopulateQueryBlockEdgeCases(t *testing.T) {
	b := sqlJSONTestBuilder(&plan.Query{})
	require.NoError(t, b.populateQueryBlock(nil))
	qb := &sqlJSONQueryBlock{}
	require.NoError(t, b.populateQueryBlock(qb))
	require.Nil(t, qb.Table)
	require.Empty(t, qb.NestedLoop)

	// A scan filter that cannot be rendered propagates its error instead of
	// silently producing an incomplete attached_condition.
	bad := &plan.Query{
		Steps: []int32{0},
		Nodes: []*plan.Node{{
			NodeId:     0,
			NodeType:   plan.Node_TABLE_SCAN,
			ObjRef:     &plan.ObjectRef{ObjName: "t"},
			FilterList: []*plan.Expr{sqlJSONTestNamedFunc("no_such_function", sqlJSONTestCol(0, 0, "t.a"))},
		}},
	}
	require.Error(t, sqlJSONTestBuilder(bad).populateQueryBlock(&sqlJSONQueryBlock{}))

	tbl, err := b.buildQueryBlockTable(nil)
	require.NoError(t, err)
	require.Nil(t, tbl)
	tbl, err = b.buildQueryBlockTable(&sqlJSONTableAccess{})
	require.NoError(t, err)
	require.Nil(t, tbl)

	// Index-only access attaches the index scan's own filter.
	idx := sqlJSONTestIndexScan(1, "t", "idx_a", "__mo_index_secondary_a", false, "a")
	idx.FilterList = []*plan.Expr{sqlJSONTestFuncExpr(t, ">", sqlJSONTestCol(0, 0, catalog.IndexTableIndexColName), sqlJSONTestString("x"))}
	tbl, err = b.buildQueryBlockTable(&sqlJSONTableAccess{indexScan: idx})
	require.NoError(t, err)
	require.Equal(t, "t", tbl.TableName)
	require.Equal(t, "idx_a", tbl.Key)
	require.Equal(t, "range", tbl.AccessType)
	require.NotEmpty(t, tbl.AttachedCondition)

	b.populateTableKeyMetadata(nil, &sqlJSONTableAccess{})
	b.populateTableKeyMetadata(&sqlJSONTable{}, nil)
}

func TestSQLJSONCollectSinkScanAndMultiChildJoin(t *testing.T) {
	scanA := &plan.Node{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "a"}}
	scanB := &plan.Node{NodeId: 2, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "b"}}
	scanC := &plan.Node{NodeId: 3, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "c"}}
	join := &plan.Node{NodeId: 4, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{1, 2, 3}}
	sink := &plan.Node{NodeId: 5, NodeType: plan.Node_SINK, Children: []int32{4}}
	// The sink scan references one valid step and two invalid ones.
	sinkScan := &plan.Node{NodeId: 6, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{-1, 0, 9}}
	project := &plan.Node{NodeId: 7, NodeType: plan.Node_PROJECT, Children: []int32{6}}
	// Node slice positions equal node IDs, so Steps[0] is the sink and
	// Steps[1] is the final project.
	query := &plan.Query{
		Steps: []int32{5, 7},
		Nodes: []*plan.Node{nil, scanA, scanB, scanC, join, sink, sinkScan, project},
	}
	b := sqlJSONTestBuilder(query)
	c := sqlJSONTestCollector(b)
	accesses := c.collect(project)
	require.Len(t, accesses, 3)
	require.True(t, c.hasUserJoin, "a multi-child non-index join below a sink scan is a user join")

	qb := &sqlJSONQueryBlock{}
	require.NoError(t, b.populateQueryBlock(qb))
	require.Nil(t, qb.Table)
	require.Len(t, qb.NestedLoop, 3)
	require.Equal(t, "a", qb.NestedLoop[0].Table.TableName)
	require.Equal(t, "c", qb.NestedLoop[2].Table.TableName)

	// A multi-child Node_INDEX join is not a user join.
	idxJoin := &plan.Node{NodeId: 8, NodeType: plan.Node_JOIN, JoinType: plan.Node_INDEX, Children: []int32{1}}
	b.byID[8] = idxJoin
	c2 := sqlJSONTestCollector(b)
	require.Len(t, c2.collect(idxJoin), 1)
	require.False(t, c2.hasUserJoin)
}

func TestSQLJSONMergeIndexBackLookupBranches(t *testing.T) {
	base := &plan.Node{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "t"}}
	idxT := sqlJSONTestIndexScan(2, "t", "idx_a", "__mo_index_secondary_a", false, "a")
	idxOther := sqlJSONTestIndexScan(3, "other", "idx_o", "__mo_index_secondary_o", false, "o")

	require.Empty(t, mergeIndexBackLookup(nil, nil))

	// Index on the left, base on the right: the reversed merge succeeds.
	baseAcc := &sqlJSONTableAccess{baseScan: base}
	merged := mergeIndexBackLookup([]*sqlJSONTableAccess{{indexScan: idxT}}, []*sqlJSONTableAccess{baseAcc})
	require.Len(t, merged, 1)
	require.Same(t, idxT, merged[0].indexScan)
	require.Same(t, base, merged[0].baseScan)

	// One matching and one foreign index: the foreign index is kept as a leftover.
	baseAcc = &sqlJSONTableAccess{baseScan: base}
	merged = mergeIndexBackLookup(
		[]*sqlJSONTableAccess{baseAcc},
		[]*sqlJSONTableAccess{{indexScan: idxT}, {indexScan: idxOther}},
	)
	require.Len(t, merged, 2)
	require.Same(t, idxT, merged[0].indexScan)
	require.Same(t, idxOther, merged[1].indexScan)

	// No index matches either side: accesses are concatenated unchanged.
	baseAcc = &sqlJSONTableAccess{baseScan: base}
	merged = mergeIndexBackLookup([]*sqlJSONTableAccess{baseAcc}, []*sqlJSONTableAccess{{indexScan: idxOther}})
	require.Len(t, merged, 2)
	require.Nil(t, merged[0].indexScan)

	// Both sides are base scans: nothing is index-only.
	merged = mergeIndexBackLookup([]*sqlJSONTableAccess{{baseScan: base}}, []*sqlJSONTableAccess{{baseScan: base}})
	require.Len(t, merged, 2)

	// A base that already owns an index scan keeps it.
	first := sqlJSONTestIndexScan(4, "t", "idx_a", "__mo_index_secondary_a", false, "a")
	owned := &sqlJSONTableAccess{baseScan: base, indexScan: first}
	merged = mergeIndexBackLookup([]*sqlJSONTableAccess{owned}, []*sqlJSONTableAccess{{indexScan: idxT}})
	require.Len(t, merged, 1)
	require.Same(t, first, merged[0].indexScan)
}

func TestSQLJSONIndexScanBelongsToBaseScan(t *testing.T) {
	idx := sqlJSONTestIndexScan(2, "t", "idx_a", "__mo_index_secondary_a", false, "a")
	base := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "t"}}

	require.False(t, indexScanBelongsToBaseScan(nil, idx))
	require.False(t, indexScanBelongsToBaseScan(base, nil))
	require.False(t, indexScanBelongsToBaseScan(base, &plan.Node{}))
	// No table def indexes: a name match is sufficient.
	require.True(t, indexScanBelongsToBaseScan(base, idx))

	// Object IDs win over names when both are known.
	byID := &plan.Node{ObjRef: &plan.ObjectRef{ObjName: "t", Obj: 7}}
	idxByID := sqlJSONTestIndexScan(2, "t", "idx_a", "__mo_index_secondary_a", false, "a")
	idxByID.ParentObjRef.Obj = 8
	require.False(t, indexScanBelongsToBaseScan(byID, idxByID))
	idxByID.ParentObjRef.Obj = 7
	require.True(t, indexScanBelongsToBaseScan(byID, idxByID))

	// BelongToTable missing: fall back to the parent object name.
	idxParent := sqlJSONTestIndexScan(2, "", "idx_a", "__mo_index_secondary_a", false, "a")
	idxParent.ParentObjRef.ObjName = "T"
	require.True(t, indexScanBelongsToBaseScan(base, idxParent))
	idxParent.ParentObjRef.ObjName = "u"
	require.False(t, indexScanBelongsToBaseScan(base, idxParent))
	require.False(t, indexScanBelongsToBaseScan(&plan.Node{}, idx))

	// With index definitions, the index must be one of the table's indexes.
	withDefs := &plan.Node{
		ObjRef: &plan.ObjectRef{ObjName: "t"},
		TableDef: &plan.TableDef{Name: "t", Indexes: []*plan.IndexDef{
			nil,
			{IndexName: "idx_b", IndexTableName: "__mo_index_secondary_b"},
		}},
	}
	require.False(t, indexScanBelongsToBaseScan(withDefs, idx))
	withDefs.TableDef.Indexes = append(withDefs.TableDef.Indexes, &plan.IndexDef{IndexName: "IDX_A"})
	byName := sqlJSONTestIndexScan(2, "t", "idx_a", "", false, "a")
	require.True(t, indexScanBelongsToBaseScan(withDefs, byName))
}

func TestSQLJSONIsInternalHiddenIndexScan(t *testing.T) {
	require.False(t, isInternalHiddenIndexScan(nil))
	require.False(t, isInternalHiddenIndexScan(sqlJSONTestIndexScan(1, "t", "i", "__mo_index_secondary_i", false)))
	require.True(t, isInternalHiddenIndexScan(&plan.Node{ObjRef: &plan.ObjectRef{ObjName: catalog.IndexTableNamePrefix + "x"}}))
	require.True(t, isInternalHiddenIndexScan(&plan.Node{
		ObjRef:   &plan.ObjectRef{ObjName: "alias"},
		TableDef: &plan.TableDef{Name: catalog.IndexTableNamePrefix + "x"},
	}))
	require.False(t, isInternalHiddenIndexScan(&plan.Node{ObjRef: &plan.ObjectRef{ObjName: "t"}, TableDef: &plan.TableDef{Name: "t"}}))
}

func TestSQLJSONRecordJoinKeyConstraints(t *testing.T) {
	left := &plan.Node{
		NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "l"},
		BindingTags: []int32{10},
		TableDef:    &plan.TableDef{Name: "l", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}},
	}
	right := &plan.Node{
		NodeId: 2, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "r"},
		BindingTags: []int32{20},
		TableDef:    &plan.TableDef{Name: "r", Cols: []*plan.ColDef{sqlJSONTestColumn("id"), sqlJSONTestColumn("ref")}},
		ProjectList: []*plan.Expr{sqlJSONTestCol(20, 0, "r.id"), sqlJSONTestCol(20, 1, "r.ref")},
	}
	idx := sqlJSONTestIndexScan(3, "r", "idx_ref", "__mo_index_secondary_ref", true, "ref")
	idx.BindingTags = []int32{30}
	query := &plan.Query{Nodes: []*plan.Node{nil, left, right, idx}}
	b := sqlJSONTestBuilder(query)

	t.Run("ignored expressions", func(t *testing.T) {
		c := sqlJSONTestCollector(b)
		acc := &sqlJSONTableAccess{baseScan: right}
		lefts := []*sqlJSONTableAccess{{baseScan: left}}
		c.recordJoinKeyConstraints(nil, left, right, lefts, []*sqlJSONTableAccess{acc})
		c.recordJoinKeyConstraints([]*plan.Expr{sqlJSONTestNamedFunc("=")}, left, right, lefts, nil)
		c.recordJoinKeyConstraints([]*plan.Expr{
			nil,
			sqlJSONTestCol(0, 0, "x"),
			{Expr: &plan.Expr_F{F: &plan.Function{}}},
			sqlJSONTestNamedFunc(">", sqlJSONTestCol(0, 0, "l.id"), sqlJSONTestCol(1, 0, "r.id")),
			sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 0, "l.id"), sqlJSONTestString("x")),
			sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 0, "l.id")),
			// Tags that belong to neither side.
			sqlJSONTestNamedFunc("=", sqlJSONTestCol(77, 0, "x"), sqlJSONTestCol(88, 0, "y")),
		}, left, right, lefts, []*sqlJSONTableAccess{acc})
		require.False(t, acc.drivenByJoin)
		require.Empty(t, acc.joinKeyCols)
	})

	t.Run("remapped operands with the right side first", func(t *testing.T) {
		c := sqlJSONTestCollector(b)
		acc := &sqlJSONTableAccess{baseScan: right}
		on := sqlJSONTestNamedFunc("and",
			sqlJSONTestNamedFunc("=", sqlJSONTestCol(1, 1, "r.ref"), sqlJSONTestCol(0, 0, "l.id")),
		)
		c.recordJoinKeyConstraints([]*plan.Expr{on}, left, right, []*sqlJSONTableAccess{{baseScan: left}}, []*sqlJSONTableAccess{acc})
		require.True(t, acc.drivenByJoin)
		require.Contains(t, acc.joinKeyCols, "ref")
	})

	t.Run("remapped operands on an index scan key", func(t *testing.T) {
		c := sqlJSONTestCollector(b)
		acc := &sqlJSONTableAccess{indexScan: idx}
		on := sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 0, "l.id"), sqlJSONTestCol(1, 0, catalog.IndexTableIndexColName))
		c.recordJoinKeyConstraints([]*plan.Expr{on}, left, idx, []*sqlJSONTableAccess{{baseScan: left}}, []*sqlJSONTableAccess{acc})
		require.True(t, acc.drivenByJoin)
		require.True(t, acc.joinIdxKey)
	})

	t.Run("binding-tag fallback", func(t *testing.T) {
		c := sqlJSONTestCollector(b)
		acc := &sqlJSONTableAccess{baseScan: right, indexScan: idx}
		on := []*plan.Expr{
			sqlJSONTestNamedFunc("=", sqlJSONTestCol(20, 1, "r.ref"), sqlJSONTestCol(10, 0, "l.id")),
			sqlJSONTestNamedFunc("=", sqlJSONTestCol(10, 0, "l.id"), sqlJSONTestCol(30, 0, catalog.IndexTableIndexColName)),
		}
		c.recordJoinKeyConstraints(on, left, nil, []*sqlJSONTableAccess{{baseScan: left}}, []*sqlJSONTableAccess{acc})
		require.True(t, acc.drivenByJoin)
		require.Contains(t, acc.joinKeyCols, "ref")
		require.True(t, acc.joinIdxKey)
	})
}

func TestSQLJSONResolveJoinOutputCol(t *testing.T) {
	scan := &plan.Node{
		NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "t"},
		ProjectList: []*plan.Expr{sqlJSONTestCol(5, 0, "t.a"), sqlJSONTestCol(5, 1, "t.b")},
	}
	bareScan := &plan.Node{NodeId: 2, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "u"}}
	bareProject := &plan.Node{NodeId: 3, NodeType: plan.Node_PROJECT, Children: []int32{2}}
	bareSinkScan := &plan.Node{NodeId: 4, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}}
	badSinkScan := &plan.Node{NodeId: 5, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{3}}
	bareJoin := &plan.Node{NodeId: 6, NodeType: plan.Node_JOIN, Children: []int32{1, 2}}
	join := &plan.Node{
		NodeId: 7, NodeType: plan.Node_JOIN, Children: []int32{2, 1},
		ProjectList: []*plan.Expr{sqlJSONTestCol(1, 1, "t.b"), sqlJSONTestCol(5, 0, "bad"), sqlJSONTestString("lit")},
	}
	filter := &plan.Node{
		NodeId: 8, NodeType: plan.Node_FILTER, Children: []int32{7},
		ProjectList: []*plan.Expr{sqlJSONTestCol(0, 0, "t.b"), sqlJSONTestCol(1, 0, "other")},
	}
	sinkScan := &plan.Node{
		NodeId: 9, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{1},
		ProjectList: []*plan.Expr{sqlJSONTestCol(0, 1, "t.b")},
	}
	query := &plan.Query{
		Steps: []int32{1, 1},
		Nodes: []*plan.Node{nil, scan, bareScan, bareProject, bareSinkScan, badSinkScan, bareJoin, join, filter, sinkScan},
	}
	c := sqlJSONTestCollector(sqlJSONTestBuilder(query))
	resolve := func(node *plan.Node, slot int32) (*plan.Node, *plan.ColRef) {
		return c.resolveJoinOutputCol(node, slot, make(map[int32]bool))
	}

	n, col := resolve(nil, 0)
	require.Nil(t, n)
	require.Nil(t, col)
	n, _ = resolve(scan, -1)
	require.Nil(t, n)
	n, _ = c.resolveJoinOutputCol(scan, 0, map[int32]bool{1: true})
	require.Nil(t, n, "an already visited node stops the trace")

	n, col = resolve(bareScan, 3)
	require.Same(t, bareScan, n)
	require.Equal(t, int32(3), col.ColPos)
	n, col = resolve(bareProject, 2)
	require.Same(t, bareScan, n)
	require.Equal(t, int32(2), col.ColPos)
	n, col = resolve(bareSinkScan, 1)
	require.Same(t, scan, n)
	require.Equal(t, "t.b", col.Name)
	n, _ = resolve(badSinkScan, 0)
	require.Nil(t, n)
	n, _ = resolve(bareJoin, 0)
	require.Nil(t, n)

	n, _ = resolve(scan, 5)
	require.Nil(t, n, "slot beyond the projection")
	n, col = resolve(join, 0)
	require.Same(t, scan, n)
	require.Equal(t, "t.b", col.Name)
	n, _ = resolve(join, 1)
	require.Nil(t, n, "relpos beyond join children")
	n, _ = resolve(join, 2)
	require.Nil(t, n, "non-column projection")
	n, col = resolve(filter, 0)
	require.Same(t, scan, n)
	require.Equal(t, "t.b", col.Name)
	n, _ = resolve(filter, 1)
	require.Nil(t, n, "a single-child operator only follows relpos 0")
	n, col = resolve(sinkScan, 0)
	require.Same(t, scan, n)
	require.Equal(t, "t.b", col.Name)
}

func TestSQLJSONQueryBlockTableNames(t *testing.T) {
	require.Empty(t, sqlJSONQueryBlockTableName(nil))
	require.Empty(t, sqlJSONQueryBlockTableName(&sqlJSONTableAccess{}))

	aliased := sqlJSONTestIndexScan(1, "t", "i", "__mo_index_secondary_i", false)
	aliased.TableDef.DbName = "db"
	aliased.ProjectList = []*plan.Expr{sqlJSONTestCol(0, 0, "x."+catalog.IndexTableIndexColName)}
	require.Equal(t, "x", sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScan: aliased}))

	parentOnly := sqlJSONTestIndexScan(1, "", "i", "__mo_index_secondary_i", false)
	parentOnly.ParentObjRef.ObjName = "p"
	require.Equal(t, "p", sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScan: parentOnly}))
	parentOnly.ParentObjRef = nil
	require.Empty(t, sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScan: parentOnly}))

	require.Empty(t, sqlJSONUnqualifiedTableName(nil))
	require.Equal(t, "t", sqlJSONUnqualifiedTableName(sqlJSONTestIndexScan(1, "t", "i", "x", false)))
	viaParent := sqlJSONTestIndexScan(1, "", "i", "x", false)
	viaParent.ParentObjRef.ObjName = "p"
	require.Equal(t, "p", sqlJSONUnqualifiedTableName(viaParent))
	require.Equal(t, "d", sqlJSONUnqualifiedTableName(&plan.Node{TableDef: &plan.TableDef{Name: "d"}}))
	require.Empty(t, sqlJSONUnqualifiedTableName(&plan.Node{}))

	belongOnly := sqlJSONTestIndexScan(1, "t", "", "x", false)
	require.Equal(t, "t", sqlJSONTableName(belongOnly))
	require.Equal(t, "t.i", sqlJSONTableName(sqlJSONTestIndexScan(1, "t", "i", "x", false)))

	require.False(t, nodeHasTag(nil, 1))
	require.False(t, nodeHasTag(&plan.Node{BindingTags: []int32{2}}, 1))
	require.True(t, nodeHasTag(&plan.Node{BindingTags: []int32{2, 1}}, 1))
	require.Equal(t, predNone, mergePredicateKind(predNone, predNone))
	require.Equal(t, predRange, mergePredicateKind(predNone, predRange))
	require.Equal(t, predEq, mergePredicateKind(predRange, predEq))
}

func TestSQLJSONClassifyIndexScanAccessType(t *testing.T) {
	keyCol := func() *plan.Expr { return sqlJSONTestCol(0, 0, catalog.IndexTableIndexColName) }
	newAccess := func(unique bool, parts ...string) *sqlJSONTableAccess {
		return &sqlJSONTableAccess{indexScan: sqlJSONTestIndexScan(1, "t", "k", "__mo_index_k", unique, parts...)}
	}
	preds := func(kv ...any) map[string]sqlJSONPredicateKind {
		out := make(map[string]sqlJSONPredicateKind)
		for i := 0; i < len(kv); i += 2 {
			out[kv[i].(string)] = kv[i+1].(sqlJSONPredicateKind)
		}
		return out
	}

	// Predicates on the index key column.
	acc := newAccess(true, "a")
	acc.indexScan.BlockFilterList = []*plan.Expr{sqlJSONTestNamedFunc("=", keyCol(), sqlJSONTestString("x"))}
	require.Equal(t, "const", classifyIndexScanAccessType(acc, nil))
	acc.drivenByJoin = true
	require.Equal(t, "eq_ref", classifyIndexScanAccessType(acc, nil))
	acc = newAccess(false, "a")
	acc.indexScan.FilterList = []*plan.Expr{sqlJSONTestNamedFunc("=", sqlJSONTestString("x"), keyCol())}
	require.Equal(t, "ref", classifyIndexScanAccessType(acc, nil))
	acc = newAccess(false, "a")
	acc.indexScan.FilterList = []*plan.Expr{sqlJSONTestNamedFunc("<=", keyCol(), sqlJSONTestString("x"))}
	require.Equal(t, "range", classifyIndexScanAccessType(acc, nil))

	// Fallback to base-table predicates on the logical index parts.
	acc = newAccess(true, "a", "b", catalog.AliasPrefix+"id")
	require.Equal(t, "const", classifyIndexScanAccessType(acc, preds("a", predEq, "b", predEq)))
	acc.drivenByJoin = true
	require.Equal(t, "eq_ref", classifyIndexScanAccessType(acc, preds("a", predEq, "b", predEq)))
	require.Equal(t, "ref", classifyIndexScanAccessType(acc, preds("a", predEq, "b", predRange)))
	require.Equal(t, "range", classifyIndexScanAccessType(acc, preds("a", predRange)))
	require.Equal(t, "ref", classifyIndexScanAccessType(newAccess(false, "a"), preds("a", predEq)))

	// Join-bound keys.
	acc = newAccess(true, "a")
	acc.joinIdxKey = true
	require.Equal(t, "eq_ref", classifyIndexScanAccessType(acc, nil))
	acc = newAccess(false, "a")
	acc.joinIdxKey = true
	require.Equal(t, "ref", classifyIndexScanAccessType(acc, nil))
	acc = newAccess(true, "a", "b")
	acc.joinKeyCols = map[string]struct{}{"a": {}, "b": {}}
	require.Equal(t, "eq_ref", classifyIndexScanAccessType(acc, nil))
	acc.joinKeyCols = map[string]struct{}{"a": {}}
	require.Equal(t, "ref", classifyIndexScanAccessType(acc, nil))
	acc = newAccess(false, "a")
	acc.joinKeyCols = map[string]struct{}{"a": {}}
	require.Equal(t, "ref", classifyIndexScanAccessType(acc, nil))
	acc.joinKeyCols = map[string]struct{}{"z": {}}
	require.Equal(t, "index", classifyIndexScanAccessType(acc, nil))
	require.Equal(t, "index", classifyIndexScanAccessType(newAccess(false), nil))
}

func TestSQLJSONInspectIndexKeyExpr(t *testing.T) {
	scan := sqlJSONTestIndexScan(1, "t", "k", "__mo_index_k", true, "a")
	keyCol := func() *plan.Expr { return sqlJSONTestCol(0, 0, catalog.IndexTableIndexColName) }
	other := func() *plan.Expr { return sqlJSONTestCol(0, 1, catalog.IndexTablePrimaryColName) }
	lit := sqlJSONTestString("x")
	info := func(unique bool, parts ...string) plan.IndexScanInfo {
		return plan.IndexScanInfo{IsIndexScan: true, IsUnique: unique, Parts: parts}
	}
	check := func(expr *plan.Expr, in plan.IndexScanInfo, kind sqlJSONPredicateKind, full bool) {
		t.Helper()
		gotKind, gotFull := inspectIndexKeyExpr(scan, expr, in)
		require.Equal(t, kind, gotKind)
		require.Equal(t, full, gotFull)
	}

	check(nil, info(true, "a"), predNone, false)
	check(keyCol(), info(true, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("and",
		sqlJSONTestNamedFunc(">", keyCol(), lit),
		sqlJSONTestNamedFunc("=", keyCol(), lit),
	), info(true, "a"), predEq, true)
	check(sqlJSONTestNamedFunc("or"), info(true, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("or",
		sqlJSONTestNamedFunc("=", keyCol(), lit),
		sqlJSONTestNamedFunc("=", other(), lit),
	), info(true, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("or",
		sqlJSONTestNamedFunc("=", keyCol(), lit),
		sqlJSONTestNamedFunc("in", keyCol(), lit),
	), info(true, "a"), predRange, false)

	serial := func(n int) *plan.Expr {
		args := make([]*plan.Expr, n)
		for i := range args {
			args[i] = lit
		}
		return sqlJSONTestNamedFunc("serial", args...)
	}
	check(sqlJSONTestNamedFunc("prefix_eq", keyCol(), serial(2)), info(true, "a", "b"), predEq, true)
	check(sqlJSONTestNamedFunc("prefix_eq", keyCol(), serial(1)), info(true, "a", "b"), predEq, false)
	check(sqlJSONTestNamedFunc("prefix_eq", keyCol(), lit), info(true, "a"), predEq, true)
	check(sqlJSONTestNamedFunc("prefix_eq", keyCol(), lit), info(false, "a"), predEq, false)
	check(sqlJSONTestNamedFunc("prefix_eq", other(), lit), info(true, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("between", keyCol(), lit, lit), info(false, "a"), predRange, false)
	check(sqlJSONTestNamedFunc("in_range", keyCol(), lit, lit, lit), info(false, "a"), predRange, false)
	check(sqlJSONTestNamedFunc(">=", lit, keyCol()), info(false, "a"), predRange, false)
	check(sqlJSONTestNamedFunc("like", keyCol(), lit), info(false, "a"), predNone, false)

	// Row-dependent expressions on the opposite side of an index key filter are
	// not runtime constants and must not be classified as const/ref/range.
	rowDep := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.PLUS, 0), ObjName: "+"},
			Args: []*plan.Expr{other(), lit},
		}},
	}
	rowDepSerial := sqlJSONTestNamedFunc("serial", lit, other())
	check(sqlJSONTestNamedFunc("=", keyCol(), rowDep), info(true, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("=", rowDep, keyCol()), info(true, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("=", keyCol(), other()), info(true, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("prefix_eq", keyCol(), rowDepSerial), info(true, "a", "b"), predNone, false)
	check(sqlJSONTestNamedFunc("in", keyCol(), &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{lit, rowDep}}}}), info(false, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("between", keyCol(), lit, rowDep), info(false, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("in_range", keyCol(), lit, rowDep, lit), info(false, "a"), predNone, false)
	check(sqlJSONTestNamedFunc(">=", keyCol(), rowDep), info(false, "a"), predNone, false)
	check(sqlJSONTestNamedFunc("<=", rowDep, keyCol()), info(false, "a"), predNone, false)
}

func TestSQLJSONIsIndexKeyColExpr(t *testing.T) {
	scan := sqlJSONTestIndexScan(1, "t", "k", "__mo_index_k", false, "a")
	require.False(t, isIndexKeyColExpr(scan, nil))
	require.False(t, isIndexKeyColExpr(scan, sqlJSONTestString("x")))
	require.True(t, isIndexKeyColExpr(scan, sqlJSONTestCol(0, 0, "")))
	require.False(t, isIndexKeyColExpr(scan, sqlJSONTestCol(0, 1, catalog.IndexTableIndexColName)))
	require.True(t, isIndexKeyColExpr(scan, sqlJSONTestCol(0, 9, "t."+catalog.IndexTableIndexColName)))
	require.False(t, isIndexKeyColExpr(scan, sqlJSONTestCol(0, 9, "t.other")))

	require.True(t, isIndexKeyColExpr(nil, sqlJSONTestCol(0, 0, "")))
	require.True(t, isIndexKeyColExpr(&plan.Node{}, sqlJSONTestCol(0, 3, catalog.IndexTableIndexColName)))
	require.False(t, isIndexKeyColExpr(&plan.Node{}, sqlJSONTestCol(0, 3, "other")))
}

func TestSQLJSONPrimaryKeyClassification(t *testing.T) {
	cols, name := primaryKeyColumns(nil)
	require.Nil(t, cols)
	require.Empty(t, name)
	cols, _ = primaryKeyColumns(&plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName}})
	require.Nil(t, cols)
	cols, name = primaryKeyColumns(&plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"", catalog.FakePrimaryKeyColName}}})
	require.Equal(t, []string{"id"}, cols)
	require.Equal(t, "id", name)
	cols, _ = primaryKeyColumns(&plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"}})
	require.Equal(t, []string{"id"}, cols)

	preds := func(kv ...any) map[string]sqlJSONPredicateKind {
		out := make(map[string]sqlJSONPredicateKind)
		for i := 0; i < len(kv); i += 2 {
			out[kv[i].(string)] = kv[i+1].(sqlJSONPredicateKind)
		}
		return out
	}
	join := func(cols ...string) map[string]struct{} {
		out := make(map[string]struct{})
		for _, c := range cols {
			out[c] = struct{}{}
		}
		return out
	}
	composite := &plan.Node{TableDef: &plan.TableDef{Pkey: &plan.PrimaryKeyDef{
		PkeyColName: catalog.CPrimaryKeyColName,
		Names:       []string{"a", "b"},
	}}}
	cpk := strings.ToLower(catalog.CPrimaryKeyColName)

	require.Empty(t, classifyPrimaryKeyAccessType(nil, nil, nil))
	require.Empty(t, classifyPrimaryKeyAccessType(&plan.Node{}, nil, nil))
	require.Empty(t, classifyPrimaryKeyAccessType(&plan.Node{TableDef: &plan.TableDef{}}, nil, nil))
	require.Equal(t, "const", classifyPrimaryKeyAccessType(composite, preds(cpk, predEq), nil))
	require.Equal(t, "range", classifyPrimaryKeyAccessType(composite, preds(cpk, predRange), nil))
	require.Equal(t, "const", classifyPrimaryKeyAccessType(composite, preds("a", predEq, "b", predEq), nil))
	require.Equal(t, "eq_ref", classifyPrimaryKeyAccessType(composite, preds("a", predEq), join("b")))
	require.Equal(t, "ref", classifyPrimaryKeyAccessType(composite, preds("a", predEq), nil))
	require.Equal(t, "range", classifyPrimaryKeyAccessType(composite, preds("a", predRange), nil))
	require.Equal(t, "eq_ref", classifyPrimaryKeyAccessType(composite, nil, join("a", "b")))
	require.Equal(t, "ref", classifyPrimaryKeyAccessType(composite, nil, join("a")))
	require.Empty(t, classifyPrimaryKeyAccessType(composite, nil, join("b")))
	require.Empty(t, classifyPrimaryKeyAccessType(composite, nil, nil))
}

func TestSQLJSONCollectPossibleKeys(t *testing.T) {
	scan := &plan.Node{TableDef: &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"a", "b"}},
		Indexes: []*plan.IndexDef{
			nil,
			{IndexName: "", TableExist: true, Parts: []string{"c"}},
			{IndexName: "gone", TableExist: false, Parts: []string{"c"}},
			{IndexName: "idx_c", TableExist: true, Parts: []string{"c"}},
			{IndexName: "idx_d", TableExist: true, Parts: []string{"d"}},
		},
	}}
	preds := map[string]sqlJSONPredicateKind{strings.ToLower(catalog.CPrimaryKeyColName): predEq}
	keys := collectPossibleKeys(scan, preds, map[string]struct{}{"c": {}}, "idx_c", true)
	require.Equal(t, []string{"PRIMARY", "idx_c"}, keys)
	keys = collectPossibleKeys(scan, nil, nil, "", true)
	require.Empty(t, keys)
	keys = collectPossibleKeys(nil, nil, nil, "chosen", true)
	require.Equal(t, []string{"chosen"}, keys)
	keys = collectPossibleKeys(nil, nil, nil, "chosen", false)
	require.Empty(t, keys)
}

func TestSQLJSONCollectExprColumnPredicates(t *testing.T) {
	scan := &plan.Node{TableDef: &plan.TableDef{Cols: []*plan.ColDef{
		sqlJSONTestColumn("A"), sqlJSONTestColumn("b"), nil,
	}}}
	lit := sqlJSONTestString("x")
	out := make(map[string]sqlJSONPredicateKind)
	collectScanColumnPredicates(scan, []*plan.Expr{
		nil,
		lit,
		{Expr: &plan.Expr_F{F: &plan.Function{}}},
		sqlJSONTestNamedFunc("or"),
		sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 0, "t.a"), sqlJSONTestCol(0, 1, "t.b")),
		sqlJSONTestNamedFunc("and",
			sqlJSONTestNamedFunc("=", lit, sqlJSONTestCol(0, 0, "t.a")),
			sqlJSONTestNamedFunc("prefix_eq", sqlJSONTestCol(0, 1, "t.b"), lit),
		),
		sqlJSONTestNamedFunc("prefix_eq", lit, lit),
		sqlJSONTestNamedFunc("or",
			sqlJSONTestNamedFunc("<", sqlJSONTestCol(0, 2, "t.c"), lit),
			sqlJSONTestNamedFunc("and",
				sqlJSONTestNamedFunc("between", sqlJSONTestCol(0, 2, "t.c"), lit, lit),
				sqlJSONTestNamedFunc("in", sqlJSONTestCol(0, 7, "d"), lit),
			),
		),
		sqlJSONTestNamedFunc("or",
			sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 7, "e"), lit),
			sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 7, "f"), lit),
		),
	}, out)
	require.Equal(t, map[string]sqlJSONPredicateKind{
		"a": predEq,
		"b": predRange,
		"c": predRange,
	}, out)

	require.Empty(t, singleSideScanCol(scan, lit, lit))
	require.Empty(t, singleSideScanCol(scan, nil, lit))
	require.Empty(t, singleSideScanCol(scan, lit, nil))
	require.False(t, allRuntimeConstants(nil))

	rowDep := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.PLUS, 0), ObjName: "+"},
			Args: []*plan.Expr{sqlJSONTestCol(0, 1, "t.b"), lit},
		}},
	}
	volatile := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.RANDOM, 0), ObjName: "rand"},
		}},
	}
	rowDepOut := make(map[string]sqlJSONPredicateKind)
	collectScanColumnPredicates(scan, []*plan.Expr{
		sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 0, "t.a"), rowDep),
		sqlJSONTestNamedFunc("=", rowDep, sqlJSONTestCol(0, 0, "t.a")),
		sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 0, "t.a"), volatile),
		sqlJSONTestNamedFunc(">", sqlJSONTestCol(0, 0, "t.a"), rowDep),
		sqlJSONTestNamedFunc("<", rowDep, sqlJSONTestCol(0, 0, "t.a")),
		sqlJSONTestNamedFunc("prefix_eq", sqlJSONTestCol(0, 0, "t.a"), rowDep),
		sqlJSONTestNamedFunc("in", sqlJSONTestCol(0, 0, "t.a"), &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{lit, rowDep}}}}),
		sqlJSONTestNamedFunc("between", sqlJSONTestCol(0, 0, "t.a"), lit, rowDep),
		sqlJSONTestNamedFunc("in_range", sqlJSONTestCol(0, 0, "t.a"), lit, rowDep, lit),
	}, rowDepOut)
	require.Empty(t, rowDepOut)

	inRangeOut := make(map[string]sqlJSONPredicateKind)
	collectScanColumnPredicates(scan, []*plan.Expr{
		sqlJSONTestNamedFunc("in_range", sqlJSONTestCol(0, 0, "t.a"), lit, lit, lit),
	}, inRangeOut)
	require.Equal(t, map[string]sqlJSONPredicateKind{"a": predRange}, inRangeOut)

	require.Empty(t, resolveScanColName(scan, nil))
	require.Equal(t, "c", resolveScanColName(scan, &plan.ColRef{ColPos: 2, Name: " db.t.c "}))
	require.Equal(t, "plain", resolveScanColName(nil, &plan.ColRef{ColPos: 0, Name: "plain"}))
	require.Equal(t, "t.", resolveScanColName(nil, &plan.ColRef{ColPos: 0, Name: "t."}))
}
