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
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	statspb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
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

func sqlJSONTestFuncID(name string) (int32, bool) {
	ids := map[string]int32{
		"=":               function.EQUAL,
		">":               function.GREAT_THAN,
		">=":              function.GREAT_EQUAL,
		"<":               function.LESS_THAN,
		"<=":              function.LESS_EQUAL,
		"between":         function.BETWEEN,
		"and":             function.AND,
		"or":              function.OR,
		"in":              function.IN,
		"in_range":        function.IN_RANGE,
		"prefix_eq":       function.PREFIX_EQ,
		"prefix_in":       function.PREFIX_IN,
		"prefix_between":  function.PREFIX_BETWEEN,
		"prefix_in_range": function.PREFIX_IN_RANGE,
		"serial":          function.SERIAL,
		"serial_full":     function.SERIAL_FULL,
		"like":            function.LIKE,
		"+":               function.PLUS,
		"rand":            function.RANDOM,
	}
	fid, ok := ids[name]
	return fid, ok
}

func sqlJSONTestFuncExpr(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
	t.Helper()
	fid, ok := sqlJSONTestFuncID(name)
	require.True(t, ok, "unsupported test function %q", name)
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

func TestBuildSQLJSONPlanRealSetOperations(t *testing.T) {
	join := "SELECT n.n_name, r.r_name FROM nation n LEFT JOIN region r ON n.n_regionkey = r.r_regionkey"
	scan := "SELECT m.n_name, m.n_name FROM nation m"
	for _, tc := range []struct {
		name, sql    string
		kind         plan.Node_NodeType
		materialized bool
	}{
		{"reviewer_union_all", join + " UNION ALL " + scan, plan.Node_UNION_ALL, false},
		{"reversed_union_all", scan + " UNION ALL " + join, plan.Node_UNION_ALL, false},
		{"two_joins", join + " UNION ALL " + join, plan.Node_UNION_ALL, false},
		{"scan_and_literal", "SELECT n.n_name FROM nation n UNION ALL SELECT 'x'", plan.Node_UNION_ALL, false},
		{"union", join + " UNION " + scan, plan.Node_UNION, false},
		{"intersect", join + " INTERSECT " + scan, plan.Node_INTERSECT, false},
		{"intersect_all", join + " INTERSECT ALL " + scan, plan.Node_INTERSECT_ALL, false},
		{"minus", join + " MINUS " + scan, plan.Node_MINUS, false},
		{"minus_all", join + " MINUS ALL " + scan, plan.Node_MINUS_ALL, false},
		{"except", join + " EXCEPT " + scan, plan.Node_MINUS, false},
		{"except_all", join + " EXCEPT ALL " + scan, plan.Node_MINUS_ALL, false},
		{"derived_join", "SELECT u.n_name, r.r_name FROM (SELECT n_name FROM nation UNION ALL SELECT 'x') u LEFT JOIN region r ON u.n_name = r.r_name", plan.Node_UNION_ALL, false},
		{"materialized_cte", "WITH c AS (SELECT n_name, RAND() AS k FROM nation UNION ALL SELECT 'x', RAND()) SELECT a.n_name, b.n_name FROM c a LEFT JOIN c b ON a.k = b.k", plan.Node_UNION_ALL, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "EXPLAIN FORMAT=JSON "+tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			opt := planpkg.NewMockOptimizer(true, newPlanTestProcess(t))
			p, err := planpkg.BuildPlan(opt.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			q := p.GetQuery()
			require.NotNil(t, q)

			data, err := BuildSQLJSONPlan(t.Context(), q)
			require.NoError(t, err)
			var decoded sqlJSONPlan
			require.NoError(t, json.Unmarshal(data, &decoded))
			require.Nil(t, decoded.QueryBlock.Table, string(data))
			require.Empty(t, decoded.QueryBlock.NestedLoop, string(data))

			reachable := requireSQLJSONPlanGraph(t, q, decoded.MatrixOne)
			var foundSet bool
			var sinkScans int
			for _, node := range reachable {
				if node.NodeType == tc.kind && node.ExtraOptions != planpkg.RegularIndexMergeOption {
					foundSet = true
				}
				if node.NodeType == plan.Node_SINK_SCAN {
					sinkScans++
				}
			}
			require.True(t, foundSet, "expected a genuine %s in the reachable plan", tc.kind)
			if tc.materialized {
				require.Greater(t, len(q.Steps), 1)
				require.GreaterOrEqual(t, sinkScans, 2)
			}
		})
	}
}

func TestBuildSQLJSONPlanRealRecursiveCTE(t *testing.T) {
	const anchor = "WITH RECURSIVE r(d, n) AS (SELECT n_nationkey, 0 FROM nation"
	const joinedMember = "SELECT b.r_regionkey, r.n + 1 FROM r JOIN nation a ON r.d = a.n_nationkey JOIN region b ON b.r_regionkey = a.n_regionkey WHERE r.n < 3"
	for _, tc := range []struct {
		name, union, member, mode string
		scans, joins              int
	}{
		{"union_all_join", "UNION ALL", joinedMember, "ALL", 3, 2},
		{"union_distinct_join", "UNION", joinedMember, "DISTINCT", 3, 2},
		{"single_table_anchor", "UNION ALL", "SELECT d, n + 1 FROM r WHERE n < 3", "ALL", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "EXPLAIN FORMAT=JSON " + anchor + " " + tc.union + " " + tc.member + ") SELECT d, n FROM r"
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			opt := planpkg.NewMockOptimizer(true, newPlanTestProcess(t))
			p, err := planpkg.BuildPlan(opt.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			q := p.GetQuery()
			require.NotNil(t, q)

			data, err := BuildSQLJSONPlan(t.Context(), q)
			require.NoError(t, err)
			var decoded sqlJSONPlan
			require.NoError(t, json.Unmarshal(data, &decoded))
			reachable := requireSQLJSONPlanGraph(t, q, decoded.MatrixOne)
			var cte *plan.Node
			var scans, joins, feedbackScans int
			for _, node := range reachable {
				switch node.NodeType {
				case plan.Node_RECURSIVE_CTE:
					require.Nil(t, cte)
					cte = node
				case plan.Node_RECURSIVE_SCAN:
					feedbackScans++
				case plan.Node_TABLE_SCAN:
					scans++
				case plan.Node_JOIN:
					joins++
				}
			}
			require.NotNil(t, cte)
			require.Len(t, cte.SourceStep, 2)
			require.Positive(t, feedbackScans)
			require.Equal(t, tc.scans, scans)
			require.Equal(t, tc.joins, joins)
			require.Equal(t, tc.mode == "DISTINCT", cte.RecursiveUnionDistinct)
			for _, node := range decoded.MatrixOne.Nodes {
				if node.ID == strconv.Itoa(int(cte.NodeId)) {
					require.Contains(t, node.Expressions, "recursive_union_mode="+tc.mode)
				}
			}
			require.Nil(t, decoded.QueryBlock.Table, string(data))
			require.Empty(t, decoded.QueryBlock.NestedLoop, string(data))
		})
	}
}

// Check every step root, reachable node, child edge and source-step reference
// independently of query_block. The optimizer may retain unreachable nodes.
func requireSQLJSONPlanGraph(t *testing.T, q *plan.Query, graph sqlJSONMatrixOne) map[int32]*plan.Node {
	t.Helper()
	byID := make(map[int32]*plan.Node, len(q.Nodes))
	for _, node := range q.Nodes {
		if node != nil {
			byID[node.NodeId] = node
		}
	}
	reachable := make(map[int32]*plan.Node)
	var expectedEdges []sqlJSONEdge
	var walk func(int32)
	walk = func(id int32) {
		if reachable[id] != nil {
			return
		}
		node := byID[id]
		require.NotNil(t, node)
		reachable[id] = node
		for _, child := range node.Children {
			expectedEdges = append(expectedEdges, sqlJSONEdge{From: strconv.Itoa(int(child)), To: strconv.Itoa(int(id))})
			walk(child)
		}
	}
	require.Len(t, graph.Steps, len(q.Steps))
	for i, rootRef := range q.Steps {
		root := q.Nodes[rootRef].NodeId
		require.Equal(t, sqlJSONStep{Step: i, Root: strconv.Itoa(int(root))}, graph.Steps[i])
		walk(root)
	}
	require.Len(t, graph.Nodes, len(reachable))
	expectedIDs := make([]string, 0, len(reachable))
	for id := range reachable {
		expectedIDs = append(expectedIDs, strconv.Itoa(int(id)))
	}
	actualIDs := make([]string, 0, len(graph.Nodes))
	for _, node := range graph.Nodes {
		actualIDs = append(actualIDs, node.ID)
		id, err := strconv.Atoi(node.ID)
		require.NoError(t, err)
		require.NotNil(t, reachable[int32(id)])
		require.Equal(t, append([]int32(nil), reachable[int32(id)].SourceStep...), node.SourceSteps)
	}
	require.ElementsMatch(t, expectedIDs, actualIDs)
	require.ElementsMatch(t, expectedEdges, graph.Edges)
	return reachable
}

func TestBuildSQLJSONPlanSetOperationSteps(t *testing.T) {
	scan := &plan.Node{NodeId: 3, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "t"}}
	nodes := []*plan.Node{
		{NodeId: 0, NodeType: plan.Node_UNION_ALL, Children: []int32{1, 2}},
		{NodeId: 1, NodeType: plan.Node_VALUE_SCAN},
		{NodeId: 2, NodeType: plan.Node_VALUE_SCAN},
		scan,
	}
	t.Run("unconsumed_set_step", func(t *testing.T) {
		q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0, 3}, Nodes: nodes}
		data, err := BuildSQLJSONPlan(t.Context(), q)
		require.NoError(t, err)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.Nil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		requireSQLJSONPlanGraph(t, q, decoded.MatrixOne)
	})
	t.Run("unreachable_set_node", func(t *testing.T) {
		q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{3}, Nodes: nodes}
		data, err := BuildSQLJSONPlan(t.Context(), q)
		require.NoError(t, err)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.NotNil(t, decoded.QueryBlock.Table)
		require.Equal(t, "t", decoded.QueryBlock.Table.TableName)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		requireSQLJSONPlanGraph(t, q, decoded.MatrixOne)
	})
	t.Run("shared_sink_dag", func(t *testing.T) {
		q := &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{3},
			Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_UNION_ALL, Children: []int32{1, 2}},
				{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "t"}},
				{NodeId: 2, NodeType: plan.Node_VALUE_SCAN},
				{NodeId: 3, NodeType: plan.Node_SINK, Children: []int32{0}},
			},
		}
		// Each step consumes the preceding sink twice. The graph grows
		// linearly even though expanding it into a tree doubles the accesses.
		for i := 0; i < 10; i++ {
			id := int32(len(q.Nodes))
			q.Nodes = append(q.Nodes,
				&plan.Node{NodeId: id, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{int32(i)}},
				&plan.Node{NodeId: id + 1, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{int32(i)}},
				&plan.Node{NodeId: id + 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{id, id + 1}},
				&plan.Node{NodeId: id + 3, NodeType: plan.Node_SINK, Children: []int32{id + 2}},
			)
			q.Steps = append(q.Steps, id+3)
		}
		data, err := BuildSQLJSONPlan(t.Context(), q)
		require.NoError(t, err)
		var decoded sqlJSONPlan
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.Nil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		requireSQLJSONPlanGraph(t, q, decoded.MatrixOne)
	})
}

func sqlJSONTestCol(relPos, colPos int32, name string) *plan.Expr {
	return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: relPos, ColPos: colPos, Name: name}}}
}

// sqlJSONTestNamedFunc builds a function expression carrying a real encoded
// function overload ID matching the operator name.
func sqlJSONTestNamedFunc(name string, args ...*plan.Expr) *plan.Expr {
	fid, ok := sqlJSONTestFuncID(name)
	if !ok {
		panic("unsupported test function: " + name)
	}
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0), ObjName: name},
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
			NodeId:   0,
			NodeType: plan.Node_TABLE_SCAN,
			ObjRef:   &plan.ObjectRef{ObjName: "t"},
			FilterList: []*plan.Expr{{
				Typ: plan.Type{Id: int32(types.T_bool)},
				Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{
						Obj:     function.EncodeOverloadID(function.FUNCTION_END_NUMBER+1, 0),
						ObjName: "no_such_function",
					},
					Args: []*plan.Expr{sqlJSONTestCol(0, 0, "t.a")},
				}},
			}},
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
	tbl, err = b.buildQueryBlockTable(&sqlJSONTableAccess{indexScans: []*plan.Node{idx}})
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
	merged := mergeIndexBackLookup([]*sqlJSONTableAccess{{indexScans: []*plan.Node{idxT}}}, []*sqlJSONTableAccess{baseAcc})
	require.Len(t, merged, 1)
	require.Same(t, idxT, merged[0].indexScans[0])
	require.Same(t, base, merged[0].baseScan)

	// One matching and one foreign index: the foreign index is kept as a leftover.
	baseAcc = &sqlJSONTableAccess{baseScan: base}
	merged = mergeIndexBackLookup(
		[]*sqlJSONTableAccess{baseAcc},
		[]*sqlJSONTableAccess{{indexScans: []*plan.Node{idxT}}, {indexScans: []*plan.Node{idxOther}}},
	)
	require.Len(t, merged, 2)
	require.Same(t, idxT, merged[0].indexScans[0])
	require.Same(t, idxOther, merged[1].indexScans[0])

	// No index matches either side: accesses are concatenated unchanged.
	baseAcc = &sqlJSONTableAccess{baseScan: base}
	merged = mergeIndexBackLookup([]*sqlJSONTableAccess{baseAcc}, []*sqlJSONTableAccess{{indexScans: []*plan.Node{idxOther}}})
	require.Len(t, merged, 2)
	require.Empty(t, merged[0].indexScans)

	// Both sides are base scans: nothing is index-only.
	merged = mergeIndexBackLookup([]*sqlJSONTableAccess{{baseScan: base}}, []*sqlJSONTableAccess{{baseScan: base}})
	require.Len(t, merged, 2)

	// A base that already owns an index scan retains both scans.
	first := sqlJSONTestIndexScan(4, "t", "idx_a", "__mo_index_secondary_a", false, "a")
	owned := &sqlJSONTableAccess{baseScan: base, indexScans: []*plan.Node{first}}
	merged = mergeIndexBackLookup([]*sqlJSONTableAccess{owned}, []*sqlJSONTableAccess{{indexScans: []*plan.Node{idxT}}})
	require.Len(t, merged, 1)
	require.Equal(t, []*plan.Node{first, idxT}, merged[0].indexScans)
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
		acc := &sqlJSONTableAccess{indexScans: []*plan.Node{idx}}
		on := sqlJSONTestNamedFunc("=", sqlJSONTestCol(0, 0, "l.id"), sqlJSONTestCol(1, 0, catalog.IndexTableIndexColName))
		c.recordJoinKeyConstraints([]*plan.Expr{on}, left, idx, []*sqlJSONTableAccess{{baseScan: left}}, []*sqlJSONTableAccess{acc})
		require.True(t, acc.drivenByJoin)
		require.True(t, acc.joinIdxKey)
	})

	t.Run("binding-tag fallback", func(t *testing.T) {
		c := sqlJSONTestCollector(b)
		acc := &sqlJSONTableAccess{baseScan: right, indexScans: []*plan.Node{idx}}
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
	require.Equal(t, "x", sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScans: []*plan.Node{aliased}}))

	parentOnly := sqlJSONTestIndexScan(1, "", "i", "__mo_index_secondary_i", false)
	parentOnly.ParentObjRef.ObjName = "p"
	require.Equal(t, "p", sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScans: []*plan.Node{parentOnly}}))
	parentOnly.ParentObjRef = nil
	require.Empty(t, sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScans: []*plan.Node{parentOnly}}))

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
		return &sqlJSONTableAccess{indexScans: []*plan.Node{sqlJSONTestIndexScan(1, "t", "k", "__mo_index_k", unique, parts...)}}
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
	acc.indexScans[0].BlockFilterList = []*plan.Expr{sqlJSONTestNamedFunc("=", keyCol(), sqlJSONTestString("x"))}
	require.Equal(t, "const", classifyIndexScanAccessType(acc, nil))
	acc.drivenByJoin = true
	require.Equal(t, "eq_ref", classifyIndexScanAccessType(acc, nil))

	// A raw string-prefix residual cannot promote a range or IN bound
	// into a unique equality, even when it lives in a different filter list.
	for _, bound := range []*plan.Expr{
		nil,
		sqlJSONTestNamedFunc("in_range", keyCol(), sqlJSONTestString("\x7f"), sqlJSONTestString("\u0080"), sqlJSONTestInt32(2)),
		sqlJSONTestNamedFunc("in", keyCol(), &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			sqlJSONTestString("\x7fa"), sqlJSONTestString("\x7fb"),
		}}}}),
	} {
		acc = newAccess(true, "a")
		acc.indexScans[0].FilterList = []*plan.Expr{sqlJSONTestNamedFunc("prefix_eq", keyCol(), sqlJSONTestString("\x7f"))}
		acc.indexScans[0].BlockFilterList = []*plan.Expr{bound}
		require.Equal(t, "range", classifyIndexScanAccessType(acc, nil))
	}
	acc = newAccess(false, "a")
	acc.indexScans[0].FilterList = []*plan.Expr{sqlJSONTestNamedFunc("=", sqlJSONTestString("x"), keyCol())}
	require.Equal(t, "ref", classifyIndexScanAccessType(acc, nil))
	acc = newAccess(false, "a")
	acc.indexScans[0].FilterList = []*plan.Expr{sqlJSONTestNamedFunc("<=", keyCol(), sqlJSONTestString("x"))}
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
	check(sqlJSONTestNamedFunc("prefix_eq", keyCol(), lit), info(true, "a"), predRange, false)
	check(sqlJSONTestNamedFunc("prefix_eq", keyCol(), lit), info(false, "a"), predRange, false)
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
	keys := collectPossibleKeys(scan, preds, map[string]struct{}{"c": {}}, "idx_c")
	require.Equal(t, []string{"PRIMARY", "idx_c"}, keys)
	keys = collectPossibleKeys(scan, nil, nil, "")
	require.Empty(t, keys)
	keys = collectPossibleKeys(nil, nil, nil, "chosen")
	require.Equal(t, []string{"chosen"}, keys)
	keys = collectPossibleKeys(nil, nil, nil)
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

func TestSQLJSONBoundTableAliasIndexScan(t *testing.T) {
	const (
		secIdxTable      = "__mo_index_secondary_0193c536-0009-7000-8000-000000000001"
		otherSecIdxTable = "__mo_index_secondary_0193c536-0009-7000-8000-000000000002"
	)

	makeIndexScan := func(parentRef *plan.ObjectRef, projectList ...*plan.Expr) *plan.Node {
		node := sqlJSONTestIndexScan(1, "users", "idx_email", secIdxTable, false, "email")
		node.ObjRef.SchemaName = "appdb"
		node.TableDef.DbName = "appdb"
		node.ParentObjRef = parentRef
		node.ProjectList = projectList
		return node
	}

	col := func(colPos int32, name, tbl string) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: colPos, Name: name, TblName: tbl}}}
	}

	t.Run("ignores physical index and parent names and keeps logical alias", func(t *testing.T) {
		node := makeIndexScan(
			&plan.ObjectRef{SchemaName: "appdb", ObjName: "users"},
			col(0, secIdxTable+"."+catalog.IndexTableIndexColName, ""),
			col(0, otherSecIdxTable+"."+catalog.IndexTableIndexColName, ""),
			col(1, "", "appdb."+secIdxTable),
			col(1, "appdb.users.id", ""),
			col(1, "u.id", ""),
		)
		require.Equal(t, "u", sqlJSONBoundTableAlias(node))
		require.Equal(t, "u", sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScans: []*plan.Node{node}}))

		tbl, err := sqlJSONTestBuilder(&plan.Query{Nodes: []*plan.Node{node}}).buildQueryBlockTable(&sqlJSONTableAccess{indexScans: []*plan.Node{node}})
		require.NoError(t, err)
		require.NotNil(t, tbl)
		require.Equal(t, "u", tbl.TableName)
	})

	t.Run("explicit case-variant binding", func(t *testing.T) {
		node := makeIndexScan(
			&plan.ObjectRef{SchemaName: "appdb", ObjName: "users"},
			col(0, "USERS."+catalog.IndexTableIndexColName, "USERS"),
		)
		require.Equal(t, "USERS", sqlJSONBoundTableAlias(node))
		require.Equal(t, "USERS", sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScans: []*plan.Node{node}}))
	})

	t.Run("never leaks internal index table name when unaliased", func(t *testing.T) {
		node := makeIndexScan(
			&plan.ObjectRef{DbName: "appdb", ObjName: "users"},
			col(0, secIdxTable+"."+catalog.IndexTableIndexColName, ""),
			col(0, otherSecIdxTable+"."+catalog.IndexTableIndexColName, ""),
			col(1, "", otherSecIdxTable),
			col(1, "appdb.users.id", ""),
			col(1, "users.id", ""),
		)
		require.Empty(t, sqlJSONBoundTableAlias(node))
		require.Equal(t, "users", sqlJSONQueryBlockTableName(&sqlJSONTableAccess{indexScans: []*plan.Node{node}}))
	})
}

// sqlJSONIndexPlannerContext supplies the same catalog and selective statistics
// as the regular index-merge planner tests, through the real compiler context.
type sqlJSONIndexPlannerContext struct {
	*planpkg.MockCompilerContext
	tables map[string]*plan.TableDef
	stats  map[uint64]*statspb.StatsInfo
	cache  *planpkg.StatsCache
}

func (c *sqlJSONIndexPlannerContext) Resolve(db, table string, snapshot *plan.Snapshot, output *planpkg.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	output.Reset()
	if def := c.tables[table]; def != nil {
		return &plan.ObjectRef{SchemaName: db, ObjName: table, Obj: int64(def.TblId)}, planpkg.DeepCopyTableDef(def, true), nil
	}
	return c.MockCompilerContext.Resolve(db, table, snapshot, output)
}

func (c *sqlJSONIndexPlannerContext) ResolveWithoutTemporaryAlias(db, table string, snapshot *plan.Snapshot, output *planpkg.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	return c.Resolve(db, table, snapshot, output)
}

func (c *sqlJSONIndexPlannerContext) ResolveIndexTableByRef(ref *plan.ObjectRef, name string, snapshot *plan.Snapshot, output *planpkg.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	return c.Resolve(ref.SchemaName, name, snapshot, output)
}

func (c *sqlJSONIndexPlannerContext) ResolveById(id uint64, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	for name, def := range c.tables {
		if def.TblId == id {
			return c.Resolve("tpch", name, snapshot, nil)
		}
	}
	return c.MockCompilerContext.ResolveById(id, snapshot)
}

func (c *sqlJSONIndexPlannerContext) Stats(obj *plan.ObjectRef, _ *plan.Snapshot) (*statspb.StatsInfo, error) {
	if obj == nil {
		return nil, nil
	}
	return c.stats[uint64(obj.Obj)], nil
}

func (c *sqlJSONIndexPlannerContext) GetStatsCache() *planpkg.StatsCache { return c.cache }

func newSQLJSONIndexPlannerContext(t *testing.T) *sqlJSONIndexPlannerContext {
	t.Helper()
	ctx := &sqlJSONIndexPlannerContext{
		MockCompilerContext: planpkg.NewMockCompilerContext(true, newPlanTestProcess(t)),
		tables:              make(map[string]*plan.TableDef),
		stats:               make(map[uint64]*statspb.StatsInfo),
		cache:               planpkg.NewStatsCache(),
	}
	intType := plan.Type{Id: int32(types.T_int32), NotNullable: true}
	keyType := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	column := func(name string, id uint64, typ plan.Type, primary bool) *plan.ColDef {
		return &plan.ColDef{ColId: id, Name: name, OriginName: name, Typ: typ, Primary: primary, Default: &plan.Default{}}
	}
	table := func(name string, id uint64, kind string, cols ...*plan.ColDef) *plan.TableDef {
		names := make(map[string]int32)
		for i, col := range cols {
			names[col.Name] = int32(i)
		}
		return &plan.TableDef{
			TblId: id, Name: name, DbName: "tpch", TableType: kind, Cols: cols,
			Name2ColIndex: names,
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: cols[0].Name, Cols: []uint64{0}, Names: []string{cols[0].Name}},
		}
	}
	base := table("index_hint_t", 25356, catalog.SystemOrdinaryRel,
		column("id", 0, intType, true), column("a", 1, intType, false), column("b", 2, intType, false))
	ctx.tables[base.Name] = base
	for i, index := range []*plan.IndexDef{
		{IndexName: "idx_a", Parts: []string{"a", catalog.CreateAlias("id")}},
		{IndexName: "idx_b", Parts: []string{"b", catalog.CreateAlias("id")}},
		{IndexName: "idx_ab", Parts: []string{"a", "b", catalog.CreateAlias("id")}},
		{IndexName: "uq_a", Parts: []string{"a"}, Unique: true},
		{IndexName: "uq_ab", Parts: []string{"a", "b"}, Unique: true},
	} {
		index.IndexTableName = catalog.IndexTableNamePrefix + index.IndexName
		index.TableExist = true
		base.Indexes = append(base.Indexes, index)
		typ := keyType
		if len(index.Parts) == 1 {
			typ = intType
		}
		ctx.tables[index.IndexTableName] = table(index.IndexTableName, uint64(25357+i), catalog.SystemIndexRel,
			column(catalog.IndexTableIndexColName, 0, typ, true), column(catalog.IndexTablePrimaryColName, 1, intType, false))
	}

	for name, def := range ctx.tables {
		stats := planpkg.NewStatsInfo()
		stats.TableName, stats.TableCnt = name, 200000
		stats.BlockNumber, stats.AccurateObjectNumber = 25, 1
		stats.NdvMap = map[string]float64{"id": 200000, "a": 500, "b": 200000,
			catalog.IndexTableIndexColName: 200000, catalog.IndexTablePrimaryColName: 200000}
		stats.SizeMap = map[string]uint64{"id": 800000, "a": 800000, "b": 800000,
			catalog.IndexTableIndexColName: 2400000, catalog.IndexTablePrimaryColName: 800000}
		stats.DataTypeMap = map[string]uint64{"id": uint64(types.T_int32), "a": uint64(types.T_int32), "b": uint64(types.T_int32)}
		stats.MinValMap = map[string]float64{"id": 1, "a": 0, "b": 1}
		stats.MaxValMap = map[string]float64{"id": 200000, "a": 499, "b": 200000}
		ctx.stats[def.TblId] = stats
		ctx.cache.Set(def.TblId, stats)
	}
	return ctx
}

func buildRealSQLJSONIndexPlan(t *testing.T, ctx *sqlJSONIndexPlannerContext, sql string) (*plan.Query, sqlJSONPlan) {
	t.Helper()
	stmt, err := mysql.ParseOne(context.Background(), "EXPLAIN FORMAT=JSON "+sql, 1)
	require.NoError(t, err, sql)
	defer stmt.Free()
	p, err := planpkg.BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err, sql)
	q := p.GetQuery()
	require.NotNil(t, q)
	data, err := BuildSQLJSONPlan(context.Background(), q)
	require.NoError(t, err, sql)
	var decoded sqlJSONPlan
	require.NoError(t, json.Unmarshal(data, &decoded), string(data))
	return q, decoded
}

func TestBuildSQLJSONPlanRealLateGroupFetchAliases(t *testing.T) {
	for _, tc := range []struct {
		name, column, reference string
	}{
		{"plain", "wide", "u.wide"},
		{"quoted_dotted", "wide.col", "u.`wide.col`"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newSQLJSONIndexPlannerContext(t)
			table := ctx.tables["index_hint_t"]
			table.Indexes = nil
			col := table.Cols[2]
			col.Name, col.OriginName = tc.column, tc.column
			col.Typ = plan.Type{Id: int32(types.T_varchar), Width: 128}
			delete(table.Name2ColIndex, "b")
			table.Name2ColIndex[tc.column] = 2
			stats := ctx.stats[table.TblId]
			stats.NdvMap[tc.column] = stats.TableCnt
			stats.SizeMap[tc.column] = uint64(stats.TableCnt) * 128
			stats.DataTypeMap[tc.column] = uint64(types.T_varchar)

			sql := "SELECT u.id, " + tc.reference + ", SUM(v.id) AS total FROM index_hint_t u " +
				"JOIN index_hint_t v ON u.id=v.a GROUP BY u.id, " + tc.reference + " ORDER BY total DESC LIMIT 1"
			q, decoded := buildRealSQLJSONIndexPlan(t, ctx, sql)
			reachable := requireSQLJSONPlanGraph(t, q, decoded.MatrixOne)
			var fetch *plan.Node
			for _, node := range reachable {
				if node.LateGroupFetch {
					require.Nil(t, fetch)
					fetch = node
				}
			}
			require.NotNil(t, fetch, "the optimizer must choose late group fetch")
			require.Equal(t, plan.Node_TABLE_SCAN, fetch.NodeType)
			require.Len(t, fetch.ProjectList, 2)
			for _, expr := range fetch.ProjectList {
				col := expr.GetCol()
				require.NotNil(t, col)
				require.Equal(t, "u", col.TblName)
			}
			require.Nil(t, decoded.QueryBlock.Table)
			require.Len(t, decoded.QueryBlock.NestedLoop, 3)
			aliases := make([]string, 0, len(decoded.QueryBlock.NestedLoop))
			for _, entry := range decoded.QueryBlock.NestedLoop {
				require.NotNil(t, entry.Table)
				aliases = append(aliases, entry.Table.TableName)
			}
			require.Equal(t, []string{"u", "v", "u"}, aliases)
		})
	}
}

func TestExplainTextRealCoveringIndexScan(t *testing.T) {
	ctx := newSQLJSONIndexPlannerContext(t)
	for _, tc := range []struct {
		name, sql, table, predicate string
	}{
		{"costed", "SELECT id,a FROM index_hint_t WHERE a = 9", "index_hint_t", "prefix_eq"},
		{"hinted", "SELECT a FROM index_hint_t FORCE INDEX(idx_a) WHERE a = 1", "index_hint_t", "prefix_eq"},
		{"aliased", "SELECT a FROM index_hint_t AS u FORCE INDEX(idx_a) WHERE a = 1", "u", "prefix_eq"},
		{"range", "SELECT a FROM index_hint_t AS u FORCE INDEX(idx_a) WHERE a BETWEEN 100 AND 200", "u", "prefix_between"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "EXPLAIN "+tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := planpkg.BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			q := p.GetQuery()
			require.NotNil(t, q)

			buffer := NewExplainDataBuffer()
			require.NoError(t, NewExplainQueryImpl(q).ExplainPlan(t.Context(), buffer, NewExplainDefaultOptions()))
			var filters []string
			for _, line := range buffer.Lines {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "Filter Cond:") || strings.HasPrefix(line, "Block Filter Cond:") {
					filters = append(filters, line)
				}
			}
			predicate := tc.predicate + "(" + catalog.IndexTableIndexColName + ")"
			require.Equal(t, []string{"Filter Cond: " + predicate, "Block Filter Cond: " + predicate}, filters)

			var scans []*plan.Node
			for _, node := range q.Nodes {
				if node.IndexScanInfo.IsIndexScan {
					scans = append(scans, node)
				}
			}
			require.Len(t, scans, 1)
			scan := scans[0]
			require.Equal(t, "idx_a", scan.IndexScanInfo.IndexName)
			require.NotEmpty(t, scan.ProjectList)
			for _, expr := range scan.ProjectList {
				col := expr.GetCol()
				require.NotNil(t, col)
				require.Equal(t, scan.TableDef.Name+"."+scan.TableDef.Cols[col.ColPos].Name, col.Name)
				require.Equal(t, tc.table, col.TblName)
			}
		})
	}
}

func TestBuildSQLJSONPlanRealOrdinaryScanBinding(t *testing.T) {
	ctx := newSQLJSONIndexPlannerContext(t)
	for _, projection := range []string{"__mo_index_user.id", "1"} {
		t.Run(projection, func(t *testing.T) {
			q, decoded := buildRealSQLJSONIndexPlan(t, ctx, "SELECT "+projection+" FROM index_hint_t AS __mo_index_user")
			require.NotNil(t, decoded.QueryBlock.Table)
			require.Equal(t, "__mo_index_user", decoded.QueryBlock.Table.TableName)
			var scans []*plan.Node
			for _, node := range q.Nodes {
				if node.NodeType == plan.Node_TABLE_SCAN {
					scans = append(scans, node)
				}
			}
			require.Len(t, scans, 1)
			require.False(t, scans[0].IndexScanInfo.IsIndexScan)
			require.NotEmpty(t, scans[0].ProjectList)
			for _, expr := range scans[0].ProjectList {
				require.Equal(t, "__mo_index_user", expr.GetCol().GetTblName())
			}
		})
	}
}

func TestBuildSQLJSONPlanRealCoveringAliases(t *testing.T) {
	ctx := newSQLJSONIndexPlannerContext(t)
	_, ordinary := buildRealSQLJSONIndexPlan(t, ctx, "SELECT __mo_index_user.id FROM index_hint_t AS __mo_index_user")
	require.NotNil(t, ordinary.QueryBlock.Table)
	require.Equal(t, "__mo_index_user", ordinary.QueryBlock.Table.TableName)
	var names []string
	for _, node := range ordinary.MatrixOne.Nodes {
		if node.TableName != "" {
			names = append(names, node.TableName)
		}
	}
	require.Equal(t, []string{"__mo_index_user"}, names)
	for _, tc := range []struct{ index, predicate, projection string }{
		{"idx_a", "u.a=1", "u.a"},
		{"uq_a", "u.a=1", "u.a"},
		{"idx_ab", "u.a=1 AND u.b=2", "u.a,u.b"},
		{"uq_ab", "u.a=1 AND u.b=2", "u.a,u.b"},
	} {
		t.Run(tc.index, func(t *testing.T) {
			_, decoded := buildRealSQLJSONIndexPlan(t, ctx, "SELECT "+tc.projection+" FROM index_hint_t AS u FORCE INDEX ("+tc.index+") WHERE "+tc.predicate)
			require.NotNil(t, decoded.QueryBlock.Table)
			require.Equal(t, "u", decoded.QueryBlock.Table.TableName)
			require.Equal(t, tc.index, decoded.QueryBlock.Table.Key)
			switch tc.index {
			case "uq_ab":
				require.Equal(t, "const", decoded.QueryBlock.Table.AccessType)
			case "idx_ab":
				// The implicit PK suffix makes this an encoded tuple prefix.
				require.Contains(t, []string{"ref", "range"}, decoded.QueryBlock.Table.AccessType)
			}
			var scans []string
			for _, node := range decoded.MatrixOne.Nodes {
				if node.TableName != "" {
					scans = append(scans, node.TableName)
				}
			}
			require.Equal(t, []string{"index_hint_t." + tc.index}, scans)
		})
	}
	_, prefixed := buildRealSQLJSONIndexPlan(t, ctx, "SELECT __mo_index_user.a FROM index_hint_t AS __mo_index_user FORCE INDEX(idx_a) WHERE __mo_index_user.a=1")
	require.NotNil(t, prefixed.QueryBlock.Table)
	require.Equal(t, "__mo_index_user", prefixed.QueryBlock.Table.TableName)
	require.Equal(t, "idx_a", prefixed.QueryBlock.Table.Key)

	_, fallback := buildRealSQLJSONIndexPlan(t, ctx, "SELECT u.a FROM index_hint_t AS u FORCE INDEX FOR ORDER BY(idx_a) ORDER BY u.a LIMIT 10")
	require.NotNil(t, fallback.QueryBlock.Table)
	require.Equal(t, "u", fallback.QueryBlock.Table.TableName)
	require.Equal(t, "idx_a", fallback.QueryBlock.Table.Key)

	_, joined := buildRealSQLJSONIndexPlan(t, ctx, "SELECT u1.a,u2.a FROM (SELECT id,a FROM index_hint_t AS u1 FORCE INDEX FOR ORDER BY(idx_a) ORDER BY a LIMIT 10) AS u1 JOIN (SELECT id,a FROM index_hint_t AS u2 FORCE INDEX FOR ORDER BY(idx_a) ORDER BY a LIMIT 10) AS u2 ON u1.id=u2.id")
	require.Len(t, joined.QueryBlock.NestedLoop, 2)
	require.ElementsMatch(t, []string{"u1", "u2"}, []string{joined.QueryBlock.NestedLoop[0].Table.TableName, joined.QueryBlock.NestedLoop[1].Table.TableName})
	for _, entry := range joined.QueryBlock.NestedLoop {
		require.Equal(t, "idx_a", entry.Table.Key, "%+v", joined.MatrixOne.Nodes)
	}
	var joinScans []string
	for _, node := range joined.MatrixOne.Nodes {
		if node.TableName != "" {
			joinScans = append(joinScans, node.TableName)
		}
	}
	require.Equal(t, []string{"index_hint_t.idx_a", "index_hint_t.idx_a"}, joinScans)
}

func TestBuildSQLJSONPlanRealCoveringDottedColumnAliases(t *testing.T) {
	ctx := newSQLJSONIndexPlannerContext(t)
	base := ctx.tables["index_hint_t"]
	delete(ctx.tables, base.Name)
	base.Name = "t"
	ctx.tables[base.Name] = base
	base.Cols = append([]*plan.ColDef{{
		ColId: 3, Name: "x.y", OriginName: "x.y", Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{},
	}}, base.Cols...)
	for i, col := range base.Cols {
		base.Name2ColIndex[col.Name] = int32(i)
	}
	base.Indexes = base.Indexes[:2]
	stats := ctx.stats[base.TblId]
	stats.TableName = base.Name
	stats.SizeMap["x.y"] = 800000

	for _, tc := range []struct {
		name, sql, table string
		keys             []string
	}{
		{"costed_alias", "SELECT u.a FROM t AS u WHERE u.a=1", "u", []string{"idx_a"}},
		{"costed_unaliased", "SELECT a FROM t WHERE a=1", "t", []string{"idx_a"}},
		{"hinted_alias", "SELECT u.a FROM t AS u FORCE INDEX(idx_a) WHERE u.a=1", "u", []string{"idx_a"}},
		{"hinted_unaliased", "SELECT a FROM t FORCE INDEX(idx_a) WHERE a=1", "t", []string{"idx_a"}},
		{"qualified_unaliased", "SELECT a FROM tpch.t FORCE INDEX(idx_a) WHERE a = 1", "t", []string{"idx_a"}},
		{"quoted_alias", "SELECT a FROM tpch.t AS `tpch.t` FORCE INDEX(idx_a) WHERE a = 1", "tpch.t", []string{"idx_a"}},
		{"quoted_literal_alias", "SELECT 1 FROM tpch.t AS `tpch.t` FORCE INDEX(idx_a) WHERE a = 1", "tpch.t", []string{"idx_a"}},
		{"order_hint", "SELECT u.a FROM t AS u FORCE INDEX FOR ORDER BY(idx_a) ORDER BY u.a LIMIT 10", "u", []string{"idx_a"}},
		{"merge_alias", "SELECT u.id FROM t AS u WHERE u.a=3 OR u.b=10", "u", []string{"idx_a", "idx_b"}},
		{"merge_unaliased", "SELECT id FROM t WHERE a=3 OR b=10", "t", []string{"idx_a", "idx_b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, decoded := buildRealSQLJSONIndexPlan(t, ctx, tc.sql)
			tbl := decoded.QueryBlock.Table
			require.NotNil(t, tbl)
			require.ElementsMatch(t, tc.keys, strings.Split(tbl.Key, ","))
			var scans []string
			for _, node := range decoded.MatrixOne.Nodes {
				if node.Operator == IndexTableScan {
					require.True(t, strings.HasPrefix(node.TableName, "t."), node.TableName)
					scans = append(scans, strings.TrimPrefix(node.TableName, "t."))
				}
				require.NotEqual(t, TableScan, node.Operator)
			}
			require.ElementsMatch(t, tc.keys, scans)
			for _, node := range q.Nodes {
				if node.IndexScanInfo.IsIndexScan {
					require.NotEmpty(t, node.ProjectList)
					for _, expr := range node.ProjectList {
						require.NotNil(t, expr.GetCol())
						require.Equal(t, tc.table, expr.GetCol().GetTblName())
					}
				}
			}
			require.Equal(t, tc.table, tbl.TableName)
		})
	}
}

func TestBuildSQLJSONPlanRealCoveringLiteralAliases(t *testing.T) {
	ctx := newSQLJSONIndexPlannerContext(t)
	for _, tc := range []struct {
		name, from, table string
	}{
		{"hidden_prefix", "index_hint_t AS __mo_index_user", "__mo_index_user"},
		{"ordinary", "index_hint_t AS u", "u"},
		{"unaliased", "index_hint_t", "index_hint_t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, decoded := buildRealSQLJSONIndexPlan(t, ctx, "SELECT 1 FROM "+tc.from+" FORCE INDEX(idx_a) WHERE "+tc.table+".a=1")
			tbl := decoded.QueryBlock.Table
			require.NotNil(t, tbl)
			require.Equal(t, "idx_a", tbl.Key)
			var scans []string
			for _, node := range decoded.MatrixOne.Nodes {
				if node.TableName != "" {
					scans = append(scans, node.TableName)
				}
			}
			require.Equal(t, []string{"index_hint_t.idx_a"}, scans)
			require.Equal(t, tc.table, tbl.TableName)
			for _, node := range q.Nodes {
				if node.IndexScanInfo.IsIndexScan {
					require.Len(t, node.ProjectList, 1)
					require.Equal(t, tc.table, node.ProjectList[0].GetCol().GetTblName())
				}
			}
		})
	}
}

func TestBuildSQLJSONPlanRealIndexMerge(t *testing.T) {
	for _, tc := range []struct {
		name, sql        string
		keys             []string
		backfill, joined bool
	}{
		{"covering_two", "SELECT id FROM index_hint_t WHERE a=3 OR b=10", []string{"idx_a", "idx_b"}, false, false},
		{"covering_three", "SELECT id FROM index_hint_t AS u FORCE INDEX(idx_a,idx_b,idx_ab) WHERE a=3 OR b=10 OR (a=7 AND b=20)", []string{"idx_a", "idx_b", "idx_ab"}, false, false},
		{"backfill_two", "SELECT a,b FROM index_hint_t FORCE INDEX(idx_a,idx_b) WHERE a=3 OR b=10", []string{"idx_a", "idx_b"}, true, false},
		{"backfill_three", "SELECT a,b FROM index_hint_t FORCE INDEX(idx_a,idx_b,idx_ab) WHERE a=3 OR b=10 OR (a=7 AND b=20)", []string{"idx_a", "idx_b", "idx_ab"}, true, false},
		{"user_join", "SELECT u.id,r.r_name FROM (SELECT id FROM index_hint_t AS u WHERE a=3 OR b=10 ORDER BY id LIMIT 100) AS u LEFT JOIN region r ON u.id=r.r_regionkey", []string{"idx_a", "idx_b"}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newSQLJSONIndexPlannerContext(t)
			base := ctx.tables["index_hint_t"]
			// Match the planner fixture: the two-branch query has two indexes;
			// the three-branch query adds the composite candidate.
			base.Indexes = base.Indexes[:len(tc.keys)]
			q, decoded := buildRealSQLJSONIndexPlan(t, ctx, tc.sql)
			reachable := requireSQLJSONPlanGraph(t, q, decoded.MatrixOne)
			var merge, internalUnionAll bool
			for _, node := range reachable {
				if node.NodeType == plan.Node_UNION && node.ExtraOptions == planpkg.RegularIndexMergeOption {
					merge = true
				}
				if node.NodeType == plan.Node_UNION_ALL {
					internalUnionAll = true
				}
			}
			require.True(t, merge, "%+v", decoded.MatrixOne.Nodes)
			require.Equal(t, len(tc.keys) > 2, internalUnionAll)
			tbl := decoded.QueryBlock.Table
			if tc.joined {
				require.Nil(t, tbl)
				require.Len(t, decoded.QueryBlock.NestedLoop, 2)
				for _, item := range decoded.QueryBlock.NestedLoop {
					if item.Table.TableName == "u" {
						tbl = item.Table
					}
				}
			} else {
				require.Empty(t, decoded.QueryBlock.NestedLoop)
			}
			require.NotNil(t, tbl)
			name := "index_hint_t"
			if tc.name == "covering_three" || tc.joined {
				name = "u"
			}
			require.Equal(t, name, tbl.TableName)
			require.Equal(t, "index_merge", tbl.AccessType, "%+v", decoded.MatrixOne.Nodes)
			require.ElementsMatch(t, tc.keys, strings.Split(tbl.Key, ","))
			for _, key := range tc.keys {
				require.Contains(t, tbl.PossibleKeys, key)
			}
			var indexNames []string
			var baseScan bool
			for _, node := range decoded.MatrixOne.Nodes {
				if node.Operator == IndexTableScan {
					indexNames = append(indexNames, strings.TrimPrefix(node.TableName, "index_hint_t."))
				}
				if node.Operator == TableScan && (node.TableName == "tpch.index_hint_t" || node.TableName == "u") {
					baseScan = true
				}
			}
			require.ElementsMatch(t, tc.keys, indexNames)
			require.Equal(t, tc.backfill, baseScan)
		})
	}
	t.Run("sql_union", func(t *testing.T) {
		ctx := newSQLJSONIndexPlannerContext(t)
		_, decoded := buildRealSQLJSONIndexPlan(t, ctx, "SELECT id FROM index_hint_t FORCE INDEX(idx_a) WHERE a=3 UNION SELECT id FROM index_hint_t FORCE INDEX(idx_b) WHERE b=10")
		require.Nil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		var scans int
		for _, node := range decoded.MatrixOne.Nodes {
			if node.Operator == IndexTableScan {
				scans++
			}
		}
		require.Equal(t, 2, scans)
	})
	t.Run("sql_union_with_index_merge", func(t *testing.T) {
		ctx := newSQLJSONIndexPlannerContext(t)
		base := ctx.tables["index_hint_t"]
		base.Indexes = base.Indexes[:2]
		q, decoded := buildRealSQLJSONIndexPlan(t, ctx, "SELECT id FROM index_hint_t WHERE a=3 OR b=10 UNION ALL SELECT 0")
		require.Nil(t, decoded.QueryBlock.Table)
		require.Empty(t, decoded.QueryBlock.NestedLoop)
		reachable := requireSQLJSONPlanGraph(t, q, decoded.MatrixOne)
		var merge, userUnion bool
		for _, node := range reachable {
			if node.NodeType == plan.Node_UNION && node.ExtraOptions == planpkg.RegularIndexMergeOption {
				merge = true
			}
			if node.NodeType == plan.Node_UNION_ALL {
				userUnion = true
			}
		}
		require.True(t, merge)
		require.True(t, userUnion)
	})
}

func TestBuildSQLJSONPlanRealRawUniquePrefix(t *testing.T) {
	ctx := newSQLJSONIndexPlannerContext(t)
	base := ctx.tables["index_hint_t"]
	unique := base.Indexes[3]
	typ := plan.Type{Id: int32(types.T_varchar), Width: 40, NotNullable: true}
	base.Cols[1].Typ = typ
	base.Indexes = []*plan.IndexDef{unique}
	ctx.tables[unique.IndexTableName].Cols[0].Typ = typ
	q, decoded := buildRealSQLJSONIndexPlan(t, ctx, "SELECT a FROM index_hint_t FORCE INDEX(uq_a) WHERE a LIKE '\x7f%'")
	require.NotNil(t, decoded.QueryBlock.Table)
	require.Equal(t, "uq_a", decoded.QueryBlock.Table.Key)
	require.Equal(t, "range", decoded.QueryBlock.Table.AccessType)
	var filters []string
	for _, node := range q.Nodes {
		if node.IndexScanInfo.IsIndexScan {
			for _, expr := range node.FilterList {
				if f := expr.GetF(); f != nil {
					filters = append(filters, f.Func.ObjName)
				}
			}
		}
	}
	require.Contains(t, filters, "in_range")
	require.Contains(t, filters, "prefix_eq")
}
