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

package explain

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	planpkg "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func sqlJSONTestColumn(name string) *plan.ColDef {
	return &plan.ColDef{
		Name:       name,
		OriginName: name,
		Typ:        plan.Type{Id: int32(types.T_int32)},
	}
}

func sqlJSONTestVarcharColumn(name string) *plan.ColDef {
	return &plan.ColDef{
		Name:       name,
		OriginName: name,
		Typ:        plan.Type{Id: int32(types.T_varchar), Width: 50},
	}
}

func sqlJSONTestInt32(value int32) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_I32Val{I32Val: value},
		}},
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

func TestBuildSQLJSONPlanHasCoreShapeAndFiniteStats(t *testing.T) {
	query := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{
			{
				NodeId:   10,
				NodeType: plan.Node_FILTER,
				Children: []int32{20},
				Stats:    &plan.Stats{Cost: math.NaN(), Outcnt: math.Inf(1), Rowsize: 8},
			},
			{
				NodeId:   20,
				NodeType: plan.Node_TABLE_SCAN,
				TableDef: &plan.TableDef{DbName: "db", Name: "t", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}},
			},
		},
	}
	statsBefore := *query.Nodes[0].Stats

	data, err := BuildSQLJSONPlan(context.Background(), query)
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, float64(1), decoded["query_block"].(map[string]any)["select_id"])

	matrixone := decoded["matrixone"].(map[string]any)
	require.Equal(t, float64(1), matrixone["schema_version"])
	require.Len(t, matrixone["steps"], 1)
	require.Len(t, matrixone["nodes"], 2)
	require.Len(t, matrixone["edges"], 1)

	// MySQL 8.0 query_block.table uses unqualified table name; matrixone node retains qualified db.t.
	table := decoded["query_block"].(map[string]any)["table"].(map[string]any)
	require.Equal(t, "t", table["table_name"])
	require.Equal(t, "ALL", table["access_type"])
	require.NotContains(t, table, "key")
	scanNode := matrixone["nodes"].([]any)[1].(map[string]any)
	require.Equal(t, "db.t", scanNode["table_name"])

	require.NotContains(t, string(data), "NaN")
	require.NotContains(t, string(data), "Inf")
	statsAfter := query.Nodes[0].Stats
	require.Equal(t, math.Float64bits(statsBefore.Cost), math.Float64bits(statsAfter.Cost))
	require.Equal(t, math.Float64bits(statsBefore.Outcnt), math.Float64bits(statsAfter.Outcnt))
	require.Equal(t, statsBefore.Rowsize, statsAfter.Rowsize)
	require.True(t, math.IsNaN(statsAfter.Cost))
	require.True(t, math.IsInf(statsAfter.Outcnt, 1))
}

func TestExplainPlanJSONWritesOneDocumentLine(t *testing.T) {
	query := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes:    []*plan.Node{{NodeId: 1, NodeType: plan.Node_VALUE_SCAN}},
	}
	buffer := NewExplainDataBuffer()
	err := NewExplainQueryImpl(query).ExplainPlan(context.Background(), buffer, &ExplainOptions{
		Format: EXPLAIN_FORMAT_JSON,
	})
	require.NoError(t, err)
	require.Len(t, buffer.Lines, 1)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(buffer.Lines[0]), &decoded))
	require.Contains(t, decoded, "query_block")
	matrixone := decoded["matrixone"].(map[string]any)
	require.Equal(t, []any{}, matrixone["edges"], "leaf plans must encode an empty edge array")
}

func TestExplainPlanJSONRejectsAnalyzeAndCheck(t *testing.T) {
	query := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes:    []*plan.Node{{NodeId: 1, NodeType: plan.Node_VALUE_SCAN}},
	}
	err := NewExplainQueryImpl(query).ExplainPlan(context.Background(), NewExplainDataBuffer(), &ExplainOptions{
		Format:  EXPLAIN_FORMAT_JSON,
		Analyze: true,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "EXPLAIN ANALYZE FORMAT=JSON")

	err = NewExplainQueryImpl(query).ExplainPlan(context.Background(), NewExplainDataBuffer(), &ExplainOptions{
		Format:    EXPLAIN_FORMAT_JSON,
		CheckExpr: []string{"Table Scan"},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "CHECK")
}

func TestBuildSQLJSONPlanDeduplicatesSharedNodes(t *testing.T) {
	query := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{
			{NodeId: 1, NodeType: plan.Node_JOIN, Children: []int32{2, 2}},
			{NodeId: 2, NodeType: plan.Node_TABLE_SCAN,
				TableDef: &plan.TableDef{Name: "t", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}}},
		},
	}

	data, err := BuildSQLJSONPlan(context.Background(), query)
	require.NoError(t, err)
	var decoded struct {
		MatrixOne struct {
			Nodes []sqlJSONNode `json:"nodes"`
			Edges []sqlJSONEdge `json:"edges"`
		} `json:"matrixone"`
	}
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Len(t, decoded.MatrixOne.Nodes, 2)
	require.Len(t, decoded.MatrixOne.Edges, 2)
	require.Equal(t, []string{"2", "2"}, decoded.MatrixOne.Nodes[0].Inputs)
}

func TestBuildSQLJSONPlanUsesBoundTableAlias(t *testing.T) {
	data, err := BuildSQLJSONPlan(context.Background(), &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeId:   7,
			NodeType: plan.Node_TABLE_SCAN,
			TableDef: &plan.TableDef{
				DbName: "db",
				Name:   "source",
				Cols:   []*plan.ColDef{sqlJSONTestColumn("id")},
			},
			ProjectList: []*plan.Expr{{
				Typ: plan.Type{Id: int32(types.T_int32)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					ColPos:  0,
					Name:    "alias.id",
					TblName: "source",
				}},
			}},
		}},
	})
	require.NoError(t, err)
	var decoded struct {
		QueryBlock struct {
			Table *sqlJSONTable `json:"table"`
		} `json:"query_block"`
	}
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, "alias", decoded.QueryBlock.Table.TableName)
}

func TestBuildSQLJSONPlanDoesNotTreatQualifiedPhysicalNameAsAlias(t *testing.T) {
	data, err := BuildSQLJSONPlan(context.Background(), &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeId:   7,
			NodeType: plan.Node_TABLE_SCAN,
			TableDef: &plan.TableDef{DbName: "db", Name: "source", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}},
			ProjectList: []*plan.Expr{{
				Typ:  plan.Type{Id: int32(types.T_int32)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: "db.source.id"}},
			}},
		}},
	})
	require.NoError(t, err)
	var decoded struct {
		QueryBlock struct {
			Table *sqlJSONTable `json:"table"`
		} `json:"query_block"`
		MatrixOne struct {
			Nodes []sqlJSONNode `json:"nodes"`
		} `json:"matrixone"`
	}
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, "source", decoded.QueryBlock.Table.TableName)
	require.Equal(t, "db.source", decoded.MatrixOne.Nodes[0].TableName)
}

func TestBuildSQLJSONPlanPreservesCommonNodeSemantics(t *testing.T) {
	query := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeId:          1,
			NodeType:        plan.Node_TABLE_SCAN,
			TableDef:        &plan.TableDef{DbName: "db", Name: "t", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}},
			FilterList:      []*plan.Expr{sqlJSONTestInt32(1)},
			BlockFilterList: []*plan.Expr{sqlJSONTestInt32(2)},
			Limit:           sqlJSONTestInt32(3),
			Offset:          sqlJSONTestInt32(4),
		}},
	}

	data, err := BuildSQLJSONPlan(context.Background(), query)
	require.NoError(t, err)
	var decoded struct {
		QueryBlock struct {
			Table *sqlJSONTable `json:"table"`
		} `json:"query_block"`
		MatrixOne struct {
			Nodes []sqlJSONNode `json:"nodes"`
		} `json:"matrixone"`
	}
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, "1", decoded.MatrixOne.Nodes[0].Filter)
	require.Equal(t, "2", decoded.MatrixOne.Nodes[0].BlockFilter)
	require.Equal(t, "3", decoded.MatrixOne.Nodes[0].Limit)
	require.Equal(t, "4", decoded.MatrixOne.Nodes[0].Offset)
	require.Equal(t, "1", decoded.QueryBlock.Table.AttachedCondition)
}

func TestBuildSQLJSONPlanMapsAggFilterToHaving(t *testing.T) {
	data, err := BuildSQLJSONPlan(context.Background(), &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeId:     1,
			NodeType:   plan.Node_AGG,
			FilterList: []*plan.Expr{sqlJSONTestInt32(1)},
		}},
	})
	require.NoError(t, err)
	var decoded struct {
		MatrixOne struct {
			Nodes []sqlJSONNode `json:"nodes"`
		} `json:"matrixone"`
	}
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, "1", decoded.MatrixOne.Nodes[0].Having)
	require.Empty(t, decoded.MatrixOne.Nodes[0].Filter)
}

func TestBuildSQLJSONPlanRejectsInvalidReachabilityAndCycles(t *testing.T) {
	_, err := BuildSQLJSONPlan(context.Background(), &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes:    []*plan.Node{{NodeId: 1, NodeType: plan.Node_FILTER, Children: []int32{99}}},
	})
	require.Error(t, err)

	_, err = BuildSQLJSONPlan(context.Background(), &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{
			{NodeId: 1, NodeType: plan.Node_FILTER, Children: []int32{2}},
			{NodeId: 2, NodeType: plan.Node_FILTER, Children: []int32{1}},
		},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "cycle")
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
		opt := planpkg.NewMockOptimizer(true)
		p, err := planpkg.BuildPlan(opt.CurrentContext(), stmt, false)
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
}
