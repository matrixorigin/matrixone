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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestIsInfoSchemaColumnsDatabaseEqFilter(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true, nil), false, false)

	colsNode := &planpb.Node{
		NodeType: planpb.Node_APPLY,
		ViewPath: []*planpb.ViewStep{{DatabaseName: "information_schema", ViewName: "COLUMNS"}},
	}
	otherNode := &planpb.Node{
		NodeType: planpb.Node_APPLY,
		ViewPath: []*planpb.ViewStep{{DatabaseName: "app", ViewName: "v"}},
	}
	noViewNode := &planpb.Node{NodeType: planpb.Node_APPLY}

	colExpr := &planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_varchar)},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1, ColPos: 0}},
	}
	castColExpr := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar), Width: 256},
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "cast"},
			Args: []*planpb.Expr{
				colExpr,
				{Typ: planpb.Type{Id: int32(types.T_varchar), Width: 256}},
			},
		}},
	}
	dbFnExpr := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar)},
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{Obj: function.EncodeOverloadID(function.DATABASE, 0), ObjName: "database"},
		}},
	}
	randFnExpr := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_float64)},
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{Obj: function.EncodeOverloadID(function.RANDOM, 0), ObjName: "rand"},
		}},
	}
	mkEq := func(lhs, rhs *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_bool)},
			Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{Obj: function.EncodeOverloadID(function.EQUAL, 0), ObjName: "="},
				Args: []*planpb.Expr{lhs, rhs},
			}},
		}
	}

	require.True(t, builder.isInfoSchemaColumnsDatabaseEqFilter(colsNode, mkEq(colExpr, dbFnExpr)))
	require.True(t, builder.isInfoSchemaColumnsDatabaseEqFilter(colsNode, mkEq(dbFnExpr, colExpr)))
	require.True(t, builder.isInfoSchemaColumnsDatabaseEqFilter(colsNode, mkEq(castColExpr, dbFnExpr)))
	require.True(t, builder.isInfoSchemaColumnsDatabaseEqFilter(colsNode, mkEq(dbFnExpr, castColExpr)))

	require.False(t, builder.isInfoSchemaColumnsDatabaseEqFilter(otherNode, mkEq(colExpr, dbFnExpr)))
	require.False(t, builder.isInfoSchemaColumnsDatabaseEqFilter(noViewNode, mkEq(colExpr, dbFnExpr)))
	require.False(t, builder.isInfoSchemaColumnsDatabaseEqFilter(colsNode, mkEq(colExpr, randFnExpr)))
	require.False(t, builder.isInfoSchemaColumnsDatabaseEqFilter(colsNode, colExpr))
}

func TestPushdownInfoSchemaColumnsDatabaseFilterBelowApply(t *testing.T) {
	ctx := NewMockCompilerContext(true, nil)
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	builder.skipStats = true
	addNode := func(n *planpb.Node) int32 {
		n.NodeId = int32(len(builder.qry.Nodes))
		n.Stats = &planpb.Stats{}
		builder.qry.Nodes = append(builder.qry.Nodes, n)
		for _, tag := range n.BindingTags {
			builder.tag2NodeID[tag] = n.NodeId
		}
		return n.NodeId
	}

	viewPath := []*planpb.ViewStep{{DatabaseName: "information_schema", ViewName: "COLUMNS"}}
	tableDef := &planpb.TableDef{
		Name: "mo_tables",
		Cols: []*planpb.ColDef{{Name: "reldatabase", Typ: planpb.Type{Id: int32(types.T_varchar)}}},
	}

	leftScanTag := builder.genNewBindTag()
	leftScanID := addNode(&planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		TableDef:    tableDef,
		BindingTags: []int32{leftScanTag},
		ViewPath:    viewPath,
	})

	rightFuncTag := builder.genNewBindTag()
	rightFuncID := addNode(&planpb.Node{
		NodeType: planpb.Node_FUNCTION_SCAN,
		TableDef: &planpb.TableDef{
			TableType: "func_table",
			TblFunc:   &planpb.TableFunction{Name: ViewColumnsFunctionName},
			Cols:      tableDef.Cols,
		},
		BindingTags: []int32{rightFuncTag},
		ViewPath:    viewPath,
	})

	applyID := addNode(&planpb.Node{
		NodeType: planpb.Node_APPLY,
		Children: []int32{leftScanID, rightFuncID},
		ViewPath: viewPath,
	})

	colOnLeft := &planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_varchar)},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: leftScanTag, ColPos: 0}},
	}
	castColOnLeft := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar), Width: 256},
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "cast"},
			Args: []*planpb.Expr{
				colOnLeft,
				{Typ: planpb.Type{Id: int32(types.T_varchar), Width: 256}},
			},
		}},
	}

	leftProjTag := builder.genNewBindTag()
	leftProjID := addNode(&planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		Children:    []int32{applyID},
		BindingTags: []int32{leftProjTag},
		ProjectList: []*planpb.Expr{castColOnLeft},
		ViewPath:    viewPath,
	})

	rightScanTag := builder.genNewBindTag()
	rightScanID := addNode(&planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		TableDef:    tableDef,
		BindingTags: []int32{rightScanTag},
		ViewPath:    viewPath,
	})
	rightProjTag := builder.genNewBindTag()
	rightProjID := addNode(&planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		Children:    []int32{rightScanID},
		BindingTags: []int32{rightProjTag},
		ProjectList: []*planpb.Expr{{
			Typ:  planpb.Type{Id: int32(types.T_varchar)},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: rightScanTag, ColPos: 0}},
		}},
		ViewPath: viewPath,
	})

	unionTag := builder.genNewBindTag()
	unionID := addNode(&planpb.Node{
		NodeType:    planpb.Node_UNION_ALL,
		Children:    []int32{leftProjID, rightProjID},
		BindingTags: []int32{unionTag},
		ViewPath:    viewPath,
	})

	dbFilter := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{Obj: function.EncodeOverloadID(function.EQUAL, 0), ObjName: "="},
			Args: []*planpb.Expr{
				{
					Typ:  planpb.Type{Id: int32(types.T_varchar)},
					Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: unionTag, ColPos: 0}},
				},
				{
					Typ: planpb.Type{Id: int32(types.T_varchar)},
					Expr: &planpb.Expr_F{F: &planpb.Function{
						Func: &planpb.ObjectRef{Obj: function.EncodeOverloadID(function.DATABASE, 0), ObjName: "database"},
					}},
				},
			},
		}},
	}

	_, cantPush := builder.pushdownFilters(unionID, []*planpb.Expr{dbFilter}, true)
	require.Empty(t, cantPush, "DATABASE() equality filter must push past UNION_ALL and APPLY")

	leftScan := builder.qry.Nodes[leftScanID]
	require.Len(t, leftScan.FilterList, 1, "DATABASE() filter must reach left input before APPLY")
	rightScan := builder.qry.Nodes[rightScanID]
	require.Len(t, rightScan.FilterList, 1, "DATABASE() filter must also push into right UNION_ALL arm")
}

func TestPushdownInfoSchemaColumnsDatabaseFilterBelowInnerJoin(t *testing.T) {
	ctx := NewMockCompilerContext(true, nil)
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	builder.skipStats = true
	addNode := func(n *planpb.Node) int32 {
		n.NodeId = int32(len(builder.qry.Nodes))
		n.Stats = &planpb.Stats{}
		builder.qry.Nodes = append(builder.qry.Nodes, n)
		for _, tag := range n.BindingTags {
			builder.tag2NodeID[tag] = n.NodeId
		}
		return n.NodeId
	}

	viewPath := []*planpb.ViewStep{{DatabaseName: "information_schema", ViewName: "COLUMNS"}}
	tableDef := &planpb.TableDef{
		Name: "mo_tables",
		Cols: []*planpb.ColDef{{Name: "reldatabase", Typ: planpb.Type{Id: int32(types.T_varchar)}}},
	}

	leftScanTag := builder.genNewBindTag()
	leftScanID := addNode(&planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		TableDef:    tableDef,
		BindingTags: []int32{leftScanTag},
		ViewPath:    viewPath,
	})
	rightFuncTag := builder.genNewBindTag()
	rightFuncID := addNode(&planpb.Node{
		NodeType: planpb.Node_FUNCTION_SCAN,
		TableDef: &planpb.TableDef{
			TableType: "func_table",
			TblFunc:   &planpb.TableFunction{Name: ViewColumnsFunctionName},
			Cols:      tableDef.Cols,
		},
		BindingTags: []int32{rightFuncTag},
		ViewPath:    viewPath,
	})
	applyID := addNode(&planpb.Node{
		NodeType: planpb.Node_APPLY,
		Children: []int32{leftScanID, rightFuncID},
		ViewPath: viewPath,
	})
	leftProjTag := builder.genNewBindTag()
	leftProjID := addNode(&planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		Children:    []int32{applyID},
		BindingTags: []int32{leftProjTag},
		ProjectList: []*planpb.Expr{{
			Typ:  planpb.Type{Id: int32(types.T_varchar)},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: leftScanTag, ColPos: 0}},
		}},
		ViewPath: viewPath,
	})

	rightScanTag := builder.genNewBindTag()
	rightScanID := addNode(&planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		TableDef:    tableDef,
		BindingTags: []int32{rightScanTag},
		ViewPath:    viewPath,
	})
	rightProjTag := builder.genNewBindTag()
	rightProjID := addNode(&planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		Children:    []int32{rightScanID},
		BindingTags: []int32{rightProjTag},
		ProjectList: []*planpb.Expr{{
			Typ:  planpb.Type{Id: int32(types.T_varchar)},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: rightScanTag, ColPos: 0}},
		}},
		ViewPath: viewPath,
	})

	unionTag := builder.genNewBindTag()
	unionID := addNode(&planpb.Node{
		NodeType:    planpb.Node_UNION_ALL,
		Children:    []int32{leftProjID, rightProjID},
		BindingTags: []int32{unionTag},
		ViewPath:    viewPath,
	})

	viewProjTag := builder.genNewBindTag()
	viewProjID := addNode(&planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		Children:    []int32{unionID},
		BindingTags: []int32{viewProjTag},
		ProjectList: []*planpb.Expr{{
			Typ: planpb.Type{Id: int32(types.T_varchar), Width: 256},
			Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "cast"},
				Args: []*planpb.Expr{
					{
						Typ:  planpb.Type{Id: int32(types.T_varchar)},
						Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: unionTag, ColPos: 0}},
					},
					{Typ: planpb.Type{Id: int32(types.T_varchar), Width: 256}},
				},
			}},
		}},
		ViewPath: viewPath,
	})

	otherTag := builder.genNewBindTag()
	otherID := addNode(&planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		TableDef:    &planpb.TableDef{Name: "pos_filter", Cols: []*planpb.ColDef{{Name: "pos", Typ: planpb.Type{Id: int32(types.T_int32)}}}},
		BindingTags: []int32{otherTag},
	})

	joinID := addNode(&planpb.Node{
		NodeType: planpb.Node_JOIN,
		JoinType: planpb.Node_INNER,
		Children: []int32{viewProjID, otherID},
	})

	mkDBFilter := func(tag int32) *planpb.Expr {
		return &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_bool)},
			Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{Obj: function.EncodeOverloadID(function.EQUAL, 0), ObjName: "="},
				Args: []*planpb.Expr{
					{
						Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 256},
						Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: tag, ColPos: 0}},
					},
					{
						Typ: planpb.Type{Id: int32(types.T_varchar)},
						Expr: &planpb.Expr_F{F: &planpb.Function{
							Func: &planpb.ObjectRef{Obj: function.EncodeOverloadID(function.DATABASE, 0), ObjName: "database"},
						}},
					},
				},
			}},
		}
	}

	// Non-inner joins and non-COLUMNS inputs must not bypass the join barrier.
	leftJoinNode := &planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{viewProjID, otherID}}
	require.False(t, builder.canPushInfoSchemaColumnsDatabaseFilter(leftJoinNode, mkDBFilter(viewProjTag)))
	require.False(t, builder.canPushInfoSchemaColumnsDatabaseFilter(builder.qry.Nodes[joinID], mkDBFilter(otherTag)))

	_, cantPush := builder.pushdownFilters(joinID, []*planpb.Expr{mkDBFilter(viewProjTag)}, true)
	require.Empty(t, cantPush, "DATABASE() equality filter must push past INNER JOIN, PROJECT, UNION_ALL, and APPLY")

	leftScan := builder.qry.Nodes[leftScanID]
	require.Len(t, leftScan.FilterList, 1, "DATABASE() filter must reach left input before APPLY")
	rightScan := builder.qry.Nodes[rightScanID]
	require.Len(t, rightScan.FilterList, 1, "DATABASE() filter must also push into right UNION_ALL arm")
}
