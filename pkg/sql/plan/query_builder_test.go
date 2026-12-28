// Copyright 2021 - 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChooseRowCarrier(t *testing.T) {
	makeExpr := func(typ types.T, width int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(typ), Width: width}}
	}
	makeAgg := func(name string, typ types.T, width int32, args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(typ), Width: width},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: name},
				Args: args,
			}},
		}
	}

	t.Run("fixed width before varlen", func(t *testing.T) {
		exprs := []*plan.Expr{
			makeExpr(types.T_varchar, 8),
			makeExpr(types.T_int64, 0),
			makeExpr(types.T_int32, 0),
		}
		require.Equal(t, 2, chooseRowCarrier(exprs, false))
	})

	t.Run("short varlen before long varlen", func(t *testing.T) {
		exprs := []*plan.Expr{
			makeExpr(types.T_varchar, 1024),
			makeExpr(types.T_varchar, 32),
		}
		require.Equal(t, 1, chooseRowCarrier(exprs, false))
	})

	t.Run("stable tie break", func(t *testing.T) {
		exprs := []*plan.Expr{
			makeExpr(types.T_int32, 0),
			makeExpr(types.T_int32, 0),
		}
		require.Equal(t, 0, chooseRowCarrier(exprs, false))
	})

	t.Run("table columns use the same cost model", func(t *testing.T) {
		cols := []*plan.ColDef{
			{Name: "payload", Typ: plan.Type{Id: int32(types.T_varchar), Width: 4096}},
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int8)}},
		}
		require.Equal(t, 1, chooseTableRowCarrier(plan.Node_TABLE_SCAN, cols))
	})

	t.Run("external scan excludes hidden columns", func(t *testing.T) {
		cols := []*plan.ColDef{
			{Name: "payload", Typ: plan.Type{Id: int32(types.T_varchar), Width: 4096}},
			{Name: "__mo_fake_pk_col", Hidden: true, Typ: plan.Type{Id: int32(types.T_uint64)}},
		}
		require.Equal(t, 0, chooseTableRowCarrier(plan.Node_EXTERNAL_SCAN, cols))
		require.Equal(t, 1, chooseTableRowCarrier(plan.Node_TABLE_SCAN, cols))
	})

	t.Run("internal and unknown types are conservative", func(t *testing.T) {
		for _, typ := range []int32{
			-1,
			int32(types.T_any),
			int32(types.T_interval),
			int32(types.T_tuple),
			256,
			999,
		} {
			exprs := []*plan.Expr{
				{Typ: plan.Type{Id: typ}},
				makeExpr(types.T_int8, 0),
			}
			require.Equal(t, 1, chooseRowCarrier(exprs, false), "type %d", typ)
		}
	})

	t.Run("cheap aggregate before expensive varlen aggregate", func(t *testing.T) {
		exprs := []*plan.Expr{
			makeAgg("group_concat", types.T_text, 0),
			makeAgg("sum", types.T_int64, 0),
			makeAgg("starcount", types.T_int64, 0),
		}
		require.Equal(t, 2, chooseRowCarrier(exprs, true))
	})

	t.Run("aggregate input width affects cost", func(t *testing.T) {
		exprs := []*plan.Expr{
			makeAgg("count", types.T_int64, 0, makeExpr(types.T_varchar, 4096)),
			makeAgg("sum", types.T_int64, 0, makeExpr(types.T_int32, 0)),
		}
		require.Equal(t, 1, chooseRowCarrier(exprs, true))
	})

	t.Run("union combines both inputs", func(t *testing.T) {
		left := []*plan.Expr{
			makeExpr(types.T_int16, 0),
			makeExpr(types.T_int32, 0),
		}
		right := []*plan.Expr{
			makeExpr(types.T_varchar, 8),
			makeExpr(types.T_int32, 0),
		}
		require.Equal(t, 1, chooseUnionRowCarrier(left, right, 2))
	})
}

func TestLegacySourceTableFailsClosed(t *testing.T) {
	mock := NewMockOptimizer(false)
	mock.ctxt.dbs["db"] = true
	mock.ctxt.objects["src"] = &plan.ObjectRef{DbName: "db", ObjName: "src", Obj: 42}
	mock.ctxt.tables["src"] = &plan.TableDef{
		Name:      "src",
		TableType: catalog.SystemSourceRel,
		Cols:      []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}}},
	}

	_, err := runOneStmt(mock, t, "select * from db.src")
	require.ErrorContains(t, err, "not supported: source table db.src")
}

func TestMongoDBExternalScanPruningKeepsResidualColumnsAndPlansPushdown(t *testing.T) {
	mock := NewMockOptimizer(false)
	mock.ctxt.dbs["telemetry_source"] = true
	mock.ctxt.objects["events_external"] = &plan.ObjectRef{DbName: "telemetry_source", ObjName: "events_external", Obj: 42}
	mapping := sqlmongodb.TableMapping{
		Connection: "telemetry_source", Database: "telemetry", Collection: "events",
		SchemaMode: sqlmongodb.SchemaExplicit, Conversion: sqlmongodb.ConversionStrict, MaxParallelism: 1,
		Columns: []sqlmongodb.ColumnMapping{
			{Name: "device_id", Path: "device_id", TypeID: int32(types.T_varchar), Width: 20, Conversion: sqlmongodb.ConversionStrict},
			{Name: "ts", Path: "ts", TypeID: int32(types.T_datetime), Scale: 3, Conversion: sqlmongodb.ConversionTryNull},
		},
	}
	mock.ctxt.tables["events_external"] = &plan.TableDef{
		Name: "events_external", TableType: catalog.SystemExternalRel,
		FeatureFlag: features.MongoDBExternal,
		Createsql:   sqlmongodb.BuildCreateSQLEnvelope(mapping),
		Cols: []*plan.ColDef{
			{Name: "device_id", Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
			{Name: "ts", Typ: plan.Type{Id: int32(types.T_datetime), Scale: 3}},
		},
	}

	logicPlan, err := runOneStmt(mock, t,
		"select count(*) from telemetry_source.events_external where ts >= '2026-07-27 10:55:00' and ts < '2026-07-27 11:02:00'")
	require.NoError(t, err)
	var scanNode *plan.Node
	for _, node := range logicPlan.GetQuery().Nodes {
		if node.NodeType == plan.Node_EXTERNAL_SCAN {
			scanNode = node
			break
		}
	}
	require.NotNil(t, scanNode)
	require.Len(t, scanNode.TableDef.Cols, 1)
	require.Equal(t, "ts", scanNode.TableDef.Cols[0].Name)
	require.Len(t, scanNode.FilterList, 2)
	require.NotNil(t, scanNode.ExternScan.MongodbScan.PushedPredicate)
	require.Equal(t, plan.MongoPredicateOp_MONGO_PREDICATE_AND, scanNode.ExternScan.MongodbScan.PushedPredicate.Op)
	require.Equal(t, "mo-residual:ff", scanNode.ExternScan.MongodbScan.ResidualFilterDigest)
}

func TestMongoDBExternalScanRejectsInvalidCatalogState(t *testing.T) {
	newMock := func(createSQL string) *MockOptimizer {
		mock := NewMockOptimizer(false)
		mock.ctxt.dbs["telemetry_source"] = true
		mock.ctxt.objects["events_external"] = &plan.ObjectRef{
			DbName: "telemetry_source", ObjName: "events_external", Obj: 42,
		}
		mock.ctxt.tables["events_external"] = &plan.TableDef{
			Name: "events_external", TableType: catalog.SystemExternalRel,
			FeatureFlag: features.MongoDBExternal,
			Createsql:   createSQL,
			Cols: []*plan.ColDef{{
				Name: "value", Typ: plan.Type{Id: int32(types.T_int64)},
			}},
		}
		return mock
	}
	mapping := sqlmongodb.TableMapping{
		Connection: "telemetry_source", Database: "telemetry", Collection: "events",
		SchemaMode: sqlmongodb.SchemaExplicit, Conversion: sqlmongodb.ConversionStrict,
		Columns: []sqlmongodb.ColumnMapping{{
			Name: "value", Path: "value", TypeID: int32(types.T_int64), Conversion: sqlmongodb.ConversionStrict,
		}},
	}

	t.Run("malformed envelope", func(t *testing.T) {
		mock := newMock("/* MO_MONGODB: version=2")
		_, err := runOneStmt(mock, t, "select value from telemetry_source.events_external")
		require.ErrorContains(t, err, "envelope is not closed")
	})

	t.Run("prepared scan", func(t *testing.T) {
		mock := newMock(sqlmongodb.BuildCreateSQLEnvelope(mapping))
		stmts, err := parsers.Parse(mock.ctxt.GetContext(), dialect.MYSQL,
			"select value from telemetry_source.events_external", 1)
		require.NoError(t, err)
		_, err = BuildPlan(&mock.ctxt, stmts[0], true)
		require.ErrorContains(t, err, "prepared MongoDB external scans")
	})
}

func TestCanPruneSampleExprs(t *testing.T) {
	makeCol := func(tag, pos int32, notNullable bool) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: notNullable},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: pos}},
		}
	}
	makeScan := func(tag int32, notNullable ...bool) *plan.Node {
		cols := make([]*plan.ColDef, len(notNullable))
		for i := range notNullable {
			cols[i] = &plan.ColDef{Typ: plan.Type{Id: int32(types.T_int64), NotNullable: notNullable[i]}}
		}
		return &plan.Node{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{tag},
			TableDef:    &plan.TableDef{Cols: cols},
		}
	}

	t.Run("single expression needs no cross-expression proof", func(t *testing.T) {
		node := &plan.Node{AggList: []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{}}}}}
		require.True(t, canPruneSampleExprs(node, &plan.Node{NodeType: plan.Node_PROJECT}))
	})

	t.Run("direct not null table columns", func(t *testing.T) {
		node := &plan.Node{AggList: []*plan.Expr{makeCol(7, 0, true), makeCol(7, 1, true)}}
		require.True(t, canPruneSampleExprs(node, makeScan(7, true, true)))
	})

	t.Run("function inference is not runtime proof", func(t *testing.T) {
		functionExpr := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_json), NotNullable: true},
			Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "json_extract"}}},
		}
		node := &plan.Node{AggList: []*plan.Expr{functionExpr, makeCol(7, 1, true)}}
		require.False(t, canPruneSampleExprs(node, makeScan(7, true, true)))
	})

	t.Run("derived projection is not runtime proof", func(t *testing.T) {
		node := &plan.Node{AggList: []*plan.Expr{makeCol(7, 0, true), makeCol(7, 1, true)}}
		child := makeScan(7, true, true)
		child.NodeType = plan.Node_PROJECT
		require.False(t, canPruneSampleExprs(node, child))
	})

	t.Run("nullable table column", func(t *testing.T) {
		node := &plan.Node{AggList: []*plan.Expr{makeCol(7, 0, true), makeCol(7, 1, true)}}
		require.False(t, canPruneSampleExprs(node, makeScan(7, true, false)))
	})
}

func TestExprCanRemoveProjectFunctionMetadata(t *testing.T) {
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		expr, err := BindFuncExprImplByPlanExpr(context.Background(), name, args)
		require.NoError(t, err)
		return expr
	}
	sequence := func(name string) *plan.Expr {
		return MakePlan2StringConstExprWithType(name)
	}

	require.True(t, exprCanRemoveProject(bind("abs", MakePlan2Int64ConstExprWithType(1))))
	require.False(t, exprCanRemoveProject(bind("sleep", MakePlan2Int64ConstExprWithType(0))))
	require.False(t, exprCanRemoveProject(bind("nextval", sequence("sample_seq"))))
	require.False(t, exprCanRemoveProject(bind("setval", sequence("sample_seq"), sequence("10"))))

	nested := bind("isnull", bind("nextval", sequence("sample_seq")))
	require.False(t, exprCanRemoveProject(nested))

	unknown := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: -1}}}}
	require.False(t, exprCanRemoveProject(unknown))
}

func TestRemoveSimpleProjectionsVolatileRefCount(t *testing.T) {
	for _, test := range []struct {
		name        string
		refCnt      int
		parentType  plan.Node_NodeType
		wantProject bool
	}{
		{name: "unused", refCnt: 0, parentType: plan.Node_PROJECT, wantProject: true},
		{name: "single project consumer", refCnt: 1, parentType: plan.Node_PROJECT, wantProject: true},
		{name: "single sort consumer", refCnt: 1, parentType: plan.Node_SORT, wantProject: true},
		{name: "single join consumer", refCnt: 1, parentType: plan.Node_JOIN, wantProject: true},
		{name: "multiple consumers", refCnt: 2, parentType: plan.Node_PROJECT, wantProject: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			builder, bindCtx := genBuilderAndCtx()
			volatileExpr, err := BindFuncExprImplByPlanExpr(
				context.Background(),
				"nextval",
				[]*plan.Expr{MakePlan2StringConstExprWithType("sample_seq")},
			)
			require.NoError(t, err)

			scanID := builder.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN}, bindCtx)
			projectTag := builder.genNewBindTag()
			projectID := builder.appendNode(&plan.Node{
				NodeType:    plan.Node_PROJECT,
				Children:    []int32{scanID},
				BindingTags: []int32{projectTag},
				ProjectList: []*plan.Expr{volatileExpr},
			}, bindCtx)
			refCnts := map[[2]int32]int{{projectTag, 0}: test.refCnt}

			newNodeID, _ := builder.removeSimpleProjections(projectID, test.parentType, false, refCnts)
			require.Equal(t, test.wantProject, newNodeID == projectID)
		})
	}
}

func TestRemoveSimpleProjectionsPreservesNullExtendedLiterals(t *testing.T) {
	for _, tc := range []struct {
		name                string
		join                plan.Node_JoinType
		rightSingle         bool
		keepLeft, keepRight bool
	}{
		{name: "inner", join: plan.Node_INNER},
		{name: "left", join: plan.Node_LEFT, keepRight: true},
		{name: "right", join: plan.Node_RIGHT, keepLeft: true},
		{name: "outer", join: plan.Node_OUTER, keepLeft: true, keepRight: true},
		{name: "single", join: plan.Node_SINGLE, keepRight: true},
		{name: "right single", join: plan.Node_SINGLE, rightSingle: true, keepLeft: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _ := genBuilderAndCtx()
			const left, right, join, leftTag, rightTag int32 = 2, 5, 6, 10, 20
			builder.qry.Nodes = []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN},
				{NodeType: plan.Node_FILTER, Children: []int32{0}},
				{NodeType: plan.Node_PROJECT, Children: []int32{1}, BindingTags: []int32{leftTag}, ProjectList: []*plan.Expr{DeepCopyExpr(constTrue)}},
				{NodeType: plan.Node_TABLE_SCAN},
				{NodeType: plan.Node_FILTER, Children: []int32{3}},
				{NodeType: plan.Node_PROJECT, Children: []int32{4}, BindingTags: []int32{rightTag}, ProjectList: []*plan.Expr{DeepCopyExpr(constTrue)}},
				{NodeType: plan.Node_JOIN, JoinType: tc.join, IsRightJoin: tc.rightSingle, Children: []int32{left, right}},
			}
			builder.removeSimpleProjections(join, plan.Node_PROJECT, false,
				map[[2]int32]int{{leftTag, 0}: 1, {rightTag, 0}: 1})
			require.Equal(t, tc.keepLeft, builder.qry.Nodes[join].Children[0] == left)
			require.Equal(t, tc.keepRight, builder.qry.Nodes[join].Children[1] == right)
		})
	}
}

func TestWindowPreservesNullExtensionDuringProjectionRemoval(t *testing.T) {
	for _, tc := range []struct {
		name       string
		join       plan.Node_JoinType
		columnOnly bool
		keep       bool
	}{
		{"single", plan.Node_SINGLE, false, true},
		{"left", plan.Node_LEFT, false, true},
		{"inner", plan.Node_INNER, false, false},
		{"forwarded column", plan.Node_SINGLE, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _ := genBuilderAndCtx()
			const scan, project, window, join int32 = 1, 2, 3, 4
			value := GetColExpr(plan.Type{Id: int32(types.T_int64)}, 10, 0)
			if !tc.columnOnly {
				var err error
				value, err = BindFuncExprImplByPlanExpr(context.Background(), "isnull", []*plan.Expr{value})
				require.NoError(t, err)
			}
			builder.qry.Nodes = []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN},
				{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{10}},
				{NodeType: plan.Node_PROJECT, Children: []int32{scan}, BindingTags: []int32{20}, ProjectList: []*plan.Expr{value}},
				{NodeType: plan.Node_WINDOW, Children: []int32{project}},
				{NodeType: plan.Node_JOIN, JoinType: tc.join, Children: []int32{0, window}},
			}
			builder.removeSimpleProjections(join, plan.Node_PROJECT, false, map[[2]int32]int{{20, 0}: 1})
			require.Equal(t, tc.keep, builder.qry.Nodes[window].Children[0] == project)
		})
	}
}

func TestBuildTable_AlterView(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	type arg struct {
		obj   *ObjectRef
		table *TableDef
	}
	store := make(map[string]arg)

	store["db.a"] = arg{
		&plan.ObjectRef{},
		&plan.TableDef{
			TableType: catalog.SystemOrdinaryRel,
			Cols: []*ColDef{
				{
					Name: "a",
					Typ: plan.Type{
						Id:    int32(types.T_varchar),
						Width: types.MaxVarcharLen,
						Table: "a",
					},
				},
			},
		}}

	vData, err := json.Marshal(ViewData{
		Stmt:            "create view v as select a from a",
		DefaultDatabase: "db",
		SecurityType:    "DEFINER",
	})
	assert.NoError(t, err)

	store["db.v"] = arg{nil,
		&plan.TableDef{
			TableType: catalog.SystemViewRel,
			ViewSql: &plan.ViewDef{
				View: string(vData),
			}},
	}
	ctx := NewMockCompilerContext2(ctrl)
	ctx.EXPECT().ResolveVariable(gomock.Any(), gomock.Any(), gomock.Any()).Return("", nil).AnyTimes()
	ctx.EXPECT().Resolve(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(schemaName string, tableName string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
			if schemaName == "" {
				schemaName = "db"
			}
			x := store[schemaName+"."+tableName]
			return x.obj, x.table, nil
		}).AnyTimes()
	ctx.EXPECT().GetContext().Return(context.Background()).AnyTimes()
	ctx.EXPECT().SetContext(gomock.Any()).AnyTimes()
	ctx.EXPECT().GetProcess().Return(nil).AnyTimes()
	ctx.EXPECT().Stats(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	ctx.EXPECT().GetBuildingAlterView().Return(true, "db", "v").AnyTimes()
	ctx.EXPECT().DatabaseExists(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	ctx.EXPECT().GetLowerCaseTableNames().Return(int64(1)).AnyTimes()
	ctx.EXPECT().GetSubscriptionMeta(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

	qb := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	tb := &tree.TableName{}
	tb.SchemaName = "db"
	tb.ObjectName = "v"
	bc := NewBindContext(qb, nil)
	_, err = qb.buildTable(tb, bc, nil)
	assert.Error(t, err)
}

func TestBindViewUsesStoredSQLModeForPipesAsConcat(t *testing.T) {
	sqlMode := "PIPES_AS_CONCAT"
	builder, nodeID := buildViewForSQLModeTest(t, "v_pipe", ViewData{
		Stmt:            "create view v_pipe as select a||b as c from t",
		DefaultDatabase: "db",
		SQLMode:         &sqlMode,
		SecurityType:    "DEFINER",
	})

	projectExpr := builder.qry.Nodes[nodeID].ProjectList[0]
	require.True(t, exprContainsFunc(projectExpr, "concat"))
	require.False(t, exprContainsFunc(projectExpr, "or"))
}

func TestBindViewUsesStoredSQLModeForANSIQuotes(t *testing.T) {
	sqlMode := "ANSI_QUOTES"
	builder, nodeID := buildViewForSQLModeTest(t, "v_ansi", ViewData{
		Stmt:            `create view v_ansi as select "a" as c from t`,
		DefaultDatabase: "db",
		SQLMode:         &sqlMode,
		SecurityType:    "DEFINER",
	})

	projectExpr := builder.qry.Nodes[nodeID].ProjectList[0]
	require.NotNil(t, projectExpr.GetCol())
	require.Equal(t, "a", projectExpr.GetCol().Name)
}

func TestBindViewWithoutStoredSQLModeUsesLegacyPipeConcat(t *testing.T) {
	builder, nodeID := buildViewForSQLModeTest(t, "v_legacy_pipe", ViewData{
		Stmt:            "create view v_legacy_pipe as select a||b as c from t",
		DefaultDatabase: "db",
		SecurityType:    "DEFINER",
	})

	projectExpr := builder.qry.Nodes[nodeID].ProjectList[0]
	require.True(t, exprContainsFunc(projectExpr, "concat"))
	require.False(t, exprContainsFunc(projectExpr, "or"))
}

func buildViewForSQLModeTest(t *testing.T, viewName string, viewData ViewData) (*QueryBuilder, int32) {
	t.Helper()
	ctrl := gomock.NewController(t)
	t.Cleanup(ctrl.Finish)

	type arg struct {
		obj   *ObjectRef
		table *TableDef
	}
	viewJSON, err := json.Marshal(viewData)
	require.NoError(t, err)

	store := map[string]arg{
		"db.t": {
			obj: &plan.ObjectRef{SchemaName: "db", ObjName: "t"},
			table: &plan.TableDef{
				DbName:    "db",
				Name:      "t",
				TableType: catalog.SystemOrdinaryRel,
				Cols: []*ColDef{
					{Name: "a", Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen, Table: "t"}},
					{Name: "b", Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen, Table: "t"}},
				},
			},
		},
		"db." + viewName: {
			obj: &plan.ObjectRef{SchemaName: "db", ObjName: viewName},
			table: &plan.TableDef{
				DbName:    "db",
				Name:      viewName,
				TableType: catalog.SystemViewRel,
				ViewSql:   &plan.ViewDef{View: string(viewJSON)},
			},
		},
	}

	ctx := NewMockCompilerContext2(ctrl)
	ctx.EXPECT().ResolveVariable(gomock.Any(), gomock.Any(), gomock.Any()).Return("", nil).AnyTimes()
	ctx.EXPECT().Resolve(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(schemaName string, tableName string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
			if schemaName == "" {
				schemaName = "db"
			}
			x := store[schemaName+"."+tableName]
			return x.obj, x.table, nil
		}).AnyTimes()
	ctx.EXPECT().GetContext().Return(context.Background()).AnyTimes()
	ctx.EXPECT().SetContext(gomock.Any()).AnyTimes()
	ctx.EXPECT().GetProcess().Return(nil).AnyTimes()
	ctx.EXPECT().Stats(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	ctx.EXPECT().GetBuildingAlterView().Return(false, "", "").AnyTimes()
	ctx.EXPECT().DatabaseExists(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	ctx.EXPECT().GetLowerCaseTableNames().Return(int64(1)).AnyTimes()
	ctx.EXPECT().GetSubscriptionMeta(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	ctx.EXPECT().DefaultDatabase().Return("db").AnyTimes()
	ctx.EXPECT().GetAccountId().Return(uint32(0), nil).AnyTimes()
	ctx.EXPECT().GetQueryingSubscription().Return(nil).AnyTimes()

	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	bindCtx := NewBindContext(builder, nil)
	tableName := &tree.TableName{}
	tableName.SchemaName = "db"
	tableName.ObjectName = tree.Identifier(viewName)
	nodeID, err := builder.buildTable(tableName, bindCtx, nil)
	require.NoError(t, err)
	require.Equal(t, plan.Node_PROJECT, builder.qry.Nodes[nodeID].NodeType)
	require.Len(t, builder.qry.Nodes[nodeID].ProjectList, 1)
	return builder, nodeID
}

func exprContainsFunc(expr *plan.Expr, name string) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if fn.Func.GetObjName() == name {
		return true
	}
	for _, arg := range fn.Args {
		if exprContainsFunc(arg, name) {
			return true
		}
	}
	return false
}

func TestTempTableAliasBindingUsesOriginName(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := NewMockCompilerContext2(ctrl)
	ctx.EXPECT().ResolveVariable(gomock.Any(), gomock.Any(), gomock.Any()).Return("", nil).AnyTimes()
	ctx.EXPECT().Resolve(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(schemaName string, tableName string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
			if schemaName == "" {
				schemaName = "db"
			}
			obj := &plan.ObjectRef{
				SchemaName: schemaName,
				ObjName:    "__mo_tmp_real",
			}
			tbl := &plan.TableDef{
				DbName: schemaName,
				Name:   "__mo_tmp_real",
				Cols: []*plan.ColDef{
					{
						Name: "a",
						Typ:  plan.Type{Id: int32(types.T_int64)},
					},
					{
						Name: "b",
						Typ:  plan.Type{Id: int32(types.T_int64)},
					},
				},
			}
			return obj, tbl, nil
		}).AnyTimes()
	ctx.EXPECT().GetContext().Return(context.Background()).AnyTimes()
	ctx.EXPECT().GetProcess().Return(nil).AnyTimes()
	ctx.EXPECT().Stats(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	ctx.EXPECT().GetBuildingAlterView().Return(false, "", "").AnyTimes()
	ctx.EXPECT().DatabaseExists(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	ctx.EXPECT().GetLowerCaseTableNames().Return(int64(1)).AnyTimes()
	ctx.EXPECT().GetSubscriptionMeta(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	ctx.EXPECT().DefaultDatabase().Return("db").AnyTimes()
	ctx.EXPECT().GetAccountId().Return(uint32(0), nil).AnyTimes()
	ctx.EXPECT().GetQueryingSubscription().Return(nil).AnyTimes()

	qb := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	bc := NewBindContext(qb, nil)
	tb := &tree.TableName{}
	tb.SchemaName = "db"
	tb.ObjectName = "t1"
	nodeID, err := qb.buildTable(&tree.AliasedTableExpr{Expr: tb}, bc, nil)
	require.NoError(t, err)

	_, ok := bc.bindingByTable["t1"]
	require.True(t, ok)
	_, ok = bc.bindingByTable["__mo_tmp_real"]
	require.False(t, ok)

	require.Equal(t, "t1", qb.qry.Nodes[nodeID].TableDef.OriginalName)
	require.Equal(t, "__mo_tmp_real", qb.qry.Nodes[nodeID].TableDef.Name)
}

func Test_cte(t *testing.T) {
	sqls := []string{
		"select table_catalog, table_schema, table_name, table_type, engine\nfrom information_schema.tables\nwhere table_schema = 'mo_catalog' and table_type = 'BASE TABLE'\norder by table_name;",
	}
	testutil.NewProc(t)
	mock := NewMockOptimizer(false)

	for _, sql := range sqls {
		logicPlan, err := runOneStmt(mock, t, sql)
		if err != nil {
			t.Fatalf("%+v", err)
		}
		outPutPlan(logicPlan, true, t)
	}
}

type Kase struct {
	sql     string
	comment string
}

var rightCases = []Kase{
	{
		"with recursive c as (select a from cte_test.t1 union all select a+1 from c where a < 2 union all select a from c where a < 2), d as (select a from c union all select a+1 from d where a < 2) select distinct tt.* from ( SELECT * FROM c UNION ALL SELECT * FROM d) tt order by tt.a;",
		"",
	},
	{
		"select * from cte_test.v2",
		"",
	},
	{
		"with \n    qn as (select * from t2),\n    qn2 as (\n        with qn3 as (select * from qn)\n        select * from qn3\n    )\nselect * from bvt_test2.t3 where exists (select * from qn);",
		"",
	},
	{
		"select information_schema.REFERENTIAL_CONSTRAINTS.CONSTRAINT_SCHEMA,\n       information_schema.REFERENTIAL_CONSTRAINTS.CONSTRAINT_NAME,\n       information_schema.REFERENTIAL_CONSTRAINTS.TABLE_NAME,\n       information_schema.REFERENTIAL_CONSTRAINTS.REFERENCED_TABLE_NAME,\n       information_schema.REFERENTIAL_CONSTRAINTS.UNIQUE_CONSTRAINT_NAME,\n       information_schema.REFERENTIAL_CONSTRAINTS.UNIQUE_CONSTRAINT_SCHEMA,\n       information_schema.KEY_COLUMN_USAGE.COLUMN_NAME\nfrom information_schema.REFERENTIAL_CONSTRAINTS\n         join information_schema.KEY_COLUMN_USAGE\n              on (information_schema.REFERENTIAL_CONSTRAINTS.CONSTRAINT_SCHEMA =\n                  information_schema.KEY_COLUMN_USAGE.CONSTRAINT_SCHEMA and\n                  information_schema.REFERENTIAL_CONSTRAINTS.CONSTRAINT_NAME =\n                  information_schema.KEY_COLUMN_USAGE.CONSTRAINT_NAME and\n                  information_schema.REFERENTIAL_CONSTRAINTS.TABLE_NAME =\n                  information_schema.KEY_COLUMN_USAGE.TABLE_NAME)\nwhere (information_schema.REFERENTIAL_CONSTRAINTS.CONSTRAINT_SCHEMA in ('plat_content') or\n       information_schema.REFERENTIAL_CONSTRAINTS.CONSTRAINT_SCHEMA in ('plat_content'))\norder by information_schema.KEY_COLUMN_USAGE.CONSTRAINT_SCHEMA asc,\n         information_schema.KEY_COLUMN_USAGE.CONSTRAINT_NAME asc,\n         information_schema.KEY_COLUMN_USAGE.ORDINAL_POSITION asc;",
		"",
	},
	{
		"select * from bvt_test3.cte_view order by EmployeeLevel",
		"",
	},
	{
		"select * from cte_test.c",
		"",
	},
	{
		"with \n\tc as (\n\t\tselect * from cte_test2.vt1\n\t)\nselect \n\t*\nfrom\n\t(\n\t\tselect * from c\n\t\tunion all\n\t\tselect * from cte_test2.vv1\n\t) u",
		"",
	},
	{
		"select * from vv2; ",
		"",
	},
	{
		"select * from vv3; ",
		"",
	},
}

func TestRightCases(t *testing.T) {
	testutil.NewProc(t)
	mock := NewMockOptimizer(false)
	for _, kase := range rightCases {
		_, err := runOneStmt(mock, t, kase.sql)
		require.NoError(t, err, kase.comment, kase.sql)
	}
}

var wrongCases = []Kase{
	{
		"WITH qn2 AS (SELECT a FROM qn WHERE a IS NULL or a>0),\nqn AS (SELECT b as a FROM bvt_test1.t1)\nSELECT qn2.a  FROM qn2;",
		"SQL parser error: table \"qn\" does not exist",
	},
	{
		"with qn1 as (with qn3 as (select * from qn2) select * from qn3),\n     qn2 as (select 1)\nselect * from qn1;",
		"SQL parser error: table \"qn2\" does not exist",
	},
	{
		"WITH qn2 AS (SELECT a FROM qn WHERE a IS NULL or a>0),\nqn AS (SELECT b as a FROM qn2)\nSELECT qn.a  FROM qn;",

		"SQL parser error: table \"qn\" does not exist",
	},
	{

		"with qn as (select * from t2 where t2.b=t3.a)\nselect * from bvt_test2.t3 where exists (select * from qn);",
		"invalid input: missing FROM-clause entry for table 't3'",
	},
	{

		"with qn as (select * from t2 where t2.b=t3.a)\nselect * from bvt_test2.t3 where not exists (select * from qn);",

		"invalid input: missing FROM-clause entry for table 't3'",
	},
}

func TestWrongCases(t *testing.T) {
	testutil.NewProc(t)
	mock := NewMockOptimizer(false)
	for _, kase := range wrongCases {
		_, err := runOneStmt(mock, t, kase.sql)
		require.Error(t, err, kase.comment, kase.sql)
	}
}

func TestMissingBaseTableUsesNoSuchTableError(t *testing.T) {
	testutil.NewProc(t)
	_, err := runOneStmt(NewMockOptimizer(false), t, "select * from mo_odbc_missing_state")
	var detail *moerr.Error
	require.ErrorAs(t, err, &detail)
	require.Equal(t, moerr.ErrNoSuchTable, detail.ErrorCode())
	require.Equal(t, moerr.ER_NO_SUCH_TABLE, detail.MySQLCode())
	require.Equal(t, "42S02", detail.SqlState())
	require.EqualError(t, detail, `SQL parser error: table "mo_odbc_missing_state" does not exist`)
}

func TestDefaultBigStats(t *testing.T) {
	stats := DefaultBigStats()
	require.Greater(t, stats.BlockNum, int32(BlockThresholdForOneCN))
}

func TestAppendSelectListNameConstHeading(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select name_const('myname', 14), name_const(123, -456), name_const('myname', 14) as alias_name, name_const(('paren_name'), (14))", 1)
	require.NoError(t, err)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	_, err = appendSelectList(builder, bindCtx, nil, selectClause.Exprs...)
	require.NoError(t, err)
	require.Equal(t, []string{"myname", "123", "alias_name", "paren_name"}, bindCtx.headings)
}

func genBuilderAndCtx() (builder *QueryBuilder, bindCtx *BindContext) {
	builder = NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx = NewBindContext(builder, nil)

	typ := types.T_int64.ToType()
	plan2Type := makePlan2Type(&typ)
	bind := &Binding{
		tag:            1,
		nodeId:         0,
		db:             "select_test",
		table:          "bind_select",
		tableID:        0,
		cols:           []string{"a", "b", "c"},
		colIsHidden:    []bool{false, false, false},
		types:          []*plan.Type{&plan2Type, &plan2Type, &plan2Type},
		refCnts:        []uint{0, 0, 0},
		colIdByName:    map[string]int32{"a": 0, "b": 1, "c": 2},
		isClusterTable: false,
	}
	bindCtx.bindings = append(bindCtx.bindings, bind)
	bindCtx.bindingByTable[bind.table] = bind
	for _, col := range bind.cols {
		bindCtx.bindingByCol[col] = bind
	}
	bindCtx.bindingByTag[bind.tag] = bind
	return
}

func TestQueryBuilder_bindWhere(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	bindCtx.binder = NewWhereBinder(builder, bindCtx)

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select * from select_test.bind_select where a > 0 and b < 0 or c = 0", 1)
	clause := stmts[0].(*tree.Select).Select.(*tree.SelectClause).Where

	newNodeID, boundFilterList, notCacheable, err := builder.bindWhere(bindCtx, clause, 0, false)
	require.NoError(t, err)
	require.Equal(t, int32(0), newNodeID)
	require.Equal(t, 1, len(boundFilterList))
	require.Equal(t, int32(types.T_bool), boundFilterList[0].Typ.Id)
	// a > 0 and b < 0 or c = 0
	{
		funcExpr0, ok := boundFilterList[0].Expr.(*plan.Expr_F)
		require.True(t, ok)
		require.Equal(t, "or", funcExpr0.F.Func.ObjName)
		require.Equal(t, 2, len(funcExpr0.F.Args))
		// a > 0 and b < 0
		{
			funcExpr1, ok := funcExpr0.F.Args[0].Expr.(*plan.Expr_F)
			require.True(t, ok)
			require.Equal(t, "and", funcExpr1.F.Func.ObjName)
			// a > 0
			funcExpr2, ok := funcExpr1.F.Args[0].Expr.(*plan.Expr_F)
			require.True(t, ok)
			require.Equal(t, ">", funcExpr2.F.Func.ObjName)
			require.Equal(t, "a", funcExpr2.F.Args[0].Expr.(*plan.Expr_Col).Col.Name)
			require.Equal(t, int64(0), funcExpr2.F.Args[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val)
			// b < 0
			funcExpr3, ok := funcExpr1.F.Args[1].Expr.(*plan.Expr_F)
			require.True(t, ok)
			require.Equal(t, "<", funcExpr3.F.Func.ObjName)
			require.Equal(t, "b", funcExpr3.F.Args[0].Expr.(*plan.Expr_Col).Col.Name)
			require.Equal(t, int64(0), funcExpr3.F.Args[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val)
		}
		// c = 0
		funcExpr4, ok := funcExpr0.F.Args[1].Expr.(*plan.Expr_F)
		require.True(t, ok)
		require.Equal(t, "=", funcExpr4.F.Func.ObjName)
		require.Equal(t, "c", funcExpr4.F.Args[0].Expr.(*plan.Expr_Col).Col.Name)
		require.Equal(t, int64(0), funcExpr4.F.Args[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val)
	}

	require.False(t, notCacheable)
}

func TestQueryBuilder_bindGroupBy(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select group by a", 1)
	clause := stmts[0].(*tree.Select).Select.(*tree.SelectClause).GroupBy

	_, err := builder.bindGroupBy(bindCtx, clause, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, len(bindCtx.groups))
	colExpr, ok := bindCtx.groups[0].Expr.(*plan.Expr_Col)
	require.True(t, ok)
	require.Equal(t, "a", colExpr.Col.Name)

	require.Equal(t, 1, len(bindCtx.groupByAst))
	require.Equal(t, int32(0), bindCtx.groupByAst["bind_select.a"])

	require.Equal(t, 1, len(bindCtx.groupingFlag))
	require.True(t, bindCtx.groupingFlag[0])

	// TODO time window ast
}

func TestQueryBuilder_bindGroupByNull(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select count(*) from select_test.bind_select group by null", 1)
	require.NoError(t, err)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	_, err = builder.bindGroupBy(bindCtx, selectClause.GroupBy, selectClause.Exprs, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, len(bindCtx.groups))
	require.True(t, isNullExpr(bindCtx.groups[0]))

	require.Equal(t, 1, len(bindCtx.groupingFlag))
	require.True(t, bindCtx.groupingFlag[0])
}

func TestQueryBuilder_bindGroupByOrdinalPosition(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select a + 1 as x from select_test.bind_select group by 1", 1)
	require.NoError(t, err)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	_, err = builder.bindGroupBy(bindCtx, selectClause.GroupBy, selectClause.Exprs, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, len(bindCtx.groups))
	funcExpr, ok := bindCtx.groups[0].Expr.(*plan.Expr_F)
	require.True(t, ok)
	require.Equal(t, "+", funcExpr.F.Func.ObjName)
	require.Equal(t, "a", funcExpr.F.Args[0].Expr.(*plan.Expr_Col).Col.Name)
	require.Equal(t, int64(1), funcExpr.F.Args[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val)
}

func TestQueryBuilderBuildRollupOrderByGroupingExpression(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select grouping(a) as grouping_a, grouping(b) as grouping_b, count(*)
		from select_test.bind_select
		group by a, b with rollup
		order by GROUPING(A), GROUPING(B)`,
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	query := queryPlan.GetQuery()
	require.NotEmpty(t, query.Steps)
	rootNode := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Equal(t, plan.Node_PROJECT, rootNode.NodeType)
	require.Len(t, rootNode.ProjectList, 3)

	var sortNode *plan.Node
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_SORT {
			sortNode = node
			break
		}
	}
	require.NotNil(t, sortNode)
	require.Len(t, sortNode.OrderBy, 2)
	require.Equal(t, int32(3), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	require.Equal(t, int32(4), sortNode.OrderBy[1].Expr.GetCol().ColPos)
	require.Len(t, query.Nodes[sortNode.Children[0]].ProjectList, 5)
}

func TestQueryBuilderBuildRollupOrderByWrappedGroupingColumns(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select coalesce(a, -1), coalesce(b, -1), count(*), grouping(a), grouping(b)
		from select_test.bind_select
		group by a, b with rollup
		order by grouping(a), a, grouping(b), b`,
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	query := queryPlan.GetQuery()
	require.NotEmpty(t, query.Steps)
	rootNode := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Equal(t, plan.Node_PROJECT, rootNode.NodeType)
	require.Len(t, rootNode.ProjectList, 5)
	require.Len(t, query.Headings, 5)

	var sortNode *plan.Node
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_SORT {
			sortNode = node
			break
		}
	}
	require.NotNil(t, sortNode)
	require.Len(t, sortNode.OrderBy, 4)
	for i, orderBy := range sortNode.OrderBy {
		require.Equal(t, int32(5+i), orderBy.Expr.GetCol().ColPos)
	}
	require.Len(t, query.Nodes[sortNode.Children[0]].ProjectList, 9)
}

func TestQueryBuilderBuildRollupOrderByWrappedGroupingColumnResolution(t *testing.T) {
	testCases := []struct {
		name             string
		sql              string
		wantOrderColumns []int32
		wantProjectLen   int
	}{
		{
			name: "select alias takes precedence",
			sql: `select coalesce(a, -1) as a, count(*), grouping(a)
				from select_test.bind_select
				group by a with rollup
				order by a, grouping(a)`,
			wantOrderColumns: []int32{0, 3},
			wantProjectLen:   4,
		},
		{
			name: "selected expression is reused",
			sql: `select coalesce(a, -1), count(*), grouping(a)
				from select_test.bind_select
				group by a with rollup
				order by coalesce(a, -1), grouping(a)`,
			wantOrderColumns: []int32{0, 3},
			wantProjectLen:   4,
		},
		{
			name: "aliased selected expression is reused",
			sql: `select a + 0 as adjusted_a, count(*), grouping(a)
				from select_test.bind_select
				group by a with rollup
				order by a + 0, grouping(a)`,
			wantOrderColumns: []int32{0, 3},
			wantProjectLen:   4,
		},
		{
			name: "selected column is reused and wrapped column is hidden",
			sql: `select a, coalesce(b, -1), count(*), grouping(b)
				from select_test.bind_select
				group by a, b with rollup
				order by a, grouping(b), b`,
			wantOrderColumns: []int32{0, 4, 5},
			wantProjectLen:   6,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, testCase.sql, 1)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
			require.NoError(t, err)

			var sortNode *plan.Node
			for _, node := range queryPlan.GetQuery().Nodes {
				if node.NodeType == plan.Node_SORT {
					sortNode = node
					break
				}
			}
			require.NotNil(t, sortNode)
			require.Len(t, sortNode.OrderBy, len(testCase.wantOrderColumns))
			for i, wantColPos := range testCase.wantOrderColumns {
				require.Equal(t, wantColPos, sortNode.OrderBy[i].Expr.GetCol().ColPos)
			}
			require.Len(t, queryPlan.GetQuery().Nodes[sortNode.Children[0]].ProjectList, testCase.wantProjectLen)
		})
	}
}

func TestQueryBuilderBuildRollupOrderByLiteralCaseDifference(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select concat(cast(a as char), 'X') as marker, a, count(*)
		from select_test.bind_select
		group by a with rollup
		order by concat(cast(a as char), 'x')`,
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	var sortNode *plan.Node
	for _, node := range queryPlan.GetQuery().Nodes {
		if node.NodeType == plan.Node_SORT {
			sortNode = node
			break
		}
	}
	require.NotNil(t, sortNode)
	require.Len(t, sortNode.OrderBy, 1)
	// A different string literal must keep its own scalar sort expression.
	// Its only column dependency is the visible a slot, so evaluate it above
	// the UNION without adding a hidden grouping-set projection.
	key := sortNode.OrderBy[0].Expr
	require.Equal(t, "concat", key.GetF().GetFunc().GetObjName())
	var cols []int32
	var literals []string
	require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
		if col := expr.GetCol(); col != nil {
			cols = append(cols, col.ColPos)
		}
		if lit := expr.GetLit(); lit != nil {
			if _, ok := lit.Value.(*plan.Literal_Sval); ok {
				literals = append(literals, lit.GetSval())
			}
		}
		return nil
	}))
	require.Equal(t, []int32{1}, cols)
	require.Equal(t, []string{"x"}, literals)
	require.Len(t, queryPlan.GetQuery().Nodes[sortNode.Children[0]].ProjectList, 3)
}

func TestQueryBuilderBuildGroupingSetOrderByIdentifierCaseDifference(t *testing.T) {
	for _, groupBy := range []string{
		"a with rollup",
		"cube(a)",
		"grouping sets ((a), ())",
	} {
		t.Run(groupBy, func(t *testing.T) {
			stmts, err := parsers.Parse(
				context.TODO(),
				dialect.MYSQL,
				fmt.Sprintf(`select abs(a), count(*)
					from select_test.bind_select
					group by %s
					order by abs(A), grouping(a)`, groupBy),
				1,
			)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
			require.NoError(t, err)

			var sortNode *plan.Node
			for _, node := range queryPlan.GetQuery().Nodes {
				if node.NodeType == plan.Node_SORT {
					sortNode = node
					break
				}
			}
			require.NotNil(t, sortNode)
			require.Len(t, sortNode.OrderBy, 2)
			require.Equal(t, int32(0), sortNode.OrderBy[0].Expr.GetCol().ColPos)
		})
	}
}

func TestQueryBuilderBuildRollupOrderByCorrelatedScalarSubquery(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select coalesce(a, -1), count(*)
		from select_test.bind_select
		group by a with rollup
		order by (select a)`,
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	var sortNode *plan.Node
	for _, node := range queryPlan.GetQuery().Nodes {
		if node.NodeType == plan.Node_SORT {
			sortNode = node
			break
		}
	}
	require.NotNil(t, sortNode)
	require.Len(t, sortNode.OrderBy, 1)
	require.Equal(t, int32(2), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	require.Len(t, queryPlan.GetQuery().Nodes[sortNode.Children[0]].ProjectList, 3)
}

func TestQueryBuilderBuildGroupingSetOrderByWrappedGroupingColumns(t *testing.T) {
	for _, groupBy := range []string{
		"a, b with rollup",
		"cube(a, b)",
		"grouping sets ((a, b), (a), ())",
	} {
		t.Run(groupBy, func(t *testing.T) {
			stmts, err := parsers.Parse(
				context.TODO(),
				dialect.MYSQL,
				fmt.Sprintf(`select coalesce(a, -1), coalesce(b, -1), count(*), grouping(a), grouping(b)
					from select_test.bind_select
					group by %s
					order by grouping(a), a, grouping(b), b`, groupBy),
				1,
			)
			require.NoError(t, err)

			_, err = BuildPlan(NewMockCompilerContext(true), stmts[0], false)
			require.NoError(t, err)
		})
	}
}

func TestQueryBuilderBuildDistinctRollupRejectsUnselectedGroupingColumnOrder(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select distinct coalesce(a, -1), grouping(a)
		from select_test.bind_select
		group by a with rollup
		order by a`,
		1,
	)
	require.NoError(t, err)

	_, err = BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.Error(t, err)
}

func TestQueryBuilderBuildRollupOrderByGroupingExpressionWithStar(t *testing.T) {
	testCases := []struct {
		name       string
		selectList string
	}{
		{name: "star", selectList: "*"},
		{name: "qualified star", selectList: "t.*"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			stmts, err := parsers.Parse(
				context.TODO(),
				dialect.MYSQL,
				fmt.Sprintf(`select %s from select_test.bind_select as t
				group by a, b, c with rollup order by grouping(a)`, testCase.selectList),
				1,
			)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
			require.NoError(t, err)

			query := queryPlan.GetQuery()
			rootNode := query.Nodes[query.Steps[len(query.Steps)-1]]
			require.Equal(t, plan.Node_PROJECT, rootNode.NodeType)
			require.Len(t, rootNode.ProjectList, 3)
			require.Len(t, query.Headings, 3)

			var sortNode *plan.Node
			for _, node := range query.Nodes {
				if node.NodeType == plan.Node_SORT {
					sortNode = node
					break
				}
			}
			require.NotNil(t, sortNode)
			require.Len(t, query.Nodes[sortNode.Children[0]].ProjectList, 4)
		})
	}
}

func TestQueryBuilderBuildRollupOrderByGroupingExpressionUsesSelectAlias(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select 100 as b, grouping(a) as grouping_a, count(*)
		from select_test.bind_select
		group by a, b with rollup
		order by grouping(a) + b`,
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	foundHiddenProject := false
	for _, node := range queryPlan.GetQuery().Nodes {
		if node.NodeType != plan.Node_PROJECT || len(node.ProjectList) != 4 {
			continue
		}
		hiddenFunc := node.ProjectList[3].GetF()
		if hiddenFunc == nil || hiddenFunc.Func.ObjName != "+" {
			continue
		}
		foundHiddenProject = true
		require.Len(t, hiddenFunc.Args, 2)
		require.True(t, planExprContainsInt64Literal(hiddenFunc.Args[1], 100))
	}
	require.True(t, foundHiddenProject)
}

func planExprContainsInt64Literal(expr *plan.Expr, expected int64) bool {
	if literal := expr.GetLit(); literal != nil && literal.GetI64Val() == expected {
		return true
	}
	if function := expr.GetF(); function != nil {
		for _, arg := range function.Args {
			if planExprContainsInt64Literal(arg, expected) {
				return true
			}
		}
	}
	return false
}

func TestQueryBuilderBuildRollupOrderByGroupingExpressionIsReentrant(t *testing.T) {
	for _, isPrepare := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepare=%t", isPrepare), func(t *testing.T) {
			stmts, err := parsers.Parse(
				context.TODO(),
				dialect.MYSQL,
				`select grouping(a), count(*) from select_test.bind_select
				group by a with rollup order by grouping(a) + 1`,
				1,
			)
			require.NoError(t, err)

			selectStmt := stmts[0].(*tree.Select)
			orderExpr := tree.String(selectStmt.OrderBy[0].Expr, dialect.MYSQL)
			firstNodeCount := 0
			for buildIndex := range 2 {
				queryPlan, buildErr := BuildPlan(NewMockCompilerContext(true), stmts[0], isPrepare)
				require.NoError(t, buildErr)
				require.NotNil(t, queryPlan.GetQuery())
				require.Equal(t, orderExpr, tree.String(selectStmt.OrderBy[0].Expr, dialect.MYSQL))
				if buildIndex == 0 {
					firstNodeCount = len(queryPlan.GetQuery().Nodes)
				} else {
					require.Len(t, queryPlan.GetQuery().Nodes, firstNodeCount)
				}
			}
		})
	}
}

func TestQueryBuilderBuildRollupOrderByQualifiedGroupingColumn(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select grouping(a) as grouping_a, count(*)
		from select_test.bind_select as t
		group by a with rollup
		order by grouping(a)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	orderFunc := selectStmt.OrderBy[0].Expr.(*tree.FuncExpr)
	orderFunc.Exprs[0] = tree.NewUnresolvedName(tree.NewCStr("t", 0), tree.NewCStr("a", 0))

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	query := queryPlan.GetQuery()
	rootNode := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Equal(t, plan.Node_PROJECT, rootNode.NodeType)
	require.Len(t, rootNode.ProjectList, len(selectClause.Exprs))
	require.Len(t, query.Headings, len(selectClause.Exprs))

	var sortNode *plan.Node
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_SORT {
			sortNode = node
			break
		}
	}
	require.NotNil(t, sortNode)
	require.Len(t, sortNode.OrderBy, 1)
	require.Equal(t, int32(2), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	require.Len(t, query.Nodes[sortNode.Children[0]].ProjectList, 3)
}

func TestQueryBuilderBuildRollupOrderByGroupingExpressionIgnoresAliasShadowing(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select grouping(a) as b, grouping(b) as grouping_b, count(*)
		from select_test.bind_select
		group by a, b with rollup
		order by grouping(b)`,
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	query := queryPlan.GetQuery()
	var sortNode *plan.Node
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_SORT {
			sortNode = node
			break
		}
	}
	require.NotNil(t, sortNode)
	require.Len(t, sortNode.OrderBy, 1)
	require.NotNil(t, sortNode.OrderBy[0].Expr.GetCol())
	require.Equal(t, int32(3), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	require.Len(t, query.Nodes[sortNode.Children[0]].ProjectList, 4)
}

func TestQueryBuilderBuildRollupOrderByGroupingBinaryExpression(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select grouping(a) + 0 as ga, count(*)
		from select_test.bind_select
		group by a with rollup
		order by grouping(a) + 0`,
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	query := queryPlan.GetQuery()
	var sortNode *plan.Node
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_SORT {
			sortNode = node
			break
		}
	}
	require.NotNil(t, sortNode)
	require.Len(t, sortNode.OrderBy, 1)
	require.NotNil(t, sortNode.OrderBy[0].Expr.GetCol())
	require.Equal(t, int32(2), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	require.Len(t, query.Nodes[sortNode.Children[0]].ProjectList, 3)
}

func TestQueryBuilderBuildRollupOrderByNestedGroupingExpression(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select if(grouping(a), 1, 0) as ga, count(*)
		from select_test.bind_select
		group by a with rollup
		order by if(grouping(a), 1, 0)`,
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.NoError(t, err)

	query := queryPlan.GetQuery()
	var sortNode *plan.Node
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_SORT {
			sortNode = node
			break
		}
	}
	require.NotNil(t, sortNode)
	require.Len(t, sortNode.OrderBy, 1)
	require.NotNil(t, sortNode.OrderBy[0].Expr.GetCol())
	require.Equal(t, int32(2), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	require.Len(t, query.Nodes[sortNode.Children[0]].ProjectList, 3)
}

func TestQueryBuilderBuildRollupOrderByAmbiguousGroupingColumn(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select count(*)
		from select_test.bind_select as t1, select_test.bind_select as t2
		group by t1.a, t2.a with rollup
		order by grouping(a)`,
		1,
	)
	require.NoError(t, err)

	_, err = BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.Error(t, err)
}

func TestAppendGroupingSetOrderByProjects(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select grouping(a, b) as grouping_ab, count(*) as row_count
		from select_test.bind_select
		group by a, b with rollup
		order by grouping(a, b) desc, 2, grouping(a)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	branchExprs, rewrittenOrderBy, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, false)
	require.NoError(t, err)
	require.Len(t, branchExprs, 4)
	require.Len(t, selectClause.Exprs, 2)

	// Hidden grouping keys are tracked positionally (k-th appended hidden column)
	// and resolved to an absolute ordinal later against the star-expanded width.
	// grouping(a, b) -> 0th hidden, ordinal 2 passes through, grouping(a) -> 1st hidden.
	require.Equal(t, []int{0, -1, 1}, orderResolve.hiddenIdx)
	require.Equal(t, tree.Descending, selectStmt.OrderBy[0].Direction)

	existingPos, ok := rewrittenOrderBy[1].Expr.(*tree.NumVal)
	require.True(t, ok)
	pos, ok := existingPos.Int64()
	require.True(t, ok)
	require.Equal(t, int64(2), pos)
}

func TestAppendGroupingSetOrderByProjectsIgnoresAliasShadowing(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select grouping(a) as b, grouping(b) as grouping_b, count(*)
		from select_test.bind_select
		group by a, b with rollup
		order by grouping(b)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	branchExprs, _, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, false)
	require.NoError(t, err)
	require.Len(t, branchExprs, 4)

	// grouping(b) -> 0th appended hidden key (visible len 3, hidden at tail).
	require.Equal(t, []int{0}, orderResolve.hiddenIdx)
}

func TestAppendGroupingSetOrderByProjectsDefersAmbiguousColumnToBinder(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select grouping(a) as grouping_a, count(*)
		from select_test.bind_select as t1, select_test.bind_select as t2
		group by t1.a, t2.a with rollup
		order by grouping(a)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	branchExprs, _, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, false)
	require.NoError(t, err)
	require.Len(t, branchExprs, 3)

	require.Equal(t, []int{0}, orderResolve.hiddenIdx)
}

func TestAppendGroupingSetOrderByProjectsSupportsGroupAlias(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select a as group_a, grouping(a) as grouping_a, count(*)
		from select_test.bind_select
		group by group_a with rollup
		order by grouping(a)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	branchExprs, _, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, false)
	require.NoError(t, err)
	require.Len(t, branchExprs, 4)

	require.Equal(t, []int{0}, orderResolve.hiddenIdx)
}

// For SELECT DISTINCT, a grouping-related ORDER BY expression is deferred until
// the generated branch has real table bindings and a star-expanded projection.
// No hidden key is injected, so DISTINCT semantics are preserved.
func TestAppendGroupingSetOrderByProjectsDistinctReusesVisibleProjection(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select distinct grouping(a), count(*)
		from select_test.bind_select
		group by a with rollup
		order by grouping(a)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	branchExprs, rewrittenOrderBy, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, true)
	require.NoError(t, err)
	// No hidden order key appended: the branch list stays equal to the select list.
	require.Len(t, branchExprs, len(selectClause.Exprs))
	require.Equal(t, []int{-1}, orderResolve.hiddenIdx)
	require.Equal(t, []bool{true}, orderResolve.bindDistinct)
	require.Equal(t,
		tree.String(selectStmt.OrderBy[0].Expr, dialect.MYSQL),
		tree.String(rewrittenOrderBy[0].Expr, dialect.MYSQL))
}

// For SELECT DISTINCT, an ORDER BY expression that is not a visible select-list
// expression is also deferred; the bound DISTINCT path below rejects it with
// the same error as ordinary ORDER BY instead of injecting a hidden key.
func TestAppendGroupingSetOrderByProjectsDistinctRejectsHiddenKey(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select distinct grouping(a)
		from select_test.bind_select
		group by a with rollup
		order by grouping(a) + a`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	branchExprs, _, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, true)
	require.NoError(t, err)
	require.Len(t, branchExprs, len(selectClause.Exprs))
	require.Equal(t, []int{-1}, orderResolve.hiddenIdx)
	require.Equal(t, []bool{true}, orderResolve.bindDistinct)
}

// End-to-end guard: the DISTINCT rejection must also fire through the full plan
// builder, confirming selectClause.Distinct is propagated into the rewrite.
func TestQueryBuilderBuildRollupOrderByGroupingExpressionDistinctRejectsHiddenKey(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select distinct grouping(a)
		from select_test.bind_select
		group by a with rollup
		order by grouping(a) + a`,
		1,
	)
	require.NoError(t, err)

	_, err = BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
}

// End-to-end: for SELECT DISTINCT, an ORDER BY expression that differs from the
// select-list expression only by function-name case or by outer parentheses is
// a valid visible-projection match and must not be rejected.
func TestQueryBuilderBuildRollupOrderByGroupingExpressionDistinctAcceptsEquivalent(t *testing.T) {
	testCases := []struct {
		name string
		sql  string
	}{
		{
			name: "function name case",
			sql: `select distinct GROUPING(A)
				from select_test.bind_select
				group by a with rollup
				order by grouping(a)`,
		},
		{
			name: "outer parens",
			sql: `select distinct grouping(a)
				from select_test.bind_select
				group by a with rollup
				order by (grouping(a))`,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, testCase.sql, 1)
			require.NoError(t, err)

			_, err = BuildPlan(NewMockCompilerContext(true), stmts[0], false)
			require.NoError(t, err)
		})
	}
}

// For SELECT DISTINCT, qualifiers on names outside GROUPING() must be preserved
// so that e.g. t1.b and t2.b are not matched as the same expression.
func TestQueryBuilderBuildRollupOrderByGroupingExpressionDistinctPreservesOuterQualifiers(t *testing.T) {
	// t1.b vs t2.b — the ORDER BY expression is NOT the visible select-list
	// expression, so DISTINCT must reject it.
	sql := `select distinct grouping(a) + t1.b
		from (select a, b from select_test.bind_select) as t1,
		     (select b from select_test.bind_select) as t2
		group by t1.a, t1.b, t2.b with rollup
		order by grouping(a) + t2.b`
	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)

	_, err = BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
}

func TestAppendGroupingSetOrderByNestedProjects(t *testing.T) {
	testCases := []struct {
		name            string
		sql             string
		expectRewritten bool
	}{
		{
			name: "mixed case grouping",
			sql: `select if(GROUPING(A), 'X', 'x') as grouping_a, count(*)
			from select_test.bind_select
			group by a with rollup
			order by IF(grouping(a), 'X', 'x')`,
			expectRewritten: true,
		},
		{
			name: "different literal case",
			sql: `select if(grouping(a), 'X', 'same') as grouping_a, count(*)
			from select_test.bind_select
			group by a with rollup
			order by if(grouping(a), 'x', 'same')`,
			expectRewritten: true,
		},
		{
			name: "ordinary expression",
			sql: `select a + 0 as adjusted_a, count(*)
			from select_test.bind_select
			group by a with rollup
			order by a + 0`,
			expectRewritten: false,
		},
		{
			name: "ambiguous grouping column",
			sql: `select if(grouping(a), 1, 0) as grouping_a, count(*)
			from select_test.bind_select as t1, select_test.bind_select as t2
			group by t1.a, t2.a with rollup
			order by if(grouping(a), 1, 0)`,
			expectRewritten: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, testCase.sql, 1)
			require.NoError(t, err)

			selectStmt := stmts[0].(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			selectExprBefore := tree.String(selectClause.Exprs[0].Expr, dialect.MYSQL)
			orderExprBefore := tree.String(selectStmt.OrderBy[0].Expr, dialect.MYSQL)
			_, _, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, false)
			require.NoError(t, err)

			// A recognized grouping key is appended as a hidden column (idx >= 0);
			// an ordinary expression is left for the binder (idx == -1).
			require.Equal(t, testCase.expectRewritten, orderResolve.hiddenIdx[0] >= 0)
			require.Equal(t, selectExprBefore, tree.String(selectClause.Exprs[0].Expr, dialect.MYSQL))
			require.Equal(t, orderExprBefore, tree.String(selectStmt.OrderBy[0].Expr, dialect.MYSQL))
		})
	}
}

func TestAppendGroupingSetOrderByVisibleMatchUsesOrderAliasPrecedence(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select b as a, a + 0 as source_a, count(*)
		from select_test.bind_select
		group by a, b with rollup
		order by a + 0`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	_, _, orderResolve, err := prepareGroupingSetOrderByProjects(
		nil,
		selectStmt.OrderBy,
		selectClause.Exprs,
		false,
	)
	require.NoError(t, err)
	require.False(t, orderResolve.bindVisible[0],
		"ORDER BY a must resolve to the select alias b, not the source expression a")
}

func TestAppendGroupingSetOrderByNestedQualifiedProject(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select if(grouping(a), 1, 0) as grouping_a, count(*)
		from select_test.bind_select as t
		group by a with rollup
		order by if(grouping(a), 1, 0)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	orderFunc := selectStmt.OrderBy[0].Expr.(*tree.FuncExpr)
	groupingFunc := orderFunc.Exprs[0].(*tree.FuncExpr)
	groupingFunc.Exprs[0] = tree.NewUnresolvedName(tree.NewCStr("t", 0), tree.NewCStr("a", 0))
	branchExprs, _, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, false)
	require.NoError(t, err)
	require.Len(t, branchExprs, 3)

	require.Equal(t, []int{0}, orderResolve.hiddenIdx)
}

func TestQueryBuilder_bindHaving(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select group by a having a > 0", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	_, err := builder.bindGroupBy(bindCtx, selectClause.GroupBy, nil, nil, nil)
	require.NoError(t, err)

	boundHavingList, err := builder.bindHaving(bindCtx, selectClause.Having, NewHavingBinder(builder, bindCtx))
	require.NoError(t, err)
	require.Equal(t, 1, len(boundHavingList))
	require.Equal(t, int32(types.T_bool), boundHavingList[0].Typ.Id)

	funcExpr0, ok := boundHavingList[0].Expr.(*plan.Expr_F)
	require.True(t, ok)
	require.Equal(t, ">", funcExpr0.F.Func.ObjName)
}

func TestQueryBuilder_bindProjection(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	// select a, *
	selectList := tree.SelectExprs{
		tree.SelectExpr{
			Expr: tree.NewUnresolvedName(tree.NewCStr("bind_select", 0), tree.NewCStr("a", 0)),
		},
		tree.SelectExpr{
			Expr: tree.NewUnresolvedName(tree.NewCStr("bind_select", 0), tree.NewCStr("a", 0)),
		},
		tree.SelectExpr{
			Expr: tree.NewUnresolvedName(tree.NewCStr("bind_select", 0), tree.NewCStr("b", 0)),
		},
		tree.SelectExpr{
			Expr: tree.NewUnresolvedName(tree.NewCStr("bind_select", 0), tree.NewCStr("c", 0)),
		},
	}

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	resultLen, _, err := builder.bindProjection(bindCtx, projectionBinder, selectList, false)
	require.NoError(t, err)
	require.Equal(t, 4, resultLen)
}

// genBuilderAndCtxWithColumnType creates a builder and context with a column of specified type
func genBuilderAndCtxWithColumnType(typ types.T, colName string) (*QueryBuilder, *BindContext) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	typesType := typ.ToType()
	plan2Type := makePlan2Type(&typesType)
	bind := &Binding{
		tag:            1,
		nodeId:         0,
		db:             "select_test",
		table:          "bind_select",
		tableID:        0,
		cols:           []string{colName},
		colIsHidden:    []bool{false},
		types:          []*plan.Type{&plan2Type},
		refCnts:        []uint{0},
		colIdByName:    map[string]int32{colName: 0},
		isClusterTable: false,
	}
	bindCtx.bindings = append(bindCtx.bindings, bind)
	bindCtx.bindingByTable[bind.table] = bind
	bindCtx.bindingByCol[colName] = bind
	bindCtx.bindingByTag[bind.tag] = bind
	return builder, bindCtx
}

func TestQueryBuilder_bindTimeWindow(t *testing.T) {
	tests := []struct {
		name          string
		colType       types.T
		colName       string
		expectError   bool
		expectCast    bool
		expectWEnd    types.T
		errorContains string
	}{
		// Temporal types - should work without casting
		{
			name:        "DATETIME type should work",
			colType:     types.T_datetime,
			colName:     "ts",
			expectError: false,
			expectCast:  false,
			expectWEnd:  types.T_datetime,
		},
		{
			name:        "DATE type should work",
			colType:     types.T_date,
			colName:     "ts",
			expectError: false,
			expectCast:  false,
			expectWEnd:  types.T_datetime,
		},
		{
			name:        "TIMESTAMP type should work",
			colType:     types.T_timestamp,
			colName:     "ts",
			expectError: false,
			expectCast:  false,
			expectWEnd:  types.T_timestamp,
		},
		{
			name:        "TIME type should work",
			colType:     types.T_time,
			colName:     "ts",
			expectError: false,
			expectCast:  false,
			expectWEnd:  types.T_time,
		},
		// String types - should be automatically cast to DATETIME
		{
			name:        "VARCHAR type should be cast to DATETIME",
			colType:     types.T_varchar,
			colName:     "ts",
			expectError: false,
			expectCast:  true,
			expectWEnd:  types.T_datetime,
		},
		{
			name:        "CHAR type should be cast to DATETIME",
			colType:     types.T_char,
			colName:     "ts",
			expectError: false,
			expectCast:  true,
			expectWEnd:  types.T_datetime,
		},
		{
			name:        "TEXT type should be cast to DATETIME",
			colType:     types.T_text,
			colName:     "ts",
			expectError: false,
			expectCast:  true,
			expectWEnd:  types.T_datetime,
		},
		// Non-temporal types - should return error
		{
			name:          "INT type should return error",
			colType:       types.T_int64,
			colName:       "ts",
			expectError:   true,
			expectCast:    false,
			errorContains: "must be temporal in time window",
		},
		{
			name:          "FLOAT type should return error",
			colType:       types.T_float64,
			colName:       "ts",
			expectError:   true,
			expectCast:    false,
			errorContains: "must be temporal in time window",
		},
		{
			name:          "BOOL type should return error",
			colType:       types.T_bool,
			colName:       "ts",
			expectError:   true,
			expectCast:    false,
			errorContains: "must be temporal in time window",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder, bindCtx := genBuilderAndCtxWithColumnType(tt.colType, tt.colName)

			// Create a time window AST
			astTimeWindow := &tree.TimeWindow{
				Interval: &tree.Interval{
					Col:  tree.NewUnresolvedName(tree.NewCStr(tt.colName, 0)),
					Val:  tree.NewNumVal(int64(2), "2", false, tree.P_int64),
					Unit: "second",
				},
				Sliding: nil,
				Fill:    nil,
			}

			// Create help function
			helpFunc, err := makeHelpFuncForTimeWindow(astTimeWindow)
			require.NoError(t, err)

			// Create a time window group expression (mock)
			timeWindowGroup := &plan.Expr{
				Typ: plan.Type{
					Id: int32(types.T_datetime),
				},
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 1,
						ColPos: 0,
					},
				},
			}

			// Create projection binder
			havingBinder := NewHavingBinder(builder, bindCtx)
			projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

			// Call bindTimeWindow
			fillType, fillVals, fillCols, interval, sliding, ts, wEnd, boundTimeWindowOrderBy, err := builder.bindTimeWindow(
				bindCtx,
				projectionBinder,
				astTimeWindow,
				timeWindowGroup,
				helpFunc,
			)

			if tt.expectError {
				require.Error(t, err)
				if tt.errorContains != "" {
					require.Contains(t, err.Error(), tt.errorContains)
				}
				// Verify error message contains type information
				if tt.colType != types.T_varchar && tt.colType != types.T_char && tt.colType != types.T_text {
					require.Contains(t, err.Error(), types.Type{Oid: tt.colType}.String())
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, ts)
				require.NotNil(t, interval)
				require.NotNil(t, boundTimeWindowOrderBy)

				// Verify that ts is cast to DATETIME if expectCast is true
				if tt.expectCast {
					require.Equal(t, int32(types.T_datetime), ts.Typ.Id)
					// Verify it's a cast expression
					castExpr, ok := ts.Expr.(*plan.Expr_F)
					require.True(t, ok)
					require.Equal(t, "cast", castExpr.F.Func.ObjName)
				} else {
					// For temporal types, should keep original type
					require.Equal(t, int32(tt.colType), ts.Typ.Id)
				}

				// Verify boundTimeWindowOrderBy
				require.Equal(t, timeWindowGroup, boundTimeWindowOrderBy.Expr)
				require.Equal(t, plan.OrderBySpec_INTERNAL|plan.OrderBySpec_ASC|plan.OrderBySpec_NULLS_FIRST, boundTimeWindowOrderBy.Flag)

				// Verify wEnd is set when sliding is nil
				if astTimeWindow.Sliding == nil {
					require.NotNil(t, wEnd)
					require.Equal(t, int32(tt.expectWEnd), wEnd.Typ.Id)
				} else {
					require.NotNil(t, sliding)
				}

				// Verify fillType is set correctly (should be NONE when Fill is nil)
				if astTimeWindow.Fill == nil {
					require.Equal(t, plan.Node_NONE, fillType)
					require.Nil(t, fillVals)
					require.Nil(t, fillCols)
				}
			}
		})
	}
}

func TestQueryBuilder_bindTimeWindow_WithSliding(t *testing.T) {
	builder, bindCtx := genBuilderAndCtxWithColumnType(types.T_datetime, "ts")

	astTimeWindow := &tree.TimeWindow{
		Interval: &tree.Interval{
			Col:  tree.NewUnresolvedName(tree.NewCStr("ts", 0)),
			Val:  tree.NewNumVal(int64(2), "2", false, tree.P_int64),
			Unit: "second",
		},
		Sliding: &tree.Sliding{
			Val:  tree.NewNumVal(int64(1), "1", false, tree.P_int64),
			Unit: "second",
		},
		Fill: nil,
	}

	helpFunc, err := makeHelpFuncForTimeWindow(astTimeWindow)
	require.NoError(t, err)

	timeWindowGroup := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_datetime)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 1, ColPos: 0},
		},
	}

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

	_, _, _, _, sliding, ts, wEnd, _, err := builder.bindTimeWindow(
		bindCtx,
		projectionBinder,
		astTimeWindow,
		timeWindowGroup,
		helpFunc,
	)

	require.NoError(t, err)
	require.NotNil(t, sliding)
	require.Nil(t, wEnd) // wEnd should be nil when sliding is present
	require.NotNil(t, ts)
	require.Equal(t, int32(types.T_datetime), ts.Typ.Id)
}

func TestQueryBuilder_bindTimeWindow_WithFill(t *testing.T) {
	builder, bindCtx := genBuilderAndCtxWithColumnType(types.T_datetime, "ts")

	// Set up context with times for fill
	bindCtx.times = []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: 1, ColPos: 0},
			},
		},
	}

	fillTests := []struct {
		name     string
		fillMode tree.FillMode
		fillVal  tree.Expr
		expected plan.Node_FillType
	}{
		{
			name:     "FillPrev",
			fillMode: tree.FillPrev,
			fillVal:  nil,
			expected: plan.Node_PREV,
		},
		{
			name:     "FillNext",
			fillMode: tree.FillNext,
			fillVal:  nil,
			expected: plan.Node_NEXT,
		},
		{
			name:     "FillValue",
			fillMode: tree.FillValue,
			fillVal:  tree.NewNumVal(int64(0), "0", false, tree.P_int64),
			expected: plan.Node_VALUE,
		},
		{
			name:     "FillLinear",
			fillMode: tree.FillLinear,
			fillVal:  nil,
			expected: plan.Node_LINEAR,
		},
		{
			name:     "FillNone",
			fillMode: tree.FillNone,
			fillVal:  nil,
			expected: plan.Node_NONE,
		},
	}

	for _, tt := range fillTests {
		t.Run(tt.name, func(t *testing.T) {
			astTimeWindow := &tree.TimeWindow{
				Interval: &tree.Interval{
					Col:  tree.NewUnresolvedName(tree.NewCStr("ts", 0)),
					Val:  tree.NewNumVal(int64(2), "2", false, tree.P_int64),
					Unit: "second",
				},
				Sliding: nil,
				Fill: &tree.Fill{
					Mode: tt.fillMode,
					Val:  tt.fillVal,
				},
			}

			helpFunc, err := makeHelpFuncForTimeWindow(astTimeWindow)
			require.NoError(t, err)

			timeWindowGroup := &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_datetime)},
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{RelPos: 1, ColPos: 0},
				},
			}

			havingBinder := NewHavingBinder(builder, bindCtx)
			projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)

			fillType, fillVals, fillCols, _, _, _, _, _, err := builder.bindTimeWindow(
				bindCtx,
				projectionBinder,
				astTimeWindow,
				timeWindowGroup,
				helpFunc,
			)

			require.NoError(t, err)
			require.Equal(t, tt.expected, fillType)

			if tt.fillMode == tree.FillNone || tt.fillMode == tree.FillNull {
				require.Nil(t, fillVals)
				require.Nil(t, fillCols)
			} else if tt.fillVal != nil {
				require.NotNil(t, fillVals)
				require.NotNil(t, fillCols)
			}
		})
	}
}

func TestTimeWindowFillAggregateTypes(t *testing.T) {
	mock := NewMockOptimizer(false)
	mock.ctxt.objects["tw"] = &plan.ObjectRef{DbName: "test", ObjName: "tw", Obj: 42}
	mock.ctxt.tables["tw"] = &plan.TableDef{Name: "tw", Cols: []*plan.ColDef{
		{Name: "k", Typ: plan.Type{Id: int32(types.T_int32)}},
		{Name: "ts", Typ: plan.Type{Id: int32(types.T_datetime)}},
		{Name: "n", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "label", Typ: plan.Type{Id: int32(types.T_varchar), Width: 16}},
	}}
	const prefix = "select k, _wstart, max(n) from tw group by k interval(ts, 1, minute) gapfill(partition) fill(linear) order by "
	for _, key := range []string{"max(label)", "max(ts)", "max(n), max(label)"} {
		_, err := runOneStmt(mock, t, prefix+key)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s: %v", key, err)
	}
	for _, key := range []string{"min(n)", "max(n), min(n)"} {
		q, err := runOneStmt(mock, t, prefix+key)
		require.NoError(t, err)
		var fill *plan.Node
		for _, node := range q.GetQuery().Nodes {
			if node.NodeType == plan.Node_FILL {
				fill = node
			}
		}
		require.NotNil(t, fill)
		require.Len(t, fill.AggList, 2)
		require.Len(t, fill.FillVal, 2)
	}
	for _, mode := range []string{"prev", "next", "value, 'missing'"} {
		_, err := runOneStmt(mock, t, "select _wstart,max(label) from tw interval(ts,1,minute) gapfill(partition) fill("+mode+")")
		require.NoError(t, err)
	}
}

func TestQueryBuilder_bindOrderBy(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a, b from select_test.bind_select order by a desc, b asc", 1)
	orderList := stmts[0].(*tree.Select).OrderBy

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	boundOrderBys, err := builder.bindOrderBy(bindCtx, orderList, projectionBinder, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(boundOrderBys))
	require.Equal(t, int32(types.T_int64), boundOrderBys[0].Expr.Typ.Id)
	_, ok := boundOrderBys[0].Expr.Expr.(*plan.Expr_Col)
	require.True(t, ok)
	require.Equal(t, plan.OrderBySpec_DESC, boundOrderBys[0].Flag)

	require.Equal(t, int32(types.T_int64), boundOrderBys[1].Expr.Typ.Id)
	_, ok = boundOrderBys[1].Expr.Expr.(*plan.Expr_Col)
	require.True(t, ok)
	require.Equal(t, plan.OrderBySpec_ASC, boundOrderBys[1].Flag)
}

func TestQueryBuilder_bindOrderByNull(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select order by null", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err = builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)

	boundOrderBys, err := builder.bindOrderBy(bindCtx, selectStmt.OrderBy, projectionBinder, selectClause.Exprs)
	require.NoError(t, err)
	require.Empty(t, boundOrderBys)
	require.Equal(t, 1, len(bindCtx.projects))
}

func TestQueryBuilder_bindOrderByNullKeepsFollowingKeys(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select order by null, a desc", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err = builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)

	boundOrderBys, err := builder.bindOrderBy(bindCtx, selectStmt.OrderBy, projectionBinder, selectClause.Exprs)
	require.NoError(t, err)
	require.Equal(t, 1, len(boundOrderBys))
	require.Equal(t, plan.OrderBySpec_DESC, boundOrderBys[0].Flag)

	colExpr, ok := boundOrderBys[0].Expr.Expr.(*plan.Expr_Col)
	require.True(t, ok)
	require.Equal(t, int32(0), colExpr.Col.ColPos)
}

func TestQueryBuilder_bindOrderByNullDistinct(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	bindCtx.isDistinct = true

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select distinct a from select_test.bind_select order by null", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err = builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)

	boundOrderBys, err := builder.bindOrderBy(bindCtx, selectStmt.OrderBy, projectionBinder, selectClause.Exprs)
	require.NoError(t, err)
	require.Empty(t, boundOrderBys)
	require.Equal(t, 1, len(bindCtx.projects))
}

func TestQueryBuilder_bindOrderByNullDistinctKeepsFollowingKeys(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	bindCtx.isDistinct = true

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select distinct a from select_test.bind_select order by null, a desc", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err = builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)

	boundOrderBys, err := builder.bindOrderBy(bindCtx, selectStmt.OrderBy, projectionBinder, selectClause.Exprs)
	require.NoError(t, err)
	require.Equal(t, 1, len(boundOrderBys))
	require.Equal(t, plan.OrderBySpec_DESC, boundOrderBys[0].Flag)
	require.Equal(t, 1, len(bindCtx.projects))

	colExpr, ok := boundOrderBys[0].Expr.Expr.(*plan.Expr_Col)
	require.True(t, ok)
	require.Equal(t, bindCtx.projectTag, colExpr.Col.RelPos)
	require.Equal(t, int32(0), colExpr.Col.ColPos)
}

func TestQueryBuilder_bindOrderByNullDistinctRejectsFollowingMissingSelectExpr(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	bindCtx.isDistinct = true

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select distinct a from select_test.bind_select order by null, b", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err = builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)

	_, err = builder.bindOrderBy(bindCtx, selectStmt.OrderBy, projectionBinder, selectClause.Exprs)
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
}

func bindDistinctOrderByForTest(sql string) (*QueryBuilder, *BindContext, []*plan.OrderBySpec, int, error) {
	builder, bindCtx := genBuilderAndCtx()
	return bindDistinctOrderByWithTestContext(sql, builder, bindCtx)
}

func bindDistinctOrderByWithTestContext(
	sql string,
	builder *QueryBuilder,
	bindCtx *BindContext,
) (*QueryBuilder, *BindContext, []*plan.OrderBySpec, int, error) {
	bindCtx.isDistinct = true
	bindCtx.projectTag = builder.genNewBindTag()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, sql, 1)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)

	for i := range selectClause.Exprs {
		selectExpr := &selectClause.Exprs[i]
		_, columnLike := unwrapParenExpr(selectExpr.Expr).(*tree.UnresolvedName)
		selectExpr.Expr, err = bindCtx.qualifyColumnNames(selectExpr.Expr, NoAlias)
		if err != nil {
			return nil, nil, nil, 0, err
		}
		field := SelectField{ast: selectExpr.Expr, pos: int32(i)}
		if columnLike {
			key := windowExprAstKey(selectExpr.Expr)
			if _, exists := bindCtx.projectColByAst[key]; !exists {
				bindCtx.projectColByAst[key] = int32(i)
			}
		}
		if selectExpr.As != nil && !selectExpr.As.Empty() {
			field.aliasName = selectExpr.As.Compare()
			bindCtx.aliasMap[field.aliasName] = &aliasItem{idx: int32(i), astExpr: selectExpr.Expr}
			bindCtx.aliasFrequency[field.aliasName]++
		}
		bindCtx.projectByAst = append(bindCtx.projectByAst, field)
	}

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	resultLen, _, err := builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	if err != nil {
		return nil, nil, nil, 0, err
	}

	boundOrderBys, err := builder.bindOrderBy(bindCtx, selectStmt.OrderBy, projectionBinder, selectClause.Exprs)
	return builder, bindCtx, boundOrderBys, resultLen, err
}

func TestQueryBuilder_bindOrderByDistinctDerivedSelectedColumns(t *testing.T) {
	_, bindCtx, boundOrderBys, _, err := bindDistinctOrderByForTest(
		"select distinct a, b from select_test.bind_select order by abs(a) + b desc, a",
	)
	require.NoError(t, err)

	require.Len(t, boundOrderBys, 2)
	derived := boundOrderBys[0].Expr.GetF()
	require.NotNil(t, derived)
	require.Equal(t, "+", derived.Func.ObjName)
	require.True(t, containsOnlyTags(boundOrderBys[0].Expr, map[int32]bool{bindCtx.projectTag: true}))
	require.Equal(t, plan.OrderBySpec_DESC, boundOrderBys[0].Flag)
	require.Equal(t, bindCtx.projectTag, boundOrderBys[1].Expr.GetCol().RelPos)
	require.Len(t, bindCtx.projects, 2, "derived ordering key must not enter the DISTINCT projection")
}

func TestQueryBuilder_bindOrderByDistinctDerivedAlias(t *testing.T) {
	_, bindCtx, boundOrderBys, _, err := bindDistinctOrderByForTest(
		"select distinct a + 1 as x from select_test.bind_select order by x * 2",
	)
	require.NoError(t, err)

	require.Len(t, boundOrderBys, 1)
	require.NotNil(t, boundOrderBys[0].Expr.GetF())
	require.True(t, containsOnlyTags(boundOrderBys[0].Expr, map[int32]bool{bindCtx.projectTag: true}))
	require.Len(t, bindCtx.projects, 1)
}

func TestQueryBuilder_bindOrderByDistinctDerivedNameResolution(t *testing.T) {
	t.Run("selected FROM column wins over colliding alias", func(t *testing.T) {
		_, bindCtx, boundOrderBys, _, err := bindDistinctOrderByForTest(
			"select distinct a as b, b from select_test.bind_select order by abs(b)",
		)
		require.NoError(t, err)
		require.Len(t, boundOrderBys, 1)

		absExpr := boundOrderBys[0].Expr.GetF()
		require.NotNil(t, absExpr)
		require.Len(t, absExpr.Args, 1)
		col := absExpr.Args[0].GetCol()
		require.NotNil(t, col)
		require.Equal(t, bindCtx.projectTag, col.RelPos)
		require.Equal(t, int32(1), col.ColPos)
	})

	t.Run("unselected FROM column does not fall back to colliding alias", func(t *testing.T) {
		_, _, _, _, err := bindDistinctOrderByForTest(
			"select distinct a as b from select_test.bind_select order by abs(b)",
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
	})

	t.Run("parenthesized root preserves output ambiguity", func(t *testing.T) {
		_, _, _, _, err := bindDistinctOrderByForTest(
			"select distinct a as b, b from select_test.bind_select order by (b)",
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Column 'b' in order clause is ambiguous")
	})

	t.Run("nested name falls back to noncolliding alias", func(t *testing.T) {
		_, bindCtx, boundOrderBys, _, err := bindDistinctOrderByForTest(
			"select distinct a as x from select_test.bind_select order by abs(x)",
		)
		require.NoError(t, err)
		require.Len(t, boundOrderBys, 1)

		absExpr := boundOrderBys[0].Expr.GetF()
		require.NotNil(t, absExpr)
		require.Len(t, absExpr.Args, 1)
		col := absExpr.Args[0].GetCol()
		require.NotNil(t, col)
		require.Equal(t, bindCtx.projectTag, col.RelPos)
		require.Equal(t, int32(0), col.ColPos)
	})

	t.Run("qualified selected FROM column remains available", func(t *testing.T) {
		_, bindCtx, boundOrderBys, _, err := bindDistinctOrderByForTest(
			"select distinct a as b, b from select_test.bind_select order by abs(bind_select.b)",
		)
		require.NoError(t, err)
		require.Len(t, boundOrderBys, 1)

		col := boundOrderBys[0].Expr.GetF().Args[0].GetCol()
		require.NotNil(t, col)
		require.Equal(t, bindCtx.projectTag, col.RelPos)
		require.Equal(t, int32(1), col.ColPos)
	})

	t.Run("qualified unselected FROM column is rejected", func(t *testing.T) {
		_, _, _, _, err := bindDistinctOrderByForTest(
			"select distinct a as x from select_test.bind_select order by abs(bind_select.b)",
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
	})
}

func TestQueryBuilder_bindOrderByDistinctDerivedAggregateAliasDoesNotRebind(t *testing.T) {
	_, bindCtx, boundOrderBys, _, err := bindDistinctOrderByForTest(
		"select distinct count(distinct a) as x from select_test.bind_select order by x + 1",
	)
	require.NoError(t, err)

	require.Len(t, boundOrderBys, 1)
	require.Len(t, bindCtx.aggregates, 1, "derived aliases must not bind their projected aggregate again")
	require.True(t, containsOnlyTags(boundOrderBys[0].Expr, map[int32]bool{bindCtx.projectTag: true}))
}

func TestQueryBuilder_bindOrderByDistinctDerivedSubqueryAliasDoesNotRebind(t *testing.T) {
	builder, bindCtx, boundOrderBys, _, err := bindDistinctOrderByForTest(
		"select distinct (select 1) as x from select_test.bind_select order by x + 1",
	)
	require.NoError(t, err)

	require.Len(t, boundOrderBys, 1)
	require.Len(t, builder.qry.Nodes, 2, "derived aliases must not build their projected subquery again")
	require.True(t, containsOnlyTags(boundOrderBys[0].Expr, map[int32]bool{bindCtx.projectTag: true}))
}

func TestQueryBuilder_bindOrderByDistinctDerivedFullTextReturnsSyntaxError(t *testing.T) {
	builder, bindCtx := genBuilderAndCtxWithColumnType(types.T_varchar, "body")
	_, _, _, _, err := bindDistinctOrderByWithTestContext(
		"select distinct body from select_test.bind_select order by match(body) against('database')",
		builder,
		bindCtx,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
	require.NotContains(t, err.Error(), "escaped projection scope")

	builder, bindCtx = genBuilderAndCtxWithColumnType(types.T_varchar, "body")
	_, _, _, _, err = bindDistinctOrderByWithTestContext(
		"select distinct match(body) against('database') as score from select_test.bind_select order by match(body) against('database')",
		builder,
		bindCtx,
	)
	require.NoError(t, err, "an exact projected full-text expression must remain orderable")

	builder, bindCtx = genBuilderAndCtxWithColumnType(types.T_varchar, "body")
	_, bindCtx, boundOrderBys, _, err := bindDistinctOrderByWithTestContext(
		"select distinct match(body) against('database') as score from select_test.bind_select order by not score",
		builder,
		bindCtx,
	)
	require.NoError(t, err, "a derived expression over a projected full-text alias must remain orderable")
	require.Len(t, boundOrderBys, 1)
	require.True(t, containsOnlyTags(boundOrderBys[0].Expr, map[int32]bool{bindCtx.projectTag: true}))
}

func TestQueryBuilder_bindOrderByDistinctDerivedRejectsUnselectedInputs(t *testing.T) {
	tests := []string{
		"select distinct a from select_test.bind_select order by a + b",
		"select distinct a + 1 as x from select_test.bind_select order by a + 2",
		"select distinct a from select_test.bind_select order by count(*) + 1",
	}
	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			_, _, _, _, err := bindDistinctOrderByForTest(sql)
			require.Error(t, err)
			require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
		})
	}
}

func TestQueryBuilder_appendOrderProjectionNode(t *testing.T) {
	builder, bindCtx, boundOrderBys, resultLen, err := bindDistinctOrderByForTest(
		"select distinct a, b from select_test.bind_select order by abs(a), abs(a), b",
	)
	require.NoError(t, err)
	require.Len(t, boundOrderBys, 3)

	inputID := builder.appendNode(&plan.Node{NodeType: plan.Node_VALUE_SCAN}, bindCtx)
	projectID, err := builder.appendProjectionNode(bindCtx, inputID, false, true, nil)
	require.NoError(t, err)
	distinctID := builder.appendDistinctNode(bindCtx, projectID)
	orderProjectID, orderTag, err := builder.appendOrderProjectionNode(bindCtx, distinctID, boundOrderBys)
	require.NoError(t, err)
	require.NotEqual(t, bindCtx.projectTag, orderTag)

	orderProject := builder.qry.Nodes[orderProjectID]
	require.Equal(t, plan.Node_PROJECT, orderProject.NodeType)
	require.Equal(t, distinctID, orderProject.Children[0])
	require.Len(t, orderProject.ProjectList, resultLen+1, "duplicate derived keys should share one hidden column")
	require.True(t, containsOnlyTags(orderProject.ProjectList[resultLen], map[int32]bool{bindCtx.projectTag: true}))
	for _, orderBy := range boundOrderBys {
		col := orderBy.Expr.GetCol()
		require.NotNil(t, col)
		require.Equal(t, orderTag, col.RelPos)
	}
	require.Equal(t, boundOrderBys[0].Expr.GetCol().ColPos, boundOrderBys[1].Expr.GetCol().ColPos)

	sortID := builder.appendSortNode(bindCtx, orderProjectID, boundOrderBys)
	resultID, err := builder.appendResultProjectionNode(bindCtx, sortID, resultLen, orderTag, false)
	require.NoError(t, err)
	resultProject := builder.qry.Nodes[resultID]
	require.Len(t, resultProject.ProjectList, resultLen)
	for _, expr := range resultProject.ProjectList {
		require.Equal(t, orderTag, expr.GetCol().RelPos)
	}
}

func TestQueryBuilder_bindOrderByOrdinalPosition(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select a + 1 as x, b from select_test.bind_select order by 1", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err = builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)

	boundOrderBys, err := builder.bindOrderBy(bindCtx, selectStmt.OrderBy, projectionBinder, selectClause.Exprs)
	require.NoError(t, err)
	require.Equal(t, 1, len(boundOrderBys))

	colExpr, ok := boundOrderBys[0].Expr.Expr.(*plan.Expr_Col)
	require.True(t, ok)
	require.Equal(t, bindCtx.projectTag, colExpr.Col.RelPos)
	require.Equal(t, int32(0), colExpr.Col.ColPos)

	funcExpr, ok := bindCtx.projects[0].Expr.(*plan.Expr_F)
	require.True(t, ok)
	require.Equal(t, "+", funcExpr.F.Func.ObjName)
	require.Equal(t, "a", funcExpr.F.Args[0].Expr.(*plan.Expr_Col).Col.Name)
	require.Equal(t, int64(1), funcExpr.F.Args[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val)
}

func TestSelectIntegerCastWarningPlan(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		count uint32
	}{
		{"select cast('5x' as unsigned), convert('-7z', signed)", 2},
		{"select cast('  5  ' as unsigned), cast(42 as signed), cast(null as signed)", 0},
		{"select cast(n_name as signed) from nation", 1},
		{"select cast('5.5' as decimal(8,2))", 0},
		{"insert into nation select cast('5x' as signed), 'n', 1, 'c'", 0},
		{"update nation set n_regionkey=cast('5x' as signed)", 0},
		{"values row(cast('5x' as signed))", 1},
	} {
		logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.count, logicPlan.GetQuery().GetWarningExpressionCount(), tc.sql)
	}

	// Legacy INSERT initially binds its input as Query_SELECT. An explicit
	// cast must not switch on adjustment of unrelated strict assignments.
	ctx := NewMockOptimizer(true).CurrentContext()
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL,
		"insert into nation select cast('5x' as signed), 'n', 1, 'c'", 1)
	require.NoError(t, err)
	defer stmt.Free()
	write, err := buildInsert(stmt.(*tree.Insert), ctx, false)
	require.NoError(t, err)
	require.Zero(t, write.GetQuery().GetWarningExpressionCount())
}

func TestQueryBuilder_buildSetOperationOrderByNull(t *testing.T) {
	cases := []struct {
		name      string
		sql       string
		sortCount int
	}{
		{
			name:      "union null only",
			sql:       "select 1 as a union select 2 order by null",
			sortCount: 0,
		},
		{
			name:      "union null then alias",
			sql:       "select 1 as a union select 2 order by null, a desc",
			sortCount: 1,
		},
		{
			name:      "intersect null only",
			sql:       "select 1 as a intersect select 1 order by null",
			sortCount: 0,
		},
		{
			name:      "except null only",
			sql:       "select 1 as a except select 2 order by null",
			sortCount: 0,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tt.sql)
			require.NoError(t, err)

			sortNodes := collectReachableSortNodes(logicPlan.GetQuery())
			require.Equal(t, tt.sortCount, len(sortNodes))
			if tt.sortCount == 0 {
				return
			}

			require.Equal(t, 1, len(sortNodes[0].OrderBy))
			require.Equal(t, plan.OrderBySpec_DESC, sortNodes[0].OrderBy[0].Flag)
			require.NotNil(t, sortNodes[0].OrderBy[0].Expr.GetCol())
		})
	}
}

func TestGroupConcatWarningIdentity(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		calls int
	}{
		{"select group_concat(n_name), hex(group_concat(n_name)) from nation", 2},
		{"select distinct hex(group_concat(n_name)) from nation order by HEX(GROUP_CONCAT(n_name))", 1},
		{"select distinct lower(hex(group_concat(n_name))) from nation group by n_regionkey order by lower(hex(group_concat(n_name)))", 1},
		{"select group_concat(n_name) from nation order by hex(group_concat(n_name))", 1},
		{"select hex(group_concat(n_name)) from nation order by lower(hex(group_concat(nation.n_name)))", 1},
		{"select group_concat(n_name) from nation group by n_regionkey order by hex(group_concat(n_name))", 2},
		{"select group_concat(n_name) as g from nation group by n_regionkey order by hex(g)", 1},
		{"select hex(group_concat(n_name)) as g from nation order by 1", 1},
		{"select group_concat(n_name) from nation order by hex(group_concat('n_name'))", 2},
		{"select group_concat('A') from nation order by hex(group_concat('a'))", 2},
		{"select group_concat(n_name) from nation order by hex(group_concat(`nation`.`n_name`))", 1},
		{"select group_concat(n_name),group_concat(n_name) from nation order by lower(hex(group_concat(n_name)))", 2},
		{"select group_concat(n_name) as g from nation having length(g)>0 order by g", 1},
		{"select group_concat(n_name order by n_name) as g from nation order by 1", 1},
		{"select group_concat(n_name order by n_nationkey) as g from nation order by group_concat(n_name order by n_nationkey)", 1},
		{"select group_concat(n_name order by n_nationkey) from nation order by (group_concat(n_name order by n_nationkey))", 1},
		{"select group_concat(n_name order by n_nationkey) from nation order by group_concat(n_name order by n_nationkey desc)", 2},
		{"select group_concat((n_regionkey <=> 0) or (n_regionkey = 1)) from nation order by hex(group_concat(n_regionkey <=> (0 or (n_regionkey = 1))))", 2},
		{"select group_concat(case when (n_regionkey <=> 0) or (n_regionkey = 1) then 1 else 0 end) from nation order by hex(group_concat(case when n_regionkey <=> (0 or (n_regionkey = 1)) then 1 else 0 end))", 2},
		{"select hex(group_concat(n_name)) from nation group by n_regionkey order by HEX(GROUP_CONCAT(n_name))", 1},
		{"select GROUP_CONCAT(n_name) from nation order by group_concat(n_name)", 1},
		{"select group_concat(n_name) from nation order by group_concat('n_name')", 2},
		{"select group_concat(n_name) from nation order by group_concat(distinct n_name)", 2},
		{"select group_concat(n_name separator '|') from nation order by group_concat(n_name separator ';')", 2},
		{"select group_concat(n_name), group_concat(n_name) from nation order by group_concat(n_name)", 2},
		{"select count(*), count(*) from nation", 0},
	} {
		logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
		require.NoError(t, err, tc.sql)
		query := logicPlan.GetQuery()
		require.EqualValues(t, tc.calls, query.WarningExpressionCount, tc.sql)
		var calls int
		for _, node := range query.Nodes {
			for _, agg := range node.AggList {
				if agg.GetF().GetFunc().GetObjName() == NameGroupConcat {
					calls++
				}
			}
		}
		require.Equal(t, tc.calls, calls, tc.sql)
	}

	// A warning batch in strict DML can enable conversion of invalid values
	// during assignment. The write policy must remain in charge of that.
	write, err := runOneStmt(NewMockOptimizer(true), t,
		"insert into nation select 1, group_concat(r_name), 2, 'c' from region")
	require.NoError(t, err)
	require.Zero(t, write.GetQuery().GetWarningExpressionCount())
}

func TestGroupConcatOrderByIsBoundPerAggregate(t *testing.T) {
	logicPlan, err := runOneStmt(
		NewMockOptimizer(true),
		t,
		"select group_concat(n_name order by n_nationkey desc separator '|'), "+
			"group_concat(n_name order by n_regionkey asc) from nation",
	)
	require.NoError(t, err)

	var aggNode *plan.Node
	for _, node := range logicPlan.GetQuery().Nodes {
		if node.NodeType == plan.Node_AGG {
			aggNode = node
			break
		}
	}
	require.NotNil(t, aggNode)
	require.Len(t, aggNode.AggList, 2)
	require.Empty(t, collectReachableSortNodes(logicPlan.GetQuery()))

	expectedFlags := []byte{
		byte(plan.OrderBySpec_DESC),
		byte(plan.OrderBySpec_ASC),
	}
	for i, agg := range aggNode.AggList {
		fn := agg.GetF()
		args := fn.Args
		require.Len(t, args, 2)
		require.NotNil(t, args[0].GetCol())
		require.NotNil(t, args[1].GetCol())

		require.Equal(
			t,
			plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER,
			fn.AggConfigType,
		)
		config := fn.AggConfig
		require.Equal(t, groupConcatOrderConfigVersion, config[0])
		pos := 1
		require.Equal(t, uint32(1), binary.BigEndian.Uint32(config[pos:pos+4]))
		pos += 4
		require.Equal(t, uint32(1), binary.BigEndian.Uint32(config[pos:pos+4]))
		pos += 4
		require.Equal(t, expectedFlags[i], config[pos])
	}
}

func collectReachableSortNodes(query *plan.Query) []*plan.Node {
	if query == nil || len(query.Steps) == 0 {
		return nil
	}

	var sortNodes []*plan.Node
	visited := make(map[int32]struct{})
	var visit func(int32)
	visit = func(nodeID int32) {
		if nodeID < 0 || int(nodeID) >= len(query.Nodes) {
			return
		}
		if _, ok := visited[nodeID]; ok {
			return
		}
		visited[nodeID] = struct{}{}

		node := query.Nodes[nodeID]
		if node == nil {
			return
		}
		if node.NodeType == plan.Node_SORT {
			sortNodes = append(sortNodes, node)
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}

	for _, rootID := range query.Steps {
		visit(rootID)
	}

	return sortNodes
}

type icebergTestCompilerContext struct {
	*MockCompilerContext
	proc *process.Process
}

func (c *icebergTestCompilerContext) GetProcess() *process.Process {
	return c.proc
}

func newIcebergTestCompilerContext(t *testing.T, loc *time.Location) *icebergTestCompilerContext {
	t.Helper()
	if loc == nil {
		loc = time.UTC
	}
	base := NewMockCompilerContext(true)
	base.objects["gold_orders"] = &plan.ObjectRef{
		DbName:  "tpch",
		ObjName: "gold_orders",
		Obj:     4242,
	}
	base.tables["gold_orders"] = &plan.TableDef{
		Name:      "gold_orders",
		TableType: catalog.SystemExternalRel,
		Createsql: sqliceberg.BuildCreateSQLEnvelope(model.TableMapping{
			Namespace:  "sales",
			TableName:  "orders",
			DefaultRef: model.DefaultRefMain,
			ReadMode:   model.ReadModeAppendOnly,
			WriteMode:  model.WriteModeReadOnly,
		}, "ksa_gold"),
		Cols: []*plan.ColDef{
			{
				Name:    "id",
				Typ:     plan.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders"},
				Default: &plan.Default{NullAbility: true},
			},
		},
		Pkey: &plan.PrimaryKeyDef{},
	}
	base.objects["dim_orders"] = &plan.ObjectRef{
		DbName:  "tpch",
		ObjName: "dim_orders",
		Obj:     4343,
	}
	base.tables["dim_orders"] = &plan.TableDef{
		Name:      "dim_orders",
		TableType: catalog.SystemOrdinaryRel,
		Cols: []*plan.ColDef{
			{
				Name:    "id",
				Typ:     plan.Type{Id: int32(types.T_int64), Width: 64, Table: "dim_orders"},
				Default: &plan.Default{NullAbility: true},
			},
		},
		Pkey: &plan.PrimaryKeyDef{},
	}
	proc := testutil.NewProc(t)
	proc.Base.SessionInfo.TimeZone = loc
	return &icebergTestCompilerContext{
		MockCompilerContext: base,
		proc:                proc,
	}
}

func buildIcebergTestPlan(t *testing.T, ctx CompilerContext, sql string) (*Plan, error) {
	t.Helper()
	stmts, err := parsers.Parse(ctx.GetContext(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	return BuildPlan(ctx, stmts[0], false)
}

func mustMarshalLegacyExternParam(t *testing.T, param *tree.ExternParam) string {
	t.Helper()
	data, err := json.Marshal(param)
	require.NoError(t, err)
	return string(data)
}

func requireIcebergScan(t *testing.T, p *Plan) *plan.IcebergScan {
	t.Helper()
	require.NotNil(t, p)
	require.NotNil(t, p.GetQuery())
	for _, node := range p.GetQuery().Nodes {
		if node.GetExternScan().GetIcebergScan() != nil {
			return node.GetExternScan().GetIcebergScan()
		}
	}
	t.Fatalf("expected an Iceberg external scan")
	return nil
}

func TestQueryBuilderLegacyExternalTableNotDispatchedAsIceberg(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	ctx.objects["legacy_orders"] = &plan.ObjectRef{
		DbName:  "tpch",
		ObjName: "legacy_orders",
		Obj:     4343,
	}
	ctx.tables["legacy_orders"] = &plan.TableDef{
		Name:      "legacy_orders",
		TableType: catalog.SystemExternalRel,
		Createsql: mustMarshalLegacyExternParam(t, &tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				ScanType: tree.INFILE,
				Filepath: "/data/legacy/orders/*.parquet",
				Format:   tree.PARQUET,
				Option:   []string{"format", "parquet"},
			},
		}),
		Cols: []*plan.ColDef{
			{
				Name:    "id",
				Typ:     plan.Type{Id: int32(types.T_int64), Width: 64, Table: "legacy_orders"},
				Default: &plan.Default{NullAbility: true},
			},
		},
	}

	p, err := buildIcebergTestPlan(t, ctx, "select id from legacy_orders")
	require.NoError(t, err)

	foundExternal := false
	for _, node := range p.GetQuery().GetNodes() {
		if node.GetNodeType() != plan.Node_EXTERNAL_SCAN {
			continue
		}
		foundExternal = true
		require.NotNil(t, node.GetExternScan())
		require.Equal(t, int32(plan.ExternType_EXTERNAL_TB), node.GetExternScan().GetType())
		require.Nil(t, node.GetExternScan().GetIcebergScan())
	}
	require.True(t, foundExternal, "expected a legacy external scan")
}

func TestQueryBuilderExternalFilepathIdentitySurvivesColumnPruning(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	ctx.objects["pruned_external"] = &plan.ObjectRef{
		DbName:  "tpch",
		ObjName: "pruned_external",
		Obj:     4344,
	}
	ctx.tables["pruned_external"] = &plan.TableDef{
		Name:      "pruned_external",
		TableType: catalog.SystemExternalRel,
		Createsql: mustMarshalLegacyExternParam(t, &tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				ScanType: tree.INFILE,
				Filepath: "/data/mixed/*",
				Format:   tree.CSV,
				Option:   []string{"format", "csv"},
			},
		}),
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "a", Typ: plan.Type{Id: int32(types.T_varchar), Table: "pruned_external"}},
			{ColId: 2, Name: "b", Typ: plan.Type{Id: int32(types.T_varchar), Table: "pruned_external"}},
		},
	}

	p, err := buildIcebergTestPlan(t, ctx,
		"select a from pruned_external where __mo_filepath like '%/csv/%'")
	require.NoError(t, err)

	var scan *plan.Node
	for _, node := range p.GetQuery().GetNodes() {
		if node.GetNodeType() == plan.Node_EXTERNAL_SCAN {
			scan = node
			break
		}
	}
	require.NotNil(t, scan)
	require.Len(t, scan.TableDef.Cols, 2)
	require.Equal(t, "a", scan.TableDef.Cols[0].Name)
	require.Equal(t, catalog.ExternalFilePath, scan.TableDef.Cols[1].Name)
	require.Equal(t, catalog.ExternalFilePathColId, scan.TableDef.Cols[1].ColId)
	require.Equal(t, int32(1), scan.ExternScan.TbColToDataCol["b"],
		"file-field positions stay in their original coordinate space")
	require.Len(t, scan.FilterList, 1)
	require.True(t, isFileLevelFilter(scan, scan.FilterList[0]),
		"the remapped filepath predicate must remain eligible for file pruning")
}

func TestQueryBuilderIcebergPersistentMappingCurrentSnapshot(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, time.UTC)

	p, err := buildIcebergTestPlan(t, ctx, "select id from gold_orders")
	require.NoError(t, err)

	scan := requireIcebergScan(t, p)
	require.Equal(t, uint64(4242), scan.MappingId)
	require.Equal(t, "sales", scan.Namespace)
	require.Equal(t, "orders", scan.Table)
	require.Equal(t, "main", scan.Ref)
	require.Zero(t, scan.SnapshotId)
	require.Zero(t, scan.TimestampAsOf)
	require.Equal(t, "append_only", scan.ReadMode)
}

func TestQueryBuilderIcebergComposesWithProjectionFilterJoinAggregate(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, time.UTC)

	p, err := buildIcebergTestPlan(t, ctx,
		"select g.id, count(d.id) from gold_orders g join dim_orders d on g.id = d.id where g.id > 10 group by g.id")
	require.NoError(t, err)

	query := p.GetQuery()
	require.NotNil(t, query)
	var hasIcebergScan, hasJoin, hasFilter, hasAgg, hasProject bool
	for _, node := range query.GetNodes() {
		switch node.GetNodeType() {
		case plan.Node_EXTERNAL_SCAN:
			if node.GetExternScan().GetIcebergScan() != nil {
				hasIcebergScan = true
			}
		case plan.Node_JOIN:
			hasJoin = true
		case plan.Node_FILTER:
			hasFilter = true
		case plan.Node_AGG:
			hasAgg = true
		case plan.Node_PROJECT:
			hasProject = true
		}
	}
	require.True(t, hasIcebergScan, "expected Iceberg persistent mapping scan")
	require.True(t, hasJoin, "expected join with ordinary table")
	require.True(t, hasFilter, "expected SQL filter to remain in MO plan")
	require.True(t, hasAgg, "expected aggregate over Iceberg scan")
	require.True(t, hasProject, "expected projection over Iceberg scan")
}

func TestQueryBuilderIcebergTimeTravelSnapshot(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, time.UTC)

	p, err := buildIcebergTestPlan(t, ctx, "select id from gold_orders for iceberg snapshot 78124581230123")
	require.NoError(t, err)

	scan := requireIcebergScan(t, p)
	require.Equal(t, int64(78124581230123), scan.SnapshotId)
	require.Zero(t, scan.TimestampAsOf)
	require.Equal(t, "main", scan.Ref)
}

func TestRoleRuleTargetUsesMandatoryIdentity(t *testing.T) {
	option := &tree.RewriteOption{
		Rewrites:  map[string][]*tree.Rewrite{"db.Docs": {{TableName: "Docs"}}},
		RoleRules: map[string][]*tree.Rewrite{"db.docs": {{TableName: "docs"}}},
	}
	option = mandatoryRewrites(option)
	_, exact, ambiguous := roleRuleTarget(option, "db", "Docs")
	require.False(t, exact)
	require.True(t, ambiguous)
	_, exact, ambiguous = roleRuleTarget(option, "db", "other")
	require.False(t, exact)
	require.False(t, ambiguous)
	_, exact, ambiguous = roleRuleTarget(option, "db", "docs")
	require.False(t, exact)
	require.True(t, ambiguous)
	option.ProvenFoldedRoleTargets = map[string]uint64{"db.docs": 123}
	key, exact, ambiguous := roleRuleTarget(option, "db", "docs")
	require.Equal(t, "db.docs", key)
	require.True(t, exact)
	require.False(t, ambiguous)
	option.RoleRules["db.Docs"] = []*tree.Rewrite{{TableName: "Docs"}}
	_, exact, ambiguous = roleRuleTarget(option, "db", "Docs")
	require.False(t, exact)
	require.True(t, ambiguous)
	delete(option.RoleRules, "db.docs")
	key, exact, ambiguous = roleRuleTarget(option, "db", "Docs")
	require.Equal(t, "db.Docs", key)
	require.True(t, exact)
	require.False(t, ambiguous)
	option.RoleRules["db.docs"] = []*tree.Rewrite{{TableName: "docs"}}
	option.RoleRuleLowerCaseTableNames = 1
	key, exact, ambiguous = roleRuleTarget(option, "DB", "Docs")
	require.Equal(t, "db.docs", key)
	require.True(t, exact)
	require.False(t, ambiguous)
}

func TestQueryBuilderIcebergHistoryRejectsRoleRewrite(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, time.UTC)
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, "select id from gold_orders for iceberg snapshot 1", 1)
	require.NoError(t, err)
	defer stmt.Free()
	replacement, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, "select id from gold_orders", 1)
	require.NoError(t, err)
	defer replacement.Free()
	rules := map[string][]*tree.Rewrite{"tpch.gold_orders": {{Stmt: replacement}}}
	stmt.(*tree.Select).RewriteOption = &tree.RewriteOption{Rewrites: rules, RoleRules: rules, RoleRuleLowerCaseTableNames: 1}
	_, err = BuildPlan(ctx, stmt, false)
	require.ErrorContains(t, err, "table history qualifiers are not supported with active role-rule rewrites")
}

func TestQueryBuilderIcebergTimeTravelTimestampUsesSessionTimezone(t *testing.T) {
	loc := time.FixedZone("KSA", 3*60*60)
	ctx := newIcebergTestCompilerContext(t, loc)

	p, err := buildIcebergTestPlan(t, ctx, "select id from gold_orders for iceberg timestamp as of timestamp '2026-06-01 00:00:00'")
	require.NoError(t, err)

	ts, err := types.ParseTimestamp(loc, "2026-06-01 00:00:00", 6)
	require.NoError(t, err)
	expectedMS := (int64(ts) - int64(types.UnixToTimestamp(0))) / 1000
	scan := requireIcebergScan(t, p)
	require.Zero(t, scan.SnapshotId)
	require.Equal(t, expectedMS, scan.TimestampAsOf)
}

func TestQueryBuilderIcebergNamedRef(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, time.UTC)

	p, err := buildIcebergTestPlan(t, ctx, "select id from gold_orders for iceberg ref audit_branch")
	require.NoError(t, err)

	scan := requireIcebergScan(t, p)
	require.Zero(t, scan.SnapshotId)
	require.Zero(t, scan.TimestampAsOf)
	require.Equal(t, "audit_branch", scan.Ref)
}

func TestQueryBuilderIcebergTimeTravelRejectsNativeSnapshotMix(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, time.UTC)

	_, err := buildIcebergTestPlan(t, ctx, "select id from gold_orders {timestamp = '2026-06-01 00:00:00'} for iceberg snapshot 1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot combine MO snapshot hint with FOR ICEBERG time travel")
}

func TestQueryBuilderIcebergTimeTravelRequiresIcebergTable(t *testing.T) {
	ctx := NewMockCompilerContext(true)

	_, err := buildIcebergTestPlan(t, ctx, "select n_name from nation for iceberg snapshot 1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "FOR ICEBERG requires an Iceberg external table")
}

func TestQueryBuilder_bindOrderByEnum(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	enumType := types.T_enum.ToType()
	plan2Type := makePlan2Type(&enumType)
	plan2Type.Enumvalues = "low,medium,high,critical"

	intType := types.T_int64.ToType()
	plan2IntType := makePlan2Type(&intType)

	bind := &Binding{
		tag:            1,
		nodeId:         0,
		db:             "select_test",
		table:          "bind_select",
		tableID:        0,
		cols:           []string{"id", "val"},
		colIsHidden:    []bool{false, false},
		types:          []*plan.Type{&plan2IntType, &plan2Type},
		refCnts:        []uint{0, 0},
		colIdByName:    map[string]int32{"id": 0, "val": 1},
		isClusterTable: false,
	}
	bindCtx.bindings = append(bindCtx.bindings, bind)
	bindCtx.bindingByTable[bind.table] = bind
	for _, col := range bind.cols {
		bindCtx.bindingByCol[col] = bind
	}
	bindCtx.bindingByTag[bind.tag] = bind

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select id, val from select_test.bind_select order by val", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	orderList := stmts[0].(*tree.Select).OrderBy

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err := builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)

	boundOrderBys, err := builder.bindOrderBy(bindCtx, orderList, projectionBinder, selectClause.Exprs)
	require.NoError(t, err)
	require.Equal(t, 1, len(boundOrderBys))
	// The ORDER BY expression should use the original ENUM type (uint16), not varchar
	require.Equal(t, int32(types.T_enum), boundOrderBys[0].Expr.Typ.Id)
}

func TestQueryBuilder_bindOrderByEnumDistinct(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)
	bindCtx.isDistinct = true

	enumType := types.T_enum.ToType()
	plan2Type := makePlan2Type(&enumType)
	plan2Type.Enumvalues = "low,medium,high,critical"

	intType := types.T_int64.ToType()
	plan2IntType := makePlan2Type(&intType)

	bind := &Binding{
		tag:            1,
		nodeId:         0,
		db:             "select_test",
		table:          "bind_select",
		tableID:        0,
		cols:           []string{"id", "val"},
		colIsHidden:    []bool{false, false},
		types:          []*plan.Type{&plan2IntType, &plan2Type},
		refCnts:        []uint{0, 0},
		colIdByName:    map[string]int32{"id": 0, "val": 1},
		isClusterTable: false,
	}
	bindCtx.bindings = append(bindCtx.bindings, bind)
	bindCtx.bindingByTable[bind.table] = bind
	for _, col := range bind.cols {
		bindCtx.bindingByCol[col] = bind
	}
	bindCtx.bindingByTag[bind.tag] = bind

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select distinct val from select_test.bind_select order by val", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	orderList := stmts[0].(*tree.Select).OrderBy

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err := builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)
	require.Equal(t, 1, len(bindCtx.projects))

	boundOrderBys, err := builder.bindOrderBy(bindCtx, orderList, projectionBinder, selectClause.Exprs)
	require.NoError(t, err)
	require.Equal(t, 1, len(boundOrderBys))
	require.Equal(t, 2, len(bindCtx.projects))
	// DISTINCT should still sort by the original ENUM index, not the visible varchar.
	require.Equal(t, int32(types.T_enum), boundOrderBys[0].Expr.Typ.Id)
	require.Equal(t, int32(types.T_enum), bindCtx.projects[1].Typ.Id)
	col := boundOrderBys[0].Expr.GetCol()
	require.NotNil(t, col)
	require.Equal(t, bindCtx.projectTag, col.RelPos)
	require.Equal(t, int32(1), col.ColPos)
}

func TestQueryBuilder_bindOrderByDistinctLargeExpr(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	bindCtx.isDistinct = true

	longLiteral := strings.Repeat("x", 300)
	sql := "select distinct concat('" + longLiteral + "', a) from select_test.bind_select order by concat('" + longLiteral + "', a)"
	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, sql, 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	orderList := stmts[0].(*tree.Select).OrderBy

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err := builder.bindProjection(bindCtx, projectionBinder, selectClause.Exprs, false)
	require.NoError(t, err)
	require.Equal(t, 1, len(bindCtx.projects))

	boundOrderBys, err := builder.bindOrderBy(bindCtx, orderList, projectionBinder, selectClause.Exprs)
	require.NoError(t, err)
	require.Equal(t, 1, len(boundOrderBys))
	require.Equal(t, 1, len(bindCtx.projects))
	col := boundOrderBys[0].Expr.GetCol()
	require.NotNil(t, col)
	require.Equal(t, bindCtx.projectTag, col.RelPos)
	require.Equal(t, int32(0), col.ColPos)
}

func TestAppendOrderByProjectExprLargeExprDedup(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stringType := types.T_varchar.ToType()
	expr := &plan.Expr{
		Typ: makePlan2Type(&stringType),
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Sval{Sval: strings.Repeat("x", 300)},
			},
		},
	}

	firstPos, err := appendOrderByProjectExpr(bindCtx, expr)
	require.NoError(t, err)
	secondPos, err := appendOrderByProjectExpr(bindCtx, DeepCopyExpr(expr))
	require.NoError(t, err)

	require.Equal(t, firstPos, secondPos)
	require.Equal(t, int32(0), firstPos)
	require.Equal(t, 1, len(bindCtx.projects))
	require.Equal(t, 1, len(bindCtx.projectByExpr))
}

func TestQueryBuilder_bindLimit(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select limit 1, 5", 1)
	astLimit := stmts[0].(*tree.Select).Limit

	boundOffsetExpr, boundCountExpr, _, err := builder.bindLimit(bindCtx, astLimit, nil)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_uint64), boundOffsetExpr.Typ.Id)
	offsetExpr, ok := boundOffsetExpr.Expr.(*plan.Expr_Lit)
	require.True(t, ok)
	require.Equal(t, uint64(1), offsetExpr.Lit.Value.(*plan.Literal_U64Val).U64Val)

	require.Equal(t, int32(types.T_uint64), boundCountExpr.Typ.Id)
	countExpr, ok := boundCountExpr.Expr.(*plan.Expr_Lit)
	require.True(t, ok)
	require.Equal(t, uint64(5), countExpr.Lit.Value.(*plan.Literal_U64Val).U64Val)
}

func TestQueryBuilderBindLimitFoldsAndNormalizesConstants(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select limit 2 + 3 offset 0 + 0", 1)
	require.NoError(t, err)
	astLimit := stmts[0].(*tree.Select).Limit

	offset, limit, _, err := builder.bindLimit(bindCtx, astLimit, nil)
	require.NoError(t, err)
	require.Nil(t, offset, "constant OFFSET 0 should not disable no-offset optimization paths")
	require.Equal(t, uint64(5), limit.GetLit().GetU64Val())
}

func TestQueryBuilderBindLimitReportsConstantOverflow(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select limit 18446744073709551615 + 1", 1)
	require.NoError(t, err)
	astLimit := stmts[0].(*tree.Select).Limit

	_, _, _, err = builder.bindLimit(bindCtx, astLimit, nil)
	require.Error(t, err)
}

func TestQueryBuilderBindLimitKeepsVariableDynamic(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()

	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select limit @page_size", 1)
	require.NoError(t, err)
	astLimit := stmts[0].(*tree.Select).Limit

	_, limit, _, err := builder.bindLimit(bindCtx, astLimit, nil)
	require.NoError(t, err)
	require.NotNil(t, limit.GetF())
	require.True(t, containsDynamicParam(limit))
}

func TestQueryBuilder_bindValues(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from (values row(1)) as tmp(a)", 1)
	tables := stmts[0].(*tree.Select).Select.(*tree.SelectClause).From.Tables
	joinTable := tables[0].(*tree.JoinTableExpr)
	aliasedTable := joinTable.Left.(*tree.AliasedTableExpr)
	parenTable := aliasedTable.Expr.(*tree.ParenTableExpr)
	valuesClause := parenTable.Expr.(*tree.Select).Select.(*tree.ValuesClause)

	nodeID, selectList, err := builder.bindValues(bindCtx, valuesClause)
	assert.NoError(t, err)
	assert.Equal(t, int32(0), nodeID)
	assert.Equal(t, 1, len(selectList))
}

func bindTestValues(t *testing.T, sql string) *plan.Node {
	t.Helper()
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	stmt := stmts[0].(*tree.ValuesStatement)
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), true, true)
	nodeID, _, err := builder.bindValues(NewBindContext(builder, nil), &tree.ValuesClause{Rows: stmt.Rows, RowWord: true})
	require.NoError(t, err)
	return builder.qry.Nodes[nodeID]
}

func TestValuesColumnDomains(t *testing.T) {
	// The loader and executor both write to the same column vector.
	// A correct output type alone cannot fix a differently typed input.
	const short = "row(?, 1.2, 1, 'a', 'x', 'y')"
	const wide = "row(9, 2.34, null, 'long', cast('2024-02-03' as date), cast('longer' as binary(6)))"
	for _, sql := range []string{
		"values " + short + ", " + wide,
		"values " + wide + ", " + short,
	} {
		t.Run(sql, func(t *testing.T) {
			node := bindTestValues(t, sql)
			cols := node.TableDef.Cols
			require.Len(t, cols, 6)
			require.Equal(t, types.T_varchar, types.T(cols[0].Typ.Id))
			require.False(t, cols[0].Typ.NotNullable)
			require.True(t, types.T(cols[1].Typ.Id).IsDecimal())
			require.Equal(t, int32(2), cols[1].Typ.Scale)
			require.Equal(t, types.T_int64, types.T(cols[2].Typ.Id))
			require.False(t, cols[2].Typ.NotNullable)
			require.Equal(t, int32(4), cols[3].Typ.Width)
			require.GreaterOrEqual(t, cols[4].Typ.Width, int32(len("2024-02-03")))
			require.GreaterOrEqual(t, cols[5].Typ.Width, int32(len("longer")))
			for i, col := range node.RowsetData.Cols {
				require.Len(t, col.Data, 2)
				for _, row := range col.Data {
					require.Equal(t, cols[i].Typ.Id, row.Expr.Typ.Id)
					require.Equal(t, cols[i].Typ.Scale, row.Expr.Typ.Scale)
					if i == 2 || i == 3 {
						// NULL and wider VARCHAR metadata require no runtime cast.
						require.NotNil(t, row.Expr.GetLit())
					}
				}
			}
		})
	}
}

func TestValuesFloatDomains(t *testing.T) {
	for _, tc := range []struct {
		a, b         string
		oid          types.T
		width, scale int32
	}{
		{"double", "double(5,1)", types.T_float64, 0, -1},
		{"float", "float(5,1)", types.T_float32, 0, -1},
		{"double(5,1)", "double(5,2)", types.T_float64, 6, 2},
		{"double(5,1)", "decimal(5,3)", types.T_float64, 7, 3},
		{"double(5,2)", "signed", types.T_float64, 21, 2},
		{"double(5,2)", "unsigned", types.T_float64, 22, 2},
		{"double(255,2)", "double(5,3)", types.T_float64, 0, -1},
		{"float(23,1)", "float(6,4)", types.T_float32, 0, -1},
		{"double(5,2)", "decimal(38,31)", types.T_float64, 0, -1},
	} {
		for _, pair := range [][2]string{{tc.a, tc.b}, {tc.b, tc.a}} {
			sql := "values row(cast(1 as " + pair[0] + ")), row(null), row(cast(1 as " + pair[1] + "))"
			t.Run(sql, func(t *testing.T) {
				node := bindTestValues(t, sql)
				typ := node.TableDef.Cols[0].Typ
				require.Equal(t, tc.oid, types.T(typ.Id))
				require.Equal(t, tc.width, typ.Width)
				require.Equal(t, tc.scale, typ.Scale)
				require.False(t, typ.NotNullable)
				for _, row := range node.RowsetData.Cols[0].Data {
					require.Equal(t, typ.Id, row.Expr.Typ.Id)
				}
			})
		}
	}
}

func TestValuesFloatDomainPreservesSmallValues(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range []struct {
		expr string
		want float64
	}{
		{"cast('0.000000000000000001' as decimal(19,18))", 1e-18},
		{"cast(1e-18 as float(20,18))", float64(float32(1e-18))},
	} {
		for _, reverse := range []bool{false, true} {
			rows := []string{"row(-" + tc.expr + ")", "row(" + tc.expr + ")", "row(cast(1.5 as double(5,1)))"}
			want := []float64{-tc.want, tc.want, 1.5}
			if reverse {
				rows[0], rows[2] = rows[2], rows[0]
				want[0], want[2] = want[2], want[0]
			}
			sql := "values " + strings.Join(rows, ",")
			t.Run(sql, func(t *testing.T) {
				node := bindTestValues(t, sql)
				typ := node.TableDef.Cols[0].Typ
				require.Equal(t, types.T_float64, types.T(typ.Id))
				require.Equal(t, int32(22), typ.Width)
				require.Equal(t, int32(18), typ.Scale)
				for i, expected := range want {
					expr := node.RowsetData.Cols[0].Data[i].Expr
					folded, err := ConstantFold(batch.EmptyForConstFoldBatch, expr, proc, false, true)
					require.NoError(t, err)
					require.Equal(t, expected, folded.GetLit().GetDval())
				}
			})
		}
	}
}

func TestQueryBuilderBuildValuesAndTableSubqueries(t *testing.T) {
	for _, sql := range []string{
		"select (values row(1))",
		"select 1 where 2 > any (values row(1), row(3))",
		"select a from vt1 where a = any (table vt1)",
		"select a from vt1 where a in (table vt1)",
		"select a from vt1 where a in (values row(1), row(2))",
		"select a from vt1 where exists (table vt1)",
		"select a from vt1 where exists (values row(1))",
		"select a from vt1 where a = any (table vt1 order by a desc limit 1)",
		"select a from vt1 where a = any (table vt1 union values row(1))",
		"select a from vt1 where a = any (table vt1 union all values row(1))",
		"select a from vt1 where a = any (values row(1) union table vt1)",
		"select a from vt1 where a = any ((table vt1 order by a desc limit 1) union values row(1))",
		"select a from vt1 where a = any ((values row(1), row(2) order by column_0 desc limit 1) union table vt1)",
		"select a from vt1 where a = any (table vt1 intersect values row(1))",
		"select a from vt1 where a = any (values row(1) except table vt1)",
		"select a from vt1 where a = any (values row(1) union values row(2) intersect table vt1)",
		"select count(*) from (table vt1 union all values row(1)) as u",
		"select 1 where 2 > any (values row(1) union select 3)",
		"select 1 where 2 > any (values row(1), row(3) order by column_0 limit 1)",
	} {
		t.Run(sql, func(t *testing.T) {
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)

			_, err = BuildPlan(NewMockCompilerContext(true), stmts[0], false)
			require.NoError(t, err)
		})
	}
}

func TestQueryBuilder_appendWhereNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select * from select_test.bind_select where a = 0", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	nodeID, err := builder.buildFrom(selectClause.From.Tables, bindCtx, true)
	require.NoError(t, err)
	require.Equal(t, int32(0), nodeID)

	bindCtx.binder = NewWhereBinder(builder, bindCtx)
	nodeID, boundFilterList, notCacheable, err := builder.bindWhere(bindCtx, selectClause.Where, nodeID, false)
	require.NoError(t, err)

	nodeID = builder.appendWhereNode(bindCtx, nodeID, boundFilterList, notCacheable)
	require.Equal(t, int32(1), nodeID)
	require.Equal(t, 2, len(builder.qry.Nodes))

	filterNode := builder.qry.Nodes[1]
	require.Equal(t, int32(0), filterNode.Children[0])
	require.Equal(t, plan.Node_FILTER, filterNode.NodeType)
	require.Equal(t, "=", filterNode.FilterList[0].Expr.(*plan.Expr_F).F.Func.ObjName)
	require.Equal(t, "a", filterNode.FilterList[0].Expr.(*plan.Expr_F).F.Args[0].Expr.(*plan.Expr_Col).Col.Name)
	require.Equal(t, int64(0), filterNode.FilterList[0].Expr.(*plan.Expr_F).F.Args[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val)
}

// TODO
func TestQueryBuilder_appendSampleNode(t *testing.T) {}

func TestQueryBuilder_appendAggNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select group by a having a > 0", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	nodeID, err := builder.buildFrom(selectClause.From.Tables, bindCtx, true)
	require.NoError(t, err)
	require.Equal(t, int32(0), nodeID)

	_, err = builder.bindGroupBy(bindCtx, selectClause.GroupBy, nil, nil, nil)
	require.NoError(t, err)
	boundHavingList, err := builder.bindHaving(bindCtx, selectClause.Having, NewHavingBinder(builder, bindCtx))
	require.NoError(t, err)

	nodeID, err = builder.appendAggNode(bindCtx, nodeID, boundHavingList, false)
	require.NoError(t, err)
	require.Equal(t, int32(2), nodeID)
	require.Equal(t, 3, len(builder.qry.Nodes))

	aggNode := builder.qry.Nodes[1]
	require.Equal(t, int32(1), aggNode.NodeId)
	require.Equal(t, int32(0), aggNode.Children[0])
	require.Equal(t, plan.Node_AGG, aggNode.NodeType)
	require.Equal(t, "a", aggNode.GroupBy[0].Expr.(*plan.Expr_Col).Col.Name)
	require.True(t, aggNode.GroupingFlag[0])

	filterNode := builder.qry.Nodes[2]
	require.Equal(t, int32(2), filterNode.NodeId)
	require.Equal(t, int32(1), filterNode.Children[0])
	require.Equal(t, plan.Node_FILTER, filterNode.NodeType)
	require.Equal(t, ">", filterNode.FilterList[0].Expr.(*plan.Expr_F).F.Func.ObjName)
	require.Equal(t, "", filterNode.FilterList[0].Expr.(*plan.Expr_F).F.Args[0].Expr.(*plan.Expr_Col).Col.Name)
	require.Equal(t, int64(0), filterNode.FilterList[0].Expr.(*plan.Expr_F).F.Args[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val)
}

// TODO
func TestQueryBuilder_appendTimeWindowNode(t *testing.T) {}

func TestQueryBuilder_appendWindowNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)
	bindCtx.groupTag = builder.GenNewBindTag()
	bindCtx.aggregateTag = builder.GenNewBindTag()
	bindCtx.projectTag = builder.GenNewBindTag()
	bindCtx.windowTag = builder.GenNewBindTag()
	bindCtx.sampleTag = builder.GenNewBindTag()

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a, lag(a) over (order by a) as prev_a from select_test.bind_select group by a having prev_a > 0", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	nodeID, selectList, _, notCacheable, _, havingBinder, boundHavingList, err := builder.bindSelectClause(bindCtx, selectClause, nil, nil, nil, lockpb.LockMode_Exclusive, true)
	require.NoError(t, err)
	require.Equal(t, 1, len(boundHavingList))
	require.Len(t, bindCtx.windows, 1)

	preWindowHavingList, postWindowHavingList := splitWindowDependentHavingFilters(boundHavingList, bindCtx.windowTag)
	require.Len(t, preWindowHavingList, 0)
	require.Len(t, postWindowHavingList, 1)

	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, _, err = builder.bindProjection(bindCtx, projectionBinder, selectList, notCacheable)
	require.NoError(t, err)
	require.Len(t, bindCtx.windows, 1)

	nodeID, err = builder.appendAggNode(bindCtx, nodeID, boundHavingList, false)
	require.NoError(t, err)
	require.Equal(t, plan.Node_AGG, builder.qry.Nodes[nodeID].NodeType)

	nodeID, err = builder.appendWindowNode(bindCtx, nodeID, boundHavingList)
	require.NoError(t, err)
	require.Equal(t, plan.Node_FILTER, builder.qry.Nodes[nodeID].NodeType)
	require.Len(t, builder.qry.Nodes[nodeID].FilterList, 1)
	require.Equal(t, ">", builder.qry.Nodes[nodeID].FilterList[0].Expr.(*plan.Expr_F).F.Func.ObjName)
	require.True(t, containsTag(builder.qry.Nodes[nodeID].FilterList[0], bindCtx.windowTag))

	windowNodeFound := false
	for _, node := range builder.qry.Nodes {
		if node.NodeType == plan.Node_WINDOW {
			windowNodeFound = true
			break
		}
	}
	require.True(t, windowNodeFound)
}

func TestSplitWindowDependentHavingFilters_WithSubqueryChild(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)
	bindCtx.groupTag = builder.GenNewBindTag()
	bindCtx.aggregateTag = builder.GenNewBindTag()
	bindCtx.projectTag = builder.GenNewBindTag()
	bindCtx.windowTag = builder.GenNewBindTag()
	bindCtx.sampleTag = builder.GenNewBindTag()

	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		"select a, lag(a) over (order by a) as prev_a from select_test.bind_select group by a having prev_a in (select 1)",
		1,
	)
	require.NoError(t, err)

	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	_, _, _, _, _, _, boundHavingList, err := builder.bindSelectClause(bindCtx, selectClause, nil, nil, nil, lockpb.LockMode_Exclusive, true)
	require.NoError(t, err)
	require.Len(t, boundHavingList, 1)
	require.IsType(t, &plan.Expr_Sub{}, boundHavingList[0].Expr)
	require.True(t, containsTag(boundHavingList[0], bindCtx.windowTag))

	preWindowHavingList, postWindowHavingList := splitWindowDependentHavingFilters(boundHavingList, bindCtx.windowTag)
	require.Len(t, preWindowHavingList, 0)
	require.Len(t, postWindowHavingList, 1)
}

func TestQueryBuilder_appendProjectionNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	nodeID, selectList, _, notCacheable, _, _, _, _ := builder.bindSelectClause(bindCtx, selectClause, nil, nil, nil, lockpb.LockMode_Exclusive, true)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	_, notCacheable, _ = builder.bindProjection(bindCtx, projectionBinder, selectList, notCacheable)

	nodeID, err := builder.appendProjectionNode(bindCtx, nodeID, notCacheable, true, nil)
	require.NoError(t, err)
	require.Equal(t, int32(1), nodeID)

	projectionNode := builder.qry.Nodes[1]
	require.Equal(t, int32(1), projectionNode.NodeId)
	require.Equal(t, int32(0), projectionNode.Children[0])
}

func TestQueryBuilder_appendDistinctNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select distinct a from select_test.bind_select", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)

	nodeID, err := builder.buildFrom(selectClause.From.Tables, bindCtx, true)
	require.NoError(t, err)
	require.Equal(t, int32(0), nodeID)

	nodeID = builder.appendDistinctNode(bindCtx, nodeID)
	require.Equal(t, int32(1), nodeID)

	distinctNode := builder.qry.Nodes[1]
	require.Equal(t, int32(1), distinctNode.NodeId)
	require.Equal(t, int32(0), distinctNode.Children[0])
}

func TestQueryBuilder_appendSortNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select order by a", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	orderList := stmts[0].(*tree.Select).OrderBy

	nodeID, err := builder.buildFrom(selectClause.From.Tables, bindCtx, true)
	require.NoError(t, err)
	require.Equal(t, int32(0), nodeID)

	havingBinder := NewHavingBinder(builder, bindCtx)
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	boundOrderBys, _ := builder.bindOrderBy(bindCtx, orderList, projectionBinder, nil)

	nodeID = builder.appendSortNode(bindCtx, nodeID, boundOrderBys)
	require.Equal(t, int32(1), nodeID)

	sortNode := builder.qry.Nodes[1]
	require.Equal(t, int32(1), sortNode.NodeId)
	require.Equal(t, int32(0), sortNode.Children[0])
}

func TestQueryBuilder_appendResultProjectionNode(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindCtx := NewBindContext(builder, nil)

	stmts, _ := parsers.Parse(context.TODO(), dialect.MYSQL, "select a from select_test.bind_select order by a", 1)
	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	orderList := stmts[0].(*tree.Select).OrderBy

	// bind select clause
	nodeID, selectList, _, notCacheable, _, havingBinder, _, _ := builder.bindSelectClause(bindCtx, selectClause, nil, nil, nil, lockpb.LockMode_Exclusive, true)
	// bind projection
	projectionBinder := NewProjectionBinder(builder, bindCtx, havingBinder)
	resultLen, notCacheable, _ := builder.bindProjection(bindCtx, projectionBinder, selectList, notCacheable)
	// bind	order by
	boundOrderBys, _ := builder.bindOrderBy(bindCtx, orderList, projectionBinder, nil)

	// append projection node
	nodeID, _ = builder.appendProjectionNode(bindCtx, nodeID, notCacheable, true, nil)
	// append sort node
	nodeID = builder.appendSortNode(bindCtx, nodeID, boundOrderBys)
	// append result projection node
	nodeID, err := builder.appendResultProjectionNode(bindCtx, nodeID, resultLen, bindCtx.projectTag, false)
	require.NoError(t, err)
	require.Equal(t, int32(3), nodeID)

	resultProjectionNode := builder.qry.Nodes[3]
	require.Equal(t, int32(3), resultProjectionNode.NodeId)
	require.Equal(t, int32(2), resultProjectionNode.Children[0])
}

func TestQueryBuilder_buildRemapErrorMessage(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	builder.nameByColRef = map[[2]int32]string{
		{1, 0}: "col1",
		{1, 1}: "col2",
		{2, 0}: "col3",
	}

	tests := []struct {
		name         string
		missingCol   [2]int32
		colName      string
		colMap       map[[2]int32][2]int32
		remapInfo    *RemapInfo
		wantContains []string
		desc         string
	}{
		{
			name:       "basic error message",
			missingCol: [2]int32{1, 2},
			colName:    "missing_col",
			colMap: map[[2]int32][2]int32{
				{1, 0}: {0, 0},
				{1, 1}: {0, 1},
			},
			remapInfo: nil,
			wantContains: []string{
				"Column remapping failed",
				"Missing Column",
				"RelPos=1, ColPos=2",
				"missing_col",
				"Available Columns in Context",
			},
			desc: "Basic error message should contain all required sections",
		},
		{
			name:       "error with context - FILTER node",
			missingCol: [2]int32{1, 2},
			colName:    "missing_col",
			colMap: map[[2]int32][2]int32{
				{1, 0}: {0, 0},
			},
			remapInfo: &RemapInfo{
				step: 0,
				node: &plan.Node{
					NodeId:   10,
					NodeType: plan.Node_FILTER,
					FilterList: []*plan.Expr{
						{
							Typ: plan.Type{Id: int32(types.T_bool)},
							Expr: &plan.Expr_F{
								F: &plan.Function{
									Func: &plan.ObjectRef{ObjName: "="},
									Args: []*plan.Expr{
										{
											Typ: plan.Type{Id: int32(types.T_int64)},
											Expr: &plan.Expr_Col{
												Col: &plan.ColRef{
													RelPos: 1,
													ColPos: 2,
													Name:   "missing_col",
												},
											},
										},
										{
											Typ: plan.Type{Id: int32(types.T_int64)},
											Expr: &plan.Expr_Lit{
												Lit: &plan.Literal{
													Value: &plan.Literal_I64Val{I64Val: 1},
												},
											},
										},
									},
								},
							},
						},
					},
				},
				tip:        "FilterList",
				srcExprIdx: 0,
			},
			wantContains: []string{
				"Context",
				"Step: 0",
				"Node ID: 10",
				"Node Type: FILTER",
				"Tip: FilterList",
				"Expression Index: 0",
				"Related Expression",
			},
			desc: "Error with FILTER node context should include all context information",
		},
		{
			name:       "error with context - PROJECT node",
			missingCol: [2]int32{1, 2},
			colName:    "missing_col",
			colMap:     map[[2]int32][2]int32{},
			remapInfo: &RemapInfo{
				step: 1,
				node: &plan.Node{
					NodeId:   20,
					NodeType: plan.Node_PROJECT,
					ProjectList: []*plan.Expr{
						{
							Typ: plan.Type{Id: int32(types.T_int64)},
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{
									RelPos: 1,
									ColPos: 2,
									Name:   "missing_col",
								},
							},
						},
					},
				},
				tip:        "ProjectList",
				srcExprIdx: 0,
			},
			wantContains: []string{
				"Node Type: PROJECT",
				"No columns available in context",
			},
			desc: "Error with PROJECT node and no available columns",
		},
		{
			name:       "error with context - AGG node",
			missingCol: [2]int32{1, 2},
			colName:    "missing_col",
			colMap: map[[2]int32][2]int32{
				{1, 0}: {0, 0},
				{2, 0}: {0, 1},
			},
			remapInfo: &RemapInfo{
				step: 2,
				node: &plan.Node{
					NodeId:   30,
					NodeType: plan.Node_AGG,
					AggList: []*plan.Expr{
						{
							Typ: plan.Type{Id: int32(types.T_int64)},
							Expr: &plan.Expr_F{
								F: &plan.Function{
									Func: &plan.ObjectRef{ObjName: "sum"},
									Args: []*plan.Expr{
										{
											Typ: plan.Type{Id: int32(types.T_int64)},
											Expr: &plan.Expr_Col{
												Col: &plan.ColRef{
													RelPos: 1,
													ColPos: 2,
													Name:   "missing_col",
												},
											},
										},
									},
								},
							},
						},
					},
				},
				srcExprIdx: 0,
			},
			wantContains: []string{
				"Node Type: AGG",
				"Available Columns in Context",
				"col1",
				"col3",
			},
			desc: "Error with AGG node should include aggregation expression",
		},
		{
			name:       "error without tip",
			missingCol: [2]int32{1, 2},
			colName:    "missing_col",
			colMap:     map[[2]int32][2]int32{},
			remapInfo: &RemapInfo{
				step: 0,
				node: &plan.Node{
					NodeId:   10,
					NodeType: plan.Node_FILTER,
				},
				tip:        "",
				srcExprIdx: -1,
			},
			wantContains: []string{
				"Context",
				"Step: 0",
				"Node ID: 10",
			},
			desc: "Error without tip and expression index should still show context",
		},
		{
			name:       "error with invalid expression index",
			missingCol: [2]int32{1, 2},
			colName:    "missing_col",
			colMap:     map[[2]int32][2]int32{},
			remapInfo: &RemapInfo{
				step: 0,
				node: &plan.Node{
					NodeId:     10,
					NodeType:   plan.Node_FILTER,
					FilterList: []*plan.Expr{},
				},
				srcExprIdx: 5, // Out of bounds
			},
			wantContains: []string{
				"Context",
				"Expression Index: 5",
			},
			desc: "Error with out-of-bounds expression index should still show index",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := builder.buildRemapErrorMessage(tt.missingCol, tt.colName, tt.colMap, tt.remapInfo)

			// Check that result contains all expected strings
			for _, wantStr := range tt.wantContains {
				assert.Contains(t, result, wantStr, "%s: should contain '%s'", tt.desc, wantStr)
			}

			// Check that result is not empty
			assert.NotEmpty(t, result, "%s: result should not be empty", tt.desc)

			// Check that result starts with error header
			assert.Contains(t, result, "Column remapping failed", "%s: should start with error header", tt.desc)
		})
	}
}

func TestParseRankOption(t *testing.T) {
	ctx := context.TODO()

	t.Run("valid mode pre", func(t *testing.T) {
		options := map[string]string{
			"mode": "pre",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		require.Equal(t, "pre", rankOption.Mode)
	})

	t.Run("valid mode post", func(t *testing.T) {
		options := map[string]string{
			"mode": "post",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		require.Equal(t, "post", rankOption.Mode)
	})

	t.Run("valid mode case insensitive", func(t *testing.T) {
		options := map[string]string{
			"MODE": "PRE",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		require.Equal(t, "pre", rankOption.Mode)
	})

	t.Run("valid mode with whitespace", func(t *testing.T) {
		options := map[string]string{
			"mode": "  post  ",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		require.Equal(t, "post", rankOption.Mode)
	})

	t.Run("invalid mode value", func(t *testing.T) {
		options := map[string]string{
			"mode": "invalid",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.Error(t, err)
		require.Nil(t, rankOption)
		require.Contains(t, err.Error(), "mode must be 'pre', 'post', 'force', 'auto', or 'include'")
		require.Contains(t, err.Error(), "invalid")
	})

	t.Run("valid mode force", func(t *testing.T) {
		options := map[string]string{
			"mode": "force",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		require.Equal(t, "force", rankOption.Mode)
	})

	t.Run("valid mode include", func(t *testing.T) {
		options := map[string]string{
			"mode": "include",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		require.Equal(t, "include", rankOption.Mode)
	})

	t.Run("valid mode auto", func(t *testing.T) {
		options := map[string]string{
			"mode": "auto",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		require.Equal(t, "auto", rankOption.Mode)
	})

	t.Run("empty options map", func(t *testing.T) {
		options := map[string]string{}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.Nil(t, rankOption)
	})

	t.Run("nil options map", func(t *testing.T) {
		var options map[string]string = nil
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.Nil(t, rankOption)
	})

	for _, mode := range []string{"", "pre"} {
		t.Run("nprobe with mode="+mode, func(t *testing.T) {
			options := map[string]string{"NPROBE": " 10 "}
			if mode != "" {
				options["mode"] = mode
			}
			rankOption, err := parseRankOption(options, ctx)
			require.NoError(t, err)
			require.Equal(t, &plan.RankOption{Mode: mode, Nprobe: 10}, rankOption)
		})
	}
	for _, value := range []string{"1", "80000"} {
		t.Run("nprobe boundary="+value, func(t *testing.T) {
			option, err := parseRankOption(map[string]string{"nprobe": value}, ctx)
			require.NoError(t, err)
			require.NotNil(t, option)
		})
	}
	for _, value := range []string{"", "0", "-1", "80001", "9223372036854775808", "1.5", "1e2", "not-a-number"} {
		t.Run("invalid nprobe="+value, func(t *testing.T) {
			_, err := parseRankOption(map[string]string{"nprobe": value}, ctx)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), "nprobe")
		})
	}
	for _, key := range []string{"fudge_factor", "nproeb"} {
		for _, mode := range []string{"", "post"} {
			t.Run("unsupported="+key+" mode="+mode, func(t *testing.T) {
				options := map[string]string{key: "100"}
				if mode != "" {
					options["mode"] = mode
				}
				_, err := parseRankOption(options, ctx)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
				require.Contains(t, err.Error(), key)
			})
		}
	}

	t.Run("case insensitive key matching", func(t *testing.T) {
		options := map[string]string{
			"MoDe": "post",
		}
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		require.Equal(t, "post", rankOption.Mode)
	})

	t.Run("multiple mode keys with different cases", func(t *testing.T) {
		options := map[string]string{
			"mode": "pre",
			"MODE": "post",
		}
		// Should match the first one found (order is not guaranteed in map iteration)
		rankOption, err := parseRankOption(options, ctx)
		require.NoError(t, err)
		require.NotNil(t, rankOption)
		// The actual value depends on map iteration order, but should be either "pre" or "post"
		require.Contains(t, []string{"pre", "post"}, rankOption.Mode)
	})
}

// TestBaseBinder_bindComparisonExpr tests bindComparisonExpr with various comparison operators
func TestBaseBinder_bindComparisonExpr(t *testing.T) {
	checkOperandColumns := func(t *testing.T, err error) {
		t.Helper()
		var operandErr *moerr.Error
		require.ErrorAs(t, err, &operandErr)
		require.Equal(t, moerr.ER_OPERAND_COLUMNS, operandErr.MySQLCode())
		require.Equal(t, "21000", operandErr.SqlState())
		require.Equal(t, "Operand should contain 2 column(s)", operandErr.Error())
	}

	testCases := []struct {
		name      string
		sql       string
		expectErr bool
		setupFunc func() (*QueryBuilder, *BindContext) // Optional custom setup
		checkFunc func(t *testing.T, expr *plan.Expr, err error)
	}{
		// Basic comparison operators
		{
			name:      "EQUAL: a = 1",
			sql:       "a = 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "=", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "LESS_THAN: a < 1",
			sql:       "a < 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "<", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "LESS_THAN_EQUAL: a <= 1",
			sql:       "a <= 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "<=", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "GREAT_THAN: a > 1",
			sql:       "a > 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, ">", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "GREAT_THAN_EQUAL: a >= 1",
			sql:       "a >= 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, ">=", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "NOT_EQUAL: a <> 1",
			sql:       "a <> 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "<>", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "NULL_SAFE_EQUAL: a <=> 1",
			sql:       "a <=> 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "<=>", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "LIKE: a LIKE 'test%'",
			sql:       "a LIKE 'test%'",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "like", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "LIKE ESCAPE: a LIKE 'test#%' ESCAPE '#'",
			sql:       "a LIKE 'test#%' ESCAPE '#'",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "like", funcExpr.F.Func.ObjName)
				require.Len(t, funcExpr.F.Args, 3)
			},
		},
		{
			name:      "LIKE ESCAPE prepared parameters",
			sql:       "a LIKE ? ESCAPE ?",
			expectErr: false,
			setupFunc: func() (*QueryBuilder, *BindContext) {
				builder, bindCtx := genBuilderAndCtx()
				builder.isPrepareStatement = true
				return builder, bindCtx
			},
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				funcExpr := expr.GetF()
				require.NotNil(t, funcExpr)
				require.Equal(t, "like", funcExpr.Func.ObjName)
				require.Len(t, funcExpr.Args, 3)
				paramPos := func(arg *plan.Expr) int32 {
					if param := arg.GetP(); param != nil {
						return param.Pos
					}
					castExpr := arg.GetF()
					require.NotNil(t, castExpr)
					require.Equal(t, "cast", castExpr.Func.ObjName)
					require.NotEmpty(t, castExpr.Args)
					require.NotNil(t, castExpr.Args[0].GetP())
					return castExpr.Args[0].GetP().Pos
				}
				require.Equal(t, int32(1), paramPos(funcExpr.Args[1]))
				require.Equal(t, int32(2), paramPos(funcExpr.Args[2]))
			},
		},
		{
			name:      "NOT_LIKE: a NOT LIKE 'test%'",
			sql:       "a NOT LIKE 'test%'",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// NOT_LIKE should be converted to NOT(LIKE(...))
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "not", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "NOT LIKE ESCAPE: a NOT LIKE 'test#%' ESCAPE '#'",
			sql:       "a NOT LIKE 'test#%' ESCAPE '#'",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				notExpr := expr.GetF()
				require.NotNil(t, notExpr)
				require.Equal(t, "not", notExpr.Func.ObjName)
				require.Len(t, notExpr.Args, 1)
				likeExpr := notExpr.Args[0].GetF()
				require.NotNil(t, likeExpr)
				require.Equal(t, "like", likeExpr.Func.ObjName)
				require.Len(t, likeExpr.Args, 3)
			},
		},
		// Note: ILIKE requires string types, but 'a' column is BIGINT in genBuilderAndCtx
		// So we'll test ILIKE with a string column setup
		{
			name:      "ILIKE: string_col ILIKE 'test%'",
			sql:       "string_col ILIKE 'test%'",
			expectErr: false,
			setupFunc: func() (*QueryBuilder, *BindContext) {
				builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
				bindCtx := NewBindContext(builder, nil)
				typ := types.T_varchar.ToType()
				plan2Type := makePlan2Type(&typ)
				bind := &Binding{
					tag:            1,
					nodeId:         0,
					db:             "select_test",
					table:          "bind_select",
					tableID:        0,
					cols:           []string{"string_col"},
					colIsHidden:    []bool{false},
					types:          []*plan.Type{&plan2Type},
					refCnts:        []uint{0},
					colIdByName:    map[string]int32{"string_col": 0},
					isClusterTable: false,
				}
				bindCtx.bindings = append(bindCtx.bindings, bind)
				bindCtx.bindingByTable[bind.table] = bind
				bindCtx.bindingByCol["string_col"] = bind
				bindCtx.bindingByTag[bind.tag] = bind
				return builder, bindCtx
			},
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "ilike", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "NOT_ILIKE: string_col NOT ILIKE 'test%'",
			sql:       "string_col NOT ILIKE 'test%'",
			expectErr: false,
			setupFunc: func() (*QueryBuilder, *BindContext) {
				builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
				bindCtx := NewBindContext(builder, nil)
				typ := types.T_varchar.ToType()
				plan2Type := makePlan2Type(&typ)
				bind := &Binding{
					tag:            1,
					nodeId:         0,
					db:             "select_test",
					table:          "bind_select",
					tableID:        0,
					cols:           []string{"string_col"},
					colIsHidden:    []bool{false},
					types:          []*plan.Type{&plan2Type},
					refCnts:        []uint{0},
					colIdByName:    map[string]int32{"string_col": 0},
					isClusterTable: false,
				}
				bindCtx.bindings = append(bindCtx.bindings, bind)
				bindCtx.bindingByTable[bind.table] = bind
				bindCtx.bindingByCol["string_col"] = bind
				bindCtx.bindingByTag[bind.tag] = bind
				return builder, bindCtx
			},
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// NOT_ILIKE should be converted to NOT(ILIKE(...))
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "not", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "IN: a IN (1, 2, 3)",
			sql:       "a IN (1, 2, 3)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "in", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "NOT_IN: a NOT IN (1, 2, 3)",
			sql:       "a NOT IN (1, 2, 3)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "not_in", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple IN: (a, b) IN ((1, 2), (3, 4))",
			sql:       "(a, b) IN ((1, 2), (3, 4))",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "or", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple IN with Paren: ((a, b)) IN (((1, 2)), ((3, 4)))",
			sql:       "((a, b)) IN (((1, 2)), ((3, 4)))",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "or", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple NOT IN: (a, b) NOT IN ((1, 2), (3, 4))",
			sql:       "(a, b) NOT IN ((1, 2), (3, 4))",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "not", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple IN length mismatch: (a, b) IN ((1, 2, 3))",
			sql:       "(a, b) IN ((1, 2, 3))",
			expectErr: true,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.Error(t, err)
				checkOperandColumns(t, err)
			},
		},
		{
			name:      "Tuple IN with a scalar member",
			sql:       "(a, b) IN ((1, 2), 3)",
			expectErr: true,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				checkOperandColumns(t, err)
			},
		},
		{
			name:      "Tuple IN with a subquery member",
			sql:       "(a, b) IN ((1, 2), (SELECT 1, 2))",
			expectErr: true,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				var subqueryErr *moerr.Error
				require.ErrorAs(t, err, &subqueryErr)
				require.Equal(t, moerr.ErrNYI, subqueryErr.ErrorCode())
				require.NotEqual(t, moerr.ER_OPERAND_COLUMNS, subqueryErr.MySQLCode())
			},
		},
		{
			name:      "Tuple NOT IN with a wider member",
			sql:       "(a, b) NOT IN ((1, 2), (3, 4, 5))",
			expectErr: true,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				checkOperandColumns(t, err)
			},
		},
		// Tuple comparisons
		{
			name:      "Tuple EQUAL: (a, b) = (1, 2)",
			sql:       "(a, b) = (1, 2)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// Tuple comparison should result in AND of individual comparisons
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "and", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple EQUAL different lengths: (a, b) = (1, 2, 3)",
			sql:       "(a, b) = (1, 2, 3)",
			expectErr: true,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.Error(t, err)
				checkOperandColumns(t, err)
			},
		},
		{
			name:      "Tuple LESS_THAN: (a, b) < (1, 2)",
			sql:       "(a, b) < (1, 2)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// Tuple < should result in complex expression with AND/OR
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				// Should be either "and" or "or" depending on the logic
				require.Contains(t, []string{"and", "or"}, funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple NOT_EQUAL: (a, b) <> (1, 2)",
			sql:       "(a, b) <> (1, 2)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// Tuple <> should result in OR of individual comparisons
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "or", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple LESS_THAN_EQUAL: (a, b) <= (1, 2)",
			sql:       "(a, b) <= (1, 2)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// Tuple <= should result in complex expression with AND/OR
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Contains(t, []string{"and", "or"}, funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple GREAT_THAN: (a, b) > (1, 2)",
			sql:       "(a, b) > (1, 2)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// Tuple > should result in complex expression with AND/OR
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Contains(t, []string{"and", "or"}, funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple GREAT_THAN_EQUAL: (a, b) >= (1, 2)",
			sql:       "(a, b) >= (1, 2)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// Tuple >= should result in complex expression with AND/OR
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Contains(t, []string{"and", "or"}, funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "Tuple LESS_THAN different lengths: (a, b) < (1, 2, 3)",
			sql:       "(a, b) < (1, 2, 3)",
			expectErr: true,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.Error(t, err)
				checkOperandColumns(t, err)
			},
		},
		// REG_MATCH and NOT_REG_MATCH
		{
			name:      "REG_MATCH: string_col REGEXP 'pattern'",
			sql:       "string_col REGEXP 'pattern'",
			expectErr: false,
			setupFunc: func() (*QueryBuilder, *BindContext) {
				builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
				bindCtx := NewBindContext(builder, nil)
				typ := types.T_varchar.ToType()
				plan2Type := makePlan2Type(&typ)
				bind := &Binding{
					tag:            1,
					nodeId:         0,
					db:             "select_test",
					table:          "bind_select",
					tableID:        0,
					cols:           []string{"string_col"},
					colIsHidden:    []bool{false},
					types:          []*plan.Type{&plan2Type},
					refCnts:        []uint{0},
					colIdByName:    map[string]int32{"string_col": 0},
					isClusterTable: false,
				}
				bindCtx.bindings = append(bindCtx.bindings, bind)
				bindCtx.bindingByTable[bind.table] = bind
				bindCtx.bindingByCol["string_col"] = bind
				bindCtx.bindingByTag[bind.tag] = bind
				return builder, bindCtx
			},
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "reg_match", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "NOT_REG_MATCH: string_col NOT REGEXP 'pattern'",
			sql:       "string_col NOT REGEXP 'pattern'",
			expectErr: false,
			setupFunc: func() (*QueryBuilder, *BindContext) {
				builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
				bindCtx := NewBindContext(builder, nil)
				typ := types.T_varchar.ToType()
				plan2Type := makePlan2Type(&typ)
				bind := &Binding{
					tag:            1,
					nodeId:         0,
					db:             "select_test",
					table:          "bind_select",
					tableID:        0,
					cols:           []string{"string_col"},
					colIsHidden:    []bool{false},
					types:          []*plan.Type{&plan2Type},
					refCnts:        []uint{0},
					colIdByName:    map[string]int32{"string_col": 0},
					isClusterTable: false,
				}
				bindCtx.bindings = append(bindCtx.bindings, bind)
				bindCtx.bindingByTable[bind.table] = bind
				bindCtx.bindingByCol["string_col"] = bind
				bindCtx.bindingByTag[bind.tag] = bind
				return builder, bindCtx
			},
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "not_reg_match", funcExpr.F.Func.ObjName)
			},
		},
		// Single element tuple comparisons (edge case)
		{
			name:      "Single element tuple EQUAL: (a) = (1)",
			sql:       "(a) = (1)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// Single element tuple should still work
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				// For single element, it should be just "="
				require.Equal(t, "=", funcExpr.F.Func.ObjName)
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Use custom setup if provided, otherwise use default
			var builder *QueryBuilder
			var bindCtx *BindContext
			if tc.setupFunc != nil {
				builder, bindCtx = tc.setupFunc()
			} else {
				builder, bindCtx = genBuilderAndCtx()
			}
			whereBinder := NewWhereBinder(builder, bindCtx)

			// Parse SQL to get comparison expression
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select * from bind_select where "+tc.sql, 1)
			if err != nil {
				if tc.expectErr {
					return
				}
				t.Fatalf("Failed to parse SQL: %v", err)
			}

			selectStmt := stmts[0].(*tree.Select)
			whereClause := selectStmt.Select.(*tree.SelectClause).Where
			if whereClause == nil {
				t.Fatalf("No WHERE clause found")
			}

			// Extract comparison expression
			compExpr, ok := whereClause.Expr.(*tree.ComparisonExpr)
			if !ok {
				t.Fatalf("WHERE clause is not a ComparisonExpr")
			}

			// Bind the comparison expression
			expr, err := whereBinder.bindComparisonExpr(compExpr, 0, false)

			if tc.expectErr {
				require.Error(t, err)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, expr)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			}
		})
	}
}

func TestBaseBinderBindUnaryMinusMinInt64Literal(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	whereBinder := NewWhereBinder(builder, bindCtx)

	testCases := []struct {
		name       string
		sql        string
		checkValue func(t *testing.T, expr *plan.Expr)
	}{
		{
			name: "min int64 boundary",
			sql:  "-9223372036854775808",
			checkValue: func(t *testing.T, expr *plan.Expr) {
				require.Equal(t, int32(types.T_int64), expr.Typ.Id)
				require.Equal(t, int64(math.MinInt64), expr.GetLit().GetI64Val())
			},
		},
		{
			name: "below min int64 keeps decimal",
			sql:  "-9223372036854775809",
			checkValue: func(t *testing.T, expr *plan.Expr) {
				require.Equal(t, int32(types.T_decimal128), expr.Typ.Id)
				require.NotNil(t, expr.GetLit().GetDecimal128Val())
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select "+tc.sql+" from bind_select", 1)
			require.NoError(t, err)

			selectStmt := stmts[0].(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			unaryExpr, ok := selectClause.Exprs[0].Expr.(*tree.UnaryExpr)
			require.True(t, ok)

			expr, err := whereBinder.bindUnaryExpr(unaryExpr, 0, false)
			require.NoError(t, err)
			require.NotNil(t, expr.GetLit())
			tc.checkValue(t, expr)
		})
	}
}

// TestBaseBinder_bindUnaryExpr tests bindUnaryExpr with various unary operators
func TestBaseBinder_bindUnaryExpr(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	whereBinder := NewWhereBinder(builder, bindCtx)

	testCases := []struct {
		name      string
		sql       string
		expectErr bool
		checkFunc func(t *testing.T, expr *plan.Expr, err error)
	}{
		{
			name:      "UNARY_MINUS: -a",
			sql:       "-a",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "unary_minus", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "UNARY_PLUS: +a",
			sql:       "+a",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "unary_plus", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "UNARY_TILDE: ~a",
			sql:       "~a",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "unary_tilde", funcExpr.F.Func.ObjName)
			},
		},
		// Note: UNARY_MARK (?a) is not a standard SQL syntax and may not be parseable
		// Skipping this test case as it's not a valid SQL expression
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Parse SQL to get unary expression
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select "+tc.sql+" from bind_select", 1)
			if err != nil {
				if tc.expectErr {
					return
				}
				t.Fatalf("Failed to parse SQL: %v", err)
			}

			selectStmt := stmts[0].(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			if len(selectClause.Exprs) == 0 {
				t.Fatalf("No select expressions found")
			}

			// Extract unary expression
			unaryExpr, ok := selectClause.Exprs[0].Expr.(*tree.UnaryExpr)
			if !ok {
				t.Fatalf("Select expression is not a UnaryExpr")
			}

			// Bind the unary expression
			expr, err := whereBinder.bindUnaryExpr(unaryExpr, 0, false)

			if tc.expectErr {
				require.Error(t, err)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, expr)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			}
		})
	}
}

// TestBaseBinder_bindBinaryExpr tests bindBinaryExpr with various binary operators
func TestBaseBinder_bindBinaryExpr(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	whereBinder := NewWhereBinder(builder, bindCtx)

	testCases := []struct {
		name      string
		sql       string
		expectErr bool
		checkFunc func(t *testing.T, expr *plan.Expr, err error)
	}{
		{
			name:      "PLUS: a + 1",
			sql:       "a + 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "+", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "MINUS: a - 1",
			sql:       "a - 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "-", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "MULTI: a * 1",
			sql:       "a * 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "*", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "MOD: a % 1",
			sql:       "a % 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "%", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "DIV: a / 1",
			sql:       "a / 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "/", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "INTEGER_DIV: a div 1",
			sql:       "a div 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "div", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "BIT_XOR: a ^ 1",
			sql:       "a ^ 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "^", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "BIT_OR: a | 1",
			sql:       "a | 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "|", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "BIT_AND: a & 1",
			sql:       "a & 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "&", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "LEFT_SHIFT: a << 1",
			sql:       "a << 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "<<", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "RIGHT_SHIFT: a >> 1",
			sql:       "a >> 1",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, ">>", funcExpr.F.Func.ObjName)
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Parse SQL to get binary expression
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select "+tc.sql+" from bind_select", 1)
			if err != nil {
				if tc.expectErr {
					return
				}
				t.Fatalf("Failed to parse SQL: %v", err)
			}

			selectStmt := stmts[0].(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			if len(selectClause.Exprs) == 0 {
				t.Fatalf("No select expressions found")
			}

			// Extract binary expression
			binaryExpr, ok := selectClause.Exprs[0].Expr.(*tree.BinaryExpr)
			if !ok {
				t.Fatalf("Select expression is not a BinaryExpr")
			}

			// Bind the binary expression
			expr, err := whereBinder.bindBinaryExpr(binaryExpr, 0, false)

			if tc.expectErr {
				require.Error(t, err)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, expr)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			}
		})
	}
}

// TestBaseBinder_bindRangeCond tests bindRangeCond with BETWEEN and NOT BETWEEN
func TestBaseBinder_bindRangeCond(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	whereBinder := NewWhereBinder(builder, bindCtx)

	testCases := []struct {
		name      string
		sql       string
		expectErr bool
		checkFunc func(t *testing.T, expr *plan.Expr, err error)
	}{
		{
			name:      "BETWEEN: a BETWEEN 1 AND 10",
			sql:       "a BETWEEN 1 AND 10",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "between", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "NOT BETWEEN: a NOT BETWEEN 1 AND 10",
			sql:       "a NOT BETWEEN 1 AND 10",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// NOT BETWEEN should be converted to OR of two comparisons
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "or", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "BETWEEN with tuple: (a, b) BETWEEN (1, 2) AND (10, 20)",
			sql:       "(a, b) BETWEEN (1, 2) AND (10, 20)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				// Tuple BETWEEN should be converted to AND of two comparisons
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "and", funcExpr.F.Func.ObjName)
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Parse SQL to get range condition
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select * from bind_select where "+tc.sql, 1)
			if err != nil {
				if tc.expectErr {
					return
				}
				t.Fatalf("Failed to parse SQL: %v", err)
			}

			selectStmt := stmts[0].(*tree.Select)
			whereClause := selectStmt.Select.(*tree.SelectClause).Where
			if whereClause == nil {
				t.Fatalf("No WHERE clause found")
			}

			// Extract range condition
			rangeCond, ok := whereClause.Expr.(*tree.RangeCond)
			if !ok {
				t.Fatalf("WHERE clause is not a RangeCond")
			}

			// Bind the range condition
			expr, err := whereBinder.bindRangeCond(rangeCond, 0, false)

			if tc.expectErr {
				require.Error(t, err)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, expr)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			}
		})
	}
}

// TestBaseBinder_baseBindExpr tests baseBindExpr with various expression types
func TestBaseBinder_baseBindExpr(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	whereBinder := NewWhereBinder(builder, bindCtx)

	testCases := []struct {
		name      string
		sql       string
		expectErr bool
		checkFunc func(t *testing.T, expr *plan.Expr, err error)
	}{
		{
			name:      "ParenExpr: (a)",
			sql:       "(a)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
		{
			name:      "OrExpr: a OR b",
			sql:       "a OR b",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "or", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "AndExpr: a AND b",
			sql:       "a AND b",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "and", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "NotExpr: NOT a",
			sql:       "NOT a",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "not", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "IsNullExpr: a IS NULL",
			sql:       "a IS NULL",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "isnull", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "IsNotNullExpr: a IS NOT NULL",
			sql:       "a IS NOT NULL",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
				funcExpr, ok := expr.Expr.(*plan.Expr_F)
				require.True(t, ok)
				require.Equal(t, "isnotnull", funcExpr.F.Func.ObjName)
			},
		},
		{
			name:      "CastExpr: CAST(a AS INT)",
			sql:       "CAST(a AS INT)",
			expectErr: false,
			checkFunc: func(t *testing.T, expr *plan.Expr, err error) {
				require.NoError(t, err)
				require.NotNil(t, expr)
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Parse SQL to get expression
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select "+tc.sql+" from bind_select", 1)
			if err != nil {
				if tc.expectErr {
					return
				}
				t.Fatalf("Failed to parse SQL: %v", err)
			}

			selectStmt := stmts[0].(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			if len(selectClause.Exprs) == 0 {
				t.Fatalf("No select expressions found")
			}

			// Bind the expression using baseBindExpr
			expr, err := whereBinder.baseBindExpr(selectClause.Exprs[0].Expr, 0, false)

			if tc.expectErr {
				require.Error(t, err)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, expr)
				if tc.checkFunc != nil {
					tc.checkFunc(t, expr, err)
				}
			}
		})
	}
}

// TestAppendGroupingSetOrderByProjectsOrdinalWithinVisibleLen verifies that a
// positional ORDER BY reference within the visible select list passes through,
// while a grouping key is tracked as a hidden column.
func TestAppendGroupingSetOrderByProjectsOrdinalWithinVisibleLen(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select a, count(*)
		from select_test.bind_select
		group by a with rollup
		order by 2, grouping(a)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	branchExprs, rewrittenOrderBy, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, false)
	require.NoError(t, err)
	// visible: [a, count(*)] + hidden: [grouping(a)] = 3
	require.Len(t, branchExprs, 3)

	// First ORDER BY: ordinal 2 -> passes through; second: grouping(a) -> 0th hidden.
	require.Equal(t, []int{-1, 0}, orderResolve.hiddenIdx)
	existingPos, ok := rewrittenOrderBy[0].Expr.(*tree.NumVal)
	require.True(t, ok)
	pos, ok := existingPos.Int64()
	require.True(t, ok)
	require.Equal(t, int64(2), pos)
}

// TestAppendGroupingSetOrderByProjectsOrdinalOneWithinVisibleLen verifies that
// ordinal 1 within a 2-column visible select list is accepted.
func TestAppendGroupingSetOrderByProjectsOrdinalOneWithinVisibleLen(t *testing.T) {
	stmts, err := parsers.Parse(
		context.TODO(),
		dialect.MYSQL,
		`select a, count(*)
		from select_test.bind_select
		group by a with rollup
		order by 1, grouping(a)`,
		1,
	)
	require.NoError(t, err)

	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	branchExprs, _, orderResolve, err := prepareGroupingSetOrderByProjects(nil, selectStmt.OrderBy, selectClause.Exprs, false)
	require.NoError(t, err)
	require.Len(t, branchExprs, 3)
	require.Equal(t, []int{-1, 0}, orderResolve.hiddenIdx)
}

// TestGroupingSetOrderByOrdinalStarExpansion is an end-to-end guard for the
// star-expansion contract in the grouping-set ORDER BY path:
//   - positional ORDER BY references are validated against the *visible*,
//     star-expanded select list, not the raw AST list nor the hidden-expanded
//     projection; and
//   - a grouping() sort key resolves to its hidden projection column, not to a
//     visible column, even when '*' widens the visible list.
//
// bind_select has columns (a, b, c), so `*, count(*)` yields 4 visible columns.
func TestGroupingSetOrderByOrdinalStarExpansion(t *testing.T) {
	mock := NewMockOptimizer(false)

	// Valid visible ordinals (3 -> c, 4 -> count(*)) must be accepted even though
	// the raw AST select list has only 2 entries.
	pass := []string{
		"select *, count(*) from select_test.bind_select group by a, b, c with rollup order by 3, grouping(a)",
		"select *, count(*) from select_test.bind_select group by a, b, c with rollup order by 4",
	}
	for _, sql := range pass {
		_, err := runOneStmt(mock, t, sql)
		require.NoError(t, err, "sql=%s", sql)
	}

	// Ordinal 5 addresses a hidden grouping key (visible width is 4) and must be
	// rejected; ordinal 6 is out of range entirely.
	fail := []string{
		"select *, count(*) from select_test.bind_select group by a, b, c with rollup order by 5, grouping(a)",
		"select *, count(*) from select_test.bind_select group by a, b, c with rollup order by 6",
	}
	for _, sql := range fail {
		_, err := runOneStmt(mock, t, sql)
		require.Error(t, err, "sql=%s", sql)
		require.Contains(t, err.Error(), "is not in select list", "sql=%s", sql)
	}
}

// TestGroupingSetOrderByGroupingResolvesHiddenColumnWithStar verifies Bug 2: a
// grouping() ORDER BY key must sort by the appended hidden projection column,
// not by a visible column shifted in by '*' expansion.
func TestGroupingSetOrderByGroupingResolvesHiddenColumnWithStar(t *testing.T) {
	mock := NewMockOptimizer(false)

	starPlan, err := runOneStmt(mock, t,
		"select *, count(*) from select_test.bind_select group by a, b, c with rollup order by grouping(a)")
	require.NoError(t, err)
	starSort := firstSortColPos(t, starPlan)

	// Without '*' the visible list is [a, b, c, count(*)] and the hidden
	// grouping(a) column lands right after it. With '*' the visible list is the
	// same width, so the hidden column position must be identical.
	explicitPlan, err := runOneStmt(mock, t,
		"select a, b, c, count(*) from select_test.bind_select group by a, b, c with rollup order by grouping(a)")
	require.NoError(t, err)
	explicitSort := firstSortColPos(t, explicitPlan)

	require.Equal(t, explicitSort, starSort,
		"grouping(a) must resolve to the same hidden column with and without '*'")
	// The hidden grouping column sits past the 4 visible columns (0-based >= 4).
	require.GreaterOrEqual(t, starSort, int32(4))
}

// firstSortColPos returns the ColPos of the first ORDER BY key of the first SORT
// node in the plan, failing the test if the key is not a plain column reference.
func firstSortColPos(t *testing.T, p *Plan) int32 {
	for _, n := range p.GetQuery().Nodes {
		if n.NodeType == plan.Node_SORT {
			require.NotEmpty(t, n.OrderBy)
			col := n.OrderBy[0].Expr.GetCol()
			require.NotNil(t, col, "first sort key is not a column reference")
			return col.ColPos
		}
	}
	t.Fatal("no SORT node in plan")
	return -1
}

// TestGroupingSetDistinctOrderByStarExpansion verifies that on the DISTINCT
// grouping-set path a grouping() ORDER BY key matching a visible select item
// resolves to that item's star-expanded position, not its raw AST index.
// bind_select has columns (a, b, c), so `*, grouping(a)` yields 4 visible
// columns and grouping(a) must sort by 0-based ColPos 3 — the same position as
// in the explicit-column spelling.
func TestGroupingSetDistinctOrderByStarExpansion(t *testing.T) {
	mock := NewMockOptimizer(false)

	starPlan, err := runOneStmt(mock, t,
		"select distinct *, grouping(a) as ga from select_test.bind_select group by a, b, c with rollup order by grouping(a)")
	require.NoError(t, err)
	starSort := firstSortColPos(t, starPlan)

	explicitPlan, err := runOneStmt(mock, t,
		"select distinct a, b, c, grouping(a) as ga from select_test.bind_select group by a, b, c with rollup order by grouping(a)")
	require.NoError(t, err)
	explicitSort := firstSortColPos(t, explicitPlan)

	require.Equal(t, explicitSort, starSort,
		"DISTINCT grouping(a) must resolve to the same visible column with and without '*'")
	require.Equal(t, int32(3), starSort)
}

// TestGroupingSetDistinctOrderByAliasShadowing verifies clause-correct alias
// semantics when matching a DISTINCT ORDER BY expression against the visible
// select list. Nested names prefer source columns over aliases, matching the
// ordinary distinctOrderBinder.
func TestGroupingSetDistinctOrderByAliasShadowing(t *testing.T) {
	mock := NewMockOptimizer(false)

	p, err := runOneStmt(mock, t,
		"select distinct a as b, grouping(a) + b from select_test.bind_select group by a, b with rollup order by grouping(a) + b")
	require.NoError(t, err)
	require.Equal(t, int32(1), firstSortColPos(t, p))

	// Sanity: without shadowing the same shape must still be accepted, sorting
	// by the matched visible column (0-based ColPos 1).
	p, err = runOneStmt(mock, t,
		"select distinct a, grouping(a) + b from select_test.bind_select group by a, b with rollup order by grouping(a) + b")
	require.NoError(t, err)
	require.Equal(t, int32(1), firstSortColPos(t, p))
}

func TestGroupingSetDistinctOrderAliasResolutionParity(t *testing.T) {
	mock := NewMockOptimizer(true)

	_, err := runOneStmt(mock, t,
		"select distinct grouping(a), abs(b) as b from select_test.bind_select "+
			"group by a, b with rollup order by grouping(a) + b")
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")

	_, err = runOneStmt(mock, t,
		"select distinct grouping(a), abs(b) as x, -abs(b) as x from select_test.bind_select "+
			"group by a, b with rollup order by grouping(a) + x")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Column 'x' in order clause is ambiguous")
}

// TestGroupingSetDistinctOrderByBetweenStars verifies that a DISTINCT ORDER BY
// grouping() key matching a visible item that sits BETWEEN two star expansions
// (t1.*, grouping(a), t2.*) resolves through the bound visible projection.
// t1 (bind_select) expands to 3 columns (a, b, c), so grouping(a) as ga lands
// at 0-based ColPos 3.
func TestGroupingSetDistinctOrderByBetweenStars(t *testing.T) {
	mock := NewMockOptimizer(false)

	p, err := runOneStmt(mock, t,
		"select distinct t1.*, grouping(a) as ga, t2.* from select_test.bind_select as t1, nation as t2 group by a, b, c, n_nationkey, n_name, n_regionkey, n_comment with rollup order by grouping(a)")
	require.NoError(t, err)
	require.Equal(t, int32(3), firstSortColPos(t, p))
}

func TestGroupingSetDistinctOrderByBoundIdentity(t *testing.T) {
	mock := NewMockOptimizer(false)

	// The unqualified b in ORDER BY resolves unambiguously to t1.b and therefore
	// matches the selected bound expression grouping(a) + t1.b.
	p, err := runOneStmt(mock, t,
		"select distinct grouping(a) + t1.b from select_test.bind_select as t1 group by t1.a, t1.b with rollup order by grouping(a) + b")
	require.NoError(t, err)
	require.Equal(t, int32(0), firstSortColPos(t, p))

	// An unqualified GROUPING argument is ambiguous across self-join inputs and
	// must fail instead of being text-matched to either visible grouping bit.
	_, err = runOneStmt(mock, t,
		"select distinct grouping(a) from select_test.bind_select as t1, select_test.bind_select as t2 group by t1.a, t2.a with rollup order by grouping(a)")
	require.Error(t, err)
	require.Contains(t, err.Error(), "ambiguous")
}

func TestQualifyBoundGroupingOrderExprPreservesRelationIdentity(t *testing.T) {
	_, bindCtx := genBuilderAndCtx()
	t1 := bindCtx.bindings[0]
	t1.table = "t1"
	t1.tag = 1
	t2 := *t1
	t2.table = "t2"
	t2.tag = 2
	bindCtx.bindings = []*Binding{t1, &t2}
	bindCtx.bindingByTable = map[string]*Binding{"t1": t1, "t2": &t2}
	bindCtx.bindingByTag = map[int32]*Binding{1: t1, 2: &t2}
	bindCtx.bindingByCol = map[string]*Binding{}

	makeGrouping := func(table string) tree.Expr {
		stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select grouping(a)", 1)
		require.NoError(t, err)
		expr := stmts[0].(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
		funcExpr := expr.(*tree.FuncExpr)
		funcExpr.Exprs[0] = tree.NewUnresolvedName(tree.NewCStr(table, 0), tree.NewCStr("a", 0))
		return funcExpr
	}

	t1Expr, err := qualifyBoundGroupingOrderExpr(bindCtx, makeGrouping("t1"))
	require.NoError(t, err)
	t2Expr, err := qualifyBoundGroupingOrderExpr(bindCtx, makeGrouping("t2"))
	require.NoError(t, err)
	require.NotEqual(t, tree.String(t1Expr, dialect.MYSQL), tree.String(t2Expr, dialect.MYSQL))
	require.Equal(t, "grouping(t1.a)", tree.String(t1Expr, dialect.MYSQL))
	require.Equal(t, "grouping(t2.a)", tree.String(t2Expr, dialect.MYSQL))
}

func hasNodeType(p *Plan, nt plan.Node_NodeType) bool {
	for _, n := range p.GetQuery().Nodes {
		if n.NodeType == nt {
			return true
		}
	}
	return false
}

// hasAggAboveUnionAll reports whether an AGG node was appended after the last
// UNION ALL, i.e. a whole-result de-duplication step sits above the grouping-set
// union chain (the DISTINCT node is rewritten to AGG). Nodes are in append order,
// with the union built before any top-level DISTINCT.
func hasAggAboveUnionAll(p *Plan) bool {
	nodes := p.GetQuery().Nodes
	lastUnion := -1
	for i, n := range nodes {
		if n.NodeType == plan.Node_UNION_ALL {
			lastUnion = i
		}
	}
	if lastUnion < 0 {
		return false
	}
	for _, n := range nodes[lastUnion+1:] {
		if n.NodeType == plan.Node_AGG {
			return true
		}
	}
	return false
}

// TestGroupingSetDistinctGlobalDedup verifies that SELECT DISTINCT over a
// grouping-set (ROLLUP) expansion de-duplicates the whole result: the branches
// are stitched with UNION ALL (so every ROLLUP super-aggregate / grand-total row
// survives) and a single DISTINCT step (rewritten to AGG) sits above the union.
// The non-distinct form has no such de-dup step.
func TestGroupingSetDistinctGlobalDedup(t *testing.T) {
	mock := NewMockOptimizer(false)

	distinctPlan, err := runOneStmt(mock, t,
		"select distinct a, grouping(a) as ga from select_test.bind_select group by a, b with rollup")
	require.NoError(t, err)
	require.True(t, hasNodeType(distinctPlan, plan.Node_UNION_ALL),
		"DISTINCT grouping-set must keep UNION ALL so ROLLUP rows survive")
	require.True(t, hasAggAboveUnionAll(distinctPlan),
		"DISTINCT grouping-set must de-duplicate the whole result above the union")

	allPlan, err := runOneStmt(mock, t,
		"select a, grouping(a) as ga from select_test.bind_select group by a, b with rollup")
	require.NoError(t, err)
	require.True(t, hasNodeType(allPlan, plan.Node_UNION_ALL),
		"non-distinct grouping-set keeps UNION ALL")
	require.False(t, hasAggAboveUnionAll(allPlan),
		"non-distinct grouping-set has no whole-result de-dup above the union")
}

func groupingSetUnionLeaves(nodes []*plan.Node, nodeID int32) []int32 {
	node := nodes[nodeID]
	if node.NodeType != plan.Node_UNION_ALL {
		return []int32{nodeID}
	}
	leaves := groupingSetUnionLeaves(nodes, node.Children[0])
	return append(leaves, groupingSetUnionLeaves(nodes, node.Children[1])...)
}

func countAggInSingleChildBranch(nodes []*plan.Node, nodeID int32) int {
	count := 0
	for {
		node := nodes[nodeID]
		if node.NodeType == plan.Node_AGG {
			count++
		}
		if len(node.Children) != 1 {
			return count
		}
		nodeID = node.Children[0]
	}
}

func TestGroupingSetDistinctKeepsBranchDedup(t *testing.T) {
	mock := NewMockOptimizer(false)
	for _, test := range []struct {
		name       string
		groupBy    string
		wantLeaves int
	}{
		{name: "rollup", groupBy: "a, b, c with rollup", wantLeaves: 4},
		{name: "cube", groupBy: "cube(a, b, c)", wantLeaves: 8},
		{name: "grouping sets", groupBy: "grouping sets ((a, b), (a), ())", wantLeaves: 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			p, err := runOneStmt(mock, t,
				"select distinct 1 from select_test.bind_select group by "+test.groupBy)
			require.NoError(t, err)
			require.True(t, hasAggAboveUnionAll(p),
				"global DISTINCT must remain above the grouping-set union")

			nodes := p.GetQuery().Nodes
			lastUnion := int32(-1)
			for i, node := range nodes {
				if node.NodeType == plan.Node_UNION_ALL {
					lastUnion = int32(i)
				}
			}
			require.NotEqual(t, int32(-1), lastUnion)

			leaves := groupingSetUnionLeaves(nodes, lastUnion)
			require.Len(t, leaves, test.wantLeaves)
			for _, leaf := range leaves {
				require.GreaterOrEqual(t, countAggInSingleChildBranch(nodes, leaf), 2,
					"each branch must keep grouping aggregation and local DISTINCT")
			}
		})
	}
}

func TestGroupingSetDistinctMaterializesVolatileProjectionOnce(t *testing.T) {
	mock := NewMockOptimizer(false)
	tests := []struct {
		name         string
		groupBy      string
		wantNextvals int
	}{
		{name: "rollup", groupBy: "a with rollup", wantNextvals: 2},
		{name: "cube", groupBy: "cube(a, b)", wantNextvals: 4},
		{name: "grouping sets", groupBy: "grouping sets ((a, b), (a), ())", wantNextvals: 3},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p, err := runOneStmt(mock, t,
				"select distinct nextval('grouping_distinct_seq') "+
					"from select_test.bind_select group by "+test.groupBy)
			require.NoError(t, err)

			nextvals := 0
			var countNextvals func(*plan.Expr)
			countNextvals = func(expr *plan.Expr) {
				if expr == nil {
					return
				}
				if fn := expr.GetF(); fn != nil {
					if fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "nextval") {
						nextvals++
					}
					for _, arg := range fn.Args {
						countNextvals(arg)
					}
				}
			}
			for _, node := range p.GetQuery().Nodes {
				for _, project := range node.ProjectList {
					countNextvals(project)
				}
			}
			require.Equal(t, test.wantNextvals, nextvals)
		})
	}
}

func TestGroupingSetDistinctOrderByHiddenKeyAfterDedup(t *testing.T) {
	mock := NewMockOptimizer(true)

	p, err := runOneStmt(mock, t,
		"select distinct a from select_test.bind_select group by a, b with rollup order by rand()")
	require.NoError(t, err)

	nodes := p.GetQuery().Nodes
	lastUnion := -1
	for i, node := range nodes {
		if node.NodeType == plan.Node_UNION_ALL {
			lastUnion = i
		}
	}
	require.NotEqual(t, -1, lastUnion)

	distinctGroup := -1
	for i := lastUnion + 1; i < len(nodes); i++ {
		if nodes[i].NodeType == plan.Node_AGG {
			distinctGroup = i
			break
		}
	}
	require.NotEqual(t, -1, distinctGroup)
	require.Len(t, nodes[distinctGroup].GroupBy, 1,
		"the hidden random order key must not enter the visible DISTINCT tuple")

	hasOrderProject := false
	for i := distinctGroup + 1; i < len(nodes); i++ {
		if nodes[i].NodeType == plan.Node_PROJECT && len(nodes[i].ProjectList) == 2 {
			hasOrderProject = true
			break
		}
	}
	require.True(t, hasOrderProject, "the hidden random key must be projected after DISTINCT")
}

func TestGroupingSetDistinctDerivedGroupingOrder(t *testing.T) {
	mock := NewMockOptimizer(true)
	for _, testCase := range []struct {
		name    string
		groupBy string
	}{
		{name: "rollup", groupBy: "a, b with rollup"},
		{name: "cube", groupBy: "cube(a, b)"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			p, err := runOneStmt(mock, t,
				"select distinct grouping(a) as ga, b from select_test.bind_select "+
					"group by "+testCase.groupBy+" order by grouping(a) + cast(b as int)")
			require.NoError(t, err)
			require.True(t, hasAggAboveUnionAll(p))
		})
	}

	_, err := runOneStmt(mock, t,
		"select distinct b from select_test.bind_select group by a, b with rollup order by grouping(a) + b")
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
}

func TestGroupingSetDistinctListGroupingOrder(t *testing.T) {
	mock := NewMockOptimizer(true)
	for _, testCase := range []struct {
		name    string
		groupBy string
		orderBy string
	}{
		{
			name:    "rollup in",
			groupBy: "a, b with rollup",
			orderBy: "grouping(a) + (b in (1, 2))",
		},
		{
			name:    "rollup not in",
			groupBy: "a, b with rollup",
			orderBy: "grouping(a) + (b not in (1, 2))",
		},
		{
			name:    "cube",
			groupBy: "cube(a, b)",
			orderBy: "grouping(a) + (b in (1, 2))",
		},
		{
			name:    "grouping sets",
			groupBy: "grouping sets ((a, b), (a), ())",
			orderBy: "grouping(a) + (b in (1, 2))",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			p, err := runOneStmt(mock, t,
				"select distinct grouping(a), b from select_test.bind_select "+
					"group by "+testCase.groupBy+" order by "+testCase.orderBy)
			require.NoError(t, err)
			require.True(t, hasAggAboveUnionAll(p))
		})
	}

	_, err := runOneStmt(mock, t,
		"select distinct grouping(a), b from select_test.bind_select "+
			"group by a, b with rollup order by grouping(a) + (b in (a, 2))")
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
}

func TestRemapGroupingSetDistinctOrderExprList(t *testing.T) {
	builder, branchCtx := genBuilderAndCtx()
	unionCtx := NewBindContext(builder, nil)
	unionCtx.projectTag = builder.GenNewBindTag()

	intType := plan.Type{Id: int32(types.T_int64)}
	selected := GetColExpr(intType, 1, 1)
	unionCtx.projects = []*plan.Expr{DeepCopyExpr(selected)}
	selectedKey, err := projectExprKey(selected)
	require.NoError(t, err)
	branchCtx.projectByExpr[selectedKey] = 0

	listExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_tuple)},
		Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			DeepCopyExpr(selected),
			makePlan2Int64ConstExprWithType(2),
		}}},
	}
	remapped, err := remapGroupingSetDistinctOrderExpr(
		context.Background(), listExpr, branchCtx, unionCtx, 1, true)
	require.NoError(t, err)
	require.Equal(t, unionCtx.projectTag, remapped.GetList().List[0].GetCol().RelPos)
	require.Equal(t, int32(0), remapped.GetList().List[0].GetCol().ColPos)
	require.NotSame(t, listExpr, remapped)

	vectorExpr := &plan.Expr{
		Typ:  intType,
		Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: 2}},
	}
	remappedVector, err := remapGroupingSetDistinctOrderExpr(
		context.Background(), vectorExpr, branchCtx, unionCtx, 1, false)
	require.NoError(t, err)
	require.NotSame(t, vectorExpr, remappedVector)

	unselectedList := DeepCopyExpr(listExpr)
	unselectedList.GetList().List[0] = GetColExpr(intType, 1, 0)
	_, err = remapGroupingSetDistinctOrderExpr(
		context.Background(), unselectedList, branchCtx, unionCtx, 1, false)
	require.Error(t, err)

	nilList := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_tuple)},
		Expr: &plan.Expr_List{},
	}
	_, err = remapGroupingSetDistinctOrderExpr(
		context.Background(), nilList, branchCtx, unionCtx, 1, false)
	require.Error(t, err)
}

func TestGroupingSetDistinctOrderProjectionBoundaries(t *testing.T) {
	mock := NewMockOptimizer(true)

	_, err := runOneStmt(mock, t,
		"select distinct grouping(a) + b from select_test.bind_select "+
			"group by a, b with rollup order by (grouping(a) + b) + 1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")

	p, err := runOneStmt(mock, t,
		"select distinct grouping(a), abs(b) as x from select_test.bind_select "+
			"group by a, b with rollup order by grouping(a) + x")
	require.NoError(t, err)
	require.True(t, hasAggAboveUnionAll(p))

	_, err = runOneStmt(mock, t,
		"select distinct grouping(a), abs(b) from select_test.bind_select "+
			"group by a, b with rollup order by grouping(a) + abs(b)")
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")

	_, err = runOneStmt(mock, t,
		"select distinct grouping(a), abs(b) as x from select_test.bind_select "+
			"group by a, b with rollup order by grouping(a) + abs(b) + x")
	require.Error(t, err)
	require.Contains(t, err.Error(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
}

func TestGroupingSetDistinctOrderAliasIdentity(t *testing.T) {
	mock := NewMockOptimizer(true)
	queries := []string{
		"select distinct grouping(a), abs(b) as x, abs(b) as y " +
			"from select_test.bind_select group by a, b with rollup order by grouping(a) + y",
		"select distinct grouping(a), abs(b) as x " +
			"from select_test.bind_select group by a, b with rollup order by grouping(a) + nullif(x, 0)",
		"select distinct grouping(a), abs(b) as x " +
			"from select_test.bind_select group by a, b with rollup " +
			"order by grouping(a) + ((x, x + 1) in ((1, 2), (2, 3)))",
	}
	for _, query := range queries {
		p, err := runOneStmt(mock, t, query)
		require.NoError(t, err, query)
		require.True(t, hasAggAboveUnionAll(p), query)
	}
}

func TestGroupingSetDistinctOrderKeepsNestedVolatileCall(t *testing.T) {
	mock := NewMockOptimizer(true)
	p, err := runOneStmt(mock, t,
		"select distinct grouping(a), rand() as r from select_test.bind_select "+
			"group by a, b with rollup order by grouping(a) + rand()")
	require.NoError(t, err)

	containsRand := func(expr *plan.Expr) bool {
		var visit func(*plan.Expr) bool
		visit = func(current *plan.Expr) bool {
			if current == nil {
				return false
			}
			if fn := current.GetF(); fn != nil {
				if fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "rand") {
					return true
				}
				for _, arg := range fn.Args {
					if visit(arg) {
						return true
					}
				}
			}
			return false
		}
		return visit(expr)
	}

	foundOrderProjection := false
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType != plan.Node_PROJECT || len(node.ProjectList) != 3 {
			continue
		}
		if containsRand(node.ProjectList[2]) {
			foundOrderProjection = true
			require.Nil(t, node.ProjectList[2].GetCol(),
				"the nested volatile call must not reuse the RAND select output")
			break
		}
	}
	require.True(t, foundOrderProjection)
}

func TestGroupingSetDistinctVectorProjects(t *testing.T) {
	for _, typ := range []types.T{
		types.T_array_float32,
		types.T_array_float64,
		types.T_array_bf16,
		types.T_array_float16,
		types.T_array_int8,
		types.T_array_uint8,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			mock := NewMockOptimizer(true)
			vectorCol := mock.ctxt.tables["bind_select"].Cols[0]
			vectorCol.Name = "v"
			vectorCol.OriginName = "v"
			vectorCol.Typ = plan.Type{Id: int32(typ), Width: 3}
			for _, groupBy := range []string{"v with rollup", "cube(v)"} {
				_, err := runOneStmt(mock, t,
					"select distinct v from select_test.bind_select group by "+groupBy)
				require.NoError(t, err)
			}
		})
	}
}

func TestGroupingSetDistinctBinaryProjects(t *testing.T) {
	for _, typ := range []types.T{types.T_binary, types.T_varbinary} {
		t.Run(typ.String(), func(t *testing.T) {
			mock := NewMockOptimizer(true)
			binaryCol := mock.ctxt.tables["bind_select"].Cols[0]
			binaryCol.Name = "v"
			binaryCol.OriginName = "v"
			binaryCol.Typ = plan.Type{Id: int32(typ), Width: 8}

			p, err := runOneStmt(mock, t,
				"select distinct v from select_test.bind_select group by v with rollup")
			require.NoError(t, err)

			foundNormalization := false
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 ||
					p.GetQuery().Nodes[node.Children[0]].NodeType != plan.Node_UNION_ALL {
					continue
				}
				foundNormalization = true
				require.NotEmpty(t, node.ProjectList)
				require.Equal(t, int32(typ), node.ProjectList[0].Typ.Id)
				require.Equal(t, int32(8), node.ProjectList[0].Typ.Width)
			}
			require.True(t, foundNormalization)
		})
	}
}

func TestIffVectorCommonType(t *testing.T) {
	mock := NewMockOptimizer(true)
	for _, query := range []string{
		"select if(false, cast('[0,0]' as vecf32(2)), cast('[1.0000000001,2]' as vecf64(2)))",
		"select if(false, cast('[1.0000000001,2]' as vecf64(2)), cast('[0,0]' as vecf32(2)))",
	} {
		p, err := runOneStmt(mock, t, query)
		require.NoError(t, err)
		root := p.GetQuery().Nodes[p.GetQuery().Steps[0]]
		require.Equal(t, int32(types.T_array_float64), root.ProjectList[0].Typ.Id)
		require.Equal(t, int32(2), root.ProjectList[0].Typ.Width)
	}

	_, err := runOneStmt(mock, t,
		"select if(false, cast('[1,2]' as vecf32(2)), cast('[3,4,5]' as vecf32(3)))")
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid argument function if")

	vectorTypes := []struct {
		name    string
		literal string
	}{
		{name: "vecf32", literal: "[1,2]"},
		{name: "vecf64", literal: "[1.0000000001,2]"},
		{name: "vecbf16", literal: "[1,2]"},
		{name: "vecf16", literal: "[1,2]"},
		{name: "vecint8", literal: "[-128,127]"},
		{name: "vecuint8", literal: "[0,255]"},
	}
	for i := 0; i < len(vectorTypes); i++ {
		for j := i + 1; j < len(vectorTypes); j++ {
			for _, branches := range [][2]int{{i, j}, {j, i}} {
				left, right := vectorTypes[branches[0]], vectorTypes[branches[1]]
				p, err := runOneStmt(mock, t,
					fmt.Sprintf("select if(false, cast('%s' as %s(2)), cast('%s' as %s(2)))",
						left.literal, left.name, right.literal, right.name))
				if (left.name == "vecf32" && right.name == "vecf64") ||
					(left.name == "vecf64" && right.name == "vecf32") {
					require.NoError(t, err)
					root := p.GetQuery().Nodes[p.GetQuery().Steps[0]]
					require.Equal(t, int32(types.T_array_float64), root.ProjectList[0].Typ.Id)
					continue
				}
				require.Error(t, err)
				require.Contains(t, err.Error(), "invalid argument function if")
			}
		}
	}
}

func TestNormalizeGroupingSetDistinctProjectsTypedNull(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	for _, typ := range []types.T{
		types.T_int64,
		types.T_varchar,
		types.T_binary,
		types.T_varbinary,
		types.T_decimal128,
		types.T_date,
		types.T_uuid,
		types.T_array_float32,
		types.T_array_float64,
		types.T_array_bf16,
		types.T_array_float16,
		types.T_array_int8,
		types.T_array_uint8,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			project := GetColExpr(
				plan.Type{Id: int32(typ), NotNullable: false},
				bindCtx.projectTag,
				0,
			)
			normalized, err := normalizeGroupingSetDistinctProjects(
				builder.GetContext(),
				[]*plan.Expr{project},
				[]*plan.Expr{project},
			)
			require.NoError(t, err)
			require.Len(t, normalized, 1)

			ifExpr := normalized[0].GetF()
			require.NotNil(t, ifExpr)
			require.Equal(t, "if", ifExpr.Func.ObjName)
			require.Len(t, ifExpr.Args, 3)
			nullLiteral := ifExpr.Args[1].GetLit()
			require.NotNil(t, nullLiteral)
			require.True(t, nullLiteral.Isnull)
			require.Equal(t, int32(typ), ifExpr.Args[1].Typ.Id)
			require.Equal(t, int32(typ), normalized[0].Typ.Id)
		})
	}

	mock := NewMockOptimizer(true)
	_, err := runOneStmt(mock, t,
		"select distinct snapshot_id from mo_catalog.mo_snapshots group by snapshot_id with rollup")
	require.NoError(t, err, "UUID grouping-set DISTINCT must build without an ANY-to-UUID cast")
}

func TestGroupConcatOrderByDistinctParameters(t *testing.T) {
	ctx := NewMockOptimizer(true).CurrentContext()
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL,
		"select group_concat(concat(n_name, ?)) from nation order by hex(group_concat(concat(n_name, ?)))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, true)
	require.NoError(t, err)
	require.EqualValues(t, 2, p.GetQuery().WarningExpressionCount)
}

func TestGroupConcatOrderByDoesNotReuseStructurallyDifferentExpression(t *testing.T) {
	logicPlan, err := runOneStmt(
		NewMockOptimizer(true),
		t,
		"select n_regionkey, group_concat(n_name), (n_regionkey <=> 0) or (n_regionkey = 1) as projected_flag "+
			"from nation group by n_regionkey order by n_regionkey <=> (0 or (n_regionkey = 1)), n_regionkey desc limit 1",
	)
	require.NoError(t, err)

	sortNodes := collectReachableSortNodes(logicPlan.GetQuery())
	require.Len(t, sortNodes, 1)
	require.NotNil(t, sortNodes[0].OrderBy[0].Expr.GetF())
	// The Boolean projection is select slot 2. The distinct ORDER BY tree must
	// remain a bound expression instead of reusing that projection slot, so the
	// second key cannot decide a tied first key under LIMIT.
}

func TestGroupConcatOrderByParenthesizedAliasIdentity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sql       string
		wantCalls int
		wantSlot  int32
	}{
		{
			name: "plain alias binds second projection",
			sql: "select group_concat(if(rand() < 0.5, 'a', 'b')) as gc_a, " +
				"group_concat(if(rand() < 0.5, 'a', 'b')) as gc_b from nation group by n_regionkey order by gc_b",
			wantCalls: 2,
			wantSlot:  1,
		},
		{
			name: "parenthesized alias preserves second projection",
			sql: "select group_concat(if(rand() < 0.5, 'a', 'b')) as gc_a, " +
				"group_concat(if(rand() < 0.5, 'a', 'b')) as gc_b from nation group by n_regionkey order by (gc_b)",
			wantCalls: 2,
			wantSlot:  1,
		},
		{
			name: "nested parenthesized alias preserves second wrapped projection",
			sql: "select hex(group_concat(if(rand() < 0.5, 'a', 'b'))) as gc_a, " +
				"hex(group_concat(if(rand() < 0.5, 'a', 'b'))) as gc_b from nation group by n_regionkey order by ((gc_b))",
			wantCalls: 2,
			wantSlot:  1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.EqualValues(t, tc.wantCalls, query.WarningExpressionCount)

			var calls int
			for _, node := range query.Nodes {
				for _, agg := range node.AggList {
					if agg.GetF().GetFunc().GetObjName() == NameGroupConcat {
						calls++
					}
				}
			}
			require.Equal(t, tc.wantCalls, calls)

			sortNodes := collectReachableSortNodes(query)
			require.Len(t, sortNodes, 1)
			col := sortNodes[0].OrderBy[0].Expr.GetCol()
			require.NotNil(t, col)
			require.Equal(t, tc.wantSlot, col.ColPos)
		})
	}

	// Wrapped alias reference HEX(gc_b) must bind gc_b's aggregate slot (1),
	// not fall back to an independent sibling HEX(GROUP_CONCAT(...)) projection (2).
	wrappedPlan, err := runOneStmt(
		NewMockOptimizer(true),
		t,
		"select group_concat(if(rand() < 0.5, 'a', 'b')) as gc_a, "+
			"group_concat(if(rand() < 0.5, 'a', 'b')) as gc_b, "+
			"hex(group_concat(if(rand() < 0.5, 'a', 'b'))) as h_c "+
			"from nation group by n_regionkey order by hex(gc_b)",
	)
	require.NoError(t, err)
	query := wrappedPlan.GetQuery()
	require.EqualValues(t, 3, query.WarningExpressionCount)
	sortNodes := collectReachableSortNodes(query)
	require.Len(t, sortNodes, 1)
	// Sort key must evaluate hex(...) on gc_b's slot (1), not reference
	// projection slot 2 (h_c).
	fn := sortNodes[0].OrderBy[0].Expr.GetF()
	require.NotNil(t, fn)
	require.Equal(t, "hex", fn.Func.ObjName)
	require.Len(t, fn.Args, 1)
	arg := fn.Args[0]
	for arg.GetF() != nil && arg.GetF().Func.ObjName == "cast" && len(arg.GetF().Args) > 0 {
		arg = arg.GetF().Args[0]
	}
	require.NotNil(t, arg.GetCol())
	require.Equal(t, int32(1), arg.GetCol().ColPos)
}

func TestGroupConcatRollupOrderByAliasPreservesAggregateSlot(t *testing.T) {
	countBranchGroupConcats := func(query *plan.Query) (branches int, perBranch []int) {
		for _, node := range query.Nodes {
			if node.NodeType != plan.Node_AGG {
				continue
			}
			var calls int
			for _, agg := range node.AggList {
				if agg.GetF().GetFunc().GetObjName() == NameGroupConcat {
					calls++
				}
			}
			branches++
			perBranch = append(perBranch, calls)
		}
		return branches, perBranch
	}

	const siblings = "select n_regionkey, group_concat(n_name) as g, hex(group_concat(n_name)) as h " +
		"from nation group by n_regionkey with rollup order by "
	for _, tc := range []struct {
		name              string
		sql               string
		wantPerBranch     int
		wantWarningCount  uint32
		wantHiddenAggSlot int32
		wantVisibleSlot   int32
	}{
		{
			name:              "wrapped alias must not reuse a structurally identical sibling",
			sql:               siblings + "hex(g)",
			wantPerBranch:     2,
			wantWarningCount:  4,
			wantHiddenAggSlot: 0,
		},
		{
			name: "parenthesized second alias keeps its own volatile call",
			sql: "select n_regionkey, group_concat(rand()) as g1, group_concat(rand()) as g2, " +
				"length(group_concat(rand())) as h from nation group by n_regionkey with rollup order by length((g2))",
			wantPerBranch:     3,
			wantWarningCount:  6,
			wantHiddenAggSlot: 1,
		},
		{
			name:              "direct sibling is visible",
			sql:               siblings + "h",
			wantPerBranch:     2,
			wantWarningCount:  4,
			wantHiddenAggSlot: -1,
			wantVisibleSlot:   2,
		},
		{
			name: "control grouping plus alias order",
			sql: "select n_regionkey, group_concat(n_name) as g from nation " +
				"group by n_regionkey with rollup order by grouping(n_regionkey), g",
			wantPerBranch:     1,
			wantWarningCount:  2,
			wantHiddenAggSlot: -1,
		},
		{
			name: "grouping plus length of alias reuses single aggregate slot",
			sql: "select n_regionkey, group_concat(n_name) as g from nation " +
				"group by n_regionkey with rollup order by grouping(n_regionkey) + length(g)",
			wantPerBranch:     1,
			wantWarningCount:  2,
			wantHiddenAggSlot: 0,
		},
		{
			name: "two identical aliases keep independent slots and bind named alias",
			sql: "select n_regionkey, group_concat(n_name) as g1, group_concat(n_name) as g2 from nation " +
				"group by n_regionkey with rollup order by grouping(n_regionkey) + length(g2)",
			wantPerBranch:     2,
			wantWarningCount:  4,
			wantHiddenAggSlot: 1,
		},
		{
			name: "unaliased group_concat in rollup order remains independent",
			sql: "select n_regionkey, group_concat(n_name) as g from nation " +
				"group by n_regionkey with rollup order by grouping(n_regionkey) + length(group_concat(n_name))",
			wantPerBranch:     2,
			wantWarningCount:  4,
			wantHiddenAggSlot: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.EqualValues(t, tc.wantWarningCount, query.WarningExpressionCount)

			branches, perBranch := countBranchGroupConcats(query)
			require.Equal(t, 2, branches)
			for _, calls := range perBranch {
				require.Equal(t, tc.wantPerBranch, calls)
			}

			if tc.wantVisibleSlot > 0 {
				sorts := collectReachableSortNodes(query)
				require.Len(t, sorts, 1)
				require.Len(t, sorts[0].OrderBy, 1)
				col := sorts[0].OrderBy[0].Expr.GetCol()
				require.NotNil(t, col)
				require.Equal(t, tc.wantVisibleSlot, col.ColPos)
			}
			if tc.wantHiddenAggSlot >= 0 {
				var checked int
				for _, node := range query.Nodes {
					if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
						continue
					}
					child := query.Nodes[node.Children[0]]
					if child.NodeType != plan.Node_AGG {
						continue
					}
					// After remap, Node_PROJECT reads its single Node_AGG child at RelPos 0
					// with GroupBy columns at [0..len(GroupBy)) and AggList starting at len(GroupBy).
					aggOffset := int32(len(child.GroupBy))
					hidden := node.ProjectList[len(node.ProjectList)-1]
					// Inspect the aggregate referenced by the hidden sort expression.
					var foundSlot int32 = -1
					var walk func(*plan.Expr)
					walk = func(e *plan.Expr) {
						if e == nil {
							return
						}
						if col := e.GetCol(); col != nil && col.RelPos == 0 && col.ColPos >= aggOffset {
							foundSlot = col.ColPos - aggOffset
							return
						}
						if fn := e.GetF(); fn != nil {
							for _, a := range fn.Args {
								walk(a)
							}
						}
					}
					walk(hidden)
					require.Equal(t, tc.wantHiddenAggSlot, foundSlot)
					checked++
				}
				require.Equal(t, 2, checked)
			}
		})
	}
}

func TestGroupConcatRollupExactWrappedAliasIdentity(t *testing.T) {
	cases := []struct {
		name      string
		groupBy   string
		orderBy   string
		wantSlots []int32
	}{
		{name: "wrapped alias uses hidden branch key", groupBy: "GROUP BY k WITH ROLLUP", orderBy: "HEX(g)", wantSlots: []int32{3}},
		{name: "visible h alias control", groupBy: "GROUP BY k WITH ROLLUP", orderBy: "h", wantSlots: []int32{2}},
		{name: "visible g alias control", groupBy: "GROUP BY k WITH ROLLUP", orderBy: "g", wantSlots: []int32{1}},
		{name: "wrapped alias followed by visible h", groupBy: "GROUP BY k WITH ROLLUP", orderBy: "HEX(g), h", wantSlots: []int32{3, 2}},
		{name: "fresh unaliased call reuses visible h", groupBy: "GROUP BY k WITH ROLLUP", orderBy: "HEX(GROUP_CONCAT(v))", wantSlots: []int32{2}},
		{name: "grouping sets share hidden key path", groupBy: "GROUP BY GROUPING SETS ((k), ())", orderBy: "HEX(g)", wantSlots: []int32{3}},
		{name: "cube shares hidden key path", groupBy: "GROUP BY CUBE(k)", orderBy: "HEX(g)", wantSlots: []int32{3}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT k, GROUP_CONCAT(v) AS g, HEX(GROUP_CONCAT(v)) AS h "+
					"FROM t "+tc.groupBy+" ORDER BY "+tc.orderBy)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.Equal(t, []string{"k", "g", "h"}, query.Headings)
			// Two visible GROUP_CONCAT calls execute in each ROLLUP branch. A
			// hidden HEX(g) key must reuse g rather than add a third call and
			// duplicate warning 1260.
			require.EqualValues(t, 4, query.WarningExpressionCount)
			var branches int
			for _, node := range query.Nodes {
				if node.NodeType != plan.Node_AGG {
					continue
				}
				branches++
				calls := 0
				for _, agg := range node.AggList {
					if agg.GetF().GetFunc().GetObjName() == NameGroupConcat {
						calls++
					}
				}
				require.Equal(t, 2, calls)
			}
			require.Equal(t, 2, branches)

			sortNodes := collectReachableSortNodes(query)
			require.Len(t, sortNodes, 1)
			var gotSlots []int32
			for _, order := range sortNodes[0].OrderBy {
				col := order.Expr.GetCol()
				require.NotNil(t, col)
				gotSlots = append(gotSlots, col.ColPos)
			}
			require.Equal(t, tc.wantSlots, gotSlots)
		})
	}
}

func newGroupConcatGroupingSetOptimizer() *MockOptimizer {
	mock := NewMockOptimizer(true)
	mock.ctxt.tables["t"] = &TableDef{
		TblId:     9001,
		Name:      "t",
		TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{
			{Name: "k", ColId: 0, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}},
			{Name: "v", ColId: 1, Typ: plan.Type{Id: int32(types.T_varchar), Width: 25}},
		},
	}
	mock.ctxt.objects["t"] = &ObjectRef{Obj: 9001, ObjName: "t", SchemaName: "tpch"}
	return mock
}

func TestGroupConcatGroupingSetDistinctOrderReusesProjection(t *testing.T) {
	const score = "GROUPING(k) + LENGTH(GROUP_CONCAT(v))"
	for _, groupBy := range []string{
		"GROUP BY k WITH ROLLUP",
		"GROUP BY GROUPING SETS ((k), ())",
		"GROUP BY CUBE(k)",
	} {
		for _, orderBy := range []string{score, "score"} {
			t.Run(groupBy+" ORDER BY "+orderBy, func(t *testing.T) {
				p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
					"SELECT DISTINCT k, "+score+" AS score FROM t "+groupBy+" ORDER BY "+orderBy)
				require.NoError(t, err)
				require.Equal(t, []string{"k", "score"}, p.GetQuery().Headings)
				require.Equal(t, int32(1), firstSortColPos(t, p))
				require.True(t, hasAggAboveUnionAll(p))
				requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 1)
			})
		}
	}

	// A fresh ORDER BY call with no matching visible expression must still
	// have an independent aggregate slot and warning in each branch.
	p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT k, GROUP_CONCAT(v) AS g FROM t GROUP BY k WITH ROLLUP ORDER BY "+score)
	require.NoError(t, err)
	requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 2)
	_, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT DISTINCT k, GROUP_CONCAT(v) AS g FROM t GROUP BY k WITH ROLLUP ORDER BY "+score)
	require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")

	// Reusing the selected score must leave a separate selected GROUP_CONCAT
	// call intact, even when the two aggregate calls have identical arguments.
	p, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT DISTINCT k, "+score+" AS score, GROUP_CONCAT(v) AS independent "+
			"FROM t GROUP BY k WITH ROLLUP ORDER BY "+score)
	require.NoError(t, err)
	require.Equal(t, int32(1), firstSortColPos(t, p))
	requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 2)

	// When a wrapper includes an alias and a fresh aggregate whose argument
	// is visible, it still needs that fresh aggregate bound in each branch.
	p, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT k, GROUP_CONCAT(v) AS g FROM t GROUP BY k WITH ROLLUP "+
			"ORDER BY LENGTH(g) + LENGTH(GROUP_CONCAT(k))")
	require.NoError(t, err)
	requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 2)
}

func TestGroupConcatGroupingSetDistinctDerivedOrderOperands(t *testing.T) {
	const projections = "SELECT DISTINCT k, GROUPING(k) AS grp, GROUP_CONCAT(v) AS g FROM t "
	const score = "GROUPING(k) + LENGTH(GROUP_CONCAT(v))"
	for _, groupBy := range []string{
		"GROUP BY k WITH ROLLUP",
		"GROUP BY GROUPING SETS ((k), ())",
		"GROUP BY CUBE(k)",
	} {
		for _, tc := range []struct {
			orderBy string
			cols    []int32
		}{
			{score, []int32{1, 2}},
			{"ABS(" + score + ")", []int32{1, 2}},
			{"grp + LENGTH(g)", []int32{1, 2}},
			{"GROUPING(k) + LENGTH(g)", []int32{1, 2}},
			{"grp + LENGTH(GROUP_CONCAT(v))", []int32{1, 2}},
			{"COALESCE(GROUP_CONCAT(v), '')", []int32{2}},
		} {
			t.Run(groupBy+"/"+tc.orderBy, func(t *testing.T) {
				p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
					projections+groupBy+" ORDER BY "+tc.orderBy)
				require.NoError(t, err)
				query := p.GetQuery()
				require.Equal(t, []string{"k", "grp", "g"}, query.Headings)
				require.True(t, hasAggAboveUnionAll(p))
				requireGroupConcatGroupingSetCalls(t, query, 1)
				key := groupingSetDerivedSortKey(t, query, 0)
				require.NotNil(t, key.GetF())
				var cols []int32
				require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
					if col := expr.GetCol(); col != nil {
						cols = append(cols, col.ColPos)
					}
					return nil
				}))
				require.Equal(t, tc.cols, cols)
			})
		}
	}

	// The complete aggregate syntax, including DISTINCT, ordering and separator,
	// identifies the visible operand in both DISTINCT binding paths.
	for _, orderBy := range []string{
		"GROUPING(k) + LENGTH(GROUP_CONCAT(DISTINCT t.V ORDER BY V ASC SEPARATOR ';'))",
		"grp + LENGTH(GROUP_CONCAT(DISTINCT t.V ORDER BY V ASC SEPARATOR ';'))",
	} {
		t.Run("matching aggregate options/"+orderBy, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT k, GROUPING(k) AS grp, group_concat(DISTINCT v ORDER BY v ASC SEPARATOR ';') AS g "+
					"FROM t GROUP BY k WITH ROLLUP ORDER BY "+orderBy)
			require.NoError(t, err)
			requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 1)
			key := groupingSetDerivedSortKey(t, p.GetQuery(), 0)
			var cols []int32
			require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
				if col := expr.GetCol(); col != nil {
					cols = append(cols, col.ColPos)
				}
				return nil
			}))
			require.Equal(t, []int32{1, 2}, cols)
		})
	}

	for _, tc := range []struct {
		selectList, orderBy string
	}{
		{"k, GROUPING(k) AS grp", score},
		{"k, GROUP_CONCAT(v) AS g", score},
		{"k, GROUPING(k) AS grp, LENGTH(GROUP_CONCAT(v)) AS n", score},
		{"k, GROUP_CONCAT(v ORDER BY v ASC) AS g", "LENGTH(GROUP_CONCAT(v ORDER BY v DESC))"},
		{"k, GROUP_CONCAT(v SEPARATOR ';') AS g", "COALESCE(GROUP_CONCAT(v SEPARATOR ','), '')"},
		{"k, GROUP_CONCAT(DISTINCT v) AS g", "LENGTH(GROUP_CONCAT(v))"},
		{"k, GROUPING(k) AS grp, GROUP_CONCAT(v ORDER BY v ASC) AS g",
			"GROUPING(k) + LENGTH(GROUP_CONCAT(v ORDER BY v DESC))"},
	} {
		t.Run(tc.selectList+"/"+tc.orderBy, func(t *testing.T) {
			_, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT "+tc.selectList+" FROM t GROUP BY k WITH ROLLUP ORDER BY "+tc.orderBy)
			require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
		})
	}
}

func TestGroupConcatGroupingSetDistinctOrderRejectsHavingOnlyAggregate(t *testing.T) {
	_, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT DISTINCT k, GROUPING(k) AS grp FROM t GROUP BY k WITH ROLLUP "+
			"HAVING LENGTH(GROUP_CONCAT(v)) > 0 ORDER BY GROUPING(k) + LENGTH(GROUP_CONCAT(v))")
	require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
}

func TestGroupConcatGroupingSetOrderScalarWrappersMaterializeAlias(t *testing.T) {
	for _, groupBy := range []string{
		"GROUP BY k WITH ROLLUP",
		"GROUP BY GROUPING SETS ((k), ())",
		"GROUP BY CUBE(k)",
	} {
		for _, orderBy := range []string{
			"ABS(g)", "COALESCE(g, 0)", "CASE WHEN g > 0 THEN g ELSE 0 END",
			"CAST(g AS DOUBLE)", "LOWER(HEX(g))", "g + 1", "IF(g > 0, g, -g)",
			"NULLIF(g, 0)", "IFNULL(g, 0)", "g BETWEEN 1 AND 5", "g IN (1, 2)",
			"NOT (g IS NULL)", "g IS NOT NULL", "(g > 1) XOR (g < 5)",
			"(g > 1 AND g < 5) OR g = 0",
		} {
			t.Run(groupBy+"/"+orderBy, func(t *testing.T) {
				p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
					"SELECT k, LENGTH(GROUP_CONCAT(v)) + RAND() AS g FROM t "+groupBy+" ORDER BY "+orderBy)
				require.NoError(t, err)
				query := p.GetQuery()
				require.Equal(t, []string{"k", "g"}, query.Headings)
				requireGroupConcatGroupingSetCalls(t, query, 1)
				sorts := collectReachableSortNodes(query)
				require.Len(t, sorts, 1)
				require.Len(t, sorts[0].OrderBy, 1)
				key := sorts[0].OrderBy[0].Expr
				if orderBy == "ABS(g)" {
					require.Equal(t, "abs", key.GetF().GetFunc().GetObjName())
				}
				refs := 0
				require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
					require.NotEqual(t, "rand", expr.GetF().GetFunc().GetObjName())
					if col := expr.GetCol(); col != nil {
						require.EqualValues(t, 1, col.ColPos)
						refs++
					}
					return nil
				}))
				require.Positive(t, refs)

				randBranches := 0
				for _, node := range query.Nodes {
					var randCalls int
					for pos, project := range node.ProjectList {
						require.NoError(t, visitPlanExprTree(project, func(expr *plan.Expr) error {
							if expr.GetF().GetFunc().GetObjName() == "rand" {
								require.Equal(t, 1, pos)
								randCalls++
							}
							return nil
						}))
					}
					if randCalls > 0 {
						require.Equal(t, 1, randCalls)
						randBranches++
					}
				}
				require.Equal(t, 2, randBranches)
			})
		}
	}

	for _, orderBy := range []string{"ABS(g) + COUNT(v)", "ABS(k)"} {
		t.Run("branch key/"+orderBy, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT LENGTH(GROUP_CONCAT(v)) + RAND() AS g FROM t GROUP BY k WITH ROLLUP ORDER BY "+orderBy)
			require.NoError(t, err)
			query := p.GetQuery()
			require.Equal(t, []string{"g"}, query.Headings)
			requireGroupConcatGroupingSetCalls(t, query, 1)
			sorts := collectReachableSortNodes(query)
			require.Len(t, sorts, 1)
			require.Len(t, sorts[0].OrderBy, 1)
			col := sorts[0].OrderBy[0].Expr.GetCol()
			require.NotNil(t, col)
			require.EqualValues(t, 1, col.ColPos)
			if orderBy == "ABS(g) + COUNT(v)" {
				var countCalls int
				for _, node := range query.Nodes {
					for _, agg := range node.AggList {
						if agg.GetF().GetFunc().GetObjName() == "count" {
							countCalls++
						}
					}
				}
				require.Equal(t, 2, countCalls)
			}
		})
	}
}

func TestGroupConcatGroupingSetOrderSpecialStorage(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  plan.Type
	}{
		{"enum-empty", plan.Type{Id: int32(types.T_enum), Enumvalues: ",9,2"}},
		{"enum", plan.Type{Id: int32(types.T_enum), Enumvalues: "9,2"}},
		{"set", plan.Type{Id: int32(types.T_uint64), Enumvalues: "9,2"}},
		{"set-empty", plan.Type{Id: int32(types.T_uint64), Enumvalues: ",9,2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newMock := func() *MockOptimizer {
				mock := newGroupConcatGroupingSetOptimizer()
				mock.ctxt.tables["t"].Cols[0].Name = "e"
				mock.ctxt.tables["t"].Cols[0].Typ = tc.typ
				return mock
			}
			for _, groupBy := range []string{"GROUP BY e WITH ROLLUP", "GROUP BY GROUPING SETS ((e), ())", "GROUP BY CUBE(e)"} {
				for _, order := range []struct{ selectCol, expr string }{
					{"e", "ABS(e)"}, {"t.e", "ABS(t.e)"}, {"e AS ea", "ABS(ea)"},
					{"e", "e + 0"}, {"e", "CAST(e AS SIGNED)"}, {"e", "CAST(e AS DOUBLE)"},
					{"e", "e = 2"}, {"e", "e IN (1, 2)"}, {"e", "NOT e"},
					{"e", "CASE WHEN e THEN 1 ELSE 0 END"},
				} {
					t.Run(groupBy+"/"+order.expr, func(t *testing.T) {
						p, err := runOneStmt(newMock(), t, "SELECT "+order.selectCol+", GROUP_CONCAT(v) AS g FROM t "+groupBy+" ORDER BY "+order.expr)
						require.NoError(t, err)
						query := p.GetQuery()
						requireGroupConcatGroupingSetCalls(t, query, 1)
						sorts := collectReachableSortNodes(query)
						require.Len(t, sorts, 1)
						require.Len(t, sorts[0].OrderBy, 1)
						require.NotNil(t, sorts[0].OrderBy[0].Expr.GetCol())
						require.EqualValues(t, 2, sorts[0].OrderBy[0].Expr.GetCol().ColPos)
						var branches int
						for _, node := range query.Nodes {
							if node.NodeType != plan.Node_UNION_ALL {
								continue
							}
							for _, child := range node.Children {
								projects := query.Nodes[child].ProjectList
								require.Len(t, projects, 3)
								raw := false
								require.NoError(t, visitPlanExprTree(projects[2], func(expr *plan.Expr) error {
									if fn := expr.GetF(); fn != nil {
										if fn.Func.ObjName == "cast" && len(fn.Args) > 0 {
											require.False(t, types.T(fn.Args[0].Typ.Id).IsMySQLString() && makeTypeByPlan2Type(expr.Typ).IsNumeric(),
												"numeric sort must not cast a display string: %s", expr)
										}
									}
									if expr.GetCol() != nil && expr.Typ.Id == tc.typ.Id {
										raw = true
									}
									return nil
								}))
								require.True(t, raw, "numeric key must consume storage: %s", projects[2])
								branches++
							}
						}
						require.Equal(t, 2, branches)
					})
				}
				for _, order := range []struct{ projection, expr, fn string }{
					{"GROUP_CONCAT(v)", "CONCAT(e, 'x')", "concat"},
					{"GROUP_CONCAT(v)", "LOWER(e)", "lower"},
					{"GROUP_CONCAT(v)", "LENGTH(e)", "length"},
					{"LENGTH(GROUP_CONCAT(v)) + RAND()", "ABS(g)", "abs"},
				} {
					t.Run(groupBy+"/"+order.expr, func(t *testing.T) {
						p, err := runOneStmt(newMock(), t, "SELECT e, "+order.projection+" AS g FROM t "+groupBy+" ORDER BY "+order.expr)
						require.NoError(t, err)
						query := p.GetQuery()
						require.Equal(t, []string{"e", "g"}, query.Headings)
						requireGroupConcatGroupingSetCalls(t, query, 1)
						sorts := collectReachableSortNodes(query)
						require.Len(t, sorts, 1)
						key := sorts[0].OrderBy[0].Expr
						require.Equal(t, order.fn, key.GetF().GetFunc().GetObjName())
						randCalls := 0
						branches := 0
						for _, node := range query.Nodes {
							if node.NodeType != plan.Node_UNION_ALL {
								continue
							}
							for _, child := range node.Children {
								projects := query.Nodes[child].ProjectList
								require.Len(t, projects, 2)
								require.NoError(t, visitPlanExprTree(projects[1], func(expr *plan.Expr) error {
									if expr.GetF().GetFunc().GetObjName() == "rand" {
										randCalls++
									}
									return nil
								}))
								branches++
							}
						}
						require.Equal(t, 2, branches)
						if order.fn == "abs" {
							require.Equal(t, 2, randCalls)
							require.EqualValues(t, 1, key.GetF().Args[0].GetCol().ColPos)
						} else {
							require.Equal(t, 0, randCalls)
							require.EqualValues(t, 0, key.GetF().Args[0].GetCol().ColPos)
						}
					})
				}
			}
			t.Run("DISTINCT", func(t *testing.T) {
				p, err := runOneStmt(newMock(), t, "SELECT DISTINCT e, GROUP_CONCAT(v) AS g FROM t GROUP BY e WITH ROLLUP ORDER BY ABS(e)")
				require.NoError(t, err)
				require.Equal(t, []string{"e", "g"}, p.GetQuery().Headings)
				requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 1)
				require.True(t, hasAggAboveUnionAll(p))
				query := p.GetQuery()
				for _, node := range query.Nodes {
					if node.NodeType == plan.Node_UNION_ALL {
						require.Len(t, node.ProjectList, 3)
					}
				}
				rawPayloadAggs := 0
				for _, node := range query.Nodes {
					if node.NodeType == plan.Node_AGG && len(node.GroupBy) == 3 && len(node.AggList) == 0 {
						require.Equal(t, []int32{0, 1}, node.GroupByHashKey,
							"raw shadow must not participate in visible DISTINCT equality")
						rawPayloadAggs++
					}
				}
				require.Equal(t, 3, rawPayloadAggs)
				sorts := collectReachableSortNodes(query)
				require.Len(t, sorts, 1)
				abs := sorts[0].OrderBy[0].Expr
				if col := abs.GetCol(); col != nil {
					orderProject := query.Nodes[sorts[0].Children[0]]
					abs = orderProject.ProjectList[col.ColPos]
				}
				require.Equal(t, "abs", abs.GetF().GetFunc().GetObjName())
				raw := false
				require.NoError(t, visitPlanExprTree(abs, func(expr *plan.Expr) error {
					if col := expr.GetCol(); col != nil {
						require.EqualValues(t, 2, col.ColPos, "ABS must read the storage shadow")
						require.True(t, types.T(expr.Typ.Id).IsInteger())
						raw = true
					}
					return nil
				}))
				require.True(t, raw)
			})
		})
	}
}

func TestGroupingSetPhysicalGroupKeyIndependentSlots(t *testing.T) {
	for _, distinct := range []string{"", "DISTINCT "} {
		t.Run("SELECT "+distinct, func(t *testing.T) {
			mock := newGroupConcatGroupingSetOptimizer()
			mock.ctxt.dbs["d"] = true
			mock.ctxt.objects["t"].SchemaName = "d"
			mock.ctxt.tables["t"].Cols[0].Name = "e"
			mock.ctxt.tables["t"].Cols[0].Typ = plan.Type{Id: int32(types.T_enum), Enumvalues: "9,2"}
			p, err := runOneStmt(mock, t, "SELECT "+distinct+"t.e AS ea, d.t.e AS eb, GROUP_CONCAT(v) AS g "+
				"FROM d.t GROUP BY GROUPING SETS ((1), (2)) ORDER BY ABS(ea)")
			require.NoError(t, err)
			query := p.GetQuery()
			require.Equal(t, []string{"ea", "eb", "g"}, query.Headings)
			requireGroupConcatGroupingSetCalls(t, query, 1)
			branches := 0
			for _, node := range query.Nodes {
				if node.NodeType != plan.Node_AGG || len(node.AggList) == 0 || len(node.GroupingFlag) < 2 {
					continue
				}
				if node.GroupingFlag[0] || !node.GroupingFlag[1] {
					continue
				}
				// ea and its raw payload are omitted. Only eb's active raw
				// ordinal can distinguish its two non-null groups.
				require.Len(t, node.GroupBy, len(node.GroupingFlag))
				require.GreaterOrEqual(t, len(node.GroupBy), 4)
				require.False(t, node.GroupingFlag[2])
				require.NotContains(t, node.GroupByHashKey, int32(2))
				activeKeys := 0
				for _, key := range node.GroupByHashKey {
					if node.GroupingFlag[key] {
						require.Equal(t, int32(types.T_enum), node.GroupBy[key].Typ.Id)
						activeKeys++
					} else {
						require.EqualValues(t, 0, key, "only the omitted source equality slot may be hashed")
					}
				}
				require.Equal(t, 1, activeKeys)
				branches++
			}
			require.Equal(t, 1, branches)
		})
	}
}

func TestGroupConcatGroupingSetDistinctComposedSpecialStorage(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  plan.Type
		raw  types.T
	}{
		{"enum", plan.Type{Id: int32(types.T_enum), Enumvalues: ",9,2"}, types.T_uint16},
		{"set", plan.Type{Id: int32(types.T_uint64), Enumvalues: ",9,2"}, types.T_uint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newMock := func() *MockOptimizer {
				mock := newGroupConcatGroupingSetOptimizer()
				mock.ctxt.tables["t"].Cols[0].Name = "e"
				mock.ctxt.tables["t"].Cols[0].Typ = tc.typ
				return mock
			}
			for _, order := range []struct {
				selection, expr string
				headings        []string
				cols            []int32
			}{
				{"e, GROUP_CONCAT(v) AS g", "ABS(e) + LENGTH(GROUP_CONCAT(v))", []string{"e", "g"}, []int32{2, 1}},
				{"e, GROUPING(e) AS grp, GROUP_CONCAT(v) AS g", "grp + ABS(e) + LENGTH(GROUP_CONCAT(v))", []string{"e", "grp", "g"}, []int32{1, 3, 2}},
				{"e, GROUPING(e) AS grp, GROUP_CONCAT(v) AS g", "GROUPING(e) + ABS(e)", []string{"e", "grp", "g"}, []int32{1, 3}},
				{"e, GROUPING(e) AS grp, GROUP_CONCAT(v) AS g", "GROUPING(e) + ABS(e) + LENGTH(GROUP_CONCAT(v))", []string{"e", "grp", "g"}, []int32{1, 3, 2}},
				{"e, GROUPING(e) AS grp, GROUP_CONCAT(v) AS g", "GROUPING(e) + ABS(e) + LENGTH(e) + LENGTH(GROUP_CONCAT(v))", []string{"e", "grp", "g"}, []int32{1, 3, 0, 2}},
				{"e, GROUPING(e) AS grp, GROUP_CONCAT(v) AS g, COUNT(*) AS c", "GROUPING(e) + ABS(e) + COUNT(*)", []string{"e", "grp", "g", "c"}, []int32{1, 4, 3}},
			} {
				t.Run(order.expr, func(t *testing.T) {
					p, err := runOneStmt(newMock(), t, "SELECT DISTINCT "+order.selection+" FROM t GROUP BY e WITH ROLLUP ORDER BY "+order.expr)
					require.NoError(t, err)
					query := p.GetQuery()
					require.Equal(t, order.headings, query.Headings)
					width := len(order.headings)
					require.Len(t, query.Nodes[query.Steps[0]].ProjectList, width)
					requireGroupConcatGroupingSetCalls(t, query, 1)
					var equality []int32
					for i := range order.headings {
						equality = append(equality, int32(i))
					}
					distinctAggs := 0
					for _, node := range query.Nodes {
						if node.NodeType == plan.Node_UNION_ALL {
							require.Len(t, node.ProjectList, width+1)
							require.Equal(t, int32(tc.raw), node.ProjectList[width].Typ.Id)
						}
						if node.NodeType == plan.Node_AGG && len(node.AggList) == 0 && len(node.GroupBy) == width+1 {
							require.Equal(t, equality, node.GroupByHashKey)
							distinctAggs++
						}
					}
					require.Equal(t, 3, distinctAggs)
					key := groupingSetDerivedSortKey(t, query, 0)
					var cols []int32
					absCalls := 0
					require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
						if col := expr.GetCol(); col != nil {
							cols = append(cols, col.ColPos)
							if int(col.ColPos) == width {
								require.Equal(t, int32(tc.raw), expr.Typ.Id)
							}
						}
						if expr.GetF().GetFunc().GetObjName() == "abs" {
							absCalls++
							require.NoError(t, visitPlanExprTree(expr, func(arg *plan.Expr) error {
								if col := arg.GetCol(); col != nil {
									require.EqualValues(t, width, col.ColPos, "ABS must read the raw payload")
								}
								return nil
							}))
						}
						return nil
					}))
					require.Equal(t, 1, absCalls)
					require.Equal(t, order.cols, cols)
				})
			}
			for _, order := range []struct{ selection, expr string }{
				{"e", "ABS(e) + LENGTH(GROUP_CONCAT(v))"},
				{"e, GROUP_CONCAT(v) AS g", "GROUPING(e) + ABS(e)"},
			} {
				t.Run("reject "+order.expr, func(t *testing.T) {
					_, err := runOneStmt(newMock(), t, "SELECT DISTINCT "+order.selection+" FROM t GROUP BY e WITH ROLLUP ORDER BY "+order.expr)
					require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
				})
			}
		})
	}
}

func TestGroupConcatGroupingSetMixedStorageVolatileAlias(t *testing.T) {
	for _, order := range []string{"ABS(e) + 100 * ABS(g)", "ABS(t.e) + 100 * ABS(g)"} {
		t.Run(order, func(t *testing.T) {
			mock := newGroupConcatGroupingSetOptimizer()
			mock.ctxt.tables["t"].Cols[0].Name = "e"
			mock.ctxt.tables["t"].Cols[0].Typ = plan.Type{Id: int32(types.T_enum), Enumvalues: ",9,2"}
			p, err := runOneStmt(mock, t, "SELECT e, LENGTH(GROUP_CONCAT(v)) + RAND() AS g FROM t GROUP BY e WITH ROLLUP ORDER BY "+order)
			require.NoError(t, err)
			query := p.GetQuery()
			require.Equal(t, []string{"e", "g"}, query.Headings)
			require.Len(t, query.Nodes[query.Steps[0]].ProjectList, 2)
			requireGroupConcatGroupingSetCalls(t, query, 1)
			key := groupingSetDerivedSortKey(t, query, 0)
			var cols []int32
			require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
				if col := expr.GetCol(); col != nil {
					cols = append(cols, col.ColPos)
					if col.ColPos != 1 {
						require.Equal(t, int32(types.T_uint16), expr.Typ.Id)
					}
				}
				return nil
			}))
			require.Len(t, cols, 2)
			require.GreaterOrEqual(t, cols[0], int32(2))
			require.EqualValues(t, 1, cols[1])
			branches := 0
			for _, node := range query.Nodes {
				if node.NodeType != plan.Node_UNION_ALL {
					continue
				}
				for _, child := range node.Children {
					calls := 0
					for _, project := range query.Nodes[child].ProjectList {
						require.NoError(t, visitPlanExprTree(project, func(expr *plan.Expr) error {
							if expr.GetF().GetFunc().GetObjName() == "rand" {
								calls++
							}
							return nil
						}))
					}
					require.Equal(t, 1, calls)
					branches++
				}
			}
			require.Equal(t, 2, branches)
		})
	}
}

func TestGroupConcatGroupingSetQualifiedVolatileAlias(t *testing.T) {
	const value = "LENGTH(GROUP_CONCAT(v)) + RAND() AS g"
	for _, tc := range []struct {
		name, sql string
		headings  []string
		cols      []int32
	}{
		{"rollup", "SELECT k, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY ABS(t.k) + 100 * ABS(g) DESC", []string{"k", "g"}, []int32{0, 1}},
		{"grouping sets", "SELECT k, " + value + " FROM t GROUP BY GROUPING SETS ((k), ()) ORDER BY ABS(t.k) + 100 * ABS(g)", []string{"k", "g"}, []int32{0, 1}},
		{"cube", "SELECT k, " + value + " FROM t GROUP BY CUBE(k) ORDER BY ABS(t.k) + 100 * ABS(g)", []string{"k", "g"}, []int32{0, 1}},
		{"table alias", "SELECT k, " + value + " FROM t AS s GROUP BY k WITH ROLLUP ORDER BY ABS(s.k) + 100 * ABS(g)", []string{"k", "g"}, []int32{0, 1}},
		{"renamed projection", "SELECT k AS k_out, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY ABS(t.k) + 100 * ABS(g)", []string{"k_out", "g"}, []int32{0, 1}},
		{"database qualified", "SELECT k, " + value + " FROM d.t GROUP BY k WITH ROLLUP ORDER BY ABS(d.t.k) + 100 * ABS(g)", []string{"k", "g"}, []int32{0, 1}},
		{"independent group slots table qualified", "SELECT d.t.k AS k_db, t.k AS k_out, " + value + " FROM d.t GROUP BY GROUPING SETS ((1), (2)) ORDER BY ABS(t.k) + 100 * ABS(g)", []string{"k_db", "k_out", "g"}, []int32{1, 2}},
		{"independent group slots database qualified", "SELECT d.t.k AS k_db, t.k AS k_out, " + value + " FROM d.t GROUP BY GROUPING SETS ((1), (2)) ORDER BY ABS(d.t.k) + 100 * ABS(g)", []string{"k_db", "k_out", "g"}, []int32{0, 2}},
		{"self join first", "SELECT t1.k AS k, t2.k AS k2, LENGTH(GROUP_CONCAT(t1.v)) + RAND() AS g FROM t AS t1, t AS t2 GROUP BY GROUPING SETS ((t1.k, t2.k), ()) ORDER BY ABS(t1.k) + 100 * ABS(g)", []string{"k", "k2", "g"}, []int32{0, 2}},
		{"self join second", "SELECT t1.k AS k, t2.k AS k2, LENGTH(GROUP_CONCAT(t1.v)) + RAND() AS g FROM t AS t1, t AS t2 GROUP BY GROUPING SETS ((t1.k, t2.k), ()) ORDER BY ABS(t2.k) + 100 * ABS(g)", []string{"k", "k2", "g"}, []int32{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newGroupConcatGroupingSetOptimizer()
			mock.ctxt.dbs["d"] = true
			mock.ctxt.objects["t"].SchemaName = "d"
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			require.Equal(t, tc.headings, p.GetQuery().Headings)
			requireQualifiedGroupingSetVolatileSort(t, p.GetQuery(), tc.cols)
		})
	}
	for _, groupBy := range []string{"GROUP BY k WITH ROLLUP", "GROUP BY GROUPING SETS ((k), ())", "GROUP BY CUBE(k)"} {
		t.Run("DISTINCT/"+groupBy, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT k AS k_out, "+value+" FROM t "+groupBy+" ORDER BY ABS(t.k) + 100 * ABS(g)")
			require.NoError(t, err)
			require.True(t, hasAggAboveUnionAll(p))
			requireQualifiedGroupingSetVolatileSort(t, p.GetQuery(), []int32{0, 1})

			_, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT "+value+" FROM t "+groupBy+" ORDER BY ABS(t.k) + 100 * ABS(g)")
			require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
		})
	}

	t.Run("qualified aggregate alias sibling keeps branch key", func(t *testing.T) {
		p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT k, GROUP_CONCAT(v) AS g, ABS(t.k) + LENGTH(GROUP_CONCAT(v)) AS h "+
				"FROM t GROUP BY k WITH ROLLUP ORDER BY ABS(t.k) + LENGTH(g)")
		require.NoError(t, err)
		requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 2)
		require.EqualValues(t, 3, firstSortColPos(t, p))
	})
	t.Run("unprojected qualified group", func(t *testing.T) {
		p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT t1.k AS k, LENGTH(GROUP_CONCAT(t1.v)) + RAND() AS g FROM t AS t1, t AS t2 "+
				"GROUP BY GROUPING SETS ((t1.k, t2.k), ()) ORDER BY ABS(t2.k) + 100 * ABS(g)")
		require.NoError(t, err)
		query := p.GetQuery()
		requireGroupConcatGroupingSetCalls(t, query, 1)
		sorts := collectReachableSortNodes(query)
		require.Len(t, sorts, 1)
		require.Len(t, sorts[0].OrderBy, 1)
		require.NotNil(t, sorts[0].OrderBy[0].Expr.GetCol())
		require.EqualValues(t, 2, sorts[0].OrderBy[0].Expr.GetCol().ColPos)
	})
	t.Run("shadowed qualifier", func(t *testing.T) {
		_, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT s.k, "+value+" FROM t AS s GROUP BY s.k WITH ROLLUP ORDER BY ABS(t.k) + 100 * ABS(g)")
		require.ErrorContains(t, err, "missing FROM-clause entry")
	})
	t.Run("ambiguous source", func(t *testing.T) {
		_, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT t1.k, LENGTH(GROUP_CONCAT(t1.v)) + RAND() AS g FROM t AS t1, t AS t2 "+
				"GROUP BY t1.k WITH ROLLUP ORDER BY ABS(t1.k) + ABS(k) + 100 * ABS(g)")
		require.ErrorContains(t, err, "ambiguous")
	})
}

func requireQualifiedGroupingSetVolatileSort(t *testing.T, query *plan.Query, wantCols []int32) {
	t.Helper()
	requireGroupConcatGroupingSetCalls(t, query, 1)
	branches := 0
	for _, node := range query.Nodes {
		if node.NodeType != plan.Node_UNION_ALL {
			continue
		}
		for _, child := range node.Children {
			calls := 0
			// DISTINCT may insert normalization and deduplication between
			// the UNION input and the projection that evaluates RAND.
			visited := make(map[int32]bool)
			var countRand func(int32)
			countRand = func(id int32) {
				if visited[id] {
					return
				}
				visited[id] = true
				node := query.Nodes[id]
				for _, project := range node.ProjectList {
					require.NoError(t, visitPlanExprTree(project, func(expr *plan.Expr) error {
						if expr.GetF().GetFunc().GetObjName() == "rand" {
							calls++
						}
						return nil
					}))
				}
				for _, input := range node.Children {
					countRand(input)
				}
			}
			countRand(child)
			require.Equal(t, 1, calls, "RAND evaluations in grouping branch")
			branches++
		}
	}
	require.Equal(t, 2, branches)
	key := groupingSetDerivedSortKey(t, query, 0)
	require.Equal(t, "+", key.GetF().GetFunc().GetObjName())
	var cols []int32
	require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
		require.NotEqual(t, "rand", expr.GetF().GetFunc().GetObjName())
		if col := expr.GetCol(); col != nil {
			cols = append(cols, col.ColPos)
		}
		return nil
	}))
	require.Equal(t, wantCols, cols)
}

func TestGroupConcatGroupingSetProjectedCallVolatileAlias(t *testing.T) {
	const value = "LENGTH(GROUP_CONCAT(v)) + RAND() AS g"
	for _, group := range []struct {
		name, clause string
	}{
		{"rollup", "GROUP BY k WITH ROLLUP"},
		{"grouping sets", "GROUP BY GROUPING SETS ((k), ())"},
		{"cube", "GROUP BY CUBE(k)"},
	} {
		for _, order := range []struct {
			name, expr string
		}{
			{"alias", "grp + g"},
			{"grouping call", "GROUPING(k) + g"},
		} {
			t.Run(group.name+"/"+order.name, func(t *testing.T) {
				p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
					"SELECT k, GROUPING(k) AS grp, "+value+" FROM t "+group.clause+" ORDER BY "+order.expr)
				require.NoError(t, err)
				require.Equal(t, []string{"k", "grp", "g"}, p.GetQuery().Headings)
				requireQualifiedGroupingSetVolatileSort(t, p.GetQuery(), []int32{1, 2})
			})
		}
		t.Run(group.name+"/constants before grouping", func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT 0 AS zero_col, 1 AS one_col, k, GROUPING(k) AS grp, "+value+
					" FROM t "+group.clause+" ORDER BY GROUPING(k) + g")
			require.NoError(t, err)
			require.Equal(t, []string{"zero_col", "one_col", "k", "grp", "g"}, p.GetQuery().Headings)
			requireQualifiedGroupingSetVolatileSort(t, p.GetQuery(), []int32{3, 4})
		})
	}

	for _, tc := range []struct {
		name, sql string
		headings  []string
		cols      []int32
	}{
		{
			name:     "case insensitive grouping call",
			sql:      "SELECT k, GROUPING(k) AS grp, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY grouping(K) + g",
			headings: []string{"k", "grp", "g"},
			cols:     []int32{1, 2},
		},
		{
			name:     "parenthesized grouping call",
			sql:      "SELECT k, GROUPING(k) AS grp, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY (GROUPING(k)) + g",
			headings: []string{"k", "grp", "g"},
			cols:     []int32{1, 2},
		},
		{
			name:     "table alias grouping and qualified column",
			sql:      "SELECT k, GROUPING(k) AS grp, " + value + " FROM t AS s GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + ABS(s.k) + g",
			headings: []string{"k", "grp", "g"},
			cols:     []int32{1, 0, 2},
		},
		{
			name:     "mixed grouping qualified column and volatile alias",
			sql:      "SELECT k, GROUPING(k) AS grp, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + ABS(t.k) + g",
			headings: []string{"k", "grp", "g"},
			cols:     []int32{1, 0, 2},
		},
		{
			name:     "projected count star",
			sql:      "SELECT k, COUNT(*) AS cnt, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(*) + g",
			headings: []string{"k", "cnt", "g"},
			cols:     []int32{1, 2},
		},
		{
			name:     "projected count star alias control",
			sql:      "SELECT k, COUNT(*) AS cnt, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY cnt + g",
			headings: []string{"k", "cnt", "g"},
			cols:     []int32{1, 2},
		},
		{
			name:     "qualified count arg in order by",
			sql:      "SELECT k, COUNT(v) AS cnt, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(t.v) + g",
			headings: []string{"k", "cnt", "g"},
			cols:     []int32{1, 2},
		},
		{
			name:     "qualified count arg in select list",
			sql:      "SELECT k, COUNT(t.v) AS cnt, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(v) + g",
			headings: []string{"k", "cnt", "g"},
			cols:     []int32{1, 2},
		},
		{
			name:     "projected sum",
			sql:      "SELECT k, SUM(k) AS total, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY SUM(k) + g",
			headings: []string{"k", "total", "g"},
			cols:     []int32{1, 2},
		},
		{
			name:     "projected grouping and count star",
			sql:      "SELECT k, GROUPING(k) AS grp, COUNT(*) AS cnt, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + COUNT(*) + g",
			headings: []string{"k", "grp", "cnt", "g"},
			cols:     []int32{1, 2, 3},
		},
		{
			name:     "constant alias grouping and volatile alias",
			sql:      "SELECT 100 AS b, k, GROUPING(k) AS grp, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + b + g",
			headings: []string{"b", "k", "grp", "g"},
			cols:     []int32{2, 0, 3},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t, tc.sql)
			require.NoError(t, err)
			require.Equal(t, tc.headings, p.GetQuery().Headings)
			requireQualifiedGroupingSetVolatileSort(t, p.GetQuery(), tc.cols)
		})
	}

	newMultiKeyMock := func() *MockOptimizer {
		mock := newGroupConcatGroupingSetOptimizer()
		mock.ctxt.tables["t"].Cols = []*ColDef{
			{Name: "k1", ColId: 0, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}},
			{Name: "k2", ColId: 1, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}},
			{Name: "v", ColId: 2, Typ: plan.Type{Id: int32(types.T_varchar), Width: 25}},
		}
		return mock
	}
	for _, tc := range []struct {
		name, clause string
		branches     int
	}{
		{"multi-col rollup", "GROUP BY ROLLUP(k1, k2)", 3},
		{"multi-col cube", "GROUP BY CUBE(k1, k2)", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newMultiKeyMock(), t,
				"SELECT k1, k2, GROUPING(k1, k2) AS grp, "+value+" FROM t "+tc.clause+" ORDER BY GROUPING(k1, k2) + g")
			require.NoError(t, err)
			require.Equal(t, []string{"k1", "k2", "grp", "g"}, p.GetQuery().Headings)
			requireGroupingSetVolatileSortOperands(t, p.GetQuery(), tc.branches, 1, 0, []int32{2, 3})
		})
	}
	t.Run("multi-col reversed grouping stays branch bound", func(t *testing.T) {
		p, err := runOneStmt(newMultiKeyMock(), t,
			"SELECT k1, k2, GROUPING(k1, k2) AS grp, "+value+
				" FROM t GROUP BY ROLLUP(k1, k2) ORDER BY GROUPING(k2, k1) + g")
		require.NoError(t, err)
		requireGroupConcatGroupingBranches(t, p.GetQuery(), 1, 3)
		require.EqualValues(t, 4, firstSortColPos(t, p))
	})

	t.Run("projected grouping with aliased group_concat", func(t *testing.T) {
		p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT k, GROUPING(k) AS grp, GROUP_CONCAT(v) AS gc, "+value+
				" FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + LENGTH(gc) + g")
		require.NoError(t, err)
		require.Equal(t, []string{"k", "grp", "gc", "g"}, p.GetQuery().Headings)
		requireGroupingSetVolatileSortOperands(t, p.GetQuery(), 2, 2, 0, []int32{1, 2, 3})
	})

	t.Run("fresh unaliased group_concat stays independent", func(t *testing.T) {
		p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT k, GROUP_CONCAT(v) AS gc, "+value+
				" FROM t GROUP BY k WITH ROLLUP ORDER BY LENGTH(GROUP_CONCAT(v)) + g")
		require.NoError(t, err)
		require.Equal(t, []string{"k", "gc", "g"}, p.GetQuery().Headings)
		requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 3)
		require.EqualValues(t, 3, firstSortColPos(t, p))
	})

	t.Run("mixed materialized and hidden order keys", func(t *testing.T) {
		for _, tc := range []struct {
			name, orderBy string
			keyIdx        int
			hiddenKeyIdx  int
		}{
			{"materialized first", "GROUPING(k) + g, COUNT(*)", 0, 1},
			{"hidden first", "COUNT(*), GROUPING(k) + g", 1, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
					"SELECT k, GROUPING(k) AS grp, "+value+
						" FROM t GROUP BY k WITH ROLLUP ORDER BY "+tc.orderBy)
				require.NoError(t, err)
				query := p.GetQuery()
				require.Equal(t, []string{"k", "grp", "g"}, query.Headings)
				requireGroupingSetVolatileSortOperands(t, query, 2, 1, tc.keyIdx, []int32{1, 2})
				sorts := collectReachableSortNodes(query)
				require.Len(t, sorts, 1)
				require.Len(t, sorts[0].OrderBy, 2)
				col := sorts[0].OrderBy[tc.hiddenKeyIdx].Expr.GetCol()
				require.NotNil(t, col)
				require.GreaterOrEqual(t, col.ColPos, int32(3))
			})
		}
	})

	for _, tc := range []struct {
		name string
		typ  plan.Type
		raw  types.T
	}{
		{"enum", plan.Type{Id: int32(types.T_enum), Enumvalues: ",9,2"}, types.T_uint16},
		{"set", plan.Type{Id: int32(types.T_uint64), Enumvalues: ",9,2"}, types.T_uint64},
	} {
		t.Run("special/"+tc.name, func(t *testing.T) {
			newMock := func() *MockOptimizer {
				mock := newGroupConcatGroupingSetOptimizer()
				mock.ctxt.tables["t"].Cols[0].Name = "e"
				mock.ctxt.tables["t"].Cols[0].Typ = tc.typ
				return mock
			}
			for _, sub := range []struct {
				name, selection, orderBy string
				headings                 []string
			}{
				{"grouping", "e, GROUPING(e) AS grp, " + value, "ABS(e) + GROUPING(e) + g", []string{"e", "grp", "g"}},
				{"count star", "e, COUNT(*) AS cnt, " + value, "ABS(e) + COUNT(*) + g", []string{"e", "cnt", "g"}},
			} {
				t.Run(sub.name, func(t *testing.T) {
					p, err := runOneStmt(newMock(), t,
						"SELECT "+sub.selection+" FROM t GROUP BY e WITH ROLLUP ORDER BY "+sub.orderBy)
					require.NoError(t, err)
					query := p.GetQuery()
					require.Equal(t, sub.headings, query.Headings)
					require.Len(t, query.Nodes[query.Steps[0]].ProjectList, 3)
					requireGroupingSetVolatileSortOperands(t, query, 2, 1, 0, []int32{3, 1, 2})
					key := groupingSetDerivedSortKey(t, query, 0)
					foundRaw := false
					require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
						if col := expr.GetCol(); col != nil && col.ColPos == 3 {
							require.Equal(t, int32(tc.raw), expr.Typ.Id)
							foundRaw = true
						}
						return nil
					}))
					require.True(t, foundRaw)
				})
			}
			for _, sub := range []struct {
				name, selection, orderBy string
				headings                 []string
			}{
				{"grouping no volatile", "e, GROUPING(e) AS grp", "ABS(e) + GROUPING(e)", []string{"e", "grp"}},
				{"alias shadowed grouping with storage order", "e AS e_col, GROUPING(e) AS e", "ABS(e_col) + GROUPING(e)", []string{"e_col", "e"}},
			} {
				t.Run(sub.name, func(t *testing.T) {
					p, err := runOneStmt(newMock(), t,
						"SELECT "+sub.selection+" FROM t GROUP BY e WITH ROLLUP ORDER BY "+sub.orderBy)
					require.NoError(t, err)
					query := p.GetQuery()
					require.Equal(t, sub.headings, query.Headings)
					require.EqualValues(t, 2, firstSortColPos(t, p))
					branches := 0
					for _, node := range query.Nodes {
						if node.NodeType != plan.Node_UNION_ALL {
							continue
						}
						for _, child := range node.Children {
							projects := query.Nodes[child].ProjectList
							require.Len(t, projects, 3)
							raw := false
							require.NoError(t, visitPlanExprTree(projects[2], func(expr *plan.Expr) error {
								if fn := expr.GetF(); fn != nil && fn.Func.ObjName == "cast" && len(fn.Args) > 0 {
									require.False(t, types.T(fn.Args[0].Typ.Id).IsMySQLString() && makeTypeByPlan2Type(expr.Typ).IsNumeric(),
										"numeric sort must not cast a display string: %s", expr)
								}
								if expr.GetCol() != nil && expr.Typ.Id == tc.typ.Id {
									raw = true
								}
								return nil
							}))
							require.True(t, raw, "numeric key must consume storage: %s", projects[2])
							branches++
						}
					}
					require.Equal(t, 2, branches)
				})
			}
		})
	}

	for _, tc := range []struct {
		name, sql   string
		wantSlot    int32
		wantAggName string
		wantAggCnt  int
	}{
		{
			name:     "unprojected grouping stays branch bound",
			sql:      "SELECT k, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + g",
			wantSlot: 2,
		},
		{
			name:     "unprojected grouping never matches literal 0 or 1",
			sql:      "SELECT 0 AS zero_col, 1 AS one_col, k, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + g",
			wantSlot: 4,
		},
		{
			name:     "nested grouping expression stays branch bound",
			sql:      "SELECT k, GROUPING(k) + 1 AS grp1, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + g",
			wantSlot: 3,
		},
		{
			name:        "unprojected count star stays branch bound",
			sql:         "SELECT k, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(*) + g",
			wantSlot:    2,
			wantAggName: "starcount",
			wantAggCnt:  2,
		},
		{
			name:        "unprojected sum stays branch bound",
			sql:         "SELECT k, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY SUM(k) + g",
			wantSlot:    2,
			wantAggName: "sum",
			wantAggCnt:  2,
		},
		{
			name:     "nested count star expression stays branch bound",
			sql:      "SELECT k, COUNT(*) + 1 AS c1, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(*) + g",
			wantSlot: 3,
		},
		{
			name:        "alias shadowed aggregate arg stays branch bound",
			sql:         "SELECT k + 1 AS v, COUNT(v) AS cnt, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(v) + g",
			wantSlot:    3,
			wantAggName: "count",
			wantAggCnt:  4,
		},
		{
			name:        "distinct vs non-distinct count stays branch bound",
			sql:         "SELECT k, COUNT(DISTINCT v) AS cnt, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(v) + g",
			wantSlot:    3,
			wantAggName: "count",
			wantAggCnt:  4,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t, tc.sql)
			require.NoError(t, err)
			query := p.GetQuery()
			requireGroupConcatGroupingSetCalls(t, query, 1)
			require.EqualValues(t, tc.wantSlot, firstSortColPos(t, p))
			if tc.wantAggName != "" {
				var count int
				for _, node := range query.Nodes {
					for _, agg := range node.AggList {
						if agg.GetF().GetFunc().GetObjName() == tc.wantAggName {
							count++
						}
					}
				}
				require.Equal(t, tc.wantAggCnt, count)
			}
		})
	}

	t.Run("forceHidden direct aggregate sibling preserved with count star", func(t *testing.T) {
		p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT k, COUNT(*) AS cnt, GROUP_CONCAT(v) AS g, COUNT(*) + LENGTH(GROUP_CONCAT(v)) AS h "+
				"FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(*) + LENGTH(g)")
		require.NoError(t, err)
		requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 2)
		require.EqualValues(t, 4, firstSortColPos(t, p))
	})

	t.Run("shadowed qualifier inside aggregate errors", func(t *testing.T) {
		_, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT s.k, COUNT(s.v) AS cnt, LENGTH(GROUP_CONCAT(s.v)) + RAND() AS g "+
				"FROM t AS s GROUP BY s.k WITH ROLLUP ORDER BY COUNT(t.v) + g")
		require.ErrorContains(t, err, "missing FROM-clause entry")
	})

	t.Run("nested aggregate via alias errors", func(t *testing.T) {
		_, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT k, COUNT(v) AS v, "+value+" FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(v) + g")
		require.ErrorContains(t, err, "nested aggregate")
	})

	t.Run("DISTINCT controls", func(t *testing.T) {
		p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT DISTINCT 0 AS zero_col, 1 AS one_col, k, GROUPING(k) AS grp, "+value+
				" FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + g")
		require.NoError(t, err)
		require.True(t, hasAggAboveUnionAll(p))
		requireQualifiedGroupingSetVolatileSort(t, p.GetQuery(), []int32{3, 4})

		p, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT DISTINCT k, GROUP_CONCAT(v) AS gc, "+value+
				" FROM t GROUP BY k WITH ROLLUP ORDER BY LENGTH(GROUP_CONCAT(v)) + g")
		require.NoError(t, err)
		require.True(t, hasAggAboveUnionAll(p))
		requireGroupingSetVolatileSortOperands(t, p.GetQuery(), 2, 2, 0, []int32{1, 2})

		for _, rejectSQL := range []string{
			"SELECT DISTINCT 0 AS zero_col, 1 AS one_col, k, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY GROUPING(k) + g",
			"SELECT DISTINCT k, " + value + " FROM t GROUP BY k WITH ROLLUP ORDER BY COUNT(*) + g",
		} {
			_, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t, rejectSQL)
			require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
		}
	})
}

func requireGroupingSetVolatileSortOperands(
	t *testing.T, query *plan.Query, wantBranches, wantGroupConcats, keyIdx int, wantCols []int32,
) {
	t.Helper()
	requireGroupConcatGroupingBranches(t, query, wantGroupConcats, wantBranches)
	branches := 0
	for _, node := range query.Nodes {
		if node.NodeType != plan.Node_UNION_ALL {
			continue
		}
		for _, child := range node.Children {
			if query.Nodes[child].NodeType == plan.Node_UNION_ALL {
				continue
			}
			calls := 0
			visited := make(map[int32]bool)
			var countRand func(int32)
			countRand = func(id int32) {
				if visited[id] {
					return
				}
				visited[id] = true
				n := query.Nodes[id]
				for _, project := range n.ProjectList {
					require.NoError(t, visitPlanExprTree(project, func(expr *plan.Expr) error {
						if expr.GetF().GetFunc().GetObjName() == "rand" {
							calls++
						}
						return nil
					}))
				}
				for _, input := range n.Children {
					countRand(input)
				}
			}
			countRand(child)
			require.Equal(t, 1, calls, "RAND evaluations in grouping branch")
			branches++
		}
	}
	require.Equal(t, wantBranches, branches)
	sortNodes := collectReachableSortNodes(query)
	require.Len(t, sortNodes, 1)
	require.Greater(t, len(sortNodes[0].OrderBy), keyIdx)
	key := sortNodes[0].OrderBy[keyIdx].Expr
	if col := key.GetCol(); col != nil {
		child := query.Nodes[sortNodes[0].Children[0]]
		require.Equal(t, plan.Node_PROJECT, child.NodeType)
		require.GreaterOrEqual(t, int(col.ColPos), len(query.Headings))
		require.Less(t, int(col.ColPos), len(child.ProjectList))
		key = child.ProjectList[col.ColPos]
	}
	require.Equal(t, "+", key.GetF().GetFunc().GetObjName())
	var cols []int32
	require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
		require.NotEqual(t, "rand", expr.GetF().GetFunc().GetObjName())
		if col := expr.GetCol(); col != nil {
			cols = append(cols, col.ColPos)
		}
		return nil
	}))
	require.Equal(t, wantCols, cols)
}

// Ignore duplicate-elimination aggregates when counting grouping branches.
func requireGroupConcatGroupingSetCalls(t *testing.T, query *plan.Query, perBranch int) {
	t.Helper()
	requireGroupConcatGroupingBranches(t, query, perBranch, 2)
}

func requireGroupConcatGroupingBranches(t *testing.T, query *plan.Query, perBranch, wantBranches int) {
	t.Helper()
	require.EqualValues(t, wantBranches*perBranch, query.WarningExpressionCount)
	branches := 0
	for _, node := range query.Nodes {
		calls := 0
		for _, agg := range node.AggList {
			if agg.GetF().GetFunc().GetObjName() == NameGroupConcat {
				calls++
			}
		}
		if calls > 0 {
			require.Equal(t, perBranch, calls)
			branches++
		}
	}
	require.Equal(t, wantBranches, branches)
}

func TestGroupConcatGroupingSetOrderUsesMaterializedVolatileAlias(t *testing.T) {
	for _, groupBy := range []string{
		"GROUP BY k WITH ROLLUP",
		"GROUP BY GROUPING SETS ((k), ())",
		"GROUP BY CUBE(k)",
	} {
		t.Run(groupBy, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT k, LENGTH(GROUP_CONCAT(v)) + RAND() AS g FROM t "+groupBy+" ORDER BY g + 1")
			require.NoError(t, err)
			require.Equal(t, []string{"k", "g"}, p.GetQuery().Headings)
			requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 2, 0, 1)
		})
	}
	t.Run("structurally matching sibling computes its own RAND", func(t *testing.T) {
		p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT k, LENGTH(GROUP_CONCAT(v)) + RAND() AS g, LENGTH(GROUP_CONCAT(v)) + RAND() + 1 AS h "+
				"FROM t GROUP BY k WITH ROLLUP ORDER BY g + 1")
		require.NoError(t, err)
		require.Equal(t, []string{"k", "g", "h"}, p.GetQuery().Headings)
		requireGroupingSetMaterializedOrder(t, p.GetQuery(), 2, 4, 0, 1)
	})

	for _, alias := range []struct {
		declaration string
		heading     string
		references  []string
	}{
		{"G", "G", []string{"g", "G"}},
		{"`My_G`", "My_G", []string{"my_g", "MY_G", "`My_G`"}},
	} {
		for _, ref := range alias.references {
			for _, tc := range []struct {
				name      string
				distinct  string
				value     string
				extra     string
				perBranch int
				randCalls int
			}{
				{"deterministic sibling", "", "LENGTH(GROUP_CONCAT(v))", ", LENGTH(GROUP_CONCAT(v)) + 1 AS h", 2, 0},
				{"distinct deterministic sibling", "DISTINCT ", "LENGTH(GROUP_CONCAT(v))", ", LENGTH(GROUP_CONCAT(v)) + 1 AS h", 2, 0},
				{"volatile", "", "LENGTH(GROUP_CONCAT(v)) + RAND()", "", 1, 2},
				{"distinct volatile", "DISTINCT ", "LENGTH(GROUP_CONCAT(v)) + RAND()", "", 1, 2},
			} {
				t.Run(tc.name+"/"+alias.declaration+"/"+ref, func(t *testing.T) {
					p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
						"SELECT "+tc.distinct+"k, "+tc.value+" AS "+alias.declaration+tc.extra+
							" FROM t GROUP BY k WITH ROLLUP ORDER BY "+ref+" + 1")
					require.NoError(t, err)
					headings := []string{"k", alias.heading}
					if tc.extra != "" {
						headings = append(headings, "h")
					}
					require.Equal(t, headings, p.GetQuery().Headings)
					if tc.distinct != "" {
						require.True(t, hasAggAboveUnionAll(p))
					}
					requireGroupingSetMaterializedOrder(t, p.GetQuery(), tc.perBranch, tc.randCalls, 0, 1)
				})
			}
		}
	}
}

func TestGroupConcatGroupingSetOrderMaterializedAliasPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sql       string
		headings  []string
		key       int
		pos       int32
		perBranch int
		randCalls int
	}{
		{
			name: "explicit alias shadows source heading",
			sql: "SELECT LENGTH(GROUP_CONCAT(v)) AS k, t.k, LENGTH(GROUP_CONCAT(v)) + 1 AS h " +
				"FROM t GROUP BY t.k WITH ROLLUP ORDER BY k + 1",
			headings: []string{"k", "k", "h"}, perBranch: 2,
		},
		{
			name: "hidden source heading cannot shadow visible alias",
			sql: "SELECT LENGTH(GROUP_CONCAT(v)) AS k, LENGTH(GROUP_CONCAT(v)) + 1 AS h " +
				"FROM t GROUP BY t.k WITH ROLLUP ORDER BY t.k, k + 1",
			headings: []string{"k", "h"}, key: 1, perBranch: 2,
		},
		{
			name: "alias after expanded star",
			sql: "SELECT t.*, LENGTH(GROUP_CONCAT(v)) + RAND() AS G " +
				"FROM t GROUP BY GROUPING SETS ((k, v), ()) ORDER BY g + 1",
			headings: []string{"k", "v", "G"}, pos: 2, perBranch: 1, randCalls: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t, tc.sql)
			require.NoError(t, err)
			require.Equal(t, tc.headings, p.GetQuery().Headings)
			requireGroupingSetMaterializedOrder(t, p.GetQuery(), tc.perBranch, tc.randCalls, tc.key, tc.pos)
		})
	}

	for _, distinct := range []string{"", "DISTINCT "} {
		_, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT "+distinct+"LENGTH(GROUP_CONCAT(v)) AS G, LENGTH(GROUP_CONCAT(v)) + 1 AS g "+
				"FROM t GROUP BY k WITH ROLLUP ORDER BY g")
		require.ErrorContains(t, err, "Column 'g' in order clause is ambiguous")
		_, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
			"SELECT "+distinct+"LENGTH(GROUP_CONCAT(v)) AS k, t.k "+
				"FROM t GROUP BY t.k WITH ROLLUP ORDER BY k")
		require.ErrorContains(t, err, "Column 'k' in order clause is ambiguous")
	}

	// An auxiliary t.k key must not make the bare visible alias ambiguous.
	p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT LENGTH(GROUP_CONCAT(v)) AS K FROM t GROUP BY t.k WITH ROLLUP ORDER BY t.k, k")
	require.NoError(t, err)
	require.Equal(t, []string{"K"}, p.GetQuery().Headings)
	requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 1)
	sorts := collectReachableSortNodes(p.GetQuery())
	require.Len(t, sorts, 1)
	require.Len(t, sorts[0].OrderBy, 2)
	require.NotNil(t, sorts[0].OrderBy[1].Expr.GetCol())
	require.EqualValues(t, 0, sorts[0].OrderBy[1].Expr.GetCol().ColPos)

	// A same-named column in an outer scope cannot capture the local alias.
	p, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT (SELECT LENGTH(GROUP_CONCAT(v)) + RAND() AS G FROM t "+
			"GROUP BY k WITH ROLLUP ORDER BY g + 1 LIMIT 1) AS result FROM (SELECT 9 AS g) AS outer_t")
	require.NoError(t, err)
	requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 2, 0, 0)
}

func TestGroupConcatGroupingSetDistinctSourcePrecedence(t *testing.T) {
	for _, alias := range []string{"K", "`K`"} {
		for _, ref := range []string{"k", "K"} {
			for _, tc := range []struct {
				name     string
				distinct string
				pos      int32
			}{
				{name: "ordinary", pos: 0},
				{name: "distinct", distinct: "DISTINCT ", pos: 1},
			} {
				t.Run(tc.name+"/"+alias+"/"+ref, func(t *testing.T) {
					p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
						"SELECT "+tc.distinct+"LENGTH(GROUP_CONCAT(v)) AS "+alias+", t.k "+
							"FROM t GROUP BY t.k WITH ROLLUP ORDER BY "+ref+" + 1")
					require.NoError(t, err)
					require.Equal(t, []string{"K", "k"}, p.GetQuery().Headings)
					requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 0, 0, tc.pos)
				})
			}
		}
	}

	// The source column retains precedence even when its visible heading is
	// an alias or the colliding explicit alias is itself ambiguous.
	for _, tc := range []struct {
		name      string
		selectSQL string
		groupBy   string
		headings  []string
		perBranch int
	}{
		{"renamed mixed-case source", "LENGTH(GROUP_CONCAT(v)) AS K, t.K AS source_k", "t.K", []string{"K", "source_k"}, 1},
		{"duplicate aliases", "LENGTH(GROUP_CONCAT(v)) AS K, t.k, LENGTH(GROUP_CONCAT(v)) + 1 AS k", "t.k", []string{"K", "k", "k"}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT "+tc.selectSQL+" FROM t GROUP BY "+tc.groupBy+" WITH ROLLUP ORDER BY k + 1")
			require.NoError(t, err)
			require.Equal(t, tc.headings, p.GetQuery().Headings)
			requireGroupingSetMaterializedOrder(t, p.GetQuery(), tc.perBranch, 0, 0, 1)
		})
	}

	for _, groupBy := range []string{"GROUP BY t.k", "GROUP BY t.k WITH ROLLUP"} {
		t.Run(groupBy, func(t *testing.T) {
			_, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT LENGTH(GROUP_CONCAT(v)) AS K FROM t "+groupBy+" ORDER BY k + 1")
			require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")

			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT LENGTH(GROUP_CONCAT(v)) AS K FROM t "+groupBy+" ORDER BY k")
			require.NoError(t, err)
			require.EqualValues(t, 0, firstSortColPos(t, p))

			// An expression that exactly matches a visible projection remains
			// orderable even when its input column is not directly selected.
			p, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT LENGTH(GROUP_CONCAT(v)) AS K, t.k + 1 AS score FROM t "+groupBy+" ORDER BY k + 1")
			require.NoError(t, err)
			require.EqualValues(t, 1, firstSortColPos(t, p))

			for _, orderBy := range []string{"g", "G + 1"} {
				_, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
					"SELECT DISTINCT LENGTH(GROUP_CONCAT(v)) AS G, LENGTH(GROUP_CONCAT(v)) + 1 AS g "+
						"FROM t "+groupBy+" ORDER BY "+orderBy)
				require.ErrorContains(t, err, "Column 'g' in order clause is ambiguous")
			}
		})
	}

	// GROUPING-containing order expressions retain their source identity and
	// can reuse an exact visible expression, but must reject unselected inputs.
	p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT DISTINCT LENGTH(GROUP_CONCAT(v)) AS K, GROUPING(k) + k FROM t "+
			"GROUP BY t.k WITH ROLLUP ORDER BY GROUPING(k) + k")
	require.NoError(t, err)
	require.EqualValues(t, 1, firstSortColPos(t, p))
	_, err = runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		"SELECT DISTINCT LENGTH(GROUP_CONCAT(v)) AS K, GROUPING(k) FROM t "+
			"GROUP BY t.k WITH ROLLUP ORDER BY GROUPING(k) + k")
	require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")

	for _, tc := range []struct {
		alias, heading, ref string
	}{
		{alias: "G", heading: "G", ref: "g"},
		{alias: "G", heading: "G", ref: "G"},
		{alias: "`My_G`", heading: "My_G", ref: "MY_G"},
		{alias: "`My_G`", heading: "My_G", ref: "`My_G`"},
	} {
		t.Run("volatile/"+tc.ref, func(t *testing.T) {
			p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
				"SELECT DISTINCT LENGTH(GROUP_CONCAT(v)) + RAND() AS "+tc.alias+
					" FROM t GROUP BY t.k WITH ROLLUP ORDER BY "+tc.ref+" + 1")
			require.NoError(t, err)
			require.Equal(t, []string{tc.heading}, p.GetQuery().Headings)
			requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 2, 0, 0)
		})
	}
}

func TestGroupConcatGroupingSetDistinctQualifiedSourceIdentity(t *testing.T) {
	for _, groupBy := range []string{
		"GROUP BY d.t.k WITH ROLLUP",
		"GROUP BY GROUPING SETS ((d.t.k), ())",
		"GROUP BY CUBE(d.t.k)",
	} {
		for _, orderBy := range []string{"k + 1", "t.k + 1", "d.t.k + 1"} {
			t.Run(groupBy+"/"+orderBy, func(t *testing.T) {
				mock := newGroupConcatGroupingSetOptimizer()
				mock.ctxt.dbs["d"] = true
				mock.ctxt.objects["t"].SchemaName = "d"
				p, err := runOneStmt(mock, t,
					"SELECT DISTINCT d.t.k, LENGTH(GROUP_CONCAT(v)) AS n FROM d.t "+
						groupBy+" ORDER BY "+orderBy)
				require.NoError(t, err)
				require.Equal(t, []string{"k", "n"}, p.GetQuery().Headings)
				requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 0, 0, 0)
			})
		}
	}

	for _, tc := range []struct {
		orderBy string
		wantPos int32
	}{
		{"t.k + 1", 1},
		{"k + 1", 1},
		{"d.t.k + 1", 0},
		{"t.K + 1", 1},
		{"d.t.K + 1", 0},
	} {
		t.Run("distinct group slots/"+tc.orderBy, func(t *testing.T) {
			mock := newGroupConcatGroupingSetOptimizer()
			mock.ctxt.dbs["d"] = true
			mock.ctxt.objects["t"].SchemaName = "d"
			p, err := runOneStmt(mock, t,
				"SELECT DISTINCT d.t.k, t.k, LENGTH(GROUP_CONCAT(v)) AS n FROM d.t "+
					"GROUP BY GROUPING SETS ((1), (2)) ORDER BY "+tc.orderBy)
			require.NoError(t, err)
			requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 0, 0, tc.wantPos)
		})
	}

	for _, tc := range []struct {
		name, sql, wantErr string
	}{
		{"wrong database", "SELECT DISTINCT d.t.k, LENGTH(GROUP_CONCAT(v)) FROM d.t GROUP BY d.t.k WITH ROLLUP ORDER BY other.t.k + 1", "missing FROM-clause entry"},
		{"wrong table", "SELECT DISTINCT d.t.k, LENGTH(GROUP_CONCAT(v)) FROM d.t GROUP BY d.t.k WITH ROLLUP ORDER BY other_tbl.k + 1", "missing FROM-clause entry"},
		{"unselected group slot", "SELECT DISTINCT d.t.k, t.K, LENGTH(GROUP_CONCAT(v)) FROM d.t GROUP BY GROUPING SETS ((1), (2), (t.k)) ORDER BY t.k + 1", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"},
		{"single unselected exact group slot", "SELECT DISTINCT d.t.k AS selected_k, LENGTH(GROUP_CONCAT(v)) AS n FROM d.t GROUP BY GROUPING SETS ((1), (t.K)) ORDER BY t.K + 1", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"},
		{"single unselected mixed-case group slot", "SELECT DISTINCT d.t.k AS selected_k, LENGTH(GROUP_CONCAT(v)) AS n FROM d.t GROUP BY GROUPING SETS ((1), (t.K)) ORDER BY t.k + 1", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"},
		{"multiple projections unselected mixed-case group slot", "SELECT DISTINCT d.t.k, T.k, LENGTH(GROUP_CONCAT(v)) AS n FROM d.t GROUP BY GROUPING SETS ((1), (2), (t.K)) ORDER BY t.k + 1", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"},
		{"multiple unselected mixed-case group slots", "SELECT DISTINCT d.t.k, LENGTH(GROUP_CONCAT(v)) AS n FROM d.t GROUP BY GROUPING SETS ((1), (t.K), (t.k)) ORDER BY T.k + 1", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"},
		{"ambiguous mixed-case group slots", "SELECT DISTINCT d.t.k, t.K, LENGTH(GROUP_CONCAT(v)) AS n FROM d.t GROUP BY GROUPING SETS ((1), (2), (t.k)) ORDER BY T.k + 1", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"},
		{"unselected source", "SELECT DISTINCT LENGTH(GROUP_CONCAT(v)) FROM d.t GROUP BY d.t.k WITH ROLLUP ORDER BY d.t.k + 1", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"},
		{"ambiguous self join", "SELECT DISTINCT t1.k, LENGTH(GROUP_CONCAT(t1.v)) FROM d.t AS t1, d.t AS t2 GROUP BY t1.k WITH ROLLUP ORDER BY k + 1", "ambiguous"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newGroupConcatGroupingSetOptimizer()
			mock.ctxt.dbs["d"] = true
			mock.ctxt.objects["t"].SchemaName = "d"
			_, err := runOneStmt(mock, t, tc.sql)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

type groupingSetCaseSensitiveContext struct {
	*MockCompilerContext
}

func (*groupingSetCaseSensitiveContext) GetLowerCaseTableNames() int64 { return 0 }

func TestGroupConcatGroupingSetDistinctCaseSensitiveAliases(t *testing.T) {
	const sql = "SELECT DISTINCT a.K AS selected_k, LENGTH(GROUP_CONCAT(a.v)) AS n " +
		"FROM t AS a CROSS JOIN t AS A GROUP BY GROUPING SETS ((1), (A.k)) ORDER BY "
	for _, tc := range []struct {
		orderBy string
		wantErr bool
	}{
		{"a.k + 1", false},
		{"a.K + 1", false},
		{"A.K + 1", true},
	} {
		t.Run(tc.orderBy, func(t *testing.T) {
			mock := newGroupConcatGroupingSetOptimizer()
			ctx := &groupingSetCaseSensitiveContext{MockCompilerContext: &mock.ctxt}
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, sql+tc.orderBy, ctx.GetLowerCaseTableNames())
			require.NoError(t, err)
			p, err := BuildPlan(ctx, stmt, false)
			if tc.wantErr {
				require.ErrorContains(t, err, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{"selected_k", "n"}, p.GetQuery().Headings)
			requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 0, 0, 0)
		})
	}
}

func TestGroupConcatGroupingSetDistinctIdentifierComparison(t *testing.T) {
	mock := newGroupConcatGroupingSetOptimizer()
	const longS = "\u017f"
	mock.ctxt.tables["t"].Cols[0].Name = "s"
	mock.ctxt.tables["t"].Cols = append(mock.ctxt.tables["t"].Cols,
		&ColDef{Name: longS, ColId: 2, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}})

	// SQL identifier comparison distinguishes long s from ASCII s.
	p, err := runOneStmt(mock, t,
		"SELECT DISTINCT t.s AS selected_s, LENGTH(GROUP_CONCAT(v)) AS n FROM t "+
			"GROUP BY GROUPING SETS ((1), (t.`"+longS+"`)) ORDER BY S + 1")
	require.NoError(t, err)
	require.Equal(t, []string{"selected_s", "n"}, p.GetQuery().Headings)
	requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 0, 0, 0)
}

func TestGroupConcatGroupingSetDistinctUsingIdentity(t *testing.T) {
	newOptimizer := func() *MockOptimizer {
		mock := newGroupConcatGroupingSetOptimizer()
		mock.ctxt.dbs["d"] = true
		for i, name := range []string{"u1", "u2", "u3"} {
			id := uint64(9010 + i)
			table := &TableDef{
				TblId:     id,
				Name:      name,
				TableType: catalog.SystemOrdinaryRel,
				Pkey:      &plan.PrimaryKeyDef{},
				Cols: []*ColDef{
					{Name: "id", ColId: 0, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}},
				},
			}
			if name == "u1" {
				table.Cols = append(table.Cols, &ColDef{Name: "v", ColId: 1, Typ: plan.Type{Id: int32(types.T_varchar), Width: 25}})
			}
			mock.ctxt.tables[name] = table
			mock.ctxt.objects[name] = &ObjectRef{Obj: int64(id), ObjName: name, SchemaName: "d"}
		}
		return mock
	}

	const fullJoin = "d.u1 FULL OUTER JOIN d.u2 USING (id)"
	const aggregate = "LENGTH(GROUP_CONCAT(u1.v)) AS n"
	for _, tc := range []struct {
		name, selectList, from, groupBy, orderBy string
		headings                                 []string
		wantPos                                  int32
	}{
		{"rollup", "id, " + aggregate, fullJoin, "1 WITH ROLLUP", "id + 1", []string{"id", "n"}, 0},
		{"grouping sets", "id, " + aggregate, fullJoin, "GROUPING SETS ((1), ())", "id + 1", []string{"id", "n"}, 0},
		{"cube", "id, " + aggregate, fullJoin, "CUBE(1)", "id + 1", []string{"id", "n"}, 0},
		{"renamed", "id AS mid, " + aggregate, fullJoin, "1 WITH ROLLUP", "id + 1", []string{"mid", "n"}, 0},
		{"nested", "id, " + aggregate, fullJoin + " FULL OUTER JOIN d.u3 USING (id)", "1 WITH ROLLUP", "id + 1", []string{"id", "n"}, 0},
		{"star", "*, " + aggregate, fullJoin, "GROUPING SETS ((1, 2), ())", "id + 1", []string{"id", "v", "n"}, 0},
		{"both selected merged", "id, u1.id AS left_id, " + aggregate, fullJoin, "GROUPING SETS ((1, 2), ())", "id + 1", []string{"id", "left_id", "n"}, 0},
		{"both selected qualified", "id, u1.id AS left_id, " + aggregate, fullJoin, "GROUPING SETS ((1, 2), ())", "u1.id + 1", []string{"id", "left_id", "n"}, 1},
		{"inner", "id, " + aggregate, "d.u1 INNER JOIN d.u2 USING (id)", "1 WITH ROLLUP", "id + 1", []string{"id", "n"}, 0},
		{"left", "id, " + aggregate, "d.u1 LEFT JOIN d.u2 USING (id)", "1 WITH ROLLUP", "id + 1", []string{"id", "n"}, 0},
		{"right", "id, " + aggregate, "d.u1 RIGHT JOIN d.u2 USING (id)", "1 WITH ROLLUP", "id + 1", []string{"id", "n"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newOptimizer(), t, "SELECT DISTINCT "+tc.selectList+" FROM "+
				tc.from+" GROUP BY "+tc.groupBy+" ORDER BY "+tc.orderBy)
			require.NoError(t, err)
			require.Equal(t, tc.headings, p.GetQuery().Headings)
			requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 0, 0, tc.wantPos)
		})
	}

	// The two syntactically distinct group keys have independent nulling
	// positions even though they evaluate the same source columns.
	for _, grouping := range []struct {
		groupBy  string
		branches int
	}{
		{"GROUPING SETS ((1), (2))", 2},
		{"1, 2 WITH ROLLUP", 3},
		{"CUBE(1, 2)", 4},
	} {
		for _, tc := range []struct {
			name, selectList string
			wantPos          int32
		}{
			{"computed first", "COALESCE(d.u1.id, d.u2.id) AS computed_id, id", 1},
			{"merged first", "id, COALESCE(d.u1.id, d.u2.id) AS computed_id", 0},
			{"parenthesized merged", "COALESCE(d.u1.id, d.u2.id) AS computed_id, (id)", 1},
		} {
			t.Run(grouping.groupBy+"/"+tc.name, func(t *testing.T) {
				p, err := runOneStmt(newOptimizer(), t, "SELECT DISTINCT "+tc.selectList+", "+aggregate+
					" FROM "+fullJoin+" GROUP BY "+grouping.groupBy+" ORDER BY id + 1")
				require.NoError(t, err)
				requireGroupConcatGroupingBranches(t, p.GetQuery(), 1, grouping.branches)
				requireGroupingSetSortOperand(t, p.GetQuery(), 0, tc.wantPos)
			})
		}
	}
	t.Run("computed before star", func(t *testing.T) {
		p, err := runOneStmt(newOptimizer(), t, "SELECT DISTINCT COALESCE(d.u1.id, d.u2.id) AS computed_id, *, "+aggregate+
			" FROM "+fullJoin+" GROUP BY GROUPING SETS ((1, 3), (2, 3)) ORDER BY id + 1")
		require.NoError(t, err)
		require.Equal(t, []string{"computed_id", "id", "v", "n"}, p.GetQuery().Headings)
		requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 0, 0, 1)
	})
	for _, groupBy := range []string{"1 WITH ROLLUP", "GROUPING SETS ((1), ())", "CUBE(1)"} {
		t.Run("derived/"+groupBy, func(t *testing.T) {
			p, err := runOneStmt(newOptimizer(), t,
				"SELECT DISTINCT d.s.id, LENGTH(GROUP_CONCAT(s.v)) AS n "+
					"FROM (SELECT id, v FROM d.u1) AS s GROUP BY "+groupBy+" ORDER BY id + 1")
			require.NoError(t, err)
			requireGroupingSetMaterializedOrder(t, p.GetQuery(), 1, 0, 0, 0)
		})
	}

	const distinctErr = "for SELECT DISTINCT, ORDER BY expressions must appear in select list"
	for _, tc := range []struct {
		name, selectList, from, groupBy, orderBy, wantErr string
	}{
		{"explicit coalesce only", "COALESCE(d.u1.id, d.u2.id) AS computed_id, " + aggregate, fullJoin, "1 WITH ROLLUP", "id + 1", distinctErr},
		{"unselected merged", "u1.id, " + aggregate, fullJoin, "1 WITH ROLLUP", "id + 1", distinctErr},
		{"unselected left", "id, " + aggregate, fullJoin, "1 WITH ROLLUP", "u1.id + 1", distinctErr},
		{"unselected right", "id, " + aggregate, fullJoin, "1 WITH ROLLUP", "u2.id + 1", distinctErr},
		{"wrong database", "id, " + aggregate, fullJoin, "1 WITH ROLLUP", "other.u1.id + 1", "missing FROM-clause entry"},
		{"wrong table", "id, " + aggregate, fullJoin, "1 WITH ROLLUP", "other.id + 1", "missing FROM-clause entry"},
		{"ambiguous", "u1.id, " + aggregate, "d.u1 JOIN d.u2 ON u1.id = u2.id", "1 WITH ROLLUP", "id + 1", "ambiguous"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(newOptimizer(), t, "SELECT DISTINCT "+tc.selectList+" FROM "+
				tc.from+" GROUP BY "+tc.groupBy+" ORDER BY "+tc.orderBy)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestGroupingSetDistinctOuterSourceIdentity(t *testing.T) {
	builder, outer := genBuilderAndCtx()
	outer.binder = NewWhereBinder(builder, outer)
	inner := NewBindContext(builder, outer)
	binder := &distinctOrderBinder{baseBinder: baseBinder{ctx: inner, builder: builder}}

	for _, parts := range [][]string{{"a"}, {"bind_select", "a"}, {"select_test", "bind_select", "a"}} {
		names := make([]*tree.CStr, len(parts))
		for i, part := range parts {
			names[i] = tree.NewCStr(part, 1)
		}
		key, ok := binder.sourceColumnIdentity(tree.NewUnresolvedName(names...))
		require.True(t, ok, parts)
		require.Equal(t, [2]int32{outer.bindings[0].tag, 0}, key)
	}

	// A nearer binding takes precedence over the outer column.
	local := *outer.bindings[0]
	local.tag = 2
	inner.bindingByTable[local.table] = &local
	inner.bindingByCol["a"] = &local
	for _, expr := range []tree.Expr{
		tree.NewUnresolvedColName("a"),
		tree.NewUnresolvedName(tree.NewCStr(local.table, 1), tree.NewCStr("a", 1)),
		tree.NewUnresolvedName(tree.NewCStr(local.db, 1), tree.NewCStr(local.table, 1), tree.NewCStr("a", 1)),
	} {
		key, ok := binder.sourceColumnIdentity(expr)
		require.True(t, ok)
		require.Equal(t, [2]int32{local.tag, 0}, key)
	}
	inner.bindingByCol["a"] = nil
	_, ok := binder.sourceColumnIdentity(tree.NewUnresolvedColName("a"))
	require.False(t, ok)
	_, ok = binder.sourceColumnIdentity(tree.NewUnresolvedName(tree.NewCStr("wrong_db", 1), tree.NewCStr(local.table, 1), tree.NewCStr("a", 1)))
	require.False(t, ok)

	t.Run("derived shadows qualified outer table", func(t *testing.T) {
		local.db = ""
		key, ok := binder.sourceColumnIdentity(tree.NewUnresolvedName(
			tree.NewCStr("select_test", 1), tree.NewCStr(local.table, 1), tree.NewCStr("a", 1)))
		require.True(t, ok)
		require.Equal(t, [2]int32{local.tag, 0}, key)
	})

	t.Run("inactive enclosing scope", func(t *testing.T) {
		middle := NewBindContext(builder, outer)
		middle.bindingByTable[local.table] = &local
		child := NewBindContext(builder, middle)
		binder := &distinctOrderBinder{baseBinder: baseBinder{ctx: child, builder: builder}}
		key, ok := binder.sourceColumnIdentity(tree.NewUnresolvedName(
			tree.NewCStr(local.table, 1), tree.NewCStr("a", 1)))
		require.True(t, ok)
		require.Equal(t, [2]int32{outer.bindings[0].tag, 0}, key)
	})
}

func TestGroupConcatGroupingSetDistinctComputedIdentity(t *testing.T) {
	const selectSQL = "SELECT DISTINCT t.K + 1 AS score, LENGTH(GROUP_CONCAT(v)) AS n FROM t "
	ordinary, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t,
		selectSQL+"GROUP BY t.K ORDER BY t.K + 1")
	require.NoError(t, err)
	require.EqualValues(t, 0, firstSortColPos(t, ordinary))

	for _, groupBy := range []string{
		"GROUP BY t.K WITH ROLLUP",
		"GROUP BY GROUPING SETS ((t.K), ())",
		"GROUP BY CUBE(t.K)",
	} {
		for _, orderBy := range []string{"t.K + 1", "t.k + 1"} {
			t.Run(groupBy+"/"+orderBy, func(t *testing.T) {
				p, err := runOneStmt(newGroupConcatGroupingSetOptimizer(), t, selectSQL+groupBy+" ORDER BY "+orderBy)
				require.NoError(t, err)
				require.Equal(t, ordinary.GetQuery().Headings, p.GetQuery().Headings)
				require.Equal(t, firstSortColPos(t, ordinary), firstSortColPos(t, p))
				requireGroupConcatGroupingSetCalls(t, p.GetQuery(), 1)
			})
		}
	}
}

func requireGroupingSetMaterializedOrder(t *testing.T, query *plan.Query, perBranch, wantRand, keyIndex int, wantPos int32) {
	t.Helper()
	requireGroupConcatGroupingSetCalls(t, query, perBranch)

	// Count scalar evaluations throughout the plan, including any sort keys.
	var randCalls int
	countRand := func(expr *plan.Expr) error {
		if expr.GetF().GetFunc().GetObjName() == "rand" {
			randCalls++
		}
		return nil
	}
	for _, node := range query.Nodes {
		for _, project := range node.ProjectList {
			require.NoError(t, visitPlanExprTree(project, countRand))
		}
		for _, order := range node.OrderBy {
			require.NoError(t, visitPlanExprTree(order.Expr, countRand))
		}
	}
	require.Equal(t, wantRand, randCalls)
	requireGroupingSetSortOperand(t, query, keyIndex, wantPos)
}

func requireGroupingSetSortOperand(t *testing.T, query *plan.Query, keyIndex int, wantPos int32) {
	t.Helper()
	key := groupingSetDerivedSortKey(t, query, keyIndex)
	require.Equal(t, "+", key.GetF().GetFunc().GetObjName())
	var cols []int32
	require.NoError(t, visitPlanExprTree(key, func(expr *plan.Expr) error {
		if col := expr.GetCol(); col != nil {
			cols = append(cols, col.ColPos)
		}
		return nil
	}))
	require.Equal(t, []int32{wantPos}, cols)
}

func groupingSetDerivedSortKey(t *testing.T, query *plan.Query, keyIndex int) *plan.Expr {
	t.Helper()
	sortNodes := collectReachableSortNodes(query)
	require.Len(t, sortNodes, 1)
	require.Len(t, sortNodes[0].OrderBy, keyIndex+1)
	key := sortNodes[0].OrderBy[keyIndex].Expr
	if col := key.GetCol(); col != nil {
		// DISTINCT materializes derived order keys in a projection above
		// duplicate elimination. Follow the sort reference into that projection.
		child := query.Nodes[sortNodes[0].Children[0]]
		require.Equal(t, plan.Node_PROJECT, child.NodeType)
		require.GreaterOrEqual(t, int(col.ColPos), len(query.Headings))
		require.Less(t, int(col.ColPos), len(child.ProjectList))
		key = child.ProjectList[col.ColPos]
	}
	return key
}

func TestHavingBareRowAlias(t *testing.T) {
	for _, stmt := range []string{
		"select n_nationkey, (n_regionkey > 0) is not true as off from nation having off order by n_nationkey",
		"select n_regionkey as flag from nation having (flag) limit 1",
		"select distinct n_regionkey>0 as flag from nation having flag",
		"select 0 as flag having flag",
	} {
		p, err := buildSingleStmt(NewMockOptimizer(true), t, stmt)
		require.NoError(t, err, stmt)
		hasFilter := false
		for _, n := range p.GetQuery().Nodes {
			if !strings.Contains(stmt, "distinct") {
				require.NotEqual(t, plan.Node_AGG, n.NodeType, stmt)
			}
			hasFilter = hasFilter || n.NodeType == plan.Node_FILTER
		}
		require.True(t, hasFilter, stmt)
	}
	_, err := buildSingleStmt(NewMockOptimizer(true), t, "select n_regionkey>0 as flag,count(*) from nation having flag")
	require.Error(t, err)
}

func TestBindExistingViewCycle(t *testing.T) {
	ctx := &viewDependencyCompilerContext{MockCompilerContext: NewMockCompilerContext(false)}
	sources := map[string]string{"v1": "* from tpch.v2", "v2": "* from tpch.v1"}
	ctx.resolve = func(db, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
		data, err := json.Marshal(ViewData{
			Stmt:            "create view " + name + " as select " + sources[name],
			DefaultDatabase: "tpch",
		})
		require.NoError(t, err)
		return &plan.ObjectRef{SchemaName: "tpch", ObjName: name}, &plan.TableDef{
			DbName: "tpch", Name: name, TableType: catalog.SystemViewRel, ViewSql: &plan.ViewDef{View: string(data)},
		}, nil
	}
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	name := &tree.TableName{}
	name.SchemaName = "tpch"
	name.ObjectName = "v1"
	bind := func() error {
		_, err := builder.buildTable(name, NewBindContext(builder, nil), nil)
		return err
	}
	require.ErrorContains(t, bind(), "references itself")
	require.Empty(t, builder.activeViews)
	// A repeated reference after a failed expansion is not a cycle.
	sources["v2"] = "1 as a"
	require.NoError(t, bind())
	require.NoError(t, bind())
}
