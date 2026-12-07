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
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	planutil "github.com/matrixorigin/matrixone/pkg/sql/util"
)

func TestGuardTargetLocalExprPreservesYear(t *testing.T) {
	proc := newPlanTestProcess(t)
	builder := NewQueryBuilder(planpb.Query_UPDATE, NewMockCompilerContext(true, proc), false, false)
	column := func(pos int32, typ types.T) *planpb.Expr {
		colType := typ.ToType()
		return &planpb.Expr{
			Typ:  makePlan2Type(&colType),
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: pos}},
		}
	}
	guarded, err := builder.guardTargetLocalExpr(
		column(0, types.T_bool), column(1, types.T_year), column(2, types.T_year))
	require.NoError(t, err)
	require.Equal(t, int32(types.T_year), guarded.Typ.Id)

	input := batch.NewWithSize(3)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_bool.ToType(), proc.Mp())
	input.Vecs[1] = vector.NewVec(types.T_year.ToType(), proc.Mp())
	input.Vecs[2] = vector.NewVec(types.T_year.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(input.Vecs[0], []bool{true, false, true, false}, nil, proc.Mp()))
	require.NoError(t, vector.AppendFixedList(input.Vecs[1], []types.MoYear{69, 2026, 0, 2026},
		[]bool{false, false, true, false}, proc.Mp()))
	require.NoError(t, vector.AppendFixedList(input.Vecs[2], []types.MoYear{2020, 70, 2022, 0}, nil, proc.Mp()))
	input.SetRowCount(4)

	executor, err := colexec.NewExpressionExecutor(proc, guarded)
	require.NoError(t, err)
	defer executor.Free()
	result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_year, result.GetType().Oid)
	require.Equal(t, []types.MoYear{69, 70, 0, 0}, vector.MustFixedColWithTypeCheck[types.MoYear](result))
	require.True(t, result.GetNulls().Contains(2))
	require.Equal(t, 1, result.GetNulls().Count())
}

func TestBuildIrregularUpdateTargetProjectionUsesTargetLocalLayout(t *testing.T) {
	tableDef := &planpb.TableDef{
		Cols: []*planpb.ColDef{
			{Name: "id", Typ: planpb.Type{Id: 1}},
			{Name: "body", Typ: planpb.Type{Id: 2}},
			{Name: catalog.Row_ID, Typ: planpb.Type{Id: 3}},
		},
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id"},
		Name2ColIndex: map[string]int32{"id": 0, "body": 1, catalog.Row_ID: 2},
	}
	finalProjList := make([]*planpb.Expr, 7)
	for i := range finalProjList {
		finalProjList[i] = &planpb.Expr{Typ: planpb.Type{Id: int32(i + 10)}}
	}
	finalColName2Idx := map[string]int32{
		"f.id":                3,
		"f.body":              4,
		"f." + catalog.Row_ID: 5,
	}

	projectList, deletePkPos := buildIrregularUpdateTargetProjection(
		"f", tableDef, 99, finalProjList, finalColName2Idx, 6)
	require.Len(t, projectList, 4)
	require.Equal(t, int32(3), deletePkPos)
	for localPos, globalPos := range []int32{3, 4, 5, 6} {
		col := projectList[localPos].GetCol()
		require.NotNil(t, col)
		require.Equal(t, int32(99), col.RelPos)
		require.Equal(t, globalPos, col.ColPos)
	}

	projectList, deletePkPos = buildIrregularUpdateTargetProjection(
		"f", tableDef, 99, finalProjList, finalColName2Idx, 3)
	require.Len(t, projectList, 3)
	require.Equal(t, int32(0), deletePkPos)
}

func TestUpdateTargetScanProtectionSurvivesSpecialGuardSuspension(t *testing.T) {
	builder := &QueryBuilder{
		protectedScans:    map[int32]int{7: 1},
		updateTargetScans: map[int32]struct{}{8: {}},
	}
	require.True(t, builder.isScanProtected(7))
	require.True(t, builder.isScanProtected(8))

	restore := builder.suspendScanProtection(8)
	require.True(t, builder.isScanProtected(8))
	restore()
	require.True(t, builder.isScanProtected(8))
}

func TestClassifyUpdatePlannerError(t *testing.T) {
	ctx := context.Background()
	baseErr := moerr.NewUnsupportedDML(ctx, "multi-table update")
	typedErr := newRejectedUpdatePlannerRouteError(
		updateRouteReasonMultiTarget,
		baseErr,
	)
	require.Equal(t, baseErr.Error(), typedErr.Error())
	require.ErrorIs(t, typedErr, baseErr)

	tests := []struct {
		name       string
		err        error
		wantRoute  updatePlannerRoute
		wantReason updatePlannerRouteReason
		wantErr    error
	}{
		{
			name:       "typed rejected route",
			err:        typedErr,
			wantRoute:  updatePlannerRejected,
			wantReason: updateRouteReasonMultiTarget,
			wantErr:    baseErr,
		},
		{
			name:       "raw unsupported dml is unknown",
			err:        moerr.NewUnsupportedDML(ctx, "new shared helper route"),
			wantRoute:  updatePlannerUnknown,
			wantReason: updateRouteReasonUnknown,
		},
		{
			name:       "ordinary binder error is rejected",
			err:        moerr.NewInternalError(ctx, "binder failed"),
			wantRoute:  updatePlannerRejected,
			wantReason: updateRouteReasonBinderError,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			route, reason, gotErr := classifyUpdatePlannerError(test.err)
			require.Equal(t, test.wantRoute, route)
			require.Equal(t, test.wantReason, reason)
			if test.wantErr != nil {
				require.Same(t, test.wantErr, gotErr)
			} else {
				require.Same(t, test.err, gotErr)
			}
		})
	}
}

func TestClassifyUpdateTableResolutionError(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(
		ctx.GetContext(),
		dialect.MYSQL,
		"UPDATE nation SET n_name = 'x'",
		1,
	)
	require.NoError(t, err)
	defer stmt.Free()
	updateStmt := stmt.(*tree.Update)

	tests := []struct {
		name       string
		err        error
		wantRoute  updatePlannerRoute
		wantReason updatePlannerRouteReason
		wantText   string
	}{
		{
			name: "foreign key sentinel is rejected",
			err: moerr.NewUnsupportedDML(
				ctx.GetContext(),
				foreignKeyUnsupportedDMLCause,
			),
			wantRoute:  updatePlannerRejected,
			wantReason: updateRouteReasonForeignKey,
			wantText:   foreignKeyUnsupportedDMLMsg,
		},
		{
			name: "iceberg uses specialized planner",
			err: moerr.NewUnsupportedDML(
				ctx.GetContext(),
				icebergRowLevelDMLUnsupportedCause,
			),
			wantRoute:  updatePlannerSpecialized,
			wantReason: updateRouteReasonIceberg,
			wantText:   icebergRowLevelDMLUnsupportedMsg,
		},
		{
			name: "writable external update is rejected",
			err: moerr.NewUnsupportedDML(
				ctx.GetContext(),
				externalTableUnsupportedDMLCause,
			),
			wantRoute:  updatePlannerRejected,
			wantReason: updateRouteReasonExternalTable,
			wantText:   "invalid input: cannot insert/update/delete from external table",
		},
		{
			name: "unsupported table form is rejected",
			err: moerr.NewUnsupportedDML(
				ctx.GetContext(),
				"unsupported table type",
			),
			wantRoute:  updatePlannerRejected,
			wantReason: updateRouteReasonTableForm,
			wantText:   "unsupported DML: unsupported table type",
		},
		{
			name: "empty table name is rejected",
			err: moerr.NewUnsupportedDML(
				ctx.GetContext(),
				"empty table name",
			),
			wantRoute:  updatePlannerRejected,
			wantReason: updateRouteReasonEmptyTableName,
			wantText:   "unsupported DML: empty table name",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			classifiedErr := classifyUpdateTableResolutionError(ctx, updateStmt, test.err)
			route, reason, gotErr := classifyUpdatePlannerError(classifiedErr)
			require.Equal(t, test.wantRoute, route)
			require.Equal(t, test.wantReason, reason)
			require.Equal(t, test.wantText, gotErr.Error())
		})
	}
}

func TestBindUpdateProducesTypedPlannerRoutes(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		prepare    func(*MockOptimizer)
		wantRoute  updatePlannerRoute
		wantReason updatePlannerRouteReason
	}{
		{
			name: "foreign key metadata",
			sql:  "UPDATE nation SET n_name = 'x'",
			prepare: func(mock *MockOptimizer) {
				mock.ctxt.tables["nation"].Fkeys = []*planpb.ForeignKeyDef{{Name: "fk"}}
			},
			wantRoute:  updatePlannerModern,
			wantReason: updateRouteReasonNone,
		},
		{
			name: "irregular index column",
			sql:  "UPDATE nation SET n_comment = 'x'",
			prepare: func(mock *MockOptimizer) {
				mock.ctxt.tables["nation"].Indexes = []*planpb.IndexDef{{
					IndexName:          "idx",
					IndexTableName:     "idx_entries",
					IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
					IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
					Parts:              []string{"n_comment"},
					TableExist:         true,
				}}
			},
			wantRoute:  updatePlannerModern,
			wantReason: updateRouteReasonNone,
		},
		{
			name: "repeated writable aliases use modern planner",
			sql: "UPDATE nation a JOIN nation b ON a.n_nationkey = b.n_nationkey " +
				"SET a.n_name = 'a', b.n_comment = 'b'",
			wantRoute:  updatePlannerModern,
			wantReason: updateRouteReasonNone,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			if test.prepare != nil {
				test.prepare(mock)
			}

			stmt, err := parsers.ParseOne(
				mock.CurrentContext().GetContext(),
				dialect.MYSQL,
				test.sql,
				1,
			)
			require.NoError(t, err)
			defer stmt.Free()

			builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
			bindCtx := NewBindContext(builder, nil)
			_, err = builder.bindUpdate(stmt.(*tree.Update), bindCtx, NewDMLContext())
			if test.wantRoute == updatePlannerModern {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)

			route, reason, _ := classifyUpdatePlannerError(err)
			require.Equal(t, test.wantRoute, route, "bind error: %v", err)
			require.Equal(t, test.wantReason, reason, "bind error: %v", err)
		})
	}
}

func TestModernUpdatePlansAvoidPreInsertKeyStaging(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		prepare  func(*MockOptimizer)
		bindOnly bool
	}{
		{
			name: "single target with unique key",
			sql:  "UPDATE dept SET dname = 'x' WHERE deptno = 1",
		},
		{
			name: "multi target",
			sql: "UPDATE emp JOIN dept ON emp.deptno = dept.deptno " +
				"SET emp.ename = 'x', dept.dname = 'y'",
		},
		{
			name: "foreign key child",
			sql:  "UPDATE emp SET deptno = 2 WHERE empno = 1",
			prepare: func(mock *MockOptimizer) {
				setMockEmpDeptForeignKeyAction(
					t, mock, planpb.ForeignKeyDef_RESTRICT, planpb.ForeignKeyDef_CASCADE,
				)
			},
		},
		{
			name: "foreign key parent cascade",
			sql:  "UPDATE dept SET deptno = 2 WHERE deptno = 1",
			prepare: func(mock *MockOptimizer) {
				setMockEmpDeptForeignKeyAction(
					t, mock, planpb.ForeignKeyDef_RESTRICT, planpb.ForeignKeyDef_CASCADE,
				)
			},
		},
		{
			name:     "synchronous irregular index",
			sql:      "UPDATE nation SET n_comment = 'x' WHERE n_nationkey = 1",
			bindOnly: true,
			prepare: func(mock *MockOptimizer) {
				mock.ctxt.tables["nation"].Indexes = []*planpb.IndexDef{{
					IndexName:          "idx",
					IndexTableName:     "idx_entries",
					IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
					IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
					Parts:              []string{"n_comment"},
					TableExist:         true,
				}}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			if test.prepare != nil {
				test.prepare(mock)
			}

			var query *planpb.Query
			if test.bindOnly {
				stmt, err := parsers.ParseOne(
					mock.CurrentContext().GetContext(), dialect.MYSQL, test.sql, 1,
				)
				require.NoError(t, err)
				defer stmt.Free()
				builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
				_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
				require.NoError(t, err)
				query = builder.qry
			} else {
				logicPlan, err := runOneStmt(mock, t, test.sql)
				require.NoError(t, err)
				query = logicPlan.GetQuery()
			}
			require.NotNil(t, query)
			require.GreaterOrEqual(t, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE), 1)
			require.Zero(t, countUpdateFkPlanNodes(query, planpb.Node_PRE_INSERT_UK))
			require.Zero(t, countUpdateFkPlanNodes(query, planpb.Node_PRE_INSERT_SK))
		})
	}
}

func TestModernUpdateAllowsReadOnlyTableListSources(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "comma derived source",
			sql: "UPDATE emp, (SELECT deptno FROM dept) src " +
				"SET emp.sal = src.deptno WHERE emp.deptno = src.deptno",
		},
		{
			name: "joined derived source",
			sql: "UPDATE emp JOIN (SELECT deptno FROM dept) src ON emp.deptno = src.deptno " +
				"SET emp.sal = src.deptno",
		},
		{
			name: "joined CTE source",
			sql: "WITH src AS (SELECT deptno FROM dept) " +
				"UPDATE src JOIN emp ON src.deptno = emp.deptno SET emp.sal = src.deptno",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			logicPlan, err := runOneStmt(mock, t, test.sql)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
			require.Zero(t, countUpdateFkPlanNodes(query, planpb.Node_PRE_INSERT_UK))
			require.Zero(t, countUpdateFkPlanNodes(query, planpb.Node_PRE_INSERT_SK))
		})
	}
}

func TestReadOnlyUpdateSourcesStayOutsideGenericDMLTargets(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(
		mock.CurrentContext().GetContext(), dialect.MYSQL,
		"UPDATE nation, (SELECT deptno FROM dept) src SET nation.n_comment = 'x'", 1,
	)
	require.NoError(t, err)
	defer stmt.Free()

	update := stmt.(*tree.Update)
	dmlCtx := NewDMLContext()
	require.NoError(t, dmlCtx.ResolveUpdateTables(mock.CurrentContext(), update))
	require.True(t, dmlCtx.hasReadOnlySource)
	require.Equal(t, []string{"nation"}, dmlCtx.aliases)
	require.ErrorContains(t, NewDMLContext().ResolveTables(
		mock.CurrentContext(), update.Tables, update.With, nil, false,
	), "unsupported table type")

	_, err = runOneStmt(mock, t,
		"WITH src AS (SELECT deptno FROM dept) UPDATE src SET deptno = 1")
	require.ErrorContains(t, err, "not updatable")
}

func TestBindUpdateRejectsOverlappingForeignKeyMutationTargets(t *testing.T) {
	bindDirect := func(t *testing.T, mock *MockOptimizer, sql string) error {
		t.Helper()
		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
		_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
		return err
	}
	assertRejected := func(t *testing.T, err error) {
		t.Helper()
		require.ErrorContains(t, err, "overlapping update paths for table 'emp'")
		route, reason, _ := classifyUpdatePlannerError(err)
		require.Equal(t, updatePlannerRejected, route)
		require.Equal(t, updateRouteReasonForeignKey, reason)
	}

	for _, action := range []planpb.ForeignKeyDef_RefAction{
		planpb.ForeignKeyDef_CASCADE,
		planpb.ForeignKeyDef_SET_NULL,
	} {
		t.Run(action.String()+" overlaps explicit child target", func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			setMockEmpDeptForeignKeyAction(
				t, mock, planpb.ForeignKeyDef_RESTRICT, action)
			err := bindDirect(
				t,
				mock,
				"UPDATE dept d JOIN emp e ON d.deptno = e.deptno "+
					"SET d.deptno = 2, e.sal = 5",
			)
			assertRejected(t, err)
		})
	}

	t.Run("two parent targets cascade to one child", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		setMockEmpDeptForeignKeyAction(
			t, mock, planpb.ForeignKeyDef_RESTRICT, planpb.ForeignKeyDef_CASCADE)

		emp := mock.ctxt.tables["emp"]
		nation := mock.ctxt.tables["nation"]
		require.NotNil(t, emp)
		require.NotNil(t, nation)
		emp.Fkeys = append(emp.Fkeys, &planpb.ForeignKeyDef{
			Name:        "fk_emp_nation",
			Cols:        []uint64{emp.Cols[5].ColId},
			ForeignTbl:  nation.TblId,
			ForeignCols: []uint64{nation.Cols[0].ColId},
			OnUpdate:    planpb.ForeignKeyDef_CASCADE,
		})
		nation.RefChildTbls = []uint64{emp.TblId}

		err := bindDirect(
			t,
			mock,
			"UPDATE dept d JOIN nation n ON d.deptno = n.n_nationkey "+
				"SET d.deptno = 2, n.n_nationkey = 3",
		)
		assertRejected(t, err)
	})

	t.Run("diamond cascade rejects duplicate grandchild writer", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		setMockEmpDeptForeignKeyAction(
			t, mock, planpb.ForeignKeyDef_RESTRICT, planpb.ForeignKeyDef_CASCADE)

		dept := mock.ctxt.tables["dept"]
		emp := mock.ctxt.tables["emp"]
		nation := mock.ctxt.tables["nation"]
		grandchild := mock.ctxt.tables["nation2"]
		require.NotNil(t, nation)
		require.NotNil(t, grandchild)

		setTableID := func(name string, tableDef *planpb.TableDef, tableID uint64) {
			delete(mock.ctxt.id2name, tableDef.TblId)
			tableDef.TblId = tableID
			mock.ctxt.id2name[tableID] = name
			mock.ctxt.objects[name].Obj = int64(tableID)
		}
		setTableID("nation", nation, 88890)
		setTableID("nation2", grandchild, 88891)

		deptKey := dept.Cols[dept.Name2ColIndex["deptno"]].ColId
		empKey := emp.Fkeys[0].Cols[0]
		nationKey := nation.Cols[nation.Name2ColIndex["n_nationkey"]].ColId
		grandchildKey := grandchild.Cols[grandchild.Name2ColIndex["n_nationkey"]].ColId
		nation.Fkeys = append(nation.Fkeys, &planpb.ForeignKeyDef{
			Name: "fk_nation_dept", Cols: []uint64{nationKey},
			ForeignTbl: dept.TblId, ForeignCols: []uint64{deptKey},
			OnUpdate: planpb.ForeignKeyDef_CASCADE,
		})
		dept.RefChildTbls = append(dept.RefChildTbls, nation.TblId)

		emp.RefChildTbls = []uint64{grandchild.TblId}
		nation.RefChildTbls = []uint64{grandchild.TblId}
		grandchild.Fkeys = []*planpb.ForeignKeyDef{
			{
				Name: "fk_grandchild_emp", Cols: []uint64{grandchildKey},
				ForeignTbl: emp.TblId, ForeignCols: []uint64{empKey},
				OnUpdate: planpb.ForeignKeyDef_CASCADE,
			},
			{
				Name: "fk_grandchild_nation", Cols: []uint64{grandchildKey},
				ForeignTbl: nation.TblId, ForeignCols: []uint64{nationKey},
				OnUpdate: planpb.ForeignKeyDef_CASCADE,
			},
		}

		err := bindDirect(t, mock, "UPDATE dept SET deptno = deptno + 1")
		require.ErrorContains(t, err, "overlapping update paths for table 'nation2'")
		route, reason, _ := classifyUpdatePlannerError(err)
		require.Equal(t, updatePlannerRejected, route)
		require.Equal(t, updateRouteReasonForeignKey, reason)
	})
}

func TestUpdateIrregularIndexLocksBeforeMaintenanceFanout(t *testing.T) {
	for _, test := range []struct {
		name      string
		algo      string
		tableType string
	}{
		{name: "ivfflat", algo: catalog.MoIndexIvfFlatAlgo.ToString(), tableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
		{name: "fulltext", algo: catalog.MOIndexFullTextAlgo.ToString(), tableType: catalog.FullTextIndex_TblType},
		{name: "master", algo: catalog.MOIndexMasterAlgo.ToString()},
	} {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			baseTable := mock.ctxt.tables["nation"]
			baseTable.Indexes = []*planpb.IndexDef{{
				IndexName:          "idx_irregular",
				IndexTableName:     "idx_irregular_entries",
				IndexAlgo:          test.algo,
				IndexAlgoTableType: test.tableType,
				Parts:              []string{"n_comment"},
				TableExist:         true,
			}}

			stmt, err := parsers.ParseOne(
				mock.CurrentContext().GetContext(),
				dialect.MYSQL,
				"UPDATE nation SET n_comment = 'updated' WHERE n_nationkey = 1",
				1,
			)
			require.NoError(t, err)
			defer stmt.Free()

			builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
			rootID, err := builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
			require.NoError(t, err)

			query := builder.qry
			require.Len(t, builder.irregularUpdateMaints, 1)
			maintenanceSinkID := query.Steps[builder.irregularUpdateMaints[0].sourceStep]
			require.Equal(t, planpb.Node_SINK, query.Nodes[maintenanceSinkID].NodeType)

			visited := make(map[int32]struct{})
			var findBaseTableLock func(int32) int32
			findBaseTableLock = func(nodeID int32) int32 {
				if _, ok := visited[nodeID]; ok {
					return -1
				}
				visited[nodeID] = struct{}{}
				node := query.Nodes[nodeID]
				if node.NodeType == planpb.Node_LOCK_OP {
					for _, target := range node.LockTargets {
						if target.TableId == baseTable.TblId {
							return nodeID
						}
					}
				}
				for _, childID := range node.Children {
					if lockID := findBaseTableLock(childID); lockID >= 0 {
						return lockID
					}
				}
				for _, sourceStep := range node.SourceStep {
					if lockID := findBaseTableLock(query.Steps[sourceStep]); lockID >= 0 {
						return lockID
					}
				}
				return -1
			}

			lockID := findBaseTableLock(maintenanceSinkID)
			require.NotEqual(t, int32(-1), lockID,
				"all irregular-index maintenance branches must wait for the base-table lock")
			require.Len(t, query.Nodes[lockID].Children, 1)
			expectedImageCols := len(query.Nodes[query.Nodes[lockID].Children[0]].ProjectList)
			require.Greater(t, expectedImageCols, 1)
			globalSinkID := int32(-1)
			for nodeID, node := range query.Nodes {
				if node.NodeType == planpb.Node_SINK && len(node.Children) == 1 && node.Children[0] == lockID {
					globalSinkID = int32(nodeID)
					break
				}
			}
			require.NotEqual(t, int32(-1), globalSinkID)
			require.Len(t, query.Nodes[globalSinkID].ProjectList, expectedImageCols)

			baseLockCount := 0
			for _, node := range query.Nodes {
				for _, target := range node.LockTargets {
					if target.TableId == baseTable.TblId {
						baseLockCount++
					}
				}
			}
			require.Equal(t, 1, baseLockCount, "the existing base lock must be moved, not duplicated")

			// A graph-only lock-order fix can still lose non-lock row-image columns
			// during remapping, making RETURNING and irregular-index projections index
			// beyond the LOCK_OP batch. Exercise that boundary and require the lock gate
			// and its shared sink to retain the complete final-row image.
			builder.qry.Steps = append(builder.qry.Steps, rootID)
			query, err = builder.createQuery()
			require.NoError(t, err)
			lockNode := query.Nodes[lockID]
			require.GreaterOrEqual(t, len(lockNode.ProjectList), expectedImageCols)
			require.Len(t, query.Nodes[globalSinkID].ProjectList, expectedImageCols)
			for i, expr := range query.Nodes[globalSinkID].ProjectList {
				col := expr.GetCol()
				require.NotNil(t, col)
				require.Less(t, col.ColPos, int32(len(lockNode.ProjectList)))
				require.Equal(t, int32(i), col.ColPos,
					"the shared sink must preserve the final-row-image column order")
				require.Equal(t, lockNode.ProjectList[i].Typ.Id, expr.Typ.Id)
			}
		})
	}
}

func TestUpdateIrregularIndexLockPreservesMultiTargetSelectors(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	mock.ctxt.tables["nation"].Indexes = []*planpb.IndexDef{{
		IndexName:      "idx_master",
		IndexTableName: "idx_master_entries",
		IndexAlgo:      catalog.MOIndexMasterAlgo.ToString(),
		Parts:          []string{"n_name", "n_comment"},
		TableExist:     true,
	}}

	stmt, err := parsers.ParseOne(
		mock.CurrentContext().GetContext(),
		dialect.MYSQL,
		"UPDATE nation n JOIN nation2 n2 ON n.n_nationkey = n2.n_nationkey "+
			"SET n.n_name = 'changed', n2.n_comment = 'z'",
		1,
	)
	require.NoError(t, err)
	defer stmt.Free()

	builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
	rootID, err := builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
	require.NoError(t, err)
	builder.qry.Steps = append(builder.qry.Steps, rootID)
	query, err := builder.createQuery()
	require.NoError(t, err)

	var multiUpdate *planpb.Node
	for _, node := range query.Nodes {
		if node.NodeType == planpb.Node_MULTI_UPDATE {
			multiUpdate = node
			break
		}
	}
	require.NotNil(t, multiUpdate)
	require.Len(t, multiUpdate.Children, 1)
	input := query.Nodes[multiUpdate.Children[0]]
	require.Equal(t, planpb.Node_SINK_SCAN, input.NodeType)
	require.Len(t, input.SourceStep, 1)
	sharedSink := query.Nodes[query.Steps[input.SourceStep[0]]]
	require.Equal(t, planpb.Node_SINK, sharedSink.NodeType)
	for i, expr := range sharedSink.ProjectList {
		col := expr.GetCol()
		require.NotNil(t, col)
		require.Equal(t, int32(i), col.ColPos,
			"multi-target selectors and row-image columns must keep their physical positions")
	}
	mainTargets := 0
	for _, updateCtx := range multiUpdate.UpdateCtxList {
		if !updateCtx.DedupByTargetRowId || updateCtx.TableDef == nil ||
			(updateCtx.TableDef.Name != "nation" && updateCtx.TableDef.Name != "nation2") {
			continue
		}
		mainTargets++
		require.Len(t, updateCtx.DeleteCols, 4)
		rowNumberPos := updateCtx.DeleteCols[2].ColPos
		activePos := updateCtx.DeleteCols[3].ColPos
		require.GreaterOrEqual(t, rowNumberPos, int32(0))
		require.Less(t, rowNumberPos, int32(len(input.ProjectList)))
		require.GreaterOrEqual(t, activePos, int32(0))
		require.Less(t, activePos, int32(len(input.ProjectList)))
		require.Equal(t, int32(types.T_int64), input.ProjectList[rowNumberPos].Typ.Id)
		require.Equal(t, int32(types.T_bool), input.ProjectList[activePos].Typ.Id)
	}
	require.Equal(t, 2, mainTargets)
}

func TestUpdateWithoutIrregularIndexKeepsLockAtDMLInput(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	baseTable := mock.ctxt.tables["nation"]
	stmt, err := parsers.ParseOne(
		mock.CurrentContext().GetContext(),
		dialect.MYSQL,
		"UPDATE nation SET n_name = 'updated' WHERE n_nationkey = 1",
		1,
	)
	require.NoError(t, err)
	defer stmt.Free()

	builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
	rootID, err := builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
	require.NoError(t, err)

	root := builder.qry.Nodes[rootID]
	require.Equal(t, planpb.Node_MULTI_UPDATE, root.NodeType)
	require.Len(t, root.Children, 1)
	lockNode := builder.qry.Nodes[root.Children[0]]
	require.Equal(t, planpb.Node_LOCK_OP, lockNode.NodeType)
	require.NotEmpty(t, lockNode.LockTargets)
	require.Equal(t, baseTable.TblId, lockNode.LockTargets[0].TableId)
}

func TestBindUpdateForeignKeyRoutingByAffectedColumns(t *testing.T) {
	prepareEmpDept := func(mock *MockOptimizer) {
		emp := mock.ctxt.tables["emp"]
		dept := mock.ctxt.tables["dept"]
		require.NotEmpty(t, emp.Fkeys)
		emp.TblId = 88887
		emp.Fkeys[0].ForeignTbl = dept.TblId
		emp.Fkeys[0].ForeignCols = []uint64{0}
		dept.RefChildTbls = []uint64{emp.TblId}
		mock.ctxt.id2name[emp.TblId] = "emp"
	}
	disableForeignKeyChecks := func(mock *MockOptimizer) {
		mock.ctxt.SetContext(context.WithValue(
			mock.ctxt.GetContext(),
			defines.DisableFkCheck{},
			true,
		))
	}

	t.Run("unrelated child column uses multi update without parent probe", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		logicPlan, err := runOneStmt(mock, t, "UPDATE emp SET sal = 1")
		require.NoError(t, err)

		hasMultiUpdate := false
		hasParentScan := false
		parentID := mock.ctxt.tables["dept"].TblId
		for _, node := range logicPlan.GetQuery().Nodes {
			hasMultiUpdate = hasMultiUpdate || node.NodeType == planpb.Node_MULTI_UPDATE
			hasParentScan = hasParentScan ||
				(node.NodeType == planpb.Node_TABLE_SCAN &&
					node.TableDef != nil &&
					node.TableDef.TblId == parentID)
		}
		require.True(t, hasMultiUpdate)
		require.False(t, hasParentScan)
	})

	t.Run("nullable unique update on child table avoids separate preinsert", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		logicPlan, err := runOneStmt(mock, t, "UPDATE emp SET ename = 'x'")
		require.NoError(t, err)

		query := logicPlan.GetQuery()
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
		require.Equal(t, 0, countUpdateFkPlanNodes(query, planpb.Node_PRE_INSERT_UK))
		require.Equal(t, 0, countUpdateFkMarkJoins(query))
	})

	t.Run("affected child column uses multi update with parent mark join", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		logicPlan, err := runOneStmt(mock, t, "UPDATE emp SET deptno = 2")
		require.NoError(t, err)

		hasMultiUpdate := false
		hasParentScan := false
		hasMarkJoin := false
		hasAssert := false
		parentID := mock.ctxt.tables["dept"].TblId
		for _, node := range logicPlan.GetQuery().Nodes {
			hasMultiUpdate = hasMultiUpdate || node.NodeType == planpb.Node_MULTI_UPDATE
			hasParentScan = hasParentScan ||
				(node.NodeType == planpb.Node_TABLE_SCAN &&
					node.TableDef != nil &&
					node.TableDef.TblId == parentID)
			hasMarkJoin = hasMarkJoin ||
				(node.NodeType == planpb.Node_JOIN && node.JoinType == planpb.Node_MARK)
			for _, filter := range node.FilterList {
				if filter.GetF() != nil && filter.GetF().Func.ObjName == "assert" {
					hasAssert = true
				}
			}
		}
		require.True(t, hasMultiUpdate)
		require.True(t, hasParentScan)
		require.True(t, hasMarkJoin)
		require.True(t, hasAssert)
		require.True(t, updateFkPlanContainsTypedAssert(
			logicPlan.GetQuery(),
			foreignKeyNoReferencedRowAssert,
		))
	})

	t.Run("irregular index child foreign key update keeps typed error", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		mock.ctxt.tables["emp"].Indexes = []*planpb.IndexDef{{
			IndexName: "idx",
			IndexAlgo: catalog.MoIndexIvfFlatAlgo.ToString(),
			Parts:     []string{"sal"},
		}}

		logicPlan, err := runOneStmt(mock, t, "UPDATE emp SET deptno = 2, sal = 1")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
		require.Equal(t, 1, countUpdateFkAsserts(query))
		require.True(t, updateFkPlanScansTable(query, mock.ctxt.tables["dept"].TblId))
		require.True(t, updateFkPlanContainsTypedAssert(
			query,
			foreignKeyNoReferencedRowAssert,
		))
	})

	t.Run("auto increment child key uses modern final row validation", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		emp := mock.ctxt.tables["emp"]
		for _, col := range emp.Cols {
			if col.Name == "deptno" {
				col.Typ.AutoIncr = true
			}
		}

		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(),
			dialect.MYSQL,
			"UPDATE emp SET deptno = if(empno = 1, null, deptno)",
			1,
		)
		require.NoError(t, err)
		defer stmt.Free()

		builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
		_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
		require.NoError(t, err)
		require.Equal(t, 1, countUpdateFkPlanNodes(builder.qry, planpb.Node_PRE_INSERT))
		require.Equal(t, 1, countUpdateFkAsserts(builder.qry))
	})

	t.Run("disabled checks keep auto increment child key on modern route", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		disableForeignKeyChecks(mock)
		emp := mock.ctxt.tables["emp"]
		for _, col := range emp.Cols {
			if col.Name == "deptno" {
				col.Typ.AutoIncr = true
			}
		}

		logicPlan, err := runOneStmt(
			mock,
			t,
			"UPDATE emp SET deptno = if(empno = 1, null, deptno)",
		)
		require.NoError(t, err)

		query := logicPlan.GetQuery()
		require.True(t, query.GetHasForeignKeyAction())
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_PRE_INSERT))
		require.Equal(t, 0, countUpdateFkMarkJoins(query))
	})

	t.Run("multi target auto increment child key stays modern", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		for _, col := range mock.ctxt.tables["emp"].Cols {
			if col.Name == "deptno" {
				col.Typ.AutoIncr = true
			}
		}

		logicPlan, err := runOneStmt(mock, t,
			"UPDATE emp, dept SET emp.deptno = DEFAULT, dept.loc = 'changed' "+
				"WHERE emp.deptno = dept.deptno")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_PRE_INSERT))
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
		var preInsert *planpb.Node
		for _, node := range query.Nodes {
			if node.NodeType == planpb.Node_PRE_INSERT {
				preInsert = node
				break
			}
		}
		require.NotNil(t, preInsert)
		require.True(t, preInsert.PreInsertCtx.HasTargetSelector)
		require.Len(t, preInsert.Children, 1)
		inputCols := int32(len(query.Nodes[preInsert.Children[0]].ProjectList))
		require.Less(t, preInsert.PreInsertCtx.TargetRowNumberCol, inputCols)
		require.Less(t, preInsert.PreInsertCtx.TargetActiveCol, inputCols)
		require.Less(t, preInsert.PreInsertCtx.TargetRowIdCol, inputCols)
	})

	t.Run("affected restricted parent key stays modern with child probe", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)

		logicPlan, err := runOneStmt(mock, t, "UPDATE dept SET deptno = 2")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
		require.Equal(t, 1, countUpdateFkMarkJoins(query))
		require.Equal(t, 1, countUpdateFkAsserts(query))
		require.True(t, updateFkPlanContainsFunc(query, "<=>"))
		require.True(t, updateFkPlanContainsTypedAssert(
			query,
			foreignKeyRowIsReferencedAssert,
		))
	})

	t.Run("delete restricted parent carries typed fk assert", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)

		logicPlan, err := runOneStmt(mock, t, "DELETE FROM dept WHERE deptno = 2")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.True(t, updateFkPlanContainsTypedAssert(
			query,
			foreignKeyRowIsReferencedAssert,
		))
	})

	t.Run("set default preserves restrict compatibility on modern path", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		mock.ctxt.tables["emp"].Fkeys[0].OnUpdate = planpb.ForeignKeyDef_SET_DEFAULT

		logicPlan, err := runOneStmt(mock, t, "UPDATE dept SET deptno = 2")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
		require.Equal(t, 1, countUpdateFkMarkJoins(query))
		require.Equal(t, 1, countUpdateFkAsserts(query))
	})

	for _, test := range []struct {
		name   string
		action planpb.ForeignKeyDef_RefAction
	}{
		{name: "cascade parent key builds child multi update", action: planpb.ForeignKeyDef_CASCADE},
		{name: "set null parent key builds child multi update", action: planpb.ForeignKeyDef_SET_NULL},
	} {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			prepareEmpDept(mock)
			emp := mock.ctxt.tables["emp"]
			emp.Fkeys[0].OnUpdate = test.action

			logicPlan, err := runOneStmt(mock, t, "UPDATE dept SET deptno = 2")
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.Equal(t, 2, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
			require.True(t, query.HasForeignKeyAction)
			require.True(t, updateFkPlanContainsFunc(query, "<=>"))
			hasIndexedParentUpdate := false
			for _, node := range query.Nodes {
				if node.NodeType == planpb.Node_MULTI_UPDATE && len(node.UpdateCtxList) > 1 {
					hasIndexedParentUpdate = true
				}
				if node.NodeType != planpb.Node_MULTI_UPDATE {
					continue
				}
				if len(node.UpdateCtxList) > 0 && node.UpdateCtxList[0].ObjRef.ObjName == "emp" {
					require.Len(t, node.UpdateCtxList, 1,
						"cascade must not rewrite child indexes whose key parts are unchanged")
					for _, updateCtx := range node.UpdateCtxList {
						require.True(t, updateCtx.IgnoreAffectedRows)
					}
				}
				if len(node.UpdateCtxList) > 0 && node.UpdateCtxList[0].ObjRef.ObjName == "dept" {
					for _, updateCtx := range node.UpdateCtxList {
						require.False(t, updateCtx.IgnoreAffectedRows)
					}
				}
			}
			require.True(t, hasIndexedParentUpdate)
		})
	}

	for _, test := range []struct {
		name    string
		prepare func(*MockOptimizer)
	}{
		{
			name: "generated unique collision requires complete child row closure",
			prepare: func(mock *MockOptimizer) {
				setMockGeneratedColumn(t, mock, "emp", "sal", "deptno")
				mock.ctxt.tables["emp"].Indexes = append(mock.ctxt.tables["emp"].Indexes, &planpb.IndexDef{
					IndexName: "uk_sal", Parts: []string{"sal"}, Unique: true,
				})
			},
		},
		{
			name: "parent child width mismatch requires assignment cast",
			prepare: func(mock *MockOptimizer) {
				requireMockColumn(t, mock, "emp", "deptno").Typ.Width = 16
			},
		},
		{
			name: "composite cluster by dependency requires recomputation",
			prepare: func(mock *MockOptimizer) {
				emp := mock.ctxt.tables["emp"]
				emp.ClusterBy = &planpb.ClusterByDef{
					Name: planutil.BuildCompositeClusterByColumnName([]string{"deptno", "empno"}),
				}
			},
		},
		{
			name: "on update feeding generated column requires dependency closure",
			prepare: func(mock *MockOptimizer) {
				setMockOnUpdateExpr(t, mock, "emp", "job", "changed")
				setMockGeneratedColumn(t, mock, "emp", "ename", "job")
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			prepareEmpDept(mock)
			mock.ctxt.tables["emp"].Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE
			test.prepare(mock)

			stmt, err := parsers.ParseOne(
				mock.CurrentContext().GetContext(),
				dialect.MYSQL,
				"UPDATE dept SET deptno = 2",
				1,
			)
			require.NoError(t, err)
			defer stmt.Free()

			builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
			_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
			require.ErrorContains(t, err, "complete child update row closure")
			route, reason, _ := classifyUpdatePlannerError(err)
			require.Equal(t, updatePlannerRejected, route)
			require.Equal(t, updateRouteReasonForeignKey, reason)
		})
	}

	t.Run("disabled checks skip child probe and parent fallback", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		mock.ctxt.SetContext(context.WithValue(
			mock.ctxt.GetContext(),
			defines.DisableFkCheck{},
			true,
		))

		for _, sql := range []string{
			"UPDATE emp SET deptno = 2",
			"UPDATE dept SET deptno = 2",
		} {
			logicPlan, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			require.Equal(t, 0, countUpdateFkMarkJoins(logicPlan.GetQuery()))
			require.Equal(t, 1, countUpdateFkPlanNodes(logicPlan.GetQuery(), planpb.Node_MULTI_UPDATE))
		}
	})

	t.Run("unrelated referenced parent column stays modern", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)

		logicPlan, err := runOneStmt(mock, t, "UPDATE dept SET loc = 'x'")
		require.NoError(t, err)
		require.Equal(t, 1, countUpdateFkPlanNodes(logicPlan.GetQuery(), planpb.Node_MULTI_UPDATE))
		require.Equal(t, 0, countUpdateFkMarkJoins(logicPlan.GetQuery()))
	})

	t.Run("only affected constraint is probed", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		emp := mock.ctxt.tables["emp"]
		emp.Fkeys = append(emp.Fkeys, &planpb.ForeignKeyDef{
			Name:        "fk_mgr",
			Cols:        []uint64{3},
			ForeignTbl:  mock.ctxt.tables["dept"].TblId,
			ForeignCols: []uint64{0},
		})

		logicPlan, err := runOneStmt(mock, t, "UPDATE emp SET deptno = 2")
		require.NoError(t, err)
		require.Equal(t, 1, countUpdateFkMarkJoins(logicPlan.GetQuery()))
		require.Equal(t, 1, countUpdateFkAsserts(logicPlan.GetQuery()))
		require.True(t, updateFkPlanContainsTypedAssert(
			logicPlan.GetQuery(),
			foreignKeyNoReferencedRowAssert,
		))
		require.True(t, updateFkPlanContainsFunc(logicPlan.GetQuery(), "<=>"))
	})

	t.Run("parent cascade changing another child foreign key is rejected", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		emp := mock.ctxt.tables["emp"]
		emp.Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE
		otherParent := mock.ctxt.tables["nation"]
		emp.Fkeys = append(emp.Fkeys, &planpb.ForeignKeyDef{
			Name:        "fk_emp_other_parent",
			Cols:        []uint64{7},
			ForeignTbl:  otherParent.TblId,
			ForeignCols: []uint64{0},
		})

		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(),
			dialect.MYSQL,
			"UPDATE dept SET deptno = 2",
			1,
		)
		require.NoError(t, err)
		defer stmt.Free()

		builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
		_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
		require.ErrorContains(t, err, "child column constrained by another foreign key")
		route, _, _ := classifyUpdatePlannerError(err)
		require.Equal(t, updatePlannerRejected, route)
	})
}

func TestBindUpdateParentForeignKeySafetyGates(t *testing.T) {
	prepareEmpDept := func(mock *MockOptimizer, action planpb.ForeignKeyDef_RefAction) {
		setMockEmpDeptForeignKeyAction(t, mock, planpb.ForeignKeyDef_RESTRICT, action)
	}

	for _, action := range []planpb.ForeignKeyDef_RefAction{
		planpb.ForeignKeyDef_RESTRICT,
		planpb.ForeignKeyDef_CASCADE,
		planpb.ForeignKeyDef_SET_NULL,
	} {
		t.Run("optimistic "+action.String(), func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			prepareEmpDept(mock, action)
			setMockTxnMode(mock, txnpb.TxnMode_Optimistic)

			stmt, err := parsers.ParseOne(
				mock.CurrentContext().GetContext(), dialect.MYSQL,
				"UPDATE dept SET deptno = 2", 1)
			require.NoError(t, err)
			defer stmt.Free()

			builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
			_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
			require.ErrorContains(t, err, "optimistic transaction")
			route, reason, _ := classifyUpdatePlannerError(err)
			require.Equal(t, updatePlannerRejected, route)
			require.Equal(t, updateRouteReasonForeignKey, reason)
		})
	}

	t.Run("cascade changing child primary key uses modern multi update", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock, planpb.ForeignKeyDef_CASCADE)
		emp := mock.ctxt.tables["emp"]
		emp.Pkey = &planpb.PrimaryKeyDef{
			Names:       []string{"deptno"},
			PkeyColName: "deptno",
		}

		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(), dialect.MYSQL,
			"UPDATE dept SET deptno = 2", 1)
		require.NoError(t, err)
		defer stmt.Free()

		builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
		_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
		require.NoError(t, err)
		require.True(t, builder.qry.GetHasForeignKeyAction())
		require.GreaterOrEqual(t, countUpdateFkPlanNodes(builder.qry, planpb.Node_MULTI_UPDATE), 2)
		require.True(t, slices.ContainsFunc(builder.qry.Nodes, func(node *planpb.Node) bool {
			if node.NodeType != planpb.Node_MULTI_UPDATE {
				return false
			}
			for _, updateCtx := range node.UpdateCtxList {
				if updateCtx.TableDef != nil && updateCtx.TableDef.TblId == emp.TblId {
					return len(updateCtx.InsertCols) > 0 && len(updateCtx.DeleteCols) >= 2
				}
			}
			return false
		}), "the child primary-key transition must be owned by a modern MULTI_UPDATE context")
	})

	t.Run("child primary key cascade preserves rows missing nullable secondary index entries", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock, planpb.ForeignKeyDef_CASCADE)
		emp := mock.ctxt.tables["emp"]
		emp.Pkey = &planpb.PrimaryKeyDef{Names: []string{"deptno"}, PkeyColName: "deptno"}
		payloadPos := int32(slices.IndexFunc(emp.Cols, func(col *planpb.ColDef) bool {
			return col.Name == "ename"
		}))
		deptnoPos := int32(slices.IndexFunc(emp.Cols, func(col *planpb.ColDef) bool {
			return col.Name == "deptno"
		}))
		require.GreaterOrEqual(t, payloadPos, int32(0))
		require.GreaterOrEqual(t, deptnoPos, int32(0))
		const indexTableName = "__mo_index_emp_nullable_payload"
		emp.Indexes = append(emp.Indexes, &planpb.IndexDef{
			IndexName: "idx_emp_nullable_payload", IndexTableName: indexTableName,
			Parts: []string{"ename"}, TableExist: true,
		})
		const indexTableID = uint64(88894)
		indexTableDef := &planpb.TableDef{
			Name: indexTableName, TblId: indexTableID,
			Cols: []*planpb.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: emp.Cols[payloadPos].Typ},
				{Name: catalog.IndexTablePrimaryColName, Typ: emp.Cols[deptnoPos].Typ},
				{Name: catalog.Row_ID, Typ: planpb.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &planpb.PrimaryKeyDef{
				Names:       []string{catalog.IndexTablePrimaryColName},
				PkeyColName: catalog.IndexTablePrimaryColName,
			},
			Name2ColIndex: map[string]int32{
				catalog.IndexTableIndexColName: 0, catalog.IndexTablePrimaryColName: 1, catalog.Row_ID: 2,
			},
		}
		mock.ctxt.tables[indexTableName] = indexTableDef
		mock.ctxt.objects[indexTableName] = &planpb.ObjectRef{
			Obj: int64(indexTableID), ObjName: indexTableName,
		}
		mock.ctxt.id2name[indexTableID] = indexTableName

		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(), dialect.MYSQL, "UPDATE dept SET deptno = 2", 1)
		require.NoError(t, err)
		defer stmt.Free()
		builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
		_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
		require.NoError(t, err)

		require.True(t, slices.ContainsFunc(builder.qry.Nodes, func(node *planpb.Node) bool {
			if node.NodeType != planpb.Node_JOIN || node.JoinType != planpb.Node_LEFT || len(node.Children) != 2 {
				return false
			}
			right := builder.qry.Nodes[node.Children[1]]
			return right.NodeType == planpb.Node_TABLE_SCAN && right.TableDef != nil &&
				right.TableDef.TblId == indexTableID
		}), "nullable secondary-index lookup must not filter the base child cascade row")
	})

	t.Run("child primary key cascade keeps RTree geometry payload", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock, planpb.ForeignKeyDef_CASCADE)
		emp := mock.ctxt.tables["emp"]
		emp.Pkey = &planpb.PrimaryKeyDef{
			Names:       []string{"deptno"},
			PkeyColName: "deptno",
		}
		geometryPos := int32(slices.IndexFunc(emp.Cols, func(col *planpb.ColDef) bool {
			return col.Name == "ename"
		}))
		deptnoPos := int32(slices.IndexFunc(emp.Cols, func(col *planpb.ColDef) bool {
			return col.Name == "deptno"
		}))
		require.GreaterOrEqual(t, geometryPos, int32(0))
		require.GreaterOrEqual(t, deptnoPos, int32(0))
		emp.Cols[geometryPos].Typ = planpb.Type{Id: int32(types.T_geometry)}
		const indexTableName = "__mo_index_emp_geometry"
		emp.Indexes = append(emp.Indexes, &planpb.IndexDef{
			IndexName:      "idx_emp_geometry",
			IndexTableName: indexTableName,
			IndexAlgo:      catalog.MoIndexRTreeAlgo.ToString(),
			Parts: []string{
				"ename",
				catalog.CreateAlias("deptno"),
			},
			TableExist: true,
		})
		indexTableID := uint64(88892)
		indexTableDef := &planpb.TableDef{
			Name:  indexTableName,
			TblId: indexTableID,
			Cols: []*planpb.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: emp.Cols[geometryPos].Typ},
				{Name: catalog.IndexTablePrimaryColName, Typ: emp.Cols[deptnoPos].Typ},
				{Name: catalog.Row_ID, Typ: planpb.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &planpb.PrimaryKeyDef{
				Names:       []string{catalog.IndexTablePrimaryColName},
				PkeyColName: catalog.IndexTablePrimaryColName,
			},
			Name2ColIndex: map[string]int32{
				catalog.IndexTableIndexColName:   0,
				catalog.IndexTablePrimaryColName: 1,
				catalog.Row_ID:                   2,
			},
		}
		mock.ctxt.tables[indexTableName] = indexTableDef
		mock.ctxt.objects[indexTableName] = &planpb.ObjectRef{
			Obj: int64(indexTableID), ObjName: indexTableName,
		}
		mock.ctxt.id2name[indexTableID] = indexTableName

		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(), dialect.MYSQL,
			"UPDATE dept SET deptno = 2", 1)
		require.NoError(t, err)
		defer stmt.Free()
		builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
		_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
		require.NoError(t, err)

		found := false
		for _, node := range builder.qry.Nodes {
			if node.NodeType != planpb.Node_MULTI_UPDATE || len(node.Children) != 1 {
				continue
			}
			lockNode := builder.qry.Nodes[node.Children[0]]
			if lockNode.NodeType != planpb.Node_LOCK_OP || len(lockNode.Children) != 1 {
				continue
			}
			inputProject := builder.qry.Nodes[lockNode.Children[0]]
			for _, updateCtx := range node.UpdateCtxList {
				if updateCtx.TableDef == nil || updateCtx.TableDef.TblId != indexTableID {
					continue
				}
				require.Len(t, updateCtx.InsertCols, 2)
				geometryPayloadPos := updateCtx.InsertCols[0].ColPos
				newPrimaryKeyPos := updateCtx.InsertCols[1].ColPos
				require.Equal(t, int32(types.T_geometry), inputProject.ProjectList[geometryPayloadPos].Typ.Id)
				require.Equal(t, emp.Cols[deptnoPos].Typ.Id, inputProject.ProjectList[newPrimaryKeyPos].Typ.Id)
				found = true
			}
		}
		require.True(t, found, "child cascade must maintain the RTree hidden table")
	})

	t.Run("child primary key cascade validates child check constraint", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock, planpb.ForeignKeyDef_CASCADE)
		emp := mock.ctxt.tables["emp"]
		emp.Pkey = &planpb.PrimaryKeyDef{
			Names:       []string{"deptno"},
			PkeyColName: "deptno",
		}
		deptnoPos := int32(slices.IndexFunc(emp.Cols, func(col *planpb.ColDef) bool {
			return col.Name == "deptno"
		}))
		require.GreaterOrEqual(t, deptnoPos, int32(0))
		checkExpr, err := BindFuncExprImplByPlanExpr(t.Context(), ">", []*planpb.Expr{
			{
				Typ: emp.Cols[deptnoPos].Typ,
				Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
					RelPos: 0, ColPos: deptnoPos,
				}},
			},
			MakePlan2Int64ConstExprWithType(0),
		})
		require.NoError(t, err)
		emp.Checks = []*planpb.CheckDef{{Name: "positive_deptno", Check: checkExpr}}

		logicPlan, err := runOneStmt(mock, t, "UPDATE dept SET deptno = 0")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.True(t, slices.ContainsFunc(query.Nodes, func(node *planpb.Node) bool {
			if node.NodeType != planpb.Node_ASSERT {
				return false
			}
			return slices.ContainsFunc(node.FilterList, func(expr *planpb.Expr) bool {
				return exprContainsFunc(expr, "_check_constraint_assert")
			})
		}), "child action final row image must pass through a CHECK assert")
	})

	t.Run("multiple actions targeting one child are rejected", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock, planpb.ForeignKeyDef_CASCADE)
		emp := mock.ctxt.tables["emp"]
		duplicate := *emp.Fkeys[0]
		duplicate.Name = "fk_emp_dept_duplicate"
		duplicate.Cols = []uint64{emp.Cols[3].ColId}
		emp.Fkeys = append(emp.Fkeys, &duplicate)

		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(), dialect.MYSQL,
			"UPDATE dept SET deptno = 2", 1)
		require.NoError(t, err)
		defer stmt.Free()

		builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
		_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
		require.ErrorContains(t, err, "multiple parent foreign key actions targeting the same child table")
		route, reason, _ := classifyUpdatePlannerError(err)
		require.Equal(t, updatePlannerRejected, route)
		require.Equal(t, updateRouteReasonForeignKey, reason)
	})

	for _, test := range []struct {
		name        string
		action      planpb.ForeignKeyDef_RefAction
		windowCount int
		ambiguous   bool
	}{
		{name: "cascade guards distinct child outputs", action: planpb.ForeignKeyDef_CASCADE, windowCount: 2, ambiguous: true},
		{name: "set null only deduplicates child identity", action: planpb.ForeignKeyDef_SET_NULL, windowCount: 1},
	} {
		t.Run("non unique referenced prefix "+test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			prepareEmpDept(mock, test.action)
			dept := mock.ctxt.tables["dept"]
			dept.Pkey = &planpb.PrimaryKeyDef{
				Names: []string{"deptno", "dname"}, PkeyColName: "deptno",
			}

			stmt, err := parsers.ParseOne(
				mock.CurrentContext().GetContext(), dialect.MYSQL,
				"UPDATE dept SET deptno = 2", 1)
			require.NoError(t, err)
			defer stmt.Free()

			builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
			_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
			require.NoError(t, err)
			require.Equal(t, test.ambiguous, updateFkPlanContainsTypedAssert(
				builder.qry, foreignKeyAmbiguousMappingAssert))
			windowCount := 0
			for _, node := range builder.qry.Nodes {
				if node.NodeType == planpb.Node_WINDOW && len(node.WinSpecList[0].GetW().PartitionBy) > 0 {
					windowCount++
				}
			}
			require.Equal(t, test.windowCount, windowCount)
		})
	}
}

func TestBindUpdateForeignKeySensitivityIncludesImplicitFinalRowChanges(t *testing.T) {
	for _, checksDisabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "checks enabled", true: "checks disabled"}[checksDisabled], func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			setMockEmpDeptForeignKeyAction(
				t, mock, planpb.ForeignKeyDef_RESTRICT, planpb.ForeignKeyDef_RESTRICT)
			setMockOnUpdateExpr(t, mock, "emp", "deptno", "2")
			if checksDisabled {
				mock.ctxt.SetContext(context.WithValue(
					mock.ctxt.GetContext(), defines.DisableFkCheck{}, true))
			}

			logicPlan, err := runOneStmt(mock, t, "UPDATE emp SET sal = sal + 1")
			require.NoError(t, err)
			require.True(t, logicPlan.GetQuery().HasForeignKeyAction,
				"implicit ON UPDATE FK column must make prepared plans cache-sensitive")
		})
	}
}

func TestSortForeignKeyLockTargetsUsesBaseBeforeHiddenTables(t *testing.T) {
	base := &planpb.LockTarget{TableId: 20, ObjRef: &planpb.ObjectRef{ObjName: "z_parent"}}
	hidden := &planpb.LockTarget{TableId: 10, ObjRef: &planpb.ObjectRef{ObjName: "__mo_index_a"}}
	targets := []*planpb.LockTarget{hidden, base}

	sortForeignKeyLockTargets(targets, map[uint64]struct{}{base.TableId: {}})
	require.Same(t, base, targets[0])
	require.Same(t, hidden, targets[1])
}

func TestUpdateParentForeignKeyLocksPrecedeChildConsumers(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	setMockEmpDeptForeignKeyAction(t, mock, planpb.ForeignKeyDef_RESTRICT, planpb.ForeignKeyDef_CASCADE)
	child := mock.ctxt.tables["emp"]
	child.Indexes = append(child.Indexes, &planpb.IndexDef{
		IndexName: "building_idx", IndexTableName: "missing_building_idx",
		Parts: []string{"ename"}, TableExist: false,
		IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
	})

	logicPlan, err := runOneStmt(mock, t, "update dept set deptno = deptno + 10 where deptno = 1")
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.Contains(t, query.DetectSqls, "UPDATE_PARENT_PLAN:")
	parentID := mock.ctxt.tables["dept"].TblId
	childID := child.TblId

	contains := func(root, target int32) bool {
		var visit func(int32) bool
		visit = func(nodeID int32) bool {
			if nodeID == target {
				return true
			}
			for _, childNodeID := range query.Nodes[nodeID].Children {
				if visit(childNodeID) {
					return true
				}
			}
			return false
		}
		return visit(root)
	}
	stepContaining := func(target int32) int {
		for step, root := range query.Steps {
			if contains(root, target) {
				return step
			}
		}
		return -1
	}
	var stepDependsOn func(int, int, map[int]bool) bool
	stepDependsOn = func(step, dependency int, visited map[int]bool) bool {
		if step == dependency {
			return true
		}
		if visited[step] {
			return false
		}
		visited[step] = true
		var nodeDependsOn func(int32) bool
		nodeDependsOn = func(nodeID int32) bool {
			for _, sourceStep := range query.Nodes[nodeID].SourceStep {
				if stepDependsOn(int(sourceStep), dependency, visited) {
					return true
				}
			}
			for _, childNodeID := range query.Nodes[nodeID].Children {
				if nodeDependsOn(childNodeID) {
					return true
				}
			}
			return false
		}
		return nodeDependsOn(query.Steps[step])
	}

	lockNodeID := int32(-1)
	for nodeID, node := range query.Nodes {
		for _, target := range node.LockTargets {
			if target.TableId == parentID && target.Mode == lockpb.LockMode_Exclusive {
				lockNodeID = int32(nodeID)
				require.Len(t, node.Children, 1)
				lockInput := query.Nodes[node.Children[0]]
				require.Less(t, int(target.PrimaryColIdxInBat), len(lockInput.ProjectList))
				assert.Equal(t, target.PrimaryColTyp.Id,
					lockInput.ProjectList[target.PrimaryColIdxInBat].Typ.Id)
				break
			}
		}
		if lockNodeID >= 0 {
			break
		}
	}
	require.NotEqual(t, int32(-1), lockNodeID)
	lockStep := stepContaining(lockNodeID)
	require.GreaterOrEqual(t, lockStep, 0)
	assert.Equal(t, planpb.Node_SINK, query.Nodes[query.Steps[lockStep]].NodeType)

	foundChildConsumer := false
	for nodeID, node := range query.Nodes {
		if node.NodeType != planpb.Node_TABLE_SCAN || node.TableDef == nil || node.TableDef.TblId != childID {
			continue
		}
		foundChildConsumer = true
		consumerStep := stepContaining(int32(nodeID))
		require.GreaterOrEqual(t, consumerStep, 0)
		assert.True(t, stepDependsOn(consumerStep, lockStep, make(map[int]bool)),
			"every child scan must depend on the materialized parent-key lock step")
	}
	assert.True(t, foundChildConsumer)
}

func TestBindUpdateSelfReferencingForeignKeyRouting(t *testing.T) {
	prepareSelfRef := func(mock *MockOptimizer) {
		tableDef := mock.ctxt.tables["self_ref"]
		tableDef.RefChildTbls = []uint64{tableDef.TblId}
		mock.ctxt.id2name[tableDef.TblId] = "self_ref"
	}

	t.Run("unrelated column stays modern without probe", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		logicPlan, err := runOneStmt(mock, t, "UPDATE self_ref SET name = 'x'")
		require.NoError(t, err)
		require.Equal(t, 1, countUpdateFkPlanNodes(logicPlan.GetQuery(), planpb.Node_MULTI_UPDATE))
		require.Equal(t, 0, countUpdateFkMarkJoins(logicPlan.GetQuery()))
	})

	t.Run("child key uses self mark probe", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		logicPlan, err := runOneStmt(mock, t, "UPDATE self_ref SET parent_id = 2")
		require.NoError(t, err)
		require.Equal(t, 1, countUpdateFkPlanNodes(logicPlan.GetQuery(), planpb.Node_MULTI_UPDATE))
		require.Equal(t, 0, countUpdateFkMarkJoins(logicPlan.GetQuery()))
		require.Equal(t, 0, countUpdateFkAsserts(logicPlan.GetQuery()))
		require.NotEmpty(t, logicPlan.GetQuery().DetectSqls)
	})

	t.Run("restricted referenced key uses final self validation", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		logicPlan, err := runOneStmt(mock, t, "UPDATE self_ref SET id = 2")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
		require.Equal(t, 1, countUpdateFkMarkJoins(query))
		require.Equal(t, 1, countUpdateFkAsserts(query))
		require.NotEmpty(t, query.DetectSqls)
		require.True(t, updateFkPlanContainsFunc(query, "isnull"))
	})

	t.Run("self cascade uses modern single-writer plan", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		mock.ctxt.tables["self_ref"].Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE
		logicPlan, err := runOneStmt(mock, t, "UPDATE self_ref SET id = 2")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.True(t, query.GetHasForeignKeyAction())
		require.Equal(t, 1, countUpdateFkPlanNodes(query, planpb.Node_MULTI_UPDATE))
		require.True(t, queryHasNodeType(query, planpb.Node_UNION_ALL))
		require.True(t, slices.ContainsFunc(query.Nodes, func(node *planpb.Node) bool {
			if node.NodeType != planpb.Node_MULTI_UPDATE {
				return false
			}
			for _, updateCtx := range node.UpdateCtxList {
				if updateCtx.TableDef != nil && updateCtx.TableDef.Name == "self_ref" {
					return len(updateCtx.AffectedRowsCols) == 1
				}
			}
			return false
		}), "the self action must preserve direct-target affected-row accounting")
	})

	t.Run("self cascade returning filters implicit action rows", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		mock.ctxt.tables["self_ref"].Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE

		logicPlan, err := runOneStmt(
			mock, t, "UPDATE self_ref SET id = 10 WHERE id = 1 RETURNING id, parent_id")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.True(t, query.GetHasForeignKeyAction())
		require.GreaterOrEqual(t, query.ReturningStep, int32(0))
		returningProject := query.Nodes[query.Steps[query.ReturningStep]]
		require.Equal(t, planpb.Node_PROJECT, returningProject.NodeType)
		require.Len(t, returningProject.Children, 1)
		returningFilter := query.Nodes[returningProject.Children[0]]
		require.Equal(t, planpb.Node_FILTER, returningFilter.NodeType,
			"RETURNING must have a reader-local semantic selector filter")
		require.Len(t, returningFilter.FilterList, 1)
		require.Equal(t, int32(types.T_bool), returningFilter.FilterList[0].Typ.Id)
	})

	t.Run("repeated physical aliases preserve independent self action selectors", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		selfRef := mock.ctxt.tables["self_ref"]
		selfRef.Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE
		originalForeignCols := append([]uint64(nil), selfRef.Fkeys[0].ForeignCols...)
		defer func() { selfRef.Fkeys[0].ForeignCols = originalForeignCols }()
		selfRef.Fkeys[0].ForeignCols = []uint64{selfRef.Cols[1].ColId}

		logicPlan, err := runOneStmt(
			mock,
			t,
			"UPDATE self_ref a JOIN self_ref b ON a.id = b.id "+
				"SET a.parent_id = a.parent_id + 10, b.name = 'explicit-b'",
		)
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.True(t, query.GetHasForeignKeyAction())
		var selfCtx *planpb.UpdateCtx
		var input *planpb.Node
		for _, node := range query.Nodes {
			if node.NodeType != planpb.Node_MULTI_UPDATE || len(node.Children) != 1 {
				continue
			}
			for _, updateCtx := range node.UpdateCtxList {
				if updateCtx.TableDef != nil && updateCtx.TableDef.TblId == selfRef.TblId {
					selfCtx = updateCtx
					input = query.Nodes[node.Children[0]]
					break
				}
			}
		}
		require.NotNil(t, selfCtx)
		require.NotNil(t, input)
		require.Len(t, selfCtx.AffectedRowsCols, 2)
		firstSelector := input.ProjectList[selfCtx.AffectedRowsCols[0].ColPos]
		secondSelector := input.ProjectList[selfCtx.AffectedRowsCols[1].ColPos]
		require.NotEqual(t, firstSelector.String(), secondSelector.String(),
			"self action must not broadcast one alias selector to every alias")
	})

	t.Run("second repeated alias can independently schedule self action", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		selfRef := mock.ctxt.tables["self_ref"]
		selfRef.Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE
		originalForeignCols := append([]uint64(nil), selfRef.Fkeys[0].ForeignCols...)
		defer func() { selfRef.Fkeys[0].ForeignCols = originalForeignCols }()
		selfRef.Fkeys[0].ForeignCols = []uint64{selfRef.Cols[1].ColId}

		logicPlan, err := runOneStmt(
			mock,
			t,
			"UPDATE self_ref a JOIN self_ref b ON a.id = b.id "+
				"SET a.name = 'explicit-a', b.parent_id = b.parent_id + 10",
		)
		require.NoError(t, err)
		require.True(t, logicPlan.GetQuery().GetHasForeignKeyAction())
	})

	t.Run("multi target self cascade preserves physical and semantic selectors", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		selfRef := mock.ctxt.tables["self_ref"]
		selfRef.Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE

		logicPlan, err := runOneStmt(
			mock,
			t,
			"UPDATE self_ref s JOIN nation n ON s.id = n.n_nationkey "+
				"SET s.id = s.id + 10, n.n_name = 'changed'",
		)
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		var selfCtx *planpb.UpdateCtx
		var input *planpb.Node
		for _, node := range query.Nodes {
			if node.NodeType != planpb.Node_MULTI_UPDATE || len(node.Children) != 1 {
				continue
			}
			for _, updateCtx := range node.UpdateCtxList {
				if updateCtx.TableDef != nil && updateCtx.TableDef.TblId == selfRef.TblId {
					selfCtx = updateCtx
					input = query.Nodes[node.Children[0]]
					break
				}
			}
		}
		require.NotNil(t, selfCtx)
		require.NotNil(t, input)
		require.True(t, selfCtx.DedupByTargetRowId)
		require.Len(t, selfCtx.DeleteCols, 4)
		require.Len(t, selfCtx.AffectedRowsCols, 1,
			"one explicit alias must contribute exactly one semantic affected-row selector")
		rowNumberPos := selfCtx.DeleteCols[2].ColPos
		physicalActivePos := selfCtx.DeleteCols[3].ColPos
		semanticActivePos := selfCtx.AffectedRowsCols[0].ColPos
		require.NotEqual(t, physicalActivePos, semanticActivePos,
			"cascade write eligibility must be independent from affected-row accounting")
		require.Equal(t, int32(types.T_int64), input.ProjectList[rowNumberPos].Typ.Id)
		require.Equal(t, int32(types.T_bool), input.ProjectList[physicalActivePos].Typ.Id)
		require.Equal(t, int32(types.T_bool), input.ProjectList[semanticActivePos].Typ.Id)
	})

	t.Run("multi target self cascade shares downstream mutation writer", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		selfRef := mock.ctxt.tables["self_ref"]
		selfRef.Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE
		const childName = "self_action_child"
		child := &planpb.TableDef{
			Name:  childName,
			TblId: 88893,
			Cols: []*planpb.ColDef{
				{
					Name: "parent_id", ColId: 0,
					Typ: selfRef.Cols[1].Typ, Default: &planpb.Default{NullAbility: true},
				},
				{Name: catalog.Row_ID, ColId: 1, Typ: planpb.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &planpb.PrimaryKeyDef{Names: []string{"parent_id"}, PkeyColName: "parent_id"},
			Name2ColIndex: map[string]int32{
				"parent_id":    0,
				catalog.Row_ID: 1,
			},
			Fkeys: []*planpb.ForeignKeyDef{{
				Name:        "fk_action_child_self_parent_id",
				Cols:        []uint64{0},
				ForeignTbl:  selfRef.TblId,
				ForeignCols: []uint64{selfRef.Fkeys[0].Cols[0]},
				OnUpdate:    planpb.ForeignKeyDef_CASCADE,
			}},
		}
		mock.ctxt.tables[childName] = child
		mock.ctxt.objects[childName] = &planpb.ObjectRef{Obj: int64(child.TblId), ObjName: childName}
		mock.ctxt.id2name[child.TblId] = childName
		selfRef.RefChildTbls = append(selfRef.RefChildTbls, child.TblId)

		logicPlan, err := runOneStmt(
			mock,
			t,
			"UPDATE self_ref s JOIN nation n ON s.id = n.n_nationkey "+
				"SET s.id = s.id + 10, s.parent_id = s.parent_id + 10, n.n_name = 'changed'",
		)
		require.NoError(t, err)
		childWriters := 0
		for _, node := range logicPlan.GetQuery().Nodes {
			if node.NodeType != planpb.Node_MULTI_UPDATE {
				continue
			}
			for _, updateCtx := range node.UpdateCtxList {
				if updateCtx.TableDef != nil && updateCtx.TableDef.TblId == child.TblId {
					childWriters++
				}
			}
		}
		require.Equal(t, 1, childWriters)
	})

	t.Run("self cascade still checks other outgoing parent edges", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		selfRef := mock.ctxt.tables["self_ref"]
		selfRef.Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE
		emp := mock.ctxt.tables["emp"]
		require.NotZero(t, emp.TblId)
		empDeptno := emp.Fkeys[0].Cols[0]
		selfParentID := selfRef.Fkeys[0].Cols[0]
		emp.Fkeys = append(emp.Fkeys, &planpb.ForeignKeyDef{
			Name:        "fk_emp_self_parent_id",
			Cols:        []uint64{empDeptno},
			ForeignTbl:  selfRef.TblId,
			ForeignCols: []uint64{selfParentID},
			OnUpdate:    planpb.ForeignKeyDef_RESTRICT,
		})
		selfRef.RefChildTbls = append(selfRef.RefChildTbls, emp.TblId)

		logicPlan, err := runOneStmt(mock, t, "UPDATE self_ref SET id = id + 10")
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		require.True(t, slices.ContainsFunc(query.Nodes, func(node *planpb.Node) bool {
			return node.NodeType == planpb.Node_TABLE_SCAN && node.TableDef != nil &&
				node.TableDef.TblId == emp.TblId
		}), "the RESTRICT edge reached through the self action must scan its child table")
		require.True(t, updateFkPlanContainsTypedAssert(query, foreignKeyRowIsReferencedAssert),
			"the RESTRICT edge reached through the self action must probe its child table")
	})

	t.Run("disabled checks omit self detect sql", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareSelfRef(mock)
		mock.ctxt.SetContext(context.WithValue(
			mock.ctxt.GetContext(),
			defines.DisableFkCheck{},
			true,
		))
		logicPlan, err := runOneStmt(mock, t, "UPDATE self_ref SET parent_id = 99")
		require.NoError(t, err)
		require.Empty(t, logicPlan.GetQuery().DetectSqls)
		require.Equal(t, 0, countUpdateFkMarkJoins(logicPlan.GetQuery()))
		require.Equal(t, 0, countUpdateFkAsserts(logicPlan.GetQuery()))
	})
}

func TestBindUpdateAutoIncrementRunsBeforeForeignKeys(t *testing.T) {
	prepareEmpDept := func(mock *MockOptimizer) {
		emp := mock.ctxt.tables["emp"]
		dept := mock.ctxt.tables["dept"]
		emp.TblId = 88887
		emp.Fkeys[0].ForeignTbl = dept.TblId
		emp.Fkeys[0].ForeignCols = []uint64{0}
		dept.RefChildTbls = []uint64{emp.TblId}
		mock.ctxt.id2name[emp.TblId] = "emp"
	}
	bindDirect := func(t *testing.T, mock *MockOptimizer, sql string) *planpb.Query {
		stmt, err := parsers.ParseOne(mock.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
		_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
		require.NoError(t, err)
		return builder.qry
	}
	firstNode := func(query *planpb.Query, match func(*planpb.Node) bool) int {
		for i, node := range query.Nodes {
			if match(node) {
				return i
			}
		}
		return -1
	}

	t.Run("child generated key uses modern final row validation", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		for _, col := range mock.ctxt.tables["emp"].Cols {
			if col.Name == "deptno" {
				col.Typ.AutoIncr = true
			}
		}
		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(),
			dialect.MYSQL,
			"UPDATE emp SET deptno = DEFAULT",
			1,
		)
		require.NoError(t, err)
		defer stmt.Free()

		query := bindDirect(t, mock, "UPDATE emp SET deptno = DEFAULT")
		preInsertPos := firstNode(query, func(node *planpb.Node) bool {
			return node.NodeType == planpb.Node_PRE_INSERT
		})
		require.NotEqual(t, -1, preInsertPos)
	})

	t.Run("parent action on generated key uses modern planner", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		mock.ctxt.tables["dept"].Cols[0].Typ.AutoIncr = true
		mock.ctxt.tables["emp"].Fkeys[0].OnUpdate = planpb.ForeignKeyDef_CASCADE
		stmt, err := parsers.ParseOne(
			mock.CurrentContext().GetContext(),
			dialect.MYSQL,
			"UPDATE dept SET deptno = DEFAULT",
			1,
		)
		require.NoError(t, err)
		defer stmt.Free()

		query := bindDirect(t, mock, "UPDATE dept SET deptno = DEFAULT")
		require.NotNil(t, query)
		require.NotEqual(t, -1, firstNode(query, func(node *planpb.Node) bool {
			return node.NodeType == planpb.Node_PRE_INSERT
		}))
		require.NotEqual(t, -1, firstNode(query, func(node *planpb.Node) bool {
			return node.NodeType == planpb.Node_MULTI_UPDATE
		}))
	})

	t.Run("disabled checks preserve pre-insert input schema", func(t *testing.T) {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		prepareEmpDept(mock)
		mock.ctxt.tables["emp"].Cols[0].Typ.AutoIncr = true
		mock.ctxt.SetContext(context.WithValue(
			mock.ctxt.GetContext(),
			defines.DisableFkCheck{},
			true,
		))

		query := bindDirect(t, mock, "UPDATE emp SET empno = DEFAULT")
		require.NotNil(t, query)
		require.NotEqual(t, -1, firstNode(query, func(node *planpb.Node) bool {
			return node.NodeType == planpb.Node_PRE_INSERT
		}))
	})
}

func TestBindUpdateSupportsMultipleAutoIncrementTargets(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	for tableName, colName := range map[string]string{"nation": "n_regionkey", "nation2": "r_regionkey"} {
		for _, col := range mock.ctxt.tables[tableName].Cols {
			if col.Name == colName {
				col.Typ.AutoIncr = true
				break
			}
		}
	}
	queryPlan, err := runOneStmt(
		mock,
		t,
		"UPDATE nation n JOIN nation2 n2 ON n.n_nationkey = n2.n_nationkey "+
			"SET n.n_regionkey = DEFAULT, n2.r_regionkey = DEFAULT",
	)
	require.NoError(t, err)
	require.NotNil(t, queryPlan.GetQuery())
	preInsertCount := 0
	for _, node := range queryPlan.GetQuery().Nodes {
		if node.NodeType == planpb.Node_PRE_INSERT {
			preInsertCount++
			require.True(t, node.PreInsertCtx.HasTargetSelector)
		}
	}
	require.Equal(t, 2, preInsertCount)
}

func TestRepeatedPhysicalTargetPrimaryKeyUpdateIsRejected(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	_, err := runOneStmt(
		mock,
		t,
		"UPDATE nation a JOIN nation b ON a.n_nationkey = b.n_nationkey "+
			"SET a.n_nationkey = a.n_nationkey + 1, b.n_name = 'b'",
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "Primary key/partition key update is not allowed")
	moErr := err.(*moerr.Error)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrMultiUpdateKeyConflict))
	require.Equal(t, uint16(moerr.ER_MULTI_UPDATE_KEY_CONFLICT), moErr.MySQLCode())
	require.Equal(t, moerr.MySQLDefaultSqlState, moErr.SqlState())
}

func TestRepeatedPhysicalTargetGeneratedProtectedKeyGuard(t *testing.T) {
	assignment := tree.NewDefaultVal(nil)
	for _, tc := range []struct {
		name              string
		first, second     []string
		configure         func(*planpb.TableDef)
		conflict, invalid bool
	}{
		{name: "transitive primary", first: []string{"source"}, second: []string{"other"}, conflict: true},
		{name: "source on second alias", first: []string{"other"}, second: []string{"source"}, conflict: true},
		{name: "composite primary", first: []string{"source"}, second: []string{"other"}, configure: func(d *planpb.TableDef) { d.Pkey.Names = []string{"tail", "late_generated"} }, conflict: true},
		{name: "unrelated payload", first: []string{"other"}, second: []string{"other"}},
		{name: "read only sibling", first: []string{"source"}},
		{name: "generated DEFAULT sibling is not a writer", first: []string{"source"}, second: []string{"middle"}},
		{name: "generated DEFAULT alongside payload", first: []string{"source"}, second: []string{"middle", "other"}, conflict: true},
		{name: "automatic generated input", first: []string{"other"}, second: []string{"other"}, configure: func(d *planpb.TableDef) {
			d.Cols[0].OnUpdate = &planpb.OnUpdate{Expr: MakePlan2Int64ConstExprWithType(1)}
		}, conflict: true},
		{name: "nil automatic expression", first: []string{"other"}, second: []string{"other"}, configure: func(d *planpb.TableDef) { d.Cols[0].OnUpdate = &planpb.OnUpdate{} }},
		{name: "automatic protected root", first: []string{"source"}, second: []string{"late_source"}, configure: func(d *planpb.TableDef) {
			d.Pkey.Names = []string{"other"}
			d.Cols[5].OnUpdate = &planpb.OnUpdate{Expr: MakePlan2Int64ConstExprWithType(1)}
		}, conflict: true},
		{name: "generated partition root", first: []string{"source"}, second: []string{"late_source"}, configure: func(d *planpb.TableDef) {
			d.Pkey = nil
			d.Partition = &planpb.Partition{PartitionDefs: []*planpb.PartitionDef{{Def: generatedColumnRefExpr(d.Cols[2].Typ, 2, "tail")}}}
		}, conflict: true},
		{name: "malformed generated metadata", first: []string{"source"}, second: []string{"other"}, configure: func(d *planpb.TableDef) { d.Cols[2].GeneratedCol.Expr.GetCol().ColPos = 99 }, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := generatedDependencyTestTable()
			d.TblId = 32827
			d.Pkey = &planpb.PrimaryKeyDef{Names: []string{"tail"}, PkeyColName: "tail"}
			if tc.configure != nil {
				tc.configure(d)
			}
			updates := []map[string]tree.Expr{make(map[string]tree.Expr), make(map[string]tree.Expr)}
			for i, names := range [][]string{tc.first, tc.second} {
				for _, name := range names {
					updates[i][name] = assignment
				}
			}
			ctx := &DMLContext{aliases: []string{"a", "b"}, tableDefs: []*planpb.TableDef{d, d}, updateCol2Expr: updates}
			err := validateRepeatedPhysicalTargetPrimaryKeyUpdate(context.Background(), ctx)
			if tc.conflict {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrMultiUpdateKeyConflict), "%v", err)
				moErr := err.(*moerr.Error)
				require.Equal(t, uint16(moerr.ER_MULTI_UPDATE_KEY_CONFLICT), moErr.MySQLCode())
				require.Equal(t, moerr.MySQLDefaultSqlState, moErr.SqlState())
				require.ErrorContains(t, err, "'a' and 'b'")
			} else if tc.invalid {
				require.ErrorContains(t, err, "invalid generated column reference position 99")
			} else {
				require.NoError(t, err)
			}
			require.Len(t, ctx.updateCol2Expr[0], len(tc.first), "the guard must not consume assignments")
			require.Len(t, ctx.updateCol2Expr[1], len(tc.second))
		})
	}
}

func TestRepeatedPhysicalTargetGeneratedPrimaryKeyPlanning(t *testing.T) {
	for _, keyword := range []string{"UPDATE", "UPDATE IGNORE"} {
		t.Run(keyword, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			configureMockGeneratedPrimaryKey(t, mock)
			_, err := runOneStmt(mock, t, keyword+" constraint_test.t_on_update_gen a JOIN constraint_test.t_on_update_gen b ON a.id=b.id SET a.val=2,b.updated_at=NULL")
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrMultiUpdateKeyConflict), "%v", err)
		})
	}
}

func TestRepeatedPhysicalTargetPartitionKeyUpdateIsRejected(t *testing.T) {
	partitionExpr := &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Args: []*planpb.Expr{
		{Expr: &planpb.Expr_Col{Col: &planpb.ColRef{Name: "n_name", ColPos: 1}}},
		{Expr: &planpb.Expr_Col{Col: &planpb.ColRef{Name: "n_regionkey", ColPos: 2}}},
	}}}}

	for _, test := range []struct {
		name      string
		sql       string
		wantError bool
	}{
		{
			name: "first partition expression column",
			sql: "UPDATE nation a JOIN nation b ON a.n_nationkey = b.n_nationkey " +
				"SET a.n_name = 'a', b.n_comment = 'b'",
			wantError: true,
		},
		{
			name: "second non-primary partition expression column",
			sql: "UPDATE nation a JOIN nation b ON a.n_nationkey = b.n_nationkey " +
				"SET a.n_regionkey = 11, b.n_comment = 'b'",
			wantError: true,
		},
		{
			name: "update ignore cannot bypass partition key check",
			sql: "UPDATE IGNORE nation a JOIN nation b ON a.n_nationkey = b.n_nationkey " +
				"SET a.n_regionkey = 11, b.n_comment = 'b'",
			wantError: true,
		},
		{
			name: "unrelated columns remain legal",
			sql: "UPDATE nation a JOIN nation b ON a.n_nationkey = b.n_nationkey " +
				"SET a.n_comment = 'a', b.n_comment = 'b'",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			tableDef := mock.ctxt.tables["nation"]
			tableDef.FeatureFlag |= features.Partitioned
			tableDef.Partition = &planpb.Partition{PartitionDefs: []*planpb.PartitionDef{{Def: partitionExpr}}}

			_, err := runOneStmt(mock, t, test.sql)
			if test.wantError {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrMultiUpdateKeyConflict))
				return
			}
			require.NoError(t, err)
		})
	}
}

// The legacy buildInsert path must embed the typed 3-argument assert as
// well: an untyped 2-argument assert reports the foreign-key violation as
// "internal error: ..." with code 20101, while the typed assert reports
// ErrFKNoReferencedRow2, which the client receives as MySQL errno 1452
// (issue #30540).
func TestLegacyInsertForeignKeyUsesTypedAssert(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	emp := mock.ctxt.tables["emp"]
	dept := mock.ctxt.tables["dept"]
	emp.TblId = 88887
	emp.Fkeys[0].ForeignTbl = dept.TblId
	emp.Fkeys[0].ForeignCols = []uint64{0}
	mock.ctxt.id2name[emp.TblId] = "emp"

	stmt, err := parsers.ParseOne(
		mock.CurrentContext().GetContext(),
		dialect.MYSQL,
		"INSERT INTO emp (empno, deptno) VALUES (1, 10)",
		1,
	)
	require.NoError(t, err)
	defer stmt.Free()

	logicPlan, err := buildInsert(stmt.(*tree.Insert), mock.CurrentContext(), false, false)
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.True(t, updateFkPlanContainsTypedAssert(query, foreignKeyNoReferencedRowAssert))
}

func TestResolveSingleTablePreservesForeignKeyPolicy(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(
		mock.CurrentContext().GetContext(),
		dialect.MYSQL,
		"UPDATE emp SET sal = 1",
		1,
	)
	require.NoError(t, err)
	defer stmt.Free()

	tableExpr := stmt.(*tree.Update).Tables[0]
	dmlCtx := NewDMLContext()
	require.Error(t, dmlCtx.ResolveSingleTable(
		mock.CurrentContext(),
		tableExpr,
		nil,
		map[string]bool{},
		false,
	))

	mock.ctxt.SetContext(context.WithValue(
		mock.ctxt.GetContext(),
		defines.DisableFkCheck{},
		true,
	))
	require.NoError(t, NewDMLContext().ResolveSingleTable(
		mock.CurrentContext(),
		tableExpr,
		nil,
		map[string]bool{},
		true,
	))
}

func countUpdateFkPlanNodes(query *planpb.Query, nodeType planpb.Node_NodeType) int {
	count := 0
	for _, node := range query.Nodes {
		if node.NodeType == nodeType {
			count++
		}
	}
	return count
}

func countUpdateFkMarkJoins(query *planpb.Query) int {
	count := 0
	for _, node := range query.Nodes {
		if node.NodeType == planpb.Node_JOIN && node.JoinType == planpb.Node_MARK {
			count++
		}
	}
	return count
}

func countUpdateFkAsserts(query *planpb.Query) int {
	count := 0
	for _, node := range query.Nodes {
		for _, filter := range node.FilterList {
			fn := filter.GetF()
			if fn == nil || fn.Func.ObjName != "assert" || len(fn.Args) != 3 {
				continue
			}
			switch fn.Args[2].GetLit().GetSval() {
			case foreignKeyNoReferencedRowAssert, foreignKeyRowIsReferencedAssert, foreignKeyAmbiguousMappingAssert:
				count++
			}
		}
	}
	return count
}

func updateFkPlanContainsTypedAssert(query *planpb.Query, errType string) bool {
	for _, node := range query.Nodes {
		for _, filter := range node.FilterList {
			fn := filter.GetF()
			if fn == nil || fn.Func.ObjName != "assert" || len(fn.Args) != 3 {
				continue
			}
			if lit := fn.Args[2].GetLit(); lit != nil && lit.GetSval() == errType {
				return true
			}
		}
	}
	return false
}

func updateFkPlanScansTable(query *planpb.Query, tableID uint64) bool {
	for _, node := range query.Nodes {
		if node.NodeType == planpb.Node_TABLE_SCAN && node.TableDef != nil && node.TableDef.TblId == tableID {
			return true
		}
	}
	return false
}

func updateFkPlanContainsFunc(query *planpb.Query, name string) bool {
	var contains func(*planpb.Expr) bool
	contains = func(expr *planpb.Expr) bool {
		fn := expr.GetF()
		if fn == nil {
			return false
		}
		if fn.Func.ObjName == name {
			return true
		}
		for _, arg := range fn.Args {
			if contains(arg) {
				return true
			}
		}
		return false
	}

	for _, node := range query.Nodes {
		for _, exprs := range [][]*planpb.Expr{
			node.ProjectList,
			node.FilterList,
			node.OnList,
		} {
			for _, expr := range exprs {
				if contains(expr) {
					return true
				}
			}
		}
	}
	return false
}
