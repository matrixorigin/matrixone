// Copyright 2024 Matrix Origin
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

package compile

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/prashantv/gostub"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"

	"github.com/golang/mock/gomock"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	icebergmodel "github.com/matrixorigin/matrixone/pkg/iceberg/model"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	hnswruntime "github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw/plugin/runtime"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type mongoDBMappingTestExecutor struct {
	results map[string]executor.Result
	sqls    []string
}

func TestPersistedIPFunctionAlterTargetAdmission(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	old, exists := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, old)
		} else {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})
	inetNtoa, err := planfunction.GetFunctionByName(t.Context(), "inet_ntoa", []types.Type{types.T_int64.ToType()})
	require.NoError(t, err)
	ipExpr := &plan2.Expr{
		Typ: plan2.Type{Id: int32(types.T_varchar)},
		Expr: &plan2.Expr_F{F: &plan2.Function{
			Func: &plan2.ObjectRef{Obj: inetNtoa.GetEncodedOverloadID(), ObjName: "inet_ntoa"},
			Args: []*plan2.Expr{{
				Typ:  plan2.Type{Id: int32(types.T_int64)},
				Expr: &plan2.Expr_Col{Col: &plan2.ColRef{ColPos: 0}},
			}},
		}},
	}
	source := &plan2.TableDef{Cols: []*plan2.ColDef{{Default: &plan2.Default{Expr: ipExpr}}}}
	cleanTarget := &plan2.TableDef{Cols: []*plan2.ColDef{{Default: &plan2.Default{}}}}
	newTarget := &plan2.TableDef{Cols: []*plan2.ColDef{{Default: &plan2.Default{Expr: ipExpr}}}}

	for _, tc := range []struct {
		name    string
		copyDef *plan2.TableDef
		version int64
		wantErr bool
	}{
		{name: "removed expression uses replacement", copyDef: cleanTarget, version: defines.MORPCVersion70},
		{name: "new expression is rejected before publish", copyDef: newTarget, version: defines.MORPCVersion70, wantErr: true},
		{name: "new expression is admitted after rollout", copyDef: newTarget, version: defines.MORPCVersion72},
		{name: "in-place target remains guarded", copyDef: nil, version: defines.MORPCVersion70, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, tc.version)
			qry := &plan2.AlterTable{TableDef: source, CopyTableDef: tc.copyDef}
			target := persistedIPFunctionAlterTarget(qry)
			err := plan.RequirePersistedIPFunctionProtocolForAuthoring(proc.Ctx, proc, target)
			if tc.wantErr {
				require.ErrorContains(t, err, "protocol version 72")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func (e *mongoDBMappingTestExecutor) Exec(
	_ context.Context,
	sql string,
	_ executor.Options,
) (executor.Result, error) {
	e.sqls = append(e.sqls, sql)
	return e.results[sql], nil
}

func (*mongoDBMappingTestExecutor) ExecTxn(
	context.Context,
	func(executor.TxnExecutor) error,
	executor.Options,
) error {
	return nil
}

func newMongoDBMappingTestCompile(
	t *testing.T,
	ctrl *gomock.Controller,
	exec executor.SQLExecutor,
) (*Compile, *mock_frontend.MockDatabase, *mock_frontend.MockRelation) {
	t.Helper()
	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), 7)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	moruntime.ServiceRuntime(proc.GetService()).SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
	return &Compile{proc: proc, pn: &plan2.Plan{}},
		mock_frontend.NewMockDatabase(ctrl), mock_frontend.NewMockRelation(ctrl)
}

func installDDLLineageLifecycleTestExecutor(t *testing.T, proc *process.Process) {
	t.Helper()
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, hadPrevious := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	exec := &mongoDBMappingTestExecutor{}
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
	t.Cleanup(func() {
		if hadPrevious {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, exec)
		}
	})
}

func TestValidateAlterForeignKeyNameActionsUsesSequentialState(t *testing.T) {
	dropFK := func(name string) *plan2.AlterTable_Action {
		return &plan2.AlterTable_Action{Action: &plan2.AlterTable_Action_Drop{
			Drop: &plan2.AlterTableDrop{Name: name, Typ: plan2.AlterTableDrop_FOREIGN_KEY},
		}}
	}
	addFK := func(name string) *plan2.AlterTable_Action {
		return &plan2.AlterTable_Action{Action: &plan2.AlterTable_Action_AddFk{
			AddFk: &plan2.AlterTableAddFk{Fkey: &plan2.ForeignKeyDef{Name: name}},
		}}
	}

	existing := []*plan2.ForeignKeyDef{{Name: "fk_x"}}
	require.NoError(t, validateAlterForeignKeyNameActions(
		context.Background(), existing,
		[]*plan2.AlterTable_Action{dropFK("fk_x"), addFK("fk_x")},
	))
	require.NoError(t, validateAlterForeignKeyNameActions(
		context.Background(), nil,
		[]*plan2.AlterTable_Action{addFK("fk_x"), dropFK("fk_x"), addFK("fk_x")},
	))
	require.NoError(t, validateAlterForeignKeyNameActions(
		context.Background(), nil,
		[]*plan2.AlterTable_Action{addFK("fk_x"), dropFK("fk_x")},
	))
	require.NoError(t, validateAlterForeignKeyNameActions(
		context.Background(), existing,
		[]*plan2.AlterTable_Action{dropFK("fk_x"), addFK("fk_x"), dropFK("fk_x")},
	))

	for _, tc := range []struct {
		name    string
		actions []*plan2.AlterTable_Action
	}{
		{name: "add before drop", actions: []*plan2.AlterTable_Action{addFK("fk_x"), dropFK("fk_x")}},
		{name: "drop missing", actions: []*plan2.AlterTable_Action{dropFK("missing")}},
		{name: "duplicate additions", actions: []*plan2.AlterTable_Action{addFK("fk_y"), addFK("fk_y")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, validateAlterForeignKeyNameActions(
				context.Background(), existing, tc.actions,
			))
		})
	}
}

func TestAlterTableInplaceUpdatesVisibilityForAllLogicalIndexParts(t *testing.T) {
	for _, tc := range []struct {
		name           string
		initialVisible bool
		targetVisible  bool
		wantVisibility plan2.IndexOption_Visibility
	}{
		{
			name:           "invisible",
			initialVisible: true,
			targetVisible:  false,
			wantVisibility: plan2.IndexOption_VISIBILITY_INVISIBLE,
		},
		{
			name:           "visible",
			initialVisible: false,
			targetVisible:  true,
			wantVisibility: plan2.IndexOption_VISIBILITY_VISIBLE,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			const indexName = "idx_vec"
			indexes := make([]*plan2.IndexDef, 0, 3)
			for _, tableType := range []string{
				catalog.SystemSI_IVFFLAT_TblType_Metadata,
				catalog.SystemSI_IVFFLAT_TblType_Centroids,
				catalog.SystemSI_IVFFLAT_TblType_Entries,
			} {
				index := &plan2.IndexDef{
					IndexName:          indexName,
					IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
					IndexAlgoTableType: tableType,
					Visible:            tc.initialVisible,
					Option:             &plan2.IndexOption{},
				}
				if tc.initialVisible {
					index.Option.Visibility = plan2.IndexOption_VISIBILITY_VISIBLE
				} else {
					index.Option.Visibility = plan2.IndexOption_VISIBILITY_INVISIBLE
				}
				indexes = append(indexes, index)
			}

			tableDef := &plan2.TableDef{
				TblId:   42,
				Name:    "t",
				Indexes: indexes,
			}
			alterTable := &plan2.AlterTable{
				Database: "test",
				TableDef: tableDef,
				Actions: []*plan2.AlterTable_Action{{
					Action: &plan2.AlterTable_Action_AlterIndex{
						AlterIndex: &plan2.AlterTableAlterIndex{
							IndexName: indexName,
							Visible:   tc.targetVisible,
						},
					},
				}},
			}
			s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_ALTER_TABLE,
				Definition: &plan2.DataDefinition_AlterTable{
					AlterTable: alterTable,
				},
			}}}}

			proc := testutil.NewProcess(t)
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			txnCli, txnOp := newTestTxnClientAndOp(ctrl)
			proc.Base.TxnClient = txnCli
			proc.Base.TxnOperator = txnOp

			exec := &mongoDBMappingTestExecutor{}
			rt := moruntime.DefaultRuntime()
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
			moruntime.SetupServiceBasedRuntime(proc.GetService(), rt)

			relation := mock_frontend.NewMockRelation(ctrl)
			relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).AnyTimes()
			relation.EXPECT().GetDBID(gomock.Any()).Return(uint64(7))
			relation.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{})
			relation.EXPECT().AlterTable(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, constraint *engine.ConstraintDef, _ []*api.AlterTableReq) error {
					var indexDef *engine.IndexDef
					for _, ct := range constraint.Cts {
						if def, ok := ct.(*engine.IndexDef); ok {
							indexDef = def
							break
						}
					}
					require.NotNil(t, indexDef)
					require.Len(t, indexDef.Indexes, 3)
					for _, index := range indexDef.Indexes {
						assert.Equal(t, tc.targetVisible, index.Visible, index.IndexAlgoTableType)
						require.NotNil(t, index.Option, index.IndexAlgoTableType)
						assert.Equal(t, tc.wantVisibility, index.Option.Visibility, index.IndexAlgoTableType)
					}
					return nil
				},
			)

			database := mock_frontend.NewMockDatabase(ctrl)
			database.EXPECT().GetDatabaseId(gomock.Any()).Return("7")
			database.EXPECT().Relation(gomock.Any(), "t", gomock.Any()).Return(relation, nil)

			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Database(gomock.Any(), "test", gomock.Any()).Return(database, nil)

			getConstraintDef := gostub.Stub(&GetConstraintDef, func(context.Context, engine.Relation) (*engine.ConstraintDef, error) {
				return &engine.ConstraintDef{}, nil
			})
			defer getConstraintDef.Reset()

			c := NewCompile("test", "test", "alter table t alter index idx_vec", "", "", eng, proc, nil, false, nil, time.Now())
			c.pn = s.Plan
			require.NoError(t, s.AlterTableInplace(c))
			visible := 0
			if tc.targetVisible {
				visible = 1
			}
			require.Equal(t, []string{
				fmt.Sprintf(updateMoIndexesVisibleFormat, visible, tableDef.TblId, indexName),
			}, exec.sqls, "catalog visibility must be updated once per logical index")
		})
	}
}

func mongoDBConnectionResult(t *testing.T, proc *process.Process, connectionID, disabled uint64) executor.Result {
	t.Helper()
	columnTypes := make([]types.Type, 18)
	for i := range columnTypes {
		columnTypes[i] = types.T_uint64.ToType()
	}
	result := executor.NewMemResult(columnTypes, proc.Mp())
	result.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendFixedRows(result, 1, []uint64{connectionID}))
	require.NoError(t, executor.AppendFixedRows(result, 17, []uint64{disabled}))
	return result.GetResult()
}

func TestMongoDBTableMappingDDLValidationAndPersistence(t *testing.T) {
	mapping := sqlmongodb.TableMapping{
		Connection: "source", Database: "telemetry", Collection: "events",
		SchemaMode: sqlmongodb.SchemaExplicit, Conversion: sqlmongodb.ConversionStrict,
		Columns: []sqlmongodb.ColumnMapping{{
			Name: "value", Path: "value", TypeID: int32(types.T_int64), Conversion: sqlmongodb.ConversionStrict,
		}},
	}

	t.Run("insert mapping", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		exec := &mongoDBMappingTestExecutor{results: make(map[string]executor.Result)}
		c, db, rel := newMongoDBMappingTestCompile(t, ctrl, exec)
		db.EXPECT().GetDatabaseId(gomock.Any()).Return("8")
		rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(9))
		lookupSQL := sqlmongodb.GetConnectionByNameForUpdateSQL(7, mapping.Connection)
		exec.results[lookupSQL] = mongoDBConnectionResult(t, c.proc, 42, 0)
		qry := &plan2.CreateTable{TableDef: &plan2.TableDef{
			FeatureFlag: features.MongoDBExternal,
			Createsql:   sqlmongodb.BuildCreateSQLEnvelope(mapping),
		}}

		require.NoError(t, c.maybeInsertMongoDBTableMapping(db, rel, qry))
		require.Len(t, exec.sqls, 2)
		require.Equal(t, lookupSQL, exec.sqls[0])
		require.Contains(t, exec.sqls[1], "insert into mo_catalog."+sqlmongodb.TableMappings)
		require.Contains(t, exec.sqls[1], "values (7,8,9,42")
		require.Zero(t, c.proc.Mp().CurrNB())
	})

	t.Run("typed insert requires envelope", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		exec := &mongoDBMappingTestExecutor{}
		c, _, _ := newMongoDBMappingTestCompile(t, ctrl, exec)
		qry := &plan2.CreateTable{TableDef: &plan2.TableDef{FeatureFlag: features.MongoDBExternal}}

		err := c.maybeInsertMongoDBTableMapping(nil, nil, qry)
		require.ErrorContains(t, err, "missing its catalog envelope")
		require.Empty(t, exec.sqls)
	})

	t.Run("typed insert rejects malformed envelope", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		exec := &mongoDBMappingTestExecutor{}
		c, _, _ := newMongoDBMappingTestCompile(t, ctrl, exec)
		qry := &plan2.CreateTable{TableDef: &plan2.TableDef{
			FeatureFlag: features.MongoDBExternal,
			Createsql:   "/* MO_MONGODB: version=2",
		}}

		err := c.maybeInsertMongoDBTableMapping(nil, nil, qry)
		require.ErrorContains(t, err, "envelope is not closed")
		require.Empty(t, exec.sqls)
	})

	t.Run("delete mapping", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		exec := &mongoDBMappingTestExecutor{}
		c, db, rel := newMongoDBMappingTestCompile(t, ctrl, exec)
		db.EXPECT().GetDatabaseId(gomock.Any()).Return("8")
		rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(9))
		tableDef := &plan2.TableDef{
			TableType:   catalog.SystemExternalRel,
			FeatureFlag: features.MongoDBExternal,
			Createsql:   sqlmongodb.BuildCreateSQLEnvelope(mapping),
		}

		require.NoError(t, c.maybeDeleteMongoDBTableMapping(db, rel, tableDef))
		require.Equal(t, []string{sqlmongodb.DeleteTableMappingSQL(7, 8, 9)}, exec.sqls)
	})
}

func TestIcebergTableMappingLocksCatalogBeforePublishingMapping(t *testing.T) {
	ctrl := gomock.NewController(t)
	exec := &mongoDBMappingTestExecutor{results: make(map[string]executor.Result)}
	c, db, rel := newMongoDBMappingTestCompile(t, ctrl, exec)
	db.EXPECT().GetDatabaseId(gomock.Any()).Return("8")
	rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(9))

	mapping := icebergmodel.TableMapping{
		CatalogID: 42, Namespace: "sales", TableName: "orders",
		DefaultRef: icebergmodel.DefaultRefMain, ReadMode: icebergmodel.ReadModeAppendOnly,
		WriteMode: icebergmodel.WriteModeReadOnly,
	}
	lookupSQL := sqliceberg.GetCatalogByNameForUpdateSQL(7, "source")
	exec.results[lookupSQL] = icebergCatalogResult(t, c.proc, 42)
	qry := &plan2.CreateTable{TableDef: &plan2.TableDef{
		Createsql: sqliceberg.BuildCreateSQLEnvelope(mapping, "source"),
	}}

	require.NoError(t, c.maybeInsertIcebergTableMapping(db, rel, qry))
	require.Len(t, exec.sqls, 2)
	require.Equal(t, lookupSQL, exec.sqls[0])
	require.Contains(t, exec.sqls[1], "insert into mo_catalog."+sqliceberg.TableTables)
	require.Contains(t, exec.sqls[1], "values (7,8,9,42")
}

func icebergCatalogResult(t *testing.T, proc *process.Process, catalogID uint64) executor.Result {
	t.Helper()
	result := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()}, proc.Mp())
	result.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendFixedRows(result, 1, []uint64{catalogID}))
	return result.GetResult()
}

func TestConvertDBEOBToNoSuchTable(t *testing.T) {
	err := convertDBEOBToNoSuchTable(context.Background(), moerr.GetOkExpectedEOB(), "db1", "t2")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	require.Contains(t, err.Error(), "no such table db1.t2")
}

func TestConvertDBEOBToNoSuchTablePassThrough(t *testing.T) {
	want := moerr.NewBadDB(context.Background(), "db1")
	got := convertDBEOBToNoSuchTable(context.Background(), want, "db1", "t2")
	require.Same(t, want, got)
}

func TestIsMissingCCPRMetadataTable(t *testing.T) {
	tableName := catalog.MO_CCPR_TABLES

	require.True(t, isMissingCCPRMetadataTable(
		moerr.NewNoSuchTableNoCtx(catalog.MO_CATALOG, tableName),
		tableName,
	))
	require.True(t, isMissingCCPRMetadataTable(
		moerr.NewParseErrorNoCtx(fmt.Sprintf("table %q does not exist", tableName)),
		tableName,
	))
	require.False(t, isMissingCCPRMetadataTable(
		moerr.NewParseErrorNoCtx(`table "another_table" does not exist`),
		tableName,
	))
	require.False(t, isMissingCCPRMetadataTable(
		moerr.NewInternalErrorNoCtx("ccpr metadata query failed"),
		tableName,
	))
}

func TestCreateDatabaseChecksExistingBeforeSerializingAbsence(t *testing.T) {
	lookupFailure := errors.New("catalog lookup failed")
	lockErr := errors.New("catalog lock failed")
	createErr := errors.New("catalog create failed")

	type lookupResult struct {
		existing bool
		err      error
	}
	for _, tc := range []struct {
		name         string
		ifNotExists  bool
		lookups      []lookupResult
		lockErr      error
		databaseType string
		createErr    error
		wantCreate   bool
		wantErr      error
		wantErrCode  uint16
		wantAffected uint64
		wantEvents   []string
	}{
		{
			name: "physical creation",
			lookups: []lookupResult{
				{err: moerr.GetOkExpectedEOB()},
				{err: moerr.GetOkExpectedEOB()},
			},
			wantCreate:   true,
			wantAffected: 1,
			wantEvents:   []string{"lookup", "lock", "lookup", "create"},
		},
		{
			name:         "internal database type",
			databaseType: catalog.SystemDBTypeDataBranch,
			lookups: []lookupResult{
				{err: moerr.GetOkExpectedEOB()},
				{err: moerr.GetOkExpectedEOB()},
			},
			wantCreate:   true,
			wantAffected: 1,
			wantEvents:   []string{"lookup", "lock", "lookup", "create"},
		},
		{
			name:        "if not exists fast no-op",
			ifNotExists: true,
			lookups:     []lookupResult{{existing: true}},
			wantEvents:  []string{"lookup"},
		},
		{
			name:        "strict duplicate fast failure",
			lookups:     []lookupResult{{existing: true}},
			wantErrCode: moerr.ErrDBAlreadyExists,
			wantEvents:  []string{"lookup"},
		},
		{
			name:       "initial lookup failure is not absence",
			lookups:    []lookupResult{{err: lookupFailure}},
			wantErr:    lookupFailure,
			wantEvents: []string{"lookup"},
		},
		{
			name:       "lock failure stops before locked recheck",
			lookups:    []lookupResult{{err: moerr.GetOkExpectedEOB()}},
			lockErr:    lockErr,
			wantErr:    lockErr,
			wantEvents: []string{"lookup", "lock"},
		},
		{
			name: "locked recheck failure is not absence",
			lookups: []lookupResult{
				{err: moerr.GetOkExpectedEOB()},
				{err: lookupFailure},
			},
			wantErr:    lookupFailure,
			wantEvents: []string{"lookup", "lock", "lookup"},
		},
		{
			name:        "concurrent create becomes if not exists no-op",
			ifNotExists: true,
			lookups: []lookupResult{
				{err: moerr.GetOkExpectedEOB()},
				{existing: true},
			},
			wantEvents: []string{"lookup", "lock", "lookup"},
		},
		{
			name: "concurrent create becomes strict duplicate",
			lookups: []lookupResult{
				{err: moerr.GetOkExpectedEOB()},
				{existing: true},
			},
			wantErrCode: moerr.ErrDBAlreadyExists,
			wantEvents:  []string{"lookup", "lock", "lookup"},
		},
		{
			name: "create failure has no affected row",
			lookups: []lookupResult{
				{err: moerr.GetOkExpectedEOB()},
				{err: moerr.GetOkExpectedEOB()},
			},
			createErr:  createErr,
			wantCreate: true,
			wantErr:    createErr,
			wantEvents: []string{"lookup", "lock", "lookup", "create"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			eng := mock_frontend.NewMockEngine(ctrl)
			events := make([]string, 0, 4)
			lockStub := gostub.Stub(&lockMoDatabase, func(_ *Compile, name string, mode lock.LockMode) error {
				require.Equal(t, "db1", name)
				require.Equal(t, lock.LockMode_Exclusive, mode)
				events = append(events, "lock")
				return tc.lockErr
			})
			defer lockStub.Reset()

			if len(tc.lookups) != 0 {
				db := mock_frontend.NewMockDatabase(ctrl)
				lookup := 0
				eng.EXPECT().Database(gomock.Any(), "db1", gomock.Any()).DoAndReturn(
					func(context.Context, string, client.TxnOperator) (engine.Database, error) {
						events = append(events, "lookup")
						result := tc.lookups[lookup]
						lookup++
						if result.existing {
							return db, result.err
						}
						return nil, result.err
					},
				).Times(len(tc.lookups))
			}
			if tc.wantCreate {
				eng.EXPECT().Create(gomock.Any(), "db1", gomock.Any()).DoAndReturn(
					func(ctx context.Context, _ string, _ client.TxnOperator) error {
						events = append(events, "create")
						require.Equal(t, tc.databaseType, ctx.Value(defines.DatTypKey{}))
						return tc.createErr
					},
				)
			}

			proc := testutil.NewProcess(t)
			ctx := defines.AttachAccountId(context.Background(), sysAccountId)
			if tc.databaseType != "" {
				ctx = context.WithValue(ctx, defines.DatTypKey{}, tc.databaseType)
			}
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			c := &Compile{e: eng, proc: proc, affectRows: new(atomic.Uint64)}
			s := &Scope{
				Magic: CreateDatabase,
				Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
					Definition: &plan2.DataDefinition_CreateDatabase{CreateDatabase: &plan2.CreateDatabase{
						Database:    "db1",
						IfNotExists: tc.ifNotExists,
					}},
				}}},
			}

			err := c.run(s)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else if tc.wantErrCode != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.wantErrCode), "unexpected error: %v", err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantAffected, c.getAffectedRows())
			require.Equal(t, tc.wantEvents, events)
		})
	}
}

func TestCompileRunRetriesCreateDatabaseAtCatalogLockBoundary(t *testing.T) {
	for _, tc := range []struct {
		name          string
		ifNotExists   bool
		existsOnRetry bool
		wantCreate    bool
		wantAffected  uint64
		wantLockCalls int
		wantEvents    []string
	}{
		{
			name:          "retry then physical create",
			wantCreate:    true,
			wantAffected:  1,
			wantLockCalls: 2,
			wantEvents:    []string{"lookup", "lock", "lookup", "lock", "lookup", "create"},
		},
		{
			name:          "retry observes concurrent create as valid no-op",
			ifNotExists:   true,
			existsOnRetry: true,
			wantLockCalls: 1,
			wantEvents:    []string{"lookup", "lock", "lookup"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			eng := mock_frontend.NewMockEngine(ctrl)
			lockCalls := 0
			lookupCalls := 0
			events := make([]string, 0, 6)
			lockStub := gostub.Stub(&lockMoDatabase, func(_ *Compile, name string, mode lock.LockMode) error {
				require.Equal(t, "retry_db", name)
				require.Equal(t, lock.LockMode_Exclusive, mode)
				events = append(events, "lock")
				lockCalls++
				if lockCalls == 1 {
					return moerr.NewTxnNeedRetryNoCtx()
				}
				return nil
			})
			defer lockStub.Reset()

			db := mock_frontend.NewMockDatabase(ctrl)
			wantLookupCalls := 3
			if tc.existsOnRetry {
				wantLookupCalls = 2
			}
			eng.EXPECT().Database(gomock.Any(), "retry_db", gomock.Any()).DoAndReturn(
				func(context.Context, string, client.TxnOperator) (engine.Database, error) {
					events = append(events, "lookup")
					lookupCalls++
					if tc.existsOnRetry && lookupCalls == 2 {
						return db, nil
					}
					return nil, moerr.GetOkExpectedEOB()
				},
			).Times(wantLookupCalls)
			if tc.wantCreate {
				eng.EXPECT().Create(gomock.Any(), "retry_db", gomock.Any()).DoAndReturn(
					func(context.Context, string, client.TxnOperator) error {
						events = append(events, "create")
						return nil
					},
				).Times(1)
			}

			ctx := defines.AttachAccountId(context.Background(), sysAccountId)
			proc := testutil.NewProcess(t)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			txnClient, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
			proc.Base.TxnClient = txnClient
			proc.Base.TxnOperator = txnOp
			pn := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_CREATE_DATABASE,
				Definition: &plan2.DataDefinition_CreateDatabase{CreateDatabase: &plan2.CreateDatabase{
					Database: "retry_db", IfNotExists: tc.ifNotExists,
				}},
			}}}
			c := NewCompile("test", "", "create database retry_db", "", "", eng, proc, nil, false, nil, time.Now())
			require.NoError(t, c.Compile(ctx, pn, nil))

			result, err := c.Run(0)
			require.NoError(t, err)
			require.Equal(t, tc.wantLockCalls, lockCalls)
			require.Equal(t, 1, c.retryTimes)
			require.Equal(t, tc.wantAffected, result.AffectRows)
			require.Equal(t, tc.wantEvents, events)
			c.Release()
		})
	}

	t.Run("non-retry lock failure has no catalog side effects", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		eng := mock_frontend.NewMockEngine(ctrl)
		lockErr := errors.New("catalog lock unavailable")
		lookupCalled := false
		eng.EXPECT().Database(gomock.Any(), "retry_db", gomock.Any()).DoAndReturn(
			func(context.Context, string, client.TxnOperator) (engine.Database, error) {
				lookupCalled = true
				return nil, moerr.GetOkExpectedEOB()
			},
		).Times(1)
		lockStub := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			require.True(t, lookupCalled)
			return lockErr
		})
		defer lockStub.Reset()

		ctx := defines.AttachAccountId(context.Background(), sysAccountId)
		proc := testutil.NewProcess(t)
		proc.Ctx = ctx
		proc.ReplaceTopCtx(ctx)
		txnClient, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
		proc.Base.TxnClient = txnClient
		proc.Base.TxnOperator = txnOp
		pn := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			DdlType: plan2.DataDefinition_CREATE_DATABASE,
			Definition: &plan2.DataDefinition_CreateDatabase{CreateDatabase: &plan2.CreateDatabase{
				Database: "retry_db",
			}},
		}}}
		c := NewCompile("test", "", "create database retry_db", "", "", eng, proc, nil, false, nil, time.Now())
		require.NoError(t, c.Compile(ctx, pn, nil))

		_, err := c.Run(0)
		require.ErrorIs(t, err, lockErr)
		require.Zero(t, c.retryTimes)
		c.Release()
	})
}

func TestTableScopedDDLDatabaseEOBMapsToNoSuchTable(t *testing.T) {
	newCompileWithStubEngine := func(t *testing.T, eng *stubEngine, sql string) *Compile {
		t.Helper()
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)
		ctrl := gomock.NewController(t)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{
			Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC,
		}).AnyTimes()
		txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
		proc.Base.TxnOperator = txnOp
		installDDLLineageLifecycleTestExecutor(t, proc)
		return NewCompile("test", "db1", sql, "", "", eng, proc, nil, false, nil, time.Now())
	}

	t.Run("AlterTableInplace", func(t *testing.T) {
		eng := newStubEngine()
		eng.dbErr = moerr.GetOkExpectedEOB()
		s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_AlterTable{
				AlterTable: &plan2.AlterTable{
					Database: "db1",
					TableDef: &plan2.TableDef{Name: "t2"},
				},
			},
		}}}}

		err := s.AlterTableInplace(newCompileWithStubEngine(t, eng, "alter table t2 add b int"))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("AlterTableCopy", func(t *testing.T) {
		eng := newStubEngine()
		eng.dbErr = moerr.GetOkExpectedEOB()
		s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_AlterTable{
				AlterTable: &plan2.AlterTable{
					Database: "db1",
					TableDef: &plan2.TableDef{Name: "t2"},
				},
			},
		}}}}

		err := s.AlterTableCopy(newCompileWithStubEngine(t, eng, "alter table t2 add b int"))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("CreateIndexDatabaseLookup", func(t *testing.T) {
		eng := newStubEngine()
		eng.dbErr = moerr.GetOkExpectedEOB()
		s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_CreateIndex{
				CreateIndex: &plan2.CreateIndex{
					Database: "db1",
					Table:    "t2",
					TableDef: &plan2.TableDef{Name: "t2"},
				},
			},
		}}}}

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error { return nil })
		defer lockMoDb.Reset()
		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error { return nil })
		defer lockMoTbl.Reset()

		err := s.CreateIndex(newCompileWithStubEngine(t, eng, "create index t2_idx on t2(a)"))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("CreateIndexLockDatabase", func(t *testing.T) {
		eng := newStubEngine()
		s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_CreateIndex{
				CreateIndex: &plan2.CreateIndex{
					Database: "db1",
					Table:    "t2",
					TableDef: &plan2.TableDef{Name: "t2"},
				},
			},
		}}}}

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return moerr.GetOkExpectedEOB()
		})
		defer lockMoDb.Reset()

		err := s.CreateIndex(newCompileWithStubEngine(t, eng, "create index t2_idx on t2(a)"))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("DropIndex", func(t *testing.T) {
		eng := newStubEngine()
		eng.dbErr = moerr.GetOkExpectedEOB()
		s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_DropIndex{
				DropIndex: &plan2.DropIndex{
					Database:  "db1",
					Table:     "t2",
					IndexName: "t2_idx",
				},
			},
		}}}}

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error { return nil })
		defer lockMoDb.Reset()

		err := s.DropIndex(newCompileWithStubEngine(t, eng, "drop index t2_idx on t2"))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("DropIndexIfExistsNoop", func(t *testing.T) {
		s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_DropIndex{
				DropIndex: &plan2.DropIndex{
					Database: "db1",
					Table:    "t2",
				},
			},
		}}}}

		err := s.DropIndex(newCompileWithStubEngine(t, newStubEngine(), "drop index if exists t2_idx on t2"))
		require.NoError(t, err)
	})

	t.Run("DropTableSingle", func(t *testing.T) {
		eng := newStubEngine()
		eng.dbErr = moerr.GetOkExpectedEOB()
		c := newCompileWithStubEngine(t, eng, "drop table t2")
		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error { return nil })
		defer lockMoDb.Reset()
		err := c.withDropLifecycle(dropLifecycleAdmission{}, func() error {
			return dropTableScope(&plan2.DropTable{Database: "db1", Table: "t2"}).DropTable(c)
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("TemporaryPlanDoesNotFallThroughToPermanentTable", func(t *testing.T) {
		c := newCompileWithStubEngine(t, newStubEngine(), "drop temporary table t2")
		c.proc.Session = &testInternalExecutorSession{}
		qry := &plan2.DropTable{
			Database: "db1",
			Table:    "t2",
			TableDef: &plan2.TableDef{IsTemporary: true},
		}

		err := dropTableScope(qry).DropTable(c)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))

		qry.IfExists = true
		require.NoError(t, dropTableScope(qry).DropTable(c))
	})
}

func TestCreateIndexLockProtocol(t *testing.T) {
	newCompile := func(t *testing.T, eng *stubEngine) *Compile {
		t.Helper()
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)
		return NewCompile("test", "db1", "create index idx_a on t1(a)", "", "", eng, proc, nil, false, nil, time.Now())
	}
	newScope := func() *Scope {
		return &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_CreateIndex{CreateIndex: &plan2.CreateIndex{
				Database: "db1",
				Table:    "t1",
				TableDef: &plan2.TableDef{Name: "t1", TblId: 42},
			}},
		}}}}
	}

	t.Run("metadata conflict rebuilds the plan", func(t *testing.T) {
		eng := newStubEngine()
		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error { return nil })
		defer lockMoDb.Reset()
		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetry(context.Background())
		})
		defer lockMoTbl.Reset()

		err := newScope().CreateIndex(newCompile(t, eng))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	})

	t.Run("base relation lock publishes a definition fence", func(t *testing.T) {
		eng := newStubEngine()
		db := newStubDatabase("db1")
		relation := newStubRelation("t1")
		relation.tableID = 42
		db.rels["t1"] = relation
		eng.dbs["db1"] = db

		metadataLocked := false
		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error { return nil })
		defer lockMoDb.Reset()
		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, dbName, tableName string, mode lock.LockMode) error {
			require.Equal(t, "db1", dbName)
			require.Equal(t, "t1", tableName)
			require.Equal(t, lock.LockMode_Exclusive, mode)
			metadataLocked = true
			return nil
		})
		defer lockMoTbl.Reset()
		stop := errors.New("stop after base-table lock")
		baseLock := gostub.Stub(&lockTable, func(
			_ context.Context,
			_ engine.Engine,
			_ *process.Process,
			locked engine.Relation,
			dbName string,
			definitionChanged bool,
		) error {
			require.True(t, metadataLocked)
			require.Same(t, relation, locked)
			require.Equal(t, "db1", dbName)
			require.True(t, definitionChanged)
			return stop
		})
		defer baseLock.Reset()

		err := newScope().CreateIndex(newCompile(t, eng))
		require.ErrorIs(t, err, stop)
	})
}

type testCreateIndexLogtailBarrier struct {
	engine.Engine
	acquire func(context.Context) (timestamp.Timestamp, error)
}

func (e *testCreateIndexLogtailBarrier) AcquireLogtailReadBarrier(
	ctx context.Context,
) (timestamp.Timestamp, error) {
	return e.acquire(ctx)
}

func TestAdvanceCreateIndexSnapshotFailsClosed(t *testing.T) {
	frontier := timestamp.Timestamp{PhysicalTime: 80, LogicalTime: 9}
	wantErr := errors.New("snapshot refresh failed")

	newCompile := func(t *testing.T, eng engine.Engine) (*Compile, *mock_frontend.MockTxnOperator) {
		t.Helper()
		service := t.Name()
		rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, nil)
		moruntime.SetupServiceBasedRuntime(service, rt)
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion39)

		ctrl := gomock.NewController(t)
		lockService := mock_lock.NewMockLockService(ctrl)
		lockService.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: service}).AnyTimes()
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{
			Mode:      txn.TxnMode_Pessimistic,
			Isolation: txn.TxnIsolation_RC,
		}).AnyTimes()

		proc := testutil.NewProcess(t)
		proc.Base.LockService = lockService
		proc.Base.TxnOperator = txnOp
		return &Compile{proc: proc, e: eng}, txnOp
	}
	newBarrier := func(err error) engine.Engine {
		return &testCreateIndexLogtailBarrier{acquire: func(context.Context) (timestamp.Timestamp, error) {
			return frontier, err
		}}
	}

	t.Run("missing ordered barrier capability", func(t *testing.T) {
		c, _ := newCompile(t, newStubEngine())
		require.ErrorContains(t, c.advanceIndexDDLSnapshot(), "barrier is unavailable")
	})

	t.Run("ordered barrier failure", func(t *testing.T) {
		c, _ := newCompile(t, newBarrier(wantErr))
		require.ErrorIs(t, c.advanceIndexDDLSnapshot(), wantErr)
	})

	t.Run("missing workspace", func(t *testing.T) {
		c, txnOp := newCompile(t, newBarrier(nil))
		txnOp.EXPECT().GetWorkspace().Return(nil)
		require.ErrorContains(t, c.advanceIndexDDLSnapshot(), "missing workspace")
	})

	t.Run("workspace advance failure", func(t *testing.T) {
		c, txnOp := newCompile(t, newBarrier(nil))
		workspace := mock_frontend.NewMockWorkspace(gomock.NewController(t))
		workspace.EXPECT().AdvanceSnapshot(gomock.Any(), frontier).Return(wantErr)
		txnOp.EXPECT().GetWorkspace().Return(workspace)
		require.ErrorIs(t, c.advanceIndexDDLSnapshot(), wantErr)
	})

	t.Run("workspace remains at the frontier", func(t *testing.T) {
		c, txnOp := newCompile(t, newBarrier(nil))
		workspace := mock_frontend.NewMockWorkspace(gomock.NewController(t))
		workspace.EXPECT().AdvanceSnapshot(gomock.Any(), frontier).Return(nil)
		txnOp.EXPECT().GetWorkspace().Return(workspace)
		txnOp.EXPECT().SnapshotTS().Return(frontier)
		require.ErrorContains(t, c.advanceIndexDDLSnapshot(), "did not advance past")
	})
}

func Test_lockIndexTable(t *testing.T) {
	ctrl := gomock.NewController(t)
	db := mock_frontend.NewMockDatabase(ctrl)
	db.EXPECT().Relation(gomock.Any(), "index_table", gomock.Any()).Return(
		nil, moerr.NewNoSuchTableNoCtx("db1", "index_table"),
	)

	err := lockIndexTable(context.Background(), db, nil, nil, "index_table", false)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "unexpected error: %v", err)
}

func TestLockIndexTableForAlterMissingGeneration(t *testing.T) {
	plannedIndex := &plan2.IndexDef{
		IndexName:      "idx_v",
		IndexTableName: "__mo_index_idx_v_old",
		TableExist:     true,
	}
	tests := []struct {
		name                    string
		parentDefinitionChanged bool
		currentParentID         uint64
		currentIndexes          []*plan2.IndexDef
		currentParentErr        error
		wantCode                uint16
	}{
		{
			name:                    "parent lock already proved stale generation",
			parentDefinitionChanged: true,
			wantCode:                moerr.ErrTxnNeedRetryWithDefChanged,
		},
		{
			name:            "replacement parent generation retries",
			currentParentID: 11,
			wantCode:        moerr.ErrTxnNeedRetryWithDefChanged,
		},
		{
			name:            "replacement hidden index generation retries",
			currentParentID: 10,
			currentIndexes: []*plan2.IndexDef{{
				IndexName:      "idx_v",
				IndexTableName: "__mo_index_idx_v_new",
				TableExist:     true,
			}},
			wantCode: moerr.ErrTxnNeedRetryWithDefChanged,
		},
		{
			name:             "dropped parent retries",
			currentParentErr: moerr.NewNoSuchTableNoCtx("db1", "parent"),
			wantCode:         moerr.ErrTxnNeedRetryWithDefChanged,
		},
		{
			name:            "persistent missing hidden relation returns no such table",
			currentParentID: 10,
			currentIndexes:  []*plan2.IndexDef{plannedIndex},
			wantCode:        moerr.ErrNoSuchTable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			db := mock_frontend.NewMockDatabase(ctrl)
			db.EXPECT().Relation(gomock.Any(), plannedIndex.IndexTableName, gomock.Any()).Return(
				nil, moerr.NewNoSuchTableNoCtx("db1", plannedIndex.IndexTableName),
			)
			if !tt.parentDefinitionChanged {
				if tt.currentParentErr != nil {
					db.EXPECT().Relation(gomock.Any(), "parent", gomock.Any()).Return(nil, tt.currentParentErr)
				} else {
					parent := mock_frontend.NewMockRelation(ctrl)
					db.EXPECT().Relation(gomock.Any(), "parent", gomock.Any()).Return(parent, nil)
					parent.EXPECT().GetTableID(gomock.Any()).Return(tt.currentParentID)
					if tt.currentParentID == 10 {
						parent.EXPECT().CopyTableDef(gomock.Any()).Return(&plan2.TableDef{Indexes: tt.currentIndexes})
					}
				}
			}

			err := lockIndexTableForAlter(
				context.Background(), db, nil, nil, "parent", 10, plannedIndex,
				tt.parentDefinitionChanged,
			)
			require.True(t, moerr.IsMoErrCode(err, tt.wantCode), "unexpected error: %v", err)
		})
	}
}

func TestScope_CreateTable(t *testing.T) {
	stubs := gostub.New()
	defer stubs.Reset()

	stubs.Stub(&engine.PlanDefsToExeDefs, func(_ *plan.TableDef) ([]engine.TableDef, *api.SchemaExtra, error) {
		return nil, nil, nil
	})
	stubs.Stub(&lockMoDatabase, func(c *Compile, dbName string, lockMode lock.LockMode) error {
		return nil
	})
	stubs.Stub(&lockMoTable, func(c *Compile, dbName string, tblName string, lockMode lock.LockMode) error {
		return nil
	})
	stubs.Stub(&checkIndexInitializable, func(dbName string, tblName string) bool {
		return true
	})
	stubs.Stub(&maybeCreateAutoIncrement, func(
		ctx context.Context,
		sid string,
		db engine.Database,
		def *plan.TableDef,
		txnOp client.TxnOperator,
		nameResolver func() string) error {
		return nil
	})

	tableDef := &plan.TableDef{
		Name: "dept",
		Cols: []*plan.ColDef{
			{
				ColId: 0,
				Name:  "deptno",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          27,
					NotNullable: false,
					AutoIncr:    true,
					Width:       32,
					Scale:       -1,
				},
				Default: &plan2.Default{},
				NotNull: true,
				Primary: true,
				Pkidx:   0,
			},
			{
				ColId: 1,
				Name:  "dname",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       15,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
			{
				ColId: 2,
				Name:  "loc",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       50,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
		},
		Pkey: &plan.PrimaryKeyDef{
			Cols:        nil,
			PkeyColId:   0,
			PkeyColName: "deptno",
			Names:       []string{"deptno"},
		},
		Defs: []*plan2.TableDef_DefType{
			{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{
								Key:   "relkind",
								Value: "r",
							},
						},
					},
				},
			},
		},
	}

	createTableDef := &plan2.CreateTable{
		IfNotExists: false,
		Database:    "test",
		Replace:     false,
		TableDef:    tableDef,
	}

	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_CREATE_TABLE,
				Definition: &plan2.DataDefinition_CreateTable{
					CreateTable: createTableDef,
				},
			},
		},
	}

	s := &Scope{
		Magic:     CreateTable,
		Plan:      cplan,
		TxnOffset: 0,
	}

	sql := `create table dept(
		deptno int unsigned auto_increment COMMENT '部门编号',
		dname varchar(15) COMMENT '部门名称',
		loc varchar(50)  COMMENT '部门所在位置',
		primary key(deptno)
	) COMMENT='部门表'`

	convey.Convey("create table FaultTolerance1", t, func() {
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)

		eng := newStubEngine()
		db := newStubDatabase("test")
		eng.dbs["test"] = db
		db.relExistsErr = moerr.NewInternalErrorNoCtx("test error")

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.CreateTable(c))
	})

	convey.Convey("create table FaultTolerance2", t, func() {
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)

		eng := newStubEngine()
		db := newStubDatabase("test")
		eng.dbs["test"] = db
		// To simulate "table exists" error when IfNotExists=false
		db.rels["dept"] = newStubRelation("dept")

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.CreateTable(c))
	})

	convey.Convey("create table FaultTolerance3", t, func() {
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)

		eng := newStubEngine()
		eng.dbs["test"] = newStubDatabase("test")

		planDef2ExecDef := gostub.Stub(&engine.PlanDefsToExeDefs, func(_ *plan.TableDef) ([]engine.TableDef, *api.SchemaExtra, error) {
			return nil, nil, moerr.NewInternalErrorNoCtx("test error")
		})
		defer planDef2ExecDef.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.CreateTable(c))
	})

	convey.Convey("create table FaultTolerance4", t, func() {
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)

		eng := newStubEngine()
		eng.dbs["test"] = newStubDatabase("test")

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockMoTbl.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.CreateTable(c))
	})

	convey.Convey("create table FaultTolerance5", t, func() {
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)

		eng := newStubEngine()
		db := newStubDatabase("test")
		db.createErr = moerr.NewInternalErrorNoCtx("test err")
		eng.dbs["test"] = db

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoTbl.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.CreateTable(c))
	})

	convey.Convey("create table FaultTolerance10", t, func() {
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)

		eng := newStubEngine()
		eng.dbs["test"] = newStubDatabase("test")

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoTbl.Reset()

		checkIndexInit := gostub.Stub(&checkIndexInitializable, func(_ string, _ string) bool {
			return false
		})
		defer checkIndexInit.Reset()

		createAutoIncrement := gostub.Stub(&maybeCreateAutoIncrement, func(_ context.Context, _ string, _ engine.Database, _ *plan.TableDef, _ client.TxnOperator, _ func() string) error {
			return moerr.NewInternalErrorNoCtx("test err")
		})
		defer createAutoIncrement.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.CreateTable(c))
	})
}

func TestScopeCreateTemporaryTableRestoresCachedPlanOnError(t *testing.T) {
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&engine.PlanDefsToExeDefs, func(_ *plan2.TableDef) ([]engine.TableDef, *api.SchemaExtra, error) {
		return nil, nil, moerr.NewInternalErrorNoCtx("stop after temporary names are rewritten")
	})

	indexTable := &plan2.TableDef{
		Name: "idx_table", TableType: catalog.SystemOrdinaryRel, TblId: 42,
	}
	index := &plan2.IndexDef{IndexTableName: indexTable.Name}
	createTable := &plan2.CreateTable{
		Database: "test", Temporary: true,
		TableDef:    &plan2.TableDef{Name: "temporary_table", Indexes: []*plan2.IndexDef{index}},
		IndexTables: []*plan2.TableDef{indexTable},
	}
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_CreateTable{CreateTable: createTable},
	}}}}
	proc := testutil.NewProcess(t)
	proc.Session = &testInternalExecutorSession{}
	c := NewCompile("test", "test", "create temporary table temporary_table (a int)", "", "", nil, proc, nil, false, nil, time.Now())

	require.Error(t, s.CreateTable(c))
	require.Equal(t, "temporary_table", createTable.TableDef.Name)
	require.Equal(t, "idx_table", indexTable.Name)
	require.Equal(t, catalog.SystemOrdinaryRel, indexTable.TableType)
	require.False(t, indexTable.IsTemporary)
	require.Equal(t, uint64(42), indexTable.TblId)
	require.Equal(t, "idx_table", index.IndexTableName)
}

type trackingTempTableSession struct {
	tables map[string]string
}

func (s *trackingTempTableSession) GetTempTable(dbName, alias string) (string, bool) {
	realName, ok := s.tables[defines.TempTableAliasKey(dbName, alias)]
	return realName, ok
}

func (s *trackingTempTableSession) AddTempTable(dbName, alias, realName string) {
	s.tables[defines.TempTableAliasKey(dbName, alias)] = realName
}

func (s *trackingTempTableSession) RemoveTempTable(dbName, alias string) {
	delete(s.tables, defines.TempTableAliasKey(dbName, alias))
}

func (s *trackingTempTableSession) RemoveTempTableByRealName(string) {}

func (s *trackingTempTableSession) GetSqlModeNoAutoValueOnZero() (bool, bool) {
	return false, false
}

func TestScopeCreateTemporaryTableRollsBackAliasAfterLateFailure(t *testing.T) {
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&engine.PlanDefsToExeDefs, func(_ *plan2.TableDef) ([]engine.TableDef, *api.SchemaExtra, error) {
		return nil, &api.SchemaExtra{}, nil
	})
	stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
	stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
	stubs.Stub(&checkIndexInitializable, func(string, string) bool { return false })
	stubs.Stub(&maybeCreateAutoIncrement, func(
		context.Context, string, engine.Database, *plan2.TableDef, client.TxnOperator, func() string,
	) error {
		return moerr.NewInternalErrorNoCtx("late failure")
	})

	createTable := &plan2.CreateTable{
		Database: "test", Temporary: true, TableDef: &plan2.TableDef{Name: "temporary_table"},
	}
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_CreateTable{CreateTable: createTable},
	}}}}
	proc := testutil.NewProcess(t)
	session := &trackingTempTableSession{tables: make(map[string]string)}
	proc.Session = session
	eng := newStubEngine()
	eng.dbs["test"] = newStubDatabase("test")
	c := NewCompile("test", "test", "create temporary table temporary_table (a int)", "", "", eng, proc, nil, false, nil, time.Now())

	require.Error(t, s.CreateTable(c))
	_, exists := session.GetTempTable("test", "temporary_table")
	require.False(t, exists)
}

func TestScopeRestoreTemporaryCloneValidatesPhysicalDestination(t *testing.T) {
	newClonePlan := func() *plan2.CloneTable {
		createTable := &plan2.CreateTable{
			Database: "test", Temporary: true,
			TableDef: &plan2.TableDef{Name: "temporary_table"},
		}
		createPlan := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_CreateTable{CreateTable: createTable},
		}}}
		return &plan2.CloneTable{
			CreateTable: createPlan, DstDatabaseName: "test", DstTableName: "temporary_table",
		}
	}

	tests := []struct {
		name    string
		setup   func(*process.Process, *stubEngine)
		wantErr string
	}{
		{
			name:    "session is required",
			setup:   func(*process.Process, *stubEngine) {},
			wantErr: "session not found for temporary table clone",
		},
		{
			name: "alias must be registered",
			setup: func(proc *process.Process, _ *stubEngine) {
				proc.Session = &trackingTempTableSession{tables: make(map[string]string)}
			},
			wantErr: "temporary table clone destination test.temporary_table is not registered",
		},
		{
			name: "database lookup error is preserved",
			setup: func(proc *process.Process, eng *stubEngine) {
				session := &trackingTempTableSession{tables: make(map[string]string)}
				session.AddTempTable("test", "temporary_table", "physical_temporary_table")
				proc.Session = session
				eng.dbErr = errors.New("database lookup failed")
			},
			wantErr: "database lookup failed",
		},
		{
			name: "physical relation must exist",
			setup: func(proc *process.Process, eng *stubEngine) {
				session := &trackingTempTableSession{tables: make(map[string]string)}
				session.AddTempTable("test", "temporary_table", "physical_temporary_table")
				proc.Session = session
				eng.dbs["test"] = newStubDatabase("test")
			},
			wantErr: "no such table test.physical_temporary_table",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			eng := newStubEngine()
			test.setup(proc, eng)
			c := NewCompile("test", "test", "create temporary table temporary_table clone src", "", "", eng, proc, nil, false, nil, time.Now())

			originalCtx := proc.Ctx
			err := (&Scope{}).RestoreTable(c, newClonePlan())
			require.ErrorContains(t, err, test.wantErr)
			require.Same(t, originalCtx, proc.Ctx, "failed restore must not retain the borrowed session context")
		})
	}
}

func TestScope_CreateView(t *testing.T) {
	t.Run("replace_rc_without_database", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		proc := testutil.NewProcess(t)
		proc.Ctx = defines.AttachAccountId(proc.Ctx, catalog.System_Account)
		op := mock_frontend.NewMockTxnOperator(ctrl)
		op.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC}).AnyTimes()
		proc.Base.TxnOperator = op
		// No engine, lockservice or Snapshot calls are permitted: an empty
		// database must be rejected before lifecycle admission has side effects.
		eng := mock_frontend.NewMockEngine(ctrl)
		proc.Base.LockService = mock_lock.NewMockLockService(ctrl)
		scope := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			Definition: &plan2.DataDefinition_CreateView{CreateView: &plan2.CreateView{
				Replace: true, TableDef: &plan2.TableDef{Name: "v"},
			}},
		}}}}
		require.True(t, moerr.IsMoErrCode(scope.CreateView(&Compile{proc: proc, e: eng}), moerr.ErrNoDB))
	})
	tableDef := &plan.TableDef{
		Name: "v1",
		Cols: []*plan.ColDef{
			{
				Name: "deptno",
				Alg:  plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          27,
					NotNullable: true,
					AutoIncr:    true,
					Width:       32,
					Scale:       -1,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
			},
			{
				Name: "dname",
				Alg:  plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       15,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
			},
			{
				Name: "loc",
				Alg:  plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       50,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
			},
		},
		ViewSql: &plan2.ViewDef{
			View: `{"Stmt":"create view v1 as select * from dept","DefaultDatabase":"db1"}`,
		},
		Defs: []*plan2.TableDef_DefType{
			{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{
								Key:   "relkind",
								Value: "v",
							},
						},
					},
				},
			},
		},
	}

	createViewDef := &plan2.CreateView{
		IfNotExists: false,
		Database:    "test",
		Replace:     false,
		TableDef:    tableDef,
	}

	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_CREATE_VIEW,
				Definition: &plan2.DataDefinition_CreateView{
					CreateView: createViewDef,
				},
			},
		},
	}

	s := &Scope{
		Magic:     CreateView,
		Plan:      cplan,
		TxnOffset: 0,
	}

	convey.Convey("create table FaultTolerance1", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)

		ctx := defines.AttachAccountId(context.Background(), sysAccountId)
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)
		txnCli, txnOp := newTestTxnClientAndOp(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		meta_relation := mock_frontend.NewMockRelation(ctrl)
		meta_relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		mockDbMeta := mock_frontend.NewMockDatabase(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockDbMeta, nil).AnyTimes()

		mockDbMeta.EXPECT().RelationExists(gomock.Any(), "v1", gomock.Any()).Return(false, moerr.NewInternalErrorNoCtx("test"))
		mockDbMeta.EXPECT().Relation(gomock.Any(), catalog.MO_DATABASE, gomock.Any()).Return(meta_relation, nil).AnyTimes()

		sql := `create view v1 as select * from dept`
		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.CreateView(c))
	})

	convey.Convey("create table FaultTolerance1", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)

		ctx := context.Background()
		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOp(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		relation := mock_frontend.NewMockRelation(ctrl)

		meta_relation := mock_frontend.NewMockRelation(ctrl)
		meta_relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()

		mockDbMeta := mock_frontend.NewMockDatabase(ctrl)
		mockDbMeta.EXPECT().Relation(gomock.Any(), "v1", gomock.Any()).Return(relation, nil).AnyTimes()
		mockDbMeta.EXPECT().RelationExists(gomock.Any(), "v1", gomock.Any()).Return(false, nil).AnyTimes()
		mockDbMeta.EXPECT().Relation(gomock.Any(), catalog.MO_DATABASE, gomock.Any()).Return(meta_relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, name string, arg any) (engine.Database, error) {
			return mockDbMeta, nil
		}).AnyTimes()

		sql := `create view v1 as select * from dept`
		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.CreateView(c))
	})

}

func TestScope_CreateTableIfNotExistsAsSelectWhenTableExists(t *testing.T) {
	stubs := gostub.New()
	defer stubs.Reset()

	stubs.Stub(&engine.PlanDefsToExeDefs, func(_ *plan.TableDef) ([]engine.TableDef, *api.SchemaExtra, error) {
		return nil, nil, nil
	})
	stubs.Stub(&lockMoDatabase, func(c *Compile, dbName string, lockMode lock.LockMode) error {
		return nil
	})

	tableDef := &plan2.TableDef{
		Name: "dept",
	}

	createTableDef := &plan2.CreateTable{
		IfNotExists:       true,
		Database:          "test",
		TableDef:          tableDef,
		CreateAsSelectSql: "insert into `test`.`dept` select 1",
	}

	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_CREATE_TABLE,
				Definition: &plan2.DataDefinition_CreateTable{
					CreateTable: createTableDef,
				},
			},
		},
	}

	s := &Scope{
		Magic:     CreateTable,
		Plan:      cplan,
		TxnOffset: 0,
	}

	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)

	eng := newStubEngine()
	db := newStubDatabase("test")
	db.rels["dept"] = newStubRelation("dept")
	eng.dbs["test"] = db

	c := NewCompile(
		"test",
		"test",
		"create table if not exists dept as select 1",
		"",
		"",
		eng,
		proc,
		nil,
		false,
		nil,
		time.Now(),
	)

	assert.NoError(t, s.CreateTable(c))
	assert.Nil(t, c.createdTable)
	assert.Equal(t, uint64(0), c.getAffectedRows())
}

func TestDeleteRolePrivilegesForDroppedObjects(t *testing.T) {
	newCompile := func(
		t *testing.T,
		ctx context.Context,
		mocker func(string) (executor.Result, error),
	) *Compile {
		t.Helper()
		proc := testutil.NewProcess(t)
		proc.Ctx = ctx
		proc.ReplaceTopCtx(ctx)
		moruntime.ServiceRuntime(proc.GetService()).SetGlobalVariables(
			moruntime.InternalSQLExecutor,
			executor.NewMemExecutor(mocker),
		)
		return &Compile{proc: proc, pn: &plan2.Plan{}}
	}

	t.Run("table uses logical object id", func(t *testing.T) {
		var sqls []string
		c := newCompile(t, context.Background(), func(sql string) (executor.Result, error) {
			sqls = append(sqls, sql)
			return executor.Result{}, nil
		})

		require.NoError(t, c.deleteRolePrivilegesForDroppedRelation(42))
		require.Equal(t, []string{
			"delete from mo_catalog.mo_role_privs where obj_id = 42;",
		}, sqls)
	})

	t.Run("database removes database and child object scopes once", func(t *testing.T) {
		var sqls []string
		c := newCompile(t, context.Background(), func(sql string) (executor.Result, error) {
			sqls = append(sqls, sql)
			return executor.Result{}, nil
		})

		require.NoError(t, c.deleteRolePrivilegesForDroppedDatabase(7, 11))
		require.Equal(t, []string{
			"delete from mo_catalog.mo_role_privs where obj_id = 11 or obj_id in " +
				"(select rel_logical_id from mo_catalog.mo_tables where account_id = 7 and reldatabase_id = 11);",
		}, sqls)
	})

	t.Run("internal bulk lifecycle skips redundant cleanup", func(t *testing.T) {
		ctx := context.WithValue(context.Background(), defines.IgnoreForeignKey{}, true)
		var sqls []string
		c := newCompile(t, ctx, func(sql string) (executor.Result, error) {
			sqls = append(sqls, sql)
			return executor.Result{}, nil
		})

		require.NoError(t, c.deleteRolePrivilegesForDroppedRelation(42))
		require.NoError(t, c.deleteRolePrivilegesForDroppedDatabase(7, 11))
		require.Empty(t, sqls)
	})

	t.Run("zero ids cannot target global grants", func(t *testing.T) {
		c := newCompile(t, context.Background(), func(string) (executor.Result, error) {
			t.Fatal("zero object id must not execute cleanup SQL")
			return executor.Result{}, nil
		})

		require.ErrorContains(t, c.deleteRolePrivilegesForDroppedRelation(0), "relation ID 0")
		require.ErrorContains(t, c.deleteRolePrivilegesForDroppedDatabase(7, 0), "database ID 0")
	})

	t.Run("cleanup errors abort the drop transaction", func(t *testing.T) {
		cleanupErr := errors.New("cleanup failed")
		c := newCompile(t, context.Background(), func(string) (executor.Result, error) {
			return executor.Result{}, cleanupErr
		})

		require.ErrorIs(t, c.deleteRolePrivilegesForDroppedRelation(42), cleanupErr)
		require.ErrorIs(t, c.deleteRolePrivilegesForDroppedDatabase(7, 11), cleanupErr)
	})
}

func TestDropIndexChildRelationCleansLegacyPrivileges(t *testing.T) {
	ctx := context.Background()
	proc := testutil.NewProcess(t)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	var sqls []string
	moruntime.ServiceRuntime(proc.GetService()).SetGlobalVariables(
		moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			sqls = append(sqls, sql)
			return executor.Result{}, nil
		}),
	)
	db := newStubDatabase("db")
	db.rels["__mo_index_legacy"] = &stubRelation{
		name: "__mo_index_legacy", tableDef: &plan2.TableDef{LogicalId: 88},
	}
	c := &Compile{proc: proc, pn: &plan2.Plan{}}

	require.NoError(t, c.dropIndexChildRelation(db, "__mo_index_legacy", false))
	require.NotContains(t, db.rels, "__mo_index_legacy")
	require.Equal(t, []string{
		"delete from mo_catalog.mo_role_privs where obj_id = 88;",
	}, sqls)
}

func TestAlterTableInplaceDropIndexUsesParentOwnedDelete(t *testing.T) {
	ctrl := gomock.NewController(t)
	const (
		indexName = "idx_v"
		childName = "__mo_index_idx_v"
	)
	deleteEntered := make(chan struct{})
	releaseDelete := make(chan struct{})
	var releaseDeleteOnce sync.Once
	release := func() { releaseDeleteOnce.Do(func() { close(releaseDelete) }) }
	t.Cleanup(release)
	deleteErr := errors.New("injected child delete failure")
	unexpectedSQL := make(chan string, 1)

	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	txnCli, txnOp := newTestTxnClientAndOp(ctrl)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp
	moruntime.ServiceRuntime(proc.GetService()).SetGlobalVariables(
		moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			select {
			case unexpectedSQL <- sql:
			default:
			}
			return executor.Result{}, errors.New("unexpected nested SQL")
		}),
	)

	tableDef := &plan2.TableDef{TblId: 42, Name: "t", Indexes: []*plan2.IndexDef{{
		IndexName: indexName, IndexTableName: childName, TableExist: true,
	}}}
	parent := mock_frontend.NewMockRelation(ctrl)
	child := mock_frontend.NewMockRelation(ctrl)
	parent.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).AnyTimes()
	parent.EXPECT().GetDBID(gomock.Any()).Return(uint64(7)).AnyTimes()
	parent.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{IndexTables: []uint64{88}})
	child.EXPECT().GetTableDef(gomock.Any()).Return(&plan2.TableDef{LogicalId: 88}).AnyTimes()
	child.EXPECT().GetTableID(gomock.Any()).Return(uint64(88))

	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().GetDatabaseId(gomock.Any()).Return("7")
	gomock.InOrder(
		database.EXPECT().Relation(gomock.Any(), "t", gomock.Any()).Return(parent, nil),
		database.EXPECT().Relation(gomock.Any(), childName, gomock.Any()).Return(child, nil),
		database.EXPECT().Relation(gomock.Any(), childName, gomock.Any()).Return(child, nil),
		database.EXPECT().Delete(gomock.Any(), childName).DoAndReturn(func(context.Context, string) error {
			close(deleteEntered)
			<-releaseDelete
			return deleteErr
		}),
	)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "test", gomock.Any()).Return(database, nil)

	getConstraintDef := gostub.Stub(&GetConstraintDef, func(context.Context, engine.Relation) (*engine.ConstraintDef, error) {
		return &engine.ConstraintDef{}, nil
	})
	defer getConstraintDef.Reset()

	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		DdlType: plan2.DataDefinition_ALTER_TABLE,
		Definition: &plan2.DataDefinition_AlterTable{AlterTable: &plan2.AlterTable{
			Database: "test", TableDef: tableDef,
			Actions: []*plan2.AlterTable_Action{{Action: &plan2.AlterTable_Action_Drop{
				Drop: &plan2.AlterTableDrop{Name: indexName, Typ: plan2.AlterTableDrop_INDEX},
			}}},
		}},
	}}}}
	c := NewCompile("test", "test", "alter table t drop index idx_v", "", "", eng, proc, nil, false, nil, time.Now())
	c.pn = s.Plan
	done := make(chan error, 1)
	go func() { done <- s.AlterTableInplace(c) }()

	select {
	case <-deleteEntered:
	case err := <-done:
		t.Fatalf("ALTER returned before reaching direct child deletion: %v", err)
	}
	select {
	case sql := <-unexpectedSQL:
		t.Fatalf("ALTER recursively entered SQL DDL before direct child deletion: %s", sql)
	default:
	}
	select {
	case err := <-done:
		t.Fatalf("ALTER returned before the direct delete barrier was released: %v", err)
	default:
	}
	release()
	require.ErrorIs(t, <-done, deleteErr)
	select {
	case sql := <-unexpectedSQL:
		t.Fatalf("failed child deletion must not continue catalog mutation SQL: %s", sql)
	default:
	}
}

func TestValidateSequenceReferences(t *testing.T) {
	proc := testutil.NewProcess(t)
	op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
	meta := txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC}
	op.EXPECT().Txn().DoAndReturn(func() txn.TxnMeta { return meta }).AnyTimes()
	proc.Base.TxnOperator = op
	eng := newStubEngine()
	db := newStubDatabase("owner")
	eng.dbs["owner"] = db
	for _, name := range []string{"a", "z"} {
		db.rels[name] = &stubRelation{tableDef: &plan2.TableDef{TableType: catalog.SystemSequenceRel}}
	}
	db.rels["ordinary"] = newStubRelation("ordinary")
	c := &Compile{e: eng, proc: proc}
	var locks []string
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockMoDatabase, func(_ *Compile, database string, mode lock.LockMode) error {
		require.Equal(t, lock.LockMode_Shared, mode)
		locks = append(locks, database)
		return nil
	})
	stubs.Stub(&lockMoTable, func(_ *Compile, database, name string, mode lock.LockMode) error {
		require.Equal(t, lock.LockMode_Shared, mode)
		locks = append(locks, database+"."+name)
		return nil
	})
	col := func(name string) *plan2.ColDef {
		return &plan2.ColDef{Default: &plan2.Default{Expr: &plan2.Expr{Expr: &plan2.Expr_F{F: &plan2.Function{
			Func: &plan2.ObjectRef{Obj: planfunction.EncodeOverloadID(planfunction.NEXTVAL, 0)},
			Args: []*plan2.Expr{plan.MakePlan2StringConstExprWithType(name)},
		}}}}}
	}
	def := &plan2.TableDef{Cols: []*plan2.ColDef{col("Z"), col("a"), col("z")}}
	require.NoError(t, c.validateSequenceReferences("owner", def))
	require.Equal(t, []string{"owner.a", "owner.z"}, locks)

	locks = nil
	view := &plan2.TableDef{ViewSql: &plan2.ViewDef{View: `{"DefaultDatabase":"owner","Stmt":"create view peer.v as select nextval('A') n"}`}}
	require.NoError(t, c.validateSequenceReferences("peer", view))
	require.Equal(t, []string{"owner", "owner.a"}, locks)

	// Another session can drop the selected database while the target
	// schema of a qualified view still exists.
	eng.dbErr = moerr.GetOkExpectedEOB()
	err := c.validateSequenceReferences("peer", view)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadDB), err)
	require.Contains(t, err.Error(), "owner")
	eng.dbErr = moerr.NewInternalErrorNoCtx("catalog read failed")
	require.ErrorIs(t, c.validateSequenceReferences("peer", view), eng.dbErr)
	eng.dbErr = nil

	for _, name := range []string{"ordinary", "missing"} {
		err := c.validateSequenceReferences("owner", &plan2.TableDef{Cols: []*plan2.ColDef{col(name)}})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchSequence), err)
	}
	locks = nil
	meta.Mode = txn.TxnMode_Optimistic
	require.True(t, moerr.IsMoErrCode(c.validateSequenceReferences("owner", def), moerr.ErrNotSupported))
	require.NoError(t, c.validateSequenceReferences("owner", &plan2.TableDef{}))
	proc.GetSessionInfo().IsRestore = true
	require.NoError(t, c.validateSequenceReferences("no_db_yet", def))
	require.Empty(t, locks)
}

func TestSequenceDependencyFixedSnapshot(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(proc.Ctx, 0)
	op := mock_frontend.NewMockTxnOperator(ctrl)
	proc.Base.TxnOperator = op
	snapshot := timestamp.Timestamp{PhysicalTime: 10}
	op.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_SI, SnapshotTS: snapshot}).AnyTimes()
	op.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
	op.EXPECT().CreateTS().Return(timestamp.Timestamp{}).AnyTimes()
	op.EXPECT().AddWaitLock(gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(1)).AnyTimes()
	op.EXPECT().RemoveWaitLock(uint64(1)).AnyTimes()
	op.EXPECT().AddLockTable(gomock.Any()).Return(nil).AnyTimes()
	eng := newStubEngine()
	eng.dbs[catalog.MO_CATALOG].rels[catalog.MO_TABLES].tableID = catalog.MO_TABLES_ID
	eng.dbs["db"] = newStubDatabase("db")
	eng.dbs["db"].rels["s"] = &stubRelation{tableDef: &plan2.TableDef{TableType: catalog.SystemSequenceRel}}
	c := &Compile{proc: proc, e: eng}
	watermark := snapshot.Next()
	var modes []lock.LockMode
	proc.Base.LockService = lifecycleAdmissionLockService{lockFn: func(table uint64, opts lock.LockOptions) (lock.Result, error) {
		require.Equal(t, uint64(catalog.MO_TABLES_ID), table)
		modes = append(modes, opts.Mode)
		return lock.Result{LockedOn: lock.LockTable{Table: table, Valid: true}, Timestamp: watermark}, nil
	}}
	// No conflicting waiter is needed. A DROP or CREATE may already have
	// committed while this transaction was using an older catalog snapshot.
	view := &plan2.TableDef{ViewSql: &plan2.ViewDef{View: `{"DefaultDatabase":"db","Stmt":"create view v as select nextval('s') n"}`}}
	require.True(t, moerr.IsMoErrCode(c.validateSequenceReferences("db", view), moerr.ErrTxnWWConflict))
	require.True(t, moerr.IsMoErrCode(c.updateSequenceDependents("db", "s", ""), moerr.ErrTxnWWConflict))
	watermark = snapshot
	require.NoError(t, c.validateSequenceReferences("db", view))
	require.Equal(t, []lock.LockMode{lock.LockMode_Shared, lock.LockMode_Exclusive, lock.LockMode_Shared}, modes)
}

func TestSequenceDependentRejectsStaleOwnership(t *testing.T) {
	proc := testutil.NewProcess(t)
	eng := newStubEngine()
	db := newStubDatabase("db")
	eng.dbs["db"] = db
	db.rels["t"] = &stubRelation{tableDef: &plan2.TableDef{TblId: 42, Version: 3}}
	c := &Compile{proc: proc, e: eng}
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
	stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
	ref := sequenceDependent{id: 42, database: "db", name: "t", version: 2, ownership: &viewCatalogOwnership{owner: 7}}
	checkRetry := func() {
		t.Helper()
		err := c.rewriteSequenceDependent(0, ref, nil, "renamed")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	}
	checkRetry()
	delete(db.rels, "t")
	checkRetry()
	eng.dbErr = moerr.GetOkExpectedEOB()
	checkRetry()
}

func TestSequenceDependentOwnershipScope(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 12)
	proc := testutil.NewProcess(t)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOp(gomock.NewController(t))
	c := NewCompile("test", "db", "rename table s to s2", "", "", newStubEngine(), proc, nil, false, nil, time.Now())
	lookupErr := errors.New("ownership lookup failed")
	for _, kind := range []string{catalog.SystemTemporaryTable, catalog.SystemOrdinaryRel, catalog.SystemViewRel} {
		installDropDDLExecutor(t, proc,
			executor.NewMemExecutor(func(sql string) (executor.Result, error) {
				require.Equal(t, kind == catalog.SystemTemporaryTable, defines.HasTemporaryTableAccess(proc.Ctx))
				require.Contains(t, sql, "account_id=12 and rel_id=42 and relkind='"+kind+"'")
				return executor.Result{}, lookupErr
			}),
		)
		_, err := c.sequenceDependentOwnership(12, &plan2.TableDef{TblId: 42, TableType: kind})
		require.ErrorIs(t, err, lookupErr)
		require.Same(t, ctx, proc.Ctx)
	}
}

func TestDropSequenceCleansLogicalObjectPrivileges(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc := testutil.NewProcess(t)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOp(gomock.NewController(t))
	proc.Base.TxnOperator.(*mock_frontend.MockTxnOperator).EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 123})
	var sqls []string
	installDropDDLExecutor(t, proc,
		executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			sqls = append(sqls, sql)
			return executor.Result{}, nil
		}),
	)
	eng := newStubEngine()
	db := newStubDatabase("db")
	db.rels["s"] = &stubRelation{
		name: "s", tableID: 101, tableDef: &plan2.TableDef{LogicalId: 77},
	}
	eng.dbs["db"] = db
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
	stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_DropSequence{DropSequence: &plan2.DropSequence{
			Database: "db", Table: "s",
		}},
	}}}}
	c := NewCompile("test", "db", "drop sequence s", "", "", eng, proc, nil, false, nil, time.Now())
	c.pn = s.Plan

	require.NoError(t, s.DropSequence(c))
	require.Len(t, sqls, 4)
	require.Contains(t, sqls[0], "mo_catalog.mo_columns")
	require.Contains(t, sqls[1], "mo_catalog.mo_tables")
	sqls = sqls[2:]
	require.Contains(t, sqls[0], "pitr_status = 0")
	require.Contains(t, sqls[0], "obj_id in (101,77)")
	require.Equal(t, "delete from mo_catalog.mo_role_privs where obj_id = 77;", sqls[1])
	require.Equal(t, []uint64{77}, proc.GetSessionInfo().SeqDeleteKeys)
	_, exists := db.rels["s"]
	require.False(t, exists)
}

func TestCreateOrReplaceViewPreservesIdentity(t *testing.T) {
	createErr := errors.New("stop after create context is captured")
	deleteErr := errors.New("delete failed")
	lockErr := errors.New("lock failed")
	for _, tc := range []struct {
		name                           string
		absent, baseTable, ifNotExists bool
		logicalID                      uint64
		deleteErr, lockErr             error
		wantErr                        error
		wantIdentity                   uint64
		wantCreate, wantRetained       bool
	}{
		{name: "view", logicalID: 77, wantErr: createErr, wantIdentity: 77, wantCreate: true},
		{name: "legacy view", wantErr: createErr, wantIdentity: 101, wantCreate: true},
		{name: "absent view gets new identity", absent: true, wantErr: createErr, wantCreate: true},
		{name: "if not exists retains view", ifNotExists: true, logicalID: 77, wantRetained: true},
		{name: "base table cannot be replaced", baseTable: true, wantRetained: true},
		{name: "delete failure stops create", deleteErr: deleteErr, wantErr: deleteErr, wantRetained: true},
		{name: "lock failure stops delete", lockErr: lockErr, wantErr: lockErr, wantRetained: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng := newStubEngine()
			db := newStubDatabase("db")
			db.createErr, db.deleteErr = createErr, tc.deleteErr
			old := &stubRelation{name: "v", tableID: 101, tableDef: &plan2.TableDef{TblId: 101, LogicalId: tc.logicalID}}
			if !tc.baseTable {
				old.tableDef.ViewSql = &plan2.ViewDef{}
			}
			if !tc.absent {
				db.rels["v"] = old
			}
			eng.dbs["db"] = db
			stubs := gostub.New()
			defer stubs.Reset()
			stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
			stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return tc.lockErr })
			proc := testutil.NewProcess(t)
			proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)
			c := NewCompile("test", "db", "create or replace view v as select 1", "", "", eng, proc, nil, false, nil, time.Now())
			s := &Scope{Proc: proc, Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				Definition: &plan2.DataDefinition_CreateView{CreateView: &plan2.CreateView{
					Replace: true, IfNotExists: tc.ifNotExists, Database: "db", TableDef: &plan2.TableDef{Name: "v"},
				}},
			}}}}
			err := s.CreateView(c)
			if tc.baseTable {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTableAlreadyExists), "%v", err)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
			}
			if tc.wantCreate {
				require.NotNil(t, db.createCtx)
				identity, _ := db.createCtx.Value(defines.LogicalIdKey{}).(uint64)
				require.Equal(t, tc.wantIdentity, identity)
			} else {
				require.Nil(t, db.createCtx)
			}
			_, retained := db.rels["v"]
			require.Equal(t, tc.wantRetained, retained)
		})
	}
}

func TestAlterViewPreservesLogicalID(t *testing.T) {
	eng := newStubEngine()
	db := newStubDatabase("db")
	createErr := errors.New("stop after create context is captured")
	db.createErr = createErr
	db.rels["v"] = &stubRelation{
		name: "v", tableID: 101, tableDef: &plan2.TableDef{LogicalId: 77},
	}
	eng.dbs["db"] = db
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
	stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_AlterView{AlterView: &plan2.AlterView{
			Database: "db", TableDef: &plan2.TableDef{Name: "v"},
		}},
	}}}}

	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)
	c := NewCompile("test", "db", "alter view v as select 1", "", "", eng, proc, nil, false, nil, time.Now())
	err := s.AlterView(c)
	require.ErrorIs(t, err, createErr)
	require.NotNil(t, db.createCtx)
	require.Equal(t, uint64(77), db.createCtx.Value(defines.LogicalIdKey{}))
}

func TestAlterViewUsesPlanDatabase(t *testing.T) {
	// The planner resolves a schema-qualified ALTER VIEW target into the plan
	// database. The executor must drop/recreate the view in that database
	// rather than in the session's current database.
	eng := newStubEngine()
	target := newStubDatabase("target_db")
	createErr := errors.New("stop after create is captured")
	target.createErr = createErr
	target.rels["v"] = &stubRelation{
		name: "v", tableID: 101, tableDef: &plan2.TableDef{LogicalId: 77},
	}
	current := newStubDatabase("current_db")
	// A same-named view in the current database must stay untouched.
	current.rels["v"] = &stubRelation{name: "v", tableID: 202}
	eng.dbs["target_db"] = target
	eng.dbs["current_db"] = current

	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
	stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_AlterView{AlterView: &plan2.AlterView{
			Database: "target_db", TableDef: &plan2.TableDef{Name: "v"},
		}},
	}}}}

	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)
	c := NewCompile("test", "current_db", "alter view target_db.v as select 1", "", "", eng, proc, nil, false, nil, time.Now())
	err := s.AlterView(c)
	require.ErrorIs(t, err, createErr)
	// The old view is dropped in the target database...
	_, exists := target.rels["v"]
	require.False(t, exists)
	// ...and the replacement create is issued against the target database.
	require.NotNil(t, target.createCtx)
	// The same-named view in the current database is untouched.
	require.Nil(t, current.createCtx)
	require.Contains(t, current.rels, "v")
	require.Equal(t, uint64(202), current.rels["v"].tableID)
}

func TestAlterViewEmptyDatabaseFallsBackToSession(t *testing.T) {
	// A plan without a resolved database (empty AlterView.Database) must
	// fall back to the session's current database for drop/recreate.
	eng := newStubEngine()
	current := newStubDatabase("current_db")
	createErr := errors.New("stop after create is captured")
	current.createErr = createErr
	current.rels["v"] = &stubRelation{
		name: "v", tableID: 303, tableDef: &plan2.TableDef{LogicalId: 88},
	}
	eng.dbs["current_db"] = current

	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
	stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_AlterView{AlterView: &plan2.AlterView{
			Database: "", TableDef: &plan2.TableDef{Name: "v"},
		}},
	}}}}

	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)
	c := NewCompile("test", "current_db", "alter view v as select 1", "", "", eng, proc, nil, false, nil, time.Now())
	err := s.AlterView(c)
	require.ErrorIs(t, err, createErr)
	// The fallback selected the session database for drop and recreate.
	_, exists := current.rels["v"]
	require.False(t, exists)
	require.NotNil(t, current.createCtx)
}

func TestCheckConstraintNamesAvailable(t *testing.T) {
	ctx := context.Background()
	db := newStubDatabase("db")
	db.rels["sibling_a"] = &stubRelation{
		name: "sibling_a",
		tableDef: &plan2.TableDef{
			Checks: []*plan2.CheckDef{{Name: "sibling_a_chk_1"}, {Name: "ck_positive"}},
		},
	}
	db.rels["sibling_b"] = &stubRelation{
		name:     "sibling_b",
		tableDef: &plan2.TableDef{Checks: []*plan2.CheckDef{{Name: "sibling_b_chk_1"}}},
	}
	for _, flag := range []uint64{features.Partition, features.IndexTable} {
		db.rels[fmt.Sprintf("physical_%d", flag)] = &stubRelation{
			tableDef: &plan2.TableDef{FeatureFlag: flag, Checks: []*plan2.CheckDef{{Name: "borrowed_ck"}}},
		}
	}
	// Physical children do not independently own their borrowed CHECK names.
	require.NoError(t, checkConstraintNamesAvailable(ctx, db, "parent", []*plan2.CheckDef{{Name: "borrowed_ck"}}))

	// No checks on the new table: nothing to validate.
	require.NoError(t, checkConstraintNamesAvailable(ctx, db, "new_t", nil))
	// Fresh names pass even when siblings own other constraints.
	require.NoError(t, checkConstraintNamesAvailable(ctx, db, "new_t",
		[]*plan2.CheckDef{{Name: "new_t_chk_1"}, {Name: "ck_limit"}}))
	// Names compare case-insensitively, like MySQL.
	require.NoError(t, checkConstraintNamesAvailable(ctx, db, "new_t",
		[]*plan2.CheckDef{{Name: "NEWT"}}))
	// Reusing a name from another table in the same database is rejected.
	err := checkConstraintNamesAvailable(ctx, db, "new_t",
		[]*plan2.CheckDef{{Name: "ck_positive"}})
	require.Error(t, err)
	require.ErrorContains(t, err, "Duplicate check constraint name 'ck_positive'")
	// Case-insensitive duplicate detection.
	err = checkConstraintNamesAvailable(ctx, db, "new_t",
		[]*plan2.CheckDef{{Name: "CK_POSITIVE"}})
	require.Error(t, err)
}

func TestCheckConstraintNamesAvailableLegacySQL(t *testing.T) {
	ctx := context.Background()
	for _, checks := range [][]*plan2.CheckDef{nil, {nil}} {
		db := newStubDatabase("db")
		db.rels["legacy"] = &stubRelation{tableDef: &plan2.TableDef{
			Checks:    checks,
			Createsql: "create table legacy(x int check(x>0), constraint legacy_ck check(x<10))",
		}}
		for _, name := range []string{"__mo_chk_1", "LEGACY_CK"} {
			err := checkConstraintNamesAvailable(ctx, db, "new_table", []*plan2.CheckDef{{Name: name}})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateCheckConstraintName), "%v", err)
		}
		require.NoError(t, checkConstraintNamesAvailable(ctx, db, "new_table", []*plan2.CheckDef{{Name: "fresh"}}))
		require.NoError(t, checkConstraintNamesAvailable(ctx, db, "legacy", []*plan2.CheckDef{{Name: "legacy_ck"}}))
	}
	// Structured definitions remain authoritative over retained CREATE SQL.
	db := newStubDatabase("db")
	db.rels["structured"] = &stubRelation{tableDef: &plan2.TableDef{
		Checks:    []*plan2.CheckDef{{Name: "current_ck"}},
		Createsql: "create table structured(x int, constraint old_ck check(x>0))",
	}}
	for _, kind := range []string{catalog.SystemExternalRel, catalog.SystemViewRel, catalog.SystemSourceRel} {
		db.rels[kind] = &stubRelation{tableDef: &plan2.TableDef{TableType: kind, Createsql: "stage://bucket/check.csv"}}
	}
	require.NoError(t, checkConstraintNamesAvailable(ctx, db, "new_table", []*plan2.CheckDef{{Name: "old_ck"}}))
}

func TestValidateRenamedCheckConstraintNames(t *testing.T) {
	db := newStubDatabase("db")
	eng := newStubEngine()
	eng.dbs["db"] = db
	c := &Compile{e: eng, proc: testutil.NewProcess(t), disableLock: true}
	db.rels["t"] = &stubRelation{
		name:     "t",
		tableDef: &plan2.TableDef{Checks: []*plan2.CheckDef{{Name: "own_explicit_ck"}}},
	}
	db.rels["sibling"] = &stubRelation{
		name:     "sibling",
		tableDef: &plan2.TableDef{Checks: []*plan2.CheckDef{{Name: "u_chk_1"}}},
	}

	// Empty checks never block a rename.
	require.NoError(t, c.validateRenamedCheckConstraintNames("db", "t", "u", nil))

	// A plain generated name simply follows the table.
	require.NoError(t, c.validateRenamedCheckConstraintNames("db", "t", "u2",
		[]*plan2.CheckDef{{Name: "t_chk_1"}}))

	// Same-table duplicate: the rewritten generated name lands on an
	// explicit name owned by the table itself.
	err := c.validateRenamedCheckConstraintNames("db", "t", "u",
		[]*plan2.CheckDef{{Name: "t_chk_1"}, {Name: "u_chk_1"}})
	require.Error(t, err)
	require.ErrorContains(t, err, "Duplicate check constraint name 'u_chk_1'")

	// Cross-table duplicate: a sibling already owns the resulting name.
	err = c.validateRenamedCheckConstraintNames("db", "t", "u",
		[]*plan2.CheckDef{{Name: "t_chk_1"}})
	require.Error(t, err)
	require.ErrorContains(t, err, "Duplicate check constraint name 'u_chk_1'")

	// The renamed table's own pre-rename names never count as siblings.
	require.NoError(t, c.validateRenamedCheckConstraintNames("db", "t", "v",
		[]*plan2.CheckDef{{Name: "own_explicit_ck"}}))
	// A legacy name shared with a sibling is inherited, not a new claim.
	require.NoError(t, c.validateRenamedCheckConstraintNames("db", "t", "v",
		[]*plan2.CheckDef{{Name: "u_chk_1"}}))
}

func TestComposeCheckNamesAcrossAlterActions(t *testing.T) {
	checks := []*plan2.CheckDef{{Name: "t_chk_1"}, {Name: "explicit_ck"}}

	// No rename-table action: the set is untouched.
	qry := &plan2.AlterTable{}
	require.Same(t, checks[0], composeCheckNamesAcrossAlterActions(t.Context(), qry, checks)[0])

	// A rename-table action in the same ALTER composes the move into the set.
	qry = &plan2.AlterTable{Actions: []*plan2.AlterTable_Action{
		{Action: &plan2.AlterTable_Action_AlterName{AlterName: &plan2.AlterTableName{OldName: "t", NewName: "u"}}},
		{Action: &plan2.AlterTable_Action_AlterRenameColumn{AlterRenameColumn: &plan2.AlterRenameColumn{OldName: "a", NewName: "b"}}},
	}}
	composed := composeCheckNamesAcrossAlterActions(t.Context(), qry, checks)
	require.Equal(t, "u_chk_1", composed[0].Name)
	require.Equal(t, "explicit_ck", composed[1].Name)

	// Chained rename-table actions compose in order.
	qry.Actions = append(qry.Actions,
		&plan2.AlterTable_Action{Action: &plan2.AlterTable_Action_AlterName{AlterName: &plan2.AlterTableName{OldName: "u", NewName: "v"}}})
	composed = composeCheckNamesAcrossAlterActions(t.Context(), qry, checks)
	require.Equal(t, "v_chk_1", composed[0].Name)

	// Empty input stays empty.
	require.Empty(t, composeCheckNamesAcrossAlterActions(t.Context(), qry, nil))
}

func TestLockDroppedRelation(t *testing.T) {
	retryErr := moerr.NewTxnNeedRetryNoCtx()
	catalogErr := errors.New("catalog lock failed")
	storageErr := errors.New("storage lock failed")
	for _, testCase := range []struct {
		name                 string
		lockStorage          bool
		catalogErr           error
		storageErr           error
		expectedErr          error
		expectedStorageLocks int
	}{
		{name: "table locks catalog and storage", lockStorage: true, expectedStorageLocks: 1},
		{name: "view or source locks catalog only"},
		{name: "catalog failure stops before storage", lockStorage: true, catalogErr: catalogErr, expectedErr: catalogErr},
		{
			name: "catalog retry is returned after storage lock", lockStorage: true, catalogErr: retryErr,
			expectedErr: retryErr, expectedStorageLocks: 1,
		},
		{
			name: "storage failure is returned", lockStorage: true, storageErr: storageErr,
			expectedErr: storageErr, expectedStorageLocks: 1,
		},
		{
			name: "storage retry is returned", lockStorage: true, storageErr: retryErr,
			expectedErr: retryErr, expectedStorageLocks: 1,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			c := &Compile{proc: proc}
			catalogLocks := 0
			storageLocks := 0
			catalogStub := gostub.Stub(&lockMoTable,
				func(got *Compile, dbName, relationName string, mode lock.LockMode) error {
					require.Same(t, c, got)
					require.Equal(t, "db", dbName)
					require.Equal(t, "rel", relationName)
					require.Equal(t, lock.LockMode_Exclusive, mode)
					catalogLocks++
					return testCase.catalogErr
				})
			defer catalogStub.Reset()
			storageStub := gostub.Stub(&lockTable,
				func(context.Context, engine.Engine, *process.Process, engine.Relation, string, bool) error {
					storageLocks++
					return testCase.storageErr
				})
			defer storageStub.Reset()

			err := lockDroppedRelation(c, "db", "rel", nil, testCase.lockStorage)
			if testCase.expectedErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, testCase.expectedErr)
			}
			require.Equal(t, 1, catalogLocks)
			require.Equal(t, testCase.expectedStorageLocks, storageLocks)
		})
	}
}

func TestLockAlterForeignKeyParentTable(t *testing.T) {
	storageErr := errors.New("storage lock failed")
	for _, testCase := range []struct {
		name          string
		databaseErr   error
		parentPresent bool
		wantErr       error
		wantLocks     int
	}{
		{name: "database lookup fails", databaseErr: assert.AnError, wantErr: assert.AnError},
		{name: "parent relation is missing", wantErr: moerr.NewNoSuchTableNoCtx("parent_db", "parent")},
		{name: "parent storage lock is returned", parentPresent: true, wantErr: storageErr, wantLocks: 1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			eng := newStubEngine()
			eng.dbErr = testCase.databaseErr
			if testCase.databaseErr == nil {
				db := newStubDatabase("parent_db")
				if testCase.parentPresent {
					db.rels["parent"] = newStubRelation("parent")
				}
				eng.dbs["parent_db"] = db
			}
			proc := testutil.NewProcess(t)
			c := &Compile{proc: proc, e: eng}
			locks := 0
			storageStub := gostub.Stub(&lockTableForSnapshotRefresh,
				func(
					ctx context.Context,
					gotEngine engine.Engine,
					gotProc *process.Process,
					rel engine.Relation,
					dbName string,
					changeDef bool,
				) error {
					require.Equal(t, proc.Ctx, ctx)
					require.Same(t, eng, gotEngine)
					require.Same(t, proc, gotProc)
					require.Same(t, eng.dbs["parent_db"].rels["parent"], rel)
					require.Equal(t, "parent_db", dbName)
					require.True(t, changeDef)
					locks++
					return storageErr
				})
			defer storageStub.Reset()

			err := lockAlterForeignKeyParentTable(c, "parent_db", "parent")
			if testCase.wantErr != nil {
				if testCase.parentPresent || testCase.databaseErr != nil {
					require.ErrorIs(t, err, testCase.wantErr)
				} else {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
				}
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, testCase.wantLocks, locks)
		})
	}
}

func TestAlterTableAddsForeignKey(t *testing.T) {
	require.False(t, alterTableAddsForeignKey(nil))
	require.False(t, alterTableAddsForeignKey([]*plan2.AlterTable_Action{
		nil,
		{Action: &plan2.AlterTable_Action_Drop{Drop: &plan2.AlterTableDrop{}}},
	}))
	require.True(t, alterTableAddsForeignKey([]*plan2.AlterTable_Action{
		{Action: &plan2.AlterTable_Action_AddFk{AddFk: &plan2.AlterTableAddFk{}}},
	}))
}

func TestDoLockTableForSnapshotRefresh(t *testing.T) {
	t.Run("primary key lookup fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		rel := mock_frontend.NewMockRelation(ctrl)
		rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(10))
		rel.EXPECT().GetPrimaryKeys(gomock.Any()).Return(nil, assert.AnError)

		err := doLockTableForSnapshotRefresh(t.Context(), nil, testutil.NewProcess(t), rel, true)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("invalid primary key count panics", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		rel := mock_frontend.NewMockRelation(ctrl)
		rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(10))
		rel.EXPECT().GetPrimaryKeys(gomock.Any()).Return(nil, nil)

		require.Panics(t, func() {
			_ = doLockTableForSnapshotRefresh(t.Context(), nil, testutil.NewProcess(t), rel, true)
		})
	})

	t.Run("optimistic transaction needs no physical lock", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		_, txnOp := newTestTxnClientAndOp(ctrl)
		proc := testutil.NewProcess(t)
		proc.Base.TxnOperator = txnOp
		rel := mock_frontend.NewMockRelation(ctrl)
		rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(10))
		rel.EXPECT().GetPrimaryKeys(gomock.Any()).Return([]*engine.Attribute{{
			Type: types.T_int32.ToType(),
		}}, nil)

		require.NoError(t, doLockTableForSnapshotRefresh(t.Context(), nil, proc, rel, true))
	})
}

func TestAlterTableAddForeignKeyLocksDistinctParentData(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	txnClient, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
	proc.Base.TxnClient = txnClient
	proc.Base.TxnOperator = txnOp

	child := mock_frontend.NewMockRelation(ctrl)
	parentOne := mock_frontend.NewMockRelation(ctrl)
	parentTwo := mock_frontend.NewMockRelation(ctrl)
	parentOne.EXPECT().GetTableID(gomock.Any()).Return(uint64(20))
	parentTwo.EXPECT().GetTableID(gomock.Any()).Return(uint64(30))
	child.EXPECT().GetTableID(gomock.Any()).Return(uint64(10)).AnyTimes()
	child.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

	childDB := mock_frontend.NewMockDatabase(ctrl)
	childDB.EXPECT().GetDatabaseId(gomock.Any()).Return("1").AnyTimes()
	childDB.EXPECT().Relation(gomock.Any(), "child", gomock.Any()).Return(child, nil).AnyTimes()
	childDB.EXPECT().Relation(gomock.Any(), "parent_one", gomock.Any()).Return(parentOne, nil).Times(2)
	childDB.EXPECT().Relation(gomock.Any(), "missing_parent", gomock.Any()).Return(nil, moerr.NewNoSuchTableNoCtx("child_db", "missing_parent"))
	parentDB := mock_frontend.NewMockDatabase(ctrl)
	parentDB.EXPECT().Relation(gomock.Any(), "parent_two", gomock.Any()).Return(parentTwo, nil).Times(2)

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "child_db", gomock.Any()).Return(childDB, nil).AnyTimes()
	eng.EXPECT().Database(gomock.Any(), "parent_db", gomock.Any()).Return(parentDB, nil).Times(2)

	getConstraintDef := gostub.Stub(&GetConstraintDef,
		func(context.Context, engine.Relation) (*engine.ConstraintDef, error) {
			return &engine.ConstraintDef{}, nil
		})
	defer getConstraintDef.Reset()
	lockDatabaseStub := gostub.Stub(&lockMoDatabase,
		func(*Compile, string, lock.LockMode) error { return nil })
	defer lockDatabaseStub.Reset()

	var catalogLocks []string
	lockCatalogStub := gostub.Stub(&lockMoTable,
		func(_ *Compile, dbName, tableName string, mode lock.LockMode) error {
			require.Equal(t, lock.LockMode_Exclusive, mode)
			catalogLocks = append(catalogLocks, dbName+"."+tableName)
			return nil
		})
	defer lockCatalogStub.Reset()

	var storageLocks []engine.Relation
	lockStorageStub := gostub.Stub(&lockTableForSnapshotRefresh,
		func(
			_ context.Context,
			_ engine.Engine,
			_ *process.Process,
			rel engine.Relation,
			_ string,
			changeDef bool,
		) error {
			require.True(t, changeDef)
			storageLocks = append(storageLocks, rel)
			if rel == parentTwo {
				return moerr.NewTxnNeedRetryNoCtx()
			}
			return nil
		})
	defer lockStorageStub.Reset()

	addFK := func(name, dbName, tableName string, parentID uint64) *plan2.AlterTable_Action {
		return &plan2.AlterTable_Action{Action: &plan2.AlterTable_Action_AddFk{
			AddFk: &plan2.AlterTableAddFk{
				DbName: dbName, TableName: tableName,
				Fkey: &plan2.ForeignKeyDef{Name: name, ForeignTbl: parentID},
			},
		}}
	}
	alter := &plan2.AlterTable{
		Database: "child_db",
		TableDef: &plan2.TableDef{TblId: 10, Name: "child"},
		Actions: []*plan2.AlterTable_Action{
			addFK("fk_self", "child_db", "child", 0),
			addFK("fk_forward", "child_db", "missing_parent", 0),
			addFK("fk_one", "child_db", "parent_one", 20),
			addFK("fk_one_again", "child_db", "parent_one", 20),
			addFK("fk_two", "parent_db", "parent_two", 30),
		},
	}
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_AlterTable{AlterTable: alter},
	}}}}
	c := NewCompile("test", "child_db", "alter table child add foreign key", "", "", eng, proc, nil, false, nil, time.Now())

	err := s.AlterTableInplace(c)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	require.Equal(t, []string{
		"child_db.child",
		"child_db.missing_parent",
		"child_db.parent_one",
		"parent_db.parent_two",
	}, catalogLocks)
	require.Equal(t, []engine.Relation{child, parentOne, parentTwo}, storageLocks)
}

func TestAlterTableReindexMergeIndex(t *testing.T) {
	require.False(t, alterTableReindexMergeIndex(nil, "ix"))
	require.False(t, alterTableReindexMergeIndex([]*plan2.AlterTable_Action{
		nil,
		{Action: &plan2.AlterTable_Action_AlterReindex{AlterReindex: &plan2.AlterTableAlterReIndex{IndexName: "ix", Merge: false}}},
		{Action: &plan2.AlterTable_Action_AlterReindex{AlterReindex: &plan2.AlterTableAlterReIndex{IndexName: "other", Merge: true}}},
	}, "ix"))
	require.True(t, alterTableReindexMergeIndex([]*plan2.AlterTable_Action{
		{Action: &plan2.AlterTable_Action_AlterReindex{AlterReindex: &plan2.AlterTableAlterReIndex{IndexName: "IX", Merge: true}}},
	}, "ix"))
}

func TestAlterTableReindexMergeLocksIgnoredTableWithSnapshotRefresh(t *testing.T) {
	for _, tc := range []struct {
		name             string
		merge            bool
		optimistic       bool
		wantErr          uint16
		wantPlainLocks   []string
		wantRefreshLocks []string
	}{
		{
			name:             "merge refreshes ignored table snapshot",
			merge:            true,
			wantErr:          moerr.ErrTxnNeedRetryWithDefChanged,
			wantPlainLocks:   []string{"__ft2_store", "__ft2_meta", "__other_ign"},
			wantRefreshLocks: []string{"__ft2_ign"},
		},
		{
			name:             "rebuild keeps ordinary table lock",
			merge:            false,
			wantErr:          moerr.ErrTxnNeedRetryWithDefChanged,
			wantPlainLocks:   []string{"__ft2_store", "__ft2_meta", "__ft2_ign", "__other_ign"},
			wantRefreshLocks: nil,
		},
		{
			name:       "optimistic internal merge is rejected before locking",
			merge:      true,
			optimistic: true,
			wantErr:    moerr.ErrNotSupported,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			txnClient, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
			proc.Base.TxnClient = txnClient
			proc.Base.TxnOperator = txnOp
			if tc.optimistic {
				op := mock_frontend.NewMockTxnOperator(ctrl)
				op.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Optimistic}).AnyTimes()
				op.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
				proc.Base.TxnOperator = op
			}

			parent := mock_frontend.NewMockRelation(ctrl)
			parent.EXPECT().GetTableID(gomock.Any()).Return(uint64(10)).AnyTimes()
			parent.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

			db := mock_frontend.NewMockDatabase(ctrl)
			db.EXPECT().GetDatabaseId(gomock.Any()).Return("1").AnyTimes()
			db.EXPECT().Relation(gomock.Any(), "t", gomock.Any()).Return(parent, nil).AnyTimes()

			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(db, nil).AnyTimes()

			getConstraintDef := gostub.Stub(&GetConstraintDef,
				func(context.Context, engine.Relation) (*engine.ConstraintDef, error) {
					return &engine.ConstraintDef{}, nil
				})
			defer getConstraintDef.Reset()
			lockDatabaseStub := gostub.Stub(&lockMoDatabase,
				func(*Compile, string, lock.LockMode) error { return nil })
			defer lockDatabaseStub.Reset()
			lockCatalogStub := gostub.Stub(&lockMoTable,
				func(*Compile, string, string, lock.LockMode) error { return nil })
			defer lockCatalogStub.Reset()
			lockOriginStub := gostub.Stub(&lockTable,
				func(context.Context, engine.Engine, *process.Process, engine.Relation, string, bool) error {
					return nil
				})
			defer lockOriginStub.Reset()

			var plainLocks, refreshLocks []string
			lockIdxStub := gostub.Stub(&lockIndexTable,
				func(_ context.Context, _ engine.Database, _ engine.Engine, _ *process.Process, tableName string, defChanged bool) error {
					require.True(t, defChanged)
					plainLocks = append(plainLocks, tableName)
					if tableName == "__other_ign" {
						return moerr.NewTxnNeedRetryNoCtx()
					}
					return nil
				})
			defer lockIdxStub.Reset()
			lockIdxRefreshStub := gostub.Stub(&lockIndexTableForSnapshotRefresh,
				func(_ context.Context, _ engine.Database, _ engine.Engine, _ *process.Process, tableName string, defChanged bool) error {
					require.True(t, defChanged)
					refreshLocks = append(refreshLocks, tableName)
					return nil
				})
			defer lockIdxRefreshStub.Reset()

			alter := &plan2.AlterTable{
				Database: "db",
				TableDef: &plan2.TableDef{
					TblId: 10,
					Name:  "t",
					Indexes: []*plan2.IndexDef{
						{IndexName: "ix", TableExist: true, IndexAlgo: catalog.MoIndexFullText2Algo.ToString(), IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: "__ft2_store"},
						{IndexName: "ix", TableExist: true, IndexAlgo: catalog.MoIndexFullText2Algo.ToString(), IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata, IndexTableName: "__ft2_meta"},
						{IndexName: "ix", TableExist: true, IndexAlgo: catalog.MoIndexFullText2Algo.ToString(), IndexAlgoTableType: catalog.IndexIgnored_TblType, IndexTableName: "__ft2_ign"},
						{IndexName: "other", TableExist: true, IndexAlgo: catalog.MoIndexFullText2Algo.ToString(), IndexAlgoTableType: catalog.IndexIgnored_TblType, IndexTableName: "__other_ign"},
					},
				},
				Actions: []*plan2.AlterTable_Action{
					{Action: &plan2.AlterTable_Action_AlterReindex{AlterReindex: &plan2.AlterTableAlterReIndex{
						IndexName: "ix",
						Merge:     tc.merge,
					}}},
				},
			}
			s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				Definition: &plan2.DataDefinition_AlterTable{AlterTable: alter},
			}}}}
			c := NewCompile("test", "db", "alter table t alter reindex ix fulltext2 merge", "", "", eng, proc, nil, false, nil, time.Now())

			c.stmt = &tree.AlterTable{Options: []tree.AlterTableOption{
				&tree.AlterOptionAlterReIndex{Name: "ix", Merge: tc.merge, MaxBadRecordsSet: true},
			}}
			err := s.AlterTableInplace(c)
			require.True(t, moerr.IsMoErrCode(err, tc.wantErr), "%v", err)
			require.Equal(t, tc.wantPlainLocks, plainLocks)
			require.Equal(t, tc.wantRefreshLocks, refreshLocks)
		})
	}
}

func TestScope_Database(t *testing.T) {
	dropDbDef := &plan2.DropDatabase{
		IfExists: false,
		Database: "test",
	}

	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_DROP_DATABASE,
				Definition: &plan2.DataDefinition_DropDatabase{
					DropDatabase: dropDbDef,
				},
			},
		},
	}

	s := &Scope{
		Magic:     DropDatabase,
		Plan:      cplan,
		TxnOffset: 0,
	}

	sql := `create database test;`

	convey.Convey("create table FaultTolerance1", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)

		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOp(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(context.Background())

		eng := mock_frontend.NewMockEngine(ctrl)

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.DropDatabase(c))
	})
}

func Test_getSqlForCheckPitrDup(t *testing.T) {
	mk := func(level int32, origin bool) *plan2.CreatePitr {
		return &plan2.CreatePitr{
			Level:             level,
			CurrentAccountId:  1,
			AccountName:       "acc",
			CurrentAccount:    "curacc",
			DatabaseName:      "db",
			TableName:         "tb",
			OriginAccountName: origin,
		}
	}
	assert.Contains(t, getSqlForCheckPitrDup(mk(int32(tree.PITRLEVELCLUSTER), false)), "obj_id")
	assert.Contains(t, getSqlForCheckPitrDup(mk(int32(tree.PITRLEVELACCOUNT), true)), "account_name = 'acc'")
	assert.Contains(t, getSqlForCheckPitrDup(mk(int32(tree.PITRLEVELACCOUNT), false)), "account_name = 'curacc'")
	assert.Contains(t, getSqlForCheckPitrDup(mk(int32(tree.PITRLEVELDATABASE), false)), "database_name = 'db'")
	assert.Contains(t, getSqlForCheckPitrDup(mk(int32(tree.PITRLEVELTABLE), false)), "table_name = 'tb'")
}

func TestPitrInternalSQLEscapesStringLiterals(t *testing.T) {
	assert.Contains(
		t,
		getSqlForCheckPitrExists("pi'tr\\name", 7),
		"pitr_name = 'pi''tr\\\\name'",
	)

	p := &plan2.CreatePitr{
		Level:            int32(tree.PITRLEVELTABLE),
		CurrentAccountId: 1,
		DatabaseName:     "db'name",
		TableName:        "tb\\name",
	}
	sql := getSqlForCheckPitrDup(p)
	assert.Contains(t, sql, "database_name = 'db''name'")
	assert.Contains(t, sql, "table_name = 'tb\\\\name'")
}

func TestPreparePitrPublicationSerializesCopyAlter(t *testing.T) {
	var publicationLock sync.Mutex
	currentTableID := uint64(1)
	copyHasLock := make(chan struct{})
	releaseCopy := make(chan struct{})
	copyDone := make(chan struct{})

	go func() {
		publicationLock.Lock()
		close(copyHasLock)
		<-releaseCopy
		currentTableID = 2
		publicationLock.Unlock()
		close(copyDone)
	}()
	<-copyHasLock

	pitrTriedLock := make(chan struct{})
	pitrResult := make(chan uint64, 1)
	pitrErr := make(chan error, 1)
	go func() {
		objectID, err := preparePitrPublication(
			func() error {
				close(pitrTriedLock)
				publicationLock.Lock()
				return nil
			},
			func() error { return nil },
			func() (uint64, error) { return currentTableID, nil },
		)
		if err != nil {
			pitrErr <- err
			return
		}
		pitrResult <- objectID
	}()
	<-pitrTriedLock

	select {
	case objectID := <-pitrResult:
		publicationLock.Unlock()
		t.Fatalf("PITR resolved table ID %d before COPY ALTER released the publication barrier", objectID)
	default:
	}

	close(releaseCopy)
	<-copyDone
	select {
	case err := <-pitrErr:
		t.Fatal(err)
	case objectID := <-pitrResult:
		require.Equal(t, uint64(2), objectID)
		publicationLock.Unlock()
	}
}

func TestResolveCurrentPitrObjectIDRefreshesPlannedTableID(t *testing.T) {
	eng := newStubEngine()
	db := newStubDatabase("db")
	db.rels["tbl"] = newStubRelation("tbl")
	eng.dbs["db"] = db
	c := &Compile{e: eng, proc: testutil.NewProc(t)}

	objectID, err := c.resolveCurrentPitrObjectID(&plan2.CreatePitr{
		Level:        int32(tree.PITRLEVELTABLE),
		DatabaseName: "db",
		TableName:    "tbl",
		TableId:      99,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), objectID)
}

func TestCheckSysMoCatalogPitrResult(t *testing.T) {
	mp := mpool.MustNewZero()
	ctx := context.Background()

	t.Run("empty vecs", func(t *testing.T) {
		needInsert, needUpdate, length, unit, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{}, 10, "d")
		assert.Error(t, err)
		assert.False(t, needInsert)
		assert.False(t, needUpdate)
		assert.Zero(t, length)
		assert.Empty(t, unit)
	})

	t.Run("insert needed", func(t *testing.T) {
		v1 := vector.NewVec(types.T_uint64.ToType(), mp)
		v2 := vector.NewVec(types.T_varchar.ToType(), mp)
		// no data in vectors
		needInsert, needUpdate, length, unit, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{v1, v2}, 10, "d")
		assert.NoError(t, err)
		assert.True(t, needInsert)
		assert.False(t, needUpdate)
		assert.Equal(t, uint64(10), length)
		assert.Equal(t, "d", unit)
	})

	t.Run("update needed", func(t *testing.T) {
		v1 := vector.NewVec(types.T_uint64.ToType(), mp)
		_ = vector.AppendFixed(v1, uint64(5), false, mp)
		v2 := vector.NewVec(types.T_varchar.ToType(), mp)
		_ = vector.AppendBytes(v2, []byte("d"), false, mp)
		needInsert, needUpdate, length, unit, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{v1, v2}, 10, "d")
		assert.NoError(t, err)
		assert.False(t, needInsert)
		assert.True(t, needUpdate)
		assert.Equal(t, uint64(10), length)
		assert.Equal(t, "d", unit)
	})

	t.Run("update needed with catalog tinyint length", func(t *testing.T) {
		v1 := vector.NewVec(types.T_uint8.ToType(), mp)
		_ = vector.AppendFixed(v1, uint8(5), false, mp)
		v2 := vector.NewVec(types.T_varchar.ToType(), mp)
		_ = vector.AppendBytes(v2, []byte("d"), false, mp)
		needInsert, needUpdate, length, unit, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{v1, v2}, 10, "d")
		assert.NoError(t, err)
		assert.False(t, needInsert)
		assert.True(t, needUpdate)
		assert.Equal(t, uint64(10), length)
		assert.Equal(t, "d", unit)
	})

	t.Run("no update needed", func(t *testing.T) {
		v1 := vector.NewVec(types.T_uint64.ToType(), mp)
		_ = vector.AppendFixed(v1, uint64(20), false, mp)
		v2 := vector.NewVec(types.T_varchar.ToType(), mp)
		_ = vector.AppendBytes(v2, []byte("d"), false, mp)
		needInsert, needUpdate, length, unit, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{v1, v2}, 10, "d")
		assert.NoError(t, err)
		assert.False(t, needInsert)
		assert.False(t, needUpdate)
		assert.Equal(t, uint64(20), length)
		assert.Equal(t, "d", unit)
	})

	t.Run("mixed month and days use stable envelope", func(t *testing.T) {
		v1 := vector.NewVec(types.T_uint64.ToType(), mp)
		_ = vector.AppendFixed(v1, uint64(1), false, mp)
		v2 := vector.NewVec(types.T_varchar.ToType(), mp)
		_ = vector.AppendBytes(v2, []byte("mo"), false, mp)
		needInsert, needUpdate, length, unit, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{v1, v2}, 30, "d")
		assert.NoError(t, err)
		assert.False(t, needInsert)
		assert.True(t, needUpdate)
		assert.Equal(t, uint64(31), length)
		assert.Equal(t, "d", unit)
	})
}

func TestPitrDupError(t *testing.T) {
	compile := &Compile{proc: testutil.NewProc(t)}
	cases := []struct {
		level       int32
		accountName string
		dbName      string
		tableName   string
		expect      string
	}{
		{int32(tree.PITRLEVELCLUSTER), "", "", "", "cluster level pitr already exists"},
		{int32(tree.PITRLEVELACCOUNT), "acc", "", "", "account acc does not exist"},
		{int32(tree.PITRLEVELDATABASE), "", "db", "", "database `db` already has a pitr"},
		{int32(tree.PITRLEVELTABLE), "", "db", "tb", "table db.tb does not exist"},
	}
	for _, c := range cases {
		p := &plan2.CreatePitr{
			Level:        c.level,
			AccountName:  c.accountName,
			DatabaseName: c.dbName,
			TableName:    c.tableName,
		}
		err := pitrDupError(compile, p)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), c.expect)
	}
}

func TestIsExperimentalEnabled(t *testing.T) {
	s := newScope(TableClone)

	enabled, err := s.isExperimentalEnabled(nil, hnswruntime.HnswIndexFlag)
	assert.NoError(t, err)
	assert.True(t, enabled)
}

func Test_isValidFrequency(t *testing.T) {
	cases := []struct {
		in string
		ok bool
	}{
		{"1h", true},
		{"2m", true},
		{"60m", true},
		{"0h", false},
		{"00m", false},
		{"-1h", false},
		{"1d", false},
		{"h", false},
		{"", false},
	}
	for _, c := range cases {
		if got := cdc.IsValidFrequency(c.in); got != c.ok {
			t.Fatalf("cdc.IsValidFrequency(%q)=%v, want %v", c.in, got, c.ok)
		}
	}
}

func Test_transformIntoHours(t *testing.T) {
	cases := []struct {
		in    string
		hours int64
	}{
		{"1h", 1},
		{"2h", 2},
		{"60m", 1},
		{"61m", 2},
		{"120m", 2},
		{"", 0},
	}
	for _, c := range cases {
		if got := cdc.FrequencyHours(c.in); got != c.hours {
			t.Fatalf("cdc.FrequencyHours(%q)=%d, want %d", c.in, got, c.hours)
		}
	}
}

func Test_CDCStrToTime(t *testing.T) {
	// valid RFC3339
	if _, err := CDCStrToTime("2025-01-02T03:04:05Z", time.UTC); err != nil {
		t.Fatalf("CDCStrToTime valid RFC3339 failed: %v", err)
	}
	// valid time.DateTime in local tz
	if _, err := CDCStrToTime("2025-01-02 03:04:05", time.Local); err != nil {
		t.Fatalf("CDCStrToTime valid time.DateTime failed: %v", err)
	}
	// empty string -> zero, nil error
	if ts, err := CDCStrToTime("", time.UTC); err != nil || !ts.IsZero() {
		t.Fatalf("CDCStrToTime empty got ts=%v err=%v", ts, err)
	}
}

// TestDropDatabaseKeepsFixedSISnapshot preserves the fixed-SI snapshot on the
// legacy path. RC admission and its frontier are covered by lifecycle tests
// and public-SQL concurrency checks.
func TestDropDatabaseKeepsFixedSISnapshot(t *testing.T) {
	stubPublicationGuardForDropTests(t)
	dropDbDef := &plan2.DropDatabase{
		IfExists:   false,
		Database:   "test_db",
		CheckFKSql: "select incoming_fk",
	}
	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_DROP_DATABASE,
				Definition: &plan2.DataDefinition_DropDatabase{
					DropDatabase: dropDbDef,
				},
			},
		},
	}
	s := &Scope{
		Magic:     DropDatabase,
		Plan:      cplan,
		TxnOffset: 0,
	}

	origSnapshotTS := timestamp.Timestamp{PhysicalTime: 100}

	// Fixed-snapshot transactions must not advance the workspace snapshot.
	t.Run("skip_advance_for_non_rc", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		fkChecked := false
		installDropDDLExecutor(t, proc, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			if sql == dropDbDef.CheckFKSql {
				fkChecked = true
			}
			return executor.Result{}, nil
		}))
		ctx := defines.AttachAccountId(context.Background(), sysAccountId)
		proc.Ctx = ctx
		proc.ReplaceTopCtx(ctx)
		txnMeta := txn.TxnMeta{
			Mode:       txn.TxnMode_Optimistic,
			Isolation:  txn.TxnIsolation_SI,
			SnapshotTS: origSnapshotTS,
		}

		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOp.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		ws := &Ws{advanceSnapshot: func(context.Context, timestamp.Timestamp) error {
			t.Fatal("non-RC DropDatabase must not advance the workspace snapshot")
			return nil
		}}
		txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()
		txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
		txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()

		txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOp.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
		txnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		proc.Base.TxnOperator = txnOp

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
		// Return non-numeric string to skip CCPR check (strconv.ParseUint will fail)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid").AnyTimes()
		mockDb.EXPECT().Relations(gomock.Any()).DoAndReturn(
			func(_ context.Context) ([]string, error) {
				assert.True(t, fkChecked, "incoming FK check must precede table work")
				assert.Equal(t, origSnapshotTS, txnMeta.SnapshotTS,
					"Non-RC DropDatabase must not advance SnapshotTS before Relations")
				return nil, moerr.NewInternalErrorNoCtx("stop here")
			}).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), "test_db", gomock.Any()).Return(mockDb, nil).AnyTimes()

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		c := NewCompile("test", "test", "drop database test_db", "", "", eng, proc, nil, false, nil, time.Now())
		err := s.DropDatabase(c)
		assert.Error(t, err)
		assert.Equal(t, origSnapshotTS, txnMeta.SnapshotTS,
			"SnapshotTS must remain unchanged for non-RC txn")
	})
}

func TestRemoveFkeysRelationshipsSkipsDeletedRelationsDuringDropDatabase(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnMeta := txn.TxnMeta{}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	deletedRelErr := moerr.NewNoSuchTable(ctx, "acc_test02", "aff01")
	parentRel := mock_frontend.NewMockRelation(ctrl)
	parentRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(11)).AnyTimes()

	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().Relations(gomock.Any()).Return([]string{"aff01", "pri01"}, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "aff01", gomock.Any()).Return(nil, deletedRelErr).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "pri01", gomock.Any()).Return(parentRel, nil).Times(1)

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "acc_test02", gomock.Any()).Return(mockDb, nil).Times(1)

	getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, rel engine.Relation) (*engine.ConstraintDef, error) {
		if rel == parentRel {
			return &engine.ConstraintDef{Cts: []engine.Constraint{}}, nil
		}
		t.Fatalf("unexpected relation passed to GetConstraintDef")
		return nil, nil
	})
	defer getConstraintDef.Reset()

	c := NewCompile("test", "test", "drop database acc_test02", "", "", eng, proc, nil, false, nil, time.Now())
	s := &Scope{}
	require.NoError(t, s.removeFkeysRelationships(c, "acc_test02"))
}

func TestDropDatabaseSkipsDeletedRelationsWhenCollectingTables(t *testing.T) {
	stubPublicationGuardForDropTests(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	installDDLLineageLifecycleTestExecutor(t, proc)

	txnMeta := txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_SI}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
	txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	txnOp.EXPECT().SetSnapshotTS(gomock.Any()).AnyTimes()
	txnOp.EXPECT().TxnRef().Return(&txnMeta).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	deletedRelErr := moerr.NewNoSuchTable(ctx, "acc_test02", "aff01")
	deleteStopErr := moerr.NewInternalError(ctx, "stop after database delete")

	parentRel := mock_frontend.NewMockRelation(ctrl)
	parentRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(11)).AnyTimes()

	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
	gomock.InOrder(
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid"),
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12"),
	)
	mockDb.EXPECT().Relations(gomock.Any()).Return([]string{"aff01", "pri01"}, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "aff01", gomock.Any()).Return(nil, deletedRelErr).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "pri01", gomock.Any()).Return(parentRel, nil).Times(1)
	mockDb.EXPECT().Relations(gomock.Any()).Return([]string{"aff01"}, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "aff01", gomock.Any()).Return(nil, deletedRelErr).Times(1)

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "acc_test02", gomock.Any()).Return(mockDb, nil).Times(3)
	eng.EXPECT().Delete(gomock.Any(), "acc_test02", gomock.Any()).Return(deleteStopErr).Times(1)

	getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, rel engine.Relation) (*engine.ConstraintDef, error) {
		if rel == parentRel {
			return &engine.ConstraintDef{Cts: []engine.Constraint{}}, nil
		}
		t.Fatalf("unexpected relation passed to GetConstraintDef")
		return nil, nil
	})
	defer getConstraintDef.Reset()

	lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
		return nil
	})
	defer lockMoDb.Reset()

	dropDbDef := &plan2.DropDatabase{
		IfExists: false,
		Database: "acc_test02",
	}
	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_DROP_DATABASE,
				Definition: &plan2.DataDefinition_DropDatabase{
					DropDatabase: dropDbDef,
				},
			},
		},
	}
	s := &Scope{
		Magic: DropDatabase,
		Plan:  cplan,
	}

	var cleanupSQLs []string
	installDropDDLExecutor(t, proc,
		executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			cleanupSQLs = append(cleanupSQLs, sql)
			return executor.Result{}, nil
		}),
	)

	c := NewCompile("test", "test", "drop database acc_test02", "", "", eng, proc, nil, false, nil, time.Now())
	c.pn = cplan
	require.ErrorIs(t, s.DropDatabase(c), deleteStopErr)
	require.Contains(t, cleanupSQLs,
		"delete from mo_catalog.mo_role_privs where obj_id = 12 or obj_id in "+
			"(select rel_logical_id from mo_catalog.mo_tables where account_id = 0 and reldatabase_id = 12);",
	)
}

func TestDropDatabaseSkipsForeignKeyCleanupWhenIgnored(t *testing.T) {
	stubPublicationGuardForDropTests(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	installDropDDLExecutor(t, proc, executor.NewMemExecutor(func(string) (executor.Result, error) {
		return executor.Result{}, nil
	}))
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	ctx = context.WithValue(ctx, defines.IgnoreForeignKey{}, true)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	installDDLLineageLifecycleTestExecutor(t, proc)

	txnMeta := txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_SI}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
	txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	txnOp.EXPECT().SetSnapshotTS(gomock.Any()).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	stopErr := moerr.NewInternalError(ctx, "stop after FK cleanup check")
	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
	mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid").AnyTimes()
	mockDb.EXPECT().Relations(gomock.Any()).Return(nil, stopErr).Times(1)

	eng := mock_frontend.NewMockEngine(ctrl)
	// The first lookup opens the database; the second collects its tables.
	// A third lookup would mean removeFkeysRelationships was not skipped.
	eng.EXPECT().Database(gomock.Any(), "db1", gomock.Any()).Return(mockDb, nil).Times(2)

	lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
		return nil
	})
	defer lockMoDb.Reset()

	dropDbDef := &plan2.DropDatabase{Database: "db1"}
	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_DROP_DATABASE,
				Definition: &plan2.DataDefinition_DropDatabase{
					DropDatabase: dropDbDef,
				},
			},
		},
	}
	s := &Scope{Magic: DropDatabase, Plan: cplan}
	c := NewCompile("test", "test", "drop database db1", "", "", eng, proc, nil, false, nil, time.Now())

	require.ErrorIs(t, s.DropDatabase(c), stopErr)
}

func TestDropDatabaseReturnsInternalRelationErrorWhenCollectingTables(t *testing.T) {
	stubPublicationGuardForDropTests(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	installDropDDLExecutor(t, proc, executor.NewMemExecutor(func(string) (executor.Result, error) {
		return executor.Result{}, nil
	}))
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	installDDLLineageLifecycleTestExecutor(t, proc)

	txnMeta := txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_SI}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
	txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	txnOp.EXPECT().SetSnapshotTS(gomock.Any()).AnyTimes()
	txnOp.EXPECT().TxnRef().Return(&txnMeta).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	relationErr := moerr.NewInternalErrorf(ctx, "can not find table by id %d", 99)

	parentRel := mock_frontend.NewMockRelation(ctrl)
	parentRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(11)).AnyTimes()

	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
	gomock.InOrder(
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid"),
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12"),
	)
	mockDb.EXPECT().Relations(gomock.Any()).Return([]string{"pri01"}, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "pri01", gomock.Any()).Return(parentRel, nil).Times(1)
	mockDb.EXPECT().Relations(gomock.Any()).Return([]string{"aff01"}, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "aff01", gomock.Any()).Return(nil, relationErr).Times(1)

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "acc_test02", gomock.Any()).Return(mockDb, nil).Times(3)

	getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, rel engine.Relation) (*engine.ConstraintDef, error) {
		if rel == parentRel {
			return &engine.ConstraintDef{Cts: []engine.Constraint{}}, nil
		}
		t.Fatalf("unexpected relation passed to GetConstraintDef")
		return nil, nil
	})
	defer getConstraintDef.Reset()

	lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
		return nil
	})
	defer lockMoDb.Reset()

	dropDbDef := &plan2.DropDatabase{
		IfExists: false,
		Database: "acc_test02",
	}
	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_DROP_DATABASE,
				Definition: &plan2.DataDefinition_DropDatabase{
					DropDatabase: dropDbDef,
				},
			},
		},
	}
	s := &Scope{
		Magic: DropDatabase,
		Plan:  cplan,
	}

	c := NewCompile("test", "test", "drop database acc_test02", "", "", eng, proc, nil, false, nil, time.Now())
	require.ErrorIs(t, s.DropDatabase(c), relationErr)
}

func stubPublicationGuardForDropTests(t *testing.T) {
	t.Helper()
	stub := gostub.Stub(&ensureDatabaseNotPublished,
		func(_ *Compile, _ engine.Database, _ string) error { return nil })
	t.Cleanup(stub.Reset)
}

func TestDropDatabaseLookupErrorIsNotMissing(t *testing.T) {
	for _, tc := range []struct {
		name      string
		postLock  bool
		ifExists  bool
		lookupErr error
	}{
		{"initial_timeout", false, false, context.DeadlineExceeded},
		{"initial_timeout_if_exists", false, true, context.DeadlineExceeded},
		{"post_lock_timeout", true, false, context.DeadlineExceeded},
		{"post_lock_timeout_if_exists", true, true, context.DeadlineExceeded},
		{"initial_missing", false, false, moerr.GetOkExpectedEOB()},
		{"initial_missing_if_exists", false, true, moerr.GetOkExpectedEOB()},
		{"post_lock_missing", true, false, moerr.GetOkExpectedEOB()},
		{"post_lock_missing_if_exists", true, true, moerr.GetOkExpectedEOB()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			ctx := defines.AttachAccountId(context.Background(), sysAccountId)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			installDDLLineageLifecycleTestExecutor(t, proc)

			meta := txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_SI}
			op := mock_frontend.NewMockTxnOperator(ctrl)
			op.EXPECT().Txn().Return(meta).AnyTimes()
			op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
			op.EXPECT().TxnRef().Return(&meta).AnyTimes()
			op.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
			proc.Base.TxnOperator = op

			eng := mock_frontend.NewMockEngine(ctrl)
			if tc.postLock {
				db := mock_frontend.NewMockDatabase(ctrl)
				db.EXPECT().IsSubscription(gomock.Any()).Return(false)
				db.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid")
				gomock.InOrder(
					eng.EXPECT().Database(gomock.Any(), "review_db", gomock.Any()).Return(db, nil),
					eng.EXPECT().Database(gomock.Any(), "review_db", gomock.Any()).Return(nil, tc.lookupErr),
				)
			} else {
				eng.EXPECT().Database(gomock.Any(), "review_db", gomock.Any()).Return(nil, tc.lookupErr)
			}
			stub := gostub.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
			t.Cleanup(stub.Reset)

			pn := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_DROP_DATABASE,
				Definition: &plan2.DataDefinition_DropDatabase{DropDatabase: &plan2.DropDatabase{
					Database: "review_db", IfExists: tc.ifExists,
				}},
			}}}
			scope := &Scope{Magic: DropDatabase, Plan: pn}
			c := NewCompile("test", "test", "drop database review_db", "", "", eng, proc, nil, false, nil, time.Now())
			err := scope.DropDatabase(c)
			if tc.lookupErr == context.DeadlineExceeded {
				require.ErrorIs(t, err, tc.lookupErr)
			} else if tc.ifExists {
				require.NoError(t, err)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrDropNonExistsDB), "unexpected error: %v", err)
			}
		})
	}
}

func TestRemoveFkeysRelationshipsSkipsDeletedChildTableIds(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnMeta := txn.TxnMeta{}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	parentRel := mock_frontend.NewMockRelation(ctrl)
	parentRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(11)).AnyTimes()

	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().Relations(gomock.Any()).Return([]string{"pri01"}, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "pri01", gomock.Any()).Return(parentRel, nil).Times(1)

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "acc_test02", gomock.Any()).Return(mockDb, nil).Times(1)
	eng.EXPECT().GetRelationById(gomock.Any(), gomock.Any(), uint64(22)).
		Return("", "", nil, moerr.NewInternalErrorf(ctx, "can not find table by id %d: accountId: %d. Deleted in txn", 22, sysAccountId)).
		Times(1)

	getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, rel engine.Relation) (*engine.ConstraintDef, error) {
		if rel == parentRel {
			return &engine.ConstraintDef{
				Cts: []engine.Constraint{
					&engine.RefChildTableDef{Tables: []uint64{22}},
				},
			}, nil
		}
		t.Fatalf("unexpected relation passed to GetConstraintDef")
		return nil, nil
	})
	defer getConstraintDef.Reset()

	c := NewCompile("test", "test", "drop database acc_test02", "", "", eng, proc, nil, false, nil, time.Now())
	s := &Scope{}
	require.NoError(t, s.removeFkeysRelationships(c, "acc_test02"))
}

func TestRemoveFkeysRelationshipsSkipsDeletedParentTableIds(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnMeta := txn.TxnMeta{}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	childRel := mock_frontend.NewMockRelation(ctrl)
	childRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(11)).AnyTimes()

	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().Relations(gomock.Any()).Return([]string{"aff01"}, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "aff01", gomock.Any()).Return(childRel, nil).Times(1)

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "acc_test02", gomock.Any()).Return(mockDb, nil).Times(1)
	eng.EXPECT().GetRelationById(gomock.Any(), gomock.Any(), uint64(33)).
		Return("", "", nil, moerr.NewNoSuchTable(ctx, "acc_test02", "pri01")).
		Times(1)

	getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, rel engine.Relation) (*engine.ConstraintDef, error) {
		if rel == childRel {
			return &engine.ConstraintDef{
				Cts: []engine.Constraint{
					&engine.ForeignKeyDef{
						Fkeys: []*plan.ForeignKeyDef{
							{ForeignTbl: uint64(33)},
						},
					},
				},
			}, nil
		}
		t.Fatalf("unexpected relation passed to GetConstraintDef")
		return nil, nil
	})
	defer getConstraintDef.Reset()

	c := NewCompile("test", "test", "drop database acc_test02", "", "", eng, proc, nil, false, nil, time.Now())
	s := &Scope{}
	require.NoError(t, s.removeFkeysRelationships(c, "acc_test02"))
}

func TestAddChildTableIDToDistinctParents(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	parentOne := mock_frontend.NewMockRelation(ctrl)
	duplicateParentOne := mock_frontend.NewMockRelation(ctrl)
	parentTwo := mock_frontend.NewMockRelation(ctrl)
	parentOne.EXPECT().GetTableID(gomock.Any()).Return(uint64(10)).Times(1)
	duplicateParentOne.EXPECT().GetTableID(gomock.Any()).Return(uint64(10)).Times(1)
	parentTwo.EXPECT().GetTableID(gomock.Any()).Return(uint64(20)).Times(1)

	constraintFor := func() *engine.ConstraintDef {
		return &engine.ConstraintDef{Cts: []engine.Constraint{
			&engine.RefChildTableDef{Tables: []uint64{1}},
		}}
	}
	getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, relation engine.Relation) (*engine.ConstraintDef, error) {
		switch relation {
		case parentOne, parentTwo:
			return constraintFor(), nil
		default:
			t.Fatalf("unexpected parent relation")
			return nil, nil
		}
	})
	defer getConstraintDef.Reset()

	assertRefChild := func(_ context.Context, constraint *engine.ConstraintDef) error {
		require.Equal(t, []uint64{1, 77}, canonicalRefChildTableIDs(constraint))
		return nil
	}
	parentOne.EXPECT().UpdateConstraint(gomock.Any(), gomock.Any()).DoAndReturn(assertRefChild).Times(1)
	parentTwo.EXPECT().UpdateConstraint(gomock.Any(), gomock.Any()).DoAndReturn(assertRefChild).Times(1)

	require.NoError(t, addChildTableIDToDistinctParents(
		context.Background(),
		[]engine.Relation{parentOne, duplicateParentOne, parentTwo},
		77,
	))
}

func TestMissingTablePredicates(t *testing.T) {
	ctx := context.Background()

	noSuchTableErr := moerr.NewNoSuchTable(ctx, "db1", "t1")
	canNotFindTableByIDErr := moerr.NewInternalError(ctx, "can not find table by id : accountId: 0")
	otherInternalErr := moerr.NewInternalError(ctx, "some other internal error")
	otherErr := moerr.NewBadDB(ctx, "db1")

	require.True(t, isMissingTableByNameForDropDatabase(noSuchTableErr))
	require.False(t, isMissingTableByNameForDropDatabase(canNotFindTableByIDErr))
	require.False(t, isMissingTableByNameForDropDatabase(otherInternalErr))
	require.False(t, isMissingTableByNameForDropDatabase(otherErr))

	require.True(t, isMissingTableByIdForFkCleanup(noSuchTableErr))
	require.True(t, isMissingTableByIdForFkCleanup(canNotFindTableByIDErr))
	require.False(t, isMissingTableByIdForFkCleanup(otherInternalErr))
	require.False(t, isMissingTableByIdForFkCleanup(otherErr))
}

func TestDropTableSingleSkipsMissingFkTables(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	installDDLLineageLifecycleTestExecutor(t, proc)

	txnMeta := txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	mockRel := mock_frontend.NewMockRelation(ctrl)
	mockRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
	mockRel.EXPECT().GetTableDef(gomock.Any()).Return(&plan2.TableDef{}).AnyTimes()

	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().Relation(gomock.Any(), "test_tbl", gomock.Any()).Return(mockRel, nil).AnyTimes()
	mockDb.EXPECT().Delete(gomock.Any(), "test_tbl").Return(nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, gomock.Any()).Return(mockDb, nil).AnyTimes()
	// FK parent table not found in ForeignTbl loop.
	eng.EXPECT().GetRelationById(gomock.Any(), gomock.Any(), uint64(42)).
		Return("", "", nil, moerr.NewNoSuchTable(ctx, "db", "parent_tbl")).
		Times(1)
	// FK child table not found in FkChildTblsReferToMe loop.
	eng.EXPECT().GetRelationById(gomock.Any(), gomock.Any(), uint64(43)).
		Return("", "", nil, moerr.NewInternalErrorf(ctx, "can not find table by id %d", 43)).
		Times(1)

	c := NewCompile("test", "test", "drop table test_tbl", "", "", eng, proc, nil, false, nil, time.Now())
	c.disableLock = true
	qry := &plan2.DropTable{
		Database:             catalog.MO_CATALOG,
		Table:                "test_tbl",
		TableId:              1,
		IsView:               true,
		TableDef:             &plan2.TableDef{},
		ForeignTbl:           []uint64{42},
		FkChildTblsReferToMe: []uint64{43},
	}
	err := c.withDropLifecycle(dropLifecycleAdmission{}, func() error {
		return dropTableScope(qry).DropTable(c)
	})
	require.NoError(t, err)
}

func TestAlterTemporaryTableRejectsMissingAlias(t *testing.T) {
	for _, copyTable := range []bool{false, true} {
		t.Run(fmt.Sprintf("copy=%v", copyTable), func(t *testing.T) {
			eng := newStubEngine()
			db := newStubDatabase("test")
			db.rels["t"] = newStubRelation("t")
			eng.dbs["test"] = db
			proc := testutil.NewProcess(t)
			c := NewCompile("test", "test", "alter table t add column v int", "", "", eng, proc, nil, false, nil, time.Now())
			defer c.Release()
			c.proc.Session = &trackingTempTableSession{tables: make(map[string]string)}
			s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				Definition: &plan2.DataDefinition_AlterTable{AlterTable: &plan2.AlterTable{
					Database: "test", TableDef: &plan2.TableDef{Name: "t", IsTemporary: true},
				}},
			}}}}
			var err error
			if copyTable {
				err = s.AlterTableCopy(c)
			} else {
				err = s.AlterTableInplace(c)
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
			require.Contains(t, db.rels, "t")
		})
	}
}

func TestAlterTemporaryTableRejectsRecreatedRelation(t *testing.T) {
	for _, copyTable := range []bool{false, true} {
		t.Run(fmt.Sprintf("copy=%v", copyTable), func(t *testing.T) {
			eng := newStubEngine()
			db := newStubDatabase("test")
			db.rels["physical_t"] = &stubRelation{name: "physical_t", tableID: 2}
			eng.dbs["test"] = db
			proc := testutil.NewProcess(t)
			proc.Ctx = defines.AttachAccountId(proc.Ctx, 0)
			c := NewCompile("test", "test", "alter table t add column v int", "", "", eng, proc, nil, false, nil, time.Now())
			defer c.Release()
			c.proc.Session = &trackingTempTableSession{tables: map[string]string{defines.TempTableAliasKey("test", "t"): "physical_t"}}
			s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				Definition: &plan2.DataDefinition_AlterTable{AlterTable: &plan2.AlterTable{
					Database: "test", TableDef: &plan2.TableDef{Name: "t", TblId: 1, IsTemporary: true},
				}},
			}}}}
			var err error
			if copyTable {
				err = s.AlterTableCopy(c)
			} else {
				err = s.AlterTableInplace(c)
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			require.Equal(t, "t", s.Plan.GetDdl().GetAlterTable().TableDef.Name)
			name, exists := c.proc.GetSession().GetTempTable("test", "t")
			require.True(t, exists)
			require.Equal(t, "physical_t", name)
		})
	}
}

func TestTruncateLocksLifecycleBeforeTable(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc.ReplaceTopCtx(proc.Ctx)
	txnClient, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
	proc.Base.TxnClient = txnClient
	proc.Base.TxnOperator = txnOp

	eng := newStubEngine()
	db := newStubDatabase("test")
	db.rels["t"] = newStubRelation("t")
	eng.dbs["test"] = db

	var order []string
	stop := errors.New("stop after lineage barrier")
	exec := &recordingInternalSQLExecutor{mocker: func(sql string) (executor.Result, error) {
		if sql == databranchutils.LineageOwnerLifecyclePessimisticLockSQL() {
			order = append(order, "lifecycle")
			return executor.Result{}, nil
		}
		require.Equal(t, databranchutils.LineageOwnerLifecycleLockSQL(), sql)
		order = append(order, "barrier")
		return executor.Result{}, stop
	}}
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, hadPrevious := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
	t.Cleanup(func() {
		if hadPrevious {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, exec)
		}
	})

	stub := gostub.Stub(&lockMoTable, func(_ *Compile, _, _ string, _ lock.LockMode) error {
		order = append(order, "table")
		return nil
	})
	defer stub.Reset()
	storageStub := gostub.Stub(&lockTable, func(_ context.Context, _ engine.Engine, _ *process.Process, _ engine.Relation, _ string, _ bool) error {
		order = append(order, "storage")
		return nil
	})
	defer storageStub.Reset()

	c := NewCompile("test", "test", "truncate table t", "", "", eng, proc, nil, false, nil, time.Now())
	defer c.Release()
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
			Database: "test", Table: "t", TableId: 1,
		}},
	}}}}
	require.ErrorIs(t, s.TruncateTable(c), stop)
	require.Equal(t, []string{"lifecycle", "table", "storage", "barrier"}, order)
}

func TestTruncateLifecycleRCWaitPolicy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		retained bool
		cancel   bool
	}{
		{name: "fresh owner waits"},
		{name: "fresh wait can be canceled", cancel: true},
		{name: "retained owner fails promotion", retained: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			proc.Ctx = defines.AttachAccountId(ctx, catalog.System_Account)
			proc.ReplaceTopCtx(proc.Ctx)
			service := proc.GetService()
			const registryID uint64 = 41
			op := mock_frontend.NewMockTxnOperator(ctrl)
			op.EXPECT().Txn().Return(txn.TxnMeta{
				ID: []byte("truncate"), LockService: service,
				Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC,
			}).AnyTimes()
			op.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			op.EXPECT().CreateTS().Return(timestamp.Timestamp{}).AnyTimes()
			var retained []lock.LockTable
			if tc.retained {
				retained = []lock.LockTable{{Table: registryID, Valid: true}}
			}
			op.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{LockTables: retained}, nil)
			var pending atomic.Int32
			op.EXPECT().AddWaitLock(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(uint64, [][]byte, lock.LockOptions) uint64 { pending.Add(1); return 1 }).AnyTimes()
			op.EXPECT().RemoveWaitLock(gomock.Any()).Do(func(uint64) { pending.Add(-1) }).AnyTimes()
			op.EXPECT().AddLockTable(gomock.Any()).Return(nil).AnyTimes()
			proc.Base.TxnOperator = op
			ls := mock_lock.NewMockLockService(ctrl)
			ls.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: service}).AnyTimes()
			ls.EXPECT().GetServiceID().Return(service).AnyTimes()
			proc.Base.LockService = ls
			eng := newStubEngine()
			registry := newStubRelation(catalog.MO_FEATURE_REGISTRY)
			registry.tableID = registryID
			eng.dbs[catalog.MO_CATALOG].rels[catalog.MO_FEATURE_REGISTRY] = registry
			db := newStubDatabase("test")
			db.rels["t"] = newStubRelation("t")
			// Indexed tables retain broad admission rather than scalar replacement.
			db.rels["t"].tableDef = &plan2.TableDef{
				TableType: catalog.SystemOrdinaryRel,
				Indexes:   []*plan2.IndexDef{{IndexName: "idx"}},
			}
			eng.dbs["test"] = db
			requested := make(chan struct{})
			release := make(chan struct{})
			stop := errors.New("gate owner released")
			ls.EXPECT().Lock(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, table uint64, _ [][]byte, _ []byte, opts lock.LockOptions) (lock.Result, error) {
					if table != registryID {
						return lock.Result{LockedOn: lock.LockTable{Table: table, Group: opts.Group, Valid: true}}, nil
					}
					close(requested)
					if opts.Mode != lock.LockMode_Exclusive {
						return lock.Result{}, errors.New("TRUNCATE must retain exclusive admission")
					}
					if opts.Policy == lock.WaitPolicy_FastFail {
						return lock.Result{}, moerr.NewLockConflict(ctx)
					}
					select {
					case <-release:
						return lock.Result{}, stop
					case <-ctx.Done():
						return lock.Result{}, ctx.Err()
					}
				}).AnyTimes()
			c := &Compile{e: eng, proc: proc}
			s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
					Database: "test", Table: "t", TableId: 1,
				}},
			}}}}
			result := make(chan error, 1)
			var worker sync.WaitGroup
			worker.Add(1)
			defer func() { cancel(); worker.Wait() }()
			go func() { defer worker.Done(); result <- s.TruncateTable(c) }()
			select {
			case <-requested:
			case <-ctx.Done():
				t.Fatal("TRUNCATE did not request lifecycle admission")
			}
			if tc.cancel {
				cancel()
			} else if !tc.retained {
				close(release)
			}
			select {
			case err := <-result:
				if tc.retained {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
				} else if tc.cancel {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.ErrorIs(t, err, stop)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("TRUNCATE did not leave admission after release/cancel")
			}
			require.Zero(t, pending.Load(), "admission must remove wait bookkeeping on every exit")
		})
	}
}

func TestAlterCopyAndTruncateSerializeBeforeTableLocks(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	ctrl := gomock.NewController(t)

	var mu sync.Mutex
	var order []string
	record := func(event string) {
		mu.Lock()
		order = append(order, event)
		mu.Unlock()
	}
	alterHasGate := make(chan struct{})
	resumeAlter := make(chan struct{})
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(resumeAlter) }) }
	truncateRequestsGate := make(chan struct{})
	alterFinished := make(chan struct{})
	var gateCalls atomic.Int32
	stop := errors.New("stop after table lock")
	exec := &recordingInternalSQLExecutor{mocker: func(sql string) (executor.Result, error) {
		if sql == "insert into dept_copy select * from dept" {
			record("alter physical")
			return executor.Result{}, nil
		}
		if sql != databranchutils.LineageOwnerLifecyclePessimisticLockSQL() {
			return executor.Result{}, nil
		}
		switch gateCalls.Add(1) {
		case 1:
			record("alter gate")
			close(alterHasGate)
			select {
			case <-resumeAlter:
				return executor.Result{}, nil
			case <-ctx.Done():
				return executor.Result{}, ctx.Err()
			}
		case 2:
			close(truncateRequestsGate)
			// The first transaction holds the gate through its table lock.
			select {
			case <-alterFinished:
				record("truncate gate")
				return executor.Result{}, nil
			case <-ctx.Done():
				return executor.Result{}, ctx.Err()
			}
		default:
			return executor.Result{}, errors.New("unexpected lifecycle lock")
		}
	}}
	alterScope, alterCompile := newAlterCopyPessimisticGateConcurrencyFixture(
		t, ctrl, exec, "alter-truncate", 0,
	)
	defer alterCompile.Release()
	truncateCompile := NewCompile(
		"test", "test", "truncate table dept", "", "", alterCompile.e, alterCompile.proc,
		nil, false, nil, time.Now(),
	)
	defer truncateCompile.Release()
	rt := moruntime.ServiceRuntime(alterCompile.proc.GetService())
	previous, hadPrevious := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
	t.Cleanup(func() {
		if hadPrevious {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, exec)
		}
	})
	lockDBStub := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
		record("alter database")
		return nil
	})
	defer lockDBStub.Reset()
	lockTableStub := gostub.Stub(&lockMoTable, func(c *Compile, _, _ string, _ lock.LockMode) error {
		if c == alterCompile {
			record("alter table")
		} else if c == truncateCompile {
			record("truncate table")
		} else {
			return errors.New("unexpected compile")
		}
		return stop
	})
	defer lockTableStub.Reset()

	truncateScope := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
			Database: "test", Table: "dept", TableId: 1,
		}},
	}}}}
	var workers sync.WaitGroup
	defer func() {
		cancel()
		resume()
		workers.Wait()
	}()
	alterResult := make(chan error, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		defer close(alterFinished)
		alterResult <- alterScope.AlterTableCopy(alterCompile)
	}()
	select {
	case <-alterHasGate:
	case err := <-alterResult:
		require.FailNow(t, "ALTER reached a table lock before the lifecycle gate", "%v", err)
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}

	truncateResult := make(chan error, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		truncateResult <- truncateScope.TruncateTable(truncateCompile)
	}()
	select {
	case <-truncateRequestsGate:
	case err := <-truncateResult:
		resume()
		require.FailNow(t, "TRUNCATE reached a table lock before the lifecycle gate", "%v", err)
	case <-ctx.Done():
		resume()
		require.NoError(t, ctx.Err())
	}
	resume()
	select {
	case err := <-alterResult:
		require.ErrorIs(t, err, stop)
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}
	select {
	case err := <-truncateResult:
		require.ErrorIs(t, err, stop)
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}
	mu.Lock()
	got := append([]string(nil), order...)
	mu.Unlock()
	require.Equal(t, []string{
		"alter physical", "alter gate", "alter database",
		"alter table", "truncate gate", "truncate table",
	}, got)
}

func TestTruncateTemporaryTableRejectsStaleRelation(t *testing.T) {
	tests := []struct {
		name         string
		plannedID    uint64
		relationName string
		relationID   uint64
		tempTables   map[string]string
	}{
		{
			name:         "missing alias cannot fall through to permanent table",
			plannedID:    2,
			relationName: "t",
			relationID:   1,
			tempTables:   map[string]string{},
		},
		{
			name:         "recreated temporary relation retries",
			plannedID:    1,
			relationName: "physical_t",
			relationID:   2,
			tempTables:   map[string]string{defines.TempTableAliasKey("test", "t"): "physical_t"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng := newStubEngine()
			db := newStubDatabase("test")
			db.rels[tt.relationName] = &stubRelation{name: tt.relationName, tableID: tt.relationID}
			eng.dbs["test"] = db

			proc := testutil.NewProcess(t)
			proc.Ctx = defines.AttachAccountId(proc.Ctx, 0)
			proc.Session = &trackingTempTableSession{tables: tt.tempTables}
			c := NewCompile("test", "test", "truncate table t", "", "", eng, proc, nil, false, nil, time.Now())
			defer c.Release()

			s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
					Database: "test",
					Table:    "t",
					TableId:  tt.plannedID,
				}},
			}}}}
			err := s.TruncateTable(c)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			require.Contains(t, db.rels, tt.relationName)
		})
	}
}

type recordingInternalSQLExecutor struct {
	mu       sync.Mutex
	mocker   func(string) (executor.Result, error)
	contexts []context.Context
	sqls     []string
}

func (e *recordingInternalSQLExecutor) Exec(
	ctx context.Context,
	sql string,
	_ executor.Options,
) (executor.Result, error) {
	e.mu.Lock()
	e.contexts = append(e.contexts, ctx)
	e.sqls = append(e.sqls, sql)
	e.mu.Unlock()
	return e.mocker(sql)
}

func (e *recordingInternalSQLExecutor) ExecTxn(
	context.Context,
	func(executor.TxnExecutor) error,
	executor.Options,
) error {
	return nil
}

func TestTruncateTemporaryTableRebuildsTemporaryRelation(t *testing.T) {
	testTruncateTemporaryTableRebuild(t, "test", "t", "`test`.`t`")
}

func TestTruncateQuotesBackticksInNames(t *testing.T) {
	testTruncateTemporaryTableRebuild(t, "te`st", "a`b", "`te``st`.`a``b`")
}

func testTruncateTemporaryTableRebuild(t *testing.T, dbName, table, quoted string) {
	eng := newStubEngine()
	db := newStubDatabase(dbName)
	createSQL := "create temporary table " + quoted + " (`a` int)"
	db.rels["physical_t"] = &stubRelation{
		name:     "physical_t",
		tableID:  1,
		tableDef: &plan2.TableDef{IsTemporary: true, Name: "physical_t"},
	}
	eng.dbs[dbName] = db

	proc := testutil.NewProcess(t)
	originalCtx := defines.AttachAccountId(context.Background(), 0)
	proc.Ctx = originalCtx
	proc.ReplaceTopCtx(originalCtx)
	session := &trackingTempTableSession{tables: map[string]string{defines.TempTableAliasKey(dbName, table): "physical_t"}}
	proc.Session = session

	internalExecutor := &recordingInternalSQLExecutor{mocker: func(sql string) (executor.Result, error) {
		switch sql {
		case "SHOW CREATE TABLE " + quoted:
			result := executor.NewMemResult(
				[]types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
				proc.Mp(),
			)
			result.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendStringRows(result, 0, []string{table}))
			require.NoError(t, executor.AppendStringRows(result, 1, []string{createSQL}))
			return result.GetResult(), nil
		case "drop temporary table " + quoted:
			delete(db.rels, "physical_t")
			session.RemoveTempTable(dbName, table)
			return executor.Result{}, nil
		case createSQL:
			session.AddTempTable(dbName, table, "physical_t_replacement")
			db.rels["physical_t_replacement"] = &stubRelation{
				name:     "physical_t_replacement",
				tableID:  2,
				tableDef: &plan2.TableDef{IsTemporary: true, Name: "physical_t_replacement"},
			}
			return executor.Result{}, nil
		default:
			return executor.Result{}, fmt.Errorf("unexpected internal SQL: %s", sql)
		}
	}}
	rt := moruntime.ServiceRuntime(proc.GetService())
	previousExecutor, hadPreviousExecutor := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, internalExecutor)
	t.Cleanup(func() {
		if hadPreviousExecutor {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previousExecutor)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, internalExecutor)
		}
	})

	c := NewCompile("test", "test", "truncate table t", "", "", eng, proc, nil, false, nil, time.Now())
	defer c.Release()
	s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
			Database: dbName,
			Table:    table,
			TableId:  1,
		}},
	}}}}

	require.NoError(t, s.TruncateTable(c))
	require.Equal(t, originalCtx, c.proc.Ctx)
	require.Equal(t, []string{
		"SHOW CREATE TABLE " + quoted,
		"drop temporary table " + quoted,
		createSQL,
	}, internalExecutor.sqls)
	for _, ctx := range internalExecutor.contexts {
		require.Same(t, session, getInternalExecutorSession(ctx))
	}
	require.NotContains(t, db.rels, "physical_t")
	require.Contains(t, db.rels, "physical_t_replacement")
	physical, ok := session.GetTempTable(dbName, table)
	require.True(t, ok)
	require.Equal(t, "physical_t_replacement", physical)
}

func TestPitrRestoreOnlyRebindsDroppedObjects(t *testing.T) {
	ctx := context.Background()
	require.False(t, deferPitrDrop(ctx, 3, pitrDrop{id: 11, db: "db", table: "t"}))
	ctx = WithPitrRestore(ctx)
	require.False(t, deferPitrDrop(ctx, 3, pitrDrop{}))
	for _, id := range []uint64{11, 12, 13} {
		require.True(t, deferPitrDrop(ctx, 3, pitrDrop{id: id, db: "db", table: fmt.Sprintf("t%d", id)}))
	}
	require.True(t, deferPitrDrop(ctx, 4, pitrDrop{id: 21, db: "other"}))
	var statements, candidates []string
	verify := func(sql string) (map[string]bool, error) {
		candidates = append(candidates, sql)
		require.Contains(t, sql, "h.obj_id is null")
		require.Contains(t, sql, "p.obj_id not in")
		return map[string]bool{"verified": true}, nil
	}
	require.NoError(t, RebindRestoredPitrs(ctx, "", 77, 123, 2, verify, func(sql string) error {
		require.Contains(t, sql, "t.account_id = p.account_id")
		require.Contains(t, sql, "mo_pitr {MO_TS = 77} h on h.pitr_id = p.pitr_id")
		require.Contains(t, sql, "{MO_TS = 77} s on s.account_id = p.account_id")
		require.Contains(t, sql, "ifnull(h.obj_id,p.obj_id) in (")
		require.Contains(t, sql, "h.obj_id is null and cast(p.pitr_id as varchar(36)) in ('verified')")
		require.Contains(t, sql, "p.pitr_status = 1")
		statements = append(statements, sql)
		return nil
	}))
	require.Len(t, statements, 3)
	combined := strings.Join(statements, "\n")
	require.Contains(t, combined, "p.account_id = 3 and p.level = 'table' and p.pitr_status = 1 and p.obj_id in (11,12)")
	require.Contains(t, combined, "p.obj_id in (13)")
	for _, queries := range []string{combined, strings.Join(candidates, "\n")} {
		require.Contains(t, queries, "(p.obj_id = 11 and p.database_name = 'db' and p.table_name = 't11') or (p.obj_id = 12 and p.database_name = 'db' and p.table_name = 't12')")
		require.Contains(t, queries, "(p.obj_id = 21 and p.database_name = 'other')")
	}
	require.Contains(t, combined, "p.account_id = 4 and p.level = 'database' and p.pitr_status = 1 and p.obj_id in (21)")
	failed := errors.New("rebind failed")
	require.ErrorIs(t, RebindRestoredPitrs(ctx, "", 77, 123, 2, verify, func(string) error { return failed }), failed)
}
