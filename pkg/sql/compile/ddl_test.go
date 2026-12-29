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
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/prashantv/gostub"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	hnswruntime "github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw/plugin/runtime"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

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
			proc.GetSessionInfo().Buf = buffer.New()
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			txnClient, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
			proc.Base.TxnClient = txnClient
			proc.Base.TxnOperator = txnOp
			pn := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_CREATE_DATABASE,
				Definition: &plan2.DataDefinition_CreateDatabase{CreateDatabase: &plan2.CreateDatabase{
					Database:    "retry_db",
					IfNotExists: tc.ifNotExists,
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
			proc.GetSessionInfo().Buf.Free()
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
		proc.GetSessionInfo().Buf = buffer.New()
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
		proc.GetSessionInfo().Buf.Free()
	})
}

type mongoDBMappingTestExecutor struct {
	results map[string]executor.Result
	sqls    []string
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

func TestTableScopedDDLDatabaseEOBMapsToNoSuchTable(t *testing.T) {
	newCompileWithStubEngine := func(t *testing.T, eng *stubEngine, sql string) *Compile {
		t.Helper()
		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()
		proc.Ctx = defines.AttachAccountId(context.Background(), sysAccountId)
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
		s := &Scope{}
		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error { return nil })
		defer lockMoDb.Reset()
		err := s.dropTableSingle(c, &plan2.DropTable{
			Database: "db1",
			Table:    "t2",
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("TemporaryPlanDoesNotFallThroughToPermanentTable", func(t *testing.T) {
		c := newCompileWithStubEngine(t, newStubEngine(), "drop temporary table t2")
		c.proc.Session = &testInternalExecutorSession{}
		s := &Scope{}
		qry := &plan2.DropTable{
			Database: "db1",
			Table:    "t2",
			TableDef: &plan2.TableDef{IsTemporary: true},
		}

		err := s.dropTableSingle(c, qry)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))

		qry.IfExists = true
		require.NoError(t, s.dropTableSingle(c, qry))
	})
}

func TestCreateIndexLockProtocol(t *testing.T) {
	newCompile := func(t *testing.T, eng *stubEngine) *Compile {
		t.Helper()
		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()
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

func TestAdvanceCreateIndexSnapshotDuringUpgrade(t *testing.T) {
	const service = "create-index-peer-upgrade"
	frontier := timestamp.Timestamp{PhysicalTime: 125, LogicalTime: 3}
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, nil)
	moruntime.SetupServiceBasedRuntime(service, rt)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion10)

	ctrl := gomock.NewController(t)
	lockService := mock_lock.NewMockLockService(ctrl)
	lockService.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: service}).AnyTimes()
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{
		Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC,
	}).AnyTimes()
	workspace := mock_frontend.NewMockWorkspace(ctrl)
	workspace.EXPECT().AdvanceSnapshot(gomock.Any(), frontier).Return(nil).Times(1)
	txnOp.EXPECT().GetWorkspace().Return(workspace).Times(1)
	txnOp.EXPECT().SnapshotTS().Return(frontier.Next()).Times(1)
	proc := testutil.NewProcess(t)
	proc.Base.LockService = lockService
	proc.Base.TxnOperator = txnOp
	calls := 0
	barrier := &testCreateIndexLogtailBarrier{unsupported: true, acquire: func(context.Context) (timestamp.Timestamp, error) {
		calls++
		return frontier, nil
	}}
	c := &Compile{proc: proc, e: barrier}

	// The old protocol and an unadvertised TN retain the legacy snapshot.
	require.NoError(t, c.advanceIndexDDLSnapshot())
	require.Zero(t, calls)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion11)
	require.NoError(t, c.advanceIndexDDLSnapshot())
	require.Zero(t, calls)

	// Once the peer advertises support, the next build uses its frontier.
	barrier.unsupported = false
	require.NoError(t, c.advanceIndexDDLSnapshot())
	require.Equal(t, 1, calls)

	// Cancellation must not be hidden by the legacy fast path.
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion10)
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("index build canceled")
	cancel(cause)
	proc.Ctx = ctx
	require.ErrorIs(t, c.advanceIndexDDLSnapshot(), cause)
}

type testCreateIndexLogtailBarrier struct {
	engine.Engine
	acquire     func(context.Context) (timestamp.Timestamp, error)
	unsupported bool
	peerErr     error
}

func (e *testCreateIndexLogtailBarrier) AcquireLogtailReadBarrier(
	ctx context.Context,
) (timestamp.Timestamp, error) {
	return e.acquire(ctx)
}

func (e *testCreateIndexLogtailBarrier) AcquirePeerLogtailReadBarrier(
	ctx context.Context,
) (timestamp.Timestamp, bool, error) {
	if e.peerErr != nil {
		return timestamp.Timestamp{}, false, e.peerErr
	}
	if e.unsupported {
		return timestamp.Timestamp{}, false, nil
	}
	frontier, err := e.acquire(ctx)
	return frontier, true, err
}

type testGenericIndexBarrier struct {
	engine.Engine
}

func (*testGenericIndexBarrier) AcquireLogtailReadBarrier(context.Context) (timestamp.Timestamp, error) {
	return timestamp.Timestamp{}, nil
}

func TestAdvanceCreateIndexSnapshotFailsClosed(t *testing.T) {
	frontier := timestamp.Timestamp{PhysicalTime: 80, LogicalTime: 9}
	wantErr := errors.New("snapshot refresh failed")

	newCompile := func(t *testing.T, eng engine.Engine) (*Compile, *mock_frontend.MockTxnOperator) {
		t.Helper()
		service := t.Name()
		rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, nil)
		moruntime.SetupServiceBasedRuntime(service, rt)
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion11)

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

	t.Run("generic barrier without peer capability", func(t *testing.T) {
		c, _ := newCompile(t, &testGenericIndexBarrier{})
		require.ErrorContains(t, c.advanceIndexDDLSnapshot(), "peer logtail read barrier is unavailable")
	})

	t.Run("no advertisement with negotiation error", func(t *testing.T) {
		c, _ := newCompile(t, &testCreateIndexLogtailBarrier{peerErr: wantErr})
		require.ErrorIs(t, c.advanceIndexDDLSnapshot(), wantErr)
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
	defer ctrl.Finish()

	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	proc := testutil.NewProc(t)
	proc.Base.TxnOperator = txnOperator

	mockEngine := mock_frontend.NewMockEngine(ctrl)
	mockEngine.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockEngine.EXPECT().AllocateIDByKey(gomock.Any(), gomock.Any()).Return(uint64(272510), nil).AnyTimes()

	mock_db1_database := mock_frontend.NewMockDatabase(ctrl)
	mock_db1_database.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, moerr.NewLockTableNotFound(context.Background())).AnyTimes()

	type args struct {
		ctx        context.Context
		dbSource   engine.Database
		eng        engine.Engine
		proc       *process.Process
		tableName  string
		defChanged bool
	}
	tests := []struct {
		name    string
		args    args
		wantErr bool
	}{
		{
			name: "test",
			args: args{
				ctx:        context.Background(),
				dbSource:   mock_db1_database,
				eng:        mockEngine,
				proc:       proc,
				tableName:  "__mo_index_unique_0192aea0-8e78-76a7-b3ea-10862b69c51c",
				defChanged: true,
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := lockIndexTable(tt.args.ctx, tt.args.dbSource, tt.args.eng, tt.args.proc, tt.args.tableName, tt.args.defChanged); (err != nil) != tt.wantErr {
				t.Errorf("lockIndexTable() error = %v, wantErr %v", err, tt.wantErr)
			}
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
		proc.Base.SessionInfo.Buf = buffer.New()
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
		proc.Base.SessionInfo.Buf = buffer.New()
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
		proc.Base.SessionInfo.Buf = buffer.New()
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
		proc.Base.SessionInfo.Buf = buffer.New()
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
		proc.Base.SessionInfo.Buf = buffer.New()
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
		proc.Base.SessionInfo.Buf = buffer.New()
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
	realName, ok := s.tables[dbName+"."+alias]
	return realName, ok
}

func (s *trackingTempTableSession) AddTempTable(dbName, alias, realName string) {
	s.tables[dbName+"."+alias] = realName
}

func (s *trackingTempTableSession) RemoveTempTable(dbName, alias string) {
	delete(s.tables, dbName+"."+alias)
}

func (s *trackingTempTableSession) RemoveTempTableByRealName(dbName, realName string) {
	for alias, real := range s.tables {
		if real == realName && strings.HasPrefix(alias, dbName+".") {
			delete(s.tables, alias)
		}
	}
}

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
			proc.Base.SessionInfo.Buf = buffer.New()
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

func TestScope_CreateView(t *testing.T) {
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
		proc.Base.SessionInfo.Buf = buffer.New()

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
		proc.Base.SessionInfo.Buf = buffer.New()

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
	proc.Base.SessionInfo.Buf = buffer.New()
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

	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(parent)
	require.NoError(t, s.CreateTable(c))
	require.Zero(t, c.getAffectedRows())
	c.finishWarnings(true)
	total, records, owner, charge, _ := parent.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 1, total)
	require.Equal(t, []process.WarningDiagnostic{{Level: "Note", Code: 1050, Message: "Table 'dept' already exists"}}, records)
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
		proc.Base.SessionInfo.Buf = buffer.New()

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

func Test_addTimeSpan(t *testing.T) {
	cases := []struct {
		name    string
		len     int
		unit    string
		wantOk  bool
		wantMsg string
	}{
		{"hour", 1, "h", true, ""},
		{"day", 2, "d", true, ""},
		{"month", 3, "mo", true, ""},
		{"year", 4, "y", true, ""},
		{"invalid", 5, "xx", false, "unknown unit"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := addTimeSpan(c.len, c.unit)
			if c.wantOk {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), c.wantMsg)
			}
		})
	}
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
		needInsert, needUpdate, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{}, 10, "d")
		assert.Error(t, err)
		assert.False(t, needInsert)
		assert.False(t, needUpdate)
	})

	t.Run("insert needed", func(t *testing.T) {
		v1 := vector.NewVec(types.T_uint64.ToType())
		v2 := vector.NewVec(types.T_varchar.ToType())
		// no data in vectors
		needInsert, needUpdate, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{v1, v2}, 10, "d")
		assert.NoError(t, err)
		assert.True(t, needInsert)
		assert.False(t, needUpdate)
	})

	t.Run("update needed", func(t *testing.T) {
		v1 := vector.NewVec(types.T_uint64.ToType())
		_ = vector.AppendFixed(v1, uint64(5), false, mp)
		v2 := vector.NewVec(types.T_varchar.ToType())
		_ = vector.AppendBytes(v2, []byte("d"), false, mp)
		needInsert, needUpdate, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{v1, v2}, 10, "d")
		assert.NoError(t, err)
		assert.False(t, needInsert)
		assert.True(t, needUpdate)
	})

	t.Run("no update needed", func(t *testing.T) {
		v1 := vector.NewVec(types.T_uint64.ToType())
		_ = vector.AppendFixed(v1, uint64(20), false, mp)
		v2 := vector.NewVec(types.T_varchar.ToType())
		_ = vector.AppendBytes(v2, []byte("d"), false, mp)
		needInsert, needUpdate, err := CheckSysMoCatalogPitrResult(ctx, []*vector.Vector{v1, v2}, 10, "d")
		assert.NoError(t, err)
		assert.False(t, needInsert)
		assert.False(t, needUpdate)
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
		if got := isValidFrequency(c.in); got != c.ok {
			t.Fatalf("isValidFrequency(%q)=%v, want %v", c.in, got, c.ok)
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
		if got := transformIntoHours(c.in); got != c.hours {
			t.Fatalf("transformIntoHours(%q)=%d, want %d", c.in, got, c.hours)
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

func Test_toHours(t *testing.T) {
	cases := []struct {
		val  int64
		unit string
		want int64
	}{
		{1, "h", 1},
		{2, "d", 48},
		{1, "mo", 24 * 30},
		{1, "y", 24 * 365},
		{5, "unknown", 5},
	}
	for _, c := range cases {
		if got := toHours(c.val, c.unit); got != c.want {
			t.Fatalf("toHours(%d,%q)=%d, want %d", c.val, c.unit, got, c.want)
		}
	}
}

func TestPitrGranularitySqlEscapesStringLiterals(t *testing.T) {
	dbWithAccount := getPitrDatabaseGranularitySql("db'name", 7, true)
	require.Contains(t, dbWithAccount, "lower(database_name) = 'db''name'")
	require.Contains(t, dbWithAccount, "account_id = 7")

	dbWithoutAccount := getPitrDatabaseGranularitySql("db\\name", 7, false)
	require.Contains(t, dbWithoutAccount, "lower(database_name) = 'db\\\\name'")
	require.NotContains(t, dbWithoutAccount, "account_id")

	tbl := getPitrTableGranularitySql("db'name", "tbl\\name", 9)
	require.Contains(t, tbl, "lower(database_name)='db''name'")
	require.Contains(t, tbl, "lower(table_name)='tbl\\\\name'")
	require.Contains(t, tbl, "account_id = 9")
}

// TestDropDatabase_SnapshotAdvance verifies that DropDatabase safely advances
// the workspace snapshot after acquiring the exclusive lock. This prevents a
// concurrent CLONE from leaving orphan records and keeps transaction-local
// tombstones valid at the new snapshot.
func TestDropDatabase_SnapshotAdvance(t *testing.T) {
	dropDbDef := &plan2.DropDatabase{
		IfExists: false,
		Database: "test_db",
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

	// Test 1: Pessimistic + RC advances the workspace with HLC Now and keeps
	// the advanced snapshot after DropDatabase returns.
	t.Run("advance_rc_workspace", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()
		ctx := defines.AttachAccountId(context.Background(), sysAccountId)
		proc.Ctx = ctx
		proc.ReplaceTopCtx(ctx)

		// Use a real TxnMeta so the workspace can simulate snapshot advancement.
		txnMeta := txn.TxnMeta{
			Mode:       txn.TxnMode_Pessimistic,
			Isolation:  txn.TxnIsolation_RC,
			SnapshotTS: origSnapshotTS,
		}

		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOp.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		var advancedSnapshotTS timestamp.Timestamp
		ws := &Ws{advanceSnapshot: func(_ context.Context, ts timestamp.Timestamp) error {
			assert.True(t, origSnapshotTS.Less(ts),
				"AdvanceSnapshot should be called with HLC Now > origSnapshotTS")
			txnMeta.SnapshotTS = ts
			advancedSnapshotTS = ts
			return nil
		}}
		txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()
		txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
		txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
		txnOp.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()
		txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOp.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
		txnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		proc.Base.TxnOperator = txnOp

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
		// Return non-numeric string to skip CCPR check (strconv.ParseUint will fail)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid").AnyTimes()
		// Relations returns an error to stop execution after the snapshot advance.
		mockDb.EXPECT().Relations(gomock.Any()).DoAndReturn(
			func(_ context.Context) ([]string, error) {
				assert.Equal(t, advancedSnapshotTS, txnMeta.SnapshotTS,
					"Relations must run while DropDatabase is using the advanced SnapshotTS")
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
		// DropDatabase errors at Relations(), after the snapshot behavior has
		// already been observed.
		assert.Error(t, err)
		assert.Equal(t, advancedSnapshotTS, txnMeta.SnapshotTS,
			"SnapshotTS must remain advanced after DropDatabase returns")
	})

	// Test 2: non-RC transactions must not advance the workspace snapshot.
	t.Run("skip_advance_for_non_rc", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()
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
		txnOp.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()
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
	proc.Base.SessionInfo.Buf = buffer.New()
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
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnMeta := txn.TxnMeta{}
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
	mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid").AnyTimes()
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

	c := NewCompile("test", "test", "drop database acc_test02", "", "", eng, proc, nil, false, nil, time.Now())
	require.ErrorIs(t, s.DropDatabase(c), deleteStopErr)
}

func TestDropDatabaseSkipsForeignKeyCleanupWhenIgnored(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	ctx = context.WithValue(ctx, defines.IgnoreForeignKey{}, true)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnMeta := txn.TxnMeta{}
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
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnMeta := txn.TxnMeta{}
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
	mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid").AnyTimes()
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

func TestRemoveFkeysRelationshipsSkipsDeletedChildTableIds(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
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
	proc.Base.SessionInfo.Buf = buffer.New()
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

func TestDropTableSingleChecksQueryPublicationRestoreGeneration(t *testing.T) {
	const (
		account       = uint32(4)
		oldID         = uint64(101)
		replacementID = uint64(102)
	)
	for _, test := range []struct {
		name          string
		plannedID     uint64
		resolvedID    uint64
		schemaChanged bool
	}{
		{name: "missing relation is not a successful IF EXISTS", resolvedID: 0},
		{name: "replacement visible to planner", plannedID: replacementID, resolvedID: replacementID},
		{name: "replacement visible only at execution", plannedID: oldID, resolvedID: replacementID},
		{name: "schema changed without replacing the table", plannedID: oldID, resolvedID: oldID, schemaChanged: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			const database, table = "published", "orders"
			eng := newStubEngine()
			db := newStubDatabase(database)
			eng.dbs[database] = db
			if test.resolvedID != 0 {
				db.rels[table] = &stubRelation{name: table, tableID: test.resolvedID}
			}
			var expectedVersion *uint32
			if test.schemaChanged {
				currentVersion := uint32(4)
				expectedVersion = &currentVersion
				db.rels[table].tableDef = &plan2.TableDef{TblId: oldID, Version: currentVersion + 1}
			}
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.Buf = buffer.New()
			ctx := defines.WithQueryPublicationRestoreDrop(defines.AttachAccountId(t.Context(), account), account, database, table, oldID, expectedVersion)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			c := NewCompile(database, "test", "drop table if exists orders", "", "", eng, proc, nil, false, nil, time.Now())
			// Drive the production DDL checks independently of the other
			// CN's lock protocol. A substituted table must never be deleted.
			c.disableLock = true
			s := &Scope{}
			qry := &plan2.DropTable{Database: database, Table: table, TableId: test.plannedID, IfExists: true}
			if test.plannedID != 0 {
				qry.TableDef = &plan2.TableDef{Name: table, TblId: test.plannedID}
			}
			err := s.dropTableSingle(c, qry)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
			require.ErrorContains(t, err, "Retry the entire restore")
			require.False(t, c.canRetry(err))
			require.False(t, defines.QueryPublicationRestoreDropState(ctx).Deleted.Load())
			if test.resolvedID != 0 {
				require.Equal(t, test.resolvedID, db.rels[table].GetTableID(ctx))
			}
		})
	}
}

func TestDropTableSingleSkipsMissingFkTables(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnMeta := txn.TxnMeta{}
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
	s := &Scope{}
	err := s.dropTableSingle(c, &plan2.DropTable{
		Database:             catalog.MO_CATALOG,
		Table:                "test_tbl",
		TableId:              1,
		IsView:               true,
		TableDef:             &plan2.TableDef{},
		ForeignTbl:           []uint64{42},
		FkChildTblsReferToMe: []uint64{43},
	})
	require.NoError(t, err)
}

type indexChildAutoIncrement struct {
	incrservice.AutoIncrementService
	err   error
	calls int
}

func (s *indexChildAutoIncrement) Delete(context.Context, uint64, client.TxnOperator) error {
	s.calls++
	return s.err
}

func TestDropIndexChildRelationPreservesCleanupOnFailure(t *testing.T) {
	failure := errors.New("child cleanup failed")
	for _, tc := range []struct {
		name                          string
		lookupErr, incrErr, deleteErr error
	}{
		{name: "lookup", lookupErr: failure},
		{name: "auto increment", incrErr: failure},
		{name: "delete", deleteErr: failure},
		{name: "success"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := &process.Process{Ctx: context.Background(), Base: &process.BaseProcess{}}
			session := &trackingTempTableSession{tables: map[string]string{"db.uk": "hidden", "db.keep": "other"}}
			proc.Session = session
			service := &indexChildAutoIncrement{err: tc.incrErr}
			rt := moruntime.ServiceRuntime(proc.GetService())
			old, exists := rt.GetGlobalVariables(moruntime.AutoIncrementService)
			incrservice.SetAutoIncrementServiceByID(proc.GetService(), service)
			defer func() {
				if exists {
					rt.SetGlobalVariables(moruntime.AutoIncrementService, old)
				} else {
					rt.CompareAndDeleteGlobalVariables(moruntime.AutoIncrementService, service)
				}
			}()
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			db.EXPECT().Relation(gomock.Any(), "hidden", gomock.Any()).Return(rel, tc.lookupErr)
			if tc.lookupErr == nil {
				rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77))
				rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan2.TableDef{Cols: []*plan2.ColDef{{Typ: plan2.Type{AutoIncr: true}}}})
				if tc.incrErr == nil {
					db.EXPECT().Delete(gomock.Any(), "hidden").Return(tc.deleteErr)
				}
			}
			c := &Compile{proc: proc}
			err := c.dropIndexChildRelation(db, "hidden")
			if tc.lookupErr != nil || tc.incrErr != nil || tc.deleteErr != nil {
				require.ErrorIs(t, err, failure)
			} else {
				require.NoError(t, err)
			}
			real, ok := session.GetTempTable("db", "uk")
			require.True(t, ok)
			require.Equal(t, "hidden", real)
			require.Equal(t, "other", session.tables["db.keep"])
			if tc.lookupErr != nil {
				require.Zero(t, service.calls)
			} else {
				require.Equal(t, 1, service.calls)
			}
		})
	}
}

func TestDropIndexParentAdmission(t *testing.T) {
	failure := errors.New("parent admission failed")
	schemaRead := errors.New("admitted before schema read")
	retry := moerr.NewTxnNeedRetryNoCtx()
	defChanged := moerr.NewTxnNeedRetryWithDefChangedNoCtx()
	for _, tc := range []struct {
		name                    string
		optimistic              bool
		metadataErr, storageErr error
	}{
		{name: "admitted"},
		{name: "metadata retry", metadataErr: retry},
		{name: "metadata definition retry", metadataErr: defChanged},
		{name: "metadata failure", metadataErr: failure},
		{name: "storage retry", storageErr: retry},
		{name: "storage definition retry", storageErr: defChanged},
		{name: "storage failure", storageErr: failure},
		{name: "optimistic", optimistic: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			mode := txn.TxnMode_Pessimistic
			if tc.optimistic {
				mode = txn.TxnMode_Optimistic
			}
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: mode}).AnyTimes()
			proc := &process.Process{Ctx: context.Background(), Base: &process.BaseProcess{TxnOperator: txnOp}}
			proc.Session = &trackingTempTableSession{tables: map[string]string{"qualified.alias": "real"}}
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			eng.EXPECT().Database(gomock.Any(), "qualified", txnOp).Return(db, nil)
			db.EXPECT().Relation(gomock.Any(), "real", nil).Return(rel, nil)
			var calls []string
			stubs := gostub.Stub(&lockMoDatabase, func(_ *Compile, name string, mode lock.LockMode) error {
				require.Equal(t, "qualified", name)
				require.Equal(t, lock.LockMode_Shared, mode)
				calls = append(calls, "database")
				return nil
			})
			defer stubs.Reset()
			stubs.Stub(&lockMoTable, func(_ *Compile, dbname, name string, mode lock.LockMode) error {
				require.Equal(t, "qualified", dbname)
				require.Equal(t, "real", name)
				require.Equal(t, lock.LockMode_Exclusive, mode)
				calls = append(calls, "metadata")
				return tc.metadataErr
			})
			stubs.Stub(&lockTable, func(_ context.Context, _ engine.Engine, _ *process.Process, r engine.Relation, dbname string, changed bool) error {
				require.Same(t, rel, r)
				require.Equal(t, "qualified", dbname)
				require.True(t, changed)
				calls = append(calls, "storage")
				return tc.storageErr
			})
			admitted := tc.metadataErr == nil && tc.storageErr == nil
			if admitted || tc.optimistic {
				rel.EXPECT().GetTableDef(gomock.Any()).DoAndReturn(func(context.Context) *plan2.TableDef { calls = append(calls, "schema"); return &plan2.TableDef{} })
				rel.EXPECT().TableDefs(gomock.Any()).Return(nil, schemaRead)
			}
			s := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{Definition: &plan2.DataDefinition_DropIndex{DropIndex: &plan2.DropIndex{Database: "qualified", Table: "alias", IndexName: "uk"}}}}}}
			err := s.DropIndex(&Compile{proc: proc, e: eng, db: "different"})
			want := []string{"database"}
			if !tc.optimistic {
				want = append(want, "metadata")
				if tc.metadataErr == nil {
					want = append(want, "storage")
				}
			}
			if admitted || tc.optimistic {
				want = append(want, "schema")
				require.ErrorIs(t, err, schemaRead)
			} else if tc.metadataErr == failure || tc.storageErr == failure {
				require.ErrorIs(t, err, failure)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
			}
			require.Equal(t, want, calls)
		})
	}
}

func TestSequenceTypeChange(t *testing.T) {
	proc := testutil.NewProcess(t)
	// The full signed domain intersects SMALLINT UNSIGNED at [0, 65535].
	// The stored value must fit exactly even when the bounds can be clipped.
	prev := &function.SequenceMetadata{
		ValueType: types.T_int64.ToType(),
		Last:      int64(65534), Min: int64(math.MinInt64), Max: int64(math.MaxInt64),
		Increment: 1, Called: true,
	}
	typ := types.T_uint16.ToType()
	bat, err := makeSequenceBatch(proc, typ, sequenceOptions{}, prev)
	require.NoError(t, err)
	defer bat.Clean(proc.Mp())
	for i, want := range []any{uint16(65535), uint16(0), uint16(65535), uint16(65534), int64(1), false, false} {
		require.Equal(t, want, vector.GetAny(bat.Vecs[i], 0, false), "column %d", i)
	}
	for _, last := range []int64{-1, 65536} {
		prev.Last = last
		_, err := makeSequenceBatch(proc, typ, sequenceOptions{}, prev)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	}
}

func TestSequenceLiteralLimits(t *testing.T) {
	proc := testutil.NewProcess(t)
	// The parser stores the sign separately. Both of these magnitudes exceed MaxInt64.
	opts := sequenceOptions{
		increment: &tree.IncrementByOption{Minus: true, Num: uint64(1) << 63},
		start:     &tree.StartWithOption{Num: uint64(math.MaxUint64)},
	}
	typ := types.T_uint64.ToType()
	bat, err := makeSequenceBatch(proc, typ, opts, nil)
	require.NoError(t, err)
	defer bat.Clean(proc.Mp())
	require.Equal(t, uint64(math.MaxUint64), vector.GetAny(bat.Vecs[0], 0, false))
	require.Equal(t, int64(math.MinInt64), vector.GetAny(bat.Vecs[4], 0, false))

	opts.increment.Minus = false
	_, err = makeSequenceBatch(proc, typ, opts, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	opts.increment = nil
	opts.start.Minus = true
	_, err = makeSequenceBatch(proc, typ, opts, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
}

func TestAlterTemporaryTableRejectsStaleAlias(t *testing.T) {
	for _, tc := range []struct {
		name  string
		alias string
		code  uint16
	}{
		{"missing", "", moerr.ErrNoSuchTable},
		{"recreated", "physical_t", moerr.ErrTxnNeedRetryWithDefChanged},
	} {
		for _, copyTable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/copy=%v", tc.name, copyTable), func(t *testing.T) {
				eng := newStubEngine()
				db := newStubDatabase("test")
				db.rels["t"] = newStubRelation("t")
				db.rels["physical_t"] = &stubRelation{name: "physical_t", tableID: 2}
				eng.dbs["test"] = db
				proc := testutil.NewProcess(t)
				proc.Ctx = defines.AttachAccountId(proc.Ctx, 0)
				c := NewCompile("test", "test", "alter table t add column v int", "", "", eng, proc, nil, false, nil, time.Now())
				defer c.Release()
				session := &trackingTempTableSession{tables: make(map[string]string)}
				if tc.alias != "" {
					session.AddTempTable("test", "t", tc.alias)
				}
				c.proc.Session = session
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
				require.True(t, moerr.IsMoErrCode(err, tc.code), "%v", err)
				require.Equal(t, "t", s.Plan.GetDdl().GetAlterTable().TableDef.Name)
				require.Contains(t, db.rels, "t")
				require.Contains(t, db.rels, "physical_t")
				name, exists := session.GetTempTable("test", "t")
				require.Equal(t, tc.alias != "", exists)
				require.Equal(t, tc.alias, name)
			})
		}
	}
}

func TestAlterTemporaryTableRenameExecution(t *testing.T) {
	proc := testutil.NewProcess(t)
	c := NewCompile("test", "test", "alter table t rename to dest", "", "", nil, proc, nil, false, nil, time.Now())
	defer c.Release()
	_, err := resolveAlterTemporaryTable(c, "test", &plan2.TableDef{Name: "t"})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
	c.proc.Session = &trackingTempTableSession{tables: map[string]string{"test.t": "physical_t", "test.dest": "physical_dest"}}
	name, err := alterTemporaryRenameTarget(c, "test", "t", "physical_t", "t")
	require.NoError(t, err)
	require.Equal(t, "physical_t", name)
	_, err = alterTemporaryRenameTarget(c, "test", "t", "physical_t", "dest")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTableAlreadyExists), "%v", err)
	require.Error(t, renameTemporaryTableAlias(c, "test", "t", "new_dest", "physical_new_dest"))

	cleanup := newAlterCopyAutoIncrementCleanup(c)
	published := false
	cleanup.publishTempRename = func() error {
		published = true
		return nil
	}
	err = moerr.NewInternalErrorNoCtx("failed statement")
	cleanup.finish(&err)
	require.False(t, published)
	err = nil
	cleanup.finish(&err)
	require.NoError(t, err)
	require.True(t, published)
}

type recordingInternalSQLExecutor struct {
	mocker      func(string) (executor.Result, error)
	execWithCtx func(context.Context, string, executor.Options) (executor.Result, error)
	contexts    []context.Context
	sqls        []string
}

func (e *recordingInternalSQLExecutor) Exec(
	ctx context.Context,
	sql string,
	opts executor.Options,
) (executor.Result, error) {
	e.contexts = append(e.contexts, ctx)
	e.sqls = append(e.sqls, sql)
	if e.execWithCtx != nil {
		return e.execWithCtx(ctx, sql, opts)
	}
	return e.mocker(sql)
}

func (e *recordingInternalSQLExecutor) ExecTxn(
	context.Context,
	func(executor.TxnExecutor) error,
	executor.Options,
) error {
	return nil
}

type sessionIDTempTableSession struct {
	*trackingTempTableSession
	sessID uuid.UUID
}

func (s *sessionIDTempTableSession) GetSessId() uuid.UUID {
	return s.sessID
}

type truncateStubRelation struct {
	*stubRelation
	extra *api.SchemaExtra
}

func (r *truncateStubRelation) GetExtraInfo() *api.SchemaExtra {
	return r.extra
}

type truncateStubDatabase struct {
	*stubDatabase
	extraRels  map[string]*truncateStubRelation
	deleteHook func(string) error
}

func (db *truncateStubDatabase) Relation(ctx context.Context, name string, op any) (engine.Relation, error) {
	if rel, ok := db.extraRels[name]; ok {
		return rel, nil
	}
	return db.stubDatabase.Relation(ctx, name, op)
}

func (db *truncateStubDatabase) Delete(ctx context.Context, name string) error {
	if db.deleteHook != nil {
		if err := db.deleteHook(name); err != nil {
			return err
		}
	}
	delete(db.extraRels, name)
	return db.stubDatabase.Delete(ctx, name)
}

func (db *truncateStubDatabase) IsSubscription(context.Context) bool {
	return false
}

type truncateStubEngine struct {
	*stubEngine
	extraDBs map[string]*truncateStubDatabase
}

func (e *truncateStubEngine) Database(ctx context.Context, name string, op client.TxnOperator) (engine.Database, error) {
	if db, ok := e.extraDBs[name]; ok {
		return db, nil
	}
	return e.stubEngine.Database(ctx, name, op)
}

func newTempTableDefForTruncateTest(name string, tableID uint64, withIndex bool) *plan2.TableDef {
	def := &plan2.TableDef{
		TblId:     tableID,
		LogicalId: tableID,
		Name:      name,
		DbName:    "test",
		TableType: catalog.SystemTemporaryTable,
		Cols: []*plan2.ColDef{
			{
				ColId:      1,
				Name:       "a",
				OriginName: "a",
				Typ:        plan2.Type{Id: int32(types.T_int32), Width: 32},
				Default:    &plan2.Default{NullAbility: true},
			},
		},
	}
	if withIndex {
		def.Indexes = []*plan2.IndexDef{
			{
				IndexName:      "idx_a",
				Parts:          []string{"a"},
				TableExist:     true,
				IndexTableName: "__mo_index_secondary_tmp",
			},
		}
	}
	return def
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
			tempTables:   map[string]string{"test.t": "physical_t"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			db := &truncateStubDatabase{
				stubDatabase: newStubDatabase("test"),
				extraRels: map[string]*truncateStubRelation{
					tt.relationName: {
						stubRelation: &stubRelation{
							name:     tt.relationName,
							tableID:  tt.relationID,
							tableDef: newTempTableDefForTruncateTest(tt.relationName, tt.relationID, false),
						},
					},
				},
			}
			eng := &truncateStubEngine{
				stubEngine: newStubEngine(),
				extraDBs:   map[string]*truncateStubDatabase{"test": db},
			}

			proc := testutil.NewProcess(t)
			proc.Ctx = defines.AttachAccountId(proc.Ctx, 0)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
			txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
			proc.Base.TxnOperator = txnOp
			proc.Session = &trackingTempTableSession{tables: tt.tempTables}
			internalExecutor := &recordingInternalSQLExecutor{mocker: func(sql string) (executor.Result, error) {
				return executor.Result{}, fmt.Errorf("unexpected internal SQL for stale plan: %s", sql)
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

			cplan := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_TRUNCATE_TABLE,
				Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
					Database: "test",
					Table:    "t",
					TableId:  tt.plannedID,
				}},
			}}}
			c.pn = cplan
			s := &Scope{Plan: cplan}
			err := s.TruncateTable(c)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			require.Contains(t, db.extraRels, tt.relationName)
		})
	}
}

func TestTruncateTemporaryTableRebuildsTemporaryRelation(t *testing.T) {
	setup := func(t *testing.T, withIndex bool, nilProcCtx bool, mocker func(sql string, db *truncateStubDatabase, session *trackingTempTableSession) (executor.Result, error)) (
		*Scope, *Compile, *truncateStubDatabase, *trackingTempTableSession, *recordingInternalSQLExecutor, context.Context, *plan2.TableDef,
	) {
		t.Helper()
		origDef := newTempTableDefForTruncateTest("physical_t", 1, withIndex)
		db := &truncateStubDatabase{
			stubDatabase: newStubDatabase("test"),
			extraRels: map[string]*truncateStubRelation{
				"physical_t": {
					stubRelation: &stubRelation{
						name:     "physical_t",
						tableID:  1,
						tableDef: origDef,
					},
				},
			},
		}
		eng := &truncateStubEngine{
			stubEngine: newStubEngine(),
			extraDBs:   map[string]*truncateStubDatabase{"test": db},
		}

		proc := testutil.NewProcess(t)
		topCtx := defines.AttachAccountId(context.Background(), 0)
		proc.ReplaceTopCtx(topCtx)
		var originalCtx context.Context
		if !nilProcCtx {
			originalCtx = topCtx
			proc.Ctx = originalCtx
		} else {
			proc.Ctx = nil
		}
		session := &trackingTempTableSession{tables: map[string]string{"test.t": "physical_t"}}
		proc.Session = session

		internalExecutor := &recordingInternalSQLExecutor{mocker: func(sql string) (executor.Result, error) {
			return mocker(sql, db, session)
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

		cplan := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			DdlType: plan2.DataDefinition_TRUNCATE_TABLE,
			Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
				Database: "test",
				Table:    "t",
				TableId:  1,
			}},
		}}}
		c := NewCompile("test", "test", "truncate table t", "", "", eng, proc, nil, false, nil, time.Now())
		c.pn = cplan
		t.Cleanup(c.Release)
		return &Scope{Plan: cplan}, c, db, session, internalExecutor, originalCtx, origDef
	}

	t.Run("rebuilds_temporary_table_and_preserves_cached_def", func(t *testing.T) {
		s, c, db, session, internalExecutor, originalCtx, origDef := setup(t, false, false, func(sql string, db *truncateStubDatabase, session *trackingTempTableSession) (executor.Result, error) {
			switch {
			case sql == "drop temporary table `test`.`t`":
				delete(db.extraRels, "physical_t")
				session.RemoveTempTable("test", "t")
				return executor.Result{}, nil
			case strings.HasPrefix(sql, "CREATE TEMPORARY TABLE `t`"):
				session.AddTempTable("test", "t", "physical_t_replacement")
				db.extraRels["physical_t_replacement"] = &truncateStubRelation{
					stubRelation: &stubRelation{
						name:     "physical_t_replacement",
						tableID:  2,
						tableDef: newTempTableDefForTruncateTest("physical_t_replacement", 2, false),
					},
				}
				return executor.Result{}, nil
			default:
				return executor.Result{}, fmt.Errorf("unexpected internal SQL: %s", sql)
			}
		})

		require.NoError(t, s.TruncateTable(c))
		require.Equal(t, originalCtx, c.proc.Ctx)
		require.Len(t, internalExecutor.sqls, 2)
		require.Equal(t, "drop temporary table `test`.`t`", internalExecutor.sqls[0])
		require.True(t, strings.HasPrefix(internalExecutor.sqls[1], "CREATE TEMPORARY TABLE `t`"), internalExecutor.sqls[1])
		for _, ctx := range internalExecutor.contexts {
			require.Same(t, session, getInternalExecutorSession(ctx))
		}
		require.NotContains(t, db.extraRels, "physical_t")
		require.Contains(t, db.extraRels, "physical_t_replacement")
		physical, ok := session.GetTempTable("test", "t")
		require.True(t, ok)
		require.Equal(t, "physical_t_replacement", physical)
		require.Equal(t, "physical_t", origDef.Name, "catalog TableDef Name must not be mutated")
		require.False(t, origDef.IsTemporary, "catalog TableDef IsTemporary must not be mutated")
	})

	t.Run("nil_proc_ctx_uses_top_context_and_preserves_invisible_index", func(t *testing.T) {
		var procForMem *process.Process
		s, c, _, session, internalExecutor, originalCtx, _ := setup(t, true, true, func(sql string, db *truncateStubDatabase, session *trackingTempTableSession) (executor.Result, error) {
			switch {
			case strings.Contains(sql, "mo_indexes"):
				result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, procForMem.Mp())
				result.NewBatchWithRowCount(1)
				require.NoError(t, executor.AppendStringRows(result, 0, []string{"idx_a"}))
				return result.GetResult(), nil
			case sql == "drop temporary table `test`.`t`":
				delete(db.extraRels, "physical_t")
				session.RemoveTempTable("test", "t")
				return executor.Result{}, nil
			case strings.HasPrefix(sql, "CREATE TEMPORARY TABLE `t`"):
				require.Contains(t, sql, "INVISIBLE")
				session.AddTempTable("test", "t", "physical_t_replacement")
				db.extraRels["physical_t_replacement"] = &truncateStubRelation{
					stubRelation: &stubRelation{
						name:     "physical_t_replacement",
						tableID:  2,
						tableDef: newTempTableDefForTruncateTest("physical_t_replacement", 2, true),
					},
				}
				return executor.Result{}, nil
			default:
				return executor.Result{}, fmt.Errorf("unexpected internal SQL: %s", sql)
			}
		})
		procForMem = c.proc

		require.NoError(t, s.TruncateTable(c))
		require.Equal(t, originalCtx, c.proc.Ctx)
		require.Len(t, internalExecutor.sqls, 3)
		for _, ctx := range internalExecutor.contexts {
			require.Same(t, session, getInternalExecutorSession(ctx))
		}
		physical, ok := session.GetTempTable("test", "t")
		require.True(t, ok)
		require.Equal(t, "physical_t_replacement", physical)
	})

	t.Run("drop_failure_before_alias_removal_preserves_temp_alias", func(t *testing.T) {
		dropErr := errors.New("injected pre-drop failure")
		s, c, _, session, internalExecutor, originalCtx, _ := setup(t, false, false, func(sql string, _ *truncateStubDatabase, _ *trackingTempTableSession) (executor.Result, error) {
			if sql == "drop temporary table `test`.`t`" {
				return executor.Result{}, dropErr
			}
			return executor.Result{}, fmt.Errorf("unexpected internal SQL: %s", sql)
		})

		err := s.TruncateTable(c)
		require.ErrorIs(t, err, dropErr)
		require.Equal(t, originalCtx, c.proc.Ctx)
		require.Len(t, internalExecutor.sqls, 1)
		physical, ok := session.GetTempTable("test", "t")
		require.True(t, ok)
		require.Equal(t, "physical_t", physical)
	})

	t.Run("drop_failure_after_alias_removal_restores_temp_alias", func(t *testing.T) {
		dropCleanupErr := errors.New("injected mid-drop index cleanup failure")
		s, c, _, session, internalExecutor, originalCtx, _ := setup(t, true, false, func(sql string, db *truncateStubDatabase, session *trackingTempTableSession) (executor.Result, error) {
			switch {
			case strings.Contains(sql, "mo_indexes"):
				return executor.Result{}, nil
			case sql == "drop temporary table `test`.`t`":
				delete(db.extraRels, "physical_t")
				session.RemoveTempTable("test", "t")
				return executor.Result{}, dropCleanupErr
			default:
				return executor.Result{}, fmt.Errorf("unexpected internal SQL: %s", sql)
			}
		})

		err := s.TruncateTable(c)
		require.ErrorIs(t, err, dropCleanupErr)
		require.Equal(t, originalCtx, c.proc.Ctx)
		require.Len(t, internalExecutor.sqls, 2)
		physical, ok := session.GetTempTable("test", "t")
		require.True(t, ok, "session temp alias must be restored when DROP fails after alias removal")
		require.Equal(t, "physical_t", physical)
	})

	t.Run("create_failure_restores_temp_alias", func(t *testing.T) {
		createErr := errors.New("injected create failure")
		s, c, _, session, _, originalCtx, _ := setup(t, false, false, func(sql string, db *truncateStubDatabase, session *trackingTempTableSession) (executor.Result, error) {
			if sql == "drop temporary table `test`.`t`" {
				delete(db.extraRels, "physical_t")
				session.RemoveTempTable("test", "t")
				return executor.Result{}, nil
			}
			return executor.Result{}, createErr
		})

		err := s.TruncateTable(c)
		require.ErrorIs(t, err, createErr)
		require.Equal(t, originalCtx, c.proc.Ctx)
		physical, ok := session.GetTempTable("test", "t")
		require.True(t, ok, "session temp alias must be restored when internal CREATE fails")
		require.Equal(t, "physical_t", physical)
	})

	t.Run("missing_recreated_alias_retries_and_restores_temp_alias", func(t *testing.T) {
		s, c, _, session, _, originalCtx, _ := setup(t, false, false, func(sql string, db *truncateStubDatabase, session *trackingTempTableSession) (executor.Result, error) {
			if sql == "drop temporary table `test`.`t`" {
				delete(db.extraRels, "physical_t")
				session.RemoveTempTable("test", "t")
				return executor.Result{}, nil
			}
			// Simulate CREATE returning nil without re-registering the alias.
			return executor.Result{}, nil
		})

		err := s.TruncateTable(c)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		require.Equal(t, originalCtx, c.proc.Ctx)
		physical, ok := session.GetTempTable("test", "t")
		require.True(t, ok)
		require.Equal(t, "physical_t", physical)
	})

	t.Run("post_create_relation_lookup_failure_restores_temp_alias", func(t *testing.T) {
		s, c, _, session, _, originalCtx, _ := setup(t, false, false, func(sql string, db *truncateStubDatabase, session *trackingTempTableSession) (executor.Result, error) {
			if sql == "drop temporary table `test`.`t`" {
				delete(db.extraRels, "physical_t")
				session.RemoveTempTable("test", "t")
				return executor.Result{}, nil
			}
			// Register a replacement alias whose relation cannot be opened.
			session.AddTempTable("test", "t", "physical_t_missing")
			return executor.Result{}, nil
		})

		err := s.TruncateTable(c)
		require.Error(t, err)
		require.Equal(t, originalCtx, c.proc.Ctx)
		physical, ok := session.GetTempTable("test", "t")
		require.True(t, ok)
		require.Equal(t, "physical_t", physical)
	})
}

func TestTruncateTemporaryTableDropMidwayFailureRestoresAlias(t *testing.T) {
	tests := []struct {
		name        string
		injectedErr error
		checkErr    func(t *testing.T, err error)
	}{
		{
			name:        "non_retryable_index_delete_failure",
			injectedErr: errors.New("injected index delete failure"),
			checkErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "injected index delete failure")
			},
		},
		{
			name:        "retryable_index_delete_failure_preserves_shadow_isolation",
			injectedErr: moerr.NewTxnNeedRetryNoCtx(),
			checkErr: func(t *testing.T, err error) {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			origDef := newTempTableDefForTruncateTest("physical_t", 1, true)
			idxDef := newTempTableDefForTruncateTest("__mo_index_secondary_tmp", 2, false)
			idxDef.TableType = catalog.SystemIndexRel
			permShadowDef := newTempTableDefForTruncateTest("t", 99, false)
			permShadowDef.TableType = catalog.SystemOrdinaryRel

			session := &trackingTempTableSession{tables: map[string]string{"test.t": "physical_t"}}
			aliasRemovedBeforeIndexDelete := false
			db := &truncateStubDatabase{
				stubDatabase: newStubDatabase("test"),
				extraRels: map[string]*truncateStubRelation{
					"physical_t": {
						stubRelation: &stubRelation{name: "physical_t", tableID: 1, tableDef: origDef},
					},
					"__mo_index_secondary_tmp": {
						stubRelation: &stubRelation{name: "__mo_index_secondary_tmp", tableID: 2, tableDef: idxDef},
					},
					"t": {
						stubRelation: &stubRelation{name: "t", tableID: 99, tableDef: permShadowDef},
					},
				},
			}
			db.deleteHook = func(name string) error {
				if name == "__mo_index_secondary_tmp" {
					_, stillPresent := session.GetTempTable("test", "t")
					aliasRemovedBeforeIndexDelete = !stillPresent
					return tt.injectedErr
				}
				return nil
			}
			eng := &truncateStubEngine{
				stubEngine: newStubEngine(),
				extraDBs:   map[string]*truncateStubDatabase{"test": db},
			}

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
			txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
			txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
			txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			txnOp.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()
			txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
			txnOp.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
			txnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()

			proc := testutil.NewProcess(t)
			proc.Ctx = defines.AttachAccountId(context.Background(), 0)
			proc.ReplaceTopCtx(proc.Ctx)
			proc.Base.TxnOperator = txnOp
			proc.Session = session
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
				switch name {
				case "lower_case_table_names":
					return int64(1), nil
				case "foreign_key_checks":
					return int64(1), nil
				case "collation_server":
					return "utf8mb4_bin", nil
				case "sql_mode":
					return "", nil
				default:
					return nil, nil
				}
			})

			realExec := &sqlExecutor{
				addr: "test",
				mp:   proc.Mp(),
				buf:  buffer.New(),
				eng:  eng,
			}
			internalExecutor := &recordingInternalSQLExecutor{
				execWithCtx: func(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
					if strings.HasPrefix(sql, "drop temporary table") {
						txExec := &txnExecutor{
							s:        realExec,
							ctx:      ctx,
							database: "test",
							opts:     opts.WithResolveVariableFunc(proc.GetResolveVariableFunc()),
						}
						return txExec.Exec(sql, opts.StatementOption())
					}
					return executor.Result{}, nil
				},
			}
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

			cplan := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_TRUNCATE_TABLE,
				Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
					Database: "test",
					Table:    "t",
					TableId:  1,
				}},
			}}}
			c := NewCompile("test", "test", "truncate table t", "", "", eng, proc, nil, false, nil, time.Now())
			c.pn = cplan
			defer c.Release()

			err := (&Scope{Plan: cplan}).TruncateTable(c)
			tt.checkErr(t, err)
			require.True(t, aliasRemovedBeforeIndexDelete,
				"real dropTableSingle must remove session alias before dependent index deletion")
			physical, ok := session.GetTempTable("test", "t")
			require.True(t, ok, "Scope.TruncateTable must restore session alias after mid-DROP failure")
			require.Equal(t, "physical_t", physical)
			require.Contains(t, db.extraRels, "t", "permanent shadow table must remain untouched")
		})
	}
}

func TestTruncateTemporaryTablePropagatesProcessSessionID(t *testing.T) {
	newStubsAndTxn := func(t *testing.T, eng engine.Engine, proc *process.Process) (*sqlExecutor, client.TxnOperator, *string, error) {
		t.Helper()
		ctrl := gomock.NewController(t)
		t.Cleanup(ctrl.Finish)

		stubs := gostub.New()
		t.Cleanup(stubs.Reset)
		stubs.Stub(&engine.PlanDefsToExeDefs, func(_ *plan2.TableDef) ([]engine.TableDef, *api.SchemaExtra, error) {
			return nil, &api.SchemaExtra{}, nil
		})
		stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
		stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
		stubs.Stub(&checkIndexInitializable, func(string, string) bool { return false })

		stopErr := errors.New("stop after temp table creation")
		var createdPhysicalName string
		stubs.Stub(&maybeCreateAutoIncrement, func(
			_ context.Context, _ string, _ engine.Database, tableDef *plan2.TableDef, _ client.TxnOperator, _ func() string,
		) error {
			createdPhysicalName = tableDef.Name
			return stopErr
		})

		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
		txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
		txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
		txnOp.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()
		txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOp.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
		txnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()

		s := &sqlExecutor{
			addr: "test",
			mp:   proc.Mp(),
			buf:  buffer.New(),
			eng:  eng,
		}
		return s, txnOp, &createdPhysicalName, stopErr
	}

	resolveVar := func(name string, _, _ bool) (any, error) {
		switch name {
		case "lower_case_table_names":
			return int64(1), nil
		case "foreign_key_checks":
			return int64(1), nil
		case "collation_server":
			return "utf8mb4_bin", nil
		case "sql_mode":
			return "", nil
		default:
			return nil, nil
		}
	}

	t.Run("split_back_session_uses_process_session_id", func(t *testing.T) {
		clientOwnerID := uuid.MustParse("12345678-9abc-def0-1234-56789abcdef0")
		transientBackID := uuid.MustParse("fedcba98-7654-3210-fedc-ba9876543210")
		origPhysical := defines.GenTempTableName(clientOwnerID, "test", "t")

		db := &truncateStubDatabase{
			stubDatabase: newStubDatabase("test"),
			extraRels: map[string]*truncateStubRelation{
				origPhysical: {
					stubRelation: &stubRelation{
						name:     origPhysical,
						tableID:  1,
						tableDef: newTempTableDefForTruncateTest(origPhysical, 1, false),
					},
				},
			},
		}
		eng := &truncateStubEngine{
			stubEngine: newStubEngine(),
			extraDBs:   map[string]*truncateStubDatabase{"test": db},
		}

		proc := testutil.NewProcess(t)
		s, txnOp, createdPhysicalName, stopErr := newStubsAndTxn(t, eng, proc)

		// Mirror bindBackExecSession: proc.Session is a backSession whose own
		// GetSessId() is a transient UUID while proc.Base.SessionInfo.SessionId
		// carries the upstream client's authoritative owner UUID.
		session := &sessionIDTempTableSession{
			trackingTempTableSession: &trackingTempTableSession{
				tables: map[string]string{"test.t": origPhysical},
			},
			sessID: transientBackID,
		}
		proc.Ctx = defines.AttachAccountId(context.Background(), 0)
		proc.ReplaceTopCtx(proc.Ctx)
		proc.Base.TxnOperator = txnOp
		proc.Session = session
		proc.Base.SessionInfo.SessionId = clientOwnerID
		proc.SetResolveVariableFunc(resolveVar)

		internalExecutor := &recordingInternalSQLExecutor{
			execWithCtx: func(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
				if sql == "drop temporary table `test`.`t`" {
					delete(db.extraRels, origPhysical)
					session.RemoveTempTable("test", "t")
					return executor.Result{}, nil
				}
				if strings.HasPrefix(sql, "CREATE TEMPORARY TABLE `t`") {
					txExec := &txnExecutor{
						s:        s,
						ctx:      ctx,
						database: "test",
						opts:     opts.WithResolveVariableFunc(resolveVar),
					}
					return txExec.Exec(sql, opts.StatementOption())
				}
				return executor.Result{}, nil
			},
		}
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

		cplan := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			DdlType: plan2.DataDefinition_TRUNCATE_TABLE,
			Definition: &plan2.DataDefinition_TruncateTable{TruncateTable: &plan2.TruncateTable{
				Database: "test",
				Table:    "t",
				TableId:  1,
			}},
		}}}
		c := NewCompile("test", "test", "truncate table t", "", "", eng, proc, nil, false, nil, time.Now())
		c.pn = cplan
		defer c.Release()

		err := (&Scope{Plan: cplan}).TruncateTable(c)
		require.ErrorIs(t, err, stopErr)
		require.Equal(t, origPhysical, *createdPhysicalName,
			"internal CREATE must use parent process SessionInfo.SessionId, not backSession.GetSessId()")
		require.Contains(t, db.rels, origPhysical)
		// Because CREATE stopped with stopErr, original alias must also be restored.
		restored, ok := session.GetTempTable("test", "t")
		require.True(t, ok)
		require.Equal(t, origPhysical, restored)
	})

	t.Run("session_only_internal_sql_does_not_inherit_session_uuid", func(t *testing.T) {
		transientBackID := uuid.MustParse("fedcba98-7654-3210-fedc-ba9876543210")
		eng := newStubEngine()
		db := newStubDatabase("test")
		eng.dbs["test"] = db

		proc := testutil.NewProcess(t)
		s, txnOp, createdPhysicalName, stopErr := newStubsAndTxn(t, eng, proc)

		rt := moruntime.ServiceRuntime(proc.GetService())
		internalExecutor := &recordingInternalSQLExecutor{mocker: func(string) (executor.Result, error) {
			return executor.Result{}, nil
		}}
		previousExecutor, hadPreviousExecutor := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
		rt.SetGlobalVariables(moruntime.InternalSQLExecutor, internalExecutor)
		t.Cleanup(func() {
			if hadPreviousExecutor {
				rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previousExecutor)
			} else {
				rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, internalExecutor)
			}
		})

		session := &sessionIDTempTableSession{
			trackingTempTableSession: &trackingTempTableSession{tables: make(map[string]string)},
			sessID:                   transientBackID,
		}
		ctx := attachInternalExecutorSession(defines.AttachAccountId(context.Background(), 0), session)
		exec := &txnExecutor{
			s:        s,
			ctx:      ctx,
			database: "test",
			opts: executor.Options{}.
				WithDisableIncrStatement().
				WithTxn(txnOp).
				WithResolveVariableFunc(resolveVar),
		}

		res, err := exec.Exec("CREATE TEMPORARY TABLE t (a INT)", executor.StatementOption{}.WithIgnoreForeignKey().WithIgnorePublish())
		res.Close()
		require.ErrorIs(t, err, stopErr)
		require.Equal(t, defines.GenTempTableName(uuid.Nil, "test", "t"), *createdPhysicalName,
			"unrelated internal SQL attaching only session must keep uuid.Nil lock/session owner")
	})
}

func TestWaitForCDCCommit(t *testing.T) {
	proc := testutil.NewProcess(t)
	client := mock_frontend.NewMockTxnClient(gomock.NewController(t))
	proc.Base.TxnClient = client
	frontier := timestamp.Timestamp{PhysicalTime: 42}
	c := &Compile{proc: proc, e: &testCreateIndexLogtailBarrier{
		acquire: func(context.Context) (timestamp.Timestamp, error) { return frontier, nil },
	}}

	client.EXPECT().WaitLogTailAppliedAt(gomock.Any(), frontier).Return(frontier, nil)
	require.NoError(t, c.waitForCDCCommit())

	client.EXPECT().WaitLogTailAppliedAt(gomock.Any(), frontier).Return(timestamp.Timestamp{}, context.DeadlineExceeded)
	require.ErrorContains(t, c.waitForCDCCommit(), "committed but could not confirm local visibility")
}
