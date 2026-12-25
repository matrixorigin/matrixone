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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

const testOptimizeRecreateAnalyzeMsg = "Table does not support optimize, doing recreate + analyze instead"

func TestTableMaintenancePrivilegeClassificationAndRemap(t *testing.T) {
	t1 := tree.NewTableName("t1", tree.ObjectNamePrefix{SchemaName: "src_db", ExplicitSchema: true}, nil)
	t2 := tree.NewTableName("t2", tree.ObjectNamePrefix{SchemaName: "other_db", ExplicitSchema: true}, nil)

	checkStmt := tree.NewCheckTableStmt(tree.TableNames{t1}, tree.CheckTableOptionQuick)
	optStmt := tree.NewOptimizeTableStmt(tree.BinlogWriteNoWriteToBinlog, tree.TableNames{t1, t2})
	repairStmt := tree.NewRepairTableStmt(tree.BinlogWriteLocal, tree.TableNames{t1}, tree.RepairTableOptionUseFrm)
	checksumStmt := tree.NewChecksumTableStmt(tree.TableNames{t1}, tree.ChecksumTableOptionExtended)

	for _, stmt := range []tree.Statement{checkStmt, checksumStmt} {
		priv := determinePrivilegeSetOfStatement(stmt)
		require.Equal(t, objectTypeTable, priv.objectType())
		require.True(t, priv.canExecInRestricted)
		require.False(t, priv.writeDatabaseAndTableDirectly)
		require.True(t, isTableMaintenanceStmt(stmt))
	}

	for _, stmt := range []tree.Statement{optStmt, repairStmt} {
		priv := determinePrivilegeSetOfStatement(stmt)
		require.Equal(t, objectTypeTable, priv.objectType())
		require.False(t, priv.canExecInRestricted)
		require.True(t, priv.writeDatabaseAndTableDirectly)
		require.NotEmpty(t, priv.writeDatabaseTargets)
		require.True(t, isTableMaintenanceStmt(stmt))
	}
	require.False(t, isTableMaintenanceStmt(&tree.Select{}))

	// Verify remap_db rewrites qualified table schemas on all 4 statement types.
	remap := map[string]string{"src_db": "dst_db"}
	for _, stmt := range []tree.Statement{
		tree.NewCheckTableStmt(tree.TableNames{tree.NewTableName("a", tree.ObjectNamePrefix{SchemaName: "src_db", ExplicitSchema: true}, nil)}),
		tree.NewOptimizeTableStmt(tree.BinlogWriteDefault, tree.TableNames{tree.NewTableName("b", tree.ObjectNamePrefix{SchemaName: "src_db", ExplicitSchema: true}, nil)}),
		tree.NewRepairTableStmt(tree.BinlogWriteDefault, tree.TableNames{tree.NewTableName("c", tree.ObjectNamePrefix{SchemaName: "src_db", ExplicitSchema: true}, nil)}),
		tree.NewChecksumTableStmt(tree.TableNames{tree.NewTableName("d", tree.ObjectNamePrefix{SchemaName: "src_db", ExplicitSchema: true}, nil)}, tree.ChecksumTableOptionNone),
	} {
		applyRemapDb([]tree.Statement{stmt}, remap)
		require.Contains(t, tree.String(stmt, dialect.MYSQL), "dst_db.")
		require.NotContains(t, tree.String(stmt, dialect.MYSQL), "src_db.")
	}
}

func TestTableMaintenanceTargetsAndNoDBError(t *testing.T) {
	ctx := context.Background()
	ses := &Session{
		feSessionImpl: feSessionImpl{
			respr: NewMysqlResp(&internalProtocol{}),
		},
	}

	_, err := resolveTableMaintenanceTargets(ctx, ses, nil)
	require.Error(t, err)

	_, err = resolveTableMaintenanceTargets(ctx, ses, tree.TableNames{nil})
	require.Error(t, err)

	unqualified := tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil)
	_, err = resolveTableMaintenanceTargets(ctx, ses, tree.TableNames{unqualified})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB))

	// Mixed qualified + unqualified with no default DB succeeds and preserves the unqualified target for per-target isolation.
	qualified := tree.NewTableName("t2", tree.ObjectNamePrefix{SchemaName: "other_db", ExplicitSchema: true}, nil)
	mixedTargets, err := resolveTableMaintenanceTargets(ctx, ses, tree.TableNames{qualified, unqualified})
	require.NoError(t, err)
	require.Len(t, mixedTargets, 2)
	require.Equal(t, "other_db.t2", mixedTargets[0].displayName)
	require.Equal(t, "t1", mixedTargets[1].displayName)

	ses.respr.SetStr(DBNAME, "app_db")
	targets, err := resolveTableMaintenanceTargets(ctx, ses, tree.TableNames{unqualified, qualified})
	require.NoError(t, err)
	require.Len(t, targets, 2)
	require.Equal(t, "app_db.t1", targets[0].displayName)
	require.Equal(t, "other_db.t2", targets[1].displayName)

	require.True(t, isMissingMaintenanceTableError(moerr.NewNoSuchTable(ctx, "d", "t")))
	require.True(t, isMissingMaintenanceTableError(moerr.NewBadDB(ctx, "d")))
	require.False(t, isMissingMaintenanceTableError(errors.New("boom")))

	// Missing compiler context returns a clean internal error instead of panicking.
	_, _, _, err = resolveTableMaintenanceTable(ses, ctx, targets[0])
	require.Error(t, err)
	require.Error(t, validateMaintenanceView(ses, &ExecCtx{reqCtx: ctx, ses: ses}, targets[0]))
}

func TestTableMaintenanceUnsupportedQualifiersRejected(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	ses.SetDatabaseName("test_db")

	atTsTbl := tree.NewTableName("t1", tree.ObjectNamePrefix{}, &tree.AtTimeStamp{
		Type:         tree.ATTIMESTAMPSNAPSHOT,
		SnapshotName: "sp1",
		Expr:         tree.NewNumVal("sp1", "sp1", false, tree.P_char),
	})
	icebergTbl := tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil)
	icebergTbl.IcebergRef = tree.NewIcebergNamedRef("main")
	combinedTbl := tree.NewTableName("t1", tree.ObjectNamePrefix{}, atTsTbl.AtTsExpr)
	combinedTbl.IcebergRef = tree.NewIcebergSnapshotRef(tree.NewNumVal("123", "123", false, tree.P_int64))

	for _, tbl := range []*tree.TableName{atTsTbl, icebergTbl, combinedTbl} {
		for _, stmt := range []tree.Statement{
			tree.NewCheckTableStmt(tree.TableNames{tbl}),
			tree.NewOptimizeTableStmt(tree.BinlogWriteDefault, tree.TableNames{tbl}),
			tree.NewRepairTableStmt(tree.BinlogWriteDefault, tree.TableNames{tbl}),
			tree.NewChecksumTableStmt(tree.TableNames{tbl}, tree.ChecksumTableOptionNone),
		} {
			execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, stmt: stmt}
			_, err := execInFrontend(ses, execCtx)
			execCtx.Close()
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "expected ErrNotSupported for %T, got %v", stmt, err)
		}
	}
}

func TestTableMaintenanceStatusHandlers(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	ses.SetDatabaseName("test_db")

	baseDef := &plan.TableDef{Name: "t_base", TableType: catalog.SystemOrdinaryRel}
	viewDef := &plan.TableDef{Name: "v_ok", TableType: catalog.SystemViewRel, ViewSql: &plan.ViewDef{View: "{}"}}
	brokenViewDef := &plan.TableDef{Name: "v_broken", TableType: catalog.SystemViewRel, ViewSql: &plan.ViewDef{View: "{}"}}

	stubAuth := gostub.Stub(&authorizeTableMaintenanceFunc, func(context.Context, *Session, tree.Statement, []tableMaintenanceTarget, bool, bool) error {
		return nil
	})
	defer stubAuth.Reset()

	stubResolve := gostub.Stub(&resolveTableMaintenanceTableFunc, func(_ *Session, ctx context.Context, target tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
		switch target.tblName {
		case "t_base":
			return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t_base"}, baseDef, true, nil
		case "v_ok":
			return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "v_ok"}, viewDef, true, nil
		case "v_broken":
			return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "v_broken"}, brokenViewDef, true, nil
		case "t_local_err":
			return nil, nil, false, errors.New("corrupted table metadata")
		case "t_fatal_err":
			return nil, nil, false, moerr.NewTxnClosed(ctx, nil)
		default:
			return nil, nil, false, nil
		}
	})
	defer stubResolve.Reset()

	stubView := gostub.Stub(&validateMaintenanceViewFunc, func(_ *Session, _ *ExecCtx, target tableMaintenanceTarget) error {
		if target.tblName == "v_broken" {
			return moerr.NewNoSuchTable(context.Background(), "test_db", "dropped_src")
		}
		return nil
	})
	defer stubView.Reset()

	tables := tree.TableNames{
		tree.NewTableName("t_base", tree.ObjectNamePrefix{}, nil),
		tree.NewTableName("t_missing", tree.ObjectNamePrefix{}, nil),
		tree.NewTableName("v_ok", tree.ObjectNamePrefix{}, nil),
		tree.NewTableName("v_broken", tree.ObjectNamePrefix{}, nil),
	}

	t.Run("CHECK TABLE", func(t *testing.T) {
		execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, stmt: tree.NewCheckTableStmt(tables, tree.CheckTableOptionFast)}
		defer execCtx.Close()
		_, err := execInFrontend(ses, execCtx)
		require.NoError(t, err)

		mrs := ses.GetMysqlResultSet()
		require.Equal(t, uint64(4), mrs.GetColumnCount())
		for i, name := range []string{"Table", "Op", "Msg_type", "Msg_text"} {
			col, colErr := mrs.GetColumn(execCtx.reqCtx, uint64(i))
			require.NoError(t, colErr)
			require.Equal(t, name, col.Name())
		}
		require.Equal(t, uint64(6), mrs.GetRowCount())
		require.Equal(t, []any{"test_db.t_base", "check", "status", "OK"}, mrs.Data[0])
		require.Equal(t, []any{"test_db.t_missing", "check", "Error", "Table 'test_db.t_missing' doesn't exist"}, mrs.Data[1])
		require.Equal(t, []any{"test_db.t_missing", "check", "status", "Operation failed"}, mrs.Data[2])
		require.Equal(t, []any{"test_db.v_ok", "check", "status", "OK"}, mrs.Data[3])
		require.Equal(t, "test_db.v_broken", mrs.Data[4][0])
		require.Equal(t, "Error", mrs.Data[4][2])
		require.Contains(t, mrs.Data[4][3].(string), "View 'test_db.v_broken'")
		require.Equal(t, []any{"test_db.v_broken", "check", "error", "Corrupt"}, mrs.Data[5])
	})

	t.Run("OPTIMIZE TABLE emits InnoDB recreate+analyze note followed by status OK", func(t *testing.T) {
		optTables := tree.TableNames{
			tree.NewTableName("t_base", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("t_missing", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("v_ok", tree.ObjectNamePrefix{}, nil),
		}
		execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, stmt: tree.NewOptimizeTableStmt(tree.BinlogWriteLocal, optTables)}
		defer execCtx.Close()
		_, err := execInFrontend(ses, execCtx)
		require.NoError(t, err)

		mrs := ses.GetMysqlResultSet()
		require.Equal(t, uint64(6), mrs.GetRowCount())
		require.Equal(t, []any{"test_db.t_base", "optimize", "note", testOptimizeRecreateAnalyzeMsg}, mrs.Data[0])
		require.Equal(t, []any{"test_db.t_base", "optimize", "status", "OK"}, mrs.Data[1])
		require.Equal(t, []any{"test_db.t_missing", "optimize", "Error", "Table 'test_db.t_missing' doesn't exist"}, mrs.Data[2])
		require.Equal(t, []any{"test_db.t_missing", "optimize", "status", "Operation failed"}, mrs.Data[3])
		require.Equal(t, []any{"test_db.v_ok", "optimize", "Error", "'test_db.v_ok' is not BASE TABLE"}, mrs.Data[4])
		require.Equal(t, []any{"test_db.v_ok", "optimize", "status", "Operation failed"}, mrs.Data[5])
	})

	t.Run("REPAIR TABLE", func(t *testing.T) {
		repTables := tree.TableNames{
			tree.NewTableName("t_base", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("t_missing", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("v_ok", tree.ObjectNamePrefix{}, nil),
		}
		execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, stmt: tree.NewRepairTableStmt(tree.BinlogWriteNoWriteToBinlog, repTables, tree.RepairTableOptionQuick, tree.RepairTableOptionUseFrm)}
		defer execCtx.Close()
		_, err := execInFrontend(ses, execCtx)
		require.NoError(t, err)

		mrs := ses.GetMysqlResultSet()
		require.Equal(t, uint64(5), mrs.GetRowCount())
		require.Equal(t, []any{"test_db.t_base", "repair", "note", repairUnsupportedEngineMsg}, mrs.Data[0])
		require.Equal(t, []any{"test_db.t_missing", "repair", "Error", "Table 'test_db.t_missing' doesn't exist"}, mrs.Data[1])
		require.Equal(t, []any{"test_db.t_missing", "repair", "status", "Operation failed"}, mrs.Data[2])
		require.Equal(t, []any{"test_db.v_ok", "repair", "Error", "'test_db.v_ok' is not BASE TABLE"}, mrs.Data[3])
		require.Equal(t, []any{"test_db.v_ok", "repair", "status", "Operation failed"}, mrs.Data[4])
	})

	t.Run("mixed no-default-db isolates unqualified target while processing qualified targets", func(t *testing.T) {
		noDBSes := newTestSession(t, ctrl)
		noDBSes.SetDatabaseName("")
		mixedTables := tree.TableNames{
			tree.NewTableName("t_base", tree.ObjectNamePrefix{SchemaName: "db1", ExplicitSchema: true}, nil),
			tree.NewTableName("unresolved", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("t_base", tree.ObjectNamePrefix{SchemaName: "db2", ExplicitSchema: true}, nil),
		}

		execCtx := &ExecCtx{reqCtx: context.Background(), ses: noDBSes, stmt: tree.NewCheckTableStmt(mixedTables)}
		defer execCtx.Close()
		_, err := execInFrontend(noDBSes, execCtx)
		require.NoError(t, err)
		mrs := noDBSes.GetMysqlResultSet()
		require.Equal(t, [][]any{
			{"db1.t_base", "check", "status", "OK"},
			{"unresolved", "check", "Error", "No database selected"},
			{"unresolved", "check", "status", "Operation failed"},
			{"db2.t_base", "check", "status", "OK"},
		}, mrs.Data)
	})

	t.Run("recoverable table-local error isolated while fatal txn/cancel errors abort", func(t *testing.T) {
		localTables := tree.TableNames{
			tree.NewTableName("t_local_err", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("t_base", tree.ObjectNamePrefix{}, nil),
		}
		execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, stmt: tree.NewCheckTableStmt(localTables)}
		_, err := execInFrontend(ses, execCtx)
		execCtx.Close()
		require.NoError(t, err)
		require.Equal(t, [][]any{
			{"test_db.t_local_err", "check", "Error", "corrupted table metadata"},
			{"test_db.t_local_err", "check", "status", "Operation failed"},
			{"test_db.t_base", "check", "status", "OK"},
		}, ses.GetMysqlResultSet().Data)

		fatalCtx := &ExecCtx{
			reqCtx: context.Background(),
			ses:    ses,
			stmt:   tree.NewCheckTableStmt(tree.TableNames{tree.NewTableName("t_fatal_err", tree.ObjectNamePrefix{}, nil)}),
		}
		_, err = execInFrontend(ses, fatalCtx)
		fatalCtx.Close()
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		cancelExec := &ExecCtx{
			reqCtx: canceledCtx,
			ses:    ses,
			stmt:   tree.NewCheckTableStmt(tree.TableNames{tree.NewTableName("t_local_err", tree.ObjectNamePrefix{}, nil)}),
		}
		_, err = execInFrontend(ses, cancelExec)
		cancelExec.Close()
		require.Error(t, err)
	})

	t.Run("authorization failure blocks before resolution", func(t *testing.T) {
		resolveCalled := false
		stubResolveGuard := gostub.Stub(&resolveTableMaintenanceTableFunc, func(*Session, context.Context, tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
			resolveCalled = true
			return nil, nil, false, nil
		})
		defer stubResolveGuard.Reset()

		stubAuthDeny := gostub.Stub(&authorizeTableMaintenanceFunc, func(ctx context.Context, _ *Session, _ tree.Statement, _ []tableMaintenanceTarget, _ bool, _ bool) error {
			return moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
		})
		defer stubAuthDeny.Reset()

		execCtx := &ExecCtx{
			reqCtx: context.Background(),
			ses:    ses,
			stmt:   tree.NewCheckTableStmt(tree.TableNames{tree.NewTableName("secret", tree.ObjectNamePrefix{}, nil)}),
		}
		defer execCtx.Close()
		_, err := execInFrontend(ses, execCtx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "do not have privilege")
		require.False(t, resolveCalled)
	})
}

func TestHandleChecksumTableStmtAndWarnings(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	ses.errInfo = &errInfo{}
	ses.SetDatabaseName("test_db")

	baseDef := &plan.TableDef{
		Name:      "t1",
		TableType: catalog.SystemOrdinaryRel,
		Cols: []*plan.ColDef{
			{Name: "id", OriginName: "id"},
			{Name: catalog.Row_ID, Hidden: true},
		},
	}
	viewDef := &plan.TableDef{Name: "v1", TableType: catalog.SystemViewRel, ViewSql: &plan.ViewDef{View: "{}"}}

	stubAuth := gostub.Stub(&authorizeTableMaintenanceFunc, func(context.Context, *Session, tree.Statement, []tableMaintenanceTarget, bool, bool) error {
		return nil
	})
	defer stubAuth.Reset()

	stubResolve := gostub.Stub(&resolveTableMaintenanceTableFunc, func(_ *Session, ctx context.Context, target tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
		switch target.tblName {
		case "t1":
			return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t1"}, baseDef, true, nil
		case "v1":
			return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "v1"}, viewDef, true, nil
		case "t_local_err":
			return nil, nil, false, errors.New("table metadata unreadable")
		case "t_fatal_err":
			return nil, nil, false, moerr.NewTxnClosed(ctx, nil)
		default:
			return nil, nil, false, nil
		}
	})
	defer stubResolve.Reset()

	scanCalls := 0
	stubChecksum := gostub.Stub(&computeTableChecksumHook, func(_ *Session, _ *ExecCtx, target tableMaintenanceTarget, _ *plan.TableDef) (uint64, error) {
		scanCalls++
		if target.tblName == "t1" {
			return 3770035346, nil
		}
		return 0, errors.New("scan failed")
	})
	defer stubChecksum.Reset()

	stmt := tree.NewChecksumTableStmt(tree.TableNames{
		tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil),
		tree.NewTableName("missing_tbl", tree.ObjectNamePrefix{}, nil),
		tree.NewTableName("v1", tree.ObjectNamePrefix{}, nil),
	}, tree.ChecksumTableOptionExtended)

	execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, stmt: stmt}
	defer execCtx.Close()
	_, err := execInFrontend(ses, execCtx)
	require.NoError(t, err)
	require.Equal(t, 1, scanCalls)

	mrs := ses.GetMysqlResultSet()
	require.Equal(t, uint64(2), mrs.GetColumnCount())
	col0, err := mrs.GetColumn(execCtx.reqCtx, 0)
	require.NoError(t, err)
	require.Equal(t, "Table", col0.Name())
	col1, err := mrs.GetColumn(execCtx.reqCtx, 1)
	require.NoError(t, err)
	require.Equal(t, "Checksum", col1.Name())
	require.Equal(t, defines.MYSQL_TYPE_LONGLONG, col1.(*MysqlColumn).ColumnType())
	require.False(t, col1.(*MysqlColumn).IsSigned())

	require.Equal(t, uint64(3), mrs.GetRowCount())
	require.Equal(t, []any{"test_db.t1", uint64(3770035346)}, mrs.Data[0])
	require.Equal(t, []any{"test_db.missing_tbl", nil}, mrs.Data[1])
	require.Equal(t, []any{"test_db.v1", nil}, mrs.Data[2])

	// Verify both warnings were published with exact MySQL error codes.
	require.EqualValues(t, 2, ses.statementWarningCount())
	snap := ses.diagnosticsSnapshot()
	require.Equal(t, 2, snap.length())
	require.Equal(t, moerr.ER_NO_SUCH_TABLE, snap.records[0].Code)
	require.Equal(t, "Table 'test_db.missing_tbl' doesn't exist", snap.records[0].Message)
	require.Equal(t, moerr.ER_WRONG_OBJECT, snap.records[1].Code)
	require.Equal(t, "'test_db.v1' is not BASE TABLE", snap.records[1].Message)

	// Verify respPrebuildResultRow forwards warning count for CHECKSUM TABLE,
	// while keeping warning count 0 for SHOW WARNINGS.
	recorder := &warningRecordingProtocol{internalProtocol: &internalProtocol{result: &internalExecResult{}}}
	resper := NewMysqlResp(recorder)
	require.NoError(t, resper.respPrebuildResultRow(ses, execCtx))
	showWarnCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, stmt: &tree.ShowWarnings{}}
	require.NoError(t, resper.respPrebuildResultRow(ses, showWarnCtx))
	require.Equal(t, []uint16{2, 0}, recorder.warnings)

	// QUICK returns NULL for existing tables and performs 0 derived scans while preserving warnings for missing/view.
	scanCalls = 0
	ses.resetDiagnostics()
	quickCtx := &ExecCtx{
		reqCtx: context.Background(),
		ses:    ses,
		stmt: tree.NewChecksumTableStmt(tree.TableNames{
			tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("missing_tbl", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("v1", tree.ObjectNamePrefix{}, nil),
		}, tree.ChecksumTableOptionQuick),
	}
	_, err = execInFrontend(ses, quickCtx)
	quickCtx.Close()
	require.NoError(t, err)
	require.Equal(t, 0, scanCalls, "CHECKSUM TABLE ... QUICK must initiate 0 derived scans")
	require.Equal(t, [][]any{
		{"test_db.t1", nil},
		{"test_db.missing_tbl", nil},
		{"test_db.v1", nil},
	}, ses.GetMysqlResultSet().Data)
	require.EqualValues(t, 2, ses.statementWarningCount())

	// Mixed no-default-db CHECKSUM emits NULL + warning 1046 for unqualified target and still computes qualified targets.
	noDBSes := newTestSession(t, ctrl)
	noDBSes.errInfo = &errInfo{}
	noDBSes.SetDatabaseName("")
	mixedCtx := &ExecCtx{
		reqCtx: context.Background(),
		ses:    noDBSes,
		stmt: tree.NewChecksumTableStmt(tree.TableNames{
			tree.NewTableName("t1", tree.ObjectNamePrefix{SchemaName: "db1", ExplicitSchema: true}, nil),
			tree.NewTableName("unresolved", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("t1", tree.ObjectNamePrefix{SchemaName: "db2", ExplicitSchema: true}, nil),
		}, tree.ChecksumTableOptionNone),
	}
	_, err = execInFrontend(noDBSes, mixedCtx)
	mixedCtx.Close()
	require.NoError(t, err)
	require.Equal(t, [][]any{
		{"db1.t1", uint64(3770035346)},
		{"unresolved", nil},
		{"db2.t1", uint64(3770035346)},
	}, noDBSes.GetMysqlResultSet().Data)
	mixedSnap := noDBSes.diagnosticsSnapshot()
	require.Equal(t, 1, mixedSnap.length())
	require.Equal(t, moerr.ER_NO_DB_ERROR, mixedSnap.records[0].Code)
	require.Equal(t, "No database selected", mixedSnap.records[0].Message)

	// Recoverable resolve/scan errors are isolated per target; fatal errors abort terminally.
	ses.resetDiagnostics()
	localErrCtx := &ExecCtx{
		reqCtx: context.Background(),
		ses:    ses,
		stmt: tree.NewChecksumTableStmt(tree.TableNames{
			tree.NewTableName("t_local_err", tree.ObjectNamePrefix{}, nil),
			tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil),
		}, tree.ChecksumTableOptionNone),
	}
	_, err = execInFrontend(ses, localErrCtx)
	localErrCtx.Close()
	require.NoError(t, err)
	require.Equal(t, [][]any{
		{"test_db.t_local_err", nil},
		{"test_db.t1", uint64(3770035346)},
	}, ses.GetMysqlResultSet().Data)
	require.EqualValues(t, 1, ses.statementWarningCount())

	fatalErrCtx := &ExecCtx{
		reqCtx: context.Background(),
		ses:    ses,
		stmt:   tree.NewChecksumTableStmt(tree.TableNames{tree.NewTableName("t_fatal_err", tree.ObjectNamePrefix{}, nil)}, tree.ChecksumTableOptionNone),
	}
	_, err = execInFrontend(ses, fatalErrCtx)
	fatalErrCtx.Close()
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))

	stubScanErr := gostub.Stub(&computeTableChecksumHook, func(_ *Session, ctx *ExecCtx, _ tableMaintenanceTarget, _ *plan.TableDef) (uint64, error) {
		return 0, moerr.NewTxnClosed(ctx.reqCtx, nil)
	})
	defer stubScanErr.Reset()
	scanFatalCtx := &ExecCtx{
		reqCtx: context.Background(),
		ses:    ses,
		stmt:   tree.NewChecksumTableStmt(tree.TableNames{tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil)}, tree.ChecksumTableOptionNone),
	}
	_, err = execInFrontend(ses, scanFatalCtx)
	scanFatalCtx.Close()
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
}

func TestExecuteChecksumDerivedQueryRestoresOuterIdentity(t *testing.T) {
	ses, _ := newScalarSQLTestSession(t, 95)

	outerAST := tree.NewChecksumTableStmt(
		tree.TableNames{tree.NewTableName("t1", tree.ObjectNamePrefix{SchemaName: "db1", ExplicitSchema: true}, nil)},
		tree.ChecksumTableOptionNone,
	)
	outerID := uuid.New()
	outerTxnID := uuid.New()
	outerStart := time.Now().Add(-time.Second).Round(0)
	ses.ast = outerAST
	ses.SetSql("CHECKSUM TABLE db1.t1")
	ses.SetStmtId(outerID)
	ses.SetTxnId(outerTxnID[:])
	ses.SetStmtType(outerAST.GetStatementType())
	ses.SetQueryType(outerAST.GetQueryType())
	ses.SetSqlSourceType("external_sql")
	ses.SetSqlOfStmt("CHECKSUM TABLE db1.t1")
	ses.GetStmtProfile().SetQueryStart(outerStart)
	ses.GetStmtProfile().SetStatementRuntimeProfile(outerAST.GetStatementType(), outerAST.GetQueryType(), false)
	ses.queryId = []string{"prev-query-id", types.Uuid(outerID).String()}
	ses.blockIdx = 3
	ses.queryRowCount = 7
	ses.savedRowCount = 5
	ses.curResultSize = 1.25
	origMRS := &MysqlResultSet{}
	ses.SetMysqlResultSet(origMRS)

	assertRestored := func(t *testing.T) {
		t.Helper()
		require.Equal(t, outerAST, ses.ast)
		require.Equal(t, "CHECKSUM TABLE db1.t1", ses.GetSql())
		require.Equal(t, outerID, ses.GetStmtProfile().GetStmtId())
		require.Equal(t, outerAST.GetStatementType(), ses.GetStmtProfile().GetStmtType())
		require.Equal(t, outerAST.GetQueryType(), ses.GetStmtProfile().GetQueryType())
		require.Equal(t, "external_sql", ses.GetStmtProfile().GetSqlSourceType())
		require.Equal(t, "CHECKSUM TABLE db1.t1", ses.GetStmtProfile().GetSqlOfStmt())
		require.Equal(t, []string{"prev-query-id", types.Uuid(outerID).String()}, ses.queryId)
		require.Equal(t, 3, ses.blockIdx)
		require.Equal(t, uint64(7), ses.queryRowCount)
		require.Equal(t, uint64(5), ses.savedRowCount)
		require.Equal(t, 1.25, ses.curResultSize)
		require.Same(t, origMRS, ses.GetMysqlResultSet())
		require.False(t, ses.IsDerivedStmt())
	}

	// Success path: derived SELECT succeeds, outer statement identity, queryInProgress & queryId history remain untouched.
	ses.SetQueryInProgress(true)
	acctCtx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	outerCtx := &ExecCtx{reqCtx: acctCtx, ses: ses, proc: ses.GetProc(), stmt: outerAST, input: &UserInput{sql: "CHECKSUM TABLE db1.t1"}}
	cs, err := executeChecksumDerivedQuery(ses, outerCtx, "select 1, 'ok'")
	require.NoError(t, err)
	require.NotZero(t, cs)
	assertRestored(t)
	require.True(t, ses.GetQueryInProgress(), "outer queryInProgress must remain true after derived query")

	// Error path: derived SELECT fails with syntax error, outer statement identity & queryInProgress still restore cleanly.
	_, err = executeChecksumDerivedQuery(ses, outerCtx, "select from invalid syntax")
	require.Error(t, err)
	assertRestored(t)
	require.True(t, ses.GetQueryInProgress(), "outer queryInProgress must remain true after non-canceled derived query error")

	// Canceled request path: must NOT clobber genuine cancellation by forcing queryInProgress back to true.
	canceledCtx, cancel := context.WithCancel(acctCtx)
	cancel()
	canceledOuter := &ExecCtx{reqCtx: canceledCtx, ses: ses, proc: ses.GetProc(), stmt: outerAST, input: &UserInput{sql: "CHECKSUM TABLE db1.t1"}}
	_, err = executeChecksumDerivedQuery(ses, canceledOuter, "select 1, 'ok'")
	require.Error(t, err)
	assertRestored(t)
	require.False(t, ses.GetQueryInProgress(), "canceled outer request must not force queryInProgress back to true")
}

func TestTableMaintenanceFatalErrorsAbortImmediately(t *testing.T) {
	ctx := context.Background()

	fatalCases := []struct {
		name     string
		makeErr  func(context.Context) error
		wantCode uint16
	}{
		{
			name:     "raw ErrBackendClosed",
			makeErr:  func(c context.Context) error { return moerr.NewBackendClosed(c) },
			wantCode: moerr.ErrBackendClosed,
		},
		{
			name:     "wrapped ErrBackendClosed",
			makeErr:  func(c context.Context) error { return fmt.Errorf("rpc dispatch failed: %w", moerr.NewBackendClosed(c)) },
			wantCode: moerr.ErrBackendClosed,
		},
		{
			name:     "raw ErrDeadLockDetected",
			makeErr:  func(c context.Context) error { return moerr.NewDeadLockDetected(c) },
			wantCode: moerr.ErrDeadLockDetected,
		},
		{
			name: "wrapped ErrLockTableBindChanged",
			makeErr: func(c context.Context) error {
				return fmt.Errorf("lock bind changed: %w", moerr.NewLockTableBindChanged(c))
			},
			wantCode: moerr.ErrLockTableBindChanged,
		},
		{
			name: "wrapped ErrTxnClosed",
			makeErr: func(c context.Context) error {
				return fmt.Errorf("storage commit failed: %w", moerr.NewTxnClosed(c, nil))
			},
			wantCode: moerr.ErrTxnClosed,
		},
		{
			name:     "raw ErrNoAvailableBackend",
			makeErr:  func(c context.Context) error { return moerr.NewNoAvailableBackend(c) },
			wantCode: moerr.ErrNoAvailableBackend,
		},
		{
			name:     "wrapped ErrLockConflict",
			makeErr:  func(c context.Context) error { return fmt.Errorf("lock wait: %w", moerr.NewLockConflict(c)) },
			wantCode: moerr.ErrLockConflict,
		},
	}

	t1Def := &plan.TableDef{Name: "t1", TableType: catalog.SystemOrdinaryRel, Cols: []*plan.ColDef{{Name: "id", OriginName: "id"}}}
	t2Def := &plan.TableDef{Name: "t2", TableType: catalog.SystemOrdinaryRel, Cols: []*plan.ColDef{{Name: "id", OriginName: "id"}}}
	tFatalDef := &plan.TableDef{Name: "t_fatal", TableType: catalog.SystemOrdinaryRel, Cols: []*plan.ColDef{{Name: "id", OriginName: "id"}}}

	threeTables := tree.TableNames{
		tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil),
		tree.NewTableName("t_fatal", tree.ObjectNamePrefix{}, nil),
		tree.NewTableName("t2", tree.ObjectNamePrefix{}, nil),
	}

	for _, tc := range fatalCases {
		t.Run("CHECK resolve "+tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			ses := newTestSession(t, ctrl)
			ses.SetDatabaseName("test_db")

			stubAuth := gostub.Stub(&authorizeTableMaintenanceFunc, func(context.Context, *Session, tree.Statement, []tableMaintenanceTarget, bool, bool) error {
				return nil
			})
			defer stubAuth.Reset()

			var visited []string
			stubResolve := gostub.Stub(&resolveTableMaintenanceTableFunc, func(_ *Session, c context.Context, target tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
				visited = append(visited, target.tblName)
				switch target.tblName {
				case "t1":
					return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t1"}, t1Def, true, nil
				case "t_fatal":
					return nil, nil, false, tc.makeErr(c)
				case "t2":
					return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t2"}, t2Def, true, nil
				default:
					return nil, nil, false, nil
				}
			})
			defer stubResolve.Reset()

			execCtx := &ExecCtx{reqCtx: ctx, ses: ses, stmt: tree.NewCheckTableStmt(threeTables)}
			defer execCtx.Close()
			_, err := execInFrontend(ses, execCtx)
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, tc.wantCode, moErr.ErrorCode())
			require.Equal(t, []string{"t1", "t_fatal"}, visited, "t2 must never be visited after fatal error")

			// Subsequent valid statement on the session succeeds cleanly.
			visited = nil
			okCtx := &ExecCtx{reqCtx: ctx, ses: ses, stmt: tree.NewCheckTableStmt(tree.TableNames{tree.NewTableName("t2", tree.ObjectNamePrefix{}, nil)})}
			defer okCtx.Close()
			_, err = execInFrontend(ses, okCtx)
			require.NoError(t, err)
			require.Equal(t, []string{"t2"}, visited)
		})

		t.Run("CHECKSUM scan "+tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			ses := newTestSession(t, ctrl)
			ses.errInfo = &errInfo{}
			ses.SetDatabaseName("test_db")

			stubAuth := gostub.Stub(&authorizeTableMaintenanceFunc, func(context.Context, *Session, tree.Statement, []tableMaintenanceTarget, bool, bool) error {
				return nil
			})
			defer stubAuth.Reset()

			stubResolve := gostub.Stub(&resolveTableMaintenanceTableFunc, func(_ *Session, _ context.Context, target tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
				switch target.tblName {
				case "t1":
					return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t1"}, t1Def, true, nil
				case "t_fatal":
					return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t_fatal"}, tFatalDef, true, nil
				case "t2":
					return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t2"}, t2Def, true, nil
				default:
					return nil, nil, false, nil
				}
			})
			defer stubResolve.Reset()

			var scanned []string
			stubCS := gostub.Stub(&computeTableChecksumHook, func(_ *Session, e *ExecCtx, target tableMaintenanceTarget, _ *plan.TableDef) (uint64, error) {
				scanned = append(scanned, target.tblName)
				if target.tblName == "t_fatal" {
					return 0, tc.makeErr(e.reqCtx)
				}
				return 12345, nil
			})
			defer stubCS.Reset()

			execCtx := &ExecCtx{reqCtx: ctx, ses: ses, stmt: tree.NewChecksumTableStmt(threeTables, tree.ChecksumTableOptionNone)}
			defer execCtx.Close()
			_, err := execInFrontend(ses, execCtx)
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, tc.wantCode, moErr.ErrorCode())
			require.Equal(t, []string{"t1", "t_fatal"}, scanned, "t2 must never be scanned after fatal scan error")
		})
	}

	t.Run("post-error terminated active txn aborts before t2", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 97)
		ses.errInfo = &errInfo{}
		ses.SetDatabaseName("test_db")
		scalarSQL(t, ses, wire, "begin")
		require.True(t, ses.GetTxnHandler().InActiveTxn())

		stubAuth := gostub.Stub(&authorizeTableMaintenanceFunc, func(context.Context, *Session, tree.Statement, []tableMaintenanceTarget, bool, bool) error {
			return nil
		})
		defer stubAuth.Reset()

		stubResolve := gostub.Stub(&resolveTableMaintenanceTableFunc, func(_ *Session, _ context.Context, target tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
			switch target.tblName {
			case "t1":
				return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t1"}, t1Def, true, nil
			case "t_fatal":
				return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t_fatal"}, tFatalDef, true, nil
			case "t2":
				return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t2"}, t2Def, true, nil
			default:
				return nil, nil, false, nil
			}
		})
		defer stubResolve.Reset()

		var scanned []string
		stubCS := gostub.Stub(&computeTableChecksumHook, func(s *Session, _ *ExecCtx, target tableMaintenanceTarget, _ *plan.TableDef) (uint64, error) {
			scanned = append(scanned, target.tblName)
			if target.tblName == "t_fatal" {
				// Simulate inner derived scan rolling back/terminating the active transaction.
				th := s.GetTxnHandler()
				th.mu.Lock()
				th.txnOp = nil
				th.txnCtx = nil
				th.mu.Unlock()
				return 0, errors.New("inner scan terminated transaction")
			}
			return 42, nil
		})
		defer stubCS.Reset()

		execCtx := &ExecCtx{reqCtx: ctx, ses: ses, stmt: tree.NewChecksumTableStmt(threeTables, tree.ChecksumTableOptionNone)}
		defer execCtx.Close()
		_, err := execInFrontend(ses, execCtx)
		require.EqualError(t, err, "inner scan terminated transaction")
		require.Equal(t, []string{"t1", "t_fatal"}, scanned, "t2 must never be scanned once active txn was terminated")
	})

	t.Run("mo_rollback_txn_on_error=1 aborts on scan error while default=0 isolates recoverable error", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 98)
		ses.errInfo = &errInfo{}
		ses.SetDatabaseName("test_db")

		stubAuth := gostub.Stub(&authorizeTableMaintenanceFunc, func(context.Context, *Session, tree.Statement, []tableMaintenanceTarget, bool, bool) error {
			return nil
		})
		defer stubAuth.Reset()

		stubResolve := gostub.Stub(&resolveTableMaintenanceTableFunc, func(_ *Session, _ context.Context, target tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
			switch target.tblName {
			case "t1":
				return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t1"}, t1Def, true, nil
			case "t_fatal":
				return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t_fatal"}, tFatalDef, true, nil
			case "t2":
				return &plan.ObjectRef{SchemaName: target.dbName, ObjName: "t2"}, t2Def, true, nil
			default:
				return nil, nil, false, nil
			}
		})
		defer stubResolve.Reset()

		var scanned []string
		stubCS := gostub.Stub(&computeTableChecksumHook, func(_ *Session, _ *ExecCtx, target tableMaintenanceTarget, _ *plan.TableDef) (uint64, error) {
			scanned = append(scanned, target.tblName)
			if target.tblName == "t_fatal" {
				return 0, errors.New("table-local scan failure")
			}
			return 99, nil
		})
		defer stubCS.Reset()

		// Positive control: default mo_rollback_txn_on_error=0 isolates recoverable error and still scans t2.
		execCtx0 := &ExecCtx{reqCtx: ctx, ses: ses, stmt: tree.NewChecksumTableStmt(threeTables, tree.ChecksumTableOptionNone)}
		_, err := execInFrontend(ses, execCtx0)
		execCtx0.Close()
		require.NoError(t, err)
		require.Equal(t, []string{"t1", "t_fatal", "t2"}, scanned)
		require.Equal(t, [][]any{
			{"test_db.t1", uint64(99)},
			{"test_db.t_fatal", nil},
			{"test_db.t2", uint64(99)},
		}, ses.GetMysqlResultSet().Data)

		// Strict mode: mo_rollback_txn_on_error=1 treats scan error as fatal and stops before t2.
		scalarSQL(t, ses, wire, "set session mo_rollback_txn_on_error = 1")
		scanned = nil
		execCtx1 := &ExecCtx{reqCtx: ctx, ses: ses, stmt: tree.NewChecksumTableStmt(threeTables, tree.ChecksumTableOptionNone)}
		_, err = execInFrontend(ses, execCtx1)
		execCtx1.Close()
		require.EqualError(t, err, "table-local scan failure")
		require.Equal(t, []string{"t1", "t_fatal"}, scanned, "t2 must never be scanned when mo_rollback_txn_on_error=1")
	})

	t.Run("wrapped internal privilege and compiler errors are fatal", func(t *testing.T) {
		require.False(t, isFatalMaintenanceError(ctx, nil))
		require.True(t, isFatalMaintenanceError(ctx, fmt.Errorf("wrap: %w", moerr.NewInternalError(ctx, "do not have privilege"))))
		require.True(t, isFatalMaintenanceError(ctx, fmt.Errorf("wrap: %w", moerr.NewInternalError(ctx, "missing compiler context"))))
		require.False(t, isFatalMaintenanceError(ctx, moerr.NewInternalError(ctx, "table-local internal error")))
	})
}

func TestTableMaintenanceReadOnlyGuard(t *testing.T) {
	ctx := context.Background()
	backRO := &backSession{procedureReadOnly: true}

	require.NoError(t, guardReadOnlyCommand(ctx, backRO, &tree.CheckTableStmt{}))
	require.NoError(t, guardReadOnlyCommand(ctx, backRO, &tree.ChecksumTableStmt{}))

	for _, stmt := range []tree.Statement{&tree.OptimizeTableStmt{}, &tree.RepairTableStmt{}} {
		err := guardReadOnlyCommand(ctx, backRO, stmt)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction), "expected 1792 for %T, got %v", stmt, err)
	}
}

func TestTableMaintenanceClientDDLCommitBoundary(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 96)
	for _, stmt := range []tree.Statement{
		&tree.CheckTableStmt{},
		&tree.OptimizeTableStmt{},
		&tree.RepairTableStmt{},
	} {
		require.True(t, requiresClientDDLCommit(ses, stmt), "default %T must implicitly commit", stmt)
	}
	require.False(t, requiresClientDDLCommit(ses, &tree.ChecksumTableStmt{}))

	scalarSQL(t, ses, wire, "set sql_mode='MATRIXONE_NATIVE'")
	for _, stmt := range []tree.Statement{
		&tree.CheckTableStmt{},
		&tree.OptimizeTableStmt{},
		&tree.RepairTableStmt{},
		&tree.ChecksumTableStmt{},
	} {
		require.False(t, requiresClientDDLCommit(ses, stmt), "native %T must stay transactional", stmt)
	}
}

func TestTableMaintenanceBackSessionDispatch(t *testing.T) {
	ctx := context.Background()
	backSes := &backSession{
		feSessionImpl: feSessionImpl{
			respr: NewMysqlResp(&internalProtocol{}),
		},
	}
	backSes.respr.SetStr(DBNAME, "")

	// No-DB unqualified statement via execInFrontendInBack returns 1046 (not "backExec does not support").
	for _, stmt := range []tree.Statement{
		tree.NewCheckTableStmt(tree.TableNames{tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil)}),
		tree.NewOptimizeTableStmt(tree.BinlogWriteDefault, tree.TableNames{tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil)}),
		tree.NewRepairTableStmt(tree.BinlogWriteDefault, tree.TableNames{tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil)}),
		tree.NewChecksumTableStmt(tree.TableNames{tree.NewTableName("t1", tree.ObjectNamePrefix{}, nil)}, tree.ChecksumTableOptionQuick),
	} {
		execCtx := &ExecCtx{reqCtx: ctx, ses: backSes, stmt: stmt, sqlOfStmt: tree.String(stmt, dialect.MYSQL)}
		err := execInFrontendInBack(backSes, execCtx)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB), "expected ErrNoDB from backSession dispatch for %T, got %v", stmt, err)
	}

	// Mixed qualified + unqualified with protectedPolicy blocking writes fails authorization in backSession.
	owner := &Session{
		feSessionImpl: feSessionImpl{
			tenant:       &TenantInfo{Tenant: "sys", User: "u1", DefaultRole: "r1", TenantID: 0, UserID: 2, DefaultRoleID: 2},
			fromRealUser: true,
		},
	}
	backSes.upstream = owner
	backSes.tenant = nil
	backSes.protectedPolicy = &derivedProtectedPolicy{owner: owner, raw: "protected_db"}
	optExec := &ExecCtx{
		reqCtx: ctx,
		ses:    backSes,
		stmt:   tree.NewOptimizeTableStmt(tree.BinlogWriteDefault, tree.TableNames{tree.NewTableName("t1", tree.ObjectNamePrefix{SchemaName: "protected_db", ExplicitSchema: true}, nil)}),
	}
	err := execInFrontendInBack(backSes, optExec)
	require.Error(t, err)
	require.Contains(t, err.Error(), "do not have privilege")
}

func TestTableMaintenancePreparedStatementRejected(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses}
	defer execCtx.Close()

	for _, sql := range []string{
		"CHECK TABLE t1",
		"OPTIMIZE TABLE t1",
		"REPAIR TABLE t1",
		"CHECKSUM TABLE t1",
	} {
		stmt, err := mysql.ParseOne(execCtx.reqCtx, sql, 1)
		require.NoError(t, err)
		_, err = createPrepareStmtInSession(execCtx, ses, ses, sql, stmt, stmt, "")
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnsupportedPS))
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr)
		require.Equal(t, moerr.ER_UNSUPPORTED_PS, moErr.MySQLCode())
	}
}

func TestPrepareStringStatementPreservesExactSyntaxErrorMessage(t *testing.T) {
	ses, _ := newScalarSQLTestSession(t, 97)
	execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses}
	defer execCtx.Close()

	capWire := &prepareResponseCaptureConn{}
	capConn, connErr := NewIOSession(capWire, getPu(""), "")
	require.NoError(t, connErr)
	mp := NewMysqlClientProtocol("", 97, capConn, 1024, getPu("").SV)
	mp.SetSession(ses)
	mp.capability = CLIENT_PROTOCOL_41

	rowCol := func(row *motrace.StatementInfo, ctx context.Context) (string, string, string) {
		r := row.GetTable().GetRow(ctx)
		defer r.Free()
		row.FillRow(ctx, r)
		vals := r.ToStrings()
		var status, errCode, errText string
		for i, col := range r.Table.Columns {
			switch col.Name {
			case "status":
				status = vals[i]
			case "err_code":
				errCode = vals[i]
			case "error":
				errText = vals[i]
			}
		}
		return status, errCode, errText
	}

	errInfoCode := func(ctx context.Context, reported error) string {
		h := &motrace.MOErrorHolder{Error: reported, Timestamp: time.Now()}
		r := h.GetTable().GetRow(ctx)
		defer r.Free()
		h.FillRow(ctx, r)
		vals := r.ToStrings()
		for i, col := range r.Table.Columns {
			if col.Name == "err_code" {
				return vals[i]
			}
		}
		return ""
	}

	cases := []struct {
		name    string
		sql     string
		wantMsg string
	}{
		{
			name:    "numeric exponent invalid",
			sql:     "select 1.5e",
			wantMsg: `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. syntax error at line 1 column 11 near " 1.5e";`,
		},
		{
			name:    "numeric signed exponent invalid",
			sql:     "select 1.5e+",
			wantMsg: `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. syntax error at line 1 column 12 near " 1.5e+";`,
		},
		{
			name:    "prepare reprepare select from",
			sql:     "select from",
			wantMsg: `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. syntax error at line 1 column 11 near " from";`,
		},
		{
			name:    "syntax near suspended not misclassified as access denied",
			sql:     "select from suspended",
			wantMsg: `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. syntax error at line 1 column 11 near " from suspended";`,
		},
		{
			name:    "malformed check table",
			sql:     "CHECK TABLE t1 BOGUS",
			wantMsg: `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. invalid CHECK TABLE option at line 1 column 20 near " BOGUS";`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var reported []error
			prevReporter := errutil.GetReportErrorFunc()
			errutil.SetErrorReporter(func(_ context.Context, e error, _ int) {
				reported = append(reported, e)
			})
			defer errutil.SetErrorReporter(prevReporter)

			_, _, _, _, err := prepareStringStatement(execCtx, ses, tc.sql, sessionSQLModeForParser(ses))
			require.Error(t, err)
			require.False(t, strings.HasPrefix(err.Error(), "SQL parser error: "), "unexpected wrapper prefix: %q", err.Error())
			require.Equal(t, tc.wantMsg, err.Error())

			// Upstream direct & As-visible typed parse identity (ErrParseError 20303 -> 1064/42000).
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrParseError), "expected direct moerr.IsMoErrCode ErrParseError")
			gotCode, ok := moerr.GetMoErrCode(err)
			require.True(t, ok)
			require.Equal(t, uint16(moerr.ErrParseError), gotCode)
			require.True(t, moerr.IsSameMoErr(err, moerr.NewParseError(execCtx.reqCtx, "control")))
			require.True(t, moerr.IsMoErrCode(moerr.ConvertGoError(execCtx.reqCtx, err), moerr.ErrParseError))

			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(moerr.ErrParseError), moErr.ErrorCode())
			require.Equal(t, uint16(moerr.ER_PARSE_ERROR), moErr.MySQLCode())
			require.Equal(t, "42000", moErr.SqlState())

			// Error telemetry reporter must receive typed ErrParseError (20303).
			require.NotEmpty(t, reported)
			require.Equal(t, fmt.Sprintf("%d", moerr.ErrParseError), errInfoCode(execCtx.reqCtx, reported[len(reported)-1]))

			// StatementInfo.FillRow must record Failed + err_code 20303 (not ErrInfo 100) + exact raw syntax message.
			status, errCode, errText := rowCol(&motrace.StatementInfo{
				Status: motrace.StatementStatusFailed,
				Error:  err,
			}, execCtx.reqCtx)
			require.Equal(t, "Failed", status)
			require.Equal(t, fmt.Sprintf("%d", moerr.ErrParseError), errCode)
			require.Equal(t, tc.wantMsg, errText)

			code, state, msg := RewriteError(err, ses.GetUserName())
			require.Equal(t, uint16(moerr.ER_PARSE_ERROR), code)
			require.Equal(t, "42000", state)
			require.Equal(t, tc.wantMsg, msg)

			// Verify MysqlProtocolImpl.SendResponse emits MySQL 1064 / 42000 with exact wire text.
			capWire.writes = nil
			require.NoError(t, mp.SendResponse(execCtx.reqCtx, NewGeneralErrorResponse(COM_QUERY, 0, err)))
			packets := splitProtocolPackets(t, capWire.writes)
			require.Len(t, packets, 1)
			require.Equal(t, byte(0xff), packets[0][0])
			wireCode := uint16(packets[0][1]) | uint16(packets[0][2])<<8
			require.Equal(t, uint16(moerr.ER_PARSE_ERROR), wireCode)
			require.Equal(t, "#42000", string(packets[0][3:9]))
			require.Equal(t, tc.wantMsg, string(packets[0][9:]))
		})
	}

	t.Run("COM_STMT_PREPARE malformed CHECK preserves 20303 audit identity and 1064 wire packet", func(t *testing.T) {
		wantMsg := `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. invalid CHECK TABLE option at line 1 column 20 near " BOGUS";`

		var reported []error
		prevReporter := errutil.GetReportErrorFunc()
		errutil.SetErrorReporter(func(_ context.Context, e error, _ int) {
			reported = append(reported, e)
		})
		defer errutil.SetErrorReporter(prevReporter)

		ses.beginResponseAccounting()
		reqCtx := defines.AttachAccountId(context.Background(), sysAccountID)
		ec := &ExecCtx{reqCtx: reqCtx, ses: ses}
		defer ec.Close()

		resp, err := ExecRequest(ses, ec, &Request{cmd: COM_STMT_PREPARE, data: []byte("CHECK TABLE t1 BOGUS")})
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Equal(t, ErrorResponse, resp.category)
		respErr, ok := resp.GetData().(error)
		require.True(t, ok)
		require.Equal(t, wantMsg, respErr.Error())

		// Deferred statement audit error must retain direct & As-visible typed ErrParseError (20303), not ErrInfo (100).
		auditedErr := ses.pendingStatementError
		if auditedErr == nil {
			auditedErr = respErr
		}
		require.True(t, moerr.IsMoErrCode(respErr, moerr.ErrParseError), "expected direct moerr.IsMoErrCode ErrParseError on COM_STMT_PREPARE")
		respCode, respOK := moerr.GetMoErrCode(respErr)
		require.True(t, respOK)
		require.Equal(t, uint16(moerr.ErrParseError), respCode)
		require.True(t, moerr.IsMoErrCode(auditedErr, moerr.ErrParseError))
		require.True(t, moerr.IsMoErrCode(moerr.ConvertGoError(reqCtx, respErr), moerr.ErrParseError))

		var moErr *moerr.Error
		require.ErrorAs(t, auditedErr, &moErr)
		require.Equal(t, uint16(moerr.ErrParseError), moErr.ErrorCode())
		status, errCode, errText := rowCol(&motrace.StatementInfo{
			Status: motrace.StatementStatusFailed,
			Error:  auditedErr,
		}, reqCtx)
		require.Equal(t, "Failed", status)
		require.Equal(t, fmt.Sprintf("%d", moerr.ErrParseError), errCode)
		require.Equal(t, wantMsg, errText)

		require.NotEmpty(t, reported)
		var sawParseReport bool
		for _, re := range reported {
			if errInfoCode(reqCtx, re) == fmt.Sprintf("%d", moerr.ErrParseError) {
				sawParseReport = true
				break
			}
		}
		require.True(t, sawParseReport, "expected typed ErrParseError (20303) telemetry report")

		// Wire packet + SHOW ERRORS diagnostic snapshot must carry 1064 / 42000 and exact raw syntax text.
		ses.resetDiagnostics()
		capWire.writes = nil
		require.NoError(t, mp.SendResponse(reqCtx, resp))
		packets := splitProtocolPackets(t, capWire.writes)
		require.Len(t, packets, 1)
		require.Equal(t, byte(0xff), packets[0][0])
		require.Equal(t, uint16(moerr.ER_PARSE_ERROR), uint16(packets[0][1])|uint16(packets[0][2])<<8)
		require.Equal(t, "#42000", string(packets[0][3:9]))
		require.Equal(t, wantMsg, string(packets[0][9:]))

		diag := ses.diagnosticsSnapshot()
		require.Equal(t, 1, diag.length())
		require.Equal(t, "Error", diag.records[0].Level)
		require.Equal(t, uint16(moerr.ER_PARSE_ERROR), diag.records[0].Code)
		require.Equal(t, wantMsg, diag.records[0].Message)
	})

	t.Run("SendResponse and RewriteError normalize all parse error representations and preserve login semantics", func(t *testing.T) {
		posVal := mysql.PositionedErr{Err: "You have an error in your SQL syntax", Line: 1, Col: 12, Near: " from suspended"}
		posPtr := &mysql.PositionedErr{Err: "You have an error in your SQL syntax", Line: 1, Col: 12, Near: " from suspended"}
		typedParse := moerr.NewParseError(execCtx.reqCtx, posVal.Error())

		parseCases := []struct {
			name string
			err  error
		}{
			{name: "raw value PositionedErr", err: posVal},
			{name: "wrapped value PositionedErr", err: fmt.Errorf("wrap: %w", posVal)},
			{name: "raw pointer PositionedErr", err: posPtr},
			{name: "wrapped pointer PositionedErr", err: fmt.Errorf("wrap: %w", posPtr)},
			{name: "typed moerr ErrParseError near suspended", err: typedParse},
		}
		for _, tc := range parseCases {
			t.Run(tc.name, func(t *testing.T) {
				code, state, msg := RewriteError(tc.err, "u1")
				require.Equal(t, uint16(moerr.ER_PARSE_ERROR), code)
				require.Equal(t, "42000", state)
				require.Equal(t, tc.err.Error(), msg)

				capWire.writes = nil
				require.NoError(t, mp.SendResponse(execCtx.reqCtx, NewGeneralErrorResponse(COM_QUERY, 0, tc.err)))
				packets := splitProtocolPackets(t, capWire.writes)
				require.Len(t, packets, 1)
				require.Equal(t, uint16(moerr.ER_PARSE_ERROR), uint16(packets[0][1])|uint16(packets[0][2])<<8)
				require.Equal(t, "#42000", string(packets[0][3:9]))
				require.Equal(t, tc.err.Error(), string(packets[0][9:]))
			})
		}

		// Wrapped *moerr.Error retains its typed MySQL error code (e.g., 1295 for ErrUnsupportedPS).
		wrappedPS := fmt.Errorf("wrap: %w", moerr.NewUnsupportedPS(execCtx.reqCtx))
		code, state, msg := RewriteError(wrappedPS, "u1")
		require.Equal(t, uint16(moerr.ER_UNSUPPORTED_PS), code)
		require.Equal(t, moerr.MySQLDefaultSqlState, state)
		require.Equal(t, wrappedPS.Error(), msg)

		// Ordinary account-suspended login error keeps existing 1045 / 28000 access-denied mapping.
		loginErr := moerr.NewInternalError(execCtx.reqCtx, "account is suspended")
		code, state, msg = RewriteError(loginErr, "u1")
		require.Equal(t, uint16(moerr.ER_ACCESS_DENIED_ERROR), code)
		require.Equal(t, "28000", state)
		require.Contains(t, msg, "Access denied for user")

		// Ordinary COM_QUERY syntax error control keeps "SQL parser error: " prefix and direct ErrParseError (20303).
		reqCtx := defines.AttachAccountId(context.Background(), sysAccountID)
		qEC := &ExecCtx{reqCtx: reqCtx, ses: ses}
		defer qEC.Close()
		qResp, qExecErr := ExecRequest(ses, qEC, &Request{cmd: COM_QUERY, data: []byte("select 1.5e;")})
		require.NoError(t, qExecErr)
		require.NotNil(t, qResp)
		require.Equal(t, ErrorResponse, qResp.category)
		qErr, qOK := qResp.GetData().(error)
		require.True(t, qOK)
		require.True(t, moerr.IsMoErrCode(qErr, moerr.ErrParseError))
		require.True(t, strings.HasPrefix(qErr.Error(), "SQL parser error: You have an error in your SQL syntax;"), "COM_QUERY must retain SQL parser error prefix: %q", qErr.Error())
	})
}

func TestBuildChecksumDerivedSQLAndTempTableAuthBypass(t *testing.T) {
	target := tableMaintenanceTarget{
		table:       tree.NewTableName("t1", tree.ObjectNamePrefix{SchemaName: "db1", ExplicitSchema: true}, nil),
		dbName:      "db1",
		tblName:     "t1",
		displayName: "db1.t1",
	}
	sql := buildChecksumDerivedSQL(target, tree.IdentifierList{"id", "fast", "val"})
	require.Equal(t, "select `id`,`fast`,`val` from `db1`.`t1`", sql)

	// Session with nil TenantInfo or owning a temporary table skips catalog grant lookup.
	ses := &Session{
		tempTables:    make(map[tempTableEntry]string),
		tempTablesRev: make(map[tempTableEntry]tempTableEntry),
	}
	ses.AddTempTable("db1", "tmp_t", "__mo_tmp_1")
	err := authorizeTableMaintenance(
		context.Background(),
		ses,
		tree.NewOptimizeTableStmt(tree.BinlogWriteDefault, tree.TableNames{target.table}),
		[]tableMaintenanceTarget{{dbName: "db1", tblName: "tmp_t", displayName: "db1.tmp_t"}},
		true,
		false,
	)
	require.NoError(t, err)

	// Hidden-only table def returns checksum 0 without executing SQL.
	cs, err := computeTableChecksum(ses, &ExecCtx{reqCtx: context.Background()}, target, &plan.TableDef{
		Cols: []*plan.ColDef{{Name: catalog.Row_ID, Hidden: true}},
	})
	require.NoError(t, err)
	require.Equal(t, uint64(0), cs)
}

func TestChecksumBatchDeterminismAndEdgeCases(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mp.Free(nil)

	makeBatch := func(ids []int32, strs []string, nulls []bool) *batch.Batch {
		bat := batch.NewWithSize(2)
		v0 := vector.NewVec(types.T_int32.ToType())
		v1 := vector.NewVec(types.T_varchar.ToType())
		for i := range ids {
			require.NoError(t, vector.AppendFixed(v0, ids[i], false, mp))
			if nulls[i] {
				require.NoError(t, vector.AppendBytes(v1, nil, true, mp))
			} else {
				require.NoError(t, vector.AppendBytes(v1, []byte(strs[i]), false, mp))
			}
		}
		bat.Vecs[0] = v0
		bat.Vecs[1] = v1
		bat.SetRowCount(len(ids))
		return bat
	}

	// Empty / nil batch -> 0.
	require.Equal(t, uint64(0), checksumBatch(nil))
	require.Equal(t, uint64(0), checksumBatch(batch.EmptyBatch))

	// Row-order independence.
	b1 := makeBatch([]int32{1, 2, 3}, []string{"alpha", "", "gamma"}, []bool{false, false, true})
	defer b1.Clean(mp)
	b2 := makeBatch([]int32{3, 1, 2}, []string{"gamma", "alpha", ""}, []bool{true, false, false})
	defer b2.Clean(mp)
	require.Equal(t, uint32(checksumBatch(b1)), uint32(checksumBatch(b2)))
	require.NotZero(t, uint32(checksumBatch(b1)))

	// NULL vs empty string "" must produce different checksums.
	bNull := makeBatch([]int32{1}, []string{""}, []bool{true})
	defer bNull.Clean(mp)
	bEmpty := makeBatch([]int32{1}, []string{""}, []bool{false})
	defer bEmpty.Clean(mp)
	require.NotEqual(t, uint32(checksumBatch(bNull)), uint32(checksumBatch(bEmpty)))

	// Duplicate rows must NOT cancel to 0 (unlike XOR).
	bDup := makeBatch([]int32{1, 1}, []string{"same", "same"}, []bool{false, false})
	defer bDup.Clean(mp)
	require.NotZero(t, uint32(checksumBatch(bDup)))
	bSingle := makeBatch([]int32{1}, []string{"same"}, []bool{false})
	defer bSingle.Clean(mp)
	require.Equal(t, uint32(checksumBatch(bSingle)*2), uint32(checksumBatch(bDup)))

	// Column boundary separation: ("ab", "c") != ("a", "bc").
	makeTwoStr := func(a, b string) *batch.Batch {
		bat := batch.NewWithSize(2)
		v0 := vector.NewVec(types.T_varchar.ToType())
		v1 := vector.NewVec(types.T_varchar.ToType())
		require.NoError(t, vector.AppendBytes(v0, []byte(a), false, mp))
		require.NoError(t, vector.AppendBytes(v1, []byte(b), false, mp))
		bat.Vecs[0], bat.Vecs[1] = v0, v1
		bat.SetRowCount(1)
		return bat
	}
	bSplit1 := makeTwoStr("ab", "c")
	defer bSplit1.Clean(mp)
	bSplit2 := makeTwoStr("a", "bc")
	defer bSplit2.Clean(mp)
	require.NotEqual(t, uint32(checksumBatch(bSplit1)), uint32(checksumBatch(bSplit2)))

	// Float -0.0 and +0.0 canonicalize to the same checksum; decimals & const vectors work cleanly.
	makeTyped := func(f32 float32, f64 float64) *batch.Batch {
		bat := batch.NewWithSize(6)
		vF32 := vector.NewVec(types.T_float32.ToType())
		vF64 := vector.NewVec(types.T_float64.ToType())
		vD64 := vector.NewVec(types.New(types.T_decimal64, 10, 2))
		vD128 := vector.NewVec(types.New(types.T_decimal128, 20, 2))
		vD256 := vector.NewVec(types.New(types.T_decimal256, 40, 2))
		vConstNull := vector.NewConstNull(types.T_int64.ToType(), 1, mp)

		require.NoError(t, vector.AppendFixed(vF32, f32, false, mp))
		require.NoError(t, vector.AppendFixed(vF64, f64, false, mp))
		d64, err := types.ParseDecimal64("12.34", 10, 2)
		require.NoError(t, err)
		d128, err := types.ParseDecimal128("123456.78", 20, 2)
		require.NoError(t, err)
		d256, err := types.ParseDecimal256("9876543210.12", 40, 2)
		require.NoError(t, err)
		require.NoError(t, vector.AppendFixed(vD64, d64, false, mp))
		require.NoError(t, vector.AppendFixed(vD128, d128, false, mp))
		require.NoError(t, vector.AppendFixed(vD256, d256, false, mp))

		bat.Vecs = []*vector.Vector{vF32, vF64, vD64, vD128, vD256, vConstNull}
		bat.SetRowCount(1)
		return bat
	}
	negZero32 := float32(math.Copysign(0, -1))
	negZero64 := math.Copysign(0, -1)
	bPos := makeTyped(0, 0)
	defer bPos.Clean(mp)
	bNeg := makeTyped(negZero32, negZero64)
	defer bNeg.Clean(mp)
	require.Equal(t, uint32(checksumBatch(bPos)), uint32(checksumBatch(bNeg)))

	// Binary, varbinary, blob, JSON, datetime, timestamp, and non-inline (>1KB) TEXT payloads.
	makeRichBatch := func(tail byte) *batch.Batch {
		bat := batch.NewWithSize(7)
		vBin := vector.NewVec(types.T_binary.ToType())
		vVarbin := vector.NewVec(types.T_varbinary.ToType())
		vBlob := vector.NewVec(types.T_blob.ToType())
		vJSON := vector.NewVec(types.T_json.ToType())
		vDT := vector.NewVec(types.T_datetime.ToType())
		vTS := vector.NewVec(types.T_timestamp.ToType())
		vText := vector.NewVec(types.T_text.ToType())

		bj, err := bytejson.CreateByteJSON(map[string]any{"k": "v", "n": int64(tail)})
		require.NoError(t, err)
		bjBytes, err := bj.Marshal()
		require.NoError(t, err)
		dt, err := types.ParseDatetime("2026-04-05 12:34:56", 0)
		require.NoError(t, err)
		ts, err := types.ParseTimestamp(time.UTC, "2026-04-05 12:34:56", 0)
		require.NoError(t, err)
		longText := strings.Repeat("x", 2048) + string(tail)

		require.NoError(t, vector.AppendBytes(vBin, []byte{0x00, 0x01, tail}, false, mp))
		require.NoError(t, vector.AppendBytes(vVarbin, []byte{0xff, tail}, false, mp))
		require.NoError(t, vector.AppendBytes(vBlob, []byte("blob-payload-"+string(tail)), false, mp))
		require.NoError(t, vector.AppendBytes(vJSON, bjBytes, false, mp))
		require.NoError(t, vector.AppendFixed(vDT, dt, false, mp))
		require.NoError(t, vector.AppendFixed(vTS, ts, false, mp))
		require.NoError(t, vector.AppendBytes(vText, []byte(longText), false, mp))

		bat.Vecs = []*vector.Vector{vBin, vVarbin, vBlob, vJSON, vDT, vTS, vText}
		bat.SetRowCount(1)
		return bat
	}
	bRichA1 := makeRichBatch('A')
	defer bRichA1.Clean(mp)
	bRichA2 := makeRichBatch('A')
	defer bRichA2.Clean(mp)
	bRichB := makeRichBatch('B')
	defer bRichB.Clean(mp)
	require.Equal(t, uint32(checksumBatch(bRichA1)), uint32(checksumBatch(bRichA2)))
	require.NotEqual(t, uint32(checksumBatch(bRichA1)), uint32(checksumBatch(bRichB)))

	// Const non-null vector support.
	bConst := batch.NewWithSize(1)
	vConst, err := vector.NewConstFixed(types.T_int32.ToType(), int32(42), 2, mp)
	require.NoError(t, err)
	bConst.Vecs[0] = vConst
	bConst.SetRowCount(2)
	defer bConst.Clean(mp)
	require.NotZero(t, uint32(checksumBatch(bConst)))

	// Concurrent checksumDerivedProtocol.Write is race-free and matches serial sum.
	proto := newChecksumDerivedProtocol(&NullResp{})
	require.NoError(t, proto.Write(nil, nil, nil))
	require.NoError(t, proto.Write(nil, nil, batch.EmptyBatch))
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, proto.Write(nil, nil, b1))
		}()
	}
	wg.Wait()
	require.Equal(t, uint64(uint32(checksumBatch(b1)*4)), proto.Checksum())
}

type warningRecordingProtocol struct {
	*internalProtocol
	warnings []uint16
}

func (p *warningRecordingProtocol) WriteResponse(_ context.Context, resp *Response) error {
	mer := resp.data.(*MysqlExecutionResult)
	p.warnings = append(p.warnings, mer.Warnings())
	return nil
}
