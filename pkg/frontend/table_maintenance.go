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
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	optimizeRecreateAnalyzeMsg = "Table does not support optimize, doing recreate + analyze instead"
	repairUnsupportedEngineMsg = "The storage engine for the table doesn't support repair"
)

type tableMaintenanceTarget struct {
	table            *tree.TableName
	dbName           string
	tblName          string
	displayName      string
	missingDefaultDB bool
}

type checksumTableRow struct {
	table    string
	checksum uint64
	isNull   bool
}

type stmtProfileSnapshot struct {
	sqlSourceType      string
	txnID              uuid.UUID
	stmtID             uuid.UUID
	stmtType           string
	queryType          string
	queryStart         time.Time
	sqlOfStmt          string
	runtimeStmtType    string
	runtimeQueryType   string
	runtimeStmtIgnored bool
}

var (
	authorizeTableMaintenanceFunc    = authorizeTableMaintenance
	resolveTableMaintenanceTableFunc = resolveTableMaintenanceTable
	validateMaintenanceViewFunc      = validateMaintenanceView
	computeTableChecksumHook         func(*Session, *ExecCtx, tableMaintenanceTarget, *plan.TableDef) (uint64, error)
)

func isTableMaintenanceStmt(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.CheckTableStmt, *tree.OptimizeTableStmt, *tree.RepairTableStmt, *tree.ChecksumTableStmt:
		return true
	default:
		return false
	}
}

func maintenanceStmtName(stmt tree.Statement) string {
	switch stmt.(type) {
	case *tree.CheckTableStmt:
		return "CHECK TABLE"
	case *tree.OptimizeTableStmt:
		return "OPTIMIZE TABLE"
	case *tree.RepairTableStmt:
		return "REPAIR TABLE"
	case *tree.ChecksumTableStmt:
		return "CHECKSUM TABLE"
	default:
		return "table maintenance statement"
	}
}

func handleCheckTableStmt(ses FeSession, execCtx *ExecCtx, stmt *tree.CheckTableStmt) error {
	ses.EnterFPrint(FPHandleCheckTableStmt)
	defer ses.ExitFPrint(FPHandleCheckTableStmt)
	return handleTableMaintenanceStatus(ses, execCtx, stmt, stmt.Tables, "check", false, true)
}

func handleOptimizeTableStmt(ses FeSession, execCtx *ExecCtx, stmt *tree.OptimizeTableStmt) error {
	ses.EnterFPrint(FPHandleOptimizeTableStmt)
	defer ses.ExitFPrint(FPHandleOptimizeTableStmt)
	return handleTableMaintenanceStatus(ses, execCtx, stmt, stmt.Tables, "optimize", true, false)
}

func handleRepairTableStmt(ses FeSession, execCtx *ExecCtx, stmt *tree.RepairTableStmt) error {
	ses.EnterFPrint(FPHandleRepairTableStmt)
	defer ses.ExitFPrint(FPHandleRepairTableStmt)
	return handleTableMaintenanceStatus(ses, execCtx, stmt, stmt.Tables, "repair", true, false)
}

func authorizeMaintenanceDispatch(
	ctx context.Context,
	ses FeSession,
	stmt tree.Statement,
	targets []tableMaintenanceTarget,
	requireInsert bool,
	allowView bool,
) error {
	if clientSes, ok := ses.(*Session); ok {
		return authorizeTableMaintenanceFunc(ctx, clientSes, stmt, targets, requireInsert, allowView)
	}
	return authorizeTableMaintenanceForSession(ctx, ses, stmt, targets, requireInsert, allowView)
}

func resolveMaintenanceTableDispatch(
	ses FeSession,
	ctx context.Context,
	target tableMaintenanceTarget,
) (*plan.ObjectRef, *plan.TableDef, bool, error) {
	if clientSes, ok := ses.(*Session); ok {
		return resolveTableMaintenanceTableFunc(clientSes, ctx, target)
	}
	return resolveTableMaintenanceTableForSession(ses, ctx, target)
}

func validateMaintenanceViewDispatch(
	ses FeSession,
	execCtx *ExecCtx,
	target tableMaintenanceTarget,
) error {
	if clientSes, ok := ses.(*Session); ok {
		return validateMaintenanceViewFunc(clientSes, execCtx, target)
	}
	return validateMaintenanceViewForSession(ses, execCtx, target)
}

func computeMaintenanceChecksumDispatch(
	ses FeSession,
	execCtx *ExecCtx,
	target tableMaintenanceTarget,
	def *plan.TableDef,
) (uint64, error) {
	if clientSes, ok := ses.(*Session); ok && computeTableChecksumHook != nil {
		return computeTableChecksumHook(clientSes, execCtx, target, def)
	}
	return computeTableChecksumForSession(ses, execCtx, target, def)
}

func handleTableMaintenanceStatus(
	ses FeSession,
	execCtx *ExecCtx,
	stmt tree.Statement,
	tables tree.TableNames,
	op string,
	requireInsert bool,
	allowView bool,
) error {
	if tcc := ses.GetTxnCompileCtx(); tcc != nil {
		defer tcc.SetExecCtx(execCtx)
		tcc.SetExecCtx(execCtx)
	}

	targets, err := resolveTableMaintenanceTargetsForSession(execCtx.reqCtx, ses, stmt, tables)
	if err != nil {
		return err
	}
	if err = authorizeMaintenanceDispatch(execCtx.reqCtx, ses, stmt, targets, requireInsert, allowView); err != nil {
		return err
	}

	rows := make([][4]string, 0, len(targets)*2)
	for _, target := range targets {
		if target.missingDefaultDB {
			rows = append(rows,
				[4]string{target.displayName, op, "Error", "No database selected"},
				[4]string{target.displayName, op, "status", "Operation failed"},
			)
			continue
		}
		prevActive, prevTxn := snapshotMaintenanceTxn(ses)
		_, def, exists, resolveErr := resolveMaintenanceTableDispatch(ses, execCtx.reqCtx, target)
		if resolveErr != nil {
			if isFatalMaintenanceFailure(execCtx.reqCtx, ses, prevActive, prevTxn, resolveErr, true) {
				return resolveErr
			}
			rows = append(rows,
				[4]string{target.displayName, op, "Error", resolveErr.Error()},
				[4]string{target.displayName, op, "status", "Operation failed"},
			)
			continue
		}
		if !exists {
			rows = append(rows,
				[4]string{target.displayName, op, "Error", fmt.Sprintf("Table '%s' doesn't exist", target.displayName)},
				[4]string{target.displayName, op, "status", "Operation failed"},
			)
			continue
		}
		if isMaintenanceView(def) {
			if !allowView {
				rows = append(rows,
					[4]string{target.displayName, op, "Error", fmt.Sprintf("'%s' is not BASE TABLE", target.displayName)},
					[4]string{target.displayName, op, "status", "Operation failed"},
				)
				continue
			}
			prevActive, prevTxn := snapshotMaintenanceTxn(ses)
			if viewErr := validateMaintenanceViewDispatch(ses, execCtx, target); viewErr != nil {
				if isFatalMaintenanceFailure(execCtx.reqCtx, ses, prevActive, prevTxn, viewErr, false) {
					return viewErr
				}
				rows = append(rows,
					[4]string{
						target.displayName,
						op,
						"Error",
						fmt.Sprintf("View '%s' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them: %s", target.displayName, viewErr.Error()),
					},
					[4]string{target.displayName, op, "error", "Corrupt"},
				)
				continue
			}
			rows = append(rows, [4]string{target.displayName, op, "status", "OK"})
			continue
		}

		switch op {
		case "optimize":
			rows = append(rows,
				[4]string{target.displayName, op, "note", optimizeRecreateAnalyzeMsg},
				[4]string{target.displayName, op, "status", "OK"},
			)
		case "repair":
			rows = append(rows, [4]string{target.displayName, op, "note", repairUnsupportedEngineMsg})
		default:
			rows = append(rows, [4]string{target.displayName, op, "status", "OK"})
		}
	}

	mrs := buildAnalyzeStatusResultSet(rows)
	return publishTableMaintenanceResultSet(execCtx.reqCtx, ses, mrs)
}

func handleChecksumTableStmt(ses FeSession, execCtx *ExecCtx, stmt *tree.ChecksumTableStmt) error {
	ses.EnterFPrint(FPHandleChecksumTableStmt)
	defer ses.ExitFPrint(FPHandleChecksumTableStmt)

	if tcc := ses.GetTxnCompileCtx(); tcc != nil {
		defer tcc.SetExecCtx(execCtx)
		tcc.SetExecCtx(execCtx)
	}

	targets, err := resolveTableMaintenanceTargetsForSession(execCtx.reqCtx, ses, stmt, stmt.Tables)
	if err != nil {
		return err
	}
	if err = authorizeMaintenanceDispatch(execCtx.reqCtx, ses, stmt, targets, false, true); err != nil {
		return err
	}

	type warningDiagnosticPublisher interface {
		NewWarningDiagnosticBatch() *process.WarningDiagnosticBatch
		PublishWarningDiagnosticBatch(*process.WarningDiagnosticBatch)
	}
	warnPub, _ := ses.(warningDiagnosticPublisher)
	var warnings *process.WarningDiagnosticBatch
	addWarning := func(code uint16, msg string) {
		if warnPub == nil {
			return
		}
		if warnings == nil {
			warnings = warnPub.NewWarningDiagnosticBatch()
		}
		if warnings != nil {
			warnings.AddWarning(code, func() string { return msg })
		}
	}

	rows := make([]checksumTableRow, 0, len(targets))
	for _, target := range targets {
		if target.missingDefaultDB {
			rows = append(rows, checksumTableRow{table: target.displayName, isNull: true})
			addWarning(moerr.ER_NO_DB_ERROR, "No database selected")
			continue
		}
		if tcc := ses.GetTxnCompileCtx(); tcc != nil {
			tcc.SetExecCtx(execCtx)
		}
		prevActive, prevTxn := snapshotMaintenanceTxn(ses)
		_, def, exists, resolveErr := resolveMaintenanceTableDispatch(ses, execCtx.reqCtx, target)
		if resolveErr != nil {
			if isFatalMaintenanceFailure(execCtx.reqCtx, ses, prevActive, prevTxn, resolveErr, true) {
				if warnings != nil {
					warnings.Discard()
				}
				return resolveErr
			}
			rows = append(rows, checksumTableRow{table: target.displayName, isNull: true})
			addWarning(maintenanceWarningCode(resolveErr), resolveErr.Error())
			continue
		}
		if !exists {
			rows = append(rows, checksumTableRow{table: target.displayName, isNull: true})
			addWarning(moerr.ER_NO_SUCH_TABLE, fmt.Sprintf("Table '%s' doesn't exist", target.displayName))
			continue
		}
		if isMaintenanceView(def) {
			rows = append(rows, checksumTableRow{table: target.displayName, isNull: true})
			addWarning(moerr.ER_WRONG_OBJECT, fmt.Sprintf("'%s' is not BASE TABLE", target.displayName))
			continue
		}
		if stmt.Option == tree.ChecksumTableOptionQuick {
			// MySQL 8.0 returns NULL for QUICK when a storage engine does not
			// maintain a live precomputed table checksum, without scanning rows.
			rows = append(rows, checksumTableRow{table: target.displayName, isNull: true})
			continue
		}

		prevActive, prevTxn = snapshotMaintenanceTxn(ses)
		checksum, checksumErr := computeMaintenanceChecksumDispatch(ses, execCtx, target, def)
		if checksumErr != nil {
			if isFatalMaintenanceFailure(execCtx.reqCtx, ses, prevActive, prevTxn, checksumErr, true) {
				if warnings != nil {
					warnings.Discard()
				}
				return checksumErr
			}
			rows = append(rows, checksumTableRow{table: target.displayName, isNull: true})
			addWarning(maintenanceWarningCode(checksumErr), checksumErr.Error())
			continue
		}
		rows = append(rows, checksumTableRow{table: target.displayName, checksum: checksum})
	}

	if warnings != nil && warnPub != nil {
		warnPub.PublishWarningDiagnosticBatch(warnings)
	}
	mrs := buildChecksumTableResultSet(rows)
	return publishTableMaintenanceResultSet(execCtx.reqCtx, ses, mrs)
}

func publishTableMaintenanceResultSet(ctx context.Context, ses FeSession, mrs *MysqlResultSet) error {
	switch s := ses.(type) {
	case *Session:
		s.SetMysqlResultSet(mrs)
		return trySaveQueryResult(ctx, s, mrs)
	case *backSession:
		s.SetMysqlResultSet(mrs)
		s.SetMysqlResultSetOfBackgroundTask(mrs)
		s.SaveResultSet()
		return nil
	default:
		ses.SetMysqlResultSet(mrs)
		return nil
	}
}

func resolveTableMaintenanceTargets(ctx context.Context, ses *Session, tables tree.TableNames) ([]tableMaintenanceTarget, error) {
	return resolveTableMaintenanceTargetsForSession(ctx, ses, nil, tables)
}

func resolveTableMaintenanceTargetsForSession(
	ctx context.Context,
	ses FeSession,
	stmt tree.Statement,
	tables tree.TableNames,
) ([]tableMaintenanceTarget, error) {
	if len(tables) == 0 {
		return nil, moerr.NewInvalidInput(ctx, "table maintenance statement requires at least one table")
	}
	defaultDB := ""
	if tcc := ses.GetTxnCompileCtx(); tcc != nil {
		defaultDB = tcc.DefaultDatabase()
	} else {
		defaultDB = ses.GetDatabaseName()
	}

	hasQualified := false
	for _, tbl := range tables {
		if tbl == nil {
			return nil, moerr.NewInvalidInput(ctx, "table maintenance statement contains nil table")
		}
		if tbl.AtTsExpr != nil || tbl.IcebergRef != nil {
			return nil, moerr.NewNotSupportedf(ctx, "time-travel or iceberg ref qualifier on %s", maintenanceStmtName(stmt))
		}
		if string(tbl.Schema()) != "" {
			hasQualified = true
		}
	}

	targets := make([]tableMaintenanceTarget, 0, len(tables))
	for _, tbl := range tables {
		dbName := string(tbl.Schema())
		if dbName == "" {
			dbName = defaultDB
		}
		tblName := string(tbl.Name())
		if dbName == "" {
			if !hasQualified {
				return nil, moerr.NewNoDB(ctx)
			}
			targets = append(targets, tableMaintenanceTarget{
				table:            tbl,
				tblName:          tblName,
				displayName:      tblName,
				missingDefaultDB: true,
			})
			continue
		}
		targets = append(targets, tableMaintenanceTarget{
			table:       tbl,
			dbName:      dbName,
			tblName:     tblName,
			displayName: dbName + "." + tblName,
		})
	}
	return targets, nil
}

func snapshotMaintenanceTxn(ses FeSession) (bool, TxnOperator) {
	if ses == nil || ses.GetTxnHandler() == nil {
		return false, nil
	}
	th := ses.GetTxnHandler()
	return th.InActiveTxn(), th.GetTxn()
}

func maintenanceTxnTerminated(ses FeSession, prevActive bool, prevTxn TxnOperator) bool {
	if !prevActive || ses == nil {
		return false
	}
	th := ses.GetTxnHandler()
	if th == nil || !th.InActiveTxn() {
		return true
	}
	curTxn := th.GetTxn()
	return prevTxn != nil && curTxn != prevTxn
}

func isFatalMaintenanceFailure(
	ctx context.Context,
	ses FeSession,
	prevActive bool,
	prevTxn TxnOperator,
	err error,
	respectRollbackOnError bool,
) bool {
	if err == nil {
		return false
	}
	if isFatalMaintenanceError(ctx, err) {
		return true
	}
	if respectRollbackOnError && sessionRollsBackTxnOnError(ses, err) {
		return true
	}
	return maintenanceTxnTerminated(ses, prevActive, prevTxn)
}

func isFatalMaintenanceError(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if isErrorRollbackWholeTxn(err) {
		return true
	}
	var me *moerr.Error
	if errors.As(err, &me) && me != nil {
		switch me.ErrorCode() {
		case moerr.ErrQueryInterrupted,
			moerr.ErrTxnClosed,
			moerr.ErrTxnNeedRetry,
			moerr.ErrTxnNeedRetryWithDefChanged,
			moerr.ErrTxnWWConflict,
			moerr.ErrTxnRWConflict,
			moerr.ErrTxnUnknown,
			moerr.ErrRPCTimeout,
			moerr.ErrCantExecuteInReadOnlyTransaction:
			return true
		case moerr.ErrInternal:
			msg := me.Error()
			if strings.Contains(msg, "do not have privilege") || strings.Contains(msg, "missing compiler context") {
				return true
			}
		}
	}
	return false
}

func maintenanceWarningCode(err error) uint16 {
	var moErr *moerr.Error
	if errors.As(err, &moErr) && moErr.MySQLCode() != 0 {
		return moErr.MySQLCode()
	}
	return moerr.ER_UNKNOWN_ERROR
}

func authorizeTableMaintenance(
	ctx context.Context,
	ses *Session,
	stmt tree.Statement,
	targets []tableMaintenanceTarget,
	requireInsert bool,
	allowViewGrant bool,
) error {
	return authorizeTableMaintenanceForSession(ctx, ses, stmt, targets, requireInsert, allowViewGrant)
}

func authorizeTableMaintenanceForSession(
	ctx context.Context,
	ses FeSession,
	stmt tree.Statement,
	targets []tableMaintenanceTarget,
	requireInsert bool,
	allowViewGrant bool,
) error {
	if ses == nil {
		return nil
	}
	if pu := getPu(ses.GetService()); pu != nil && pu.SV.SkipCheckPrivilege {
		return nil
	}

	authSes, protectedPolicy, skip := resolveMaintenanceAuthContext(ses)
	if skip || authSes == nil || authSes.GetTenantInfo() == nil {
		return nil
	}

	if requireInsert {
		writeDBs := make([]string, 0, len(targets))
		for _, target := range targets {
			if target.missingDefaultDB {
				continue
			}
			if _, isTmp := ses.GetTempTable(target.dbName, target.tblName); isTmp {
				continue
			}
			writeDBs = append(writeDBs, target.dbName)
		}
		if len(writeDBs) > 0 {
			var allowed bool
			var err error
			if protectedPolicy != nil {
				owner := protectedPolicy.owner
				if owner == nil || !owner.GetFromRealUser() || canWriteProtectedDatabase(owner) {
					allowed = true
				} else {
					protected := protectedDatabaseSetFromString(owner, protectedPolicy.raw)
					allowed = checkProtectedDatabaseWriteWithSet(ctx, owner, protected, writeDBs...)
				}
			} else {
				allowed, err = checkProtectedDatabaseWrite(ctx, authSes, writeDBs...)
			}
			if err != nil {
				return err
			}
			if !allowed {
				return moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
			}
		}
	}

	for _, target := range targets {
		if target.missingDefaultDB {
			continue
		}
		if _, isTmp := ses.GetTempTable(target.dbName, target.tblName); isTmp {
			continue
		}
		ok, err := hasTableMaintenancePrivilege(ctx, authSes, stmt, target, requireInsert, allowViewGrant)
		if err != nil {
			return err
		}
		if !ok {
			return moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
		}
	}
	return nil
}

func resolveMaintenanceAuthContext(ses FeSession) (*Session, *derivedProtectedPolicy, bool) {
	switch s := ses.(type) {
	case *Session:
		if s == nil || s.skipAuthForSpecialUser() {
			return nil, nil, true
		}
		return s, nil, false
	case *backSession:
		if s == nil {
			return nil, nil, true
		}
		owner := upstreamUserSession(s)
		if owner == nil || owner.skipAuthForSpecialUser() {
			return nil, nil, true
		}
		return owner, s.protectedPolicy, false
	default:
		return nil, nil, true
	}
}

func hasTableMaintenancePrivilege(
	ctx context.Context,
	ses *Session,
	stmt tree.Statement,
	target tableMaintenanceTarget,
	requireInsert bool,
	allowViewGrant bool,
) (bool, error) {
	clusterTbl := isClusterTable(target.dbName, target.tblName)
	clusterOp := clusterTableSelect
	if requireInsert {
		clusterOp = clusterTableModify
	}

	tips := make(privilegeTipsArray, 0, 2)
	tips = append(tips, privilegeTips{
		typ:                   PrivilegeTypeSelect,
		objType:               objectTypeTable,
		databaseName:          target.dbName,
		tableName:             target.tblName,
		isClusterTable:        clusterTbl,
		clusterTableOperation: clusterOp,
	})
	if requireInsert {
		tips = append(tips, privilegeTips{
			typ:                   PrivilegeTypeInsert,
			objType:               objectTypeTable,
			databaseName:          target.dbName,
			tableName:             target.tblName,
			isClusterTable:        clusterTbl,
			clusterTableOperation: clusterOp,
		})
	}

	priv := determinePrivilegeSetOfStatement(stmt)
	convertPrivilegeTipsToPrivilege(priv, tips)
	ok, _, _, err := determineUserHasPrivilegeSet(ctx, ses, priv)
	if err != nil || ok {
		return ok, err
	}
	if !allowViewGrant || requireInsert {
		return false, nil
	}

	viewPriv := determinePrivilegeSetOfStatement(stmt)
	convertPrivilegeTipsToPrivilege(viewPriv, privilegeTipsArray{{
		typ:                   PrivilegeTypeSelect,
		objType:               objectTypeView,
		databaseName:          target.dbName,
		tableName:             target.tblName,
		isClusterTable:        clusterTbl,
		clusterTableOperation: clusterTableSelect,
	}})
	ok, _, _, err = determineUserHasPrivilegeSet(ctx, ses, viewPriv)
	return ok, err
}

func isMissingMaintenanceTableError(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.ErrBadDB)
}

func isMaintenanceView(def *plan.TableDef) bool {
	return def != nil && (def.TableType == catalog.SystemViewRel || def.ViewSql != nil)
}

func resolveTableMaintenanceTable(ses *Session, ctx context.Context, target tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
	return resolveTableMaintenanceTableForSession(ses, ctx, target)
}

func resolveTableMaintenanceTableForSession(ses FeSession, ctx context.Context, target tableMaintenanceTarget) (*plan.ObjectRef, *plan.TableDef, bool, error) {
	tcc := ses.GetTxnCompileCtx()
	if tcc == nil {
		return nil, nil, false, moerr.NewInternalError(ctx, "missing compiler context")
	}
	obj, def, err := tcc.Resolve(target.dbName, target.tblName, nil)
	if err != nil {
		if isMissingMaintenanceTableError(err) {
			return nil, nil, false, nil
		}
		return nil, nil, false, err
	}
	if def == nil {
		return nil, nil, false, nil
	}
	return obj, def, true, nil
}

func formatMaintenanceTableRef(ctx *tree.FmtCtx, target tableMaintenanceTarget) {
	ctx.WriteIdentifier(tree.Identifier(target.dbName))
	ctx.WriteByte('.')
	ctx.WriteIdentifier(tree.Identifier(target.tblName))
}

func validateMaintenanceView(ses *Session, execCtx *ExecCtx, target tableMaintenanceTarget) error {
	return validateMaintenanceViewForSession(ses, execCtx, target)
}

func validateMaintenanceViewForSession(ses FeSession, execCtx *ExecCtx, target tableMaintenanceTarget) error {
	tcc := ses.GetTxnCompileCtx()
	if tcc == nil {
		return moerr.NewInternalError(execCtx.reqCtx, "missing compiler context")
	}
	tcc.SetExecCtx(execCtx)
	defer func() {
		tcc.SetViews(nil)
		tcc.SetExecCtx(execCtx)
	}()

	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteIdentifier())
	fmtCtx.WriteString("select 1 from ")
	formatMaintenanceTableRef(fmtCtx, target)
	fmtCtx.WriteString(" limit 0")

	lctn := int64(1)
	if v, err := ses.GetSessionSysVar("lower_case_table_names"); err == nil {
		if n, ok := v.(int64); ok {
			lctn = n
		}
	}
	stmt, err := mysql.ParseOne(execCtx.reqCtx, fmtCtx.String(), lctn)
	if err != nil {
		return err
	}
	defer stmt.Free()

	_, err = plan2.BuildPlan(tcc, stmt, false)
	return err
}

func buildChecksumTableResultSet(rows []checksumTableRow) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	colTable := new(MysqlColumn)
	colTable.SetName("Table")
	colTable.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(colTable)

	colChecksum := new(MysqlColumn)
	colChecksum.SetName("Checksum")
	colChecksum.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	colChecksum.SetSigned(false)
	mrs.AddColumn(colChecksum)

	for _, r := range rows {
		if r.isNull {
			mrs.AddRow([]any{r.table, nil})
		} else {
			mrs.AddRow([]any{r.table, r.checksum})
		}
	}
	return mrs
}

func buildChecksumDerivedSQL(target tableMaintenanceTarget, cols tree.IdentifierList) string {
	ctx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteIdentifier())
	ctx.WriteString("select ")
	for i, ident := range cols {
		if i > 0 {
			ctx.WriteByte(',')
		}
		ctx.WriteIdentifier(ident)
	}
	ctx.WriteString(" from ")
	formatMaintenanceTableRef(ctx, target)
	return ctx.String()
}

func computeTableChecksum(ses *Session, outerExecCtx *ExecCtx, target tableMaintenanceTarget, def *plan.TableDef) (uint64, error) {
	return computeTableChecksumForSession(ses, outerExecCtx, target, def)
}

func computeTableChecksumForSession(ses FeSession, outerExecCtx *ExecCtx, target tableMaintenanceTarget, def *plan.TableDef) (uint64, error) {
	cols := make(tree.IdentifierList, 0, len(def.Cols))
	for _, col := range def.Cols {
		if !col.Hidden {
			cols = append(cols, tree.Identifier(col.GetOriginCaseName()))
		}
	}
	if len(cols) == 0 {
		return 0, nil
	}
	sql := buildChecksumDerivedSQL(target, cols)
	switch s := ses.(type) {
	case *Session:
		sql = inheritAnalyzeRewriteHint(outerExecCtx.sqlOfStmt, sql)
		return executeChecksumDerivedQuery(s, outerExecCtx, sql)
	case *backSession:
		return executeChecksumDerivedQueryInBack(s, outerExecCtx, sql)
	default:
		return 0, moerr.NewInternalError(outerExecCtx.reqCtx, "unsupported session type for CHECKSUM TABLE")
	}
}

func snapshotStmtProfile(sp *process.StmtProfile) stmtProfileSnapshot {
	if sp == nil {
		return stmtProfileSnapshot{}
	}
	rtStmtType, rtQueryType, rtIgnored := sp.GetStatementRuntimeProfile()
	return stmtProfileSnapshot{
		sqlSourceType:      sp.GetSqlSourceType(),
		txnID:              sp.GetTxnId(),
		stmtID:             sp.GetStmtId(),
		stmtType:           sp.GetStmtType(),
		queryType:          sp.GetQueryType(),
		queryStart:         sp.GetQueryStart(),
		sqlOfStmt:          sp.GetSqlOfStmt(),
		runtimeStmtType:    rtStmtType,
		runtimeQueryType:   rtQueryType,
		runtimeStmtIgnored: rtIgnored,
	}
}

func restoreStmtProfile(sp *process.StmtProfile, snap stmtProfileSnapshot) {
	if sp == nil {
		return
	}
	sp.SetSqlSourceType(snap.sqlSourceType)
	sp.SetTxnId(snap.txnID[:])
	sp.SetStmtId(snap.stmtID)
	sp.SetStmtType(snap.stmtType)
	sp.SetQueryType(snap.queryType)
	sp.SetQueryStart(snap.queryStart)
	sp.SetSqlOfStmt(snap.sqlOfStmt)
	sp.SetStatementRuntimeProfile(snap.runtimeStmtType, snap.runtimeQueryType, snap.runtimeStmtIgnored)
}

func executeChecksumDerivedQuery(ses *Session, outerExecCtx *ExecCtx, sql string) (uint64, error) {
	prevInsideStmt := ses.ReplaceDerivedStmt(true)
	prevQueryInProgress := ses.GetQueryInProgress()
	prevSQL := ses.GetSql()
	prevAST := ses.ast
	prevProfile := snapshotStmtProfile(ses.GetStmtProfile())
	prevQueryIDs := append([]string(nil), ses.queryId...)
	prevMRS := ses.GetMysqlResultSet()
	prevRS := ses.rs
	prevPlan := ses.p
	prevBlockIdx := ses.blockIdx
	prevQueryRowCount := ses.queryRowCount
	prevSavedRowCount := ses.savedRowCount
	prevCurResultSize := ses.curResultSize

	liveResponder := ses.GetResponser()
	proto := newChecksumDerivedProtocol(liveResponder)
	ses.ReplaceResponser(&analyzeDerivedResponder{
		MysqlResp: NewMysqlResp(proto),
		live:      liveResponder,
	})

	tempExecCtx := ExecCtx{ses: ses, reqCtx: outerExecCtx.reqCtx}
	tempExecCtx.inheritAuthorizationSnapshot(outerExecCtx)

	defer func() {
		tempExecCtx.Close()
		ses.ReplaceResponser(liveResponder)
		ses.ReplaceDerivedStmt(prevInsideStmt)
		if outerExecCtx.reqCtx == nil || outerExecCtx.reqCtx.Err() == nil {
			ses.SetQueryInProgress(prevQueryInProgress)
		}
		ses.SetSql(prevSQL)
		ses.ast = prevAST
		restoreStmtProfile(ses.GetStmtProfile(), prevProfile)
		ses.queryId = prevQueryIDs
		ses.SetMysqlResultSet(prevMRS)
		ses.rs = prevRS
		ses.p = prevPlan
		ses.blockIdx = prevBlockIdx
		ses.queryRowCount = prevQueryRowCount
		ses.savedRowCount = prevSavedRowCount
		ses.curResultSize = prevCurResultSize
		if tcc := ses.GetTxnCompileCtx(); tcc != nil {
			tcc.SetExecCtx(outerExecCtx)
		}
		if outerExecCtx.proc != nil {
			outerExecCtx.proc.SetStmtProfile(&ses.stmtProfile)
			outerExecCtx.proc.ReplaceTopCtx(outerExecCtx.reqCtx)
		}
	}()

	policy := &rewritePolicySnapshot{enabled: outerExecCtx.rewriteEnabled}
	if outerExecCtx.input != nil && outerExecCtx.input.rewritePolicy != nil {
		policy = outerExecCtx.input.rewritePolicy
	}
	derivedInput := &UserInput{
		sql:                       sql,
		internalSQLSource:         true,
		rewritePolicy:             policy,
		rewritePolicyMaterialized: true,
	}

	if err := doComQuery(ses, &tempExecCtx, derivedInput); err != nil {
		return 0, err
	}
	return proto.Checksum(), nil
}

func executeChecksumDerivedQueryInBack(backSes *backSession, outerExecCtx *ExecCtx, sql string) (uint64, error) {
	var txnOp TxnOperator
	if th := backSes.GetTxnHandler(); th != nil {
		txnOp = th.GetTxn()
	}

	var sum atomic.Uint64
	cb := func(_ FeSession, _ *ExecCtx, bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat == nil || bat.RowCount() == 0 {
			return nil
		}
		sum.Add(checksumBatch(bat))
		return nil
	}

	childExec := backSes.InitBackExec(txnOp, backSes.GetDatabaseName(), cb)
	defer childExec.Close()
	if be, ok := childExec.(*backExec); ok && be.backSes != nil {
		be.backSes.ReplaceDerivedStmt(true)
	}
	if err := childExec.Exec(outerExecCtx.reqCtx, sql); err != nil {
		return 0, err
	}
	return uint64(uint32(sum.Load())), nil
}

// checksumDerivedProtocol streams result batches from the derived SELECT and
// accumulates a row-order-independent uint32-mod CRC32 sum in O(1) memory.
type checksumDerivedProtocol struct {
	*analyzeDerivedProtocol
	sum atomic.Uint64
}

func newChecksumDerivedProtocol(live Responser) *checksumDerivedProtocol {
	return &checksumDerivedProtocol{
		analyzeDerivedProtocol: &analyzeDerivedProtocol{
			internalProtocol: &internalProtocol{
				result:      &internalExecResult{},
				stashResult: false,
			},
			live: live,
		},
	}
}

func (p *checksumDerivedProtocol) Write(_ *ExecCtx, _ *perfcounter.CounterSet, bat *batch.Batch) error {
	if bat == nil || bat.RowCount() == 0 {
		return nil
	}
	p.sum.Add(checksumBatch(bat))
	return nil
}

func (p *checksumDerivedProtocol) Checksum() uint64 {
	return uint64(uint32(p.sum.Load()))
}

var _ MysqlRrWr = (*checksumDerivedProtocol)(nil)

// checksumBatch computes the sum of per-row IEEE CRC32 hashes across all rows
// in bat. Summing modulo 2^32 is commutative and associative (row-order
// independent) while preserving multiplicity of duplicate rows.
func checksumBatch(bat *batch.Batch) uint64 {
	if bat == nil || bat.RowCount() == 0 {
		return 0
	}
	var sum uint64
	rowCount := bat.RowCount()
	var buf [16]byte
	for r := 0; r < rowCount; r++ {
		var rowCRC uint32
		for _, vec := range bat.Vecs {
			rowCRC = updateChecksumForCell(rowCRC, vec, r, &buf)
		}
		sum += uint64(rowCRC)
	}
	return sum
}

func updateChecksumForCell(crc uint32, vec *vector.Vector, rowIdx int, buf *[16]byte) uint32 {
	if vec == nil || vec.IsConstNull() {
		buf[0] = 0x00
		return crc32.Update(crc, crc32.IEEETable, buf[:1])
	}
	idx := rowIdx
	if vec.IsConst() {
		idx = 0
	}
	if vec.GetNulls().Contains(uint64(idx)) {
		buf[0] = 0x00
		return crc32.Update(crc, crc32.IEEETable, buf[:1])
	}

	buf[0] = 0x01
	crc = crc32.Update(crc, crc32.IEEETable, buf[:1])

	switch vec.GetType().Oid {
	case types.T_float32:
		v := vector.GetFixedAtNoTypeCheck[float32](vec, idx)
		if v == 0 {
			v = 0
		}
		binary.LittleEndian.PutUint64(buf[:8], 4)
		binary.LittleEndian.PutUint32(buf[8:12], math.Float32bits(v))
		return crc32.Update(crc, crc32.IEEETable, buf[:12])
	case types.T_float64:
		v := vector.GetFixedAtNoTypeCheck[float64](vec, idx)
		if v == 0 {
			v = 0
		}
		binary.LittleEndian.PutUint64(buf[:8], 8)
		binary.LittleEndian.PutUint64(buf[8:16], math.Float64bits(v))
		return crc32.Update(crc, crc32.IEEETable, buf[:16])
	case types.T_decimal64:
		s := vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, idx).Format(vec.GetType().Scale)
		return updateChecksumLengthPrefixedString(crc, s, buf)
	case types.T_decimal128:
		s := vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, idx).Format(vec.GetType().Scale)
		return updateChecksumLengthPrefixedString(crc, s, buf)
	case types.T_decimal256:
		s := vector.GetFixedAtNoTypeCheck[types.Decimal256](vec, idx).Format(vec.GetType().Scale)
		return updateChecksumLengthPrefixedString(crc, s, buf)
	default:
		raw := vec.GetRawBytesAt(idx)
		binary.LittleEndian.PutUint64(buf[:8], uint64(len(raw)))
		crc = crc32.Update(crc, crc32.IEEETable, buf[:8])
		if len(raw) > 0 {
			crc = crc32.Update(crc, crc32.IEEETable, raw)
		}
		return crc
	}
}

func updateChecksumLengthPrefixedString(crc uint32, s string, buf *[16]byte) uint32 {
	binary.LittleEndian.PutUint64(buf[:8], uint64(len(s)))
	crc = crc32.Update(crc, crc32.IEEETable, buf[:8])
	if len(s) > 0 {
		crc = crc32.Update(crc, crc32.IEEETable, []byte(s))
	}
	return crc
}
