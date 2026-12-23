// Copyright 2025 Matrix Origin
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
	"fmt"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	injectedError = "injected table clone error"
)

const (
	dataBranchLevel_Table    = "table"
	dataBranchLevel_Database = "database"
	dataBranchLevel_Account  = "account"
)

const (
	insertIntoBranchMetadataSql = `insert into %s.%s values`
	scanBranchMetadataSql       = `select * from %s.%s`
)

type cloneReceipt struct {
	dstDb  string
	dstTbl string
	srcDb  string
	srcTbl string
	// this valid only when the snapshot is nil
	snapshotTS int64
	snapshot   *plan.Snapshot

	opAccount  uint32
	toAccount  uint32
	srcAccount uint32

	// Resolved identifiers used by branch bookkeeping. They are populated by
	// updateBranchMetaTable so the matching branch-protect snapshot insert can
	// reuse them without a second catalog round-trip.
	srcTableID     uint64
	dstTableID     uint64
	srcAccountName string

	// Prepared before timestamp revalidation can lock the global DAG.
	timestampOrigins map[restoreTableIdentity]pickRestoreOrigin
}

type dataBranchCloneLockCtxKey struct{}

func shouldLockDataBranchCloneSource(snapshot *plan.Snapshot) bool {
	// A named snapshot already publishes a durable historical owner before the
	// clone runs. Timestamp hints carry only TS/Tenant, so they still need the
	// live source-row lock to serialize metadata publication with COPY ALTER.
	return snapshot == nil || snapshot.ExtraInfo == nil
}

func isTimestampDataBranchCloneSource(snapshot *plan.Snapshot) bool {
	return snapshot != nil && snapshot.TS != nil && snapshot.ExtraInfo == nil
}

func shouldRevalidateTimestampDataBranchCloneSource(
	ctx context.Context,
	snapshot *plan.Snapshot,
) bool {
	dataBranchClone, _ := ctx.Value(dataBranchCloneLockCtxKey{}).(bool)
	return dataBranchClone && isTimestampDataBranchCloneSource(snapshot)
}

func shouldLockNamedDataBranchCloneSnapshot(
	ctx context.Context,
	snapshot *plan.Snapshot,
) bool {
	dataBranchClone, _ := ctx.Value(dataBranchCloneLockCtxKey{}).(bool)
	return dataBranchClone && snapshot != nil && snapshot.TS != nil &&
		snapshot.ExtraInfo != nil && snapshot.ExtraInfo.Name != ""
}

func namedDataBranchCloneSnapshotLockSQL(
	ctx context.Context,
	snapshotName string,
) (string, error) {
	if err := inputNameIsInvalid(ctx, snapshotName); err != nil {
		return "", err
	}
	return fmt.Sprintf(
		"%s where sname = '%s' for update",
		getSnapshotFormat, snapshotName,
	), nil
}

func validateNamedDataBranchCloneSnapshotRecord(
	snapshot *plan.Snapshot,
	record *snapshotRecord,
) error {
	if record == nil || snapshot == nil || snapshot.TS == nil || snapshot.ExtraInfo == nil ||
		record.snapshotName != snapshot.ExtraInfo.Name ||
		record.ts != snapshot.TS.PhysicalTime ||
		record.level != snapshot.ExtraInfo.Level ||
		record.objId != snapshot.ExtraInfo.ObjId ||
		record.kind == branchSnapshotKind {
		return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
	}
	return nil
}

func lockNamedDataBranchCloneSnapshot(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
) error {
	if !shouldLockNamedDataBranchCloneSnapshot(ctx, snapshot) {
		return nil
	}
	sql, err := namedDataBranchCloneSnapshotLockSQL(ctx, snapshot.ExtraInfo.Name)
	if err != nil {
		return err
	}
	records, err := getSnapshotRecords(ctx, bh, sql)
	if err != nil {
		return err
	}
	if len(records) != 1 {
		return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
	}
	return validateNamedDataBranchCloneSnapshotRecord(snapshot, records[0])
}

func validateTimestampDataBranchSourceIDs(
	selectedTableID, currentTableID uint64,
	dag *databranchutils.DataBranchDAG,
) error {
	if selectedTableID == currentTableID {
		return nil
	}
	if dag != nil {
		if _, _, _, ok := dag.FindLCA(selectedTableID, currentTableID); ok {
			return nil
		}
	}
	return moerr.NewInvalidInputNoCtx(
		"data branch: timestamp source generation is not connected to the current table",
	)
}

func validateTimestampDataBranchSourceAfterLock(
	snapshot *plan.Snapshot,
	resolveTableID func(*plan.Snapshot) (uint64, error),
	loadDAG func() (*databranchutils.DataBranchDAG, error),
) error {
	if !isTimestampDataBranchCloneSource(snapshot) {
		return nil
	}
	selectedTableID, err := resolveTableID(snapshot)
	if err != nil {
		return err
	}
	currentTableID, err := resolveTableID(nil)
	if err != nil {
		return err
	}
	if selectedTableID == currentTableID {
		return nil
	}
	dag, err := loadDAG()
	if err != nil {
		return err
	}
	return validateTimestampDataBranchSourceIDs(selectedTableID, currentTableID, dag)
}

// prepareTimestampDataBranchCloneSources reads origins for every selected table
// before revalidation of the first table can acquire the transaction-held DAG lock.
func prepareTimestampDataBranchCloneSources(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	tables []*tableInfo,
	resolve func(*tableInfo, *plan.Snapshot) (*plan.TableDef, error),
	loadDAG func() (*databranchutils.DataBranchDAG, error),
) (map[restoreTableIdentity]pickRestoreOrigin, error) {
	selected := make(map[*tableInfo]restoreTableIdentity, len(tables))
	ids := make([]uint64, 0, len(tables))
	if err := forEachCloneDatabaseSourceTable(tables, func(table *tableInfo) error {
		def, err := resolve(table, snapshot)
		if err != nil {
			return err
		}
		identity := cloneSourceIdentity(def)
		selected[table] = identity
		ids = append(ids, identity.logical)
		return nil
	}); err != nil {
		return nil, err
	}
	origins, err := readBranchRestoreOriginsByID(ctx, bh, types.TimestampToTS(*snapshot.TS), ids)
	if err != nil {
		return nil, err
	}
	prepared := make(map[restoreTableIdentity]pickRestoreOrigin, len(selected))
	for _, table := range tables {
		identity, ok := selected[table]
		if !ok {
			continue
		}
		err := validateTimestampDataBranchSourceAfterLock(snapshot, func(at *plan.Snapshot) (uint64, error) {
			def, err := resolve(table, at)
			if err != nil {
				return 0, err
			}
			if at != nil && cloneSourceIdentity(def) != identity {
				return 0, moerr.NewInternalError(ctx, "data branch: timestamp source identity changed")
			}
			return def.TblId, nil
		}, loadDAG)
		if err != nil {
			return nil, err
		}
		prepared[identity] = origins[identity.logical]
	}
	return prepared, nil
}

func cloneSourceIdentity(def *plan.TableDef) restoreTableIdentity {
	logical := def.GetLogicalId()
	if logical == 0 {
		logical = def.GetTblId()
	}
	return restoreTableIdentity{def.GetTblId(), logical}
}

func revalidateTimestampDataBranchCloneSources(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	fromAccountID uint32,
	tables []*tableInfo,
) (map[restoreTableIdentity]pickRestoreOrigin, error) {
	if _, err := tryToIncreaseTxnPhysicalTS(ctx, cloneSnapshotTxnOperator(ses, bh)); err != nil {
		return nil, err
	}
	sourceCtx := defines.AttachAccountId(ctx, fromAccountID)
	tcc := ses.GetTxnCompileCtx()
	originalCtx := tcc.GetContext()
	tcc.SetContext(sourceCtx)
	defer tcc.SetContext(originalCtx)

	var dag *databranchutils.DataBranchDAG
	return prepareTimestampDataBranchCloneSources(ctx, bh, snapshot, tables,
		func(table *tableInfo, at *plan.Snapshot) (*plan.TableDef, error) {
			_, def, err := tcc.Resolve(table.dbName, table.tblName, at)
			if err == nil && def == nil {
				err = moerr.NewNoSuchTable(sourceCtx, table.dbName, table.tblName)
			}
			return def, err
		},
		func() (*databranchutils.DataBranchDAG, error) {
			if dag == nil {
				var err error
				dag, err = constructBranchDAGForUpdate(ctx, ses, bh)
				if err != nil {
					return nil, err
				}
			}
			return dag, nil
		})
}

func withDataBranchCloneSourceLock(
	snapshot *plan.Snapshot,
	lockSource func() error,
) error {
	if !shouldLockDataBranchCloneSource(snapshot) {
		return nil
	}
	return lockSource()
}

func withDataBranchCloneLockContext(
	proc *process.Process,
	ctx context.Context,
	lockRows func() error,
) error {
	oldCtx := proc.Ctx
	proc.Ctx = ctx
	defer func() {
		proc.Ctx = oldCtx
	}()
	return lockRows()
}

func lockDataBranchCloneSource(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	fromAccountID uint32,
	databaseName, tableName string,
) error {
	if locked, _ := ctx.Value(dataBranchCloneLockCtxKey{}).(bool); !locked {
		return nil
	}
	lockProc := newDataBranchCloneLockProcess(ctx, ses, bh)
	defer lockProc.Free()
	txnOp := lockProc.GetTxnOperator()
	if err := validateDataBranchCreateTxn(txnOp.Txn().IsPessimistic()); err != nil {
		return err
	}
	sourceCtx := defines.AttachAccountId(ctx, fromAccountID)
	eng := lockProc.GetSessionInfo().StorageEngine
	db, err := eng.Database(sourceCtx, catalog.MO_CATALOG, txnOp)
	if err != nil {
		return err
	}
	rel, err := db.Relation(sourceCtx, catalog.MO_TABLES, nil)
	if err != nil {
		return err
	}
	lockBat, err := dataBranchCloneCatalogLockBatch(
		lockProc, fromAccountID, databaseName, tableName,
	)
	if err != nil {
		return err
	}
	defer lockBat.Vecs[0].Free(lockProc.Mp())
	// ALTER locks this exact mo_tables composite key exclusively. A shared
	// catalog-row lock serializes source-ID/snapshot selection with ALTER while
	// allowing source-table DML and sibling branch clones to continue.
	return withDataBranchCloneLockContext(lockProc, sourceCtx, func() error {
		return lockop.LockRows(
			eng,
			lockProc,
			rel,
			rel.GetTableID(sourceCtx),
			lockBat,
			0,
			*lockBat.Vecs[0].GetType(),
			lock.LockMode_Shared,
			lock.Sharding_None,
			fromAccountID,
			// Pin mo_tables to the owner from the first source lock. The
			// clone later needs exact metadata locks in this same transaction.
			true,
		)
	})
}

func newDataBranchCloneLockProcess(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) *process.Process {
	outer := ses.proc
	lockProc := process.NewTopProcess(
		ctx,
		outer.Mp(),
		outer.Base.TxnClient,
		cloneSnapshotTxnOperator(ses, bh),
		outer.Base.FileService,
		outer.Base.LockService,
		outer.Base.QueryClient,
		outer.Base.Hakeeper,
		outer.Base.UdfService,
		outer.Base.Aicm,
		outer.Base.TaskService,
	)
	lockProc.Base.SessionInfo = outer.Base.SessionInfo
	return lockProc
}

func dataBranchCloneCatalogLockBatch(
	proc *process.Process,
	accountID uint32,
	databaseName, tableName string,
) (*batch.Batch, error) {
	inputs := make([]*vector.Vector, 3)
	defer func() {
		for _, input := range inputs {
			if input != nil {
				input.Free(proc.GetMPool())
			}
		}
	}()
	inputs[0] = vector.NewVec(types.T_uint32.ToType())
	if err := vector.AppendFixed(inputs[0], accountID, false, proc.GetMPool()); err != nil {
		return nil, err
	}
	for i, name := range []string{databaseName, tableName} {
		inputs[i+1] = vector.NewVec(types.T_varchar.ToType())
		if err := vector.AppendBytes(inputs[i+1], []byte(name), false, proc.GetMPool()); err != nil {
			return nil, err
		}
	}
	encoded, err := function.RunFunctionDirectly(
		proc, function.SerialFunctionEncodeID, inputs, 1,
	)
	if err != nil {
		return nil, err
	}
	bat := batch.NewWithSize(1)
	bat.SetVector(0, encoded)
	return bat, nil
}

func lockDataBranchCloneDatabaseSources(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	source cloneDatabaseSource,
) error {
	if locked, _ := ctx.Value(dataBranchCloneLockCtxKey{}).(bool); !locked {
		return nil
	}
	if !shouldLockDataBranchCloneSource(source.snapshot) {
		return nil
	}
	fromAccountID := source.opAccountId
	if source.snapshot != nil && source.snapshot.Tenant != nil {
		fromAccountID = source.snapshot.Tenant.TenantID
	}
	tables := append([]*tableInfo(nil), source.srcTblInfos...)
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].dbName != tables[j].dbName {
			return tables[i].dbName < tables[j].dbName
		}
		return tables[i].tblName < tables[j].tblName
	})
	for _, table := range tables {
		if table.typ == view {
			continue
		}
		if err := lockDataBranchCloneSource(
			ctx, ses, bh, fromAccountID, table.dbName, table.tblName,
		); err != nil {
			return err
		}
	}
	return nil
}

func forEachCloneDatabaseSourceTable(
	tables []*tableInfo,
	fn func(*tableInfo) error,
) error {
	for _, table := range tables {
		if table.typ == view {
			continue
		}
		if err := fn(table); err != nil {
			return err
		}
	}
	return nil
}

func cloneSnapshotTxnOperator(ses *Session, bh BackgroundExec) TxnOperator {
	back := bh.(*backExec)
	if back.backSes.forcePessimisticRC {
		return back.backSes.GetTxnHandler().GetTxn()
	}
	return ses.proc.GetTxnOperator()
}

var cloneSourceSnapshotHook atomic.Pointer[func(*Session)]

// SetCloneSourceSnapshotHookForTest coordinates source reads before a clone
// opens its private executor. Production leaves this process-local hook unset.
func SetCloneSourceSnapshotHookForTest(hook func(*Session)) func() {
	var next *func(*Session)
	if hook != nil {
		next = &hook
	}
	previous := cloneSourceSnapshotHook.Swap(next)
	return func() { cloneSourceSnapshotHook.Store(previous) }
}

func getBackExecutor(
	ctx context.Context,
	ses *Session,
	opts ...*BackgroundExecOption,
) (BackgroundExec, func(error) error, error) {

	var (
		err      error
		bh       BackgroundExec
		deferred func(error) error
	)

	// The session owns transaction mode. The process operator can be stale
	// immediately after BEGIN, and ByBegin does not cover autocommit=0.
	if ses.GetTxnHandler().InMultiStmtTransactionMode() {
		bh = ses.GetShareTxnBackgroundExec(ctx, false)
		bh.ClearExecResultSet()
		return bh, func(err error) error {
			bh.Close()
			return err
		}, nil
	}

	bh = ses.GetBackgroundExec(ctx, opts...)
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, "begin"); err != nil {
		bh.Close()
		return nil, nil, err
	}

	deferred = func(err2 error) error {
		err2 = finishTxn(ctx, bh, err2)
		bh.Close()
		return err2
	}

	return bh, deferred, nil
}

func resolveSnapshot(
	ses *Session, atTsExpr *tree.AtTimeStamp,
) (*plan.Snapshot, error) {

	var (
		err      error
		snapshot *plan.Snapshot
	)

	if atTsExpr != nil {
		builder := plan.NewQueryBuilder(plan2.Query_INSERT, ses.txnCompileCtx, false, true)
		if snapshot, err = builder.ResolveTsHint(atTsExpr); err != nil {
			return nil, err
		}
	}

	return snapshot, nil
}

func cloneTableRestoreSQL(stmt *tree.CloneTable, snapshotTS timestamp.Timestamp) string {
	restoreStmt := *stmt
	restoreStmt.ToAccountOpt = nil
	restoreStmt.CopyGrants = false
	if !snapshotTS.IsEmpty() {
		restoreStmt.SrcTable.AtTsExpr = newMoTimestampHint(snapshotTS)
	}
	return tree.StringWithOpts(
		&restoreStmt,
		dialect.MYSQL,
		tree.WithQuoteIdentifier(),
		tree.WithSingleQuoteString(),
	)
}

// Caller-owned transactions must read their own workspace rather than open a
// separate historical reader; autocommit carries the complete source fence.
func generatedCloneRestoreSnapshotTS(ses *Session, readTS timestamp.Timestamp) timestamp.Timestamp {
	if ses.GetTxnHandler().InMultiStmtTransactionMode() {
		return timestamp.Timestamp{}
	}
	return readTS
}

// Read selection is independent of the private RC transaction that owns target
// writes and lineage admission. DATA BRANCH retains its existing RC owner.
func cloneUsesCallerSISnapshot(ctx context.Context, ses *Session) bool {
	dataBranch, _ := ctx.Value(dataBranchCloneLockCtxKey{}).(bool)
	caller := ses.proc.GetTxnOperator()
	return !dataBranch && caller != nil && caller.Txn().Isolation == pbtxn.TxnIsolation_SI
}

func readCloneSourceSnapshot(ctx context.Context, ses *Session, bh BackgroundExec) (timestamp.Timestamp, error) {
	op := cloneSnapshotTxnOperator(ses, bh)
	if cloneUsesCallerSISnapshot(ctx, ses) {
		op = ses.proc.GetTxnOperator()
	}
	physical, err := tryToIncreaseTxnPhysicalTS(ctx, op)
	if err != nil {
		return timestamp.Timestamp{}, err
	}
	if op.Txn().Isolation == pbtxn.TxnIsolation_SI {
		return op.SnapshotTS(), nil
	}
	return timestamp.Timestamp{PhysicalTime: physical}, nil
}

func cloneTargetTableExists(ctx context.Context, bh BackgroundExec, dbName, tableName string, accountID uint32) (bool, error) {
	sql, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, dbName, tableName, accountID, timestamp.Timestamp{})
	if err != nil {
		return false, err
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return false, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	return execResultArrayHasData(erArray), nil
}

func newQualifiedCloneTableName(dbName, tblName string, atTsExpr *tree.AtTimeStamp) tree.TableName {
	return *tree.NewTableName(
		tree.Identifier(tblName),
		tree.ObjectNamePrefix{
			SchemaName:     tree.Identifier(dbName),
			ExplicitSchema: true,
		},
		atTsExpr,
	)
}

func getOpAndToAccountId(
	reqCtx context.Context,
	ses *Session,
	bh BackgroundExec,
	toAccountOpt *tree.ToAccountOpt,
	atTsExpr *tree.AtTimeStamp,
) (opAccountId, toAccountId uint32, snapshot *plan2.Snapshot, err error) {

	if snapshot, err = resolveSnapshot(ses, atTsExpr); err != nil {
		return 0, 0, nil, err
	}

	if opAccountId, err = defines.GetAccountId(reqCtx); err != nil {
		return 0, 0, nil, err
	}

	if toAccountOpt == nil {
		return opAccountId, opAccountId, snapshot, nil
	}

	if toAccountId, err = getAccountId(reqCtx, bh, toAccountOpt.AccountName.String()); err != nil {
		return 0, 0, nil, err
	}

	return opAccountId, toAccountId, snapshot, nil
}

type cloneAccountResolution struct {
	opAccountId uint32
	toAccountId uint32
	snapshot    *plan2.Snapshot
}

// Capture the user request before a clone adds any internal read fence.
func withCloneHistoricalContext(ctx context.Context, at *tree.AtTimeStamp) context.Context {
	if ctx.Value(tree.CloneHistoricalCtxKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, tree.CloneHistoricalCtxKey{}, at != nil)
}

// create table x.y clone r.s {MO_TS, SNAPSHOT}
// create table x.y clone r.s {MO_TS, SNAPSHOT} to account t
func handleCloneTable(
	execCtx *ExecCtx,
	ses *Session,
	stmt *tree.CloneTable,
	bh BackgroundExec,
	resolvedAccounts *cloneAccountResolution,
) (receipt cloneReceipt, err error) {

	var (
		ctx    context.Context
		reqCtx = execCtx.reqCtx

		deferred      func(error) error
		faultInjected bool

		snapshot   *plan2.Snapshot
		snapshotTS int64

		toAccountId   uint32
		opAccountId   uint32
		fromAccountId uint32
	)

	if reqCtx.Value(tree.CloneLevelCtxKey{}) == nil {
		reqCtx = context.WithValue(reqCtx, tree.CloneLevelCtxKey{}, tree.NormalCloneLevelTable)
	}
	reqCtx = withCloneHistoricalContext(reqCtx, stmt.SrcTable.AtTsExpr)

	if bh == nil {
		// do not open another transaction,
		// if the clone already executed within a transaction.
		if hook := cloneSourceSnapshotHook.Load(); hook != nil {
			(*hook)(ses)
		}
		if bh, deferred, err = getBackExecutor(reqCtx, ses); err != nil {
			return
		}

		defer func() {
			if deferred != nil {
				//if r := recover(); r != nil {
				//	err = moerr.ConvertPanicError(reqCtx, r)
				//}
				err = deferred(err)
			}
		}()
	}

	if resolvedAccounts != nil {
		opAccountId = resolvedAccounts.opAccountId
		toAccountId = resolvedAccounts.toAccountId
		snapshot = resolvedAccounts.snapshot
	} else {
		if opAccountId, toAccountId, snapshot, err = getOpAndToAccountId(
			reqCtx, ses, bh, stmt.ToAccountOpt, stmt.SrcTable.AtTsExpr,
		); err != nil {
			return
		}
	}

	if stmt.CopyGrants && stmt.ToAccountOpt != nil {
		err = moerr.NewInvalidInputNoCtx("COPY GRANTS cannot be used with TO ACCOUNT")
		return
	}

	if snapshot == nil && opAccountId != toAccountId {
		err = moerr.NewInternalErrorNoCtxf("clone table between different accounts need a snapshot")
		return
	}

	fromAccountId = opAccountId
	if snapshot != nil && snapshot.Tenant != nil {
		fromAccountId = snapshot.Tenant.TenantID
	}
	if stmt.CopyGrants && fromAccountId != toAccountId {
		err = moerr.NewInvalidInputNoCtx("COPY GRANTS cannot be used when cloning across accounts")
		return
	}

	if stmt.SrcTable.SchemaName == "" {
		// src acc = op acc
		// src acc = to acc
		// src != op acc and src != to acc
		if fromAccountId == opAccountId {
			stmt.SrcTable.SchemaName = tree.Identifier(ses.GetTxnCompileCtx().DefaultDatabase())
		}
	}

	if stmt.SrcTable.SchemaName == "" {
		err = moerr.NewInternalErrorNoCtxf(
			"no db selected for the src table %s", stmt.SrcTable.ObjectName)
		return
	}

	if stmt.CreateTable.Table.SchemaName == "" {
		if toAccountId == opAccountId {
			stmt.CreateTable.Table.SchemaName = tree.Identifier(ses.GetTxnCompileCtx().DefaultDatabase())
		}
	}

	if stmt.CreateTable.Table.SchemaName == "" {
		err = moerr.NewInternalErrorNoCtxf(
			"no db selected for the dst table %s", stmt.CreateTable.Table.ObjectName)
		return
	}

	oldDefault := bh.(*backExec).backSes.GetDatabaseName()
	bh.(*backExec).backSes.SetDatabaseName(ses.GetTxnCompileCtx().DefaultDatabase())
	defer func() {
		bh.(*backExec).backSes.SetDatabaseName(oldDefault)
	}()

	if isBannedDatabase(strings.ToLower(stmt.CreateTable.Table.SchemaName.String())) {
		err = moerr.NewInternalErrorNoCtxf("cannot clone data into system database")
		return
	}

	if opAccountId != sysAccountID && opAccountId != toAccountId {
		err = moerr.NewInternalErrorNoCtxf("only sys can clone table to another account")
		return
	}
	if resolvedAccounts == nil && !skipDataBranchPrivilegeCheck(ses) {
		_, err = authenticateDataBranchCreateTable(reqCtx, ses, &tree.DataBranchCreateTable{
			SrcTable: stmt.SrcTable, CreateTable: stmt.CreateTable, ToAccountOpt: stmt.ToAccountOpt,
		})
		if err != nil {
			return
		}
	}
	if err = lockNamedDataBranchCloneSnapshot(
		defines.AttachAccountId(reqCtx, fromAccountId), bh, snapshot,
	); err != nil {
		return
	}
	if err = withDataBranchCloneSourceLock(snapshot, func() error {
		return lockDataBranchCloneSource(
			reqCtx,
			ses,
			bh,
			fromAccountId,
			stmt.SrcTable.SchemaName.String(),
			stmt.SrcTable.ObjectName.String(),
		)
	}); err != nil {
		return
	}
	if shouldRevalidateTimestampDataBranchCloneSource(reqCtx, snapshot) {
		// The timestamp was resolved before waiting for the source-row lock.
		// Advance the RC snapshot while the lock is held, then ensure an ALTER
		// that won the lock either preserved a path to the selected generation
		// or causes this branch creation to fail before publishing metadata.
		receipt.timestampOrigins, err = revalidateTimestampDataBranchCloneSources(reqCtx, ses, bh, snapshot,
			fromAccountId, []*tableInfo{{
				dbName: stmt.SrcTable.SchemaName.String(), tblName: stmt.SrcTable.ObjectName.String(),
			}})
		if err != nil {
			return
		}
	}

	ctx = defines.AttachAccountId(reqCtx, toAccountId)

	var sql string
	var dstTableExistedBeforeRestore bool

	var readSnapshot timestamp.Timestamp
	if snapshot == nil {
		if readSnapshot, err = readCloneSourceSnapshot(reqCtx, ses, bh); err != nil {
			return
		}
		snapshotTS = readSnapshot.PhysicalTime
	}
	restoreSnapshotTS := generatedCloneRestoreSnapshotTS(ses, readSnapshot)
	sql = cloneTableRestoreSQL(stmt, restoreSnapshotTS)

	if stmt.CopyGrants && stmt.CreateTable.IfNotExists {
		if dstTableExistedBeforeRestore, err = cloneTargetTableExists(
			ctx,
			bh,
			stmt.CreateTable.Table.SchemaName.String(),
			stmt.CreateTable.Table.ObjectName.String(),
			toAccountId,
		); err != nil {
			return
		}
	}

	if err = bh.ExecRestore(ctx, sql, opAccountId, toAccountId); err != nil {
		return
	}

	if stmt.CopyGrants && !dstTableExistedBeforeRestore {
		copyGrantsSnapshotTS := restoreSnapshotTS
		if snapshot != nil && snapshot.TS != nil {
			copyGrantsSnapshotTS = *snapshot.TS
		}
		if err = copyTablePrivileges(ctx, ses, bh,
			stmt.SrcTable.SchemaName.String(), stmt.SrcTable.ObjectName.String(),
			stmt.CreateTable.Table.SchemaName.String(), stmt.CreateTable.Table.ObjectName.String(),
			fromAccountId, toAccountId, copyGrantsSnapshotTS,
		); err != nil {
			return
		}
	}

	receipt.srcDb = stmt.SrcTable.SchemaName.String()
	receipt.srcTbl = stmt.SrcTable.ObjectName.String()
	receipt.dstDb = stmt.CreateTable.Table.SchemaName.String()
	receipt.dstTbl = stmt.CreateTable.Table.ObjectName.String()
	receipt.snapshot = snapshot
	receipt.snapshotTS = snapshotTS
	receipt.toAccount = toAccountId
	receipt.opAccount = opAccountId
	receipt.srcAccount = fromAccountId

	if faultInjected, _ = objectio.LogCNCloneFailedInjected(
		stmt.CreateTable.Table.SchemaName.String(), stmt.CreateTable.Table.ObjectName.String(),
	); faultInjected {
		err = moerr.NewInternalErrorNoCtx(injectedError)
	}

	return
}

// create database x clone y {MO_TS, SNAPSHOT}
// create database x clone y {MO_TS, SNAPSHOT} to account t
func handleCloneDatabase(
	execCtx *ExecCtx,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.CloneDatabase,
) (receipts []cloneReceipt, err error) {
	return handleCloneDatabaseWithSource(execCtx, ses, bh, stmt, nil, false)
}

func handleCloneDatabaseWithSource(
	execCtx *ExecCtx,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.CloneDatabase,
	resolvedSource *cloneDatabaseSource,
	borrowedPrivateWorkspace bool,
) (receipts []cloneReceipt, err error) {

	var (
		reqCtx = execCtx.reqCtx

		deferred func(error) error

		ctx1 context.Context

		sortedViews []string

		snapshotTS   int64
		readSnapshot timestamp.Timestamp
		source       cloneDatabaseSource
	)

	oldDefault := ses.GetTxnCompileCtx().DefaultDatabase()
	defer func() {
		ses.GetTxnCompileCtx().SetDatabase(oldDefault)
	}()

	if reqCtx.Value(tree.CloneLevelCtxKey{}) == nil {
		reqCtx = context.WithValue(reqCtx, tree.CloneLevelCtxKey{}, tree.NormalCloneLevelDatabase)
	}
	reqCtx = withCloneHistoricalContext(reqCtx, stmt.AtTsExpr)

	if bh == nil {
		if hook := cloneSourceSnapshotHook.Load(); hook != nil {
			(*hook)(ses)
		}
		if bh, deferred, err = getBackExecutor(reqCtx, ses, &BackgroundExecOption{forcePessimisticRC: true}); err != nil {
			return
		}

		defer func() {
			if deferred != nil {
				if failure := recover(); failure != nil {
					err = moerr.ConvertPanicError(reqCtx, failure)
				}
				err = deferred(err)
			}
		}()
	}

	privateWorkspace := borrowedPrivateWorkspace || (deferred != nil && !ses.GetTxnHandler().InMultiStmtTransactionMode())
	if resolvedSource != nil {
		source = *resolvedSource
	} else {
		if source, err = collectCloneDatabaseSource(reqCtx, ses, bh, stmt, privateWorkspace); err != nil {
			return
		}
		if _, systemDB := sysDatabases[strings.ToLower(source.srcResolveDBName)]; systemDB && source.opAccountId != sysAccountID {
			err = moerr.NewInternalErrorNoCtxf("non-sys account cannot clone data from system database")
			return
		}
		// Plain CLONE and DATA BRANCH authorize the same resolved source set.
		if !skipDataBranchPrivilegeCheck(ses) {
			if _, err = authenticateDataBranchCreateDatabase(reqCtx, ses, &tree.DataBranchCreateDatabase{CloneDatabase: *stmt}); err != nil {
				return
			}
		}
		if _, err = authenticateDataBranchCreateDatabaseSourceTables(reqCtx, ses, &tree.DataBranchCreateDatabase{CloneDatabase: *stmt}, source); err != nil {
			return
		}
	}
	readSnapshot = source.readTS
	snapshotTS = readSnapshot.PhysicalTime
	fromAccountID := source.opAccountId
	if source.snapshot != nil && source.snapshot.Tenant != nil {
		fromAccountID = source.snapshot.Tenant.TenantID
	}
	if err = lockNamedDataBranchCloneSnapshot(
		defines.AttachAccountId(reqCtx, fromAccountID), bh, source.snapshot,
	); err != nil {
		return
	}
	if err = lockDataBranchCloneDatabaseSources(reqCtx, ses, bh, source); err != nil {
		return
	}
	var timestampOrigins map[restoreTableIdentity]pickRestoreOrigin
	if shouldRevalidateTimestampDataBranchCloneSource(reqCtx, source.snapshot) {
		timestampOrigins, err = revalidateTimestampDataBranchCloneSources(
			reqCtx, ses, bh, source.snapshot, fromAccountID, source.srcTblInfos,
		)
		if err != nil {
			return
		}
	}

	if source.hasFkCycle {
		oldForeignKeyChecks, getErr := ses.GetSessionSysVar("foreign_key_checks")
		if getErr != nil {
			return nil, getErr
		}
		outerEnabled, resolveErr := plan.ResolveForeignKeyChecks(reqCtx, func(string, bool, bool) (any, error) {
			return oldForeignKeyChecks, nil
		})
		if resolveErr != nil {
			return nil, resolveErr
		}
		reqCtx = context.WithValue(reqCtx, tree.CloneOuterForeignKeyChecksCtxKey{}, outerEnabled)
		if err = ses.SetSessionSysVar(reqCtx, "foreign_key_checks", int64(0)); err != nil {
			return nil, err
		}
		defer func() {
			restoreErr := ses.SetSessionSysVar(reqCtx, "foreign_key_checks", oldForeignKeyChecks)
			if err == nil {
				err = restoreErr
			}
		}()
	}

	ctx1 = defines.AttachAccountId(reqCtx, source.toAccountId)
	if err = bh.Exec(ctx1,
		fmt.Sprintf("create database %s", quoteIdentifierForSQL(stmt.DstDatabase.String())),
	); err != nil {
		return
	}

	if stmt.AtTsExpr == nil && readSnapshot.IsEmpty() {
		if readSnapshot, err = readCloneSourceSnapshot(reqCtx, ses, bh); err != nil {
			return
		}
		snapshotTS = readSnapshot.PhysicalTime
	}

	var indexBatch *compile.CloneIndexCatalogBatch
	var catalogProc *process.Process
	var independent []*tableInfo
	if privateWorkspace {
		back := bh.(*backExec).backSes
		catalogProc = newCloneCatalogProcess(ctx1, back)
		proc := catalogProc
		defer proc.Free()
		indexBatch = compile.NewCloneIndexCatalogBatch(ctx1, proc)
		defer indexBatch.Close()
		if source.snapshot == nil && source.opAccountId == source.toAccountId && proc.GetTxnOperator().Txn().IsPessimistic() {
			names := make([]string, 0, len(source.srcTblInfos))
			for _, info := range source.srcTblInfos {
				_, dependent := source.fkTableMap[genKey(info.dbName, info.tblName)]
				if info.parallelClone && !dependent {
					independent = append(independent, info)
					names = append(names, info.tblName)
				}
			}
			if len(independent) > 1 {
				sort.Strings(names)
				if err = compile.LockCloneTargetNames(proc, source.toAccountId, stmt.DstDatabase.String(), names); err != nil {
					return
				}
				// Refresh target admission without moving the source read boundary.
				if _, err = tryToIncreaseTxnPhysicalTS(reqCtx, proc.GetTxnOperator()); err != nil {
					return
				}
				bh.ClearExecResultSet()
				if err = bh.Exec(ctx1, "select 1 from mo_catalog.mo_foreign_keys where refer_db_name="+quoteSQLStringLiteral(stmt.DstDatabase.String())+" limit 1"); err != nil {
					return
				}
				references, readErr := getResultSet(ctx1, bh)
				if readErr != nil {
					err = readErr
					return
				}
				for _, result := range references {
					if result.GetRowCount() != 0 {
						independent = nil
						break
					}
				}
				bh.ClearExecResultSet()
			}
		}
		if snapshotTS != 0 && source.snapshot == nil && source.opAccountId == source.toAccountId {
			if storage, ok := proc.GetSessionInfo().StorageEngine.(*disttae.Engine); ok {
				names := make([]string, 0, len(source.srcTblInfos))
				for _, info := range source.srcTblInfos {
					if info.typ != view && info.relKind == catalog.SystemOrdinaryRel {
						names = append(names, info.tblName)
					}
				}
				if len(names) > 1 {
					readCtx, cancel := context.WithCancel(defines.AttachAccountId(reqCtx, fromAccountID))
					loaded := make(chan error, 1)
					snapshot := proc.GetTxnOperator().CloneSnapshotOp(readSnapshot)
					go func() {
						readErr, _ := ExecuteFuncWithRecover(func() error {
							return storage.LoadDatabaseCloneSources(readCtx, snapshot, source.srcResolveDBName, names)
						})
						loaded <- readErr
					}()
					defer func() {
						if err != nil {
							cancel()
						}
						readErr := <-loaded
						cancel()
						if err == nil {
							err = readErr
						}
					}()
				}
			}
		}
	}

	var fixedTableSnapshot *plan2.Snapshot
	restoreSnapshotTS := generatedCloneRestoreSnapshotTS(ses, readSnapshot)
	if timestampOrigins != nil {
		fixedTableSnapshot = source.snapshot
	} else if stmt.AtTsExpr == nil && !restoreSnapshotTS.IsEmpty() {
		fixedTableSnapshot, err = resolveSnapshot(ses, newMoTimestampHint(restoreSnapshotTS))
		if err != nil {
			return
		}
	}
	cloneTable := func(cloneCtx context.Context, executor BackgroundExec, dstDb, dstTbl, srcDb, srcTbl string, borrowWorkspace bool) (cloneReceipt, error) {
		bh := executor
		srcTable := newQualifiedCloneTableName(srcDb, srcTbl, stmt.AtTsExpr)
		if stmt.AtTsExpr == nil && !restoreSnapshotTS.IsEmpty() {
			srcTable.AtTsExpr = newMoTimestampHint(restoreSnapshotTS)
		}
		dstTable := newQualifiedCloneTableName(dstDb, dstTbl, nil)
		cloneStmt := &tree.CloneTable{
			SrcTable: srcTable,
			CreateTable: tree.CreateTable{
				Table:         dstTable,
				LikeTableName: srcTable,
				IsAsLike:      true,
			},
			ToAccountOpt: stmt.ToAccountOpt,
		}

		var (
			receipt     cloneReceipt
			tempExecCtx = &ExecCtx{
				// Database clone already holds every source-row lock in sorted
				// order, so nested table clones must not acquire them again.
				reqCtx: context.WithValue(cloneCtx, dataBranchCloneLockCtxKey{}, false),
			}
		)
		tableSnapshot := fixedTableSnapshot
		if tableSnapshot == nil {
			var resolveErr error
			tableSnapshot, resolveErr = resolveSnapshot(ses, cloneStmt.SrcTable.AtTsExpr)
			if resolveErr != nil {
				return receipt, resolveErr
			}
		}

		if borrowWorkspace {
			back := bh.(*backExec).backSes
			previous := back.ReplaceDerivedStmt(true)
			defer back.ReplaceDerivedStmt(previous)
		}

		var cloneErr error
		if receipt, cloneErr = handleCloneTable(
			tempExecCtx, ses, cloneStmt, bh, &cloneAccountResolution{
				opAccountId: source.opAccountId,
				toAccountId: source.toAccountId,
				snapshot:    tableSnapshot,
			},
		); cloneErr != nil {
			return receipt, cloneErr
		}

		receipt.timestampOrigins = timestampOrigins
		return receipt, nil
	}

	parallelDone := make(map[string]bool)
	if len(independent) > 1 {
		cloned, cloneErr := cloneIndependentDatabaseTables(reqCtx, bh.(*backExec), catalogProc, independent,
			func(ctx context.Context, worker BackgroundExec, table *tableInfo) (cloneReceipt, error) {
				return cloneTable(ctx, worker, stmt.DstDatabase.String(), table.tblName, stmt.SrcDatabase.String(), table.tblName, true)
			})
		if cloneErr != nil {
			err = cloneErr
			return
		}
		receipts = append(receipts, cloned...)
		for _, table := range independent {
			parallelDone[table.tblName] = true
		}
	}

	for _, srcTbl := range source.srcTblInfos {
		if parallelDone[srcTbl.tblName] {
			continue
		}

		key := genKey(srcTbl.dbName, srcTbl.tblName)
		if _, ok := source.fkTableMap[key]; ok {
			continue
		}

		if srcTbl.typ == view {
			continue
		}

		cloneCtx := reqCtx
		if indexBatch != nil && srcTbl.batchCloneIndexCatalog {
			cloneCtx = indexBatch.TableContext(cloneCtx)
		} else if err = indexBatch.Flush(); err != nil {
			return
		}
		receipt, cloneErr := cloneTable(
			cloneCtx, bh, stmt.DstDatabase.String(), srcTbl.tblName,
			stmt.SrcDatabase.String(), srcTbl.tblName, privateWorkspace && srcTbl.batchCloneIndexCatalog,
		)
		if cloneErr != nil {
			err = cloneErr
			return
		}
		receipts = append(receipts, receipt)
		if err = indexBatch.FinishTable(); err != nil {
			return
		}
	}
	if err = indexBatch.Flush(); err != nil {
		return
	}

	// clone foreign key related table
	for _, key := range source.sortedFkTbls {
		if tblInfo := source.fkTableMap[key]; tblInfo != nil {
			receipt, cloneErr := cloneTable(
				reqCtx, bh, stmt.DstDatabase.String(), tblInfo.tblName,
				stmt.SrcDatabase.String(), tblInfo.tblName, privateWorkspace && tblInfo.batchCloneIndexCatalog,
			)
			if cloneErr != nil {
				err = cloneErr
				return
			}
			receipts = append(receipts, receipt)
		}
	}

	// clone view table
	if len(source.viewMap) != 0 {
		if sortedViews, err = source.sortViews(reqCtx, ses, bh, restoreSnapshotTS); err != nil {
			return
		}

		var rewrittenViewMap map[string]*tableInfo
		var rewrittenViews []string
		rewrittenViewMap, rewrittenViews, err = rewriteCloneViewInfos(
			source.viewMap,
			sortedViews,
			source.srcResolveDBName,
			stmt.DstDatabase.String(),
			parserLowerCaseTableNames(ses),
		)
		if err != nil {
			return
		}

		if err = restoreViews(reqCtx, ses, bh, "", rewrittenViewMap, source.toAccountId, rewrittenViews, true); err != nil {
			return
		}
	}

	return
}

func prepareCloneSourceSnapshot(snapshot *plan.Snapshot, snapshotTS timestamp.Timestamp) *plan.Snapshot {
	if plan.IsSnapshotValid(snapshot) || snapshotTS.IsEmpty() {
		return snapshot
	}
	if snapshot == nil {
		return &plan.Snapshot{
			TS: &snapshotTS,
		}
	}

	cloned := *snapshot
	cloned.TS = &snapshotTS
	return &cloned
}

func rewriteCloneViewInfos(
	viewMap map[string]*tableInfo,
	sortedViews []string,
	srcDBName string,
	dstDBName string,
	lowerCaseTableNames int64,
) (map[string]*tableInfo, []string, error) {
	rewrittenViews := make([]string, 0, len(sortedViews))
	for _, key := range sortedViews {
		dbName, tblName := splitKey(key)
		if tblName == "" {
			rewrittenViews = append(rewrittenViews, strings.ReplaceAll(key, srcDBName, dstDBName))
			continue
		}
		if dbName == srcDBName {
			key = genKey(dstDBName, tblName)
		}
		rewrittenViews = append(rewrittenViews, key)
	}

	rewrittenViewMap := make(map[string]*tableInfo, len(viewMap))
	for key, info := range viewMap {
		dbName, tblName := splitKey(key)
		if tblName == "" {
			key = strings.ReplaceAll(key, srcDBName, dstDBName)
		} else if dbName == srcDBName {
			key = genKey(dstDBName, tblName)
		}
		settings := info.viewCreationSettings()
		createSQL, err := rewriteCloneCreateSQL(
			info.createSql,
			srcDBName,
			dstDBName,
			lowerCaseTableNames,
			settings.parserSQLMode,
		)
		if err != nil {
			return nil, nil, err
		}

		clonedInfo := *info
		clonedInfo.dbName = dstDBName
		clonedInfo.createSql = createSQL
		// Stored defaults and the resolved source are catalog names. Match
		// exactly so that a separate case-sensitive database stays external.
		if settings.defaultDatabase == srcDBName {
			settings.defaultDatabase = dstDBName
		}
		clonedInfo.viewCreation = &settings
		rewrittenViewMap[key] = &clonedInfo
	}

	return rewrittenViewMap, rewrittenViews, nil
}

func rewriteCloneCreateSQL(sql, srcDBName, dstDBName string, lowerCaseTableNames int64, parserSQLMode string) (string, error) {
	if srcDBName == "" || srcDBName == dstDBName {
		return sql, nil
	}

	stmt, err := parsers.ParseOneWithSQLMode(context.Background(), dialect.MYSQL, sql, lowerCaseTableNames, parserSQLMode)
	if err != nil {
		return "", err
	}
	defer stmt.Free()
	createView, ok := stmt.(*tree.CreateView)
	if !ok {
		return "", moerr.NewInternalErrorNoCtxf("clone view SQL is %T, expected *tree.CreateView", stmt)
	}

	opts := sqlFormatOptions(parserSQLMode)
	original := tree.StringWithOpts(createView, dialect.MYSQL, opts...)
	applyRemapDb([]tree.Statement{createView}, map[string]string{srcDBName: dstDBName})
	rewritten := tree.StringWithOpts(createView, dialect.MYSQL, opts...)
	if rewritten == original {
		return sql, nil
	}
	if !strings.HasSuffix(strings.TrimSpace(rewritten), ";") {
		rewritten += ";"
	}
	return rewritten, nil
}

func tryToIncreaseTxnPhysicalTS(
	ctx context.Context, txnOp client.TxnOperator,
) (updatedPhysical int64, err error) {

	curTxnPhysicalTS := txnOp.SnapshotTS().PhysicalTime

	// A clone reads the caller's SI view, including its own pending writes.
	// Advancing it would admit later commits that the source SELECT cannot see.
	// RC still needs the existing physical boundary and tombstone transfer.
	if ctx.Value(defines.TenantIDKey{}) == nil || txnOp.Txn().Isolation == pbtxn.TxnIsolation_SI {
		return curTxnPhysicalTS, nil
	}

	return databranchutils.AdvanceLineageSnapshot(ctx, txnOp)
}

// execBranchCloneCatalogBatches keeps catalog writes in the clone owner's
// transaction while bounding each VALUES list. The row builder may resolve
// receipt identities, but must not publish them through another transaction.
func execBranchCloneCatalogBatches(
	ctx context.Context, bh BackgroundExec, prefix string, receipts []*cloneReceipt,
	valuesFor func(*cloneReceipt) (string, error),
) error {
	values := make([]string, 0, min(len(receipts), dataBranchMetadataIDBatchSize))
	flush := func() error {
		if len(values) == 0 {
			return nil
		}
		bh.ClearExecResultSet()
		if err := bh.Exec(defines.AttachAccountId(ctx, sysAccountID), prefix+strings.Join(values, ",")); err != nil {
			return err
		}
		values = values[:0]
		return nil
	}
	for _, receipt := range receipts {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, err := valuesFor(receipt)
		if err != nil {
			return err
		}
		values = append(values, row)
		if len(values) == dataBranchMetadataIDBatchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

func updateBranchMetaTable(ctx context.Context, ses *Session, bh BackgroundExec, receipts ...*cloneReceipt) error {
	var level string
	switch ctx.Value(tree.CloneLevelCtxKey{}).(tree.CloneLevelType) {
	case tree.NormalCloneLevelTable:
		level = dataBranchLevel_Table
	case tree.NormalCloneLevelDatabase:
		level = dataBranchLevel_Database
	case tree.NormalCloneLevelAccount:
		level = dataBranchLevel_Account
	default:
		return nil
	}
	prefix := fmt.Sprintf(insertIntoBranchMetadataSql, catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA)
	type cloneOriginIDs struct{ source, target uint64 }
	bySnapshot := make(map[types.TS][]cloneOriginIDs)
	var preparedValues []string
	if err := execBranchCloneCatalogBatches(ctx, bh, prefix, receipts, func(receipt *cloneReceipt) (string, error) {
		srcCtx := defines.AttachAccountId(ctx, receipt.srcAccount)
		tcc := ses.GetTxnCompileCtx()
		previous := tcc.GetContext()
		tcc.SetContext(srcCtx)
		defer tcc.SetContext(previous)
		_, source, err := tcc.Resolve(receipt.srcDb, receipt.srcTbl, receipt.snapshot)
		if err != nil {
			return "", err
		}
		if source == nil {
			return "", moerr.NewNoSuchTable(srcCtx, receipt.srcDb, receipt.srcTbl)
		}
		op := bh.(*backExec).backSes.GetTxnHandler().GetTxn()
		dstCtx := defines.AttachAccountId(ctx, receipt.toAccount)
		database, err := ses.proc.GetSessionInfo().StorageEngine.Database(dstCtx, receipt.dstDb, op)
		if err != nil {
			return "", err
		}
		relation, err := database.Relation(dstCtx, receipt.dstTbl, nil)
		if err != nil {
			return "", err
		}
		if receipt.snapshot != nil {
			receipt.snapshotTS = receipt.snapshot.TS.PhysicalTime
		}
		var at types.TS
		if receipt.snapshot != nil && receipt.snapshot.TS != nil {
			at = types.TimestampToTS(*receipt.snapshot.TS)
		}
		identity := cloneSourceIdentity(source)
		target := relation.GetTableIdentity().LogicalID
		if receipt.timestampOrigins != nil {
			origin, ok := receipt.timestampOrigins[identity]
			if !ok {
				return "", moerr.NewInternalError(ctx, "data branch: timestamp source identity changed before publication")
			}
			if origin.present {
				preparedValues = append(preparedValues, fmt.Sprintf("(%d,%d,%d)", target, origin.root, origin.boundary))
			}
		} else {
			bySnapshot[at] = append(bySnapshot[at], cloneOriginIDs{identity.logical, target})
		}
		receipt.srcTableID, receipt.dstTableID = source.TblId, relation.GetTableID(dstCtx)
		return fmt.Sprintf("(%d, %d, %d, %d, '%s', false)", receipt.dstTableID,
			receipt.snapshotTS, receipt.srcTableID, receipt.toAccount, level), nil
	}); err != nil {
		return err
	}
	if err := writeBranchRestoreOrigins(ctx, bh, preparedValues); err != nil {
		return err
	}
	for at, clones := range bySnapshot {
		ids := make([]uint64, len(clones))
		for i, clone := range clones {
			ids[i] = clone.source
		}
		origins, err := readBranchRestoreOriginsByID(ctx, bh, at, ids)
		if err != nil {
			return err
		}
		var values []string
		for _, clone := range clones {
			if origin := origins[clone.source]; origin.present {
				values = append(values, fmt.Sprintf("(%d,%d,%d)", clone.target, origin.root, origin.boundary))
			}
		}
		if err = writeBranchRestoreOrigins(ctx, bh, values); err != nil {
			return err
		}
	}
	return nil
}
