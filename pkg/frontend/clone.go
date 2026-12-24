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
	"runtime/trace"
	"slices"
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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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
}

type dataBranchCloneLockCtxKey struct{}
type branchCloneComponentKey struct{}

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
	// The snapshot row belongs to the account that resolved its name, which
	// may differ from the account owning the historical source table.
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

func revalidateTimestampDataBranchCloneSource(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	fromAccountID uint32,
	databaseName, tableName string,
) error {
	if !isTimestampDataBranchCloneSource(snapshot) {
		return nil
	}

	return validateTimestampDataBranchSourceAfterLock(
		snapshot,
		func(at *plan.Snapshot) (uint64, error) {
			resolved, err := resolveBranchCloneSource(ctx, ses, bh, branchCloneSource{fromAccountID, databaseName, tableName, at})
			if err != nil {
				return 0, err
			}
			return resolved.def.TblId, nil
		},
		func() (*databranchutils.DataBranchDAG, error) {
			if component, ok := ctx.Value(branchCloneComponentKey{}).(*databranchutils.BranchReclaimDag); ok {
				rows := make([]databranchutils.DataBranchMetadata, 0, len(component.Info))
				for id, node := range component.Info {
					rows = append(rows, databranchutils.DataBranchMetadata{TableID: id, PTableID: node.ParentTableID, CloneTS: node.CloneTS, Creator: node.Creator, Level: node.Level, TableDeleted: node.Deleted})
				}
				return databranchutils.NewDAG(rows), nil
			}
			return constructBranchDAGForUpdate(ctx, ses, bh)
		},
	)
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

func withCloneLockContext(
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

func lockTableCatalogRowWithProcess(
	ctx context.Context,
	lockProc *process.Process,
	accountID uint32,
	databaseName, tableName string,
	mode lock.LockMode,
) error {
	if lockProc == nil || lockProc.Base == nil {
		return moerr.NewInternalError(ctx, "table catalog lock requires a process")
	}
	txnOp := lockProc.GetTxnOperator()
	if txnOp == nil {
		return moerr.NewInternalError(ctx, "table catalog lock requires an active transaction")
	}
	if !txnOp.Txn().IsPessimistic() {
		return moerr.NewNotSupported(ctx, "table catalog lock requires a pessimistic transaction")
	}
	if lockProc.GetLockService() == nil {
		return moerr.NewInternalError(ctx, "table catalog lock requires a lock service")
	}
	if lockProc.Mp() == nil {
		return moerr.NewInternalError(ctx, "table catalog lock requires a memory pool")
	}
	eng := lockProc.GetSessionInfo().StorageEngine
	if eng == nil {
		return moerr.NewInternalError(ctx, "table catalog lock requires a storage engine")
	}
	if ee, ok := eng.(*engine.EntireEngine); ok && (ee == nil || ee.Engine == nil) {
		return moerr.NewInternalError(ctx, "table catalog lock requires a storage engine")
	}
	sourceCtx := defines.AttachAccountId(ctx, accountID)
	db, err := eng.Database(sourceCtx, catalog.MO_CATALOG, txnOp)
	if err != nil {
		return err
	}
	rel, err := db.Relation(sourceCtx, catalog.MO_TABLES, nil)
	if err != nil {
		return err
	}
	lockBat, err := cloneCatalogLockBatch(
		lockProc, accountID, databaseName, tableName,
	)
	if err != nil {
		return err
	}
	defer lockBat.Vecs[0].Free(lockProc.Mp())
	// DDL (lockMoTable) locks this exact mo_tables composite key
	// (account_id, reldatabase, relname) in group = accountID.
	return withCloneLockContext(lockProc, sourceCtx, func() error {
		return lockop.LockRows(
			eng,
			lockProc,
			rel,
			rel.GetTableID(sourceCtx),
			lockBat,
			0,
			*lockBat.Vecs[0].GetType(),
			mode,
			lock.Sharding_None,
			accountID,
		)
	})
}

func newTableCatalogLockProcess(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) (*process.Process, error) {
	back, ok := bh.(*backExec)
	if !ok || back == nil || back.backSes == nil {
		return nil, moerr.NewInternalError(ctx, "table catalog lock requires a background executor")
	}
	txnHandler := back.backSes.GetTxnHandler()
	if txnHandler == nil {
		return nil, moerr.NewInternalError(ctx, "table catalog lock requires a transaction handler")
	}
	txnOp := txnHandler.GetTxn()
	if txnOp == nil {
		return nil, moerr.NewInternalError(ctx, "table catalog lock requires an active transaction")
	}
	if ses == nil {
		ses = upstreamUserSession(back.backSes)
	}
	if ses == nil || ses.proc == nil || ses.proc.Base == nil {
		return nil, moerr.NewInternalError(ctx, "table catalog lock requires a session-backed executor")
	}
	lockProc := newCloneLockProcess(ctx, ses, txnOp)
	if lockProc.Base.SessionInfo.StorageEngine == nil {
		lockProc.Base.SessionInfo.StorageEngine = txnHandler.GetStorage()
	}
	return lockProc, nil
}

// lockTableCatalogRow acquires an explicit row lock on mo_catalog.mo_tables
// for (accountID, databaseName, tableName) in group = accountID using the
// background executor's active pessimistic transaction.
func lockTableCatalogRow(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	accountID uint32,
	databaseName, tableName string,
	mode lock.LockMode,
) error {
	lockProc, err := newTableCatalogLockProcess(ctx, ses, bh)
	if err != nil {
		return err
	}
	defer lockProc.Free()
	return lockTableCatalogRowWithProcess(ctx, lockProc, accountID, databaseName, tableName, mode)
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
	// ALTER locks this exact mo_tables composite key exclusively. A shared
	// catalog-row lock serializes source-ID/snapshot selection with ALTER while
	// allowing source-table DML and sibling branch clones to continue.
	return lockTableCatalogRowWithProcess(
		ctx, lockProc, fromAccountID, databaseName, tableName, lock.LockMode_Shared,
	)
}

func lockDatabaseCatalogRow(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	accountID uint32,
	databaseName string,
	mode lock.LockMode,
) error {
	lockProc, err := newCloneDatabaseTargetLockProcess(ctx, ses, bh)
	if err != nil {
		return err
	}
	defer lockProc.Free()

	targetCtx := defines.AttachAccountId(ctx, accountID)
	eng := lockProc.GetSessionInfo().StorageEngine
	db, err := eng.Database(targetCtx, catalog.MO_CATALOG, lockProc.GetTxnOperator())
	if err != nil {
		return err
	}
	rel, err := db.Relation(targetCtx, catalog.MO_DATABASE, nil)
	if err != nil {
		return err
	}
	lockBat, err := cloneCatalogLockBatch(lockProc, accountID, databaseName)
	if err != nil {
		return err
	}
	defer lockBat.Vecs[0].Free(lockProc.Mp())

	// The background transaction owns this exact mo_database key through the
	// catalog mutation. Its deferred commit or rollback releases the lock.
	return withCloneLockContext(lockProc, targetCtx, func() error {
		return lockop.LockRows(
			eng,
			lockProc,
			rel,
			rel.GetTableID(targetCtx),
			lockBat,
			0,
			*lockBat.Vecs[0].GetType(),
			mode,
			lock.Sharding_None,
			accountID,
		)
	})
}

var lockCloneDatabaseTarget = func(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	accountID uint32,
	databaseName string,
) error {
	return lockDatabaseCatalogRow(ctx, ses, bh, accountID, databaseName, lock.LockMode_Exclusive)
}

func checkCloneDatabaseTarget(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	accountID uint32,
	databaseName string,
) (bool, error) {
	targetCtx := defines.AttachAccountId(ctx, accountID)
	for attempts := 0; ; attempts++ {
		if err := lockCloneDatabaseTarget(targetCtx, ses, bh, accountID, databaseName); err != nil {
			if attempts == 0 && isCloneDatabaseTargetLockRetry(err) {
				retried, retryErr := restartCloneDatabaseTargetLockTxn(targetCtx, bh)
				if retryErr != nil {
					return false, retryErr
				}
				if retried {
					continue
				}
			}
			return false, err
		}
		return checkDatabaseExists(targetCtx, bh, databaseName)
	}
}

func isCloneDatabaseTargetLockRetry(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) ||
		moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged)
}

func restartCloneDatabaseTargetLockTxn(ctx context.Context, bh BackgroundExec) (bool, error) {
	back, ok := bh.(*backExec)
	if !ok || back.backSes.GetTxnHandler().IsShareTxn() {
		return false, nil
	}
	if locked, _ := ctx.Value(dataBranchCloneLockCtxKey{}).(bool); locked {
		return false, nil
	}
	if err := restartOwnedCloneDatabaseTargetLockTxn(ctx, bh); err != nil {
		return false, err
	}
	return true, nil
}

func restartOwnedCloneDatabaseTargetLockTxn(ctx context.Context, bh BackgroundExec) error {
	if err := bh.Exec(ctx, "rollback;"); err != nil {
		return err
	}
	if err := bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	// The caller entered the lineage lifecycle before taking the target key.
	// Re-enter it after replacing the owned transaction so the retry cannot
	// continue with target/catalog locks but without the leading gate.
	if err := lockDataBranchLineageOwnerLifecycle(ctx, bh); err != nil {
		return err
	}
	return nil
}

func newDataBranchCloneLockProcess(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) *process.Process {
	return newCloneLockProcess(ctx, ses, cloneSnapshotTxnOperator(ses, bh))
}

func newCloneDatabaseTargetLockProcess(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) (*process.Process, error) {
	back, ok := bh.(*backExec)
	if !ok {
		return nil, moerr.NewInternalError(ctx, "database clone target lock requires a background executor")
	}
	return newCloneLockProcess(ctx, ses, back.backSes.GetTxnHandler().GetTxn()), nil
}

func newCloneLockProcess(
	ctx context.Context,
	ses *Session,
	txnOp TxnOperator,
) *process.Process {
	outer := ses.proc
	lockProc := process.NewTopProcess(
		ctx,
		outer.Mp(),
		outer.Base.TxnClient,
		txnOp,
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

func cloneCatalogLockBatch(
	proc *process.Process,
	accountID uint32,
	names ...string,
) (*batch.Batch, error) {
	inputs := make([]*vector.Vector, len(names)+1)
	defer func() {
		for _, input := range inputs {
			if input != nil {
				input.Free(proc.GetMPool())
			}
		}
	}()
	inputs[0] = vector.NewVec(types.T_uint32.ToType(), proc.Mp())
	if err := vector.AppendFixed(inputs[0], accountID, false, proc.GetMPool()); err != nil {
		return nil, err
	}
	for i, name := range names {
		inputs[i+1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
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

// cloneTableNameLockBatch encodes the composite mo_tables keys used for
// both source and destination admission. Names arrive in admission order.
func cloneTableNameLockBatch(proc *process.Process, account uint32, database string, names []string) (*batch.Batch, error) {
	mp := proc.Mp()
	accounts, err := vector.NewConstFixed(types.T_uint32.ToType(), account, len(names), mp)
	if err != nil {
		return nil, err
	}
	defer accounts.Free(mp)
	databases, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(database), len(names), mp)
	if err != nil {
		return nil, err
	}
	defer databases.Free(mp)
	tablesVec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer tablesVec.Free(mp)
	for _, name := range names {
		if err := vector.AppendBytes(tablesVec, []byte(name), false, mp); err != nil {
			return nil, err
		}
	}
	encoded, err := function.RunFunctionDirectly(proc, function.SerialFunctionEncodeID,
		[]*vector.Vector{accounts, databases, tablesVec}, len(names))
	if err != nil {
		return nil, err
	}
	keys := batch.NewWithSize(1)
	keys.SetVector(0, encoded)
	return keys, nil
}

// admitCloneTargetTables captures incoming FK state after pinning the new
// database's ordinary table names. A concurrent CREATE or ALTER that introduces
// a forward reference must acquire the parent name lock as well.
func (a *lifecycleRCAdmission) admitCloneTargetTables(
	ctx context.Context, ses *Session, bh BackgroundExec, target branchCloneDatabase,
	source cloneDatabaseSource,
) (context.Context, error) {
	tables := make(map[string]struct{})
	for _, table := range source.srcTblInfos {
		if !isCloneableCloneDatabaseTable(table) || table.typ == view || isSequence(table) {
			continue
		}
		if _, depends := source.fkTableMap[genKey(table.dbName, table.tblName)]; !depends {
			tables[table.tblName] = struct{}{}
		}
	}
	if len(tables) == 0 {
		return ctx, nil
	}
	names := make([]string, 0, len(tables))
	for name := range tables {
		names = append(names, name)
	}
	slices.Sort(names)
	keys, err := cloneTableNameLockBatch(a.proc, target.account, target.name, names)
	if err != nil {
		return nil, err
	}
	targetCtx := defines.AttachAccountId(ctx, target.account)
	if err := a.lockKey(catalog.MO_TABLES, targetCtx, keys, lock.LockMode_Exclusive, target.account, lock.WaitPolicy_FastFail); err != nil {
		return nil, err
	}
	if err := a.finish(ctx, ses, bh); err != nil {
		return nil, err
	}

	bh.ClearExecResultSet()
	defer bh.ClearExecResultSet()
	if err := bh.Exec(targetCtx, "select 1 from mo_catalog.mo_foreign_keys where refer_db_name = "+quoteSQLStringLiteral(target.name)+" limit 1"); err != nil {
		return nil, err
	}
	references, err := getResultSet(targetCtx, bh)
	if err != nil {
		return nil, err
	}
	return plan.WithCloneTargetAdmission(ctx, a.proc.GetTxnOperator(), target.account, target.name, tables,
		!execResultArrayHasData(references)), nil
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
	tables := append([]*tableInfo(nil), source.sourceTableInfosForLifecycle()...)
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].dbName != tables[j].dbName {
			return tables[i].dbName < tables[j].dbName
		}
		return tables[i].tblName < tables[j].tblName
	})
	for _, table := range tables {
		if err := lockDataBranchCloneSource(
			ctx, ses, bh, fromAccountID, table.dbName, table.tblName,
		); err != nil {
			return err
		}
	}
	return nil
}

func revalidateTimestampDataBranchCloneDatabaseSource(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	source cloneDatabaseSource,
) error {
	if !shouldRevalidateTimestampDataBranchCloneSource(ctx, source.snapshot) {
		return nil
	}
	if _, err := tryToIncreaseTxnPhysicalTS(ctx, cloneSnapshotTxnOperator(ses, bh)); err != nil {
		return err
	}
	fromAccountID := source.opAccountId
	if source.snapshot.Tenant != nil {
		fromAccountID = source.snapshot.Tenant.TenantID
	}
	return forEachCloneDatabaseSourceTable(source, func(table *tableInfo) error {
		return revalidateTimestampDataBranchCloneSource(
			ctx, ses, bh, source.snapshot, fromAccountID,
			table.dbName, table.tblName,
		)
	})
}

func forEachCloneDatabaseSourceTable(
	source cloneDatabaseSource,
	fn func(*tableInfo) error,
) error {
	for _, table := range source.sourceTableInfosForLifecycle() {
		if err := fn(table); err != nil {
			return err
		}
	}
	return nil
}

func cloneSnapshotTxnOperator(ses *Session, bh BackgroundExec) TxnOperator {
	back := bh.(*backExec)
	if back.backSes.cloneSnapshotUsesBackgroundTxn {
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

var resolveSnapshotForClone = resolveSnapshot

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

	if snapshot, err = resolveSnapshotForClone(ses, atTsExpr); err != nil {
		if atTsExpr != nil && plan.IsSnapshotNotFound(err) {
			return 0, 0, nil, plan.NewSnapshotNotFoundError(
				reqCtx,
				atTsExpr.SnapshotName,
			)
		}
		return 0, 0, nil, err
	}

	if opAccountId, toAccountId, err = getCloneTargetAccountIds(reqCtx, bh, toAccountOpt); err != nil {
		return 0, 0, nil, err
	}

	return opAccountId, toAccountId, snapshot, nil
}

func getCloneTargetAccountIds(
	ctx context.Context,
	bh BackgroundExec,
	toAccountOpt *tree.ToAccountOpt,
) (opAccountId, toAccountId uint32, err error) {
	if opAccountId, err = defines.GetAccountId(ctx); err != nil {
		return 0, 0, err
	}
	if toAccountOpt == nil {
		return opAccountId, opAccountId, nil
	}
	if toAccountId, err = getAccountId(ctx, bh, toAccountOpt.AccountName.String()); err != nil {
		return 0, 0, err
	}
	return opAccountId, toAccountId, nil
}

type cloneAccountResolution struct {
	opAccountId uint32
	toAccountId uint32
	snapshot    *plan2.Snapshot
}

func shouldCheckPlainClonePrivileges(ses *Session) bool {
	if skipDataBranchPrivilegeCheck(ses) {
		return false
	}
	// Built-in administrators can clone the resolved historical source without
	// planning a SELECT against its possibly deleted current database or UDFs.
	// Account, system-database, and snapshot validation still belongs to CLONE.
	return !ses.GetTenantInfo().IsAdminRole()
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
	if stmt.CreateTable.Temporary {
		switch {
		case stmt.ToAccountOpt != nil:
			return receipt, moerr.NewInvalidInputNoCtx(
				"CREATE TEMPORARY TABLE ... CLONE cannot be used with TO ACCOUNT",
			)
		case stmt.CopyGrants:
			return receipt, moerr.NewInvalidInputNoCtx(
				"CREATE TEMPORARY TABLE ... CLONE cannot be used with COPY GRANTS",
			)
		}
	}

	var (
		ctx    context.Context
		reqCtx = execCtx.reqCtx

		deferred      func(error) error
		admission     *lifecycleRCAdmission
		faultInjected bool

		snapshot   *plan2.Snapshot
		snapshotTS int64

		toAccountId   uint32
		opAccountId   uint32
		fromAccountId uint32

		tempTargetDB               string
		tempTargetAlias            string
		tempTargetExistedBeforeRun bool
	)
	// This defer is intentionally registered before the background transaction's
	// finish defer. It therefore observes commit failures as well as execution
	// failures and removes only aliases introduced by this statement.
	defer func() {
		removeFailedTemporaryCloneAlias(
			ses, tempTargetDB, tempTargetAlias, tempTargetExistedBeforeRun, err,
		)
	}()

	if reqCtx.Value(tree.CloneLevelCtxKey{}) == nil {
		reqCtx = context.WithValue(reqCtx, tree.CloneLevelCtxKey{}, tree.NormalCloneLevelTable)
	}

	if bh == nil {
		if hook := cloneSourceSnapshotHook.Load(); hook != nil {
			(*hook)(ses)
		}
		if op := ses.proc.GetTxnOperator(); op != nil && op.Txn().IsRCIsolation() {
			bh, admission, deferred, err = getDataBranchComponentExecutor(reqCtx, ses)
		} else {
			bh, deferred, err = getCloneMutationExecutor(
				reqCtx, ses, &BackgroundExecOption{forcePessimisticRC: true},
			)
		}
		if err != nil {
			return
		}

		if admission != nil {
			defer finishDataBranchComponent(reqCtx, deferred, &err)
		} else {
			defer func() { err = deferred(err) }()
		}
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
	if stmt.CreateTable.Temporary {
		tempTargetDB = stmt.CreateTable.Table.SchemaName.String()
		tempTargetAlias = stmt.CreateTable.Table.ObjectName.String()
		_, tempTargetExistedBeforeRun = ses.GetTempTable(tempTargetDB, tempTargetAlias)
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
	if resolvedAccounts == nil && shouldCheckPlainClonePrivileges(ses) {
		_, err = authenticateDataBranchCreateTable(reqCtx, ses, &tree.DataBranchCreateTable{
			SrcTable: stmt.SrcTable, CreateTable: stmt.CreateTable, ToAccountOpt: stmt.ToAccountOpt,
		})
		if err != nil {
			return
		}
	}
	if resolvedAccounts == nil && stmt.ToAccountOpt != nil {
		if err = checkCloneDestinationAtAccount(execCtx, ses, &stmt.CreateTable.Table, opAccountId, toAccountId); err != nil {
			return
		}
	}
	if admission != nil {
		var dag databranchutils.BranchReclaimDag
		dag, err = admission.admitBranchCloneRC(reqCtx, ses, bh,
			[]branchCloneSource{{fromAccountId, stmt.SrcTable.SchemaName.String(), stmt.SrcTable.ObjectName.String(), snapshot}},
			branchCloneDatabase{toAccountId, stmt.CreateTable.Table.SchemaName.String()}, stmt.CreateTable.Table.ObjectName.String(), false, nil)
		if err != nil {
			return
		}
		reqCtx = context.WithValue(reqCtx, branchCloneComponentKey{}, &dag)
	}
	namedSnapshotCtx := reqCtx
	if admission != nil {
		namedSnapshotCtx = context.WithValue(namedSnapshotCtx, dataBranchCloneLockCtxKey{}, true)
		if shouldLockNamedDataBranchCloneSnapshot(namedSnapshotCtx, snapshot) {
			if err = admission.lockSnapshotName(reqCtx, snapshot.ExtraInfo.Name, opAccountId); err != nil {
				return
			}
		}
	}
	if err = lockNamedDataBranchCloneSnapshot(
		defines.AttachAccountId(namedSnapshotCtx, opAccountId), bh, snapshot,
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
		if _, err = tryToIncreaseTxnPhysicalTS(reqCtx, cloneSnapshotTxnOperator(ses, bh)); err != nil {
			return
		}
		if err = revalidateTimestampDataBranchCloneSource(
			reqCtx,
			ses,
			bh,
			snapshot,
			fromAccountId,
			stmt.SrcTable.SchemaName.String(),
			stmt.SrcTable.ObjectName.String(),
		); err != nil {
			return
		}
	}

	ctx = cloneTargetContext(reqCtx, ses.GetTenantInfo().GetTenantID(), toAccountId)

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

func removeFailedTemporaryCloneAlias(
	ses *Session,
	dbName, alias string,
	existedBeforeRun bool,
	err error,
) {
	if err != nil && alias != "" && !existedBeforeRun {
		ses.RemoveTempTable(dbName, alias)
	}
}

// create database x clone y {MO_TS, SNAPSHOT}
// create database x clone y {MO_TS, SNAPSHOT} to account t
func handleCloneDatabase(
	execCtx *ExecCtx,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.CloneDatabase,
) (receipts []cloneReceipt, err error) {
	return handleCloneDatabaseWithSource(execCtx, ses, bh, stmt, nil, nil)
}

func handleCloneDatabaseWithSource(
	execCtx *ExecCtx,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.CloneDatabase,
	resolvedSource *cloneDatabaseSource,
	// DATA BRANCH borrows its already-admitted outer transaction. Its caller
	// retains cleanup and source validation; CLONE acquires its own below.
	admitted *lifecycleRCAdmission,
) (receipts []cloneReceipt, err error) {

	var (
		reqCtx = execCtx.reqCtx

		deferred  func(error) error
		admission = admitted

		ctx1 context.Context

		sortedViews      []string
		rewrittenViewMap map[string]*tableInfo
		rewrittenViews   []string

		readSnapshot timestamp.Timestamp
		source       cloneDatabaseSource
		sourceErr    error
		accounts     cloneDatabaseAccountResolution
	)

	reqCtx, traceTask := trace.NewTask(reqCtx, "database clone")
	defer traceTask.End()
	trace.Log(reqCtx, "clone phase", "prepare accounts")

	oldDefault := ses.GetTxnCompileCtx().DefaultDatabase()
	defer func() {
		ses.GetTxnCompileCtx().SetDatabase(oldDefault)
	}()

	if reqCtx.Value(tree.CloneLevelCtxKey{}) == nil {
		reqCtx = context.WithValue(reqCtx, tree.CloneLevelCtxKey{}, tree.NormalCloneLevelDatabase)
	}
	var ownedEvoBatch *compile.SchemaEvolutionDeferredBatch
	if compile.SchemaEvolutionDeferredBatchFromContext(reqCtx) == nil {
		reqCtx, ownedEvoBatch = compile.WithSchemaEvolutionDeferredBatch(reqCtx)
	}

	if bh == nil {
		if hook := cloneSourceSnapshotHook.Load(); hook != nil {
			(*hook)(ses)
		}
		if op := ses.GetTxnHandler().GetTxn(); op != nil && op.Txn().IsRCIsolation() {
			bh, admission, deferred, err = getDataBranchComponentExecutor(reqCtx, ses)
		} else {
			bh, deferred, err = getCloneMutationExecutor(reqCtx, ses,
				&BackgroundExecOption{forcePessimisticRC: true, cloneSnapshotUsesBackgroundTxn: stmt.IfNotExists})
		}
		if err != nil {
			return
		}

		defer finishDataBranchComponent(reqCtx, func(err error) error {
			defer trace.StartRegion(reqCtx, "clone finish transaction").End()
			return deferred(err)
		}, &err)
	}
	if resolvedSource != nil {
		accounts = cloneDatabaseAccountResolution{
			opAccountId: resolvedSource.opAccountId,
			toAccountId: resolvedSource.toAccountId,
			snapshot:    resolvedSource.requestSnapshot,
		}
	} else if accounts, err = resolveCloneDatabaseAccounts(reqCtx, ses, bh, stmt); err != nil {
		return
	}
	if err = validateCloneDatabaseAccounts(reqCtx, accounts); err != nil {
		return
	}

	if stmt.IfNotExists && admission == nil {
		var exists bool
		if exists, err = checkCloneDatabaseTarget(
			reqCtx, ses, bh, accounts.toAccountId, stmt.DstDatabase.String(),
		); err != nil {
			return
		}
		if exists {
			return
		}
	}

	trace.Log(reqCtx, "clone phase", "read source catalog")
	if resolvedSource != nil {
		source = *resolvedSource
	} else {
		source, sourceErr = collectCloneDatabaseSource(reqCtx, ses, bh, stmt, &accounts)
	}
	// Source collection validates public clone requests. Keep the persistence
	// boundary defensive too: resolved sources can come from data-branch flow,
	// and no path may create a target database for an imported package UDF whose
	// external lifecycle is unsupported by database clone.
	if sourceErr == nil {
		sourceErr = validateCloneUserDefinedFunctions(source.userDefinedFuncs)
	}
	if admission != nil && resolvedSource == nil {
		if sourceErr != nil && !stmt.IfNotExists {
			err = sourceErr
			return
		}
		var requests []branchCloneSource
		if sourceErr == nil {
			requests = cloneDatabaseAdmissionRequests(source, stmt)
		}
		noOp := false
		var afterDomains func(error) (bool, error)
		if stmt.IfNotExists {
			afterDomains = func(discoveryErr error) (bool, error) {
				exists, err := checkDatabaseExists(defines.AttachAccountId(reqCtx, accounts.toAccountId), bh, stmt.DstDatabase.String())
				if err != nil {
					return false, err
				}
				if exists {
					noOp = true
					return true, nil
				}
				if sourceErr != nil {
					return true, sourceErr
				}
				if discoveryErr != nil {
					return true, discoveryErr
				}
				return false, nil
			}
		}
		var dag databranchutils.BranchReclaimDag
		trace.Log(reqCtx, "clone phase", "admit source tables")
		dag, err = admission.admitBranchCloneRC(reqCtx, ses, bh, requests,
			branchCloneDatabase{accounts.toAccountId, stmt.DstDatabase.String()}, "", true, afterDomains)
		if err != nil || noOp {
			return
		}
		trace.Log(reqCtx, "clone phase", "recheck source catalog")
		current, readErr := collectCloneDatabaseSource(reqCtx, ses, bh, stmt, &accounts)
		if readErr != nil {
			err = readErr
			return
		}
		if !sameBranchCloneDatabaseSource(source, current) {
			err = moerr.NewTxnNeedRetryWithDefChanged(reqCtx)
			return
		}
		reqCtx = context.WithValue(reqCtx, branchCloneComponentKey{}, &dag)
	} else if sourceErr != nil {
		err = sourceErr
		return
	}
	trace.Log(reqCtx, "clone phase", "authorize and fence source")
	if resolvedSource == nil {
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
		if shouldCheckPlainClonePrivileges(ses) {
			if _, err = authenticateDataBranchCreateDatabaseSourceTables(reqCtx, ses, &tree.DataBranchCreateDatabase{CloneDatabase: *stmt}, source); err != nil {
				return
			}
		}
	}
	for _, definition := range source.userDefinedFuncs {
		if !strings.EqualFold(definition.lang, string(tree.PYTHON)) {
			continue
		}
		// Database clone is a new Python publication in the target account.
		// Apply the same runtime and catalog gates before creating the target
		// database, so a disabled or partially upgraded node cannot leave a
		// clone that contains an unrunnable routine.
		if err = ensurePythonUdfRuntimeReady(reqCtx, ses); err != nil {
			return
		}
		if err = ensurePythonUdfCatalogReady(reqCtx, bh); err != nil {
			return
		}
		break
	}
	fromAccountID := source.opAccountId
	if source.snapshot != nil && source.snapshot.Tenant != nil {
		fromAccountID = source.snapshot.Tenant.TenantID
	}
	namedSnapshotCtx := reqCtx
	if admission != nil {
		namedSnapshotCtx = context.WithValue(namedSnapshotCtx, dataBranchCloneLockCtxKey{}, true)
		if shouldLockNamedDataBranchCloneSnapshot(namedSnapshotCtx, source.snapshot) {
			if err = admission.lockSnapshotName(reqCtx, source.snapshot.ExtraInfo.Name, source.opAccountId); err != nil {
				return
			}
		}
	}
	if err = lockNamedDataBranchCloneSnapshot(
		defines.AttachAccountId(namedSnapshotCtx, source.opAccountId), bh, source.snapshot,
	); err != nil {
		return
	}
	if err = lockDataBranchCloneDatabaseSources(reqCtx, ses, bh, source); err != nil {
		return
	}
	if err = revalidateTimestampDataBranchCloneDatabaseSource(reqCtx, ses, bh, source); err != nil {
		return
	}
	if err = validateCloneRoutineTransaction(reqCtx, bh, source); err != nil {
		return nil, err
	}
	if source.hasFkCycle {
		oldForeignKeyChecksReplayable, hadForeignKeyChecksReplayability :=
			ses.getMigrationSystemVarReplayability("foreign_key_checks")
		oldForeignKeyChecks, getErr := ses.GetSessionSysVar("foreign_key_checks")
		if getErr != nil {
			return nil, getErr
		}
		if err = ses.SetSessionSysVar(reqCtx, "foreign_key_checks", int64(0)); err != nil {
			return nil, err
		}
		defer func() {
			restoreErr := ses.SetSessionSysVar(reqCtx, "foreign_key_checks", oldForeignKeyChecks)
			ses.restoreMigrationSystemVarReplayability(
				"foreign_key_checks",
				oldForeignKeyChecksReplayable,
				hadForeignKeyChecksReplayability,
			)
			if err == nil {
				err = restoreErr
			}
		}()
	}

	trace.Log(reqCtx, "clone phase", "create target database")
	ctx1 = cloneTargetContext(reqCtx, ses.GetTenantInfo().GetTenantID(), source.toAccountId)
	if err = bh.Exec(ctx1,
		appendDatabaseDefaultsSQL(fmt.Sprintf("create database %s", quoteIdentifierForSQL(stmt.DstDatabase.String())), source.defaults),
	); err != nil {
		return
	}

	trace.Log(reqCtx, "clone phase", "admit target tables")
	tableCloneCtx := plan.WithCloneIndexVisibility(reqCtx)
	// Only the normal table pass uses the pre-admitted names. The dependency
	// pass retains individual admission for its additional FK endpoints.
	ordinaryTableCloneCtx := tableCloneCtx
	if admission != nil {
		ordinaryTableCloneCtx, err = admission.admitCloneTargetTables(
			tableCloneCtx, ses, bh, branchCloneDatabase{source.toAccountId, stmt.DstDatabase.String()}, source)
		if err != nil {
			return
		}
	}

	trace.Log(reqCtx, "clone phase", "advance snapshot")
	if stmt.AtTsExpr == nil {
		if readSnapshot, err = readCloneSourceSnapshot(reqCtx, ses, bh); err != nil {
			return
		}
	}
	restoreSnapshotTS := generatedCloneRestoreSnapshotTS(ses, readSnapshot)
	sourceTables := source.cloneableTableInfos()
	if admission != nil && !restoreSnapshotTS.IsEmpty() && source.snapshot == nil && fromAccountID == source.toAccountId {
		if storage, distributed := admission.proc.GetSessionInfo().StorageEngine.(*disttae.Engine); distributed {
			sourceTxn := admission.proc.GetTxnOperator().CloneSnapshotOp(restoreSnapshotTS)
			pending := make([]string, 0, len(sourceTables))
			for _, info := range sourceTables {
				if info.typ != view && !isSequence(info) {
					pending = append(pending, info.tblName)
				}
			}
			if len(pending) > 1 {
				loadCtx, cancelLoad := context.WithCancel(defines.AttachAccountId(reqCtx, fromAccountID))
				loaded := make(chan error, 1)
				go func() {
					readErr, _ := ExecuteFuncWithRecover(func() error {
						defer trace.StartRegion(loadCtx, "clone source logtail").End()
						fireCloneDatabaseSourceLoad(loadCtx, source.srcResolveDBName, true)
						return storage.LoadDatabaseCloneSources(loadCtx, sourceTxn, source.srcResolveDBName, pending)
					})
					loaded <- readErr
				}()
				// Finish the read-only workers before the owning clone commits
				// or rolls back. The table reader remains the snapshot fence.
				defer finishDataBranchComponent(reqCtx, func(cloneErr error) error {
					if cloneErr != nil {
						cancelLoad()
					}
					readErr := <-loaded
					cancelLoad()
					if cloneErr != nil {
						return cloneErr
					}
					return readErr
				}, &err)
				fireCloneDatabaseSourceLoad(loadCtx, source.srcResolveDBName, false)
			}
		}
	}

	sequenceSnapshotTS := restoreSnapshotTS
	if source.snapshot != nil && source.snapshot.TS != nil {
		sequenceSnapshotTS = *source.snapshot.TS
	}

	cloneSequence := func(srcTbl *tableInfo) error {
		createSQL, rewriteErr := rewriteCloneSequenceCreateSQL(
			srcTbl.createSql,
			stmt.DstDatabase.String(),
			srcTbl.tblName,
			parserLowerCaseTableNames(ses),
		)
		if rewriteErr != nil {
			return rewriteErr
		}
		return restoreSequence(
			reqCtx,
			bh,
			createSQL,
			source.srcResolveDBName,
			srcTbl.tblName,
			stmt.DstDatabase.String(),
			srcTbl.tblName,
			sequenceSnapshotTS,
			fromAccountID,
			source.toAccountId,
		)
	}

	var fixedTableSnapshot *plan.Snapshot
	if stmt.AtTsExpr == nil && !restoreSnapshotTS.IsEmpty() {
		fixedTableSnapshot, err = resolveSnapshot(ses, newMoTimestampHint(restoreSnapshotTS))
		if err != nil {
			return
		}
	}
	cloneTable := func(cloneCtx context.Context, executor BackgroundExec, dstDb, dstTbl, srcDb, srcTbl string, borrowWorkspace bool) (cloneReceipt, error) {
		bh := executor
		defer trace.StartRegion(cloneCtx, "clone execute table").End()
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
			// The private database clone rolls back on any child failure.
			// Native table clones share its workspace. FK admission and
			// validation still run for each dependency in order.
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

		return receipt, nil
	}

	trace.Log(reqCtx, "clone phase", "clone sequences")
	for _, srcTbl := range sourceTables {
		if isSequence(srcTbl) {
			if err = cloneSequence(srcTbl); err != nil {
				return
			}
		}
	}

	ownsWorkspace := admission != nil && !restoreSnapshotTS.IsEmpty() && source.snapshot == nil &&
		!ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN)

	trace.Log(reqCtx, "clone phase", "clone ordinary tables")
	var indexBatch *compile.CloneIndexCatalogBatch
	if admission != nil {
		indexBatch = compile.NewCloneIndexCatalogBatch(ctx1, admission.proc)
		defer indexBatch.Close()
	}

	parallelDone := make(map[string]bool)
	if ownsWorkspace && source.opAccountId == source.toAccountId {
		var independent []*tableInfo
		for _, table := range sourceTables {
			if table.typ == view || isSequence(table) || !table.parallelClone {
				continue
			}
			if _, depends := source.fkTableMap[genKey(table.dbName, table.tblName)]; depends {
				continue
			}
			if plan.IndependentCloneTarget(ordinaryTableCloneCtx, admission.proc.GetTxnOperator(), source.toAccountId,
				stmt.DstDatabase.String(), table.tblName) {
				independent = append(independent, table)
			}
		}
		if len(independent) > 1 {
			cloned, cloneErr := cloneIndependentDatabaseTables(ordinaryTableCloneCtx, bh.(*backExec), admission.proc, independent,
				func(ctx context.Context, worker BackgroundExec, table *tableInfo) (cloneReceipt, error) {
					return cloneTable(ctx, worker, stmt.DstDatabase.String(), table.tblName,
						stmt.SrcDatabase.String(), table.tblName, true)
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
	}

	for _, srcTbl := range sourceTables {
		if parallelDone[srcTbl.tblName] {
			continue
		}

		key := genKey(srcTbl.dbName, srcTbl.tblName)
		if _, ok := source.fkTableMap[key]; ok {
			continue
		}

		if srcTbl.typ == view || isSequence(srcTbl) {
			continue
		}

		cloneCtx := ordinaryTableCloneCtx
		if admission != nil && srcTbl.batchCloneIndexCatalog {
			cloneCtx = indexBatch.TableContext(cloneCtx)
		} else if err = indexBatch.Flush(); err != nil {
			return
		}
		receipt, cloneErr := cloneTable(
			cloneCtx, bh, stmt.DstDatabase.String(), srcTbl.tblName,
			stmt.SrcDatabase.String(), srcTbl.tblName, ownsWorkspace && srcTbl.batchCloneIndexCatalog,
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

	trace.Log(reqCtx, "clone phase", "clone foreign key tables")
	// clone foreign key related table
	for _, key := range source.sortedFkTbls {
		if tblInfo := source.fkTableMap[key]; tblInfo != nil {
			if !isCloneableCloneDatabaseTable(tblInfo) {
				continue
			}
			receipt, cloneErr := cloneTable(
				tableCloneCtx, bh, stmt.DstDatabase.String(), tblInfo.tblName,
				stmt.SrcDatabase.String(), tblInfo.tblName, ownsWorkspace && tblInfo.batchCloneIndexCatalog,
			)
			if cloneErr != nil {
				err = cloneErr
				return
			}
			receipts = append(receipts, receipt)
		}
	}

	trace.Log(reqCtx, "clone phase", "clone views and routines")
	lowerCaseTableNames := parserLowerCaseTableNames(ses)
	// Build one omission closure before sorting views. Views and routines can
	// depend on each other, so filtering routines after view planning would
	// allow a view to bind an omitted UDF and fail during restoration.
	omissions, err := collectCloneDatabaseOmissionSet(
		reqCtx, source, lowerCaseTableNames,
	)
	if err != nil {
		return
	}
	applyCloneDatabaseOmissionSet(&source, omissions, lowerCaseTableNames)

	// Graphs bind the cloned tables and must exist before views that query them.
	if err = replayPropertyGraphs(ctx1, bh, source.toAccountId, source.graphs, func(string) string {
		return stmt.DstDatabase.String()
	}); err != nil {
		return
	}

	if len(source.viewMap) != 0 {
		viewSnapshot := prepareCloneViewSnapshot(source.snapshot, restoreSnapshotTS)
		fromAccount := source.opAccountId
		if viewSnapshot != nil && viewSnapshot.Tenant != nil {
			fromAccount = viewSnapshot.Tenant.TenantID
		}

		if sortedViews, err = sortedViewInfos(
			reqCtx, ses, bh, "", viewSnapshot, source.viewMap, fromAccount, source.toAccountId,
		); err != nil {
			return
		}
	}

	if err = validateCloneUserDefinedFunctions(source.userDefinedFuncs); err != nil {
		return
	}
	if source.userDefinedFuncs, err = rewriteCloneUserDefinedFunctionBodies(
		reqCtx,
		source.userDefinedFuncs,
		source.srcResolveDBName,
		stmt.DstDatabase.String(),
		lowerCaseTableNames,
	); err != nil {
		return
	}
	if source.storedProcedures, err = rewriteCloneStoredProcedureBodies(
		reqCtx,
		source.storedProcedures,
		source.srcResolveDBName,
		stmt.DstDatabase.String(),
		lowerCaseTableNames,
	); err != nil {
		return
	}

	// Routines are catalog metadata rather than mo_tables. Restore functions
	// before views so view binding can resolve function dependencies.
	routineTenant := ses.GetTenantInfo()
	if len(source.userDefinedFuncs) != 0 || len(source.storedProcedures) != 0 {
		routineTenant, err = resolveCloneDatabaseRoutineTenant(
			reqCtx, bh, ses.GetTenantInfo(), source.toAccountId,
		)
		if err != nil {
			return nil, err
		}
	}
	if err = restoreCloneDatabaseUserDefinedFunctions(
		ctx1, bh, routineTenant, source.userDefinedFuncs, stmt.DstDatabase.String(),
		getPu(ses.GetService()).FileService,
	); err != nil {
		return
	}
	if err = restoreCloneDatabaseStoredProcedures(
		ctx1, bh, routineTenant, source.storedProcedures, stmt.DstDatabase.String(),
	); err != nil {
		return
	}

	// clone view table
	if len(source.viewMap) != 0 {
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

		// The function metadata above is intentionally still uncommitted: the
		// clone must remain atomic. Mark view restoration so ResolveUdf uses the
		// same clone transaction and can bind newly restored functions.
		if err = restoreViews(withResolveUdfInCallerTxn(ctx1), ses, bh, "", rewrittenViewMap, source.toAccountId, rewrittenViews, true); err != nil {
			return
		}
	}

	if ownedEvoBatch != nil {
		if err = flushSchemaEvolutionDeferredBatch(reqCtx, bh, ownedEvoBatch, parserLowerCaseTableNames(ses)); err != nil {
			return
		}
	}

	return
}

func prepareCloneViewSnapshot(snapshot *plan.Snapshot, snapshotTS timestamp.Timestamp) *plan.Snapshot {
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
		mode, err := viewParserSQLModeForRestore(info.viewDef)
		if err != nil {
			return nil, nil, err
		}
		ctx := plan.WithRestoredViewDefinition(context.Background(), info.dbName, info.tblName, info.viewDef, info.createSql)
		lower, err := plan.RestoredViewLowerCaseTableNames(ctx, info.createSql, lowerCaseTableNames)
		if err != nil {
			return nil, nil, err
		}
		createSQL, err := rewriteCloneCreateSQLWithMode(info.createSql, srcDBName, dstDBName, lower, mode)
		if err != nil {
			return nil, nil, err
		}

		clonedInfo := *info
		clonedInfo.dbName = dstDBName
		clonedInfo.createSql = createSQL
		clonedInfo.viewDef, err = rebindCloneViewCreationDatabase(info.viewDef, srcDBName, dstDBName, lower)
		if err != nil {
			return nil, nil, err
		}
		rewrittenViewMap[key] = &clonedInfo
	}

	return rewrittenViewMap, rewrittenViews, nil
}

// Only the clone owner knows the logical database remapping. A creation database
// outside that mapping is an external dependency, not the View's target database.
func rebindCloneViewCreationDatabase(definition, source, target string, lowerCaseTableNames int64) (string, error) {
	if definition == "" || source == "" || source == target {
		return definition, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(definition), &fields); err != nil {
		return "", err
	}
	value, present := fields["DefaultDatabase"]
	if !present {
		return definition, nil
	}
	var database string
	if err := json.Unmarshal(value, &database); err != nil {
		return "", err
	}
	if tree.NewCStr(database, lowerCaseTableNames).Compare() != tree.NewCStr(source, lowerCaseTableNames).Compare() {
		return definition, nil
	}
	fields["DefaultDatabase"], _ = json.Marshal(target)
	encoded, err := json.Marshal(fields)
	return string(encoded), err
}

func rewriteCloneCreateSQL(sql, srcDBName, dstDBName string, lowerCaseTableNames int64) (string, error) {
	return rewriteCloneCreateSQLWithMode(sql, srcDBName, dstDBName, lowerCaseTableNames, "")
}

func rewriteCloneCreateSQLWithMode(sql, srcDBName, dstDBName string, lowerCaseTableNames int64, sqlMode string) (string, error) {
	if srcDBName == "" || srcDBName == dstDBName {
		return sql, nil
	}

	stmt, err := parsers.ParseOneWithSQLMode(context.Background(), dialect.MYSQL, sql, lowerCaseTableNames, sqlMode)
	if err != nil {
		return "", err
	}
	defer stmt.Free()
	createView, ok := stmt.(*tree.CreateView)
	if !ok {
		return "", moerr.NewInternalErrorNoCtxf("clone view SQL is %T, expected *tree.CreateView", stmt)
	}

	opts := []tree.FmtCtxOption{tree.WithSingleQuoteString(), tree.WithQuoteIdentifier()}
	if mysql.ParseSQLModeFlags(sqlMode).Has(mysql.SQLModeNoBackslashEscapes) {
		opts = append(opts, tree.WithNoBackslashEscape())
	}
	original := tree.StringWithOpts(createView, dialect.MYSQL, opts...)

	// Subscription metadata functions are private to the canonical
	// information_schema views. A cloned information_schema remains useful as
	// a local catalog snapshot, but must not turn a user-owned view into a new
	// cross-account execution boundary. Restore TABLES and COLUMNS from their
	// local-only definitions before remapping the clone target.
	if strings.EqualFold(srcDBName, sysview.InformationDBConst) {
		var localDDL string
		switch {
		case strings.EqualFold(string(createView.Name.ObjectName), "TABLES"):
			localDDL = sysview.InformationSchemaTablesLocalCurrentDDL
		case strings.EqualFold(string(createView.Name.ObjectName), "COLUMNS"):
			localDDL = sysview.InformationSchemaColumnsLocalCurrentDDL
		}
		if localDDL != "" {
			localStmt, parseErr := parsers.ParseOne(context.Background(), dialect.MYSQL, localDDL, lowerCaseTableNames)
			if parseErr != nil {
				return "", parseErr
			}
			defer localStmt.Free()
			localCreateView, localOK := localStmt.(*tree.CreateView)
			if !localOK {
				return "", moerr.NewInternalErrorNoCtxf(
					"local information_schema view SQL is %T, expected *tree.CreateView", localStmt)
			}
			createView = localCreateView
		}
	}
	cloneTargetDatabase := dstDBName
	if lowerCaseTableNames == 1 {
		cloneTargetDatabase = tree.NewCStr(dstDBName, lowerCaseTableNames).Compare()
	}
	remapDbInStmt(createView, remapDbContext{
		databases: map[string]string{
			tree.NewCStr(srcDBName, lowerCaseTableNames).Compare(): cloneTargetDatabase,
		},
		lowerCaseTableNames: lowerCaseTableNames,
	})
	rewritten := tree.StringWithOpts(createView, dialect.MYSQL, opts...)
	if rewritten == original {
		return sql, nil
	}
	if !strings.HasSuffix(strings.TrimSpace(rewritten), ";") {
		rewritten += ";"
	}
	return rewritten, nil
}

func rewriteCloneSequenceCreateSQL(
	sql string,
	dstDBName string,
	dstTblName string,
	lowerCaseTableNames int64,
) (string, error) {
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, lowerCaseTableNames)
	if err != nil {
		return "", err
	}
	createSequence, ok := stmt.(*tree.CreateSequence)
	if !ok {
		return "", moerr.NewInternalErrorNoCtxf(
			"clone sequence SQL is %T, expected *tree.CreateSequence", stmt)
	}
	targetName := newQualifiedCloneTableName(dstDBName, dstTblName, nil)
	createSequence.Name = &targetName
	return tree.StringWithOpts(
		createSequence,
		dialect.MYSQL,
		tree.WithSingleQuoteString(),
		tree.WithQuoteIdentifier(),
	), nil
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

func updateBranchMetaTable(
	ctx context.Context, ses *Session, bh BackgroundExec, receipts ...*cloneReceipt,
) error {
	var level string
	switch ctx.Value(tree.CloneLevelCtxKey{}).(tree.CloneLevelType) {
	case tree.NormalCloneLevelTable:
		level = dataBranchLevel_Table
	case tree.NormalCloneLevelDatabase:
		level = dataBranchLevel_Database
	case tree.NormalCloneLevelAccount:
		level = dataBranchLevel_Account
	default:
		// Restore does not publish branch metadata.
		return nil
	}
	prefix := fmt.Sprintf(insertIntoBranchMetadataSql, catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA)
	type originClone struct{ source, target uint64 }
	clonesBySnapshot := make(map[types.TS][]originClone)
	if err := execBranchCloneCatalogBatches(ctx, bh, prefix, receipts, func(receipt *cloneReceipt) (string, error) {
		resolved, err := resolveBranchCloneSource(ctx, ses, bh,
			branchCloneSource{receipt.srcAccount, receipt.srcDb, receipt.srcTbl, receipt.snapshot})
		if err != nil {
			return "", err
		}
		receipt.srcAccount, receipt.srcDb, receipt.srcTbl = resolved.source.account, resolved.source.database, resolved.source.table
		dstCtx := defines.AttachAccountId(ctx, receipt.toAccount)
		// The background owner can resolve the uncommitted target definition.
		cloneTxnOp := bh.(*backExec).backSes.GetTxnHandler().GetTxn()
		dstDB, err := ses.proc.GetSessionInfo().StorageEngine.Database(dstCtx, receipt.dstDb, cloneTxnOp)
		if err != nil {
			return "", err
		}
		dstRel, err := dstDB.Relation(dstCtx, receipt.dstTbl, nil)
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
		dstDef := dstRel.GetTableDef(dstCtx)
		clonesBySnapshot[at] = append(clonesBySnapshot[at], originClone{
			plan.SnapshotTableID(resolved.def), plan.SnapshotTableID(dstDef),
		})
		receipt.srcTableID = resolved.def.TblId
		receipt.dstTableID = dstDef.TblId
		return fmt.Sprintf("(%d, %d, %d, %d, '%s', false)", receipt.dstTableID,
			receipt.snapshotTS, receipt.srcTableID, receipt.toAccount, level), nil
	}); err != nil {
		return err
	}
	for at, clones := range clonesBySnapshot {
		for batch := range slices.Chunk(clones, dataBranchMetadataIDBatchSize) {
			ids := make([]uint64, len(batch))
			for i, clone := range batch {
				ids[i] = clone.source
			}
			origins, err := readBranchRestoreOrigins(ctx, bh, at, ids...)
			if err != nil {
				return err
			}
			var values []string
			for i, origin := range origins {
				if origin.present {
					values = append(values, fmt.Sprintf("(%d,%d)", batch[i].target, origin.root))
				}
			}
			if err = writeBranchRestoreOrigins(ctx, bh, values); err != nil {
				return err
			}
		}
	}
	return nil
}

// Routine publication must share RENAME USER's pessimistic-RC creator exclusion.
// Read the actual operator: explicit transactions do not inherit private options.
func validateCloneRoutineTransaction(ctx context.Context, bh BackgroundExec, source cloneDatabaseSource) error {
	if len(source.userDefinedFuncs) == 0 && len(source.storedProcedures) == 0 {
		return nil
	}
	op := backgroundExecTxnOperator(bh)
	if op == nil || !op.Txn().IsPessimistic() || !op.Txn().IsRCIsolation() {
		return moerr.NewNotSupported(ctx, "CLONE containing routines requires pessimistic RC")
	}
	return nil
}
