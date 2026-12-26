// Copyright 2021 Matrix Origin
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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ plan2.CompilerContext = &TxnCompilerContext{}

type TxnCompilerContext struct {
	dbName               string
	buildAlterView       bool
	dbOfView, nameOfView string
	sub                  *plan.SubscriptionMeta
	snapshot             *plan2.Snapshot
	views                []string
	//for support explain analyze
	tcw     ComputationWrapper
	execCtx *ExecCtx
	// cached backExec for subscription meta queries, reused within the same transaction
	cachedBackExec BackgroundExec
	mu             sync.Mutex
}

func (tcc *TxnCompilerContext) Close() {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	if tcc.cachedBackExec != nil {
		tcc.cachedBackExec.Close()
		tcc.cachedBackExec = nil
	}
	tcc.execCtx = nil
	tcc.snapshot = nil
	tcc.views = nil
}

func (tcc *TxnCompilerContext) GetLowerCaseTableNames() int64 {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	val, err := tcc.execCtx.ses.GetSessionSysVar("lower_case_table_names")
	if err != nil || val == nil {
		return 1
	}
	return val.(int64)
}

func (tcc *TxnCompilerContext) SetExecCtx(execCtx *ExecCtx) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	tcc.execCtx = execCtx
	tcc.views = nil
}

func (tcc *TxnCompilerContext) GetViews() []string {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.views
}

func (tcc *TxnCompilerContext) SetViews(views []string) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	tcc.views = views
}

func (tcc *TxnCompilerContext) GetSnapshot() *plan2.Snapshot {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.snapshot
}

func (tcc *TxnCompilerContext) SetSnapshot(snapshot *plan2.Snapshot) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	tcc.snapshot = snapshot
}

func (tcc *TxnCompilerContext) InitExecuteStmtParam(execPlan *plan.Execute) (*plan.Plan, tree.Statement, error) {
	owner, err := preparedStatementOwner(tcc.execCtx.reqCtx, tcc.execCtx.ses)
	if err != nil {
		return nil, nil, err
	}
	_, p, st, _, owned, err := initExecuteStmtParamInSession(
		tcc.execCtx,
		owner,
		tcc.execCtx.ses,
		tcc.tcw.(*TxnComputationWrapper),
		execPlan,
		"",
		false, // EXPLAIN must never rebind private view dependencies.
	)
	if err == nil && !tcc.execCtx.ses.IsBackgroundSession() {
		var authStats statistic.StatsArray
		authStats, err = authenticateUserCanExecutePrepareOrExecute(tcc.execCtx.reqCtx, owner, st, p)
		statistic.StatsInfoFromContext(tcc.execCtx.reqCtx).PermissionAuth.Add(&authStats)
	}
	if owned && st != nil {
		st.Free()
		st = nil
	}
	return p, st, err
}

func (tcc *TxnCompilerContext) GetStatsCache() *plan2.StatsCache {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.execCtx.ses.GetStatsCache()
}

func InitTxnCompilerContext(db string) *TxnCompilerContext {
	return &TxnCompilerContext{dbName: db}
}

func (tcc *TxnCompilerContext) SetBuildingAlterView(yesOrNo bool, dbName, viewName string) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	tcc.buildAlterView = yesOrNo
	tcc.dbOfView = dbName
	tcc.nameOfView = viewName
}

func (tcc *TxnCompilerContext) GetBuildingAlterView() (bool, string, string) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.buildAlterView, tcc.dbOfView, tcc.nameOfView
}

// MySQLDDLCompat is session-local and is never inherited by background SQL.
func (tcc *TxnCompilerContext) MySQLDDLCompat() bool {
	if tcc.execCtx == nil {
		return false
	}
	ses, ok := tcc.GetSession().(*Session)
	return ok && ses.mysqlDDLCompat()
}

// ClientUpdateCounts opts in only for foreground MySQL requests that set
// mo_update_changed_rows. Background executors use the matched count for
// internal state transitions.
func (tcc *TxnCompilerContext) ClientUpdateCounts() bool {
	if tcc.execCtx == nil || tcc.execCtx.reqCtx == nil || defines.IsInternalExecutor(tcc.execCtx.reqCtx) {
		return false
	}
	ses, ok := tcc.GetSession().(*Session)
	if !ok || ses == nil {
		return false
	}
	if frozen := tcc.execCtx.preparedCountChangedRows; frozen != nil {
		if !*frozen || ses.GetIsInternal() {
			return false
		}
	} else if !ses.updateChangedRows() {
		return false
	}
	switch tcc.execCtx.stmt.(type) {
	case *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
		return false
	}
	return true
}

func (tcc *TxnCompilerContext) GetSession() FeSession {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.execCtx.ses
}

func (tcc *TxnCompilerContext) GetTxnHandler() *TxnHandler {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	if reader := tcc.execCtx.showMetadataRead; reader != nil {
		return reader.backSes.GetTxnHandler()
	}
	return tcc.execCtx.ses.GetTxnHandler()
}

func (tcc *TxnCompilerContext) GetUserName() string {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.execCtx.ses.GetUserName()
}

func (tcc *TxnCompilerContext) SetDatabase(db string) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	tcc.dbName = db
}

func (tcc *TxnCompilerContext) GetDatabase() string {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.dbName
}

func (tcc *TxnCompilerContext) DefaultDatabase() string {
	tcc.mu.Lock()
	db := tcc.dbName
	execCtx := tcc.execCtx
	tcc.mu.Unlock()
	if execCtx != nil && execCtx.input != nil && execCtx.input.restoreView != nil {
		if restoreDatabase := execCtx.input.restoreView.defaultDatabase; restoreDatabase != "" {
			return restoreDatabase
		}
	}
	// remapdb: when the current database is a remap source, unqualified names
	// (tables, views, ...) resolve against the destination. USE is deliberately
	// NOT remapped, so the session's actual current database (database()) stays
	// the source; only name resolution is redirected. Qualified references are
	// remapped separately at the AST level by applyRemapDb.
	if execCtx != nil && len(execCtx.remapDb) > 0 {
		if dst, ok := execCtx.remapDb[db]; ok {
			return dst
		}
	}
	return db
}

func (tcc *TxnCompilerContext) GetRootSql() string {
	tcc.mu.Lock()
	execCtx := tcc.execCtx
	if execCtx != nil && execCtx.rootSQLOverride != nil {
		rootSQL := execCtx.rootSQLOverride.text
		tcc.mu.Unlock()
		return rootSQL
	}
	ses := execCtx.ses
	tcc.mu.Unlock()
	return ses.GetSql()
}

// GetRootSQLMode reports the mode used to parse the root SQL text when it was
// supplied explicitly, including an explicitly empty mode.
func (tcc *TxnCompilerContext) GetRootSQLMode() (string, bool) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	execCtx := tcc.execCtx
	if execCtx == nil {
		return "", false
	}
	if execCtx.rootSQLOverride != nil {
		return execCtx.rootSQLOverride.mode, true
	}
	if execCtx.input == nil || !execCtx.input.useParserSQLMode {
		return "", false
	}
	return execCtx.input.parserSQLMode, true
}

// GetRestoreViewSecurityType reports the security type saved for this restore
// statement. An empty result leaves ordinary CREATE VIEW session semantics in place.
func (tcc *TxnCompilerContext) GetRestoreViewSecurityType() string {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	execCtx := tcc.execCtx
	if execCtx == nil || execCtx.input == nil || execCtx.input.restoreView == nil {
		return ""
	}
	return execCtx.input.restoreView.securityType
}

// GetRestoreViewLegacyRightJoinUsingStar reports whether a restored view was
// persisted before MySQL 8.0 RIGHT JOIN USING star ordering took effect.
func (tcc *TxnCompilerContext) GetRestoreViewLegacyRightJoinUsingStar() bool {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	execCtx := tcc.execCtx
	if execCtx == nil || execCtx.input == nil || execCtx.input.restoreView == nil {
		return false
	}
	return execCtx.input.restoreView.legacyRightJoinUsingStar
}

// GetRestoreViewLegacyIntegerCast applies only while replaying stored CREATE VIEW SQL.
func (tcc *TxnCompilerContext) GetRestoreViewLegacyIntegerCast() bool {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	execCtx := tcc.execCtx
	return execCtx != nil && execCtx.input != nil && execCtx.input.restoreView != nil && execCtx.input.restoreView.legacyIntegerCast
}

// GetRestoreViewLegacyEpoch applies only while replaying stored CREATE VIEW SQL.
func (tcc *TxnCompilerContext) GetRestoreViewLegacyEpoch() bool {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	execCtx := tcc.execCtx
	return execCtx != nil && execCtx.input != nil && execCtx.input.restoreView != nil && execCtx.input.restoreView.legacyEpoch
}

func (tcc *TxnCompilerContext) GetAccountId() (uint32, error) {
	return tcc.execCtx.ses.GetAccountId(), nil
}

func (tcc *TxnCompilerContext) GetAccountName() string {
	return tcc.execCtx.ses.GetTenantName()
}

func (tcc *TxnCompilerContext) GetContext() context.Context {
	return tcc.execCtx.reqCtx
}

func (tcc *TxnCompilerContext) SetContext(ctx context.Context) {
	tcc.execCtx.reqCtx = ctx
}

// ResolveViewPrivilegeSnapshot mirrors the logical-account and snapshot
// selection in getRelation. Subscription physical-account switching is not
// included: grants on a subscription are checked in the requesting account.
func (tcc *TxnCompilerContext) ResolveViewPrivilegeSnapshot(snapshot *plan2.Snapshot) (uint32, *plan2.Snapshot, error) {
	account, err := defines.GetAccountId(tcc.execCtx.reqCtx)
	if err != nil {
		return 0, nil, err
	}
	if !plan2.IsSnapshotValid(snapshot) {
		return account, nil, nil
	}
	txn := tcc.GetTxnHandler().GetTxn()
	if txn == nil {
		return 0, nil, moerr.NewInternalError(tcc.execCtx.reqCtx, "view resolution requires an active transaction")
	}
	if !snapshot.TS.Less(txn.Txn().SnapshotTS) {
		// A prepared plan can run after this timestamp becomes historical.
		// A cross-account hint would then switch the resolved account, so
		// require it to be historical when the view is bound.
		if snapshot.Tenant != nil && snapshot.Tenant.TenantID != account {
			return 0, nil, moerr.NewInternalError(tcc.execCtx.reqCtx, "cross-account view snapshot must precede the transaction snapshot")
		}
		return account, snapshot, nil
	}
	if snapshot.Tenant != nil {
		account = snapshot.Tenant.TenantID
	}
	return account, snapshot, nil
}

func (tcc *TxnCompilerContext) DatabaseExists(name string, snapshot *plan2.Snapshot) bool {
	var err error
	tempCtx := tcc.execCtx.reqCtx
	txn := tcc.GetTxnHandler().GetTxn()

	// change txn to snapshot txn
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			tempCtx = context.WithValue(tempCtx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	//open database
	ses := tcc.GetSession()
	_, err = tcc.GetTxnHandler().GetStorage().Database(tempCtx, name, txn)
	if err != nil {
		ses.Error(tempCtx,
			"Failed to get database",
			zap.String("databaseName", name),
			zap.Error(err))
		return false
	}

	return true
}

func (tcc *TxnCompilerContext) GetDatabaseId(dbName string, snapshot *plan2.Snapshot) (uint64, error) {
	dbName, _, err := tcc.ensureDatabaseIsNotEmpty(dbName, false, snapshot)
	if err != nil {
		return 0, err
	}
	tempCtx := tcc.execCtx.reqCtx
	txn := tcc.GetTxnHandler().GetTxn()
	// change txn to snapshot txn

	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			tempCtx = context.WithValue(tempCtx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	database, err := tcc.GetTxnHandler().GetStorage().Database(tempCtx, dbName, txn)
	if err != nil {
		return 0, err
	}
	databaseId, err := strconv.ParseUint(database.GetDatabaseId(tempCtx), 10, 64)
	if err != nil {
		return 0, moerr.NewInternalErrorf(tempCtx, "The databaseid of '%s' is not a valid number", dbName)
	}
	return databaseId, nil
}

func (tcc *TxnCompilerContext) GetDatabaseCreateSql(dbName string, snapshot *plan2.Snapshot) (string, error) {
	dbName, _, err := tcc.ensureDatabaseIsNotEmpty(dbName, false, snapshot)
	if err != nil {
		return "", err
	}
	tempCtx := tcc.execCtx.reqCtx
	txn := tcc.GetTxnHandler().GetTxn()
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)
		if snapshot.Tenant != nil {
			tempCtx = context.WithValue(tempCtx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}
	database, err := tcc.GetTxnHandler().GetStorage().Database(tempCtx, dbName, txn)
	if err != nil {
		return "", err
	}
	return database.GetCreateSql(tempCtx), nil
}

func (tcc *TxnCompilerContext) LoadFileRoot() string {
	if pu := getPuIfPresent(tcc.GetSession().GetService()); pu != nil && pu.SV != nil {
		return pu.SV.SecureFilePriv
	}
	return ""
}

func (tcc *TxnCompilerContext) GetConfig(varName string, dbName string, tblName string) (string, error) {
	switch varName {
	case "unique_check_on_autoincr":
		// check if the database is a system database
		if _, ok := sysDatabases[dbName]; !ok {
			ses := tcc.GetSession()
			if _, ok := ses.(*backSession); ok {
				return "None", nil
			}
			ret, err := ses.GetConfig(tcc.GetContext(), varName, dbName, tblName)
			if err != nil {
				return "", err
			}
			if ret != nil {
				return ret.(string), nil
			}
			return "None", nil
		}
		return "Check", nil
	default:
	}
	return "", moerr.NewInternalErrorf(tcc.GetContext(), "The variable '%s' is not a valid database level variable", varName)
}

// for system_metrics.metric and system.statement_info,
// it is special under the no sys account, should switch into the sys account first.
func ShouldSwitchToSysAccount(dbName string, tableName string) bool {
	if dbName == catalog.MO_SYSTEM && tableName == catalog.MO_STATEMENT {
		return true
	}

	if dbName == catalog.MO_SYSTEM_METRICS && (tableName == catalog.MO_METRIC || tableName == catalog.MO_SQL_STMT_CU) {
		return true
	}
	return false
}

// getRelation returns the context (maybe updated) and the relation
func (tcc *TxnCompilerContext) getRelation(
	dbName string,
	tableName string,
	sub *plan.SubscriptionMeta,
	snapshot *plan2.Snapshot,
) (context.Context, engine.Relation, error) {
	return tcc.getRelationWithLocalBinding(dbName, tableName, sub, snapshot, nil)
}

func (tcc *TxnCompilerContext) getRelationWithLocalBinding(
	dbName, tableName string, sub *plan.SubscriptionMeta, snapshot *plan2.Snapshot, local *bool,
) (context.Context, engine.Relation, error) {
	dbName, _, err := tcc.ensureDatabaseIsNotEmpty(dbName, false, snapshot)
	if err != nil {
		return nil, nil, err
	}

	var (
		start   = time.Now()
		ses     = tcc.GetSession()
		txn     = tcc.GetTxnHandler().GetTxn()
		tempCtx = tcc.execCtx.reqCtx
	)

	defer func() {
		v2.GetRelationDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			tempCtx = context.WithValue(tempCtx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	account := ses.GetTenantInfo()
	if isClusterTable(dbName, tableName) {
		//if it is the cluster table in the general account, switch into the sys account
		if account != nil && account.GetTenantID() != sysAccountID {
			tempCtx = defines.AttachAccountId(tempCtx, sysAccountID)
		}
	}
	if sub != nil {
		tempCtx = defines.AttachAccountId(tempCtx, uint32(sub.AccountId))
		dbName = sub.DbName
	}

	if ShouldSwitchToSysAccount(dbName, tableName) {
		tempCtx = defines.AttachAccountId(tempCtx, uint32(sysAccountID))
	}

	start = time.Now()

	var (
		db    engine.Database
		table engine.Relation
	)

	//open database
	if db, err = tcc.GetTxnHandler().GetStorage().Database(
		tempCtx, dbName, txn,
	); err != nil {
		// ExpectedEOB means the database is not visible at this snapshot.
		// Treat as "database not found" so callers handle it like a missing entity.
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return nil, nil, nil
		}
		ses.Error(
			tempCtx,
			"fe-get-database-failed",
			zap.String("db-name", dbName),
			zap.Error(err),
		)
		return nil, nil, err
	} else {
		v2.OpenDBDurationHistogram.Observe(time.Since(start).Seconds())
	}

	start = time.Now()

	if table, err = db.Relation(tempCtx, tableName, nil); err != nil {
		// maybe have (if exists)
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	v2.OpenTableDurationHistogram.Observe(time.Since(start).Seconds())

	if local != nil {
		*local = sub == nil && !db.IsSubscription(tempCtx)
	}
	return tempCtx, table, nil
}

func (tcc *TxnCompilerContext) ensureDatabaseIsNotEmpty(dbName string, checkSub bool, snapshot *plan2.Snapshot) (string, *plan.SubscriptionMeta, error) {
	start := time.Now()
	defer func() {
		v2.EnsureDatabaseDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	if len(dbName) == 0 {
		dbName = tcc.DefaultDatabase()
	}
	if len(dbName) == 0 {
		return "", nil, moerr.NewNoDB(tcc.GetContext())
	}
	var sub *plan.SubscriptionMeta
	var err error
	if checkSub && !util.DbIsSystemDb(dbName) {
		sub, err = tcc.GetSubscriptionMeta(dbName, snapshot)
		if err != nil {
			return "", nil, err
		}
	}
	return dbName, sub, nil
}

func (tcc *TxnCompilerContext) ResolveById(tableId uint64, snapshot *plan2.Snapshot) (*plan2.ObjectRef, *plan2.TableDef, error) {
	tempCtx := tcc.execCtx.reqCtx
	txn := tcc.GetTxnHandler().GetTxn()

	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			tempCtx = context.WithValue(tempCtx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	eng := tcc.GetTxnHandler().GetStorage()
	dbName, tableName, table, err := eng.GetRelationById(tempCtx, txn, tableId)
	if err != nil {
		return nil, nil, err
	}

	// convert
	returnTableID := int64(tableId)
	obj := &plan2.ObjectRef{
		SchemaName: dbName,
		ObjName:    tableName,
		Obj:        returnTableID,
	}
	tableDef := plan2.CloneTableDefForPlan(table.GetTableDef(tempCtx), true)
	if err := plan2.MigrateLegacyCatalogTableDef(tempCtx, tableDef); err != nil {
		return nil, nil, err
	}
	return obj, tableDef, nil
}

func (tcc *TxnCompilerContext) ResolveSubscriptionTableById(tableId uint64, subMeta *plan.SubscriptionMeta) (*plan2.ObjectRef, *plan2.TableDef, error) {
	if subMeta != nil && subMeta.QueryDefinition != "" {
		return nil, nil, moerr.NewNotSupported(tcc.GetContext(), "physical table access for a query publication")
	}
	txn := tcc.GetTxnHandler().GetTxn()

	pubContext := tcc.execCtx.reqCtx
	if subMeta != nil {
		pubContext = context.WithValue(pubContext, defines.TenantIDKey{}, uint32(subMeta.AccountId))
	}

	eng := tcc.GetTxnHandler().GetStorage()
	dbName, tableName, table, err := eng.GetRelationById(pubContext, txn, tableId)
	if err != nil {
		return nil, nil, err
	}

	// convert
	returnTableID := int64(tableId)
	obj := &plan2.ObjectRef{
		SchemaName: dbName,
		ObjName:    tableName,
		Obj:        returnTableID,
	}
	tableDef := plan2.CloneTableDefForPlan(table.GetTableDef(pubContext), true)
	if err := plan2.MigrateLegacyCatalogTableDef(pubContext, tableDef); err != nil {
		return nil, nil, err
	}
	return obj, tableDef, nil
}

func (tcc *TxnCompilerContext) Resolve(dbName string, tableName string, snapshot *plan2.Snapshot) (*plan2.ObjectRef, *plan2.TableDef, error) {
	return tcc.resolveTable(dbName, tableName, snapshot, nil, true)
}

// ResolvePublishedViewRelation uses ordinary resolution and reports whether the
// relation came from a non-subscription database in the effective binder context.
func (tcc *TxnCompilerContext) ResolvePublishedViewRelation(dbName, tableName string, snapshot *plan2.Snapshot) (*plan2.ObjectRef, *plan2.TableDef, bool, error) {
	var local bool
	ref, def, err := tcc.resolveTable(dbName, tableName, snapshot, &local, true)
	return ref, def, local, err
}

// ResolveForAlterCopy exposes the persisted bindings so the COPY planner can
// identify materialized values whose definitions need recomputing.
func (tcc *TxnCompilerContext) ResolveForAlterCopy(dbName, tableName string) (*plan2.ObjectRef, *plan2.TableDef, error) {
	return tcc.ResolveUnnormalizedTable(dbName, tableName, nil)
}

func (tcc *TxnCompilerContext) ResolveUnnormalizedTable(dbName, tableName string, snapshot *plan2.Snapshot) (*plan2.ObjectRef, *plan2.TableDef, error) {
	return tcc.resolveTable(dbName, tableName, snapshot, nil, false)
}

func (tcc *TxnCompilerContext) resolveTable(dbName, tableName string, snapshot *plan2.Snapshot, local *bool, normalize bool) (*plan2.ObjectRef, *plan2.TableDef, error) {
	start := time.Now()
	defer func() {
		end := time.Since(start).Seconds()
		v2.TxnStatementResolveDurationHistogram.Observe(end)
		v2.TotalResolveDurationHistogram.Observe(end)
	}()

	// In order to be compatible with various GUI clients and BI tools, lower case db and table name if it's a mysql system table
	if slices.Contains(mysql.CaseInsensitiveDbs, strings.ToLower(dbName)) {
		dbName = strings.ToLower(dbName)
		tableName = sqlcompat.ToLower(tableName)
	}

	dbName, sub, err := tcc.ensureDatabaseIsNotEmpty(dbName, true, snapshot)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoDB) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	if sub != nil {
		isSubMetaTable := pubsub.InSubMetaTables(sub, tableName)
		if !isSubMetaTable {
			return nil, nil, nil
		}
	}

	// Check if it is a temporary table in the current session
	realName, isTmpTable := tcc.GetSession().GetTempTable(dbName, tableName)
	if isTmpTable {
		tableName = realName
	}

	ctx, table, err := tcc.getRelationWithLocalBinding(dbName, tableName, sub, snapshot, local)
	if err != nil {
		return nil, nil, err
	}
	if table == nil {
		return nil, nil, nil
	}
	tableDef := plan2.CloneTableDefForPlan(table.GetTableDef(ctx), true)
	if normalize {
		if err := plan2.MigrateLegacyCatalogTableDef(ctx, tableDef); err != nil {
			return nil, nil, err
		}
	}
	tableDef.IsTemporary = isTmpTable

	// convert
	var subscriptionName string
	var pubAccountId int32 = -1
	if sub != nil {
		subscriptionName = sub.SubName
		pubAccountId = sub.AccountId
		dbName = sub.DbName
	}

	tableID := int64(table.GetTableID(ctx))
	obj := &plan2.ObjectRef{
		SchemaName:       dbName,
		ObjName:          tableName,
		Obj:              tableID,
		SubscriptionName: subscriptionName,
	}
	if pubAccountId != -1 {
		obj.PubInfo = &plan.PubInfo{
			TenantId: pubAccountId,
		}
	}
	return obj, tableDef, nil
}

func (tcc *TxnCompilerContext) ResolveInvisibleIndexNames(ref *plan.ObjectRef, snapshot *plan.Snapshot) ([]string, error) {
	return compile.ResolveInvisibleIndexNames(tcc.GetContext(), tcc.GetProcess(), ref, snapshot)
}

func (tcc *TxnCompilerContext) ResolveIndexTableByRef(
	ref *plan.ObjectRef,
	tblName string,
	snapshot *plan2.Snapshot,
) (*plan2.ObjectRef, *plan2.TableDef, error) {
	start := time.Now()
	defer func() {
		end := time.Since(start).Seconds()
		v2.TxnStatementResolveDurationHistogram.Observe(end)
		v2.TotalResolveDurationHistogram.Observe(end)
	}()

	// no need to ensureDatabaseIsNotEmpty

	var subMeta *plan.SubscriptionMeta
	if ref.PubInfo != nil {
		subMeta = &plan.SubscriptionMeta{
			AccountId: ref.PubInfo.TenantId,
			DbName:    ref.SchemaName,
		}
	}

	// Check if it is a temporary table in the current session
	realName, isTmpTable := tcc.GetSession().GetTempTable(ref.SchemaName, tblName)
	if isTmpTable {
		tblName = realName
	}

	ctx, table, err := tcc.getRelation(ref.SchemaName, tblName, subMeta, snapshot)
	if err != nil {
		return nil, nil, err
	}
	if table == nil {
		return nil, nil, moerr.NewNoSuchTable(ctx, ref.SchemaName, tblName)
	}

	tableID := int64(table.GetTableID(ctx))
	obj := &plan2.ObjectRef{
		SchemaName:       ref.SchemaName,
		ObjName:          tblName,
		Obj:              tableID,
		SubscriptionName: ref.SubscriptionName,
		PubInfo:          ref.PubInfo,
	}

	tableDef := plan2.CloneTableDefForPlan(table.GetTableDef(ctx), true)
	if err := plan2.MigrateLegacyCatalogTableDef(ctx, tableDef); err != nil {
		return nil, nil, err
	}
	if tableDef.IsTemporary {
		tableDef.Name = tblName
	}

	return obj, tableDef, nil
}

func (tcc *TxnCompilerContext) ResolveUdf(name string, args []*plan.Expr) (*function.Udf, error) {
	return tcc.ResolveUdfInDatabase(tcc.DefaultDatabase(), name, args)
}

// ResolveUdfInDatabase keeps both identifiers separate. Dots and quotes in a
// delimited identifier are data, even when the caller has no current database.
func (tcc *TxnCompilerContext) ResolveUdfInDatabase(db, name string, args []*plan.Expr) (udf *function.Udf, err error) {
	var matchNum int
	var argstr string
	var argTypeStr string
	var sql string
	var erArray []ExecResult

	start := time.Now()
	defer func() {
		v2.TxnStatementResolveUdfDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	ses := tcc.GetSession()
	ctx := tcc.execCtx.reqCtx

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
		if execResultArrayHasData(erArray) {
			if matchNum < 1 {
				err = errors.Join(err, moerr.NewInvalidInput(ctx, fmt.Sprintf("No matching function for call to %s(%s)", name, argTypeStr)))
			} else if matchNum > 1 {
				err = errors.Join(err, moerr.NewInvalidInput(ctx, fmt.Sprintf("call to %s(%s) is ambiguous", name, argTypeStr)))
			}
		}
	}()
	if err != nil {
		return nil, err
	}

	sql = fmt.Sprintf(`select args, body, language, rettype, db, modified_time, sql_mode from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s";`,
		escapeSQLStringForDoubleQuotes(name), escapeSQLStringForDoubleQuotes(db))
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if execResultArrayHasData(erArray) {
		fromList := make([]types.Type, len(args))
		for i, arg := range args {
			fromList[i] = types.Type{
				Oid:   types.T(arg.Typ.Id),
				Width: arg.Typ.Width,
				Scale: arg.Typ.Scale,
			}

			argTypeStr += strings.ToLower(fromList[i].String())
			if i+1 != len(args) {
				argTypeStr += ", "
			}
		}

		// find function which has min type cast cost in reload functions
		type MatchUdf struct {
			Udf      *function.Udf
			Cost     int
			TypeList []types.T
		}
		matchedList := make([]*MatchUdf, 0)

		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			argstr, err = erArray[0].GetString(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			udf = &function.Udf{}
			udf.Body, err = erArray[0].GetString(ctx, i, 1)
			if err != nil {
				return nil, err
			}
			udf.Language, err = erArray[0].GetString(ctx, i, 2)
			if err != nil {
				return nil, err
			}
			udf.RetType, err = erArray[0].GetString(ctx, i, 3)
			if err != nil {
				return nil, err
			}
			udf.Db, err = erArray[0].GetString(ctx, i, 4)
			if err != nil {
				return nil, err
			}
			udf.ModifiedTime, err = erArray[0].GetString(ctx, i, 5)
			if err != nil {
				return nil, err
			}
			udf.ModifiedTime = strings.ReplaceAll(udf.ModifiedTime, " ", "_")
			udf.ModifiedTime = strings.ReplaceAll(udf.ModifiedTime, ":", "-")
			mode, getErr := erArray[0].GetString(ctx, i, 6)
			if getErr != nil {
				return nil, getErr
			}
			udf.SQLMode = &mode
			// arg type check
			argList := make([]*function.Arg, 0)
			err = json.Unmarshal([]byte(argstr), &argList)
			if err != nil {
				return nil, err
			}
			if len(argList) != len(args) { // mismatch
				continue
			}

			toList := make([]types.T, len(args))
			for j := range argList {
				if fromList[j].IsDecimal() && argList[j].Type == "decimal" {
					toList[j] = fromList[j].Oid
				} else {
					toList[j] = types.Types[argList[j].Type]
				}
			}

			canCast, cost := function.UdfArgTypeMatch(fromList, toList)
			if !canCast { // mismatch
				continue
			}

			udf.Args = argList
			matchedList = append(matchedList, &MatchUdf{
				Udf:      udf,
				Cost:     cost,
				TypeList: toList,
			})
		}

		if len(matchedList) == 0 {
			return nil, err
		}

		slices.SortFunc(matchedList, func(a, b *MatchUdf) int {
			return cmp.Compare(a.Cost, b.Cost)
		})

		minCost := matchedList[0].Cost
		for _, matchUdf := range matchedList {
			if matchUdf.Cost == minCost {
				matchNum++
			}
		}

		if matchNum == 1 {
			if cw, ok := tcc.execCtx.cw.(*TxnComputationWrapper); ok && matchedList[0].Udf.Language == string(tree.SQL) {
				cw.hasSQLUDF = true
			}
			matchedList[0].Udf.ArgsType = function.UdfArgTypeCast(fromList, matchedList[0].TypeList)
			return matchedList[0].Udf, err
		}

		return nil, err
	} else {
		return nil, moerr.NewNotSupportedf(ctx, "function or operator '%s'", name)
	}
}

func (tcc *TxnCompilerContext) ResolveVariable(varName string, isSystemVar, isGlobalVar bool) (varValue interface{}, err error) {
	stats := statistic.StatsInfoFromContext(tcc.execCtx.reqCtx)
	start := time.Now()
	defer func() {
		stats.AddBuildPlanResolveVarConsumption(time.Since(start))
	}()

	ctx := tcc.execCtx.reqCtx
	// Local procedure expressions are bound using the caller's compiler
	// context, but their session SQL mode belongs to the active procedure.
	if isSystemVar && !isGlobalVar && strings.EqualFold(varName, "sql_mode") {
		if procedure, ok := ctx.Value(procedureSQLModeKey{}).(*procedureExecutionScope); ok {
			return procedure.sqlMode, nil
		}
	}

	// Procedure locals belong to ordinary variable lookup, not the system
	// variable namespace. A same-named local must not shadow system values
	// used while planning a statement inside a procedure.
	if !isSystemVar {
		if val, ok := resolveStoredProcedureVariable(ctx, varName); ok {
			return val, nil
		}
	}

	if isSystemVar {
		if staged := tcc.execCtx.setVariables; staged != nil {
			variables := staged.session
			if isGlobalVar {
				variables = staged.global
			}
			canonical := canonicalSystemVariableName(varName)
			if value, ok := variables[canonical]; ok {
				if !isGlobalVar && canonical == "timestamp" {
					if seconds, overridden := sessionTimestampOverrideValue(value); overridden {
						return seconds, nil
					}
					if staged.unoverriddenUnixTime > 0 {
						return unixNanoToTimestampSysVar(staged.unoverriddenUnixTime), nil
					}
					return currentStatementTimestampSysVar(tcc.execCtx, tcc.GetSession()), nil
				}
				return value, nil
			}
		}
		if strings.EqualFold(varName, ProtectedDatabases) {
			switch ses := tcc.GetSession().(type) {
			case *Session:
				if ses.GetFromRealUser() {
					return protectedPolicyValueForStatement(ctx, ses)
				}
			case *backSession:
				if ses.protectedPolicy != nil {
					return ses.protectedPolicy.raw, nil
				}
			}
		}
		if isGlobalVar {
			if varValue, err = tcc.GetSession().GetGlobalSysVar(varName); err != nil {
				return
			}
		} else {
			if varValue, err = tcc.GetSession().GetSessionSysVar(varName); err != nil {
				return
			}
		}
	} else {
		var udVar *UserDefinedVar
		if udVar, err = tcc.lookupUserDefinedVar(varName); err != nil {
			return nil, err
		}

		if udVar != nil {
			varValue = udVar.Value
		}
	}

	return
}

func (tcc *TxnCompilerContext) lookupUserDefinedVar(name string) (*UserDefinedVar, error) {
	name = strings.TrimPrefix(name, plan2.ProcedureUserVariablePrefix)
	if staged := tcc.execCtx.setVariables; staged != nil {
		if value := staged.user[sqlcompat.ToLower(name)]; value != nil {
			return value, nil
		}
	}
	// SET, DECLARE and DO inside the outer procedure are evaluated on the
	// client compiler context. Earlier assignments in this SET take priority.
	if ctx := tcc.execCtx.reqCtx; ctx != nil {
		scope, _ := ctx.Value(procedureSQLModeKey{}).(*procedureExecutionScope)
		if variable := scope.output(name); variable != nil {
			return variable, nil
		}
	}
	return tcc.GetSession().lookupUserDefinedVar(name)
}

func (tcc *TxnCompilerContext) ResolveVariableIsBin(varName string, isSystemVar, _ bool) (bool, error) {
	if _, ok := resolveStoredProcedureVariable(tcc.execCtx.reqCtx, varName); ok {
		return false, nil
	}
	if isSystemVar {
		return false, nil
	}
	udVar, err := tcc.lookupUserDefinedVar(varName)
	return udVar != nil && udVar.Type.Oid == types.T_varbinary, err
}

func (tcc *TxnCompilerContext) BindingSetExpression() bool {
	return tcc.execCtx != nil && tcc.execCtx.input != nil && tcc.execCtx.input.isSetExpression
}

func (tcc *TxnCompilerContext) ResolveUserVariableType(name string) (vector.PrepareParamKind, uint8, bool, error) {
	kind, collation, _, tracked, _, err := tcc.resolveUserVariableBinding(name)
	return kind, collation, tracked, err
}

func (tcc *TxnCompilerContext) resolveUserVariableBinding(name string) (vector.PrepareParamKind, uint8, plan.Type, bool, bool, error) {
	planType := func(typ types.Type, members string) plan.Type {
		result := vector.TypeToProtoType(typ)
		result.Enumvalues = members
		return result
	}
	if value, ok := resolveStoredProcedureVariable(tcc.execCtx.reqCtx, name); ok {
		kind := prepareParamKindFromValue(value)
		return kind, 0, vector.TypeToProtoType(userVariableValueType(value, kind, false, types.Type{})), false, false, nil
	}
	name = strings.TrimPrefix(name, plan2.ProcedureUserVariablePrefix)
	if tcc.execCtx != nil {
		if staged := tcc.execCtx.setVariables; staged != nil {
			if variable := staged.user[sqlcompat.ToLower(name)]; variable != nil {
				typ := variable.Type
				return prepareParamKindFromType(typ.Oid), typ.Charset, planType(typ, variable.SetMembers), true, true, nil
			}
		}
		for _, binding := range tcc.execCtx.boundUserVariableTypes {
			if strings.EqualFold(binding.name, name) {
				if !binding.exists {
					return vector.PrepareParamNone, 0, vector.TypeToProtoType(types.T_text.ToType()), true, true, nil
				}
				return prepareParamKindFromType(binding.valueType.Oid), binding.valueType.Charset, planType(binding.valueType, binding.setMembers), true, true, nil
			}
		}
	}
	variable, err := tcc.lookupUserDefinedVar(name)
	var kind vector.PrepareParamKind
	var collation uint8
	valueType := types.T_text.ToType()
	var members string
	if variable != nil {
		valueType, members = variable.Type, variable.SetMembers
		kind, collation = prepareParamKindFromType(valueType.Oid), valueType.Charset
	}
	tracked := false
	if _, isClientSession := tcc.GetSession().(*Session); isClientSession && tcc.execCtx != nil {
		if cw, ok := tcc.execCtx.cw.(*TxnComputationWrapper); ok {
			name = sqlcompat.ToLower(name)
			found := false
			for _, dep := range cw.userVarTypes {
				if dep.name == name {
					found = true
					break
				}
			}
			if !found {
				cw.userVarTypes = append(cw.userVarTypes, userVariableTypeDependency{
					name: name, valueType: valueType, setMembers: members, exists: variable != nil,
				})
			}
			tracked = true
		}
	}
	if err != nil {
		return vector.PrepareParamNone, 0, plan.Type{}, tracked, false, err
	}
	return kind, collation, planType(valueType, members), tracked, false, nil
}

func (tcc *TxnCompilerContext) ResolveUserVariableValueType(name string) (plan.Type, vector.PrepareParamKind, uint8, bool, bool, error) {
	kind, collation, typ, tracked, frozen, err := tcc.resolveUserVariableBinding(name)
	return typ, kind, collation, tracked, frozen, err
}

func (tcc *TxnCompilerContext) ResolveConnectionCollation() (uint8, bool, error) {
	value, err := tcc.ResolveVariable("collation_connection", true, false)
	if err != nil {
		return 0, false, err
	}
	name, ok := value.(string)
	if !ok {
		return 0, false, moerr.NewInternalErrorNoCtx("invalid connection collation")
	}
	identity := types.TextCollationForName(name)
	if _, client := tcc.GetSession().(*Session); client && tcc.execCtx != nil {
		if cw, ok := tcc.execCtx.cw.(*TxnComputationWrapper); ok {
			cw.connectionCollation, cw.hasConnectionCollation = identity, true
			return identity, true, nil
		}
	}
	return identity, false, nil
}

func (tcc *TxnCompilerContext) ResolveVariablePrepareParamKind(
	varName string,
	isSystemVar, isGlobalVar bool,
) (vector.PrepareParamKind, error) {
	if value, ok := resolveStoredProcedureVariable(tcc.execCtx.reqCtx, varName); ok {
		return prepareParamKindFromValue(value), nil
	}
	if isSystemVar {
		value, err := tcc.ResolveVariable(varName, true, isGlobalVar)
		if err != nil {
			return vector.PrepareParamNone, err
		}
		return prepareParamKindFromValue(value), nil
	}
	udVar, err := tcc.lookupUserDefinedVar(varName)
	if udVar == nil {
		return vector.PrepareParamNone, err
	}
	return prepareParamKindFromType(udVar.Type.Oid), nil
}

func resolveStoredProcedureVariable(ctx context.Context, varName string) (interface{}, bool) {
	inSp, _ := ctx.Value(defines.InSp{}).(bool)
	if !inSp || strings.HasPrefix(varName, plan2.ProcedureUserVariablePrefix) {
		return nil, false
	}
	tmpScope, ok := ctx.Value(defines.VarScopeKey{}).(*[]map[string]interface{})
	if !ok {
		return nil, false
	}
	name := sqlcompat.ToLower(varName)
	for i := len(*tmpScope) - 1; i >= 0; i-- {
		if val, ok := (*tmpScope)[i][name]; ok {
			return val, true
		}
	}
	return nil, false
}

func (tcc *TxnCompilerContext) ResolveAccountIds(accountNames []string) (accountIds []uint32, err error) {
	var sql string
	var erArray []ExecResult
	var targetAccountId uint64
	if len(accountNames) == 0 {
		return []uint32{}, nil
	}

	dedup := make(map[string]int8)
	for _, name := range accountNames {
		dedup[name] = 1
	}

	ses := tcc.GetSession()
	ctx := tcc.execCtx.reqCtx
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return nil, err
	}

	for name := range dedup {
		sql, err = getSqlForCheckTenant(ctx, name)
		if err != nil {
			return nil, err
		}
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return nil, err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return nil, err
		}

		if execResultArrayHasData(erArray) {
			for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
				targetAccountId, err = erArray[0].GetUint64(ctx, i, 0)
				if err != nil {
					return nil, err
				}
			}
			accountIds = append(accountIds, uint32(targetAccountId))
		} else {
			return nil, moerr.NewInternalErrorf(ctx, "there is no account %s", name)
		}
	}
	return accountIds, err
}

func (tcc *TxnCompilerContext) Stats(obj *plan2.ObjectRef, snapshot *plan2.Snapshot) (*pb.StatsInfo, error) {
	statser := statistic.StatsInfoFromContext(tcc.execCtx.reqCtx)
	start := time.Now()
	defer func() {
		v2.TxnStatementStatsDurationHistogram.Observe(time.Since(start).Seconds())
		statser.AddBuildPlanStatsConsumption(time.Since(start))
	}()

	tableID := uint64(obj.Obj)

	// Fast path: return cached result if visited within 3 seconds AND stats is valid
	// Stats is valid if AccurateObjectNumber > 0 (meaning we have real data)
	if w := tcc.GetStatsCache().Get(tableID); w.Exists() {
		if time.Now().Unix()-w.GetLastVisit() < 3 {
			s := w.GetStats()
			if s != nil && s.AccurateObjectNumber > 0 {
				return s, nil
			}
			// Stats is nil or empty, need to re-check
		}
	}

	// Slow path: do heavy work
	result, err := tcc.doStatsHeavyWork(obj, snapshot, tableID)
	if err != nil {
		return nil, err
	}

	// Cache the result
	tcc.GetStatsCache().Set(tableID, result)

	return result, nil
}

func (tcc *TxnCompilerContext) doStatsHeavyWork(obj *plan2.ObjectRef, snapshot *plan2.Snapshot, tableID uint64) (*pb.StatsInfo, error) {
	dbName := obj.GetSchemaName()
	tableName := obj.GetObjName()

	// Resolve temporary table alias: the ObjectRef may carry the original
	// user-visible name while the real engine name is the session-scoped
	// temp name.  Without this lookup Stats() would fail with "no such table".
	if realName, ok := tcc.GetSession().GetTempTable(dbName, tableName); ok {
		tableName = realName
	}

	// 1. Check database and subscription
	checkSub := obj.PubInfo == nil
	dbName, sub, err := tcc.ensureDatabaseIsNotEmpty(dbName, checkSub, snapshot)
	if err != nil {
		return nil, err
	}
	if sub != nil && !pubsub.InSubMetaTables(sub, tableName) {
		return nil, moerr.NewInternalErrorNoCtxf("table %s not found in publication %s", tableName, sub.Name)
	}
	if !checkSub {
		sub = &plan.SubscriptionMeta{
			AccountId: obj.PubInfo.TenantId,
			DbName:    dbName,
		}
	}

	// 2. Get table relation
	ctx, table, err := tcc.getRelation(dbName, tableName, sub, snapshot)
	if err != nil {
		return nil, err
	}
	if table == nil {
		return nil, moerr.NewNoSuchTable(ctx, dbName, tableName)
	}

	// 4. Call table.Stats() to get new data
	newCtx := perfcounter.AttachCalcTableStatsKey(ctx)
	stats, err := table.Stats(newCtx, true)
	if err != nil {
		return nil, err
	}
	if stats != nil && stats.AccurateObjectNumber > 0 {
		return stats, nil
	}
	// Return nil for empty table, calcScanStats will use DefaultStats()
	return nil, nil
}

func (tcc *TxnCompilerContext) GetProcess() *process.Process {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.execCtx.proc
}

func (tcc *TxnCompilerContext) GetQueryResultMeta(uuid string) ([]*plan.ColDef, string, error) {
	exec := tcc.execCtx
	var tenant *TenantInfo
	if exec.ses != nil {
		tenant = exec.ses.GetTenantInfo()
	}
	return readSavedQueryResult(exec.reqCtx, exec.proc.Base.FileService, exec.proc.GetSessionInfo().Account, tenant, uuid)
}

func (tcc *TxnCompilerContext) GetSubscriptionMeta(dbName string, snapshot *plan2.Snapshot) (*plan.SubscriptionMeta, error) {
	return tcc.getSubscriptionMetadata(dbName, snapshot, nil, false)
}

// GetPublishedViewBindingSubscriptionMeta keeps the TABLE mapping on the
// data snapshot for the protected binder's separate authorization checks.
func (tcc *TxnCompilerContext) GetPublishedViewBindingSubscriptionMeta(dbName string, snapshot *plan2.Snapshot) (*plan.SubscriptionMeta, error) {
	return tcc.getSubscriptionMetadata(dbName, snapshot, nil, true)
}

func (tcc *TxnCompilerContext) GetSubscriptionShowMetadata(dbName string, snapshot *plan2.Snapshot, withOwners bool) (*plan.SubscriptionMeta, uint64, map[uint32]string, error) {
	if plan2.IsSnapshotValid(snapshot) {
		// The legacy lookup uses a shared background transaction for publication
		// records. It does not prove the mapping in a historical catalog snapshot.
		sub, err := tcc.GetSubscriptionMeta(dbName, snapshot)
		return sub, 0, nil, err
	}
	var sourceID uint64
	sub, err := tcc.getSubscriptionMetadata(dbName, snapshot, &sourceID, false)
	if err != nil || sub == nil || sub.GetQueryDefinition() != "" || sub.Tables == pubsub.TableAll || sourceID == 0 || !withOwners {
		return sub, sourceID, nil, err
	}

	// Only the names of existing owners of listed source view rows are needed.
	// The publisher's role catalog stays in the trusted metadata read, never in
	// the plan that evaluates subscriber expressions.
	ctx := defines.AttachAccountId(tcc.execCtx.reqCtx, uint32(sub.AccountId))
	bh := tcc.getOrCreateBackExec(ctx)
	results, err := executeSQLInBackgroundSession(ctx, bh, plan2.PublishedViewOwnersSQL(sub, sourceID))
	if err != nil {
		return nil, 0, nil, err
	}
	owners := make(map[uint32]string)
	for _, rs := range results {
		for row := uint64(0); row < rs.GetRowCount(); row++ {
			id, err := rs.GetUint64(ctx, row, 0)
			if err != nil {
				return nil, 0, nil, err
			}
			name, err := rs.GetString(ctx, row, 1)
			if err != nil {
				return nil, 0, nil, err
			}
			owners[uint32(id)] = name
		}
	}
	return sub, sourceID, owners, nil
}

func (tcc *TxnCompilerContext) getSubscriptionMetadata(dbName string, snapshot *plan2.Snapshot, source *uint64, viewBinding bool) (*plan.SubscriptionMeta, error) {
	start := time.Now()
	defer func() {
		v2.GetSubMetaDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	tempCtx := tcc.execCtx.reqCtx
	txn := tcc.GetTxnHandler().GetTxn()
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			tempCtx = context.WithValue(tempCtx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	bh := tcc.getOrCreateBackExec(tempCtx)
	bh.ClearExecResultSet()
	return getSubscriptionMetaWithSource(tempCtx, dbName, tcc.GetSession(), txn, bh, source, viewBinding)
}

func (tcc *TxnCompilerContext) CheckSubscriptionValid(subName, accName, pubName string) error {
	bh := tcc.getOrCreateBackExec(tcc.GetContext())
	bh.ClearExecResultSet()
	_, err := checkSubscriptionValidCommon(tcc.GetContext(), tcc.GetSession(), subName, accName, pubName, bh)
	return err
}

// getOrCreateBackExec returns a cached BackgroundExec or creates a new one.
// The cached backExec shares the same txn with the session, so snapshot updates
// (e.g., in pessimistic transactions after lock acquisition) are automatically visible.
// If the session's txn has changed (e.g., after commit/rollback in autocommit mode),
// the cached backExec's txn reference is updated instead of recreating the entire object.
func (tcc *TxnCompilerContext) getOrCreateBackExec(ctx context.Context) BackgroundExec {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()

	if reader := tcc.execCtx.showMetadataRead; reader != nil {
		return reader
	}
	currentTxn := tcc.execCtx.ses.GetTxnHandler().GetTxn()

	if tcc.cachedBackExec != nil {
		cachedTxn := tcc.cachedBackExec.(*backExec).backSes.GetTxnHandler().GetTxn()
		// If txn changed (e.g., after commit/rollback), update the txn reference
		if cachedTxn != currentTxn {
			tcc.cachedBackExec.(*backExec).UpdateTxn(currentTxn)
		}
	} else {
		tcc.cachedBackExec = tcc.execCtx.ses.GetShareTxnBackgroundExec(ctx, false)
	}
	return tcc.cachedBackExec
}

func (tcc *TxnCompilerContext) SetQueryingSubscription(meta *plan.SubscriptionMeta) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	tcc.sub = meta
}

func (tcc *TxnCompilerContext) GetQueryingSubscription() *plan.SubscriptionMeta {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.sub
}

func (tcc *TxnCompilerContext) IsPublishing(dbName string) (bool, error) {
	return isDbPublishing(tcc.GetContext(), dbName, tcc.GetSession())
}

func (tcc *TxnCompilerContext) BuildTableDefByMoColumns(dbName, table string) (*plan.TableDef, error) {
	return buildTableDefFromMoColumns(tcc.GetContext(), uint64(tcc.GetSession().GetAccountId()), dbName, table, tcc.GetSession())
}

func (tcc *TxnCompilerContext) ResolveSnapshotWithSnapshotName(snapshotName string) (*plan2.Snapshot, error) {
	tenantCtx := tcc.GetContext()
	if snapshot := tcc.GetSnapshot(); snapshot != nil && snapshot.GetTenant() != nil {
		tenantCtx = defines.AttachAccount(tenantCtx, snapshot.Tenant.TenantID, GetAdminUserId(), GetAccountAdminRoleId())
	}
	return doResolveSnapshotWithSnapshotName(tenantCtx, tcc.GetSession(), snapshotName)
}

func (tcc *TxnCompilerContext) CheckTimeStampValid(ts int64) (bool, error) {
	return checkTimeStampValid(tcc.GetContext(), tcc.GetSession(), ts)
}

// SamplePointIndexMatches is optional for compiler contexts that own a local
// transaction and its file service. The plan may discard the observation.
func (tcc *TxnCompilerContext) SamplePointIndexMatches(db, table uint64, rows int, candidates [][]engine.IndexPointKey) (engine.IndexPointSample, bool) {
	proc := tcc.GetProcess()
	if proc == nil || proc.Base == nil || proc.Mp() == nil {
		return engine.IndexPointSample{}, false
	}
	th := tcc.GetTxnHandler()
	storage := th.GetStorage()
	if wrapped, ok := storage.(*engine.EntireEngine); ok {
		storage = wrapped.Engine
	}
	observer, ok := storage.(interface {
		SamplePointIndexMatches(context.Context, TxnOperator, uint64, uint64, int, [][]engine.IndexPointKey, *mpool.MPool) (engine.IndexPointSample, bool)
	})
	if !ok {
		return engine.IndexPointSample{}, false
	}
	return observer.SamplePointIndexMatches(tcc.GetContext(), th.GetTxn(), db, table, rows, candidates, proc.Mp())
}

// BoundEqualityRows only uses metadata already present on the planning CN.
func (tcc *TxnCompilerContext) BoundEqualityRows(table *plan.TableDef, column *plan.ColDef, filter *plan.Expr) (candidates, total uint64) {
	th := tcc.GetTxnHandler()
	storage := th.GetStorage()
	if wrapped, ok := storage.(*engine.EntireEngine); ok {
		storage = wrapped.Engine
	}
	observer, ok := storage.(interface {
		BoundEqualityRows(context.Context, TxnOperator, *process.Process, *plan.TableDef, *plan.ColDef, *plan.Expr) (candidates, total uint64)
	})
	if !ok {
		return 0, 0
	}
	return observer.BoundEqualityRows(tcc.GetContext(), th.GetTxn(), tcc.GetProcess(), table, column, filter)
}

func (tcc *TxnCompilerContext) SessionShowFields() uint64 {
	if ses, ok := tcc.GetSession().(*Session); ok {
		return ses.showFields.Load()
	}
	return 0
}
