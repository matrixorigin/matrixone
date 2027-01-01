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
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/udf"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ plan2.CompilerContext = &TxnCompilerContext{}
var _ plan2.TableDefStatsCompilerContext = &TxnCompilerContext{}
var _ plan2.ViewDependencyIdentityResolver = &TxnCompilerContext{}
var _ plan2.SubscriptionMetadataProvider = &TxnCompilerContext{}

// resolveUdfInCallerTxnKey asks ResolveUdf to use the transaction that is
// compiling the statement. Clone restores function metadata and dependent
// views atomically, so view binding must be able to read those uncommitted
// catalog rows. Ordinary compilation keeps its independent read transaction.
type resolveUdfInCallerTxnKey struct{}

func withResolveUdfInCallerTxn(ctx context.Context) context.Context {
	return context.WithValue(ctx, resolveUdfInCallerTxnKey{}, true)
}

func resolvesUdfInCallerTxn(ctx context.Context) bool {
	value, _ := ctx.Value(resolveUdfInCallerTxnKey{}).(bool)
	return value
}

type TxnCompilerContext struct {
	dbName               string
	buildAlterView       bool
	viewBinding          bool
	dbOfView, nameOfView string
	sub                  *plan.SubscriptionMeta
	snapshot             *plan2.Snapshot
	views                []string
	//for support explain analyze
	tcw     ComputationWrapper
	execCtx *ExecCtx
	// cached backExec for subscription meta queries, reused within the same transaction
	viewSchemaRead bool
	cachedBackExec BackgroundExec
	// routineMemo keeps the routine reads of the statement being planned.
	routineMemo *routineCatalogMemo
	// Only set during a synchronous prepared build. Admission reads on the
	// executing wrapper must never relabel a retained plan.
	preparedStats *planStatsDependencies
	mu            sync.Mutex
}

// NewViewDescriptionCompilerContext returns an isolated mutable binder context
// while borrowing the same session, process and transaction.
func (tcc *TxnCompilerContext) NewViewDescriptionCompilerContext(
	ctx context.Context,
) (plan2.CompilerContext, func(), error) {
	tcc.mu.Lock()
	if tcc.execCtx == nil {
		tcc.mu.Unlock()
		return nil, nil, moerr.NewInternalError(ctx, "session compiler context is unavailable")
	}
	execCopy := *tcc.execCtx
	execCopy.reqCtx = ctx
	if execCopy.proc != nil {
		execCopy.proc = execCopy.proc.NewViewBindingProcess(ctx)
	}
	child := InitTxnCompilerContext(tcc.dbName)
	child.buildAlterView, child.dbOfView, child.nameOfView = tcc.buildAlterView, tcc.dbOfView, tcc.nameOfView
	child.viewBinding = true
	child.snapshot = plan2.DeepCopySnapshot(tcc.snapshot)
	if tcc.sub != nil {
		subCopy := *tcc.sub
		child.sub = &subCopy
	}
	tcc.mu.Unlock()
	child.SetExecCtx(&execCopy)
	if execCopy.proc != nil {
		execCopy.proc.GetSessionInfo().CompilerContext = child
	}
	return child, func() {
		child.Close()
		if execCopy.proc != nil {
			execCopy.proc.Free()
		}
	}, nil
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
	// EXPLAIN consumes the bound plan without compiling it for this handle.
	wrapper := tcc.tcw.(*TxnComputationWrapper)
	defer wrapper.discardRuntimeCacheCandidate()
	_, p, st, _, owned, err := initExecuteStmtParamInSession(
		tcc.execCtx,
		owner,
		tcc.execCtx.ses,
		wrapper,
		execPlan,
		"",
	)
	if err == nil && !tcc.execCtx.ses.IsBackgroundSession() {
		// EXPLAIN delegates EXECUTE binding here rather than through the ordinary
		// Execute wrapper. Authorize the resolved AST before releasing ownership.
		authStats, authErr := authenticateUserCanExecutePrepareOrExecute(
			tcc.execCtx.reqCtx, owner, st, p, tcc.execCtx.effectiveTxnDefaultDatabase)
		statistic.StatsInfoFromContext(tcc.execCtx.reqCtx).PermissionAuth.Add(&authStats)
		err = authErr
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

// RecordJoinDomain is called only after an exact-domain rewrite is accepted.
// Capture the analyzed timestamp by value, never the cached domain bitmap.
func (tcc *TxnCompilerContext) RecordJoinDomain(domain plan2.JoinDomainDependency) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	if deps := tcc.preparedStats; deps != nil {
		deps.domains = append(deps.domains, domain)
	} else if wrapper, ok := tcc.tcw.(*TxnComputationWrapper); ok {
		wrapper.statsDeps.domains = append(wrapper.statsDeps.domains, domain)
	}
}

// PREPARE may run without an ordinary cached statement wrapper, or inside
// another statement. Give each build its own dependencies and restore the
// surrounding compiler scope even on failure.
func (tcc *TxnCompilerContext) beginPreparedStats(versions *planStatsDependencies) func() {
	tcc.mu.Lock()
	previous := tcc.preparedStats
	tcc.preparedStats = versions
	tcc.mu.Unlock()
	return func() {
		tcc.mu.Lock()
		tcc.preparedStats = previous
		tcc.mu.Unlock()
	}
}

func (tcc *TxnCompilerContext) getStatsCacheVersion(
	key optimizerStatsTableKey,
) (*Session, *plan2.StatsCache, uint64) {
	return tcc.getStatsCacheForTableDefVersion(key, nil)
}

func (tcc *TxnCompilerContext) getStatsCacheForTableDefVersion(
	key optimizerStatsTableKey,
	tableDefVersion *uint32,
) (*Session, *plan2.StatsCache, uint64) {
	tcc.mu.Lock()
	feSes := tcc.execCtx.ses
	txnWrapper, _ := tcc.tcw.(*TxnComputationWrapper)
	preparedStats := tcc.preparedStats
	tcc.mu.Unlock()
	ses, ok := feSes.(*Session)
	if !ok {
		// A procedure can publish a handle on its caller without owning a
		// session stats cache. Record the same CN's version before storage I/O.
		if preparedStats != nil {
			preparedStats.record(key, currentOptimizerStatsVersion(feSes.GetService(), key))
		}
		return nil, feSes.GetStatsCache(), 0
	}
	cache, version := ses.getStatsCacheForTableDefVersion(key, tableDefVersion)
	if txnWrapper != nil {
		txnWrapper.statsDeps.record(key, version)
	}
	if preparedStats != nil {
		preparedStats.record(key, version)
	}
	return ses, cache, version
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

func (tcc *TxnCompilerContext) GetSession() FeSession {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.execCtx.ses
}

// ClientProgramName is a client-supplied compatibility hint, never an identity.
func (tcc *TxnCompilerContext) ClientProgramName() string {
	ses := tcc.GetSession()
	if ses == nil {
		return ""
	}
	return sessionConnectAttrs(ses)["program_name"]
}

func sessionConnectAttrs(ses FeSession) map[string]string {
	resp, ok := ses.GetResponser().(*MysqlResp)
	if !ok || resp == nil {
		return nil
	}
	if proto, ok := resp.MysqlRrWr().(*MysqlProtocolImpl); ok && proto != nil {
		return proto.GetConnectAttrs()
	}
	return nil
}

func (tcc *TxnCompilerContext) GetTxnHandler() *TxnHandler {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	return tcc.execCtx.ses.GetTxnHandler()
}

// CanCreateHiveCatalogAlias reports the current session role. The DDL binder
// asks before any catalog or HMS access, including recursive PREPARE/EXPLAIN.
func (tcc *TxnCompilerContext) CanCreateHiveCatalogAlias() bool {
	tenant := tcc.GetSession().GetTenantInfo()
	return tenant != nil && tenant.IsAdminRole()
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
	// remapdb: when the current database is a remap source, unqualified names
	// (tables, views, ...) resolve against the destination. USE is deliberately
	// NOT remapped, so the session's actual current database (database()) stays
	// the source; only name resolution is redirected. Qualified references are
	// remapped separately at the AST level by applyRemapDb.
	if execCtx != nil && len(execCtx.remapDb) > 0 {
		lowerCaseTableNames := int64(1)
		if execCtx.ses != nil {
			lowerCaseTableNames = parserLowerCaseTableNames(execCtx.ses)
		}
		if dst, ok := lookupRemappedDatabase(execCtx.remapDb, db, lowerCaseTableNames); ok {
			return dst
		}
	}
	return db
}

func (tcc *TxnCompilerContext) GetRootSql() string {
	tcc.mu.Lock()
	execCtx := tcc.execCtx
	if execCtx != nil && execCtx.rootSQLOverride != nil {
		rootSQL := *execCtx.rootSQLOverride
		tcc.mu.Unlock()
		return rootSQL
	}
	ses := execCtx.ses
	tcc.mu.Unlock()
	return ses.GetSql()
}

func (tcc *TxnCompilerContext) GetAccountId() (uint32, error) {
	return tcc.execCtx.ses.GetAccountId(), nil
}

// ResolveViewDependencyAccount returns the account whose catalog namespace was
// used to resolve a View dependency. Keep the override order aligned with
// getRelation: snapshot tenant, cluster-table name override, subscription
// publisher, then relations that are always read from the system account.
func (tcc *TxnCompilerContext) ResolveViewDependencyAccount(
	obj *plan2.ObjectRef,
	tableDef *plan2.TableDef,
	snapshot *plan2.Snapshot,
) (uint32, error) {
	return tcc.resolvePhysicalObjectAccount(obj, tableDef, snapshot), nil
}

// resolvePhysicalObjectAccount keeps statistics and view dependencies aligned
// with the account context used by getRelation. The identity must be resolved
// before consulting any cache so cached data and its generation share one key.
func (tcc *TxnCompilerContext) resolvePhysicalObjectAccount(
	obj *plan2.ObjectRef,
	tableDef *plan2.TableDef,
	snapshot *plan2.Snapshot,
) uint32 {
	accountID := tcc.execCtx.ses.GetAccountId()
	if tcc.viewSchemaRead {
		if current, err := defines.GetAccountId(tcc.GetContext()); err == nil {
			accountID = current
		}
	}
	if snapshot != nil && snapshot.Tenant != nil {
		accountID = snapshot.Tenant.TenantID
	}

	var dbName, tableName string
	if obj != nil {
		dbName, tableName = obj.SchemaName, obj.ObjName
	}
	if dbName == "" && tableDef != nil {
		dbName = tableDef.DbName
	}
	if tableName == "" && tableDef != nil {
		tableName = tableDef.Name
	}
	if isClusterTable(dbName, tableName) {
		accountID = sysAccountID
	}
	// getRelation applies publication ownership after the generic cluster-table
	// name rule, so the publisher remains the physical owner in that overlap.
	if obj != nil && obj.PubInfo != nil {
		accountID = uint32(obj.PubInfo.TenantId)
	}
	if ShouldSwitchToSysAccount(dbName, tableName) {
		accountID = sysAccountID
	}
	return accountID
}

func (tcc *TxnCompilerContext) optimizerStatsKey(
	obj *plan2.ObjectRef,
	snapshot *plan2.Snapshot,
) optimizerStatsTableKey {
	return optimizerStatsTableKey{
		accountID: tcc.resolvePhysicalObjectAccount(obj, nil, snapshot),
		tableID:   uint64(obj.Obj),
	}
}

func (tcc *TxnCompilerContext) GetAccountName() string {
	return tcc.execCtx.ses.GetTenantName()
}

func (tcc *TxnCompilerContext) GetContext() context.Context {
	return tcc.execCtx.reqCtx
}

func (tcc *TxnCompilerContext) SetContext(ctx context.Context) {
	tcc.execCtx.reqCtx = ctx
	if tcc.viewBinding && tcc.execCtx.proc != nil {
		tcc.execCtx.proc.ReplaceTopCtx(ctx)
		tcc.execCtx.proc.Ctx = ctx
	}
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
		// ExpectedEOB means the database is not visible at this snapshot. That
		// is a normal negative answer for an existence probe, not an engine
		// failure that should be emitted at ERROR level.
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return false
		}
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

// relationReadSnapshot selects the data transaction and its logical tenant
// before any physical redirection for shared relations or subscriptions.
func relationReadSnapshot(ctx context.Context, txn TxnOperator, snapshot *plan2.Snapshot) (context.Context, TxnOperator, bool) {
	if !plan2.IsSnapshotValid(snapshot) || !snapshot.TS.Less(txn.Txn().SnapshotTS) {
		return ctx, txn, false
	}
	if snapshot.Tenant != nil {
		ctx = defines.AttachAccountId(ctx, snapshot.Tenant.TenantID)
	}
	return ctx, txn.CloneSnapshotOp(*snapshot.TS), true
}

// getRelation returns the context (maybe updated) and the relation
func (tcc *TxnCompilerContext) getRelation(
	dbName string,
	tableName string,
	sub *plan.SubscriptionMeta,
	snapshot *plan2.Snapshot,
	capture *tableReadCapture,
) (context.Context, engine.Relation, error) {
	dbName, _, err := tcc.ensureDatabaseIsNotEmpty(dbName, false, snapshot)
	if err != nil {
		return nil, nil, err
	}

	var (
		start = time.Now()
		ses   = tcc.GetSession()
	)

	defer func() {
		v2.GetRelationDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	tempCtx, txn, _ := relationReadSnapshot(tcc.execCtx.reqCtx, tcc.GetTxnHandler().GetTxn(), snapshot)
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
	capture.begin(tcc, txn)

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

	return tempCtx, table, nil
}

func (tcc *TxnCompilerContext) recoverLegacyTinyText(
	ctx context.Context,
	dbName string,
	tableDef *plan2.TableDef,
	sub *plan.SubscriptionMeta,
	snapshot *plan2.Snapshot,
) error {
	// Reject disabled domains before any legacy recovery or ALTER rewrite can
	// replace their type metadata. Final-plan validation alone is too late.
	if err := plan.RequireLegacyCollations(tableDef); err != nil {
		return err
	}
	if tableDef.DbName == "" {
		tableDef.DbName = dbName
	}
	if err := plan2.RecoverLegacyTinyText(ctx, tableDef, func(
		_ context.Context,
		sourceDB string,
		sourceTable string,
	) (*plan2.TableDef, error) {
		if sourceDB == "" {
			sourceDB = dbName
		}
		sourceCtx, relation, err := tcc.getRelation(sourceDB, sourceTable, sub, snapshot, nil)
		if err != nil || relation == nil {
			return nil, err
		}
		sourceDef := plan2.CloneTableDefForPlan(relation.GetTableDef(sourceCtx), true)
		if err := plan.RequireLegacyCollations(sourceDef); err != nil {
			return nil, err
		}
		if sourceDef.DbName == "" {
			sourceDef.DbName = sourceDB
		}
		return sourceDef, nil
	}); err != nil {
		return err
	}
	if err := plan2.MigrateLegacyFloatStringTableDef(tcc, tableDef); err != nil {
		return err
	}
	return plan2.MigrateLegacyCatalogTableDef(ctx, tcc.GetProcess(), tableDef)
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
	if err := tcc.recoverLegacyTinyText(tempCtx, dbName, tableDef, nil, snapshot); err != nil {
		return nil, nil, err
	}
	return obj, tableDef, nil
}

func (tcc *TxnCompilerContext) ResolveSubscriptionTableById(tableId uint64, subMeta *plan.SubscriptionMeta) (*plan2.ObjectRef, *plan2.TableDef, error) {
	if subMeta != nil && subMeta.QueryDefinition != "" {
		return nil, nil, moerr.NewNotSupported(tcc.GetContext(), "physical table ID for a query publication")
	}
	txn := tcc.GetTxnHandler().GetTxn()
	snapshot := tcc.GetSnapshot()
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)
	}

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
	if err := tcc.recoverLegacyTinyText(pubContext, dbName, tableDef, subMeta, snapshot); err != nil {
		return nil, nil, err
	}
	return obj, tableDef, nil
}

// ResolveForDrop also forgets a stale session alias when planning cannot find
// its physical relation. General resolution must remain free of DDL side effects.
func (tcc *TxnCompilerContext) ResolveForDrop(dbName, tableName string) (*plan2.ObjectRef, *plan2.TableDef, error) {
	ses := tcc.GetSession()
	physical, temporary := ses.GetTempTable(dbName, tableName)
	obj, def, err := tcc.Resolve(dbName, tableName, nil, nil)
	missing := func(err error) bool {
		return moerr.IsMoErrCode(err, moerr.ErrBadDB) || moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.OkExpectedEOB)
	}
	if temporary && def == nil && (err == nil || missing(err)) {
		// Resolve can hide a relation for subscription/view scope reasons.
		// Confirm absence in the session's own database before changing ownership.
		_, relation, lookupErr := tcc.getRelation(dbName, physical, nil, nil, nil)
		if (lookupErr == nil && relation == nil) || missing(lookupErr) {
			if owner, ok := ses.(process.MissingTemporaryTableForgetter); ok {
				owner.ForgetMissingTemporaryTable(dbName, tableName, physical)
			}
		}
	}
	return obj, def, err
}

func (tcc *TxnCompilerContext) Resolve(dbName string, tableName string, snapshot *plan2.Snapshot, borrowOutput *plan2.TableResolution) (*plan2.ObjectRef, *plan2.TableDef, error) {
	borrowOutput.Reset()
	return tcc.resolveUserRelation(dbName, tableName, snapshot, true, borrowOutput)
}

func (tcc *TxnCompilerContext) ResolveWithoutTemporaryAlias(dbName string, tableName string, snapshot *plan2.Snapshot, borrowOutput *plan2.TableResolution) (*plan2.ObjectRef, *plan2.TableDef, error) {
	borrowOutput.Reset()
	return tcc.resolveUserRelation(dbName, tableName, snapshot, false, borrowOutput)
}

// ResolveTemporaryTable checks a destination in the session namespace only.
// When an alias exists, normal resolution still enforces physical-index access.
func (tcc *TxnCompilerContext) ResolveTemporaryTable(dbName, tableName string, snapshot *plan2.Snapshot) (*plan2.ObjectRef, *plan2.TableDef, error) {
	if dbName == "" {
		dbName = tcc.DefaultDatabase()
	}
	ses := tcc.GetSession()
	if ses == nil {
		return nil, nil, moerr.NewInternalError(tcc.GetContext(), "session is unavailable for temporary table resolution")
	}
	if _, ok := ses.GetTempTable(dbName, tableName); !ok {
		if owner, ok := ses.(process.TemporaryTableDDL); !ok || !owner.OwnsTemporaryTable(dbName, tableName) {
			return nil, nil, nil
		}
	}
	return tcc.Resolve(dbName, tableName, snapshot, nil)
}

func (tcc *TxnCompilerContext) resolveUserRelation(dbName, tableName string, snapshot *plan2.Snapshot, temporaryAlias bool, result *plan2.TableResolution) (*plan2.ObjectRef, *plan2.TableDef, error) {
	var resolved plan2.TableResolution
	var captureOutput *plan2.TableResolution
	if result != nil {
		captureOutput = &resolved
	}
	obj, def, err := tcc.resolve(dbName, tableName, snapshot, temporaryAlias, captureOutput)
	if err != nil || def == nil {
		return obj, def, err
	}
	physical := def.Name
	if obj != nil && obj.ObjName != "" {
		physical = obj.ObjName
	}
	if err = tcc.checkUserRelationIndexAccess(tableName, physical, obj, def, snapshot); err != nil {
		return nil, nil, err
	}
	if result != nil {
		result.Borrow = resolved.Borrow
	}
	return obj, def, nil
}

// checkUserRelationIndexAccess tests the read exception before constructing a
// denial. Constructing a moerr reports it, even if the caller later discards it.
func (tcc *TxnCompilerContext) checkUserRelationIndexAccess(requested, physical string, obj *plan2.ObjectRef, def *plan2.TableDef, snapshot *plan2.Snapshot) error {
	if (catalog.RequiresPrivilegedRelationAccess(requested, def.TableType, def.FeatureFlag) ||
		catalog.RequiresPrivilegedRelationAccess(physical, def.TableType, def.FeatureFlag)) &&
		tcc.mayReadOwnIndexForDirectSelect(obj, def, snapshot) {
		tcc.execCtx.directIndexReadAdmitted = true
		return nil
	}
	return checkResolvedIndexRelation(tcc.execCtx, requested, physical, def.TableType, def.FeatureFlag)
}

// mayReadOwnIndexForDirectSelect admits only a real tenant administrator's
// direct SELECT in its own catalog. Other statement types and catalog scopes
// stay on the existing restrictive path.
func (tcc *TxnCompilerContext) mayReadOwnIndexForDirectSelect(obj *plan2.ObjectRef, def *plan2.TableDef, snapshot *plan2.Snapshot) bool {
	if tcc == nil || tcc.execCtx == nil || tcc.execCtx.ses == nil || obj == nil || def == nil ||
		snapshot != nil || obj.PubInfo != nil || tcc.viewSchemaRead || hiddenIndexCaller(tcc.execCtx.reqCtx) != nil {
		return false
	}
	ses := tcc.execCtx.ses
	if ses.IsBackgroundSession() || !ses.GetFromRealUser() {
		return false
	}
	stmt := tcc.execCtx.stmt
	if prepare, ok := stmt.(*tree.PrepareStmt); ok {
		stmt = prepare.Stmt
	}
	if _, ok := stmt.(*tree.Select); !ok {
		return false
	}
	tenant := ses.GetTenantInfo()
	if tenant == nil || tenant.GetUser() == "" || !tenant.IsAccountAdminRole() {
		return false
	}
	accountID, err := defines.GetAccountId(tcc.GetContext())
	if err != nil || accountID != tenant.GetTenantID() {
		return false
	}
	return tcc.resolvePhysicalObjectAccount(obj, def, snapshot) == tenant.GetTenantID()
}

// resolveForCatalogValidation checks a cached plan's object identity/version.
// Its inputs include optimizer-generated index nodes and are not SQL targets.
func (tcc *TxnCompilerContext) resolveForCatalogValidation(dbName, tableName string, snapshot *plan2.Snapshot, borrowOutput *plan2.TableResolution) (*plan2.ObjectRef, *plan2.TableDef, error) {
	borrowOutput.Reset()
	return tcc.resolve(dbName, tableName, snapshot, true, nil)
}

// normalizeSystemRelationNames matches the catalog lookup for MySQL system schemas.
func normalizeSystemRelationNames(dbName, tableName string) (string, string) {
	lowerDB := strings.ToLower(dbName)
	if slices.Contains(mysql.CaseInsensitiveDbs, lowerDB) {
		return lowerDB, strings.ToLower(tableName)
	}
	return dbName, tableName
}

func (tcc *TxnCompilerContext) resolve(dbName string, tableName string, snapshot *plan2.Snapshot, resolveTemporaryAlias bool, result *plan2.TableResolution) (*plan2.ObjectRef, *plan2.TableDef, error) {
	start := time.Now()
	defer func() {
		end := time.Since(start).Seconds()
		v2.TxnStatementResolveDurationHistogram.Observe(end)
		v2.TotalResolveDurationHistogram.Observe(end)
	}()

	dbName, tableName = normalizeSystemRelationNames(dbName, tableName)

	dbName, sub, err := tcc.ensureDatabaseIsNotEmpty(dbName, true, snapshot)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoDB) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	if sub != nil && !pubsub.InSubMetaTables(sub, tableName) {
		return nil, nil, nil
	}
	return tcc.resolveAdmittedRelation(dbName, tableName, snapshot, sub, resolveTemporaryAlias, result, nil)
}

func (tcc *TxnCompilerContext) resolveAdmittedRelation(dbName, tableName string, snapshot *plan2.Snapshot, sub *plan.SubscriptionMeta, resolveTemporaryAlias bool, result *plan2.TableResolution, physicalAccount *uint32) (*plan2.ObjectRef, *plan2.TableDef, error) {
	// Session temporary names belong to its account, not to a publisher (or
	// historical foreign tenant) whose catalog this private View reader uses.
	useSessionTemporary := true
	if tcc.viewSchemaRead {
		identity := &plan2.ObjectRef{SchemaName: dbName, ObjName: tableName}
		if sub != nil {
			identity.SchemaName = sub.DbName
			identity.PubInfo = &plan.PubInfo{TenantId: sub.AccountId}
		}
		useSessionTemporary = tcc.resolvePhysicalObjectAccount(identity, nil, snapshot) == tcc.GetSession().GetAccountId()
	}
	if useSessionTemporary && tcc.execCtx != nil &&
		defines.IsPublicationViewBinding(tcc.execCtx.reqCtx) {
		// Publication scope validation binds persisted objects only. A
		// temporary table of the validating session would not merely shadow
		// the persisted schema here (admitting the declaration a subscriber
		// can never bind), it can also false-reject a healthy persisted
		// schema, so it stays out of resolution entirely.
		useSessionTemporary = false
	}
	isTmpTable := false
	if useSessionTemporary && resolveTemporaryAlias && !defines.IsPersistentViewBinding(tcc.GetContext()) {
		realName, temporary := tcc.GetSession().GetTempTable(dbName, tableName)
		if temporary {
			tableName, isTmpTable = realName, true
		}
	}

	var capture *tableReadCapture
	if result != nil && !borrowSnapshotOverride(snapshot) && sub == nil && !isTmpTable {
		capture = &tableReadCapture{}
	}
	ctx, table, err := tcc.getRelation(dbName, tableName, sub, snapshot, capture)
	if err != nil {
		return nil, nil, err
	}
	if table == nil {
		return nil, nil, nil
	}
	resolvedDef := table.GetTableDef(ctx)
	if resolvedDef == nil {
		return nil, nil, moerr.NewInternalError(ctx, "table definition is unavailable for index relation admission")
	}
	tableDef := plan2.CloneTableDefForPlan(resolvedDef, true)
	if err := tcc.recoverLegacyTinyText(ctx, dbName, tableDef, sub, snapshot); err != nil {
		return nil, nil, err
	}
	ownedTemporary := false
	if owner, ok := tcc.GetSession().(process.TemporaryTableDDL); ok && useSessionTemporary {
		ownedTemporary = owner.OwnsTemporaryTable(dbName, tableName)
	}
	var extraInfo *api.SchemaExtra
	if tableDef.TableType == catalog.SystemOrdinaryRel && defines.IsTempTableName(tableName) {
		extraInfo = table.GetExtraInfo()
	}
	if !plan2.TemporaryTableAccessAllowed(tcc.GetContext(), tcc.GetSession(), dbName, tableName, tableDef, extraInfo, isTmpTable) {
		return nil, nil, nil
	}
	tableDef.IsTemporary = isTmpTable || ownedTemporary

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
		NotLockMeta:      ownedTemporary,
		SubscriptionName: subscriptionName,
	}
	if pubAccountId != -1 {
		obj.PubInfo = &plan.PubInfo{
			TenantId: pubAccountId,
		}
	}
	if physicalAccount != nil {
		*physicalAccount, err = defines.GetAccountId(ctx)
		if err != nil {
			return nil, nil, err
		}
	}
	if result != nil {
		result.Borrow = capture.finish(tcc, ctx, table, obj, tableDef)
	}
	return obj, tableDef, nil
}

func (tcc *TxnCompilerContext) ResolveIndexTableByRef(
	ref *plan.ObjectRef,
	tblName string,
	snapshot *plan2.Snapshot, borrowOutput *plan2.TableResolution,
) (*plan2.ObjectRef, *plan2.TableDef, error) {
	borrowOutput.Reset()
	return tcc.resolveIndexTableByRef(ref, tblName, snapshot, borrowOutput)
}

func (tcc *TxnCompilerContext) resolveIndexTableByRef(
	ref *plan.ObjectRef,
	tblName string,
	snapshot *plan2.Snapshot,
	result *plan2.TableResolution,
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

	// The caller's temporary index names cannot replace a foreign publisher's
	// physical index relation in a private View read.
	isTmpTable := false
	if !tcc.viewSchemaRead || tcc.resolvePhysicalObjectAccount(ref, nil, snapshot) == tcc.GetSession().GetAccountId() {
		realName, ok := tcc.GetSession().GetTempTable(ref.SchemaName, tblName)
		if ok {
			tblName = realName
			isTmpTable = true
		}
	}

	var capture *tableReadCapture
	if result != nil && !borrowSnapshotOverride(snapshot) && subMeta == nil && !isTmpTable && ref.SubscriptionName == "" {
		capture = &tableReadCapture{}
	}
	ctx, table, err := tcc.getRelation(ref.SchemaName, tblName, subMeta, snapshot, capture)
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
		NotLockMeta:      ref.NotLockMeta,
	}

	tableDef := plan2.CloneTableDefForPlan(table.GetTableDef(ctx), true)
	if err := tcc.recoverLegacyTinyText(ctx, ref.SchemaName, tableDef, subMeta, snapshot); err != nil {
		return nil, nil, err
	}
	var extraInfo *api.SchemaExtra
	if tableDef.TableType == catalog.SystemOrdinaryRel && defines.IsTempTableName(tblName) {
		extraInfo = table.GetExtraInfo()
	}
	if !plan2.TemporaryTableAccessAllowed(tcc.GetContext(), tcc.GetSession(), ref.SchemaName, tblName, tableDef, extraInfo, isTmpTable) {
		return nil, nil, moerr.NewNoSuchTable(ctx, ref.SchemaName, tblName)
	}
	if tableDef.IsTemporary {
		tableDef.Name = tblName
	}

	if result != nil {
		result.Borrow = capture.finish(tcc, ctx, table, obj, tableDef)
	}
	return obj, tableDef, nil
}

func (tcc *TxnCompilerContext) ResolveUdf(name string, args []*plan.Expr) (*function.Udf, error) {
	return tcc.resolveUdfInDatabase(name, args, tcc.DefaultDatabase(), false)
}

func (tcc *TxnCompilerContext) ResolveViewUdf(name string, args []*plan.Expr, database string) (*function.Udf, error) {
	return tcc.resolveUdfInDatabase(name, args, database, false)
}

// ResolveUda resolves a call of the user-defined aggregate name of database.
func (tcc *TxnCompilerContext) ResolveUda(name string, args []*plan.Expr, database string) (*function.Udf, error) {
	return tcc.resolveUdfInDatabase(name, args, database, true)
}

// IsUda reports whether name in database is a user-defined aggregate. A name
// is one kind of routine, so the binder asks before it binds the arguments of
// a call, which an aggregate binds in its own scope.
func (tcc *TxnCompilerContext) IsUda(name, database string) (found bool, err error) {
	ctx := tcc.execCtx.reqCtx
	if err = inputNameIsInvalid(ctx, name); err != nil {
		return false, err
	}
	catalog, err := tcc.readRoutineCatalog(name, database)
	if err != nil {
		return false, err
	}
	if !catalog.legacy {
		return catalog.hasAggregate(ctx)
	}
	return tcc.isUdaLegacy(name, database)
}

// isUdaLegacy is IsUda of a catalog that predates routineCatalogSQL.
func (tcc *TxnCompilerContext) isUdaLegacy(name, database string) (found bool, err error) {
	ses := tcc.GetSession()
	ctx := tcc.execCtx.reqCtx
	useCallerTxn := resolvesUdfInCallerTxn(ctx)
	var bh BackgroundExec
	if useCallerTxn {
		bh = ses.GetShareTxnBackgroundExec(ctx, false)
	} else {
		bh = ses.GetBackgroundExec(ctx)
	}
	defer bh.Close()
	if !useCallerTxn {
		if err = bh.Exec(ctx, "begin;"); err != nil {
			return false, err
		}
		defer func() {
			err = finishTxn(ctx, bh, err)
		}()
	}
	defer pinRoutineCatalogReads(bh)()
	queryCtx, sql := udfCatalogLookupKind(ctx, tcc.routineCatalogSnapshot(), name, database, true)
	bh.ClearExecResultSet()
	if err = bh.Exec(queryCtx, sql); err != nil {
		if isMissingCatalogObjectError(err) {
			// An account being created has no routines yet.
			return false, nil
		}
		return false, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	return execResultArrayHasData(rows), nil
}

// routineCatalogSnapshot is the snapshot routines are read at: a subscriber
// reads the publisher's catalog at the subscription's time.
func (tcc *TxnCompilerContext) routineCatalogSnapshot() *plan2.Snapshot {
	snapshot := tcc.GetSnapshot()
	if sub := tcc.GetQueryingSubscription(); sub != nil && snapshot != nil {
		// The subscriber owns the snapshot name; publisher UDFs live in the
		// publisher catalog at that historical timestamp.
		snapshot = plan2.DeepCopySnapshot(snapshot)
		snapshot.Tenant = &plan.SnapshotTenant{TenantID: uint32(sub.AccountId)}
	}
	return snapshot
}

func (tcc *TxnCompilerContext) resolveUdfInDatabase(name string, args []*plan.Expr, database string, aggregate bool) (udf *function.Udf, err error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementResolveUdfDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	ctx := tcc.execCtx.reqCtx
	if err = inputNameIsInvalid(ctx, name); err != nil {
		return nil, err
	}
	memoKey := udfMemoKey(name, database, aggregate, tcc.routineCatalogSnapshot(), resolvesUdfInCallerTxn(ctx), args)
	if resolved := tcc.memoizedUdf(memoKey); resolved != nil {
		return resolved, nil
	}
	catalog, err := tcc.readRoutineCatalog(name, database)
	if err != nil {
		return nil, err
	}
	if catalog.legacy {
		udf, err = tcc.resolveUdfInDatabaseLegacy(name, args, database, aggregate)
	} else {
		var source *catalogSource
		if source, err = newCatalogSource(ctx, catalog, aggregate); err != nil {
			return nil, err
		}
		udf, err = tcc.resolveUdfFrom(source, name, args)
	}
	if err == nil && udf != nil {
		tcc.memoizeUdf(memoKey, udf)
	}
	return udf, err
}

// resolveUdfInDatabaseLegacy resolves a call by the separate reads of a
// catalog that predates routineCatalogSQL, in one catalog transaction.
func (tcc *TxnCompilerContext) resolveUdfInDatabaseLegacy(name string, args []*plan.Expr, database string, aggregate bool) (udf *function.Udf, err error) {
	ses := tcc.GetSession()
	ctx := tcc.execCtx.reqCtx
	useCallerTxn := resolvesUdfInCallerTxn(ctx)
	var bh BackgroundExec
	if useCallerTxn {
		bh = ses.GetShareTxnBackgroundExec(ctx, false)
	} else {
		bh = ses.GetBackgroundExec(ctx)
	}
	defer bh.Close()
	if !useCallerTxn {
		err = bh.Exec(ctx, "begin;")
		defer func() {
			err = finishTxn(ctx, bh, err)
		}()
		if err != nil {
			return nil, err
		}
	}

	defer pinRoutineCatalogReads(bh)()
	snapshot := tcc.routineCatalogSnapshot()
	queryCtx, sql := udfCatalogLookupKind(ctx, snapshot, name, database, aggregate)
	bh.ClearExecResultSet()
	if err = bh.Exec(queryCtx, sql); err != nil {
		return nil, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	if len(erArray) > 1 || (len(erArray) == 1 && erArray[0] == nil) {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: UDF %s lookup returned %d result sets, expected one or an empty candidate result", name, len(erArray))
	}
	source := &legacySource{ctx: ctx, queryCtx: queryCtx, bh: bh, tcc: tcc, snapshot: snapshot}
	if execResultArrayHasData(erArray) {
		source.rows = erArray[0]
	}
	return tcc.resolveUdfFrom(source, name, args)
}

// resolveUdfFrom picks the routine a call of name with args resolves to among
// the candidates of source: the one overload of least cast cost.
func (tcc *TxnCompilerContext) resolveUdfFrom(source routineSource, name string, args []*plan.Expr) (udf *function.Udf, err error) {
	var matchNum int
	var argTypeStr string
	ctx := tcc.execCtx.reqCtx
	candidates := source.candidates()
	defer func() {
		if candidates != nil {
			if matchNum < 1 {
				err = errors.Join(err, moerr.NewInvalidInput(ctx, fmt.Sprintf("No matching function for call to %s(%s)", name, argTypeStr)))
			} else if matchNum > 1 {
				err = errors.Join(err, moerr.NewInvalidInput(ctx, fmt.Sprintf("call to %s(%s) is ambiguous", name, argTypeStr)))
			}
		}
	}()

	if candidates != nil {
		fromList := make([]types.Type, len(args))
		for i, arg := range args {
			// Reconstruct the complete SQL type instead of filling only the
			// plan-visible fields.  Type.Eq includes the physical size, which is
			// not serialized in plan.Type but is required for exact Python ABI
			// matching.  In particular, a vector type built with Size == 0 is
			// rejected against the declared VECF32/VECF64 descriptor because its
			// fixed child width is no longer comparable.
			fromList[i] = types.NewWithCharset(
				types.T(arg.Typ.Id),
				arg.Typ.Width,
				arg.Typ.Scale,
				uint8(arg.Typ.Charset),
			)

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
			Row      uint64
		}
		matchedList := make([]*MatchUdf, 0)

		for i := uint64(0); i < candidates.GetRowCount(); i++ {
			functionID, getErr := candidates.GetInt64(ctx, i, 0)
			if getErr != nil {
				return nil, getErr
			}
			catalogArgs, getErr := candidates.GetString(ctx, i, 1)
			if getErr != nil {
				return nil, getErr
			}
			var argList []*function.Arg
			if err = json.Unmarshal([]byte(catalogArgs), &argList); err != nil {
				return nil, err
			}
			// A legacy overload can lack a revision. Only resolve revisions for
			// candidates whose catalog arity makes them eligible for this call.
			if len(argList) != len(args) {
				continue
			}
			argstr := catalogArgs
			udf = &function.Udf{}
			udf.Body, err = candidates.GetString(ctx, i, 2)
			if err != nil {
				return nil, err
			}
			udf.Language, err = candidates.GetString(ctx, i, 3)
			if err != nil {
				return nil, err
			}
			udf.RetType, err = candidates.GetString(ctx, i, 4)
			if err != nil {
				return nil, err
			}
			udf.Db, err = candidates.GetString(ctx, i, 5)
			if err != nil {
				return nil, err
			}
			udf.ModifiedTime, err = candidates.GetString(ctx, i, 6)
			if err != nil {
				return nil, err
			}
			udf.ModifiedTime = strings.ReplaceAll(udf.ModifiedTime, " ", "_")
			udf.ModifiedTime = strings.ReplaceAll(udf.ModifiedTime, ":", "-")
			mode, getErr := candidates.GetString(ctx, i, 7)
			if getErr != nil {
				return nil, getErr
			}
			udf.SQLMode = &mode
			udf.FunctionID = functionID
			if udf.Language == string(tree.PYTHON) {
				revision, revisionErr := source.pythonRevision(i, functionID)
				if revisionErr != nil {
					return nil, revisionErr
				}
				if revision.Revision != 0 {
					argstr = revision.Args
					udf.Body = revision.Body
					udf.Language = revision.Language
					udf.RetType = revision.RetType
					udf.Revision = revision.Revision
					udf.NamespaceVersion = revision.NamespaceVersion
				}
			} else if inProcessRoutineLanguage(udf.Language) {
				// SQL, Starlark and jq. A script row without a revision keeps
				// Revision 0, which the binder rejects.
				revision, found, revisionErr := source.sqlRevision(i, functionID, udf.Language)
				if revisionErr != nil {
					return nil, revisionErr
				}
				if found {
					argstr = revision.Args
					udf.Body = revision.Body
					udf.Language = revision.Language
					udf.RetType = revision.RetType
					udf.Revision = revision.Revision
					udf.NamespaceVersion = revision.NamespaceVersion
					udf.DefinitionFingerprint = revision.DefinitionFingerprint
					udf.SemanticDefinitionSchemaVersion = int(revision.DefinitionSchema)
					udf.Volatility = revision.Volatility
					udf.NullPolicy = revision.NullPolicy
				}
			}
			// Keep revision validation on the catalog bytes. Decode only the
			// authoritative executable body after selecting the active revision.
			if err = udf.SetCatalogBody(udf.Body); err != nil {
				return nil, err
			}
			// Known legacy rows contribute their logical signature to overload
			// ranking. Their body is never eligible for execution.
			legacyPython := udf.Language == string(tree.PYTHON) && udf.Revision == 0
			if !legacyPython {
				if err = udf.LoadPythonTypeContract(); err != nil {
					return nil, err
				}
			}
			if argstr != catalogArgs {
				// The active revision supplies the definition for binding.
				argList = nil
				if err = json.Unmarshal([]byte(argstr), &argList); err != nil {
					return nil, err
				}
			}
			if len(argList) != len(args) { // mismatch
				continue
			}
			udf.Args = argList
			if !legacyPython {
				if err = udf.ValidatePythonTypeContract(); err != nil {
					return nil, err
				}
				if err = udf.ValidatePythonCatalogSignature(); err != nil {
					return nil, err
				}
			}

			toList := make([]types.T, len(args))
			var pythonTargetTypes []types.Type
			if udf.Language == string(tree.PYTHON) && !legacyPython {
				pythonTargetTypes = udf.GetArgsType()
			}
			for j := range argList {
				if argList[j] == nil {
					return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: function %d has a missing catalog argument at position %d", functionID, j+1)
				}
				if len(pythonTargetTypes) != 0 {
					toList[j] = pythonTargetTypes[j].Oid
				} else if fromList[j].IsDecimal() && argList[j].Type == "decimal" {
					toList[j] = fromList[j].Oid
				} else {
					toList[j] = function.UdfTypeID(argList[j].Type)
				}
			}

			canCast, cost := function.UdfArgTypeMatch(fromList, toList)
			if len(pythonTargetTypes) != 0 {
				canCast, cost = function.PythonUdfArgTypeMatch(fromList, pythonTargetTypes)
			}
			if !canCast { // mismatch
				continue
			}

			matchedList = append(matchedList, &MatchUdf{
				Udf:      udf,
				Cost:     cost,
				TypeList: toList,
				Row:      i,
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
			if strings.EqualFold(matchedList[0].Udf.Language, string(tree.PYTHON)) {
				if matchedList[0].Udf.Revision == 0 {
					return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: legacy Python function %d requires DROP and CREATE", matchedList[0].Udf.FunctionID)
				}
				matchedList[0].Udf.ArgsType = function.PythonUdfArgTypeCast(fromList, matchedList[0].Udf.GetArgsType())
				if len(matchedList[0].Udf.ArgsType) != len(fromList) {
					return nil, udferr.Newf("python udf: argument descriptor count changed during resolution")
				}
			} else {
				matchedList[0].Udf.ArgsType = function.UdfArgTypeCast(fromList, matchedList[0].TypeList)
			}
			if plan2.IsTableUdfRetType(matchedList[0].Udf.RetType) {
				descriptor, descErr := source.returnDescriptor(matchedList[0].Row, matchedList[0].Udf.FunctionID)
				if descErr != nil {
					return nil, descErr
				}
				matchedList[0].Udf.ReturnDescriptor = descriptor
			}
			if matchedList[0].Udf.Revision != 0 {
				accountID, accountErr := tcc.GetAccountId()
				if accountErr != nil {
					return nil, accountErr
				}
				accountID = routineCatalogAccountID(accountID, tcc.GetSnapshot())
				databaseID, databaseErr := source.databaseID(matchedList[0].Row, matchedList[0].Udf.Db)
				if databaseErr != nil {
					return nil, errutil.Wrapf(databaseErr, "python routine database identity")
				}
				matchedList[0].Udf.AccountID = uint64(accountID)
				matchedList[0].Udf.DatabaseID = databaseID
				namespaces, namespaceErr := source.namespace(matchedList[0].Udf.FunctionID)
				if namespaceErr != nil && !errors.Is(namespaceErr, errRoutineNamespaceBudget) {
					return nil, namespaceErr
				}
				matchedList[0].Udf.NamespaceFingerprint = namespaces[uint64(matchedList[0].Udf.FunctionID)]
				if namespaceErr == nil && matchedList[0].Udf.NamespaceFingerprint == "" {
					return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: missing routine namespace")
				}

			}
			return matchedList[0].Udf, err
		}

		return nil, err
	} else {
		return nil, moerr.NewNotSupportedf(ctx, "function or operator '%s'", name)
	}
}

// udfCatalogLookup keeps UDF resolution aligned with the compiler context's
// relation lookup. View dependency sorting installs a snapshot on that context
// before it plans views, so function metadata must use the same timestamp and
// tenant even though ResolveUdf reads it through a background executor.
func udfCatalogLookup(
	ctx context.Context,
	snapshot *plan2.Snapshot,
	name string,
	database string,
) (context.Context, string) {
	return udfCatalogLookupKind(ctx, snapshot, name, database, false)
}

// udfCatalogLookupKind is udfCatalogLookup of the aggregates, or of the
// other routines.
func udfCatalogLookupKind(
	ctx context.Context,
	snapshot *plan2.Snapshot,
	name string,
	database string,
	aggregate bool,
) (context.Context, string) {
	languageFilter := "language != 'aggregate'"
	if aggregate {
		languageFilter = "language = 'aggregate'"
	}
	catalogTable := "mo_catalog.mo_user_defined_function"
	if snapshot != nil {
		if snapshot.TS != nil {
			catalogTable += moTimestampSQL(*snapshot.TS)
		}
		if snapshot.Tenant != nil {
			ctx = defines.AttachAccountId(ctx, snapshot.Tenant.TenantID)
		}
	}
	return ctx, fmt.Sprintf(
		`select function_id, args, body, language, rettype, db, modified_time, sql_mode from %s where name = "%s" and db = "%s" and %s;`,
		catalogTable,
		name,
		database,
		languageFilter,
	)
}

// readTableUdfReturnDescriptor reads a table function's columns at the same
// snapshot as its catalog row. It is a separate read because only tenants with
// the revision catalog have return_descriptor, and only table functions use it.
func readTableUdfReturnDescriptor(ctx context.Context, bh BackgroundExec, snapshot *plan2.Snapshot, functionID int64) (string, error) {
	catalogTable := "mo_catalog.mo_user_defined_function"
	if snapshot != nil && snapshot.TS != nil {
		catalogTable += moTimestampSQL(*snapshot.TS)
	}
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, fmt.Sprintf(
		"select return_descriptor from %s where function_id = %d;", catalogTable, functionID,
	)); err != nil {
		return "", err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, fmt.Sprintf("table function %d return descriptor", functionID))
	if err != nil {
		return "", err
	}
	return row.GetString(ctx, 0, 0)
}

// exactlyOneCatalogResultSet is for catalog reads that must be interpreted
// atomically. A BackgroundExec result array is a transport shape, not a
// guarantee that a single SELECT produced one result set. Treating the first
// result set as authoritative would let a split or malformed reader hide
// catalog corruption from the planner/cache validator.
func exactlyOneCatalogResultSet(ctx context.Context, rows []ExecResult, label string) (ExecResult, error) {
	if len(rows) != 1 || rows[0] == nil {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s returned %d result sets, expected exactly one", label, len(rows))
	}
	return rows[0], nil
}

// candidateCatalogResultSet is used only for a name/signature lookup. The
// execution engine represents a SELECT with no matching rows as an empty
// result-set slice, and that is the normal state before the first CREATE.
// Multiple result sets or a nil result remain malformed and fail closed.
func candidateCatalogResultSet(rows []ExecResult, label string) (ExecResult, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	return exactlyOneCatalogResultSet(context.Background(), rows, label)
}

// exactlyOneCatalogRow is for identity and revision point reads. A catalog
// query with a function_id/revision predicate is expected to return one
// logical row in one result set. Treating the first row as authoritative
// would turn duplicate or split result sets caused by corruption, restore, or
// a malformed reader into an arbitrary executable contract.
func exactlyOneCatalogRow(ctx context.Context, rows []ExecResult, label string) (ExecResult, error) {
	result, err := exactlyOneCatalogResultSet(ctx, rows, label)
	if err != nil {
		return nil, err
	}
	rowCount := result.GetRowCount()
	if rowCount != 1 {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s returned %d rows, expected exactly one", label, rowCount)
	}
	return result, nil
}

type pythonRevisionCatalogRow struct {
	Args                      string
	ArgTypes                  string
	Body                      string
	Language                  string
	RetType                   string
	Revision                  uint64
	NamespaceVersion          uint64
	CanonicalInputDescriptor  string
	ReturnDescriptor          string
	SignatureKeySchemaVersion int64
	SignatureFingerprint      string
	DefinitionSchema          int64
	ABIContract               string
	AdapterVersion            string
	SDKVersion                string
	NullPolicy                string
	Volatility                string
	DefinitionFingerprint     string
	ArtifactDigest            string
	EnvironmentDigest         string
	SecurityType              string
}

type sqlRevisionCatalogRow struct {
	Args                  string
	ArgTypes              string
	Body                  string
	Language              string
	RetType               string
	Revision              uint64
	NamespaceVersion      uint64
	DefinitionSchema      int64
	DefinitionFingerprint string
	Volatility            string
	NullPolicy            string
	SecurityType          string
}

// readSQLRevision resolves the immutable shared revision head. A historical
// catalog or snapshot without revision columns retains SQL compatibility through
// its legacy row. A non-zero head with a missing or malformed revision is a
// hard catalog error; it is never synthesized from that row.
// inProcessRoutineLanguage reports whether language publishes revisions under
// the in-process contract (SQL, Starlark and jq).
func inProcessRoutineLanguage(language string) bool {
	_, ok := udf.InProcessDefinitionSchemaVersion(language)
	return ok
}

// readSQLRevision reads the active revision of a function that uses the
// in-process revision contract (SQL, Starlark or jq) and checks that it is a
// revision of language.
func readSQLRevision(
	ctx context.Context,
	bh BackgroundExec,
	functionID int64,
	language string,
	snapshot *plan2.Snapshot,
) (sqlRevisionCatalogRow, bool, error) {
	label := function.ScriptLanguageLabel(language)
	baseTable := "mo_catalog.mo_user_defined_function"
	revisionTable := "mo_catalog.mo_function_revisions"
	if snapshot != nil && snapshot.TS != nil {
		suffix := moTimestampSQL(*snapshot.TS)
		baseTable += suffix
		revisionTable += suffix
	}

	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, fmt.Sprintf(
		"select active_revision, namespace_version, security_type from %s where function_id = %d;",
		baseTable, functionID,
	)); err != nil {
		// A retained snapshot may predate the revision columns. The
		// historical binder reports an absent column as ErrBadFieldError.
		var catalogErr *moerr.Error
		if isMissingCatalogObjectError(err) ||
			(snapshot != nil && snapshot.TS != nil && errors.As(err, &catalogErr) && catalogErr.ErrorCode() == moerr.ErrBadFieldError) {
			return sqlRevisionCatalogRow{}, false, nil
		}
		return sqlRevisionCatalogRow{}, false, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: %s function %d revision head is unavailable", label, functionID)
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	head, err := exactlyOneCatalogRow(ctx, rows, fmt.Sprintf("%s function %d revision head", label, functionID))
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	return decodeSQLRevision(ctx, functionID, language, head, func(revisionLabel string, activeRevision, namespaceVersion int64) (ExecResult, error) {
		bh.ClearExecResultSet()
		if err := bh.Exec(ctx, fmt.Sprintf(
			"select revision, args, arg_types, body, rettype, language, "+
				"definition_schema_version, definition_fingerprint, volatility, null_policy, security_type "+
				"from %s where function_id = %d and revision = %d and namespace_version = %d;",
			revisionTable, functionID, activeRevision, namespaceVersion,
		)); err != nil {
			if isMissingCatalogObjectError(err) {
				return nil, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: %s function %d revision table is unavailable", label, functionID)
			}
			return nil, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: %s function %d revision is unavailable", label, functionID)
		}
		rows, err := getResultSet(ctx, bh)
		if err != nil {
			return nil, err
		}
		return exactlyOneCatalogRow(ctx, rows, revisionLabel)
	})
}

// decodeSQLRevision checks the active revision of a function that uses the
// in-process revision contract (SQL, Starlark or jq) from its revision head
// (active_revision, namespace_version, security_type) and, when the head
// names one, the revision that revision returns.
func decodeSQLRevision(
	ctx context.Context,
	functionID int64,
	language string,
	row ExecResult,
	revision func(label string, activeRevision, namespaceVersion int64) (ExecResult, error),
) (sqlRevisionCatalogRow, bool, error) {
	expectedSchema, ok := udf.InProcessDefinitionSchemaVersion(language)
	if !ok {
		return sqlRevisionCatalogRow{}, false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s function %d has no in-process revision contract", language, functionID)
	}
	label := function.ScriptLanguageLabel(language)
	activeRevision, err := row.GetInt64(ctx, 0, 0)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	namespaceVersion, err := row.GetInt64(ctx, 0, 1)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	baseSecurityType, err := row.GetString(ctx, 0, 2)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	if activeRevision == 0 && namespaceVersion == 0 {
		return sqlRevisionCatalogRow{}, false, nil
	}
	if activeRevision <= 0 || namespaceVersion <= 0 {
		return sqlRevisionCatalogRow{}, false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s function %d has an invalid revision head", label, functionID)
	}

	row, err = revision(fmt.Sprintf("%s function %d active revision", label, functionID), activeRevision, namespaceVersion)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	getString := func(column uint64) (string, error) { return row.GetString(ctx, 0, column) }
	revisionValue, err := row.GetInt64(ctx, 0, 0)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	args, err := getString(1)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	argTypes, err := getString(2)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	body, err := getString(3)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	retType, err := getString(4)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	revisionLanguage, err := getString(5)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	definitionSchema, err := row.GetInt64(ctx, 0, 6)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	fingerprint, err := getString(7)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	volatility, err := getString(8)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	nullPolicy, err := getString(9)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	securityType, err := getString(10)
	if err != nil {
		return sqlRevisionCatalogRow{}, false, err
	}
	if revisionValue <= 0 || uint64(revisionValue) != uint64(activeRevision) ||
		revisionLanguage != language ||
		definitionSchema != int64(expectedSchema) ||
		volatility != "VOLATILE" || nullPolicy != function.InProcessNullPolicy(language, body) ||
		!strings.EqualFold(securityType, "DEFINER") ||
		!strings.EqualFold(baseSecurityType, securityType) {
		return sqlRevisionCatalogRow{}, false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s function %d revision contract is not supported", label, functionID)
	}
	logicalArgTypes, err := userDefinedFunctionArgumentTypesFromJSON(args)
	if err != nil || logicalArgTypes != argTypes {
		return sqlRevisionCatalogRow{}, false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s function %d revision argument metadata is invalid", label, functionID)
	}
	expectedFingerprint, err := function.InProcessRoutineFingerprint(language, body, argTypes, retType)
	if err != nil || fingerprint == "" || fingerprint != expectedFingerprint {
		return sqlRevisionCatalogRow{}, false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s function %d revision fingerprint mismatch", label, functionID)
	}
	return sqlRevisionCatalogRow{
		Args: args, ArgTypes: argTypes, Body: body, Language: language, RetType: retType,
		Revision: uint64(revisionValue), NamespaceVersion: uint64(namespaceVersion),
		DefinitionSchema: definitionSchema, DefinitionFingerprint: fingerprint,
		Volatility: volatility, NullPolicy: nullPolicy, SecurityType: securityType,
	}, true, nil
}

// readPythonRevision returns a zero revision only for a legacy catalog row
// with no published revision or signature metadata.
func readPythonRevision(ctx context.Context, bh BackgroundExec, functionID int64, snapshot *plan2.Snapshot) (pythonRevisionCatalogRow, error) {
	bh.ClearExecResultSet()
	query := pythonRevisionCatalogSQL(snapshot, functionID)
	if err := bh.Exec(ctx, query); err != nil {
		return pythonRevisionCatalogRow{}, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python catalog revision is unavailable")
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, fmt.Sprintf("Python function %d active revision", functionID))
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	return decodePythonRevision(ctx, row, functionID)
}

// decodePythonRevision checks the active revision of a Python function from
// its row in the columns of pythonRevisionCatalogSQL. It returns a zero
// revision only for a legacy catalog row with no published revision or
// signature metadata.
func decodePythonRevision(ctx context.Context, row ExecResult, functionID int64) (pythonRevisionCatalogRow, error) {
	activeRevision, err := row.GetInt64(ctx, 0, 0)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	namespaceVersion, err := row.GetInt64(ctx, 0, 1)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	getString := func(column uint64) (string, error) { return row.GetString(ctx, 0, column) }
	canonicalInput, err := getString(3)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	returnDescriptor, err := getString(4)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	signatureKeySchemaVersion, err := row.GetInt64(ctx, 0, 5)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	signatureFingerprint, err := getString(6)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	missingRevision, err := row.ColumnIsNull(ctx, 0, 2)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	if activeRevision == 0 && namespaceVersion == 0 && missingRevision &&
		signatureKeySchemaVersion == 0 && canonicalInput == "" && returnDescriptor == "" && signatureFingerprint == "" {
		return pythonRevisionCatalogRow{}, nil
	}
	if missingRevision || activeRevision <= 0 || namespaceVersion <= 0 {
		return pythonRevisionCatalogRow{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python function %d has an invalid revision head", functionID)
	}
	revision, err := row.GetInt64(ctx, 0, 2)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	if revision != activeRevision {
		return pythonRevisionCatalogRow{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python function %d has an invalid revision head", functionID)
	}
	args, err := getString(7)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	argTypes, err := getString(8)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	body, err := getString(9)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	language, err := getString(10)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	retType, err := getString(11)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	definitionSchema, err := row.GetInt64(ctx, 0, 12)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	abi, err := getString(13)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	adapter, err := getString(14)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	sdk, err := getString(15)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	nullPolicy, err := getString(16)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	volatility, err := getString(17)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	fingerprint, err := getString(18)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	artifact, err := getString(19)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	environment, err := getString(20)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	securityType, err := getString(21)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	baseSecurityType, err := getString(22)
	if err != nil {
		return pythonRevisionCatalogRow{}, err
	}
	if language != string(tree.PYTHON) || definitionSchema != udf.PythonDefinitionSchemaVersion || abi != udf.PythonABIContract || adapter != udf.PythonAdapterVersion || sdk != udf.PythonSDKVersion || volatility != "VOLATILE" || !strings.EqualFold(securityType, "INVOKER") || !strings.EqualFold(baseSecurityType, securityType) {
		return pythonRevisionCatalogRow{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python function %d revision contract is not supported", functionID)
	}
	bodyDefinition, err := function.DecodePythonRoutineBody(body)
	if err != nil {
		return pythonRevisionCatalogRow{}, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python function %d revision body is invalid", functionID)
	}
	if bodyDefinition.ABIContract != abi || bodyDefinition.AdapterVersion != adapter || bodyDefinition.SDKVersion != sdk || bodyDefinition.NullPolicy != nullPolicy || bodyDefinition.ArtifactDigest != artifact || bodyDefinition.EnvironmentDigest != environment {
		return pythonRevisionCatalogRow{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python function %d revision metadata does not match its definition", functionID)
	}
	actualFingerprint, err := function.PythonRoutineFingerprint(body)
	if err != nil {
		return pythonRevisionCatalogRow{}, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python function %d revision fingerprint cannot be computed", functionID)
	}
	if fingerprint == "" || fingerprint != actualFingerprint {
		return pythonRevisionCatalogRow{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python function %d revision fingerprint mismatch", functionID)
	}
	expectedInput, expectedReturn, expectedSignature, err := function.PythonSignatureMetadata(bodyDefinition.ArgTypes, bodyDefinition.ReturnDescriptors())
	if err != nil {
		return pythonRevisionCatalogRow{}, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python function %d signature cannot be computed", functionID)
	}
	if signatureKeySchemaVersion != udf.PythonSignatureKeySchemaVersion ||
		canonicalInput != expectedInput || returnDescriptor != expectedReturn || signatureFingerprint != expectedSignature {
		return pythonRevisionCatalogRow{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python function %d identity descriptor metadata mismatch", functionID)
	}
	if argTypes != expectedInput {
		return pythonRevisionCatalogRow{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python function %d revision argument descriptor mismatch", functionID)
	}
	return pythonRevisionCatalogRow{
		Args: args, ArgTypes: argTypes, Body: body, Language: language, RetType: retType,
		Revision: uint64(revision), NamespaceVersion: uint64(namespaceVersion),
		CanonicalInputDescriptor: canonicalInput, ReturnDescriptor: returnDescriptor,
		SignatureKeySchemaVersion: signatureKeySchemaVersion, SignatureFingerprint: signatureFingerprint,
		DefinitionSchema: definitionSchema, ABIContract: abi, AdapterVersion: adapter,
		SDKVersion: sdk, NullPolicy: nullPolicy, Volatility: volatility, DefinitionFingerprint: fingerprint,
		ArtifactDigest: artifact, EnvironmentDigest: environment, SecurityType: securityType,
	}, nil
}

func pythonRevisionCatalogSQL(snapshot *plan2.Snapshot, functionID int64) string {
	userFunctionTable := "mo_catalog.mo_user_defined_function"
	revisionTable := "mo_catalog.mo_function_revisions"
	if snapshot != nil && snapshot.TS != nil {
		userFunctionTable += moTimestampSQL(*snapshot.TS)
		revisionTable += moTimestampSQL(*snapshot.TS)
	}
	return fmt.Sprintf(`select f.active_revision, f.namespace_version, r.revision,
		f.canonical_input_descriptor, f.return_descriptor,
		f.signature_key_schema_version, f.signature_fingerprint,
		r.args, r.arg_types, r.body, r.language, r.rettype, r.definition_schema_version,
		r.abi_contract, r.adapter_version, r.sdk_version, r.null_policy, r.volatility,
		r.definition_fingerprint, r.artifact_digest, r.environment_digest,
		r.security_type, f.security_type
		from %s f
		left join %s r
			on r.function_id = f.function_id and r.revision = f.active_revision
			and r.namespace_version = f.namespace_version
		where f.function_id = %d;`, userFunctionTable, revisionTable, functionID)
}

func (tcc *TxnCompilerContext) ResolveVariable(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
	stats := statistic.StatsInfoFromContext(tcc.execCtx.reqCtx)
	start := time.Now()
	defer func() {
		stats.AddBuildPlanResolveVarConsumption(time.Since(start))
	}()

	ctx := tcc.execCtx.reqCtx

	// The planner marks lexical references, including local EXECUTE USING arguments.
	if !isSystemVar {
		if val, ok := resolveStoredProcedureVariable(ctx, varName); ok {
			return val, nil
		}
	}

	session := tcc.GetSession()
	if isSystemVar {
		if !isGlobalVar {
			if mode, ok := preparedSQLMode(ctx); ok && strings.EqualFold(varName, "sql_mode") {
				return mode, nil
			}
			if value, ok := tcc.execCtx.diagnosticCountSnapshot(varName); ok {
				return value, nil
			}
		}
		if back, ok := session.(*backSession); ok {
			return back.resolveSystemVariable(ctx, varName, isGlobalVar)
		}
		if isGlobalVar {
			return session.GetGlobalSysVar(varName)
		}
		return session.GetSessionSysVar(varName)
	}

	udVar, err := tcc.lookupUserDefinedVar(varName)
	if err != nil {
		// MySQL creates user variables lazily. Reading an unassigned variable
		// evaluates to NULL.
		return nil, nil
	}
	return udVar.Value, nil
}

func (tcc *TxnCompilerContext) lookupUserDefinedVar(name string) (*UserDefinedVar, error) {
	if tcc.execCtx != nil {
		if pending := tcc.execCtx.stagedUserVariables[strings.ToLower(name)]; pending != nil {
			return pending, nil
		}
	}
	return tcc.GetSession().GetUserDefinedVar(name)
}

// ResolveVariableType returns the type fixed when a user variable was
// assigned. The value itself may be represented as text for protocol and
// compatibility reasons (notably DECIMAL), so planner numeric binding must
// not infer a narrower type from a sibling literal.
// systemVariableDeclaredType returns the registry-declared engine type for
// integer system variables. MySQL's Item_func_get_system_var::resolve_type
// maps the unsigned integer SHOW_* families (SHOW_LONG, SHOW_INT, SHOW_
// HA_ROWS, SHOW_LONGLONG; sql/item_func.cc@9fc8d600:6992-6997) to an
// unsigned LONGLONG column, and only the SHOW_SIGNED_* families render
// signed. The pinned primary declarations (sql/sys_vars.cc@9fc8d600) define
// the family — for example Sys_max_connections :2970 and Sys_net_wait_timeout
// :5327 as Sys_var_ulong — all ten reported variables in unsigned families.
// The registry declaration carries the same fact: an integer variable whose
// declared domain admits no negative value (minimum >= 0 and no -1 sentinel)
// renders unsigned; a declaration permitting negatives such as
// optimizer_trace_offset (minimum -2147483647, default -1) renders signed.
// Signedness derives from the declaration alone, never from the current
// value. Every other class (string, bool, enum, set, double, locale) and
// every unknown name keeps the historical empty resolution and therefore
// the legacy TEXT result envelope unchanged.
func systemVariableDeclaredType(name string) plan2.Type {
	def, ok := gSysVarsDefs[strings.ToLower(name)]
	if !ok {
		return plan2.Type{}
	}
	var engineType types.T
	switch svType := def.Type.(type) {
	case SystemVariableIntType:
		engineType = types.T_uint64
		if svType.minimum < 0 {
			engineType = types.T_int64
		}
	case SystemVariableUintType:
		engineType = types.T_uint64
	default:
		return plan2.Type{}
	}
	return plan2.Type{
		Id:      int32(engineType),
		Charset: uint32(types.CharsetType(engineType)),
	}
}

func (tcc *TxnCompilerContext) ResolveVariableType(varName string, isSystemVar, isGlobalVar bool) (plan2.Type, error) {
	if isSystemVar {
		return systemVariableDeclaredType(varName), nil
	}
	if tcc.execCtx != nil {
		if value, declaredType, hasDeclaredType, ok := resolveStoredProcedureVariableWithType(
			tcc.execCtx.reqCtx, varName,
		); ok {
			if hasDeclaredType {
				return declaredType, nil
			}
			return inferUserDefinedVarType(value), nil
		}
	}
	udVar, err := tcc.lookupUserDefinedVar(varName)
	if err != nil {
		// An unassigned user variable is untyped NULL. Its consumer supplies
		// the conversion domain; the transport must not invent a TEXT source.
		return inferUserDefinedVarType(nil), nil
	}
	if udVar.Type.Id != 0 {
		return udVar.Type, nil
	}
	return inferUserDefinedVarType(udVar.Value), nil
}

// ResolveVariableRegexpStringResult exposes compatibility-only history without
// changing ResolveVariableType or general numeric/parameter binding.
func (tcc *TxnCompilerContext) ResolveVariableRegexpStringResult(varName string) (bool, error) {
	if tcc.execCtx != nil {
		if value, typ, declared, ok := resolveStoredProcedureVariableWithType(tcc.execCtx.reqCtx, varName); ok {
			if !declared {
				typ = inferUserDefinedVarType(value)
			}
			return userVariableRegexpStringResult(typ), nil
		}
	}
	variable, err := tcc.lookupUserDefinedVar(varName)
	if err != nil {
		return false, nil // An absent variable has no assignment history.
	}
	return variable.RegexpStringResult || userVariableRegexpStringResult(variable.Type), nil
}

func (tcc *TxnCompilerContext) ResolveVariableIsBin(varName string, isSystemVar, _ bool) (bool, error) {
	if tcc.execCtx != nil {
		if _, ok := resolveStoredProcedureVariable(tcc.execCtx.reqCtx, varName); ok {
			return false, nil
		}
	}
	if isSystemVar {
		return false, nil
	}
	udVar, err := tcc.lookupUserDefinedVar(varName)
	if err != nil {
		// See ResolveVariable: an unassigned user variable is NULL and has
		// no binary-literal attribute.
		return false, nil
	}
	return udVar.IsBin, nil
}

// ResolveVariableStringDomain returns only an explicit row-level override.
// Static BINARY/VARBINARY/BLOB identity remains in the variable's Type, while
// Literal.IsBin independently controls numeric interpretation of hex/bit forms.
func (tcc *TxnCompilerContext) ResolveVariableStringDomain(
	varName string,
	isSystemVar, _ bool,
) (types.RuntimeStringDomain, error) {
	if tcc.execCtx != nil {
		if _, _, _, ok := resolveStoredProcedureVariableWithType(
			tcc.execCtx.reqCtx, varName,
		); ok {
			return types.RuntimeStringInherit, nil
		}
	}
	if isSystemVar {
		return types.RuntimeStringInherit, nil
	}
	udVar, err := tcc.lookupUserDefinedVar(varName)
	if err != nil {
		// An unassigned user variable is NULL and has no runtime string domain.
		return types.RuntimeStringInherit, nil
	}
	if !udVar.RuntimeStringDomain.Valid() {
		return types.RuntimeStringInherit, moerr.NewInvalidInputNoCtxf(
			"invalid runtime string domain %d for user variable %s",
			udVar.RuntimeStringDomain, varName)
	}
	return udVar.RuntimeStringDomain, nil
}

func (tcc *TxnCompilerContext) ResolveVariableBinaryString(
	varName string, isSystemVar, isGlobalVar bool,
) (bool, error) {
	domain, err := tcc.ResolveVariableStringDomain(varName, isSystemVar, isGlobalVar)
	return domain == types.RuntimeStringBinary, err
}

func (tcc *TxnCompilerContext) ResolveVariablePrepareParamKind(
	varName string,
	isSystemVar, isGlobalVar bool,
) (types.StringConversionKind, error) {
	if value, declaredType, hasDeclaredType, ok := resolveStoredProcedureVariableWithType(
		tcc.execCtx.reqCtx, varName,
	); ok {
		if hasDeclaredType {
			return prepareParamKindFromType(types.T(declaredType.Id)), nil
		}
		return prepareParamKindFromValue(value), nil
	}
	if isSystemVar {
		value, err := tcc.ResolveVariable(varName, true, isGlobalVar)
		if err != nil {
			return types.StringConversionString, err
		}
		return prepareParamKindFromValue(value), nil
	}
	udVar, err := tcc.lookupUserDefinedVar(varName)
	if err != nil {
		// See ResolveVariable: an unassigned user variable is NULL and has no
		// prepared-parameter conversion category.
		return types.StringConversionString, nil
	}
	return udVar.prepareParamKind(), nil
}

type doExplicitUserVarScopeKey struct{}

func withDoExplicitUserVarScope(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, doExplicitUserVarScopeKey{}, true)
}

func isDoExplicitUserVarScope(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	scoped, _ := ctx.Value(doExplicitUserVarScopeKey{}).(bool)
	return scoped
}

func resolveStoredProcedureVariable(ctx context.Context, varName string) (interface{}, bool) {
	value, _, _, ok := resolveStoredProcedureVariableWithType(ctx, varName)
	return value, ok
}

// resolveStoredProcedureVariableWithType resolves the value and its declared
// type from the same lexical scope. A missing type in an inner scope must not
// fall through to an outer declaration with the same name.
// Inside DO expressions, only planner-marked bare identifiers resolve to
// procedure locals so explicit @user variables read the session namespace;
// outside DO, unmarked names keep the existing procedure lookup.
func resolveStoredProcedureVariableWithType(
	ctx context.Context, varName string,
) (value interface{}, declaredType plan.Type, hasDeclaredType, ok bool) {
	local, marked := strings.CutPrefix(varName, plan2.StoredProcedureVariablePrefix)
	if !marked && isDoExplicitUserVarScope(ctx) {
		return nil, plan.Type{}, false, false
	}
	inSp, _ := ctx.Value(defines.InSp{}).(bool)
	if !inSp {
		return nil, plan.Type{}, false, false
	}
	tmpScope, ok := ctx.Value(defines.VarScopeKey{}).(*[]map[string]interface{})
	if !ok || tmpScope == nil {
		return nil, plan.Type{}, false, false
	}
	typeScopes, hasTypeScopes := ctx.Value(defines.VarScopeTypeKey{}).(*[]map[string]plan.Type)
	name := strings.ToLower(local)
	for i := len(*tmpScope) - 1; i >= 0; i-- {
		if val, ok := (*tmpScope)[i][name]; ok {
			if hasTypeScopes && typeScopes != nil && i < len(*typeScopes) {
				typ, found := (*typeScopes)[i][name]
				return val, typ, found, true
			}
			return val, plan.Type{}, false, true
		}
	}
	return nil, plan.Type{}, false, false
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
	return tcc.statsWithTableDefVersion(obj, snapshot, nil)
}

func (tcc *TxnCompilerContext) StatsWithTableDef(
	obj *plan2.ObjectRef,
	tableDef *plan2.TableDef,
	snapshot *plan2.Snapshot,
) (*pb.StatsInfo, error) {
	if tableDef == nil {
		return tcc.statsWithTableDefVersion(obj, snapshot, nil)
	}
	version := tableDef.Version
	return tcc.statsWithTableDefVersion(obj, snapshot, &version)
}

func (tcc *TxnCompilerContext) statsWithTableDefVersion(
	obj *plan2.ObjectRef,
	snapshot *plan2.Snapshot,
	tableDefVersion *uint32,
) (*pb.StatsInfo, error) {
	statser := statistic.StatsInfoFromContext(tcc.execCtx.reqCtx)
	start := time.Now()
	defer func() {
		v2.TxnStatementStatsDurationHistogram.Observe(time.Since(start).Seconds())
		statser.AddBuildPlanStatsConsumption(time.Since(start))
	}()

	tableID := uint64(obj.Obj)
	statsKey := tcc.optimizerStatsKey(obj, snapshot)
	ses, statsCache, statsVersion := tcc.getStatsCacheForTableDefVersion(statsKey, tableDefVersion)

	// Fast path: return a recent real observation. An explicit table-wide scan
	// can observe committed rows before the first object is flushed.
	if w := statsCache.Get(tableID); w.Exists() {
		if time.Now().Unix()-w.GetLastVisit() < 3 {
			s := w.GetStats()
			if plan2.StatsCacheEligible(tcc.GetProcess(), snapshot) && plan2.StatsInfoUsableForCache(s) {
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

	// NDV/range consumers read the table-ID wrapper during this planning pass.
	// Keep snapshot maps there without permitting a later ordinary fast hit;
	// return the completed observation itself so named empty remains usable.
	cachedResult := result
	if plan2.IsSnapshotValid(snapshot) && result != nil {
		copy := *result
		copy.TableName = ""
		cachedResult = &copy
	}
	// A refresh may have completed while storage was reading. Preserve the
	// existing generation fence for both current and historical wrappers.
	if ses == nil {
		statsCache.Set(tableID, cachedResult)
	} else {
		ses.cacheStatsForTableDefVersionIfCurrent(statsKey, statsVersion, tableDefVersion, cachedResult)
	}

	return result, nil
}

func (tcc *TxnCompilerContext) doStatsHeavyWork(obj *plan2.ObjectRef, snapshot *plan2.Snapshot, tableID uint64) (*pb.StatsInfo, error) {
	dbName := obj.GetSchemaName()
	tableName := obj.GetObjName()

	// Only session-owned temporary references may need alias translation.
	// Statistics can run after leaving the View binding scope; translating a
	// bound permanent source here would read/cache the shadow's statistics.
	if obj.NotLockMeta {
		if realName, ok := tcc.GetSession().GetTempTable(dbName, tableName); ok {
			tableName = realName
		}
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
	ctx, table, err := tcc.getRelation(dbName, tableName, sub, snapshot, nil)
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
	if plan2.StatsInfoUsable(stats) {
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

func (tcc *TxnCompilerContext) InstantAddSourceCovered(account uint32, def *plan.TableDef) (bool, error) {
	lower := int64(1)
	if ses := tcc.GetSession(); ses != nil {
		lower = parserLowerCaseTableNames(ses)
	}
	var eng engine.Engine
	if th := tcc.GetTxnHandler(); th != nil {
		eng = th.GetStorage()
	}
	return compile.InstantAddPlanSourceCovered(tcc.GetContext(), eng, tcc.GetProcess(), account, def, lower)
}

func (tcc *TxnCompilerContext) GetQueryResultMeta(uuid string) ([]*plan.ColDef, string, error) {
	proc := tcc.execCtx.proc
	// get file size
	path := catalog.BuildQueryResultMetaPath(proc.GetSessionInfo().Account, uuid)
	// read meta's meta
	reader, err := ioutil.NewFileReader(proc.Base.FileService, path)
	if err != nil {
		return nil, "", err
	}
	idxs := make([]uint16, 2)
	idxs[0] = catalog.COLUMNS_IDX
	idxs[1] = catalog.RESULT_PATH_IDX
	// read meta's data
	bats, release, err := reader.LoadAllColumns(tcc.execCtx.reqCtx, idxs, engine.DefaultAllocator)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			return nil, "", moerr.NewResultFileNotFound(tcc.execCtx.reqCtx, uuid)
		}
		return nil, "", err
	}
	defer func() {
		if release != nil {
			release()
		}
	}()
	// cols
	vec := bats[0].Vecs[0]
	def := vec.UnsafeGetStringAt(0)
	r := &plan.ResultColDef{}
	if err = r.Unmarshal([]byte(def)); err != nil {
		return nil, "", err
	}
	// paths
	vec = bats[0].Vecs[1]
	str := vec.GetStringAt(0)

	return r.ResultCols, str, nil
}

func (tcc *TxnCompilerContext) GetSubscriptionMeta(dbName string, snapshot *plan2.Snapshot) (*plan.SubscriptionMeta, error) {
	if sub := tcc.GetQueryingSubscription(); sub != nil && strings.EqualFold(dbName, sub.DbName) {
		return sub, nil
	}
	return tcc.getCatalogSubscriptionMeta(dbName, snapshot)
}

func (tcc *TxnCompilerContext) getCatalogSubscriptionMeta(dbName string, snapshot *plan2.Snapshot) (*plan.SubscriptionMeta, error) {
	start := time.Now()
	defer func() {
		v2.GetSubMetaDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	// Subscription metadata SQL is a trusted catalog read, including when
	// executed in a cloned historical transaction, not another user root.
	tempCtx, txn, historical := relationReadSnapshot(plan2.ViewSchemaCatalogContext(tcc.execCtx.reqCtx), tcc.GetTxnHandler().GetTxn(), snapshot)

	// The subscription alias belongs to data T even on the ordinary SELECT
	// path. checkSubscriptionValid separately admits its publication at A.
	bh, closeExec := tcc.openDataCatalogExec(tempCtx, txn, historical)
	defer closeExec()
	bh.ClearExecResultSet()
	return getSubscriptionMeta(tempCtx, dbName, tcc.GetSession(), txn, bh)
}

// openDataCatalogExec borrows the session executor for current data. A snapshot
// clone needs a separate executor so it never changes the cached transaction.
func (tcc *TxnCompilerContext) openDataCatalogExec(ctx context.Context, txn TxnOperator, historical bool) (BackgroundExec, func()) {
	if !historical {
		return tcc.getOrCreateBackExec(ctx), func() {}
	}
	ses := tcc.GetSession()
	bh := ses.InitBackExec(txn, ses.GetDatabaseName(), fakeDataSetFetcher2)
	if back, ok := bh.(*backExec); ok {
		back.backSes.ReplaceDerivedStmt(true)
	}
	return bh, bh.Close
}

// GetSubscriptionMetadata returns every active subscription schema visible to
// the current active-role closure. Publication membership establishes which
// publisher objects may be scanned, while this method establishes the
// subscriber-local RBAC boundary before any publisher catalog is accessed.
func (tcc *TxnCompilerContext) GetSubscriptionMetadata(
	snapshot *plan2.Snapshot,
	maxCandidates int,
) ([]*plan2.SubscriptionMetadata, error) {
	tempCtx := plan2.ViewSchemaCatalogContext(tcc.execCtx.reqCtx)
	txn := tcc.GetTxnHandler().GetTxn()
	var bh BackgroundExec
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)
		if snapshot.Tenant != nil {
			tempCtx = context.WithValue(tempCtx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}

		// The cached executor intentionally follows the session transaction. Use a
		// short-lived shared executor for historical metadata so the mo_subs branch
		// set and every catalog branch are read at the same snapshot.
		ses := tcc.execCtx.ses
		bh = ses.InitBackExec(txn, ses.GetDatabaseName(), fakeDataSetFetcher2)
		if back, ok := bh.(*backExec); ok {
			back.backSes.ReplaceDerivedStmt(true)
		}
		defer bh.Close()
	} else {
		bh = tcc.getOrCreateBackExec(tempCtx)
	}

	bh.ClearExecResultSet()
	subInfos, err := getActiveSubInfosFromSubBounded(tempCtx, bh, maxCandidates)
	if err != nil {
		return nil, err
	}

	metas, err := subscriptionMetasFromSubInfos(tempCtx, subInfos)
	if err != nil {
		return nil, err
	}
	// Statement paths resolve the physical source through
	// checkSubscriptionValidCommon; the metadata enumeration path must agree,
	// or statistics and other metadata consumers would read the publisher's
	// catalog for a foreign-source publication. Unauthorized foreign-source
	// rows are dropped rather than enumerated through the publisher identity,
	// which would substitute a same-named publisher database for the source.
	metas, err = resolveSubscriptionSourceAccounts(tempCtx, bh, metas)
	if err != nil {
		return nil, err
	}
	return getVisibleSubscriptionMetadata(
		tempCtx, bh, metas, currentProtocolVersion(tcc.GetProcess()),
	)
}

func subscriptionMetasFromSubInfos(
	ctx context.Context,
	subInfos []*pubsub.SubInfo,
) ([]*plan.SubscriptionMeta, error) {
	metas := make([]*plan.SubscriptionMeta, 0, len(subInfos))
	for _, subInfo := range subInfos {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		if subInfo == nil || subInfo.Status != pubsub.SubStatusNormal || subInfo.SubName == "" {
			continue
		}
		metas = append(metas, &plan.SubscriptionMeta{
			Name:        subInfo.PubName,
			AccountId:   subInfo.PubAccountId,
			DbName:      subInfo.PubDbName,
			AccountName: subInfo.PubAccountName,
			SubName:     subInfo.SubName,
			Tables:      subInfo.PubTables,
		})
	}
	slices.SortFunc(metas, func(left, right *plan.SubscriptionMeta) int {
		return cmp.Compare(strings.ToLower(left.SubName), strings.ToLower(right.SubName))
	})
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return metas, nil
}

func getVisibleSubscriptionMetadata(
	ctx context.Context,
	bh BackgroundExec,
	metas []*plan.SubscriptionMeta,
	protocolVersion int64,
) ([]*plan2.SubscriptionMetadata, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if len(metas) == 0 {
		return nil, nil
	}

	metadataByName := make(map[string]*plan2.SubscriptionMetadata, len(metas))
	names := make([]string, 0, len(metas))
	for _, meta := range metas {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		if meta == nil || meta.SubName == "" {
			continue
		}
		metadataByName[meta.SubName] = &plan2.SubscriptionMetadata{Meta: meta}
		names = append(names, escapeSQLString(meta.SubName))
	}
	if len(names) == 0 {
		return nil, nil
	}

	slices.Sort(names)
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	visibilitySQL := subscriptionMetadataVisibilitySQL(strings.Join(names, ","), protocolVersion)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, visibilitySQL); err != nil {
		return nil, err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			if err := context.Cause(ctx); err != nil {
				return nil, err
			}
			subscriptionName, getErr := result.GetString(ctx, row, 0)
			if getErr != nil {
				return nil, getErr
			}
			metadata := metadataByName[subscriptionName]
			if metadata == nil {
				continue
			}
			allTables, getErr := result.GetInt64(ctx, row, 1)
			if getErr != nil {
				return nil, getErr
			}
			if allTables != 0 {
				metadata.AllTablesVisible = true
				metadata.VisibleTableIDs = nil
				continue
			}
		}
	}
	visible := make([]*plan2.SubscriptionMetadata, 0, len(metas))
	for _, meta := range metas {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		if meta == nil {
			continue
		}
		metadata := metadataByName[meta.SubName]
		if metadata == nil ||
			(!metadata.AllTablesVisible && len(metadata.VisibleTableIDs) == 0) {
			continue
		}
		slices.Sort(metadata.VisibleTableIDs)
		metadata.VisibleTableIDs = slices.Compact(metadata.VisibleTableIDs)
		visible = append(visible, metadata)
	}
	return visible, nil
}

func subscriptionMetadataVisibilitySQL(subscriptionNames string, protocolVersion int64) string {
	return sysview.SubscriptionMetadataVisibilitySQL(subscriptionNames, protocolVersion)
}

func (tcc *TxnCompilerContext) CheckSubscriptionValid(subName, accName, pubName string) error {
	bh := tcc.getOrCreateBackExec(tcc.GetContext())
	bh.ClearExecResultSet()
	// The create-only admission variant: CREATE DATABASE ... FROM must prove
	// the subscriber can resolve every published view, while runtime resolves
	// stay on the metadata-only checks.
	_, err := checkSubscriptionValidForCreate(tcc.GetContext(), tcc.GetSession(), subName, accName, pubName, bh)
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

func (tcc *TxnCompilerContext) GetCurrentUserID() (uint32, error) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	tenant := tcc.execCtx.ses.GetTenantInfo()
	if tenant == nil {
		return 0, moerr.NewInternalError(tcc.GetContext(), "current user identity is unavailable")
	}
	return tenant.GetUserID(), nil
}

// GetCurrentUserName returns the authenticated catalog user, not the raw protocol login.
func (tcc *TxnCompilerContext) GetCurrentUserName() (string, error) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	tenant := tcc.execCtx.ses.GetTenantInfo()
	if tenant == nil {
		return "", moerr.NewInternalError(tcc.GetContext(), "current user identity is unavailable")
	}
	return tenant.GetUser(), nil
}

// SamplePointIndexMatches is optional for compiler contexts that own a local
// transaction and its file service. The plan may discard the observation.
func (tcc *TxnCompilerContext) SamplePointIndexMatches(db, table uint64, rows int, candidates [][]engine.IndexPointKey) ([engine.MaxPointSampleCandidates]int, bool) {
	var empty [engine.MaxPointSampleCandidates]int
	proc := tcc.GetProcess()
	if proc == nil || proc.Base == nil || proc.Mp() == nil {
		return empty, false
	}
	th := tcc.GetTxnHandler()
	storage := th.GetStorage()
	if wrapped, ok := storage.(*engine.EntireEngine); ok {
		storage = wrapped.Engine
	}
	observer, ok := storage.(interface {
		SamplePointIndexMatches(context.Context, TxnOperator, uint64, uint64, int, [][]engine.IndexPointKey, *mpool.MPool) ([engine.MaxPointSampleCandidates]int, bool)
	})
	if !ok {
		return empty, false
	}
	return observer.SamplePointIndexMatches(tcc.GetContext(), th.GetTxn(), db, table, rows, candidates, proc.Mp())
}

// BorrowCachedIndexTable borrows only an already-open relation from this
// transaction. An optional cost observation must not resolve catalog entries.
func (tcc *TxnCompilerContext) BorrowCachedIndexTable(base *plan.TableDef, name string) (*plan.TableDef, *plan2.BorrowedTable, bool) {
	if base == nil || base.DbId == 0 || base.DbName == "" || name == "" {
		return nil, nil, false
	}
	_, op := tcc.statementExecution()
	var capture tableReadCapture
	capture.begin(tcc, op)
	if !capture.valid {
		return nil, nil, false
	}
	cache, ok := capture.read.Workspace.(interface {
		CachedIndexTable(context.Context, *plan.TableDef, string) (engine.Relation, *plan.TableDef, bool)
	})
	if !ok {
		return nil, nil, false
	}
	ctx := tcc.GetContext()
	relation, def, ok := cache.CachedIndexTable(ctx, base, name)
	if !ok || def == nil {
		return nil, nil, false
	}
	ref := &plan.ObjectRef{SchemaName: base.DbName, ObjName: name, Obj: int64(def.TblId)}
	borrow := capture.finish(tcc, ctx, relation, ref, def)
	return def, borrow, borrow != nil
}

// ObserveIndexPrefixRows borrows the ordinary index relation and observes only
// cached metadata. Any unavailable or stale observation declines to the caller.
func (tcc *TxnCompilerContext) ObserveIndexPrefixRows(
	borrow *plan2.BorrowedTable, prefix []byte, prefixType types.Type, observed *pb.StatsInfo, budget *int,
) (candidates, total uint64, ok bool) {
	if borrow == nil || len(prefix) == 0 || observed == nil || budget == nil {
		return 0, 0, false
	}
	provider, ok := borrow.Relation.(engine.IndexPlanningRelation)
	if !ok {
		return 0, 0, false
	}
	proc := tcc.GetProcess()
	if proc == nil || !tcc.BorrowedTableStillCurrent(proc, borrow) || proc.GetTxnOperator() != borrow.Read.Op {
		return 0, 0, false
	}
	observation, ok, err := provider.ReadIndexCostStats(tcc.GetContext(), borrow.Read, observed, catalog.IndexTableIndexColName)
	if err != nil || !ok || observation.Rows <= 0 || observation.Blocks <= 0 || observation.Kind != prefixType.Oid {
		return 0, 0, false
	}
	request := engine.IndexBlockInputRequest{
		Column: catalog.IndexTableIndexColName, Observed: observed, Stats: observation,
		Bound: prefix, BoundType: prefixType, Op: types.ComparisonEqual, PrefixMatch: true,
	}
	input, complete, err := provider.ObserveIndexBlockInput(tcc.GetContext(), borrow.Read, request, budget)
	if err != nil || !complete || !tcc.BorrowedTableStillCurrent(proc, borrow) {
		return 0, 0, false
	}
	return input.Rows, uint64(observation.Rows), true
}

// BoundEqualityRows only uses metadata already present on the planning CN.
func (tcc *TxnCompilerContext) BoundEqualityRows(table *plan.TableDef, column *plan.ColDef, value []byte, valueType types.Type) (candidates, total uint64) {
	th := tcc.GetTxnHandler()
	storage := th.GetStorage()
	if wrapped, ok := storage.(*engine.EntireEngine); ok {
		storage = wrapped.Engine
	}
	observer, ok := storage.(interface {
		BoundEqualityRows(context.Context, TxnOperator, *plan.TableDef, *plan.ColDef, []byte, types.Type) (candidates, total uint64)
	})
	if !ok {
		return 0, 0
	}
	return observer.BoundEqualityRows(tcc.GetContext(), th.GetTxn(), table, column, value, valueType)
}
