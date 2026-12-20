// Copyright 2023 Matrix Origin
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

package compile

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ plan.CompilerContext = new(compilerContext)
var _ plan.TableDefStatsCompilerContext = new(compilerContext)
var _ plan.UserVariableTypeResolver = new(compilerContext)

type compilerContext struct {
	ctx                context.Context
	defaultDB          string
	engine             engine.Engine
	proc               *process.Process
	statsCache         *plan.StatsCache
	statsCacheVersions map[uint64]uint32
	viewChild          bool
	viewDelegate       plan.CompilerContext
	viewSnapshot       *plan.Snapshot
	viewSubscription   *plan.SubscriptionMeta
	viewViews          []string

	buildAlterView       bool
	dbOfView, nameOfView string
	sql                  string
	mu                   sync.Mutex

	lower               int64
	indexRelationPolicy *executor.IndexRelationPolicy
}

func (c *compilerContext) NewViewDescriptionCompilerContext(
	ctx context.Context,
) (plan.CompilerContext, func(), error) {
	child := &compilerContext{
		ctx: ctx, defaultDB: c.defaultDB, engine: c.engine, proc: c.proc,
		statsCache: c.statsCache, lower: c.lower, viewChild: true,
		buildAlterView: c.buildAlterView, dbOfView: c.dbOfView, nameOfView: c.nameOfView,
		sql:                 c.sql,
		indexRelationPolicy: c.indexRelationPolicy.Clone(),
	}
	if delegate := c.sessionCompilerContextValue(); delegate != nil {
		provider, ok := delegate.(plan.ViewDescriptionContextProvider)
		if !ok {
			return nil, nil, moerr.NewInternalError(ctx, "session compiler context cannot isolate view binding")
		}
		isolated, cleanup, err := provider.NewViewDescriptionCompilerContext(ctx)
		if err != nil {
			return nil, nil, err
		}
		child.viewDelegate = isolated
		if isolated.GetProcess() != nil && isolated.GetProcess() != c.proc {
			child.proc = isolated.GetProcess()
		} else if c.proc != nil {
			// Other providers may isolate binding state without cloning the process.
			// Keep the internal compiler context's process private as well.
			child.proc = c.proc.NewViewBindingProcess(ctx)
			previousCleanup := cleanup
			cleanup = func() { previousCleanup(); child.proc.Free() }
		}
		if child.proc != nil {
			child.proc.GetSessionInfo().CompilerContext = child
		}
		child.viewSnapshot = isolated.GetSnapshot()
		child.viewSubscription = isolated.GetQueryingSubscription()
		return child, cleanup, nil
	}
	if c.proc != nil {
		child.proc = c.proc.NewViewBindingProcess(ctx)
		child.proc.GetSessionInfo().CompilerContext = child
		return child, child.proc.Free, nil
	}
	return child, func() {}, nil
}

func (c *compilerContext) GetLowerCaseTableNames() int64 {
	return c.lower
}

func (c *compilerContext) GetViews() []string {
	return c.viewViews
}

func (c *compilerContext) SetViews(views []string) { c.viewViews = views }

func (c *compilerContext) GetSnapshot() *plan.Snapshot {
	return c.viewSnapshot
}

func (c *compilerContext) SetSnapshot(snapshot *plan.Snapshot) {
	c.viewSnapshot = snapshot
	if c.viewDelegate != nil {
		c.viewDelegate.SetSnapshot(snapshot)
	}
}

func (c *compilerContext) InitExecuteStmtParam(execPlan *planpb.Execute) (*planpb.Plan, tree.Statement, error) {
	//TODO implement me
	panic("implement me")
}

func (c *compilerContext) CheckSubscriptionValid(subName, accName string, pubName string) error {
	delegate, err := c.sessionCompilerContext()
	if err != nil {
		return err
	}
	return delegate.CheckSubscriptionValid(subName, accName, pubName)
}

func (c *compilerContext) ResolveSubscriptionTableById(tableId uint64, pubmeta *plan.SubscriptionMeta) (*plan.ObjectRef, *plan.TableDef, error) {
	if delegate := c.sessionCompilerContextValue(); delegate != nil {
		return delegate.ResolveSubscriptionTableById(tableId, pubmeta)
	}
	// Metadata scans from an internal executor have no frontend session. The
	// caller binds this isolated child to the publisher account before lookup.
	return c.ResolveById(tableId, c.GetSnapshot())
}

func (c *compilerContext) IsPublishing(dbName string) (bool, error) {
	delegate, err := c.sessionCompilerContext()
	if err != nil {
		return false, err
	}
	return delegate.IsPublishing(dbName)
}

func (c *compilerContext) BuildTableDefByMoColumns(dbName, table string) (*plan.TableDef, error) {
	_, tableDef, err := c.Resolve(dbName, table, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(c.GetContext(), dbName, table)
	}
	return tableDef, nil
}

func (c *compilerContext) ResolveSnapshotWithSnapshotName(snapshotName string) (*plan.Snapshot, error) {
	delegate, err := c.sessionCompilerContext()
	if err != nil {
		return nil, err
	}
	return delegate.ResolveSnapshotWithSnapshotName(snapshotName)
}

func (c *compilerContext) CheckTimeStampValid(ts int64) (bool, error) {
	delegate, err := c.sessionCompilerContext()
	if err != nil {
		return false, err
	}
	return delegate.CheckTimeStampValid(ts)
}

func (c *compilerContext) BindPublishedView(obj *plan.ObjectRef, def *plan.TableDef, snapshot *plan.Snapshot, lower int64, inherited *plan.SubscriptionMeta) (*plan.SubscriptionMeta, plan.PublishedViewSource, error) {
	delegate, err := c.sessionCompilerContext()
	if err != nil {
		return nil, nil, err
	}
	return plan.BindPublishedView(delegate, obj, def, snapshot, lower, inherited)
}

func (c *compilerContext) SetQueryingSubscription(meta *plan.SubscriptionMeta) {
	if c.viewChild {
		c.viewSubscription = meta
		if c.viewDelegate != nil {
			c.viewDelegate.SetQueryingSubscription(meta)
		}
		return
	}
	if delegate := c.sessionCompilerContextValue(); delegate != nil {
		delegate.SetQueryingSubscription(meta)
	}
}

func (c *compilerContext) GetQueryingSubscription() *plan.SubscriptionMeta {
	if c.viewChild {
		if c.viewDelegate != nil {
			return c.viewDelegate.GetQueryingSubscription()
		}
		return c.viewSubscription
	}
	if delegate := c.sessionCompilerContextValue(); delegate != nil {
		return delegate.GetQueryingSubscription()
	}
	return nil
}

func (c *compilerContext) ResolveUdf(name string, args []*plan.Expr) (*function.Udf, error) {
	if c.viewChild {
		return c.ResolveViewUdf(name, args, c.DefaultDatabase())
	}
	if c.indexRelationPolicy != nil {
		return c.ResolveViewUdf(name, args, c.DefaultDatabase())
	}
	panic("not supported in internal sql executor")
}

func (c *compilerContext) IndexMaintenanceRestricted() bool { return c.indexRelationPolicy != nil }

// IsUda and ResolveUda forward the aggregates of a view's delegate. The
// internal executor resolves no other routine by name.
func (c *compilerContext) IsUda(name, database string) (bool, error) {
	if r, ok := c.viewDelegate.(plan.UdaResolver); ok {
		return r.IsUda(name, database)
	}
	return false, nil
}

func (c *compilerContext) ResolveUda(name string, args []*plan.Expr, database string) (*function.Udf, error) {
	if r, ok := c.viewDelegate.(plan.UdaResolver); ok {
		return r.ResolveUda(name, args, database)
	}
	return nil, moerr.NewNotSupportedf(c.GetContext(), "function or operator '%s'", name)
}

func (c *compilerContext) ResolveViewUdf(name string, args []*plan.Expr, database string) (*function.Udf, error) {
	if c.viewDelegate != nil {
		if resolver, ok := c.viewDelegate.(plan.ViewUdfResolver); ok {
			return resolver.ResolveViewUdf(name, args, database)
		}
		return c.viewDelegate.ResolveUdf(name, args)
	}
	if (!c.viewChild && c.indexRelationPolicy == nil) || c.proc == nil {
		return nil, moerr.NewNotSupported(c.GetContext(), "View UDF resolution requires an isolated compiler context")
	}
	if err := c.GetContext().Err(); err != nil {
		return nil, err
	}
	sp := sqlexec.NewSqlProcess(c.proc)
	sp.DatabaseOverride = catalog.MO_CATALOG
	sp.ApplyScanSnapshot(c.GetSnapshot())
	if sub := c.GetQueryingSubscription(); sub != nil {
		sp.WithExecutionIdentity(uint32(sub.AccountId), catalog.MO_CATALOG)
	}
	query := fmt.Sprintf("select args, body, language, rettype, db, cast(modified_time as varchar(64)), sql_mode, function_id "+
		"from mo_catalog.mo_user_defined_function where name = %s and db = %s",
		sqlquote.String(name), sqlquote.String(database))
	result, err := sqlexec.RunSql(sp, query)
	if err != nil {
		return nil, err
	}
	defer result.Close()
	from := make([]types.Type, len(args))
	for i, arg := range args {
		from[i] = types.Type{Oid: types.T(arg.Typ.Id), Width: arg.Typ.Width, Scale: arg.Typ.Scale}
	}
	var best *function.Udf
	var bestID int64
	bestCost := int(^uint(0) >> 1)
	matches := 0
	var decodeErr error
	result.ReadRows(func(n int, cols []*vector.Vector) bool {
		for i := 0; i < n; i++ {
			udf := &function.Udf{
				Language: cols[2].GetStringAt(i),
				RetType:  cols[3].GetStringAt(i), Db: cols[4].GetStringAt(i),
				ModifiedTime: strings.NewReplacer(" ", "_", ":", "-").Replace(cols[5].GetStringAt(i)),
			}
			if decodeErr = udf.SetCatalogBody(cols[1].GetStringAt(i)); decodeErr != nil {
				return false
			}
			mode := cols[6].GetStringAt(i)
			udf.SQLMode = &mode
			if decodeErr = json.Unmarshal([]byte(types.DecodeJson(cols[0].GetBytesAt(i)).String()), &udf.Args); decodeErr != nil {
				return false
			}
			if len(udf.Args) != len(from) {
				continue
			}
			to := make([]types.T, len(from))
			for j, arg := range udf.Args {
				if from[j].IsDecimal() && arg.Type == "decimal" {
					to[j] = from[j].Oid
				} else {
					to[j] = function.UdfTypeID(arg.Type)
				}
			}
			if ok, cost := function.UdfArgTypeMatch(from, to); ok {
				if cost < bestCost {
					best, bestCost, matches = udf, cost, 1
					bestID = int64(vector.GetFixedAtNoTypeCheck[int32](cols[7], i))
					best.ArgsType = function.UdfArgTypeCast(from, to)
				} else if cost == bestCost {
					matches++
				}
			}
		}
		return true
	})
	if decodeErr != nil {
		return nil, decodeErr
	}
	if matches > 1 {
		return nil, moerr.NewInvalidInputf(c.GetContext(), "call to %s is ambiguous", name)
	}
	if best == nil {
		return nil, moerr.NewNotSupportedf(c.GetContext(), "function or operator '%s'", name)
	}
	if plan.IsTableUdfRetType(best.RetType) {
		// Only table functions read return_descriptor, which tenants that
		// predate the revision catalog lack.
		descriptor, err := sqlexec.RunSql(sp, fmt.Sprintf(
			"select return_descriptor from mo_catalog.mo_user_defined_function where function_id = %d", bestID))
		if err != nil {
			return nil, err
		}
		defer descriptor.Close()
		descriptor.ReadRows(func(n int, cols []*vector.Vector) bool {
			if n > 0 {
				best.ReturnDescriptor = cols[0].GetStringAt(0)
			}
			return false
		})
	}
	return best, nil
}

func (c *compilerContext) ResolveAccountIds(accountNames []string) ([]uint32, error) {
	panic("not supported in internal sql executor")
}

func (c *compilerContext) Stats(obj *plan.ObjectRef, snapshot *plan.Snapshot) (*pb.StatsInfo, error) {
	return c.statsWithTableDefVersion(obj, snapshot, nil)
}

func (c *compilerContext) StatsWithTableDef(
	obj *plan.ObjectRef,
	tableDef *plan.TableDef,
	snapshot *plan.Snapshot,
) (*pb.StatsInfo, error) {
	if tableDef == nil {
		return c.statsWithTableDefVersion(obj, snapshot, nil)
	}
	version := tableDef.Version
	return c.statsWithTableDefVersion(obj, snapshot, &version)
}

func (c *compilerContext) statsWithTableDefVersion(
	obj *plan.ObjectRef,
	snapshot *plan.Snapshot,
	tableDefVersion *uint32,
) (*pb.StatsInfo, error) {
	stats := statistic.StatsInfoFromContext(c.GetContext())
	start := time.Now()
	defer func() {
		stats.AddBuildPlanStatsConsumption(time.Since(start))
	}()

	tableID := uint64(obj.Obj)
	cachedVersion, versioned := c.statsCacheVersions[tableID]
	if (tableDefVersion == nil && versioned) ||
		(tableDefVersion != nil && (!versioned || cachedVersion != *tableDefVersion)) {
		c.GetStatsCache().Delete(tableID)
		delete(c.statsCacheVersions, tableID)
	}

	// Fast path: return a recent real observation. An explicit table-wide scan
	// can observe committed rows before the first object is flushed.
	if w := c.GetStatsCache().Get(tableID); w.Exists() {
		if time.Now().Unix()-w.GetLastVisit() < 3 {
			s := w.GetStats()
			if plan.StatsCacheEligible(c.proc, snapshot) && plan.StatsInfoUsableForCache(s) {
				return s, nil
			}
			// Stats is nil or empty, need to re-check
		}
	}

	// Slow path: do heavy work
	result, err := c.doStatsHeavyWork(obj, snapshot, tableID)
	if err != nil {
		return nil, err
	}

	// NDV/range consumers read the table-ID wrapper during this planning pass.
	// Keep snapshot maps there without permitting a later ordinary fast hit;
	// return the completed observation itself so named empty remains usable.
	cachedResult := result
	if plan.IsSnapshotValid(snapshot) && result != nil {
		copy := *result
		copy.TableName = ""
		cachedResult = &copy
	}
	if c.GetStatsCache().SetAndReportReset(tableID, cachedResult) {
		clear(c.statsCacheVersions)
	}
	if tableDefVersion != nil {
		if c.statsCacheVersions == nil {
			c.statsCacheVersions = make(map[uint64]uint32)
		}
		c.statsCacheVersions[tableID] = *tableDefVersion
	}

	return result, nil
}

func (c *compilerContext) doStatsHeavyWork(obj *plan.ObjectRef, snapshot *plan.Snapshot, tableID uint64) (*pb.StatsInfo, error) {
	dbName := obj.GetSchemaName()
	tableName := obj.GetObjName()

	dbName, err := c.ensureDatabaseIsNotEmpty(dbName)
	if err != nil {
		return nil, err
	}
	ctx, table, err := c.getRelation(dbName, tableName, snapshot)
	if err != nil {
		return nil, err
	}
	if table == nil {
		return nil, moerr.NewNoSuchTable(ctx, dbName, tableName)
	}

	// Call table.Stats() to get new data
	newCtx := perfcounter.AttachCalcTableStatsKey(ctx)
	stats, err := table.Stats(newCtx, true)
	if err != nil {
		return nil, err
	}
	if plan.StatsInfoUsable(stats) {
		return stats, nil
	}
	// Return nil for empty table, calcScanStats will use DefaultStats()
	return nil, nil
}

func (c *compilerContext) GetStatsCache() *plan.StatsCache {
	if c.statsCache == nil {
		c.statsCache = plan.NewStatsCache()
	}
	return c.statsCache
}

func (c *compilerContext) GetSubscriptionMeta(dbName string, snapshot *plan.Snapshot) (*plan.SubscriptionMeta, error) {
	delegate := c.sessionCompilerContextValue()
	if delegate == nil {
		// Most internal executor queries are unrelated to subscriptions and do
		// not originate from a frontend session. Preserve their historical
		// non-subscription result; CTAS has the session delegate installed and
		// therefore takes the branch below.
		return nil, nil
	}
	return delegate.GetSubscriptionMeta(dbName, snapshot)
}

// Internal CTAS population has the original statement's compiler delegate and
// rebinds the source in that same data transaction and authorization epoch.
func (c *compilerContext) ResolveQueryPublicationSource(
	meta *plan.SubscriptionMeta, name string, snapshot *plan.Snapshot,
) (*plan.ObjectRef, *plan.TableDef, error) {
	resolver, ok := c.sessionCompilerContextValue().(interface {
		ResolveQueryPublicationSource(*plan.SubscriptionMeta, string, *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error)
	})
	if !ok {
		return nil, nil, moerr.NewNotSupported(c.GetContext(), "query publication source resolution without a frontend statement")
	}
	return resolver.ResolveQueryPublicationSource(meta, name, snapshot)
}

func (c *compilerContext) sessionCompilerContext() (plan.CompilerContext, error) {
	errCtx := c.ctx
	if errCtx == nil {
		errCtx = context.Background()
	}
	if delegate := c.sessionCompilerContextValue(); delegate != nil {
		return delegate, nil
	}
	return nil, moerr.NewInternalError(errCtx,
		"session compiler context is unavailable in internal sql executor")
}

func (c *compilerContext) sessionCompilerContextValue() plan.CompilerContext {
	if c.viewChild {
		return c.viewDelegate
	}
	if delegate := getInternalExecutorCompilerContext(c.ctx); delegate != nil && delegate != c {
		return delegate
	}
	if c.proc == nil || c.proc.GetSessionInfo().SqlHelper == nil {
		return nil
	}
	delegate, ok := c.proc.GetSessionInfo().SqlHelper.GetCompilerContext().(plan.CompilerContext)
	if !ok || delegate == nil || delegate == c {
		return nil
	}
	return delegate
}

func (c *compilerContext) GetProcess() *process.Process {
	return c.proc
}

// GetQueryResultMeta resolves saved-result metadata for result_scan plans.
// The stored metadata is account-scoped (frontend.BuildQueryResultMetaPath),
// and access is authorized separately by re-checking the saved source AST/plan
// against the CURRENT calling role (frontend checkResultQueryPrivilege); the
// delegate below carries the calling session's compiler identity and imposes
// no producer-session ownership on the saved result. The internal executor has
// no account/session identity of its own, so it consults the calling frontend
// session's compiler context, which CTAS populate installs via
// attachInternalExecutorCompilerContext. Without such a delegate nothing can
// be resolved here: return a clean typed error instead of panicking.
func (c *compilerContext) GetQueryResultMeta(uuid string) ([]*plan.ColDef, string, error) {
	if delegate := c.sessionCompilerContextValue(); delegate != nil {
		return delegate.GetQueryResultMeta(uuid)
	}
	errCtx := c.ctx
	if errCtx == nil {
		errCtx = context.Background()
	}
	return nil, "", moerr.NewInternalError(errCtx,
		"query result metadata requires a session compiler context in internal sql executor")
}

func (c *compilerContext) DatabaseExists(name string, snapshot *plan.Snapshot) bool {
	ctx := c.GetContext()
	txnOpt := c.proc.GetTxnOperator()

	if plan.IsSnapshotValid(snapshot) && snapshot.TS.Less(c.proc.GetTxnOperator().Txn().SnapshotTS) {
		txnOpt = c.proc.GetTxnOperator().CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			ctx = context.WithValue(ctx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	_, err := c.engine.Database(
		ctx,
		name,
		txnOpt,
	)
	return err == nil
}

func (c *compilerContext) GetDatabaseId(dbName string, snapshot *plan.Snapshot) (uint64, error) {
	ctx := c.GetContext()
	txnOpt := c.proc.GetTxnOperator()

	if plan.IsSnapshotValid(snapshot) && snapshot.TS.Less(c.proc.GetTxnOperator().Txn().SnapshotTS) {
		txnOpt = c.proc.GetTxnOperator().CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			ctx = context.WithValue(ctx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	database, err := c.engine.Database(ctx, dbName, txnOpt)

	if err != nil {
		return 0, err
	}
	databaseId, err := strconv.ParseUint(database.GetDatabaseId(ctx), 10, 64)
	if err != nil {
		return 0, moerr.NewInternalErrorf(ctx, "The databaseid of '%s' is not a valid number", dbName)
	}
	return databaseId, nil
}

func (c *compilerContext) GetConfig(varName, dbName, tblName string) (string, error) {
	switch varName {
	// For scenarios that are background SQL, use the default configuration to avoid triggering background SQL again.
	case "unique_check_on_autoincr":
		return "Check", nil
	default:
		return "", moerr.NewInternalErrorf(c.GetContext(), "The variable '%s' is not a valid database level variable", varName)
	}
}

func (c *compilerContext) DefaultDatabase() string {
	if c.lower == 0 {
		return c.defaultDB
	}
	return strings.ToLower(c.defaultDB)
}

func (c *compilerContext) GetRootSql() string {
	return c.sql
}

func (c *compilerContext) SetRootSql(sql string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sql = sql
}

func (c *compilerContext) GetUserName() string {
	return "root"
}

func (c *compilerContext) GetAccountId() (uint32, error) {
	return defines.GetAccountId(c.GetContext())
}

func (c *compilerContext) GetAccountName() string {
	return "sys"
}
func (c *compilerContext) GetContext() context.Context {
	if c.viewChild {
		return c.ctx
	}
	return c.proc.GetTopContext()
}

func (c *compilerContext) SetContext(ctx context.Context) {
	if c.viewChild {
		c.ctx = ctx
		if c.proc != nil {
			c.proc.ReplaceTopCtx(ctx)
			c.proc.Ctx = ctx
		}
		if c.viewDelegate != nil {
			c.viewDelegate.SetContext(ctx)
		}
		return
	}
	c.proc.ReplaceTopCtx(ctx)
}

func (c *compilerContext) ResolveById(tableId uint64, snapshot *plan.Snapshot) (objRef *plan.ObjectRef, tableDef *plan.TableDef, err error) {
	ctx := c.GetContext()
	txnOpt := c.proc.GetTxnOperator()

	if plan.IsSnapshotValid(snapshot) && snapshot.TS.Less(c.proc.GetTxnOperator().Txn().SnapshotTS) {
		txnOpt = c.proc.GetTxnOperator().CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			ctx = context.WithValue(ctx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	dbName, tableName, e := c.engine.GetNameById(ctx, txnOpt, tableId)
	if e != nil {
		return nil, nil, e
	}
	if dbName == "" || tableName == "" {
		return nil, nil, nil
	}
	return c.Resolve(dbName, tableName, snapshot, nil)
}

func (c *compilerContext) ResolveIndexTableByRef(ref *plan.ObjectRef, tblName string, snapshot *plan.Snapshot, borrowOutput *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	if delegate := c.resolveDelegate(); delegate != nil {
		return delegate.ResolveIndexTableByRef(ref, tblName, snapshot, nil)
	}
	obj, def, err := c.resolve(plan.DbNameOfObjRef(ref), tblName, snapshot, true)
	if obj != nil && ref.NotLockMeta {
		obj.NotLockMeta = true
	}
	return obj, def, err
}

func (c *compilerContext) resolveDelegate() plan.CompilerContext {
	if c.viewChild {
		return c.viewDelegate
	}
	if delegate := getInternalExecutorCompilerContext(c.ctx); delegate != nil && delegate != c {
		return delegate
	}
	return nil
}

func (c *compilerContext) Resolve(dbName string, tableName string, snapshot *plan.Snapshot, borrowOutput *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	if err := c.checkIndexRelationName(tableName); err != nil {
		return nil, nil, err
	}
	obj, def, err := c.resolve(dbName, tableName, snapshot, true)
	return c.checkIndexRelationDefinition(tableName, obj, def, err)
}

func (c *compilerContext) ResolveWithoutTemporaryAlias(dbName string, tableName string, snapshot *plan.Snapshot, borrowOutput *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	if err := c.checkIndexRelationName(tableName); err != nil {
		return nil, nil, err
	}
	obj, def, err := c.resolve(dbName, tableName, snapshot, false)
	return c.checkIndexRelationDefinition(tableName, obj, def, err)
}

func (c *compilerContext) checkIndexRelationName(name string) error {
	if c.indexRelationPolicy == nil || c.indexRelationPolicy.CallerMayAccess {
		return nil
	}
	proc := &process.Process{Ctx: process.WithUserIndexRelationAccess(c.GetContext()), Base: &process.BaseProcess{}}
	return process.CheckIndexRelationAccess(proc, name, "", 0)
}

func (c *compilerContext) checkIndexRelationDefinition(name string, obj *plan.ObjectRef, def *plan.TableDef, err error) (*plan.ObjectRef, *plan.TableDef, error) {
	if err != nil || c.indexRelationPolicy == nil || c.indexRelationPolicy.CallerMayAccess || (obj == nil && def == nil) {
		return obj, def, err
	}
	proc := &process.Process{Ctx: process.WithUserIndexRelationAccess(c.GetContext()), Base: &process.BaseProcess{}}
	if err := process.CheckIndexRelationDefinitionAccess(proc, name, def); err != nil {
		return nil, nil, err
	}
	if def != nil && def.Name != name {
		if err := process.CheckIndexRelationDefinitionAccess(proc, def.Name, def); err != nil {
			return nil, nil, err
		}
	}
	return obj, def, nil
}

func (c *compilerContext) ResolveTemporaryTable(dbName, tableName string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	if delegate := c.resolveDelegate(); delegate != nil {
		var obj *plan.ObjectRef
		var def *plan.TableDef
		var err error
		if resolver, ok := delegate.(interface {
			ResolveTemporaryTable(string, string, *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error)
		}); ok {
			obj, def, err = resolver.ResolveTemporaryTable(dbName, tableName, snapshot)
		} else {
			obj, def, err = delegate.Resolve(dbName, tableName, snapshot, nil)
		}
		// A temporary namespace miss is not an attempted relation access.
		if err != nil || (obj == nil && def == nil) {
			return obj, def, err
		}
		if err := c.checkIndexRelationName(tableName); err != nil {
			return nil, nil, err
		}
		return c.checkIndexRelationDefinition(tableName, obj, def, nil)
	}
	if c.proc != nil {
		if ses := c.proc.GetSession(); ses != nil {
			if dbName == "" {
				dbName = c.DefaultDatabase()
			}
			if _, ok := ses.GetTempTable(dbName, tableName); !ok {
				if owner, ok := ses.(process.TemporaryTableDDL); !ok || !owner.OwnsTemporaryTable(dbName, tableName) {
					return nil, nil, nil
				}
			}
		}
	}
	return c.Resolve(dbName, tableName, snapshot, nil)
}

func (c *compilerContext) resolve(dbName string, tableName string, snapshot *plan.Snapshot, resolveTemporaryAlias bool) (*plan.ObjectRef, *plan.TableDef, error) {
	// CTAS follow-up compilation carries the original frontend compiler
	// context. Delegate relation resolution as one operation so subscription,
	// snapshot, tenant, and physical-account mapping cannot diverge between
	// GetSubscriptionMeta and the actual catalog lookup.
	if delegate := c.resolveDelegate(); delegate != nil {
		if defines.IsPersistentViewBinding(c.GetContext()) && !defines.IsPersistentViewBinding(delegate.GetContext()) {
			// The delegate owns the catalog domain, but this binder owns whether
			// a name occurs inside persisted SQL. Do not use its DDL-only lookup.
			previous := delegate.GetContext()
			delegate.SetContext(defines.WithPersistentViewBinding(previous))
			defer delegate.SetContext(previous)
		}
		if !resolveTemporaryAlias {
			return delegate.ResolveWithoutTemporaryAlias(dbName, tableName, snapshot, nil)
		}
		return delegate.Resolve(dbName, tableName, snapshot, nil)
	}
	// In order to be compatible with various GUI clients and BI tools, lower case db and table name if it's a mysql system table
	if slices.Contains(mysql.CaseInsensitiveDbs, strings.ToLower(dbName)) {
		dbName = strings.ToLower(dbName)
		tableName = strings.ToLower(tableName)
	}

	dbName, err := c.ensureDatabaseIsNotEmpty(dbName)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoDB) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	// Resolve temporary table alias in current session for internal SQL execution.
	// This keeps CTAS follow-up INSERT in the same transaction workable for temp tables.
	isTmpTable := false
	if ses := c.proc.GetSession(); ses != nil && resolveTemporaryAlias && !defines.IsPersistentViewBinding(c.GetContext()) {
		if realName, ok := ses.GetTempTable(dbName, tableName); ok {
			tableName = realName
			isTmpTable = true
		}
	}

	ctx, table, err := c.getRelation(dbName, tableName, snapshot)
	if err != nil {
		return nil, nil, err
	}
	if table == nil {
		return nil, nil, nil
	}

	tableDef := plan.CloneTableDefForPlan(table.GetTableDef(ctx), true)
	if tableDef.DbName == "" {
		tableDef.DbName = dbName
	}
	if err := plan.RecoverLegacyTinyText(ctx, tableDef, func(
		_ context.Context,
		sourceDB string,
		sourceTable string,
	) (*plan.TableDef, error) {
		if sourceDB == "" {
			sourceDB = dbName
		}
		sourceCtx, sourceRelation, err := c.getRelation(sourceDB, sourceTable, snapshot)
		if err != nil || sourceRelation == nil {
			return nil, err
		}
		sourceDef := plan.CloneTableDefForPlan(sourceRelation.GetTableDef(sourceCtx), true)
		if sourceDef.DbName == "" {
			sourceDef.DbName = sourceDB
		}
		return sourceDef, nil
	}); err != nil {
		return nil, nil, err
	}
	if err := plan.MigrateLegacyFloatStringTableDef(c, tableDef); err != nil {
		return nil, nil, err
	}
	if err := plan.MigrateLegacyCatalogTableDef(ctx, c.proc, tableDef); err != nil {
		return nil, nil, err
	}
	ownedTemporary := false
	if owner, ok := c.proc.GetSession().(process.TemporaryTableDDL); ok {
		ownedTemporary = owner.OwnsTemporaryTable(dbName, tableName)
	}
	var extraInfo *api.SchemaExtra
	if tableDef.TableType == catalog.SystemOrdinaryRel && defines.IsTempTableName(tableName) {
		extraInfo = table.GetExtraInfo()
	}
	if !plan.TemporaryTableAccessAllowed(c.GetContext(), c.proc.GetSession(), dbName, tableName, tableDef, extraInfo, isTmpTable) {
		return nil, nil, nil
	}
	if isTmpTable || ownedTemporary || tableDef.IsTemporary {
		tableDef.IsTemporary = true
		tableDef.Name = tableName
	}
	tableID := int64(table.GetTableID(ctx))
	obj := &plan.ObjectRef{
		SchemaName:  dbName,
		ObjName:     tableName,
		Obj:         tableID,
		NotLockMeta: ownedTemporary,
	}
	return obj, tableDef, nil
}

func (c *compilerContext) ResolveVariable(varName string, isSystemVar bool, isGlobalVar bool) (interface{}, error) {
	// CTAS follow-up compilation replays the user's own statement and carries
	// the original frontend compiler context. A variable that shaped the plan
	// of that statement must shape the replay identically, for the same reason
	// Resolve delegates: the two compilations cannot be allowed to diverge.
	// Variables read as values are already folded in before the replay; the
	// ones that reach here decide how the query compiles, so answering nil
	// silently compiles the replay under different rules than the statement
	// the user ran.
	//
	// Replay may carry the original frontend context; other internal SQL can
	// carry a partial session resolver on its process (e.g. ALTER TABLE).
	// Prefer the former, then forward explicit precision, DOP and FK-check settings.
	// ALTER COPY population must inherit the outer statement's FK-check mode;
	// defaulting it to nil silently re-enables checks during the internal INSERT.
	if delegate := c.resolveDelegate(); delegate != nil {
		return delegate.ResolveVariable(varName, isSystemVar, isGlobalVar)
	}
	if isSystemVar && !isGlobalVar && c.proc != nil &&
		(strings.EqualFold(varName, "div_precision_increment") ||
			strings.EqualFold(varName, "max_dop") ||
			strings.EqualFold(varName, "foreign_key_checks") ||
			strings.EqualFold(varName, "mo_pk_check_by_cn")) {
		if resolve := c.proc.GetResolveVariableFunc(); resolve != nil {
			return resolve(varName, isSystemVar, isGlobalVar)
		}
	}
	return nil, nil
}

func (c *compilerContext) ResolveVariableType(varName string, isSystemVar, isGlobalVar bool) (plan.Type, error) {
	if delegate := getInternalExecutorCompilerContext(c.ctx); delegate != nil && delegate != c {
		if resolver, ok := delegate.(plan.UserVariableTypeResolver); ok {
			return resolver.ResolveVariableType(varName, isSystemVar, isGlobalVar)
		}
	}
	return plan.Type{}, nil
}

func (c *compilerContext) ResolveVariableRegexpStringResult(varName string) (bool, error) {
	if delegate := getInternalExecutorCompilerContext(c.ctx); delegate != nil && delegate != c {
		if resolver, ok := delegate.(plan.UserVariableRegexpCastResolver); ok {
			return resolver.ResolveVariableRegexpStringResult(varName)
		}
	}
	return false, nil
}

func (c *compilerContext) SetBuildingAlterView(yesOrNo bool, dbName, viewName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buildAlterView = yesOrNo
	c.dbOfView = dbName
	c.nameOfView = viewName
}

func (c *compilerContext) GetBuildingAlterView() (bool, string, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buildAlterView, c.dbOfView, c.nameOfView
}

func (c *compilerContext) ensureDatabaseIsNotEmpty(dbName string) (string, error) {
	if len(dbName) == 0 {
		dbName = c.DefaultDatabase()
	}
	if len(dbName) == 0 {
		return "", moerr.NewNoDB(c.GetContext())
	}
	return dbName, nil
}

func (c *compilerContext) getRelation(
	dbName string,
	tableName string,
	snapshot *plan.Snapshot,
) (context.Context, engine.Relation, error) {
	dbName, err := c.ensureDatabaseIsNotEmpty(dbName)
	if err != nil {
		return nil, nil, err
	}

	ctx := c.GetContext()
	txnOpt := c.proc.GetTxnOperator()

	if plan.IsSnapshotValid(snapshot) && snapshot.TS.Less(c.proc.GetTxnOperator().Txn().SnapshotTS) {
		txnOpt = c.proc.GetTxnOperator().CloneSnapshotOp(*snapshot.TS)

		if snapshot.Tenant != nil {
			ctx = context.WithValue(ctx, defines.TenantIDKey{}, snapshot.Tenant.TenantID)
		}
	}

	db, err := c.engine.Database(ctx, dbName, txnOpt)
	if err != nil {
		// A database that is not visible at this transaction's snapshot is
		// indistinguishable from a missing database for name resolution. Let
		// callers such as DROP TABLE IF EXISTS build their normal no-op plan.
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return ctx, nil, nil
		}
		return nil, nil, err
	}

	table, err := db.Relation(ctx, tableName, nil)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	return ctx, table, nil
}

// BorrowedTableStillCurrent declines native borrowing for internal SQL compilation.
func (*compilerContext) BorrowedTableStillCurrent(*process.Process, *plan.BorrowedTable) bool {
	return false
}
