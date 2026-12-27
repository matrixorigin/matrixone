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
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

type sqlExecutor struct {
	addr        string
	eng         engine.Engine
	mp          *mpool.MPool
	txnClient   client.TxnClient
	fs          fileservice.FileService
	ls          lockservice.LockService
	qc          qclient.QueryClient
	hakeeper    logservice.CNHAKeeperClient
	us          udf.Service
	buf         *buffer.Buffer
	taskservice taskservice.TaskService
}

func ensureExecutorContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func newInternalStatementContext(parent context.Context) context.Context {
	return statistic.ContextWithStatsInfo(
		ensureExecutorContext(parent),
		statistic.NewStatsInfo())
}

func markInternalJSONMergeWarningContext(ctx context.Context) context.Context {
	return plan.WithJSONMergeWarningOrigin(
		ctx,
		plan.JSONMergeWarningInternalReprepare,
	)
}

// attachInheritedSchema pairs the reconstructed AST with the catalog's bindings.
func attachInheritedSchema(ctx context.Context, stmts []tree.Statement, opts executor.StatementOption) error {
	tableDefault := opts.InheritedTableDefault()
	domains, defaults := opts.InheritedEnumSetTypes(), opts.InheritedDefaults()
	checks, generated := opts.InheritedChecks(), opts.InheritedGenerated()
	legacyBinaryPrefix := opts.InheritedLegacyBinaryPrefixIndexes()
	rawUnique := opts.InheritedRawUniqueIndexes()
	if tableDefault != nil || len(domains) > 0 || len(defaults) > 0 || len(checks) > 0 || len(generated) > 0 || len(legacyBinaryPrefix) > 0 || len(rawUnique) > 0 {
		if len(stmts) != 1 {
			return moerr.NewInternalError(ctx, "inherited schema definitions require one CREATE TABLE")
		}
		create, ok := stmts[0].(*tree.CreateTable)
		if !ok {
			return moerr.NewInternalError(ctx, "inherited schema definitions require CREATE TABLE")
		}
		create.InheritedTableDefault = tableDefault
		create.InheritedEnumSetTypes = domains
		create.InheritedDefaults = defaults
		create.InheritedChecks = checks
		create.InheritedGenerated = generated
		create.InheritedLegacyBinaryPrefixIndexes = legacyBinaryPrefix
		create.InheritedRawUniqueIndexes = rawUnique
	}
	return nil
}

func markIndexBackfillSource(ctx context.Context, stmts []tree.Statement, tableID uint64) error {
	if tableID == 0 {
		return nil
	}
	if len(stmts) != 1 {
		return moerr.NewInternalError(ctx, "index backfill requires one SELECT or INSERT SELECT")
	}
	var selectStmt *tree.Select
	switch stmt := stmts[0].(type) {
	case *tree.Insert:
		selectStmt = stmt.Rows
	case *tree.Select:
		selectStmt = stmt
	}
	if selectStmt != nil {
		if clause, ok := selectStmt.Select.(*tree.SelectClause); ok {
			clause.InternalIndexBackfillSourceID = tableID
			return nil
		}
	}
	return moerr.NewInternalError(ctx, "index backfill requires a SELECT clause")
}

// NewSQLExecutor returns a internal used sql service. It can execute sql in current CN.
func NewSQLExecutor(
	addr string,
	eng engine.Engine,
	mp *mpool.MPool,
	txnClient client.TxnClient,
	fs fileservice.FileService,
	qc qclient.QueryClient,
	hakeeper logservice.CNHAKeeperClient,
	us udf.Service,
	taskService taskservice.TaskService,
) executor.SQLExecutor {
	v, ok := runtime.ServiceRuntime(qc.ServiceID()).GetGlobalVariables(runtime.LockService)
	if !ok {
		panic("missing lock service")
	}
	return &sqlExecutor{
		addr:        addr,
		eng:         eng,
		txnClient:   txnClient,
		fs:          fs,
		ls:          v.(lockservice.LockService),
		qc:          qc,
		hakeeper:    hakeeper,
		us:          us,
		mp:          mp,
		buf:         buffer.New(),
		taskservice: taskService,
	}
}

func (s *sqlExecutor) NewTxnOperator(ctx context.Context) client.TxnOperator {
	ctx = ensureExecutorContext(ctx)
	var opts executor.Options

	ctx, opts, err := s.adjustOptions(ctx, opts)
	if err != nil {
		return nil
	}
	if !opts.ExistsTxn() {
		if err := s.eng.New(ctx, opts.Txn()); err != nil {
			return nil
		}
	}
	opts.Txn().GetWorkspace().StartStatement()
	opts.Txn().GetWorkspace().IncrStatementID(ctx, false)
	return opts.Txn()
}

func (s *sqlExecutor) Exec(
	ctx context.Context,
	sql string,
	opts executor.Options,
) (executor.Result, error) {
	ctx = ensureExecutorContext(ctx)
	ctx = perfcounter.AttachTxnExecutorKey(ctx)

	var (
		res executor.Result
	)

	// use an outer txn to execute this sql and DO NOT
	// commit or rollback after this execution finished.
	if opts.ExistsTxn() && opts.KeepTxnAlive() {
		var (
			err  error
			exec *txnExecutor
		)

		if exec, err = newTxnExecutor(ctx, s, opts); err != nil {
			return res, err
		}

		return exec.Exec(sql, opts.StatementOption())
	} else {
		err := s.ExecTxn(
			ctx,
			func(exec executor.TxnExecutor) error {
				v, err := exec.Exec(sql, opts.StatementOption())
				res = v
				return err
			},
			opts.WithSQL(sql))
		if err != nil {
			res.Close()
			return executor.Result{}, err
		}
		return res, nil
	}
}

func (s *sqlExecutor) ExecTxn(
	ctx context.Context,
	execFunc func(executor.TxnExecutor) error,
	opts executor.Options,
) error {
	ctx = ensureExecutorContext(ctx)
	ctx = perfcounter.AttachTxnExecutorKey(ctx)
	exec, err := newTxnExecutor(ctx, s, opts)
	if err != nil {
		return err
	}
	err = execFunc(exec)
	if err != nil {
		logutil.Error("internal sql executor error",
			zap.Error(err),
			zap.String("sql", commonutil.Abbreviate(opts.SQL(), 500)),
			zap.String("txn", exec.Txn().Txn().DebugString()),
		)
		return exec.rollback(err)
	}
	if err = exec.commit(); err != nil {
		return err
	}
	return s.maybeWaitCommittedLogApplied(exec.ctx, exec.opts)
}

func (s *sqlExecutor) maybeWaitCommittedLogApplied(
	ctx context.Context,
	opts executor.Options,
) error {
	if opts.ExistsTxn() || !opts.WaitCommittedLogApplied() {
		return nil
	}
	ts := opts.Txn().Txn().CommitTS
	if ts.IsEmpty() {
		return nil
	}

	// The client bounds the wait and observes both caller and service cancellation.
	err := s.txnClient.SyncLatestCommitTS(ctx, ts)
	if err == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil && errors.Is(err, ctx.Err()) && !errors.Is(err, cause) {
		err = errors.Join(err, cause)
	}
	return &executor.CommitVisibilityError{CommitTS: ts, Err: err}
}

func (s *sqlExecutor) getCompileContext(
	ctx context.Context,
	proc *process.Process,
	db string,
	lower int64) *compilerContext {
	cc := &compilerContext{
		ctx:       ctx,
		defaultDB: db,
		engine:    s.eng,
		proc:      proc,
		lower:     lower,
	}
	return cc
}

func (s *sqlExecutor) adjustOptions(
	ctx context.Context,
	opts executor.Options,
) (context.Context, executor.Options, error) {
	ctx = ensureExecutorContext(ctx)
	if ctx.Value(defines.TenantIDKey{}) == nil {
		ctx = context.WithValue(
			ctx,
			defines.TenantIDKey{},
			uint32(0))
	}

	if opts.HasAccountID() {
		ctx = context.WithValue(
			ctx,
			defines.TenantIDKey{},
			opts.AccountID())
	}

	if !opts.HasExistsTxn() {
		txnOpts := opts.ExtraTxnOptions()
		txnOpts = append(txnOpts,
			client.WithTxnCreateBy(
				opts.AccountID(),
				"",
				"sql-executor",
				0),
			client.WithDisableTrace(!opts.EnableTrace()))
		txnOp, err := s.txnClient.New(
			ctx,
			opts.MinCommittedTS(),
			txnOpts...)
		if err != nil {
			return nil, executor.Options{}, err
		}
		opts = opts.SetupNewTxn(txnOp)
	}
	return ctx, opts, nil
}

type txnExecutor struct {
	s        *sqlExecutor
	ctx      context.Context
	opts     executor.Options
	database string
}

func newTxnExecutor(
	ctx context.Context,
	s *sqlExecutor,
	opts executor.Options,
) (*txnExecutor, error) {
	ctx = ensureExecutorContext(ctx)
	ctx = perfcounter.AttachTxnExecutorKey(ctx)
	ctx, opts, err := s.adjustOptions(ctx, opts)
	if err != nil {
		return nil, err
	}
	if !opts.ExistsTxn() {
		if err := s.eng.New(ctx, opts.Txn()); err != nil {
			return nil, err
		}
	}
	return &txnExecutor{s: s, ctx: ctx, opts: opts}, nil
}

func (exec *txnExecutor) Use(db string) {
	exec.database = db
}

func normalizeInternalPreparePlan(ctx plan.CompilerContext, pn *plan.Plan) error {
	if pn.GetQuery() != nil {
		// The caller supplied values for the original SQL. Preserve ordinal
		// gaps left by optimization instead of compacting surviving parameters.
		return plan.NormalizePrepareParamRefs(ctx.GetContext(), pn)
	}
	// Keep the existing DDL/DCL handling; NormalizePrepareParamRefs only
	// traverses query plans.
	_, _, err := plan.ResetPreparePlan(ctx, pn)
	return err
}

func (exec *txnExecutor) Exec(
	sql string,
	statementOption executor.StatementOption,
) (executor.Result, error) {
	parentCtx := exec.ctx
	exec.ctx = markInternalJSONMergeWarningContext(
		newInternalStatementContext(parentCtx))
	defer func() {
		// The fresh StatsInfo is statement-owned. Do not retain it in a
		// long-lived transaction executor or build an unbounded context chain.
		exec.ctx = parentCtx
	}()

	// NOTE: This code is to restore tenantID information in the Context when temporarily switching tenants
	// so that it can be restored to its original state after completing the task.
	var originCtx context.Context
	if statementOption.HasAccountID() {
		// save the current context
		originCtx = exec.ctx
		// switch tenantID
		exec.ctx = context.WithValue(exec.ctx, defines.TenantIDKey{}, statementOption.AccountID())
		if statementOption.HasUserID() {
			exec.ctx = context.WithValue(exec.ctx, defines.UserIDKey{}, statementOption.UserID())
		}
		if statementOption.HasRoleID() {
			exec.ctx = context.WithValue(exec.ctx, defines.RoleIDKey{}, statementOption.RoleID())
		}
		defer func() {
			// restore context at the end of the function
			exec.ctx = originCtx
		}()
	}
	//------------------------------------------------------------------------------------------------------------------
	if statementOption.IgnoreForeignKey() {
		exec.ctx = context.WithValue(exec.ctx,
			defines.IgnoreForeignKey{},
			true)
	}

	if v := statementOption.InternalInsertOptions(); v != nil && v.Purpose != executor.InternalInsertCTAS {
		exec.ctx = context.WithValue(exec.ctx,
			defines.InternalInsertOptionsKey{}, v)
	}

	// Keep historical behavior for internal SQL: bypass frontend privilege checks.
	// Some callers (e.g. CTAS follow-up SQL) opt in to real auth via context flag.
	if !needInternalExecutorPrivilegeCheck(exec.ctx) {
		exec.ctx = context.WithValue(
			exec.ctx,
			defines.InternalExecutorKey{},
			true,
		)
	}

	receiveAt := time.Now()
	lower := exec.opts.LowerCaseTableNames()
	if override := statementOption.LowerCaseTableNames(); override != nil {
		lower = *override
	}
	stmts, err := parsers.Parse(exec.ctx, dialect.MYSQL, sql, lower)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	if err != nil {
		return executor.Result{}, err
	}

	if err := attachInheritedSchema(exec.ctx, stmts, statementOption); err != nil {
		return executor.Result{}, err
	}
	if check := statementOption.CatalogCheck(); check != nil {
		if err := attachCatalogCheck(exec.ctx, stmts, check); err != nil {
			return executor.Result{}, err
		}
	}
	if err := markIndexBackfillSource(exec.ctx, stmts, statementOption.IndexBackfillSourceID()); err != nil {
		return executor.Result{}, err
	}

	if rewriteOption := getInternalExecutorRewriteOption(exec.ctx); rewriteOption != nil {
		// 内部 INSERT 规划前恢复外层 CTAS 已解析的有效规则。
		attachRewriteOptionToStatement(stmts[0], rewriteOption)
	}

	// TODO(volgariver6): we got a duplicate code logic in `func (cwft *TxnComputationWrapper) Compile`,
	// maybe we should fix it.
	txnOp := exec.opts.Txn()
	if txnOp != nil && !exec.opts.DisableIncrStatement() {
		txnOp.GetWorkspace().StartStatement()
		defer func() {
			txnOp.GetWorkspace().EndStatement()
		}()

		err := txnOp.GetWorkspace().IncrStatementID(exec.ctx, false)
		if err != nil {
			return executor.Result{}, err
		}
	}

	proc := process.NewTopProcess(
		exec.ctx,
		exec.s.mp,
		exec.s.txnClient,
		exec.opts.Txn(),
		exec.s.fs,
		exec.s.ls,
		exec.s.qc,
		exec.s.hakeeper,
		exec.s.us,
		nil,
		exec.s.taskservice,
	)
	// Attach original frontend session to support session-scoped metadata
	// (e.g. temporary-table alias mapping) in internal SQL compilation.
	proc.Session = getInternalExecutorSession(exec.ctx)
	if sessionID, ok := exec.ctx.Value(internalTemporaryTableSessionIDKey{}).(uuid.UUID); ok {
		// Nested temporary CREATEs use the owner's physical-name prefix.
		proc.Base.SessionInfo.SessionId = sessionID
	}
	if foundRows, ok := getInternalExecutorFoundRows(exec.ctx); ok {
		proc.SetFoundRows(foundRows)
	}
	// CTAS runs a user write on a fresh top process. Keep non-CTAS internal SQL
	// unclassified and preserve 4.2-dev CTAS division-by-zero behavior while
	// enforcing strict write policies for CTAS population.
	if v := statementOption.InternalInsertOptions(); v != nil && v.Purpose == executor.InternalInsertCTAS {
		if _, ok := stmts[0].(*tree.Insert); ok {
			proc.SetStmtProfile(&process.StmtProfile{})
			proc.GetStmtProfile().SetStatementRuntimeProfile("CreateTableAsSelect", "", false)
		}
	}
	proc.SetWarningDiagnosticBatch(getInternalExecutorWarnings(exec.ctx))
	// A DisableIncrStatement execution runs on the caller's transaction
	// without opening a statement, so its compile must not advance the
	// workspace snapshot write offset (the statement boundary).
	proc.SetIncrStatementDisabled(exec.opts.DisableIncrStatement())
	proc.SetResolveVariableFunc(exec.opts.ResolveVariableFunc())

	// Propagate the "is this frontend?" signal onto the proc — same
	// pattern as ResolveVariableFunc above. The Options default is
	// IsFrontend=false (background) so every caller of the internal
	// SQL executor that doesn't explicitly opt in is treated as
	// background; frontend code that runs session-bound internal SQL
	// opts in via opts.WithFrontend(true). Detection sites (e.g.
	// IdxcronMetadata) consult proc.Base.IsFrontend rather than
	// inferring from resolver behaviour, which is unreliable because
	// background paths set resolvers too (idxcron's task.Metadata,
	// ProcessInitSQL's executor.DefaultResolveVariable).
	proc.Base.IsFrontend = exec.opts.IsFrontend()
	applyExecutorLockWaitTimeout(proc, exec.opts)

	prepared := false
	if statementOption.HasParams() {
		vec, err := statementOption.Params(exec.s.mp)
		if err != nil {
			proc.Free()
			return executor.Result{}, err
		}
		proc.SetPrepareParams(vec)
		prepared = true
		defer vec.Free(proc.Mp())
	}

	proc.Base.WaitPolicy = statementOption.WaitPolicy()
	proc.Base.SessionInfo.TimeZone = exec.opts.GetTimeZone()
	// A child SQL process does not inherit the parent's mutable SessionInfo.
	// Install the explicitly propagated authenticated names before planning so
	// SQL file admission and all downstream execution paths observe them.
	proc.Base.SessionInfo.Account, proc.Base.SessionInfo.Role = statementOption.SessionIdentity()
	proc.Base.SessionInfo.Buf = exec.s.buf
	proc.Base.SessionInfo.StorageEngine = exec.s.eng
	proc.Base.QueryClient = exec.s.qc
	defer func() {
		proc.Free()
	}()

	newCompileContext := func(ctx context.Context) *compilerContext {
		cc := exec.s.getCompileContext(ctx, proc, exec.getDatabase(), lower)
		cc.partitionIndexOrder = statementOption.PartitionIndexOrder()
		return cc
	}
	compileContext := newCompileContext(exec.ctx)
	compileContext.SetRootSql(sql)

	var pn *plan.Plan

	switch stmt := stmts[0].(type) {
	case *tree.Select, *tree.ParenSelect, *tree.ValuesStatement,
		//*tree.Update, *tree.Delete, *tree.Insert,
		*tree.ShowDatabases, *tree.ShowTables, *tree.ShowSequences, *tree.ShowColumns, *tree.ShowColumnNumber,
		*tree.ShowTableNumber, *tree.ShowCreateDatabase, *tree.ShowCreateTable, *tree.ShowIndex,
		*tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:

		opt := plan.NewBaseOptimizer(compileContext)
		optimized, err := opt.Optimize(stmt, prepared)
		if err == nil {
			pn = &plan.Plan{
				Plan: &plan.Plan_Query{
					Query: optimized,
				},
			}
		} else {
			return executor.Result{}, err
		}
	default:
		pn, err = plan.BuildPlan(compileContext, stmt, prepared)
	}

	if err != nil {
		return executor.Result{}, err
	}

	if prepared {
		err := normalizeInternalPreparePlan(compileContext, pn)
		if err != nil {
			return executor.Result{}, err
		}
	}

	c := NewCompile(
		exec.s.addr,
		exec.getDatabase(),
		sql,
		"",
		"",
		exec.s.eng,
		proc,
		stmts[0],
		false,
		exec.opts.CNLabels(),
		receiveAt,
	)
	c.SetQuerySchedulingIntent(exec.opts.QuerySchedulingIntent())
	c.SetOriginSQL(sql)
	c.adjustTableExtraFunc = exec.opts.AdjustTableExtraFunc()
	c.lowerCaseTableNames = statementOption.LowerCaseTableNames()
	c.generatedDecimalReconcile = statementOption.GeneratedDecimalReconcile()
	c.generatedDecimalRepairGuard = statementOption.GeneratedDecimalRepairGuard()
	if alter, ok := stmts[0].(*tree.AlterTable); ok {
		c.SetAlterCopyReplanner(func(attempt *Compile, names map[string]bool) (*plan.Plan, error) {
			proc := attempt.proc
			replanCtx := exec.s.getCompileContext(proc.GetTopContext(), proc, attempt.db, lower)
			return plan.BuildAlterTableCopy(alter, replanCtx, names)
		})
	}
	c.disableDropAutoIncrement = statementOption.DisableDropIncrStatement()
	c.keepAutoIncrement, c.keepAutoIncrementEpoch = statementOption.KeepAutoIncrement()
	c.replacementTable = statementOption.ReplacementTable()
	c.disableRetry = exec.opts.DisableIncrStatement()
	c.ignorePublish = statementOption.IgnorePublish()
	c.alterCopyLineageReplacement = statementOption.AlterCopyLineageReplacement()
	c.ignoreCheckExperimental = statementOption.IgnoreCheckExperimental()
	c.disableLock = statementOption.DisableLock()
	c.skipIndexTaskRegistration = statementOption.SkipIndexTaskRegistration()

	defer c.Release()

	if prepared {
		c.SetBuildPlanFunc(func(ctx context.Context) (*plan.Plan, error) {
			pn, err := plan.BuildPlan(
				newCompileContext(ctx),
				stmts[0], true,
			)
			if err != nil {
				return pn, err
			}
			err = normalizeInternalPreparePlan(compileContext, pn)
			if err != nil {
				return pn, err
			}
			return pn, nil
		})
	} else {
		c.SetBuildPlanFunc(func(ctx context.Context) (*plan.Plan, error) {
			return plan.BuildPlan(
				newCompileContext(ctx),
				stmts[0], false)
		})
	}

	result := executor.NewResult(exec.s.mp)

	stream_chan, err_chan, streaming := exec.opts.Streaming()

	if exec.opts.ForceRebuildPlan() {
		pn, err = c.buildPlanFunc(proc.Ctx)
		if err != nil {
			return executor.Result{}, err
		}
	}

	var batches []*batch.Batch
	err = c.Compile(
		exec.ctx,
		pn,
		func(bat *batch.Batch, crs *perfcounter.CounterSet) error {
			if bat != nil {
				// the bat is valid only in current method. So we need copy data.
				// FIXME: add a custom streaming apply handler to consume readed data. Now
				// our current internal sql will never read too much data.
				// Internal executor results outlive Compile.Run. Keep the
				// existing physical clone mode, but end statement allocation
				// ownership before returning or publishing the batch.
				rows, err := cloneInternalExecutorResultBatch(
					bat,
					exec.s.mp,
					streaming,
				)
				if err != nil {
					return err
				}
				if streaming {
					stream_result := executor.NewResult(exec.s.mp)
					stream_result.Batches = []*batch.Batch{rows}
					if err := publishInternalExecutorStreamResult(
						proc.Ctx,
						exec.ctx,
						stream_chan,
						stream_result,
					); err != nil {
						return err
					}
				} else {
					batches = append(batches, rows)
				}
			}
			return nil

		})
	if err != nil {
		if streaming {
			err_chan <- err
		}
		return executor.Result{}, err
	}
	var runResult *util.RunResult
	runResult, err = c.Run(0)
	if err != nil {
		if streaming {
			err_chan <- err
		}
		for _, bat := range batches {
			if bat != nil {
				bat.Clean(exec.s.mp)
			}
		}
		return executor.Result{}, err
	}

	if !statementOption.DisableLog() {
		logutil.Info("sql_executor exec",
			zap.String("sql", commonutil.Abbreviate(sql, 500)),
			zap.String("txn-id", hex.EncodeToString(exec.opts.Txn().Txn().ID)),
			zap.Duration("duration", time.Since(receiveAt)),
			zap.Int("BatchSize", len(batches)),
			zap.Int("retry-times", c.retryTimes),
			zap.Uint64("AffectedRows", runResult.AffectRows),
		)
	}

	result.LastInsertID = proc.GetLastInsertID()
	switch st := stmts[0].(type) {
	case *tree.Insert:
		if st.ReportsFirstGeneratedID() {
			result.LastInsertID, _ = proc.PlainInsertIDs()
		} else if st.IsIgnore() {
			result.LastInsertID, _ = proc.IgnoreInsertIDs(runResult.AffectRows)
		} else if len(st.OnDuplicateUpdate) != 0 {
			result.LastInsertID, _ = proc.ConflictInsertIDs(false)
		}
	case *tree.Replace:
		result.LastInsertID, _ = proc.ConflictInsertIDs(true)
	}
	result.Batches = batches
	result.AffectedRows = runResult.AffectRows
	result.LogicalPlan = pn.GetQuery()
	return result, nil
}

func cloneInternalExecutorResultBatch(
	bat *batch.Batch,
	mp *mpool.MPool,
	streaming bool,
) (*batch.Batch, error) {
	return bat.CloneWithoutAllocationAccount(mp, streaming)
}

// publishInternalExecutorStreamResult transfers result ownership only after a
// successful send. Cancellation keeps ownership here and closes the result.
func publishInternalExecutorStreamResult(
	procCtx context.Context,
	execCtx context.Context,
	streamChan chan executor.Result,
	result executor.Result,
) error {
	select {
	case streamChan <- result:
		return nil
	default:
	}
	select {
	case streamChan <- result:
		return nil
	case <-procCtx.Done():
		result.Close()
		return moerr.NewInternalError(procCtx, "context cancelled")
	case <-execCtx.Done():
		result.Close()
		return execCtx.Err()
	}
}

func (exec *txnExecutor) LockTable(table string) error {
	txnOp := exec.opts.Txn()
	ctx := exec.ctx

	dbSource, err := exec.s.eng.Database(ctx, exec.opts.Database(), txnOp)
	if err != nil {
		return err
	}
	rel, err := dbSource.Relation(ctx, table, nil)
	if err != nil {
		return err
	}
	proc := process.NewTopProcess(
		ctx,
		exec.s.mp,
		exec.s.txnClient,
		txnOp,
		exec.s.fs,
		exec.s.ls,
		exec.s.qc,
		exec.s.hakeeper,
		exec.s.us,
		nil,
		exec.s.taskservice,
	)
	proc.Base.IsFrontend = exec.opts.IsFrontend()
	applyExecutorLockWaitTimeout(proc, exec.opts)
	proc.Base.SessionInfo.TimeZone = exec.opts.GetTimeZone()
	proc.Base.SessionInfo.Buf = exec.s.buf
	defer func() {
		proc.Free()
	}()
	return doLockTable(exec.s.eng, proc, rel, false)
}

// applyExecutorLockWaitTimeout copies a per-execution background budget into
// SessionInfo, whose background lock-timeout precedence is above the default
// variable resolver. LockWaitTimeoutSet preserves an explicit zero so reusing
// a transaction does not resurrect its stale timeout. SessionInfo stores whole
// seconds, so positive fractions are rounded up rather than becoming zero.
func applyExecutorLockWaitTimeout(proc *process.Process, opts executor.Options) {
	if proc == nil || !opts.HasLockWaitTimeout() {
		return
	}
	timeout := opts.LockWaitTimeout()
	proc.Base.SessionInfo.LockWaitTimeoutSet = true
	if timeout <= 0 {
		proc.Base.SessionInfo.LockWaitTimeout = 0
		return
	}
	seconds := int64(timeout / time.Second)
	if timeout%time.Second != 0 {
		seconds++
	}
	proc.Base.SessionInfo.LockWaitTimeout = seconds
}

func (exec *txnExecutor) Txn() client.TxnOperator {
	return exec.opts.Txn()
}

func (exec *txnExecutor) commit() error {
	if exec.opts.ExistsTxn() {
		return nil
	}
	return exec.opts.Txn().Commit(exec.ctx)
}

func (exec *txnExecutor) rollback(err error) error {
	if exec.opts.ExistsTxn() {
		return err
	}
	if rbErr := exec.opts.Txn().Rollback(exec.ctx); rbErr != nil {
		return errors.Join(err, rbErr)
	}
	return err
}

func (exec *txnExecutor) getDatabase() string {
	if exec.database != "" {
		return exec.database
	}
	return exec.opts.Database()
}

// Attach bound predicates to a violation filter or aggregate checks.
func attachCatalogCheck(ctx context.Context, stmts []tree.Statement, check *executor.CatalogCheck) error {
	if check == nil || len(check.Columns) == 0 || len(check.Predicates) == 0 {
		return moerr.NewInternalError(ctx, "incomplete catalog check")
	}
	for _, predicate := range check.Predicates {
		if predicate == nil {
			return moerr.NewInternalError(ctx, "missing catalog predicate")
		}
	}
	if len(stmts) != 1 {
		return moerr.NewInternalError(ctx, "catalog check requires one SELECT")
	}
	stmt, ok := stmts[0].(*tree.Select)
	if !ok {
		return moerr.NewInternalError(ctx, "catalog check requires SELECT")
	}
	selectClause, ok := stmt.Select.(*tree.SelectClause)
	if ok && selectClause.Where != nil {
		if len(check.Predicates) != 1 {
			return moerr.NewInternalError(ctx, "invalid CHECK validation predicate")
		}
		// WHERE NOT selects only false. SQL NULL satisfies CHECK.
		selectClause.Where.Expr = tree.NewNotExpr(&tree.CatalogBoundExpr{
			Bound: check.Predicates[0], Columns: check.Columns, Label: "catalog_bound_check",
		})
		return nil
	}
	if !ok || len(selectClause.Exprs) != len(check.Predicates) {
		return moerr.NewInternalError(ctx, "invalid generated column check projection")
	}
	for i, projection := range selectClause.Exprs {
		count, ok := projection.Expr.(*tree.FuncExpr)
		if !ok || len(count.Exprs) != 1 {
			return moerr.NewInternalError(ctx, "invalid generated column check count")
		}
		condition, ok := count.Exprs[0].(*tree.CaseExpr)
		if !ok || len(condition.Whens) != 1 {
			return moerr.NewInternalError(ctx, "invalid generated column check condition")
		}
		condition.Whens[0].Cond = &tree.CatalogBoundExpr{
			Bound: check.Predicates[i], Columns: check.Columns, Label: fmt.Sprintf("catalog_bound_check_%d", i),
		}
	}
	return nil
}

// internalTemporaryTableSessionIDKey carries the physical-name owner through
// an ALTER's synchronous internal SQL, including background execution.
type internalTemporaryTableSessionIDKey struct{}
