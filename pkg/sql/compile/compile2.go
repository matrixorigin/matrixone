// Copyright 2024 Matrix Origin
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
	"maps"
	"math"
	gotrace "runtime/trace"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	util2 "github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

type runSQLCoordinator interface {
	CancelAndWaitRunningSQL(ctx context.Context, keepToken uint64) error
}

type runSQLCoordinatorWithSQL interface {
	CancelAndWaitRunningSQLWithSQL(ctx context.Context, keepToken uint64, currentSQL string) error
}

var errPythonRoutineInRetryPlan = moerr.NewInternalErrorNoCtx("retry plan contains a Python routine")

// A worker can have run on another CN even when this coordinator only saw a
// transaction conflict. Inspect the failed attempt's bound expressions,
// including a DDL's source query, before allowing a new execution generation.
func planMayReplayPython(p *plan.Plan) bool {
	query := p.GetQuery()
	if query == nil {
		query = p.GetDdl().GetQuery()
	}
	return plan.VisitExpressionsInOwner(query, func(root *plan.Expr) error {
		return plan.VisitExprTree(root, func(expr *plan.Expr) error {
			if expr.GetF().GetRoutineCall().GetPython() != nil {
				return errPythonRoutineInRetryPlan
			}
			return nil
		})
	}) != nil
}

func statementHasSQLCalcFoundRows(stmt tree.Statement) bool {
	selectStmt, ok := stmt.(*tree.Select)
	if !ok || selectStmt == nil {
		return false
	}
	for selectStmt != nil {
		switch body := selectStmt.Select.(type) {
		case *tree.SelectClause:
			return body.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0
		case *tree.ParenSelect:
			selectStmt = body.Select
		case *tree.UnionClause:
			return selectStatementHasSQLCalcFoundRows(body.Left)
		default:
			return false
		}
	}
	return false
}

func statementHasSQLCalcFoundRowsPagination(stmt tree.Statement) bool {
	selectStmt, ok := stmt.(*tree.Select)
	if !ok || selectStmt == nil {
		return false
	}
	hasPagination := false
	for selectStmt != nil {
		hasPagination = hasPagination || selectStmt.Limit != nil
		switch body := selectStmt.Select.(type) {
		case *tree.SelectClause:
			return hasPagination && body.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0
		case *tree.ParenSelect:
			selectStmt = body.Select
		case *tree.UnionClause:
			return hasPagination && selectStatementHasSQLCalcFoundRows(body.Left)
		default:
			return false
		}
	}
	return false
}

func selectStatementHasSQLCalcFoundRows(stmt tree.SelectStatement) bool {
	switch stmt := stmt.(type) {
	case *tree.Select:
		return statementHasSQLCalcFoundRows(stmt)
	case *tree.ParenSelect:
		return statementHasSQLCalcFoundRows(stmt.Select)
	default:
		return false
	}
}

func markInsertTableScansNotLockMeta(query *plan.Query) {
	for _, node := range query.Nodes {
		if node.NodeType != plan.Node_TABLE_SCAN || node.ObjRef == nil {
			continue
		}

		// INSERT plans can share an ObjectRef between a target-table scan and
		// the write context. NotLockMeta is local to the scan: the write target
		// must still contribute its shared metadata lock so concurrent DDL waits.
		node.ObjRef = plan2.DeepCopyObjectRef(node.ObjRef)
		node.ObjRef.NotLockMeta = true
	}
}

// I create this file to store the two most important entry functions for the Compile struct and their helper functions.
// These functions are used to build the pipeline from the query plan and execute the pipeline respectively.
//
// The reason I put these two functions into separate files is that the original file contained too much code about
// how to create a pipeline and how to determine certain flags from the Compile struct.
// Such a huge file is hard to read and understand for developers who are not familiar with the codebase.

// Compile generates the node level execution pipeline from the query plan,
// and the final pipeline will be stored in the attribute `scope` of a Compile object.
func (c *Compile) Compile(
	execTopContext context.Context,
	queryPlan *plan.Plan,
	resultWriteBack func(batch *batch.Batch, crs *perfcounter.CounterSet) error) (err error) {
	// A pooled Compile may be reused after any previous terminal path.
	c.releaseWitness()
	c.releaseAdaptiveDOPSlot()
	c.queryNCPU = 0
	// statistical information record and trace.
	compileStart := time.Now()
	hasUnresolvedFullTextPlan := false
	hasUnresolvedIndexHintPlan := false
	_, task := gotrace.NewTask(context.TODO(), "pipeline.Compile")
	defer func() {
		if e := recover(); e != nil {
			err = moerr.ConvertPanicError(execTopContext, e)
			c.proc.Error(execTopContext, "panic in compile",
				zap.String("sql", commonutil.Abbreviate(c.sql, 500)),
				zap.String("error", err.Error()))
		}
		if err != nil {
			c.discardLoadPromotionRanges()
			c.releaseWitness()
			c.releaseAdaptiveDOPSlot()
		}
		c.loadPromotionRangeRetry = nil
		task.End()
		v2.TxnStatementCompileDurationHistogram.Observe(time.Since(compileStart).Seconds())
	}()

	requiresCapturedExecution := plan2.HasCapturedExecutionAccess(queryPlan)
	if requiresCapturedExecution && (!c.capturedExecutionAllowed(execTopContext) || !c.capturedExecutionPlacementAllowed(queryPlan)) {
		return ErrExecutionIntentDrift
	}
	if c.preflightPending && (c.capturedExecutionTopology || requiresCapturedExecution) &&
		!c.capturedExecutionAllowed(execTopContext) {
		return ErrExecutionIntentDrift
	}
	if c.preflightPending {
		if c.txnOffsetPending {
			c.TxnOffset = txnOffsetOfCompile(c.proc)
			c.txnOffsetPending = false
		}
		c.proc.SetMessageBoard(c.MessageBoard)
		c.preflightPending = false
	}

	// Reject unsupported lock policies before query scheduling, source/scope
	// construction, Sirius offload, or any later MergeRun can publish work.
	if err = c.validateLockPlan(queryPlan); err != nil {
		return err
	}
	c.capturedExecutionTopology = c.capturedExecutionTopology || requiresCapturedExecution

	// Refresh borrowed CREATE plans before effects without advancing or
	// rolling back the caller's workspace statement. This also covers
	// frontend background execution and reused Compile instances.
	if c.proc != nil && c.proc.IncrStatementDisabled() {
		if err = validateTemporalResultContracts(queryPlan); err != nil {
			return err
		}
		queryPlan, err = c.prepareCreateNamePlan(queryPlan)
		if err != nil {
			return err
		}
	}
	if err = plan.RequireLegacyCollations(queryPlan); err != nil {
		return err
	}
	if err = validateTemporalResultContracts(queryPlan); err != nil {
		return err
	}
	if c.indexMaintenanceSpec != nil {
		c.indexMaintenanceNodeID, err = selectIndexMaintenanceNode(queryPlan.GetQuery(), c.indexMaintenanceSpec, c.indexMaintenanceLiterals)
		if err != nil {
			return err
		}
	}

	c.proc.BeginFoundRowsStatement(statementHasSQLCalcFoundRows(c.stmt))
	c.beginSchedulingTraceAttempt()

	// clear the last query context to avoid process reuse.
	c.proc.ResetQueryContext()

	// Bind a new plan to the transaction snapshot before any pipeline or
	// pre-pipeline lock can advance an RC transaction's mutable snapshot. A
	// normal data retry reuses the same plan and therefore keeps its binding.
	c.bindPlanSnapshotForCompile()
	// Freeze the owner mapping before any Shuffle is constructed. A retry
	// inherits this execution value even if the deployment gate changes.
	c.bindStringShuffleHashAlgorithmForCompile()

	// Check whether a pessimistic transaction needs to lock the metadata table.
	if txnOperator := c.proc.GetTxnOperator(); txnOperator != nil && txnOperator.Txn().IsPessimistic() {
		// check if it needs to lock meta table.
		if qry, ok := queryPlan.Plan.(*plan.Plan_Query); ok {
			switch qry.Query.StmtType {
			case plan.Query_SELECT:
				c.needLockMeta, hasUnresolvedFullTextPlan = selectMetaLockRequirement(qry.Query)
				hasUnresolvedIndexHintPlan = len(qry.Query.GetUnresolvedIndexHints()) > 0
				c.needLockMeta = c.needLockMeta || hasUnresolvedIndexHintPlan
			case plan.Query_INSERT:
				markInsertTableScansNotLockMeta(qry.Query)
				c.needLockMeta = true
			default:
				c.needLockMeta = true
			}
		}
	}

	// initialize some attributes for Compile.
	c.fill = resultWriteBack
	c.pn = queryPlan
	c.prepareLoadUniqueIndexPromotion(queryPlan)

	// combine top context with some values and replace.
	topContext := context.WithValue(execTopContext, defines.EngineKey{}, c.e)
	topContext = perfcounter.WithCounterSet(topContext, c.counterSet)
	c.proc.ReplaceTopCtx(topContext)
	if qryPlan := queryPlan.GetQuery(); qryPlan != nil {
		c.admitAdaptiveDOP(topContext, qryPlan, c.classifyQueryExecType(qryPlan))
	}
	// Resolve an ordinary statement's session row cap only after optimization,
	// but before Sirius can export the logical plan. This preserves optimizer
	// estimates while ensuring both native and offloaded execution see the same
	// finite top-level LIMIT.
	c.materializedSQLSelectLimitOwner = nil
	defer func() {
		c.materializedSQLSelectLimitOwner = nil
	}()
	materialization, materializeErr := c.materializeSQLSelectLimit(queryPlan)
	if materializeErr != nil {
		return materializeErr
	}
	if statementHasSQLCalcFoundRows(c.stmt) {
		c.materializedSQLSelectLimitOwner = materialization.root
	}
	if materialization.query != nil {
		defer materialization.restore()
	}
	restorePreparedLimit, limitErr := c.materializePreparedLimitZero(queryPlan)
	if limitErr != nil {
		return limitErr
	}
	if restorePreparedLimit != nil {
		defer restorePreparedLimit()
	}
	c.planNullAwareConsumers(queryPlan.GetQuery())
	defer func() { c.nullAwarePlain = nil }()
	if offloaded, offloadErr := c.tryCompileSiriusRead(c.proc.GetTopContext(), queryPlan); offloadErr != nil {
		return offloadErr
	} else if offloaded {
		return c.proc.GetQueryContextError()
	}

	// from plan to scope.
	if c.scopes, err = c.compileScope(queryPlan); err != nil {
		return err
	}
	if c.groupConcatMaxLenFloor != 0 {
		if err = refreshGroupConcatMaxLen(c.scopes, c.proc, c.groupConcatMaxLenFloor); err != nil {
			return err
		}
	}
	if hasUnresolvedFullTextPlan {
		// Inert unless the cross-CN visibility test pauses a stale plan before
		// its pre-pipeline metadata lock validates the catalog generation.
		fault.TriggerFaultWithContext(c.proc.Ctx, unresolvedFullTextPlanCompiledFault)
	}
	if hasUnresolvedIndexHintPlan {
		// This marker is inert outside the deterministic cross-CN regression test.
		// The preceding metadata lock either requests a definition retry or leaves
		// unresolvedIndexHintError to return the original MySQL error.
		c.appendUnresolvedIndexHintMetaTables(queryPlan.GetQuery())
		fault.TriggerFaultWithContext(c.proc.Ctx, unresolvedIndexHintPlanCompiledFault)
	}
	triggerStatementPlanCompiledFault(c.proc.Ctx, queryPlan)
	// todo: this is redundant.
	for _, s := range c.scopes {
		if len(s.NodeInfo.Addr) == 0 {
			s.NodeInfo.Addr = c.addr
		}
	}

	return c.proc.GetQueryContextError()
}

const unresolvedFullTextPlanCompiledFault = "unresolved-fulltext-plan-compiled"

const unresolvedIndexHintPlanCompiledFault = "unresolved-index-hint-plan-compiled"

const createIndexPlanCompiledFault = "create-index-plan-compiled"

// triggerStatementPlanCompiledFault exposes a deterministic boundary between
// planning and pre-pipeline locking for cross-CN schema-change tests. Fault
// injection is disabled in production, so ordinary compilation pays only the
// enabled-state check.
func triggerStatementPlanCompiledFault(ctx context.Context, queryPlan *plan.Plan) {
	if !fault.Status() || queryPlan == nil {
		return
	}
	if queryPlan.GetDdl().GetCreateIndex() != nil {
		fault.TriggerFaultWithContext(ctx, createIndexPlanCompiledFault)
	}
}

// selectMetaLockRequirement reports whether a SELECT must validate its table
// definitions against mo_tables before execution. An unresolved fulltext
// placeholder means index rewriting used a table definition without a usable
// FULLTEXT index. Taking the metadata lock lets a concurrent CREATE INDEX
// advance the snapshot and rebuild that stale plan before the placeholder can
// reach execution.
func selectMetaLockRequirement(query *plan.Query) (needsLock, hasUnresolvedFullText bool) {
	if query == nil {
		return false, false
	}
	// Nodes is optimizer storage: abandoned filters can still contain MATCH.
	// Inspect only the executable graph, following source-step indirections too.
	visited := make([]bool, len(query.Nodes))
	pending := append([]int32(nil), query.Steps...)
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if id < 0 || int(id) >= len(query.Nodes) || visited[id] {
			continue
		}
		visited[id] = true
		node := query.Nodes[id]
		if node == nil {
			continue
		}
		pending = append(pending, node.Children...)
		for _, step := range node.SourceStep {
			if step >= 0 && int(step) < len(query.Steps) {
				pending = append(pending, query.Steps[step])
			}
		}
		if node.NodeType == plan.Node_LOCK_OP {
			needsLock = true
		}
		if nodeContainsUnresolvedFullText(node) {
			return true, true
		}
	}
	return needsLock, false
}

func nodeContainsUnresolvedFullText(node *plan.Node) bool {
	// Inspect execution expressions, not TableDef defaults or optimizer metadata.
	// MATCH can survive rewriting in SORT, aggregate, join and window expressions
	// without appearing in this node's filter or projection.
	for _, expressions := range [][]*plan.Expr{
		node.FilterList, node.ProjectList, node.OnList, node.GroupBy,
		node.AggList, node.WinSpecList, node.TblFuncExprList,
		node.BlockFilterList, node.FillVal, node.TimeWindowPartitionBy,
		node.PhysicalEqualityKeyList,
		{node.Limit, node.Offset, node.Interval, node.Sliding, node.Timestamp,
			node.WEnd, node.GapFillStart, node.GapFillEnd},
	} {
		if expressionsContainUnresolvedFullText(expressions) {
			return true
		}
	}
	for _, order := range node.OrderBy {
		if expressionsContainUnresolvedFullText([]*plan.Expr{order.GetExpr()}) {
			return true
		}
	}
	if reader := node.IndexReaderParam; reader != nil {
		for _, order := range reader.OrderBy {
			if expressionsContainUnresolvedFullText([]*plan.Expr{order.GetExpr()}) {
				return true
			}
		}
		if expressionsContainUnresolvedFullText([]*plan.Expr{
			reader.Limit, reader.DistRange.GetLowerBound(), reader.DistRange.GetUpperBound(),
		}) {
			return true
		}
	}
	if scan := node.IndexSearchScan; scan != nil {
		if expressionsContainUnresolvedFullText(plan2.IndexSearchScanExprs(scan)) {
			return true
		}
	}
	for _, filters := range [][]*plan.RuntimeFilterSpec{node.RuntimeFilterProbeList, node.RuntimeFilterBuildList} {
		for _, filter := range filters {
			if expressionsContainUnresolvedFullText([]*plan.Expr{filter.GetExpr(), filter.GetBuildExpr()}) {
				return true
			}
		}
	}
	for _, column := range node.RowsetData.GetCols() {
		for _, value := range column.GetData() {
			if expressionsContainUnresolvedFullText([]*plan.Expr{value.GetExpr()}) {
				return true
			}
		}
	}
	return false
}

func expressionsContainUnresolvedFullText(expressions []*plan.Expr) bool {
	for _, expression := range expressions {
		found := false
		_ = plan.VisitExprTree(expression, func(candidate *plan.Expr) error {
			function := candidate.GetF()
			if function == nil || function.Func == nil {
				return nil
			}
			switch function.Func.ObjName {
			case "fulltext_match", "fulltext_match_score":
				found = true
			}
			return nil
		})
		if found {
			return true
		}
	}
	return false
}

// Run executes the pipeline and returns the result.
func (c *Compile) Run(_ uint64) (queryResult *util2.RunResult, err error) {
	defer c.releaseWitness()
	defer c.releaseAdaptiveDOPSlot()
	defer func() { err = process.UnwrapPipelineFailure(err) }()
	defer c.discardLoadPromotionRanges()
	if err = validateTemporalResultContracts(c.pn); err != nil {
		return nil, err
	}
	if c.pn.GetDdl().GetDropTable() != nil {
		// Retry generations share this statement owner. Other statements do
		// not need a temporary DROP retirement journal.
		c.temporaryDropRetryStage = &temporaryDropRetireStage{}
		c.temporaryDropRetryActive = true
		defer c.finishTemporaryDropRetry()
	}
	promoteGroupConcatCut, err := c.strictWriteGroupConcatPromotionEnabled()
	if err != nil {
		return nil, err
	}
	warningDestination := c.proc.GetWarningSink()
	warnings := newWarningAttempt(c.proc, promoteGroupConcatCut)
	warnings.bindScopes(c.scopes)
	warningsSucceeded := false
	defer func() { warnings.finish(warningsSucceeded, warningDestination) }()

	if err = c.validateMaterializedViewReads(); err != nil {
		return nil, err
	}
	var txnOperator = c.proc.GetTxnOperator()

	// Keep one statement-scoped cancellable parent across RC auto-retries and
	// Sirius reads. Retry compilation calls ResetQueryContext and rebuilds a
	// fresh per-attempt query context under the current top context; pinning the
	// txn tracker's cancel callback to this stable statement context ensures
	// retries and Sirius executions still cancel promptly on CN fence.
	var stmtCancel context.CancelCauseFunc
	if c.runSqlToken == 0 && txnOperator != nil {
		origTopCtx := c.proc.GetTopContext()
		parentCtx := origTopCtx
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		var stmtCtx context.Context
		stmtCtx, stmtCancel = context.WithCancelCause(parentCtx)
		c.proc.ReplaceTopCtx(stmtCtx)
		defer func() {
			c.proc.ReplaceTopCtx(origTopCtx)
			c.proc.ResetQueryContext()
			stmtCancel(nil)
		}()
	}

	// init context for pipeline.
	c.proc.ResetQueryContext()
	c.InitPipelineContextToExecuteQuery()

	// record this query to compile service.
	if c.runSqlToken == 0 {
		if err = tryMarkQueryRunningWithCancel(c, txnOperator, stmtCancel); err != nil {
			return nil, err
		}
		defer finishQuery(c, txnOperator, &err)
	} else {
		// The internal executor admitted this same statement before workspace
		// preparation. Its owner exits after all statement cleanup.
		c.proc.SetBaseProcessRunningStatus(true)
		defer c.proc.SetBaseProcessRunningStatus(false)
	}

	// the runC is the final object for executing the query, it's not always the same as c because of retry.
	var runC = c

	// Track workspace writes across statement retries.
	var writeOffset = uint64(0)
	if txnOperator != nil {
		writeOffset = uint64(txnOperator.GetWorkspace().GetSnapshotWriteOffset())
		txnOperator.GetWorkspace().IncrSQLCount()
	}

	var isExplainPhyPlan = false
	var option *ExplainOption
	if explainStmt, ok := c.stmt.(*tree.ExplainPhyPlan); ok {
		isExplainPhyPlan = true
		option = getExplainOption(explainStmt.Options)
	}

	defer func() {
		// if a rerun occurs, it differs from the original c, so we need to release it.
		if runC != c {
			// Detach before pooled retry processes can be reused.
			warnings.restore()
			runC.Release()
		}
	}()

	// update the top context with some trace information and values.
	execTopContext, span := trace.Start(c.proc.GetTopContext(), "Compile.Run", trace.WithKind(trace.SpanKindStatement))
	resourceRecorder := newExecutionResourceRecorder(
		execTopContext,
		c.resourceAttemptOwnerEligible,
	)
	defer resourceRecorder.publish()

	// statistical information record and trace.
	runStart := time.Now()
	v2.TxnStatementExecuteLatencyDurationHistogram.Observe(runStart.Sub(c.startAt).Seconds())
	sp := c.proc.GetStmtProfile()
	_, task := gotrace.NewTask(context.TODO(), "pipeline.Run")

	stats := statistic.StatsInfoFromContext(execTopContext)
	isInExecutor := perfcounter.IsInternalExecutor(execTopContext)
	if !isInExecutor {
		stats.ExecutionStart()
	}

	c.counterSet.Reset()
	execTopContext = perfcounter.AttachExecPipelineKey(execTopContext, c.counterSet)
	c.proc.ReplaceTopCtx(execTopContext)

	defer func() {
		task.End()
		span.End(trace.WithStatementExtra(sp.GetTxnId(), sp.GetStmtId(), sp.GetSqlOfStmt()))
		if !isInExecutor {
			if err != nil {
				resetStatsInfoPreRun(stats, isInExecutor)
			}
			stats.ExecutionEnd()
		}

		timeCost := time.Since(runStart)
		v2.TxnStatementExecuteDurationHistogram.Observe(timeCost.Seconds())

		if _, ok := c.pn.Plan.(*plan.Plan_Ddl); ok {
			c.setHaveDDL(true)
		}
	}()

	// running and retry.
	c.lastInsertIDBaseline = c.proc.GetLastInsertID()
	var retryTimes = 0
	queryResult = &util2.RunResult{}
	v2.TxnStatementTotalCounter.Inc()
	if c.siriusRead != nil {
		if err = window.ValidateIntervalFrameBounds(c.proc, c.pn); err != nil {
			return nil, err
		}
		err = c.runSiriusRead(execTopContext)
		warningsSucceeded = err == nil
		return queryResult, err
	}
	attemptStart := time.Now()
	attemptOpen := true
	var attemptPreRunWall time.Duration
	var attemptRemoteWait time.Duration
	attemptScopes := runC.scopes
	attemptAnal := runC.anal
	sinkAttemptOpen := false
	var coordinatorPhaseStart time.Time
	var coordinatorPhaseBase time.Duration
	var allocationAttempt *statementAllocationAttempt
	localJoined, analyzed := false, false
	defer func() {
		if err != nil && localJoined && !analyzed {
			resourceRecorder.publish()
			c.capturePartialExecution(runC, uint64(retryTimes))
		}
	}()
	finishAllocationAttempt := func() error {
		if allocationAttempt == nil {
			return nil
		}
		attempt := allocationAttempt
		allocationAttempt = nil
		if runC != nil && runC.allocationAttempt == attempt {
			runC.allocationAttempt = nil
		}
		_, finishErr := attempt.finish()
		return finishErr
	}
	finishCurrentAttempt := func(retried bool) {
		if !attemptOpen {
			return
		}
		if !coordinatorPhaseStart.IsZero() {
			attemptPreRunWall = coordinatorPhaseBase + time.Since(coordinatorPhaseStart)
		} else if attemptPreRunWall == 0 {
			attemptPreRunWall = time.Since(attemptStart)
		}
		resourceRecorder.finishAttempt(
			uint64(retryTimes), attemptStart, attemptPreRunWall, attemptRemoteWait, stats,
			attemptScopes, attemptAnal, c.addr, retried,
		)
		attemptOpen = false
	}
	abortSinkAttempt := func(cause error) error {
		if !sinkAttemptOpen || c.resultSink == nil {
			return cause
		}
		sinkAttemptOpen = false
		return errors.Join(cause, c.resultSink.AbortAttempt(c.executionGeneration, cause))
	}
	if c.resultSink != nil {
		c.executionGeneration = 0
		runC.executionGeneration = 0
		if err = c.resultSink.BeginAttempt(execTopContext, 0, c.proc); err != nil {
			finishCurrentAttempt(false)
			return nil, err
		}
		sinkAttemptOpen = true
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			localJoined = false
			var panicErr error = moerr.NewInternalError(execTopContext, "panic while executing DML RETURNING")
			if c.resultSink != nil {
				panicErr = errors.Join(panicErr, c.cancelAndWaitRunningSQL(&attemptRemoteWait))
			}
			panicErr = joinAllocationLifecycleErrors(panicErr, finishAllocationAttempt())
			err = abortSinkAttempt(panicErr)
			finishCurrentAttempt(false)
			panic(recovered)
		}
	}()
	var carriedPreRunWall time.Duration
	resetStatsInfoPreRun(stats, isInExecutor)
	for {
		coordinatorPhaseStart = time.Time{}
		coordinatorPhaseBase = 0
		// Record the time from the beginning of Run to just before runOnce().
		preRunOnceStart := time.Now()
		coordinatorPhaseStart = preRunOnceStart
		coordinatorPhaseBase = carriedPreRunWall
		var preRunWall time.Duration
		// Before compile.runOnce, Reset the 'StatsInfo' execution related resources in context

		// running.
		// A retry is a new physical execution generation. Reusing the previous
		// ID could attach late RPCs from the failed generation to the new
		// generation's shared board and terminal-account group.
		if len(runC.remoteFragmentCounts) > 0 {
			runC.remoteExecutionID = newRemoteExecutionID()
		} else {
			runC.remoteExecutionID = uuid.Nil
		}
		exporter := func(snapshot mpool.AllocationAccountTerminalSnapshot) {
			if resourceRecorder != nil {
				resourceRecorder.recordAllocationAccountTerminal(snapshot)
			}
		}
		err = runC.ensureAllocationAccountLifecycle(exporter)
		if err == nil {
			allocationAttempt, err = runC.beginAllocationAccountAttempt()
		}
		executionMayHaveStarted := err == nil
		if executionMayHaveStarted {
			err = runC.runPipelineAttempt(func() error {
				preRunWall = carriedPreRunWall + time.Since(preRunOnceStart)
				attemptPreRunWall = preRunWall
				// A retry or prepared execution may turn a creation into a no-op.
				runC.createdTable = nil
				runC.MessageBoard.BeforeRunonce()
				// Calculate time spent between the start and runOnce execution
				if !isInExecutor {
					stats.StoreCompilePreRunOnceDuration(time.Since(preRunOnceStart))
				}
				coordinatorPhaseStart = time.Time{}
				coordinatorPhaseBase = 0

				joined, runErr := runC.runOnce()
				localJoined = joined
				if runErr != nil {
					return runErr
				}
				return runC.proc.GetQueryContextError()
			})
			if err == nil {
				if runC.anal != nil {
					runC.anal.retryTimes = retryTimes
				}
				break
			}
		}
		if preRunWall == 0 {
			preRunWall = carriedPreRunWall + time.Since(preRunOnceStart)
		}
		attemptPreRunWall = preRunWall
		coordinatorPhaseStart = time.Time{}
		coordinatorPhaseBase = 0
		if terminalErr := finishAllocationAttempt(); terminalErr != nil {
			err = joinAllocationLifecycleErrors(err, terminalErr)
			err = abortSinkAttempt(err)
			resourceRecorder.finishAttempt(
				uint64(retryTimes), attemptStart, preRunWall, attemptRemoteWait, stats,
				attemptScopes, attemptAnal, c.addr, false,
			)
			attemptOpen = false
			return nil, err
		}

		// Seal before cancellation: a late terminal RPC must not leak diagnostics.
		canRetry := !runC.disableRetry && c.canRetry(err) && !(executionMayHaveStarted && planMayReplayPython(runC.pn))
		warnings.sealFailure(canRetry)
		c.fatalLog(retryTimes, err)
		if !canRetry {
			// A plan-level veto bypasses arbitration. Resolve the sequence
			// signal before joining cleanup errors or notifying the sink.
			err = c.declinedSequenceRetryError(err)
			// runOnce may return after a local or coordinator branch fails while a
			// remote branch is still unwinding. Quiesce every producer before the
			// attempt-owned sink releases its file and reservations; a generation
			// check is a safety net for late callbacks, not a substitute for the
			// pipeline ownership barrier.
			if c.resultSink != nil {
				err = errors.Join(err, c.cancelAndWaitRunningSQL(&attemptRemoteWait))
			}
			if c.proc.GetTxnOperator().Txn().IsRCIsolation() &&
				moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
				orphan, e := c.proc.Base.LockService.IsOrphanTxn(
					execTopContext,
					txnOperator.Txn().ID,
				)
				if e != nil {
					getLogger(c.proc.GetService()).Error("failed to convert dup to orphan txn error",
						zap.String("txn", hex.EncodeToString(txnOperator.Txn().ID)),
						zap.Error(err),
					)
				}
				if e == nil && orphan {
					getLogger(c.proc.GetService()).Warn("convert dup to orphan txn error",
						zap.String("txn", hex.EncodeToString(txnOperator.Txn().ID)),
					)
					err = moerr.NewCannotCommitOrphan(execTopContext)
				}
			}
			resourceRecorder.finishAttempt(
				uint64(retryTimes), attemptStart, preRunWall, attemptRemoteWait, stats,
				attemptScopes, attemptAnal, c.addr, false,
			)
			attemptOpen = false
			err = abortSinkAttempt(err)
			return nil, err
		}
		defChanged := moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged)
		c.onLoadUniqueIndexPromotionRetry(defChanged)

		retryTransitionStart := time.Now()
		coordinatorPhaseStart = retryTransitionStart
		coordinatorPhaseBase = preRunWall
		transitionErr := c.prepareRetryTransition(&attemptRemoteWait)
		transitionWall := time.Since(retryTransitionStart)
		coordinatorPhaseStart = time.Time{}
		coordinatorPhaseBase = 0
		attemptPreRunWall = preRunWall + transitionWall
		if transitionErr != nil {
			err = abortSinkAttempt(transitionErr)
			resourceRecorder.finishAttempt(
				uint64(retryTimes), attemptStart, attemptPreRunWall, attemptRemoteWait, stats,
				attemptScopes, attemptAnal, c.addr, false,
			)
			attemptOpen = false
			return nil, err
		}
		// Tier-2 allocation-retry arbitration (design §4 D, G1/F1): the
		// authoritative admission phase runs exactly here — at the retry
		// quiescence boundary, after prepareRetryTransition's producer join
		// and before the retry generation is rebuilt below. A converted
		// sequence exhaustion pending on this statement is re-verified
		// (publication flag, sticky window, frozen envelope facts, isolation,
		// generic acceptance). When publication won the race the retry is
		// declined and the client receives the ORIGINAL named exhaustion
		// error exactly once — the delivered prefix is never replayed or
		// duplicated.
		if retryState := c.proc.GetSequenceRetryState(); retryState != nil {
			if pendings := retryState.ConsumePendings(); len(pendings) > 0 {
				admitted, verdictErr := c.arbitrateSequenceRetryAdmission(retryState, pendings, err)
				if !admitted {
					resourceRecorder.finishAttempt(
						uint64(retryTimes), attemptStart, attemptPreRunWall, attemptRemoteWait, stats,
						attemptScopes, attemptAnal, c.addr, false,
					)
					attemptOpen = false
					// Prefer cancellation or the expiry decision's named
					// terminal; ordinary declines retain the first pending.
					cause := verdictErr
					if cause == nil {
						cause = pendings[0].Pending.Original
					}
					err = abortSinkAttempt(cause)
					return nil, err
				}
			} else if retryState.SetvalCommitted() {
				// A generic retry can also replay an autonomous assignment.
				finishCurrentAttempt(false)
				return nil, abortSinkAttempt(moerr.NewInternalErrorf(c.proc.Ctx, "cannot retry statement after committed SETVAL: %v", err))
			}
		}
		if c.resultSink != nil {
			if abortErr := c.resultSink.AbortAttempt(c.executionGeneration, err); abortErr != nil {
				err = errors.Join(err, abortErr)
				finishCurrentAttempt(false)
				return nil, err
			}
			sinkAttemptOpen = false
		}
		resourceRecorder.finishAttempt(
			uint64(retryTimes), attemptStart, attemptPreRunWall, attemptRemoteWait, stats,
			attemptScopes, attemptAnal, c.addr, true,
		)
		attemptOpen = false
		warnings.finish(false, nil)
		localJoined = false
		// prepareRetryTransition joined the failed attempt. Its original
		// Compile can outlive every retry, but the domain buffers must not.
		runC.closeLocalRuntimeDomains()
		if runC != c {
			releaseRetryCompile(runC)
		}
		runC = c

		retryTimes++
		c.retryTimes = retryTimes
		c.executionGeneration = uint64(retryTimes)
		attemptStart = time.Now()
		attemptOpen = true
		attemptPreRunWall = 0
		attemptRemoteWait = 0
		attemptScopes = nil
		attemptAnal = nil
		coordinatorPhaseStart = attemptStart
		coordinatorPhaseBase = 0
		stats.ResetRetryAttemptResource()
		resetStatsInfoPreRun(stats, isInExecutor)

		// Retry compilation can itself emit expression diagnostics.
		warnings = newWarningAttempt(c.proc, promoteGroupConcatCut)
		nextRunC, buildErr := c.buildRetryCompile(defChanged, false, nil)
		carriedPreRunWall = time.Since(attemptStart)
		attemptPreRunWall = carriedPreRunWall
		if buildErr != nil {
			err = buildErr
			resourceRecorder.finishAttempt(
				uint64(retryTimes), attemptStart, attemptPreRunWall, attemptRemoteWait, stats,
				attemptScopes, attemptAnal, c.addr, false,
			)
			attemptOpen = false
			return nil, err
		}
		runC = nextRunC
		warnings.bindScopes(runC.scopes)
		runC.executionGeneration = c.executionGeneration
		runC.createNamePinsAdmitted = c.createNamePinsAdmitted
		attemptScopes = runC.scopes
		attemptAnal = runC.anal
		if c.resultSink != nil {
			if err = c.resultSink.BeginAttempt(execTopContext, c.executionGeneration, c.proc); err != nil {
				finishCurrentAttempt(false)
				return nil, err
			}
			sinkAttemptOpen = true
		}

		// rebuild context for the retry.
		runC.initPipelineContextToRetryQuery(c.resourceAttemptOwnerEligible)
		carriedPreRunWall = time.Since(attemptStart)
		attemptPreRunWall = carriedPreRunWall
		coordinatorPhaseStart = time.Time{}
		coordinatorPhaseBase = 0
	}
	promotionErr := c.strictWriteGroupConcatCutError(warnings, promoteGroupConcatCut)
	if promotionErr == nil {
		queryResult.AffectRows, promotionErr = runC.statementAffectedRows(c.proc.Ctx)
	}
	if promotionErr != nil {
		err = joinAllocationLifecycleErrors(promotionErr, finishAllocationAttempt())
		err = abortSinkAttempt(err)
		finishCurrentAttempt(false)
		return nil, err
	}
	queryResult.CreatedTable = runC.createdTable
	if c.uid != "mo_logger" &&
		strings.Contains(strings.ToLower(c.sql), "insert") &&
		(strings.Contains(c.sql, "{MO_TS =") ||
			strings.Contains(c.sql, "{SNAPSHOT =")) {
		getLogger(c.proc.GetService()).Info(
			"insert into with snapshot",
			zap.String("sql", commonutil.Abbreviate(c.sql, 500)),
			zap.Uint64("affectRows", queryResult.AffectRows),
		)
	}
	if txnOperator != nil {
		err = txnOperator.GetWorkspace().Adjust(writeOffset)
		if err != nil {
			err = joinAllocationLifecycleErrors(err, finishAllocationAttempt())
			err = abortSinkAttempt(err)
			finishCurrentAttempt(false)
			return nil, err
		}
	}

	// Keep the attempt open through plan analysis. Adjust can fail and analysis
	// can panic, so neither path may inherit a prematurely sealed success
	// outcome. The panic defer above remains the single terminal owner until
	// this call returns.
	c.AnalyzeExecPlan(runC, queryResult, stats, isExplainPhyPlan, option)
	analyzed = true
	if terminalErr := finishAllocationAttempt(); terminalErr != nil {
		err = joinAllocationLifecycleErrors(err, terminalErr)
		err = abortSinkAttempt(err)
		finishCurrentAttempt(false)
		return nil, err
	}
	if c.resultSink != nil {
		if err = c.resultSink.SealAttempt(c.executionGeneration); err != nil {
			err = abortSinkAttempt(err)
			finishCurrentAttempt(false)
			return nil, err
		}
		sinkAttemptOpen = false
	}
	resourceRecorder.finishAttempt(
		uint64(retryTimes), attemptStart, attemptPreRunWall, attemptRemoteWait, stats,
		attemptScopes, attemptAnal, c.addr, false,
	)
	attemptOpen = false
	resourceRecorder.publish()
	// AnalyzeExecPlan builds the physical plan before execution resources are
	// published. Refresh its live snapshot after publication; the frontend
	// replaces this with the terminal sealed summary before persistence.
	if c.anal != nil {
		c.attachResourceSummary(c.anal.phyPlan)
	}
	if isExplainPhyPlan {
		c.refreshExplainPhyPlanBuffer(runC, queryResult, option)
	}
	warningsSucceeded = err == nil
	return queryResult, err
}

func releaseRetryCompile(c *Compile) {
	proc := c.proc
	prepareParams := proc.DetachPrepareParams()
	defer proc.RestorePrepareParams(prepareParams)
	c.Release()
}

// prepareRetryTransition quiesces the failed generation and advances its
// transaction workspace. It is charged to the attempt that requested retry.
func (c *Compile) prepareRetryTransition(remoteWait *time.Duration) error {
	v2.TxnStatementRetryCounter.Inc()
	c.proc.GetTxnOperator().GetWorkspace().IncrSQLCount()
	if err := c.cancelAndWaitRunningSQL(remoteWait); err != nil {
		return err
	}
	// A prepared-cursor EXECUTE retains its output rows for COM_STMT_FETCH
	// instead of publishing them, so the failed generation's prefix sits in
	// the cursor's retained set (never delivered). Replay would append the
	// fresh result behind that stale prefix; release the failed generation's
	// retained rows, byte reservation and staged saved-result blocks before
	// any new-generated output is captured (#30359 review). Running only
	// after the generation quiesced above guarantees no pipeline can still
	// append to the set being discarded.
	if hook := c.proc.GetSessionInfo().RetryDiscardOutput; hook != nil {
		// Attempt-cleanup failures abort the transition: surfacing the
		// error declines this retry instead of rebuilding a replay over
		// output that survived its cleanup (#30359 review). The failed
		// cleanup retains its owner, so terminal statement cleanup can
		// still reach those files.
		if err := hook(); err != nil {
			return err
		}
	}

	topContext := c.proc.GetTopContext()
	// clear the workspace of the failed statement
	if e := c.proc.GetTxnOperator().GetWorkspace().RollbackLastStatement(topContext); e != nil {
		return e
	}
	// Sequence functions update Process-local CURRVAL/LASTVAL state while the
	// statement executes. Those values are published only after a successful
	// statement, so restore the attempt-entry baseline before rebuilding the
	// retry generation. Otherwise a rolled-back value can change LASTVAL or
	// CURRVAL on the retry even when the retried plan never calls that sequence.
	c.restoreSequenceStatementState()
	// The rewind above is a statement-failure boundary: a SETVAL/restart the
	// failed attempt staged (SequenceObligationSet.StageRemoval) never
	// persisted its reposition, so the issued-value protection it hid must
	// come back — mirroring the frontend statement-rollback restore
	// (txn.go). Without this the retried attempt would see the staged
	// boundary as still applied and could re-issue pre-boundary values
	// before SETVAL executes again (#30359 review). Issued-value obligations
	// raised by the failed attempt stay recorded: RollbackLastStatement
	// rewound the workspace but not any observed emissions, so
	// envelope-restored protection only ever produces gaps, never reuse.
	if seqSet := c.proc.GetSequenceObligationSet(); seqSet != nil {
		seqSet.RestoreStaged()
	}

	// increase the statement id
	if e := c.proc.GetTxnOperator().GetWorkspace().IncrStatementID(topContext, false); e != nil {
		return e
	}
	// A retry is a new statement execution generation. Do not let a generated
	// value from the rolled-back attempt win the new attempt's result, and
	// restore the LAST_INSERT_ID this statement started with until the retry
	// generates a replacement value.
	c.proc.SetStatementLastInsertID(0)
	c.proc.SetLastInsertID(c.lastInsertIDBaseline)
	c.proc.ResetODKUResult()

	// clear PostDmlSqlList
	c.proc.GetPostDmlSqlList().Clear()
	// clear stage cache
	c.proc.GetStageCache().Clear()
	return nil
}

func (c *Compile) cancelAndWaitRunningSQL(remoteWait *time.Duration) error {
	topContext := c.proc.GetTopContext()
	if txnOp := c.proc.GetTxnOperator(); txnOp != nil {
		if coordinator, ok := txnOp.(runSQLCoordinatorWithSQL); ok {
			sqlText := c.originSQL
			if sqlText == "" {
				sqlText = c.sql
			}
			if err := measureRetryRemoteWait(remoteWait, func() error {
				return coordinator.CancelAndWaitRunningSQLWithSQL(topContext, c.runSqlToken, sqlText)
			}); err != nil {
				return err
			}
		} else if coordinator, ok := txnOp.(runSQLCoordinator); ok {
			if err := measureRetryRemoteWait(remoteWait, func() error {
				return coordinator.CancelAndWaitRunningSQL(topContext, c.runSqlToken)
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func measureRetryRemoteWait(total *time.Duration, wait func() error) (err error) {
	start := time.Now()
	defer func() {
		elapsed := time.Since(start)
		if total == nil || elapsed <= 0 {
			return
		}
		if *total > time.Duration(math.MaxInt64)-elapsed {
			*total = time.Duration(math.MaxInt64)
			return
		}
		*total += elapsed
	}()
	return wait()
}

// buildRetryCompile starts the next generation. A build or compile failure is
// therefore a terminal outcome of that new attempt instead of disappearing
// into the previous attempt's closing phase.
func (c *Compile) buildRetryCompile(rebuildPlan, safeFallback bool, existingOffset *int) (*Compile, error) {
	ranges := c.takeLoadPromotionRanges()
	topContext := c.proc.GetTopContext()
	if safeFallback {
		rebuildPlan = true
	}
	if !safeFallback && c.capturedExecutionRetryNeedsRebuild() {
		if c.buildFallbackPlanFunc == nil {
			return nil, moerr.NewInternalError(topContext, "captured execution retry has no safe plan rebuild owner")
		}
		rebuildPlan = true
		safeFallback = true
	}
	// Invalidate a completed proof before a different logical generation can be
	// built or observed.
	c.onLoadUniqueIndexPromotionRetry(rebuildPlan)

	// FIXME: the current retry method is quite bad, the overhead is relatively large, and needs to be
	// improved to refresh expression in the future.

	var e error
	// NewCompile installs a fresh tier-2 retry state for a NEW statement, but
	// a retry generation is the SAME logical statement: the sticky retry
	// window and the publication flag must survive the rebuild (design §4 D
	// G1/G2). Carry the existing instance over the reseed instead of letting
	// each retried compilation restart (and so indefinitely extend) the
	// statement's bounded retry window.
	seqRetryState := c.proc.GetSequenceRetryState()
	setup := ImmediateSetup
	labels := c.cnLabel
	if c.executionIntent != nil {
		labels = maps.Clone(labels)
		setup = RetryPreflightSetup
		if existingOffset != nil {
			setup = PreflightSetup
		}
	}
	runC := NewCompile(c.addr, c.db, c.sql, c.tenant, c.uid, c.e, c.proc, c.stmt, c.isInternal, labels, c.startAt, setup)
	runC.indexMaintenanceSpec = c.indexMaintenanceSpec.Clone()
	runC.indexMaintenanceLiterals = append([]string(nil), c.indexMaintenanceLiterals...)
	if seqRetryState != nil {
		c.proc.ReplaceSequenceRetryState(seqRetryState)
	}
	keepRun := false
	releaseRun := func() {
		if c.executionIntent != nil {
			releaseRetryCompile(runC)
		} else {
			runC.Release()
		}
	}
	defer func() {
		if !keepRun && runC != nil {
			releaseRun()
		}
	}()
	if existingOffset != nil {
		runC.TxnOffset = *existingOffset
		runC.txnOffsetPending = false
	}
	runC.temporaryDropRetryStage = c.temporaryDropRetryStage
	runC.temporaryDropRetryActive = c.temporaryDropRetryActive
	runC.preparedJoinDiagnosticFree = c.preparedJoinDiagnosticFree
	runC.groupConcatMaxLenFloor = c.groupConcatMaxLenFloor
	// Executor-owned schema transformations belong to the statement, not to
	// one physical attempt. A retry must install the same catalog shape.
	runC.adjustTableExtraFunc = c.adjustTableExtraFunc
	runC.SetPreparedParamValues(c.preparedParamValues)
	runC.inheritTemporaryDDLPolicy(c)
	runC.inheritLoadUniqueIndexPromotion(c)
	c.bindRetryPlanGeneration(runC, rebuildPlan)
	c.bindLoadUniqueIndexPromotionSnapshot(runC, rebuildPlan)
	runC.resultSink = c.resultSink
	runC.executionGeneration = c.executionGeneration
	runC.createNamePinsAdmitted = c.createNamePinsAdmitted
	c.copyAllocationAccountLifecycleTo(runC)
	runC.SetQuerySchedulingIntent(c.querySchedulingIntent)
	if !safeFallback {
		runC.SetValidatedExecutionIntent(c.executionIntent)
	}
	if !rebuildPlan {
		runC.capturedExecutionTopology = c.capturedExecutionTopology
	}
	runC.SetSchedulingTraceRecorder(c.schedulingTrace)
	runC.SetOriginSQL(c.originSQL)
	planForRetry := c.pn
	if rebuildPlan {
		runC.preparedJoinDiagnosticFree = false
		if safeFallback {
			if c.buildFallbackPlanFunc == nil {
				e = moerr.NewInternalError(topContext, "captured execution retry has no safe plan rebuild owner")
				return nil, e
			}
			planForRetry, e = c.buildFallbackPlanFunc(topContext)
		} else {
			planForRetry, e = c.buildPlanFunc(topContext)
		}
		if e != nil {
			return nil, e
		}
		if safeFallback && plan2.HasCapturedExecutionAccess(planForRetry) {
			e = moerr.NewInternalError(topContext, "unscoped retry retained captured execution")
			return nil, e
		}
		if e = c.validateRetryResultMetadata(topContext, planForRetry); e != nil {
			return nil, e
		}
		if c.preparedJoinDiagnosticFree {
			runC.preparedJoinDiagnosticFree, e = plan2.ProbePreparedJoinParameterDiagnostics(c.proc, planForRetry)
			if e != nil {
				return nil, e
			}
		}
	}
	if c.createNamePinsAdmitted && !sameCreateNameDomain(createTableForNameAdmission(c.pn), createTableForNameAdmission(planForRetry)) {
		e = moerr.NewLockConflictNoCtx()
		return nil, e
	}
	if !rebuildPlan {
		runC.loadPromotionRangeRetry = ranges
	}
	if e = runC.Compile(topContext, planForRetry, c.fill); e != nil {
		if errors.Is(e, ErrExecutionIntentDrift) && !safeFallback {
			offset := runC.TxnOffset
			releaseRun()
			runC = nil
			return c.buildRetryCompile(true, true, &offset)
		}
		return nil, e
	}
	if rebuildPlan {
		// Publish the rebuilt logical plan and its immutable binding together,
		// after physical compilation succeeds. A subsequent ordinary retry must
		// inherit this generation rather than the one that first hit the fence.
		c.pn = planForRetry
		c.lockingReadPlan = runC.lockingReadPlan
		c.capturedExecutionTopology = runC.capturedExecutionTopology
		c.preparedJoinDiagnosticFree = runC.preparedJoinDiagnosticFree
		c.inheritPlanSnapshot(runC)
		// Update c.anal.qry to point to the new plan's Query. This ensures
		// fillPlanNodeAnalyzeInfo uses the correct nodes.
		if qry, ok := planForRetry.Plan.(*plan.Plan_Query); ok && c.anal != nil {
			c.anal.qry = qry.Query
		}
	}
	keepRun = true
	return runC, nil
}

func (c *Compile) validateRetryResultMetadata(
	ctx context.Context,
	rebuilt *plan.Plan,
) error {
	if selectStmt, ok := c.stmt.(*tree.Select); ok && len(selectStmt.IntoVars) > 0 &&
		len(plan2.GetResultColumnsFromPlan(rebuilt)) != len(selectStmt.IntoVars) {
		// SELECT INTO validates arity before the first attempt. Repeat that
		// validation at the definition-retry boundary because an empty rebuilt
		// result never reaches the row callback that also checks arity.
		return moerr.NewWrongNumberOfColumnsInSelect(ctx)
	}
	if !c.resultMetadataFrozen.Load() || sameResultMetadata(c.pn, rebuilt) {
		return nil
	}
	// Returning the definition-change error from buildRetryCompile is terminal
	// for this Run invocation (it is not fed back through canRetry). This avoids
	// executing rows with a schema different from metadata already sent while
	// preserving the client-visible request to retry/reprepare.
	return moerr.NewTxnNeedRetryWithDefChanged(ctx)
}

func sameResultMetadata(left, right *plan.Plan) bool {
	leftColumns := plan2.GetResultColumnsFromPlan(left)
	rightColumns := plan2.GetResultColumnsFromPlan(right)
	if len(leftColumns) != len(rightColumns) {
		return false
	}
	for i := range leftColumns {
		if !proto.Equal(leftColumns[i], rightColumns[i]) {
			return false
		}
	}
	return true
}

func (c *Compile) bindRetryPlanGeneration(runC *Compile, rebuildPlan bool) {
	runC.inheritStringShuffleHashAlgorithm(c)
	if !rebuildPlan {
		runC.inheritPlanSnapshot(c)
		return
	}
	// The retry's rebuilt plan and physical topology form a new generation.
	// Frontend prepared state from the old generation is now ineligible even if
	// rebuilding or running the retry later fails. This applies equally to a
	// cached prepared Compile and to an uncached prepared logical plan.
	c.planGenerationRebuilt = true
}

func (c *Compile) lockReadQueryContext(ctx context.Context, ownerEligible bool) context.Context {
	var lockReadRoot *resource.Root
	// Metadata locks can also occur on ordinary SELECTs. Use the compiled
	// locking-read classification to avoid walking the plan on execution.
	if c.lockingReadPlan && ownerEligible && !c.isInternal {
		if stmt, ok := c.stmt.(*tree.Select); ok && stmt != nil {
			if root := resource.RootFromContext(ctx); root.LockReadEnabled() {
				lockReadRoot = root
			}
		}
	}
	return resource.ContextWithLockReadRoot(ctx, lockReadRoot)
}

// InitPipelineContextToExecuteQuery initializes the context for each pipeline tree.
//
// the entire process must follow these rules:
// 1. the query context can control the context of all pipelines.
// 2. if there's a data transfer between two pipelines, the lifecycle of the sender's context ends with the receiver's termination.
func (c *Compile) InitPipelineContextToExecuteQuery() {
	c.initPipelineContextToExecuteQuery(c.localReadStartup())
}

func (c *Compile) localReadStartup() *fileservice.ReadStartup {
	if c.remoteFragmentCounts == nil {
		c.remoteFragmentCounts = collectRemoteFragmentCounts(c.scopes, c.addr)
	}
	if len(c.remoteFragmentCounts) == 0 {
		return nil
	}
	return new(fileservice.ReadStartup)
}

func (c *Compile) initPipelineContextToExecuteQuery(startup *fileservice.ReadStartup) {
	contextBase := c.proc.Base.GetContextBase()
	contextBase.BuildQueryCtx(c.lockReadQueryContext(c.proc.GetTopContext(), c.resourceAttemptOwnerEligible))
	contextBase.SaveToQueryContext(defines.EngineKey{}, c.e)
	queryContext := contextBase.WithCounterSetToQueryContext(c.counterSet)

	// build pipeline context.
	currentContext := c.proc.BuildPipelineContext(fileservice.WithReadStartup(queryContext, startup))
	if c.recursiveRetirement != nil {
		c.recursiveRetirement.resetForRun()
	}
	for _, pipeline := range c.scopes {
		if pipeline.Proc == nil {
			continue
		}
		c.buildScopeContext(pipeline, currentContext)
	}
}

// initPipelineContextToRetryQuery retains the statement context and determines
// lock observation eligibility from the retry's compiled plan.
func (c *Compile) initPipelineContextToRetryQuery(ownerEligible bool) {
	lastQueryCtx, _ := process.GetQueryCtxFromProc(c.proc)
	contextBase := c.proc.Base.GetContextBase()
	contextBase.BuildQueryCtx(c.lockReadQueryContext(lastQueryCtx, ownerEligible))
	contextBase.SaveToQueryContext(defines.EngineKey{}, c.e)
	queryContext := contextBase.WithCounterSetToQueryContext(c.counterSet)

	// build pipeline context.
	currentContext := c.proc.BuildPipelineContext(fileservice.WithReadStartup(queryContext, c.localReadStartup()))
	if c.recursiveRetirement != nil {
		c.recursiveRetirement.resetForRun()
	}
	for _, pipeline := range c.scopes {
		if pipeline.Proc == nil {
			continue
		}
		c.buildScopeContext(pipeline, currentContext)
	}
}

// CleanPipelineChannelToNextQuery cleans the channel between each pipeline tree for recall / rerun.
// todo: this has not implement now.
//func (c *Compile) CleanPipelineChannelToNextQuery() {
//	// do nothing now.
//}

func (c *Compile) buildScopeContext(s *Scope, parentCtx context.Context) {
	receiverCtx := s.Proc.BuildPipelineContext(parentCtx)

	// RemoteRun retains the root output on this CN. Its children may
	// also be pre-registered here, but are claimed on the executing CN,
	// which supplies its own budget. Lazy branches start independently.
	if s.LazyPreScopes || (s.Magic == Remote && !s.ipAddrMatch(c.addr)) {
		receiverCtx = fileservice.WithReadStartup(receiverCtx, nil)
	}

	// build context for receiver.
	for _, prePipeline := range s.PreScopes {
		c.buildScopeContext(prePipeline, receiverCtx)
	}
}

// ParallelRun keeps the original root context and builds its children anew.
func (c *Compile) setContextForParallelScope(parallelScope *Scope, originalContext context.Context, originalCancel context.CancelCauseFunc) {
	process.ReplacePipelineCtx(parallelScope.Proc, originalContext, originalCancel)

	// build context for data entry.
	for _, prePipeline := range parallelScope.PreScopes {
		c.buildScopeContext(prePipeline, parallelScope.Proc.Ctx)
	}
}

func (c *Compile) AnalyzeExecPlan(runC *Compile, queryResult *util2.RunResult, stats *statistic.StatsInfo, isExplainPhy bool, option *ExplainOption) {
	switch c.pn.Plan.(type) {
	case *plan.Plan_Query:
		c.handleQueryPlanAnalyze(runC, stats)
	case *plan.Plan_Ddl:
		handleDdlPlanAnalyze(runC, stats)
	}
}

func handleDdlPlanAnalyze(runC *Compile, stats *statistic.StatsInfo) {
	if len(runC.scopes) > 0 {
		for i := range runC.scopes {
			if runC.scopes[i].ScopeAnalyzer != nil {
				stats.AddScopePrepareDuration(runC.scopes[i].ScopeAnalyzer.TimeConsumed)
			}
		}
	}
}

func (c *Compile) handleQueryPlanAnalyze(runC *Compile, stats *statistic.StatsInfo) {
	if c.anal.phyPlan == nil || !c.UpdatePreparePhyPlan(runC) {
		c.GenPhyPlan(runC)
	}

	c.fillPlanNodeAnalyzeInfo(stats)
	runC.anal.applyFusedBackfillOutputs(c.anal.qry.Nodes)
}

func (c *Compile) refreshExplainPhyPlanBuffer(runC *Compile, queryResult *util2.RunResult, option *ExplainOption) {
	statsInfo := statistic.StatsInfoFromContext(c.proc.GetTopContext())
	scopes := c.scopes
	if runC != nil && runC != c && len(runC.scopes) > 0 {
		scopes = runC.scopes
	}
	scopeInfo := makeExplainPhyPlanBuffer(scopes, queryResult, statsInfo, c.anal, option)
	c.anal.explainPhyBuffer = scopeInfo
	if runC != nil && runC.anal != nil && runC != c {
		runC.anal.explainPhyBuffer = scopeInfo
	}
}

// Reset the 'StatsInfo' execution related resources in the SQL context before compiling. runOnce
func resetStatsInfoPreRun(stats *statistic.StatsInfo, isInExecutor bool) {
	if !isInExecutor {
		stats.ResetIOAccessTimeConsumption()
		stats.ResetIOMergerTimeConsumption()
		stats.ResetBuildReaderTimeConsumption()
		stats.ResetCompilePreRunOnceDuration()
		stats.ResetCompilePreRunOnceWaitLock()
		stats.ResetScopePrepareDuration()
	}
}
