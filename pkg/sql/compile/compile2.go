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
	"math"
	gotrace "runtime/trace"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/vm"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	txnTrace "github.com/matrixorigin/matrixone/pkg/txn/trace"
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
	c.proc.BeginFoundRowsStatement(statementHasSQLCalcFoundRows(c.stmt))
	var requirements []plan2.PublishedViewBindingRequirement
	if g := c.publishedView; g != nil {
		if g.compiled || g.plan != queryPlan {
			return moerr.NewInternalError(execTopContext, "published view execution cannot compile another plan")
		}
		// A failed admission still consumes this handoff. Restoring the
		// snapshot must not make an earlier authorization reusable.
		g.compiled = true
		if err = g.checkTxn(execTopContext, c.proc.GetTxnOperator()); err != nil {
			return err
		}
		requirements = g.requirements
	}
	var countOwner *plan.Node
	if len(requirements) != 0 {
		countOwner = c.selectFoundRowsOwnerNode(queryPlan.GetQuery())
	}
	streams, err := plan2.ValidatePublishedViewStreamsWithFoundRows(execTopContext, queryPlan.GetQuery(), requirements, countOwner)
	if err != nil {
		return err
	}
	if c.publishedView != nil {
		c.publishedView.streams = streams
	}
	c.beginSchedulingTraceAttempt()

	// clear the last query context to avoid process reuse.
	c.proc.ResetQueryContext()

	// clear the clone txn operator to avoid reuse.
	c.proc.ResetCloneTxnOperator()

	// statistical information record and trace.
	compileStart := time.Now()
	_, task := gotrace.NewTask(context.TODO(), "pipeline.Compile")
	defer func() {
		if e := recover(); e != nil {
			err = moerr.ConvertPanicError(execTopContext, e)
			c.proc.Error(execTopContext, "panic in compile",
				zap.String("sql", commonutil.Abbreviate(c.sql, 500)),
				zap.String("error", err.Error()))
		}
		task.End()
		v2.TxnStatementCompileDurationHistogram.Observe(time.Since(compileStart).Seconds())
	}()

	// Reject unsupported non-blocking lock plans before catalog pre-locks
	// (lockMeta), source/scope construction, or query scheduling can publish work.
	if err = c.validateNonBlockingLockPlan(execTopContext, queryPlan); err != nil {
		return err
	}

	var validateFullText bool
	// trace for pessimistic txn and check if it needs to lock meta table.
	if txnOperator := c.proc.GetTxnOperator(); txnOperator != nil && txnOperator.Txn().IsPessimistic() {
		seq := txnOperator.NextSequence()
		txnTrace.GetService(c.proc.GetService()).AddTxnDurationAction(
			txnOperator,
			client.CompileEvent,
			seq,
			0,
			0,
			err)
		defer func() {
			txnTrace.GetService(c.proc.GetService()).AddTxnDurationAction(
				txnOperator,
				client.CompileEvent,
				seq,
				0,
				time.Since(compileStart),
				err)
		}()

		// check if it needs to lock meta table.
		if qry, ok := queryPlan.Plan.(*plan.Plan_Query); ok {
			switch qry.Query.StmtType {
			case plan.Query_SELECT:
				for _, n := range qry.Query.Nodes {
					if n.NodeType == plan.Node_LOCK_OP {
						c.needLockMeta = true
						break
					}
				}
				// An unresolved MATCH may have been planned before another CN
				// committed CREATE INDEX. Collect the scan tables so the existing
				// metadata lock can force a replan before evaluating the placeholder.
				if !c.needLockMeta && hasUnresolvedFullText(qry.Query) {
					validateFullText = true
					c.needLockMeta = true
				}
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

	// combine top context with some values and replace.
	topContext := context.WithValue(execTopContext, defines.EngineKey{}, c.e)
	topContext = perfcounter.WithCounterSet(topContext, c.counterSet)
	c.proc.ReplaceTopCtx(topContext)

	// from plan to scope.
	c.scopes, err = c.compileScope(queryPlan)
	if validateFullText {
		// The lock keys are now in c.lockMeta. Keep the TP small-extent
		// read hint in Scope.Run exclusive to SELECT with LOCK_OP.
		c.needLockMeta = false
	}
	if err != nil {
		return err
	}
	triggerStatementPlanCompiledFault(c.proc.Ctx, queryPlan)
	if validateFullText {
		fault.TriggerFaultWithContext(c.proc.Ctx, "unresolved-fulltext-plan-compiled")
	}
	// todo: this is redundant.
	for _, s := range c.scopes {
		if len(s.NodeInfo.Addr) == 0 {
			s.NodeInfo.Addr = c.addr
		}
	}

	err = c.proc.GetQueryContextError()
	if err == nil && c.publishedView != nil {
		c.publishedView.ready = true
	}
	return err
}

// The optimizer may retain obsolete filters in Nodes after a successful
// fulltext rewrite. Only inspect the executable graph. Every SourceStep is
// already represented by a root in Steps.
func hasUnresolvedFullText(query *plan.Query) bool {
	var small [64]bool
	visited := small[:]
	if len(query.Nodes) > len(visited) {
		visited = make([]bool, len(query.Nodes))
	}
	var stack [16]int32
	pending := append(stack[:0], query.Steps...)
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
		if nodeContainsUnresolvedFullText(node) {
			return true
		}
		pending = append(pending, node.Children...)
	}
	return false
}

func nodeContainsUnresolvedFullText(node *plan.Node) bool {
	// Inspect runtime expressions, excluding table defaults and catalog metadata.
	for _, expressions := range [][]*plan.Expr{
		node.FilterList, node.ProjectList, node.OnList, node.GroupBy,
		node.AggList, node.WinSpecList, node.TblFuncExprList,
		node.BlockFilterList, node.FillVal, node.TimeWindowPartitionBy,
		{node.Limit, node.Offset, node.Interval, node.Sliding, node.Timestamp,
			node.WEnd, node.SingleJoinDistinctKey},
	} {
		if expressionsContainUnresolvedFullText(expressions) {
			return true
		}
	}
	if orderContainsUnresolvedFullText(node.OrderBy) {
		return true
	}
	if reader := node.IndexReaderParam; reader != nil {
		if orderContainsUnresolvedFullText(reader.OrderBy) || expressionsContainUnresolvedFullText([]*plan.Expr{
			reader.Limit, reader.DistRange.GetLowerBound(), reader.DistRange.GetUpperBound(),
		}) {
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
			if exprContainsUnresolvedFullText(value.GetExpr()) {
				return true
			}
		}
	}
	return false
}

func orderContainsUnresolvedFullText(orders []*plan.OrderBySpec) bool {
	for _, order := range orders {
		if exprContainsUnresolvedFullText(order.GetExpr()) {
			return true
		}
	}
	return false
}

func expressionsContainUnresolvedFullText(exprs []*plan.Expr) bool {
	for _, expr := range exprs {
		if exprContainsUnresolvedFullText(expr) {
			return true
		}
	}
	return false
}

func exprContainsUnresolvedFullText(expr *plan.Expr) bool {
	switch e := expr.GetExpr().(type) {
	case *plan.Expr_F:
		switch e.F.GetFunc().GetObjName() {
		case "fulltext_match", "fulltext_match_score":
			return true
		}
		return expressionsContainUnresolvedFullText(e.F.GetArgs())
	case *plan.Expr_List:
		return expressionsContainUnresolvedFullText(e.List.GetList())
	case *plan.Expr_Sub:
		return exprContainsUnresolvedFullText(e.Sub.GetChild())
	case *plan.Expr_W:
		w := e.W
		return exprContainsUnresolvedFullText(w.GetWindowFunc()) ||
			expressionsContainUnresolvedFullText(w.GetPartitionBy()) ||
			orderContainsUnresolvedFullText(w.GetOrderBy()) ||
			exprContainsUnresolvedFullText(w.GetFrame().GetStart().GetVal()) ||
			exprContainsUnresolvedFullText(w.GetFrame().GetEnd().GetVal())
	}
	return false
}

const indexDDLPlanCompiledFault = "index-ddl-plan-compiled"

// triggerStatementPlanCompiledFault exposes a deterministic boundary between
// planning and pre-pipeline locking for cross-CN schema-change tests. Fault
// injection is disabled in production, so ordinary compilation pays only the
// enabled-state check.
func triggerStatementPlanCompiledFault(ctx context.Context, queryPlan *plan.Plan) {
	if !fault.Status() || queryPlan == nil {
		return
	}
	if queryPlan.GetDdl().GetCreateIndex() != nil {
		fault.TriggerFaultWithContext(ctx, indexDDLPlanCompiledFault)
		return
	}
	for _, action := range queryPlan.GetDdl().GetAlterTable().GetActions() {
		if action.GetAddIndex() != nil {
			fault.TriggerFaultWithContext(ctx, indexDDLPlanCompiledFault)
			return
		}
	}
}

// Run executes the pipeline and returns the result.
func (c *Compile) Run(_ uint64) (queryResult *util2.RunResult, err error) {
	var txnOperator = c.proc.GetTxnOperator()
	// Ordinary INSERT never discards a generated ID. Avoid tracking its
	// input vectors and scanning its final batches for conflict outcomes.
	switch stmt := c.stmt.(type) {
	case *tree.Insert:
		c.proc.SetTrackConflictIDs(len(stmt.OnDuplicateUpdate) != 0)
	case *tree.Replace, *tree.Execute, nil:
		c.proc.SetTrackConflictIDs(true)
	default:
		c.proc.SetTrackConflictIDs(false)
	}
	if g := c.publishedView; g != nil {
		if !g.ready || g.started {
			return nil, moerr.NewInternalError(c.proc.Ctx, "published view execution is single use")
		}
		g.started = true
		if err = g.checkTxn(c.proc.Ctx, txnOperator); err != nil {
			return nil, err
		}
	}

	// init context for pipeline.
	c.proc.ResetQueryContext()
	c.InitPipelineContextToExecuteQuery()
	var runC = c
	// Retry compiles own their caches and retire them in Release, before they
	// return to the pool. Only the original compile remains owned by Run.
	defer c.closeCurrentRolesExecutionCache()

	// record this query to compile service.
	if err = TryMarkQueryRunning(c, txnOperator); err != nil {
		return nil, err
	}
	defer func() {
		MarkQueryDone(c, txnOperator)
	}()

	// the runC is the final object for executing the query, it's not always the same as c because of retry.

	var executeSQL = c.originSQL
	if len(executeSQL) == 0 {
		executeSQL = c.sql
	}

	// track the entire execution lifecycle and release memory after it ends.
	var sequence = uint64(0)
	var writeOffset = uint64(0)
	if txnOperator != nil {
		sequence = txnOperator.NextSequence()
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
			runC.Release()
		}
	}()
	succeeded := false
	defer func() {
		if runC != nil {
			// runOnce joins its local scopes and their remote senders before it
			// returns. Do not cancel unrelated SQL in the same transaction just
			// to publish this attempt's diagnostics.
			runC.finishRunWarnings(succeeded)
			runC.restoreWarningBindings()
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
	txnTrace.GetService(c.proc.GetService()).TxnStatementStart(txnOperator, executeSQL, sequence)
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

		affectRows := 0
		if queryResult != nil {
			affectRows = int(queryResult.AffectRows)
		}
		txnTrace.GetService(c.proc.GetService()).TxnStatementCompleted(
			txnOperator, executeSQL, timeCost, sequence, affectRows, err)

		if _, ok := c.pn.Plan.(*plan.Plan_Ddl); ok {
			c.setHaveDDL(true)
		}
	}()

	// running and retry.
	c.lastInsertIDBaseline = c.proc.GetLastInsertID()
	sequenceBaseline := c.proc.Sequence().Checkpoint()
	var retryTimes = 0
	queryResult = &util2.RunResult{}
	v2.TxnStatementTotalCounter.Inc()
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
	finishAllocationAttempt := func() error {
		if runC != nil {
			runC.closePipelineSpoolsAfterReadersStopped()
			defer runC.endImportMemory()
		}
		// runOnce has joined the local scope tree. View lookups own and close
		// their remote readers before returning; release pins before sealing
		// their allocation account or entering statement rollback/retry.
		var viewErr error
		if runC != nil {
			viewErr = runC.closeODKUPriorData()
		}
		if allocationAttempt == nil {
			return viewErr
		}
		attempt := allocationAttempt
		allocationAttempt = nil
		if runC != nil && runC.allocationAttempt == attempt {
			runC.allocationAttempt = nil
		}
		_, finishErr := attempt.finish()
		return joinAllocationLifecycleErrors(viewErr, finishErr)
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
			hadWarnings := runC != nil && runC.warningBatch.Load() != nil
			if runC != nil {
				runC.finishWarnings(false)
			}
			var panicErr error = moerr.NewInternalError(execTopContext, "panic while executing DML RETURNING")
			if c.resultSink != nil || hadWarnings {
				panicErr = errors.Join(panicErr, c.cancelAndWaitRunningSQL(&attemptRemoteWait))
			}
			if runC != nil {
				panicErr = runC.proc.GroupConcatAttempt().FinishWrites(execTopContext, panicErr)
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
		if runC.proc.IsDataWrite() && hasGroupConcat(runC.pn.GetQuery().GetNodes()) {
			runC.proc.BeginGroupConcatAttempt()
		}
		expressionCount := runC.pn.GetQuery().GetWarningExpressionCount()
		if expressionCount > 0 || runC.needsWriteWarnings() {
			batch := runC.ensureWarningBatch()
			if batch != nil {
				if statementIgnoreEnabled(runC.proc) {
					batch.LimitRetention(64)
				}
				batch.SetExpressionCount(expressionCount)
				runC.bindWarningBatch(batch)
			}
		}
		coordinatorPhaseStart = time.Time{}
		coordinatorPhaseBase = 0
		// Record the time from the beginning of Run to just before runOnce().
		preRunOnceStart := time.Now()
		coordinatorPhaseStart = preRunOnceStart
		coordinatorPhaseBase = carriedPreRunWall
		var preRunWall time.Duration
		// Before compile.runOnce, Reset the 'StatsInfo' execution related resources in context

		// running.
		if runC.remoteFragmentCounts == nil {
			runC.remoteFragmentCounts = collectRemoteFragmentCounts(runC.scopes, runC.addr)
		}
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
		err = runC.beginImportMemory()
		if err == nil {
			err = runC.ensureAllocationAccountLifecycle(exporter)
		}
		if err == nil {
			allocationAttempt, err = runC.beginAllocationAccountAttempt()
		}
		if err == nil {
			err = runC.prePipelineInitializer()
		}
		if err == nil {
			preRunWall = carriedPreRunWall + time.Since(preRunOnceStart)
			attemptPreRunWall = preRunWall
			runC.MessageBoard.BeforeRunonce()
			if !isInExecutor {
				stats.StoreCompilePreRunOnceDuration(time.Since(preRunOnceStart))
			}
			coordinatorPhaseStart = time.Time{}
			coordinatorPhaseBase = 0

			if err = runC.runOnce(); err == nil {
				err = runC.proc.GetQueryContextError()
			}
			if err == nil {
				err = runC.proc.GroupConcatCutError()
			}
			if err == nil {
				if runC.anal != nil {
					runC.anal.retryTimes = retryTimes
				}
				break
			}
		}
		err = runC.proc.GroupConcatAttempt().FinishWrites(execTopContext, err)
		var smaller *importDOPRetryError
		if c.publishedView == nil && errors.As(err, &smaller) {
			if finishErr := finishAllocationAttempt(); finishErr != nil {
				return nil, errors.Join(err, finishErr)
			}
			runC.finishWarnings(false)
			runC.restoreWarningBindings()
			if runC != c {
				runC.Release()
			}
			runC, err = c.recompileImportMemory(execTopContext, smaller.next)
			if err != nil {
				return nil, err
			}
			runC.InitPipelineContextToRetryQuery()
			continue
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

		c.fatalLog(retryTimes, err)
		if !c.canRetry(err) {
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
		runC.finishWarnings(false)
		defChanged := moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged)
		forcePreMode := moerr.IsMoErrCode(err, moerr.ErrVectorNeedRetryWithPreMode)
		if forcePreMode {
			// NOTE: This in-place modification of the AST will persist if the statement
			// is part of a prepared statement. This is generally desirable as it
			// avoids re-triggering adaptive mode logic on subsequent executions.
			updated := rewriteAutoModeToPre(c.stmt)
			if !updated {
				// If no explicit 'auto' was rewritten, but we got a retry request,
				// it means it was implicit auto mode (from session variable).
				// We force the AST to 'pre' mode to rebuild the plan correctly.
				if !forceModePre(c.stmt) {
					logutil.Warnf("Failed to force 'pre' mode on AST during retry: SQL=%s", c.sql)
				}
			}
			// Force rebuild of physical plan for explain analyze after rewrite.
			if c.anal != nil {
				c.anal.phyPlan = nil
				c.anal.remotePhyPlans = nil
				c.anal.explainPhyBuffer = nil
			}
		}

		retryTransitionStart := time.Now()
		coordinatorPhaseStart = retryTransitionStart
		coordinatorPhaseBase = preRunWall
		transitionErr := c.prepareRetryTransition(&attemptRemoteWait, sequenceBaseline)
		runC.restoreWarningBindings()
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

		nextRunC, buildErr := c.buildRetryCompile(defChanged || forcePreMode)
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
		runC.executionGeneration = c.executionGeneration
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
		runC.InitPipelineContextToRetryQuery()
		carriedPreRunWall = time.Since(attemptStart)
		attemptPreRunWall = carriedPreRunWall
		coordinatorPhaseStart = time.Time{}
		coordinatorPhaseBase = 0
	}
	// Any subsequent failure (including Adjust, analysis or SealAttempt)
	// must release staged outputs without publishing them.
	writes := runC.proc.GroupConcatAttempt()
	defer func() {
		if err != nil {
			err = writes.FinishWrites(execTopContext, err)
		}
	}()
	queryResult.AffectRows = runC.getAffectedRows()
	if runC.updateChanged != nil {
		queryResult.SetUpdateRows(queryResult.AffectRows, runC.updateChanged.Load(), runC.clientFoundRows)
	}
	if runC.odkuResult != nil {
		var rows util2.ODKURows
		rows, err = runC.odkuResult.result()
		if err != nil {
			err = writes.FinishWrites(execTopContext, err)
			err = joinAllocationLifecycleErrors(err, finishAllocationAttempt())
			err = abortSinkAttempt(err)
			finishCurrentAttempt(false)
			return nil, err
		}
		queryResult.SetODKURows(rows, runC.clientFoundRows)
	}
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
			err = writes.FinishWrites(execTopContext, err)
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
	// Validate and close the allocation account before irreversible writer
	// publication. Staged writers are joined immediately afterward, while their
	// counters and terminal wait are still merged into the live analyzers before
	// resourceRecorder.finishAttempt takes its final snapshot.
	if err = runC.proc.GetQueryContextError(); err != nil {
		err = writes.FinishWrites(execTopContext, err)
		err = joinAllocationLifecycleErrors(err, finishAllocationAttempt())
		err = abortSinkAttempt(err)
		finishCurrentAttempt(false)
		return nil, err
	}
	if terminalErr := finishAllocationAttempt(); terminalErr != nil {
		err = writes.FinishWrites(execTopContext, terminalErr)
		err = joinAllocationLifecycleErrors(terminalErr, err)
		err = abortSinkAttempt(err)
		finishCurrentAttempt(false)
		return nil, err
	}
	if err = runC.proc.GetQueryContextError(); err != nil {
		err = writes.FinishWrites(execTopContext, err)
		err = abortSinkAttempt(err)
		finishCurrentAttempt(false)
		return nil, err
	}
	if err = writes.FinishWrites(execTopContext, nil); err != nil {
		err = abortSinkAttempt(err)
		finishCurrentAttempt(false)
		return nil, err
	}
	if err = runC.proc.GetQueryContextError(); err != nil {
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

	if err = runC.proc.GetQueryContextError(); err != nil {
		return nil, err
	}
	succeeded = true
	return queryResult, nil
}

func releaseRetryCompile(c *Compile) {
	proc := c.proc
	prepareParams := proc.DetachPrepareParams()
	defer proc.RestorePrepareParams(prepareParams)
	c.Release()
}

// rewriteAutoModeToPre recursively traverses the AST and rewrites 'mode=auto' to 'mode=pre'
// in the RankOption of vector search queries.
// NOTE: RankOption is configured at the top-level SQL, so deep traversal here is defensive.
//
// This function is called when the adaptive mode (auto) determines that post-filter mode
// returns empty results and a retry with pre-filter mode is needed.
//
// The rewrite is performed in-place on the AST, so the same statement can be re-compiled
// with the updated mode setting.
//
// Parameters:
//   - stmt: The SQL statement AST to rewrite
//
// Returns:
//   - true if any 'mode=auto' was found and rewritten to 'mode=pre'
//   - false if no rewrite was performed (no explicit 'auto' mode found)
func rewriteAutoModeToPre(stmt tree.Statement) bool {
	switch s := stmt.(type) {
	case *tree.Select:
		return rewriteAutoModeInSelect(s)
	case *tree.ExplainStmt:
		return rewriteAutoModeToPre(s.Statement)
	case *tree.ExplainAnalyze:
		return rewriteAutoModeToPre(s.Statement)
	case *tree.ExplainPhyPlan:
		return rewriteAutoModeToPre(s.Statement)
	case *tree.ExplainFor:
		return rewriteAutoModeToPre(s.Statement)
	case *tree.Insert:
		return rewriteAutoModeInSelect(s.Rows)
	case *tree.Replace:
		return rewriteAutoModeInSelect(s.Rows)
	default:
		return false
	}
}

// forceModePre forces the AST to use 'pre' mode even when no explicit mode was specified.
//
// This function is called when auto mode was enabled via session variable (implicit)
// rather than explicit SQL option, and we need to rebuild the plan with pre-filter mode.
// Unlike rewriteAutoModeToPre, this function will set 'mode=pre' regardless of the
// current mode value, creating the RankOption structure if it doesn't exist.
//
// Parameters:
//   - stmt: The SQL statement AST to modify
//
// Returns:
//   - true if the mode was successfully set to 'pre'
//   - false if the statement type doesn't support RankOption
func forceModePre(stmt tree.Statement) bool {
	var sel *tree.Select
	switch s := stmt.(type) {
	case *tree.Select:
		sel = s
	case *tree.ExplainStmt:
		return forceModePre(s.Statement)
	case *tree.ExplainAnalyze:
		return forceModePre(s.Statement)
	case *tree.ExplainPhyPlan:
		return forceModePre(s.Statement)
	case *tree.ExplainFor:
		return forceModePre(s.Statement)
	case *tree.Insert:
		sel = s.Rows
	case *tree.Replace:
		sel = s.Rows
	default:
		return false
	}

	if sel == nil {
		return false
	}
	if sel.RankOption == nil {
		sel.RankOption = &tree.RankOption{
			Option: map[string]string{"mode": "pre"},
		}
	} else {
		if sel.RankOption.Option == nil {
			sel.RankOption.Option = map[string]string{"mode": "pre"}
		} else {
			sel.RankOption.Option["mode"] = "pre"
		}
	}
	return true
}

// rewriteAutoModeInSelect rewrites 'mode=auto' to 'mode=pre' in a Select statement.
// It checks both the top-level RankOption and recursively processes nested subqueries.
func rewriteAutoModeInSelect(sel *tree.Select) bool {
	if sel == nil {
		return false
	}
	updated := false
	// Check and rewrite the RankOption at the current Select level
	if sel.RankOption != nil && sel.RankOption.Option != nil {
		if mode, ok := sel.RankOption.Option["mode"]; ok && strings.EqualFold(mode, "auto") {
			sel.RankOption.Option["mode"] = "pre"
			updated = true
		}
	}
	// Recursively process nested select statements (subqueries)
	if sel.Select != nil {
		if rewriteAutoModeInSelectStatement(sel.Select) {
			updated = true
		}
	}
	return updated
}

// rewriteAutoModeInSelectStatement recursively processes different types of SelectStatement nodes.
// This handles Select, ParenSelect (parenthesized selects), UnionClause, and SelectClause.
func rewriteAutoModeInSelectStatement(stmt tree.SelectStatement) bool {
	switch s := stmt.(type) {
	case *tree.Select:
		return rewriteAutoModeInSelect(s)
	case *tree.ParenSelect:
		return rewriteAutoModeInSelect(s.Select)
	case *tree.UnionClause:
		// Process both sides of UNION/INTERSECT/EXCEPT
		updated := rewriteAutoModeInSelectStatement(s.Left)
		if rewriteAutoModeInSelectStatement(s.Right) {
			updated = true
		}
		return updated
	case *tree.SelectClause:
		return rewriteAutoModeInSelectClause(s)
	default:
		return false
	}
}

// rewriteAutoModeInSelectClause processes a SelectClause by checking its FROM clause
// for subqueries that may contain vector search with auto mode.
func rewriteAutoModeInSelectClause(clause *tree.SelectClause) bool {
	if clause == nil || clause.From == nil {
		return false
	}
	updated := false
	for _, tbl := range clause.From.Tables {
		if rewriteAutoModeInTableExpr(tbl) {
			updated = true
		}
	}
	return updated
}

// rewriteAutoModeInTableExpr recursively processes table expressions to find subqueries.
// This handles Subquery, JoinTableExpr, ApplyTableExpr, ParenTableExpr, AliasedTableExpr,
// and StatementSource (for derived tables).
func rewriteAutoModeInTableExpr(expr tree.TableExpr) bool {
	switch t := expr.(type) {
	case *tree.Subquery:
		return rewriteAutoModeInSelectStatement(t.Select)
	case *tree.JoinTableExpr:
		updated := false
		if t.Left != nil {
			updated = rewriteAutoModeInTableExpr(t.Left)
		}
		if t.Right != nil {
			updated = rewriteAutoModeInTableExpr(t.Right) || updated
		}
		return updated
	case *tree.ApplyTableExpr:
		updated := false
		if t.Left != nil {
			updated = rewriteAutoModeInTableExpr(t.Left)
		}
		if t.Right != nil {
			updated = rewriteAutoModeInTableExpr(t.Right) || updated
		}
		return updated
	case *tree.ParenTableExpr:
		return rewriteAutoModeInTableExpr(t.Expr)
	case *tree.AliasedTableExpr:
		return rewriteAutoModeInTableExpr(t.Expr)
	case *tree.StatementSource:
		return rewriteAutoModeToPre(t.Statement)
	default:
		return false
	}
}

// prepareRetryTransition quiesces the failed generation and advances its
// transaction workspace. It is charged to the attempt that requested retry.
func (c *Compile) prepareRetryTransition(remoteWait *time.Duration, sequenceBaseline process.SequenceCheckpoint) error {
	v2.TxnStatementRetryCounter.Inc()
	c.proc.GetTxnOperator().GetWorkspace().IncrSQLCount()
	if err := c.cancelAndWaitRunningSQL(remoteWait); err != nil {
		return err
	}

	topContext := c.proc.GetTopContext()
	// clear the workspace of the failed statement
	if e := c.proc.GetTxnOperator().GetWorkspace().RollbackLastStatement(topContext); e != nil {
		return e
	}

	// increase the statement id
	if e := c.proc.GetTxnOperator().GetWorkspace().IncrStatementID(topContext, false); e != nil {
		return e
	}
	// A retry is a new statement execution generation. Do not let a generated
	// value from the rolled-back attempt win the new attempt's result, and
	// restore the LAST_INSERT_ID this statement started with until the retry
	// generates a replacement value.
	c.proc.ResetStatementInsertIDs()
	c.proc.SetLastInsertID(c.lastInsertIDBaseline)
	c.proc.Sequence().Restore(sequenceBaseline)
	c.proc.BeginFoundRowsStatement(statementHasSQLCalcFoundRows(c.stmt))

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
func (c *Compile) buildRetryCompile(defChanged bool) (*Compile, error) {
	topContext := c.proc.GetTopContext()

	// FIXME: the current retry method is quite bad, the overhead is relatively large, and needs to be
	// improved to refresh expression in the future.

	var e error
	runC := NewCompile(c.addr, c.db, c.sql, c.tenant, c.uid, c.e, c.proc, c.stmt, c.isInternal, c.cnLabel, c.startAt)
	runC.resultSink = c.resultSink
	runC.clientFoundRows = c.clientFoundRows
	runC.preparedGroupConcatMaxLen = c.preparedGroupConcatMaxLen
	runC.lowerCaseTableNames = c.lowerCaseTableNames
	runC.generatedDecimalReconcile = c.generatedDecimalReconcile
	runC.generatedDecimalRepairGuard = c.generatedDecimalRepairGuard
	runC.alterCopyReplanner = c.alterCopyReplanner
	runC.disableLock = c.disableLock
	runC.executionGeneration = c.executionGeneration
	runC.resourceAttemptOwnerEligible = c.resourceAttemptOwnerEligible
	c.copyAllocationAccountLifecycleTo(runC)
	runC.SetQuerySchedulingIntent(c.querySchedulingIntent)
	runC.SetSchedulingTraceRecorder(c.schedulingTrace)
	runC.importMemoryPrepared = c.isPrepare || c.importMemoryPrepared
	runC.SetOriginSQL(c.originSQL)
	defer func() {
		if recovered := recover(); recovered != nil {
			runC.Release()
			panic(recovered)
		}
		if e != nil {
			runC.Release()
		}
	}()
	if defChanged {
		var pn *plan2.Plan
		pn, e = c.buildPlanFunc(topContext)
		if e != nil {
			return nil, e
		}
		c.pn = pn
		// Update c.anal.qry to point to the new plan's Query
		// This ensures fillPlanNodeAnalyzeInfo uses the correct nodes
		if qry, ok := pn.Plan.(*plan.Plan_Query); ok && c.anal != nil {
			c.anal.qry = qry.Query
		}
	}
	if e = runC.Compile(topContext, c.pn, c.fill); e != nil {
		return nil, e
	}
	return runC, nil
}

func (c *Compile) lockReadQueryContext(ctx context.Context) context.Context {
	var lockReadRoot *resource.Root
	root := resource.RootFromContext(ctx)
	if root.LockReadEnabled() && c.resourceAttemptOwnerEligible && !c.isInternal {
		if stmt, ok := c.stmt.(*tree.Select); ok && stmt != nil {
			if query := c.pn.GetQuery(); query != nil && query.StmtType == plan.Query_SELECT {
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
	contextBase := c.proc.Base.GetContextBase()
	contextBase.BuildQueryCtx(c.lockReadQueryContext(c.proc.GetTopContext()))
	contextBase.SaveToQueryContext(defines.EngineKey{}, c.e)
	queryContext := contextBase.WithCounterSetToQueryContext(c.counterSet)
	queryContext = c.installCurrentRolesExecutionCache(queryContext)

	// build pipeline context.
	currentContext := c.proc.BuildPipelineContext(queryContext)
	for _, pipeline := range c.scopes {
		if pipeline.Proc == nil {
			continue
		}
		pipeline.buildContextFromParentCtx(currentContext)
	}
}

// InitPipelineContextToRetryQuery rebuilds the pipeline contexts from the
// current query context, which Compile may have reset to the top context.
func (c *Compile) InitPipelineContextToRetryQuery() {
	lastQueryCtx, _ := process.GetQueryCtxFromProc(c.proc)
	contextBase := c.proc.Base.GetContextBase()
	contextBase.BuildQueryCtx(c.lockReadQueryContext(lastQueryCtx))
	contextBase.SaveToQueryContext(defines.EngineKey{}, c.e)
	queryContext := contextBase.WithCounterSetToQueryContext(c.counterSet)
	queryContext = c.installCurrentRolesExecutionCache(queryContext)

	// build pipeline context.
	currentContext := c.proc.BuildPipelineContext(queryContext)
	for _, pipeline := range c.scopes {
		if pipeline.Proc == nil {
			continue
		}
		pipeline.buildContextFromParentCtx(currentContext)
	}
}

// CleanPipelineChannelToNextQuery cleans the channel between each pipeline tree for recall / rerun.
// todo: this has not implement now.
//func (c *Compile) CleanPipelineChannelToNextQuery() {
//	// do nothing now.
//}

// buildContextFromParentCtx build the context for the pipeline tree.
// the input parameter is the whole tree's parent context.
func (s *Scope) buildContextFromParentCtx(parentCtx context.Context) {
	receiverCtx := s.Proc.BuildPipelineContext(parentCtx)

	// build context for receiver.
	for _, prePipeline := range s.PreScopes {
		prePipeline.buildContextFromParentCtx(receiverCtx)
	}
}

// setContextForParallelScope set the context for the parallel scope.
// the difference between this function and the buildContextFromParentCtx is we won't rebuild the context for top scope.
//
// parallel scope is a special scope generated by the scope.ParallelRun.
func setContextForParallelScope(parallelScope *Scope, originalContext context.Context, originalCancel context.CancelCauseFunc) {
	process.ReplacePipelineCtx(parallelScope.Proc, originalContext, originalCancel)

	// build context for data entry.
	for _, prePipeline := range parallelScope.PreScopes {
		prePipeline.buildContextFromParentCtx(parallelScope.Proc.Ctx)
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

// installCurrentRolesExecutionCache gives each physical execution its own entry.
func (c *Compile) installCurrentRolesExecutionCache(ctx context.Context) context.Context {
	c.closeCurrentRolesExecutionCache()
	found := false
	for _, root := range c.scopes {
		if walkScopeTree(root, func(s *Scope) bool {
			_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
				if tf, ok := op.(*table_function.TableFunction); ok && tf.FuncName == "mo_current_roles" {
					found = true
				}
				return nil
			})
			return found
		}) {
			break
		}
	}
	if found {
		c.currentRolesCache = table_function.NewCurrentRolesExecutionCache(ctx)
	}
	// Mask an inherited cache even if this execution has no role function.
	if found || table_function.HasCurrentRolesExecutionCache(ctx) {
		return table_function.WithCurrentRolesExecutionCache(ctx, c.currentRolesCache)
	}
	return ctx
}

func (c *Compile) closeCurrentRolesExecutionCache() {
	if c.currentRolesCache != nil {
		c.currentRolesCache.Close()
		c.currentRolesCache = nil
	}
}
