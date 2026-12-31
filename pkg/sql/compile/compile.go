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

package compile

import (
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/parquet-go/parquet-go"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	icebergio "github.com/matrixorigin/matrixone/pkg/iceberg/io"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/apply"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/deletion"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/fill"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/insert"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersect"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersectall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergeblock"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergecte"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergedelete"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergerecursive"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/minus"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mongoscan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/multi_update"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/output"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/sample"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/updateunique"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/crt"
	sqldatastream "github.com/matrixorigin/matrixone/pkg/sql/datastream"
	"github.com/matrixorigin/matrixone/pkg/sql/foreignext"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	txnTrace "github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
)

// Note: Now the cost going from stat is actually the number of rows, so we can only estimate a number for the size of each row.
// The current insertion of around 200,000 rows triggers cn to write s3 directly
const (
	DistributedThreshold         uint64 = 10 * mpool.MB
	SingleLineSizeEstimate       uint64 = 300 * mpool.B
	shuffleChannelBufferSize            = 32
	loadWriteS3ParallelSizeLimit        = 4

	NoAccountId = -1
)

var (
	cantCompileForPrepareErr = moerr.NewCantCompileForPrepareNoCtx()
)

// NewCompile is used to new an object of compile
func NewCompile(
	addr, db, sql, tenant, uid string,
	e engine.Engine,
	proc *process.Process,
	stmt tree.Statement,
	isInternal bool,
	cnLabel map[string]string,
	startAt time.Time,
) *Compile {
	c := allocateNewCompile(proc)

	c.e = e
	c.db = db
	c.tenant = tenant
	c.uid = uid
	c.sql = sql
	c.proc.SetMessageBoard(c.MessageBoard)
	c.stmt = stmt
	// Non-frontend callers can supply a bare process. Establish the same
	// policy as prepared and internal execution before binding pipelines.
	if name, query, _ := proc.GetStmtProfile().GetStatementRuntimeProfile(); name == "" && query == "" {
		BindStatementRuntimeProfile(proc, stmt)
	}
	c.addr = addr
	c.isInternal = isInternal
	c.cnLabel = cloneCNLabels(cnLabel)
	// SessionInfo is shared by local child processes and serialized for remote
	// scopes. Keep a separate snapshot because Compile.Release clears cnLabel.
	c.proc.Base.SessionInfo.CNLabels = cloneCNLabels(cnLabel)
	c.proc.Base.SessionInfo.QuerySchedulingIntent = schedule.SchedulingIntent{}
	c.startAt = startAt
	c.disableRetry = false
	c.retryTimes = 0
	c.ncpu = system.GoMaxProcs()
	c.lockMeta = NewLockMeta()
	// TODO: The action of updating the WriteOffset logic should be executed in the `func (c *Compile) Run(_ uint64)` method.
	// However, considering that the delay ranges are not completed yet, the UpdateSnapshotWriteOffset() and
	// the assignment of `Compile.TxnOffset` should be moved into the `func (c *Compile) Run(_ uint64)` method in the later stage.
	c.TxnOffset = txnOffsetOfCompile(c.proc)
	return c
}

// txnOffsetOfCompile returns the workspace write offset a new compile reads
// with. Compiling a user statement advances the statement boundary of the
// workspace and reads with it. An internal sub-sql of the current statement
// (DisableIncrStatement, marked on the process) instead captures the current
// end of the workspace — it reads everything its caller has written so far,
// but it opens no statement, so it must not advance the shared boundary:
// moving the boundary mid-statement breaks the positional visibility of the
// caller's workspace entries (issue #25557).
func txnOffsetOfCompile(proc *process.Process) int {
	op := proc.GetTxnOperator()
	if op == nil {
		return 0
	}
	ws := op.GetWorkspace()
	if proc.IncrStatementDisabled() {
		return int(ws.WriteOffset())
	}
	ws.UpdateSnapshotWriteOffset()
	return ws.GetSnapshotWriteOffset()
}

func (c *Compile) Release() {
	c.releaseToPool(nil)
}

func (c *Compile) releaseToPool(pool reuse.Pool[Compile, *Compile]) {
	if c == nil {
		return
	}
	c.closeCurrentRolesExecutionCache()
	c.SetSchedulingTraceRecorder(nil)
	if c.proc != nil {
		c.proc.ResetQueryContext()
		c.proc.ResetCloneTxnOperator()
	}
	doCompileRelease(c, pool)
}

func (c *Compile) TypeName() string {
	return "compile.Compile"
}

func (c *Compile) GetMessageCenter() *message.MessageCenter {
	if c == nil || c.e == nil {
		return nil
	}
	m := c.e.GetMessageCenter()
	if m != nil {
		mc, ok := m.(*message.MessageCenter)
		if ok {
			return mc
		}
	}
	return nil
}

// GetPlan returns the current plan of the Compile.
// This is useful for getting the latest plan after a retry.
func (c *Compile) GetPlan() *plan.Plan {
	if c == nil {
		return nil
	}
	return c.pn
}

func (c *Compile) Reset(proc *process.Process, startAt time.Time, fill func(*batch.Batch, *perfcounter.CounterSet) error, sql string) error {
	if c.publishedView != nil {
		return moerr.NewInternalError(proc.Ctx, "published view execution cannot be reset")
	}
	c.closeCurrentRolesExecutionCache()
	c.finishWarnings(false)
	c.restoreWarningBindings()
	// clean up the process for a new query.
	proc.ResetQueryContext()
	proc.ResetCloneTxnOperator()
	proc.BeginFoundRowsStatement(statementHasSQLCalcFoundRows(c.stmt))
	c.warningMu.Lock()
	c.proc = proc
	c.warningClosed = false
	c.warningMu.Unlock()

	c.fill = fill
	c.sql = sql
	c.affectRows.Store(0)
	if c.updateChanged != nil {
		c.updateChanged.Store(0)
	}
	c.executionGeneration = 0
	c.retryTimes = 0
	c.anal.Reset(c.isPrepare, c.IsTpQuery())

	if c.lockMeta != nil {
		c.lockMeta.reset(c.proc)
	}
	if err := refreshGroupConcatMaxLen(c.scopes, proc, c.isPrepare, c.preparedGroupConcatMaxLen); err != nil {
		return err
	}
	rejectZeroTemporal, err := util.RejectZeroTemporalWritePolicy(proc)
	if err != nil {
		return err
	}
	for _, s := range c.scopes {
		if err = s.reset(c, rejectZeroTemporal); err != nil {
			return err
		}
	}

	c.resetFilterExprExecutors()

	c.MessageBoard = c.MessageBoard.Reset()
	proc.SetMessageBoard(c.MessageBoard)
	c.remoteFragmentCounts = nil
	c.remoteExecutionID = uuid.Nil
	c.counterSet.Reset()

	for _, f := range c.fuzzys {
		f.reset()
	}
	c.startAt = startAt
	c.TxnOffset = txnOffsetOfCompile(c.proc)
	if c.proc.GetTxnOperator() != nil {
		// all scopes should update the txn offset, or the reader will receive a 0 txnOffset,
		// that cause a dml statement can not see the previous statements' operations.
		if len(c.scopes) > 0 {
			for i := range c.scopes {
				UpdateScopeTxnOffset(c.scopes[i], c.TxnOffset)
			}
		}
	}

	// A reused prepared pipeline runs directly after Reset. Only retries compile
	// again, so the cached placement is this execution's first real attempt.
	c.beginSchedulingTraceAttempt()
	if c.queryPlacement.Reason != "" {
		c.recordQuerySchedulingTrace(c.queryPlacement)
	}
	return nil
}

func UpdateScopeTxnOffset(scope *Scope, txnOffset int) {
	scope.TxnOffset = txnOffset
	for i := range scope.PreScopes {
		UpdateScopeTxnOffset(scope.PreScopes[i], txnOffset)
	}
}

func (c *Compile) clear() {
	defer c.endImportMemory()
	c.finishWarnings(false)
	c.restoreWarningBindings()
	if c.anal != nil {
		c.anal.release()
	}
	// The attempt owns references to allocation-aware operators. Finalize it
	// before Scope.release returns those operators to reuse pools; otherwise a
	// defensive cleanup path could clear an already-reset or reused owner.
	if err := c.finishAllocationAccountAttempt(); err != nil {
		logutil.Errorf("allocation account terminal cleanup failed: %v", err)
	}
	for i := range c.scopes {
		c.scopes[i].release()
	}
	for i := range c.fuzzys {
		c.fuzzys[i].release()
	}

	c.MessageBoard = c.MessageBoard.Reset()
	c.fuzzys = c.fuzzys[:0]
	c.scopes = c.scopes[:0]
	c.pn = nil
	c.publishedView = nil
	c.disableRetry = false
	c.fill = nil
	c.resultSink = nil
	c.executionGeneration = 0
	c.retryTimes = 0
	c.affectRows.Store(0)
	c.updateChanged = nil
	c.addr = ""
	c.db = ""
	c.tenant = ""
	c.uid = ""
	c.sql = ""
	c.originSQL = ""
	c.anal = nil
	c.e = nil

	if c.lockMeta != nil {
		c.lockMeta.clear(c.proc)
		c.lockMeta = nil
	}

	_ = c.closeODKUPriorData()

	c.proc.Free()
	c.warningMu.Lock()
	c.proc = nil
	c.warningMu.Unlock()

	c.cnList = c.cnList[:0]
	c.queryPlacement = schedule.QueryDecision{}
	c.querySchedulingIntent = schedule.SchedulingIntent{}
	c.schedulingTrace = nil
	c.schedulingAttempt = 0
	c.stmt = nil
	c.startAt = time.Time{}
	c.needLockMeta = false
	c.isInternal = false
	c.clientFoundRows = false
	c.resourceAttemptOwnerEligible = false
	c.allocationAccountRegistry = nil
	c.allocationAccountLimit = 0
	c.allocationControllerProvider = nil
	c.allocationTerminalExporter = nil
	c.allocationAccountOwners = nil
	c.allocationAttempt = nil
	c.remoteFragmentCounts = nil
	c.remoteExecutionID = uuid.Nil
	c.isPrepare = false
	c.preparedGroupConcatMaxLen = 0
	c.importMemoryPrepared = false
	c.hasMergeOp = false
	c.needBlock = false
	c.ignorePublish = false
	c.alterCopyLineageReplacement = false
	c.adjustTableExtraFunc = nil
	c.lowerCaseTableNames = nil
	c.generatedDecimalReconcile = nil
	c.generatedDecimalRepairGuard = nil
	c.alterCopyReplanner = nil
	c.disableDropAutoIncrement = false
	c.keepAutoIncrement = 0
	c.keepAutoIncrementEpoch = 0
	c.replacementTable = defines.TableIdentity{}
	c.lastInsertIDBaseline = 0
	c.disableLock = false
	c.skipIndexTaskRegistration = false
	c.icebergScanPlanner = nil

	c.freeFilterExprExecutors()

	for k := range c.lockTables {
		delete(c.lockTables, k)
	}
	for k := range c.nodeRegs {
		delete(c.nodeRegs, k)
	}
	for k := range c.stepRegs {
		delete(c.stepRegs, k)
	}
	for k := range c.materializedSinkScanNodes {
		delete(c.materializedSinkScanNodes, k)
	}
	c.odkuWriterSources = nil
	c.odkuResult = nil
	for k, source := range c.materializedSources {
		source.Close()
		delete(c.materializedSources, k)
	}
	for k := range c.materializedReaderIDs {
		delete(c.materializedReaderIDs, k)
	}
	for k := range c.cnLabel {
		delete(c.cnLabel, k)
	}
}

func (c *Compile) addAllAffectedRows(s *Scope) {
	for _, ps := range s.PreScopes {
		c.addAllAffectedRows(ps)
	}
	c.addAffectedRows(s.affectedRows())
}

func (c *Compile) addAffectedRows(n uint64) {
	c.affectRows.Add(n)
}

func (c *Compile) setAffectedRows(n uint64) {
	c.affectRows.Store(n)
}

func (c *Compile) getAffectedRows() uint64 {
	affectRows := c.affectRows.Load()
	return affectRows
}

func (c *Compile) run(s *Scope) error {
	if s == nil {
		return nil
	}

	switch s.Magic {
	case Normal:
		err := s.Run(c)
		if err != nil {
			return err
		}

		c.addAffectedRows(s.affectedRows())
		return nil
	case Merge, MergeInsert:
		err := s.MergeRun(c)
		if err != nil {
			return err
		}

		c.addAffectedRows(s.affectedRows())
		return nil
	case MergeDelete:
		err := s.MergeRun(c)
		if err != nil {
			return err
		}
		mergeArg := s.RootOp.(*mergedelete.MergeDelete)
		if mergeArg.AddAffectedRows {
			c.addAffectedRows(mergeArg.GetAffectedRows())
		}
		return nil
	case Remote:
		err := s.RemoteRun(c)
		//@FIXME not a good choice after all DML refactor finish
		if _, ok := s.RootOp.(*multi_update.MultiUpdate); ok {
			for _, ps := range s.PreScopes {
				c.addAllAffectedRows(ps)
			}
		}
		c.addAffectedRows(s.affectedRows())
		return err
	case CreateDatabase:
		return s.CreateDatabase(c)
	case DropDatabase:
		err := s.DropDatabase(c)
		if err != nil {
			return err
		}
		return nil
	case CreateTable:
		return s.CreateTable(c)
	case CreatePitr:
		return s.CreatePitr(c)
	case CreateCDC:
		return s.CreateCDC(c)
	case CreateView:
		return s.CreateView(c)
	case AlterView:
		return s.AlterView(c)
	case AlterTable:
		return s.AlterTable(c)
	case RenameTable:
		return s.RenameTable(c)
	case DropTable:
		return s.DropTable(c)
	case DropPitr:
		return s.DropPitr(c)
	case DropCDC:
		return s.DropCDC(c)
	case DropSequence:
		return s.DropSequence(c)
	case CreateSequence:
		return s.CreateSequence(c)
	case AlterSequence:
		return s.AlterSequence(c)
	case CreateIndex:
		return s.CreateIndex(c)
	case DropIndex:
		return s.DropIndex(c)
	case TruncateTable:
		return s.TruncateTable(c)
	case TableClone:
		return s.TableClone(c)
	}
	return nil
}

// isRetryErr if the error is ErrTxnNeedRetry and the transaction is RC isolation, we need to retry t
// he statement
func (c *Compile) isRetryErr(err error) bool {
	return (moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) ||
		moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged)) &&
		c.proc.GetTxnOperator().Txn().IsRCIsolation()
}

type scopeRunResult struct {
	err        error
	ctx        context.Context
	queryCtx   context.Context
	classified bool // The execution owner classified the error before cleanup.
}

func newScopeRunResult(err error, scope *Scope) scopeRunResult {
	if scope == nil {
		return scopeRunResult{err: err}
	}
	switch scope.Magic {
	case Normal, Merge, MergeInsert, MergeDelete, Remote:
		return scopeRunResult{err: err, classified: true}
	}
	return newScopeRunResultForProcess(err, scope.Proc)
}

func newScopeRunResultForProcess(err error, proc *process.Process) scopeRunResult {
	result := scopeRunResult{err: err}
	if proc == nil {
		return result
	}
	result.ctx = proc.Ctx
	result.queryCtx = proc.QueryContext()
	return result
}

func (r scopeRunResult) resolveCancelCause() (scopeRunResult, bool) {
	if r.classified {
		return r, r.err != nil
	}
	var normalized bool
	r.err, normalized = process.ResolvePipelineError(r.err, r.ctx, r.queryCtx)
	return r, normalized
}

// preferPrimaryScopeResult keeps cleanup fallout from masking the execution
// error that caused another scope to stop consuming its pipeline input. A
// cancellation result is first resolved through that scope's CancelCauseFunc:
// internally canceled siblings therefore report the triggering execution
// error, while an externally canceled query keeps its external cause.
func preferPrimaryScopeResult(current, candidate scopeRunResult) scopeRunResult {
	current, _ = current.resolveCancelCause()
	candidate, candidateNormalized := candidate.resolveCancelCause()

	if current.err == nil {
		return candidate
	}
	if candidate.err == nil ||
		!errors.Is(current.err, process.ErrPipelineEndSignalDeliveryFailed) ||
		errors.Is(candidate.err, process.ErrPipelineEndSignalDeliveryFailed) {
		return current
	}
	// An unresolved pure cancellation does not prove that the cleanup fallback
	// was secondary. A mixed error tree is substantive, however, and must not be
	// rejected merely because one leaf is context.Canceled.
	if !candidateNormalized &&
		process.IsCancellationFrom(candidate.err, context.Canceled) {
		return current
	}
	return candidate
}

func (c *Compile) canRetry(err error) bool {
	if c.disableRetry {
		return false
	}
	if moerr.IsMoErrCode(err, moerr.ErrVectorNeedRetryWithPreMode) {
		return true
	}
	return c.isRetryErr(err)
}

func (c *Compile) IsTpQuery() bool {
	return c.execType == plan2.ExecTypeTP
}

func (c *Compile) IsSingleScope(ss []*Scope) bool {
	// Callers act on a true answer by keeping ss[0] and discarding the rest
	// (compileSinkNode is the clearest), so answering true for a list that holds
	// more than one scope silently drops those pipelines' rows.  A TP query
	// normally builds exactly one scope, so rejecting longer lists only narrows
	// the answer where the premise was already false -- a multi-file LOAD fanout
	// can hand a TP-classified plan one scope per file shard.
	if len(ss) > 1 {
		return false
	}
	if c.IsTpQuery() {
		return true
	}
	return len(ss) == 1 && ss[0].NodeInfo.Mcpu == 1
}

// SetClientFoundRows supplies the negotiated MySQL counting mode for ODKU.
func (c *Compile) SetClientFoundRows(found bool) {
	c.clientFoundRows = found
}

// SetPreparedGroupConcatMaxLen carries the statement high-water mark into a new physical compile.
func (c *Compile) SetPreparedGroupConcatMaxLen(maxLen uint64) {
	c.preparedGroupConcatMaxLen = maxLen
}

func (c *Compile) SetIsPrepare(isPrepare bool) {
	c.isPrepare = isPrepare
}

func (c *Compile) FreeOperator() {
	for _, s := range c.scopes {
		s.FreeOperator(c)
	}
}

/*
func (c *Compile) printPipeline() {
	if c.IsTpQuery() {
		fmt.Println("pipeline for tp query!", "sql: ", c.originSQL)
	} else {
		fmt.Println("pipeline for ap query! current cn", c.addr, "sql: ", c.originSQL)
	}
	fmt.Println(DebugShowScopes(c.scopes, OldLevel))
}
*/

// prePipelineInitializer is responsible for handling some tasks that need to be done before truly launching the pipeline.
//
// for example
// 1. lock table.
// 2. init data source.
func (c *Compile) prePipelineInitializer() (err error) {
	if err = c.beginImportMemory(); err != nil {
		return err
	}
	// Validate local and remote-bound plans before locks, data-source setup or
	// any MergeRun prescope can begin evaluating source expressions.
	owner, err := c.preflightODKU()
	if err != nil {
		return err
	}
	// do table lock.
	if err = c.lockMeta.doLock(c.e, c.proc); err != nil {
		return err
	}
	if err = c.lockTable(); err != nil {
		return err
	}

	if err = c.publishedView.checkTxn(c.proc.Ctx, c.proc.GetTxnOperator()); err != nil {
		return err
	}
	if err = c.bindODKUPriorData(owner); err != nil {
		return err
	}

	// init data source.
	for _, s := range c.scopes {
		if err = s.InitAllDataSource(c); err != nil {
			return err
		}
	}
	var spillBudget materialized.SpillBudget
	var writerAllocation *vector.AllocationAccountSelection
	if len(c.materializedSources) > 0 {
		spillBudget = newMaterializedSpillBudget(c.proc)
	}
	if len(c.odkuWriterSources) > 0 {
		if c.allocationAttempt == nil {
			return mpool.ErrAllocationAccountInvariant
		}
		writerAllocation, err = vector.NewAllocationAccountSelection(c.allocationAttempt.account,
			mpool.AllocationOwnerMin, materializedWriterSiteData, materializedWriterSiteArea,
			materializedWriterSiteNulls, materializedWriterSiteGrouping)
		if err != nil {
			return err
		}
	}
	for _, source := range c.materializedSources {
		budget := spillBudget
		var allocation *vector.AllocationAccountSelection
		if slices.Contains(c.odkuWriterSources, source) {
			allocation = writerAllocation
			budget.ReserveMemory = func(size uint64) (materialized.Reservation, error) {
				generation, err := c.proc.GetHashBuildBudget()
				if err != nil {
					return nil, err
				}
				return generation.ReserveMemory(c.proc.Ctx, size)
			}
		}
		if err = source.Begin(c.proc.Mp(), materialized.SpillConfig{FileFactory: func(ctx context.Context, name string) (*os.File, error) {
			spillFS, spillErr := c.proc.GetSpillFileService()
			if spillErr != nil {
				return nil, spillErr
			}
			return spillFS.CreateAndRemoveFile(ctx, name)
		}, Budget: budget, Allocation: allocation}); err != nil {
			return err
		}
	}
	for _, source := range c.odkuWriterSources {
		source.RequireCompletionOf(c.odkuWriterSources)
	}
	return nil
}

func newMaterializedSpillBudget(proc *process.Process) materialized.SpillBudget {
	return materialized.SpillBudget{
		ReserveMemory: func(size uint64) (materialized.Reservation, error) {
			return proc.GetCTEMemoryBudget().Reserve(proc.Ctx, size)
		},
		ReserveDisk: func(size uint64) (materialized.GrowingReservation, error) {
			budget, err := proc.GetHashBuildBudget()
			if err != nil {
				return nil, err
			}
			return budget.ReserveSpillDisk(size)
		},
		ReserveFD: func(size uint64) (materialized.Reservation, error) {
			budget, err := proc.GetHashBuildBudget()
			if err != nil {
				return nil, err
			}
			return budget.ReserveSpillFD(size)
		},
	}
}

// run once
func (c *Compile) runOnce() (err error) {
	//c.printPipeline()

	// defer cleanup at the end of runOnce()
	defer func() {
		// cleanup post dml sql and stage cache
		c.proc.Base.PostDmlSqlList.Clear()
		c.proc.Base.StageCache.Clear()
	}()

	// REPLACE parent checks and actions run before the main pipeline.
	query := c.pn.GetQuery()
	if query != nil && len(query.GetDetectSqls()) != 0 {
		if err = validateForeignKeyParentTxnMode(
			c.proc.Ctx, query, c.proc.GetTxnOperator().Txn().IsPessimistic()); err != nil {
			return err
		}
	}
	if query != nil && query.StmtType == plan.Query_INSERT && len(query.GetDetectSqls()) != 0 {
		for _, sql := range query.DetectSqls {
			if strings.HasPrefix(sql, "REPLACE_PARENT_PLAN:") {
				continue
			} else if strings.HasPrefix(sql, "REPLACE_PARENT_LOCK:") {
				if err = c.runSql(strings.TrimPrefix(sql, "REPLACE_PARENT_LOCK:")); err != nil {
					return err
				}
			} else if strings.HasPrefix(sql, "REPLACE_PARENT_CHK:") {
				if err = runDetectSql(c, strings.TrimPrefix(sql, "REPLACE_PARENT_CHK:")); err != nil {
					// Only translate the "check returned false" signal into the
					// parent-row-referenced error; pass through real execution
					// errors (syntax, permissions, network, txn conflicts) so
					// they are not masked.
					if moerr.IsMoErrCode(err, moerr.ErrFKNoReferencedRow2) {
						return moerr.NewErrFKRowIsReferenced(c.proc.Ctx)
					}
					return err
				}
			} else if strings.HasPrefix(sql, "REPLACE_PARENT_ACTION:") {
				if err = c.runSql(strings.TrimPrefix(sql, "REPLACE_PARENT_ACTION:")); err != nil {
					return err
				}
			}
		}
	}

	// Publish every dispatch receiver that will execute on this CN before any
	// scope goroutine starts. Remote consumers can otherwise notify while a
	// local source is still blocked before vm.Prepare reaches its Dispatch.
	registrations, err := registerLocalDispatchReceivers(c.scopes, c.addr)
	if err != nil {
		return err
	}
	defer registrations.cleanup()

	if c.IsTpQuery() && len(c.scopes) == 1 {
		if err = c.run(c.scopes[0]); err != nil {
			return err
		}
	} else {
		errC := make(chan scopeRunResult, len(c.scopes))
		for i := range c.scopes {
			scope := c.scopes[i]
			errSubmit := ants.Submit(func() {
				defer func() {
					if e := recover(); e != nil {
						err := moerr.ConvertPanicError(c.proc.Ctx, e)
						c.proc.Error(c.proc.Ctx, "panic in run",
							zap.String("sql", commonutil.Abbreviate(c.sql, 500)),
							zap.String("error", err.Error()))
						errC <- newScopeRunResult(err, scope)
					}
				}()
				errC <- newScopeRunResult(c.run(scope), scope)
			})
			if errSubmit != nil {
				errC <- newScopeRunResult(errSubmit, scope)
			}
		}

		var resultToThrowOut scopeRunResult
		for i := 0; i < cap(errC); i++ {
			result := <-errC
			result, _ = result.resolveCancelCause()
			e := result.err

			// cancel this query if the first error occurs.
			if e != nil && resultToThrowOut.err == nil {
				// Unblock a shared catalog loader before waiting for other roots.
				if c.currentRolesCache != nil {
					c.currentRolesCache.Close()
				}

				// cancel all scope tree.
				for j := range c.scopes {
					if c.scopes[j].Proc != nil {
						c.scopes[j].Proc.Cancel(e)
					}
				}
			}
			resultToThrowOut = preferPrimaryScopeResult(resultToThrowOut, result)

			// if any error already return is retryable, we should throw this one
			// to make sure query will retry.
			if c.publishedView == nil && e != nil && c.isRetryErr(e) {
				resultToThrowOut = result
			}
		}
		close(errC)

		resultToThrowOut, _ = resultToThrowOut.resolveCancelCause()
		if resultToThrowOut.err != nil {
			return resultToThrowOut.err
		}
	}

	for _, sql := range c.proc.Base.PostDmlSqlList.Values() {
		err = c.runSql(sql)
		if err != nil {
			c.debugLogFor19288(err, sql)
			return err
		}
	}

	// fuzzy filter not sure whether this insert / load obey duplicate constraints, need double check
	for _, f := range c.fuzzys {
		if f != nil && f.cnt > 0 {
			if f.cnt > 10 {
				c.proc.Debugf(c.proc.Ctx, "double check dup for `%s`.`%s`:collision cnt is %d, may be too high", f.db, f.tbl, f.cnt)
			}
			err = f.backgroundSQLCheck(c)
			if err != nil {
				return err
			}
		}
	}

	//detect fk self refer
	//update, insert
	query = c.pn.GetQuery()
	if query != nil && (query.StmtType == plan.Query_INSERT ||
		query.StmtType == plan.Query_UPDATE) && len(query.GetDetectSqls()) != 0 {
		// Filter out REPLACE parent-side checks and actions already executed before
		// the main operation.
		var postCheckSqls []string
		for _, sql := range query.DetectSqls {
			if strings.HasPrefix(sql, "REPLACE_PARENT_LOCK:") ||
				strings.HasPrefix(sql, "REPLACE_PARENT_PLAN:") ||
				strings.HasPrefix(sql, "REPLACE_PARENT_CHK:") ||
				strings.HasPrefix(sql, "REPLACE_PARENT_ACTION:") ||
				strings.HasPrefix(sql, "UPDATE_PARENT_PLAN:") {
				continue
			}
			postCheckSqls = append(postCheckSqls, sql)
		}
		err = detectFkSelfRefer(c, postCheckSqls)
	}
	//alter table ... add/drop foreign key
	if err == nil && c.pn.GetDdl() != nil {
		alterTable := c.pn.GetDdl().GetAlterTable()
		if alterTable != nil && len(alterTable.GetDetectSqls()) != 0 {
			err = detectFkSelfRefer(c, alterTable.GetDetectSqls())
		}
	}
	return err
}

func validateForeignKeyParentTxnMode(ctx context.Context, query *plan.Query, pessimistic bool) error {
	if pessimistic || query == nil {
		return nil
	}
	for _, sql := range query.DetectSqls {
		if strings.HasPrefix(sql, "REPLACE_PARENT_LOCK:") ||
			strings.HasPrefix(sql, "REPLACE_PARENT_PLAN:") {
			return moerr.NewNotSupported(ctx,
				"REPLACE on a referenced parent table in optimistic transaction mode")
		}
		if strings.HasPrefix(sql, "UPDATE_PARENT_PLAN:") {
			return moerr.NewNotSupported(ctx,
				"UPDATE on a referenced parent table in optimistic transaction mode")
		}
	}
	return nil
}

// add log to check if background sql return NeedRetry error when origin sql execute successfully
func (c *Compile) debugLogFor19288(err error, bsql string) {
	if c.isRetryErr(err) {
		logutil.Debugf("Origin SQL: %s\nBackground SQL: %s\nTransaction Meta: %v", c.originSQL, bsql, c.proc.GetTxnOperator().Txn())
	}
}

func (c *Compile) compileScope(pn *plan.Plan) ([]*Scope, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementCompileScopeHistogram.Observe(time.Since(start).Seconds())
	}()
	switch qry := pn.Plan.(type) {
	case *plan.Plan_Query:
		scopes, err := c.compileQuery(qry.Query)
		if err != nil {
			return nil, err
		}
		for _, s := range scopes {
			if s.Plan == nil {
				s.Plan = pn
			}
		}
		return scopes, nil
	case *plan.Plan_Ddl:
		switch qry.Ddl.DdlType {
		case plan.DataDefinition_CREATE_DATABASE:
			return []*Scope{
				newScope(CreateDatabase).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_DROP_DATABASE:
			return []*Scope{
				newScope(DropDatabase).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_CREATE_PITR:
			return []*Scope{
				newScope(CreatePitr).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_CREATE_CDC:
			return []*Scope{
				newScope(CreateCDC).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_CREATE_TABLE:
			return []*Scope{
				newScope(CreateTable).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_CREATE_VIEW:
			return []*Scope{
				newScope(CreateView).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_ALTER_VIEW:
			return []*Scope{
				newScope(AlterView).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_ALTER_TABLE:
			return []*Scope{
				newScope(AlterTable).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_RENAME_TABLE:
			return []*Scope{
				newScope(RenameTable).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_DROP_TABLE:
			return []*Scope{
				newScope(DropTable).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_DROP_PITR:
			return []*Scope{
				newScope(DropPitr).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_DROP_CDC:
			return []*Scope{
				newScope(DropCDC).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_DROP_SEQUENCE:
			return []*Scope{
				newScope(DropSequence).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_ALTER_SEQUENCE:
			return []*Scope{
				newScope(AlterSequence).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_TRUNCATE_TABLE:
			return []*Scope{
				newScope(TruncateTable).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_CREATE_SEQUENCE:
			return []*Scope{
				newScope(CreateSequence).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_CREATE_INDEX:
			return []*Scope{
				newScope(CreateIndex).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_DROP_INDEX:
			return []*Scope{
				newScope(DropIndex).
					withPlan(pn),
			}, nil
		case plan.DataDefinition_SHOW_DATABASES,
			plan.DataDefinition_SHOW_TABLES,
			plan.DataDefinition_SHOW_COLUMNS,
			plan.DataDefinition_SHOW_CREATETABLE:
			return c.compileQuery(pn.GetDdl().GetQuery())
		// 1、not supported: show arnings/errors/status/processlist
		// 2、show variables will not return query
		// 3、show create database/table need rewrite to create sql

		case plan.DataDefinition_CREATE_TABLE_WITH_CLONE:
			return c.compileTableClone(pn)
		}
	}
	return nil, moerr.NewNYI(c.proc.Ctx, fmt.Sprintf("query '%s'", pn))
}

func (c *Compile) appendMetaTables(objRes *plan.ObjectRef) {
	if objRes.NotLockMeta {
		return
	}
	if !c.needLockMeta {
		return
	}
	c.lockMeta.appendMetaTables(objRes)
}

func (c *Compile) lockTable() error {
	tableIDs := make([]uint64, 0, len(c.lockTables))
	for tableID := range c.lockTables {
		tableIDs = append(tableIDs, tableID)
	}
	slices.Sort(tableIDs)
	for _, tableID := range tableIDs {
		tbl := c.lockTables[tableID]
		if err := lockop.LockTableForTarget(c.e, c.proc, tbl); err != nil {
			return err
		}
	}
	return nil
}

func (c *Compile) shouldPrePipelineLockTable(target *plan.LockTarget) bool {
	target.LockTableAtTheEnd = false
	if !target.LockTable {
		return false
	}
	qry := c.pn.GetQuery()
	if qry == nil {
		return true
	}
	// For INSERT statements, pre-run table locking can stretch the target-table
	// lock hold window. Keep the same table-lock semantics by letting LockOp
	// acquire it when the first batch reaches the target pipeline and by
	// falling back to EOF-time table locking if the child produces no rows.
	if qry.StmtType == plan.Query_INSERT {
		// LOAD DATA always plans a table-locking LockOp. Keeping the pre-pipeline
		// lock avoids retrying the same whole-table lock on every non-empty batch.
		if qry.LoadTag {
			return true
		}
		target.LockTableAtTheEnd = true
		return false
	}
	return true
}

// func (c *Compile) compileAttachedScope(attachedPlan *plan.Plan) ([]*Scope, error) {
// 	query := attachedPlan.Plan.(*plan.Plan_Query)
// 	attachedScope, err := c.compileQuery(ctx, query.Query)
// 	if err != nil {
// 		return nil, err
// 	}
// 	for _, s := range attachedScope {
// 		s.Plan = attachedPlan
// 	}
// 	return attachedScope, nil
// }

func (c *Compile) compileQuery(qry *plan.Query) ([]*Scope, error) {
	c.foundRowsOwnerNode = c.selectFoundRowsOwnerNode(qry)
	if page := resultPagination(c.stmt); c.foundRowsOwnerNode == nil && page != nil && page.Offset != nil && len(qry.Steps) > 0 {
		c.plainOffsetNode = findFoundRowsOwnerNode(qry, qry.Steps[len(qry.Steps)-1])
	}
	defer func() { c.foundRowsOwnerNode, c.plainOffsetNode = nil, nil }()
	var err error
	c.compiledRightSingleNodes = nil
	defer func() {
		ReleaseScopes(c.coordinatorBroadcastBuilds)
		c.coordinatorBroadcastBuilds = nil
	}()
	var streams plan2.PublishedViewStreams
	if c.publishedView != nil {
		streams = c.publishedView.streams
	}
	defer func() {
		c.compiledRightSingleNodes = nil
	}()

	start := time.Now()
	defer func() {
		v2.TxnStatementCompileQueryHistogram.Observe(time.Since(start).Seconds())
	}()

	fullPublishedViewScanSizes, err := c.sizePublishedViewScans(qry)
	if err == nil {
		c.execType = vectorQueryExecType(plan2.GetExecType(c.pn.GetQuery(), c.getHaveDDL(), c.isPrepare), qry)
	}
	if err != nil || c.execType == plan2.ExecTypeAP_MULTICN {
		// A multi-CN statement can exclude the coordinator. Leave all scan
		// placement inputs at their original sizes for that execution.
		for _, size := range fullPublishedViewScanSizes {
			size.stats.BlockNum = size.blockNum
		}
	}
	if err != nil {
		return nil, err
	}

	c.cnList, err = c.scheduleQueryWorkers()
	if err != nil {
		return nil, err
	}

	if c.isPrepare && !c.IsTpQuery() {
		return nil, cantCompileForPrepareErr
	}

	ncpu := int32(c.ncpu)
	if qry.MaxDop > 0 {
		ncpu = min(ncpu, int32(qry.MaxDop))
	}

	plan2.CalcQueryDOP(c.pn, ncpu, len(c.cnList), c.execType)

	c.initAnalyzeModule(qry)
	// deal with sink scan first.
	for i := len(qry.Steps) - 1; i >= 0; i-- {
		if _, protected := streams.Producers[int32(i)]; protected {
			continue
		}
		err := c.compileSinkScan(qry, qry.Steps[i])
		if err != nil {
			return nil, err
		}
	}

	steps := make([]*Scope, 0, len(qry.Steps))
	defer func() {
		if err != nil {
			ReleaseScopes(steps)
		}
	}()
	for i := len(qry.Steps) - 1; i >= 0; i-- {
		if _, protected := streams.Producers[int32(i)]; protected {
			continue
		}
		var scopes []*Scope
		scopes, err = c.compilePlanScope(int32(i), qry.Steps[i], qry.Nodes)
		if err != nil {
			return nil, err
		}
		scopes, err = c.compileSteps(qry, scopes, qry.Steps[i])
		if err != nil {
			return nil, err
		}
		steps = append(steps, scopes...)
	}
	if err = validateRightSingleRuntimeFilterTopology(qry, c.compiledRightSingleNodes, steps); err != nil {
		return nil, err
	}

	c.installMarkScanGuard(qry, steps)
	return steps, err
}

func (c *Compile) compileSinkScan(qry *plan.Query, nodeId int32) error {
	n := qry.Nodes[nodeId]
	if n.ExtraOptions == plan2.PublishedViewStreamOption {
		return nil
	}
	for _, childId := range n.Children {
		err := c.compileSinkScan(qry, childId)
		if err != nil {
			return err
		}
	}

	if n.NodeType == plan.Node_SINK_SCAN || n.NodeType == plan.Node_RECURSIVE_SCAN || n.NodeType == plan.Node_RECURSIVE_CTE {
		for _, s := range n.SourceStep {
			var edge *process.PipelineEdge
			if c.anal.qry.LoadTag {
				edge = process.NewPipelineEdge(int(c.ncpu), 0)
			} else {
				edge = process.NewPipelineEdge(1, 0)
			}
			c.appendStepRegs(s, nodeId, edge)
			if n.NodeType == plan.Node_SINK_SCAN && len(n.SourceStep) == 1 &&
				c.isMaterializedCTEStep(qry, s) {
				if c.materializedSinkScanNodes == nil {
					c.materializedSinkScanNodes = make(map[int32][]int32)
				}
				if c.materializedReaderIDs == nil {
					c.materializedReaderIDs = make(map[[2]int32]int)
				}
				readerID := len(c.materializedSinkScanNodes[s])
				c.materializedSinkScanNodes[s] = append(c.materializedSinkScanNodes[s], nodeId)
				c.materializedReaderIDs[[2]int32{s, nodeId}] = readerID
			}
		}
	}
	return nil
}

func (c *Compile) isMaterializedCTEStep(qry *plan.Query, step int32) bool {
	if qry == nil || step < 0 || int(step) >= len(qry.Steps) {
		return false
	}
	nodeID := qry.Steps[step]
	if nodeID < 0 || int(nodeID) >= len(qry.Nodes) {
		return false
	}
	sink := qry.Nodes[nodeID]
	return sink.NodeType == plan.Node_SINK && !sink.RecursiveSink && !sink.RecursiveCte &&
		sink.ExtraOptions == materialized.CTESinkOption
}

func (c *Compile) isAdaptiveVectorSearch(qry *plan.Query) bool {
	if qry == nil {
		return false
	}

	for _, node := range qry.Nodes {
		// Check for vector search in auto mode
		if node.RankOption != nil && node.RankOption.Mode == "auto" {
			return true
		}
	}

	return false
}

func (c *Compile) compileSteps(qry *plan.Query, ss []*Scope, step int32) ([]*Scope, error) {
	if qry.Nodes[step].NodeType == plan.Node_SINK {
		return c.attachCoordinatorBroadcastBuilds(ss), nil
	}

	switch qry.StmtType {
	case plan.Query_DELETE, plan.Query_INSERT, plan.Query_UPDATE, plan.Query_MERGE:
		if !qry.HasReturning || qry.ReturningStep < 0 || int(qry.ReturningStep) >= len(qry.Steps) || qry.Steps[qry.ReturningStep] != step {
			updateScopesLastFlag(ss)
			return c.attachCoordinatorBroadcastBuilds(ss), nil
		}
		fallthrough
	default:
		var rs *Scope
		// Output owns a coordinator-local result callback and cannot be sent
		// to a remote worker, even when the worker is the only query scope.
		if len(ss) == 1 && c.IsSingleScope(ss) && ss[0].ipAddrMatch(c.addr) {
			rs = ss[0]
		} else {
			ss = c.mergeShuffleScopesIfNeeded(ss, false)
			rs = c.newMergeScope(ss)
		}
		updateScopesLastFlag([]*Scope{rs})
		c.setAnalyzeCurrent([]*Scope{rs}, c.anal.curNodeIdx)

		isAdaptive := c.isAdaptiveVectorSearch(qry)

		rs.setRootOperator(
			output.NewArgument().
				WithFunc(c.resultWriter()).
				WithBlock(c.needBlock).
				WithAdaptive(isAdaptive),
		)
		return c.attachCoordinatorBroadcastBuilds([]*Scope{rs}), nil
	}
}

func (c *Compile) compileEmptyResult(node *plan.Node) []*Scope {
	rs := c.newEmptyMergeScope()
	rs.Proc = c.proc.NewNoContextChildProc(0)
	return c.compileLimit(node, []*Scope{rs})
}

func (c *Compile) compilePlanScope(step int32, curNodeIdx int32, nodes []*plan.Node) ([]*Scope, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementCompilePlanScopeHistogram.Observe(time.Since(start).Seconds())
	}()
	var ss []*Scope
	var left []*Scope
	var right []*Scope
	var err error
	defer func() {
		if err != nil {
			ReleaseScopes(ss)
			ReleaseScopes(left)
			ReleaseScopes(right)
		}
	}()
	node := nodes[curNodeIdx]

	if c.canUseLiteralLimitZeroFastPath(node) {
		return c.compileEmptyResult(node), nil
	}

	if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_SINGLE && node.IsRightJoin {
		// This is deliberately after the literal LIMIT 0 shortcut. The flat
		// logical plan retains pruned descendants, while topology validation must
		// cover only right-SINGLE nodes whose physical subtree was constructed.
		c.compiledRightSingleNodes = append(c.compiledRightSingleNodes, curNodeIdx)
	}

	switch node.NodeType {
	case plan.Node_VALUE_SCAN:
		c.setAnalyzeCurrent(nil, int(curNodeIdx))
		ss, err = c.compileValueScan(node)
		if err != nil {
			return nil, err
		}
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileSort(node, c.compileProjection(node, ss))
		return ss, nil
	case plan.Node_EXTERNAL_SCAN:
		if node.ObjRef != nil {
			c.appendMetaTables(node.ObjRef)
		}
		nodeCopy := plan2.DeepCopyNode(node)

		c.setAnalyzeCurrent(nil, int(curNodeIdx))
		ss, err = c.compileExternScanWithPlanNodeID(nodeCopy, curNodeIdx)
		if err != nil {
			return nil, err
		}
		ss = c.ensureCoordinatorOnlyFunctions(nodeCopy, ss)
		ss = c.compileSort(node, c.compileProjection(node, c.compileRestrict(nodeCopy, ss)))
		return ss, nil
	case plan.Node_TABLE_SCAN:
		c.appendMetaTables(node.ObjRef)

		c.setAnalyzeCurrent(nil, int(curNodeIdx))
		ss, err = c.compileTableScan(node)
		if err != nil {
			return nil, err
		}
		ss = c.compileTableScanFiltersAndProjection(node, ss)

		if node.Offset != nil {
			ss = c.compileOffset(node, ss)
		}
		if node.Limit != nil {
			ss = c.compileLimit(node, ss)
		}
		return ss, nil
	case plan.Node_FILTER, plan.Node_PROJECT:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.compileSort(node, c.compileProjection(node, c.compileRestrict(node, ss)))
		if node.NodeType == plan.Node_PROJECT && node.ExtraOptions == plan2.SequencePublication {
			source := materialized.NewSource(1)
			source.RequireCompletionOf([]*materialized.Source{source})
			ss = c.materializeInput(ss, source)
		}
		return ss, nil
	case plan.Node_AGG:
		var guard *plan.Node
		rejected := false
		if len(node.GroupBy) == 0 && len(node.FilterList) != 0 && !c.ownsFoundRows(node) {
			proc := c.proc
			if c.isPrepare {
				var deferCompile bool
				guard, deferCompile = plan2.PreparedAggregateGuard(node, nodes)
				if deferCompile {
					return nil, cantCompileForPrepareErr
				}
				proc = nil
			}
			rejected = plan2.RejectsGlobalAggregate(node, proc)
			if rejected && plan2.CanSkipAggregateInput(nodes[node.Children[0]], nodes) {
				return c.compileEmptyResult(&plan.Node{Limit: plan2.MakePlan2Uint64ConstExprWithType(0)}), nil
			}
		}
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		if rejected {
			// Drain a producer with independent obligations, without
			// evaluating the discarded reduction on its rows.
			c.setAnalyzeCurrent(ss, int(curNodeIdx))
			return c.compileRestrict(&plan.Node{FilterList: []*plan.Expr{plan2.MakeFalseExpr()}}, ss), nil
		}
		if guard != nil {
			// All input scans must agree on whether this execution needs
			// the branch. Prepared pipelines are local to the coordinator.
			for _, root := range ss {
				walkScopeTree(root, func(s *Scope) bool {
					if s.DataSource != nil && !s.DataSource.isConst {
						s.DataSource.aggregateGuard = guard
					}
					return false
				})
			}
		}
		distinctRequiresSingleStage := plan2.RequiresSingleStageDistinctAgg(node)

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		if c.canCompileShuffleGroup(node) {
			ss = c.compileShuffleGroup(node, ss, nodes)
		} else {
			remoteScalarCount := len(ss) == 1 && ss[0].HasPartialResults &&
				isSingleStarCountNoFilterNoGroupBy(nodes[node.Children[0]]) && !sameExecutionAddr(ss[0].NodeInfo.Addr, c.addr)
			ss = c.compileGroupWithoutShuffle(node, ss, nodes, distinctRequiresSingleStage)
			if remoteScalarCount {
				// Final projection and statement output remain on the coordinator.
				ss = []*Scope{c.newMergeScope(ss)}
			}
		}
		ss = c.compileSort(node, c.compileProjection(node, c.compileRestrict(node, ss)))
		return ss, nil
	case plan.Node_SAMPLE:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileSort(node, c.compileProjection(node, c.compileRestrict(node, c.compileSample(node, ss))))
		return ss, nil
	case plan.Node_WINDOW:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileSort(node, c.compileProjection(node, c.compileRestrict(node, c.compileWin(node, ss))))
		return ss, nil
	case plan.Node_TIME_WINDOW:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileProjection(node, c.compileRestrict(node, c.compileTimeWin(node, c.compileSort(node, ss))))
		return ss, nil
	case plan.Node_FILL:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileProjection(node, c.compileRestrict(node, c.compileFill(node, ss)))
		return ss, nil
	case plan.Node_JOIN:
		left, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		right, err = c.compilePlanScope(step, node.Children[1], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(left, int(curNodeIdx))
		c.setAnalyzeCurrent(right, int(curNodeIdx))
		if nodeHasCoordinatorOnlyFunction(node) {
			left = c.ensureCoordinatorOnlyFunctions(node, left)
			right = c.ensureCoordinatorOnlyFunctions(node, right)
		}
		ss = c.compileSort(node, c.compileJoin(node, nodes[node.Children[0]], nodes[node.Children[1]], left, right))
		return ss, nil
	case plan.Node_SORT:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileProjection(node, c.compileRestrict(node, c.compileSort(node, ss)))
		return ss, nil
	case plan.Node_PARTITION:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileProjection(node, c.compileRestrict(node, c.compilePartition(node, ss)))
		return ss, nil
	case plan.Node_UNION:
		left, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		right, err = c.compilePlanScope(step, node.Children[1], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(left, int(curNodeIdx))
		c.setAnalyzeCurrent(right, int(curNodeIdx))
		ss, err = c.compileUnion(node, left, right)
		if err != nil {
			return nil, err
		}
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileSort(node, ss)
		return ss, nil
	case plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
		left, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		right, err = c.compilePlanScope(step, node.Children[1], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(left, int(curNodeIdx))
		c.setAnalyzeCurrent(right, int(curNodeIdx))
		ss, err = c.compileMinusAndIntersect(node, left, right, node.NodeType)
		if err != nil {
			return nil, err
		}
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileSort(node, ss)
		return ss, nil
	case plan.Node_UNION_ALL:
		left, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		right, err = c.compilePlanScope(step, node.Children[1], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(left, int(curNodeIdx))
		c.setAnalyzeCurrent(right, int(curNodeIdx))
		ss = c.compileUnionAll(node, left, right)
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileSort(node, ss)
		return ss, nil
	case plan.Node_DELETE:
		// Check if target table is a CCPR shared table (from publication)
		if node.DeleteCtx != nil && c.shouldBlockCCPRReadOnly(node.DeleteCtx.TableDef) {
			return nil, moerr.NewCCPRReadOnly(c.proc.Ctx)
		}
		if node.DeleteCtx.CanTruncate {
			s := newScope(TruncateTable)
			s.Plan = &plan.Plan{
				Plan: &plan.Plan_Ddl{
					Ddl: &plan.DataDefinition{
						DdlType: plan.DataDefinition_TRUNCATE_TABLE,
						Definition: &plan.DataDefinition_TruncateTable{
							TruncateTable: node.DeleteCtx.TruncateTable,
						},
					},
				},
			}
			ss = []*Scope{s}
			return ss, nil
		}
		c.appendMetaTables(node.DeleteCtx.Ref)
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		node.NotCacheable = true
		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		return c.compileDelete(node, ss)
	case plan.Node_FUZZY_FILTER:
		left, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		right, err = c.compilePlanScope(step, node.Children[1], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(left, int(curNodeIdx))
		if nodeHasCoordinatorOnlyFunction(node) {
			left = c.ensureCoordinatorOnlyFunctions(node, left)
			right = c.ensureCoordinatorOnlyFunctions(node, right)
		}
		c.setAnalyzeCurrent(right, int(curNodeIdx))
		return c.compileFuzzyFilter(node, nodes, left, right)
	case plan.Node_PRE_INSERT_UK:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.compilePreInsertUk(node, ss)
		return ss, nil
	case plan.Node_UPDATE_UNIQUE:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		return c.compileUpdateUnique(node, ss)
	case plan.Node_PRE_INSERT_SK:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}
		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.compilePreInsertSK(node, ss)
		return ss, nil
	case plan.Node_PRE_INSERT:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		return c.compilePreInsert(nodes, node, ss)
	case plan.Node_INSERT:
		// Check if target table is a CCPR shared table (from publication)
		if node.InsertCtx != nil && c.shouldBlockCCPRReadOnly(node.InsertCtx.TableDef) {
			return nil, moerr.NewCCPRReadOnly(c.proc.Ctx)
		}
		c.appendMetaTables(node.ObjRef)
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		node.NotCacheable = true
		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		return c.compileInsert(nodes, node, ss)
	case plan.Node_MULTI_UPDATE:
		// Check if any target table is a CCPR shared table (from publication)
		for _, updateCtx := range node.UpdateCtxList {
			if c.shouldBlockCCPRReadOnly(updateCtx.TableDef) {
				return nil, moerr.NewCCPRReadOnly(c.proc.Ctx)
			}
			c.appendMetaTables(updateCtx.ObjRef)
		}
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		node.NotCacheable = true
		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		return c.compileMultiUpdate(node, ss)
	case plan.Node_LOCK_OP:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss, err = c.compileLock(node, ss)
		if err != nil {
			return nil, err
		}
		ss = c.compileProjection(node, ss)
		if node.UpdateCountCtx != nil && !c.isInternal {
			// One coordinator-local owner sees each accepted target row once.
			// Publish only on EOF and discard the counter on a failed attempt.
			if len(ss) != 1 || ss[0].NodeInfo.Mcpu != 1 || ss[0].IsRemote || !sameExecutionAddr(ss[0].NodeInfo.Addr, c.addr) {
				ss = []*Scope{c.newMergeScope(c.groupShuffleBucketsByCNIfNeeded(ss))}
			}
			if c.updateChanged == nil {
				c.updateChanged = &atomic.Uint64{}
			}
			// Multi-target UPDATE attaches one counter per distinct target table.
			changed := c.updateChanged
			count := &updateunique.Count{Column: int(node.UpdateCountCtx.Column), Publish: func(n uint64) { changed.Add(n) }}
			count.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
			ss[0].setRootOperator(count)
			c.anal.isFirst = false
		}
		return ss, nil
	case plan.Node_VECTOR_QUERY_TOP:
		return c.compileVectorQueryTop(step, node, nodes, curNodeIdx)
	case plan.Node_VECTOR_QUERY_SOURCE:
		return c.compileVectorQuerySource(node)
	case plan.Node_FUNCTION_SCAN:
		if len(node.Children) != 0 {
			ss, err = c.compilePlanScope(step, node.Children[0], nodes)
			if err != nil {
				return nil, err
			}
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss, err = c.compileTableFunction(node, ss)
		if err != nil {
			return nil, err
		}
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileSort(node, c.compileProjection(node, c.compileRestrict(node, ss)))
		return ss, nil
	case plan.Node_SINK_SCAN:
		c.setAnalyzeCurrent(nil, int(curNodeIdx))
		if node.ExtraOptions == plan2.PublishedViewStreamOption {
			ss, err = c.compilePublishedViewConsumer(curNodeIdx, nodes)
			if err != nil {
				return nil, err
			}
			return c.compileSort(node, c.compileProjection(node, c.compileRestrict(node, ss))), nil
		}
		ss, err = c.compileSinkScanNode(node, curNodeIdx)
		if err != nil {
			return nil, err
		}
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compileProjection(node, ss)
		return ss, nil
	case plan.Node_RECURSIVE_SCAN:
		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		return c.compileRecursiveScan(node, curNodeIdx)
	case plan.Node_RECURSIVE_CTE:
		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss, err = c.compileRecursiveCte(node, curNodeIdx)
		if err != nil {
			return nil, err
		}
		ss = c.compileSort(node, ss)
		return ss, nil
	case plan.Node_SINK:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		return c.compileSinkNode(node, ss, step)
	case plan.Node_APPLY:
		left, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(left, int(curNodeIdx))
		left = c.ensureCoordinatorOnlyFunctions(node, left)
		ss = c.compileSort(node, c.compileApply(node, nodes[node.Children[1]], left))
		return ss, nil
	case plan.Node_POSTDML:
		ss, err = c.compilePlanScope(step, node.Children[0], nodes)
		if err != nil {
			return nil, err
		}

		c.setAnalyzeCurrent(ss, int(curNodeIdx))
		ss = c.ensureCoordinatorOnlyFunctions(node, ss)
		ss = c.compilePostDml(node, ss)
		return ss, nil

	default:
		return nil, moerr.NewNYI(c.proc.Ctx, fmt.Sprintf("query '%s'", node))
	}
}

func (c *Compile) appendStepRegs(step, nodeId int32, reg *process.WaitRegister) {
	c.nodeRegs[[2]int32{step, nodeId}] = reg
	c.stepRegs[step] = append(c.stepRegs[step], [2]int32{step, nodeId})
}

func (c *Compile) getNodeReg(step, nodeId int32) *process.WaitRegister {
	return c.nodeRegs[[2]int32{step, nodeId}]
}

func (c *Compile) getStepRegs(step int32) []*process.WaitRegister {
	wrs := make([]*process.WaitRegister, len(c.stepRegs[step]))
	for i, sn := range c.stepRegs[step] {
		wrs[i] = c.nodeRegs[sn]
	}
	return wrs
}

func (c *Compile) getMaterializedSource(step int32) *materialized.Source {
	if c.materializedSinkScanNodes == nil {
		return nil
	}
	readers := c.materializedSinkScanNodes[step]
	if len(readers) < 2 {
		return nil
	}
	if source := c.materializedSources[step]; source != nil {
		return source
	}
	source := materialized.NewSource(len(readers))
	if c.materializedSources == nil {
		c.materializedSources = make(map[int32]*materialized.Source)
	}
	c.materializedSources[step] = source
	return source
}

func (c *Compile) constructScopeForExternal(addr string, parallel bool) *Scope {
	ds := newScope(Merge)
	ds.NodeInfo = getEngineNode(c)
	if parallel {
		ds.Magic = Remote
	} else {
		ds.NodeInfo.Mcpu = 1
	}
	ds.NodeInfo.Addr = addr
	ds.Proc = c.proc.NewNoContextChildProc(0)
	c.proc.Base.LoadTag = c.anal.qry.LoadTag
	ds.Proc.Base.LoadTag = true
	ds.DataSource = &Source{isConst: true}
	return ds
}

func (c *Compile) constructScopeForExternalNode(node engine.Node, parallel bool) *Scope {
	scope := c.constructScopeForExternal(node.Addr, parallel)
	scope.NodeInfo.Id = node.Id
	scope.NodeInfo.WorkState = node.WorkState
	return scope
}

func (c *Compile) constructLoadMergeScope() *Scope {
	ds := c.newEmptyMergeScope()
	ds.Proc = c.proc.NewNoContextChildProc(1)
	ds.Proc.Base.LoadTag = true
	arg := merge.NewArgument()
	c.hasMergeOp = true
	arg.SetAnalyzeControl(c.anal.curNodeIdx, false)

	ds.setRootOperator(arg)
	return ds
}

func StrictSqlMode(proc *process.Process) (error, bool) {
	mode, err := resolveVariableOrDefault(proc, "sql_mode", true, false)
	if err != nil {
		return err, false
	}
	return nil, process.IsStrictMode(mode)
}

func effectiveExternalStrictMode(proc *process.Process, param *tree.ExternParam, strict bool) bool {
	if !strict || proc == nil || param == nil || param.ExternType != int32(plan.ExternType_LOAD) {
		return strict
	}
	return !proc.GetStmtProfile().GetStatementIgnore()
}

func (c *Compile) getExternParam(proc *process.Process, externScan *plan.ExternScan, createsql string) (*tree.ExternParam, error) {
	param := &tree.ExternParam{}
	if externScan.LoadType == tree.INLINE {
		param.ScanType = int(externScan.LoadType)
		param.Data = externScan.Data
		param.Format = externScan.Format
		param.Tail = new(tree.TailParameter)
		param.Tail.IgnoredLines = externScan.IgnoredLines
		param.Tail.Fields = &tree.Fields{
			Terminated: &tree.Terminated{
				Value: externScan.Terminated,
			},
			EnclosedBy: &tree.EnclosedBy{
				Value: externScan.EnclosedBy[0],
			},
			EscapedBy: &tree.EscapedBy{
				Value: externScan.EscapedBy[0],
			},
		}
		param.JsonData = externScan.JsonType
	} else {
		if err := json.Unmarshal([]byte(createsql), param); err != nil {
			return nil, err
		}
	}
	param.ExternType = externScan.Type
	param.FileService = c.proc.Base.FileService
	param.Ctx = process.SQLFileAccessContext(c.proc.Ctx, c.proc)
	if param.ExternType == int32(plan.ExternType_RESULT_SCAN) && param.Filepath == "" {
		// A verified legacy result has no external file to initialize.
		return param, nil
	}

	if externScan.Type == int32(plan.ExternType_EXTERNAL_TB) || externScan.Type == int32(plan.ExternType_RESULT_SCAN) {
		switch param.ScanType {
		case tree.INFILE:
			if err := plan2.InitInfileOrStageParam(param, proc); err != nil {
				return nil, err
			}
		case tree.S3:
			if err := plan2.InitS3Param(param); err != nil {
				return nil, err
			}
		}
	}
	if err := plan2.AuthorizeExternalFileAccess(param, proc); err != nil {
		return nil, err
	}
	return param, nil
}

func (c *Compile) getReadWriteParallelFlag(param *tree.ExternParam, fileList []string) (readParallel bool, writeParallel bool) {
	if !param.Parallel {
		return false, false
	}
	if param.Format == tree.PARQUET {
		return false, true
	}
	if param.Local || crt.GetCompressType(param.CompressType, fileList[0]) != tree.NOCOMPRESS {
		return false, true
	}
	return true, true
}

func (c *Compile) getExternalFileListAndSize(node *plan.Node, param *tree.ExternParam) (fileList []string, fileSize []int64, err error) {
	// Hive partition tables use recursive list-and-filter discovery, not ReadDir.
	// ReadDir requires glob patterns in filepath; Hive base paths are opaque directories.
	if param.HivePartitioning {
		return c.getHivePartitionFileList(node, param)
	}
	switch node.ExternScan.Type {
	case int32(plan.ExternType_EXTERNAL_TB):
		t := time.Now()
		_, spanReadDir := trace.Start(c.proc.Ctx, "compileExternScan.ReadDir")
		fileList, fileSize, err = plan2.ReadDir(param)
		if err != nil {
			spanReadDir.End()
			return nil, nil, err
		}
		spanReadDir.End()
		fileList, fileSize, node.FilterList, err = external.FilterFileList(c.proc.Ctx, node, c.proc, fileList, fileSize)
		if err != nil {
			return nil, nil, err
		}
		if time.Since(t) > time.Second {
			c.proc.Infof(c.proc.Ctx, "read dir cost %v", time.Since(t))
		}
	case int32(plan.ExternType_RESULT_SCAN):
		// The frontend verified that an empty path is a legacy zero-row result.
		// Leave the file list empty so the usual no-input scan returns zero rows.
		if param.Filepath == "" {
			return nil, nil, nil
		}
		fileList = strings.Split(param.Filepath, ",")
		for i := range fileList {
			fileList[i] = strings.TrimSpace(fileList[i])
		}
		fileList, fileSize, node.FilterList, err = external.FilterFileList(c.proc.Ctx, node, c.proc, fileList, fileSize)
		if err != nil {
			return nil, nil, err
		}
	case int32(plan.ExternType_LOAD):
		// Same predicate bind time used to resolve the source, so the file set
		// here matches the one param.FileSize was summed over.  A pattern that
		// matched a single file was already rewritten to that file's path.
		if plan2.LoadMayListFiles(param) {
			fileList, fileSize, err = plan2.ReadDir(param)
			if err != nil {
				return nil, nil, err
			}
		} else {
			fileList = []string{param.Filepath}
			fileSize = []int64{param.FileSize}
		}
	}
	return fileList, fileSize, nil
}

func (c *Compile) getHivePartitionFileList(node *plan.Node, param *tree.ExternParam) ([]string, []int64, error) {
	partColSet := toLowerSet(param.HivePartitionCols)
	partFilters, fpFilters, rowFilters := external.ClassifyFilters(
		node.TableDef, node.FilterList, partColSet)

	pruneExpr := external.ExtractPartitionPruneExprFromExprs(node.TableDef, partFilters, partColSet)

	listDir := external.NewListDirFunc(param)
	options, err := c.getHivePartitionDiscoverOptions(param)
	if err != nil {
		return nil, nil, err
	}
	result, err := external.DiscoverHivePartitionsWithPruneExpr(
		c.proc.Ctx, listDir, param.Filepath,
		param.HivePartitionCols, param.HivePartitionColTypes, pruneExpr, options)
	if err != nil {
		return nil, nil, err
	}

	fileList := make([]string, len(result.Files))
	fileSize := make([]int64, len(result.Files))
	for i, f := range result.Files {
		fileList[i] = f.FilePath
		fileSize[i] = f.FileSize
	}

	if len(fpFilters) > 0 {
		var leftover []*plan.Expr
		fileList, fileSize, leftover, err = runFilePathFilters(c.proc.Ctx, c.proc, node, fpFilters, fileList, fileSize)
		if err != nil {
			return nil, nil, err
		}
		rowFilters = append(rowFilters, leftover...)
	}

	updateHivePartitionScanStats(node, param.Filepath, result, fileSize)
	node.FilterList = rowFilters
	return fileList, fileSize, nil
}

const (
	hivePartitionCacheTTLVar        = "hive_partition_cache_ttl"
	hivePartitionCacheMaxEntriesVar = "hive_partition_cache_max_entries"
	hivePartitionCacheMaxBytesVar   = "hive_partition_cache_max_bytes"
	hivePartitionListConcurrencyVar = "hive_partition_list_concurrency"
)

func (c *Compile) getHivePartitionDiscoverOptions(param *tree.ExternParam) (*external.DiscoverOptions, error) {
	resolve := c.proc.GetResolveVariableFunc()
	if resolve == nil {
		return nil, nil
	}
	cacheTTLSeconds, err := resolveHivePartitionIntVar(resolve, hivePartitionCacheTTLVar)
	if err != nil {
		return nil, err
	}
	cacheMaxEntries, err := resolveHivePartitionIntVar(resolve, hivePartitionCacheMaxEntriesVar)
	if err != nil {
		return nil, err
	}
	cacheMaxBytes, err := resolveHivePartitionIntVar(resolve, hivePartitionCacheMaxBytesVar)
	if err != nil {
		return nil, err
	}
	listConcurrency, err := resolveHivePartitionIntVar(resolve, hivePartitionListConcurrencyVar)
	if err != nil {
		return nil, err
	}

	if cacheTTLSeconds <= 0 && cacheMaxEntries <= 0 && cacheMaxBytes <= 0 && listConcurrency <= 0 {
		return nil, nil
	}
	opts := &external.DiscoverOptions{}
	if listConcurrency > 0 {
		opts.ListConcurrency = int(listConcurrency)
	}
	if cacheTTLSeconds > 0 {
		accountID := uint32(0)
		if id, err := defines.GetAccountId(c.proc.Ctx); err == nil {
			accountID = id
		}
		opts.CacheTTL = time.Duration(cacheTTLSeconds) * time.Second
		opts.CacheKeyPrefix = external.BuildHivePartitionListCacheKeyPrefix(param, accountID, param.Filepath)
	}
	if cacheMaxEntries > 0 {
		opts.CacheMaxEntries = int(cacheMaxEntries)
	}
	if cacheMaxBytes > 0 {
		opts.CacheMaxBytes = cacheMaxBytes
	}
	return opts, nil
}

func resolveHivePartitionIntVar(
	resolve func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error),
	name string,
) (int64, error) {
	v, err := resolve(name, true, false)
	if err != nil {
		return 0, err
	}
	switch x := v.(type) {
	case nil:
		return 0, nil
	case int:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int64:
		return x, nil
	case uint:
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > uint64(^uint64(0)>>1) {
			return 0, moerr.NewInvalidInputNoCtxf("%s is too large: %d", name, x)
		}
		return int64(x), nil
	case string:
		if strings.TrimSpace(x) == "" {
			return 0, nil
		}
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err != nil {
			return 0, moerr.NewInvalidInputNoCtxf("invalid %s value %q: %v", name, x, err)
		}
		return n, nil
	default:
		return 0, moerr.NewInvalidInputNoCtxf("invalid %s type %T", name, v)
	}
}

func updateHivePartitionScanStats(node *plan.Node, basePath string, result *external.PartitionDiscoveryResult, fileSize []int64) {
	if node.Stats == nil {
		node.Stats = &plan.Stats{}
	}
	var prunedBytes int64
	for _, size := range fileSize {
		prunedBytes += size
	}
	node.Stats.BlockNum = int32(len(fileSize))
	node.Stats.Cost = float64(prunedBytes)
	if node.Stats.TableCnt == 0 {
		node.Stats.TableCnt = float64(len(fileSize))
	}
	if node.Stats.Outcnt == 0 {
		node.Stats.Outcnt = float64(len(fileSize))
	}
	logutil.Debugf("hive partition discovery summary: base=%s files=%d bytes=%d pruned_files=%d pruned_bytes=%d partitions=%d pruned=%d list_calls=%d cache_hits=%d cache_misses=%d direct_prefix_hits=%d direct_prefix_misses=%d duration=%s",
		basePath, len(fileSize), prunedBytes, result.PrunedFiles, result.PrunedBytes,
		result.PartitionCount, result.PrunedCount, result.ListCalls, result.CacheHits, result.CacheMisses,
		result.DirectPrefixHits, result.DirectPrefixMisses, result.DiscoveryDuration)
}

func runFilePathFilters(
	ctx context.Context,
	proc *process.Process,
	node *plan.Node,
	fpFilters []*plan.Expr,
	fileList []string,
	fileSize []int64,
) ([]string, []int64, []*plan.Expr, error) {
	filterNode := plan2.DeepCopyNode(node)
	filterNode.FilterList = fpFilters
	outFileList, outFileSize, leftover, err := external.FilterFileList(ctx, filterNode, proc, fileList, fileSize)
	if err != nil {
		return nil, nil, nil, err
	}
	return outFileList, outFileSize, leftover, nil
}

func toLowerSet(cols []string) map[string]bool {
	m := make(map[string]bool, len(cols))
	for _, col := range cols {
		m[sqlcompat.ToLower(col)] = true
	}
	return m
}

func (c *Compile) compileExternScan(node *plan.Node) ([]*Scope, error) {
	return c.compileExternScanWithPlanNodeID(node, -1)
}

func (c *Compile) compileExternScanWithPlanNodeID(node *plan.Node, planNodeID int32) ([]*Scope, error) {
	if c.isPrepare {
		return nil, cantCompileForPrepareErr
	}
	ctx, span := trace.Start(c.proc.Ctx, "compileExternScan")
	defer span.End()
	start := time.Now()
	defer func() {
		if t := time.Since(start); t > time.Second {
			c.proc.Infof(ctx, "compileExternScan cost %v", t)
		}
	}()

	if node.ExternScan != nil && node.ExternScan.Type == int32(plan.ExternType_MONGODB_TB) {
		if err := c.hydrateMongoScan(node); err != nil {
			return nil, err
		}
		scope := c.constructScopeForExternal(c.addr, false)
		currentFirstFlag := c.anal.isFirst
		op := mongoscan.NewArgument().WithScan(node.ExternScan.MongodbScan)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		scope.setRootOperator(op)
		c.anal.isFirst = false
		return []*Scope{scope}, nil
	}

	err, strictSqlMode := StrictSqlMode(c.proc)
	if err != nil {
		return nil, err
	}

	if node.ExternScan != nil && node.ExternScan.Type == int32(plan.ExternType_DATASTREAM_TB) {
		return c.compileDatastreamScan(node, strictSqlMode)
	}

	if node.ExternScan != nil && node.ExternScan.Type == int32(plan.ExternType_FOREIGN_TB) {
		return c.compileForeignScan(node, strictSqlMode)
	}
	if node.ExternScan != nil && node.ExternScan.Type == int32(plan.ExternType_KAFKA_TB) {
		return c.compileKafkaScan(node, strictSqlMode)
	}

	if node.ExternScan != nil && node.ExternScan.Type == int32(plan.ExternType_ICEBERG_TB) {
		access, err := c.checkIcebergScanAccess(node)
		if err != nil {
			return nil, err
		}
		return c.compileIcebergScanWithAccessForPlanNode(planNodeID, node, strictSqlMode, access)
	}

	param, err := c.getExternParam(c.proc, node.ExternScan, node.TableDef.Createsql)
	if err != nil {
		return nil, err
	}

	strictSqlMode = effectiveExternalStrictMode(c.proc, param, strictSqlMode)
	if param.ScanType == tree.INLINE {
		return c.compileExternValueScan(node, param, strictSqlMode)
	}

	fileList, fileSize, err := c.getExternalFileListAndSize(node, param)
	if err != nil {
		return nil, err
	}

	if len(fileList) == 0 {
		ret := newScope(Merge)
		ret.NodeInfo = getEngineNode(c)
		ret.NodeInfo.Mcpu = 1
		ret.DataSource = &Source{isConst: true, node: node}

		currentFirstFlag := c.anal.isFirst

		op, err := constructValueScan(c.proc, nil)
		if err != nil {
			return nil, err
		}
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ret.setRootOperator(op)
		c.anal.isFirst = false

		ret.Proc = c.proc.NewNoContextChildProc(0)
		return []*Scope{ret}, nil
	}

	if param.HivePartitioning {
		return c.compileExternScanHiveFileFanout(node, param, fileList, fileSize, strictSqlMode)
	}
	if param.ExternType == int32(plan.ExternType_LOAD) &&
		param.Format == tree.PARQUET &&
		param.Parallel {
		rowGroups, footerStats, err := c.readLoadParquetRowGroupMetadata(node, param, fileList, fileSize)
		if err != nil {
			return nil, err
		}
		logutil.Debugf("parquet load footer metadata: files=%d row_groups=%d rows=%d read_calls=%d read_bytes=%d duration=%s",
			footerStats.Files, footerStats.RowGroups, footerStats.Rows,
			footerStats.ReadCalls, footerStats.ReadBytes, footerStats.Duration)
		if footerStats.RowGroups > parquetRowGroupFileCount(rowGroups) {
			return c.compileExternScanParquetRowGroupFanout(node, param, fileList, fileSize, rowGroups, strictSqlMode)
		}
		if len(fileList) > 1 {
			return c.compileExternScanParquetLoadFileFanout(node, param, fileList, fileSize, strictSqlMode)
		}
	}
	if multiFileFanoutEligible(param, len(fileList)) {
		return c.compileExternScanMultiFileFanout(node, param, fileList, fileSize, strictSqlMode)
	}

	readParallel, writeParallel := c.getReadWriteParallelFlag(param, fileList)

	if readParallel && writeParallel {
		return c.compileExternScanParallelReadWrite(node, param, fileList, fileSize, strictSqlMode)
	} else if writeParallel {
		return c.compileExternScanParallelWrite(node, param, fileList, fileSize, strictSqlMode)
	} else {
		return c.compileExternScanSerialReadWrite(node, param, fileList, fileSize, strictSqlMode)
	}
}

// compileDatastreamScan builds the single-scope pipeline for a datastream
// external table: deparse the pushable filter conjuncts into the pushdown
// hint, optionally drop them from local rechecking (recheck=false), and run
// the external operator with a DataStreamReader.  node is the compile-owned
// deep copy, so trimming its FilterList only affects this pipeline's
// downstream restrict.
func (c *Compile) compileDatastreamScan(node *plan.Node, strictSqlMode bool) ([]*Scope, error) {
	ds := node.ExternScan.GetDatastreamScan()
	if ds == nil {
		return nil, moerr.NewInvalidInput(c.proc.Ctx, "datastream external table is missing scan metadata")
	}
	// The pushed filter can only be sent to the server when the user has
	// opted into trusting the server's predicate semantics (recheck=false).
	//
	// A pushed predicate is NOT provably superset-preserving across engines:
	// the server may drop a row MO would keep under a different collation,
	// time zone, or coercion (e.g. a case-insensitive source evaluating
	// `s <> 'a'` drops both 'a' and 'A', but MO distinguishes them and wants
	// the 'A' row). Local recheck can only *remove* over-returned rows, never
	// restore ones the source already filtered out — so pushing in the
	// recheck=true default would under-return. Therefore recheck=true (the
	// safe default) sends no narrowing filter: the server returns the full
	// datasource and MO applies every predicate locally, which is correct
	// under any server semantics. recheck=false trusts the server for exactly
	// the conjuncts that were pushed; conjuncts the deparser could not express
	// always stay local.
	if !ds.Recheck {
		pushedText, pushed := sqldatastream.DeparseFilters(node.FilterList, node.TableDef.Cols, c.proc.GetSessionInfo().TimeZone)
		ds.PushedFilter = pushedText
		if pushedText != "" {
			kept := make([]*plan.Expr, 0, len(node.FilterList))
			for i, expr := range node.FilterList {
				if !pushed[i] {
					kept = append(kept, expr)
				}
			}
			node.FilterList = kept
		}
	}

	param := external.DatastreamExternParam()
	param.Ctx = c.proc.Ctx

	scope := c.constructScopeForExternal(c.addr, false)
	currentFirstFlag := c.anal.isFirst
	op := constructExternal(node, param, c.proc.Ctx, nil, nil, nil, strictSqlMode)
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	scope.setRootOperator(op)
	c.anal.isFirst = false
	return []*Scope{scope}, nil
}

// compileForeignScan compiles a scan of an ESQL/SQL foreign external table.
// The query texts to run are derived from __mo_query predicates (falling back
// to the table's 'query' option) and become the scan's FileList: one query is
// one virtual file. The scope is pinned to the session's CN with Mcpu=1 --
// the session-local connection cache must be reachable, and foreign queries
// within one scan run sequentially. Separate scans in one MO query are
// separate scopes and run concurrently.
func (c *Compile) compileForeignScan(node *plan.Node, strictSqlMode bool) ([]*Scope, error) {
	fs := node.ExternScan.GetForeignScan()
	if fs == nil {
		return nil, moerr.NewInvalidInput(c.proc.Ctx, "foreign external table is missing scan metadata")
	}

	queryList, err := external.DeriveForeignQueryList(c.proc.Ctx, node, c.proc)
	if err != nil {
		return nil, err
	}
	if len(queryList) == 0 {
		if fs.DefaultQuery == "" {
			return nil, moerr.NewInvalidInputf(c.proc.Ctx,
				"%s external table requires a __mo_query = '<text>' predicate or a 'query' table option", fs.Kind)
		}
		queryList = []string{fs.DefaultQuery}
	}
	// Apply ALL query-level conjuncts to the candidate list (the generating
	// =/IN ones trivially pass; non-generating ones like LIKE may prune) and
	// keep only row-level conjuncts in the compile-owned node's FilterList.
	fileSize := make([]int64, len(queryList))
	for i := range fileSize {
		fileSize[i] = -1
	}
	queryList, fileSize, residual, err := external.FilterFileList(c.proc.Ctx, node, c.proc, queryList, fileSize)
	if err != nil {
		return nil, err
	}
	// Predicate pushdown, SQL only and opt-in ('pushdown' = 'true'): wrap each
	// query text as a derived table carrying the conjuncts MO can render, and
	// stop evaluating those locally -- the source has them now.
	//
	// Opting in is a statement about the source: that its result columns are
	// the DECLARED ones, by name, because a WHERE clause has to name what it
	// filters and MO writes the names it knows. The reader checks that claim
	// against the columns the source actually answers with, and errors when it
	// does not hold. Predicates MO cannot render stay local, since there is
	// nothing to send.
	if fs.Pushdown && fs.Kind == foreignext.KindSQL && len(residual) > 0 {
		// Bare identifiers: the quoting character is dialect-specific, and
		// sql_tvf speaks to PostgreSQL as well as MySQL.
		filter, pushed := sqldatastream.DeparseFiltersBareIdents(
			residual, pushdownCols(node.TableDef.Cols), c.proc.GetSessionInfo().TimeZone)
		if filter != "" {
			for i := range queryList {
				queryList[i] = foreignext.WrapPushdownQuery(queryList[i], filter)
			}
			kept := make([]*plan.Expr, 0, len(residual))
			for i, expr := range residual {
				if !pushed[i] {
					kept = append(kept, expr)
				}
			}
			residual = kept
		}
	}
	node.FilterList = residual

	param := external.ForeignExternParam(fs.Kind)
	param.Ctx = c.proc.Ctx

	scope := c.constructScopeForExternal(c.addr, false)
	currentFirstFlag := c.anal.isFirst
	op := constructExternal(node, param, c.proc.Ctx, queryList, fileSize, nil, strictSqlMode)
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	scope.setRootOperator(op)
	c.anal.isFirst = false
	return []*Scope{scope}, nil
}

// pushdownCols masks the synthetic external-scan columns out of a scan's
// column list.  They exist only inside MO -- __mo_query selects which query
// runs, the error-mode columns are synthesized by the reader -- so a conjunct
// mentioning one must never be rendered into the source's WHERE clause.  The
// deparser resolves column refs by position and already refuses a nil entry,
// so blanking the slot is enough.
//
// The mask is by name, which is blunter than the (name, ColId) scoping used
// elsewhere: a pre-existing schema may hold a REAL column called __mo_query,
// and masking it merely costs that one conjunct its pushdown.
func pushdownCols(cols []*plan.ColDef) []*plan.ColDef {
	masked := make([]*plan.ColDef, len(cols))
	for i, col := range cols {
		if col == nil || catalog.IsReservedExternalColName(col.Name) {
			continue
		}
		masked[i] = col
	}
	return masked
}

// compileKafkaScan compiles a scan of a Kafka external table. The read
// position/limits come from the __mo_read_* control predicates (consumed
// here); the scope is pinned to the session's CN with Mcpu=1 — the read is a
// single ordered partition consume, and LAST_KAFKA_MESSAGE_ID() lives in the
// session.
func (c *Compile) compileKafkaScan(node *plan.Node, strictSqlMode bool) ([]*Scope, error) {
	ks := node.ExternScan.GetKafkaScan()
	if ks == nil {
		return nil, moerr.NewInvalidInput(c.proc.Ctx, "kafka external table is missing scan metadata")
	}
	if err := external.DeriveKafkaReadControl(c.proc.Ctx, node, c.proc); err != nil {
		return nil, err
	}

	param := external.KafkaExternParam(ks)
	param.Ctx = c.proc.Ctx

	scope := c.constructScopeForExternal(c.addr, false)
	currentFirstFlag := c.anal.isFirst
	op := constructExternal(node, param, c.proc.Ctx, nil, nil, nil, strictSqlMode)
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	scope.setRootOperator(op)
	c.anal.isFirst = false
	return []*Scope{scope}, nil
}

func (c *Compile) hydrateMongoScan(node *plan.Node) error {
	if node == nil || node.ExternScan == nil || node.ExternScan.MongodbScan == nil {
		return moerr.NewInvalidInput(c.proc.Ctx, "MongoDB external table is missing scan metadata")
	}
	scan := node.ExternScan.MongodbScan
	accountID, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return err
	}
	res, err := c.runSqlWithResultAndOptions(
		sqlmongodb.GetMappingByTableIDSQL(accountID, scan.TableId),
		NoAccountId,
		executor.StatementOption{}.WithDisableLog(),
	)
	if err != nil {
		return err
	}
	defer res.Close()
	found := false
	var parseErr error
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 || len(cols) < 9 {
			return true
		}
		mappingIDs := executor.GetFixedRows[uint64](cols[0])
		connectionIDs := executor.GetFixedRows[uint64](cols[1])
		versions := executor.GetFixedRows[uint64](cols[2])
		parallelism := executor.GetFixedRows[int32](cols[6])
		disabled := executor.GetFixedRows[uint64](cols[7])
		mappingVersions := executor.GetFixedRows[uint64](cols[8])
		if len(mappingIDs) == 0 || len(connectionIDs) == 0 || len(versions) == 0 || len(parallelism) == 0 || len(disabled) == 0 || len(mappingVersions) == 0 {
			parseErr = moerr.NewInternalError(c.proc.Ctx, "MongoDB catalog mapping row has invalid types")
			return false
		}
		if disabled[0] != 0 {
			parseErr = moerr.NewInvalidInput(c.proc.Ctx, "MongoDB connection is disabled")
			return false
		}
		var columns []sqlmongodb.ColumnMapping
		if err := json.Unmarshal(cols[5].GetBytesAt(0), &columns); err != nil {
			parseErr = moerr.NewInternalError(c.proc.Ctx, "MongoDB catalog column mapping is invalid")
			return false
		}
		catalogMapping := sqlmongodb.TableMapping{
			TableID: scan.TableId, MappingID: mappingIDs[0], ConnectionID: connectionIDs[0],
			Database: string(cols[3].GetBytesAt(0)), Collection: string(cols[4].GetBytesAt(0)),
			Columns: columns, MaxParallelism: parallelism[0], Version: mappingVersions[0],
		}
		if !sqlmongodb.MappingDefinitionMatchesPlan(catalogMapping, scan) {
			parseErr = moerr.NewInvalidInput(c.proc.Ctx, "MongoDB table mapping changed during planning; retry the statement")
			return false
		}
		columns, parseErr = projectedMongoColumns(c.proc.Ctx, columns, node.TableDef)
		if parseErr != nil {
			return false
		}
		scan.MappingId = mappingIDs[0]
		scan.MappingVersion = mappingVersions[0]
		scan.ConnectionId = connectionIDs[0]
		scan.ConnectionVersion = versions[0]
		scan.Database = string(cols[3].GetBytesAt(0))
		scan.Collection = string(cols[4].GetBytesAt(0))
		scan.Columns = sqlmongodb.ColumnsToPlan(columns)
		scan.ProjectedPaths = projectedMongoPlanPaths(columns)
		scan.MaxParallelism = parallelism[0]
		found = true
		return false
	})
	if parseErr != nil {
		return parseErr
	}
	if !found {
		return moerr.NewInvalidInput(c.proc.Ctx, "MongoDB table mapping does not exist for this account")
	}
	if scan.MaxParallelism != 1 {
		return moerr.NewNotSupported(c.proc.Ctx, "MongoDB MVP requires max_parallelism=1")
	}
	scan.PushedPredicate, scan.ResidualFilterDigest = sqlmongodb.PushdownPlanFilters(c.proc.Ctx, node.FilterList, scan.Columns)
	return nil
}

func projectedMongoColumns(ctx context.Context, columns []sqlmongodb.ColumnMapping, tableDef *plan.TableDef) ([]sqlmongodb.ColumnMapping, error) {
	if tableDef == nil {
		return nil, moerr.NewInternalError(ctx, "MongoDB external scan is missing its table definition")
	}
	names := make([]string, 0, len(tableDef.Cols))
	for _, column := range tableDef.Cols {
		if column != nil && !column.Hidden {
			names = append(names, column.Name)
		}
	}
	if len(names) == 0 {
		return nil, moerr.NewInternalError(ctx, "MongoDB external scan has no retained mapped columns")
	}
	return sqlmongodb.ProjectColumnsByName(ctx, columns, names)
}

func projectedMongoPlanPaths(columns []sqlmongodb.ColumnMapping) []string {
	result := make([]string, 0, len(columns))
	seen := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		if _, ok := seen[column.Path]; ok {
			continue
		}
		seen[column.Path] = struct{}{}
		result = append(result, column.Path)
	}
	return result
}

func (c *Compile) getParallelSizeForExternalScan(node *plan.Node, cpuNum int) int {
	if node.Stats == nil {
		return cpuNum
	}
	totalSize := node.Stats.Cost * node.Stats.Rowsize
	parallelSize := int(totalSize / float64(colexec.WriteS3Threshold))
	if parallelSize < 1 {
		return 1
	} else if parallelSize < cpuNum {
		return parallelSize
	}
	return cpuNum
}

func (c *Compile) getLoadWriteS3ParallelSize(node *plan.Node, cpuNum int) int {
	parallelSize := c.getParallelSizeForExternalScan(node, cpuNum)
	if c.anal != nil && c.anal.qry != nil && c.anal.qry.LoadTag {
		parallelSize = min(parallelSize, loadWriteS3ParallelSizeLimit)
	}
	return parallelSize
}

// load data inline goes here, should always be single parallel
func (c *Compile) compileExternValueScan(node *plan.Node, param *tree.ExternParam, strictSqlMode bool) ([]*Scope, error) {
	s := c.constructScopeForExternal(c.addr, false)
	currentFirstFlag := c.anal.isFirst
	op := constructExternal(node, param, c.proc.Ctx, nil, nil, nil, strictSqlMode)
	op.SetIdx(c.anal.curNodeIdx)
	op.SetIsFirst(currentFirstFlag)
	s.setRootOperator(op)
	c.anal.isFirst = false
	return []*Scope{s}, nil
}

// construct one thread to read the file data, then dispatch to mcpu thread to get the filedata for insert
func (c *Compile) compileExternScanParallelWrite(node *plan.Node, param *tree.ExternParam, fileList []string, fileSize []int64, strictSqlMode bool) ([]*Scope, error) {
	loadEmptyNumericAsZero := param.ExternType == int32(plan.ExternType_LOAD) &&
		(param.Parallel || param.ParallelLoadRequested)
	param.Parallel = false
	fileOffsetTmp := make([]*pipeline.FileOffset, len(fileList))
	for i := 0; i < len(fileList); i++ {
		fileOffsetTmp[i] = &pipeline.FileOffset{}
		fileOffsetTmp[i].Offset = make([]int64, 0)
		fileOffsetTmp[i].Offset = append(fileOffsetTmp[i].Offset, []int64{0, -1}...)
	}
	scope := c.constructScopeForExternal(c.addr, false)
	currentFirstFlag := c.anal.isFirst
	extern := constructExternal(node, param, c.proc.Ctx, fileList, fileSize, fileOffsetTmp, strictSqlMode)
	parallelLoad := true
	if len(fileList) > 0 && crt.GetCompressType(param.CompressType, fileList[0]) != tree.NOCOMPRESS {
		parallelLoad = false
	}
	extern.Es.ParallelLoad = parallelLoad
	extern.Es.LoadEmptyNumericAsZero = loadEmptyNumericAsZero
	extern.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	scope.setRootOperator(extern)
	c.anal.isFirst = false

	mcpu := c.getLoadWriteS3ParallelSize(node, c.ncpu) // dop of insert scopes
	if mcpu == 1 {
		return []*Scope{scope}, nil
	}

	ss := make([]*Scope, mcpu)
	for i := 0; i < mcpu; i++ {
		ss[i] = c.constructLoadMergeScope()
	}
	dispatchOp, err := constructLocalDispatchFromScopes(0, ss, scope)
	if err != nil {
		return nil, err
	}
	dispatchOp.FuncId = dispatch.SendToAnyLocalFunc
	dispatchOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
	scope.setRootOperator(dispatchOp)

	ss[0].PreScopes = append(ss[0].PreScopes, scope)
	c.anal.isFirst = false
	return ss, nil
}

func GetExternParallelSize(totalSize int64, cpuNum int) int {
	parallelSize := int(totalSize / int64(colexec.WriteS3Threshold))
	if parallelSize < 1 {
		return 1
	} else if parallelSize < cpuNum {
		return parallelSize
	}
	return cpuNum
}

type hiveFileShard struct {
	node     engine.Node
	fileList []string
	fileSize []int64
}

type parquetRowGroupMeta struct {
	fileIndex     int32
	rowGroupIndex int32
	numRows       int64
	bytes         int64
}

type parquetFooterStats struct {
	Files     int
	RowGroups int
	Rows      int64
	Bytes     int64
	ReadCalls int64
	ReadBytes int64
	Duration  time.Duration
}

type parquetRowGroupScopeShard struct {
	node            engine.Node
	fileList        []string
	fileSize        []int64
	rowGroupShards  []*pipeline.ParquetRowGroupShard
	originalToLocal map[int32]int32
}

type icebergDataFileScopeShard struct {
	node      engine.Node
	fileList  []string
	fileSize  []int64
	dataTasks []*pipeline.IcebergDataFileTask
}

type icebergExternalScanRuntime struct {
	dataTasks            []*pipeline.IcebergDataFileTask
	deleteTasks          []*pipeline.IcebergDeleteFileTask
	columns              []*pipeline.IcebergColumnMapping
	snapshot             *pipeline.IcebergSnapshotRuntime
	objectIORef          string
	hiddenReadCols       []int32
	planningStats        process.ParquetProfileStats
	needRowOrdinal       bool
	deleteMaxMemoryBytes int64
	deleteSpillEnabled   bool
}

func (c *Compile) compileExternScanHiveFileFanout(node *plan.Node, param *tree.ExternParam, fileList []string, fileSize []int64, strictSqlMode bool) ([]*Scope, error) {
	return c.compileExternScanWholeFileFanout(node, param, fileList, fileSize, strictSqlMode)
}

func (c *Compile) compileExternScanParquetLoadFileFanout(node *plan.Node, param *tree.ExternParam, fileList []string, fileSize []int64, strictSqlMode bool) ([]*Scope, error) {
	return c.compileExternScanWholeFileFanout(node, param, fileList, fileSize, strictSqlMode)
}

func (c *Compile) compileExternScanMultiFileFanout(node *plan.Node, param *tree.ExternParam, fileList []string, fileSize []int64, strictSqlMode bool) ([]*Scope, error) {
	return c.compileExternScanWholeFileFanout(node, param, fileList, fileSize, strictSqlMode)
}

// multiFileFanoutEligible states the rule for parallelising a row-oriented
// external file read: more than one file means whole files are distributed to
// threads, one shard per scope, each file read start to finish by a single
// reader.  The byte-offset read split then belongs to the single-file case,
// where it is the only parallelism available.
//
// Whole files are also the only shape a compressed source can take, and they
// keep the per-file contracts an offset split cannot honour: IGNORE n LINES
// applies to every file, not just the first.
//
// Parquet is excluded in both roles: it splits and redistributes row groups
// on its own path above, and that behaviour is deliberately left alone.  Hive
// partitioning is likewise decided earlier: it always fans out whole files.
//
// A LOAD honours its explicit `parallel` opt-out.  The gate reads
// ParallelLoadRequested as well as Parallel because file count, not byte count,
// is the unit of parallelism here, while bind time clears Parallel for inputs
// under LoadParallelMinSize (128MB) -- which most many-small-files loads are.
// An external table scan has no such option, so file count alone decides.
func multiFileFanoutEligible(param *tree.ExternParam, fileCount int) bool {
	if param == nil || fileCount <= 1 ||
		param.Format == tree.PARQUET {
		return false
	}
	switch param.ExternType {
	case int32(plan.ExternType_LOAD):
		// Same "the user asked for parallel" test constructExternal uses for
		// LoadEmptyNumericAsZero: Parallel alone is not enough, because bind
		// clears it by size after recording the request.
		return param.Parallel || param.ParallelLoadRequested
	case int32(plan.ExternType_EXTERNAL_TB):
		return true
	default:
		return false
	}
}

func (c *Compile) compileExternScanWholeFileFanout(node *plan.Node, param *tree.ExternParam, fileList []string, fileSize []int64, strictSqlMode bool) ([]*Scope, error) {
	nodes := c.getHiveFileFanoutNodes(param, len(fileList))
	shards := splitHiveFileShards(fileList, fileSize, nodes)
	if len(shards) <= 1 {
		serialParam := *param
		serialParam.Parallel = false
		return c.compileExternScanSerialReadWrite(node, &serialParam, fileList, fileSize, strictSqlMode)
	}

	ss := make([]*Scope, 0, len(shards))
	stageNodes := c.queryWorkerStageNodes()
	currentFirstFlag := c.anal.isFirst
	for i := range shards {
		shard := shards[i]
		shardParam := new(tree.ExternParam)
		*shardParam = *param
		// Each fanout scope scans whole parquet files. Keeping Parallel=false
		// avoids the generic parallel path's per-file offset splitting while
		// preserving Extern.Filepath as the Hive base path for partition fills.
		shardParam.Parallel = false

		remote := param.ScanType == tree.S3 && len(stageNodes) > 0
		var remoteCreateSql string
		if remote {
			var err error
			if remoteCreateSql, err = resolvedExternParamJSON(shardParam); err != nil {
				return nil, err
			}
		}
		scope := c.constructScopeForExternalNode(shard.node, remote)
		scope.NodeInfo.Mcpu = 1
		scope.IsLoad = true
		op := constructExternal(
			node, shardParam, c.proc.Ctx,
			shard.fileList, shard.fileSize,
			makeWholeFileOffsets(len(shard.fileList)),
			strictSqlMode,
		)
		if remote {
			op.Es.CreateSql = remoteCreateSql
		}
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		scope.setRootOperator(op)
		ss = append(ss, scope)
	}
	c.anal.isFirst = false
	return ss, nil
}

// resolvedExternParamJSON serializes a compile-time normalized external param
// for a shard that may run on another CN.  The remote codec carries only
// CreateSql, which for an external table is the stored DDL: it lacks the
// ExternType taken from the plan (so the reader would apply LOAD's exact
// column-count rule) and any stage-resolved S3 settings.
//
// The receiver rebuilds S3Param from Option with InitS3Param, and CNs of every
// version do so, so the resolved settings are written back into Option in the
// keys InitS3Param reads.  That keeps the payload readable by a CN from before
// this change during a rolling upgrade: no new field is needed.  Fields that
// are process-local or unused by the reader are dropped; the receiver installs
// its own FileService.
func resolvedExternParamJSON(param *tree.ExternParam) (string, error) {
	resolved := *param
	resolved.FileService = nil
	resolved.Ctx = nil
	if resolved.Tail != nil {
		tail := *resolved.Tail
		tail.ColumnList = nil
		tail.Assignments = nil
		resolved.Tail = &tail
	}
	if resolved.ScanType == tree.S3 && resolved.S3Param != nil {
		resolved.Option = s3ParamOptions(resolved.Option, resolved.S3Param)
	}
	b, err := json.Marshal(&resolved)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// s3ParamOptions returns option with its S3 location and credential keys
// replaced by the values in s3, the inverse of the corresponding InitS3Param
// cases.  Other keys (hive partitioning, format, compression, ...) are kept.
// "filepath" is dropped too: the serialized Filepath is already resolved, and a
// stage-backed source's option would not name it.
func s3ParamOptions(option []string, s3 *tree.S3Parameter) []string {
	out := make([]string, 0, len(option)+16)
	for i := 0; i+1 < len(option); i += 2 {
		switch strings.ToLower(option[i]) {
		case "endpoint", "region", "access_key_id", "secret_access_key",
			"bucket", "provider", "role_arn", "external_id", "filepath":
			continue
		}
		out = append(out, option[i], option[i+1])
	}
	for _, kv := range [...][2]string{
		{"endpoint", s3.Endpoint},
		{"region", s3.Region},
		{"access_key_id", s3.APIKey},
		{"secret_access_key", s3.APISecret},
		{"bucket", s3.Bucket},
		{"provider", s3.Provider},
		{"role_arn", s3.RoleArn},
		{"external_id", s3.ExternalId},
	} {
		if kv[1] != "" {
			out = append(out, kv[0], kv[1])
		}
	}
	return out
}

func (c *Compile) compileExternScanIcebergFileFanout(
	node *plan.Node,
	param *tree.ExternParam,
	runtime icebergExternalScanRuntime,
	strictSqlMode bool,
) ([]*Scope, error) {
	runtime.dataTasks = compactIcebergDataTasks(runtime.dataTasks)
	fileList, fileSize := icebergDataTaskFiles(runtime.dataTasks)
	shardParam := new(tree.ExternParam)
	*shardParam = *param
	shardParam.Parallel = false
	return c.compileExternScanIcebergShard(node, shardParam, runtime, icebergDataFileScopeShard{
		node:      engine.Node{Addr: c.addr, Mcpu: 1},
		fileList:  fileList,
		fileSize:  fileSize,
		dataTasks: runtime.dataTasks,
	}, strictSqlMode)
}

func (c *Compile) compileExternScanIcebergShard(
	node *plan.Node,
	param *tree.ExternParam,
	runtime icebergExternalScanRuntime,
	shard icebergDataFileScopeShard,
	strictSqlMode bool,
) ([]*Scope, error) {
	ss := make([]*Scope, 1)
	ss[0] = c.constructScopeForExternal(shard.node.Addr, param.Parallel)
	ss[0].NodeInfo.Mcpu = 1
	ss[0].IsLoad = true

	currentFirstFlag := c.anal.isFirst
	op := constructExternal(
		node, param, c.proc.Ctx,
		shard.fileList, shard.fileSize,
		makeWholeFileOffsets(len(shard.fileList)),
		strictSqlMode,
	)
	if err := attachIcebergRuntimeToExternal(c.proc.Ctx, op, runtime, shard.dataTasks); err != nil {
		return nil, err
	}
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	ss[0].setRootOperator(op)
	c.anal.isFirst = false
	return ss, nil
}

func (c *Compile) compileExternScanParquetRowGroupFanout(
	node *plan.Node,
	param *tree.ExternParam,
	fileList []string,
	fileSize []int64,
	rowGroups []parquetRowGroupMeta,
	strictSqlMode bool,
) ([]*Scope, error) {
	nodes := c.getHiveFileFanoutNodes(param, len(rowGroups))
	shards, err := splitParquetRowGroupShards(fileList, fileSize, rowGroups, nodes)
	if err != nil {
		return nil, err
	}
	if len(shards) <= 1 {
		serialParam := *param
		serialParam.Parallel = false
		return c.compileExternScanSerialReadWrite(node, &serialParam, fileList, fileSize, strictSqlMode)
	}

	ss := make([]*Scope, 0, len(shards))
	stageNodes := c.queryWorkerStageNodes()
	currentFirstFlag := c.anal.isFirst
	for i := range shards {
		shard := shards[i]
		shardParam := new(tree.ExternParam)
		*shardParam = *param
		shardParam.Parallel = false

		remote := param.ScanType == tree.S3 && len(stageNodes) > 0
		scope := c.constructScopeForExternalNode(shard.node, remote)
		scope.NodeInfo.Mcpu = 1
		scope.IsLoad = true
		op := constructExternal(
			node, shardParam, c.proc.Ctx,
			shard.fileList, shard.fileSize,
			makeWholeFileOffsets(len(shard.fileList)),
			strictSqlMode,
		)
		op.Es.ParquetRowGroupShards = shard.rowGroupShards
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		scope.setRootOperator(op)
		ss = append(ss, scope)
	}
	c.anal.isFirst = false
	return ss, nil
}

func (c *Compile) readLoadParquetRowGroupMetadata(
	node *plan.Node,
	param *tree.ExternParam,
	fileList []string,
	fileSize []int64,
) ([]parquetRowGroupMeta, parquetFooterStats, error) {
	ctx := param.Ctx
	if ctx == nil && c.proc != nil {
		ctx = c.proc.Ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}

	start := time.Now()
	stats := parquetFooterStats{Files: len(fileList)}
	metas := make([]parquetRowGroupMeta, 0)
	for fileIdx, filePath := range fileList {
		size := hiveFileSizeAt(fileSize, fileIdx)
		var reader io.ReaderAt
		var footerReader *compileParquetFooterReaderAt
		if param.ScanType == tree.INLINE {
			reader = strings.NewReader(param.Data)
			size = int64(len(param.Data))
		} else {
			fs, readPath, err := plan2.GetForETLWithType(param, filePath)
			if err != nil {
				return nil, stats, err
			}
			if size <= 0 {
				st, err := fs.StatFile(ctx, readPath)
				if err != nil {
					return nil, stats, err
				}
				size = st.Size
			}
			footerReader = &compileParquetFooterReaderAt{
				fs:       fs,
				readPath: readPath,
				ctx:      ctx,
			}
			reader = footerReader
		}
		stats.Bytes += size

		f, err := parquet.OpenFile(reader, size)
		if footerReader != nil {
			stats.ReadCalls += footerReader.readCalls
			stats.ReadBytes += footerReader.readBytes
		}
		if err != nil {
			return nil, stats, moerr.ConvertGoError(ctx, err)
		}
		if f.NumRows() == 0 {
			if err := validateEmptyParquetLoadFile(ctx, node, param, f); err != nil {
				return nil, stats, err
			}
			continue
		}
		rowGroups := f.RowGroups()
		stats.RowGroups += len(rowGroups)
		totalRows := f.NumRows()
		for rowGroupIdx, rowGroup := range rowGroups {
			rows := rowGroup.NumRows()
			stats.Rows += rows
			metas = append(metas, parquetRowGroupMeta{
				fileIndex:     int32(fileIdx),
				rowGroupIndex: int32(rowGroupIdx),
				numRows:       rows,
				bytes:         estimateParquetRowGroupBytes(size, totalRows, rows, len(rowGroups)),
			})
		}
	}
	stats.Duration = time.Since(start)
	return metas, stats, nil
}

func validateEmptyParquetLoadFile(ctx context.Context, node *plan.Node, param *tree.ExternParam, f *parquet.File) error {
	if param == nil || f == nil {
		return nil
	}
	attrs := buildExternalAttrs(node)
	if param.ExternType == int32(plan.ExternType_LOAD) &&
		externalColumnListLen(node) > int32(len(attrs)) {
		return moerr.NewNYI(ctx, "parquet load with @variables in column list")
	}
	if param.HivePartitioning {
		return nil
	}
	parquetColCnt := len(f.Root().Columns())
	tableColCnt := getCompileParquetExpectedColCnt(param, attrs)
	if parquetColCnt != tableColCnt {
		return moerr.NewInvalidInputf(ctx,
			"column count mismatch: parquet file has %d columns, but table has %d columns",
			parquetColCnt, tableColCnt)
	}
	return nil
}

func getCompileParquetExpectedColCnt(param *tree.ExternParam, attrs []plan.ExternAttr) int {
	cnt := 0
	for _, attr := range attrs {
		if catalog.ContainExternalHidenCol(attr.ColName) {
			continue
		}
		if compileParquetIsHivePartitionCol(param, attr.ColName) {
			continue
		}
		cnt++
	}
	return cnt
}

func compileParquetIsHivePartitionCol(param *tree.ExternParam, colName string) bool {
	if param == nil || !param.HivePartitioning {
		return false
	}
	lower := sqlcompat.ToLower(colName)
	for _, pc := range param.HivePartitionCols {
		if pc == lower {
			return true
		}
	}
	return false
}

type compileParquetFooterReaderAt struct {
	fs        fileservice.ETLFileService
	readPath  string
	ctx       context.Context
	readCalls int64
	readBytes int64
}

func (r *compileParquetFooterReaderAt) ReadAt(p []byte, off int64) (n int, err error) {
	vec := fileservice.IOVector{
		FilePath: r.readPath,
		Policy:   fileservice.SkipFullFilePreloads,
		Entries: []fileservice.IOEntry{
			{
				Offset: off,
				Size:   int64(len(p)),
				Data:   p,
			},
		},
	}
	if err := r.fs.Read(r.ctx, &vec); err != nil {
		return 0, err
	}
	size := vec.Entries[0].Size
	r.readCalls++
	r.readBytes += size
	return int(size), nil
}

func estimateParquetRowGroupBytes(fileSize, totalRows, rowGroupRows int64, rowGroupCount int) int64 {
	if fileSize <= 0 {
		return 1
	}
	if totalRows > 0 && rowGroupRows > 0 {
		size := int64(float64(fileSize) * float64(rowGroupRows) / float64(totalRows))
		if size > 0 {
			return size
		}
		return 1
	}
	if rowGroupCount > 0 {
		size := fileSize / int64(rowGroupCount)
		if size > 0 {
			return size
		}
	}
	return 1
}

func parquetRowGroupFileCount(rowGroups []parquetRowGroupMeta) int {
	files := make(map[int32]struct{})
	for _, meta := range rowGroups {
		files[meta.fileIndex] = struct{}{}
	}
	return len(files)
}

// capFanoutByMaxDop applies the query's max_dop to the number of readers a
// file fanout places on one CN.  It is the same per-CN cap compileQuery hands
// CalcQueryDOP; the fanouts size their scopes from c.ncpu and worker Mcpu
// directly, so without it a multi-file scan would open more concurrent readers
// than the session allows.
func (c *Compile) capFanoutByMaxDop(mcpu int) int {
	if maxDop := c.pn.GetQuery().GetMaxDop(); maxDop > 0 && int64(mcpu) > maxDop {
		return int(maxDop)
	}
	return mcpu
}

func (c *Compile) getHiveFileFanoutNodes(param *tree.ExternParam, fileCount int) []engine.Node {
	if fileCount <= 0 {
		return nil
	}
	stageNodes := c.queryWorkerStageNodes()
	if param.ScanType == tree.S3 && len(stageNodes) > 0 {
		nodes := make([]engine.Node, 0, fileCount)
		for _, node := range stageNodes {
			mcpu := node.Mcpu
			if mcpu <= 0 {
				mcpu = 1
			}
			if mcpu > external.S3ParallelMaxnum {
				mcpu = external.S3ParallelMaxnum
			}
			mcpu = c.capFanoutByMaxDop(mcpu)
			for i := 0; i < mcpu && len(nodes) < fileCount; i++ {
				n := node
				n.Mcpu = 1
				nodes = append(nodes, n)
			}
			if len(nodes) >= fileCount {
				break
			}
		}
		if len(nodes) > 0 {
			return nodes
		}
	}

	mcpu := c.ncpu
	if mcpu <= 0 {
		mcpu = 1
	}
	mcpu = c.capFanoutByMaxDop(mcpu)
	if mcpu > fileCount {
		mcpu = fileCount
	}
	nodes := make([]engine.Node, mcpu)
	for i := range nodes {
		nodes[i] = engine.Node{Addr: c.addr, Mcpu: 1}
	}
	return nodes
}

func splitHiveFileShards(fileList []string, fileSize []int64, nodes []engine.Node) []hiveFileShard {
	if len(fileList) == 0 || len(nodes) == 0 {
		return nil
	}
	shardCount := len(nodes)
	if shardCount > len(fileList) {
		shardCount = len(fileList)
	}
	shards := make([]hiveFileShard, shardCount)
	loads := make([]int64, shardCount)
	for i := range shards {
		shards[i].node = nodes[i]
	}

	indices := make([]int, len(fileList))
	for i := range indices {
		indices[i] = i
	}
	slices.SortStableFunc(indices, func(a, b int) int {
		return cmp.Compare(hiveFileSizeAt(fileSize, b), hiveFileSizeAt(fileSize, a))
	})

	for _, fileIdx := range indices {
		shardIdx := 0
		for i := 1; i < shardCount; i++ {
			if loads[i] < loads[shardIdx] ||
				(loads[i] == loads[shardIdx] && len(shards[i].fileList) < len(shards[shardIdx].fileList)) {
				shardIdx = i
			}
		}
		shards[shardIdx].fileList = append(shards[shardIdx].fileList, fileList[fileIdx])
		size := hiveFileSizeAt(fileSize, fileIdx)
		shards[shardIdx].fileSize = append(shards[shardIdx].fileSize, size)
		loads[shardIdx] += size
	}

	nonEmpty := shards[:0]
	for _, shard := range shards {
		if len(shard.fileList) > 0 {
			nonEmpty = append(nonEmpty, shard)
		}
	}
	return nonEmpty
}

func splitIcebergDataFileShards(tasks []*pipeline.IcebergDataFileTask, nodes []engine.Node) []icebergDataFileScopeShard {
	if len(tasks) == 0 || len(nodes) == 0 {
		return nil
	}
	shardCount := len(nodes)
	if shardCount > len(tasks) {
		shardCount = len(tasks)
	}
	shards := make([]icebergDataFileScopeShard, shardCount)
	loads := make([]int64, shardCount)
	for i := range shards {
		shards[i].node = nodes[i]
	}

	indices := make([]int, len(tasks))
	for i := range indices {
		indices[i] = i
	}
	slices.SortStableFunc(indices, func(leftIdx, rightIdx int) int {
		left := icebergDataTaskLoad(tasks[leftIdx])
		right := icebergDataTaskLoad(tasks[rightIdx])
		if left != right {
			return cmp.Compare(right, left)
		}
		return cmp.Compare(tasks[leftIdx].FilePath, tasks[rightIdx].FilePath)
	})

	for _, taskIdx := range indices {
		shardIdx := 0
		for i := 1; i < shardCount; i++ {
			if loads[i] < loads[shardIdx] ||
				(loads[i] == loads[shardIdx] && len(shards[i].dataTasks) < len(shards[shardIdx].dataTasks)) {
				shardIdx = i
			}
		}
		task := tasks[taskIdx]
		shards[shardIdx].dataTasks = append(shards[shardIdx].dataTasks, task)
		shards[shardIdx].fileList = append(shards[shardIdx].fileList, task.FilePath)
		size := task.FileSize
		shards[shardIdx].fileSize = append(shards[shardIdx].fileSize, size)
		loads[shardIdx] += icebergDataTaskLoad(task)
	}

	nonEmpty := shards[:0]
	for _, shard := range shards {
		if len(shard.dataTasks) > 0 {
			nonEmpty = append(nonEmpty, shard)
		}
	}
	return nonEmpty
}

func compactIcebergDataTasks(tasks []*pipeline.IcebergDataFileTask) []*pipeline.IcebergDataFileTask {
	if len(tasks) == 0 {
		return nil
	}
	out := tasks[:0]
	for _, task := range tasks {
		if task != nil {
			out = append(out, task)
		}
	}
	return out
}

func icebergDataTaskLoad(task *pipeline.IcebergDataFileTask) int64 {
	if task == nil {
		return 1
	}
	if task.FileSize > 0 {
		return task.FileSize
	}
	if task.RecordCount > 0 {
		return task.RecordCount
	}
	return 1
}

func icebergDataTaskFiles(tasks []*pipeline.IcebergDataFileTask) ([]string, []int64) {
	fileList := make([]string, 0, len(tasks))
	fileSize := make([]int64, 0, len(tasks))
	for _, task := range tasks {
		if task == nil {
			continue
		}
		fileList = append(fileList, task.FilePath)
		fileSize = append(fileSize, task.FileSize)
	}
	return fileList, fileSize
}

func attachIcebergRuntimeToExternal(
	ctx context.Context,
	op *external.External,
	runtime icebergExternalScanRuntime,
	dataTasks []*pipeline.IcebergDataFileTask,
) error {
	if ref := strings.TrimSpace(runtime.objectIORef); ref != "" && !icebergio.RetainObjectIORef(ref) {
		return moerr.NewInternalError(ctx, "Iceberg object IO ref is not registered or expired")
	}
	ensureIcebergHiddenReadColumns(op.Es, runtime.columns)
	op.Es.Attrs = icebergProjectedAttrs(op.Es.Attrs, runtime.columns, runtime.hiddenReadCols)
	op.Es.IcebergDataTasks = dataTasks
	op.Es.IcebergDeleteTasks = filterIcebergDeleteTasksForDataFiles(runtime.deleteTasks, dataTasks)
	op.Es.IcebergColumns = runtime.columns
	op.Es.IcebergSnapshot = runtime.snapshot
	op.Es.IcebergObjectIORef = runtime.objectIORef
	op.Es.IcebergHiddenReadCols = runtime.hiddenReadCols
	op.Es.IcebergPlanningStats = runtime.planningStats
	op.Es.NeedRowOrdinal = runtime.needRowOrdinal
	op.Es.IcebergDeleteMaxMemoryBytes = runtime.deleteMaxMemoryBytes
	op.Es.IcebergDeleteSpillEnabled = runtime.deleteSpillEnabled
	op.Es.ParquetRowGroupShards = icebergDataTaskRowGroupShards(dataTasks)
	return nil
}

func ensureIcebergHiddenReadColumns(
	param *external.ExternalParam,
	columns []*pipeline.IcebergColumnMapping,
) {
	if param == nil || len(columns) == 0 {
		return
	}
	attrByIndex := make(map[int32]struct{}, len(param.Attrs))
	for _, attr := range param.Attrs {
		attrByIndex[attr.ColIndex] = struct{}{}
	}
	for _, column := range columns {
		if column == nil || !column.IsHidden || column.MoColIndex < 0 {
			continue
		}
		idx := int(column.MoColIndex)
		for len(param.Cols) <= idx {
			param.Cols = append(param.Cols, nil)
		}
		if param.Cols[idx] == nil {
			moType := plan.Type{}
			if column.MoType != nil {
				moType = *column.MoType
			}
			param.Cols[idx] = &plan.ColDef{
				Name: icebergFirstNonEmpty(column.CurrentFieldName, column.SnapshotFieldName),
				Typ:  moType,
			}
		}
		if _, ok := attrByIndex[column.MoColIndex]; ok {
			continue
		}
		param.Attrs = append(param.Attrs, plan.ExternAttr{
			ColName:  icebergFirstNonEmpty(column.CurrentFieldName, column.SnapshotFieldName),
			ColIndex: column.MoColIndex,
		})
		attrByIndex[column.MoColIndex] = struct{}{}
	}
}

func icebergFirstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func icebergDataTaskRowGroupShards(tasks []*pipeline.IcebergDataFileTask) []*pipeline.ParquetRowGroupShard {
	if len(tasks) == 0 {
		return nil
	}
	out := make([]*pipeline.ParquetRowGroupShard, 0, len(tasks))
	for idx, task := range tasks {
		if task == nil || task.RowGroupEnd <= task.RowGroupStart {
			continue
		}
		out = append(out, &pipeline.ParquetRowGroupShard{
			FileIndex:     int32(idx),
			RowGroupStart: task.RowGroupStart,
			RowGroupEnd:   task.RowGroupEnd,
			NumRows:       task.RecordCount,
			Bytes:         task.FileSize,
		})
	}
	return out
}

func icebergProjectedAttrs(
	attrs []plan.ExternAttr,
	columns []*pipeline.IcebergColumnMapping,
	hiddenReadCols []int32,
) []plan.ExternAttr {
	if len(attrs) == 0 || (len(columns) == 0 && len(hiddenReadCols) == 0) {
		return attrs
	}
	needed := make(map[int32]struct{}, len(columns)+len(hiddenReadCols))
	for _, mapping := range columns {
		if mapping == nil {
			continue
		}
		needed[mapping.MoColIndex] = struct{}{}
	}
	for _, colIdx := range hiddenReadCols {
		needed[colIdx] = struct{}{}
	}
	if len(needed) == 0 {
		return attrs
	}
	out := attrs[:0]
	for _, attr := range attrs {
		if _, ok := needed[attr.ColIndex]; ok || isIcebergDMLMetadataColumnName(attr.ColName) {
			out = append(out, attr)
		}
	}
	return out
}

func filterIcebergDeleteTasksForDataFiles(
	deleteTasks []*pipeline.IcebergDeleteFileTask,
	dataTasks []*pipeline.IcebergDataFileTask,
) []*pipeline.IcebergDeleteFileTask {
	if len(deleteTasks) == 0 || len(dataTasks) == 0 {
		return nil
	}
	dataFiles := make(map[string]bool, len(dataTasks))
	for _, task := range dataTasks {
		if task != nil && task.FilePath != "" {
			dataFiles[task.FilePath] = true
		}
	}
	filtered := make([]*pipeline.IcebergDeleteFileTask, 0, len(deleteTasks))
	for _, task := range deleteTasks {
		if task == nil {
			continue
		}
		if task.ReferencedDataFile == "" || dataFiles[task.ReferencedDataFile] {
			filtered = append(filtered, task)
		}
	}
	return filtered
}

func splitParquetRowGroupShards(
	fileList []string,
	fileSize []int64,
	rowGroups []parquetRowGroupMeta,
	nodes []engine.Node,
) ([]parquetRowGroupScopeShard, error) {
	if len(rowGroups) == 0 || len(nodes) == 0 {
		return nil, nil
	}
	shardCount := len(nodes)
	if shardCount > len(rowGroups) {
		shardCount = len(rowGroups)
	}
	shards := make([]parquetRowGroupScopeShard, shardCount)
	loads := make([]int64, shardCount)
	for i := range shards {
		shards[i].node = nodes[i]
		shards[i].originalToLocal = make(map[int32]int32)
	}

	indices := make([]int, len(rowGroups))
	for i := range indices {
		indices[i] = i
	}
	slices.SortStableFunc(indices, func(a, b int) int {
		left := rowGroups[a]
		right := rowGroups[b]
		if c := cmp.Compare(parquetRowGroupLoad(right), parquetRowGroupLoad(left)); c != 0 {
			return c
		}
		if c := cmp.Compare(left.fileIndex, right.fileIndex); c != 0 {
			return c
		}
		return cmp.Compare(left.rowGroupIndex, right.rowGroupIndex)
	})

	for _, rowGroupIdx := range indices {
		meta := rowGroups[rowGroupIdx]
		if meta.fileIndex < 0 || int(meta.fileIndex) >= len(fileList) {
			return nil, moerr.NewInternalErrorNoCtxf(
				"invalid parquet row group file index %d for %d files",
				meta.fileIndex, len(fileList),
			)
		}
		if meta.rowGroupIndex < 0 {
			return nil, moerr.NewInternalErrorNoCtxf(
				"invalid parquet row group index %d for file index %d",
				meta.rowGroupIndex, meta.fileIndex,
			)
		}

		shardIdx := 0
		for i := 1; i < shardCount; i++ {
			if loads[i] < loads[shardIdx] ||
				(loads[i] == loads[shardIdx] && len(shards[i].rowGroupShards) < len(shards[shardIdx].rowGroupShards)) {
				shardIdx = i
			}
		}

		localFileIndex := appendParquetShardFile(&shards[shardIdx], fileList, fileSize, meta.fileIndex)
		shards[shardIdx].rowGroupShards = append(shards[shardIdx].rowGroupShards, &pipeline.ParquetRowGroupShard{
			FileIndex:     localFileIndex,
			RowGroupStart: meta.rowGroupIndex,
			RowGroupEnd:   meta.rowGroupIndex + 1,
			NumRows:       meta.numRows,
			Bytes:         meta.bytes,
		})
		loads[shardIdx] += parquetRowGroupLoad(meta)
	}

	nonEmpty := shards[:0]
	for _, shard := range shards {
		if len(shard.rowGroupShards) == 0 {
			continue
		}
		slices.SortStableFunc(shard.rowGroupShards, func(left, right *pipeline.ParquetRowGroupShard) int {
			if c := cmp.Compare(left.FileIndex, right.FileIndex); c != 0 {
				return c
			}
			return cmp.Compare(left.RowGroupStart, right.RowGroupStart)
		})
		shard.rowGroupShards = mergeAdjacentParquetRowGroupShards(shard.rowGroupShards)
		shard.originalToLocal = nil
		nonEmpty = append(nonEmpty, shard)
	}
	return nonEmpty, nil
}

func appendParquetShardFile(shard *parquetRowGroupScopeShard, fileList []string, fileSize []int64, originalFileIndex int32) int32 {
	if localFileIndex, ok := shard.originalToLocal[originalFileIndex]; ok {
		return localFileIndex
	}
	localFileIndex := int32(len(shard.fileList))
	shard.originalToLocal[originalFileIndex] = localFileIndex
	shard.fileList = append(shard.fileList, fileList[originalFileIndex])
	shard.fileSize = append(shard.fileSize, hiveFileSizeAt(fileSize, int(originalFileIndex)))
	return localFileIndex
}

func mergeAdjacentParquetRowGroupShards(shards []*pipeline.ParquetRowGroupShard) []*pipeline.ParquetRowGroupShard {
	merged := shards[:0]
	for _, shard := range shards {
		if len(merged) > 0 {
			last := merged[len(merged)-1]
			if last.FileIndex == shard.FileIndex && last.RowGroupEnd == shard.RowGroupStart {
				last.RowGroupEnd = shard.RowGroupEnd
				last.NumRows += shard.NumRows
				last.Bytes += shard.Bytes
				continue
			}
		}
		merged = append(merged, shard)
	}
	return merged
}

func parquetRowGroupLoad(meta parquetRowGroupMeta) int64 {
	if meta.bytes > 0 {
		return meta.bytes
	}
	if meta.numRows > 0 {
		return meta.numRows
	}
	return 1
}

func hiveFileSizeAt(fileSize []int64, idx int) int64 {
	if idx >= 0 && idx < len(fileSize) {
		return fileSize[idx]
	}
	return 0
}

func makeWholeFileOffsets(count int) []*pipeline.FileOffset {
	offsets := make([]*pipeline.FileOffset, count)
	for i := range offsets {
		offsets[i] = &pipeline.FileOffset{Offset: []int64{0, -1}}
	}
	return offsets
}

func (c *Compile) compileExternScanParallelReadWrite(node *plan.Node, param *tree.ExternParam, fileList []string, fileSize []int64, strictSqlMode bool) ([]*Scope, error) {
	if param.Format == tree.PARQUET {
		return nil, moerr.NewInternalError(c.proc.Ctx, "parquet load cannot use byte-offset parallel read")
	}
	// Splitting a file by byte offset is reserved for the single-file case;
	// multiple files are distributed whole by multiFileFanoutEligible above.
	if len(fileList) != 1 || len(fileSize) != 1 {
		return nil, moerr.NewInternalError(c.proc.Ctx, "byte-offset parallel read is reserved for a single file")
	}
	visibleCols := make([]*plan.ColDef, 0)
	if param.Strict && param.Format != tree.JSONLINE {
		for _, col := range node.TableDef.Cols {
			if !col.Hidden {
				visibleCols = append(visibleCols, col)
			}
		}
	}

	var mcpu int
	var ID2Addr map[int]int = make(map[int]int, 0)
	stageNodes := c.queryWorkerStageNodes()
	if len(stageNodes) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("external scan stage has no query workers")
	}

	if param.ScanType == tree.S3 {
		for i := 0; i < len(stageNodes); i++ {
			tmp := mcpu
			if stageNodes[i].Mcpu > external.S3ParallelMaxnum {
				mcpu += external.S3ParallelMaxnum
			} else {
				mcpu += stageNodes[i].Mcpu
			}
			ID2Addr[i] = mcpu - tmp
		}
	} else {
		for i := 0; i < len(stageNodes); i++ {
			tmp := mcpu
			mcpu += stageNodes[i].Mcpu
			ID2Addr[i] = mcpu - tmp
		}
	}

	parallelSize := GetExternParallelSize(fileSize[0], mcpu)

	param.Filepath = fileList[0]
	adjustEnum := param.ExternType == int32(plan.ExternType_LOAD) && !param.EnumAsOrdinal && (param.Local || !strictSqlMode)
	offsets, err := external.ReadFileOffset(param, parallelSize, fileSize[0], visibleCols, adjustEnum)
	if err != nil {
		return nil, err
	}
	// A probe may decline any cut. Schedule only the ranges actually found.
	parallelSize = len(offsets) / 2

	var ss []*Scope
	pre := 0
	currentFirstFlag := c.anal.isFirst
	for i := 0; i < len(stageNodes); i++ {
		scope := c.constructScopeForExternalNode(stageNodes[i], param.Parallel)
		ss = append(ss, scope)
		scope.IsLoad = true
		count := min(parallelSize, ID2Addr[i])
		scope.NodeInfo.Mcpu = count
		fileOffsetTmp := []*pipeline.FileOffset{{Offset: offsets[2*pre : 2*(pre+count)]}}
		logutil.Infof("compileExternScanParallelReadWrite, len of cnList is %d, cn addr is %s, mcpu is %d, filepath is %s, file size is %d", len(stageNodes), stageNodes[i].Addr, scope.NodeInfo.Mcpu, param.ExParamConst.Filepath, param.ExParamConst.FileSize)
		logutil.Infof("compileExternScanParallelReadWrite, %v\n", fileOffsetTmp)
		op := constructExternal(node, param, c.proc.Ctx, fileList, fileSize, fileOffsetTmp, strictSqlMode)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		scope.setRootOperator(op)
		pre += count
		if parallelSize <= count {
			break
		}
		parallelSize -= count
	}
	c.anal.isFirst = false
	return ss, nil
}

func (c *Compile) compileExternScanSerialReadWrite(node *plan.Node, param *tree.ExternParam, fileList []string, fileSize []int64, strictSqlMode bool) ([]*Scope, error) {
	ss := make([]*Scope, 1)
	ss[0] = c.constructScopeForExternal(c.addr, param.Parallel)

	currentFirstFlag := c.anal.isFirst
	ss[0].IsLoad = true
	fileOffsetTmp := make([]*pipeline.FileOffset, len(fileList))
	for j := range fileOffsetTmp {
		fileOffsetTmp[j] = &pipeline.FileOffset{}
		fileOffsetTmp[j].Offset = make([]int64, 0)
		fileOffsetTmp[j].Offset = append(fileOffsetTmp[j].Offset, []int64{param.FileStartOff, -1}...)
	}
	op := constructExternal(node, param, c.proc.Ctx, fileList, fileSize, fileOffsetTmp, strictSqlMode)
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	ss[0].setRootOperator(op)
	c.anal.isFirst = false
	return ss, nil
}

func (c *Compile) getTableFunctionParallelSize(node *plan.Node, mcpu int) int {
	if node.TableDef.TblFunc.Name != "generate_series" {
		return 1
	}

	temp := max(int(node.Stats.Cost)/80000, 1)
	return min(temp, mcpu)
}

func (c *Compile) generateSeriesParallel(proc *process.Process, node *plan.Node, parallelSize int) (canOpt bool, step int64, offset [][2]int64, err error) {
	for _, expr := range node.TblFuncExprList {
		_, ok := expr.Expr.(*plan.Expr_Lit)
		if !ok {
			return false, 0, nil, nil
		}
	}

	var start, end int64
	switch val := node.TblFuncExprList[0].Expr.(*plan.Expr_Lit).Lit.GetValue().(type) {
	case *plan.Literal_I32Val:
		if len(node.TblFuncExprList) == 1 {
			start = 1
			end = int64(val.I32Val)
		} else {
			start = int64(val.I32Val)
			if val, ok := node.TblFuncExprList[1].Expr.(*plan.Expr_Lit).Lit.GetValue().(*plan.Literal_I32Val); ok {
				end = int64(val.I32Val)
			} else if val, ok := node.TblFuncExprList[1].Expr.(*plan.Expr_Lit).Lit.GetValue().(*plan.Literal_I64Val); ok {
				end = val.I64Val
			} else {
				return false, 0, nil, moerr.NewInvalidInput(proc.Ctx, "generate_series end must be int32 or int64")
			}
		}

	case *plan.Literal_I64Val:
		if len(node.TblFuncExprList) == 1 {
			start = 1
			end = int64(val.I64Val)
		} else {
			start = int64(val.I64Val)
			if val, ok := node.TblFuncExprList[1].Expr.(*plan.Expr_Lit).Lit.GetValue().(*plan.Literal_I32Val); ok {
				end = int64(val.I32Val)
			} else if val, ok := node.TblFuncExprList[1].Expr.(*plan.Expr_Lit).Lit.GetValue().(*plan.Literal_I64Val); ok {
				end = val.I64Val
			} else {
				return false, 0, nil, moerr.NewInvalidInput(proc.Ctx, "generate_series end must be int32 or int64")
			}
		}
	default:
		return false, 0, nil, nil
	}

	if len(node.TblFuncExprList) == 3 {
		if val, ok := node.TblFuncExprList[2].Expr.(*plan.Expr_Lit).Lit.GetValue().(*plan.Literal_I32Val); ok {
			step = int64(val.I32Val)
		} else if val, ok := node.TblFuncExprList[2].Expr.(*plan.Expr_Lit).Lit.GetValue().(*plan.Literal_I64Val); ok {
			step = val.I64Val
		} else {
			return false, 0, nil, moerr.NewInvalidInput(proc.Ctx, "generate_series step must be int32 or int64")
		}
	} else {
		if start < end {
			step = 1
		} else {
			step = -1
		}
	}
	if step == 0 {
		return false, 0, nil, moerr.NewInvalidInput(proc.Ctx, "generate_series step cannot be zero")
	}

	if parallelSize == 1 {
		return true, 0, nil, nil
	}

	offset, ok := generateSeriesOffsets(start, end, step, parallelSize)
	if !ok {
		return false, 0, nil, nil
	}
	return true, step, offset, nil
}

// Partition by sequence index so every worker starts on the same progression.
// Unsigned distances also cover ranges that cross the signed integer boundary.
func generateSeriesOffsets(start, end, step int64, parallelSize int) ([][2]int64, bool) {
	if parallelSize <= 0 || step == 0 ||
		(step > 0 && start > end) || (step < 0 && start < end) {
		return nil, false
	}

	var distance, stepMagnitude uint64
	if step > 0 {
		distance = uint64(end) - uint64(start)
		stepMagnitude = uint64(step)
	} else {
		distance = uint64(start) - uint64(end)
		stepMagnitude = uint64(-(step + 1)) + 1
	}
	lastIndex := distance / stepMagnitude
	if lastIndex == math.MaxUint64 {
		// Keep the only cardinality that cannot fit in uint64 on the serial path.
		return nil, false
	}
	count := lastIndex + 1
	shardCount := uint64(parallelSize)
	if count < shardCount {
		return nil, false
	}

	baseSize := count / shardCount
	extra := count % shardCount
	offsets := make([][2]int64, 0, parallelSize)
	var firstIndex uint64
	for shard := uint64(0); shard < shardCount; shard++ {
		size := baseSize
		if shard < extra {
			size++
		}
		lastIndex := firstIndex + size - 1
		offsets = append(offsets, [2]int64{
			generateSeriesValueAt(start, step, stepMagnitude, firstIndex),
			generateSeriesValueAt(start, step, stepMagnitude, lastIndex),
		})
		firstIndex = lastIndex + 1
	}
	return offsets, true
}

func generateSeriesValueAt(start, step int64, stepMagnitude, index uint64) int64 {
	delta := index * stepMagnitude
	if step > 0 {
		return int64(uint64(start) + delta)
	}
	return int64(uint64(start) - delta)
}

func (c *Compile) compileSingleTableFunction(node *plan.Node) ([]*Scope, error) {
	currentFirstFlag := c.anal.isFirst
	ds := newScope(Merge)
	ds.NodeInfo = getEngineNode(c)
	ds.DataSource = &Source{isConst: true, node: node}
	ds.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 1}
	ds.Proc = c.proc.NewNoContextChildProc(0)
	op := constructTableFunction(node, c.pn.GetQuery())
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	ds.setRootOperator(op)
	ss := []*Scope{ds}
	c.anal.isFirst = false
	return ss, nil
}

func (c *Compile) compileGenerateSeriesParallel(node *plan.Node, ss []*Scope, offsets [][2]int64, step int64) []*Scope {
	for _, cn := range c.cnList {
		if len(offsets) == 0 {
			break
		}
		width := min(cn.Mcpu, len(offsets))
		if width <= 0 {
			continue
		}
		part := offsets[:width:width]
		offsets = offsets[width:]

		op := constructTableFunction(node, c.pn.GetQuery())
		op.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
		op.CanOpt = true
		op.OffsetTotal = part
		// A single-worker scope executes this operator without duplicating it.
		op.GenerateSeriesCtrNumState(part[0][0], part[width-1][1], step, part[0][0])

		ds := newScope(Merge)
		if width > 1 {
			ds.Magic = Remote
		}
		ds.DataSource = &Source{isConst: true, node: node}
		ds.NodeInfo = engine.Node{Addr: c.addr, Mcpu: width}
		ds.Proc = c.proc.NewNoContextChildProc(0)
		ds.IsTbFunc = true
		ds.setRootOperator(op)
		ss = append(ss, ds)
	}
	c.anal.isFirst = false
	return ss
}

func shouldDispatchIvfSearchMultiCN(
	node *plan.Node,
	execType plan2.ExecType,
	cnList engine.Nodes,
	workspace client.Workspace,
) bool {
	// Runtime-filter messages are broadcast on the current CN's message board.
	// Keep their consumer local; its entries reader can still fan out after the
	// table function turns the message into a serializable membership payload.
	return plan2.IsIvfSearchEntriesInternalScan(node) &&
		len(node.GetRuntimeFilterProbeList()) == 0 &&
		execType == plan2.ExecTypeAP_MULTICN &&
		len(cnList) > 1 &&
		(workspace == nil || workspace.Readonly()) &&
		(node.GetStats() == nil || !node.GetStats().GetForceOneCN())
}

func partitionedIndexReaderParam(param *plan.IndexReaderParam, cncnt, cnidx int32) *plan.IndexReaderParam {
	ret := plan2.DeepCopyIndexReaderParam(param)
	if ret == nil {
		ret = &plan.IndexReaderParam{}
	}
	ret.PartitionCnCnt = cncnt
	ret.PartitionCnIdx = cnidx
	return ret
}

func (c *Compile) compileIvfSearchParallel(node *plan.Node) ([]*Scope, error) {
	var workspace client.Workspace
	if txnOp := c.proc.GetTxnOperator(); txnOp != nil {
		workspace = txnOp.GetWorkspace()
	}
	if !shouldDispatchIvfSearchMultiCN(node, c.execType, c.cnList, workspace) {
		return c.compileSingleTableFunction(node)
	}

	currentFirstFlag := c.anal.isFirst
	ss := make([]*Scope, 0, len(c.cnList))
	cncnt := int32(len(c.cnList))
	for i := range c.cnList {
		ds := newScope(Remote)
		ds.NodeInfo = engine.Node{
			Id:    c.cnList[i].Id,
			Addr:  c.cnList[i].Addr,
			Mcpu:  1,
			CNCNT: cncnt,
			CNIDX: int32(i),
		}
		ds.DataSource = &Source{isConst: true, node: node}
		ds.Proc = c.proc.NewNoContextChildProc(0)
		ds.IsTbFunc = true

		op := constructTableFunction(node, c.pn.GetQuery())
		op.IndexReaderParam = partitionedIndexReaderParam(node.IndexReaderParam, ds.NodeInfo.CNCNT, ds.NodeInfo.CNIDX)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ds.setRootOperator(op)
		ss = append(ss, ds)
	}
	c.anal.isFirst = false
	if node.Limit != nil {
		// Select the global IVF candidates before FUNCTION_SCAN applies its
		// projection and limit. An unordered limit would let the first CN fill
		// the entire candidate budget. ivf_search emits pk, score, then INCLUDE
		// columns; use the raw score position before projection can change it.
		candidateOrder := &plan.Node{OrderBy: []*plan.OrderBySpec{{
			Expr: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_float64)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: 0,
					ColPos: 1,
				}},
			},
			Flag: plan.OrderBySpec_ASC,
		}}}
		if order := node.GetIndexReaderParam().GetOrderBy(); len(order) == 2 {
			candidateOrder.OrderBy = plan2.DeepCopyOrderBySpecList(order)
			for _, spec := range candidateOrder.OrderBy {
				col := spec.Expr.GetCol()
				col.RelPos = 0
				spec.Expr.Typ = node.TableDef.Cols[col.ColPos].Typ
			}
		}
		ss = c.compileTop(candidateOrder, node.Limit, ss)
	}
	return ss, nil
}

func (c *Compile) compileTableFunction(node *plan.Node, ss []*Scope) ([]*Scope, error) {
	currentFirstFlag := c.anal.isFirst

	if len(node.Children) == 0 {
		switch node.TableDef.TblFunc.Name {
		case "generate_series":
			var mcpuTotal int
			for i := 0; i < len(c.cnList); i++ {
				mcpuTotal += c.cnList[i].Mcpu
			}
			parallelSize := c.getTableFunctionParallelSize(node, mcpuTotal)
			canOpt, step, offset, err := c.generateSeriesParallel(c.proc, node, parallelSize)
			if err != nil {
				return nil, err
			}
			if parallelSize == 1 || !canOpt {
				return c.compileSingleTableFunction(node)
			}
			return c.compileGenerateSeriesParallel(node, ss, offset, step), nil
		case ivfflatplan.IVFFLATSearchFuncName:
			return c.compileIvfSearchParallel(node)
		default:
			return c.compileSingleTableFunction(node)
		}
	}
	if planplugin.TableFuncRequiresCoordinator(node.TableDef.TblFunc.Name) {
		ss = []*Scope{c.newMergeScope(ss)}
	}
	for i := range ss {
		op := constructTableFunction(node, c.pn.GetQuery())
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(op)
	}
	c.anal.isFirst = false

	return ss, nil
}

func (c *Compile) compileValueScan(node *plan.Node) ([]*Scope, error) {
	ds := newScope(Merge)
	ds.NodeInfo = getEngineNode(c)
	ds.DataSource = &Source{isConst: true, node: node}
	ds.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 1}
	ds.Proc = c.proc.NewNoContextChildProc(0)

	currentFirstFlag := c.anal.isFirst
	op, err := constructValueScan(c.proc, node)
	if err != nil {
		return nil, err
	}
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	ds.setRootOperator(op)
	c.anal.isFirst = false

	return []*Scope{ds}, nil
}

func (c *Compile) compileTableScan(node *plan.Node) ([]*Scope, error) {
	stats := statistic.StatsInfoFromContext(c.proc.GetTopContext())
	compileStart := time.Now()
	defer func() {
		stats.AddCompileTableScanConsumption(time.Since(compileStart))
	}()

	nodes, err := c.generateNodes(node)
	if err != nil {
		return nil, err
	}
	ss := make([]*Scope, 0, len(nodes))

	currentFirstFlag := c.anal.isFirst
	for i := range nodes {
		s, err := c.compileTableScanWithNode(node, nodes[i], currentFirstFlag)
		if err != nil {
			return nil, err
		}
		ss = append(ss, s)
	}
	c.anal.isFirst = false

	if len(node.AggList) > 0 {
		partialResults, _, _ := checkAggOptimize(node)
		if partialResults != nil {
			ss[0].HasPartialResults = true
		}
	}

	return ss, nil
}

func (c *Compile) compileTableScanWithNode(node *plan.Node, engNode engine.Node, firstFlag bool) (*Scope, error) {
	s := newScope(Remote)
	s.NodeInfo = engNode
	s.TxnOffset = c.TxnOffset
	s.DataSource = &Source{
		node: node,
	}

	op := constructTableScan(node)
	op.SetAnalyzeControl(c.anal.curNodeIdx, firstFlag)
	s.setRootOperator(op)
	s.Proc = c.proc.NewNoContextChildProc(0)
	return s, nil
}

func (c *Compile) getCompileTableScanDataSourceTxn(s *Scope) (client.TxnOperator, context.Context, error) {
	var err error
	var txnOp client.TxnOperator

	node := s.DataSource.node
	ctx := c.proc.GetTopContext()
	if checkedPublishedScan(node) {
		return c.publishedScanTxn(ctx, node)
	}
	txnOp = c.proc.GetTxnOperator()
	err = disttae.CheckTxnIsValid(txnOp)
	if err != nil {
		return nil, nil, err
	}
	if node.ScanSnapshot != nil && node.ScanSnapshot.TS != nil {
		if !node.ScanSnapshot.TS.Equal(timestamp.Timestamp{LogicalTime: 0, PhysicalTime: 0}) &&
			node.ScanSnapshot.TS.Less(c.proc.GetTxnOperator().Txn().SnapshotTS) {
			if c.proc.GetCloneTxnOperator() != nil {
				txnOp = c.proc.GetCloneTxnOperator()
			} else {
				txnOp = c.proc.GetTxnOperator().CloneSnapshotOp(*node.ScanSnapshot.TS)
				c.proc.SetCloneTxnOperator(txnOp)
			}

			if node.ScanSnapshot.Tenant != nil {
				ctx = context.WithValue(ctx, defines.TenantIDKey{}, node.ScanSnapshot.Tenant.TenantID)
			}
		}
	}

	err = disttae.CheckTxnIsValid(txnOp)
	if err != nil {
		return nil, nil, err
	}
	if util.TableIsClusterTable(node.TableDef.GetTableType()) {
		ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	}
	if node.ObjRef.PubInfo != nil {
		ctx = defines.AttachAccountId(ctx, uint32(node.ObjRef.PubInfo.TenantId))
	}
	if util.TableIsLoggingTable(node.ObjRef.SchemaName, node.ObjRef.ObjName) {
		ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	}
	logCatalogSnapshotScan("compile.table-scan.txn", node, ctx, txnOp)
	return txnOp, ctx, nil
}

func (c *Compile) compileTableScanDataSource(s *Scope) error {
	var err error
	var tblDef *plan.TableDef
	var ts timestamp.Timestamp
	var db engine.Database

	node := s.DataSource.node
	attrs := make([]string, len(node.TableDef.Cols))
	for j, col := range node.TableDef.Cols {
		attrs[j] = col.GetOriginCaseName()
	}

	//-----------------------------------------------------------------------------------------------------

	txnOp, ctx, err := c.getCompileTableScanDataSourceTxn(s)
	if err != nil {
		return err
	}

	//-----------------------------------------------------------------------------------------------------

	if c.proc != nil && c.proc.GetTxnOperator() != nil {
		ts = txnOp.Txn().SnapshotTS
	}

	if checkedPublishedScan(node) {
		s.DataSource.Rel, _, tblDef, err = c.openCheckedPublishedSource(ctx, txnOp, node)
		if err != nil {
			return err
		}
	} else if s.DataSource.Rel == nil {
		var rel engine.Relation
		db, err = c.e.Database(ctx, node.ObjRef.SchemaName, txnOp)
		if err != nil {
			panic(err)
		}
		if node.QueryPublicationRef != 0 {
			rel, err = db.Relation(ctx, node.TableDef.Name, nil)
			if err != nil || rel == nil || rel.GetTableID(ctx) != uint64(node.ObjRef.Obj) {
				return moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
		} else {
			rel, err = db.Relation(ctx, node.TableDef.Name, c.proc)
		}
		if err != nil {
			return err
		}
		s.DataSource.Rel = engine.NewRelationHandle(rel)
	} else if err = s.DataSource.Rel.Reset(txnOp); err != nil {
		return err
	}
	if tblDef == nil {
		tblDef = s.DataSource.Rel.GetTableDef(ctx)
	}

	if len(node.FilterList) != len(s.DataSource.FilterList) {
		s.DataSource.FilterList = plan2.DeepCopyExprList(node.FilterList)
		for _, e := range s.DataSource.FilterList {
			err := c.replaceFoldExpr(c.proc, e)
			if err != nil {
				return err
			}
		}
	}
	for _, e := range s.DataSource.FilterList {
		err = c.evalFoldExpr(c.proc, e)
		if err != nil {
			return err
		}
	}
	s.DataSource.FilterExpr = colexec.RewriteFilterExprList(s.DataSource.FilterList)
	if guard := s.DataSource.aggregateGuard; guard != nil {
		s.DataSource.aggregateRejected = plan2.RejectsGlobalAggregate(guard, c.proc)
	}

	if len(node.BlockFilterList) != len(s.DataSource.BlockFilterList) {
		s.DataSource.BlockFilterList = plan2.DeepCopyExprList(node.BlockFilterList)
		for _, e := range s.DataSource.BlockFilterList {
			err := c.replaceFoldExpr(c.proc, e)
			if err != nil {
				return err
			}
		}
	}

	s.DataSource.Timestamp = ts
	s.DataSource.Attributes = attrs
	s.DataSource.TableDef = tblDef
	s.DataSource.RelationName = node.TableDef.Name
	s.DataSource.SchemaName = node.ObjRef.SchemaName
	s.DataSource.AccountId = node.ObjRef.GetPubInfo()
	s.DataSource.RuntimeFilterSpecs = node.RuntimeFilterProbeList
	s.DataSource.OrderBy = node.OrderBy
	s.DataSource.IndexReaderParam = node.IndexReaderParam
	s.DataSource.RecvMsgList = node.RecvMsgList

	return nil
}

func (c *Compile) compileTableScanFiltersAndProjection(node *plan.Node, ss []*Scope) []*Scope {
	ss = c.ensureCoordinatorOnlyFunctions(node, ss)

	hasUserLevelLockFilter := hasUserLevelLockFunction(node.FilterList)

	// Embed ordinary static filters directly into TableScan.
	// handleRuntimeFilters will set TableScan.RuntimeFilterExprs at execution time (before Prepare).
	// This keeps TableScan as RootOp so compileProjection can push ProjectList into it.
	embeddedStaticFilters := false
	if len(node.FilterList) > 0 && !hasUserLevelLockFilter {
		embeddedStaticFilters = true
		for i := range ss {
			if _, ok := ss[i].RootOp.(*table_scan.TableScan); !ok {
				embeddedStaticFilters = false
				break
			}
		}
		if embeddedStaticFilters {
			for i := range ss {
				ss[i].RootOp.(*table_scan.TableScan).FilterExprs = plan2.DeepCopyExprList(node.FilterList)
			}
		}
	}
	if hasUserLevelLockFilter ||
		runtimeFilterSpecsHaveUserLevelLockFunction(node.RuntimeFilterProbeList) ||
		(len(node.FilterList) > 0 && !embeddedStaticFilters) {
		ss = c.compileRestrict(node, ss)
	}
	return c.compileProjection(node, ss)
}

func (c *Compile) compileRestrict(node *plan.Node, ss []*Scope) []*Scope {
	if len(node.FilterList) == 0 && len(node.RuntimeFilterProbeList) == 0 {
		return ss
	}
	ss = c.ensureCoordinatorOnlyFunctions(node, ss)
	currentFirstFlag := c.anal.isFirst
	var op *filter.Filter
	for i := range ss {
		op = constructRestrict(node, plan2.DeepCopyExprList(node.FilterList))
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(op)
	}
	c.anal.isFirst = false
	return ss
}

func (c *Compile) compileProjection(node *plan.Node, ss []*Scope) []*Scope {
	if len(node.ProjectList) == 0 {
		return ss
	}

	ss = c.ensureCoordinatorOnlyFunctions(node, ss)

	// Assign row ordinals at the write projection's consumption boundary.
	// A merged stream has a single ordinal even when its upstream producers
	// run concurrently on different CNs. Keep this projection standalone to
	// avoid losing the counter in a fused upstream operator. Prepared
	// statements may later execute in an adjusting session mode.
	if projection.HasIntegerAssignments(node.ProjectList, true) &&
		(c.isPrepare || !function.StrictSqlModeForAssignment(c.proc) || projection.HasIntegerAssignments(node.ProjectList, false)) {
		if !c.scopesRunOnCoordinator(ss) {
			ss = []*Scope{c.newMergeScope(ss)}
		}
		c.setProjection(node, ss[0])
		c.anal.isFirst = false
		return ss
	}

	for i := range ss {
		rootOp := ss[i].RootOp
		if rootOp == nil {
			c.setProjection(node, ss[i])
			continue
		}

		switch op := rootOp.(type) {
		case *table_scan.TableScan:
			if op.ProjectList == nil {
				op.ProjectList = node.ProjectList
			} else {
				c.setProjection(node, ss[i])
			}
		case *value_scan.ValueScan:
			if op.ProjectList == nil {
				op.ProjectList = node.ProjectList
			} else {
				c.setProjection(node, ss[i])
			}
		case *fill.Fill:
			if op.ProjectList == nil {
				op.ProjectList = node.ProjectList
			} else {
				c.setProjection(node, ss[i])
			}
		case *external.External:
			if op.ProjectList == nil {
				op.ProjectList = node.ProjectList
			} else {
				c.setProjection(node, ss[i])
			}
		case *mongoscan.MongoScan:
			if op.ProjectList == nil {
				op.ProjectList = node.ProjectList
			} else {
				c.setProjection(node, ss[i])
			}
		case *group.Group:
			if op.ProjectList == nil {
				op.ProjectList = node.ProjectList
			} else {
				c.setProjection(node, ss[i])
			}
		case *group.MergeGroup:
			if op.ProjectList == nil {
				op.ProjectList = node.ProjectList
			} else {
				c.setProjection(node, ss[i])
			}
		default:
			c.setProjection(node, ss[i])
		}
	}

	c.anal.isFirst = false
	return ss
}

func (c *Compile) ensureCoordinatorOnlyFunctions(node *plan.Node, ss []*Scope) []*Scope {
	if !nodeHasCoordinatorOnlyFunction(node) || c.scopesRunOnCoordinator(ss) {
		return ss
	}
	return []*Scope{c.newMergeScope(ss)}
}

func (c *Compile) scopesRunOnCoordinator(ss []*Scope) bool {
	if len(ss) != 1 {
		return false
	}
	return ss[0].NodeInfo.Mcpu == 1 && sameExecutionAddr(ss[0].NodeInfo.Addr, c.addr)
}

func nodeHasCoordinatorOnlyFunction(node *plan.Node) bool {
	return NodeHasFunction(node, func(id int32) bool {
		// Sequence writes need the frontend SQL helper for privilege checks.
		// Readers must observe the same session's allocations.
		switch id {
		case function.FOUND_ROWS, function.NEXTVAL, function.SETVAL, function.CURRVAL, function.LASTVAL, function.MO_LOGTAIL_APPLIED_TIME:
			return true
		}
		return function.IsUserLevelLockFunctionID(id)
	})
}

func hasUserLevelLockFunction(exprs []*plan.Expr) bool {
	return exprsHaveFunction(exprs, function.IsUserLevelLockFunctionID)
}

func runtimeFilterSpecsHaveUserLevelLockFunction(specs []*plan.RuntimeFilterSpec) bool {
	return runtimeFilterSpecsHaveFunction(specs, function.IsUserLevelLockFunctionID)
}

// IsReadOnlySelectPlan classifies the reachable, already bound statement,
// including table/view expansion, without modifying plan cache entries.
func IsReadOnlySelectPlan(p *plan.Plan) bool {
	query := p.GetQuery()
	if query == nil || query.StmtType != plan.Query_SELECT {
		return false
	}
	var local [64]bool
	seen := local[:]
	if len(query.Nodes) > len(seen) {
		seen = make([]bool, len(query.Nodes))
	}
	for _, root := range query.Steps {
		if !isReadOnlySelectNode(query, root, seen) {
			return false
		}
	}
	return true
}

func isReadOnlySelectNode(query *plan.Query, nodeID int32, seen []bool) bool {
	if seen[nodeID] {
		return true
	}
	seen[nodeID] = true
	node := query.Nodes[nodeID]
	switch node.NodeType {
	case plan.Node_LOCK_OP, plan.Node_EXTERNAL_FUNCTION, plan.Node_INSERT, plan.Node_DELETE, plan.Node_MULTI_UPDATE:
		return false
	}
	// A foreign SQL program or plugin can return rows after an external write.
	if tree.HasKnownTableExecutionEffect(node.GetTableDef().GetTblFunc().GetName()) ||
		node.GetExternScan().GetForeignScan().GetKind() == plan2.ForeignTVFKindSQL {
		return false
	}
	if selectNodeHasEffects(node) {
		return false
	}
	for _, child := range node.Children {
		if !isReadOnlySelectNode(query, child, seen) {
			return false
		}
	}
	return true
}

func selectNodeHasEffects(node *plan.Node) bool {
	matches := function.HasExecutionSideEffects
	return NodeHasFunction(node, matches)
}

// NodeHasFunction checks the expressions evaluated by a bound plan node.
func NodeHasFunction(node *plan.Node, matches func(int32) bool) bool {
	if node == nil {
		return false
	}
	if exprsHaveFunction(node.ProjectList, matches) ||
		exprsHaveFunction(node.OnList, matches) ||
		exprsHaveFunction(node.FilterList, matches) ||
		exprsHaveFunction(node.GroupBy, matches) ||
		exprsHaveFunction(node.AggList, matches) ||
		exprsHaveFunction(node.WinSpecList, matches) ||
		orderBySpecsHaveFunction(node.OrderBy, matches) ||
		ExprHasFunction(node.Limit, matches) ||
		ExprHasFunction(node.Offset, matches) ||
		exprsHaveFunction(node.TblFuncExprList, matches) ||
		exprsHaveFunction(node.BlockFilterList, matches) ||
		runtimeFilterSpecsHaveFunction(node.RuntimeFilterProbeList, matches) ||
		runtimeFilterSpecsHaveFunction(node.RuntimeFilterBuildList, matches) ||
		ExprHasFunction(node.Interval, matches) ||
		ExprHasFunction(node.Sliding, matches) ||
		ExprHasFunction(node.Timestamp, matches) ||
		ExprHasFunction(node.WEnd, matches) ||
		exprsHaveFunction(node.TimeWindowPartitionBy, matches) ||
		exprsHaveFunction(node.FillVal, matches) ||
		ExprHasFunction(node.SingleJoinDistinctKey, matches) {
		return true
	}
	if param := node.IndexReaderParam; param != nil {
		if orderBySpecsHaveFunction(param.OrderBy, matches) || ExprHasFunction(param.Limit, matches) ||
			ExprHasFunction(param.GetDistRange().GetLowerBound(), matches) ||
			ExprHasFunction(param.GetDistRange().GetUpperBound(), matches) {
			return true
		}
	}
	for _, col := range node.GetRowsetData().GetCols() {
		for _, row := range col.GetData() {
			if ExprHasFunction(row.GetExpr(), matches) {
				return true
			}
		}
	}
	if actions := node.GetPreInsertUkCtx().GetOdkuActions(); actions != nil {
		for _, list := range [][]*plan.Expr{actions.SourceColumns, actions.OldColumns, actions.UpdateExprs, actions.InsertChecks, actions.UpdateChecks} {
			if exprsHaveFunction(list, matches) {
				return true
			}
		}
	}
	return false
}

func exprsHaveFunction(exprs []*plan.Expr, matches func(int32) bool) bool {
	for _, expr := range exprs {
		if ExprHasFunction(expr, matches) {
			return true
		}
	}
	return false
}

// ExprHasFunction matches resolved function IDs in a bound expression.
func ExprHasFunction(expr *plan.Expr, matches func(int32) bool) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F == nil {
			return false
		}
		if e.F.Func != nil {
			fid, _ := function.DecodeOverloadID(e.F.Func.Obj)
			if matches(fid) {
				return true
			}
		}
		return exprsHaveFunction(e.F.Args, matches)
	case *plan.Expr_List:
		if e.List == nil {
			return false
		}
		return exprsHaveFunction(e.List.List, matches)
	case *plan.Expr_W:
		return windowSpecHasFunction(e.W, matches)
	case *plan.Expr_Sub:
		return e.Sub != nil && ExprHasFunction(e.Sub.Child, matches)
	}
	return false
}

func windowSpecHasFunction(spec *plan.WindowSpec, matches func(int32) bool) bool {
	if spec == nil {
		return false
	}
	if ExprHasFunction(spec.WindowFunc, matches) ||
		exprsHaveFunction(spec.PartitionBy, matches) ||
		orderBySpecsHaveFunction(spec.OrderBy, matches) {
		return true
	}
	frame := spec.Frame
	return frame != nil &&
		(frameBoundHasFunction(frame.Start, matches) ||
			frameBoundHasFunction(frame.End, matches))
}

func frameBoundHasFunction(bound *plan.FrameBound, matches func(int32) bool) bool {
	return bound != nil && ExprHasFunction(bound.Val, matches)
}

func orderBySpecsHaveFunction(specs []*plan.OrderBySpec, matches func(int32) bool) bool {
	for _, spec := range specs {
		if spec != nil && ExprHasFunction(spec.Expr, matches) {
			return true
		}
	}
	return false
}

func runtimeFilterSpecsHaveFunction(specs []*plan.RuntimeFilterSpec, matches func(int32) bool) bool {
	for _, spec := range specs {
		if spec != nil &&
			(ExprHasFunction(spec.Expr, matches) ||
				ExprHasFunction(spec.BuildExpr, matches)) {
			return true
		}
	}
	return false
}

func (c *Compile) setProjection(node *plan.Node, s *Scope) {
	op := constructProjection(node)
	op.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
	s.setRootOperator(op)
}

func (c *Compile) compileUnion(node *plan.Node, left []*Scope, right []*Scope) ([]*Scope, error) {
	gn := new(plan.Node)
	// An integer-assignment marker is a representative payload, not a
	// DISTINCT key. The planner appends its aggregate after the visible
	// columns; keep the normal set equality domain exactly as before.
	visibleWidth := len(node.ProjectList) - len(node.AggList)
	gn.GroupBy = make([]*plan.Expr, visibleWidth)
	gn.AggList = node.AggList
	for i := range gn.GroupBy {
		gn.GroupBy[i] = plan2.DeepCopyExpr(node.ProjectList[i])
		gn.GroupBy[i].Typ.NotNullable = false
	}
	var err error
	keyNode := node
	if len(node.AggList) != 0 && len(node.GroupBy) != 0 {
		keys := *node
		keys.GroupBy = node.GroupBy[:visibleWidth]
		keyNode = &keys
	}
	gn.GroupBy, gn.GroupByHashKey, err = c.setEqualityKeys(gn.GroupBy, keyNode)
	if err != nil {
		return nil, err
	}
	left = c.mergeShuffleScopesIfNeeded(left, false)
	right = c.mergeShuffleScopesIfNeeded(right, false)
	left = append(left, right...)
	rs := c.newMergeScope(left)
	currentFirstFlag := c.anal.isFirst
	op := constructGroup(gn, true, c.proc, c.preparedGroupConcatMaxLen)
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(op)
	if len(gn.GroupBy) != visibleWidth {
		// The canonical key participates in hashing, not in the UNION output.
		trim := projection.NewArgument()
		trim.ProjectList = make([]*plan.Expr, len(node.ProjectList))
		for i, expr := range node.ProjectList {
			position := i
			if i >= visibleWidth {
				position += len(gn.GroupBy) - visibleWidth
			}
			trim.ProjectList[i] = plan2.GetColExpr(expr.Typ, 0, int32(position))
		}
		trim.SetAnalyzeControl(c.anal.curNodeIdx, false)
		rs.setRootOperator(trim)
	}
	c.anal.isFirst = false
	return []*Scope{rs}, nil
}

// setEqualityKeys appends canonical keys without replacing output values.
func (c *Compile) setEqualityKeys(exprs []*plan.Expr, node *plan.Node) ([]*plan.Expr, []int32, error) {
	// Key positions address input columns, never the appended weight keys.
	width := len(exprs)
	if len(node.GroupBy) != 0 && len(node.GroupBy) != width {
		return nil, nil, moerr.NewInternalError(c.proc.Ctx, "invalid set-operation group width")
	}
	keyAt := func(i int) (*plan.Expr, bool, error) {
		if len(node.GroupBy) != 0 && node.GroupBy[i].GetF() != nil {
			return plan2.DeepCopyExpr(node.GroupBy[i]), true, nil
		}
		return plan2.PhysicalEqualityKey(c.proc.Ctx, exprs[i])
	}
	indexes := node.GroupByHashKey
	if len(indexes) == 0 {
		var physical []*plan.Expr
		for i, expr := range exprs {
			key, ok, err := keyAt(i)
			if err != nil {
				return nil, nil, err
			}
			if ok && key != expr {
				if physical == nil {
					physical = slices.Clone(exprs)
				}
				physical[i] = key
			}
		}
		return plan2.CompactPhysicalGroupKeys(exprs, physical)
	}
	keys := slices.Clone(indexes)
	for i, pos := range keys {
		if pos < 0 || int(pos) >= width {
			return nil, nil, moerr.NewInternalError(c.proc.Ctx, "invalid set-operation equality key")
		}
		expr := exprs[pos]
		key, ok, err := keyAt(int(pos))
		if err != nil {
			return nil, nil, err
		}
		if ok && key != expr {
			keys[i] = int32(len(exprs))
			exprs = append(exprs, key)
		}
	}
	slices.Sort(keys)
	return exprs, slices.Compact(keys), nil
}

func (c *Compile) compileTpMinusAndIntersect(left []*Scope, right []*Scope, nodeType plan.Node_NodeType, hashKey []int32) ([]*Scope, error) {
	rs := c.newScopeListOnSingleWorkerStage(2, 1)
	rs[0].PreScopes = append(rs[0].PreScopes, left[0], right[0])

	connectLeftArg := connector.NewArgument().WithReg(rs[0].Proc.Reg.MergeReceivers[0])
	connectLeftArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
	left[0].setRootOperator(connectLeftArg)

	connectRightArg := connector.NewArgument().WithReg(rs[0].Proc.Reg.MergeReceivers[1])
	connectRightArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
	right[0].setRootOperator(connectRightArg)

	c.hasMergeOp = true
	if err := c.attachSetMembership(rs[0], nodeType, hashKey); err != nil {
		return nil, err
	}
	c.anal.isFirst = false
	return rs, nil
}

func (c *Compile) attachSetMembership(scope *Scope, nodeType plan.Node_NodeType, hashKey []int32) error {
	var op vm.Operator
	switch nodeType {
	case plan.Node_MINUS:
		arg := minus.NewArgument()
		arg.HashKey = hashKey
		op = arg
	case plan.Node_INTERSECT:
		arg := intersect.NewArgument()
		arg.HashKey = hashKey
		op = arg
	case plan.Node_INTERSECT_ALL, plan.Node_MINUS_ALL:
		arg := intersectall.NewArgument()
		arg.Except = nodeType == plan.Node_MINUS_ALL
		arg.HashKey = hashKey
		op = arg
	default:
		return moerr.NewInternalErrorf(c.proc.Ctx, "unsupported set-membership operator %s", nodeType)
	}
	scope.RootOp.(*merge.Merge).WithPartial(0, 1)
	op.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
	scope.setRootOperator(op)
	op.AppendChild(merge.NewArgument().WithPartial(1, 2))
	return nil
}

func (c *Compile) compileMinusAndIntersect(node *plan.Node, left []*Scope, right []*Scope, nodeType plan.Node_NodeType) ([]*Scope, error) {
	visibleWidth := len(node.ProjectList) - len(node.AggList)
	keyNode := node
	if len(node.AggList) != 0 {
		if nodeType == plan.Node_MINUS || nodeType == plan.Node_INTERSECT {
			// First choose one representative payload per left equality key.
			// The same coordinator-local grouping used by UNION prefers
			// ordinal zero across all batches and workers.
			var err error
			left, err = c.compileUnion(node, left, nil)
			if err != nil {
				return nil, err
			}
		}
		if len(node.GroupByHashKey) == 0 {
			keys := *node
			keys.GroupByHashKey = make([]int32, visibleWidth)
			for i := range keys.GroupByHashKey {
				keys.GroupByHashKey[i] = int32(i)
			}
			keyNode = &keys
		}
	}
	var hashKey []int32
	var inputProjection []*plan.Expr
	needsKeys := len(keyNode.GroupByHashKey) != 0 || slices.ContainsFunc(node.ProjectList, func(expr *plan.Expr) bool {
		return expr != nil && (types.T(expr.Typ.Id) == types.T_enum ||
			(types.T(expr.Typ.Id).IsMySQLString() && expr.Typ.EnumEncoding == uint32(types.CharsetUTF8)))
	})
	if needsKeys {
		inputProjection = make([]*plan.Expr, len(node.ProjectList))
		for i, expr := range node.ProjectList {
			inputProjection[i] = plan2.GetColExpr(expr.Typ, 0, int32(i))
		}
		var err error
		inputProjection, hashKey, err = c.setEqualityKeys(inputProjection, keyNode)
		if err != nil {
			return nil, err
		}
		if len(inputProjection) > len(node.ProjectList) {
			for _, scope := range append(slices.Clone(left), right...) {
				op := projection.NewArgument()
				op.ProjectList = inputProjection
				op.SetAnalyzeControl(c.anal.curNodeIdx, false)
				scope.setRootOperator(op)
			}
		}
	}
	var rs []*Scope
	if c.IsSingleScope(left) && c.IsSingleScope(right) {
		var err error
		rs, err = c.compileTpMinusAndIntersect(left, right, nodeType, hashKey)
		if err != nil {
			return nil, err
		}
	} else {
		// Both inputs must reach one membership owner. This stage has no
		// shared set-key partitioning, so keep parallelism in the input scopes.
		rs = c.newScopeListOnSingleWorkerStage(2, 1)
		c.gatherSetMembershipInputs(rs[0], left, right)
		if err := c.attachSetMembership(rs[0], nodeType, hashKey); err != nil {
			return nil, err
		}
		c.anal.isFirst = false
	}
	if len(inputProjection) > len(node.ProjectList) {
		for _, scope := range rs {
			trim := projection.NewArgument()
			trim.ProjectList = inputProjection[:len(node.ProjectList)]
			trim.SetAnalyzeControl(c.anal.curNodeIdx, false)
			scope.setRootOperator(trim)
		}
	}
	return rs, nil
}

func (c *Compile) compileUnionAll(node *plan.Node, ss []*Scope, children []*Scope) []*Scope {
	rs := c.newMergeScope(append(ss, children...))

	currentFirstFlag := c.anal.isFirst
	op := constructUnionAll(node)
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(op)
	c.anal.isFirst = false

	return []*Scope{rs}
}

func (c *Compile) compileJoin(node, left, right *plan.Node, probeScopes, buildScopes []*Scope) []*Scope {
	orderedIgnoreDedup := node.JoinType == plan.Node_DEDUP && !node.IsRightJoin && node.OnDuplicateAction == plan.Node_IGNORE && node.WarningOrdinal != nil
	if node.Stats.HashmapStats.Shuffle && (nodeHasCoordinatorOnlyFunction(node) || !orderedIgnoreDedup && scopesContainWindow(probeScopes, buildScopes)) {
		probeScopes = c.singleCoordinatorInput(probeScopes)
		buildScopes = c.singleCoordinatorInput(buildScopes)
		node.Stats.HashmapStats.Shuffle = false
		node.Stats.HashmapStats.ShuffleColIdx = -1
	}
	if node.Stats.HashmapStats.Shuffle {
		if node.JoinType == plan.Node_MARK && !canUseShuffleHashMarkJoinWithInputs(node, left, right) {
			node.Stats.HashmapStats.Shuffle = false
			node.Stats.HashmapStats.ShuffleColIdx = -1
		} else {
			return c.compileShuffleJoin(node, left, right, probeScopes, buildScopes)
		}
	}

	isEq := plan2.IsEquiJoin2(node.OnList)
	// Protect coordinator-owned input before reducing the probe stage. A
	// forced-single probe may then have a different owner; check its build
	// again before installing the process-local JoinMap operators.
	if broadcastJoinForcesOneCN(node, isEq) {
		probeScopes, buildScopes = c.colocateBroadcastJoinInputs(probeScopes, buildScopes)
		probeScopes = c.forceSingleCNBroadcastProbe(probeScopes)
	}
	if len(probeScopes) > 1 {
		probeScopes, buildScopes = c.placeMultiProbeBroadcastBuild(probeScopes, buildScopes)
	} else {
		probeScopes, buildScopes = c.colocateBroadcastJoinInputs(probeScopes, buildScopes)
	}
	rs := c.compileProbeSideForBroadcastJoin(node, left, right, probeScopes, isEq)
	return c.compileBuildSideForBroadcastJoin(node, rs, buildScopes)
}

func (c *Compile) compileShuffleJoin(node, left, right *plan.Node, leftscopes, rightscopes []*Scope) []*Scope {
	stageNodes, hasLocalDependency := c.shuffleJoinStageNodes(leftscopes, rightscopes)
	if scopesContainWindow(leftscopes, rightscopes) {
		// Numbering remains serial on the coordinator. Dispatch its numbered
		// batches into independent hash buckets, each with its own spill engine.
		// Local receivers must include the coordinator even when it is not a
		// scheduled query worker; never move the Window itself to a remote CN.
		coordinator := c.materializeScheduledWorker(c.currentCNWorker())
		found := false
		for _, stageNode := range stageNodes {
			found = found || sameExecutionNode(stageNode, coordinator)
		}
		if !found {
			stageNodes = append(stageNodes, coordinator)
		}
		hasLocalDependency = true
	}
	if !hasLocalDependency &&
		len(stageNodes) == 1 && len(leftscopes) == 1 && len(rightscopes) == 1 &&
		sameExecutionNode(leftscopes[0].NodeInfo, rightscopes[0].NodeInfo) &&
		leftscopes[0].NodeInfo.Mcpu == int(left.Stats.Dop) &&
		rightscopes[0].NodeInfo.Mcpu == int(right.Stats.Dop) {
		return c.compileLocalShuffleJoin(node, left, right, leftscopes, rightscopes)
	}
	return c.compileDistributedShuffleJoin(
		node, left, right, leftscopes, rightscopes, stageNodes, hasLocalDependency)
}

// canReuseDistributedShuffleJoin reports whether probeScopes already use the
// physical layout required by distributed shuffle: one Mcpu=1 scope per
// global bucket, ordered by stage node and then by that node's bucket index.
// A packed scope (one scope with Mcpu=dop) is reusable only by the local
// shared-pool implementation and must be reshuffled before distributed use.
func canReuseDistributedShuffleJoin(probeScopes []*Scope, stageNodes engine.Nodes, dop int) bool {
	if dop <= 0 || len(stageNodes) == 0 || len(probeScopes) != len(stageNodes)*dop {
		return false
	}
	for i, scope := range probeScopes {
		if scope == nil || scope.NodeInfo.Mcpu != 1 ||
			!sameExecutionNode(scope.NodeInfo, stageNodes[i/dop]) {
			return false
		}
	}
	return true
}

func (c *Compile) shuffleStageNodes(scopes []*Scope) engine.Nodes {
	stageNodes := c.queryWorkerStageNodes()
	if len(stageNodes) > 0 {
		return stageNodes
	}
	for _, scope := range scopes {
		found := false
		for _, node := range stageNodes {
			if sameExecutionNode(node, scope.NodeInfo) {
				found = true
				break
			}
		}
		if !found {
			stageNodes = append(stageNodes, scope.NodeInfo)
		}
	}
	return stageNodes
}

func (c *Compile) compileLocalShuffleJoin(node, left, right *plan.Node, leftscopes, rightscopes []*Scope) []*Scope {
	if node.Stats.Dop != left.Stats.Dop || node.Stats.Dop != right.Stats.Dop {
		panic("wrong dop for shuffle join!")
	}
	if len(leftscopes) != len(rightscopes) {
		panic("wrong scopes for shuffle join!")
	}

	reuse := node.Stats.HashmapStats.ShuffleMethod == plan.ShuffleMethod_Reuse
	bucketNum := len(c.shuffleStageNodes(leftscopes)) * int(node.Stats.Dop)
	for i := range leftscopes {
		leftscopes[i].PreScopes = append(leftscopes[i].PreScopes, rightscopes[i])
		if !reuse {
			shuffleOpForProbe := constructShuffleOperatorForJoin(int32(bucketNum), node, true)
			shuffleOpForProbe.SetAnalyzeControl(c.anal.curNodeIdx, false)
			leftscopes[i].setRootOperator(shuffleOpForProbe)
		}

		shuffleOpForBuild := constructShuffleOperatorForJoin(int32(bucketNum), node, false)
		shuffleOpForBuild.SetAnalyzeControl(c.anal.curNodeIdx, false)
		rightscopes[i].setRootOperator(shuffleOpForBuild)
	}

	constructShuffleJoinOP(c, leftscopes, node, left, right, true)

	for i := range leftscopes {
		buildOp := constructShuffleHashBuild(node, leftscopes[i].RootOp, c.proc)
		buildOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
		rightscopes[i].setRootOperator(buildOp)
	}

	return leftscopes
}

func constructShuffleJoinOP(c *Compile, shuffleJoins []*Scope, node, left, right *plan.Node, sharedPool bool) {
	rightTypes := make([]types.Type, len(right.ProjectList))
	for i, expr := range right.ProjectList {
		rightTypes[i] = dupType(&expr.Typ)
	}

	leftTypes := make([]types.Type, len(left.ProjectList))
	for i, expr := range left.ProjectList {
		leftTypes[i] = dupType(&expr.Typ)
	}

	currentFirstFlag := c.anal.isFirst
	switch node.JoinType {
	case plan.Node_INNER, plan.Node_LEFT, plan.Node_RIGHT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_OUTER, plan.Node_MARK:
		for i := range shuffleJoins {
			op := constructHashJoin(node, left, leftTypes, rightTypes, c.proc)
			op.ShuffleIdx = int32(i)
			if sharedPool {
				op.ShuffleIdx = -1
			}
			op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			shuffleJoins[i].setRootOperator(op)
		}

	case plan.Node_DEDUP:
		if node.IsRightJoin {
			for i := range shuffleJoins {
				op := constructRightDedupJoin(node, leftTypes, rightTypes, c.proc)
				op.ShuffleIdx = int32(i)
				if sharedPool {
					op.ShuffleIdx = -1
				}
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				shuffleJoins[i].setRootOperator(op)
			}
		} else {
			if node.DedupJoinCtx != nil && len(node.DedupJoinCtx.OldColCaptureList) > 0 {
				panic(moerr.NewNYI(c.proc.Ctx, "shuffle DedupJoin with OldColCapture is not supported"))
			}
			for i := range shuffleJoins {
				op := constructDedupJoin(node, leftTypes, rightTypes, c.proc)
				op.ShuffleIdx = int32(i)
				if sharedPool {
					op.ShuffleIdx = -1
				}
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				shuffleJoins[i].setRootOperator(op)
			}
		}

	default:
		panic(moerr.NewNYI(c.proc.Ctx, fmt.Sprintf("shuffle join do not support join type '%v'", node.JoinType)))
	}
	c.anal.isFirst = false
}

func (c *Compile) compileDistributedShuffleJoin(
	node, left, right *plan.Node,
	lefts, rights []*Scope,
	stageNodes engine.Nodes,
	attachRemoteSources bool,
) []*Scope {
	shuffleJoins := c.newShuffleJoinScopeListAt(lefts, rights, node, stageNodes, attachRemoteSources)
	constructShuffleJoinOP(c, shuffleJoins, node, left, right, false)

	//construct shuffle build
	currentFirstFlag := c.anal.isFirst
	for i := range shuffleJoins {
		buildScope := shuffleJoins[i].PreScopes[0]
		mergeOp := merge.NewArgument()
		mergeOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
		buildScope.setRootOperator(mergeOp)

		buildOp := constructShuffleHashBuild(node, shuffleJoins[i].RootOp, c.proc)
		buildOp.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		buildScope.setRootOperator(buildOp)
	}
	c.anal.isFirst = false

	return shuffleJoins
}
func (c *Compile) forceSingleCNBroadcastProbe(probeScopes []*Scope) []*Scope {
	probeScopes = c.mergeShuffleScopesIfNeeded(probeScopes, false)
	if len(probeScopes) > 1 {
		return []*Scope{c.newMergeScope(probeScopes)}
	}
	return probeScopes
}

// canUseHashMarkJoin returns true when equality hashing is sufficient to
// preserve MARK's three-valued result.
//
// A single equality key only needs two hash-side facts: exact membership and
// whether the build contains NULL. Every predicate must be an actual hash key
// with one relation per operand; residual or mixed-side predicates require
// row-aware evaluation by LoopJoin. For composite keys, a partially-NULL row
// can be FALSE or UNKNOWN depending on the other components, so use hash MARK
// only when every key is statically NOT NULL.
func canUseHashMarkJoin(node *plan.Node) bool {
	return canUseHashMarkJoinWithInputs(node, nil, nil)
}

func canUseHashMarkJoinWithInputs(node, left, right *plan.Node) bool {
	if node == nil || node.JoinType != plan.Node_MARK {
		return false
	}

	conditions := colexec.SplitAndExprs(node.OnList)
	if len(conditions) == 0 {
		return false
	}
	nonEqCond, hashConditions := extraJoinConditions(conditions)
	if nonEqCond != nil || len(hashConditions) != len(conditions) {
		return false
	}

	allNotNull := true
	for _, condition := range hashConditions {
		fn := condition.GetF()
		if fn == nil || !plan2.IsEqualFunc(fn.Func.GetObj()) || len(fn.Args) != 2 {
			return false
		}
		leftRel, rightRel := plan2.HasColExpr(fn.Args[0], -1), plan2.HasColExpr(fn.Args[1], -1)
		if !((leftRel == 0 && rightRel == 1) || (leftRel == 1 && rightRel == 0)) {
			return false
		}
		if left != nil && right != nil {
			allNotNull = allNotNull &&
				plan2.IsJoinExprEffectivelyNotNullable(fn.Args[0], left, right) &&
				plan2.IsJoinExprEffectivelyNotNullable(fn.Args[1], left, right)
		} else {
			allNotNull = allNotNull && fn.Args[0].Typ.NotNullable && fn.Args[1].Typ.NotNullable
		}
	}
	return len(hashConditions) == 1 || allNotNull
}

// canUseShuffleHashMarkJoin is stricter than canUseHashMarkJoin because each
// shuffle bucket builds an independent hash table. Nullable MARK keys require
// global build facts (whether the entire build is empty and whether any key is
// NULL) to preserve SQL three-valued semantics. Those facts are available to
// broadcast hash MARK joins, but are not replicated across shuffle buckets.
//
// With effectively non-null keys on both materialized inputs, exact matches
// are co-located by the shuffle and every non-match is FALSE, so bucket-local
// state is sufficient.
func canUseShuffleHashMarkJoin(node *plan.Node) bool {
	return canUseShuffleHashMarkJoinWithInputs(node, nil, nil)
}

func canUseShuffleHashMarkJoinWithInputs(node, left, right *plan.Node) bool {
	if !canUseHashMarkJoinWithInputs(node, left, right) {
		return false
	}
	for _, condition := range colexec.SplitAndExprs(node.OnList) {
		fn := condition.GetF()
		if fn == nil || len(fn.Args) != 2 {
			return false
		}
		if left != nil && right != nil {
			if !plan2.IsJoinExprProvenNotNullable(fn.Args[0], left, right) ||
				!plan2.IsJoinExprProvenNotNullable(fn.Args[1], left, right) {
				return false
			}
		} else if !fn.Args[0].Typ.NotNullable || !fn.Args[1].Typ.NotNullable {
			return false
		}
	}
	return true
}

func (c *Compile) compileProbeSideForBroadcastJoin(node, left, right *plan.Node, rs []*Scope, isEq bool) []*Scope {
	rightTypes := make([]types.Type, len(right.ProjectList))
	for i, expr := range right.ProjectList {
		rightTypes[i] = dupType(&expr.Typ)
	}

	leftTypes := make([]types.Type, len(left.ProjectList))
	for i, expr := range left.ProjectList {
		leftTypes[i] = dupType(&expr.Typ)
	}

	switch node.JoinType {
	case plan.Node_INNER:
		currentFirstFlag := c.anal.isFirst
		if len(node.OnList) == 0 {
			for i := range rs {
				op := constructProduct(node, rightTypes, c.proc)
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				rs[i].setRootOperator(op)
			}
		} else {
			for i := range rs {
				if isEq {
					op := constructHashJoin(node, left, leftTypes, rightTypes, c.proc)
					op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
					rs[i].setRootOperator(op)
				} else {
					op := constructLoopJoin(node, leftTypes, rightTypes, c.proc)
					op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
					rs[i].setRootOperator(op)
				}
			}
		}
		c.anal.isFirst = false
	case plan.Node_L2:
		currentFirstFlag := c.anal.isFirst
		for i := range rs {
			op := constructProductL2(node, c.proc)
			op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			rs[i].setRootOperator(op)
			if rs[i].NodeInfo.Mcpu != 1 {
				//product_l2 join is very time_consuming, increase the parallelism
				rs[i].NodeInfo.Mcpu *= 8
			}
			if rs[i].NodeInfo.Mcpu > c.ncpu {
				rs[i].NodeInfo.Mcpu = c.ncpu
			}
		}
		c.anal.isFirst = false
	case plan.Node_INDEX:
		currentFirstFlag := c.anal.isFirst
		for i := range rs {
			op := constructIndexJoin(node, c.proc)
			op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			rs[i].setRootOperator(op)
		}
		c.anal.isFirst = false
	case plan.Node_LEFT, plan.Node_RIGHT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE:
		currentFirstFlag := c.anal.isFirst
		if isEq {
			for i := range rs {
				op := constructHashJoin(node, left, leftTypes, rightTypes, c.proc)
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				rs[i].setRootOperator(op)
			}
		} else {
			for i := range rs {
				op := constructLoopJoin(node, leftTypes, rightTypes, c.proc)
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				rs[i].setRootOperator(op)
			}
		}
		c.anal.isFirst = false
	case plan.Node_OUTER:
		// The single probe CN emits unmatched-build rows once.
		currentFirstFlag := c.anal.isFirst
		if isEq {
			for i := range rs {
				op := constructHashJoin(node, left, leftTypes, rightTypes, c.proc)
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				rs[i].setRootOperator(op)
			}
		} else {
			for i := range rs {
				op := constructLoopJoin(node, leftTypes, rightTypes, c.proc)
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				rs[i].setRootOperator(op)
			}
		}
		c.anal.isFirst = false
	case plan.Node_DEDUP:
		if node.IsRightJoin {
			currentFirstFlag := c.anal.isFirst
			for i := range rs {
				op := constructRightDedupJoin(node, leftTypes, rightTypes, c.proc)
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				rs[i].setRootOperator(op)
				rs[i].NodeInfo.Mcpu = 1
			}
			c.anal.isFirst = false
		} else {
			currentFirstFlag := c.anal.isFirst
			for i := range rs {
				op := constructDedupJoin(node, leftTypes, rightTypes, c.proc)
				op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
				rs[i].setRootOperator(op)
			}
			c.anal.isFirst = false
		}
	case plan.Node_MARK:
		currentFirstFlag := c.anal.isFirst
		for i := range rs {
			var op vm.Operator
			if canUseHashMarkJoinWithInputs(node, left, right) {
				op = constructBroadcastHashMarkJoin(node, left, leftTypes, rightTypes, c.proc)
			} else {
				op = constructLoopJoin(node, leftTypes, rightTypes, c.proc)
			}
			op.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			rs[i].setRootOperator(op)
		}
		c.anal.isFirst = false
	default:
		panic(moerr.NewNYI(c.proc.Ctx, fmt.Sprintf("join typ '%v'", node.JoinType)))
	}
	return rs
}

func (c *Compile) compileBuildSideForBroadcastJoin(node *plan.Node, rs, buildScopes []*Scope) []*Scope {
	if len(rs) == 1 { // broadcast join on single cn
		if !c.IsSingleScope(buildScopes) {
			buildScopes = c.mergeShuffleScopesIfNeeded(buildScopes, false)
			buildScopes = []*Scope{c.newMergeScope(buildScopes)}
		}
		c.placeSingleProbeBroadcastBuild(rs[0], buildScopes[0])
		buildScopes[0].setRootOperator(constructJoinBuildOperator(c, rs[0].RootOp, int32(rs[0].NodeInfo.Mcpu)))
		rs[0].PreScopes = append(rs[0].PreScopes, buildScopes[0])
		return rs
	}

	host, build := c.multiProbeBroadcastBuild(rs, buildScopes)
	if host != nil {
		host.PreScopes = append(host.PreScopes, build)
	}

	groups := c.groupBroadcastProbeScopesByCN(rs, c.queryWorkerStageNodes())
	buildOpScopes := make([]*Scope, 0, len(groups))
	for _, group := range groups {
		// Each parallel probe releases a reference to the CN-local JoinMap.
		var consumers int32
		for _, probe := range group {
			consumers += int32(probe.NodeInfo.Mcpu)
		}

		first := group[0]
		bs := newScope(Remote)
		bs.NodeInfo = scopeNodeWithMcpu(first.NodeInfo, 1)
		bs.Proc = c.proc.NewNoContextChildProc(0)
		edge := process.NewPipelineEdge(10, 0)
		bs.Proc.Reg.MergeReceivers = append(bs.Proc.Reg.MergeReceivers, edge)

		mergeOp := merge.NewArgument()
		c.hasMergeOp = true
		mergeOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
		bs.setRootOperator(mergeOp)
		bs.setRootOperator(constructJoinBuildOperator(c, first.RootOp, consumers))
		first.PreScopes = append(first.PreScopes, bs)
		buildOpScopes = append(buildOpScopes, bs)
	}

	dispatchArg := constructDispatch(0, buildOpScopes, build, node, false)
	dispatchArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
	build.setRootOperator(dispatchArg)
	if host == nil {
		build.IsEnd = true
		c.coordinatorBroadcastBuilds = append(c.coordinatorBroadcastBuilds, build)
	}
	return rs
}

func (c *Compile) groupBroadcastProbeScopesByCN(rs []*Scope, stageNodes engine.Nodes) [][]*Scope {
	groups := make([][]*Scope, 0, len(rs))
	used := make([]bool, len(rs))

	for _, cn := range stageNodes {
		var group []*Scope
		for i := range rs {
			if !used[i] && sameExecutionNode(cn, rs[i].NodeInfo) {
				group = append(group, rs[i])
				used[i] = true
			}
		}
		if len(group) > 0 {
			groups = append(groups, group)
		}
	}

	for i := range rs {
		if used[i] {
			continue
		}
		group := []*Scope{rs[i]}
		used[i] = true
		for j := i + 1; j < len(rs); j++ {
			if !used[j] && sameExecutionNode(rs[i].NodeInfo, rs[j].NodeInfo) {
				group = append(group, rs[j])
				used[j] = true
			}
		}
		groups = append(groups, group)
	}

	return groups
}

func (c *Compile) compileApply(node, right *plan.Node, rs []*Scope) []*Scope {
	if planplugin.TableFuncRequiresCoordinator(right.GetTableDef().GetTblFunc().GetName()) {
		// A remote mirror workspace cannot publish the index writer's changes
		// in the coordinator transaction. Gather inputs on the coordinator.
		rs = []*Scope{c.newMergeScope(rs)}
	}
	switch node.ApplyType {
	case plan.Node_CROSSAPPLY:
		for i := range rs {
			op := constructApply(node, right, apply.CROSS, c.proc)
			if op.TableFunction.IsSingle {
				rs[i].NodeInfo.Mcpu = 1
			}
			op.SetIdx(c.anal.curNodeIdx)
			rs[i].setRootOperator(op)
		}
	case plan.Node_OUTERAPPLY:
		for i := range rs {
			op := constructApply(node, right, apply.OUTER, c.proc)
			op.SetIdx(c.anal.curNodeIdx)
			rs[i].setRootOperator(op)
		}
	default:
		panic("unknown apply")
	}

	return rs
}

func (c *Compile) compilePostDml(node *plan.Node, ss []*Scope) []*Scope {
	currentFirstFlag := c.anal.isFirst
	for i := range ss {
		arg := constructPostDml(node, c.e)
		arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(arg)
	}
	c.anal.isFirst = false
	return ss
}

func (c *Compile) compilePartition(node *plan.Node, ss []*Scope) []*Scope {
	currentFirstFlag := c.anal.isFirst
	for i := range ss {
		//c.anal.isFirst = currentFirstFlag
		op := constructOrder(node)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(op)
	}
	c.anal.isFirst = false

	rs := c.newMergeScope(ss)

	currentFirstFlag = c.anal.isFirst
	arg := constructPartition(node)
	arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(arg)
	c.anal.isFirst = false

	return []*Scope{rs}
}

func (c *Compile) compileSort(node *plan.Node, ss []*Scope) []*Scope {
	if c.ownsFoundRows(node) {
		// SQL_CALC_FOUND_ROWS must not use the Top-N shortcut: Top-N is
		// intentionally allowed to stop upstream work. Build the complete
		// ordered stream first, then apply OFFSET and LIMIT on the final scope.
		if len(node.OrderBy) > 0 {
			ss = c.compileOrder(node, ss)
		}
		if node.Offset != nil {
			ss = c.compileOffset(node, ss)
		}
		if node.Limit != nil {
			ss = c.compileLimit(node, ss)
		}
		return ss
	}
	switch {
	case node.Limit != nil && node.Offset == nil && len(node.OrderBy) > 0: // top
		return c.compileTop(node, node.Limit, ss)

	case node.Limit == nil && node.Offset == nil && len(node.OrderBy) > 0: // top
		return c.compileOrder(node, ss)

	case node.Limit != nil && node.Offset != nil && len(node.OrderBy) > 0:
		if rule.IsConstant(node.Limit, false) && rule.IsConstant(node.Offset, false) {
			// get limit
			vec1, free1, err := colexec.GetReadonlyResultFromNoColumnExpression(c.proc, node.Limit)
			if err != nil {
				panic(err)
			}
			defer free1()

			// get offset
			vec2, free2, err := colexec.GetReadonlyResultFromNoColumnExpression(c.proc, node.Offset)
			if err != nil {
				panic(err)
			}
			defer free2()

			limit, offset := vector.MustFixedColWithTypeCheck[uint64](vec1)[0], vector.MustFixedColWithTypeCheck[uint64](vec2)[0]
			topN := limit + offset
			overflow := false
			if topN < limit || topN < offset {
				overflow = true
			}
			if !overflow && topN <= 8192*2 {
				// if n is small, convert `order by col limit m offset n` to `top m+n offset n`
				return c.compileOffset(node, c.compileTop(node, plan2.MakePlan2Uint64ConstExprWithType(topN), ss))
			}
		}
		return c.compileLimit(node, c.compileOffset(node, c.compileOrder(node, ss)))

	case node.Limit == nil && node.Offset != nil && len(node.OrderBy) > 0: // order and offset
		return c.compileOffset(node, c.compileOrder(node, ss))

	case node.Limit != nil && node.Offset == nil && len(node.OrderBy) == 0: // limit
		return c.compileLimit(node, ss)

	case node.Limit == nil && node.Offset != nil && len(node.OrderBy) == 0: // offset
		return c.compileOffset(node, ss)

	case node.Limit != nil && node.Offset != nil && len(node.OrderBy) == 0: // limit and offset
		return c.compileLimit(node, c.compileOffset(node, ss))

	default:
		return ss
	}
}

func (c *Compile) compileTop(node *plan.Node, topN *plan.Expr, ss []*Scope) []*Scope {
	// use topN TO make scope.
	if c.IsSingleScope(ss) {
		currentFirstFlag := c.anal.isFirst
		op := constructTop(node, topN)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[0].setRootOperator(op)
		c.anal.isFirst = false
		return ss
	}

	currentFirstFlag := c.anal.isFirst
	for i := range ss {
		//c.anal.isFirst = currentFirstFlag
		op := constructTop(node, topN)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(op)
	}
	c.anal.isFirst = false
	ss = c.mergeShuffleScopesIfNeeded(ss, false)
	rs := c.newMergeScope(ss)

	currentFirstFlag = c.anal.isFirst
	arg := constructMergeTop(node, topN)
	arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(arg)
	c.anal.isFirst = false

	return []*Scope{rs}
}

func (c *Compile) compileOrder(node *plan.Node, ss []*Scope) []*Scope {
	if c.IsSingleScope(ss) {
		currentFirstFlag := c.anal.isFirst
		order := constructOrder(node)
		order.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[0].setRootOperator(order)
		c.anal.isFirst = false

		currentFirstFlag = c.anal.isFirst
		mergeOrder := constructMergeOrder(node)
		mergeOrder.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[0].setRootOperator(mergeOrder)
		c.anal.isFirst = false
		return ss
	}

	currentFirstFlag := c.anal.isFirst
	for i := range ss {
		//c.anal.isFirst = currentFirstFlag
		order := constructOrder(node)
		order.SetIdx(c.anal.curNodeIdx)
		order.SetIsFirst(currentFirstFlag)
		ss[i].setRootOperator(order)
	}
	c.anal.isFirst = false

	ss = c.mergeShuffleScopesIfNeeded(ss, false)
	rs := c.newMergeScope(ss)

	currentFirstFlag = c.anal.isFirst
	mergeOrder := constructMergeOrder(node)
	mergeOrder.SetIdx(c.anal.curNodeIdx)
	mergeOrder.SetIsFirst(currentFirstFlag)
	rs.setRootOperator(mergeOrder)
	c.anal.isFirst = false

	return []*Scope{rs}
}

func (c *Compile) compileWin(node *plan.Node, ss []*Scope) []*Scope {
	// Keep the window on one coordinator pipeline. An already serial local
	// input needs neither a connector nor another merge receiver.
	ss = c.singleCoordinatorInput(ss)
	arg := constructWindow(c.proc.Ctx, node, c.proc, c.preparedGroupConcatMaxLen)
	arg.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
	ss[0].setRootOperator(arg)
	c.anal.isFirst = false
	return ss
}

func (c *Compile) compileTimeWin(node *plan.Node, ss []*Scope) []*Scope {
	rs := c.newMergeScope(ss)

	currentFirstFlag := c.anal.isFirst
	arg := constructTimeWindow(c.proc.Ctx, node, c.proc, c.preparedGroupConcatMaxLen)
	arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(arg)
	c.anal.isFirst = false

	return []*Scope{rs}
}

func (c *Compile) singleLocalMerge(ss []*Scope) bool {
	return len(ss) == 1 && ss[0] != nil && ss[0].Magic == Merge && !ss[0].IsRemote &&
		ss[0].NodeInfo.Mcpu == 1 && sameExecutionNode(ss[0].NodeInfo, toEngineNode(c.currentCNWorker()))
}

func (c *Compile) compileFill(node *plan.Node, ss []*Scope) []*Scope {
	// TimeWin already produces one ordered stream on the coordinator.
	// Keep Fill on that stream instead of copying each batch through another merge.
	if !c.singleLocalMerge(ss) {
		ss = []*Scope{c.newMergeScope(ss)}
	}
	arg := constructFill(node)
	arg.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
	ss[0].setRootOperator(arg)
	c.anal.isFirst = false
	return ss
}

func (c *Compile) compileOffset(node *plan.Node, ss []*Scope) []*Scope {
	// Keep the final offset on the coordinator for both forms. Ordinary
	// pagination retains its Top-N plan and stops as soon as LIMIT is met.
	owner := c.ownsFoundRows(node) || node == c.plainOffsetNode
	if c.ownsFoundRows(node) || !c.IsSingleScope(ss) || (owner && !ss[0].ipAddrMatch(c.addr)) {
		ss = []*Scope{c.newMergeScope(ss)}
	}
	arg := constructOffset(node).WithFoundRows(owner)
	arg.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
	ss[0].setRootOperator(arg)
	c.anal.isFirst = false
	return ss
}

func (c *Compile) compileLimit(node *plan.Node, ss []*Scope) []*Scope {
	if c.ownsFoundRows(node) {
		// Merge before counting. Per-worker limits could discard rows.
		// With OFFSET, drain until it has published the pre-offset count.
		ss = c.mergeShuffleScopesIfNeeded(ss, false)
		rs := c.newMergeScope(ss)
		arg := constructLimit(node)
		arg.WithFoundRows(node.Offset == nil).WithFoundRowsDrain(true)
		arg.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
		rs.setRootOperator(arg)
		c.anal.isFirst = false
		return []*Scope{rs}
	}

	if c.IsSingleScope(ss) {
		currentFirstFlag := c.anal.isFirst
		op := constructLimit(node)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[0].setRootOperator(op)
		c.anal.isFirst = false
		return ss
	}

	currentFirstFlag := c.anal.isFirst
	for i := range ss {
		//c.anal.isFirst = currentFirstFlag
		op := constructLimit(node)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(op)
	}
	c.anal.isFirst = false

	ss = c.mergeShuffleScopesIfNeeded(ss, false)
	rs := c.newMergeScope(ss)

	currentFirstFlag = c.anal.isFirst
	arg := constructLimit(node)
	arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(arg)
	c.anal.isFirst = false

	return []*Scope{rs}
}

func (c *Compile) compileFuzzyFilter(node *plan.Node, ns []*plan.Node, left []*Scope, right []*Scope) ([]*Scope, error) {
	var l, r *Scope
	if c.IsSingleScope(left) {
		l = left[0]
	} else {
		l = c.newMergeScope(left)
	}
	if c.IsSingleScope(right) {
		r = right[0]
	} else {
		r = c.newMergeScope(right)
	}
	all := []*Scope{l, r}
	rs := c.newMergeScope(all)

	merge1 := rs.RootOp.(*merge.Merge)
	merge1.WithPartial(0, 1)
	merge2 := merge.NewArgument().WithPartial(1, 2)
	c.hasMergeOp = true

	currentFirstFlag := c.anal.isFirst
	op := constructFuzzyFilter(node, ns[node.Children[0]], ns[node.Children[1]])
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(op)
	op.AppendChild(merge2)
	c.anal.isFirst = false

	fuzzyCheck, err := newFuzzyCheck(node)
	if err != nil {
		return nil, err
	}
	c.fuzzys = append(c.fuzzys, fuzzyCheck)

	// wrap the collision key into c.fuzzy, for more information,
	// please refer fuzzyCheck.go
	op.Callback = func(bat *batch.Batch) error {
		if bat == nil || bat.IsEmpty() {
			return nil
		}
		// the batch will contain the key that fuzzyCheck
		if err := fuzzyCheck.fill(c.proc.Ctx, bat); err != nil {
			return err
		}
		return nil
	}
	return []*Scope{rs}, nil
}

func (c *Compile) compileSample(node *plan.Node, ss []*Scope) []*Scope {
	currentFirstFlag := c.anal.isFirst
	isSingle := c.IsSingleScope(ss)
	for i := range ss {
		op := constructSample(node, !isSingle)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(op)
	}
	c.anal.isFirst = false
	if isSingle {
		return ss
	}

	rs := c.newMergeScope(ss)
	// should sample again if sample by rows.
	if node.SampleFunc.Rows != plan2.NotSampleByRows {
		currentFirstFlag = c.anal.isFirst
		op := sample.NewMergeSample(constructSample(node, true), false)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		rs.setRootOperator(op)
		c.anal.isFirst = false
	}
	return []*Scope{rs}
}

func (c *Compile) compileTPGroup(node *plan.Node, ss []*Scope, ns []*plan.Node) []*Scope {
	currentFirstFlag := c.anal.isFirst
	if ss[0].HasPartialResults {
		op := constructGroup(node, false, c.proc, c.preparedGroupConcatMaxLen)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[0].setRootOperator(op)
		arg := constructMergeGroup(node, op.Aggs)
		arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[0].setRootOperator(arg)
	} else {
		op := constructGroup(node, true, c.proc, c.preparedGroupConcatMaxLen)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[0].setRootOperator(op)
	}
	ss[0].HasPartialResults = false
	c.anal.isFirst = false
	return ss
}

func (c *Compile) compileGroupWithoutShuffle(node *plan.Node, ss []*Scope, ns []*plan.Node, singleStage bool) []*Scope {
	if hasOrderedGroupConcat(node) {
		return c.compileOrderedGroupConcat(node, ss, ns)
	}
	if c.IsSingleScope(ss) {
		return c.compileTPGroup(node, ss, ns)
	}
	return c.compileMergeGroup(node, ss, ns, singleStage)
}

func (c *Compile) compileMergeGroup(node *plan.Node, ss []*Scope, ns []*plan.Node, hasDistinct bool) []*Scope {
	// for less memory usage while merge group,
	// we do not run the group-operator in parallel once this has a distinct aggregation.
	// because the parallel need to store all the source data in the memory for merging.
	// we construct a pipeline like the following description for this case:
	//
	// all the operators from ss[0] to ss[last] send the data to only one group-operator.
	// this group-operator sends its result to the merge-group-operator.
	// todo: I cannot remove the merge-group action directly, because the merge-group action is used to fill the partial result.
	if hasDistinct {
		ss = c.mergeShuffleScopesIfNeeded(ss, false)
		mergeToGroup := c.newMergeScope(ss)

		currentFirstFlag := c.anal.isFirst
		op := constructGroup(node, false, c.proc, c.preparedGroupConcatMaxLen)
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		mergeToGroup.setRootOperator(op)
		c.anal.isFirst = false

		rs := c.newMergeScope([]*Scope{mergeToGroup})

		currentFirstFlag = c.anal.isFirst
		arg := constructMergeGroup(node, op.Aggs)
		arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		rs.setRootOperator(arg)
		c.anal.isFirst = false

		return []*Scope{rs}
	} else {
		var aggs []aggexec.AggFuncExecExpression

		currentFirstFlag := c.anal.isFirst
		for i := range ss {
			op := constructGroup(node, false, c.proc, c.preparedGroupConcatMaxLen)
			op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			ss[i].setRootOperator(op)

			if i == 0 {
				aggs = op.Aggs
			}
		}
		c.anal.isFirst = false

		ss = c.mergeShuffleScopesIfNeeded(ss, false)
		rs := c.newMergeScope(ss)

		currentFirstFlag = c.anal.isFirst
		arg := constructMergeGroup(node, aggs)
		arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		rs.setRootOperator(arg)
		c.anal.isFirst = false

		return []*Scope{rs}
	}
}

func (c *Compile) compileOrderedGroupConcat(
	node *plan.Node,
	ss []*Scope,
	ns []*plan.Node,
) []*Scope {
	ss = c.mergeShuffleScopesIfNeeded(ss, false)
	rs := c.newMergeScope(ss)
	currentFirstFlag := c.anal.isFirst
	op := constructGroup(node, true, c.proc, c.preparedGroupConcatMaxLen)
	op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(op)
	c.anal.isFirst = false
	return []*Scope{rs}
}

func hasOrderedGroupConcat(node *plan.Node) bool {
	for _, agg := range node.AggList {
		if fn := agg.GetF(); fn != nil &&
			fn.Func.ObjName == plan2.NameGroupConcat &&
			fn.AggConfigType == plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER {
			return true
		}
	}
	return false
}

func (c *Compile) supportsRemoteOrderedAggregates() bool {
	return supportsRemoteOrderedAggregates(c.proc.GetService())
}

func supportsRemoteOrderedAggregates(service string) bool {
	// MOProtocolVersion is the service-local deployment rollout gate.
	// Deployment orchestration raises it after participating receivers
	// understand Aggregate.config_type and lowers it before rollback.
	version, ok := moruntime.ServiceRuntime(service).
		GetGlobalVariables(moruntime.MOProtocolVersion)
	if !ok {
		return false
	}
	protocolVersion, ok := version.(int64)
	return ok && protocolVersion >= defines.MORPCVersion6
}

func (c *Compile) canCompileShuffleGroup(node *plan.Node) bool {
	return node.Stats.HashmapStats != nil &&
		!plan2.RequiresSingleStageDistinctAgg(node) &&
		node.Stats.HashmapStats.Shuffle &&
		!nodeHasCoordinatorOnlyFunction(node) &&
		(!hasOrderedGroupConcat(node) || c.supportsRemoteOrderedAggregates())
}

func (c *Compile) compileLocalShuffleGroup(node *plan.Node, inputSS []*Scope, nodes []*plan.Node) []*Scope {
	if node.Stats.Dop != nodes[node.Children[0]].Stats.Dop {
		panic("wrong shuffle dop for shuffle group!")
	}
	shuffleArg := constructShuffleArgForGroup(node.Stats.Dop, node)
	shuffleArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
	inputSS[0].setRootOperator(shuffleArg)

	groupOp := constructGroup(node, true, c.proc, c.preparedGroupConcatMaxLen)
	groupOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
	inputSS[0].setRootOperator(groupOp)

	return inputSS
}

func (c *Compile) compileShuffleGroup(node *plan.Node, inputSS []*Scope, nodes []*plan.Node) []*Scope {
	stageNodes := c.shuffleStageNodes(inputSS)
	if node.Stats.HashmapStats.ShuffleMethod == plan.ShuffleMethod_Reuse {
		currentFirstFlag := c.anal.isFirst
		for i := range inputSS {
			op := constructGroup(node, true, c.proc, c.preparedGroupConcatMaxLen)
			op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			inputSS[i].setRootOperator(op)
		}
		c.anal.isFirst = false
		return inputSS
	}
	// Reused shuffles retain their ownership. A new shuffle needs multiple owners.
	if node.Stats.Dop <= 1 && len(stageNodes) <= 1 {
		return c.compileGroupWithoutShuffle(node, inputSS, nodes, plan2.RequiresSingleStageDistinctAgg(node))
	}
	if len(stageNodes) == 1 && len(inputSS) == 1 && inputSS[0].NodeInfo.Mcpu > 1 && inputSS[0].NodeInfo.Mcpu == int(node.Stats.Dop) {
		return c.compileLocalShuffleGroup(node, inputSS, nodes)
	}

	inputSS = c.mergeShuffleScopesIfNeeded(inputSS, true)
	if len(stageNodes) > 1 {
		// merge here to avoid bugs, delete this in the future
		for i := range inputSS {
			if inputSS[i].NodeInfo.Mcpu > 1 {
				inputSS[i] = c.newMergeScopeByCN([]*Scope{inputSS[i]}, inputSS[i].NodeInfo)
			}
		}
	}

	shuffleGroups := make([]*Scope, 0, len(stageNodes))
	dop := int(node.Stats.Dop)
	for _, cn := range stageNodes {
		scopes := c.newScopeListWithNode(dop, len(inputSS), cn)
		for _, s := range scopes {
			for _, rr := range s.Proc.Reg.MergeReceivers {
				rr.ResetForReuse(shuffleChannelBufferSize, rr.NilBatchCnt)
			}
		}
		shuffleGroups = append(shuffleGroups, scopes...)
	}

	j := 0
	for i := range inputSS {
		shuffleArg := constructShuffleArgForGroup(int32(len(shuffleGroups)), node)
		shuffleArg.DrainAllBuckets = true
		shuffleArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
		inputSS[i].setRootOperator(shuffleArg)
		if len(stageNodes) > 1 && inputSS[i].NodeInfo.Mcpu > 1 { // merge here to avoid bugs, delete this in the future
			inputSS[i] = c.newMergeScopeByCN([]*Scope{inputSS[i]}, inputSS[i].NodeInfo)
		}
		dispatchArg := constructDispatch(j, shuffleGroups, inputSS[i], node, false)
		dispatchArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
		inputSS[i].setRootOperator(dispatchArg)
		j++
		inputSS[i].IsEnd = true
	}

	currentIsFirst := c.anal.isFirst
	for i := range shuffleGroups {
		groupOp := constructGroup(node, true, c.proc, c.preparedGroupConcatMaxLen)
		groupOp.SetAnalyzeControl(c.anal.curNodeIdx, currentIsFirst)
		shuffleGroups[i].setRootOperator(groupOp)
	}
	c.anal.isFirst = false

	//append prescopes
	c.appendPrescopes(shuffleGroups, inputSS, stageNodes)
	return shuffleGroups

}

func (c *Compile) appendPrescopes(parents, children []*Scope, stageNodes engine.Nodes) {
	for _, cn := range stageNodes {
		index := 0
		for i := range parents {
			if sameExecutionNode(cn, parents[i].NodeInfo) {
				index = i
				break
			}
		}
		for i := range children {
			if sameExecutionNode(cn, children[i].NodeInfo) {
				parents[index].PreScopes = append(parents[index].PreScopes, children[i])
			}
		}
	}
}

// compilePreInsert Compile PreInsert Node and set it as the root operator for each Scope.
func (c *Compile) compilePreInsert(nodes []*plan.Node, node *plan.Node, ss []*Scope) ([]*Scope, error) {
	currentFirstFlag := c.anal.isFirst
	for i := range ss {
		preInsertArg, err := constructPreInsert(nodes, node, c.e, c.proc)
		if err != nil {
			return nil, err
		}
		preInsertArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(preInsertArg)
	}
	c.anal.isFirst = false
	return ss, nil
}

// Cacheable plans can run under different SQL modes. Keep non-transactional
// writers on the coordinator whenever their input can cut, even if the
// initial execution is permissive. Source pipelines may still run remotely.
func hasGroupConcat(nodes []*plan.Node) bool {
	// DecodeOverloadID retains the DISTINCT flag in the upper bit.
	matches := func(id int32) bool { return id&int32(function.DistinctMask>>32) == function.GROUP_CONCAT }
	for _, n := range nodes {
		if exprsHaveFunction(n.GetAggList(), matches) || exprsHaveFunction(n.GetWinSpecList(), matches) {
			return true
		}
	}
	return false
}

func (c *Compile) compileInsert(nodes []*plan.Node, node *plan.Node, ss []*Scope) ([]*Scope, error) {
	ss = c.fenceODKUWriterInput(ss)
	if ok, err := isIcebergAppendInsert(c.proc.Ctx, node); err != nil {
		return nil, err
	} else if ok {
		currentFirstFlag := c.anal.isFirst
		// A single Iceberg writer is a correctness boundary, not only a layout
		// optimization. The coordinator owns one commit generation and publishes
		// only after its input reaches terminal state; splitting it across remote
		// or parallel scopes would require explicit scope registration and a
		// failure-aware barrier before any scope may commit.
		if icebergInsertNeedsSingleWriterMerge(ss, toEngineNode(c.currentCNWorker())) {
			ss = []*Scope{c.newMergeScope(ss)}
		}
		for i := range ss {
			insertArg, err := c.constructIcebergInsert(nodes, node)
			if err != nil {
				return nil, err
			}
			insertArg.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			ss[i].setRootOperator(insertArg)
			ss[i].NodeInfo.Mcpu = 1
		}
		c.anal.isFirst = false
		return ss, nil
	}

	// Writable external table: each parallel pipeline owns one writer/file.
	// Reuse the simple (non-S3, no merge-block) layout: one insert operator per
	// source scope, with no shuffle.
	if isExternalWriteInsert(node) {
		currentFirstFlag := c.anal.isFirst
		// One timestamp per statement: all scopes must expand WRITE_FILE_PATTERN
		// time directives against the same instant.
		stmtAt := externalInsertStmtTime(c.proc, c.startAt)
		localFileStage, err := externalInsertTargetIsLocalFile(c.proc, node, stmtAt)
		if err != nil {
			return nil, err
		}
		if localFileStage || hasGroupConcat(nodes) {
			// Only merge scopes on remote CNs onto the current CN.
			// Same-CN parallel writers share the same filesystem and
			// use unique filename directives (%U / %<n>N), so they are safe
			// to keep unmerged.
			var localSS, remoteSS []*Scope
			currentNode := toEngineNode(c.currentCNWorker())
			for _, s := range ss {
				if sameExecutionNode(s.NodeInfo, currentNode) {
					localSS = append(localSS, s)
				} else {
					remoteSS = append(remoteSS, s)
				}
			}
			if len(remoteSS) > 0 {
				mergedRemote := c.newMergeScope(remoteSS)
				localSS = append(localSS, mergedRemote)
			}
			ss = localSS
		}
		for i := range ss {
			insertArg, err := constructExternalInsert(c.proc, node, c.e, stmtAt)
			if err != nil {
				return nil, err
			}
			insertArg.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			ss[i].setRootOperator(insertArg)
		}
		c.anal.isFirst = false
		return ss, nil
	}

	// Determine whether to Write S3
	toWriteS3 := node.Stats.GetOutcnt()*float64(SingleLineSizeEstimate) >
		float64(DistributedThreshold) || c.anal.qry.LoadWriteS3

	if !toWriteS3 {
		// A non-S3 INSERT can still drive a cross-CN shuffle join: toWriteS3 is decided by the
		// INSERT *output* row count, while shuffle is decided by the JOIN *input* table size and
		// CN count -- independent decisions. A large shuffle join with a highly selective filter
		// can produce few output rows (non-S3) yet still shuffle across CNs. So group the same-CN
		// shuffle buckets (with their nested cross-CN dispatch) into one per-CN send unit *before*
		// attaching Insert. This (a) keeps the dispatch in the same tree as all its local buckets
		// so it remains standalone-executable on its own CN instead of failing before remote start
		// (historically this was silently converted to local and hung; issue #24919), and (b) puts
		// Insert on the per-CN container's RootOp chain
		// (Insert -> Merge), so affectedRows() -- which walks the RootOp chain -- still counts it.
		// Noop when ss carries no cross-CN shuffle dispatch.
		ss = c.groupShuffleBucketsByCNIfNeeded(ss)
		currentFirstFlag := c.anal.isFirst
		// Not write S3
		for i := range ss {
			insertArg, err := constructInsert(c.proc, node, c.e, false)
			if err != nil {
				return nil, err
			}

			insertArg.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			ss[i].setRootOperator(insertArg)
		}
		c.anal.isFirst = false
		return ss, nil
	}

	// to write S3
	if haveSinkScanInPlan(nodes, node.Children[0]) {
		// todo : pipelines with sink scan ,must refactor this in the future
		currentFirstFlag := c.anal.isFirst
		c.anal.isFirst = false
		// dataScope merges the buckets, but dataScope.MergeRun still sends each bucket as an
		// individual RemoteRun unit, so a cross-CN shuffle dispatch here would hit the same
		// non-standalone remote-start failure. Group same-CN buckets into one per-CN send unit first
		// (historically this was a convert-to-local hang; issue #24919).
		ss = c.groupShuffleBucketsByCNIfNeeded(ss)
		dataScope := c.newMergeScope(ss)
		if c.anal.qry.LoadTag {
			// reset the channel buffer of sink for load
			dataScope.Proc.Reg.MergeReceivers[0].ResetForReuse(
				loadMergeReceiverChannelBufferSize,
				dataScope.Proc.Reg.MergeReceivers[0].NilBatchCnt)
		}
		parallelSize := c.getLoadWriteS3ParallelSize(node, c.ncpu)
		scopes := make([]*Scope, 0, parallelSize)
		c.hasMergeOp = true
		for i := 0; i < parallelSize; i++ {
			s := c.newEmptyMergeScope()
			mergeArg := merge.NewArgument()
			mergeArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			s.setRootOperator(mergeArg)
			scopes = append(scopes, s)
			scopes[i].Proc = c.proc.NewNoContextChildProc(1)
			if c.anal.qry.LoadTag {
				for _, rr := range scopes[i].Proc.Reg.MergeReceivers {
					rr.ResetForReuse(shuffleChannelBufferSize, rr.NilBatchCnt)
				}
			}
		}
		if c.anal.qry.LoadTag && node.Stats.HashmapStats != nil && node.Stats.HashmapStats.Shuffle && dataScope.NodeInfo.Mcpu == parallelSize && parallelSize > 1 {
			arg, err := constructLocalDispatchFromScopes(0, scopes, dataScope)
			if err != nil {
				return nil, err
			}
			arg.FuncId = dispatch.ShuffleToAllFunc
			arg.ShuffleType = plan2.ShuffleToLocalMatchedReg
			arg.SetAnalyzeControl(c.anal.curNodeIdx, false)
			dataScope.setRootOperator(arg)
		} else {
			dispatchArg, err := constructLocalDispatchFromScopes(0, scopes, dataScope)
			if err != nil {
				return nil, err
			}
			dispatchArg.FuncId = dispatch.SendToAnyLocalFunc
			dispatchArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
			dataScope.setRootOperator(dispatchArg)
		}
		dataScope.IsEnd = true
		var localObjects *colexec.LocalInsertObjects
		eng, _ := unwrapSchedulingEngine(c.e)
		storage, _ := eng.(*disttae.Engine)
		for i := range scopes {
			insertArg, err := constructInsert(c.proc, node, c.e, true)
			if err != nil {
				return nil, err
			}
			if op, ok := insertArg.(*insert.Insert); ok && storage != nil {
				if localObjects == nil {
					localObjects = storage.NewLocalInsertObjectStream()
				}
				op.InsertCtx.LocalObjects = localObjects
			}

			insertArg.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			scopes[i].setRootOperator(insertArg)
		}
		currentFirstFlag = false
		rs := c.newMergeScope(scopes)
		rs.PreScopes = append(rs.PreScopes, dataScope)
		rs.Magic = MergeInsert
		mergeInsertArg := constructMergeblock(c.e, node)
		rs.localInsertObjects = localObjects
		mergeInsertArg.LocalObjects = localObjects
		mergeInsertArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		rs.setRootOperator(mergeInsertArg)
		ss = []*Scope{rs}
		return ss, nil
	}

	c.proc.Debugf(c.proc.Ctx, "insert of '%s' write s3\n", c.sql)
	currentFirstFlag := c.anal.isFirst
	c.anal.isFirst = false
	for i := range ss {
		insertArg, err := constructInsert(c.proc, node, c.e, true)
		if err != nil {
			return nil, err
		}

		insertArg.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(insertArg)
	}
	currentFirstFlag = false
	// Group a CN's dop shuffle buckets (and the shuffle dispatch nested under them) into one
	// per-CN send unit before the coordinator merge, so the cross-CN shuffle dispatch is sent
	// to and executed at its own CN. Without grouping the tree is rejected before remote start;
	// historically it was moved to the coordinator, mispaired the receiver, and hung (#24919).
	ss = c.groupShuffleBucketsByCNIfNeeded(ss)
	rs := c.newMergeScope(ss)
	rs.Magic = MergeInsert
	mergeInsertArg := constructMergeblock(c.e, node)
	mergeInsertArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(mergeInsertArg)
	ss = []*Scope{rs}
	return ss, nil
}

func icebergInsertNeedsSingleWriterMerge(ss []*Scope, currentCN engine.Node) bool {
	if len(ss) != 1 {
		return len(ss) > 1
	}
	if ss[0] == nil {
		return false
	}
	return ss[0].NodeInfo.Mcpu > 1 || !sameExecutionNode(ss[0].NodeInfo, currentCN)
}

func (c *Compile) compileMultiUpdate(node *plan.Node, ss []*Scope) ([]*Scope, error) {
	ss = c.fenceODKUWriterInput(ss)
	// Determine whether to Write S3
	toWriteS3 := node.Stats.GetOutcnt()*float64(SingleLineSizeEstimate) >
		float64(DistributedThreshold) || c.anal.qry.LoadWriteS3

	currentFirstFlag := c.anal.isFirst
	if toWriteS3 {
		if len(ss) == 1 && ss[0].NodeInfo.Mcpu == 1 {
			mcpu := c.getParallelSizeForExternalScan(node, c.ncpu)
			if mcpu > 1 {
				oldScope := ss[0]

				ss = make([]*Scope, mcpu)
				for i := 0; i < mcpu; i++ {
					ss[i] = c.newEmptyMergeScope()
					mergeArg := merge.NewArgument()
					mergeArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
					ss[i].setRootOperator(mergeArg)
					ss[i].Proc = c.proc.NewNoContextChildProc(1)
					ss[i].NodeInfo = scopeNodeWithMcpu(oldScope.NodeInfo, 1)
				}
				dispatchOp, err := constructLocalDispatchFromScopes(0, ss, oldScope)
				if err != nil {
					return nil, err
				}
				dispatchOp.FuncId = dispatch.SendToAnyLocalFunc
				dispatchOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
				oldScope.setRootOperator(dispatchOp)

				ss[0].PreScopes = append(ss[0].PreScopes, oldScope)
			}
		}

		for i := range ss {
			multiUpdateArg, err := constructMultiUpdate(node, c.e, c.proc, multi_update.UpdateWriteS3, ss[i].IsRemote)
			if err != nil {
				return nil, err
			}

			multiUpdateArg.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			ss[i].setRootOperator(multiUpdateArg)
		}

		// Group a CN's dop shuffle buckets (and the shuffle dispatch nested under them) into one
		// per-CN send unit before the coordinator merge, so the cross-CN shuffle dispatch is sent
		// to and executed at its own CN. Without grouping the tree is rejected before remote start;
		// historically it was moved to the coordinator, mispaired the receiver, and hung (#24919).
		ss = c.groupShuffleBucketsByCNIfNeeded(ss)
		rs := ss[0]
		if len(ss) > 1 || ss[0].NodeInfo.Mcpu > 1 {
			rs = c.newMergeScope(ss)
		}

		multiUpdateArg, err := constructMultiUpdate(node, c.e, c.proc, multi_update.UpdateFlushS3Info, rs.IsRemote)
		if err != nil {
			return nil, err
		}

		rs.setRootOperator(multiUpdateArg)
		ss = []*Scope{rs}
	} else {
		// The operator below is attached to ss[0] alone, so more than one input
		// pipeline must be merged first or the others' rows are dropped.  A TP
		// query normally builds a single scope, but a multi-file LOAD fanout
		// hands this one scope per file shard, TP-classified or not -- the
		// WriteS3 branch above already merges on the same len(ss) > 1 test.
		if !c.IsTpQuery() || len(ss) > 1 {
			// keep a cross-CN shuffle dispatch in the same send unit as all its local buckets (issue #24919).
			ss = c.groupShuffleBucketsByCNIfNeeded(ss)
			rs := c.newMergeScope(ss)
			ss = []*Scope{rs}
		}
		multiUpdateArg, err := constructMultiUpdate(node, c.e, c.proc, multi_update.UpdateWriteTable, ss[0].IsRemote)
		if err != nil {
			return nil, err
		}
		multiUpdateArg.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[0].setRootOperator(multiUpdateArg)
	}
	c.anal.isFirst = false

	return ss, nil
}

func (c *Compile) compilePreInsertUk(node *plan.Node, ss []*Scope) []*Scope {
	if node.PreInsertUkCtx.GetOdkuActions() != nil {
		ss = c.keyOwnerScopes(ss)
	}
	currentFirstFlag := c.anal.isFirst
	for i := range ss {
		preInsertUkArg := constructPreInsertUk(node)
		preInsertUkArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(preInsertUkArg)
	}
	c.anal.isFirst = false
	return ss
}

func (c *Compile) compileUpdateUnique(node *plan.Node, ss []*Scope) ([]*Scope, error) {
	ctx := node.UpdateUniqueCtx
	if ctx == nil {
		return nil, moerr.NewInternalErrorNoCtx("missing repeated UPDATE admission context")
	}
	keys := make([]updateunique.Key, len(ctx.Keys))
	for i, key := range ctx.Keys {
		keys[i] = updateunique.Key{
			Original: int(key.Original), Current: int(key.Current),
			Proposed: int(key.Proposed), SnapshotHit: int(key.SnapshotHit),
			WarningName: key.WarningName, WarningTypes: key.WarningTypes,
		}
	}
	values := make([]updateunique.Value, len(ctx.Values))
	for i, value := range ctx.Values {
		values[i] = updateunique.Value{Current: int(value.Current), Proposed: int(value.Proposed)}
	}
	checks := make([]updateunique.Check, len(ctx.Checks))
	for i, check := range ctx.Checks {
		checks[i] = updateunique.Check{Column: int(check.Column), Name: check.Name, NotNull: check.NotNull}
	}
	rejectZeroTemporal, err := util.RejectZeroTemporalWritePolicy(c.proc)
	if err != nil {
		return nil, err
	}
	if len(keys) > 0 || !c.singleLocalMerge(ss) {
		ss = c.keyOwnerScopes(c.mergeShuffleScopesIfNeeded(ss, false))
	}
	for _, scope := range ss {
		op := &updateunique.UpdateUnique{
			RowID: int(ctx.RowId), Active: int(ctx.Active), KeepLast: ctx.KeepLast, MatchStart: int(ctx.MatchStart), Keys: keys, Values: values, Checks: checks,
			WarningOrdinal:     ctx.WarningOrdinal,
			RejectZeroTemporal: rejectZeroTemporal,
			SpillConfig: materialized.SpillConfig{
				FileFactory: func(ctx context.Context, name string) (*os.File, error) {
					spillFS, err := c.proc.GetSpillFileService()
					if err != nil {
						return nil, err
					}
					return spillFS.CreateAndRemoveFile(ctx, name)
				},
				Budget: newMaterializedSpillBudget(c.proc),
			},
		}
		op.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
		scope.setRootOperator(op)
	}
	c.anal.isFirst = false
	return c.compileProjection(node, ss), nil
}

// Ordered key arbitration needs one coordinator stream. Reuse it when
// already present, keeping its input dependencies scheduled concurrently.
func (c *Compile) keyOwnerScopes(ss []*Scope) []*Scope {
	if len(ss) == 1 && c.canInlineKeyOwner(ss[0]) {
		c.hasMergeOp = true
		return ss
	}
	return []*Scope{c.newMergeScope(ss)}
}

func (c *Compile) canInlineKeyOwner(s *Scope) bool {
	return s != nil && s.RootOp != nil && s.Proc != nil && s.Proc.Base != nil &&
		c.proc != nil && c.proc.Base != nil && s.Proc.Base == c.proc.Base &&
		s.NodeInfo.Addr != "" && c.addr != "" && sameExecutionAddr(s.NodeInfo.Addr, c.addr) &&
		s.NodeInfo.Mcpu == 1 && (s.Magic == Merge || s.Magic == Remote) &&
		!s.IsRemote && !s.IsEnd && !s.IsLoad && !s.IsTbFunc && !s.VectorQueryScope
}

func (c *Compile) compilePreInsertSK(node *plan.Node, ss []*Scope) []*Scope {
	currentFirstFlag := c.anal.isFirst
	for i := range ss {
		preInsertSkArg := constructPreInsertSk(node)
		preInsertSkArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(preInsertSkArg)
	}
	c.anal.isFirst = false
	return ss
}

func (c *Compile) compileDelete(node *plan.Node, ss []*Scope) ([]*Scope, error) {
	ss = c.fenceODKUWriterInput(ss)
	currentFirstFlag := c.anal.isFirst
	op, err := constructDeletion(c.proc, node, c.e)
	if err != nil {
		return nil, err
	}

	op.GetOperatorBase().SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	c.anal.isFirst = false

	var arg *deletion.Deletion
	if _, ok := op.(*deletion.Deletion); ok {
		arg = op.(*deletion.Deletion)
	} else {
		arg = op.(*deletion.PartitionDelete).GetDelete()
	}

	if node.Stats.GetOutcnt()*float64(SingleLineSizeEstimate) > float64(DistributedThreshold) && !arg.DeleteCtx.CanTruncate {
		rs := c.newDeleteMergeScope(arg, ss, node)
		rs.Magic = MergeDelete

		mergeDeleteArg := mergedelete.NewArgument().
			WithObjectRef(arg.DeleteCtx.Ref).
			WithEngine(c.e).
			WithAddAffectedRows(arg.DeleteCtx.AddAffectedRows)

		currentFirstFlag = c.anal.isFirst
		mergeDeleteArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		rs.setRootOperator(mergeDeleteArg)
		c.anal.isFirst = false

		ss = []*Scope{rs}
		arg.Release()
		return ss, nil
	} else {
		var rs *Scope
		if c.IsSingleScope(ss) {
			rs = ss[0]
		} else {
			rs = c.newMergeScope(ss)
		}

		rs.setRootOperator(op)
		ss = []*Scope{rs}
		return ss, nil
	}
}

// validateNonBlockingLockPlan enforces NOWAIT and SKIP LOCKED admission rules at
// Compile entry before catalog metadata pre-locks (lockMeta), scope construction,
// or scheduling can publish work. Single-attempt exact-row admission is atomic
// within one execution generation; any grant already acquired by an earlier
// statement, catalog pre-lock, or earlier RC snapshot-refresh attempt remains
// transaction-owned until COMMIT or ROLLBACK (matching upstream/main without a
// per-key unlock ledger or row-level unlock RPC).
func (c *Compile) validateNonBlockingLockPlan(ctx context.Context, logicalPlan *plan.Plan) error {
	qry := logicalPlan.GetQuery()
	if qry == nil {
		return nil
	}
	totalLockOps := 0
	hasNonBlocking := false
	for _, node := range qry.GetNodes() {
		if node == nil || node.NodeType != plan.Node_LOCK_OP {
			continue
		}
		totalLockOps++
		if node.ExtraOptions == plan2.LockNoWait || node.ExtraOptions == plan2.LockSkipLocked {
			hasNonBlocking = true
		}
	}
	if !hasNonBlocking {
		return nil
	}
	for _, node := range qry.GetNodes() {
		if node == nil || node.NodeType != plan.Node_LOCK_OP {
			continue
		}
		if err := c.validateNonBlockingLockNode(ctx, node, totalLockOps); err != nil {
			return err
		}
	}
	return nil
}

func (c *Compile) validateNonBlockingLockNode(ctx context.Context, node *plan.Node, totalLockOps int) error {
	skipLocked := node.ExtraOptions == plan2.LockSkipLocked
	noWait := node.ExtraOptions == plan2.LockNoWait
	if !skipLocked && !noWait {
		return nil
	}
	policyName := "SKIP LOCKED"
	if noWait {
		policyName = "NOWAIT"
	}
	var txnOp client.TxnOperator
	if c.proc != nil {
		txnOp = c.proc.GetTxnOperator()
	}
	if txnOp == nil || !txnOp.Txn().IsPessimistic() {
		return moerr.NewNotSupportedf(ctx, "%s requires pessimistic transactions", policyName)
	}
	if c.disableLock {
		return moerr.NewNotSupportedf(ctx, "%s requires physical lock admission", policyName)
	}
	if noWait && totalLockOps > 1 {
		return moerr.NewNotSupported(ctx, "NOWAIT requires a single lock operator")
	}
	if len(node.LockTargets) != 1 || (noWait && len(c.lockTables) > 0) {
		return moerr.NewNotSupportedf(ctx, "%s requires a single lock target", policyName)
	}
	target := node.LockTargets[0]
	if target == nil || !target.RequireExactRows || target.LockTable || target.LockTableAtTheEnd {
		return moerr.NewNotSupportedf(ctx, "%s requires exact row lock targets", policyName)
	}
	if _, preLocked := c.lockTables[target.TableId]; preLocked {
		return moerr.NewNotSupportedf(ctx, "%s requires exact row lock targets", policyName)
	}
	if txnOp.LockSkipped(target.TableId, target.Mode) {
		return moerr.NewNotSupportedf(ctx, "%s requires physical lock admission", policyName)
	}
	return nil
}

func (c *Compile) compileLock(node *plan.Node, ss []*Scope) ([]*Scope, error) {
	skipLocked := node.ExtraOptions == plan2.LockSkipLocked
	noWait := node.ExtraOptions == plan2.LockNoWait
	totalLockOps := 0
	if noWait {
		for _, n := range c.pn.GetQuery().GetNodes() {
			if n != nil && n.NodeType == plan.Node_LOCK_OP {
				totalLockOps++
			}
		}
	}
	if err := c.validateNonBlockingLockNode(c.proc.Ctx, node, totalLockOps); err != nil {
		return nil, err
	}
	_, publisherSnapshotCheck := defines.QueryPublicationSourcePublisher(c.proc.Ctx)
	if publisherSnapshotCheck {
		if len(node.LockTargets) != 1 {
			return nil, moerr.NewInternalError(c.proc.Ctx, "query publication publisher lock requires one target")
		}
		target := node.LockTargets[0]
		if !target.RequireExactRows || target.Mode != lock.LockMode_Shared || target.PrimaryColTyp.GetId() != int32(types.T_int32) {
			return nil, moerr.NewInternalError(c.proc.Ctx, "query publication publisher lock requires an exact shared account key")
		}
	}
	lockRows := make([]*plan.LockTarget, 0, len(node.LockTargets))
	for _, tbl := range node.LockTargets {
		if tbl.RequireExactRows && tbl.LockTable {
			return nil, moerr.NewLockNeedUpgradeNoCtx()
		}
		if c.shouldPrePipelineLockTable(tbl) {
			c.lockTables[tbl.TableId] = tbl
		} else {
			if _, ok := c.lockTables[tbl.TableId]; !ok {
				lockRows = append(lockRows, tbl)
			}
		}
	}
	node.LockTargets = lockRows
	if len(node.LockTargets) == 0 {
		return ss, nil
	}

	block := false
	// only pessimistic txn needs to block downstream operators.
	if c.proc.GetTxnOperator().Txn().IsPessimistic() {
		block = node.LockTargets[0].Block
		if block {
			c.needBlock = true
		}
	}

	currentFirstFlag := c.anal.isFirst
	// The lock operator below is attached to ss[0] alone, so every input
	// pipeline must be merged into it first or the others' rows reach the
	// writer unlocked -- a multi-file LOAD fanout hands a TP-classified plan one
	// scope per file shard, the same case compileMultiUpdate merges on.
	// The publisher snapshot check uses a statement-context marker. Keep
	// the lock operator on the coordinator where that context is available.
	if !c.IsTpQuery() || len(ss) > 1 || len(c.pn.GetQuery().Steps) > 1 ||
		((publisherSnapshotCheck || skipLocked || noWait) && (ss[0].IsRemote || !sameExecutionAddr(ss[0].NodeInfo.Addr, c.addr))) ||
		((noWait || (skipLocked && node.Limit != nil)) && ss[0].NodeInfo.Mcpu > 1) {
		rs := c.newMergeScope(ss)
		ss = []*Scope{rs}
	}
	var err error
	var lockOpArg *lockop.LockOp
	lockOpArg, err = constructLockOp(node, c.e)
	if err != nil {
		return nil, err
	}
	lockOpArg.SkipLocked = skipLocked
	if skipLocked && node.Limit != nil {
		limit, ok := node.Limit.GetLit().GetValue().(*plan.Literal_U64Val)
		if !ok {
			return nil, moerr.NewNotSupported(c.proc.Ctx, "SKIP LOCKED needs a literal row limit")
		}
		lockOpArg.SkipLimit = &limit.U64Val
	}
	lockOpArg.NoWait = noWait
	lockOpArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	ss[0].doSetRootOperator(lockOpArg)
	c.anal.isFirst = false
	return ss, nil
}

func (c *Compile) compileRecursiveCte(node *plan.Node, curNodeIdx int32) ([]*Scope, error) {
	receivers := make([]*process.WaitRegister, len(node.SourceStep))
	for i, step := range node.SourceStep {
		receivers[i] = c.getNodeReg(step, curNodeIdx)
		if receivers[i] == nil {
			return nil, moerr.NewInternalError(c.proc.Ctx, "no data sender for sinkScan node")
		}
	}
	rs := c.newEmptyMergeScope()
	rs.Proc = c.proc.NewNoContextChildProc(len(receivers))
	rs.Proc.Reg.MergeReceivers = receivers

	//for mergecte, children[0] receive from the first channel, and children[1] receive from the rest channels
	mergeOp1 := merge.NewArgument()
	mergeOp1.SetAnalyzeControl(c.anal.curNodeIdx, false)
	mergeOp1.WithPartial(0, 1)
	rs.setRootOperator(mergeOp1)

	currentFirstFlag := c.anal.isFirst
	mergecteArg := mergecte.NewArgument().
		WithNodeCnt(len(node.SourceStep) - 1).
		WithDistinct(node.RecursiveUnionDistinct)
	mergecteArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(mergecteArg)
	c.anal.isFirst = false

	mergeOp2 := merge.NewArgument()
	mergeOp2.WithPartial(1, int32(len(receivers)))
	mergecteArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
	mergecteArg.AppendChild(mergeOp2)
	c.anal.isFirst = false
	c.hasMergeOp = true

	return []*Scope{rs}, nil
}

func (c *Compile) compileRecursiveScan(node *plan.Node, curNodeIdx int32) ([]*Scope, error) {
	receivers := make([]*process.WaitRegister, len(node.SourceStep))
	for i, step := range node.SourceStep {
		receivers[i] = c.getNodeReg(step, curNodeIdx)
		if receivers[i] == nil {
			return nil, moerr.NewInternalError(c.proc.Ctx, "no data sender for sinkScan node")
		}
	}
	rs := c.newEmptyMergeScope()
	rs.Proc = c.proc.NewNoContextChildProc(len(receivers))
	rs.Proc.Reg.MergeReceivers = receivers

	mergeOp := merge.NewArgument()
	c.hasMergeOp = true
	rs.setRootOperator(mergeOp)
	currentFirstFlag := c.anal.isFirst
	mergeRecursiveArg := mergerecursive.NewArgument()
	mergeRecursiveArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(mergeRecursiveArg)
	c.anal.isFirst = false
	return []*Scope{rs}, nil
}

func (c *Compile) compileSinkScanNode(node *plan.Node, curNodeIdx int32) ([]*Scope, error) {
	receivers := make([]*process.WaitRegister, len(node.SourceStep))
	for i, step := range node.SourceStep {
		receivers[i] = c.getNodeReg(step, curNodeIdx)
		if receivers[i] == nil {
			return nil, moerr.NewInternalError(c.proc.Ctx, "no data sender for sinkScan node")
		}
	}
	rs := c.newEmptyMergeScope()
	rs.Proc = c.proc.NewNoContextChildProc(1)

	currentFirstFlag := c.anal.isFirst
	mergeArg := merge.NewArgument().WithSinkScan(true)
	if len(node.SourceStep) == 1 {
		step := node.SourceStep[0]
		if source := c.getMaterializedSource(step); source != nil {
			mergeArg.MaterializedSource = source
			mergeArg.MaterializedReaderID = c.materializedReaderIDs[[2]int32{step, curNodeIdx}]
		}
	}
	c.hasMergeOp = true
	mergeArg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(mergeArg)
	c.anal.isFirst = false

	rs.Proc.Reg.MergeReceivers = receivers
	return []*Scope{rs}, nil
}

func (c *Compile) compileSinkNode(node *plan.Node, ss []*Scope, step int32) ([]*Scope, error) {
	receivers := c.getStepRegs(step)
	if len(receivers) == 0 {
		return nil, moerr.NewInternalError(c.proc.Ctx, "no data receiver for sink node")
	}

	materializedSource := c.getMaterializedSource(step)
	var rs *Scope
	if materializedSource != nil || node.UpdateCountCtx != nil || len(node.RuntimeFilterBuildList) != 0 {
		// Materialized sources, count callbacks and runtime filters are local. Terminate
		// their producer on the coordinator, grouping same-CN shuffle buckets so
		// every remote producer scope remains independently executable.
		ss = c.groupShuffleBucketsByCNIfNeeded(ss)
		rs = c.newMergeScope(ss)
	} else if c.IsSingleScope(ss) {
		rs = ss[0]
	} else {
		rs = c.newMergeScope(ss)
	}
	if node.UpdateCountCtx != nil {
		if node.RecursiveSink || node.RecursiveCte {
			return nil, moerr.NewInternalErrorNoCtx("recursive repeated UPDATE count source")
		}
		count := &updateunique.Count{Column: int(node.UpdateCountCtx.Column), Publish: c.addAffectedRows}
		count.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
		rs.setRootOperator(count)
		c.anal.isFirst = false
	}

	currentFirstFlag := c.anal.isFirst
	dispatchLocal := constructDispatchLocal(true, true, node.RecursiveSink, node.RecursiveCte, receivers)
	dispatchLocal.MaterializedSource = materializedSource
	dispatchLocal.KeyFilterSpecs = node.RuntimeFilterBuildList
	dispatchLocal.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
	rs.setRootOperator(dispatchLocal)
	c.anal.isFirst = false

	ss = []*Scope{rs}
	return ss, nil
}

// DeleteMergeScope need to assure this:
// one block can be only deleted by one and the same
// CN, so we need to transfer the rows from the
// the same block to one and the same CN to perform
// the deletion operators.
func (c *Compile) newDeleteMergeScope(arg *deletion.Deletion, ss []*Scope, node *plan.Node) *Scope {
	for i := 0; i < len(ss); i++ {
		if ss[i].NodeInfo.Mcpu > 1 { // merge here to avoid bugs, delete this in the future
			ss[i] = c.newMergeScope([]*Scope{ss[i]})
		}
	}

	rs := make([]*Scope, len(ss))
	for i := 0; i < len(ss); i++ {
		rs[i] = newScope(Remote)
		rs[i].NodeInfo = scopeNodeWithMcpu(ss[i].NodeInfo, 1)
		rs[i].PreScopes = append(rs[i].PreScopes, ss[i])
		rs[i].Proc = c.proc.NewNoContextChildProc(len(ss))
		mergeOp := merge.NewArgument()
		mergeOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
		rs[i].setRootOperator(mergeOp)
	}
	c.hasMergeOp = true

	for i := 0; i < len(ss); i++ {
		dispatchArg := constructDispatch(i, rs, ss[i], node, false)
		dispatchArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
		ss[i].setRootOperator(dispatchArg)
		ss[i].IsEnd = true
	}

	for i := range rs {
		// use distributed delete
		arg.RemoteDelete = true
		// maybe just copy only once?
		arg.SegmentMap = colexec.MustGetServer(c.proc.GetService()).GetCnSegmentMap()
		arg.IBucket = uint32(i)
		arg.Nbucket = uint32(len(rs))
		rs[i].setRootOperator(dupOperator(arg, 0, len(rs)))
	}
	return c.newMergeScope(rs)
}

func (c *Compile) newEmptyMergeScope() *Scope {
	return newEmptyMergeScopeOnNode(toEngineNode(c.currentCNWorker()))
}

func newEmptyMergeScopeOnNode(node engine.Node) *Scope {
	rs := newScope(Merge)
	rs.NodeInfo = scopeNodeWithMcpu(node, 1)
	return rs
}

func (c *Compile) newMergeScope(ss []*Scope) *Scope {
	return c.newMergeScopeOnNode(ss, toEngineNode(c.currentCNWorker()))
}

func (c *Compile) newMergeScopeOnNode(ss []*Scope, node engine.Node) *Scope {
	rs := newEmptyMergeScopeOnNode(node)
	ss = c.groupRemoteRunDependenciesByCNIfNeeded(ss, rs.NodeInfo)
	rs.PreScopes = ss

	rs.Proc = c.proc.NewNoContextChildProc(0)
	if len(ss) > 0 {
		rs.Proc.Reg.MergeReceivers = make([]*process.WaitRegister, len(ss))
		rs.Proc.Base.LoadTag = ss[0].Proc.Base.LoadTag
	}

	// waring: `Merge` operator` is not used as an input/output analyze,
	// and `Merge` operator cannot play the role of IsFirst/IsLast
	mergeOp := merge.NewArgument()
	c.hasMergeOp = true
	mergeOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
	rs.setRootOperator(mergeOp)

	j := 0
	for i := range ss {
		nilBatchCnt := 1
		if sameExecutionNode(rs.NodeInfo, ss[i].NodeInfo) {
			nilBatchCnt = ss[i].NodeInfo.Mcpu
		}
		rs.Proc.Reg.MergeReceivers[j] = process.NewPipelineEdge(mergeReceiverChannelBufferSize(ss[i]), nilBatchCnt)
		// waring: `connector` operator is not used as an input/output analyze,
		// and `connector` operator cannot play the role of IsFirst/IsLast
		connArg := connector.NewArgument().WithReg(rs.Proc.Reg.MergeReceivers[j])
		connArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
		ss[i].setRootOperator(connArg)
		j++
	}
	return rs
}

// newScopeListOnSingleWorkerStage builds a single-worker stage. If query
// placement already collapsed to one worker, inherit that worker; otherwise
// keep the legacy current-CN coordinator for multi-CN stages.
//
// waing: newScopeListOnSingleWorkerStage result is only used to build Scope and add one merge operator.
// If other operators are added, please let @qingxinhome know
func (c *Compile) newScopeListOnSingleWorkerStage(childrenCount int, mcpu int) []*Scope {
	node := c.singleWorkerStageNode()
	ss := c.newScopeListWithNode(mcpu, childrenCount, node)
	return ss
}

func (c *Compile) singleWorkerStageNode() engine.Node {
	queryWorkers := c.scheduledQueryWorkers()
	decision := schedule.DecideSingleWorkerStagePlacement(schedule.StageRequest{
		QueryWorkers: queryWorkers,
		CurrentCN:    c.currentCNWorker(),
	})
	c.schedulingTrace.RecordSingleWorkerStage(c.schedulingAttempt, queryWorkers, decision)
	return c.materializeScheduledWorker(decision.Worker)
}

func (c *Compile) queryWorkerStageNodes() engine.Nodes {
	queryWorkers := c.scheduledQueryWorkers()
	decision := schedule.DecideQueryWorkerStagePlacement(schedule.StageRequest{
		QueryWorkers: queryWorkers,
		CurrentCN:    c.currentCNWorker(),
	})
	c.schedulingTrace.RecordStage(
		c.schedulingAttempt,
		schedule.StageKindQueryWorkerSet,
		queryWorkers,
		decision,
	)
	return c.materializeScheduledWorkers(decision.Workers)
}

// shuffleJoinStageNodes keeps the SINK_SCAN producer on its owning CN while
// allowing the shuffle receivers to use every query worker. SINK_SCAN consumes
// an in-process PipelineEdge created for another query step, so its scope cannot
// be serialized to a remote CN. Including its owning CN in the receiver set lets
// attachShuffleDispatchSource keep that scope local; the following dispatch can
// still send buckets to hashbuild receivers on the other query workers.
func (c *Compile) shuffleJoinStageNodes(probeScopes, buildScopes []*Scope) (engine.Nodes, bool) {
	stageNode, hasSinkScan := sinkScanDependencyNode(probeScopes, buildScopes)
	if !hasSinkScan {
		return c.queryWorkerStageNodes(), false
	}
	if stageNode.Addr == "" {
		stageNode = c.materializeScheduledWorker(c.currentCNWorker())
	}
	stageNodes := c.queryWorkerStageNodes()
	for _, node := range stageNodes {
		if sameExecutionNode(node, stageNode) {
			return stageNodes, true
		}
	}
	return append(stageNodes, scopeNodeWithMcpu(stageNode, 1)), true
}

func sinkScanDependencyNode(scopeLists ...[]*Scope) (engine.Node, bool) {
	visitedScopes := make(map[*Scope]bool)
	visitedOps := make(map[vm.Operator]bool)
	for _, scopes := range scopeLists {
		for _, s := range scopes {
			if node, ok := scopeTreeSinkScanNode(s, visitedScopes, visitedOps); ok {
				return node, true
			}
		}
	}
	return engine.Node{}, false
}

func scopeTreeSinkScanNode(s *Scope, visitedScopes map[*Scope]bool, visitedOps map[vm.Operator]bool) (engine.Node, bool) {
	if s == nil || visitedScopes[s] {
		return engine.Node{}, false
	}
	visitedScopes[s] = true
	if operatorTreeContainsSinkScan(s.RootOp, visitedOps) {
		return s.NodeInfo, true
	}
	for _, pre := range s.PreScopes {
		if node, ok := scopeTreeSinkScanNode(pre, visitedScopes, visitedOps); ok {
			return node, true
		}
	}
	return engine.Node{}, false
}

// operatorTreeContainsSinkScan reports whether the operator tree contains a
// CN-pinned local source: a SINK_SCAN merge (consumes an in-process
// PipelineEdge) or an ESQL/SQL foreign external scan (its connection cache
// lives only on the interactive session's CN). Either one must keep its
// owning CN inside the shuffle receiver stage set, or no receiver tree would
// ever start the scope and every shuffle receiver would wait forever.
func operatorTreeContainsSinkScan(op vm.Operator, visited map[vm.Operator]bool) bool {
	if op == nil || visited[op] {
		return false
	}
	visited[op] = true
	if mergeOp, ok := op.(*merge.Merge); ok && mergeOp.SinkScan {
		return true
	}
	if ext, ok := op.(*external.External); ok && ext.Es != nil &&
		(ext.Es.ForeignScan != nil || ext.Es.KafkaScan != nil) {
		return true
	}
	base := op.GetOperatorBase()
	for i := 0; i < base.NumChildren(); i++ {
		if operatorTreeContainsSinkScan(base.GetChildren(i), visited) {
			return true
		}
	}
	return false
}

func scopeNodeWithMcpu(node engine.Node, mcpu int) engine.Node {
	return engine.Node{
		Id:        node.Id,
		Addr:      node.Addr,
		Mcpu:      normalizeMcpu(mcpu),
		WorkState: node.WorkState,
	}
}

// all scopes in ss are on the same CN
func (c *Compile) newMergeScopeByCN(ss []*Scope, nodeinfo engine.Node) *Scope {
	rs := newScope(Remote)
	rs.NodeInfo = scopeNodeWithMcpu(nodeinfo, 1) // merge scope is single parallel by default
	rs.PreScopes = ss
	rs.Proc = c.proc.NewNoContextChildProc(1)
	nilBatchCnt := 0
	for i := range ss {
		nilBatchCnt += ss[i].NodeInfo.Mcpu
	}
	rs.Proc.Reg.MergeReceivers[0].ResetForReuse(len(ss), nilBatchCnt)

	// waring: `Merge` operator` is not used as an input/output analyze,
	// and `Merge` operator cannot play the role of IsFirst/IsLast
	mergeOp := merge.NewArgument()
	c.hasMergeOp = true
	mergeOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
	rs.setRootOperator(mergeOp)
	for i := range ss {
		// waring: `connector` operator is not used as an input/output analyze,
		// and `connector` operator cannot play the role of IsFirst/IsLast
		connArg := connector.NewArgument().WithReg(rs.Proc.Reg.MergeReceivers[0])
		connArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
		ss[i].setRootOperator(connArg)
		ss[i].IsEnd = true
	}
	return rs
}

// waing: newScopeListWithNode only used to build Scope with cpuNum and add one merge operator.
// If other operators are added, please let @qingxinhome know
func (c *Compile) newScopeListWithNode(mcpu, childrenCount int, node engine.Node) []*Scope {
	ss := make([]*Scope, mcpu)
	for i := range ss {
		ss[i] = newScope(Remote)
		ss[i].Magic = Remote
		ss[i].NodeInfo = scopeNodeWithMcpu(node, 1) // ss is already the mcpu length so we don't need to parallel it
		ss[i].Proc = c.proc.NewNoContextChildProc(childrenCount)

		// The merge operator does not act as First/Last, It needs to handle its analyze status
		mergeOp := merge.NewArgument()
		mergeOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
		ss[i].setRootOperator(mergeOp)
	}
	c.hasMergeOp = true
	//c.anal.isFirst = false
	return ss
}

func (c *Compile) gatherSetMembershipInputs(owner *Scope, left, right []*Scope) {
	for i, input := range [2][]*Scope{left, right} {
		feeder := c.newMergeScope(c.mergeShuffleScopesIfNeeded(input, false))
		send := constructBroadcastDispatch(i, []*Scope{owner}, feeder)
		send.SetAnalyzeControl(c.anal.curNodeIdx, false)
		feeder.setRootOperator(send)
		feeder.IsEnd = true
		owner.PreScopes = append(owner.PreScopes, feeder)
	}
}

func (c *Compile) mergeShuffleScopesIfNeeded(ss []*Scope, force bool) []*Scope {
	stageNodes := c.shuffleStageNodes(ss)
	if len(stageNodes) == 1 && !force {
		return ss
	}
	if len(ss) <= len(stageNodes) {
		return ss
	}
	for i := range ss {
		if ss[i].NodeInfo.Mcpu != 1 {
			return ss
		}
	}
	rs := c.mergeScopesByStageNodes(ss, stageNodes)
	for i := range rs {
		for _, rr := range rs[i].Proc.Reg.MergeReceivers {
			rr.ResetForReuse(shuffleChannelBufferSize, rr.NilBatchCnt)
		}
	}
	return rs
}

// groupRemoteRunDependenciesByCNIfNeeded preserves the ownership boundary of
// in-process dispatch and connector receivers when a local merge makes its
// inputs separate RemoteRun units. A scope that targets a receiver owned by a
// sibling scope cannot execute remotely on its own; wrapping all inputs from
// the same CN in one merge scope keeps those dependencies in one serialized
// tree. Only a non-local invalid input triggers regrouping; once triggered, the
// whole input stage is grouped consistently by CN. Independent input stages
// retain the direct fast path.
func (c *Compile) groupRemoteRunDependenciesByCNIfNeeded(
	ss []*Scope,
	mergeNode engine.Node,
) []*Scope {
	stageNodes := shuffleBucketStageNodes(ss)
	if len(ss) <= len(stageNodes) {
		return ss
	}

	for _, scope := range ss {
		if !sameExecutionNode(scope.NodeInfo, mergeNode) &&
			findPipelineExternalLocalReceiver(scope) != nil {
			return c.mergeScopesByStageNodes(ss, stageNodes)
		}
	}
	return ss
}

// shuffleBucketsNeedPerCNGrouping reports whether a dispatch in one top-level
// bucket tree targets a local receiver owned only by a sibling bucket tree on
// the same CN. Such a tree is not independently executable by RemoteRun and
// must travel together with the sibling that owns the receiver.
//
// Do not use RemoteRegs as a proxy for this dependency. A shuffle source on a
// remote CN can have only LocalRegs and still depend on sibling dop buckets.
func shuffleBucketsNeedPerCNGrouping(ss []*Scope) bool {
	receiverOwners := make(map[*process.WaitRegister]map[int]struct{})
	for ownerIdx, root := range ss {
		walkScopeTree(root, func(scope *Scope) bool {
			if scope.Proc == nil {
				return false
			}
			for _, reg := range scope.Proc.Reg.MergeReceivers {
				if reg == nil {
					continue
				}
				owners := receiverOwners[reg]
				if owners == nil {
					owners = make(map[int]struct{})
					receiverOwners[reg] = owners
				}
				owners[ownerIdx] = struct{}{}
			}
			return false
		})
	}

	for sourceIdx, root := range ss {
		if walkScopeTree(root, func(scope *Scope) bool {
			d, ok := scope.RootOp.(*dispatch.Dispatch)
			if !ok {
				return false
			}
			for _, reg := range d.LocalRegs {
				if reg == nil {
					continue
				}
				owners := receiverOwners[reg]
				if _, ownedBySourceTree := owners[sourceIdx]; ownedBySourceTree {
					continue
				}
				for ownerIdx := range owners {
					if sameExecutionNode(ss[sourceIdx].NodeInfo, ss[ownerIdx].NodeInfo) {
						return true
					}
				}
			}
			return false
		}) {
			return true
		}
	}
	return false
}

func walkScopeTree(root *Scope, visit func(*Scope) bool) bool {
	toVisit := []*Scope{root}
	visited := make(map[*Scope]struct{})
	for len(toVisit) > 0 {
		last := len(toVisit) - 1
		scope := toVisit[last]
		toVisit = toVisit[:last]
		if scope == nil {
			continue
		}
		if _, ok := visited[scope]; ok {
			continue
		}
		visited[scope] = struct{}{}
		if visit(scope) {
			return true
		}
		toVisit = append(toVisit, scope.PreScopes...)
	}
	return false
}

// groupShuffleBucketsByCNIfNeeded groups the same-CN shuffle buckets (together with the
// shuffle dispatch nested under them) into one per-CN send unit, so a cross-CN shuffle
// dispatch always travels in the same pipeline tree as all of its dop local buckets.
//
// Background (issue #24919): newShuffleJoinScopeList leaves a CN's dop join buckets in
// separate RemoteRun trees while the shuffle dispatch only attaches to the first bucket.
// When a consumer sends each bucket individually, RemoteRun ->
// checkPipelineStandaloneExecutableAtRemote sees the dispatch.LocalRegs pointing to the
// sibling out-of-tree buckets, so the tree is not independently executable and must fail
// before remote start. Historically RemoteRun silently moved that tree to the coordinator;
// the dispatch then ran on the wrong CN, was mispaired with the cross-CN receiver's FromAddr,
// and the remote receiver/merge could wait forever. Regrouping by CN keeps all of a CN's
// buckets in one tree, so the whole group executes at the intended remote CN.
//
// It is a no-op unless a dispatch has an out-of-tree local receiver dependency
// that grouping by CN can close, so unrelated insert scopes are unaffected.
//
// Operator-chain note: callers attach their own root operator to each bucket first (e.g.
// the insert / multiUpdate operator). mergeScopesByCN (via newMergeScopeByCN ->
// doSetRootOperator) appends a connector *on top of* that existing root using AppendChild
// semantics, so the caller's operator is preserved as the connector's child, not replaced.
func (c *Compile) groupShuffleBucketsByCNIfNeeded(ss []*Scope) []*Scope {
	stageNodes := shuffleBucketStageNodes(ss)
	if len(stageNodes) <= 1 || len(ss) <= len(stageNodes) {
		return ss
	}
	if !shuffleBucketsNeedPerCNGrouping(ss) {
		return ss
	}
	return c.mergeScopesByStageNodes(ss, stageNodes)
}

// shuffleBucketStageNodes derives the grouping boundary from the receiver
// scopes themselves. The receiver set may include a local SINK_SCAN owner that
// is intentionally absent from the scheduled query-worker set.
func shuffleBucketStageNodes(ss []*Scope) engine.Nodes {
	stageNodes := make(engine.Nodes, 0, len(ss))
	for _, scope := range ss {
		found := false
		for _, node := range stageNodes {
			if sameExecutionNode(node, scope.NodeInfo) {
				found = true
				break
			}
		}
		if !found {
			stageNodes = append(stageNodes, scope.NodeInfo)
		}
	}
	return stageNodes
}

func (c *Compile) mergeScopesByStageNodes(ss []*Scope, stageNodes engine.Nodes) []*Scope {
	rs := make([]*Scope, 0, len(stageNodes))
	for i := range stageNodes {
		cn := stageNodes[i]
		currentSS := make([]*Scope, 0, cn.Mcpu)
		for j := range ss {
			if sameExecutionNode(ss[j].NodeInfo, cn) {
				currentSS = append(currentSS, ss[j])
			}
		}
		if len(currentSS) > 0 {
			mergeScope := c.newMergeScopeByCN(currentSS, cn)
			rs = append(rs, mergeScope)
		}
	}

	return rs
}

func (c *Compile) newShuffleJoinScopeList(
	probeScopes, buildScopes []*Scope,
	node *plan.Node,
) []*Scope {
	return c.newShuffleJoinScopeListAt(
		probeScopes, buildScopes, node, c.shuffleStageNodes(probeScopes), false)
}

func (c *Compile) newShuffleJoinScopeListAt(
	probeScopes, buildScopes []*Scope,
	node *plan.Node,
	cnlist engine.Nodes,
	attachRemoteSources bool,
) []*Scope {
	if len(cnlist) == 0 {
		cnlist = c.shuffleStageNodes(probeScopes)
	}
	if len(cnlist) <= 1 {
		node.Stats.HashmapStats.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Simple
	}

	dop := int(node.Stats.Dop)
	bucketNum := len(cnlist) * dop
	reuse := node.Stats.HashmapStats.ShuffleMethod == plan.ShuffleMethod_Reuse &&
		canReuseDistributedShuffleJoin(probeScopes, cnlist, dop)
	// Multi-CN DEDUP normalizes the probe scopes below by merging them, so the
	// per-bucket layout cannot be reused by the distributed join.
	if node.JoinType == plan.Node_DEDUP && len(cnlist) > 1 {
		reuse = false
	}
	if !reuse {
		probeScopes = c.mergeShuffleScopesIfNeeded(probeScopes, true)
	}
	buildScopes = c.mergeShuffleScopesIfNeeded(buildScopes, true)
	if node.JoinType == plan.Node_DEDUP && len(cnlist) > 1 {
		//merge build side to avoid bugs
		if !c.IsSingleScope(probeScopes) {
			probeScopes = []*Scope{c.newMergeScope(probeScopes)}
		}
		if !c.IsSingleScope(buildScopes) {
			buildScopes = []*Scope{c.newMergeScope(buildScopes)}
		}
	}

	shuffleProbes := make([]*Scope, 0, bucketNum)
	shuffleBuilds := make([]*Scope, 0, bucketNum)

	lenLeft := len(probeScopes)
	lenRight := len(buildScopes)

	if !reuse {
		for _, cn := range cnlist {
			probes := make([]*Scope, dop)
			builds := make([]*Scope, dop)
			for i := range probes {
				probes[i] = newScope(Remote)
				probes[i].NodeInfo = scopeNodeWithMcpu(cn, 1)
				probes[i].Proc = c.proc.NewNoContextChildProc(lenLeft)

				builds[i] = newScope(Remote)
				builds[i].NodeInfo = probes[i].NodeInfo
				builds[i].Proc = c.proc.NewNoContextChildProc(lenRight)

				probes[i].PreScopes = []*Scope{builds[i]}
				for _, rr := range probes[i].Proc.Reg.MergeReceivers {
					rr.ResetForReuse(shuffleChannelBufferSize, rr.NilBatchCnt)
				}
				for _, rr := range builds[i].Proc.Reg.MergeReceivers {
					rr.ResetForReuse(shuffleChannelBufferSize, rr.NilBatchCnt)
				}
			}
			shuffleProbes = append(shuffleProbes, probes...)
			shuffleBuilds = append(shuffleBuilds, builds...)
		}
	} else {
		shuffleProbes = probeScopes
		for i := range shuffleProbes {
			buildscope := newScope(Remote)
			buildscope.NodeInfo = shuffleProbes[i].NodeInfo
			buildscope.Proc = c.proc.NewNoContextChildProc(lenRight)
			for _, rr := range buildscope.Proc.Reg.MergeReceivers {
				rr.ResetForReuse(shuffleChannelBufferSize, rr.NilBatchCnt)
			}
			shuffleBuilds = append(shuffleBuilds, buildscope)
			prescopes := shuffleProbes[i].PreScopes
			shuffleProbes[i].PreScopes = []*Scope{buildscope}
			shuffleProbes[i].PreScopes = append(shuffleProbes[i].PreScopes, prescopes...) //make sure build scope is in prescope[0]
		}
	}

	currentFirstFlag := c.anal.isFirst
	if !reuse {
		for i := range probeScopes {
			shuffleProbeOp := constructShuffleOperatorForJoin(int32(bucketNum), node, true)
			shuffleProbeOp.DrainAllBuckets = true
			//shuffleProbeOp.SetIdx(c.anal.curNodeIdx)
			shuffleProbeOp.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
			probeScopes[i].setRootOperator(shuffleProbeOp)

			if len(cnlist) > 1 && probeScopes[i].NodeInfo.Mcpu > 1 { // merge here to avoid bugs, delete this in the future
				probeScopes[i] = c.newMergeScopeByCN([]*Scope{probeScopes[i]}, probeScopes[i].NodeInfo)
			}

			dispatchArg := constructDispatch(i, shuffleProbes, probeScopes[i], node, true)
			dispatchArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
			probeScopes[i].setRootOperator(dispatchArg)
			probeScopes[i].IsEnd = true

			attachShuffleDispatchSource(shuffleProbes, probeScopes[i], attachRemoteSources)
		}
	}

	c.anal.isFirst = currentFirstFlag
	for i := range buildScopes {
		shuffleBuildOp := constructShuffleOperatorForJoin(int32(bucketNum), node, false)
		shuffleBuildOp.DrainAllBuckets = true
		//shuffleBuildOp.SetIdx(c.anal.curNodeIdx)
		shuffleBuildOp.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		buildScopes[i].setRootOperator(shuffleBuildOp)

		if len(cnlist) > 1 && buildScopes[i].NodeInfo.Mcpu > 1 { // merge here to avoid bugs, delete this in the future
			buildScopes[i] = c.newMergeScopeByCN([]*Scope{buildScopes[i]}, buildScopes[i].NodeInfo)
		}

		dispatchArg := constructDispatch(i, shuffleBuilds, buildScopes[i], node, false)
		dispatchArg.SetAnalyzeControl(c.anal.curNodeIdx, false)
		buildScopes[i].setRootOperator(dispatchArg)
		buildScopes[i].IsEnd = true

		attachShuffleDispatchSource(shuffleBuilds, buildScopes[i], attachRemoteSources)
	}
	c.anal.isFirst = false
	c.hasMergeOp = true
	if !reuse {
		for i := range shuffleProbes {
			mergeOp := merge.NewArgument()
			mergeOp.SetAnalyzeControl(c.anal.curNodeIdx, false)
			shuffleProbes[i].setRootOperator(mergeOp)
		}
	}

	return shuffleProbes
}

// attachShuffleDispatchSource prefers a receiver bucket on the source CN. A
// coordinator-local shuffle (used for SINK_SCAN dependencies) has no receiver
// bucket on remote scan CNs, so attach those remote dispatch sources to the
// first receiver tree to ensure RemoteRun still starts them.
func attachShuffleDispatchSource(receivers []*Scope, source *Scope, allowFallback bool) {
	if len(receivers) == 0 || source == nil {
		return
	}
	for _, receiver := range receivers {
		if sameExecutionNode(receiver.NodeInfo, source.NodeInfo) {
			receiver.PreScopes = append(receiver.PreScopes, source)
			return
		}
	}
	if allowFallback {
		receivers[0].PreScopes = append(receivers[0].PreScopes, source)
	}
}

func collectTombstones(
	c *Compile,
	node *plan.Node,
	rel engine.Relation,
	relationCtx context.Context,
	policy engine.TombstoneCollectPolicy,
) (engine.Tombstoner, error) {
	if checkedPublishedScan(node) {
		// The checked handle already owns the effective snapshot. Reuse its
		// context rather than initializing the shared historical clone slot.
		return rel.CollectTombstones(relationCtx, c.TxnOffset, policy)
	}
	var err error
	//var relData engine.RelData
	var tombstone engine.Tombstoner

	//-----------------------------------------------------------------------------------------------------
	ctx := c.proc.GetTopContext()
	if node.ScanSnapshot != nil && node.ScanSnapshot.TS != nil {
		zeroTS := timestamp.Timestamp{LogicalTime: 0, PhysicalTime: 0}
		snapTS := c.proc.GetTxnOperator().Txn().SnapshotTS
		if !node.ScanSnapshot.TS.Equal(zeroTS) && node.ScanSnapshot.TS.Less(snapTS) {
			if c.proc.GetCloneTxnOperator() == nil {
				txnOp := c.proc.GetTxnOperator().CloneSnapshotOp(*node.ScanSnapshot.TS)
				c.proc.SetCloneTxnOperator(txnOp)
			}

			if node.ScanSnapshot.Tenant != nil {
				ctx = context.WithValue(ctx, defines.TenantIDKey{}, node.ScanSnapshot.Tenant.TenantID)
			}
		}
	}
	//-----------------------------------------------------------------------------------------------------

	if util.TableIsClusterTable(node.TableDef.GetTableType()) {
		ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	}
	if node.ObjRef.PubInfo != nil {
		ctx = defines.AttachAccountId(ctx, uint32(node.ObjRef.PubInfo.GetTenantId()))
	}
	if util.TableIsLoggingTable(node.ObjRef.SchemaName, node.ObjRef.ObjName) {
		ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	}
	logCatalogSnapshotScan("compile.collect-tombstones", node, ctx, c.proc.GetCloneTxnOperator())

	tombstone, err = rel.CollectTombstones(ctx, c.TxnOffset, policy)
	if err != nil {
		return nil, err
	}

	return tombstone, nil
}

func logCatalogSnapshotScan(tag string, node *plan.Node, ctx context.Context, txnOp client.TxnOperator) {
	if node == nil || node.ObjRef == nil {
		return
	}
	if !strings.EqualFold(node.ObjRef.SchemaName, catalog.MO_CATALOG) ||
		!strings.EqualFold(node.ObjRef.ObjName, catalog.MO_DATABASE) {
		return
	}

	fields := []zap.Field{
		zap.String("schema", node.ObjRef.SchemaName),
		zap.String("table", node.ObjRef.ObjName),
	}
	if txnOp != nil {
		fields = append(fields,
			zap.String("txn-snapshot-ts", types.TimestampToTS(txnOp.Txn().SnapshotTS).ToString()),
			zap.String("txn", txnOp.Txn().DebugString()),
		)
	}
	if node.ScanSnapshot != nil && node.ScanSnapshot.TS != nil {
		fields = append(fields, zap.String("scan-snapshot-ts", types.TimestampToTS(*node.ScanSnapshot.TS).ToString()))
		if node.ScanSnapshot.Tenant != nil {
			fields = append(fields, zap.Uint32("scan-tenant-id", node.ScanSnapshot.Tenant.TenantID))
		}
	}
	if accountID, err := defines.GetAccountId(ctx); err == nil {
		fields = append(fields, zap.Uint32("ctx-account-id", accountID))
	} else {
		fields = append(fields, zap.String("ctx-account-id", "missing"))
	}
	logutil.Info(tag, fields...)
}

func (c *Compile) expandRanges(
	node *plan.Node, rel engine.Relation, db engine.Database, ctx context.Context,
	blockFilterList []*plan.Expr, policy engine.DataCollectPolicy, rsp *engine.RangesShuffleParam) (engine.RelData, error) {

	preAllocBlocks := 2
	if policy&engine.Policy_CollectCommittedPersistedData != 0 {
		if !c.IsTpQuery() {
			if len(blockFilterList) > 0 {
				preAllocBlocks = 64
			} else {
				preAllocBlocks = int(node.Stats.BlockNum)
				if rsp != nil {
					preAllocBlocks = preAllocBlocks / int(rsp.CNCNT)
				}
			}
		}
	}

	counterSet := new(perfcounter.CounterSet)
	newCtx := perfcounter.AttachS3RequestKey(ctx, counterSet)
	rangesParam := engine.RangesParam{
		BlockFilters:       blockFilterList,
		PreAllocBlocks:     preAllocBlocks,
		TxnOffset:          c.TxnOffset,
		Policy:             policy,
		Rsp:                rsp,
		DontSupportRelData: false,
	}
	relData, err := rel.Ranges(newCtx, rangesParam)
	if err != nil {
		return nil, err
	}

	stats := statistic.StatsInfoFromContext(ctx)
	stats.AddScopePrepareS3Request(statistic.S3Request{
		List:      counterSet.FileService.S3.List.Load(),
		Head:      counterSet.FileService.S3.Head.Load(),
		Put:       counterSet.FileService.S3.Put.Load(),
		Get:       counterSet.FileService.S3.Get.Load(),
		Delete:    counterSet.FileService.S3.Delete.Load(),
		DeleteMul: counterSet.FileService.S3.DeleteMulti.Load(),
	})

	return relData, nil
}

func (c *Compile) handleDbRelContext(node *plan.Node, onRemoteCN bool) (engine.Relation, engine.Database, context.Context, error) {
	var err error
	var db engine.Database
	var rel engine.Relation
	var txnOp client.TxnOperator

	if onRemoteCN {
		// Workspace may have been created earlier in remote run scenario (e.g., in remoterunServer.go).
		// Only create if it doesn't exist to avoid duplicate creation.
		if c.proc.GetTxnOperator().GetWorkspace() == nil {
			ws := disttae.NewTxnWorkSpace(c.e.(*disttae.Engine), c.proc)
			c.proc.GetTxnOperator().AddWorkspace(ws)
			ws.BindTxnOp(c.proc.GetTxnOperator())
		}
	}

	//------------------------------------------------------------------------------------------------------------------
	ctx := c.proc.GetTopContext()
	if checkedPublishedScan(node) {
		txnOp, ctx, err = c.publishedScanTxn(ctx, node)
		if err != nil {
			return nil, nil, nil, err
		}
		rel, db, _, err = c.openCheckedPublishedSource(ctx, txnOp, node)
		return rel, db, ctx, err
	}
	txnOp = c.proc.GetTxnOperator()
	if node.ScanSnapshot != nil && node.ScanSnapshot.TS != nil {
		if !node.ScanSnapshot.TS.Equal(timestamp.Timestamp{LogicalTime: 0, PhysicalTime: 0}) &&
			node.ScanSnapshot.TS.Less(c.proc.GetTxnOperator().Txn().SnapshotTS) {

			if c.proc.GetCloneTxnOperator() != nil {
				txnOp = c.proc.GetCloneTxnOperator()
			} else {
				txnOp = c.proc.GetTxnOperator().CloneSnapshotOp(*node.ScanSnapshot.TS)
				c.proc.SetCloneTxnOperator(txnOp)
			}

			if node.ScanSnapshot.Tenant != nil {
				ctx = context.WithValue(ctx, defines.TenantIDKey{}, node.ScanSnapshot.Tenant.TenantID)
			}
		}
	}
	//-------------------------------------------------------------------------------------------------------------
	if util.TableIsClusterTable(node.TableDef.GetTableType()) {
		ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	}
	if node.ObjRef.PubInfo != nil {
		ctx = defines.AttachAccountId(ctx, uint32(node.ObjRef.PubInfo.GetTenantId()))
	}
	if util.TableIsLoggingTable(node.ObjRef.SchemaName, node.ObjRef.ObjName) {
		ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	}

	db, err = c.e.Database(ctx, node.ObjRef.SchemaName, txnOp)
	if err != nil {
		return nil, nil, nil, err
	}
	rel, err = db.Relation(ctx, node.TableDef.Name, c.proc)
	if err != nil {
		return nil, nil, nil, err
	}

	return rel, db, ctx, nil
}

func checkAggOptimize(node *plan.Node) ([]any, []types.T, map[int]int) {
	// 持久化 BOOL 上界可能为历史兼容而保守放宽，不能作为精确 MAX。
	// 在任何提前返回或聚合改写前检查完整列表；原始摘要也可能已损坏。
	for _, expr := range node.AggList {
		agg := expr.Expr.(*plan.Expr_F).F
		if agg.Func.ObjName == "max" && node.TableDef != nil {
			if col, ok := agg.Args[0].Expr.(*plan.Expr_Col); ok &&
				node.TableDef.Cols[int(col.Col.ColPos)].Typ.Id == int32(types.T_bool) {
				return nil, nil, nil
			}
		}
	}
	partialResults := make([]any, len(node.AggList))
	partialResultTypes := make([]types.T, len(node.AggList))
	columnMap := make(map[int]int)
	for i := range node.AggList {
		agg := node.AggList[i].Expr.(*plan.Expr_F)
		name := agg.F.Func.ObjName
		args := agg.F.Args[0]
		switch name {
		case "starcount":
			partialResults[i] = int64(0)
			partialResultTypes[i] = types.T_int64
		case "count":
			if (uint64(agg.F.Func.Obj) & function.Distinct) != 0 {
				return nil, nil, nil
			} else {
				partialResults[i] = int64(0)
				partialResultTypes[i] = types.T_int64
			}
			col, ok := args.Expr.(*plan.Expr_Col)
			if !ok {
				if lit := args.GetLit(); lit != nil && !lit.Isnull {
					// Only non-NULL constants contribute once per row.
					agg.F.Func.ObjName = "starcount"
					agg.F.Func.Obj = function.EncodeOverloadID(int32(function.STARCOUNT), 0)
					continue
				}
				return nil, nil, nil
			} else {
				if node.TableDef == nil {
					return nil, nil, nil
				}
				colPos := int(col.Col.ColPos)
				if colPos < 0 || colPos >= len(node.TableDef.Cols) {
					return nil, nil, nil
				}
				// Check if column is NOT NULL
				if node.TableDef.Cols[colPos].Typ.NotNullable {
					// Rewrite COUNT(not_null_col) to STARCOUNT so runtime uses countStarExec
					agg.F.Func.ObjName = "starcount"
					agg.F.Func.Obj = function.EncodeOverloadID(int32(function.STARCOUNT), 0)
				} else {
					columnMap[colPos] = int(node.TableDef.Cols[colPos].Seqnum)
				}
			}
		case "min", "max":
			partialResults[i] = nil
			col, ok := args.Expr.(*plan.Expr_Col)
			if !ok {
				return nil, nil, nil
			}
			if node.TableDef == nil {
				return nil, nil, nil
			}
			columnMap[int(col.Col.ColPos)] = int(node.TableDef.Cols[int(col.Col.ColPos)].Seqnum)
		default:
			return nil, nil, nil
		}
	}
	return partialResults, partialResultTypes, columnMap
}

func (c *Compile) evalAggOptimize(node *plan.Node, blk *objectio.BlockInfo, partialResults []any, partialResultTypes []types.T, columnMap map[int]int) error {
	if len(node.AggList) == 1 && node.AggList[0].Expr.(*plan.Expr_F).F.Func.ObjName == "starcount" {
		partialResults[0] = partialResults[0].(int64) + int64(blk.MetaLocation().Rows())
		return nil
	}
	location := blk.MetaLocation()
	fs, err := fileservice.Get[fileservice.FileService](c.proc.Base.FileService, defines.SharedFileServiceName)
	if err != nil {
		return err
	}
	objMeta, err := objectio.FastLoadObjectMeta(c.proc.Ctx, &location, false, fs)
	if err != nil {
		return err
	}
	blkMeta := objMeta.MustDataMeta().GetBlockMeta(uint32(location.ID()))
	for i := range node.AggList {
		agg := node.AggList[i].Expr.(*plan.Expr_F)
		name := agg.F.Func.ObjName
		if name == "starcount" {
			partialResults[i] = partialResults[i].(int64) + int64(blkMeta.GetRows())
			continue
		}
		col := agg.F.Args[0].Expr.(*plan.Expr_Col)
		seq, ok := columnMap[int(col.Col.ColPos)]
		if !ok || seq >= int(blkMeta.BlockHeader().MetaColumnCount()) {
			return &moerr.Error{}
		}
		meta := blkMeta.ColumnMeta(uint16(seq))
		if name == "count" {
			partialResults[i] = partialResults[i].(int64) + int64(blkMeta.GetRows()) - int64(meta.NullCnt())
			continue
		}
		// An all-NULL block contributes no extremum. An absent zone map
		// alone cannot prove that, so fall back to scanning in that case.
		if meta.NullCnt() == blkMeta.GetRows() {
			continue
		}
		zm := meta.ZoneMap()
		if !zm.IsInited() {
			return &moerr.Error{}
		}
		switch name {
		case "min":
			if zm.GetType().FixedLength() < 0 {
				return &moerr.Error{}
			} else {
				if partialResults[i] == nil {
					partialResults[i] = zm.GetMin()
					partialResultTypes[i] = zm.GetType()
				} else {
					switch zm.GetType() {
					case types.T_bool:
						partialResults[i] = partialResults[i].(bool) && types.DecodeFixed[bool](zm.GetMinBuf())
					case types.T_bit:
						min := types.DecodeFixed[uint64](zm.GetMinBuf())
						if min < partialResults[i].(uint64) {
							partialResults[i] = min
						}
					case types.T_int8:
						min := types.DecodeFixed[int8](zm.GetMinBuf())
						if min < partialResults[i].(int8) {
							partialResults[i] = min
						}
					case types.T_int16:
						min := types.DecodeFixed[int16](zm.GetMinBuf())
						if min < partialResults[i].(int16) {
							partialResults[i] = min
						}
					case types.T_int32:
						min := types.DecodeFixed[int32](zm.GetMinBuf())
						if min < partialResults[i].(int32) {
							partialResults[i] = min
						}
					case types.T_int64:
						min := types.DecodeFixed[int64](zm.GetMinBuf())
						if min < partialResults[i].(int64) {
							partialResults[i] = min
						}
					case types.T_uint8:
						min := types.DecodeFixed[uint8](zm.GetMinBuf())
						if min < partialResults[i].(uint8) {
							partialResults[i] = min
						}
					case types.T_uint16:
						min := types.DecodeFixed[uint16](zm.GetMinBuf())
						if min < partialResults[i].(uint16) {
							partialResults[i] = min
						}
					case types.T_uint32:
						min := types.DecodeFixed[uint32](zm.GetMinBuf())
						if min < partialResults[i].(uint32) {
							partialResults[i] = min
						}
					case types.T_uint64:
						min := types.DecodeFixed[uint64](zm.GetMinBuf())
						if min < partialResults[i].(uint64) {
							partialResults[i] = min
						}
					case types.T_float32:
						min := types.DecodeFixed[float32](zm.GetMinBuf())
						if min < partialResults[i].(float32) {
							partialResults[i] = min
						}
					case types.T_float64:
						min := types.DecodeFixed[float64](zm.GetMinBuf())
						if min < partialResults[i].(float64) {
							partialResults[i] = min
						}
					case types.T_date:
						min := types.DecodeFixed[types.Date](zm.GetMinBuf())
						if min < partialResults[i].(types.Date) {
							partialResults[i] = min
						}
					case types.T_time:
						min := types.DecodeFixed[types.Time](zm.GetMinBuf())
						if min < partialResults[i].(types.Time) {
							partialResults[i] = min
						}
					case types.T_datetime:
						min := types.DecodeFixed[types.Datetime](zm.GetMinBuf())
						if min < partialResults[i].(types.Datetime) {
							partialResults[i] = min
						}
					case types.T_timestamp:
						min := types.DecodeFixed[types.Timestamp](zm.GetMinBuf())
						if min < partialResults[i].(types.Timestamp) {
							partialResults[i] = min
						}
					case types.T_enum:
						min := types.DecodeFixed[types.Enum](zm.GetMinBuf())
						if min < partialResults[i].(types.Enum) {
							partialResults[i] = min
						}
					case types.T_decimal64:
						min := types.DecodeFixed[types.Decimal64](zm.GetMinBuf())
						if min.Compare(partialResults[i].(types.Decimal64)) < 0 {
							partialResults[i] = min
						}
					case types.T_decimal128:
						min := types.DecodeFixed[types.Decimal128](zm.GetMinBuf())
						if min.Compare(partialResults[i].(types.Decimal128)) < 0 {
							partialResults[i] = min
						}
					case types.T_uuid:
						min := types.DecodeFixed[types.Uuid](zm.GetMinBuf())
						if min.Lt(partialResults[i].(types.Uuid)) {
							partialResults[i] = min
						}
					case types.T_TS:
						min := types.DecodeFixed[types.TS](zm.GetMinBuf())
						ts := partialResults[i].(types.TS)
						if min.LT(&ts) {
							partialResults[i] = min
						}
					case types.T_Rowid:
						min := types.DecodeFixed[types.Rowid](zm.GetMinBuf())
						v := partialResults[i].(types.Rowid)
						if min.LT(&v) {
							partialResults[i] = min
						}
					case types.T_Blockid:
						min := types.DecodeFixed[types.Blockid](zm.GetMinBuf())
						v := partialResults[i].(types.Blockid)
						if min.LT(&v) {
							partialResults[i] = min
						}
					}
				}
			}
		case "max":
			if zm.GetType().FixedLength() < 0 {
				return &moerr.Error{}
			} else {
				if partialResults[i] == nil {
					partialResults[i] = zm.GetMax()
					partialResultTypes[i] = zm.GetType()
				} else {
					switch zm.GetType() {
					case types.T_bool:
						partialResults[i] = partialResults[i].(bool) || types.DecodeFixed[bool](zm.GetMaxBuf())
					case types.T_bit:
						max := types.DecodeFixed[uint64](zm.GetMaxBuf())
						if max > partialResults[i].(uint64) {
							partialResults[i] = max
						}
					case types.T_int8:
						max := types.DecodeFixed[int8](zm.GetMaxBuf())
						if max > partialResults[i].(int8) {
							partialResults[i] = max
						}
					case types.T_int16:
						max := types.DecodeFixed[int16](zm.GetMaxBuf())
						if max > partialResults[i].(int16) {
							partialResults[i] = max
						}
					case types.T_int32:
						max := types.DecodeFixed[int32](zm.GetMaxBuf())
						if max > partialResults[i].(int32) {
							partialResults[i] = max
						}
					case types.T_int64:
						max := types.DecodeFixed[int64](zm.GetMaxBuf())
						if max > partialResults[i].(int64) {
							partialResults[i] = max
						}
					case types.T_uint8:
						max := types.DecodeFixed[uint8](zm.GetMaxBuf())
						if max > partialResults[i].(uint8) {
							partialResults[i] = max
						}
					case types.T_uint16:
						max := types.DecodeFixed[uint16](zm.GetMaxBuf())
						if max > partialResults[i].(uint16) {
							partialResults[i] = max
						}
					case types.T_uint32:
						max := types.DecodeFixed[uint32](zm.GetMaxBuf())
						if max > partialResults[i].(uint32) {
							partialResults[i] = max
						}
					case types.T_uint64:
						max := types.DecodeFixed[uint64](zm.GetMaxBuf())
						if max > partialResults[i].(uint64) {
							partialResults[i] = max
						}
					case types.T_float32:
						max := types.DecodeFixed[float32](zm.GetMaxBuf())
						if max > partialResults[i].(float32) {
							partialResults[i] = max
						}
					case types.T_float64:
						max := types.DecodeFixed[float64](zm.GetMaxBuf())
						if max > partialResults[i].(float64) {
							partialResults[i] = max
						}
					case types.T_date:
						max := types.DecodeFixed[types.Date](zm.GetMaxBuf())
						if max > partialResults[i].(types.Date) {
							partialResults[i] = max
						}
					case types.T_time:
						max := types.DecodeFixed[types.Time](zm.GetMaxBuf())
						if max > partialResults[i].(types.Time) {
							partialResults[i] = max
						}
					case types.T_datetime:
						max := types.DecodeFixed[types.Datetime](zm.GetMaxBuf())
						if max > partialResults[i].(types.Datetime) {
							partialResults[i] = max
						}
					case types.T_timestamp:
						max := types.DecodeFixed[types.Timestamp](zm.GetMaxBuf())
						if max > partialResults[i].(types.Timestamp) {
							partialResults[i] = max
						}
					case types.T_enum:
						max := types.DecodeFixed[types.Enum](zm.GetMaxBuf())
						if max > partialResults[i].(types.Enum) {
							partialResults[i] = max
						}
					case types.T_decimal64:
						max := types.DecodeFixed[types.Decimal64](zm.GetMaxBuf())
						if max.Compare(partialResults[i].(types.Decimal64)) > 0 {
							partialResults[i] = max
						}
					case types.T_decimal128:
						max := types.DecodeFixed[types.Decimal128](zm.GetMaxBuf())
						if max.Compare(partialResults[i].(types.Decimal128)) > 0 {
							partialResults[i] = max
						}
					case types.T_uuid:
						max := types.DecodeFixed[types.Uuid](zm.GetMaxBuf())
						if max.Gt(partialResults[i].(types.Uuid)) {
							partialResults[i] = max
						}
					case types.T_TS:
						max := types.DecodeFixed[types.TS](zm.GetMaxBuf())
						ts := partialResults[i].(types.TS)
						if max.GT(&ts) {
							partialResults[i] = max
						}
					case types.T_Rowid:
						max := types.DecodeFixed[types.Rowid](zm.GetMaxBuf())
						v := partialResults[i].(types.Rowid)
						if max.GT(&v) {
							partialResults[i] = max
						}
					case types.T_Blockid:
						max := types.DecodeFixed[types.Blockid](zm.GetMaxBuf())
						v := partialResults[i].(types.Blockid)
						if max.GT(&v) {
							partialResults[i] = max
						}
					}
				}
			}
		}
	}
	return nil
}

func dupType(typ *plan.Type) types.Type {
	return types.New(types.T(typ.Id), typ.Width, typ.Scale)
}

func sameExecutionNode(left, right engine.Node) bool {
	if left.Id != "" && right.Id != "" && left.Id == right.Id {
		return true
	}
	if left.Addr == "" || right.Addr == "" {
		if left.Addr != "" || right.Addr != "" {
			return false
		}
		if left.Id != "" && right.Id != "" {
			return left.Id == right.Id
		}
		return true
	}
	return sameExecutionAddr(left.Addr, right.Addr)
}

func sameExecutionAddr(addr string, currentCNAddr string) bool {
	if addr == "" || currentCNAddr == "" {
		return addr == currentCNAddr
	}
	parts1 := strings.Split(addr, ":")
	parts2 := strings.Split(currentCNAddr, ":")
	if len(parts1) != 2 || len(parts2) != 2 {
		return addr == currentCNAddr
	}
	return parts1[0] == parts2[0] && parts1[1] == parts2[1]
}

func (s *Scope) affectedRows() uint64 {
	op := s.RootOp
	affectedRows := uint64(0)

	for op != nil {
		if arg, ok := op.(vm.ModificationArgument); ok {
			if marg, ok := arg.(*mergeblock.MergeBlock); ok {
				return marg.GetAffectedRows()
			}
			affectedRows += arg.GetAffectedRows()
		}
		if op.GetOperatorBase().NumChildren() == 0 {
			op = nil
		} else {
			op = op.GetOperatorBase().GetChildren(0)
		}
	}
	return affectedRows
}

func (c *Compile) runSql(sql string) error {
	return c.runSqlWithAccountId(sql, NoAccountId)
}

func (c *Compile) runSqlWithOptions(
	sql string,
	options executor.StatementOption,
) error {
	return c.runSqlWithAccountIdAndOptions(sql, NoAccountId, options)
}

func (c *Compile) runSqlWithAccountId(sql string, accountId int32) error {
	return c.runSqlWithAccountIdAndOptions(sql, accountId, executor.StatementOption{})
}

func (c *Compile) runSqlWithAccountIdAndOptions(
	sql string,
	accountId int32,
	options executor.StatementOption,
) error {
	if sql == "" {
		return nil
	}
	res, err := c.runSqlWithResultAndOptions(sql, accountId, options)
	if err != nil {
		return err
	}
	res.Close()
	return nil
}

func (c *Compile) runSqlWithResult(sql string, accountId int32) (executor.Result, error) {
	return c.runSqlWithResultAndOptions(sql, accountId, executor.StatementOption{})
}

func (c *Compile) runSqlWithResultAndOptions(
	sql string,
	accountId int32,
	options executor.StatementOption,
) (executor.Result, error) {
	return c.runSqlWithResultAndOptionsInDatabase(sql, accountId, options, c.db)
}

// 数据库选项只属于这一次直接执行，不能通过 context 覆盖后代执行器自己的选库。
func (c *Compile) runSqlWithResultAndOptionsInDatabase(
	sql string,
	accountId int32,
	options executor.StatementOption,
	database string,
) (executor.Result, error) {
	return c.runInternalSQL(sql, accountId, options, database, executor.Options{})
}

func (c *Compile) runInternalSQL(
	sql string,
	accountId int32,
	options executor.StatementOption,
	database string,
	opts executor.Options,
) (executor.Result, error) {
	v, ok := moruntime.ServiceRuntime(c.proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		panic("missing lock service")
	}

	lower := c.getLower()

	if qry, ok := c.pn.Plan.(*plan.Plan_Ddl); ok {
		if qry.Ddl.DdlType == plan.DataDefinition_DROP_DATABASE {
			options = options.WithIgnoreForeignKey()
		}
	}

	exec := v.(executor.SQLExecutor)
	// Internal SQL created synchronously by a user statement runs in a fresh
	// process. Carry the parent session names explicitly so SQL file
	// authorization sees the same authenticated identity after planning. This
	// is independent of accountId, which only selects catalog execution scope.
	var accountName, roleName string
	if c.proc != nil && c.proc.Base != nil {
		parentInfo := c.proc.GetSessionInfo()
		accountName, roleName = parentInfo.Account, parentInfo.Role
	}
	options = options.WithSessionIdentity(accountName, roleName)
	// Propagate the IsFrontend signal from the outer Compile's proc
	// to the sub-execution. Without this, sub-Compiles spawned for
	// internal sub-SQL (e.g. ALTER TABLE COPY's CreateTmpTableSql)
	// default to IsFrontend=false even when the outer caller is
	// user-driven, and any downstream code that gates on
	// ctx.IsFrontend() / proc.Base.IsFrontend silently misfires —
	// most notably CreateAllIndexUpdateTasks, which would otherwise
	// see metadata=nil from BuildIdxcronMetadata and write '' into
	// mo_index_update's JSON column. Mirrors the propagation already
	// in pkg/vectorindex/sqlexec/sqlexec.go.
	opts = opts.
		// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
		// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
		WithDisableIncrStatement().
		WithTxn(c.proc.GetTxnOperator()).
		WithDatabase(database).
		WithTimeZone(c.proc.GetSessionInfo().TimeZone).
		WithLowerCaseTableNames(&lower).
		WithStatementOption(options).
		WithCNLabels(c.proc.GetSessionInfo().CNLabels).
		WithQuerySchedulingIntent(c.proc.GetSessionInfo().QuerySchedulingIntent).
		WithResolveVariableFunc(c.proc.GetResolveVariableFunc()).
		WithFrontend(c.proc.Base.IsFrontend)

	ctx := c.proc.Ctx
	if ctx == nil {
		ctx = c.proc.GetTopContext()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = attachInternalExecutorWarnings(ctx, c.proc.GetWarningDiagnosticBatch())
	// Ensure ParameterUnit is available in ctx for downstream helpers which call config.GetParameterUnit(ctx)
	if ctx.Value(config.ParameterUnitKey) == nil {
		if v, ok := moruntime.ServiceRuntime(c.proc.GetService()).GetGlobalVariables("parameter-unit"); ok {
			if pu, ok2 := v.(*config.ParameterUnit); ok2 && pu != nil {
				ctx = context.WithValue(ctx, config.ParameterUnitKey, pu)
			}
		}
	}
	if accountId >= 0 {
		opts = opts.WithAccountID(uint32(accountId))
	}
	return exec.Exec(ctx, sql, opts)
}

func (c *Compile) fatalLog(retry int, err error) {
	if err == nil {
		return
	}
	fatal := moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) ||
		moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged) ||
		moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) ||
		moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) ||
		moerr.IsMoErrCode(err, moerr.ER_DUP_ENTRY) ||
		moerr.IsMoErrCode(err, moerr.ER_DUP_ENTRY_WITH_KEY_NAME)
	if !fatal {
		return
	}

	if retry == 0 &&
		(moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) ||
			moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged)) {
		return
	}

	txnTrace.GetService(c.proc.GetService()).TxnError(c.proc.GetTxnOperator(), err)

	v, ok := moruntime.ServiceRuntime(c.proc.GetService()).
		GetGlobalVariables(moruntime.EnableCheckInvalidRCErrors)
	if !ok || !v.(bool) {
		return
	}

	c.proc.Fatalf(c.proc.Ctx, "BUG(RC): txn %s retry %d, error %+v\n",
		hex.EncodeToString(c.proc.GetTxnOperator().Txn().ID),
		retry,
		err.Error())
}

func (c *Compile) SetOriginSQL(sql string) {
	c.originSQL = sql
}

// SetResourceAttemptOwnerEligible marks this Compile as the top-level
// statement candidate allowed to publish retry generations. The statement
// resource root enforces that at most one eligible Compile becomes the owner.
func (c *Compile) SetResourceAttemptOwnerEligible() {
	c.resourceAttemptOwnerEligible = true
}

func (c *Compile) SetAlterCopyReplanner(replan func(*Compile, map[string]bool) (*plan.Plan, error)) {
	c.alterCopyReplanner = replan
}

func (c *Compile) SetBuildPlanFunc(buildPlanFunc func(ctx context.Context) (*plan2.Plan, error)) {
	c.buildPlanFunc = buildPlanFunc
}

// detectFkSelfRefer checks if foreign key self refer confirmed
func detectFkSelfRefer(c *Compile, detectSqls []string) error {
	if len(detectSqls) == 0 {
		return nil
	}
	for _, sql := range detectSqls {
		err := runDetectSql(c, sql)
		if err != nil {
			c.debugLogFor19288(err, sql)
			return err
		}
	}

	return nil
}

// runDetectSql runs the fk detecting sql
func runDetectSql(c *Compile, sql string) error {
	res, err := c.runSqlWithResultAndOptions(sql, NoAccountId, executor.StatementOption{}.WithDisableLog())
	if err != nil {
		c.proc.Errorf(c.proc.Ctx, "The sql that caused the fk self refer check failed is %s, and generated background sql is %s", c.sql, sql)
		return err
	}
	defer res.Close()

	if res.Batches != nil {
		vs := res.Batches[0].Vecs
		if vs != nil && vs[0].Length() > 0 {
			yes := vector.GetFixedAtWithTypeCheck[bool](vs[0], 0)
			if !yes {
				return moerr.NewErrFKNoReferencedRow2(c.proc.Ctx)
			}
		}
	}
	return nil
}

// runDetectFkReferToDBSql runs the fk detecting sql
func runDetectFkReferToDBSql(c *Compile, sql string) error {
	res, err := c.runSqlWithResultAndOptions(sql, NoAccountId, executor.StatementOption{}.WithDisableLog())
	if err != nil {
		c.proc.Errorf(c.proc.Ctx, "The sql that caused the fk self refer check failed is %s, and generated background sql is %s", c.sql, sql)
		return err
	}
	defer res.Close()

	if res.Batches != nil {
		vs := res.Batches[0].Vecs
		if vs != nil && vs[0].Length() > 0 {
			yes := vector.GetFixedAtWithTypeCheck[bool](vs[0], 0)
			if yes {
				return moerr.NewInternalError(c.proc.Ctx,
					"can not drop database. It has been referenced by foreign keys")
			}
		}
	}
	return nil
}

func getEngineNode(c *Compile) engine.Node {
	// getEngineNode only describes the local execution identity and capacity.
	// Runtime work state is intentionally left Unknown here; callers that make
	// AP multi-CN placement decisions must enrich it from cluster metadata.
	if c.IsTpQuery() {
		return engine.Node{Addr: c.addr, Mcpu: 1}
	} else {
		return engine.Node{Addr: c.addr, Mcpu: c.ncpu}
	}
}

func (c *Compile) setHaveDDL(haveDDL bool) {
	txn := c.proc.GetTxnOperator()
	if txn != nil && txn.GetWorkspace() != nil {
		txn.GetWorkspace().SetHaveDDL(haveDDL)
	}
}

func (c *Compile) getHaveDDL() bool {
	txn := c.proc.GetTxnOperator()
	if txn != nil && txn.GetWorkspace() != nil {
		return txn.GetWorkspace().GetHaveDDL()
	}
	return false
}

func (c *Compile) getLower() int64 {
	if c.lowerCaseTableNames != nil {
		return *c.lowerCaseTableNames
	}
	// default 1
	var lower int64 = 1
	if resolveVariableFunc := c.proc.GetResolveVariableFunc(); resolveVariableFunc != nil {
		lowerVar, err := resolveVariableFunc("lower_case_table_names", true, false)
		if err != nil {
			return 1
		}
		lower = lowerVar.(int64)
	}
	return lower
}

func (c *Compile) compileTableClone(
	pn *plan.Plan,
) ([]*Scope, error) {

	var (
		err error
		s1  *Scope

		node      engine.Node
		clonePlan = pn.GetDdl().GetCloneTable()
	)

	node = getEngineNode(c)

	copyOp, err := constructTableClone(c, clonePlan)
	if err != nil {
		return nil, err
	}

	s1 = newScope(TableClone)
	s1.NodeInfo = node
	s1.TxnOffset = c.TxnOffset
	s1.Plan = pn

	s1.Proc = c.proc.NewNoContextChildProc(0)
	s1.setRootOperator(copyOp)

	return []*Scope{s1}, nil
}

// isTableFromPublication checks if a table is a CCPR shared table (from publication)
func isTableFromPublication(tableDef *plan.TableDef) bool {
	if tableDef == nil {
		return false
	}
	for _, def := range tableDef.Defs {
		if propDef, ok := def.Def.(*plan.TableDef_DefType_Properties); ok {
			for _, prop := range propDef.Properties.Properties {
				if prop.Key == catalog.PropFromPublication && prop.Value == "true" {
					return true
				}
			}
		}
	}
	return false
}

// shouldBlockCCPRReadOnly checks if the CCPR read-only check should block the operation.
// Returns true if the operation should be blocked (table is from publication AND this is NOT a CCPR task transaction).
func (c *Compile) shouldBlockCCPRReadOnly(tableDef *plan.TableDef) bool {
	if !isTableFromPublication(tableDef) {
		return false
	}
	// If this is a CCPR task transaction with a valid task ID, allow the operation
	if c.isCCPRTaskTransaction() {
		return false
	}
	return true
}

// isCCPRTaskTransaction checks if the current transaction is a CCPR task transaction.
// Returns true if the transaction has a valid CCPR task ID.
func (c *Compile) isCCPRTaskTransaction() bool {
	if txnOp := c.proc.GetTxnOperator(); txnOp != nil {
		if ws := txnOp.GetWorkspace(); ws != nil {
			if ws.GetCCPRTaskID() != "" {
				return true
			}
		}
	}
	return false
}

// materializeInput merges producers into one local, spillable source. The
// caller defines which producers must finish before its reader may start.
func (c *Compile) materializeInput(ss []*Scope, source *materialized.Source) []*Scope {
	if c.materializedSources == nil {
		c.materializedSources = make(map[int32]*materialized.Source)
	}
	// CTE step IDs are below this range. Vector sources use negative IDs.
	key := int32(len(c.pn.GetQuery().Steps) + len(c.materializedSources))
	c.materializedSources[key] = source
	producer := c.newMergeScope(c.groupShuffleBucketsByCNIfNeeded(ss))
	dispatch := constructDispatchLocal(true, true, false, false, nil)
	dispatch.MaterializedSource = source
	dispatch.SetAnalyzeControl(c.anal.curNodeIdx, false)
	producer.setRootOperator(dispatch)
	consumer := c.newEmptyMergeScope()
	consumer.Proc = c.proc.NewNoContextChildProc(0)
	consumer.PreScopes = []*Scope{producer}
	reader := merge.NewArgument().WithSinkScan(true)
	reader.MaterializedSource = source
	reader.MaterializedReaderID = 0
	reader.SetAnalyzeControl(c.anal.curNodeIdx, false)
	consumer.setRootOperator(reader)
	return []*Scope{consumer}
}
