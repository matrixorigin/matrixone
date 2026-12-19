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
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/mohae/deepcopy"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	util2 "github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	_ ComputationWrapper = &TxnComputationWrapper{}
)

type Compile interface {
	Run(uint64) (*util2.RunResult, error)
	GetPlan() *plan.Plan
	PlanGenerationRebuilt() bool
	PlanSnapshotTS() (timestamp.Timestamp, bool)
	Release()
	SetOriginSQL(string)
}

type retiredRuntimeCompile struct {
	owner   *PrepareStmt
	compile *compile.Compile
}

type TxnComputationWrapper struct {
	stmt      tree.Statement
	plan      *plan2.Plan
	proc      *process.Process
	ses       FeSession
	compile   Compile
	runResult *util2.RunResult

	jsonTablePolicyWarnings uint64

	ifIsExeccute bool
	// stmtBorrowed is true when another long-lived owner, such as PrepareStmt or
	// the session plan cache, retains stmt. This wrapper must then not return it
	// to the AST pool. The zero value intentionally means owned so ordinary
	// wrappers preserve their existing lifecycle.
	stmtBorrowed bool
	uuid         uuid.UUID
	//holds values of params in the PREPARE
	paramVals                  []any
	paramBindings              []plan2.PreparedSourceBinding
	preparedJoinDiagnosticFree bool
	// runtimeCacheTarget/runtimeCacheKey/runtimeCachePlan stage a candidate
	// specialization outside the live PrepareStmt cache. The candidate is
	// installed only after its Compile succeeds, so a failed replacement leaves
	// the preceding category and Compile intact.
	runtimeCacheTarget             *PrepareStmt
	runtimeCacheKey                string
	runtimeCachePlan               *plan.Plan
	runtimeCacheDiagnostics        []*plan.Expr
	runtimeCacheDecimalFloatProofs []plan2.PreparedDecimalFloatProof
	runtimeCacheColDefData         [][]byte
	runtimeCacheRetiredCompiles    []retiredRuntimeCompile

	explainBuffer *bytes.Buffer
	binaryPrepare bool
	prepareName   string
	// preparedStmt is the cache owner selected for this EXECUTE. It lets Run
	// invalidate a stale prepared physical topology discovered by an internal
	// definition-change retry.
	preparedStmt *PrepareStmt

	schedulingTrace          schedule.TraceRecorder
	executionIntent          *plan2.ExecutionIntent
	executionIntentValidated bool
	viewMetadataReq          *plan2.ViewMetadataRequest
	viewMetadataCtx          context.Context
	viewMetadataSet          bool
	plannedViewMode          ViewMetadataMode
	plannedViewModeSet       bool

	// remapDb is the effective database remap for this statement only. A COM_QUERY
	// can contain statements with different inline overrides, so this metadata
	// must travel with the wrapper rather than live at request scope.
	remapDb map[string]string

	// schedulingSQL preserves the raw per-statement fragment, including
	// optimizer comments. sqlOfStmt is intentionally sanitized for logging and
	// therefore cannot carry statement-scoped scheduling intent.
	schedulingSQL string

	// Prepared SQL keeps the lexical mode from PREPARE time. An empty value is
	// a valid mode, so prepared execution tracks its presence separately.
	preparedSchedulingSQLMode    string
	hasPreparedSchedulingSQLMode bool
	preparedSchedulingSQL        string

	// protocolVersion and optimizerStatsVersions are captured when the plan is
	// built. The session plan cache uses them instead of values observed later
	// when execution completes.
	protocolVersion        int64
	optimizerStatsVersions map[optimizerStatsTableKey]uint64

	// A reusable logical plan and its generation snapshot are one immutable
	// binding. cachedPlan* identifies the session-cache slot so a definition
	// retry can atomically publish its replacement generation.
	planSnapshotTS       timestamp.Timestamp
	hasPlanSnapshotTS    bool
	planGenerationReused bool
	cachedPlanSQL        string
	cachedPlanIndex      int
	cachedPlanGeneration *plan.Plan
}

func InitTxnComputationWrapper(
	ses FeSession,
	stmt tree.Statement,
	proc *process.Process,
) *TxnComputationWrapper {
	u, _ := util2.FastUuid()
	uuid := uuid.UUID(u)
	return &TxnComputationWrapper{
		stmt: stmt,
		proc: proc,
		ses:  ses,
		uuid: uuid,
	}
}

func (cwft *TxnComputationWrapper) BinaryExecute() (bool, string) {
	return cwft.binaryPrepare, cwft.prepareName
}

func (cwft *TxnComputationWrapper) SetRemapDb(remapDb map[string]string) {
	cwft.remapDb = maps.Clone(remapDb)
}

func (cwft *TxnComputationWrapper) GetRemapDb() map[string]string {
	return cwft.remapDb
}

func (cwft *TxnComputationWrapper) SetSchedulingSQL(sql string) {
	cwft.schedulingSQL = sql
}

func (cwft *TxnComputationWrapper) SchedulingSQL() string {
	return cwft.schedulingSQL
}

func (cwft *TxnComputationWrapper) schedulingSQLOr(fallback string) string {
	if cwft.schedulingSQL != "" {
		return cwft.schedulingSQL
	}
	return fallback
}

func (cwft *TxnComputationWrapper) querySchedulingIntentForPreparedStatement(
	sql string,
) schedule.SchedulingIntent {
	if cwft.hasPreparedSchedulingSQLMode {
		return querySchedulingIntentForStatementWithSQLMode(
			cwft.ses, sql, cwft.preparedSchedulingSQLMode)
	}
	return querySchedulingIntentForStatement(cwft.ses, sql)
}

func (cwft *TxnComputationWrapper) Plan() *plan.Plan {
	return cwft.plan
}

func (cwft *TxnComputationWrapper) PlanSnapshotTS() (timestamp.Timestamp, bool) {
	if !cwft.hasPlanSnapshotTS {
		return timestamp.Timestamp{}, false
	}
	return cwft.planSnapshotTS, true
}

func (cwft *TxnComputationWrapper) setPlanSnapshotTS(ts timestamp.Timestamp) {
	cwft.planSnapshotTS = ts
	cwft.hasPlanSnapshotTS = true
}

func (cwft *TxnComputationWrapper) ResetPlanAndStmt(stmt tree.Statement) {
	cwft.plan = nil
	cwft.executionIntent = nil
	cwft.executionIntentValidated = false
	cwft.planSnapshotTS = timestamp.Timestamp{}
	cwft.hasPlanSnapshotTS = false
	cwft.planGenerationReused = false
	cwft.cachedPlanSQL = ""
	cwft.cachedPlanIndex = 0
	cwft.cachedPlanGeneration = nil
	cwft.freeStmt()
	cwft.stmt = stmt
	cwft.stmtBorrowed = false
}

func (cwft *TxnComputationWrapper) GetAst() tree.Statement {
	return cwft.stmt
}

func (cwft *TxnComputationWrapper) Free() {
	cwft.freeStmt()
	cwft.Clear()
}

func (cwft *TxnComputationWrapper) freeStmt() {
	if cwft.stmt != nil && !cwft.stmtBorrowed {
		cwft.stmt.Free()
	}
	cwft.stmt = nil
	cwft.stmtBorrowed = false
}

func (cwft *TxnComputationWrapper) Clear() {
	cwft.closeViewMetadataRequest()
	cwft.releaseRuntimeCacheRetiredCompiles()
	cwft.plan = nil
	cwft.proc = nil
	cwft.ses = nil
	cwft.compile = nil
	cwft.runResult = nil
	cwft.paramVals = nil
	cwft.paramBindings = nil
	cwft.preparedJoinDiagnosticFree = false
	cwft.prepareName = ""
	cwft.binaryPrepare = false
	cwft.preparedStmt = nil
	cwft.remapDb = nil
	cwft.schedulingSQL = ""
	cwft.preparedSchedulingSQLMode = ""
	cwft.hasPreparedSchedulingSQLMode = false
	cwft.preparedSchedulingSQL = ""
	cwft.optimizerStatsVersions = nil
	cwft.planSnapshotTS = timestamp.Timestamp{}
	cwft.hasPlanSnapshotTS = false
	cwft.planGenerationReused = false
	cwft.cachedPlanSQL = ""
	cwft.cachedPlanIndex = 0
	cwft.cachedPlanGeneration = nil
	cwft.schedulingTrace.Reset()
	cwft.executionIntent = nil
	cwft.executionIntentValidated = false
}

func (cwft *TxnComputationWrapper) recordOptimizerStatsVersion(key optimizerStatsTableKey, version uint64) {
	if cwft.optimizerStatsVersions == nil {
		cwft.optimizerStatsVersions = make(map[optimizerStatsTableKey]uint64)
	}
	// Keep the first observed version. If publication happens between repeated
	// reads, admission against the newer current version will reject the plan.
	if _, exists := cwft.optimizerStatsVersions[key]; !exists {
		cwft.optimizerStatsVersions[key] = version
	}
}

func (cwft *TxnComputationWrapper) ParamVals() []any {
	return cwft.paramVals
}

func (cwft *TxnComputationWrapper) GetProcess() *process.Process {
	return cwft.proc
}

func columnsToMysqlColumns(ctx context.Context, cols []*plan2.ColDef, directIntegerLengths ...uint32) ([]interface{}, error) {
	columns := make([]interface{}, len(cols))
	for i, col := range cols {
		c, err := colDef2MysqlColumn(ctx, col)
		if err != nil {
			return nil, err
		}
		applyDirectIntegerResultMetadata(c, directIntegerLengths, i)
		columns[i] = c
	}
	return columns, nil
}

func (cwft *TxnComputationWrapper) getColumnsWithResultColumns(ctx context.Context) ([]interface{}, []*plan2.ColDef, error) {
	cols := plan2.GetResultColumnsFromPlan(cwft.plan)
	if cwft.preparedStmt != nil {
		overlayPreparedGroupConcatResultMetadata(
			cwft.plan.GetQuery(), cols, cwft.preparedStmt.groupConcatMaxLenFloor)
	}
	columns, err := columnsToMysqlColumns(ctx, cols, directIntegerResultLengths(cwft.GetAst(), cols)...)
	return columns, cols, err
}

func (cwft *TxnComputationWrapper) GetColumns(ctx context.Context) ([]interface{}, error) {
	cols := plan2.GetResultColumnsFromPlan(cwft.plan)
	if _, ok := cwft.GetAst().(*tree.ShowCollation); ok {
		return showCollationWireMetadata(ctx)
	}
	if _, ok := cwft.GetAst().(*tree.ShowColumns); ok {
		return showColumnsWireMetadata(ctx, len(cols))
	}
	return columnsToMysqlColumns(ctx, cols, directIntegerResultLengths(cwft.GetAst(), cols)...)
}

func (cwft *TxnComputationWrapper) GetServerStatus() uint16 {
	return uint16(cwft.ses.GetTxnHandler().GetServerStatus())
}

func checkResultQueryPrivilege(proc *process.Process, p *plan.Plan, reqCtx context.Context, sid string, ses *Session) (statistic.StatsArray, error) {
	var ids []string
	var err error
	var stats statistic.StatsArray
	stats.Reset()

	if ids, err = isResultQuery(reqCtx, proc, p); err != nil || ids == nil {
		return stats, err
	}
	return checkPrivilege(sid, ids, reqCtx, ses)
}

func preparedStatementOwner(ctx context.Context, ses FeSession) (*Session, error) {
	if owner, ok := ses.(*Session); ok {
		return owner, nil
	}
	if backSes, ok := ses.(*backSession); ok && backSes.upstream != nil {
		return backSes.upstream, nil
	}
	return nil, moerr.NewInternalError(ctx, "prepared statement session has no client owner")
}

func preparedGroupConcatMaxLenFloor(
	ctx context.Context, owner *Session, prepareStmt *PrepareStmt,
) (uint64, error) {
	value, err := owner.GetSessionSysVar("group_concat_max_len")
	if err != nil {
		return 0, err
	}
	limit, ok := groupConcatMaxLenAsUint64(value)
	if !ok || limit < groupConcatMaxLenMinimum {
		return 0, moerr.NewInternalErrorf(ctx, "invalid group_concat_max_len: %v", value)
	}
	if limit > prepareStmt.groupConcatMaxLenFloor {
		return limit, nil
	}
	return prepareStmt.groupConcatMaxLenFloor, nil
}

// Compile build logical plan and then build physical plan `Compile` object
func (cwft *TxnComputationWrapper) Compile(any any, fill func(*batch.Batch, *perfcounter.CounterSet) error) (_ interface{}, err error) {
	var originSQL string
	var span trace.Span

	execCtx := any.(*ExecCtx)
	execCtx.reqCtx, span = trace.Start(execCtx.reqCtx, "TxnComputationWrapper.Compile",
		trace.WithKind(trace.SpanKindStatement))
	defer span.End(trace.WithStatementExtra(cwft.ses.GetTxnId(), cwft.ses.GetStmtId(), cwft.ses.GetSqlOfStmt()))
	defer func() {
		if err != nil {
			cwft.closeViewMetadataRequest()
			cwft.recordSchedulingTraceOnCompileError(execCtx.reqCtx)
		}
	}()
	origReqCtx := execCtx.reqCtx
	defer func() {
		execCtx.reqCtx = origReqCtx
	}()

	defer RecordStatementTxnID(execCtx.reqCtx, cwft.ses)
	stats := statistic.StatsInfoFromContext(execCtx.reqCtx)
	execCtx.reqCtx = withViewMetadataEnsurer(execCtx.reqCtx, cwft)
	if cwft.proc != nil && cwft.proc.Ctx != nil {
		cwft.proc.Ctx = withViewMetadataEnsurer(cwft.proc.Ctx, cwft)
	}

	var preparedExprRetry *preparedExecutionRetry
	ordinaryAccessRebuilt := false
	if execCtx.input.isPreparedExpr() {
		preparedExprRetry = newPreparedExecutionRetry(
			execCtx.input.preparedParamVals)
	}
	cwft.executionIntent = nil
	cwft.executionIntentValidated = false
	cacheHit := cwft.plan != nil
	if !cacheHit {
		cwft.protocolVersion = currentProtocolVersion(cwft.proc)
		clear(cwft.optimizerStatsVersions)
		compiler := cwft.ses.GetTxnCompileCtx()
		var planningInput *plan2.PlanningInput
		if !execCtx.input.isPreparedExpr() && !execCtx.input.isBinaryProtExecute {
			if input, intent, ok := planningInputForStatement(cwft.ses, cwft.proc, cwft.schedulingSQL,
				sessionSQLModeForScheduling(cwft.ses), cwft.stmt); ok {
				cwft.executionIntent = &intent
				planningInput = input
			}
		}
		if isShowColumnsStatement(cwft.stmt) {
			if ses, ok := cwft.ses.(*Session); ok && !ses.IsBackgroundSession() {
				mode, modeErr := statementViewMetadataMode(execCtx.reqCtx, ses)
				if modeErr != nil {
					return nil, modeErr
				}
				if mode == ViewMetadataModeDerived {
					execCtx.reqCtx, err = cwft.ensureViewMetadataRequest(execCtx.reqCtx, ViewAdmissionSurfaceShow)
					if err != nil {
						return nil, err
					}
				}
			}
		}
		cwft.plan, err = buildPlanWithPrepareMode(
			execCtx.reqCtx,
			cwft.ses,
			compiler,
			cwft.stmt,
			execCtx.input.isPreparedExpr(),
			planningInput,
			executionOwnerOf(cwft.stmt),
		)
		if errors.Is(err, plan2.ErrViewMetadataSwitchToDerived) {
			var reqErr error
			execCtx.reqCtx, reqErr = cwft.ensureViewMetadataRequest(execCtx.reqCtx, ViewAdmissionSurfaceInfoSchema)
			if reqErr != nil {
				return nil, reqErr
			}
			cwft.plan, err = buildPlanWithPrepareMode(
				execCtx.reqCtx,
				cwft.ses,
				compiler,
				cwft.stmt,
				execCtx.input.isPreparedExpr(),
				planningInput,
				executionOwnerOf(cwft.stmt),
			)
		}
		if err != nil {
			return nil, err
		}
		if preparedExprRetry != nil {
			bindingCtx := function.WithNoUnsignedSubtraction(
				execCtx.reqCtx, mysql.HasSQLMode(sessionSQLMode(cwft.ses), "NO_UNSIGNED_SUBTRACTION"))
			bindingCtx = function.WithDivPrecisionIncrement(
				bindingCtx, sessionDivPrecisionIncrement(cwft.ses))
			runtimePlan, _, specializationErr := plan2.FillValuesOfParamsInPlanWithSpecialization(
				bindingCtx, cwft.plan, preparedExprRetry.paramVals)
			if specializationErr != nil {
				return nil, specializationErr
			}
			if err = plan2.RefreshPreparedCTASInferredColumns(execCtx.reqCtx, runtimePlan, cwft.plan, cwft.stmt); err != nil {
				return nil, err
			}
			cwft.plan = runtimePlan
		}
	}
	if !execCtx.input.isBinaryProtExecute && plan2.HasCapturedExecutionAccess(cwft.plan) {
		previousPlan := cwft.plan
		cwft.plan, cwft.executionIntentValidated, err = validateCapturedExecutionBeforeCompile(
			cwft.plan, cwft.executionIntent, cwft.ses, cwft.proc,
			cwft.schedulingSQLOr(execCtx.sqlOfStmt), sessionSQLModeForScheduling(cwft.ses), cwft.stmt,
			func() (*plan2.Plan, error) { return cwft.rebuildWithoutCapturedAccess(execCtx) })
		if err != nil {
			return nil, err
		}
		ordinaryAccessRebuilt = cwft.plan != previousPlan
	}
	if ses, ok := cwft.ses.(*Session); ok && !ses.IsBackgroundSession() && !isViewMetadataFeatureFree(cwft.stmt, cwft.plan) {
		if mode := frozenViewMetadataMode(execCtx.reqCtx, ses); mode.IsValid() {
			cwft.plannedViewMode = mode
			cwft.plannedViewModeSet = true
		} else if mode, modeErr := statementViewMetadataMode(execCtx.reqCtx, ses); modeErr == nil && mode.IsValid() {
			cwft.plannedViewMode = mode
			cwft.plannedViewModeSet = true
		}
	}

	if cwft.ses != nil && cwft.ses.GetTenantInfo() != nil && !cwft.ses.IsBackgroundSession() {
		var accId uint32
		accId, err = defines.GetAccountId(execCtx.reqCtx)
		if err != nil {
			return nil, err
		}
		cwft.ses.SetAccountId(accId)

		// the content of prepare sql don't need to authenticate when execute stmt
		if !execCtx.input.isBinaryProtExecute {
			authStats, err := authenticateCanExecuteStatementAndPlan(execCtx.reqCtx, cwft.ses.(*Session), cwft.stmt, cwft.plan)
			if err != nil {
				return nil, err
			}
			// record permission statistics.
			stats.PermissionAuth.Add(&authStats)
		}
	}

	if !cwft.ses.IsBackgroundSession() {
		cwft.ses.SetPlan(cwft.plan)
		authStats, err := checkResultQueryPrivilege(cwft.proc, cwft.plan, execCtx.reqCtx, cwft.ses.GetService(), cwft.ses.(*Session))
		if err != nil {
			return nil, err
		}
		stats.PermissionAuth.Add(&authStats)
	}

	if _, isTextProtExecute := cwft.stmt.(*tree.Execute); isTextProtExecute || execCtx.input.isBinaryProtExecute {
		cwft.discardRuntimeCacheCandidate()
		owner, ownerErr := preparedStatementOwner(execCtx.reqCtx, cwft.ses)
		if ownerErr != nil {
			return nil, ownerErr
		}
		var retComp *compile.Compile
		var plan *plan.Plan
		var stmt tree.Statement
		var sql string
		var stmtOwned bool

		if isTextProtExecute {
			executePlan := cwft.plan.GetDcl().GetExecute()
			retComp, plan, stmt, sql, stmtOwned, err = initExecuteStmtParamInSession(execCtx, owner, cwft.ses, cwft, executePlan, executePlan.GetName())
			if err != nil {
				return nil, err
			}
			if stmtOwned {
				cwft.installPreparedExecutionStatement(stmt, true)
			}

			if !cwft.ses.IsBackgroundSession() {
				// Prepared plans are cached across privilege-cache refreshes. Recheck
				// the resolved statement and plan at execution time so a revoke cannot
				// leave an existing PREPARE/EXECUTE handle authorized.
				authStats, err := authenticateUserCanExecutePrepareOrExecute(
					execCtx.reqCtx, owner, stmt, plan, execCtx.effectiveTxnDefaultDatabase,
				)
				if err != nil {
					return nil, err
				}
				stats.PermissionAuth.Add(&authStats)
				authStats, err = checkResultQueryPrivilege(cwft.proc, plan, execCtx.reqCtx, cwft.ses.GetService(), owner)
				if err != nil {
					return nil, err
				}
				stats.PermissionAuth.Add(&authStats)
			}

			cwft.plan = plan
			if !stmtOwned {
				cwft.installPreparedExecutionStatement(stmt, false)
			}
		} else {
			// binary protocol execute
			retComp, plan, stmt, sql, stmtOwned, err = initExecuteStmtParamInSession(execCtx, owner, cwft.ses, cwft, nil, execCtx.input.stmtName)
			if err != nil {
				return nil, err
			}

			if plan != nil {
				cwft.plan = plan
			}
			if stmt != nil && stmtOwned {
				cwft.stmt = stmt
				cwft.stmtBorrowed = false
			}
			if !cwft.ses.IsBackgroundSession() {
				// Binary prepared execution follows the same execute-time privilege
				// check as text EXECUTE. Do not rely on authorization captured while
				// the statement was prepared.
				authStats, err := authenticateUserCanExecutePrepareOrExecute(
					execCtx.reqCtx, owner, stmt, cwft.plan, execCtx.effectiveTxnDefaultDatabase,
				)
				if err != nil {
					return nil, err
				}
				stats.PermissionAuth.Add(&authStats)
			}
			if stmt != nil && !stmtOwned {
				cwft.stmt = stmt
				cwft.stmtBorrowed = true
			}
		}

		refreshProcessStmtProfileForPreparedStmt(cwft.proc, stmt)
		originSQL = sql
		cwft.ifIsExeccute = true

		// Explicit-account CLONE has a source-only prepared carrier. The
		// frontend owner resolves and plans the destination in its real account.
		if clone, ok := cwft.stmt.(*tree.CloneTable); ok && clone.ToAccountOpt != nil && !clone.IsRestore {
			return nil, nil
		}

		// reset some special stmt for execute statement
		switch cwft.stmt.(type) {
		case *tree.ShowTableStatus:
			cwft.ses.SetShowStmtType(ShowTableStatus)
			cwft.ses.SetData(nil)
		case *tree.SetVar, *tree.ShowVariables, *tree.ShowCollation, *tree.ShowErrors, *tree.ShowWarnings,
			*tree.CreateAccount, *tree.AlterAccount, *tree.DropAccount, *tree.AnalyzeStmt,
			*tree.CreatePublication, *tree.AlterPublication, *tree.DropPublication,
			*tree.ShowPublications, *tree.ShowPublicationCoverage,
			*tree.DataBranchCreateTable, *tree.DataBranchCreateDatabase,
			*tree.DataBranchDiff, *tree.DataBranchMerge, *tree.DataBranchPick,
			*tree.DataBranchDeleteTable, *tree.DataBranchDeleteDatabase:
			return nil, nil
		}

		if retComp == nil {
			var schedulingSQLMode *string
			if cwft.hasPreparedSchedulingSQLMode {
				schedulingSQLMode = &cwft.preparedSchedulingSQLMode
			}
			preparedRetry := cwft.preparedExecutionRetry()

			var planSnapshotTS *timestamp.Timestamp
			if cwft.preparedStmt != nil {
				planSnapshotTS = &cwft.preparedStmt.Ts
			}
			cwft.compile, err = createCompile(
				execCtx,
				cwft.ses,
				cwft.proc,
				cwft.preparedStmt.defaultDatabase,
				true,
				cwft.ses.GetSql(),
				originSQL,
				schedulingSQLMode,
				cwft.stmt,
				cwft.plan,
				planSnapshotTS,
				cwft.planGenerationReused,
				fill,
				false,
				&cwft.schedulingTrace,
				preparedRetry,
				cwft.preparedStmt.groupConcatMaxLenFloor,
				nil,
				&cwft.preparedStmt.legacyRadixBinding,
			)

			if err != nil {
				cwft.completeRuntimeCacheCandidate(nil, err)
				return nil, err
			}
			cwft.compile.SetOriginSQL(originSQL)
			if cwft.runtimeCacheTarget != nil {
				runtimeCompile, ok := cwft.compile.(*compile.Compile)
				if !ok || !cwft.completeRuntimeCacheCandidate(runtimeCompile, nil) {
					cwft.discardRuntimeCacheCandidate()
				}
			}
		} else {
			// retComp
			cwft.proc.ReplaceTopCtx(execCtx.reqCtx)
			retComp.SetGroupConcatMaxLenFloor(cwft.preparedStmt.groupConcatMaxLenFloor)
			retComp.SetBuildPlanFunc(preparedExecutionBuildPlanFunc(
				cwft.ses,
				cwft.stmt,
				execCtx.input.isPreparedExpr(),
				cwft.preparedExecutionRetry(),
				cwft.preparedStmt.defaultDatabase,
				true,
				nil,
				&cwft.preparedStmt.legacyRadixBinding,
			))
			retComp.SetPlanGenerationReused(cwft.planGenerationReused)
			// originSQL is the prepared statement text here; the wrapper carries
			// the outer EXECUTE fragment, which cannot contain the inner hint.
			retComp.SetQuerySchedulingIntent(cwft.querySchedulingIntentForPreparedStatement(originSQL))
			retComp.SetSchedulingTraceRecorder(&cwft.schedulingTrace)
			if err = retComp.Reset(
				cwft.proc,
				getStatementStartAt(execCtx.reqCtx),
				compileOutputCallback(execCtx, cwft.ses, cwft.stmt, fill),
				cwft.ses.GetSql(),
				cwft.preparedJoinDiagnosticFree,
			); err != nil {
				return nil, err
			}
			if preparedCTASNeedsSemanticParams(cwft.stmt) {
				retComp.SetPreparedParamValues(cwft.paramVals)
			}
			cwft.compile = retComp
		}

	} else {
		if plan2.HasCapturedExecutionAccess(cwft.plan) {
			previousPlan := cwft.plan
			cwft.plan, cwft.executionIntentValidated, err = validateCapturedExecutionBeforeCompile(
				cwft.plan, cwft.executionIntent, cwft.ses, cwft.proc,
				cwft.schedulingSQLOr(execCtx.sqlOfStmt), sessionSQLModeForScheduling(cwft.ses), cwft.stmt,
				func() (*plan2.Plan, error) { return cwft.rebuildWithoutCapturedAccess(execCtx) })
			if err != nil {
				return nil, err
			}
			if cwft.plan != previousPlan {
				ordinaryAccessRebuilt = true
			}
			if cwft.plan != previousPlan && !cwft.ses.IsBackgroundSession() {
				if cwft.ses.GetTenantInfo() != nil {
					authStats, authErr := authenticateCanExecuteStatementAndPlan(execCtx.reqCtx, cwft.ses.(*Session), cwft.stmt, cwft.plan)
					if authErr != nil {
						return nil, authErr
					}
					stats.PermissionAuth.Add(&authStats)
				}
				cwft.ses.SetPlan(cwft.plan)
				authStats, authErr := checkResultQueryPrivilege(cwft.proc, cwft.plan, execCtx.reqCtx, cwft.ses.GetService(), cwft.ses.(*Session))
				if authErr != nil {
					return nil, authErr
				}
				stats.PermissionAuth.Add(&authStats)
			}
		}
		var planSnapshotTS *timestamp.Timestamp
		var preparedRadixBinding *bool
		if cwft.preparedStmt != nil {
			preparedRadixBinding = &cwft.preparedStmt.legacyRadixBinding
			// Executable EXPLAIN uses the already bound prepared plan. Carry the
			// binding's diagnostic proof and snapshot into Compile as EXECUTE does.
			preparedExprRetry = cwft.preparedExecutionRetry()
			if ordinaryAccessRebuilt && cwft.hasPlanSnapshotTS {
				planSnapshotTS = &cwft.planSnapshotTS
			} else if !ordinaryAccessRebuilt {
				planSnapshotTS = &cwft.preparedStmt.Ts
			}
		} else if cwft.hasPlanSnapshotTS {
			planSnapshotTS = &cwft.planSnapshotTS
		}
		compileCurrentPlan := func() (*compile.Compile, error) {
			return createCompile(
				execCtx,
				cwft.ses,
				cwft.proc,
				cwft.ses.GetDatabaseName(),
				false,
				execCtx.sqlOfStmt,
				cwft.schedulingSQLOr(execCtx.sqlOfStmt),
				nil,
				cwft.stmt,
				cwft.plan,
				planSnapshotTS,
				cwft.planGenerationReused,
				fill,
				false,
				&cwft.schedulingTrace,
				preparedExprRetry,
				0,
				cwft.validatedExecutionIntent(),
				preparedRadixBinding,
			)
		}
		cwft.compile, err = compileCurrentPlan()
		if errors.Is(err, compile.ErrExecutionIntentDrift) {
			cwft.plan, err = cwft.rebuildWithoutCapturedAccess(execCtx)
			if err == nil && !cwft.ses.IsBackgroundSession() {
				if cwft.ses.GetTenantInfo() != nil {
					var authStats statistic.StatsArray
					authStats, err = authenticateCanExecuteStatementAndPlan(execCtx.reqCtx, cwft.ses.(*Session), cwft.stmt, cwft.plan)
					if err == nil {
						stats.PermissionAuth.Add(&authStats)
					}
				}
				if err == nil {
					cwft.ses.SetPlan(cwft.plan)
					var authStats statistic.StatsArray
					authStats, err = checkResultQueryPrivilege(cwft.proc, cwft.plan, execCtx.reqCtx, cwft.ses.GetService(), cwft.ses.(*Session))
					if err == nil {
						stats.PermissionAuth.Add(&authStats)
					}
				}
			}
			if err == nil {
				planSnapshotTS = nil
				if cwft.hasPlanSnapshotTS {
					planSnapshotTS = &cwft.planSnapshotTS
				}
				cwft.compile, err = compileCurrentPlan()
			}
		}
		if err != nil {
			return nil, err
		}
	}

	return cwft.compile, err
}

func (cwft *TxnComputationWrapper) RecordExecPlan(ctx context.Context, phyPlan *models.PhyPlan) error {
	return cwft.recordExecPlan(ctx, phyPlan, nil, nil)
}

// statementWaitActiveCost copies the admission measurement before transaction
// release. A missing measurement is distinct from a measured zero.
func (cwft *TxnComputationWrapper) statementWaitActiveCost() time.Duration {
	if handler := cwft.ses.GetTxnHandler(); handler != nil && handler.InActiveTxn() {
		if txn := handler.GetTxn(); txn != nil {
			return txn.GetWaitActiveCost()
		}
	}
	return -1
}

func (cwft *TxnComputationWrapper) recordExecPlan(ctx context.Context, phyPlan *models.PhyPlan, runErr error, partial *plan.Query) error {
	if stm := cwft.ses.GetStmtInfo(); stm != nil {
		opts := []marshalPlanOptions{
			WithWaitActiveCost(cwft.statementWaitActiveCost()),
			withSchedulingTraceRecorder(&cwft.schedulingTrace),
		}
		executionPlan := cwft.plan
		if partial != nil {
			executionPlan = &plan.Plan{Plan: &plan.Plan_Query{Query: partial}}
		}
		handler := newJsonPlanHandler(ctx, stm, cwft.ses, executionPlan, phyPlan, runErr, opts...)
		if handler.persistSchedulingTrace {
			stm.DisableAgg()
		}
		stm.SetSerializableExecPlan(handler)
	}
	return nil
}

func (cwft *TxnComputationWrapper) SchedulingTrace() schedule.Trace {
	return cwft.schedulingTrace.Snapshot()
}

func (cwft *TxnComputationWrapper) recordSchedulingTraceOnCompileError(ctx context.Context) {
	if cwft.ses == nil {
		return
	}
	traceSnapshot := cwft.schedulingTrace.SnapshotForExport(false)
	if traceSnapshot.Empty() {
		return
	}
	if stm := cwft.ses.GetStmtInfo(); stm != nil {
		stm.DisableAgg()
		stm.SetSerializableExecPlan(newSchedulingTracePlanHandler(ctx, traceSnapshot, cwft.statementWaitActiveCost()))
	}
}

// RecordCompoundStmt Check if it is a compound statement, What is a compound statement?
func (cwft *TxnComputationWrapper) RecordCompoundStmt(ctx context.Context, statsBytes statistic.StatsArray) error {
	if stm := cwft.ses.GetStmtInfo(); stm != nil {
		// Check if it is a compound statement, What is a compound statement?
		jsonHandle := &jsonPlanHandler{
			jsonBytes:  sqlQueryIgnoreExecPlan,
			statsBytes: statsBytes,
		}
		stm.SetSerializableExecPlan(jsonHandle)
	}
	return nil
}

// StatsCompositeSubStmtResource returns the legacy plan-statistics projection
// for a composite child statement. The caller owns the returned value; it is
// deliberately not merged into the authoritative resource root.
func (cwft *TxnComputationWrapper) StatsCompositeSubStmtResource(ctx context.Context) (statsByte statistic.StatsArray) {
	waitActiveCost := time.Duration(0)
	if handler := cwft.ses.GetTxnHandler(); handler.InActiveTxn() {
		if txn := handler.GetTxn(); txn != nil {
			waitActiveCost = txn.GetWaitActiveCost()
		}
	}
	h := NewMarshalPlanHandlerCompositeSubStmt(ctx, cwft.plan, WithWaitActiveCost(waitActiveCost))
	statsByte, _ = h.Stats(ctx, cwft.ses)
	return statsByte
}

func (cwft *TxnComputationWrapper) SetExplainBuffer(buf *bytes.Buffer) {
	cwft.explainBuffer = buf
}

func (cwft *TxnComputationWrapper) GetUUID() []byte {
	return cwft.uuid[:]
}

func (cwft *TxnComputationWrapper) Run(ts uint64) (*util2.RunResult, error) {
	runningCompile := cwft.compile
	defer func() {
		runningCompile.Release()
		cwft.compile = nil
		cwft.closeViewMetadataRequest()
	}()

	runResult, err := runningCompile.Run(ts)
	cwft.completeCompileExecution(runningCompile, err)
	cwft.runResult = runResult
	return runResult, err
}

// completeCompileExecution publishes or invalidates reusable frontend state at
// the actual terminal owner of Compile.Run. Production executes the returned
// *compile.Compile directly, so executeStmt/executeStmtInBack must call this
// before their one Release; TxnComputationWrapper.Run keeps the same contract
// for direct callers and tests.
func (cwft *TxnComputationWrapper) completeCompileExecution(
	runningCompile Compile,
	runErr error,
) {
	cwft.syncCompileExecution(runningCompile)
	if !runningCompile.PlanGenerationRebuilt() {
		return
	}

	if cwft.preparedStmt != nil {
		invalidatedCompile := cwft.preparedStmt.invalidateCachedCompile()
		if invalidatedCompile != nil && runningCompile != invalidatedCompile {
			invalidatedCompile.Release()
		}
	}
	if cwft.cachedPlanSQL != "" {
		if ses, ok := cwft.ses.(*Session); ok {
			updated := false
			if runErr == nil && cwft.hasPlanSnapshotTS && planReuse(false, cwft.cachedPlanGeneration, ordinaryPlanGeneration).reusable {
				updated = ses.updateCachedPlanGeneration(
					cwft.cachedPlanSQL,
					cwft.cachedPlanIndex,
					cwft.cachedPlanGeneration,
					cwft.plan,
					cwft.planSnapshotTS,
					cwft.optimizerStatsVersions,
				)
			}
			if !updated {
				ses.invalidateCachedPlanGeneration(
					cwft.cachedPlanSQL,
					cwft.cachedPlanIndex,
					cwft.cachedPlanGeneration,
				)
			}
		}
	}
}

func (cwft *TxnComputationWrapper) syncCompileExecution(runningCompile Compile) {
	// Sync the latest plan generation before publishing metadata or after Run
	// (it may have changed on retry).
	cwft.plan = runningCompile.GetPlan()
	cwft.planSnapshotTS, cwft.hasPlanSnapshotTS = runningCompile.PlanSnapshotTS()
}

func (cwft *TxnComputationWrapper) GetLoadTag() bool {
	return cwft.plan.GetQuery().GetLoadTag()
}

func appendStatementAt(ctx context.Context, value time.Time) context.Context {
	return context.WithValue(ctx, defines.StartTS{}, value)
}

func getStatementStartAt(ctx context.Context) time.Time {
	v := ctx.Value(defines.StartTS{})
	if v == nil {
		return time.Now()
	}
	return v.(time.Time)
}

func CheckTableDefChange(catalogCache *cache.CatalogCache, tblKey *cache.TableChangeQuery) bool {
	if catalogCache == nil {
		return false
	}
	return catalogCache.HasNewerVersion(tblKey)
}

// Compare dependency identities, versions and snapshots, not session-wide DDL
// counters. Reoptimization can reorder dependencies; neither order nor pointer
// identity changes the SQL type contract. This runs only when a plan is rebuilt.
func preparedFieldDependenciesChanged(previous, current []*plan.ObjectRef) bool {
	if len(previous) != len(current) {
		return true
	}
	matched := make([]bool, len(current))
	for _, before := range previous {
		found := false
		for i, after := range current {
			if !matched[i] && proto.Equal(before, after) {
				matched[i] = true
				found = true
				break
			}
		}
		if !found {
			return true
		}
	}
	return false
}

// Only inference CAST0 is transparent. CAST1 owns an execution declaration even
// when it has no syntax flag, and may itself contain a typed transport CAST0(P).
func preparedFieldNumericContractSource(source *plan.Expr) *plan.Expr {
	for source.GetF() != nil && source.GetF().GetFunc().GetObjName() == "cast" &&
		!source.GetF().SyntaxExplicitCast && len(source.GetF().Args) > 0 && source.GetF().Args[0].GetP() == nil {
		_, overload := function.DecodeOverloadID(source.GetF().GetFunc().GetObj())
		if overload != 0 {
			break
		}
		source = source.GetF().Args[0]
	}
	return source
}

// Compare contracts in a fresh binding with actual parameter domains, not the
// seed's provisional signed markers or casts imposed by historical FIELD facts.
// This runs only after a numeric setting changes; no graph escapes the call.
func preparedFieldNumericModeAffectsTypes(p *plan.Plan, previous, current context.Context, boolSumAvg bool) bool {
	if p == nil {
		return false
	}
	affected := false
	_ = plan.VisitExpressionsInOwner(p, func(root *plan.Expr) error {
		return plan.VisitExprTree(root, func(expr *plan.Expr) error {
			fn := expr.GetF()
			if affected || fn == nil || fn.Func == nil {
				return nil
			}
			switch fn.Func.ObjName {
			case "-", "/":
				args := make([]types.Type, len(fn.Args))
				for i, source := range fn.Args {
					source = preparedFieldNumericContractSource(source)
					args[i] = types.New(types.T(source.Typ.Id), source.Typ.Width, source.Typ.Scale)
				}
				before, beforeErr := function.GetFunctionByName(previous, fn.Func.ObjName, args)
				after, afterErr := function.GetFunctionByName(current, fn.Func.ObjName, args)
				if beforeErr != nil || afterErr != nil {
					affected = true
					break
				}
				beforeCasts, beforeCast := before.ShouldDoImplicitTypeCast()
				afterCasts, afterCast := after.ShouldDoImplicitTypeCast()
				affected = !before.GetReturnType().Eq(after.GetReturnType()) ||
					before.GetEncodedOverloadID() != after.GetEncodedOverloadID() ||
					beforeCast != afterCast || !slices.Equal(beforeCasts, afterCasts)
			case "sum", "avg":
				if boolSumAvg && len(fn.Args) == 1 {
					source := preparedFieldNumericContractSource(fn.Args[0])
					affected = source.Typ.Id == int32(types.T_bool)
				}
			}
			return nil
		})
	})
	return affected
}

func preparePlanNeedsRebuild(schemaChanged, modeMismatch, protocolMismatch bool) bool {
	return schemaChanged || modeMismatch || protocolMismatch
}

func buildPlanWithViewMetadataSwitch(
	ctx context.Context,
	ses FeSession,
	tcc plan2.CompilerContext,
	stmt tree.Statement,
	buildFn func(context.Context, FeSession, plan2.CompilerContext, tree.Statement) (*plan2.Plan, error),
) (*plan2.Plan, error) {
	if isShowColumnsStatement(stmt) {
		if txnCC, ok := tcc.(*TxnCompilerContext); ok && txnCC != nil {
			if session, ok := ses.(*Session); ok && !session.IsBackgroundSession() {
				mode, modeErr := statementViewMetadataMode(ctx, session)
				if modeErr != nil {
					return nil, modeErr
				}
				if mode == ViewMetadataModeDerived {
					metaReq := txnCC.NewViewMetadataRequest(ctx, txnCC.NewViewMetadataAuthorizer(ViewAdmissionSurfaceShow))
					defer metaReq.Close()
					prevTccCtx := txnCC.GetContext()
					txnCC.SetContext(metaReq.Context())
					defer txnCC.SetContext(prevTccCtx)
					return buildFn(metaReq.Context(), ses, tcc, stmt)
				}
			}
		}
	}
	built, err := buildFn(ctx, ses, tcc, stmt)
	if errors.Is(err, plan2.ErrViewMetadataSwitchToDerived) {
		if txnCC, ok := tcc.(*TxnCompilerContext); ok && txnCC != nil {
			metaReq := txnCC.NewViewMetadataRequest(ctx, txnCC.NewViewMetadataAuthorizer(ViewAdmissionSurfaceInfoSchema))
			defer metaReq.Close()
			prevTccCtx := txnCC.GetContext()
			txnCC.SetContext(metaReq.Context())
			defer txnCC.SetContext(prevTccCtx)
			return buildFn(metaReq.Context(), ses, tcc, stmt)
		}
	}
	return built, err
}

func rebuildPreparePlan(
	execCtx *ExecCtx,
	executionSes FeSession,
	prepareStmt *PrepareStmt,
	buildFn func(context.Context, FeSession, plan2.CompilerContext, tree.Statement) (*plan2.Plan, error),
) (*plan2.Plan, error) {
	innerStmt, owned, err := freshPreparedCloneStatement(execCtx.reqCtx, prepareStmt)
	if err != nil {
		return nil, err
	}
	if owned {
		defer innerStmt.Free()
	}
	originPrepareStmt := &tree.PrepareStmt{
		Name: tree.Identifier(prepareStmt.Name),
		Stmt: innerStmt,
	}
	var newPlan *plan2.Plan
	err = execCtx.withRootSQL(prepareStmt.Sql, func() (err error) {
		// EXECUTE's outer statement is not the parsed SELECT being rebound.
		// Admission checks must see the prepared statement on every rebuild.
		previousStmt := execCtx.stmt
		execCtx.stmt = originPrepareStmt
		defer func() { execCtx.stmt = previousStmt }()
		compilerCtx := executionSes.GetTxnCompileCtx()
		currentDatabase := compilerCtx.GetDatabase()
		currentContext := compilerCtx.GetContext()
		warningContext := currentContext
		if warningContext == nil {
			warningContext = execCtx.reqCtx
		}
		warningContext = function.WithPersistedRadixBinding(warningContext, prepareStmt.legacyRadixBinding)
		compilerCtx.SetContext(plan2.WithJSONMergeWarningOrigin(
			warningContext, plan2.JSONMergeWarningInternalReprepare))
		defer compilerCtx.SetContext(currentContext)
		compilerCtx.SetDatabase(prepareStmt.defaultDatabase)
		defer compilerCtx.SetDatabase(currentDatabase)
		bindingContext := function.WithPersistedRadixBinding(execCtx.reqCtx, prepareStmt.legacyRadixBinding)
		newPlan, err = buildPlanWithViewMetadataSwitch(bindingContext, executionSes, compilerCtx, originPrepareStmt, buildFn)
		return err
	})
	return newPlan, err
}

// initExecuteStmtParam replaces the plan of the EXECUTE by the plan generated by
// the PREPARE and setups the params for the plan.
func initExecuteStmtParam(execCtx *ExecCtx, ses *Session, cwft *TxnComputationWrapper, execPlan *plan.Execute, stmtName string) (*compile.Compile, *plan.Plan, tree.Statement, string, bool, error) {
	return initExecuteStmtParamInSession(execCtx, ses, ses, cwft, execPlan, stmtName)
}

func initExecuteStmtParamInSession(
	execCtx *ExecCtx,
	owner *Session,
	executionSes FeSession,
	cwft *TxnComputationWrapper,
	execPlan *plan.Execute,
	stmtName string,
) (*compile.Compile, *plan.Plan, tree.Statement, string, bool, error) {
	return initExecuteStmtParamWithResolverInSession(
		execCtx,
		owner,
		executionSes,
		cwft,
		execPlan,
		stmtName,
		executionSes.GetTxnCompileCtx().resolveForCatalogValidation,
		executionSes.GetTxnCompileCtx(),
	)
}

type preparedSchemaResolver func(
	databaseName string,
	tableName string,
	snapshot *plan.Snapshot, borrowOutput *plan2.TableResolution,
) (*plan.ObjectRef, *plan.TableDef, error)

func binaryProtocolPrepareParamKind(
	mysqlType defines.MysqlType,
	isUnsigned bool,
	value []byte,
) types.StringConversionKind {
	switch mysqlType {
	case defines.MYSQL_TYPE_TINY:
		// The binary protocol has no usable Boolean parameter type. Go's
		// database/sql MySQL driver sends bool values as signed TINY 0/1, while
		// other clients can use TINY for integers. Preserve unsigned and other
		// TINY values as integers and restore the driver's bool values.
		if !isUnsigned && (bytes.Equal(value, []byte("0")) || bytes.Equal(value, []byte("1"))) {
			return types.StringConversionBoolean
		}
		return types.StringConversionInteger
	case defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_INT24,
		defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_LONGLONG, defines.MYSQL_TYPE_BIT,
		defines.MYSQL_TYPE_YEAR:
		return types.StringConversionInteger
	case defines.MYSQL_TYPE_FLOAT, defines.MYSQL_TYPE_DOUBLE:
		return types.StringConversionFloat
	case defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
		return types.StringConversionDecimal
	default:
		return types.StringConversionString
	}
}

// preparedBinaryIntegerCastDiagnosticFree proves direct implicit integer
// casts, including a composite-key serial whose every argument is such a
// cast. Serializing already typed integers adds no SQL conversion diagnostic;
// the actual query still evaluates the serial expression and propagates its
// errors. Any unsupported argument leaves the whole candidate to the normal
// isolated probe.
func preparedBinaryIntegerCastDiagnosticFree(
	prepareStmt *PrepareStmt, expr *plan.Expr, binaryExecute bool,
) bool {
	if expr != nil {
		if fn := expr.GetF(); fn != nil && fn.Func != nil &&
			(fn.Func.Obj == function.SerialFunctionEncodeID ||
				fn.Func.Obj == function.SerialFullFunctionEncodeID) {
			if len(fn.Args) == 0 {
				return false
			}
			for _, arg := range fn.Args {
				if !preparedDirectBinaryIntegerCastDiagnosticFree(prepareStmt, arg, binaryExecute) {
					return false
				}
			}
			return true
		}
	}
	return preparedDirectBinaryIntegerCastDiagnosticFree(prepareStmt, expr, binaryExecute)
}

// ParseExecuteData has already decoded the integer packet and normalized its
// bytes. Long data is excluded because it bypasses that decoder. Width and sign
// suffice for widening; signed narrowing also checks the current decoded value.
// Unsupported provenance or a range miss stays with the isolated probe.
func preparedDirectBinaryIntegerCastDiagnosticFree(
	prepareStmt *PrepareStmt, expr *plan.Expr, binaryExecute bool,
) bool {
	if !binaryExecute || prepareStmt == nil || prepareStmt.params == nil {
		return false
	}
	position, target, ok := plan2.PreparedDirectImplicitIntegerCastParam(expr)
	if !ok || int(position) >= prepareStmt.params.Length() || int(position)*2+1 >= len(prepareStmt.ParamTypes) {
		return false
	}
	if _, longData := prepareStmt.getFromSendLongData[int(position)]; longData {
		return false
	}
	var sourceBytes int
	switch defines.MysqlType(prepareStmt.ParamTypes[int(position)*2]) {
	case defines.MYSQL_TYPE_SHORT:
		sourceBytes = 2
	case defines.MYSQL_TYPE_LONG:
		sourceBytes = 4
	case defines.MYSQL_TYPE_LONGLONG:
		sourceBytes = 8
	default:
		return false
	}
	sourceUnsigned := prepareStmt.ParamTypes[int(position)*2+1]&0x80 != 0
	if !target.IsInteger() || sourceUnsigned != target.IsUnsignedInt() {
		return false
	}
	if target.TypeLen() >= sourceBytes {
		return true
	}
	if !target.IsSignedInt() {
		return false
	}
	if prepareStmt.params.GetNulls().Contains(uint64(position)) {
		return true
	}
	_, err := strconv.ParseInt(string(prepareStmt.params.GetBytesAt(int(position))), 10, target.TypeLen()*8)
	return err == nil
}

// binaryProtocolPrepareParamConcreteType retains the protocol's SQL domain
// for direct JSON-comparison parameters and domains whose distinction must
// survive the text transport. The text vector is only a transport
// representation; using it as the semantic type would turn TINYINT 0/1 into
// Boolean guesses and would erase JSON, temporal, or ENUM domains.
func binaryProtocolPrepareParamConcreteType(
	mysqlType defines.MysqlType,
	isUnsigned bool,
) (types.T, bool) {
	signed := func(signedType, unsignedType types.T) types.T {
		if isUnsigned {
			return unsignedType
		}
		return signedType
	}
	switch mysqlType {
	case defines.MYSQL_TYPE_TINY:
		return signed(types.T_int8, types.T_uint8), true
	case defines.MYSQL_TYPE_SHORT:
		return signed(types.T_int16, types.T_uint16), true
	case defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG:
		return signed(types.T_int32, types.T_uint32), true
	case defines.MYSQL_TYPE_LONGLONG:
		return signed(types.T_int64, types.T_uint64), true
	case defines.MYSQL_TYPE_BIT:
		// Unsigned is a numeric attribute, not permission to erase BIT's
		// opaque width-dependent domain on a direct MEMBER OF operand.
		return types.T_bit, true
	case defines.MYSQL_TYPE_YEAR:
		return types.T_year, true
	case defines.MYSQL_TYPE_FLOAT:
		return types.T_float32, true
	case defines.MYSQL_TYPE_DOUBLE:
		return types.T_float64, true
	case defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
		return types.T_decimal256, true
	case defines.MYSQL_TYPE_VARCHAR, defines.MYSQL_TYPE_VAR_STRING,
		defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_SET:
		return types.T_text, true
	case defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TINY_BLOB,
		defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB:
		return types.T_blob, true
	case defines.MYSQL_TYPE_JSON:
		return types.T_json, true
	case defines.MYSQL_TYPE_DATE:
		return types.T_date, true
	case defines.MYSQL_TYPE_TIME:
		return types.T_time, true
	case defines.MYSQL_TYPE_DATETIME:
		return types.T_datetime, true
	case defines.MYSQL_TYPE_TIMESTAMP:
		return types.T_timestamp, true
	case defines.MYSQL_TYPE_ENUM:
		return types.T_enum, true
	case defines.MYSQL_TYPE_GEOMETRY:
		return types.T_geometry, true
	case defines.MYSQL_TYPE_UUID:
		return types.T_uuid, true
	default:
		return types.T_any, false
	}
}

// binaryProtocolPrepareParamIsBinaryString identifies protocol domains whose
// payload is an opaque byte string rather than a character string.  The
// binary-string sidecar is intentionally independent from the conversion kind so
// a BLOB value cannot be reparsed as a numeric or JSON text value.
func binaryProtocolPrepareParamIsBinaryString(mysqlType defines.MysqlType) bool {
	switch mysqlType {
	case defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TINY_BLOB,
		defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB:
		return true
	default:
		return false
	}
}

// preparedFixedIntegerParamPositions returns static execute-time metadata for
// one prepared-plan generation. LIMIT/OFFSET and LAG/LEAD offsets have the
// same fixed unsigned-integer contract, so retain one sorted position list for
// all binary execute-time consumers.
func preparedFixedIntegerParamPositions(preparePlan *plan2.Plan) ([]int32, bool, bool) {
	paginationPositions := plan2.PreparedPaginationParamPositions(preparePlan)
	lagLeadPositions := plan2.PreparedLagLeadParamPositions(preparePlan)
	fixedIntegerPositions := append(paginationPositions, lagLeadPositions...)
	slices.Sort(fixedIntegerPositions)
	return fixedIntegerPositions, len(paginationPositions) > 0, len(lagLeadPositions) > 0
}

func (prepareStmt *PrepareStmt) refreshFixedIntegerParamPositions(preparePlan *plan2.Plan) {
	prepareStmt.fixedIntegerParamPositions,
		prepareStmt.hasPaginationParams,
		prepareStmt.hasLagLeadParams = preparedFixedIntegerParamPositions(preparePlan)
}

func binaryProtocolPrepareParamType(
	mysqlType defines.MysqlType,
	isUnsigned bool,
	value []byte,
) (types.Type, bool) {
	runtimeType, _, _, _, ok := binaryProtocolPrepareParamDomains(mysqlType, isUnsigned, string(value))
	// Temporal packet types are concrete protocol domains, but they must not
	// become a statement-wide runtime category.  Consumers such as INET_NTOA
	// receive the concrete source through their local hint instead.
	if binaryProtocolTemporalMysqlType(mysqlType) {
		runtimeType = types.T_text.ToType()
	}
	return runtimeType, ok
}

func binaryProtocolTemporalMysqlType(mysqlType defines.MysqlType) bool {
	switch mysqlType {
	case defines.MYSQL_TYPE_DATE, defines.MYSQL_TYPE_TIME,
		defines.MYSQL_TYPE_DATETIME, defines.MYSQL_TYPE_TIMESTAMP:
		return true
	default:
		return false
	}
}

func binaryProtocolTemporalParamType(oid types.T, value string) types.Type {
	typ := oid.ToType()
	if dot := strings.LastIndexByte(value, '.'); dot >= 0 {
		scale := len(value) - dot - 1
		if scale > 0 && scale <= 6 {
			typ.Scale = int32(scale)
		}
	}
	return typ
}

func binaryProtocolPrepareParamDomains(
	mysqlType defines.MysqlType,
	isUnsigned bool,
	value string,
) (
	runtimeType, directResultType types.Type,
	materializedValue string,
	hasDirectResultType, ok bool,
) {
	signed := func(signedType, unsignedType types.T) types.Type {
		if isUnsigned {
			return unsignedType.ToType()
		}
		return signedType.ToType()
	}
	switch mysqlType {
	case defines.MYSQL_TYPE_TINY:
		return signed(types.T_int8, types.T_uint8), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_SHORT:
		return signed(types.T_int16, types.T_uint16), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG:
		return signed(types.T_int32, types.T_uint32), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_LONGLONG:
		return signed(types.T_int64, types.T_uint64), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_BIT:
		// MYSQL_TYPE_BIT carries an opaque bit-domain value.  The protocol's
		// unsigned flag describes its wire integer encoding, not a semantic
		// conversion to UINT64.  Keep BIT stable for prepared-plan rebinding so
		// CONV/BIN and other BIT-aware consumers receive the same domain for
		// both flag variants.
		return types.T_bit.ToType(), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_YEAR:
		return types.T_year.ToType(), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_FLOAT:
		return types.T_float32.ToType(), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_DOUBLE:
		return types.T_float64.ToType(), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
		normalized, visible, canonical, valid := plan2.PreparedDecimalRuntimeDomains(value)
		return normalized, visible, canonical, valid, valid
	case defines.MYSQL_TYPE_DATE:
		return types.T_date.ToType(), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_TIME:
		return binaryProtocolTemporalParamType(types.T_time, value), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_DATETIME:
		return binaryProtocolTemporalParamType(types.T_datetime, value), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_TIMESTAMP:
		return binaryProtocolTemporalParamType(types.T_timestamp, value), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_NULL:
		// Keep NULL on the prepared plan's original domain.  The next execute
		// packet may carry a concrete type and will specialize it then.
		return types.Type{}, types.Type{}, "", false, false
	case defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_MEDIUM_BLOB,
		defines.MYSQL_TYPE_LONG_BLOB, defines.MYSQL_TYPE_BLOB:
		// COM_STMT has no character-set field for parameter values. Clients use
		// the BLOB family for byte slices and the STRING family for text, so keep
		// that only available domain distinction through specialization and the
		// Process binary-string sidecar.
		return types.T_blob.ToType(), types.Type{}, "", false, true
	case defines.MYSQL_TYPE_ENUM:
		// ENUM values are length-encoded strings on the wire, but ENUM is a
		// distinct SQL domain. Preserve it so consumers that reject implicit
		// stringification (for example JSON_STORAGE) can fail closed.
		return types.T_enum.ToType(), types.Type{}, "", false, true
	default:
		return types.T_text.ToType(), types.Type{}, "", false, true
	}
}

// binaryProtocolInetNtoaSourceType keeps protocol source domains local to the
// INET_NTOA consumer. COM_STMT_EXECUTE values otherwise share one ParamValue
// runtime category with every other expression in the statement; publishing a
// JSON or temporal RuntimeType here would make unrelated arithmetic,
// concatenation, and comparisons inherit INET_NTOA's coercion rules.
func binaryProtocolInetNtoaSourceType(
	mysqlType defines.MysqlType,
	value string,
) (types.Type, bool) {
	switch mysqlType {
	case defines.MYSQL_TYPE_JSON:
		return types.T_json.ToType(), true
	case defines.MYSQL_TYPE_DATE:
		return types.T_date.ToType(), true
	case defines.MYSQL_TYPE_TIME:
		return binaryProtocolTemporalParamType(types.T_time, value), true
	case defines.MYSQL_TYPE_DATETIME:
		return binaryProtocolTemporalParamType(types.T_datetime, value), true
	case defines.MYSQL_TYPE_TIMESTAMP:
		return binaryProtocolTemporalParamType(types.T_timestamp, value), true
	default:
		return types.Type{}, false
	}
}

func invalidBinaryDecimalParameter(ctx context.Context, value any) error {
	length := 0
	switch value := value.(type) {
	case string:
		length = len(value)
	case []byte:
		length = len(value)
	}
	return moerr.NewInvalidInputf(
		ctx, "binary DECIMAL parameter (%d bytes) exceeds DECIMAL(76) or has invalid syntax", length)
}

func initExecuteStmtParamWithResolverInSession(
	execCtx *ExecCtx,
	owner *Session,
	executionSes FeSession,
	cwft *TxnComputationWrapper,
	execPlan *plan.Execute,
	stmtName string,
	resolve preparedSchemaResolver, planningContext plan2.CompilerContext,
) (_ *compile.Compile, _ *plan.Plan, _ tree.Statement, _ string, _ bool, _ error) {
	reqCtx := execCtx.reqCtx
	if execPlan != nil { // binary protocol, don't have to buildplan, execPlan is nil
		stmtName = execPlan.GetName()
	}
	prepareStmt, err := owner.GetPrepareStmt(reqCtx, stmtName)
	if err != nil {
		return nil, nil, nil, "", false, err
	}
	if prepareStmt.longDataErr != nil {
		return nil, nil, nil, "", false, prepareStmt.longDataErr
	}
	cwft.preparedStmt = prepareStmt
	// Carry the binding database through execute-time authorization, lifecycle
	// admission, and ownership cleanup. All three must address the same object.
	execCtx.effectiveTxnDefaultDatabase = prepareStmt.defaultDatabase
	originSQL := prepareStmt.Sql
	preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare()
	executionPlan := preparePlan.Plan
	groupConcatMaxLenFloor := prepareStmt.groupConcatMaxLenFloor
	hasPreparedGroupConcat := preparedPlanContainsGroupConcat(executionPlan)
	if hasPreparedGroupConcat {
		groupConcatMaxLenFloor, err = preparedGroupConcatMaxLenFloor(
			reqCtx, owner, prepareStmt)
		if err != nil {
			return nil, nil, nil, "", false, err
		}
	}
	previousGroupConcatMaxLenFloor := prepareStmt.groupConcatMaxLenFloor
	currentSQLMode := sessionSQLMode(owner)
	currentNativeMode := mysql.HasMatrixOneNativeSQLMode(currentSQLMode)
	currentOnlyFullGroupBy := mysql.HasSQLMode(currentSQLMode, "ONLY_FULL_GROUP_BY")
	currentBoolSumAvg := mysql.HasEnableBoolSumAvgSQLMode(currentSQLMode)
	currentNoUnsignedSubtraction := mysql.HasSQLMode(currentSQLMode, "NO_UNSIGNED_SUBTRACTION")
	currentDivPrecisionIncrement := owner.currentDivPrecisionIncrement()
	reqCtx = function.WithNoUnsignedSubtraction(reqCtx, currentNoUnsignedSubtraction)
	reqCtx = function.WithDivPrecisionIncrement(reqCtx, int32(currentDivPrecisionIncrement))

	// TODO check if schema change, obj.Obj is zero all the time in 0.6
	eng := cwft.proc.Base.SessionInfo.StorageEngine
	catalogCache := eng.(*disttae.Engine).GetLatestCatalogCache()

	currentTempTableVersion := owner.GetTempTableVersion()
	currentDDLVersion := owner.getDDLVersion()
	change := prepareStmt.tempTableVersion != currentTempTableVersion ||
		prepareStmt.ddlVersion != currentDDLVersion
	routineChanged, routineErr := validateRoutinePlanDependencies(reqCtx, executionSes, executionPlan)
	if routineErr != nil {
		return nil, nil, nil, "", false, routineErr
	}
	change = change || routineChanged
	var preparedMetadataTS timestamp.Timestamp
	if catalogCache != nil {
		preparedMetadataTS = catalogCache.GetPreparedMetadataTS()
	}
	validateSubscriptions := preparedSubscriptionsNeedValidation(
		preparedMetadataTS, prepareStmt.Ts, prepareStmt.preparedMetadataCheckTS)
	validateNamedSnapshots := preparedNamedSnapshotsNeedValidation(
		preparePlan.GetSchemas(), preparedMetadataTS, prepareStmt.Ts, prepareStmt.preparedMetadataCheckTS)
	if validateNamedSnapshots {
		change = true
	}
	// A prepared EXPLAIN EXECUTE embeds another mutable prepared handle. Its
	// cached query alone cannot prove the current AST/plan binding or grants.
	if inner := unwrapExecutableExplainStatement(prepareStmt.PrepareStmt); inner != prepareStmt.PrepareStmt {
		if _, execute := inner.(*tree.Execute); execute {
			change = true
		}
	}
	// The direct-user exception is a binding-time decision. A procedure can
	// execute its caller's retained handle in a background session, so its
	// cached logical plan must not cross that execution-scope boundary.
	rebuildEveryExecute := !preparedLogicalPlanReusable(prepareStmt.PrepareStmt, executionPlan) ||
		prepareStmt.directIndexReadAdmitted && executionSes.IsBackgroundSession()
	schemaChanged, schemasValidated, err := validateCapturedPrepareSchemas(
		owner.GetAccountId(), preparePlan.GetSchemas(), resolve, planningContext, catalogCache,
		prepareStmt.Ts, validateSubscriptions, rebuildEveryExecute)
	if err != nil {
		return nil, nil, nil, "", false, err
	}
	change = change || schemaChanged
	if schemasValidated && !change && validateSubscriptions {
		// The validations above resolved metadata through the EXECUTING
		// transaction, whose snapshot can sit below the shared catalog-cache
		// watermark (a repeatable-read transaction opened before a metadata
		// change). Cap the checked watermark at that transaction's own
		// snapshot so a later execution revalidates the newer metadata.
		prepareStmt.preparedMetadataCheckTS = metadataCheckedThrough(
			preparedMetadataTS, currentTxnSnapshotTSForProcess(cwft.proc))
	}

	// These DDL plans cache catalog state that is not represented by a table
	// schema version. CREATE PITR stores account/database/table IDs, while DROP
	// DATABASE validates publication rows. Refresh them on every EXECUTE so a
	// catalog change between PREPARE and EXECUTE cannot bypass validation or
	// persist a stale object ID.
	if preparedDDLNeedsCatalogRefresh(prepareStmt.PrepareStmt) {
		change = true
	}

	// Some plans depend on execution-time state that schema versions do not
	// represent. FK-sensitive plans observe the current foreign_key_checks
	// value, while subscription metadata plans expand the current visible
	// subscription set. Rebuild both classes on every EXECUTE.
	viewModeMismatch := false
	if !prepareStmt.viewMetadataFeatureFree && !isViewMetadataFeatureFree(prepareStmt.PrepareStmt, executionPlan) {
		currentViewMode, modeErr := statementViewMetadataMode(reqCtx, owner)
		if modeErr != nil {
			return nil, nil, nil, "", false, modeErr
		}
		viewModeMismatch = !prepareStmt.viewMetadataMode.IsValid() ||
			prepareStmt.viewMetadataMode != currentViewMode
	}
	modeMismatch := prepareStmt.NativeMode != currentNativeMode ||
		prepareStmt.sqlModeFlagsSet && (prepareStmt.OnlyFullGroupBy != currentOnlyFullGroupBy ||
			prepareStmt.BoolSumAvg != currentBoolSumAvg ||
			prepareStmt.NoUnsignedSubtraction != currentNoUnsignedSubtraction) ||
		prepareStmt.divPrecisionIncrementSet &&
			prepareStmt.divPrecisionIncrement != currentDivPrecisionIncrement ||
		viewModeMismatch
	protocolVersion := currentProtocolVersion(cwft.proc)
	protocolMismatch := prepareStmt.protocolVersion != 0 &&
		prepareStmt.protocolVersion != protocolVersion
	needRebuild := prepareStmt.needsRebuild ||
		preparePlanNeedsRebuild(change, modeMismatch, protocolMismatch) || rebuildEveryExecute ||
		!reusablePlanGenerationSupported(cwft.proc)
	if !needRebuild {
		// Compare against the installed specialization that may actually be
		// reused, including its captured counts and executable join strategy.
		candidate := executionPlan
		if executionPlan.GetQuery() != nil && len(preparePlan.ParamTypes) > 0 && prepareStmt.runtimePlan != nil {
			candidate = prepareStmt.runtimePlan
		}
		statsChanged, err := plan2.CachedPlanStatsChanged(candidate, planningContext)
		if err != nil {
			prepareStmt.needsRebuild = true
			return nil, nil, nil, "", false, err
		}
		needRebuild = statsChanged
	}
	cwft.planGenerationReused = !needRebuild
	fieldTypes := prepareStmt.fieldTypes
	temporalTypes := prepareStmt.temporalTypes
	// Session DDL and temporary-table revisions conservatively invalidate plans,
	// not SQL type history. Reset for changed captured table/routine dependencies or
	// type-affecting mode/protocol changes. Rebinding may discover a different
	// dependency (e.g. a temporary table shadow), checked before publication.
	boolModeMismatch := prepareStmt.sqlModeFlagsSet && prepareStmt.BoolSumAvg != currentBoolSumAvg
	numericModeMismatch := boolModeMismatch ||
		prepareStmt.sqlModeFlagsSet && prepareStmt.NoUnsignedSubtraction != currentNoUnsignedSubtraction ||
		prepareStmt.divPrecisionIncrementSet && prepareStmt.divPrecisionIncrement != currentDivPrecisionIncrement
	resetTemporalTypes := schemaChanged || routineChanged || prepareStmt.NativeMode != currentNativeMode || protocolMismatch || viewModeMismatch || prepareStmt.temporalTypesResetPending
	if resetTemporalTypes {
		temporalTypes = nil
	}
	resetFieldTypes := schemaChanged || routineChanged || prepareStmt.NativeMode != currentNativeMode || protocolMismatch || viewModeMismatch || prepareStmt.fieldTypesResetPending
	if resetFieldTypes {
		fieldTypes = nil
	}
	var previousNumericContext context.Context
	if numericModeMismatch && fieldTypes != nil {
		previousNumericContext = function.WithNoUnsignedSubtraction(reqCtx, prepareStmt.NoUnsignedSubtraction)
		previousNumericContext = function.WithDivPrecisionIncrement(previousNumericContext, int32(prepareStmt.divPrecisionIncrement))
	}
	var pendingGroupConcatColDefData [][]byte
	pendingGroupConcatColDefDataSet := false
	rebuildCommitted := false
	rebuildPublished := false
	defer func() {
		if rebuildCommitted && !rebuildPublished {
			// A rebuilt plan may be visible before execute-time parameter binding
			// finishes. Keep the generation dirty until its metadata and all
			// execution state are published together, so a rejected execute cannot
			// pair the new plan with the previous wire metadata.
			prepareStmt.needsRebuild = true
			prepareStmt.compileNeedsRebuild = true
			if resetFieldTypes {
				prepareStmt.fieldTypesResetPending = true
			}
			if resetTemporalTypes {
				prepareStmt.temporalTypesResetPending = true
			}
		}
	}()

	// Rebuild the plan when catalog schema, session temporary-table name
	// resolution, FK-check state, protocol, or compatibility mode changed. The
	// rollout gate also forces a current-transaction plan until every lock owner
	// understands the plan-generation snapshot wire contract.
	if needRebuild {
		execCtx.directIndexReadAdmitted = false
		newPlan, err := rebuildPreparePlan(execCtx, executionSes, prepareStmt, buildPlan)
		if err != nil {
			return nil, nil, nil, "", false, err
		}
		prepareTs := currentTxnSnapshotTSForProcess(cwft.proc)
		newPreparePlan := newPlan.GetDcl().GetPrepare()
		if preparedFieldDependenciesChanged(preparePlan.GetSchemas(), newPreparePlan.GetSchemas()) {
			resetFieldTypes = true
			fieldTypes = nil
			resetTemporalTypes = true
			temporalTypes = nil
		}
		var txnHaveDDL bool
		switch prepareStmt.PrepareStmt.(type) {
		case *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
			txnHaveDDL = sessionTxnHaveDDL(executionSes)
		}
		columns := getPreparedResultColumnsFromPlanWithGroupConcatMaxLen(
			prepareStmt.PrepareStmt, newPlan, txnHaveDDL, groupConcatMaxLenFloor)
		resper := execCtx.resper
		if executionSes.IsBackgroundSession() {
			resper = owner.GetResponser()
		}
		newColDefData, err := makeStatementColumnDefData(reqCtx, resper.MysqlRrWr(), prepareStmt.PrepareStmt, columns, directIntegerResultLengths(prepareStmt.PrepareStmt, columns)...)
		if err != nil {
			return nil, nil, nil, "", false, err
		}

		preparePlan = newPreparePlan
		executionPlan = preparePlan.Plan
		prepareStmt.PreparePlan = newPlan
		prepareStmt.directIndexReadAdmitted = execCtx.directIndexReadAdmitted
		newViewFeatureFree := isViewMetadataFeatureFree(prepareStmt.PrepareStmt, executionPlan)
		newViewMode := frozenViewMetadataMode(reqCtx, owner)
		if !newViewFeatureFree && !newViewMode.IsValid() {
			var modeErr error
			newViewMode, modeErr = statementViewMetadataMode(reqCtx, owner)
			if modeErr != nil {
				return nil, nil, nil, "", false, modeErr
			}
		}
		prepareStmt.viewMetadataFeatureFree = newViewFeatureFree
		prepareStmt.viewMetadataMode = newViewMode
		rebuildCommitted = true
		prepareStmt.directResultParamPositions = plan2.PreparedPlanDirectResultParamPositions(executionPlan)
		prepareStmt.jsonComparisonParamPositions =
			plan2.PreparedJSONComparisonParamPositions(executionPlan)
		prepareStmt.jsonMemberOfParamPositions =
			plan2.PreparedJSONMemberOfParamPositions(executionPlan)
		prepareStmt.numericOverloadParamPositions = plan2.PreparedPlanNumericFallbackParamPositions(
			newPreparePlan.Plan)
		prepareStmt.bitCountOverloadParamPositions = plan2.PreparedPlanBitCountFallbackParamPositions(
			newPreparePlan.Plan)
		prepareStmt.refreshGenerateSeriesParamMetadata(newPreparePlan.Plan)
		prepareStmt.conversionParamPositions = plan2.PreparedPlanConversionParamPositions(
			newPreparePlan.Plan)
		prepareStmt.inetNtoaParamPositions = plan2.PreparedPlanInetNtoaParamPositions(
			newPreparePlan.Plan)
		// Parameter type evolution belongs to one prepared-plan generation. The
		// rebuilt plan has resolved against fresh metadata and must not inherit a
		// numeric BIT_COUNT category selected by the preceding generation.
		prepareStmt.bitCountNumericParamTypes = nil
		prepareStmt.refreshFixedIntegerParamPositions(newPreparePlan.Plan)
		if hasPreparedGroupConcat {
			pendingGroupConcatColDefData = newColDefData
			pendingGroupConcatColDefDataSet = true
		} else {
			prepareStmt.ColDefData = newColDefData
			if execCtx.input != nil && execCtx.input.isBinaryProtExecute {
				execCtx.prepareColDef = newColDefData
			}
		}
		prepareStmt.NativeMode = currentNativeMode
		prepareStmt.OnlyFullGroupBy = currentOnlyFullGroupBy
		prepareStmt.Ts = prepareTs
		prepareStmt.tempTableVersion = currentTempTableVersion
		prepareStmt.ddlVersion = currentDDLVersion
		// The rebuilt plan resolved metadata through the EXECUTING transaction,
		// whose snapshot can sit below the shared catalog-cache watermark (a
		// repeatable-read transaction opened before a metadata change). Cap the
		// checked watermark at that transaction's own snapshot so a later
		// execution revalidates the newer metadata.
		prepareStmt.preparedMetadataCheckTS = metadataCheckedThrough(
			preparedMetadataTS, prepareTs)
		prepareStmt.protocolVersion = protocolVersion
		prepareStmt.needsRebuild = false
	}
	if !needRebuild && hasPreparedGroupConcat && groupConcatMaxLenFloor > previousGroupConcatMaxLenFloor {
		// Keep the cached COM_STMT_PREPARE metadata in sync with the monotonic
		// execution floor. The current execution gets the same bytes immediately;
		// later executions start from the widened owner metadata.
		if prepareStmt.ColDefData != nil && executionPlan.GetQuery() != nil {
			columns := getPreparedResultColumnsForWithGroupConcatMaxLen(
				prepareStmt.PrepareStmt, executionPlan, sessionTxnHaveDDL(executionSes),
				groupConcatMaxLenFloor)
			resper := execCtx.resper
			if executionSes.IsBackgroundSession() {
				resper = owner.GetResponser()
			}
			newColDefData, metadataErr := makeStatementColumnDefData(reqCtx, resper.MysqlRrWr(), prepareStmt.PrepareStmt, columns, directIntegerResultLengths(prepareStmt.PrepareStmt, columns)...)
			if metadataErr != nil {
				return nil, nil, nil, "", false, metadataErr
			}
			pendingGroupConcatColDefData = newColDefData
			pendingGroupConcatColDefDataSet = true
		}
	}

	numParams := len(preparePlan.ParamTypes)
	binaryExecute := execCtx.input != nil && execCtx.input.isBinaryProtExecute
	sourceBindingQuery := executionPlan.GetQuery() != nil && numParams > 0
	// Recreate the cached compile only when a plan dependency changed or an
	// execution-time retry proved that its physical topology was stale.
	// Otherwise the cached compile is reused as-is: Compile.Reset clears
	// the per-execution state, including the pipeline edges' terminal state
	// (see Scope.resetForReuse), so reuse is safe and avoids the
	// per-execution recompilation overhead that regressed TPCC. A plain nil
	// cache means the statement is not eligible for prepare-time compile (e.g.
	// AP query); compileNeedsRebuild distinguishes a released stale cache that
	// should be recreated once scheduling permits it.
	// See: https://github.com/matrixorigin/matrixone/issues/25614
	if needRebuild {
		prepareStmt.clearRuntimeSpecializationCache()
	}
	if needRebuild && prepareStmt.compile != nil {
		prepareStmt.compile.FreeOperator()
		prepareStmt.compile.SetIsPrepare(false)
		prepareStmt.compile.Release()
		prepareStmt.compile = nil
		prepareStmt.compileNeedsRebuild = true
	}

	if prepareStmt.compileNeedsRebuild && !sourceBindingQuery {
		executionIntent := querySchedulingIntentForStatementWithSQLMode(
			owner, originSQL, prepareStmt.schedulingSQLMode)
		if !executionSes.IsBackgroundSession() && !executionIntent.Explicit &&
			!(prepareStmt.viewMetadataMode == ViewMetadataModeDerived && !prepareStmt.viewMetadataFeatureFree) &&
			cwft.viewMetadataReq == nil {
			if _, ok := preparePlan.Plan.Plan.(*plan.Plan_Query); ok &&
				planReuseWithViewMode(false, preparePlan.Plan, preparedPhysicalCompile, prepareStmt.viewMetadataMode).reusable {
				// Prepare-time compiles are cached and must not retain a statement-owned trace.
				// The execution path attaches the current wrapper trace after cache retrieval.
				comp, err := createCompile(
					execCtx,
					executionSes,
					cwft.proc,
					prepareStmt.defaultDatabase,
					true,
					originSQL,
					originSQL,
					&prepareStmt.schedulingSQLMode,
					prepareStmt.PrepareStmt,
					preparePlan.Plan,
					&prepareStmt.Ts,
					cwft.planGenerationReused,
					owner.GetOutputCallback(execCtx),
					true,
					nil,
					nil,
					groupConcatMaxLenFloor,
					nil,
					&prepareStmt.legacyRadixBinding,
				)
				if err != nil {
					if !moerr.IsMoErrCode(err, moerr.ErrCantCompileForPrepare) {
						return nil, nil, nil, "", false, err
					}
				}
				// do not save ap query now()
				if comp != nil && !comp.IsTpQuery() {
					comp.SetIsPrepare(false)
					comp.Release()
					comp = nil
				}
				prepareStmt.compile = comp
			}
			prepareStmt.compileNeedsRebuild = false
		}
	}
	if prepareStmt.percentileParamPlan != executionPlan {
		prepareStmt.percentileParamPlan = executionPlan
		prepareStmt.hasPercentileParams = plan2.PreparedPlanHasPercentileParams(executionPlan)
	}
	if prepareStmt.ewmParamPlan != executionPlan {
		prepareStmt.ewmParamPlan = executionPlan
		prepareStmt.hasEwmParams = plan2.PreparedPlanHasEwmParams(executionPlan)
	}
	cwft.paramVals = nil
	if prepareStmt.params != nil && prepareStmt.params.Length() > 0 { // use binary protocol
		if prepareStmt.params.Length() != numParams {
			return nil, nil, nil, originSQL, false, moerr.NewWrongArguments(reqCtx, "EXECUTE")
		}
		paramCount := prepareStmt.params.Length()
		if cap(prepareStmt.paramKinds) < paramCount {
			prepareStmt.paramKinds = make([]types.StringConversionKind, paramCount)
		} else {
			prepareStmt.paramKinds = prepareStmt.paramKinds[:paramCount]
			clear(prepareStmt.paramKinds)
		}
		for i := 0; i < paramCount && i*2+1 < len(prepareStmt.ParamTypes); i++ {
			mysqlType := defines.MysqlType(prepareStmt.ParamTypes[i*2])
			isUnsigned := prepareStmt.ParamTypes[i*2+1]&0x80 != 0
			kind := binaryProtocolPrepareParamKind(
				mysqlType, isUnsigned, prepareStmt.params.GetRawBytesAt(i))
			if _, relevant := slices.BinarySearch(
				prepareStmt.jsonComparisonParamPositions, int32(i)); relevant {
				_, memberOfParam := slices.BinarySearch(
					prepareStmt.jsonMemberOfParamPositions, int32(i))
				concreteType, supported := binaryProtocolPrepareParamConcreteType(mysqlType, isUnsigned)
				if !supported {
					concreteType = types.T_text
				}
				// Generic JSON comparisons retain their legacy Boolean, Decimal,
				// and text conversion paths. MEMBER OF has its own protocol-domain
				// contract and must not inherit those fallbacks.
				if preparedJSONConcreteTypeAllowed(concreteType, kind, memberOfParam) {
					if expectedKind, supported := types.StringConversionKindForType(concreteType); supported {
						// For JSON comparison operands, the protocol type is the
						// source of truth. In particular, TINYINT 0/1 must not inherit
						// the generic driver Boolean compatibility heuristic.
						kind = expectedKind
					}
				}
			}
			prepareStmt.paramKinds[i] = kind
		}
		cwft.proc.SetPrepareParams(prepareStmt.params)
		cwft.proc.SetPrepareParamsStringSource(types.StringSourceCOMStmt)
		cwft.paramVals, err = preparedParamValues(cwft.proc, &prepareStmt.paramValues, prepareStmt.ParamTypes, prepareStmt.paramKinds,
			prepareStmt.inetNtoaParamPositions, prepareStmt.temporalRuntimeParamPositions)
		if err != nil {
			return nil, nil, nil, originSQL, false, err
		}
		if !sourceBindingQuery {
			prepareStmt.applyBitCountNumericRuntimeTypes(cwft.paramVals)
		}
	} else if execPlan != nil && len(execPlan.Args) > 0 {
		if len(execPlan.Args) != numParams {
			return nil, nil, nil, originSQL, false, moerr.NewWrongArguments(reqCtx, "EXECUTE")
		}
		showPublicationPatternPositions := []int32(nil)
		if show, ok := prepareStmt.PrepareStmt.(*tree.ShowPublications); ok && show.Like != nil {
			if _, parameterized := show.Like.Right.(*tree.ParamExpr); parameterized {
				showPublicationPatternPositions = []int32{0}
			}
		}
		params, paramVals, paramIsBin, _, _, _, err := buildExecuteUserParamsInto(
			&prepareStmt.userParams, cwft.proc, executionSes.GetTxnCompileCtx().ResolveVariablePrepareParamKind, execPlan.Args, prepareStmt.jsonComparisonParamPositions,
			prepareStmt.jsonMemberOfParamPositions, prepareStmt.inetNtoaParamPositions, showPublicationPatternPositions)
		if err != nil {
			return nil, nil, nil, originSQL, false, err
		}
		// The statement owns the parameters; the process borrows them.
		cwft.proc.SetPrepareParamsWithIsBin(params, paramIsBin)
		prepareStmt.userParams.lend(cwft.proc)
		cwft.proc.SetPrepareParamsStringSource(types.StringSourceSQLPrepare)
		cwft.paramVals = paramVals
		if !sourceBindingQuery {
			applyPreparedConversionRuntimeTypes(cwft.paramVals, prepareStmt.conversionParamPositions)
			prepareStmt.applyBitCountNumericRuntimeTypes(cwft.paramVals)
		}
	} else {
		if numParams > 0 {
			return nil, nil, nil, originSQL, false, moerr.NewWrongArguments(reqCtx, "EXECUTE")
		}
	}
	if err = plan2.ValidatePreparedWindowParams(reqCtx, preparePlan.Plan, cwft.paramVals); err != nil {
		return nil, nil, nil, originSQL, false, err
	}
	if prepareStmt.hasPaginationParams {
		if err = plan2.ValidatePreparedPaginationParams(reqCtx, preparePlan.Plan, cwft.paramVals); err != nil {
			return nil, nil, nil, originSQL, false, err
		}
	}
	if prepareStmt.hasPaginationParams || prepareStmt.hasLagLeadParams {
		if err = normalizePreparedOffsetBooleans(cwft.proc, prepareStmt.fixedIntegerParamPositions, cwft.paramVals); err != nil {
			return nil, nil, nil, originSQL, false, err
		}
	}
	if !sourceBindingQuery && len(cwft.paramVals) > 0 {
		// Statements that are not re-bound per execution (DDL, SET, SHOW, ...)
		// still read their parameters with source types. A parameter whose
		// source type cannot be determined keeps the TEXT transport.
		if bindings, bindErr := preparedExecutionBindingsInto(reqCtx, &prepareStmt.bindings, cwft.paramVals, prepareStmt.ParamTypes, nil); bindErr == nil {
			if err = installTypedPrepareParams(cwft.proc, bindings, &prepareStmt.typedParams); err != nil {
				return nil, nil, nil, originSQL, false, err
			}
		}
	}
	runtimePlanApplied := false
	var cachedRuntimeCompile *compile.Compile
	var runtimeColDefData [][]byte
	if sourceBindingQuery {
		prepareStmt.rememberBitCountSourceTypes(cwft.paramVals)
		cwft.paramBindings, err = preparedExecutionBindingsInto(reqCtx, &prepareStmt.bindings, cwft.paramVals, prepareStmt.ParamTypes, prepareStmt.bitCountNumericParamTypes)
		if err != nil {
			return nil, nil, nil, originSQL, false, err
		}
		if err = installTypedPrepareParams(cwft.proc, cwft.paramBindings, &prepareStmt.typedParams); err != nil {
			return nil, nil, nil, originSQL, false, err
		}
		// Update only after the full protocol payload and typed bindings are
		// admitted. The effective domain also owns the specialization/packet key.
		prepareStmt.rememberIntegerArithmeticBindings(preparePlan.Plan, cwft.paramBindings, cwft.paramVals)
		bindingKey := preparedExecutionBindingKey(cwft.paramBindings, cwft.paramVals)
		key := preparedTemporalBindingKey(preparedFieldBindingKey(bindingKey, fieldTypes), temporalTypes)
		var proof func(*plan.Expr) bool
		if binaryExecute {
			proof = func(expr *plan.Expr) bool { return preparedBinaryIntegerCastDiagnosticFree(prepareStmt, expr, true) }
		}
		if key == prepareStmt.runtimeSpecializationKey && prepareStmt.runtimePlan != nil &&
			planReuse(false, prepareStmt.runtimePlan, preparedLogicalPlan).reusable &&
			!fieldTypes.NeedsReprepare(cwft.paramBindings, cwft.paramVals) &&
			plan2.MatchPreparedDecimalFloatProofs(prepareStmt.runtimeDecimalFloatProofs, cwft.paramBindings, cwft.paramVals) {
			safe, probeErr := plan2.ProbePreparedDiagnosticCandidatesWithProof(cwft.proc, prepareStmt.runtimeDiagnosticCandidates, proof)
			if probeErr != nil {
				return nil, nil, nil, originSQL, false, probeErr
			}
			if safe {
				executionPlan = prepareStmt.runtimePlan
				cachedRuntimeCompile = prepareStmt.runtimeCompile
				cwft.preparedJoinDiagnosticFree = true
				runtimePlanApplied = true
				if binaryExecute && !hasPreparedGroupConcat {
					runtimeColDefData = prepareStmt.runtimeColDefData
				}
			}
		}
		if !runtimePlanApplied {
			var bound *plan2.PreparedExecutionPlan
			err = execCtx.withRootSQL(originSQL, func() error {
				compiler := executionSes.GetTxnCompileCtx()
				database := compiler.GetDatabase()
				compiler.SetDatabase(prepareStmt.defaultDatabase)
				defer compiler.SetDatabase(database)
				var buildErr error
				planningCtx := function.WithPersistedRadixBinding(reqCtx, prepareStmt.legacyRadixBinding)
				if strings.IndexByte(originSQL, '@') >= 0 {
					planningCtx = plan2.WithPreparedUserVariableBindings(planningCtx, preparePlan.Plan)
				}
				build := func(history *plan2.PreparedFieldTypes) (*plan2.PreparedExecutionPlan, error) {
					ctx := plan2.WithPreparedFieldTypes(planningCtx, history, preparePlan.Plan)
					ctx = plan2.WithPreparedTemporalTypes(ctx, temporalTypes)
					boundPlan, bindErr := buildPreparedBoundQuery(ctx, executionSes, planningContext, prepareStmt.PrepareStmt, cwft.paramBindings, cwft.paramVals)
					if errors.Is(bindErr, plan2.ErrViewMetadataSwitchToDerived) && cwft != nil {
						nextCtx, ensureErr := cwft.ensureViewMetadataRequest(ctx, ViewAdmissionSurfaceInfoSchema)
						if ensureErr != nil {
							return nil, ensureErr
						}
						planningCtx = nextCtx
						planningContext.SetContext(nextCtx)
						boundPlan, bindErr = buildPreparedBoundQuery(nextCtx, executionSes, planningContext, prepareStmt.PrepareStmt, cwft.paramBindings, cwft.paramVals)
					}
					return boundPlan, bindErr
				}
				if previousNumericContext != nil && fieldTypes != nil {
					// A history-free candidate cannot impose stale numeric casts.
					// Reuse it if contracts change; otherwise bind with old facts.
					candidate, candidateErr := build(nil)
					if candidateErr != nil {
						return candidateErr
					}
					changed := preparedFieldNumericModeAffectsTypes(candidate.Plan, previousNumericContext, reqCtx, boolModeMismatch)
					if changed {
						resetFieldTypes = true
						bound = candidate
						return nil
					}
				}
				bound, buildErr = build(fieldTypes)
				return buildErr
			})
			if err != nil {
				return nil, nil, nil, originSQL, false, err
			}
			executionPlan = bound.Plan
			fieldTypes = bound.FieldTypes
			temporalTypes = bound.TemporalTypes
			key = preparedTemporalBindingKey(preparedFieldBindingKey(bindingKey, fieldTypes), temporalTypes)
			runtimePlanApplied = true
			cwft.preparedJoinDiagnosticFree = bound.DiagnosticFree
			// The retained handle can outlive a procedure's background session.
			// A physical specialization built there retains its process and
			// compiler callbacks; never publish that topology on the caller's
			// handle. The caller can cache a fresh specialization itself.
			cacheable := !executionSes.IsBackgroundSession() && bound.DiagnosticFree && !bound.ValueDependent &&
				!planDependsOnPropertyGraph(bound.Plan.GetQuery()) && planReuse(false, bound.Plan, ordinaryPlanGeneration).reusable &&
				!prepareStmt.hasPaginationParams && !prepareStmt.hasPercentileParams && !prepareStmt.hasEwmParams &&
				!(prepareStmt.viewMetadataMode == ViewMetadataModeDerived && !prepareStmt.viewMetadataFeatureFree) &&
				cwft.viewMetadataReq == nil
			switch prepareStmt.PrepareStmt.(type) {
			case *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
				cacheable = false
			}
			if cacheable {
				cwft.runtimeCacheTarget, cwft.runtimeCacheKey, cwft.runtimeCachePlan = prepareStmt, key, executionPlan
				cwft.runtimeCacheDiagnostics = bound.DiagnosticCandidates
				cwft.runtimeCacheDecimalFloatProofs = bound.DecimalFloatProofs
			}
		}
	} else if numParams > 0 && (executionPlan.GetDdl().GetQuery() != nil || executionPlan.GetDcl().GetSetVariables() != nil) {
		executionPlan, _, err = plan2.FillValuesOfParamsInPlanWithSpecialization(reqCtx, executionPlan, cwft.paramVals)
		if err != nil {
			return nil, nil, nil, originSQL, false, err
		}
		if err = plan2.RefreshPreparedCTASInferredColumns(reqCtx, executionPlan, preparePlan.Plan, prepareStmt.PrepareStmt); err != nil {
			return nil, nil, nil, originSQL, false, err
		}
		runtimePlanApplied = true
	}
	if binaryExecute && runtimePlanApplied && runtimeColDefData == nil {
		columns := getPreparedResultColumnsForWithGroupConcatMaxLen(
			prepareStmt.PrepareStmt, executionPlan, sessionTxnHaveDDL(executionSes),
			groupConcatMaxLenFloor)
		resper := execCtx.resper
		if executionSes.IsBackgroundSession() {
			resper = owner.GetResponser()
		}
		colDefData, metadataErr := makeStatementColumnDefData(reqCtx, resper.MysqlRrWr(), prepareStmt.PrepareStmt, columns, directIntegerResultLengths(prepareStmt.PrepareStmt, columns)...)
		if metadataErr != nil {
			return nil, nil, nil, originSQL, false, metadataErr
		}
		runtimeColDefData = colDefData
		if cwft.runtimeCacheTarget != nil && !hasPreparedGroupConcat {
			cwft.runtimeCacheColDefData = colDefData
		}
	}
	if binaryExecute && runtimePlanApplied {
		execCtx.prepareColDef = runtimeColDefData
	}

	// A cached prepared Compile already owns a materialized worker topology.
	// Explicit scheduling or Sirius intent must be evaluated for this execution,
	// so neither can reuse a native topology compiled under prepare-time defaults.
	// Keep that cached topology dormant: prepared compiles already coexist with
	// other statement compiles on the session process, and the ordinary scheduling
	// cache may become reusable if a session-level override is later cleared.
	cwft.preparedSchedulingSQLMode = prepareStmt.schedulingSQLMode
	cwft.hasPreparedSchedulingSQLMode = true
	cwft.preparedSchedulingSQL = originSQL
	retComp := prepareStmt.compile
	if cachedRuntimeCompile != nil {
		retComp = cachedRuntimeCompile
	} else if runtimePlanApplied || prepareStmt.hasPaginationParams {
		// The cached compile was built from the prepare-time parameter types and
		// cannot execute a plan whose overloads, result metadata, or pagination
		// values must be rebound for this execution. An AP runtime cache hit
		// reuses only the logical plan; its physical topology must be rebuilt.
		retComp = nil
	}
	if executionSes.IsBackgroundSession() {
		// A cached compile owns pipelines tied to the client process used at
		// PREPARE time. A procedure executes with a distinct background process.
		retComp = nil
	}
	if retComp != nil {
		executionIntent := querySchedulingIntentForStatementWithSQLMode(
			owner, originSQL, prepareStmt.schedulingSQLMode)
		if executionIntent.Explicit || siriusStatementSelected(originSQL, prepareStmt.PrepareStmt) {
			retComp = nil
		}
	}
	executionStmt, owned, err := freshPreparedCloneStatement(reqCtx, prepareStmt)
	if err != nil {
		return nil, nil, nil, "", false, err
	}
	if hasPreparedGroupConcat {
		if pendingGroupConcatColDefDataSet {
			prepareStmt.ColDefData = pendingGroupConcatColDefData
			if execCtx.input != nil && execCtx.input.isBinaryProtExecute && !runtimePlanApplied {
				execCtx.prepareColDef = pendingGroupConcatColDefData
			}
		}
		// Publish only after parameter binding, validation, specialization, and
		// all execution metadata construction have succeeded. The caller then
		// uses this value for a fresh Compile or cached Compile.Reset.
		prepareStmt.groupConcatMaxLenFloor = groupConcatMaxLenFloor
	}
	if sourceBindingQuery {
		prepareStmt.compileNeedsRebuild = false
		// Publish only after binding, diagnostics, metadata, and AST cloning
		// succeed. A rejected execution leaves the previous snapshot intact.
		prepareStmt.fieldTypes = fieldTypes
		prepareStmt.fieldTypesResetPending = false
		prepareStmt.temporalTypes = temporalTypes
		prepareStmt.temporalTypesResetPending = false
	}
	if needRebuild {
		// These describe the last successfully bound numeric environment, not
		// merely the rebuilt seed plan. An early parameter/binding rejection
		// must leave the old modes available for contract comparison on retry.
		prepareStmt.BoolSumAvg = currentBoolSumAvg
		prepareStmt.NoUnsignedSubtraction = currentNoUnsignedSubtraction
		prepareStmt.divPrecisionIncrement = currentDivPrecisionIncrement
		prepareStmt.sqlModeFlagsSet = true
		prepareStmt.divPrecisionIncrementSet = true
	}
	if cwft != nil && prepareStmt.viewMetadataMode == ViewMetadataModeDerived && planHasLogicalViewMetadataTableFunc(executionPlan) {
		if _, ensureErr := cwft.ensureViewMetadataRequest(reqCtx, ViewAdmissionSurfaceInfoSchema); ensureErr != nil {
			if owned && executionStmt != nil {
				executionStmt.Free()
			}
			return nil, nil, nil, "", false, ensureErr
		}
	}
	rebuildPublished = true
	return retComp, executionPlan, executionStmt, originSQL, owned, nil
}

func (cwft *TxnComputationWrapper) discardRuntimeCacheCandidate() {
	cwft.runtimeCacheTarget = nil
	cwft.runtimeCacheKey = ""
	cwft.runtimeCachePlan = nil
	cwft.runtimeCacheDiagnostics = nil
	cwft.runtimeCacheDecimalFloatProofs = nil
	cwft.runtimeCacheColDefData = nil
}

func (cwft *TxnComputationWrapper) completeRuntimeCacheCandidate(
	runtimeCompile *compile.Compile,
	compileErr error,
) bool {
	if compileErr != nil {
		cwft.discardRuntimeCacheCandidate()
		return false
	}
	return cwft.installRuntimeCacheCandidate(runtimeCompile)
}

func (cwft *TxnComputationWrapper) installRuntimeCacheCandidate(runtimeCompile *compile.Compile) bool {
	if cwft.runtimeCacheTarget == nil || cwft.runtimeCacheKey == "" ||
		cwft.runtimeCachePlan == nil || runtimeCompile == nil {
		return false
	}
	retiredCompile := cwft.runtimeCacheTarget.installRuntimeSpecializationCache(
		cwft.runtimeCacheKey, cwft.runtimeCachePlan, runtimeCompile, cwft.runtimeCacheDiagnostics, cwft.runtimeCacheDecimalFloatProofs, cwft.runtimeCacheColDefData)
	if retiredCompile != nil {
		// NewCompile has already installed runtimeCompile's execution state on the
		// shared session Process. Releasing the displaced compile here would call
		// Process.Free and erase that state before runtimeCompile can run. Keep the
		// old topology alive until this statement wrapper has fully finished.
		cwft.runtimeCacheRetiredCompiles = append(cwft.runtimeCacheRetiredCompiles, retiredRuntimeCompile{
			owner: cwft.runtimeCacheTarget, compile: retiredCompile,
		})
	}
	cwft.discardRuntimeCacheCandidate()
	return true
}

func (cwft *TxnComputationWrapper) releaseRuntimeCacheRetiredCompiles() {
	for _, retired := range cwft.runtimeCacheRetiredCompiles {
		retired.owner.releaseRuntimeCompile(retired.compile)
	}
	cwft.runtimeCacheRetiredCompiles = nil
}

// preparedExecutionRetry is an immutable snapshot of the execution-time
// binding needed when Compile rebuilds a plan after a definition change. Its
// values and bindings are copies: they do not alias the statement storage
// the execution reads (TxnComputationWrapper.paramVals and paramBindings),
// which the next execution of the prepared statement rewrites.
type preparedExecutionRetry struct {
	temporalTypes      *plan2.PreparedTemporalTypes
	fieldTypes         *plan2.PreparedFieldTypes
	fieldSchemas       []*plan2.ObjectRef
	fieldRoutines      []*plan.RoutinePlanDependency
	fieldRoutineErr    error
	bindings           []plan2.PreparedSourceBinding
	paramVals          []any
	preparedPlan       *plan2.Plan
	diagnosticFreeJoin bool
}

func newPreparedExecutionRetry(paramVals []any) *preparedExecutionRetry {
	if len(paramVals) == 0 {
		return nil
	}
	return &preparedExecutionRetry{paramVals: plan2.CopyParamValues(paramVals)}
}

func normalizePreparedOffsetBooleans(proc *process.Process, fixedIntegerPositions []int32, paramVals []any) error {
	params := proc.GetPrepareParams()
	if params == nil {
		return nil
	}
	for _, position := range fixedIntegerPositions {
		if position < 0 || int(position) >= len(paramVals) {
			continue
		}
		param, ok := plan2.AsParamValue(paramVals[position])
		if !ok || plan2.ParamValueKind(param) != types.StringConversionBoolean {
			continue
		}
		value, ok := param.Value.(bool)
		if !ok {
			continue
		}
		encoded := "0"
		if value {
			encoded = "1"
		}
		if err := vector.SetStringAt(params, int(position), encoded, proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}

func prepareSchemaAccountID(currentAccountID uint32, obj *plan.ObjectRef) uint32 {
	if obj.GetPubInfo() != nil {
		return uint32(obj.GetPubInfo().GetTenantId())
	}
	if ShouldSwitchToSysAccount(obj.SchemaName, obj.ObjName) {
		return uint32(sysAccountID)
	}
	return currentAccountID
}

func currentTxnSnapshotTSForProcess(proc *process.Process) timestamp.Timestamp {
	if proc == nil {
		return timestamp.Timestamp{}
	}
	txnOperator := proc.GetTxnOperator()
	if txnOperator == nil {
		return timestamp.Timestamp{}
	}
	return txnOperator.SnapshotTS()
}

func preparedSubscriptionsNeedValidation(
	metadataTS timestamp.Timestamp,
	prepareTS timestamp.Timestamp,
	checkedTS timestamp.Timestamp,
) bool {
	return metadataTS.Greater(checkedTS) && metadataTS.Greater(prepareTS)
}

// metadataCheckedThrough returns the metadata watermark that the EXECUTING
// transaction could actually observe. A transaction pinned below the shared
// catalog-cache watermark — a repeatable-read transaction opened before a
// metadata change (issues #33353/#33367) — cannot have validated that change,
// so the checked watermark captured on its behalf must not advance past the
// transaction's own snapshot. The next execution in a later transaction then
// revalidates against the newer metadata instead of skipping it.
func metadataCheckedThrough(
	metadataTS timestamp.Timestamp,
	executionSnapshotTS timestamp.Timestamp,
) timestamp.Timestamp {
	if executionSnapshotTS.Less(metadataTS) {
		return executionSnapshotTS
	}
	return metadataTS
}

func preparedNamedSnapshotsNeedValidation(
	schemas []*plan.ObjectRef,
	metadataTS timestamp.Timestamp,
	prepareTS timestamp.Timestamp,
	checkedTS timestamp.Timestamp,
) bool {
	if !preparedSubscriptionsNeedValidation(metadataTS, prepareTS, checkedTS) {
		return false
	}
	for _, schema := range schemas {
		if schema.GetSnapshot().GetExtraInfo().GetName() != "" {
			return true
		}
	}
	return false
}

// validateCapturedPrepareSchemas checks whether a reusable prepared plan still
// addresses the same catalog objects. Plans that are rebuilt on every EXECUTE
// must skip this validation: their captured ObjectRefs can legitimately be
// stale after a subscription is withdrawn, and resolving those refs before the
// rebuild would surface an obsolete authorization error instead of planning
// against the current visible subscription set.
func validateCapturedPrepareSchemas(
	currentAccountID uint32,
	schemas []*plan.ObjectRef,
	resolve preparedSchemaResolver,
	planningContext plan2.CompilerContext,
	catalogCache *cache.CatalogCache,
	prepareTS timestamp.Timestamp,
	validateSubscriptions bool,
	rebuildEveryExecute bool,
) (changed bool, validated bool, err error) {
	if rebuildEveryExecute {
		return false, false, nil
	}

	for _, obj := range schemas {
		if obj.GetSubscriptionName() != "" && validateSubscriptions {
			subscriptionChanged, err := preparedSubscriptionSchemaChanged(resolve, obj)
			if err != nil {
				return false, true, err
			}
			if subscriptionChanged {
				return true, true, nil
			}
		}
		if plan2.IsDatabaseDefaultDependency(obj) {
			// The SHOW CREATE render's table-level charset spelling read
			// this database's defaults row. Couple reuse to that exact
			// catalog input (review 6099442104): a committed ALTER DATABASE
			// that flips the omission class in either direction must
			// rebuild the plan; an unchanged row keeps the cached plan.
			if planningContext == nil {
				continue
			}
			current, defaultsErr := plan2.GetDatabaseDefaults(planningContext, obj.SchemaName, nil)
			if defaultsErr != nil {
				return false, true, defaultsErr
			}
			if (obj.Server == 1) != plan2.DatabaseDefaultOmitSafeCollation(current) {
				return true, true, nil
			}
			continue
		}
		// A historical dependency is immutable at its captured snapshot. Newer
		// versions of the current object must not invalidate that plan.
		if plan2.IsSnapshotValid(obj.GetSnapshot()) {
			continue
		}
		accountID := prepareSchemaAccountID(currentAccountID, obj)
		tblKey := &cache.TableChangeQuery{
			AccountId:    accountID,
			DatabaseId:   uint64(obj.Db),
			DatabaseName: obj.SchemaName,
			Name:         obj.ObjName,
			Version:      uint32(obj.Server),
			TableId:      uint64(obj.Obj),
			Ts:           prepareTS,
		}

		if CheckTableDefChange(catalogCache, tblKey) {
			return true, true, nil
		}
	}
	return false, true, nil
}

func preparedSubscriptionSchemaChanged(resolve preparedSchemaResolver, expected *plan.ObjectRef) (bool, error) {
	if expected.GetPubInfo() == nil {
		return true, nil
	}
	// The alias belongs to captured data T. The resolver independently checks
	// that alias's publication at current authorization A; a current same-named
	// alias may refer to an unrelated (and denied) publication.
	currentRef, currentDef, err := resolve(
		expected.GetSubscriptionName(),
		expected.GetObjName(),
		expected.GetSnapshot(),
		nil,
	)
	if err != nil {
		return false, err
	}
	if currentRef == nil || currentDef == nil || currentRef.GetPubInfo() == nil {
		return true, nil
	}
	expectedTenant := expected.GetPubInfo().GetTenantId()
	return currentRef.GetSubscriptionName() != expected.GetSubscriptionName() ||
		currentRef.GetPubInfo().GetTenantId() != expectedTenant ||
		currentRef.GetSchemaName() != expected.GetSchemaName() ||
		currentRef.GetObjName() != expected.GetObjName() ||
		currentRef.GetObj() != expected.GetObj() ||
		currentDef.GetDbId() != uint64(expected.GetDb()) ||
		currentDef.GetTblId() != uint64(expected.GetObj()) ||
		currentDef.GetVersion() != uint32(expected.GetServer()), nil
}

func preparedDDLNeedsCatalogRefresh(stmt tree.Statement) bool {
	switch ddl := stmt.(type) {
	case *tree.CreateDatabase:
		return ddl.SubscriptionOption != nil
	case *tree.CreatePitr, *tree.DropDatabase, *tree.CloneTable:
		return true
	case *tree.ShowIndexIgnored, *tree.ShowIndexStatus:
		// their plans hold the state of the index jobs when they were built
		return true
	default:
		return false
	}
}

// preparedParamValues reads the binary-protocol parameters. kinds holds each
// parameter's protocol conversion kind, as computed for the prepared statement.
// store, when not nil, is the prepared statement's value storage: the result
// points into it and is rewritten by the next execution.
func preparedParamValues(proc *process.Process, store *plan2.ParamValueStore, paramTypes []byte, kinds []types.StringConversionKind, positionArgs ...[]int32) ([]any, error) {
	params := proc.GetPrepareParams()
	if params == nil || params.Length() == 0 {
		return nil, nil
	}
	var inetNtoaPositions []int32
	var temporalRuntimePositions []int32
	if len(positionArgs) > 0 {
		inetNtoaPositions = positionArgs[0]
	}
	if len(positionArgs) > 1 {
		temporalRuntimePositions = positionArgs[1]
	}
	if store == nil {
		store = &plan2.ParamValueStore{}
	}
	values := store.Reset(params.Length())
	for i := range values {
		paramValue := plan2.ParamValue{
			IsBin: proc.GetPrepareParamIsBin(i),
			IsBinaryString: i*2 < len(paramTypes) &&
				binaryProtocolPrepareParamIsBinaryString(defines.MysqlType(paramTypes[i*2])),
			IsBinaryProtocol:    true,
			EnableNumericPrefix: currentProtocolVersion(proc) >= defines.MORPCVersion30,
		}
		kind := types.StringConversionString
		if i < len(kinds) {
			kind = kinds[i]
		}
		if params.IsNull(uint64(i)) && i*2+1 < len(paramTypes) {
			mysqlType := defines.MysqlType(paramTypes[i*2])
			if binaryProtocolPrepareParamIsBinaryString(mysqlType) {
				paramValue.RuntimeType = types.T_blob.ToType()
				paramValue.HasRuntimeType = true
			}
		}
		if params.IsNull(uint64(i)) {
			// NULL has no runtime value type, but it must retain its parameter
			// position, protocol source, and negotiated capabilities. A bare nil
			// would make execute-time common-type rebinding forget that this is the
			// same eligible marker used by a preceding non-NULL execution.
			*store.Ref(i) = paramValue
			continue
		}
		raw, err := proc.GetPrepareParamsAt(i)
		if err != nil {
			return nil, err
		}
		paramValue.Value = string(raw)
		if i*2+1 < len(paramTypes) {
			mysqlType := defines.MysqlType(paramTypes[i*2])
			isUnsigned := paramTypes[i*2+1]&0x80 != 0
			_, inetNtoaParam := slices.BinarySearch(inetNtoaPositions, int32(i))
			_, temporalRuntimeParam := slices.BinarySearch(temporalRuntimePositions, int32(i))
			if inetNtoaParam {
				if sourceType, sourceTypeOK := binaryProtocolInetNtoaSourceType(
					mysqlType, paramValue.Value.(string)); sourceTypeOK {
					paramValue.InetNtoaSourceType = sourceType
					paramValue.HasInetNtoaSourceType = true
				}
			}
			// The MySQL binary protocol represents Go bool values as signed
			// MYSQL_TYPE_TINY 0/1.  Keep the protocol type helper numeric for
			// ordinary TINYINT callers, but restore the Boolean semantic kind
			// before constructing the execute-time literal.  Otherwise JSON
			// functions receive an integer 0/1 and change the stored JSON type.
			if kind == types.StringConversionBoolean {
				paramValue.RuntimeType = types.T_bool.ToType()
				paramValue.HasRuntimeType = true
			} else if runtimeType, directResultType, materializedValue, hasDirectResultType, ok :=
				binaryProtocolPrepareParamDomains(mysqlType, isUnsigned, paramValue.Value.(string)); ok {
				// Temporal domains are statement-local only for consumers whose
				// numeric contract requires the wire domain (for example the
				// private integer cast used by SUBSTRING_INDEX). INET_NTOA gets
				// its temporal source through the position-local hint instead;
				// unrelated parameters keep the generic text transport domain.
				if runtimeType.Oid != types.T_text &&
					(!binaryProtocolTemporalMysqlType(mysqlType) || temporalRuntimeParam) {
					paramValue.RuntimeType = runtimeType
					paramValue.HasRuntimeType = true
				}
				paramValue.DirectResultType = directResultType
				paramValue.HasDirectResultType = hasDirectResultType
				if materializedValue != "" {
					// A DECIMAL is decoded once into its bounded canonical lexeme;
					// the planner and the executor (which reads this vector) both use
					// it, never the input-sized packet spelling. The visible scale of
					// the spelling is already in DirectResultType.
					paramValue.Value = materializedValue
					if err = vector.SetStringAt(params, i, materializedValue, proc.Mp()); err != nil {
						return nil, err
					}
				}
			} else if mysqlType == defines.MYSQL_TYPE_DECIMAL || mysqlType == defines.MYSQL_TYPE_NEWDECIMAL {
				return nil, invalidBinaryDecimalParameter(proc.Ctx, paramValue.Value)
			}
		}
		// A fixed-width numeric or Boolean parameter is planned from its value,
		// not from a TEXT spelling that every consumer would parse again: give
		// the planner the same native value the typed parameter batch holds.
		if native, ok := binaryProtocolNativeParamValue(paramValue); ok {
			paramValue.Value = native
		}
		// COM_STMT_EXECUTE values are binary-protocol values even when their
		// declared MySQL type is VAR_STRING. Keep this provenance separate from
		// RuntimeType so text values can safely participate in numeric overload
		// inference without changing direct string result metadata.
		*store.Ref(i) = paramValue
	}
	return values, nil
}

// binaryProtocolNativeParamValue parses the canonical text of a COM_STMT
// parameter whose runtime type is a fixed-width integer, BIT, YEAR, float or
// Boolean into the Go value SQL EXECUTE user variables use for that type
// (int64, uint64, float64, bool). The runtime type keeps the SQL domain, so a
// BIT stays BIT and a YEAR stays YEAR. ok is false for every other type, which
// keeps its text.
func binaryProtocolNativeParamValue(param plan2.ParamValue) (any, bool) {
	text, isText := param.Value.(string)
	if !isText || !param.HasRuntimeType {
		return nil, false
	}
	// typeswitch:partial COM_STMT runtime types come from MySQL wire types, which map FLOAT/DOUBLE only to T_float32/T_float64; other types keep their text
	switch oid := param.RuntimeType.Oid; {
	case oid == types.T_bool:
		v, err := strconv.ParseBool(text)
		return v, err == nil
	case oid.IsSignedInt():
		v, err := strconv.ParseInt(text, 10, 64)
		return v, err == nil
	case oid.IsUnsignedInt() || oid == types.T_bit:
		v, err := strconv.ParseUint(text, 10, 64)
		return v, err == nil
	case oid == types.T_year:
		v, err := strconv.ParseInt(text, 10, 64)
		return v, err == nil
	// typeswitch:partial the MySQL wire has only FLOAT and DOUBLE; no COM_STMT parameter has a low-precision float type
	case oid == types.T_float32 || oid == types.T_float64:
		v, err := strconv.ParseFloat(text, 64)
		return v, err == nil
	}
	return nil, false
}

func applyPreparedConversionRuntimeTypes(paramVals []any, positions []int32) {
	for _, position := range positions {
		if position < 0 || int(position) >= len(paramVals) {
			continue
		}
		param, ok := plan2.AsParamValue(paramVals[position])
		if !ok || param.Value == nil || param.HasRuntimeType {
			continue
		}
		runtimeType, ok := preparedConversionSourceRuntimeType(param)
		if !ok {
			runtimeType, ok = preparedConversionRuntimeType(param.Value)
		}
		if !ok {
			continue
		}
		param.RuntimeType = runtimeType
		param.HasRuntimeType = true
		plan2.SetParamValueAt(paramVals, int(position), param)
	}
}

func preparedConversionSourceRuntimeType(param plan2.ParamValue) (types.Type, bool) {
	if !param.HasSourceType {
		return types.Type{}, false
	}
	typ := param.SourceType
	if typ.IsNumeric() || typ.Oid == types.T_bool || typ.Oid == types.T_bit ||
		typ.Oid == types.T_date || typ.Oid == types.T_datetime || typ.Oid == types.T_timestamp ||
		typ.Oid == types.T_time || typ.Oid == types.T_year {
		return typ, true
	}
	if types.StaticStringDomain(typ) == types.StringDomainBinary {
		return typ, true
	}
	return types.Type{}, false
}

func preparedConversionRuntimeType(value any) (types.Type, bool) {
	switch value.(type) {
	case bool:
		return types.T_bool.ToType(), true
	case int, int8, int16, int32, int64:
		return types.T_int64.ToType(), true
	case uint, uint8, uint16, uint32, uint64:
		return types.T_uint64.ToType(), true
	case float32:
		return types.T_float32.ToType(), true
	case float64:
		return types.T_float64.ToType(), true
	case types.Decimal64:
		return types.T_decimal64.ToType(), true
	case types.Decimal128:
		return types.T_decimal128.ToType(), true
	case types.Decimal256:
		return types.T_decimal256.ToType(), true
	case types.Date:
		return types.T_date.ToType(), true
	case types.Datetime:
		return types.T_datetime.ToType(), true
	case types.Timestamp:
		return types.T_timestamp.ToType(), true
	case types.Time:
		return types.T_time.ToType(), true
	case types.MoYear:
		return types.T_year.ToType(), true
	case []byte:
		return types.T_varbinary.ToType(), true
	case string:
		return types.T_text.ToType(), true
	default:
		return types.Type{}, false
	}
}

func (prepareStmt *PrepareStmt) applyBitCountNumericRuntimeTypes(values []any) bool {
	positions := prepareStmt.bitCountOverloadParamPositions
	if len(positions) == 0 {
		prepareStmt.bitCountNumericParamTypes = nil
		return false
	}
	if len(prepareStmt.bitCountNumericParamTypes) != len(values) {
		prepareStmt.bitCountNumericParamTypes = make([]types.Type, len(values))
	}

	numeric := false
	for _, position := range positions {
		if position < 0 || int(position) >= len(values) {
			continue
		}
		index := int(position)
		if runtimeType, ok := plan2.PreparedParamValueNumericReprepareType(values[index]); ok {
			prepareStmt.bitCountNumericParamTypes[index] = runtimeType
			// The execution that triggers reprepare already runs under the canonical
			// parameter category. Rewrite it together with the latch so planning,
			// cache identity, and later string executions cannot observe different
			// sides of the same state transition.
			if paramValue, ok := plan2.AsParamValue(values[index]); ok {
				paramValue.RuntimeType = runtimeType
				paramValue.HasRuntimeType = true
				plan2.SetParamValueAt(values, index, paramValue)
			}
			numeric = true
			continue
		}

		// NULL has no runtime type and must not clear the marker's last numeric
		// type. It does not need specialization for this execution, because both
		// overloads return NULL. A later non-NULL value will reuse the latch.
		paramValue, ok := plan2.AsParamValue(values[index])
		if !ok || paramValue.Value == nil {
			continue
		}
		rememberedType := prepareStmt.bitCountNumericParamTypes[index]
		if rememberedType.Oid == types.T_any {
			continue
		}
		paramValue.RuntimeType = rememberedType
		paramValue.HasRuntimeType = true
		plan2.SetParamValueAt(values, index, paramValue)
		numeric = true
	}
	return numeric
}

// executeUserParamConcreteType returns the assignment-time SQL type carried by
// the EXECUTE ... USING expression when that width changes JSON comparison
// semantics. The Go value is only a compatibility fallback for callers which
// cannot provide binder type metadata (for example, legacy stored-procedure
// helpers); inferUserDefinedVarType deliberately widens Go integers and must
// not replace a real SQL TINYINT/SMALLINT/INT type.
func executeUserParamConcreteType(
	proc *process.Process,
	arg *plan.Expr,
	param any,
	kind types.StringConversionKind,
	position int,
	memberOfParam bool,
) (types.T, error) {
	if arg != nil {
		concreteType := types.T(arg.Typ.Id)
		if expectedKind, supported := types.StringConversionKindForType(concreteType); supported {
			if expectedKind != kind {
				return types.T_any, moerr.NewInternalErrorf(
					proc.Ctx,
					"EXECUTE parameter type %s does not match kind %d at parameter %d",
					concreteType.String(), kind, position)
			}
			if !preparedJSONConcreteTypeAllowed(concreteType, kind, memberOfParam) {
				return types.T_any, nil
			}
			if !memberOfParam && !preparedJSONGenericConcreteTypeSupported(concreteType) {
				return types.T_any, nil
			}
			return concreteType, nil
		}
	}

	// Preserve the pre-existing conservative behavior for untyped callers. In
	// particular, arbitrary Go integer widths are intentionally normalized to
	// BIGINT/UBIGINT rather than treated as proof of an SQL assignment type.
	concreteType := types.T(inferUserDefinedVarType(param).Id)
	if memberOfParam && concreteType != types.T_any {
		if _, supported := types.StringConversionKindForType(concreteType); supported {
			return concreteType, nil
		}
	}
	if expectedKind, supported := untypedUserParamKindForType(concreteType); supported && expectedKind == kind {
		return concreteType, nil
	}
	return types.T_any, nil
}

// preparedJSONGenericConcreteTypeSupported keeps newly preserved MEMBER OF
// domains out of the older generic JSON-comparison adapter. That adapter only
// has scalar conversion implementations for this original set.
func preparedJSONGenericConcreteTypeSupported(concreteType types.T) bool {
	switch concreteType {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_text,
		types.T_json, types.T_date, types.T_time, types.T_datetime, types.T_timestamp,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_enum, types.T_geometry,
		types.T_bit, types.T_year:
		return true
	default:
		return false
	}
}

func preparedJSONConcreteTypeAllowed(
	concreteType types.T,
	kind types.StringConversionKind,
	memberOfParam bool,
) bool {
	if memberOfParam {
		return true
	}
	if kind == types.StringConversionBoolean || kind == types.StringConversionDecimal {
		return false
	}
	switch concreteType {
	case types.T_char, types.T_varchar, types.T_text:
		return false
	default:
		return !concreteType.IsRune() // a RuneX is a CHAR(N) / VARCHAR(N)
	}
}

func untypedUserParamKindForType(typ types.T) (types.StringConversionKind, bool) {
	switch typ {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		return types.StringConversionInteger, true
	case types.T_float32:
		return types.StringConversionFloat, true
	default:
		return types.StringConversionString, false
	}
}

// executeUserParams is the storage SQL EXECUTE ... USING binds its
// parameters into. A prepared statement owns one for its whole life and every
// execution rewrites it in place: the TEXT vector restarts from an empty area
// that keeps its capacity and the slices are reused, so after the first
// execution binding allocates only when a value needs more room than before.
// The process borrows the vector.
type executeUserParams struct {
	mp           *mpool.MPool
	vec          *vector.Vector
	values       plan2.ParamValueStore
	isBin        []bool
	binaryString []bool
	domains      []types.RuntimeStringDomain
	kinds        []types.StringConversionKind
	types        []types.T
	borrowers    []*process.Process
}

// release frees the storage, detaching the processes that borrowed it.
func (u *executeUserParams) release() {
	if u == nil || u.vec == nil {
		return
	}
	for _, proc := range u.borrowers {
		if proc != nil && proc.GetPrepareParams() == u.vec {
			proc.SetPrepareParams(nil)
		}
	}
	u.vec.Free(u.mp)
	*u = executeUserParams{}
}

// lend records that proc borrows the storage. A process that no longer
// borrows it (freed, or rebound to other parameters) is forgotten, so an
// owner that runs many executions, each on a fresh process, such as a stored
// procedure, retains only the processes that still borrow the storage.
func (u *executeUserParams) lend(proc *process.Process) {
	u.borrowers = slices.DeleteFunc(u.borrowers, func(borrower *process.Process) bool {
		return borrower != proc && (borrower == nil || borrower.GetPrepareParams() != u.vec)
	})
	if !slices.Contains(u.borrowers, proc) {
		u.borrowers = append(u.borrowers, proc)
	}
}

func resetSlice[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	s = s[:n]
	clear(s)
	return s
}

// prepare readies the storage for an execution with n parameters.
func (u *executeUserParams) prepare(proc *process.Process, n int) {
	if u.vec != nil && u.mp != proc.Mp() {
		// The vector is rewritten through this execution's pool.
		u.release()
	}
	if u.vec == nil {
		u.mp = proc.Mp()
		u.vec = vector.NewVec(types.T_text.ToType(), u.mp)
	} else {
		u.vec.CleanOnlyData()
	}
	u.isBin = resetSlice(u.isBin, n)
	u.binaryString = resetSlice(u.binaryString, n)
	u.domains = resetSlice(u.domains, n)
	u.kinds = resetSlice(u.kinds, n)
	if u.types != nil {
		u.types = resetSlice(u.types, n)
	}
}

func buildExecuteUserParamsWithMemberOfPositions(
	proc *process.Process,
	resolveKind func(name string, system, global bool) (types.StringConversionKind, error),
	args []*plan.Expr,
	typedPositions []int32,
	memberOfPositions []int32,
	inetNtoaPositionsArg ...[]int32,
) (
	params *vector.Vector,
	paramVals []any,
	paramIsBin []bool,
	paramBinaryString []bool,
	paramKinds []types.StringConversionKind,
	paramTypes []types.T,
	err error,
) {
	var store executeUserParams
	params, paramVals, paramIsBin, paramBinaryString, paramKinds, paramTypes, err = buildExecuteUserParamsInto(
		&store, proc, resolveKind, args, typedPositions, memberOfPositions, inetNtoaPositionsArg...)
	if err != nil {
		store.release()
	}
	return
}

// buildExecuteUserParamsInto binds SQL EXECUTE ... USING arguments into store,
// reusing its storage. The returned vector and slices belong to store.
func buildExecuteUserParamsInto(
	store *executeUserParams,
	proc *process.Process,
	resolveKind func(name string, system, global bool) (types.StringConversionKind, error),
	args []*plan.Expr,
	typedPositions []int32,
	memberOfPositions []int32,
	inetNtoaPositionsArg ...[]int32,
) (
	params *vector.Vector,
	paramVals []any,
	paramIsBin []bool,
	paramBinaryString []bool,
	paramKinds []types.StringConversionKind,
	paramTypes []types.T,
	err error,
) {
	store.prepare(proc, len(args))
	params = store.vec
	paramVals = store.values.Reset(len(args))
	paramIsBin = store.isBin
	paramBinaryString = store.binaryString
	paramDomains := store.domains
	paramKinds = store.kinds
	usedTypes := false
	defer func() {
		if !usedTypes {
			paramTypes = nil
		}
	}()
	var inetNtoaPositions, showPublicationPatternPositions []int32
	if len(inetNtoaPositionsArg) > 0 {
		inetNtoaPositions = inetNtoaPositionsArg[0]
	}
	if len(inetNtoaPositionsArg) > 1 {
		showPublicationPatternPositions = inetNtoaPositionsArg[1]
	}
	for i, arg := range args {
		exprImpl := arg.Expr.(*plan.Expr_V)
		var param any
		param, err = proc.GetResolveVariableFunc()(exprImpl.V.Name, exprImpl.V.System, exprImpl.V.Global)
		if err != nil {
			return
		}
		sourceType := arg.Typ
		resolvedSourceType := types.Type{}
		if resolveType := proc.GetResolveVariableTypeFunc(); resolveType != nil {
			var resolvedType plan.Type
			resolvedType, err = resolveType(exprImpl.V.Name, exprImpl.V.System, exprImpl.V.Global)
			if err != nil {
				return
			}
			resolvedSQLType := executeArgumentSourceType(resolvedType)
			resolvedSourceType = resolvedSQLType
			if !exprImpl.V.System || resolvedSQLType.Oid != types.T_any {
				sourceType = resolvedType
			}
		}
		resolveIsBin := proc.GetResolveVariableIsBinFunc()
		if resolveIsBin != nil {
			paramIsBin[i], err = resolveIsBin(exprImpl.V.Name, exprImpl.V.System, exprImpl.V.Global)
			if err != nil {
				return
			}
		}
		resolveStringDomain := proc.GetResolveVariableStringDomainFunc()
		if resolveStringDomain != nil {
			paramDomains[i], err = resolveStringDomain(
				exprImpl.V.Name, exprImpl.V.System, exprImpl.V.Global)
			if err != nil {
				return
			}
			paramBinaryString[i] = paramDomains[i] == types.RuntimeStringBinary
		}
		if resolveKind != nil {
			paramKinds[i], err = resolveKind(exprImpl.V.Name, exprImpl.V.System, exprImpl.V.Global)
			if err != nil {
				return
			}
		} else {
			paramKinds[i] = prepareParamKindFromValue(param)
		}
		_, memberOfParam := slices.BinarySearch(memberOfPositions, int32(i))
		if memberOfParam {
			param, err = normalizeMemberOfUserParam(arg, param)
			if err != nil {
				return
			}
		}
		if _, relevant := slices.BinarySearch(showPublicationPatternPositions, int32(i)); relevant {
			// SQL EXECUTE transports all bindings as text. Preserve the
			// assignment-time type so frontend SHOW applies the same type
			// check as COM_STMT_EXECUTE rather than trusting that vector.
			concreteType := resolvedSourceType.Oid
			if concreteType == types.T_any {
				concreteType = types.T(inferUserDefinedVarType(param).Id)
			}
			if !usedTypes {
				store.types = resetSlice(store.types, len(args))
				paramTypes, usedTypes = store.types, true
			}
			paramTypes[i] = concreteType
		}
		if _, relevant := slices.BinarySearch(typedPositions, int32(i)); relevant {
			var concreteType types.T
			concreteType, err = executeUserParamConcreteType(
				proc, arg, param, paramKinds[i], i, memberOfParam)
			if err != nil {
				return
			}
			if concreteType != types.T_any {
				if !usedTypes {
					store.types = resetSlice(store.types, len(args))
					paramTypes, usedTypes = store.types, true
				}
				paramTypes[i] = concreteType
			}
		}
		err = util.AppendAnyToStringVector(proc, param, params)
		if err != nil {
			return
		}
		paramValue := plan2.ParamValue{
			Value:               param,
			IsBin:               paramIsBin[i],
			IsBinaryString:      paramBinaryString[i],
			RuntimeStringDomain: paramDomains[i],
			EnableNumericPrefix: currentProtocolVersion(proc) >= defines.MORPCVersion30,
		}
		if _, relevant := slices.BinarySearch(inetNtoaPositions, int32(i)); relevant &&
			isInetNtoaTemporalOrJSONSourceType(resolvedSourceType) {
			paramValue.InetNtoaSourceType = resolvedSourceType
			paramValue.HasInetNtoaSourceType = true
		}
		if paramKinds[i] == types.StringConversionBoolean {
			// SQL EXECUTE keeps its historical text transport for a bare result
			// parameter.  Carry the logical source type so numeric consumers can
			// rebind Boolean values as 0/1, but do not advertise a runtime result
			// type here: that metadata is reserved for COM_STMT packets and would
			// turn an unrelated direct `?` projection into a BOOL literal whenever
			// another expression in the same statement is specialized.
			paramValue.SourceType = types.T_bool.ToType()
			paramValue.HasSourceType = true
		} else if paramBinaryString[i] && sourceType.Id != 0 {
			paramValue.SourceType = executeArgumentSourceType(sourceType)
			paramValue.HasSourceType = true
		} else if paramBinaryString[i] {
			paramValue.SourceType = types.T_varbinary.ToType()
			paramValue.HasSourceType = true
		} else if paramIsBin[i] {
			// User variables assigned from binary literals retain a binary SQL
			// result domain even when the EXECUTE argument itself is untyped.
			paramValue.SourceType = types.T_varbinary.ToType()
			paramValue.HasSourceType = true
		} else if sourceType.Id != 0 {
			paramValue.SourceType = executeArgumentSourceType(sourceType)
			paramValue.HasSourceType = true
		}
		*store.values.Ref(i) = paramValue
	}
	return
}

func normalizeMemberOfUserParam(arg *plan.Expr, param any) (any, error) {
	if arg == nil || types.T(arg.Typ.Id) != types.T_enum {
		return param, nil
	}
	index, ok := param.(types.Enum)
	if !ok {
		return param, nil
	}
	if index == 0 {
		return "", nil
	}
	members, err := types.DecodeEnumMembers(arg.Typ.Enumvalues, arg.Typ.GetEnumEncoding())
	if err != nil {
		return nil, err
	}
	return members.Value(index)
}

func isInetNtoaTemporalOrJSONSourceType(typ types.Type) bool {
	switch typ.Oid {
	case types.T_date, types.T_time, types.T_datetime, types.T_timestamp, types.T_json:
		return true
	default:
		return false
	}
}

func executeArgumentSourceType(typ plan.Type) types.Type {
	sourceOID := types.T(typ.Id)
	if typ.Charset == uint32(types.CharsetBinary) {
		switch sourceOID {
		case types.T_char:
			sourceOID = types.T_binary
		case types.T_varchar:
			sourceOID = types.T_varbinary
		case types.T_text:
			sourceOID = types.T_blob
		}
	}
	typ.Id = int32(sourceOID)
	return types.MustTypeFromPlan(typ)
}

func (prepareStmt *PrepareStmt) refreshGenerateSeriesParamMetadata(p *plan.Plan) {
	endpoints, _ := plan2.PreparedPlanGenerateSeriesParameterInfo(p)
	positions := slices.Concat(
		prepareStmt.numericOverloadParamPositions,
		prepareStmt.bitCountOverloadParamPositions,
		endpoints,
	)
	slices.Sort(positions)
	prepareStmt.temporalRuntimeParamPositions = slices.Compact(positions)
}

func preparedCTASNeedsSemanticParams(stmt tree.Statement) bool {
	ctas, ok := stmt.(*tree.CreateTable)
	return ok && ctas.IsAsSelect
}

func (cwft *TxnComputationWrapper) validatedExecutionIntent() *plan2.ExecutionIntent {
	if !cwft.executionIntentValidated {
		return nil
	}
	return cwft.executionIntent
}

func (cwft *TxnComputationWrapper) rebuildWithoutCapturedAccess(execCtx *ExecCtx) (*plan2.Plan, error) {
	rebuilt, err := buildPlanWithPrepareMode(execCtx.reqCtx, cwft.ses, cwft.ses.GetTxnCompileCtx(), cwft.stmt, execCtx.input.isPreparedExpr(), nil, executionOwnerOf(cwft.stmt))
	if err != nil {
		return nil, err
	}
	if plan2.HasCapturedExecutionAccess(rebuilt) {
		return nil, moerr.NewInternalErrorNoCtx("unscoped plan rebuild retained captured execution")
	}
	cwft.executionIntentValidated = false
	cwft.markUnscopedPlanRebuilt()
	return rebuilt, nil
}

func (cwft *TxnComputationWrapper) markUnscopedPlanRebuilt() {
	cwft.planGenerationReused = false
	cwft.planSnapshotTS = timestamp.Timestamp{}
	cwft.hasPlanSnapshotTS = false
	if cwft.proc != nil && cwft.proc.GetTxnOperator() != nil {
		cwft.setPlanSnapshotTS(currentTxnSnapshotTSForProcess(cwft.proc))
	}
	if ses, ok := cwft.ses.(*Session); ok && cwft.cachedPlanSQL != "" {
		ses.invalidateCachedPlanGeneration(cwft.cachedPlanSQL, cwft.cachedPlanIndex, cwft.cachedPlanGeneration)
	}
}

func createCompile(
	execCtx *ExecCtx,
	ses FeSession,
	proc *process.Process,
	databaseName string,
	usePreparedDatabase bool,
	originSQL string,
	schedulingSQL string,
	schedulingSQLMode *string,
	stmt tree.Statement,
	plan *plan2.Plan,
	planSnapshotTS *timestamp.Timestamp,
	planGenerationReused bool,
	fill func(*batch.Batch, *perfcounter.CounterSet) error,
	isPrepare bool,
	schedulingTrace *schedule.TraceRecorder,
	preparedRetry *preparedExecutionRetry,
	groupConcatMaxLenFloor uint64,
	executionIntent *plan2.ExecutionIntent,
	preparedRadixBinding *bool,
) (retCompile *compile.Compile, err error) {

	if executionIntent != nil {
		previousRequestContext := execCtx.reqCtx
		previousProcessContext := proc.GetTopContext()
		previousFileService := proc.Base.FileService
		defer func() {
			if errors.Is(err, compile.ErrExecutionIntentDrift) {
				execCtx.reqCtx = previousRequestContext
				proc.ReplaceTopCtx(previousProcessContext)
				proc.Base.FileService = previousFileService
			}
		}()
	}
	addr := currentCNPipelineAddress(ses)
	pu := getPu(ses.GetService())
	if schedulingSQL == "" {
		schedulingSQL = originSQL
	}
	crs := new(perfcounter.CounterSet)
	var compileCtx context.Context
	execCtx.reqCtx, compileCtx = compileStatementContexts(
		execCtx.reqCtx, schedulingSQL, stmt, crs)
	proc.ReplaceTopCtx(compileCtx)
	proc.Base.FileService = pu.FileService

	var tenant string
	tInfo := ses.GetTenantInfo()
	if tInfo != nil {
		tenant = tInfo.GetTenant()
	}

	stats := statistic.StatsInfoFromContext(execCtx.reqCtx)
	stats.CompileStart()
	var compileIOStart int64
	if stats != nil {
		compileIOStart = atomic.LoadInt64(&stats.IOAccessTimeConsumption)
	}
	defer func() {
		if stats != nil {
			compileIO := atomic.LoadInt64(&stats.IOAccessTimeConsumption) - compileIOStart
			stats.AddCompileIOConsumption(time.Duration(compileIO))
		}
		stats.AddCompileS3Request(statistic.S3Request{
			List:      crs.FileService.S3.List.Load(),
			Head:      crs.FileService.S3.Head.Load(),
			Put:       crs.FileService.S3.Put.Load(),
			Get:       crs.FileService.S3.Get.Load(),
			Delete:    crs.FileService.S3.Delete.Load(),
			DeleteMul: crs.FileService.S3.DeleteMulti.Load(),
		})
		stats.CompileEnd()
	}()

	defer func() {
		if err != nil && retCompile != nil {
			retCompile.SetIsPrepare(false)
			retCompile.Release()
			retCompile = nil
		}
	}()
	// A prepared statement's unqualified names are bound to the database that
	// was current at PREPARE time. Keep that binding on the Compile as well,
	// because CTAS and other DDL may execute follow-up SQL through the internal
	// executor after the client has switched databases.
	setup := compile.ImmediateSetup
	if executionIntent != nil && plan2.HasCapturedExecutionAccess(plan) {
		setup = compile.PreflightSetup
	}
	retCompile = compile.NewCompile(
		addr,
		databaseName,
		ses.GetSql(),
		tenant,
		ses.GetUserName(),
		ses.GetTxnHandler().GetStorage(),
		proc,
		stmt,
		ses.GetIsInternal(),
		deepcopy.Copy(ses.getCNLabels()).(map[string]string),
		getStatementStartAt(execCtx.reqCtx),
		setup,
	)
	retCompile.SetIsPrepare(isPrepare)
	if preparedRetry != nil {
		retCompile.SetPreparedJoinDiagnosticFree(preparedRetry.diagnosticFreeJoin)
	}
	if preparedRetry != nil && preparedCTASNeedsSemanticParams(stmt) {
		retCompile.SetPreparedParamValues(preparedRetry.paramVals)
	}
	retCompile.SetGroupConcatMaxLenFloor(groupConcatMaxLenFloor)
	if executionIntent != nil {
		retCompile.SetQuerySchedulingIntent(executionIntent.Placement.Scheduling)
	} else if schedulingSQLMode != nil {
		retCompile.SetQuerySchedulingIntent(querySchedulingIntentForStatementWithSQLMode(
			ses, schedulingSQL, *schedulingSQLMode))
	} else {
		retCompile.SetQuerySchedulingIntent(querySchedulingIntentForStatement(ses, schedulingSQL))
	}
	retCompile.SetValidatedExecutionIntent(executionIntent)
	if resourceAttemptOwnerEligible(ses) {
		retCompile.SetResourceAttemptOwnerEligible()
	}
	retCompile.SetSchedulingTraceRecorder(schedulingTrace)
	if planSnapshotTS != nil {
		retCompile.SetPlanSnapshotTS(*planSnapshotTS)
		retCompile.SetPlanGenerationReused(planGenerationReused)
	} else if planGenerationReused {
		err = moerr.NewInternalError(execCtx.reqCtx,
			"reused plan generation is missing its snapshot binding")
		return
	}
	forcePrepare := execCtx.input.isPreparedExpr()
	retCompile.SetBuildPlanFunc(preparedExecutionBuildPlanFunc(
		ses, stmt, forcePrepare, preparedRetry, databaseName, usePreparedDatabase, executionIntent, preparedRadixBinding))
	if executionIntent != nil {
		buildSafe := preparedExecutionBuildPlanFunc(ses, stmt, forcePrepare, preparedRetry, databaseName, usePreparedDatabase, nil, preparedRadixBinding)
		retCompile.SetBuildFallbackPlanFunc(func(ctx context.Context) (*plan2.Plan, error) {
			var safe *plan2.Plan
			if err := execCtx.withRootSQL(schedulingSQL, func() (err error) {
				safe, err = buildSafe(ctx)
				return err
			}); err != nil {
				return nil, err
			}
			if plan2.HasCapturedExecutionAccess(safe) {
				return nil, moerr.NewInternalErrorNoCtx("unscoped retry retained captured execution")
			}
			if !ses.IsBackgroundSession() {
				var authStats statistic.StatsArray
				var err error
				if ses.GetTenantInfo() != nil {
					authStats, err = authenticateCanExecuteStatementAndPlan(ctx, ses.(*Session), stmt, safe)
				}
				if err != nil {
					return nil, err
				}
				stats.PermissionAuth.Add(&authStats)
				authStats, err = checkResultQueryPrivilege(proc, safe, ctx, ses.GetService(), ses.(*Session))
				if err != nil {
					return nil, err
				}
				stats.PermissionAuth.Add(&authStats)
				ses.SetPlan(safe)
			}
			return safe, nil
		})
	}

	err = retCompile.Compile(compileCtx, plan, compileOutputCallback(execCtx, ses, stmt, fill))
	if err != nil {
		return
	}
	retCompile.SetOriginSQL(originSQL)
	return
}

func compileStatementContexts(
	ctx context.Context,
	sql string,
	stmt tree.Statement,
	crs *perfcounter.CounterSet,
) (requestCtx, compileCtx context.Context) {
	requestCtx = perfcounter.AttachCompilePlanMarkKey(ctx, crs)
	if siriusStatementSelected(sql, stmt) {
		return requestCtx, compile.WithSiriusOffload(requestCtx)
	}
	return requestCtx, requestCtx
}

func siriusStatementSelected(sql string, stmt tree.Statement) bool {
	return hasSiriusHint(sql) && !isPerformStatement(stmt)
}

// EXPLAIN ANALYZE and EXPLAIN PHYPLAN execute the inner query only to collect
// runtime data. Their result rows are constructed by the frontend after the
// pipeline finishes, so inner-query batches must never reach the client output
// callback. EXPLAIN ANALYZE SELECT INTO OUTFILE diverts those batches to its
// statement-scoped export owner instead. Apply the same rule both when compiling
// a fresh pipeline and when resetting a cached prepared pipeline for another execution.
func compileOutputCallback(
	execCtx *ExecCtx,
	ses FeSession,
	stmt tree.Statement,
	fill func(*batch.Batch, *perfcounter.CounterSet) error,
) func(*batch.Batch, *perfcounter.CounterSet) error {
	switch stmt.(type) {
	case *tree.ExplainAnalyze:
		return func(bat *batch.Batch, crs *perfcounter.CounterSet) error {
			if bat == nil {
				return nil
			}
			if session, ok := ses.(*Session); ok {
				if ep := session.GetExportConfig(); ep.needExportToFile() {
					// The export file is an externally visible result prefix. Publish
					// before writing so sequence retry cannot replay partial output.
					markSequenceRetryPublished(execCtx)
					return ep.Write(execCtx, crs, bat)
				}
			}
			return nil
		}
	case *tree.ExplainPhyPlan:
		return func(*batch.Batch, *perfcounter.CounterSet) error { return nil }
	default:
		return selectIntoUserVariablesOutputCallback(execCtx, ses, stmt, fill)
	}
}

func buildPlanForCompileRetry(
	ctx context.Context,
	ses FeSession,
	compilerContext plan2.CompilerContext,
	stmt tree.Statement,
	forcePrepare bool,
	preparedRetry *preparedExecutionRetry,
	intent *plan2.ExecutionIntent,
) (*plan2.Plan, error) {
	if intent != nil && !plan2.ProcessAllowsIndexObservation(compilerContext.GetProcess()) {
		intent = nil
	}
	originalContext := compilerContext.GetContext()
	planningContext := originalContext
	if planningContext == nil {
		planningContext = ctx
	}
	compilerContext.SetContext(plan2.WithJSONMergeWarningOrigin(planningContext, plan2.JSONMergeWarningInternalReprepare))
	defer compilerContext.SetContext(originalContext)
	if plan2.HasViewMetadataRequest(planningContext) {
		plan2.ResetViewMetadataRequestForRetry(planningContext)
	} else if plan2.HasViewMetadataRequest(ctx) {
		plan2.ResetViewMetadataRequestForRetry(ctx)
	}
	if ses != nil {
		ctx = function.WithNoUnsignedSubtraction(ctx, mysql.HasSQLMode(sessionSQLMode(ses), "NO_UNSIGNED_SUBTRACTION"))
		ctx = function.WithDivPrecisionIncrement(ctx, sessionDivPrecisionIncrement(ses))
	}
	if preparedRetry != nil && preparedRetry.bindings != nil && !forcePrepare {
		ctx = plan2.WithPreparedUserVariableBindings(ctx, preparedRetry.preparedPlan)
		ctx = plan2.WithPreparedFieldTypes(ctx, preparedRetry.fieldTypes)
		ctx = plan2.WithPreparedTemporalTypes(ctx, preparedRetry.temporalTypes)
		if preparedRetry.fieldTypes != nil || preparedRetry.temporalTypes != nil {
			if preparedRetry.fieldRoutineErr != nil {
				return nil, preparedRetry.fieldRoutineErr
			}
			previous := compilerContext.GetContext()
			compilerContext.SetContext(ctx)
			defer compilerContext.SetContext(previous)
			// Retained FIELD and temporal history belongs to one declaration
			// generation. Validate that generation before
			// binding with retained history; retry is not another history publisher.
			dependencies := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
				CatalogDependencies: preparedRetry.fieldSchemas,
				RoutineDependencies: preparedRetry.fieldRoutines,
			}}}
			resolve := compilerContext.Resolve
			if tcc, ok := compilerContext.(*TxnCompilerContext); ok {
				resolve = tcc.resolveForCatalogValidation
			}
			changed, err := checkModify(dependencies, resolve)
			if err != nil {
				return nil, err
			}
			if changed {
				return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
			// Routine return declarations also belong to this generation, even
			// when the plan has no table dependency or retains the same UINT64 result.
			changed, err = validateRoutinePlanDependencies(ctx, ses, dependencies)
			if err != nil {
				return nil, err
			}
			if changed {
				return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
		}
		bound, err := buildPreparedBoundQuery(ctx, ses, compilerContext, stmt,
			preparedRetry.bindings, preparedRetry.paramVals)
		if errors.Is(err, plan2.ErrViewMetadataSwitchToDerived) {
			if nextCtx, ok, ensureErr := ensureViewMetadataFromCtx(ctx, ViewAdmissionSurfaceInfoSchema); ensureErr != nil {
				return nil, ensureErr
			} else if ok {
				ctx = nextCtx
				compilerContext.SetContext(nextCtx)
				bound, err = buildPreparedBoundQuery(ctx, ses, compilerContext, stmt,
					preparedRetry.bindings, preparedRetry.paramVals)
			}
		}
		if err != nil {
			return nil, err
		}
		if err = plan2.ValidatePreparedWindowParams(ctx, bound.Plan, preparedRetry.paramVals); err != nil {
			return nil, err
		}
		if err = plan2.ValidatePreparedPaginationParams(ctx, bound.Plan, preparedRetry.paramVals); err != nil {
			return nil, err
		}
		return bound.Plan, nil
	}
	// No permission verification is required when retry execute buildPlan.
	var input *plan2.PlanningInput
	if intent != nil && !forcePrepare {
		input = plan2.NewPlanningInput(planningInputRoot(stmt), *intent, planningCompiler(compilerContext))
	}
	retryPlan, err := buildPlanWithPrepareMode(
		ctx, ses, compilerContext, stmt, forcePrepare, input, executionOwnerOf(stmt))
	if errors.Is(err, plan2.ErrViewMetadataSwitchToDerived) {
		if nextCtx, ok, ensureErr := ensureViewMetadataFromCtx(ctx, ViewAdmissionSurfaceInfoSchema); ensureErr != nil {
			return nil, ensureErr
		} else if ok {
			ctx = nextCtx
			compilerContext.SetContext(nextCtx)
			retryPlan, err = buildPlanWithPrepareMode(
				ctx, ses, compilerContext, stmt, forcePrepare, input, executionOwnerOf(stmt))
		}
	}
	if err != nil {
		return nil, err
	}
	// Forced SET-expression plans were already normalized from the parser's
	// global one-based ordinals. Generic prepared plans preserve the original
	// source layout even when the new generation optimizes a parameter away.
	if retryPlan.IsPrepare && !forcePrepare {
		_, _, err = plan2.ResetPreparePlan(compilerContext, retryPlan, tree.ParameterCount(stmt))
	}
	if err != nil {
		return nil, err
	}
	if preparedRetry == nil {
		return retryPlan, nil
	}
	if forcePrepare || retryPlan.GetDdl().GetQuery() != nil || retryPlan.GetDcl().GetSetVariables() != nil {
		runtimePlan, _, err := plan2.FillValuesOfParamsInPlanWithSpecialization(ctx, retryPlan, preparedRetry.paramVals)
		if err != nil {
			return nil, err
		}
		return runtimePlan, plan2.RefreshPreparedCTASInferredColumns(ctx, runtimePlan, retryPlan, stmt)
	}
	if retryPlan.GetQuery() != nil {
		return nil, moerr.NewInternalError(ctx, "prepared query retry has no source bindings")
	}
	return retryPlan, nil
}

func preparedExecutionBuildPlanFunc(
	ses FeSession,
	stmt tree.Statement,
	forcePrepare bool,
	preparedRetry *preparedExecutionRetry,
	bindingDatabase string,
	useBindingDatabase bool,
	executionIntent *plan2.ExecutionIntent,
	preparedRadixBinding *bool,
) func(context.Context) (*plan2.Plan, error) {
	// Retain only the authored policy value, never a mutable prepared handle
	// or a previous EXECUTE request context.
	hasRadixBinding := preparedRadixBinding != nil
	legacyRadixBinding := hasRadixBinding && *preparedRadixBinding
	var intent *plan2.ExecutionIntent
	if executionIntent != nil {
		copy := *executionIntent
		intent = &copy
	}
	return func(ctx context.Context) (*plan2.Plan, error) {
		compilerCtx := ses.GetTxnCompileCtx()
		if hasRadixBinding {
			previous := compilerCtx.GetContext()
			base := previous
			if base == nil {
				base = ctx
			}
			ctx = function.WithPersistedRadixBinding(ctx, legacyRadixBinding)
			compilerCtx.SetContext(function.WithPersistedRadixBinding(base, legacyRadixBinding))
			defer compilerCtx.SetContext(previous)
		}
		if useBindingDatabase {
			// Compile retries rebuild through the session compiler context. Do not
			// let an EXECUTE-time USE leak into that retry, and always restore the
			// session context even when planning fails.
			currentDatabase := compilerCtx.GetDatabase()
			if session, ok := ses.(*Session); ok {
				restoreDatabase := bindSessionDatabaseForStatement(session, bindingDatabase)
				defer restoreDatabase()
			}
			compilerCtx.SetDatabase(bindingDatabase)
			defer compilerCtx.SetDatabase(currentDatabase)
		}
		p, err := buildPlanForCompileRetry(ctx, ses, compilerCtx, stmt, forcePrepare, preparedRetry, intent)
		if err != nil {
			return nil, err
		}
		// A retry can bind a different view body. CTAS discards its source Query
		// in ordinary plans, so it must use the source authorization/replanning
		// path even when the rebuilt plan has no top-level lock references.
		ctas, isCTAS := stmt.(*tree.CreateTable)
		needsAuthorization := len(p.GetQuery().GetSelectLockReferences()) > 0 || (isCTAS && ctas.IsAsSelect)
		if session, ok := ses.(*Session); ok && !session.IsBackgroundSession() && session.GetTenantInfo() != nil && needsAuthorization {
			if _, err = authenticateCanExecuteStatementAndPlan(ctx, session, stmt, p); err != nil {
				return nil, err
			}
		}
		return p, nil
	}
}

func querySchedulingIntent(ses FeSession) schedule.SchedulingIntent {
	intent := schedule.SchedulingIntent{
		PoolFallback:      schedule.PoolFallbackLegacyCompatible,
		EmptyWorkerPolicy: schedule.EmptyWorkerLocalFallback,
		CurrentCNPolicy:   schedule.CurrentCNAllowed,
		WorkerSet: schedule.WorkerSetPolicy{
			Mode: schedule.WorkerSetAll,
		},
	}
	if ses == nil {
		return intent
	}
	if value, err := ses.GetSessionSysVar(queryMaxWorkers); err == nil {
		var maxWorkers int
		switch value := value.(type) {
		case int64:
			maxWorkers = int(value)
		case uint64:
			maxWorkers = int(value)
		case int:
			maxWorkers = value
		}
		if maxWorkers > 0 {
			intent.Explicit = true
			intent.WorkerSet.Mode = schedule.WorkerSetMax
			intent.WorkerSet.MaxWorkers = maxWorkers
		}
	}
	if value, err := ses.GetSessionSysVar(queryPoolStrict); err == nil {
		if boolType, ok := gSysVarsDefs[queryPoolStrict].Type.(SystemVariableBoolType); ok && boolType.IsTrue(value) {
			intent.Explicit = true
			intent.PoolFallback = schedule.PoolFallbackStrict
			intent.EmptyWorkerPolicy = schedule.EmptyWorkerFail
		}
	}
	return intent
}

// Only the client statement owns retry-attempt cardinality. Back-exec SQL is
// derived work under that statement's resource root and contributes resources,
// but it must not claim the root's single attempt owner.
func resourceAttemptOwnerEligible(ses FeSession) bool {
	_, isBackExec := ses.(*backSession)
	return !isBackExec && !ses.IsDerivedStmt()
}

func currentCNPipelineAddress(ses FeSession) string {
	if ses == nil {
		return ""
	}
	pu := getPu(ses.GetService())
	if len(pu.ClusterNodes) == 0 {
		return ""
	}
	return pu.ClusterNodes[0].Addr
}

// Replace the outer text EXECUTE AST with its prepared execution statement.
func (cwft *TxnComputationWrapper) installPreparedExecutionStatement(stmt tree.Statement, owned bool) {
	cwft.freeStmt()
	cwft.stmt = stmt
	cwft.stmtBorrowed = !owned
}
