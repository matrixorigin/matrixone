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
	"maps"
	"math"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/mohae/deepcopy"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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
	Release()
	SetOriginSQL(string)
}

type TxnComputationWrapper struct {
	stmt          tree.Statement
	plan          *plan2.Plan
	proc          *process.Process
	ses           FeSession
	compile       Compile
	runResult     *util2.RunResult
	publishedView *publishedViewAttempt

	jsonTablePolicyWarnings uint64

	ifIsExeccute bool
	// stmtBorrowed identifies ASTs owned by a prepared handle, plan cache, or
	// ExecStmt caller. The zero value means the wrapper owns the AST.
	stmtBorrowed bool
	uuid         uuid.UUID
	//holds values of params in the PREPARE
	paramVals []any

	explainBuffer *bytes.Buffer
	binaryPrepare bool
	prepareName   string

	schedulingTrace schedule.TraceRecorder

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

	// protocolVersion is captured when plan is built. The session plan cache
	// uses it instead of the version observed later when execution completes.
	protocolVersion        int64
	indexStats             []indexPrefixDependency
	userVarTypes           []userVariableTypeDependency
	connectionCollation    uint8
	hasConnectionCollation bool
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

func (cwft *TxnComputationWrapper) ResetPlanAndStmt(stmt tree.Statement) {
	cwft.indexStats = nil
	cwft.userVarTypes = nil
	cwft.hasConnectionCollation = false
	cwft.plan = nil
	cwft.publishedView = nil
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
	cwft.indexStats = nil
	cwft.userVarTypes = nil
	cwft.hasConnectionCollation = false
	cwft.plan = nil
	cwft.publishedView = nil
	cwft.proc = nil
	cwft.ses = nil
	cwft.compile = nil
	cwft.runResult = nil
	cwft.paramVals = nil
	cwft.prepareName = ""
	cwft.binaryPrepare = false
	cwft.remapDb = nil
	cwft.schedulingSQL = ""
	cwft.preparedSchedulingSQLMode = ""
	cwft.hasPreparedSchedulingSQLMode = false
	cwft.preparedSchedulingSQL = ""
	cwft.schedulingTrace.Reset()
}

func (cwft *TxnComputationWrapper) ParamVals() []any {
	return cwft.paramVals
}

func (cwft *TxnComputationWrapper) GetProcess() *process.Process {
	return cwft.proc
}

func columnsToMysqlColumns(ctx context.Context, cols []*plan2.ColDef, query *plan.Query) ([]interface{}, error) {
	columns := make([]interface{}, len(cols))
	for i, col := range cols {
		c, err := resultMysqlColumn(ctx, col, query, i)
		if err != nil {
			return nil, err
		}
		columns[i] = c
	}
	return columns, nil
}

func (cwft *TxnComputationWrapper) getColumnsWithResultColumns(ctx context.Context) ([]interface{}, []*plan2.ColDef, error) {
	cols := plan2.GetResultColumnsFromPlan(cwft.plan)
	columns, err := columnsToMysqlColumns(ctx, cols, cwft.plan.GetQuery())
	return columns, cols, err
}

func statementResultColumns(stmt tree.Statement, p *plan.Plan) []*plan2.ColDef {
	if fields := showMetaColumns(stmt); fields != nil {
		cols := make([]*plan2.ColDef, len(fields))
		for i, field := range fields {
			cols[i] = &plan2.ColDef{
				Name:    field.name,
				Typ:     plan2.Type{Id: int32(types.T_varchar), Width: int32(field.width)},
				NotNull: !field.nullable,
			}
		}
		return cols
	}
	cols := plan2.GetResultColumnsFromPlan(p)
	if _, ok := stmt.(*tree.ShowColumns); !ok {
		return cols
	}
	names := []string{"Field", "Type", "Null", "Key", "Default", "Extra", "Comment"}
	if len(cols) == 6 {
		names = names[:6]
	} else if len(cols) != len(names) {
		names = []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}
	}
	cols = make([]*plan2.ColDef, len(names))
	for i, name := range names {
		cols[i] = &plan2.ColDef{Typ: plan2.Type{Id: int32(types.T_char)}, Name: name}
	}
	return cols
}

func (cwft *TxnComputationWrapper) GetColumns(ctx context.Context) ([]interface{}, error) {
	if fields := showMetaColumns(cwft.GetAst()); fields != nil {
		collation, mbmaxlen := showResultCollation(cwft.ses)
		columns := make([]any, len(fields))
		for i, field := range fields {
			columns[i] = field.column(collation, mbmaxlen)
		}
		return columns, nil
	}
	cols := statementResultColumns(cwft.GetAst(), cwft.plan)
	return columnsToMysqlColumns(ctx, cols, cwft.plan.GetQuery())
}

func (cwft *TxnComputationWrapper) GetServerStatus() uint16 {
	return uint16(cwft.ses.GetTxnHandler().GetServerStatus())
}

func checkResultQueryPrivilege(proc *process.Process, p *plan.Plan, reqCtx context.Context, sid string, ses *Session) (statistic.StatsArray, error) {
	var ids []string
	var err error
	var stats statistic.StatsArray
	stats.Reset()

	if ids, err = isResultQuery(proc, p); err != nil || ids == nil {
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

// bindStatementPlan sets the request account before either logical planner
// can resolve catalog scans, including the first query on a new connection.
func (cwft *TxnComputationWrapper) bindStatementPlan(execCtx *ExecCtx, foregroundTenant bool) error {
	if foregroundTenant {
		accountID, err := defines.GetAccountId(execCtx.reqCtx)
		if err != nil {
			return err
		}
		cwft.ses.SetAccountId(accountID)
	}
	if cwft.plan != nil {
		if !cwft.sessionPlanDependenciesChanged() &&
			(len(cwft.indexStats) == 0 || !cwft.ses.GetTxnCompileCtx().indexStatsChanged(cwft.indexStats)) {
			return nil
		}
		cwft.plan, cwft.publishedView = nil, nil
	}
	var attempt *publishedViewAttempt
	p, err := withMaxExecutionBinding(execCtx, func() (p *plan.Plan, err error) {
		if tcc, selectStmt := publishedViewSelectEntry(execCtx, cwft.ses, cwft.stmt); tcc != nil {
			p, attempt, _, err = buildForegroundPublishedView(tcc, selectStmt, execCtx.input.isPreparedExpr())
			return p, err
		}
		return buildPlanWithPrepareMode(execCtx.reqCtx, cwft.ses, cwft.ses.GetTxnCompileCtx(), cwft.stmt, execCtx.input.isPreparedExpr())
	})
	if err == nil {
		cwft.plan, cwft.publishedView = p, attempt
	}
	return err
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
			cwft.recordSchedulingTraceOnCompileError(execCtx.reqCtx)
		}
	}()

	defer RecordStatementTxnID(execCtx.reqCtx, cwft.ses)
	stats := statistic.StatsInfoFromContext(execCtx.reqCtx)

	foregroundTenant := cwft.ses != nil && cwft.ses.GetTenantInfo() != nil && !cwft.ses.IsBackgroundSession()
	if err = cwft.bindStatementPlan(execCtx, foregroundTenant); err != nil {
		return nil, err
	}

	_, isTextProtExecute := cwft.stmt.(*tree.Execute)
	isPreparedExecution := isTextProtExecute || execCtx.input.isBinaryProtExecute
	if !isPreparedExecution {
		if err = checkTransactionPlan(execCtx.reqCtx, cwft.ses, execCtx, cwft.stmt, cwft.plan); err != nil {
			return nil, err
		}
		if err = startMaxExecutionForPlan(execCtx, cwft.plan); err != nil {
			return nil, err
		}
	}

	if foregroundTenant {
		// the content of prepare sql don't need to authenticate when execute stmt
		if !execCtx.input.isBinaryProtExecute {
			var authStats statistic.StatsArray
			if cwft.publishedView != nil {
				authStats, err = cwft.publishedView.authorize(execCtx.reqCtx, cwft.ses.(*Session), cwft.stmt, cwft.plan)
			} else {
				authStats, err = authenticateCanExecuteStatementAndPlan(execCtx.reqCtx, cwft.ses.(*Session), cwft.stmt, cwft.plan)
			}
			if err != nil {
				return nil, err
			}
			// record permission statistics.
			stats.PermissionAuth.Add(&authStats)
		}
	}

	if !cwft.ses.IsBackgroundSession() && !isPreparedExecution {
		cwft.ses.SetPlan(cwft.plan)
		authStats, err := checkResultQueryPrivilege(cwft.proc, cwft.plan, execCtx.reqCtx, cwft.ses.GetService(), cwft.ses.(*Session))
		if err != nil {
			return nil, err
		}
		stats.PermissionAuth.Add(&authStats)
	}

	if isPreparedExecution {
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
			retComp, plan, stmt, sql, stmtOwned, err = initExecuteStmtParamInSession(
				execCtx, owner, cwft.ses, cwft, executePlan, executePlan.GetName(), true)
			if err != nil {
				return nil, err
			}
			if stmtOwned {
				cwft.stmt.Free()
				cwft.stmt = stmt
				cwft.stmtBorrowed = false
			}
			if !cwft.ses.IsBackgroundSession() {
				authStats, err := cwft.authenticateSelectedPrepared(execCtx, owner, stmt, plan)
				if err != nil {
					return nil, err
				}
				stats.PermissionAuth.Add(&authStats)
			}

			cwft.plan = plan
			if !stmtOwned {
				cwft.stmt.Free()
				cwft.stmt = stmt
				cwft.stmtBorrowed = true
			}
		} else {
			// binary protocol execute
			retComp, plan, stmt, sql, stmtOwned, err = initExecuteStmtParamInSession(
				execCtx, owner, cwft.ses, cwft, nil, execCtx.input.stmtName, true)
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
				authStats, err := cwft.authenticateSelectedPrepared(execCtx, owner, stmt, cwft.plan)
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
		if !cwft.ses.IsBackgroundSession() {
			cwft.ses.SetPlan(cwft.plan)
			authStats, err := checkResultQueryPrivilege(cwft.proc, cwft.plan, execCtx.reqCtx, cwft.ses.GetService(), owner)
			if err != nil {
				return nil, err
			}
			stats.PermissionAuth.Add(&authStats)
		}
		refreshProcessStmtProfileForPreparedStmt(cwft.proc, stmt)
		originSQL = sql
		cwft.ifIsExeccute = true

		// reset some special stmt for execute statement
		switch cwft.stmt.(type) {
		case *tree.ShowTableStatus:
			cwft.ses.SetShowStmtType(ShowTableStatus)
			cwft.ses.SetData(nil)
		case *tree.SetVar, *tree.Do, *tree.ShowCreateProcedure, *tree.ShowCreateUserStmt,
			*tree.ShowVariables, *tree.ShowErrors, *tree.ShowWarnings,
			*tree.CreateAccount, *tree.AlterAccount, *tree.DropAccount:
			return nil, nil
		}

		if err := cwft.checkExplicitTableLocks(); err != nil {
			return nil, err
		}

		// A text EXECUTE's original callback was chosen for the wrapper.
		// Bind the actual SELECT's variable target for this execution.
		if !cwft.ses.IsBackgroundSession() {
			if collect := owner.selectIntoOutputCallback(execCtx, cwft.stmt); collect != nil {
				fill = collect
			} else if isTextProtExecute {
				fill = owner.selectAssignmentOutputCallback(execCtx, cwft.stmt, fill)
			}
		}

		if retComp == nil {
			var schedulingSQLMode *string
			if cwft.hasPreparedSchedulingSQLMode {
				schedulingSQLMode = &cwft.preparedSchedulingSQLMode
			}
			cwft.compile, err = createCompile(
				execCtx,
				cwft.ses,
				cwft.proc,
				cwft.ses.GetSql(),
				originSQL,
				schedulingSQLMode,
				cwft.stmt,
				cwft.plan,
				fill,
				false,
				execCtx.prepareStmt.groupConcatMaxLen,
				&cwft.schedulingTrace,
				cwft.publishedView,
			)
			if err != nil {
				return nil, err
			}
			cwft.compile.SetOriginSQL(originSQL)
		} else {
			// retComp
			cwft.proc.ReplaceTopCtx(execCtx.reqCtx)
			// originSQL is the prepared statement text here; the wrapper carries
			// the outer EXECUTE fragment, which cannot contain the inner hint.
			retComp.SetQuerySchedulingIntent(cwft.querySchedulingIntentForPreparedStatement(originSQL))
			retComp.SetSchedulingTraceRecorder(&cwft.schedulingTrace)
			retComp.SetPreparedGroupConcatMaxLen(execCtx.prepareStmt.groupConcatMaxLen)
			if err = retComp.Reset(cwft.proc, getStatementStartAt(execCtx.reqCtx), compileOutputCallback(cwft.stmt, fill), cwft.ses.GetSql()); err != nil {
				return nil, err
			}
			cwft.compile = retComp
		}

	} else {
		if err := cwft.checkExplicitTableLocks(); err != nil {
			return nil, err
		}
		cwft.compile, err = createCompile(
			execCtx,
			cwft.ses,
			cwft.proc,
			execCtx.sqlOfStmt,
			cwft.schedulingSQLOr(execCtx.sqlOfStmt),
			nil,
			cwft.stmt,
			cwft.plan,
			fill,
			false,
			0,
			&cwft.schedulingTrace,
			cwft.publishedView,
		)
		if err != nil {
			return nil, err
		}
	}

	return cwft.compile, err
}

func (cwft *TxnComputationWrapper) RecordExecPlan(ctx context.Context, phyPlan *models.PhyPlan) error {
	if stm := cwft.ses.GetStmtInfo(); stm != nil {
		waitActiveCost := time.Duration(0)
		if handler := cwft.ses.GetTxnHandler(); handler.InActiveTxn() {
			txn := handler.GetTxn()
			if txn != nil {
				waitActiveCost = txn.GetWaitActiveCost()
			}
		}
		opts := []marshalPlanOptions{
			WithWaitActiveCost(waitActiveCost),
			withSchedulingTraceRecorder(&cwft.schedulingTrace),
		}
		handler := NewJsonPlanHandler(ctx, stm, cwft.ses, cwft.plan, phyPlan, opts...)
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
		stm.SetSerializableExecPlan(newSchedulingTracePlanHandler(ctx, traceSnapshot))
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
	}()

	runResult, err := runningCompile.Run(ts)
	// Sync the latest plan after Run (it may have changed due to retry)
	cwft.plan = runningCompile.GetPlan()
	cwft.runResult = runResult
	return runResult, err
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

func preparePlanNeedsRebuild(schemaChanged, modeMismatch, protocolMismatch bool) bool {
	return schemaChanged || modeMismatch || protocolMismatch
}

// preparedVariableTypes retains the PREPARE-time value domain while adapting
// decimal storage to the current value. Most executions do not allocate or
// rebuild: the returned slice changes only when decimal precision changes.
func preparedVariableTypes(ses FeSession, bindings []userVariableTypeDependency) ([]userVariableTypeDependency, bool) {
	var updated []userVariableTypeDependency
	for i, binding := range bindings {
		if !binding.exists || prepareParamKindFromType(binding.valueType.Oid) != vector.PrepareParamDecimal {
			continue
		}
		variable, err := ses.GetUserDefinedVar(binding.name)
		if err != nil || variable.Value == nil || variable.Type == binding.valueType {
			continue
		}
		typ := function.UserVariableDecimalType(variable.Value, prepareParamKindFromType(variable.Type.Oid))
		if typ == binding.valueType {
			continue
		}
		if updated == nil {
			updated = append([]userVariableTypeDependency(nil), bindings...)
		}
		updated[i].valueType = typ
	}
	return updated, updated != nil
}

func withPreparedPlanningContext(execCtx *ExecCtx, compilerCtx *TxnCompilerContext, prepared *PrepareStmt, fn func() error) error {
	return execCtx.withRootSQL(prepared.Sql, prepared.schedulingSQLMode, func() error {
		previousDB := compilerCtx.GetDatabase()
		previousVariables := execCtx.boundUserVariableTypes
		// Replanning must retain the UPDATE count mode selected at PREPARE.
		previousCounts := execCtx.preparedCountChangedRows
		execCtx.preparedCountChangedRows = &prepared.countChangedRows
		execCtx.boundUserVariableTypes = prepared.userVariableTypes
		compilerCtx.SetDatabase(prepared.defaultDatabase)
		defer func() {
			execCtx.boundUserVariableTypes = previousVariables
			execCtx.preparedCountChangedRows = previousCounts
			compilerCtx.SetDatabase(previousDB)
		}()
		return fn()
	})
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
	// Prepared SHOW statements can reuse their AST while changing roles or
	// grants. Recompute admission on every rebuild, before planning that AST.
	if show, ok := authorizationStatement(innerStmt).(*tree.ShowTables); ok {
		show.Admission = tree.ShowTablesUnadmitted
	}
	originPrepareStmt := &tree.PrepareStmt{
		Name:       tree.Identifier(prepareStmt.Name),
		Stmt:       innerStmt,
		Parameters: prepareStmt.parameters,
	}
	var newPlan *plan2.Plan
	compilerCtx := executionSes.GetTxnCompileCtx()
	err = withPreparedPlanningContext(execCtx, compilerCtx, prepareStmt, func() (err error) {
		currentContext := compilerCtx.GetContext()
		warningContext := currentContext
		if warningContext == nil {
			warningContext = execCtx.reqCtx
		}
		compilerCtx.SetContext(plan2.WithJSONMergeWarningOrigin(
			warningContext, plan2.JSONMergeWarningInternalReprepare))
		defer compilerCtx.SetContext(currentContext)
		newPlan, err = buildFn(execCtx.reqCtx, executionSes, compilerCtx, originPrepareStmt)
		return err
	})
	return newPlan, err
}

// initExecuteStmtParam replaces the plan of the EXECUTE by the plan generated by
// the PREPARE and setups the params for the plan.
func initExecuteStmtParam(execCtx *ExecCtx, ses *Session, cwft *TxnComputationWrapper, execPlan *plan.Execute, stmtName string) (*compile.Compile, *plan.Plan, tree.Statement, string, bool, error) {
	return initExecuteStmtParamInSession(execCtx, ses, ses, cwft, execPlan, stmtName, false)
}

func initExecuteStmtParamInSession(
	execCtx *ExecCtx,
	owner *Session,
	executionSes FeSession,
	cwft *TxnComputationWrapper,
	execPlan *plan.Execute,
	stmtName string,
	allowPublishedViewRebind bool,
) (*compile.Compile, *plan.Plan, tree.Statement, string, bool, error) {
	return initExecuteStmtParamWithResolverInSession(
		execCtx,
		owner,
		executionSes,
		cwft,
		execPlan,
		stmtName,
		executionSes.GetTxnCompileCtx().Resolve,
		allowPublishedViewRebind,
	)
}

type preparedSchemaResolver func(
	databaseName string,
	tableName string,
	snapshot *plan.Snapshot,
) (*plan.ObjectRef, *plan.TableDef, error)

func initExecuteStmtParamWithResolver(
	execCtx *ExecCtx,
	ses *Session,
	cwft *TxnComputationWrapper,
	execPlan *plan.Execute,
	stmtName string,
	resolve preparedSchemaResolver,
) (*compile.Compile, *plan.Plan, tree.Statement, string, bool, error) {
	return initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cwft, execPlan, stmtName, resolve, false)
}

func binaryProtocolPrepareParamKind(mysqlType defines.MysqlType) vector.PrepareParamKind {
	switch mysqlType {
	case defines.MYSQL_TYPE_TINY, defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_INT24,
		defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_LONGLONG, defines.MYSQL_TYPE_YEAR, defines.MYSQL_TYPE_BIT:
		return vector.PrepareParamInteger
	case defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TINY_BLOB,
		defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB:
		return vector.PrepareParamBinaryString
	case defines.MYSQL_TYPE_FLOAT:
		return vector.PrepareParamFloat32
	case defines.MYSQL_TYPE_DOUBLE:
		return vector.PrepareParamFloat
	case defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
		return vector.PrepareParamDecimal
	case defines.MYSQL_TYPE_DATE:
		return vector.PrepareParamDate
	case defines.MYSQL_TYPE_TIME:
		return vector.PrepareParamTime
	case defines.MYSQL_TYPE_DATETIME, defines.MYSQL_TYPE_TIMESTAMP:
		return vector.PrepareParamDatetime
	default:
		return vector.PrepareParamNone
	}
}

func bindExecutePreparedParams(reqCtx context.Context, cwft *TxnComputationWrapper, prepareStmt *PrepareStmt, execPlan *plan.Execute, numParams int) error {
	cwft.paramVals = nil
	if prepareStmt.params != nil && prepareStmt.params.Length() > 0 { // use binary protocol
		if prepareStmt.params.Length() != numParams {
			return moerr.NewInvalidInput(reqCtx, "Incorrect arguments to EXECUTE")
		}
		paramCount := prepareStmt.params.Length()
		var kinds []vector.PrepareParamKind
		for i := 0; i < paramCount && i*2+1 < len(prepareStmt.ParamTypes); i++ {
			mysqlType := defines.MysqlType(prepareStmt.ParamTypes[i*2])
			kind := binaryProtocolPrepareParamKind(mysqlType)
			if kind != vector.PrepareParamNone {
				if kinds == nil {
					kinds = make([]vector.PrepareParamKind, paramCount)
				}
				kinds[i] = kind
			}
		}
		if kinds == nil {
			cwft.proc.SetPrepareParams(prepareStmt.params)
		} else {
			cwft.proc.SetPrepareParamsWithMeta(prepareStmt.params, nil, kinds)
		}
		paramVals, err := preparedParamValues(cwft.proc)
		if err != nil {
			return err
		}
		cwft.paramVals = paramVals
	} else if execPlan != nil && len(execPlan.Args) > 0 {
		if len(execPlan.Args) != numParams {
			return moerr.NewInvalidInput(reqCtx, "Incorrect arguments to EXECUTE")
		}
		params, paramVals, paramIsBin, paramKinds, err := buildExecuteUserParams(cwft.proc, execPlan.Args)
		if err != nil {
			return err
		}
		cwft.proc.SetOwnedPrepareParamsWithMeta(params, paramIsBin, paramKinds)
		cwft.paramVals = paramVals
	} else {
		if numParams > 0 {
			return moerr.NewInvalidInput(reqCtx, "Incorrect arguments to EXECUTE")
		}
	}
	return nil
}

func initExecuteStmtParamWithResolverInSession(
	execCtx *ExecCtx,
	owner *Session,
	executionSes FeSession,
	cwft *TxnComputationWrapper,
	execPlan *plan.Execute,
	stmtName string,
	resolve preparedSchemaResolver,
	allowPublishedViewRebind bool,
) (_ *compile.Compile, _ *plan.Plan, _ tree.Statement, _ string, _ bool, err error) {
	finishBinding := startMaxExecutionBinding(execCtx)
	defer func() {
		if finishBinding != nil {
			err = finishBinding(err)
		}
	}()
	reqCtx := execCtx.reqCtx
	var prepareStmt *PrepareStmt
	if execPlan != nil {
		stmtName = execPlan.GetName()
		prepareStmt, err = getSQLExecutePreparedStmt(reqCtx, owner, stmtName)
	} else {
		prepareStmt, err = owner.GetPrepareStmt(reqCtx, stmtName)
	}
	if err != nil {
		return nil, nil, nil, "", false, err
	}
	allowPublishedViewRebind = allowPublishedViewRebind && execCtx.clientSQLRequest && !execCtx.analyzeDerived
	mustRebindPublishedView := prepareStmt.rebindPublishedView || prepareStmt.recheckPublishedView
	if mustRebindPublishedView && !allowPublishedViewRebind {
		return nil, nil, nil, "", false, moerr.NewNotSupported(reqCtx, "published view prepared statement outside client EXECUTE")
	}
	var mode string
	if scope := activeProcedureScope(executionSes); scope != nil {
		mode = scope.sqlMode
	} else {
		mode = sqlModeValue(owner.GetSessionSysVar("sql_mode"))
	}
	sqlMode := mysql.SessionSQLModeForParser(mode)
	currentNoUnsignedSubtraction := mysql.HasSQLMode(sqlMode, mysql.SQLModeNoUnsignedSubtraction)
	reqCtx = function.WithNoUnsignedSubtraction(reqCtx, currentNoUnsignedSubtraction)
	if err := prepareStmt.checkRoleRulePolicy(reqCtx, owner, sqlMode); err != nil {
		return nil, nil, nil, "", false, err
	}
	execCtx.prepareStmt = prepareStmt
	originSQL := prepareStmt.Sql
	preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare()
	currentNativeMode := mysql.HasMatrixOneNativeSQLMode(sqlMode)
	currentOnlyFullGroupBy := mysql.HasSQLMode(sqlMode, "ONLY_FULL_GROUP_BY")
	currentNoBackslashEscapes := mysql.HasSQLMode(sqlMode, "NO_BACKSLASH_ESCAPES")
	currentOptimizerHintsValue, err := owner.GetSessionSysVar("optimizer_hints")
	if err != nil {
		return nil, nil, nil, "", false, err
	}
	currentOptimizerHints, _ := currentOptimizerHintsValue.(string)

	// TODO check if schema change, obj.Obj is zero all the time in 0.6
	eng := cwft.proc.Base.SessionInfo.StorageEngine
	catalogCache := eng.(*disttae.Engine).GetLatestCatalogCache()

	currentTempTableVersion := owner.GetTempTableVersion()
	currentDDLVersion := owner.getDDLVersion()
	refreshExplain := preparedExplainNeedsSubscriptionRefresh(prepareStmt.PrepareStmt, preparePlan.GetSchemas())
	change := refreshExplain || prepareStmt.tempTableVersion != currentTempTableVersion ||
		prepareStmt.ddlVersion != currentDDLVersion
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
	for _, obj := range preparePlan.GetSchemas() {
		if mustRebindPublishedView || refreshExplain {
			// A fresh bind checks the current authorization snapshot.
			break
		}
		if obj.GetSubscriptionName() != "" && validateSubscriptions {
			subscriptionChanged, err := preparedSubscriptionSchemaChanged(resolve, obj)
			if err != nil {
				return nil, nil, nil, "", false, err
			}
			if subscriptionChanged {
				change = true
				break
			}
		}
		// A historical dependency is immutable at its captured snapshot. Newer
		// versions of the current object must not invalidate that plan.
		if plan2.IsSnapshotValid(obj.GetSnapshot()) {
			continue
		}
		accountId := prepareSchemaAccountID(owner.GetAccountId(), obj)
		tblKey := &cache.TableChangeQuery{
			AccountId:    accountId,
			DatabaseId:   uint64(obj.Db),
			DatabaseName: obj.SchemaName,
			Name:         obj.ObjName,
			Version:      uint32(obj.Server),
			TableId:      uint64(obj.Obj),
			Ts:           prepareStmt.Ts,
		}

		if CheckTableDefChange(catalogCache, tblKey) {
			change = true
			break
		}
	}
	if !change && validateSubscriptions {
		prepareStmt.preparedMetadataCheckTS = preparedMetadataTS
	}

	// These DDL plans cache catalog state that is not represented by a table
	// schema version. CREATE PITR stores account/database/table IDs, DROP
	// DATABASE validates publication rows, and qualified ALTER TABLE RENAME
	// validates whether the explicit destination schema identifies a distinct
	// database. Refresh them on every EXECUTE so a catalog change between
	// PREPARE and EXECUTE cannot bypass validation or persist a stale object ID.
	if preparedDDLNeedsCatalogRefresh(prepareStmt.PrepareStmt) {
		change = true
	}
	// SHOW STATUS embeds session counters. Other SHOW rewrites embed subscription publication metadata into their SQL,
	// without recording it as a schema dependency. Rebuild at execution so
	// allowlist and published-table changes are checked in the current txn.
	if preparedShowNeedsCatalogRefresh(prepareStmt.PrepareStmt) {
		change = true
	}

	// FK-sensitive plans also depend on the current foreign_key_checks session
	// value, which does not invalidate prepared statements. Rebuild them for
	// every EXECUTE so both enabled->disabled and disabled->enabled transitions
	// observe the current setting.
	fkSensitive := shouldRebuildPreparePlan(false, preparePlan.Plan)
	modeMismatch := prepareStmt.NativeMode != currentNativeMode ||
		prepareStmt.NoUnsignedSubtraction != currentNoUnsignedSubtraction ||
		prepareStmt.onlyFullGroupBySet && prepareStmt.OnlyFullGroupBy != currentOnlyFullGroupBy ||
		prepareStmt.noBackslashEscapesSet && prepareStmt.NoBackslashEscapes != currentNoBackslashEscapes
	currentTimeZone := executionSes.GetTimeZone()
	timeZoneChanged := prepareStmt.timeZone != nil && prepareStmt.timeZone != currentTimeZone
	protocolVersion := currentProtocolVersion(cwft.proc)
	protocolMismatch := prepareStmt.protocolVersion != 0 &&
		prepareStmt.protocolVersion != protocolVersion
	variableTypes, variableTypesChanged := preparedVariableTypes(executionSes, prepareStmt.userVariableTypes)
	needRebuild := mustRebindPublishedView || prepareStmt.needsRebuild || preparePlanNeedsRebuild(change, modeMismatch, protocolMismatch) || fkSensitive ||
		prepareStmt.optimizerHints != currentOptimizerHints || variableTypesChanged || timeZoneChanged

	var rebuiltColDefData [][]byte
	// Bind before planning only when the plan can depend on the arguments.
	// A schema change can introduce a new integer comparison.
	paramCount := len(preparePlan.ParamTypes)
	bindPublicationParams := paramCount > 0 && len(preparePlan.Plan.GetQuery().GetQueryPublicationReferences()) != 0
	var keyParams *process.Process
	var bindErr error
	boundEarly := bindPublicationParams || len(prepareStmt.integerEqualities) != 0 ||
		(change && prepareStmt.parameters != nil && paramCount > 0)
	if boundEarly {
		bindErr = bindExecutePreparedParams(reqCtx, cwft, prepareStmt, execPlan, paramCount)
		if bindErr == nil {
			keyParams = cwft.proc
			needRebuild = needRebuild || prepareStmt.integerEqualities.Changed(keyParams)
		} else if !needRebuild || bindPublicationParams {
			return nil, nil, nil, originSQL, false, bindErr
		}
	}

	// Rebuild the plan when its dependencies change. Folds and index probes
	// may contain TIMESTAMP values interpreted in the prepare-time zone.
	if needRebuild {
		// Releasing a stale Compile can clear its shared process. Keep this
		// execution's bindings alive across the old and new compile lifetimes.
		if keyParams != nil {
			defer keyParams.BorrowPrepareParams()()
		}
		var manifestChanged bool
		planningStmt := *prepareStmt
		if variableTypesChanged {
			planningStmt.userVariableTypes = variableTypes
		}
		var keys plan2.PreparedIntegerEqualities
		newPlan, err := rebuildPreparePlan(execCtx, executionSes, &planningStmt,
			func(ctx context.Context, ses FeSession, compiler plan2.CompilerContext, stmt tree.Statement) (*plan.Plan, error) {
				previousContext := compiler.GetContext()
				compiler.SetContext(plan2.WithPreparedIntegerEqualities(previousContext, prepareStmt.parameters, keyParams, &keys))
				defer compiler.SetContext(previousContext)
				if bindPublicationParams {
					previous := compiler.GetContext()
					compiler.SetContext(plan2.WithQueryPublicationPrepareParams(previous, cwft.proc))
					defer compiler.SetContext(previous)
				}
				if allowPublishedViewRebind {
					p, attempt, changed, err := tryBuildPublishedViewPrepare(execCtx, ses, stmt)
					if err != nil || p != nil {
						cwft.publishedView = attempt
						manifestChanged = changed
						return p, err
					}
				}
				if prepareStmt.recheckPublishedView {
					return nil, publishedViewDenied(ctx)
				}
				return buildPlan(ctx, ses, compiler, stmt)
			})
		if err != nil {
			return nil, nil, nil, "", false, err
		}
		prepareTs := currentTxnSnapshotTSForProcess(cwft.proc)
		newPreparePlan := newPlan.GetDcl().GetPrepare()
		var txnHaveDDL bool
		switch prepareStmt.PrepareStmt.(type) {
		case *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
			txnHaveDDL = sessionTxnHaveDDL(executionSes)
		}
		columns := getPreparedResultColumnsFromPlan(
			prepareStmt.PrepareStmt, newPlan, txnHaveDDL)
		resper := execCtx.resper
		if executionSes.IsBackgroundSession() {
			resper = owner.GetResponser()
		}
		// SHOW uses its own descriptors, independent of the rebuilt plan.
		// Drop the packet cache and let execution publish fresh metadata.
		var newColDefData [][]byte
		if showMetaColumns(prepareStmt.PrepareStmt) == nil {
			newColDefData, err = resper.MysqlRrWr().MakeColumnDefData(reqCtx, columns, preparedResultOriginsQuery(prepareStmt.PrepareStmt, newPlan))
			if err != nil {
				return nil, nil, nil, "", false, err
			}
		}

		preparePlan = newPreparePlan
		prepareStmt.PreparePlan = newPlan
		prepareStmt.integerEqualities = keys
		if variableTypesChanged {
			prepareStmt.userVariableTypes = variableTypes
		}
		prepareStmt.rebindPublishedView = prepareStmt.rebindPublishedView || cwft.publishedView != nil
		prepareStmt.recheckPublishedView = prepareStmt.recheckPublishedView || manifestChanged
		prepareStmt.authorization = nil
		rebuiltColDefData = newColDefData
		prepareStmt.NativeMode = currentNativeMode
		prepareStmt.NoUnsignedSubtraction = currentNoUnsignedSubtraction
		prepareStmt.OnlyFullGroupBy = currentOnlyFullGroupBy
		prepareStmt.onlyFullGroupBySet = true
		prepareStmt.NoBackslashEscapes = currentNoBackslashEscapes
		prepareStmt.noBackslashEscapesSet = true
		prepareStmt.timeZone = currentTimeZone
		prepareStmt.Ts = prepareTs
		prepareStmt.tempTableVersion = currentTempTableVersion
		prepareStmt.ddlVersion = currentDDLVersion
		// The rebuilt plan has incorporated the metadata visible through this
		// high-watermark. A later logtail event will advance it again.
		prepareStmt.preparedMetadataCheckTS = preparedMetadataTS
		prepareStmt.protocolVersion = protocolVersion
		prepareStmt.optimizerHints = currentOptimizerHints
		// The plan has changed, but its metadata is not published until binding
		// succeeds. A rejected EXECUTE must rebuild this generation again.
		prepareStmt.needsRebuild = true
	}

	// A rebuilt plan and its old cached compile must never be paired, even
	// when this execution expires before its new compile starts.
	hadStaleCompile := needRebuild && prepareStmt.compile != nil
	if hadStaleCompile {
		prepareStmt.compile.FreeOperator()
		prepareStmt.compile.SetIsPrepare(false)
		prepareStmt.compile.Release()
		prepareStmt.compile = nil
	}

	if _, describing := execCtx.stmt.(*tree.ExplainStmt); !describing {
		if err := guardReadOnlyCommand(reqCtx, executionSes, prepareStmt.PrepareStmt); err != nil {
			return nil, nil, nil, "", false, err
		}
		if err := checkTransactionPlan(reqCtx, executionSes, execCtx, prepareStmt.PrepareStmt, preparePlan.Plan); err != nil {
			return nil, nil, nil, "", false, err
		}
	}
	if finishBinding != nil {
		finishBinding(nil)
		finishBinding = nil
	}
	if err := startMaxExecutionForPlan(execCtx, preparePlan.Plan); err != nil {
		return nil, nil, nil, "", false, err
	}
	reqCtx = execCtx.reqCtx
	// A cached legacy result scan has no data file to reopen. Check the
	// metadata again so a previous bind cannot outlive its TTL.
	if err := revalidatePreparedLegacyResults(reqCtx, cwft.proc.Base.FileService, owner.GetTenantInfo(), preparePlan.Plan); err != nil {
		return nil, nil, nil, "", false, err
	}

	groupConcatMaxLen := max(prepareStmt.groupConcatMaxLen, sessionGroupConcatMaxLen(owner))

	// Recreate the cached compile only when a plan dependency changed.
	// Otherwise the cached compile is reused as-is: Compile.Reset clears
	// the per-execution state, including the pipeline edges' terminal state
	// (see Scope.resetForReuse), so reuse is safe and avoids the
	// per-execution recompilation overhead that regressed TPCC. A nil cache
	// means the statement is not eligible for prepare-time compile (e.g. AP
	// query); recompiling would fail with ErrCantCompileForPrepare on every
	// execution, so leave it to the regular compile path (isPrepare=false).
	// See: https://github.com/matrixorigin/matrixone/issues/25614
	if hadStaleCompile {
		executionIntent := querySchedulingIntentForStatementWithSQLMode(
			owner, originSQL, prepareStmt.schedulingSQLMode)
		if !prepareStmt.rebindPublishedView && !prepareStmt.recheckPublishedView && !executionSes.IsBackgroundSession() && canCachePreparedMetadataCompile(prepareStmt.PrepareStmt) {
			if _, ok := preparePlan.Plan.Plan.(*plan.Plan_Query); ok &&
				shouldCachePrepareCompile(preparePlan.Plan) && !executionIntent.Explicit {
				// Prepare-time compiles are cached and must not retain a statement-owned trace.
				// The execution path attaches the current wrapper trace after cache retrieval.
				comp, err := createCompile(execCtx, executionSes, cwft.proc, originSQL, originSQL, &prepareStmt.schedulingSQLMode, prepareStmt.PrepareStmt, preparePlan.Plan, owner.GetOutputCallback(execCtx), true, groupConcatMaxLen, nil, nil)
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
		}
	}
	if boundEarly {
		// Keep the normal metadata-rebuild lifecycle even if binding failed.
		if bindErr != nil {
			return nil, nil, nil, originSQL, false, bindErr
		}
		if len(preparePlan.ParamTypes) != paramCount {
			return nil, nil, nil, originSQL, false, moerr.NewInvalidInput(reqCtx, "Incorrect arguments to EXECUTE")
		}
	} else if err := bindExecutePreparedParams(reqCtx, cwft, prepareStmt, execPlan, len(preparePlan.ParamTypes)); err != nil {
		return nil, nil, nil, originSQL, false, err
	}
	// A relational source containing bare markers needs the runtime numeric
	// domains before its filters, sort keys and set coercions are bound. Keep
	// this execution's plan separate from the saved PREPARE generation.
	executionPlan := preparePlan.Plan
	integerSourceTypes := plan2.NeedsIntegerAssignmentSourceTypes(executionPlan)
	if integerSourceTypes {
		specialized, err := rebuildPreparePlan(execCtx, executionSes, prepareStmt,
			func(ctx context.Context, ses FeSession, compiler plan2.CompilerContext, stmt tree.Statement) (*plan.Plan, error) {
				previous := compiler.GetContext()
				bindingContext := plan2.WithPreparedIntegerEqualities(previous, prepareStmt.parameters, cwft.proc, nil)
				bindingContext = plan2.WithIntegerAssignmentSourceParams(bindingContext, cwft.proc, prepareStmt.parameters)
				if bindPublicationParams {
					bindingContext = plan2.WithQueryPublicationPrepareParams(bindingContext, cwft.proc)
				}
				compiler.SetContext(bindingContext)
				defer compiler.SetContext(previous)
				return buildPlan(ctx, ses, compiler, stmt)
			})
		if err != nil {
			return nil, nil, nil, "", false, err
		}
		executionPlan = specialized.GetDcl().GetPrepare().Plan
	}
	// A cached prepared Compile already owns a materialized worker topology.
	// Explicit scheduling intent must be evaluated for this execution, so it
	// cannot reuse a topology compiled under the prepare-time defaults. Keep a
	// default cached topology dormant, though: prepared compiles already coexist
	// with other statement compiles on the session process, and it may become
	// reusable if a session-level scheduling override is later cleared.
	cwft.preparedSchedulingSQLMode = prepareStmt.schedulingSQLMode
	cwft.hasPreparedSchedulingSQLMode = true
	cwft.preparedSchedulingSQL = originSQL
	retComp := prepareStmt.compile
	if executionSes.IsBackgroundSession() || queryPublicationPlanIsDynamic(preparePlan.Plan) || integerSourceTypes {
		// A cached compile owns pipelines tied to the client process used at
		// PREPARE time. A procedure executes with a distinct background process.
		retComp = nil
	}
	if retComp != nil && querySchedulingIntentForStatementWithSQLMode(
		owner, originSQL, prepareStmt.schedulingSQLMode).Explicit {
		retComp = nil
	}
	executionStmt, owned, err := freshPreparedCloneStatement(reqCtx, prepareStmt)
	if err != nil {
		return nil, nil, nil, "", false, err
	}
	if needRebuild {
		prepareStmt.ColDefData = rebuiltColDefData
		if execCtx.input != nil && execCtx.input.isBinaryProtExecute {
			execCtx.prepareColDef = rebuiltColDefData
		}
		prepareStmt.needsRebuild = false
	}
	// A rejected EXECUTE must not publish an expanded limit to its handle.
	prepareStmt.groupConcatMaxLen = groupConcatMaxLen
	return retComp, executionPlan, executionStmt, originSQL, owned, nil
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

func currentTxnSnapshotTS(ses *Session) timestamp.Timestamp {
	if ses == nil || ses.GetProc() == nil {
		return timestamp.Timestamp{}
	}
	return currentTxnSnapshotTSForProcess(ses.GetProc())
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

func preparedSubscriptionSchemaChanged(resolve preparedSchemaResolver, expected *plan.ObjectRef) (bool, error) {
	if expected.GetPubInfo() == nil {
		return true, nil
	}
	currentRef, currentDef, err := resolve(
		expected.GetSubscriptionName(),
		expected.GetObjName(),
		nil,
	)
	if err != nil {
		return false, err
	}
	if currentRef == nil || currentDef == nil || currentRef.GetPubInfo() == nil {
		return true, nil
	}
	expectedTenant := expected.GetPubInfo().GetTenantId()
	if plan2.IsSnapshotValid(expected.GetSnapshot()) {
		if currentRef.GetSubscriptionName() != expected.GetSubscriptionName() ||
			currentRef.GetPubInfo().GetTenantId() != expectedTenant {
			return true, nil
		}
		currentRef, currentDef, err = resolve(
			expected.GetSubscriptionName(),
			expected.GetObjName(),
			expected.GetSnapshot(),
		)
		if err != nil {
			return false, err
		}
		if currentRef == nil || currentDef == nil || currentRef.GetPubInfo() == nil {
			return true, nil
		}
	}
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
	switch ddl := authorizationStatement(stmt).(type) {
	case *tree.CreateDatabase:
		return ddl.SubscriptionOption != nil
	case *tree.CreatePitr, *tree.DropDatabase, *tree.CloneTable:
		return true
	case *tree.AlterTable:
		// LIST and RANGE additions bind predicates against live partition
		// rows. Another session can change them without changing the parent
		// table schema version between PREPARE and EXECUTE.
		if _, ok := ddl.PartitionOption.(*tree.AlterPartitionAddPartitionClause); ok {
			return true
		}
		for _, opt := range ddl.Options {
			if rename, ok := opt.(*tree.AlterOptionTableName); ok && rename.Name != nil && rename.Name.GetDBName() != "" {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func preparedShowNeedsCatalogRefresh(stmt tree.Statement) bool {
	switch authorizationStatement(stmt).(type) {
	case *tree.ShowCreateDatabase, *tree.ShowCreateTable, *tree.ShowCreateView,
		*tree.ShowStatus, *tree.ShowTables, *tree.ShowColumns, *tree.ShowTableStatus, *tree.ShowIndex,
		*tree.ShowTableNumber, *tree.ShowColumnNumber, *tree.ShowTableValues:
		return true
	default:
		return false
	}
}

// A prepared EXPLAIN may have a named subscription view as a dependency
// without recording the publication membership used to bind its definition.
// Check membership again even when the view's own catalog version is unchanged.
func preparedExplainNeedsSubscriptionRefresh(stmt tree.Statement, schemas []*plan.ObjectRef) bool {
	switch stmt.(type) {
	case *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
		if _, ok := authorizationStatement(stmt).(*tree.Select); !ok {
			return false
		}
		for _, schema := range schemas {
			if schema.GetSubscriptionName() != "" {
				return true
			}
		}
	}
	return false
}

func preparedParamValues(proc *process.Process) ([]any, error) {
	params := proc.GetPrepareParams()
	if params == nil || params.Length() == 0 {
		return nil, nil
	}
	values := make([]any, params.Length())
	for i := range values {
		if params.IsNull(uint64(i)) {
			continue
		}
		raw, err := proc.GetPrepareParamsAt(i)
		if err != nil {
			return nil, err
		}
		values[i] = plan2.ParamValue{Value: string(raw), IsBin: proc.GetPrepareParamIsBin(i)}
	}
	return values, nil
}

func buildExecuteUserParams(
	proc *process.Process,
	args []*plan.Expr,
) (
	params *vector.Vector,
	paramVals []any,
	paramIsBin []bool,
	paramKinds []vector.PrepareParamKind,
	err error,
) {
	params = vector.NewVec(types.T_text.ToType())
	defer func() {
		if err != nil {
			params.Free(proc.Mp())
		}
	}()
	paramVals = make([]any, len(args))
	paramIsBin = make([]bool, len(args))
	paramKinds = make([]vector.PrepareParamKind, len(args))
	for i, arg := range args {
		exprImpl := arg.Expr.(*plan.Expr_V)
		var param any
		param, err = proc.GetResolveVariableFunc()(exprImpl.V.Name, exprImpl.V.System, exprImpl.V.Global)
		if err != nil {
			return
		}
		resolveIsBin := proc.GetResolveVariableIsBinFunc()
		if resolveIsBin != nil {
			paramIsBin[i], err = resolveIsBin(exprImpl.V.Name, exprImpl.V.System, exprImpl.V.Global)
			if err != nil {
				return
			}
		}
		resolveKind := proc.GetResolveVariablePrepareParamKindFunc()
		if resolveKind != nil {
			paramKinds[i], err = resolveKind(exprImpl.V.Name, exprImpl.V.System, exprImpl.V.Global)
			if err != nil {
				return
			}
			// SQL EXECUTE markers use their resolved string type, even when
			// the supplying user variable is a binary string.
			if paramKinds[i] == vector.PrepareParamBinaryString {
				paramKinds[i] = vector.PrepareParamNone
			}
		} else {
			paramKinds[i] = prepareParamKindFromValue(param)
		}
		err = util.AppendAnyToStringVector(proc, param, params)
		if err != nil {
			return
		}
		paramVals[i] = plan2.ParamValue{Value: param, IsBin: paramIsBin[i]}
	}
	return
}

func shouldCachePrepareCompile(p *plan.Plan) bool {
	if queryPublicationPlanIsDynamic(p) || plan2.NeedsIntegerAssignmentSourceTypes(p) {
		return false
	}
	if p == nil {
		return true
	}
	query := p.GetQuery()
	if query == nil {
		return true
	}
	for _, node := range query.GetNodes() {
		if node.GetExtraOptions() == plan2.PublishedViewStreamOption {
			return false
		}
		if node != nil && node.GetExternScan() != nil && node.GetExternScan().GetIcebergScan() != nil {
			// Iceberg tasks are resolved from an external snapshot while the
			// pipeline is compiled. That snapshot is not covered by MatrixOne's
			// schema-change timestamp, so a cached Compile would keep scanning the
			// old snapshot across EXECUTE calls. If Iceberg planning moves to an
			// execution-time operator in the future this restriction can be
			// revisited without weakening the generic prepared-statement cache.
			return false
		}
	}
	return !query.GetHasForeignKeyAction()
}

func shouldRebuildPreparePlan(schemaChanged bool, p *plan.Plan) bool {
	if queryPublicationPlanIsDynamic(p) {
		return true
	}
	if schemaChanged || p == nil {
		return schemaChanged
	}
	query := p.GetQuery()
	return query != nil && query.GetHasForeignKeyAction()
}

// The session setter normalizes this value to int64. A zero floor leaves
// aggregate construction to the ordinary resolver (including its error checks).
func sessionGroupConcatMaxLen(ses *Session) uint64 {
	value, err := ses.GetSessionSysVar("group_concat_max_len")
	n, ok := value.(int64)
	if err != nil || !ok || n <= 0 {
		return 0
	}
	return uint64(n)
}

func createCompile(
	execCtx *ExecCtx,
	ses FeSession,
	proc *process.Process,
	originSQL string,
	schedulingSQL string,
	schedulingSQLMode *string,
	stmt tree.Statement,
	plan *plan2.Plan,
	fill func(*batch.Batch, *perfcounter.CounterSet) error,
	isPrepare bool,
	groupConcatMaxLen uint64,
	schedulingTrace *schedule.TraceRecorder,
	published *publishedViewAttempt,
) (retCompile *compile.Compile, err error) {

	addr := currentCNPipelineAddress(ses)
	pu := getPu(ses.GetService())
	proc.ReplaceTopCtx(execCtx.reqCtx)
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
	crs := new(perfcounter.CounterSet)
	execCtx.reqCtx = perfcounter.AttachCompilePlanMarkKey(execCtx.reqCtx, crs)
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
	retCompile = compile.NewCompile(
		addr,
		ses.GetDatabaseName(),
		ses.GetSql(),
		tenant,
		ses.GetUserName(),
		ses.GetTxnHandler().GetStorage(),
		proc,
		stmt,
		ses.GetIsInternal(),
		deepcopy.Copy(ses.getCNLabels()).(map[string]string),
		getStatementStartAt(execCtx.reqCtx),
	)
	if responder := ses.GetResponser(); responder != nil {
		capability := responder.GetU32(CAPABILITY)
		retCompile.SetClientFoundRows(capability != math.MaxUint32 && capability&CLIENT_FOUND_ROWS != 0)
	}
	retCompile.SetIsPrepare(isPrepare)
	retCompile.SetPreparedGroupConcatMaxLen(groupConcatMaxLen)
	if schedulingSQL == "" {
		schedulingSQL = originSQL
	}
	if schedulingSQLMode != nil {
		retCompile.SetQuerySchedulingIntent(querySchedulingIntentForStatementWithSQLMode(
			ses, schedulingSQL, *schedulingSQLMode))
	} else {
		retCompile.SetQuerySchedulingIntent(querySchedulingIntentForStatement(ses, schedulingSQL))
	}
	if resourceAttemptOwnerEligible(ses) {
		retCompile.SetResourceAttemptOwnerEligible()
	}
	retCompile.SetSchedulingTraceRecorder(schedulingTrace)
	if alter, ok := stmt.(*tree.AlterTable); ok {
		retCompile.SetAlterCopyReplanner(func(_ *compile.Compile, names map[string]bool) (*plan2.Plan, error) {
			return plan2.BuildAlterTableCopy(alter, ses.GetTxnCompileCtx(), names)
		})
	}
	if published != nil {
		if !published.authorized || published.bound.Plan != plan {
			err = publishedViewDenied(execCtx.reqCtx)
			return
		}
		if err = retCompile.SetAuthorizedPublishedViewExecution(published.bound, published.txnID, published.snapshot); err != nil {
			return
		}
	} else {
		forcePrepare := execCtx.input.isPreparedExpr()
		retCompile.SetBuildPlanFunc(func(ctx context.Context) (*plan2.Plan, error) {
			return buildCurrentPlanForCompileRetry(ctx, ses, stmt, forcePrepare)
		})
	}

	err = retCompile.Compile(execCtx.reqCtx, plan, compileOutputCallback(stmt, fill))
	if err != nil {
		return
	}
	retCompile.SetOriginSQL(originSQL)
	return
}

// Executing EXPLAIN produces its own result after the pipeline finishes. Keep
// underlying rows suppressed both when compiling and when resetting a saved compile.
func compileOutputCallback(stmt tree.Statement, fill func(*batch.Batch, *perfcounter.CounterSet) error) func(*batch.Batch, *perfcounter.CounterSet) error {
	switch stmt.(type) {
	case *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
		return func(*batch.Batch, *perfcounter.CounterSet) error { return nil }
	default:
		return fill
	}
}

func buildCurrentPlanForCompileRetry(ctx context.Context, ses FeSession, stmt tree.Statement, forcePrepare bool) (*plan2.Plan, error) {
	compilerCtx := ses.GetTxnCompileCtx()
	compilerCtx.mu.Lock()
	execCtx := compilerCtx.execCtx
	compilerCtx.mu.Unlock()
	var prepared *PrepareStmt
	if execCtx != nil {
		prepared = execCtx.prepareStmt
		if cw, ok := execCtx.cw.(*TxnComputationWrapper); ok && cw.hasPreparedSchedulingSQLMode && prepared != nil {
			var retryPlan *plan2.Plan
			err := withPreparedPlanningContext(execCtx, compilerCtx, prepared, func() (err error) {
				retryPlan, err = buildPlanForCompileRetry(ctx, ses, compilerCtx, stmt, forcePrepare, prepared)
				return err
			})
			return retryPlan, err
		}
	}
	return buildPlanForCompileRetry(ctx, ses, compilerCtx, stmt, forcePrepare, prepared)
}

func withSessionNoUnsignedSubtraction(ctx context.Context, ses FeSession) context.Context {
	if ses == nil {
		return ctx
	}
	var mode string
	if scope := activeProcedureScope(ses); scope != nil {
		mode = scope.sqlMode
	} else {
		mode = sqlModeValue(ses.GetSessionSysVar("sql_mode"))
	}
	return function.WithNoUnsignedSubtraction(ctx, mysql.HasSQLMode(mode, mysql.SQLModeNoUnsignedSubtraction))
}

func buildPlanForCompileRetry(
	ctx context.Context,
	ses FeSession,
	compilerContext plan2.CompilerContext,
	stmt tree.Statement,
	forcePrepare bool,
	prepared *PrepareStmt,
) (*plan2.Plan, error) {
	ctx = withSessionNoUnsignedSubtraction(ctx, ses)
	if prepared != nil {
		currentContext := compilerContext.GetContext()
		warningContext := currentContext
		if warningContext == nil {
			warningContext = ctx
		}
		warningContext = plan2.WithPreparedIntegerEqualities(warningContext, prepared.parameters, ses.GetProc(), nil)
		stmt = plan2.PreparedStatementForBinding(warningContext, stmt)
		warningContext = plan2.WithJSONMergeWarningOrigin(warningContext, plan2.JSONMergeWarningInternalReprepare)
		if plan2.NeedsIntegerAssignmentSourceTypes(prepared.PreparePlan) {
			warningContext = plan2.WithIntegerAssignmentSourceParams(warningContext, compilerContext.GetProcess(), prepared.parameters)
		}
		compilerContext.SetContext(warningContext)
		defer compilerContext.SetContext(currentContext)
	}
	// No permission verification is required when retry execute buildPlan.
	retryPlan, err := buildPlanWithPrepareOptions(
		ctx, ses, compilerContext, stmt, forcePrepare || prepared != nil, forcePrepare, nil)
	if err != nil {
		return nil, err
	}
	if err := checkTransactionPlan(ctx, ses, nil, stmt, retryPlan); err != nil {
		return nil, err
	}
	if process.StatementTimeoutFromContext(ctx) == process.StatementTimeoutExecution && !compile.IsReadOnlySelectPlan(retryPlan) {
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	// SET-expression plans use the surrounding statement's parser ordinals.
	// An EXECUTE retry instead uses its saved PREPARE signature.
	if retryPlan.IsPrepare && !forcePrepare {
		var parameters *tree.ParameterRange
		if prepared != nil {
			parameters = prepared.parameters
		}
		_, _, err = plan2.ResetPreparePlanWithParameters(compilerContext, retryPlan, parameters)
	}
	return retryPlan, err
}

func querySchedulingIntent(ses FeSession) schedule.SchedulingIntent {
	if intent, ok := inheritedQuerySchedulingIntent(ses); ok {
		return intent
	}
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
