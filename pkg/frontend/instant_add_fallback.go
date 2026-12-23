// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"maps"
	"slices"
	"strings"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// instantAddCopyFallbackTxnUnlockWait bounds T1's inline remote unlock wait
// for eligible implicit INSTANT -> COPY ADD COLUMN statements. Package-level
// variable so fault-injection tests can shorten the wait deterministically.
var instantAddCopyFallbackTxnUnlockWait = publicationTxnUnlockWait

// instantAddCopyFallbackAuthFunc runs pre-transaction authorization on T2's
// rebuilt statement. Package-level variable so unit tests can inject
// concurrent privilege revocation between T1 and T2.
var instantAddCopyFallbackAuthFunc = authenticateUserCanExecuteStatement

type textExecuteFallbackSnapshot struct {
	rawSQL                     string
	remapDb                    map[string]string
	rewritePolicy              *rewritePolicySnapshot
	parserSQLMode              string
	useParserSQLMode           bool
	isInternalInput            bool
	sameStatementAuthorization bool
}

type binaryExecuteFallbackSnapshot struct {
	sql                     string
	stmtName                string
	cursorRequested         bool
	preparedDefaultDatabase string
	remapDb                 map[string]string
	paramTypes              []byte
	hasParams               bool
	paramNulls              []bool
	paramValues             [][]byte
	longDataPositions       map[int]struct{}
}

type instantAddCopyFallbackState struct {
	ses                 *Session
	origReqCtx          context.Context
	origInput           *UserInput
	defaultDatabase     string
	nextTxnIsolation    pbtxn.TxnIsolation
	hasNextTxnIsolation bool
	isBinaryExecute     bool
	text                textExecuteFallbackSnapshot
	binary              binaryExecuteFallbackSnapshot
}

// isInstantAddColumnFallbackCandidateStmt reports whether stmt is an ALTER
// TABLE statement with at least one ADD COLUMN clause that may take the
// implicit INSTANT path (i.e. no explicit non-DEFAULT ALGORITHM override and
// no partition option).
func isInstantAddColumnFallbackCandidateStmt(stmt tree.Statement) bool {
	alterStmt, ok := stmt.(*tree.AlterTable)
	if !ok || alterStmt == nil || alterStmt.PartitionOption != nil {
		return false
	}
	hasAddCol := false
	for _, opt := range alterStmt.Options {
		switch v := opt.(type) {
		case *tree.AlterAddCol:
			if v != nil {
				hasAddCol = true
			}
		case *tree.AlterTableAddColumnClause:
			if v != nil && len(v.NewColumns) > 0 {
				hasAddCol = true
			}
		case *tree.AlterOptionAlgorithm:
			if v != nil && v.Type != "" && !strings.EqualFold(v.Type, "DEFAULT") {
				// Explicit ALGORITHM=INSTANT must error (never silently fall back
				// to COPY); explicit ALGORITHM=COPY/INPLACE never enters implicit
				// INSTANT execution.
				return false
			}
		}
	}
	return hasAddCol
}

func clonePrepareStmtBinaryParams(prepareStmt *PrepareStmt) (
	paramTypes []byte,
	hasParams bool,
	paramNulls []bool,
	paramValues [][]byte,
	longDataPositions map[int]struct{},
) {
	if prepareStmt == nil {
		return nil, false, nil, nil, nil
	}
	paramTypes = slices.Clone(prepareStmt.ParamTypes)
	if len(prepareStmt.getFromSendLongData) > 0 {
		longDataPositions = maps.Clone(prepareStmt.getFromSendLongData)
	}
	if prepareStmt.params != nil && prepareStmt.params.Length() > 0 {
		n := prepareStmt.params.Length()
		hasParams = true
		paramNulls = make([]bool, n)
		paramValues = make([][]byte, n)
		nulls := prepareStmt.params.GetNulls()
		for i := 0; i < n; i++ {
			if nulls != nil && nulls.Contains(uint64(i)) {
				paramNulls[i] = true
				continue
			}
			paramValues[i] = slices.Clone(prepareStmt.params.GetRawBytesAt(i))
		}
	}
	return paramTypes, hasParams, paramNulls, paramValues, longDataPositions
}

func (b *binaryExecuteFallbackSnapshot) restoreOntoPrepareStmt(
	prepareStmt *PrepareStmt,
	proc *process.Process,
) error {
	if prepareStmt == nil {
		return nil
	}
	prepareStmt.ParamTypes = slices.Clone(b.paramTypes)
	prepareStmt.cursorRequested = b.cursorRequested
	if len(prepareStmt.getFromSendLongData) > 0 {
		clear(prepareStmt.getFromSendLongData)
	}
	if len(b.longDataPositions) > 0 {
		if prepareStmt.getFromSendLongData == nil {
			prepareStmt.getFromSendLongData = make(map[int]struct{}, len(b.longDataPositions))
		}
		for pos := range b.longDataPositions {
			prepareStmt.getFromSendLongData[pos] = struct{}{}
		}
	}
	if b.hasParams {
		if proc == nil || proc.Mp() == nil {
			return moerr.NewInternalErrorNoCtx("missing process memory pool for binary execute fallback")
		}
		mp := proc.Mp()
		if prepareStmt.params != nil {
			if prepareStmt.proc != nil && prepareStmt.proc.GetPrepareParams() == prepareStmt.params {
				prepareStmt.proc.SetPrepareParams(nil)
			}
			if proc.GetPrepareParams() == prepareStmt.params {
				proc.SetPrepareParams(nil)
			}
			prepareStmt.params.Free(prepareStmt.paramsMP)
			prepareStmt.params = nil
			prepareStmt.paramsMP = nil
		}
		vec := vector.NewVec(types.T_text.ToType(), mp)
		for i, val := range b.paramValues {
			if err := vector.AppendBytes(vec, val, b.paramNulls[i], mp); err != nil {
				vec.Free(mp)
				return err
			}
		}
		prepareStmt.params = vec
		prepareStmt.paramsMP = mp
		prepareStmt.proc = proc
	} else if prepareStmt.params != nil {
		if prepareStmt.proc != nil && prepareStmt.proc.GetPrepareParams() == prepareStmt.params {
			prepareStmt.proc.SetPrepareParams(nil)
		}
		if proc != nil && proc.GetPrepareParams() == prepareStmt.params {
			proc.SetPrepareParams(nil)
		}
		prepareStmt.params.CleanOnlyData()
	}
	return nil
}

// captureInstantAddCopyFallbackState checks strict standalone-autocommit
// eligibility BEFORE T1 starts and captures an immutable pre-T1 snapshot only
// for candidate ALTER TABLE ... ADD COLUMN statements. Ordinary statements
// return (nil, false) with zero allocation and leave execCtx.txnUnlockWait == 0.
func captureInstantAddCopyFallbackState(
	ses FeSession,
	execCtx *ExecCtx,
) (*instantAddCopyFallbackState, bool) {
	if execCtx == nil || ses == nil || ses.IsDerivedStmt() || ses.IsBackgroundSession() {
		return nil, false
	}
	userSes, ok := ses.(*Session)
	if !ok || userSes == nil || execCtx.inMigration {
		return nil, false
	}
	if execCtx.stmt == nil || execCtx.cw == nil {
		return nil, false
	}
	if plan2.ForceCopyAddColumnRequested(execCtx.reqCtx) {
		return nil, false
	}

	txnHandler := userSes.GetTxnHandler()
	if txnHandler == nil || txnHandler.IsShareTxn() || txnHandler.InActiveTxn() {
		return nil, false
	}
	if txnHandler.OptionBitsIsSet(OPTION_BEGIN | OPTION_NOT_AUTOCOMMIT) {
		return nil, false
	}
	autocommit, err := autocommitValue(userSes)
	if err != nil || !autocommit {
		return nil, false
	}

	effectiveStmt := execCtx.effectiveTxnStatement
	effectiveDefaultDB := execCtx.effectiveTxnDefaultDatabase
	if effectiveStmt == nil {
		effectiveStmt, effectiveDefaultDB, err = effectiveStatementForTxn(
			execCtx.reqCtx, userSes, execCtx.stmt,
		)
		if err != nil || effectiveStmt == nil {
			return nil, false
		}
	}
	if !isInstantAddColumnFallbackCandidateStmt(effectiveStmt) {
		return nil, false
	}
	alterStmt := effectiveStmt.(*tree.AlterTable)
	defaultDBForTempCheck := effectiveDefaultDB
	if defaultDBForTempCheck == "" {
		defaultDBForTempCheck = userSes.GetDatabaseName()
	}
	if alterStmt.Table != nil && isSessionTemporaryTable(userSes, alterStmt.Table, defaultDBForTempCheck) {
		return nil, false
	}

	nextIso, hasNextIso := txnHandler.nextTxnIsolationSnapshot()
	state := &instantAddCopyFallbackState{
		ses:                 userSes,
		origReqCtx:          execCtx.reqCtx,
		origInput:           execCtx.input,
		defaultDatabase:     userSes.GetDatabaseName(),
		nextTxnIsolation:    nextIso,
		hasNextTxnIsolation: hasNextIso,
	}

	if execCtx.input != nil && execCtx.input.isBinaryProtExecute {
		stmtName := execCtx.input.stmtName
		if stmtName == "" {
			return nil, false
		}
		prepareStmt := execCtx.prepareStmt
		if prepareStmt == nil || !strings.EqualFold(prepareStmt.Name, stmtName) {
			prepareStmt, err = userSes.GetPrepareStmt(execCtx.reqCtx, stmtName)
			if err != nil || prepareStmt == nil {
				return nil, false
			}
		}
		paramTypes, hasParams, paramNulls, paramValues, longDataPositions := clonePrepareStmtBinaryParams(prepareStmt)
		state.isBinaryExecute = true
		state.binary = binaryExecuteFallbackSnapshot{
			sql:                     execCtx.input.getSql(),
			stmtName:                stmtName,
			cursorRequested:         execCtx.input.isCursorExecute,
			preparedDefaultDatabase: execCtx.input.preparedDefaultDatabase,
			remapDb:                 maps.Clone(execCtx.input.remapDb),
			paramTypes:              paramTypes,
			hasParams:               hasParams,
			paramNulls:              paramNulls,
			paramValues:             paramValues,
			longDataPositions:       longDataPositions,
		}
		return state, true
	}

	var rawSQL string
	var remapDb map[string]string
	if tcw, ok := execCtx.cw.(*TxnComputationWrapper); ok {
		rawSQL = tcw.SchedulingSQL()
		remapDb = maps.Clone(tcw.GetRemapDb())
	} else {
		remapDb = maps.Clone(execCtx.remapDb)
	}
	if rawSQL == "" && execCtx.input != nil && len(execCtx.cws) <= 1 {
		rawSQL = execCtx.input.getSql()
	}
	if rawSQL == "" {
		rawSQL = execCtx.sqlOfStmt
	}
	if strings.TrimSpace(rawSQL) == "" {
		return nil, false
	}

	textSnap := textExecuteFallbackSnapshot{
		rawSQL:  rawSQL,
		remapDb: remapDb,
	}
	if execCtx.input != nil {
		textSnap.rewritePolicy = execCtx.input.rewritePolicy
		textSnap.parserSQLMode = execCtx.input.parserSQLMode
		textSnap.useParserSQLMode = execCtx.input.useParserSQLMode
		textSnap.isInternalInput = execCtx.input.isInternalInput
		textSnap.sameStatementAuthorization = execCtx.input.sameStatementAuthorization
	}
	state.text = textSnap
	return state, true
}

func propagateForceCopyAddColumn(
	reqCtx context.Context,
	compiler plan2.CompilerContext,
) func() {
	if compiler == nil || !plan2.ForceCopyAddColumnRequested(reqCtx) {
		return func() {}
	}
	prevCtx := compiler.GetContext()
	planningContext := prevCtx
	if planningContext == nil {
		planningContext = reqCtx
	}
	if plan2.ForceCopyAddColumnRequested(planningContext) {
		return func() {}
	}
	compiler.SetContext(plan2.ForceCopyAddColumn(planningContext))
	return func() {
		compiler.SetContext(prevCtx)
	}
}

func normalizeInstantAddCopyFallbackError(ctx context.Context, err error) error {
	if !plan2.IsInstantAddCopyFallback(err) {
		return err
	}
	if ctx != nil {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return moerr.NewTxnNeedRetryNoCtx()
}

func instantAddCopyFallbackDeferredUnlockError(
	ctx context.Context,
	status lockservice.BoundedUnlockStatus,
) error {
	if ctx != nil {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return moerr.NewTxnNeedRetryNoCtx()
}

func recordSuppressedFallbackTerminalError(
	ctx context.Context,
	ses *Session,
	execCtx *ExecCtx,
	finalErr error,
) {
	if ses == nil || finalErr == nil {
		return
	}
	tenantInfo := ses.GetTenantInfo()
	tenantId := uint32(0)
	if tenantInfo != nil {
		tenantId = tenantInfo.GetTenantID()
	}
	incStatementErrorsCounter(execCtx.tenant, tenantId, execCtx.stmt)
	logRolledBackStatement(ctx, ses, finalErr)
}

func replaceComputationWrapperInSlice(
	cws []ComputationWrapper,
	oldCW ComputationWrapper,
	newCW ComputationWrapper,
) {
	if oldCW == nil || newCW == nil {
		return
	}
	for i := range cws {
		if cws[i] == oldCW {
			cws[i] = newCW
			return
		}
	}
}

func rebuildInstantAddCopyFallbackWrapper(
	t2ReqCtx context.Context,
	state *instantAddCopyFallbackState,
	execCtx *ExecCtx,
) (ComputationWrapper, *UserInput, error) {
	userSes := state.ses
	pu := getPu(userSes.GetService())
	var t2Input *UserInput
	if state.isBinaryExecute {
		prepareStmt, err := userSes.GetPrepareStmt(t2ReqCtx, state.binary.stmtName)
		if err != nil {
			return nil, nil, err
		}
		if prepareStmt == nil || prepareStmt.PrepareStmt == nil || prepareStmt.PreparePlan == nil {
			return nil, nil, moerr.NewInternalError(t2ReqCtx, "prepared statement has no executable statement")
		}
		if err = state.binary.restoreOntoPrepareStmt(prepareStmt, execCtx.proc); err != nil {
			return nil, nil, err
		}
		// Never reuse T1's cached Instant logical plan or compiled topology on T2.
		prepareStmt.needsRebuild = true
		t2Input = newBinaryExecuteUserInput(state.binary.sql, prepareStmt, state.binary.cursorRequested)
		if len(state.binary.remapDb) > 0 {
			t2Input.remapDb = maps.Clone(state.binary.remapDb)
		}
		if state.binary.preparedDefaultDatabase != "" {
			t2Input.preparedDefaultDatabase = state.binary.preparedDefaultDatabase
		}
		execCtx.prepareStmt = prepareStmt
		execCtx.prepareColDef = prepareStmt.ColDefData
	} else {
		t2Input = &UserInput{
			sql:                        state.text.rawSQL,
			rewritePolicy:              state.text.rewritePolicy,
			rewritePolicyMaterialized:  true,
			remapDb:                    maps.Clone(state.text.remapDb),
			parserSQLMode:              state.text.parserSQLMode,
			useParserSQLMode:           state.text.useParserSQLMode,
			isInternalInput:            state.text.isInternalInput,
			sameStatementAuthorization: state.text.sameStatementAuthorization,
		}
		t2Input.genHash()
	}

	prevInput := execCtx.input
	execCtx.input = t2Input
	rebuilt, err := GetComputationWrapper(
		execCtx,
		userSes.GetDatabaseName(),
		userSes.GetUserName(),
		pu.StorageEngine,
		execCtx.proc,
		userSes,
	)
	t2Input.clearRecordFragments()
	if err != nil {
		execCtx.input = prevInput
		return nil, nil, err
	}
	if len(rebuilt) != 1 {
		for _, w := range rebuilt {
			w.Free()
		}
		execCtx.input = prevInput
		return nil, nil, moerr.NewInternalError(t2ReqCtx, "instant add fallback rebuilt unexpected statement count")
	}
	return rebuilt[0], t2Input, nil
}

func reauthorizeInstantAddCopyFallback(
	t2ReqCtx context.Context,
	userSes *Session,
	execCtx *ExecCtx,
	newStmt tree.Statement,
	effectiveStmt tree.Statement,
) error {
	if userSes.GetTenantInfo() == nil || IsPrepareStatement(newStmt) {
		return nil
	}
	// Drop cached privilege verdicts from T1 without invalidating prepared
	// rewrite handles, so a concurrent REVOKE between T1 and T2 is enforced.
	userSes.invalidatePrivilegeCacheOnly()
	userSes.ClearDDLOwnerRoleID()

	checkStmt := func(stmt tree.Statement) error {
		authStats, authErr := func() (statistic.StatsArray, error) {
			restoreDatabase := bindSessionDatabaseForStatement(
				userSes, execCtx.effectiveTxnDefaultDatabase,
			)
			defer restoreDatabase()
			return instantAddCopyFallbackAuthFunc(t2ReqCtx, userSes, stmt)
		}()
		if authErr != nil {
			return authErr
		}
		if statsInfo := statistic.StatsInfoFromContext(t2ReqCtx); statsInfo != nil {
			statsInfo.PermissionAuth.Add(&authStats)
		}
		return nil
	}

	if err := checkStmt(newStmt); err != nil {
		return err
	}
	// For text EXECUTE, newStmt is *tree.Execute (privilegeKindNone); also
	// authorize the resolved inner ALTER TABLE before T2 creates a transaction.
	if effectiveStmt != nil && effectiveStmt != newStmt {
		if err := checkStmt(effectiveStmt); err != nil {
			return err
		}
	}
	return nil
}

func executeStmtWithWorkspaceAndInstantAddFallback(
	ses FeSession,
	statsArr *statistic.StatsArray,
	execCtx *ExecCtx,
) error {
	fallbackState, eligible := captureInstantAddCopyFallbackState(ses, execCtx)
	if !eligible {
		err := executeStmtWithWorkspace(ses, statsArr, execCtx)
		if plan2.IsInstantAddCopyFallback(err) {
			return normalizeInstantAddCopyFallbackError(execCtx.reqCtx, err)
		}
		return err
	}

	userSes := fallbackState.ses
	txnHandler := userSes.GetTxnHandler()
	origReqCtx := fallbackState.origReqCtx

	if execCtx.txnUnlockWait <= 0 {
		execCtx.txnUnlockWait = instantAddCopyFallbackTxnUnlockWait
	}
	execCtx.suppressFallbackRollbackAccounting = true
	defer func() {
		execCtx.suppressFallbackRollbackAccounting = false
		execCtx.txnUnlockWait = 0
	}()

	// Attempt 0 (T1): execute under bounded unlock so remote lock release
	// status is observable after T1 rolls back.
	err := executeStmtWithWorkspace(ses, statsArr, execCtx)
	execCtx.suppressFallbackRollbackAccounting = false
	execCtx.txnUnlockWait = 0

	if !plan2.IsInstantAddCopyFallback(err) {
		return err
	}

	// Clear stale reference to T1's aborted TxnOperator on proc before T2 setup.
	if execCtx.proc != nil {
		execCtx.proc.Base.TxnOperator = nil
	}

	finalizeWithoutT2 := func(finalErr error) error {
		recordSuppressedFallbackTerminalError(origReqCtx, userSes, execCtx, finalErr)
		return finalErr
	}

	// Invariant 1: T1 must have completely rolled back (zero active txn / locks).
	if txnHandler.GetTxn() != nil {
		userSes.Warn(origReqCtx, "skipping instant add copy fallback because T1 transaction is still active")
		return finalizeWithoutT2(moerr.NewTxnNeedRetry(origReqCtx))
	}

	// Invariant 2: only start T2 if T1's remote locks were synchronously
	// confirmed released inline. Never collide with deferred/unreleased locks.
	unlockStatus := txnHandler.LastBoundedUnlockStatus()
	if unlockStatus != lockservice.BoundedUnlockInlineReleased {
		userSes.Warn(
			origReqCtx,
			"skipping instant add copy fallback because T1 bounded unlock did not complete inline",
			zap.String("unlock_status", unlockStatus.String()),
		)
		return finalizeWithoutT2(instantAddCopyFallbackDeferredUnlockError(origReqCtx, unlockStatus))
	}

	if origReqCtx != nil {
		if cause := context.Cause(origReqCtx); cause != nil {
			return finalizeWithoutT2(cause)
		}
	}

	// Build T2's fresh authorization epoch + ForceCopyAddColumn request context.
	t2BaseCtx := origReqCtx
	if t2BaseCtx == nil {
		t2BaseCtx = context.Background()
	}
	var t2Epoch *authorizationEpoch
	if outerEpoch := authorizationEpochFor(t2BaseCtx, userSes); outerEpoch != nil {
		transition := authorizationTransitionContext{
			Context:  t2BaseCtx,
			lifetime: outerEpoch.parent,
		}
		t2BaseCtx, t2Epoch = beginAuthorizationEpoch(transition, userSes, execCtx)
		t2Epoch.entered = true
	} else if origReqCtx != nil {
		t2BaseCtx, t2Epoch = beginAuthorizationEpoch(t2BaseCtx, userSes, execCtx)
		t2Epoch.entered = true
	}
	t2ReqCtx := plan2.ForceCopyAddColumn(t2BaseCtx)

	defer func() {
		if t2Epoch != nil {
			t2Epoch.end()
		}
		execCtx.reqCtx = origReqCtx
		if execCtx.proc != nil && origReqCtx != nil {
			execCtx.proc.ReplaceTopCtx(origReqCtx)
		}
	}()

	execCtx.reqCtx = t2ReqCtx
	if execCtx.proc != nil {
		execCtx.proc.ReplaceTopCtx(t2ReqCtx)
	}

	// Restore default database captured before T1 before rebuilding and re-authorizing.
	if userSes.GetDatabaseName() != fallbackState.defaultDatabase {
		userSes.SetDatabaseName(fallbackState.defaultDatabase)
	}
	if execCtx.proc != nil {
		execCtx.proc.Base.SessionInfo.Database = userSes.GetDatabaseName()
	}

	// Rebuild a brand-new ComputationWrapper purely from immutable pre-T1 state
	// without referencing any T1 wrapper or AST node freed by freeStmt().
	oldCW := execCtx.cw
	newCW, t2Input, buildErr := rebuildInstantAddCopyFallbackWrapper(t2ReqCtx, fallbackState, execCtx)
	if buildErr != nil {
		return finalizeWithoutT2(buildErr)
	}

	// Release T1's wrapper cleanly and install T2's fresh wrapper and state.
	if oldCW != nil && oldCW != newCW {
		oldCW.Free()
	}
	execCtx.cw = newCW
	replaceComputationWrapperInSlice(execCtx.cws, oldCW, newCW)
	execCtx.input = t2Input
	newStmt := newCW.GetAst()
	execCtx.stmt = newStmt
	execCtx.runner = nil
	execCtx.runResult = nil
	execCtx.effectiveTxnStatement = nil
	execCtx.effectiveTxnDefaultDatabase = ""
	execCtx.deferReadOnlyOwnership = false
	execCtx.txnOpt.Close()
	if execCtx.proc != nil {
		execCtx.proc.GetStageCache().Clear()
		execCtx.proc.GetPostDmlSqlList().Clear()
	}
	userSes.ClearDDLOwnerRoleID()
	userSes.SetMysqlResultSet(&MysqlResultSet{})
	userSes.sentRows.Store(0)
	if execCtx.resper != nil {
		execCtx.resper.ResetStatistics()
	}

	effectiveStmt, effectiveDefaultDB, resolveErr := effectiveStatementForTxn(t2ReqCtx, userSes, newStmt)
	if resolveErr != nil {
		return finalizeWithoutT2(resolveErr)
	}
	if effectiveDefaultDB == "" && t2Input != nil {
		effectiveDefaultDB = t2Input.preparedDefaultDatabase
	}
	execCtx.effectiveTxnStatement = effectiveStmt
	execCtx.effectiveTxnDefaultDatabase = effectiveDefaultDB
	installStatementRemap(execCtx, newCW)

	if err = checkFrontendIndexTargetWithCatalog(execCtx, effectiveStmt); err != nil {
		return finalizeWithoutT2(err)
	}

	// Re-run authorization on the freshly built T2 wrapper before opening T2.
	if authErr := reauthorizeInstantAddCopyFallback(
		t2ReqCtx, userSes, execCtx, newStmt, effectiveStmt,
	); authErr != nil {
		return finalizeWithoutT2(authErr)
	}

	// Restore pending one-shot SET TRANSACTION isolation consumed by T1 so T2
	// inherits it. Clear any unconsumed restore on exit so a pre-Create failure
	// cannot leak it to a later statement.
	if fallbackState.hasNextTxnIsolation {
		txnHandler.restoreNextTxnIsolation(fallbackState.nextTxnIsolation, true)
		defer txnHandler.restoreNextTxnIsolation(0, false)
	}

	// Attempt 1 (T2): COPY does not hold A-X, so txnUnlockWait stays 0; single
	// attempt cap enforced (never loops).
	execCtx.txnUnlockWait = 0
	execCtx.suppressFallbackRollbackAccounting = false
	userSes.GetTxnCompileCtx().SetExecCtx(execCtx)

	err = executeStmtWithWorkspace(ses, statsArr, execCtx)
	if plan2.IsInstantAddCopyFallback(err) {
		return normalizeInstantAddCopyFallbackError(t2ReqCtx, err)
	}
	return err
}
