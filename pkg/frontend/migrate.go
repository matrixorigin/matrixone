// Copyright 2021 - 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"crypto/sha256"
	"encoding/gob"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// migrateController is created in Routine and used to serialize lifecycle
// operations with routine cleanup.
type migrateController struct {
	sync.Mutex
	// Lifecycle operations are serialized. Only completed replay is cached,
	// so a busy destination can refuse admission without consuming a retry.
	migrateDone bool
	migrateErr  error
	// closed indicates if the session has been closed.
	closed bool
	// inProgress indicates if a lifecycle operation is in progress.
	inProgress atomic.Bool
	// operationCancel cancels the active lifecycle operation. It is published
	// together with inProgress while holding the controller lock.
	operationCancel context.CancelFunc
	// cond coordinates lifecycle operations and routine cleanup.
	cond *sync.Cond
	// the id of goroutine that executes the migration
	goroutineID uint64
}

func newMigrateController() *migrateController {
	mc := &migrateController{}
	mc.cond = sync.NewCond(&mc.Mutex)
	return mc
}

// waitAndClose is called before the routine is cleaned up. If a lifecycle
// operation is in progress, it waits for that operation to finish and marks
// the routine closed.
func (mc *migrateController) waitAndClose() {
	mc.startClose()
	mc.waitUntilIdle()
}

func (mc *migrateController) waitUntilIdle() {
	mc.Lock()
	defer mc.Unlock()
	for mc.inProgress.Load() {
		mc.cond.Wait()
	}
}

// startClose seals lifecycle admission and cancels the active operation. It
// does not wait for the operation to finish, but acquiring its mutex can wait.
func (mc *migrateController) startClose() {
	mc.Lock()
	mc.closed = true
	cancel := mc.operationCancel
	mc.cond.Broadcast()
	mc.Unlock()
	if cancel != nil {
		cancel()
	}
}

// tryStartClose seals lifecycle admission and returns the active operation's
// cancellation function without waiting for the controller lock.
func (mc *migrateController) tryStartClose() (context.CancelFunc, bool) {
	if !mc.TryLock() {
		return nil, false
	}
	mc.closed = true
	cancel := mc.operationCancel
	mc.cond.Broadcast()
	mc.Unlock()
	return cancel, true
}

// tryStartCloseWhenIdle prevents new lifecycle operations without waiting for
// or interrupting one that has already started.
func (mc *migrateController) tryStartCloseWhenIdle() bool {
	if !mc.TryLock() {
		return false
	}
	defer mc.Unlock()
	if mc.inProgress.Load() {
		return false
	}
	mc.closed = true
	mc.cond.Broadcast()
	return true
}

// beginOperation starts a lifecycle operation unless the routine is closed or
// another operation is already running.
func (mc *migrateController) beginOperation() bool {
	_, ok := mc.beginOperationWithContext(context.Background())
	return ok
}

// beginOperationWithContext starts a cancelable lifecycle operation. A waiting
// caller is released by operation completion, routine close, or its own
// context cancellation.
func (mc *migrateController) beginOperationWithContext(ctx context.Context) (context.Context, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	stopWakeup := context.AfterFunc(ctx, func() {
		mc.Lock()
		mc.cond.Broadcast()
		mc.Unlock()
	})
	defer stopWakeup()

	mc.Lock()
	defer mc.Unlock()
	for mc.inProgress.Load() && !mc.closed && ctx.Err() == nil {
		mc.cond.Wait()
	}
	return mc.startOperationLocked(ctx)
}

// tryBeginOperation starts a lifecycle operation only if it can proceed
// immediately.
func (mc *migrateController) tryBeginOperation() bool {
	_, ok := mc.tryBeginOperationWithContext(context.Background())
	return ok
}

func (mc *migrateController) tryBeginOperationWithContext(ctx context.Context) (context.Context, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	mc.Lock()
	defer mc.Unlock()
	return mc.startOperationLocked(ctx)
}

func (mc *migrateController) startOperationLocked(ctx context.Context) (context.Context, bool) {
	if mc.closed || ctx.Err() != nil {
		return nil, false
	}
	if mc.inProgress.Load() {
		return nil, false
	}
	operationCtx, cancel := context.WithCancel(ctx)
	mc.goroutineID = GetRoutineId()
	mc.inProgress.Store(true)
	mc.operationCancel = cancel
	return operationCtx, true
}

// endOperation completes a lifecycle operation and wakes a routine waiting
// to close.
func (mc *migrateController) endOperation() {
	mc.Lock()
	defer mc.Unlock()
	if mc.operationCancel != nil {
		mc.operationCancel()
		mc.operationCancel = nil
	}
	mc.inProgress.Store(false)
	mc.goroutineID = 0
	mc.cond.Broadcast()
}

func (mc *migrateController) getGoroutineId() uint64 {
	mc.Lock()
	defer mc.Unlock()
	return mc.goroutineID
}

func migrationRoleState(ses *Session) *query.MigrateConnRoleState {
	if ses.GetTenantInfo() == nil {
		return nil
	}
	principal := currentAuthorizationPrincipal(ses)
	return &query.MigrateConnRoleState{
		AccountID: principal.account, UserID: principal.user,
		PrimaryRoleID: principal.role, AllSecondaryRoles: principal.secondary,
		PrimaryRoleName: principal.roleName, LowerCaseTableNames: parserLowerCaseTableNames(ses),
	}
}

func init() {
	// Gob already handles the scalar and array values with built-in Go types.
	gob.Register(types.Enum(0))
	gob.Register([]types.BF16{})
	gob.Register([]types.Float16{})
}

// Prefix migration snapshots carrying an active session timestamp override so
// older destinations reject the transfer instead of silently dropping it.
var migrationSnapshotTimestampPrefix = []byte("mo:mig:ts:v1\x00")

// The proxy forwards UserDefinedVars as opaque bytes. Keep the read
// minimum and evaluated values in one snapshot so a map-only decoder
// rejects the transfer instead of silently dropping the read minimum.
type migrationSnapshot struct {
	LastCommitTS             timestamp.Timestamp
	FoundRows                uint64
	ShowFields               uint64
	UserVars                 map[string]*UserDefinedVar
	AccessMode               tree.AccessModeType
	SessionIsolation         string
	ImplicitSessionIsolation string
	TimestampOverride        float64
}

func decodeMigrationSnapshot(data []byte) (migrationSnapshot, error) {
	payload := bytes.TrimPrefix(data, migrationSnapshotTimestampPrefix)
	snapshot := migrationSnapshot{
		UserVars: make(map[string]*UserDefinedVar),
	}
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&snapshot); err != nil {
		return migrationSnapshot{}, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	return snapshot, nil
}

func exportMigrationSnapshot(ses *Session, supported bool) ([]byte, error) {
	// Check after the routine's in-flight gate, including multi-statement SET.
	if ses.hasSessionDefault.Load() || ses.GetTxnHandler().hasPendingCharacteristics() {
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	snapshot := migrationSnapshot{
		LastCommitTS: ses.getLastCommitTS(),
		ShowFields:   ses.showFields.Load(),
		AccessMode:   tree.ACCESS_MODE_READ_WRITE,
	}
	if value, _ := ses.GetSessionSysVar("transaction_read_only"); value == int64(1) {
		snapshot.AccessMode = tree.ACCESS_MODE_READ_ONLY
	}
	value, _ := ses.GetSessionSysVar("transaction_isolation")
	level, _ := value.(string)
	if ses.isolationExplicit.Load() {
		snapshot.SessionIsolation = level
	} else {
		snapshot.ImplicitSessionIsolation = level
	}
	if seconds, overridden := ses.rawSessionTimestampOverride(); overridden {
		snapshot.TimestampOverride = seconds
	}
	ses.mu.Lock()
	snapshot.FoundRows = ses.lastFoundRows
	if !supported {
		hasUserVars := len(ses.userDefinedVars) != 0
		ses.mu.Unlock()
		if snapshot.FoundRows != 0 || snapshot.ShowFields != 0 || hasUserVars || !snapshot.LastCommitTS.IsEmpty() ||
			snapshot.AccessMode == tree.ACCESS_MODE_READ_ONLY || snapshot.SessionIsolation != "" ||
			snapshot.TimestampOverride > 0 || ses.hasTimestampSet.Load() {
			return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
		}
		return nil, nil
	}
	snapshot.UserVars = maps.Clone(ses.userDefinedVars)
	ses.mu.Unlock()
	var data bytes.Buffer
	if snapshot.TimestampOverride > 0 {
		data.Write(migrationSnapshotTimestampPrefix)
	}
	if err := gob.NewEncoder(&data).Encode(snapshot); err != nil {
		return nil, err
	}
	return data.Bytes(), nil
}

// Validate the whole SET before applying any assignments. In particular,
// DEFAULT late in a list must not leave earlier session or CN changes behind.
func migrationSetAssignments(sv *tree.SetVar) ([]*tree.VarAssignmentExpr, error) {
	return migrationSetAssignmentsForReplay(sv, false)
}

func migrationSetAssignmentsForReplay(sv *tree.SetVar, skipTimestamp bool) ([]*tree.VarAssignmentExpr, error) {
	assignments := make([]*tree.VarAssignmentExpr, 0, len(sv.Assignments))
	for _, assign := range sv.Assignments {
		if !assign.SetNames && (!assign.System || assign.Global) {
			continue
		}
		// The evaluated session default is restored from the snapshot.
		// A previously consumed one-shot assignment has no state to replay.
		if setsNextTransactionCharacteristic(assign) {
			continue
		}
		// When a migration snapshot is present, it owns the evaluated session
		// timestamp override (or unoverridden zero), avoiding stale/drifting
		// replay of computed or deduplicated SET timestamp statements.
		if skipTimestamp && assign.System && !assign.Global && canonicalSystemVariableName(assign.Name) == "timestamp" {
			continue
		}
		if !migrationReplayableSetValue(assign.Value) ||
			(assign.Reserved != nil && !migrationReplayableSetValue(assign.Reserved)) {
			return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
		}
		assignments = append(assignments, assign)
	}
	return assignments, nil
}

// Replay expressions computed from literals and session system variables.
// Builtins must be known to compute their results from their arguments.
func migrationReplayableSetValue(expr tree.Expr) bool {
	switch e := expr.(type) {
	case *tree.DefaultVal:
		// The SET journal retains only the keyword. The global value may
		// have changed since the source session resolved DEFAULT.
		return false
	case *tree.NumVal, *tree.StrVal, *tree.UnresolvedName:
		return true
	case *tree.VarExpr:
		return e.System && !e.Global && !strings.EqualFold(e.Name, "timestamp")
	case *tree.ParenExpr:
		return migrationReplayableSetValue(e.Expr)
	case *tree.UnaryExpr:
		return migrationReplayableSetValue(e.Expr)
	case *tree.BinaryExpr:
		return migrationReplayableSetValue(e.Left) && migrationReplayableSetValue(e.Right)
	case *tree.CastExpr:
		return migrationReplayableSetValue(e.Expr)
	case *tree.CollateExpr:
		return migrationReplayableSetValue(e.Expr)
	case *tree.FuncExpr:
		ref, ok := e.Func.FunctionReference.(*tree.UnresolvedName)
		if !ok || ref.NumParts != 1 || ref.Star || e.Type != tree.FUNC_TYPE_DEFAULT ||
			e.AggType != 0 || e.WindowSpec != nil || len(e.OrderBy) != 0 {
			return false
		}
		name := ref.ColName()
		if !function.IsRowLocalDataBuiltin(name) && !slices.Contains([]string{
			"concat", "concat_ws", "coalesce", "if", "ifnull", "replace",
			"substr", "substring", "trim", "ltrim", "rtrim",
		}, name) {
			return false
		}
		for _, arg := range e.Exprs {
			if !migrationReplayableSetValue(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// Replay client SQL after role equivalence is established on the destination.
func replayMigrationVariables(ctx context.Context, ses *Session, statements []string, skipTimestamp bool) (map[string]any, error) {
	pending := make(map[string]any)
	for _, sql := range statements {
		stmt, err := mysql.ParseOneWithSQLMode(ctx, sql, parserLowerCaseTableNames(ses), sessionSQLModeForParser(ses))
		if err != nil {
			return nil, err
		}
		_, isSet := stmt.(*tree.SetVar)
		stmt.Free()
		if !isSet {
			return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
		}

		ec := &ExecCtx{
			reqCtx:                 ctx,
			ses:                    ses,
			inMigration:            true,
			migrationSkipTimestamp: skipTimestamp,
			migrationRuntimeVars:   pending,
		}
		resp, err := ExecRequest(ses, ec, &Request{cmd: COM_QUERY, data: []byte(sql)})
		ec.Close()
		if err != nil {
			return nil, err
		}
		if resp != nil && resp.category == ErrorResponse {
			return nil, resp.GetData().(error)
		}
	}
	return pending, nil
}

// Only verified, unrewritten SQL can currently be replayed without moving
// additional session state. Comparisons include the authenticated role, the
// preparation database and SQL mode, and client-visible protocol metadata.
func migrationPrepareProof(ses *Session, stmt *PrepareStmt) []byte {
	if ses.GetTenantInfo() == nil || stmt == nil || stmt.roleRules == nil || len(stmt.roleRules.first) != 0 ||
		stmt.cursor != nil || stmt.optionalRewrites || stmt.IsCloudNonuser || stmt.Sql == "" ||
		len(stmt.getFromSendLongData) != 0 || len(stmt.remapDb) != 0 ||
		!migrationTempTablesMatch(ses, stmt) ||
		stmt.defaultDatabase != ses.GetDatabaseName() ||
		stmt.schedulingSQLMode != sessionSQLModeForParser(ses) ||
		stmt.NativeMode != ses.sqlModeHasMatrixOneNative() ||
		stmt.onlyFullGroupBySet && stmt.OnlyFullGroupBy != ses.sqlModeHasOnlyFullGroupBy() ||
		stmt.noBackslashEscapesSet && stmt.NoBackslashEscapes != ses.sqlModeHasNoBackslashEscapes() {
		return nil
	}
	if !canReplayMigrationStatement(stmt.PrepareStmt) {
		return nil
	}
	control := stmt.PreparePlan.GetDcl().GetPrepare()
	if control == nil {
		return nil
	}
	principal := currentAuthorizationPrincipal(ses)
	// The destination replays session settings before it prepares statements,
	// so a PREPARE-time UPDATE counting mode that differs from the replayed
	// session value must fail the proof. Omitted when false or not an UPDATE so
	// other statements keep their previous digest.
	_, isUpdate := stmt.PrepareStmt.(*tree.Update)
	proof, err := json.Marshal(struct {
		Account, User, Role uint32
		Secondary, Native   bool
		Name, SQL, DB, Mode string
		ParamTypes          []byte
		Columns             [][]byte
		ParameterCount      int
		LowerCaseTableNames int64
		OptimizerHints      string
		CountChangedRows    bool `json:",omitempty"`
	}{
		Account: principal.account, User: principal.user, Role: principal.role,
		Secondary: principal.secondary, Native: stmt.NativeMode,
		Name: stmt.Name, SQL: stmt.Sql, DB: stmt.defaultDatabase, Mode: stmt.schedulingSQLMode,
		ParamTypes: stmt.ParamTypes, Columns: stmt.ColDefData, ParameterCount: len(control.ParamTypes),
		LowerCaseTableNames: parserLowerCaseTableNames(ses), OptimizerHints: stmt.optimizerHints,
		CountChangedRows: isUpdate && stmt.countChangedRows,
	})
	if err != nil {
		return nil
	}
	digest := sha256.Sum256(proof)
	return digest[:]
}

func migrationTempTablesMatch(ses *Session, stmt *PrepareStmt) bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return len(ses.tempTables) == 0 && stmt.tempTableVersion == ses.tempTableVersion
}

func canReplayMigrationStatement(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.Select, *tree.ParenSelect, *tree.Insert, *tree.Update, *tree.Delete, *tree.Replace:
		return true
	default:
		return false
	}
}

func exportMigrationPrepares(ses *Session) ([]*query.PrepareStmt, error) {
	statements := ses.GetPrepareStmts()
	if len(statements) == 0 {
		return nil, nil
	}
	exported := make([]*query.PrepareStmt, 0, len(statements))
	for _, stmt := range statements {
		proof := migrationPrepareProof(ses, stmt)
		if len(proof) == 0 {
			return nil, moerr.GetOkExpectedMigrationPreparedState()
		}
		exported = append(exported, &query.PrepareStmt{
			Name: stmt.Name, SQL: stmt.Sql, ParamTypes: slices.Clone(stmt.ParamTypes), ReplayProof: proof,
		})
	}
	return exported, nil
}

func replayMigrationPrepares(ctx context.Context, ses *Session, stmts []*query.PrepareStmt) (err error) {
	if len(stmts) == 0 {
		return nil
	}
	if len(ses.GetPrepareStmts()) != 0 {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	var maxID uint32
	defer func() {
		if err != nil {
			for _, stmt := range stmts {
				ses.RemovePrepareStmt(stmt.Name)
			}
		}
	}()
	for _, wire := range stmts {
		if err = replayMigrationPrepare(ctx, ses, wire); err != nil {
			return err
		}
		maxID = max(maxID, parsePrepareStmtID(wire.Name))
	}
	if err = context.Cause(ctx); err != nil {
		return err
	}
	ses.SetLastStmtID(maxID)
	return nil
}

func replayMigrationPrepare(ctx context.Context, ses *Session, wire *query.PrepareStmt) error {
	ec := &ExecCtx{reqCtx: ctx, inMigration: true}
	beginStatementAuthorization(ses, ec)
	defer ec.Close()
	rules, err := captureRoleRuleCache(ctx, ses)
	if err != nil {
		return err
	}
	if len(rules.first) != 0 {
		return moerr.GetOkExpectedMigrationPolicyChanged()
	}
	mode := sessionSQLModeForParser(ses)
	// The exported text must describe a single replayable parameterized
	// statement. Preparing it never executes the inner query.
	parsed, err := mysql.ParseWithSQLMode(ctx, wire.SQL, parserLowerCaseTableNames(ses), mode)
	if err != nil {
		return moerr.GetOkExpectedMigrationPreparedState()
	}
	supported := len(parsed) == 1 && canReplayMigrationStatement(parsed[0])
	freeStatements(parsed)
	if !supported {
		return moerr.GetOkExpectedMigrationPreparedState()
	}
	input := &UserInput{rewritePolicy: &rewritePolicySnapshot{roleRules: rules}, rewritePolicyMaterialized: true}
	stmt := tree.NewPrepareString(tree.Identifier(wire.Name), wire.SQL)
	input.stmt = stmt
	input.sql = "prepare " + quoteIdentifierForSQL(wire.Name) + " from ''"
	// PREPARE FROM a string retains ownership of the parsed inner statement.
	if err := doComQuery(ses, ec, input); err != nil {
		return err
	}
	replayed, err := ses.GetPrepareStmt(ctx, wire.Name)
	if err != nil {
		return err
	}
	replayed.ParamTypes = slices.Clone(wire.ParamTypes)
	if mode != replayed.schedulingSQLMode || !bytes.Equal(wire.ReplayProof, migrationPrepareProof(ses, replayed)) {
		return moerr.GetOkExpectedMigrationPreparedState()
	}
	return nil
}
