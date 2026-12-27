// Copyright 2022 Matrix Origin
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
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	DefaultRpcBufferSize = 1 << 10
)

const (
	FPHandleRequest = iota
	FPExecRequest
	FPDoComQuery
	FPDoComQueryInBack
	FPStmtWithResponse
	FPStmtWithResponseCreateAsSelect
	FPDispatchStmt
	FPExecStmt
	FPExecStmtBeforeCompile
	FPExecStmtInBack
	FPExecStmtInBackBeforeCompile
	FPExecStmtWithTxn
	FPExecStmtWithWorkspace
	FPExecStmtWithWorkspaceBeforeStart
	FPExecStmtWithWorkspaceBeforeEnd
	FPExecStmtWithIncrStmt
	FPExecStmtWithIncrStmtBeforeIncr
	FPExecStmtInSameSession
	FPExecInFrontEnd
	FPExecInFrontEndInBack
	FPInBackUse
	FPInBackCreateDatabase
	FPInBackDropDatabase
	FPInBackGrant
	FPInBackRevoke
	FPStatusStmtInBack
	FPCleanup
	FPBeginTxn
	FPSetRole
	FPUse
	FPPrepareStmt
	FPPrepareString
	FPPauseDaemonTask
	FPCancelDaemonTask
	FPResumeDaemonTask
	FPCreateSQLTask
	FPAlterSQLTask
	FPDropSQLTask
	FPExecuteSQLTask
	FPShowSQLTasks
	FPShowSQLTaskRuns
	FPDeallocate
	FPReset
	FPSetVar
	FPShowVariables
	FPShowErrors
	FPAnalyzeStmt
	FPCheckTableStmt
	FPShowProfileStmt
	FPExplainStmt
	FPInternalCmdFieldList
	FPInternalCmdGetSnapshotTs
	FPInternalCmdGetDatabases
	FPInternalCmdGetMoIndexes
	FPInternalCmdGetDdl
	FPInternalCmdGetObject
	FPInternalCmdObjectList
	FPInternalCmdCheckSnapshotFlushed
	FPCreatePublication
	FPAlterPublication
	FPDropPublication
	FPCreateSubscription
	FPShowSubscriptions
	FPCreateStage
	FPDropStage
	FPAlterStage
	FPRemoveStageFiles
	FPCreateAccount
	FPDropAccount
	FPAlterAccount
	FPAlterDataBaseConfig
	FPCreateUser
	FPDropUser
	FPAlterUser
	FPAlterRole
	FPAlterRoleAddRule
	FPAlterRoleDropRule
	FPShowRules
	FPCreateRole
	FPDropRole
	FPCreateFunction
	FPDropFunction
	FPCreateProcedure
	FPDropProcedure
	FPCallStmt
	FPGrant
	FPRevoke
	FPKill
	FPShowAccounts
	FPShowCollation
	FPShowBackendServers
	FPSetTransaction
	FPBackupStart
	FPCreateSnapShot
	FPDropSnapShot
	FPCheckSnapshotFlushed
	FPRestoreSnapShot
	FPUpgradeStatement
	FPCreatePitr
	FPDropPitr
	FPAlterPitr
	FPRestorePitr
	FPSetConnectionID
	FPRollbackTxn
	FPCommitTxn
	FPFinishTxn
	FPCommit
	FPCommitBeforeCommitUnsafe
	FPCommitUnsafe
	FPCommitUnsafeBeforeCommit
	FPCommitUnsafeBeforeCommitWithTxn
	FPRollback
	FPRollbackUnsafe1
	FPRollbackUnsafe2
	FPRollbackUnsafe
	FPRollbackUnsafeBeforeRollback
	FPRollbackUnsafeBeforeRollbackWithTxn
	FPSetAutoCommit
	FPResultRowStmt
	FPResultRowStmtInBack
	FPResultRowStmtSelect1
	FPResultRowStmtSelect2
	FPResultRowStmtExplainAnalyze1
	FPResultRowStmtExplainAnalyze2
	FPResultRowStmtDefault1
	FPResultRowStmtDefault2
	FPRespStreamResultRow
	FPrespPrebuildResultRow
	FPrespMixedResultRow
	FPRespStatus
	FPMigrate
	FPMigrateDB
	FPMigratePrepareStmt
	FPGetBackgroundExec
	FPGetShareTxnBackgroundExec
	FPGetRawBatchBackgroundExec
	FPBackExecExec
	FPBackExecRestore
	FPGetShareTxnBackgroundExecInBackSession
	FPGetBackgroundExecInBackSession
	FPInternalExecutorExec
	FPInternalExecutorQuery
	FPHandleAnalyzeStmt
	FPHandleCheckTableStmt
	FPHandleShowProfileStmt
	FPShowPublications
	FPCreateCDC
	FPPauseCDC
	FPDropCDC
	FPRestartCDC
	FPResumeCDC
	FPShowCDC
	FPCommitUnsafeBeforeRollbackWhenCommitPanic
	FPShowRecoveryWindow
	FPCloneDatabase
	FPCloneTable
	FPObjectList
	FPGetDdl
	FPGetObject
	FPDataBranch
)

type (
	TxnOperator = client.TxnOperator
	TxnClient   = client.TxnClient
	TxnOption   = client.TxnOption
)

type ComputationRunner interface {
	// todo: remove the ts next day, that's useless.
	Run(ts uint64) (*util.RunResult, error)
}

// compile.Compile should implement ComputationRunner to support Run method.
var _ ComputationRunner = &compile.Compile{}

// ComputationWrapper is the wrapper of the computation
type ComputationWrapper interface {
	ComputationRunner
	GetAst() tree.Statement

	GetProcess() *process.Process

	GetColumns(ctx context.Context) ([]interface{}, error)

	Compile(any any, fill func(*batch.Batch, *perfcounter.CounterSet) error) (interface{}, error)

	GetUUID() []byte

	// RecordExecPlan records the execution plan and calculates CU resources, and stores them into statementinfo
	RecordExecPlan(ctx context.Context, phyPlan *models.PhyPlan) error

	// RecordCompoundStmt calculates the CU resources of composite statements, and stores them into statementinfo
	RecordCompoundStmt(ctx context.Context, statsBytes statistic.StatsArray) error

	// StatsCompositeSubStmtResource Statistics on CU resources of sub statements in composite statements
	StatsCompositeSubStmtResource(ctx context.Context) (statsByte statistic.StatsArray)

	SetExplainBuffer(buf *bytes.Buffer)

	GetLoadTag() bool

	GetServerStatus() uint16
	Clear()
	Plan() *plan.Plan
	ResetPlanAndStmt(stmt tree.Statement)
	Free()
	ParamVals() []any
	BinaryExecute() (bool, string) //binary execute for COM_STMT_EXECUTE
}

type PrepareStmt struct {
	temporalTypes             *plan2.PreparedTemporalTypes
	temporalTypesResetPending bool
	fieldTypes                *plan2.PreparedFieldTypes
	// A committed type-generation rebuild can fail before execution metadata
	// publishes its replacement snapshot. Retry must not restore the old facts.
	fieldTypesResetPending bool
	// Monotonic high-water mark for GROUP_CONCAT across this prepared lifetime,
	// including executions whose AP or specialization path discards the compile.
	groupConcatMaxLenFloor uint64
	Name                   string
	Sql                    string
	PreparePlan            *plan.Plan
	PrepareStmt            tree.Statement
	NativeMode             bool
	OnlyFullGroupBy        bool
	BoolSumAvg             bool
	NoUnsignedSubtraction  bool
	divPrecisionIncrement  int64
	// sqlModeFlagsSet distinguishes captured disabled modes (OnlyFullGroupBy,
	// BoolSumAvg) from legacy or minimal in-memory fixtures that predate these
	// plan dependencies.
	sqlModeFlagsSet bool
	// divPrecisionIncrementSet distinguishes a captured default value from
	// legacy and minimal in-memory prepared-statement fixtures.
	divPrecisionIncrementSet  bool
	ParamTypes                []byte
	integerArithmeticBindings []plan2.PreparedSourceBinding
	ColDefData                [][]byte
	IsCloudNonuser            bool
	proc                      *process.Process
	remapDb                   map[string]string
	defaultDatabase           string
	// Immutable policy captured when the retained SQL was originally bound.
	// EXECUTE's caller may be in a different stored-definition generation.
	legacyRadixBinding bool
	// A direct tenant-admin read of a physical index was admitted while this
	// plan was bound. A caller-owned procedure must rebind before using it.
	directIndexReadAdmitted bool

	// params is owned by the statement; paramsMP is the pool it was created
	// with (the executing process's pool) and is freed with.
	params   *vector.Vector
	paramsMP *mpool.MPool
	// typedParams is the typed form of params, owned by the statement and
	// rewritten in place by every execution.
	typedParams typedPrepareParams
	// userParams holds SQL EXECUTE ... USING parameters, owned by the
	// statement and rewritten in place by every execution.
	userParams executeUserParams
	// paramValues backs the planner's parameter values of an execution.
	paramValues plan2.ParamValueStore
	// bindings backs an execution's parameter source bindings.
	bindings            []plan2.PreparedSourceBinding
	getFromSendLongData map[int]struct{}
	// COM_STMT_SEND_LONG_DATA owns its chunks until EXECUTE materializes each
	// parameter once. The pool must be the one that allocated the buffers,
	// even if a later command uses a different process.
	longDataBuffers map[int][]byte
	longDataPool    *mpool.MPool
	longDataErr     error
	// cursorRequested is set by the current COM_STMT_EXECUTE packet. The
	// materialized cursor is kept on the prepared statement because a later
	// COM_STMT_FETCH only carries the statement id.
	cursorRequested bool
	cursor          *preparedStmtCursor

	compiles preparedCompiles
	Ts       timestamp.Timestamp
	// tempTableVersion is the session temporary-table mapping version used to
	// build PreparePlan and compile.
	tempTableVersion uint64
	// ddlVersion is the session DDL generation used to build the cached plan.
	ddlVersion uint64
	// preparedMetadataCheckTS stores the catalog metadata high-watermark
	// observed by the last successful dependency validation.
	preparedMetadataCheckTS timestamp.Timestamp
	// cloneSQL is an immutable, fully qualified SQL representation captured
	// before clone planning can mutate the parsed AST.
	cloneSQL string
	// protocolVersion is the cluster protocol used to build PreparePlan.
	// A version change can alter internal function IDs in generated DML plans.
	protocolVersion int64
	// First versions read by PreparePlan, independent of the request wrapper.
	statsDeps planStatsDependencies
	// needsRebuild marks a stale prepared plan after execution-time retry or
	// a session planning setting changes. EXECUTE owns the actual rebuild.
	needsRebuild bool
	// rewritePolicyInvalidated is monotonic for the lifetime of this prepared
	// handle. Role-rule policy is materialized into PrepareStmt and its plan;
	// once that policy snapshot is invalid, rebuilding the retained AST would
	// otherwise execute the old row predicate again. A new PREPARE creates a
	// new handle with a fresh policy snapshot.
	rewritePolicyInvalidated atomic.Bool
	// rewritePolicyGeneration identifies the session policy snapshot used to
	// build this handle. It is checked while the handle is published.
	rewritePolicyGeneration   uint64
	rewritePolicyCaptured     bool
	rewritePolicyEnabled      bool
	rewritePolicyHasRoleRules bool
	// compileNeedsRebuild remembers that this statement had an eligible cached
	// topology before it was invalidated, even after that topology is released.
	compileNeedsRebuild bool
	// Static prepared-plan capabilities are computed once per plan generation so
	// ordinary COM_STMT executions never scan or copy the cached plan. Direct
	// result positions identify parameters whose binary runtime type is also the
	// visible result-column type.
	// Percentile configuration is fixed by a value during compilation. Cache
	// this static trait with the conservative generation rather than walking
	// the plan on every EXECUTE.
	percentileParamPlan *plan.Plan
	hasPercentileParams bool
	// Ewm decay/policy positions carry the same per-EXECUTE configuration
	// contract as the percentile parameters (constructEwmConfig at compile):
	// markers, user variables and per-execution real-time expressions all
	// flag the statement so the configuration is rebuilt on every EXECUTE.
	ewmParamPlan               *plan.Plan
	hasEwmParams               bool
	directResultParamPositions []int32
	// fixedIntegerParamPositions identifies parameters with a fixed unsigned-
	// integer contract (LIMIT/OFFSET and LAG/LEAD offsets). It is installed
	// with each prepared-plan generation so binary EXECUTE never walks the plan
	// merely to classify a runtime parameter.
	fixedIntegerParamPositions []int32
	hasPaginationParams        bool
	hasNthValueVariable        bool
	paramKinds                 []types.StringConversionKind
	// jsonComparisonParamPositions is computed once per prepared-plan
	// generation; the protocol type decides those parameters' binding kind.
	jsonComparisonParamPositions []int32
	jsonMemberOfParamPositions   []int32
	// numericOverloadParamPositions is computed from explicit plan metadata
	// once per prepared-plan generation.  It identifies ABS arguments whose
	// runtime integer/decimal domain may require overload rebinding without
	// rescanning the full plan for every EXECUTE.
	numericOverloadParamPositions []int32
	// temporalRuntimeParamPositions combines numeric-function, BIT_COUNT, and
	// prepared GENERATE_SERIES endpoint positions. Only these markers retain a
	// temporal COM_STMT_EXECUTE packet domain instead of generic text transport.
	temporalRuntimeParamPositions []int32
	// bitCountOverloadParamPositions owns BIT_COUNT's asymmetric prepared
	// contract. Each marker starts with the binary-string default; after an
	// actual numeric value reparses the statement, later text/BLOB values keep
	// that marker's canonical numeric parameter category, matching MySQL's
	// one-way parameter-type evolution without retaining source-width limits.
	bitCountOverloadParamPositions []int32
	// bitCountNumericParamTypes follows the marker's binding across optimizer
	// rebuilds. It has one slot per parameter. A zero slot has no numeric history.
	bitCountNumericParamTypes []types.Type
	// conversionParamPositions identifies BIN/CONV value markers once per
	// prepared-plan generation. SQL EXECUTE uses it to restore the variable's
	// concrete domain without walking the plan for every execution.
	conversionParamPositions []int32
	// inetNtoaParamPositions identifies direct INET_NTOA markers once per
	// prepared-plan generation. SQL EXECUTE uses it to carry temporal/JSON
	// provenance only to INET_NTOA, without changing unrelated expressions.
	inetNtoaParamPositions []int32
	// runtimePlan/runtimeCompile form a one-entry bounded cache keyed by the
	// stable parameter semantic category. The cached runtime plan retains
	// ParamRefs, so equivalent values reuse the compile without embedding the
	// preceding execution's literal.
	runtimeSpecializationKey    string
	runtimePlan                 *plan.Plan
	runtimeStats                planStatsDependencies
	runtimeDiagnosticCandidates []*plan.Expr
	runtimeDecimalFloatProofs   []plan2.PreparedDecimalFloatProof
	runtimeColDefData           [][]byte
	runtimeCompile              *compile.Compile

	// schedulingSQLMode freezes the lexical mode used when Sql was prepared.
	// EXECUTE must not reinterpret optimizer comments after session sql_mode
	// changes.
	schedulingSQLMode string
	// A procedure's PREPARE also uses its creation mode when rebinding.
	storedSQLMode bool
}

// preparedStmtCursor is the server-side result retained between
// COM_STMT_EXECUTE and COM_STMT_FETCH. MySQL sessions serialize commands, so
// the cursor does not need an additional lock.
type preparedStmtCursor struct {
	result   *MysqlResultSet
	offset   uint64
	bytes    uint64
	maxBytes uint64
	// maxBytesSet distinguishes an explicit zero query_result_maxsize from
	// an in-memory test/legacy cursor that has not been initialized yet.
	maxBytesSet bool
	maxRows     uint64
	owner       *Session
}

func (cursor *preparedStmtCursor) close() {
	if cursor == nil {
		return
	}
	if cursor.owner != nil && cursor.bytes > 0 {
		cursor.owner.releasePreparedCursorBytes(cursor.bytes)
	}
	cursor.result = nil
	cursor.offset = 0
	cursor.bytes = 0
	cursor.owner = nil
}

// resetAttempt discards the row set one failed statement generation
// retained while preserving the statement-lifetime cursor state: the frozen
// result metadata installed exactly once per EXECUTE before the pipeline
// started (setPreparedCursorColumns) plus the retention limits and owner.
// The compiler retries a cursor execute internally without repeating that
// installation, so Columns must survive the retry transition; the retried
// generation decodes and appends against them. The session byte reservation
// of the discarded generation returns to the shared budget (#30359 review).
func (cursor *preparedStmtCursor) resetAttempt() {
	if cursor == nil {
		return
	}
	if cursor.owner != nil && cursor.bytes > 0 {
		cursor.owner.releasePreparedCursorBytes(cursor.bytes)
	}
	if cursor.result != nil {
		cursor.result.Data = nil
	}
	cursor.offset = 0
	cursor.bytes = 0
}

func (prepareStmt *PrepareStmt) closeCursor() {
	if prepareStmt == nil {
		return
	}
	if prepareStmt.cursor != nil {
		prepareStmt.cursor.close()
		prepareStmt.cursor = nil
	}
}

/*
Disguise the COMMAND CMD_FIELD_LIST as sql query.
*/
const (
	cmdFieldListSql               = "__++__internal_cmd_field_list"
	cmdFieldListSqlLen            = len(cmdFieldListSql)
	cmdGetSnapshotTsSql           = "__++__internal_get_snapshot_ts"
	cmdGetSnapshotTsSqlLen        = len(cmdGetSnapshotTsSql)
	cmdGetDatabasesSql            = "__++__internal_get_databases"
	cmdGetDatabasesSqlLen         = len(cmdGetDatabasesSql)
	cmdGetMoIndexesSql            = "__++__internal_get_mo_indexes"
	cmdGetMoIndexesSqlLen         = len(cmdGetMoIndexesSql)
	cmdGetDdlSql                  = "__++__internal_get_ddl"
	cmdGetDdlSqlLen               = len(cmdGetDdlSql)
	cmdGetObjectSql               = "__++__internal_get_object"
	cmdGetObjectSqlLen            = len(cmdGetObjectSql)
	cmdObjectListSql              = "__++__internal_object_list"
	cmdObjectListSqlLen           = len(cmdObjectListSql)
	cmdCheckSnapshotFlushedSql    = "__++__internal_check_snapshot_flushed"
	cmdCheckSnapshotFlushedSqlLen = len(cmdCheckSnapshotFlushedSql)
	cloudUserTag                  = "cloud_user"
	cloudNoUserTag                = "cloud_nonuser"
	saveResultTag                 = "save_result"
	validatePasswordPolicyTag     = "validate_password.policy"
	validatePasswordPolicyLow     = "low"
	validatePasswordPolicyMed     = "medium"
)

var _ tree.Statement = &InternalCmdFieldList{}

// InternalCmdFieldList the CMD_FIELD_LIST statement
type InternalCmdFieldList struct {
	tableName string
}

// Free implements tree.Statement.
func (icfl *InternalCmdFieldList) Free() {
}

func (icfl *InternalCmdFieldList) String() string {
	return makeCmdFieldListSql(icfl.tableName)
}

func (icfl *InternalCmdFieldList) Format(ctx *tree.FmtCtx) {
	ctx.WriteString(makeCmdFieldListSql(icfl.tableName))
}

func (icfl *InternalCmdFieldList) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_STATUS, tree.RESP_STATUS, tree.EXEC_IN_FRONTEND)
}

func (icfl *InternalCmdFieldList) GetStatementType() string { return "InternalCmd" }
func (icfl *InternalCmdFieldList) GetQueryType() string     { return tree.QueryTypeDQL }

var _ tree.Statement = &InternalCmdGetSnapshotTs{}

// InternalCmdGetSnapshotTs the internal command to get snapshot ts by publication permission
type InternalCmdGetSnapshotTs struct {
	snapshotName    string
	accountName     string
	publicationName string
}

// Free implements tree.Statement.
func (ic *InternalCmdGetSnapshotTs) Free() {
}

func (ic *InternalCmdGetSnapshotTs) String() string {
	return makeGetSnapshotTsSql(ic.snapshotName, ic.accountName, ic.publicationName)
}

func (ic *InternalCmdGetSnapshotTs) Format(ctx *tree.FmtCtx) {
	ctx.WriteString(makeGetSnapshotTsSql(ic.snapshotName, ic.accountName, ic.publicationName))
}

func (ic *InternalCmdGetSnapshotTs) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_RESULT_ROW, tree.RESP_PREBUILD_RESULT_ROW, tree.EXEC_IN_FRONTEND)
}

func (ic *InternalCmdGetSnapshotTs) GetStatementType() string { return "InternalCmd" }
func (ic *InternalCmdGetSnapshotTs) GetQueryType() string     { return tree.QueryTypeDQL }

var _ tree.Statement = &InternalCmdGetDatabases{}

// InternalCmdGetDatabases the internal command to get databases by publication permission
// Parameters: snapshotName, accountName, publicationName, level, dbName, tableName
// Returns: list of database names covered by the snapshot
type InternalCmdGetDatabases struct {
	snapshotName    string
	accountName     string
	publicationName string
	level           string
	dbName          string
	tableName       string
}

// Free implements tree.Statement.
func (ic *InternalCmdGetDatabases) Free() {
}

func (ic *InternalCmdGetDatabases) String() string {
	return makeGetDatabasesSql(ic.snapshotName, ic.accountName, ic.publicationName, ic.level, ic.dbName, ic.tableName)
}

func (ic *InternalCmdGetDatabases) Format(ctx *tree.FmtCtx) {
	ctx.WriteString(makeGetDatabasesSql(ic.snapshotName, ic.accountName, ic.publicationName, ic.level, ic.dbName, ic.tableName))
}

func (ic *InternalCmdGetDatabases) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_RESULT_ROW, tree.RESP_PREBUILD_RESULT_ROW, tree.EXEC_IN_FRONTEND)
}

func (ic *InternalCmdGetDatabases) GetStatementType() string { return "InternalCmd" }
func (ic *InternalCmdGetDatabases) GetQueryType() string     { return tree.QueryTypeDQL }

var _ tree.Statement = &InternalCmdGetMoIndexes{}

// InternalCmdGetMoIndexes the internal command to get mo_indexes by publication permission
// Parameters: tableId, subscriptionAccountName, publicationName, snapshotName
// Returns: list of index records from mo_indexes table
type InternalCmdGetMoIndexes struct {
	tableId                 uint64
	subscriptionAccountName string
	publicationName         string
	snapshotName            string
}

// Free implements tree.Statement.
func (ic *InternalCmdGetMoIndexes) Free() {
}

func (ic *InternalCmdGetMoIndexes) String() string {
	return makeGetMoIndexesSql(ic.tableId, ic.subscriptionAccountName, ic.publicationName, ic.snapshotName)
}

func (ic *InternalCmdGetMoIndexes) Format(ctx *tree.FmtCtx) {
	ctx.WriteString(makeGetMoIndexesSql(ic.tableId, ic.subscriptionAccountName, ic.publicationName, ic.snapshotName))
}

func (ic *InternalCmdGetMoIndexes) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_RESULT_ROW, tree.RESP_PREBUILD_RESULT_ROW, tree.EXEC_IN_FRONTEND)
}

func (ic *InternalCmdGetMoIndexes) GetStatementType() string { return "InternalCmd" }
func (ic *InternalCmdGetMoIndexes) GetQueryType() string     { return tree.QueryTypeDQL }

var _ tree.Statement = &InternalCmdGetDdl{}

// InternalCmdGetDdl the internal command to get DDL by publication permission
// Parameters: snapshotName, subscriptionAccountName, publicationName, level, dbName, tableName
// Returns: list of DDL records (dbname, tablename, tableid, tablesql)
type InternalCmdGetDdl struct {
	snapshotName            string
	subscriptionAccountName string
	publicationName         string
	level                   string
	dbName                  string
	tableName               string
}

// Free implements tree.Statement.
func (ic *InternalCmdGetDdl) Free() {
}

func (ic *InternalCmdGetDdl) String() string {
	return makeGetDdlSql(ic.snapshotName, ic.subscriptionAccountName, ic.publicationName, ic.level, ic.dbName, ic.tableName)
}

func (ic *InternalCmdGetDdl) Format(ctx *tree.FmtCtx) {
	ctx.WriteString(makeGetDdlSql(ic.snapshotName, ic.subscriptionAccountName, ic.publicationName, ic.level, ic.dbName, ic.tableName))
}

func (ic *InternalCmdGetDdl) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_RESULT_ROW, tree.RESP_PREBUILD_RESULT_ROW, tree.EXEC_IN_FRONTEND)
}

func (ic *InternalCmdGetDdl) GetStatementType() string { return "InternalCmd" }
func (ic *InternalCmdGetDdl) GetQueryType() string     { return tree.QueryTypeDQL }

var _ tree.Statement = &InternalCmdGetObject{}

// InternalCmdGetObject the internal command to get object data by publication permission
// Parameters: subscriptionAccountName, publicationName, objectName, chunkIndex
// Returns: data chunk from the object file
type InternalCmdGetObject struct {
	subscriptionAccountName string
	publicationName         string
	objectName              string
	chunkIndex              int64
}

// Free implements tree.Statement.
func (ic *InternalCmdGetObject) Free() {
}

func (ic *InternalCmdGetObject) String() string {
	return makeGetObjectSql(ic.subscriptionAccountName, ic.publicationName, ic.objectName, ic.chunkIndex)
}

func (ic *InternalCmdGetObject) Format(ctx *tree.FmtCtx) {
	ctx.WriteString(makeGetObjectSql(ic.subscriptionAccountName, ic.publicationName, ic.objectName, ic.chunkIndex))
}

func (ic *InternalCmdGetObject) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_RESULT_ROW, tree.RESP_PREBUILD_RESULT_ROW, tree.EXEC_IN_FRONTEND)
}

func (ic *InternalCmdGetObject) GetStatementType() string { return "InternalCmd" }
func (ic *InternalCmdGetObject) GetQueryType() string     { return tree.QueryTypeDQL }

var _ tree.Statement = &InternalCmdObjectList{}

// InternalCmdObjectList the internal command to get object list by publication permission
// Parameters: snapshotName, againstSnapshotName, subscriptionAccountName, publicationName
// The handler will use the snapshot's level to determine dbName and tableName scope
// Returns: object list records
type InternalCmdObjectList struct {
	snapshotName            string
	againstSnapshotName     string
	subscriptionAccountName string
	publicationName         string
}

// Free implements tree.Statement.
func (ic *InternalCmdObjectList) Free() {
}

func (ic *InternalCmdObjectList) String() string {
	return makeObjectListSql(ic.snapshotName, ic.againstSnapshotName, ic.subscriptionAccountName, ic.publicationName)
}

func (ic *InternalCmdObjectList) Format(ctx *tree.FmtCtx) {
	ctx.WriteString(makeObjectListSql(ic.snapshotName, ic.againstSnapshotName, ic.subscriptionAccountName, ic.publicationName))
}

func (ic *InternalCmdObjectList) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_RESULT_ROW, tree.RESP_PREBUILD_RESULT_ROW, tree.EXEC_IN_FRONTEND)
}

func (ic *InternalCmdObjectList) GetStatementType() string { return "InternalCmd" }
func (ic *InternalCmdObjectList) GetQueryType() string     { return tree.QueryTypeDQL }

var _ tree.Statement = &InternalCmdCheckSnapshotFlushed{}

// InternalCmdCheckSnapshotFlushed the internal command to check if snapshot is flushed by publication permission
// Parameters: snapshotName, subscriptionAccountName, publicationName
// Returns: result (bool)
type InternalCmdCheckSnapshotFlushed struct {
	snapshotName            string
	subscriptionAccountName string
	publicationName         string
}

// Free implements tree.Statement.
func (ic *InternalCmdCheckSnapshotFlushed) Free() {
}

func (ic *InternalCmdCheckSnapshotFlushed) String() string {
	return makeCheckSnapshotFlushedSql(ic.snapshotName, ic.subscriptionAccountName, ic.publicationName)
}

func (ic *InternalCmdCheckSnapshotFlushed) Format(ctx *tree.FmtCtx) {
	ctx.WriteString(makeCheckSnapshotFlushedSql(ic.snapshotName, ic.subscriptionAccountName, ic.publicationName))
}

func (ic *InternalCmdCheckSnapshotFlushed) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_RESULT_ROW, tree.RESP_PREBUILD_RESULT_ROW, tree.EXEC_IN_FRONTEND)
}

func (ic *InternalCmdCheckSnapshotFlushed) GetStatementType() string { return "InternalCmd" }
func (ic *InternalCmdCheckSnapshotFlushed) GetQueryType() string     { return tree.QueryTypeDQL }

// ExecResult is the result interface of the execution
type ExecResult interface {
	GetRowCount() uint64

	GetColumnCount() uint64

	GetString(ctx context.Context, rindex, cindex uint64) (string, error)

	GetUint64(ctx context.Context, rindex, cindex uint64) (uint64, error)

	GetInt64(ctx context.Context, rindex, cindex uint64) (int64, error)

	ColumnIsNull(ctx context.Context, rindex, cindex uint64) (bool, error)
}

func execResultArrayHasData(arr []ExecResult) bool {
	return len(arr) != 0 && arr[0].GetRowCount() != 0
}

type BackgroundExecOption struct {
	fromRealUser                   bool
	forcePessimisticRC             bool
	txnUnlockWait                  time.Duration
	cloneSnapshotUsesBackgroundTxn bool
	// cancelTxnCreateWithRequest is reserved for short-lived background
	// transactions whose request context owns a blocked TxnClient.New call.
	cancelTxnCreateWithRequest bool
	authorizationSnapshot      *client.SnapshotAdmission
	// internalExecution marks the produced executor as running trusted
	// implementation SQL (e.g. the catalog writes generated for SET GLOBAL)
	// rather than caller-authored statements. It flows to the back session's
	// isInternal so internal-execution exemptions apply — including the
	// client-facing READ ONLY transaction gate, which must never observe
	// generated catalog maintenance as user writes.
	internalExecution bool
}

// BackgroundExec executes the sql in background session without network output.
type BackgroundExec interface {
	Close()
	Exec(context.Context, string) error
	ExecWithSQLMode(context.Context, string, string) error
	ExecRestore(context.Context, string, uint32, uint32) error
	ExecStmt(context.Context, tree.Statement) error
	GetExecResultSet() []interface{}
	ClearExecResultSet()
	GetExecStatsArray() statistic.StatsArray
	SetRestore(b bool)

	GetExecResultBatches() []*batch.Batch
	ClearExecResultBatches()
	Clear()
	Service() string
}

var _ BackgroundExec = &backExec{}

type unknownStatementType struct {
	tree.StatementType
}

func (unknownStatementType) GetStatementType() string { return "Unknown" }
func (unknownStatementType) GetQueryType() string     { return tree.QueryTypeOth }

func getStatementType(stmt tree.Statement) tree.StatementType {
	switch stmt.(type) {
	case tree.StatementType:
		return stmt
	default:
		return unknownStatementType{}
	}
}

func (prepareStmt *PrepareStmt) releaseRuntimeCompile(runtimeCompile *compile.Compile) {
	if runtimeCompile == nil || prepareStmt.compiles.owns(runtimeCompile) {
		return
	}
	// Compile/operator release resets execution-owned process state. Keep the
	// current COM_STMT parameter generation detached while replacing an older
	// runtime category, then restore it for the candidate that is about to run.
	// Without this guard, a successful category replacement can publish the new
	// compile but execute it with an empty prepare-parameter vector.
	if prepareStmt.proc != nil {
		prepareParams := prepareStmt.proc.DetachPrepareParams()
		defer prepareStmt.proc.RestorePrepareParams(prepareParams)
	}
	runtimeCompile.FreeOperator()
	runtimeCompile.SetIsPrepare(false)
	runtimeCompile.Release()
}

func (prepareStmt *PrepareStmt) installRuntimeSpecializationCache(
	key string,
	runtimePlan *plan.Plan,
	runtimeCompile *compile.Compile,
	diagnosticCandidates []*plan.Expr,
	decimalFloatProofs []plan2.PreparedDecimalFloatProof,
	colDefData [][]byte,
) *compile.Compile {
	oldRuntimeCompile := prepareStmt.runtimeCompile
	// AP scopes contain execution-specific placement and scan state. Cache only
	// the specialized logical plan and leave the AP compile statement-owned.
	if runtimeCompile != nil && !runtimeCompile.IsTpQuery() {
		runtimeCompile = nil
	}
	if runtimeCompile != nil {
		runtimeCompile.SetIsPrepare(true)
	}
	prepareStmt.runtimeSpecializationKey = key
	prepareStmt.runtimePlan = runtimePlan
	prepareStmt.runtimeDiagnosticCandidates = diagnosticCandidates
	prepareStmt.runtimeDecimalFloatProofs = decimalFloatProofs
	prepareStmt.runtimeColDefData = colDefData
	prepareStmt.runtimeCompile = runtimeCompile
	if oldRuntimeCompile == runtimeCompile {
		return nil
	}
	// The caller must release the displaced compile only after the statement
	// using runtimeCompile has finished. Both compiles share the session Process,
	// and releasing the old one synchronously would clear the new one's state.
	return oldRuntimeCompile
}

func (prepareStmt *PrepareStmt) clearRuntimeSpecializationCache() {
	oldRuntimeCompile := prepareStmt.runtimeCompile
	prepareStmt.runtimeSpecializationKey = ""
	prepareStmt.runtimePlan = nil
	prepareStmt.runtimeStats = planStatsDependencies{}
	prepareStmt.runtimeDiagnosticCandidates = nil
	prepareStmt.runtimeDecimalFloatProofs = nil
	prepareStmt.runtimeColDefData = nil
	prepareStmt.runtimeCompile = nil
	prepareStmt.releaseRuntimeCompile(oldRuntimeCompile)
}

func (prepareStmt *PrepareStmt) Close() {
	prepareStmt.statsDeps = planStatsDependencies{}
	prepareStmt.temporalTypes = nil
	prepareStmt.temporalTypesResetPending = false
	prepareStmt.fieldTypes = nil
	prepareStmt.fieldTypesResetPending = false
	prepareStmt.closeCursor()
	prepareStmt.releaseLongDataBuffers()
	prepareStmt.longDataErr = nil
	// Release the runtime compile while the current parameter vector is still
	// valid; releaseRuntimeCompile temporarily detaches and restores it.
	prepareStmt.clearRuntimeSpecializationCache()
	if prepareStmt.params != nil {
		if prepareStmt.proc != nil && prepareStmt.proc.GetPrepareParams() == prepareStmt.params {
			prepareStmt.proc.SetPrepareParams(nil)
		}
		prepareStmt.params.Free(prepareStmt.paramsMP)
		prepareStmt.params, prepareStmt.paramsMP = nil, nil
	}
	prepareStmt.typedParams.release(prepareStmt.proc)
	prepareStmt.userParams.release()
	// Drop the last execution's values, which may hold large payloads.
	prepareStmt.paramValues = plan2.ParamValueStore{}
	prepareStmt.bindings = nil

	prepareStmt.compiles.releaseAll()
	if prepareStmt.PrepareStmt != nil {
		prepareStmt.PrepareStmt.Free()
	}
	prepareStmt.integerArithmeticBindings = nil
	prepareStmt.bitCountNumericParamTypes = nil
	prepareStmt.bitCountOverloadParamPositions = nil
	if prepareStmt.ParamTypes != nil {
		prepareStmt.ParamTypes = nil
	}
	if prepareStmt.ColDefData != nil {
		prepareStmt.ColDefData = nil
	}
	prepareStmt.directResultParamPositions = nil
	prepareStmt.percentileParamPlan = nil
	prepareStmt.ewmParamPlan = nil
	prepareStmt.remapDb = nil
	prepareStmt.getFromSendLongData = nil
}

func (prepareStmt *PrepareStmt) invalidateRewritePolicy() {
	if prepareStmt != nil {
		prepareStmt.rewritePolicyInvalidated.Store(true)
	}
}

func (prepareStmt *PrepareStmt) checkRewritePolicy(ctx context.Context) error {
	if prepareStmt != nil && prepareStmt.rewritePolicyInvalidated.Load() {
		return moerr.NewNeedReprepare(ctx)
	}
	return nil
}

// invalidateCachedCompile detaches and returns the old cached topologies. The
// caller owns their one Release each, except for the currently running
// Compile, whose normal execution cleanup owns that Release.
func (prepareStmt *PrepareStmt) invalidateCachedCompile() []*compile.Compile {
	prepareStmt.needsRebuild = true
	prepareStmt.compileNeedsRebuild = true
	return prepareStmt.compiles.detach()
}

// preparedCompiles is the compile a prepared statement caches across
// executions, and a second one only when the first was built for one setting
// of the session's sql_select_limit (Compile.NullAwareSessionLimit) and an
// execution runs with the other. Every release goes through releaseAll or
// detach, so none of the two can be forgotten.
type preparedCompiles struct {
	first, other *compile.Compile
}

// get returns the compile for an execution whose sql_select_limit is finite
// (limited() reports it) or not, and true when a compile for that setting must
// be built first (then setOther). limited is asked only for a compile that
// depends on the setting: other statements make no session lookup and no
// allocation for the choice, only a field read.
func (p *preparedCompiles) get(limited func() bool) (*compile.Compile, bool) {
	if p.first == nil {
		return nil, false
	}
	if sensitive, built := p.first.NullAwareSessionLimit(); !sensitive || built == limited() {
		return p.first, false
	}
	return p.other, p.other == nil
}

func (p *preparedCompiles) setOther(c *compile.Compile) { p.other = c }

func (p *preparedCompiles) owns(c *compile.Compile) bool {
	return c != nil && (c == p.first || c == p.other)
}

// detach frees the operators of both and hands them to the caller, who
// releases them; it clears them first so Close cannot release them again.
func (p *preparedCompiles) detach() []*compile.Compile {
	var detached []*compile.Compile
	for _, c := range []*compile.Compile{p.first, p.other} {
		if c != nil {
			c.FreeOperator()
			c.SetIsPrepare(false)
			detached = append(detached, c)
		}
	}
	p.first, p.other = nil, nil
	return detached
}

// releaseAll frees and releases both; it reports whether there was one.
func (p *preparedCompiles) releaseAll() bool {
	detached := p.detach()
	for _, c := range detached {
		c.Release()
	}
	return len(detached) > 0
}

func (prepareStmt *PrepareStmt) resetBinaryParamState() {
	if prepareStmt == nil {
		return
	}
	prepareStmt.clearBinaryParamState(prepareStmt.proc)
	// An explicit reset also drops the previous execution's planner values,
	// which can hold a large string payload, and returns the statement's
	// parameter storage, which every execution otherwise keeps for the next one.
	prepareStmt.paramValues.Clear()
	if prepareStmt.params != nil {
		prepareStmt.params.Free(prepareStmt.paramsMP)
		prepareStmt.params, prepareStmt.paramsMP = nil, nil
	}
	prepareStmt.longDataErr = nil
}

func (prepareStmt *PrepareStmt) hasPendingLongData() bool {
	return prepareStmt != nil && (len(prepareStmt.getFromSendLongData) > 0 ||
		len(prepareStmt.longDataBuffers) > 0 || prepareStmt.longDataErr != nil)
}

func (prepareStmt *PrepareStmt) clearBinaryParamState(proc *process.Process) {
	if prepareStmt == nil {
		return
	}
	prepareStmt.releaseLongDataBuffers()
	if proc == nil {
		proc = prepareStmt.proc
	}
	if prepareStmt.params != nil {
		if prepareStmt.proc != nil && prepareStmt.proc.GetPrepareParams() == prepareStmt.params {
			prepareStmt.proc.SetPrepareParams(nil)
		}
		if proc != nil && proc.GetPrepareParams() == prepareStmt.params {
			proc.SetPrepareParams(nil)
		}
		// The statement keeps its parameter storage for the next execution
		// (Close frees it): only this execution's values are dropped. An empty
		// vector reads as "no binary parameters" to every consumer.
		prepareStmt.params.CleanOnlyData()
	}
	for k := range prepareStmt.getFromSendLongData {
		delete(prepareStmt.getFromSendLongData, k)
	}
	prepareStmt.cursorRequested = false
}

type Allocator interface {
	// Alloc allocate a []byte with len(data) >= size, and the returned []byte cannot
	// be expanded in use.
	Alloc(capacity int) ([]byte, error)
	// Free the allocated memory
	Free([]byte)
}

var _ Allocator = &SessionAllocator{}

type SessionAllocator struct {
	allocator *malloc.ManagedAllocator[malloc.Allocator]
}

var baseSessionAllocator = sync.OnceValue(func() malloc.Allocator {
	// default
	allocator := malloc.GetDefault(nil)
	// with metrics
	allocator = malloc.NewMetricsAllocator(
		allocator,
		metric.MallocCounter.WithLabelValues("session-allocate"),
		metric.MallocGauge.WithLabelValues("session-inuse"),
		metric.MallocCounter.WithLabelValues("session-allocate-objects"),
		metric.MallocGauge.WithLabelValues("session-inuse-objects"),
		metric.OffHeapInuseGauge.WithLabelValues("session"),
	)
	return allocator
})

func NewSessionAllocator(pu *config.ParameterUnit) *SessionAllocator {
	// base
	allocator := baseSessionAllocator()
	// size bounded
	var guestMmuLimit int64 = 1099511627776 // default: 1 << 40
	if pu != nil && pu.SV != nil {
		guestMmuLimit = pu.SV.GuestMmuLimitation
	}
	allocator = malloc.NewSizeBoundedAllocator(
		allocator,
		uint64(guestMmuLimit),
		nil,
	)
	ret := &SessionAllocator{
		// managed
		allocator: malloc.NewManagedAllocator(allocator),
	}
	return ret
}

func (s *SessionAllocator) Alloc(capacity int) ([]byte, error) {
	if capacity == 0 {
		return []byte{}, nil
	}
	return s.allocator.Allocate(uint64(capacity), malloc.NoClear)
}

func (s SessionAllocator) Free(bs []byte) {
	if bs == nil {
		return
	}
	s.allocator.Deallocate(bs)
}

var _ FeSession = &Session{}
var _ FeSession = &backSession{}

type FeSession interface {
	GetService() string
	GetTimeZone() *time.Location
	GetStatsCache() *plan2.StatsCache
	GetUserName() string
	GetSql() string
	GetAccountId() uint32
	GetTenantInfo() *TenantInfo
	GetConfig(ctx context.Context, varName, dbName, tblName string) (any, error)
	GetBackgroundExec(ctx context.Context, opts ...*BackgroundExecOption) BackgroundExec
	GetRawBatchBackgroundExec(ctx context.Context) BackgroundExec
	GetGlobalSysVars() *SystemVariables
	GetGlobalSysVar(name string) (interface{}, error)
	GetSessionSysVars() *SystemVariables
	GetSessionSysVar(name string) (interface{}, error)
	GetUserDefinedVar(name string) (*UserDefinedVar, error)
	SetUserDefinedVar(name string, value interface{}, sql string) error
	GetDebugString() string
	GetFromRealUser() bool
	getLastCommitTS() timestamp.Timestamp
	GetTenantName() string
	SetTxnId(i []byte)
	GetTxnId() uuid.UUID
	GetStmtId() uuid.UUID
	GetSqlOfStmt() string
	updateLastCommitTS(ts timestamp.Timestamp)
	GetResponser() Responser
	GetTxnHandler() *TxnHandler
	GetDatabaseName() string
	SetDatabaseName(db string)
	GetMysqlResultSet() *MysqlResultSet
	SetNewResponse(category int, affectedRows uint64, cmd int, d interface{}, isLastStmt bool) *Response
	GetTxnCompileCtx() *TxnCompilerContext
	GetCmd() CommandType
	IsBackgroundSession() bool
	GetPrepareStmt(ctx context.Context, name string) (*PrepareStmt, error)
	CountPayload(i int)
	RemovePrepareStmt(name string) bool
	SetShowStmtType(statement ShowStatementType)
	SetSql(sql string)
	GetMemPool() *mpool.MPool
	GetProc() *process.Process
	GetLastInsertID() uint64
	GetSqlHelper() *SqlHelper
	GetStmtProfile() *process.StmtProfile
	CopySeqToProc(proc *process.Process)
	getQueryId(internal bool) []string
	SetMysqlResultSet(mrs *MysqlResultSet)
	GetConnectionID() uint32
	IsDerivedStmt() bool
	SetAccountId(uint32)
	SetPlan(plan *plan.Plan)
	SetData([][]interface{})
	GetIsInternal() bool
	getCNLabels() map[string]string
	GetUpstream() FeSession
	cleanCache()
	getNextProcessId() string
	GetSqlCount() uint64
	addSqlCount(a uint64)
	GetStmtInfo() *motrace.StatementInfo
	GetTxnInfo() string
	GetUUID() []byte
	SendRows() int64
	SetTStmt(stmt *motrace.StatementInfo)
	GetUUIDString() string
	Close()
	Clear()
	getCachedPlan(sql string) *cachedPlan
	EnterFPrint(idx int)
	ExitFPrint(idx int)
	SetStaticTxnInfo(string)
	GetStaticTxnInfo() string
	GetShareTxnBackgroundExec(ctx context.Context, newRawBatch bool) BackgroundExec
	GetMySQLParser() *mysql.MySQLParser
	InitBackExec(txnOp TxnOperator, db string, callBack outputCallBackFunc, opts ...*BackgroundExecOption) BackgroundExec
	GetTempTable(dbName, alias string) (string, bool)
	AddTempTable(dbName, alias, realName string)
	RemoveTempTable(dbName, alias string)
	RemoveTempTableByRealName(realName string)
	SessionLogger
}

type SessionLogger interface {
	SessionLoggerGetter
	Info(ctx context.Context, msg string, fields ...zap.Field)
	Error(ctx context.Context, msg string, fields ...zap.Field)
	Warn(ctx context.Context, msg string, fields ...zap.Field)
	Fatal(ctx context.Context, msg string, fields ...zap.Field)
	Debug(ctx context.Context, msg string, fields ...zap.Field)
	Infof(ctx context.Context, msg string, args ...any)
	Errorf(ctx context.Context, msg string, args ...any)
	Warnf(ctx context.Context, msg string, args ...any)
	Fatalf(ctx context.Context, msg string, args ...any)
	Debugf(ctx context.Context, msg string, args ...any)
	LogDebug() bool
	GetLogger() SessionLogger
}

type SessionLoggerGetter interface {
	GetSessId() uuid.UUID
	GetStmtId() uuid.UUID
	GetTxnId() uuid.UUID
	GetLogLevel() zapcore.Level
}

type ExecCtx struct {
	// True only for a COM_QUERY received by the client routine.
	clientSQLRequest bool
	reqCtx           context.Context
	prepareStmt      *PrepareStmt
	runResult        *util.RunResult
	// rootSQLOverride is the authoritative SQL for a statement planned
	// recursively inside this request, such as the statement owned by PREPARE.
	// A nil value falls back to the session SQL.
	rootSQLOverride *string
	//stmt will be replaced by the Execute
	stmt tree.Statement
	// effectiveTxnDefaultDatabase is the binding database of the effective
	// prepared statement. Direct statements leave it empty and resolve against
	// the current session database.
	effectiveTxnDefaultDatabase string
	// effectiveTxnStatement is resolved once per statement generation so
	// transaction-boundary policy and later execution use the same prepared AST.
	// The statement is borrowed from the computation wrapper or prepare cache.
	effectiveTxnStatement tree.Statement
	// Set only when binding uses the direct-user physical-index read exception.
	// PREPARE captures this in its handle, while EXECUTE refreshes it on rebind.
	directIndexReadAdmitted bool
	// deferReadOnlyOwnership marks that the pre-Create READ ONLY admission
	// deferred an unqualified multi-source UPDATE verdict because no catalog
	// transaction existed yet for owner resolution. executeStmtWithWorkspace
	// re-runs the gate right after Create with the transaction attached.
	// Only that call site consumes the flag; every other admission site
	// already runs with an active transaction and never produces it.
	deferReadOnlyOwnership bool
	// implicitCommitBefore is the generation-level policy for a top-level
	// implicit-commit statement. It is copied into txnOpt after admission.
	implicitCommitBefore bool
	// txnUnlockWait is the generation-level bounded unlock wait copied into
	// txnOpt by executeStmtWithWorkspace. Zero preserves ordinary unbounded
	// unlock behavior.
	txnUnlockWait time.Duration
	// suppressFallbackRollbackAccounting is set only during T1 of an eligible
	// implicit INSTANT -> COPY fallback so T1's rollback releases locks without
	// prematurely ending StatementInfo or incrementing error counters before T2.
	suppressFallbackRollbackAccounting bool
	//isLastStmt : true denotes the last statement in the query
	isLastStmt bool
	// singleStatementQuery is true only for a raw COM_QUERY containing one
	// statement, which is the only input the proxy records for raw replay.
	singleStatementQuery bool
	// diagnosticCountsSnapshot holds the two values exposed to diagnostic
	// system-variable expressions while this statement is being evaluated.
	// The live diagnostic records are still reset normally at the statement
	// boundary; only these scalar inputs survive that reset.
	diagnosticCountsSnapshotSet    bool
	diagnosticWarningCountSnapshot uint64
	diagnosticErrorCountSnapshot   uint64
	// tenant name
	tenant          string
	userName        string
	sqlOfStmt       string
	cw              ComputationWrapper
	runner          ComputationRunner
	loadLocalWriter *io.PipeWriter
	proc            *process.Process
	ses             FeSession
	txnOpt          FeTxnOption
	cws             []ComputationWrapper
	input           *UserInput
	//In the session migration, skip the response to the client
	inMigration bool
	//In the session migration, executeParamTypes for the EXECUTE stmt should be migrated
	//from the old session to the new session.
	executeParamTypes []byte
	resper            Responser
	results           []ExecResult
	prepareColDef     [][]byte
	cursorResultSaver StagedBinaryWriter
	resultMetadata    *deferredResultMetadata
	returning         *returningState
	selectInto        *selectIntoUserVariables
	isIssue3482       bool

	// Captured after the successful EXPLAIN execution and consumed by its response.
	explainResultRowsLine string
	// remapDb is the effective database remap (role/session/inline merged) for
	// this statement. It is applied at the AST level to qualified references by
	// applyRemapDb, and to the current database (for unqualified references) by
	// TxnCompilerContext.DefaultDatabase. nil when the rewrite feature is off or
	// no remapdb is configured.
	remapDb map[string]string
	// rewriteEnabled is captured once when the request is parsed. It keeps
	// nested SQL (notably PREPARE ... FROM 'sql'/@var) on the same policy
	// snapshot even if an earlier statement in the request changes the session
	// switch before the nested SQL is planned.
	rewriteEnabled bool
}

func (execCtx *ExecCtx) beginStatementGeneration(input *UserInput) {
	execCtx.resultMetadata = nil
	execCtx.explainResultRowsLine = ""
	execCtx.effectiveTxnDefaultDatabase = ""
	execCtx.effectiveTxnStatement = nil
	execCtx.implicitCommitBefore = false
	execCtx.txnUnlockWait = 0
	execCtx.suppressFallbackRollbackAccounting = false
	if input != nil {
		execCtx.effectiveTxnDefaultDatabase = input.preparedDefaultDatabase
	}
	execCtx.clearDiagnosticCountsSnapshot()
}

func (execCtx *ExecCtx) captureDiagnosticCountsSnapshot(ses *Session) {
	if execCtx == nil || ses == nil {
		return
	}
	warningCount, errorCount := ses.diagnosticsCounts()
	execCtx.diagnosticWarningCountSnapshot = warningCount
	execCtx.diagnosticErrorCountSnapshot = errorCount
	execCtx.diagnosticCountsSnapshotSet = true
}

func (execCtx *ExecCtx) clearDiagnosticCountsSnapshot() {
	if execCtx == nil {
		return
	}
	execCtx.diagnosticCountsSnapshotSet = false
	execCtx.diagnosticWarningCountSnapshot = 0
	execCtx.diagnosticErrorCountSnapshot = 0
}

func (execCtx *ExecCtx) diagnosticCountSnapshot(name string) (uint64, bool) {
	if execCtx == nil || !execCtx.diagnosticCountsSnapshotSet {
		return 0, false
	}
	switch strings.ToLower(name) {
	case warningCountSystemVariable:
		return execCtx.diagnosticWarningCountSnapshot, true
	case errorCountSystemVariable:
		return execCtx.diagnosticErrorCountSnapshot, true
	default:
		return 0, false
	}
}

func (execCtx *ExecCtx) bindPreparedSQLMode(mode string) func() {
	previous := execCtx.reqCtx
	execCtx.reqCtx = context.WithValue(previous, preparedSQLModeKey{}, mode)
	proc := execCtx.proc
	if proc == nil || proc.Base == nil {
		return func() { execCtx.reqCtx = previous }
	}
	previousTop := proc.GetTopContext()
	info := proc.GetSessionInfo()
	sqlMode, nativeMode := info.SqlMode, info.MatrixOneNativeMode
	top := previousTop
	if top == nil {
		top = previous
	}
	proc.ReplaceTopCtx(context.WithValue(top, preparedSQLModeKey{}, mode))
	refreshStatementScopedSessionInfoWithSQLMode(mode, proc)
	return func() {
		execCtx.reqCtx = previous
		proc.ReplaceTopCtx(previousTop)
		info.SqlMode, info.MatrixOneNativeMode = sqlMode, nativeMode
	}
}

func (execCtx *ExecCtx) withRootSQL(rootSQL string, fn func() error) error {
	previous := execCtx.rootSQLOverride
	execCtx.rootSQLOverride = &rootSQL
	defer func() {
		execCtx.rootSQLOverride = previous
	}()
	return fn()
}

func (execCtx *ExecCtx) Close() {
	if execCtx.cursorResultSaver != nil && execCtx.reqCtx != nil && execCtx.ses != nil {
		_ = execCtx.cursorResultSaver.Abort(execCtx)
	}
	execCtx.cursorResultSaver = nil
	if execCtx.returning != nil {
		_ = execCtx.returning.Close(execCtx)
		execCtx.returning = nil
	}
	execCtx.reqCtx = nil
	execCtx.prepareStmt = nil
	execCtx.runResult = nil
	execCtx.rootSQLOverride = nil
	execCtx.stmt = nil
	execCtx.effectiveTxnDefaultDatabase = ""
	execCtx.effectiveTxnStatement = nil
	execCtx.implicitCommitBefore = false
	execCtx.txnUnlockWait = 0
	execCtx.suppressFallbackRollbackAccounting = false
	execCtx.singleStatementQuery = false
	execCtx.clearDiagnosticCountsSnapshot()
	execCtx.tenant = ""
	execCtx.userName = ""
	execCtx.sqlOfStmt = ""
	execCtx.cw = nil
	execCtx.runner = nil
	execCtx.loadLocalWriter = nil
	execCtx.proc = nil
	execCtx.ses = nil
	execCtx.cws = nil
	execCtx.input = nil
	execCtx.executeParamTypes = nil
	execCtx.resper = nil
	execCtx.results = nil
	execCtx.prepareColDef = nil
	execCtx.resultMetadata = nil
	execCtx.selectInto = nil
	execCtx.explainResultRowsLine = ""
	execCtx.rewriteEnabled = false
}

// outputCallBackFunc is the callback function to send the result to the client.
// parameters:
//
//	FeSession
//	ExecCtx
//	batch.Batch
type outputCallBackFunc func(FeSession, *ExecCtx, *batch.Batch, *perfcounter.CounterSet) error

type feSessionImpl struct {
	pool          *mpool.MPool
	stmtProfile   process.StmtProfile
	tenant        *TenantInfo
	txnHandler    *TxnHandler
	txnCompileCtx *TxnCompilerContext
	mrs           *MysqlResultSet
	//it gets the result set from the pipeline and send it to the client
	outputCallback outputCallBackFunc

	//all the result set of executing the sql in background task
	allResultSet []*MysqlResultSet
	rs           *plan.ResultColDef

	// result batches of executing the sql in background task
	// set by func batchFetcher
	resultBatches []*batch.Batch

	//derivedStmt denotes the sql or statement that derived from the user input statement.
	//a new internal statement derived from the statement the user input and executed during
	// the execution of it in the same transaction.
	//
	//For instance
	//	select nextval('seq_15')
	//  nextval internally will derive two sql (a select and an update). the two sql are executed
	//	in the same transaction.
	derivedStmt bool

	// gSysVars is a pointer to account's sys vars (saved in GSysVarsMgr)
	gSysVars *SystemVariables
	// sesSysVars is session level sys vars; init as a copy of account's sys vars
	sesSysVars *SystemVariables

	// when starting a transaction in session, the snapshot ts of the transaction
	// is to get a TN push to CN to get the maximum commitTS. but there is a problem,
	// when the last transaction ends and the next one starts, it is possible that the
	// log of the last transaction has not been pushed to CN, we need to wait until at
	// least the commit of the last transaction log of the previous transaction arrives.
	lastCommitTS timestamp.Timestamp
	upstream     *Session
	sql          string
	accountId    uint32
	label        map[string]string
	timeZone     *time.Location

	sqlCount     uint64
	uuid         uuid.UUID
	debugStr     string
	respr        Responser
	resprMu      sync.RWMutex
	runSQLTokens []uint64
	//refreshed once
	staticTxnInfo string
	// mysql parser
	mysqlParser mysql.MySQLParser
	// reserveCOnn is set true when TCP network on the session/routine should be
	// reserved because the connection is still in use in proxy's connection cache.
	// Default is false, means that the network connection should be closed.
	reserveConn bool
	// userLevelLocksMigrated is set after proxy restores this connection on
	// another CN. The old backend session must not release the migrated locks.
	userLevelLocksMigrated bool
	service                string

	//fromRealUser distinguish the sql that the user inputs from the one
	//that the internal or background program executes
	fromRealUser bool

	//isRestore denotes the session is used to restore the snapshot
	isRestore bool

	//isRestoreFail
	isRestoreFail bool
}

func (ses *feSessionImpl) GetService() string {
	return ses.service
}

func (ses *feSessionImpl) GetMySQLParser() *mysql.MySQLParser {
	return &ses.mysqlParser
}

func (ses *feSessionImpl) EnterFPrint(idx int) {
	if ses != nil {
		if ses.txnHandler != nil && ses.txnHandler.txnOp != nil {
			ses.txnHandler.txnOp.SetFootPrints(idx, true)
		}
	}
}

func (ses *feSessionImpl) ExitFPrint(idx int) {
	if ses != nil {
		if ses.txnHandler != nil && ses.txnHandler.txnOp != nil {
			ses.txnHandler.txnOp.SetFootPrints(idx, false)
		}
	}
}

func (ses *feSessionImpl) pushRunSQLToken(token uint64) {
	if token == 0 {
		return
	}
	ses.runSQLTokens = append(ses.runSQLTokens, token)
}

func (ses *feSessionImpl) popRunSQLToken() uint64 {
	n := len(ses.runSQLTokens)
	if n == 0 {
		return 0
	}
	token := ses.runSQLTokens[n-1]
	ses.runSQLTokens = ses.runSQLTokens[:n-1]
	return token
}

func (ses *feSessionImpl) currentRunSQLToken() uint64 {
	n := len(ses.runSQLTokens)
	if n == 0 {
		return 0
	}
	return ses.runSQLTokens[n-1]
}

// Close releases all reference.
// close txn handler also
func (ses *feSessionImpl) Close() {
	if !ses.reserveConn {
		if r := ses.GetResponser(); r != nil {
			r.Close()
		}
	}
	ses.Reset()
}

// Reset release resources like buffer,memory,handles,etc.
//
//		It also reserves some necessary resources that are carefully designed.
//	 	does not close txn handler here.
func (ses *feSessionImpl) Reset() {
	if ses == nil {
		return
	}
	ses.Clear()

	ses.mrs = nil
	if ses.txnHandler != nil {
		ses.txnHandler.Close()
		ses.txnHandler = nil
	}
	if ses.txnCompileCtx != nil {
		ses.txnCompileCtx.Close()
		ses.txnCompileCtx = nil
	}
	ses.sql = ""
	ses.runSQLTokens = nil
	ses.gSysVars = nil
	ses.sesSysVars = nil
	ses.allResultSet = nil
	ses.tenant = nil
	ses.debugStr = ""
	ses.rs = nil
	ses.ClearStmtProfile()
	for _, bat := range ses.resultBatches {
		bat.Clean(ses.pool)
	}
	ses.upstream = nil
	ses.fromRealUser = false
}

// Clear clean result only
func (ses *feSessionImpl) Clear() {
	if ses == nil {
		return
	}
	ses.ClearAllMysqlResultSet()
	ses.ClearResultBatches()
}

func (ses *feSessionImpl) SetDatabaseName(db string) {
	ses.GetResponser().SetStr(DBNAME, db)
	ses.txnCompileCtx.SetDatabase(db)
}

func (ses *feSessionImpl) GetDatabaseName() string {
	return ses.GetResponser().GetStr(DBNAME)
}

func (ses *feSessionImpl) GetUserName() string {
	return ses.GetResponser().GetStr(USERNAME)
}

func (ses *feSessionImpl) SetMemPool(mp *mpool.MPool) {
	ses.pool = mp
}

func (ses *feSessionImpl) GetMemPool() *mpool.MPool {
	return ses.pool
}

func (ses *feSessionImpl) GetStmtProfile() *process.StmtProfile {
	return &ses.stmtProfile
}

func (ses *feSessionImpl) ClearStmtProfile() {
	ses.stmtProfile.Clear()
}

func (ses *feSessionImpl) SetTxnId(id []byte) {
	ses.stmtProfile.SetTxnId(id)
}

func (ses *feSessionImpl) GetTxnId() uuid.UUID {
	return ses.stmtProfile.GetTxnId()
}

func (ses *feSessionImpl) SetStmtId(id uuid.UUID) {
	ses.stmtProfile.SetStmtId(id)
}

func (ses *feSessionImpl) GetStmtId() uuid.UUID {
	return ses.stmtProfile.GetStmtId()
}

func (ses *feSessionImpl) SetStmtType(st string) {
	ses.stmtProfile.SetStmtType(st)
}

func (ses *feSessionImpl) GetStmtType() string {
	return ses.stmtProfile.GetStmtType()
}

func (ses *feSessionImpl) SetQueryType(qt string) {
	ses.stmtProfile.SetQueryType(qt)
}

func (ses *feSessionImpl) GetQueryType() string {
	return ses.stmtProfile.GetQueryType()
}

func (ses *feSessionImpl) SetSqlSourceType(st string) {
	ses.stmtProfile.SetSqlSourceType(st)
}

func (ses *feSessionImpl) GetSqlSourceType() string {
	return ses.stmtProfile.GetSqlSourceType()
}

func (ses *feSessionImpl) SetQueryStart(t time.Time) {
	ses.stmtProfile.SetQueryStart(t)
}

func (ses *feSessionImpl) GetQueryStart() time.Time {
	return ses.stmtProfile.GetQueryStart()
}

func (ses *feSessionImpl) SetSqlOfStmt(sot string) {
	ses.stmtProfile.SetSqlOfStmt(sot)
}

func (ses *feSessionImpl) GetSqlOfStmt() string {
	return ses.stmtProfile.GetSqlOfStmt()
}

func (ses *feSessionImpl) GetTenantInfo() *TenantInfo {
	return ses.tenant
}

func (ses *feSessionImpl) SetTenantInfo(ti *TenantInfo) {
	ses.tenant = ti
}

func (ses *feSessionImpl) GetTxnHandler() *TxnHandler {
	return ses.txnHandler
}

func (ses *feSessionImpl) GetTxnCompileCtx() *TxnCompilerContext {
	return ses.txnCompileCtx
}

func (ses *feSessionImpl) SetMysqlResultSet(mrs *MysqlResultSet) {
	ses.mrs = mrs
}

func (ses *feSessionImpl) GetMysqlResultSet() *MysqlResultSet {
	return ses.mrs
}

func (ses *feSessionImpl) SetOutputCallback(callback outputCallBackFunc) {
	ses.outputCallback = callback
}

func (ses *feSessionImpl) SetMysqlResultSetOfBackgroundTask(mrs *MysqlResultSet) {
	if len(ses.allResultSet) == 0 {
		ses.allResultSet = append(ses.allResultSet, mrs)
	}
}

func (ses *feSessionImpl) GetAllMysqlResultSet() []*MysqlResultSet {
	return ses.allResultSet
}

func (ses *feSessionImpl) ClearAllMysqlResultSet() {
	if ses.allResultSet != nil {
		ses.allResultSet = ses.allResultSet[:0]
	}
}

func (ses *feSessionImpl) SaveResultSet() {
	if len(ses.allResultSet) == 0 && ses.mrs != nil {
		ses.allResultSet = []*MysqlResultSet{ses.mrs}
	}
}

func (ses *feSessionImpl) IsDerivedStmt() bool {
	return ses.derivedStmt
}

// ReplaceDerivedStmt sets the derivedStmt and returns the previous value.
// if b is true, executing a derived statement.
func (ses *feSessionImpl) ReplaceDerivedStmt(b bool) bool {
	prev := ses.derivedStmt
	ses.derivedStmt = b
	return prev
}

func (ses *feSessionImpl) updateLastCommitTS(lastCommitTS timestamp.Timestamp) {
	if lastCommitTS.Greater(ses.lastCommitTS) {
		ses.lastCommitTS = lastCommitTS
	}
	if ses.upstream != nil {
		ses.upstream.updateLastCommitTS(lastCommitTS)
	}
}

func (ses *feSessionImpl) getLastCommitTS() timestamp.Timestamp {
	minTS := ses.lastCommitTS
	if ses.upstream != nil {
		v := ses.upstream.getLastCommitTS()
		if v.Greater(minTS) {
			minTS = v
		}
	}
	return minTS
}

func (ses *feSessionImpl) GetUpstream() FeSession {
	return ses.upstream
}

// ClearResultBatches does not call Batch.Clear().
func (ses *feSessionImpl) ClearResultBatches() {
	for _, bat := range ses.resultBatches {
		if bat != nil {
			bat.Clean(ses.pool)
		}
	}
	ses.resultBatches = nil
}

func (ses *feSessionImpl) GetResultBatches() []*batch.Batch {
	return ses.resultBatches
}

func (ses *feSessionImpl) AppendResultBatch(bat *batch.Batch) error {
	// Result batches belong to the session and can remain reachable after the
	// producing statement has sealed its allocation account.
	copied, err := bat.Dup(ses.pool)
	if err != nil {
		return err
	}
	ses.resultBatches = append(ses.resultBatches, copied)
	return nil
}

func (ses *feSessionImpl) GetGlobalSysVars() *SystemVariables {
	return ses.gSysVars
}

func (ses *feSessionImpl) GetGlobalSysVar(name string) (interface{}, error) {
	name = strings.ToLower(name)
	if sv, ok := gSysVarsDefs[name]; !ok {
		return nil, moerr.NewInternalErrorNoCtx(errorSystemVariableDoesNotExist())
	} else if sv.Scope == ScopeSession {
		return nil, moerr.NewInternalErrorNoCtx(errorSystemVariableIsSession())
	}

	// If global vars have not been initialized, fall back to default.
	if ses.gSysVars == nil {
		if isTransactionIsolationSystemVariable(name) {
			if value, ok := serviceTxnIsolationSystemValue(ses.service); ok {
				return value, nil
			}
		}
		return gSysVarsDefs[canonicalSystemVariableName(name)].Default, nil
	}
	value := ses.gSysVars.Get(name)
	if isTransactionIsolationSystemVariable(name) {
		normalized, _, err := normalizeTxnIsolationSystemValue(
			context.Background(), ses.service, value)
		if err != nil {
			return nil, err
		}
		return normalized, nil
	}
	return value, nil
}

func (ses *Session) SetGlobalSysVar(ctx context.Context, name string, val interface{}) (err error) {
	name = strings.ToLower(name)
	groupConcatMaxLenOriginalValue := val
	groupConcatMaxLenWasTruncated := false

	def, ok := gSysVarsDefs[name]
	if !ok {
		return moerr.NewInternalErrorNoCtx(errorSystemVariableDoesNotExist())
	}

	if def.Scope == ScopeSession {
		return moerr.NewInternalErrorNoCtx(errorSystemVariableIsSession())
	}

	if !def.GetDynamic() {
		return moerr.NewInternalErrorNoCtx(errorSystemVariableIsReadOnly())
	}

	// special handle for validate_password.policy
	if policy, ok := val.(string); ok && name == validatePasswordPolicyTag {
		if strings.ToLower(policy) == validatePasswordPolicyLow {
			// convert to 0
			val = int64(0)
		} else if strings.ToLower(policy) == validatePasswordPolicyMed {
			// convert to 1
			val = int64(1)
		}
	}

	// special check for invited_nodes
	if invitedlist, ok := val.(string); ok && name == InvitedNodes {
		err = checkInvitedNodes(ctx, invitedlist)
		if err != nil {
			return err
		}
	}
	if name == groupConcatMaxLenVariable {
		val, groupConcatMaxLenWasTruncated = normalizeGroupConcatMaxLenValue(val)
	}

	if val, err = def.GetType().Convert(val); err != nil {
		return err
	}
	if err = validateCharsetSystemVariable(name, val); err != nil {
		return err
	}
	if isTransactionIsolationSystemVariable(name) {
		if _, err = txnIsolationFromSystemValue(ctx, val); err != nil {
			return err
		}
	}

	if name == "wait_timeout" || name == "interactive_timeout" {
		if err = validateTimeoutLimits(ctx, ses, name, val); err != nil {
			return err
		}
	}
	if name == "time_zone" {
		// An unknown zone stored globally would fail every new session's
		// initialization, so reject it here like SET SESSION does.
		if _, _, err = resolveTimeZone(ctx, val); err != nil {
			return err
		}
	}

	if name == ProtectedDatabases {
		if newValue, ok := val.(string); ok && len(protectedDatabaseSetFromString(ses, newValue)) == 0 {
			oldValue, _ := ses.GetGlobalSysVar(name)
			if oldString, ok := oldValue.(string); ok && len(protectedDatabaseSetFromString(ses, oldString)) != 0 {
				return moerr.NewInternalErrorNoCtx("protected_databases cannot be cleared directly")
			}
		}
	}

	// save to table first
	canonicalName := canonicalSystemVariableName(name)
	persistNames := []string{canonicalName}
	if alias := transactionSystemVariableAlias(name); alias != "" {
		persistNames = append(persistNames, alias)
	}
	if err = doSetGlobalSystemVariables(ctx, ses, persistNames, val); err != nil {
		return
	}
	ses.gSysVars.Set(canonicalName, val)
	if groupConcatMaxLenWasTruncated {
		ses.appendWarningDiagnostic(
			moerr.ER_TRUNCATED_WRONG_VALUE,
			groupConcatMaxLenTruncationWarning(groupConcatMaxLenOriginalValue))
	}
	return
}

func (ses *feSessionImpl) GetSessionSysVars() *SystemVariables {
	return ses.sesSysVars
}

func (ses *Session) GetSessionSysVar(name string) (interface{}, error) {
	name = strings.ToLower(name)
	if value, handled, err := databaseDefaultSystemVariable(ses, name); handled {
		return value, err
	}
	if _, ok := gSysVarsDefs[name]; !ok {
		return nil, moerr.NewInternalErrorNoCtx(errorSystemVariableDoesNotExist())
	}
	if name == warningCountSystemVariable || name == errorCountSystemVariable {
		warningCount, errorCount := ses.diagnosticsCounts()
		if name == warningCountSystemVariable {
			return warningCount, nil
		}
		return errorCount, nil
	}

	// init SystemVariables GlobalSysVarsMgr need to read table, read table need to use SessionSysVar
	// when ses.sesSysVars is nil
	// in this scenario, use Default value in gSysVarsDefs
	if ses.sesSysVars == nil {
		if isTransactionIsolationSystemVariable(name) {
			if value, ok := serviceTxnIsolationSystemValue(ses.service); ok {
				return value, nil
			}
		}
		return gSysVarsDefs[canonicalSystemVariableName(name)].Default, nil
	}
	// sesSysVars is a clone of gSysVars (the per-account catalog
	// snapshot from mo_mysql_compatibility_mode). Sysvars added to
	// gSysVarsDefs after that snapshot — or never explicitly SET
	// GLOBAL — are absent from the per-session map; SystemVariables.Get
	// returns interface{}(nil) on map miss. Falling back to the
	// registered Default matches MySQL `SELECT @@name` semantics
	// (session value > global default, never nil for a registered
	// name) and fixes downstream consumers like sub-Compiles spawned
	// by CREATE TABLE CLONE that would otherwise see nil for
	// vector-index sysvars (ivf_threads_build, kmeans_train_percent,
	// …) and trip BuildIdxcronMetadata or similar nil-rejecting paths.
	if v := ses.sesSysVars.Get(name); v != nil {
		if isTransactionIsolationSystemVariable(name) {
			normalized, _, err := normalizeTxnIsolationSystemValue(
				context.Background(), ses.service, v)
			if err != nil {
				return nil, err
			}
			return normalized, nil
		}
		return v, nil
	}
	return gSysVarsDefs[canonicalSystemVariableName(name)].Default, nil
}

func (ses *Session) SetSessionSysVar(ctx context.Context, name string, val interface{}) error {
	return ses.setSessionSysVar(ctx, name, val, false)
}

// restoreSessionSysVar preserves an already-decoded historical session snapshot.
// A stored charset spelling is not a new charset request or permission to enable
// a native collation. All normal variable validation and runtime hooks still run.
func (ses *Session) restoreSessionSysVar(ctx context.Context, name string, val interface{}) error {
	return ses.setSessionSysVar(ctx, name, val, true)
}

func (ses *Session) setSessionSysVar(ctx context.Context, name string, val interface{}, restoring bool) (err error) {
	name = strings.ToLower(name)
	groupConcatMaxLenOriginalValue := val
	groupConcatMaxLenWasTruncated := false
	oldDivPrecisionIncrement := int64(function.DefaultDivPrecisionIncrement)
	if name == "div_precision_increment" {
		oldDivPrecisionIncrement = ses.currentDivPrecisionIncrement()
	}
	oldRollupAlgorithm := ""
	if name == "rollup_algorithm" {
		if old, getErr := ses.GetSessionSysVar(name); getErr == nil {
			oldRollupAlgorithm, _ = old.(string)
		}
	}

	oldWindowPartitionAlgorithm := ""
	if name == "window_partition_algorithm" {
		if old, getErr := ses.GetSessionSysVar(name); getErr == nil {
			oldWindowPartitionAlgorithm, _ = old.(string)
		}
	}

	def, ok := gSysVarsDefs[name]
	if !ok {
		return moerr.NewInternalErrorNoCtx(errorSystemVariableDoesNotExist())
	}

	if def.Scope == ScopeGlobal {
		return moerr.NewInternalErrorNoCtx(errorSystemVariableIsGlobal())
	}

	if !def.GetDynamic() {
		return moerr.NewInternalErrorNoCtx(errorSystemVariableIsReadOnly())
	}
	if name == groupConcatMaxLenVariable {
		val, groupConcatMaxLenWasTruncated = normalizeGroupConcatMaxLenValue(val)
	}

	if val, err = def.GetType().Convert(val); err != nil {
		return
	}
	if !restoring {
		if err = validateCharsetSystemVariable(name, val); err != nil {
			return err
		}
	}
	// These values shape bound defaults, constant-folded expressions, LOAD validation, planned index scan options,
	// the join/aggregate/sort spill thresholds baked into Node.SpillMem, or the Query.MaxDop
	// thread limit, all at plan-build time.
	// Compare converted values so equivalent SET spellings retain warm plans.
	planDependencyVariable := name == "sql_mode" || name == "optimizer_hints" || name == "lc_time_names" || name == "time_zone" || name == "explicit_defaults_for_timestamp" || name == "mo_pk_check_by_cn" ||
		name == "fulltext2_search_df_cutoff" || name == "fulltext2_threads_search" || name == "fulltext_bloom_filter_pushdown" ||
		name == "ivf_candidate_factor" || name == "vector_auto_exact_blocks" || name == "vector_membership_ratio" ||
		name == "join_spill_mem" || name == "agg_spill_mem" || name == "sort_spill_mem" || name == "max_dop"
	foreignKeyChecks := name == "foreign_key_checks"
	selectLimit := name == plan2.SQLSelectLimitVariable
	var oldPlanDependency interface{}
	if planDependencyVariable || foreignKeyChecks || selectLimit {
		oldValue, getErr := ses.GetSessionSysVar(name)
		if getErr != nil {
			return getErr
		}
		oldValue, getErr = def.GetType().Convert(oldValue)
		if getErr != nil {
			return getErr
		}
		oldPlanDependency = oldValue
	}

	// Both defaults affect the physical vector plan. Compare normalized values
	// so equivalent SET spellings preserve warm plans.
	vectorModeVariable := name == "enable_vector_auto_mode_by_default" || name == "enable_vector_prefilter_by_default"
	oldVectorMode := false
	if vectorModeVariable {
		var oldValue interface{}
		if oldValue, err = ses.GetSessionSysVar(name); err != nil {
			return err
		}
		if oldVectorMode, err = valueIsBoolTrue(oldValue); err != nil {
			return err
		}
	}

	var txnIsolation pbtxn.TxnIsolation
	setTxnIsolation := isTransactionIsolationSystemVariable(name)
	if setTxnIsolation {
		if txnIsolation, err = txnIsolationFromSystemValue(ctx, val); err != nil {
			return err
		}
	}

	if name == "wait_timeout" || name == "interactive_timeout" {
		if err = validateTimeoutLimits(ctx, ses, name, val); err != nil {
			return err
		}
	}

	// Validate remap_rewrites at SET time so an invalid value is rejected up
	// front and can never be stored. Without this the value would only fail
	// later in rewriteSQL, which runs on every statement and would make the
	// session unable to even clear the bad value.
	if name == "remap_rewrites" {
		if err = validateRemapRewrites(ctx, val, parserLowerCaseTableNames(ses)); err != nil {
			return err
		}
	}

	// ensure session system variables container exists in embed/basic cluster
	if ses.sesSysVars == nil {
		ses.sesSysVars = &SystemVariables{mp: make(map[string]interface{})}
	}
	// Guard: session vars must not share storage with global vars.
	if ses.gSysVars != nil && ses.sesSysVars == ses.gSysVars {
		ses.sesSysVars = ses.gSysVars.Clone()
	}

	canonicalName := canonicalSystemVariableName(name)
	if def.UpdateSessVar != nil {
		err = def.UpdateSessVar(ctx, ses, ses.sesSysVars, canonicalName, val)
	} else {
		ses.sesSysVars.Set(canonicalName, val)
	}
	if err == nil && name == "mo_sirius_campaign_evidence" {
		ses.campaignEvidenceEnabled.Store(val.(int8) != 0)
	}
	if err == nil && name == "sql_mode" {
		ses.updateSqlModeNoAutoValueOnZero(val)
	}
	if err == nil && (planDependencyVariable || foreignKeyChecks || selectLimit) {
		newValue, getErr := ses.GetSessionSysVar(name)
		if getErr != nil {
			return getErr
		}
		newValue, getErr = def.GetType().Convert(newValue)
		if getErr != nil {
			return getErr
		}
		if oldPlanDependency != newValue {
			if selectLimit {
				ses.invalidateStaticSelectLimitSpecializations()
			} else if foreignKeyChecks {
				ses.invalidateForeignKeyDeletePlans()
			} else {
				ses.invalidateCachedPlans(true)
			}
		}
	}
	if err == nil && name == "div_precision_increment" {
		if increment, ok := val.(int64); ok && increment != oldDivPrecisionIncrement {
			ses.cleanCache()
		}
	}
	if err == nil && name == "rollup_algorithm" {
		if newValue, ok := val.(string); ok && oldRollupAlgorithm != newValue {
			ses.cleanCache()
			ses.markPreparedPlansForRollupAlgorithmChange()
		}
	}
	if err == nil && vectorModeVariable {
		// val has already passed the BOOL variable conversion.
		if (val.(int8) != 0) != oldVectorMode {
			ses.invalidateCachedPlans(true)
		}
	}
	if err == nil && name == "window_partition_algorithm" {
		if newValue, ok := val.(string); ok && oldWindowPartitionAlgorithm != newValue {
			ses.cleanCache()
			ses.markPreparedPlansForWindowPartitionAlgorithmChange()
		}
	}

	if err == nil && setTxnIsolation {
		if txnHandler := ses.GetTxnHandler(); txnHandler != nil {
			txnHandler.setSessionTxnIsolation(txnIsolation)
			ses.markMigrationSystemVarReplayable(migrationNextTxnIsolationKey, true)
		}
	}

	// Update rewriteEnabled cache when enable_remap_hint is changed
	if err == nil && name == "enable_remap_hint" {
		if on, convErr := valueIsBoolTrue(val); convErr == nil {
			ses.rewriteEnabled.Store(on)
		}
	}
	// A prepared statement bakes in the rewrite/remap state captured at PREPARE
	// time (the injected hint and the remapdb applied to its AST). Changing that
	// state must invalidate the cached prepared statements, otherwise a later
	// EXECUTE would run with a stale remap. Drop them so they re-prepare.
	if err == nil && (name == "remap_rewrites" || name == "enable_remap_hint") {
		ses.bumpRewritePolicyGeneration()
		ses.RemoveAllPrepareStmts()
	}
	if err == nil {
		ses.markMigrationSystemVarReplayable(canonicalName, false)
		if groupConcatMaxLenWasTruncated {
			ses.appendWarningDiagnostic(
				moerr.ER_TRUNCATED_WRONG_VALUE,
				groupConcatMaxLenTruncationWarning(groupConcatMaxLenOriginalValue))
		}
	}
	return
}

func validateTimeoutLimits(ctx context.Context, ses *Session, name string, val interface{}) error {
	v, ok := val.(int64)
	if !ok {
		return moerr.NewInvalidInputf(ctx, "invalid %s value type", name)
	}

	pu := getPu(ses.GetService())
	if pu == nil {
		return nil
	}

	var min, max int64
	switch name {
	case "wait_timeout":
		min = pu.SV.WaitTimeoutMin
		max = pu.SV.WaitTimeoutMax
	case "interactive_timeout":
		min = pu.SV.InteractiveTimeoutMin
		max = pu.SV.InteractiveTimeoutMax
	default:
		return nil
	}

	if min > 0 && v < min {
		return moerr.NewInvalidInputf(ctx, "%s must be >= %d", name, min)
	}
	if max > 0 && v > max {
		return moerr.NewInvalidInputf(ctx, "%s must be <= %d", name, max)
	}
	return nil
}

func (ses *feSessionImpl) SetSql(sql string) {
	ses.sql = sql
}

func (ses *feSessionImpl) GetSql() string {
	return ses.sql
}

func (ses *feSessionImpl) GetAccountId() uint32 {
	return ses.accountId
}

func (ses *feSessionImpl) SetAccountId(u uint32) {
	ses.accountId = u
}

func (ses *feSessionImpl) SetTimeZone(loc *time.Location) {
	ses.timeZone = loc
}

func (ses *feSessionImpl) GetTimeZone() *time.Location {
	return ses.timeZone
}

func (ses *feSessionImpl) GetSqlCount() uint64 {
	return ses.sqlCount
}

func (ses *feSessionImpl) addSqlCount(a uint64) {
	ses.sqlCount += a
}

func (ses *feSessionImpl) GetUUID() []byte {
	return ses.uuid[:]
}

func (ses *feSessionImpl) GetUUIDString() string {
	return ses.uuid.String()
}

func (ses *feSessionImpl) ReplaceResponser(resper Responser) Responser {
	ses.resprMu.Lock()
	defer ses.resprMu.Unlock()
	old := ses.respr
	ses.respr = resper
	return old
}

// setResponser is the single locked writer for the embedded Responser, used
// by teardown/copy paths that previously wrote ses.respr directly.
func (ses *feSessionImpl) setResponser(resper Responser) {
	ses.resprMu.Lock()
	defer ses.resprMu.Unlock()
	ses.respr = resper
}

func (ses *feSessionImpl) GetResponser() Responser {
	ses.resprMu.RLock()
	defer ses.resprMu.RUnlock()
	return ses.respr
}

func (ses *feSessionImpl) SetStaticTxnInfo(info string) {
	ses.staticTxnInfo = info
}
func (ses *feSessionImpl) GetStaticTxnInfo() string {
	return ses.staticTxnInfo
}

func (ses *feSessionImpl) ReserveConn() {
	ses.reserveConn = true
}

func (ses *Session) GetDebugString() string {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.debugStr
}

func (ses *Session) SetRestore(b bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.isRestore = b
}

func (ses *Session) IsRestore() bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.isRestore
}

func (ses *Session) SetRestoreFail(b bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.isRestoreFail = b
}

func (ses *Session) IsRestoreFail() bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.isRestoreFail
}

type PropertyID int

const (
	USERNAME PropertyID = iota + 1
	DBNAME
	//Connection id
	CONNID
	//Peer address
	PEER
	//Seqeunce id
	SEQUENCEID
	//capability bits
	CAPABILITY
	ESTABLISHED
	TLS_ESTABLISHED

	// AuthString is the property authString in MysqlProtocolImpl.
	AuthString
)

type Property interface {
	GetStr(PropertyID) string
	SetStr(PropertyID, string)
	SetU32(PropertyID, uint32)
	GetU32(PropertyID) uint32
	SetU8(PropertyID, uint8)
	GetU8(PropertyID) uint8
	SetBool(PropertyID, bool)
	GetBool(PropertyID) bool
}

type Responser interface {
	Property
	RespPreMeta(*ExecCtx, any) error
	RespResult(*ExecCtx, *perfcounter.CounterSet, *batch.Batch) error
	RespPostMeta(*ExecCtx, any) error
	MysqlRrWr() MysqlRrWr
	Close()
	ResetStatistics()
}

type MediaReader interface {
}

type MediaWriter interface {
	Write(*ExecCtx, *perfcounter.CounterSet, *batch.Batch) error
	Close()
}

// MysqlReader read packet using mysql format
type MysqlReader interface {
	MediaReader
	Property
	Read() ([]byte, error)
	ReadLoadLocalPacket() ([]byte, error)
	FreeLoadLocal()
	Free(buf []byte)
	HandleHandshake(ctx context.Context, payload []byte) (bool, error)
	Authenticate(ctx context.Context) error
	ParseSendLongData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error
	ParseExecuteData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error
	// Disconnect closes the underlying network connection to forcefully disconnect the client.
	Disconnect() error
}

// MysqlWriter write batch & control packets using mysql protocol format
type MysqlWriter interface {
	MediaWriter
	Property
	WriteHandshake() error
	WriteOK(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error
	WriteOKtWithEOF(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error
	WriteEOF(warnings, status uint16) error
	WriteEOFIF(warnings uint16, status uint16) error
	WriteEOFIFAndNoFlush(warnings uint16, status uint16) error
	WriteEOFOrOK(warnings uint16, status uint16) error
	WriteERR(errorCode uint16, sqlState, errorMessage string) error
	WriteLengthEncodedNumber(uint64) error
	WriteColumnDef(context.Context, Column, int) error
	WriteColumnDefBytes([]byte) error
	WriteRow() error
	WriteTextRow() error
	WriteBinaryRow() error
	WriteResultSetRow(mrs *MysqlResultSet, count uint64) error
	WriteResultSetRow2(mrs *MysqlResultSet, colSlices *ColumnSlices, count uint64) error
	WriteResponse(context.Context, *Response) error
	WritePrepareResponse(ctx context.Context, stmt *PrepareStmt) error
	WriteLocalInfileRequest(filepath string) error

	CalculateOutTrafficBytes(b bool) (int64, int64)
	ResetStatistics()
	UpdateCtx(ctx context.Context)
	// Reset sets the session and reset some fields and stats.
	Reset(ses *Session)
}

type MysqlHelper interface {
	MakeColumnDefData(context.Context, []*plan.ColDef, ...uint32) ([][]byte, error)
}

type MysqlRrWr interface {
	MysqlReader
	MysqlWriter
	MysqlHelper
}

// BinaryWriter write batch into fileservice
type BinaryWriter interface {
	MediaWriter
}

// StagedBinaryWriter keeps query-result data invisible until Publish writes
// the metadata marker. DML RETURNING stages before database commit and
// publishes only after commit succeeds.
type StagedBinaryWriter interface {
	Stage(*ExecCtx, *perfcounter.CounterSet, *batch.Batch) error
	FinishStage(*ExecCtx) error
	Publish(*ExecCtx) error
	Abort(*ExecCtx) error
}

// CsvWriter write batch into csv file
type CsvWriter interface {
	MediaWriter
}

// ServerLevelVariables holds the variables are shared in single frontend mo server instance.
// these variables should be initialized at the server startup.
type ServerLevelVariables struct {
	RtMgr           atomic.Value
	Pu              atomic.Value
	Aicm            atomic.Value
	moServerStarted atomic.Bool
	sessionAlloc    atomic.Value

	optimizerStatsMu       sync.RWMutex
	optimizerStatsClock    uint64
	optimizerStatsReset    uint64
	optimizerStatsVersions map[optimizerStatsTableKey]uint64
	optimizerStatsPublish  [optimizerStatsPublisherStripes]chan struct{}
}
