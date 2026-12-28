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

package process

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hayageek/threadsafe"
	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"go.uber.org/zap/zapcore"
)

var (
	NormalEndRegisterMessage = NewRegMsg(nil)
	// ErrRemoteReceiverStopped is an internal signal that this receiver no
	// longer needs batches; it is not a query or connection failure.
	ErrRemoteReceiverStopped = moerr.NewInternalErrorNoCtx("remote receiver stopped")
)

// EmptySqlModeSentinel is used to distinguish an explicitly-empty (non-strict)
// sql_mode from an unset field during serialization. When ResolveSQLMode
// successfully resolves sql_mode="" it stores this sentinel so the remote CN
// can tell "explicitly non-strict" apart from "never captured".
const EmptySqlModeSentinel = "\x00MO_EMPTY_SQL_MODE\x00"

// RegisterMessage channel data
// Err == nil means pipeline finish with error
// Batch == nil means pipeline finish without error
// Batch != nil means pipeline is running
type RegisterMessage struct {
	Batch *batch.Batch
	Err   error
}

func NewRegMsg(bat *batch.Batch) *RegisterMessage {
	return &RegisterMessage{
		Batch: bat,
	}
}

// WaitRegister is the historical name for a pipeline edge.
//
// Keep the old type name at API boundaries, but do not keep a second state
// object. Ch2, the nil-batch counter, and typed terminal state all live in
// PipelineEdge.
type WaitRegister = PipelineEdge

// Register used in execution pipeline and shared with all operators of the same pipeline.
type Register struct {
	// MergeReceivers, receives result of multi previous operators from other pipelines
	// e.g. merge operator.
	MergeReceivers []*WaitRegister
}

// Limitation specifies the maximum resources that can be used in one query.
type Limitation struct {
	// Size, memory threshold for operator.
	Size int64
	// BatchRows, max rows for batch.
	BatchRows int64
	// BatchSize, max size for batch.
	BatchSize int64
	// PartitionRows, max rows for partition.
	PartitionRows int64
	// ReaderSize, memory threshold for storage's reader
	ReaderSize int64
	// SpillSize, query spill-disk byte cap. Zero selects the bounded default.
	SpillSize int64
	// MaxMessageSize max size for read messages from dn
	MaxMsgSize uint64
}

// SessionInfo session information
// CurrentRoleContext is the immutable identity selected for one statement.
// Mode zero means no identity was supplied; one selects the primary role and two all secondary roles.
type CurrentRoleContext struct {
	Mode, AccountID, UserID, PrimaryRoleID uint32
	AccountName, UserName                  string
}

type SessionInfo struct {
	// BeginSleep registers a wake-only KILL QUERY target for the duration
	// of a standalone SLEEP wait. Other statements leave this nil.
	BeginSleep          func() (wakeup <-chan struct{}, end func())
	CurrentRoleContext  CurrentRoleContext
	Account             string
	User                string
	Host                string
	Role                string
	ConnectionID        uint64
	LastInsertID        uint64
	Database            string
	Version             string
	TimeZone            *time.Location
	LockWaitTimeout     int64
	LockWaitTimeoutSet  bool // distinguishes an explicit zero from an unset value
	MatrixOneNativeMode bool
	// ExplicitZeroTemporalCastReturnsNull is resolved on the initiating CN and
	// carried in the remote process snapshot because remote CNs have no session
	// variable resolver.
	ExplicitZeroTemporalCastReturnsNull bool
	// SqlMode is captured on the initiating CN and used when a remote process has
	// no session variable resolver.
	SqlMode string
	// BlockEncryptionMode carries the initiating session setting to remote CNs.
	BlockEncryptionMode string
	// CNLabels is the immutable compute-pool selector captured from the parent
	// statement and carried to remote and nested execution.
	CNLabels              map[string]string
	QuerySchedulingIntent schedule.SchedulingIntent
	StorageEngine         engine.Engine
	QueryId               []string
	ResultColTypes        []types.Type
	SqlHelper             sqlHelper
	Buf                   *buffer.Buffer
	LogLevel              zapcore.Level
	SessionId             uuid.UUID

	// FoundRows is the row count exposed by FOUND_ROWS() for the preceding
	// result-set statement.
	FoundRows uint64
}

// The final pagination operator and the response writer own disjoint
// fields. The frontend combines them only after the pipelines have joined.
// Keep mutable attempt state out of the copied session information.
type foundRowsAttempt struct {
	returned  uint64
	skipped   uint64
	total     uint64
	recorded  bool
	calculate bool
}

type Session interface {
	GetTempTable(dbName, alias string) (string, bool)
	AddTempTable(dbName, alias, realName string)
	RemoveTempTable(dbName, alias string)
	RemoveTempTableByRealName(dbName, realName string)
	// GetSqlModeNoAutoValueOnZero reports whether sql_mode contains NO_AUTO_VALUE_ON_ZERO.
	// ok=false means the session doesn't support the cache.
	GetSqlModeNoAutoValueOnZero() (bool, bool)
}

// ForeignConn is a connection to a foreign data source (Elasticsearch, an
// external SQL database, ...) cached on an interactive session for esql_tvf /
// sql_tvf. The session owns its lifetime and closes it when the session ends.
// Close must be safe to call more than once.
type ForeignConn interface {
	Close() error
}

// ForeignConnCache is an OPTIONAL capability implemented only by the interactive
// frontend session. esql_tvf / sql_tvf and their connect/disconnect builtins
// reach it via proc.GetSession().(ForeignConnCache); a session that does not
// implement it (internal executor, background session) cannot use those TVFs.
// A handle is derived from the connection config, so reconnecting with the same
// config yields the same handle and reuses the cached connection.
type ForeignConnCache interface {
	// PutForeignConn stores conn under handle unless an entry already exists,
	// and returns the entry that is cached after the call (first-wins). Two
	// scans sharing one config can race to connect; the loser must close its
	// own conn and use the returned winner — the cache never closes a
	// connection another operator may already be using. Admission is bounded:
	// when the cache is full a non-nil error is returned and nothing is
	// stored; the caller owns (and must close) the rejected conn.
	PutForeignConn(ctx context.Context, handle string, conn ForeignConn) (ForeignConn, error)
	GetForeignConn(handle string) (ForeignConn, bool)
	// RemoveForeignConn detaches and returns the connection for handle so the
	// caller can close it; ok=false if no such handle.
	RemoveForeignConn(handle string) (ForeignConn, bool)
}

// KafkaSessionState is an OPTIONAL capability implemented only by the
// interactive frontend session. The Kafka external-table reader records the
// highest message offset a completed scan consumed, and the
// LAST_KAFKA_MESSAGE_ID() builtin reads it back — the pair gives a consumer
// exactly-once chaining (feed the last id as the next __mo_read_start_id).
// Reached via proc.GetSession().(KafkaSessionState).
type KafkaSessionState interface {
	// SetLastKafkaMessageID records the offset of the last message a
	// successfully completed Kafka scan returned in this session.
	SetLastKafkaMessageID(id int64)
	// LastKafkaMessageID returns the recorded offset; ok=false when no Kafka
	// scan has completed in this session yet.
	LastKafkaMessageID() (int64, bool)
	// EnqueueKafkaProgress defers a drained Kafka scan's progress publication
	// to the STATEMENT terminal: on split scopes the source pipeline resets
	// before downstream pipelines consume the final batch, so source-pipeline
	// success is not statement success. The session runs every queued
	// finalizer exactly once with the statement's outcome (publish=false
	// discards) when the whole statement completes.
	EnqueueKafkaProgress(finalize func(publish bool))
}

type ExecStatus int

const (
	ExecStop = iota
	ExecNext
	ExecHasMore
)

// StmtProfile will be clear for every statement
type StmtProfile struct {
	mu sync.Mutex
	// sqlSourceType denotes where the sql
	sqlSourceType string
	txnId         uuid.UUID
	stmtId        uuid.UUID
	// stmtType
	stmtType string
	// queryType
	queryType string
	// queryStart is the time when the query starts.
	queryStart time.Time
	//the sql from user may have multiple statements
	//sqlOfStmt is the text part of one statement in the sql
	sqlOfStmt string

	// statement runtime metadata avoids contaminating the session's main
	// statement profile when PREPARE / EXECUTE runs an inner INSERT / UPDATE.
	statementRuntimeStmtType  string
	statementRuntimeQueryType string
	statementRuntimeIgnore    bool
}

func NewStmtProfile(txnId, stmtId uuid.UUID) *StmtProfile {
	return &StmtProfile{
		txnId:  txnId,
		stmtId: stmtId,
	}
}

func (sp *StmtProfile) Clear() {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.sqlSourceType = ""
	sp.txnId = uuid.UUID{}
	sp.stmtId = uuid.UUID{}
	sp.stmtType = ""
	sp.queryType = ""
	sp.sqlOfStmt = ""
	sp.clearStatementRuntimeProfileLocked()
}

func (sp *StmtProfile) SetSqlOfStmt(sot string) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.sqlOfStmt = sot
}

func (sp *StmtProfile) GetSqlOfStmt() string {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.sqlOfStmt
}

func (sp *StmtProfile) SetQueryStart(t time.Time) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.queryStart = t
}

func (sp *StmtProfile) GetQueryStart() time.Time {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.queryStart
}

func (sp *StmtProfile) SetSqlSourceType(st string) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.sqlSourceType = st
}

func (sp *StmtProfile) GetSqlSourceType() string {
	return sp.sqlSourceType
}

func (sp *StmtProfile) SetQueryType(qt string) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.queryType = qt
}

func (sp *StmtProfile) GetQueryType() string {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.queryType
}

func (sp *StmtProfile) SetStmtType(st string) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.stmtType = st
}

func (sp *StmtProfile) GetStmtType() string {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.stmtType
}

func (sp *StmtProfile) GetStatementIgnore() bool {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.statementRuntimeIgnore
}

func (sp *StmtProfile) SetStatementRuntimeProfile(stmtType, queryType string, ignore bool) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.statementRuntimeStmtType = stmtType
	sp.statementRuntimeQueryType = queryType
	sp.statementRuntimeIgnore = ignore
}

func (sp *StmtProfile) GetStatementRuntimeProfile() (stmtType, queryType string, ignore bool) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.statementRuntimeStmtType, sp.statementRuntimeQueryType, sp.statementRuntimeIgnore
}

func (sp *StmtProfile) clearStatementRuntimeProfileLocked() {
	sp.statementRuntimeStmtType = ""
	sp.statementRuntimeQueryType = ""
	sp.statementRuntimeIgnore = false
}

func (sp *StmtProfile) clearStatementRuntimeProfile() {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.clearStatementRuntimeProfileLocked()
}

func (sp *StmtProfile) GetDivByZeroIgnore() bool {
	return sp.GetStatementIgnore()
}

func (sp *StmtProfile) SetDivByZeroRuntimeProfile(stmtType, queryType string, ignore bool) {
	sp.SetStatementRuntimeProfile(stmtType, queryType, ignore)
}

func (sp *StmtProfile) GetDivByZeroRuntimeProfile() (stmtType, queryType string, ignore bool) {
	return sp.GetStatementRuntimeProfile()
}

func (sp *StmtProfile) SetTxnId(id []byte) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	copy(sp.txnId[:], id)
}

func (sp *StmtProfile) GetTxnId() uuid.UUID {
	if sp == nil {
		return uuid.UUID{}
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.txnId
}

func (sp *StmtProfile) SetStmtId(id uuid.UUID) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	copy(sp.stmtId[:], id[:])
}

func (sp *StmtProfile) GetStmtId() uuid.UUID {
	if sp == nil {
		return uuid.UUID{}
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.stmtId
}

type BaseProcess struct {
	foundRows foundRowsAttempt
	// sqlContext includes the client context and the query context.
	sqlContext QueryBaseContext
	// atRuntime indicates whether the process is running in runtime.
	atRuntime      bool
	LoadTag        bool
	ImportMemory   *ImportMemory
	pipelineSpools pipelineSpoolRegistry

	StmtProfile *StmtProfile
	// Id, query id.
	Id  string
	Lim Limitation
	mp  *mpool.MPool
	// unix timestamp
	UnixTime         int64
	TxnClient        client.TxnClient
	SessionInfo      SessionInfo
	sequence         SequenceState
	FileService      fileservice.FileService
	LockService      lockservice.LockService
	TaskService      taskservice.TaskService
	PartitionService partitionservice.PartitionService
	IncrService      incrservice.AutoIncrementService

	LastInsertID *uint64
	// StatementLastInsertID retains the existing local last generated value
	// for statements that may discard generated candidates. LastInsertID
	// carries the session value across statements that generate no visible ID.
	StatementLastInsertID *uint64
	// statementFirstGeneratedID includes batches materialized on remote CNs.
	statementFirstGeneratedID atomic.Uint64
	statementWrittenIDs       WrittenInsertIDs
	conflictIDs               conflictInsertIDs
	skipConflictIDs           bool
	// statementInsertIDMu serializes candidate updates across parallel scopes.
	statementInsertIDMu sync.Mutex
	explicitInsertID    atomic.Bool
	// AffectedRows carries the number of rows affected by the previous
	// statement in the same session, used by the ROW_COUNT() builtin.
	// It follows MySQL semantics: -1 after a result-set statement (e.g. SELECT),
	// 0 after DDL, and the affected row count after DML.
	AffectedRows                        *int64
	LoadLocalReader                     *io.PipeReader
	Aicm                                *defines.AutoIncrCacheManager
	resolveVariableFunc                 func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error)
	resolveVariableIsBinFunc            func(varName string, isSystemVar, isGlobalVar bool) (bool, error)
	resolveVariablePrepareParamKindFunc func(varName string, isSystemVar, isGlobalVar bool) (vector.PrepareParamKind, error)
	prepareParams                       *vector.Vector
	prepareParamsIsBin                  []bool
	prepareParamsOwned                  bool
	QueryClient                         qclient.QueryClient
	Hakeeper                            logservice.CNHAKeeperClient
	UdfService                          udf.Service
	WaitPolicy                          lock.WaitPolicy
	messageBoard                        *message.MessageBoard
	hashBuildBudgetMu                   sync.Mutex
	hashBuildBudget                     *HashBuildBudgetGeneration
	cteMemoryBudgetMu                   sync.Mutex
	cteMemoryBudget                     *CTEMemoryBudget
	logger                              *log.MOLogger
	TxnOperator                         client.TxnOperator
	CloneTxnOperator                    client.TxnOperator
	// userLevelLockIdentity is session-scoped rather than statement-scoped.
	// SessionInfo is rebuilt before every statement, so keeping this identity
	// there would lose the synthetic transaction owner while locks are held.
	userLevelLockIdentityMu sync.Mutex
	userLevelLockOwner      string
	userLevelLockConnID     uint64
	userLevelLockGeneration string
	// incrStatementDisabled marks a process that executes internal SQL on a
	// caller-owned transaction without opening a statement of its own
	// (executor.Options.WithDisableIncrStatement). Compiles on such a process
	// must not advance the workspace snapshot write offset: that is a
	// statement-boundary action, and moving the boundary mid-statement breaks
	// the positional visibility of the caller's workspace entries.
	incrStatementDisabled bool

	// post dml sqls run right after all pipelines finished.
	PostDmlSqlList *threadsafe.Slice[string]

	// stage cache to avoid to run same stage SQL repeatedly
	StageCache *threadsafe.Map[string, stage.StageDef]

	// DivByZeroErrorMode caches whether division by zero should error (true) or return NULL (false)
	// -1: not initialized, 0: return NULL, 1: return error
	DivByZeroErrorMode int32

	// IsFrontend reports whether this proc is attached to a frontend
	// client session (mysql client query or the in-frontend backSession
	// that pkg/frontend/back_exec.go drives). Defaults false — every
	// other proc (internal SQL executor invocations from idxcron,
	// ProcessInitSQL, bootstrap, cron jobs, task service, …) is
	// background. pkg/sql/compile/sql_executor.go's NewTopProcess sets
	// this from opts.IsFrontend(); the two frontend proc-construction
	// sites in pkg/frontend (mysql_cmd_executor, back_exec) set it
	// directly. This is the canonical signal for code that needs to
	// distinguish "have a session" from "don't" — relying on
	// proc.resolveVariableFunc being nil is unreliable because
	// background paths also attach resolvers (idxcron via the task's
	// captured Metadata, ProcessInitSQL via executor.DefaultResolveVariable).
	IsFrontend bool
}

// Process contains context used in query execution
// one or more pipeline will be generated for one query,
// and one pipeline has one process instance.
type Process struct {
	// Set only for the top-level owner of a decoded remote snapshot.
	releaseSnapshot func()
	// BaseProcess is the common part of one process, and it's shared by all its children processes.
	Base *BaseProcess
	Reg  Register

	// Ctx and Cancel are pipeline's context and cancel function.
	// Every pipeline has its own context, and the lifecycle of the pipeline is controlled by the context.
	Ctx     context.Context
	Cancel  context.CancelCauseFunc
	Session Session
	// warningBatch is borrowed from the current execution generation. The
	// Compile owns its publication and closes it before a retry can begin.
	warningBatch atomic.Pointer[WarningDiagnosticBatch]

	// WarningRowOffset identifies the first logical row of the current assignment evaluation.
	WarningRowOffset uint64
	// WarningColumnGroup identifies a projection evaluation that can visit
	// columns out of order (the row-wise sequence subset). Column ordinals
	// are comparable within that evaluation only.
	WarningColumnGroup   uint64
	WarningColumnOrdinal uint32
	// WarningRowSelection maps compacted expression rows back to the input
	// batch. It is borrowed only during synchronous expression evaluation.
	WarningRowSelection []int64

	// Set only on a synchronous child evaluating a mixed sequence projection.
	holdsSequenceGate bool
}

func (proc *Process) WarningRowNumber(row uint64) uint64 {
	if proc.WarningRowSelection != nil {
		row = uint64(proc.WarningRowSelection[row])
	}
	return proc.WarningRowOffset + row + 1
}

func (proc *Process) GetWarningDiagnosticBatch() *WarningDiagnosticBatch {
	if proc == nil {
		return nil
	}
	return proc.warningBatch.Load()
}

func (proc *Process) SetWarningDiagnosticBatch(batch *WarningDiagnosticBatch) {
	proc.warningBatch.Store(batch)
}

type sqlHelper interface {
	GetCompilerContext() any
	CheckDatabaseWrite(context.Context, string) error
	ExecSql(string) ([][]interface{}, error)
	ExecSqlWithCtx(context.Context, string) ([][]interface{}, error)
	GetSubscriptionMeta(string) (sub *plan.SubscriptionMeta, err error)
}

// WrapCs record information about pipeline's remote receiver.
type WrapCs struct {
	sync.RWMutex
	ReceiverDone bool
	// ReceiverStopped is separate from ReceiverDone, which records a failed
	// connection. It must be observable while a sender waits for batch credit.
	ReceiverStopped atomic.Bool
	MsgId           uint64
	Uid             uuid.UUID
	Cs              morpc.ClientSession
	Err             chan error
	ReserveBatch    func(context.Context, uint64) (uint64, error)
	RollbackBatch   func(uint64)
	StopBatch       func()
	BatchCredits    uint32
	ByteCredits     uint64
}

// Stop closes this receiver independently of the producer's other consumers.
// A connection already lost is a failure, not an intentional early stop.
func (w *WrapCs) Stop() {
	if w.Cs != nil {
		if ctx := w.Cs.SessionCtx(); ctx != nil && ctx.Err() != nil {
			return
		}
	}
	if w.ReceiverStopped.Swap(true) {
		return
	}
	if w.StopBatch != nil {
		w.StopBatch()
	}
	select {
	case w.Err <- nil:
	default:
	}
}

// RemotePipelineInformationChannel used to deliver remote receiver pipeline's information.
//
// remote run Server will use this channel to send information to dispatch operator.
type RemotePipelineInformationChannel chan *WrapCs

func (proc *Process) GetSession() Session {
	return proc.Session
}

func (proc *Process) GetMessageBoard() *message.MessageBoard {
	return proc.Base.messageBoard
}

func (proc *Process) SetMessageBoard(mb *message.MessageBoard) {
	proc.Base.messageBoard = mb
}

func (proc *Process) SetStmtProfile(sp *StmtProfile) {
	proc.Base.hashBuildBudgetMu.Lock()
	if proc.Base.hashBuildBudget != nil {
		proc.Base.hashBuildBudget.Close()
		proc.Base.hashBuildBudget = nil
	}
	proc.Base.hashBuildBudgetMu.Unlock()
	proc.Base.cteMemoryBudgetMu.Lock()
	if proc.Base.cteMemoryBudget != nil {
		proc.Base.cteMemoryBudget.Close()
		proc.Base.cteMemoryBudget = nil
	}
	proc.Base.cteMemoryBudgetMu.Unlock()
	proc.Base.StmtProfile = sp
	// Reset division by zero cache for new statement
	// Each statement must recompute based on its own type and sql_mode
	atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, -1)
	if sp != nil {
		sp.clearStatementRuntimeProfile()
	}
}

func (proc *Process) GetStmtProfile() *StmtProfile {
	if proc.Base.StmtProfile != nil {
		return proc.Base.StmtProfile
	}
	return &StmtProfile{}
}

func (proc *Process) SetMPool(mp *mpool.MPool) {
	proc.Base.mp = mp
}

func (proc *Process) SetFileService(fs fileservice.FileService) {
	proc.Base.FileService = fs
}

func (proc *Process) GetPrepareParamsAt(i int) ([]byte, error) {
	if i < 0 || proc.Base.prepareParams == nil || i >= proc.Base.prepareParams.Length() {
		return nil, moerr.NewInternalErrorf(proc.Ctx, "get prepare params error, index %d not exists", i)
	}
	if proc.Base.prepareParams.IsNull(uint64(i)) {
		return nil, nil
	} else {
		val := proc.Base.prepareParams.GetRawBytesAt(i)
		return val, nil
	}
}

func (proc *Process) GetPrepareParamIsBin(i int) bool {
	return proc.getPrepareParamMeta(i, 0)
}

func (proc *Process) GetPrepareParamKind(i int) vector.PrepareParamKind {
	var kind vector.PrepareParamKind
	if proc.getPrepareParamMeta(i, 1) {
		kind |= 1
	}
	if proc.getPrepareParamMeta(i, 2) {
		kind |= 2
	}
	if proc.getPrepareParamMeta(i, 3) {
		kind |= 4
	}
	if kind == vector.PrepareParamTemporal {
		if proc.getPrepareParamMeta(i, 4) {
			kind |= 8
		}
		if proc.getPrepareParamMeta(i, 5) {
			kind |= 16
		}
	}
	return kind
}

func (proc *Process) getPrepareParamMeta(i, section int) bool {
	paramCount := 0
	if proc.Base.prepareParams != nil {
		paramCount = proc.Base.prepareParams.Length()
	}
	offset := section*paramCount + i
	return section >= 0 && i >= 0 && i < paramCount && offset < len(proc.Base.prepareParamsIsBin) &&
		proc.Base.prepareParamsIsBin[offset]
}

// SetIncrStatementDisabled marks this process (and every child process
// sharing its BaseProcess) as running internal SQL that must not advance the
// workspace snapshot write offset. See BaseProcess.incrStatementDisabled.
func (proc *Process) SetIncrStatementDisabled(disabled bool) {
	proc.Base.incrStatementDisabled = disabled
}

// IncrStatementDisabled reports whether compiles on this process must skip
// advancing the workspace snapshot write offset.
func (proc *Process) IncrStatementDisabled() bool {
	return proc.Base.incrStatementDisabled
}

func (proc *Process) SetResolveVariableFunc(f func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error)) {
	proc.Base.resolveVariableFunc = f
}

func (proc *Process) GetResolveVariableFunc() func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
	return proc.Base.resolveVariableFunc
}

func (proc *Process) SetResolveVariableIsBinFunc(f func(varName string, isSystemVar, isGlobalVar bool) (bool, error)) {
	proc.Base.resolveVariableIsBinFunc = f
}

func (proc *Process) GetResolveVariableIsBinFunc() func(varName string, isSystemVar, isGlobalVar bool) (bool, error) {
	return proc.Base.resolveVariableIsBinFunc
}

func (proc *Process) SetResolveVariablePrepareParamKindFunc(
	f func(varName string, isSystemVar, isGlobalVar bool) (vector.PrepareParamKind, error),
) {
	proc.Base.resolveVariablePrepareParamKindFunc = f
}

func (proc *Process) GetResolveVariablePrepareParamKindFunc() func(
	varName string,
	isSystemVar, isGlobalVar bool,
) (vector.PrepareParamKind, error) {
	return proc.Base.resolveVariablePrepareParamKindFunc
}

func (proc *Process) SetLastInsertID(num uint64) {
	if proc.Base == nil {
		return
	}
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	if proc.Base.LastInsertID != nil {
		atomic.StoreUint64(proc.Base.LastInsertID, num)
	}
}

func (proc *Process) GetSessionInfo() *SessionInfo {
	return &proc.Base.SessionInfo
}

// ResetStatementInsertIDs starts a statement or retry with no generated IDs.
func (proc *Process) ResetStatementInsertIDs() {
	if proc.Base == nil {
		return
	}
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	if proc.Base.StatementLastInsertID != nil {
		atomic.StoreUint64(proc.Base.StatementLastInsertID, 0)
	}
	proc.Base.explicitInsertID.Store(false)
	proc.Base.statementFirstGeneratedID.Store(0)
	proc.Base.statementWrittenIDs = WrittenInsertIDs{}
	proc.Base.conflictIDs = conflictInsertIDs{}
}

// PublishStatementGeneratedIDs reduces the generated IDs across batches.
// Independent scopes can finish in any order. Remote terminal messages
// contribute only their first ID. The existing local last ID remains visible
// during execution and for statements that can discard generated candidates.
func (proc *Process) PublishStatementGeneratedIDs(ids incrservice.GeneratedIDs) {
	if proc.Base == nil || (ids.First == 0 && ids.Last == 0) {
		return
	}
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	if current := proc.Base.statementFirstGeneratedID.Load(); ids.First != 0 && (current == 0 || ids.First < current) {
		proc.Base.statementFirstGeneratedID.Store(ids.First)
	}
	if ids.Last == 0 {
		return
	}
	if local := proc.Base.StatementLastInsertID; local != nil {
		if ids.Last <= atomic.LoadUint64(local) {
			return
		}
		atomic.StoreUint64(local, ids.Last)
	}
	if proc.Base.LastInsertID != nil {
		atomic.StoreUint64(proc.Base.LastInsertID, ids.Last)
	}
}

func (proc *Process) GetStatementFirstGeneratedID() uint64 {
	if proc.Base != nil {
		return proc.Base.statementFirstGeneratedID.Load()
	}
	return 0
}

// GetStatementLastInsertID returns the last generated ID from the local scopes
// or zero when none generated a visible value.
func (proc *Process) GetStatementLastInsertID() uint64 {
	if proc.Base != nil && proc.Base.StatementLastInsertID != nil {
		return atomic.LoadUint64(proc.Base.StatementLastInsertID)
	}
	return 0
}

// SetExplicitInsertID records a LAST_INSERT_ID(expr) side effect separately
// from auto-increment values and the initial session value (including zero).
func (proc *Process) SetExplicitInsertID(v uint64) {
	proc.SetLastInsertID(v)
	proc.Base.explicitInsertID.Store(true)
}
func (proc *Process) HasExplicitInsertID() bool {
	return proc.Base != nil && proc.Base.explicitInsertID.Load()
}

func (proc *Process) GetLastInsertID() uint64 {
	if proc.Base.LastInsertID != nil {
		num := atomic.LoadUint64(proc.Base.LastInsertID)
		return num
	}
	return 0
}

func (proc *Process) BeginFoundRowsStatement(sqlCalc bool) {
	if proc == nil || proc.Base == nil {
		return
	}
	proc.Base.foundRows = foundRowsAttempt{calculate: sqlCalc}
}

func (proc *Process) GetFoundRows() uint64 {
	if proc == nil || proc.Base == nil {
		return 0
	}
	return proc.Base.SessionInfo.FoundRows
}

func (proc *Process) AddResultRows(rows uint64) {
	if proc == nil || proc.Base == nil {
		return
	}
	proc.Base.foundRows.returned += rows
}

func (proc *Process) GetResultRows() uint64 {
	if proc == nil || proc.Base == nil {
		return 0
	}
	return proc.Base.foundRows.returned
}

func (proc *Process) SetFoundRows(rows uint64) {
	if proc == nil || proc.Base == nil {
		return
	}
	proc.Base.SessionInfo.FoundRows = rows
}

// StageFoundRows saves a complete count without changing what FOUND_ROWS()
// reads, even when a projection is still consuming the previous batch.
func (proc *Process) StageFoundRows(rows uint64) {
	proc.Base.foundRows.total = rows
	proc.Base.foundRows.recorded = true
}

func (proc *Process) SetSkippedRows(rows uint64) {
	proc.Base.foundRows.skipped = rows
}

func (proc *Process) FoundRowsForResult(returned uint64) uint64 {
	if proc.FoundRowsRecorded() {
		return proc.Base.foundRows.total
	}
	if proc == nil || proc.Base == nil {
		return returned
	}
	return proc.Base.foundRows.skipped + returned
}

func (proc *Process) FoundRowsRecorded() bool {
	return proc != nil && proc.Base != nil && proc.Base.foundRows.recorded
}

func (proc *Process) IsSqlCalcFoundRows() bool {
	return proc != nil && proc.Base != nil && proc.Base.foundRows.calculate
}

func (proc *Process) SetAffectedRows(num int64) {
	if proc.Base.AffectedRows != nil {
		atomic.StoreInt64(proc.Base.AffectedRows, num)
	}
}

func (proc *Process) GetAffectedRows() int64 {
	if proc.Base.AffectedRows != nil {
		return atomic.LoadInt64(proc.Base.AffectedRows)
	}
	return 0
}

func (proc *Process) SetCacheForAutoCol(name string) {
	aicm := proc.Base.Aicm
	aicm.Mu.Lock()
	defer aicm.Mu.Unlock()
	aicm.AutoIncrCaches[name] = defines.AutoIncrCache{CurNum: 0, MaxNum: aicm.MaxSize, Step: 1}
}

func (proc *Process) SetCloneTxnOperator(op client.TxnOperator) {
	proc.Base.CloneTxnOperator = op
}

func (proc *Process) GetCloneTxnOperator() client.TxnOperator {
	return proc.Base.CloneTxnOperator
}

func (proc *Process) GetTxnOperator() client.TxnOperator {
	return proc.Base.TxnOperator
}

func (proc *Process) GetBaseProcessRunningStatus() bool {
	return proc.Base.atRuntime
}

func (proc *Process) SetBaseProcessRunningStatus(status bool) {
	proc.Base.atRuntime = status
}

func (proc *Process) GetPostDmlSqlList() *threadsafe.Slice[string] {
	return proc.Base.PostDmlSqlList
}

func (proc *Process) GetStageCache() *threadsafe.Map[string, stage.StageDef] {
	return proc.Base.StageCache
}

func (si *SessionInfo) GetUser() string {
	return si.User
}

func (si *SessionInfo) GetHost() string {
	return si.Host
}

func (si *SessionInfo) GetUserHost() string {
	//currently, the host_name is 'localhost'
	return si.User + "@localhost"
}

func (si *SessionInfo) GetRole() string {
	return si.Role
}

func (si *SessionInfo) GetCharset() string {
	return "utf8mb4"
}

func (si *SessionInfo) GetCollation() string {
	return "utf8mb4_general_ci"
}

func (si *SessionInfo) GetConnectionID() uint64 {
	return si.ConnectionID
}

// GetUserLevelLockIdentity returns the immutable user-level lock identity
// pinned to this top process. Child processes share BaseProcess and therefore
// observe the same session identity.
func (proc *Process) GetUserLevelLockIdentity() (string, uint64) {
	if proc == nil || proc.Base == nil {
		return "", 0
	}
	proc.Base.userLevelLockIdentityMu.Lock()
	defer proc.Base.userLevelLockIdentityMu.Unlock()
	return proc.Base.userLevelLockOwner, proc.Base.userLevelLockConnID
}

// PinUserLevelLockIdentity installs the user-level lock identity once for the
// lifetime of this top process. It is intentionally not reset after the last
// lock is released: a concurrent acquisition must not be assigned a different
// synthetic transaction owner, and SET CONNECTION ID must not mutate it.
func (proc *Process) PinUserLevelLockIdentity(owner string, connID uint64) (string, uint64) {
	if proc == nil || proc.Base == nil {
		return "", 0
	}
	proc.Base.userLevelLockIdentityMu.Lock()
	defer proc.Base.userLevelLockIdentityMu.Unlock()
	if proc.Base.userLevelLockOwner == "" {
		if proc.Base.userLevelLockGeneration == "" {
			proc.Base.userLevelLockGeneration = uuid.New().String()
		}
		if proc.Base.userLevelLockGeneration != "" && strings.Count(owner, ":") < 2 {
			owner = owner + ":" + proc.Base.userLevelLockGeneration
		}
		proc.Base.userLevelLockOwner = owner
		proc.Base.userLevelLockConnID = connID
	}
	return proc.Base.userLevelLockOwner, proc.Base.userLevelLockConnID
}

func (si *SessionInfo) GetDatabase() string {
	return si.Database
}

func (si *SessionInfo) GetVersion() string {
	return si.Version
}

func (proc *Process) DebugBreakDump(cond bool) {
	if proc.Base.SessionInfo.User == "dump" && cond {
		logutil.GetGlobalLogger().Info("debug break dump")
	}
}
