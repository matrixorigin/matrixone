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
	"fmt"
	"math"
	"net"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	db_holder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	MaxPrepareNumberInOneSession atomic.Uint32
)

func currentProtocolVersion(proc *process.Process) int64 {
	if proc == nil {
		return defines.MORPCLatestVersion
	}
	return currentProtocolVersionForService(proc.GetService())
}

func currentProtocolVersionForService(service string) int64 {
	value, ok := moruntime.ServiceRuntime(service).GetGlobalVariables(moruntime.MOProtocolVersion)
	if !ok {
		return defines.MORPCVersion4
	}
	version, ok := value.(int64)
	if !ok {
		return defines.MORPCVersion4
	}
	return version
}

func logtailReadBarrierSupported(ses *Session) bool {
	rt := moruntime.ServiceRuntime(ses.GetService())
	if rt == nil {
		return false
	}
	value, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	if !ok {
		return false
	}
	version, ok := value.(int64)
	return ok && version >= defines.MORPCVersion39
}

func (ses *Session) acquireLogtailReadBarrier(
	ctx context.Context,
) (timestamp.Timestamp, error) {
	pu := getPuIfPresent(ses.GetService())
	if pu == nil {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "missing parameter unit for logtail read barrier")
	}
	if pu.StorageEngine == nil {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "missing storage engine for logtail read barrier")
	}
	barrier, ok := pu.StorageEngine.(engine.LogtailReadBarrier)
	if !ok {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "storage engine does not support logtail read barrier")
	}
	return barrier.AcquireLogtailReadBarrier(ctx)
}

// reusablePlanGenerationSupported reports whether every live service in the
// rollout understands the logical-plan generation snapshot carried by remote
// pipeline and lock requests. Deployment keeps MOProtocolVersion at the oldest
// live service, so cross-transaction plan reuse must remain disabled until the
// version 32 wire contract is active cluster-wide.
func reusablePlanGenerationSupported(proc *process.Process) bool {
	return currentProtocolVersion(proc) >= defines.MORPCVersion32
}

func init() {
	MaxPrepareNumberInOneSession.Store(100000)
}

const MoDefaultErrorCount = process.WarningDiagnosticDefaultRetentionLimit

const (
	warningCountSystemVariable = "warning_count"
	errorCountSystemVariable   = "error_count"
)

type ShowStatementType int

const (
	NotShowStatement ShowStatementType = 0
	ShowTableStatus  ShowStatementType = 1
)

type ConnType int

const (
	ConnTypeUnset    ConnType = 0
	ConnTypeInternal ConnType = 1
	ConnTypeExternal ConnType = 2
)

type TS string

const (
	// Created
	TSCreatedStart TS = "TSCreatedStart"
	TSCreatedEnd   TS = "TSCreatedEnd"

	// Handler
	TSEstablishStart  TS = "TSEstablishStart"
	TSEstablishEnd    TS = "TSEstablishEnd"
	TSUpgradeTLSStart TS = "TSUpgradeTLSStart"
	TSUpgradeTLSEnd   TS = "TSUpgradeTLSEnd"

	// mysql protocol
	TSAuthenticateStart  TS = "TSAuthenticateStart"
	TSAuthenticateEnd    TS = "TSAuthenticateEnd"
	TSSendErrPacketStart TS = "TSSendErrPacketStart"
	TSSendErrPacketEnd   TS = "TSSendErrPacketEnd"
	TSSendOKPacketStart  TS = "TSSendOKPacketStart"
	TSSendOKPacketEnd    TS = "TSSendOKPacketEnd"

	// session
	TSCheckTenantStart      TS = "TSCheckTenantStart"
	TSCheckTenantEnd        TS = "TSCheckTenantEnd"
	TSCheckUserStart        TS = "TSCheckUserStart"
	TSCheckUserEnd          TS = "TSCheckUserEnd"
	TSCheckRoleStart        TS = "TSCheckRoleStart"
	TSCheckRoleEnd          TS = "TSCheckRoleEnd"
	TSCheckDbNameStart      TS = "TSCheckDbNameStart"
	TSCheckDbNameEnd        TS = "TSCheckDbNameEnd"
	TSInitGlobalSysVarStart TS = "TSInitGlobalSysVarStart"
	TSInitGlobalSysVarEnd   TS = "TSInitGlobalSysVarEnd"
)

type Session struct {
	feSessionImpl
	// The authenticated tenant remains the owner of the connection.
	executionAccount       atomic.Pointer[executionAccount]
	accountRollbackPending atomic.Bool

	logger     *log.MOLogger
	logLevel   zapcore.Level
	loggerOnce sync.Once

	//cmd from the client
	cmd CommandType

	// the process of the session
	proc *process.Process

	isInternal bool

	data            [][]interface{}
	ep              *ExportConfig
	showStmtType    ShowStatementType
	userDefinedVars map[string]*UserDefinedVar
	// migrationSystemVarReplayable records whether the latest assignment for a
	// session system variable is known to be captured by the proxy's raw SET
	// replay stream. A prepared assignment is not visible to that stream.
	migrationSystemVarReplayable map[string]bool
	// tempTables records the relationship between the temporary table created by the session and the actual table.
	// Key: dbName.alias, Value: realName
	tempTables map[string]string
	// tempTablesRev records the reverse relationship.
	// Key: realName, Value: dbName.alias
	tempTablesRev map[string]string
	// tempTableIdentities preserves the database and alias as separate values.
	// The legacy tempTables key is intentionally kept for lookup compatibility,
	// but it cannot be split safely when quoted identifiers contain dots. Index
	// table aliases are marked internal so connection migration clones only the
	// user-visible table; cloning that table recreates its hidden index tables.
	tempTableIdentities map[string]tempTableIdentity
	// tempTableVersion changes whenever the session's temporary-table name
	// resolution changes. Prepared statements use it to invalidate plans that
	// were built against an older temporary-table mapping.
	tempTableVersion uint64
	// tempTableTxnJournals mirrors transaction and statement rollback for the
	// session-local alias map. Physical temporary relations live in the engine
	// workspace, so publishing an alias without journaling it would let a later
	// rollback discard the relation while retaining an unusable session name.
	// The outer key is the engine transaction ID. Entries are allocated lazily,
	// only when a transaction actually changes a temporary-table alias.
	tempTableTxnJournals map[string]*tempTableTxnJournal
	retiredTempTables    map[string]sessionTempTable
	// ddlVersion changes after every successful session DDL. It covers
	// transaction-local catalog writes that are not visible in CatalogCache.
	ddlVersion      atomic.Uint64
	hasLockedTables atomic.Bool

	prepareStmts map[string]*PrepareStmt
	lastStmtId   uint32

	// preparedCursorBytes accounts for rows retained by all active server-side
	// cursors in this session. Cursor results live on the prepared statement,
	// so a session-level budget is required in addition to a per-cursor bound.
	preparedCursorBytes atomic.Uint64
	preparedCursorLimit atomic.Uint64

	priv *privilege

	ddlOwnerRoleID uint32

	errInfo *errInfo

	cache       *privilegeCache
	ruleCache   map[string]string // rewrite rule cache, nil means not loaded
	ruleCacheMu sync.RWMutex      // protects ruleCache, ruleCacheVersion and rewritePolicyGeneration
	// ruleCacheVersion is the catalog proof stamped when ruleCache was loaded.
	// A loaded cache is reused only while a fresh proof still matches it, so a
	// rule change committed through another CN is observed here (issue #29133).
	// The zero version never authorizes reuse.
	ruleVariants                 *roleRuleVariants
	ruleCacheIdentity            rewriteRuleIdentity
	ruleCacheLowerCaseTableNames int64
	ruleCacheSQLMode             string
	ruleCacheDatabase            string
	ruleCacheVersion             any
	ruleCacheVersionProvider     func(context.Context, *Session) (any, error)
	ruleCacheRevision            uint64 // changes on every publication, including equal policy
	// rewritePolicyGeneration changes whenever session policy state is
	// invalidated. Prepared statements capture this generation at publication
	// time so a request-frozen policy cannot be registered after a refresh.
	rewritePolicyGeneration uint64

	// foreignConns caches connections to foreign data sources (Elasticsearch,
	// external SQL databases) opened by esql_tvf_connect / sql_tvf_connect and
	// consumed by esql_tvf / sql_tvf. It is session-scoped: every connection is
	// closed when the session ends (see closeForeignConns in Close). See
	// session_foreignconn.go for the process.ForeignConnCache implementation.
	foreignConnMu sync.Mutex
	foreignConns  map[string]process.ForeignConn // handle -> connection
	// foreignConnsClosed is the terminal tombstone set by closeForeignConns:
	// a connector racing with session close (KILL CONNECTION during a slow
	// connect handshake) must have its late connection rejected and closed,
	// not silently re-admitted into a cache nobody will ever clean up again.
	foreignConnsClosed bool

	// lastKafkaMessageID is the offset of the last message a completed Kafka
	// external-table scan returned in this session; read back by
	// LAST_KAFKA_MESSAGE_ID(). See session_kafka.go.
	lastKafkaMessageMu  sync.Mutex
	lastKafkaMessageID  int64
	lastKafkaMessageSet bool
	// kafkaProgressQueue holds drained Kafka scans' deferred progress
	// finalizers until the statement terminal (see session_kafka.go).
	kafkaProgressQueue []func(publish bool)

	// rewriteEnabled caches the enable_remap_hint system variable state
	// to avoid expensive GetSessionSysVar calls on every SQL query
	rewriteEnabled atomic.Bool
	// Result-schema evidence is opt-in and costs one atomic read when disabled.
	campaignEvidenceEnabled atomic.Bool

	mu sync.Mutex

	lastInsertID uint64

	// lastAffectedRows records the rows affected by the previous statement,
	// consumed by the ROW_COUNT() builtin. MySQL semantics: -1 after a
	// result-set statement (SELECT/SHOW...), 0 after DDL, affected rows after DML.
	lastAffectedRows int64

	// lastFoundRows records the result count exposed by FOUND_ROWS() for the
	// previous result-set statement.
	lastFoundRows uint64

	// tStmt is used only to record the StatementInfo
	// QueryResult please use feSessionImpl.stmtProfile instead.
	tStmt *motrace.StatementInfo
	// responseAccounting keeps failed statement completion open until the
	// terminal protocol response has actually been written. It is owned by the
	// routine goroutine and deliberately does not participate in session locks.
	responseAccounting     bool
	pendingStatementFailed bool
	pendingStatementError  error
	responseOutputWait     *responseOutputWaitTracker

	ast tree.Statement

	queryId []string

	blockIdx int
	// blockBase is the number of blocks earlier attempts of the statement wrote.
	blockBase int

	p *plan.Plan

	limitResultSize float64 // MB

	curResultSize float64 // MB

	savedRowCount uint64 //count of rows saved in the query result
	queryRowCount uint64 //count of rows generated by the query

	// sentRows used to record rows it sent to client for motrace.StatementInfo.
	// If there is NO exec_plan, sentRows will be 0.
	sentRows atomic.Int64
	// writeBytes count of bytes send back to client.
	writeBytes int
	// packetCounter count the tcp packet send to client.
	packetCounter atomic.Int64
	// payloadCounter count the payload send by `load data LOCAL infile`
	payloadCounter int64

	// sqlModeNoAutoValueOnZero caches whether sql_mode contains NO_AUTO_VALUE_ON_ZERO
	// -1: unknown, 0: false, 1: true
	sqlModeNoAutoValueOnZero int32

	createdTime time.Time

	expiredTime time.Time

	planCache *planCache
	// routineCheckedPlan is the plan of a one-statement cached input whose
	// routine dependencies the cache lookup has just validated; the
	// statement's own check of them takes it, and so does not read the
	// catalog again.
	routineCheckedPlan *plan.Plan

	statsCacheMu       sync.Mutex
	statsCache         *plan2.StatsCache
	statsCacheVersions map[uint64]optimizerStatsCacheTag
	seqCurValues       map[uint64]string
	// seqObligations tracks issued values of transaction-local sequence
	// generations (created inside explicit-transaction CLONE/snapshot
	// restore) so statement rewinds cannot re-issue them and the pre-commit
	// stamp can persist a safe counter position. Session-owned and shared
	// into each statement's process via CopySeqToProc; deliberately outside
	// the statement-level sequence snapshot/restore machinery. Consumed by
	// the pre-commit stamp and discarded on transaction rollback.
	seqObligations *process.SequenceObligationSet

	/*
		CORNER CASE:

		create sequence seq1;
		set @@a = (select nextval(seq1)); // a = 1
		select currval('seq1');// 1
		select lastval('seq1');// right value is 1

		We execute the expr of 'set var = expr' in a background session,
		the last value of the seq1 is saved in the background session.

		If we want to get the right value the lastval('seq1'), we need save
		the last value of the seq1 in the session that starts the background session.

		So, we define the type of seqLastValue as *string for updating its value conveniently.

		TODO: we need to reimplement the sequence in some extent traced by issue #9847.
	*/
	seqLastValue *string

	sqlHelper *SqlHelper

	rm *RoutineManager

	rt *Routine

	// requestLabel is the CN label info requested from client.
	requestLabel map[string]string
	// connTyp indicates the type of connection. Default is ConnTypeUnset.
	// If it is internal connection, the value will be ConnTypeInternal, otherwise,
	// the value will be ConnTypeExternal.
	connType ConnType

	// startedAt is the session start time.
	startedAt time.Time

	// queryEnd is the time when the query ends
	queryEnd time.Time
	// queryInProgress indicates whether the query is in progress
	queryInProgress atomic.Bool
	// queryInExecute indicates whether the query is in execute
	queryInExecute atomic.Bool

	// timestampMap record timestamp for statistical purposes
	timestampMap map[TS]time.Time

	// FromProxy denotes whether the session is dispatched from proxy
	fromProxy bool
	// If the connection is from proxy, client address is the real address of client.
	clientAddr string
	proxyAddr  string

	// disableAgg co-operate with RecordStatement
	// more can see Benchmark_RecordStatement_IsTrue()
	disableAgg bool

	// mysql parser
	mysqlParser mysql.MySQLParser

	// create version
	createVersion string
}

type tempTableAliasState struct {
	realName string
	identity tempTableIdentity
	exists   bool
}

type tempTableIdentity struct {
	dbName   string
	alias    string
	internal bool
}

// A migration snapshot carries identifiers only, not table data. Keep its
// count bounded nevertheless: every entry becomes a CREATE ... CLONE statement
// on the target and all entries share the fixed connection-transfer deadline.
const maxMigrateTempTableCount = 1024

type tempTableTxnJournal struct {
	before     map[string]tempTableAliasState
	statements map[string]map[string]tempTableAliasState
}

func tempTableTxnKey(txnOp TxnOperator) string {
	if txnOp == nil {
		return ""
	}
	txnID := txnOp.Txn().ID
	if len(txnID) == 0 {
		return ""
	}
	return string(txnID)
}

func tempTableStatementKey(ses FeSession, sharedTxn bool) string {
	if sharedTxn {
		if owner := upstreamUserSession(ses); owner != nil {
			stmtID := owner.GetStmtId()
			return string(stmtID[:])
		}
	}
	stmtID := ses.GetStmtId()
	return string(stmtID[:])
}

func tempTableMutationKeys(ses FeSession) (string, string) {
	if ses == nil || ses.GetTxnHandler() == nil {
		return "", ""
	}
	txnHandler := ses.GetTxnHandler()
	txnKey := tempTableTxnKey(txnHandler.GetTxn())
	if txnKey == "" {
		return "", ""
	}
	return txnKey, tempTableStatementKey(ses, txnHandler.IsShareTxn())
}

func (ses *Session) GetMySQLParser() *mysql.MySQLParser {
	return &ses.mysqlParser
}

func (ses *Session) InitSystemVariables(ctx context.Context, bh BackgroundExec) (err error) {
	var sv *SystemVariables
	if sv, err = GSysVarsMgr.Get(ses.GetTenantInfo().TenantID, ses, ctx, bh); err != nil {
		return
	}
	return ses.initSystemVariablesFromGlobal(ctx, sv)
}

func (ses *Session) initSystemVariablesFromGlobal(ctx context.Context, sv *SystemVariables) (err error) {
	if sv == nil {
		return moerr.NewInternalError(ctx, "global system variables are not initialized")
	}
	sessionVars := sv.Clone()
	// Derive runtime state from the same snapshot that is exposed by @@session.
	initialAutocommit := sessionVars.Get("autocommit")
	if initialAutocommit == nil {
		initialAutocommit = gSysVarsDefs["autocommit"].Default
	}
	autocommit, err := valueIsBoolTrue(initialAutocommit)
	if err != nil {
		return err
	}
	if value := sessionVars.Get("time_zone"); value != nil {
		if _, ok := value.(string); !ok {
			return moerr.NewInternalErrorf(ctx, "invalid time_zone value %T", value)
		}
		if err = updateTimeZone(ctx, ses, sessionVars, "time_zone", value); err != nil {
			return err
		}
	}
	transactionIsolationValue := sessionVars.Get(transactionIsolationSystemVariable)
	if transactionIsolationValue == nil {
		transactionIsolationValue = gSysVarsDefs[transactionIsolationSystemVariable].Default
	}
	normalizedTransactionIsolation, transactionIsolation, err :=
		normalizeTxnIsolationSystemValue(ctx, ses.service, transactionIsolationValue)
	if err != nil {
		return err
	}
	sessionVars.Set(transactionIsolationSystemVariable, normalizedTransactionIsolation)
	maxErrorCount := process.WarningDiagnosticDefaultRetentionLimit
	if value := sessionVars.Get("max_error_count"); value != nil {
		if parsed, ok := sessionWarningRetentionLimit(value); ok {
			maxErrorCount = parsed
		}
	}

	ses.mu.Lock()
	ses.gSysVars = sv
	ses.sesSysVars = sessionVars
	if ses.errInfo != nil {
		ses.errInfo.setMaxCnt(maxErrorCount)
	}
	txnHandler := ses.txnHandler
	ses.mu.Unlock()
	atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, -1)
	ses.campaignEvidenceEnabled.Store(false)
	if v := sessionVars.Get("mo_sirius_campaign_evidence"); v != nil {
		if on, convErr := valueIsBoolTrue(v); convErr == nil {
			ses.campaignEvidenceEnabled.Store(on)
		}
	}

	// Initialize rewriteEnabled cache
	if v := sessionVars.Get("enable_remap_hint"); v != nil {
		if on, convErr := valueIsBoolTrue(v); convErr == nil {
			ses.rewriteEnabled.Store(on)
		}
	}
	if txnHandler != nil {
		txnHandler.initAutocommit(autocommit)
		txnHandler.setSessionTxnIsolation(transactionIsolation)
	}
	return
}

func (ses *Session) GetTxnHandler() *TxnHandler {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.txnHandler
}

func (ses *Session) GetTenantInfo() *TenantInfo {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.tenant
}

func (ses *Session) SendRows() int64 {
	return ses.sentRows.Load()
}

func (ses *Session) GetStmtInfo() *motrace.StatementInfo {
	return ses.tStmt
}

func (ses *Session) getNextProcessId() string {
	/*
		temporary method:
		routineId + sqlCount
	*/
	routineId := ses.GetResponser().GetU32(CONNID)
	// Optimize: use strconv instead of fmt.Sprintf
	var buf [24]byte
	b := strconv.AppendUint(buf[:0], uint64(routineId), 10)
	b = strconv.AppendUint(b, ses.GetSqlCount(), 10)
	return string(b)
}

// SetUserDefinedVar sets the user defined variable to the value in session
func (ses *Session) SetUserDefinedVar(name string, value interface{}, sql string) error {
	return ses.setUserDefinedVar(name, value, sql, false)
}

func (ses *Session) setUserDefinedVar(name string, value interface{}, sql string, isBin bool) error {
	return ses.setUserDefinedVarWithType(name, value, sql, isBin, inferUserDefinedVarType(value))
}

func (ses *Session) setUserDefinedVarWithType(name string, value interface{}, sql string, isBin bool, typ plan.Type) error {
	return ses.setUserDefinedVarWithTypeAndReplayability(name, value, sql, isBin, typ, false)
}

// setUserDefinedVarWithTypeAndReplayability stores a user variable. Its type
// is the only record of what the value is: a prepared parameter's conversion
// kind is derived from it (see plan.ParamValueKind), never stored beside it.
func (ses *Session) setUserDefinedVarWithTypeAndReplayability(
	name string,
	value interface{},
	sql string,
	isBin bool,
	typ plan.Type,
	replayable bool,
	runtimeDomains ...types.RuntimeStringDomain,
) error {
	key := strings.ToLower(name)
	ses.mu.Lock()
	variable, err := newUserDefinedVar(value, sql, isBin, typ, replayable, ses.userDefinedVars[key], runtimeDomains...)
	if err == nil {
		ses.userDefinedVars[key] = variable
	}
	ses.mu.Unlock()
	if err != nil {
		return err
	}
	// User-variable references are typed at bind time. A later assignment can
	// change that type, so cached plans containing @vars must be rebound.
	ses.cleanCache()
	return nil
}

// newUserDefinedVar computes the value and its complete assignment history
// without changing the session. Single and multi-assignment SET share it.
func newUserDefinedVar(
	value interface{},
	sql string,
	isBin bool,
	typ plan.Type,
	replayable bool,
	previous *UserDefinedVar,
	runtimeDomains ...types.RuntimeStringDomain,
) (*UserDefinedVar, error) {
	if typ.Id == 0 {
		typ = inferUserDefinedVarType(value)
	}
	if types.T(typ.Id).IsRune() {
		// A value read from a RuneX column is the text of the CHAR / VARCHAR
		// the column declares; the variable holds it as that type.
		declared := plan2.MakeTypeByPlan2Type(typ).DeclaredType()
		typ = plan2.MakePlan2Type(&declared)
	}
	runtimeDomain := types.RuntimeStringInherit
	if len(runtimeDomains) > 0 {
		runtimeDomain = runtimeDomains[0]
		if !runtimeDomain.Valid() {
			return nil, moerr.NewInvalidInputNoCtxf("invalid user-variable runtime string domain %d", runtimeDomain)
		}
	}
	if previous != nil && !previous.Replayable {
		replayable = false
	}
	regexpStringResult := userVariableRegexpStringResult(typ)
	if value == nil && types.T(typ.Id) == types.T_any {
		// MySQL retains result-category history for literal NULL, but that
		// history must not become the current SQL conversion/parameter type.
		regexpStringResult = true // First assignment starts as STRING_RESULT.
		if previous != nil {
			regexpStringResult = previous.RegexpStringResult || userVariableRegexpStringResult(previous.Type)
			if previous.Type.Id == 0 && previous.Value != nil {
				regexpStringResult = userVariableRegexpStringResult(inferUserDefinedVarType(previous.Value))
			}
		}
		// Final SET NULL replay on a fresh session loses non-string history.
		// Snapshot migration transports it independently and remains allowed.
		if !regexpStringResult {
			replayable = false
		}
	}
	return &UserDefinedVar{
		Value:               value,
		Sql:                 sql,
		IsBin:               isBin,
		Type:                typ,
		RegexpStringResult:  regexpStringResult,
		RuntimeStringDomain: runtimeDomain,
		Replayable:          replayable,
	}, nil
}

func (ses *Session) markMigrationSystemVarReplayable(name string, replayable bool) {
	name = canonicalSystemVariableName(name)
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.migrationSystemVarReplayable == nil {
		ses.migrationSystemVarReplayable = make(map[string]bool)
	}
	ses.migrationSystemVarReplayable[name] = replayable
}

func (ses *Session) getMigrationSystemVarReplayability(name string) (bool, bool) {
	name = canonicalSystemVariableName(name)
	ses.mu.Lock()
	defer ses.mu.Unlock()
	replayable, tracked := ses.migrationSystemVarReplayable[name]
	return replayable, tracked
}

func (ses *Session) restoreMigrationSystemVarReplayability(
	name string, replayable, tracked bool,
) {
	name = canonicalSystemVariableName(name)
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if !tracked {
		delete(ses.migrationSystemVarReplayable, name)
		return
	}
	if ses.migrationSystemVarReplayable == nil {
		ses.migrationSystemVarReplayable = make(map[string]bool)
	}
	ses.migrationSystemVarReplayable[name] = replayable
}

func (ses *Session) hasUnreplayableMigrationSystemVars() bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for _, replayable := range ses.migrationSystemVarReplayable {
		if !replayable {
			return true
		}
	}
	return false
}

// GetUserDefinedVar gets value of the user defined variable
func (ses *Session) GetUserDefinedVar(name string) (*UserDefinedVar, error) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	val, ok := ses.userDefinedVars[strings.ToLower(name)]
	if !ok {
		return nil, moerr.NewInternalErrorNoCtxf(errorUserVariableDoesNotExist(), name)
	}
	return val, nil
}

// AddTempTable adds the temporary table to the session
func (ses *Session) AddTempTable(dbName, alias, realName string) {
	txnKey, stmtKey := tempTableMutationKeys(ses)
	ses.addTempTableWithIdentity(dbName, alias, realName, false, txnKey, stmtKey)
}

func (ses *Session) addTempTable(dbName, alias, realName, txnKey, stmtKey string) {
	ses.addTempTableWithIdentity(dbName, alias, realName, false, txnKey, stmtKey)
}

// AddTempIndexTable records a hidden physical index table owned by a temporary
// table. It remains resolvable and participates in session cleanup, but the
// parent table's CLONE recreates it during connection migration.
func (ses *Session) AddTempIndexTable(dbName, alias, realName string) {
	txnKey, stmtKey := tempTableMutationKeys(ses)
	ses.addTempTableWithIdentity(dbName, alias, realName, true, txnKey, stmtKey)
}

func (ses *Session) addTempIndexTable(dbName, alias, realName, txnKey, stmtKey string) {
	ses.addTempTableWithIdentity(dbName, alias, realName, true, txnKey, stmtKey)
}

func (ses *Session) addTempTableWithIdentity(
	dbName, alias, realName string,
	internal bool,
	txnKey, stmtKey string,
) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	key := defines.TempTableAliasKey(dbName, alias)
	if ses.tempTableIdentities == nil {
		ses.tempTableIdentities = make(map[string]tempTableIdentity)
	}
	identity := tempTableIdentity{
		dbName: dbName, alias: alias, internal: internal,
	}
	if oldRealName, ok := ses.tempTables[key]; ok {
		if oldRealName == realName {
			if ses.tempTableIdentityLocked(key) != identity {
				ses.recordTempTableMutationLocked(txnKey, stmtKey, key)
				ses.tempTableIdentities[key] = identity
			}
			return
		}
		ses.recordTempTableMutationLocked(txnKey, stmtKey, key)
		delete(ses.tempTablesRev, oldRealName)
	} else {
		ses.recordTempTableMutationLocked(txnKey, stmtKey, key)
	}
	ses.tempTables[key] = realName
	ses.tempTablesRev[realName] = key
	ses.tempTableIdentities[key] = identity
	ses.tempTableVersion++
}

func (ses *Session) tempTableIdentityLocked(key string) tempTableIdentity {
	if identity, ok := ses.tempTableIdentities[key]; ok {
		return identity
	}
	dbName, alias, ok := strings.Cut(key, ".")
	if !ok {
		return tempTableIdentity{alias: key}
	}
	return tempTableIdentity{dbName: dbName, alias: alias}
}

func (ses *Session) snapshotTempTables() []*query.MigrateTempTable {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	keys := make([]string, 0, len(ses.tempTables))
	for key := range ses.tempTables {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]*query.MigrateTempTable, 0, len(keys))
	for _, key := range keys {
		identity := ses.tempTableIdentityLocked(key)
		if identity.internal {
			continue
		}
		result = append(result, &query.MigrateTempTable{
			Database:     identity.dbName,
			Alias:        identity.alias,
			PhysicalName: ses.tempTables[key],
		})
	}
	return result
}

// snapshotTempTablesForMigration applies the same wire-size limit used by the
// typed variable snapshots. The source must reject an oversized snapshot before
// proxy starts a handoff: the old session remains authoritative and no target
// clone can be left behind by a transfer that cannot complete in one attempt.
func (ses *Session) snapshotTempTablesForMigration(ctx context.Context) ([]*query.MigrateTempTable, error) {
	result := ses.snapshotTempTables()
	if len(result) > maxMigrateTempTableCount {
		return nil, moerr.NewInternalErrorf(ctx,
			"temporary tables exceed the connection migration size limit (table limit %d)",
			maxMigrateTempTableCount)
	}
	if (&query.MigrateConnToRequest{TempTables: result}).ProtoSize() > maxMigrateUserDefinedVarsSize {
		return nil, moerr.NewInternalError(ctx,
			"temporary tables exceed the connection migration size limit")
	}
	return result, nil
}

// GetTempTable gets the real name of the temporary table
func (ses *Session) GetTempTable(dbName, alias string) (string, bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	val, ok := ses.tempTables[defines.TempTableAliasKey(dbName, alias)]
	return val, ok
}

// GetTempTableVersion returns the version of the session's temporary-table
// name mapping.
func (ses *Session) GetTempTableVersion() uint64 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.tempTableVersion
}

func (ses *Session) getDDLVersion() uint64 {
	return ses.ddlVersion.Load()
}

func (ses *Session) advanceDDLVersion() {
	ses.ddlVersion.Add(1)
}

// RemoveTempTable removes the temporary table alias
func (ses *Session) RemoveTempTable(dbName, alias string) {
	txnKey, stmtKey := tempTableMutationKeys(ses)
	ses.removeTempTable(dbName, alias, txnKey, stmtKey)
}

// RemoveTempTablesByDatabase removes every temporary-table alias owned by a
// database that has been dropped. The mutation is journaled so a failed
// statement or rolled-back transaction restores the aliases with their
// original physical identities.
func (ses *Session) RemoveTempTablesByDatabase(dbName string) {
	txnKey, stmtKey := tempTableMutationKeys(ses)
	ses.removeTempTablesByDatabase(dbName, txnKey, stmtKey)
}

func (ses *Session) removeTempTablesByDatabase(dbName, txnKey, stmtKey string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	changed := false
	for key, realName := range ses.tempTables {
		identity, tracked := ses.tempTableIdentities[key]
		if tracked {
			if identity.dbName != dbName {
				continue
			}
		} else if !strings.HasPrefix(key, dbName+".") {
			continue
		}
		ses.recordTempTableMutationLocked(txnKey, stmtKey, key)
		delete(ses.tempTables, key)
		delete(ses.tempTablesRev, realName)
		delete(ses.tempTableIdentities, key)
		changed = true
	}
	if changed {
		ses.tempTableVersion++
	}
}

func (ses *Session) removeTempTable(dbName, alias, txnKey, stmtKey string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	key := defines.TempTableAliasKey(dbName, alias)
	if realName, ok := ses.tempTables[key]; ok {
		ses.recordTempTableMutationLocked(txnKey, stmtKey, key)
		delete(ses.tempTables, key)
		delete(ses.tempTablesRev, realName)
		delete(ses.tempTableIdentities, key)
		ses.tempTableVersion++
	}
}

// RemoveTempTableByRealName removes the temporary table alias by its real name
func (ses *Session) RemoveTempTableByRealName(realName string) {
	txnKey, stmtKey := tempTableMutationKeys(ses)
	ses.removeTempTableByRealName(realName, txnKey, stmtKey)
}

func (ses *Session) removeTempTableByRealName(realName, txnKey, stmtKey string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if alias, ok := ses.tempTablesRev[realName]; ok {
		ses.recordTempTableMutationLocked(txnKey, stmtKey, alias)
		delete(ses.tempTables, alias)
		delete(ses.tempTablesRev, realName)
		delete(ses.tempTableIdentities, alias)
		ses.tempTableVersion++
	}
}

func (ses *Session) recordTempTableMutationLocked(txnKey, stmtKey, alias string) {
	if txnKey == "" {
		return
	}
	if ses.tempTableTxnJournals == nil {
		ses.tempTableTxnJournals = make(map[string]*tempTableTxnJournal)
	}
	journal := ses.tempTableTxnJournals[txnKey]
	if journal == nil {
		journal = &tempTableTxnJournal{
			before:     make(map[string]tempTableAliasState),
			statements: make(map[string]map[string]tempTableAliasState),
		}
		ses.tempTableTxnJournals[txnKey] = journal
	}
	state := tempTableAliasState{}
	if realName, ok := ses.tempTables[alias]; ok {
		state = tempTableAliasState{
			realName: realName,
			identity: ses.tempTableIdentityLocked(alias),
			exists:   true,
		}
	}
	if _, ok := journal.before[alias]; !ok {
		journal.before[alias] = state
	}
	statement := journal.statements[stmtKey]
	if statement == nil {
		statement = make(map[string]tempTableAliasState)
		journal.statements[stmtKey] = statement
	}
	if _, ok := statement[alias]; !ok {
		statement[alias] = state
	}
}

func (ses *Session) commitTempTableStatement(txnKey, stmtKey string) {
	if txnKey == "" {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if journal := ses.tempTableTxnJournals[txnKey]; journal != nil {
		delete(journal.statements, stmtKey)
	}
}

func (ses *Session) rollbackTempTableStatement(txnKey, stmtKey string) {
	if txnKey == "" {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if journal := ses.tempTableTxnJournals[txnKey]; journal != nil {
		ses.restoreTempTableAliasesLocked(journal.statements[stmtKey])
		delete(journal.statements, stmtKey)
	}
}

func (ses *Session) commitTempTableTransaction(txnKey string) {
	if txnKey == "" {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	delete(ses.tempTableTxnJournals, txnKey)
}

func (ses *Session) rollbackTempTableTransaction(txnKey string) {
	if txnKey == "" {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if journal := ses.tempTableTxnJournals[txnKey]; journal != nil {
		ses.restoreTempTableAliasesLocked(journal.before)
		delete(ses.tempTableTxnJournals, txnKey)
	}
}

func (ses *Session) restoreTempTableAliasesLocked(before map[string]tempTableAliasState) {
	changed := false
	for alias, state := range before {
		current, exists := ses.tempTables[alias]
		currentIdentity := ses.tempTableIdentityLocked(alias)
		if exists == state.exists && (!exists ||
			(current == state.realName && currentIdentity == state.identity)) {
			continue
		}
		changed = true
		if exists {
			delete(ses.tempTablesRev, current)
		}
		delete(ses.tempTables, alias)
		delete(ses.tempTableIdentities, alias)
		if state.exists {
			if ses.tempTableIdentities == nil {
				ses.tempTableIdentities = make(map[string]tempTableIdentity)
			}
			ses.tempTables[alias] = state.realName
			ses.tempTablesRev[state.realName] = alias
			ses.tempTableIdentities[alias] = state.identity
		}
	}
	if changed {
		ses.tempTableVersion++
	}
}

func (ses *Session) SetPlan(plan *plan.Plan) {
	ses.p = plan
}

func (ses *Session) GetProc() *process.Process {
	return ses.proc
}

func (ses *Session) GetStatsCache() *plan2.StatsCache {
	ses.statsCacheMu.Lock()
	defer ses.statsCacheMu.Unlock()
	return ses.statsCache
}

func (ses *Session) optimizerStatsKey(tableID uint64) optimizerStatsTableKey {
	return optimizerStatsTableKey{
		accountID: ses.GetAccountId(),
		tableID:   tableID,
	}
}

type optimizerStatsCacheTag struct {
	key               optimizerStatsTableKey
	version           uint64
	tableDefVersion   uint32
	tableVersionBound bool
}

func (ses *Session) getStatsCacheWithVersion(key optimizerStatsTableKey) (*plan2.StatsCache, uint64) {
	return ses.getStatsCacheForTableDefVersion(key, nil)
}

func (ses *Session) getStatsCacheForTableDefVersion(
	key optimizerStatsTableKey,
	tableDefVersion *uint32,
) (*plan2.StatsCache, uint64) {
	ses.statsCacheMu.Lock()
	defer ses.statsCacheMu.Unlock()
	ses.initStatsCacheLocked()
	version := currentOptimizerStatsVersion(ses.GetService(), key)
	wrapper := ses.statsCache.Get(key.tableID)
	tag, tagged := ses.statsCacheVersions[key.tableID]
	if !wrapper.Exists() {
		delete(ses.statsCacheVersions, key.tableID)
	} else if !tagged && version == 0 {
		// Accept caches created before version tracking only in the initial
		// generation. Once any publication has happened, an untagged entry is
		// conservatively stale.
		ses.statsCacheVersions[key.tableID] = optimizerStatsCacheTag{key: key, version: version}
	} else if tag.key != key || tag.version != version ||
		(tag.tableVersionBound &&
			(tableDefVersion == nil || tag.tableDefVersion != *tableDefVersion)) ||
		(tableDefVersion != nil && !tag.tableVersionBound) {
		ses.statsCache.Delete(key.tableID)
		delete(ses.statsCacheVersions, key.tableID)
	}
	return ses.statsCache, version
}

func (ses *Session) cacheStatsIfCurrent(
	key optimizerStatsTableKey,
	version uint64,
	stats *pbstats.StatsInfo,
) bool {
	return ses.cacheStatsForTableDefVersionIfCurrent(key, version, nil, stats)
}

func (ses *Session) cacheStatsForTableDefVersionIfCurrent(
	key optimizerStatsTableKey,
	version uint64,
	tableDefVersion *uint32,
	stats *pbstats.StatsInfo,
) bool {
	ses.statsCacheMu.Lock()
	defer ses.statsCacheMu.Unlock()
	if currentOptimizerStatsVersion(ses.GetService(), key) != version {
		return false
	}
	ses.initStatsCacheLocked()
	if ses.statsCache.SetAndReportReset(key.tableID, stats) {
		clear(ses.statsCacheVersions)
	}
	tag := optimizerStatsCacheTag{key: key, version: version}
	if tableDefVersion != nil {
		tag.tableDefVersion = *tableDefVersion
		tag.tableVersionBound = true
	}
	ses.statsCacheVersions[key.tableID] = tag
	return true
}

func (ses *Session) cachePublishedStatsForTableDefVersion(
	key optimizerStatsTableKey,
	version uint64,
	tableDefVersion *uint32,
	stats *pbstats.StatsInfo,
) {
	ses.statsCacheMu.Lock()
	defer ses.statsCacheMu.Unlock()
	ses.initStatsCacheLocked()
	if ses.statsCache.SetAndReportReset(key.tableID, stats) {
		clear(ses.statsCacheVersions)
	}
	tag := optimizerStatsCacheTag{key: key, version: version}
	if tableDefVersion != nil {
		tag.tableDefVersion = *tableDefVersion
		tag.tableVersionBound = true
	}
	ses.statsCacheVersions[key.tableID] = tag
}

func (ses *Session) initStatsCacheLocked() {
	if ses.statsCache == nil {
		ses.statsCache = plan2.NewStatsCache()
	}
	if ses.statsCacheVersions == nil {
		ses.statsCacheVersions = make(map[uint64]optimizerStatsCacheTag)
	}
}

func (ses *Session) GetSessionStart() time.Time {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.startedAt
}

func (ses *Session) SetQueryEnd(t time.Time) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.queryEnd = t
}

func (ses *Session) GetQueryEnd() time.Time {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.queryEnd
}

func (ses *Session) SetQueryInProgress(b bool) {
	ses.queryInProgress.Store(b)
}

func (ses *Session) GetQueryInProgress() bool {
	return ses.queryInProgress.Load()
}

func (ses *Session) SetQueryInExecute(b bool) {
	ses.queryInExecute.Store(b)
}

func (ses *Session) GetQueryInExecute() bool {
	return ses.queryInExecute.Load()
}

func (ses *Session) setRoutineManager(rm *RoutineManager) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.rm = rm
}

func (ses *Session) getRoutineManager() *RoutineManager {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.rm
}

func (ses *Session) setRoutine(rt *Routine) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.rt = rt
}

func (ses *Session) getRoutine() *Routine {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.rt
}

func (ses *Session) SetSeqLastValue(proc *process.Process) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	*ses.seqLastValue = proc.GetSessionInfo().SeqLastValue[0]
	// Statement-success publication point (J2): a SETVAL/restart boundary
	// staged during this statement is made permanent exactly here, on the
	// single statement-success funnel, so a later same-statement failure
	// could never have cleared the obligation of the boundary it rewound.
	// A failed statement never reaches this funnel; the statement-rollback
	// path restores staged removals instead.
	ses.seqObligations.ApplyStaged()
}

func (ses *Session) DeleteSeqValues(proc *process.Process) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for _, k := range proc.GetSessionInfo().SeqDeleteKeys {
		delete(ses.seqCurValues, k)
	}
}

func (ses *Session) AddSeqValues(proc *process.Process) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for k, v := range proc.GetSessionInfo().SeqAddValues {
		ses.seqCurValues[k] = v
	}
}

func (ses *Session) GetSeqLastValue() string {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return *ses.seqLastValue
}

func (ses *Session) CopySeqToProc(proc *process.Process) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for k, v := range ses.seqCurValues {
		proc.GetSessionInfo().SeqCurValues[k] = v
	}
	proc.GetSessionInfo().SeqLastValue[0] = *ses.seqLastValue
	// Share the session-owned obligation store with the statement process.
	// Pointer fields are re-seeded per statement because the process is
	// rebuilt wholesale for each execution.
	proc.GetSessionInfo().SeqObligations = ses.seqObligations
}

// getSequenceObligationSet exposes the session-owned store to the terminal
// transaction hooks (pre-commit stamp, rollback cleanup).
func (ses *Session) getSequenceObligationSet() *process.SequenceObligationSet {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.seqObligations
}

// restoreStagedSequenceObligations returns staged boundary removals to
// enforcement after the statement that staged them failed and its workspace
// writes were rewound.
func (ses *Session) restoreStagedSequenceObligations() {
	if set := ses.getSequenceObligationSet(); set != nil {
		set.RestoreStaged()
	}
}

// clearSequenceObligations discards the transaction's issued-value records
// after a terminal rollback outcome.
func (ses *Session) clearSequenceObligations() {
	if set := ses.getSequenceObligationSet(); set != nil {
		set.Clear()
	}
}

func (ses *Session) InheritSequenceData(other *Session) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.seqCurValues = other.seqCurValues
	ses.seqLastValue = other.seqLastValue
}

func (ses *Session) GetSqlHelper() *SqlHelper {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.sqlHelper
}

func (ses *Session) CountPayload(length int) {
	if ses == nil {
		return
	}
	ses.payloadCounter += int64(length)
}

// CountFlushPackage records MySQL protocol packets whose bytes were fully
// accepted by the connection writer.
func (ses *Session) CountFlushPackage(delta int64) {
	if ses == nil {
		return
	}
	ses.packetCounter.Add(delta)
}

func (ses *Session) GetFlushPacketCnt() int64 {
	if ses == nil {
		return 0
	}
	return ses.packetCounter.Load()
}

func (ses *Session) ResetPacketCounter() {
	if ses == nil {
		return
	}
	ses.packetCounter.Store(0)
	ses.payloadCounter = 0
	ses.writeBytes = 0
}
func (ses *Session) CountOutputBytes(delta int) {
	if ses == nil {
		return
	}
	ses.writeBytes += delta
}
func (ses *Session) GetOutputBytes() int {
	return ses.writeBytes
}

// SetTStmt do set the Session.tStmt
// 1. init-set at RecordStatement, which means the statement is started.
// 2. reset nil, means the statement is finished.
//   - case 1: logStatementStringStatus()
//   - case 2: RecordParseErrorStatement()
func (ses *Session) SetTStmt(stmt *motrace.StatementInfo) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.tStmt = stmt
}

const saveQueryIdCnt = 10

func (ses *Session) pushQueryId(uuid string) {
	if len(ses.queryId) > saveQueryIdCnt {
		ses.queryId = ses.queryId[1:]
	}
	ses.queryId = append(ses.queryId, uuid)
}

func (ses *Session) getQueryId(internalSql bool) []string {
	if internalSql {
		cnt := len(ses.queryId)
		//the last one is cnt-1
		if cnt > 0 {
			return ses.queryId[:cnt-1]
		} else {
			return ses.queryId[:cnt]
		}
	}
	return ses.queryId
}

func (ses *Session) GetSqlModeNoAutoValueOnZero() (bool, bool) {
	if ses.proc != nil && ses.proc.Base != nil {
		if mode, ok := preparedSQLMode(ses.proc.GetTopContext()); ok {
			return parseNoAutoValueOnZero(mode)
		}
	}
	return ses.sessionSQLModeNoAutoValueOnZero()
}

func (ses *Session) sessionSQLModeNoAutoValueOnZero() (bool, bool) {
	v := atomic.LoadInt32(&ses.sqlModeNoAutoValueOnZero)
	if v == 1 {
		return true, true
	}
	if v == 0 {
		return false, true
	}
	if ses.sesSysVars == nil {
		return false, false
	}
	val, err := ses.GetSessionSysVar("sql_mode")
	if err != nil {
		return false, false
	}
	has, ok := parseNoAutoValueOnZero(val)
	if !ok {
		return false, false
	}
	if has {
		atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, 1)
	} else {
		atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, 0)
	}
	return has, true
}

func (ses *Session) updateSqlModeNoAutoValueOnZero(val interface{}) {
	has, ok := parseNoAutoValueOnZero(val)
	if !ok {
		atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, -1)
		return
	}
	if has {
		atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, 1)
	} else {
		atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, 0)
	}
}

func (ses *Session) sqlModeHasMatrixOneNative() bool {
	if ses == nil {
		return false
	}
	value, err := ses.GetSessionSysVar("sql_mode")
	if err != nil {
		return false
	}
	has, ok := sqlModeHasMatrixOneNativeValue(value)
	return ok && has
}

func (ses *Session) sqlModeHasOnlyFullGroupBy() bool {
	if ses == nil {
		return false
	}
	value, err := ses.GetSessionSysVar("sql_mode")
	if err != nil {
		return false
	}
	has, ok := sqlModeHasOnlyFullGroupByValue(value)
	return ok && has
}

func (ses *Session) sqlModeHasEnableBoolSumAvg() bool {
	if ses == nil {
		return false
	}
	value, err := ses.GetSessionSysVar("sql_mode")
	if err != nil {
		return false
	}
	has, ok := sqlModeHasEnableBoolSumAvgValue(value)
	return ok && has
}

func (ses *Session) sqlModeHasHighNotPrecedence() bool {
	if ses == nil {
		return false
	}
	value, err := ses.GetSessionSysVar("sql_mode")
	if err != nil {
		return false
	}
	has, ok := sqlModeHasHighNotPrecedenceValue(value)
	return ok && has
}

func (ses *Session) currentDivPrecisionIncrement() int64 {
	return int64(sessionDivPrecisionIncrement(ses))
}

func sessionDivPrecisionIncrement(ses FeSession) int32 {
	if ses == nil {
		return function.DefaultDivPrecisionIncrement
	}
	value, err := ses.GetSessionSysVar("div_precision_increment")
	if err != nil {
		return function.DefaultDivPrecisionIncrement
	}
	increment, ok := value.(int64)
	if !ok {
		return function.DefaultDivPrecisionIncrement
	}
	return int32(increment)
}

func (ses *Session) sqlModeParserFlags() mysql.SQLModeFlags {
	if ses == nil {
		return 0
	}
	value, err := ses.GetSessionSysVar("sql_mode")
	if err != nil {
		return 0
	}
	flags, ok := sqlModeParserFlagsValue(value)
	if !ok {
		return 0
	}
	return flags
}

func parseNoAutoValueOnZero(val interface{}) (bool, bool) {
	mode, ok := val.(string)
	if !ok {
		return false, false
	}
	return strings.Contains(strings.ToUpper(mode), "NO_AUTO_VALUE_ON_ZERO"), true
}

type errInfo struct {
	codes                  []uint16
	msgs                   []string
	levels                 []string
	maxCnt                 int
	totalWarnings          uint64
	totalErrors            uint64
	warningBytes           int
	warningChargeBytes     uint64
	warningBudget          *process.WarningDiagnosticBudget
	warningRetentionSealed bool
}

func isRetainedWarningLevel(level string) bool {
	return !strings.EqualFold(level, "Error")
}

func (e *errInfo) ensureWarningBudget() *process.WarningDiagnosticBudget {
	if e == nil {
		return nil
	}
	if e.warningBudget == nil {
		e.warningBudget = process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	}
	return e.warningBudget
}

func (e *errInfo) releaseWarningCharge() {
	if e == nil || e.warningBudget == nil || e.warningChargeBytes == 0 {
		return
	}
	e.warningBudget.Release(e.warningChargeBytes)
	e.warningChargeBytes = 0
}

func (e *errInfo) warningChargeAt(index int) uint64 {
	if e == nil || index < 0 || index >= len(e.msgs) {
		return 0
	}
	level := "Error"
	if index < len(e.levels) && e.levels[index] != "" {
		level = e.levels[index]
	}
	if !isRetainedWarningLevel(level) {
		return 0
	}
	return process.WarningDiagnosticRecordBytes(e.msgs[index])
}

func (e *errInfo) setWarningBudget(budget *process.WarningDiagnosticBudget) {
	if e == nil {
		return
	}
	if budget == nil {
		budget = process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	}
	if e.warningBudget == budget {
		return
	}
	e.releaseWarningCharge()
	e.warningBudget = budget
	e.warningBytes = 0
	e.warningChargeBytes = 0
	e.warningRetentionSealed = false
	if len(e.codes) == 0 {
		return
	}
	oldCodes, oldMessages, oldLevels := e.codes, e.msgs, e.levels
	e.codes = make([]uint16, 0, len(oldCodes))
	e.msgs = make([]string, 0, len(oldMessages))
	e.levels = make([]string, 0, len(oldLevels))
	for i := range oldCodes {
		level := "Error"
		if i < len(oldLevels) && oldLevels[i] != "" {
			level = oldLevels[i]
		}
		message := ""
		if i < len(oldMessages) {
			message = oldMessages[i]
		}
		if isRetainedWarningLevel(level) {
			if e.warningRetentionSealed {
				continue
			}
			charge := process.WarningDiagnosticRecordBytes(message)
			if !budget.Reserve(charge) {
				e.warningRetentionSealed = true
				continue
			}
			e.warningBytes += len(message)
			e.warningChargeBytes += charge
		}
		e.codes = append(e.codes, oldCodes[i])
		e.msgs = append(e.msgs, message)
		e.levels = append(e.levels, level)
	}
	clear(oldCodes)
	clear(oldMessages)
	clear(oldLevels)
}

func sessionWarningRetentionLimit(value interface{}) (int, bool) {
	var limit int64
	switch v := value.(type) {
	case int64:
		limit = v
	case int:
		limit = int64(v)
	case uint64:
		if v > uint64(^uint16(0)) {
			return 0, false
		}
		limit = int64(v)
	case uint32:
		limit = int64(v)
	case int32:
		limit = int64(v)
	default:
		return 0, false
	}
	if limit < 0 || limit > int64(^uint16(0)) {
		return 0, false
	}
	return int(limit), true
}

func (e *errInfo) setMaxCnt(limit int) {
	if e == nil {
		return
	}
	if limit < 0 {
		limit = 0
	} else if limit > int(^uint16(0)) {
		limit = int(^uint16(0))
	}
	e.maxCnt = limit
	if len(e.codes) > limit {
		for i := limit; i < len(e.codes); i++ {
			if charge := e.warningChargeAt(i); charge != 0 && e.warningBudget != nil {
				e.warningBudget.Release(charge)
			}
		}
		clear(e.codes[limit:])
		clear(e.msgs[limit:])
		clear(e.levels[limit:])
		e.codes = e.codes[:limit]
		e.msgs = e.msgs[:limit]
		e.levels = e.levels[:limit]
		e.warningBytes = 0
		e.warningChargeBytes = 0
		for i, message := range e.msgs {
			if i < len(e.levels) && !isRetainedWarningLevel(e.levels[i]) {
				continue
			}
			e.warningBytes += len(message)
			if e.warningBudget != nil {
				e.warningChargeBytes += process.WarningDiagnosticRecordBytes(message)
			}
		}
	}
	if limit == 0 {
		e.releaseWarningCharge()
		e.codes = nil
		e.msgs = nil
		e.levels = nil
		e.warningBytes = 0
		e.warningChargeBytes = 0
		return
	}
	// Do not retain a large backing array after a substantial capacity
	// reduction. Small changes keep the existing storage to avoid churn.
	if cap(e.codes) > limit*2 || cap(e.msgs) > limit*2 || cap(e.levels) > limit*2 {
		// Use exact-length allocations: append(nil, ...) may round a one-element
		// copy up to a larger capacity, defeating the backing-array bound.
		codes := make([]uint16, len(e.codes))
		msgs := make([]string, len(e.msgs))
		levels := make([]string, len(e.levels))
		copy(codes, e.codes)
		copy(msgs, e.msgs)
		copy(levels, e.levels)
		e.codes, e.msgs, e.levels = codes, msgs, levels
	}
}

func (e *errInfo) push(code uint16, msg string) {
	e.pushWithLevel(code, msg, "Error")
}

func (e *errInfo) pushWithLevel(code uint16, msg, level string) {
	if strings.EqualFold(level, "Error") {
		e.addErrorCount(1)
	} else {
		e.addWarningCount(1)
	}
	e.pushStored(code, msg, level)
}

func (e *errInfo) pushStored(code uint16, msg, level string) {
	e.pushStoredWithReplacement(code, msg, level, nil)
}

func (e *errInfo) pushStoredWithReplacement(
	code uint16,
	msg string,
	level string,
	replacement *uint64,
) {
	if e.maxCnt <= 0 || len(e.codes) >= e.maxCnt {
		return
	}
	if !strings.EqualFold(level, "Error") {
		if e.warningRetentionSealed {
			return
		}
		budget := e.ensureWarningBudget()
		candidateBytes := len(msg)
		if candidateBytes > process.WarningDiagnosticMaxMessageBytes {
			candidateBytes = process.WarningDiagnosticMaxMessageBytes
		}
		used := budget.Used()
		available := uint64(0)
		if limit := budget.Limit(); used <= limit {
			available = limit - used
		}
		if replacement != nil && *replacement > 0 && *replacement <= used {
			// The replacement charge is already included in Used(). It will be
			// atomically exchanged by Reconcile below, so make that capacity
			// visible to the admission check first.
			available += *replacement
		}
		if uint64(candidateBytes)+process.WarningDiagnosticRecordOverhead > available {
			e.warningRetentionSealed = true
			return
		}
		msg = process.BoundWarningMessage(msg, process.WarningDiagnosticMaxMessageBytes)
		charge := process.WarningDiagnosticRecordBytes(msg)
		reserved := false
		if replacement != nil && *replacement != 0 {
			var consumed bool
			reserved, consumed = budget.Reconcile(*replacement, charge)
			if consumed {
				*replacement = 0
			}
		} else {
			reserved = budget.Reserve(charge)
		}
		if !reserved {
			e.warningRetentionSealed = true
			return
		}
		e.warningChargeBytes += charge
	} else {
		// Error responses carry their full text through ERR packets. Keep the
		// existing SHOW ERRORS payload semantics while sharing the same record
		// capacity with warnings and notes.
		msg = strings.Clone(msg)
	}
	e.codes = append(e.codes, code)
	e.msgs = append(e.msgs, msg)
	e.levels = append(e.levels, level)
	if !strings.EqualFold(level, "Error") {
		e.warningBytes += len(msg)
	}
}

func (e *errInfo) addWarningCount(delta uint64) {
	e.totalWarnings = saturatingAddUint64(e.totalWarnings, delta)
}

func (e *errInfo) addErrorCount(delta uint64) {
	e.totalErrors = saturatingAddUint64(e.totalErrors, delta)
}

func saturatingAddUint64(value, delta uint64) uint64 {
	if ^uint64(0)-value < delta {
		return ^uint64(0)
	}
	return value + delta
}

func (e *errInfo) appendWarningCount(total uint64) {
	e.addWarningCount(total)
}

func (e *errInfo) appendWarningBatch(total uint64, codes []uint16, msgs []string) {
	e.addWarningCount(total)
	limit := len(codes)
	if len(msgs) < limit {
		limit = len(msgs)
	}
	if uint64(limit) > total {
		limit = int(total)
	}
	for i := 0; i < limit; i++ {
		e.pushStored(codes[i], msgs[i], "Warning")
	}
}

func (e *errInfo) appendWarningBatchOwned(
	total uint64,
	codes []uint16,
	msgs []string,
	source *process.WarningDiagnosticBudget,
	chargedBytes uint64,
) bool {
	if e == nil {
		return false
	}
	e.addWarningCount(total)
	budget := e.ensureWarningBudget()
	sameBudget := source != nil && source == budget
	undercharged := false
	if sameBudget {
		accounted := uint64(0)
		for _, msg := range msgs {
			if len(msg) > process.WarningDiagnosticMaxMessageBytes {
				// Production producers pass bounded strings. A malformed
				// caller falls back to the copying path so the destination
				// still owns a bounded charge before the source is released.
				sameBudget = false
				break
			}
			accounted += process.WarningDiagnosticRecordBytes(msg)
		}
		if sameBudget && chargedBytes < accounted {
			// Reconcile the source charge atomically with the first retained
			// payload so another producer cannot consume the freed capacity.
			undercharged = true
			sameBudget = false
		}
	}
	if undercharged {
		replacement := chargedBytes
		limit := len(codes)
		if len(msgs) < limit {
			limit = len(msgs)
		}
		if uint64(limit) > total {
			limit = int(total)
		}
		for i := 0; i < limit; i++ {
			e.pushStoredWithReplacement(codes[i], msgs[i], "Warning", &replacement)
		}
		if replacement != 0 {
			_, consumed := budget.Reconcile(replacement, 0)
			if consumed {
				replacement = 0
			}
		}
		return replacement == 0
	}
	if !sameBudget {
		limit := len(codes)
		if len(msgs) < limit {
			limit = len(msgs)
		}
		if uint64(limit) > total {
			limit = int(total)
		}
		for i := 0; i < limit; i++ {
			e.pushStored(codes[i], msgs[i], "Warning")
		}
		return false
	}
	limit := len(codes)
	if len(msgs) < limit {
		limit = len(msgs)
	}
	if uint64(limit) > total {
		limit = int(total)
	}
	for i := 0; i < len(msgs); i++ {
		charge := process.WarningDiagnosticRecordBytes(msgs[i])
		if i >= limit || e.maxCnt <= 0 || len(e.codes) >= e.maxCnt || e.warningRetentionSealed {
			source.Release(charge)
			continue
		}
		e.codes = append(e.codes, codes[i])
		e.msgs = append(e.msgs, msgs[i])
		e.levels = append(e.levels, "Warning")
		e.warningBytes += len(msgs[i])
		e.warningChargeBytes += charge
	}
	accounted := uint64(0)
	for _, message := range msgs {
		accounted += process.WarningDiagnosticRecordBytes(message)
	}
	if chargedBytes > accounted {
		source.Release(chargedBytes - accounted)
	}
	return true
}

func (e *errInfo) reset() {
	e.releaseWarningCharge()
	clear(e.codes)
	clear(e.msgs)
	clear(e.levels)
	e.codes = e.codes[:0]
	e.msgs = e.msgs[:0]
	e.levels = e.levels[:0]
	e.totalWarnings = 0
	e.totalErrors = 0
	e.warningBytes = 0
	e.warningChargeBytes = 0
	e.warningRetentionSealed = false
}

func (e *errInfo) snapshot() errInfo {
	return errInfo{
		codes:         append([]uint16(nil), e.codes...),
		msgs:          append([]string(nil), e.msgs...),
		levels:        append([]string(nil), e.levels...),
		maxCnt:        e.maxCnt,
		totalWarnings: e.totalWarnings,
		totalErrors:   e.totalErrors,
		warningBytes:  e.warningBytes,
	}
}

func (e errInfo) length() int {
	return len(e.codes)
}

// diagnosticCounts returns the SQL-visible totals. Retained records are only
// a bounded view for SHOW WARNINGS/ERRORS and must not be used as the count
// source. The record fallback keeps hand-built test snapshots and any
// pre-counter state well-defined.
func (e errInfo) diagnosticCounts() (warningCount, errorCount uint64) {
	warningCount = e.totalWarnings
	errorCount = e.totalErrors
	if warningCount != 0 || errorCount != 0 {
		return saturatingAddUint64(warningCount, errorCount), errorCount
	}

	for i := range e.codes {
		level := "Error"
		if i < len(e.levels) && e.levels[i] != "" {
			level = e.levels[i]
		}
		if strings.EqualFold(level, "Error") {
			errorCount = saturatingAddUint64(errorCount, 1)
		} else {
			warningCount = saturatingAddUint64(warningCount, 1)
		}
	}
	return saturatingAddUint64(warningCount, errorCount), errorCount
}

func (e errInfo) warningCount() uint16 {
	if e.totalWarnings > 0 {
		if e.totalWarnings >= uint64(^uint16(0)) {
			return ^uint16(0)
		}
		return uint16(e.totalWarnings)
	}
	count := 0
	for i := range e.codes {
		level := "Error"
		if i < len(e.levels) && e.levels[i] != "" {
			level = e.levels[i]
		}
		if !strings.EqualFold(level, "Error") {
			count++
			if count >= int(^uint16(0)) {
				return ^uint16(0)
			}
		}
	}
	return uint16(count)
}

func NewSession(
	connCtx context.Context,
	service string,
	proto MysqlRrWr,
	mp *mpool.MPool,
) *Session {
	//if the sharedTxnHandler exists,we use its txnCtx and txnOperator in this session.
	//Currently, we only use the sharedTxnHandler in the background session.
	var txnOp TxnOperator
	var err error
	txnHandler := InitTxnHandler(service, getPu(service).StorageEngine, connCtx, txnOp)
	ses := &Session{
		feSessionImpl: feSessionImpl{
			pool:       mp,
			txnHandler: txnHandler,
			//TODO:fix database name after the catalog is ready
			txnCompileCtx:  InitTxnCompilerContext(proto.GetStr(DBNAME)),
			outputCallback: getDataFromPipeline,
			timeZone:       time.Local,
			respr:          NewMysqlResp(proto),
			service:        service,
		},
		errInfo: &errInfo{
			maxCnt: MoDefaultErrorCount,
		},
		cache:     &privilegeCache{},
		blockIdx:  0,
		planCache: newPlanCache(100),
		startedAt: time.Now(),
		connType:  ConnTypeUnset,

		timestampMap:       map[TS]time.Time{},
		statsCache:         plan2.NewStatsCache(),
		statsCacheVersions: make(map[uint64]optimizerStatsCacheTag),
	}
	atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, -1)

	ses.userDefinedVars = make(map[string]*UserDefinedVar)
	ses.migrationSystemVarReplayable = make(map[string]bool)
	ses.tempTables = make(map[string]string)
	ses.tempTablesRev = make(map[string]string)
	ses.tempTableIdentities = make(map[string]tempTableIdentity)
	ses.prepareStmts = make(map[string]*PrepareStmt)
	// For seq init values.
	ses.seqCurValues = make(map[uint64]string)
	ses.seqLastValue = new(string)
	// The obligation store outlives single statements: it is bounded by the
	// owning transaction and cleaned at every terminal transaction outcome.
	ses.seqObligations = process.NewSequenceObligationSet()

	ses.sqlHelper = &SqlHelper{ses: ses}
	u, _ := util.FastUuid()
	ses.uuid = uuid.UUID(u)
	pu := getPu(service)
	if ses.pool == nil {
		// If no mp, we create one for session.  Use GuestMmuLimitation as cap.
		// fixed pool size can be another param, or should be computed from cap,
		// but here, too lazy, just use Mid.
		//
		// XXX MPOOL
		// We don't have a way to close a session, so the only sane way of creating
		// a mpool is to use NoFixed
		ses.pool, err = mpool.NewMPool("pipeline-"+ses.GetUUIDString(), mpool.ClampToGlobalCap(pu.SV.GuestMmuLimitation), mpool.NoFixed)
		if err != nil {
			panic(err)
		}
	}
	ses.proc = process.NewTopProcess(
		context.TODO(),
		ses.pool,
		pu.TxnClient,
		nil,
		pu.FileService,
		pu.LockService,
		pu.QueryClient,
		pu.HAKeeperClient,
		pu.UdfService,
		getAicm(service),
		getPu(ses.GetService()).GetTaskService())

	ses.proc.Base.Lim.Size = pu.SV.ProcessLimitationSize
	ses.proc.Base.Lim.SpillSize = pu.SV.ProcessLimitationSpillSize
	ses.proc.Base.Lim.BatchRows = pu.SV.ProcessLimitationBatchRows
	ses.proc.Base.Lim.MaxMsgSize = pu.SV.MaxMessageSize
	ses.proc.Base.Lim.PartitionRows = pu.SV.ProcessLimitationPartitionRows

	ses.proc.SetStmtProfile(&ses.stmtProfile)
	ses.proc.Session = ses
	setRowCount(ses, ses.proc, -1)
	// ses.proc.SetResolveVariableFunc(ses.txnCompileCtx.ResolveVariable)

	runtime.SetFinalizer(ses, func(ss *Session) {
		ss.Close()
	})
	return ses
}

// ReserveConnAndClose closes the session with the connection is reserved.
func (ses *Session) ReserveConnAndClose() {
	rm := ses.getRoutineManager()
	rm.sessionManager.RemoveSession(ses)
	ses.ReserveConn()
	ses.Close()
}

type sessionTempTable struct {
	retired  bool
	aliasKey string
	dbName   string
	realName string
	identity tempTableIdentity
}

func (ses *Session) takeTempTables() ([]sessionTempTable, *TenantInfo) {
	ses.mu.Lock()
	tempTables := make([]sessionTempTable, 0, len(ses.tempTables))
	for key, realName := range ses.tempTables {
		identity := ses.tempTableIdentityLocked(key)
		tempTables = append(tempTables, sessionTempTable{
			aliasKey: key,
			dbName:   identity.dbName,
			realName: realName,
			identity: identity,
		})
	}
	for _, tbl := range ses.retiredTempTables {
		tempTables = append(tempTables, tbl)
	}
	ses.retiredTempTables = nil
	ses.tempTables = nil
	ses.tempTablesRev = nil
	ses.tempTableIdentities = nil
	ses.tempTableTxnJournals = nil
	tenant := ses.tenant
	ses.mu.Unlock()
	if tenant != nil {
		tenant = tenant.Copy()
		if a := ses.executionAccount.Load(); a != nil {
			tenant.TenantID, tenant.Tenant = a.id, a.name
		}
	}
	return tempTables, tenant
}

func tempTableSQLExecutor(ctx context.Context, service string) (executor.SQLExecutor, error) {
	serviceRuntime := moruntime.ServiceRuntime(service)
	if serviceRuntime == nil {
		return nil, moerr.NewInternalError(ctx, "failed to clean temporary tables: service runtime is not ready")
	}
	v, ok := serviceRuntime.GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		return nil, moerr.NewInternalError(ctx, "failed to clean temporary tables: internal SQL executor is not ready")
	}
	exec, ok := v.(executor.SQLExecutor)
	if !ok {
		return nil, moerr.NewInternalError(ctx, "failed to clean temporary tables: invalid internal SQL executor")
	}
	return exec, nil
}

func dropPhysicalTempTable(
	ctx context.Context, exec executor.SQLExecutor, opts executor.Options, db, name string,
) error {
	// Physical DROP takes the lineage lifecycle lock. Cleanup runs outside
	// the user transaction and must release any sequence dependencies even
	// when the CN defaults to optimistic transactions.
	opts = opts.WithTxnMode(txn.TxnMode_Pessimistic).WithTxnIsolation(txn.TxnIsolation_RC)
	// These are stored catalog names. Preserve their spelling during parsing.
	lowerCaseTableNames := int64(0)
	res, err := exec.Exec(ctx, "DROP TABLE IF EXISTS "+sqlquote.QualifiedIdent(db, name),
		opts.WithLowerCaseTableNames(&lowerCaseTableNames))
	if err != nil {
		return err
	}
	res.Close()
	return nil
}

func dropSessionTempTables(
	ctx context.Context,
	service string,
	timeZone *time.Location,
	tenant *TenantInfo,
	tempTables []sessionTempTable,
) error {
	if len(tempTables) == 0 {
		return nil
	}
	exec, err := tempTableSQLExecutor(ctx, service)
	if err != nil {
		return err
	}
	opts := executor.Options{}.WithTimeZone(timeZone)
	if tenant != nil {
		opts = opts.WithAccountID(tenant.GetTenantID()).WithStatementOption(
			executor.StatementOption{}.
				WithAccountID(tenant.GetTenantID()).
				WithUserID(tenant.GetUserID()).
				WithRoleID(tenant.GetDefaultRoleID()),
		)
	}
	ctx = defines.AttachTemporaryTableAccess(ctx)
	var cleanupErr error
	for _, tbl := range tempTables {
		// Hidden indexes are destroyed by their root's DROP. Independently
		// dropping one first (or after a failed root DROP) corrupts the root's
		// remaining index metadata and prevents a later cleanup retry.
		if tbl.identity.internal {
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(cleanupErr, err)
		}
		if err := dropPhysicalTempTable(ctx, exec, opts, tbl.dbName, tbl.realName); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	return cleanupErr
}

// resetTempTables synchronously removes every physical temporary table before
// a replacement session generation is published. Session.Close may clean up
// asynchronously because a disconnected client has no generation to reuse.
func (ses *Session) resetTempTables(ctx context.Context) error {
	tempTables, tenant := ses.takeTempTables()
	if err := dropSessionTempTables(ctx, ses.GetService(), ses.GetTimeZone(), tenant, tempTables); err != nil {
		// Preserve a retryable owner on failure. DROP IF EXISTS makes entries that
		// were already removed safe to execute again on the next reset attempt.
		ses.mu.Lock()
		ses.tempTables = make(map[string]string, len(tempTables))
		ses.tempTablesRev = make(map[string]string, len(tempTables))
		ses.tempTableIdentities = make(map[string]tempTableIdentity, len(tempTables))
		for _, tbl := range tempTables {
			if tbl.retired {
				if ses.retiredTempTables == nil {
					ses.retiredTempTables = make(map[string]sessionTempTable)
				}
				ses.retiredTempTables[tbl.realName] = tbl
				continue
			}
			ses.tempTables[tbl.aliasKey] = tbl.realName
			ses.tempTablesRev[tbl.realName] = tbl.aliasKey
			ses.tempTableIdentities[tbl.aliasKey] = tbl.identity
		}
		ses.mu.Unlock()
		return err
	}
	return nil
}

func (ses *Session) Close() {
	// The disconnect path has no next borrower, so temporary-table cleanup can
	// be asynchronous. Reset uses resetTempTables before it reaches Close.
	tempTables, tenantInfo := ses.takeTempTables()
	if len(tempTables) > 0 {
		service := ses.GetService()
		timeZone := ses.GetTimeZone()
		// Disconnect cleanup outlives the connection, but must finish before
		// the CN tears down the SQL executor and its transaction dependencies.
		rm := ses.getRoutineManager()
		parent := context.Background()
		if rm != nil && rm.tempTableCleanupCtx != nil {
			parent = rm.tempTableCleanupCtx
		}
		ctx, cancel := context.WithTimeout(parent, time.Minute)
		cleanup := func() {
			defer cancel()
			err, _ := ExecuteFuncWithRecover(func() error {
				return dropSessionTempTables(ctx, service, timeZone, tenantInfo, tempTables)
			})
			if err != nil {
				logutil.Errorf("failed to clean temporary tables: %v", err)
			}
		}
		if rm != nil {
			rm.tempTableCleanupWG.Go(cleanup)
		} else {
			go cleanup()
		}
	}

	if ses.proc != nil {
		if ses.userLevelLocksMigrated {
			function.DiscardMigratedUserLevelLocks(ses.proc)
		} else {
			function.ReleaseUserLevelLocksOnSessionClose(ses.proc)
		}
	}

	// Close any esql_tvf / sql_tvf foreign-data connections opened by this
	// session so their sockets and driver pools do not outlive it.
	ses.closeForeignConns()
	// a session closing mid-statement must not advance the kafka chain
	ses.FinalizeKafkaProgress(false)

	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.feSessionImpl.Close()
	ses.feSessionImpl.Clear()
	ses.feSessionImpl.setResponser(nil)
	ses.mrs = nil
	ses.data = nil
	ses.ep = nil
	if ses.txnHandler != nil {
		ses.txnHandler.Close()
	}
	if ses.txnCompileCtx != nil {
		ses.txnCompileCtx.execCtx = nil
		ses.txnCompileCtx = nil
	}
	ses.sql = ""
	ses.userDefinedVars = nil
	ses.gSysVars = nil
	for _, stmt := range ses.prepareStmts {
		stmt.Close()
	}
	ses.prepareStmts = nil
	ses.preparedCursorBytes.Store(0)
	ses.preparedCursorLimit.Store(0)
	ses.allResultSet = nil
	ses.tenant = nil
	ses.priv = nil
	if ses.errInfo != nil {
		ses.errInfo.reset()
	}
	ses.errInfo = nil
	ses.cache = nil
	ses.debugStr = ""
	ses.tStmt = nil
	ses.ast = nil
	ses.rs = nil
	ses.queryId = nil
	ses.p = nil
	ses.releasePlanCache()
	ses.planCache = nil
	ses.seqCurValues = nil
	ses.seqLastValue = nil
	ses.seqObligations = nil
	if ses.sqlHelper != nil {
		ses.sqlHelper.ses = nil
		ses.sqlHelper = nil
	}
	ses.ClearStmtProfile()

	ses.proc.Free()
	ses.proc = nil

	for _, bat := range ses.resultBatches {
		bat.Clean(ses.pool)
	}

	//  The mpool cleanup must be placed at the end,
	// and you must wait for all resources to be cleaned up before you can delete the mpool
	pool := ses.GetMemPool()
	mpool.DeleteMPool(pool)
	ses.SetMemPool(nil)

	ses.timestampMap = nil
	ses.upstream = nil
	ses.rm = nil
	ses.rt = nil
}

func (ses *Session) Clear() {
	ses.feSessionImpl.Clear()
}

func (ses *Session) GetIncBlockIdx() int {
	ses.blockIdx++
	return ses.blockBase + ses.blockIdx
}

func (ses *Session) ResetBlockIdx() {
	ses.blockIdx = 0
	ses.blockBase = 0
}

// retireBlockIdx starts a new attempt of the statement after the blocks of the
// current one, so the next attempt writes its blocks under new names.
func (ses *Session) retireBlockIdx() {
	ses.blockBase += ses.blockIdx
	ses.blockIdx = 0
}

func (ses *Session) IsBackgroundSession() bool {
	return false
}

func (ses *Session) cachePlan(sql string, stmts []tree.Statement, plans []*plan.Plan, versions ...int64) {
	ses.cachePlanWithSnapshotsAndStatsVersions(
		sql, stmts, plans, make([]timestamp.Timestamp, len(plans)),
		make([]planStatsDependencies, len(plans)), versions...)
}

func (ses *Session) cachePlanWithStatsVersions(
	sql string,
	stmts []tree.Statement,
	plans []*plan.Plan,
	statsVersions map[optimizerStatsTableKey]uint64,
	versions ...int64,
) {
	ses.cachePlanWithSnapshotsAndStatsVersions(
		sql, stmts, plans, make([]timestamp.Timestamp, len(plans)),
		planStatsVersionsFromAggregate(len(plans), statsVersions), versions...)
}

func (ses *Session) cachePlanWithSnapshots(
	sql string,
	stmts []tree.Statement,
	plans []*plan.Plan,
	planSnapshotTS []timestamp.Timestamp,
	versions ...int64,
) {
	ses.cachePlanWithSnapshotsAndStatsVersions(
		sql, stmts, plans, planSnapshotTS,
		make([]planStatsDependencies, len(plans)), versions...)
}

func (ses *Session) cachePlanWithSnapshotsAndStatsVersions(
	sql string,
	stmts []tree.Statement,
	plans []*plan.Plan,
	planSnapshotTS []timestamp.Timestamp,
	planStatsVersions []planStatsDependencies,
	versions ...int64,
) {
	if len(sql) == 0 {
		return
	}
	statsVersions, versionsConsistent := aggregatePlanStatsVersions(planStatsVersions)
	if !versionsConsistent || !optimizerStatsVersionsCurrent(ses.GetService(), statsVersions) {
		// The plan crossed a statistics publication boundary while compiling.
		// It may execute, but must not enter the cache with stale dependencies.
		freeStmts(stmts)
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache == nil {
		freeStmts(stmts)
		return
	}
	protocolVersion := currentProtocolVersion(ses.proc)
	if len(versions) > 0 {
		protocolVersion = versions[0]
	}
	ses.planCache.cacheWithPlanSnapshotsAndStatsVersions(
		sql, stmts, plans, planSnapshotTS, planStatsVersions, protocolVersion)
}

func (ses *Session) getCachedPlan(sql string) *cachedPlan {
	if len(sql) == 0 {
		return nil
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache == nil {
		return nil
	}
	cached := ses.planCache.get(sql)
	if cached != nil && (cached.protocolVersion != currentProtocolVersion(ses.proc) ||
		!optimizerStatsVersionsCurrent(ses.GetService(), cached.statsVersions)) {
		ses.planCache.remove(sql)
		return nil
	}
	return cached
}

func (ses *Session) isCached(sql string) bool {
	if len(sql) == 0 {
		return false
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache == nil {
		return false
	}
	if !ses.planCache.isCached(sql) {
		return false
	}
	cached := ses.planCache.cachePool[sql].Value.(*cachedPlan)
	if cached.protocolVersion != currentProtocolVersion(ses.proc) ||
		!optimizerStatsVersionsCurrent(ses.GetService(), cached.statsVersions) {
		// isCached is also queried while wrappers still borrow the cached AST at
		// the end of execution. Report staleness without releasing that owner;
		// the next getCachedPlan lookup removes it after all borrowers are gone.
		return false
	}
	return true
}

// retireCachedPlan prevents reuse without releasing ASTs still borrowed by the
// executing request. Insertion or the next lookup owns the eventual release.
func (ses *Session) retireCachedPlan(sql string) {
	if sql == "" {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if pc := ses.planCache; pc != nil {
		if elem := pc.cachePool[sql]; elem != nil {
			elem.Value.(*cachedPlan).invalid = true
		}
	}
}

func (ses *Session) removeCachedPlan(sql string) {
	if len(sql) == 0 {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache != nil {
		ses.planCache.remove(sql)
	}
}

func (ses *Session) updateCachedPlanGeneration(
	sql string,
	index int,
	expectedPlan *plan.Plan,
	newPlan *plan.Plan,
	planSnapshotTS timestamp.Timestamp,
	dependencies planStatsDependencies,
) bool {
	if len(sql) == 0 {
		return false
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache == nil {
		return false
	}
	return ses.planCache.updatePlanGeneration(
		sql, index, expectedPlan, newPlan, planSnapshotTS, dependencies)
}

func (ses *Session) invalidateCachedPlanGeneration(
	sql string,
	index int,
	expectedPlan *plan.Plan,
) {
	if len(sql) == 0 {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache != nil {
		ses.planCache.invalidatePlanGeneration(sql, index, expectedPlan)
	}
}

func (ses *Session) cleanCache() {
	ses.invalidateCachedPlans(false)
}

// EXECUTE owns replacement and cleanup; invalidation preserves prepared
// handles, parameters and buffers until their existing rebuild path runs.
func (ses *Session) invalidateCachedPlans(prepared bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache != nil {
		ses.planCache.clean()
	}
	if prepared {
		for _, statement := range ses.prepareStmts {
			statement.needsRebuild = true
		}
	}
}

func (ses *Session) invalidateForeignKeyDeletePlans() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache != nil {
		ses.planCache.invalidateForeignKeyDeletePlans()
	}
	for _, stmt := range ses.prepareStmts {
		if deletePlanDependsOnForeignKeyChecks(stmt.PreparePlan.GetDcl().GetPrepare().GetPlan()) {
			stmt.needsRebuild = true
		}
	}
}

// A parameter-specialized TP pipeline is compiled for its first EXECUTE
// before the frontend promotes it to a reusable Compile. Its output limit is
// therefore static. Expire only that cache key; the next EXECUTE replaces the
// pipeline through its normal owner, without closing the prepared handle.
func (ses *Session) invalidateStaticSelectLimitSpecializations() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for _, stmt := range ses.prepareStmts {
		if stmt.runtime.compile != nil && stmt.runtime.plan.GetQuery().GetApplySqlSelectLimit() {
			stmt.runtime.key = ""
		}
	}
}

// markPreparedPlansForRollupAlgorithmChange marks prepared plan generations
// stale without closing their handles. The session variable is read while
// building the physical rollup plan, so EXECUTE must rebuild the plan after
// the value changes.
func (ses *Session) markPreparedPlansForRollupAlgorithmChange() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for _, stmt := range ses.prepareStmts {
		stmt.needsRebuild = true
	}
}

// markPreparedPlansForWindowPartitionAlgorithmChange marks prepared plan
// generations stale without closing their handles. The session variable is
// read while building the logical plan, so EXECUTE must rebuild the plan and
// any cached compile after the value changes; removing the prepared statement
// would incorrectly turn a valid EXECUTE into an unknown-statement error.
func (ses *Session) markPreparedPlansForWindowPartitionAlgorithmChange() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for _, stmt := range ses.prepareStmts {
		stmt.needsRebuild = true
	}
}

// releasePlanCache is an internal method. The caller MUST hold ses.mu
// (currently only called from Session.Close which holds the lock).
func (ses *Session) releasePlanCache() {
	if ses.planCache != nil {
		ses.planCache.clean()
	}
}

func (ses *Session) UpdateDebugString() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	sb := bytes.Buffer{}
	//option connection id , ip
	if ses.respr != nil {
		sb.WriteString(fmt.Sprintf("connectionId %d", ses.respr.GetU32(CONNID)))
		sb.WriteByte('|')
		sb.WriteString(ses.respr.GetStr(PEER))
	}
	sb.WriteByte('|')
	//account info
	if ses.tenant != nil {
		sb.WriteString(fmt.Sprintf("account %s:%s", ses.tenant.GetTenant(), ses.tenant.GetUser()))
	} else {
		acc := getDefaultAccount()
		sb.WriteString(fmt.Sprintf("account %s:%s", acc.GetTenant(), acc.GetUser()))
	}
	sb.WriteByte('|')
	//go routine id
	if ses.rt != nil {
		sb.WriteString(fmt.Sprintf("goRoutineId %d", ses.rt.getGoroutineId()))
		sb.WriteByte('|')
		if ses.rt.mc != nil {
			sb.WriteString(fmt.Sprintf("migrate-goRoutineId %d", ses.rt.mc.getGoroutineId()))
			sb.WriteByte('|')
		}
	}
	//session id
	sb.WriteString(ses.uuid.String())
	//upstream sessionid
	if ses.upstream != nil {
		sb.WriteByte('|')
		sb.WriteString(ses.upstream.uuid.String())
	}

	ses.debugStr = sb.String()
}

func (ses *Session) GetPrivilegeCache() *privilegeCache {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.cache
}

func (ses *Session) InvalidatePrivilegeCache() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.cache.invalidate()

	// Clearing role-rule policy also invalidates every prepared handle that may
	// contain the previous policy in its AST or plan. Keep the handles alive so
	// an active owner can finish its normal cleanup; execution will fail closed
	// until the client explicitly prepares a new statement.
	ses.invalidateRewriteRuleCacheLocked()
}

func (ses *Session) invalidatePrivilegeCacheOnly() {
	if ses == nil {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.cache.invalidate()
}

func (ses *Session) invalidateRewriteRuleCache(accountID uint32) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	// Check identity under the same lock as invalidation. A SessionManager
	// snapshot may still contain a session that has since been closed; nil is
	// not the sys account (ID zero). Account-local metadata cannot change
	// another tenant's rewrite policy, even when their role IDs coincide.
	if ses.tenant == nil || ses.tenant.GetTenantID() != accountID {
		return
	}
	ses.invalidateRewriteRuleCacheLocked()
	// ALTER ROLE ... ADD/DROP RULE changes the policy definition itself. The
	// session cache may be unloaded or may describe the old role state, so every
	// existing handle must be discarded from execution until explicitly prepared
	// again.
	ses.invalidateAllPreparedRewriteStatementsLocked()
}

func (ses *Session) invalidateRewriteRuleCacheLocked() {
	// Clear the rule cache and advance its generation together. A PREPARE that
	// captured the previous request policy is rejected when it is registered
	// after this point, even if the invalidation happened earlier in the same
	// multi-statement request.
	ses.ruleCacheMu.Lock()
	roleRulesActive := len(ses.ruleCache) > 0
	ses.ruleCache = nil
	ses.ruleVariants = nil
	ses.ruleCacheVersion = nil
	ses.rewritePolicyGeneration++
	ses.ruleCacheMu.Unlock()

	optionalRewriteEnabled := ses.rewriteEnabled.Load()
	for _, stmt := range ses.prepareStmts {
		// A disabled optional rewrite switch does not disable mandatory role
		// rules. Use the policy captured by each handle to invalidate statements
		// that still contain a role-rule rewrite.
		if stmt != nil && (optionalRewriteEnabled || roleRulesActive || stmt.rewritePolicyEnabled) {
			stmt.invalidateRewritePolicy()
		}
	}
}

func (ses *Session) invalidateAllPreparedRewriteStatementsLocked() {
	for _, stmt := range ses.prepareStmts {
		if stmt != nil {
			stmt.invalidateRewritePolicy()
		}
	}
}

func (ses *Session) validatePreparedStatementsAfterRewritePolicyRefresh(
	policy *rewritePolicySnapshot,
	refreshErr error,
) {
	ses.mu.Lock()
	defer ses.mu.Unlock()

	ses.ruleCacheMu.RLock()
	currentGeneration := ses.rewritePolicyGeneration
	currentPolicyEnabled := ses.rewriteEnabled.Load() || len(ses.ruleCache) > 0
	ses.ruleCacheMu.RUnlock()

	if refreshErr != nil || policy == nil || policy.generation != currentGeneration {
		ses.invalidateAllPreparedRewriteStatementsLocked()
		return
	}
	for _, stmt := range ses.prepareStmts {
		if stmt != nil && stmt.rewritePolicyCaptured &&
			stmt.rewritePolicyGeneration != currentGeneration &&
			(stmt.rewritePolicyEnabled || policy.enabled || currentPolicyEnabled) {
			stmt.invalidateRewritePolicy()
		}
	}
}

func (ses *Session) refreshRewritePolicyAndValidatePrepared(ctx context.Context) {
	if prior := authorizationEpochFor(ctx, ses); prior != nil {
		prior.mu.Lock()
		minimum := prior.minimum
		prior.mu.Unlock()
		if rewriteRuleSessionIdentity(ses) != prior.identity || ses.getLastCommitTS().Greater(minimum) {
			// SET ROLE has completed its principal transition. Validate handles with
			// a complete new policy owner; the earlier rewrite/admission cannot lend
			// authorization to this new principal. The caller's epoch remains invalid
			// for any further authorization and ends at its statement boundary.
			var validation *authorizationEpoch
			ctx, validation = beginAuthorizationEpoch(ctx, ses, nil)
			defer validation.end()
		}
	}
	policy, err := captureRewritePolicy(ctx, ses)
	ses.validatePreparedStatementsAfterRewritePolicyRefresh(policy, err)
}

func (ses *Session) bumpRewritePolicyGeneration() {
	ses.ruleCacheMu.Lock()
	ses.rewritePolicyGeneration++
	ses.ruleCacheMu.Unlock()
}

// GetBackgroundExec generates a background executor
func (ses *Session) GetBackgroundExec(ctx context.Context, opts ...*BackgroundExecOption) BackgroundExec {
	ses.EnterFPrint(FPGetBackgroundExec)
	defer ses.ExitFPrint(FPGetBackgroundExec)
	return NewBackgroundExec(ctx, ses, opts...)
}

// GetShareTxnBackgroundExec returns a background executor running the sql in a shared transaction.
// newRawBatch denotes we need the raw batch instead of mysql result set.
func (ses *Session) GetShareTxnBackgroundExec(ctx context.Context, newRawBatch bool) BackgroundExec {
	ses.EnterFPrint(FPGetShareTxnBackgroundExec)
	defer ses.ExitFPrint(FPGetShareTxnBackgroundExec)
	var txnOp TxnOperator
	txnHandle := ses.GetTxnHandler()
	if txnHandle != nil {
		txnOp = txnHandle.GetTxn()
	}

	var callback outputCallBackFunc
	if newRawBatch {
		callback = batchFetcher2
	} else {
		callback = fakeDataSetFetcher2
	}

	be := ses.InitBackExec(txnOp, ses.GetResponser().GetStr(DBNAME), callback)
	//the derived statement execute in a shared transaction in background session
	be.(*backExec).backSes.ReplaceDerivedStmt(true)
	return be
}

func (ses *Session) InitBackExec(txnOp TxnOperator, db string, callBack outputCallBackFunc, opts ...*BackgroundExecOption) BackgroundExec {
	be := &backExec{}
	be.init(ses, txnOp, db, callBack)
	be.backSes.upstream = ses
	if len(opts) > 0 && opts[0] != nil {
		be.backSes.fromRealUser = opts[0].fromRealUser
		be.backSes.forcePessimisticRC = opts[0].forcePessimisticRC
		be.backSes.txnUnlockWait = opts[0].txnUnlockWait
		be.backSes.cloneSnapshotUsesBackgroundTxn = opts[0].cloneSnapshotUsesBackgroundTxn
		be.backSes.cancelTxnCreateWithRequest = opts[0].cancelTxnCreateWithRequest
		be.backSes.authorizationSnapshot = opts[0].authorizationSnapshot
		be.internalExecution = opts[0].internalExecution
	}
	return be
}

func (ses *Session) GetRawBatchBackgroundExec(ctx context.Context) BackgroundExec {
	ses.EnterFPrint(FPGetRawBatchBackgroundExec)
	defer ses.ExitFPrint(FPGetRawBatchBackgroundExec)
	return ses.InitBackExec(nil, "", batchFetcher2)
}

func (ses *Session) GetIsInternal() bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.isInternal
}

func (ses *Session) GetData() [][]interface{} {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.data
}

func (ses *Session) SetData(data [][]interface{}) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.data = data
}

func (ses *Session) AppendData(row []interface{}) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.data = append(ses.data, row)
}

func (ses *Session) InitExportConfig(ep *tree.ExportParam) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	auditEnabled := ses.tStmt != nil && ses.tStmt.HasOutfileReceipt()
	ses.ep = &ExportConfig{userConfig: ep, service: ses.service, proc: ses.proc, auditEnabled: auditEnabled}
}

func (ses *Session) GetExportConfig() *ExportConfig {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.ep
}

func (ses *Session) ClearExportParam() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.ep = nil
}

func (ses *Session) SetShowStmtType(sst ShowStatementType) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.showStmtType = sst
}

func (ses *Session) GetShowStmtType() ShowStatementType {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.showStmtType
}

func (ses *Session) GetOutputCallback(execCtx *ExecCtx) func(*batch.Batch, *perfcounter.CounterSet) error {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if execCtx != nil && execCtx.input != nil && execCtx.input.isCursorExecute &&
		ses.proc != nil && ses.proc.Base != nil {
		// The cursor branch below retains output batches for COM_STMT_FETCH
		// instead of publishing them to the wire, so the statement remains
		// eligible for a tier-2 retry after rows were captured. Replay
		// without a discard would append the retried result behind the
		// failed generation's stale rows (#30359 review): arm the
		// transition-time discard that releases the stale row set, its byte
		// reservation and any staged saved-result blocks. The per-statement
		// SessionInfo rebuild (mysql_cmd_executor.go) reseats or clears the
		// hook at the next statement boundary.
		ses.proc.Base.SessionInfo.RetryDiscardOutput = func() error {
			return discardPreparedCursorRetryOutput(execCtx)
		}
	}
	return func(bat *batch.Batch, crs *perfcounter.CounterSet) error {
		if execCtx != nil && execCtx.resultMetadata != nil && bat != nil && bat.RowCount() > 0 {
			if err := execCtx.resultMetadata.publish(); err != nil {
				return err
			}
		}
		if execCtx != nil && execCtx.input != nil && execCtx.input.isCursorExecute {
			if err := capturePreparedCursorBatch(ses, execCtx, bat); err != nil {
				return err
			}
			return stagePreparedCursorQueryResult(execCtx, crs, bat)
		}
		return ses.outputCallback(ses, execCtx, bat, crs)
	}
}

func (ses *Session) resetDiagnostics() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo != nil {
		ses.errInfo.reset()
	}
}

// beginWarningDiagnostics fixes the configured session capacity for the next
// top-level statement and clears the previous statement's retained records.
// SET max_error_count updates the session variable immediately, but the active
// diagnostic capacity changes only at this boundary so warnings produced by
// that SET statement remain observable through the following SHOW command.
// The returned value is the immutable snapshot to propagate to nested work.
func (ses *Session) beginWarningDiagnostics() int {
	limit := process.WarningDiagnosticDefaultRetentionLimit
	if value, err := ses.GetSessionSysVar("max_error_count"); err == nil {
		if parsed, ok := sessionWarningRetentionLimit(value); ok {
			limit = parsed
		}
	}
	budgetLimit := uint64(process.WarningDiagnosticMaxBytes)
	if ses.proc != nil && ses.proc.Base != nil && ses.proc.Base.Lim.Size > 0 {
		if statementLimit := uint64(ses.proc.Base.Lim.Size); statementLimit < budgetLimit {
			budgetLimit = statementLimit
		}
	}
	budget := process.NewWarningDiagnosticBudget(budgetLimit)
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo != nil {
		ses.errInfo.reset()
		ses.errInfo.setMaxCnt(limit)
		ses.errInfo.setWarningBudget(budget)
	}
	return limit
}

func (ses *Session) appendErrorDiagnostic(code uint16, msg string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo != nil {
		ses.errInfo.push(code, msg)
	}
}

func (ses *Session) appendWarningDiagnostic(code uint16, msg string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo != nil {
		ses.errInfo.pushWithLevel(code, msg, "Warning")
	}
}

// AppendWarningDiagnostic exposes the diagnostic sink to expression
// evaluation without coupling the process.Session interface to frontend
// warning storage.
func (ses *Session) AppendWarningDiagnostic(code uint16, msg string) {
	ses.appendWarningDiagnostic(code, msg)
}

func (ses *Session) AppendNoteDiagnostic(code uint16, msg string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo != nil {
		ses.errInfo.pushWithLevel(code, msg, "Note")
	}
}

// AppendWarningCount adds warnings whose diagnostic records were omitted by
// the bounded transport. Callers pass only the count not represented by
// subsequent AppendWarningDiagnostic calls.
func (ses *Session) AppendWarningCount(total uint64) {
	if total == 0 {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo != nil {
		ses.errInfo.appendWarningCount(total)
	}
}

// AppendWarningBatch merges the total warning count from a remote fragment
// while retaining only the bounded records needed by SHOW WARNINGS.
func (ses *Session) AppendWarningBatch(total uint64, codes []uint16, messages []string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo != nil {
		ses.errInfo.appendWarningBatch(total, codes, messages)
	}
}

func (ses *Session) AppendWarningBatchOwned(
	total uint64,
	codes []uint16,
	messages []string,
	source *process.WarningDiagnosticBudget,
	chargedBytes uint64,
) bool {
	if ses == nil {
		return false
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return false
	}
	return ses.errInfo.appendWarningBatchOwned(total, codes, messages, source, chargedBytes)
}

// GetWarningRetentionLimit exposes the session's statement diagnostic
// capacity through the narrow process warning capability interface.
func (ses *Session) GetWarningRetentionLimit() int {
	if ses == nil {
		return process.WarningDiagnosticDefaultRetentionLimit
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return process.WarningDiagnosticDefaultRetentionLimit
	}
	if ses.errInfo.maxCnt < 0 || ses.errInfo.maxCnt > int(^uint16(0)) {
		return process.WarningDiagnosticDefaultRetentionLimit
	}
	return ses.errInfo.maxCnt
}

func (ses *Session) GetWarningDiagnosticBudget() *process.WarningDiagnosticBudget {
	if ses == nil {
		return nil
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return nil
	}
	return ses.errInfo.ensureWarningBudget()
}

func (ses *Session) diagnosticsSnapshot() errInfo {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return errInfo{}
	}
	return ses.errInfo.snapshot()
}

func (ses *Session) warningCount() uint16 {
	if ses == nil {
		return 0
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return 0
	}
	return ses.errInfo.warningCount()
}

func (ses *Session) diagnosticsCounts() (warningCount, errorCount uint64) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return 0, 0
	}
	return ses.errInfo.diagnosticCounts()
}

func (ses *Session) GenNewStmtId() uint32 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.lastStmtId = ses.lastStmtId + 1
	return ses.lastStmtId
}

func (ses *Session) SetLastStmtID(id uint32) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.lastStmtId = id
}

func (ses *Session) GetLastStmtId() uint32 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.lastStmtId
}

func (ses *Session) SetLastInsertID(num uint64) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.lastInsertID = num
}

func (ses *Session) GetLastInsertID() uint64 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.lastInsertID
}

func (ses *Session) SetLastAffectedRows(num int64) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.lastAffectedRows = num
}

func (ses *Session) GetLastAffectedRows() int64 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.lastAffectedRows
}

func (ses *Session) SetLastFoundRows(num uint64) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.lastFoundRows = num
}

func (ses *Session) GetLastFoundRows() uint64 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.lastFoundRows
}

func (ses *Session) SetCmd(cmd CommandType) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.cmd = cmd
}

func (ses *Session) GetCmd() CommandType {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.cmd
}

// GetTenantName return tenant name according to GetTenantInfo and stmt.
//
// With stmt = nil, should be only called in TxnHandler.NewTxn, TxnHandler.CommitTxn, TxnHandler.RollbackTxn
func (ses *Session) GetTenantNameWithStmt(stmt tree.Statement) string {
	if a := ses.executionAccount.Load(); a != nil {
		return a.name
	}
	tenant := sysAccountName
	if ses.GetTenantInfo() != nil && (stmt == nil || !IsPrepareStatement(stmt)) {
		tenant = ses.GetTenantInfo().GetTenant()
	}
	return tenant
}

func (ses *Session) GetTenantName() string {
	return ses.GetTenantNameWithStmt(nil)
}

func (ses *Session) SetPrepareStmt(ctx context.Context, name string, prepareStmt *PrepareStmt) error {
	name = strings.ToLower(name)
	refreshedPolicy := false
	refreshedPolicyGeneration := uint64(0)
	refreshedPolicyEnabled := false
	if prepareStmt != nil && prepareStmt.rewritePolicyCaptured {
		ses.ruleCacheMu.RLock()
		currentGeneration := ses.rewritePolicyGeneration
		cacheUnloaded := ses.ruleCache == nil
		currentPolicyEnabled := ses.rewriteEnabled.Load() || len(ses.ruleCache) > 0
		ses.ruleCacheMu.RUnlock()
		if prepareStmt.rewritePolicyGeneration != currentGeneration &&
			!prepareStmt.rewritePolicyEnabled && !currentPolicyEnabled && cacheUnloaded {
			// SET ROLE clears the cache before the new role's rules have been
			// loaded. If the request snapshot was disabled, refresh only to learn
			// whether the current role now has mandatory rules; an empty cache
			// preserves the harmless disabled-to-disabled case.
			policy, err := captureRewritePolicy(ctx, ses)
			if err != nil {
				return err
			}
			refreshedPolicy = true
			refreshedPolicyGeneration = policy.generation
			refreshedPolicyEnabled = policy.enabled
		}
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if stmt, ok := ses.prepareStmts[name]; !ok {
		limit := ses.getMaxPrepareStmtCountLocked()
		if uint64(len(ses.prepareStmts)) >= limit {
			return moerr.NewMaxPreparedStmtCountReached(ctx, limit)
		}
	} else {
		stmt.Close()
	}

	if prepareStmt != nil && prepareStmt.proc == nil {
		prepareStmt.proc = ses.proc
	}
	if prepareStmt != nil && prepareStmt.rewritePolicyCaptured {
		ses.ruleCacheMu.RLock()
		currentGeneration := ses.rewritePolicyGeneration
		cacheUnloaded := ses.ruleCache == nil
		currentPolicyEnabled := ses.rewriteEnabled.Load() || len(ses.ruleCache) > 0
		ses.ruleCacheMu.RUnlock()
		if prepareStmt.rewritePolicyGeneration != currentGeneration {
			invalidate := prepareStmt.rewritePolicyEnabled || currentPolicyEnabled
			if !invalidate && cacheUnloaded {
				// A policy refresh that no longer matches the generation at the
				// publication boundary cannot prove the new role has no rules.
				invalidate = !refreshedPolicy || refreshedPolicyGeneration != currentGeneration ||
					refreshedPolicyEnabled
			}
			if invalidate {
				prepareStmt.invalidateRewritePolicy()
			}
		}
	}
	ses.prepareStmts[name] = prepareStmt

	return nil
}

func (ses *Session) getMaxPrepareStmtCountLocked() uint64 {
	limit := uint64(MaxPrepareNumberInOneSession.Load())
	if ses.gSysVars == nil {
		return limit
	}
	if value, ok := ses.gSysVars.Get(maxPreparedStmtCount).(int64); ok && value >= 0 && uint64(value) < limit {
		return uint64(value)
	}
	return limit
}

func (ses *Session) GetPrepareStmt(ctx context.Context, name string) (*PrepareStmt, error) {
	return ses.getPrepareStmt(ctx, name, false)
}

func (ses *Session) getPrepareStmt(ctx context.Context, name string, allowInvalidated bool) (*PrepareStmt, error) {
	normalizedName := strings.ToLower(name)
	ses.mu.Lock()
	// Binary EXECUTE has no COM_QUERY capture. Refresh through the same
	// policy owner before looking up a live handle; cleanup never requires I/O.
	if !allowInvalidated {
		stmt := ses.prepareStmts[normalizedName]
		if stmt != nil && stmt.rewritePolicyCaptured && !stmt.rewritePolicyInvalidated.Load() &&
			!preparedPolicyAlreadyRefreshedLocked(ctx, ses) {
			ses.mu.Unlock()
			if err := refreshPreparedRewritePolicy(ctx, ses); err != nil {
				// EXECUTE and FETCH own the error cleanup of this known handle.
				return stmt, err
			}
			ses.mu.Lock()
		}
	}

	defer ses.mu.Unlock()
	if prepareStmt, ok := ses.prepareStmts[normalizedName]; ok {
		if !allowInvalidated {
			ses.ruleCacheMu.RLock()
			if prepareStmt != nil && prepareStmt.rewritePolicyCaptured &&
				prepareStmt.rewritePolicyGeneration != ses.rewritePolicyGeneration &&
				(prepareStmt.rewritePolicyEnabled || ses.rewriteEnabled.Load() ||
					ses.ruleCache == nil || len(ses.ruleCache) > 0) {
				prepareStmt.invalidateRewritePolicy()
			}
			ses.ruleCacheMu.RUnlock()
			if err := prepareStmt.checkRewritePolicy(ctx); err != nil {
				ses.Errorf(ctx, "prepared statement '%s' needs to be re-prepared", name)
				return prepareStmt, err
			}
		}
		return prepareStmt, nil
	}
	var connID uint32
	if r := ses.GetResponser(); r != nil {
		connID = r.GetU32(CONNID)
	}
	ses.Errorf(ctx, "prepared statement '%s' does not exist on connection %d", name, connID)
	return nil, moerr.NewInvalidStatef(ctx, "prepared statement '%s' does not exist", name)
}

// SQL EXECUTE has a wire-level diagnostic distinct from the internal lookup.
func getSQLExecutePreparedStmt(ctx context.Context, ses FeSession, name string) (*PrepareStmt, error) {
	stmt, err := ses.GetPrepareStmt(ctx, name)
	if stmt == nil && moerr.IsMoErrCode(err, moerr.ErrInvalidState) {
		return nil, moerr.NewUnknownStmtHandler(ctx, strings.ToLower(name), "EXECUTE")
	}
	return stmt, err
}

func (ses *Session) getPrepareStmtAllowInvalidated(ctx context.Context, name string) (*PrepareStmt, error) {
	return ses.getPrepareStmt(ctx, name, true)
}

func (ses *Session) getPrepareStmtsForMigration() ([]*PrepareStmt, bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.ruleCacheMu.RLock()
	defer ses.ruleCacheMu.RUnlock()
	ret := make([]*PrepareStmt, 0, len(ses.prepareStmts))
	for _, stmt := range ses.prepareStmts {
		if stmt != nil {
			// SQL replay lacks the stored procedure's radix or JSON-decimal policy.
			// Keep a historical handle locally when its retained SQL could bind
			// differently on the target CN.
			if stmt.legacyRadixBinding && plan2.SQLMayReplayDifferentRadixCast(stmt.Sql, stmt.schedulingSQLMode) {
				return nil, true
			}
			if stmt.legacyJSONDecimalBinding && plan2.SQLMayReplayDifferentJSONDecimalCast(stmt.Sql, stmt.schedulingSQLMode) {
				return nil, true
			}
			// Migration replays only SQL and cannot prove the policy of an
			// untagged handle. Fail closed rather than exporting a handle that
			// would bypass later generation checks.
			if !stmt.rewritePolicyCaptured {
				return nil, true
			}
			// Do not replay a stale handle while the post-invalidation policy is
			// still unknown. A normal checked lookup can reload an empty policy
			// and preserve the harmless disabled-to-disabled control on the source.
			if stmt.rewritePolicyInvalidated.Load() || (stmt.rewritePolicyCaptured &&
				stmt.rewritePolicyGeneration != ses.rewritePolicyGeneration &&
				(stmt.rewritePolicyEnabled || ses.rewriteEnabled.Load() ||
					ses.ruleCache == nil || len(ses.ruleCache) > 0)) {
				return nil, true
			}
		}
		ret = append(ret, stmt)
	}
	return ret, false
}

func (ses *Session) RemovePrepareStmt(name string) bool {
	name = strings.ToLower(name)
	ses.mu.Lock()
	defer ses.mu.Unlock()
	stmt, ok := ses.prepareStmts[name]
	if !ok {
		return false
	}
	stmt.Close()
	delete(ses.prepareStmts, name)
	return true
}

// RemoveAllPrepareStmts closes and drops every cached prepared statement. It is
// used when a session variable that changes how statements are rewritten (e.g.
// remap_rewrites / enable_remap_hint) is set: a prepared statement bakes in the
// rewrite state captured at PREPARE time, so it must be invalidated when that
// state changes, otherwise a later EXECUTE would run with a stale rewrite.
func (ses *Session) RemoveAllPrepareStmts() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for _, stmt := range ses.prepareStmts {
		stmt.Close()
	}
	ses.prepareStmts = make(map[string]*PrepareStmt)
}

// GetUserDefinedVar gets value of the config
func (ses *Session) GetConfig(ctx context.Context, varName, dbName, tblName string) (any, error) {
	return nil, moerr.NewInternalError(ctx, errorConfigDoesNotExist())
}

func (ses *Session) SetCreateVersion(version string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.createVersion = version
}

func (ses *Session) GetCreateVersion() string {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.createVersion
}

func (ses *Session) GetTxnInfo() string {
	txnH := ses.GetTxnHandler()
	if txnH == nil {
		return ""
	}
	txnOp := txnH.GetTxn()
	if txnOp == nil {
		return ""
	}
	meta := txnOp.Txn()
	return meta.DebugString()
}

func (ses *Session) GetDatabaseName() string {
	return ses.GetResponser().GetStr(DBNAME)
}

func (ses *Session) SetDatabaseName(db string) {
	ses.GetResponser().SetStr(DBNAME, db)
	ses.GetTxnCompileCtx().SetDatabase(db)
}

func (ses *Session) DatabaseNameIsEmpty() bool {
	return len(ses.GetDatabaseName()) == 0
}

func (ses *Session) SetUserName(uname string) {
	ses.GetResponser().SetStr(USERNAME, uname)
}

func (ses *Session) GetConnectionID() uint32 {
	protocol := ses.GetResponser()
	if protocol != nil {
		return protocol.GetU32(CONNID)
	}
	return 0
}

func (ses *Session) SetConnectionID(v uint32) {
	protocol := ses.GetResponser()
	if protocol != nil {
		protocol.SetU32(CONNID, v)
	}
}

func (ses *Session) skipAuthForSpecialUser() bool {
	if ses.isInternal {
		return true
	}

	acc := ses.GetTenantInfo()
	if acc != nil {
		return authenticatedSpecialUser(acc)
	}
	return false
}

// advanceAuthenticationSnapshot is the rolling-upgrade fallback for services
// predating the TN-ordered logtail read barrier. It is correct but may wait for
// the full clock uncertainty interval, so new clusters use the generic engine
// barrier in prepareAuthenticationSnapshot instead.
func (ses *Session) advanceAuthenticationSnapshot(ctx context.Context) error {
	minimum, err := ses.legacyLogtailReadFence(ctx)
	if err != nil {
		return err
	}
	ses.updateLastCommitTS(minimum)
	return nil
}

// legacyLogtailReadFence returns a timestamp strictly beyond the local HLC
// uncertainty window. It is the rolling-upgrade fallback for catalog reads
// that require cross-CN freshness before the TN-ordered barrier is available.
func (ses *Session) legacyLogtailReadFence(
	ctx context.Context,
) (timestamp.Timestamp, error) {
	rt := moruntime.ServiceRuntime(ses.GetService())
	if rt == nil {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "missing service runtime for catalog read fence")
	}
	txnClock := rt.Clock()
	if txnClock == nil {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "missing transaction clock for catalog read fence")
	}
	if txnClock.MaxOffset() < 0 {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "negative transaction clock offset for catalog read fence")
	}

	_, upperBound := txnClock.Now()
	if upperBound.PhysicalTime < 0 || upperBound.PhysicalTime == math.MaxInt64 {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "catalog read fence timestamp overflow")
	}

	// HLC ordering compares the logical component when physical times are equal.
	// Moving to the next physical tick dominates every logical timestamp at the
	// uncertainty upper bound, including a remote commit at that exact tick.
	return timestamp.Timestamp{
		PhysicalTime: upperBound.PhysicalTime + 1,
	}, nil
}

// prepareAuthenticationSnapshot installs a session snapshot minimum only after
// a generic TN publication barrier has reached this CN's normal apply pipeline.
// The protocol gate preserves correctness during rolling upgrades by falling
// back to the legacy HLC uncertainty fence until every service supports the
// barrier wire contract.
func (ses *Session) prepareAuthenticationSnapshot(ctx context.Context) error {
	pu := getPuIfPresent(ses.GetService())
	if pu == nil || pu.TxnClient == nil {
		return moerr.NewInternalError(ctx, "missing transaction client for authentication snapshot")
	}

	if logtailReadBarrierSupported(ses) {
		frontier, err := ses.acquireLogtailReadBarrier(ctx)
		if err != nil {
			return markAuthenticationPreAuthUnavailable(ctx, err)
		}
		ses.updateLastCommitTS(frontier)
	} else if err := ses.advanceAuthenticationSnapshot(ctx); err != nil {
		return err
	}

	minimum := ses.getLastCommitTS()
	applied, err := pu.TxnClient.WaitLogTailAppliedAt(ctx, minimum)
	if err != nil {
		return markAuthenticationPreAuthUnavailable(ctx, err)
	}
	if applied.Less(minimum) {
		return moerr.NewInternalError(ctx, "authentication snapshot did not reach the required timestamp")
	}
	return nil
}

// authenticationPreAuthUnavailableError marks an infrastructure failure that
// occurred before entering the authentication transaction or recording login
// attempts. Downstream error mapping must preserve its transient code instead
// of converting it into an access-denied (1045) rejection.
type authenticationPreAuthUnavailableError struct {
	code  *moerr.Error
	cause error
}

func (e *authenticationPreAuthUnavailableError) Error() string {
	return e.cause.Error()
}

func (e *authenticationPreAuthUnavailableError) Unwrap() []error {
	if e.code != nil {
		return []error{e.code, e.cause}
	}
	return []error{e.cause}
}

func isPreAuthTransientMoErrCode(code uint16) bool {
	switch code {
	case moerr.ErrRPCTimeout,
		moerr.ErrClientClosed,
		moerr.ErrBackendClosed,
		moerr.ErrStreamClosed,
		moerr.ErrNoAvailableBackend,
		moerr.ErrBackendCannotConnect,
		moerr.ErrServiceUnavailable,
		moerr.ErrConnectionReset:
		return true
	default:
		return false
	}
}

func markAuthenticationPreAuthUnavailable(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if isAuthenticationPreAuthUnavailable(err) {
		return err
	}
	var wireCode *moerr.Error
	// Map pre-auth timeouts and backend-initiated cancellations (e.g. local
	// PushClient shutdown while the client context is still alive) to
	// ErrServiceUnavailable (20506) unless a transient 20500-20507 moerr code
	// is already present, so Proxy can transparently fail over to a healthy CN.
	backendCanceled := errors.Is(err, context.Canceled) && (ctx == nil || ctx.Err() == nil)
	if errors.Is(err, context.DeadlineExceeded) || backendCanceled {
		var errImpl *moerr.Error
		if !errors.As(err, &errImpl) || !isPreAuthTransientMoErrCode(errImpl.ErrorCode()) {
			wireCode = moerr.NewServiceUnavailable(ctx, err.Error())
		}
	}
	return &authenticationPreAuthUnavailableError{
		code:  wireCode,
		cause: err,
	}
}

func isAuthenticationPreAuthUnavailable(err error) bool {
	var unavailable *authenticationPreAuthUnavailableError
	return errors.As(err, &unavailable)
}

type authenticationRejectedError struct {
	cause error
}

func (e *authenticationRejectedError) Error() string {
	return e.cause.Error()
}

func (e *authenticationRejectedError) Unwrap() error {
	return e.cause
}

func markAuthenticationRejected(err error) error {
	if err == nil {
		return nil
	}
	var rejected *authenticationRejectedError
	if errors.As(err, &rejected) {
		return err
	}
	return &authenticationRejectedError{cause: err}
}

func isAuthenticationRejected(err error) bool {
	var rejected *authenticationRejectedError
	return errors.As(err, &rejected)
}

// isAuthenticationRequestRejected identifies a deterministic login-request
// validation failure. Unlike credential rejection, the same client request
// cannot succeed by trying another cached backend generation.
func isAuthenticationRequestRejected(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrBadDB)
}

// selectLoginDatabase uses the current authentication transaction and applies
// the same identifier folding and subscription checks as foreground USE.
func (ses *Session) selectLoginDatabase(ctx context.Context, db string, bh BackgroundExec) error {
	back, ok := bh.(*backExec)
	if !ok {
		return moerr.NewInternalError(ctx, "login database selection requires a catalog executor")
	}
	txn := back.getTxn()
	if txn == nil {
		return moerr.NewInternalError(ctx, "login database selection requires a catalog transaction")
	}
	ses.timestampMap[TSCheckDbNameStart] = time.Now()
	db = normalizeSystemDatabaseName(tree.NewCStr(db, parserLowerCaseTableNames(ses)).Compare())
	if err := validateDatabaseSelection(ctx, ses, db, txn, bh); err != nil {
		return err
	}
	ses.SetDatabaseName(db)
	ses.timestampMap[TSCheckDbNameEnd] = time.Now()
	v2.CheckDbNameDurationHistogram.Observe(ses.timestampMap[TSCheckDbNameEnd].Sub(ses.timestampMap[TSCheckDbNameStart]).Seconds())
	return nil
}

// checkComputeGroup checks that the account can use this CN, and that this CN
// has the compute group that the client names. The proxy routes a connection
// before the account is authenticated, so its connections need the check too.
func (ses *Session) checkComputeGroup(ctx context.Context, account, userInput string) error {
	group := clusterservice.LocalComputeGroup(ses.GetService())
	if !group.Serves(account) {
		return moerr.NewInternalErrorf(ctx, "this CN does not serve account '%s'", account)
	}
	labels, err := ParseLabel(getLabelPart(userInput))
	if err != nil {
		// Labels are for the proxy. A direct login has always ignored bad ones.
		labels = nil
	}
	for _, name := range []string{
		labels[clusterservice.ComputeGroupKey],
		sessionConnectAttrs(ses)[clusterservice.ComputeGroupKey],
	} {
		if name != "" && !strings.EqualFold(name, group.Name) {
			return moerr.NewInternalErrorf(ctx, "this CN is not in compute group '%s'", name)
		}
	}
	return nil
}

// AuthenticateUser Verify the user's password, and if the login information contains the database name, verify if the database exists
func (ses *Session) AuthenticateUser(ctx context.Context, userInput string, dbName string, authResponse []byte, salt []byte, checkPassword func(pwd []byte, salt []byte, auth []byte) bool) ([]byte, error) {
	var (
		defaultRoleID        int64
		defaultRole          string
		sqlForCheckTenant    string
		sqlForPasswordOfUser string
		tenant               *TenantInfo
		err                  error
		rsset                []ExecResult
		userRsset            []ExecResult
		tenantID             int64
		userID               int64
		pwd, accountStatus   string
		psw                  []byte
		accountVersion       uint64
		createVersion        string
		lastChangedTime      string
		defPwdLife           int
		userStatus           string
		loginAttempts        uint64
		lockTime             string
		lockTimeExpired      bool
		needCheckLock        bool
		maxLoginAttempts     int64
		needCheckHost        bool
	)

	//Get tenant info
	tenant, err = GetTenantInfo(ctx, userInput)
	if err != nil {
		return nil, err
	}

	ses.SetTenantInfo(tenant)
	ses.UpdateDebugString()

	ses.Debugf(ctx, "check special user")
	isSpecial, pwdBytes, specialAccount := isSpecialUser(tenant.GetUser())
	isBootstrapSpecial := isSpecial && specialAccount.IsMoAdminRole()
	// Internal special users bootstrap the service before catalog access is
	// available. External special users are normal client connections and must
	// observe the same fresh catalog boundary as every other public session.
	if !isBootstrapSpecial || !ses.isInternal {
		if err = ses.prepareAuthenticationSnapshot(ctx); err != nil {
			return nil, err
		}
	}
	if isBootstrapSpecial {
		ses.SetTenantInfo(specialAccount)
		if len(ses.requestLabel) == 0 {
			ses.requestLabel = db_holder.GetLabelSelector()
		}
		psw, err = GetPassWord(HashPassWordWithByte(pwdBytes))
		if err != nil || ses.isInternal || dbName == "" {
			return psw, err
		}
		if !checkPassword(psw, salt, authResponse) {
			return nil, markAuthenticationRejected(moerr.NewInternalError(ctx, "check password failed"))
		}

		specialCtx := defines.AttachAccount(ctx, specialAccount.GetTenantID(), specialAccount.GetUserID(), specialAccount.GetDefaultRoleID())
		bh := ses.GetBackgroundExec(specialCtx, &BackgroundExecOption{
			fromRealUser:               true,
			cancelTxnCreateWithRequest: true,
		})
		// The read-only probe belongs to this background executor, which rolls
		// back its transaction on close even when database selection fails.
		defer bh.Close()
		if err = bh.Exec(specialCtx, "begin;"); err != nil {
			return nil, err
		}
		if err = ses.InitSystemVariables(specialCtx, bh); err != nil {
			return nil, err
		}
		if err = ses.selectLoginDatabase(specialCtx, dbName, bh); err != nil {
			return nil, err
		}
		return psw, nil
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{
		fromRealUser:               true,
		cancelTxnCreateWithRequest: true,
	})
	defer bh.Close()

	//step1 : check tenant exists or not in SYS tenant context
	ses.timestampMap[TSCheckTenantStart] = time.Now()
	sysTenantCtx := defines.AttachAccount(ctx, uint32(sysAccountID), uint32(rootID), uint32(moAdminRoleID))

	err = bh.Exec(sysTenantCtx, "begin;")
	defer func() {
		err = finishTxn(sysTenantCtx, bh, err)
	}()
	if err != nil {
		return nil, err
	}

	sqlForCheckTenant, err = getSqlForCheckTenant(sysTenantCtx, tenant.GetTenant())
	if err != nil {
		return nil, err
	}
	ses.Debugf(ctx, "check tenant %s exists", tenant)
	rsset, err = executeSQLInBackgroundSession(sysTenantCtx, bh, sqlForCheckTenant)
	if err != nil {
		return nil, err
	}
	if !execResultArrayHasData(rsset) {
		return nil, markAuthenticationRejected(
			moerr.NewInternalErrorf(sysTenantCtx, "there is no tenant %s", tenant.GetTenant()))
	}

	//account id
	tenantID, err = rsset[0].GetInt64(sysTenantCtx, 0, 0)
	if err != nil {
		return nil, err
	}

	//account status
	accountStatus, err = rsset[0].GetString(sysTenantCtx, 0, 2)
	if err != nil {
		return nil, err
	}

	// account version
	accountVersion, err = rsset[0].GetUint64(sysTenantCtx, 0, 3)
	if err != nil {
		return nil, err
	}

	// create version
	createVersion, err = rsset[0].GetString(sysTenantCtx, 0, 5)
	if err != nil {
		return nil, err
	}

	if strings.ToLower(accountStatus) == tree.AccountStatusSuspend.String() {
		return nil, markAuthenticationRejected(
			moerr.NewInternalErrorf(sysTenantCtx, "Account %s is suspended", tenant.GetTenant()))
	}

	if strings.ToLower(accountStatus) == tree.AccountStatusRestricted.String() {
		logutil.Infof("[set restricted] init session, init account id %d, connection id %d restricted", tenantID, ses.GetConnectionID())
		ses.getRoutine().setResricted(true)
	} else {
		ses.getRoutine().setResricted(false)
	}

	tenant.SetTenantID(uint32(tenantID))
	if eng := sessionCatalogEngine(ses); eng != nil {
		// The tables that the rest of this function reads.
		eng.PrefetchCatalogTables(ctx, uint32(tenantID), "mo_user", "mo_role", "mo_user_grant", "mo_mysql_compatibility_mode")
	}
	ses.timestampMap[TSCheckTenantEnd] = time.Now()
	v2.CheckTenantDurationHistogram.Observe(ses.timestampMap[TSCheckTenantEnd].Sub(ses.timestampMap[TSCheckTenantStart]).Seconds())

	//step2 : check user exists or not in general tenant.
	//step3 : get the password of the user

	ses.timestampMap[TSCheckUserStart] = time.Now()
	tenantCtx := defines.AttachAccountId(ctx, uint32(tenantID))

	ses.Debugf(tenantCtx, "check user of %s exists", tenant)
	//Get the password of the user in an independent session
	sqlForPasswordOfUser, err = getSqlForPasswordOfUser(tenantCtx, tenant.GetUser())
	if err != nil {
		return nil, err
	}
	userRsset, err = executeSQLInBackgroundSession(tenantCtx, bh, sqlForPasswordOfUser)
	if err != nil {
		return nil, err
	}
	if !execResultArrayHasData(userRsset) {
		return nil, markAuthenticationRejected(
			moerr.NewInternalErrorf(tenantCtx, "there is no user %s", tenant.GetUser()))
	}

	userID, err = userRsset[0].GetInt64(tenantCtx, 0, 0)
	if err != nil {
		return nil, err
	}

	pwd, err = userRsset[0].GetString(tenantCtx, 0, 1)
	if err != nil {
		return nil, err
	}

	// The catalog value may be NULL or stale after a prior REVOKE. Do not use
	// it as an active role until the implicit-login path validates the grant.
	defaultRoleID, defaultRoleIDValid, err := readStoredDefaultRoleID(tenantCtx, userRsset[0])
	if err != nil {
		return nil, err
	}

	tenant.SetUserID(uint32(userID))
	ses.timestampMap[TSCheckUserEnd] = time.Now()
	v2.CheckUserDurationHistogram.Observe(ses.timestampMap[TSCheckUserEnd].Sub(ses.timestampMap[TSCheckUserStart]).Seconds())

	/*
		login case 1: tenant:user
		1.get the default_role of the user in mo_user
		2.validate that the role is still granted, otherwise use the public grant

		login case 2: tenant:user:role
		1.check the role has been granted to the user
			-yes: go on
			-no: error

	*/
	//it denotes that there is no default role in the input
	if tenant.HasDefaultRole() {
		ses.Debugf(tenantCtx, "check default role of user %s.", tenant)
		//step4 : check role exists or not
		ses.timestampMap[TSCheckRoleStart] = time.Now()
		sqlForCheckRoleExists, err := getSqlForRoleIdOfRole(tenantCtx, tenant.GetDefaultRole())
		if err != nil {
			return nil, err
		}
		rsset, err = executeSQLInBackgroundSession(tenantCtx, bh, sqlForCheckRoleExists)
		if err != nil {
			return nil, err
		}

		if !execResultArrayHasData(rsset) {
			return nil, markAuthenticationRejected(
				moerr.NewInternalErrorf(tenantCtx, "there is no role %s", tenant.GetDefaultRole()))
		}

		ses.Debugf(tenantCtx, "check granted role of user %s.", tenant)
		//step4.2 : check the role has been granted to the user or not
		sqlForRoleOfUser, err := getSqlForRoleOfUser(tenantCtx, userID, tenant.GetDefaultRole())
		if err != nil {
			return nil, err
		}
		rsset, err = executeSQLInBackgroundSession(tenantCtx, bh, sqlForRoleOfUser)
		if err != nil {
			return nil, err
		}
		if !execResultArrayHasData(rsset) {
			return nil, markAuthenticationRejected(moerr.NewInternalErrorf(tenantCtx,
				"the role %s has not been granted to the user %s", tenant.GetDefaultRole(), tenant.GetUser()))
		}

		defaultRoleID, err = rsset[0].GetInt64(tenantCtx, 0, 0)
		if err != nil {
			return nil, err
		}
		tenant.SetDefaultRoleID(uint32(defaultRoleID))
		ses.timestampMap[TSCheckRoleEnd] = time.Now()
		v2.CheckRoleDurationHistogram.Observe(ses.timestampMap[TSCheckRoleEnd].Sub(ses.timestampMap[TSCheckRoleStart]).Seconds())
	} else {
		ses.timestampMap[TSCheckRoleStart] = time.Now()
		ses.Debugf(tenantCtx, "validate implicit default role of user %s.", tenant)
		defaultRoleID, defaultRole, err = resolveImplicitDefaultRole(
			tenantCtx, bh, userID, defaultRoleID, defaultRoleIDValid)
		if err != nil {
			return nil, err
		}
		tenant.SetDefaultRoleID(uint32(defaultRoleID))
		tenant.SetDefaultRole(defaultRole)
		ses.timestampMap[TSCheckRoleEnd] = time.Now()
		v2.CheckRoleDurationHistogram.Observe(ses.timestampMap[TSCheckRoleEnd].Sub(ses.timestampMap[TSCheckRoleStart]).Seconds())
	}
	//------------------------------------------------------------------------------------------------------------------
	psw, err = GetPassWord(pwd)
	if err != nil {
		return nil, err
	}

	// TO Check password
	if err = ses.InitSystemVariables(tenantCtx, bh); err != nil {
		return nil, err
	}

	// check if the host is allowed to connect
	needCheckHost, err = whetherNeedToCheckIp(ses)
	if err != nil {
		return nil, err
	}

	if needCheckHost {
		ses.Debugf(tenantCtx, "check client address %s", ses.clientAddr)
		err = whetherValidIpInInvitedNodes(tenantCtx, ses, ses.clientAddr)
		if err != nil {
			return nil, err
		}
	}

	needCheckLock, err = whetherNeedCheckLoginAttempts(tenantCtx, ses)
	if err != nil {
		return nil, err
	}

	userLockInfoSql := loginUserStateSQL(userID, false)
	statusColIdx := uint64(0)
	loginAttemptsColIdx := uint64(1)
	lockTimeColIdx := uint64(2)
	userRsset, err = executeLoginUserRead(tenantCtx, bh, userLockInfoSql)
	if err != nil {
		return nil, err
	}
	userStatus, err = userRsset[0].GetString(tenantCtx, 0, statusColIdx)
	if err != nil {
		return nil, err
	}

	loginAttempts, err = userRsset[0].GetUint64(tenantCtx, 0, loginAttemptsColIdx)
	if err != nil {
		return nil, err
	}

	lockTime, err = userRsset[0].GetString(tenantCtx, 0, lockTimeColIdx)
	if err != nil {
		return nil, err
	}

	if userStatus == userStatusLockForever {
		return nil, markAuthenticationRejected(
			moerr.NewInternalError(tenantCtx, "user is locked, please ask the administrator to unlock"))
	} else if userStatus == userStatusLock {
		/*
			if user lock status is locked
			check if the lock_time is not expired
		*/
		if lockTimeExpired, err = checkLockTimeExpired(tenantCtx, ses, lockTime); err != nil {
			return nil, err
		}

		if !lockTimeExpired {
			return nil, markAuthenticationRejected(
				moerr.NewInternalError(tenantCtx, "user is locked, please try again later"))
		}
	}

	// make update user login info in one transaction

	if checkPassword(psw, salt, authResponse) {
		ses.Debug(tenantCtx, "check password succeeded")
		if !isSuperUser(tenant.GetUser()) {
			// check password expired
			var expired bool

			defPwdLife, err = whetherNeedCheckExpired(tenantCtx, ses)
			if err != nil {
				return nil, err
			}

			if defPwdLife > 0 {
				userExpiredSql := loginUserStateSQL(userID, true)
				userRsset, err = executeLoginUserRead(tenantCtx, bh, userExpiredSql)
				if err != nil {
					return nil, err
				}
				lastChangedTime, err = userRsset[0].GetString(tenantCtx, 0, 0)
				if err != nil {
					return nil, err
				}
				expired, err = checkPasswordExpired(defPwdLife, lastChangedTime)
				if err != nil {
					return nil, err
				}
				if expired {
					ses.getRoutine().setExpired(true)
				}
			}

			if needCheckLock && userStatus == userStatusLock {
				// if user lock status is locked, update status to unlock
				if err = setUserUnlock(tenantCtx, userID, bh); err != nil {
					return nil, err
				}
			}
		}

	} else {
		if !isSuperUser(tenant.GetUser()) && needCheckLock {
			if userStatus != userStatusLock {
				loginAttempts++
				if maxLoginAttempts, err = getLoginAttempts(tenantCtx, ses); err != nil {
					return nil, err
				}
				if int64(loginAttempts) >= maxLoginAttempts {
					// if login attempts is greater than max login attempts, update user status to lock
					if err = setUserLock(tenantCtx, userID, bh); err != nil {
						return nil, err
					}
				} else {
					// if login attempts is less than max login attempts, update login_attempts
					if err = increaseLoginAttempts(tenantCtx, userID, bh); err != nil {
						return nil, err
					}
				}

			} else {
				// if user lock status is locked, update lock_time to now
				if err = updateLockTime(tenantCtx, userID, bh); err != nil {
					return nil, err
				}
			}
		}

		return nil, markAuthenticationRejected(moerr.NewInternalError(tenantCtx, "check password failed"))
	}

	if err = ses.checkComputeGroup(tenantCtx, tenant.GetTenant(), userInput); err != nil {
		return nil, markAuthenticationRejected(err)
	}

	if dbName != "" {
		dbCtx := defines.AttachAccount(tenantCtx, tenant.GetTenantID(), tenant.GetUserID(), tenant.GetDefaultRoleID())
		if err = ses.selectLoginDatabase(dbCtx, dbName, bh); err != nil {
			return nil, err
		}
	}
	//------------------------------------------------------------------------------------------------------------------
	// record the id :routine pair in RoutineManager
	ses.getRoutineManager().accountRoutine.recordRoutine(tenantID, ses.getRoutine(), accountVersion)
	ses.Debug(ctx, tenant.String())
	ses.SetCreateVersion(createVersion)

	return GetPassWord(pwd)
}

func readStoredDefaultRoleID(ctx context.Context, userResult ExecResult) (int64, bool, error) {
	isNull, err := userResult.ColumnIsNull(ctx, 0, 2)
	if err != nil {
		return 0, false, err
	}
	if isNull {
		return 0, false, nil
	}

	roleID, err := userResult.GetInt64(ctx, 0, 2)
	if err != nil {
		return 0, false, err
	}
	if roleID < 0 || roleID > int64(^uint32(0)) {
		return 0, false, nil
	}
	return roleID, true, nil
}

// resolveImplicitDefaultRole returns a role that is currently granted to the
// user. A stale, NULL, invalid, or missing catalog default falls back to the
// user's public grant; it is never activated directly from mo_user metadata.
func resolveImplicitDefaultRole(
	ctx context.Context,
	bh BackgroundExec,
	userID int64,
	storedRoleID int64,
	storedRoleIDValid bool,
) (int64, string, error) {
	roleID := storedRoleID
	if !storedRoleIDValid {
		roleID = publicRoleID
	}

	for {
		sql := getSqlForRoleNameOfUserRole(userID, roleID)
		rsset, err := executeSQLInBackgroundSession(ctx, bh, sql)
		if err != nil {
			return 0, "", err
		}
		if execResultArrayHasData(rsset) {
			roleNameIsNull, err := rsset[0].ColumnIsNull(ctx, 0, 0)
			if err != nil {
				return 0, "", err
			}
			roleName, err := rsset[0].GetString(ctx, 0, 0)
			if err != nil {
				return 0, "", err
			}
			roleNameValid := !roleNameIsNull && roleName != ""
			if roleID == publicRoleID {
				roleNameValid = roleNameValid && isPublicRole(roleName)
			}
			if roleNameValid {
				return roleID, roleName, nil
			}
		}

		if roleID == publicRoleID {
			return 0, "", markAuthenticationRejected(moerr.NewInternalErrorf(ctx,
				"get a valid default role of the user %d failed", userID))
		}
		roleID = publicRoleID
	}
}

func (ses *Session) MaybeUpgradeTenant(ctx context.Context, curVersion string, tenantID int64) error {
	// Get mo final version, which is based on the current code version
	finalVersion := ses.rm.baseService.GetFinalVersion()
	if versions.Compare(curVersion, finalVersion) <= 0 {
		return ses.rm.baseService.CheckTenantUpgrade(ctx, tenantID)
	}
	return nil
}

func (ses *Session) UpgradeTenant(ctx context.Context, tenantName string, retryCount uint32, isALLAccount bool) error {
	// Get mo final version, which is based on the current code version
	return ses.rm.baseService.UpgradeTenant(ctx, tenantName, retryCount, isALLAccount)
}

func (ses *Session) getGlobalSysVars(ctx context.Context, bh BackgroundExec) (gSysVars map[string]interface{}, err error) {
	var execResults []ExecResult

	tenantInfo := ses.GetTenantInfo()
	tenantCtx := defines.AttachAccount(ctx, tenantInfo.TenantID, tenantInfo.UserID, tenantInfo.DefaultRoleID)
	// get system variable from mo_mysql_compatibility mode
	sqlForGetVariables := getSqlForGetSystemVariablesWithAccount(uint64(tenantInfo.GetTenantID()))

	if execResults, err = ExeSqlInBgSes(tenantCtx, bh, sqlForGetVariables); err != nil {
		return
	}

	// init with default value from gSysVarsDefs
	gSysVars = make(map[string]interface{})
	for name, sysVar := range gSysVarsDefs {
		gSysVars[name] = sysVar.Default
	}
	// The SQL compatibility defaults must describe the isolation that the txn
	// client will actually use when no SET GLOBAL override has been persisted.
	// Pessimistic deployments default to RC while optimistic deployments use SI.
	// Catalog values below still win, so SET GLOBAL remains account scoped and
	// is inherited by subsequently initialized sessions.
	if value, ok := serviceTxnIsolationSystemValue(ses.service); ok {
		gSysVars[transactionIsolationSystemVariable] = value
		gSysVars[transactionIsolationSystemVariableAlias] = value
	}
	var canonicalIsolationValue interface{}
	var aliasIsolationValue interface{}
	var hasCanonicalIsolation bool
	var hasAliasIsolation bool
	var canonicalReadOnlyValue interface{}
	var aliasReadOnlyValue interface{}
	var hasCanonicalReadOnly bool
	var hasAliasReadOnly bool

	for _, execResult := range execResults {
		for i := uint64(0); i < execResult.GetRowCount(); i++ {
			var varName, varValue string
			if varName, err = execResult.GetString(tenantCtx, i, 0); err != nil {
				return
			}
			if varValue, err = execResult.GetString(tenantCtx, i, 1); err != nil {
				return
			}
			varName = strings.ToLower(varName)

			// overwrite with the values from table `mo_mysql_compatibility`
			if sv, ok := gSysVarsDefs[varName]; ok {
				var val interface{}
				if val, err = sv.GetType().ConvertFromString(varValue); err != nil {
					return
				}
				if isTransactionIsolationSystemVariable(varName) {
					if varName == transactionIsolationSystemVariable {
						canonicalIsolationValue = val
						hasCanonicalIsolation = true
					} else {
						aliasIsolationValue = val
						hasAliasIsolation = true
					}
					continue
				}
				if isTransactionReadOnlySystemVariable(varName) {
					if varName == transactionReadOnlySystemVariable {
						canonicalReadOnlyValue = val
						hasCanonicalReadOnly = true
					} else {
						aliasReadOnlyValue = val
						hasAliasReadOnly = true
					}
					continue
				}
				gSysVars[varName] = val
			}
		}
	}

	// New writes are canonical. Preserve compatibility with old catalogs that
	// contain only tx_isolation, while making a canonical row authoritative if
	// both forms happen to exist.
	var catalogIsolationValue interface{}
	if hasCanonicalIsolation {
		catalogIsolationValue = canonicalIsolationValue
	} else if hasAliasIsolation {
		catalogIsolationValue = aliasIsolationValue
	}
	if catalogIsolationValue != nil {
		normalized, _, normalizeErr := normalizeTxnIsolationSystemValue(
			tenantCtx, ses.service, catalogIsolationValue)
		if normalizeErr != nil {
			return nil, normalizeErr
		}
		gSysVars[transactionIsolationSystemVariable] = normalized
		gSysVars[transactionIsolationSystemVariableAlias] = normalized
	}

	// New writes are canonical. Preserve compatibility with old catalogs that
	// contain only tx_read_only, while making a canonical row authoritative if
	// both forms happen to exist.
	var catalogReadOnlyValue interface{}
	if hasCanonicalReadOnly {
		catalogReadOnlyValue = canonicalReadOnlyValue
	} else if hasAliasReadOnly {
		catalogReadOnlyValue = aliasReadOnlyValue
	}
	if catalogReadOnlyValue != nil {
		gSysVars[transactionReadOnlySystemVariable] = catalogReadOnlyValue
		gSysVars[transactionReadOnlySystemVariableAlias] = catalogReadOnlyValue
	}

	return
}

func (ses *Session) refreshGlobalSysVars(ctx context.Context, bh BackgroundExec) (err error) {
	var sv *SystemVariables
	if sv, err = GSysVarsMgr.Get(ses.GetTenantInfo().TenantID, ses, ctx, bh); err != nil {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.gSysVars = sv
	return
}

func (ses *Session) GetPrivilege() *privilege {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.priv
}

func (ses *Session) SetPrivilege(priv *privilege) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.priv = priv
}

func (ses *Session) SetDDLOwnerRoleID(roleID uint32) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.ddlOwnerRoleID = roleID
}

func (ses *Session) GetDDLOwnerRoleID() uint32 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.ddlOwnerRoleID
}

func (ses *Session) ClearDDLOwnerRoleID() {
	ses.SetDDLOwnerRoleID(0)
}

func (ses *Session) SetFromRealUser(b bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.fromRealUser = b
}

func (ses *Session) GetFromRealUser() bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.fromRealUser
}

// getCNLabels returns requested CN labels.
func (ses *Session) getCNLabels() map[string]string {
	return ses.requestLabel
}

func (ses *Session) SetNewResponse(category int, affectedRows uint64, cmd int, d interface{}, isLastStmt bool) *Response {
	// If the stmt has next stmt, should add SERVER_MORE_RESULTS_EXISTS to the server status.
	var resp *Response
	serverStatus := ses.GetTxnHandler().GetServerStatus()
	warnings := ses.warningCount()
	if !isLastStmt {
		resp = NewResponse(category, affectedRows, 0, warnings,
			serverStatus|SERVER_MORE_RESULTS_EXISTS, cmd, d)
	} else {
		resp = NewResponse(category, affectedRows, 0, warnings, serverStatus, cmd, d)
	}
	return resp
}

// StatusSession implements the queryservice.Session interface.
func (ses *Session) StatusSession() *status.Session {
	var (
		accountName string
		userName    string
		roleName    string
	)

	accountName, userName, roleName = getUserProfile(ses.GetTenantInfo())
	//if the query is processing, the end time is invalid.
	//we can not clear the session info under this condition.
	if !ses.GetQueryInProgress() {
		endAt := ses.GetQueryEnd()
		//if the current time is more than 3 second after the query end time, the session is timeout.
		//we clear the session statement info
		//for issue 11976
		if time.Since(endAt) > 3*time.Second {
			return &status.Session{
				NodeID:        ses.getRoutineManager().baseService.ID(),
				ConnID:        ses.GetConnectionID(),
				SessionID:     ses.GetUUIDString(),
				Account:       accountName,
				User:          userName,
				Host:          ses.getRoutineManager().baseService.SQLAddress(),
				DB:            ses.GetDatabaseName(),
				SessionStart:  ses.GetSessionStart(),
				Command:       "",
				Info:          "",
				TxnID:         uuid2Str(ses.GetTxnId()),
				StatementID:   "",
				StatementType: "",
				QueryType:     "",
				SQLSourceType: "",
				QueryStart:    time.Time{},
				ClientHost:    ses.clientAddr,
				Role:          roleName,
				FromProxy:     ses.fromProxy,
				ProxyHost:     ses.proxyAddr,
			}
		}
	}
	return &status.Session{
		NodeID:        ses.getRoutineManager().baseService.ID(),
		ConnID:        ses.GetConnectionID(),
		SessionID:     ses.GetUUIDString(),
		Account:       accountName,
		User:          userName,
		Host:          ses.getRoutineManager().baseService.SQLAddress(),
		DB:            ses.GetDatabaseName(),
		SessionStart:  ses.GetSessionStart(),
		Command:       ses.GetCmd().String(),
		Info:          ses.GetSqlOfStmt(),
		TxnID:         uuid2Str(ses.GetTxnId()),
		StatementID:   ses.GetStmtId().String(),
		StatementType: ses.GetStmtType(),
		QueryType:     ses.GetQueryType(),
		SQLSourceType: ses.GetSqlSourceType(),
		QueryStart:    ses.GetQueryStart(),
		ClientHost:    ses.clientAddr,
		Role:          roleName,
		FromProxy:     ses.fromProxy,
		ProxyHost:     ses.proxyAddr,
	}
}

// getStatusAfterTxnIsEnded
// !!! only used after the txn is ended.
// it may be called in the active txn. so, we
func (ses *Session) getStatusAfterTxnIsEnded() uint16 {
	return extendStatus(ses.GetTxnHandler().GetServerStatus())
}

func uuid2Str(uid uuid.UUID) string {
	if bytes.Equal(uid[:], dumpUUID[:]) {
		return ""
	}
	return strings.ReplaceAll(uid.String(), "-", "")
}

func (ses *Session) SetSessionRoutineStatus(status string) error {
	var err error
	if status == tree.AccountStatusRestricted.String() {
		ses.getRoutine().setResricted(true)
	} else if status == tree.AccountStatusSuspend.String() {
		ses.getRoutine().setResricted(false)
	} else if status == tree.AccountStatusOpen.String() {
		ses.getRoutine().setResricted(false)
	} else {
		err = moerr.NewInternalErrorNoCtxf("SetSessionRoutineStatus have invalid status : %s", status)
	}
	return err
}

func (ses *Session) getCleanupContext() context.Context {
	if txnHandler := ses.GetTxnHandler(); txnHandler != nil {
		if ctx := txnHandler.GetTxnCtx(); ctx != nil {
			return ctx
		}
	}
	return context.Background()
}

// inheritPhysicalConnection copies only metadata owned by the authenticated
// transport. Identity and session-scoped SQL state are intentionally excluded.
func (ses *Session) inheritPhysicalConnection(prev *Session) {
	ses.uuid = prev.uuid
	ses.fromRealUser = prev.fromRealUser
	ses.rm = prev.rm
	ses.rt = prev.rt
	ses.requestLabel = make(map[string]string, len(prev.requestLabel))
	for key, value := range prev.requestLabel {
		ses.requestLabel[key] = value
	}
	ses.connType = prev.connType
	ses.timestampMap = make(map[TS]time.Time, len(prev.timestampMap))
	for key, value := range prev.timestampMap {
		ses.timestampMap[key] = value
	}
	ses.fromProxy = prev.fromProxy
	ses.clientAddr = prev.clientAddr
	ses.proxyAddr = prev.proxyAddr
}

// resetWith rebuilds the candidate session from the account-global snapshot
// and optionally lets the caller publish connection-specific state before the
// previous generation is retired. Keeping that hook before prepareForReset makes
// a failed candidate initialization leave the live session untouched.
func (ses *Session) resetWith(ctx context.Context, prev *Session, beforeClose func() error) error {
	if ses == nil || prev == nil {
		return nil
	}
	// update information in the new session.
	ses.tenant = prev.tenant.Copy()
	ses.accountId = prev.accountId
	if prev.executionAccount.Load() != nil {
		ses.accountId = sysAccountID
	}
	ses.label = make(map[string]string, len(prev.label))
	for k, v := range prev.label {
		ses.label[k] = v
	}
	ses.inheritPhysicalConnection(prev)

	// Initialize the unpublished generation from the account's current global
	// defaults. This deliberately does not copy the old session variables or
	// their derived runtime state (for example time_zone).
	initCtx := ctx
	if initCtx == nil {
		initCtx = context.Background()
	}
	if tenant := ses.GetTenantInfo(); tenant != nil {
		initCtx = defines.AttachAccount(
			initCtx,
			tenant.GetTenantID(),
			tenant.GetUserID(),
			tenant.GetDefaultRoleID(),
		)
	}
	prev.mu.Lock()
	globalVars := prev.gSysVars
	prev.mu.Unlock()
	var err error
	if globalVars != nil {
		err = ses.initSystemVariablesFromGlobal(initCtx, globalVars)
	} else {
		// This fallback is for internal or partially initialized sessions. Normal
		// authenticated sessions already retain the account-global snapshot.
		bh := ses.GetBackgroundExec(initCtx)
		err = ses.InitSystemVariables(initCtx, bh)
		bh.Close()
	}
	if err != nil {
		return err
	}
	if beforeClose != nil {
		if err = beforeClose(); err != nil {
			return err
		}
	}

	return prev.prepareForReset(ctx)
}

// errSessionResetConnectionMustClose marks an error after the old session
// generation has changed state. The MySQL connection must not be reused: an
// ERR response alone cannot restore physical temporary-table state.
var errSessionResetConnectionMustClose = moerr.NewInternalErrorNoCtx("session reset must close connection")

// prepareForReset rolls back the old transaction and removes temporary tables
// while the old session still represents the connection in session inventories.
func (ses *Session) prepareForReset(ctx context.Context) error {
	// rollback the transactions in the old session.
	rollbackCtx := ses.getCleanupContext()
	if ctx != nil {
		cancelCtx, cancel := context.WithCancelCause(rollbackCtx)
		stopCancel := context.AfterFunc(ctx, func() {
			cancel(context.Cause(ctx))
		})
		defer func() {
			stopCancel()
			cancel(nil)
		}()
		rollbackCtx = cancelCtx
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
	}
	tempExecCtx := ExecCtx{
		reqCtx: rollbackCtx,
		ses:    ses,
		txnOpt: FeTxnOption{byRollback: true},
	}
	err := ses.GetTxnHandler().rollbackWithContext(rollbackCtx, &tempExecCtx)
	tempExecCtx.Close()
	if err != nil {
		ses.Error(rollbackCtx, "failed to rollback txn",
			zap.Error(err))
		// rollbackUnsafe invalidates the transaction handle even when the
		// storage rollback fails or its context expires. The old generation is
		// therefore no longer an untouched, reusable session: fail closed just
		// as we do after a partially completed temporary-table cleanup.
		return errors.Join(err, errSessionResetConnectionMustClose)
	}
	if ctx != nil {
		if cause := context.Cause(ctx); cause != nil {
			return errors.Join(cause, errSessionResetConnectionMustClose)
		}
	}
	// Internal SQL execution requires a bounded context. The transaction cleanup
	// context intentionally outlives request contexts and therefore has no
	// deadline of its own, so carry the reset deadline across when one exists and
	// otherwise use the same safety bound as asynchronous disconnect cleanup.
	tempCleanupCtx := rollbackCtx
	var tempCleanupCancel context.CancelFunc
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			tempCleanupCtx, tempCleanupCancel = context.WithDeadline(rollbackCtx, deadline)
		}
	}
	if tempCleanupCancel == nil {
		tempCleanupCtx, tempCleanupCancel = context.WithTimeout(rollbackCtx, time.Minute)
	}
	defer tempCleanupCancel()
	if err = ses.resetTempTables(tempCleanupCtx); err != nil {
		ses.Error(tempCleanupCtx, "failed to drop temporary tables during session reset",
			zap.Error(err))
		return errors.Join(err, errSessionResetConnectionMustClose)
	}
	return nil
}

func commitAfterMigrate(ses *Session, err error) error {
	return nil
}

type dbMigration struct {
	db       string
	commitFn func(*Session, error) error
}

func newDBMigration(db string) *dbMigration {
	return &dbMigration{
		db:       db,
		commitFn: commitAfterMigrate,
	}
}

func (d *dbMigration) Migrate(ctx context.Context, ses *Session) error {
	ses.EnterFPrint(FPMigrateDB)
	defer ses.ExitFPrint(FPMigrateDB)
	if d.db == "" {
		// The destination may still have the database from the login packet.
		ses.SetDatabaseName("")
		return nil
	}
	tempExecCtx := &ExecCtx{
		reqCtx:      ctx,
		inMigration: true,
		ses:         ses,
	}
	defer tempExecCtx.Close()
	return doComQuery(ses, tempExecCtx, &UserInput{sql: "use " + sqlquote.Ident(d.db)})
}

type prepareStmtMigration struct {
	name       string
	sql        string
	paramTypes []byte
	commitFn   func(*Session, error) error
}

func quotePrepareStmtName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func newPrepareStmtMigration(name string, sql string, paramTypes []byte) *prepareStmtMigration {
	return &prepareStmtMigration{
		name:       name,
		sql:        sql,
		paramTypes: paramTypes,
		commitFn:   commitAfterMigrate,
	}
}

func (p *prepareStmtMigration) Migrate(ctx context.Context, ses *Session) error {
	ses.EnterFPrint(FPMigratePrepareStmt)
	defer ses.ExitFPrint(FPMigratePrepareStmt)
	if !strings.HasPrefix(strings.ToLower(p.sql), "prepare") {
		p.sql = fmt.Sprintf("prepare %s from %s", quotePrepareStmtName(p.name), p.sql)
	}
	// The exported SQL may already contain a materialized rewrite hint from
	// the source session. The target cannot prove that hint represents its
	// current policy, so refuse to replay it rather than stamping the old AST
	// with a new generation. The authoritative export path rejects untagged
	// handles; this guard protects direct replay too.
	innerSQL, err := extractPrepareStmtSQL(ctx, p.sql, sessionSQLModeForParser(ses))
	if err != nil {
		return err
	}
	if _, ok := leadingHintContent(innerSQL); ok {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	tempExecCtx := &ExecCtx{
		reqCtx:            ctx,
		inMigration:       true,
		ses:               ses,
		executeParamTypes: p.paramTypes,
	}
	var migrationEpoch *authorizationEpoch
	tempExecCtx.reqCtx, migrationEpoch = beginAuthorizationEpoch(ctx, ses, tempExecCtx)
	defer migrationEpoch.end()
	policy, err := captureRewritePolicy(tempExecCtx.reqCtx, ses)
	if err != nil {
		return err
	}
	defer tempExecCtx.Close()
	return doComQuery(ses, tempExecCtx, &UserInput{
		sql:           p.sql,
		rewritePolicy: policy,
	})
}

type migrateTempTableExec func(sql string) error

// isStaleTempTableMigrationError identifies only catalog errors that prove a
// migration entry cannot be cloned: the database was dropped, or its source
// physical relation was dropped and the database was subsequently recreated.
// Other clone errors remain fatal so a target problem is never mistaken for
// stale source state.
func isStaleTempTableMigrationError(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrBadDB) ||
		moerr.IsMoErrCode(err, moerr.ErrNoSuchTable)
}

func migrateTempTables(
	ctx context.Context,
	ses *Session,
	tables []*query.MigrateTempTable,
	exec migrateTempTableExec,
) error {
	seen := make(map[string]struct{}, len(tables))
	for _, table := range tables {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if table == nil || table.Database == "" || table.Alias == "" ||
			table.PhysicalName == "" || !defines.IsTempTableName(table.PhysicalName) {
			return moerr.NewInternalError(ctx, "invalid temporary-table migration snapshot")
		}
		key := table.Database + "\x00" + table.Alias
		if _, ok := seen[key]; ok {
			return moerr.NewInternalErrorf(ctx,
				"duplicate temporary-table migration entry for %s.%s",
				table.Database, table.Alias)
		}
		seen[key] = struct{}{}
	}

	for i, table := range tables {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		// Resolve the source physical relation through a short, internal alias.
		// The destination uses its original logical alias and therefore receives
		// a physical name owned by the target session. The temporary source alias
		// is always removed before this function returns, so a failed migration
		// can close the target without dropping the source session's table.
		sourceAlias := fmt.Sprintf("__mo_migrate_source_%d", i)
		for suffix := 0; ; suffix++ {
			_, exists := ses.GetTempTable(table.Database, sourceAlias)
			if !exists && sourceAlias != table.Alias {
				break
			}
			sourceAlias = fmt.Sprintf("__mo_migrate_source_%d_%d", i, suffix+1)
		}
		ses.addTempTableWithIdentity(
			table.Database, sourceAlias, table.PhysicalName, true, "", "")
		sql := "CREATE TEMPORARY TABLE " +
			sqlquote.QualifiedIdent(table.Database, table.Alias) + " CLONE " +
			sqlquote.QualifiedIdent(table.Database, sourceAlias)
		err := func() error {
			defer ses.removeTempTable(table.Database, sourceAlias, "", "")
			return exec(sql)
		}()
		if err != nil {
			if isStaleTempTableMigrationError(err) {
				// DROP DATABASE can originate from a different session, leaving
				// this session's local alias map stale. The catalog error proves
				// that this entry has no source relation to preserve; discard just
				// this entry and continue migrating the usable session state.
				continue
			}
			return moerr.AttachCause(ctx, err)
		}
		targetName, ok := ses.GetTempTable(table.Database, table.Alias)
		if !ok || targetName == table.PhysicalName {
			if ok {
				// Never let target-session cleanup claim the source physical
				// relation, even if a faulty clone path registered it directly.
				ses.removeTempTable(table.Database, table.Alias, "", "")
			}
			return moerr.NewInternalErrorf(ctx,
				"temporary table %s.%s was not cloned into the target session",
				table.Database, table.Alias)
		}
	}
	if len(tables) > 0 {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		// Raw compatibility replay may already have restored autocommit=0 on
		// the target. Migration is admitted only at a client transaction
		// boundary, so commit the internal clone batch and leave the restored
		// autocommit mode with no target-only transaction in progress.
		if err := exec("COMMIT"); err != nil {
			return moerr.AttachCause(ctx, err)
		}
	}
	return nil
}

// migrationPrincipal snapshots the identity used for authorization. SET ROLE
// updates DefaultRoleID and DefaultRole on the authenticated TenantInfo.
func (ti *TenantInfo) migrationPrincipal() query.MigrateSessionPrincipal {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return query.MigrateSessionPrincipal{
		AccountID:       ti.TenantID,
		UserID:          ti.UserID,
		PrimaryRoleID:   ti.DefaultRoleID,
		PrimaryRoleName: ti.DefaultRole,
	}
}

// verifyMigrationPrincipal never rebinds authentication or imports session state.
// Callers hold the routine operation lease while inspecting its session.
func verifyMigrationPrincipal(ctx context.Context, ses *Session, principal *query.MigrateSessionPrincipal) error {
	if ctx != nil {
		if err := context.Cause(ctx); err != nil {
			return err
		}
	}
	if ses == nil || principal == nil || principal.PrimaryRoleName == "" {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	tenant := ses.GetTenantInfo()
	if tenant == nil || tenant.migrationPrincipal() != *principal {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	return nil
}

func Migrate(ctx context.Context, ses *Session, req *query.MigrateConnToRequest) error {
	if req == nil {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	if err := verifyMigrationPrincipal(ctx, ses, req.Principal); err != nil {
		return err
	}
	if req.VerifyPrincipalOnly {
		return nil
	}

	ses.EnterFPrint(FPMigrate)
	defer ses.ExitFPrint(FPMigrate)

	if ctx == nil {
		ctx = ses.GetTxnHandler().GetTxnCtx()
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if !req.LastInsertIDExported {
		// A missing marker means the source or Proxy could not provide an
		// authoritative value. Do not turn that absence into a zero on the
		// target session.
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	for _, prepared := range req.PrepareStmts {
		if prepared == nil || prepared.RequiredProtocolVersion < 0 {
			return moerr.NewInvalidInput(ctx, "invalid prepared statement migration contract")
		}
		if prepared.RequiredProtocolVersion > currentProtocolVersion(ses.proc) {
			return moerr.NewNotSupportedf(ctx, "prepared statement migration requires protocol version %d", prepared.RequiredProtocolVersion)
		}
	}
	parameters := getPu(ses.GetService()).SV
	// USE and PREPARE are replayed as internal statements and update ROW_COUNT().
	// Restore the source session values after all replay work has finished.
	defer restoreRowCount(ses, ses.GetProc(), req.LastAffectedRows)
	defer func() {
		ses.SetLastInsertID(req.LastInsertID)
		if proc := ses.GetProc(); proc != nil {
			proc.SetLastInsertID(req.LastInsertID)
		}
		ses.SetLastFoundRows(req.FoundRows)
		if proc := ses.GetProc(); proc != nil {
			proc.SetFoundRows(req.FoundRows)
		}
	}()
	// Migration work is bounded by both its caller/lifecycle context and the
	// configured session timeout.
	cancelRequestCtx, cancelRequestFunc := context.WithTimeoutCause(ctx, parameters.SessionTimeout.Duration, moerr.CauseMigrate)
	defer cancelRequestFunc()
	ses.UpdateDebugString()
	tenant := ses.GetTenantInfo()
	if ses.proc != nil {
		ses.proc.Base.SessionInfo.ConnectionID = uint64(req.ConnID)
		if tenant != nil {
			ses.proc.Base.SessionInfo.Account = tenant.GetTenant()
		}
	}
	nodeCtx := cancelRequestCtx
	rm := ses.getRoutineManager()
	if rm != nil && rm.baseService != nil {
		nodeCtx = context.WithValue(cancelRequestCtx, defines.NodeIDKey{}, rm.baseService.ID())
	}
	migrationCtx := defines.AttachAccount(nodeCtx, tenant.GetTenantID(), tenant.GetUserID(), tenant.GetDefaultRoleID())

	accountID, err := defines.GetAccountId(migrationCtx)

	if err != nil {
		ses.Errorf(migrationCtx, "failed to get account ID: %v", err)
		return err
	}
	userID := defines.GetUserId(migrationCtx)
	ses.Infof(migrationCtx, "do migration on connection %d, db: %s, account id: %d, user id: %d",
		req.ConnID, req.DB, accountID, userID)
	if len(req.UserLevelLocks) > 0 {
		return moerr.NewInternalError(ctx, "cannot migrate connection while user-level locks are held")
	}

	dbm := newDBMigration(req.DB)
	if err := dbm.Migrate(migrationCtx, ses); err != nil {
		if cause := context.Cause(migrationCtx); cause != nil {
			return cause
		}
		return err
	}
	if len(req.UserDefinedVars) > 0 && !req.UserDefinedVarsExported {
		return moerr.NewInternalError(ctx, "user variables were provided without a typed migration snapshot")
	}
	var userVars map[string]*UserDefinedVar
	if req.UserDefinedVarsExported {
		if currentProtocolVersion(ses.proc) < defines.MORPCVersion22 {
			return moerr.NewInternalError(ctx, "typed user-variable migration requires protocol version 22")
		}
		var err error
		userVars, err = decodeUserDefinedVars(
			migrationCtx, req.UserDefinedVars, req.UserDefinedVarsReplayable)
		if err != nil {
			return err
		}
	}
	var systemVars []migratedSystemVariable
	if req.SystemVariablesExported {
		if currentProtocolVersion(ses.proc) < defines.MORPCVersion22 {
			return moerr.NewInternalError(ctx, "typed system-variable migration requires protocol version 22")
		}
		var err error
		systemVars, err = decodeSessionSystemVars(migrationCtx, req.SystemVariables)
		if err != nil {
			return err
		}
	}
	if len(req.TempTables) > 0 {
		if currentProtocolVersion(ses.proc) < defines.MORPCVersion38 {
			return moerr.NewInternalError(ctx,
				"temporary-table migration requires protocol version 38")
		}
		// Clone before typed system-variable restoration. migrateTempTables also
		// commits explicitly because Proxy compatibility replay may already have
		// restored autocommit=0 on the target.
		if err := migrateTempTables(
			migrationCtx,
			ses,
			req.TempTables,
			func(sql string) error {
				tempExecCtx := &ExecCtx{
					reqCtx: migrationCtx, inMigration: true, ses: ses,
				}
				defer tempExecCtx.Close()
				return doComQuery(ses, tempExecCtx, &UserInput{sql: sql})
			},
		); err != nil {
			return err
		}
	}
	if req.UserDefinedVarsExported {
		ses.installUserDefinedVars(userVars)
	}
	if req.SystemVariablesExported {
		for _, variable := range systemVars {
			if variable.nextTransaction {
				isolation, err := txnIsolationFromSystemValue(migrationCtx, variable.value)
				if err != nil {
					return err
				}
				txnHandler := ses.GetTxnHandler()
				if txnHandler == nil {
					return moerr.NewInternalError(migrationCtx, "transaction handler is not initialized")
				}
				if err := txnHandler.setNextTxnIsolation(migrationCtx, isolation, false); err != nil {
					return moerr.AttachCause(migrationCtx, err)
				}
				ses.markMigrationSystemVarReplayable(
					migrationNextTxnIsolationKey, req.SystemVariablesReplayable)
				continue
			}
			if err := ses.restoreSessionSysVar(migrationCtx, variable.name, variable.value); err != nil {
				return moerr.AttachCause(migrationCtx, err)
			}
			ses.markMigrationSystemVarReplayable(variable.name, req.SystemVariablesReplayable)
			if variable.runtimeValuePresent {
				ses.applySessionSysVarSideEffects(variable.name, variable.runtimeValue)
			} else {
				ses.applySessionSysVarSideEffects(variable.name, variable.value)
			}
			// The typed snapshot carries only the final value. Invalidate for
			// both cache-control variables so a source toggle (0->1 or 1->0)
			// cannot leave stale target entries after migration.
			if variable.name == "clear_privilege_cache" || variable.name == "enable_privilege_cache" {
				ses.InvalidatePrivilegeCache()
			}
		}
	} else {
		for _, stmt := range req.SetVarStmts {
			tempExecCtx := &ExecCtx{reqCtx: migrationCtx, inMigration: true, ses: ses}
			err := doComQuery(ses, tempExecCtx, &UserInput{sql: stmt})
			tempExecCtx.Close()
			if err != nil {
				return moerr.AttachCause(migrationCtx, err)
			}
		}
	}

	// PREPARE binds unqualified names against the compiler's database.
	// Neither that binding nor DATABASE() may drift from the exported DB.
	if ses.GetDatabaseName() != req.DB || ses.GetTxnCompileCtx().GetDatabase() != req.DB {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	var maxStmtID uint32
	for _, p := range req.PrepareStmts {
		if p == nil {
			continue
		}
		pm := newPrepareStmtMigration(p.Name, p.SQL, p.ParamTypes)
		if err := pm.Migrate(migrationCtx, ses); err != nil {
			return moerr.AttachCause(migrationCtx, err)
		}
		id := parsePrepareStmtID(p.Name)
		if id > maxStmtID {
			maxStmtID = id
		}
	}
	if maxStmtID > 0 {
		ses.SetLastStmtID(maxStmtID)
	}
	if cause := context.Cause(migrationCtx); cause != nil {
		return cause
	}
	// Internal statements commit their work under forced autocommit. Restore
	// the idle client's masks before a command such as PING reads them.
	autocommit, err := autocommitValue(ses)
	if err != nil {
		return moerr.AttachCause(migrationCtx, err)
	}
	ses.GetTxnHandler().restoreIdleAutocommit(autocommit)
	return nil
}

func (ses *Session) applySessionSysVarSideEffects(name string, value interface{}) {
	var boolVal SystemVariableBoolType
	switch strings.ToLower(name) {
	case "runtime_filter_limit_in", "runtime_filter_limit_bloom_filter":
		moruntime.ServiceRuntime(ses.service).SetGlobalVariables(strings.ToLower(name), value)
	case "disable_agg_statement":
		ses.disableAgg = boolVal.IsTrue(value)
	case "clear_privilege_cache":
		if boolVal.IsTrue(value) {
			if cache := ses.GetPrivilegeCache(); cache != nil {
				cache.invalidate()
			}
		}
	case "enable_privilege_cache":
		if !boolVal.IsTrue(value) {
			if cache := ses.GetPrivilegeCache(); cache != nil {
				cache.invalidate()
			}
		}
	}
}

func (ses *Session) GetLogger() SessionLogger {
	return ses
}

func (ses *Session) GetSessId() uuid.UUID {
	if ses == nil {
		return uuid.UUID{}
	}
	return uuid.UUID(ses.GetUUID())
}

func (ses *Session) GetLogLevel() zapcore.Level {
	if ses == nil {
		return zap.InfoLevel
	}
	return ses.logLevel
}

func (ses *Session) initLogger() {
	ses.loggerOnce.Do(func() {
		if ses.logger == nil {
			ses.logger = getLogger(ses.service)
		}
		config := logutil.GetDefaultConfig()
		ses.logLevel = config.GetLevel().Level()
	})
}

// log do logging.
// Please keep it called by Session.Info/Error/Debug/Warn/Fatal/Panic.
// PS: This func must be lock free. DO NOT use Session.mu.
func (ses *Session) log(ctx context.Context, level zapcore.Level, msg string, fields ...zap.Field) {
	if ses == nil {
		return
	}
	ses.initLogger()
	if ses.logLevel.Enabled(level) {
		fields = append(fields, zap.String("session_info", ses.debugStr)) // not use ses.GetDebugStr() because this func may be locked.
		if ses.tenant != nil {
			fields = append(fields, zap.String("role", ses.tenant.GetDefaultRole()))
		}
		fields = appendSessionField(fields, ses)
		fields = appendTraceField(fields, ctx)
		ses.logger.Log(msg, log.DefaultLogOptions().WithLevel(level).AddCallerSkip(2), fields...)
	}
}

func (ses *Session) logf(ctx context.Context, level zapcore.Level, format string, args ...any) {
	if ses == nil {
		return
	}
	ses.initLogger()
	if ses.logLevel.Enabled(level) {
		fields := make([]zap.Field, 0, 5)
		fields = append(fields, zap.String("session_info", ses.debugStr))
		if ses.tenant != nil {
			fields = append(fields, zap.String("role", ses.tenant.GetDefaultRole()))
		}
		fields = appendSessionField(fields, ses)
		fields = appendTraceField(fields, ctx)
		ses.logger.Log(fmt.Sprintf(format, args...), log.DefaultLogOptions().WithLevel(level).AddCallerSkip(2), fields...)
	}
}

func (ses *Session) Info(ctx context.Context, msg string, fields ...zap.Field) {
	ses.log(ctx, zap.InfoLevel, msg, fields...)
}

func (ses *Session) Error(ctx context.Context, msg string, fields ...zap.Field) {
	ses.log(ctx, zap.ErrorLevel, msg, fields...)
}

func (ses *Session) Warn(ctx context.Context, msg string, fields ...zap.Field) {
	ses.log(ctx, zap.WarnLevel, msg, fields...)
}

func (ses *Session) Fatal(ctx context.Context, msg string, fields ...zap.Field) {
	ses.log(ctx, zap.FatalLevel, msg, fields...)
}

func (ses *Session) Debug(ctx context.Context, msg string, fields ...zap.Field) {
	ses.log(ctx, zap.DebugLevel, msg, fields...)
}

func (ses *Session) LogDebug() bool {
	if ses == nil {
		return false
	}
	ses.initLogger()
	return ses.logLevel.Enabled(zap.DebugLevel)
}

func (ses *Session) Infof(ctx context.Context, format string, args ...any) {
	ses.logf(ctx, zap.InfoLevel, format, args...)
}
func (ses *Session) Errorf(ctx context.Context, format string, args ...any) {
	ses.logf(ctx, zap.ErrorLevel, format, args...)
}

func (ses *Session) Warnf(ctx context.Context, format string, args ...any) {
	ses.logf(ctx, zap.WarnLevel, format, args...)
}

func (ses *Session) Fatalf(ctx context.Context, format string, args ...any) {
	ses.logf(ctx, zap.FatalLevel, format, args...)
}

func (ses *Session) Debugf(ctx context.Context, format string, args ...any) {
	ses.logf(ctx, zap.DebugLevel, format, args...)
}

func appendTraceField(fields []zap.Field, ctx context.Context) []zap.Field {
	if sc := trace.SpanFromContext(ctx).SpanContext(); !sc.IsEmpty() {
		fields = append(fields, trace.ContextField(ctx))
	}
	return fields
}

func whetherNeedCheckExpired(ctx context.Context, ses *Session) (int, error) {
	var (
		defaultPasswordLifetime int
		err                     error
	)
	defaultPasswordLifetime, err = getPasswordLifetime(ctx, ses)
	if err != nil {
		return 0, err
	}
	return defaultPasswordLifetime, nil
}

func checkPasswordExpired(defPwdLifeTime int, lastChangedTime string) (bool, error) {
	var (
		err         error
		lastChanged time.Time
	)

	if defPwdLifeTime <= 0 {
		return false, nil
	}

	// get the last password change time as utc time
	lastChanged, err = time.ParseInLocation("2006-01-02 15:04:05", lastChangedTime, time.UTC)
	if err != nil {
		return false, err
	}

	// get the current time as utc time
	now := time.Now().UTC()
	if lastChanged.AddDate(0, 0, defPwdLifeTime).Before(now) {
		return true, nil
	}

	return false, nil
}

func getPasswordLifetime(ctx context.Context, ses *Session) (int, error) {
	value, err := ses.GetGlobalSysVar(DefaultPasswordLifetime)
	if err != nil {
		return 0, err
	}

	lifetime, ok := value.(int64)
	if !ok {
		return 0, moerr.NewInternalErrorf(ctx, "invalid value for %s", DefaultPasswordLifetime)
	}

	return int(lifetime), nil
}

func checkLockTimeExpired(ctx context.Context, ses *Session, lockTime string) (bool, error) {
	var (
		maxDelay int64
		err      error
		lt       time.Time
	)

	// get the lock time as utc time
	lt, err = time.ParseInLocation("2006-01-02 15:04:05", lockTime, time.UTC)
	if err != nil {
		return false, err
	}

	// get the max connection delay
	maxDelay, err = getLoginMaxDelay(ctx, ses)
	if err != nil {
		return false, err
	}

	// get the current time as utc time
	now := time.Now().UTC()
	if lt.Add(time.Duration(maxDelay) * time.Millisecond).After(now) {
		return false, nil
	}

	return true, nil
}

func getLoginAttempts(ctx context.Context, ses *Session) (int64, error) {
	value, err := ses.GetGlobalSysVar(ConnectionControlFailedConnectionsThreshold)
	if err != nil {
		return 0, err
	}

	attempts, ok := value.(int64)
	if !ok {
		return 0, moerr.NewInternalErrorf(ctx, "invalid value for %s", ConnectionControlFailedConnectionsThreshold)
	}

	return attempts, nil
}

func getLoginMaxDelay(ctx context.Context, ses *Session) (int64, error) {
	value, err := ses.GetGlobalSysVar(ConnectionControlMaxConnectionDelay)
	if err != nil {
		return 0, err
	}

	delay, ok := value.(int64)
	if !ok {
		return 0, moerr.NewInternalErrorf(ctx, "invalid value for %s", ConnectionControlMaxConnectionDelay)
	}

	return delay, nil
}

func whetherNeedCheckLoginAttempts(ctx context.Context, ses *Session) (bool, error) {
	var (
		loginMaxTimes int64
		err           error
		loginMaxDelay int64
	)
	loginMaxTimes, err = getLoginAttempts(ctx, ses)
	if err != nil {
		return false, err
	}

	loginMaxDelay, err = getLoginMaxDelay(ctx, ses)
	if err != nil {
		return false, err
	}
	return loginMaxTimes > 0 && loginMaxDelay > 0, nil
}

func setUserUnlock(ctx context.Context, userID int64, bh BackgroundExec) error {
	var (
		sql string
		err error
	)
	sql = fmt.Sprintf(`update mo_catalog.mo_user set status = "%s", login_attempts = 0 where user_id = %d;`, userStatusUnlock, userID)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	return nil
}

func increaseLoginAttempts(ctx context.Context, userID int64, bh BackgroundExec) error {
	var (
		sql string
		err error
	)
	sql = fmt.Sprintf(`update mo_catalog.mo_user set login_attempts = login_attempts + 1 where user_id = %d;`, userID)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	return nil
}

func updateLockTime(ctx context.Context, userID int64, bh BackgroundExec) error {
	var (
		sql string
		err error
	)
	sql = fmt.Sprintf(`update mo_catalog.mo_user set lock_time = utc_timestamp() where user_id = %d;`, userID)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	return nil
}

func setUserLock(ctx context.Context, userID int64, bh BackgroundExec) error {
	var (
		sql string
		err error
	)
	sql = fmt.Sprintf(`update mo_catalog.mo_user set status = "%s", login_attempts = login_attempts + 1, lock_time = utc_timestamp() where user_id = %d;`, userStatusLock, userID)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	return nil
}

func whetherNeedToCheckIp(ses *Session) (bool, error) {
	var (
		ValidnodeVal interface{}
		err          error
	)
	ValidnodeVal, err = ses.GetGlobalSysVar(ValidnodeChecking)
	if err != nil {
		return false, err
	}

	validatePasswordConfig, ok := ValidnodeVal.(int8)
	if !ok || validatePasswordConfig != 1 {
		return false, nil
	}

	return true, nil
}

func whetherValidIpInInvitedNodes(ctx context.Context, ses *Session, clientAddr string) error {
	var (
		invitedNodesVal interface{}
		err             error
		ip              string
	)

	invitedNodesVal, err = ses.GetGlobalSysVar(InvitedNodes)
	if err != nil {
		return err
	}
	invitedNodes, ok := invitedNodesVal.(string)
	if !ok {
		return moerr.NewInternalErrorf(ctx, "invalid value for %s", InvitedNodes)
	}

	// get the ip address of the client
	ip, _, err = net.SplitHostPort(clientAddr)
	if err != nil {
		return err
	}

	return checkValidIpInInvitedNodes(ctx, invitedNodes, ip)
}
