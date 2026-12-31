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
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	db_holder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	MaxPrepareNumberInOneSession atomic.Uint32
)

func currentProtocolVersion(proc *process.Process) int64 {
	if proc == nil {
		return defines.MORPCLatestVersion
	}
	value, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.MOProtocolVersion)
	if !ok {
		return defines.MORPCVersion4
	}
	version, ok := value.(int64)
	if !ok {
		return defines.MORPCVersion4
	}
	return version
}

func init() {
	MaxPrepareNumberInOneSession.Store(100000)
}

// TODO: this variable should be configure by set variable
const MoDefaultErrorCount = 64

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
	// The authenticated tenant remains the owner of the connection.
	executionAccount       atomic.Pointer[executionAccount]
	accountRollbackPending atomic.Bool
	feSessionImpl
	showFields atomic.Uint64

	logger     *log.MOLogger
	logLevel   zapcore.Level
	loggerOnce sync.Once

	//cmd from the client
	cmd CommandType

	// Protected by mu. SHOW reports the current command or idle interval, while
	// the legacy session snapshot keeps its post-query grace period.
	processListSince  time.Time
	processListActive bool
	processListInfo   string

	// the process of the session
	proc *process.Process

	isInternal bool

	data            [][]interface{}
	ep              *ExportConfig
	showStmtType    ShowStatementType
	userDefinedVars map[string]*UserDefinedVar
	// The proxy journals only standalone SETs and cannot reproduce a
	// DEFAULT resolved on this session. A session reset clears the pin.
	hasSessionDefault atomic.Bool
	// Records that this session explicitly assigned session timestamp so an
	// old proxy without snapshot transfer cannot replay stale SET journals.
	hasTimestampSet atomic.Bool
	// tempTables records the relationship between the temporary table created by the session and the actual table.
	// Key: database and alias, Value: realName
	tempTables map[tempTableEntry]string
	// tempTablesRev records the reverse relationship.
	// Key: database and realName, Value: database and alias
	tempTablesRev map[tempTableEntry]tempTableEntry
	// tempTableVersion changes whenever the session's temporary-table name
	// resolution changes. Prepared statements use it to invalidate plans that
	// were built against an older temporary-table mapping.
	tempTableVersion uint64
	// ALTER RENAME publishes aliases immediately to the owning transaction.
	// Rollback undoes those publications in reverse order.
	tempTableRenames map[string][]tempTableRename
	// ddlVersion changes after every successful session DDL. It covers
	// transaction-local catalog writes that are not visible in CatalogCache.
	ddlVersion atomic.Uint64
	tableLocks atomic.Pointer[explicitTableLocks]

	// The compatibility default of @@transaction_isolation does not imply
	// an override of the cluster's transaction policy.
	isolationExplicit atomic.Bool

	prepareStmts map[string]*PrepareStmt
	lastStmtId   uint32

	ddlOwnerRoleID uint32

	errInfo *errInfo

	cache             *privilegeCache
	ruleCache         *roleRuleCache                                      // nil means not loaded
	ruleCacheMu       sync.RWMutex                                        // protects ruleCache
	ruleCacheObserved [roleRuleDependencyCount]engine.TableContentVersion // guarded by ruleCacheMu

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

	mu sync.Mutex

	lastInsertID uint64

	// lastAffectedRows records the rows affected by the previous statement,
	// consumed by the ROW_COUNT() builtin. MySQL semantics: -1 after a
	// result-set statement (SELECT/SHOW...), 0 after DDL, affected rows after DML.
	lastAffectedRows int64
	// Result-set count for FOUND_ROWS(), independent of DML affected rows.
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

	p *plan.Plan

	limitResultSize float64 // MB

	curResultSize float64 // MB

	savedRowCount uint64 //count of rows saved in the query result
	queryRowCount uint64 //count of rows generated by the query

	// sentRows used to record rows it sent to client for motrace.StatementInfo.
	// If there is NO exec_plan, sentRows will be 0.
	cursorBytes atomic.Int64
	sentRows    atomic.Int64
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

	statsCache   *plan2.StatsCache
	seqCurValues map[uint64]string
	seqLastValue string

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

	disableTrace bool

	// disableAgg co-operate with RecordStatement
	// more can see Benchmark_RecordStatement_IsTrue()
	disableAgg bool

	// mysql parser
	mysqlParser mysql.MySQLParser

	// create version
	createVersion string

	// Both CHANGE USER and Proxy authenticate a replacement session before
	// publishing it.
	deferAuthRestrictedApply bool
	authStatusRecorded       bool
	authRestricted           bool
	authRestrictedEpoch      uint64
}

func (ses *Session) GetMySQLParser() *mysql.MySQLParser {
	return &ses.mysqlParser
}

func (ses *Session) InitSystemVariables(ctx context.Context, bh BackgroundExec) error {
	snapshot := &SystemVariables{}
	sv, err := GSysVarsMgr.load(ses.GetTenantInfo().TenantID, ses, ctx, bh, snapshot)
	if err != nil {
		return err
	}
	return ses.initializeLoginVariables(ctx, sv, snapshot)
}

// The authentication transaction may predate a peer's completed SET GLOBAL.
// Read the defaults once at an ordered snapshot before publishing the session.
func (ses *Session) loadCommittedLoginDefaults(ctx context.Context) error {
	ctx = defines.AttachAccountId(ctx, ses.GetTenantInfo().GetTenantID())
	ts, err := accountPolicyReadSnapshot(ctx, ses, ses.getLastCommitTS())
	if err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, readSnapshot: ts})
	defer bh.Close()
	return ses.InitSystemVariables(ctx, bh)
}

// Use one account snapshot for both the SQL variables and transaction mode.
func (ses *Session) initializeLoginVariables(ctx context.Context, sv, snapshot *SystemVariables) error {
	value := snapshot.Get("autocommit")
	if value == nil {
		value = gSysVarsDefs["autocommit"].Default
	}
	on, err := valueIsBoolTrue(value)
	if err != nil {
		return err
	}
	zone := snapshot.Get("time_zone")
	if zone == nil {
		zone = gSysVarsDefs["time_zone"].Default
	}
	if err := updateTimeZone(ctx, ses, snapshot, "time_zone", zone); err != nil {
		// Older releases persisted arbitrary strings. Keep the account
		// accessible without overwriting the administrator's catalog value.
		snapshot.Set("time_zone", "SYSTEM")
		ses.SetTimeZone(time.Local)
	}
	ses.mu.Lock()
	ses.gSysVars, ses.sesSysVars = sv, snapshot
	level := snapshot.Get("transaction_isolation")
	ses.isolationExplicit.Store(level == "READ-COMMITTED" || level == "REPEATABLE-READ")
	handler := ses.txnHandler
	ses.mu.Unlock()
	if handler != nil {
		handler.initAutocommit(on)
	}
	atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, -1)
	if v := snapshot.Get("enable_remap_hint"); v != nil {
		if on, err := valueIsBoolTrue(v); err == nil {
			ses.rewriteEnabled.Store(on)
		}
	}
	return nil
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
	return ses.setUserDefinedVarWithType(name, value, sql, ses.userDefinedVarType(value, isBin))
}

func (ses *Session) userDefinedVarType(value any, isBin bool) types.Type {
	var identity uint8
	if isBin || value == nil {
		identity = types.CharsetBinary
	} else if value, err := ses.GetSessionSysVar("collation_connection"); err == nil {
		if collation, ok := value.(string); ok {
			identity = types.TextCollationForName(collation)
		}
	}
	kind := prepareParamKindFromValue(value)
	typ := userVariableValueType(value, kind, isBin, types.Type{})
	if kind.IsString() && typ.Oid != types.T_any {
		typ.Charset = identity
	}
	return typ
}

func (ses *Session) setUserDefinedVarWithType(
	name string,
	value interface{},
	sql string,
	typ types.Type,
) error {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	name = sqlcompat.ToLower(name)
	ses.userDefinedVars[name] = newUserDefinedVar(value, sql, typ, ses.userDefinedVars[name])
	return nil
}

func newUserDefinedVar(value any, sql string, typ types.Type, previous *UserDefinedVar) *UserDefinedVar {
	if typ.Oid == types.T_any {
		if previous != nil {
			typ = previous.Type
		} else {
			typ = types.T_text.ToType()
		}
	}
	if typ.Oid == types.T_varbinary {
		typ.Charset = types.CharsetBinary
	}
	// A later assignment can make the variable NULL without changing its type.
	typ.SetNotNull(false)
	return &UserDefinedVar{Value: value, Sql: sql, Type: typ}
}

// GetUserDefinedVar gets value of the user defined variable
func (ses *Session) GetUserDefinedVar(name string) (*UserDefinedVar, error) {
	val, _ := ses.lookupUserDefinedVar(name)
	if val == nil {
		return nil, moerr.NewInternalErrorNoCtxf(errorUserVariableDoesNotExist(), name)
	}
	return val, nil
}

// A missing variable has no stored type or value until it is assigned.
func (ses *Session) lookupUserDefinedVar(name string) (*UserDefinedVar, error) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.userDefinedVars[sqlcompat.ToLower(name)], nil
}

// AddTempTable adds the temporary table to the session
func (ses *Session) AddTempTable(dbName, alias, realName string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.addTempTableLocked(tempTableEntry{db: dbName, name: alias}, realName)
}

func (ses *Session) addTempTableLocked(key tempTableEntry, realName string) {
	if oldRealName, ok := ses.tempTables[key]; ok {
		if oldRealName == realName {
			return
		}
		reverseKey := tempTableEntry{db: key.db, name: oldRealName}
		if ses.tempTablesRev[reverseKey] == key {
			delete(ses.tempTablesRev, reverseKey)
		}
	}
	ses.tempTables[key] = realName
	ses.tempTablesRev[tempTableEntry{db: key.db, name: realName}] = key
	ses.tempTableVersion++
}

// GetTempTable gets the real name of the temporary table
func (ses *Session) GetTempTable(dbName, alias string) (string, bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	val, ok := ses.tempTables[tempTableEntry{db: dbName, name: alias}]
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

type tempTableRename struct {
	oldKey, newKey   tempTableEntry
	oldReal, newReal string
}

// RenameTempTable updates both registry directions and records the inverse
// operation until the catalog transaction finishes. Several renames in one
// transaction must be undone in reverse order.
func (ses *Session) RenameTempTable(ctx context.Context, op TxnOperator, db, oldAlias, newAlias, newReal string) error {
	txnID := string(op.Txn().ID)
	oldKey := tempTableEntry{db: db, name: oldAlias}
	newKey := tempTableEntry{db: db, name: newAlias}
	ses.mu.Lock()
	oldReal, exists := ses.tempTables[oldKey]
	if !exists {
		ses.mu.Unlock()
		return moerr.NewNoSuchTable(ctx, db, oldAlias)
	}
	if _, exists := ses.tempTables[newKey]; exists {
		ses.mu.Unlock()
		return moerr.NewTableAlreadyExists(ctx, newAlias)
	}
	if ses.tempTableRenames == nil {
		ses.tempTableRenames = make(map[string][]tempTableRename)
	}
	_, registered := ses.tempTableRenames[txnID]
	ses.tempTableRenames[txnID] = append(ses.tempTableRenames[txnID], tempTableRename{
		oldKey: oldKey, newKey: newKey, oldReal: oldReal, newReal: newReal,
	})
	ses.removeTempTableLocked(oldKey, oldReal)
	ses.addTempTableLocked(newKey, newReal)
	ses.mu.Unlock()
	if !registered {
		op.AppendEventCallback(client.ClosedEvent, client.NewTxnEventCallback(func(_ context.Context, _ client.TxnOperator, event client.TxnEvent, _ any) error {
			ses.finishTempTableRenames(txnID, event.Aborted())
			return nil
		}))
	}
	return nil
}

func (ses *Session) finishTempTableRenames(txnID string, aborted bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	renames := ses.tempTableRenames[txnID]
	delete(ses.tempTableRenames, txnID)
	if !aborted || ses.tempTables == nil {
		return
	}
	for i := len(renames) - 1; i >= 0; i-- {
		rename := renames[i]
		ses.removeTempTableLocked(rename.newKey, rename.newReal)
		ses.addTempTableLocked(rename.oldKey, rename.oldReal)
	}
}

// RemoveTempTable removes the temporary table alias
func (ses *Session) RemoveTempTable(dbName, alias string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	key := tempTableEntry{db: dbName, name: alias}
	if realName, ok := ses.tempTables[key]; ok {
		ses.removeTempTableLocked(key, realName)
	}
}

// removeTempTableLocked removes the mapping only if it still names the expected table.
func (ses *Session) removeTempTableLocked(key tempTableEntry, realName string) {
	if current, ok := ses.tempTables[key]; !ok || current != realName {
		return
	}
	delete(ses.tempTables, key)
	reverseKey := tempTableEntry{db: key.db, name: realName}
	if ses.tempTablesRev[reverseKey] == key {
		delete(ses.tempTablesRev, reverseKey)
	}
	ses.tempTableVersion++
}

// RemoveTempTableByRealName removes the temporary table alias by its qualified real name.
func (ses *Session) RemoveTempTableByRealName(dbName, realName string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if alias, ok := ses.tempTablesRev[tempTableEntry{db: dbName, name: realName}]; ok {
		ses.removeTempTableLocked(alias, realName)
	}
}

func (ses *Session) SetPlan(plan *plan.Plan) {
	ses.p = plan
}

func (ses *Session) GetProc() *process.Process {
	return ses.proc
}

func (ses *Session) GetStatsCache() *plan2.StatsCache {
	return ses.statsCache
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
	value := proc.Sequence().LastValue()
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.seqLastValue = value
}

func (ses *Session) AddSeqValues(proc *process.Process) {
	added := proc.Sequence().AddedValues()
	if len(added) == 0 {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for k, v := range added {
		ses.seqCurValues[k] = v
	}
}

func (ses *Session) initSequence(proc *process.Process) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	proc.InitSeq(ses.seqCurValues, ses.seqLastValue)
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

func (ses *Session) sqlModeHasNoUnsignedSubtraction() bool {
	if ses == nil {
		return false
	}
	value, err := ses.GetSessionSysVar("sql_mode")
	if err != nil {
		return false
	}
	mode, ok := value.(string)
	return ok && mysql.HasSQLMode(mode, mysql.SQLModeNoUnsignedSubtraction)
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

func (ses *Session) sqlModeHasNoBackslashEscapes() bool {
	if ses == nil {
		return false
	}
	value, err := ses.GetSessionSysVar("sql_mode")
	if err != nil {
		return false
	}
	mode, ok := value.(string)
	return ok && mysql.HasSQLMode(mode, "NO_BACKSLASH_ESCAPES")
}

func (ses *Session) updateSqlModeCachesWithEscape(oldNative, oldNoUnsignedSubtraction, oldOnlyFullGroupBy, oldNoBackslashEscapes bool, val interface{}) {
	ses.updateSqlModeNoAutoValueOnZero(val)
	mode, ok := val.(string)
	if !ok {
		return
	}
	newNative := mysql.HasMatrixOneNativeSQLMode(mode)
	newNoUnsignedSubtraction := mysql.HasSQLMode(mode, mysql.SQLModeNoUnsignedSubtraction)
	newOnlyFullGroupBy := mysql.HasSQLMode(mode, "ONLY_FULL_GROUP_BY")
	newNoBackslashEscapes := mysql.HasSQLMode(mode, "NO_BACKSLASH_ESCAPES")
	if oldNative != newNative ||
		oldNoUnsignedSubtraction != newNoUnsignedSubtraction ||
		oldOnlyFullGroupBy != newOnlyFullGroupBy ||
		oldNoBackslashEscapes != newNoBackslashEscapes {
		ses.cleanCache()
	}
}

func parseNoAutoValueOnZero(val interface{}) (bool, bool) {
	mode, ok := val.(string)
	if !ok {
		return false, false
	}
	return strings.Contains(strings.ToUpper(mode), "NO_AUTO_VALUE_ON_ZERO"), true
}

type errInfo struct {
	records            []process.WarningDiagnostic
	maxCnt             int
	budget             *process.WarningDiagnosticBudget
	charge             uint64
	total              uint64 // Warnings and notes reported in OK/EOF packets.
	errorTotal         uint64 // Errors also contribute to @@warning_count.
	previousTotal      uint64
	previousErrorTotal uint64
	sealed             bool
}

func (e *errInfo) reset() {
	if e.charge != 0 {
		e.budget.Release(e.charge)
	}
	clear(e.records)
	if cap(e.records) > MoDefaultErrorCount {
		e.records = nil
	} else {
		e.records = e.records[:0]
	}
	e.charge = 0
	// The next statement can read the previous counts after its own
	// diagnostics area has been cleared.
	e.previousTotal = e.conditionCount()
	e.previousErrorTotal = e.errorTotal
	e.total = 0
	e.errorTotal = 0
	e.sealed = false
	e.budget = nil
}

func (e *errInfo) snapshot() errInfo {
	return errInfo{
		records: append([]process.WarningDiagnostic(nil), e.records...),
		maxCnt:  e.maxCnt,
		total:   e.total,
	}
}

func (e errInfo) length() int {
	return len(e.records)
}

func (e *errInfo) conditionCount() uint64 {
	return e.total + min(e.errorTotal, ^uint64(0)-e.total)
}

func (e *errInfo) warningCount() uint16 {
	if e.total >= uint64(^uint16(0)) {
		return ^uint16(0)
	}
	return uint16(e.total)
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
		errInfo:   &errInfo{maxCnt: MoDefaultErrorCount},
		cache:     &privilegeCache{},
		blockIdx:  0,
		planCache: newPlanCache(100),
		startedAt: time.Now(),
		connType:  ConnTypeUnset,

		timestampMap: map[TS]time.Time{},
		statsCache:   plan2.NewStatsCache(),
	}
	atomic.StoreInt32(&ses.sqlModeNoAutoValueOnZero, -1)

	ses.userDefinedVars = make(map[string]*UserDefinedVar)
	ses.tempTables = make(map[tempTableEntry]string)
	ses.tempTablesRev = make(map[tempTableEntry]tempTableEntry)
	ses.prepareStmts = make(map[string]*PrepareStmt)
	// For seq init values.
	ses.seqCurValues = make(map[uint64]string)

	ses.buf = buffer.New()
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
		ses.pool, err = mpool.NewMPool("pipeline-"+ses.GetUUIDString(), pu.SV.GuestMmuLimitation, mpool.NoFixed)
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

// dropTemporaryTables drops the registered owner tables within the caller's
// context and the session cleanup budget. Each owner DROP handles its indexes.
func (ses *Session) dropTemporaryTables(ctx context.Context) error {
	type cleanupTable struct {
		alias    tempTableEntry
		realName string
	}
	ses.mu.Lock()
	tables := make([]cleanupTable, 0, len(ses.tempTables))
	for alias, realName := range ses.tempTables {
		tables = append(tables, cleanupTable{alias: alias, realName: realName})
	}
	ses.mu.Unlock()
	if len(tables) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if tenant := ses.GetTenantInfo(); tenant != nil {
		ctx = defines.AttachAccount(ctx, ses.executionAccountID(tenant.GetTenantID()), tenant.GetUserID(), tenant.GetDefaultRoleID())
	}
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	// Use the service SQL executor for physical table names. Its transaction
	// uses the cleanup context through admission and commit, and it cannot
	// drop the session alias before the catalog change commits.
	rt := moruntime.ServiceRuntime(ses.GetService())
	if rt == nil {
		return moerr.NewInternalError(ctx, "temporary table cleanup SQL executor is unavailable")
	}
	value, _ := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	sqlExecutor, ok := value.(executor.SQLExecutor)
	if !ok {
		return moerr.NewInternalError(ctx, "temporary table cleanup SQL executor is unavailable")
	}
	preserveIdentifierCase := int64(0)
	opts := executor.Options{}.
		WithAccountID(accountID).
		WithMinCommittedTS(ses.getLastCommitTS()).
		WithLowerCaseTableNames(&preserveIdentifierCase)
	var dropErrors []error
	for _, table := range tables {
		if ctx.Err() != nil {
			break
		}
		name := quoteIdentifierForSQL(table.realName)
		if table.alias.db != "" {
			name = quoteIdentifierForSQL(table.alias.db) + "." + name
		}
		err, _ := ExecuteFuncWithRecover(func() error {
			result, err := sqlExecutor.Exec(ctx, "DROP TABLE IF EXISTS "+name, opts)
			result.Close()
			return err
		})
		if err != nil {
			dropErrors = append(dropErrors, errors.Join(
				moerr.NewInternalErrorf(ctx, "drop temporary table %s", name), err))
			continue
		}
		ses.mu.Lock()
		ses.removeTempTableLocked(table.alias, table.realName)
		ses.mu.Unlock()
	}
	return errors.Join(append(dropErrors, context.Cause(ctx))...)
}

func (ses *Session) Close() {
	// The connection is already being closed, but its catalog cleanup is
	// still owned by the frontend and can use the remaining dependencies.
	cleanupCtx := context.WithoutCancel(ses.getCleanupContext())
	if err := ses.releaseTableLocks(cleanupCtx); err != nil {
		logutil.Error("table lock cleanup failed", zap.Error(err))
	}
	if err := ses.dropTemporaryTables(cleanupCtx); err != nil {
		logutil.Error("temporary table cleanup failed", zap.Error(err))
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
	ses.tempTables = nil
	ses.tempTablesRev = nil
	ses.tempTableRenames = nil
	ses.respr = nil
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
	ses.allResultSet = nil
	ses.tenant = nil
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
	ses.seqLastValue = ""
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

	if ses.buf != nil {
		ses.buf.Free()
		ses.buf = nil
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
	return ses.blockIdx
}

func (ses *Session) ResetBlockIdx() {
	ses.blockIdx = 0
}

func (ses *Session) IsBackgroundSession() bool {
	return false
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
	if cached != nil && cached.protocolVersion != currentProtocolVersion(ses.proc) {
		ses.planCache.remove(sql)
		return nil
	}
	return cached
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

func (ses *Session) cleanCache() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache != nil {
		ses.planCache.clean()
	}
}

func (ses *Session) invalidateForeignKeyDeletePlans() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.planCache != nil {
		ses.planCache.invalidateForeignKeyDeletePlans()
	}
	for _, stmt := range ses.prepareStmts {
		if stmt != nil && deletePlanDependsOnForeignKeyChecks(stmt.PreparePlan.GetDcl().GetPrepare().GetPlan()) {
			stmt.needsRebuild = true
		}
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

	// Clear rule cache with proper locking
	ses.ruleCacheMu.Lock()
	ses.ruleCache = nil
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

	be := ses.InitBackExec(txnOp, ses.respr.GetStr(DBNAME), callback)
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
		be.backSes.catalogMaintenance = opts[0].catalogMaintenance
		if opts[0].currentRoleContext != nil {
			be.backSes.currentRoleContext = *opts[0].currentRoleContext
		}
		be.backSes.readSnapshot = opts[0].readSnapshot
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
	ses.ep = &ExportConfig{userConfig: ep, service: ses.service, proc: ses.proc}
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

// Defer assignment until the entire result has been checked. A second
// row, even from another batch, must leave the original variables intact.
type selectIntoResult struct {
	mu    sync.Mutex
	row   []any
	types []types.Type
}

// selectAssignmentOutputCallback binds the assignment to the executed SELECT,
// not to a PREPARE or EXECUTE wrapper. It keeps the caller's row output path.
func (ses *Session) selectAssignmentOutputCallback(
	execCtx *ExecCtx,
	stmt tree.Statement,
	fill func(*batch.Batch, *perfcounter.CounterSet) error,
) func(*batch.Batch, *perfcounter.CounterSet) error {
	sel, ok := stmt.(*tree.Select)
	if !ok || sel == nil {
		return fill
	}
	target := sel.AssignmentTarget()
	if target == "" {
		return fill
	}
	return func(bat *batch.Batch, crs *perfcounter.CounterSet) error {
		if bat != nil && bat.RowCount() > 0 && len(bat.Vecs) > 0 {
			row := make([]any, len(bat.Vecs))
			if err := extractRowFromEveryVector(execCtx.reqCtx, ses, bat, bat.RowCount()-1, row, false); err != nil {
				return err
			}
			if err := ses.setUserDefinedVarWithType(target, row[0], "", userVariableResultType(row[0], bat.Vecs[0], nil)); err != nil {
				return err
			}
		}
		return fill(bat, crs)
	}
}

func (ses *Session) selectIntoOutputCallback(execCtx *ExecCtx, stmt tree.Statement) func(*batch.Batch, *perfcounter.CounterSet) error {
	if st, ok := stmt.(*tree.Select); ok && st != nil && len(st.IntoVariables()) > 0 {
		vars := st.IntoVariables()
		result := &selectIntoResult{}
		execCtx.intoResult = result
		return func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
			if bat == nil || bat.RowCount() == 0 {
				return nil
			}
			result.mu.Lock()
			defer result.mu.Unlock()
			if len(bat.Vecs) != len(vars) {
				return moerr.NewSelectIntoColumns(execCtx.reqCtx)
			}
			if result.row != nil || bat.RowCount() > 1 {
				return moerr.NewSelectIntoRows(execCtx.reqCtx)
			}
			result.row = make([]any, len(vars))
			if err := extractRowFromEveryVector(execCtx.reqCtx, ses, bat, 0, result.row, false); err != nil {
				return err
			}
			result.types = make([]types.Type, len(vars))
			for i, vec := range bat.Vecs {
				// A SELECT row can contain engine values that cannot travel
				// in the migration snapshot's interface field. Store their
				// text like SET, keeping NULL and binary values untouched.
				switch v := result.row[i].(type) {
				case types.Date, types.MoYear, bytejson.ByteJson, types.Rowid, types.TS:
					result.row[i] = fmt.Sprint(v)
				case types.Blockid:
					result.row[i] = v.String()
				}
				result.types[i] = userVariableResultType(result.row[i], vec, nil)
			}
			return nil
		}
	}
	return nil
}

func (ses *Session) GetOutputCallback(execCtx *ExecCtx) func(*batch.Batch, *perfcounter.CounterSet) error {
	if execCtx != nil {
		if fill := ses.selectIntoOutputCallback(execCtx, execCtx.stmt); fill != nil {
			return fill
		}
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	fill := func(bat *batch.Batch, crs *perfcounter.CounterSet) error {
		return ses.outputCallback(ses, execCtx, bat, crs)
	}
	if execCtx == nil {
		return fill
	}
	return ses.selectAssignmentOutputCallback(execCtx, execCtx.stmt, fill)
}

func (ses *Session) resetDiagnostics() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	// Native drivers close the statement after fetching its result. The
	// protocol-only close has no result of its own, even though it runs as
	// a DEALLOCATE internally. Keep the execution's diagnostics available.
	if ses.cmd == COM_STMT_CLOSE {
		return
	}
	if ses.errInfo != nil {
		ses.errInfo.reset()
	}
}

func (ses *Session) appendErrorDiagnostic(code uint16, msg string) {
	limit := ses.warningRetentionLimit()
	ses.mu.Lock()
	defer ses.mu.Unlock()
	info := ses.errInfo
	if info == nil {
		return
	}
	// Count the error even when the diagnostic record cannot be retained.
	if info.errorTotal != ^uint64(0) {
		info.errorTotal++
	}
	info.maxCnt = limit
	if info.sealed || len(info.records) >= limit {
		return
	}
	if info.budget == nil {
		info.budget = process.NewWarningDiagnosticBudget(ses.warningBudgetLimitLocked())
	}
	msg = process.BoundWarningMessage(msg)
	charge := process.WarningDiagnosticRecordBytes(msg)
	if !info.budget.Reserve(charge) {
		info.sealed = true
		return
	}
	info.charge += charge
	info.records = append(info.records, process.WarningDiagnostic{Level: "Error", Code: code, Message: msg})
}

func (ses *Session) warningRetentionLimit() int {
	value, err := ses.GetSessionSysVar("max_error_count")
	if err == nil {
		switch limit := value.(type) {
		case int64:
			if limit >= 0 && limit <= int64(^uint16(0)) {
				return int(limit)
			}
		case uint64:
			if limit <= uint64(^uint16(0)) {
				return int(limit)
			}
		}
	}
	return 1024
}

func (ses *Session) warningBudgetLimitLocked() uint64 {
	budgetLimit := uint64(process.WarningDiagnosticMaxBytes)
	if ses.proc != nil && ses.proc.Base != nil && ses.proc.Base.Lim.Size > 0 && uint64(ses.proc.Base.Lim.Size) < budgetLimit {
		budgetLimit = uint64(ses.proc.Base.Lim.Size)
	}
	return budgetLimit
}

// NewWarningDiagnosticBatch starts an attempt-owned diagnostic buffer only
// when a statement actually produces a condition.
func (ses *Session) NewWarningDiagnosticBatch() *process.WarningDiagnosticBatch {
	limit := ses.warningRetentionLimit()
	notes := true
	if value, err := ses.GetSessionSysVar("sql_notes"); err == nil {
		notes = InitSystemVariableBoolType("sql_notes").IsTrue(value)
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return nil
	}
	ses.errInfo.maxCnt = limit
	if ses.errInfo.budget == nil {
		ses.errInfo.budget = process.NewWarningDiagnosticBudget(ses.warningBudgetLimitLocked())
	}
	return process.NewWarningDiagnosticBatch(limit, notes, ses.errInfo.budget)
}

// PublishWarningDiagnosticBatch transfers the final attempt's retained
// conditions and their budget charge into the current statement area.
func (ses *Session) PublishWarningDiagnosticBatch(batch *process.WarningDiagnosticBatch) {
	if batch == nil {
		return
	}
	total, records, budget, charge, sealed := batch.Take()
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil || ses.errInfo.budget != budget {
		if charge != 0 {
			budget.Release(charge)
		}
		return
	}
	info := ses.errInfo
	previouslySealed := info.sealed
	info.sealed = info.sealed || sealed
	if ^uint64(0)-info.total < total {
		info.total = ^uint64(0)
	} else {
		info.total += total
	}
	for _, record := range records {
		recordCharge := process.WarningDiagnosticRecordBytes(record.Message)
		if !previouslySealed && len(info.records) < info.maxCnt {
			info.records = append(info.records, record)
			info.charge += recordCharge
		} else {
			budget.Release(recordCharge)
		}
	}
}

// AppendWarningDiagnostic appends a single bind-time or statement-level warning
// through the session's budgeted warning diagnostic batch.
func (ses *Session) AppendWarningDiagnostic(code uint16, msg string) {
	warnings := ses.NewWarningDiagnosticBatch()
	if warnings == nil {
		return
	}
	warnings.AddWarning(code, func() string { return msg })
	ses.PublishWarningDiagnosticBatch(warnings)
}

// A CALL returns at most the number of conditions retained for its final
// statement; direct statements still report their full condition count.
func (ses *Session) capProcedureWarningCount() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo != nil && ses.errInfo.total > uint64(ses.errInfo.maxCnt) {
		ses.errInfo.total = uint64(ses.errInfo.maxCnt)
	}
}

// statementWarningCount includes conditions beyond max_error_count without
// copying the retained messages into each result terminator.
func (ses *Session) statementWarningCount() uint16 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return 0
	}
	return ses.errInfo.warningCount()
}

// diagnosticCounts reports the current totals without copying retained messages.
func (ses *Session) diagnosticCounts() (warnings, errors uint64) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return 0, 0
	}
	return ses.errInfo.conditionCount(), ses.errInfo.errorTotal
}

func (ses *Session) diagnosticsSnapshot() errInfo {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return errInfo{}
	}
	return ses.errInfo.snapshot()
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
	name = sqlcompat.ToLower(name)
	if prepareStmt != nil {
		value, err := ses.GetSessionSysVar("optimizer_hints")
		if err != nil {
			return err
		}
		prepareStmt.optimizerHints, _ = value.(string)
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
	normalizedName := sqlcompat.ToLower(name)
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if prepareStmt, ok := ses.prepareStmts[normalizedName]; ok {
		return prepareStmt, nil
	}
	var connID uint32
	if ses.respr != nil {
		connID = ses.respr.GetU32(CONNID)
	}
	ses.Errorf(ctx, "prepared statement '%s' does not exist on connection %d", name, connID)
	return nil, moerr.NewInvalidStatef(ctx, "prepared statement '%s' does not exist", name)
}

// SQL EXECUTE has a wire-level diagnostic distinct from the internal lookup.
func getSQLExecutePreparedStmt(ctx context.Context, ses FeSession, name string) (*PrepareStmt, error) {
	stmt, err := ses.GetPrepareStmt(ctx, name)
	if moerr.IsMoErrCode(err, moerr.ErrInvalidState) {
		return nil, moerr.NewUnknownStmtHandler(ctx, sqlcompat.ToLower(name), "EXECUTE")
	}
	return stmt, err
}

func (ses *Session) GetPrepareStmts() []*PrepareStmt {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ret := make([]*PrepareStmt, 0, len(ses.prepareStmts))
	for _, st := range ses.prepareStmts {
		ret = append(ret, st)
	}
	return ret
}

func (ses *Session) RemovePrepareStmt(name string) bool {
	name = sqlcompat.ToLower(name)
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
	// if val, ok := ses.configs[dbName+"-"+varName]; ok {
	// 	return val, nil
	// }
	// if varName == "unique_check_on_autoincr" {
	// 	ret, err := GetUniqueCheckOnAutoIncr(ctx, ses, dbName)
	// 	if err != nil {
	// 		return nil, err
	// 	}
	// 	ses.configs[dbName+"-"+varName] = ret
	// 	return ret, nil
	// }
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

func (ses *Session) applyInteractiveWaitTimeout(ctx context.Context) error {
	val, err := ses.GetSessionSysVar("interactive_timeout")
	if err != nil {
		return err
	}
	return ses.SetSessionSysVar(ctx, "wait_timeout", val)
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

func (ses *Session) SetConnectionID(v uint32) error {
	if rt := ses.getRoutine(); rt != nil {
		if rm := ses.getRoutineManager(); rm != nil {
			return rm.updateRoutineConnID(rt, v)
		}
	}
	protocol := ses.GetResponser()
	if protocol != nil {
		protocol.SetU32(CONNID, v)
	}
	return nil
}

func (ses *Session) skipAuthForSpecialUser() bool {
	if ses.isInternal {
		return true
	}

	acc := ses.GetTenantInfo()
	if acc != nil {
		ok, _, _ := isSpecialUser(acc.GetUser())
		return ok
	}
	return false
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

type authenticationRequestRejectedError struct {
	cause error
}

func (e *authenticationRequestRejectedError) Error() string {
	return e.cause.Error()
}

func (e *authenticationRequestRejectedError) Unwrap() error {
	return e.cause
}

// markAuthenticationRequestRejected marks failures that belong to the login
// request or current catalog, rather than to the selected cached backend.
func markAuthenticationRequestRejected(err error) error {
	if err == nil {
		return nil
	}
	var rejected *authenticationRequestRejectedError
	if errors.As(err, &rejected) {
		return err
	}
	return &authenticationRequestRejectedError{cause: err}
}

// isAuthenticationRequestRejected identifies a login-request validation
// failure. Unlike credential rejection, retrying another cached backend cannot
// make the same request succeed.
func isAuthenticationRequestRejected(err error) bool {
	var rejected *authenticationRequestRejectedError
	if errors.As(err, &rejected) {
		return true
	}
	var moErr *moerr.Error
	return errors.As(err, &moErr) && moerr.IsMoErrCode(moErr, moerr.ErrBadDB)
}

func sessionCatalogEngine(ses *Session) *disttae.Engine {
	pu := getPuIfPresent(ses.GetService())
	if pu == nil {
		return nil
	}
	storage := pu.StorageEngine
	if wrapped, ok := storage.(*engine.EntireEngine); ok {
		storage = wrapped.Engine
	}
	eng, _ := storage.(*disttae.Engine)
	return eng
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
		restrictedEpoch      uint64
		statusEventSeq       uint64
	)

	ses.authStatusRecorded = false
	var accountRoutine *AccountRoutineManager
	if routine := ses.getRoutine(); routine != nil {
		restrictedEpoch = routine.restrictedEpoch()
		if rm := ses.getRoutineManager(); rm != nil && rm.accountRoutine != nil {
			accountRoutine = rm.accountRoutine
			statusEventSeq = accountRoutine.beginAuthentication()
		}
	}
	if accountRoutine != nil {
		defer accountRoutine.endAuthentication(statusEventSeq)
	}

	//Get tenant info
	tenant, err = GetTenantInfo(ctx, userInput)
	if err != nil {
		return nil, markAuthenticationRejected(err)
	}

	ses.SetTenantInfo(tenant)
	ses.UpdateDebugString()

	ses.Debugf(ctx, "check special user")
	// check the special user for initialization
	if isSpecial, pwdBytes, specialAccount := isSpecialUser(tenant.GetUser()); isSpecial && specialAccount.IsMoAdminRole() {
		ses.SetTenantInfo(specialAccount)
		if len(ses.requestLabel) == 0 {
			ses.requestLabel = db_holder.GetLabelSelector()
		}
		return GetPassWord(HashPassWordWithByte(pwdBytes))
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{fromRealUser: true})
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
		return nil, markAuthenticationRejected(moerr.NewInternalErrorf(sysTenantCtx, "there is no tenant %s", tenant.GetTenant()))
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
		return nil, markAuthenticationRejected(moerr.NewInternalErrorf(sysTenantCtx, "Account %s is suspended", tenant.GetTenant()))
	}

	restricted := strings.ToLower(accountStatus) == tree.AccountStatusRestricted.String()
	if restricted {
		logutil.Infof("[set restricted] init session, init account id %d, connection id %d restricted", tenantID, ses.GetConnectionID())
	}
	if routine := ses.getRoutine(); routine != nil {
		registrationEpoch := restrictedEpoch
		if accountRoutine != nil {
			var ok bool
			registrationEpoch, ok = accountRoutine.recordRoutineForAuthentication(
				tenantID, routine, accountVersion, statusEventSeq)
			if !ok {
				return nil, moerr.NewInternalErrorf(
					sysTenantCtx, "account status changed during authentication")
			}
		}
		ses.authStatusRecorded = true
		ses.authRestricted = restricted
		ses.authRestrictedEpoch = registrationEpoch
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
		return nil, markAuthenticationRejected(moerr.NewInternalErrorf(tenantCtx, "there is no user %s", tenant.GetUser()))
	}

	userID, err = userRsset[0].GetInt64(tenantCtx, 0, 0)
	if err != nil {
		return nil, err
	}

	pwd, err = userRsset[0].GetString(tenantCtx, 0, 1)
	if err != nil {
		return nil, err
	}

	//the default_role in the mo_user table.
	//the default_role is always valid. public or other valid role.
	defaultRoleID, err = userRsset[0].GetInt64(tenantCtx, 0, 2)
	if err != nil {
		return nil, err
	}

	tenant.SetUserID(uint32(userID))
	tenant.SetDefaultRoleID(uint32(defaultRoleID))
	ses.timestampMap[TSCheckUserEnd] = time.Now()
	v2.CheckUserDurationHistogram.Observe(ses.timestampMap[TSCheckUserEnd].Sub(ses.timestampMap[TSCheckUserStart]).Seconds())

	/*
		login case 1: tenant:user
		1.get the default_role of the user in mo_user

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
			return nil, markAuthenticationRejected(moerr.NewInternalErrorf(tenantCtx, "there is no role %s", tenant.GetDefaultRole()))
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
			return nil, markAuthenticationRejected(moerr.NewInternalErrorf(tenantCtx, "the role %s has not been granted to the user %s",
				tenant.GetDefaultRole(), tenant.GetUser()))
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
		ses.Debugf(tenantCtx, "check designated role of user %s.", tenant)
		//the get name of default_role from mo_role
		sql := getSqlForRoleNameOfRoleId(defaultRoleID)
		rsset, err = executeSQLInBackgroundSession(tenantCtx, bh, sql)
		if err != nil {
			return nil, err
		}
		if !execResultArrayHasData(rsset) {
			return nil, markAuthenticationRejected(moerr.NewInternalErrorf(tenantCtx, "get the default role of the user %s failed", tenant.GetUser()))
		}

		defaultRole, err = rsset[0].GetString(tenantCtx, 0, 0)
		if err != nil {
			return nil, err
		}
		tenant.SetDefaultRole(defaultRole)
		ses.timestampMap[TSCheckRoleEnd] = time.Now()
		v2.CheckRoleDurationHistogram.Observe(ses.timestampMap[TSCheckRoleEnd].Sub(ses.timestampMap[TSCheckRoleStart]).Seconds())
	}
	//------------------------------------------------------------------------------------------------------------------
	psw, err = GetPassWord(pwd)
	if err != nil {
		return nil, err
	}

	// Fresh connections and reauthenticated connections must observe the same
	// account defaults before login policy and interactive timeouts are applied.
	err = ses.loadCommittedLoginDefaults(tenantCtx)
	if err != nil {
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
			return nil, markAuthenticationRejected(err)
		}
	}

	needCheckLock, err = whetherNeedCheckLoginAttempts(tenantCtx, ses)
	if err != nil {
		return nil, err
	}

	userLockInfoSql := getLockInfoOfUserSql(tenant.GetUser())
	statusColIdx := uint64(0)
	loginAttemptsColIdx := uint64(1)
	lockTimeColIdx := uint64(2)
	userRsset, err = executeSQLInBackgroundSession(tenantCtx, bh, userLockInfoSql)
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
		return nil, markAuthenticationRejected(moerr.NewInternalError(tenantCtx, "user is locked, please ask the administrator to unlock"))
	} else if userStatus == userStatusLock {
		/*
			if user lock status is locked
			check if the lock_time is not expired
		*/
		if lockTimeExpired, err = checkLockTimeExpired(tenantCtx, ses, lockTime); err != nil {
			return nil, err
		}

		if !lockTimeExpired {
			return nil, markAuthenticationRejected(moerr.NewInternalError(tenantCtx, "user is locked, please try again later"))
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
				userExpiredSql := getExpiredTimeOfUserSql(tenant.GetUser())
				userRsset, err = executeSQLInBackgroundSession(tenantCtx, bh, userExpiredSql)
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
				if err = setUserUnlock(tenantCtx, tenant.GetUser(), bh); err != nil {
					return nil, err
				}
			}
		}

	} else {
		if !ses.skipAuthFailureRecord && !isSuperUser(tenant.GetUser()) && needCheckLock {
			if userStatus != userStatusLock {
				loginAttempts++
				if maxLoginAttempts, err = getLoginAttempts(tenantCtx, ses); err != nil {
					return nil, err
				}
				if int64(loginAttempts) >= maxLoginAttempts {
					// if login attempts is greater than max login attempts, update user status to lock
					if err = setUserLock(tenantCtx, tenant.GetUser(), bh); err != nil {
						return nil, err
					}
				} else {
					// if login attempts is less than max login attempts, update login_attempts
					if err = increaseLoginAttempts(tenantCtx, tenant.GetUser(), bh); err != nil {
						return nil, err
					}
				}

			} else {
				// if user lock status is locked, update lock_time to now
				if err = updateLockTime(tenantCtx, tenant.GetUser(), bh); err != nil {
					return nil, err
				}
			}
		}

		return nil, markAuthenticationRejected(moerr.NewInternalError(tenantCtx, "check password failed"))
	}

	// If the login information contains the database name, verify if the database exists
	if dbName != "" {
		ses.timestampMap[TSCheckDbNameStart] = time.Now()
		_, err = executeSQLInBackgroundSession(tenantCtx, bh, "use `"+dbName+"`")
		if err != nil {
			// Database validation belongs to the login request and current
			// catalog, not to a particular cached backend. Mark every failure
			// here so cache reuse falls back to a fresh login instead of draining
			// sibling cached generations for the same identity.
			return nil, markAuthenticationRequestRejected(err)
		}
		ses.Debug(tenantCtx, "check database name succeeded")
		ses.timestampMap[TSCheckDbNameEnd] = time.Now()
		v2.CheckDbNameDurationHistogram.Observe(ses.timestampMap[TSCheckDbNameEnd].Sub(ses.timestampMap[TSCheckDbNameStart]).Seconds())
	}
	ses.Debug(ctx, tenant.String())
	ses.SetCreateVersion(createVersion)

	if !ses.deferAuthRestrictedApply {
		ses.applyAuthenticatedRestrictedStatus()
	}
	return GetPassWord(pwd)
}

func (ses *Session) applyAuthenticatedRestrictedStatus() {
	if !ses.authStatusRecorded {
		return
	}
	if routine := ses.getRoutine(); routine != nil {
		routine.applyRestricted(ses.authRestricted, ses.authRestrictedEpoch)
	}
	ses.authStatusRecorded = false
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

	// Presence of the canonical value records an account override. Getters
	// supply the compatibility default when the catalog has no override.
	delete(gSysVars, "transaction_isolation")
	var legacyReadOnly, legacyIsolation any
	var hasReadOnly bool
	for _, execResult := range execResults {
		for i := uint64(0); i < execResult.GetRowCount(); i++ {
			var varName, varValue string
			if varName, err = execResult.GetString(tenantCtx, i, 0); err != nil {
				return
			}
			if varValue, err = execResult.GetString(tenantCtx, i, 1); err != nil {
				return
			}

			// overwrite with the values from table `mo_mysql_compatibility`
			if sv, ok := gSysVarsDefs[varName]; ok {
				var val interface{}
				if val, err = sv.GetType().ConvertFromString(varValue); err != nil {
					return
				}
				switch varName {
				case "tx_isolation":
					legacyIsolation = val
				case "tx_read_only":
					legacyReadOnly = val
				case "transaction_read_only":
					hasReadOnly = true
				}
				gSysVars[varName] = val
			}
		}
	}

	if _, exists := gSysVars["transaction_isolation"]; !exists && legacyIsolation != nil {
		gSysVars["transaction_isolation"] = legacyIsolation
	}
	if !hasReadOnly && legacyReadOnly != nil {
		gSysVars["transaction_read_only"] = legacyReadOnly
	}

	return
}

// sessionSysVarDefault resolves a dual-scope variable at SET time. An
// established session's account cache can predate a SET GLOBAL on another CN.
func (ses *Session) sessionSysVarDefault(ctx context.Context, name string) (any, error) {
	name = canonicalSystemVariableName(name)
	if ses.GetTenantInfo() == nil {
		// Embedded sessions can have a sparse account map and no catalog.
		value, err := ses.GetGlobalSysVar(name)
		if err == nil && value == nil {
			value = gSysVarsDefs[name].Default
		}
		return value, err
	}

	// Read the typed catalog snapshot directly. A concurrent local SET
	// GLOBAL can prevent publication of a refresh in the shared cache.
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	vars, err := ses.getGlobalSysVars(ctx, bh)
	if err != nil {
		return nil, err
	}
	if value, ok := vars[name]; ok {
		return value, nil
	}
	return gSysVarsDefs[name].Default, nil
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

func (ses *Session) warningTotal() uint64 {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.errInfo == nil {
		return 0
	}
	return ses.errInfo.total
}

func (ses *Session) SetNewResponse(category int, affectedRows uint64, cmd int, d interface{}, isLastStmt bool) *Response {
	// If the stmt has next stmt, should add SERVER_MORE_RESULTS_EXISTS to the server status.
	var resp *Response
	var warnings uint16
	ses.mu.Lock()
	txnHandler := ses.txnHandler
	if category == OkResponse && ses.errInfo != nil {
		warnings = ses.errInfo.warningCount()
	}
	ses.mu.Unlock()
	serverStatus := txnHandler.GetServerStatus()
	if !isLastStmt {
		resp = NewResponse(category, affectedRows, 0, warnings,
			serverStatus|SERVER_MORE_RESULTS_EXISTS, cmd, d)
	} else {
		resp = NewResponse(category, affectedRows, 0, warnings, serverStatus, cmd, d)
	}
	return resp
}

// StatusSession implements the queryservice.Session interface.
func (ses *Session) StatusSession(format query.ProcessListFormat) *status.Session {
	if format != query.ProcessListFormat_LegacyProcessList {
		return ses.mysqlProcessListSession(format)
	}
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

func (ses *Session) beginProcessListCommand(cmd CommandType) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.cmd = cmd
	ses.processListSince = time.Now()
	ses.processListActive = true
}

func (ses *Session) finishProcessListCommand() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.processListSince = time.Now()
	ses.processListActive = false
	ses.processListInfo = ""
}

func (ses *Session) setProcessListInfo(info string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.processListActive {
		ses.processListInfo = info
	}
}

func (ses *Session) mysqlProcessListSession(format query.ProcessListFormat) *status.Session {
	ses.mu.Lock()
	if !ses.fromRealUser {
		ses.mu.Unlock()
		// Internal executors can carry synthetic protocol IDs.
		return &status.Session{}
	}
	since, command, info := ses.processListSince, ses.cmd, ses.processListInfo
	start, host := ses.startedAt, ses.clientAddr
	if !ses.processListActive {
		command = COM_SLEEP
	}
	ses.mu.Unlock()

	if since.IsZero() {
		since = start
	}
	if format == query.ProcessListFormat_MySQLProcessList {
		// A range index counts characters without splitting a UTF-8 sequence.
		left := 100
		for i := range info {
			if left == 0 {
				info = info[:i]
				break
			}
			left--
		}
	}
	account, user, _ := getUserProfile(ses.GetTenantInfo())
	return &status.Session{
		ConnID:       ses.GetConnectionID(),
		Account:      account,
		User:         user,
		DB:           ses.GetDatabaseName(),
		SessionStart: start,
		Command:      command.processListName(),
		Info:         info,
		// For SHOW this timestamp starts the current command or the idle interval.
		QueryStart: since,
		ClientHost: host,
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

// reset resets the ses instance and copy some fields of prev, then
// close the prev.
func (ses *Session) reset(ctx context.Context, prev *Session) error {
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
	ses.uuid = prev.uuid
	ses.fromRealUser = prev.fromRealUser
	ses.rm = prev.rm
	ses.rt = prev.rt
	ses.requestLabel = make(map[string]string, len(prev.requestLabel))
	for k, v := range prev.requestLabel {
		ses.requestLabel[k] = v
	}
	ses.connType = prev.connType
	ses.timestampMap = make(map[TS]time.Time, len(prev.timestampMap))
	for k, v := range prev.timestampMap {
		ses.timestampMap[k] = v
	}
	ses.fromProxy = prev.fromProxy
	ses.clientAddr = prev.clientAddr
	ses.proxyAddr = prev.proxyAddr

	return prev.closeForReset(ctx)
}

// inheritConnectionState copies physical connection metadata into a candidate
// session without inheriting the previous client's authentication state.
func (ses *Session) inheritConnectionState(prev *Session) {
	ses.uuid = prev.uuid
	ses.fromRealUser = prev.fromRealUser
	ses.rm = prev.rm
	ses.rt = prev.rt
	ses.label = make(map[string]string, len(prev.label))
	for k, v := range prev.label {
		ses.label[k] = v
	}
	ses.requestLabel = make(map[string]string, len(prev.requestLabel))
	for k, v := range prev.requestLabel {
		ses.requestLabel[k] = v
	}
	ses.connType = prev.connType
	ses.timestampMap = make(map[TS]time.Time, len(prev.timestampMap))
	for k, v := range prev.timestampMap {
		ses.timestampMap[k] = v
	}
	ses.fromProxy = prev.fromProxy
	ses.proxyAddr = prev.proxyAddr
}

// closeForReset retires the session generation while preserving the physical
// protocol connection.
func (ses *Session) closeForReset(ctx context.Context) error {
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
	if err != nil {
		ses.Error(tempExecCtx.reqCtx, "failed to rollback txn",
			zap.Error(err))
		return err
	}
	cleanupCtx := ctx
	if cleanupCtx == nil {
		cleanupCtx = rollbackCtx
	}
	// Keep the previous session registered and responsible for any unfinished
	// drops until cleanup succeeds and the connection can be reused.
	if err := ses.dropTemporaryTables(cleanupCtx); err != nil {
		return err
	}
	if cause := context.Cause(cleanupCtx); cause != nil {
		return cause
	}
	ses.ReserveConnAndClose()
	return nil
}

func commitAfterMigrate(ses *Session, err error) error {
	//if ses == nil {
	//	logutil.Error("session is nil")
	//	return moerr.NewInternalErrorNoCtx("session is nil")
	//}
	//txnHandler := ses.GetTxnHandler()
	//if txnHandler == nil {
	//	logutil.Error("txn handler is nil")
	//	return moerr.NewInternalErrorNoCtx("txn handler is nil")
	//}
	//if txnHandler.GetSession() == nil {
	//	logutil.Error("ses in txn handler is nil")
	//	return moerr.NewInternalErrorNoCtx("ses in txn handler is nil")
	//}
	//defer func() {
	//	txnHandler.ClearServerStatus(SERVER_STATUS_IN_TRANS)
	//	txnHandler.ClearOptionBits(OPTION_BEGIN)
	//}()
	//if err != nil {
	//	if rErr := txnHandler.RollbackTxn(); rErr != nil {
	//		logutil.Errorf("failed to rollback txn: %v", rErr)
	//	}
	//	return err
	//} else {
	//	if cErr := txnHandler.CommitTxn(); cErr != nil {
	//		logutil.Errorf("failed to commit txn: %v", cErr)
	//		return cErr
	//	}
	//}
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
		return nil
	}
	tempExecCtx := &ExecCtx{
		reqCtx:      ctx,
		inMigration: true,
		ses:         ses,
	}
	defer tempExecCtx.Close()
	return doComQuery(ses, tempExecCtx, &UserInput{sql: "use " + quoteIdentifierForSQL(d.db)})
}

func Migrate(ctx context.Context, ses *Session, req *query.MigrateConnToRequest) error {
	ses.EnterFPrint(FPMigrate)
	defer ses.ExitFPrint(FPMigrate)
	parameters := getPu(ses.GetService()).SV

	if ctx == nil {
		ctx = ses.GetTxnHandler().GetTxnCtx()
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	// The proxy handshakes with the original login credentials. It must
	// keep the source if that login no longer reproduces its role selection.
	currentRole := migrationRoleState(ses)
	sourceRole := req.RoleState
	if currentRole == nil || sourceRole == nil ||
		currentRole.AccountID != sourceRole.AccountID || currentRole.UserID != sourceRole.UserID ||
		currentRole.AllSecondaryRoles != sourceRole.AllSecondaryRoles ||
		sourceRole.LowerCaseTableNames < 0 || sourceRole.LowerCaseTableNames > 2 {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	if currentRole.PrimaryRoleName != sourceRole.PrimaryRoleName || currentRole.PrimaryRoleID != sourceRole.PrimaryRoleID {
		if currentRole.PrimaryRoleName == "" || sourceRole.PrimaryRoleName == "" {
			return moerr.GetOkExpectedNotSafeToStartTransfer()
		}
		return moerr.GetOkExpectedMigrationRoleChanged()
	}
	for _, stmt := range req.PrepareStmts {
		if stmt == nil || len(stmt.ReplayProof) != sha256.Size {
			return moerr.GetOkExpectedNotSafeToStartTransfer()
		}
	}
	if currentRole.LowerCaseTableNames != sourceRole.LowerCaseTableNames {
		return moerr.GetOkExpectedMigrationTableNameModeChanged()
	}
	// USE is replayed as an internal statement and updates ROW_COUNT().
	// Restore the source session value after all replay work has finished.
	defer restoreRowCount(ses, ses.GetProc(), req.LastAffectedRows)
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
	// Replayed statements must observe at least the source session's commits.
	var snapshot migrationSnapshot
	hasSnapshot := len(req.UserDefinedVars) != 0
	if hasSnapshot {
		var decodeErr error
		snapshot, decodeErr = decodeMigrationSnapshot(req.UserDefinedVars)
		if decodeErr != nil {
			return decodeErr
		}
		ses.updateLastCommitTS(snapshot.LastCommitTS)
	}
	pending, err := replayMigrationVariables(migrationCtx, ses, req.SetVarStmts, hasSnapshot)
	if err != nil {
		return err
	}

	dbm := newDBMigration(req.DB)
	if err := dbm.Migrate(migrationCtx, ses); err != nil {
		if cause := context.Cause(migrationCtx); cause != nil {
			return cause
		}
		ses.Warnf(migrationCtx, "the database %s may have been deleted, "+
			"so continue to mirgrate session, conn ID: %d, err: %v",
			req.DB, req.ConnID, err)
	}

	if cause := context.Cause(migrationCtx); cause != nil {
		return cause
	}
	// Restore final values after the SET journal and before preparing statements
	// that may bind user-variable type metadata.
	if snapshot.AccessMode != tree.ACCESS_MODE_NONE {
		if err := ses.SetSessionSysVar(migrationCtx, "transaction_read_only", snapshot.AccessMode == tree.ACCESS_MODE_READ_ONLY); err != nil {
			return err
		}
	}
	isolationLevel := snapshot.SessionIsolation
	explicitIsolation := isolationLevel != ""
	if !explicitIsolation {
		isolationLevel = snapshot.ImplicitSessionIsolation
	}
	if isolationLevel != "" {
		if err := ses.SetSessionSysVar(migrationCtx, "transaction_isolation", isolationLevel); err != nil {
			return err
		}
		ses.isolationExplicit.Store(explicitIsolation)
	}
	if hasSnapshot {
		_, dstOverridden := ses.rawSessionTimestampOverride()
		if snapshot.TimestampOverride != 0 || dstOverridden {
			if err := ses.SetSessionSysVar(migrationCtx, "timestamp", snapshot.TimestampOverride); err != nil {
				return err
			}
		}
	}
	if snapshot.UserVars != nil {
		ses.mu.Lock()
		ses.userDefinedVars = snapshot.UserVars
		ses.mu.Unlock()
	}
	if err := replayMigrationPrepares(migrationCtx, ses, req.PrepareStmts); err != nil {
		return err
	}
	if cause := context.Cause(migrationCtx); cause != nil {
		return cause
	}
	// PREPARE and SET replay must not replace the source session's status.
	setFoundRows(ses, ses.GetProc(), snapshot.FoundRows)
	ses.showFields.Store(snapshot.ShowFields)
	// A refused transfer discards the destination session. Publish its
	// CN-wide changes only once all replay and snapshot checks have passed.
	for name, value := range pending {
		moruntime.ServiceRuntime(ses.service).SetGlobalVariables(name, value)
	}
	return nil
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

func setUserUnlock(ctx context.Context, userName string, bh BackgroundExec) error {
	var (
		sql string
		err error
	)
	sql = getSqlForUpdateUnlcokStatusOfUser(userStatusUnlock, userName)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	return nil
}

func increaseLoginAttempts(ctx context.Context, userName string, bh BackgroundExec) error {
	var (
		sql string
		err error
	)
	sql = getSqlForUpdateLoginAttemptsOfUser(userName)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	return nil
}

func updateLockTime(ctx context.Context, userName string, bh BackgroundExec) error {
	var (
		sql string
		err error
	)
	sql = getSqlForUpdateLockTimeOfUser(userName)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	return nil
}

func setUserLock(ctx context.Context, userName string, bh BackgroundExec) error {
	var (
		sql string
		err error
	)
	sql = getSqlForUpdateStatusLockOfUser(userStatusLock, userName)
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
