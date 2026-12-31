// Copyright 2022 Matrix Origin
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

package client

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	gotrace "runtime/trace"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	commonruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/txn/util"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

var (
	readTxnErrors = map[uint16]struct{}{
		moerr.ErrTAERead:      {},
		moerr.ErrRpcError:     {},
		moerr.ErrWaitTxn:      {},
		moerr.ErrTxnNotFound:  {},
		moerr.ErrTxnNotActive: {},
	}
	writeTxnErrors = map[uint16]struct{}{
		moerr.ErrTAEWrite:     {},
		moerr.ErrRpcError:     {},
		moerr.ErrTxnNotFound:  {},
		moerr.ErrTxnNotActive: {},
	}
	commitTxnErrors = map[uint16]struct{}{
		moerr.ErrTAECommit:               {},
		moerr.ErrTAERollback:             {},
		moerr.ErrTAEPrepare:              {},
		moerr.ErrRpcError:                {},
		moerr.ErrTxnNotFound:             {},
		moerr.ErrTxnNotActive:            {},
		moerr.ErrLockTableBindChanged:    {},
		moerr.ErrCannotCommitOrphan:      {},
		moerr.ErrCannotCommitOnInvalidCN: {},
	}
	rollbackTxnErrors = map[uint16]struct{}{
		moerr.ErrTAERollback:  {},
		moerr.ErrRpcError:     {},
		moerr.ErrTxnNotFound:  {},
		moerr.ErrTxnNotActive: {},
	}

	//runningSQLWaitTimeout = 2 * time.Minute
	runningSQLWaitTimeout = 30 * time.Second

	errMultiTNTransaction = "transactions spanning more than one TN shard are unsupported"
)

const lockTableBindCheckInterval = 3 * time.Minute

type runSQLSkipTokenKey struct{}

func WithRunSQLSkipToken(ctx context.Context, token uint64) context.Context {
	if token == 0 {
		return ctx
	}
	return context.WithValue(ctx, runSQLSkipTokenKey{}, token)
}

func runSQLSkipTokenFromCtx(ctx context.Context) uint64 {
	if ctx == nil {
		return 0
	}
	if v := ctx.Value(runSQLSkipTokenKey{}); v != nil {
		if token, ok := v.(uint64); ok {
			return token
		}
	}
	return 0
}

// WithUserTxn setup user transaction flag. Only user transactions need to be controlled for the maximum
// number of active transactions.
func WithUserTxn() TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options = tc.opts.options.WithUserTxn()
	}
}

// WithTxnReadyOnly setup readonly flag
func WithTxnReadyOnly() TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options = tc.opts.options.WithReadOnly()
	}
}

// WithTxnCNCoordinator set cn txn coordinator
func WithTxnCNCoordinator() TxnOption {
	return func(tc *txnOperator) {
		tc.opts.coordinator = true
	}
}

// WithTxnLockService set txn lock service
func WithTxnLockService(lockService lockservice.LockService) TxnOption {
	return func(tc *txnOperator) {
		tc.lockService = lockService
	}
}

// WithTxnLockWaitTimeout sets the session-level lock wait timeout on the txn.
// If set, the lock service will use this value instead of the global config.
func WithTxnLockWaitTimeout(timeout time.Duration) TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options.LockWaitTimeout = int64(timeout)
	}
}

// WithBoundedTxnUnlock bounds the wait for remote lock release after the
// transaction outcome is known. Healthy unlocks complete inline without
// consuming deferred cleanup capacity; failed or timed-out unlocks hand off to
// lockservice's bounded sweeper, and new transactions wait cancellably before
// acquiring locks only when deferred cleanup backlog is full.
func WithBoundedTxnUnlock(wait time.Duration) TxnOption {
	return func(tc *txnOperator) {
		tc.opts.unlockWait = wait
	}
}

// WithTxnCreateBy set txn create by.
func WithTxnCreateBy(
	accountID uint32,
	userName string,
	sessionID string,
	connectionID uint32) TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options.CN = tc.sid
		tc.opts.options.SessionID = sessionID
		tc.opts.options.ConnectionID = connectionID
		tc.opts.options.AccountID = accountID
		tc.opts.options.UserName = userName
	}
}

// WithTxnCacheWrite Set cache write requests, after each Write call, the request will not be sent
// to the TN node immediately, but stored in the Coordinator's memory, and the Coordinator will
// choose the right time to send the cached requests. The following scenarios trigger the sending
// of requests to DN:
//  1. Before read, because the Coordinator is not aware of the format and content of the written data,
//     it is necessary to send the cached write requests to the corresponding TN node each time Read is
//     called, used to implement "read your write".
//  2. Before commit, obviously, the cached write requests needs to be sent to the corresponding TN node
//     before commit.
func WithTxnCacheWrite() TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options = tc.opts.options.WithEnableCacheWrite()
		// Lazy init: only allocate when actually caching writes
	}
}

// WithSnapshotTS use a spec snapshot timestamp to build TxnOperator.
func WithSnapshotTS(ts timestamp.Timestamp) TxnOption {
	return func(tc *txnOperator) {
		tc.opts.explicitSnapshot = true
		tc.mu.txn.SnapshotTS = ts
	}
}

// WithTxnMode set txn mode
func WithTxnMode(value txn.TxnMode) TxnOption {
	return func(tc *txnOperator) {
		tc.mu.txn.Mode = value
	}
}

// WithTxnIsolation set txn isolation
func WithTxnIsolation(value txn.TxnIsolation) TxnOption {
	return func(tc *txnOperator) {
		tc.mu.txn.Isolation = value
	}
}

// WithTxnSkipLock skip txn lock on specified tables
func WithTxnSkipLock(
	tables []uint64,
	modes []lock.LockMode) TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options.SkipLockTables = append(tc.opts.options.SkipLockTables, tables...)
		tc.opts.options.SkipLockTableModes = append(tc.opts.options.SkipLockTableModes, modes...)
	}
}

// WithTxnEnableCheckDup enable check duplicate before commit to TN
func WithTxnEnableCheckDup() TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options = tc.opts.options.WithEnableCheckDup()
	}
}

func WithDisableWaitPaused() TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options = tc.opts.options.WithDisableWaitPaused()
	}
}

func WithSessionInfo(info string) TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options.SessionInfo = info
	}
}

func WithBeginAutoCommit(begin, autocommit bool) TxnOption {
	return func(tc *txnOperator) {
		tc.opts.options.ByBegin = begin
		tc.opts.options.Autocommit = autocommit
	}
}

func WithSkipPushClientReady() TxnOption {
	return func(tc *txnOperator) {
		tc.opts.skipWaitPushClient = true
	}
}

// WithTxnMode set txn mode
func WithWaitActiveHandle(fn func()) TxnOption {
	return func(tc *txnOperator) {
		tc.opts.waitActiveHandle = fn
	}
}

// WithFootPrints sets external footPrints for debugging.
// The footPrints is typically owned by session and shared across transactions.
func WithFootPrints(fp *footPrints) TxnOption {
	return func(tc *txnOperator) {
		tc.reset.fprints = fp
	}
}

type txnOperator struct {
	sid                 string
	logger              *log.MOLogger
	sender              rpc.TxnSender
	clock               clock.Clock
	lockService         lockservice.LockService
	timestampWaiter     TimestampWaiter
	terminalCall        atomic.Uint32
	generation          atomic.Uint64
	catalogReadRevision atomic.Uint64

	// Published snapshot writes hold both mu and snapshotMu. GC reads
	// under snapshotMu alone so it never waits for logtail or RPCs under mu.
	// Never acquire another lock while holding snapshotMu.
	snapshotMu     sync.Mutex
	priorSnapshots statementSnapshots

	mu struct {
		sync.RWMutex
		waitActive             bool
		closed                 bool
		restarting             bool
		terminalAction         txnTerminalAction
		terminalOutcome        txnTerminalOutcome
		txn                    txn.TxnMeta
		cachedWrites           map[uint64][]txn.TxnRequest
		lockTables             []lock.LockTable
		callbacks              *txnEventCallbacks
		statementCallbackStart int
		retry                  bool
		lockSeq                uint64
		waitLocks              map[uint64]Lock
		lastLockTableBindCheck time.Time
		lockTableBindChanged   bool
		flag                   uint32
		abortErr               error
		locallyAborted         bool
	}

	reset struct {
		txnID                              []byte
		parent                             atomic.Pointer[txnOperator]
		waiter                             *activeTxnWaiter
		waitActiveCost                     time.Duration
		createAt                           time.Time
		admittedAt                         time.Time // Abort cutoff set under client.mu before queue or shard publication.
		commitAt                           time.Time
		createTs                           timestamp.Timestamp
		cannotCleanWorkspace               atomic.Bool
		workspace                          Workspace
		commitCounter                      counter
		rollbackCounter                    counter
		runSQLTracker                      runSQLTracker
		incrStmtCounter                    counter
		rollbackStmtCounter                counter
		fprints                            *footPrints
		commitErr                          error
		commitNeedsResolution              bool
		commitDeadline                     time.Time
		commitSequence                     uint64
		unknownCommitResolutionTransferred bool
		internalUnknownCommitAdmissionHeld bool
		tryAcquireUnknownCommit            func() bool
		unknownCommitResolved              func()
		boundedUnlock                      *lockservice.BoundedUnlockToken
		lastBoundedUnlockStatus            atomic.Uint32
		rollbackUnlockOnly                 atomic.Bool
		cache                              sync.Map
	}

	opts struct {
		coordinator           bool
		skipWaitPushClient    bool
		options               txn.TxnOptions
		waitActiveHandle      func()
		snapshotAdmission     *SnapshotAdmission
		authorizationSnapshot *SnapshotAdmission
		explicitSnapshot      bool
		unlockWait            time.Duration
	}
}

type txnAbortError struct {
	err error
}

func (a *txnAbortError) cause() error {
	if a == nil {
		return nil
	}
	return a.err
}

// commitDeadlineFallback bounds only TN admission for callers that do not
// provide a context deadline. It does not alter the caller context or cancel a
// normal Commit. The finite value lets unknown-commit fencing be collected
// without keeping one permanent tombstone per transaction.
const commitDeadlineFallback = 24 * time.Hour

type runSQLTracker struct {
	// Tracks running SQL by token so callers can cancel and wait during retry/rollback/commit.
	// Usage: EnterRunSqlWithTokenAndSQL registers a token+cancel; ExitRunSqlWithToken unregisters it;
	// CancelAndWaitRunningSQL cancels other tokens and waits for them to exit.
	mu           sync.Mutex
	activeTokens map[uint64]runSQLInfo
	nextID       uint64
	enterCount   uint64
	exitCount    uint64
	cond         *sync.Cond
	sealed       atomic.Bool
	onDrained    func()
	abort        atomic.Pointer[txnAbortError] // unique to this generation, published with the admission seal
}

// closeAwareTimestampWaiter is an optional fast path for waiters that can
// observe txn-client shutdown without allocating a derived context per New.
type closeAwareTimestampWaiter interface {
	GetTimestampWithClose(context.Context, timestamp.Timestamp, <-chan struct{}) (timestamp.Timestamp, error)
}

type txnTerminalAction uint8

const (
	txnTerminalActionNone txnTerminalAction = iota
	txnTerminalActionRollbackAfterRunningSQL
)

// txnTerminalOutcome records whether the previous generation reached a state
// that is safe to reuse. Completion of a terminal function or callback alone
// is not sufficient: an unresolved workspace, TN, or lock responsibility must
// keep RestartTxn sealed.
type txnTerminalOutcome uint8

const (
	txnTerminalOutcomeNone txnTerminalOutcome = iota
	txnTerminalOutcomePending
	txnTerminalOutcomeSucceeded
	txnTerminalOutcomeFailed
)

type txnTerminalCallState uint32

const (
	txnTerminalCallIdle txnTerminalCallState = iota
	txnTerminalCallActive
	txnTerminalCallSealed
)

type runSQLInfo struct {
	cancel func(error)
	sql    string
	start  time.Time
}

func (t *runSQLTracker) ensureInitLocked() {
	if t.activeTokens == nil {
		t.activeTokens = make(map[uint64]runSQLInfo)
	}
	if t.cond == nil {
		t.cond = sync.NewCond(&t.mu)
	}
}

func (t *runSQLTracker) reset(sealed bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.activeTokens != nil {
		for k := range t.activeTokens {
			delete(t.activeTokens, k)
		}
	}
	// Token IDs span the operator lifetime. Reusing them across RestartTxn
	// would let a stale old-generation Exit alias a current token.
	t.enterCount = 0
	t.exitCount = 0
	t.sealed.Store(sealed)
	t.onDrained = nil
	t.abort.Store(nil)
	// Keep cond, no need to recreate
}

func (t *runSQLTracker) open() {
	t.mu.Lock()
	t.sealed.Store(false)
	t.mu.Unlock()
}

func (t *runSQLTracker) notifyLocked() {
	t.cond.Broadcast()
}

func (t *runSQLTracker) enterTokenWithSQL(cancel context.CancelFunc, sql string) uint64 {
	var cancelCause func(error)
	if cancel != nil {
		cancelCause = func(error) { cancel() }
	}
	token, _ := t.enterTokenWithSQLCause(cancelCause, sql)
	return token
}

func (t *runSQLTracker) enterTokenWithSQLCause(cancel func(error), sql string) (uint64, *txnAbortError) {
	t.mu.Lock()
	t.ensureInitLocked()
	// Never wrap token IDs. Capture the rejection before invoking caller code,
	// which can outlive this generation because no token was registered.
	if t.sealed.Load() || t.nextID == ^uint64(0) {
		abort := t.abort.Load()
		t.mu.Unlock()
		if cancel != nil {
			cancel(abort.cause())
		}
		return 0, abort
	}
	t.nextID++
	token := t.nextID
	t.activeTokens[token] = runSQLInfo{
		cancel: cancel,
		sql:    trimSQLForTracker(sql),
		start:  time.Now(),
	}
	t.enterCount++
	t.notifyLocked()
	t.mu.Unlock()
	return token, nil
}

func (t *runSQLTracker) exitToken(token uint64) *txnAbortError {
	if token == 0 {
		return nil
	}
	t.mu.Lock()
	t.ensureInitLocked()
	if _, ok := t.activeTokens[token]; !ok {
		t.mu.Unlock()
		return nil
	}
	abort := t.abort.Load()
	t.exitCount++
	delete(t.activeTokens, token)
	var callback func()
	if t.sealed.Load() && len(t.activeTokens) == 0 {
		callback = t.onDrained
		t.onDrained = nil
	}
	t.notifyLocked()
	t.mu.Unlock()

	if callback != nil {
		go callback()
	}
	return abort
}

func (t *runSQLTracker) active() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.activeTokens) != 0
}

func (t *runSQLTracker) counterString() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return fmt.Sprintf("enter:%d, exit:%d", t.enterCount, t.exitCount)
}

// sealAndRunWhenDrained permanently rejects new SQL tokens and runs fn once
// every previously registered token has exited. Sealing and registration share
// one lock, so cleanup cannot race a new SQL statement into the workspace.
func (t *runSQLTracker) sealAndRunWhenDrained(fn func()) {
	if fn == nil {
		return
	}

	t.mu.Lock()
	if t.sealed.Load() && t.onDrained != nil {
		t.mu.Unlock()
		return
	}
	t.sealed.Store(true)
	cancels := make([]func(error), 0, len(t.activeTokens))
	for _, info := range t.activeTokens {
		if info.cancel != nil {
			cancels = append(cancels, info.cancel)
		}
	}
	if len(t.activeTokens) == 0 {
		t.mu.Unlock()
		go fn()
		return
	}
	t.onDrained = fn
	cause := t.abort.Load().cause()
	t.mu.Unlock()
	for _, cancel := range cancels {
		cancel(cause)
	}
}

func (t *runSQLTracker) sealAndCancelAllExcept(skipToken uint64) {
	cancels, cause := t.sealAndCollectCancelsExcept(skipToken, nil)
	for _, cancel := range cancels {
		cancel(cause)
	}
}

// Publish the first fence and seal admission atomically with respect to exit.
// Invoke the returned callbacks outside both the tracker and operator locks.
func (t *runSQLTracker) sealAndCollectCancelsExcept(skipToken uint64, reason error) ([]func(error), error) {
	t.mu.Lock()
	t.sealed.Store(true)
	if reason != nil && t.abort.Load() == nil {
		t.abort.Store(&txnAbortError{err: reason})
	}
	cause := t.abort.Load().cause()
	cancels := make([]func(error), 0, len(t.activeTokens))
	for token, info := range t.activeTokens {
		if token != skipToken && info.cancel != nil {
			cancels = append(cancels, info.cancel)
		}
	}
	t.mu.Unlock()
	return cancels, cause
}

func (t *runSQLTracker) seal() {
	t.mu.Lock()
	t.sealed.Store(true)
	t.mu.Unlock()
}

// sealForRestart prevents a restarted operator from accepting an old SQL
// registration after its tracker has been checked. Restart is only safe after
// every SQL token from the previous transaction has exited.
func (t *runSQLTracker) sealForRestart() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.activeTokens) != 0 {
		return false
	}
	t.sealed.Store(true)
	return true
}

func (t *runSQLTracker) cancelAllExcept(keepToken uint64, skipToken uint64) {
	t.mu.Lock()
	t.ensureInitLocked()
	cancels := make([]func(error), 0, len(t.activeTokens))
	for token, info := range t.activeTokens {
		if token == keepToken || token == skipToken || info.cancel == nil {
			continue
		}
		cancels = append(cancels, info.cancel)
	}
	cause := t.abort.Load().cause()
	t.mu.Unlock()

	for _, cancel := range cancels {
		cancel(cause)
	}
}

func (t *runSQLTracker) waitExcept(ctx context.Context, keepToken uint64, skipToken uint64) error {
	for {
		t.mu.Lock()
		wait := t.shouldWaitLocked(keepToken, skipToken)
		if !wait {
			t.mu.Unlock()
			return nil
		}
		if ctx.Err() != nil {
			t.mu.Unlock()
			return ctx.Err()
		}
		stop := context.AfterFunc(ctx, func() {
			t.mu.Lock()
			t.cond.Broadcast()
			t.mu.Unlock()
		})
		t.cond.Wait()
		stop()
		t.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (t *runSQLTracker) shouldWaitLocked(keepToken uint64, skipToken uint64) bool {
	t.ensureInitLocked()
	if keepToken == 0 {
		// Commit/Rollback waits for all running SQL to exit.
		if len(t.activeTokens) == 0 {
			return false
		}
		if skipToken == 0 && len(t.activeTokens) > 0 {
			return true
		}
		for token := range t.activeTokens {
			if token != skipToken {
				return true
			}
		}
		return false
	}
	// Wait only for higher tokens to break circular waits between concurrent retries.
	for token := range t.activeTokens {
		if token > keepToken && token != skipToken {
			return true
		}
	}
	return false
}

func (t *runSQLTracker) waitingInfo(keepToken uint64, skipToken uint64) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()

	type waitInfo struct {
		token uint64
		sql   string
		start time.Time
	}
	infos := make([]waitInfo, 0, len(t.activeTokens))
	for token, info := range t.activeTokens {
		if (keepToken == 0 || token > keepToken) && token != skipToken {
			infos = append(infos, waitInfo{token: token, sql: info.sql, start: info.start})
		}
	}
	slices.SortFunc(infos, func(a, b waitInfo) int {
		return cmp.Compare(a.token, b.token)
	})
	sqls := make([]string, 0, len(infos))
	for _, info := range infos {
		sql := strings.TrimSpace(info.sql)
		if sql == "" {
			sql = "<unknown>"
		}
		sqls = append(sqls, fmt.Sprintf("token=%d age=%s sql=%s", info.token, time.Since(info.start), trimSQL(sql)))
	}
	return sqls
}

func newTxnOperator(
	sid string,
	logger *log.MOLogger,
	clock clock.Clock,
	sender rpc.TxnSender,
	txnMeta txn.TxnMeta,
	options ...TxnOption,
) *txnOperator {
	tc := &txnOperator{
		sid:    sid,
		logger: logger,
		sender: sender,
		clock:  clock,
	}

	tc.init(txnMeta, options...)
	return tc
}

func (tc *txnOperator) init(
	txnMeta txn.TxnMeta,
	options ...TxnOption,
) {
	tc.initWithRunSQLGate(txnMeta, false, options...)
}

func (tc *txnOperator) initForRestart(
	txnMeta txn.TxnMeta,
	options ...TxnOption,
) {
	tc.initWithRunSQLGate(txnMeta, true, options...)
}

func (tc *txnOperator) initWithRunSQLGate(
	txnMeta txn.TxnMeta,
	sealRunSQL bool,
	options ...TxnOption,
) {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	tc.initReset(sealRunSQL)
	tc.priorSnapshots = statementSnapshots{}
	tc.initProtectedFields(sealRunSQL)
	tc.generation.Add(1)
	tc.catalogReadRevision.Add(1)

	tc.mu.txn = txnMeta
	tc.reset.txnID = txnMeta.ID
	tc.reset.createAt = time.Now()
	tc.reset.createTs, _ = tc.clock.Now()
	for _, opt := range options {
		opt(tc)
	}
	tc.adjust()
	util.LogTxnCreated(tc.logger, tc.mu.txn)

	if tc.opts.options.UserTxn() {
		v2.TxnUserCounter.Inc()
	} else {
		v2.TxnInternalCounter.Inc()
	}
}

func (tc *txnOperator) initReset(sealRunSQL bool) {
	tc.opts.unlockWait = 0
	tc.reset.txnID = nil
	tc.reset.parent.Store(nil)
	tc.reset.waiter = nil
	tc.reset.waitActiveCost = 0
	tc.reset.createAt = time.Time{}
	tc.reset.admittedAt = time.Time{}
	tc.reset.commitAt = time.Time{}
	tc.reset.createTs = timestamp.Timestamp{}
	tc.reset.cannotCleanWorkspace.Store(false)
	tc.reset.workspace = nil
	tc.reset.commitCounter = counter{}
	tc.reset.rollbackCounter = counter{}
	tc.reset.runSQLTracker.reset(sealRunSQL)
	tc.reset.incrStmtCounter = counter{}
	tc.reset.rollbackStmtCounter = counter{}
	// fprints is external pointer, don't reset here
	tc.reset.commitErr = nil
	tc.reset.commitNeedsResolution = false
	tc.reset.commitDeadline = time.Time{}
	tc.reset.commitSequence = 0
	tc.reset.unknownCommitResolutionTransferred = false
	tc.reset.internalUnknownCommitAdmissionHeld = false
	tc.reset.tryAcquireUnknownCommit = nil
	tc.reset.unknownCommitResolved = nil
	tc.reset.boundedUnlock = nil
	tc.reset.lastBoundedUnlockStatus.Store(uint32(lockservice.BoundedUnlockNone))
	tc.reset.rollbackUnlockOnly.Store(false)
	tc.reset.cache = sync.Map{}
}

func (tc *txnOperator) initProtectedFields(sealTerminalCall bool) {
	tc.mu.waitActive = false
	tc.mu.closed = false
	tc.mu.restarting = false
	terminalState := txnTerminalCallIdle
	if sealTerminalCall {
		terminalState = txnTerminalCallSealed
	}
	tc.terminalCall.Store(uint32(terminalState))
	tc.mu.terminalAction = txnTerminalActionNone
	tc.mu.terminalOutcome = txnTerminalOutcomeNone
	tc.mu.retry = false
	tc.mu.lockSeq = 0
	tc.mu.flag = 0
	tc.mu.abortErr = nil
	tc.mu.locallyAborted = false
	tc.mu.txn = txn.TxnMeta{}
	tc.mu.lastLockTableBindCheck = time.Time{}
	tc.mu.lockTableBindChanged = false
	tc.mu.lockTables = tc.mu.lockTables[:0]
	if tc.mu.cachedWrites != nil {
		for k := range tc.mu.cachedWrites {
			delete(tc.mu.cachedWrites, k)
		}
	}
	tc.mu.callbacks = nil
	tc.mu.statementCallbackStart = 0
	if tc.mu.waitLocks != nil {
		for k := range tc.mu.waitLocks {
			delete(tc.mu.waitLocks, k)
		}
	}
}

func (tc *txnOperator) IsSnapOp() bool {
	return tc.reset.parent.Load() != nil
}

func (tc *txnOperator) CloneSnapshotOp(snapshot timestamp.Timestamp) TxnOperator {
	op := &txnOperator{}
	op.mu.txn = txn.TxnMeta{
		SnapshotTS: snapshot,
		ID:         tc.mu.txn.ID,
		TNShards:   tc.mu.txn.TNShards,
	}
	op.reset.txnID = op.mu.txn.ID

	op.reset.workspace = tc.reset.workspace.CloneSnapshotWS()
	op.reset.workspace.BindTxnOp(op)
	op.logger = tc.logger
	op.sender = tc.sender
	op.timestampWaiter = tc.timestampWaiter

	op.reset.parent.Store(tc)
	return op
}

func newTxnOperatorWithSnapshot(
	logger *log.MOLogger,
	sender rpc.TxnSender,
	snapshot txn.CNTxnSnapshot,
) *txnOperator {
	tc := &txnOperator{sender: sender, logger: logger}
	tc.reset.txnID = snapshot.Txn.ID
	tc.opts.options = snapshot.Options
	tc.mu.txn = snapshot.Txn
	tc.mu.txn.Mirror = true
	tc.mu.lockTables = snapshot.LockTables
	tc.mu.flag = snapshot.Flag

	tc.adjust()
	util.LogTxnCreated(tc.logger, tc.mu.txn)
	return tc
}

func (tc *txnOperator) waitActive(ctx context.Context) error {
	if tc.reset.waiter == nil {
		return nil
	}

	tc.setWaitActive(true)
	if tc.opts.waitActiveHandle != nil {
		tc.opts.waitActiveHandle()
	}

	defer func() {
		tc.setWaitActive(false)
	}()

	tc.mu.RLock()
	defer tc.mu.RUnlock()
	start := time.Now()
	err := tc.reset.waiter.wait(ctx)
	cost := time.Since(start)
	tc.reset.waitActiveCost = cost
	v2.TxnWaitActiveDurationHistogram.Observe(cost.Seconds())
	return err
}

func (tc *txnOperator) GetWaitActiveCost() time.Duration {
	return tc.reset.waitActiveCost
}

// LockWaitTimeoutFromTxn returns the lock wait timeout from a txn operator, or 0.
// The timeout is stored in TxnOptions as a time.Duration in nanoseconds.
func LockWaitTimeoutFromTxn(op TxnOperator) time.Duration {
	if op == nil {
		return 0
	}
	return time.Duration(op.TxnOptions().LockWaitTimeout)
}

func (tc *txnOperator) notifyActive() {
	if tc.reset.waiter == nil {
		panic("BUG: notify active on non-waiter txn operator")
	}
	tc.reset.waiter.complete(nil)
}

func (tc *txnOperator) AddWorkspace(workspace Workspace) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.reset.workspace = workspace
	tc.catalogReadRevision.Add(1)
}

func (tc *txnOperator) GetWorkspace() Workspace {
	return tc.reset.workspace
}

func (tc *txnOperator) adjust() {
	if tc.sender == nil {
		tc.logger.Fatal("missing txn sender")
	}
	if len(tc.mu.txn.ID) == 0 {
		tc.logger.Fatal("missing txn id")
	}
	if tc.opts.options.ReadOnly() && tc.opts.options.CacheWriteEnabled() {
		tc.logger.Fatal("readyOnly and delayWrites cannot both be set")
	}
}

func (tc *txnOperator) Txn() txn.TxnMeta {
	return tc.getTxnMeta(false)
}

func (tc *txnOperator) TxnRef() *txn.TxnMeta {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	return &tc.mu.txn
}

func (tc *txnOperator) SnapshotTS() timestamp.Timestamp {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	return tc.mu.txn.SnapshotTS
}

// A lock conflict can advance RC while a child continues to consume
// batches at an earlier snapshot. Keep the common single move inline.
// Additional points are append-only until the next statement takes over.
const maxPriorSnapshots = 16

type statementSnapshots struct {
	first   types.TS
	extra   []types.TS
	omitted types.TS
}

func (s *statementSnapshots) remember(point types.TS) {
	switch {
	case s.first.IsEmpty():
		s.first = point
	case len(s.extra) < maxPriorSnapshots-1:
		s.extra = append(s.extra, point)
	case s.omitted.IsEmpty() || point.LT(&s.omitted):
		s.omitted = point
	}
}

// The caller holds the queue or active shard lock, excluding removal and
// restart. A copied slice prefix remains immutable after the lock is released.
func (tc *txnOperator) snapshotsForGC() (timestamp.Timestamp, statementSnapshots) {
	tc.snapshotMu.Lock()
	defer tc.snapshotMu.Unlock()
	return tc.mu.txn.SnapshotTS, tc.priorSnapshots
}

func (tc *txnOperator) SetSnapshotTS(ts timestamp.Timestamp) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.setSnapshotTSLocked(ts, nil)
}

func (tc *txnOperator) setSnapshotTSLocked(ts timestamp.Timestamp, waiter TimestampWaiter) {
	tc.catalogReadRevision.Add(1)
	tc.snapshotMu.Lock()
	ts = snapshotAtPublication(ts, waiter)
	if prev := tc.mu.txn.SnapshotTS; !prev.IsEmpty() && !prev.Equal(ts) {
		tc.priorSnapshots.remember(types.TimestampToTS(prev))
	}
	tc.mu.txn.SnapshotTS = ts
	tc.snapshotMu.Unlock()
}

func (tc *txnOperator) CreateTS() timestamp.Timestamp {
	return tc.reset.createTs
}

func (tc *txnOperator) Status() txn.TxnStatus {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	return tc.mu.txn.Status
}

func (tc *txnOperator) RequireAutoIncrEpochFenceCommit() {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.mu.txn.RequireAutoIncrEpochFenceCommit = true
}

func (tc *txnOperator) Snapshot() (txn.CNTxnSnapshot, error) {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if err := tc.checkStatus(true); err != nil {
		return txn.CNTxnSnapshot{}, err
	}
	return txn.CNTxnSnapshot{
		Txn:        tc.mu.txn,
		LockTables: tc.mu.lockTables,
		Options:    tc.opts.options,
		Flag:       tc.mu.flag,
	}, nil
}

func (tc *txnOperator) UpdateSnapshot(
	ctx context.Context,
	ts timestamp.Timestamp) error {
	return tc.updateSnapshot(ctx, ts, nil)
}

func (tc *txnOperator) updateSnapshotWithClose(
	ctx context.Context,
	ts timestamp.Timestamp,
	closeC <-chan struct{},
) error {
	return tc.updateSnapshot(ctx, ts, closeC)
}

func (tc *txnOperator) updateSnapshot(
	ctx context.Context,
	ts timestamp.Timestamp,
	closeC <-chan struct{},
) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if err := tc.checkStatus(true); err != nil {
		return err
	}

	// ony push model support RC isolation
	if tc.timestampWaiter == nil {
		return nil
	}

	var (
		next timestamp.Timestamp
		err  error
	)
	if waiter, ok := tc.timestampWaiter.(closeAwareTimestampWaiter); ok {
		next, err = waiter.GetTimestampWithClose(ctx, ts, closeC)
	} else {
		next, err = tc.timestampWaiter.GetTimestamp(ctx, ts)
	}
	if err != nil {
		return err
	}
	tc.setSnapshotTSLocked(next, tc.timestampWaiter)
	return nil
}

func (tc *txnOperator) ApplySnapshot(data []byte) error {
	if !tc.opts.coordinator {
		tc.logger.Fatal("apply snapshot on non-coordinator txn operator")
	}

	tc.mu.Lock()
	defer tc.mu.Unlock()

	if err := tc.checkStatus(true); err != nil {
		return err
	}

	snapshot := &txn.CNTxnSnapshot{}
	if err := snapshot.Unmarshal(data); err != nil {
		return err
	}

	if !bytes.Equal(snapshot.Txn.ID, tc.mu.txn.ID) {
		tc.logger.Fatal("apply snapshot with invalid txn id")
	}

	// apply locked tables in other cn
	for _, v := range snapshot.LockTables {
		if err := tc.doAddLockTableLocked(v); err != nil {
			return err
		}
	}

	for _, tn := range snapshot.Txn.TNShards {
		has := false
		for _, v := range tc.mu.txn.TNShards {
			if v.ShardID == tn.ShardID {
				has = true
				break
			}
		}

		if !has {
			tc.mu.txn.TNShards = append(tc.mu.txn.TNShards, tn)
		}
	}
	if tc.mu.txn.SnapshotTS.Less(snapshot.Txn.SnapshotTS) {
		tc.setSnapshotTSLocked(snapshot.Txn.SnapshotTS, nil)
	}
	if snapshot.Txn.RequireAutoIncrEpochFenceCommit {
		tc.mu.txn.RequireAutoIncrEpochFenceCommit = true
	}
	util.LogTxnUpdated(tc.logger, tc.mu.txn)
	return nil
}

func (tc *txnOperator) Read(ctx context.Context, requests []txn.TxnRequest) (*rpc.SendResult, error) {
	util.LogTxnRead(tc.logger, tc.getTxnMeta(false))

	for idx := range requests {
		requests[idx].Method = txn.TxnMethod_Read
	}

	if err := tc.validate(ctx, false); err != nil {
		return nil, err
	}

	requests = tc.maybeInsertCachedWrites(requests, false)
	result, err := tc.doSend(ctx, requests, false)
	return tc.trimResponses(tc.handleError(ctx, result, err, false))
}

func (tc *txnOperator) Write(ctx context.Context, requests []txn.TxnRequest) (*rpc.SendResult, error) {
	util.LogTxnWrite(tc.logger, tc.getTxnMeta(false))
	return tc.doWrite(ctx, requests, false)
}

func (tc *txnOperator) WriteAndCommit(
	ctx context.Context,
	requests []txn.TxnRequest,
) (resp *rpc.SendResult, err error) {
	if err := tc.claimTerminalCall(); err != nil {
		return nil, err
	}
	defer tc.releaseTerminalCall()
	completedNormally := false
	defer func() {
		tc.publishTerminalOutcome(err, completedNormally)
	}()

	resp, err = tc.writeAndCommitOwned(ctx, requests)
	completedNormally = true
	return
}

func (tc *txnOperator) waitForCommit(ctx context.Context, sql string) error {
	if err := tc.sealAndWaitRunningSQLWithSQL(ctx, sql); err != nil {
		tc.scheduleRollbackAfterRunningSQL(err)
		return err
	}

	// A statement can schedule rollback before releasing its SQL token,
	// even when no local abort was recorded. Yield before touching the workspace.
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	if tc.mu.terminalAction != txnTerminalActionNone {
		if tc.reset.commitErr != nil {
			return tc.reset.commitErr
		}
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}
	return nil
}

func (tc *txnOperator) writeAndCommitOwned(
	ctx context.Context,
	requests []txn.TxnRequest,
) (*rpc.SendResult, error) {
	if err := tc.waitForCommit(ctx, "<write-and-commit>"); err != nil {
		return nil, err
	}
	util.LogTxnWrite(tc.logger, tc.getTxnMeta(false))
	util.LogTxnCommit(tc.logger, tc.getTxnMeta(false))
	return tc.doWrite(ctx, requests, true)
}

func (tc *txnOperator) Commit(ctx context.Context) (err error) {
	if err := tc.claimTerminalCall(); err != nil {
		return err
	}
	defer tc.releaseTerminalCall()
	completedNormally := false
	defer func() {
		tc.publishTerminalOutcome(err, completedNormally)
	}()

	err = tc.commitOwned(ctx)
	completedNormally = true
	return
}

func (tc *txnOperator) commitOwned(ctx context.Context) (err error) {
	defer gotrace.StartRegion(ctx, "txn client commit").End()
	if err := tc.waitForCommit(ctx, "<commit>"); err != nil {
		return err
	}

	tc.reset.commitCounter.addEnter()
	defer tc.reset.commitCounter.addExit()
	txnMeta := tc.getTxnMeta(false)
	util.LogTxnCommit(tc.logger, txnMeta)

	readonly := tc.reset.workspace != nil && tc.reset.workspace.Readonly()
	if !readonly {
		tc.reset.commitAt = time.Now()

		err = tc.triggerEvent(ctx, newEvent(CommitEvent, txnMeta, nil))
		if err != nil {
			return
		}
		defer func() {
			cost := time.Since(tc.reset.commitAt)
			v2.TxnCNCommitDurationHistogram.Observe(cost.Seconds())
			e := tc.triggerEvent(ctx, newCompletionEvent(CommitEvent, tc.getTxnMeta(false), err))
			if e != nil {
				err = errors.Join(e, err)
			}

		}()
	}

	if tc.opts.options.ReadOnly() {
		tc.mu.Lock()
		defer tc.mu.Unlock()
		tc.mu.txn.Status = txn.TxnStatus_Committed
		tc.closeLocked(ctx)
		return
	}

	result, e := tc.doWrite(ctx, nil, true)
	if e != nil {
		err = e
		return
	}

	if result != nil {
		result.Release()
	}

	return
}

func (tc *txnOperator) Rollback(ctx context.Context) (err error) {
	if err := tc.claimTerminalCall(); err != nil {
		return err
	}
	defer tc.releaseTerminalCall()

	if err := tc.sealAndWaitRunningSQLWithSQL(ctx, "<rollback>"); err != nil {
		tc.scheduleRollbackAfterRunningSQL(err)
		return err
	}
	return tc.rollback(ctx)
}

// A public terminal call can wait for SQL while that SQL schedules its own
// rollback. Claim cleanup under the same lock as the deferred scheduler.
func (tc *txnOperator) rollback(ctx context.Context) error {
	tc.mu.Lock()
	if tc.mu.closed || tc.mu.terminalAction != txnTerminalActionNone {
		tc.mu.Unlock()
		return moerr.NewTxnClosedNoCtx(nil)
	}
	tc.mu.terminalAction = txnTerminalActionRollbackAfterRunningSQL
	tc.mu.terminalOutcome = txnTerminalOutcomePending
	tc.mu.Unlock()
	return tc.finishRollback(ctx)
}

// finishRollback runs only for the owner that set the pending outcome.
func (tc *txnOperator) finishRollback(ctx context.Context) error {
	err := tc.rollbackOwned(ctx)
	outcome := txnTerminalOutcomeFailed
	if err == nil && tc.LastBoundedUnlockStatus() != lockservice.BoundedUnlockFailed {
		outcome = txnTerminalOutcomeSucceeded
	}
	tc.mu.Lock()
	tc.mu.terminalOutcome = outcome
	tc.mu.Unlock()
	return err
}

// rollbackOwned attempts every cleanup layer even if an earlier layer fails.
// Its returned error is the authoritative input to the generation outcome.
// If it panics or exits abnormally, finishRollback leaves the outcome pending and
// RestartTxn remains conservatively sealed.
func (tc *txnOperator) rollbackOwned(ctx context.Context) (err error) {
	tc.reset.rollbackCounter.addEnter()
	defer tc.reset.rollbackCounter.addExit()
	v2.TxnRollbackCounter.Inc()
	txnMeta := tc.getTxnMeta(false)
	util.LogTxnRollback(tc.logger, txnMeta)

	var workspaceErr error
	if tc.reset.workspace != nil && !tc.reset.cannotCleanWorkspace.Load() {
		if workspaceErr = tc.reset.workspace.Rollback(ctx); workspaceErr != nil {
			tc.logger.Error("rollback workspace failed",
				util.TxnIDField(txnMeta), zap.Error(workspaceErr))
		}
	}

	tc.mu.Lock()
	defer tc.mu.Unlock()

	if tc.mu.closed {
		return workspaceErr
	}

	tc.triggerEventLocked(ctx, newEvent(RollbackEvent, txnMeta, nil))
	defer func() {
		tc.triggerEventLocked(ctx, newCompletionEvent(RollbackEvent, txnMeta, err))
	}()

	defer func() {
		tc.mu.txn.Status = txn.TxnStatus_Aborted
		tc.closeLocked(ctx)
	}()

	if tc.needUnlockLocked() {
		defer func() {
			if unlockErr := tc.unlock(ctx); unlockErr != nil {
				if err == nil {
					tc.reset.rollbackUnlockOnly.Store(true)
					err = unlockErr
				} else {
					err = errors.Join(err, unlockErr)
				}
			}
		}()
	}

	if len(tc.mu.txn.TNShards) == 0 {
		return workspaceErr
	}

	sendresult, err := tc.doSend(ctx, []txn.TxnRequest{{
		Method:          txn.TxnMethod_Rollback,
		RollbackRequest: &txn.TxnRollbackRequest{},
	}}, true)

	result, err := tc.handleError(ctx, sendresult, err, true)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrTxnClosed) {
			return workspaceErr
		}
		if workspaceErr != nil {
			return errors.Join(workspaceErr, err)
		}
		return err
	}
	if result != nil {
		result.Release()
	}
	return workspaceErr
}

func (tc *txnOperator) AddLockTable(value lock.LockTable) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if tc.mu.txn.Mode != txn.TxnMode_Pessimistic {
		panic("lock in optimistic mode")
	}

	// mirror txn can not check status, and the txn's status is on the creation cn of the txn.
	if !tc.mu.txn.Mirror {
		if err := tc.checkStatus(true); err != nil {
			return err
		}
	}

	return tc.doAddLockTableLocked(value)
}

func (tc *txnOperator) HasLockTable(table uint64) bool {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if tc.mu.txn.Mode != txn.TxnMode_Pessimistic {
		panic("lock in optimistic mode")
	}

	return tc.hasLockTableLocked(table)
}

func (tc *txnOperator) CheckLockTableBinds(ctx context.Context) error {
	tc.mu.Lock()
	if tc.mu.txn.Mode != txn.TxnMode_Pessimistic ||
		tc.lockService == nil ||
		len(tc.mu.lockTables) == 0 {
		tc.mu.Unlock()
		return nil
	}
	if !tc.mu.txn.Mirror {
		if err := tc.checkStatus(true); err != nil {
			tc.mu.Unlock()
			return err
		}
	}
	if tc.mu.lockTableBindChanged {
		tc.mu.Unlock()
		return moerr.NewLockTableBindChangedNoCtx()
	}
	if !tc.mu.lastLockTableBindCheck.IsZero() &&
		time.Since(tc.mu.lastLockTableBindCheck) < lockTableBindCheckInterval {
		tc.mu.Unlock()
		return nil
	}
	tc.mu.lastLockTableBindCheck = time.Now()
	lockTables := append([]lock.LockTable(nil), tc.mu.lockTables...)
	tc.mu.Unlock()

	if err := ctx.Err(); err != nil {
		tc.mu.Lock()
		tc.mu.lastLockTableBindCheck = time.Time{}
		tc.mu.Unlock()
		return err
	}

	var invalid []uint64
	for _, hold := range lockTables {
		if err := ctx.Err(); err != nil {
			tc.mu.Lock()
			tc.mu.lastLockTableBindCheck = time.Time{}
			tc.mu.Unlock()
			return err
		}
		current, err := tc.lockService.GetLatestLockTableBind(hold)
		if err != nil {
			tc.mu.Lock()
			tc.mu.lastLockTableBindCheck = time.Time{}
			tc.mu.Unlock()
			return err
		}
		if current.Changed(hold) {
			invalid = append(invalid, hold.Table)
		}
	}

	if len(invalid) == 0 {
		return nil
	}

	tc.mu.Lock()
	tc.mu.lockTableBindChanged = true
	tc.mu.Unlock()

	tc.lockService.ForceRefreshLockTableBinds(
		invalid,
		func(bind lock.LockTable) bool {
			for _, hold := range lockTables {
				if hold.Table == bind.Table && !hold.Changed(bind) {
					return true
				}
			}
			return false
		})
	return moerr.NewLockTableBindChangedNoCtx()
}

func (tc *txnOperator) ResetRetry(retry bool) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.mu.retry = retry
}

func (tc *txnOperator) IsRetry() bool {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	return tc.mu.retry
}

func (tc *txnOperator) doAddLockTableLocked(value lock.LockTable) error {
	for _, l := range tc.mu.lockTables {
		if l.Group == value.Group &&
			l.Table == value.Table {
			if l.Changed(value) {
				return moerr.NewLockTableBindChangedNoCtx()
			}
			return nil
		}
	}
	tc.mu.lockTables = append(tc.mu.lockTables, value)
	return nil
}

func (tc *txnOperator) hasLockTableLocked(table uint64) bool {
	for _, l := range tc.mu.lockTables {
		if l.Table == table {
			return true
		}
	}
	return false
}

func (tc *txnOperator) Debug(ctx context.Context, requests []txn.TxnRequest) (*rpc.SendResult, error) {
	for idx := range requests {
		requests[idx].Method = txn.TxnMethod_DEBUG
	}

	if err := tc.validate(ctx, false); err != nil {
		return nil, err
	}

	requests = tc.maybeInsertCachedWrites(requests, false)
	result, err := tc.doSend(ctx, requests, false)
	return tc.trimResponses(tc.handleError(ctx, result, err, false))
}

func (tc *txnOperator) doWrite(
	ctx context.Context,
	requests []txn.TxnRequest,
	commit bool,
) (resp *rpc.SendResult, err error) {
	for idx := range requests {
		requests[idx].Method = txn.TxnMethod_Write
	}

	if tc.opts.options.ReadOnly() {
		tc.logger.Fatal("can not write on ready only transaction")
	}
	var payload []txn.TxnRequest
	workspacePrepared := false
	var commitDeadline time.Time
	var hasCommitDeadline bool
	var commitSequence uint64
	if commit {
		if abortErr := tc.abortErr(); abortErr != nil {
			tc.mu.Lock()
			if tc.mu.terminalAction != txnTerminalActionNone {
				tc.mu.Unlock()
				return nil, abortErr
			}
			if tc.mu.closed {
				txnID := tc.reset.txnID
				tc.mu.Unlock()
				return nil, moerr.NewTxnClosedNoCtx(txnID)
			}
			tc.mu.terminalAction = txnTerminalActionRollbackAfterRunningSQL
			tc.mu.terminalOutcome = txnTerminalOutcomePending
			tc.reset.commitErr = abortErr
			tc.mu.Unlock()
			rollbackErr := tc.finishRollback(ctx)
			if rollbackErr != nil {
				return nil, errors.Join(abortErr, rollbackErr)
			}
			return nil, abortErr
		}
	}
	if commit && !tc.opts.options.UserTxn() && tc.needUnlockLocked() &&
		tc.reset.tryAcquireUnknownCommit != nil {
		if !tc.reset.tryAcquireUnknownCommit() {
			busyErr := moerr.NewAllCNServersBusyNoCtx()
			if rollbackErr := tc.rollback(ctx); rollbackErr != nil {
				return nil, errors.Join(busyErr, rollbackErr)
			}
			return nil, busyErr
		}
		tc.reset.internalUnknownCommitAdmissionHeld = true
		defer func() {
			if tc.reset.internalUnknownCommitAdmissionHeld &&
				!tc.reset.commitNeedsResolution {
				tc.reset.unknownCommitResolved()
				tc.reset.internalUnknownCommitAdmissionHeld = false
			}
		}()
	}
	if commit {
		if tc.reset.workspace != nil {
			var reqs []txn.TxnRequest
			reqs, err = tc.reset.workspace.Commit(ctx)
			if err != nil {
				return nil, errors.Join(err, tc.rollback(ctx))
			}
			payload = reqs
			workspacePrepared = true
			defer func() {
				if !workspacePrepared {
					return
				}
				if err != nil {
					if tc.reset.commitNeedsResolution {
						tc.reset.cannotCleanWorkspace.Store(true)
						tc.reset.workspace.FinalizeCommitWithUnknownResult(ctx)
						return
					}
					if e := tc.reset.workspace.Rollback(ctx); e != nil {
						tc.logger.Error("rollback prepared workspace failed",
							util.TxnIDField(tc.getTxnMeta(false)), zap.Error(e))
						err = errors.Join(err, e)
					}
					return
				}
				tc.reset.workspace.FinalizeCommit(ctx)
			}()
		}
		tc.mu.Lock()
		// Keep unlock in its own defer. closeLocked invokes callbacks while the
		// mutex is held; if one panics or calls runtime.Goexit, later statements
		// in that callback-owning defer would not run.
		defer tc.mu.Unlock()
		defer func() {
			// Set the guard before closeLocked. A later Rollback
			// must not delete objects when the Commit result is unknown and TN
			// may already have committed them.
			if tc.reset.commitNeedsResolution {
				tc.reset.cannotCleanWorkspace.Store(true)
			}
			if err != nil && tc.reset.commitErr == nil {
				tc.reset.commitErr = err
			}
			tc.closeLocked(ctx)
		}()
		if tc.mu.closed {
			tc.reset.commitErr = moerr.NewTxnClosedNoCtx(tc.reset.txnID)
			return nil, tc.reset.commitErr
		}

		if tc.needUnlockLocked() {
			tc.mu.txn.LockTables = tc.mu.lockTables
			defer func() {
				// Commit may already be durable. An unlock failure must not turn a
				// successful commit into an error and make workspace finalization
				// roll back committed objects, but the unresolved locks still make
				// this operator generation unsafe to reuse.
				if tc.unlock(ctx) != nil || tc.LastBoundedUnlockStatus() == lockservice.BoundedUnlockFailed {
					tc.mu.terminalOutcome = txnTerminalOutcomeFailed
				}
			}()
		}
	}

	if err := tc.validate(ctx, commit); err != nil {
		return nil, err
	}

	var txnReqs []*txn.TxnRequest
	if payload != nil {
		v2.TxnCNCommitCounter.Inc()
		for i := range payload {
			payload[i].Txn = tc.getTxnMeta(true)
			txnReqs = append(txnReqs, &payload[i])
		}
		tc.updateWritePartitions(payload, commit)
	}

	tc.updateWritePartitions(requests, commit)

	// delayWrites enabled, no responses
	if !commit && tc.maybeCacheWrites(requests, commit) {
		return nil, nil
	}

	if commit {
		if len(tc.mu.txn.TNShards) > 1 {
			tc.mu.flag |= AbortedFlag
			return nil, moerr.NewNotSupported(ctx, errMultiTNTransaction)
		}
		if len(tc.mu.txn.TNShards) == 0 { // commit no write handled txn
			tc.mu.txn.Status = txn.TxnStatus_Committed
			return nil, nil
		}

		requests = tc.maybeInsertCachedWrites(requests, true)
		commitDeadline, hasCommitDeadline = ctx.Deadline()
		if !hasCommitDeadline {
			commitDeadline = time.Now().Add(commitDeadlineFallback)
		}
		if sequencer, ok := tc.lockService.(lockservice.CommitSequenceProvider); ok {
			commitSequence = sequencer.NextCommitSequence()
		}
		commitMethod := txn.TxnMethod_Commit
		if tc.mu.txn.RequireAutoIncrEpochFenceCommit {
			commitMethod = txn.TxnMethod_CommitAutoIncrEpochFence
		}
		requests = append(requests, txn.TxnRequest{
			Method: commitMethod,
			Flag:   txn.SkipResponseFlag,
			CommitRequest: &txn.TxnCommitRequest{
				Payload:          txnReqs,
				DeadlineUnixNano: commitDeadline.UnixNano(),
				CommitSequence:   commitSequence,
			}})
	}
	if commit && tc.markAbortedLocked() {
		tc.reset.commitErr = tc.abortErrLocked()
		return nil, tc.reset.commitErr
	}
	var result *rpc.SendResult
	result, err = tc.doSend(ctx, requests, commit)
	resp, err = tc.trimResponses(tc.handleError(ctx, result, err, commit))
	if err != nil && commit {
		tc.reset.commitErr = err
		if moerr.FindTxnUnknown(err) != nil {
			tc.reset.commitNeedsResolution = true
			tc.reset.commitDeadline = commitDeadline
			tc.reset.commitSequence = commitSequence
		}
	}
	return resp, err
}

func (tc *txnOperator) updateWritePartitions(requests []txn.TxnRequest, locked bool) {
	if len(requests) == 0 {
		return
	}

	if !locked {
		tc.mu.Lock()
		defer tc.mu.Unlock()
	}

	for _, req := range requests {
		tc.addPartitionLocked(req.CNRequest.Target)
	}
}

func (tc *txnOperator) addPartitionLocked(tn metadata.TNShard) {
	for idx := range tc.mu.txn.TNShards {
		if tc.mu.txn.TNShards[idx].ShardID == tn.ShardID {
			return
		}
	}
	tc.mu.txn.TNShards = append(tc.mu.txn.TNShards, tn)
	util.LogTxnUpdated(tc.logger, tc.mu.txn)
}

func (tc *txnOperator) validate(ctx context.Context, locked bool) error {
	if _, ok := ctx.Deadline(); !ok {
		return moerr.NewInvalidInput(ctx, "txn operation context deadline not set")
	}

	return tc.checkStatus(locked)
}

func (tc *txnOperator) checkStatus(locked bool) error {
	if !locked {
		tc.mu.RLock()
		defer tc.mu.RUnlock()
	}

	if !tc.opts.options.ReadOnly() && tc.markAbortedLocked() {
		return tc.abortErrLocked()
	}
	if tc.mu.closed || tc.mu.terminalAction != txnTerminalActionNone {
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}
	return nil
}

func (tc *txnOperator) maybeCacheWrites(requests []txn.TxnRequest, locked bool) bool {
	if tc.opts.options.CacheWriteEnabled() {
		if !locked {
			tc.mu.Lock()
			defer tc.mu.Unlock()
		}

		if tc.mu.cachedWrites == nil {
			tc.mu.cachedWrites = make(map[uint64][]txn.TxnRequest)
		}
		for idx := range requests {
			requests[idx].Flag |= txn.SkipResponseFlag
			tn := requests[idx].CNRequest.Target.ShardID
			tc.mu.cachedWrites[tn] = append(tc.mu.cachedWrites[tn], requests[idx])
		}
		return true
	}
	return false
}

func (tc *txnOperator) maybeInsertCachedWrites(
	requests []txn.TxnRequest,
	locked bool,
) []txn.TxnRequest {
	if len(requests) == 0 ||
		!tc.opts.options.CacheWriteEnabled() {
		return requests
	}

	if !locked {
		tc.mu.Lock()
		defer tc.mu.Unlock()
	}

	if len(tc.mu.cachedWrites) == 0 {
		return requests
	}

	newRequests := requests
	hasCachedWrites := false
	insertCount := 0
	for idx := range requests {
		tn := requests[idx].CNRequest.Target.ShardID
		if writes, ok := tc.getCachedWritesLocked(tn); ok {
			if !hasCachedWrites {
				// copy all requests into newRequests if cached writes encountered
				newRequests = append([]txn.TxnRequest(nil), requests[:idx]...)
			}
			newRequests = append(newRequests, writes...)
			tc.clearCachedWritesLocked(tn)
			hasCachedWrites = true
			insertCount += len(writes)
		}
		if hasCachedWrites {
			newRequests = append(newRequests, requests[idx])
		}
	}
	return newRequests
}

func (tc *txnOperator) getCachedWritesLocked(tn uint64) ([]txn.TxnRequest, bool) {
	writes, ok := tc.mu.cachedWrites[tn]
	if !ok || len(writes) == 0 {
		return nil, false
	}
	return writes, true
}

func (tc *txnOperator) clearCachedWritesLocked(tn uint64) {
	delete(tc.mu.cachedWrites, tn)
}

func (tc *txnOperator) getTxnMeta(locked bool) txn.TxnMeta {
	if !locked {
		tc.mu.RLock()
		defer tc.mu.RUnlock()
	}
	return tc.mu.txn
}

func (tc *txnOperator) doSend(
	ctx context.Context,
	requests []txn.TxnRequest,
	commit bool,
) (*rpc.SendResult, error) {
	txnMeta := tc.getTxnMeta(commit)
	for idx := range requests {
		requests[idx].Txn = txnMeta
	}

	util.LogTxnSendRequests(tc.logger, requests)
	result, err := tc.sender.Send(ctx, requests)
	if err != nil {
		util.LogTxnSendRequestsFailed(tc.logger, requests, err)
		return nil, err
	}
	util.LogTxnReceivedResponses(tc.logger, result.Responses)

	return result, nil
}
func (tc *txnOperator) handleError(
	ctx context.Context,
	result *rpc.SendResult,
	err error,
	locked bool,
) (*rpc.SendResult, error) {
	if err != nil {
		return nil, err
	}

	for _, resp := range result.Responses {
		if err := tc.handleErrorResponse(ctx, resp); err != nil {
			result.Release()
			return nil, err
		}
	}

	// A response is externally supplied protocol data. Publish its transaction
	// state only after every response in the batch has passed validation, so a
	// malformed response cannot poison a still-owned local operator.
	tc.publishResponseTxn(result, locked)
	return result, nil
}

func (tc *txnOperator) publishResponseTxn(result *rpc.SendResult, locked bool) {
	if result == nil || len(result.Responses) == 0 {
		return
	}
	resp := result.Responses[len(result.Responses)-1]
	if resp.Txn == nil {
		return
	}
	if !locked {
		tc.mu.Lock()
		defer tc.mu.Unlock()
	}
	// A non-terminal response can race a direct terminal API caller that does
	// not participate in the SQL tracker. Never let a late Active response
	// rewrite the observable state of an already closed operator.
	if tc.mu.closed {
		return
	}
	tc.mu.txn.CommitTS = resp.Txn.CommitTS
	tc.mu.txn.Status = resp.Txn.Status
}

func (tc *txnOperator) handleErrorResponse(ctx context.Context, resp txn.TxnResponse) error {
	switch resp.Method {
	case txn.TxnMethod_Read:
		if err := tc.checkResponseTxnStatusForReadWrite(resp); err != nil {
			return err
		}
		return tc.checkTxnError(resp.TxnError, readTxnErrors)
	case txn.TxnMethod_Write:
		if err := tc.checkResponseTxnStatusForReadWrite(resp); err != nil {
			return err
		}
		return tc.checkTxnError(resp.TxnError, writeTxnErrors)
	case txn.TxnMethod_Commit, txn.TxnMethod_CommitAutoIncrEpochFence:
		if err := tc.checkResponseTxnStatusForCommit(resp); err != nil {
			return err
		}

		err := tc.checkTxnError(resp.TxnError, commitTxnErrors)
		if err == nil || !tc.mu.txn.IsPessimistic() {
			return err
		}

		// commit failed, refresh invalid lock tables
		if moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
			tc.lockService.ForceRefreshLockTableBinds(
				resp.CommitResponse.InvalidLockTables,
				func(bind lock.LockTable) bool {
					for _, hold := range tc.mu.lockTables {
						if hold.Table == bind.Table && !hold.Changed(bind) {
							return true
						}
					}
					return false
				})
		}

		if moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) ||
			moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
			v, ok := commonruntime.ServiceRuntime(tc.sid).GetGlobalVariables(commonruntime.EnableCheckInvalidRCErrors)
			if ok && v.(bool) {
				tc.logger.Fatal("failed",
					zap.Error(err),
					zap.String("txn", hex.EncodeToString(tc.reset.txnID)))
			}
		}
		return err
	case txn.TxnMethod_Rollback:
		if err := tc.checkResponseTxnStatusForRollback(resp); err != nil {
			return err
		}
		return tc.checkTxnError(resp.TxnError, rollbackTxnErrors)
	case txn.TxnMethod_DEBUG:
		if resp.TxnError != nil {
			return resp.TxnError.UnwrapError()
		}
		return nil
	default:
		return moerr.NewNotSupportedNoCtxf("unknown txn response method: %s", resp.DebugString())
	}
}

func (tc *txnOperator) checkResponseTxnStatusForReadWrite(resp txn.TxnResponse) error {
	if resp.TxnError != nil {
		return nil
	}

	txnMeta := resp.Txn
	if txnMeta == nil {
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}

	switch txnMeta.Status {
	case txn.TxnStatus_Active:
		return nil
	case txn.TxnStatus_Aborted, txn.TxnStatus_Committed:
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	default:
		return moerr.NewInternalErrorNoCtxf(
			"invalid response status for read or write: %v", txnMeta.Status)
	}
}

func (tc *txnOperator) checkTxnError(txnError *txn.TxnError, possibleErrorMap map[uint16]struct{}) error {
	if txnError == nil {
		return nil
	}

	// use txn internal error code to check error
	txnCode := uint16(txnError.TxnErrCode)
	if txnCode == moerr.ErrTNShardNotFound {
		var cause moerr.Error
		if err := cause.UnmarshalBinary(txnError.Error); err == nil && cause.ErrorCode() == txnCode {
			return &cause
		}
		// Preserve the shard-not-found classification if the payload is missing or invalid.
		return moerr.NewTNShardNotFoundNoCtx("", 0xDEADBEAF)
	}

	if _, ok := possibleErrorMap[txnCode]; ok {
		return txnError.UnwrapError()
	}

	return moerr.NewInternalErrorNoCtxf(
		"invalid txn error, code %d, msg %s", txnCode, txnError.DebugString())
}

func (tc *txnOperator) checkResponseTxnStatusForCommit(resp txn.TxnResponse) error {
	if resp.TxnError != nil {
		return nil
	}

	txnMeta := resp.Txn
	if txnMeta == nil {
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}

	switch txnMeta.Status {
	case txn.TxnStatus_Committed, txn.TxnStatus_Aborted:
		return nil
	default:
		return moerr.NewInternalErrorNoCtxf("invalid response status for commit, %v", txnMeta.Status)
	}
}

func (tc *txnOperator) checkResponseTxnStatusForRollback(resp txn.TxnResponse) error {
	if resp.TxnError != nil {
		return nil
	}

	txnMeta := resp.Txn
	if txnMeta == nil {
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}

	switch txnMeta.Status {
	case txn.TxnStatus_Aborted:
		return nil
	default:
		return moerr.NewInternalErrorNoCtxf("invalid response status for rollback %v", txnMeta.Status)
	}
}

func (tc *txnOperator) trimResponses(result *rpc.SendResult, err error) (*rpc.SendResult, error) {
	if err != nil {
		return nil, err
	}

	values := result.Responses[:0]
	for _, resp := range result.Responses {
		if !resp.HasFlag(txn.SkipResponseFlag) {
			values = append(values, resp)
		}
	}
	result.Responses = values
	return result, nil
}

func (tc *txnOperator) unlock(ctx context.Context) error {
	// A failed first Lock RPC can leave indeterminate remote ownership while
	// the workspace is still read-only and no acknowledged table is recorded.
	// Only lockservice owns that cleanup witness; always ask it to unlock by ID.
	if tc.reset.commitNeedsResolution {
		resolver, ok := tc.lockService.(lockservice.UnknownCommitResolver)
		if !ok {
			err := moerr.NewInternalErrorNoCtx(
				"lockservice does not support unknown commit resolution")
			tc.logger.Error("lockservice does not support unknown commit resolution",
				util.TxnField(tc.mu.txn),
				zap.Error(err))
			tc.releaseInternalUnknownCommitAdmission()
			return err
		}
		if err := resolver.ResolveCommitUnknown(
			tc.mu.txn.ID,
			tc.reset.commitDeadline,
			tc.reset.commitSequence,
			tc.reset.unknownCommitResolved,
		); err != nil {
			if done, scheduled := lockservice.UnknownCommitResolutionDone(err); scheduled {
				// Lockservice owns cleanup but deliberately retained no external
				// callback capacity. Keep this transaction's existing admission as
				// the bound and invoke the still caller-owned callback only after the
				// terminal signal. Close also closes the signal, so the waiter has a
				// lifecycle owner and cannot outlive both components.
				tc.reset.unknownCommitResolutionTransferred = true
				tc.reset.internalUnknownCommitAdmissionHeld = false
				onResolved := tc.reset.unknownCommitResolved
				go func() {
					<-done
					if onResolved != nil {
						onResolved()
					}
				}()
				return nil
			}
			tc.logger.Error("failed to schedule unknown commit resolution",
				util.TxnField(tc.mu.txn),
				zap.Error(err))
			tc.releaseInternalUnknownCommitAdmission()
			return err
		}
		tc.reset.unknownCommitResolutionTransferred = true
		tc.reset.internalUnknownCommitAdmissionHeld = false
		return nil
	}

	if !tc.reset.commitAt.IsZero() {
		v2.TxnCNCommitResponseDurationHistogram.Observe(float64(time.Since(tc.reset.commitAt).Seconds()))
	}

	// RC waits only for a real commit. Read-only/aborted transactions have no
	// commit timestamp; waiting for "now" here can deadlock catalog replay on
	// the logtail initialization that this same transaction must finish.
	if !tc.mu.txn.CommitTS.IsEmpty() && tc.mu.txn.IsRCIsolation() &&
		tc.timestampWaiter != nil {
		start := time.Now()
		_, err := tc.timestampWaiter.GetTimestamp(ctx, tc.mu.txn.CommitTS)
		cost := time.Since(start)
		v2.TxnCNCommitWaitLogtailDurationHistogram.Observe(cost.Seconds())

		if err != nil {
			tc.logger.Error("txn wait committed log applied failed in rc mode",
				util.TxnField(tc.mu.txn),
				zap.Error(err))
		}
	}

	var err error
	if token := tc.reset.boundedUnlock; token != nil {
		tc.reset.boundedUnlock = nil
		unlockCtx, cancel := context.WithTimeout(ctx, tc.opts.unlockWait)
		defer cancel()
		var status lockservice.BoundedUnlockStatus
		status, err = token.UnlockWithStatus(unlockCtx, tc.mu.txn.ID, tc.mu.txn.CommitTS)
		tc.reset.lastBoundedUnlockStatus.Store(uint32(status))
		if err != nil {
			tc.logger.Error("failed to unlock txn",
				util.TxnField(tc.mu.txn),
				zap.String("bounded-unlock-status", status.String()),
				zap.Error(err))
		} else if status != lockservice.BoundedUnlockInlineReleased {
			tc.logger.Warn("bounded txn unlock did not release inline",
				util.TxnField(tc.mu.txn),
				zap.String("bounded-unlock-status", status.String()))
		}
		return err
	}
	err = tc.lockService.Unlock(ctx, tc.mu.txn.ID, tc.mu.txn.CommitTS)
	if err != nil {
		tc.logger.Error("failed to unlock txn",
			util.TxnField(tc.mu.txn),
			zap.Error(err))
	}
	return err
}

var _ BoundedUnlockStatusProvider = (*txnOperator)(nil)

// RollbackFailedOnlyOnUnlock distinguishes an unlock error from a workspace
// or TN failure, which can coexist with the same bounded unlock status.
func (tc *txnOperator) RollbackFailedOnlyOnUnlock() bool {
	return tc.reset.rollbackUnlockOnly.Load()
}

func (tc *txnOperator) LastBoundedUnlockStatus() lockservice.BoundedUnlockStatus {
	return lockservice.BoundedUnlockStatus(tc.reset.lastBoundedUnlockStatus.Load())
}

func (tc *txnOperator) releaseInternalUnknownCommitAdmission() {
	if tc.reset.internalUnknownCommitAdmissionHeld {
		tc.reset.unknownCommitResolved()
		tc.reset.internalUnknownCommitAdmissionHeld = false
	}
}

func (tc *txnOperator) needUnlockLocked() bool {
	if tc.mu.txn.Mode ==
		txn.TxnMode_Optimistic {
		return false
	}
	return tc.lockService != nil
}

func (tc *txnOperator) closeLocked(ctx context.Context) {
	// A close that is not owned by a public terminal call still has to seal the
	// public gate. If a public owner is active, leave it active until its final
	// defer publishes sealed: workspace finalization and event callbacks can run
	// after closeLocked, and RestartTxn must not enter that new generation early.
	tc.terminalCall.CompareAndSwap(
		uint32(txnTerminalCallIdle),
		uint32(txnTerminalCallSealed),
	)
	if !tc.mu.closed {
		tc.reset.runSQLTracker.seal()
		tc.mu.closed = true
		if token := tc.reset.boundedUnlock; token != nil {
			token.Release()
			tc.reset.boundedUnlock = nil
		}
		// A missing Commit response only describes the CN's observation. TN may
		// already have committed, so do not rewrite the status to Aborted.
		if tc.reset.commitErr != nil &&
			!tc.reset.commitNeedsResolution {
			tc.mu.txn.Status = txn.TxnStatus_Aborted
		}
		eventErr := tc.reset.commitErr
		if eventErr == nil {
			eventErr = tc.mu.abortErr
		}
		tc.triggerEventLocked(
			ctx,
			TxnEvent{
				Event:          ClosedEvent,
				Txn:            tc.mu.txn,
				Err:            eventErr,
				LocallyAborted: tc.mu.locallyAborted,
			})
	}
}

func (tc *txnOperator) closeAsAborted(ctx context.Context, err error) {
	tc.reset.runSQLTracker.sealAndCancelAllExcept(0)
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if !tc.mu.closed {
		// Success is published only after closeLocked and every ClosedEvent
		// callback return normally. A panic or runtime.Goexit still runs this
		// defer and leaves the closed generation permanently non-restartable.
		tc.mu.terminalOutcome = txnTerminalOutcomePending
		defer func() {
			if tc.mu.terminalOutcome == txnTerminalOutcomePending {
				tc.mu.terminalOutcome = txnTerminalOutcomeFailed
			}
		}()
		tc.reset.commitErr = err
		tc.mu.txn.Status = txn.TxnStatus_Aborted
		tc.closeLocked(ctx)
		tc.mu.terminalOutcome = txnTerminalOutcomeSucceeded
	}
}

// closeUnadmitted terminates an operator whose client admission failed. It
// deliberately does not emit ClosedEvent because the operator was never added
// to the client's active or waiting ownership graph.
func (tc *txnOperator) closeUnadmitted(err error) {
	tc.reset.runSQLTracker.seal()
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.terminalCall.Store(uint32(txnTerminalCallSealed))
	if tc.mu.closed {
		return
	}
	tc.mu.terminalOutcome = txnTerminalOutcomeSucceeded
	tc.reset.commitErr = err
	tc.mu.txn.Status = txn.TxnStatus_Aborted
	tc.mu.closed = true
	if token := tc.reset.boundedUnlock; token != nil {
		token.Release()
		tc.reset.boundedUnlock = nil
	}
}

// scheduleRollbackAfterRunningSQL preserves the transaction's cleanup owner when
// a caller gives up waiting for another SQL statement. Closing the operator at
// that point would skip workspace rollback, TN rollback, and lock release;
// cleaning concurrently is unsafe because the running SQL still owns the
// workspace. Sealing rejects new SQL before the final exit performs one
// detached, bounded rollback.
// RollbackAfterRunningSQL shares the existing terminal owner with SQL callers
// that borrow a transaction and may otherwise catch a fatal statement error.
func (tc *txnOperator) RollbackAfterRunningSQL(err error) {
	tc.scheduleRollbackAfterRunningSQL(err)
}

func (tc *txnOperator) scheduleRollbackAfterRunningSQL(waitErr error) {
	tc.scheduleRollback(waitErr, nil)
}

// Without a live token, only the idle generation that rejected this SQL may
// be claimed. A public terminal owner already drains SQL and handles aborts.
func (tc *txnOperator) scheduleRollback(waitErr error, rejected *txnAbortError) {
	if rejected != nil && tc.terminalCall.Load() != uint32(txnTerminalCallIdle) {
		return
	}
	tc.mu.Lock()
	if tc.mu.closed || tc.mu.terminalAction != txnTerminalActionNone {
		tc.mu.Unlock()
		return
	}
	if rejected != nil && tc.reset.runSQLTracker.abort.Load() != rejected {
		tc.mu.Unlock()
		return
	}
	// Token holders may transfer ownership from a waiting terminal call.
	// A tokenless rejection must win the idle gate itself.
	claimed := tc.terminalCall.CompareAndSwap(uint32(txnTerminalCallIdle), uint32(txnTerminalCallSealed))
	if rejected != nil && !claimed {
		tc.mu.Unlock()
		return
	}
	tc.mu.terminalAction = txnTerminalActionRollbackAfterRunningSQL
	tc.mu.terminalOutcome = txnTerminalOutcomePending
	tc.reset.commitErr = waitErr
	tc.mu.Unlock()

	tc.reset.runSQLTracker.sealAndRunWhenDrained(func() {
		ctx, cancel := context.WithTimeout(context.Background(), runningSQLWaitTimeout)
		defer cancel()
		if err := tc.finishRollback(ctx); err != nil {
			tc.logger.Error("rollback after running SQL wait failed",
				util.TxnIDField(tc.getTxnMeta(false)),
				zap.Error(waitErr),
				zap.Error(err))
			return
		}
	})
}

// publishTerminalOutcome is the final epilogue for commit owners. It runs after
// all downstream finalization and before releaseTerminalCall makes the closed
// operator restartable. A nil named error is not proof of normal completion:
// panic and runtime.Goexit both run defers while leaving it nil.
func (tc *txnOperator) publishTerminalOutcome(err error, completedNormally bool) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if !tc.mu.closed {
		return
	}
	if !completedNormally {
		// The outer terminal owner did not finish its lifecycle. Even if nested
		// cleanup had published success, a later finalizer or callback may have
		// stopped midway, so this generation must never be reused.
		tc.mu.terminalOutcome = txnTerminalOutcomeFailed
		return
	}
	if tc.mu.terminalOutcome != txnTerminalOutcomeNone {
		return
	}
	if err == nil {
		tc.mu.terminalOutcome = txnTerminalOutcomeSucceeded
		return
	}
	tc.mu.terminalOutcome = txnTerminalOutcomeFailed
}

func (tc *txnOperator) AddWaitLock(tableID uint64, rows [][]byte, opt lock.LockOptions) uint64 {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if tc.mu.waitLocks == nil {
		tc.mu.waitLocks = make(map[uint64]Lock)
	}

	seq := tc.mu.lockSeq
	tc.mu.lockSeq++

	tc.mu.waitLocks[seq] = Lock{
		TableID: tableID,
		Rows:    rows,
		Options: opt,
	}
	return seq
}

func (tc *txnOperator) RemoveWaitLock(key uint64) {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	delete(tc.mu.waitLocks, key)
}

func (tc *txnOperator) GetOverview() TxnOverview {
	tc.mu.RLock()
	defer tc.mu.RUnlock()

	return TxnOverview{
		CreateAt:  tc.reset.createAt,
		AccountID: tc.opts.options.GetAccountID(),
		Meta:      tc.mu.txn,
		UserTxn:   tc.opts.options.UserTxn(),
		WaitLocks: tc.getWaitLocksLocked(),
	}
}

func (tc *txnOperator) getWaitLocksLocked() []Lock {
	if tc.mu.waitLocks == nil {
		return nil
	}

	values := make([]Lock, 0, len(tc.mu.waitLocks))
	for _, l := range tc.mu.waitLocks {
		values = append(values, l)
	}
	return values
}

func (tc *txnOperator) LockSkipped(
	tableID uint64,
	mode lock.LockMode) bool {
	if len(tc.opts.options.SkipLockTables) == 0 {
		return false
	}
	for i, id := range tc.opts.options.SkipLockTables {
		if id == tableID &&
			mode == tc.opts.options.SkipLockTableModes[i] {
			return true
		}
	}
	return false
}

func (tc *txnOperator) TxnOptions() txn.TxnOptions {
	return tc.opts.options
}

func (tc *txnOperator) EnterRunSqlWithTokenAndSQL(cancel context.CancelFunc, sql string) uint64 {
	token, _ := tc.TryEnterRunSqlWithTokenAndSQL(cancel, sql)
	return token
}

func (tc *txnOperator) TryEnterRunSqlWithTokenAndSQL(cancel context.CancelFunc, sql string) (uint64, error) {
	var cancelCause context.CancelCauseFunc
	if cancel != nil {
		cancelCause = func(error) { cancel() }
	}
	return tc.TryEnterRunSqlWithTokenAndSQLCause(cancelCause, sql)
}

func (tc *txnOperator) TryEnterRunSqlWithTokenAndSQLCause(cancel context.CancelCauseFunc, sql string) (uint64, error) {
	return tc.tryEnterSQL(cancel, sql, false)
}

func (tc *txnOperator) tryEnterSQL(cancel context.CancelCauseFunc, sql string, rollbackOnFence bool) (uint64, error) {
	token, abort := tc.reset.runSQLTracker.enterTokenWithSQLCause(cancel, sql)
	if token != 0 {
		return token, nil
	}
	if abort == nil {
		return 0, moerr.NewTxnClosedNoCtx(nil)
	}
	if rollbackOnFence && moerr.MustRollbackTxn(abort.err) {
		tc.scheduleRollback(abort.err, abort)
	}
	return 0, abort.err
}

// EnterExecutorSQL applies the internal executor's fatal-error policy even
// when admission fails before the executor can install its statement defer.
func EnterExecutorSQL(op TxnOperator, cancel context.CancelCauseFunc, sql string) (uint64, error) {
	if tc, ok := op.(*txnOperator); ok {
		return tc.tryEnterSQL(cancel, sql, true)
	}
	token, err := TryEnterRunSqlWithTokenAndSQLCause(op, cancel, sql)
	if owner, ok := op.(DeferredTxnRollback); ok && moerr.MustRollbackTxn(err) {
		owner.RollbackAfterRunningSQL(err)
	}
	return token, err
}

// ExitRunSQLWithCause observes a fence even if its callback is still pending
// when the statement releases the last token.
func ExitRunSQLWithCause(op TxnOperator, token uint64, rollbackOnFence bool) error {
	if tc, ok := op.(*txnOperator); ok {
		abort := tc.reset.runSQLTracker.exitToken(token)
		if rollbackOnFence && abort != nil && moerr.MustRollbackTxn(abort.err) {
			tc.scheduleRollback(abort.err, abort)
		}
		return abort.cause()
	}
	op.ExitRunSqlWithToken(token)
	return nil
}

func (tc *txnOperator) ExitRunSqlWithToken(token uint64) {
	if token == 0 {
		return
	}
	// Removing the token can release a terminal waiter and allow RestartTxn.
	// It must therefore be the final old-generation operation.
	tc.reset.runSQLTracker.exitToken(token)
}

func (tc *txnOperator) CancelAndWaitRunningSQL(ctx context.Context, keepToken uint64) error {
	return tc.cancelAndWaitRunningSQL(ctx, keepToken, "")
}

func (tc *txnOperator) CancelAndWaitRunningSQLWithSQL(ctx context.Context, keepToken uint64, currentSQL string) error {
	return tc.cancelAndWaitRunningSQL(ctx, keepToken, currentSQL)
}

func (tc *txnOperator) cancelAndWaitRunningSQL(ctx context.Context, keepToken uint64, currentSQL string) error {
	return tc.waitRunningSQL(ctx, keepToken, currentSQL, true)
}

func (tc *txnOperator) sealAndWaitRunningSQLWithSQL(ctx context.Context, currentSQL string) error {
	skipToken := runSQLSkipTokenFromCtx(ctx)
	tc.reset.runSQLTracker.sealAndCancelAllExcept(skipToken)
	return tc.waitRunningSQL(ctx, 0, currentSQL, false)
}

func (tc *txnOperator) waitRunningSQL(
	ctx context.Context,
	keepToken uint64,
	currentSQL string,
	cancelOthers bool,
) error {
	// Cancel other running SQL first, then wait for them to exit to avoid workspace races.
	skipToken := runSQLSkipTokenFromCtx(ctx)
	if cancelOthers {
		tc.reset.runSQLTracker.cancelAllExcept(keepToken, skipToken)
	}
	waitSQL := tc.reset.runSQLTracker.waitingInfo(keepToken, skipToken)
	if len(waitSQL) > 0 {
		fields := []zap.Field{
			zap.String("txnID", hex.EncodeToString(tc.reset.txnID)),
			zap.String("counters", tc.counter()),
		}
		if sql := strings.TrimSpace(currentSQL); sql != "" {
			fields = append(fields, zap.String("current-sql", trimSQL(sql)))
		}
		if len(waitSQL) > 0 {
			fields = append(fields, zap.Strings("waiting-sql", waitSQL))
		}
		tc.logger.Info("wait running sql", fields...)
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, runningSQLWaitTimeout)
	defer cancel()
	if err := tc.reset.runSQLTracker.waitExcept(timeoutCtx, keepToken, skipToken); err != nil {
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			waitSQL := tc.reset.runSQLTracker.waitingInfo(keepToken, skipToken)
			fields := []zap.Field{
				zap.String("txnID", hex.EncodeToString(tc.reset.txnID)),
				zap.String("counters", tc.counter()),
				zap.Duration("timeout", runningSQLWaitTimeout),
			}
			if sql := strings.TrimSpace(currentSQL); sql != "" {
				fields = append(fields, zap.String("current-sql", trimSQL(sql)))
			}
			if len(waitSQL) > 0 {
				fields = append(fields, zap.Strings("waiting-sql", waitSQL))
			}
			tc.logger.Error("wait running sql timeout",
				fields...)
			return err
		}
		return err
	}
	return nil
}

func (tc *txnOperator) inRunSql() bool {
	return tc.reset.runSQLTracker.active()
}

func (tc *txnOperator) IsAbortedTxnCleanupComplete(expectedTxnID []byte) bool {
	// Deferred rollback can retain mu while remote unlock is still pending.
	// This observation must decline replay rather than wait for that owner.
	if !tc.mu.TryRLock() {
		return false
	}
	defer tc.mu.RUnlock()
	return len(expectedTxnID) != 0 && slices.Equal(expectedTxnID, tc.mu.txn.ID) &&
		tc.mu.closed && tc.mu.txn.Status == txn.TxnStatus_Aborted &&
		tc.mu.terminalOutcome == txnTerminalOutcomeSucceeded && !tc.mu.restarting &&
		txnTerminalCallState(tc.terminalCall.Load()) == txnTerminalCallSealed
}

func (tc *txnOperator) claimRestart() error {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if !tc.mu.closed || tc.mu.restarting ||
		tc.mu.terminalOutcome != txnTerminalOutcomeSucceeded {
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}
	terminalState := txnTerminalCallState(tc.terminalCall.Load())
	if terminalState == txnTerminalCallActive {
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}
	claimedTerminalGate := false
	if terminalState == txnTerminalCallIdle {
		if !tc.terminalCall.CompareAndSwap(
			uint32(txnTerminalCallIdle),
			uint32(txnTerminalCallSealed),
		) {
			return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
		}
		claimedTerminalGate = true
	}
	if !tc.reset.runSQLTracker.sealForRestart() {
		if claimedTerminalGate {
			tc.terminalCall.CompareAndSwap(
				uint32(txnTerminalCallSealed),
				uint32(txnTerminalCallIdle),
			)
		}
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}
	tc.mu.restarting = true
	return nil
}

// claimTerminalCall gives exactly one public Commit, Rollback, or
// WriteAndCommit call ownership of the terminal transition. The ownership state
// is independent of tc.mu because commit holds tc.mu across downstream RPCs;
// competing calls must still fail fast while that RPC is blocked. Internal
// cleanup owners bypass this gate through rollback.
func (tc *txnOperator) claimTerminalCall() error {
	if !tc.terminalCall.CompareAndSwap(
		uint32(txnTerminalCallIdle),
		uint32(txnTerminalCallActive),
	) {
		// The gate can reject while restart is replacing reset.txnID. The error
		// code is the public contract; avoid racing that diagnostic-only byte
		// slice on this lock-free path.
		return moerr.NewTxnClosedNoCtx(nil)
	}
	return nil
}

func (tc *txnOperator) releaseTerminalCall() {
	// This is the public terminal owner's final defer, after workspace
	// finalization and terminal event callbacks. Keep the gate sealed once that
	// owner closed the operator; only a call that returned without a terminal
	// transition may reopen the same generation. Holding tc.mu across the state
	// read and CAS also closes the race with an independent internal close.
	tc.mu.Lock()
	defer tc.mu.Unlock()
	next := txnTerminalCallIdle
	if tc.mu.closed || tc.mu.terminalAction != txnTerminalActionNone {
		next = txnTerminalCallSealed
	}
	tc.terminalCall.CompareAndSwap(
		uint32(txnTerminalCallActive),
		uint32(next),
	)
}

// openRunSQLAfterRestart completes restart admission without racing a
// concurrent close. Both paths take tc.mu before the tracker lock, so a close
// can never seal the tracker and then have this method reopen it.
func (tc *txnOperator) openRunSQLAfterRestart() error {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	if tc.mu.closed {
		return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
	}
	if !tc.opts.options.ReadOnly() && tc.markAbortedLocked() {
		return tc.abortErrLocked()
	}
	tc.reset.runSQLTracker.open()
	// Restart admission deliberately keeps both gates sealed. Publish the new
	// generation to terminal callers only after SQL registration is open.
	tc.terminalCall.Store(uint32(txnTerminalCallIdle))
	return nil
}

func (tc *txnOperator) inCommit() bool {
	return tc.reset.commitCounter.more()
}

func (tc *txnOperator) inRollback() bool {
	return tc.reset.rollbackCounter.more()
}

func (tc *txnOperator) EnterIncrStmt() {
	tc.reset.incrStmtCounter.addEnter()
}

func (tc *txnOperator) ExitIncrStmt() {
	tc.reset.incrStmtCounter.addExit()
}

func (tc *txnOperator) inIncrStmt() bool {
	return tc.reset.incrStmtCounter.more()
}

func (tc *txnOperator) EnterRollbackStmt() {
	tc.reset.rollbackStmtCounter.addEnter()
}

func (tc *txnOperator) ExitRollbackStmt() {
	tc.reset.rollbackStmtCounter.addExit()
}
func (tc *txnOperator) inRollbackStmt() bool {
	return tc.reset.rollbackStmtCounter.more()
}

func (tc *txnOperator) counter() string {
	fpStr := ""
	if tc.reset.fprints != nil {
		fpStr = tc.reset.fprints.String()
	}
	return fmt.Sprintf("commit: %s rollback: %s runSql: %s incrStmt: %s rollbackStmt: %s txnMeta: %s footPrints: %s",
		tc.reset.commitCounter.String(),
		tc.reset.rollbackCounter.String(),
		tc.reset.runSQLTracker.counterString(),
		tc.reset.incrStmtCounter.String(),
		tc.reset.rollbackStmtCounter.String(),
		tc.Txn().DebugString(),
		fpStr)
}

func (tc *txnOperator) SetFootPrints(id int, enter bool) {
	if tc.reset.fprints != nil {
		tc.reset.fprints.add(id, enter)
	}
}

func (tc *txnOperator) addFlag(flags ...uint32) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	for _, flag := range flags {
		tc.mu.flag |= flag
	}
}

// markAbortedIfGeneration applies a local invalid-CN abort only to the
// generation observed by the caller. SQL cancellation is collected while tc.mu
// is held and invoked after unlock, preserving the tc.mu -> tracker.mu order.
func (tc *txnOperator) markAbortedIfGeneration(
	txnID string,
	createAt time.Time,
	reason error,
) bool {
	tc.mu.Lock()
	return tc.markAbortedAndUnlock(tc.generation.Load(), txnID, createAt, reason)
}

func (tc *txnOperator) markAbortedAndUnlock(
	generation uint64,
	txnID string,
	createAt time.Time,
	reason error,
) bool {
	// A skipped SQL token can outlive commit. A delayed scan must not
	// cancel that statement after the transaction has closed. Checking
	// generation under tc.mu first also prevents a stale worker from reading
	// reset fields of a restarted generation before openReadyTxnLocked finishes.
	if tc.mu.closed || tc.opts.options.ReadOnly() || tc.generation.Load() != generation ||
		string(tc.reset.txnID) != txnID || !tc.reset.createAt.Equal(createAt) {
		tc.mu.Unlock()
		return false
	}
	tc.mu.flag |= AbortedFlag
	tc.mu.locallyAborted = true
	if tc.mu.abortErr == nil {
		tc.mu.abortErr = reason
	}
	cancels, cause := tc.reset.runSQLTracker.sealAndCollectCancelsExcept(0, tc.mu.abortErr)
	tc.mu.Unlock()
	for _, cancel := range cancels {
		cancel(cause)
	}
	return true
}

func (tc *txnOperator) markAbortedLocked() bool {
	return tc.mu.flag&AbortedFlag != 0
}

func (tc *txnOperator) abortErrLocked() error {
	if tc.mu.abortErr != nil {
		return tc.mu.abortErr
	}
	return moerr.NewTxnClosedNoCtx(tc.reset.txnID)
}

func (tc *txnOperator) abortErr() error {
	return tc.reset.runSQLTracker.abort.Load().cause()
}

func (tc *txnOperator) setWaitActive(v bool) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.mu.waitActive = v
}

// trimSQLForTracker caps stored SQL to keep tracker memory bounded.
func trimSQLForTracker(sql string) string {
	const maxLen = 128
	sql = strings.TrimSpace(sql)
	if len(sql) <= maxLen {
		return sql
	}
	return sql[:maxLen]
}

func trimSQL(sql string) string {
	const maxLen = 512
	sql = strings.TrimSpace(sql)
	if len(sql) <= maxLen {
		return sql
	}
	return sql[:maxLen] + "..."
}
