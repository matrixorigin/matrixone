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
	"context"
	"encoding/hex"
	"errors"
	"math"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/txn/util"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
)

type txnRateLimiter interface {
	Wait(context.Context, context.Context) error
}

type unlimitedTxnRateLimiter struct{}

func (unlimitedTxnRateLimiter) Wait(ctx, closeCtx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if closeCtx != nil {
		return closeCtx.Err()
	}
	return nil
}

type contextTxnRateLimiter struct {
	limiter *rate.Limiter
}

func (l *contextTxnRateLimiter) Wait(ctx, closeCtx context.Context) error {
	if closeCtx == nil {
		return waitTxnRateLimit(l.limiter, ctx)
	}
	waitCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(closeCtx, cancel)
	defer func() {
		stop()
		cancel()
	}()
	return waitTxnRateLimit(l.limiter, waitCtx)
}

func waitTxnRateLimit(limiter *rate.Limiter, ctx context.Context) error {
	err := limiter.Wait(ctx)
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	// rate.Limiter rejects a reservation immediately when its delay would
	// exceed the context deadline. Preserve the caller-facing context contract.
	if _, ok := ctx.Deadline(); ok {
		return context.DeadlineExceeded
	}
	return err
}

// WithLockService setup lock service
func WithLockService(lockService lockservice.LockService) TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.lockService = lockService
	}
}

// WithEnableSacrificingFreshness sacrifice freshness to reduce the waiting time for transaction start,
// which will help to improve the latency of the transaction, but will sacrifice some data freshness.
//
// In Push mode, TN will bba to push Logtail to CN, if we need to guarantee the freshness of data, then
// we need to use the current latest time as the start time of the transaction, this will ensure that
// enough logtail is collected before the transaction read/write starts, but this will have some delayed
// waiting time.
//
// But if we can accept to sacrifice some data freshness, we can optimize this waiting time, we just need to
// use the latest logtail timestamp received + 1 as the transaction start timestamp, so we can not wait.

// When making this optimization, there are some scenarios where data consistency must be guaranteed, such as
// a database connection in a session where the latter transaction must be able to read the data committed by
// the previous transaction, then it is necessary to maintain a Session-level transaction last commit time, and
// the start time of the next transaction cannot be less than this value.
//
// If we need to ensure that all the transactions on a CN can read the writes of the previous committed
// transaction, then we can use WithEnableCNBasedConsistency to turn on.
func WithEnableSacrificingFreshness() TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.enableSacrificingFreshness = true
	}
}

// WithTimestampWaiter setup timestamp waiter to get the latest applied committed timestamp from logtail.
func WithTimestampWaiter(waiter TimestampWaiter) TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.timestampWaiter = waiter
	}
}

// WithEnableCNBasedConsistency let all transactions on a CN see writes committed by other
// transactions before them. When this feature is enabled, the client maintains a CN-Based
// commit timestamp, and when opening a new transaction, it adjusts the transaction's snapshot
// timestamp to at least >= lastCommitTimestamp, so that it can see the writes of the previously
// committed transaction
func WithEnableCNBasedConsistency() TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.enableCNBasedConsistency = true
	}
}

// WithEnableRefreshExpression in RC mode, in the event of a conflict, the later transaction needs
// to see the latest data after the previous transaction commits. At this time we need to re-read
// the data, re-read the latest data, and re-compute the expression.
func WithEnableRefreshExpression() TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.enableRefreshExpression = true
	}
}

// WithEnableLeakCheck enable txn leak check. Used to found any txn is not committed or rolled back.
func WithEnableLeakCheck(
	maxActiveAges time.Duration,
	leakHandleFunc func([]ActiveTxn)) TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.leakChecker = newLeakCheck(maxActiveAges, leakHandleFunc)
	}
}

// WithTxnLimit flow control of transaction creation, maximum number of transactions per second
func WithTxnLimit(n int) TxnClientCreateOption {
	return func(tc *txnClient) {
		// Match the previous limiter's ten-request accumulated slack without
		// allowing an initial startup burst.
		limiter := rate.NewLimiter(rate.Limit(n), 11)
		limiter.AllowN(time.Now(), 10)
		tc.limiter = &contextTxnRateLimiter{limiter: limiter}
	}
}

// WithMaxActiveTxn is the count of max active txn in current cn.  If reached max value, the txn is
// added to a FIFO queue. Default is unlimited.
func WithMaxActiveTxn(n int) TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.maxActiveTxn = n
	}
}

// WithNormalStateNoWait sets the normalStateNoWait value of txnClient.
func WithNormalStateNoWait(t bool) TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.normalStateNoWait = t
	}
}

func WithCheckDup() TxnClientCreateOption {
	return func(tc *txnClient) {
		tc.enableCheckDup = true
	}
}

var _ TxnClient = (*txnClient)(nil)

type status int

const (
	paused        = status(0)
	normal status = status(1)
)

const (
	// activeTxnShards is the number of shards for activeTxns map.
	// Using sharded locks to reduce contention on high-concurrency workloads.
	activeTxnShards = 16
	// Keep normal internal workloads independent from the user transaction
	// limit while still bounding resolver-owned internal transactions.
	defaultMaxInternalUnknownCommitTxn = 1024
)

// activeTxnShard is a shard of active transactions with its own lock.
type activeTxnShard struct {
	sync.RWMutex
	txns map[string]*txnOperator
}

// txnClientLifecycle separates client shutdown coordination from per-txn
// admission accounting. Normal transaction creation observes closed with an
// atomic load. Only RestartTxn finalization needs to hold gate.RLock so Close
// cannot publish shutdown between reopening the SQL/terminal gates.
type txnClientLifecycle struct {
	gate      sync.RWMutex
	closed    atomic.Bool
	closedC   chan struct{}
	closeDone chan struct{}
	// closeErr is published by closing closeDone. Every non-owner Close waits
	// for closeDone before reading it.
	closeErr error
}

// activeTxnGeneration is a stable reference to one operator generation.
// txnOperator pointers are reused by RestartTxn, so a pointer alone is not a
// sufficient identity for work that is collected now and applied later.
type activeTxnGeneration struct {
	op         *txnOperator
	generation uint64
	txnID      string
	createAt   time.Time
}

func (g activeTxnGeneration) tryMarkAborted(reason error) (marked, retry bool) {
	if !g.op.mu.TryLock() {
		// Visit other statements first, but keep Resume behind every busy
		// generation. A commit holding mu may still be awaiting TN admission
		// and needs the invalid-service fence to remain in effect.
		return false, true
	}
	return g.op.markAbortedAndUnlock(g.generation, g.txnID, g.createAt, reason), false
}

type abortObservation struct {
	at           time.Time
	err          error
	triggerTxnID string
	serviceID    string
}

type txnClient struct {
	sid                         string
	stopper                     *stopper.Stopper
	logger                      *log.MOLogger
	clock                       clock.Clock
	sender                      rpc.TxnSender
	generator                   TxnIDGenerator
	lockService                 lockservice.LockService
	timestampWaiter             TimestampWaiter
	leakChecker                 *leakChecker
	limiter                     txnRateLimiter
	maxActiveTxn                int
	maxInternalUnknownCommitTxn int
	internalUnknownCommitC      chan struct{}
	enableCheckDup              bool
	enableCNBasedConsistency    bool
	enableSacrificingFreshness  bool
	enableRefreshExpression     bool
	defaultEventCallbacks       defaultTxnEventCallbacks
	sharedEventCallbacks        txnEventCallbacks

	// normalStateNoWait is used to control if wait for the txn client's
	// state to be normal. If it is false, which is default value, wait
	// until the txn client's state to be normal; otherwise, if it is true,
	// do not wait, and just return an error.
	normalStateNoWait bool

	atomic struct {
		// we maintain a CN-based last commit timestamp to ensure that
		// a txn with that CN can see previous writes.
		// FIXME(fagongzi): this is a remedial solution to disable the
		// cn-based commit ts when the session-level last commit ts have
		// been processed.
		latestCommitTS atomic.Pointer[timestamp.Timestamp]
		// just for bvt testing
		forceSyncCommitTimes atomic.Uint64
		// activeTxnCount is the total count of active transactions across all shards.
		activeTxnCount atomic.Int64
		// latestAbortObservation is the newest invalid-CN observation awaiting
		// handling, including its cause and source transaction.
		latestAbortObservation atomic.Pointer[abortObservation]
	}

	// activeTxns is sharded to reduce lock contention.
	// Use getActiveTxnShard() to get the shard for a given txnID.
	activeTxns             [activeTxnShards]activeTxnShard
	admissions             [activeTxnShards]admissionShard
	admissionShardSequence atomic.Uint32

	lifecycle txnClientLifecycle

	mu struct {
		sync.RWMutex
		// indicate whether the CN can provide service normally.
		state   status
		pausedC chan struct{}
		// user active txns
		users int
		// FIFO queue for ready to active txn
		waitActiveTxns            activeTxnQueue
		waitMarkAllActiveAbortedC chan struct{}
		// Monotonic admission/abort cutoffs guarded by client.mu so that
		// transactions admitted after an abort barrier clears never compare
		// older than pre-Resume observations, and transactions admitted before
		// a barrier is installed always compare older than that observation.
		lastAdmittedAt  time.Time
		lastAbortCutoff time.Time
		handledAbortAt  time.Time
	}

	// abortC only carries wakeups. latestAbortObservation retains the newest invalid-CN
	// observation while the worker is scanning active transactions.
	abortC      chan struct{}
	closeCtx    context.Context
	closeCancel context.CancelFunc
}

// getActiveTxnShard returns the shard for a given txnID.
func (client *txnClient) getActiveTxnShard(txnID string) *activeTxnShard {
	// Use FNV-1a hash for better distribution
	h := uint32(2166136261)
	for i := 0; i < len(txnID); i++ {
		h ^= uint32(txnID[i])
		h *= 16777619
	}
	return &client.activeTxns[h%activeTxnShards]
}

func (client *txnClient) isClosed() bool {
	return client.lifecycle.closed.Load()
}

// addActiveTxn adds a transaction to the sharded map.
func (client *txnClient) addActiveTxn(op *txnOperator) {
	client.publishActiveTxn(op)
	client.addToLeakCheck(op)
}

func (client *txnClient) publishActiveTxn(op *txnOperator) {
	key := string(op.reset.txnID)
	shard := client.getActiveTxnShard(key)
	shard.Lock()
	shard.txns[key] = op
	shard.Unlock()
	client.atomic.activeTxnCount.Add(1)
}

// markTxnAbortedIfObserved is the creator-side half of the abort handshake. If
// active-map publication wins, the worker scan sees op. If the scan wins,
// latestAbortObservation is already visible here and the creator marks op itself.
func (client *txnClient) markTxnAbortedIfObserved(op *txnOperator) {
	if observation := client.atomic.latestAbortObservation.Load(); observation != nil &&
		op.reset.admittedAt.Before(observation.at) {
		op.markAbortedIfGeneration(string(op.reset.txnID), op.reset.createAt, observation.err)
	}
}

// removeActiveTxn removes a transaction from the sharded map.
// Returns the removed operator and whether it existed.
func (client *txnClient) removeActiveTxn(txnID string) (*txnOperator, bool) {
	shard := client.getActiveTxnShard(txnID)
	shard.Lock()
	op, ok := shard.txns[txnID]
	if ok {
		delete(shard.txns, txnID)
	}
	shard.Unlock()
	if ok {
		client.atomic.activeTxnCount.Add(-1)
		client.removeFromLeakCheck([]byte(txnID))
	}
	return op, ok
}

// getActiveTxn gets a transaction from the sharded map.
func (client *txnClient) getActiveTxn(txnID string) (*txnOperator, bool) {
	shard := client.getActiveTxnShard(txnID)
	shard.RLock()
	op, ok := shard.txns[txnID]
	shard.RUnlock()
	return op, ok
}

// forEachActiveTxn iterates over all active transactions.
// The callback is called with each shard's lock held (read lock).
func (client *txnClient) forEachActiveTxn(fn func(op *txnOperator) bool) {
	for i := range client.activeTxns {
		shard := &client.activeTxns[i]
		shard.RLock()
		for _, op := range shard.txns {
			if !fn(op) {
				shard.RUnlock()
				return
			}
		}
		shard.RUnlock()
	}
}

// collectActiveTxns collects all active transactions into a slice.
func (client *txnClient) collectActiveTxns() []*txnOperator {
	count := client.atomic.activeTxnCount.Load()
	ops := make([]*txnOperator, 0, count)
	for i := range client.activeTxns {
		shard := &client.activeTxns[i]
		shard.RLock()
		for _, op := range shard.txns {
			ops = append(ops, op)
		}
		shard.RUnlock()
	}
	return ops
}

// collectActiveTxnGenerationsBefore snapshots generation identity while each
// active-map shard is read-locked. Restart cannot reinitialize an operator
// until its old generation is removed from that shard, so txnID/createAt are
// stable for the duration of the snapshot. The later mutation must still
// revalidate both fields because the shard lock is released before it runs.
func (client *txnClient) collectActiveTxnGenerationsBefore(
	cutoff time.Time,
) []activeTxnGeneration {
	generations := make([]activeTxnGeneration, 0)
	for i := range client.activeTxns {
		shard := &client.activeTxns[i]
		shard.RLock()
		for txnID, op := range shard.txns {
			if op.reset.admittedAt.Before(cutoff) {
				generations = append(generations, activeTxnGeneration{
					op:         op,
					generation: op.generation.Load(),
					txnID:      txnID,
					createAt:   op.reset.createAt,
				})
			}
		}
		shard.RUnlock()
	}
	return generations
}

func (client *txnClient) GetState() TxnState {
	// Note: ActiveTxns is collected from sharded maps without holding mu,
	// so it may not be exactly consistent with state/users which are read
	// under mu lock. This is acceptable for monitoring/debugging purposes.
	// If exact consistency is needed, all reads should be under a single lock.

	// Collect active txn IDs from sharded map
	at := make([]string, 0, client.atomic.activeTxnCount.Load())
	client.forEachActiveTxn(func(op *txnOperator) bool {
		at = append(at, hex.EncodeToString(op.reset.txnID))
		return true
	})

	client.mu.RLock()
	wt := make([]string, 0, client.mu.waitActiveTxns.size)
	for v := client.mu.waitActiveTxns.head; v != nil; v = v.reset.waiter.next {
		wt = append(wt, hex.EncodeToString(v.reset.txnID))
	}
	state := client.mu.state
	users := client.mu.users
	client.mu.RUnlock()

	return TxnState{
		State:          int(state),
		Users:          users,
		ActiveTxns:     at,
		WaitActiveTxns: wt,
		LatestTS:       client.timestampWaiter.LatestTS(),
	}
}

// NewTxnClient create a txn client with TxnSender and Options
func NewTxnClient(
	sid string,
	sender rpc.TxnSender,
	options ...TxnClientCreateOption,
) TxnClient {
	c := &txnClient{
		sid:    sid,
		logger: util.GetLogger(sid),
		clock:  runtime.ServiceRuntime(sid).Clock(),
		sender: sender,
		abortC: make(chan struct{}, 1),
	}
	c.defaultEventCallbacks.closed = [2]TxnEventCallback{
		{Func: c.updateLastCommitTS},
		{Func: c.closeTxn},
	}
	c.sharedEventCallbacks.defaults = &c.defaultEventCallbacks
	c.stopper = stopper.NewStopper("txn-client", stopper.WithLogger(c.logger.RawLogger()))
	c.closeCtx, c.closeCancel = context.WithCancel(context.Background())
	c.mu.state = paused
	c.mu.pausedC = make(chan struct{})
	c.lifecycle.closedC = make(chan struct{})
	c.lifecycle.closeDone = make(chan struct{})
	// Initialize sharded activeTxns
	for i := range c.activeTxns {
		c.activeTxns[i].txns = make(map[string]*txnOperator, 100000/activeTxnShards)
	}
	for _, opt := range options {
		opt(c)
	}
	c.adjust()
	c.startLeakChecker()
	if err := c.stopper.RunTask(c.handleMarkActiveTxnAborted); err != nil {
		panic(err)
	}
	return c
}

func (client *txnClient) adjust() {
	if client.generator == nil {
		client.generator = newUUIDTxnIDGenerator(client.sid)
	}
	if runtime.ServiceRuntime(client.sid).Clock() == nil {
		panic("txn clock not set")
	}
	if client.limiter == nil {
		client.limiter = unlimitedTxnRateLimiter{}
	}
	if client.maxActiveTxn == 0 {
		client.maxActiveTxn = math.MaxInt
	}
	if client.maxInternalUnknownCommitTxn == 0 {
		client.maxInternalUnknownCommitTxn = client.maxActiveTxn
		if client.maxInternalUnknownCommitTxn == math.MaxInt ||
			client.maxInternalUnknownCommitTxn < defaultMaxInternalUnknownCommitTxn {
			client.maxInternalUnknownCommitTxn = defaultMaxInternalUnknownCommitTxn
		}
	}
	client.internalUnknownCommitC = make(
		chan struct{},
		client.maxInternalUnknownCommitTxn,
	)
	// Initialize sharded activeTxns if not already initialized
	for i := range client.activeTxns {
		if client.activeTxns[i].txns == nil {
			client.activeTxns[i].txns = make(map[string]*txnOperator)
		}
	}
}

func (client *txnClient) New(
	ctx context.Context,
	minTS timestamp.Timestamp,
	options ...TxnOption,
) (TxnOperator, error) {
	meta, err := client.snapshotTxnMeta()
	if err != nil {
		return nil, err
	}
	op := newTxnOperator(
		client.sid,
		client.logger,
		client.clock,
		client.sender,
		meta,
		client.getTxnOptions(options)...,
	)
	return client.doCreateTxn(
		ctx,
		op,
		minTS,
	)
}

func (client *txnClient) RestartTxn(
	ctx context.Context,
	txnOp TxnOperator,
	minTS timestamp.Timestamp,
	options ...TxnOption,
) (TxnOperator, error) {
	meta, err := client.snapshotTxnMeta()
	if err != nil {
		return nil, err
	}
	op := txnOp.(*txnOperator)
	if err := op.claimRestart(); err != nil {
		return nil, err
	}
	op.initForRestart(
		meta,
		client.getTxnOptions(options)...,
	)
	restarted, err := client.doCreateTxn(
		ctx,
		op,
		minTS,
	)
	if err != nil {
		return nil, err
	}
	if err := client.completeRestartTxn(ctx, op); err != nil {
		return nil, err
	}
	return restarted, nil
}

// completeRestartTxn linearizes publishing the restarted generation against
// client Close. If Close already won, the admitted generation is removed via
// the same private cleanup path as any other post-open creation failure. If
// restart wins, Close cannot publish the closed client state until both SQL and
// terminal admission gates are open.
func (client *txnClient) completeRestartTxn(
	ctx context.Context,
	op *txnOperator,
) error {
	err := func() error {
		client.lifecycle.gate.RLock()
		defer client.lifecycle.gate.RUnlock()
		if client.isClosed() {
			return moerr.NewClientClosedNoCtx()
		}
		return op.openRunSQLAfterRestart()
	}()
	if err != nil {
		return client.abortCreatedTxn(ctx, op, err)
	}
	return nil
}

func (client *txnClient) doCreateTxn(
	ctx context.Context,
	op *txnOperator,
	minTS timestamp.Timestamp,
) (created TxnOperator, err error) {
	start := time.Now()
	defer func() {
		v2.TxnCreateTotalDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	admission := op.opts.snapshotAdmission
	authorization := op.opts.authorizationSnapshot
	// Creation-only capabilities never survive into a RestartTxn generation or
	// retain a completed statement's context for the data transaction's lifetime.
	explicitSnapshot := op.opts.explicitSnapshot
	op.opts.snapshotAdmission, op.opts.authorizationSnapshot, op.opts.explicitSnapshot = nil, nil, false
	if (admission != nil && authorization != nil) ||
		((admission != nil || authorization != nil) && explicitSnapshot) ||
		(authorization != nil && op.opts.options.CacheWriteEnabled()) {
		err = moerr.NewInternalError(ctx, "conflicting snapshot admission options")
		op.closeUnadmitted(err)
		return nil, err
	}
	if authorization != nil {
		// Apply after every option so option order cannot restore RC advancement.
		op.mu.txn.Isolation = txn.TxnIsolation_SI
		op.opts.options = op.opts.options.WithReadOnly()
	}
	if op.opts.unlockWait > 0 && op.needUnlockLocked() {
		waitCtx, cancelOnClose := client.withCloseContext(ctx)
		op.reset.boundedUnlock, err = lockservice.AcquireBoundedUnlock(waitCtx, op.lockService)
		cancelOnClose()
		if err != nil {
			if client.isClosed() {
				err = moerr.NewClientClosedNoCtx()
			}
			op.closeUnadmitted(err)
			return nil, err
		}
	}
	var admittedSnapshot timestamp.Timestamp
	if admission != nil || authorization != nil {
		capability := admission
		if authorization != nil {
			capability = authorization
			admittedSnapshot, err = capability.Snapshot(ctx, client, minTS)
		} else {
			admittedSnapshot, err = capability.claim(ctx, client, minTS)
		}
		if err != nil {
			op.closeUnadmitted(err)
			return nil, err
		}
	}

	op.timestampWaiter = client.timestampWaiter
	if op.opts.options.UserTxn() {
		op.reset.unknownCommitResolved = client.releaseUnknownCommitAdmission
	} else {
		op.reset.tryAcquireUnknownCommit = client.tryAcquireUnknownCommit
		op.reset.unknownCommitResolved = client.releaseInternalUnknownCommit
	}
	op.setDefaultEventCallbacks(&client.sharedEventCallbacks)

	// A direct data admission with an already applied native frontier has no
	// cancellation-dependent wait. Transfer ownership under the readiness lock;
	// final capability validation below still rejects End racing publication.
	// Every potentially waiting path retains the combined creation context.
	opened := admission != nil && client.tryOpenAdmittedTxn(ctx, op, admittedSnapshot)
	if !opened {
		capability := admission
		if capability == nil {
			capability = authorization
		}
		if capability != nil {
			var finishCreation func()
			ctx, finishCreation = capability.creationContext(ctx)
			defer finishCreation()
		}
		// Authorization readers still pay ordinary admission. No ownership has
		// transferred on this path until openTxn succeeds.
		if admission == nil {
			err = client.limiter.Wait(ctx, client.closeCtx)
		}
		if err == nil {
			err = client.openTxn(ctx, op)
		}
		if err != nil {
			if client.isClosed() {
				err = moerr.NewClientClosedNoCtx()
			}
			op.closeUnadmitted(err)
			return nil, err
		}
	}
	// Direct admission is already published. Queued admission may still be
	// unpublished, but recording an older abort observation is safe and preserves
	// the observation before snapshot admission completes.
	client.markTxnAbortedIfObserved(op)
	// From this point until the successful return, openTxn has transferred the
	// operator into the client's admission ownership graph. One deferred owner
	// closes every failure/panic path and first crosses the admission barrier;
	// future creation steps cannot accidentally add an unpaired error return.
	admissionComplete := false
	defer func() {
		if !admissionComplete {
			err = client.abortCreatedTxn(ctx, op, err)
			created = nil
		}
	}()
	closed := client.isClosed()
	// A queued transaction must consume its admission result. Close completes
	// that gate with ErrClientClosed, while a directly admitted transaction can
	// be closed immediately.
	if closed && op.reset.waiter == nil {
		err := moerr.NewClientClosedNoCtx()
		return nil, err
	}

	ts := admittedSnapshot
	if ts.IsEmpty() {
		ts = client.determineTxnSnapshot(minTS)
	}
	if !op.opts.skipWaitPushClient {
		snapshotCtx := ctx
		var closeC <-chan struct{}
		if op.timestampWaiter != nil {
			closeC = client.lifecycle.closedC
			if _, ok := op.timestampWaiter.(closeAwareTimestampWaiter); !ok {
				var cancelOnClose context.CancelFunc
				snapshotCtx, cancelOnClose = client.withCloseContext(ctx)
				defer cancelOnClose()
			}
		}
		waitMinimum := ts
		if !admittedSnapshot.IsEmpty() {
			// Snapshot A is exclusive: its completed admission proves logtail
			// application through A.Prev(). Waiting for A would unnecessarily
			// require the next notification before every transaction creation.
			waitMinimum = admittedSnapshot.Prev()
		}
		if err := op.updateSnapshotWithClose(snapshotCtx, waitMinimum, closeC); err != nil {
			if op.reset.waiter != nil {
				if waitErr, completed := op.reset.waiter.result(); completed && waitErr != nil {
					return nil, waitErr
				}
			}
			if client.isClosed() {
				err := moerr.NewClientClosedNoCtx()
				return nil, err
			}
			createErr := errors.Join(err, moerr.NewTxnError(ctx, "update txn snapshot"))
			// openTxn has transferred ownership to the client before snapshot
			// acquisition. Creation failure owns a private abort transition: public
			// Rollback may be sealed while RestartTxn is being admitted and cannot
			// be relied on to release active/queued client ownership.
			return nil, createErr
		}
	}
	if !admittedSnapshot.IsEmpty() {
		// A waiter may return a later applied timestamp. Authorization reads
		// must remain at exactly A; ordinary RC data advancement happens later.
		op.SetSnapshotTS(admittedSnapshot)
	}

	util.LogTxnSnapshotTimestamp(
		client.logger,
		minTS,
		ts,
	)

	if err := op.waitActive(ctx); err != nil {
		// The failed creator still owns cleanup even when the public terminal
		// gate is sealed by RestartTxn. ClosedEvent removes either direct active
		// ownership or the queued admission entry.
		if moerr.IsMoErrCode(err, moerr.ErrClientClosed) {
			return nil, err
		}
		return nil, errors.Join(err, moerr.NewTxnError(ctx, "wait active"))
	}
	if op.reset.waiter != nil {
		// A queued operator can be published after the worker completed its scan.
		// Recheck on the creator side before New is allowed to return. Direct
		// admission was already published before the first check above, so the
		// worker observes every later abort without another hot-path load here.
		client.markTxnAbortedIfObserved(op)
	}
	closed = client.isClosed()
	if closed {
		err := moerr.NewClientClosedNoCtx()
		return nil, err
	}
	if admission != nil || authorization != nil {
		capability := admission
		if capability == nil {
			capability = authorization
		}
		capability.mu.RLock()
		defer capability.mu.RUnlock()
		if err = capability.validate(ctx, client, minTS); err != nil {
			return nil, err
		}
	}
	admissionComplete = true
	return op, nil
}

// abortCreatedTxn closes an operator after openTxn transferred ownership to the
// client. Admission abort is the ownership barrier: queued work becomes
// non-promotable, while a claimed promotion must publish active ownership
// before the sole ClosedEvent is allowed to remove it.
func (client *txnClient) abortCreatedTxn(
	ctx context.Context,
	op *txnOperator,
	err error,
) error {
	if op.reset.waiter != nil {
		if admissionErr := op.reset.waiter.abort(err); admissionErr != nil {
			err = admissionErr
		}
	}
	op.closeAsAborted(context.WithoutCancel(ctx), err)
	return err
}

func (client *txnClient) NewWithSnapshot(
	ctx context.Context,
	snapshot txn.CNTxnSnapshot,
) (TxnOperator, error) {
	if client.isClosed() {
		return nil, moerr.NewClientClosedNoCtx()
	}
	// A snapshot transferred from a coordinator can be ahead of this CN's
	// locally applied logtail. Rebuilding the operator without this barrier can
	// expose a partially updated catalog or partition state to remote execution.
	// SnapshotTS itself is exclusive, so all logtails through SnapshotTS.Prev()
	// must be applied locally before the mirror transaction can execute.
	if !snapshot.Txn.SnapshotTS.IsEmpty() {
		if _, err := client.WaitLogTailAppliedAt(ctx, snapshot.Txn.SnapshotTS.Prev()); err != nil {
			return nil, err
		}
	}
	// The timestamp waiter may select a successful notification concurrently
	// with client shutdown and return that success after Close has completed.
	// Linearize final mirror admission against Close only after the wait; holding
	// the gate during the wait would prevent shutdown from canceling it.
	client.lifecycle.gate.RLock()
	defer client.lifecycle.gate.RUnlock()
	if client.isClosed() {
		return nil, moerr.NewClientClosedNoCtx()
	}
	op := newTxnOperatorWithSnapshot(
		client.logger,
		client.sender,
		snapshot,
	)
	op.timestampWaiter = client.timestampWaiter
	return op, nil
}

func (client *txnClient) Close() error {
	var waiting []*activeTxnWaiter
	client.lifecycle.gate.Lock()
	if client.lifecycle.closeDone == nil {
		client.lifecycle.closeDone = make(chan struct{})
	}
	if !client.lifecycle.closed.CompareAndSwap(false, true) {
		done := client.lifecycle.closeDone
		client.lifecycle.gate.Unlock()
		if done != nil {
			<-done
		}
		return client.lifecycle.closeErr
	}

	client.mu.Lock()
	if client.mu.pausedC != nil {
		close(client.mu.pausedC)
		client.mu.pausedC = nil
	}
	if client.lifecycle.closedC != nil {
		close(client.lifecycle.closedC)
	}
	if client.closeCancel != nil {
		client.closeCancel()
	}
	waiting = client.mu.waitActiveTxns.drain()
	client.mu.Unlock()
	client.lifecycle.gate.Unlock()
	for _, waiter := range waiting {
		waiter.complete(moerr.NewClientClosedNoCtx())
	}

	client.stopper.Stop()
	if client.leakChecker != nil {
		client.leakChecker.close()
	}
	err := client.sender.Close()
	client.lifecycle.closeErr = err
	if client.lifecycle.closeDone != nil {
		close(client.lifecycle.closeDone)
	}
	return err
}

// withCloseContext binds creation-time blocking work to the transaction
// client's shutdown without changing the caller's context contract.
func (client *txnClient) withCloseContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if client.closeCtx == nil {
		return ctx, func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(client.closeCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (client *txnClient) MinTimestamp() timestamp.Timestamp {
	minimum, _, _ := client.GCSnapshots(timestamp.Timestamp{}, 0)
	return minimum
}

// GCSnapshots samples the minimum and all distinct assigned snapshots through
// end in one pass. An overflow still returns the real minimum, never a prefix
// that could be mistaken for a complete list.
func (client *txnClient) GCSnapshots(end timestamp.Timestamp, limit int) (
	minimum timestamp.Timestamp, points []timestamp.Timestamp, complete bool,
) {
	complete = limit > 0
	var seen map[types.TS]struct{}
	add := func(ts timestamp.Timestamp) {
		if ts.IsEmpty() {
			return
		}
		if minimum.IsEmpty() || ts.Less(minimum) {
			minimum = ts
		}
		if !complete || ts.Greater(end) {
			return
		}
		key := types.TimestampToTS(ts)
		if _, ok := seen[key]; ok {
			return
		}
		if len(seen) == limit {
			complete = false
			points = nil
			return
		}
		if seen == nil {
			seen = make(map[types.TS]struct{})
		}
		seen[key] = struct{}{}
		points = append(points, key.ToTimestamp())
	}
	collect := func(op *txnOperator) bool {
		current, prior := op.snapshotsForGC()
		add(current)
		if limit > 0 && !prior.first.IsEmpty() {
			add(prior.first.ToTimestamp())
			for _, ts := range prior.extra {
				add(ts.ToTimestamp())
			}
			if !prior.omitted.IsEmpty() {
				omitted := prior.omitted.ToTimestamp()
				if omitted.LessEq(end) {
					complete = false
					points = nil
				}
				add(omitted)
			}
		}
		return true
	}
	// Follow ownership in publication order. End can remove a statement
	// after New publishes its reader. Never take an admission's own lock
	// here: the snapshot is immutable and End takes the shard lock last.
	for i := range client.admissions {
		s := &client.admissions[i]
		s.Lock()
		for a := range s.live {
			add(a.snapshot)
		}
		s.Unlock()
	}
	// A concurrent promotion may be counted twice, never missed.
	client.mu.RLock()
	for op := client.mu.waitActiveTxns.head; op != nil; op = op.reset.waiter.next {
		collect(op)
	}
	client.mu.RUnlock()
	client.forEachActiveTxn(collect)
	return
}

func (client *txnClient) WaitLogTailAppliedAt(
	ctx context.Context,
	ts timestamp.Timestamp) (timestamp.Timestamp, error) {
	if client.timestampWaiter == nil {
		return timestamp.Timestamp{}, nil
	}
	var (
		value timestamp.Timestamp
		err   error
	)
	if waiter, ok := client.timestampWaiter.(closeAwareTimestampWaiter); ok {
		// The built-in waiter can observe client closure directly. Avoid a
		// derived context and context.AfterFunc allocation on every wait.
		value, err = waiter.GetTimestampWithClose(ctx, ts, client.lifecycle.closedC)
	} else {
		// Preserve compatibility with external/legacy waiter implementations.
		waitCtx, cancel := client.withCloseContext(ctx)
		defer cancel()
		value, err = client.timestampWaiter.GetTimestamp(waitCtx, ts)
	}
	if err != nil && client.isClosed() {
		return timestamp.Timestamp{}, moerr.NewClientClosedNoCtx()
	}
	return value, err
}

// GetLatestSnapshot observes an admitted logtail snapshot without creating a
// transaction. Snapshot selection and readiness use the same owners as New.
func (client *txnClient) GetLatestSnapshot(
	ctx context.Context, minimum timestamp.Timestamp,
) (timestamp.Timestamp, error) {
	return client.getLatestSnapshot(ctx, minimum, nil)
}

func (client *txnClient) getLatestSnapshot(
	ctx context.Context, minimum timestamp.Timestamp, admission *SnapshotAdmission,
) (timestamp.Timestamp, error) {
	if client.isClosed() {
		return timestamp.Timestamp{}, moerr.NewClientClosedNoCtx()
	}
	if err := client.limiter.Wait(ctx, client.closeCtx); err != nil {
		if client.isClosed() {
			err = moerr.NewClientClosedNoCtx()
		}
		return timestamp.Timestamp{}, err
	}
	client.mu.Lock()
	err := client.waitForReadyLocked(ctx, false, false, nil)
	client.mu.Unlock()
	if err != nil {
		return timestamp.Timestamp{}, err
	}
	snapshot, err := client.WaitLogTailAppliedAt(ctx, client.determineTxnSnapshot(minimum))
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrClientClosed) {
			return timestamp.Timestamp{}, err
		}
		return timestamp.Timestamp{}, errors.Join(err, moerr.NewTxnError(ctx, "update txn snapshot"))
	}
	// A waiter may select success before Close, then return after it. Publish
	// only while holding the existing lifecycle gate; never hold it while waiting.
	client.lifecycle.gate.RLock()
	defer client.lifecycle.gate.RUnlock()
	if client.isClosed() {
		return timestamp.Timestamp{}, moerr.NewClientClosedNoCtx()
	}
	if err := ctx.Err(); err != nil {
		return timestamp.Timestamp{}, err
	}
	if admission != nil {
		if snapshot.IsEmpty() || !snapshot.Greater(minimum) {
			return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "snapshot admission has no current snapshot")
		}
		admission.publish(snapshot)
		return admission.snapshot, nil
	}
	return snapshot, nil
}

func (client *txnClient) getTxnIsolation() txn.TxnIsolation {
	if v, ok := runtime.ServiceRuntime(client.sid).GetGlobalVariables(runtime.TxnIsolation); ok {
		return v.(txn.TxnIsolation)
	}
	return txn.TxnIsolation_RC
}

func (client *txnClient) getTxnMode() txn.TxnMode {
	if v, ok := runtime.ServiceRuntime(client.sid).GetGlobalVariables(runtime.TxnMode); ok {
		return v.(txn.TxnMode)
	}
	return txn.TxnMode_Pessimistic
}

func (client *txnClient) updateLastCommitTS(ctx context.Context, txnOp TxnOperator, event TxnEvent, value any) (err error) {
	if event.Txn.CommitTS.IsEmpty() {
		return
	}

	var old *timestamp.Timestamp
	new := &event.Txn.CommitTS
	for {
		old = client.atomic.latestCommitTS.Load()
		if old != nil && old.GreaterEq(event.Txn.CommitTS) {
			return
		}

		if client.atomic.latestCommitTS.CompareAndSwap(old, new) {
			return
		}
	}
}

// determineTxnSnapshot assuming we determine the timestamp to be ts, the final timestamp
// returned will be ts+1. This is because we need to see the submitted data for ts, and the
// timestamp for all things is ts+1.
func (client *txnClient) determineTxnSnapshot(minTS timestamp.Timestamp) timestamp.Timestamp {
	start := time.Now()
	defer func() {
		v2.TxnDetermineSnapshotDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	// Freshness-preserving mode starts no earlier than either the current clock
	// or the caller's minimum timestamp.
	if !client.enableSacrificingFreshness {
		// TODO: Consider how to handle clock offsets. If use Clock-SI, can use the current
		// time minus the maximum clock offset as the transaction's snapshotTimestamp to avoid
		// conflicts due to clock uncertainty.
		now, _ := client.clock.Now()
		if minTS.Less(now) {
			minTS = now
		}
	} else if client.enableCNBasedConsistency {
		minTS = client.adjustTimestamp(minTS)
	}

	return minTS
}

func (client *txnClient) adjustTimestamp(ts timestamp.Timestamp) timestamp.Timestamp {
	v := client.atomic.latestCommitTS.Load()
	if v != nil && v.Greater(ts) {
		return *v
	}
	return ts
}

func (client *txnClient) GetLatestCommitTS() timestamp.Timestamp {
	return client.adjustTimestamp(timestamp.Timestamp{})
}

func (client *txnClient) SyncLatestCommitTS(ts timestamp.Timestamp) {
	client.updateLastCommitTS(context.TODO(), nil, TxnEvent{Txn: txn.TxnMeta{CommitTS: ts}}, nil)
	if client.timestampWaiter != nil {
		ctx, cancel := context.WithTimeoutCause(context.Background(), time.Minute*5, moerr.CauseSyncLatestCommitT)
		defer cancel()
		for {
			_, err := client.timestampWaiter.GetTimestamp(ctx, ts)
			if err == nil {
				break
			}
			err = moerr.AttachCause(ctx, err)
			client.logger.Fatal("wait latest commit ts failed", zap.Error(err))
		}
	}
	client.atomic.forceSyncCommitTimes.Add(1)
}

// SyncLatestCommitTSContext advances the observed commit watermark and waits
// for its logtail using the caller's budget. Unlike SyncLatestCommitTS, it
// returns a wait failure to the caller and never terminates the process.
func (client *txnClient) SyncLatestCommitTSContext(ctx context.Context, ts timestamp.Timestamp) error {
	client.updateLastCommitTS(ctx, nil, TxnEvent{Txn: txn.TxnMeta{CommitTS: ts}}, nil)
	if _, err := client.WaitLogTailAppliedAt(ctx, ts); err != nil {
		return err
	}
	client.atomic.forceSyncCommitTimes.Add(1)
	return nil
}

func (client *txnClient) GetSyncLatestCommitTSTimes() uint64 {
	return client.atomic.forceSyncCommitTimes.Load()
}

// waitForReadyLocked retains client.mu on every return, dropping it only
// while waiting on the existing readiness and shutdown channels.
func (client *txnClient) waitForReadyLocked(
	ctx context.Context, skipWaitPushClient, waitPausedDisabled bool, txnID []byte,
) error {
	if client.isClosed() {
		return moerr.NewClientClosedNoCtx()
	}

	if err := client.waitMarkAllActiveAbortedLocked(ctx); err != nil {
		return err
	}

	if !skipWaitPushClient {
		for client.mu.state == paused {
			if client.isClosed() {
				return moerr.NewClientClosedNoCtx()
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if client.normalStateNoWait {
				activeCount := client.atomic.activeTxnCount.Load()
				waitQueueSize := client.mu.waitActiveTxns.size
				v2.TxnActiveQueueSizeGauge.Set(float64(activeCount))
				v2.TxnWaitActiveQueueSizeGauge.Set(float64(waitQueueSize))
				return moerr.NewInternalErrorNoCtx("cn service is not ready, retry later")
			}

			if waitPausedDisabled {
				activeCount := client.atomic.activeTxnCount.Load()
				waitQueueSize := client.mu.waitActiveTxns.size
				v2.TxnActiveQueueSizeGauge.Set(float64(activeCount))
				v2.TxnWaitActiveQueueSizeGauge.Set(float64(waitQueueSize))
				return moerr.NewInvalidStateNoCtx("txn client is in pause state")
			}

			client.logger.Warn("txn client is in pause state, wait for it to be ready",
				zap.String("txn ID", hex.EncodeToString(txnID)))
			if client.mu.pausedC == nil {
				client.mu.pausedC = make(chan struct{})
			}
			pausedC := client.mu.pausedC
			closedC := client.lifecycle.closedC
			client.mu.Unlock()
			select {
			case <-ctx.Done():
				client.mu.Lock()
				return ctx.Err()
			case <-closedC:
				client.mu.Lock()
				return moerr.NewClientClosedNoCtx()
			case <-pausedC:
			}
			client.mu.Lock()
			// A fence may have appeared while paused. Waiting for it can
			// drop client.mu again, so the loop must also recheck pause.
			if err := client.waitMarkAllActiveAbortedLocked(ctx); err != nil {
				return err
			}
			client.logger.Warn("txn client is in ready state",
				zap.String("txn ID", hex.EncodeToString(txnID)))
		}
	}
	if client.isClosed() {
		return moerr.NewClientClosedNoCtx()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return nil
}

func (client *txnClient) openTxn(ctx context.Context, op *txnOperator) error {
	client.mu.Lock()
	if err := client.waitForReadyLocked(ctx, op.opts.skipWaitPushClient,
		op.opts.options.WaitPausedDisabled(), op.reset.txnID); err != nil {
		client.mu.Unlock()
		return err
	}
	client.openReadyTxnLocked(op)
	return nil
}

// tryOpenAdmittedTxn only succeeds when no creation wait can follow. The native
// frontier is monotonic; A.Prev() therefore remains applied after this check.
// Readiness/capacity and the actual admission transition share one lock, so a
// pause, abort barrier or queue cannot appear between the proof and opening.
func (client *txnClient) tryOpenAdmittedTxn(ctx context.Context, op *txnOperator, snapshot timestamp.Timestamp) bool {
	if op.timestampWaiter != nil {
		waiter, native := op.timestampWaiter.(*timestampWaiter)
		if !native {
			return false
		}
		latest := waiter.latestTS.Load()
		if latest == nil || latest.Less(snapshot.Prev()) {
			return false
		}
	}
	client.mu.Lock()
	if client.isClosed() || ctx.Err() != nil || client.mu.state == paused ||
		client.mu.waitMarkAllActiveAbortedC != nil || op.reset.waiter != nil ||
		(op.opts.options.UserTxn() && client.mu.users >= client.maxActiveTxn) {
		client.mu.Unlock()
		return false
	}
	client.openReadyTxnLocked(op)
	return true
}

// openReadyTxnLocked consumes client.mu and performs the sole admission
// transition, shared by ordinary creation and the proven non-waiting path.
func (client *txnClient) openReadyTxnLocked(op *txnOperator) {
	now := time.Now()
	if !client.mu.lastAbortCutoff.IsZero() && !now.After(client.mu.lastAbortCutoff) {
		now = client.mu.lastAbortCutoff.Add(time.Nanosecond)
	}
	op.reset.admittedAt = now
	if now.After(client.mu.lastAdmittedAt) {
		client.mu.lastAdmittedAt = now
	}

	if !op.opts.options.UserTxn() ||
		client.mu.users < client.maxActiveTxn {
		if op.opts.options.UserTxn() {
			client.mu.users++
		}
		waitQueueSize := client.mu.waitActiveTxns.size
		client.mu.Unlock()
		// Add to sharded map outside mu lock.
		client.addActiveTxn(op)
		// Update metrics after actual operation
		v2.TxnActiveQueueSizeGauge.Set(float64(client.atomic.activeTxnCount.Load()))
		v2.TxnWaitActiveQueueSizeGauge.Set(float64(waitQueueSize))
		return
	}

	op.reset.waiter = newActiveTxnWaiter()
	client.mu.waitActiveTxns.pushBack(op)
	activeCount := client.atomic.activeTxnCount.Load()
	waitQueueSize := client.mu.waitActiveTxns.size
	client.mu.Unlock()
	v2.TxnActiveQueueSizeGauge.Set(float64(activeCount))
	v2.TxnWaitActiveQueueSizeGauge.Set(float64(waitQueueSize))
}

func (client *txnClient) closeTxn(ctx context.Context, txnOp TxnOperator, event TxnEvent, value any) (err error) {
	txn := event.Txn
	key := string(txn.ID)

	// Normal closes skip client.mu here to avoid hot-path contention under
	// high-concurrency autocommit workloads. Only a genuine non-locally-aborted
	// invalid-CN commit enters markAllActiveTxnAborted, which installs the
	// admission barrier under client.mu before removing the trigger txn from
	// activeTxns so new admissions cannot slip past the fence before Resume.
	if moerr.IsMoErrCode(event.Err, moerr.ErrCannotCommitOnInvalidCN) &&
		!event.LocallyAborted {
		serviceID := txn.LockService
		if serviceID == "" && client.lockService != nil {
			serviceID = client.lockService.GetServiceID()
		}
		client.markAllActiveTxnAborted(abortObservation{
			err:          event.Err,
			triggerTxnID: hex.EncodeToString(txn.ID),
			serviceID:    serviceID,
		})
	}

	// Remove from sharded map after abort check
	op, ok := client.removeActiveTxn(key)

	client.mu.Lock()

	if ok {
		v2.TxnLifeCycleDurationHistogram.Observe(time.Since(op.reset.createAt).Seconds())

		if !op.opts.options.UserTxn() {
			v2.TxnActiveQueueSizeGauge.Set(float64(client.atomic.activeTxnCount.Load()))
			v2.TxnWaitActiveQueueSizeGauge.Set(float64(client.mu.waitActiveTxns.size))
			client.mu.Unlock()
			return
		}
		if op.reset.unknownCommitResolutionTransferred &&
			op.reset.unknownCommitResolved != nil {
			v2.TxnActiveQueueSizeGauge.Set(float64(client.atomic.activeTxnCount.Load()))
			v2.TxnWaitActiveQueueSizeGauge.Set(float64(client.mu.waitActiveTxns.size))
			client.mu.Unlock()
			return
		}
		toActivate := client.releaseUserTxnLocked()

		v2.TxnActiveQueueSizeGauge.Set(float64(client.atomic.activeTxnCount.Load()))
		v2.TxnWaitActiveQueueSizeGauge.Set(float64(client.mu.waitActiveTxns.size))
		client.mu.Unlock()

		client.activateWaitActiveTxns(toActivate)
		return
	}

	if ok = client.mu.waitActiveTxns.remove(txnOp.(*txnOperator)); ok {
		client.removeFromLeakCheck(txn.ID)
	} else if txnOp.(*txnOperator).reset.waiter != nil &&
		txnOp.(*txnOperator).reset.waiter.canceled() {
		// A promoter may have discarded a canceled queue entry before this
		// ClosedEvent acquired client.mu. No client ownership remains.
	} else if !client.isClosed() {
		client.logger.Warn("txn closed",
			zap.String("txn ID", hex.EncodeToString(txn.ID)),
			zap.String("stack", string(debug.Stack())))
	}

	v2.TxnActiveQueueSizeGauge.Set(float64(client.atomic.activeTxnCount.Load()))
	v2.TxnWaitActiveQueueSizeGauge.Set(float64(client.mu.waitActiveTxns.size))
	client.mu.Unlock()
	return
}

// releaseUnknownCommitAdmission returns the user transaction slot only after
// lockservice has reached terminal cleanup for an unknown Commit. Until then,
// the resolver-owned transaction remains covered by MaxActiveTxn backpressure.
func (client *txnClient) releaseUnknownCommitAdmission() {
	client.mu.Lock()
	toActivate := client.releaseUserTxnLocked()
	v2.TxnActiveQueueSizeGauge.Set(float64(client.atomic.activeTxnCount.Load()))
	v2.TxnWaitActiveQueueSizeGauge.Set(float64(client.mu.waitActiveTxns.size))
	client.mu.Unlock()

	client.activateWaitActiveTxns(toActivate)
}

func (client *txnClient) tryAcquireUnknownCommit() bool {
	select {
	case client.internalUnknownCommitC <- struct{}{}:
		return true
	default:
		return false
	}
}

func (client *txnClient) releaseInternalUnknownCommit() {
	select {
	case <-client.internalUnknownCommitC:
	default:
		panic("BUG: unknown commit admission released twice")
	}
}

func (client *txnClient) releaseUserTxnLocked() []*txnOperator {
	client.mu.users--
	if client.mu.users < 0 {
		panic("BUG: user txns < 0")
	}
	if client.isClosed() || client.mu.waitMarkAllActiveAbortedC != nil {
		return nil
	}
	return client.promoteWaitActiveTxnsLocked()
}

func (client *txnClient) promoteWaitActiveTxnsLocked() []*txnOperator {
	// Claim queued ownership before removing an operator from the queue.
	// Cancellation competes with this claim in activeTxnWaiter: if it wins,
	// the entry is discarded without reserving a user slot; if promotion wins,
	// the canceled creator cannot return until active publication.
	newCanAdded := client.maxActiveTxn - client.mu.users
	toActivate := client.claimWaitActiveOpsLocked(newCanAdded)
	// Readers assigned a snapshot while waiting must be visible in either
	// the queue or the shard, including between claim and notification.
	// Only promotion nests the shard lock under mu. Leak checking and
	// waiter callbacks stay outside both locks.
	for _, op := range toActivate {
		client.publishActiveTxn(op)
	}
	client.mu.users += len(toActivate)
	return toActivate
}

func (client *txnClient) activateWaitActiveTxns(ops []*txnOperator) {
	for _, op := range ops {
		client.addToLeakCheck(op)
		op.notifyActive()
	}
}

// claimWaitActiveOpsLocked consumes only the FIFO prefix needed for admission.
// Cancellation owns untouched suffix removal through ClosedEvent; neither path
// scans or locks unrelated waiters.
func (client *txnClient) claimWaitActiveOpsLocked(limit int) []*txnOperator {
	q := &client.mu.waitActiveTxns
	if limit <= 0 || q.size == 0 {
		return nil
	}
	capacity := min(limit, q.size)
	claimed := make([]*txnOperator, 0, capacity)
	for q.head != nil && len(claimed) < limit {
		op := q.head
		promoted := op.reset.waiter.claimPromotion()
		q.remove(op)
		if promoted {
			claimed = append(claimed, op)
		}
	}
	return claimed
}

func (client *txnClient) Pause() {
	client.mu.Lock()
	defer client.mu.Unlock()

	if !client.isClosed() && client.mu.state != paused {
		client.logger.Info("txn client status changed to paused")
		client.mu.state = paused
		client.mu.pausedC = make(chan struct{})
	}
}

func (client *txnClient) Resume() {
	client.mu.Lock()
	defer client.mu.Unlock()

	if !client.isClosed() && client.mu.state != normal {
		client.logger.Info("txn client status changed to normal")
		client.mu.state = normal
		if client.mu.pausedC != nil {
			close(client.mu.pausedC)
			client.mu.pausedC = nil
		}
	}
}

func (client *txnClient) startLeakChecker() {
	if client.leakChecker != nil {
		client.leakChecker.start()
	}
}

func (client *txnClient) addToLeakCheck(op *txnOperator) {
	if client.leakChecker != nil {
		client.leakChecker.txnOpened(op, op.reset.txnID, op.opts.options)
	}
}

func (client *txnClient) removeFromLeakCheck(id []byte) {
	if client.leakChecker != nil {
		client.leakChecker.txnClosed(id)
	}
}

func (client *txnClient) IterTxns(fn func(TxnOverview) bool) {
	ops := client.getAllTxnOperators()

	for _, op := range ops {
		if !fn(op.GetOverview()) {
			return
		}
	}
}

func (client *txnClient) IterTxnIDs(fn func([]byte) bool) {
	for i := range client.activeTxns {
		shard := &client.activeTxns[i]
		shard.RLock()
		ids := make([][]byte, 0, len(shard.txns))
		for txnID := range shard.txns {
			ids = append(ids, []byte(txnID))
		}
		shard.RUnlock()

		for _, txnID := range ids {
			if !fn(txnID) {
				return
			}
		}
	}

	client.mu.RLock()
	waitActiveTxnIDs := make([][]byte, 0, client.mu.waitActiveTxns.size)
	for op := client.mu.waitActiveTxns.head; op != nil; op = op.reset.waiter.next {
		waitActiveTxnIDs = append(waitActiveTxnIDs, append([]byte(nil), op.reset.txnID...))
	}
	client.mu.RUnlock()
	for _, txnID := range waitActiveTxnIDs {
		if !fn(txnID) {
			return
		}
	}
}

func (client *txnClient) getAllTxnOperators() []*txnOperator {
	// Collect from sharded map
	ops := client.collectActiveTxns()

	// Also include waiting txns
	client.mu.RLock()
	ops = client.mu.waitActiveTxns.appendTo(ops)
	client.mu.RUnlock()

	return ops
}

// Snapshot only metadata under the existing shutdown gate. Admission waits and
// operator locks remain outside it; a later Close is checked by doCreateTxn.
func (client *txnClient) snapshotTxnMeta() (txn.TxnMeta, error) {
	client.lifecycle.gate.RLock()
	defer client.lifecycle.gate.RUnlock()
	if client.isClosed() {
		return txn.TxnMeta{}, moerr.NewClientClosedNoCtx()
	}
	return client.newTxnMeta(), nil
}

func (client *txnClient) newTxnMeta() txn.TxnMeta {
	txnMeta := txn.TxnMeta{}
	txnMeta.ID = client.generator.Generate()
	txnMeta.Mode = client.getTxnMode()
	txnMeta.Isolation = client.getTxnIsolation()
	if client.lockService != nil {
		txnMeta.LockService = client.lockService.GetServiceID()
	}
	return txnMeta
}

func (client *txnClient) getTxnOptions(
	options []TxnOption,
) []TxnOption {
	options = append(options,
		WithTxnCNCoordinator(),
		WithTxnLockService(client.lockService))
	if client.enableCheckDup {
		options = append(options, WithTxnEnableCheckDup())
	}
	return options
}

func (client *txnClient) markAllActiveTxnAborted(observations ...abortObservation) {
	observation := abortObservation{err: moerr.NewCannotCommitOnInvalidCNNoCtx()}
	if len(observations) > 0 {
		observation = observations[0]
	}

	client.mu.Lock()
	if observation.at.IsZero() {
		now := time.Now()
		if !client.mu.lastAdmittedAt.IsZero() && !now.After(client.mu.lastAdmittedAt) {
			now = client.mu.lastAdmittedAt.Add(time.Nanosecond)
		}
		if !client.mu.handledAbortAt.IsZero() && !now.After(client.mu.handledAbortAt) {
			now = client.mu.handledAbortAt.Add(time.Nanosecond)
		}
		observation.at = now
	}
	for {
		latest := client.atomic.latestAbortObservation.Load()
		if latest != nil && !latest.at.Before(observation.at) {
			break
		}
		candidate := observation
		if client.atomic.latestAbortObservation.CompareAndSwap(latest, &candidate) {
			break
		}
	}
	latest := client.atomic.latestAbortObservation.Load()
	if latest != nil && latest.at.After(client.mu.lastAbortCutoff) {
		client.mu.lastAbortCutoff = latest.at
	}
	if !client.isClosed() &&
		client.stopper != nil &&
		client.abortC != nil &&
		client.mu.waitMarkAllActiveAbortedC == nil &&
		latest != nil && latest.at.After(client.mu.handledAbortAt) {
		client.mu.waitMarkAllActiveAbortedC = make(chan struct{})
	}
	client.mu.Unlock()

	select {
	case client.abortC <- struct{}{}:
	default:
	}
}

func (client *txnClient) handleMarkActiveTxnAborted(
	ctx context.Context,
) {
	defer client.logger.InfoAction("mark active txn aborted task")()

	for {
		select {
		case <-ctx.Done():
			return
		case <-client.abortC:
			client.drainAbortObservations(ctx)
		}
	}
}

func (client *txnClient) clearAbortBarrierLocked(barrier chan struct{}) []*txnOperator {
	if client.mu.waitMarkAllActiveAbortedC != barrier {
		return nil
	}
	close(barrier)
	client.mu.waitMarkAllActiveAbortedC = nil
	if client.isClosed() {
		return nil
	}
	toActivate := client.promoteWaitActiveTxnsLocked()
	v2.TxnActiveQueueSizeGauge.Set(float64(client.atomic.activeTxnCount.Load()))
	v2.TxnWaitActiveQueueSizeGauge.Set(float64(client.mu.waitActiveTxns.size))
	return toActivate
}

func (client *txnClient) drainAbortObservations(ctx context.Context) {
	client.mu.Lock()
	barrier := client.mu.waitMarkAllActiveAbortedC
	latest := client.atomic.latestAbortObservation.Load()
	if latest == nil || !latest.at.After(client.mu.handledAbortAt) {
		var toActivate []*txnOperator
		if barrier != nil {
			toActivate = client.clearAbortBarrierLocked(barrier)
		}
		client.mu.Unlock()
		client.activateWaitActiveTxns(toActivate)
		return
	}
	if barrier == nil {
		barrier = make(chan struct{})
		client.mu.waitMarkAllActiveAbortedC = barrier
	}
	observation := *latest
	client.mu.Unlock()

	defer func() {
		var toActivate []*txnOperator
		client.mu.Lock()
		if client.mu.waitMarkAllActiveAbortedC == barrier {
			toActivate = client.clearAbortBarrierLocked(barrier)
		}
		client.mu.Unlock()
		client.activateWaitActiveTxns(toActivate)
	}()

	for {
		generations := client.collectActiveTxnGenerationsBefore(observation.at)
		abortedCount := 0
		affected := make([]string, 0, 16)
		for len(generations) > 0 {
			pending := generations[:0]
			for _, generation := range generations {
				marked, retry := generation.tryMarkAborted(observation.err)
				if retry {
					pending = append(pending, generation)
				}
				if marked {
					abortedCount++
					if len(affected) < 16 {
						affected = append(affected, hex.EncodeToString([]byte(generation.txnID)))
					}
				}
			}
			generations = pending
			if len(pending) > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Millisecond):
				}
			}
		}
		fields := []zap.Field{
			zap.String("serviceID", observation.serviceID),
			zap.String("triggerTxnID", observation.triggerTxnID),
			zap.Time("cutoff", observation.at),
			zap.Int("abortedCount", abortedCount),
			zap.Strings("affectedTxnIDs", affected),
		}
		if observation.err != nil {
			fields = append(fields, zap.String("reason", observation.err.Error()))
		}
		client.logger.Warn("mark active transactions aborted", fields...)

		// Absorb concurrent invalid-CN observations recorded while this barrier
		// was draining pending commits before issuing Resume, avoiding a redundant
		// second Resume wave from the same fence epoch.
		client.mu.Lock()
		if observation.at.After(client.mu.handledAbortAt) {
			client.mu.handledAbortAt = observation.at
		}
		if newer := client.atomic.latestAbortObservation.Load(); newer != nil &&
			newer.at.After(client.mu.handledAbortAt) {
			observation = *newer
			client.mu.Unlock()
			continue
		}
		client.mu.Unlock()

		if service, ok := client.lockService.(lockservice.ResumeLockService); ok {
			if err := service.Resume(); err != nil {
				client.logger.Error("resume lock service failed", zap.Error(err))
			}
		}

		client.mu.Lock()
		next := client.atomic.latestAbortObservation.Load()
		if next == nil || !next.at.After(client.mu.handledAbortAt) {
			toActivate := client.clearAbortBarrierLocked(barrier)
			client.mu.Unlock()
			client.activateWaitActiveTxns(toActivate)
			return
		}
		observation = *next
		client.mu.Unlock()
	}
}

func (client *txnClient) waitMarkAllActiveAbortedLocked(ctx context.Context) error {
	for client.mu.waitMarkAllActiveAbortedC != nil {
		c := client.mu.waitMarkAllActiveAbortedC
		closedC := client.lifecycle.closedC
		client.mu.Unlock()
		select {
		case <-c:
		case <-ctx.Done():
			client.mu.Lock()
			return ctx.Err()
		case <-closedC:
			client.mu.Lock()
			return moerr.NewClientClosedNoCtx()
		}
		client.mu.Lock()
		// The worker clears this field under client.mu immediately after closing
		// the channel. Clearing the same stale channel here also keeps this helper
		// safe for callers that only signal completion by closing it.
		if client.mu.waitMarkAllActiveAbortedC == c {
			client.mu.waitMarkAllActiveAbortedC = nil
		}
	}
	return nil
}
