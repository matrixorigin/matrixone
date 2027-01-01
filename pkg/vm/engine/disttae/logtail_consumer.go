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

package disttae

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fagongzi/goetty/v2"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	taeLogtail "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail/service"
)

const (
	// reconnection related constants.
	// maxTimeToWaitServerResponse : max time to wait for server response. if time exceed, do reconnection.
	// retryReconnect : if reconnect tn failed. push client will retry after time retryReconnect.
	maxTimeToWaitServerResponse = 60 * time.Second
	retryReconnect              = 20 * time.Millisecond

	// push client related constants.
	// maxSubscribeRequestPerSecond : max number of subscribe request we allowed per second.
	maxSubscribeRequestPerSecond = 10000

	// subscribe related constants.
	// periodToCheckTableSubscribeSucceed : check table subscribe status period after push client send a subscribe request.
	// maxTimeToCheckTableSubscribeSucceed : max time to wait for table subscribe succeed. if time exceed, return error.
	periodToCheckTableSubscribeSucceed  = 1 * time.Millisecond
	maxTimeToCheckTableSubscribeSucceed = 30 * time.Second
	maxCheckRangeTableSubscribeSucceed  = int(maxTimeToCheckTableSubscribeSucceed / periodToCheckTableSubscribeSucceed)

	// unsubscribe process related constants.
	// A table that was unused for the configured time is unsubscribed. If the
	// tables need more memory than the budget, the least recently used ones are
	// unsubscribed after subscriptionMinIdle.
	defaultUnsubscribeIdleTime = 1 * time.Hour
	subscriptionMinIdle        = 30 * time.Second
	// accessTimePrecision limits how often a query writes the access time.
	accessTimePrecision = 10 * time.Second

	// gc blocks and BlockIndexByTSEntry in partition state
	gcPartitionStateTimer = 1 * time.Hour

	// log tail consumer related constants.
	// if buffer is almost full (percent > consumerWarningPercent, we will send a message to log.
	consumerNumber         = 4
	consumerBufferLength   = 8192
	consumerWarningPercent = 0.9

	defaultRPCReadTimeout = time.Second * 30

	logTag = "[logtail-consumer]"
)

type SubscribeState int32

const (
	InvalidSubState SubscribeState = iota
	Subscribing
	SubRspReceived
	Subscribed
	Unsubscribing
	Unsubscribed
	SubRspTableNotExist
	subscriptionFailed // only visible to waiters on a detached attempt

	FakeLogtailServerAddress = "fake address for ut"
)

var (
	unsubscribeProcessTicker = 20 * time.Second
	gcPartitionStateTicker   = 20 * time.Minute
	gcSnapshotTicker         = 20 * time.Minute // snapshot GC interval

	defaultGetLogTailAddrTimeoutDuration = time.Minute * 10
	defaultServerTimeout                 = time.Minute * 10
	defaultDialServerTimeout             = time.Second * 3
	defaultDialServerInterval            = 20 * time.Millisecond

	eventLogtailReadBarrierReconnectRetry = logutil.Event{
		Name:    "disttae.logtail.read_barrier.reconnect_retry",
		Message: "logtail read barrier waiting for reconnected stream",
	}
)

// PushClient is a structure responsible for all operations related to the log tail push model.
// It provides the following methods:
//
//		-----------------------------------------------------------------------------------------------------
//		 1. checkTxnTimeIsLegal : block the process until we have received enough log tail (T_log >= T_txn)
//		 2. TryToSubscribeTable : block the process until we subscribed a table succeed.
//		 3. subscribeTable	   : send a table subscribe request to service.
//		 4. subSysTables : subscribe mo_databases, mo_tables, mo_columns
//		 5. receiveTableLogTailContinuously   : start (1 + consumerNumber) routine to receive log tail from service.
//
//	 Watch out for the following points:
//		 1. if we want to lock both subscriber and subscribed, we should lock subscriber first.
//		-----------------------------------------------------------------------------------------------------
type PushClient struct {
	serviceID string
	// Responsible for sending subscription / unsubscription requests to the service
	// and receiving the log tail from service.
	subscriber *logTailSubscriber

	// Record the timestamp of last log received by CN.
	receivedLogTailTime syncLogTailTimestamp
	dca                 delayedCacheApply

	// Record the subscription status of a tables.
	subscribed subscribedTable
	// checkpointReplay lets one background job at a time replay a checkpoint, so a
	// job that subscribes to many tables does not delay queries. Queries do not
	// wait for it. Initialized under subscribed.rw and retained across reconnects.
	checkpointReplay chan struct{}
	// tableReplays has the tables whose checkpoint is replayed now. Only one replay
	// of a table runs at a time. Protected by subscribed.rw, but the lock is not
	// held over I/O.
	tableReplays map[uint64]*tableReplay

	// timestampWaiter is used to notify the latest commit timestamp
	timestampWaiter client.TimestampWaiter

	// connectC is the channel which is used to control the connection
	// flow.
	connector *connector

	// initialized is true means that it is not the first time to init push client.
	initialized bool

	mu struct {
		sync.Mutex
		paused bool
	}
	// pauseC is the channel used to control whether the receiver is paused.
	pauseC  chan bool
	resumeC chan chan struct{}

	consumeErrC chan error
	receiver    []*routineController
	eng         *Engine

	LogtailRPCClientFactory func(context.Context, string, string, morpc.RPCClient) (morpc.RPCClient, morpc.Stream, error)

	reconnectHandler func()

	lifecycleMu sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	closeOnce   sync.Once
	closeErr    error
	closed      atomic.Bool
	wg          sync.WaitGroup
}

type delayedCacheApply struct {
	// replayCatalogCache and consumeEntry may be called concurrently.
	// In consumeEntry, update logtail entries of the three tables should be applied to the catalog cache AFTER
	// replayCatalogCache is finished.
	// Note: Do not let consumeEntry wait for replayCatalogCache
	// because replayCatalogCache will be wating for consumeEntry's goroutine to change subcribing status.

	// Consider the lock contention:
	// consumeEntry handling the three tables will run on a single goroutine,
	// and on the other goroutine, replayCatalogCache will attempt to acquire the lock only once.
	// Therefore, the lock contention is not serious.
	sync.Mutex
	replayed bool
	flist    []func()
}

func (c *PushClient) dcaReset() {
	c.dca.Lock()
	defer c.dca.Unlock()
	c.dca.replayed = false
	c.dca.flist = nil
}

func (c *PushClient) dcaTryDelay(isSub bool, f func()) (delayed bool) {
	c.dca.Lock()
	defer c.dca.Unlock()
	if c.dca.replayed {
		// replay finished, no need to delay
		return false
	}
	if isSub {
		return true
	}
	c.dca.flist = append(c.dca.flist, f)
	return true
}

// dcaTryDelayEntry is dcaTryDelay for applying e to cache. A delayed entry
// outlives the response's receive buffer, which the client reuses, so it
// keeps a detached copy of its batch.
func (c *PushClient) dcaTryDelayEntry(isSub bool, cache *cache.CatalogCache, e *api.Entry) (delayed bool) {
	c.dca.Lock()
	defer c.dca.Unlock()
	if c.dca.replayed {
		return false
	}
	if isSub {
		return true
	}
	owned := *e
	owned.Bat = e.Bat.Detach()
	c.dca.flist = append(c.dca.flist, func() { applyToCatalogCache(cache, &owned) })
	return true
}

// detachTableLogtail gives tail's entries batches of their own. A table's
// logtail is detached before it is queued to a consumer routine: the
// response's receive buffer is reused once dispatch returns.
func detachTableLogtail(tail *logtail.TableLogtail) {
	for i := range tail.Commands {
		tail.Commands[i].Bat = tail.Commands[i].Bat.Detach()
	}
}

func (c *PushClient) dcaConfirmAndApply() {
	c.dca.Lock()
	defer c.dca.Unlock()
	c.dca.replayed = true
	for _, f := range c.dca.flist {
		f()
	}
	c.dca.flist = nil
}

type State struct {
	LatestTS  timestamp.Timestamp
	SubTables map[uint64]SubTableStatus
}

func (c *PushClient) LatestLogtailAppliedTime() timestamp.Timestamp {
	return c.receivedLogTailTime.getTimestamp()
}

func (c *PushClient) latestLogtailAdmissionTime() timestamp.Timestamp {
	// Reconnect resets the apply frontier under the subscription lock. A
	// watermark probe must not wait for that stream to become ready.
	if !c.receivedLogTailTime.ready.Load() || !c.subscribed.rw.TryRLock() {
		return timestamp.Timestamp{}
	}
	defer c.subscribed.rw.RUnlock()
	applied := c.LatestLogtailAppliedTime()
	// The waiter publishes asynchronously and retains its last value across
	// reconnects. A usable frontier must satisfy both sides in this stream.
	published := c.timestampWaiter.LatestTS()
	if !c.receivedLogTailTime.ready.Load() {
		return timestamp.Timestamp{}
	}
	if published.Less(applied) {
		return published
	}
	return applied
}

// AcquireLogtailReadBarrier obtains a TN-ordered publication frontier and
// waits until the normal CN logtail apply pipeline reaches it. It does not
// bypass, duplicate, or special-case catalog application.
func (c *PushClient) AcquireLogtailReadBarrier(
	ctx context.Context,
) (timestamp.Timestamp, error) {
	c.lifecycleMu.Lock()
	ownerCtx := c.ctx
	subscriber := c.subscriber
	closed := c.closed.Load()
	c.lifecycleMu.Unlock()
	if closed {
		return timestamp.Timestamp{}, context.Canceled
	}
	if subscriber == nil {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "logtail subscriber is not initialized")
	}
	// Reconnect may replace a transport while this caller is waiting. Keep
	// the read bounded by both the request and the existing PushClient owner.
	if ownerCtx != nil {
		barrierCtx, cancel := context.WithCancelCause(ctx)
		stop := context.AfterFunc(ownerCtx, func() { cancel(context.Cause(ownerCtx)) })
		defer cancel(context.Canceled)
		defer stop()
		if ownerCtx.Err() != nil {
			cancel(context.Cause(ownerCtx))
		}
		ctx = barrierCtx
	}
	return acquireAppliedLogtailReadBarrier(
		ctx, c.timestampWaiter, subscriber.readBarrier,
	)
}

func acquireAppliedLogtailReadBarrier(
	ctx context.Context,
	timestampWaiter client.TimestampWaiter,
	readBarrier func(context.Context) (timestamp.Timestamp, error),
) (timestamp.Timestamp, error) {
	if timestampWaiter == nil {
		return timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "logtail timestamp waiter is not initialized")
	}
	frontier, err := readBarrier(ctx)
	if err != nil {
		return timestamp.Timestamp{}, moerr.AttachCause(ctx, err)
	}
	applied, err := timestampWaiter.GetTimestamp(ctx, frontier)
	if err != nil {
		return timestamp.Timestamp{}, moerr.AttachCause(ctx, err)
	}
	if applied.Less(frontier) {
		return timestamp.Timestamp{}, moerr.NewInternalErrorf(
			ctx,
			"logtail waiter returned %s before read barrier %s",
			applied.DebugString(), frontier.DebugString(),
		)
	}
	return frontier, nil
}

func (c *PushClient) GetState() State {
	c.subscribed.rw.RLock()
	defer c.subscribed.rw.RUnlock()
	subTables := make(map[uint64]SubTableStatus, len(c.subscribed.m))
	for k, ent := range c.subscribed.m {
		subTables[k] = SubTableStatus{
			DBID:       ent.dbID,
			SubState:   ent.state,
			LatestTime: time.Unix(0, ent.lastTs.Load()),
		}
	}
	return State{
		LatestTS:  c.receivedLogTailTime.getTimestamp(),
		SubTables: subTables,
	}
}

// Only used for ut
func (c *PushClient) SetSubscribeState(dbId, tblId uint64, state SubscribeState) {
	c.subscribed.rw.Lock()
	defer c.subscribed.rw.Unlock()
	ent := &subEntry{
		dbID:  dbId,
		state: state,
	}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[tblId] = ent
}

func (c *PushClient) IsSubscriberReady() bool {
	return c.subscriber.ready()
}

func (c *PushClient) IsSubscribed(tblId uint64) bool {
	c.subscribed.rw.RLock()
	defer c.subscribed.rw.RUnlock()
	if _, ok := c.subscribed.m[tblId]; ok {
		return true
	}
	return false
}

func (c *PushClient) start(ctx context.Context) context.Context {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.ctx != nil {
		return c.ctx
	}
	c.ctx, c.cancel = context.WithCancel(ctx)
	if c.closed.Load() {
		c.cancel()
	}
	return c.ctx
}

func (c *PushClient) runOwned(fn func()) bool {
	c.lifecycleMu.Lock()
	if c.closed.Load() {
		c.lifecycleMu.Unlock()
		return false
	}
	c.wg.Add(1)
	c.lifecycleMu.Unlock()
	go func() {
		defer c.wg.Done()
		fn()
	}()
	return true
}

type connector struct {
	first  atomic.Bool
	signal chan struct{}
	// Closed once by connect after the first successful catalog replay. A
	// receiver paused during that replay must then request ordinary recovery.
	firstReplayDone chan struct{}

	client *PushClient
	engine *Engine
}

func newConnector(c *PushClient, e *Engine) *connector {
	co := &connector{
		signal:          make(chan struct{}, 10),
		firstReplayDone: make(chan struct{}),
		client:          c,
		engine:          e,
	}
	co.first.Store(true)
	return co
}

func (c *connector) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			logutil.Info("logtail.consumer.stopped")
			return

		case <-c.signal:
			c.client.connect(ctx, c.engine)
		}
	}
}

func (c *PushClient) init(
	ctx context.Context,
	serviceAddr string,
	timestampWaiter client.TimestampWaiter,
	e *Engine,
) error {
	c.lifecycleMu.Lock()
	if c.closed.Load() {
		c.lifecycleMu.Unlock()
		return context.Canceled
	}
	c.wg.Add(1)
	if c.subscriber == nil {
		c.subscriber = newLogTailSubscriber()
	}
	c.lifecycleMu.Unlock()
	defer c.wg.Done()

	c.serviceID = e.GetService()
	if !c.initialized {
		// The waiter belongs to the PushClient generation, not to an individual
		// transport connection. Reconnect reuses it and must not race barrier
		// callers by rewriting the same field.
		c.timestampWaiter = timestampWaiter
	}

	// lock all.
	// release subscribed lock when init finished.
	// release subscriber lock when we received enough response from service.
	c.receivedLogTailTime.ready.Store(false)
	c.dca = delayedCacheApply{}
	c.subscriber.setNotReady()
	c.subscribed.rw.Lock()
	defer func() {
		c.subscribed.rw.Unlock()
	}()

	c.receivedLogTailTime.initLogTailTimestamp(timestampWaiter)
	c.subscribed.m = make(map[uint64]*subEntry)
	c.subscribed.missing = nil

	if !c.initialized {
		c.connector = newConnector(c, e)
		c.receiver = make([]*routineController, consumerNumber)
		c.consumeErrC = make(chan error, consumerNumber)
		c.pauseC = make(chan bool, 1)
		c.resumeC = make(chan chan struct{})
	}
	c.initialized = true

	err := c.subscriber.init(
		ctx,
		e.GetService(),
		serviceAddr,
		c.LogtailRPCClientFactory,
	)
	if err != nil {
		return err
	}
	if c.closed.Load() {
		_ = c.subscriber.closeClient()
		return context.Canceled
	}
	return nil
}

func (c *PushClient) SetReconnectHandler(handler func()) {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	c.reconnectHandler = handler
}

func (c *PushClient) notifyReconnect() {
	c.lifecycleMu.Lock()
	handler := c.reconnectHandler
	c.lifecycleMu.Unlock()
	if handler != nil {
		handler()
	}
}

func (c *PushClient) validLogTailMustApplied(snapshotTS timestamp.Timestamp) {
	// If the client is not ready, do not check. There is another checking logic
	// before create a new transaction, so we do not need to check here if it
	// is not ready yet.
	if !c.receivedLogTailTime.ready.Load() {
		return
	}

	// At the time of transaction creation, a ts is obtained as the start timestamp of the transaction.
	// To ensure that the complete data is visible at the start of the transaction, the logtail of
	// all < snapshot ts is waited until it is applied when the transaction is created inside the txn client.
	//
	// Inside the txn client, there is a waiter waiting for the LogTail to be applied, which will continuously
	// receive the ts applied by the PushClient, and then the transaction will use the maximum applied LogTail
	// ts currently received + 1 as the transaction's snapshot ts to ensure that the transaction can see the
	// log tails corresponding to the max(applied log tail ts in txn client).
	//
	// So here we need to use snapshotTS.Prev() to check.
	recTS := c.receivedLogTailTime.getTimestamp()
	if snapshotTS.Prev().LessEq(recTS) {
		return
	}

	// If reconnect, receivedLogTailTime will reset. But latestAppliedLogTailTS is always keep the latest applied
	// logtail ts.
	ts := c.receivedLogTailTime.latestAppliedLogTailTS.Load()
	if ts != nil && ts.GreaterEq(snapshotTS.Prev()) {
		return
	}
	panic(fmt.Sprintf("BUG: all log tail must be applied before %s, received applied %s, last applied %+v",
		snapshotTS.Prev().DebugString(),
		recTS.DebugString(),
		ts))
}

func (c *PushClient) canServeTableSnapshot(
	dbId, tblId uint64,
	ps *logtailreplay.PartitionState,
	snapshot timestamp.Timestamp,
) bool {
	canServe, _ := c.canServeTableSnapshotNoWait(dbId, tblId, ps, snapshot)
	return canServe
}

func (c *PushClient) waitCanServeTableSnapshot(
	ctx context.Context,
	accId, dbId, tblId uint64,
	ps *logtailreplay.PartitionState,
	pending bool,
	snapshot timestamp.Timestamp,
) (*logtailreplay.PartitionState, bool, error) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for {
		canServe, needWait := canServeTableSnapshotWithPending(ps, snapshot, pending)
		if canServe || !needWait {
			return ps, canServe, nil
		}

		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-ticker.C:
			ps, pending = c.getSubscribedSnapshotAndPending(ctx, accId, dbId, tblId)
		}
	}
}

func (c *PushClient) canServeTableSnapshotNoWait(
	dbId, tblId uint64,
	ps *logtailreplay.PartitionState,
	snapshot timestamp.Timestamp,
) (canServe bool, needWait bool) {
	return canServeTableSnapshotWithPending(
		ps,
		snapshot,
		c.subscribed.hasPendingUpdate(dbId, tblId),
	)
}

func canServeTableSnapshotWithPending(
	ps *logtailreplay.PartitionState,
	snapshot timestamp.Timestamp,
	pending bool,
) (canServe bool, needWait bool) {
	snapshotTS := types.TimestampToTS(snapshot)
	if ps == nil || !ps.CanServe(snapshotTS) {
		return false, false
	}
	if snapshot.IsEmpty() {
		return true, false
	}

	visibleTS := types.TimestampToTS(snapshot.Prev())
	appliedTo := ps.GetAppliedTo()
	if !appliedTo.IsEmpty() && appliedTo.GE(&visibleTS) {
		return true, false
	}

	// If no update for this table is queued or being applied, the global
	// logtail waiter already proves this snapshot is within the CN applied
	// waterline. Only block the latest-state fast path when this table has a
	// known pending update and the current state has not applied up to the
	// statement snapshot yet.
	if pending {
		return false, true
	}
	return true, false
}

func (c *PushClient) toSubscribeTable(
	ctx context.Context,
	accId uint64,
	tableID uint64,
	tableName string,
	dbID uint64,
	dbName string,
	pendingOut ...*bool,
) (ps *logtailreplay.PartitionState, err error) {
	return c.toSubscribeTableWithAccessTime(ctx, accId, tableID, tableName, dbID, dbName, nil, pendingOut...)
}

// subscribeForJob returns the state of a table for a background job. It is not a
// use of the table and never changes its access time, so a subscription that only
// a job needed ends at the next sweep.
func (c *PushClient) subscribeForJob(
	ctx context.Context,
	accId, tableID uint64,
	tableName string,
	dbID uint64,
	dbName string,
) (*logtailreplay.PartitionState, error) {
	return c.subscribeTable(ctx, accId, tableID, tableName, dbID, dbName, false, nil, nil)
}

// accessTime is a caller-local idle-GC bookkeeping sample shared only across
// consecutive warm reads. It has no role in snapshot visibility or readiness.
func (c *PushClient) toSubscribeTableWithAccessTime(
	ctx context.Context,
	accId, tableID uint64,
	tableName string,
	dbID uint64,
	dbName string,
	accessTime *int64,
	pendingOut ...*bool,
) (ps *logtailreplay.PartitionState, err error) {
	var pending *bool
	if len(pendingOut) > 0 {
		pending = pendingOut[0]
	}
	return c.subscribeTable(ctx, accId, tableID, tableName, dbID, dbName, true, accessTime, pending)
}

// subscribeTable subscribes a table if needed and returns its state. isUse is
// false for a background job, which must not change the access time.
func (c *PushClient) subscribeTable(
	ctx context.Context,
	accId, tableID uint64,
	tableName string,
	dbID uint64,
	dbName string,
	isUse bool,
	accessTime *int64,
	pending *bool,
) (ps *logtailreplay.PartitionState, err error) {
	var (
		skip           bool
		state          SubscribeState
		injected       bool
		initialPending bool
	)

	if injected, _ = objectio.LogCNSubscribeTableFailInjected(
		dbName, tableName,
	); injected {
		return nil,
			moerr.NewInternalErrorNoCtx("injected subscribe table err")
	}

	if ps, skip, _, initialPending = c.subscribedSnapshot(ctx, accId, dbID, tableID, isUse, accessTime); skip {
		if pending != nil {
			*pending = initialPending
		}
		return ps, nil
	}
	if c.isDropped(accId, dbID, tableID) {
		return nil, moerr.NewNoSuchTable(ctx, fmt.Sprintf("%s(%d)", dbName, dbID), fmt.Sprintf("%s(%d)", tableName, tableID))
	}
	if accessTime != nil {
		// Cold/waiting paths sample their own current time below. The next warm
		// access must not inherit a value from before that potentially long wait.
		*accessTime = 0
	}
	var attempt *subEntry
	state = Unsubscribed
	for {
		if isUse && attempt != nil {
			// The subscription may belong to a job, and must outlive its sweep.
			attempt.touch(time.Now().UnixNano())
		}
		switch state {
		case Unsubscribed:
			state, attempt, err = c.toSubIfUnsubscribedAttempt(ctx, accId, dbID, tableID)
		case Subscribing, Unsubscribing:
			state, attempt, err = c.waitForSubscriptionChange(ctx, accId, dbID, tableID, state, attempt)
		case SubRspReceived:
			state, err = c.replayObservedCheckpoint(ctx, accId, tableID, tableName, dbID, dbName, isUse, attempt)
			if state != Subscribed && state != Unsubscribing {
				// A reconnect or another waiter retired this entry during replay.
				// Rejoin before acting on a different subscription.
				state = Unsubscribed
			}
		case SubRspTableNotExist:
			c.subscribed.clearMissingTable(tableID, attempt)
			return nil, moerr.NewNoSuchTable(ctx, fmt.Sprintf("%s(%d)", dbName, dbID), fmt.Sprintf("%s(%d)", tableName, tableID))
		case Subscribed:
			ps, _, _, initialPending = c.subscribedSnapshot(ctx, accId, dbID, tableID, isUse, nil)
			if ps == nil {
				// Reconnect can replace the entry before the snapshot.
				state = Unsubscribed
				continue
			}
			if pending != nil {
				*pending = initialPending
			}
			logutil.Info(
				fmt.Sprintf("%s-subscribe-ok", logTag),
				zap.Uint64("table-id", tableID),
				zap.String("table-name", tableName),
				zap.Uint64("db-id", dbID),
				zap.String("ps", fmt.Sprintf("%p", ps)),
			)
			return ps, nil
		default:
			return nil, moerr.NewInternalErrorf(ctx, "invalid subscription state %d for table %d", state, tableID)
		}
		if err != nil {
			return nil, err
		}
	}
}

// TryToSubscribeTable subscribe a table and block until subscribe succeed.
func (c *PushClient) TryToSubscribeTable(
	ctx context.Context,
	accId, dbId, tblId uint64,
	dbName, tblName string,
) (err error) {
	_, err = c.toSubscribeTable(ctx, accId, tblId, tblName, dbId, dbName)
	return
}

// forcedSubscribeTable subscribes system tables before the subscriber is ready.
func (c *PushClient) forcedSubscribeTable(
	ctx context.Context,
	dbId, tblId uint64) error {
	// Subscribe only enqueues the request. Watch the same stream for an
	// asynchronous send failure without consuming the connector's retry signal.
	peer := c.subscriber.client()
	if peer == nil {
		return moerr.NewStreamClosedNoCtx()
	}
	if err := peer.Subscribe(ctx, api.TableID{DbId: dbId, TbId: tblId}); err != nil {
		return moerr.AttachCause(ctx, err)
	}
	ticker := time.NewTicker(periodToCheckTableSubscribeSucceed)
	defer ticker.Stop()

	for i := 0; i < maxCheckRangeTableSubscribeSucceed; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-peer.Done():
			return moerr.NewStreamClosedNoCtx()
		case <-peer.Broken():
			return moerr.NewStreamClosedNoCtx()
		case <-ticker.C:
		}
		if !c.subscribed.isSubscribed(dbId, tblId) {
			continue
		}
		// A tick can win the select concurrently with stream failure.
		if c.subscriber.client() != peer {
			return moerr.NewStreamClosedNoCtx()
		}
		select {
		case <-peer.Done():
			return moerr.NewStreamClosedNoCtx()
		case <-peer.Broken():
			return moerr.NewStreamClosedNoCtx()
		default:
			return ctx.Err()
		}
	}
	return moerr.NewInternalError(ctx, "forced subscribe table timeout")
}

func (c *PushClient) subSysTables(ctx context.Context) error {
	if enabled, p := objectio.CNSubSysErrInjected(); enabled && rand.Intn(100000) < p {
		return moerr.NewInternalError(ctx, "FIND_TABLE sub sys error injected")
	}
	// push subscription to Table `mo_database`, `mo_table`, `mo_column` of mo_catalog.
	databaseId := uint64(catalog.MO_CATALOG_ID)
	tableIds := []uint64{catalog.MO_DATABASE_ID, catalog.MO_TABLES_ID, catalog.MO_COLUMNS_ID}

	var err error
	for _, ti := range tableIds {
		err = c.forcedSubscribeTable(ctx, databaseId, ti)
		if err != nil {
			break
		}
	}

	if err != nil {
		logutil.Error(
			"logtail.consumer.connect.to.tn.logtail.server.failed",
			zap.String("service", c.serviceID),
			zap.Error(err),
		)
	}
	return err
}

func (c *PushClient) pause(s bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mu.paused {
		return
	}
	// Note
	// If subSysTables fails to send a successful request, receiveLogtails will receive nothing until the context is done. In this case, we attempt to stop the receiveLogtails goroutine immediately.
	// The break signal left in the channel will interrupt the normal receiving process, but this is not an issue because reconnecting will create a new channel.
	if c.subscriber != nil {
		c.subscriber.breakoutReceive()
	}
	select {
	case c.pauseC <- s:
		c.mu.paused = true
	default:
		logutil.Info("logtail.consumer.already.set.to.pause")
	}
}

// resume waits until the receiver has accepted this recovery. The connector is
// the only caller; a wakeup must not be lost before the receiver starts waiting.
func (c *PushClient) resume(ctx context.Context) bool {
	c.mu.Lock()
	paused := c.mu.paused
	c.mu.Unlock()
	if !paused {
		return ctx.Err() == nil
	}
	ack := make(chan struct{})
	select {
	case c.resumeC <- ack:
	case <-ctx.Done():
		return false
	}
	select {
	case <-ack:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

func (c *PushClient) receiveOneLogtail(ctx context.Context, e *Engine) error {
	ctx, cancel := context.WithTimeoutCause(ctx, maxTimeToWaitServerResponse, moerr.CauseReceiveOneLogtail)
	defer cancel()

	// Client receives one logtail counter.
	defer v2.LogTailClientReceiveCounter.Add(1)

	if enabled, p := objectio.CNRecvErrInjected(); enabled && rand.Intn(100000) < p {
		return moerr.NewInternalError(ctx, "FIND_TABLE random error")
	}

	resp := c.subscriber.receiveResponse(ctx)
	if resp.err != nil {
		resp.err = moerr.AttachCause(ctx, resp.err)
		// POSSIBLE ERROR: context deadline exceeded, rpc closed, decode error.
		logutil.Error(
			"logtail.consumer.receive.error.from.logtail.client",
			zap.Error(resp.err),
		)
		return resp.err
	}
	// Dispatch either consumes the response's batches here or queues
	// detached copies of them, so the receive buffer is reused afterwards.
	defer resp.response.Release()

	receiveAt := time.Now()
	v2.LogtailTotalReceivedCounter.Inc()
	if res := resp.response.GetSubscribeResponse(); res != nil { // consume subscribe response
		v2.LogtailSubscribeReceivedCounter.Inc()
		if err := dispatchSubscribeResponse(ctx, e, res, c.receiver, receiveAt); err != nil {
			err = moerr.AttachCause(ctx, err)
			logutil.Error(
				"logtail.consumer.dispatch.subscribe.response.failed",
				zap.Error(err),
			)
			return err
		}
	} else if res := resp.response.GetUpdateResponse(); res != nil { // consume update response
		if len(res.LogtailList) > 0 {
			v2.LogtailUpdateReceivedCounter.Inc()
		} else {
			v2.LogtailHeartbeatReceivedCounter.Inc()
		}

		if err := dispatchUpdateResponse(ctx, e, res, c.receiver, receiveAt); err != nil {
			err = moerr.AttachCause(ctx, err)
			logutil.Error(
				"logtail.consumer.dispatch.update.response.failed",
				zap.Error(err),
			)
			return err
		}
	} else if unResponse := resp.response.GetUnsubscribeResponse(); unResponse != nil { // consume unsubscribe response
		v2.LogtailUnsubscribeReceivedCounter.Inc()

		if err := dispatchUnSubscribeResponse(ctx, e, unResponse, c.receiver, receiveAt, resp.client); err != nil {
			err = moerr.AttachCause(ctx, err)
			logutil.Error(
				"logtail.consumer.dispatch.unsubscribe.response.failed",
				zap.Error(err),
			)
			return err
		}
	} else if errRsp := resp.response.GetError(); errRsp != nil {
		status := errRsp.GetStatus()
		if uint16(status.GetCode()) == moerr.OkExpectedEOB {
			c.subscribed.setTableSubNotExist(
				errRsp.GetTable().GetDbId(),
				errRsp.GetTable().GetTbId())
		} else if table := errRsp.GetTable(); table != nil {
			c.failPendingSubscription(resp.client, table.DbId, table.TbId)
			logutil.Error("logtail.consumer.subscription.failed",
				zap.Uint64("db-id", table.DbId), zap.Uint64("tbl-id", table.TbId),
				zap.Uint32("code", status.GetCode()), zap.String("message", status.GetMessage()))
		}
	}
	return nil
}

// A failed pull has no checkpoint to replay or unsubscribe. Detach it so
// the next request can start immediately. Existing waiters keep the pointer
// to this attempt and must see its failure even if a retry has already begun.
func (c *PushClient) failPendingSubscription(peer *service.LogtailClient, dbID, tableID uint64) {
	s := &c.subscribed
	s.rw.Lock()
	defer s.rw.Unlock()
	ent := s.m[tableID]
	if ent != nil && ent.dbID == dbID && ent.state == Subscribing && c.subscriber.client() == peer {
		ent.state = subscriptionFailed
		delete(s.m, tableID)
	}
}

func (c *PushClient) receiveLogtails(ctx context.Context, e *Engine) {
	for {
		select {
		case <-ctx.Done():
			return

		case s := <-c.pauseC:
			logutil.Info("logtail.consumer.receiver.paused")
			if !c.waitForResume(ctx, s) {
				return
			}
			logutil.Info("logtail.consumer.receiver.resumed")

		default:
			if err := c.receiveOneLogtail(ctx, e); err != nil {
				logutil.Error(
					"logtail.consumer.receive.one.logtail.failed",
					zap.Error(err),
				)
				c.pause(!c.connector.first.Load())
			}
		}
	}
}

func (c *PushClient) waitForResume(ctx context.Context, reconnect bool) bool {
	var firstReplayDone <-chan struct{}
	if reconnect {
		c.sendConnectSig(ctx)
	} else {
		firstReplayDone = c.connector.firstReplayDone
	}
	for {
		select {
		case <-ctx.Done():
			return false
		case ack := <-c.resumeC:
			c.mu.Lock()
			c.mu.paused = false
			c.mu.Unlock()
			close(ack)
			return true
		case <-firstReplayDone:
			// First-connect retries own recovery until replay completes. After
			// that handoff, even an earlier pause(false) needs a new connection.
			c.sendConnectSig(ctx)
			firstReplayDone = nil
		}
	}
}

func (c *PushClient) completeFirstConnect(e *Engine) {
	c.mu.Lock()
	c.connector.first.Store(false)
	// Serialize readiness with pause and stream failure. A failed first
	// connection must recover through connect's existing reconnect branch
	// before admitting transactions.
	needsPause := !c.mu.paused && !e.setPushClientStatus(true)
	close(c.connector.firstReplayDone)
	c.mu.Unlock()
	if needsPause {
		c.pause(true)
	}
}

func (c *PushClient) completeReconnect(e *Engine) bool {
	c.mu.Lock()
	if c.mu.paused {
		c.mu.Unlock()
		return false
	}
	ready := e.setPushClientStatus(true)
	c.mu.Unlock()
	if !ready {
		c.pause(true)
	}
	return ready
}

// publishReady commits both flags before subscribers can observe readiness. The
// connector serializes stream replacement, but the receiver can mark the
// current stream broken while completion is waiting for the engine lock.
func (c *PushClient) publishReady() bool {
	s := c.subscriber
	if s != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	if c.closed.Load() || (s != nil && !s.setReadyLocked()) {
		return false
	}
	c.receivedLogTailTime.ready.Store(true)
	return true
}

func (c *PushClient) startConsumers(ctx context.Context, e *Engine) {
	// new parallelNums routine to consume log tails.
	for i := range c.receiver {
		c.receiver[i] = c.createRoutineToConsumeLogTails(ctx, i, consumerBufferLength, e)
	}
}

func waitPushClient(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (c *PushClient) stopConsumers() {
	for i := range c.receiver {
		if c.receiver[i] != nil {
			c.receiver[i].close()
		}
	}
	for i := range c.receiver {
		if c.receiver[i] != nil {
			c.receiver[i].wait()
		}
	}
	logutil.Infof("%s %s: logtail consumers stopped", logTag, c.serviceID)
}

func (c *PushClient) sendConnectSig(ctx context.Context) {
	if c.connector.first.Load() {
		select {
		case c.connector.signal <- struct{}{}:
		case <-ctx.Done():
		}
		return
	}

	for {
		select {
		case c.connector.signal <- struct{}{}:
			logutil.Infof("%s reconnect signal is received", logTag)
			return
		case <-ctx.Done():
			return
		default:
			logutil.Infof("%s reconnect chan is full", logTag)
			if !waitPushClient(ctx, time.Second) {
				return
			}
		}
	}
}

func (c *PushClient) run(ctx context.Context, e *Engine) {
	c.runOwned(func() {
		c.receiveLogtails(ctx, e)
	})

	// for the first time connector.
	c.sendConnectSig(ctx)

	// A dead loop to receive log tail response from log tail service.
	// if any error happened, we should do reconnection.
	for {
		select {
		case err := <-c.consumeErrC:
			// receive an error from sub-routine to consume log.
			logutil.Errorf("%s consume log tail failed, err: %s", logTag, err)
			c.pause(!c.connector.first.Load())

		case <-ctx.Done():
			logutil.Infof("%s logtail consumer stopped", logTag)
			return
		}
	}
}

func (c *PushClient) waitTimestamp(ctx context.Context) error {
	timeout := time.NewTimer(time.Second * 10)
	defer timeout.Stop()

	ticker := time.NewTicker(time.Millisecond * 2)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			// we should always make sure that all the log tail consume
			// routines have updated its timestamp.
			if !c.receivedLogTailTime.getTimestamp().IsEmpty() {
				return ctx.Err()
			}

		case <-timeout.C:
			if err := ctx.Err(); err != nil {
				return err
			}
			panic("cannot receive timestamp")
		}
	}
}

// replayCatalogCache makes the catalog cache usable from the applied logtail
// timestamp on. It reads no accounts: they are loaded when they are used.
func (c *PushClient) replayCatalogCache(ctx context.Context, e *Engine) (err error) {
	if enabled, p := objectio.CNReplayCacheErrInjected(); enabled && rand.Intn(100000) < p {
		return moerr.NewInternalError(ctx, "FIND_TABLE replay catalog cache error injected")
	}
	ts := c.receivedLogTailTime.getTimestamp()
	if err = e.adjustSysTablesCreatedTime(ctx, ts); err != nil {
		return err
	}
	ccache := e.catalog.Load()
	ccache.UpdateDuration(types.TimestampToTS(ts), types.MaxTs())
	c.dcaConfirmAndApply()
	ccache.CompleteReplay()
	return nil
}

func finishReplayTransaction(ctx context.Context, timeout time.Duration, op client.TxnOperator, replayErr error) {
	if replayErr != nil {
		// Rollback must still be able to reach the transaction service when
		// replay failed because its context was canceled.
		ctx = context.WithoutCancel(ctx)
	}
	ctx, cancel := context.WithTimeoutCause(ctx, timeout, moerr.CauseReplayCatalogCache)
	defer cancel()
	if replayErr != nil {
		_ = op.Rollback(ctx)
	} else {
		_ = op.Commit(ctx)
	}
}

func (c *PushClient) connect(ctx context.Context, e *Engine) {
	if c.connector.first.Load() {
		c.startConsumers(ctx, e)

		for {
			c.dcaReset()
			err := c.subSysTables(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					logutil.Errorf("%s connect failed as context canceled: %v", logTag, ctx.Err())
					return
				}
				c.pause(false)
				if !waitPushClient(ctx, time.Second) {
					return
				}

				tnLogTailServerBackend, err := e.getLogTailServiceAddr(ctx)
				if err != nil {
					return
				}
				if err := c.init(ctx, tnLogTailServerBackend, c.timestampWaiter, e); err != nil {
					logutil.Errorf("%s init push client failed: %v", logTag, err)
					continue
				}

				if !c.resume(ctx) {
					return
				}
				continue
			}
			if err := c.waitTimestamp(ctx); err != nil {
				return
			}

			if err := c.replayCatalogCache(ctx, e); err != nil {
				c.pause(false)
				logutil.Errorf("%s replay catalog cache failed, err %v", logTag, err)
				continue
			}

			c.completeFirstConnect(e)
			return
		}
	}

	e.setPushClientStatus(false)

	// the consumer goroutine is supposed to be stopped.
	c.stopConsumers()

	logutil.Infof("%s %s: clean finished, start to reconnect to tn log tail service", logTag, c.serviceID)
	for {
		if ctx.Err() != nil {
			logutil.Infof("%s mo context has done, exit log tail receive routine", logTag)
			return
		}

		tnLogTailServerBackend, err := e.getLogTailServiceAddr(ctx)
		if err != nil {
			return
		}
		if err := c.init(ctx, tnLogTailServerBackend, c.timestampWaiter, e); err != nil {
			logutil.Errorf("%s rebuild the cn log tail client failed, reason: %s", logTag, err)
			if !waitPushClient(ctx, retryReconnect) {
				return
			}
			continue
		}
		logutil.Infof("%s %s: client init finished", logTag, c.serviceID)

		// This is only for test.
		c.notifyReconnect()

		// clean memory table.
		err = e.init(ctx)
		if err != nil {
			logutil.Errorf("%s rebuild memory-table failed, err: %s", logTag, err)
			if !waitPushClient(ctx, retryReconnect) {
				return
			}
			continue
		}
		logutil.Infof("%s %s: clean memory table finished", logTag, c.serviceID)

		// After init, start up again.
		c.startConsumers(ctx, e)

		if !c.resume(ctx) {
			return
		}

		c.dcaReset()
		err = c.subSysTables(ctx)
		if err != nil {
			//  send on closed channel error:
			// receive logtail error -> pause -> reconnect -------------------------> stop
			//                   |-> forced subscribe table timeout -> continue ----> resume
			// Any errors related to the logtail consumer should not be retried within the inner connect loop; they should be handled by the outer caller.
			// So we break the loop here.

			c.pause(true)
			logutil.Errorf("%s subscribe system tables failed, err %v", logTag, err)
			break
		}

		if err := c.waitTimestamp(ctx); err != nil {
			return
		}

		if err := c.replayCatalogCache(ctx, e); err != nil {
			c.pause(true)
			logutil.Errorf("%s replay catalog cache failed, err %v", logTag, err)
			break
		}

		if !c.completeReconnect(e) {
			logutil.Warnf("%s %s: reconnect aborted because receiver paused or stream broke before completion", logTag, c.serviceID)
			return
		}
		logutil.Infof("%s %s: connected to server", logTag, c.serviceID)

		return
	}
}

// UnsubscribeTable implements the LogtailEngine interface.
func (c *PushClient) UnsubscribeTable(ctx context.Context, accId, dbID, tbID uint64) error {
	if c.subscriber == nil {
		return moerr.NewInternalErrorf(ctx, "%s cannot unsubscribe table %d-%d as subscriber not initialized", logTag, dbID, tbID)
	}
	if !c.subscriber.ready() {
		return moerr.NewInternalErrorf(ctx, "%s cannot unsubscribe table %d-%d as logtail subscriber is not ready", logTag, dbID, tbID)
	}
	if !c.receivedLogTailTime.ready.Load() {
		return moerr.NewInternalErrorf(ctx, "%s cannot unsubscribe table %d-%d as logtail client is not ready", logTag, dbID, tbID)
	}
	if ifShouldNotDistribute(dbID, tbID) {
		return moerr.NewInternalErrorf(ctx, "%s cannot unsubscribe table %d-%d as table ID is not allowed", logTag, dbID, tbID)
	}
	c.subscribed.rw.Lock()
	ent := c.subscribed.m[tbID]
	if ent != nil && ent.unsubscribe != nil {
		// The owner may still be waiting for queue capacity. Its result is
		// shared, but canceling this caller must not cancel the owner.
		req := ent.unsubscribe
		c.subscribed.rw.Unlock()
		select {
		case <-req.done:
			return req.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if ent == nil || ent.state != Subscribed {
		c.subscribed.rw.Unlock()
		logutil.Infof("%s table %d-%d is not subscribed yet", logTag, dbID, tbID)
		return nil
	}
	job := c.beginUnsubscribeLocked(tbID, ent)
	c.subscribed.rw.Unlock()
	return c.sendUnsubscribe(ctx, job, false)
}

// An unsubscribe belongs to one stream until its ACK. done publishes only
// the enqueue result, so callers do not need to wait for the ACK.
type unsubscribeRequest struct {
	client *service.LogtailClient
	done   chan struct{}
	err    error
}

type unsubJob struct {
	tableID uint64
	state   SubscribeState
	entry   *subEntry
	request *unsubscribeRequest
}

// The prior state and the owning stream must be captured together. The
// receiver may acknowledge this request before the sender returns.
func (c *PushClient) beginUnsubscribeLocked(tableID uint64, ent *subEntry) unsubJob {
	req := &unsubscribeRequest{client: c.subscriber.client(), done: make(chan struct{})}
	job := unsubJob{tableID: tableID, state: ent.state, entry: ent, request: req}
	ent.state = Unsubscribing
	ent.unsubscribe = req
	return job
}

func (c *PushClient) sendUnsubscribe(ctx context.Context, job unsubJob, backoff bool) error {
	id := api.TableID{DbId: job.entry.dbID, TbId: job.tableID}
	req := job.request
	err := c.subscriber.sendUnSubscribeOnClient(ctx, req.client, id)
	req.err = err
	if err == nil {
		close(req.done)
		logutil.Infof("%s send unsubscribe table %d-%d request succeed", logTag, id.DbId, id.TbId)
		return nil
	}
	c.subscribed.rw.Lock()
	ent := c.subscribed.m[job.tableID]
	reverted := ent == job.entry && ent.unsubscribe == req && ent.state == Unsubscribing
	if reverted {
		ent.state = job.state
		ent.unsubscribe = nil
		if backoff {
			// Make the entry eligible on the next GC tick.
			ent.lastTs.Store(time.Now().Add(-c.eng.unsubscribeIdleTime() + unsubscribeProcessTicker).UnixNano())
		}
	}
	c.subscribed.rw.Unlock()
	close(req.done)
	if backoff && reverted {
		logutil.Infof("%s reverted tbl[db: %d, tbl: %d] to %d for retry", logTag, id.DbId, id.TbId, job.state)
	}
	logutil.Errorf("%s cannot unsubscribe table %d-%d, err: %v", logTag, id.DbId, id.TbId, err)
	return err
}

// memoryCutoff returns the access time up to which tables must be unsubscribed
// to come back to 7/8 of the budget, or 0 if the tables fit into it. Tables that
// were used just now stay, even if they need more than the budget.
func (c *PushClient) memoryCutoff(budget int) int64 {
	type table struct{ lastTs, size int64 }
	c.subscribed.rw.RLock()
	tables := make([]table, 0, len(c.subscribed.m))
	ids := make([][2]uint64, 0, len(c.subscribed.m))
	for id, ent := range c.subscribed.m {
		tables = append(tables, table{lastTs: ent.lastTs.Load()})
		ids = append(ids, [2]uint64{ent.dbID, id})
	}
	c.subscribed.rw.RUnlock()

	parts := make([]*logtailreplay.Partition, len(ids))
	c.eng.RLock()
	for i, id := range ids {
		parts[i] = c.eng.partitions[id]
	}
	c.eng.RUnlock()

	total := int64(0)
	for i, part := range parts {
		if part != nil {
			tables[i].size = int64(part.Snapshot().ApproxMemory())
			total += tables[i].size
		}
	}
	v2.SubscribedTablesGauge.Set(float64(len(tables)))
	v2.SubscribedTablesBytesGauge.Set(float64(total))
	if budget <= 0 || total <= int64(budget) {
		return 0
	}

	slices.SortFunc(tables, func(a, b table) int { return cmp.Compare(a.lastTs, b.lastTs) })
	newest := time.Now().Add(-subscriptionMinIdle).UnixNano()
	cutoff := int64(0)
	for _, t := range tables {
		if total <= int64(budget)/8*7 || t.lastTs > newest {
			break
		}
		cutoff = t.lastTs
		total -= t.size
	}
	return cutoff
}

func (c *PushClient) doGCUnusedTable(ctx context.Context) {
	cutoff := max(
		time.Now().Add(-c.eng.unsubscribeIdleTime()).UnixNano(),
		c.memoryCutoff(c.eng.config.openTablesBudget))

	var toClean []unsubJob

	c.subscribed.rw.RLock()
	for k, ent := range c.subscribed.m {
		if ifShouldNotDistribute(ent.dbID, k) {
			// never unsubscribe the mo_databases, mo_tables, mo_columns.
			continue
		}
		if ent.lastTs.Load() <= cutoff &&
			(ent.state == Subscribed || (ent.state == SubRspReceived && ent.retrySubscribe)) {
			toClean = append(toClean, unsubJob{tableID: k, state: ent.state, entry: ent})
		}
	}
	c.subscribed.rw.RUnlock()

	// The TN handles all requests of this CN in their order, also subscriptions,
	// and sends the responses between the changes of all tables. So many requests
	// at once would stop every transaction of this CN.
	toClean = toClean[:min(len(toClean), maxUnsubscribes)]
	for chunk := range slices.Chunk(toClean, unsubscribeChunk) {
		if len(chunk) < len(toClean) {
			select {
			case <-ctx.Done():
				return
			case <-time.After(unsubscribeChunkInterval):
			}
		}
		c.unsubscribeUnused(ctx, chunk, cutoff)
	}
}

// unsubscribeUnused unsubscribes the candidates that were not used since the
// cutoff. Only they are marked, so nobody waits for a request that is not sent.
func (c *PushClient) unsubscribeUnused(ctx context.Context, candidates []unsubJob, cutoff int64) {
	jobs := make([]unsubJob, 0, len(candidates))
	c.subscribed.rw.Lock()
	for _, job := range candidates {
		ent, ok := c.subscribed.m[job.tableID]
		if !ok || ent != job.entry || ent.state != job.state {
			continue // state changed
		}
		if ent.lastTs.Load() > cutoff {
			continue // used since it was found
		}
		jobs = append(jobs, c.beginUnsubscribeLocked(job.tableID, ent))
	}
	c.subscribed.rw.Unlock()

	for _, job := range jobs {
		_ = c.sendUnsubscribe(ctx, job, true)
	}
}

func (c *PushClient) doGCPartitionState(ctx context.Context, e *Engine) {
	parts := make(map[[2]uint64]*logtailreplay.Partition)
	e.Lock()
	for ids, part := range e.partitions {
		parts[ids] = part
	}
	e.Unlock()
	ts := types.BuildTS(time.Now().UTC().UnixNano()-gcPartitionStateTimer.Nanoseconds()*1, 0)
	collector := logtailreplay.NewTruncateCollector()
	for ids, part := range parts {
		part.Truncate(ctx, ids, ts, collector)
	}

	// Batch print: every 100 items per line
	infos := collector.GetAll()
	const itemsPerLine = 100
	for i := 0; i < len(infos); i += itemsPerLine {
		end := i + itemsPerLine
		if end > len(infos) {
			end = len(infos)
		}
		items := infos[i:end]

		logutil.Info(
			"partition.state.truncate",
			zap.Int("count", len(items)),
			zap.Int("total-count", len(infos)),
			zap.Any("items", items),
		)
	}

	e.catalog.Load().GC(ts.ToTimestamp())
}

func (c *PushClient) partitionStateGCTicker(ctx context.Context, e *Engine) {
	ticker := time.NewTicker(gcPartitionStateTicker)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			logutil.Info("logtail.consumer.partition.state.gc.ticker.stopped")
			return

		case <-ticker.C:
			if c.subscriber == nil {
				continue
			}
			if !c.receivedLogTailTime.ready.Load() {
				continue
			}
		}

		c.doGCPartitionState(ctx, e)
	}
}

// TryGC checks if ready and runs GC for PushClient resources (unused tables)
func (c *PushClient) TryGC(ctx context.Context) {
	if c.subscriber == nil {
		return
	}
	if !c.subscriber.ready() {
		return
	}
	c.doGCUnusedTable(ctx)
}

// A sweep unsubscribes at most 2,000 tables per second, and ends before the next
// one starts. That one takes the rest.
const (
	maxUnsubscribes          = 32000
	unsubscribeChunk         = 32
	unsubscribeChunkInterval = 16 * time.Millisecond
)

// subscribedTable used to record table subscribed status.
// only if m[table T] = true, T has been subscribed.
type subscribedTable struct {
	eng *Engine
	rw  sync.RWMutex

	// value is table's subscription entry with atomic timestamp.
	m map[uint64]*subEntry

	// missing has tables that the TN did not find since the last connect. Queries
	// of old snapshots ask for dropped tables several times each.
	missing map[uint64]struct{}
}

const maxMissingTables = 16384

// subEntry holds subscription state with atomic timestamp for lock-free updates.
type subEntry struct {
	dbID           uint64
	state          SubscribeState
	retrySubscribe bool                // protected by subscribedTable.rw
	unsubscribe    *unsubscribeRequest // protected by subscribedTable.rw
	// lastTs is the UnixNano of the last use by a query, or 0 if no query used
	// the table. Background jobs, and the changes of state that they can cause,
	// must not write it. System tables, which are never unsubscribed, start with
	// the time of their subscription.
	lastTs    atomic.Int64
	pendingTo atomic.Pointer[timestamp.Timestamp]
}

// touch records a use by a query.
func (e *subEntry) touch(now int64) {
	if now-e.lastTs.Load() > int64(accessTimePrecision) {
		e.lastTs.Store(now)
	}
}

func (s *subscribedTable) markRetrySubscribeEntry(dbID, tableID uint64, expected *subEntry) {
	s.rw.Lock()
	defer s.rw.Unlock()
	if expected != nil && s.m[tableID] == expected && expected.dbID == dbID &&
		(expected.state == Subscribing || expected.state == SubRspReceived) {
		expected.retrySubscribe = true
	}
}

// SubTableStatus is used for external API compatibility (e.g., GetState).
type SubTableStatus struct {
	DBID       uint64
	SubState   SubscribeState
	LatestTime time.Time
}

// getSubscribedSnapshotAndPending captures the pending marker before the immutable
// partition snapshot while holding the subscription generation. If pending is
// clear, the later snapshot includes every update whose marker was cleared.
func (c *PushClient) getSubscribedSnapshotAndPending(
	ctx context.Context,
	accId, dbId, tId uint64,
) (*logtailreplay.PartitionState, bool) {
	s := &c.subscribed
	s.rw.RLock()
	ent, exist := s.m[tId]
	if !exist {
		s.rw.RUnlock()
		return nil, false
	}
	if ent.dbID != dbId || ent.state != Subscribed {
		s.rw.RUnlock()
		return nil, false
	}

	now := time.Now().UnixNano()
	ent.touch(now)
	pending := ent.pendingTo.Load() != nil
	ps := c.eng.GetOrCreateLatestPart(ctx, accId, dbId, tId).Snapshot()
	s.rw.RUnlock()
	return ps, pending
}

func (c *PushClient) isSubscribed(
	ctx context.Context,
	accId, dbId, tId uint64,
) (*logtailreplay.PartitionState, bool, SubscribeState) {
	ps, ok, state, _ := c.isSubscribedWithPending(ctx, accId, dbId, tId)
	return ps, ok, state
}

func (c *PushClient) isSubscribedWithPending(
	ctx context.Context,
	accId, dbId, tId uint64,
) (*logtailreplay.PartitionState, bool, SubscribeState, bool) {
	return c.isSubscribedWithPendingAccessTime(ctx, accId, dbId, tId, nil)
}

func (c *PushClient) isSubscribedWithPendingAccessTime(
	ctx context.Context,
	accId, dbId, tId uint64,
	accessTime *int64,
) (*logtailreplay.PartitionState, bool, SubscribeState, bool) {
	return c.subscribedSnapshot(ctx, accId, dbId, tId, true, accessTime)
}

// subscribedSnapshot returns the state of a subscribed table, and records the
// access time if isUse is set.
func (c *PushClient) subscribedSnapshot(
	ctx context.Context,
	accId, dbId, tId uint64,
	isUse bool,
	accessTime *int64,
) (*logtailreplay.PartitionState, bool, SubscribeState, bool) {
	s := &c.subscribed

	// Single critical section under RLock to avoid creating partitions
	// for tables that are being unsubscribed concurrently.
	s.rw.RLock()
	ent, exist := s.m[tId]
	if !exist {
		s.rw.RUnlock()
		return nil, false, Unsubscribed, false
	}
	if ent.state != Subscribed {
		st := ent.state
		s.rw.RUnlock()
		return nil, false, st, false
	}
	// Update timestamp (with sampling) while holding the read lock to keep
	// state consistent with the partition creation below.
	if isUse {
		var now int64
		if accessTime != nil {
			now = *accessTime
		}
		if now == 0 {
			now = time.Now().UnixNano()
			if accessTime != nil {
				*accessTime = now
			}
		}
		ent.touch(now)
	}
	pending := ent.pendingTo.Load() != nil
	ps := c.eng.GetOrCreateLatestPart(ctx, accId, dbId, tId).Snapshot()
	s.rw.RUnlock()

	return ps, true, Subscribed, pending
}

// getSubscribedSnapshotForPKCheck requires an open push-client admission gate
// and captures the pending marker before the immutable partition snapshot while
// holding the subscription generation.
// If there is no pending update, the later snapshot includes every table
// update known when the global logtail waterline reached the lock timestamp.
func (c *PushClient) getSubscribedSnapshotForPKCheck(
	ctx context.Context,
	accId, dbId, tId uint64,
) (*logtailreplay.PartitionState, bool, SubscribeState, bool) {
	if !c.receivedLogTailTime.ready.Load() {
		return nil, false, InvalidSubState, false
	}

	s := &c.subscribed
	s.rw.RLock()
	ent, exist := s.m[tId]
	if !exist {
		s.rw.RUnlock()
		return nil, false, Unsubscribed, false
	}
	if ent.dbID != dbId || ent.state != Subscribed {
		state := ent.state
		s.rw.RUnlock()
		return nil, false, state, false
	}

	now := time.Now().UnixNano()
	ent.touch(now)
	pending := ent.pendingTo.Load() != nil
	ps := c.eng.GetOrCreateLatestPart(ctx, accId, dbId, tId).Snapshot()
	if !c.receivedLogTailTime.ready.Load() {
		s.rw.RUnlock()
		return nil, false, InvalidSubState, false
	}
	s.rw.RUnlock()
	return ps, true, Subscribed, pending
}

func (c *PushClient) toSubIfUnsubscribedAttempt(ctx context.Context, accID, dbID, tableID uint64) (SubscribeState, *subEntry, error) {
	for {
		ready, state, ent, err := c.pollSubscriptionChange(ctx, accID, dbID, tableID, Unsubscribed, nil)
		if ready {
			return state, ent, err
		}
		if err := c.subscriber.waitReady(ctx); err != nil {
			return InvalidSubState, nil, err
		}
		// Another waiter may have installed the entry while we waited.
	}
}

// trySubscribe returns the current attempt or starts one on the ready client.
// Only the creator sends. Other callers can observe Subscribing and wait
// without blocking unrelated tables behind the transport queue.
func (c *PushClient) trySubscribe(ctx context.Context, accID, dbID, tableID uint64, attempt *subEntry) (state SubscribeState, ent *subEntry, created bool, err error) {
	if state, ent := c.subscribed.pollEntry(tableID, attempt); state == subscriptionFailed {
		return InvalidSubState, nil, false, moerr.NewInternalErrorf(ctx,
			"TN failed to collect logtail for database %d table %d", dbID, tableID)
	} else if ent != nil {
		return state, ent, false, nil
	}
	c.subscribed.rw.Lock()
	if ent = c.subscribed.m[tableID]; ent != nil {
		state = ent.state
		c.subscribed.rw.Unlock()
		return state, ent, false, nil
	}
	if !c.subscriber.ready() {
		c.subscribed.rw.Unlock()
		return Unsubscribed, nil, false, nil
	}
	ent = &subEntry{dbID: dbID, state: Subscribing}
	c.subscribed.m[tableID] = ent
	peer := c.subscriber.client()
	c.subscribed.rw.Unlock()

	if err := c.subscriber.sendSubscribeOnClient(ctx, peer, c.describeTable(accID, dbID, tableID)); err != nil {
		c.subscribed.rw.Lock()
		if c.subscribed.m[tableID] == ent && ent.state == Subscribing {
			delete(c.subscribed.m, tableID)
		}
		c.subscribed.rw.Unlock()
		return Unsubscribed, nil, false, err
	}
	return Subscribing, ent, true, nil
}

// describeTable returns the ID of a table for a subscription, with what the TN
// needs to answer without opening the table, if the catalog cache has it.
func (c *PushClient) describeTable(accID, dbID, tableID uint64) api.TableID {
	id := api.TableID{DbId: dbID, TbId: tableID}
	if c.eng == nil {
		return id
	}
	cc := c.eng.GetLatestCatalogCache()
	if cc == nil {
		return id
	}
	item := cc.GetTableById(uint32(accID), dbID, tableID)
	if item == nil || item.PrimarySeqnum < 0 || catalog.IsCatalogOnlyRelation(item.Kind) {
		return id
	}
	id.AccId, id.DbName, id.TbName = item.AccountId, item.DatabaseName, item.Name
	id.PrimarySeqnum = uint32(item.PrimarySeqnum)
	id.Described = true
	return id
}

func (s *subscribedTable) isSubscribed(dbId, tblId uint64) bool {
	s.rw.RLock()
	ent, exist := s.m[tblId]
	if exist && ent.state == Subscribed {
		// Update timestamp atomically
		ent.lastTs.Store(time.Now().UnixNano())
		s.rw.RUnlock()
		return true
	}
	s.rw.RUnlock()
	return false
}

func (s *subscribedTable) setTablePendingUpdate(dbId, tblId uint64, to timestamp.Timestamp) {
	if to.IsEmpty() {
		return
	}
	s.rw.RLock()
	ent, exist := s.m[tblId]
	if exist && ent.dbID == dbId && (ent.state == Subscribed || ent.state == SubRspReceived) {
		ts := to
		ent.pendingTo.Store(&ts)
	}
	s.rw.RUnlock()
}

func (s *subscribedTable) clearTablePendingUpdate(dbId, tblId uint64, applied timestamp.Timestamp) {
	if applied.IsEmpty() {
		return
	}
	s.rw.RLock()
	ent, exist := s.m[tblId]
	if !exist || ent.dbID != dbId {
		s.rw.RUnlock()
		return
	}
	s.rw.RUnlock()

	for {
		pending := ent.pendingTo.Load()
		if pending == nil || pending.Greater(applied) {
			return
		}
		if ent.pendingTo.CompareAndSwap(pending, nil) {
			return
		}
	}
}

func (s *subscribedTable) hasPendingUpdate(dbId, tblId uint64) bool {
	s.rw.RLock()
	ent, exist := s.m[tblId]
	if !exist || ent.dbID != dbId || ent.state != Subscribed {
		s.rw.RUnlock()
		return false
	}
	pending := ent.pendingTo.Load()
	s.rw.RUnlock()
	return pending != nil
}

// Reserve a failed subscription's retirement while holding the replay slot,
// but never hold that slot while waiting for the transport queue.
func (c *PushClient) replayObservedCheckpoint(
	ctx context.Context, accID, tableID uint64, tableName string, dbID uint64, dbName string, isUse bool, expected *subEntry,
) (SubscribeState, error) {
	state, retire, err := c.replaySubscriptionCheckpoint(ctx, accID, tableID, tableName, dbID, dbName, isUse, expected)
	if err != nil || retire == nil {
		return state, err
	}
	if err := c.sendUnsubscribe(ctx, *retire, false); err != nil {
		return InvalidSubState, err
	}
	return Unsubscribing, nil
}

type tableReplay struct {
	gate  chan struct{}
	users int // that have or wait for the gate
}

// beginReplay waits until the caller can replay the checkpoint of the table.
func (c *PushClient) beginReplay(ctx context.Context, tableID uint64, isUse bool) (release func(), err error) {
	var background chan struct{}
	if !isUse {
		c.subscribed.rw.Lock()
		if c.checkpointReplay == nil {
			c.checkpointReplay = make(chan struct{}, 1)
		}
		background = c.checkpointReplay
		c.subscribed.rw.Unlock()
		select {
		case background <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	c.subscribed.rw.Lock()
	replay := c.tableReplays[tableID]
	if replay == nil {
		replay = &tableReplay{gate: make(chan struct{}, 1)}
		if c.tableReplays == nil {
			c.tableReplays = make(map[uint64]*tableReplay)
		}
		c.tableReplays[tableID] = replay
	}
	replay.users++
	c.subscribed.rw.Unlock()
	leave := func() {
		c.subscribed.rw.Lock()
		if replay.users--; replay.users == 0 {
			delete(c.tableReplays, tableID)
		}
		c.subscribed.rw.Unlock()
		if background != nil {
			<-background
		}
	}

	select {
	case replay.gate <- struct{}{}:
		return func() {
			<-replay.gate
			leave()
		}, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

func (c *PushClient) replaySubscriptionCheckpoint(
	ctx context.Context,
	accId uint64,
	tableID uint64,
	tableName string,
	dbID uint64,
	dbName string,
	isUse bool,
	expected *subEntry,
) (state SubscribeState, retire *unsubJob, retErr error) {

	release, err := c.beginReplay(ctx, tableID, isUse)
	if err != nil {
		c.subscribed.markRetrySubscribeEntry(dbID, tableID, expected)
		return InvalidSubState, nil, err
	}
	defer func() {
		// Publish the failure before another query of the table starts its replay.
		if retErr != nil {
			c.subscribed.markRetrySubscribeEntry(dbID, tableID, expected)
		}
		release()
	}()

	for {
		c.subscribed.rw.Lock()
		if err := ctx.Err(); err != nil {
			c.subscribed.rw.Unlock()
			return InvalidSubState, nil, err
		}
		ent, exist := c.subscribed.m[tableID]
		if exist && ent.dbID != dbID {
			c.subscribed.rw.Unlock()
			return InvalidSubState, nil, moerr.NewInternalErrorf(ctx, "subscription database mismatch for table %d", tableID)
		}
		if exist && (ent.state == SubRspReceived || ent.state == Subscribed) {
			expected = ent
			if ent.state == SubRspReceived && ent.retrySubscribe {
				// Keep the request on this entry's connection even if reconnect
				// replaces the subscriber before the send below.
				job := c.beginUnsubscribeLocked(tableID, ent)
				c.subscribed.rw.Unlock()
				return Unsubscribing, &job, nil
			}
			// Pin the partition under the subscription generation, before I/O.
			part := c.eng.GetOrCreateLatestPart(ctx, accId, dbID, tableID)
			c.subscribed.rw.Unlock()
			err := c.eng.consumeLatestCkp(ctx, part, tableID, tableName, dbID, dbName)
			if ctx.Err() != nil {
				return InvalidSubState, nil, ctx.Err()
			}
			c.subscribed.rw.Lock()
			current := c.subscribed.m[tableID]
			if current != ent || ent.dbID != dbID || (ent.state != SubRspReceived && ent.state != Subscribed) {
				c.subscribed.rw.Unlock()
				continue
			}
			if err != nil {
				c.subscribed.rw.Unlock()
				return InvalidSubState, nil, err
			}
			ent.state = Subscribed
			ent.retrySubscribe = false
			c.subscribed.rw.Unlock()
			return Subscribed, nil, nil
		}
		if !exist {
			c.subscribed.rw.Unlock()
			return Unsubscribed, nil, nil
		}
		state := ent.state
		c.subscribed.rw.Unlock()
		return state, nil, nil
	}
}

func (c *PushClient) waitForSubscriptionChange(
	ctx context.Context, accID, dbID, tableID uint64, waiting SubscribeState, attempt *subEntry,
) (_ SubscribeState, _ *subEntry, retErr error) {
	// Until a successful handoff, a failed wait belongs to the original
	// subscription. An unsubscribe waiter never owns its replacement.
	defer func() {
		if retErr != nil && waiting == Subscribing {
			c.subscribed.markRetrySubscribeEntry(dbID, tableID, attempt)
		}
	}()

	ticker := time.NewTicker(periodToCheckTableSubscribeSucceed)
	defer ticker.Stop()
	for range maxCheckRangeTableSubscribeSucceed {
		select {
		case <-ctx.Done():
			return InvalidSubState, nil, ctx.Err()
		case <-ticker.C:
			changed, state, current, err := c.pollSubscriptionChange(ctx, accID, dbID, tableID, waiting, attempt)
			if changed {
				return state, current, err
			}
		}
	}
	return InvalidSubState, nil, moerr.NewInternalErrorf(
		ctx,
		"wait for table subscription change timed out: db-id: %d, tbl-id: %d, state: %d, timeout: %s",
		dbID, tableID, waiting, maxTimeToCheckTableSubscribeSucceed,
	)
}

// Polling runs every millisecond. A queued writer prevents new readers,
// including the logtail dispatcher and apply workers, from entering.
// Copy the state under RLock; the pointer is only an attempt identity.
func (s *subscribedTable) pollEntry(tableID uint64, attempt *subEntry) (SubscribeState, *subEntry) {
	s.rw.RLock()
	defer s.rw.RUnlock()
	if attempt != nil && attempt.state == subscriptionFailed {
		return subscriptionFailed, nil
	}
	if ent := s.m[tableID]; ent != nil {
		return ent.state, ent
	}
	return Unsubscribed, nil
}

func (c *PushClient) pollSubscriptionChange(
	ctx context.Context, accID, dbID, tableID uint64, waiting SubscribeState, attempt *subEntry,
) (bool, SubscribeState, *subEntry, error) {
	state, ent, created, err := c.trySubscribe(ctx, accID, dbID, tableID, attempt)
	if err != nil || created {
		// A successful enqueue binds this caller to its own request even if
		// cancellation raced the send. Its next wait handles cancellation.
		return true, state, ent, err
	}
	if ent == nil || (state == waiting && ent == attempt) {
		return false, state, ent, nil
	}
	// The map lookup can block behind a writer. Check cancellation before
	// adopting an existing entry, including when rejoining after reconnect.
	if err := ctx.Err(); err != nil {
		return true, InvalidSubState, nil, err
	}
	return true, state, ent, nil
}

func (c *PushClient) Disconnect() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.subscriber == nil {
		return nil
	}
	// Disconnect is a transport-level fault injection used by reconnect
	// handling. It must not retire the PushClient owner; Engine.Close is the
	// lifecycle operation that marks the client permanently closed.
	return c.subscriber.closeClient()
}

func (c *PushClient) Close() error {
	c.closeOnce.Do(func() {
		c.lifecycleMu.Lock()
		c.closed.Store(true)
		cancel := c.cancel
		subscriber := c.subscriber
		c.lifecycleMu.Unlock()
		if cancel != nil {
			cancel()
		}

		// Close the current logtail client before joining consumers. Receive can
		// be blocked in the transport and only the transport close can release
		// it promptly after the owner context is cancelled.
		if subscriber != nil {
			subscriber.breakoutReceive()
			c.closeErr = subscriber.closeClient()
		}
		c.wg.Wait()
		if subscriber != nil {
			if err := subscriber.closeTransport(); c.closeErr == nil {
				c.closeErr = err
			}
		}
	})
	return c.closeErr
}

func (s *subscribedTable) setTableSubNotExist(dbId, tblId uint64) {
	func() {
		s.rw.Lock()
		defer s.rw.Unlock()
		ent := &subEntry{
			dbID:  dbId,
			state: SubRspTableNotExist,
		}
		ent.lastTs.Store(time.Now().UnixNano())
		s.m[tblId] = ent
	}()
	logutil.Error(
		"logtail.consumer.set.table.sub.not.exist",
		zap.Uint64("db-id", dbId),
		zap.Uint64("tbl-id", tblId),
	)
}

func (s *subscribedTable) clearMissingTable(tableID uint64, expected *subEntry) {
	s.rw.Lock()
	defer s.rw.Unlock()
	if s.m[tableID] == expected {
		delete(s.m, tableID)
		if s.missing == nil || len(s.missing) >= maxMissingTables {
			s.missing = make(map[uint64]struct{})
		}
		s.missing[tableID] = struct{}{}
	}
}

// isDropped tells if the TN did not find the table, and the catalog cache does
// not have it either. The ID of a dropped table is not used again.
func (c *PushClient) isDropped(accID, dbID, tableID uint64) bool {
	c.subscribed.rw.RLock()
	_, missing := c.subscribed.missing[tableID]
	c.subscribed.rw.RUnlock()
	if !missing || c.eng == nil {
		return false
	}
	cc := c.eng.GetLatestCatalogCache()
	return cc != nil && cc.GetTableById(uint32(accID), dbID, tableID) == nil
}

func (s *subscribedTable) setTableSubscribed(dbId, tblId uint64) {
	func() {
		s.rw.Lock()
		defer s.rw.Unlock()
		ent := &subEntry{
			dbID:  dbId,
			state: Subscribed,
		}
		ent.lastTs.Store(time.Now().UnixNano())
		s.m[tblId] = ent
	}()
	logutil.Info(
		"logtail.consumer.set.table.subscribed",
		zap.Uint64("db-id", dbId),
		zap.Uint64("tbl-id", tblId),
	)
}

func (s *subscribedTable) setTableSubRspReceived(dbId, tblId uint64) {
	service := func() string {
		s.rw.Lock()
		defer s.rw.Unlock()
		previous := s.m[tblId]
		if previous != nil && previous.dbID == dbId && previous.state == Unsubscribing {
			return s.eng.service
		}
		if previous != nil && previous.dbID == dbId &&
			(previous.state == Subscribing || previous.state == SubRspReceived) {
			// The response belongs to the pending attempt. Keep its identity so
			// a waiting caller can mark only this attempt on cancellation.
			previous.state = SubRspReceived
			return s.eng.service
		}
		ent := &subEntry{
			dbID:  dbId,
			state: SubRspReceived,
		}
		if previous != nil && previous.dbID == dbId {
			ent.retrySubscribe = previous.retrySubscribe
			ent.lastTs.Store(previous.lastTs.Load())
		}
		s.m[tblId] = ent
		return s.eng.service
	}()
	logutil.Info(
		"logtail.consumer.set.table.sub.rsp.received",
		zap.String("service", service),
		zap.Uint64("db-id", dbId),
		zap.Uint64("tbl-id", tblId),
	)
}

func (s *subscribedTable) setTableUnsubscribeFromClient(dbId, tblId uint64, client *service.LogtailClient) {
	s.rw.Lock()
	ent := s.m[tblId]
	if ent == nil || ent.dbID != dbId || ent.state != Unsubscribing ||
		(ent.unsubscribe != nil && ent.unsubscribe.client != client) {
		s.rw.Unlock()
		return
	}
	s.eng.cleanMemoryTableWithTable(dbId, tblId)
	delete(s.m, tblId)
	s.rw.Unlock()
	logutil.Info("logtail.consumer.set.table.unsubscribe",
		zap.Uint64("db-id", dbId), zap.Uint64("tbl-id", tblId))
}

// syncLogTailTimestamp is a global log tail timestamp for a cn node.
// support `getTimestamp()` method to get time of last received log.
type syncLogTailTimestamp struct {
	timestampWaiter        client.TimestampWaiter
	ready                  atomic.Bool
	tList                  []atomic.Value
	latestAppliedLogTailTS atomic.Pointer[timestamp.Timestamp]
}

func (r *syncLogTailTimestamp) initLogTailTimestamp(timestampWaiter client.TimestampWaiter) {
	ts := r.getTimestamp()
	if !ts.IsEmpty() {
		r.latestAppliedLogTailTS.Store(&ts)
	}

	r.timestampWaiter = timestampWaiter
	if len(r.tList) == 0 {
		r.tList = make([]atomic.Value, consumerNumber+1)
	}
	for i := range r.tList {
		r.tList[i].Store(timestamp.Timestamp{})
	}
}

func (r *syncLogTailTimestamp) getTimestamp() timestamp.Timestamp {
	var minT timestamp.Timestamp
	for i := 0; i < len(r.tList); i++ {
		t := r.tList[i].Load().(timestamp.Timestamp)
		if i == 0 {
			minT = t
		} else {
			if t.Less(minT) {
				minT = t
			}
		}
	}
	return minT
}

func (r *syncLogTailTimestamp) updateTimestamp(
	index int,
	newTimestamp timestamp.Timestamp,
	receiveAt time.Time) {
	start := time.Now()
	v2.LogTailApplyNotifyLatencyDurationHistogram.Observe(start.Sub(receiveAt).Seconds())
	defer func() {
		v2.LogTailApplyNotifyDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	r.tList[index].Store(newTimestamp)
	if r.ready.Load() {
		ts := r.getTimestamp()
		r.timestampWaiter.NotifyLatestCommitTS(ts)
	}
}

type logTailSubscriber struct {
	sid           string
	transportMu   sync.Mutex
	rpcClient     morpc.RPCClient
	rpcStream     morpc.Stream
	logTailClient *service.LogtailClient

	mu struct {
		sync.RWMutex
		cond         *sync.Cond
		ready        bool
		brokenClient *service.LogtailClient
	}

	sendSubscribe   func(context.Context, api.TableID) error
	sendUnSubscribe func(context.Context, api.TableID) error
	// Tests may replace the transport send while retaining the captured client.
	sendUnSubscribeForClient func(context.Context, *service.LogtailClient, api.TableID) error
}

func newLogTailSubscriber() *logTailSubscriber {
	l := &logTailSubscriber{}
	l.mu.cond = sync.NewCond(&l.mu)
	return l
}

type logTailSubscriberResponse struct {
	response *service.LogtailResponse
	client   *service.LogtailClient
	err      error
}

// XXX generate a rpc client and new a stream.
// we should hide these code into service's NewClient method next day.
func DefaultNewRpcStreamToTnLogTailService(
	ctx context.Context,
	sid string,
	serviceAddr string,
	rpcClient morpc.RPCClient,
) (morpc.RPCClient, morpc.Stream, error) {
	return newRPCStreamToLogtailService(ctx, sid, serviceAddr, rpcClient, nil)
}

// NewLogtailRPCClientFactory returns the factory of the logtail connection with
// the security of the CN.
func NewLogtailRPCClientFactory(
	security *morpc.Security,
) func(context.Context, string, string, morpc.RPCClient) (morpc.RPCClient, morpc.Stream, error) {
	return func(ctx context.Context, sid, serviceAddr string, rpcClient morpc.RPCClient) (morpc.RPCClient, morpc.Stream, error) {
		return newRPCStreamToLogtailService(ctx, sid, serviceAddr, rpcClient, security)
	}
}

func newRPCStreamToLogtailService(
	ctx context.Context,
	sid string,
	serviceAddr string,
	rpcClient morpc.RPCClient,
	security *morpc.Security,
) (morpc.RPCClient, morpc.Stream, error) {
	created := rpcClient == nil
	if created {
		logger := logutil.GetGlobalLogger().Named("cn-log-tail-client")
		codec := morpc.NewMessageCodec(
			sid,
			func() morpc.Message {
				return &service.LogtailResponseSegment{}
			},
		)
		factory := morpc.NewGoettyBasedBackendFactory(codec,
			morpc.WithBackendGoettyOptions(
				goetty.WithSessionRWBUfferSize(1<<20, 1<<20),
			),
			morpc.WithBackendLogger(logger),
			morpc.WithBackendReadTimeout(defaultRPCReadTimeout),
			morpc.WithBackendSecurity(security),
		)

		c, err := morpc.NewClient(
			"logtail-client",
			factory,
			morpc.WithClientLogger(logger),
		)
		if err != nil {
			return nil, nil, err
		}
		rpcClient = c
	}

	stream, err := rpcClient.NewStream(ctx, serviceAddr, true)
	if err != nil {
		if created {
			_ = rpcClient.Close()
		}
		return nil, nil, err
	}

	return rpcClient, stream, nil
}

func (s *logTailSubscriber) init(
	ctx context.Context,
	sid string,
	serviceAddr string,
	rpcStreamFactory func(context.Context, string, string, morpc.RPCClient) (morpc.RPCClient, morpc.Stream, error)) (err error) {
	s.transportMu.Lock()
	defer s.transportMu.Unlock()

	s.sid = sid

	// clear the old status.
	if oldClient := s.swapClient(nil); oldClient != nil {
		_ = oldClient.Close()
	}

	rpcClient, rpcStream, err := rpcStreamFactory(ctx, sid, serviceAddr, s.rpcClient)
	if err != nil {
		return err
	}

	s.rpcClient = rpcClient
	if s.rpcStream != nil {
		s.rpcStream.Close(true)
		s.rpcStream = nil
	}

	s.rpcStream = rpcStream

	// new the log tail client.
	logTailClient, err := service.NewLogtailClient(
		ctx,
		s.rpcStream,
		service.WithClientRequestPerSecond(maxSubscribeRequestPerSecond),
	)
	if err != nil {
		return err
	}
	s.swapClient(logTailClient)

	return nil
}

func (s *logTailSubscriber) swapClient(client *service.LogtailClient) *service.LogtailClient {
	s.mu.Lock()
	old := s.logTailClient
	s.logTailClient = client
	if client != s.mu.brokenClient {
		s.mu.brokenClient = nil
	}
	if s.mu.ready && s.mu.cond != nil {
		s.mu.cond.Broadcast()
	}
	s.mu.Unlock()
	return old
}

func (s *logTailSubscriber) isClientBrokenLocked(client *service.LogtailClient) bool {
	return client != nil && (client == s.mu.brokenClient || client.IsStreamBroken())
}

func (s *logTailSubscriber) markClientBroken(failed *service.LogtailClient) {
	if s == nil || failed == nil {
		return
	}
	s.mu.Lock()
	if s.logTailClient == failed {
		s.mu.brokenClient = failed
		s.mu.ready = false
	}
	s.mu.Unlock()
}

func (s *logTailSubscriber) client() *service.LogtailClient {
	s.mu.RLock()
	client := s.logTailClient
	s.mu.RUnlock()
	return client
}

// tryClient lets optional observations decline while transport state changes.
func (s *logTailSubscriber) tryClient() *service.LogtailClient {
	if !s.mu.TryRLock() {
		return nil
	}
	defer s.mu.RUnlock()
	return s.logTailClient
}

func (s *logTailSubscriber) closeClient() error {
	s.transportMu.Lock()
	defer s.transportMu.Unlock()
	return s.closeClientLocked()
}

func (s *logTailSubscriber) closeClientLocked() error {
	client := s.swapClient(nil)
	if client == nil {
		return nil
	}
	return client.Close()
}

func (s *logTailSubscriber) closeTransport() error {
	s.transportMu.Lock()
	defer s.transportMu.Unlock()

	var firstErr error
	if err := s.closeClientLocked(); err != nil {
		firstErr = err
	}
	if s.rpcStream != nil {
		if err := s.rpcStream.Close(true); err != nil && firstErr == nil {
			firstErr = err
		}
		s.rpcStream = nil
	}
	if s.rpcClient != nil {
		if err := s.rpcClient.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.rpcClient = nil
	}
	return firstErr
}

func (s *logTailSubscriber) breakoutReceive() {
	if client := s.client(); client != nil {
		client.BreakoutReceive()
	}
}

func (s *logTailSubscriber) setReadyLocked() bool {
	if s.isClientBrokenLocked(s.logTailClient) {
		s.mu.brokenClient = s.logTailClient
		s.mu.ready = false
		return false
	}
	s.mu.ready = true
	if s.mu.cond != nil {
		s.mu.cond.Broadcast()
	}
	return true
}

func (s *logTailSubscriber) setNotReady() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mu.ready = false
}

func (s *logTailSubscriber) ready() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mu.ready && !s.isClientBrokenLocked(s.logTailClient)
}

func (s *logTailSubscriber) waitReady(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// If ctx is already cancelled, return immediately. We check this before
	// registering AfterFunc to avoid unnecessary callback registration.
	// Note: context.AfterFunc always runs its callback in a separate goroutine,
	// never synchronously in the caller's goroutine.
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if s.mu.ready {
		if !s.isClientBrokenLocked(s.logTailClient) {
			return nil
		}
		s.mu.brokenClient = s.logTailClient
		s.mu.ready = false
	}
	if s.mu.cond == nil {
		s.mu.cond = sync.NewCond(&s.mu)
	}
	// sync.Cond cannot observe context cancellation itself. Register the
	// wakeup while holding the same mutex as Wait: if cancellation races the
	// ctx.Err check above, the callback waits for Wait to atomically release
	// the lock and then broadcasts, so no wakeup can be lost.
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		if s.mu.cond != nil {
			s.mu.cond.Broadcast()
		}
		s.mu.Unlock()
	})
	defer stop()
	for !s.mu.ready || s.isClientBrokenLocked(s.logTailClient) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if s.isClientBrokenLocked(s.logTailClient) {
			s.mu.brokenClient = s.logTailClient
			s.mu.ready = false
		}
		s.mu.cond.Wait()
	}
	return nil
}

// waitReadyClient captures the client belonging to the ready stream
// generation under the same lock as the ready flag. A reconnect can either
// close that captured old client or publish a later ready generation, but a
// caller can never observe the new client while it is still initializing.
func (s *logTailSubscriber) waitReadyClient(
	ctx context.Context,
) (*service.LogtailClient, error) {
	return s.waitReadyClientAfter(ctx, nil)
}

func (s *logTailSubscriber) waitReadyClientAfter(
	ctx context.Context,
	failed *service.LogtailClient,
) (*service.LogtailClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Steady-state fast path: avoid allocating/registering context.AfterFunc
	// on every login when a healthy ready client is already available.
	if s.mu.ready {
		if s.logTailClient == nil {
			return nil, moerr.NewStreamClosedNoCtx()
		}
		if s.isClientBrokenLocked(s.logTailClient) {
			s.mu.brokenClient = s.logTailClient
			s.mu.ready = false
		} else if s.logTailClient != failed {
			return s.logTailClient, nil
		}
	}
	if s.mu.cond == nil {
		s.mu.cond = sync.NewCond(&s.mu)
	}
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		if s.mu.cond != nil {
			s.mu.cond.Broadcast()
		}
		s.mu.Unlock()
	})
	defer stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.mu.ready {
			if s.logTailClient == nil {
				return nil, moerr.NewStreamClosedNoCtx()
			}
			if s.isClientBrokenLocked(s.logTailClient) {
				s.mu.brokenClient = s.logTailClient
				s.mu.ready = false
			} else if s.logTailClient != failed {
				return s.logTailClient, nil
			}
		}
		s.mu.cond.Wait()
	}
}

func (s *logTailSubscriber) sendSubscribeOnClient(ctx context.Context, client *service.LogtailClient, table api.TableID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.sendSubscribe != nil {
		return s.sendSubscribe(ctx, table)
	}
	if client == nil {
		return moerr.NewStreamClosedNoCtx()
	}
	return moerr.AttachCause(ctx, client.Subscribe(ctx, table))
}

func (s *logTailSubscriber) sendUnSubscribeOnClient(
	ctx context.Context, client *service.LogtailClient, tblId api.TableID,
) error {
	if s.sendUnSubscribeForClient != nil {
		return s.sendUnSubscribeForClient(ctx, client, tblId)
	}
	if s.sendUnSubscribe != nil {
		return s.sendUnSubscribe(ctx, tblId)
	}
	if client == nil {
		return moerr.NewStreamClosedNoCtx()
	}
	return moerr.AttachCause(ctx, client.Unsubscribe(ctx, tblId))
}

func (s *logTailSubscriber) receiveResponse(deadlineCtx context.Context) logTailSubscriberResponse {
	client := s.client()
	if client == nil {
		return logTailSubscriberResponse{err: moerr.NewStreamClosedNoCtx()}
	}
	r, err := client.Receive(deadlineCtx)
	if err != nil && (client.IsStreamBroken() || moerr.IsMoErrCode(err, moerr.ErrStreamClosed)) {
		s.markClientBroken(client)
	}
	resp := logTailSubscriberResponse{
		response: r,
		client:   client,
		err:      err,
	}
	return resp
}

func (s *logTailSubscriber) readBarrier(ctx context.Context) (timestamp.Timestamp, error) {
	var (
		failed    *service.LogtailClient
		retries   int
		waitStart time.Time
	)
	for {
		client, err := s.waitReadyClientAfter(ctx, failed)
		if err != nil {
			return timestamp.Timestamp{}, err
		}
		frontier, err := client.ReadBarrier(ctx)
		if err == nil {
			return frontier, nil
		}
		if ctx.Err() != nil {
			return timestamp.Timestamp{}, context.Cause(ctx)
		}
		broken := client.IsStreamBroken() || moerr.IsMoErrCode(err, moerr.ErrStreamClosed)
		if broken {
			s.markClientBroken(client)
		}
		replaced := s.client() != client
		// The old stream's private cancellation or peer-initiated disconnect
		// must not fail a live SQL caller. Retry only this read-only barrier,
		// only when the stream broke or its transport was replaced, and wait
		// for a newer ready generation before obtaining a new TN frontier.
		// A standalone Close() of an unreplaced non-broken client keeps its
		// fail-fast contract.
		if (!errors.Is(err, context.Canceled) && !moerr.IsMoErrCode(err, moerr.ErrStreamClosed)) ||
			(!broken && !replaced) {
			return timestamp.Timestamp{}, err
		}
		if retries == 0 {
			waitStart = time.Now()
		}
		retries++
		failed = client
		v2.LogTailReadBarrierReconnectRetryCounter.Inc()
		eventLogtailReadBarrierReconnectRetry.WarnLazy(func() []zap.Field {
			return []zap.Field{
				zap.Int("retry", retries),
				zap.Duration("wait", time.Since(waitStart)),
				zap.Bool("stream_broken", broken),
				zap.Bool("client_replaced", replaced),
				zap.Error(err),
			}
		})
	}
}

func waitServerReady(ctx context.Context, addr string) error {
	network := "tcp"
	if strings.HasSuffix(addr, ".sock") {
		network = "unix"
		addr = strings.TrimPrefix(addr, "unix://")
	}
	serverFatal := time.NewTimer(defaultServerTimeout)
	defer serverFatal.Stop()
	ticker := time.NewTicker(defaultDialServerInterval)
	defer ticker.Stop()
	dialer := net.Dialer{Timeout: defaultDialServerTimeout}
	logged := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if addr == FakeLogtailServerAddress {
			return nil
		}
		conn, err := dialer.DialContext(ctx, network, addr)
		if err == nil {
			_ = conn.Close()
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-serverFatal.C:
			if err := ctx.Err(); err != nil {
				return err
			}
			panic(fmt.Sprintf("could not connect to logtail server for %s", defaultServerTimeout))
		case <-ticker.C:
			if time.Since(logged) >= time.Second {
				logged = time.Now()
				logutil.Warn("logtail.consumer.wait.server.ready", zap.String("addr", addr))
			}
		}
	}
}

func (e *Engine) getLogTailServiceAddr(ctx context.Context) (string, error) {
	start := time.Now()
	timeout := time.NewTimer(defaultGetLogTailAddrTimeoutDuration)
	defer timeout.Stop()
	ticker := time.NewTicker(time.Millisecond * 20)
	defer ticker.Stop()

	for {
		cluster, err := clusterservice.GetMOClusterWithContext(ctx, e.service)
		if err != nil {
			return "", err
		}
		tnServices, err := clusterservice.GetAllTNServicesWithContext(ctx, cluster)
		if err != nil {
			return "", err
		}
		if len(tnServices) > 0 && tnServices[0].LogTailServiceAddress != "" {
			addr := tnServices[0].LogTailServiceAddress
			logutil.Info("logtail.consumer.get.logtail.service.addr",
				zap.String("addr", addr),
				zap.Duration("cost", time.Since(start)),
			)
			return addr, ctx.Err()
		}

		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-timeout.C:
			if err := ctx.Err(); err != nil {
				return "", err
			}
			panic(fmt.Sprintf("cannot get logtail service address, timeout %s",
				defaultGetLogTailAddrTimeoutDuration))
		case <-ticker.C:
		}
	}
}

func (e *Engine) InitLogTailPushModel(ctx context.Context, timestampWaiter client.TimestampWaiter) error {
	ownerCtx := e.pClient.start(ctx)
	logTailServerAddr, err := e.getLogTailServiceAddr(ownerCtx)
	if err != nil {
		return err
	}

	// Wait for logtail server is ready.
	if err := waitServerReady(ownerCtx, logTailServerAddr); err != nil {
		return err
	}

	// try to init log tail client. if failed, retry.
	for {
		if err := ownerCtx.Err(); err != nil {
			logutil.Info(
				"logtail.consumer.init.push.model.failed",
				zap.Error(err),
			)
			return err
		}

		// get log tail service address.
		if err := e.pClient.init(ownerCtx, logTailServerAddr, timestampWaiter, e); err != nil {
			logutil.Error(
				"logtail.consumer.init.push.model.client.failed",
				zap.Error(err),
			)
			continue
		}
		break
	}
	e.pClient.eng = e
	e.pClient.subscribed.eng = e

	if !e.pClient.runOwned(func() {
		e.pClient.connector.run(ownerCtx)
	}) {
		return context.Canceled
	}

	// Start a goroutine that never stops to receive logtail from TN logtail server.
	if !e.pClient.runOwned(func() {
		e.pClient.run(ownerCtx, e)
	}) {
		return context.Canceled
	}

	return nil
}

func ifShouldNotDistribute(dbId, tblId uint64) bool {
	return dbId == catalog.MO_CATALOG_ID && tblId <= catalog.MO_COLUMNS_ID
}

func dispatchSubscribeResponse(
	ctx context.Context,
	e *Engine,
	response *logtail.SubscribeResponse,
	recRoutines []*routineController,
	receiveAt time.Time) error {
	lt := response.Logtail
	tbl := lt.GetTable()

	notDistribute := ifShouldNotDistribute(tbl.DbId, tbl.TbId)
	if notDistribute {
		// time check for issue #10833.
		startTime := time.Now()
		defer func() {
			tDuration := time.Since(startTime)
			if tDuration > time.Millisecond*5 {
				logutil.Warn(
					"logtail.consumer.slow.subscribe.response",
					zap.Uint64("db-id", tbl.DbId),
					zap.Uint64("tbl-id", tbl.TbId),
					zap.Duration("cost", tDuration),
				)
			}
		}()

		if err := e.consumeSubscribeResponse(ctx, response, false, receiveAt); err != nil {
			return err
		}
		e.pClient.subscribed.setTableSubscribed(tbl.DbId, tbl.TbId)
	} else {
		routineIndex := tbl.TbId % consumerNumber
		key := e.captureReplayClusterKey(&lt, *lt.Ts)
		detachTableLogtail(&response.Logtail)
		recRoutines[routineIndex].sendSubscribeResponse(ctx, response, receiveAt, key)
	}
	// no matter how we consume the response, should update all timestamp.
	e.pClient.receivedLogTailTime.updateTimestamp(consumerNumber, *lt.Ts, receiveAt)
	for i := range recRoutines {
		recRoutines[i].updateTimeFromT(*lt.Ts, receiveAt)
	}
	return nil
}

func dispatchUpdateResponse(
	ctx context.Context,
	e *Engine,
	response *logtail.UpdateResponse,
	recRoutines []*routineController,
	receiveAt time.Time) error {
	list := response.GetLogtailList()

	// loops for mo_database, mo_tables, mo_columns.
	for i := 0; i < len(list); i++ {
		table := list[i].Table
		if table.TbId == catalog.MO_DATABASE_ID {
			if err := e.consumeUpdateLogTail(ctx, list[i], false, receiveAt, *response.To); err != nil {
				return err
			}
		}
	}
	for i := 0; i < len(list); i++ {
		table := list[i].Table
		if table.TbId == catalog.MO_TABLES_ID {
			if err := e.consumeUpdateLogTail(ctx, list[i], false, receiveAt, *response.To); err != nil {
				return err
			}
		}
	}
	for i := 0; i < len(list); i++ {
		table := list[i].Table
		if table.TbId == catalog.MO_COLUMNS_ID {
			if err := e.consumeUpdateLogTail(ctx, list[i], false, receiveAt, *response.To); err != nil {
				return err
			}
		}
	}

	var (
		lastLogtailIndex [consumerNumber]int
		hasLogtail       [consumerNumber]bool
	)
	for i := range lastLogtailIndex {
		lastLogtailIndex[i] = -1
	}
	for index := 0; index < len(list); index++ {
		table := list[index].Table
		if ifShouldNotDistribute(table.DbId, table.TbId) {
			continue
		}
		recIndex := table.TbId % consumerNumber
		lastLogtailIndex[recIndex] = index
	}
	for index := 0; index < len(list); index++ {
		table := list[index].Table
		if ifShouldNotDistribute(table.DbId, table.TbId) {
			continue
		}
		recIndex := table.TbId % consumerNumber
		hasLogtail[recIndex] = true
		e.pClient.subscribed.setTablePendingUpdate(table.DbId, table.TbId, *response.To)
		key := e.captureReplayClusterKey(&list[index], *response.To)
		detachTableLogtail(&list[index])
		recRoutines[recIndex].sendTableLogTailWithTimestamp(
			list[index],
			*response.To,
			lastLogtailIndex[recIndex] == index,
			receiveAt,
			key,
		)
	}
	// should update all the timestamp.
	e.pClient.receivedLogTailTime.updateTimestamp(consumerNumber, *response.To, receiveAt)
	for i := range recRoutines {
		if !hasLogtail[i] {
			recRoutines[i].updateTimeFromT(*response.To, receiveAt)
		}
	}

	n := 0
	for i := range recRoutines {
		n += len(recRoutines[i].signalChan)
	}
	v2.LogTailApplyQueueSizeGauge.Set(float64(n))
	return nil
}

func dispatchUnSubscribeResponse(
	_ context.Context,
	_ *Engine,
	response *logtail.UnSubscribeResponse,
	recRoutines []*routineController,
	receiveAt time.Time, client *service.LogtailClient) error {
	tbl := response.Table
	notDistribute := ifShouldNotDistribute(tbl.DbId, tbl.TbId)
	if notDistribute {
		logutil.Error(
			"logtail.consumer.dispatch.unsubscribe.response.unexpected",
			zap.Uint64("db-id", tbl.DbId),
			zap.Uint64("tbl-id", tbl.TbId),
		)
		return nil
	}
	routineIndex := tbl.TbId % consumerNumber
	recRoutines[routineIndex].sendUnSubscribeResponse(response, receiveAt, client)

	return nil
}

type routineController struct {
	routineId  int
	closeChan  chan bool
	signalChan chan routineControlCmd
	done       chan struct{}

	// two pools to provide cmdConsumeLog and cmdConsumeTime
	cmdLogPool  sync.Pool
	cmdTimePool sync.Pool

	// monitor the consumption speed of logs.
	warningBufferLen int
}

func (rc *routineController) sendSubscribeResponse(
	_ context.Context,
	r *logtail.SubscribeResponse,
	receiveAt time.Time,
	keys ...*readutil.ClusterKeyDescriptor) {
	if l := len(rc.signalChan); l > rc.warningBufferLen {
		rc.warningBufferLen = l
		logutil.Info(
			"logtail.consumer.slow.consume.routine",
			zap.Int("routine-id", rc.routineId),
			zap.Int("signal-chan-len", l),
		)
	}

	rc.send(&cmdToConsumeSub{log: r, receiveAt: receiveAt, clusterKey: firstReplayClusterKey(keys)})
}

func (rc *routineController) sendTableLogTail(r logtail.TableLogtail, receiveAt time.Time) {
	rc.sendTableLogTailWithTimestamp(r, timestamp.Timestamp{}, false, receiveAt)
}

func (rc *routineController) sendTableLogTailWithTimestamp(
	r logtail.TableLogtail,
	applied timestamp.Timestamp,
	notifyApplied bool,
	receiveAt time.Time,
	keys ...*readutil.ClusterKeyDescriptor) {
	if l := len(rc.signalChan); l > rc.warningBufferLen {
		rc.warningBufferLen = l
		logutil.Info(
			"logtail.consumer.slow.send.table.log.tail",
			zap.Int("routine-id", rc.routineId),
			zap.Int("signal-chan-len", l),
		)
	}

	log := rc.cmdLogPool.Get().(*cmdToConsumeLog)
	log.log = r
	log.applied = applied
	log.notifyApplied = notifyApplied
	log.receiveAt = receiveAt
	log.clusterKey = firstReplayClusterKey(keys)
	if !rc.send(log) {
		log.log = logtail.TableLogtail{}
		log.applied = timestamp.Timestamp{}
		log.notifyApplied = false
		log.receiveAt = time.Time{}
		log.clusterKey = nil
		rc.cmdLogPool.Put(log)
	}
}

func (rc *routineController) updateTimeFromT(
	t timestamp.Timestamp,
	receiveAt time.Time) {
	if l := len(rc.signalChan); l > rc.warningBufferLen {
		rc.warningBufferLen = l
		logutil.Info(
			"logtail.consumer.slow.update.time",
			zap.Int("routine-id", rc.routineId),
			zap.Int("signal-chan-len", l),
		)
	}

	updateTime := rc.cmdTimePool.Get().(*cmdToUpdateTime)
	updateTime.time = t
	updateTime.receiveAt = receiveAt
	if !rc.send(updateTime) {
		updateTime.time = timestamp.Timestamp{}
		updateTime.receiveAt = time.Time{}
		rc.cmdTimePool.Put(updateTime)
	}
}

func (rc *routineController) sendUnSubscribeResponse(r *logtail.UnSubscribeResponse, receiveAt time.Time, client *service.LogtailClient) {
	// debug for issue #10138.
	if l := len(rc.signalChan); l > rc.warningBufferLen {
		rc.warningBufferLen = l
		logutil.Info(
			"logtail.consumer.slow.send.unsubscribe.response",
			zap.Int("routine-id", rc.routineId),
			zap.Int("signal-chan-len", l),
		)
	}

	rc.send(&cmdToConsumeUnSub{log: r, receiveAt: receiveAt, client: client})
}

func (rc *routineController) close() {
	if rc.done == nil {
		select {
		case rc.closeChan <- true:
		default:
		}
		return
	}
	select {
	case rc.closeChan <- true:
	case <-rc.done:
	}
}

func (rc *routineController) wait() {
	if rc.done != nil {
		<-rc.done
	}
}

func (rc *routineController) send(cmd routineControlCmd) bool {
	if rc.done == nil {
		rc.signalChan <- cmd
		return true
	}
	select {
	case rc.signalChan <- cmd:
		return true
	case <-rc.done:
		return false
	}
}

func (c *PushClient) createRoutineToConsumeLogTails(
	ctx context.Context, routineId int, signalBufferLength int, e *Engine,
) *routineController {

	singleRoutineToConsumeLogTail := func(ctx context.Context, engine *Engine, receiver *routineController, errRet chan error) {
		defer close(receiver.done)
		errHappen := false
		for {
			select {
			case <-ctx.Done():
				return

			case cmd := <-receiver.signalChan:
				if cmd == nil {
					return
				}
				if errHappen {
					continue
				}
				if err := cmd.action(ctx, engine, receiver); err != nil {
					errHappen = true
					// The supervisor may already have exited on owner cancellation.
					select {
					case errRet <- err:
					case <-ctx.Done():
						return
					}
				}

			case <-receiver.closeChan:
				return
			}
		}
	}

	controller := &routineController{
		routineId:  routineId,
		closeChan:  make(chan bool, 1),
		signalChan: make(chan routineControlCmd, signalBufferLength),
		done:       make(chan struct{}),
		cmdLogPool: sync.Pool{
			New: func() any {
				return &cmdToConsumeLog{}
			},
		},
		cmdTimePool: sync.Pool{
			New: func() any {
				return &cmdToUpdateTime{}
			},
		},

		// Debug for issue #10138.
		warningBufferLen: int(float64(signalBufferLength) * consumerWarningPercent),
	}

	if !c.runOwned(func() {
		singleRoutineToConsumeLogTail(ctx, e, controller, c.consumeErrC)
	}) {
		close(controller.done)
	}

	return controller
}

// a signal to control the routine which is responsible for consuming log tail.
type routineControlCmd interface {
	action(ctx context.Context, e *Engine, ctrl *routineController) error
}

type cmdToConsumeSub struct {
	clusterKey *readutil.ClusterKeyDescriptor
	log        *logtail.SubscribeResponse
	receiveAt  time.Time
}
type cmdToConsumeLog struct {
	clusterKey    *readutil.ClusterKeyDescriptor
	log           logtail.TableLogtail
	applied       timestamp.Timestamp
	notifyApplied bool
	receiveAt     time.Time
}
type cmdToUpdateTime struct {
	time      timestamp.Timestamp
	receiveAt time.Time
}
type cmdToConsumeUnSub struct {
	log       *logtail.UnSubscribeResponse
	receiveAt time.Time
	client    *service.LogtailClient
}

func (cmd *cmdToConsumeSub) action(ctx context.Context, e *Engine, ctrl *routineController) error {
	response := cmd.log
	if err := e.consumeSubscribeResponse(ctx, response, true, cmd.receiveAt, cmd.clusterKey); err != nil {
		return err
	}
	lt := response.GetLogtail()
	tbl := lt.GetTable()
	e.pClient.subscribed.setTableSubRspReceived(tbl.DbId, tbl.TbId)
	return nil
}

func (cmd *cmdToConsumeLog) action(ctx context.Context, e *Engine, ctrl *routineController) error {
	defer func() {
		cmd.log = logtail.TableLogtail{}
		cmd.applied = timestamp.Timestamp{}
		cmd.notifyApplied = false
		cmd.receiveAt = time.Time{}
		cmd.clusterKey = nil
		ctrl.cmdLogPool.Put(cmd)
	}()
	response := cmd.log
	if err := e.consumeUpdateLogTail(ctx, response, true, cmd.receiveAt, cmd.applied, cmd.clusterKey); err != nil {
		return err
	}
	table := response.GetTable()
	if table != nil {
		e.pClient.subscribed.clearTablePendingUpdate(table.DbId, table.TbId, cmd.applied)
	}
	if cmd.notifyApplied {
		e.pClient.receivedLogTailTime.updateTimestamp(ctrl.routineId, cmd.applied, cmd.receiveAt)
	}
	return nil
}

func (cmd *cmdToUpdateTime) action(ctx context.Context, e *Engine, ctrl *routineController) error {
	defer ctrl.cmdTimePool.Put(cmd)
	e.pClient.receivedLogTailTime.updateTimestamp(ctrl.routineId, cmd.time, cmd.receiveAt)
	return nil
}

func (cmd *cmdToConsumeUnSub) action(ctx context.Context, e *Engine, _ *routineController) error {
	table := cmd.log.Table
	//e.cleanMemoryTableWithTable(table.DbId, table.TbId)
	e.pClient.subscribed.setTableUnsubscribeFromClient(table.DbId, table.TbId, cmd.client)
	return nil
}

func (e *Engine) consumeSubscribeResponse(
	ctx context.Context,
	rp *logtail.SubscribeResponse,
	lazyLoad bool,
	receiveAt time.Time,
	keys ...*readutil.ClusterKeyDescriptor) error {
	lt := rp.GetLogtail()
	applied := timestamp.Timestamp{}
	if lt.Ts != nil {
		applied = *lt.Ts
	}
	return updatePartitionOfPush(ctx, e, &lt, lazyLoad, receiveAt, true, applied, keys...)
}

func (e *Engine) consumeUpdateLogTail(
	ctx context.Context,
	rp logtail.TableLogtail,
	lazyLoad bool,
	receiveAt time.Time,
	applied timestamp.Timestamp,
	keys ...*readutil.ClusterKeyDescriptor) error {
	return updatePartitionOfPush(ctx, e, &rp, lazyLoad, receiveAt, false, applied, keys...)
}

// updatePartitionOfPush is the partition update method of log tail push model.
func updatePartitionOfPush(
	ctx context.Context,
	e *Engine,
	tl *logtail.TableLogtail,
	lazyLoad bool,
	receiveAt time.Time,
	isSub bool,
	applied timestamp.Timestamp,
	keys ...*readutil.ClusterKeyDescriptor) (err error) {
	start := time.Now()
	v2.LogTailApplyLatencyDurationHistogram.Observe(start.Sub(receiveAt).Seconds())
	defer func() {
		v2.LogTailApplyDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	// after consume the logtail, enqueue it to global stats.
	defer func() {
		t0 := time.Now()
		e.globalStats.enqueue(tl)
		v2.LogtailUpdatePartitonEnqueueGlobalStatsDurationHistogram.Observe(time.Since(t0).Seconds())
	}()

	// get table info by table id
	dbId, tblId := tl.Table.GetDbId(), tl.Table.GetTbId()

	t0 := time.Now()
	partition := e.GetOrCreateLatestPart(ctx, uint64(tl.Table.AccId), dbId, tblId)
	v2.LogtailUpdatePartitonGetPartitionDurationHistogram.Observe(time.Since(t0).Seconds())

	t0 = time.Now()
	lockErr := partition.Lock(ctx)
	if lockErr != nil {
		v2.LogtailUpdatePartitonGetLockDurationHistogram.Observe(time.Since(t0).Seconds())
		return lockErr
	}
	defer partition.Unlock()
	v2.LogtailUpdatePartitonGetLockDurationHistogram.Observe(time.Since(t0).Seconds())

	if !partition.TableInfoOK {
		partition.TableInfo.ID = tblId
		partition.TableInfo.Name = tl.Table.GetTbName()
		partition.TableInfo.PrimarySeqnum = int(tl.Table.GetPrimarySeqnum())
		partition.TableInfoOK = true
	}

	state, doneMutate := partition.MutateState()

	var (
		ckpStart types.TS
		ckpEnd   types.TS
	)

	if lazyLoad {
		if len(tl.CkpLocation) > 0 {
			t0 = time.Now()
			ckpStart, ckpEnd = parseCkpDuration(tl)
			v2.LogtailUpdatePartitonHandleCheckpointDurationHistogram.Observe(time.Since(t0).Seconds())
		}

		t0 = time.Now()
		err = consumeLogTail(
			ctx,
			partition.TableInfo.PrimarySeqnum,
			e,
			state,
			tl,
			isSub,
			keys...,
		)
		v2.LogtailUpdatePartitonConsumeLogtailDurationHistogram.Observe(time.Since(t0).Seconds())

	} else {
		if len(tl.CkpLocation) > 0 {
			t0 = time.Now()
			//TODO::
			ckpStart, ckpEnd = parseCkpDuration(tl)
			v2.LogtailUpdatePartitonHandleCheckpointDurationHistogram.Observe(time.Since(t0).Seconds())
		}
		t0 = time.Now()
		err = consumeCkpsAndLogTail(ctx, partition.TableInfo.PrimarySeqnum, e, state, tl, dbId, tblId, isSub, keys...)
		v2.LogtailUpdatePartitonConsumeLogtailDurationHistogram.Observe(time.Since(t0).Seconds())
	}

	if err != nil {
		logutil.Error(
			"logtail.consumer.update.partition.of.push.error",
			zap.Uint64("tbl-id", tblId),
			zap.String("table-name", partition.TableInfo.Name),
			zap.Error(err),
		)
		return err
	}

	//After consume checkpoints finished ,then update the start and end of
	//the table's partition and catalog cache.
	if isSub {
		if len(tl.CkpLocation) != 0 {
			if !ckpStart.IsEmpty() || !ckpEnd.IsEmpty() {
				t0 = time.Now()
				state.UpdateDuration(ckpStart, types.MaxTs())
				if lazyLoad {
					state.AppendCheckpoint(tl.CkpLocation, partition)
				}
				// else {
				//Notice that the checkpoint duration is same among all mo system tables,
				//such as mo_databases, mo_tables, mo_columns.
				//	e.GetLatestCatalogCache().UpdateDuration(ckpStart, types.MaxTs())

				v2.LogtailUpdatePartitonUpdateTimestampsDurationHistogram.Observe(time.Since(t0).Seconds())
			}
		} else {
			state.UpdateDuration(types.TS{}, types.MaxTs())
			// leave this to replayCatalogCache
			// if !lazyLoad {
			// 	e.GetLatestCatalogCache().UpdateDuration(types.TS{}, types.MaxTs())
			// }
		}
	}

	if applied.IsEmpty() && tl.Ts != nil {
		applied = *tl.Ts
	}
	state.UpdateAppliedTo(types.TimestampToTS(applied))

	doneMutate()

	return nil
}

func consumeLogTail(
	ctx context.Context,
	primarySeqnum int,
	engine *Engine,
	state *logtailreplay.PartitionState,
	lt *logtail.TableLogtail,
	isSub bool,
	keys ...*readutil.ClusterKeyDescriptor,
) error {
	// return hackConsumeLogtail(ctx, primarySeqnum, engine, state, lt)
	if lt.Table.DbName == "" {
		panic(fmt.Sprintf("missing fields %v", lt.Table.String()))
	}
	t0 := time.Now()
	for i := 0; i < len(lt.Commands); i++ {
		if err := consumeEntry(ctx, primarySeqnum,
			engine, engine.GetLatestCatalogCache(), state, &lt.Commands[i], isSub, keys...); err != nil {
			return err
		}
	}

	if catalog.IsSystemTable(lt.Table.TbId) {
		v2.LogtailUpdatePartitonConsumeLogtailCatalogTableDurationHistogram.Observe(time.Since(t0).Seconds())
	} else {
		v2.LogtailUpdatePartitonConsumeLogtailDurationHistogram.Observe(time.Since(t0).Seconds())
	}
	return nil
}

func parseCkpDuration(lt *logtail.TableLogtail) (start types.TS, end types.TS) {
	locationsAndVersions := strings.Split(lt.CkpLocation, ";")
	//check whether metLoc contains duration: [start, end]
	if !strings.Contains(locationsAndVersions[len(locationsAndVersions)-1], "[") {
		return
	}

	newlocs := locationsAndVersions[:len(locationsAndVersions)-1]
	lt.CkpLocation = strings.Join(newlocs, ";")

	duration := locationsAndVersions[len(locationsAndVersions)-1]
	pos1 := strings.Index(duration, "[")
	pos2 := strings.Index(duration, "]")
	sub := duration[pos1+1 : pos2]
	ds := strings.Split(sub, "_")
	return types.StringToTS(ds[0]), types.StringToTS(ds[1])
}

func consumeCkpsAndLogTail(
	ctx context.Context,
	primarySeqnum int,
	engine *Engine,
	state *logtailreplay.PartitionState,
	lt *logtail.TableLogtail,
	databaseId uint64,
	tableId uint64,
	isSub bool,
	keys ...*readutil.ClusterKeyDescriptor,
) (err error) {
	var closeCBs []func()
	if err = taeLogtail.ConsumeCheckpointEntries(
		ctx,
		engine.service,
		lt.CkpLocation,
		tableId, lt.Table.TbName,
		databaseId, lt.Table.DbName,
		state.HandleObjectEntry,
		engine.mp, engine.fs); err != nil {
		return
	}
	defer func() {
		for _, cb := range closeCBs {
			if cb != nil {
				cb()
			}
		}
	}()
	return consumeLogTail(ctx, primarySeqnum, engine, state, lt, isSub, keys...)
}

func firstReplayClusterKey(keys []*readutil.ClusterKeyDescriptor) *readutil.ClusterKeyDescriptor {
	if len(keys) == 1 {
		return keys[0]
	}
	return nil
}

// captureReplayClusterKey runs only at serialized dispatch, after catalog
// application and before user work is enqueued. Worker lag cannot change it.
func (e *Engine) captureReplayClusterKey(tail *logtail.TableLogtail, at timestamp.Timestamp) *readutil.ClusterKeyDescriptor {
	if tail == nil || tail.Table == nil || at.IsEmpty() {
		return nil
	}
	table := tail.Table
	e.RLock()
	partition := e.partitions[[2]uint64{table.DbId, table.TbId}]
	e.RUnlock()
	if partition != nil && !partition.Snapshot().WantsClusterKeyMetadata() {
		return nil
	}
	candidate := false
	for _, entry := range tail.Commands {
		if entry.EntryType != api.Entry_Insert || entry.Bat.Len() == 0 || logtailreplay.IsMetaEntry(entry.TableName) {
			continue
		}
		for _, attr := range entry.Attrs {
			if strings.HasPrefix(attr, catalog.PrefixCBColName) {
				candidate = true
				break
			}
		}
		if candidate {
			break
		}
	}
	if !candidate {
		return nil
	}
	e.pClient.dca.Lock()
	defer e.pClient.dca.Unlock()
	if !e.pClient.dca.replayed {
		return nil
	}
	return e.GetLatestCatalogCache().ReplayClusterKey(uint32(table.AccId), table.DbId, table.TbId, table.TbName, at)
}
