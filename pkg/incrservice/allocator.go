// Copyright 2023 Matrix Origin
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

package incrservice

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

const (
	defaultAllocateTimeout       = time.Minute * 3
	defaultForceSetOffsetTimeout = time.Second * 10
)

type allocator struct {
	logger       *log.MOLogger
	store        IncrValueStore
	c            chan action
	done         chan struct{}
	publicCtx    context.Context
	cancelPublic context.CancelFunc
	stopper      *stopper.Stopper
	mu           sync.RWMutex
	closed       bool
}

func newValueAllocator(
	parent context.Context,
	sid string,
	store IncrValueStore,
) valueAllocator {
	a := &allocator{
		logger:  getLogger(sid).Named("incrservice"),
		c:       make(chan action, 1024),
		done:    make(chan struct{}),
		stopper: stopper.NewStopper("valueAllocator"),
		store:   store,
	}
	a.publicCtx, a.cancelPublic = context.WithCancel(parent)
	a.adjust()
	a.stopper.RunTask(a.run)
	return a
}

func (a *allocator) adjust() {
	if a.store == nil {
		a.store = NewMemStore()
	}
}

func (a *allocator) allocate(
	ctx context.Context,
	tableID uint64,
	key string,
	count int,
	txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	c := make(chan struct{})
	//UT test find race here
	var from, to atomic.Uint64
	var err error
	var err2 atomic.Value
	var lastAllocateAt timestamp.Timestamp
	err = a.asyncAllocate(
		ctx,
		tableID,
		key,
		count,
		txnOp,
		func(
			v1, v2 uint64,
			allocatedAt timestamp.Timestamp,
			e error) {
			from.Store(v1)
			to.Store(v2)
			if e != nil {
				err2.Store(e)
			}
			if !allocatedAt.IsEmpty() {
				lastAllocateAt = allocatedAt
			}
			close(c)
		})
	if err != nil {
		return 0, 0, timestamp.Timestamp{}, err
	}
	// Public reservations may commit concurrently with caller cancellation.
	// Collect the bounded worker's result so the column can retain the grant.
	var canceled <-chan struct{}
	if txnOp != nil {
		canceled = ctx.Done()
	}
	select {
	case <-c:
	case <-canceled:
		return 0, 0, timestamp.Timestamp{}, context.Cause(ctx)
	case <-a.done:
		return 0, 0, timestamp.Timestamp{}, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if v := err2.Load(); v != nil {
		if e, ok := v.(error); ok && e != nil {
			return 0, 0, timestamp.Timestamp{}, e
		}
	}
	return from.Load(), to.Load(), lastAllocateAt, err
}

func (a *allocator) asyncAllocate(
	ctx context.Context,
	tableID uint64,
	col string,
	count int,
	txnOp client.TxnOperator,
	apply func(uint64, uint64, timestamp.Timestamp, error)) error {
	accountId, err := getAccountID(ctx)
	if err != nil {
		return err
	}
	// Admission belongs to the caller. Once admitted, the public grant
	// belongs to the shared cache and keeps the request's tenant and epoch.
	if txnOp != nil {
		return a.enqueue(ctx, action{
			ctx: ctx, txnOp: txnOp, accountID: accountId, actionType: allocType,
			tableID: tableID, col: col, count: count, applyAllocate: apply,
		})
	}
	opCtx, cancel := context.WithTimeoutCause(context.WithoutCancel(ctx), defaultAllocateTimeout, moerr.CauseDoAllocate)
	stop := context.AfterFunc(a.publicCtx, cancel)
	release := func() {
		stop()
		cancel()
	}
	err = a.enqueue(ctx, action{
		ctx: opCtx, accountID: accountId, actionType: allocType,
		tableID: tableID, col: col, count: count,
		applyAllocate: func(from, to uint64, ts timestamp.Timestamp, err error) {
			release()
			apply(from, to, ts, err)
		},
	})
	if err != nil {
		release()
	}
	return err
}

func (a *allocator) updateMinValue(
	ctx context.Context,
	tableID uint64,
	col string,
	minValue uint64,
	txnOp client.TxnOperator) error {
	var err error
	var accountId uint32
	accountId, err = getAccountID(ctx)
	if err != nil {
		return err
	}
	c := make(chan struct{})
	fn := func(e error) {
		err = e
		close(c)
	}
	if err := a.enqueue(ctx, action{
		ctx:         ctx,
		txnOp:       txnOp,
		accountID:   accountId,
		actionType:  updateType,
		tableID:     tableID,
		col:         col,
		minValue:    minValue,
		applyUpdate: fn,
	}); err != nil {
		return err
	}
	select {
	case <-c:
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-a.done:
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return err
}

func (a *allocator) forceSetOffset(
	ctx context.Context,
	tableID uint64,
	col string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	accountID, err := getAccountID(ctx)
	if err != nil {
		return err
	}
	done := make(chan struct{})
	if err := a.enqueue(ctx, action{
		ctx:         ctx,
		txnOp:       txnOp,
		accountID:   accountID,
		actionType:  forceUpdateType,
		tableID:     tableID,
		col:         col,
		minValue:    offset,
		applyUpdate: func(e error) { err = e; close(done) },
	}); err != nil {
		return err
	}
	select {
	case <-done:
		return err
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-a.done:
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
}

func (a *allocator) enqueue(ctx context.Context, act action) error {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	var workDone <-chan struct{}
	if act.ctx != nil {
		workDone = act.ctx.Done()
	}
	select {
	case a.c <- act:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-workDone:
		return context.Cause(act.ctx)
	case <-a.done:
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
}

func (a *allocator) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case act := <-a.c:
			switch act.actionType {
			case allocType:
				a.doAllocate(act)
			case updateType:
				a.doUpdate(act)
			case forceUpdateType:
				a.doForceSetOffset(act)
			case barrierType:
				act.applyUpdate(nil)
			}
		}
	}
}

func (a *allocator) doForceSetOffset(act action) {
	baseCtx := act.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx := defines.AttachAccountId(baseCtx, act.accountID)
	ctx, cancel := context.WithTimeoutCause(ctx, defaultForceSetOffsetTimeout, moerr.CauseDoForceSetOffset)
	defer cancel()
	if err := context.Cause(ctx); err != nil {
		act.applyUpdate(err)
		return
	}
	err := a.store.ForceSetOffset(ctx, act.tableID, act.col, act.minValue, act.txnOp)
	err = moerr.AttachCause(ctx, err)
	act.applyUpdate(err)
}

func (a *allocator) doAllocate(act action) {
	baseCtx := act.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx := defines.AttachAccountId(baseCtx, act.accountID)
	ctx, cancel := context.WithTimeoutCause(ctx, defaultAllocateTimeout, moerr.CauseDoAllocate)
	defer cancel()

	if err := context.Cause(ctx); err != nil {
		act.applyAllocate(0, 0, timestamp.Timestamp{}, err)
		return
	}

	from, to, lastAllocateAt, err := a.store.Allocate(
		ctx,
		act.tableID,
		act.col,
		act.count,
		act.txnOp)
	err = moerr.AttachCause(ctx, err)
	if a.logger.Enabled(zap.DebugLevel) {
		a.logger.Debug(
			"allocate new range",
			zap.String("key", act.col),
			zap.Int("count", act.count),
			zap.Uint64("value", from),
			zap.Uint64("next", to),
			zap.Error(err))
	}

	act.applyAllocate(from, to, lastAllocateAt, err)
}

func (a *allocator) doUpdate(act action) {
	baseCtx := act.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx := defines.AttachAccountId(baseCtx, act.accountID)
	ctx, cancel := context.WithTimeoutCause(ctx, time.Second*10, moerr.CauseDoUpdate)
	defer cancel()

	err := a.store.UpdateMinValue(
		ctx,
		act.tableID,
		act.col,
		act.minValue,
		act.txnOp)
	err = moerr.AttachCause(ctx, err)
	if a.logger.Enabled(zap.DebugLevel) {
		a.logger.Debug(
			"update range min value",
			zap.String("key", act.col),
			zap.Int("count", act.count),
			zap.Uint64("min-value", act.minValue),
			zap.Error(err))
	}
	act.applyUpdate(err)
}

func (a *allocator) close() {
	a.cancelPublic()
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		<-a.done
		return
	}
	a.closed = true
	a.mu.Unlock()

	drained := make(chan struct{})
	a.c <- action{
		actionType:  barrierType,
		applyUpdate: func(error) { close(drained) },
	}
	<-drained
	a.stopper.Stop()
	close(a.done)
}

var (
	allocType       = 0
	updateType      = 1
	forceUpdateType = 2
	barrierType     = 3
)

type action struct {
	ctx           context.Context
	txnOp         client.TxnOperator
	accountID     uint32
	actionType    int
	tableID       uint64
	col           string
	count         int
	minValue      uint64
	applyAllocate func(uint64, uint64, timestamp.Timestamp, error)
	applyUpdate   func(error)
}

func getAccountID(ctx context.Context) (uint32, error) {
	return defines.GetAccountId(ctx)
}
