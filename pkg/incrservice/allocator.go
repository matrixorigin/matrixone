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
	logger  *log.MOLogger
	store   IncrValueStore
	c       chan action
	done    chan struct{}
	stopper *stopper.Stopper
	mu      sync.RWMutex
	closed  bool
}

func newValueAllocator(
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
	select {
	case <-c:
	case <-ctx.Done():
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

// The plan owns only immutable input and private output storage: the caller
// can stop waiting while an accepted allocator action still owns its borrow.
func (a *allocator) allocatePlanned(
	ctx context.Context,
	tableID uint64,
	col string,
	plan offsetPlan,
	txnOp client.TxnOperator,
) error {
	accountID, err := getAccountID(ctx)
	if err != nil {
		return err
	}
	result := make(chan error, 1)
	if err := a.enqueue(ctx, action{
		ctx: ctx, txnOp: txnOp, accountID: accountID, actionType: allocType,
		tableID: tableID, col: col, plan: plan,
		applyAllocate: func(_, _ uint64, _ timestamp.Timestamp, err error) { result <- err },
	}); err != nil {
		return err
	}
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-a.done:
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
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
	return a.enqueue(ctx, action{
		ctx:           ctx,
		txnOp:         txnOp,
		accountID:     accountId,
		actionType:    allocType,
		tableID:       tableID,
		col:           col,
		count:         count,
		applyAllocate: apply})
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
	colIndex int,
	colName string,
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
		colIndex:    colIndex,
		col:         colName,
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
	accepted := false
	// Unlock the queue before returning the borrow: its final exit may
	// schedule transaction rollback and run allocator-cache callbacks.
	defer func() {
		if !accepted && act.release != nil {
			act.release()
		}
	}()
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if act.txnOp != nil {
		// An accepted action borrows the caller's workspace even if the caller
		// stops waiting. Register before publication so rollback/restart also
		// waits for actions that have not reached the worker yet.
		borrowedCtx, cancel := context.WithCancel(ctx)
		op := act.txnOp
		token, err := client.TryEnterRunSqlWithTokenAndSQL(op, cancel, "<AUTO_INCREMENT allocator>")
		if err != nil {
			cancel()
			return err
		}
		ctx, act.ctx = borrowedCtx, borrowedCtx
		act.release = func() {
			cancel()
			op.ExitRunSqlWithToken(token)
		}
	}
	select {
	case a.c <- act:
		accepted = true
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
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
			a.doAction(act)
		}
	}
}

func (a *allocator) doAction(act action) {
	if act.release != nil {
		defer act.release()
	}
	if act.ctx != nil {
		if err := context.Cause(act.ctx); err != nil {
			if act.actionType == allocType {
				act.applyAllocate(0, 0, timestamp.Timestamp{}, err)
			} else {
				act.applyUpdate(err)
			}
			return
		}
	}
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

func (a *allocator) doForceSetOffset(act action) {
	baseCtx := act.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx := defines.AttachAccountId(baseCtx, act.accountID)
	ctx, cancel := context.WithTimeoutCause(ctx, defaultForceSetOffsetTimeout, moerr.CauseDoForceSetOffset)
	defer cancel()
	err := a.store.ForceSetOffset(ctx, act.tableID, act.colIndex, act.col, act.minValue, act.txnOp)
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

	var from, to uint64
	var lastAllocateAt timestamp.Timestamp
	var err error
	if act.plan == nil {
		from, to, lastAllocateAt, err = a.store.Allocate(ctx, act.tableID, act.col, act.count, act.txnOp)
	} else {
		from, to, lastAllocateAt, err = a.store.AllocatePlanned(ctx, act.tableID, act.col, act.plan, act.txnOp)
	}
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
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	drained := make(chan struct{})
	a.c <- action{
		actionType:  barrierType,
		applyUpdate: func(error) { close(drained) },
	}
	<-drained
	a.closed = true
	close(a.done)
	a.mu.Unlock()
	a.stopper.Stop()
}

var (
	allocType       = 0
	updateType      = 1
	forceUpdateType = 2
	barrierType     = 3
)

type action struct {
	release       func()
	ctx           context.Context
	txnOp         client.TxnOperator
	accountID     uint32
	actionType    int
	tableID       uint64
	col           string
	colIndex      int
	count         int
	plan          offsetPlan
	minValue      uint64
	applyAllocate func(uint64, uint64, timestamp.Timestamp, error)
	applyUpdate   func(error)
}

func getAccountID(ctx context.Context) (uint32, error) {
	return defines.GetAccountId(ctx)
}
