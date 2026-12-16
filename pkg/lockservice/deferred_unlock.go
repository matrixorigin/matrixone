// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lockservice

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

// BoundedUnlockStatus reports the terminal outcome of a bounded transaction unlock.
type BoundedUnlockStatus uint8

const (
	// BoundedUnlockNone indicates no bounded unlock has been executed.
	BoundedUnlockNone BoundedUnlockStatus = iota
	// BoundedUnlockInlineReleased indicates inline unlock completed synchronously
	// and every lock held by the transaction has been released.
	BoundedUnlockInlineReleased
	// BoundedUnlockDeferredQueued indicates inline unlock did not finish within
	// the bounded wait and cleanup ownership was queued for background sweeping.
	BoundedUnlockDeferredQueued
	// BoundedUnlockFailed indicates bounded unlock did not release the locks inline
	// and could not queue deferred cleanup (for example, invalid input, stopper
	// rejection, or a closing lockservice whose Close owns remaining cleanup).
	BoundedUnlockFailed
)

func (s BoundedUnlockStatus) String() string {
	switch s {
	case BoundedUnlockNone:
		return "none"
	case BoundedUnlockInlineReleased:
		return "inline_released"
	case BoundedUnlockDeferredQueued:
		return "deferred_queued"
	case BoundedUnlockFailed:
		return "failed"
	default:
		return "unknown"
	}
}

const (
	defaultMaxDeferredUnlocks    = 64
	defaultMaxBoundedUnlockTotal = 256
	maxDeferredUnlockConcurrency = 8
	deferredUnlockRetryDelay     = time.Second
	deferredUnlockAttemptWait    = time.Second
)

type deferredUnlockEntry struct {
	txnID       []byte
	commitTS    timestamp.Timestamp
	nextAttempt time.Time
}

type deferredUnlockController struct {
	mu            sync.Mutex
	pending       map[string]deferredUnlockEntry
	inflight      int
	notFull       chan struct{}
	wake          chan struct{}
	workerRunning bool
	workerGen     uint64

	// Optional test overrides and counters; zero uses package defaults.
	maxPending        int
	maxTotal          int
	retryDelay        time.Duration
	attemptWait       time.Duration
	sweeperRuns       int
	activeSweepers    int
	maxActiveSweepers int
	beforeDeferExit   func()
}

func (c *deferredUnlockController) pendingLimitLocked() int {
	if c.maxPending > 0 {
		return c.maxPending
	}
	return defaultMaxDeferredUnlocks
}

func (c *deferredUnlockController) totalLimitLocked() int {
	if c.maxTotal > 0 {
		return c.maxTotal
	}
	return defaultMaxBoundedUnlockTotal
}

func (c *deferredUnlockController) canAdmitLocked() bool {
	return len(c.pending) < c.pendingLimitLocked() &&
		len(c.pending)+c.inflight < c.totalLimitLocked()
}

func (c *deferredUnlockController) retryInterval() time.Duration {
	c.mu.Lock()
	delay := c.retryDelay
	c.mu.Unlock()
	if delay > 0 {
		return delay
	}
	return deferredUnlockRetryDelay
}

func (c *deferredUnlockController) attemptTimeout() time.Duration {
	c.mu.Lock()
	wait := c.attemptWait
	c.mu.Unlock()
	if wait > 0 {
		return wait
	}
	return deferredUnlockAttemptWait
}

func (c *deferredUnlockController) signalNotFullLocked() {
	if c.notFull != nil && c.canAdmitLocked() {
		close(c.notFull)
		c.notFull = nil
	}
}

func (c *deferredUnlockController) pendingCount() int {
	c.mu.Lock()
	n := len(c.pending)
	c.mu.Unlock()
	return n
}

func (c *deferredUnlockController) inflightCount() int {
	c.mu.Lock()
	n := c.inflight
	c.mu.Unlock()
	return n
}

func (c *deferredUnlockController) clear() {
	c.mu.Lock()
	cleared := len(c.pending)
	clear(c.pending)
	c.inflight = 0
	if c.notFull != nil {
		close(c.notFull)
		c.notFull = nil
	}
	c.workerRunning = false
	c.workerGen++
	if cleared > 0 {
		v2.LockServiceDeferredUnlockPendingGauge.Sub(float64(cleared))
	}
	c.mu.Unlock()
}

// BoundedUnlockToken tracks one admitted bounded-unlock transaction (both user
// and internal transactions such as CDC registration). It enforces the hard
// invariant len(pending)+inflight <= totalLimit without rejecting healthy
// concurrent work with ErrAllCNServersBusy.
type BoundedUnlockToken struct {
	service *service
	done    atomic.Bool
}

// AcquireBoundedUnlock admits a bounded-unlock transaction before it acquires
// any locks. When remote unlock is healthy, up to totalLimit (256) concurrent
// transactions run inline without waiting or touching deferred cleanup. Above
// that ceiling or when stuck deferred unlocks reach pendingLimit (64), callers
// wait cancellably until capacity frees up, ctx expires, or lockservice closes.
func AcquireBoundedUnlock(ctx context.Context, ls LockService) (*BoundedUnlockToken, error) {
	s, ok := ls.(*service)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("lock service does not support bounded transaction unlock")
	}
	for {
		s.lifecycle.RLock()
		closing := s.lifecycle.closing
		serviceCtx := s.lifecycle.ctx
		s.lifecycle.RUnlock()
		if closing {
			return nil, moerr.NewBackendClosedNoCtx()
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		c := &s.deferredUnlock
		c.mu.Lock()
		if c.canAdmitLocked() {
			c.inflight++
			c.mu.Unlock()
			return &BoundedUnlockToken{service: s}, nil
		}
		if c.notFull == nil {
			c.notFull = make(chan struct{})
		}
		wait := c.notFull
		c.mu.Unlock()

		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-serviceCtx.Done():
			return nil, moerr.NewBackendClosedNoCtx()
		}
	}
}

// Release frees an unused or healthy-completed token exactly once.
func (t *BoundedUnlockToken) Release() {
	if t == nil || t.done.Swap(true) {
		return
	}
	c := &t.service.deferredUnlock
	c.mu.Lock()
	if c.inflight > 0 {
		c.inflight--
	}
	c.signalNotFullLocked()
	c.mu.Unlock()
}

// Unlock attempts inline unlock within ctx first. Healthy unlocks finish
// synchronously and release the token without touching deferred cleanup or
// spawning background tasks. If inline cleanup fails or times out, ownership
// transfers atomically from inflight to the lockservice-managed sweeper before
// returning so remote locks remain live until cleanup succeeds or Close runs.
func (t *BoundedUnlockToken) Unlock(ctx context.Context, txnID []byte, commitTS timestamp.Timestamp) error {
	_, err := t.UnlockWithStatus(ctx, txnID, commitTS)
	return err
}

// UnlockWithStatus performs bounded unlock and returns the exact terminal
// status alongside any error. Only BoundedUnlockInlineReleased guarantees that
// all locks held by txnID were released synchronously before returning.
func (t *BoundedUnlockToken) UnlockWithStatus(
	ctx context.Context,
	txnID []byte,
	commitTS timestamp.Timestamp,
) (BoundedUnlockStatus, error) {
	if t == nil || t.service == nil {
		return BoundedUnlockFailed, moerr.NewInternalErrorNoCtx("lock service does not support bounded transaction unlock")
	}
	if len(txnID) == 0 {
		t.Release()
		return BoundedUnlockFailed, moerr.NewInternalErrorNoCtx("cannot register an empty external transaction ID")
	}
	s := t.service
	admitted, err := s.unlockWithContextAdmitted(ctx, txnID, commitTS)
	if !admitted {
		// Service admission is sealed for Close; inline unlock did not run and
		// remote locks may remain held until Close finishes.
		t.Release()
		return BoundedUnlockFailed, nil
	}
	if err == nil {
		t.Release()
		return BoundedUnlockInlineReleased, nil
	}
	queued, enqueueErr := s.enqueueDeferredUnlock(txnID, commitTS, t)
	if enqueueErr != nil {
		t.Release()
		if ctx.Err() != nil && moerr.IsMoErrCode(enqueueErr, moerr.ErrBackendClosed) {
			return BoundedUnlockFailed, nil
		}
		return BoundedUnlockFailed, enqueueErr
	}
	if !queued {
		// Service is closing; token was released by enqueueDeferredUnlock and
		// Close owns remaining local and remote lock cleanup.
		if ctx.Err() != nil {
			return BoundedUnlockFailed, nil
		}
		return BoundedUnlockFailed, err
	}
	if ctx.Err() != nil {
		// A canceled or expired wait does not change the already-decided outcome.
		return BoundedUnlockDeferredQueued, nil
	}
	return BoundedUnlockDeferredQueued, err
}

func (s *service) enqueueDeferredUnlock(txnID []byte, commitTS timestamp.Timestamp, token *BoundedUnlockToken) (bool, error) {
	if len(txnID) == 0 {
		return false, moerr.NewInternalErrorNoCtx("cannot register an empty external transaction ID")
	}
	id := slices.Clone(txnID)

	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	if s.lifecycle.closing {
		// Close owns every remaining local and remote lock once service
		// admission is sealed.
		token.Release()
		return false, nil
	}

	c := &s.deferredUnlock
	c.mu.Lock()
	if token != nil && !token.done.Swap(true) && c.inflight > 0 {
		c.inflight--
	}
	if c.pending == nil {
		c.pending = make(map[string]deferredUnlockEntry)
	}
	if c.wake == nil {
		c.wake = make(chan struct{}, 1)
	}
	key := string(id)
	_, existed := c.pending[key]
	c.pending[key] = deferredUnlockEntry{
		txnID:    id,
		commitTS: commitTS,
	}
	if !existed {
		s.externalTxns.register(id)
		v2.LockServiceDeferredUnlockPendingGauge.Inc()
	}
	needStart := !c.workerRunning
	var gen uint64
	if needStart {
		c.workerRunning = true
		c.workerGen++
		gen = c.workerGen
	}
	wake := c.wake
	c.signalNotFullLocked()
	c.mu.Unlock()

	if needStart {
		if err := s.stopper.RunNamedTask("deferred-txn-unlock", func(stopperCtx context.Context) {
			s.runDeferredUnlockSweeper(stopperCtx, gen)
		}); err != nil {
			c.mu.Lock()
			if c.workerRunning && c.workerGen == gen {
				c.workerRunning = false
			}
			if !existed {
				if _, ok := c.pending[key]; ok {
					delete(c.pending, key)
					s.externalTxns.unregister(id)
					v2.LockServiceDeferredUnlockPendingGauge.Dec()
				}
			}
			c.signalNotFullLocked()
			c.mu.Unlock()
			return false, err
		}
		if !existed {
			v2.LockServiceDeferredUnlockEnqueuedCounter.Inc()
		}
		return true, nil
	}
	if !existed {
		v2.LockServiceDeferredUnlockEnqueuedCounter.Inc()
	}
	select {
	case wake <- struct{}{}:
	default:
	}
	return true, nil
}

func (s *service) runDeferredUnlockSweeper(stopperCtx context.Context, gen uint64) {
	// Close seals admission and cancels the service context before joining
	// RPCs and resolver admissions. It owns any entries left in the queue.
	serviceCtx := s.lifecycle.ctx
	c := &s.deferredUnlock
	c.mu.Lock()
	c.sweeperRuns++
	c.activeSweepers++
	if c.activeSweepers > c.maxActiveSweepers {
		c.maxActiveSweepers = c.activeSweepers
	}
	c.mu.Unlock()

	released := false
	defer func() {
		c.mu.Lock()
		c.activeSweepers--
		if !released && c.workerRunning && c.workerGen == gen {
			c.workerRunning = false
			c.signalNotFullLocked()
		}
		c.mu.Unlock()
	}()

	for {
		if serviceCtx.Err() != nil || stopperCtx.Err() != nil {
			return
		}
		now := time.Now()
		var due []deferredUnlockEntry
		var nextWake time.Time

		c.mu.Lock()
		if len(c.pending) == 0 {
			if c.workerGen == gen {
				c.workerRunning = false
				c.signalNotFullLocked()
			}
			released = true
			hook := c.beforeDeferExit
			c.mu.Unlock()
			if hook != nil {
				hook()
			}
			return
		}
		for _, entry := range c.pending {
			if !entry.nextAttempt.After(now) {
				due = append(due, entry)
			} else if nextWake.IsZero() || entry.nextAttempt.Before(nextWake) {
				nextWake = entry.nextAttempt
			}
		}
		wake := c.wake
		c.mu.Unlock()

		if len(due) == 0 {
			delay := time.Until(nextWake)
			if delay <= 0 {
				continue
			}
			timer := time.NewTimer(delay)
			select {
			case <-serviceCtx.Done():
				timer.Stop()
				return
			case <-stopperCtx.Done():
				timer.Stop()
				return
			case <-wake:
				timer.Stop()
			case <-timer.C:
			}
			continue
		}

		s.sweepDeferredUnlocks(stopperCtx, due)
	}
}

func (s *service) sweepDeferredUnlocks(stopperCtx context.Context, due []deferredUnlockEntry) {
	serviceCtx := s.lifecycle.ctx
	workers := min(len(due), maxDeferredUnlockConcurrency)
	jobs := make(chan deferredUnlockEntry, len(due))
	for _, entry := range due {
		jobs <- entry
	}
	close(jobs)

	attemptTimeout := s.deferredUnlock.attemptTimeout()
	retryInterval := s.deferredUnlock.retryInterval()

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for entry := range jobs {
				if serviceCtx.Err() != nil || stopperCtx.Err() != nil {
					return
				}
				attemptCtx, cancel := context.WithTimeout(stopperCtx, attemptTimeout)
				admitted, err := s.unlockWithContextAdmitted(attemptCtx, entry.txnID, entry.commitTS)
				cancel()
				if !admitted || serviceCtx.Err() != nil || stopperCtx.Err() != nil {
					return
				}
				if err == nil {
					s.completeDeferredUnlock(entry.txnID)
					continue
				}
				v2.LockServiceDeferredUnlockRetryFailureCounter.Inc()
				s.logger.Warn("retrying deferred transaction unlock", zap.Error(err))
				s.rescheduleDeferredUnlock(entry.txnID, time.Now().Add(retryInterval))
			}
		}()
	}
	wg.Wait()
}

func (s *service) completeDeferredUnlock(txnID []byte) {
	c := &s.deferredUnlock
	key := string(txnID)
	c.mu.Lock()
	if entry, ok := c.pending[key]; ok {
		delete(c.pending, key)
		s.externalTxns.unregister(entry.txnID)
		v2.LockServiceDeferredUnlockPendingGauge.Dec()
		c.signalNotFullLocked()
	}
	c.mu.Unlock()
}

func (s *service) rescheduleDeferredUnlock(txnID []byte, nextAttempt time.Time) {
	c := &s.deferredUnlock
	key := string(txnID)
	c.mu.Lock()
	if entry, ok := c.pending[key]; ok {
		entry.nextAttempt = nextAttempt
		c.pending[key] = entry
	}
	c.mu.Unlock()
}
