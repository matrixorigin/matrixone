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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"go.uber.org/zap"
)

const (
	defaultMaxDeferredUnlocks    = 64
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
	notFull       chan struct{}
	wake          chan struct{}
	workerRunning bool

	// Optional test overrides; zero uses package defaults.
	maxPending  int
	retryDelay  time.Duration
	attemptWait time.Duration
	sweeperRuns int
}

func (c *deferredUnlockController) limitLocked() int {
	if c.maxPending > 0 {
		return c.maxPending
	}
	return defaultMaxDeferredUnlocks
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
	if c.notFull != nil && len(c.pending) < c.limitLocked() {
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

func (c *deferredUnlockController) clear() {
	c.mu.Lock()
	clear(c.pending)
	if c.notFull != nil {
		close(c.notFull)
		c.notFull = nil
	}
	c.workerRunning = false
	c.mu.Unlock()
}

// WaitDeferredUnlockCapacity gates new bounded-unlock transactions only when
// previously failed remote unlocks have filled the deferred cleanup backlog.
// When remote unlock is healthy (no stuck backlog), this returns immediately
// without reserving or holding cleanup capacity across the transaction lifetime.
func WaitDeferredUnlockCapacity(ctx context.Context, ls LockService) error {
	s, ok := ls.(*service)
	if !ok {
		return moerr.NewInternalErrorNoCtx("lock service does not support bounded transaction unlock")
	}
	for {
		s.lifecycle.RLock()
		closing := s.lifecycle.closing
		serviceCtx := s.lifecycle.ctx
		s.lifecycle.RUnlock()
		if closing {
			return moerr.NewBackendClosedNoCtx()
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		c := &s.deferredUnlock
		c.mu.Lock()
		if len(c.pending) < c.limitLocked() {
			c.mu.Unlock()
			return nil
		}
		if c.notFull == nil {
			c.notFull = make(chan struct{})
		}
		wait := c.notFull
		c.mu.Unlock()

		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		case <-serviceCtx.Done():
			return moerr.NewBackendClosedNoCtx()
		}
	}
}

// UnlockBounded attempts inline unlock within ctx first. Healthy unlocks finish
// synchronously without consuming deferred cleanup capacity or spawning tasks.
// If inline cleanup fails or times out, ownership transfers to a single
// lockservice-managed sweeper before returning so the transaction remains live
// to remote lock owners until cleanup succeeds or lockservice closes.
func UnlockBounded(ctx context.Context, ls LockService, txnID []byte, commitTS timestamp.Timestamp) error {
	s, ok := ls.(*service)
	if !ok {
		return moerr.NewInternalErrorNoCtx("lock service does not support bounded transaction unlock")
	}
	err := s.UnlockWithContext(ctx, txnID, commitTS)
	if err == nil {
		return nil
	}
	if enqueueErr := s.enqueueDeferredUnlock(txnID, commitTS); enqueueErr != nil {
		if ctx.Err() != nil && moerr.IsMoErrCode(enqueueErr, moerr.ErrBackendClosed) {
			return nil
		}
		return enqueueErr
	}
	if ctx.Err() != nil {
		// A canceled or expired wait does not change the already-decided outcome.
		return nil
	}
	return err
}

func (s *service) enqueueDeferredUnlock(txnID []byte, commitTS timestamp.Timestamp) error {
	if len(txnID) == 0 {
		return moerr.NewInternalErrorNoCtx("cannot register an empty external transaction ID")
	}
	id := slices.Clone(txnID)

	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	if s.lifecycle.closing {
		// Close owns every remaining local and remote lock once service
		// admission is sealed.
		return nil
	}

	c := &s.deferredUnlock
	c.mu.Lock()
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
	}
	needStart := !c.workerRunning
	if needStart {
		c.workerRunning = true
	}
	wake := c.wake
	c.mu.Unlock()

	if needStart {
		if err := s.stopper.RunNamedTask("deferred-txn-unlock", s.runDeferredUnlockSweeper); err != nil {
			c.mu.Lock()
			c.workerRunning = false
			if _, ok := c.pending[key]; ok {
				delete(c.pending, key)
				s.externalTxns.unregister(id)
			}
			c.signalNotFullLocked()
			c.mu.Unlock()
			return err
		}
		return nil
	}
	select {
	case wake <- struct{}{}:
	default:
	}
	return nil
}

func (s *service) runDeferredUnlockSweeper(serviceCtx context.Context) {
	c := &s.deferredUnlock
	c.mu.Lock()
	c.sweeperRuns++
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.workerRunning = false
		c.signalNotFullLocked()
		c.mu.Unlock()
	}()

	for {
		if serviceCtx.Err() != nil {
			return
		}
		now := time.Now()
		var due []deferredUnlockEntry
		var nextWake time.Time

		c.mu.Lock()
		if len(c.pending) == 0 {
			c.workerRunning = false
			c.signalNotFullLocked()
			c.mu.Unlock()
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
			case <-wake:
				timer.Stop()
			case <-timer.C:
			}
			continue
		}

		s.sweepDeferredUnlocks(serviceCtx, due)
	}
}

func (s *service) sweepDeferredUnlocks(serviceCtx context.Context, due []deferredUnlockEntry) {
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
				if serviceCtx.Err() != nil {
					return
				}
				attemptCtx, cancel := context.WithTimeout(serviceCtx, attemptTimeout)
				err := s.UnlockWithContext(attemptCtx, entry.txnID, entry.commitTS)
				cancel()
				if serviceCtx.Err() != nil {
					return
				}
				if err == nil {
					s.completeDeferredUnlock(entry.txnID)
					continue
				}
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
