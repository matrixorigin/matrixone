// Copyright 2026 Matrix Origin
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

package taskservice

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

var (
	// ErrTaskLeaseLost indicates that the daemon task ownership lease has been
	// revoked or superseded by another runner. Callers must stop initiating
	// external side effects immediately without recording a permanent task error.
	ErrTaskLeaseLost = errors.New("daemon task lease lost")

	// ErrTaskLeaseUnverified indicates that the local lease safety window has
	// elapsed and synchronous renewal with task storage could not confirm
	// ownership (for example, due to a transient storage error or slow RPC).
	// Callers must fail closed without issuing new external writes.
	ErrTaskLeaseUnverified = errors.New("daemon task lease unverified")
)

// TaskLease represents an active daemon task's execution lease authority.
// Before starting an external side effect, an executor or downstream sink can
// call EnsureValid to verify that ownership is still within its local safety
// window or synchronously confirm renewal with task storage.
type TaskLease interface {
	EnsureValid(ctx context.Context) error
}

type taskLeaseContextKey struct{}

// WithTaskLease attaches a daemon task lease to ctx.
func WithTaskLease(ctx context.Context, lease TaskLease) context.Context {
	if lease == nil {
		return ctx
	}
	return context.WithValue(ctx, taskLeaseContextKey{}, lease)
}

// TaskLeaseFromContext returns the daemon task lease attached to ctx, if any.
func TaskLeaseFromContext(ctx context.Context) TaskLease {
	if ctx == nil {
		return nil
	}
	lease, _ := ctx.Value(taskLeaseContextKey{}).(TaskLease)
	return lease
}

type leaseState struct {
	safeUntil     time.Time
	safeUntilWall int64
	revoked       bool
}

type leaseRenewCall struct {
	done chan struct{}
	err  error
}

type daemonTaskLease struct {
	baseCtx      context.Context
	safeWindow   time.Duration
	renewTimeout time.Duration
	now          func() time.Time
	renew        func(context.Context) error
	onRevoked    func()
	disabled     func() bool

	state atomic.Pointer[leaseState]

	mu       sync.Mutex
	revoked  bool
	renewing *leaseRenewCall
}

func newLeaseState(grantedAt time.Time, safeWindow time.Duration) *leaseState {
	safeUntil := grantedAt.Add(safeWindow)
	return &leaseState{
		safeUntil:     safeUntil,
		safeUntilWall: safeUntil.UnixNano(),
	}
}

func computeLeaseWindows(heartbeatTimeout, fetchTimeout time.Duration) (safeWindow, renewTimeout time.Duration) {
	if heartbeatTimeout > 0 {
		safeWindow = heartbeatTimeout / 2
	}
	renewTimeout = safeWindow
	if fetchTimeout > 0 && (renewTimeout <= 0 || fetchTimeout < renewTimeout) {
		renewTimeout = fetchTimeout
	}
	if renewTimeout <= 0 {
		renewTimeout = 5 * time.Second
	}
	return safeWindow, renewTimeout
}

func newDaemonTaskLease(
	baseCtx context.Context,
	grantedAt time.Time,
	heartbeatTimeout time.Duration,
	fetchTimeout time.Duration,
	renew func(context.Context) error,
	onRevoked func(),
	disabled func() bool,
) *daemonTaskLease {
	safeWindow, renewTimeout := computeLeaseWindows(heartbeatTimeout, fetchTimeout)
	l := &daemonTaskLease{
		baseCtx:      baseCtx,
		safeWindow:   safeWindow,
		renewTimeout: renewTimeout,
		now:          time.Now,
		renew:        renew,
		onRevoked:    onRevoked,
		disabled:     disabled,
	}
	if safeWindow > 0 && !grantedAt.IsZero() {
		l.state.Store(newLeaseState(grantedAt, safeWindow))
	}
	return l
}

// EnsureValid returns nil immediately while the lease is unrevoked and within
// its local safety window (checked against both monotonic and wall clocks to
// detect both process stalls and VM/OS suspends). Once the safety window has
// elapsed, it synchronously confirms renewal through singleflight Renew.
func (l *daemonTaskLease) EnsureValid(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	st := l.state.Load()
	if st != nil && st.revoked {
		return ErrTaskLeaseLost
	}
	if l.isValidNow(st) {
		return nil
	}
	return l.Renew(ctx)
}

func (l *daemonTaskLease) isValidNow(st *leaseState) bool {
	if st == nil || st.revoked {
		return false
	}
	now := l.now()
	return now.Before(st.safeUntil) && now.UnixNano() < st.safeUntilWall
}

// Revoke permanently invalidates local write authority for this lease.
// It returns true only on the first transition to revoked.
func (l *daemonTaskLease) Revoke() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	if l.revoked {
		l.mu.Unlock()
		return false
	}
	l.revoked = true
	l.state.Store(&leaseState{revoked: true})
	l.mu.Unlock()
	return true
}

// Renew performs a singleflight lease heartbeat against task storage.
// Both the background heartbeat loop and synchronous EnsureValid checks share
// this path so concurrent callers coalesce into one RPC and an older response
// cannot resurrect a revoked lease.
func (l *daemonTaskLease) Renew(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if st := l.state.Load(); st != nil && st.revoked {
		return ErrTaskLeaseLost
	}
	if l.disabled != nil && l.disabled() {
		return ErrTaskLeaseUnverified
	}

	l.mu.Lock()
	if l.revoked {
		l.mu.Unlock()
		return ErrTaskLeaseLost
	}
	if l.renewing != nil {
		call := l.renewing
		l.mu.Unlock()
		select {
		case <-call.done:
			return call.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	call := &leaseRenewCall{done: make(chan struct{})}
	l.renewing = call
	l.mu.Unlock()

	err, justRevoked := l.executeRenew()

	l.mu.Lock()
	call.err = err
	l.renewing = nil
	close(call.done)
	l.mu.Unlock()

	if justRevoked && l.onRevoked != nil {
		l.onRevoked()
	}
	return err
}

func (l *daemonTaskLease) executeRenew() (error, bool) {
	if l.disabled != nil && l.disabled() {
		return ErrTaskLeaseUnverified, false
	}
	renewCtx := l.baseCtx
	if renewCtx == nil {
		renewCtx = context.Background()
	}
	var cancel context.CancelFunc
	if l.renewTimeout > 0 {
		renewCtx, cancel = context.WithTimeout(renewCtx, l.renewTimeout)
		defer cancel()
	}

	// Anchor validity before the storage round-trip so a slow or paused RPC
	// whose response arrives after the safe window still fails closed.
	sentAt := l.now()
	err := l.renew(renewCtx)
	if err == nil {
		next := newLeaseState(sentAt, l.safeWindow)
		l.mu.Lock()
		if l.revoked {
			l.mu.Unlock()
			return ErrTaskLeaseLost, false
		}
		cur := l.state.Load()
		if cur == nil || next.safeUntil.After(cur.safeUntil) || next.safeUntilWall > cur.safeUntilWall {
			l.state.Store(next)
		}
		l.mu.Unlock()
		if l.safeWindow > 0 && !l.isValidNow(next) {
			return ErrTaskLeaseUnverified, false
		}
		return nil, false
	}

	if moerr.IsMoErrCode(err, moerr.ErrInvalidTask) && (l.disabled == nil || !l.disabled()) {
		return ErrTaskLeaseLost, l.Revoke()
	}
	// Preserve diagnostic text without wrapping transport/timeout errors so
	// downstream SQL retry classifiers do not treat metadata-store hiccups as
	// target-database retryable errors.
	return fmt.Errorf("%w: %s", ErrTaskLeaseUnverified, err.Error()), false
}
