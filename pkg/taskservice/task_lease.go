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
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

var (
	// ErrTaskLeaseLost indicates that the daemon task ownership lease has been
	// revoked or superseded by another runner. Callers must stop initiating
	// external side effects immediately without recording a permanent task error.
	ErrTaskLeaseLost = moerr.NewInternalErrorNoCtx("daemon task lease lost")

	// ErrTaskLeaseUnverified indicates that the local lease safety window has
	// elapsed and synchronous renewal with task storage could not confirm
	// ownership (for example, due to a transient storage error or slow RPC).
	// Callers must fail closed without issuing new external writes.
	ErrTaskLeaseUnverified = moerr.NewInternalErrorNoCtx("daemon task lease unverified")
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

	// A nil grant is irrevocable. Only the renewal leader may replace a
	// non-nil grant, and it must not race a concurrent Revoke back to life.
	state atomic.Pointer[leaseState]

	mu       sync.Mutex
	renewing *leaseRenewCall
}

func newLeaseState(grantedAt time.Time, safeWindow time.Duration) *leaseState {
	safeUntil := grantedAt.Add(safeWindow)
	return &leaseState{
		safeUntil:     safeUntil,
		safeUntilWall: safeUntil.UnixNano(),
	}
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
	// Start revalidation halfway through the takeover timeout. A slow
	// heartbeat must not consume the remaining margin before another claim.
	safeWindow := heartbeatTimeout / 2
	renewTimeout := safeWindow
	if fetchTimeout > 0 && fetchTimeout < renewTimeout {
		renewTimeout = fetchTimeout
	}
	l := &daemonTaskLease{
		baseCtx:      baseCtx,
		safeWindow:   safeWindow,
		renewTimeout: renewTimeout,
		now:          time.Now,
		renew:        renew,
		onRevoked:    onRevoked,
		disabled:     disabled,
	}
	l.state.Store(newLeaseState(grantedAt, safeWindow))
	return l
}

// Check both clocks. The monotonic clock resists wall-clock adjustments,
// while elapsed wall time also covers suspension of the host.
func (l *daemonTaskLease) status(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	grant := l.state.Load()
	if grant == nil {
		return ErrTaskLeaseLost
	}
	now := l.now()
	if now.Before(grant.safeUntil) && now.UnixNano() < grant.safeUntilWall {
		return nil
	}
	return ErrTaskLeaseUnverified
}

func (l *daemonTaskLease) EnsureValid(ctx context.Context) error {
	if err := l.status(ctx); err != ErrTaskLeaseUnverified {
		return err
	}
	return l.renewLease(ctx, false)
}

// Revoke permanently invalidates the grant, including any in-flight renewal.
func (l *daemonTaskLease) Revoke() bool {
	return l.state.Swap(nil) != nil
}

func (l *daemonTaskLease) revoked() bool {
	return l.state.Load() == nil
}

// Renew is the periodic heartbeat. A sink joins the same call on demand.
func (l *daemonTaskLease) Renew(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.renewLease(ctx, true)
}

func (l *daemonTaskLease) renewLease(ctx context.Context, periodic bool) error {
	l.mu.Lock()
	// A concurrent heartbeat may have refreshed the grant since the fast path.
	if !periodic {
		if err := l.status(ctx); err != ErrTaskLeaseUnverified {
			l.mu.Unlock()
			return err
		}
	}
	call := l.renewing
	if call == nil {
		call = &leaseRenewCall{done: make(chan struct{})}
		l.renewing = call
		l.mu.Unlock()

		err, revoked := l.executeRenew()
		l.mu.Lock()
		call.err = err
		l.renewing = nil
		close(call.done)
		l.mu.Unlock()
		if revoked && l.onRevoked != nil {
			l.onRevoked()
		}
	} else {
		l.mu.Unlock()
		select {
		case <-call.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if call.err != nil {
		return call.err
	}
	// Only the RPC result is shared. Any caller (including the leader) may
	// have been canceled or suspended past the new grant while waiting.
	return l.status(ctx)
}

func (l *daemonTaskLease) executeRenew() (error, bool) {
	grant := l.state.Load()
	if grant == nil {
		return ErrTaskLeaseLost, false
	}
	if l.disabled != nil && l.disabled() {
		return ErrTaskLeaseUnverified, false
	}
	ctx, cancel := context.WithTimeoutCause(l.baseCtx, l.renewTimeout, ErrTaskLeaseUnverified)
	defer cancel()

	// A delayed response must never extend authority from its arrival time.
	sentAt := l.now()
	err := l.renew(ctx)
	if err == nil {
		if !l.state.CompareAndSwap(grant, newLeaseState(sentAt, l.safeWindow)) {
			return ErrTaskLeaseLost, false
		}
		return nil, false
	}
	if moerr.IsMoErrCode(err, moerr.ErrInvalidTask) && (l.disabled == nil || !l.disabled()) {
		return ErrTaskLeaseLost, l.Revoke()
	}
	// Keep the diagnostic text without exposing a storage timeout to the
	// target database's retry classifier.
	return errors.Join(ErrTaskLeaseUnverified, moerr.NewInternalError(ctx, err.Error())), false
}
