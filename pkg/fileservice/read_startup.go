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

package fileservice

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// ReadStartup belongs to one execution attempt on one CN. While peers
// rendezvous, let scans make progress without filling the shared request
// pool. A late or missing peer must not limit the rest of the query.
type ReadStartup struct {
	mu       sync.Mutex
	pending  int
	deadline time.Time
	inUse    int
	window   atomic.Pointer[readStartupWindow]
}

type readStartupWindow struct {
	ctx    context.Context
	cancel context.CancelFunc
	roomQueue
	// Under ReadStartup.mu, at most one wakeup per blocked cache.
	wake   map[*DiskCache]func() bool
	demand bool
	waking bool
}

type readStartupKey struct{}

// WithReadStartup shares the budget with child pipelines. A nil budget
// detaches a branch that runs as a separate generation.
func WithReadStartup(ctx context.Context, s *ReadStartup) context.Context {
	if s == nil && ReadStartupFromContext(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, readStartupKey{}, s)
}

func ReadStartupFromContext(ctx context.Context) *ReadStartup {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(readStartupKey{}).(*ReadStartup)
	return s
}

// Add counts one published receiver. All waves share the same deadline,
// bounded by one default pipeline connection budget, not one per fragment.
func (s *ReadStartup) Add() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending++
	if s.pending != 1 {
		return
	}
	if s.deadline.IsZero() {
		s.deadline = time.Now().Add(5 * time.Second)
	} else if time.Until(s.deadline) <= 0 {
		return
	}
	ctx, cancel := context.WithDeadline(context.Background(), s.deadline)
	s.window.Store(&readStartupWindow{ctx: ctx, cancel: cancel})
}

// Done retires a publication on first attachment or removal, not when
// the data stream drains.
func (s *ReadStartup) Done() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending--
	if s.pending == 0 {
		if w := s.window.Swap(nil); w != nil {
			w.cancel()
		}
	}
}

// reserveFill reserves only the first GET of a queued fill. If there is no
// room, leave it in the cache's priority queue without a worker or fill slot.
func (s *ReadStartup) reserveFill(d *DiskCache, foreground bool) (held, eligible bool) {
	if s == nil || s.window.Load() == nil {
		return false, true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.window.Load()
	if w == nil || w.ctx.Err() != nil {
		return false, true
	}
	if s.inUse < minRequestRoom {
		s.inUse++
		return true, true
	}
	if w.wake == nil {
		w.wake = make(map[*DiskCache]func() bool)
	}
	if w.wake[d] == nil {
		w.wake[d] = context.AfterFunc(w.ctx, func() { d.startFills(s) })
	}
	w.demand = w.demand || foreground
	return false, false
}

func (s *ReadStartup) acquire(ctx context.Context, class requestClass, closed <-chan struct{}) (bool, error) {
	if s == nil {
		return false, nil
	}
	if p := fillOf(ctx); p != nil && p.reserved.CompareAndSwap(s, nil) {
		return true, nil
	}
	return s.wait(ctx, class, closed, nil)
}

// A reader joining a queued fill waits on its own allowance, not the
// last reader's. Another owner starting the download ends this wait too.
func (s *ReadStartup) wait(ctx context.Context, class requestClass, closed, ready <-chan struct{}) (bool, error) {
	if s == nil {
		return false, nil
	}
	w := s.window.Load()
	if w == nil {
		return false, nil
	}
	s.mu.Lock()
	if s.window.Load() != w || w.ctx.Err() != nil {
		s.mu.Unlock()
		return false, nil
	}
	if s.inUse < minRequestRoom && (class == foregroundRequest || !w.waking) {
		s.inUse++
		s.mu.Unlock()
		return true, nil
	}
	waiter := w.enqueue(ctx, class, promotionOf(ctx))
	s.mu.Unlock()
	var err error
	select {
	case <-waiter.granted:
		return true, nil
	case <-ready:
	case <-w.ctx.Done():
	case <-ctx.Done():
		err = ctx.Err()
	case <-closed:
		err = errServerClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if waiter.pos < 0 {
		// A concurrent handoff won. The caller rechecks admission and
		// gives back the permit if canceled or another owner won.
		return true, nil
	}
	w.remove(waiter)
	return false, err
}

// Every registration wave uses the same pool. A permit can be returned
// after the startup window has closed or a new one has opened.
func (s *ReadStartup) release(held bool) {
	if !held {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inUse--
	s.grantLocked()
}

func (s *ReadStartup) grantLocked() {
	w := s.window.Load()
	if w == nil || w.ctx.Err() != nil || s.inUse == minRequestRoom {
		return
	}
	w.movePromotedLocked()
	for _, c := range []requestClass{foregroundRequest, backgroundRequest} {
		if c == backgroundRequest && (w.demand || w.waking) {
			break
		}
		for len(w.waiting[c]) > 0 {
			next := w.waiting[c][0]
			w.remove(next)
			s.inUse++
			close(next.granted)
			if s.inUse == minRequestRoom {
				return
			}
		}
	}
	if !w.waking && len(w.wake) > 0 {
		w.waking = true
		go s.resumeFills(w, w.wake)
		w.wake, w.demand = nil, false
	}
}

// The cache takes its own lock before s.mu. Never call it under s.mu.
func (s *ReadStartup) resumeFills(w *readStartupWindow, wake map[*DiskCache]func() bool) {
	for d, stop := range wake {
		if stop() {
			d.startFills(s)
		}
	}
	// A delete or another reader may have removed the foreground fill.
	// Pass unused room to queued requests without waiting for another GET.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.window.Load() == w {
		w.waking = false
		s.grantLocked()
	}
}
