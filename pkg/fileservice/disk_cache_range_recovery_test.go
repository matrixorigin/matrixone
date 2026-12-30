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

package fileservice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type rangeTestClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*rangeTestTimer
}

type rangeTestTimer struct {
	clock   *rangeTestClock
	due     time.Time
	fire    func()
	stopped bool
}

func (r *rangeTestTimer) Stop() bool {
	r.clock.mu.Lock()
	defer r.clock.mu.Unlock()
	active := !r.stopped
	r.stopped = true
	return active
}

func newRangeTestClock(g *objectStorageServer) *rangeTestClock {
	c := &rangeTestClock{now: time.Now()}
	g.rangeRecovery.now = func() time.Time {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.now
	}
	g.rangeRecovery.after = func(d time.Duration, fn func()) rangeRecoveryTimer {
		c.mu.Lock()
		defer c.mu.Unlock()
		r := &rangeTestTimer{clock: c, due: c.now.Add(d), fire: fn}
		c.timers = append(c.timers, r)
		return r
	}
	g.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	return c
}

// advance fires timers synchronously at the new time. A test advances only
// after the body Read or the admission/HTTP phase it intends to exercise began.
func (c *rangeTestClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	var callbacks []func()
	for _, r := range c.timers {
		if !r.stopped && !r.due.After(c.now) {
			r.stopped = true
			callbacks = append(callbacks, r.fire)
		}
	}
	c.mu.Unlock()
	for _, fn := range callbacks {
		fn()
	}
}

func (c *rangeTestClock) timerCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, timer := range c.timers {
		if !timer.stopped {
			n++
		}
	}
	return n
}

func (c *rangeTestClock) lastCallback(t *testing.T) func() {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.NotEmpty(t, c.timers)
	return c.timers[len(c.timers)-1].fire
}

type rangeTestStorage struct {
	ObjectStorage
	open       func(context.Context, int64, int64, *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error)
	retryCheck func(error, int) bool
	extra      atomic.Int64
}

func (*rangeTestStorage) rangeBackend() string { return "test" }

func (s *rangeTestStorage) rangeRetryable() func(error, int) bool {
	if s.retryCheck != nil {
		return s.retryCheck
	}
	return func(err error, status int) bool {
		return status == http.StatusTooManyRequests || status >= http.StatusInternalServerError || IsRetryableError(err)
	}
}

func (s *rangeTestStorage) openRangeAttempt(ctx context.Context, _ string, start, end int64, expected *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
	return s.open(ctx, start, end, expected)
}

func (s *rangeTestStorage) Read(context.Context, string, *int64, *int64) (io.ReadCloser, error) {
	s.extra.Add(1)
	return nil, errors.New("unexpected ordinary GET during range fill")
}

type blockedRangeBody struct {
	ctx     context.Context
	prefix  *bytes.Reader
	rest    *bytes.Reader
	step    chan int
	entered chan struct{}
	closed  chan struct{}
	tail    int // bytes returned together with cancellation
	fast    bool
}

func (b *blockedRangeBody) Read(dst []byte) (int, error) {
	if b.prefix.Len() > 0 {
		return b.prefix.Read(dst)
	}
	if b.fast {
		return b.rest.Read(dst)
	}
	b.entered <- struct{}{}
	select {
	case n := <-b.step:
		if n == 0 {
			b.fast = true // finish at full speed
			return b.rest.Read(dst)
		}
		return b.rest.Read(dst[:min(n, len(dst))])
	case <-b.ctx.Done():
		n, _ := b.rest.Read(dst[:min(b.tail, len(dst))])
		return n, b.ctx.Err()
	}
}

func (b *blockedRangeBody) Close() error {
	close(b.closed)
	return nil
}

func newBlockedRangeBody(ctx context.Context, data []byte, prefix, tail int) *blockedRangeBody {
	return &blockedRangeBody{
		ctx: ctx, prefix: bytes.NewReader(data[:prefix]), rest: bytes.NewReader(data[prefix:]),
		step: make(chan int, 1), entered: make(chan struct{}, 1), closed: make(chan struct{}), tail: tail,
	}
}

type rangeTestRequest struct {
	start, end int64
	identity   ObjectIdentity
}

func rangeTestResponse(start, end, size int64, etag string) rangeAttemptResponse {
	return rangeAttemptResponse{status: http.StatusPartialContent, contentRange: fmt.Sprintf("bytes %d-%d/%d", start, end-1, size),
		contentLength: end - start, etag: etag}
}

func receiveRangeTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the next range test event")
	}
	var zero T
	return zero
}

func waitRangeReaders(t *testing.T, fs *S3FS, n int) {
	t.Helper()
	key := fs.diskCache.objectKey("object")
	require.Eventually(t, func() bool { return memoryWaiters(fs, key) == n }, 10*time.Second, time.Millisecond)
}

func assertRangeReleased(t *testing.T, fs *S3FS) {
	t.Helper()
	require.Eventually(t, func() bool {
		running, waiting := fs.server.counts()
		f := &fs.diskCache.prefetchObjects
		f.mu.Lock()
		registered, queued := len(f.m), f.waitingFills.count()
		f.mu.Unlock()
		return running == [2]int{} && waiting == [2]int{} && prefetchBytes(fs) == 0 &&
			registered == 0 && queued == 0 && len(fs.server.rangeRecoveries) == 0
	}, 10*time.Second, time.Millisecond)
}

func startRangeTestRead(ctx context.Context, fs *S3FS, offset, size int64) <-chan readResult {
	done := make(chan readResult, 1)
	go func() {
		vec := &IOVector{FilePath: "object", Policy: Policy(272), Entries: []IOEntry{{Offset: offset, Size: size}}}
		defer vec.Release()
		err := fs.Read(ctx, vec)
		done <- readResult{data: bytes.Clone(vec.Entries[0].Data), err: err}
	}()
	return done
}

func TestBufferedRangeRecoverySharedReaders(t *testing.T) {
	const (
		header = 64
		block  = 32936
		size   = header + 65*block
		cut    = 58 * block
		fans   = 160
		tail   = 7
	)
	for _, name := range []string{"no_bytes", "low_progress", "burst_to_trickle", "budget_exhausted", "transient_then_budget", "guard_limited", "no_identity", "weak_identity", "complete_on_cancel"} {
		t.Run(name, func(t *testing.T) {
			fs, original, data := newPrefetchRangeFS(t, 0, size)
			fs.server.memoryLimit = 16 << 20
			freeRoom := limitRoom(t, fs.server, 1, 1)
			fs.server.rangeRecoveries = make(chan struct{}, 1)
			clock := newRangeTestClock(fs.server)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			bodies := make(chan *blockedRangeBody, 3)
			requests := make(chan rangeTestRequest, 5)
			budgetCase := name == "budget_exhausted" || name == "transient_then_budget"
			initialFailures := int64(0)
			if name == "transient_then_budget" {
				initialFailures = 2
			}
			var calls atomic.Int64
			var prior *blockedRangeBody // written only by the single download goroutine
			etag := `"fixture"`
			switch name {
			case "no_identity":
				etag = ""
			case "weak_identity":
				etag = `W/"fixture"`
			}
			storage := &rangeTestStorage{ObjectStorage: original}
			storage.open = func(ctx context.Context, start, end int64, expected *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
				req := rangeTestRequest{start: start, end: end}
				if expected != nil {
					req.identity = *expected
				}
				requests <- req
				call := calls.Add(1)
				if call <= initialFailures {
					return nil, rangeAttemptResponse{status: http.StatusServiceUnavailable}, errors.New("temporary service failure")
				}
				call -= initialFailures
				if prior != nil {
					select {
					case <-prior.closed:
					default:
						return nil, rangeAttemptResponse{}, errors.New("reopened before closing the old body")
					}
				}
				response := rangeTestResponse(start, end, size, etag)
				if call == 1 || budgetCase {
					prefix := 0
					if call == 1 && name != "burst_to_trickle" {
						prefix = cut
					}
					prior = newBlockedRangeBody(ctx, data[start:end], prefix, tail)
					bodies <- prior
					return prior, response, nil
				}
				return io.NopCloser(bytes.NewReader(data[start:end])), response, nil
			}
			fs.server.raw = storage
			if name == "guard_limited" {
				fs.server.rangeRecoveries <- struct{}{}
			}

			// The fill reads the column range after the header, and all
			// point readers ask for the same late block from that fill.
			if name == "complete_on_cancel" {
				require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: size,
					Ranges: []PrefetchRange{{Offset: header, Size: cut + tail}}, Scan: &PrefetchScan{}}))
			} else {
				require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: size,
					Ranges: []PrefetchRange{{Offset: header, Size: size - header}}, Scan: &PrefetchScan{}}))
			}
			for range initialFailures {
				failed := receiveRangeTest(t, requests)
				require.Equal(t, rangeTestRequest{start: header, end: size}, failed)
			}
			first := receiveRangeTest(t, requests)
			require.EqualValues(t, header, first.start)
			require.Empty(t, first.identity)
			body := receiveRangeTest(t, bodies)
			receiveRangeTest(t, body.entered)

			off, length := int64(header+cut), int64(block)
			spread := int64(1)
			if name == "complete_on_cancel" {
				off, length, spread = header+cut, tail, 0
			}
			readers := make([]<-chan readResult, fans)
			for i := range readers {
				readers[i] = startRangeTestRead(ctx, fs, off+int64(i%7)*length*spread, length)
			}
			waitRangeReaders(t, fs, fans)
			recoveryResult := map[string]string{
				"no_bytes": "resumed", "low_progress": "resumed", "burst_to_trickle": "resumed",
				"budget_exhausted": "budget_exhausted", "transient_then_budget": "budget_exhausted",
				"guard_limited": "guard_limited", "no_identity": "no_identity", "weak_identity": "no_identity",
				"complete_on_cancel": "canceled",
			}[name]
			reason := "no_bytes"
			if name == "low_progress" || name == "burst_to_trickle" {
				reason = "low_progress"
			}
			recoveries := metric.FSFillRecovery.WithLabelValues(reason, recoveryResult)
			before := testutil.ToFloat64(recoveries)
			resumedAt := int64(header + cut + tail)
			switch name {
			case "burst_to_trickle":
				// Complete the incident's prefix with all 160 readers attached.
				// The healthy burst takes 200ms of active body time.
				clock.advance(200 * time.Millisecond)
				for remaining := cut; remaining > 0; remaining -= prefetchChunk {
					body.step <- min(remaining, prefetchChunk)
					receiveRangeTest(t, body.entered)
				}
				clock.advance(4 * time.Second)
				const drip = 4 * 605
				body.step <- drip
				receiveRangeTest(t, body.entered)
				resumedAt += drip
				clock.advance(4*time.Second - time.Millisecond)
				require.NoError(t, body.ctx.Err(), "the low-progress window has not reached eight seconds")
				clock.advance(time.Millisecond)
				require.ErrorIs(t, context.Cause(body.ctx), errAttemptStalled, "the burst must not buy a second low-progress window")
			case "low_progress":
				for i := 0; i < 7; i++ {
					clock.advance(time.Second)
					body.step <- 605
					receiveRangeTest(t, body.entered)
					resumedAt += 605
				}
				clock.advance(time.Second)
			default:
				clock.advance(5 * time.Second)
			}

			switch name {
			case "no_identity", "weak_identity", "guard_limited":
				require.NoError(t, body.ctx.Err(), "the current single writer must keep its body")
				waitRangeReaders(t, fs, fans)
				if name == "guard_limited" {
					<-fs.server.rangeRecoveries
					clock.advance(15 * time.Second)
					require.NoError(t, body.ctx.Err(), "guard rejection permanently disables recovery of this attempt")
				}
				body.step <- 0
			case "complete_on_cancel":
				require.ErrorIs(t, context.Cause(body.ctx), errAttemptStalled)
			default:
				second := receiveRangeTest(t, requests)
				require.Equal(t, rangeTestRequest{resumedAt, size, ObjectIdentity{ETag: etag, Size: size}}, second)
				if budgetCase {
					body = receiveRangeTest(t, bodies)
					receiveRangeTest(t, body.entered)
					clock.advance(5 * time.Second)
					third := receiveRangeTest(t, requests)
					require.EqualValues(t, resumedAt+tail, third.start)
					body = receiveRangeTest(t, bodies)
					receiveRangeTest(t, body.entered)
					clock.advance(5 * time.Second)
					offset := off + int64(len(readers)%7)*length
					readers = append(readers, startRangeTestRead(ctx, fs, offset, length))
					waitRangeReaders(t, fs, fans+1)
					clock.advance(15 * time.Second)
					require.NoError(t, body.ctx.Err(), "a new waiter must not refresh the recovery budget")
					body.step <- 0
				}
			}

			for i, done := range readers {
				got := receiveRangeTest(t, done)
				require.NoError(t, got.err)
				offset := off + int64(i%7)*length*spread
				require.Equal(t, data[offset:offset+length], got.data)
			}
			freeRoom()
			assertRangeReleased(t, fs)
			want := map[string]int64{"no_bytes": 2, "low_progress": 2, "burst_to_trickle": 2, "budget_exhausted": 3, "transient_then_budget": 5}
			require.Equal(t, max(1, want[name]), calls.Load())
			require.Zero(t, storage.extra.Load())
			require.Equal(t, before+1, testutil.ToFloat64(recoveries))
		})
	}
}

// Use a real S3FS Delete/Close against a registered reader-owned fill.
// Neither retirement can depend on room reserved by the next attempt.
func TestBufferedRangeRecoveryLifecycle(t *testing.T) {
	for _, event := range []string{"delete", "close"} {
		for _, phase := range []string{"backoff", "room"} {
			t.Run(event+"/"+phase, func(t *testing.T) {
				const size = 1024
				fs, raw, data := newPrefetchRangeFS(t, 0, size)
				free := limitRoom(t, fs.server, 1, 1)
				clock := newRangeTestClock(fs.server)
				waiting, resume := make(chan struct{}), make(chan struct{})
				fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
					close(waiting)
					select {
					case <-resume:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				bodies := make(chan *blockedRangeBody, 1)
				var calls atomic.Int64
				fs.server.raw = &rangeTestStorage{ObjectStorage: raw, open: func(ctx context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
					if calls.Add(1) != 1 {
						return nil, rangeAttemptResponse{}, errors.New("reopen after retirement")
					}
					body := newBlockedRangeBody(ctx, data[start:end], 256, 0)
					bodies <- body
					return body, rangeTestResponse(start, end, size, `"fixture"`), nil
				}}
				fill := fs.diskCache.newFill("object", 0, size, fs.source("object"))
				fill.readStarted = true
				fill.setContext(ctx)
				got, err := fs.diskCache.registerFill(ctx, fill)
				require.NoError(t, err)
				require.Same(t, fill, got)
				release := sync.OnceFunc(fill.release)
				defer release()
				go fill.run(nil)
				body := receiveRangeTest(t, bodies)
				receiveRangeTest(t, body.entered)
				o := fill.joinableDownload()
				result := make(chan bool, 1)
				go func() { _, ok := o.waitFor(ctx, 0, size); result <- ok }()
				waitForRangeDownloadReader(t, o, 1)
				clock.advance(5 * time.Second)
				receiveRangeTest(t, waiting)
				receiveRangeTest(t, body.closed)
				require.Zero(t, heldRoom(fs.server), "backoff must hold no room")
				if phase == "room" {
					held, err := fs.server.acquire(ctx)
					require.NoError(t, err)
					defer held.end()
					close(resume)
					require.Eventually(t, waitingFor(fs.server, foregroundRequest, 1), 10*time.Second, time.Millisecond)
					// A delete needs its own room too. Release the blocker
					// only after the fill has stopped waiting for room.
					go func() { <-fill.endedCh; held.end() }()
				}
				done := make(chan error, 1)
				go func() {
					if event == "delete" {
						done <- fs.Delete(ctx, "object")
					} else {
						fs.Close(ctx)
						done <- nil
					}
				}()
				receiveRangeTest(t, fill.endedCh)
				require.False(t, receiveRangeTest(t, result))
				require.NoError(t, receiveRangeTest(t, done))
				release()
				free()
				require.EqualValues(t, 1, calls.Load())
				require.Empty(t, fs.diskCache.objectFiles("object"))
				assertRangeReleased(t, fs)
			})
		}
	}
}

func TestBufferedRangeRecoveryWaiterTransitions(t *testing.T) {
	t.Run("idle_to_attached_to_idle_to_attached", func(t *testing.T) {
		g := newObjectStorageServer(nil, 1)
		clock := newRangeTestClock(g)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		bodies := make(chan *blockedRangeBody, 2)
		storage := &rangeTestStorage{open: func(ctx context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
			body := newBlockedRangeBody(ctx, []byte("0123456789")[start:end], 0, 0)
			bodies <- body
			return body, rangeTestResponse(start, end, 10, `"fixture"`), nil
		}}
		g.raw = storage
		buf := make([]byte, 10)
		o := newBufferDownload(buf, g, 0, foregroundRequest)
		room, err := g.acquire(ctx)
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() {
			done <- g.readBufferedRange(ctx, ctx, room, "object", rangeRead{
				start: 0, end: 10, buf: buf, progress: fillProgress{download: o},
			})
		}()
		body := receiveRangeTest(t, bodies)
		receiveRangeTest(t, body.entered)
		clock.advance(10 * time.Second)
		require.NoError(t, body.ctx.Err(), "unattached reads must be timed by the idle reader alone")
		waitCtx, cancelWait := context.WithCancel(ctx)
		gone := make(chan bool, 1)
		go func() { _, ok := o.waitFor(waitCtx, 0, 10); gone <- ok }()
		waitForRangeDownloadReader(t, o, 1)
		clock.advance(4 * time.Second)
		stale := clock.lastCallback(t)
		cancelWait()
		require.False(t, receiveRangeTest(t, gone))
		clock.advance(10 * time.Second)
		require.NoError(t, body.ctx.Err())

		read := make(chan bool, 1)
		go func() { _, ok := o.waitFor(ctx, 0, 10); read <- ok }()
		waitForRangeDownloadReader(t, o, 1)
		clock.advance(4 * time.Second)
		require.NoError(t, body.ctx.Err(), "a new waiter must start a fresh time window")
		clock.advance(time.Second)
		next := receiveRangeTest(t, bodies)
		receiveRangeTest(t, next.entered)
		stale()
		require.NoError(t, next.ctx.Err(), "a delayed callback must not cancel the next generation")
		next.step <- 0
		require.NoError(t, receiveRangeTest(t, done))
		require.True(t, receiveRangeTest(t, read))
		require.Equal(t, "0123456789", string(buf))
	})

	t.Run("unattached_idle_timeout", func(t *testing.T) {
		g := newObjectStorageServer(nil, 1)
		clock := newRangeTestClock(g)
		entered := make(chan struct{})
		g.raw = &rangeTestStorage{open: func(ctx context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
			body := &readCloser{r: readerFunc(func([]byte) (int, error) {
				close(entered)
				<-ctx.Done()
				return 0, ctx.Err()
			}), closeFunc: func() error { return nil }}
			return body, rangeTestResponse(start, end, 10, `"fixture"`), nil
		}}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		room, err := g.acquire(ctx)
		require.NoError(t, err)
		buf := make([]byte, 10)
		o := newBufferDownload(buf, g, 0, foregroundRequest)
		done := make(chan error, 1)
		go func() {
			done <- g.readBufferedRange(ctx, ctx, room, "object", rangeRead{
				start: 0, end: 10, buf: buf, progress: fillProgress{download: o},
			})
		}()
		receiveRangeTest(t, entered)
		clock.advance(20 * time.Second)
		require.ErrorIs(t, receiveRangeTest(t, done), errSourceIdle)
		require.NoError(t, ctx.Err())
		require.Zero(t, heldRoom(g))
	})
}

func TestBufferedRangeRecoveryRoomAndHealthyTransfer(t *testing.T) {
	const size = 512 << 10
	fs, raw, data := newPrefetchRangeFS(t, 0, size)
	fs.server.memoryLimit = 4 << 20
	limitRoom(t, fs.server, 1, 1)
	clock := newRangeTestClock(fs.server)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	bodies := make(chan *blockedRangeBody, 1)
	var calls atomic.Int64
	fs.server.raw = &rangeTestStorage{ObjectStorage: raw, open: func(ctx context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
		if calls.Add(1) != 1 {
			return nil, rangeAttemptResponse{}, errors.New("healthy transfer reopened")
		}
		body := newBlockedRangeBody(ctx, data[start:end], 0, 0)
		bodies <- body
		return body, rangeTestResponse(start, end, size, `"fixture"`), nil
	}}
	held, err := fs.server.acquire(ctx)
	require.NoError(t, err)
	defer held.end()
	done := startRangeTestRead(ctx, fs, 0, size)
	require.Eventually(t, waitingFor(fs.server, foregroundRequest, 1), 10*time.Second, time.Millisecond)
	clock.advance(20 * time.Second)
	require.Zero(t, calls.Load(), "no GET while the read is queued for room")
	require.Zero(t, clock.timerCount())
	require.Zero(t, prefetchBytes(fs), "a queued initial attempt must not charge a buffer")
	held.end()
	body := receiveRangeTest(t, bodies)
	receiveRangeTest(t, body.entered)
	waitRangeReaders(t, fs, 1)
	for range 4 {
		clock.advance(3 * time.Second)
		require.NoError(t, body.ctx.Err(), "a completed window exceeds the low-progress byte floor")
		body.step <- 64 << 10
		receiveRangeTest(t, body.entered)
	}
	body.step <- 0
	got := receiveRangeTest(t, done)
	require.NoError(t, got.err)
	require.Equal(t, data, got.data)
	require.EqualValues(t, 1, calls.Load())
}

func TestRangeStallOldestForegroundWait(t *testing.T) {
	now := time.Now()
	o := &objectDownload{}
	o.mu.Lock()
	defer o.mu.Unlock()
	require.Zero(t, o.oldestForegroundWaitLocked(now))
	o.waiters = []byteWaiter{{started: now.Add(-time.Hour)}, {started: now.Add(time.Second), foreground: true}}
	require.Zero(t, o.oldestForegroundWaitLocked(now))
	o.waiters = append(o.waiters,
		byteWaiter{started: now.Add(-2 * time.Second), foreground: true},
		byteWaiter{started: now.Add(-5 * time.Second), foreground: true})
	require.Equal(t, 5*time.Second, o.oldestForegroundWaitLocked(now))
}

func TestBufferedRangeTransientBackoff(t *testing.T) {
	t.Run("bounded", func(t *testing.T) {
		ctx := t.Context()
		g := newObjectStorageServer(&rangeTestStorage{open: func(context.Context, int64, int64, *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
			return nil, rangeAttemptResponse{}, io.ErrUnexpectedEOF
		}}, 1)
		delays := make([]time.Duration, 0, maxRetryAttemps-1)
		g.rangeRecovery.wait = func(_ context.Context, delay time.Duration) error {
			require.Zero(t, heldRoom(g))
			require.Empty(t, g.rangeRecoveries)
			delays = append(delays, delay)
			return nil
		}
		room, err := g.acquire(ctx)
		require.NoError(t, err)
		defer room.end()
		buf := make([]byte, 10)
		o := newBufferDownload(buf, g, 0, foregroundRequest)
		err = g.readBufferedRange(ctx, ctx, room, "object", rangeRead{
			end: int64(len(buf)), buf: buf, progress: fillProgress{download: o},
		})
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Len(t, delays, maxRetryAttemps-1)
		require.Equal(t, initialRetryInterval, delays[0])
		require.Equal(t, maxRetryInterval, delays[len(delays)-1])
		for i := 1; i < len(delays); i++ {
			require.Equal(t, min(maxRetryInterval, time.Duration(float64(delays[i-1])*retryIntervalFactor)), delays[i])
		}
		require.Zero(t, heldRoom(g))
	})

	for _, phase := range []string{"caller_backoff", "closing_backoff", "closing_room"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			closing, closeCache := context.WithCancel(t.Context())
			defer closeCache()
			var opens atomic.Int64
			g := newObjectStorageServer(&rangeTestStorage{open: func(context.Context, int64, int64, *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
				opens.Add(1)
				return nil, rangeAttemptResponse{}, io.ErrUnexpectedEOF
			}}, 1)
			backoff, resume := make(chan struct{}), make(chan struct{})
			g.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
				close(backoff)
				select {
				case <-resume:
					return ctx.Err()
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			room, err := g.acquire(ctx)
			require.NoError(t, err)
			defer room.end()
			buf := make([]byte, 10)
			o := newBufferDownload(buf, g, 0, foregroundRequest)
			done := make(chan error, 1)
			go func() {
				done <- g.readBufferedRange(ctx, closing, room, "object", rangeRead{
					end: int64(len(buf)), buf: buf, progress: fillProgress{download: o},
				})
			}()
			receiveRangeTest(t, backoff)
			switch phase {
			case "closing_room":
				held, err := g.acquire(ctx)
				require.NoError(t, err)
				defer held.end()
				close(resume)
				require.Eventually(t, waitingFor(g, foregroundRequest, 1), 5*time.Second, time.Millisecond)
				closeCache()
			case "closing_backoff":
				closeCache()
			default:
				cancel()
			}
			require.ErrorIs(t, receiveRangeTest(t, done), context.Canceled)
			require.EqualValues(t, 1, opens.Load())
			_, waiting := g.counts()
			require.Zero(t, waiting)
		})
	}
}

// Background whole fills use normal object reads for the gaps beside the
// running memory range. Count those reads so the test can detect a duplicate.
type rangeRecoveryWholeStorage struct {
	*rangeTestStorage
	ordinary *countingStorage
}

func (s *rangeRecoveryWholeStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	return s.ordinary.Read(ctx, key, min, max)
}

func TestBufferedRangeRecoveryPromotesWaitingWholeCopy(t *testing.T) {
	const lo, hi = 8, 16
	fs, ordinary, data := newPrefetchRangeFS(t, 0, 64)
	clock := newRangeTestClock(fs.server)
	first := make(chan *blockedRangeBody, 1)
	requests := make(chan rangeTestRequest, 4)
	var calls atomic.Int64
	fs.server.raw = &rangeRecoveryWholeStorage{
		ordinary: ordinary, rangeTestStorage: &rangeTestStorage{ObjectStorage: ordinary,
			open: func(ctx context.Context, start, end int64, expected *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
				req := rangeTestRequest{start: start, end: end}
				if expected != nil {
					req.identity = *expected
				}
				requests <- req
				response := rangeTestResponse(start, end, int64(len(data)), `"fixture"`)
				if calls.Add(1) == 1 {
					body := newBlockedRangeBody(ctx, data[start:end], 2, 0)
					first <- body
					return body, response, nil
				}
				return io.NopCloser(bytes.NewReader(data[start:end])), response, nil
			},
		},
	}
	ctx := t.Context()
	req := ObjectPrefetch{FilePath: "object", Size: int64(len(data)), Ranges: []PrefetchRange{{Offset: lo, Size: hi - lo}}}
	require.NoError(t, fs.PrefetchObject(ctx, req))
	require.Equal(t, rangeTestRequest{start: lo, end: hi}, receiveRangeTest(t, requests))
	stalled := receiveRangeTest(t, first)
	receiveRangeTest(t, stalled.entered)
	f := &fs.diskCache.prefetchObjects
	f.mu.Lock()
	rangeFill := f.m[fs.diskCache.objectKey("object")][0]
	f.mu.Unlock()
	rangeFill.mu.Lock()
	o := rangeFill.download
	rangeFill.mu.Unlock()

	req.Ranges = nil
	require.NoError(t, fs.PrefetchObject(ctx, req))
	require.Eventually(t, func() bool {
		o.mu.Lock()
		defer o.mu.Unlock()
		return len(o.waiters) == 1 && o.foregroundWaiters == 0
	}, 5*time.Second, time.Millisecond, "whole copy waits as a background dependency")
	clock.advance(2 * fs.server.rangeRecovery.noBytes)
	require.NoError(t, stalled.ctx.Err())
	require.EqualValues(t, 1, calls.Load())

	// This read needs bytes on both sides of the memory range. It joins
	// the whole fill, which promotes its already-waiting dependency.
	read := startRangeTestRead(ctx, fs, 0, int64(len(data)))
	require.Eventually(t, func() bool {
		o.mu.Lock()
		defer o.mu.Unlock()
		return rangeFill.isPromoted() && len(o.waiters) == 1 && o.foregroundWaiters == 1
	}, 5*time.Second, time.Millisecond)
	clock.advance(fs.server.rangeRecovery.noBytes)
	next := receiveRangeTest(t, requests)
	require.Equal(t, rangeTestRequest{start: lo + 2, end: hi,
		identity: ObjectIdentity{Size: int64(len(data)), ETag: `"fixture"`}}, next)
	got := receiveRangeTest(t, read)
	require.NoError(t, got.err)
	require.Equal(t, data, got.data)
	require.EqualValues(t, 2, calls.Load())
	ordinary.mu.Lock()
	starts := append([]int64(nil), ordinary.starts...)
	ordinary.mu.Unlock()
	require.ElementsMatch(t, []int64{0, hi}, starts)
	assertRangeReleased(t, fs)
}

func TestBufferedRangeIdleCoversTransientBackoff(t *testing.T) {
	for _, attached := range []bool{false, true} {
		t.Run(fmt.Sprintf("attached_%t", attached), func(t *testing.T) {
			g := newObjectStorageServer(nil, 1)
			clock := newRangeTestClock(g)
			var calls atomic.Int64
			g.raw = &rangeTestStorage{open: func(_ context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
				if calls.Add(1) < 4 {
					return nil, rangeAttemptResponse{status: 503}, errors.New("test transient 503")
				}
				return io.NopCloser(bytes.NewBufferString("test")), rangeTestResponse(start, end, 4, `"fixture"`), nil
			}}
			backoff, resume := make(chan struct{}, 4), make(chan struct{})
			g.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
				backoff <- struct{}{}
				select {
				case <-resume:
				case <-ctx.Done():
				}
				return ctx.Err()
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			room, err := g.acquire(ctx)
			require.NoError(t, err)
			buf := make([]byte, 4)
			o := newBufferDownload(buf, g, 0, backgroundRequest)
			done := make(chan error, 1)
			go func() {
				done <- g.readBufferedRange(ctx, ctx, room, "object", rangeRead{
					start: 0, end: 4, buf: buf, progress: fillProgress{download: o},
				})
			}()
			receiveRangeTest(t, backoff)
			clock.advance(sourceIdleTimeout / 2)
			resume <- struct{}{}
			receiveRangeTest(t, backoff)
			clock.advance(sourceIdleTimeout/2 - time.Millisecond)
			require.Empty(t, done)
			resume <- struct{}{}
			receiveRangeTest(t, backoff)
			require.Zero(t, heldRoom(g))
			joined := make(chan bool, 1)
			if attached {
				go func() { _, ok := o.waitFor(ctx, 0, 4); joined <- ok }()
				waitForRangeDownloadReader(t, o, 1)
				clock.advance(2 * sourceIdleTimeout)
				require.Empty(t, done)
				resume <- struct{}{}
				require.NoError(t, receiveRangeTest(t, done))
				require.True(t, receiveRangeTest(t, joined))
				require.Equal(t, "test", string(buf))
				require.EqualValues(t, 4, calls.Load())
			} else {
				clock.advance(time.Millisecond)
				require.ErrorIs(t, receiveRangeTest(t, done), errSourceIdle)
				require.EqualValues(t, 3, calls.Load())
			}
			require.Zero(t, heldRoom(g))
			require.Empty(t, g.rangeRecoveries)
		})
	}
}

func TestBufferedRangeIdleDuringRetryClassification(t *testing.T) {
	g := newObjectStorageServer(nil, 1)
	clock := newRangeTestClock(g)
	classifying, resume := make(chan struct{}), make(chan struct{})
	defer close(resume)
	g.raw = &rangeTestStorage{
		open: func(context.Context, int64, int64, *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
			return nil, rangeAttemptResponse{status: 503}, errors.New("test transient 503")
		},
		retryCheck: func(error, int) bool {
			close(classifying)
			<-resume
			return true
		},
	}
	ctx := t.Context()
	room, err := g.acquire(ctx)
	require.NoError(t, err)
	buf := make([]byte, 4)
	o := newBufferDownload(buf, g, 0, backgroundRequest)
	done := make(chan error, 1)
	go func() {
		done <- g.readBufferedRange(ctx, ctx, room, "object", rangeRead{
			start: 0, end: 4, buf: buf, progress: fillProgress{download: o},
		})
	}()
	receiveRangeTest(t, classifying)
	clock.advance(sourceIdleTimeout)
	resume <- struct{}{}
	require.ErrorIs(t, receiveRangeTest(t, done), errSourceIdle)
	require.Zero(t, heldRoom(g))
}

func TestBufferedRangeFullReadWithProtocolError(t *testing.T) {
	for _, readErr := range []error{errors.New("malformed chunked encoding"), io.ErrUnexpectedEOF} {
		t.Run(readErr.Error(), func(t *testing.T) {
			fs, _, data := newPrefetchRangeFS(t, 0, 64)
			newRangeTestClock(fs.server)
			entered := make(chan struct{})
			release := make(chan struct{})
			var calls atomic.Int64
			fs.server.raw = &rangeTestStorage{open: func(ctx context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
				if calls.Add(1) > 1 {
					return nil, rangeAttemptResponse{}, errors.New("unexpected empty suffix request")
				}
				body := io.NopCloser(readerFunc(func(dst []byte) (int, error) {
					close(entered)
					select {
					case <-release:
						return copy(dst, data[start:end]), readErr
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				}))
				return body, rangeTestResponse(start, end, int64(len(data)), `"fixture"`), nil
			}}
			read := startRangeTestRead(t.Context(), fs, 0, int64(len(data)))
			receiveRangeTest(t, entered)
			waitRangeReaders(t, fs, 1)
			close(release)
			got := receiveRangeTest(t, read)
			if errors.Is(readErr, io.ErrUnexpectedEOF) {
				require.True(t, moerr.IsMoErrCode(got.err, moerr.ErrUnexpectedEOF), "%v", got.err)
			} else {
				require.ErrorIs(t, got.err, readErr)
			}
			require.Empty(t, got.data)
			assertRangeReleased(t, fs)
			require.Empty(t, fs.diskCache.objectFiles("object"))
			require.EqualValues(t, 1, calls.Load())
		})
	}
}

func TestBufferedRangeDeleteBeforeFirstAdmission(t *testing.T) {
	const size = 64
	fs, raw, data := newPrefetchRangeFS(t, 0, size)
	free := limitRoom(t, fs.server, 1, 1)
	g := fs.server
	newRangeTestClock(g)
	ctx := t.Context()
	held, err := g.acquire(ctx)
	require.NoError(t, err)
	defer held.end()

	var opens atomic.Int64
	g.raw = &rangeTestStorage{ObjectStorage: raw, open: func(_ context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
		opens.Add(1)
		return io.NopCloser(bytes.NewReader(data[start:end])), rangeTestResponse(start, end, size, `"fixture"`), nil
	}}
	p := fs.diskCache.newFill("object", 0, size, fs.source("object"))
	p.readStarted = true
	p.setContext(ctx)
	got, err := fs.diskCache.registerFill(ctx, p)
	require.NoError(t, err)
	require.Same(t, p, got)
	defer p.release()
	go p.run(nil)
	require.Eventually(t, waitingFor(g, foregroundRequest, 1), 5*time.Second, time.Millisecond)
	require.Nil(t, p.joinableDownload())
	deleted := make(chan error, 1)
	go func() { deleted <- fs.Delete(ctx, "object") }()
	// Delete needs the same room. The registered read must leave the
	// queue even though no request can acquire that room yet.
	receiveRangeTest(t, p.endedCh)
	require.ErrorIs(t, p.ctx.Err(), context.Canceled)
	require.Nil(t, p.joinableDownload())
	require.Zero(t, opens.Load())
	require.Empty(t, deleted)
	held.end()
	require.NoError(t, receiveRangeTest(t, deleted))
	require.Zero(t, opens.Load())
	require.Empty(t, fs.diskCache.objectFiles("object"))
	free()
	assertRangeReleased(t, fs)
}

func TestBufferedRangePanicReleasesRecoveryPermit(t *testing.T) {
	for _, phase := range []string{"read", "close", "reopen"} {
		t.Run(phase, func(t *testing.T) {
			const data = "0123456789"
			panicValue := errors.New("test range panic")
			g := newObjectStorageServer(nil, 1)
			g.rangeRecoveries = make(chan struct{}, 1)
			clock := newRangeTestClock(g)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered, closed := make(chan struct{}), make(chan struct{})
			var attempts atomic.Int64
			g.raw = &rangeTestStorage{open: func(ctx context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
				if attempts.Add(1) > 1 {
					if phase != "reopen" {
						return nil, rangeAttemptResponse{}, errors.New("unexpected recovery")
					}
					panic(panicValue)
				}
				body := &readCloser{r: readerFunc(func([]byte) (int, error) {
					close(entered)
					<-ctx.Done()
					if phase == "read" {
						panic(panicValue)
					}
					return 0, ctx.Err()
				}), closeFunc: func() error {
					close(closed)
					if phase == "close" {
						panic(panicValue)
					}
					return nil
				}}
				return body, rangeTestResponse(start, end, int64(len(data)), `"fixture"`), nil
			}}
			room, err := g.acquire(ctx)
			require.NoError(t, err)
			buf := make([]byte, len(data))
			o := newBufferDownload(buf, g, 0, foregroundRequest)
			readsBefore := testutil.ToFloat64(activeReads)
			panicked := make(chan any, 1)
			go func() {
				defer func() { panicked <- recover() }()
				_ = g.readBufferedRange(ctx, ctx, room, "object", rangeRead{
					key: "object", end: int64(len(data)), buf: buf, progress: fillProgress{download: o},
				})
			}()
			receiveRangeTest(t, entered)
			waiter := make(chan bool, 1)
			go func() { _, ok := o.waitFor(ctx, 0, int64(len(data))); waiter <- ok }()
			waitForRangeDownloadReader(t, o, 1)
			clock.advance(g.rangeRecovery.noBytes)
			require.Same(t, panicValue, receiveRangeTest(t, panicked))
			receiveRangeTest(t, closed)
			require.Zero(t, heldRoom(g))
			require.Empty(t, g.rangeRecoveries)
			require.Equal(t, readsBefore, testutil.ToFloat64(activeReads))
			o.mu.Lock()
			retired := o.rangeAttempt == nil
			o.mu.Unlock()
			require.True(t, retired)
			cancel()
			require.False(t, receiveRangeTest(t, waiter))
		})
	}
}

func TestBufferedRangeKnownLengthNeedsNoTailRead(t *testing.T) {
	const data = "0123456789"
	g := newObjectStorageServer(nil, 1)
	newRangeTestClock(g)
	var reads atomic.Int64
	g.raw = &rangeTestStorage{open: func(_ context.Context, start, end int64, _ *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
		body := io.NopCloser(readerFunc(func(p []byte) (int, error) {
			if reads.Add(1) != 1 {
				return 0, errors.New("unexpected probe after Content-Length")
			}
			return copy(p, data), nil
		}))
		return body, rangeTestResponse(start, end, int64(len(data)), "\"fixture\""), nil
	}}
	ctx := t.Context()
	room, err := g.acquire(ctx)
	require.NoError(t, err)
	buf := make([]byte, len(data))
	o := newBufferDownload(buf, g, 0, foregroundRequest)
	require.NoError(t, g.readBufferedRange(ctx, ctx, room, "object", rangeRead{
		key: "object", end: int64(len(data)), buf: buf, progress: fillProgress{download: o},
	}))
	require.Equal(t, data, string(buf))
	require.EqualValues(t, 1, reads.Load())
	require.Zero(t, heldRoom(g))
}

func TestExactReadRechecksCacheAtFillRegistration(t *testing.T) {
	fs, _, data := newPrefetchRangeFS(t, 0, 64)
	d := fs.diskCache
	ctx := t.Context()
	// A reader plans an exact miss. A peer publishes a containing range
	// and retires before the reader takes the registration lock.
	p := d.ownFill(ctx, fillRead{filePath: "object", src: fs.source("object")}, 1, 5)
	require.NotNil(t, p)
	defer p.cancel()
	require.NoError(t, d.Update(ctx, &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 0, Size: 64, Data: data[:64]}}}, false))
	got, err := d.registerFill(ctx, p)
	require.NoError(t, err)
	if got == p {
		p.finish(nil)
		p.release()
	}
	require.True(t, got == nil, "registered a redundant download")
	b, ok := d.cachedBytes(ctx, "object", 1, 5)
	require.True(t, ok)
	require.Equal(t, data[1:5], b)
}
