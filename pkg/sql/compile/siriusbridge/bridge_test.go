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

package siriusbridge

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/stretchr/testify/require"
)

type testDriver struct {
	q         *testQuery
	closed    atomic.Bool
	prepares  atomic.Int32
	stops     atomic.Int32
	closes    atomic.Int32
	prepareFn func(context.Context, Request) (queryDriver, error)
	stopFn    func() error
	closeFn   func(context.Context) error
}

func (d *testDriver) prepare(ctx context.Context, req Request) (queryDriver, error) {
	d.prepares.Add(1)
	if d.prepareFn != nil {
		return d.prepareFn(ctx, req)
	}
	return d.q, nil
}
func (d *testDriver) stop() error {
	d.stops.Add(1)
	if d.stopFn != nil {
		return d.stopFn()
	}
	return d.q.cancel()
}
func (d *testDriver) close(ctx context.Context) error {
	d.closes.Add(1)
	if d.closeFn != nil {
		if err := d.closeFn(ctx); err != nil {
			return err
		}
	}
	d.closed.Store(true)
	return nil
}

type testQuery struct {
	entered    chan struct{}
	cancelled  chan struct{}
	once       sync.Once
	closed     atomic.Bool
	fill       bool
	nextErr    error
	nextFn     func(func(Result) error) error
	starts     atomic.Int32
	cancels    atomic.Int32
	closes     atomic.Int32
	source     inputDriver
	cancelFn   func() error
	closeFn    func(context.Context) error
	statistics ExecutionStats
}

func (q *testQuery) statisticsSnapshot() ExecutionStats { return q.statistics }

func TestTerminalStatisticsSurviveQueryDestruction(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	q, err := r.Prepare(t.Context(), testRequest())
	if err != nil {
		t.Fatal(err)
	}
	if _, ready := q.Statistics(); ready {
		t.Fatal("unclosed query advertised terminal statistics")
	}
	d.q.statistics = ExecutionStats{Terminal: true, SourceMask: 1, GPUTasksStarted: 4, GPUTasksCompleted: 4, ResultRows: 3}
	if err := q.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	stats, ready := q.Statistics()
	if !ready || stats != d.q.statistics {
		t.Fatalf("statistics after close: ready=%v stats=%+v", ready, stats)
	}
}

func (q *testQuery) start() error { q.starts.Add(1); return nil }
func (q *testQuery) cancel() error {
	q.cancels.Add(1)
	if q.cancelFn != nil {
		return q.cancelFn()
	}
	q.once.Do(func() { close(q.cancelled) })
	return nil
}
func (q *testQuery) next(fill func(Result) error) error {
	close(q.entered)
	if q.nextFn != nil {
		return q.nextFn(fill)
	}
	if q.nextErr != nil {
		return q.nextErr
	}
	if q.fill {
		return fill(Result{Rows: 1})
	}
	<-q.cancelled
	return context.Canceled
}
func (q *testQuery) close(ctx context.Context) error {
	q.closes.Add(1)
	if q.closeFn != nil {
		if err := q.closeFn(ctx); err != nil {
			return err
		}
	}
	q.closed.Store(true)
	return nil
}
func (q *testQuery) input(uint64) inputDriver { return q.source }
func testRuntime() (*Runtime, *testDriver) {
	d := &testDriver{q: &testQuery{entered: make(chan struct{}), cancelled: make(chan struct{})}}
	return newRuntime(d), d
}
func testRequest() Request {
	return Request{QueryID: []byte("test"), Plan: []byte{1}, Columns: []Column{{OID: 1, Name: "c"}}}
}

func TestCancellationWakesNativeCall(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	q, err := r.Prepare(context.Background(), testRequest())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx, func(Result) error { return nil }) }()
	<-d.q.entered
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run: %v", err)
	}
	if err := q.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !d.q.closed.Load() {
		t.Fatal("query not destroyed after cancellation joined")
	}
}

func TestCloseRetainsBorrowedResultOwner(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	d.q.fill = true
	req := testRequest()
	q, err := r.Prepare(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	borrowed := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- q.Run(context.Background(), func(Result) error { close(borrowed); <-release; return context.Canceled })
	}()
	<-borrowed
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// An owner interrupted while joining Run must relinquish its attempt so
	// the later runtime cleanup can retry after the borrowed result returns.
	if err := q.Close(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("query Close: %v", err)
	}
	if err := r.Close(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close: %v", err)
	}
	if d.closed.Load() || d.q.closed.Load() {
		t.Fatal("destroyed borrowed result owner")
	}
	close(release)
	<-done
	if err := r.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !d.closed.Load() || !d.q.closed.Load() {
		t.Fatal("cleanup did not release exactly once")
	}
	if err := r.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestLazyProducerNotStartedByPrepare(t *testing.T) {
	r, _ := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	req := testRequest()
	var started atomic.Bool
	req.Reads = []Read{{BindingID: 1, Columns: []ReadColumn{{Column: Column{Name: "c"}}}, Producer: func(context.Context, *Input) error { started.Store(true); return nil }}}
	q, err := r.Prepare(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if started.Load() {
		t.Fatal("prepare/close started an MO reader")
	}
}

func TestConfigurationBounds(t *testing.T) {
	for _, c := range []Config{{ConfigPath: "config"}, {ConfigPath: "config", GPUStreams: 128, MaxWaiting: 16, CleanupTimeout: 5 * time.Second}} {
		if err := c.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []Config{{}, {ConfigPath: "config", GPUStreams: 129}, {ConfigPath: "config", MaxWaiting: 17}, {ConfigPath: "config", CleanupTimeout: -time.Nanosecond}} {
		if c.Validate() == nil {
			t.Fatalf("accepted %+v", c)
		}
	}
	if (Config{}).cleanupBudget() != 30*time.Second || (Config{CleanupTimeout: 5 * time.Second}).cleanupBudget() != 5*time.Second {
		t.Fatal("incorrect preparation cleanup budget")
	}
}

func TestCanceledBeforePreparationDoesNotSealAdmission(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	if r.cleanupTimeout != 30*time.Second {
		t.Fatalf("default cleanup timeout: %v", r.cleanupTimeout)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := testRequest()
	if _, err := r.Prepare(ctx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("Prepare: %v", err)
	}
	if d.prepares.Load() != 0 || !r.Accepting() {
		t.Fatalf("native/admission: %d/%v", d.prepares.Load(), r.Accepting())
	}
}

func TestCanceledNativePreparationJoinsAndUsesCleanupBudget(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	r.cleanupTimeout = 5 * time.Second
	type valueKey struct{}
	parent, cancelDeadline := context.WithTimeout(context.WithValue(context.Background(), valueKey{}, "statement"), 30*time.Second)
	defer cancelDeadline()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	entered, joined := make(chan struct{}), make(chan struct{})
	d.prepareFn = func(ctx context.Context, _ Request) (queryDriver, error) {
		defer close(joined)
		close(entered)
		<-ctx.Done()
		return d.q, ctx.Err()
	}
	verifyCleanup := func(cleanup context.Context) error {
		if cleanup.Err() != nil || cleanup.Value(valueKey{}) != "statement" {
			return errors.New("invalid independent cleanup context")
		}
		deadline, ok := cleanup.Deadline()
		if !ok || deadline.After(time.Now().Add(r.cleanupTimeout)) {
			return errors.New("configured cleanup budget was not applied")
		}
		select {
		case <-joined:
			return nil
		default:
			return errors.New("native preparation had not joined")
		}
	}
	d.q.closeFn = verifyCleanup
	req := testRequest()
	done := make(chan error, 1)
	go func() { _, err := r.Prepare(ctx, req); done <- err }()
	select {
	case <-entered:
	case <-parent.Done():
		t.Fatal("native preparation did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Prepare: %v", err)
		}
	case <-parent.Done():
		t.Fatal("canceled preparation did not clean up")
	}
	if d.q.closes.Load() != 1 || !r.Accepting() {
		t.Fatalf("close/admission: %d/%v", d.q.closes.Load(), r.Accepting())
	}
}

func TestNilNativeQueryIsPreparationFailure(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	d.prepareFn = func(context.Context, Request) (queryDriver, error) { return nil, nil }
	q, err := r.Prepare(context.Background(), testRequest())
	if q != nil || err == nil || !strings.Contains(err.Error(), "returned no query") {
		t.Fatalf("Prepare: query=%v err=%v", q, err)
	}
	if d.prepares.Load() != 1 || !r.Accepting() {
		t.Fatal("nil native query leaked admission")
	}
}

func TestEffectiveQueryDeadline(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	parent, cancel := context.WithDeadline(context.Background(), now.Add(time.Minute))
	defer cancel()
	for _, test := range []struct {
		name            string
		ctx             context.Context
		requested, want time.Time
	}{
		{"native default", context.Background(), time.Time{}, now.Add(15 * time.Minute)},
		{"explicit", context.Background(), now.Add(time.Hour), now.Add(time.Hour)},
		{"parent", parent, now.Add(time.Hour), now.Add(time.Minute)},
		{"ABI cap", context.Background(), now.Add(365 * 24 * time.Hour), now.Add(time.Duration(^uint32(0)) * time.Millisecond)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := effectiveDeadline(test.ctx, test.requested, now); !got.Equal(test.want) {
				t.Fatalf("deadline %v, want %v", got, test.want)
			}
		})
	}
}

func TestTerminalTimeoutReleasesQuery(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	d.q.nextErr = context.DeadlineExceeded
	req := testRequest()
	q, err := r.Prepare(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if err = q.Run(context.Background(), func(Result) error { return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run: %v", err)
	}
	if err = q.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !d.q.closed.Load() || d.q.closes.Load() != 1 || len(r.queries) != 0 {
		t.Fatal("quiesced timed-out query did not release ownership")
	}
}

func TestRunUsesPreparationDeadline(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	q, err := r.Prepare(context.Background(), testRequest())
	if err != nil {
		t.Fatal(err)
	}
	if q.deadline.IsZero() {
		t.Fatal("default native deadline was not persisted")
	}
	// Put the already-prepared owner beyond its deadline without sleeps.
	q.deadline = time.Unix(1, 0)
	if err = q.Run(context.Background(), func(Result) error { return nil }); !errors.Is(err, context.DeadlineExceeded) ||
		!errors.Is(err, moerr.CauseSiriusQueryDeadline) {
		t.Fatalf("Run: %v", err)
	}
	if d.q.starts.Load() != 0 {
		t.Fatal("expired query started native work")
	}
	if err = q.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// A moerr reports when it is constructed, so a deadline or cleanup cause
// built per query logs an ERROR even when that deadline never fires.
func TestSuccessfulQueryReportsNoErrors(t *testing.T) {
	previous := errutil.GetReportErrorFunc()
	var reports atomic.Int32
	errutil.SetErrorReporter(func(_ context.Context, err error, _ int) {
		reports.Add(1)
		t.Logf("reported: %v", err)
	})
	t.Cleanup(func() { errutil.SetErrorReporter(previous) })
	_ = moerr.NewInternalErrorNoCtx("construction-time reporting control")
	require.Equal(t, int32(1), reports.Load())
	reports.Store(0)

	r, d := testRuntime()
	// testQuery.next may be entered once: deliver one batch, then EOF.
	d.q.nextFn = func(fill func(Result) error) error {
		if err := fill(Result{Rows: 1}); err != nil {
			return err
		}
		return errEOF
	}
	q, err := r.Prepare(t.Context(), testRequest())
	require.NoError(t, err)
	var rows uint32
	require.NoError(t, q.Run(t.Context(), func(result Result) error {
		rows += result.Rows
		return nil
	}))
	require.Equal(t, uint32(1), rows)
	require.NoError(t, q.Close(t.Context()))
	require.NoError(t, r.Close(t.Context()))
	require.Zero(t, reports.Load())
}

// Real expiries: the fakes block until their context ends and return only the
// generic context error, as native calls did. The boundary that owns each
// deadline must still name it.
func TestExpiredSiriusDeadlinesReturnTheirCause(t *testing.T) {
	t.Run("preparation", func(t *testing.T) {
		r, d := testRuntime()
		t.Cleanup(func() { _ = r.Close(context.Background()) })
		d.prepareFn = func(ctx context.Context, _ Request) (queryDriver, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		req := testRequest()
		req.Deadline = time.Now().Add(20 * time.Millisecond)
		_, err := r.Prepare(context.Background(), req)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, moerr.CauseSiriusQueryDeadline)
	})
	t.Run("preparation cleanup", func(t *testing.T) {
		r, d := testRuntime()
		r.cleanupTimeout = 20 * time.Millisecond
		prepareErr := errors.New("prepare failed")
		d.prepareFn = func(context.Context, Request) (queryDriver, error) { return d.q, prepareErr }
		closes := 0
		d.q.closeFn = func(ctx context.Context) error {
			closes++
			if closes > 1 {
				return nil // let the runtime teardown below finish
			}
			<-ctx.Done()
			return ctx.Err()
		}
		_, err := r.Prepare(context.Background(), testRequest())
		require.ErrorIs(t, err, prepareErr)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, moerr.CauseSiriusPreparationCleanup)
		require.NoError(t, r.Close(context.Background()))
	})
	t.Run("close waiting for run", func(t *testing.T) {
		r, d := testRuntime()
		release := make(chan struct{})
		d.q.nextFn = func(func(Result) error) error { <-release; return errEOF }
		q, err := r.Prepare(context.Background(), testRequest())
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- q.Run(context.Background(), func(Result) error { return nil }) }()
		<-d.q.entered
		cause := errors.New("close budget")
		ctx, cancel := context.WithTimeoutCause(context.Background(), 20*time.Millisecond, cause)
		defer cancel()
		err = q.Close(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, cause)
		close(release)
		require.NoError(t, <-done)
		require.NoError(t, r.Close(context.Background()))
	})
}

func TestWithContextCauseHelper(t *testing.T) {
	require.NoError(t, withContextCause(context.Background(), nil))
	other := errors.New("other")
	require.Same(t, other, withContextCause(context.Background(), other))

	cause := errors.New("budget")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(cause)
	require.NoError(t, withContextCause(ctx, nil))
	err := withContextCause(ctx, context.Canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, cause)
	// Already carrying the cause: unchanged, so the cause is not repeated.
	require.Same(t, err, withContextCause(ctx, err))

	plain, cancelPlain := context.WithCancel(context.Background())
	cancelPlain()
	require.Same(t, other, withContextCause(plain, other))
	require.Equal(t, context.Canceled, contextError(plain))
}

func TestAdmissionBoundsPreparingAndOwnedQueries(t *testing.T) {
	r, d := testRuntime()
	if r.maxQueries != 17 {
		t.Fatalf("default query capacity: %d", r.maxQueries)
	}
	r.maxQueries = 2
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	entered := make(chan struct{}, 2)
	gate := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate) }) }
	defer release()
	d.prepareFn = func(ctx context.Context, _ Request) (queryDriver, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &testQuery{entered: make(chan struct{}), cancelled: make(chan struct{})}, nil
	}
	request := testRequest()
	type preparation struct {
		query *Query
		err   error
	}
	prepared := make(chan preparation, 2)
	for range 2 {
		go func() { q, err := r.Prepare(ctx, request); prepared <- preparation{q, err} }()
	}
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("preparation did not enter native driver")
		}
	}
	rejected := testRequest()
	if _, err := r.Prepare(ctx, rejected); err == nil {
		t.Fatal("concurrent preparation exceeded admission")
	}
	if d.prepares.Load() != 2 {
		t.Fatalf("driver preparation calls: %d", d.prepares.Load())
	}
	release()
	queries := make([]*Query, 0, 2)
	for range 2 {
		select {
		case result := <-prepared:
			if result.err != nil {
				t.Fatal(result.err)
			}
			queries = append(queries, result.query)
			t.Cleanup(func() { _ = result.query.Close(context.Background()) })
		case <-ctx.Done():
			t.Fatal("preparation did not complete")
		}
	}
	if _, err := r.Prepare(ctx, rejected); err == nil {
		t.Fatal("unclosed queries stopped counting against admission")
	}
	if d.prepares.Load() != 2 {
		t.Fatalf("owned-query preparation calls: %d", d.prepares.Load())
	}
	if err := queries[0].Close(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := r.Prepare(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = next.Close(context.Background()) })
	if d.prepares.Load() != 3 {
		t.Fatal("closing a query did not return admission")
	}
	if err := queries[1].Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := next.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentQueryCloseWaitsWithOwnContext(t *testing.T) {
	r, d := testRuntime()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	closeEntered := make(chan struct{})
	closeGate := make(chan struct{})
	var closeGateOnce sync.Once
	openCloseGate := func() { closeGateOnce.Do(func() { close(closeGate) }) }
	t.Cleanup(openCloseGate)
	d.q.closeFn = func(context.Context) error {
		close(closeEntered)
		<-closeGate
		return nil
	}
	d.stopFn = func() error { return nil }
	req := testRequest()
	q, err := r.Prepare(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	first := make(chan error, 1)
	go func() { first <- q.Close(ctx) }()
	select {
	case <-closeEntered:
	case <-ctx.Done():
		t.Fatal("query cleanup did not start")
	}
	short, cancelShort := context.WithCancel(ctx)
	cancelShort()
	if err = q.Close(short); !errors.Is(err, context.Canceled) {
		t.Fatalf("second Close: %v", err)
	}
	if d.q.closes.Load() != 1 || d.stops.Load() != 0 {
		t.Fatalf("concurrent cleanup ownership: close=%d stop=%d", d.q.closes.Load(), d.stops.Load())
	}
	openCloseGate()
	if err = <-first; err != nil {
		t.Fatal(err)
	}
	if d.q.closes.Load() != 1 {
		t.Fatalf("cleanup calls: %d", d.q.closes.Load())
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if d.stops.Load() != 1 {
		t.Fatalf("runtime stop calls: %d", d.stops.Load())
	}
}

func TestConcurrentQueryCloseJoinsCancelBeforeDestroy(t *testing.T) {
	for _, completed := range []bool{false, true} {
		t.Run(map[bool]string{false: "prepared", true: "completed"}[completed], func(t *testing.T) {
			r, d := testRuntime()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cancelEntered, cancelGate := make(chan struct{}), make(chan struct{})
			var gateOnce sync.Once
			openGate := func() { gateOnce.Do(func() { close(cancelGate) }) }
			var workers sync.WaitGroup
			t.Cleanup(func() { openGate(); workers.Wait(); _ = r.Close(context.Background()) })
			var cancelActive, overlapped atomic.Bool
			cancelFn := func() error {
				if d.q.cancels.Load() == 1 {
					cancelActive.Store(true)
					close(cancelEntered)
					<-cancelGate
					cancelActive.Store(false)
				}
				return nil
			}
			d.q.closeFn = func(context.Context) error {
				overlapped.Store(cancelActive.Load())
				return nil
			}
			// Engine stop has its own handle, not a borrowed query handle. Do not
			// model it with testDriver's default delegation to query.cancel here.
			d.stopFn = func() error { return nil }
			req := testRequest()

			q, err := r.Prepare(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			if completed {
				d.q.nextErr = errEOF
				if err = q.Run(ctx, func(Result) error { return nil }); err != nil {
					t.Fatal(err)
				}
				// Run has joined all its control calls. Count Close's borrowers only.
				d.q.cancels.Store(0)
			}
			d.q.cancelFn = cancelFn // idle is closed in both lifecycle states.
			first := make(chan error, 1)
			workers.Add(1)
			go func() { defer workers.Done(); first <- q.Close(ctx) }()
			select {
			case <-cancelEntered:
			case <-ctx.Done():
				t.Fatal("cancel did not enter")
			}
			// A cancelled competitor must return promptly without borrowing the
			// handle. The old pre-claim window invokes a second cancel every time.
			short, cancelShort := context.WithCancel(ctx)
			cancelShort()
			if err = q.Close(short); !errors.Is(err, context.Canceled) {
				t.Fatalf("competing Close: %v", err)
			}
			if d.q.cancels.Load() != 1 || d.q.closes.Load() != 0 {
				t.Fatalf("unjoined cancel borrower: cancel=%d close=%d", d.q.cancels.Load(), d.q.closes.Load())
			}
			second := make(chan error, 1)
			workers.Add(1)
			go func() { defer workers.Done(); second <- q.Close(ctx) }()
			openGate()
			for _, done := range []chan error{first, second} {
				select {
				case err = <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("Close did not finish")
				}
			}
			if overlapped.Load() || d.q.cancels.Load() != 1 || d.q.closes.Load() != 1 {
				t.Fatalf("native lifetime: overlap=%v cancel=%d close=%d", overlapped.Load(), d.q.cancels.Load(), d.q.closes.Load())
			}
		})
	}
}

func TestConcurrentRuntimeCloseWaitsWithOwnContext(t *testing.T) {
	r, d := testRuntime()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	closeEntered := make(chan struct{})
	closeGate := make(chan struct{})
	var closeGateOnce sync.Once
	openCloseGate := func() { closeGateOnce.Do(func() { close(closeGate) }) }
	t.Cleanup(openCloseGate)
	d.closeFn = func(context.Context) error {
		close(closeEntered)
		<-closeGate
		return nil
	}
	first := make(chan error, 1)
	go func() { first <- r.Close(ctx) }()
	select {
	case <-closeEntered:
	case <-ctx.Done():
		t.Fatal("engine cleanup did not start")
	}
	short, cancelShort := context.WithCancel(ctx)
	cancelShort()
	if err := r.Close(short); !errors.Is(err, context.Canceled) {
		t.Fatalf("second Close: %v", err)
	}
	if d.closes.Load() != 1 {
		t.Fatalf("concurrent engine close calls: %d", d.closes.Load())
	}
	openCloseGate()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if d.closes.Load() != 1 || !d.closed.Load() {
		t.Fatalf("engine close calls/success: %d/%v", d.closes.Load(), d.closed.Load())
	}
}

func TestCleanupPanicsBecomeRetryableMOErrors(t *testing.T) {
	t.Run("native cancel", func(t *testing.T) {
		r, d := testRuntime()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var calls atomic.Int32
		d.q.cancelFn = func() error {
			if calls.Add(1) == 1 {
				panic("native cancel boom")
			}
			return nil
		}
		q, err := r.Prepare(ctx, testRequest())
		if err != nil {
			t.Fatal(err)
		}
		if err = q.Close(ctx); err == nil || !strings.Contains(err.Error(), "native query cancel panicked") {
			t.Fatalf("Close: %v", err)
		}
		var converted *moerr.Error
		if !errors.As(err, &converted) {
			t.Fatalf("panic was not converted to moerr: %v", err)
		}
		if err = r.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("native query", func(t *testing.T) {
		r, d := testRuntime()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var calls atomic.Int32
		d.q.closeFn = func(context.Context) error {
			if calls.Add(1) == 1 {
				panic("native close boom")
			}
			return nil
		}
		q, err := r.Prepare(ctx, testRequest())
		if err != nil {
			t.Fatal(err)
		}
		if err = q.Close(ctx); err == nil || !strings.Contains(err.Error(), "native query close panicked") {
			t.Fatalf("Close: %v", err)
		}
		var converted *moerr.Error
		if !errors.As(err, &converted) {
			t.Fatalf("panic was not converted to moerr: %v", err)
		}
		if err = q.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 2 {
			t.Fatalf("native close attempts: %d", calls.Load())
		}
		if err = r.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("engine stop", func(t *testing.T) {
		r, d := testRuntime()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var calls atomic.Int32
		d.stopFn = func() error {
			if calls.Add(1) == 1 {
				panic("engine stop boom")
			}
			return nil
		}
		err := r.Close(ctx)
		if err == nil || !strings.Contains(err.Error(), "engine stop panicked") {
			t.Fatalf("Close: %v", err)
		}
		var converted *moerr.Error
		if !errors.As(err, &converted) {
			t.Fatalf("panic was not converted to moerr: %v", err)
		}
		if err = r.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 2 || d.stops.Load() != 2 {
			t.Fatalf("engine stop attempts: %d/%d", calls.Load(), d.stops.Load())
		}
	})

	t.Run("engine", func(t *testing.T) {
		r, d := testRuntime()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var calls atomic.Int32
		d.closeFn = func(context.Context) error {
			if calls.Add(1) == 1 {
				panic("engine close boom")
			}
			return nil
		}
		err := r.Close(ctx)
		if err == nil || !strings.Contains(err.Error(), "engine close panicked") {
			t.Fatalf("Close: %v", err)
		}
		var converted *moerr.Error
		if !errors.As(err, &converted) {
			t.Fatalf("panic was not converted to moerr: %v", err)
		}
		if err = r.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 2 || d.closes.Load() != 2 {
			t.Fatalf("engine close attempts: %d/%d", calls.Load(), d.closes.Load())
		}
	})
}

func TestCleanupFailureSealsAdmissionBeforeStopReturns(t *testing.T) {
	r, d := testRuntime()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stopEntered := make(chan struct{})
	stopGate := make(chan struct{})
	var stopGateOnce sync.Once
	openStopGate := func() { stopGateOnce.Do(func() { close(stopGate) }) }
	t.Cleanup(openStopGate)
	d.q.closeFn = func(context.Context) error {
		if d.q.closes.Load() == 1 {
			return errors.New("native cleanup unavailable")
		}
		return nil
	}
	d.stopFn = func() error {
		close(stopEntered)
		<-stopGate
		return nil
	}
	req := testRequest()
	q, err := r.Prepare(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- q.Close(ctx) }()
	select {
	case <-stopEntered:
	case <-ctx.Done():
		t.Fatal("failed cleanup did not stop the engine")
	}
	rejected := testRequest()
	if _, err = r.Prepare(ctx, rejected); err == nil {
		t.Fatal("sealed runtime admitted a query")
	}
	if d.prepares.Load() != 1 {
		t.Fatalf("post-seal native calls: %d", d.prepares.Load())
	}
	openStopGate()
	if err = <-closed; err == nil {
		t.Fatal("cleanup failure was lost")
	}
	if err = q.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

type panicTestInput struct {
	failed   atomic.Int32
	finished atomic.Int32
	failure  error // Read only after Run joins the producer.
	lease    *leaseTestDriver
}

type noopInputLease struct{}

func (*noopInputLease) publish(uint32, []Vector) error { return nil }
func (*noopInputLease) release() error                 { return nil }

func (i *panicTestInput) acquire(context.Context, uint64) (inputLeaseDriver, error) {
	if i.lease != nil {
		return i.lease, nil
	}
	return &noopInputLease{}, nil
}
func (i *panicTestInput) finish() error        { i.finished.Add(1); return nil }
func (i *panicTestInput) fail(err error) error { i.failure = err; i.failed.Add(1); return nil }

type panicPublishLease struct{ released atomic.Int32 }

func (*panicPublishLease) publish(uint32, []Vector) error { panic("publish panic") }
func (l *panicPublishLease) release() error               { l.released.Add(1); return nil }

type panicPublishInput struct{ lease *panicPublishLease }

func (i *panicPublishInput) acquire(context.Context, uint64) (inputLeaseDriver, error) {
	return i.lease, nil
}
func (*panicPublishInput) finish() error    { return nil }
func (*panicPublishInput) fail(error) error { return nil }

func TestInputPublishPanicStillReleasesNativeLease(t *testing.T) {
	runtime, driver := testRuntime()
	t.Cleanup(func() { _ = runtime.Close(context.Background()) })
	lease := new(panicPublishLease)
	driver.q.source = &panicPublishInput{lease: lease}
	request := testRequest()
	request.Reads = []Read{{BindingID: 1, Columns: []ReadColumn{{Column: Column{Name: "c"}}}, Producer: func(ctx context.Context, input *Input) (err error) {
		owned, err := input.Acquire(ctx, 1)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, owned.Release()) }()
		return owned.Publish(ctx, 1, []Vector{{Data: []byte{1}}})
	}}}
	query, err := runtime.Prepare(t.Context(), request)
	require.NoError(t, err)
	require.ErrorContains(t, query.Run(t.Context(), func(Result) error { return nil }), "publish panic")
	require.NoError(t, query.Close(t.Context()))
	require.Equal(t, int32(1), lease.released.Load())
}

func TestProducerPanicReportsFailureCancelsAndJoins(t *testing.T) {
	r, d := testRuntime()
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	source := &panicTestInput{lease: new(leaseTestDriver)}
	d.q.source = source
	exited := make(chan struct{})
	req := testRequest()
	req.Reads = []Read{{BindingID: 1, Columns: []ReadColumn{{Column: Column{Name: "c"}}}, Producer: func(ctx context.Context, input *Input) error {
		defer close(exited)
		lease, err := input.Acquire(ctx, 1)
		if err != nil {
			return err
		}
		defer func() { _ = lease.Release() }()
		select {
		case <-d.q.entered:
			panic("producer boom")
		case <-ctx.Done():
			return ctx.Err()
		}
	}}}
	q, err := r.Prepare(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	err = q.Run(ctx, func(Result) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "producer callback panicked: producer boom") {
		t.Fatalf("Run: %v", err)
	}
	var producerPanic *moerr.Error
	if !errors.As(err, &producerPanic) {
		t.Fatalf("producer panic was not converted to moerr: %v", err)
	}
	if source.failed.Load() != 1 || source.finished.Load() != 0 || source.failure == nil {
		t.Fatalf("producer fail/finish calls: %d/%d", source.failed.Load(), source.finished.Load())
	}
	if source.lease.releases.Load() != 1 || source.lease.publishes.Load() != 0 {
		t.Fatalf("unpublished producer lease: release=%d publish=%d", source.lease.releases.Load(), source.lease.publishes.Load())
	}
	select {
	case <-exited:
	default:
		t.Fatal("Run retained a producer goroutine")
	}
	if err = q.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if d.q.closes.Load() != 1 {
		t.Fatalf("native close calls: %d", d.q.closes.Load())
	}
}
