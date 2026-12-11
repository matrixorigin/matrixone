// Copyright 2024 Matrix Origin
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

package logservicedriver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver/entry"
	walentry "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/entry"
	"github.com/stretchr/testify/require"
)

func TestReplayCancel34293(t *testing.T) {
	for _, tc := range []struct {
		name       string
		count      int
		want       int
		gap        bool
		groupCause bool
	}{
		{name: "two_entries_at_EOF", count: 2, want: 2},
		{name: "full_queue_22", count: 22, want: 22},
		{name: "full_queue_50", count: 50, want: 22},
		{name: "gap_with_queued_internal_entry", count: 2, want: 2, gap: true},
		{name: "gap_after_in_flight_internal_entry", count: 1, want: 1, gap: true},
		{name: "group_cause_at_EOF", count: 2, want: 2, groupCause: true},
		{name: "group_cause_at_gap", count: 2, want: 2, gap: true, groupCause: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				cause := errors.New("cancel replay with outstanding entries")
				releaseGroup := func() {}
				if tc.groupCause {
					group := walentry.NewGroupError(cause)
					cause = group
					releaseGroup = sync.OnceFunc(group.Release)
					defer releaseGroup()
				}
				entered, release := make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()

				backend := &replayTestBackend{records: []logservice.LogRecord{
					encodeReplayRecord(t, 1, tc.count, 0),
				}}
				if tc.gap {
					backend.records = append(backend.records, encodeReplayRecord(t, uint64(tc.count+2), 1, 0))
				}
				var handled, notified []uint64
				skipCalls := 0
				scheduled := make(chan uint64, 1)
				r, tracked := trackReplay(backend, func(e *entry.Entry) driver.ReplayEntryState {
					handled = append(handled, e.DSN)
					if e.DSN == 1 {
						close(entered)
						<-release
						if tc.count <= 2 {
							cancel(cause)
						}
					}
					if tc.gap {
						return driver.RE_Internal
					}
					return driver.RE_Nomal
				}, WithReplayerOnApplied(func(e *entry.Entry) { notified = append(notified, e.DSN) }),
					WithReplayerOnScheduled(func(_ uint64, record LogEntry) { scheduled <- record.DSNRange().End }),
					WithReplayerAppendSkipCmd(func(context.Context, map[uint64]uint64) error {
						skipCalls++
						return nil
					}))

				done := make(chan error, 1)
				go func() { done <- r.Replay(ctx) }()
				<-entered
				synctest.Wait()
				entries := takeReplayEntries(t, tracked, tc.want)

				if tc.count > 20 {
					// Entry 22 must be rejected while entry 1 still holds the
					// consumer and entries 2 through 21 fill the queue.
					cancel(cause)
					synctest.Wait()
					require.True(t, entries[21].isFreed())
					require.False(t, entries[20].isFreed())
					require.Empty(t, scheduled)
				} else {
					// The producer has reached its EOF or gap completion
					// barrier with the whole first record admitted.
					require.Len(t, scheduled, 1)
					require.Equal(t, uint64(tc.count), <-scheduled)
				}

				unblock()
				synctest.Wait()
				require.Len(t, done, 1, "replay must finish before the group is released")
				require.True(t, <-done == cause, "replay changed the cancellation cause")
				releaseGroup()
				require.Equal(t, []uint64{1}, handled)
				require.Zero(t, skipCalls)
				require.Empty(t, tracked)
				checkReplayEntry(t, entries[0], nil)
				for _, e := range entries[1:] {
					checkReplayEntry(t, e, cause)
				}
				if tc.count > 20 {
					require.Zero(t, r.waterMarks.dsnScheduled)
				}
				if tc.gap {
					require.Empty(t, notified)
					require.Equal(t, uint64(tc.count), r.waterMarks.dsnScheduled)
					require.Zero(t, r.stats.appliedLSNCount.Load())
				} else {
					require.Equal(t, []uint64{1}, notified)
					require.EqualValues(t, 1, r.stats.appliedLSNCount.Load())
				}
			})
		})
	}

	t.Run("external_cancel_before_walk", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		cause := errors.New("cancel after reading the record")
		backend := &replayTestBackend{
			records: []logservice.LogRecord{encodeReplayRecord(t, 1, 2, 0)},
			onEOF: func() error {
				cancel(cause)
				return nil
			},
		}
		r, tracked := trackReplay(backend, nil)
		require.ErrorIs(t, r.Replay(ctx), cause)
		require.Empty(t, tracked)
	})
	t.Run("cancel_at_EOF_after_last_apply", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := errors.New("cancel after the final apply")
			polling, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			reads := 0
			backend := &replayTestBackend{
				records: []logservice.LogRecord{encodeReplayRecord(t, 1, 1, 0)},
				onEOF: func() error {
					<-polling
					return nil
				},
				onTruncateRead: func() error {
					reads++
					if reads == 2 { // The first call initializes the read watermarks.
						close(polling)
						<-release
					}
					return nil
				},
			}
			var published error
			r, tracked := trackReplay(backend, func(*entry.Entry) driver.ReplayEntryState {
				return driver.RE_Nomal
			}, WithReplayerOnReplayDone(func(err error, _ DSNStats) { published = err }))
			done := make(chan error, 1)
			go func() { done <- r.Replay(ctx) }()
			<-polling
			synctest.Wait()
			// The entry and applier have finished. Replay is joining the poller.
			entries := takeReplayEntries(t, tracked, 1)
			require.True(t, entries[0].isFreed())
			select {
			case err := <-done:
				t.Fatalf("replay returned before the poller stopped: %v", err)
			default:
			}
			cancel(cause)
			unblock()
			require.ErrorIs(t, <-done, cause)
			require.ErrorIs(t, published, cause)
			checkReplayEntry(t, entries[0], nil)
		})
	})

	t.Run("applier_waits_for_producer_close_after_cancel", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := errors.New("cancel with the apply queue open")
			r, tracked := trackReplay(nil, nil)
			source, result := make(chan replayApplyItem, 1), make(chan any, 1)
			closeSource := sync.OnceFunc(func() { close(source) })
			defer closeSource()
			go func() { result <- r.streamApplying(ctx, cancel, source) }()
			cancel(cause)
			synctest.Wait()
			require.Empty(t, result)

			// Model a handoff whose send won the select concurrently with cancel.
			item := replayApplyItem{entry: r.newEntry(), done: make(chan struct{})}
			source <- item
			synctest.Wait()
			require.Empty(t, source)
			require.Empty(t, result)
			<-item.done
			closeSource()
			require.Nil(t, <-result)
			checkReplayEntry(t, takeReplayEntries(t, tracked, 1)[0], cause)
		})
	})

	for _, tc := range []struct {
		name         string
		skip         bool
		contextError bool
	}{
		{name: "read_error"},
		{name: "skip_error", skip: true},
		{name: "read_caller_cause", contextError: true},
		{name: "skip_caller_cause", skip: true, contextError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				cause := errors.New("cancel while backend is failing")
				backendErr := errors.New(tc.name)
				want := backendErr
				if tc.contextError {
					want = cause
				}
				entered, release, failed := make(chan struct{}), make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				fail := func() error {
					<-entered
					cancel(cause)
					close(failed)
					if tc.contextError {
						return cause
					}
					return backendErr
				}

				backend := &replayTestBackend{records: []logservice.LogRecord{encodeReplayRecord(t, 1, 4, 0)}}
				firstApplied := make(chan struct{})
				var handled []uint64
				var published error
				skipCalls := 0
				opts := []ReplayOption{
					WithReplayerOnApplied(func(e *entry.Entry) {
						if e.DSN == 1 {
							close(firstApplied)
						}
					}),
					WithReplayerOnReplayDone(func(err error, _ DSNStats) { published = err }),
				}
				if !tc.skip {
					backend.records = append(backend.records, encodeReplayRecord(t, 5, 1, 4))
					backend.onEOF = fail
				} else {
					backend.records = append(backend.records, encodeReplayRecord(t, 6, 1, 0))
					opts = append(opts,
						WithReplayerOnScheduled(func(_ uint64, _ LogEntry) { <-firstApplied }),
						WithReplayerAppendSkipCmd(func(context.Context, map[uint64]uint64) error {
							skipCalls++
							return fail()
						}),
					)
				}

				r, tracked := trackReplay(backend, func(e *entry.Entry) driver.ReplayEntryState {
					handled = append(handled, e.DSN)
					if e.DSN == 2 {
						close(entered)
						<-release
					}
					return driver.RE_Nomal
				}, opts...)
				done := make(chan error, 1)
				go func() { done <- r.Replay(ctx) }()
				<-failed
				synctest.Wait()
				entries := takeReplayEntries(t, tracked, 4)
				require.False(t, entries[2].isFreed())
				unblock()
				require.True(t, <-done == want, "replay changed the backend result")
				require.True(t, published == want, "callback saw a different replay result")
				require.Equal(t, []uint64{1, 2}, handled)
				require.Empty(t, tracked)
				for _, e := range entries[:2] {
					checkReplayEntry(t, e, nil)
				}
				for _, e := range entries[2:] {
					checkReplayEntry(t, e, cause)
				}
				if tc.skip {
					require.Equal(t, 1, skipCalls)
				}
			})
		})
	}

	t.Run("producer_decode_panic_on_live_context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			record := encodeReplayRecord(t, 1, 2, 0)
			footer := LogEntry(record.Payload()).GetFooter()
			badLength := uint32(1)
			copy(footer[OneEntryFooterSize+4:], types.EncodeUint32(&badLength))

			backend := &replayTestBackend{records: []logservice.LogRecord{record}}
			var handled []uint64
			var published bool
			r, tracked := trackReplay(backend, func(e *entry.Entry) driver.ReplayEntryState {
				handled = append(handled, e.DSN)
				return driver.RE_Nomal
			}, WithReplayerOnReplayDone(func(error, DSNStats) { published = true }))
			require.Panics(t, func() { _ = r.Replay(t.Context()) })
			require.NoError(t, t.Context().Err())
			require.False(t, published)
			require.Equal(t, []uint64{1}, handled)
			entries := takeReplayEntries(t, tracked, 2)
			checkReplayEntry(t, entries[0], nil)
			checkReplayEntry(t, entries[1], errReplayEntryAborted)
		})
	})

	t.Run("normal_FIFO", func(t *testing.T) {
		backend := &replayTestBackend{records: []logservice.LogRecord{
			encodeReplayRecord(t, 1, 2, 0),
			encodeReplayRecord(t, 3, 2, 2),
		}}
		var handled, notified []uint64
		r, tracked := trackReplay(backend, func(e *entry.Entry) driver.ReplayEntryState {
			handled = append(handled, e.DSN)
			if e.DSN == 2 {
				return driver.RE_Internal
			}
			return driver.RE_Nomal
		}, WithReplayerOnApplied(func(e *entry.Entry) { notified = append(notified, e.DSN) }))
		require.NoError(t, r.Replay(t.Context()))
		require.Equal(t, []uint64{1, 2, 3, 4}, handled)
		require.Equal(t, []uint64{1, 3, 4}, notified)
		for _, e := range takeReplayEntries(t, tracked, 4) {
			checkReplayEntry(t, e, nil)
		}
	})

	t.Run("apply_panic", testReplayApplyPanic34293)
	t.Run("public_write_admission", testReplayWriteAdmission34293)
	t.Run("public_read_retry", testReplayReadRetry34293)
	t.Run("public_attempt_deadline", testReplayAttemptDeadline34293)
}

func testReplayApplyPanic34293(t *testing.T) {
	for _, callback := range []string{"handle", "onApplied"} {
		t.Run(callback, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				panicValue := errors.New(callback)
				entered, release := make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				panicAfterQueueFills := func() {
					close(entered)
					<-release
					panic(panicValue)
				}

				backend := &replayTestBackend{records: []logservice.LogRecord{
					encodeReplayRecord(t, 1, 23, 0),
				}}
				var handled []uint64
				var published bool
				r, tracked := trackReplay(backend, func(e *entry.Entry) driver.ReplayEntryState {
					handled = append(handled, e.DSN)
					if callback == "handle" {
						panicAfterQueueFills()
					}
					return driver.RE_Nomal
				}, WithReplayerOnApplied(func(*entry.Entry) {
					panicAfterQueueFills()
				}), WithReplayerOnReplayDone(func(error, DSNStats) { published = true }))

				result := make(chan any, 1)
				go func() {
					defer func() { result <- recover() }()
					_ = r.Replay(t.Context())
				}()
				<-entered
				synctest.Wait()
				// One active entry plus 20 queued entries leaves DSN 22
				// blocked in the producer's send.
				entries := takeReplayEntries(t, tracked, 22)
				require.False(t, entries[21].isFreed())
				unblock()
				require.True(t, <-result == panicValue, "Replay must re-panic with the original value")
				require.NoError(t, t.Context().Err())
				require.False(t, published)
				require.Equal(t, []uint64{1}, handled)
				require.Empty(t, tracked, "cancellation must stop decoding after the blocked send")
				panicErr := entries[0].base.err
				require.ErrorContains(t, panicErr, "WAL replay panicked: "+callback)
				for _, e := range entries {
					checkReplayEntry(t, e, panicErr)
				}
			})
		})
	}
}

func testReplayWriteAdmission34293(t *testing.T) {
	for _, name := range []string{"canceled", "producer_panic", "apply_panic", "apply_nil_panic", "success"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := errors.New("cancel write-mode replay")
			panicValue := errors.New("panic during write-mode apply")
			if name == "apply_nil_panic" {
				panicValue = nil
			}
			record := encodeReplayRecord(t, 1, 2, 0)
			if name == "producer_panic" {
				footer := LogEntry(record.Payload()).GetFooter()
				badLength := uint32(1)
				copy(footer[OneEntryFooterSize+4:], types.EncodeUint32(&badLength))
			}
			backend := NewMockBackend()
			record.Lsn = 1
			backend.store = []logservice.LogRecord{record}
			backend.nextPSN = 2
			client := &replayReadClient{mockBackendClient: newMockBackendClient(backend)}
			d := openReplayTestDriver(t, client)
			var waitC <-chan struct{}
			client.read = func(ctx context.Context, psn, maxSize uint64) ([]logservice.LogRecord, uint64, error) {
				if waitC == nil {
					waitC = d.ReplayWaitC()
				}
				return client.mockBackendClient.Read(ctx, psn, maxSize)
			}
			replay := func() error {
				return d.Replay(ctx, func(e *entry.Entry) driver.ReplayEntryState {
					if e.DSN == 1 {
						switch name {
						case "canceled":
							cancel(cause)
						case "apply_panic", "apply_nil_panic":
							panic(panicValue)
						}
					}
					return driver.RE_Nomal
				}, replayForWrite, nil)
			}

			switch name {
			case "canceled":
				require.True(t, replay() == cause)
				require.True(t, d.GetReplayState().Err() == cause)
			case "producer_panic":
				require.Panics(t, func() { _ = replay() })
				require.ErrorContains(t, d.GetReplayState().Err(), "WAL replay panicked")
			case "apply_panic":
				require.PanicsWithValue(t, panicValue, func() { _ = replay() })
				require.ErrorContains(t, d.GetReplayState().Err(), panicValue.Error())
			case "apply_nil_panic":
				// A recovered panic(nil) has a nil value with GODEBUG=panicnil=1.
				returned := false
				func() {
					defer func() { _ = recover() }()
					_ = replay()
					returned = true
				}()
				require.False(t, returned, "Replay returned after panic(nil)")
				require.ErrorContains(t, d.GetReplayState().Err(), "WAL replay panicked")
			case "success":
				require.NoError(t, replay())
				require.NoError(t, d.GetReplayState().Err())
			}
			select {
			case <-waitC:
			default:
				t.Fatal("ReplayWaitC taken during replay was left open")
			}

			e := entry.MockEntryWithPayload(nil)
			t.Cleanup(func() {
				e.Entry.DoneWithErr(nil)
				e.Entry.Free()
			})
			appendErr := d.Append(e)
			if appendErr == nil {
				require.NoError(t, e.WaitDone())
			} else {
				e.DoneWithErr(nil)
			}
			if name == "success" {
				require.NoError(t, appendErr)
				require.EqualValues(t, 3, e.DSN)
				require.True(t, d.canWrite())
			} else {
				require.ErrorIs(t, appendErr, ErrNeedReplayForWrite)
				require.Zero(t, e.DSN)
				require.False(t, d.canWrite())
			}

			require.NoError(t, d.Truncate(2))
			intent, err := d.GetTruncated()
			require.NoError(t, err)
			require.EqualValues(t, 2, intent)
			// Close drains the async intent before we inspect the backend.
			require.NoError(t, d.Close())
			psn, err := backend.GetTruncatedLsn(t.Context())
			require.NoError(t, err)
			if name == "success" {
				require.EqualValues(t, 1, psn)
			} else {
				require.Zero(t, psn)
			}
		})
	}
}

func testReplayReadRetry34293(t *testing.T) {
	for _, name := range []string{"in_flight", "during_backoff", "independent_error"} {
		t.Run(name, func(t *testing.T) {
			client := &replayReadClient{mockBackendClient: newMockBackendClient(NewMockBackend())}
			d := openReplayTestDriver(t, client)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				cause := errors.New("cancel public replay read")
				backendErr := errors.New("independent backend failure")
				firstRead := make(chan struct{})
				want := cause
				if name == "independent_error" {
					want = backendErr
				}
				calls := 0
				client.read = func(attemptCtx context.Context, psn, _ uint64) ([]logservice.LogRecord, uint64, error) {
					calls++
					if calls == 1 {
						close(firstRead)
					}
					if name == "in_flight" {
						cancel(cause)
						return nil, psn, attemptCtx.Err()
					}
					if name == "independent_error" {
						cancel(cause)
					}
					return nil, psn, backendErr
				}
				start := time.Now()
				done := make(chan error, 1)
				go func() { done <- d.Replay(ctx, nil, replayForWrite, nil) }()
				<-firstRead
				if name == "during_backoff" {
					synctest.Wait()
					require.Empty(t, done, "replay should retry a live transient error")
					cancel(cause)
				}
				require.True(t, <-done == want)
				require.True(t, d.GetReplayState().Err() == want)
				require.Equal(t, 1, calls)
				require.Zero(t, time.Since(start), "canceled read consumed retry backoff time")
			})
		})
	}
}

func testReplayAttemptDeadline34293(t *testing.T) {
	for _, site := range []struct {
		name  string
		cause error
	}{
		{"read", moerr.CauseReadFromLogService},
		{"skip_append", moerr.CauseAppendSkipCmd},
		{"watermark", moerr.CauseGetLogserviceTruncate},
	} {
		for _, tc := range []struct {
			name        string
			callerFirst bool
			sameCause   bool
		}{
			{name: "attempt_first"},
			{name: "attempt_first_same_cause", sameCause: true},
			{name: "caller_first", callerFirst: true},
			{name: "caller_first_same_cause", callerFirst: true, sameCause: true},
		} {
			t.Run(site.name+"/"+tc.name, func(t *testing.T) {
				client := &replayAttemptClient{replayReadClient: replayReadClient{
					mockBackendClient: newMockBackendClient(NewMockBackend()),
				}}
				d := openReplayTestDriver(t, client)
				synctest.Test(t, func(t *testing.T) {
					attemptTimeout := DefaultOneTryTimeout
					if site.name == "watermark" {
						attemptTimeout = d.config.MaxTimeout
					}
					callerTimeout := attemptTimeout + time.Nanosecond
					if tc.callerFirst {
						callerTimeout = attemptTimeout - time.Nanosecond
					}
					callerCause := errors.New("caller deadline")
					if tc.sameCause {
						callerCause = site.cause
					}
					ctx, cancel := context.WithTimeoutCause(t.Context(), callerTimeout, callerCause)
					defer cancel()
					start := time.Now()
					var backendErr, attemptCause error
					var elapsed time.Duration
					calls := 0
					fail := func(attemptCtx context.Context) error {
						calls++
						<-attemptCtx.Done()
						elapsed = time.Since(start)
						attemptCause = context.Cause(attemptCtx)
						backendErr = fmt.Errorf("backend %s: %w", site.name, attemptCtx.Err())
						// Hold the RPC return until both deadlines have fired.
						<-ctx.Done()
						return backendErr
					}
					firstApplied := make(chan struct{})
					handle := func(e *entry.Entry) driver.ReplayEntryState {
						if e.DSN == 1 {
							// Clear the Base's synctest association before replay
							// returns it to the shared pool.
							e.Entry.DoneWithErr(nil)
							_ = e.Entry.WaitDone()
							close(firstApplied)
						}
						return driver.RE_Nomal
					}
					client.read = func(attemptCtx context.Context, psn, _ uint64) ([]logservice.LogRecord, uint64, error) {
						return nil, psn, fail(attemptCtx)
					}
					switch site.name {
					case "skip_append":
						records := []logservice.LogRecord{encodeReplayRecord(t, 1, 1, 1), encodeReplayRecord(t, 3, 1, 1)}
						records[0].Lsn, records[1].Lsn = 1, 2
						client.read = func(_ context.Context, psn, _ uint64) ([]logservice.LogRecord, uint64, error) {
							if psn == 1 {
								return records, 3, nil
							}
							<-firstApplied
							return nil, psn, nil
						}
						client.appendErr = fail
					case "watermark":
						client.watermarkErr = fail
					}
					err := d.Replay(ctx, handle, replayForWrite, &driver.ReplayOption{
						PollTruncateInterval: 2 * DefaultOneTryTimeout,
					})
					require.Equal(t, 1, calls)
					require.Same(t, callerCause, context.Cause(ctx))
					want := backendErr
					if tc.callerFirst {
						want = callerCause
						attemptTimeout = callerTimeout
						require.Same(t, callerCause, attemptCause)
					} else {
						require.ErrorIs(t, attemptCause, site.cause)
						require.EqualError(t, attemptCause, site.cause.Error())
					}
					require.Equal(t, attemptTimeout, elapsed)
					require.Same(t, want, err)
					require.Same(t, want, d.GetReplayState().Err())
					require.Equal(t, callerTimeout, time.Since(start))
				})
			})
		}
	}
}

func replayForWrite() driver.ReplayMode {
	return driver.ReplayMode_ReplayForWrite
}

type replayReadClient struct {
	*mockBackendClient
	read func(context.Context, uint64, uint64) ([]logservice.LogRecord, uint64, error)
}

func (c *replayReadClient) Read(
	ctx context.Context, firstPSN, maxSize uint64,
) ([]logservice.LogRecord, uint64, error) {
	return c.read(ctx, firstPSN, maxSize)
}

type replayAttemptClient struct {
	replayReadClient
	appendErr    func(context.Context) error
	watermarkErr func(context.Context) error
}

func (c *replayAttemptClient) Append(ctx context.Context, _ logservice.LogRecord) (uint64, error) {
	return 0, c.appendErr(ctx)
}

func (c *replayAttemptClient) GetTruncatedLsn(ctx context.Context) (uint64, error) {
	if c.watermarkErr != nil {
		return 0, c.watermarkErr(ctx)
	}
	return c.replayReadClient.GetTruncatedLsn(ctx)
}

func openReplayTestDriver(t *testing.T, client logservice.Client) *LogServiceDriver {
	t.Helper()
	cfg := NewConfig("", WithConfigOptMaxClient(1), WithConfigOptMaxTimeout(time.Second),
		WithConfigOptClientFactory(func(context.Context) (logservice.Client, error) { return client, nil }))
	d := NewLogServiceDriver(&cfg)
	t.Cleanup(func() { require.NoError(t, d.Close()) })
	return d
}

type replayTestBackend struct {
	mockDriver
	records        []logservice.LogRecord
	onEOF          func() error
	onTruncateRead func() error
}

func (b *replayTestBackend) getTruncatedPSNFromBackend(ctx context.Context) (uint64, error) {
	if b.onTruncateRead != nil {
		return 0, b.onTruncateRead()
	}
	return b.mockDriver.getTruncatedPSNFromBackend(ctx)
}

func (b *replayTestBackend) readFromBackend(
	_ context.Context, firstPSN uint64, _ int,
) (uint64, []logservice.LogRecord, error) {
	if firstPSN == 1 {
		return uint64(len(b.records) + 1), b.records, nil
	}
	if b.onEOF != nil {
		return firstPSN, nil, b.onEOF()
	}
	return firstPSN, nil, nil
}

func encodeReplayRecord(t *testing.T, start uint64, count int, safe uint64) logservice.LogRecord {
	t.Helper()
	writer := NewLogEntryWriter()
	writer.SetSafeDSN(safe)
	for i := range count {
		e := entry.MockEntryWithPayload(nil)
		t.Cleanup(func() {
			e.DoneWithErr(nil)
			e.Entry.DoneWithErr(nil)
			_ = e.Entry.WaitDone()
			e.Entry.Free()
		})
		e.DSN = start + uint64(i)
		require.NoError(t, writer.AppendEntry(e))
	}
	encoded, err := writer.Finish()
	require.NoError(t, err)
	record := pb.NewUserLogRecord(0, len(encoded))
	record.Type = pb.UserRecord
	record.SetPayload(encoded)
	return record
}

type replayTrackedBase struct {
	walentry.Entry
	completions int
	frees       int
	err         error
	freed       chan struct{}
}

func (b *replayTrackedBase) DoneWithErr(err error) {
	b.completions++
	b.err = err
	// The tracker records the exact error above. Its underlying Base only
	// needs a completion so Free can clear the synctest association without
	// waiting on a GroupError owned by the caller.
	b.Entry.DoneWithErr(nil)
}

func (b *replayTrackedBase) Free() {
	b.frees++
	if b.frees != 1 {
		return
	}
	// Resetting a live Base WaitGroup is safe in replay once ownership ends.
	// In a synctest bubble, complete and wait before repooling so the runtime
	// also clears the WaitGroup's association with this bubble.
	if b.completions == 0 {
		b.Entry.DoneWithErr(nil)
	}
	_ = b.Entry.WaitDone()
	b.Entry.Free()
	close(b.freed)
}

type replayTrackedEntry struct {
	wrapper *entry.Entry
	base    *replayTrackedBase
}

func (e replayTrackedEntry) isFreed() bool {
	select {
	case <-e.base.freed:
		return true
	default:
		return false
	}
}

func trackReplay(backend *replayTestBackend, handle driver.ApplyHandle, opts ...ReplayOption) (*replayer, <-chan replayTrackedEntry) {
	r := newReplayer(handle, backend, MaxReadBatchSize, opts...)
	tracked := make(chan replayTrackedEntry, 50)
	r.newEntry = func() *entry.Entry {
		e := entry.NewEmptyEntry()
		base := &replayTrackedBase{Entry: e.Entry, freed: make(chan struct{})}
		e.Entry = base
		tracked <- replayTrackedEntry{wrapper: e, base: base}
		return e
	}
	return r, tracked
}

func takeReplayEntries(t *testing.T, tracked <-chan replayTrackedEntry, count int) []replayTrackedEntry {
	t.Helper()
	require.Len(t, tracked, count)
	entries := make([]replayTrackedEntry, count)
	for i := range entries {
		entries[i] = <-tracked
	}
	return entries
}

func checkReplayEntry(t *testing.T, e replayTrackedEntry, want error) {
	t.Helper()
	require.Equal(t, 1, e.base.frees, "DSN %d", e.wrapper.DSN)
	wantWrapper := want
	if group, ok := want.(*walentry.GroupError); ok {
		wantWrapper = group.Unwrap()
	}
	require.ErrorIs(t, e.wrapper.WaitDone(), wantWrapper, "DSN %d", e.wrapper.DSN)
	if want == nil {
		require.Zero(t, e.base.completions, "DSN %d", e.wrapper.DSN)
		return
	}
	require.Equal(t, 1, e.base.completions, "DSN %d", e.wrapper.DSN)
	require.True(t, e.base.err == want, "DSN %d got %v, want %v", e.wrapper.DSN, e.base.err, want)
}
