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
	"testing"
	"testing/synctest"

	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver/entry"
	walentry "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/entry"
	"github.com/stretchr/testify/require"
)

type observedReplayEntry struct {
	walentry.Entry
	wrapper *entry.Entry
	frees   int
	err     error
	freed   chan struct{}
	onFree  func()
}

func (e *observedReplayEntry) Free() {
	e.frees++
	if e.frees == 1 {
		// The production wrapper's WaitGroup detects a missing or duplicate
		// completion. Waiting here also checks completion happens before Free.
		e.err = e.wrapper.WaitDone()
		if e.onFree != nil {
			e.onFree()
		}
		e.Entry.Free()
		if e.freed != nil {
			close(e.freed)
		}
	}
}

type replayCancelFixture struct {
	backend *mockDriver
	records map[uint64]LogEntry
	entries []observedReplayEntry
	decoded int
}

func newReplayCancelFixture(t *testing.T, ranges ...[2]uint64) *replayCancelFixture {
	t.Helper()
	f := &replayCancelFixture{
		backend: newMockDriver(0, nil, 1),
		records: make(map[uint64]LogEntry),
	}
	var total uint64
	for i, dsns := range ranges {
		psn := uint64(i + 1)
		const safeDSN = 1
		f.backend.recordSpecs = append(f.backend.recordSpecs, [5]uint64{
			uint64(Cmd_Normal), psn, dsns[0], dsns[1], safeDSN,
		})
		f.records[psn] = encodeReplayCancelRecord(t, dsns, safeDSN)
		total += dsns[1] - dsns[0] + 1
	}

	// Acquire the pooled Bases outside synctest. Replay completes the driver
	// wrapper and resets the Base, whose own WaitGroup stays outside the bubble.
	f.entries = make([]observedReplayEntry, total)
	for i := range f.entries {
		e := &f.entries[i]
		e.Entry = walentry.GetBase()
		t.Cleanup(func() {
			if e.frees == 0 {
				e.Entry.Free()
			}
		})
	}
	return f
}

func encodeReplayCancelRecord(t *testing.T, dsns [2]uint64, safeDSN uint64) LogEntry {
	t.Helper()
	w := NewLogEntryWriter()
	w.SetSafeDSN(safeDSN)
	for dsn := dsns[0]; dsn <= dsns[1]; dsn++ {
		e := entry.MockEntryWithPayload(nil)
		defer e.Entry.Free()
		e.DSN = dsn
		e.Entry.GetInfo().(*walentry.Info).GroupLSN = dsn + 100
		require.NoError(t, w.AppendEntry(e))
	}
	record, err := w.Finish()
	require.NoError(t, err)
	return record
}

func (f *replayCancelFixture) newEntry() *entry.Entry {
	e := &f.entries[f.decoded]
	f.decoded++
	e.wrapper = entry.NewEntry(e)
	return e.wrapper
}

func (f *replayCancelFixture) replayer(handle driver.ApplyHandle) *replayer {
	r := newReplayer(handle, f.backend, 1, WithReplayerUnmarshalLogRecord(
		func(record logservice.LogRecord) LogEntry { return f.records[record.Lsn] },
	))
	r.newEntry = f.newEntry
	return r
}

func (f *replayCancelFixture) requireCompletions(t *testing.T, expected ...error) {
	t.Helper()
	require.Equal(t, len(expected), f.decoded, "decoded entries")
	for i, want := range expected {
		require.Equal(t, 1, f.entries[i].frees, "entry %d", i)
		require.ErrorIs(t, f.entries[i].err, want, "entry %d", i)
	}
}

func replayAsync(ctx context.Context, r *replayer) <-chan error {
	done := make(chan error, 1)
	go func() { done <- r.Replay(ctx) }()
	return done
}

type replayReadErrorDriver struct {
	*mockDriver
	fail func() error
}

func (d replayReadErrorDriver) readFromBackend(
	ctx context.Context, firstPSN uint64, maxSize int,
) (uint64, []logservice.LogRecord, error) {
	if firstPSN == 2 {
		return firstPSN, nil, d.fail()
	}
	return d.mockDriver.readFromBackend(ctx, firstPSN, maxSize)
}

func TestReplayCancellation(t *testing.T) {
	cause := errors.New("stop WAL replay")

	for _, size := range []uint64{2, 22, 50} {
		name := fmt.Sprintf("full queue record-%d", size)
		if size == 2 {
			name = "in-flight accounting at EOF"
		}
		t.Run(name, func(t *testing.T) {
			f := newReplayCancelFixture(t, [2]uint64{1, size})
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				started, release := make(chan struct{}), make(chan struct{})
				var handled, applied []uint64
				r := f.replayer(func(e *entry.Entry) driver.ReplayEntryState {
					handled = append(handled, e.DSN)
					if e.DSN == 1 {
						close(started)
						<-release
						if size == 2 {
							cancel(cause)
						}
					}
					return driver.RE_Nomal
				})
				r.onApplied = func(e *entry.Entry) { applied = append(applied, e.DSN) }
				recordScheduled := make(chan struct{})
				r.onScheduled = func(uint64, LogEntry) { close(recordScheduled) }
				const firstBlocked = 22
				if size > 2 {
					f.entries[firstBlocked-1].freed = make(chan struct{})
				}
				done := replayAsync(ctx, r)
				<-started
				synctest.Wait()
				var recordAdmitted, freedBeforeRelease bool
				select {
				case <-recordScheduled:
					recordAdmitted = true
				default:
				}
				if size > 2 {
					// Producer is blocked sending entry 22. Keep the callback
					// blocked until entry 22 is returned by the producer.
					cancel(cause)
					synctest.Wait()
					select {
					case <-f.entries[firstBlocked-1].freed:
						freedBeforeRelease = true
					default:
					}
				}
				close(release)

				require.ErrorIs(t, <-done, cause)
				require.Equal(t, []uint64{1}, handled)
				require.Equal(t, []uint64{1}, applied)
				require.EqualValues(t, 1, r.stats.appliedLSNCount.Load())
				require.EqualValues(t, 1, r.replayedState.firstAppliedDSN)
				require.EqualValues(t, 1, r.replayedState.lastAppliedDSN)
				require.EqualValues(t, 101, r.replayedState.firstAppliedLSN)
				require.EqualValues(t, 101, r.replayedState.lastAppliedLSN)
				if size == 2 {
					require.True(t, recordAdmitted, "producer must reach the EOF wait")
					f.requireCompletions(t, nil, cause)
				} else {
					require.False(t, recordAdmitted, "the record was only partially admitted")
					require.True(t, freedBeforeRelease, "producer must free without applier progress")
					completions := make([]error, firstBlocked)
					for i := 1; i < len(completions); i++ {
						completions[i] = cause
					}
					f.requireCompletions(t, completions...)
				}
			})
		})
	}

	t.Run("gap waiter", func(t *testing.T) {
		f := newReplayCancelFixture(t, [2]uint64{1, 2}, [2]uint64{4, 4})
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			started, release := make(chan struct{}), make(chan struct{})
			var handled []uint64
			r := f.replayer(func(e *entry.Entry) driver.ReplayEntryState {
				handled = append(handled, e.DSN)
				if e.DSN == 1 {
					close(started)
					<-release
				}
				return driver.RE_Internal
			})
			var skipCalls int
			r.appendSkipCmd = func(context.Context, map[uint64]uint64) error {
				skipCalls++
				return nil
			}
			done := replayAsync(ctx, r)
			<-started
			synctest.Wait()
			cancel(cause)
			close(release)

			require.ErrorIs(t, <-done, cause)
			require.Equal(t, uint64(2), r.waterMarks.dsnScheduled)
			require.Equal(t, 1, r.replayedState.pendingRecords.Len())
			require.Zero(t, r.replayedState.checkpointedDSN.Load())
			require.Zero(t, r.stats.appliedLSNCount.Load())
			require.Zero(t, skipCalls)
			require.Equal(t, []uint64{1}, handled)
			f.requireCompletions(t, nil, cause)
		})
	})

	t.Run("before and between decodes", func(t *testing.T) {
		f := newReplayCancelFixture(t, [2]uint64{1, 2})
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		r := f.replayer(func(*entry.Entry) driver.ReplayEntryState {
			t.Error("replay applied an entry after cancellation")
			return driver.RE_Nomal
		})
		r.onUserLogEntry = func(uint64, LogEntry) { cancel(cause) }
		require.ErrorIs(t, r.Replay(ctx), cause)
		f.requireCompletions(t)

		ctx, cancel = context.WithCancelCause(t.Context())
		defer cancel(nil)
		err := f.records[1].forEachEntry(ctx, f.newEntry, func(e *entry.Entry) error {
			cancel(cause)
			finishReplayEntry(e, nil)
			return nil
		})
		require.ErrorIs(t, err, cause)
		f.requireCompletions(t, nil)
	})

	t.Run("last admitted entry", func(t *testing.T) {
		f := newReplayCancelFixture(t, [2]uint64{1, 2})
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			r := f.replayer(nil)
			_, err := r.readNextBatch(ctx)
			require.NoError(t, err)
			queue := make(chan *entry.Entry, 1)
			var scheduled *entry.Entry
			done := make(chan error, 1)
			go func() {
				var err error
				scheduled, err = r.tryScheduleApply(ctx, queue, nil, ReadState_InLoop)
				done <- err
			}()
			synctest.Wait()
			cancel(cause)
			require.ErrorIs(t, <-done, cause)
			require.Same(t, f.entries[0].wrapper, scheduled)
			require.Zero(t, f.entries[0].frees, "admitted entry belongs to the applier")
			require.Equal(t, 1, f.entries[1].frees, "producer must release the unadmitted entry")
			close(queue)
			panicked, panicValue := r.streamApplying(ctx, queue, cancel)
			require.False(t, panicked)
			require.Nil(t, panicValue)
			f.requireCompletions(t, cause, cause)
		})
	})

	t.Run("EOF after last apply", func(t *testing.T) {
		f := newReplayCancelFixture(t, [2]uint64{1, 1})
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		r := f.replayer(mockHandleFactory(1, nil))
		r.onApplied = func(*entry.Entry) { cancel(cause) }
		var published error
		r.onReplayDone = func(err error, _ DSNStats) { published = err }

		require.ErrorIs(t, r.Replay(ctx), cause)
		require.ErrorIs(t, published, cause)
		require.EqualValues(t, 1, r.stats.appliedLSNCount.Load())
		f.requireCompletions(t, nil)
	})

	for _, failure := range []string{"read", "append skip"} {
		t.Run(failure+" error precedes cancellation", func(t *testing.T) {
			ranges := [][2]uint64{{1, 4}}
			if failure == "append skip" {
				ranges = append(ranges, [2]uint64{6, 6})
			}
			f := newReplayCancelFixture(t, ranges...)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				started, release := make(chan struct{}), make(chan struct{})
				var handled, applied []uint64
				r := f.replayer(mockHandleFactory(1, func(e *entry.Entry) {
					handled = append(handled, e.DSN)
					if e.DSN == 2 {
						close(started)
						<-release
					}
				}))
				r.onApplied = func(e *entry.Entry) { applied = append(applied, e.DSN) }
				r.onScheduled = func(uint64, LogEntry) { <-started }
				backendErr := errors.New(failure + " failed")
				failed := make(chan struct{})
				fail := func() error {
					close(failed)
					return backendErr
				}
				if failure == "read" {
					r.driver = replayReadErrorDriver{mockDriver: f.backend, fail: fail}
				} else {
					r.appendSkipCmd = func(context.Context, map[uint64]uint64) error { return fail() }
				}
				var published error
				r.onReplayDone = func(err error, _ DSNStats) { published = err }

				done := replayAsync(ctx, r)
				<-started
				<-failed
				synctest.Wait()
				cancel(cause)
				close(release)

				require.ErrorIs(t, <-done, backendErr)
				require.ErrorIs(t, published, backendErr)
				require.Equal(t, []uint64{1, 2}, handled)
				require.Equal(t, []uint64{1, 2}, applied)
				f.requireCompletions(t, nil, nil, cause, cause)
			})
		})
	}

	t.Run("producer panic on live context", func(t *testing.T) {
		f := newReplayCancelFixture(t, [2]uint64{1, 2})
		synctest.Test(t, func(t *testing.T) {
			var handled []uint64
			r := f.replayer(mockHandleFactory(1, func(e *entry.Entry) {
				handled = append(handled, e.DSN)
			}))
			const panicValue = "panic after admitting record"
			r.onScheduled = func(uint64, LogEntry) { panic(panicValue) }
			var published int
			r.onReplayDone = func(error, DSNStats) { published++ }
			require.PanicsWithValue(t, panicValue, func() { _ = r.Replay(t.Context()) })
			require.Zero(t, published)
			require.Equal(t, []uint64{1, 2}, handled)
			f.requireCompletions(t, nil, nil)
		})
	})

	for _, tc := range []struct {
		name      string
		onApplied bool
		legacyNil bool
	}{
		{name: "handle"},
		{name: "onApplied", onApplied: true},
		{name: "legacy nil handle", legacyNil: true},
	} {
		t.Run(tc.name+" panic with a full queue", func(t *testing.T) {
			var panicValue any = new(int)
			if tc.legacyNil {
				t.Setenv("GODEBUG", "panicnil=1")
				panicValue = nil
			}
			const firstBlocked = 22 // One active entry and 20 buffered entries.
			f := newReplayCancelFixture(t, [2]uint64{1, firstBlocked + 1})
			synctest.Test(t, func(t *testing.T) {
				started, release := make(chan struct{}), make(chan struct{})
				panicOnFirst := func(e *entry.Entry) {
					if e.DSN == 1 {
						close(started)
						<-release
						panic(panicValue)
					}
				}
				var handled, applied []uint64
				r := f.replayer(mockHandleFactory(1, func(e *entry.Entry) {
					handled = append(handled, e.DSN)
					if !tc.onApplied {
						panicOnFirst(e)
					}
				}))
				r.onApplied = func(e *entry.Entry) {
					applied = append(applied, e.DSN)
					panicOnFirst(e)
				}
				var published int
				r.onReplayDone = func(error, DSNStats) { published++ }
				blocked := &f.entries[firstBlocked-1]
				blocked.freed = make(chan struct{})
				// Keep the queue full until the producer releases its unsent
				// entry. This requires cancellation to unblock the send.
				f.entries[0].onFree = func() { <-blocked.freed }

				recovered := make(chan any, 1)
				go func() {
					returned := false
					defer func() {
						if !returned {
							recovered <- recover()
						}
						close(recovered)
					}()
					_ = r.Replay(t.Context())
					returned = true
				}()
				<-started
				synctest.Wait()
				decodedBeforePanic := f.decoded
				close(release)

				value, panicked := <-recovered
				require.True(t, panicked, "Replay returned without panicking")
				if tc.legacyNil {
					require.Nil(t, value)
				} else {
					require.Same(t, panicValue, value)
				}
				require.Equal(t, firstBlocked, decodedBeforePanic)
				require.EqualValues(t, firstBlocked-1, r.stats.scheduleLSNCount)
				require.Equal(t, []uint64{1}, handled)
				if tc.onApplied {
					require.Equal(t, []uint64{1}, applied)
				} else {
					require.Empty(t, applied)
				}
				require.Zero(t, published)
				completions := make([]error, firstBlocked)
				for i := range completions {
					completions[i] = errReplayPanicked
				}
				f.requireCompletions(t, completions...)
			})
		})
	}

	t.Run("write readiness", func(t *testing.T) {
		for _, outcome := range []string{"canceled", "failed", "panicked", "completed"} {
			t.Run(outcome, func(t *testing.T) {
				backend := NewMockBackend()
				ranges := [][2]uint64{{1, 1}}
				if outcome == "failed" {
					ranges = append(ranges, [2]uint64{1, 2})
				}
				for i, dsns := range ranges {
					seed := encodeReplayCancelRecord(t, dsns, 1)
					record := logservice.NewUserLogRecord(0, len(seed))
					record.SetPayload(seed)
					psn, err := backend.Append(t.Context(), record)
					require.NoError(t, err)
					require.EqualValues(t, i+1, psn)
				}
				cfg := NewConfig("", WithConfigOptMaxClient(1),
					WithConfigOptClientFactory(func() (logservice.Client, error) {
						return newMockBackendClient(backend), nil
					}))
				d := NewLogServiceDriver(&cfg)
				defer func() { require.NoError(t, d.Close()) }()
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				var handled []uint64
				var waitC <-chan struct{}
				var concurrentErr error
				panicValue := new(int)
				writeMode := func() driver.ReplayMode { return driver.ReplayMode_ReplayForWrite }
				replay := func() error {
					return d.Replay(ctx, func(e *entry.Entry) driver.ReplayEntryState {
						handled = append(handled, e.DSN)
						waitC = d.ReplayWaitC()
						concurrentErr = d.Replay(ctx, mockHandleFactory(1, nil), writeMode, nil)
						switch outcome {
						case "canceled":
							cancel(cause)
						case "panicked":
							panic(panicValue)
						}
						return driver.RE_Nomal
					}, writeMode, nil)
				}
				switch outcome {
				case "canceled":
					require.ErrorIs(t, replay(), cause)
					require.ErrorIs(t, d.GetReplayState().Err(), cause)
				case "failed":
					err := replay()
					require.ErrorContains(t, err, "overlaps pending dsn range")
					require.ErrorIs(t, d.GetReplayState().Err(), err)
					waitC = d.ReplayWaitC()
				case "panicked":
					require.PanicsWithValue(t, panicValue, func() { _ = replay() })
					require.ErrorIs(t, d.GetReplayState().Err(), errReplayPanicked)
				case "completed":
					require.NoError(t, replay())
					require.NoError(t, d.GetReplayState().Err())
				}
				if outcome == "failed" {
					require.Empty(t, handled)
				} else {
					require.Equal(t, []uint64{1}, handled)
					require.ErrorContains(t, concurrentErr, "concurrent replay")
				}
				select {
				case <-waitC:
				default:
					t.Fatal("replay did not release waiters")
				}

				e := entry.MockEntryWithPayload(nil)
				defer e.Entry.Free()
				err := d.Append(e)
				if err == nil {
					require.NoError(t, e.WaitDone())
				}
				truncateErr := d.Truncate(1)
				var wantTruncated uint64
				if outcome == "completed" {
					require.NoError(t, err)
					require.EqualValues(t, 2, e.DSN)
					require.NoError(t, truncateErr)
					wantTruncated = 1
				} else {
					require.ErrorIs(t, err, ErrNeedReplayForWrite)
					require.Zero(t, d.GetDSN())
					require.ErrorIs(t, truncateErr, ErrNeedReplayForWrite)
				}
				d.truncateQueue.Stop()
				intent, err := d.GetTruncated()
				require.NoError(t, err)
				require.Equal(t, wantTruncated, intent)
				truncated, checkpointed, err := backend.GetWALTruncate(t.Context())
				require.NoError(t, err)
				require.Equal(t, wantTruncated, truncated)
				require.Equal(t, wantTruncated, checkpointed)
			})
		}
	})

	t.Run("decode and handoff unwind", func(t *testing.T) {
		f := newReplayCancelFixture(t, [2]uint64{1, 2})
		require.Panics(t, func() { _ = decodeLogEntry(f.newEntry(), nil) })

		// Replay's sole producer keeps the channel open during scheduling.
		// Force a handoff panic directly to exercise the ownership guard.
		queue := make(chan *entry.Entry)
		close(queue)
		require.Panics(t, func() { _ = sendReplayEntry(t.Context(), queue, f.newEntry()) })
		f.requireCompletions(t, errReplayEntryUnwound, errReplayEntryUnwound)
	})

	t.Run("FIFO", func(t *testing.T) {
		f := newReplayCancelFixture(t, [2]uint64{1, 3}, [2]uint64{4, 4})
		var handled, applied []uint64
		r := f.replayer(func(e *entry.Entry) driver.ReplayEntryState {
			handled = append(handled, e.DSN)
			if e.DSN == 2 {
				return driver.RE_Internal
			}
			return driver.RE_Nomal
		})
		r.onApplied = func(e *entry.Entry) { applied = append(applied, e.DSN) }

		require.NoError(t, r.Replay(t.Context()))
		require.Equal(t, []uint64{1, 2, 3, 4}, handled)
		require.Equal(t, []uint64{1, 3, 4}, applied)
		f.requireCompletions(t, nil, nil, nil, nil)
	})
}
