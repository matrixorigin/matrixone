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

package compile

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type siriusExecutionStub struct {
	run     func(context.Context, *mpool.MPool, *perfcounter.CounterSet, func(*batch.Batch, *perfcounter.CounterSet) error) error
	cleanup func(context.Context, bool) error
}

func (s *siriusExecutionStub) Run(ctx context.Context, mp *mpool.MPool, counters *perfcounter.CounterSet, fill func(*batch.Batch, *perfcounter.CounterSet) error) error {
	return s.run(ctx, mp, counters, fill)
}

func (s *siriusExecutionStub) Cleanup(ctx context.Context) error {
	return s.cleanup(ctx, false)
}

func (s *siriusExecutionStub) CleanupAfterRun(ctx context.Context, err error) error {
	return s.cleanup(ctx, err == nil)
}

func TestSiriusEngineExecutionUsesCompilerCleanup(t *testing.T) {
	for _, name := range []string{"success", "consumer error", "canceled request", "cleanup error", "consumer panic"} {
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			consumerErr := errors.New("consumer failed")
			cleanupErr := errors.New("cleanup failed")
			if name == "canceled request" {
				cancel()
			}
			fills, cleanups := 0, 0
			counters := &perfcounter.CounterSet{}
			input := batch.NewWithSize(0)
			defer input.Clean(proc.Mp())
			input.SetRowCount(1)
			execution := &siriusExecutionStub{
				run: func(runCtx context.Context, mp *mpool.MPool, got *perfcounter.CounterSet, fill func(*batch.Batch, *perfcounter.CounterSet) error) error {
					require.Same(t, proc.Mp(), mp)
					require.Same(t, counters, got)
					if err := runCtx.Err(); err != nil {
						return err
					}
					return fill(input, got)
				},
				cleanup: func(cleanupCtx context.Context, succeeded bool) error {
					cleanups++
					require.NoError(t, cleanupCtx.Err(), "cleanup must survive request cancellation")
					_, bounded := cleanupCtx.Deadline()
					require.True(t, bounded)
					require.Equal(t, name == "success" || name == "cleanup error", succeeded)
					if name == "cleanup error" || name == "consumer error" {
						return cleanupErr
					}
					return nil
				},
			}
			c := &Compile{
				proc: proc, counterSet: counters,
				fill: func(got *batch.Batch, _ *perfcounter.CounterSet) error {
					fills++
					require.Same(t, input, got)
					if name == "consumer error" {
						return consumerErr
					}
					if name == "consumer panic" {
						panic(consumerErr)
					}
					return nil
				},
				siriusRead: newSiriusReadOwner(execution, &SiriusRuntime{CleanupTimeout: time.Second}),
			}
			if name == "consumer panic" {
				require.PanicsWithValue(t, consumerErr, func() { _ = c.runSiriusRead(ctx) })
				require.Equal(t, 1, cleanups)
				require.Equal(t, 1, fills)
				return
			}
			err := c.runSiriusRead(ctx)
			require.Equal(t, 1, cleanups)
			if name == "canceled request" {
				require.Zero(t, fills)
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.Equal(t, 1, fills)
			}
			switch name {
			case "success":
				require.NoError(t, err)
			case "consumer error":
				require.ErrorIs(t, err, consumerErr)
				require.ErrorIs(t, err, cleanupErr)
			case "cleanup error":
				require.ErrorIs(t, err, cleanupErr)
			}
		})
	}
}

// The cleanup budget is owned here; an execution that returns only the generic
// context error on a real expiry must still yield the Sirius cleanup cause.
func TestSiriusReadOwnerCleanupTimeoutReturnsCause(t *testing.T) {
	for _, succeeded := range []bool{true, false} {
		owner := newSiriusReadOwner(&siriusExecutionStub{cleanup: func(ctx context.Context, _ bool) error {
			<-ctx.Done()
			return ctx.Err()
		}}, &SiriusRuntime{CleanupTimeout: 20 * time.Millisecond})
		err := owner.finish(context.Background(), succeeded)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, moerr.CauseSiriusExecutionCleanup)
	}
	cleanupErr := errors.New("cleanup failed")
	owner := newSiriusReadOwner(&siriusExecutionStub{cleanup: func(context.Context, bool) error { return cleanupErr }},
		&SiriusRuntime{CleanupTimeout: time.Second})
	err := owner.finish(context.Background(), true)
	require.Same(t, cleanupErr, err)
}

// A consumer panic owns the return path, so a cleanup that then exhausts its
// budget must still be reported with the Sirius cause, and the panic preserved.
func TestSiriusReadPanicReportsCleanupTimeout(t *testing.T) {
	proc := testutil.NewProcess(t)
	var reported []error
	prev := reportSiriusPanicCleanupError
	reportSiriusPanicCleanupError = func(_ context.Context, _ *Compile, err error) { reported = append(reported, err) }
	defer func() { reportSiriusPanicCleanupError = prev }()

	consumerErr := errors.New("consumer failed")
	input := batch.NewWithSize(0)
	defer input.Clean(proc.Mp())
	input.SetRowCount(1)
	c := &Compile{
		proc: proc, counterSet: &perfcounter.CounterSet{},
		fill: func(*batch.Batch, *perfcounter.CounterSet) error { panic(consumerErr) },
		siriusRead: newSiriusReadOwner(&siriusExecutionStub{
			run: func(_ context.Context, _ *mpool.MPool, counters *perfcounter.CounterSet, fill func(*batch.Batch, *perfcounter.CounterSet) error) error {
				return fill(input, counters)
			},
			cleanup: func(ctx context.Context, succeeded bool) error {
				require.False(t, succeeded)
				<-ctx.Done()
				return ctx.Err()
			},
		}, &SiriusRuntime{CleanupTimeout: 20 * time.Millisecond}),
	}
	require.PanicsWithValue(t, consumerErr, func() { _ = c.runSiriusRead(context.Background()) })
	require.Len(t, reported, 1)
	require.ErrorIs(t, reported[0], context.DeadlineExceeded)
	require.ErrorIs(t, reported[0], moerr.CauseSiriusExecutionCleanup)

	// A clean cleanup after a panic reports nothing.
	reported = nil
	c.siriusRead = newSiriusReadOwner(&siriusExecutionStub{
		run: func(_ context.Context, _ *mpool.MPool, counters *perfcounter.CounterSet, fill func(*batch.Batch, *perfcounter.CounterSet) error) error {
			return fill(input, counters)
		},
		cleanup: func(context.Context, bool) error { return nil },
	}, &SiriusRuntime{CleanupTimeout: time.Second})
	require.PanicsWithValue(t, consumerErr, func() { _ = c.runSiriusRead(context.Background()) })
	require.Empty(t, reported)
}
