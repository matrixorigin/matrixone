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

package iscp

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type iterationChangesHandle struct {
	next func(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error)
}

func (h *iterationChangesHandle) Next(ctx context.Context, mp *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
	return h.next(ctx, mp)
}

func (h *iterationChangesHandle) Close() error { return nil }

type waitingIterationConsumer struct {
	entered chan struct{}
	once    chan struct{}
}

func newWaitingIterationConsumer() *waitingIterationConsumer {
	return &waitingIterationConsumer{
		entered: make(chan struct{}),
		once:    make(chan struct{}),
	}
}

func (c *waitingIterationConsumer) Consume(ctx context.Context, data DataRetriever) error {
	d := data.Next()
	defer d.Done()
	close(c.entered)
	<-c.once
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
		return errors.New("consumer context was not canceled")
	}
}

type failingIterationConsumer struct {
	err error
}

func (c failingIterationConsumer) Consume(context.Context, DataRetriever) error {
	return c.err
}

type drainingIterationConsumer struct{}

func (c drainingIterationConsumer) Consume(ctx context.Context, data DataRetriever) error {
	for {
		d := data.Next()
		noMoreData := d.noMoreData
		err := d.err
		d.Done()
		if err != nil {
			return err
		}
		if noMoreData {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
}

func testIterationContext(jobNames ...string) *IterationContext {
	if len(jobNames) == 0 {
		jobNames = []string{"job"}
	}
	jobIDs := make([]uint64, len(jobNames))
	lsns := make([]uint64, len(jobNames))
	for i := range jobNames {
		jobIDs[i] = uint64(i + 1)
		lsns[i] = uint64(i + 10)
	}
	return &IterationContext{
		accountID: 1,
		tableID:   2,
		jobNames:  jobNames,
		jobIDs:    jobIDs,
		lsn:       lsns,
	}
}

func runIterationConsumersForTest(
	ctx context.Context,
	iterCtx *IterationContext,
	changes engine.ChangesHandle,
	consumers []Consumer,
	typ int8,
	mp *mpool.MPool,
) <-chan struct{} {
	done, _ := runIterationConsumersWithStatusesForTest(ctx, iterCtx, changes, consumers, typ, mp)
	return done
}

func runIterationConsumersWithStatusesForTest(
	ctx context.Context,
	iterCtx *IterationContext,
	changes engine.ChangesHandle,
	consumers []Consumer,
	typ int8,
	mp *mpool.MPool,
) (<-chan struct{}, []*JobStatus) {
	done := make(chan struct{})
	statuses := make([]*JobStatus, len(consumers))
	for i := range statuses {
		statuses[i] = &JobStatus{}
	}
	packer := types.NewPacker()
	go func() {
		defer close(done)
		defer packer.Close()
		runISCPTaskIterationConsumers(
			ctx,
			nil,
			iterCtx,
			[]iterationSourceChanges{{tableID: iterCtx.tableID, changes: changes}},
			consumers,
			statuses,
			nil,
			typ,
			packer,
			mp,
			1,
			0,
			1,
			0,
			false,
			nil,
		)
	}()
	return done, statuses
}

func TestIterationConsumersStopWaitingOnCancellation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	changes := &iterationChangesHandle{next: func(readCtx context.Context, _ *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
		close(entered)
		<-readCtx.Done()
		return nil, nil, engine.ChangesHandle_Tail_done, readCtx.Err()
	}}
	done, statuses := runIterationConsumersWithStatusesForTest(ctx, testIterationContext(), changes,
		[]Consumer{drainingIterationConsumer{}}, ISCPDataType_Tail, mp)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("tail read did not begin")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("tail read outlived cancellation")
	}
	require.Contains(t, statuses[0].ErrorMsg, context.Canceled.Error())
	require.Zero(t, mp.CurrNB())
}

func TestRunInitSQLWithRuntimeCancelInFlightInitSQL(t *testing.T) {
	exec := newRuntimeTestExecutor()
	iterCtx := testIterationContext("index_idx01")
	key := NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[0], iterCtx.jobIDs[0])
	entered := make(chan struct{})
	done := make(chan error, 1)

	go func() {
		done <- runInitSQLWithRuntime(context.Background(), exec, iterCtx, func(ctx context.Context) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		})
	}()

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("init sql did not start")
	}
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key.AccountID, key.TableID, key.JobName, key.JobID))
	require.True(t, exec.IsJobFenced(key))

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("init sql was not drained")
	}
}

func TestRunInitSQLWithRuntimeSkipsFencedInitSQL(t *testing.T) {
	exec := newRuntimeTestExecutor()
	iterCtx := testIterationContext("index_idx01")
	key := NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[0], iterCtx.jobIDs[0])
	exec.fencedJobs[key] = JobFence{ExpireAt: time.Now().Add(time.Minute)}

	called := false
	err := runInitSQLWithRuntime(context.Background(), exec, iterCtx, func(context.Context) error {
		called = true
		return nil
	})

	require.ErrorIs(t, err, errInitSQLJobFenced)
	require.False(t, called)
}

type iscpTxnForTest struct {
	client.TxnOperator
	commitErr         error
	rollbackErr       error
	committed         bool
	rolledBack        bool
	commitCtx         context.Context
	commitErrAtCall   error
	rollbackCtx       context.Context
	rollbackErrAtCall error
}

func (t *iscpTxnForTest) Commit(ctx context.Context) error {
	t.committed = true
	t.commitCtx = ctx
	t.commitErrAtCall = ctx.Err()
	return t.commitErr
}

func (t *iscpTxnForTest) Rollback(ctx context.Context) error {
	t.rolledBack = true
	t.rollbackCtx = ctx
	t.rollbackErrAtCall = ctx.Err()
	return t.rollbackErr
}

func TestFinishISCPTransaction(t *testing.T) {
	previousReporter := errutil.GetReportErrorFunc()
	var reports atomic.Int32
	errutil.SetErrorReporter(func(context.Context, error, int) { reports.Add(1) })
	t.Cleanup(func() { errutil.SetErrorReporter(previousReporter) })

	commitErr := errors.New("commit failed")
	operationErr := errors.New("operation failed")
	rollbackErr := errors.New("rollback failed")
	for _, tc := range []struct {
		name         string
		operationErr error
		commitErr    error
		rollbackErr  error
		cancelParent bool
		wantCommit   bool
		wantErrors   []error
	}{
		{name: "commit_success", wantCommit: true},
		{name: "commit_failure", commitErr: commitErr, wantCommit: true, wantErrors: []error{commitErr}},
		{name: "canceled_operation", operationErr: context.Canceled, cancelParent: true, wantErrors: []error{context.Canceled}},
		{name: "canceled_success", cancelParent: true, wantErrors: []error{context.Canceled}},
		{name: "rollback_failure", operationErr: operationErr, rollbackErr: rollbackErr, wantErrors: []error{operationErr, rollbackErr}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reports.Store(0)
			parent, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			if tc.cancelParent {
				cancel()
			}
			txn := &iscpTxnForTest{commitErr: tc.commitErr, rollbackErr: tc.rollbackErr}
			err := finishISCPTransaction(parent, txn, tc.operationErr)
			if len(tc.wantErrors) == 0 {
				require.NoError(t, err)
			}
			for _, wantErr := range tc.wantErrors {
				require.ErrorIs(t, err, wantErr)
			}
			require.Equal(t, tc.wantCommit, txn.committed)
			require.Equal(t, !tc.wantCommit, txn.rolledBack)
			cleanupCtx, errAtCall := txn.rollbackCtx, txn.rollbackErrAtCall
			if tc.wantCommit {
				cleanupCtx, errAtCall = txn.commitCtx, txn.commitErrAtCall
			}
			require.NotNil(t, cleanupCtx)
			require.NoError(t, errAtCall)
			require.ErrorIs(t, cleanupCtx.Err(), context.Canceled)
			require.Zero(t, reports.Load())
		})
	}
}

func TestRunInitSQLTransactionCommitsStatementsAndStageTogether(t *testing.T) {
	txn := &iscpTxnForTest{}
	steps := make([]string, 0, 2)

	err := runInitSQLTransaction(
		context.Background(),
		txn,
		func(_ context.Context, got client.TxnOperator) error {
			require.Same(t, txn, got)
			require.False(t, txn.committed)
			steps = append(steps, "statements")
			return nil
		},
		func(_ context.Context, got client.TxnOperator) error {
			require.Same(t, txn, got)
			require.False(t, txn.committed)
			steps = append(steps, "stage")
			return nil
		},
	)

	require.NoError(t, err)
	require.Equal(t, []string{"statements", "stage"}, steps)
	require.True(t, txn.committed)
	require.False(t, txn.rolledBack)
}

func TestRunInitSQLTransactionRollsBackStatementsWhenStageWriteFails(t *testing.T) {
	txn := &iscpTxnForTest{}
	wantErr := errors.New("stage CAS lost")
	statementsRan := false

	err := runInitSQLTransaction(
		context.Background(),
		txn,
		func(context.Context, client.TxnOperator) error {
			statementsRan = true
			return nil
		},
		func(context.Context, client.TxnOperator) error {
			return wantErr
		},
	)

	require.ErrorIs(t, err, wantErr)
	require.True(t, statementsRan)
	require.False(t, txn.committed)
	require.True(t, txn.rolledBack)
}

func TestRunInitSQLTransactionDoesNotWriteStageAfterStatementFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"fatal", errors.New("init statement failed")},
		{"rc_retry", moerr.NewTxnNeedRetryNoCtx()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := &iscpTxnForTest{}
			stageWritten := false
			attempts := 0
			err := runInitSQLTransaction(
				context.Background(),
				txn,
				func(context.Context, client.TxnOperator) error {
					attempts++
					return tc.err
				},
				func(context.Context, client.TxnOperator) error {
					stageWritten = true
					return nil
				},
			)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, 1, attempts, "the caller retries with a new transaction")
			require.False(t, stageWritten)
			require.False(t, txn.committed)
			require.True(t, txn.rolledBack)
		})
	}
}

func TestRunInitSQLTransactionRollsBackCancellationBeforeStageWrite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	txn := &iscpTxnForTest{}
	stageWritten := false

	err := runInitSQLTransaction(
		ctx,
		txn,
		func(context.Context, client.TxnOperator) error {
			cancel()
			return nil
		},
		func(context.Context, client.TxnOperator) error {
			stageWritten = true
			return nil
		},
	)

	require.ErrorIs(t, err, context.Canceled)
	require.False(t, stageWritten)
	require.False(t, txn.committed)
	require.True(t, txn.rolledBack)
	require.NoError(t, txn.rollbackErrAtCall)
}

func TestRunInitSQLTransactionRollsBackBeforePropagatingPanic(t *testing.T) {
	txn := &iscpTxnForTest{}

	require.PanicsWithValue(t, "init panic", func() {
		_ = runInitSQLTransaction(
			context.Background(),
			txn,
			func(context.Context, client.TxnOperator) error {
				panic("init panic")
			},
			nil,
		)
	})
	require.False(t, txn.committed)
	require.True(t, txn.rolledBack)
	require.NoError(t, txn.rollbackErrAtCall)
}

func TestRunISCPTaskIterationConsumersCancelSnapshotInFlightConsumer(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bat := testutil.NewBatchWithVectors(
		[]*vector.Vector{
			testutil.NewVector(1, types.T_int64.ToType(), proc.Mp(), false, []int64{1}),
			testutil.NewVector(1, types.T_TS.ToType(), proc.Mp(), false, []types.TS{types.BuildTS(1, 0)}),
		}, nil)

	sent := false
	changes := &iterationChangesHandle{next: func(ctx context.Context, _ *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
		if !sent {
			sent = true
			return bat, nil, engine.ChangesHandle_Snapshot, nil
		}
		<-ctx.Done()
		return nil, nil, engine.ChangesHandle_Snapshot, ctx.Err()
	}}
	consumer := newWaitingIterationConsumer()
	done := runIterationConsumersForTest(ctx, testIterationContext(), changes, []Consumer{consumer}, ISCPDataType_Snapshot, proc.Mp())

	<-consumer.entered
	close(consumer.once)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("iteration did not cancel in-flight snapshot consumer")
	}
}

func TestRunISCPTaskIterationConsumersCancelTailFinalizationConsumer(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := &iterationChangesHandle{next: func(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
		return nil, nil, engine.ChangesHandle_Tail_done, nil
	}}
	consumer := newWaitingIterationConsumer()
	done := runIterationConsumersForTest(ctx, testIterationContext(), changes, []Consumer{consumer}, ISCPDataType_Tail, proc.Mp())

	<-consumer.entered
	close(consumer.once)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("iteration did not cancel tail finalization consumer")
	}
}

func TestRunISCPTaskIterationConsumersSiblingFailureDoesNotFailHealthyConsumer(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := context.Background()

	changes := &iterationChangesHandle{next: func(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
		return nil, nil, engine.ChangesHandle_Tail_done, nil
	}}
	done, statuses := runIterationConsumersWithStatusesForTest(
		ctx,
		testIterationContext("healthy", "failing"),
		changes,
		[]Consumer{
			drainingIterationConsumer{},
			failingIterationConsumer{err: errors.New("sibling failed")},
		},
		ISCPDataType_Tail,
		proc.Mp(),
	)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("shared iteration did not finish after one sibling failed")
	}
	require.Zero(t, statuses[0].ErrorCode)
	require.Empty(t, statuses[0].ErrorMsg)
	require.NotZero(t, statuses[1].ErrorCode)
	require.Contains(t, statuses[1].ErrorMsg, "sibling failed")
}

type fencedFailingIterationConsumer struct {
	runtime *ISCPTaskExecutor
	key     JobRuntimeKey
}

func (c fencedFailingIterationConsumer) Consume(context.Context, DataRetriever) error {
	// Reproduce the interval after DDL publishes the fence and before it
	// enumerates running handles. This failure can unregister first.
	c.runtime.InstallJobFence(c.key, time.Minute)
	return errors.New("fenced sibling failed")
}

func TestFencedConsumerFailureReleasesSharedReader(t *testing.T) {
	exec := newRuntimeTestExecutor()
	iter := testIterationContext("failing", "healthy")
	key := NewJobRuntimeKey(iter.accountID, iter.tableID, iter.jobNames[0], iter.jobIDs[0])
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	defer func() {
		cancel()
		<-done
	}()

	step := 0
	changes := &iterationChangesHandle{next: func(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
		step++
		if step == 1 {
			return tailGroupBatch(mp, 1, 20), nil, engine.ChangesHandle_Tail_done, nil
		}
		return nil, nil, engine.ChangesHandle_Tail_done, nil
	}}
	healthy := new(recordingTailConsumer)
	statuses := []*JobStatus{{}, {}}
	go func() {
		defer close(done)
		packer := types.NewPacker()
		defer packer.Close()
		runISCPTaskIterationConsumers(ctx, exec, iter,
			[]iterationSourceChanges{{tableID: iter.tableID, changes: changes}},
			[]Consumer{fencedFailingIterationConsumer{runtime: exec, key: key}, healthy},
			statuses, nil, ISCPDataType_Tail, packer, mp, 1, 0, 1, 0, false, nil)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the fenced sibling blocked the shared reader")
	}
	require.True(t, exec.IsJobFenced(key))
	require.Len(t, healthy.groups, 1, "the live peer should receive its batch and complete")
	require.Zero(t, statuses[1].ErrorCode)
	require.Equal(t, "fenced sibling failed", statuses[0].ErrorMsg)
	require.Zero(t, mp.CurrNB())
}
