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

package cdc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	mysql "github.com/matrixorigin/mysql"
	"github.com/stretchr/testify/require"
)

// The server can abort the entire transaction while database/sql still holds
// a usable Tx. Two keys distinguish complete replay from a B-only retry.
type abortedTarget struct {
	sync.Mutex
	active             bool
	pending, committed map[int]bool
	cause              error
	wholeRollback      bool
	failed             bool
	bCalls, commits    int
	commitReply        func() error
	rejectCommit       error
}

func (s *abortedTarget) rows() map[int]bool {
	s.Lock()
	defer s.Unlock()
	return maps.Clone(s.committed)
}

type abortedTargetConnector struct{ state *abortedTarget }

func (c abortedTargetConnector) Connect(context.Context) (driver.Conn, error) {
	return &abortedTargetConn{c.state}, nil
}
func (c abortedTargetConnector) Driver() driver.Driver { return abortedTargetDriver{} }

type abortedTargetDriver struct{}

func (abortedTargetDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type abortedTargetConn struct{ state *abortedTarget }

func (*abortedTargetConn) Prepare(string) (driver.Stmt, error)      { return nil, driver.ErrSkip }
func (*abortedTargetConn) Close() error                             { return nil }
func (*abortedTargetConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (c *abortedTargetConn) Begin() (driver.Tx, error) {
	s := c.state
	s.Lock()
	defer s.Unlock()
	s.active = true
	s.pending = maps.Clone(s.committed)
	return abortedTargetTx{s}, nil
}
func (c *abortedTargetConn) ExecContext(_ context.Context, _ string, args []driver.NamedValue) (driver.Result, error) {
	s := c.state
	s.Lock()
	defer s.Unlock()
	q := string(args[0].Value.([]byte))
	if strings.Contains(q, "VALUES (2)") {
		s.bCalls++
		if !s.failed {
			s.failed = true
			if s.wholeRollback {
				s.active = false
				s.pending = nil
			}
			return nil, s.cause
		}
	}
	rows := s.committed
	if s.active {
		rows = s.pending
	}
	if strings.Contains(q, "DELETE FROM") {
		delete(rows, 1)
	} else if strings.Contains(q, "VALUES (2)") {
		rows[2] = true
	} else {
		rows[1] = true
	}
	return driver.RowsAffected(1), nil
}

type abortedTargetTx struct{ state *abortedTarget }

func (x abortedTargetTx) Commit() error {
	s := x.state
	s.Lock()
	defer s.Unlock()
	s.commits++
	if err := s.rejectCommit; err != nil {
		s.active, s.pending, s.rejectCommit = false, nil, nil
		return err
	}
	if s.active {
		s.committed = s.pending
	}
	s.active = false
	s.pending = nil
	if s.commitReply != nil {
		return s.commitReply()
	}
	return nil
}
func (x abortedTargetTx) Rollback() error {
	s := x.state
	s.Lock()
	defer s.Unlock()
	s.active = false
	s.pending = nil
	return nil
}

func TestMysqlSinkerCommitReplyDuringPause(t *testing.T) {
	for _, tc := range []struct {
		name string
		from types.TS
		err  error
	}{
		{"confirmed", types.BuildTS(10, 0), nil},
		{"lost_reply", types.BuildTS(10, 0), moerr.NewInternalErrorNoCtx("commit reply lost")},
		{"snapshot_canceled_reply", types.TS{}, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			committed, reply := make(chan struct{}), make(chan struct{})
			state := &abortedTarget{committed: map[int]bool{}, commitReply: func() error {
				close(committed)
				select {
				case <-reply:
					return tc.err
				case <-ctx.Done():
					return ctx.Err()
				}
			}}
			ar := NewCdcActiveRoutine()
			sink := NewMysqlSinker2(&Executor{conn: sql.OpenDB(abortedTargetConnector{state})},
				1, "task", &DbTableInfo{SourceDbName: "src", SourceTblName: "t"}, nil, nil, ar)
			go sink.Run(ctx, ar)
			defer sink.Close()
			updater := newMockWatermarkUpdater()
			tm := NewTransactionManager(sink, updater, &WatermarkKey{AccountId: 1, TaskId: "task", DBName: "src", TableName: "t"})
			from, to := tc.from, types.BuildTS(20, 0)
			_, err := updater.GetOrAddCommitted(ctx, tm.watermarkKey, &from)
			require.NoError(t, err)
			require.NoError(t, tm.BeginTransaction(ctx, from, to))
			result := make(chan error, 1)
			go func() { result <- tm.CommitTransaction(ctx) }()
			select {
			case <-committed:
			case <-ctx.Done():
				t.Fatal("COMMIT did not reach the driver")
			}
			// The target committed, but the consumer is still inside CommitTx.
			ar.ClosePause()
			go sink.Close()
			<-sink.closeCh
			close(reply)
			commitErr := <-result
			require.ErrorIs(t, commitErr, tc.err)
			require.Equal(t, 1, state.commits)
			got, err := updater.GetFromCache(ctx, tm.watermarkKey)
			require.NoError(t, err)
			if tc.err == nil {
				require.Equal(t, to, got)
			} else {
				require.Equal(t, from, got, "an ambiguous commit must be replayable")
			}
		})
	}
}

func TestMysqlSinkerTransactionErrorReplaysWholeRange(t *testing.T) {
	for _, backend := range []string{"production", "upstream", "native"} {
		for _, fault := range []struct {
			name  string
			code  uint16
			whole bool
		}{
			{"MO deadlock", moerr.ErrDeadLockDetected, true},
			{"MySQL deadlock", 1213, true},
			{"statement timeout", 1205, false},
			{"transaction timeout", 1205, true},
		} {
			if backend == "native" && fault.code != moerr.ErrDeadLockDetected {
				continue
			}
			for _, mode := range []string{"snapshot", "incremental"} {
				t.Run(backend+"/"+fault.name+"/"+mode, func(t *testing.T) {
					var cause error = &mysql.MySQLError{Number: fault.code, Message: "controlled failure"}
					if backend == "upstream" {
						cause = &gomysql.MySQLError{Number: fault.code, Message: "controlled failure"}
					} else if backend == "native" {
						cause = moerr.NewDeadLockDetectedNoCtx()
					}
					state := &abortedTarget{committed: map[int]bool{}, cause: cause, wholeRollback: fault.whole}
					if mode == "incremental" {
						state.committed[1] = true
					}
					db := sql.OpenDB(abortedTargetConnector{state})
					t.Cleanup(func() { require.NoError(t, db.Close()) })
					executor := &Executor{conn: db, retryTimes: 1, retryDuration: time.Minute}
					executor.initRetryPolicy()
					executor.retryPolicy.Backoff = nil
					def := &plan.TableDef{
						Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}},
						Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
					}
					builder, err := NewCDCStatementBuilder("sink", "t", def, 1024, false)
					require.NoError(t, err)
					ar := NewCdcActiveRoutine()
					sinker := NewMysqlSinker2(executor, 1, "task", &DbTableInfo{SourceDbName: "src", SourceTblName: "t"}, nil, builder, ar)
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					t.Cleanup(cancel)
					mp, err := mpool.NewMPool(t.Name(), 0, mpool.NoFixed)
					require.NoError(t, err)
					t.Cleanup(func() { mpool.DeleteMPool(mp) })
					done := make(chan struct{})
					go func() { defer close(done); sinker.Run(ctx, ar) }()
					t.Cleanup(func() { sinker.Close(); cancel(); <-done })
					updater := newMockWatermarkUpdater()
					tm := NewTransactionManager(sinker, updater, &WatermarkKey{AccountId: 1, TaskId: "task", DBName: "src", TableName: "t"})
					from, to := types.BuildTS(10, 0), types.BuildTS(20, 0)
					updater.watermarks[updater.keyString(tm.watermarkKey)] = from
					send := func() {
						if mode == "snapshot" {
							for _, id := range []int32{1, 2} {
								sinker.sendCommand(NewInsertBatchCommand(buildBatch(t, mp, []int32{id}, to), mp, from, to))
							}
						} else {
							insert, deleteBatch := NewAtomicBatch(mp), NewAtomicBatch(mp)
							packer := types.NewPacker()
							defer packer.Close()
							insert.Append(packer, buildBatch(t, mp, []int32{2}, to), 1, 0)
							deleteBatch.Append(packer, buildBatch(t, mp, []int32{1}, to), 1, 0)
							sinker.sendCommand(NewInsertDeleteBatchCommand(insert, deleteBatch, from, to))
						}
						sinker.SendDummy()
					}
					require.NoError(t, tm.BeginTransaction(ctx, from, to))
					send()
					require.ErrorIs(t, sinker.Error(), cause)
					require.True(t, (&TableChangeStream{}).determineRetryable(sinker.Error()))
					require.ErrorIs(t, tm.CommitTransaction(ctx), cause)
					state.Lock()
					bCalls, commits := state.bCalls, state.commits
					state.Unlock()
					require.Equal(t, 1, bCalls)
					require.Zero(t, commits, "failed transaction must not COMMIT")
					require.False(t, updater.updateCalled)
					require.Equal(t, from, updater.watermarks[updater.keyString(tm.watermarkKey)])
					wantBefore := map[int]bool{}
					if mode == "incremental" {
						wantBefore[1] = true
					}
					require.Equal(t, wantBefore, state.rows())
					require.NoError(t, tm.EnsureCleanup(ctx))
					require.NoError(t, tm.BeginTransaction(ctx, from, to))
					send()
					require.NoError(t, tm.CommitTransaction(ctx))
					want := map[int]bool{2: true}
					if mode == "snapshot" {
						want[1] = true
					}
					require.Equal(t, want, state.rows())
					require.True(t, updater.updateCalled)
					require.Equal(t, to, updater.watermarks[updater.keyString(tm.watermarkKey)])
				})
			}
		}
	}
}

type consumingStreamSinker struct{ *tableStreamRecordingSinker }

func (*consumingStreamSinker) Sink(_ context.Context, data *DecoderOutput) {
	data.Close() // Ownership can be consumed before Sink returns.
}

func TestTableChangeStreamCountsRowsBeforeSinkOwnershipTransfer(t *testing.T) {
	updater := newWatermarkUpdaterStub()
	h := newTableStreamHarness(t, withHarnessWatermarkUpdater(updater, func() {}), withHarnessFrequency(time.Hour))
	ctx, cancel := context.WithTimeout(h.Context(), 5*time.Second)
	t.Cleanup(cancel)
	h.ctx = ctx
	sinker := &consumingStreamSinker{h.Sinker()}
	h.stream.sinker = sinker
	h.stream.txnManager.sinker = sinker
	h.stream.dataProcessor.sinker = sinker
	updater.withUpdateError(func(int) error {
		h.Cancel()
		return nil
	})
	h.SetCollectFactory(func(_, end types.TS) (engine.ChangesHandle, error) {
		return newImmediateChangesHandle([]changeBatch{{
			insert: createTestBatch(t, h.MP(), end, []int32{1, 2}), hint: engine.ChangesHandle_Snapshot,
		}}), nil
	})
	h.RunStream(h.NewActiveRoutine())
	require.EqualValues(t, 2, h.stream.progressTracker.totalRowsProcessed.Load())
	require.EqualValues(t, 1, updater.updateCalls.Load())
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Zero(t, h.MP().CurrNB())
}

func TestTableChangeStreamDeadlockAutomaticallyReplaysRange(t *testing.T) {
	t.Run("replay", func(t *testing.T) { testDeadlockReplay(t, false) })
	t.Run("empty_snapshot", func(t *testing.T) { testDeadlockReplay(t, true) })
}

func newReplayStream(t *testing.T, state *abortedTarget, from types.TS) (*tableStreamHarness, *watermarkUpdaterStub, *ActiveRoutine) {
	t.Helper()
	db := sql.OpenDB(abortedTargetConnector{state})
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	updater := newWatermarkUpdaterStub()
	updater.setSkipRemove(true)
	h := newTableStreamHarness(t, withHarnessWatermarkUpdater(updater, func() {}), withHarnessFrequency(time.Hour))
	ctx, cancel := context.WithTimeout(h.Context(), 5*time.Second)
	t.Cleanup(cancel)
	h.ctx = ctx
	h.stream.dataProcessor.initSnapshotSplitTxn = false
	updater.watermarks[updater.keyString(h.stream.watermarkKey)] = from
	executor := &Executor{conn: db, retryTimes: 1, retryDuration: time.Minute}
	executor.initRetryPolicy()
	executor.retryPolicy.Backoff = nil
	def := &plan.TableDef{
		Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
	}
	builder, err := NewCDCStatementBuilder("dst", "t", def, 1024, false)
	require.NoError(t, err)
	ar := h.NewActiveRoutine()
	// Sink reads the retained checkpoint before enqueueing; the stream's
	// notifying updater owns advancement and stops the test after commit.
	sinkWatermark := &CDCWatermarkUpdater{cacheCommitted: map[WatermarkKey]types.TS{*h.stream.watermarkKey: from}}
	sinker := NewMysqlSinker2(executor, 1, "task1", h.stream.tableInfo, sinkWatermark, builder, ar)
	h.stream.sinker = sinker
	h.stream.txnManager.sinker = sinker
	h.stream.dataProcessor.sinker = sinker
	done := make(chan struct{})
	go func() { defer close(done); sinker.Run(h.Context(), ar) }()
	t.Cleanup(func() { sinker.Close(); h.Cancel(); <-done })
	updater.withUpdateError(func(int) error {
		h.Cancel() // Commit is the observable completion condition, not a sleep.
		return nil
	})
	return h, updater, ar
}

func TestInitialSnapshotLostCommitReply(t *testing.T) {
	state := &abortedTarget{committed: map[int]bool{}}
	state.commitReply = func() error {
		if state.commits == 1 {
			return mysql.ErrInvalidConn
		}
		return nil
	}
	h, updater, ar := newReplayStream(t, state, types.TS{})
	reads := 0
	h.SetGetSnapshotTS(func(client.TxnOperator) timestamp.Timestamp {
		return timestamp.Timestamp{PhysicalTime: 100 + int64(reads)}
	})
	h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
		require.True(t, start.IsEmpty())
		require.Equal(t, types.BuildTS(100, 0), end, "a lost reply must replay the same snapshot")
		reads++
		return newImmediateChangesHandle([]changeBatch{
			{insert: createTestBatch(t, h.MP(), end, []int32{1}), hint: engine.ChangesHandle_Snapshot},
		}), nil
	})
	require.NoError(t, h.RunStream(ar))
	require.Equal(t, map[int]bool{1: true}, state.rows())
	require.Equal(t, 2, state.commits)
	require.Equal(t, 2, reads)
	require.EqualValues(t, 1, updater.updateCalls.Load())
	got, err := updater.GetFromCache(t.Context(), h.stream.watermarkKey)
	require.NoError(t, err)
	require.Equal(t, types.BuildTS(100, 0), got)
	require.Zero(t, h.MP().CurrNB())
}

func TestTakeoverReplaysInitialSnapshotThenDelete(t *testing.T) {
	for _, mode := range []struct {
		name  string
		split bool
	}{{"atomic", false}, {"split", true}} {
		t.Run(mode.name, func(t *testing.T) {
			// The old owner wrote key 1 at T=100 and died before checkpointing.
			// A fresh snapshot at 200 would be empty and leave that key behind.
			state := &abortedTarget{committed: map[int]bool{1: true}}
			h, updater, ar := newReplayStream(t, state, types.TS{})
			h.stream.dataProcessor.initSnapshotSplitTxn = mode.split
			h.stream.frequency = time.Millisecond
			pinned, current := types.BuildTS(100, 0), types.BuildTS(200, 0)
			updater.testSnapshotStore.end = pinned
			h.SetGetSnapshotTS(func(client.TxnOperator) timestamp.Timestamp { return current.ToTimestamp() })
			var snapshot types.TS
			h.SetGetRelation(func(_ context.Context, _ engine.Engine, op client.TxnOperator, _ uint64) (string, string, engine.Relation, error) {
				snapshot = types.TimestampToTS(op.SnapshotTS())
				return "", "", nil, nil
			})
			h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
				require.Equal(t, end, snapshot)
				if start.IsEmpty() {
					require.Equal(t, pinned, end)
					return newImmediateChangesHandle([]changeBatch{{
						insert: createTestBatch(t, h.MP(), end, []int32{1}), hint: engine.ChangesHandle_Snapshot,
					}}), nil
				}
				require.Equal(t, pinned, start)
				require.Equal(t, current, end)
				return newImmediateChangesHandle([]changeBatch{{
					delete: createTestBatch(t, h.MP(), end, []int32{1}), hint: engine.ChangesHandle_Tail_done,
				}}), nil
			})
			updater.withUpdateError(func(n int) error {
				if n == 2 {
					h.Cancel()
				}
				return nil
			})
			require.NoError(t, h.RunStream(ar))
			require.Empty(t, state.rows())
			got, err := updater.GetFromCache(t.Context(), h.stream.watermarkKey)
			require.NoError(t, err)
			require.Equal(t, current, got)
			require.Zero(t, h.MP().CurrNB())
		})
	}
}

func TestIncrementalLostCommitReplyReplaysDelete(t *testing.T) {
	state := &abortedTarget{committed: map[int]bool{}}
	state.commitReply = func() error {
		if state.commits == 1 {
			return mysql.ErrInvalidConn
		}
		return nil
	}
	from := types.BuildTS(10, 0)
	h, updater, ar := newReplayStream(t, state, from)
	reads := 0
	h.SetGetSnapshotTS(func(client.TxnOperator) timestamp.Timestamp {
		return timestamp.Timestamp{PhysicalTime: 100 + int64(reads)}
	})
	h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
		require.Equal(t, from, start)
		reads++
		change := changeBatch{hint: engine.ChangesHandle_Tail_done}
		if reads == 1 {
			change.insert = createTestBatch(t, h.MP(), end, []int32{1})
		} else {
			require.Equal(t, map[int]bool{1: true}, state.rows())
			require.Zero(t, updater.updateCalls.Load())
			change.delete = createTestBatch(t, h.MP(), end, []int32{1})
		}
		return newImmediateChangesHandle([]changeBatch{change}), nil
	})
	require.NoError(t, h.RunStream(ar))
	require.Equal(t, 2, state.commits)
	require.Empty(t, state.rows())
	got, err := updater.GetFromCache(t.Context(), h.stream.watermarkKey)
	require.NoError(t, err)
	require.Equal(t, types.BuildTS(101, 0), got)
	require.EqualValues(t, 1, updater.updateCalls.Load())
	require.Zero(t, h.MP().CurrNB())
}

func TestInitialSnapshotCommitRejected(t *testing.T) {
	// A confirmed abort and a lost reply use the same replay boundary.
	state := &abortedTarget{committed: map[int]bool{}, rejectCommit: &mysql.MySQLError{Number: 1213}}
	h, updater, ar := newReplayStream(t, state, types.TS{})
	h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
		require.True(t, start.IsEmpty())
		require.Empty(t, state.rows())
		return newImmediateChangesHandle([]changeBatch{
			{insert: createTestBatch(t, h.MP(), end, []int32{1}), hint: engine.ChangesHandle_Snapshot},
		}), nil
	})
	require.NoError(t, h.RunStream(ar))
	require.Equal(t, 2, state.commits)
	require.Equal(t, map[int]bool{1: true}, state.rows())
	require.EqualValues(t, 1, updater.updateCalls.Load())
	require.Zero(t, h.MP().CurrNB())
}

func testDeadlockReplay(t *testing.T, emptyRetry bool) {
	state := &abortedTarget{
		committed: map[int]bool{}, wholeRollback: true,
		cause: &mysql.MySQLError{Number: 20701, Message: "deadlock detected"},
	}
	from := types.BuildTS(10, 0)
	if emptyRetry {
		from = types.TS{}
	}
	h, updater, ar := newReplayStream(t, state, from)
	collections := 0
	if emptyRetry {
		h.SetGetSnapshotTS(func(client.TxnOperator) timestamp.Timestamp {
			return timestamp.Timestamp{PhysicalTime: 100 + int64(collections)}
		})
	}
	h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
		require.Equal(t, from, start, "failed range must be collected again from its original watermark")
		require.Empty(t, state.rows(), "no partial target commit before replay")
		collections++
		if emptyRetry && collections > 1 {
			return newImmediateChangesHandle(nil), nil
		}
		return newImmediateChangesHandle([]changeBatch{
			{insert: createTestBatch(t, h.MP(), end, []int32{1}), hint: engine.ChangesHandle_Snapshot},
			{insert: createTestBatch(t, h.MP(), end, []int32{2}), hint: engine.ChangesHandle_Snapshot},
		}), nil
	})
	h.RunStream(ar)
	calls := h.CollectCallsSnapshot()
	require.Len(t, calls, 2, "the running reader must recover without manual restart")
	if emptyRetry {
		require.Empty(t, state.rows())
		require.Zero(t, state.commits, "empty retry must advance by heartbeat, not COMMIT")
	} else {
		require.Equal(t, calls[0], calls[1])
		require.Equal(t, map[int]bool{1: true, 2: true}, state.rows())
		require.EqualValues(t, 4, h.stream.progressTracker.totalRowsProcessed.Load())
	}
	require.EqualValues(t, 1, updater.updateCalls.Load())
	watermark, err := updater.GetFromCache(context.Background(), h.stream.watermarkKey)
	require.NoError(t, err)
	require.Equal(t, calls[1].to, watermark)
}

// Delay the server response until the producer reaches the BEGIN barrier.
type beginTimingSinker struct {
	*mysqlSinker2
	early           bool
	releaseBegin    chan struct{}
	beginPending    bool
	prematureChecks int
}

func (s *beginTimingSinker) SendBegin() {
	s.mysqlSinker2.SendBegin()
	if !s.early {
		s.beginPending = true
	}
}

func (s *beginTimingSinker) SendDummy() {
	if s.beginPending {
		s.beginPending = false
		s.releaseBegin <- struct{}{}
	}
	s.mysqlSinker2.SendDummy()
}

func (s *beginTimingSinker) Error() error {
	err := s.mysqlSinker2.Error()
	if s.beginPending {
		// Let the test finish if the BEGIN barrier is missing.
		s.beginPending = false
		s.prematureChecks++
		s.releaseBegin <- struct{}{}
	}
	return err
}

func TestTableChangeStreamBeginErrorOverMySQL(t *testing.T) {
	for _, mode := range []struct {
		name string
		hint engine.ChangesHandle_Hint
	}{
		{"snapshot", engine.ChangesHandle_Snapshot},
		{"incremental", engine.ChangesHandle_Tail_done},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Run("early", func(t *testing.T) { testTableChangeStreamBeginErrorOverMySQL(t, mode.hint, true) })
			t.Run("late", func(t *testing.T) { testTableChangeStreamBeginErrorOverMySQL(t, mode.hint, false) })
		})
	}
}

func testTableChangeStreamBeginErrorOverMySQL(t *testing.T, hint engine.ChangesHandle_Hint, early bool) {
	t.Helper()
	const busy = moerr.ErrAllCNServersBusy
	for _, tc := range []struct {
		name      string
		beginCode uint16
		failures  int
		begins    int
		commits   bool
	}{
		{name: "normal", begins: 1, commits: true},
		{name: "busy then recovers", beginCode: busy, failures: 1, begins: 2, commits: true},
		{name: "busy exhausts budget", beginCode: busy, failures: 3, begins: 3},
		{name: "permission denied", beginCode: 1045, failures: 1, begins: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updater := newWatermarkUpdaterStub()
			updater.setSkipRemove(true)
			h := newTableStreamHarness(t, withHarnessWatermarkUpdater(updater, func() {}), withHarnessFrequency(time.Hour))
			ctx, cancel := context.WithTimeout(h.Context(), 5*time.Second)
			t.Cleanup(cancel)
			h.ctx = ctx
			h.stream.maxRetryCount = 2
			h.stream.retryBackoffBase = time.Millisecond
			key := h.stream.watermarkKey
			from := types.BuildTS(10, 0)
			if hint == engine.ChangesHandle_Snapshot {
				from = types.TS{}
				h.stream.dataProcessor.initSnapshotSplitTxn = false
			}
			updater.watermarks[updater.keyString(key)] = from
			beforeCommit := make(chan types.TS, 1)
			releaseBegin := make(chan struct{}, 1)
			begins := 0
			server := startFakeMySQLServer(t, func(query string) uint16 {
				switch query {
				case "START TRANSACTION":
					if !early {
						select {
						case <-releaseBegin:
						case <-ctx.Done():
							return tc.beginCode
						}
					}
					begins++
					if begins <= tc.failures {
						return tc.beginCode
					}
				case "COMMIT":
					current, _ := updater.GetFromCache(ctx, key)
					select {
					case beforeCommit <- current:
					default:
					}
				}
				return 0
			})
			host, port := server.addr(t)
			cfg, err := makeMysqlConfig("user", "password", host, port, "5s")
			require.NoError(t, err)
			cfg.MaxAllowedPacket = 64 << 20
			db, err := tryConn(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })

			def := &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
			}
			builder, err := NewCDCStatementBuilder("dst", "t", def, 1024, false)
			require.NoError(t, err)
			ar := h.NewActiveRoutine()
			sinkWatermark := &CDCWatermarkUpdater{cacheCommitted: map[WatermarkKey]types.TS{*key: from}}
			sinker := &beginTimingSinker{
				mysqlSinker2: NewMysqlSinker2(&Executor{conn: db}, 1, "task1", h.stream.tableInfo, sinkWatermark, builder, ar),
				early:        early, releaseBegin: releaseBegin,
			}
			h.stream.sinker = sinker
			h.stream.txnManager.sinker = sinker
			h.stream.dataProcessor.sinker = sinker
			done := make(chan struct{})
			go func() { defer close(done); sinker.Run(ctx, ar) }()
			t.Cleanup(func() { sinker.Close(); cancel(); <-done })

			updater.withUpdateError(func(int) error { cancel(); return nil })
			keys := []int32{1, 2}
			var replayErr error
			collections := 0
			h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
				require.Equal(t, from, start, "replay must start at the unadvanced checkpoint")
				collections++
				if collections == 2 {
					// Observe the actual wire error before the replay clears it.
					replayErr = h.stream.lastError
				}
				if collections > 1 && hint == engine.ChangesHandle_Snapshot {
					// A fresh snapshot omits row 1 after an intervening delete.
					keys = []int32{2}
				}
				return newImmediateChangesHandle([]changeBatch{{
					insert: createTestBatch(t, h.MP(), end, keys), hint: hint,
				}}), nil
			})
			streamErr := h.RunStream(ar)
			require.Zero(t, sinker.prematureChecks, "target BEGIN must complete before checking its result")
			calls := h.CollectCallsSnapshot()
			require.Len(t, calls, tc.begins, "collect once per attempt")
			for _, call := range calls {
				require.Equal(t, calls[0], call)
			}
			if tc.commits {
				require.NoError(t, streamErr)
				for _, msg := range updater.errMsgs {
					require.Empty(t, msg, "cleanup must not persist a recovered BEGIN error")
				}
			}
			if tc.beginCode != 0 {
				observed := streamErr
				if tc.commits {
					observed = replayErr
				}
				var wire *mysql.MySQLError
				require.ErrorAs(t, observed, &wire)
				require.Equal(t, tc.beginCode, wire.Number)
			}

			var queries []string
			for len(server.queries) > 0 {
				queries = append(queries, <-server.queries)
			}
			select {
			case serverErr := <-server.errs:
				require.NoError(t, serverErr)
			default:
			}
			current, err := updater.GetFromCache(t.Context(), key)
			require.NoError(t, err)
			if tc.commits {
				require.Len(t, queries, tc.begins+2)
				require.Contains(t, queries[tc.begins], "REPLACE INTO `dst`.`t`")
				values := "VALUES (1),(2);"
				if tc.failures != 0 && hint == engine.ChangesHandle_Snapshot {
					values = "VALUES (2);"
				}
				require.True(t, strings.HasSuffix(queries[tc.begins], values), queries[tc.begins])
				require.Equal(t, "COMMIT", queries[tc.begins+1])
				require.Len(t, beforeCommit, 1)
				require.Equal(t, from, <-beforeCommit)
				require.Equal(t, calls[0].to, current)
				require.EqualValues(t, 1, updater.updateCalls.Load())
			} else {
				require.Len(t, queries, tc.begins)
				require.Equal(t, from, current)
				require.Zero(t, updater.updateCalls.Load())
				requireTableDetectorRejectsStreamError(t, updater)
			}
			for _, query := range queries[:tc.begins] {
				require.Equal(t, "START TRANSACTION", query)
			}
			require.Zero(t, h.MP().CurrNB(), "attempts must release their change batches")
		})
	}
}

func requireTableDetectorRejectsStreamError(t *testing.T, updater *watermarkUpdaterStub) {
	t.Helper()
	require.Len(t, updater.errMsgs, 1)
	meta := BuildErrorMetadata(nil, &ErrorRecord{
		Error:       errors.New(updater.errMsgs[0]),
		IsRetryable: updater.lastErrorContext.IsRetryable,
	})
	// The task detector evaluates the persisted watermark error in this form.
	require.False(t, ShouldRetry(ParseErrorMetadata(FormatErrorMetadata(meta))))
}

type pauseAfterSnapshotBatch struct {
	engine.ChangesHandle
	pause func()
}

func (h *pauseAfterSnapshotBatch) Next(ctx context.Context, mp *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
	ins, del, hint, err := h.ChangesHandle.Next(ctx, mp)
	if ins == nil && err == nil {
		h.pause()
	}
	return ins, del, hint, err
}

// Pause exactly after the processor preflight, before the consumer can
// accept the first batch. The real sink owns and frees the rejected batch.
type pauseAtSnapshotEntry struct {
	*mysqlSinker2
	pause func()
}

func (s *pauseAtSnapshotEntry) Sink(ctx context.Context, data *DecoderOutput) {
	if data.checkpointBat != nil {
		s.pause()
	}
	s.mysqlSinker2.Sink(ctx, data)
}

func TestSplitSnapshotPauseBeforeDelivery(t *testing.T) {
	state := &abortedTarget{committed: map[int]bool{}}
	h, updater, ar := newReplayStream(t, state, types.TS{})
	h.stream.dataProcessor.initSnapshotSplitTxn = true
	sink := h.stream.sinker.(*mysqlSinker2)
	entered := false
	h.stream.dataProcessor.sinker = &pauseAtSnapshotEntry{sink, func() {
		entered = true
		require.NoError(t, sink.Error())
		ar.ClosePause()
		select {
		case <-sink.closeCh:
		case <-h.Context().Done():
			t.Fatal("consumer did not stop on pause")
		}
	}}
	h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
		return newImmediateChangesHandle([]changeBatch{
			{insert: createTestBatch(t, h.MP(), end, []int32{1}), hint: engine.ChangesHandle_Snapshot},
		}), nil
	})
	err := h.RunStream(ar)
	require.True(t, entered)
	require.True(t, err == nil || IsPauseOrCancelError(err.Error()), "%v", err)
	require.Empty(t, state.rows())
	require.True(t, updater.lastErrorContext.IsPauseOrCancel || len(updater.errMsgs) == 0)
	require.Zero(t, updater.updateCalls.Load())
	require.Zero(t, h.MP().CurrNB())
}

func TestInitialSnapshotReservationFailurePrecedesDelivery(t *testing.T) {
	state := &abortedTarget{committed: map[int]bool{}}
	h, updater, ar := newReplayStream(t, state, types.TS{})
	updater.testSnapshotStore.err = moerr.NewInternalError(t.Context(), "reservation failed")
	h.SetCollectFactory(func(types.TS, types.TS) (engine.ChangesHandle, error) {
		t.Fatal("collected a snapshot without a durable boundary")
		return nil, nil
	})
	require.ErrorIs(t, h.RunStream(ar), updater.testSnapshotStore.err)
	require.Empty(t, state.rows())
	require.Zero(t, updater.updateCalls.Load())
}

func TestSplitSnapshotPauseAfterStandaloneCommit(t *testing.T) {
	state := &abortedTarget{committed: map[int]bool{}}
	h, updater, ar := newReplayStream(t, state, types.TS{})
	h.stream.dataProcessor.initSnapshotSplitTxn = true
	h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
		return &pauseAfterSnapshotBatch{
			ChangesHandle: newImmediateChangesHandle([]changeBatch{
				{insert: createTestBatch(t, h.MP(), end, []int32{1}), hint: engine.ChangesHandle_Snapshot},
			}),
			pause: func() {
				h.stream.sinker.SendDummy() // wait for the standalone write before pausing
				require.Equal(t, map[int]bool{1: true}, state.rows())
				ar.ClosePause()
			},
		}, nil
	})
	err := h.RunStream(ar)
	require.True(t, err == nil || IsPauseOrCancelError(err.Error()), "%v", err)
	require.True(t, updater.lastErrorContext.IsPauseOrCancel)
	require.Zero(t, updater.updateCalls.Load())
	require.Zero(t, h.MP().CurrNB())
}

func TestTableChangeStreamSplitSnapshotBusyStopsWithUnadvancedWatermark(t *testing.T) {
	for _, tc := range []struct {
		name       string
		firstBatch bool
	}{
		{name: "first batch rejected", firstBatch: true},
		{name: "later batch rejected after standalone commit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updater := newWatermarkUpdaterStub()
			updater.setSkipRemove(true)
			h := newTableStreamHarness(t, withHarnessWatermarkUpdater(updater, func() {}), withHarnessFrequency(time.Hour))
			ctx, cancel := context.WithTimeout(h.Context(), 5*time.Second)
			t.Cleanup(cancel)
			h.ctx = ctx
			h.stream.maxRetryCount = 1
			h.stream.retryBackoffBase = time.Millisecond
			h.stream.dataProcessor.initSnapshotSplitTxn = true
			key := h.stream.watermarkKey
			updater.watermarks[updater.keyString(key)] = types.TS{}

			// The first snapshot can commit row 1 before row 2 is rejected.
			// A later snapshot would no longer contain the deleted row 1.
			var committed atomic.Bool
			var rejects atomic.Int32
			server := startFakeMySQLServer(t, func(query string) uint16 {
				if strings.HasSuffix(query, "VALUES (1);") && !tc.firstBatch {
					committed.Store(true)
					return 0
				}
				if strings.Contains(query, "REPLACE INTO `dst`.`t`") {
					rejects.Add(1)
					return moerr.ErrAllCNServersBusy
				}
				return 0
			})
			host, port := server.addr(t)
			cfg, err := makeMysqlConfig("user", "password", host, port, "5s")
			require.NoError(t, err)
			cfg.MaxAllowedPacket = 64 << 20
			db, err := tryConn(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })

			def := &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
			}
			builder, err := NewCDCStatementBuilder("dst", "t", def, 1024, false)
			require.NoError(t, err)
			executor := &Executor{conn: db, retryTimes: 2, retryDuration: time.Minute}
			executor.initRetryPolicy()
			executor.retryPolicy.Backoff = nil
			ar := h.NewActiveRoutine()
			sinkWatermark := &CDCWatermarkUpdater{cacheCommitted: map[WatermarkKey]types.TS{*key: {}}}
			sinker := NewMysqlSinker2(executor, 1, "task1", h.stream.tableInfo, sinkWatermark, builder, ar)
			h.stream.sinker = sinker
			h.stream.txnManager.sinker = sinker
			h.stream.dataProcessor.sinker = sinker
			done := make(chan struct{})
			go func() { defer close(done); sinker.Run(ctx, ar) }()
			t.Cleanup(func() { sinker.Close(); cancel(); <-done })

			read := 0
			h.SetCollectFactory(func(_, end types.TS) (engine.ChangesHandle, error) {
				read++
				batches := []changeBatch{{insert: createTestBatch(t, h.MP(), end, []int32{2}), hint: engine.ChangesHandle_Snapshot}}
				if read == 1 {
					batches = append([]changeBatch{{insert: createTestBatch(t, h.MP(), end, []int32{1}), hint: engine.ChangesHandle_Snapshot}}, batches...)
				}
				return newImmediateChangesHandle(batches), nil
			})
			streamErr := h.RunStream(ar)
			requireTableDetectorRejectsStreamError(t, updater)
			var wire *mysql.MySQLError
			require.ErrorAs(t, streamErr, &wire)
			require.EqualValues(t, moerr.ErrAllCNServersBusy, wire.Number)
			require.Equal(t, !tc.firstBatch, committed.Load())
			require.EqualValues(t, 1, rejects.Load(), "the BEGIN policy must not retry a standalone write")
			require.Len(t, h.CollectCallsSnapshot(), 1)
			require.Zero(t, updater.updateCalls.Load())
			current, err := updater.GetFromCache(t.Context(), key)
			require.NoError(t, err)
			require.True(t, current.IsEmpty())
			require.Zero(t, h.MP().CurrNB())
		})
	}
}

func TestExecutorTransactionalFailureAndStandaloneRetry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		retry bool
	}{
		{"success", nil, false},
		{"wire loss", &mysql.MySQLError{Number: 2013}, true},
		{"EOF", io.EOF, true}, {"deadline", context.DeadlineExceeded, true},
		{"syntax", &mysql.MySQLError{Number: 1064}, false},
		{"permission", &mysql.MySQLError{Number: 1045}, false},
		{"cancelled", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			e := &Executor{conn: db, retryTimes: 2, retryDuration: time.Minute}
			e.initRetryPolicy()
			e.retryPolicy.Backoff = nil
			mock.ExpectBegin()
			require.NoError(t, e.BeginTx(t.Context()))
			// Finish before testing cancels t.Context and sql.Tx auto-rolls back.
			defer func() {
				mock.ExpectRollback()
				require.NoError(t, e.RollbackTx(context.Background()))
				require.NoError(t, mock.ExpectationsWereMet())
			}()
			if tc.cause == nil {
				mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 1))
			} else {
				mock.ExpectExec("fakeSql").WillReturnError(tc.cause)
			}
			before := readCounterValue(t, v2.CdcMysqlSinkErrorCounter)
			err = e.ExecSQL(t.Context(), nil, []byte("     INSERT INTO t VALUES (1)"), true)
			if tc.cause == nil {
				require.NoError(t, err)
				require.Equal(t, before, readCounterValue(t, v2.CdcMysqlSinkErrorCounter))
			} else {
				require.ErrorIs(t, err, tc.cause)
				require.Equal(t, before+1, readCounterValue(t, v2.CdcMysqlSinkErrorCounter))
			}
			s := &mysqlSinker2{}
			s.SetError(err)
			require.Equal(t, tc.retry, (&TableChangeStream{}).determineRetryable(s.Error()))
			if tc.retry || errors.Is(tc.cause, context.Canceled) {
				require.ErrorIs(t, s.Error(), tc.cause)
			}
		})
	}
	for _, tc := range []struct {
		name      string
		needRetry bool
		failures  int
	}{
		{"standalone success", true, 0}, {"standalone retries", true, 1},
		{"standalone retries twice", true, 2}, {"single failure", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			e := &Executor{conn: db, retryTimes: 2, retryDuration: time.Minute}
			e.initRetryPolicy()
			e.retryPolicy.Backoff = nil
			cause := &mysql.MySQLError{Number: 1213}
			for range tc.failures {
				mock.ExpectExec("fakeSql").WillReturnError(cause)
			}
			if tc.needRetry || tc.failures == 0 {
				mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 1))
			}
			before := readCounterValue(t, v2.CdcMysqlSinkErrorCounter)
			err = e.ExecSQL(t.Context(), nil, []byte("     SELECT 1"), tc.needRetry)
			if tc.needRetry || tc.failures == 0 {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, cause)
			}
			require.Equal(t, float64(tc.failures), readCounterValue(t, v2.CdcMysqlSinkErrorCounter)-before)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
	for _, control := range []string{"context", "pause", "cancel"} {
		t.Run("stopped/"+control, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			e := &Executor{conn: db}
			mock.ExpectBegin()
			require.NoError(t, e.BeginTx(t.Context()))
			defer func() {
				mock.ExpectRollback()
				require.NoError(t, e.RollbackTx(context.Background()))
				require.NoError(t, mock.ExpectationsWereMet())
			}()
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			ar := NewCdcActiveRoutine()
			switch control {
			case "context":
				cancel()
			case "pause":
				close(ar.Pause)
			case "cancel":
				close(ar.Cancel)
			}
			before := readCounterValue(t, v2.CdcMysqlSinkErrorCounter)
			require.Error(t, e.ExecSQL(ctx, ar, []byte("     SELECT 1"), true))
			require.Equal(t, before, readCounterValue(t, v2.CdcMysqlSinkErrorCounter))
		})
	}
}
