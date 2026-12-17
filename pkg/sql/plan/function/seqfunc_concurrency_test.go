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

package function

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type blockedSequenceSQL struct {
	mu         sync.Mutex
	last       int64
	called     bool
	reads      int
	writes     int
	selected   chan struct{}
	unblock    chan struct{}
	afterRead  func()
	afterWrite func()
}

func (*blockedSequenceSQL) GetCompilerContext() any                          { return nil }
func (*blockedSequenceSQL) CheckDatabaseWrite(context.Context, string) error { return nil }
func (*blockedSequenceSQL) GetSubscriptionMeta(string) (*plan.SubscriptionMeta, error) {
	return nil, nil
}
func (*blockedSequenceSQL) ExecSql(string) ([][]interface{}, error) {
	return nil, fmt.Errorf("unexpected SQL without context")
}
func (s *blockedSequenceSQL) ExecSqlWithCtx(ctx context.Context, query string) ([][]interface{}, error) {
	s.mu.Lock()
	if strings.HasPrefix(query, "select ") {
		s.reads++
		reads, last, called := s.reads, s.last, s.called
		s.mu.Unlock()
		if reads == 1 {
			close(s.selected)
			select {
			case <-s.unblock:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if s.afterRead != nil {
			s.afterRead()
		}
		if query != "select * from `db`.`seq` for update" {
			return nil, fmt.Errorf("unexpected read %s", query)
		}
		return [][]interface{}{{last, int64(1), int64(100), int64(1), int64(1), false, called}}, nil
	}
	defer s.mu.Unlock()
	s.writes++
	const assignment = "set last_seq_num = "
	if _, value, ok := strings.Cut(query, assignment); ok {
		value, _, called := strings.Cut(value, ", is_called = true")
		last, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, err
		}
		s.last = last
		if called {
			s.called = true
		}
		if s.afterWrite != nil {
			s.afterWrite()
		}
		return nil, nil
	}
	return nil, fmt.Errorf("unexpected SQL: %s", query)
}

func newNextvalProcess(t *testing.T, names ...string) *process.Process {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	proc.InitSeq(nil, "")
	proc.Base.SessionInfo.Database = "db"
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	proc.Base.TxnOperator = txn
	proc.Ctx = context.WithValue(defines.AttachAccountId(context.Background(), 0), defines.EngineKey{}, eng)
	installSequenceExecutor(t, proc)
	eng.EXPECT().Database(gomock.Any(), "db", txn).Return(db, nil).AnyTimes()
	for i, name := range names {
		rel := mock_frontend.NewMockRelation(ctrl)
		db.EXPECT().Relation(gomock.Any(), name, nil).Return(rel, nil).AnyTimes()
		rel.EXPECT().TableDefs(gomock.Any()).Return([]engine.TableDef{
			&engine.PropertiesDef{Properties: []engine.Property{{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemSequenceRel}}},
		}, nil).AnyTimes()
		rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(7 + i)).AnyTimes()
	}
	return proc
}

func TestNextvalBatchesConsecutiveValues(t *testing.T) {
	proc := newNextvalProcess(t, "seq")
	helper := &blockedSequenceSQL{last: 1, selected: make(chan struct{}), unblock: make(chan struct{})}
	close(helper.unblock)
	proc.Base.SessionInfo.SqlHelper = helper

	input, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("seq"), 4, proc.Mp())
	require.NoError(t, err)
	defer input.Free(proc.Mp())
	output := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
	defer output.Free()
	require.NoError(t, output.PreExtendAndReset(4))
	require.NoError(t, Nextval([]*vector.Vector{input}, output, proc, 4, nil))
	for i, want := range []string{"1", "2", "3", "4"} {
		require.Equal(t, want, string(output.GetResultVector().GetBytesAt(i)))
	}
	require.Equal(t, 1, helper.reads)
	require.Equal(t, 1, helper.writes)
	require.True(t, helper.called)
	require.EqualValues(t, 4, helper.last)
	value, ok := proc.Sequence().Value(7)
	require.True(t, ok)
	require.Equal(t, "4", value)
	require.Equal(t, "4", proc.Sequence().LastValue())

	// A completed metadata update is not published when cancellation races
	// the response; the caller's transaction is responsible for rollback.
	ctx, cancel := context.WithCancel(proc.Ctx)
	defer cancel()
	proc.Ctx = ctx
	helper.afterWrite = cancel
	require.NoError(t, output.PreExtendAndReset(4))
	require.ErrorIs(t, Nextval([]*vector.Vector{input}, output, proc, 4, nil), context.Canceled)
	value, ok = proc.Sequence().Value(7)
	require.True(t, ok)
	require.Equal(t, "4", value)
	require.Equal(t, "4", proc.Sequence().LastValue())
}

type twoSequenceSQL struct {
	*blockedSequenceSQL
	other *blockedSequenceSQL
}

func (s twoSequenceSQL) ExecSqlWithCtx(ctx context.Context, query string) ([][]interface{}, error) {
	if strings.Contains(query, "`other`") {
		return s.other.ExecSqlWithCtx(ctx, strings.ReplaceAll(query, "`other`", "`seq`"))
	}
	return s.blockedSequenceSQL.ExecSqlWithCtx(ctx, query)
}

func TestNextvalInterleaved(t *testing.T) {
	proc := newNextvalProcess(t, "seq", "other")
	ready := make(chan struct{})
	close(ready)
	a := &blockedSequenceSQL{last: 1, selected: make(chan struct{}), unblock: ready}
	b := &blockedSequenceSQL{last: 99, selected: make(chan struct{}), unblock: ready}
	proc.Base.SessionInfo.SqlHelper = twoSequenceSQL{a, b}
	input := vector.NewVec(types.T_varchar.ToType())
	defer input.Free(proc.Mp())
	for _, name := range []string{"seq", "other", "", "seq", "other", "seq", ""} {
		require.NoError(t, vector.AppendBytes(input, []byte(name), name == "", proc.Mp()))
	}
	out := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
	defer out.Free()
	run := func() error {
		require.NoError(t, out.PreExtendAndReset(input.Length()))
		return Nextval([]*vector.Vector{input}, out, proc, input.Length(), nil)
	}
	require.NoError(t, run())
	for i, want := range []string{"1", "99", "", "2", "100", "3", ""} {
		require.Equal(t, want == "", out.GetResultVector().GetNulls().Contains(uint64(i)))
		if want != "" {
			require.Equal(t, want, string(out.GetResultVector().GetBytesAt(i)))
		}
	}
	require.Equal(t, []int{1, 1, 1, 1}, []int{a.reads, a.writes, b.reads, b.writes})
	require.Equal(t, "3", proc.Sequence().LastValue())
	require.Equal(t, map[uint64]string{7: "3", 8: "100"}, proc.Sequence().AddedValues())

	// The second sequence is now exhausted. Do not advance the first.
	require.ErrorContains(t, run(), "Reached maximum value of sequence other")
	require.Equal(t, 1, a.writes)
	require.Equal(t, 1, b.writes)
	require.Equal(t, "3", proc.Sequence().LastValue())
	require.Equal(t, map[uint64]string{7: "3", 8: "100"}, proc.Sequence().AddedValues())

	// Cancellation during the second write must not publish the first.
	ctx, cancel := context.WithCancel(proc.Ctx)
	defer cancel()
	proc.Ctx = ctx
	b.last = 90
	b.afterWrite = cancel
	require.ErrorIs(t, run(), context.Canceled)
	require.Equal(t, 2, a.writes)
	require.Equal(t, 2, b.writes)
	require.Equal(t, "3", proc.Sequence().LastValue())
	require.Equal(t, map[uint64]string{7: "3", 8: "100"}, proc.Sequence().AddedValues())
}

type sequenceTestExecutor struct {
	executor.SQLExecutor
	proc *process.Process
}

func installSequenceExecutor(t *testing.T, proc *process.Process) {
	rt := runtime.ServiceRuntime(proc.GetService())
	previous, ok := rt.GetGlobalVariables(runtime.InternalSQLExecutor)
	exec := &sequenceTestExecutor{proc: proc}
	rt.SetGlobalVariables(runtime.InternalSQLExecutor, exec)
	t.Cleanup(func() {
		if ok {
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.InternalSQLExecutor, exec)
		}
	})
}

func (e *sequenceTestExecutor) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	if opts.Txn() != e.proc.GetTxnOperator() || !opts.DisableIncrStatement() {
		return executor.Result{}, fmt.Errorf("sequence SQL must share the caller's statement")
	}
	rows, err := e.proc.GetSessionInfo().SqlHelper.ExecSqlWithCtx(ctx, sql)
	if err != nil || len(rows) == 0 {
		return executor.Result{}, err
	}
	b := batch.NewWithSize(len(rows[0]))
	b.SetRowCount(1)
	for i, x := range rows[0] {
		switch v := x.(type) {
		case int64:
			b.Vecs[i], err = vector.NewConstFixed(types.T_int64.ToType(), v, 1, e.proc.Mp())
		case bool:
			b.Vecs[i], err = vector.NewConstFixed(types.T_bool.ToType(), v, 1, e.proc.Mp())
		}
		if err != nil {
			b.Clean(e.proc.Mp())
			return executor.Result{}, err
		}
	}
	return executor.Result{Mp: e.proc.Mp(), Batches: []*batch.Batch{b}}, nil
}

func TestSequenceMetadataRejectsInvalidRows(t *testing.T) {
	for _, tt := range []struct{ rows, cols int }{{1, 0}, {1, 1}, {2, 7}, {1, 7}} {
		b := batch.NewWithSize(tt.cols)
		b.SetRowCount(tt.rows)
		_, err := sequenceMetadata(context.Background(), executor.Result{Batches: []*batch.Batch{b}})
		require.Error(t, err)
	}
}

func TestSequenceMetadataKeepsTypeFromLockedRow(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)

	b := batch.NewWithSize(7)
	b.SetRowCount(1)
	t.Cleanup(func() { b.Clean(proc.Mp()) })
	values := []any{int16(7), int16(1), int16(99), int16(3), int64(2), true, true}
	for i, value := range values {
		var err error
		switch v := value.(type) {
		case int16:
			b.Vecs[i], err = vector.NewConstFixed(types.T_int16.ToType(), v, 1, proc.Mp())
		case int64:
			b.Vecs[i], err = vector.NewConstFixed(types.T_int64.ToType(), v, 1, proc.Mp())
		case bool:
			b.Vecs[i], err = vector.NewConstFixed(types.T_bool.ToType(), v, 1, proc.Mp())
		}
		require.NoError(t, err)
	}

	metadata, err := sequenceMetadata(context.Background(), executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{b}})
	require.NoError(t, err)
	require.Equal(t, types.T_int16, metadata.ValueType.Oid)
	require.Equal(t, int16(7), metadata.Last)
	require.Equal(t, int16(1), metadata.Min)
	require.Equal(t, int16(99), metadata.Max)
	require.Equal(t, int64(2), metadata.Increment)
	require.True(t, metadata.Cycle)
	require.True(t, metadata.Called)
}

type sequenceAdmissionContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (ctx *sequenceAdmissionContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.entered) })
	return ctx.Context.Done()
}

func awaitSequenceTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("sequence operation did not reach the expected phase")
		var zero T
		return zero
	}
}

func TestNextvalSerializesMetadataAndAllowsCanceledWaiter(t *testing.T) {
	ctrl := gomock.NewController(t)
	parent := testutil.NewProcess(t)
	t.Cleanup(parent.Free)
	parent.InitSeq(nil, "")
	parent.Base.SessionInfo.Database = "db"
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	parent.Base.TxnOperator = txn
	baseCtx, stop := context.WithCancel(context.Background())
	parent.Ctx = context.WithValue(defines.AttachAccountId(baseCtx, 0), defines.EngineKey{}, eng)
	installSequenceExecutor(t, parent)
	eng.EXPECT().Database(gomock.Any(), "db", txn).Return(db, nil).Times(6)
	db.EXPECT().Relation(gomock.Any(), "seq", nil).Return(rel, nil).Times(6)
	rel.EXPECT().TableDefs(gomock.Any()).Return([]engine.TableDef{
		&engine.PropertiesDef{Properties: []engine.Property{{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemSequenceRel}}},
	}, nil).Times(6)
	rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(7)).Times(6)
	helper := &blockedSequenceSQL{last: 1, selected: make(chan struct{}), unblock: make(chan struct{})}
	parent.Base.SessionInfo.SqlHelper = helper
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(helper.unblock) }) }
	var workers sync.WaitGroup
	t.Cleanup(func() {
		stop()
		unblock()
		workers.Wait()
	})

	type result struct {
		value string
		err   error
	}
	call := func(proc *process.Process) result {
		input, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("seq"), 1, proc.Mp())
		if err != nil {
			return result{err: err}
		}
		defer input.Free(proc.Mp())
		output := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
		defer output.Free()
		if err := output.PreExtendAndReset(1); err != nil {
			return result{err: err}
		}
		if err := Nextval([]*vector.Vector{input}, output, proc, 1, nil); err != nil {
			return result{err: err}
		}
		return result{value: string(output.GetResultVector().GetBytesAt(0))}
	}
	start := func(proc *process.Process) <-chan result {
		done := make(chan result, 1)
		workers.Add(1)
		go func() {
			defer workers.Done()
			done <- call(proc)
		}()
		return done
	}

	first := parent.NewNoContextChildProc(0)
	first.Ctx = parent.Ctx
	firstDone := start(first)
	awaitSequenceTest(t, helper.selected)

	waiterCtx, cancel := context.WithCancel(parent.Ctx)
	defer cancel()
	waiter := parent.NewNoContextChildProc(0)
	waiterProbe := &sequenceAdmissionContext{Context: waiterCtx, entered: make(chan struct{})}
	waiter.Ctx = waiterProbe
	waiterDone := start(waiter)
	awaitSequenceTest(t, waiterProbe.entered)
	cancel()
	require.ErrorIs(t, awaitSequenceTest(t, waiterDone).err, context.Canceled)

	second := parent.NewNoContextChildProc(0)
	secondProbe := &sequenceAdmissionContext{Context: parent.Ctx, entered: make(chan struct{})}
	second.Ctx = secondProbe
	secondDone := start(second)
	awaitSequenceTest(t, secondProbe.entered)
	helper.mu.Lock()
	reads := helper.reads
	helper.mu.Unlock()
	require.Equal(t, 1, reads, "a sibling must not read metadata before the first update")
	unblock()
	firstResult := awaitSequenceTest(t, firstDone)
	secondResult := awaitSequenceTest(t, secondDone)
	require.NoError(t, firstResult.err)
	require.NoError(t, secondResult.err)
	require.Equal(t, "1", firstResult.value)
	require.Equal(t, "2", secondResult.value)
	value, ok := parent.Sequence().Value(7)
	require.True(t, ok)
	require.Equal(t, "2", value)
	require.Equal(t, "2", parent.Sequence().LastValue())

	// Canceling the holder must also cancel its in-flight metadata SQL, so a
	// sibling can proceed without waiting for the request's parent context.
	parent.InitSeq(nil, "")
	blocked := &blockedSequenceSQL{last: 1, selected: make(chan struct{}), unblock: make(chan struct{})}
	defer close(blocked.unblock)
	parent.Base.SessionInfo.SqlHelper = blocked
	holderCtx, cancelHolder := context.WithCancel(parent.Ctx)
	defer cancelHolder()
	holder := parent.NewNoContextChildProc(0)
	holder.Ctx = holderCtx
	holderDone := start(holder)
	awaitSequenceTest(t, blocked.selected)
	follower := parent.NewNoContextChildProc(0)
	followerProbe := &sequenceAdmissionContext{Context: parent.Ctx, entered: make(chan struct{})}
	follower.Ctx = followerProbe
	followerDone := start(follower)
	awaitSequenceTest(t, followerProbe.entered)
	cancelHolder()
	require.ErrorIs(t, awaitSequenceTest(t, holderDone).err, context.Canceled)
	followerResult := awaitSequenceTest(t, followerDone)
	require.NoError(t, followerResult.err)
	require.Equal(t, "1", followerResult.value)
	value, ok = parent.Sequence().Value(7)
	require.True(t, ok)
	require.Equal(t, "1", value)
	require.Equal(t, "1", parent.Sequence().LastValue())

	// A SQL helper can complete as cancellation arrives. Do not start the
	// update or publish a value after observing that cancellation.
	parent.InitSeq(nil, "")
	lateCtx, cancelLate := context.WithCancel(parent.Ctx)
	defer cancelLate()
	late := &blockedSequenceSQL{
		last: 1, selected: make(chan struct{}), unblock: make(chan struct{}), afterRead: cancelLate,
	}
	close(late.unblock)
	parent.Base.SessionInfo.SqlHelper = late
	lateProc := parent.NewNoContextChildProc(0)
	lateProc.Ctx = lateCtx
	require.ErrorIs(t, awaitSequenceTest(t, start(lateProc)).err, context.Canceled)
	require.Empty(t, parent.Sequence().AddedValues())
	require.Empty(t, parent.Sequence().LastValue())
	require.False(t, late.called)

	// The same rule applies when cancellation races a successful UPDATE.
	parent.InitSeq(nil, "")
	writeCtx, cancelWrite := context.WithCancel(parent.Ctx)
	defer cancelWrite()
	lateWrite := &blockedSequenceSQL{
		last: 1, called: true, selected: make(chan struct{}), unblock: make(chan struct{}), afterWrite: cancelWrite,
	}
	close(lateWrite.unblock)
	parent.Base.SessionInfo.SqlHelper = lateWrite
	writeProc := parent.NewNoContextChildProc(0)
	writeProc.Ctx = writeCtx
	require.ErrorIs(t, awaitSequenceTest(t, start(writeProc)).err, context.Canceled)
	require.Empty(t, parent.Sequence().AddedValues())
	require.Empty(t, parent.Sequence().LastValue())
}
