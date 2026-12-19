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

package insert

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// mockExtWriter records ExternalWriter lifecycle calls.
type mockExtWriter struct {
	writes     int
	closes     int
	aborts     int
	rows       uint64
	failure    error
	writeBytes int64
	closeBytes int64
}

type cancellationAwareExtWriter struct {
	started chan context.Context
}

func (w *cancellationAwareExtWriter) WriteBatch(ctx context.Context, _ *batch.Batch, _ process.Analyzer) error {
	w.started <- ctx
	<-ctx.Done()
	return ctx.Err()
}

func (w *cancellationAwareExtWriter) Close(context.Context) (uint64, error) { return 0, nil }
func (w *cancellationAwareExtWriter) Abort(context.Context)                 {}

func (m *mockExtWriter) WriteBatch(ctx context.Context, bat *batch.Batch, analyzer process.Analyzer) error {
	m.writes++
	err := process.MeasureFilesystemWaitErr(analyzer, func() error {
		if m.writeBytes > 0 {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Put.Add(1)
				counter.FileService.S3WriteSize.Add(m.writeBytes)
			})
		}
		return m.failure
	})
	if err != nil {
		return err
	}
	m.rows += uint64(bat.RowCount())
	return nil
}

func (m *mockExtWriter) Close(ctx context.Context) (uint64, error) {
	m.closes++
	if m.closeBytes > 0 {
		perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
			counter.FileService.S3.Put.Add(1)
			counter.FileService.S3WriteSize.Add(m.closeBytes)
		})
	}
	return m.rows, m.failure
}

func (m *mockExtWriter) Abort(ctx context.Context) {
	m.aborts++
}

func notNullCol(name string) *plan.ColDef {
	return &plan.ColDef{
		Name:    name,
		Default: &plan.Default{NullAbility: false},
	}
}

func nullableCol(name string) *plan.ColDef {
	return &plan.ColDef{
		Name:    name,
		Default: &plan.Default{NullAbility: true},
	}
}

// TestCheckExternalNotNull covers the NOT NULL matrix: nulls bitmap, const-null
// vectors, the explicit NotNull flag without a Default, and skipped entries.
func TestCheckExternalNotNull(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := mpool.MustNewZero()

	newInsert := func(cols []*plan.ColDef, attrs []string) *Insert {
		ins := NewArgument()
		ins.ToExternal = true
		ins.InsertCtx = &InsertCtx{Attrs: attrs}
		ins.ctr.extCols = cols
		return ins
	}

	intVec := func(v int64, isNull bool) *vector.Vector {
		vec := vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixed[int64](vec, v, isNull, mp))
		return vec
	}

	// non-null value through a NOT NULL column: ok
	ins := newInsert([]*plan.ColDef{notNullCol("a")}, []string{"a"})
	defer ins.Release()
	bat := batch.New([]string{"a"})
	bat.Vecs[0] = intVec(7, false)
	bat.SetRowCount(1)
	defer bat.Clean(mp)
	require.NoError(t, ins.checkExternalNotNull(proc, bat))

	// NULL in the nulls bitmap: rejected
	bat2 := batch.New([]string{"a"})
	bat2.Vecs[0] = intVec(0, true)
	bat2.SetRowCount(1)
	defer bat2.Clean(mp)
	err := ins.checkExternalNotNull(proc, bat2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot be null")

	// const-null vector: rejected (no bitmap entry to find)
	cn := vector.NewConstNull(types.T_int64.ToType(), 3, mp)
	bat3 := batch.New([]string{"a"})
	bat3.Vecs[0] = cn
	bat3.SetRowCount(3)
	defer bat3.Clean(mp)
	require.Error(t, ins.checkExternalNotNull(proc, bat3))

	// the explicit NotNull flag alone (no Default descriptor) is honored
	flagOnly := &plan.ColDef{Name: "a", NotNull: true}
	ins2 := newInsert([]*plan.ColDef{flagOnly}, []string{"a"})
	defer ins2.Release()
	bat4 := batch.New([]string{"a"})
	bat4.Vecs[0] = intVec(0, true)
	bat4.SetRowCount(1)
	defer bat4.Clean(mp)
	require.Error(t, ins2.checkExternalNotNull(proc, bat4))

	// nullable column and nil extCols entries pass NULLs through
	ins3 := newInsert([]*plan.ColDef{nullableCol("a"), nil}, []string{"a", "b"})
	defer ins3.Release()
	bat5 := batch.New([]string{"a", "b"})
	bat5.Vecs[0] = intVec(0, true)
	bat5.Vecs[1] = intVec(0, true)
	bat5.SetRowCount(1)
	defer bat5.Clean(mp)
	require.NoError(t, ins3.checkExternalNotNull(proc, bat5))
}

// TestExternalResetAborts: a writer still alive at Reset/Free means the stream
// did not end cleanly — the file must be aborted, never finalized.
func TestExternalResetAborts(t *testing.T) {
	proc := testutil.NewProc(t)

	ins := NewArgument()
	ins.ToExternal = true
	ins.InsertCtx = &InsertCtx{}
	ins.OpAnalyzer = process.NewAnalyzer(0, false, false, "external-insert")
	ins.ctr.extCounter = new(perfcounter.CounterSet)
	ins.ctr.extCounter.FileService.S3.Put.Add(1)
	ins.ctr.extCounter.FileService.S3WriteSize.Add(9)
	mock := &mockExtWriter{}
	ins.ctr.extWriter = mock

	ins.Reset(proc, true, nil)
	require.Equal(t, 1, mock.aborts)
	require.Equal(t, 0, mock.closes)
	require.Nil(t, ins.ctr.extWriter)
	require.Nil(t, ins.ctr.extCounter)
	delta := ins.OpAnalyzer.GetOpStats().ResourceDelta()
	require.Equal(t, uint64(1), delta.Usage.S3Requests[resource.S3Put])
	require.Equal(t, uint64(9), delta.Usage.S3WriteBytes)
	require.Positive(t, delta.Usage.WaitNS[resource.WaitFilesystem])

	// Free with a live writer aborts too.
	mock2 := &mockExtWriter{}
	ins.ctr.extWriter = mock2
	ins.Free(proc, true, nil)
	require.Equal(t, 1, mock2.aborts)
	require.Equal(t, 0, mock2.closes)

	ins.Release()
}

func TestExternalWriterOwnsAsyncCountersAndWait(t *testing.T) {
	proc := testutil.NewProc(t)
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)

	ins := NewArgument()
	defer ins.Release()
	ins.ToExternal = true
	ins.InsertCtx = &InsertCtx{AddAffectedRows: true}
	ins.OpAnalyzer = process.NewAnalyzer(0, false, false, "external-insert")
	ins.ctr.extCounter = new(perfcounter.CounterSet)
	writer := &mockExtWriter{writeBytes: 10, closeBytes: 5}
	ins.ctr.extWriter = writer
	ins.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat, nil}))

	for range 2 {
		ins.OpAnalyzer.Start()
		_, err := ins.Call(proc)
		ins.OpAnalyzer.Stop()
		require.NoError(t, err)
	}

	delta := ins.OpAnalyzer.GetOpStats().ResourceDelta()
	require.Equal(t, uint64(2), delta.Usage.S3Requests[resource.S3Put])
	require.Equal(t, uint64(15), delta.Usage.S3WriteBytes)
	require.Positive(t, delta.Usage.WaitNS[resource.WaitFilesystem])
	require.Nil(t, ins.ctr.extWriter)
	require.Nil(t, ins.ctr.extCounter)
}

func TestExternalWriterStagedCountersHarvestBeforeFinish(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()
	proc.BuildPipelineContext(t.Context())
	proc.Base.GetContextBase().BuildQueryCtx(proc.Ctx)
	proc.Base.SessionInfo.SqlMode = "STRICT_TRANS_TABLES"
	proc.BeginGroupConcatAttempt()

	ins := NewArgument()
	defer ins.Release()
	ins.ToExternal = true
	ins.InsertCtx = &InsertCtx{AddAffectedRows: true}
	ins.OpAnalyzer = process.NewAnalyzer(0, false, false, "external-insert")
	ins.ctr.extCounter = new(perfcounter.CounterSet)
	ins.ctr.extLifetime = newExternalWriterLifetime(proc)
	ins.ctr.extWriter = &mockExtWriter{writeBytes: 10, closeBytes: 5}
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat, nil})
	ins.AppendChild(child)
	defer child.Free(proc, false, nil)

	for range 2 {
		ins.OpAnalyzer.Start()
		_, err := ins.Call(proc)
		ins.OpAnalyzer.Stop()
		require.NoError(t, err)
	}
	require.NoError(t, proc.GroupConcatAttempt().FinishWrites(proc.QueryContext(), nil))

	delta := ins.OpAnalyzer.GetOpStats().ResourceDelta()
	require.Equal(t, uint64(2), delta.Usage.S3Requests[resource.S3Put])
	require.Equal(t, uint64(15), delta.Usage.S3WriteBytes)
	require.Positive(t, delta.Usage.WaitNS[resource.WaitFilesystem])
}

func TestExternalWriterLifetimePropagatesPipelineCancellation(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()
	proc.Base.GetContextBase().BuildQueryCtx(proc.Ctx)
	worker := proc.NewContextChildProc(0)
	defer worker.Cancel(nil)

	ins := NewArgument()
	defer ins.Release()
	ins.ctr.extCounter = new(perfcounter.CounterSet)
	ins.ctr.extLifetime = newExternalWriterLifetime(worker)
	writer := &cancellationAwareExtWriter{started: make(chan context.Context, 1)}
	ins.ctr.extWriter = writer

	callDone := make(chan error, 1)
	go func() {
		callDone <- writer.WriteBatch(ins.externalWriterContext(worker.Ctx), batch.NewWithSize(0), nil)
	}()
	select {
	case <-writer.started:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not start")
	}

	// A sibling pipeline stop must release the active writer while the query
	// context remains live for the coordinator's teardown.
	worker.Cancel(moerr.NewBackendClosedNoCtx())
	select {
	case err := <-callDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("writer remained blocked after pipeline cancellation")
	}
	require.NoError(t, proc.QueryContext().Err())
	ins.abortExternalWriter(worker)
}

func TestGroupConcatExternalWritePublication(t *testing.T) {
	for _, format := range []string{"csv", "jsonline"} {
		for _, count := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s-%d", format, count), func(t *testing.T) {
				proc := testutil.NewProc(t)
				defer proc.Free()
				proc.BuildPipelineContext(t.Context())
				defer proc.Cancel(nil)
				proc.SetStmtProfile(&process.StmtProfile{})
				proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
				proc.Base.SessionInfo.SqlMode = "STRICT_TRANS_TABLES"
				proc.Base.SessionInfo.Account = "sys"
				proc.Base.SessionInfo.Role = "moadmin"
				dir := t.TempDir()
				proc.GetStageCache().Set("owned", stage.StageDef{Name: "owned", Url: &url.URL{Scheme: stage.FILE_PROTOCOL, Path: dir}})
				for _, cut := range []bool{true, false} {
					proc.BeginGroupConcatAttempt()
					attempt := proc.GroupConcatAttempt()
					require.NotNil(t, attempt)
					for i := range count {
						path := fmt.Sprintf("part-%d.%s", i, format)
						stageGroupConcatFile(t, proc, format, "stage://owned/"+path)
						require.NoFileExists(t, filepath.Join(dir, path))
					}
					// Release a late cut only after all operators have been reset.
					if cut {
						attempt.Report(1, true)
					}
					err := attempt.FinishWrites(proc.QueryContext(), proc.GroupConcatCutError())
					if cut {
						require.EqualError(t, err, "Row 1 was cut by GROUP_CONCAT()")
					} else {
						require.NoError(t, err)
					}
					files, err := os.ReadDir(dir)
					require.NoError(t, err)
					if cut {
						require.Empty(t, files)
						continue
					}
					require.Len(t, files, count)
					for _, file := range files {
						data, err := os.ReadFile(filepath.Join(dir, file.Name()))
						require.NoError(t, err)
						if format == "csv" {
							require.Equal(t, "\"abcd\"\n", string(data))
						} else {
							require.Equal(t, "{\"g\":\"abcd\"}\n", string(data))
						}
					}
				}
			})
		}
	}
}

func stageGroupConcatFile(t *testing.T, proc *process.Process, format, pattern string) {
	t.Helper()
	worker := proc.NewContextChildProc(0)
	defer worker.Cancel(nil)
	ins := NewArgument()
	defer ins.Release()
	ins.ToExternal = true
	ins.InsertCtx = &InsertCtx{Attrs: []string{"g"}, TableDef: &plan.TableDef{}}
	ins.InsertCtx.ExternalConfig.Format = format
	ins.InsertCtx.ExternalConfig.Pattern = pattern
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeVarcharVector([]string{"abcd"}, nil, proc.Mp())
	bat.SetRowCount(1)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	defer child.Free(worker, false, nil)
	ins.AppendChild(child)
	defer ins.Free(worker, false, nil)
	require.NoError(t, ins.Prepare(worker))
	for range 2 {
		ins.OpAnalyzer.Start()
		_, err := ins.Call(worker)
		ins.OpAnalyzer.Stop()
		require.NoError(t, err)
	}
	ins.Reset(worker, false, nil)
}
