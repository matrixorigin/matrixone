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

package external

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestLocalCSVFramerEquivalence(t *testing.T) {
	for _, input := range []string{
		"", "\n\n", "a,b\r\nc,d\r\nlast,end", "\ufeffa,b\n\ufeffc,d\n",
		"a,\"b\nc\"\n\"x,y\",z\n", "a,\"b\"\"c\"\n\\N,NULL\n\"NULL\",\"\\N\"\n",
		"a,b\\\nc\nx,back\\\\slash\n", "\"a\",\"b\"\nlast,\"end\"",
	} {
		t.Run(fmt.Sprintf("%q", input), func(t *testing.T) {
			extern := &tree.ExternParam{ExParamConst: tree.ExParamConst{Format: tree.CSV, Tail: &tree.TailParameter{}}}
			decode := func(p *csvparser.CSVParser) [][]csvparser.Field {
				var rows [][]csvparser.Field
				for {
					r, err := p.Read(nil)
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					for i := range r {
						r[i].Val = strings.Clone(r[i].Val)
					}
					rows = append(rows, r)
				}
				return rows
			}
			serial, err := newCSVLoadParser(extern, strings.NewReader(input))
			require.NoError(t, err)
			want := decode(serial)
			for _, rowLimit := range []int{1, 2, 3} {
				f, err := newLocalCSVFramer(extern, strings.NewReader(input), 3, 1<<20, rowLimit)
				require.NoError(t, err)
				var got [][]csvparser.Field
				var joined []byte
				for {
					raw, offset, n, eof, err := f.next(make([]byte, 0, 1<<20))
					require.NoError(t, err)
					joined = append(joined, raw...)
					p, err := newCSVLoadParser(extern, bytes.NewReader(raw))
					require.NoError(t, err)
					p.SetPreserveBOM(offset != 0)
					rows := decode(p)
					require.Len(t, rows, n)
					got = append(got, rows...)
					if eof {
						break
					}
				}
				require.Equal(t, want, got)
				require.Equal(t, input, string(joined))
			}
		})
	}
}

func localCSVTestParam() *ExternalParam {
	p := decimal256ExternalParam(tree.CSV, "", pbplan.Type{Id: int32(types.T_varchar), Width: 1000})
	p.Extern.ExternType = int32(pbplan.ExternType_LOAD)
	p.Extern.Local = true
	p.maxBatchSize = 64 << 20
	return p
}
func localCSVTestBatch(proc *process.Process) *batch.Batch {
	b := batch.NewWithSize(1)
	b.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	return b
}

// Exercises the exact caller-owned buffer reuse used by External.Call, across
// multiple turns of the ring, including an interior BOM at a batch boundary.
func TestLocalCSVParallelTypedRowsAndReuse(t *testing.T) {
	proc := localCSVTestProcess(t)
	defer proc.Free()
	var input strings.Builder
	var want []string
	for i := 0; i < 5*OneBatchMaxRow+3; i++ {
		s := fmt.Sprintf("r%d", i)
		if i == OneBatchMaxRow {
			s = "\ufeff" + s
		}
		want = append(want, s)
		input.WriteString(s + "\n")
	}
	p := &localCSVParallel{workers: 2, param: localCSVTestParam(), source: io.NopCloser(strings.NewReader(input.String()))}
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	defer p.close()
	var got []string
	for {
		b.CleanOnlyData()
		eof, admitted, err := p.readBatch(t.Context(), b, proc)
		require.NoError(t, err)
		require.True(t, admitted)
		for i := 0; i < b.RowCount(); i++ {
			got = append(got, b.Vecs[0].GetStringAt(i))
		}
		if eof {
			break
		}
	}
	require.Equal(t, want, got)
	require.NoError(t, p.close())
	require.NoError(t, p.close())
	// The output's last vectors remain owned by the consumer after reader close.
	require.Equal(t, want[len(want)-1], b.Vecs[0].GetStringAt(b.RowCount()-1))
}

type localCSVBlockingSource struct {
	entered              chan struct{}
	closed               chan struct{}
	enterOnce, closeOnce sync.Once
}

func (s *localCSVBlockingSource) Read([]byte) (int, error) {
	s.enterOnce.Do(func() { close(s.entered) })
	<-s.closed
	return 0, io.ErrClosedPipe
}
func (s *localCSVBlockingSource) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return nil
}
func TestLocalCSVParallelCancelBlockedRead(t *testing.T) {
	proc := localCSVTestProcess(t)
	defer proc.Free()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	source := &localCSVBlockingSource{entered: make(chan struct{}), closed: make(chan struct{})}
	p := &localCSVParallel{workers: 2, param: localCSVTestParam(), source: source, interrupt: func() { _ = source.Close() }}
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	defer p.close()
	done := make(chan error, 1)
	go func() { _, _, err := p.readBatch(ctx, b, proc); done <- err }()
	<-source.entered
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.NoError(t, p.close())
}

// Tests with a simulated upload pipe need the parallel reader to own
// cancellation. They have no frontend goroutine to close the writer.
func enableCSVTestWorkers(t *testing.T) {
	t.Helper()
	if n := runtime.GOMAXPROCS(0); n < 2 {
		runtime.GOMAXPROCS(2)
		t.Cleanup(func() { runtime.GOMAXPROCS(n) })
	}
}

func TestLocalCSVReaderReopenAndAdmission(t *testing.T) {
	enableCSVTestWorkers(t)
	proc := localCSVTestProcess(t)
	defer proc.Free()
	p := localCSVTestParam()
	p.Extern.CompressType = tree.NOCOMPRESS
	p.Extern.ScanType = tree.INFILE
	require.Equal(t, 2, localCSVWorkers(p, proc))
	p.ErrorMode.WantLine = true
	require.Zero(t, localCSVWorkers(p, proc))
	p.ErrorMode.WantLine = false
	p.Extern.Local = false
	require.Zero(t, localCSVWorkers(p, proc))
	p.Extern.Local = true
	r, err := NewCsvReader(p, proc)
	require.NoError(t, err)
	defer r.Close()
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	for _, text := range []string{"first", "second"} {
		pipe, writer := io.Pipe()
		t.Cleanup(func() { _ = pipe.Close(); _ = writer.Close() })
		proc.Base.LoadLocalReader = pipe
		wrote := make(chan error, 1)
		go func() { _, err := io.WriteString(writer, text+"\n"); writer.Close(); wrote <- err }()
		empty, err := r.Open(p, proc)
		require.NoError(t, err)
		require.False(t, empty)
		require.NotNil(t, r.parallel)
		b.CleanOnlyData()
		eof, err := r.ReadBatch(t.Context(), b, proc, nil)
		require.NoError(t, err)
		require.True(t, eof)
		require.NoError(t, <-wrote)
		require.NoError(t, r.Close())
		require.NoError(t, r.Close())
		require.Equal(t, 1, b.RowCount())
		require.Equal(t, text, b.Vecs[0].GetStringAt(0))
		_, readErr := pipe.Read(make([]byte, 1))
		require.ErrorIs(t, readErr, io.EOF, "normal Close must not abort the frontend-owned pipe")
	}
}

func TestLocalCSVWorkerSnapshot(t *testing.T) {
	// External.Call flushes its counters even when another worker handled
	// the entire batch. Do not synchronize with this idle worker first.
	p := &localCSVParallel{
		param: localCSVTestParam(), ctx: t.Context(), jobs: make(chan *localCSVSlot),
	}
	parser, err := newCSVLoadParser(p.param.Extern, strings.NewReader(""))
	require.NoError(t, err)
	p.startWorker(parser)
	p.param.flushParquetProfile(process.NewAnalyzer(0, true, true, "external"))
	close(p.jobs)
	p.wg.Wait()
}

func TestLocalCSVParallelPublishesInputOrder(t *testing.T) {
	proc := localCSVTestProcess(t)
	defer proc.Free()
	ctx, cancel := context.WithCancel(t.Context())
	p := &localCSVParallel{ctx: ctx, cancel: cancel, proc: proc, param: localCSVTestParam(), jobs: make(chan *localCSVSlot, 2), source: io.NopCloser(strings.NewReader(""))}
	for _, value := range []string{"first", "second"} {
		s := &localCSVSlot{free: make(chan struct{}, 1), done: make(chan struct{}, 1), bat: localCSVTestBatch(proc), raw: []byte(value + "\n")}
		p.slots = append(p.slots, s)
	}
	defer p.close()
	for i := 0; i < 2; i++ {
		parser, err := newCSVLoadParser(p.param.Extern, strings.NewReader(""))
		require.NoError(t, err)
		parser.SetWorkerFastPath(true)
		p.startWorker(parser)
	}
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	// Delay job zero until job one has actually finished parsing/conversion.
	p.jobs <- p.slots[1]
	<-p.slots[1].done
	p.slots[1].done <- struct{}{}
	first := make(chan error, 1)
	go func() { _, _, err := p.readBatch(ctx, b, proc); first <- err }()
	p.jobs <- p.slots[0]
	require.NoError(t, <-first)
	require.Equal(t, "first", b.Vecs[0].GetStringAt(0))
	b.CleanOnlyData()
	_, _, err := p.readBatch(ctx, b, proc)
	require.NoError(t, err)
	require.Equal(t, "second", b.Vecs[0].GetStringAt(0))
}

func localCSVTestProcess(t *testing.T) *process.Process {
	proc := testutil.NewProcess(t)
	budget := process.MustNewExecutionResourceBudget(8<<30, 8<<30)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	t.Cleanup(func() { generation.Close() })
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		if name == "local_csv_workers" {
			return int64(2), nil
		}
		return "", nil
	})
	return proc
}

func TestLocalCSVParallelReplayParity(t *testing.T) {
	for _, input := range []string{
		strings.Repeat("prefix\n", 3*OneBatchMaxRow) + strings.Repeat("x", localCSVChunkLimit+1) + "\ntail\n",
		strings.Repeat("prefix\n", OneBatchMaxRow) + "\"" + strings.Repeat("x", localCSVChunkLimit) + "\ninside\"\ntail\n",
		strings.Repeat("prefix\n", OneBatchMaxRow) + "\"unterminated",
		strings.Repeat("prefix\n", OneBatchMaxRow) + "trailing\\",
		strings.Repeat("prefix\n", OneBatchMaxRow) + "\ufeff" + strings.Repeat("x", 8<<20) + "\nend\n",
	} {
		t.Run(fmt.Sprintf("bytes=%d", len(input)), func(t *testing.T) {
			proc := localCSVTestProcess(t)
			defer proc.Free()
			generation, err := proc.GetExecutionResourceBudget()
			require.NoError(t, err)
			before := generation.Used()
			// Wide VARCHAR still uses the same column loader, without truncating away
			// a replay corruption. Compare complete values, not hashes/counts alone.
			param := localCSVTestParam()
			param.Cols[0].Typ.Width = 16 << 20
			collect := func(parallel bool) ([]string, error) {
				b := batch.NewWithTypes([]types.Type{types.New(types.T_varchar, 16<<20, 0)}, proc.Mp())
				defer b.Clean(proc.Mp())
				source := io.NopCloser(strings.NewReader(input))
				parser, e := newCSVLoadParser(param.Extern, source)
				require.NoError(t, e)
				reader := &CsvReader{param: param, reader: source, plh: &ParseLineHandler{csvReader: parser}}
				if parallel {
					reader.parallel = &localCSVParallel{workers: 2, param: param, source: source}
				}
				defer reader.Close()
				var values []string
				for {
					b.CleanOnlyData()
					eof, e := reader.ReadBatch(t.Context(), b, proc, nil)
					if e != nil {
						return values, e
					}
					for i := 0; i < b.RowCount(); i++ {
						values = append(values, strings.Clone(b.Vecs[0].GetStringAt(i)))
					}
					if eof {
						return values, nil
					}
				}
			}
			want, wantErr := collect(false)
			got, gotErr := collect(true)
			if wantErr != nil {
				require.EqualError(t, gotErr, wantErr.Error())
			} else {
				require.NoError(t, gotErr)
				require.Equal(t, want, got)
			}
			require.Equal(t, before, generation.Used())
		})
	}
}

func TestLocalCSVParallelCancelAcceptedPipe(t *testing.T) {
	enableCSVTestWorkers(t)
	proc := localCSVTestProcess(t)
	defer proc.Free()
	pr, pw := io.Pipe()
	defer pr.Close()
	defer pw.Close()
	proc.Base.LoadLocalReader = pr
	reader, err := NewCsvReader(localCSVTestParam(), proc)
	require.NoError(t, err)
	defer reader.Close()
	_, err = reader.Open(localCSVTestParam(), proc)
	require.NoError(t, err)
	require.NotNil(t, reader.parallel)
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	// A successful pipe write proves the real source read started. Deliberately
	// omit EOF: cancellation must close the actual pipe under io.NopCloser.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := reader.ReadBatch(ctx, b, proc, nil); done <- err }()
	_, err = io.WriteString(pw, "first\n")
	require.NoError(t, err)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.NoError(t, reader.Close())
	generation, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	require.Zero(t, generation.Used())
}

func TestLocalCSVParallelEarlySinkClose(t *testing.T) {
	proc := localCSVTestProcess(t)
	defer proc.Free()
	p := &localCSVParallel{workers: 2, param: localCSVTestParam(), source: io.NopCloser(strings.NewReader(strings.Repeat("row\n", 10*OneBatchMaxRow)))}
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	defer p.close()
	admitted, err := p.start(t.Context(), b, proc)
	require.NoError(t, err)
	require.True(t, admitted)
	// Simulate a sink that fails while all output slots are held. No future
	// consumer read returns a credit; Close must independently unblock framing.
	for _, s := range p.slots {
		<-s.done
	}
	require.NoError(t, p.close())
	generation, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	require.Zero(t, generation.Used())
}

func TestLocalCSVParallelBudgetRefusalBeforeRead(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer generation.Close()
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
	input := strings.NewReader("untouched\n")
	p := &localCSVParallel{workers: 16, param: localCSVTestParam(), source: io.NopCloser(input)}
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	_, admitted, err := p.readBatch(t.Context(), b, proc)
	require.NoError(t, err)
	require.False(t, admitted)
	require.Equal(t, len("untouched\n"), input.Len())
	require.Zero(t, generation.Used())
	require.Nil(t, p.ctx)
}

func TestLocalCSVHandoffReleasesWorkerBudget(t *testing.T) {
	proc := localCSVTestProcess(t)
	defer proc.Free()
	generation, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	p := &localCSVParallel{workers: 2, param: localCSVTestParam(), source: io.NopCloser(strings.NewReader(strings.Repeat("x", localCSVChunkLimit+1) + "\nend\n"))}
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	defer p.close()
	admitted, err := p.start(t.Context(), b, proc)
	require.NoError(t, err)
	require.True(t, admitted)
	require.Greater(t, generation.Used(), uint64(300<<20))
	_, _, err = p.readBatch(t.Context(), b, proc)
	require.NoError(t, err)
	require.NotNil(t, p.serial)
	require.Equal(t, uint64(localCSVChunkLimit), generation.Used())
	require.NoError(t, p.close())
	require.Zero(t, generation.Used())
}

type localCSVDataErrorSource struct {
	data []byte
	err  error
}

func (r *localCSVDataErrorSource) Read(dst []byte) (int, error) {
	n := copy(dst, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, r.err
	}
	return n, nil
}
func (r *localCSVDataErrorSource) Close() error { return nil }

func TestLocalCSVSourceErrorParity(t *testing.T) {
	sentinel := errors.New("upload source failed")
	for _, size := range []int{31, 320 * 1024, localCSVChunkLimit, localCSVChunkLimit + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			proc := localCSVTestProcess(t)
			defer proc.Free()
			param := localCSVTestParam()
			// Complete ordinary records followed by a non-EOF source failure. Neither
			// mode may turn the failed upload into successful partial ingestion.
			input := []byte(strings.Repeat("x\n", size/2))
			for _, parallel := range []bool{false, true} {
				source := &localCSVDataErrorSource{data: input, err: sentinel}
				parser, err := newCSVLoadParser(param.Extern, source)
				require.NoError(t, err)
				r := &CsvReader{param: param, reader: source, plh: &ParseLineHandler{csvReader: parser}}
				if parallel {
					r.parallel = &localCSVParallel{workers: 2, param: param, source: source}
				}
				b := localCSVTestBatch(proc)
				func() {
					defer b.Clean(proc.Mp())
					defer r.Close()
					for i := 0; i < 1000; i++ {
						b.CleanOnlyData()
						eof, err := r.ReadBatch(t.Context(), b, proc, nil)
						if err != nil {
							require.ErrorIs(t, err, sentinel)
							return
						}
						require.False(t, eof)
					}
					t.Fatal("source error was not reached")
				}()
			}
		})
	}
}

func TestLocalCSVParallelPartialConversionError(t *testing.T) {
	proc := localCSVTestProcess(t)
	defer proc.Free()
	param := localCSVTestParam()
	param.Attrs = append(param.Attrs, pbplan.ExternAttr{ColName: "n", ColIndex: 1, ColFieldIndex: 1})
	param.Cols = append(param.Cols, &pbplan.ColDef{Name: "n", Typ: pbplan.Type{Id: int32(types.T_int8)}})
	param.ColumnListLen = 2
	input := strings.Repeat("ok,1\n", OneBatchMaxRow) + "appended,\"invalid\"\n" + strings.Repeat("ok,1\n", 4*OneBatchMaxRow) + "late,\\"
	p := &localCSVParallel{workers: 2, param: param, source: io.NopCloser(strings.NewReader(input))}
	b := batch.NewWithSize(2)
	b.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	b.Vecs[1] = vector.NewVec(types.T_int8.ToType(), proc.Mp())
	defer b.Clean(proc.Mp())
	defer p.close()
	eof, _, err := p.readBatch(t.Context(), b, proc)
	require.NoError(t, err)
	require.False(t, eof)
	require.Equal(t, OneBatchMaxRow, b.RowCount())
	b.CleanOnlyData()
	_, _, err = p.readBatch(t.Context(), b, proc)
	require.ErrorContains(t, err, "not TINYINT")
	require.Zero(t, b.RowCount())
	require.NoError(t, p.close())
}

func TestLocalCSVWorkersRespectsSessionMaxDop(t *testing.T) {
	proc := localCSVTestProcess(t)
	defer proc.Free()
	param := localCSVTestParam()
	for _, dop := range []int64{0, 1, 2, 4} {
		proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
			if name == "local_csv_workers" {
				return int64(16), nil
			}
			return dop, nil
		})
		want := min(16, runtime.GOMAXPROCS(0))
		if dop > 0 {
			want = min(want, int(dop))
		}
		require.Equal(t, want, localCSVWorkers(param, proc))
	}
}
