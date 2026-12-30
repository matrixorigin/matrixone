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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type testJSONLineStreamFS struct {
	*fileservice.MemoryFS
	input         string
	closeErr      error
	streamReads   atomic.Int32
	serviceCloses atomic.Int32
}

func (fs *testJSONLineStreamFS) StatFile(context.Context, string) (*fileservice.DirEntry, error) {
	return &fileservice.DirEntry{Size: int64(len(fs.input))}, nil
}

func (fs *testJSONLineStreamFS) Read(_ context.Context, vec *fileservice.IOVector) error {
	fs.streamReads.Add(1)
	e := vec.Entries[0]
	*e.ReadCloserForRead = &strictBoundaryTestReader{Reader: strings.NewReader(fs.input[e.Offset:]), closeErr: fs.closeErr}
	return nil
}

func (fs *testJSONLineStreamFS) Close(context.Context) {
	fs.serviceCloses.Add(1)
}

type testJSONLineRangeFS struct {
	*testJSONLineStreamFS
	open     func(context.Context, int64, *testJSONLineBody)
	mu       sync.Mutex
	requests []testJSONLineRequest
}

type testJSONLineRequest struct {
	offset, size int64
	body         *testJSONLineBody
}

type testJSONLineBody struct {
	reader     *strings.Reader
	closed     chan struct{}
	closes     atomic.Int32
	beforeRead func()
	closeErr   error
	readErr    error
}

func (b *testJSONLineBody) Read(p []byte) (int, error) {
	if b.beforeRead != nil {
		before := b.beforeRead
		b.beforeRead = nil
		before()
	}
	n, err := b.reader.Read(p)
	if b.reader.Len() == 0 && b.readErr != nil {
		err = b.readErr
	}
	return n, err
}

func (b *testJSONLineBody) Close() error {
	if b.closes.Add(1) == 1 {
		close(b.closed)
	}
	return b.closeErr
}

func (fs *testJSONLineRangeFS) StatFileIdentity(context.Context, string) (fileservice.ObjectIdentity, error) {
	return fileservice.ObjectIdentity{Size: int64(len(fs.input)), VersionID: "v1"}, nil
}

func (fs *testJSONLineRangeFS) OpenReadWithIdentity(ctx context.Context, _ string, offset, size int64, identity fileservice.ObjectIdentity) (io.ReadCloser, error) {
	if identity.VersionID != "v1" || identity.Size != int64(len(fs.input)) {
		return nil, fileservice.ErrObjectChanged
	}
	body := &testJSONLineBody{reader: strings.NewReader(fs.input[offset : offset+size]), closed: make(chan struct{})}
	fs.mu.Lock()
	fs.requests = append(fs.requests, testJSONLineRequest{offset, size, body})
	fs.mu.Unlock()
	if fs.open != nil {
		fs.open(ctx, offset, body)
	}
	return body, nil
}

func newTestJSONLineFS(t *testing.T, input string) *testJSONLineRangeFS {
	t.Helper()
	mem, err := fileservice.NewMemoryFS("jsonline", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { mem.Close(t.Context()) })
	return &testJSONLineRangeFS{testJSONLineStreamFS: &testJSONLineStreamFS{MemoryFS: mem, input: input}}
}

func newTestParallelJSONLine(t *testing.T, workers int, shape string, fs fileservice.ETLFileService, memory ...uint64) (*CsvReader, *ExternalParam, *process.Process, *batch.Batch) {
	t.Helper()
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	limit := uint64(8 << 30)
	if len(memory) != 0 {
		limit = memory[0]
	}
	budget := process.MustNewExecutionResourceBudget(limit, limit)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	t.Cleanup(func() { generation.Close() })
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	param := decimal256ExternalParam(tree.JSONLINE, shape, plan.Type{Id: int32(types.T_int64)})
	param.Attrs[0].ColName = "id"
	param.Cols[0].Name = "id"
	param.Extern.ExternType = int32(plan.ExternType_LOAD)
	param.Extern.Strict = true
	param.Extern.Parallel = true
	param.Extern.FileService = fs
	param.JSONLineReaders = workers
	param.maxBatchSize = 1 << 20
	param.Fileparam.Filepath = "jsonline:file"
	param.Fileparam.FileIndex = 1
	r, err := NewCsvReader(param, proc)
	require.NoError(t, err)
	buf := batch.NewWithSize(1)
	buf.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	t.Cleanup(func() { buf.Clean(proc.Mp()) })
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	return r, param, proc, buf
}

func collectTestJSONLine(r *CsvReader, proc *process.Process, buf *batch.Batch) (rows []int64, err error) {
	for {
		buf.CleanOnlyData()
		done, err := r.ReadBatch(proc.Ctx, buf, proc, nil)
		if err != nil {
			return rows, err
		}
		rows = append(rows, vector.MustFixedColWithTypeCheck[int64](buf.Vecs[0])...)
		if done {
			return rows, nil
		}
	}
}

func receiveJSONLineTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for JSONLINE execution")
		var zero T
		return zero
	}
}

func TestParallelJSONLineOrderedWork(t *testing.T) {
	for _, workers := range []int{2, 3} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			var input strings.Builder
			want := make([]int64, 0, 1600)
			for i := range 1600 {
				fmt.Fprintf(&input, "{\"id\":%d}\n", i)
				want = append(want, int64(i))
			}
			const chunk = 1024
			fs := newTestJSONLineFS(t, input.String())
			r, param, proc, buf := newTestParallelJSONLine(t, workers, tree.OBJECT, fs)
			r.jsonLineTestRangeSize = chunk
			reads := make(chan int64, workers)
			readDone := make(chan int64, workers)
			gates := make([]chan struct{}, workers)
			for i := range gates {
				gates[i] = make(chan struct{})
			}
			fs.open = func(ctx context.Context, offset int64, b *testJSONLineBody) {
				i := int(offset / chunk)
				if i >= workers {
					return
				}
				b.beforeRead = func() {
					reads <- offset
					select {
					case <-gates[i]:
					case <-b.closed:
					case <-ctx.Done():
					}
				}
			}
			r.observeJSONLineRead = func(_ context.Context, e jsonLineReadEvent) {
				if !e.begin && e.seq < int64(workers) {
					readDone <- e.offset
				}
			}
			converted := make(chan jsonLineConvertEvent, workers)
			convertGate := make(chan struct{})
			r.observeJSONLineConvert = func(ctx context.Context, e jsonLineConvertEvent) {
				if !e.begin || e.seq >= workers {
					return
				}
				converted <- e
				select {
				case <-convertGate:
				case <-ctx.Done():
				}
			}
			empty, err := r.Open(param, proc)
			require.NoError(t, err)
			require.False(t, empty)
			budget, err := proc.GetExecutionResourceBudget()
			require.NoError(t, err)
			require.Equal(t, uint64(workers*jsonLineWorkerReservation), budget.Used())
			var first []int64
			for range workers {
				first = append(first, receiveJSONLineTest(t, reads))
			}
			for i := workers - 1; i >= 0; i-- {
				require.Contains(t, first, int64(i*chunk))
				close(gates[i])
				require.Equal(t, int64(i*chunk), receiveJSONLineTest(t, readDone))
			}
			type result struct {
				rows []int64
				err  error
			}
			done := make(chan result, 1)
			cancelRun := r.jsonLine.input.cancel
			go func() {
				rows, err := collectTestJSONLine(r, proc, buf)
				done <- result{rows, err}
			}()
			// Failure paths release all blocked workers before normal test cleanup.
			t.Cleanup(func() {
				cancelRun()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("JSONLINE consumer did not exit")
				}
			})
			seen := make(map[int]struct{})
			for range workers {
				e := receiveJSONLineTest(t, converted)
				require.Positive(t, e.rows)
				require.Positive(t, e.bytes)
				seen[e.worker] = struct{}{}
			}
			require.Len(t, seen, workers)
			close(convertGate)
			got := receiveJSONLineTest(t, done)
			// Leave an acknowledgement for cleanup, which also covers assertion failure.
			done <- got
			require.NoError(t, got.err)
			require.Equal(t, want, got.rows)
			require.Len(t, r.jsonLine.cuts, workers-1)
			for i, cut := range r.jsonLine.cuts {
				size := len(fs.input)
				target := size/workers*(i+1) + min(size%workers, i+1)
				require.GreaterOrEqual(t, int(cut), target)
				require.Less(t, int(cut)-target, len("{\"id\":1599}\n"))
				require.Equal(t, byte('\n'), fs.input[cut-1])
			}
			require.NoError(t, r.Close())
			require.Zero(t, budget.Used())
			require.Zero(t, fs.streamReads.Load())
			require.Zero(t, fs.serviceCloses.Load())
			seenRequests := make(map[int64]bool)
			for _, req := range fs.requests {
				require.False(t, seenRequests[req.offset])
				seenRequests[req.offset] = true
				require.Equal(t, int64(min(chunk, len(fs.input)-int(req.offset))), req.size)
				require.EqualValues(t, 1, req.body.closes.Load())
			}
			require.Len(t, seenRequests, (len(fs.input)+chunk-1)/chunk)
		})
	}
}

func TestJSONLineRangeError(t *testing.T) {
	readErr := errors.New("response read failed")
	native := moerr.NewFileNotFoundNoCtx("data.jl")
	native.SetDetail("source detail")
	t.Run("native detail", func(t *testing.T) {
		err := jsonLineRangeError(17, native)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
		require.EqualError(t, err, native.Error()+" (JSONLINE range at byte 17)")
		require.Equal(t, "source detail", native.Detail())
		require.Same(t, err, moerr.ConvertGoError(t.Context(), err))
	})

	for _, tc := range []struct {
		name string
		err  error
		code uint16
	}{
		{"read error", readErr, moerr.ErrInternal},
		{"wrapped native", fmt.Errorf("open file: %w", native), moerr.ErrInternal},
		{"identity failure", fileservice.ErrObjectChanged, moerr.ErrInternal},
		{"canceled", context.Canceled, moerr.ErrContextCanceled},
		{"deadline", context.DeadlineExceeded, moerr.ErrDeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := jsonLineRangeError(17, tc.err)
			require.ErrorIs(t, err, tc.err)
			require.EqualError(t, err, "read JSONLINE range at byte 17: "+tc.err.Error())
			var cause, annotated *moerr.Error
			if errors.As(tc.err, &cause) {
				require.ErrorAs(t, err, &annotated)
				require.Same(t, cause, annotated)
			}
			converted := moerr.ConvertGoError(t.Context(), err)
			require.True(t, moerr.IsMoErrCode(converted, tc.code))
			require.ErrorContains(t, converted, err.Error())
			if tc.code == moerr.ErrContextCanceled || tc.code == moerr.ErrDeadlineExceeded {
				require.ErrorIs(t, converted, tc.err)
			}
		})
	}

	for _, cause := range []error{nil, io.EOF, io.ErrUnexpectedEOF} {
		err := jsonLineRangeError(17, cause)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF))
		require.EqualError(t, err, "unexpected end of file JSONLINE range at byte 17")
		require.False(t, errors.Is(err, io.EOF))
		require.False(t, errors.Is(err, io.ErrUnexpectedEOF))
	}
}

func TestParallelJSONLineTailErrors(t *testing.T) {
	closeErr := errors.New("response close failed")
	readErr := errors.New("response read failed")
	first := "{\"id\":1}\n"
	for _, tc := range []struct {
		name, tail                              string
		finalClose, firstClose, finalRead, want error
		short                                   bool
		rowError                                string
		rowCode                                 uint16
	}{
		{name: "row before close", tail: "{\"other\":7}\n", finalClose: closeErr, rowError: `JSON object starting at line 2 is missing column "id"`, rowCode: moerr.ErrWrongValueCountOnRow},
		{name: "close after success", tail: "{\"id\":7}", finalClose: closeErr, want: closeErr},
		{name: "close before pending", tail: "{\"id\":", finalClose: closeErr, want: closeErr},
		{name: "pending", tail: "{\"id\":", rowError: "incomplete json record", rowCode: moerr.ErrInvalidInput},
		{name: "success", tail: "{\"id\":7}"},
		{name: "short read", tail: "{\"id\":7}\n", short: true, rowError: "unexpected end of file"},
		{name: "middle close", tail: "{\"id\":7}", firstClose: closeErr, want: closeErr},
		{name: "late identity failure", tail: "{\"id\":7}", finalClose: fileservice.ErrObjectChanged, want: fileservice.ErrObjectChanged},
		{name: "full data with read error", tail: "{\"id\":7}", finalRead: readErr, want: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := newTestJSONLineFS(t, first+tc.tail)
			fs.open = func(_ context.Context, offset int64, b *testJSONLineBody) {
				if offset == 0 {
					b.closeErr = tc.firstClose
				} else if offset+int64(b.reader.Len()) == int64(len(fs.input)) {
					b.closeErr = tc.finalClose
					b.readErr = tc.finalRead
					if tc.short {
						b.reader = strings.NewReader(tc.tail[:len(tc.tail)-1])
					}
				}
			}
			r, param, proc, buf := newTestParallelJSONLine(t, 2, tree.OBJECT, fs)
			r.jsonLineTestRangeSize = int64(len(first))
			lastClosed := make(chan struct{})
			if tc.name == "row before close" {
				r.observeJSONLineRead = func(_ context.Context, e jsonLineReadEvent) {
					if !e.begin && e.offset+e.size == int64(len(fs.input)) {
						close(lastClosed)
					}
				}
				r.observeJSONLineConvert = func(ctx context.Context, e jsonLineConvertEvent) {
					if e.begin {
						select {
						case <-lastClosed:
						case <-ctx.Done():
						}
					}
				}
			}
			empty, err := r.Open(param, proc)
			require.NoError(t, err)
			require.False(t, empty)
			rows, err := collectTestJSONLine(r, proc, buf)
			switch {
			case tc.want != nil:
				require.ErrorIs(t, err, tc.want)
			case tc.short:
				require.ErrorContains(t, err, tc.rowError)
				require.False(t, errors.Is(err, io.ErrUnexpectedEOF))
			case tc.rowError != "":
				require.ErrorContains(t, err, tc.rowError)
				require.True(t, moerr.IsMoErrCode(err, tc.rowCode))
				serial := &strictBoundaryTestReader{Reader: strings.NewReader(fs.input), closeErr: tc.finalClose}
				parser, parseErr := newCSVLoadParser(param.Extern, serial)
				require.NoError(t, parseErr)
				original := &CsvReader{param: param, reader: serial, plh: &ParseLineHandler{csvReader: parser}}
				_, originalErr := original.makeBatchRows(proc, buf)
				require.EqualError(t, originalErr, err.Error())
				_ = original.Close()
			default:
				require.NoError(t, err)
				require.Equal(t, []int64{1, 7}, rows)
			}
			require.NoError(t, r.Close())
			for _, req := range fs.requests {
				require.EqualValues(t, 1, req.body.closes.Load())
			}
		})
	}
}

func TestParallelJSONLineReadErrorAtFullParserBlock(t *testing.T) {
	blockSize := int(csvparser.ReadBlockSize * csvparser.BufferSizeScale)
	input := strings.Repeat("{\"id\":1}\n", 1+blockSize/9)[:blockSize]
	for _, identityFailure := range []bool{false, true} {
		t.Run(fmt.Sprint(identityFailure), func(t *testing.T) {
			fs := newTestJSONLineFS(t, input)
			want := errors.New("read returned data and error at the block boundary")
			wantOffset := blockSize
			chunk := blockSize / 2
			if identityFailure {
				want = fileservice.ErrObjectChanged
				wantOffset = 0
				chunk = blockSize
			}
			fs.open = func(_ context.Context, offset int64, b *testJSONLineBody) {
				if offset+int64(b.reader.Len()) == int64(len(fs.input)) {
					if identityFailure {
						b.closeErr = want
					} else {
						b.readErr = want
					}
				}
			}
			r, param, proc, buf := newTestParallelJSONLine(t, 2, tree.OBJECT, fs)
			r.jsonLineTestRangeSize = int64(chunk)
			_, err := r.Open(param, proc)
			require.NoError(t, err)
			rows, err := collectTestJSONLine(r, proc, buf)
			if identityFailure {
				require.Empty(t, rows, "unverified bytes must not form a parser block")
			} else {
				require.NotEmpty(t, rows)
			}
			require.ErrorIs(t, err, want)
			require.EqualError(t, err, fmt.Sprintf("read JSONLINE range at byte %d: %v", wantOffset, want))
		})
	}
}

func TestParallelJSONLineAbortJoinsLateOpenAndReset(t *testing.T) {
	fs := newTestJSONLineFS(t, "{\"id\":1}\n{\"id\":2}\n")
	r, param, proc, buf := newTestParallelJSONLine(t, 2, tree.OBJECT, fs)
	r.jsonLineTestRangeSize = 9
	parent := proc.Ctx
	ctx, cancel := context.WithCancel(parent)
	t.Cleanup(cancel)
	proc.Ctx = ctx
	reading := make(chan struct{})
	opening := make(chan struct{})
	earlyClosed := make(chan struct{})
	fs.open = func(ctx context.Context, offset int64, b *testJSONLineBody) {
		if offset == 0 {
			b.beforeRead = func() {
				close(reading)
				<-b.closed // Only Close, not context cancellation, interrupts the read.
				close(earlyClosed)
			}
		} else {
			close(opening)
			<-ctx.Done()
			<-earlyClosed // Return only after the abort snapshot has closed the first response.
		}
	}
	fileEmpty, err := r.Open(param, proc)
	require.NoError(t, err)
	require.False(t, fileEmpty)
	receiveJSONLineTest(t, opening)
	receiveJSONLineTest(t, reading)
	op := &External{Es: param, reader: r, fileOpened: true, ctr: container{buf: buf}}
	generation, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	joined := make(chan struct{})
	cancel()
	go func() {
		op.Reset(proc, true, context.Canceled)
		close(joined)
	}()
	receiveJSONLineTest(t, joined)
	for _, req := range fs.requests {
		require.EqualValues(t, 1, req.body.closes.Load())
	}
	require.Zero(t, generation.Used())
	require.Nil(t, op.reader)
	require.Zero(t, fs.serviceCloses.Load())

	fs.open = nil
	proc.Ctx = parent
	_, err = r.Open(param, proc)
	require.NoError(t, err)
	rows, err := collectTestJSONLine(r, proc, buf)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, rows)
	op.reader = r
	op.Free(proc, false, nil)
	require.Zero(t, generation.Used())
	for _, req := range fs.requests {
		require.EqualValues(t, 1, req.body.closes.Load())
	}
}

func TestParallelJSONLineFixedLocalFile(t *testing.T) {
	for _, truncated := range []bool{false, true} {
		t.Run(fmt.Sprint(truncated), func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "rows.jsonl")
			require.NoError(t, os.WriteFile(file, []byte("{\"id\":1}\n{\"id\":2}\n"), 0600))
			r, param, proc, buf := newTestParallelJSONLine(t, 2, tree.OBJECT, nil)
			param.Fileparam.Filepath = file
			param.FileSize = []int64{1} // A PREPARE-time size cannot bind this generation.
			r.jsonLineTestRangeSize = 9
			gate := make(chan struct{})
			readStarted := make(chan struct{}, 2)
			r.observeJSONLineRead = func(ctx context.Context, event jsonLineReadEvent) {
				if event.begin {
					readStarted <- struct{}{}
					select {
					case <-gate:
					case <-ctx.Done():
					}
				}
			}
			_, err := r.Open(param, proc)
			require.NoError(t, err)
			require.EqualValues(t, 18, r.jsonLine.input.size)
			require.NotNil(t, r.jsonLine.input.fixed)
			receiveJSONLineTest(t, readStarted)
			receiveJSONLineTest(t, readStarted)
			if truncated {
				require.NoError(t, os.Truncate(file, 17))
			} else {
				require.NoError(t, os.Rename(file, file+".old"))
				require.NoError(t, os.WriteFile(file, []byte("{\"id\":9}\n"), 0600))
			}
			close(gate)
			rows, err := collectTestJSONLine(r, proc, buf)
			if truncated {
				require.ErrorContains(t, err, "JSONLINE range at byte 17")
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF))
				require.False(t, errors.Is(err, io.ErrUnexpectedEOF))
			} else {
				require.NoError(t, err)
				require.Equal(t, []int64{1, 2}, rows)
			}
			require.NoError(t, r.Close())
		})
	}
}

func TestParallelJSONLineFallbackAndOversized(t *testing.T) {
	for _, budgetBytes := range []uint64{jsonLineWorkerReservation * 2, jsonLineWorkerReservation} {
		t.Run(fmt.Sprint(budgetBytes), func(t *testing.T) {
			content := "[1]\n[" + strings.Repeat(" ", jsonLineParcelBytes) + "2]\n[3]"
			fs := newTestJSONLineFS(t, content)
			r, param, proc, buf := newTestParallelJSONLine(t, 3, tree.ARRAY, fs.testJSONLineStreamFS, budgetBytes)
			gen, err := proc.GetExecutionResourceBudget()
			require.NoError(t, err)
			var queued atomic.Int32
			var tooLarge atomic.Bool
			var result moruntime.LoadJSONLineResult
			r.jsonLineTestConfig.OnJSONLineFinish = func(got moruntime.LoadJSONLineResult) { result = got }
			r.observeJSONLineConvert = func(_ context.Context, e jsonLineConvertEvent) {
				if e.begin && e.worker >= 0 {
					if e.bytes >= jsonLineParcelBytes {
						tooLarge.Store(true)
					}
					queued.Add(1)
				}
			}
			_, err = r.Open(param, proc)
			require.NoError(t, err)
			p := r.jsonLine
			require.True(t, p.budgetLimited)
			if budgetBytes == jsonLineWorkerReservation*2 {
				require.Equal(t, 2, p.workers)
				require.Equal(t, "source_single_stream", p.input.reason)
				require.Equal(t, budgetBytes, gen.Used())
			} else {
				require.Equal(t, 1, p.workers)
				require.Zero(t, gen.Used())
			}
			rows, err := collectTestJSONLine(r, proc, buf)
			require.NoError(t, err)
			require.Equal(t, []int64{1, 2, 3}, rows)
			require.EqualValues(t, p.workers-1, min(1, queued.Load()))
			require.False(t, tooLarge.Load())
			require.NoError(t, r.Close())
			require.NoError(t, result.Err)
			require.Equal(t, 3, result.Planned)
			require.Equal(t, p.workers, result.Admitted)
			require.Equal(t, 1, result.RawReaders)
			require.Contains(t, result.Reasons, "transient_memory_budget")
			if p.workers == 2 {
				require.Contains(t, result.Reasons, "source_single_stream")
			}
			require.EqualValues(t, 1, fs.streamReads.Load())
			require.Zero(t, gen.Used())
			require.Zero(t, fs.serviceCloses.Load())
		})
	}
}

func TestParallelJSONLineSynchronousPublishedPosition(t *testing.T) {
	const first = "{\"id\":1}\n"
	for _, tc := range []struct {
		name, tail   string
		wantPosition int64
	}{
		{"success", "", int64(len(first))},
		{"mapping failure in the same batch", "{\"other\":7}\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := newTestJSONLineFS(t, first+tc.tail)
			r, param, proc, buf := newTestParallelJSONLine(t, 1, tree.OBJECT, fs.testJSONLineStreamFS)
			var result moruntime.LoadJSONLineResult
			var ranges []int64
			r.jsonLineTestConfig.OnJSONLineFinish = func(got moruntime.LoadJSONLineResult) { result = got }
			r.jsonLineTestConfig.OnRanges = func(_ int, got []int64) { ranges = got }
			empty, err := r.Open(param, proc)
			require.NoError(t, err)
			require.False(t, empty)
			rows, err := collectTestJSONLine(r, proc, buf)
			require.NoError(t, r.Close())
			if tc.tail == "" {
				require.NoError(t, err)
				require.Equal(t, []int64{1}, rows)
				require.Equal(t, []int64{0, -1}, ranges)
			} else {
				require.ErrorContains(t, err, "id")
				require.Empty(t, rows)
				require.Empty(t, ranges)
			}
			require.Equal(t, err, result.Err)
			require.Equal(t, tc.wantPosition, result.LastPublished)
		})
	}
}

func TestParallelJSONLineReportsMergedBoundary(t *testing.T) {
	input := "{\"id\":" + strings.Repeat(" ", 64) + "1}\n"
	fs := newTestJSONLineFS(t, input)
	r, param, proc, buf := newTestParallelJSONLine(t, 2, tree.OBJECT, fs)
	r.jsonLineTestRangeSize = int64(len(input) / 2)
	var result moruntime.LoadJSONLineResult
	var ranges []int64
	r.jsonLineTestConfig.OnJSONLineFinish = func(got moruntime.LoadJSONLineResult) { result = got }
	r.jsonLineTestConfig.OnRanges = func(_ int, got []int64) { ranges = got }
	_, err := r.Open(param, proc)
	require.NoError(t, err)
	rows, err := collectTestJSONLine(r, proc, buf)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, rows)
	require.NoError(t, r.Close())
	require.NoError(t, result.Err)
	require.Equal(t, 2, result.RawReaders)
	require.Equal(t, []string{"insufficient_record_boundaries"}, result.Reasons)
	require.Empty(t, result.Cuts)
	require.Equal(t, []int64{0, -1}, ranges)
}

func TestParallelJSONLineKeepsFramingState(t *testing.T) {
	embedded := strings.Repeat("[98,76]", 7)
	for _, tc := range []struct {
		name, shape, input, middle string
	}{
		{
			name: "D1 quoted extra field", shape: tree.OBJECT,
			input: "{\"id\":1,\"p\":\"a\"}\n{\"id\":2,\"p\":\"b\"}\t\"open\n" +
				strings.Repeat("{\"id\":99,\"p\":\"ignored\"}\n", 7) + "\"\n{\"id\":3,\"p\":\"c\"}",
			middle: "b",
		},
		{
			name: "D2 open string", shape: tree.ARRAY,
			input:  "[1,\"a\"]\n[2,\"b\n" + strings.Repeat("[98,76]\n", 7) + "end\"]\n[3,\"c\"]",
			middle: "b" + embedded + "end",
		},
		{
			name: "E8 object continuation", shape: tree.OBJECT,
			input:  "{\"id\":1,\"p\":\"a\"}\n{\"id\":2,\"p\":\"b\"\n}\n{\"id\":3,\"p\":\"c\"}",
			middle: "b",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := newTestJSONLineFS(t, tc.input)
			r, param, proc, buf := newTestParallelJSONLine(t, 3, tc.shape, fs)
			param.Attrs = append(param.Attrs, plan.ExternAttr{ColName: "p", ColIndex: 1, ColFieldIndex: 1})
			param.Cols = append(param.Cols, &plan.ColDef{Name: "p", Typ: plan.Type{Id: int32(types.T_varchar), Width: 200}})
			param.ColumnListLen = 2
			buf.Vecs = append(buf.Vecs, vector.NewVec(types.New(types.T_varchar, 200, 0), proc.Mp()))
			r.jsonLineTestRangeSize = 7
			empty, err := r.Open(param, proc)
			require.NoError(t, err)
			require.False(t, empty)
			read := func(reader *CsvReader) ([]int64, []string) {
				var ids []int64
				var values []string
				for {
					buf.CleanOnlyData()
					done, err := reader.ReadBatch(proc.Ctx, buf, proc, nil)
					require.NoError(t, err)
					ids = append(ids, vector.MustFixedColWithTypeCheck[int64](buf.Vecs[0])...)
					for i := range buf.RowCount() {
						values = append(values, string(buf.Vecs[1].GetBytesAt(i)))
					}
					if done {
						return ids, values
					}
				}
			}
			ids, values := read(r)
			require.NoError(t, r.Close())
			require.Equal(t, []int64{1, 2, 3}, ids)
			require.Equal(t, []string{"a", tc.middle, "c"}, values)
			serial := &CsvReader{param: param, reader: io.NopCloser(strings.NewReader(tc.input))}
			parser, err := newCSVLoadParser(param.Extern, serial.reader)
			require.NoError(t, err)
			serial.plh = &ParseLineHandler{csvReader: parser}
			defer serial.Close()
			serialIDs, serialValues := read(serial)
			require.Equal(t, serialIDs, ids)
			require.Equal(t, serialValues, values)
		})
	}
}

func TestParallelJSONLineEarlierConversionWins(t *testing.T) {
	input := "{\"other\":0}\n" + strings.Repeat("{\"id\":1}\n", 255) +
		"{\"id\":\"invalid\"}\n" + strings.Repeat("{\"id\":2}\n", 255)
	fs := newTestJSONLineFS(t, input)
	r, param, proc, buf := newTestParallelJSONLine(t, 2, tree.OBJECT, fs)
	r.jsonLineTestRangeSize = int64(len(input) / 2)
	_, err := r.Open(param, proc)
	require.NoError(t, err)
	later := make(chan struct{})
	r.jsonLine.observe = func(ctx context.Context, e jsonLineConvertEvent) {
		if e.seq == 0 && e.begin {
			select {
			case <-later:
			case <-ctx.Done():
			}
		}
		if e.seq == 1 && !e.begin {
			close(later)
		}
	}
	ctx, cancel := context.WithTimeout(proc.Ctx, 5*time.Second)
	defer cancel()
	finished, err := r.ReadBatch(ctx, buf, proc, nil)
	require.False(t, finished)
	require.EqualError(t, err, `JSON object starting at line 1 is missing column "id"`)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrWrongValueCountOnRow))
	require.Zero(t, buf.RowCount())
}

func TestParallelJSONLineFreeWithConversionInFlight(t *testing.T) {
	fs := newTestJSONLineFS(t, strings.Repeat("{\"id\":1}\n", 1024))
	r, param, proc, buf := newTestParallelJSONLine(t, 2, tree.OBJECT, fs)
	r.jsonLineTestRangeSize = 1024
	inFlight := make(chan struct{})
	r.observeJSONLineConvert = func(ctx context.Context, e jsonLineConvertEvent) {
		if e.begin && e.seq == 1 {
			close(inFlight)
			<-ctx.Done()
		}
	}
	_, err := r.Open(param, proc)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(proc.Ctx, 5*time.Second)
	defer cancel()
	op := &External{Es: param, reader: r, fileOpened: true, ctr: container{buf: buf}}
	finished, err := r.ReadBatch(ctx, buf, proc, nil)
	require.NoError(t, err)
	require.False(t, finished)
	require.Equal(t, jsonLineGroupRows, buf.RowCount())
	receiveJSONLineTest(t, inFlight)
	// Model a downstream failure after taking the first borrowed batch.
	joined := make(chan struct{})
	go func() {
		op.Free(proc, true, errors.New("downstream failed"))
		close(joined)
	}()
	receiveJSONLineTest(t, joined)
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	require.Zero(t, budget.Used())
	require.Zero(t, proc.Mp().CurrNB())
	require.Nil(t, r.jsonLine)
	for _, req := range fs.requests {
		require.EqualValues(t, 1, req.body.closes.Load())
	}
}
