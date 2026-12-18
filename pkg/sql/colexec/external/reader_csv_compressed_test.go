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
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestSingleCSVStreamAdmission(t *testing.T) {
	p := localCSVTestParam()
	for _, codec := range []string{tree.GZIP, tree.GZ, tree.ZSTD} {
		p.Extern.CompressType = codec
		require.True(t, singleCSVStream(p))
	}
	p.Extern.CompressType = tree.LZ4
	require.False(t, singleCSVStream(p))
	p.Extern.Local = false
	p.Extern.CompressType = tree.AUTO
	p.FileList = []string{"/tmp/input.csv.zst"}
	p.Fileparam.Filepath = p.FileList[0]
	p.FileOffset = []int64{0, -1}
	require.True(t, singleCSVStream(p))
	p.Extern.Filepath = "/tmp/*.csv.zst"
	require.False(t, singleCSVStream(p), "one-file shard of a glob")
	p.Extern.Filepath = p.FileList[0]
	p.FileList = append(p.FileList, "other.csv.gz")
	require.False(t, singleCSVStream(p))
	p.FileList = p.FileList[:1]
	p.FileOffset[0] = 1
	require.False(t, singleCSVStream(p))
	p.FileOffset = []int64{0, 100}
	require.False(t, singleCSVStream(p))
	p.FileOffset[1] = -1
	p.Fileparam.Filepath = "shared:input.csv.gz"
	require.False(t, singleCSVStream(p))
	p.Fileparam.Filepath = "input.csv"
	require.False(t, singleCSVStream(p))
}

func encodeCSVStream(t *testing.T, codec, input string) []byte {
	t.Helper()
	var b bytes.Buffer
	var w io.WriteCloser
	if codec == tree.GZIP {
		w = gzip.NewWriter(&b)
	} else {
		z, err := zstd.NewWriter(&b, zstd.WithEncoderConcurrency(1))
		require.NoError(t, err)
		w = z
	}
	_, err := io.WriteString(w, input)
	closeErr := w.Close()
	require.NoError(t, err)
	require.NoError(t, closeErr)
	return b.Bytes()
}

func TestCompressedCSVSingleCore(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	proc := localCSVTestProcess(t)
	defer proc.Free()
	p := localCSVTestParam()
	p.Extern.CompressType = tree.GZIP
	pr, pw := io.Pipe()
	defer pr.Close()
	defer pw.Close()
	proc.Base.LoadLocalReader = pr
	data := encodeCSVStream(t, tree.GZIP, "serial\n")
	written := make(chan error, 1)
	go func() {
		_, err := pw.Write(data)
		_ = pw.CloseWithError(err)
		written <- err
	}()
	r, err := NewCsvReader(p, proc)
	require.NoError(t, err)
	defer r.Close()
	empty, err := r.Open(p, proc)
	require.NoError(t, err)
	require.False(t, empty)
	require.Nil(t, r.parallel)
	b := localCSVTestBatch(proc)
	defer b.Clean(proc.Mp())
	eof, err := r.ReadBatch(t.Context(), b, proc, nil)
	require.NoError(t, err)
	require.True(t, eof)
	require.NoError(t, <-written)
	require.Equal(t, 1, b.RowCount())
	require.Equal(t, "serial", b.Vecs[0].GetStringAt(0))
}

func TestCompressedCSVReplayAndErrors(t *testing.T) {
	enableCSVTestWorkers(t)
	for _, codec := range []string{tree.GZIP, tree.ZSTD} {
		t.Run(codec, func(t *testing.T) {
			proc := localCSVTestProcess(t)
			defer proc.Free()
			proc.Base.SessionInfo.Account = "sys"
			proc.Base.SessionInfo.Role = "moadmin"
			budget, err := proc.GetExecutionResourceBudget()
			require.NoError(t, err)
			before := budget.Used()
			p := localCSVTestParam()
			p.Extern.Local = false
			p.Extern.CompressType = codec
			p.Cols[0].Typ.Width = 2 * localCSVChunkLimit
			path := filepath.Join(t.TempDir(), "stream")
			p.FileList = []string{path}
			p.Fileparam.Filepath = path
			p.Fileparam.FileIndex = 1
			p.FileOffsetTotal = []*pipeline.FileOffset{{Offset: []int64{0, -1}}}
			// A member boundary can be inside a quoted field. Force replay
			// after published chunks, then exercise late checksum errors.
			first := encodeCSVStream(t, codec, strings.Repeat("ok\n", 2*OneBatchMaxRow)+"\"a\n")
			wide := strings.Repeat("w", localCSVChunkLimit+1)
			data := append(first, encodeCSVStream(t, codec, "b\"\n"+wide+"\n\ufefflast")...)
			read := func(data []byte) (int, error) {
				require.NoError(t, os.WriteFile(path, data, 0600))
				p.FileSize = []int64{int64(len(data))}
				r, err := NewCsvReader(p, proc)
				require.NoError(t, err)
				defer r.Close()
				empty, err := r.Open(p, proc)
				require.NoError(t, err)
				require.False(t, empty)
				require.NotNil(t, r.parallel)
				b := localCSVTestBatch(proc)
				defer b.Clean(proc.Mp())
				n := 0
				for {
					b.CleanOnlyData()
					eof, err := r.ReadBatch(t.Context(), b, proc, nil)
					if err != nil {
						return n, err
					}
					for i := 0; i < b.RowCount(); i++ {
						want := "ok"
						switch n - 2*OneBatchMaxRow {
						case 0:
							want = "a\nb"
						case 1:
							want = wide
						case 2:
							want = "\ufefflast"
						}
						require.True(t, want == b.Vecs[0].GetStringAt(i), "row %d", n)
						n++
					}
					if eof {
						require.NotNil(t, r.parallel.serial)
						return n, nil
					}
				}
			}
			n, err := read(data)
			require.NoError(t, err)
			require.Equal(t, 2*OneBatchMaxRow+3, n)
			require.Equal(t, before, budget.Used())
			_, err = read(data[:len(data)-1])
			require.ErrorContains(t, err, "truncated")
			data[len(data)-1] ^= 1
			_, err = read(data)
			require.Error(t, err)
			require.Equal(t, before, budget.Used())
		})
	}
}

func TestCompressedCSVCancel(t *testing.T) {
	enableCSVTestWorkers(t)
	for _, phase := range []string{"gzip-header", "zstd-header-serial", tree.GZIP, tree.ZSTD} {
		t.Run(phase, func(t *testing.T) {
			proc := localCSVTestProcess(t)
			defer proc.Free()
			ctx, cancel := context.WithCancel(proc.Ctx)
			defer cancel()
			proc.Ctx = ctx
			pr, pw := io.Pipe()
			defer pr.Close()
			defer pw.Close()
			proc.Base.LoadLocalReader = pr
			p := localCSVTestParam()
			p.Extern.CompressType = phase
			if phase == "gzip-header" {
				p.Extern.CompressType = tree.GZIP
			} else if phase == "zstd-header-serial" {
				p.Extern.CompressType = tree.ZSTD
				proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return int64(0), nil })
			}
			r, err := NewCsvReader(p, proc)
			require.NoError(t, err)
			defer r.Close()
			done := make(chan error, 1)
			if phase == "gzip-header" {
				go func() { _, e := r.Open(p, proc); done <- e }()
				_, err = pw.Write([]byte{0x1f})
				require.NoError(t, err)
				cancel()
				require.Error(t, <-done)
				return
			}
			if phase == "zstd-header-serial" {
				empty, err := r.Open(p, proc)
				require.NoError(t, err)
				require.False(t, empty)
				require.Nil(t, r.parallel)
				b := localCSVTestBatch(proc)
				defer b.Clean(proc.Mp())
				go func() { _, e := r.ReadBatch(ctx, b, proc, nil); done <- e }()
				written := make(chan error, 1)
				go func() { _, e := pw.Write([]byte{0x28}); written <- e }()
				require.NoError(t, awaitCompressedCSVResult(t, written))
				cancel()
				require.ErrorIs(t, awaitCompressedCSVResult(t, done), context.Canceled)
				require.NoError(t, r.Close())
				require.Zero(t, proc.ExecutionResourceSnapshot().Used)
				return
			}
			// Supply a complete member and withhold transport EOF. The
			// decoder must be interrupted through this statement's pipe.
			data := encodeCSVStream(t, phase, "one\ntwo\n")
			written := make(chan error, 1)
			go func() { _, e := pw.Write(data); written <- e }()
			_, err = r.Open(p, proc)
			require.NoError(t, err)
			require.NotNil(t, r.parallel)
			b := localCSVTestBatch(proc)
			defer b.Clean(proc.Mp())
			go func() { _, e := r.ReadBatch(ctx, b, proc, nil); done <- e }()
			require.NoError(t, <-written)
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
			require.NoError(t, r.Close())
			budget, err := proc.GetExecutionResourceBudget()
			require.NoError(t, err)
			require.Zero(t, budget.Used())
		})
	}
}

func awaitCompressedCSVResult(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for compressed CSV operation")
		return nil
	}
}

func zstdCSVTestRawFrame(window byte, data string) []byte {
	return appendZstdCSVTestRawBlock([]byte{0x28, 0xb5, 0x2f, 0xfd, 0, window}, data, true)
}

func appendZstdCSVTestRawBlock(dst []byte, data string, last bool) []byte {
	block := len(data) << 3
	if last {
		block |= 1
	}
	dst = append(dst, byte(block), byte(block>>8), byte(block>>16))
	return append(dst, data...)
}

func installZstdCSVBudget(t *testing.T, proc *process.Process, capacity uint64) *process.ExecutionResourceGeneration {
	t.Helper()
	budget := process.MustNewExecutionResourceBudget(capacity, capacity)
	gen, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	t.Cleanup(func() { gen.Close() })
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(gen))
	return gen
}

func TestZstdCSVFirstReadOrder(t *testing.T) {
	for _, scenario := range []string{"parser error", "lock error", "header error", "budget error"} {
		t.Run(scenario, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			ctx, cancel := context.WithTimeoutCause(proc.Ctx, 5*time.Second, context.DeadlineExceeded)
			t.Cleanup(cancel)
			proc.Ctx = ctx
			gen := installZstdCSVBudget(t, proc, 1<<20)
			p := localCSVTestParam()
			p.Extern.CompressType = tree.ZSTD
			p.FileList = []string{"client.csv.zst"}
			data := []byte{0x28, 0xb5, 0x2f, 0xfd, 0} // incomplete window descriptor
			op := &checkLockTableBindsTxnOp{}
			proc.Base.TxnOperator = op
			switch scenario {
			case "parser error":
				p.Extern.Tail.Lines = &tree.Lines{StartingBy: "xx", TerminatedBy: &tree.Terminated{Value: "x"}}
			case "lock error":
				op.err = moerr.NewLockTableBindChangedNoCtx()
			case "budget error":
				data = zstdCSVTestRawFrame(0, "")[:6]
			}
			r, err := NewCsvReader(p, proc)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			input, upload := io.Pipe()
			t.Cleanup(func() { _ = input.Close(); _ = upload.Close() })
			proc.Base.LoadLocalReader = input
			b := localCSVTestBatch(proc)
			t.Cleanup(func() { b.Clean(proc.Mp()) })
			arg := &External{
				Es:           p,
				reader:       r,
				ctr:          container{buf: b},
				OperatorBase: vm.OperatorBase{OpAnalyzer: process.NewAnalyzer(0, false, false, "external")},
			}
			written := make(chan error, 1)
			go func() {
				_, e := upload.Write(data)
				if scenario != "budget error" {
					_ = upload.Close()
				}
				written <- e
			}()

			_, err = arg.Call(proc)
			switch scenario {
			case "parser error":
				require.ErrorContains(t, err, "STARTING BY 'xx' cannot contain LINES TERMINATED BY 'x'")
				require.Zero(t, op.calls)
			case "lock error":
				require.ErrorIs(t, err, op.err)
				require.Equal(t, 1, op.calls)
			case "header error":
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
				require.ErrorContains(t, err, "truncated")
				require.Equal(t, 1, op.calls)
			case "budget error":
				var sqlErr *moerr.Error
				require.ErrorAs(t, err, &sqlErr)
				require.Equal(t, uint16(3015), sqlErr.MySQLCode())
				require.ErrorContains(t, err, "Zstd LOAD decoder memory budget exceeded")
				require.Equal(t, 1, op.calls)
			}
			if scenario == "parser error" || scenario == "lock error" {
				// The original pipe still holds every offered byte.
				got := make([]byte, len(data))
				_, err := io.ReadFull(input, got)
				require.NoError(t, err)
				require.Equal(t, data, got)
			}
			require.NoError(t, awaitCompressedCSVResult(t, written))
			require.Zero(t, b.RowCount())
			require.Zero(t, gen.Used())
		})
	}
}

func TestZstdCSVLateBudgetError(t *testing.T) {
	enableCSVTestWorkers(t)
	for _, earlyStop := range []bool{false, true} {
		name := "late rejection"
		if earlyStop {
			name = "early close"
		}
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return int64(2), nil })
			ctx, cancel := context.WithTimeoutCause(proc.Ctx, 5*time.Second, context.DeadlineExceeded)
			t.Cleanup(cancel)
			proc.Ctx = ctx
			// Two workers and a 128 KiB-window frame fit. Its successor's
			// 2 MiB window cannot fit alongside the live worker reservation.
			const capacity = (396+2)*localCSVChunkLimit + 256<<10
			// Retain an accounted allocation alongside the reader so that the
			// test can distinguish its cleanup from unrelated query memory.
			const accounted = 4096
			gen := installZstdCSVBudget(t, proc, capacity+accounted)
			require.NoError(t, gen.AcquireAllocationCapacity(accounted))
			t.Cleanup(func() { gen.ReleaseAllocationCapacity(accounted) })
			p := localCSVTestParam()
			p.Extern.CompressType = tree.ZSTD
			p.FileList = []string{"client.csv.zst"}
			input, upload := io.Pipe()
			t.Cleanup(func() { _ = input.Close(); _ = upload.Close() })
			proc.Base.LoadLocalReader = input
			// Fill a complete parser read before withholding the next frame.
			const blockBytes = 128 << 10
			blocks := int(csvparser.ReadBlockSize*csvparser.BufferSizeScale)/blockBytes + 1
			payload := strings.Repeat("row\n", blockBytes/len("row\n"))
			data := []byte{0x28, 0xb5, 0x2f, 0xfd, 0, 56}
			for n := range blocks {
				data = appendZstdCSVTestRawBlock(data, payload, n == blocks-1)
			}
			header := zstdCSVTestRawFrame(88, "later\n")[:6]
			sendHeader := make(chan struct{})
			written := make(chan error, 1)
			go func() {
				_, err := upload.Write(data)
				if err == nil {
					select {
					case <-sendHeader:
						_, err = upload.Write(header)
					case <-ctx.Done():
						err = ctx.Err()
					}
				}
				written <- err
			}()
			r, err := NewCsvReader(p, proc)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			b := localCSVTestBatch(proc)
			t.Cleanup(func() { b.Clean(proc.Mp()) })
			arg := &External{
				Es:           p,
				reader:       r,
				ctr:          container{buf: b},
				OperatorBase: vm.OperatorBase{OpAnalyzer: process.NewAnalyzer(0, false, false, "external")},
			}
			first, err := arg.Call(proc)
			require.NoError(t, err)
			require.Greater(t, first.Batch.RowCount(), 0)
			require.Equal(t, "row", first.Batch.Vecs[0].GetStringAt(0))
			require.NotNil(t, r.parallel)
			require.Equal(t, 2, r.parallel.workers)
			if earlyStop {
				require.NoError(t, r.Close())
				cancel()
				require.Error(t, awaitCompressedCSVResult(t, written))
			} else {
				close(sendHeader)
				for err == nil {
					var result vm.CallResult
					result, err = arg.Call(proc)
					require.NotEqual(t, vm.ExecStop, result.Status)
				}
				var sqlErr *moerr.Error
				require.ErrorAs(t, err, &sqlErr)
				require.Equal(t, uint16(3015), sqlErr.MySQLCode())
				require.ErrorContains(t, err, "Zstd LOAD decoder memory budget exceeded")
				require.NoError(t, awaitCompressedCSVResult(t, written))
			}
			require.EqualValues(t, accounted, gen.Used())
		})
	}
}

func TestZstdCSVWorkerBudgetBoundary(t *testing.T) {
	enableCSVTestWorkers(t)
	const workerCharge = 396 * localCSVChunkLimit
	const decoderCharge = 2<<20 + 8<<10
	const accounted = 4096
	for _, workers := range []bool{false, true} {
		name, capacity := "serial fallback", uint64(workerCharge+decoderCharge+accounted-1)
		if workers {
			name, capacity = "two workers", capacity+1
		}
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return int64(2), nil })
			gen := installZstdCSVBudget(t, proc, capacity)
			require.NoError(t, gen.AcquireAllocationCapacity(accounted))
			t.Cleanup(func() { gen.ReleaseAllocationCapacity(accounted) })
			input, upload := io.Pipe()
			t.Cleanup(func() { _ = input.Close(); _ = upload.Close() })
			proc.Base.LoadLocalReader = input
			p := localCSVTestParam()
			p.Extern.CompressType = tree.ZSTD
			first := zstdCSVTestRawFrame(0, "\ufeff\"left\n")
			data := append(first, zstdCSVTestRawFrame(0, "right\"\n")...)
			written := make(chan error, 1)
			go func() {
				_, err := upload.Write(data)
				_ = upload.Close()
				written <- err
			}()
			r, err := NewCsvReader(p, proc)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			_, err = r.Open(p, proc)
			require.NoError(t, err)
			require.NotNil(t, r.parallel)
			require.EqualValues(t, accounted, gen.Used())
			b := localCSVTestBatch(proc)
			t.Cleanup(func() { b.Clean(proc.Mp()) })
			var got []string
			for {
				b.CleanOnlyData()
				eof, err := r.ReadBatch(t.Context(), b, proc, nil)
				require.NoError(t, err)
				for row := 0; row < b.RowCount(); row++ {
					got = append(got, strings.Clone(b.Vecs[0].GetStringAt(row)))
				}
				if eof {
					break
				}
			}
			require.NoError(t, awaitCompressedCSVResult(t, written))
			require.Equal(t, []string{"left\nright"}, got)
			if workers {
				require.NotNil(t, r.parallel)
				require.Equal(t, 2, r.parallel.workers)
				require.Equal(t, capacity, gen.Peak())
			} else {
				require.Nil(t, r.parallel)
				require.Less(t, gen.Peak(), uint64(workerCharge))
			}
			require.NoError(t, r.Close())
			require.EqualValues(t, accounted, gen.Used())
		})
	}
}
