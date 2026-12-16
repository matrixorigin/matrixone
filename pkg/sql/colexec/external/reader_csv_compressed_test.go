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

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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
	for _, phase := range []string{"gzip-header", tree.GZIP, tree.ZSTD} {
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
