// Copyright 2022 - 2025 Matrix Origin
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

package crt

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const zstdTestFrameCharge = zstdLoadFixedBytes + zstdHistoryPage

func zstdTestProcess(t *testing.T, budget *process.ExecutionResourceBudget, id uint64) (*process.Process, *process.ExecutionResourceGeneration) {
	t.Helper()
	proc := &process.Process{Ctx: t.Context(), Base: &process.BaseProcess{}}
	generation, err := budget.OpenGeneration(id)
	require.NoError(t, err)
	t.Cleanup(func() { generation.Close() })
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
	return proc, generation
}

// A non-single-segment frame with an explicit window descriptor and no FCS.
func zstdTestRawFrame(window byte, data string) []byte {
	block := len(data)<<3 | 1 // last, raw
	return append([]byte{0x28, 0xb5, 0x2f, 0xfd, 0, window, byte(block), byte(block >> 8), byte(block >> 16)}, data...)
}

type zstdTestSource struct {
	*bytes.Reader
	maxRead  int
	terminal error
	onEnd    func()
	closeErr error
	closes   int
}

func (s *zstdTestSource) Read(p []byte) (int, error) {
	if s.maxRead > 0 {
		p = p[:min(len(p), s.maxRead)]
	}
	n, err := s.Reader.Read(p)
	if n > 0 && s.Len() == 0 {
		if s.onEnd != nil {
			s.onEnd()
		}
		if s.terminal != nil {
			return n, s.terminal
		}
	}
	return n, err
}

func (s *zstdTestSource) Close() error {
	s.closes++
	return s.closeErr
}

func requireZstdBudgetError(t *testing.T, err error) {
	t.Helper()
	var sqlErr *moerr.Error
	require.ErrorAs(t, err, &sqlErr)
	require.Equal(t, uint16(moerr.ErrOOM), sqlErr.ErrorCode())
	require.Equal(t, uint16(3015), sqlErr.MySQLCode())
	require.ErrorContains(t, err, "Zstd LOAD decoder memory budget exceeded")
}

func TestZstdLoadHistoryCapacity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header zstd.Header
		want   uint64
		err    error
	}{
		{name: "minimum single segment", header: zstd.Header{SingleSegment: true}, want: 2048},
		{name: "non-single-segment FCS", header: zstd.Header{HasFCS: true, FrameContentSize: 1 << 40, WindowSize: 1024}, want: 2048},
		{name: "below low-memory boundary", header: zstd.Header{SingleSegment: true, FrameContentSize: (1 << 21) - 2}, want: (1 << 22) - 4},
		{name: "at low-memory boundary", header: zstd.Header{SingleSegment: true, FrameContentSize: (1 << 21) - 1}, want: (3 << 20) - 2},
		{name: "maximum", header: zstd.Header{WindowSize: zstd.MaxWindowSize}, want: zstd.MaxWindowSize + (1 << 20) - 1},
		{name: "oversized window", header: zstd.Header{WindowSize: zstd.MaxWindowSize + 1}, err: zstd.ErrWindowSizeExceeded},
		{name: "oversized single segment", header: zstd.Header{SingleSegment: true, FrameContentSize: ^uint64(0)}, err: zstd.ErrDecoderSizeExceeded},
		{name: "unknown dictionary", header: zstd.Header{WindowSize: 1024, DictionaryID: 1}, err: zstd.ErrUnknownDictionary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := zstdHistoryCapacity(tc.header)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestZstdLoadBudgetBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		cap  uint64
	}{
		{"first frame minus one", zstdTestFrameCharge - 1},
		{"first frame exact", zstdTestFrameCharge},
		{"growth minus one", zstdTestFrameCharge + zstdHistoryPage - 1},
		{"growth exact", zstdTestFrameCharge + zstdHistoryPage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget := process.MustNewExecutionResourceBudget(tc.cap, tc.cap)
			proc, gen := zstdTestProcess(t, budget, 1)
			// Larger, smaller and equal windows all round to one page.
			first := zstdTestRawFrame(0, "first")
			second := zstdTestRawFrame(1, "second")
			third := zstdTestRawFrame(0, "third")
			fourth := zstdTestRawFrame(1, "fourth")
			raw := bytes.Join([][]byte{first, second, third, fourth}, nil)
			src := &zstdTestSource{Reader: bytes.NewReader(raw), maxRead: 2}
			r := NewZstdLoadReader(src, nil)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			err := r.Start(proc)
			require.Equal(t, len(raw)-6, src.Len(), "first admission must stop at the frame header")
			if tc.cap < zstdTestFrameCharge {
				requireZstdBudgetError(t, err)
				require.Zero(t, gen.Used())
				require.Zero(t, budget.AggregateUsed())
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, zstdTestFrameCharge, gen.Used())
			read := func(want string) {
				out := make([]byte, len(want))
				n, err := r.Read(out)
				require.NoError(t, err)
				require.Equal(t, len(out), n)
				require.Equal(t, want, string(out))
			}
			read("first")
			if tc.cap < zstdTestFrameCharge+zstdHistoryPage {
				n, err := r.Read(make([]byte, 8))
				require.Zero(t, n)
				requireZstdBudgetError(t, err)
				require.Equal(t, len(second)+len(third)+len(fourth)-6, src.Len(), "growth admission must stop at the next header")
				require.EqualValues(t, zstdTestFrameCharge, gen.Used())
			} else {
				read("second")
				require.Equal(t, tc.cap, gen.Used(), "both history allocations remain charged through the frame")
				read("third")
				require.EqualValues(t, zstdTestFrameCharge, gen.Used())
				read("fourth")
				require.EqualValues(t, zstdTestFrameCharge, gen.Used())
				require.Equal(t, tc.cap, gen.Peak())
				n, err := r.Read(make([]byte, 1))
				require.Zero(t, n)
				require.ErrorIs(t, err, io.EOF)
			}
			require.NoError(t, r.Close())
			require.Equal(t, 1, src.closes)
			require.Zero(t, gen.Used())
			require.Zero(t, budget.AggregateUsed())
		})
	}
}

func TestZstdLoadFraming(t *testing.T) {
	proc, gen := zstdTestProcess(t, process.MustNewExecutionResourceBudget(16<<20, 16<<20), 1)
	compressed := compressWith(t, tree.ZSTD, []byte(strings.Repeat("compressed,record\n", 200)))
	skippable := []byte{0x5f, 0x2a, 0x4d, 0x18, 4, 0, 0, 0, 0x28, 0xb5, 0x2f, 0xfd}
	rle := []byte{0x28, 0xb5, 0x2f, 0xfd, 0, 0, 5<<3 | 3, 0, 0, 'x'}
	empty := zstdTestRawFrame(0, "")
	rawFrame := zstdTestRawFrame(0, "raw")
	corrupt := bytes.Clone(compressed)
	corrupt[len(corrupt)-1] ^= 1
	for _, tc := range []struct {
		name    string
		input   []byte
		want    string
		wantErr error
		trunc   bool
	}{
		{name: "empty"},
		{name: "skipped only", input: skippable},
		{name: "raw RLE and compressed", input: bytes.Join([][]byte{skippable, empty, rawFrame, rle, skippable, compressed, skippable}, nil), want: "rawxxxxx" + strings.Repeat("compressed,record\n", 200)},
		{name: "partial first magic", input: rawFrame[:1], trunc: true},
		{name: "first magic without descriptor", input: rawFrame[:4], trunc: true},
		{name: "partial next magic", input: append(bytes.Clone(rawFrame), rawFrame[:3]...), trunc: true},
		{name: "next descriptor truncated", input: append(bytes.Clone(rawFrame), rawFrame[:5]...), trunc: true},
		{name: "partial block header", input: rawFrame[:8], trunc: true},
		{name: "partial block payload", input: rawFrame[:len(rawFrame)-1], trunc: true},
		{name: "partial checksum", input: compressed[:len(compressed)-1], trunc: true},
		{name: "partial skippable length", input: skippable[:6], trunc: true},
		{name: "partial skipped payload", input: skippable[:len(skippable)-1], trunc: true},
		{name: "checksum mismatch", input: corrupt, wantErr: zstd.ErrCRCMismatch},
		{name: "bad magic", input: []byte("bad!"), wantErr: zstd.ErrMagicMismatch},
		{name: "oversized window", input: zstdTestRawFrame(0xff, ""), wantErr: zstd.ErrWindowSizeExceeded},
		{name: "dictionary 18-byte header", input: []byte{0x28, 0xb5, 0x2f, 0xfd, 0xc3, 0, 1, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0}, wantErr: zstd.ErrUnknownDictionary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := bytes.NewReader(tc.input)
			r := NewZstdLoadReader(&zstdTestSource{Reader: input, maxRead: 1}, nil)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			err := r.Start(proc)
			var got []byte
			if err == nil {
				got, err = io.ReadAll(r)
			}
			if tc.trunc {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
				require.ErrorContains(t, err, "truncated")
			} else {
				require.ErrorIs(t, err, tc.wantErr)
				if tc.wantErr == nil {
					require.Equal(t, tc.want, string(got))
					control, err := getUnCompressReader(t.Context(), tree.ZSTD, "", io.NopCloser(bytes.NewReader(tc.input)))
					require.NoError(t, err)
					defer control.Close()
					baseline, err := io.ReadAll(control)
					require.NoError(t, err)
					require.Equal(t, baseline, got)
				}
			}
			require.NoError(t, r.Close())
			require.Zero(t, gen.Used())
		})
	}
}

func TestZstdLoadTerminalSourceError(t *testing.T) {
	first := zstdTestRawFrame(0, "prefix")
	compressed := compressWith(t, tree.ZSTD, []byte("compressed"))
	sourceErr := errors.New("terminal input error")
	closeErr := errors.New("input close error")
	budget := process.MustNewExecutionResourceBudget(16<<20, 16<<20)
	proc, gen := zstdTestProcess(t, budget, 1)
	for _, tc := range []struct {
		name string
		data []byte
		want string
	}{
		{"first header", first[:6], ""},
		{"next header", append(bytes.Clone(first), first[:6]...), "prefix"},
		{"payload", first, "prefix"},
		{"checksum", compressed, "compressed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &zstdTestSource{Reader: bytes.NewReader(tc.data), terminal: sourceErr, closeErr: closeErr}
			r := NewZstdLoadReader(src, nil)
			t.Cleanup(func() { _ = r.Close() })
			var got []byte
			err := r.Start(proc)
			if err == nil {
				got, err = io.ReadAll(r)
			}
			require.ErrorIs(t, err, sourceErr)
			require.Equal(t, tc.want, string(got))
			require.ErrorIs(t, r.Close(), closeErr)
			require.NoError(t, r.Close())
			require.Equal(t, 1, src.closes)
			require.Zero(t, gen.Used())
			require.Zero(t, budget.AggregateUsed())
		})
	}
}

func TestZstdLoadSharedBudget(t *testing.T) {
	for _, sameQuery := range []bool{true, false} {
		name := "same CN"
		if sameQuery {
			name = "same query"
		}
		t.Run(name, func(t *testing.T) {
			const accounted = 1024
			capacity := uint64(2*zstdTestFrameCharge + accounted - 1)
			budget := process.MustNewExecutionResourceBudget(capacity, capacity)
			proc, gen := zstdTestProcess(t, budget, 1)
			child := &process.Process{Ctx: proc.Ctx, Base: proc.Base}
			if !sameQuery {
				child, _ = zstdTestProcess(t, budget, 2)
			}
			require.NoError(t, gen.AcquireAllocationCapacity(accounted))
			t.Cleanup(func() { gen.ReleaseAllocationCapacity(accounted) })
			first := NewZstdLoadReader(io.NopCloser(bytes.NewReader(zstdTestRawFrame(0, "row"))), nil)
			t.Cleanup(func() { require.NoError(t, first.Close()) })
			require.NoError(t, first.Start(proc))
			second := NewZstdLoadReader(io.NopCloser(bytes.NewReader(zstdTestRawFrame(0, "row"))), nil)
			t.Cleanup(func() { require.NoError(t, second.Close()) })
			requireZstdBudgetError(t, second.Start(child))
			require.EqualValues(t, accounted+zstdTestFrameCharge, budget.AggregateUsed())
			require.NoError(t, first.Close())
			reopened := NewZstdLoadReader(io.NopCloser(bytes.NewReader(zstdTestRawFrame(0, "row"))), nil)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			require.NoError(t, reopened.Start(child))
			require.EqualValues(t, accounted+zstdTestFrameCharge, budget.AggregateUsed())
			require.NoError(t, reopened.Close())
			require.EqualValues(t, accounted, budget.AggregateUsed())

			// Hold both results until both decisions complete. Their ordering
			// does not matter, and neither can spend the other's reservation.
			start := make(chan struct{})
			result := make(chan error, 2)
			for _, contender := range []*process.Process{proc, child} {
				reader := NewZstdLoadReader(io.NopCloser(bytes.NewReader(zstdTestRawFrame(0, "row"))), nil)
				t.Cleanup(func() { require.NoError(t, reader.Close()) })
				go func() {
					<-start
					result <- reader.Start(contender)
				}()
			}
			close(start)
			firstErr, secondErr := <-result, <-result
			if firstErr != nil {
				firstErr, secondErr = secondErr, firstErr
			}
			require.NoError(t, firstErr)
			requireZstdBudgetError(t, secondErr)
			require.EqualValues(t, accounted+zstdTestFrameCharge, budget.AggregateUsed())
		})
	}
}

func TestZstdLoadCancelAroundAdmission(t *testing.T) {
	for _, phase := range []string{"first header", "before growth", "after growth success", "after growth refusal"} {
		t.Run(phase, func(t *testing.T) {
			capacity := uint64(2 * zstdTestFrameCharge)
			if phase == "after growth refusal" {
				capacity = zstdTestFrameCharge
			}
			budget := process.MustNewExecutionResourceBudget(capacity, capacity)
			proc, gen := zstdTestProcess(t, budget, 1)
			ctx, cancel := context.WithCancel(proc.Ctx)
			defer cancel()
			proc.Ctx = ctx

			first := zstdTestRawFrame(0, "one")
			second := zstdTestRawFrame(8, "two")
			src := &zstdTestSource{Reader: bytes.NewReader(append(bytes.Clone(first), second...))}
			if phase == "first header" {
				src.Reader.Reset(first[:6])
				src.onEnd = cancel
			} else if phase == "before growth" {
				src.Reader.Reset(append(bytes.Clone(first), second[:6]...))
				src.onEnd = cancel
			}
			r := NewZstdLoadReader(src, nil)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			err := r.Start(proc)
			if phase == "first header" {
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, budget.AggregateUsed())
				return
			}
			require.NoError(t, err)
			admit := r.input.admit
			called := false
			r.input.admit = func(bytes uint64) (*process.ExecutionTransientMemoryReservation, error) {
				called = true
				token, err := admit(bytes)
				cancel()
				return token, err
			}
			got := make([]byte, 3)
			_, err = r.Read(got)
			require.NoError(t, err)
			require.Equal(t, "one", string(got))
			_, err = r.Read(got)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, phase != "before growth", called)
			require.EqualValues(t, zstdTestFrameCharge, gen.Used())
			require.NoError(t, r.Close())
			require.Zero(t, gen.Used())
			require.Zero(t, budget.AggregateUsed())
		})
	}
}
