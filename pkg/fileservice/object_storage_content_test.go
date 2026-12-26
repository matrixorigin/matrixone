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

package fileservice

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

// Exercise admission, body reads and cleanup through the same server as S3FS.
func readTestRange(t *testing.T, src io.Reader, expected int64) ([]byte, error) {
	t.Helper()
	g := newObjectStorageServer(openerStorage{open: func(context.Context, int64, int64) (io.ReadCloser, error) {
		return io.NopCloser(src), nil
	}}, 2)
	defer g.close()
	res, err := g.Do(t.Context(), rangeRead{key: "range", start: 17, end: 17 + expected})
	require.Zero(t, g.memoryInUse())
	require.Equal(t, int64(len(res.data)), res.n)
	return res.data, err
}

type contentReadError struct {
	data []byte
	err  error
}

func (r *contentReadError) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, r.err
}

func TestReadRangeContent(t *testing.T) {
	data := bytes.Repeat([]byte("content"), 64<<10)
	n := int64(len(data))
	for _, expected := range []int64{0, 1, n - 1, n, n + 1, maxRangePrealloc + 1} {
		got, err := readTestRange(t, bytes.NewReader(data), expected)
		require.NoError(t, err)
		require.Equal(t, data, got, "hint %d must not truncate or pad the response", expected)
	}
	// Even an in-range request may reach EOF almost immediately.
	got, err := readTestRange(t, bytes.NewReader(data[:3]), maxRangePrealloc)
	require.NoError(t, err)
	require.Equal(t, data[:3], got)
}

func TestReadRangeContentPreservesReadError(t *testing.T) {
	wantErr := errors.New("storage read failed")
	data := []byte("partial")
	for _, expected := range []int64{0, 4096} {
		got, err := readTestRange(t, &contentReadError{data: data, err: wantErr}, expected)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, data, got)
	}
}

func TestReadRangeContentShortBody(t *testing.T) {
	// A large request can stall or fail after only a few packets.
	const maxEarlyBuffer = 32 << 10
	body := bytes.Repeat([]byte("x"), 4096)
	r := bytes.NewReader(body)
	src := readerFunc(func(p []byte) (int, error) {
		require.LessOrEqual(t, len(p), maxEarlyBuffer)
		return r.Read(p)
	})
	got, err := readTestRange(t, src, maxRangePrealloc)
	require.NoError(t, err)
	require.Equal(t, body, got)
	require.LessOrEqual(t, cap(got), maxEarlyBuffer)
}

func TestReadRangeContentPrefixBoundary(t *testing.T) {
	const expected = 1 << 20
	// The last prefix byte can arrive together with EOF or a storage error.
	// A second read would lose the first terminal result.
	body := bytes.Repeat([]byte("x"), expected/8)
	for _, terminal := range []error{io.EOF, io.ErrUnexpectedEOF} {
		input := bytes.NewReader(body)
		src := readerFunc(func(p []byte) (int, error) {
			require.Positive(t, input.Len(), "read after terminal result")
			n, err := input.Read(p)
			if input.Len() == 0 {
				return n, terminal
			}
			return n, err
		})
		got, err := readTestRange(t, src, expected)
		if terminal == io.EOF {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, terminal)
		}
		require.Equal(t, body, got)
	}
}

func TestReadRangeContentAdmission(t *testing.T) {
	const size = 128 << 10
	const charge = size + bytes.MinRead
	for _, tc := range []struct {
		name   string
		class  requestClass
		budget int64
		inUse  int64
		want   int64
	}{
		{"foreground", foregroundRequest, charge, 0, charge},
		{"insufficient", foregroundRequest, charge - 1, 0, 0},
		{"background share", backgroundRequest, charge, 0, 0},
		{"background", backgroundRequest, 2 * charge, 0, charge},
		{"last process slot", foregroundRequest, charge, rangePreallocProcessLimit - charge, charge},
		{"process full", foregroundRequest, charge, rangePreallocProcessLimit, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Zero(t, rangePreallocBytes.Load())
			rangePreallocBytes.Add(tc.inUse)
			defer rangePreallocBytes.Add(-tc.inUse)
			ctx := t.Context()
			if tc.class == backgroundRequest {
				ctx = withBackgroundRequests(ctx)
			}
			var g *objectStorageServer
			var src io.Reader
			var received int
			g = newObjectStorageServer(openerStorage{open: func(context.Context, int64, int64) (io.ReadCloser, error) {
				return io.NopCloser(readerFunc(func(p []byte) (int, error) {
					var want int64
					if received >= size/8 {
						want = tc.want
					}
					require.Equal(t, want, g.memoryInUse()[tc.class])
					require.Equal(t, tc.inUse+want, rangePreallocBytes.Load())
					n, err := src.Read(p)
					received += n
					return n, err
				})), nil
			}}, 2)
			defer g.close()
			g.memoryLimit = tc.budget
			data := bytes.Repeat([]byte("x"), size)
			for _, terminal := range []error{nil, context.Canceled} {
				received = 0
				src = bytes.NewReader(data)
				if terminal != nil {
					src = io.MultiReader(src, iotest.ErrReader(terminal))
				}
				res, err := g.Do(ctx, rangeRead{key: "range", start: 17, end: 17 + size})
				require.ErrorIs(t, err, terminal)
				require.Equal(t, data, res.data)
				require.Zero(t, g.memoryInUse())
				require.Equal(t, tc.inUse, rangePreallocBytes.Load())
			}
		})
	}
}

// A stream write can use the remaining budget while a range is waiting
// for bytes. The range then has to finish without a speculative buffer.
func TestReadRangeContentLeavesRoomForWrite(t *testing.T) {
	const partSize = 64 << 10
	const expected = 32 << 10
	ctx := t.Context()
	payload := bytes.Repeat([]byte("a"), expected)
	src := bytes.NewReader(payload)
	var part *writePart
	var g *objectStorageServer
	g = newObjectStorageServer(openerStorage{open: func(context.Context, int64, int64) (io.ReadCloser, error) {
		return io.NopCloser(readerFunc(func(p []byte) (int, error) {
			if part == nil {
				var err error
				input := bytes.NewReader(make([]byte, partSize))
				part, err = readWritePart(ctx, g, input, partSize, defaultParallelMultipartPartSize)
				require.NoError(t, err)
				require.NotNil(t, part.buf, "a pending range forced an upload to disk")
			}
			require.Zero(t, rangePreallocBytes.Load())
			return src.Read(p)
		})), nil
	}}, 2)
	defer g.close()
	defer func() {
		part.release()
		require.Zero(t, g.memoryInUse())
	}()
	g.memoryLimit = partBufferCharge(partSize, defaultParallelMultipartPartSize)
	res, err := g.Do(ctx, rangeRead{key: "range", end: expected})
	require.NoError(t, err)
	require.Equal(t, payload, res.data)
	require.NotNil(t, part)
}
