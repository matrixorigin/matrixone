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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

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

func TestReadS3Content(t *testing.T) {
	data := bytes.Repeat([]byte("content"), 64<<10)
	n := int64(len(data))
	for _, expected := range []int64{0, 1, n - 1, n, n + 1, maxReadBufferPrealloc + 1} {
		got, err := readS3Content(bytes.NewReader(data), expected, s3ReadPreallocBudget)
		require.NoError(t, err)
		require.Equal(t, data, got, "hint %d must not truncate or pad the response", expected)
	}
	// Even an in-range request may reach EOF almost immediately.
	got, err := readS3Content(bytes.NewReader(data[:3]), maxReadBufferPrealloc, s3ReadPreallocBudget)
	require.NoError(t, err)
	require.Equal(t, data[:3], got)
}

func TestReadS3ContentPreservesReadError(t *testing.T) {
	wantErr := errors.New("storage read failed")
	data := []byte("partial")
	for _, expected := range []int64{0, 4096} {
		got, err := readS3Content(&contentReadError{data: data, err: wantErr}, expected, s3ReadPreallocBudget)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, data, got)
	}
}

func TestReadS3ContentShortBody(t *testing.T) {
	// A large request can stall or fail after only a few packets.
	body := bytes.Repeat([]byte("x"), 4096)
	r := bytes.NewReader(body)
	src := readerFunc(func(p []byte) (int, error) {
		require.LessOrEqual(t, len(p), smallReadBuffer)
		return r.Read(p)
	})
	got, err := readS3Content(src, maxReadBufferPrealloc, s3ReadPreallocBudget)
	require.NoError(t, err)
	require.Equal(t, body, got)
	require.LessOrEqual(t, cap(got), smallReadBuffer)
}

func TestReadS3ContentPrefixBoundary(t *testing.T) {
	const expected = 1 << 20
	// The last prefix byte can arrive together with EOF or a storage error.
	// A second read would lose the first terminal result.
	body := bytes.Repeat([]byte("x"), expected/maxS3ReadAheadFactor)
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
		got, err := readS3Content(src, expected, s3ReadPreallocBudget)
		if terminal == io.EOF {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, terminal)
		}
		require.Equal(t, body, got)
	}
}

func TestReadS3ContentBudget(t *testing.T) {
	const expected = 128 << 10
	const capacity = expected + bytes.MinRead
	budget := semaphore.NewWeighted(capacity)
	body := bytes.Repeat([]byte("abc"), expected/3+7)
	// With no capacity, preserve the complete response, even
	// if the underlying reader exceeds the estimate or fails after the body.
	require.True(t, budget.TryAcquire(capacity))
	for _, terminal := range []error{io.EOF, io.ErrUnexpectedEOF} {
		input := io.MultiReader(bytes.NewReader(body), iotest.ErrReader(terminal))
		got, err := readS3Content(input, expected, budget)
		if terminal == io.EOF {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, terminal)
		}
		require.Equal(t, body, got)
	}
	budget.Release(capacity)
	// The reservation must still be held during the body read and released
	// on both normal completion and cancellation.
	for _, terminal := range []error{io.EOF, context.Canceled} {
		input := bytes.NewReader(body[:expected])
		src := readerFunc(func(p []byte) (int, error) {
			if input.Len() == 0 {
				require.False(t, budget.TryAcquire(capacity))
				return 0, terminal
			}
			return input.Read(p)
		})
		got, err := readS3Content(src, expected, budget)
		if terminal == io.EOF {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, terminal)
		}
		require.Equal(t, body[:expected], got)
		require.True(t, budget.TryAcquire(capacity))
		budget.Release(capacity)
	}
}

func TestReadS3ContentDelaysBudgetAdmission(t *testing.T) {
	const expected = (128 << 10) + 1
	const capacity = expected + bytes.MinRead
	budget := semaphore.NewWeighted(capacity)
	body := bytes.Repeat([]byte("x"), expected)
	// Split the response one byte before the rounded-up admission threshold.
	const prefix = expected / maxS3ReadAheadFactor
	input := io.MultiReader(
		bytes.NewReader(body[:prefix]),
		readerFunc(func(p []byte) (int, error) {
			require.True(t, budget.TryAcquire(capacity), "slow prefix consumed the budget")
			budget.Release(capacity)
			p[0] = body[prefix]
			return 1, io.EOF
		}),
		readerFunc(func(p []byte) (int, error) {
			require.False(t, budget.TryAcquire(capacity), "missing reservation after reaching threshold")
			return copy(p, body[prefix+1:]), io.EOF
		}),
	)
	got, err := readS3Content(input, expected, budget)
	require.NoError(t, err)
	require.Equal(t, body, got)
	require.True(t, budget.TryAcquire(capacity))
	budget.Release(capacity)
}

func BenchmarkReadS3Content(b *testing.B) {
	data := bytes.Repeat([]byte("content"), 512<<10)
	for _, tc := range []struct {
		name     string
		expected int64
	}{
		{"bounded", int64(len(data))},
		{"unknown", 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				got, err := readS3Content(bytes.NewReader(data), tc.expected, s3ReadPreallocBudget)
				if err != nil || len(got) != len(data) {
					b.Fatalf("got %d bytes, error %v", len(got), err)
				}
			}
		})
	}
}

type partialRangeStorage struct {
	dummyObjectStorage
	body []byte
}

func (s *partialRangeStorage) Read(_ context.Context, _ string, start, end *int64) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(s.body[*start:min(*end, int64(len(s.body)))])), nil
}

func TestS3ReadRetryAfterShortBatch(t *testing.T) {
	const size = 256 << 10
	ctx := t.Context()
	storage := &partialRangeStorage{body: bytes.Repeat([]byte("a"), size/2)}
	fs := &S3FS{name: "test", storage: storage}
	dst := make([]byte, 0, 4)
	v := IOVector{
		FilePath: "file", Policy: SkipAllCache,
		Entries: []IOEntry{
			{Size: 4, ToCacheData: CacheOriginalData},
			{Offset: 4, Size: 4, Data: dst},
			{Offset: 8, Size: 4, Data: make([]byte, 1), ToCacheData: CacheOriginalData},
			{Offset: 12, Size: size - 12},
		},
	}
	err := fs.Read(ctx, &v)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
	require.Equal(t, []byte("aaaa"), v.Entries[0].Data)
	require.NotNil(t, v.Entries[0].CachedData)
	require.Equal(t, []byte("aaaa"), v.Entries[2].Data)
	v.ReleaseReadResultOnError()
	require.Nil(t, v.Entries[0].Data, "a borrowed prefix must not pin the failed range")
	require.Nil(t, v.Entries[0].CachedData)
	require.Same(t, &dst[:4][0], &v.Entries[1].Data[0])
	require.NotNil(t, v.Entries[2].Data, "preserve the explicit raw request on retry")
	require.Zero(t, cap(v.Entries[2].Data), "detach the borrowed range even for an undersized destination")

	storage.body = bytes.Repeat([]byte("b"), size)
	require.NoError(t, fs.Read(ctx, &v))
	defer v.Release()
	require.Equal(t, []byte("bbbb"), v.Entries[0].CachedData.Bytes())
	require.Equal(t, []byte("bbbb"), v.Entries[2].CachedData.Bytes())
	require.Same(t, &dst[:4][0], &v.Entries[1].Data[0])
	for _, e := range v.Entries {
		require.Equal(t, storage.body[e.Offset:e.Offset+e.Size], e.Data)
	}
}

func TestS3ReadFailedBatchReaderCloseReleasesRange(t *testing.T) {
	const size = 16 << 20
	storage := &partialRangeStorage{body: bytes.Repeat([]byte("r"), size/4)}
	fs := &S3FS{name: "test", storage: storage}
	var reader io.ReadCloser
	v := IOVector{
		FilePath: "file",
		Policy:   SkipAllCache,
		Entries: []IOEntry{
			{Size: 4096},
			{Offset: 4096, Size: 4096, ReadCloserForRead: &reader},
			{Offset: 8192, Size: size - 8192},
		},
	}
	err := fs.Read(t.Context(), &v)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
	require.NotNil(t, reader)
	borrowedReader, ok := reader.(*bytesReadCloser)
	require.True(t, ok)
	source := borrowedReader.reader.Load()
	require.NotNil(t, source)
	require.Equal(t, int64(4096), source.Size())

	read := make([]byte, 1)
	n, err := reader.Read(read)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	v.ReleaseReadResultOnError()
	require.Nil(t, reader)
	require.Nil(t, borrowedReader.reader.Load(), "failed batch cleanup must clear the backing byte slice")
	require.NoError(t, borrowedReader.Close())
	_, err = borrowedReader.Read(read)
	require.ErrorIs(t, err, io.EOF)
}

func TestS3ReadReusesEntryAfterRelease(t *testing.T) {
	ctx := t.Context()
	storage := &partialRangeStorage{body: []byte("first")}
	fs := &S3FS{name: "test", storage: storage}
	v := IOVector{FilePath: "file", Policy: SkipAllCache, Entries: []IOEntry{{Size: 5}}}
	require.NoError(t, fs.Read(ctx, &v))
	v.Release()

	// No bytes are delivered to the new destination before the read fails.
	dst := []byte("reuse")
	v.Entries[0].Data = dst
	storage.body = nil
	err := fs.Read(ctx, &v)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
	v.ReleaseReadResultOnError()
	require.Equal(t, dst, v.Entries[0].Data)
	require.Same(t, &dst[0], &v.Entries[0].Data[0])
}
