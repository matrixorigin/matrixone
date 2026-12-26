// Copyright 2022 Matrix Origin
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
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIOEntriesReader(t *testing.T) {
	ctx := context.Background()

	entries := []IOEntry{
		{
			Offset: 0,
			Size:   1,
			Data:   []byte("a"),
		},
	}
	assert.Nil(t, iotest.TestReader(newIOEntriesReader(ctx, entries), []byte("a")))

	entries = []IOEntry{
		{
			Offset: 1,
			Size:   1,
			Data:   []byte("a"),
		},
	}
	assert.Nil(t, iotest.TestReader(newIOEntriesReader(ctx, entries), []byte("\x00a")))

	entries = []IOEntry{
		{
			Offset: 0,
			Size:   1024,
			Data:   bytes.Repeat([]byte("a"), 1024),
		},
	}
	assert.Nil(t, iotest.TestReader(newIOEntriesReader(ctx, entries), bytes.Repeat([]byte("a"), 1024)))

	entries = []IOEntry{
		{
			Size:           -1,
			ReaderForWrite: bytes.NewReader([]byte("abc")),
		},
	}
	assert.Nil(t, iotest.TestReader(newIOEntriesReader(ctx, entries), []byte("abc")))

}

func TestIOEntriesReaderSnapshotsWriteSources(t *testing.T) {
	entries := []IOEntry{
		{Offset: 1, Size: 3, Data: []byte("abc")},
		{Offset: 5, Size: 2, ReaderForWrite: strings.NewReader("def")},
		{Offset: 7, Size: -1, ReaderForWrite: strings.NewReader("gh")},
	}
	r := newIOEntriesReader(t.Context(), entries)
	first := make([]byte, 2)
	_, err := io.ReadFull(r, first)
	require.NoError(t, err)
	require.Equal(t, []byte{0, 'a'}, first)
	require.Equal(t, int64(1), entries[0].Offset)
	require.Equal(t, int64(3), entries[0].Size)
	require.Equal(t, "abc", string(entries[0].Data))

	// A caller can reuse the descriptors while the original sources stay valid.
	clear(entries)
	rest, err := io.ReadAll(iotest.OneByteReader(r))
	require.NoError(t, err)
	require.Equal(t, "bc\x00degh", string(rest))
}

func TestIOEntriesReaderContinuesAfterUnknownLengthStream(t *testing.T) {
	for _, tc := range []struct {
		name string
		src  io.Reader
	}{
		{"separate EOF", strings.NewReader("a")},
		{"EOF with data", iotest.DataErrReader(strings.NewReader("a"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newIOEntriesReader(t.Context(), []IOEntry{
				{Size: -1, ReaderForWrite: tc.src},
				{Offset: 2, Size: 3, Data: []byte("bcd")},
			})
			// The first buffer fills in the middle of the next entry.
			buf := make([]byte, 3)
			n, err := r.Read(buf)
			require.NoError(t, err)
			require.Equal(t, "a\x00b", string(buf[:n]))
			rest, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, "cd", string(rest))
		})
	}
}

func TestIOEntriesReaderRejectsEmptyBoundedSource(t *testing.T) {
	for _, bufSize := range []int{1, 3, 16} {
		t.Run(strconv.Itoa(bufSize), func(t *testing.T) {
			tail := strings.NewReader("Z")
			r := newIOEntriesReader(t.Context(), []IOEntry{
				{Size: -1, ReaderForWrite: strings.NewReader("abc")},
				{Offset: 3, Size: 2, ReaderForWrite: strings.NewReader("")},
				{Offset: 5, Size: 1, ReaderForWrite: tail},
			})
			_, err := io.CopyBuffer(struct{ io.Writer }{io.Discard}, r, make([]byte, bufSize))
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrSizeNotMatch), "%v", err)
			require.Equal(t, 1, tail.Len())
		})
	}
}

func TestIOEntriesReaderBoundedTerminalError(t *testing.T) {
	for _, terminal := range []error{io.EOF, io.ErrClosedPipe} {
		t.Run(terminal.Error(), func(t *testing.T) {
			src := io.MultiReader(strings.NewReader("x"), readerFunc(func(p []byte) (int, error) {
				return copy(p, "y"), terminal
			}))
			tail := strings.NewReader("Z")
			r := newIOEntriesReader(t.Context(), []IOEntry{
				{Size: 2, ReaderForWrite: src},
				{Offset: 2, Size: 1, ReaderForWrite: tail},
			})
			data, err := io.ReadAll(r)
			if terminal == io.EOF {
				require.NoError(t, err)
				require.Equal(t, "xyZ", string(data))
			} else {
				require.ErrorIs(t, err, terminal)
				require.Equal(t, 1, tail.Len())
			}
		})
	}
}

func TestMixedWriteDoesNotPublishTruncatedFile(t *testing.T) {
	ctx := t.Context()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	v := IOVector{FilePath: "item", Entries: []IOEntry{
		{Size: -1, ReaderForWrite: strings.NewReader("abc")},
		{Offset: 3, Size: 2, ReaderForWrite: strings.NewReader("")},
		{Offset: 5, Size: 1, Data: []byte("Z")},
	}}
	err = fs.Write(ctx, v)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrSizeNotMatch), "%v", err)
	_, err = fs.StatFile(ctx, v.FilePath)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
}

func TestReadToWriterPreservesFinalSourceError(t *testing.T) {
	sentinel := errors.New("invalid source checksum")
	var out bytes.Buffer
	e := IOEntry{Size: 3, WriterForRead: &out, ToCacheData: exactReadTestDecoder(3)}
	src := readerFunc(func(p []byte) (int, error) { return copy(p, "abc"), sentinel })
	err := e.readToWriter(t.Context(), src, DefaultCacheDataAllocator(), "object")
	assert.ErrorIs(t, err, sentinel)
	assert.Equal(t, "abc", out.String())
	assert.Nil(t, e.CachedData)
}

func TestReadAtMostEntry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		size      int64
		atMost    bool
		sourceErr error
		want      string
		wantErr   error
	}{
		{name: "bounded", size: 2, atMost: true, want: "ab"},
		{name: "short at most", size: 5, atMost: true, want: "abc"},
		{name: "short exact", size: 5, want: "abc", wantErr: io.ErrUnexpectedEOF},
		{name: "unbounded", size: -1, atMost: true, want: "abc"},
		{name: "source truncated", size: 5, atMost: true, sourceErr: io.ErrUnexpectedEOF, want: "abc", wantErr: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r io.ReadCloser
			entry := IOEntry{Size: tc.size, ReadCloserForRead: &r}
			if tc.atMost {
				entry = ReadAtMostEntry(0, tc.size, &r)
			}
			var src io.Reader = strings.NewReader("abc")
			if tc.sourceErr != nil {
				src = io.MultiReader(src, readerFunc(func([]byte) (int, error) { return 0, tc.sourceErr }))
			}
			entry.setReadCloser(t.Context(), io.NopCloser(src), DefaultCacheDataAllocator())
			got, err := io.ReadAll(r)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.want, string(got))
			require.NoError(t, r.Close())
		})
	}
}

func TestReadAtMostEntryPreservesCloseError(t *testing.T) {
	closeErr := errors.New("close failed")
	closes := 0
	var r io.ReadCloser
	entry := ReadAtMostEntry(0, 5, &r)
	entry.setReadCloser(t.Context(), &readCloser{
		r: strings.NewReader("abc"),
		closeFunc: func() error {
			closes++
			return closeErr
		},
	}, DefaultCacheDataAllocator())
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, "abc", string(got))
	require.ErrorIs(t, r.Close(), closeErr)
	require.ErrorIs(t, r.Close(), closeErr)
	require.Equal(t, 1, closes)
}

func TestReadFromBytesPreservesEmptyBuffer(t *testing.T) {
	backing := make([]byte, 4)
	for _, tc := range []struct {
		name    string
		initial []byte
	}{
		{name: "no buffer"},
		{name: "existing buffer", initial: backing[:0]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := IOEntry{Size: -1, Data: tc.initial}
			require.NoError(t, entry.readFromBytes(t.Context(), []byte{}, DefaultCacheDataAllocator()))
			require.NotNil(t, entry.Data)
			require.Empty(t, entry.Data)
			if tc.initial != nil {
				entry.Data[:1][0] = 42
				require.Equal(t, byte(42), backing[0])
			}
		})
	}
}

func TestMemoryFSReadAtMost(t *testing.T) {
	ctx := t.Context()
	fs, err := NewMemoryFS("memory", CacheConfig{}, nil)
	require.NoError(t, err)
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Entries: []IOEntry{{Size: 4, Data: []byte("abcd")}}}))
	for _, tc := range []struct {
		name         string
		offset, size int64
		want         string
	}{
		{"inside", 1, 2, "bc"},
		{"cross EOF", 1, 8, "bcd"},
		{"at EOF", 4, 8, ""},
		{"beyond EOF", 8, 8, ""},
		{"to EOF", 4, -1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r io.ReadCloser
			v := &IOVector{FilePath: "object", Entries: []IOEntry{ReadAtMostEntry(tc.offset, tc.size, &r)}}
			defer v.Release()
			require.NoError(t, fs.Read(ctx, v))
			got, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
			require.NoError(t, r.Close())
		})
	}
	// Unknown-length reads at EOF worked before the shared extent refactor.
	v := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 4, Size: -1}}}
	defer v.Release()
	require.NoError(t, fs.Read(ctx, v))
	require.Empty(t, v.Entries[0].Data)
}

func TestIOEntryString(t *testing.T) {
	entry := IOEntry{
		Size:   90,
		Offset: -1,
	}
	str := entry.String()
	if str != "IOEntry(offset = -1, size = 90)" {
		t.Fatalf("got %v", str)
	}
}

func TestReadFromBytesReaderCloseReleasesExtent(t *testing.T) {
	var reader io.ReadCloser
	entry := IOEntry{Size: 4, ReadCloserForRead: &reader}
	backing := bytes.Repeat([]byte("x"), 4<<20)
	require.NoError(t, entry.readFromBytes(t.Context(), backing[:4], DefaultCacheDataAllocator()))
	closeReader, ok := reader.(*bytesReadCloser)
	require.True(t, ok)
	source := closeReader.reader.Load()
	require.NotNil(t, source)
	require.Equal(t, int64(4), source.Size())
	_, ok = reader.(io.WriterTo)
	require.True(t, ok, "the bytes.Reader WriteTo fast path must be preserved")
	var got bytes.Buffer
	n, err := io.Copy(&got, reader)
	require.NoError(t, err)
	require.Equal(t, int64(4), n)
	require.Equal(t, "xxxx", got.String())
	require.NoError(t, reader.Close())
	require.Nil(t, closeReader.reader.Load(), "Close must release the backing slice")
	require.NoError(t, reader.Close())
	got.Reset()
	n, err = io.Copy(&got, reader)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Empty(t, got.String())
}

func BenchmarkIOEntriesReader(b *testing.B) {
	ctx := b.Context()
	for _, n := range []int{1, 256, 1024} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			entries := make([]IOEntry, n)
			data := []byte("x")
			for j := range entries {
				entries[j] = IOEntry{Offset: int64(j), Size: 1, Data: data}
			}
			b.ReportAllocs()
			for b.Loop() {
				r := newIOEntriesReader(ctx, entries)
				if len(r.entries) != n {
					b.Fatal("missing write entries")
				}
			}
		})
	}
}
