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
	"context"
	"io"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/stretchr/testify/require"
)

func TestReaderAtWithIdentity(t *testing.T) {
	var calls int
	src := &readTestObjectStorage{open: func(_ context.Context, key string, from, to *int64, id *ObjectIdentity) (io.ReadCloser, error) {
		calls++
		if id == nil || id.VersionID != "" || id.ETag != "A" || key != "obj" {
			return nil, io.ErrUnexpectedEOF
		}
		if *from == 0 {
			return nil, ErrObjectChanged
		}
		return io.NopCloser(strings.NewReader("abcd"[*from:*to])), nil
	}}
	fs := &S3FS{name: "s", server: newObjectStorageServer(src, minRequestRoom), rawStorage: src}
	counters := new(perfcounter.CounterSet)
	ctx := perfcounter.WithCounterSet(t.Context(), counters)
	for _, tag := range []string{"", "*", "W/\"A\""} {
		_, err := fs.ReaderAtWithIdentity(ctx, "s:obj", ObjectIdentity{VersionID: "null", ETag: tag, Size: 4})
		require.Error(t, err)
	}
	reader, err := fs.ReaderAtWithIdentity(ctx, "s:obj", ObjectIdentity{VersionID: "null", ETag: "A", Size: 4})
	require.NoError(t, err)
	p := make([]byte, 4)
	n, err := reader.ReadAt(p, 2)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, "cd", string(p[:n]))
	_, err = reader.ReadAt(p, 4)
	require.ErrorIs(t, err, io.EOF)
	_, err = reader.ReadAt(p, -1)
	require.Error(t, err)
	_, err = reader.ReadAt(p, 0)
	require.ErrorIs(t, err, ErrObjectChanged)
	require.Equal(t, 2, calls)
	require.EqualValues(t, 2, counters.FileService.S3ReadSize.Load())
}

func TestReaderAtWithIdentityUsesVersionOnlyWithoutStrongETag(t *testing.T) {
	for _, tag := range []string{"", "*", " * ", `W/"abc"`, `"a", "b"`} {
		src := &readTestObjectStorage{open: func(_ context.Context, _ string, _, _ *int64, id *ObjectIdentity) (io.ReadCloser, error) {
			if id == nil || id.VersionID != "v1" {
				return nil, ErrObjectChanged
			}
			return io.NopCloser(strings.NewReader("x")), nil
		}}
		fs := &S3FS{name: "s", server: newObjectStorageServer(src, minRequestRoom), rawStorage: src}
		id := ObjectIdentity{VersionID: "v1", ETag: tag, Size: 1}
		reader, err := fs.ReaderAtWithIdentity(t.Context(), "s:obj", id)
		require.NoError(t, err)
		var b [1]byte
		_, err = reader.ReadAt(b[:], 0)
		require.NoError(t, err)
		require.Equal(t, byte('x'), b[0])
		id.VersionID = "null"
		_, err = fs.ReaderAtWithIdentity(t.Context(), "s:obj", id)
		require.Error(t, err)
	}
}
