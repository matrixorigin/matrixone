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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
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
		got, err := readS3Content(bytes.NewReader(data), expected)
		require.NoError(t, err)
		require.Equal(t, data, got, "hint %d must not truncate or pad the response", expected)
	}
	// Even an in-range request may reach EOF almost immediately.
	got, err := readS3Content(bytes.NewReader(data[:3]), maxReadBufferPrealloc)
	require.NoError(t, err)
	require.Equal(t, data[:3], got)
}

func TestReadS3ContentPreservesReadError(t *testing.T) {
	wantErr := errors.New("storage read failed")
	data := []byte("partial")
	for _, expected := range []int64{0, 4096} {
		got, err := readS3Content(&contentReadError{data: data, err: wantErr}, expected)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, data, got)
	}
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
				got, err := readS3Content(bytes.NewReader(data), tc.expected)
				if err != nil || len(got) != len(data) {
					b.Fatalf("got %d bytes, error %v", len(got), err)
				}
			}
		})
	}
}
