//go:build darwin || linux

// Copyright 2026 Matrix Origin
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

package fileservice

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLocalETLFSClosesSynchronousReadsPerEntry(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	fs, err := NewLocalETLFS("etl", dir)
	require.NoError(t, err)
	defer fs.Close(ctx)
	path := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(path, []byte("abc"), 0600))

	// The final writer must be the only synchronous read holding the file.
	open := -1
	sink := writerFunc(func(p []byte) (int, error) {
		open = openFileDescriptorCountForPath(t, path)
		return 0, io.ErrClosedPipe
	})
	v := IOVector{FilePath: "file", Entries: []IOEntry{
		{Offset: 2, Size: 1},
		{Offset: 1, Size: 1, WriterForRead: io.Discard},
		{Size: 1, WriterForRead: sink},
	}}
	defer v.Release()
	require.ErrorIs(t, fs.Read(ctx, &v), io.ErrClosedPipe)
	require.Zero(t, openFileDescriptorCountForPath(t, path))
	require.Equal(t, 1, open)
}
