// Copyright 2024 Matrix Origin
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
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

type failingObjectReader struct {
	err error
}

type dataAndInvalidReader struct{}

func (dataAndInvalidReader) Read(p []byte) (int, error) {
	p[0] = 'x'
	return 1, syscall.EINVAL
}

func TestDiskObjectStorage(t *testing.T) {
	ctx := context.Background()

	testFileService(t, 0, func(name string) FileService {
		dir := t.TempDir()
		fs, err := NewS3FS(
			ctx,
			ObjectStorageArguments{
				Name:     name,
				Endpoint: "disk",
				Bucket:   dir,
			},
			DisabledCacheConfig,
			//CacheConfig{
			//	MemoryCapacity: ptrTo(toml.ByteSize(1 << 30)),
			//	DiskPath:       ptrTo(diskCacheDir),
			//	DiskCapacity:   ptrTo(toml.ByteSize(1 << 30)),
			//},
			nil,
			false,
			true,
		)
		if err != nil {
			t.Fatal(err)
		}
		return fs
	})
}

func (r failingObjectReader) Read([]byte) (int, error) {
	return 0, r.err
}

func TestDiskObjectReaderInvalidReadAtEOF(t *testing.T) {
	root := t.TempDir()
	objectPath := filepath.Join(root, "object")
	require.NoError(t, os.WriteFile(objectPath, []byte("abcd"), 0644))

	for _, tc := range []struct {
		name   string
		offset int64
		err    error
		want   error
	}{
		{name: "at EOF", offset: 4, err: syscall.EINVAL, want: io.EOF},
		{name: "past EOF", offset: 5, err: syscall.EINVAL, want: io.EOF},
		{name: "inside file", offset: 3, err: syscall.EINVAL, want: syscall.EINVAL},
		{name: "other error", offset: 5, err: syscall.EIO, want: syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := os.Open(objectPath)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, f.Close()) })
			_, err = f.Seek(tc.offset, io.SeekStart)
			require.NoError(t, err)
			reader := &diskObjectReader{reader: failingObjectReader{err: tc.err}, file: f}
			n, err := reader.Read(make([]byte, 8))
			require.Zero(t, n)
			require.ErrorIs(t, err, tc.want)
		})
	}

	t.Run("opened file is replaced", func(t *testing.T) {
		replacedPath := filepath.Join(t.TempDir(), "object")
		require.NoError(t, os.WriteFile(replacedPath, []byte("abcd"), 0644))
		f, err := os.Open(replacedPath)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, f.Close()) })
		_, err = f.Seek(5, io.SeekStart)
		require.NoError(t, err)
		require.NoError(t, os.Rename(replacedPath, replacedPath+".old"))
		require.NoError(t, os.WriteFile(replacedPath, []byte("replacement"), 0644))
		reader := &diskObjectReader{reader: failingObjectReader{err: syscall.EINVAL}, file: f}
		n, err := reader.Read(make([]byte, 8))
		require.Zero(t, n)
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("position after previous read", func(t *testing.T) {
		f, err := os.Open(objectPath)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, f.Close()) })
		_, err = f.Seek(3, io.SeekStart)
		require.NoError(t, err)
		reader := &diskObjectReader{reader: io.MultiReader(f, failingObjectReader{err: syscall.EINVAL}), file: f}
		buf := make([]byte, 1)
		n, err := reader.Read(buf)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, byte('d'), buf[0])
		n, err = reader.Read(buf)
		require.Zero(t, n)
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("closed file", func(t *testing.T) {
		f, err := os.Open(objectPath)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		reader := &diskObjectReader{reader: failingObjectReader{err: syscall.EINVAL}, file: f}
		n, err := reader.Read(make([]byte, 8))
		require.Zero(t, n)
		require.ErrorIs(t, err, syscall.EINVAL)
	})

	t.Run("non-regular file", func(t *testing.T) {
		f, err := os.Open(os.DevNull)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, f.Close()) })
		info, err := f.Stat()
		require.NoError(t, err)
		require.False(t, info.Mode().IsRegular())
		pos, err := f.Seek(0, io.SeekCurrent)
		require.NoError(t, err)
		require.GreaterOrEqual(t, pos, info.Size())
		reader := &diskObjectReader{reader: failingObjectReader{err: syscall.EINVAL}, file: f}
		n, err := reader.Read(make([]byte, 8))
		require.Zero(t, n)
		require.ErrorIs(t, err, syscall.EINVAL)
	})

	t.Run("bytes with error", func(t *testing.T) {
		f, err := os.Open(objectPath)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, f.Close()) })
		_, err = f.Seek(5, io.SeekStart)
		require.NoError(t, err)
		reader := &diskObjectReader{reader: dataAndInvalidReader{}, file: f}
		buf := make([]byte, 8)
		n, err := reader.Read(buf)
		require.Equal(t, 1, n)
		require.Equal(t, byte('x'), buf[0])
		require.ErrorIs(t, err, syscall.EINVAL)
	})
}

func TestDiskObjectStorageWriteFailureRemovesTempFile(t *testing.T) {
	root := t.TempDir()
	storage := &diskObjectStorage{path: root}
	readErr := errors.New("read failed")

	err := storage.Write(context.Background(), "nested/object", failingObjectReader{err: readErr}, nil, nil)
	require.ErrorIs(t, err, readErr)

	tempFiles, err := filepath.Glob(filepath.Join(root, "*.mofstemp"))
	require.NoError(t, err)
	require.Empty(t, tempFiles)
	_, err = os.Stat(filepath.Join(root, "nested", "object"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskObjectStorageSizeMismatchRemovesTempFile(t *testing.T) {
	root := t.TempDir()
	storage := &diskObjectStorage{path: root}

	err := storage.Write(context.Background(), "object", strings.NewReader(""), ptrTo[int64](1), nil)
	require.Error(t, err)

	tempFiles, globErr := filepath.Glob(filepath.Join(root, "*.mofstemp"))
	require.NoError(t, globErr)
	require.Empty(t, tempFiles)
}

func TestDiskObjectStorageDeleteReturnsRemovalError(t *testing.T) {
	root := t.TempDir()
	storage := &diskObjectStorage{path: root}
	objectDir := filepath.Join(root, "object")
	require.NoError(t, os.Mkdir(objectDir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(objectDir, "child"), []byte("data"), 0644))
	laterObject := filepath.Join(root, "later")
	require.NoError(t, os.WriteFile(laterObject, []byte("data"), 0644))

	err := storage.Delete(context.Background(), "object", "later")
	require.Error(t, err)
	_, err = os.Stat(laterObject)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, storage.Delete(context.Background(), "missing"))
	_, err = os.Stat(filepath.Join(objectDir, "child"))
	require.NoError(t, err)
}
