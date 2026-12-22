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
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalETLFSListHidesUnpublishedWrites(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	fs, err := NewLocalETLFS("etl", dir)
	require.NoError(t, err)
	defer fs.Close(ctx)
	local, err := NewLocalFS(ctx, "local", dir, DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer local.Close(ctx)

	const userFile = ".tmp.mo-1.mofstemp"
	require.NoError(t, os.WriteFile(filepath.Join(dir, userFile), []byte("old"), 0600))
	w, err := fs.NewWriter(ctx, ".next")
	require.NoError(t, err)
	defer w.Close()
	_, err = io.WriteString(w, "next")
	require.NoError(t, err)

	// Both writers have staged files when Replace reads its input.
	src := readerFunc(func(buf []byte) (int, error) {
		entries, err := SortedList(fs.ListWithHidden(ctx, ""))
		require.NoError(t, err)
		require.Equal(t, []DirEntry{{Name: userFile, Size: 3}}, entries)
		return copy(buf, "x"), io.EOF
	})
	require.NoError(t, local.Replace(ctx, IOVector{
		FilePath: "data", Entries: []IOEntry{{Size: 1, ReaderForWrite: src}},
	}))
	require.NoError(t, w.Close())
	entries, err := SortedList(fs.ListWithHidden(ctx, ""))
	require.NoError(t, err)
	require.Len(t, entries, 3)
	require.Equal(t, DirEntry{Name: ".next", Size: 4}, entries[0])
}

func TestLocalETLFSListExplicitHiddenEntries(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "visible"), []byte("v"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".file"), []byte("hidden"), 0600))
	require.NoError(t, os.Mkdir(filepath.Join(dir, ".dir"), 0700))
	fs, err := NewLocalETLFS("etl", dir)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	entries, err := SortedList(fs.List(ctx, ""))
	require.NoError(t, err)
	require.Equal(t, []DirEntry{{Name: "visible", Size: 1}}, entries)
	entries, err = SortedList(fs.ListWithHidden(ctx, ""))
	require.NoError(t, err)
	require.Len(t, entries, 3)
	require.Equal(t, ".dir", entries[0].Name)
	require.True(t, entries[0].IsDir)
	require.Equal(t, DirEntry{Name: ".file", Size: 6}, entries[1])
	require.Equal(t, DirEntry{Name: "visible", Size: 1}, entries[2])
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = SortedList(fs.ListWithHidden(cancelled, ""))
	require.ErrorIs(t, err, context.Canceled)
}

func TestLocalETLFS(t *testing.T) {

	t.Run("file service", func(t *testing.T) {
		testFileService(t, 0, func(name string) FileService {
			dir := t.TempDir()
			fs, err := NewLocalETLFS(name, dir)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("mutable file service", func(t *testing.T) {
		testMutableFileService(t, func() MutableFileService {
			dir := t.TempDir()
			fs, err := NewLocalETLFS("etl", dir)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("symlink to dir", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()

		aPath := filepath.Join(dir, "a")
		err := os.Mkdir(aPath, 0755)
		assert.Nil(t, err)

		bPath := filepath.Join(dir, "b")
		err = os.Symlink(aPath, bPath)
		assert.Nil(t, err)

		filePathInA := filepath.Join(aPath, "foo")
		err = os.WriteFile(
			filePathInA,
			[]byte("foo"),
			0644,
		)
		assert.Nil(t, err)

		filePathInB := filepath.Join(bPath, "foo")
		fs, readPath, err := GetForETL(WithSQLFileAccess(ctx, "sys", "moadmin"), nil, filePathInB)
		assert.Nil(t, err)

		vec := IOVector{
			FilePath: readPath,
			Entries: []IOEntry{
				{
					Size: -1,
				},
			},
		}
		err = fs.Read(ctx, &vec)
		assert.Nil(t, err)
		assert.Equal(t, []byte("foo"), vec.Entries[0].Data)

		entries, err := SortedList(fs.List(ctx, ""))
		assert.Nil(t, err)
		assert.Equal(t, 1, len(entries))
		assert.Equal(t, "foo", entries[0].Name)

	})

	t.Run("deref symlink", func(t *testing.T) {
		dir := t.TempDir()

		aPath := filepath.Join(dir, "a")
		err := os.Mkdir(aPath, 0755)
		assert.Nil(t, err)

		bPath := filepath.Join(dir, "b")
		err = os.Symlink(aPath, bPath)
		assert.Nil(t, err)

		filePathInA := filepath.Join(aPath, "foo")
		err = os.WriteFile(
			filePathInA,
			[]byte("foo"),
			0644,
		)
		assert.Nil(t, err)

		fs, err := NewLocalETLFS("foo", dir)
		assert.Nil(t, err)

		ctx := context.Background()
		entries, err := SortedList(fs.List(ctx, ""))
		assert.Nil(t, err)
		assert.Equal(t, 2, len(entries))
		assert.True(t, entries[0].IsDir)
		assert.True(t, entries[1].IsDir)

	})

	t.Run("error in write", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fs, err := NewLocalETLFS(
			"test",
			t.TempDir(),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer fs.Close(ctx)

		err = fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					ReaderForWrite: errReader{},
					Size:           -1,
				},
				{
					ReaderForWrite: errReader{},
					Size:           -1,
				},
			},
		})

		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("got %v", err)
		}
	})

}

func TestLocalETLFSEmptyRootPath(t *testing.T) {
	fs, err := NewLocalETLFS(
		"test",
		"",
	)
	assert.Nil(t, err)
	assert.NotNil(t, fs)
}

func TestLocalETLFSWithBadSymlink(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	require.NoError(t, os.Symlink("missing", filepath.Join(dir, "foo")))
	fs, err := NewLocalETLFS("test", dir)
	require.NoError(t, err)
	defer fs.Close(ctx)
	entries, err := SortedList(fs.List(ctx, ""))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "foo", entries[0].Name)
	require.False(t, entries[0].IsDir)
}

func TestLocalETLFSSymlinkRootPath(t *testing.T) {
	// Test that NewLocalETLFS resolves symlinks in the rootPath
	ctx := context.Background()
	dir := t.TempDir()

	// Create a real directory
	realDir := filepath.Join(dir, "real")
	err := os.Mkdir(realDir, 0755)
	assert.Nil(t, err)

	// Create a symlink to the real directory
	symlinkDir := filepath.Join(dir, "symlink")
	err = os.Symlink(realDir, symlinkDir)
	assert.Nil(t, err)

	// Create a file in the real directory
	testFile := filepath.Join(realDir, "test.txt")
	err = os.WriteFile(testFile, []byte("test content"), 0644)
	assert.Nil(t, err)

	// Create LocalETLFS with the symlink path
	fs, err := NewLocalETLFS("test", symlinkDir)
	assert.Nil(t, err)

	// The rootPath should be resolved to the real directory
	realDirResolved, err := filepath.EvalSymlinks(realDir)
	assert.Nil(t, err)
	assert.Equal(t, realDirResolved, fs.rootPath)

	// List should work correctly
	entries, err := SortedList(fs.List(ctx, ""))
	assert.Nil(t, err)
	assert.Equal(t, 1, len(entries))
	assert.Equal(t, "test.txt", entries[0].Name)

	// Reading the file should work
	vec := IOVector{
		FilePath: "test.txt",
		Entries: []IOEntry{
			{
				Size: -1,
			},
		},
	}
	err = fs.Read(ctx, &vec)
	assert.Nil(t, err)
	assert.Equal(t, []byte("test content"), vec.Entries[0].Data)
}

func TestLoadFileRoot(t *testing.T) {
	ctx := WithSQLFileAccess(t.Context(), "sys", "moadmin")
	root := t.TempDir()
	inside := filepath.Join(root, "data.csv")
	outside := filepath.Join(t.TempDir(), "other.csv")
	for _, p := range []string{inside, outside} {
		require.NoError(t, os.WriteFile(p, []byte("1"), 0600))
	}
	_, _, err := GetForLoad(ctx, nil, outside, root)
	require.Error(t, err)
	_, _, err = GetForLoad(t.Context(), nil, inside, root)
	require.Error(t, err)
	fs, name, err := GetForLoad(ctx, nil, inside, root)
	require.NoError(t, err)
	defer fs.Close(ctx)
	_, err = fs.StatFile(ctx, name)
	require.NoError(t, err)
	r, err := fs.(*LocalETLFS).NewReader(ctx, name)
	require.NoError(t, err)
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, "1", string(data))
	require.NoError(t, r.Close())
	// Check containment again on the execution path after preflight.
	require.NoError(t, os.Remove(inside))
	require.NoError(t, os.Symlink(outside, inside))
	_, err = fs.(*LocalETLFS).NewReader(ctx, name)
	require.Error(t, err)
	_, err = fs.StatFile(ctx, name)
	require.Error(t, err)
	require.Error(t, fs.Read(ctx, &IOVector{FilePath: name, Entries: []IOEntry{{Size: 1}}}))
}
