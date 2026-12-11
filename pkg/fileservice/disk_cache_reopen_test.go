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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func openRestartCache(t *testing.T, source, root string) (*S3FS, func()) {
	t.Helper()
	args := ObjectStorageArguments{Name: "shared", Endpoint: "disk", Bucket: source}
	cfg := DisabledCacheConfig
	if root != "" {
		cfg = CacheConfig{DiskPath: &root, DiskCapacity: ptrTo[toml.ByteSize](1 << 20), MemoryCapacity: ptrTo[toml.ByteSize](DisableCacheCapacity)}
	}
	fs, err := NewS3FS(t.Context(), args, cfg, nil, false, false)
	require.NoError(t, err)
	closeFS := sync.OnceFunc(func() { fs.Close(context.Background()) })
	t.Cleanup(closeFS)
	fs.SetAsyncUpdate(false)
	return fs, closeFS
}

func restartCacheRead(t *testing.T, fs *S3FS, path string, policy Policy) (string, bool, error) {
	t.Helper()
	v := IOVector{FilePath: path, Policy: policy | SkipFullFilePreloads, Entries: []IOEntry{{Offset: 1, Size: 3}}}
	defer v.Release()
	err := fs.Read(t.Context(), &v)
	return string(v.Entries[0].Data), v.Entries[0].WasFromCache(), err
}

func TestDiskCacheReusesRetainedVolume(t *testing.T) {
	root, source := t.TempDir(), t.TempDir()
	writer, _ := openRestartCache(t, source, "")
	for _, key := range []string{"whole", "range"} {
		require.NoError(t, writer.Write(t.Context(), IOVector{FilePath: key, Entries: []IOEntry{{Data: []byte("01234"), Size: 5}}}))
	}
	// Seed the two independent 4.2.9 layouts. A whole-file hit must not mask a range miss.
	legacyRange := filepath.Join(root, "1-3range.mofscache")
	require.NoError(t, os.WriteFile(legacyRange, []byte("123"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "fullwhole.mofscache"), []byte("01234"), 0600))
	for i := 0; i < 3; i++ {
		fs, closeFS := openRestartCache(t, source, root)
		require.NotNil(t, fs.diskCache)
		select {
		case <-fs.diskCache.load.done:
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
		for j, key := range []string{"whole", "range", "range"} {
			got, hit, err := restartCacheRead(t, fs, key, 0)
			require.NoError(t, err)
			require.Equal(t, "123", got)
			require.Equal(t, !(i == 0 && j == 1), hit, "open=%d read=%d", i, j)
		}
		require.NoFileExists(t, legacyRange)
		closeFS()
	}
}

func TestDiskCachePeerMutationKnownIssue(t *testing.T) {
	if os.Getenv("MO_CHECK_PEER_DISK_CACHE") != "1" {
		t.Skip("opt-in same-spelling reproducer for https://github.com/matrixorigin/matrixone/issues/34367")
	}
	checkPeerMutation(t, "key", "key")
}

func TestDiskCacheAliasAfterPeerMutation(t *testing.T) {
	t.Run("alias_fill", func(t *testing.T) { checkPeerMutation(t, "./key", "key") })
	t.Run("alias_read", func(t *testing.T) { checkPeerMutation(t, "key", "shared:/dir/../key") })
}

func TestAliasCacheFillAndInvalidation(t *testing.T) {
	ctx := t.Context()
	fs, _ := openRestartCache(t, t.TempDir(), t.TempDir())
	const alias = "shared:/dir/../key"
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: alias, Entries: []IOEntry{{Size: 5, Data: []byte("abcde")}}}))
	require.NoFileExists(t, fs.diskCache.pathForFile("key"))
	require.NoError(t, fs.PrefetchFile(ctx, alias))
	require.NoFileExists(t, fs.diskCache.pathForFile("key"))
	require.NoError(t, fs.diskCache.SetFile(ctx, alias, func(context.Context) (io.ReadCloser, error) {
		t.Fatal("alias fill must not open its source")
		return nil, nil
	}))
	entry := IOEntry{Offset: 1, Size: 3, Data: []byte("old")}
	require.NoError(t, fs.diskCache.Update(ctx, &IOVector{FilePath: alias, Entries: []IOEntry{entry}}, false))
	require.NoFileExists(t, rangeFilePath(fs.diskCache.rangeDirectory("key"), entry))
	got, hit, err := restartCacheRead(t, fs, "key", 0)
	require.NoError(t, err)
	require.Equal(t, "bcd", got)
	require.False(t, hit)

	custom := new(publicationVectorCache)
	vec := IOVector{FilePath: alias, Entries: []IOEntry{{Offset: 1, Size: 3}}, Caches: []IOVectorCache{custom}}
	defer vec.Release()
	require.NoError(t, fs.diskCache.Read(ctx, &vec))
	require.False(t, vec.Entries[0].done)
	require.NoError(t, fs.ReadCache(ctx, &vec))
	require.False(t, vec.Entries[0].done)
	require.NoError(t, fs.Read(ctx, &vec))
	require.Equal(t, "bcd", string(vec.Entries[0].Data))
	require.Zero(t, custom.reads.Load())
	require.Zero(t, custom.updates.Load())

	require.NoError(t, fs.PrefetchFile(ctx, "key"))
	require.True(t, IsWholeObjectCached(fs, "key"))
	require.NoError(t, fs.Delete(ctx, alias))
	_, _, err = restartCacheRead(t, fs, "key", 0)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "got %v", err)
}

func checkPeerMutation(t *testing.T, warm, read string) {
	t.Helper()
	for _, state := range []string{"running", "restart"} {
		for _, operation := range []string{"delete", "recreate"} {
			t.Run(state+"/"+operation, func(t *testing.T) {
				source, root := t.TempDir(), t.TempDir()
				writer, _ := openRestartCache(t, source, "")
				reader, closeReader := openRestartCache(t, source, root)
				write := func(v string) {
					t.Helper()
					require.NoError(t, writer.Write(t.Context(), IOVector{FilePath: "key", Entries: []IOEntry{{Data: []byte(v), Size: int64(len(v))}}}))
				}
				write("abcde")
				for _, wantHit := range []bool{false, warm == "key"} {
					got, hit, err := restartCacheRead(t, reader, warm, 0)
					require.NoError(t, err)
					require.Equal(t, "bcd", got)
					require.Equal(t, wantHit, hit)
				}
				if state == "restart" {
					closeReader()
				}
				require.NoError(t, writer.Delete(t.Context(), "key"))
				if operation == "recreate" {
					write("uvwxy")
				}
				if state == "restart" {
					reader, _ = openRestartCache(t, source, root)
				}
				for _, p := range []Policy{SkipAllCache, 0} {
					got, _, err := restartCacheRead(t, reader, read, p)
					if operation == "delete" {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "policy=%v got=%q err=%v", p, got, err)
					} else {
						require.NoError(t, err)
						require.Equal(t, "vwx", got, "policy=%v", p)
					}
				}
			})
		}
	}
}

func TestClosedDiskCacheReaderCannotOpenReusedPath(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
	defer cancel()
	root := t.TempDir()

	first, err := NewDiskCache(ctx, root, func() int64 { return 1 << 20 }, nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { first.Close(context.Background()) })
	require.NoError(t, first.SetFile(ctx, "object", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("old")), nil
	}))

	opening, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	result := make(chan struct{})
	var readErr error
	read := IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3}}}
	defer read.Release()
	go func() {
		defer close(result)
		_, readErr = first.read(ctx, &read, false, func(context.Context, *IOEntry, string) error {
			close(opening)
			<-resume
			return nil
		})
	}()
	defer func() {
		unblock()
		<-result
	}()
	select {
	case <-opening:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	first.Close(ctx)
	require.NoError(t, ctx.Err())
	second, err := NewDiskCache(ctx, root, func() int64 { return 1 << 20 }, nil, false, nil, "")
	require.NoError(t, err)
	require.NotNil(t, second)
	t.Cleanup(func() { second.Close(context.Background()) })
	// Reuse the cache root while the old reader is paused.
	require.NoError(t, second.DeletePaths(ctx, []string{"object"}))
	require.NoError(t, second.SetFile(ctx, "object", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("new")), nil
	}))
	require.FileExists(t, second.pathForFile("object"))
	unblock()
	<-result
	require.NoError(t, readErr)
	require.False(t, read.Entries[0].done)
}
