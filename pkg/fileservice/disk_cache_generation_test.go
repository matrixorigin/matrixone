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
	"syscall"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func TestDiskCacheGenerationReopen(t *testing.T) {
	const object, old, newValue = "object", "abcdef", "uvwxyz"
	for _, name := range []string{"whole", "range"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
			defer cancel()
			source, cacheRoot := t.TempDir(), t.TempDir()
			config := CacheConfig{
				MemoryCapacity:            ptrTo[toml.ByteSize](DisableCacheCapacity),
				DiskPath:                  &cacheRoot,
				DiskCapacity:              ptrTo[toml.ByteSize](1 << 20),
				enableDiskCacheForLocalFS: true,
			}
			open := func() (*LocalFS, func()) {
				t.Helper()
				fs, err := NewLocalFS(ctx, "local", source, config, nil)
				require.NoError(t, err)
				require.NotNil(t, fs.diskCache)
				closeFS := sync.OnceFunc(func() {
					closeCtx, cancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
					defer cancel()
					fs.Close(closeCtx)
					require.NoError(t, closeCtx.Err())
				})
				t.Cleanup(closeFS)
				fs.SetAsyncUpdate(false)
				return fs, closeFS
			}
			write := func(fs *LocalFS, value string) {
				t.Helper()
				require.NoError(t, fs.Write(ctx, IOVector{FilePath: object,
					Entries: []IOEntry{{Size: int64(len(value)), Data: []byte(value)}}}))
			}
			entry := IOEntry{Offset: 1, Size: 3}
			read := func(fs *LocalFS, want string, diskHit bool) {
				t.Helper()
				v := IOVector{FilePath: object, Entries: []IOEntry{entry}}
				defer v.Release()
				err := fs.Read(ctx, &v)
				if want == "" {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "expected not found, got %v", err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, want, string(v.Entries[0].Data))
				require.Equal(t, diskHit, v.Entries[0].fromCache == fs.diskCache)
			}
			first, closeFirst := open()
			write(first, old)
			stalePath := rangeFilePath(first.diskCache.rangeDirectory(object), entry)
			if name == "whole" {
				stalePath = first.diskCache.pathForFile(object)
				require.NoError(t, first.diskCache.SetFile(ctx, object, func(ctx context.Context) (io.ReadCloser, error) {
					return first.NewReader(ctx, object)
				}))
			} else {
				read(first, "bcd", false)
			}
			read(first, "bcd", true)
			// A legacy co-located peer shares both the source and configured
			// cache root. It must serve I/O without using the owner's disk cache.
			peer, err := NewLocalFS(ctx, "peer", source, config, nil)
			require.NoError(t, err)
			t.Cleanup(func() { peer.Close(context.Background()) })
			require.Nil(t, peer.diskCache)
			read(peer, "bcd", false)
			closeFirst()
			require.NoError(t, peer.Delete(ctx, object))
			write(peer, newValue)
			second, closeSecond := open()
			read(second, "vwx", false) // no local clean-close proof covers a peer's replace
			if name == "whole" {
				require.NoError(t, second.diskCache.SetFile(ctx, object, func(ctx context.Context) (io.ReadCloser, error) {
					return second.NewReader(ctx, object)
				}))
			}
			read(second, "vwx", true)
			second.diskCache.removeFile = func(path string) error {
				if path == stalePath {
					return syscall.EACCES
				}
				return os.Remove(path)
			}
			require.ErrorIs(t, second.Delete(ctx, object), syscall.EACCES)
			require.FileExists(t, stalePath)
			require.NoFileExists(t, second.toNativeFilePath(object))
			read(second, "", false)
			closeSecond()
			require.FileExists(t, stalePath) // shutdown did not repair the failed unlink

			third, _ := open()
			read(third, "", false) // including the direct filename lookup before indexing
			write(third, newValue)
			read(third, "vwx", false)
			read(third, "vwx", true)
		})
	}
}

func TestS3DiskCacheReopenAfterPeerDelete(t *testing.T) {
	ctx := t.Context()
	args := ObjectStorageArguments{Name: "shared", Endpoint: "disk", Bucket: t.TempDir()}
	root, peerRoot := t.TempDir(), t.TempDir()
	open := func(path string) (*S3FS, func()) {
		t.Helper()
		fs, err := NewS3FS(ctx, args, CacheConfig{DiskPath: &path,
			DiskCapacity: ptrTo[toml.ByteSize](1 << 20), MemoryCapacity: ptrTo[toml.ByteSize](DisableCacheCapacity)}, nil, false, false)
		require.NoError(t, err)
		closeFS := sync.OnceFunc(func() { fs.Close(context.Background()) })
		t.Cleanup(closeFS)
		fs.SetAsyncUpdate(false)
		return fs, closeFS
	}
	owner, closeOwner := open(root)
	require.NotNil(t, owner.diskCache)
	other, _ := open(root) // released single-host launch config
	require.Nil(t, other.diskCache)
	require.NoError(t, other.Write(ctx, IOVector{FilePath: "key", Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}))
	for _, hit := range []bool{false, true} {
		v := IOVector{FilePath: "key", Entries: []IOEntry{{Size: 3}}}
		func() {
			defer v.Release()
			require.NoError(t, owner.Read(ctx, &v))
			require.Equal(t, "old", string(v.Entries[0].Data))
			require.Equal(t, hit, v.Entries[0].fromCache == owner.diskCache)
		}()
	}
	closeOwner()
	peer, _ := open(peerRoot)
	require.NotNil(t, peer.diskCache)
	require.NoError(t, peer.Delete(ctx, "key"))
	reopened, _ := open(root)
	require.NotNil(t, reopened.diskCache)
	v := IOVector{FilePath: "key", Entries: []IOEntry{{Size: 3}}}
	defer v.Release()
	require.True(t, moerr.IsMoErrCode(reopened.Read(ctx, &v), moerr.ErrFileNotFound))
}

func TestDiskCacheGenerationUnverifiedStartup(t *testing.T) {
	ctx := t.Context()
	for _, name := range []string{"dirty", "discard_slot_occupied"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			live := filepath.Join(root, diskCacheLive)
			require.NoError(t, os.Mkdir(live, 0755))
			stale := filepath.Join(live, "fullobject"+cacheFileSuffix)
			require.NoError(t, os.WriteFile(stale, []byte("old"), 0600))
			if name == "discard_slot_occupied" {
				discard := filepath.Join(root, diskCacheDiscarded)
				require.NoError(t, os.Mkdir(discard, 0755))
				require.NoError(t, os.WriteFile(filepath.Join(discard, "old"), nil, 0600))
			}
			config := CacheConfig{DiskPath: &root, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}
			cache, err := newFileServiceDiskCache(ctx, config, nil, "")
			require.NoError(t, err)
			if name == "discard_slot_occupied" {
				require.Nil(t, cache)
				require.FileExists(t, stale) // disabled, not accidentally served or destroyed
				return
			}
			require.NotNil(t, cache)
			t.Cleanup(func() { cache.Close(context.Background()) })
			require.NoFileExists(t, stale)
			other, err := newFileServiceDiskCache(ctx, config, nil, "")
			require.NoError(t, err) // live container retains the cache; peer bypasses it
			require.Nil(t, other)
		})
	}
}

func TestDiskCacheGenerationCloseKeepsLeaseWhileMutationDrains(t *testing.T) {
	root := t.TempDir()
	config := CacheConfig{DiskPath: &root, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}
	ctx := t.Context()
	cache, err := newFileServiceDiskCache(ctx, config, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(context.Background()) })

	finish, err := cache.beginSourceMutation()
	require.NoError(t, err)
	done := sync.OnceFunc(finish)
	defer done()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	cache.Close(canceled)
	_, err = cache.beginSourceMutation()
	require.Error(t, err)
	second, err := newFileServiceDiskCache(ctx, config, nil, "")
	require.NoError(t, err)
	require.Nil(t, second)

	done()
	closeCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Close(closeCtx)
	require.NoError(t, closeCtx.Err())
	second, err = newFileServiceDiskCache(ctx, config, nil, "")
	require.NoError(t, err)
	require.NotNil(t, second)
	t.Cleanup(func() { second.Close(context.Background()) })
}

func TestDiskCacheGenerationReadCannotOpenReusedPath(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
	defer cancel()
	root := t.TempDir()
	config := CacheConfig{DiskPath: &root, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}
	first, err := newFileServiceDiskCache(ctx, config, nil, "")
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
	second, err := newFileServiceDiskCache(ctx, config, nil, "")
	require.NoError(t, err)
	require.NotNil(t, second)
	t.Cleanup(func() { second.Close(context.Background()) })
	// Repopulate the new cold generation while the old reader is paused.
	require.NoError(t, second.SetFile(ctx, "object", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("new")), nil
	}))
	require.FileExists(t, second.pathForFile("object"))
	unblock()
	<-result
	require.NoError(t, readErr)
	require.False(t, read.Entries[0].done)
}
