// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fileservice

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func TestDiskCacheRetirementSurvivesRemovalFailure(t *testing.T) {
	ctx := t.Context()
	cacheDir, bucket := t.TempDir(), t.TempDir()
	newFS := func() *S3FS {
		f, err := NewS3FS(ctx, ObjectStorageArguments{Name: "review", Endpoint: "disk", Bucket: bucket},
			CacheConfig{DiskPath: &cacheDir, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil, false, false)
		require.NoError(t, err)
		t.Cleanup(func() { f.Close(context.Background()) })
		<-f.diskCache.load.done
		f.diskCache.prefetchRange = prefetchRangeConfig{}
		return f
	}
	f := newFS()
	write := func(data string) error {
		return f.Write(ctx, IOVector{FilePath: "obj", Policy: SkipDiskCacheWrites,
			Entries: []IOEntry{{Size: 3, Data: []byte(data)}}})
	}
	read := func(policy Policy) string {
		v := &IOVector{FilePath: "obj", Policy: policy | SkipMemoryCache | SkipFullFilePreloads, Entries: []IOEntry{{Size: 3}}}
		defer v.Release()
		require.NoError(t, f.Read(ctx, v))
		return string(v.Entries[0].Data)
	}
	require.NoError(t, write("old"))
	require.Equal(t, "old", read(0))
	f.diskCache.pub.flush(ctx)
	rangePath := f.diskCache.pathForIOEntry("obj", IOEntry{Size: 3})
	require.FileExists(t, rangePath)
	parent := filepath.Dir(rangePath)
	require.NoError(t, os.Chmod(parent, 0500))
	t.Cleanup(func() { require.NoError(t, os.Chmod(parent, 0700)) })
	if probe, err := os.OpenFile(filepath.Join(parent, "permission-probe"), os.O_CREATE|os.O_WRONLY, 0600); err == nil {
		require.NoError(t, probe.Close())
		require.NoError(t, os.Remove(probe.Name()))
		t.Skip("test user bypasses directory write permissions")
	}

	// Storage deletes successfully, but the asynchronous disk removal fails.
	require.NoError(t, f.Delete(ctx, "obj"))
	f.diskCache.pub.flush(ctx)
	require.FileExists(t, rangePath)
	require.True(t, f.diskCache.retirements.has(f.diskCache.objectKey("obj")))
	require.NoError(t, write("new"))
	require.Equal(t, "new", read(SkipDiskCacheWrites))
	require.Equal(t, "new", read(SkipAllCache))

	f.Close(context.Background())
	f = newFS()
	f.diskCache.pub.flush(ctx)
	require.FileExists(t, rangePath)
	require.Equal(t, "new", read(SkipDiskCacheWrites))
	// Old bytes must not become eligible again through startup reindexing.
	require.True(t, f.diskCache.retirements.has(f.diskCache.objectKey("obj")))

	// Restoring the filesystem and retrying cache cleanup recovers admission.
	require.NoError(t, os.Chmod(parent, 0700))
	require.NoError(t, f.diskCache.DeletePaths(ctx, []string{"obj"}))
	f.diskCache.pub.flush(ctx)
	require.False(t, f.diskCache.retirements.has(f.diskCache.objectKey("obj")))
	require.NoFileExists(t, rangePath)
	require.Equal(t, "new", read(0))
	f.diskCache.pub.flush(ctx)
	require.FileExists(t, rangePath)
	b, err := os.ReadFile(rangePath)
	require.NoError(t, err)
	require.Equal(t, "new", string(b))
}

func TestDiskCacheRetirementIntentFailureDoesNotMutateStorage(t *testing.T) {
	ctx := t.Context()
	cacheDir, bucket := t.TempDir(), t.TempDir()
	f, err := NewS3FS(ctx, ObjectStorageArguments{Name: "review", Endpoint: "disk", Bucket: bucket},
		CacheConfig{DiskPath: &cacheDir, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { f.Close(context.Background()) })
	<-f.diskCache.load.done
	require.NoError(t, f.Write(ctx, IOVector{FilePath: "obj", Policy: SkipDiskCacheWrites, Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}))
	require.NoError(t, f.diskCache.Update(ctx, &IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}, false))
	f.diskCache.pub.flush(ctx)
	require.NotEmpty(t, f.diskCache.ranges.of(f.diskCache.objectKey("obj")))
	dir := f.diskCache.retirements.dir
	require.NoError(t, os.Chmod(dir, 0500))
	t.Cleanup(func() { require.NoError(t, os.Chmod(dir, 0700)) })
	if probe, err := os.OpenFile(filepath.Join(dir, "permission-probe"), os.O_CREATE|os.O_WRONLY, 0600); err == nil {
		require.NoError(t, probe.Close())
		require.NoError(t, os.Remove(probe.Name()))
		t.Skip("test user bypasses directory write permissions")
	}
	require.ErrorIs(t, f.Delete(ctx, "obj"), os.ErrPermission)
	v := &IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{{Size: 3}}}
	t.Cleanup(v.Release)
	require.NoError(t, f.Read(ctx, v))
	require.Equal(t, "old", string(v.Entries[0].Data), "no delete can occur without durable retirement")
}
