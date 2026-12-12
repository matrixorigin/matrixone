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

package ivfflat

import (
	"context"
	"io"
	"path/filepath"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// blockList is a RelData of blocks.
type blockList struct {
	engine.RelData
	blocks []objectio.BlockInfo
}

func (b *blockList) DataCnt() int                          { return len(b.blocks) }
func (b *blockList) GetBlockInfo(i int) objectio.BlockInfo { return b.blocks[i] }

func TestOversizedEntriesUseDiskCache(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	diskPath := filepath.Join(dir, "disk-cache")
	disk, index := toml.ByteSize(64<<20), toml.ByteSize(1<<20)
	var counts perfcounter.CounterSet
	fs, err := fileservice.NewS3FS(ctx, fileservice.ObjectStorageArguments{
		Name: defines.SharedFileServiceName, Endpoint: "disk", Bucket: filepath.Join(dir, "bucket"),
	}, fileservice.CacheConfig{
		DiskPath: &diskPath, DiskCapacity: &disk, IndexFileDiskCapacity: &index,
		IndexFileCacheEnabled: true,
	}, []*perfcounter.CounterSet{&counts}, false, false)
	require.NoError(t, err)
	defer fs.Close(ctx)
	require.False(t, preferTableCache(nil, 1, 1))
	require.False(t, preferTableCache(fs, 0, 1))
	require.False(t, preferTableCache(fs, 2*int64(index), 2))
	require.True(t, preferTableCache(fs, 2*int64(index)+1, 2))
	require.True(t, preferTableCache(fs, int64(disk), 0))
	require.False(t, preferTableCache(fs, int64(disk)+1, 1))

	// Each object fits on its own, but cycling over the three evicts the next
	// one from the dedicated cache. The second pass must need no more GETs.
	const size = 512 << 10
	names := []string{"first", "second", "third"}
	for i, name := range names {
		data := make([]byte, size)
		data[size-1] = byte(i + 1)
		require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: name, Policy: fileservice.SkipAllCache,
			Entries: []fileservice.IOEntry{{Size: size, Data: data}}}))
	}
	policy := fileservice.Policy(fileservice.NarrowRead | fileservice.SkipMemoryCache)
	if !preferTableCache(fs, int64(size*len(names)), 1) {
		policy |= fileservice.IndexFileObject
	}
	read := func() {
		t.Helper()
		for i, name := range names {
			v := &fileservice.IOVector{FilePath: name, Policy: policy,
				Entries: []fileservice.IOEntry{{Offset: size - 1, Size: 1}}}
			require.NoError(t, fs.Read(ctx, v))
			require.Equal(t, []byte{byte(i + 1)}, v.Entries[0].Data)
			v.Release()
		}
		fs.FlushCache(ctx)
	}
	read()
	first := counts.FileService.S3.Get.Load()
	require.Positive(t, first)
	read()
	require.Equal(t, first, counts.FileService.S3.Get.Load())
}

// The objects of a scan's blocks are opened from the index-file cache once each, the
// in-memory block skipped. An object the cache does not hold is not waited for: the
// scan's read of it downloads it whole into the index-file cache, not the disk cache, and
// the next scan opens it from there.
func TestHoldIndexObjectsOfScan(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	diskPath := filepath.Join(dir, "disk-cache")
	capacity := toml.ByteSize(64 << 20)
	fs, err := fileservice.NewS3FS(ctx, fileservice.ObjectStorageArguments{
		Name: defines.SharedFileServiceName, Endpoint: "disk", Bucket: filepath.Join(dir, "bucket"),
	}, fileservice.CacheConfig{
		DiskPath: &diskPath, DiskCapacity: &capacity, IndexFileDiskCapacity: &capacity,
		IndexFileCacheEnabled: true,
	}, nil, false, false)
	require.NoError(t, err)
	defer fs.Close(ctx)

	data := &blockList{blocks: []objectio.BlockInfo{objectio.EmptyBlockInfo}}
	names := make([]string, 0, 2)
	for range 2 {
		id := objectio.NewObjectid()
		name := objectio.BuildObjectNameWithObjectID(&id)
		names = append(names, name.String())
		require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: name.String(), Policy: fileservice.SkipAllCache,
			Entries: []fileservice.IOEntry{{Size: 4096, Data: make([]byte, 4096)}}}))
		for blk := range 2 {
			loc := objectio.BuildLocation(name, objectio.NewExtent(0, 0, 0, 0), 1, uint16(blk))
			info := objectio.BlockInfo{BlockID: *objectio.BuildObjectBlockid(name, uint16(blk)), MetaLoc: objectio.ObjectLocation(loc)}
			data.blocks = append(data.blocks, info)
		}
	}

	// A CN's file services default to another service than SHARED, which holds the
	// objects.
	local, err := fileservice.NewMemoryFS(defines.LocalFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	services, err := fileservice.NewFileServices(defines.LocalFileServiceName, local, fs)
	require.NoError(t, err)

	require.Equal(t, names, indexObjectNames(data), "each object of a persisted block, once")
	require.Empty(t, holdIndexObjects(services, indexObjectNames(data)), "nothing cached yet")

	readCtx := fileservice.WithFileServicePolicy(ctx, fileservice.IndexFileObject)
	for _, name := range names {
		vec := &fileservice.IOVector{FilePath: name, Policy: fileservice.IndexFileObject | fileservice.SkipMemoryCache,
			Entries: []fileservice.IOEntry{{Offset: 100, Size: 10}}}
		require.NoError(t, fs.Read(readCtx, vec))
		vec.Release()
	}
	// The objects are opened right after their reads: wait for their publication.
	fs.FlushCache(ctx)

	holds := holdIndexObjects(services, indexObjectNames(data))
	require.Len(t, holds, 2)
	releaseIndexObjects(holds)

	cache, _ := fileservice.IndexObjectCache(services)
	require.NotNil(t, cache)
	for _, name := range names {
		got, err := cache.Open(ctx, fileservice.IndexObjectEntry(name), fileservice.IndexObjectFile)
		require.NoError(t, err, "object %s stays cached", name)
		b, err := io.ReadAll(got[0])
		require.NoError(t, err)
		require.Len(t, b, 4096)
		require.NoError(t, got[0].Close())
	}

	require.Nil(t, holdIndexObjects(nil, names), "no file service, no index objects")
}
