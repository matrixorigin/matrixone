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

package objectio

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

// failingReadFS fails its read number failAt, counted from 0, after that read has
// taken its references. It counts the references of all reads. Metadata, which is
// read as a single entry, does not count.
type failingReadFS struct {
	fileservice.FileService
	failAt, reads, refs int
}

type refCountedData struct {
	fscache.Data
	fs *failingReadFS
}

func (d refCountedData) Release() {
	d.fs.refs--
	d.Data.Release()
}

func (f *failingReadFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if err := f.FileService.Read(ctx, v); err != nil {
		return err
	}
	if len(v.Entries) == 1 {
		return nil
	}
	for i := range v.Entries {
		f.refs++
		v.Entries[i].CachedData = refCountedData{v.Entries[i].CachedData, f}
	}
	f.reads++
	if f.reads == f.failAt+1 {
		return context.Canceled
	}
	return nil
}

// A sub-block read that fails must not keep the blocks it has already read.
func TestReadSubBlockReleasesEarlierBlocksOnError(t *testing.T) {
	const blocks = 3
	ctx := t.Context()
	mp := writerTestPool(t)
	bat := newWriterBatch(t, mp, 3)
	defer bat.Clean(mp)
	service, err := fileservice.NewMemoryFS("sub-block", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer service.Close(ctx)

	writer, err := NewObjectWriterSpecial(WriterNormal, "sub-block", service)
	require.NoError(t, err)
	_, err = writer.Write(bat)
	require.NoError(t, err)
	for range blocks {
		_, _, err = writer.WriteSubBlock(bat, CkpMetaStart)
		require.NoError(t, err)
	}
	written, err := writer.WriteEnd(ctx)
	require.NoError(t, err)

	for failAt := range blocks + 1 { // the last one: no read fails
		t.Run(fmt.Sprintf("fail at %d", failAt), func(t *testing.T) {
			fs := &failingReadFS{FileService: service, failAt: failAt}
			reader, err := NewObjectReaderWithStr("sub-block", fs)
			require.NoError(t, err)
			ext := written[0].BlockHeader().MetaLocation()
			reader.CacheMetaExtent(&ext)

			vecs, err := reader.ReadSubBlock(ctx, []uint16{0, 1, 2}, nil, 0, mp)
			if failAt < blocks {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, failAt+1, fs.reads)
				require.Nil(t, vecs)
				require.Zero(t, fs.refs)
				return
			}
			require.NoError(t, err)
			require.Len(t, vecs, blocks)
			require.Equal(t, 3*blocks, fs.refs)
			for i := range vecs {
				ReleaseIOVector(&vecs[i])
			}
			require.Zero(t, fs.refs)
		})
	}
}

// A second file service can replace a GC snapshot without invalidating the
// first service's cached columns. A no-cache reader must see the new links.
func TestSubBlockCachePolicy(t *testing.T) {
	ctx := t.Context()
	mp := writerTestPool(t)
	dir := t.TempDir()
	capacity := toml.ByteSize(1 << 20)
	cached, err := fileservice.NewLocalFS(ctx, "shared", dir, fileservice.CacheConfig{MemoryCapacity: &capacity}, nil)
	require.NoError(t, err)
	defer cached.Close(ctx)
	cached.SetAsyncUpdate(false)
	publisher, err := fileservice.NewLocalFS(ctx, "shared", dir, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer publisher.Close(ctx)

	const name = "gc/window.snap"
	write := func(owner uint64) {
		t.Helper()
		bat := batch.NewWithSchema(false, nil, []types.Type{types.T_uint64.ToType()})
		defer bat.Clean(mp)
		writer, err := NewObjectWriterSpecial(WriterGC, name, publisher)
		require.NoError(t, err)
		_, err = writer.WriteWithoutSeqnum(bat)
		require.NoError(t, err)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], owner, false, mp))
		bat.SetRowCount(1)
		_, _, err = writer.WriteSubBlock(bat, CkpMetaStart)
		require.NoError(t, err)
		_, err = writer.WriteEnd(ctx)
		require.NoError(t, err)
	}
	read := func(policy fileservice.Policy, want uint64) {
		t.Helper()
		reader, err := NewObjectReaderWithStr(name, cached,
			WithMetaCachePolicyOption(fileservice.SkipAllCache), WithDataCachePolicyOption(policy))
		require.NoError(t, err)
		meta, err := reader.ReadAllMeta(ctx, mp)
		require.NoError(t, err)
		sub, ok := meta.SubMeta(0)
		require.True(t, ok)
		id := sub.BlockHeader().StartID()
		check := func(v *fileservice.IOVector) {
			t.Helper()
			defer v.Release()
			assert.Equal(t, policy, v.Policy)
			require.Len(t, v.Entries, 1)
			data, err := DecodeCached(v.Entries[0].CachedData)
			require.NoError(t, err)
			assert.Equal(t, want, vector.GetFixedAtWithTypeCheck[uint64](data.(*vector.Vector), 0))
		}

		all, err := reader.ReadSubBlock(ctx, []uint16{0}, nil, 0, mp)
		require.NoError(t, err)
		require.Len(t, all, 1)
		check(&all[0])
		one, err := reader.ReadOneSubBlock(ctx, []uint16{0}, nil, 0, id, mp)
		require.NoError(t, err)
		check(&one)
		multi, err := reader.ReadMultiSubBlocks(ctx, map[uint16]*ReadBlockOptions{
			id: {Id: id, Idxes: map[uint16]bool{0: true}},
		}, mp)
		require.NoError(t, err)
		check(multi)
	}

	write(1001)
	read(0, 1001)
	write(1002)
	read(fileservice.SkipAllCache, 1002)
	read(fileservice.SkipMemoryCache, 1002)
}
