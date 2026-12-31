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
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// countedData counts its references.
type countedData struct {
	bytes []byte
	refs  *int
}

func (d countedData) Size() int64            { return int64(len(d.bytes)) }
func (d countedData) Capacity() int64        { return int64(len(d.bytes)) }
func (d countedData) Bytes() []byte          { return d.bytes }
func (d countedData) Slice(int) fscache.Data { return d }
func (d countedData) Retain()                { *d.refs++ }
func (d countedData) Release()               { *d.refs-- }

func TestRecentCache(t *testing.T) {
	ctx := context.Background()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "foo", Entries: []IOEntry{{Size: 4, Data: []byte("abcd")}},
	}))

	cache := NewRecentCache(2)
	require.Nil(t, CachesFromContext(ctx))
	decoded, refs := 0, 0
	read := func(offset int64) {
		vector := &IOVector{
			FilePath: "foo",
			Caches:   CachesFromContext(WithRecentCache(ctx, cache)),
			Entries: []IOEntry{{
				Offset: offset, Size: 1,
				ToCacheData: CacheDataConstructor{
					Format: "test",
					Decode: func(ctx context.Context, _ io.Reader, data []byte, _ CacheDataAllocator) (fscache.Data, error) {
						decoded++
						refs++
						return countedData{bytes.Clone(data), &refs}, nil
					},
				},
			}},
		}
		require.NoError(t, fs.Read(ctx, vector))
		defer vector.Release()
		require.Equal(t, "abcd"[offset:offset+1], string(vector.Entries[0].CachedData.Bytes()))
	}
	read(0)
	read(0)
	read(1)
	read(0)
	require.Equal(t, 2, decoded)
	read(2) // drops the oldest
	read(1)
	require.Equal(t, 3, decoded)
	read(0)
	require.Equal(t, 4, decoded)
	require.LessOrEqual(t, cache.size, int64(2))

	require.Equal(t, 2, refs)
	cache.Close(ctx)
	require.Empty(t, cache.entries)
	require.Zero(t, cache.size)
	require.Zero(t, refs)
}
