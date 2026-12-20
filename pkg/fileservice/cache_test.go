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
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

func Test_readCache(t *testing.T) {
	ctx := context.Background()

	previous := slowCacheReadThreshold
	t.Cleanup(func() { slowCacheReadThreshold = previous })
	slowCacheReadThreshold = time.Second

	size := int64(DefaultCacheDataAllocator().BackingSize(1))
	m := NewMemCache(fscache.ConstCapacity(size), nil, nil, "")
	defer m.Close(ctx)

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*3)
	defer cancel()

	newReadVec := func() *IOVector {
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: 3,
					ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						cacheData := allocator.AllocateCacheData(ctx, 1)
						cacheData.Bytes()[0] = 42
						return cacheData, nil
					}},
				},
			},
		}
		return vec
	}

	err := readCache(ctx, m, newReadVec())
	assert.NoError(t, err)

	ctx, cancel = context.WithTimeoutCause(context.Background(), 0, moerr.NewInternalErrorNoCtx("ut tester"))
	defer cancel()

	newReadVec2 := func() *IOVector {
		vec := &IOVector{
			FilePath: "etl:\u00ad",
			Entries: []IOEntry{
				{
					Size: 3,
					ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						return nil, context.DeadlineExceeded
					}},
				},
			},
		}
		return vec
	}

	err = readCache(ctx, m, newReadVec2())
	assert.Error(t, err)
}

func benchmarkFileServiceAllocateCacheData(
	b *testing.B,
	allocate func(context.Context, int) fscache.Data,
	firstSize int,
	numSizes int,
) {
	b.Helper()
	if numSizes <= 0 {
		b.Fatal("number of allocation sizes must be positive")
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			data := allocate(ctx, firstSize+i%numSizes)
			data.Release()
			i++
		}
	})
}

func TestReadCacheLocalDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		previous := slowCacheReadThreshold
		defer func() { slowCacheReadThreshold = previous }()
		slowCacheReadThreshold = time.Second

		v := &IOVector{FilePath: "foo", Entries: []IOEntry{{Size: 3}}}
		// A backend can time out before the cache budget expires.
		err := readCacheWith(t.Context(), nil, v, func(context.Context, *IOVector) error {
			return context.DeadlineExceeded
		})
		assert.NoError(t, err)
		err = readCacheWith(t.Context(), nil, v, func(ctx context.Context, _ *IOVector) error {
			<-ctx.Done()
			return ctx.Err()
		})
		assert.NoError(t, err)
		assert.NoError(t, t.Context().Err())
		assert.False(t, v.allDone())
	})
}
