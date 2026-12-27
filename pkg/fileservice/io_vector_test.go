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
	"io"
	"math"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

type releaseCountingData struct {
	releases *atomic.Int32
}

func (r *releaseCountingData) Size() int64 {
	return 0
}

func (r *releaseCountingData) Bytes() []byte {
	return nil
}

func (r *releaseCountingData) Slice(int) fscache.Data {
	return r
}

func (r *releaseCountingData) Retain() {
}

func (r *releaseCountingData) Release() {
	r.releases.Add(1)
}

func TestIOVectorReleaseReadResultOnErrorSkipsUndoneReleaseData(t *testing.T) {
	var cacheReleases atomic.Int32
	var doneReleaseData atomic.Int32
	var undoneReleaseData atomic.Int32

	vector := IOVector{
		Entries: []IOEntry{
			{
				CachedData: &releaseCountingData{releases: &cacheReleases},
				resources: newReadBuffer(malloc.FuncDeallocator(func() {
					doneReleaseData.Add(1)
				})),
				done:      true,
				fromCache: &MemCache{},
			},
			{
				CachedData: &releaseCountingData{releases: &cacheReleases},
				resources: newReadBuffer(malloc.FuncDeallocator(func() {
					undoneReleaseData.Add(1)
				})),
				fromCache: &MemCache{},
			},
		},
	}

	vector.ReleaseReadResultOnError()

	require.Equal(t, int32(2), cacheReleases.Load())
	require.Equal(t, int32(1), doneReleaseData.Load())
	require.Equal(t, int32(0), undoneReleaseData.Load())
	require.Nil(t, vector.Entries[0].CachedData)
	require.Nil(t, vector.Entries[0].resources)
	require.False(t, vector.Entries[0].done)
	require.Nil(t, vector.Entries[0].fromCache)
	require.Nil(t, vector.Entries[1].CachedData)
	require.NotNil(t, vector.Entries[1].resources)
	require.False(t, vector.Entries[1].done)
	require.Nil(t, vector.Entries[1].fromCache)
}

func TestIOVectorReadToEndRestoresSizeAfterError(t *testing.T) {
	ctx := t.Context()
	shortFS, err := NewMemoryFS("memory", CacheConfig{}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { shortFS.Close(ctx) })
	require.NoError(t, shortFS.Write(ctx, IOVector{
		FilePath: "object",
		Entries:  []IOEntry{{Size: 3, Data: []byte("abc")}},
	}))

	vector := &IOVector{
		FilePath: "object",
		Entries: []IOEntry{
			{Offset: 0, Size: -1},
			{Offset: 0, Size: 3, WriterForRead: writerFunc(func([]byte) (int, error) {
				return 0, io.ErrClosedPipe
			})},
		},
	}
	require.ErrorIs(t, shortFS.Read(ctx, vector), io.ErrClosedPipe)
	vector.ReleaseReadResultOnError()
	require.Equal(t, int64(-1), vector.Entries[0].Size)

	longFS, err := NewMemoryFS("memory", CacheConfig{}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { longFS.Close(ctx) })
	require.NoError(t, longFS.Write(ctx, IOVector{
		FilePath: "object",
		Entries:  []IOEntry{{Size: 6, Data: []byte("abcdef")}},
	}))
	vector.Entries[1].WriterForRead = io.Discard
	require.NoError(t, longFS.Read(ctx, vector))
	require.Equal(t, []byte("abcdef"), vector.Entries[0].Data)
	require.Equal(t, int64(6), vector.Entries[0].Size)
	vector.Release()
	require.False(t, vector.Entries[0].resolvedReadToEnd)
}

func TestIOVectorReadRangeDoesNotMutateReadToEndEntry(t *testing.T) {
	vector := IOVector{
		FilePath: "foo",
		Policy:   SkipFullFilePreloads,
		Entries: []IOEntry{
			{
				Offset: 4,
				Size:   -1,
			},
		},
	}

	batch := planReadBatch(vector.Entries, true)

	require.NotNil(t, batch.start)
	require.Equal(t, int64(4), *batch.start)
	require.Nil(t, batch.end)
	require.Equal(t, int64(-1), vector.Entries[0].Size)
}

func TestIOVectorIOMergeKeyDoesNotMutateReadToEndEntry(t *testing.T) {
	vector := IOVector{
		FilePath: "foo",
		Policy:   SkipFullFilePreloads,
		Entries: []IOEntry{
			{
				Offset: 4,
				Size:   -1,
			},
		},
	}

	key := vector.ioMergeKey()

	require.False(t, key.FullObject)
	require.Equal(t, int64(4), key.Offset)
	require.Equal(t, int64(0), key.End)
	require.Equal(t, int64(-1), vector.Entries[0].Size)
}

func TestIOVectorExpensiveMinimalRangeRead(t *testing.T) {
	tests := []struct {
		name      string
		entries   []IOEntry
		expensive bool
	}{
		{
			name: "large sparse range",
			entries: []IOEntry{
				{Offset: 0, Size: 1 << 20},
				{Offset: 32 << 20, Size: 1 << 20},
			},
			expensive: true,
		},
		{
			name: "adjacent ranges",
			entries: []IOEntry{
				{Offset: 0, Size: 5 << 20},
				{Offset: 5 << 20, Size: 5 << 20},
			},
		},
		{
			name: "small sparse range",
			entries: []IOEntry{
				{Offset: 0, Size: 1 << 10},
				{Offset: 4 << 20, Size: 1 << 10},
			},
		},
		{
			name: "exact amplification boundary",
			entries: []IOEntry{
				{Offset: 0, Size: 1 << 20},
				{Offset: 15 << 20, Size: 1 << 20},
			},
		},
		{
			name:    "single range",
			entries: []IOEntry{{Offset: 32 << 20, Size: 1 << 10}},
		},
		{
			name: "completed sparse range",
			entries: []IOEntry{
				{Offset: 0, Size: 1 << 20},
				{Offset: 32 << 20, Size: 1 << 20, done: true},
			},
		},
		{
			name: "read to end",
			entries: []IOEntry{
				{Offset: 0, Size: 1 << 20},
				{Offset: 32 << 20, Size: -1},
			},
		},
		{
			name: "overflowing range",
			entries: []IOEntry{
				{Offset: 0, Size: 1 << 20},
				{Offset: math.MaxInt64, Size: 1},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			vector := IOVector{Entries: test.entries}
			_, expensive := planReadBatch(vector.Entries, true).expensiveSpan()
			require.Equal(t, test.expensive, expensive)
		})
	}
}
