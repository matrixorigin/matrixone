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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

// A read keeps its parsed path for the cache lookups. A vector that then gets
// another FilePath must be looked up under the new one.
func TestIOVectorKeptPathFollowsFilePath(t *testing.T) {
	ctx := context.Background()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{
		MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
	}, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	for name, data := range map[string]string{"a": "aaaa", "b": "bbbb"} {
		require.NoError(t, fs.Write(ctx, IOVector{
			FilePath: name,
			Entries:  []IOEntry{{Size: 4, Data: []byte(data)}},
		}))
	}
	entries := func() []IOEntry {
		return []IOEntry{{Size: 4, ToCacheData: CacheOriginalData}}
	}
	read := func(v *IOVector) string {
		require.NoError(t, fs.Read(ctx, v))
		defer v.Release()
		return string(v.Entries[0].CachedData.Bytes())
	}

	v := &IOVector{FilePath: "a", Entries: entries()}
	require.Equal(t, "aaaa", read(v))
	path, err := v.parsedFilePath()
	require.NoError(t, err)
	require.Equal(t, "a", path.File)

	// The kept path is of "a": neither the lookup alone nor a read may use it.
	v.FilePath, v.Entries = "b", entries()
	path, err = v.parsedFilePath()
	require.NoError(t, err)
	require.Equal(t, "b", path.File)
	require.NoError(t, fs.memCache.Read(ctx, v))
	require.False(t, v.Entries[0].done)
	require.Equal(t, "bbbb", read(v))

	// Both are cached now, each under its own path.
	v.Entries = entries()
	require.Equal(t, "bbbb", read(v))
	require.True(t, v.Entries[0].WasFromCache())
	v.FilePath, v.Entries = "a", entries()
	require.Equal(t, "aaaa", read(v))
	require.True(t, v.Entries[0].WasFromCache())
}
