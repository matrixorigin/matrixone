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
	"io"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func TestFileServiceCacheRepresentation(t *testing.T) {
	for _, backend := range []string{"local", "s3"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			config := CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}
			var fs FileService
			var err error
			if backend == "local" {
				fs, err = NewLocalFS(ctx, "qa", t.TempDir(), config, nil)
			} else {
				fs, err = NewS3FS(ctx, ObjectStorageArguments{Name: "qa", Endpoint: "disk", Bucket: t.TempDir()}, config, nil, false, false)
			}
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			reverse := CacheDataConstructor{Format: "test/reverse-v1", Decode: func(ctx context.Context, _ io.Reader, b []byte, a CacheDataAllocator) (fscache.Data, error) {
				return a.CopyToCacheData(ctx, []byte{b[2], b[1], b[0]}), nil
			}}
			for _, path := range []string{"raw-first", "converted-first"} {
				require.NoError(t, fs.Write(ctx, publicationVector(path, "abc")))
				read := func(c CacheDataConstructor, want string, hit bool) {
					t.Helper()
					v := &IOVector{FilePath: path, Entries: []IOEntry{{Size: 3, ToCacheData: c}}}
					defer v.ReleaseReadResultOnError()
					require.NoError(t, fs.Read(ctx, v))
					require.Equal(t, want, string(v.Entries[0].CachedData.Bytes()))
					require.Equal(t, hit, v.Entries[0].WasFromCache())
				}
				if path == "raw-first" {
					read(CacheOriginalData, "abc", false)
					read(reverse, "cba", false)
				} else {
					read(reverse, "cba", false)
					read(CacheOriginalData, "abc", false)
				}
				read(CacheOriginalData, "abc", true)
				read(reverse, "cba", true)
				unnamed := reverse
				unnamed.Format = ""
				read(unnamed, "cba", false)
				read(unnamed, "cba", false)
			}
		})
	}
}
