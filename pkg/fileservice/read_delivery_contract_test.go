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
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadDeliveryContract(t *testing.T) {
	for _, backend := range []string{"etl", "local", "s3", "memory"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			var fs FileService
			var err error
			switch backend {
			case "etl":
				fs, err = NewLocalETLFS("qa", t.TempDir())
			case "local":
				fs, err = NewLocalFS(ctx, "qa", t.TempDir(), DisabledCacheConfig, nil)
			case "s3":
				fs, err = NewS3FS(ctx, ObjectStorageArguments{Name: "qa", Endpoint: "disk", Bucket: t.TempDir()}, DisabledCacheConfig, nil, false, false)
			default:
				fs, err = NewMemoryFS("qa", DisabledCacheConfig, nil)
			}
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			require.NoError(t, fs.Write(ctx, publicationVector("obj", "abc")))
			t.Run("fixed short", func(t *testing.T) {
				var r io.ReadCloser
				v := &IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{{Size: 4, ReadCloserForRead: &r}}}
				t.Cleanup(v.ReleaseReadResultOnError)
				err := fs.Read(ctx, v)
				if err != nil {
					return
				}
				require.NotNil(t, r)
				_, err = io.ReadAll(r)
				require.Error(t, err)
				require.NoError(t, r.Close())
			})
			t.Run("at most", func(t *testing.T) {
				for _, offset := range []int64{1, 100} {
					var r io.ReadCloser
					v := &IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{ReadAtMostEntry(offset, 1<<30, &r)}}
					require.NoError(t, fs.Read(ctx, v))
					b, err := io.ReadAll(r)
					require.NoError(t, err)
					require.NoError(t, r.Close())
					if offset == 1 {
						require.Equal(t, "bc", string(b))
					} else {
						require.Empty(t, b)
					}
					v.Release()
				}
			})
			t.Run("dual output", func(t *testing.T) {
				var output bytes.Buffer
				var r io.ReadCloser
				v := &IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{{Size: 3, WriterForRead: &output, ReadCloserForRead: &r, ToCacheData: CacheOriginalData}}}
				t.Cleanup(v.ReleaseReadResultOnError)
				require.NoError(t, fs.Read(ctx, v))
				require.Equal(t, "abc", output.String())
				require.NotNil(t, r)
				b, err := io.ReadAll(r)
				require.NoError(t, err)
				require.NoError(t, r.Close())
				require.Equal(t, "abc", string(b))
				require.Equal(t, "abc", string(v.Entries[0].CachedData.Bytes()))
			})
		})
	}
}
