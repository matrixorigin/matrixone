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
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

// An old volume can contain a perfectly readable range for a deleted object.
// Exercise the real client adapters against a local HTTP origin.
func TestUnverifiedPeerRange(t *testing.T) {
	for _, sdk := range []string{"aws", "minio"} {
		t.Run(sdk, func(t *testing.T) {
			var gone atomic.Bool
			var gets atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Last-Modified", "Mon, 21 Dec 2026 00:00:00 GMT")
				w.Header().Set("ETag", "\"current\"")
				if r.Method == http.MethodHead {
					w.Header().Set("Content-Length", "5")
					return
				}
				gets.Add(1)
				if gone.Load() {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte("<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>"))
					return
				}
				if r.Header.Get("Range") == "bytes=1-3" {
					w.Header().Set("Content-Range", "bytes 1-3/5")
					w.Header().Set("Content-Length", "3")
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write([]byte("vwx"))
					return
				}
				t.Errorf("unexpected range %q", r.Header.Get("Range"))
			}))
			defer server.Close()
			root := t.TempDir()
			ctx := t.Context()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{
				Name: "s3", Endpoint: server.URL, IsMinio: sdk == "minio",
				Bucket: "bucket", Region: "us-east-1", KeyID: "test", KeySecret: "test",
			}, CacheConfig{
				DiskPath: &root, DiskCapacity: ptrTo[toml.ByteSize](8 << 20),
				MemoryCapacity: ptrTo[toml.ByteSize](DisableCacheCapacity),
			}, nil, false, true)
			require.NoError(t, err)
			defer fs.Close(context.Background())
			v := IOVector{FilePath: "key", Policy: SkipFullFilePreloads, Entries: []IOEntry{{Offset: 1, Size: 3, Data: []byte("bcd")}}}
			require.NoError(t, fs.diskCache.Update(ctx, &v, false))
			fs.FlushCache(ctx)

			pre := IOVector{FilePath: "key", Policy: SkipFullFilePreloads, Entries: []IOEntry{{Offset: 1, Size: 3}}}
			defer pre.Release()
			require.NoError(t, fs.diskCache.Read(ctx, &pre))
			require.True(t, pre.Entries[0].WasFromCache())
			require.Equal(t, "bcd", string(pre.Entries[0].Data))

			read := func(expectMissing bool) {
				v := IOVector{FilePath: "key", Policy: SkipFullFilePreloads, Entries: []IOEntry{{Offset: 1, Size: 3}}}
				defer v.Release()
				err := fs.Read(ctx, &v)
				require.Equal(t, Policy(SkipFullFilePreloads), v.Policy)
				if expectMissing {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
				} else {
					require.NoError(t, err)
					require.Equal(t, "vwx", string(v.Entries[0].Data))
				}
				require.False(t, v.Entries[0].WasFromCache())
			}
			read(false)
			gone.Store(true)
			read(true)
			require.EqualValues(t, 2, gets.Load())
		})
	}
}
