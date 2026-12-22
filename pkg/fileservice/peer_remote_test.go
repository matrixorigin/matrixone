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
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/stretchr/testify/require"
)

// An old volume can contain a perfectly readable range for a deleted object.
// Exercise the real client adapters against a local HTTP origin.
func TestUnverifiedPeerRange(t *testing.T) {
	for _, sdk := range []string{"aws", "minio"} {
		t.Run(sdk, func(t *testing.T) {
			var gone atomic.Bool
			var heads, gets atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Last-Modified", "Mon, 21 Dec 2026 00:00:00 GMT")
				w.Header().Set("ETag", "\"current\"")
				if r.Method == http.MethodHead {
					heads.Add(1)
					if gone.Load() {
						w.WriteHeader(http.StatusNotFound)
						return
					}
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
			counters := new(perfcounter.CounterSet)
			stats := new(statistic.StatsInfo)
			ctx := statistic.ContextWithStatsInfo(perfcounter.WithCounterSet(t.Context(), counters), stats)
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

			read := func(expectMissing, expectHit bool) {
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
				require.Equal(t, expectHit, v.Entries[0].WasFromCache())
			}
			heads.Store(0)
			stats.ResetIOAccessTimeConsumption()
			read(false, false) // first request goes directly to the source
			require.Zero(t, heads.Load())
			require.EqualValues(t, 3, counters.FileService.S3ReadSize.Load())
			require.Positive(t, stats.IOAccessTimeConsumption)
			read(false, false) // repeated request fills a versioned range
			fs.FlushCache(ctx)
			read(false, true)
			require.EqualValues(t, 2, heads.Load())
			require.EqualValues(t, 6, counters.FileService.S3ReadSize.Load())
			gone.Store(true)
			read(true, false)
			require.EqualValues(t, 2, gets.Load())
		})
	}
}

// One open pins a generation. A cache miss after replacement must not
// stitch bytes of the new object into a reader of the old one.
func TestVersionedRangeOpen(t *testing.T) {
	for _, sdk := range []string{"aws", "minio"} {
		t.Run(sdk, func(t *testing.T) {
			var changed atomic.Bool
			var heads, gets atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				tag, body, version := "generation,1", "abcde", "v1"
				if changed.Load() {
					tag, body, version = "second", "uvwxy", "v2"
				}
				w.Header().Set("Last-Modified", "Mon, 21 Dec 2026 00:00:00 GMT")
				w.Header().Set("ETag", "\""+tag+"\"")
				w.Header().Set("X-Amz-Version-Id", version)
				if r.URL.Query().Has("versionId") {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				if r.Method == http.MethodHead {
					heads.Add(1)
					w.Header().Set("Content-Length", "5")
					return
				}
				gets.Add(1)
				match := r.Header.Get("If-Match")
				if match == "" {
					t.Error("missing If-Match on a versioned cache miss")
				}
				if match != "\""+tag+"\"" {
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte("<Error><Code>PreconditionFailed</Code><Message>changed</Message></Error>"))
					return
				}
				if r.Header.Get("Range") != "bytes=1-3" {
					t.Errorf("unexpected range %q", r.Header.Get("Range"))
				}
				w.Header().Set("Content-Range", "bytes 1-3/5")
				w.Header().Set("Content-Length", "3")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(body[1:4]))
			}))
			defer server.Close()
			root := t.TempDir()
			counters := new(perfcounter.CounterSet)
			ctx := perfcounter.WithCounterSet(t.Context(), counters)
			fs, err := NewS3FS(ctx, ObjectStorageArguments{
				Name: "s3", Endpoint: server.URL, IsMinio: sdk == "minio", Bucket: "bucket", Region: "us-east-1", KeyID: "test", KeySecret: "test",
			}, CacheConfig{DiskPath: &root, DiskCapacity: ptrTo[toml.ByteSize](8 << 20), MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil, false, true)
			require.NoError(t, err)
			defer fs.Close(context.Background())
			heads.Store(0) // exclude the bucket check during construction
			first, err := fs.OpenCachedReaderAt(ctx, "key", 5)
			require.NoError(t, err)
			require.NotNil(t, first)
			read := func(r io.ReaderAt, want string) {
				t.Helper()
				var buf [3]byte
				n, err := r.ReadAt(buf[:], 1)
				require.NoError(t, err)
				require.Equal(t, len(buf), n)
				require.Equal(t, want, string(buf[:]))
			}
			read(first, "bcd")
			read(first, "bcd")
			require.EqualValues(t, 1, heads.Load())
			require.EqualValues(t, 1, gets.Load())
			fs.FlushCache(ctx)
			second, err := fs.OpenCachedReaderAt(ctx, "s3:/key", 5)
			require.NoError(t, err)
			read(second, "bcd")
			require.EqualValues(t, 2, heads.Load())
			require.EqualValues(t, 1, gets.Load())
			require.EqualValues(t, 3, counters.FileService.S3ReadSize.Load())
			changed.Store(true)
			_, err = first.ReadAt(make([]byte, 1), 4)
			require.ErrorIs(t, err, ErrObjectChanged)
			replacement, err := fs.OpenCachedReaderAt(ctx, "key", 5)
			require.NoError(t, err)
			read(replacement, "vwx")
			require.EqualValues(t, 6, counters.FileService.S3ReadSize.Load())
			_, err = fs.OpenCachedReaderAt(ctx, "key", 4)
			require.ErrorIs(t, err, ErrObjectChanged)
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			_, err = fs.OpenCachedReaderAt(canceled, "key", 5)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}
