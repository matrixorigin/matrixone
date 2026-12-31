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
	"bytes"
	"context"
	"encoding/csv"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/aliyun/aliyun-oss-go-sdk/oss"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tencentyun/cos-go-sdk-v5"
	"go.uber.org/zap"
)

type objectStorageReadRange struct {
	key string
	min *int64
	max *int64
}

type testObjectCopyStorage struct {
	dummyObjectStorage
	src     ObjectStorage
	srcKey  string
	dstKey  string
	exists  bool
	err     error
	copyErr error
	copies  int
}

func (s *testObjectCopyStorage) Exists(context.Context, string) (bool, error) {
	return s.exists, s.err
}

func (s *testObjectCopyStorage) CopyObject(
	_ context.Context,
	src ObjectStorage,
	srcKey string,
	dstKey string,
) (bool, error) {
	s.copies++
	s.src = src
	s.srcKey = srcKey
	s.dstKey = dstKey
	return true, s.copyErr
}

func TestS3FSCopyObject(t *testing.T) {
	ctx := context.Background()
	srcStorage := &testObjectCopyStorage{}
	dstStorage := &testObjectCopyStorage{}
	src := &S3FS{name: "src", keyPrefix: "cluster", storage: srcStorage, rawStorage: srcStorage}
	dst := &S3FS{name: "dst", keyPrefix: "fixture", storage: dstStorage, rawStorage: dstStorage}

	copied, err := dst.CopyObject(ctx, src, "objects/a", "backup/objects/a")
	require.NoError(t, err)
	require.True(t, copied)
	require.Same(t, srcStorage, dstStorage.src)
	require.Equal(t, "cluster/objects/a", dstStorage.srcKey)
	require.Equal(t, "fixture/backup/objects/a", dstStorage.dstKey)

	sub := SubPath(dst, "table")
	copied, err = sub.(ObjectCopier).CopyObject(ctx, src, "objects/a", "objects/a")
	require.NoError(t, err)
	require.True(t, copied)
	require.Equal(t, "fixture/table/objects/a", dstStorage.dstKey)

	srcServices, err := NewFileServices("src", src)
	require.NoError(t, err)
	dstServices, err := NewFileServices("dst", dst)
	require.NoError(t, err)
	copied, err = dstServices.CopyObject(ctx, srcServices, "objects/a", "objects/b")
	require.NoError(t, err)
	require.True(t, copied)
	require.Equal(t, "cluster/objects/a", dstStorage.srcKey)
	require.Equal(t, "fixture/objects/b", dstStorage.dstKey)

	noCopier := &S3FS{name: "dst", storage: dummyObjectStorage{}}
	copied, err = noCopier.CopyObject(ctx, src, "objects/a", "objects/b")
	require.NoError(t, err)
	require.False(t, copied)

	dstStorage.exists = true
	_, err = dst.CopyObject(ctx, src, "objects/a", "objects/b")
	require.Error(t, err)
	dstStorage.exists = false
	dstStorage.err = errors.New("exists failed")
	_, err = dst.CopyObject(ctx, src, "objects/a", "objects/b")
	require.ErrorContains(t, err, "exists failed")
	dstStorage.err = nil
	dstStorage.copyErr = errors.New("copy failed")
	_, err = dst.CopyObject(ctx, src, "objects/a", "objects/b")
	require.ErrorContains(t, err, "copy failed")
	dstStorage.copyErr = context.DeadlineExceeded
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	copies := dstStorage.copies
	_, err = dst.CopyObject(canceledCtx, src, "objects/a", "objects/b")
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, copies, dstStorage.copies)

	_, err = dst.CopyObject(ctx, src, "~~", "objects/b")
	require.Error(t, err)
	_, err = dst.CopyObject(ctx, src, "objects/a", "~~")
	require.Error(t, err)
}

func TestObjectCopyCapabilityFallbacks(t *testing.T) {
	ctx := context.Background()
	plain := dummyFileService{name: "plain"}
	services, err := NewFileServices("plain", plain)
	require.NoError(t, err)

	// A FileServices destination without the optional copy capability must let
	// callers fall back to streaming instead of treating it as an error.
	copied, err := services.CopyObject(ctx, plain, "source", "destination")
	require.NoError(t, err)
	require.False(t, copied)

	_, err = services.CopyObject(ctx, plain, "source", "~~")
	require.Error(t, err)
	_, err = services.CopyObject(ctx, plain, "source", "missing:destination")
	require.Error(t, err)

	sub := SubPath(plain, "prefix").(ObjectCopier)
	copied, err = sub.CopyObject(ctx, plain, "source", "destination")
	require.NoError(t, err)
	require.False(t, copied)
	_, err = sub.CopyObject(ctx, plain, "source", "~~")
	require.Error(t, err)

	source, _, err := resolveS3CopySource(plain, "source")
	require.NoError(t, err)
	require.Nil(t, source)
	_, _, err = resolveS3CopySource(SubPath(plain, "prefix"), "~~")
	require.Error(t, err)
	_, _, err = resolveS3CopySource(services, "missing:source")
	require.Error(t, err)
}

func TestObjectCopyRejectsIncompatibleEndpoints(t *testing.T) {
	copied, err := (&AwsSDKv2{endpoint: "https://s3-b.example.com"}).CopyObject(
		context.Background(), &AwsSDKv2{endpoint: "https://s3-a.example.com"}, "src", "dst",
	)
	require.NoError(t, err)
	require.False(t, copied)

	copied, err = (&MinioSDK{endpoint: "minio-b:9000"}).CopyObject(
		context.Background(), &MinioSDK{endpoint: "minio-a:9000"}, "src", "dst",
	)
	require.NoError(t, err)
	require.False(t, copied)

	copied, err = (&AliyunSDK{endpoint: "oss-b.example.com"}).CopyObject(
		context.Background(), &AliyunSDK{endpoint: "oss-a.example.com"}, "src", "dst",
	)
	require.NoError(t, err)
	require.False(t, copied)
}

func TestObjectCopyRejectsDifferentCredentialDomains(t *testing.T) {
	left := newObjectStorageCopyCredentialDomain("left-id", "left-secret")
	right := newObjectStorageCopyCredentialDomain("right-id", "right-secret")

	copied, err := (&AwsSDKv2{
		endpoint: "https://s3.example.com", copyCredentialDomain: left,
	}).CopyObject(context.Background(), &AwsSDKv2{
		endpoint: "https://s3.example.com", copyCredentialDomain: right,
	}, "src", "dst")
	require.NoError(t, err)
	require.False(t, copied)

	copied, err = (&MinioSDK{
		endpoint: "minio.example.com", copyCredentialDomain: left,
	}).CopyObject(context.Background(), &MinioSDK{
		endpoint: "minio.example.com", copyCredentialDomain: right,
	}, "src", "dst")
	require.NoError(t, err)
	require.False(t, copied)

	copied, err = (&AliyunSDK{
		endpoint: "oss.example.com", copyCredentialDomain: left,
	}).CopyObject(context.Background(), &AliyunSDK{
		endpoint: "oss.example.com", copyCredentialDomain: right,
	}, "src", "dst")
	require.NoError(t, err)
	require.False(t, copied)

	copied, err = (&QCloudSDK{copyCredentialDomain: left}).CopyObject(
		context.Background(), &QCloudSDK{copyCredentialDomain: right}, "src", "dst",
	)
	require.NoError(t, err)
	require.False(t, copied)
}

func TestObjectStorageCopyCredentialDomain(t *testing.T) {
	first := newObjectStorageCopyCredentialDomain("id", "secret", "token")
	require.True(t, first.matches(newObjectStorageCopyCredentialDomain("id", "secret", "token")))
	require.False(t, first.matches(newObjectStorageCopyCredentialDomain("id", "other", "token")))
	require.False(t, first.matches(newObjectStorageCopyCredentialDomain("", "", "")))
}

type readRangeRecordingObjectStorage struct {
	ObjectStorage
	mu    sync.Mutex
	reads []objectStorageReadRange
}

type blockingReadObjectStorage struct {
	ObjectStorage
	readStarted chan struct{}
	releaseRead chan struct{}
	readCount   atomic.Int64
}

type generatedRangeObjectStorage struct {
	dummyObjectStorage
	mu          sync.Mutex
	reads       []objectStorageReadRange
	readStarted chan struct{}
	readOnce    sync.Once
}

type notifyReadObjectStorage struct {
	ObjectStorage
	reads      atomic.Int64
	secondRead chan struct{}
}

type heldWriter struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

type blockingDataCache struct {
	fscache.DataCache
	updateStarted chan struct{}
	releaseUpdate chan struct{}
	updateCount   atomic.Int64
}

func (b *blockingReadObjectStorage) Read(ctx context.Context, key string, min *int64, max *int64) (io.ReadCloser, error) {
	if b.readCount.Add(1) == 1 {
		close(b.readStarted)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-b.releaseRead:
		}
	}
	return b.ObjectStorage.Read(ctx, key, min, max)
}

func (b *blockingDataCache) Set(ctx context.Context, key fscache.CacheKey, data fscache.Data, version fscache.ReadVersion) (bool, error) {
	if b.updateCount.Add(1) == 1 {
		close(b.updateStarted)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-b.releaseUpdate:
		}
	}
	return b.DataCache.Set(ctx, key, data, version)
}

func (g *generatedRangeObjectStorage) Read(
	_ context.Context,
	key string,
	min *int64,
	max *int64,
) (io.ReadCloser, error) {
	if g.readStarted != nil {
		g.readOnce.Do(func() { close(g.readStarted) })
	}
	g.mu.Lock()
	g.reads = append(g.reads, objectStorageReadRange{
		key: key,
		min: cloneInt64Pointer(min),
		max: cloneInt64Pointer(max),
	})
	g.mu.Unlock()
	if min == nil || max == nil || *max < *min {
		return nil, errors.New("expected a bounded range read")
	}
	return io.NopCloser(bytes.NewReader(make([]byte, *max-*min))), nil
}

func (s *notifyReadObjectStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	if s.reads.Add(1) == 2 {
		close(s.secondRead)
	}
	return s.ObjectStorage.Read(ctx, key, min, max)
}

func (g *generatedRangeObjectStorage) readRanges() []objectStorageReadRange {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]objectStorageReadRange(nil), g.reads...)
}

func (w *heldWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	return len(p), nil
}

func (r *readRangeRecordingObjectStorage) Read(ctx context.Context, key string, min *int64, max *int64) (io.ReadCloser, error) {
	r.mu.Lock()
	r.reads = append(r.reads, objectStorageReadRange{
		key: key,
		min: cloneInt64Pointer(min),
		max: cloneInt64Pointer(max),
	})
	r.mu.Unlock()
	return r.ObjectStorage.Read(ctx, key, min, max)
}

func (r *readRangeRecordingObjectStorage) lastRead() (objectStorageReadRange, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.reads) == 0 {
		return objectStorageReadRange{}, false
	}
	return r.reads[len(r.reads)-1], true
}

func cloneInt64Pointer(v *int64) *int64 {
	if v == nil {
		return nil
	}
	ret := *v
	return &ret
}

func TestS3FS(
	t *testing.T,
) {
	t.Run("default policy", func(t *testing.T) {
		testS3FS(t, 0)
	})
	t.Run("skip full file preloads", func(t *testing.T) {
		testS3FS(t, SkipFullFilePreloads)
	})
}

func testS3FS(
	t *testing.T,
	policy Policy,
) {

	getArgs := func(t *testing.T, name string) ObjectStorageArguments {
		return ObjectStorageArguments{
			Name:      name,
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		}
	}

	t.Run("file service", func(t *testing.T) {
		testFileService(t, policy, func(name string) FileService {
			ctx := context.Background()
			fs, err := NewS3FS(
				ctx,
				getArgs(t, name),
				DisabledCacheConfig,
				nil,
				true,
				false,
			)
			assert.Nil(t, err)

			// to test continuation
			switch storage := fs.storage.(type) {
			case *AwsSDKv2:
				storage.listMaxKeys = 5
			}

			return fs
		})
	})

	t.Run("list root", func(t *testing.T) {
		ctx := context.Background()
		fs, err := NewS3FS(
			ctx,
			getArgs(t, "test"),
			DisabledCacheConfig,
			nil,
			true,
			false,
		)
		assert.Nil(t, err)
		var counterSet, counterSet2 perfcounter.CounterSet
		ctx = perfcounter.WithCounterSet(ctx, &counterSet)
		ctx = perfcounter.WithCounterSet(ctx, &counterSet2)

		err = fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Data: []byte("foo"),
					Size: 3,
				},
			},
		})
		assert.Nil(t, err)
		// The disk-backed test object store is not a physical S3 boundary, so it
		// must not publish S3 accepted-byte facts.
		assert.Zero(t, counterSet.FileService.S3WriteSize.Load())
		assert.Zero(t, counterSet2.FileService.S3WriteSize.Load())

		entries, err := SortedList(fs.List(ctx, ""))
		assert.Nil(t, err)

		assert.True(t, len(entries) > 0)
		assert.True(t, counterSet.FileService.S3.List.Load() > 0)
		assert.True(t, counterSet2.FileService.S3.List.Load() > 0)
	})

	t.Run("mem caching file service", func(t *testing.T) {
		testCachingFileService(t, func() CachingFileService {
			ctx := context.Background()
			fs, err := NewS3FS(
				ctx,
				getArgs(t, "test"),
				CacheConfig{
					MemoryCapacity: ptrTo[toml.ByteSize](128 * 1024),
				},
				nil,
				false,
				false,
			)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("disk caching file service", func(t *testing.T) {
		testCachingFileService(t, func() CachingFileService {
			ctx := context.Background()
			fs, err := NewS3FS(
				ctx,
				getArgs(t, "name"),
				CacheConfig{
					MemoryCapacity: ptrTo[toml.ByteSize](1),
					DiskCapacity:   ptrTo[toml.ByteSize](128 * 1024),
					DiskPath:       ptrTo(t.TempDir()),
				},
				nil,
				false,
				false,
			)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("mem and disk caching file service", func(t *testing.T) {
		testCachingFileService(t, func() CachingFileService {
			ctx := context.Background()
			fs, err := NewS3FS(
				ctx,
				getArgs(t, "test"),
				CacheConfig{
					MemoryCapacity: ptrTo[toml.ByteSize](128 * 1024),
					DiskCapacity:   ptrTo[toml.ByteSize](128 * 1024),
					DiskPath:       ptrTo(t.TempDir()),
				},
				nil,
				false,
				false,
			)
			assert.Nil(t, err)
			return fs
		})
	})

}

// Delete can finish while a decoder still holds the old bytes. That reader
// may finish, but subsequent readers must see the deletion and the new file.
func TestFileServiceDeleteDuringMemoryFill(t *testing.T) {
	for _, backend := range []string{"local", "s3"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			config := CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}
			var fs FileService
			var err error
			if backend == "s3" {
				fs, err = NewS3FS(ctx, ObjectStorageArguments{Name: "qa", Endpoint: "disk", Bucket: t.TempDir()}, config, nil, false, false)
			} else {
				fs, err = NewLocalFS(ctx, "qa", t.TempDir(), config, nil)
			}
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })

			for _, policy := range []Policy{0, MemoryCacheNoEvict | PinnedObjectLifetime} {
				path := "ordinary"
				if policy.Any(MemoryCacheNoEvict) {
					path = "late"
				}
				t.Run(path, func(t *testing.T) {
					write := func(value string) {
						t.Helper()
						require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: int64(len(value)), Data: []byte(value)}}}))
					}
					read := func() *IOVector {
						v := &IOVector{FilePath: path, Policy: policy, Entries: []IOEntry{{
							Size: 3, CachedDataSize: 3, ToCacheData: CacheOriginalData,
							ShareDecoded: true,
						}}}
						t.Cleanup(v.Release)
						return v
					}
					write("old")
					old := read()
					old.Entries[0].ToCacheData.Decode = func(ctx context.Context, r io.Reader, b []byte, alloc CacheDataAllocator) (fscache.Data, error) {
						if err := fs.Delete(ctx, "qa:/"+path); err != nil {
							return nil, err
						}
						return CacheOriginalData.Decode(ctx, r, b, alloc)
					}
					require.NoError(t, fs.Read(ctx, old))
					require.Equal(t, "old", string(old.Entries[0].CachedData.Bytes()))
					require.True(t, moerr.IsMoErrCode(fs.Read(ctx, read()), moerr.ErrFileNotFound))
					write("new")
					current := read()
					require.NoError(t, fs.Read(ctx, current))
					require.Equal(t, "new", string(current.Entries[0].CachedData.Bytes()))
					hit := read()
					require.NoError(t, fs.ReadCache(ctx, hit))
					require.NotNil(t, hit.Entries[0].CachedData)
					require.Equal(t, "new", string(hit.Entries[0].CachedData.Bytes()))
				})
			}
		})
	}
}

func TestS3FSDeletedRangeCannotBeRepublished(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprint("async=", async), func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "data", Endpoint: "disk", Bucket: t.TempDir()},
				CacheConfig{DiskPath: &dir, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil, false, false)
			require.NoError(t, err)
			defer fs.Close(ctx)
			fs.SetAsyncUpdate(async)
			write := func(data string) error {
				return fs.Write(ctx, IOVector{FilePath: "dir/obj", Policy: SkipDiskCacheWrites,
					Entries: []IOEntry{{Size: int64(len(data)), Data: []byte(data)}}})
			}
			require.NoError(t, write("xoldz"))
			old := IOVector{FilePath: "dir/obj", Policy: SkipFullFilePreloads | SkipMemoryCache, Entries: []IOEntry{{
				Offset: 1, Size: 3,
				ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, b []byte, a CacheDataAllocator) (fscache.Data, error) {
					if err := fs.Delete(ctx, "data:/dir//obj"); err != nil {
						return nil, err
					}
					if err := write("xnewz"); err != nil {
						return nil, err
					}
					return CacheOriginalData.Decode(ctx, r, b, a)
				}},
			}}}
			defer old.Release()
			require.NoError(t, fs.Read(ctx, &old))
			require.Equal(t, "old", string(old.Entries[0].CachedData.Bytes()))
			fs.diskCache.Flush(ctx)
			next := IOVector{FilePath: "dir/obj", Policy: SkipFullFilePreloads | SkipMemoryCache,
				Entries: []IOEntry{{Offset: 1, Size: 3}}}
			defer next.Release()
			require.NoError(t, fs.Read(ctx, &next))
			require.Equal(t, "new", string(next.Entries[0].Data))
		})
	}
}

func TestS3FSRangeCostSamplesOnlyBufferedStorageReads(t *testing.T) {
	fs := newSelectedDecodeFS(t, true)
	cost := &fs.diskCache.downloads.rangeCost
	cost.latency = time.Hour.Seconds()
	ctx := t.Context()
	vec := IOVector{FilePath: "columns", Policy: SkipAllCache | SkipFullFilePreloads, Entries: []IOEntry{{Offset: 1, Size: 3}}}
	var reader io.ReadCloser
	vec.Entries[0].ReadCloserForRead = &reader
	require.NoError(t, fs.Read(ctx, &vec))
	b, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "bcd", string(b))
	require.NoError(t, reader.Close())
	require.NoError(t, reader.Close())
	require.Equal(t, time.Hour, cost.cost(0))

	vec.Entries = []IOEntry{{Offset: 1, Size: 3}}
	defer vec.Release()
	require.NoError(t, fs.Read(ctx, &vec))
	require.Equal(t, "bcd", string(vec.Entries[0].Data))
	require.Less(t, cost.cost(0), time.Hour)
}

func TestDynamicS3(t *testing.T) {
	ctx := WithSQLFileAccess(context.Background(), "sys", "moadmin")
	testFileService(t, 0, func(name string) FileService {
		buf := new(strings.Builder)
		w := csv.NewWriter(buf)
		err := w.Write([]string{
			"s3",
			"disk",
			"",
			t.TempDir(),
			"",
			"",
			time.Now().Format("2006-01-02.15:04:05.000000"),
			name,
		})
		assert.Nil(t, err)
		w.Flush()
		fs, path, err := GetForETL(ctx, nil, JoinPath(
			buf.String(),
			"foo/bar/baz",
		))
		assert.Nil(t, err)
		assert.Equal(t, path, "foo/bar/baz")
		return fs
	})
}

func TestDynamicS3Opts(t *testing.T) {
	ctx := WithSQLFileAccess(context.Background(), "sys", "moadmin")
	testFileService(t, 0, func(name string) FileService {
		buf := new(strings.Builder)
		w := csv.NewWriter(buf)
		err := w.Write([]string{
			"s3-opts",
			"endpoint=disk",
			"bucket=" + t.TempDir(),
			"prefix=" + time.Now().Format("2006-01-02.15:04:05.000000"),
			"name=" + name,
		})
		assert.Nil(t, err)
		w.Flush()
		fs, path, err := GetForETL(ctx, nil, JoinPath(
			buf.String(),
			"foo/bar/baz",
		))
		assert.Nil(t, err)
		assert.Equal(t, path, "foo/bar/baz")
		return fs
	})
}

func TestDynamicS3NoKey(t *testing.T) {
	ctx := WithParallelMode(WithSQLFileAccess(context.Background(), "sys", "moadmin"), ParallelForce)
	prefix := "etl-prefix"
	buf := new(strings.Builder)
	w := csv.NewWriter(buf)
	err := w.Write([]string{
		"s3-no-key",
		"disk",
		"",
		t.TempDir(),
		prefix,
		"s3-nokey",
	})
	assert.Nil(t, err)
	w.Flush()

	fs, path, err := GetForETL(ctx, nil, JoinPath(buf.String(), "foo.txt"))
	assert.Nil(t, err)
	assert.Equal(t, "foo.txt", path)
	s3fs, ok := fs.(*S3FS)
	assert.True(t, ok)
	assert.Equal(t, ParallelForce, s3fs.parallelMode)
	assert.Equal(t, prefix, s3fs.keyPrefix)
	assert.IsType(t, &diskObjectStorage{}, baseStorage(t, s3fs))
}

func TestDynamicMinio(t *testing.T) {
	ctx := WithParallelMode(WithSQLFileAccess(context.Background(), "sys", "moadmin"), ParallelForce)
	buf := new(strings.Builder)
	w := csv.NewWriter(buf)
	err := w.Write([]string{
		"minio",
		"http://127.0.0.1:9000",
		"us-east-1",
		"bucket",
		"ak",
		"sk",
		"pref",
		"minio-etl",
	})
	assert.Nil(t, err)
	w.Flush()

	fs, path, err := GetForETL(ctx, nil, JoinPath(buf.String(), "bar.txt"))
	assert.Nil(t, err)
	assert.Equal(t, "bar.txt", path)
	s3fs, ok := fs.(*S3FS)
	assert.True(t, ok)
	assert.Equal(t, ParallelForce, s3fs.parallelMode)
	assert.Equal(t, "pref", s3fs.keyPrefix)
	assert.IsType(t, &MinioSDK{}, baseStorage(t, s3fs))
}

func baseStorage(t *testing.T, fs *S3FS) ObjectStorage {
	trace, ok := fs.storage.(*objectStorageHTTPTrace)
	assert.True(t, ok)
	metrics, ok := trace.upstream.(*objectStorageMetrics)
	assert.True(t, ok)
	sem, ok := metrics.upstream.(*objectStorageSemaphore)
	assert.True(t, ok)
	return sem.upstream
}

func BenchmarkS3FS(b *testing.B) {
	cacheDir := b.TempDir()
	b.ResetTimer()

	ctx := context.Background()
	benchmarkFileService(ctx, b, func() FileService {
		fs, err := NewS3FS(
			ctx,
			ObjectStorageArguments{
				Name:      "bench",
				Endpoint:  "disk",
				IsMinio:   false,
				Region:    "",
				Bucket:    b.TempDir(),
				KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
				KeyID:     "",
				KeySecret: "",
			},
			CacheConfig{
				DiskPath: ptrTo(cacheDir),
			},
			nil,
			true,
			false,
		)
		assert.Nil(b, err)
		return fs
	})
}

func TestS3FSWithSubPath(t *testing.T) {
	testFileService(t, 0, func(name string) FileService {
		ctx := context.Background()
		fs, err := NewS3FS(
			ctx,
			ObjectStorageArguments{
				Name:      name,
				Endpoint:  "disk",
				Bucket:    t.TempDir(),
				KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
			},
			DisabledCacheConfig,
			nil,
			true,
			false,
		)
		assert.Nil(t, err)
		return SubPath(fs, "foo/")
	})
}

func BenchmarkS3ConcurrentRead(b *testing.B) {
	ctx := context.Background()

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "bench",
			Endpoint:  "disk",
			Bucket:    b.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		DisabledCacheConfig,
		nil,
		true,
		false,
	)
	if err != nil {
		b.Fatal(err)
	}
	if fs == nil {
		b.Fatal(err)
	}

	vector := IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size: 3,
				Data: []byte("foo"),
			},
		},
	}
	err = fs.Write(ctx, vector)
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		sem := make(chan struct{}, 128)
		for pb.Next() {
			sem <- struct{}{}
			go func() {
				defer func() {
					<-sem
				}()
				err := fs.Read(ctx, &IOVector{
					FilePath: "foo",
					Entries: []IOEntry{
						{
							Size: 3,
						},
					},
				})
				if err != nil {
					panic(err)
				}
			}()
		}
		for i := 0; i < cap(sem); i++ {
			sem <- struct{}{}
		}
	})

}

func TestSequentialS3Read(t *testing.T) {
	ctx := context.Background()

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "bench",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		DisabledCacheConfig,
		nil,
		true,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	if fs == nil {
		t.Fatal(err)
	}

	vector := IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size: 3,
				Data: []byte("foo"),
			},
		},
	}
	err = fs.Write(ctx, vector)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 128; i++ {
		err := fs.Read(ctx, &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: 3,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
	}

}

func TestS3RestoreFromCache(t *testing.T) {
	t.Skip("no longer valid since we delete cache files when calling Delete")
	ctx := context.Background()

	cacheDir := t.TempDir()
	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath: ptrTo(cacheDir),
		},
		nil,
		false,
		false,
	)
	assert.Nil(t, err)

	// write file
	err = fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: 3,
				Data: []byte("foo"),
			},
		},
	})
	assert.Nil(t, err)

	// write file without full file cache
	err = fs.Write(ctx, IOVector{
		FilePath: "quux",
		Entries: []IOEntry{
			{
				Size: 3,
				Data: []byte("foo"),
			},
		},
		Policy: SkipFullFilePreloads,
	})
	assert.Nil(t, err)
	err = fs.Read(ctx, &IOVector{
		FilePath: "quux",
		Entries: []IOEntry{
			{
				Size: 3,
			},
		},
	})
	assert.Nil(t, err)

	err = fs.Delete(ctx, "foo/bar")
	assert.Nil(t, err)

	logutil.Info("cache dir", zap.Any("dir", cacheDir))

	counterSet := new(perfcounter.CounterSet)
	ctx = perfcounter.WithCounterSet(ctx, counterSet)
	fs.restoreFromDiskCache(ctx)

	if n := counterSet.FileService.S3.Put.Load(); n != 1 {
		t.Fatalf("got %v", n)
	}

	vec := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: -1,
			},
		},
	}
	err = fs.Read(ctx, vec)
	assert.Nil(t, err)
	assert.Equal(t, []byte("foo"), vec.Entries[0].Data)

}

func TestS3PrefetchFile(t *testing.T) {
	ctx := context.Background()
	var pcSet perfcounter.CounterSet
	ctx = perfcounter.WithCounterSet(ctx, &pcSet)

	cacheDir := t.TempDir()
	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(cacheDir),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	assert.Nil(t, err)
	defer fs.Close(ctx)

	data := bytes.Repeat([]byte("abcd"), 2<<20)

	// write file
	err = fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: int64(len(data)),
				Data: data,
			},
		},
		Policy: SkipDiskCache | SkipMemoryCache,
	})
	assert.Nil(t, err)

	// preload
	err = fs.PrefetchFile(ctx, "foo/bar")
	assert.Nil(t, err)
	err = fs.PrefetchFile(ctx, "foo/bar")
	assert.Nil(t, err)
	fs.FlushCache(ctx)

	// read
	lastHit := int64(0)
	for i := 1; i < len(data); i += len(data) / 1000 {
		vec := &IOVector{
			FilePath: "foo/bar",
			Entries: []IOEntry{
				{
					Size: int64(i),
				},
			},
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)
		assert.Equal(t, data[:i], vec.Entries[0].Data)
		assert.Equal(t, lastHit+1, pcSet.FileService.Cache.Disk.Hit.Load())
		vec.Release()
		lastHit++
	}

}

func TestS3PrefetchFileDoesNotWaitForAsyncDiskFinalize(t *testing.T) {
	ctx := context.Background()
	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 20),
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{{
			Size: 11,
			Data: []byte("hello world"),
		}},
		Policy: SkipDiskCache | SkipMemoryCache,
	}))

	syncStarted, unblock := installBlockedDiskCacheFileSync(fs.diskCache)
	t.Cleanup(func() {
		unblock()
		fs.Close(ctx)
	})

	prefetchDone := make(chan error, 1)
	go func() {
		prefetchDone <- fs.PrefetchFile(ctx, "foo/bar")
	}()
	select {
	case <-syncStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async prefetch finalizer did not start")
	}
	select {
	case err := <-prefetchDone:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		unblock()
		t.Fatalf("prefetch waited for disk finalization: %v", <-prefetchDone)
	}

	diskPath := fs.diskCache.pathForFile("foo/bar")
	_, err = os.Stat(diskPath)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.True(t, fs.diskCache.isUpdating(diskPath))

	unblock()
	flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	fs.FlushCache(flushCtx)
	require.NoError(t, flushCtx.Err())
	data, err := os.ReadFile(diskPath)
	require.NoError(t, err)
	require.Equal(t, []byte("hello world"), data)
}

func TestS3FSReportsAmbiguousUploadOnlyOnRequest(t *testing.T) {
	failure := errors.New("lost upload response")
	vec := IOVector{FilePath: "manifest", Entries: []IOEntry{{Data: []byte("x"), Size: 1}}}
	ctx := WithFileServicePolicy(t.Context(), ReportAmbiguousWrites)
	put := &blockingObjectStorage{start: make(chan struct{}, 2), wait: make(chan struct{}), err: failure}
	close(put.wait)
	for _, fs := range []*S3FS{
		{storage: put},
		{storage: &mockParallelObjectStorage{err: failure, supports: true}, parallelMode: ParallelForce},
	} {
		require.Equal(t, failure, fs.Write(t.Context(), vec))
		err := fs.Write(ctx, vec)
		require.ErrorIs(t, err, failure)
		require.ErrorIs(t, err, ErrWriteOutcomeUnknown)
	}
	fs := &S3FS{storage: &mockParallelStorage{exists: true}}
	require.True(t, moerr.IsMoErrCode(fs.Write(ctx, vec), moerr.ErrFileAlreadyExists))
}

func TestS3FSWriteDiskCacheFinalizeMode(t *testing.T) {
	for _, test := range []struct {
		name  string
		async bool
	}{
		{name: "async", async: true},
		{name: "sync", async: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			fs, err := NewS3FS(
				ctx,
				ObjectStorageArguments{
					Name:      "s3",
					Endpoint:  "disk",
					Bucket:    t.TempDir(),
					KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
				},
				CacheConfig{
					DiskPath:     ptrTo(t.TempDir()),
					DiskCapacity: ptrTo[toml.ByteSize](1 << 20),
				},
				nil,
				false,
				false,
			)
			require.NoError(t, err)
			fs.SetAsyncUpdate(test.async)

			syncStarted, unblock := installBlockedDiskCacheFileSync(fs.diskCache)
			t.Cleanup(func() {
				unblock()
				fs.Close(ctx)
			})

			writeDone := make(chan error, 1)
			go func() {
				writeDone <- fs.Write(ctx, IOVector{
					FilePath: "foo/bar",
					Entries: []IOEntry{{
						Size: 11,
						Data: []byte("hello world"),
					}},
				})
			}()
			select {
			case <-syncStarted:
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("disk-cache finalization did not start")
			}

			diskPath := fs.diskCache.pathForFile("foo/bar")
			require.True(t, fs.diskCache.isUpdating(diskPath))
			if test.async {
				select {
				case err := <-writeDone:
					require.NoError(t, err)
				case <-time.After(diskCacheLifecycleTestTimeout):
					unblock()
					t.Fatalf("async write waited for disk finalization: %v", <-writeDone)
				}
				_, err = os.Stat(diskPath)
				require.ErrorIs(t, err, os.ErrNotExist)
			} else {
				select {
				case err := <-writeDone:
					t.Fatalf("synchronous write returned before disk finalization: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
			}

			unblock()
			if !test.async {
				require.NoError(t, <-writeDone)
			}
			flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
			defer cancel()
			fs.FlushCache(flushCtx)
			require.NoError(t, flushCtx.Err())
			data, err := os.ReadFile(diskPath)
			require.NoError(t, err)
			require.Equal(t, []byte("hello world"), data)
		})
	}
}

func TestS3FSFullObjectDiskCacheFillDoesNotRetainWholeObjectBuffer(t *testing.T) {
	ctx := context.Background()
	var pcSet perfcounter.CounterSet
	ctx = perfcounter.WithCounterSet(ctx, &pcSet)

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	assert.Nil(t, err)
	defer fs.Close(ctx)

	data := bytes.Repeat([]byte("abcd"), 1<<18)
	err = fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: int64(len(data)),
				Data: data,
			},
		},
		Policy: SkipDiskCache | SkipMemoryCache,
	})
	assert.Nil(t, err)

	vec := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Offset: 12345,
				Size:   7,
			},
		},
	}
	err = fs.Read(ctx, vec)
	assert.Nil(t, err)
	assert.Equal(t, data[12345:12352], vec.Entries[0].Data)
	assert.Less(t, cap(vec.Entries[0].Data), len(data)/16)
	assert.Equal(t, int64(1), pcSet.FileService.S3.Get.Load())
	vec.Release()

	// A read in async-update mode guarantees cache admission, not publication.
	// Wait on the explicit barrier before asserting that a later read hits disk.
	flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	fs.FlushCache(flushCtx)
	require.NoError(t, flushCtx.Err())

	hitVec := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Offset: 54321,
				Size:   11,
			},
		},
	}
	err = fs.Read(ctx, hitVec)
	assert.Nil(t, err)
	assert.Equal(t, data[54321:54332], hitVec.Entries[0].Data)
	assert.Equal(t, int64(1), pcSet.FileService.S3.Get.Load())
	assert.Equal(t, int64(1), pcSet.FileService.Cache.Disk.Hit.Load())
	hitVec.Release()
}

func TestS3FSFullObjectDiskCacheFillDoesNotReturnWholeObjectDataWithCachedData(t *testing.T) {
	ctx := context.Background()
	var pcSet perfcounter.CounterSet
	ctx = perfcounter.WithCounterSet(ctx, &pcSet)

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	assert.Nil(t, err)
	defer fs.Close(ctx)

	data := bytes.Repeat([]byte("abcd"), 1<<18)
	err = fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: int64(len(data)),
				Data: data,
			},
		},
		Policy: SkipDiskCache | SkipMemoryCache,
	})
	assert.Nil(t, err)

	vec := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size:        int64(len(data)),
				ToCacheData: CacheOriginalData,
			},
			{Offset: 1, Size: 3, Data: []byte("????????"), ToCacheData: CacheOriginalData},
		},
	}
	err = fs.Read(ctx, vec)
	assert.Nil(t, err)
	assert.NotNil(t, vec.Entries[0].CachedData)
	if vec.Entries[0].CachedData != nil {
		assert.Equal(t, data, vec.Entries[0].CachedData.Bytes())
	}
	assert.Nil(t, vec.Entries[0].Data)
	require.Equal(t, data[1:4], vec.Entries[1].Data)
	require.Equal(t, data[1:4], vec.Entries[1].CachedData.Bytes())
	assert.Equal(t, int64(1), pcSet.FileService.S3.Get.Load())
	vec.Release()
}

type diskCacheWaitLocker struct {
	sync.Mutex
	unlocked chan struct{}
}

func (l *diskCacheWaitLocker) Unlock() {
	l.Mutex.Unlock()
	select {
	case l.unlocked <- struct{}{}:
	default:
	}
}

func TestS3FSRangeCacheWaitStopsOnCancel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy Policy
	}{
		{name: "reading the cache entry"},
		{name: "filling the cache entry", policy: SkipDiskCacheReads},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, err := NewS3FS(
				ctx,
				ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
				CacheConfig{DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](1 << 20)},
				nil, false, false,
			)
			require.NoError(t, err)
			defer store.Close(ctx)
			store.SetAsyncUpdate(false) // exercise caller cancellation while a synchronous fill waits

			const path = "history/object"
			require.NoError(t, store.Write(ctx, IOVector{
				FilePath: path,
				Entries:  []IOEntry{{Size: 5, Data: []byte("abcde")}},
				Policy:   SkipAllCache,
			}))

			cache := store.diskCache
			locker := &diskCacheWaitLocker{unlocked: make(chan struct{}, 1)}
			for i := range cache.updatingPaths {
				cache.updatingPaths[i].cond = sync.Cond{L: locker}
			}
			vector := &IOVector{
				FilePath: path,
				Entries:  []IOEntry{{Offset: 1, Size: 3}},
				Policy:   tc.policy | SkipFullFilePreloads,
			}
			diskPath := rangeFilePath(cache.rangeDirectory(path), vector.Entries[0])
			release := holdDiskCacheUpdate(t, cache, diskPath)
			<-locker.unlocked
			readCtx, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			var readErr error
			go func() {
				defer close(done)
				readErr = store.Read(readCtx, vector)
			}()
			defer func() {
				cancel()
				release()
				<-done
				vector.Release()
			}()

			select {
			case <-locker.unlocked:
			case <-done:
				t.Fatalf("read returned before encountering the held range: %v", readErr)
			case <-time.After(2 * time.Second):
				t.Fatal("read did not reach the held disk-cache range")
			}
			cancel()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("cancellation left the read waiting for the cache writer")
			}
			if tc.policy.Any(SkipDiskCacheReads) {
				require.NoError(t, readErr)
				require.Equal(t, []byte("bcd"), vector.Entries[0].Data)
			} else {
				require.ErrorIs(t, readErr, context.Canceled)
			}
			require.True(t, cache.isUpdating(diskPath), "cancelling a waiter must not release the writer")
		})
	}
}

func TestS3FSColdLockReadEligibility(t *testing.T) {
	fs := &S3FS{memCache: &MemCache{}, diskCache: &DiskCache{}}
	ctx := WithSmallExtentReads(t.Context())
	entry := IOEntry{Offset: minExpensiveRangeReadSpan, Size: rangeReadSmall, ToCacheData: CacheOriginalData}
	check := func(e IOEntry, policy Policy) bool {
		return fs.preferMinimalReadOnMiss(ctx, &IOVector{Entries: []IOEntry{e}, Policy: policy})
	}
	require.True(t, check(entry, 0))
	require.False(t, fs.preferMinimalReadOnMiss(t.Context(), &IOVector{Entries: []IOEntry{entry}}))
	fs.rawStorage = &HDFS{}
	require.False(t, check(entry, 0))
	fs.rawStorage = nil
	require.False(t, check(entry, SkipDiskCacheWrites))
	require.False(t, fs.preferMinimalReadOnMiss(ctx, &IOVector{Entries: []IOEntry{entry, entry}}))
	for _, mutate := range []func(*IOEntry){
		func(e *IOEntry) { e.Offset-- },
		func(e *IOEntry) { e.Size++ },
		func(e *IOEntry) { e.Size = -1 },
		func(e *IOEntry) { e.ToCacheData = CacheDataConstructor{} },
		func(e *IOEntry) { e.WriterForRead = io.Discard },
		func(e *IOEntry) { e.ReadCloserForRead = new(io.ReadCloser) },
	} {
		e := entry
		mutate(&e)
		require.False(t, check(e, 0), "%+v", e)
	}
}

func TestS3FSColdLockReadUnexpectedEOF(t *testing.T) {
	const end = 10 << 20
	const size = 16
	for _, sdk := range []string{"aws", "minio"} {
		t.Run(sdk, func(t *testing.T) {
			ctx := WithSmallExtentReads(t.Context())
			cancelCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch path.Base(r.URL.Path) {
				case "missing":
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, awsS3ErrorXML("NoSuchKey", "missing object"))
				case "cancel":
					cancel()
					<-r.Context().Done()
				default:
					assert.Contains(t, []string{"bytes=10485760-10485775", "bytes=10485767-10485782"}, r.Header.Get("Range"))
					w.Header().Set("Content-Range", "bytes */10485760")
					w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
					_, _ = io.WriteString(w, awsS3ErrorXML("InvalidRange", "outside object"))
				}
			}))
			defer server.Close()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: server.URL, IsMinio: sdk == "minio",
				Bucket: "bucket", Region: "us-east-1", KeyID: "id", KeySecret: "secret", NoBucketValidation: true},
				CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20), DiskCapacity: ptrTo[toml.ByteSize](1 << 20),
					DiskPath: ptrTo(t.TempDir())}, nil, false, false)
			require.NoError(t, err)
			defer fs.Close(ctx)
			read := func(ctx context.Context, key string, off int64) error {
				v := IOVector{FilePath: key, Entries: []IOEntry{{Offset: off, Size: size, ToCacheData: CacheOriginalData}}}
				defer v.Release()
				return fs.Read(ctx, &v)
			}
			for _, off := range []int64{end, end + 7} {
				err := read(ctx, "object", off)
				assert.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "offset %d: %v", off, err)
			}
			err = read(ctx, "missing", end)
			assert.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
			require.ErrorIs(t, read(cancelCtx, "cancel", end), context.Canceled)
		})
	}
}

func TestS3FSColdLockReadDoesNotFillDisk(t *testing.T) {
	ctx := t.Context()
	lockRead := WithSmallExtentReads(ctx)
	const key = "cold"
	const off, size = minExpensiveRangeReadSpan + 17, int64(43229)
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
		CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20), DiskCapacity: ptrTo[toml.ByteSize](32 << 20),
			DiskPath: ptrTo(t.TempDir())}, nil, false, false)
	require.NoError(t, err)
	defer fs.Close(ctx)
	fs.SetAsyncUpdate(false)
	data := make([]byte, off+size+2)
	for i := range data {
		data[i] = byte(i % 251)
	}
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: key, Policy: SkipAllCache,
		Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
	rec := &readRangeRecordingObjectStorage{ObjectStorage: fs.storage}
	fs.storage = rec
	entry := IOEntry{Offset: off, Size: size, ToCacheData: CacheOriginalData}
	read := func(ctx context.Context, offset int64) {
		t.Helper()
		v := IOVector{FilePath: key, Entries: []IOEntry{entry}}
		v.Entries[0].Offset = offset
		defer v.Release()
		require.NoError(t, fs.Read(ctx, &v))
		require.Equal(t, data[offset:offset+size], v.Entries[0].CachedData.Bytes())
		require.Zero(t, v.Policy)
	}

	// Under memory pressure, a repeat miss may issue another GET, but it
	// must not start a whole-file fill or leave a raw disk range behind.
	func() {
		held := fs.memCache.AllocateCacheData(ctx, 1<<20)
		defer held.Release()
		read(lockRead, off)
		read(lockRead, off)
	}()
	r := objectStorageReadRange{key: key, min: ptrTo(off), max: ptrTo(off + size)}
	require.Equal(t, []objectStorageReadRange{r, r}, rec.reads)
	require.NoFileExists(t, fs.diskCache.pathForFile(key))
	require.NoFileExists(t, rangeFilePath(fs.diskCache.rangeDirectory(key), entry))

	read(lockRead, off)
	read(lockRead, off) // decoded memory hit
	require.Equal(t, []objectStorageReadRange{r, r, r}, rec.reads)
	read(ctx, off+1) // ordinary miss still fills the full file
	require.Len(t, rec.reads, 4)
	require.Equal(t, ptrTo(int64(0)), rec.reads[3].min)
	require.Nil(t, rec.reads[3].max)
	require.FileExists(t, fs.diskCache.pathForFile(key))
	read(lockRead, off+2) // no decoded hit here: reuse the existing disk file
	require.Len(t, rec.reads, 4)
}

func TestS3FSRangeReadSkipsFullObjectDiskCacheUpdate(t *testing.T) {
	ctx := context.Background()
	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	assert.Nil(t, err)
	defer fs.Close(ctx)

	data := bytes.Repeat([]byte("abcd"), 1<<10)
	err = fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: int64(len(data)),
				Data: data,
			},
		},
		Policy: SkipDiskCache | SkipMemoryCache,
	})
	assert.Nil(t, err)

	updatingPath := fs.diskCache.pathForFile("foo/bar")
	doneUpdate := holdDiskCacheUpdate(t, fs.diskCache, updatingPath)
	released := false
	release := func() {
		if !released {
			doneUpdate()
			released = true
		}
	}
	defer release()

	fullObjectVec := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: int64(len(data)),
			},
		},
	}
	doneMerge, waitMerge := fs.ioMerger.Merge(fs.readMergeKey(fullObjectVec), maxIOWaitDuration)
	assert.NotNil(t, doneMerge)
	assert.Nil(t, waitMerge)
	releasedMerge := false
	releaseMerge := func() {
		if !releasedMerge {
			doneMerge()
			releasedMerge = true
		}
	}
	defer releaseMerge()

	type readResult struct {
		data []byte
		err  error
	}
	readDone := make(chan readResult, 1)
	go func() {
		vec := &IOVector{
			FilePath: "foo/bar",
			Entries: []IOEntry{
				{
					Offset: 123,
					Size:   7,
				},
			},
		}
		err := fs.Read(ctx, vec)
		defer vec.Release()
		if err != nil {
			readDone <- readResult{err: err}
			return
		}
		readDone <- readResult{data: append([]byte(nil), vec.Entries[0].Data...)}
	}()

	select {
	case result := <-readDone:
		assert.Nil(t, result.err)
		assert.Equal(t, data[123:130], result.data)
		assert.True(t, fs.diskCache.isUpdating(updatingPath))
	case <-time.After(2 * time.Second):
		releaseMerge()
		release()
		result := <-readDone
		t.Fatalf("range read waited for full-object disk cache update or io merge: %v", result.err)
	}
}

func TestS3FSRangeReadSkipsFullObjectIOMergeBeforeDiskCacheUpdate(t *testing.T) {
	ctx := context.Background()
	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	assert.Nil(t, err)
	defer fs.Close(ctx)

	data := bytes.Repeat([]byte("abcd"), 1<<10)
	err = fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: int64(len(data)),
				Data: data,
			},
		},
		Policy: SkipDiskCache | SkipMemoryCache,
	})
	assert.Nil(t, err)

	recorder := &readRangeRecordingObjectStorage{
		ObjectStorage: fs.storage,
	}
	fs.storage = recorder

	fullObjectVec := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: int64(len(data)),
			},
		},
	}
	doneMerge, waitMerge := fs.ioMerger.Merge(fs.readMergeKey(fullObjectVec), maxIOWaitDuration)
	assert.NotNil(t, doneMerge)
	assert.Nil(t, waitMerge)
	releasedMerge := false
	releaseMerge := func() {
		if !releasedMerge {
			doneMerge()
			releasedMerge = true
		}
	}
	defer releaseMerge()

	type readResult struct {
		data []byte
		err  error
	}
	readDone := make(chan readResult, 1)
	go func() {
		vec := &IOVector{
			FilePath: "foo/bar",
			Entries: []IOEntry{
				{
					Offset: 123,
					Size:   7,
				},
			},
		}
		err := fs.Read(ctx, vec)
		defer vec.Release()
		if err != nil {
			readDone <- readResult{err: err}
			return
		}
		readDone <- readResult{data: append([]byte(nil), vec.Entries[0].Data...)}
	}()

	select {
	case result := <-readDone:
		assert.Nil(t, result.err)
		assert.Equal(t, data[123:130], result.data)
		assert.True(t, fs.ioMerger.IsMerging(fs.readMergeKey(fullObjectVec)))
		assert.False(t, fs.diskCache.isUpdating(fs.diskCache.pathForFile("foo/bar")))
		read, ok := recorder.lastRead()
		assert.True(t, ok)
		if assert.NotNil(t, read.min) {
			assert.Equal(t, int64(123), *read.min)
		}
		if assert.NotNil(t, read.max) {
			assert.Equal(t, int64(130), *read.max)
		}
	case <-time.After(2 * time.Second):
		releaseMerge()
		result := <-readDone
		t.Fatalf("range read waited for full-object io merge before disk cache update: %v", result.err)
	}
}

func TestS3FSFullObjectFallbackWait(t *testing.T) {
	const far = 9 << 20
	short := shortIOWaitDuration
	both := short + time.Second
	cancelExact := short + time.Second/2
	for _, tc := range []struct {
		name      string
		last      int64
		holdRange bool
		deadline  time.Duration
		wantWait  time.Duration
		wantGETs  int
	}{
		{"cancel full", far, false, short / 2, short / 2, 0},
		{"at threshold", minExpensiveRangeReadSpan - 3, false, 30 * time.Second, short, 1},
		{"sparse", far, false, 30 * time.Second, short, 2},
		{"cancel exact", far, true, cancelExact, cancelExact, 0},
		{"busy sparse range", far, true, 30 * time.Second, both, 2},
		{"busy nearby range", 32, true, 30 * time.Second, both, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := newReadContractFS(t, "S3", t.TempDir(), true).(*S3FS)
			storage := &generatedRangeObjectStorage{}
			fs.storage = storage
			synctest.Test(t, func(t *testing.T) {
				v := declinedRanges(0, tc.last)
				defer v.Release()
				full := fs.readMergeKey(v)
				release, _ := fs.ioMerger.merge(full)
				require.NotNil(t, release)
				defer release()
				exact, ok := fs.fallbackRangeMergeKey(v)
				require.True(t, ok)
				if tc.holdRange {
					finish, _ := fs.ioMerger.merge(exact)
					require.NotNil(t, finish)
					defer finish()
				}

				ctx, cancel := context.WithTimeout(t.Context(), tc.deadline)
				defer cancel()
				start := time.Now()
				err := fs.Read(ctx, v)
				require.Equal(t, tc.wantWait, time.Since(start))
				require.True(t, fs.ioMerger.IsMerging(full), "only the leader can release its merge")
				require.Equal(t, tc.holdRange, fs.ioMerger.IsMerging(exact))
				reads := storage.readRanges()
				require.Len(t, reads, tc.wantGETs)
				if tc.wantGETs == 0 {
					require.ErrorIs(t, err, context.DeadlineExceeded)
					return
				}
				require.NoError(t, err)
				for _, entry := range v.Entries {
					require.Equal(t, []byte{0, 0, 0}, entry.CachedData.Bytes())
				}
				if tc.wantGETs == 2 {
					for _, read := range reads {
						require.Equal(t, int64(3), *read.max-*read.min, "do not download the gap")
					}
				}
			})
		})
	}
}

func TestS3FSFullObjectFallbackSharesSparseRead(t *testing.T) {
	fs := newReadContractFS(t, "S3", t.TempDir(), true).(*S3FS)
	synctest.Test(t, func(t *testing.T) {
		// Release cached allocations before leaving the synctest bubble.
		defer fs.memCache.Close(t.Context())
		storage := &blockingReadObjectStorage{
			ObjectStorage: &generatedRangeObjectStorage{},
			readStarted:   make(chan struct{}),
			releaseRead:   make(chan struct{}),
		}
		fs.storage = storage
		const far = 9 << 20
		full := fs.readMergeKey(declinedRanges(0, far))
		release, _ := fs.ioMerger.merge(full)
		require.NotNil(t, release)
		defer release()

		// A range fetch just slower than the whole-object wait should
		// still be shared by all readers.
		const readers = 4
		results := make(chan error, readers)
		vectors := make([]*IOVector, readers)
		for i := range vectors {
			v := declinedRanges(0, far)
			defer v.Release()
			vectors[i] = v
			go func() { results <- fs.Read(t.Context(), v) }()
		}
		<-storage.readStarted
		time.Sleep(220 * time.Millisecond)
		close(storage.releaseRead)
		for range readers {
			assert.NoError(t, <-results)
		}
		require.Equal(t, int64(2), storage.readCount.Load())
		require.True(t, fs.ioMerger.IsMerging(full))
		for _, v := range vectors {
			for _, e := range v.Entries {
				require.Equal(t, []byte{0, 0, 0}, e.CachedData.Bytes())
			}
		}
	})
}

func TestS3FSExpensiveRangeHasBoundedPerEntryFallback(t *testing.T) {
	ctx := context.Background()
	originalShortWait := shortIOWaitDuration
	originalMaxWait := maxIOWaitDuration
	shortIOWaitDuration = time.Millisecond
	maxIOWaitDuration = 5 * time.Millisecond
	t.Cleanup(func() {
		shortIOWaitDuration = originalShortWait
		maxIOWaitDuration = originalMaxWait
	})

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)

	storage := &generatedRangeObjectStorage{}
	fs.storage = storage
	var rc io.ReadCloser
	vector := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{Offset: 0, Size: 1},
			{Offset: 9 << 20, Size: 1, ReadCloserForRead: &rc, ToCacheData: CacheOriginalData},
		},
	}
	doneMerge, waitMerge := fs.ioMerger.Merge(fs.readMergeKey(vector), maxIOWaitDuration)
	require.NotNil(t, doneMerge)
	require.Nil(t, waitMerge)
	releaseMerge := sync.OnceFunc(doneMerge)
	t.Cleanup(func() {
		releaseMerge()
		vector.Release()
		fs.Close(ctx)
	})

	readDone := make(chan error, 1)
	go func() {
		readDone <- fs.Read(context.Background(), vector)
	}()
	select {
	case err := <-readDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		releaseMerge()
		select {
		case <-readDone:
		case <-time.After(time.Second):
			t.Fatal("follower did not terminate after releasing the merge leader")
		}
		t.Fatal("follower with no caller deadline did not reach a bounded fallback")
	}

	require.NotNil(t, rc)
	raw, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	require.Len(t, raw, 1)
	require.NotNil(t, vector.Entries[1].CachedData)
	require.Equal(t, raw, vector.Entries[1].CachedData.Bytes())

	reads := storage.readRanges()
	require.Len(t, reads, 2)
	ranges := make(map[int64]int64, len(reads))
	for _, read := range reads {
		ranges[*read.min] = *read.max
	}
	require.Equal(t, map[int64]int64{0: 1, 9 << 20: (9 << 20) + 1}, ranges)

	late := &IOVector{FilePath: vector.FilePath, Policy: MemoryCacheNoEvict, Entries: []IOEntry{
		{Size: 1}, {Offset: 9 << 20, Size: 1},
	}}
	require.NoError(t, fs.Read(ctx, late))
	defer late.Release()
	require.ElementsMatch(t, reads, storage.readRanges()[len(reads):], "an unpinned read also fetches only the two requested bytes")
}

func TestS3FSSparseReadRanges(t *testing.T) {
	const far = 9 << 20
	root := t.TempDir()
	fs := newReadContractFS(t, "S3", root, false).(*S3FS)
	// A sparse object keeps the fixture small and makes the far byte distinct.
	file, err := os.Create(path.Join(root, "object"))
	require.NoError(t, err)
	prefix := make([]byte, 127)
	for i := range prefix {
		prefix[i] = byte(i + 1)
	}
	_, err = file.Write(prefix)
	require.NoError(t, err)
	_, err = file.WriteAt([]byte{0xfe}, far)
	require.NoError(t, err)
	require.NoError(t, file.Truncate((16<<20)+1))
	require.NoError(t, file.Close())
	storage := fs.storage

	for _, tc := range []struct {
		name      string
		n, stride int
		wantBytes int64
		policy    Policy
	}{
		{"adjacent", 127, 1, 128, MemoryCacheNoEvict},
		{"many small gaps and one distant byte", 10, 2, 20, SkipAllCache},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meter := &cacheFillReadMeter{ObjectStorage: storage}
			fs.storage = meter
			var out bytes.Buffer
			var reader io.ReadCloser
			v := IOVector{FilePath: "object", Policy: tc.policy, Entries: []IOEntry{
				{Offset: far, Size: 1, WriterForRead: &out},
			}}
			for i := tc.n - 1; i >= 0; i-- {
				v.Entries = append(v.Entries, IOEntry{Offset: int64(i * tc.stride), Size: 1})
			}
			v.Entries = append(v.Entries, IOEntry{Size: 2}, IOEntry{Size: 2, WriterForRead: &out, ReadCloserForRead: &reader, ToCacheData: CacheOriginalData})
			defer v.Release()
			require.NoError(t, fs.Read(t.Context(), &v))
			for _, e := range v.Entries[1 : len(v.Entries)-1] {
				require.Equal(t, prefix[e.Offset:e.Offset+e.Size], e.Data)
			}
			require.Equal(t, []byte{0xfe, 1, 2}, out.Bytes(), "write in caller order")
			require.NotNil(t, reader)
			b, err := io.ReadAll(reader)
			require.NoError(t, err)
			require.NoError(t, reader.Close())
			require.Equal(t, prefix[:2], b)
			require.Equal(t, b, v.Entries[len(v.Entries)-1].CachedData.Bytes())
			require.Equal(t, 2, meter.opens)
			require.Equal(t, meter.opens, meter.closes)
			require.Equal(t, tc.wantBytes, meter.bytes.Load())
		})
	}
	for _, tc := range []struct {
		name                      string
		streamFirst, disk, sparse bool
	}{
		{"buffer first with disk cache", false, true, false},
		{"reader first", true, false, false},
		{"reader first in a sparse vector", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readerFS := newReadContractFS(t, "S3", root, tc.disk).(*S3FS)
			meter := &cacheFillReadMeter{ObjectStorage: readerFS.storage}
			readerFS.storage = meter
			var reader io.ReadCloser
			v := IOVector{FilePath: "object", Entries: []IOEntry{
				{Size: 1}, {Offset: 1, Size: 8 << 20, ReadCloserForRead: &reader},
			}}
			if tc.streamFirst {
				v.Entries[0], v.Entries[1] = v.Entries[1], v.Entries[0]
			}
			if tc.sparse {
				v.Entries = append(v.Entries, IOEntry{Offset: far, Size: 1})
			}
			defer v.Release()
			require.NoError(t, readerFS.Read(t.Context(), &v))
			require.NotNil(t, reader)
			defer reader.Close()
			buffered := len(v.Entries) - 1
			require.EqualValues(t, buffered, meter.bytes.Load())
			var b [1]byte
			_, err := io.ReadFull(reader, b[:])
			require.NoError(t, err)
			require.Equal(t, prefix[1], b[0])
			require.EqualValues(t, buffered+1, meter.bytes.Load())
		})
	}

	t.Run("compact writers only cache a complete object", func(t *testing.T) {
		data := append(bytes.Clone(prefix), 0)
		require.NoError(t, os.WriteFile(path.Join(root, "small"), data, 0600))
		readerFS := newReadContractFS(t, "S3", root, true).(*S3FS)
		meter := &cacheFillReadMeter{ObjectStorage: readerFS.storage}
		readerFS.storage = meter
		for _, object := range []string{"small", "object"} {
			for round := range 2 {
				var out bytes.Buffer
				v := IOVector{FilePath: object, Entries: []IOEntry{{Size: 1}}}
				for i := 1; i < len(data); i++ {
					v.Entries = append(v.Entries, IOEntry{Offset: int64(i), Size: 1, WriterForRead: &out})
				}
				wantFirst := data[0]
				if object == "small" && round == 0 {
					wantFirst ^= 0xff
					v.Entries[len(v.Entries)-1].WriterForRead = writerFunc(func(p []byte) (int, error) {
						v.Entries[0].Data[0] = wantFirst
						return out.Write(p)
					})
				}
				before, opens := meter.bytes.Load(), meter.opens
				require.NoError(t, readerFS.Read(t.Context(), &v))
				require.Equal(t, []byte{wantFirst}, v.Entries[0].Data)
				require.Equal(t, data[1:], out.Bytes())
				v.Release()
				wantGETs, wantBytes := 1, len(data)+1
				if object == "small" {
					wantBytes = len(data)
					if round == 1 {
						wantGETs, wantBytes = 0, 0
					}
				}
				require.Equal(t, wantGETs, meter.opens-opens)
				require.EqualValues(t, wantBytes, meter.bytes.Load()-before)
			}
		}
		// Replacement after the GET revokes publication of its old bytes.
		ctx := t.Context()
		require.NoError(t, os.WriteFile(path.Join(root, "replaced"), []byte("ab"), 0600))
		replace := writerFunc(func(p []byte) (int, error) {
			require.Equal(t, "b", string(p))
			require.NoError(t, readerFS.Delete(ctx, "replaced"))
			require.NoError(t, readerFS.Write(ctx, IOVector{FilePath: "replaced", Policy: SkipAllCache, Entries: []IOEntry{{Size: 2, Data: []byte("cd")}}}))
			return len(p), nil
		})
		v := IOVector{FilePath: "replaced", Entries: []IOEntry{{Size: 1}, {Offset: 1, Size: 1, WriterForRead: replace}}}
		require.NoError(t, readerFS.Read(ctx, &v))
		v.Release()
		v = IOVector{FilePath: "replaced", Entries: []IOEntry{{Size: 2}}}
		require.NoError(t, readerFS.Read(ctx, &v))
		defer v.Release()
		require.Equal(t, "cd", string(v.Entries[0].Data))
	})

	t.Run("bounded batch and early writer failure", func(t *testing.T) {
		meter := &cacheFillReadMeter{ObjectStorage: storage}
		fs.storage = meter
		v := IOVector{FilePath: "object", Policy: SkipAllCache}
		for i := range 64 {
			v.Entries = append(v.Entries, IOEntry{Offset: int64(i) << 14, Size: 16 << 10, WriterForRead: io.Discard})
		}
		v.Entries[0].WriterForRead = writerFunc(func([]byte) (int, error) { return 0, io.ErrClosedPipe })
		require.ErrorIs(t, fs.Read(t.Context(), &v), io.ErrClosedPipe)
		require.Equal(t, 1, meter.opens)
		require.LessOrEqual(t, meter.bytes.Load(), int64(256<<10))
		v.Entries[0].WriterForRead = io.Discard
		require.NoError(t, fs.Read(t.Context(), &v))
		require.LessOrEqual(t, meter.opens-1, 4)

		before := meter.bytes.Load()
		v.Entries = []IOEntry{{Size: 1, WriterForRead: &failingWriter{limit: 0, err: io.ErrClosedPipe}},
			{Offset: 1, Size: 1 << 20}}
		require.ErrorIs(t, fs.Read(t.Context(), &v), io.ErrClosedPipe)
		require.EqualValues(t, 1, meter.bytes.Load()-before, "failing writer leaves the later buffer unread")
		require.Equal(t, meter.opens, meter.closes)
	})
	t.Run("large dual output streams one object version", func(t *testing.T) {
		payload := bytes.Repeat([]byte("old"), 128<<10)
		require.NoError(t, os.WriteFile(path.Join(root, "replay"), payload, 0600))
		require.NoError(t, os.WriteFile(path.Join(root, "new"), []byte("changed"), 0600))
		meter := &cacheFillReadMeter{ObjectStorage: storage}
		fs.storage = meter
		var rc io.ReadCloser
		var dst bytes.Buffer
		w := writerFunc(func(p []byte) (int, error) {
			if dst.Len() == 0 {
				require.Less(t, meter.bytes.Load(), int64(len(payload)), "first write precedes the end of the GET")
				require.NoError(t, os.Rename(path.Join(root, "new"), path.Join(root, "replay")))
			}
			return dst.Write(p)
		})
		v := &IOVector{FilePath: "replay", Policy: SkipAllCache,
			Entries: []IOEntry{{Size: -1, WriterForRead: w, ReadCloserForRead: &rc}}}
		require.NoError(t, fs.Read(t.Context(), v))
		defer v.Release()
		require.NotNil(t, rc)
		got, err := io.ReadAll(rc)
		require.NoError(t, rc.Close())
		require.NoError(t, err)
		require.True(t, bytes.Equal(payload, dst.Bytes()), "writer returned %d bytes from the original object", dst.Len())
		require.True(t, bytes.Equal(dst.Bytes(), got), "reader replayed %d of %d original bytes", len(got), dst.Len())
		require.Equal(t, 1, meter.opens)
		require.Equal(t, meter.opens, meter.closes)

		rc = nil
		v.Entries[0].WriterForRead = &failingWriter{limit: 1, err: io.ErrClosedPipe}
		require.ErrorIs(t, fs.Read(t.Context(), v), io.ErrClosedPipe)
		require.Nil(t, rc)
	})
	t.Run("writer failure stops before the next window", func(t *testing.T) {
		meter := &cacheFillReadMeter{ObjectStorage: storage}
		fs.storage = meter
		dst := &failingWriter{limit: 1, err: io.ErrClosedPipe}
		v := IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{{Size: 1, WriterForRead: dst}}}
		for i := range 9 {
			v.Entries = append(v.Entries, IOEntry{Offset: int64(i) * (2 << 20), Size: 1})
		}
		defer v.ReleaseReadResultOnError()
		require.ErrorIs(t, fs.Read(t.Context(), &v), dst.err)
		require.Equal(t, prefix[:1], dst.received.Bytes())
		require.Equal(t, 1, meter.opens)
		require.Equal(t, meter.opens, meter.closes)
		require.EqualValues(t, 1, meter.bytes.Load())
	})

	for _, tc := range []struct {
		name                string
		count, stride, last int
		wantGETs, wantBytes int
	}{
		{"eight extents", 8, 2 << 20, 14 << 20, 8, 8},
		{"nine extents", 9, 2 << 20, 16 << 20, 8, (2 << 20) + 8},
		{"one distant extent", 10, 2, far, 2, 18},
		{"largest hole", 10, far, 128 << 20, 8, 2*(far-1) + 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := os.Create(path.Join(root, "ranges"))
			require.NoError(t, err)
			v := IOVector{FilePath: "ranges", Policy: SkipAllCache}
			for i := range tc.count {
				offset := int64(i * tc.stride)
				if i == tc.count-1 {
					offset = int64(tc.last)
				}
				_, err := f.WriteAt([]byte{byte(i + 1)}, offset)
				require.NoError(t, err)
				v.Entries = append(v.Entries, IOEntry{Offset: offset, Size: 1})
			}
			require.NoError(t, f.Close())
			meter := &cacheFillReadMeter{ObjectStorage: storage}
			fs.storage = meter
			defer v.Release()
			require.NoError(t, fs.Read(t.Context(), &v))
			for i, entry := range v.Entries {
				require.Equal(t, []byte{byte(i + 1)}, entry.Data)
			}
			require.Equal(t, tc.wantGETs, meter.opens)
			require.Equal(t, meter.opens, meter.closes)
			require.EqualValues(t, tc.wantBytes, meter.bytes.Load())
		})
	}
}

func TestS3FSCacheFillDoesNotWaitForNonProducingLeader(t *testing.T) {
	ctx := context.Background()
	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)
	safeToRelease := true
	t.Cleanup(func() {
		if safeToRelease {
			fs.Close(ctx)
		}
	})

	data := []byte{1, 2}
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries:  []IOEntry{{Size: int64(len(data)), Data: data}},
		Policy:   SkipAllCache,
	}))
	storage := &notifyReadObjectStorage{ObjectStorage: fs.storage, secondRead: make(chan struct{})}
	fs.storage = storage

	writer := &heldWriter{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	releaseWriter := sync.OnceFunc(func() { close(writer.release) })
	leaderVector := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{{
			Offset:        0,
			Size:          1,
			WriterForRead: writer,
		}},
	}
	followerVector := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{Offset: 0, Size: 1},
			{Offset: 1, Size: 1},
		},
	}
	t.Cleanup(func() {
		if safeToRelease {
			followerVector.Release()
		}
	})
	require.False(t, fs.readMergeKey(leaderVector).CacheFill)
	require.True(t, fs.readMergeKey(followerVector).CacheFill)
	require.True(t, fs.readMergeKey(leaderVector).FullObject)
	require.True(t, fs.readMergeKey(followerVector).FullObject)
	require.NotEqual(t, fs.readMergeKey(leaderVector), fs.readMergeKey(followerVector))

	leaderDone := make(chan error, 1)
	go func() { leaderDone <- fs.Read(ctx, leaderVector) }()
	t.Cleanup(func() {
		releaseWriter()
		select {
		case err := <-leaderDone:
			assert.NoError(t, err)
		case <-time.After(10 * time.Second):
			safeToRelease = false
			t.Error("non-cache-producing leader did not terminate")
		}
	})
	select {
	case <-writer.started:
	case <-time.After(5 * time.Second):
		t.Fatal("non-cache-producing leader did not reach its writer")
	}
	require.False(t, fs.ioMerger.IsMerging(fs.readMergeKey(leaderVector)))
	require.EqualValues(t, 1, storage.reads.Load())

	followerCtx, cancelFollower := context.WithCancel(ctx)
	followerResult := make(chan error, 1)
	followerDone := make(chan struct{})
	go func() {
		defer close(followerDone)
		followerResult <- fs.Read(followerCtx, followerVector)
	}()
	t.Cleanup(func() {
		cancelFollower()
		releaseWriter()
		select {
		case <-followerDone:
		case <-time.After(10 * time.Second):
			safeToRelease = false
			t.Error("cache-producing follower did not exit during cleanup")
		}
	})
	select {
	case <-storage.secondRead:
	case <-time.After(10 * time.Second):
		releaseWriter()
		cancelFollower()
		select {
		case <-followerDone:
		case <-time.After(10 * time.Second):
			t.Fatal("cache-producing follower did not terminate after leader release")
		}
		t.Fatal("cache-producing follower waited for a non-cache-producing leader")
	}
	select {
	case <-followerDone:
		require.NoError(t, <-followerResult)
	case <-time.After(10 * time.Second):
		t.Fatal("cache-producing follower did not finish its independent read")
	}
	require.Equal(t, []byte{1}, followerVector.Entries[0].Data)
	require.Equal(t, []byte{2}, followerVector.Entries[1].Data)
}

func TestS3FSRangeMergeWaitHasBoundedFallback(t *testing.T) {
	ctx := context.Background()
	originalMaxWait := maxIOWaitDuration
	maxIOWaitDuration = 5 * time.Millisecond
	t.Cleanup(func() { maxIOWaitDuration = originalMaxWait })

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)
	// This virtual clock measures the merger wait. An async disk worker
	// created inside the bubble would wait on channels owned outside it.
	fs.SetAsyncUpdate(false)
	safeToRelease := true
	t.Cleanup(func() {
		if safeToRelease {
			fs.Close(ctx)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		storage := &generatedRangeObjectStorage{readStarted: make(chan struct{})}
		fs.storage = storage
		vector := &IOVector{
			FilePath: "foo/bar",
			Policy:   SkipFullFilePreloads,
			Entries:  []IOEntry{{Offset: 0, Size: 1}},
		}
		defer func() {
			if safeToRelease {
				vector.Release()
			}
		}()
		finishMerge, waitMerge := fs.ioMerger.Merge(fs.readMergeKey(vector), maxIOWaitDuration)
		require.NotNil(t, finishMerge)
		require.Nil(t, waitMerge)
		releaseMerge := sync.OnceFunc(finishMerge)
		defer releaseMerge()

		readCtx, cancelRead := context.WithCancel(context.Background())
		readResult := make(chan error, 1)
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			readResult <- fs.Read(readCtx, vector)
		}()
		defer func() {
			cancelRead()
			releaseMerge()
			select {
			case <-readDone:
			case <-time.After(10 * time.Second):
				safeToRelease = false
				t.Error("range follower did not exit during cleanup")
			}
		}()

		// The leader stays blocked throughout. Virtual time proves S3FS uses
		// the configured bound instead of merely completing within a loose
		// wall-clock watchdog under a favorable scheduler.
		synctest.Wait()
		time.Sleep(maxIOWaitDuration - time.Millisecond)
		synctest.Wait()
		select {
		case <-storage.readStarted:
			t.Fatal("range follower read before the merge wait expired")
		case <-readDone:
			t.Fatal("range follower finished before the merge wait expired")
		default:
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		select {
		case <-storage.readStarted:
		default:
			t.Fatal("range follower did not start reading when the merge wait expired")
		}
		select {
		case <-readDone:
			require.NoError(t, <-readResult)
		case <-time.After(10 * time.Second):
			t.Fatal("range follower reached storage but did not finish")
		}
		reads := storage.readRanges()
		require.Len(t, reads, 1)
		require.Equal(t, int64(0), *reads[0].min)
		require.Equal(t, int64(1), *reads[0].max)
	})
}

func TestS3FSSingleEntryFallbackCoalescesExactRange(t *testing.T) {
	ctx := context.Background()
	originalShortWait := shortIOWaitDuration
	shortIOWaitDuration = time.Millisecond
	t.Cleanup(func() { shortIOWaitDuration = originalShortWait })

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
			DiskPath:       ptrTo(t.TempDir()),
			DiskCapacity:   ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)
	require.NotNil(t, fs.memCache)
	t.Cleanup(func() { fs.Close(ctx) })

	rangeStorage := &generatedRangeObjectStorage{}
	storage := &blockingReadObjectStorage{
		ObjectStorage: rangeStorage,
		readStarted:   make(chan struct{}),
		releaseRead:   make(chan struct{}),
	}
	fs.storage = storage

	newVector := func() *IOVector {
		return &IOVector{
			FilePath: "foo/bar",
			Entries: []IOEntry{{
				Offset:      123,
				Size:        7,
				ToCacheData: CacheOriginalData,
			}},
		}
	}
	fullObjectVector := newVector()
	fullObjectDone, fullObjectWait := fs.ioMerger.Merge(
		fs.readMergeKey(fullObjectVector), maxIOWaitDuration,
	)
	require.NotNil(t, fullObjectDone)
	require.Nil(t, fullObjectWait)
	releaseFullObject := sync.OnceFunc(fullObjectDone)
	releaseStorage := sync.OnceFunc(func() { close(storage.releaseRead) })
	t.Cleanup(func() {
		releaseStorage()
		releaseFullObject()
	})

	leaderVector := newVector()
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- fs.Read(ctx, leaderVector) }()
	select {
	case <-storage.readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("single-range leader did not reach object storage")
	}

	const followers = 16
	followerCtx, cancelFollowers := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelFollowers()
	followerDone := make(chan error, followers)
	for range followers {
		go func() {
			vector := newVector()
			defer vector.Release()
			followerDone <- fs.Read(followerCtx, vector)
		}()
	}
	for range followers {
		select {
		case err := <-followerDone:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(5 * time.Second):
			t.Fatal("single-range follower did not honor caller cancellation")
		}
	}
	require.Equal(t, int64(1), storage.readCount.Load())

	releaseStorage()
	select {
	case err := <-leaderDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("single-range leader did not terminate")
	}
	require.Equal(t, []byte(make([]byte, 7)), leaderVector.Entries[0].Data)
	leaderVector.Release()

	cachedVector := newVector()
	require.NoError(t, fs.Read(ctx, cachedVector))
	require.NotNil(t, cachedVector.Entries[0].CachedData)
	require.Equal(t, []byte(make([]byte, 7)), cachedVector.Entries[0].CachedData.Bytes())
	cachedVector.Release()
	require.Equal(t, int64(1), storage.readCount.Load())
	require.Len(t, rangeStorage.readRanges(), 1)
}

func TestS3FSSingleEntryFallbackDoesNotMergeDifferentRanges(t *testing.T) {
	ctx := context.Background()
	originalShortWait := shortIOWaitDuration
	shortIOWaitDuration = time.Millisecond
	t.Cleanup(func() { shortIOWaitDuration = originalShortWait })

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
			DiskPath:       ptrTo(t.TempDir()),
			DiskCapacity:   ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })

	rangeStorage := &generatedRangeObjectStorage{}
	storage := &blockingReadObjectStorage{
		ObjectStorage: rangeStorage,
		readStarted:   make(chan struct{}),
		releaseRead:   make(chan struct{}),
	}
	fs.storage = storage

	newVector := func(offset int64) *IOVector {
		return &IOVector{
			FilePath: "foo/bar",
			Entries: []IOEntry{{
				Offset:      offset,
				Size:        7,
				ToCacheData: CacheOriginalData,
			}},
		}
	}
	fullObjectDone, fullObjectWait := fs.ioMerger.Merge(
		fs.readMergeKey(newVector(123)), maxIOWaitDuration,
	)
	require.NotNil(t, fullObjectDone)
	require.Nil(t, fullObjectWait)
	releaseFullObject := sync.OnceFunc(fullObjectDone)
	releaseStorage := sync.OnceFunc(func() { close(storage.releaseRead) })
	t.Cleanup(func() {
		releaseStorage()
		releaseFullObject()
	})

	first := newVector(123)
	firstDone := make(chan error, 1)
	go func() { firstDone <- fs.Read(ctx, first) }()
	select {
	case <-storage.readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first exact range did not reach object storage")
	}

	second := newVector(456)
	secondDone := make(chan error, 1)
	go func() { secondDone <- fs.Read(ctx, second) }()
	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("different exact range waited for an unrelated leader")
	}
	require.Equal(t, int64(2), storage.readCount.Load())

	releaseStorage()
	select {
	case err := <-firstDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first exact range did not terminate")
	}
	first.Release()
	second.Release()
}

func TestS3FSRangeReadSkipsPrefetchFullObjectIOMerge(t *testing.T) {
	ctx := context.Background()
	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 30),
		},
		nil,
		false,
		false,
	)
	assert.Nil(t, err)
	defer fs.Close(ctx)

	data := bytes.Repeat([]byte("abcd"), 1<<10)
	err = fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Size: int64(len(data)),
				Data: data,
			},
		},
		Policy: SkipDiskCache | SkipMemoryCache,
	})
	assert.Nil(t, err)

	doneMerge, waitMerge := fs.ioMerger.Merge(IOMergeKey{
		Path:       "foo/bar",
		FullObject: true,
		CacheFill:  true,
	}, maxIOWaitDuration)
	assert.NotNil(t, doneMerge)
	assert.Nil(t, waitMerge)
	releasedMerge := false
	releaseMerge := func() {
		if !releasedMerge {
			doneMerge()
			releasedMerge = true
		}
	}
	defer releaseMerge()

	type readResult struct {
		data []byte
		err  error
	}
	readDone := make(chan readResult, 1)
	go func() {
		vec := &IOVector{
			FilePath: "foo/bar",
			Entries: []IOEntry{
				{
					Offset: 5,
					Size:   9,
				},
			},
		}
		err := fs.Read(ctx, vec)
		defer vec.Release()
		if err != nil {
			readDone <- readResult{err: err}
			return
		}
		readDone <- readResult{data: append([]byte(nil), vec.Entries[0].Data...)}
	}()

	select {
	case result := <-readDone:
		assert.Nil(t, result.err)
		assert.Equal(t, data[5:14], result.data)
	case <-time.After(2 * time.Second):
		releaseMerge()
		result := <-readDone
		t.Fatalf("range read waited for prefetch full-object io merge: %v", result.err)
	}
}

func TestS3FSReadFullObjectToDiskCacheStreamingDoesNotOpenReaderWhenCacheExists(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo/bar", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("hello world"))), nil
	})
	assert.Nil(t, err)

	fs := &S3FS{
		diskCache: cache,
	}
	vector := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Offset: 1,
				Size:   4,
			},
		},
	}

	getReaderCalls := 0
	done, err := fs.readFullObjectToDiskCacheStreaming(
		ctx,
		vector,
		"foo/bar",
		func(context.Context, *int64, *int64) (io.ReadCloser, error) {
			getReaderCalls++
			return io.NopCloser(bytes.NewReader([]byte("backend"))), nil
		},
	)
	assert.Nil(t, err)
	assert.False(t, done)
	assert.Zero(t, getReaderCalls)
}

// Count bytes consumed, not just the ranges passed to ObjectStorage.Read.
// The fixture drives prefetch and foreground reads serially.
type cacheFillReadMeter struct {
	ObjectStorage
	bytes         atomic.Int64
	mu            sync.Mutex
	opens, closes int
	beforeOpen    func(min, max *int64) error
	afterClose    func()
}

func (m *cacheFillReadMeter) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	if m.beforeOpen != nil {
		if err := m.beforeOpen(min, max); err != nil {
			return nil, err
		}
	}
	r, err := m.ObjectStorage.Read(ctx, key, min, max)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.opens++
	m.mu.Unlock()
	return &readCloser{r: &countingReader{R: r, C: &m.bytes}, closeFunc: func() error {
		m.mu.Lock()
		m.closes++
		m.mu.Unlock()
		err := r.Close()
		if m.afterClose != nil {
			m.afterClose()
		}
		return err
	}}, nil
}

func TestS3FSReadAfterMissRacesFullFilePublication(t *testing.T) {
	const far = 9 << 20
	data := make([]byte, far+4096)
	for i := range data {
		data[i] = byte(i*31 + i/251)
	}
	injected := errors.New("second range read failed")
	for _, tc := range []struct {
		name                    string
		second, size, wantBytes int64
		wantOpens               int
		wantErr                 error
	}{
		{"many-published", far, 1, 0, 0, nil},
		{"many-missing", far, 1, far - 4096 + 1, 1, nil},
		{"partly-published", far, 17, 17, 1, nil},
		{"sparse", far, 17, 30, 2, nil},
		{"dense", 4112, 17, 33, 1, nil},
		{"to-end", far, -1, 4096, 1, nil},
		{"second-range-error", far, 17, 13, 1, injected},
		{"cancel-between-ranges", far, 17, 13, 1, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var counter perfcounter.CounterSet
			ctx = perfcounter.WithCounterSet(ctx, &counter)
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
				DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](32 << 20), MemoryCapacity: ptrTo[toml.ByteSize](0),
			}, nil, false, true)
			require.NoError(t, err)
			defer fs.Close(t.Context())
			const path = "object"
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: int64(len(data)), Data: data}}, Policy: SkipDiskCache | SkipMemoryCache}))
			m := &cacheFillReadMeter{ObjectStorage: fs.storage}
			fs.storage = m
			v := &IOVector{FilePath: path, Entries: []IOEntry{{Offset: 4096, Size: 13}, {Offset: tc.second, Size: tc.size}}}
			defer v.Release()
			if tc.size < 0 {
				v.Entries = v.Entries[1:]
			}
			if strings.HasPrefix(tc.name, "many-") {
				v.Entries = nil
				for i := int64(0); i < 64; i++ {
					v.Entries = append(v.Entries, IOEntry{Offset: 4096 + i*(far-4096)/63, Size: 1})
				}
			}
			// Preserve a real partial cache hit in the sparse fallback.
			if tc.name == "sparse" {
				hit := IOEntry{Offset: 100, Size: 3, Data: data[100:103]}
				require.NoError(t, fs.diskCache.Update(ctx, &IOVector{FilePath: path, Entries: []IOEntry{hit}}, false))
				v.Entries = append([]IOEntry{{Offset: hit.Offset, Size: hit.Size}}, v.Entries...)
			}
			// Disk lookup precedes remote lookup. Publish synchronously at this
			// boundary: the foreground request missed the file but its SetFile
			// will find it. No sleeps or production scheduling hooks are needed.
			readDone := make(chan struct{})
			var updateDone chan struct{}
			var updateGuardExpired bool
			finishRead := sync.OnceFunc(func() {
				close(readDone)
				if updateDone != nil {
					<-updateDone
				}
			})
			defer finishRead()
			fs.remoteCache = NewRemoteCache(nil, func() client.KeyRouter[fscache.CacheKey] {
				require.NoError(t, fs.PrefetchFile(ctx, path))
				fs.diskCache.Flush(ctx)
				require.Equal(t, int64(len(data)), m.bytes.Load())
				require.Equal(t, 1, m.opens)
				require.Equal(t, 1, m.closes)
				if tc.name == "many-published" && updateDone == nil {
					// This update started after the initial disk lookup. Reusing
					// the full file must not wait for an unrelated entry writer.
					entryPath := rangeFilePath(fs.diskCache.rangeDirectory(path), v.Entries[0])
					finish := holdDiskCacheUpdate(t, fs.diskCache, entryPath)
					updateDone = make(chan struct{})
					go func() {
						defer close(updateDone)
						defer finish()
						timer := time.NewTimer(5 * time.Second)
						defer timer.Stop()
						select {
						case <-readDone:
						case <-timer.C:
							updateGuardExpired = true
						}
					}()
				}
				if tc.name != "many-published" {
					// A short local file cannot satisfy the requested ranges. SetFile
					// still skips it; the foreground request must fall back to storage.
					usable := int64(3)
					if tc.name == "partly-published" {
						usable = 4109
					} // covers only the first missing entry
					require.NoError(t, os.Truncate(fs.diskCache.pathForFile(path), usable))
				}
				if tc.wantErr != nil {
					m.beforeOpen = func(min, _ *int64) error {
						if min == nil || *min != far {
							return nil
						}
						if tc.wantErr == context.Canceled {
							cancel()
							return ctx.Err()
						}
						return injected
					}
				}
				return nil
			})
			err = fs.Read(ctx, v)
			finishRead()
			require.False(t, updateGuardExpired, "full file recheck waited for an entry update")
			if tc.wantErr == nil {
				require.NoError(t, err)
				for _, e := range v.Entries {
					require.Equal(t, data[e.Offset:e.Offset+e.Size], e.Data)
				}
			} else {
				require.ErrorIs(t, err, tc.wantErr)
				// Concurrent windows may be canceled before either result is
				// assigned to the caller's entries.
				require.Empty(t, v.Entries[0].Data)
				require.Empty(t, v.Entries[1].Data)
			}
			if tc.wantErr == nil {
				require.Equal(t, tc.wantBytes, m.bytes.Load()-int64(len(data)), "foreground bytes consumed")
				require.Equal(t, tc.wantOpens, m.opens-1)
			} else {
				require.LessOrEqual(t, m.bytes.Load()-int64(len(data)), int64(13))
				require.LessOrEqual(t, m.opens-1, 1)
			}
			require.Equal(t, m.opens, m.closes)
			if tc.name == "many-published" {
				require.NotNil(t, updateDone, "fixture must park an entry update")
				require.EqualValues(t, 64, counter.FileService.DiskReadSize.Load())
				require.Zero(t, counter.FileService.S3ReadSize.Load())
			}
			if tc.name == "partly-published" {
				require.EqualValues(t, 13, counter.FileService.DiskReadSize.Load())
				require.EqualValues(t, 17, counter.FileService.S3ReadSize.Load())
			}
			warm := &IOVector{FilePath: path, Entries: []IOEntry{{Offset: 0, Size: 3}}}
			defer warm.Release()
			require.NoError(t, fs.Read(t.Context(), warm))
			require.Equal(t, data[:3], warm.Entries[0].Data)
			if tc.wantErr == nil {
				require.Equal(t, tc.wantOpens, m.opens-1, "a new read should hit the published file")
			}
		})
	}
}

// Count the HTTP body written by the endpoint, including bytes the SDK drains
// on Close, rather than bytes returned by ObjectStorage.Read to S3FS.
type rangeResponseWriter struct {
	http.ResponseWriter
	n      int64
	status int
}

func (w *rangeResponseWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *rangeResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.n += int64(n)
	return n, err
}

func TestS3FSSkippedFillHTTPRanges(t *testing.T) {
	const far = 9 << 20
	data := make([]byte, 16<<20)
	data[0], data[far] = 'a', 'b'
	for _, backend := range []string{"minio", "aws", "cos", "oss"} {
		for _, mode := range []string{"sparse", "sparse-past-eof", "at-eof", "past-eof-fixed", "fixed-before-tail", "not-found", "at-most-cross", "at-most-eof", "at-most-not-found", "at-most-overflow"} {
			t.Run(backend+"/"+mode, func(t *testing.T) {
				var mu sync.Mutex
				var ranges []string
				var statuses []int
				var bodyBytes int64
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("ETag", `"test"`)
					out := &rangeResponseWriter{ResponseWriter: w}
					defer func() {
						if r.Method == http.MethodGet {
							mu.Lock()
							defer mu.Unlock()
							ranges = append(ranges, r.Header.Get("Range"))
							statuses = append(statuses, out.status)
							bodyBytes += out.n
						}
					}()
					if mode != "sparse" && mode != "sparse-past-eof" && mode != "at-most-cross" {
						w.Header().Set("Content-Type", "application/xml")
						if mode == "not-found" || mode == "at-most-not-found" {
							out.WriteHeader(http.StatusNotFound)
							_, _ = io.WriteString(out, `<Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>`)
						} else {
							out.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
							_, _ = io.WriteString(out, `<Error><Code>InvalidRange</Code><Message>Outside object</Message></Error>`)
						}
						return
					}
					if mode == "sparse-past-eof" && strings.HasPrefix(r.Header.Get("Range"), fmt.Sprintf("bytes=%d-", len(data)+1)) {
						w.Header().Set("Content-Type", "application/xml")
						out.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
						_, _ = io.WriteString(out, `<Error><Code>InvalidRange</Code><Message>Outside object</Message></Error>`)
						return
					}
					http.ServeContent(out, r, "object", time.Unix(1, 0), bytes.NewReader(data))
				}))
				defer srv.Close()
				var counter perfcounter.CounterSet
				ctx := perfcounter.WithCounterSet(t.Context(), &counter)
				fs, err := NewS3FS(ctx, ObjectStorageArguments{
					Name: "s3", Endpoint: srv.URL, Bucket: "bucket", Region: "us-east-1", IsMinio: backend == "minio",
					NoBucketValidation: true, KeyID: "id", KeySecret: "secret",
				}, CacheConfig{
					DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](32 << 20), MemoryCapacity: ptrTo[toml.ByteSize](0),
				}, nil, false, true)
				require.NoError(t, err)
				defer fs.Close(ctx)
				// The production router recognizes vendor hostnames; point the real
				// clients directly at the loopback endpoint instead.
				switch backend {
				case "cos":
					u, err := url.Parse(srv.URL)
					require.NoError(t, err)
					c := cos.NewClient(&cos.BaseURL{BucketURL: u}, srv.Client())
					c.Conf.RetryOpt.Count = 0
					fs.storage = &QCloudSDK{client: c}
				case "oss":
					c, err := oss.New(srv.URL, "id", "secret", oss.UseCname(true), oss.HTTPClient(srv.Client()))
					require.NoError(t, err)
					b, err := c.Bucket("bucket")
					require.NoError(t, err)
					fs.storage = &AliyunSDK{bucket: b}
				}
				fs.remoteCache = NewRemoteCache(nil, func() client.KeyRouter[fscache.CacheKey] {
					require.NoError(t, fs.diskCache.SetFile(ctx, "object", func(context.Context) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(nil)), nil }))
					return nil
				})
				v := IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 0, Size: 1}, {Offset: far, Size: 1}}}
				defer v.Release()
				if mode == "sparse-past-eof" {
					v.Entries[1].Offset = int64(len(data)) + 1
				}
				var atMost io.ReadCloser
				var atMostData []byte
				if mode == "at-eof" || mode == "not-found" {
					v.Entries = []IOEntry{{Offset: int64(len(data)), Size: -1}}
				} else if mode == "past-eof-fixed" || mode == "fixed-before-tail" {
					v.Entries = []IOEntry{{Offset: int64(len(data)) + 1, Size: 1}}
					if mode == "fixed-before-tail" {
						v.Entries = append(v.Entries, IOEntry{Offset: int64(len(data)) + 2, Size: -1})
					}
				} else if strings.HasPrefix(mode, "at-most-") {
					offset := int64(len(data))
					if mode == "at-most-cross" {
						offset -= 2
					} else if mode == "at-most-overflow" {
						offset = math.MaxInt64 - 1
					}
					v.Policy = SkipAllCache
					v.Entries = []IOEntry{ReadAtMostEntry(offset, 8, &atMost)}
				}
				err = fs.Read(ctx, &v)
				if atMost != nil {
					var readErr error
					atMostData, readErr = io.ReadAll(atMost)
					err = errors.Join(err, readErr, atMost.Close())
				}
				srv.Close() // join handlers before inspecting byte counts
				switch mode {
				case "sparse":
					require.NoError(t, err)
					require.Equal(t, []byte{'a'}, v.Entries[0].Data)
					require.Equal(t, []byte{'b'}, v.Entries[1].Data)
					require.Equal(t, int64(2), bodyBytes, "HTTP response body bytes")
					require.ElementsMatch(t, []string{"bytes=0-0", "bytes=9437184-9437184"}, ranges)
				case "sparse-past-eof":
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
					end := int64(len(data)) + 1
					require.ElementsMatch(t, []string{"bytes=0-0", fmt.Sprintf("bytes=%d-%d", end, end)}, ranges,
						"an EOF response must not repeat a prefetched GET")
				case "at-eof":
					require.Equal(t, []int{http.StatusRequestedRangeNotSatisfiable}, statuses)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrEmptyRange), "%v", err)
				case "past-eof-fixed", "fixed-before-tail":
					require.Equal(t, []int{http.StatusRequestedRangeNotSatisfiable}, statuses)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
				case "not-found":
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
				case "at-most-cross":
					require.NoError(t, err)
					require.Equal(t, []byte{0, 0}, atMostData)
					require.Equal(t, []int{http.StatusPartialContent}, statuses)
					require.Equal(t, []string{"bytes=16777214-16777221"}, ranges)
					require.EqualValues(t, 2, counter.FileService.S3ReadSize.Load())
				case "at-most-eof", "at-most-overflow":
					require.NoError(t, err)
					require.Empty(t, atMostData)
					require.Zero(t, counter.FileService.S3ReadSize.Load())
					require.Equal(t, []int{http.StatusRequestedRangeNotSatisfiable}, statuses)
					if mode == "at-most-overflow" {
						require.Equal(t, []string{"bytes=9223372036854775806-"}, ranges)
					}
				case "at-most-not-found":
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
				}
			})
		}
	}
}

func TestS3FSReadAtMostFullFileCache(t *testing.T) {
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
	}, CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](32 << 20),
		MemoryCapacity: ptrTo[toml.ByteSize](0),
	}, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	for _, path := range []string{"complete", "short-cache", "short-range"} {
		require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Policy: SkipAllCache,
			Entries: []IOEntry{{Size: 4, Data: []byte("abcd")}}}))
	}
	for path, content := range map[string]string{"complete": "abcd", "short-cache": "a"} {
		require.NoError(t, fs.diskCache.SetFile(ctx, path, func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(content)), nil
		}))
	}
	shortRange := rangeFilePath(fs.diskCache.rangeDirectory("short-range"), IOEntry{Size: 1 << 40})
	require.NoError(t, os.MkdirAll(path.Dir(shortRange), 0755))
	require.NoError(t, os.WriteFile(shortRange, []byte("a"), 0600))
	storage := &publicationReadStorage{ObjectStorage: fs.storage}
	fs.storage = storage
	for _, tc := range []struct {
		path         string
		offset, size int64
		want         string
		opens        int64
	}{
		{"complete", 1, 2, "bc", 0},
		{"short-cache", 0, 1 << 40, "abcd", 1},
		{"short-range", 0, 1 << 40, "abcd", 2},
	} {
		t.Run(tc.path, func(t *testing.T) {
			var reader io.ReadCloser
			v := &IOVector{FilePath: tc.path, Policy: SkipFullFilePreloads | SkipMemoryCache,
				Entries: []IOEntry{ReadAtMostEntry(tc.offset, tc.size, &reader)}}
			defer v.Release()
			require.NoError(t, fs.Read(ctx, v))
			got, err := io.ReadAll(reader)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
			require.NoError(t, reader.Close())
			require.Equal(t, tc.opens, storage.opens.Load())
		})
	}
	t.Run("huge offset", func(t *testing.T) {
		for _, atMost := range []bool{true, false} {
			var reader io.ReadCloser
			entry := IOEntry{Offset: math.MaxInt64 - 1, Size: 8, ReadCloserForRead: &reader}
			if atMost {
				entry = ReadAtMostEntry(entry.Offset, entry.Size, &reader)
			}
			v := &IOVector{FilePath: "complete", Policy: SkipAllCache, Entries: []IOEntry{entry}}
			require.NoError(t, fs.Read(ctx, v))
			got, err := io.ReadAll(reader)
			if atMost {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			}
			require.Empty(t, got)
			require.NoError(t, reader.Close())
			v.Release()
		}
	})
}

func TestS3FSReadFullObjectToDiskCacheStreamingDoesNotWaitForAsyncFinalize(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)

	syncStarted, unblock := installBlockedDiskCacheFileSync(cache)
	t.Cleanup(func() {
		unblock()
		cache.Close(ctx)
	})

	s3 := &S3FS{
		diskCache:   cache,
		asyncUpdate: true,
	}
	vector := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{{
			Offset: 1,
			Size:   4,
		}},
	}
	type result struct {
		done bool
		err  error
	}
	readDone := make(chan result, 1)
	go func() {
		done, err := s3.readFullObjectToDiskCacheStreaming(
			ctx,
			vector,
			"foo/bar",
			func(context.Context, *int64, *int64) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader([]byte("hello world"))), nil
			},
		)
		readDone <- result{done: done, err: err}
	}()

	select {
	case <-syncStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async full-object finalizer did not start")
	}
	select {
	case result := <-readDone:
		require.NoError(t, result.err)
		require.True(t, result.done)
	case <-time.After(diskCacheLifecycleTestTimeout):
		unblock()
		result := <-readDone
		t.Fatalf("full-object read waited for disk finalization: %v", result.err)
	}
	require.Equal(t, []byte("ello"), vector.Entries[0].Data)
	// The streaming helper fills Data but leaves done unchanged for its caller,
	// matching the existing full-object streaming contract.
	require.False(t, vector.Entries[0].done)
	require.True(t, cache.isUpdating(cache.pathForFile("foo/bar")))

	unblock()
	flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Flush(flushCtx)
	require.NoError(t, flushCtx.Err())
}

func TestS3FSReadIOMergerReleaseMatchesDiskFinalizeMode(t *testing.T) {
	for _, test := range []struct {
		name  string
		async bool
	}{
		{name: "async", async: true},
		{name: "sync", async: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			fs, err := NewS3FS(
				ctx,
				ObjectStorageArguments{
					Name:      "s3",
					Endpoint:  "disk",
					Bucket:    t.TempDir(),
					KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
				},
				CacheConfig{
					DiskPath:     ptrTo(t.TempDir()),
					DiskCapacity: ptrTo[toml.ByteSize](1 << 20),
				},
				nil,
				false,
				false,
			)
			require.NoError(t, err)
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: "foo/bar",
				Entries: []IOEntry{{
					Size: 11,
					Data: []byte("hello world"),
				}},
				Policy: SkipDiskCache | SkipMemoryCache,
			}))
			fs.SetAsyncUpdate(test.async)

			syncStarted, unblock := installBlockedDiskCacheFileSync(fs.diskCache)
			t.Cleanup(func() {
				unblock()
				fs.Close(ctx)
			})

			vector := &IOVector{
				FilePath: "foo/bar",
				Entries:  []IOEntry{{Offset: 1, Size: 4}},
			}
			t.Cleanup(vector.Release)
			mergeKey := fs.readMergeKey(vector)
			readDone := make(chan error, 1)
			go func() { readDone <- fs.Read(ctx, vector) }()
			select {
			case <-syncStarted:
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("full-object disk-cache finalization did not start")
			}

			if test.async {
				select {
				case err := <-readDone:
					require.NoError(t, err)
				case <-time.After(diskCacheLifecycleTestTimeout):
					unblock()
					t.Fatalf("async full-object read waited for disk finalization: %v", <-readDone)
				}
				require.False(t, fs.ioMerger.IsMerging(mergeKey))
				require.True(t, fs.diskCache.isUpdating(fs.diskCache.pathForFile("foo/bar")))
			} else {
				require.True(t, fs.ioMerger.IsMerging(mergeKey))
				select {
				case err := <-readDone:
					t.Fatalf("synchronous full-object read returned before disk finalization: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
			}

			unblock()
			if !test.async {
				require.NoError(t, <-readDone)
			}
			require.Equal(t, []byte("ello"), vector.Entries[0].Data)
			flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
			defer cancel()
			fs.FlushCache(flushCtx)
			require.NoError(t, flushCtx.Err())
			require.False(t, fs.ioMerger.IsMerging(mergeKey))
		})
	}
}

func TestS3FSRangeFollowerDoesNotWaitForAsyncDiskFinalize(t *testing.T) {
	originalShortWait := shortIOWaitDuration
	shortIOWaitDuration = 5 * time.Millisecond
	t.Cleanup(func() { shortIOWaitDuration = originalShortWait })

	var pcSet perfcounter.CounterSet
	ctx := perfcounter.WithCounterSet(context.Background(), &pcSet)
	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    t.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			DiskPath:     ptrTo(t.TempDir()),
			DiskCapacity: ptrTo[toml.ByteSize](1 << 20),
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "foo/bar",
		Entries:  []IOEntry{{Size: 11, Data: []byte("hello world")}},
		Policy:   SkipDiskCache | SkipMemoryCache,
	}))

	syncStarted, unblock := installBlockedDiskCacheFileSync(fs.diskCache)
	t.Cleanup(func() {
		unblock()
		fs.Close(ctx)
	})

	newVector := func() *IOVector {
		return &IOVector{
			FilePath: "foo/bar",
			Entries:  []IOEntry{{Offset: 1, Size: 4}},
			Policy:   SkipFullFilePreloads,
		}
	}
	leader := newVector()
	defer leader.Release()
	require.NoError(t, fs.Read(ctx, leader))
	require.Equal(t, []byte("ello"), leader.Entries[0].Data)
	select {
	case <-syncStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async range finalizer did not start")
	}

	follower := newVector()
	defer follower.Release()
	followerDone := make(chan error, 1)
	go func() { followerDone <- fs.Read(ctx, follower) }()
	select {
	case err := <-followerDone:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		unblock()
		<-followerDone
		t.Fatal("range follower waited for async disk finalization")
	}
	require.Equal(t, []byte("ello"), follower.Entries[0].Data)
	require.Equal(t, int64(2), pcSet.FileService.S3.Get.Load())
	diskPath := rangeFilePath(fs.diskCache.rangeDirectory("foo/bar"), follower.Entries[0])
	require.True(t, fs.diskCache.isUpdating(diskPath))

	unblock()
	flushCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	fs.FlushCache(flushCtx)
	require.NoError(t, flushCtx.Err())
}

// Fail on the same read that supplies the requested bytes. Hold Close so the
// test can inspect what a concurrent reader could obtain from the staging file.
type failingChunkStorage struct {
	ObjectStorage
	err              error
	closing, release chan struct{}
}

func (s *failingChunkStorage) Read(context.Context, string, *int64, *int64) (io.ReadCloser, error) {
	return &readCloser{
		r:         readerFunc(func(p []byte) (int, error) { return copy(p, "damaged"), s.err }),
		closeFunc: func() error { close(s.closing); <-s.release; return nil },
	}, nil
}

func TestS3FSFullFillRejectsFailingChunk(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%t", async), func(t *testing.T) {
			fs := newReadContractFS(t, "S3", t.TempDir(), true).(*S3FS)
			fs.SetAsyncUpdate(async)
			ctx := t.Context()
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{{Size: 7, Data: []byte("healthy")}}}))
			source := &failingChunkStorage{ObjectStorage: fs.storage, err: errors.New("checksum mismatch"), closing: make(chan struct{}), release: make(chan struct{})}
			fs.storage = source
			unblock := sync.OnceFunc(func() { close(source.release) })
			defer unblock()
			v := IOVector{FilePath: "object", Entries: []IOEntry{{Size: 7, ToCacheData: CacheOriginalData}}}
			first := make(chan error, 1)
			go func() { first <- fs.Read(ctx, &v) }()
			waitPendingPublicationSignal(t, "storage close", source.closing, unblock)
			dl := fs.diskCache.download(fs.diskCache.pathForFile("object"))
			require.NotNil(t, dl)
			staged, _ := dl.waitFor(ctx, 7, 0)
			unblock()
			require.ErrorIs(t, waitResult(t, first), source.err)
			require.Zero(t, staged)
			require.Nil(t, v.Entries[0].CachedData)
			v.ReleaseReadResultOnError()

			fs.storage = source.ObjectStorage
			next := IOVector{FilePath: "object", Entries: []IOEntry{{Size: 7, ToCacheData: CacheOriginalData}}}
			defer next.Release()
			require.NoError(t, fs.Read(ctx, &next))
			require.Equal(t, "healthy", string(next.Entries[0].CachedData.Bytes()))
		})
	}
}

// streamFill runs readFullObjectToDiskCacheStreaming of foo/bar bytes 1-3 in the
// background with an async disk cache, reading the object from getReader.
func streamFill(
	t *testing.T,
	ctx context.Context,
	getReader func(context.Context, *int64, *int64) (io.ReadCloser, error),
) (*DiskCache, *IOVector, chan error) {
	cache, err := NewDiskCache(context.Background(), t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(context.Background()) })
	s3 := &S3FS{diskCache: cache, asyncUpdate: true}
	vector := &IOVector{FilePath: "foo/bar", Entries: []IOEntry{{Offset: 1, Size: 3}}}
	done := make(chan error, 1)
	go func() {
		ok, err := s3.readFullObjectToDiskCacheStreaming(ctx, vector, "foo/bar", getReader)
		if err == nil && !ok {
			err = errors.New("not done")
		}
		done <- err
	}()
	return cache, vector, done
}

func waitResult(t *testing.T, done chan error) error {
	select {
	case err := <-done:
		return err
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("read did not return")
		return nil
	}
}

// A reader whose ranges are captured returns while the rest of the object still
// downloads, and the download then caches the whole object.
func TestS3FSReadFullObjectToDiskCacheStreamingReturnsOnceCaptured(t *testing.T) {
	ctx := context.Background()
	pr, pw := io.Pipe()
	release := make(chan struct{})
	go func() {
		_, _ = pw.Write([]byte("hello"))
		<-release
		_, _ = pw.Write([]byte(" world"))
		_ = pw.Close()
	}()
	cache, vector, done := streamFill(t, ctx, func(context.Context, *int64, *int64) (io.ReadCloser, error) {
		return pr, nil
	})

	require.NoError(t, waitResult(t, done))
	require.Equal(t, []byte("ell"), vector.Entries[0].Data)
	require.True(t, cache.isUpdating(cache.pathForFile("foo/bar")))

	close(release)
	flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Flush(flushCtx)
	require.True(t, cache.cache.Contains(cache.pathForFile("foo/bar")))
}

// A download that fails after the ranges were captured does not fail the read, and
// caches nothing.
func TestS3FSReadFullObjectToDiskCacheStreamingErrorAfterCapture(t *testing.T) {
	ctx := context.Background()
	cache, vector, done := streamFill(t, ctx, func(context.Context, *int64, *int64) (io.ReadCloser, error) {
		return io.NopCloser(io.MultiReader(strings.NewReader("hello world"), iotest.ErrReader(errors.New("reader failed")))), nil
	})

	require.NoError(t, waitResult(t, done))
	require.Equal(t, []byte("ell"), vector.Entries[0].Data)
	flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Flush(flushCtx)
	require.False(t, cache.cache.Contains(cache.pathForFile("foo/bar")))
}

// Cancelling the read before its ranges are captured cancels the download.
func TestS3FSReadFullObjectToDiskCacheStreamingCancelBeforeCapture(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	go func() { _, _ = pw.Write([]byte("h")) }()
	cache, _, done := streamFill(t, ctx, func(fillCtx context.Context, _ *int64, _ *int64) (io.ReadCloser, error) {
		go func() {
			<-fillCtx.Done()
			_ = pw.CloseWithError(fillCtx.Err())
		}()
		return pr, nil
	})

	cancel()
	require.ErrorIs(t, waitResult(t, done), context.Canceled)
	require.False(t, cache.cache.Contains(cache.pathForFile("foo/bar")))
}

// With every background slot taken, a reader waits for its download as before.
func TestS3FSReadFullObjectToDiskCacheStreamingWaitsWhenBackgroundFull(t *testing.T) {
	require.Eventually(t, func() bool { return len(backgroundFills) == 0 },
		diskCacheLifecycleTestTimeout, time.Millisecond, "fills of earlier tests released their slots")
	for i := 0; i < cap(backgroundFills); i++ {
		backgroundFills <- struct{}{}
	}
	t.Cleanup(func() {
		for i := 0; i < cap(backgroundFills); i++ {
			<-backgroundFills
		}
	})
	ctx := context.Background()
	pr, pw := io.Pipe()
	release := make(chan struct{})
	go func() {
		_, _ = pw.Write([]byte("hello"))
		<-release
		_, _ = pw.Write([]byte(" world"))
		_ = pw.Close()
	}()
	_, vector, done := streamFill(t, ctx, func(context.Context, *int64, *int64) (io.ReadCloser, error) {
		return pr, nil
	})

	select {
	case err := <-done:
		t.Fatalf("read returned before its download ended: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.NoError(t, waitResult(t, done))
	require.Equal(t, []byte("ell"), vector.Entries[0].Data)
}

func TestS3FSReadFullObjectToDiskCacheStreamingReadToEnd(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	fs := &S3FS{
		diskCache: cache,
	}
	vector := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Offset: 6,
				Size:   -1,
			},
		},
	}

	done, err := fs.readFullObjectToDiskCacheStreaming(
		ctx,
		vector,
		"foo/bar",
		func(context.Context, *int64, *int64) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader([]byte("hello world"))), nil
		},
	)

	assert.True(t, done)
	assert.Nil(t, err)
	assert.False(t, vector.Entries[0].done)
	assert.Equal(t, []byte("world"), vector.Entries[0].Data)
	assert.Equal(t, int64(5), vector.Entries[0].Size)
}

func TestS3FSReadFullObjectToDiskCacheStreamingUnexpectedEOF(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	fs := &S3FS{
		diskCache: cache,
	}
	vector := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{
				Offset: 6,
				Size:   20,
			},
		},
	}

	done, err := fs.readFullObjectToDiskCacheStreaming(
		ctx,
		vector,
		"foo/bar",
		func(context.Context, *int64, *int64) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader([]byte("hello world"))), nil
		},
	)

	assert.True(t, done)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF))
	assert.False(t, vector.Entries[0].done)
	assert.Nil(t, vector.Entries[0].Data)
	assert.Equal(t, int64(20), vector.Entries[0].Size)
}

func TestS3FSWillCacheFullObject(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(ctx) })
	fs := &S3FS{diskCache: cache}

	writer := new(bytes.Buffer)
	var reader io.ReadCloser
	tests := []struct {
		name   string
		vector *IOVector
		want   bool
	}{
		{
			name:   "ordinary entry",
			vector: &IOVector{Entries: []IOEntry{{Size: 1}}},
			want:   true,
		},
		{
			name:   "writer only",
			vector: &IOVector{Entries: []IOEntry{{Size: 1, WriterForRead: writer}}},
		},
		{
			name:   "read closer only",
			vector: &IOVector{Entries: []IOEntry{{Size: 1, ReadCloserForRead: &reader}}},
		},
		{
			name: "mixed ordinary and writer",
			vector: &IOVector{Entries: []IOEntry{
				{Size: 1, WriterForRead: writer},
				{Offset: 1, Size: 1},
			}},
		},
		{
			name: "zero-sized entry prevents publication",
			vector: &IOVector{Entries: []IOEntry{
				{Size: 1},
				{Offset: 1, Size: 0},
			}},
		},
		{
			name: "disk cache writes disabled",
			vector: &IOVector{
				Policy:  SkipDiskCacheWrites,
				Entries: []IOEntry{{Size: 1}},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, fs.willCacheFullObject(test.vector))
		})
	}
}

type S3CredentialTestCase struct {
	Skip bool
	ObjectStorageArguments
}

var s3CredentialTestCases = func() []S3CredentialTestCase {
	content, err := os.ReadFile("s3_fs_test_new.xml")
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		panic(err)
	}
	var spec struct {
		XMLName xml.Name               `xml:"Spec"`
		Cases   []S3CredentialTestCase `xml:"Case"`
	}
	err = xml.Unmarshal(content, &spec)
	if err != nil {
		panic(err)
	}
	return spec.Cases
}()

func TestNewS3FSFromSpec(t *testing.T) {
	if len(s3CredentialTestCases) == 0 {
		t.Skip("no case")
	}

	for _, kase := range s3CredentialTestCases {
		if kase.Skip {
			continue
		}

		t.Run(kase.Name, func(t *testing.T) {

			ctx := context.Background()
			fs, err := NewS3FS(
				ctx,
				kase.ObjectStorageArguments,
				DisabledCacheConfig,
				nil,
				true,
				false,
			)
			assert.Nil(t, err)
			_ = fs

		})

		t.Run(kase.Name+" bad bucket", func(t *testing.T) {

			args := kase.ObjectStorageArguments
			args.Bucket = args.Bucket + "foobarbaz"
			ctx := context.Background()
			_, err := NewS3FS(
				ctx,
				args,
				DisabledCacheConfig,
				nil,
				true,
				false,
			)
			if err == nil {
				t.Fatal("should fail")
			}

		})
	}

}

func TestNewS3NoDefaultCredential(t *testing.T) {
	ctx := context.Background()
	_, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Endpoint: "aliyuncs.com",
		},
		DisabledCacheConfig,
		nil,
		true,
		true,
	)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	assert.True(t, strings.Contains(err.Error(), "no valid credentials"))
}

func TestS3FSIOMerger(t *testing.T) {
	ctx := context.Background()

	fs, err := NewS3FS(
		context.Background(),
		ObjectStorageArguments{
			Endpoint: "disk",
			Bucket:   t.TempDir(),
		},
		CacheConfig{
			MemoryCapacity: ptrTo(toml.ByteSize(1 << 20)),
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)

	err = fs.Write(ctx, IOVector{
		FilePath: "foo",
		Policy:   SkipDiskCache, // skip disk cache
		Entries: []IOEntry{
			{
				Data: []byte("foo"),
				Size: 3,
			},
		},
	})
	require.NoError(t, err)

	cache := &blockingDataCache{
		DataCache:     fs.memCache.cache,
		updateStarted: make(chan struct{}),
		releaseUpdate: make(chan struct{}),
	}
	fs.memCache.cache = cache
	storage := &blockingReadObjectStorage{
		ObjectStorage: fs.storage,
		readStarted:   make(chan struct{}),
		releaseRead:   make(chan struct{}),
	}
	fs.storage = storage
	readCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	releaseRead := sync.OnceFunc(func() { close(storage.releaseRead) })
	releaseUpdate := sync.OnceFunc(func() { close(cache.releaseUpdate) })
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		releaseRead()
		releaseUpdate()
		wg.Wait()
		fs.Close(ctx)
	})

	newReadVector := func() *IOVector {
		return &IOVector{
			FilePath: "foo",
			Policy:   SkipFullFilePreloads,
			Entries: []IOEntry{
				{
					Size:        3,
					ToCacheData: CacheOriginalData,
				},
			},
		}
	}
	read := func(ctx context.Context) error {
		vec := newReadVector()
		defer vec.Release()
		if err := fs.Read(ctx, vec); err != nil {
			return err
		}
		if !bytes.Equal([]byte("foo"), vec.Entries[0].CachedData.Bytes()) {
			return errors.New("unexpected read data")
		}
		return nil
	}

	results := make(chan error, 2)
	startRead := func(ctx context.Context) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- read(ctx)
		}()
	}
	waitForSignal := func(ch <-chan struct{}, name string) {
		t.Helper()
		select {
		case <-ch:
		case <-readCtx.Done():
			t.Fatalf("timed out waiting for %s: %v", name, readCtx.Err())
		}
	}

	startRead(readCtx)
	waitForSignal(storage.readStarted, "object read")
	releaseRead()
	waitForSignal(cache.updateStarted, "cache update")

	// The cache update is deliberately blocked. The merge must still be active
	// at this point, otherwise a waiter can become a second merge leader before
	// the first leader's cache contents are visible. This assertion is
	// deterministically false with defer done() at the Merge call site.
	require.True(t, fs.ioMerger.IsMerging(fs.readMergeKey(newReadVector())))

	waiterCtx := WithEventLogger(readCtx)
	startRead(waiterCtx)
	waiterLogger := waiterCtx.Value(EventLoggerKey).(*eventLogger)
	require.Eventually(t, func() bool {
		waiterLogger.mu.Lock()
		defer waiterLogger.mu.Unlock()
		for _, ev := range *waiterLogger.events {
			if ev.ev == str_ioMerger_Merge_wait {
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond)

	releaseUpdate()
	require.NoError(t, <-results)
	require.NoError(t, <-results)
	require.Equal(t, int64(1), storage.readCount.Load())
}

func BenchmarkS3FSAllocateCacheData(b *testing.B) {
	ctx := context.Background()

	fs, err := NewS3FS(
		context.Background(),
		ObjectStorageArguments{
			Name:      "s3",
			Endpoint:  "disk",
			Bucket:    b.TempDir(),
			KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
		},
		CacheConfig{
			MemoryCapacity: ptrTo[toml.ByteSize](128 * 1024),
		},
		nil,
		false,
		false,
	)
	assert.Nil(b, err)
	defer fs.Close(ctx)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			data := fs.AllocateCacheData(ctx, 42)
			data.Release()
		}
	})
}

func TestS3FSFromSpecs(t *testing.T) {

	for _, spec := range prefixAwareStorageTestSpecs(t) {
		args := spec.args
		t.Run(args.Name, func(t *testing.T) {
			csPrefix := spec.scopedCS
			fixturePrefix := args.KeyPrefix
			if csPrefix {
				prepareCITestStorage(t, args)
			}

			testFileServiceWithContext(t, 0, func(ctx context.Context, name string) FileService {
				args.Name = name
				if csPrefix {
					args.KeyPrefix = path.Join(fixturePrefix, time.Now().Format("2006-01-02.15:04:05.000000"))
				} else {
					args.KeyPrefix = time.Now().Format("2006-01-02.15:04:05.000000")
				}

				fs, err := NewS3FS(
					ctx,
					args,
					DisabledCacheConfig,
					nil,
					true,
					false,
				)
				if err != nil {
					logutil.Error("S3FS errror",
						zap.Any("args", args),
						zap.Any("error", err),
					)
					t.Fatal(err)
				}

				return fs
			})

		})

	}

}

func TestS3FSCloseCancelsSynchronousPrefetch(t *testing.T) {
	_ = DefaultCacheDataAllocator()
	synctest.Test(t, func(t *testing.T) {
		fs := newReadContractFS(t, "S3", t.TempDir(), true).(*S3FS)
		backend := &blockingReadObjectStorage{
			ObjectStorage: fs.storage,
			readStarted:   make(chan struct{}),
		}
		fs.storage = backend
		request, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- fs.PrefetchFile(request, "key") }()
		<-backend.readStarted

		// A stuck Close hits the virtual deadline. Release the request
		// independently before asserting so a failure cannot strand it.
		ctx, stop := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
		defer stop()
		fs.Close(ctx)
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		require.NoError(t, ctx.Err())
		files, err := os.ReadDir(fs.diskCache.path)
		require.NoError(t, err)
		require.Empty(t, files)
	})
}

func TestS3FSCloseDrainsDiskBeforeDirectoryReuse(t *testing.T) {
	for _, mode := range []string{"active decode", "retry after expired close"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
			defer cancel()
			args := ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}
			config := CacheConfig{
				MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
				DiskCapacity:   ptrTo[toml.ByteSize](1 << 20),
				DiskPath:       ptrTo(t.TempDir()),
			}
			openFS := func() *S3FS {
				fs, err := NewS3FS(ctx, args, config, nil, false, false)
				require.NoError(t, err)
				t.Cleanup(func() { fs.Close(context.Background()) })
				return fs
			}

			old := openFS()
			if mode == "active decode" {
				// Hold the same scope that S3FS.Read releases after a shared decode.
				require.True(t, old.decodedReads.beginRead())
				t.Cleanup(old.decodedReads.endRead)
			}
			started, release := installBlockedDiskCacheFileSync(old.diskCache)
			t.Cleanup(release)
			require.NoError(t, old.Write(ctx, IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}))
			require.NoError(t, old.PrefetchFile(ctx, "obj"))
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("old file sync did not start")
			}
			if mode == "retry after expired close" {
				expired, stop := context.WithDeadline(ctx, time.Unix(1, 0))
				defer stop()
				old.Close(expired)
			}
			wait := &waitStartedContext{Context: ctx, started: make(chan struct{})}
			done := make(chan struct{})
			go func() { old.Close(wait); close(done) }()
			select {
			case <-wait.started:
				release()
			case <-done:
				t.Fatal("Close returned with an old disk publication still blocked")
			case <-ctx.Done():
				t.Fatal("Close did not reach its disk drain")
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("Close did not join the released worker")
			}
			require.NoError(t, ctx.Err())

			next := openFS()
			next.SetAsyncUpdate(false)
			require.NoError(t, next.Delete(ctx, "obj"))
			require.NoError(t, next.Write(ctx, IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 3, Data: []byte("new")}}}))
			for _, policy := range []Policy{SkipAllCache, SkipMemoryCache} {
				v := &IOVector{FilePath: "obj", Policy: policy, Entries: []IOEntry{{Size: 3}}}
				t.Cleanup(v.Release)
				require.NoError(t, next.Read(ctx, v))
				require.Equal(t, "new", string(v.Entries[0].Data))
				if policy == SkipMemoryCache {
					require.Same(t, next.diskCache, v.Entries[0].fromCache)
				}
			}
		})
	}
}

func TestS3FSPrefetchCanonicalObject(t *testing.T) {
	for _, path := range []string{"foo/bar", "replay:foo/bar"} {
		t.Run(path, func(t *testing.T) {
			fs := newReplayWriteTestFS(t)
			ctx := t.Context()
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: "replay:foo/bar", Policy: SkipAllCache, Entries: []IOEntry{{Size: 3, Data: []byte("abc")}},
			}))
			require.NoError(t, fs.PrefetchFile(ctx, path))
			require.Equal(t, []byte("abc"), readReplayCache(t, fs, "foo/bar"))
			require.True(t, moerr.IsMoErrCode(fs.PrefetchFile(ctx, "replay:missing"), moerr.ErrFileNotFound))
			require.True(t, moerr.IsMoErrCode(fs.PrefetchFile(ctx, "elsewhere:foo/bar"), moerr.ErrWrongService))
		})
	}
}

type cancelingReadWriter struct {
	bytes.Buffer
	cancel context.CancelFunc
	err    error
}

func (w *cancelingReadWriter) Write(p []byte) (int, error) {
	defer w.cancel()
	if w.err != nil {
		return 0, w.err
	}
	return w.Buffer.Write(p)
}

func TestS3FSBufferedReadCancellationAfterDelivery(t *testing.T) {
	for _, tc := range []struct {
		name      string
		writerErr error
		missing   bool
	}{
		{name: "delivered"},
		{name: "writer failed", writerErr: io.ErrClosedPipe},
		{name: "source missing", missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := newReplayWriteTestFS(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if !tc.missing {
				require.NoError(t, fs.Write(ctx, IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{{Size: 3, Data: []byte("abc")}}}))
			}
			w := &cancelingReadWriter{cancel: cancel, err: tc.writerErr}
			v := &IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 1}, {Offset: 1, Size: 2, WriterForRead: w}}}
			defer v.ReleaseReadResultOnError()
			err := fs.Read(ctx, v)
			if tc.missing {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
				require.NoError(t, ctx.Err(), "writer must not run on source failure")
				return
			}
			require.Equal(t, "a", string(v.Entries[0].Data))
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			if tc.writerErr != nil {
				require.ErrorIs(t, err, tc.writerErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "bc", w.String())
		})
	}
}

type cancelAfterStorageDelete struct {
	ObjectStorage
	cancel context.CancelFunc
}

func (s cancelAfterStorageDelete) Delete(ctx context.Context, keys ...string) error {
	err := s.ObjectStorage.Delete(ctx, keys...)
	if err == nil {
		s.cancel()
	}
	return err
}

func TestS3FSCommittedDeleteSurvivesCancellation(t *testing.T) {
	// A slow setup or cache operation must not consume a later operation's budget.
	ctx := t.Context()
	fs := newReplayWriteTestFS(t)
	write := func(path, value string) {
		t.Helper()
		writeCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
		defer cancel()
		require.NoError(t, fs.Write(writeCtx, IOVector{FilePath: path, Policy: SkipAllCache,
			Entries: []IOEntry{{Size: int64(len(value)), Data: []byte(value)}}}), "write %s", path)
	}
	prefetch := func(path string) {
		t.Helper()
		prefetchCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
		defer cancel()
		require.NoError(t, fs.PrefetchFile(prefetchCtx, path), "prefetch %s", path)
	}
	flush := func() {
		t.Helper()
		flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
		defer cancel()
		fs.FlushCache(flushCtx)
		require.NoError(t, flushCtx.Err(), "flush disk cache")
	}
	for _, key := range []string{"published", "pending", "queued", "keep"} {
		write(key, "old")
	}
	for _, key := range []string{"published", "keep"} {
		prefetch(key)
		flush()
		data, err := os.ReadFile(fs.diskCache.pathForFile(key))
		require.NoError(t, err)
		require.Equal(t, []byte("old"), data)
	}

	// Hold a full-file fill before rename. A range fill for another deleted
	// object must then still be in the worker queue at the time of deletion.
	started, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	fs.diskCache.beforeFilePublication = sync.OnceFunc(func() { close(started); <-resume })
	prefetch("pending")
	select {
	case <-started:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("pending fill did not reach publication")
	}
	entry := IOEntry{Size: 3, Data: []byte("old")}
	require.NoError(t, fs.diskCache.Update(ctx, &IOVector{FilePath: "queued", Entries: []IOEntry{entry}}, true))
	rangePath := rangeFilePath(fs.diskCache.rangeDirectory("queued"), entry)
	fs.diskCache.async.mu.Lock()
	_, admitted := fs.diskCache.async.mu.pending[rangePath]
	fs.diskCache.async.mu.Unlock()
	require.True(t, admitted, "range fill must be queued before deletion")

	request, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	fs.storage = cancelAfterStorageDelete{fs.storage, cancel}
	require.ErrorIs(t, fs.Delete(request, "replay:published", "pending", "queued"), context.Canceled)
	require.NoFileExists(t, fs.diskCache.pathForFile("published"))
	check := func(key string, policy Policy, want string) {
		t.Helper()
		readCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
		defer cancel()
		v := &IOVector{FilePath: key, Policy: policy, Entries: []IOEntry{{Size: 3}}}
		defer v.Release()
		err := fs.Read(readCtx, v)
		if want == "" {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%s: %q, %v", key, v.Entries[0].Data, err)
			return
		}
		require.NoError(t, err, "read %s with policy %d", key, policy)
		require.Equal(t, want, string(v.Entries[0].Data))
		if policy == SkipMemoryCache {
			require.Same(t, fs.diskCache, v.Entries[0].fromCache)
		}
	}
	for _, key := range []string{"published", "pending", "queued"} {
		check(key, SkipAllCache, "")
		check(key, SkipMemoryCache, "")
		write(key, "new")
	}
	check("keep", SkipMemoryCache, "old")
	release()
	flush()
	require.NoFileExists(t, fs.diskCache.pathForFile("pending"))
	require.NoFileExists(t, rangePath)
	for _, key := range []string{"published", "pending", "queued"} {
		check(key, SkipAllCache, "new")
		prefetch(key)
		flush()
		check(key, SkipMemoryCache, "new")
	}
}

func TestS3FSPrefetchBoundsStagedFullFiles(t *testing.T) {
	const capacity = 64 << 10
	ctx := t.Context()
	dir := t.TempDir()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
		DiskPath: &dir, DiskCapacity: ptrTo[toml.ByteSize](capacity),
	}, nil, false, false)
	require.NoError(t, err)
	defer fs.Close(context.Background())

	data := bytes.Repeat([]byte("abcd"), capacity/16)
	// Four files fill the staging budget. The final two exercise admission under pressure.
	keys := []string{"a", "b", "c", "d", "e", "overflow"}
	for _, key := range keys {
		require.NoError(t, fs.Write(ctx, IOVector{FilePath: key, Policy: SkipAllCache,
			Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
	}

	started, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	blockFirst := sync.OnceFunc(func() { close(started); <-resume })
	fs.diskCache.fileSync = func(*os.File) error { blockFirst(); return nil }
	require.NoError(t, fs.PrefetchFile(ctx, keys[0]))
	select {
	case <-started:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("prefetch did not reach sync")
	}
	for _, key := range keys[1:] {
		require.NoError(t, fs.PrefetchFile(ctx, key))
	}

	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	var staged int64
	for _, f := range files {
		require.True(t, strings.HasSuffix(f.Name(), cacheFileTempSuffix))
		info, err := f.Info()
		require.NoError(t, err)
		staged += info.Size()
	}
	require.Zero(t, fs.diskCache.cache.Used())
	require.Equal(t, int64(capacity), staged, "temporary files must share the disk budget")

	// An optional fill under pressure must still deliver all requested bytes
	// from a single source GET, and a successful upload must stay readable.
	var counters perfcounter.CounterSet
	v := &IOVector{FilePath: "overflow", Entries: []IOEntry{{Offset: 17, Size: 3}}}
	defer v.Release()
	require.NoError(t, fs.Read(perfcounter.WithCounterSet(ctx, &counters), v))
	require.Equal(t, data[17:20], v.Entries[0].Data)
	require.EqualValues(t, 1, counters.FileService.S3.Get.Load())
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: "upload", Policy: ReplayDataForDiskCache,
		Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))

	release()
	flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	fs.FlushCache(flushCtx)
	require.NoError(t, flushCtx.Err())
	require.NoFileExists(t, fs.diskCache.pathForFile("overflow"))
	require.NoFileExists(t, fs.diskCache.pathForFile("upload"))
	require.NoError(t, fs.PrefetchFile(ctx, "upload"))
	require.Equal(t, data, readReplayCache(t, fs, "upload"))
}

// With every background slot taken, cancelling a reader that waits for its download
// cancels the download and returns.
func TestS3FSReadFullObjectToDiskCacheStreamingCancelWhileWaiting(t *testing.T) {
	require.Eventually(t, func() bool { return len(backgroundFills) == 0 },
		diskCacheLifecycleTestTimeout, time.Millisecond, "fills of earlier tests released their slots")
	for i := 0; i < cap(backgroundFills); i++ {
		backgroundFills <- struct{}{}
	}
	t.Cleanup(func() {
		for i := 0; i < cap(backgroundFills); i++ {
			<-backgroundFills
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pr, pw := io.Pipe()
	go func() { _, _ = pw.Write([]byte("hello")) }()
	cache, _, done := streamFill(t, ctx, func(fillCtx context.Context, _ *int64, _ *int64) (io.ReadCloser, error) {
		go func() {
			<-fillCtx.Done()
			_ = pw.CloseWithError(fillCtx.Err())
		}()
		return pr, nil
	})

	select {
	case err := <-done:
		t.Fatalf("read returned before its download ended: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	require.Error(t, waitResult(t, done))
	require.False(t, cache.cache.Contains(cache.pathForFile("foo/bar")))
}
