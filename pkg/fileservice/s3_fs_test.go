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
	"cmp"
	"context"
	"encoding/csv"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/minio/minio-go/v7"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type objectStorageReadRange struct {
	key string
	min *int64
	max *int64
}

func TestFileServiceReadCancellationCapability(t *testing.T) {
	require.True(t, SupportsReadCancellation(&S3FS{rawStorage: &AwsSDKv2{}}))
	require.True(t, SupportsReadCancellation(&S3FS{rawStorage: &MinioSDK{}}))
	require.True(t, SupportsReadCancellation(&S3FS{rawStorage: &AliyunSDK{}}))
	require.True(t, SupportsReadCancellation(&S3FS{rawStorage: &QCloudSDK{}}))
	require.False(t, SupportsReadCancellation(&S3FS{rawStorage: &HDFS{}}))
	require.False(t, SupportsReadCancellation(&S3FS{rawStorage: &diskObjectStorage{}}))
	require.False(t, SupportsReadCancellation(&MemoryFS{}))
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
	src := &S3FS{name: "src", keyPrefix: "cluster", server: newObjectStorageServer(srcStorage, 1024), rawStorage: srcStorage}
	dst := &S3FS{name: "dst", keyPrefix: "fixture", server: newObjectStorageServer(dstStorage, 1024), rawStorage: dstStorage}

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

	noCopier := &S3FS{name: "dst", server: newObjectStorageServer(dummyObjectStorage{}, 1024), rawStorage: dummyObjectStorage{}}
	copied, err = noCopier.CopyObject(ctx, src, "objects/a", "objects/b")
	require.NoError(t, err)
	require.False(t, copied)
	_, err = noCopier.CopyObject(ctx, src, "", "objects/b")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "got %v", err)
	_, err = noCopier.CopyObject(ctx, src, "objects/a", "")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "got %v", err)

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
	_, err = dst.CopyObject(ctx, src, "", "objects/b")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "got %v", err)
	_, err = dst.CopyObject(ctx, src, "objects/a", "")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "got %v", err)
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

func TestIsS3BackedFileServiceResolvesWrappers(t *testing.T) {
	s3 := &S3FS{name: "archive"}
	local := dummyFileService{name: "local"}
	services, err := NewFileServices("local", local, s3)
	require.NoError(t, err)

	require.True(t, IsS3BackedFileService(services, "archive:input.arrow"))
	require.True(t, IsS3BackedFileService(SubPath(s3, "tenant"), "input.arrow"))
	require.False(t, IsS3BackedFileService(services, "local:input.arrow"))
	require.False(t, IsS3BackedFileService(services, "missing:input.arrow"))
	require.False(t, IsS3BackedFileService(nil, "archive:input.arrow"))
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
	mu    sync.Mutex
	reads []objectStorageReadRange
}

type controlledRangeObjectStorage struct {
	dummyObjectStorage
	data            []byte
	followerStarted chan struct{}
	releaseFollower chan struct{}
	followerOnce    sync.Once
	readCount       atomic.Int64
}

type heldWriter struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

type blockingDataCache struct {
	memoryCacheBacking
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

func (b *blockingDataCache) Set(ctx context.Context, key fscache.CacheKey, data fscache.Data, versions ...fscache.ReadVersion) (bool, error) {
	if b.updateCount.Add(1) == 1 {
		close(b.updateStarted)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-b.releaseUpdate:
		}
	}
	return b.memoryCacheBacking.Set(ctx, key, data, versions...)
}

func (g *generatedRangeObjectStorage) Read(
	_ context.Context,
	key string,
	min *int64,
	max *int64,
) (io.ReadCloser, error) {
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

func (g *generatedRangeObjectStorage) readRanges() []objectStorageReadRange {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]objectStorageReadRange(nil), g.reads...)
}

func (c *controlledRangeObjectStorage) Read(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
) (io.ReadCloser, error) {
	if c.readCount.Add(1) > 1 {
		c.followerOnce.Do(func() { close(c.followerStarted) })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.releaseFollower:
		}
	}
	start := int64(0)
	if min != nil {
		start = *min
	}
	// A range past the end of the object reads the bytes it has, as object storage does.
	end := int64(len(c.data))
	if max != nil && *max < end {
		end = *max
	}
	if start < 0 || end < start {
		return nil, errors.New("expected a valid bounded range read")
	}
	return io.NopCloser(bytes.NewReader(c.data[start:end])), nil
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
			switch storage := fs.server.raw.(type) {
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
	return fs.server.raw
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
	// Exercise representative cache reads without repeatedly rereading the
	// whole object. The old 1000-point ramp performed about 4 GiB of reads for
	// an 8 MiB fixture while checking the same disk-cache hit invariant.
	readSizes := []int{
		1,
		4 << 10,
		_ReadCoalesceSize,
		1 << 20,
		len(data) / 2,
		len(data) - 1,
		len(data),
	}
	lastHit := int64(0)
	for _, size := range readSizes {
		vec := &IOVector{
			FilePath: "foo/bar",
			Entries: []IOEntry{
				{
					Size: int64(size),
				},
			},
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)
		assert.Equal(t, data[:size], vec.Entries[0].Data)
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

	diskPath := fs.diskCache.wholePath("foo/bar", 11)
	_, err = os.Stat(diskPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	unblock()
	flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	fs.FlushCache(flushCtx)
	require.NoError(t, flushCtx.Err())
	data, err := os.ReadFile(diskPath)
	require.NoError(t, err)
	require.Equal(t, []byte("hello world"), data)
}

func TestS3FSWriteDiskCacheFinalizeMode(t *testing.T) {
	for _, test := range []struct {
		name  string
		async bool
	}{
		{name: "async", async: true},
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

			diskPath := fs.diskCache.wholePath("foo/bar", 11)
			select {
			case err := <-writeDone:
				require.NoError(t, err)
			case <-time.After(diskCacheLifecycleTestTimeout):
				unblock()
				t.Fatalf("write waited for disk finalization: %v", <-writeDone)
			}
			_, err = os.Stat(diskPath)
			require.ErrorIs(t, err, os.ErrNotExist)

			unblock()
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
		},
	}
	err = fs.Read(ctx, vec)
	assert.Nil(t, err)
	assert.NotNil(t, vec.Entries[0].CachedData)
	if vec.Entries[0].CachedData != nil {
		assert.Equal(t, data, vec.Entries[0].CachedData.Bytes())
	}
	assert.Nil(t, vec.Entries[0].Data)
	assert.Equal(t, int64(1), pcSet.FileService.S3.Get.Load())
	vec.Release()
}

// The full-object default lets later reads reuse one disk-cache artifact.
// Without a disk cache, the default must not expand a bounded entry.
func TestS3FSReadPolicyPreservesFullObjectDefault(t *testing.T) {
	for _, tc := range []struct {
		name         string
		policy       Policy
		disk, memory bool
		noCache      bool
		min          int64
		max          *int64
	}{
		// A whole object of unknown size is read from its start, its first part at most.
		{name: "default full object", disk: true, min: 0, max: ptrTo(int64(DefaultDiskPrefetchObjectSplitMin))},
		{name: "explicit range", disk: true, policy: SkipFullFilePreloads, min: 123, max: ptrTo(int64(130))},
		{name: "zero cache capacities", min: 123, max: ptrTo(int64(130))},
		{name: "memory cache only", memory: true, min: 123, max: ptrTo(int64(130))},
		{name: "cache initialization disabled", disk: true, noCache: true, min: 123, max: ptrTo(int64(130))},
		{name: "disk writes disabled", disk: true, policy: SkipDiskCacheWrites, min: 123, max: ptrTo(int64(130))},
		{name: "disk reads disabled", disk: true, policy: SkipDiskCacheReads, min: 123, max: ptrTo(int64(130))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			config := CacheConfig{
				MemoryCapacity: ptrTo[toml.ByteSize](0),
				DiskCapacity:   ptrTo[toml.ByteSize](0),
				DiskPath:       ptrTo(t.TempDir()),
			}
			if tc.disk {
				config.DiskCapacity = ptrTo[toml.ByteSize](1 << 20)
			}
			if tc.memory {
				config.MemoryCapacity = ptrTo[toml.ByteSize](1 << 20)
			}
			fs, err := NewS3FS(
				ctx,
				ObjectStorageArguments{
					Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
				},
				config,
				nil, tc.noCache, false,
			)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })

			data := bytes.Repeat([]byte("abcd"), 64)
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: "foo/bar",
				Entries:  []IOEntry{{Size: int64(len(data)), Data: data}},
				Policy:   SkipDiskCache | SkipMemoryCache,
			}))

			recorder := &readRangeRecordingObjectStorage{ObjectStorage: fs.server.raw}
			fs.server.raw = recorder
			vec := &IOVector{
				FilePath: "foo/bar",
				Policy:   tc.policy,
				Entries:  []IOEntry{{Offset: 123, Size: 7}},
			}
			t.Cleanup(vec.Release)
			require.NoError(t, fs.Read(ctx, vec))
			require.Equal(t, data[123:130], vec.Entries[0].Data)
			require.Equal(t, tc.policy, vec.Policy, "range selection must not mutate caller policy")

			read, ok := recorder.lastRead()
			require.True(t, ok)
			require.NotNil(t, read.min)
			require.Equal(t, tc.min, *read.min)
			if tc.max == nil {
				require.Nil(t, read.max)
			} else {
				require.Equal(t, *tc.max, *read.max)
			}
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
	data := make([]byte, off+size+2)
	for i := range data {
		data[i] = byte(i % 251)
	}
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: key, Policy: SkipAllCache,
		Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
	rec := &readRangeRecordingObjectStorage{ObjectStorage: fs.server.raw}
	fs.server.raw = rec
	entry := IOEntry{Offset: off, Size: size, ToCacheData: CacheOriginalData}
	read := func(ctx context.Context, offset int64) {
		t.Helper()
		v := IOVector{FilePath: key, Entries: []IOEntry{entry}}
		v.Entries[0].Offset = offset
		defer v.Release()
		require.NoError(t, fs.Read(ctx, &v))
		require.Equal(t, data[offset:offset+size], v.Entries[0].CachedData.Bytes())
		require.Zero(t, v.Policy)
		// A read joins a fill of its range still publishing; each read starts with none.
		waitFillsIdle(t, fs.diskCache)
	}

	// Under memory pressure, a repeat miss may issue another GET, but it
	// must not start a whole-object fill or leave a disk range behind.
	func() {
		held := fs.memCache.AllocateCacheData(ctx, 1<<20)
		defer held.Release()
		read(lockRead, off)
		read(lockRead, off)
	}()
	r := objectStorageReadRange{key: key, min: ptrTo(off), max: ptrTo(off + size)}
	require.Equal(t, []objectStorageReadRange{r, r}, rec.reads)
	fs.diskCache.Flush(ctx)
	require.False(t, IsWholeObjectCached(fs, key))
	require.Empty(t, fs.diskCache.ranges.of(fs.diskCache.objectKey(key)))

	read(lockRead, off)
	read(lockRead, off) // decoded memory hit
	require.Equal(t, []objectStorageReadRange{r, r, r}, rec.reads)
	n := len(rec.reads)
	read(ctx, off+1) // ordinary miss still fills the whole object
	require.Greater(t, len(rec.reads), n)
	require.Equal(t, ptrTo(int64(0)), rec.reads[n].min)
	fs.diskCache.Flush(ctx)
	require.True(t, IsWholeObjectCached(fs, key))
	n = len(rec.reads)
	read(lockRead, off+2) // no decoded hit here: reuse the cached object
	require.Len(t, rec.reads, n)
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
		ObjectStorage: fs.server.raw,
	}
	fs.server.raw = recorder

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
	for _, tc := range []struct {
		name               string
		sparse, holdRange  bool
		deadline, wantWait time.Duration
		wantGETs           int
	}{
		{"cancel sparse", true, false, 100 * time.Millisecond, 100 * time.Millisecond, 0},
		{"sparse", true, false, 30 * time.Second, 200 * time.Millisecond, 2},
		{"single", false, false, 30 * time.Second, 0, 1},
		{"cancel exact", false, true, 500 * time.Millisecond, 500 * time.Millisecond, 0},
		{"busy exact range", false, true, 30 * time.Second, time.Second, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fs, err := NewS3FS(t.Context(),
					ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
					CacheConfig{
						MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
						DiskPath:       ptrTo(t.TempDir()),
						DiskCapacity:   ptrTo[toml.ByteSize](1 << 20),
					}, nil, false, false)
				require.NoError(t, err)
				defer fs.Close(context.Background())
				<-fs.diskCache.load.done
				storage := &generatedRangeObjectStorage{}
				fs.server.raw = storage

				first := IOEntry{Offset: 123, Size: 3, ToCacheData: CacheOriginalData}
				v := &IOVector{FilePath: "foo/bar", Entries: []IOEntry{first}}
				if tc.sparse {
					v.Entries = append(v.Entries, IOEntry{Offset: far, Size: 3, ToCacheData: CacheOriginalData})
				}
				defer v.Release()
				// Hold the whole-object merge before a download becomes visible.
				full := fs.readMergeKey(v)
				require.True(t, full.FullObject && full.CacheFill)
				release, _ := fs.ioMerger.merge(full)
				require.NotNil(t, release)
				defer release()
				exact, ok := fs.singleEntryRangeMergeKey(v)
				if tc.holdRange {
					// Hold a real range fetch so the follower could also encounter
					// the same in-flight request in the disk cache.
					require.True(t, ok)
					blocked := &blockingReadObjectStorage{
						ObjectStorage: storage,
						readStarted:   make(chan struct{}),
						releaseRead:   make(chan struct{}),
					}
					fs.server.raw = blocked
					leader := &IOVector{FilePath: v.FilePath, Entries: []IOEntry{first}}
					defer leader.Release()
					done := make(chan error, 1)
					go func() { done <- fs.Read(t.Context(), leader) }()
					select {
					case <-blocked.readStarted:
					case err := <-done:
						t.Fatalf("range leader returned before starting its GET (%v)", err)
					}
					defer func() {
						close(blocked.releaseRead)
						require.NoError(t, <-done)
					}()
					require.True(t, fs.ioMerger.IsMerging(exact))
				}

				ctx, cancel := context.WithTimeout(t.Context(), tc.deadline)
				defer cancel()
				start := time.Now()
				err = fs.Read(ctx, v)
				require.Equal(t, tc.wantWait, time.Since(start))
				require.True(t, fs.ioMerger.IsMerging(full))
				if ok {
					require.Equal(t, tc.holdRange, fs.ioMerger.IsMerging(exact))
				}
				require.Zero(t, v.Policy)
				reads := storage.readRanges()
				require.Len(t, reads, tc.wantGETs)
				if tc.wantGETs == 0 {
					require.ErrorIs(t, err, context.DeadlineExceeded)
					return
				}
				require.NoError(t, err)
				for i, entry := range v.Entries {
					require.Equal(t, entry.Offset, *reads[i].min)
					require.Equal(t, entry.Offset+entry.Size, *reads[i].max)
					require.Equal(t, []byte{0, 0, 0}, entry.CachedData.Bytes())
				}
				if tc.holdRange {
					// The fallback must publish before the original GET is released.
					cached := &IOVector{FilePath: v.FilePath, Entries: []IOEntry{first}}
					defer cached.Release()
					require.NoError(t, fs.ReadCache(ctx, cached))
					require.NotNil(t, cached.Entries[0].CachedData)
					require.Equal(t, []byte{0, 0, 0}, cached.Entries[0].CachedData.Bytes())
				}
			})
		})
	}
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
	fs.server.raw = storage
	vector := &IOVector{
		FilePath: "foo/bar",
		Entries: []IOEntry{
			{Offset: 0, Size: 1},
			{Offset: 9 << 20, Size: 1},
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

	reads := storage.readRanges()
	require.Len(t, reads, 2)
	require.Equal(t, int64(0), *reads[0].min)
	require.Equal(t, int64(1), *reads[0].max)
	require.Equal(t, int64(9<<20), *reads[1].min)
	require.Equal(t, int64(9<<20)+1, *reads[1].max)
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
	t.Cleanup(func() { fs.Close(ctx) })

	data := make([]byte, 1025)
	data[0] = 1
	data[len(data)-1] = 2
	storage := &controlledRangeObjectStorage{
		data:            data,
		followerStarted: make(chan struct{}),
		releaseFollower: make(chan struct{}),
	}
	releaseFollower := sync.OnceFunc(func() { close(storage.releaseFollower) })
	fs.server.raw = storage
	fs.rawStorage = storage
	fs.streams = storage
	t.Cleanup(releaseFollower)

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
			{Offset: int64(len(data) - 1), Size: 1},
		},
	}
	t.Cleanup(followerVector.Release)
	require.False(t, fs.readMergeKey(leaderVector).CacheFill)
	require.True(t, fs.readMergeKey(followerVector).CacheFill)
	require.NotEqual(t, fs.readMergeKey(leaderVector), fs.readMergeKey(followerVector))

	leaderDone := make(chan error, 1)
	go func() { leaderDone <- fs.Read(ctx, leaderVector) }()
	t.Cleanup(func() {
		releaseWriter()
		select {
		case err := <-leaderDone:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Error("non-cache-producing leader did not terminate")
		}
	})
	select {
	case <-writer.started:
	case <-time.After(5 * time.Second):
		t.Fatal("non-cache-producing leader did not reach its writer")
	}
	require.False(t, fs.ioMerger.IsMerging(fs.readMergeKey(leaderVector)))

	followerDone := make(chan error, 1)
	go func() { followerDone <- fs.Read(ctx, followerVector) }()
	select {
	case <-storage.followerStarted:
	case err := <-followerDone:
		require.NoError(t, err)
		t.Fatal("cache-producing follower completed before the controlled storage read was observed")
	case <-time.After(5 * time.Second):
		releaseWriter()
		releaseFollower()
		t.Fatal("cache-producing follower did not start storage read while non-cache-producing leader was blocked")
	}
	releaseFollower()
	select {
	case err := <-followerDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		releaseWriter()
		t.Fatal("cache-producing follower did not terminate after storage release")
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
	t.Cleanup(func() { fs.Close(ctx) })
	generatedStorage := &generatedRangeObjectStorage{}
	storage := &blockingReadObjectStorage{
		ObjectStorage: generatedStorage,
		readStarted:   make(chan struct{}),
		releaseRead:   make(chan struct{}),
	}
	fs.server.raw = storage
	vector := &IOVector{
		FilePath: "foo/bar",
		Policy:   SkipFullFilePreloads | SkipDiskCacheWrites,
		Entries:  []IOEntry{{Offset: 0, Size: 1}},
	}
	t.Cleanup(vector.Release)
	finishMerge, waitMerge := fs.ioMerger.Merge(fs.readMergeKey(vector), maxIOWaitDuration)
	require.NotNil(t, finishMerge)
	require.Nil(t, waitMerge)
	releaseMerge := sync.OnceFunc(finishMerge)
	t.Cleanup(releaseMerge)
	releaseRead := sync.OnceFunc(func() { close(storage.releaseRead) })
	t.Cleanup(releaseRead)

	readCtx := WithEventLogger(context.Background())
	waiterLogger := readCtx.Value(EventLoggerKey).(*eventLogger)
	readDone := make(chan error, 1)
	readExited := make(chan struct{})
	go func() {
		defer close(readExited)
		readDone <- fs.Read(readCtx, vector)
	}()
	t.Cleanup(func() {
		releaseRead()
		releaseMerge()
		select {
		case <-readExited:
		case <-time.After(5 * time.Second):
			t.Error("range follower goroutine did not terminate")
		}
	})
	require.Eventually(t, func() bool {
		waiterLogger.mu.Lock()
		defer waiterLogger.mu.Unlock()
		for _, ev := range *waiterLogger.events {
			if ev.ev == str_ioMerger_Merge_wait {
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond,
		"range follower did not join the held merge generation")
	select {
	case <-storage.readStarted:
		require.True(t, fs.ioMerger.IsMerging(fs.readMergeKey(vector)),
			"the timed-out follower must bypass, rather than replace, the held generation")
	case err := <-readDone:
		require.NoError(t, err)
		t.Fatal("range follower completed before its fallback storage read was observed")
	case <-time.After(5 * time.Second):
		releaseMerge()
		releaseRead()
		t.Fatal("range follower did not bypass the timed-out merge generation")
	}
	releaseRead()
	select {
	case err := <-readDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		releaseMerge()
		t.Fatal("range follower did not terminate after its fallback storage read was released")
	}
	reads := generatedStorage.readRanges()
	require.Len(t, reads, 1)
	require.Equal(t, int64(0), *reads[0].min)
	require.Equal(t, int64(1), *reads[0].max)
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
	fs.server.raw = storage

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

func TestS3FSSingleEntryRangeMergeKeyValidation(t *testing.T) {
	fs := &S3FS{memCache: &MemCache{}}
	cacheableEntry := func(offset int64) IOEntry {
		return IOEntry{
			Offset:      offset,
			Size:        7,
			ToCacheData: CacheOriginalData,
		}
	}

	t.Run("skips completed entries", func(t *testing.T) {
		completed := cacheableEntry(10)
		completed.done = true
		vector := &IOVector{
			FilePath: "foo/bar",
			Entries:  []IOEntry{completed, cacheableEntry(123)},
		}

		key, ok := fs.singleEntryRangeMergeKey(vector)
		require.True(t, ok)
		require.Equal(t, IOMergeKey{
			Path:      "foo/bar",
			Offset:    123,
			End:       130,
			CacheFill: true,
		}, key)
	})

	t.Run("rejects an already completed vector", func(t *testing.T) {
		completed := cacheableEntry(10)
		completed.done = true

		_, ok := fs.singleEntryRangeMergeKey(&IOVector{
			FilePath: "foo/bar",
			Entries:  []IOEntry{completed},
		})
		require.False(t, ok)
	})

	t.Run("rejects multiple unfinished entries", func(t *testing.T) {
		_, ok := fs.singleEntryRangeMergeKey(&IOVector{
			FilePath: "foo/bar",
			Entries: []IOEntry{
				cacheableEntry(10),
				cacheableEntry(20),
			},
		})
		require.False(t, ok)
	})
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
	fs.server.raw = storage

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

	// The leader can return before its buffered download is retired.
	// A follower arriving then may legitimately join that download. Wait
	// for retirement while keeping disk publication blocked so this case
	// specifically exercises a new GET during finalization.
	objects := &fs.diskCache.prefetchObjects
	key := fs.diskCache.objectKey("foo/bar")
	require.Eventually(t, func() bool {
		objects.mu.Lock()
		defer objects.mu.Unlock()
		return len(objects.m[key]) == 0
	}, diskCacheLifecycleTestTimeout, time.Millisecond)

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
	diskPath := fs.diskCache.pathForIOEntry("foo/bar", follower.Entries[0])

	unblock()
	// Flush waits for the async finalizer to publish the cache file.  Keep a
	// generous bounded deadline here: the finalizer is deliberately blocked
	// above, and a loaded CI worker may need more than one scheduler quantum
	// after it is released.  The test still fails fast on a genuinely stuck
	// finalizer while avoiding a false timeout caused by CI contention.
	flushCtx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	fs.FlushCache(flushCtx)
	require.NoError(t, flushCtx.Err())
	require.FileExists(t, diskPath)
}

// streamFill runs readFullObjectToDiskCacheStreaming of foo/bar bytes 1-3 in the
// background with an async disk cache, reading the object from getReader.
func streamFill(
	t *testing.T,
	ctx context.Context,
	getReader func(context.Context, *int64, *int64) (io.ReadCloser, error),
) (*DiskCache, *IOVector, chan error) {
	return streamFillOn(t, ctx, newObjectStorageServer(nil, minRequestRoom), getReader)
}

// fullBackground returns a server whose background fills all run.
func fullBackground() *objectStorageServer {
	g := newObjectStorageServer(nil, minRequestRoom)
	for g.takeFill(0) {
	}
	return g
}

// streamFillOn is streamFill through a file service whose server is g.
func streamFillOn(
	t *testing.T,
	ctx context.Context,
	g *objectStorageServer,
	getReader func(context.Context, *int64, *int64) (io.ReadCloser, error),
) (*DiskCache, *IOVector, chan error) {
	cache, err := NewDiskCache(context.Background(), t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(context.Background()) })
	cache.server = g
	s3 := &S3FS{diskCache: cache, server: g}
	vector := &IOVector{FilePath: "foo/bar", Entries: []IOEntry{{Offset: 1, Size: 3}}}
	done := make(chan error, 1)
	go func() {
		ok, err := s3.readFullObjectToDiskCacheStreaming(ctx, vector, "foo/bar", getterSource(getReader))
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

// heldWholeRead starts a read of bytes [1, 4) of file through s whose whole-object
// download sends "hello", then the rest once release is closed; the channel receives the
// read's error.
func heldWholeRead(s *S3FS, file string, release <-chan struct{}) chan error {
	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write([]byte("hello"))
		<-release
		_, _ = pw.Write([]byte(" world"))
		_ = pw.Close()
	}()
	vector := &IOVector{FilePath: file, Entries: []IOEntry{{Offset: 1, Size: 3}}}
	done := make(chan error, 1)
	go func() {
		_, err := s.readFullObjectToDiskCacheStreaming(context.Background(), vector, file,
			getterSource(func(context.Context, *int64, *int64) (io.ReadCloser, error) { return pr, nil }))
		done <- err
	}()
	return done
}

// Each file service bounds its own background fills at half its room: with half the room
// of one running downloads that continue after their readers returned, a reader of
// another file service returns once its bytes are captured, and the next reader of the
// first waits for its download.
func TestBackgroundFillsBoundPerFileService(t *testing.T) {
	newFS := func() *S3FS {
		cache, err := NewDiskCache(context.Background(), t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
		require.NoError(t, err)
		t.Cleanup(func() { cache.Close(context.Background()) })
		cache.server = newObjectStorageServer(nil, minRequestRoom)
		return &S3FS{diskCache: cache, server: cache.server}
	}
	a, b := newFS(), newFS()
	release := make(chan struct{})
	defer close(release)
	for i := range a.server.backgroundMax {
		require.NoError(t, waitResult(t, heldWholeRead(a, fmt.Sprintf("a/%d", i), release)), "read %d", i)
	}
	require.NoError(t, waitResult(t, heldWholeRead(b, "b", release)))
	waiting := heldWholeRead(a, "a/next", release)
	require.Never(t, func() bool { return len(waiting) > 0 }, 50*time.Millisecond, time.Millisecond)
	require.Equal(t, a.server.backgroundMax, fillsRunning(a.server))
	require.Equal(t, 1, fillsRunning(b.server))
}

// A download that fails after the ranges were captured does not fail the read, also with
// every background slot taken; cancelling the read before its ranges are captured, or
// while it waits for its download with every background slot taken, cancels the download.
// None caches anything.
func TestS3FSReadFullObjectToDiskCacheStreamingErrorAfterCapture(t *testing.T) {
	for _, tc := range []struct {
		name    string
		written string
		full    bool
		cancel  bool
	}{
		{name: "error after capture", written: "hello world"},
		{name: "error after capture with background full", written: "hello", full: true},
		{name: "cancel before capture", written: "h", cancel: true},
		{name: "cancel while waiting with background full", written: "hello", full: true, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newObjectStorageServer(nil, minRequestRoom)
			if tc.full {
				g = fullBackground()
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			prefixWritten := make(chan struct{})
			fail := make(chan struct{})
			cache, vector, done := streamFillOn(t, ctx, g, func(fillCtx context.Context, _ *int64, _ *int64) (io.ReadCloser, error) {
				// The downloader writes each chunk and publishes its progress
				// before reading again. Only then can we inject the failure.
				tail := readerFunc(func([]byte) (int, error) {
					close(prefixWritten)
					select {
					case <-fail:
						return 0, errors.New("source failed")
					case <-fillCtx.Done():
						return 0, fillCtx.Err()
					}
				})
				return io.NopCloser(io.MultiReader(strings.NewReader(tc.written), tail)), nil
			})
			waitClosed(t, prefixWritten, "download prefix")
			if tc.full {
				select {
				case err := <-done:
					t.Fatalf("read returned before its download ended: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
			}
			if tc.cancel {
				cancel()
				err := waitResult(t, done)
				require.Error(t, err)
				if !tc.full {
					require.ErrorIs(t, err, context.Canceled)
				}
			} else {
				if !tc.full {
					require.NoError(t, waitResult(t, done))
				}
				close(fail)
				if tc.full {
					require.NoError(t, waitResult(t, done))
				}
				require.Equal(t, []byte("ell"), vector.Entries[0].Data)
			}
			flushCtx, cancelFlush := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
			defer cancelFlush()
			cache.Flush(flushCtx)
			require.Empty(t, cache.objectFiles("foo/bar"))
		})
	}
}

func TestS3FSFullObjectReadCancelDoesNotWaitForWriteback(t *testing.T) {
	page := int64(os.Getpagesize())
	for _, offset := range []int64{0, page} {
		t.Run(fmt.Sprintf("offset-%d", offset), func(t *testing.T) {
			cache := newLifecycleTestDiskCache(t)
			cache.writeBudget = &cacheWriteBudget{limit: page}
			started, unblock := installBlockedDiskCacheFileSync(cache)
			defer unblock()
			g := fullBackground() // even a captured read must wait synchronously
			cache.server = g
			s := &S3FS{diskCache: cache, server: g}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			vector := &IOVector{FilePath: "foo/bar", Entries: []IOEntry{{Offset: offset, Size: 1}}}
			data := make([]byte, page)
			done := make(chan error, 1)
			go func() {
				_, err := s.readFullObjectToDiskCacheStreaming(ctx, vector, "foo/bar",
					getterSource(func(context.Context, *int64, *int64) (io.ReadCloser, error) {
						return io.NopCloser(io.MultiReader(bytes.NewReader(data), bytes.NewReader(data))), nil
					}))
				done <- err
			}()
			waitClosed(t, started, "intermediate writeback")
			cancel()
			require.ErrorIs(t, waitResult(t, done), context.Canceled)
			require.Equal(t, page, cache.writeBudget.used.Load(), "worker still owns its dirty pages")
			unblock()
			cache.Close(context.Background())
			require.Zero(t, cache.writeBudget.used.Load())
		})
	}
}

// With every background slot taken, a reader waits for its download as before.
func TestS3FSReadFullObjectToDiskCacheStreamingWaitsWhenBackgroundFull(t *testing.T) {
	g := fullBackground()
	ctx := context.Background()
	pr, pw := io.Pipe()
	release := make(chan struct{})
	go func() {
		_, _ = pw.Write([]byte("hello"))
		<-release
		_, _ = pw.Write([]byte(" world"))
		_ = pw.Close()
	}()
	_, vector, done := streamFillOn(t, ctx, g, func(context.Context, *int64, *int64) (io.ReadCloser, error) {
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

func loggedMergeWait(ctx context.Context) bool {
	waiterLogger := ctx.Value(EventLoggerKey).(*eventLogger)
	waiterLogger.mu.Lock()
	defer waiterLogger.mu.Unlock()
	if waiterLogger.events == nil {
		return false
	}
	for _, ev := range *waiterLogger.events {
		if ev.ev == str_ioMerger_Merge_wait {
			return true
		}
	}
	return false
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
		memoryCacheBacking: fs.memCache.cache,
		updateStarted:      make(chan struct{}),
		releaseUpdate:      make(chan struct{}),
	}
	fs.memCache.cache = cache
	storage := &blockingReadObjectStorage{
		ObjectStorage: fs.server.raw,
		readStarted:   make(chan struct{}),
		releaseRead:   make(chan struct{}),
	}
	fs.server.raw = storage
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
	require.Eventually(t, func() bool {
		return loggedMergeWait(waiterCtx)
	}, 5*time.Second, time.Millisecond)

	releaseUpdate()
	require.NoError(t, <-results)
	require.NoError(t, <-results)
	require.Equal(t, int64(1), storage.readCount.Load())
}

func TestNewS3FSCacheInitializationFailureRollsBackMemoryCache(t *testing.T) {
	ctx := context.Background()
	cachePath := t.TempDir() + "/not-a-directory"
	require.NoError(t, os.WriteFile(cachePath, nil, 0o644))
	name := t.Name()

	fs, err := NewS3FS(
		ctx,
		ObjectStorageArguments{
			Name:     name,
			Endpoint: "disk",
			Bucket:   t.TempDir(),
		},
		CacheConfig{
			MemoryCapacity: ptrTo(toml.ByteSize(1 << 20)),
			DiskCapacity:   ptrTo(toml.ByteSize(1 << 20)),
			DiskPath:       &cachePath,
		},
		nil,
		false,
		false,
	)
	require.Nil(t, fs)
	require.Error(t, err)

	registered := false
	allMemoryCaches.Range(func(_, value any) bool {
		if value.(memoryCacheRegistration).name == name {
			registered = true
			return false
		}
		return true
	})
	require.False(t, registered)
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

	benchmarkFileServiceAllocateCacheData(b, fs.AllocateCacheData, 42, 1)
}

func BenchmarkS3FSAllocateCacheDataHighCardinality(b *testing.B) {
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

	benchmarkFileServiceAllocateCacheData(b, fs.AllocateCacheData, 1, 1024)
}

func TestS3FSFromSpecs(t *testing.T) {

	for _, args := range objectStorageArgumentsForTest("test", t) {

		t.Run(args.Name, func(t *testing.T) {
			csPrefix := args.Name == "cs-s3"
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

func TestS3FSReadWrapperOwnership(t *testing.T) {
	t.Run("stream-retry", func(t *testing.T) {
		var opens int
		var closes [2]int
		closeErr := errors.New("provider close failed")
		source := &readTestObjectStorage{open: func(ctx context.Context, key string, min, max *int64, expected *ObjectIdentity) (io.ReadCloser, error) {
			require.Equal(t, true, ctx.Value(httpTraceKey{}))
			require.Equal(t, "key", key)
			require.Nil(t, expected)
			return newRetryableReader(func(offset int64) (io.ReadCloser, error) {
				i := opens
				opens++
				require.Equal(t, int64(0), offset)
				if i == 0 {
					return &readCloser{r: readerFunc(func([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }), closeFunc: func() error { closes[0]++; return nil }}, nil
				}
				return &readCloser{r: strings.NewReader("abc"), closeFunc: func() error { closes[1]++; return closeErr }}, nil
			}, 0, func(err error) bool { return errors.Is(err, io.ErrUnexpectedEOF) })
		}}
		fs := &S3FS{name: "test", server: newObjectStorageServer(source, minRequestRoom), rawStorage: source, streams: source, ioMerger: NewIOMerger()}
		var reader io.ReadCloser
		vector := IOVector{FilePath: "test:key", Policy: SkipAllCache | SkipFullFilePreloads, Entries: []IOEntry{{Size: 3, ReadCloserForRead: &reader}}}
		t.Cleanup(vector.Release)
		require.NoError(t, fs.Read(t.Context(), &vector))
		require.NotNil(t, reader)
		t.Cleanup(func() { _ = reader.Close() })
		data, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.Equal(t, "abc", string(data))
		require.Equal(t, 2, opens)
		require.Zero(t, heldRoom(fs.server))
		require.ErrorIs(t, reader.Close(), closeErr)
		require.ErrorIs(t, reader.Close(), closeErr)
		require.Equal(t, [2]int{1, 1}, closes)
	})
	t.Run("conditional-lease", func(t *testing.T) {
		var closes int
		closeErr := error(ErrObjectChanged)
		source := &readTestObjectStorage{open: func(ctx context.Context, key string, min, max *int64, expected *ObjectIdentity) (io.ReadCloser, error) {
			require.Equal(t, true, ctx.Value(httpTraceKey{}))
			require.Equal(t, "key", key)
			require.Equal(t, int64(1), *min)
			require.Equal(t, int64(4), *max)
			require.Equal(t, &ObjectIdentity{ETag: "version1", Size: 8}, expected)
			return &readCloser{r: strings.NewReader("abc"), closeFunc: func() error { closes++; return closeErr }}, nil
		}}
		fs := &S3FS{name: "test", server: newObjectStorageServer(source, minRequestRoom), rawStorage: source, streams: source}
		reader := NewLeasedRangeReader(fs).(ConditionalLeasedRangeReader)
		identity, err := reader.StatIdentity(t.Context(), "test:key")
		require.NoError(t, err)
		admission := new(testRangeAdmission)
		lease, err := reader.ReadRangeLeaseWithIdentity(t.Context(), "test:key", 1, 3, identity, admission)
		require.Nil(t, lease)
		require.ErrorIs(t, err, ErrObjectChanged)
		require.Zero(t, admission.committed.Load())
		require.Equal(t, int64(3), admission.aborted.Load())
		require.Zero(t, heldRoom(fs.server))
		require.Equal(t, 1, closes)
		closeErr = nil
		lease, err = reader.ReadRangeLeaseWithIdentity(t.Context(), "test:key", 1, 3, identity, admission)
		require.NoError(t, err)
		t.Cleanup(lease.Release)
		require.Equal(t, "abc", string(lease.Bytes()))
		require.Equal(t, int64(3), admission.committed.Load())
		require.Equal(t, 2, closes)
		lease.Release()
		require.Equal(t, int64(3), admission.released.Load())
		require.Zero(t, heldRoom(fs.server))
	})
}

// A download continuing after its reader returned keeps the reader's deadline and ends
// when the disk cache closes.
func TestS3FSReadFullObjectToDiskCacheStreamingBackgroundEndsOnClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	deadline, _ := ctx.Deadline()
	pr, pw := io.Pipe()
	go func() { _, _ = pw.Write([]byte("hello")) }()
	fillDeadline := make(chan time.Time, 1)
	fillDone := make(chan struct{})
	cache, vector, done := streamFill(t, ctx, func(fillCtx context.Context, _ *int64, _ *int64) (io.ReadCloser, error) {
		d, _ := fillCtx.Deadline()
		fillDeadline <- d
		go func() {
			<-fillCtx.Done()
			close(fillDone)
			_ = pw.CloseWithError(fillCtx.Err())
		}()
		return pr, nil
	})

	require.NoError(t, waitResult(t, done))
	require.Equal(t, []byte("ell"), vector.Entries[0].Data)
	require.Equal(t, deadline, <-fillDeadline)
	cache.Close(ctx)
	select {
	case <-fillDone:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("the download outlived the disk cache")
	}
}

func TestS3FSOrdinarySparseRangeRead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		offsets []int64
		reads   int
	}{
		{"sparse", []int64{0, 16 << 20}, 2},
		{"adjacent", []int64{0, 4096}, 1},
		{"exact span threshold", []int64{0, minExpensiveRangeReadSpan - 4096}, 1},
		{"above span threshold", []int64{0, minExpensiveRangeReadSpan - 4095}, 2},
		{"out of order", []int64{16 << 20, 0}, 1},
		{"four sparse", []int64{0, 16 << 20, 32 << 20, 48 << 20}, 4},
		{"five sparse", []int64{0, 16 << 20, 32 << 20, 48 << 20, 64 << 20}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			storage := &generatedRangeObjectStorage{}
			fs.server.raw = storage
			vector := &IOVector{FilePath: "foo", Policy: SkipAllCache}
			for _, offset := range tc.offsets {
				vector.Entries = append(vector.Entries, IOEntry{Offset: offset, Size: 4096})
			}
			t.Cleanup(vector.Release)
			require.NoError(t, fs.Read(ctx, vector))
			reads := storage.readRanges()
			require.Len(t, reads, tc.reads)
			if tc.reads > 1 {
				for i, read := range reads {
					require.Equal(t, tc.offsets[i], *read.min)
					require.Equal(t, tc.offsets[i]+4096, *read.max)
				}
			}
			for _, entry := range vector.Entries {
				require.Equal(t, make([]byte, 4096), entry.Data)
			}
		})
	}
}

func TestS3FSSplitExpensiveRanges(t *testing.T) {
	// Five extents: four Sysbench columns and the hidden primary key.
	// A block only needs its own extents, not the other blocks between them.
	for _, tc := range []struct {
		name   string
		stride int64
		size   int64
		reads  int
	}{
		{"wide sparse block", 4 << 20, 4096, 5},
		{"too little span per request", 2 << 20, 4096, 1},
		{"low amplification", 3 << 20, 1 << 20, 1},
		{"contiguous", 4096, 4096, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "merge", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
			require.NoError(t, err)
			defer fs.Close(ctx)
			storage := &generatedRangeObjectStorage{}
			fs.server.raw = storage
			v := &IOVector{FilePath: "block", Policy: SkipAllCache | SplitExpensiveRanges}
			for i := range 5 {
				v.Entries = append(v.Entries, IOEntry{Offset: int64(i) * tc.stride, Size: tc.size})
			}
			defer v.Release()
			require.NoError(t, fs.Read(ctx, v))
			reads := storage.readRanges()
			require.Len(t, reads, tc.reads)
			for i, r := range reads {
				require.Equal(t, v.Entries[i].Offset, *r.min)
				end := *r.min + tc.size
				if tc.reads == 1 {
					end = 4*tc.stride + tc.size
				}
				require.Equal(t, end, *r.max)
			}
			for _, e := range v.Entries {
				require.Len(t, e.Data, int(tc.size))
			}
		})
	}
}

// Five column ranges from #36949, with the observed GET durations rounded
// to milliseconds. The synctest clock checks scheduling, not real S3 speed.
var mergeReadTrace = [...]struct {
	offset, size int64
	ms           time.Duration
}{
	{1218696, 32936, 45},
	{3448466, 32936, 36},
	{41617130, 991539, 376},
	{91739571, 514760, 51},
	{108938279, 32836, 40},
}

type mergeRangeStorage struct {
	dummyObjectStorage
	active, peak, gets atomic.Int32
	failAt             int
}

func (m *mergeRangeStorage) Read(ctx context.Context, _ string, start, end *int64) (io.ReadCloser, error) {
	m.gets.Add(1)
	n := m.active.Add(1)
	defer m.active.Add(-1)
	for p := m.peak.Load(); p < n && !m.peak.CompareAndSwap(p, n); p = m.peak.Load() {
	}
	for i, r := range mergeReadTrace {
		if *start != r.offset || *end != r.offset+r.size {
			continue
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(r.ms * time.Millisecond):
		}
		if i == m.failAt {
			return nil, rangeStatusError{}
		}
		return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte{byte(i)}, int(r.size)))), nil
	}
	return nil, errors.New("unexpected merge range")
}

func TestS3FSMergeReadAhead(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		serial, busy, deadline bool
		failAt                 int
		wantGets, wantPeak     int32
		wantMS                 time.Duration
	}{
		{name: "uncancellable", serial: true, failAt: -1, wantGets: 5, wantPeak: 1, wantMS: 548},
		{name: "bounded pairs", failAt: -1, wantGets: 5, wantPeak: 2, wantMS: 472},
		{name: "no room", busy: true, failAt: -1, wantGets: 5, wantPeak: 1, wantMS: 548},
		{name: "first 416", failAt: 0, wantGets: 1, wantPeak: 1, wantMS: 45},
		{name: "foreground 416 cancels lookahead", failAt: 1, wantGets: 3, wantPeak: 2, wantMS: 81},
		{name: "lookahead 416", failAt: 2, wantGets: 3, wantPeak: 2, wantMS: 421},
		{name: "deadline", deadline: true, failAt: -1, wantGets: 3, wantPeak: 2, wantMS: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, wait := WithReadWaitTracking(t.Context())
				fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "merge", Endpoint: "disk", Bucket: t.TempDir()}, DisabledCacheConfig, nil, true, false)
				require.NoError(t, err)
				defer fs.Close(ctx)
				backend := &mergeRangeStorage{failAt: tc.failAt}
				fs.server.raw = backend
				if !tc.serial {
					fs.rawStorage = &QCloudSDK{} // cancellation capability; GETs still use backend
				}
				if tc.busy {
					for range cap(mergeReadAhead) {
						select {
						case mergeReadAhead <- struct{}{}:
							defer func() { <-mergeReadAhead }()
						default:
							t.Fatal("unexpected outstanding lookahead")
						}
					}
				}
				slots := len(mergeReadAhead)
				v := &IOVector{FilePath: "block", Policy: SkipAllCache | SplitExpensiveRanges}
				defer v.Release()
				var order []byte
				decoder := CacheDataConstructor{Format: rawCacheFormat,
					Decode: func(ctx context.Context, r io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
						order = append(order, data[0])
						return CacheOriginalData.Decode(ctx, r, data, a)
					},
				}
				for _, r := range mergeReadTrace {
					v.Entries = append(v.Entries, IOEntry{Offset: r.offset, Size: r.size, ToCacheData: decoder})
				}
				if tc.deadline {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, 100*time.Millisecond)
					defer cancel()
				}
				start := time.Now()
				err = fs.Read(ctx, v)
				switch {
				case tc.deadline:
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Equal(t, []byte{0, 1}, order)
				case tc.failAt == -1:
					require.NoError(t, err)
					require.Equal(t, []byte{0, 1, 2, 3, 4}, order)
					for i, e := range v.Entries {
						require.Equal(t, bytes.Repeat([]byte{byte(i)}, int(e.Size)), e.CachedData.Bytes())
					}
				case tc.failAt == 0:
					require.ErrorAs(t, err, new(rangeStatusError))
					require.Empty(t, order)
				default:
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
					require.Equal(t, []byte{0, 1}[:tc.failAt], order)
				}
				require.Equal(t, tc.wantMS*time.Millisecond, time.Since(start))
				require.Equal(t, tc.wantMS*time.Millisecond, wait.Elapsed())
				require.Equal(t, tc.wantPeak, backend.peak.Load())
				require.Equal(t, tc.wantGets, backend.gets.Load())
				require.Zero(t, backend.active.Load())
				require.Equal(t, slots, len(mergeReadAhead))
			})
		})
	}
}

var errTestHDFSSeek = errors.New("test HDFS seek beyond EOF")

// hdfsSeekReader models the bounds check in colinmarc/hdfs FileReader.Seek.
type hdfsSeekReader struct {
	size, offset int64
}

func (r *hdfsSeekReader) Seek(offset int64, whence int) (int64, error) {
	if whence != io.SeekStart || offset < 0 || offset > r.size {
		return r.offset, errTestHDFSSeek
	}
	r.offset = offset
	return offset, nil
}

func (r *hdfsSeekReader) Read(p []byte) (int, error) {
	if r.offset == r.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.size-r.offset))
	clear(p[:n])
	r.offset += int64(n)
	return n, nil
}

type hdfsSeekStorage struct {
	dummyObjectStorage
	size   int64
	ranges [][2]int64
	closes int
}

func (s *hdfsSeekStorage) Read(_ context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	end := int64(-1) // unbounded full-file read
	if max != nil {
		end = *max
	}
	s.ranges = append(s.ranges, [2]int64{*min, end})
	reader, err := readObjectRange(&hdfsSeekReader{size: s.size}, key, min, max)
	if err != nil {
		s.closes++ // HDFS.Read closes its opened file on an error.
		return nil, err
	}
	return &readCloser{r: reader, closeFunc: func() error { s.closes++; return nil }}, nil
}

func TestS3FSColdLockReadHDFSPastEOF(t *testing.T) {
	ctx := WithSmallExtentReads(t.Context())
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
		CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20), DiskCapacity: ptrTo[toml.ByteSize](32 << 20),
			DiskPath: ptrTo(t.TempDir())}, nil, false, false)
	require.NoError(t, err)
	defer fs.Close(ctx)
	storage := &hdfsSeekStorage{size: minExpensiveRangeReadSpan}
	fs.server.raw, fs.rawStorage = storage, &HDFS{}
	v := IOVector{FilePath: "object", Entries: []IOEntry{{Offset: storage.size + 7, Size: 16, ToCacheData: CacheOriginalData}}}
	defer v.Release()
	err = fs.Read(ctx, &v)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
	// The whole-object path reads from the object's start, not the entry's range.
	require.Len(t, storage.ranges, 1)
	require.Zero(t, storage.ranges[0][0])
}

func TestS3FSOrdinarySparseHDFSSeekBounds(t *testing.T) {
	const far = int64(16 << 20)
	for _, tc := range []struct {
		name       string
		hdfs       bool
		size       int64
		offsets    [2]int64
		wantRanges [][2]int64
		wantErr    error
		short      bool
	}{
		{"later beyond EOF", true, 8192, [2]int64{0, far}, [][2]int64{{0, far + 4096}}, nil, true},
		{"first beyond EOF", true, 8192, [2]int64{far, 2 * far}, [][2]int64{{far, 2*far + 4096}}, errTestHDFSSeek, false},
		{"first at EOF", true, 8192, [2]int64{8192, far}, [][2]int64{{8192, far + 4096}}, nil, true},
		{"success", true, far + 4096, [2]int64{0, far}, [][2]int64{{0, far + 4096}}, nil, false},
		{"non-HDFS control", false, 8192, [2]int64{0, far}, [][2]int64{{0, 4096}, {far, far + 4096}}, errTestHDFSSeek, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			storage := &hdfsSeekStorage{size: tc.size}
			fs.server.raw = storage
			if tc.hdfs {
				fs.rawStorage = &HDFS{}
			} else {
				fs.rawStorage = storage
			}
			cache := &publicationVectorCache{}
			vector := &IOVector{FilePath: "foo", Policy: SkipAllCache, Caches: []IOVectorCache{cache}, Entries: []IOEntry{
				{Offset: tc.offsets[0], Size: 4096}, {Offset: tc.offsets[1], Size: 4096},
			}}
			t.Cleanup(vector.Release)
			err = fs.Read(ctx, vector)
			switch {
			case tc.short:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			default:
				require.NoError(t, err)
				for _, entry := range vector.Entries {
					require.Equal(t, make([]byte, 4096), entry.Data)
				}
			}
			require.Equal(t, tc.wantRanges, storage.ranges)
			require.Equal(t, len(tc.wantRanges), storage.closes)
			if err != nil {
				require.Zero(t, cache.updates.Load())
			} else {
				require.EqualValues(t, 1, cache.updates.Load())
			}
		})
	}
	t.Run("partial cache with two misses", func(t *testing.T) {
		ctx := t.Context()
		fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
		require.NoError(t, err)
		t.Cleanup(func() { fs.Close(context.Background()) })
		storage := &hdfsSeekStorage{size: 8192}
		fs.server.raw, fs.rawStorage = storage, &HDFS{}
		hit := &sparseFirstEntryCache{}
		miss := &publicationVectorCache{}
		vector := &IOVector{FilePath: "foo", Policy: SkipAllCache, Caches: []IOVectorCache{hit, miss}, Entries: []IOEntry{
			{Offset: 0, Size: 4096}, {Offset: 4096, Size: 4096}, {Offset: far, Size: 4096},
		}}
		t.Cleanup(vector.Release)
		err = fs.Read(ctx, vector)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
		require.Equal(t, []byte("cached"), vector.Entries[0].Data)
		require.Equal(t, [][2]int64{{4096, far + 4096}}, storage.ranges)
		require.Equal(t, 1, storage.closes)
		require.EqualValues(t, 1, hit.reads.Load())
		require.EqualValues(t, 1, miss.reads.Load())
		require.Zero(t, hit.updates.Load())
		require.Zero(t, miss.updates.Load())
	})
}

type rangeStatusError struct{}

func (rangeStatusError) Error() string       { return "range beyond object" }
func (rangeStatusError) HTTPStatusCode() int { return 416 }

type sparsePatternReader struct{ value byte }

func (r sparsePatternReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = r.value
	}
	return len(p), nil
}

type sparseTrackingStorage struct {
	dummyObjectStorage
	// mu guards the counters, which a read's prefetch object may update after the read.
	mu                  sync.Mutex
	opens, closes       int
	offsets             []int64
	setFileEvents       int
	bytes               int64
	firstErr, secondErr error
	shortSecond         bool
	bodyErrSecond       bool
	cancel              context.CancelFunc
}

func (s *sparseTrackingStorage) Read(ctx context.Context, _ string, min, max *int64) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.opens == 0 {
		s.setFileEvents = countLoggedEvents(ctx, str_disk_cache_setfile_begin)
	}
	s.opens++
	s.offsets = append(s.offsets, *min)
	if s.opens == 1 && s.firstErr != nil {
		return nil, s.firstErr
	}
	if s.opens == 2 && s.secondErr != nil {
		return nil, s.secondErr
	}
	n := *max - *min
	if s.opens == 2 && s.shortSecond {
		n--
	}
	s.bytes += n
	var body io.Reader = io.LimitReader(sparsePatternReader{value: byte(*min/(16<<20) + 1)}, n)
	if s.opens == 2 && s.bodyErrSecond {
		body = readerFunc(func([]byte) (int, error) { return 0, rangeStatusError{} })
	}
	return &readCloser{r: body, closeFunc: func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.closes++
		if s.cancel != nil {
			s.cancel()
			s.cancel = nil
		}
		return nil
	}}, nil
}

// counts returns the opens, closes and opened offsets so far.
func (s *sparseTrackingStorage) counts() (opens, closes int, offsets []int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opens, s.closes, slices.Clone(s.offsets)
}

type sparseReleaseCountingData struct {
	fscache.Data
	releases *int
}

func (d *sparseReleaseCountingData) Release() { *d.releases++; d.Data.Release() }

// A sparse read that fails publishes nothing to the read's caches, the memory cache or the
// disk cache, and releases what it converted.
func TestS3FSSparseReadLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name                string
		firstErr, secondErr error
		short, cancel       bool
		convertErr          bool
		cache               string
		opens, closes       int
	}{
		{name: "first 416", firstErr: rangeStatusError{}, opens: 1},
		{name: "second 416", secondErr: rangeStatusError{}, opens: 2, closes: 1},
		{name: "second 416 memory cache", secondErr: rangeStatusError{}, cache: "memory", opens: 2, closes: 1},
		{name: "second 416 disk cache", secondErr: rangeStatusError{}, cache: "disk", opens: 2, closes: 1},
		{name: "converter 416", convertErr: true, opens: 2, closes: 2},
		{name: "short body", short: true, opens: 2, closes: 2},
		{name: "cancel between opens", cancel: true, opens: 1, closes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			config, policy := CacheConfig{}, Policy(SkipAllCache)
			switch tc.cache {
			case "memory":
				config, policy = CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}, 0
			case "disk":
				config = CacheConfig{DiskCapacity: ptrTo[toml.ByteSize](1 << 20), DiskPath: ptrTo(t.TempDir())}
				policy = SkipFullFilePreloads
			}
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()}, config, nil, tc.cache == "", false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			if fs.diskCache != nil {
				fs.diskCache.prefetchRange = prefetchRangeConfig{}
			}
			storage := &sparseTrackingStorage{firstErr: tc.firstErr, secondErr: tc.secondErr, shortSecond: tc.short}
			if tc.cancel {
				storage.cancel = cancel
			}
			fs.server.raw = storage
			releases := 0
			convert := func(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
				d, err := CacheOriginalData.Decode(ctx, r, data, allocator)
				if err != nil {
					return nil, err
				}
				return &sparseReleaseCountingData{Data: d, releases: &releases}, nil
			}
			second := IOEntry{Offset: 16 << 20, Size: 4096}
			if tc.convertErr {
				second.ToCacheData = CacheDataConstructor{Format: rawCacheFormat, Decode: func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error) {
					return nil, rangeStatusError{}
				}}
			}
			observer := &publicationVectorCache{}
			vector := &IOVector{FilePath: "foo", Policy: policy, Caches: []IOVectorCache{observer}, Entries: []IOEntry{
				{Offset: 0, Size: 4096, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: convert}}, second,
			}}
			err = fs.Read(ctx, vector)
			require.Error(t, err)
			if tc.cancel {
				require.ErrorIs(t, err, context.Canceled)
			} else if tc.firstErr != nil || tc.convertErr {
				status, ok := objectStorageStatusCode(err)
				require.True(t, ok, "%v", err)
				require.Equal(t, 416, status)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
			}
			if tc.cache == "disk" {
				// The fill of the disk cache closes the first body, and the read does
				// not wait for that.
				require.Eventually(t, func() bool {
					_, closes, _ := storage.counts()
					return closes == tc.closes
				}, 10*time.Second, time.Millisecond)
			}
			opens, closes, _ := storage.counts()
			require.Equal(t, tc.opens, opens)
			require.Equal(t, tc.closes, closes)
			require.Zero(t, observer.updates.Load())
			vector.ReleaseReadResultOnError()
			if tc.firstErr == nil {
				require.Equal(t, 1, releases)
			} else {
				require.Zero(t, releases)
			}
			cached := &IOVector{FilePath: "foo", Policy: policy, Entries: []IOEntry{{Offset: 0, Size: 4096, ToCacheData: CacheOriginalData}}}
			t.Cleanup(cached.Release)
			switch tc.cache {
			case "memory":
				require.NoError(t, fs.ReadCache(ctx, cached))
			case "disk":
				require.NoError(t, readCache(ctx, fs.diskCache, cached))
			}
			require.False(t, cached.allDone())
		})
	}
}

type sparseFirstEntryCache struct{ publicationVectorCache }

func (c *sparseFirstEntryCache) Read(_ context.Context, vector *IOVector) error {
	c.reads.Add(1)
	vector.Entries[0].Data = []byte("cached")
	vector.Entries[0].done = true
	return nil
}

func TestS3FSSparsePartialCacheAndStreaming(t *testing.T) {
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	t.Run("two misses in a larger vector", func(t *testing.T) {
		storage := &sparseTrackingStorage{}
		fs.server.raw = storage
		cache := &callbackVectorCache{onRead: func(vector *IOVector) {
			for pos := range vector.Entries[:4] {
				vector.Entries[pos].Data = []byte("cached")
				vector.Entries[pos].done = true
			}
		}}
		// Cached entries include a streaming destination and a descending offset.
		// The decision uses only the two buffered misses.
		var cachedOutput bytes.Buffer
		vector := &IOVector{FilePath: "foo", Policy: SkipAllCache, Caches: []IOVectorCache{cache}, Entries: []IOEntry{
			{Offset: 64 << 20, Size: 4096},
			{Offset: 0, Size: 4096, WriterForRead: &cachedOutput},
			{Offset: 4096, Size: 4096},
			{Offset: 8192, Size: 4096},
			{Offset: 16 << 20, Size: 4096},
			{Offset: 32 << 20, Size: 4096},
		}}
		t.Cleanup(vector.Release)
		require.NoError(t, fs.Read(ctx, vector))
		for _, entry := range vector.Entries[:4] {
			require.Equal(t, []byte("cached"), entry.Data)
		}
		require.Equal(t, bytes.Repeat([]byte{2}, 4096), vector.Entries[4].Data)
		require.Equal(t, bytes.Repeat([]byte{3}, 4096), vector.Entries[5].Data)
		require.Equal(t, 2, storage.opens)
		require.Equal(t, 2, storage.closes)
		require.Equal(t, int64(8192), storage.bytes)
	})
	t.Run("one remaining miss", func(t *testing.T) {
		storage := &sparseTrackingStorage{}
		fs.server.raw = storage
		vector := &IOVector{FilePath: "foo", Policy: SkipAllCache, Caches: []IOVectorCache{&sparseFirstEntryCache{}}, Entries: []IOEntry{
			{Offset: 0, Size: 4096}, {Offset: 16 << 20, Size: 4096},
		}}
		t.Cleanup(vector.Release)
		require.NoError(t, fs.Read(ctx, vector))
		require.Equal(t, 1, storage.opens)
		require.Equal(t, bytes.Repeat([]byte{2}, 4096), vector.Entries[1].Data)
		require.Equal(t, int64(4096), storage.bytes)
	})
	t.Run("success updates original vector", func(t *testing.T) {
		storage := &sparseTrackingStorage{}
		fs.server.raw = storage
		cache := &publicationVectorCache{}
		buf := make([]byte, 4096)
		vector := &IOVector{FilePath: "foo", Policy: SkipAllCache, Caches: []IOVectorCache{cache}, Entries: []IOEntry{
			{Offset: 0, Size: 4096, Data: buf}, {Offset: 16 << 20, Size: 4096},
		}}
		t.Cleanup(vector.Release)
		require.NoError(t, fs.Read(ctx, vector))
		require.Same(t, vector, cache.last)
		require.Equal(t, int64(1), cache.updates.Load())
		require.Same(t, &buf[0], &vector.Entries[0].Data[0])
	})
	t.Run("mixed read closer", func(t *testing.T) {
		storage, streams := &sparseTrackingStorage{}, &sparseTrackingStorage{}
		fs.server.raw, fs.streams = storage, streams
		var reader io.ReadCloser
		vector := &IOVector{FilePath: "foo", Policy: SkipAllCache, Entries: []IOEntry{
			{Offset: 0, Size: 4096}, {Offset: 16 << 20, Size: 4096, ReadCloserForRead: &reader},
		}}
		t.Cleanup(vector.Release)
		require.NoError(t, fs.Read(ctx, vector))
		require.Equal(t, 1, storage.opens)
		require.Equal(t, 1, streams.opens)
		data, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.NoError(t, reader.Close())
		require.Len(t, data, 4096)
		require.Equal(t, 1, storage.closes)
		require.Equal(t, 1, streams.closes)
	})
	t.Run("mixed writer", func(t *testing.T) {
		storage, streams := &sparseTrackingStorage{}, &sparseTrackingStorage{}
		fs.server.raw, fs.streams = storage, streams
		var output bytes.Buffer
		vector := &IOVector{FilePath: "foo", Policy: SkipAllCache, Entries: []IOEntry{
			{Offset: 0, Size: 4096}, {Offset: 16 << 20, Size: 4096, WriterForRead: &output},
		}}
		t.Cleanup(vector.Release)
		require.NoError(t, fs.Read(ctx, vector))
		require.Equal(t, 1, storage.opens)
		require.Equal(t, 1, storage.closes)
		require.Equal(t, 1, streams.opens)
		require.Equal(t, 1, streams.closes)
		require.Equal(t, 4096, output.Len())
	})
}

type sparseFailingReadCache struct{ publicationVectorCache }

func (*sparseFailingReadCache) Read(context.Context, *IOVector) error {
	return errors.New("cache read failed")
}

func TestS3FSFailedCacheReadDoesNotUpdateEarlierCache(t *testing.T) {
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	first := &publicationVectorCache{}
	vector := &IOVector{FilePath: "foo", Policy: SkipAllCache, Caches: []IOVectorCache{first, &sparseFailingReadCache{}}, Entries: []IOEntry{{Offset: 0, Size: 4096}}}
	require.ErrorContains(t, fs.Read(ctx, vector), "cache read failed")
	require.Zero(t, first.updates.Load())
}

// A cache update that fails, panics or exits its goroutine leaves the other caches'
// updates and the read's bytes, and the read's merge is held until the updates end.
func TestS3FSCacheUpdateErrorDoesNotAffectReadOrOtherUpdates(t *testing.T) {
	for _, cause := range []string{"error", "panic", "goexit"} {
		t.Run(cause, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()},
				CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			fs.server.raw = &generatedRangeObjectStorage{}
			calls := make(chan string, 6)
			var key IOMergeKey
			mk := func(name string) *callbackVectorCache {
				c := &callbackVectorCache{onUpdate: func() {
					if !fs.ioMerger.IsMerging(key) {
						calls <- "merge-already-released"
					}
					calls <- name
					if name == "failing" && cause == "panic" {
						panic("cache update panic")
					} else if name == "failing" && cause == "goexit" {
						runtime.Goexit()
					}
				}}
				if name == "failing" && cause == "error" {
					c.updateErr = errors.New("cache update failed")
				}
				return c
			}
			vector := &IOVector{FilePath: "foo", Policy: SkipFullFilePreloads, Caches: []IOVectorCache{mk("A"), mk("B"), mk("failing")}, Entries: []IOEntry{
				{Offset: 0, Size: 4096, ToCacheData: CacheOriginalData},
			}}
			key = fs.readMergeKey(vector)
			recovered := make(chan any, 1)
			returned := make(chan error, 1)
			go func() {
				defer func() { recovered <- recover() }()
				returned <- fs.Read(ctx, vector)
			}()
			t.Cleanup(vector.Release)
			select {
			case got := <-recovered:
				if cause == "panic" {
					require.Equal(t, "cache update panic", got)
				} else {
					require.Nil(t, got)
				}
			case <-ctx.Done():
				t.Fatal("read did not end")
			}
			if cause == "error" {
				require.NoError(t, <-returned)
				require.Equal(t, make([]byte, 4096), vector.Entries[0].Data)
				cached := &IOVector{FilePath: "foo", Entries: []IOEntry{{Offset: 0, Size: 4096, ToCacheData: CacheOriginalData}}}
				t.Cleanup(cached.Release)
				require.NoError(t, fs.ReadCache(ctx, cached))
				require.True(t, cached.allDone())
			} else {
				require.Empty(t, returned, "Read returned normally")
			}
			close(calls)
			var got []string
			for call := range calls {
				got = append(got, call)
			}
			require.ElementsMatch(t, []string{"A", "B", "failing"}, got)
			require.False(t, fs.ioMerger.IsMerging(key))
		})
	}
}

func TestS3FSFullCacheHitUpdatesOnlyEarlierMisses(t *testing.T) {
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	first := &publicationVectorCache{}
	hit := &sparseFirstEntryCache{}
	last := &publicationVectorCache{}
	vector := &IOVector{FilePath: "foo", Caches: []IOVectorCache{first, hit, last}, Entries: []IOEntry{{Offset: 0, Size: 6}}}
	t.Cleanup(vector.Release)
	require.NoError(t, fs.Read(ctx, vector))
	require.Equal(t, []byte("cached"), vector.Entries[0].Data)
	require.Equal(t, int64(1), first.updates.Load())
	require.Zero(t, hit.updates.Load())
	require.Zero(t, last.reads.Load())
	require.Zero(t, last.updates.Load())
}

// callbackVectorCache exposes cache read and update boundaries to lifecycle tests.
type callbackVectorCache struct {
	publicationVectorCache
	onRead    func(*IOVector)
	onUpdate  func()
	updateErr error
}

func (c *callbackVectorCache) Read(_ context.Context, v *IOVector) error {
	if c.onRead != nil {
		c.onRead(v)
	}
	return nil
}

func (c *callbackVectorCache) Update(_ context.Context, _ *IOVector, _ bool) error {
	if c.onUpdate != nil {
		c.onUpdate()
	}
	return c.updateErr
}

func TestS3FSCacheReadUnwindDoesNotPublish(t *testing.T) {
	for _, cause := range []string{"panic", "goexit"} {
		t.Run(cause, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "unwind", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			first := &publicationVectorCache{}
			entered := make(chan struct{})
			second := &callbackVectorCache{onRead: func(v *IOVector) {
				close(entered)
				v.Entries[0].Data = []byte("partial")
				v.Entries[0].done = true
				if cause == "panic" {
					panic("cache read panic")
				}
				runtime.Goexit()
			}}
			vector := &IOVector{FilePath: "foo", Caches: []IOVectorCache{first, second}, Entries: []IOEntry{{Size: 7}, {Offset: 7, Size: 1}}}
			result := make(chan any, 1)
			finished := make(chan struct{})
			returned := make(chan error, 1)
			go func() {
				defer close(finished)
				defer func() { result <- recover() }()
				returned <- fs.Read(ctx, vector)
			}()
			t.Cleanup(func() { cancel(); <-finished; vector.Release() })
			select {
			case got := <-result:
				if cause == "panic" {
					require.Equal(t, "cache read panic", got)
				} else {
					require.Nil(t, got)
				}
			case <-ctx.Done():
				t.Fatal("read did not unwind")
			}
			<-finished
			select {
			case <-entered:
			default:
				t.Fatal("target cache callback was not reached")
			}
			select {
			case err := <-returned:
				t.Fatalf("Read returned normally: %v", err)
			default:
			}
			require.Zero(t, first.updates.Load())
		})
	}
}

// Exercise the disk-cache fallback when the fill a read joined stops.
func TestS3FSSparseDiskFallbackErrors(t *testing.T) {
	for _, mode := range []string{"fill stopped"} {
		for _, tc := range []struct {
			name                    string
			first, second           int64
			firstErr, secondErr     error
			short, cancel, hit      bool
			stream, writer, convert bool
			sameOffset, bodyError   bool
			unexpected, ok          bool
			opens, closes           int
			offsets                 []int64
		}{
			{name: "first 416", first: 9 << 20, second: 25 << 20, firstErr: rangeStatusError{}, opens: 1},
			{name: "later 416", first: 9 << 20, second: 25 << 20, secondErr: rangeStatusError{}, unexpected: true, opens: 2, closes: 1},
			// The entries are read by offset: the lower one is read first.
			{name: "lower 416", first: 25 << 20, second: 9 << 20, firstErr: rangeStatusError{}, opens: 1, offsets: []int64{9 << 20}},
			{name: "cached first 416", first: 9 << 20, second: 25 << 20, firstErr: rangeStatusError{}, hit: true, opens: 1},
			{name: "cached later 416", first: 9 << 20, second: 25 << 20, secondErr: rangeStatusError{}, hit: true, unexpected: true, opens: 2, closes: 1},
			{name: "same offset 416", first: 9 << 20, second: 9 << 20, secondErr: rangeStatusError{}, sameOffset: true, opens: 2, closes: 1},
			// A source that ends short leaves the read to read the range itself.
			{name: "short", first: 9 << 20, second: 25 << 20, short: true, ok: true, opens: 3, closes: 3, offsets: []int64{9 << 20, 25 << 20, 25 << 20}},
			{name: "body 416", first: 9 << 20, second: 25 << 20, bodyError: true, unexpected: true, opens: 2, closes: 2},
			{name: "cancel", first: 9 << 20, second: 25 << 20, cancel: true, opens: 1, closes: 1},
			{name: "converter 416", first: 9 << 20, second: 25 << 20, convert: true, opens: 2, closes: 2},
			// The entry that does not stream is read before the streamed one, which gets the
			// 416: below the offset that entry proved readable, it is not a short object.
			{name: "stream first", first: 9 << 20, second: 25 << 20, stream: true, secondErr: rangeStatusError{}, opens: 2, closes: 1, offsets: []int64{25 << 20, 9 << 20}},
			{name: "writer first", first: 9 << 20, second: 25 << 20, writer: true, secondErr: rangeStatusError{}, opens: 2, closes: 1, offsets: []int64{25 << 20, 9 << 20}},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(WithEventLogger(t.Context()))
				defer cancel()
				// The download ends with no bytes once the read joined it.
				disk, pw, _ := downloading(t)
				download := disk.download(disk.objectKey("obj"))
				go func() {
					for ctx.Err() == nil {
						download.mu.Lock()
						joined := len(download.waiters) > 0
						download.mu.Unlock()
						if joined {
							_ = pw.Close()
							return
						}
						time.Sleep(time.Millisecond)
					}
				}()
				fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "sparse", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{}, nil, true, false)
				require.NoError(t, err)
				disk.prefetchRange, disk.memoryPrefetchMax = prefetchRangeConfig{}, 0
				fs.diskCache = disk
				t.Cleanup(func() { fs.diskCache = nil; fs.Close(context.Background()) })
				storage := &sparseTrackingStorage{firstErr: tc.firstErr, secondErr: tc.secondErr, shortSecond: tc.short, bodyErrSecond: tc.bodyError}
				if tc.cancel {
					storage.cancel = cancel
				}
				fs.server.raw, fs.streams = storage, storage
				cache := &publicationVectorCache{}
				hitCache := &sparseFirstEntryCache{}
				first := IOEntry{Offset: tc.first, Size: 4096}
				releases := 0
				if !tc.stream && !tc.writer {
					first.ToCacheData = CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						d, err := CacheOriginalData.Decode(ctx, r, data, allocator)
						if err != nil {
							return nil, err
						}
						return &sparseReleaseCountingData{Data: d, releases: &releases}, nil
					}}
				}
				var stream io.ReadCloser
				t.Cleanup(func() {
					if stream != nil {
						_ = stream.Close()
					}
				})
				if tc.stream {
					first.ReadCloserForRead = &stream
				}
				var output bytes.Buffer
				if tc.writer {
					first.WriterForRead = &output
				}
				second := IOEntry{Offset: tc.second, Size: 4096}
				if tc.convert {
					second.ToCacheData = CacheDataConstructor{Format: rawCacheFormat, Decode: func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error) {
						return nil, rangeStatusError{}
					}}
				}
				vector := &IOVector{FilePath: "obj", Caches: []IOVectorCache{cache}, Entries: []IOEntry{first, second}}
				if tc.hit {
					vector.Caches = []IOVectorCache{hitCache, cache}
					vector.Entries = append([]IOEntry{{Offset: 0, Size: 4096}}, vector.Entries...)
				}
				if tc.sameOffset {
					vector.Entries = append(vector.Entries, IOEntry{Offset: 25 << 20, Size: 4096})
				}
				t.Cleanup(vector.ReleaseReadResultOnError)
				before := registeredPrefetchObjects(disk)
				err = fs.Read(ctx, vector)
				if stream != nil {
					closeErr := stream.Close()
					stream = nil
					require.NoError(t, closeErr)
				}
				// A read past disk-prefetch-memory-max reads its ranges through prefetch
				// objects of its own, which end after the read returns.
				wantOpens, wantCloses := tc.opens, tc.closes
				if tc.cancel {
					// The first range's object closes its reader, canceling the read, before
					// or after the second range is opened; once the prefetch objects the read
					// started end, every opened reader is closed.
					require.Eventually(t, func() bool {
						opens, closes, _ := storage.counts()
						return opens >= 1 && opens == closes && registeredPrefetchObjects(disk).subsetOf(before)
					}, 10*time.Second, time.Millisecond)
					wantOpens, _, _ = storage.counts()
					wantCloses = wantOpens
					if err == nil {
						require.Equal(t, 2, wantOpens, "a read that got all its ranges opened both")
					}
				}
				require.Eventually(t, func() bool {
					opens, closes, _ := storage.counts()
					return opens == wantOpens && closes == wantCloses
				}, 10*time.Second, time.Millisecond)
				opens, closes, offsets := storage.counts()
				unexpected := tc.unexpected
				if tc.sameOffset && moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF) {
					// The second entry shared the first's prefetch object, so the next read
					// of storage is the 416 past it.
					unexpected, tc.offsets = true, []int64{9 << 20, 25 << 20}
				}
				switch {
				case tc.ok:
					require.NoError(t, err)
				case tc.cancel:
					if err != nil {
						require.ErrorIs(t, err, context.Canceled)
					}
				case unexpected:
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "%v", err)
				default:
					status, ok := objectStorageStatusCode(err)
					require.True(t, ok, "%v", err)
					require.Equal(t, 416, status)
				}
				require.True(t, vector.fillStopped)
				require.Equal(t, wantOpens, opens)
				require.Equal(t, wantCloses, closes)
				wantOffsets := []int64{tc.first}
				if wantOpens == 2 {
					wantOffsets = append(wantOffsets, tc.second)
				}
				if tc.offsets != nil {
					wantOffsets = tc.offsets
				}
				require.Equal(t, wantOffsets, offsets)
				if err == nil {
					// A read that got all its ranges updates its caller's cache.
					require.EqualValues(t, 1, cache.updates.Load())
				} else {
					require.Zero(t, cache.updates.Load())
				}
				require.Zero(t, hitCache.updates.Load())
				vector.ReleaseReadResultOnError()
				if tc.firstErr == nil && !tc.stream && !tc.writer {
					require.Equal(t, 1, releases)
				} else {
					require.Zero(t, releases)
				}
			})
		}
	}
}

// prefetchObjectSet is a set of prefetch objects, registered or waiting.
type prefetchObjectSet map[any]struct{}

// registeredPrefetchObjects returns the prefetch objects d holds, registered or waiting for
// their resources.
func registeredPrefetchObjects(d *DiskCache) prefetchObjectSet {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	set := prefetchObjectSet{}
	for _, objects := range f.m {
		for _, o := range objects {
			set[o] = struct{}{}
		}
	}
	return set
}

func (s prefetchObjectSet) subsetOf(t prefetchObjectSet) bool {
	for o := range s {
		if _, ok := t[o]; !ok {
			return false
		}
	}
	return true
}

// newConnCountingServer returns an object storage stub that answers every HEAD with a
// 3-byte object, and the count of its open connections.
func newConnCountingServer(t *testing.T) (*httptest.Server, *atomic.Int64) {
	var open atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "3")
		w.Header().Set("ETag", `"etag"`)
		w.Header().Set("Last-Modified", "Wed, 02 Sep 2026 03:04:05 GMT")
		w.WriteHeader(http.StatusOK)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed, http.StateHijacked:
			open.Add(-1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	return server, &open
}

func newStubS3FS(t *testing.T, endpoint string, minio bool) *S3FS {
	fs, err := NewS3FS(context.Background(), ObjectStorageArguments{
		Name:               "s3",
		Endpoint:           endpoint,
		Region:             "us-east-1",
		Bucket:             "bucket",
		KeyID:              "id",
		KeySecret:          "secret",
		IsMinio:            minio,
		NoBucketValidation: true,
	}, DisabledCacheConfig, nil, true, true)
	require.NoError(t, err)
	return fs
}

// A closed S3FS leaves no idle connection open, well before the idle timeout; a second
// Close does nothing. Control: an S3FS left open keeps its idle connection.
func TestS3FSCloseReleasesIdleConnections(t *testing.T) {
	for _, minio := range []bool{false, true} {
		name := "aws"
		if minio {
			name = "minio"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			server, open := newConnCountingServer(t)

			control := newStubS3FS(t, server.URL, minio)
			defer control.Close(ctx)
			_, err := control.StatFile(ctx, "control")
			require.NoError(t, err)
			require.Eventually(t, func() bool { return open.Load() == 1 }, time.Second, time.Millisecond)

			fs := newStubS3FS(t, server.URL, minio)
			_, err = fs.StatFile(ctx, "object")
			require.NoError(t, err)
			require.Eventually(t, func() bool { return open.Load() == 2 }, time.Second, time.Millisecond)

			fs.Close(ctx)
			require.Eventually(t, func() bool { return open.Load() == 1 }, time.Second, time.Millisecond,
				"the closed file service leaves an idle connection open")
			fs.Close(ctx)

			time.Sleep(100 * time.Millisecond)
			require.Equal(t, int64(1), open.Load(), "control: the open file service keeps its idle connection")
		})
	}
}

type closeCountingETLFS struct {
	ETLFileService
	name   string
	closed atomic.Int64
}

func (c *closeCountingETLFS) Name() string { return c.name }

func (c *closeCountingETLFS) Close(context.Context) { c.closed.Add(1) }

// CloseOwnedETL closes a file service GetForETL created for a local path or a path with
// service arguments, and leaves the named service GetForETL returns open.

// openProbeStreams opens n streams of size bytes each of the object, from offset 0 on, and
// returns them open.
func openProbeStreams(t *testing.T, fs *S3FS, n int, size int64) []io.ReadCloser {
	streams := make([]io.ReadCloser, n)
	for i := range streams {
		var rc io.ReadCloser
		vec := &IOVector{FilePath: "object", Policy: SkipAllCache,
			Entries: []IOEntry{{Offset: int64(i) * size, Size: size, ReadCloserForRead: &rc}}}
		require.NoError(t, fs.Read(context.Background(), vec))
		require.NotNil(t, rc)
		streams[i] = rc
	}
	return streams
}

func TestExactReadSkipsGapBeforeTail(t *testing.T) {
	for _, tc := range []struct {
		name     string
		policy   Policy
		tailSize int64
	}{
		{name: "known_size", policy: ExactColumnsRead | SkipAllCache, tailSize: 16},
		{name: "read_to_end", policy: ExactColumnsRead | SkipAllCache, tailSize: -1},
		{name: "exact_columns_read_cached", policy: ExactColumnsRead, tailSize: 16},
		{name: "exact_read_cached", policy: ExactRead, tailSize: 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, storage, data := newPrefetchRangeFS(t, 0, 1024)
			vector := &IOVector{
				FilePath: "object",
				Policy:   tc.policy | SkipMemoryCache,
				Entries:  []IOEntry{{Offset: 0, Size: 16}, {Offset: 1008, Size: tc.tailSize}},
			}
			defer vector.Release()
			require.NoError(t, fs.Read(context.Background(), vector))
			require.Equal(t, data[:16], vector.Entries[0].Data)
			require.Equal(t, data[1008:], vector.Entries[1].Data)
			storage.mu.Lock()
			defer storage.mu.Unlock()
			require.Equal(t, []int64{0, 1008}, storage.starts, "exact reads should open each entry without reading the intervening bytes")
		})
	}
}

type idlePartStorage struct {
	ObjectStorage
	opened   atomic.Bool
	canceled chan struct{}
	proceed  chan struct{}
}

func (s *idlePartStorage) Read(ctx context.Context, path string, min, max *int64) (io.ReadCloser, error) {
	if min != nil && *min == 0 && s.opened.CompareAndSwap(false, true) {
		return io.NopCloser(&slowCancelReader{ctx: ctx, canceled: s.canceled, proceed: s.proceed}), nil
	}
	return s.ObjectStorage.Read(ctx, path, min, max)
}

func TestJoinedWholeReadFallsBackAfterPartIdleTimeout(t *testing.T) {
	shortIdle(t, 50*time.Millisecond)
	for _, tc := range []struct {
		name   string
		parts  int
		ranged bool
	}{
		{name: "single_stream", parts: 1},
		{name: "split_download", parts: 2},
		{name: "memory_range_flight", parts: 1, ranged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _, data := newObjectSplitFS(t, objectSplitConfig{parts: tc.parts, min: 1}, 256<<10)
			<-fs.diskCache.load.done
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			storage := &idlePartStorage{
				ObjectStorage: fs.server.raw,
				canceled:      make(chan struct{}),
				proceed:       make(chan struct{}),
			}
			fs.server.raw = storage
			unblock := sync.OnceFunc(func() { close(storage.proceed) })
			prefetchDone := make(chan struct{})
			go func() {
				defer close(prefetchDone)
				if tc.ranged {
					_ = fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: 4096, Ranges: []PrefetchRange{{Size: 4096}}})
				} else {
					_ = fs.PrefetchFile(ctx, "object")
				}
			}()
			defer func() { cancel(); unblock(); <-prefetchDone }()
			select {
			case <-storage.canceled:
			case <-ctx.Done():
				t.Fatal("prefetch part did not hit its idle timeout")
			}
			key := fs.diskCache.objectKey("object")
			joinable := func() *objectDownload {
				if !tc.ranged {
					return fs.diskCache.download(key)
				}
				f := &fs.diskCache.prefetchObjects
				f.mu.Lock()
				defer f.mu.Unlock()
				for _, p := range f.m[key] {
					if o := p.joinableDownload(); o != nil && o.memory {
						return o
					}
				}
				return nil
			}
			vector := &IOVector{FilePath: "object", Policy: ExactColumnsRead | SkipMemoryCache, Entries: []IOEntry{{Offset: 0, Size: 16}}}
			readDone := make(chan struct{})
			var readErr error
			go func() {
				defer close(readDone)
				readErr = fs.Read(ctx, vector)
			}()
			defer func() { cancel(); unblock(); <-readDone; vector.Release() }()
			require.Eventually(t, func() bool {
				download := joinable()
				if download == nil {
					return false
				}
				download.idle.mu.Lock()
				defer download.idle.mu.Unlock()
				return download.idle.waiting > 0
			}, time.Second, time.Millisecond, "foreground read should join before the stalled part returns")
			unblock()
			select {
			case <-readDone:
				require.NoError(t, readErr, "a late joiner should fall back to its exact bytes after a prefetch idle timeout")
				require.Equal(t, data[:16], vector.Entries[0].Data)
			case <-ctx.Done():
				t.Fatal("joined read failed to return")
			}
		})
	}
}

func TestJoinedColumnReadReleasesBufferOnDecoderPanic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		panics bool
	}{
		{name: "decoder_returns_error"},
		{name: "decoder_panics", panics: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _, _ := newPrefetchRangeFS(t, 0, 4096)
			<-fs.diskCache.load.done
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			publishing := make(chan struct{})
			resume := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			defer unblock()
			fs.diskCache.hooks.beforeFilePublication = func() {
				close(publishing)
				<-resume
			}
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{
				FilePath: "object", Size: 128, Ranges: []PrefetchRange{{Size: 128}},
			}))
			select {
			case <-publishing:
			case <-ctx.Done():
				t.Fatal("prefetch did not reach publication")
			}
			decoderError := errors.New("decoder rejected input")
			vector := &IOVector{
				FilePath: "object",
				Policy:   ColumnPrefetch | SkipFullFilePreloads | SkipMemoryCache,
				Entries: []IOEntry{{Offset: 8, Size: 8, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error) {
					if tc.panics {
						panic(decoderError)
					}
					return nil, decoderError
				}}}},
			}
			defer vector.Release()
			if tc.panics {
				require.PanicsWithValue(t, decoderError, func() { _ = fs.Read(ctx, vector) })
			} else {
				require.ErrorIs(t, fs.Read(ctx, vector), decoderError)
			}
			unblock()
			waitFillsIdle(t, fs.diskCache)
			fs.diskCache.prefetchObjects.reads.Wait()
			flights := &fs.diskCache.prefetchObjects
			flights.mu.Lock()
			charged := heldMemory(fs.diskCache)
			flights.mu.Unlock()
			require.Zero(t, charged, "a finished prefetch must return its buffer charge after the reading decoder exits")
		})
	}
}

func TestReadStartedSplitHonorsConfiguredPartCount(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset int64
	}{
		{name: "read_starts_at_object_start"},
		{name: "read_starts_at_interior_block", offset: 64 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, storage, data := newPrefetchRangeFS(t, 0, 256<<10)
			<-fs.diskCache.load.done
			fs.diskCache.objectSplit = (&CacheConfig{
				DiskPrefetchObjectSplit:    ptrTo(4),
				DiskPrefetchObjectSplitMin: ptrTo[toml.ByteSize](0),
			}).diskObjectSplit()
			fs.diskCache.prefetched.store(fs.diskCache.objectKey("object"), int64(len(data)))
			vector := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: tc.offset, Size: 16}}}
			defer vector.Release()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, fs.Read(ctx, vector))
			flushPublishers(fs)
			require.Equal(t, data[tc.offset:tc.offset+16], vector.Entries[0].Data)
			require.EqualValues(t, 4, storage.reads.Load(), "the known-size object fits four aligned parts, including a boundary at the read's first needed block")
		})
	}
}

func TestFileRangeReadUsesCachePublishedWhileAdmitted(t *testing.T) {
	for _, tc := range []struct {
		name    string
		overlap bool
	}{
		{name: "read_after_publication"},
		{name: "read_admitted_before_publication", overlap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const size = minDiskPrefetchMemoryMax + 64
			fs, storage, data := newPrefetchRangeFS(t, 0, size)
			fs.diskCache.memoryPrefetchMax = minDiskPrefetchMemoryMax
			<-fs.diskCache.load.done
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			creating := make(chan struct{})
			proceed := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(proceed) })
			defer unblock()
			fs.diskCache.hooks.beforeCacheTempFileCreate = sync.OnceFunc(func() {
				close(creating)
				<-proceed
			})
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{
				FilePath: "object", Size: size, Ranges: []PrefetchRange{{Size: size}},
			}))
			select {
			case <-creating:
			case <-ctx.Done():
				t.Fatal("background range did not acquire the cache path")
			}
			if !tc.overlap {
				unblock()
				waitFillsIdle(t, fs.diskCache)
			}
			vector := &IOVector{FilePath: "object", Policy: ExactColumnsRead | SkipMemoryCache, Entries: []IOEntry{{Size: size}}}
			readDone := make(chan struct{})
			var readErr error
			go func() {
				defer close(readDone)
				readErr = fs.Read(ctx, vector)
			}()
			defer func() { cancel(); unblock(); <-readDone; vector.Release() }()
			if tc.overlap {
				// The read joins the background range, so it does not end before it.
				select {
				case <-readDone:
					t.Fatal("the foreground read ended before the background range it joins")
				case <-time.After(100 * time.Millisecond):
				}
				unblock()
			}
			select {
			case <-readDone:
				require.NoError(t, readErr)
			case <-ctx.Done():
				t.Fatal("foreground read did not finish")
			}
			require.True(t, bytes.Equal(data, vector.Entries[0].Data))
			require.EqualValues(t, 1, storage.reads.Load(), "publication of the same range should avoid a second storage read")
		})
	}
}

func TestIndexPrefetchPreservesConcurrentDiskCacheFill(t *testing.T) {
	for _, tc := range []struct {
		name           string
		prefetchPolicy Policy
	}{
		{name: "prefetch_into_disk_cache"},
		{name: "prefetch_into_index_cache", prefetchPolicy: IndexFileObject},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, storage, data := newIndexObjectFS(t, true)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			gated := newBlackBoxStorage(storage, func(_ string, offset int64) bool { return offset == 0 })
			fs.server.raw = gated
			unblock := sync.OnceFunc(func() { close(gated.gate) })
			prefetchDone := make(chan struct{})
			var prefetchErr error
			go func() {
				defer close(prefetchDone)
				prefetchErr = fs.PrefetchFile(WithFileServicePolicy(ctx, tc.prefetchPolicy), "object")
			}()
			defer func() { unblock(); <-prefetchDone }()
			require.Eventually(t, func() bool {
				active, _, _ := gated.counts("object")
				return active == 1
			}, time.Second, time.Millisecond, "whole prefetch should have opened storage")
			// The first exact read bypasses disk-cache reads but allows its writes.
			vec := &IOVector{FilePath: "object", Policy: ExactColumnsRead | SkipDiskCacheReads | SkipMemoryCache,
				Entries: []IOEntry{{Offset: 128, Size: 16}}}
			require.NoError(t, fs.Read(context.Background(), vec))
			require.Equal(t, data[128:144], vec.Entries[0].Data)
			vec.Release()
			unblock()
			select {
			case <-prefetchDone:
				require.NoError(t, prefetchErr)
				flushPublishers(fs)
			case <-ctx.Done():
				t.Fatal("whole prefetch did not finish")
			}
			_, indexed := fs.indexObjectCached("object")
			require.Equal(t, tc.prefetchPolicy == IndexFileObject, indexed)
			before := storage.reads.Load()
			require.Equal(t, data[128:144], readIndexObjectRange(t, fs, ExactColumnsRead, 128, 16))
			require.Equal(t, before, storage.reads.Load(), "the normal read should find the whole object or its exact range in the disk cache")
		})
	}
}

func TestDeleteInvalidatesCachedEntryForNestedPath(t *testing.T) {
	for _, path := range []string{"flat-object", "prefix/nested-object"} {
		for _, prefetch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/prefetch=%v", path, prefetch), func(t *testing.T) {
				const size = 4 << 10
				fs, storage, _ := newPrefetchRangeFS(t, 0, size)
				<-fs.diskCache.load.done
				ctx := context.Background()
				write := func(value byte) {
					t.Helper()
					require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Policy: SkipAllCache,
						Entries: []IOEntry{{Size: size, Data: bytes.Repeat([]byte{value}, size)}}}))
				}
				read := func() byte {
					t.Helper()
					vec := &IOVector{FilePath: path, Policy: SkipMemoryCache | SkipFullFilePreloads,
						Entries: []IOEntry{{Offset: 16, Size: 64}}}
					if prefetch {
						vec.Policy, vec.Entries = ExactColumnsRead|SkipMemoryCache|SkipDiskCacheWrites, []IOEntry{{Size: size}}
					}
					defer vec.Release()
					require.NoError(t, fs.Read(ctx, vec))
					return vec.Entries[0].Data[0]
				}

				write(1)
				if prefetch {
					require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{
						FilePath: path, Size: size, Ranges: []PrefetchRange{{Size: size}},
					}))
					require.Eventually(t, func() bool { return !fs.diskCache.fillsUnderWay(path) }, time.Second, time.Millisecond)
					require.EqualValues(t, 1, storage.reads.Load(), "the prefetch reads the object once")
				} else {
					require.Equal(t, byte(1), read())
					flushPublishers(fs)
				}
				reads := storage.reads.Load()
				require.Equal(t, byte(1), read())
				require.Equal(t, reads, storage.reads.Load(), "the entry is read from the disk cache")

				require.NoError(t, fs.Delete(ctx, path))
				write(2)
				require.Equal(t, byte(2), read())
			})
		}
	}
}

func TestPrefetchBufferReleasedBeforeDecode(t *testing.T) {
	for _, blockDecode := range []bool{false, true} {
		name := "completed_decode"
		if blockDecode {
			name = "blocked_decode_after_copy"
		}
		t.Run(name, func(t *testing.T) {
			const budget = 64 << 10
			const size = 4 << 10
			fs, _, data := newPrefetchRangeFS(t, 0, 64<<10)
			d := fs.diskCache
			<-d.load.done
			d.server.memoryLimit = 2 * budget
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "bystander", Policy: SkipAllCache,
				Entries: []IOEntry{{Size: size, Data: data[:size]}}}))
			storage := newBlackBoxStorage(fs.server.raw, func(key string, _ int64) bool { return key == fs.pathToKey("object") })
			fs.server.raw = storage
			resumeStorage := sync.OnceFunc(func() { close(storage.gate) })
			defer resumeStorage()
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: size,
				Ranges: []PrefetchRange{{Size: size}}}))
			require.Eventually(t, func() bool {
				cur, _, _ := storage.counts(fs.pathToKey("object"))
				return cur == 1
			}, time.Second, time.Millisecond)

			decoding := make(chan struct{})
			resumeDecode := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resumeDecode) })
			if !blockDecode {
				unblock()
			}
			vec := &IOVector{FilePath: "object", Policy: ExactColumnsRead | SkipMemoryCache,
				Entries: []IOEntry{{Size: size, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, alloc CacheDataAllocator) (fscache.Data, error) {
					close(decoding)
					<-resumeDecode
					return CacheOriginalData.Decode(ctx, r, data, alloc)
				}}}}}
			defer vec.Release()
			done := make(chan struct{})
			var readErr error
			go func() {
				defer close(done)
				readErr = fs.Read(ctx, vec)
			}()
			defer func() {
				unblock()
				resumeStorage()
				<-done
				require.NoError(t, readErr)
			}()
			require.Eventually(t, func() bool {
				return memoryWaiters(fs, d.objectKey("object")) == 1
			}, time.Second, time.Millisecond, "the read should be joined to the prefetch")
			resumeStorage()
			select {
			case <-decoding:
			case <-ctx.Done():
				t.Fatal("the reader did not reach the decoder")
			}
			waitPrefetcherIdle(t, fs)
			d.prefetchObjects.reads.Wait()
			if !blockDecode {
				<-done
			}

			// The rest of the budget is held, so the bystander gets a buffer only once the
			// prefetch released its own.
			holdForegroundBuffer(t, fs, budget)
			other := &IOVector{FilePath: "bystander", Policy: ExactColumnsRead | SkipMemoryCache | SkipDiskCacheWrites,
				Entries: []IOEntry{{Size: size}}}
			defer other.Release()
			otherDone := make(chan struct{})
			var otherErr error
			go func() {
				defer close(otherDone)
				otherErr = fs.Read(ctx, other)
			}()
			defer func() {
				unblock()
				<-otherDone
				require.NoError(t, otherErr)
				require.Equal(t, data[:size], other.Entries[0].Data)
			}()
			var charged int64
			require.Eventually(t, func() bool {
				select {
				case <-otherDone:
					return true
				default:
				}
				f := &d.prefetchObjects
				f.mu.Lock()
				defer f.mu.Unlock()
				_, waiting := d.server.counts()
				for _, o := range f.m[d.objectKey("bystander")] {
					if o.joinableDownload() == nil && waiting[foregroundRequest] > 0 {
						charged = heldMemory(d)
						return true
					}
				}
				return false
			}, time.Second, time.Millisecond)
			require.LessOrEqual(t, charged, int64(budget), "the bystander should finish while the decoder runs on its own copy")
		})
	}
}

func TestIndexRangePrefetchHonorsCacheWritePolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ranged bool
		file   bool
		policy Policy
	}{
		{name: "prefetch_file_skips_all_cache_writes", file: true, policy: SkipCacheWrites},
		{name: "whole_prefetch_skips_all_cache_writes", policy: SkipCacheWrites},
		{name: "whole_prefetch_with_default_writes"},
		{name: "range_prefetch_skips_all_cache_writes", ranged: true, policy: SkipCacheWrites},
		{name: "range_prefetch_with_default_writes", ranged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, storage, data := newIndexObjectFS(t, true)
			ctx := WithFileServicePolicy(context.Background(), IndexFileObject|tc.policy)
			req := ObjectPrefetch{FilePath: "object", Size: int64(len(data))}
			if tc.ranged {
				req.Size = 4096
				req.Ranges = []PrefetchRange{{Offset: 64 << 10, Size: req.Size}}
			}
			if tc.file {
				require.NoError(t, fs.PrefetchFile(ctx, "object"))
			} else {
				require.NoError(t, fs.PrefetchObject(ctx, req))
			}
			waitPrefetcherIdle(t, fs)
			require.Zero(t, fs.diskCache.cache.Used(),
				"index-object bytes must stay out of the table-data tier (backend reads: %d)", storage.reads.Load())
			if tc.policy.Any(SkipCacheWrites) {
				require.False(t, fs.indexObjectHeld("object"), "skipping all cache writes must leave both tiers empty")
				require.True(t, FullFilePreloadSkipped(ctx, fs, IndexFileObject|tc.policy, "object"))
			} else if !tc.ranged {
				require.True(t, fs.indexObjectHeld("object"), "a whole prefetch with writes enabled warms the index tier")
			}
		})
	}
}

func TestIndexObjectIdleTTLStartsAfterReadReleasesHold(t *testing.T) {
	for _, tc := range []struct {
		name     string
		readTime time.Duration
	}{
		{name: "read_finishes_before_idle_ttl"},
		{name: "read_outlasts_idle_ttl", readTime: 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fs, storage, data := newIndexObjectFS(t, true)
				cacheIndexObject(t, fs, "object", data)
				cache := fs.indexFileCache
				cache.idleTTL = 2 * time.Second
				ctx := context.Background()
				var received bytes.Buffer
				vec := &IOVector{
					FilePath: "object", Policy: IndexFileObject | SkipMemoryCache,
					Entries: []IOEntry{{
						Offset: 100, Size: 64, Data: make([]byte, 64),
						WriterForRead: readShareWriterFunc(func(data []byte) (int, error) {
							// Advance virtual time while the cached entry is held by the read.
							time.Sleep(tc.readTime)
							return received.Write(data)
						}),
					}},
				}
				defer vec.Release()
				require.NoError(t, fs.Read(ctx, vec))
				require.Equal(t, data[100:164], received.Bytes())
				require.Zero(t, storage.reads.Load())
				removed, err := cache.collectIdle(ctx, time.Now())
				require.NoError(t, err)
				require.Zero(t, removed, "an index object just released by a successful read is not idle")
			})
		})
	}
}

func TestIndexReadKeepsDownloadTierAcrossEntries(t *testing.T) {
	for _, tc := range []struct {
		name              string
		startDiskPrefetch bool
	}{
		{name: "index_publication_only"},
		{name: "table_download_replaces_index_download", startDiskPrefetch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				fs, _, data := newIndexObjectFS(t, true)
				indexCtx := WithFileServicePolicy(ctx, IndexFileObject)

				indexPublishing, allowIndexPublish := make(chan struct{}), make(chan struct{})
				releaseIndex := sync.OnceFunc(func() { close(allowIndexPublish) })
				defer releaseIndex()
				fs.diskCache.hooks.beforeFilePublication = sync.OnceFunc(func() {
					close(indexPublishing)
					<-allowIndexPublish
				})
				diskFailure := errors.New("table download source failed")
				probe := &probeStorage{
					ObjectStorage: fs.server.raw, at: 0, gate: make(chan struct{}),
					answer: func(r io.ReadCloser) (io.ReadCloser, error) {
						_ = r.Close()
						return nil, diskFailure
					},
				}
				probe.hit.Store(true) // Leave the initial index download unchanged.
				fs.server.raw = probe
				releaseDisk := sync.OnceFunc(func() { close(probe.gate) })
				defer releaseDisk()

				indexPrefetch := make(chan error, 1)
				go func() { indexPrefetch <- fs.PrefetchFile(indexCtx, "object") }()
				<-indexPublishing

				firstEntry, resumeRead := make(chan struct{}), make(chan struct{})
				releaseRead := sync.OnceFunc(func() { close(resumeRead) })
				defer releaseRead()
				var received bytes.Buffer
				vec := &IOVector{
					FilePath: "object", Policy: IndexFileObject | SkipDiskCacheReads | SkipMemoryCache,
					Entries: []IOEntry{
						{Offset: 0, Size: 64, Data: make([]byte, 64), WriterForRead: readShareWriterFunc(func(b []byte) (int, error) {
							close(firstEntry)
							<-resumeRead
							return received.Write(b)
						})},
						{Offset: 64, Size: 64, Data: make([]byte, 64)},
					},
				}
				result := make(chan error, 1)
				go func() { result <- fs.Read(ctx, vec) }()
				<-firstEntry
				releaseIndex()
				require.NoError(t, <-indexPrefetch)
				flushPublishers(fs)
				require.True(t, fs.indexObjectHeld("object"))

				diskPrefetch := make(chan error, 1)
				if tc.startDiskPrefetch {
					probe.hit.Store(false)
					go func() { diskPrefetch <- fs.PrefetchFile(ctx, "object") }()
					synctest.Wait()
					require.True(t, probe.hit.Load(), "the replacement table-data download reached storage")
				}
				releaseRead()
				synctest.Wait()
				if tc.startDiskPrefetch {
					releaseDisk()
					require.ErrorIs(t, <-diskPrefetch, diskFailure)
				}
				readErr := <-result
				defer vec.Release()
				require.NoError(t, readErr, "a read skipping the table-data tier should use the published index entry")
				require.Equal(t, data[:64], received.Bytes())
				require.Equal(t, data[64:128], vec.Entries[1].Data)
			})
		})
	}
}

func waitReviewPrefetchIdle(t *testing.T, fs *S3FS) {
	t.Helper()
	waitFillsIdle(t, fs.diskCache)
}

func TestQueuedRangeMergeChargesOnlyUniqueBytes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		secondOffset int64
	}{
		{name: "adjacent_requests", secondOffset: 128},
		{name: "overlapping_requests", secondOffset: 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const total = 192
			ctx := context.Background()
			fs, storage, _ := newIndexObjectFS(t, false)
			resume := busyFills(t, fs)

			for _, r := range []PrefetchRange{{Size: 128}, {Offset: tc.secondOffset, Size: total - tc.secondOffset}} {
				require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: r.Size, Ranges: []PrefetchRange{r}}))
			}
			resume()
			waitReviewPrefetchIdle(t, fs)

			d := fs.diskCache
			key := d.objectKey("object")
			_, prefixCached := d.ranges.covering(key, 0, 128)
			require.True(t, prefixCached)
			_, unionCached := d.ranges.covering(key, 0, total)
			require.True(t, unionCached, "all %d unique bytes are cached; cached ranges: %+v", total, d.ranges.of(key))
			require.EqualValues(t, 2, storage.reads.Load(), "the bytes the first fill does not hold get a fill of their own")
		})
	}
}

func TestBatchDeleteInvalidatesOtherIndexObjects(t *testing.T) {
	for _, tc := range []struct {
		name     string
		readOnly bool
	}{
		{name: "both_index_entries_writable"},
		{name: "first_index_shard_read_only", readOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.readOnly && !permissionsEnforced(t) {
				t.Skip("filesystem permissions are not enforced")
			}
			ctx := context.Background()
			fs, _, data := newIndexObjectFS(t, true)
			const first, second = "first-object", "object"
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: first, Policy: SkipAllCache,
				Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
			cacheIndexObject(t, fs, first, data)
			cacheIndexObject(t, fs, second, data)
			firstDir, firstCached := fs.indexObjectCached(first)
			secondDir, secondCached := fs.indexObjectCached(second)
			require.True(t, firstCached && secondCached)
			firstShard := filepath.Dir(firstDir)
			require.NotEqual(t, firstShard, filepath.Dir(secondDir))
			if tc.readOnly {
				require.NoError(t, os.Chmod(firstShard, 0o500))
				defer func() { require.NoError(t, os.Chmod(firstShard, 0o755)) }()
			}

			// The delete does not wait for the removal of cached files, so a file it cannot
			// remove is no error of it.
			err := fs.Delete(ctx, first, second)
			require.NoError(t, err)
			_, err = fs.StatFile(ctx, second)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "the second object is deleted from storage: %v", err)
			vec := &IOVector{FilePath: second, Policy: IndexFileObject | ExactColumnsRead,
				Entries: []IOEntry{{Size: 16}}}
			defer vec.Release()
			err = fs.Read(ctx, vec)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound),
				"the second object's index entry should be invalidated independently: read returned %d bytes, error %v", len(vec.Entries[0].Data), err)
		})
	}
}

func TestBatchDeleteRemovesOtherDiskCacheObjects(t *testing.T) {
	for _, tc := range []struct {
		name     string
		readOnly bool
	}{
		{name: "both_shards_writable"},
		{name: "first_shard_read_only", readOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.readOnly && !permissionsEnforced(t) {
				t.Skip("filesystem permissions are not enforced")
			}
			ctx := context.Background()
			fs, _, data := newPrefetchRangeFS(t, 4096, 300<<10)
			const first, second = "first-object", "object"
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: first, Policy: SkipDiskCache | SkipMemoryCache,
				Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
			read := func(file string, policy Policy, offset int64) error {
				vec := &IOVector{FilePath: file, Policy: policy | SkipMemoryCache,
					Entries: []IOEntry{{Offset: offset, Size: 10}}}
				defer vec.Release()
				err := fs.Read(ctx, vec)
				fs.diskCache.prefetchObjects.reads.Wait()
				flushPublishers(fs)
				return err
			}
			for _, file := range []string{first, second} {
				require.NoError(t, read(file, SkipFullFilePreloads, 100))
				require.NoError(t, read(file, 0, 200<<10))
			}
			firstPath, secondPath := fs.diskCache.wholePath(first, int64(len(data))), fs.diskCache.wholePath(second, int64(len(data)))
			require.True(t, fs.diskCache.cache.Contains(firstPath) && fs.diskCache.cache.Contains(secondPath))
			require.NotEmpty(t, fs.diskCache.ranges.of(fs.diskCache.objectKey(second)))
			firstShard := filepath.Dir(firstPath)
			require.NotEqual(t, firstShard, filepath.Dir(secondPath))
			if tc.readOnly {
				require.NoError(t, os.Chmod(firstShard, 0o500))
				defer func() { require.NoError(t, os.Chmod(firstShard, 0o755)) }()
			}

			// The delete does not wait for the removal of cached files, so a file it cannot
			// remove is no error of it.
			err := fs.Delete(ctx, first, second)
			require.NoError(t, err)
			for _, policy := range []Policy{0, SkipFullFilePreloads} {
				err = read(second, policy, 100)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "policy %v: %v", policy, err)
			}
			require.False(t, fs.diskCache.cache.Contains(secondPath), "the second object's whole-object entry is removed")
			require.Empty(t, fs.diskCache.ranges.of(fs.diskCache.objectKey(second)), "the second object's range files are removed")
		})
	}
}

func TestLocalFSBatchDeleteInvalidatesDeletedFiles(t *testing.T) {
	for _, tc := range []struct {
		name     string
		readOnly bool
	}{
		{name: "both_directories_writable"},
		{name: "second_directory_read_only", readOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.readOnly && !permissionsEnforced(t) {
				t.Skip("filesystem permissions are not enforced")
			}
			ctx := context.Background()
			root := t.TempDir()
			fs, err := NewLocalFS(ctx, "test", root, CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			const first, second = "a/first", "b/second"
			read := func(file string) ([]byte, error) {
				vec := &IOVector{FilePath: file, Entries: []IOEntry{{Size: 3, ToCacheData: CacheOriginalData}}}
				defer vec.Release()
				err := fs.Read(ctx, vec)
				return append([]byte(nil), vec.Entries[0].Data...), err
			}
			for _, file := range []string{first, second} {
				require.NoError(t, fs.Write(ctx, IOVector{FilePath: file, Entries: []IOEntry{{Size: 3, Data: []byte("abc")}}}))
				data, err := read(file)
				require.NoError(t, err)
				require.Equal(t, "abc", string(data))
			}
			if tc.readOnly {
				dir := filepath.Join(root, "b")
				require.NoError(t, os.Chmod(dir, 0o500))
				defer func() { require.NoError(t, os.Chmod(dir, 0o755)) }()
			}

			err = fs.Delete(ctx, first, second)
			if tc.readOnly {
				require.ErrorIs(t, err, os.ErrPermission)
			} else {
				require.NoError(t, err)
			}
			data, err := read(first)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "the deleted first file is not read from the cache: read %q, error %v", data, err)
		})
	}
}

func TestCachingReadDoesNotJoinUncachedFlight(t *testing.T) {
	for _, tc := range []struct {
		name       string
		skipLookup bool
	}{
		{name: "baseline_direct_caching_read", skipLookup: true},
		{name: "caching_read_with_shared_lookup"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const offset, size = 100, 8
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			fs, storage, data := newPrefetchRangeFS(t, 0, 1024)
			<-fs.diskCache.load.done
			failedOpen := &failOnceStorage{ObjectStorage: storage, fail: offset, gate: make(chan struct{})}
			fs.server.raw = failedOpen
			release := sync.OnceFunc(func() { close(failedOpen.gate) })
			defer release()
			type result struct {
				data string
				err  error
			}
			start := func(policy Policy) <-chan result {
				done := make(chan result, 1)
				go func() {
					vector := &IOVector{FilePath: "object", Policy: policy | ExactColumnsRead | SkipMemoryCache,
						Entries: []IOEntry{{Offset: offset, Size: size}}}
					defer vector.Release()
					err := fs.Read(ctx, vector)
					done <- result{data: string(vector.Entries[0].Data), err: err}
				}()
				return done
			}

			path := fs.diskCache.objectKey("object")
			first := start(SkipDiskCacheWrites)
			require.Eventually(t, func() bool { return failedOpen.failed.Load() && memoryWaiters(fs, path) == 1 },
				time.Second, time.Millisecond, "the uncached flight must be waiting for its first storage open")

			var policy Policy
			if tc.skipLookup {
				policy = SkipDiskCacheReads
			}
			second := start(policy)
			require.Eventually(t, func() bool { return len(second) == 1 || memoryWaiters(fs, path) == 2 },
				time.Second, time.Millisecond, "the second read must either complete or join the stalled flight")
			release()
			require.ErrorContains(t, (<-first).err, "probe: storage failed")
			got := <-second
			require.NoError(t, got.err, "the caching read should open storage independently of the non-caching flight")
			require.Equal(t, string(data[offset:offset+size]), got.data)
			require.EqualValues(t, 1, storage.reads.Load(), "the independent storage open succeeds")
		})
	}
}

func TestStartupLoadPreservesRefilledFile(t *testing.T) {
	for _, tc := range []struct {
		name       string
		deletePath string
	}{
		{name: "baseline_unrelated_delete", deletePath: "unrelated"},
		{name: "delete_and_refill_same_object", deletePath: "object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			d := newLifecycleTestDiskCache(t)
			path := d.wholePath("object", 3)
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
			require.NoError(t, os.WriteFile(path, []byte("old"), 0o644))

			found, resume, loaded := make(chan struct{}), make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			d.hooks.beforeLoadFile = func(file string) {
				if file == path {
					close(found)
					<-resume
				}
			}
			go func() {
				defer close(loaded)
				d.loadCache(ctx)
			}()
			defer func() { unblock(); <-loaded }()
			select {
			case <-found:
			case <-ctx.Done():
				t.Fatal("startup load did not find the old file")
			}

			require.NoError(t, d.DeletePaths(ctx, []string{tc.deletePath}))
			want := "old"
			if tc.deletePath == "object" {
				want = "new"
				require.NoError(t, d.SetFile(ctx, "object", func(context.Context) (io.ReadCloser, error) {
					return io.NopCloser(strings.NewReader(want)), nil
				}))
				got, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, want, string(got), "refill published before the loader resumes")
			}

			unblock()
			<-loaded
			d.Flush(ctx)
			if tc.deletePath == "object" {
				require.False(t, d.retirements.has(d.objectKey("object")))
			}
			got, err := os.ReadFile(path)
			require.NoError(t, err, "startup load removed the current cache file")
			require.Equal(t, want, string(got))
			require.True(t, d.cache.Contains(path))
		})
	}
}

func TestDropCachedRangeKeepsRangeUntilUnlinked(t *testing.T) {
	for _, tc := range []struct {
		name          string
		readOnlyShard bool
	}{
		{name: "baseline_writable_shard"},
		{name: "drop_cannot_unlink_range", readOnlyShard: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.readOnlyShard && !permissionsEnforced(t) {
				t.Skip("filesystem permissions are not enforced")
			}
			ctx := context.Background()
			fs, _, data := newPrefetchRangeFS(t, 0, 1024)
			<-fs.diskCache.load.done
			const offset, size = 100, 4
			require.Equal(t, data[offset:offset+size], readRangeOf(t, fs, ExactRead, offset, size))
			path := fs.diskCache.pathForIOEntry("object", IOEntry{Offset: offset, Size: size})
			require.NoError(t, os.Truncate(path, 1))
			drop := func() {
				f, err := os.Open(path)
				require.NoError(t, err)
				fs.diskCache.dropCachedRange(fs.diskCache.objectKey("object"), path, f)
				require.NoError(t, f.Close())
				fs.diskCache.Flush(ctx)
			}
			if tc.readOnlyShard {
				parent := filepath.Dir(path)
				require.NoError(t, os.Chmod(parent, 0o555))
				t.Cleanup(func() { require.NoError(t, os.Chmod(parent, 0o755)) })
				drop()
				require.FileExists(t, path)
				require.True(t, fs.diskCache.cache.Contains(path), "a range not unlinked stays indexed")
				require.NoError(t, os.Chmod(parent, 0o755))
			} else {
				drop()
				require.False(t, fs.diskCache.cache.Contains(path))
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			fs.diskCache.Flush(ctx)
			require.NoFileExists(t, path, "a delete after a failed drop must remove the range file")
			require.False(t, fs.diskCache.cache.Contains(path))
		})
	}
}

// probeStorage holds the first read from offset at until gate is closed, then answers it
// through answer, given the reader of object storage; it counts the other reads.
type probeStorage struct {
	ObjectStorage
	at     int64
	gate   chan struct{}
	answer func(io.ReadCloser) (io.ReadCloser, error)
	hit    atomic.Bool
	others atomic.Int64
}

func (s *probeStorage) Read(ctx context.Context, key string, from, to *int64) (io.ReadCloser, error) {
	if from != nil && *from == s.at && s.hit.CompareAndSwap(false, true) {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		r, err := s.ObjectStorage.Read(ctx, key, from, to)
		if err != nil {
			return nil, err
		}
		return s.answer(r)
	}
	s.others.Add(1)
	return s.ObjectStorage.Read(ctx, key, from, to)
}

type readCloser2 struct {
	io.Reader
	io.Closer
}

// failAfter returns a reader of n bytes of r that then fails with err.
func failAfter(n int64, err error) func(io.ReadCloser) (io.ReadCloser, error) {
	return func(r io.ReadCloser) (io.ReadCloser, error) {
		return readCloser2{Reader: io.MultiReader(io.LimitReader(r, n), failingReader{err}), Closer: r}, nil
	}
}

// shortBy returns a reader of r without its last n bytes.
func shortBy(r PrefetchRange, n int64) func(io.ReadCloser) (io.ReadCloser, error) {
	return func(rc io.ReadCloser) (io.ReadCloser, error) {
		return readCloser2{Reader: io.LimitReader(rc, r.Size-n), Closer: rc}, nil
	}
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

// joinedColumnRead prefetches r of the object, held in s, and returns what a column read of
// r that joins the prefetch returns once s answers it.
func joinedColumnRead(t *testing.T, fileBacked bool, r PrefetchRange, answer func(io.ReadCloser) (io.ReadCloser, error)) ([]byte, []byte, error, *probeStorage) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	fs, storage, data := newPrefetchRangeFS(t, 0, 300<<10)
	<-fs.diskCache.load.done
	if fileBacked {
		fs.diskCache.memoryPrefetchMax = r.Size - 1
	}
	s := &probeStorage{ObjectStorage: storage, at: r.Offset, gate: make(chan struct{}), answer: answer}
	fs.server.raw = s
	release := sync.OnceFunc(func() { close(s.gate) })
	t.Cleanup(release)
	require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: r.Size, Ranges: []PrefetchRange{r}}))
	require.Eventually(t, s.hit.Load, 5*time.Second, time.Millisecond)
	result := make(chan error, 1)
	var got []byte
	go func() {
		b, err := readColumnRange(ctx, fs, r)
		got = b
		result <- err
	}()
	diskPath := fs.diskCache.objectKey("object")
	require.Eventually(t, func() bool {
		if !fileBacked {
			return memoryWaiters(fs, diskPath) == 1
		}
		o, _ := fs.diskCache.fileDownload(diskPath, r.Offset, r.Offset+r.Size)
		if o == nil {
			return false
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		return len(o.waiters) == 1
	}, 5*time.Second, time.Millisecond, "the read joins the prefetch")
	release()
	err := <-result
	waitPrefetcherIdle(t, fs)
	return got, data[r.Offset : r.Offset+r.Size], err, s
}

var joinedKinds = []struct {
	name       string
	fileBacked bool
}{{name: "memory"}, {name: "file", fileBacked: true}}

// BC2: a read whose joined prefetch object fails with an unexpected end of its source gets
// the error a read of its own reports.
func TestJoinedReadReportsUnexpectedEOFAsOwnRead(t *testing.T) {
	r := PrefetchRange{Offset: 40 << 10, Size: 4 << 10}
	for _, k := range joinedKinds {
		t.Run(k.name, func(t *testing.T) {
			_, _, err, _ := joinedColumnRead(t, k.fileBacked, r, failAfter(100, io.ErrUnexpectedEOF))
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "got %v", err)
		})
	}
	t.Run("whole object capture", func(t *testing.T) {
		cache, err := NewDiskCache(context.Background(), t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
		require.NoError(t, err)
		t.Cleanup(func() { cache.Close(context.Background()) })
		cache.server = newObjectStorageServer(nil, minRequestRoom)
		fs := &S3FS{diskCache: cache, server: cache.server}
		vector := &IOVector{FilePath: "foo/bar", Entries: []IOEntry{{Offset: 6, Size: 20}}}
		done, err := fs.readFullObjectToDiskCacheStreaming(context.Background(), vector, "foo/bar",
			getterSource(func(context.Context, *int64, *int64) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader([]byte("hello world"))), nil
			}))
		require.True(t, done)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "got %v", err)
		require.Nil(t, vector.Entries[0].Data)
		require.Equal(t, int64(20), vector.Entries[0].Size)
	})
}

// BC1: a read whose joined prefetch object finds the object gone fails as its own read
// would, without reading object storage again.
func TestJoinedReadFailsOnMissingObject(t *testing.T) {
	r := PrefetchRange{Offset: 40 << 10, Size: 4 << 10}
	for _, k := range joinedKinds {
		t.Run(k.name, func(t *testing.T) {
			_, _, err, s := joinedColumnRead(t, k.fileBacked, r, func(rc io.ReadCloser) (io.ReadCloser, error) {
				_ = rc.Close()
				return nil, moerr.NewFileNotFoundNoCtx("object")
			})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "got %v", err)
			require.Zero(t, s.others.Load(), "the read does not read the object again")
		})
	}
}

// BC3: a read whose joined prefetch object's source ends short of its bytes reads them
// itself.
func TestJoinedReadOfShortSourceReadsItsBytes(t *testing.T) {
	r := PrefetchRange{Offset: 40 << 10, Size: 4 << 10}
	for _, k := range joinedKinds {
		for _, short := range []int64{100, r.Size} {
			t.Run(k.name+"/"+map[bool]string{true: "empty", false: "short"}[short == r.Size], func(t *testing.T) {
				got, want, err, s := joinedColumnRead(t, k.fileBacked, r, shortBy(r, short))
				require.NoError(t, err)
				require.True(t, bytes.Equal(want, got))
				require.EqualValues(t, 1, s.others.Load(), "the read reads its bytes itself")
			})
		}
	}
}

// BC4: a read that started a whole-object download and cannot read the bytes the download
// wrote, from the download's file, reads them elsewhere.
func TestStreamedReadFallsBackOnUnreadableDownloadFile(t *testing.T) {
	fs, _, data := newPrefetchRangeFS(t, 0, 300<<10)
	d := fs.diskCache
	<-d.load.done
	storage := newBlackBoxStorage(fs.server.raw, func(_ string, offset int64) bool { return offset == 0 })
	fs.server.raw = storage
	release := sync.OnceFunc(func() { close(storage.gate) })
	t.Cleanup(release)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	vec := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 1000, Size: 4000}}}
	defer vec.Release()
	result := make(chan error, 1)
	go func() { result <- fs.Read(ctx, vec) }()
	diskPath := d.objectKey("object")
	var download *objectDownload
	require.Eventually(t, func() bool {
		if download = d.download(diskPath); download == nil {
			return false
		}
		download.mu.Lock()
		defer download.mu.Unlock()
		return len(download.waiters) == 1
	}, 5*time.Second, time.Millisecond, "the read waits for its download")
	download.mu.Lock()
	require.NoError(t, download.file.Close())
	download.mu.Unlock()
	release()
	require.NoError(t, <-result)
	require.True(t, bytes.Equal(data[1000:5000], vec.Entries[0].Data))
}

// stalledWholeDownload starts a whole-object download of the object whose source sends
// nothing until the returned function is called.
func stalledWholeDownload(t *testing.T, fs *S3FS) (*objectDownload, func()) {
	d := fs.diskCache
	<-d.load.done
	storage := newBlackBoxStorage(fs.server.raw, func(_ string, offset int64) bool { return offset == 0 })
	fs.server.raw = storage
	release := sync.OnceFunc(func() { close(storage.gate) })
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = fs.PrefetchFile(context.Background(), "object")
	}()
	t.Cleanup(func() {
		release()
		<-done
	})
	var download *objectDownload
	require.Eventually(t, func() bool {
		download = d.download(d.objectKey("object"))
		return download != nil
	}, 5*time.Second, time.Millisecond)
	return download, release
}

// BC12: a read of the disk cache whose context ends while it waits for a download returns
// its context's error.
func TestDownloadWaitEndsWithReadContext(t *testing.T) {
	fs, _, _ := newPrefetchRangeFS(t, 0, 300<<10)
	download, _ := stalledWholeDownload(t, fs)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	vec := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 4096}}}
	defer vec.Release()
	result := make(chan error, 1)
	go func() { result <- fs.diskCache.Read(ctx, vec) }()
	require.Eventually(t, func() bool {
		download.mu.Lock()
		defer download.mu.Unlock()
		return len(download.waiters) == 1
	}, 5*time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
}

// BC19: a prefetch whose object is deleted while it downloads counts as ended, not failed.
func TestPrefetchOfDeletedObjectEnds(t *testing.T) {
	for _, whole := range []bool{false, true} {
		t.Run(map[bool]string{true: "whole", false: "ranges"}[whole], func(t *testing.T) {
			fs, _, _ := newPrefetchRangeFS(t, 0, 300<<10)
			<-fs.diskCache.load.done
			storage := newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return true })
			fs.server.raw = storage
			t.Cleanup(func() { close(storage.gate) })
			failed := promtestutil.ToFloat64(metric.FSPrefetchFailedCounter)
			ended := promtestutil.ToFloat64(metric.FSPrefetchEndedCounter)
			req := ObjectPrefetch{FilePath: "object", Size: 300 << 10}
			if !whole {
				req.Ranges = []PrefetchRange{{Offset: 4096, Size: 4096}}
			}
			require.NoError(t, fs.PrefetchObject(context.Background(), req))
			key := fs.pathToKey("object")
			require.Eventually(t, func() bool {
				cur, _, _ := storage.counts(key)
				return cur == 1
			}, 5*time.Second, time.Millisecond)
			require.NoError(t, fs.Delete(context.Background(), "object"))
			waitPrefetcherIdle(t, fs)
			require.Equal(t, failed, promtestutil.ToFloat64(metric.FSPrefetchFailedCounter))
			require.Equal(t, ended+1, promtestutil.ToFloat64(metric.FSPrefetchEndedCounter))
		})
	}
}

// BC8: the bytes a read finds cached are read from the smallest cached range holding them,
// from cached ranges that hold them together, or from the cached whole object, both by a
// disk cache read and once a prefetch object a read joined ended; not across a gap or a
// range that left the cache, nor past the object's end.
func TestCachedBytesAcrossRangesAndWholeObject(t *testing.T) {
	ctx := context.Background()
	fs, _, data := newPrefetchRangeFS(t, 0, 400)
	d := fs.diskCache
	<-d.load.done
	require.NoError(t, d.Update(ctx, &IOVector{FilePath: "object", Entries: []IOEntry{
		{Offset: 0, Size: 100, Data: data[:100]},
		{Offset: 80, Size: 120, Data: data[80:200]},
		{Offset: 200, Size: 100, Data: data[200:300]},
		{Offset: 350, Size: 50, Data: data[350:]},
	}}, false))
	check := func(offset, size int64, want bool, msg string) {
		t.Helper()
		dst := make([]byte, size)
		require.Equal(t, want, d.readCachedBytes(ctx, "object", offset, dst), msg)
		vec := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: offset, Size: size}}}
		defer vec.Release()
		require.NoError(t, d.Read(ctx, vec))
		require.Equal(t, want, vec.Entries[0].done, msg)
		if want {
			require.Equal(t, data[offset:offset+size], dst, msg)
			require.Equal(t, data[offset:offset+size], vec.Entries[0].Data, msg)
		}
	}
	check(50, 220, true, "ranges holding it together")
	check(0, 300, true, "the whole span")
	check(250, 120, false, "a gap")
	d.cache.Delete(ctx, d.pathForIOEntry("object", IOEntry{Offset: 200, Size: 100}))
	check(150, 100, false, "a range left the cache")

	require.NoError(t, d.setFileContent(ctx, "object", data, false))
	whole := d.wholePath("object", int64(len(data)))
	served := func() int64 {
		d.preloads.mu.Lock()
		defer d.preloads.mu.Unlock()
		return d.preloads.served[whole]
	}
	check(130, 30, true, "the smallest range holding it")
	require.Zero(t, served(), "a smaller range serves the read")
	check(310, 20, true, "the whole object")
	require.Equal(t, int64(20), served(), "the bytes read from the whole object count toward its read share")
	require.False(t, d.readCachedBytes(ctx, "object", int64(len(data))-16, make([]byte, 32)), "bytes past the object's end")
	require.True(t, d.cache.Contains(whole), "a read past its end keeps the whole object")
}

// BC17: a read whose whole-object fill was skipped, as for an object cached meanwhile, or
// that joined a queued prefetch publishing it, reads the cache again before object storage.
func TestSkippedWholeFillReadsCacheAgain(t *testing.T) {
	for _, by := range []string{"cached", "queued table fill", "queued index fill"} {
		t.Run(by, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			index := by == "queued index fill"
			fs, storage, data := newIndexObjectFS(t, index)
			policy := Policy(SkipMemoryCache)
			if index {
				policy |= IndexFileObject
			}
			ctx = WithFileServicePolicy(ctx, policy)
			vec := &IOVector{FilePath: "object", Policy: policy, Entries: []IOEntry{{Offset: 1000, Size: 100}}}
			defer vec.Release()
			reads := int64(1)
			if by == "cached" {
				reads = 0
				require.NoError(t, fs.diskCache.setFileContent(ctx, "object", data, false))
				require.NoError(t, fs.read(ctx, vec, false, false))
			} else {
				busyFills(t, fs)
				require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: int64(len(data))}))
				require.True(t, fs.diskCache.isQueued("object"))
				require.NoError(t, fs.Read(ctx, vec))
			}
			require.Equal(t, data[1000:1100], vec.Entries[0].Data)
			require.Equal(t, reads, storage.reads.Load(), "the cache serves the read")
		})
	}
}

// BC16: an exact read joins a queued prefetch of ranges holding its bytes, as a column
// read does.
func TestExactReadJoinsQueuedRanges(t *testing.T) {
	fs, _, _ := newPrefetchRangeFS(t, 0, 300<<10)
	<-fs.diskCache.load.done
	busyFills(t, fs)
	storage := newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return true })
	fs.server.raw = storage
	t.Cleanup(func() { close(storage.gate) })
	r := PrefetchRange{Offset: 4096, Size: 4096}
	require.NoError(t, fs.PrefetchObject(context.Background(), ObjectPrefetch{FilePath: "object", Size: 300 << 10, Ranges: []PrefetchRange{r}}))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	vec := &IOVector{FilePath: "object", Policy: ExactColumnsRead, Entries: []IOEntry{{Offset: r.Offset, Size: r.Size}}}
	require.True(t, fs.joinFills(ctx, vec, fs.sourcesFor(ctx, vec)))
}

// BC15: a read made under a download's context joins no prefetch object.
func TestReadOfDownloadJoinsNoPrefetchObject(t *testing.T) {
	r := PrefetchRange{Offset: 40 << 10, Size: 4 << 10}
	for _, policy := range []Policy{ColumnPrefetch | SkipFullFilePreloads, SkipFullFilePreloads} {
		t.Run(map[bool]string{true: "column", false: "range"}[policy.Any(ColumnPrefetch)], func(t *testing.T) {
			fs, storage, data := newPrefetchRangeFS(t, 0, 300<<10)
			<-fs.diskCache.load.done
			s := &probeStorage{ObjectStorage: storage, at: r.Offset, gate: make(chan struct{}),
				answer: func(rc io.ReadCloser) (io.ReadCloser, error) { return rc, nil }}
			fs.server.raw = s
			t.Cleanup(sync.OnceFunc(func() { close(s.gate) }))
			require.NoError(t, fs.PrefetchObject(context.Background(), ObjectPrefetch{FilePath: "object", Size: r.Size, Ranges: []PrefetchRange{r}}))
			require.Eventually(t, s.hit.Load, 5*time.Second, time.Millisecond)
			ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), fillCtxKey{}, &cacheFill{}), 5*time.Second)
			defer cancel()
			vec := &IOVector{FilePath: "object", Policy: policy | SkipMemoryCache, Entries: []IOEntry{{Offset: r.Offset, Size: r.Size}}}
			defer vec.Release()
			require.NoError(t, fs.Read(ctx, vec))
			require.Equal(t, data[r.Offset:r.Offset+r.Size], vec.Entries[0].Data)
			require.EqualValues(t, 1, s.others.Load(), "the read reads its bytes itself")
		})
	}
}

// BC14: a read of an index object that skips disk-cache reads joins its download into the
// index-file cache.
func TestIndexObjectReadSkippingDiskReadsJoinsIndexDownload(t *testing.T) {
	fs, _, data := newIndexObjectFS(t, true)
	d := fs.diskCache
	storage := newBlackBoxStorage(fs.server.raw, func(_ string, offset int64) bool { return offset == 0 })
	fs.server.raw = storage
	release := sync.OnceFunc(func() { close(storage.gate) })
	t.Cleanup(release)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	filled := make(chan error, 1)
	go func() { filled <- fs.PrefetchFile(WithFileServicePolicy(ctx, IndexFileObject), "object") }()
	var download *objectDownload
	require.Eventually(t, func() bool {
		download = d.download(d.objectKey("object"))
		return download != nil
	}, 5*time.Second, time.Millisecond)
	require.NotNil(t, d.wholeFill(d.objectKey("object"), true), "the download is of the index-file cache")
	vec := &IOVector{FilePath: "object", Policy: IndexFileObject | SkipDiskCacheReads | SkipMemoryCache,
		Entries: []IOEntry{{Offset: 100, Size: 4096}}}
	defer vec.Release()
	result := make(chan error, 1)
	go func() { result <- fs.Read(ctx, vec) }()
	require.Eventually(t, func() bool {
		download.mu.Lock()
		defer download.mu.Unlock()
		return len(download.waiters) == 1
	}, 5*time.Second, time.Millisecond, "the read joins the download")
	release()
	require.NoError(t, <-result)
	require.NoError(t, <-filled)
	require.Equal(t, data[100:4196], vec.Entries[0].Data)
	_, _, total := storage.counts(fs.pathToKey("object"))
	require.Equal(t, 1, total, "the download alone reads the object")
}

// BC10: a read that caches nothing joins any prefetch object holding its bytes, also one
// that caches nothing.
func TestUncachingReadJoinsUncachingFlight(t *testing.T) {
	r := PrefetchRange{Offset: 40 << 10, Size: 4 << 10}
	fs, storage, data := newPrefetchRangeFS(t, 0, 300<<10)
	<-fs.diskCache.load.done
	s := &probeStorage{ObjectStorage: storage, at: r.Offset, gate: make(chan struct{}),
		answer: func(rc io.ReadCloser) (io.ReadCloser, error) { return rc, nil }}
	fs.server.raw = s
	release := sync.OnceFunc(func() { close(s.gate) })
	t.Cleanup(release)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache, Entries: []IOEntry{{Offset: r.Offset, Size: r.Size}}}
	defer first.Release()
	firstDone := make(chan error, 1)
	go func() { firstDone <- fs.Read(ctx, first) }()
	diskPath := fs.diskCache.objectKey("object")
	require.Eventually(t, s.hit.Load, 5*time.Second, time.Millisecond)
	second := &IOVector{FilePath: "object", Policy: ColumnPrefetch | SkipFullFilePreloads | SkipDiskCacheWrites | SkipMemoryCache,
		Entries: []IOEntry{{Offset: r.Offset, Size: r.Size}}}
	defer second.Release()
	secondDone := make(chan error, 1)
	go func() { secondDone <- fs.Read(ctx, second) }()
	require.Eventually(t, func() bool { return memoryWaiters(fs, diskPath) == 2 }, 5*time.Second, time.Millisecond,
		"the second read joins the first one's flight")
	release()
	require.NoError(t, <-firstDone)
	require.NoError(t, <-secondDone)
	require.Equal(t, data[r.Offset:r.Offset+r.Size], second.Entries[0].Data)
	require.Zero(t, s.others.Load())
}

// BC11: a read of the disk cache joins the first live FilePrefetchObject registered
// holding its bytes, never a stopped one.
func TestFileDownloadPicksLiveObject(t *testing.T) {
	fs, _, _ := newPrefetchRangeFS(t, 0, 64<<10)
	d := fs.diskCache
	<-d.load.done
	diskPath := d.objectKey("object")
	tempPath := t.TempDir() + "/download"
	require.NoError(t, os.WriteFile(tempPath, make([]byte, 64<<10), 0600))
	object := func(written int64, stopped bool) *cacheFill {
		p := &cacheFill{d: d, diskPath: diskPath, end: 64 << 10, pos: -1}
		p.setContext(context.Background())
		o := newObjectDownload(tempPath, nil)
		t.Cleanup(o.retire)
		o.begin(0)
		if written > 0 {
			o.advance(0, written)
		}
		p.download = o
		if stopped {
			p.cancel()
		}
		return p
	}
	slow, fast, stoppedFast := object(0, false), object(64<<10, false), object(64<<10, true)
	f := &d.prefetchObjects
	f.mu.Lock()
	f.registerLocked(stoppedFast, nil)
	f.registerLocked(slow, nil)
	f.registerLocked(fast, nil)
	f.mu.Unlock()
	got, _ := d.fileDownload(diskPath, 100, 200)
	require.Same(t, slow.download, got)
	f.mu.Lock()
	f.forgetLocked(slow)
	f.mu.Unlock()
	got, _ = d.fileDownload(diskPath, 100, 200)
	require.Same(t, fast.download, got)
	f.mu.Lock()
	f.forgetLocked(fast)
	f.mu.Unlock()
	got, _ = d.fileDownload(diskPath, 100, 200)
	require.Nil(t, got)
}

// tailHeldStorage returns the first 64 KiB of every read at once and holds the rest until
// gate is closed.
type tailHeldStorage struct {
	ObjectStorage
	gate  chan struct{}
	opens atomic.Int64
}

func (s *tailHeldStorage) Read(ctx context.Context, key string, from, to *int64) (io.ReadCloser, error) {
	s.opens.Add(1)
	r, err := s.ObjectStorage.Read(ctx, key, from, to)
	if err != nil {
		return nil, err
	}
	return readCloser2{Reader: io.MultiReader(io.LimitReader(r, 64<<10), &heldTail{ctx: ctx, gate: s.gate, r: r}), Closer: r}, nil
}

type heldTail struct {
	ctx  context.Context
	gate chan struct{}
	r    io.Reader
	open bool
}

func (h *heldTail) Read(b []byte) (int, error) {
	if !h.open {
		select {
		case <-h.gate:
		case <-h.ctx.Done():
			return 0, h.ctx.Err()
		}
		h.open = true
	}
	return h.r.Read(b)
}

// firstWriteSignal closes first on its first write. It has no ReadFrom, so a copy to it
// writes each chunk.
type firstWriteSignal struct {
	mu    sync.Mutex
	buf   []byte
	first chan struct{}
	once  sync.Once
}

func (w *firstWriteSignal) Write(b []byte) (int, error) {
	w.once.Do(func() { close(w.first) })
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, b...)
	return len(b), nil
}

func (w *firstWriteSignal) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf
}

// A streamed entry, small or large, a reader or a writer, never joins a running range
// download that holds its bytes: it reads its own range through the object storage of
// streams while the download waits, and the download is not read again.
func TestStreamedEntryPastPrefetchBufferReadsItself(t *testing.T) {
	const max = minDiskPrefetchMemoryMax
	for _, tc := range []struct {
		name   string
		size   int64
		reader bool
		policy Policy
	}{
		{name: "writer", size: max + 1<<20},
		{name: "writer_skip_disk_reads", size: max + 1<<20, policy: SkipDiskCacheReads},
		{name: "reader", size: max + 1<<20, reader: true},
		{name: "reader_skip_disk_reads", size: max + 1<<20, reader: true, policy: SkipDiskCacheReads},
		{name: "small_writer", size: 128 << 10},
		{name: "small_reader", size: 128 << 10, reader: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _, data := newPrefetchRangeFS(t, 0, max+2<<20)
			d := fs.diskCache
			d.memoryPrefetchMax = max
			d.objectSplit.parts = 1
			<-d.load.done
			streams := &countingStorage{ObjectStorage: fs.server.raw}
			storage := &tailHeldStorage{ObjectStorage: fs.server.raw, gate: make(chan struct{})}
			fs.server.raw, fs.streams = storage, streams
			release := sync.OnceFunc(func() { close(storage.gate) })
			t.Cleanup(release)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			r := PrefetchRange{Size: max + 1<<20}
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: r.Size, Ranges: []PrefetchRange{r}}))
			diskPath := d.objectKey("object")
			var download *objectDownload
			require.Eventually(t, func() bool {
				download, _ = d.fileDownload(diskPath, 0, r.Size)
				// A registered download can still be about to open its object.
				return download != nil && storage.opens.Load() == 1
			}, 60*time.Second, time.Millisecond)

			entry := IOEntry{Size: tc.size}
			writer := &firstWriteSignal{first: make(chan struct{})}
			var stream io.ReadCloser
			if tc.reader {
				entry.ReadCloserForRead = &stream
			} else {
				entry.WriterForRead = writer
			}
			vec := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache | tc.policy, Entries: []IOEntry{entry}}
			defer vec.Release()
			require.NoError(t, fs.Read(ctx, vec), "a stream waited for the download")
			if tc.reader {
				got, err := io.ReadAll(stream)
				require.NoError(t, err)
				require.Equal(t, data[:tc.size], got)
				require.NoError(t, stream.Close())
			} else {
				require.Equal(t, data[:tc.size], writer.Bytes())
			}
			require.EqualValues(t, 1, streams.reads.Load())
			download.mu.Lock()
			waiters := len(download.waiters)
			download.mu.Unlock()
			require.Zero(t, waiters, "a stream joined the download")
			require.EqualValues(t, 1, storage.opens.Load())
		})
	}
}

func TestJoinedFileRangeWaitsForCaller(t *testing.T) {
	const (
		size = 192 << 10
		wait = 100 * time.Millisecond
	)
	for _, tc := range []struct {
		name    string
		ioBound time.Duration
	}{
		{name: "baseline_long_io_wait", ioBound: 5 * time.Second},
		{name: "short_io_wait", ioBound: wait},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalBound := maxIOWaitDuration
			maxIOWaitDuration = tc.ioBound
			defer func() { maxIOWaitDuration = originalBound }()
			fs, _, data := newPrefetchRangeFS(t, 0, 256<<10)
			d := fs.diskCache
			d.memoryPrefetchMax = 128 << 10
			d.objectSplit.parts = 1
			<-d.load.done
			storage := newBlackBoxStorage(fs.server.raw, func(_ string, start int64) bool { return start == 0 })
			fs.server.raw = storage
			unblock := sync.OnceFunc(func() { close(storage.gate) })
			defer unblock()
			key := fs.pathToKey("object")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{
				FilePath: "object", Size: size, Ranges: []PrefetchRange{{Size: size}},
			}))
			require.Eventually(t, func() bool {
				cur, _, _ := storage.counts(key)
				return cur == 1
			}, time.Second, time.Millisecond)
			download, _ := d.fileDownload(d.objectKey("object"), 16, 80)
			require.NotNil(t, download)

			vec := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache | SkipDiskCacheWrites,
				Entries: []IOEntry{{Offset: 16, Size: 64}}}
			defer vec.Release()
			result := make(chan error, 1)
			readDone := make(chan struct{})
			go func() {
				defer close(readDone)
				result <- fs.Read(ctx, vec)
			}()
			defer func() {
				unblock()
				<-readDone
			}()
			require.Eventually(t, func() bool {
				download.mu.Lock()
				defer download.mu.Unlock()
				return len(download.waiters) == 1
			}, time.Second, time.Millisecond, "the read joins the file-backed range")
			select {
			case err := <-result:
				_, _, total := storage.counts(key)
				t.Fatalf("read returned before its joined range sent bytes: err=%v, source opens=%d", err, total)
			case <-time.After(3 * wait):
			}
			unblock()
			require.NoError(t, <-result)
			require.Equal(t, data[16:80], vec.Entries[0].Data)
			_, _, total := storage.counts(key)
			require.Equal(t, 1, total, "the joined range alone supplies the bytes")
		})
	}
}

type reviewFailOnceWriter struct {
	err   error
	calls int
}

func (w *reviewFailOnceWriter) Write(data []byte) (int, error) {
	w.calls++
	if w.calls == 1 {
		return 0, w.err
	}
	return len(data), nil
}

func TestSplitCacheReadReturnsWriterError(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy Policy
	}{
		{name: "baseline_source_read", policy: SkipDiskCache},
		{name: "read_across_two_cached_ranges"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const part = 64 << 10
			fs, storage, data := newPrefetchRangeFS(t, 0, 4*part)
			d := fs.diskCache
			<-d.load.done
			ctx := context.Background()
			require.NoError(t, d.Update(ctx, &IOVector{FilePath: "object", Entries: []IOEntry{
				{Size: part, Data: data[:part]},
				{Offset: part, Size: part, Data: data[part : 2*part]},
			}}, false))
			const offset, size = part - 16, 32
			rs, ok := d.ranges.covering(d.objectKey("object"), offset, size)
			require.True(t, ok)
			require.Len(t, rs, 2)
			wantErr := errors.New("review: caller's writer rejected output")
			writer := &reviewFailOnceWriter{err: wantErr}
			vec := &IOVector{FilePath: "object", Policy: ExactColumnsRead | SkipMemoryCache | tc.policy,
				Entries: []IOEntry{{Offset: offset, Size: size, WriterForRead: writer}}}
			defer vec.Release()
			err := fs.Read(ctx, vec)
			require.ErrorIs(t, err, wantErr, "a caller writer failure should be returned; writer calls=%d, source opens=%d", writer.calls, storage.reads.Load())
			require.Equal(t, 1, writer.calls)
		})
	}
}

func TestCloseCancelsUnclaimedPrefetchPublication(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int64
	}{
		{name: "ordinary_async_entry", size: 64 << 10},
		{name: "file_backed_range", size: 144 << 10},
		{name: "memory_backed_range", size: 64 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			fs, _, data := newPrefetchRangeFS(t, 0, 256<<10)
			d := fs.diskCache
			d.memoryPrefetchMax = 128 << 10
			<-d.load.done

			atPublication := make(chan struct{})
			resume := make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			d.hooks.beforeFilePublication = func() {
				close(atPublication)
				<-resume
			}
			if tc.name == "ordinary_async_entry" {
				vec := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: tc.size, Data: data[:tc.size]}}}
				require.NoError(t, d.Update(ctx, vec, true))
			} else {
				require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: tc.size,
					Ranges: []PrefetchRange{{Size: tc.size}}}))
			}
			select {
			case <-atPublication:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			canceled := d.pub.ctx.Done()
			if tc.name != "ordinary_async_entry" {
				objects := &d.prefetchObjects
				objects.mu.Lock()
				active := slices.Clone(objects.m[d.objectKey("object")])
				objects.mu.Unlock()
				require.Len(t, active, 1)
				canceled = active[0].ctx.Done()
			}

			closed := make(chan struct{})
			go func() {
				d.Close(ctx)
				close(closed)
			}()
			select {
			case <-canceled:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			release()
			select {
			case <-closed:
				require.NoError(t, ctx.Err())
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			path := d.pathForIOEntry("object", IOEntry{Size: tc.size})
			require.NoFileExists(t, path, "close canceled the flight before it could claim publication")
		})
	}
}

func TestSplitReadReservesFirstConnectionForNeededPart(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset int64
		room   int
	}{
		{name: "needed_prefix", room: 1},
		{name: "needed_suffix", offset: 128 << 10, room: 1},
		{name: "needed_suffix_past_join_deadline_with_prefix_gated", offset: 128 << 10, room: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			fs, _, data := newObjectSplitFS(t, objectSplitConfig{parts: 2, min: 128 << 10}, 300<<10)
			d := fs.diskCache
			<-d.load.done
			limitRoom(t, fs.server, tc.room, tc.room)
			if tc.room > 1 {
				original := maxIOWaitDuration
				maxIOWaitDuration = 5 * time.Millisecond
				t.Cleanup(func() { maxIOWaitDuration = original })
			}

			opened := make(chan int64, 8)
			storage := newBlackBoxStorage(fs.server.raw, func(_ string, start int64) bool {
				opened <- start
				if tc.room == 1 || start == 0 {
					return true
				}
				// The needed part arrives after the bound of a joining read.
				time.Sleep(20 * time.Millisecond)
				return false
			})
			fs.server.raw = storage
			unblock := sync.OnceFunc(func() { close(storage.gate) })
			defer unblock()

			result := make(chan error, 1)
			go func() {
				vec := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: tc.offset, Size: 16}}}
				defer vec.Release()
				err := fs.Read(ctx, vec)
				if err == nil && !bytes.Equal(data[tc.offset:tc.offset+16], vec.Entries[0].Data) {
					err = fmt.Errorf("incorrect bytes at offset %d", tc.offset)
				}
				result <- err
			}()
			if tc.room > 1 {
				require.NoError(t, <-result, "the read takes its part while the other part is still gated")
				unblock()
				flushPublishers(fs)
				require.Zero(t, heldRoom(fs.server))
				return
			}

			var first int64
			select {
			case first = <-opened:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Equal(t, 1, heldRoom(fs.server))
			unblock()
			require.NoError(t, <-result)
			flushPublishers(fs)
			require.Zero(t, heldRoom(fs.server))
			require.Equal(t, tc.offset, first, "with room for one the read's part must start first")
		})
	}
}

// Overlapping exact reads larger than disk-prefetch-memory-max share one file-backed
// prefetch object (decision 2026-11-23).
func TestExactReadsShareLargeRange(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int64
	}{
		{name: "memory_sized_range", size: 64 << 10},
		{name: "file_sized_range", size: 128<<10 + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			fs, _, data := newPrefetchRangeFS(t, 0, 256<<10)
			fs.diskCache.memoryPrefetchMax = 128 << 10
			<-fs.diskCache.load.done

			// Exact column reads skip the grid. Use distinct start offsets so the
			// identical-request I/O merger leaves deduplication to the range owner.
			started := make(chan struct{}, 2)
			gate := newBlackBoxStorage(fs.server.raw, func(string, int64) bool {
				select {
				case started <- struct{}{}:
				default:
				}
				return true
			})
			fs.server.raw = gate
			unblock := sync.OnceFunc(func() { close(gate.gate) })
			defer unblock()
			read := func(offset, size int64, result chan<- error) {
				vec := &IOVector{FilePath: "object", Policy: ExactColumnsRead,
					Entries: []IOEntry{{Offset: offset, Size: size}}}
				defer vec.Release()
				err := fs.Read(ctx, vec)
				if err == nil && !bytes.Equal(data[offset:offset+size], vec.Entries[0].Data) {
					err = fmt.Errorf("incorrect bytes at offset %d", offset)
				}
				result <- err
			}
			results := make(chan error, 2)
			go read(0, tc.size, results)
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			go read(1, tc.size-1, results)
			// If the second reader opens its own range we have the counterexample.
			// Otherwise, observe it waiting for bytes on the registered range.
			require.Eventually(t, func() bool {
				if _, _, reads := gate.counts("object"); reads == 2 {
					return true
				}
				objects := &fs.diskCache.prefetchObjects
				objects.mu.Lock()
				defer objects.mu.Unlock()
				for _, object := range objects.m[fs.diskCache.objectKey("object")] {
					var waiters int
					if download := object.joinableDownload(); download != nil {
						download.mu.Lock()
						waiters = len(download.waiters)
						download.mu.Unlock()
					}
					if waiters == 2 {
						return true
					}
				}
				return false
			}, 4*time.Second, time.Millisecond)
			unblock()
			for range 2 {
				require.NoError(t, <-results)
			}
			_, _, reads := gate.counts("object")
			require.Equal(t, 1, reads, "overlapping exact reads should share a registered download")
		})
	}
}

// CloseOwnedETL closes a file service GetForETL created for a local path or a path with
// service arguments, and leaves the named service GetForETL returns open.
func TestCloseOwnedETL(t *testing.T) {
	ctx := WithSQLFileAccess(context.Background(), "sys", "moadmin")
	shared := &closeCountingETLFS{name: "etl"}
	services, err := NewFileServices("etl", shared)
	require.NoError(t, err)

	got, _, err := GetForETL(ctx, services, "etl:/a.csv")
	require.NoError(t, err)
	require.Same(t, shared, got)
	CloseOwnedETL(ctx, "etl:/a.csv", got)
	require.Zero(t, shared.closed.Load(), "the named service is shared")

	for _, path := range []string{
		"/tmp/a.csv",
		"s3-opts,endpoint=http://127.0.0.1:1,region=r,bucket=b,key=k,secret=s:/a.csv",
	} {
		owned := &closeCountingETLFS{name: "owned"}
		CloseOwnedETL(ctx, path, owned)
		require.Equal(t, int64(1), owned.closed.Load(), path)
	}

	CloseOwnedETL(ctx, "/tmp/a.csv", nil)
}

// A read with an entry of no bytes neither streams nor caches the whole object.
func TestS3FSZeroSizedEntryReadsNoFullObject(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(ctx) })
	cache.server = newObjectStorageServer(nil, minRequestRoom)
	fs := &S3FS{diskCache: cache, server: cache.server}
	for _, entries := range [][]IOEntry{{{Size: 0}}, {{Size: 1}, {Offset: 1, Size: 0}}} {
		vec := &IOVector{FilePath: "foo/bar", Entries: entries}
		require.False(t, fs.shouldStreamFullObjectToDiskCache(vec))
		require.False(t, fs.willCacheFullObject(vec))
	}
}

func TestBrokenEntryFileIsRemoved(t *testing.T) {
	for _, truncate := range []bool{false, true} {
		t.Run(map[bool]string{false: "control_missing", true: "truncated"}[truncate], func(t *testing.T) {
			fs, storage, data := newPrefetchRangeFS(t, 0, 4096)
			const offset, size = 200, 20
			d := fs.diskCache
			read := func() {
				vec := &IOVector{FilePath: "object", Policy: ExactColumnsRead | SkipMemoryCache,
					Entries: []IOEntry{{Offset: offset, Size: size, Data: make([]byte, size)}}}
				defer vec.Release()
				require.NoError(t, fs.Read(context.Background(), vec))
				require.Equal(t, data[offset:offset+size], vec.Entries[0].Data)
				waitObjectsEnd(d, "object")
				flushPublishers(fs)
			}
			read()
			path := d.pathForIOEntry("object", IOEntry{Offset: offset, Size: size})
			d.files.closeAll()
			if truncate {
				require.NoError(t, os.Truncate(path, size/2))
			} else {
				require.NoError(t, os.Remove(path))
			}
			read()
			read()
			reads := storage.reads.Load()
			read()
			require.Equal(t, reads, storage.reads.Load(), "the entry is cached again")
		})
	}
}

// objectChangedOrGone reports whether err is what a read that a write or delete of its
// object overlapped returns.
func objectChangedOrGone(err error) bool {
	return errors.Is(err, ErrObjectChanged) || moerr.IsMoErrCode(err, moerr.ErrFileNotFound)
}

type shortObjectStorage struct{ ObjectStorage }

func (shortObjectStorage) Stat(context.Context, string) (int64, error) { return 3, nil }

func (shortObjectStorage) Read(_ context.Context, _ string, start, end *int64) (io.ReadCloser, error) {
	const object = "abc"
	if *start >= int64(len(object)) {
		return nil, rangeStatusError{}
	}
	return io.NopCloser(strings.NewReader(object[*start:min(*end, int64(len(object)))])), nil
}

func TestSparseReadPastObjectEndIsUnexpectedEOF(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy Policy
		first  int64
		last   int64
	}{
		{name: "baseline_envelope_descending", first: 8, last: 0},
		{name: "baseline_exact_ascending", policy: ExactColumnsRead, first: 0, last: 8},
		{name: "exact_descending", policy: ExactColumnsRead, first: 8, last: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{
				Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
			}, DisabledCacheConfig, nil, true, false)
			require.NoError(t, err)
			defer fs.Close(ctx)
			fs.server.raw = shortObjectStorage{}
			vec := &IOVector{
				FilePath: "object",
				Policy:   SkipAllCache | tc.policy,
				Entries:  []IOEntry{{Offset: tc.first, Size: 1}, {Offset: tc.last, Size: 1}},
			}
			defer vec.Release()
			err = fs.Read(ctx, vec)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF), "want unexpected EOF, got %T: %v", err, err)
		})
	}
}

type idleTrackingTransport struct {
	idle atomic.Bool
}

func (t *idleTrackingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	t.idle.Store(true)
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
}

func (t *idleTrackingTransport) CloseIdleConnections() {
	t.idle.Store(false)
}

func TestFailedS3FSConstructionClosesTransport(t *testing.T) {
	for _, failCache := range []bool{false, true} {
		name := "baseline_successful_construction_then_close"
		if failCache {
			name = "failed_cache_initialization"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			useTestTransport(t)
			transport := new(idleTrackingTransport)
			httpRoundTripper = transport
			config := DisabledCacheConfig
			config.RemoteCacheEnabled = failCache
			fs, err := NewS3FS(ctx, ObjectStorageArguments{
				Name: "s3", Endpoint: "http://storage.invalid", Region: "us-east-1",
				Bucket: "bucket", KeyID: "key", KeySecret: "secret",
			}, config, nil, false, true)
			if failCache {
				require.ErrorContains(t, err, "query client is nil")
				require.Nil(t, fs)
			} else {
				require.NoError(t, err)
				require.True(t, transport.idle.Load(), "bucket validation must have made an HTTP request")
				fs.Close(ctx)
			}
			require.False(t, transport.idle.Load(), "the per-service transport still owns an idle connection")
		})
	}
}

func TestCloseReleasesIdleConnectionsBeforeCacheDrain(t *testing.T) {
	for _, tc := range []struct {
		name           string
		stallPublisher bool
	}{
		{name: "baseline_publisher_already_drained"},
		{name: "publisher_is_still_draining", stallPublisher: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs, data := newRoomFS(t, 1, []string{"object"}, 16)
			transport := new(idleTrackingTransport)
			transport.idle.Store(true)
			fs.transports.add(transport)

			held, release := holdPublisher(t, fs.diskCache)
			defer release()
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "second",
				Entries: []IOEntry{{Size: int64(len(data)), Data: data}},
			}))
			select {
			case <-held:
			case <-time.After(5 * time.Second):
				t.Fatal("publisher did not reach the gate")
			}
			if !tc.stallPublisher {
				release()
				fs.FlushCache(ctx)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				fs.Close(ctx)
			}()
			defer func() { release(); <-done }()
			phase := (<-chan struct{})(done)
			if tc.stallPublisher {
				phase = fs.diskCache.pub.ctx.Done()
			}
			select {
			case <-phase:
			case <-time.After(5 * time.Second):
				t.Fatal("Close did not reach the cache-drain phase")
			}
			select {
			case <-fs.server.closedCh:
			default:
				t.Fatal("the server must already be closed")
			}
			idleWhenServerClosed := transport.idle.Load()
			release()
			<-done
			require.False(t, transport.idle.Load(), "Close eventually released the idle connection")
			require.False(t, idleWhenServerClosed, "server closed while the transport still held an idle connection")
		})
	}
}

func TestDecoderReadsTheRangeItDecodes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		nestedPath string
	}{
		{name: "baseline_decoder_reads_other_object", nestedPath: "other"},
		{name: "decoder_reads_same_range", nestedPath: "object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
					DisabledCacheConfig, nil, true, false)
				require.NoError(t, err)
				defer fs.Close(ctx)
				for _, path := range []string{"object", "other"} {
					require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Policy: SkipAllCache,
						Entries: []IOEntry{{Size: 1, Data: []byte("x")}},
					}))
				}
				var nestedData []byte
				outer := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads, Entries: []IOEntry{{
					Size: 1,
					ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, src io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
						nestedCtx, cancel := context.WithTimeout(context.Background(), time.Second)
						defer cancel()
						nested := &IOVector{FilePath: tc.nestedPath, Policy: SkipFullFilePreloads, Entries: []IOEntry{{Size: 1}}}
						defer nested.Release()
						if err := fs.Read(nestedCtx, nested); err != nil {
							return nil, err
						}
						nestedData = bytes.Clone(nested.Entries[0].Data)
						return CacheOriginalData.Decode(ctx, src, data, a)
					}},
				}}}
				defer outer.Release()
				require.NoError(t, fs.Read(ctx, outer), "a decoder's nested read must not wait on its own outer read")
				require.Equal(t, "x", string(nestedData))
			})
		})
	}
}

func TestMemoryCacheCallbackCanDeleteItsObject(t *testing.T) {
	for _, tc := range []struct {
		name, deletePath string
	}{
		{"baseline_delete_another_object", "other"},
		{"delete_the_published_object", "object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var fs *S3FS
			var deleteErr error
			var called bool
			deleteDone := make(chan error, 1)
			callback := func(fscache.CacheKey, fscache.Data) {
				called = true
				deleteCtx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				go func() { deleteDone <- fs.Delete(deleteCtx, tc.deletePath) }()
				select {
				case deleteErr = <-deleteDone:
					deleteDone <- deleteErr
				case <-deleteCtx.Done():
					deleteErr = deleteCtx.Err()
				}
			}
			var err error
			fs, err = NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
				DiskCapacity:   ptrTo[toml.ByteSize](0),
				MemoryCapacity: ptrTo[toml.ByteSize](64 << 20),
				CacheCallbacks: CacheCallbacks{
					PostSet:   []CacheCallbackFunc{callback},
					PostEvict: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {}},
				},
			}, nil, false, false)
			require.NoError(t, err)
			defer fs.Close(ctx)
			for _, name := range []string{"object", "other"} {
				require.NoError(t, fs.Write(ctx, IOVector{FilePath: name, Entries: []IOEntry{{Size: 4, Data: []byte("data")}}}))
			}
			entry := IOEntry{Size: 4, ToCacheData: CacheOriginalData}
			vector := &IOVector{FilePath: "object", Entries: []IOEntry{entry}}
			defer vector.Release()
			// The delete may invalidate the read even when the callback's nested call can complete.
			_ = fs.Read(ctx, vector)
			require.True(t, called, "the read published to the memory cache")
			select {
			case <-deleteDone:
			case <-time.After(5 * time.Second):
				t.Fatal("the nested Delete did not unwind after the callback returned")
			}
			require.NoError(t, deleteErr, "the nested Delete must finish while PostSet is running")
		})
	}
}

func TestWriteThroughDoesNotCopyWholeInput(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy Policy
	}{
		{"baseline_upload_only", SkipDiskCacheWrites},
		{"disk_cache_write_through", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const size = 16 << 20
			fs, _, _ := newPrefetchRangeFS(t, 0, 4096)
			fs.server.memoryLimit = 64 << 10
			// Use the disk backend directly so upload staging itself writes the caller's
			// bytes to a file without a full-size allocation.
			fs.server.raw = fs.rawStorage
			data := bytes.Repeat([]byte{1}, size)
			vector := IOVector{FilePath: "write-through", Policy: tc.policy,
				Entries: []IOEntry{{Size: size, Data: data}}}
			ctx := context.Background()
			n := allocated(func() {
				require.NoError(t, fs.Write(ctx, vector))
				flushPublishers(fs)
			})
			require.Less(t, n, uint64(size/2), "a %d-byte Write allocated %d bytes with a %d-byte server budget",
				size, n, fs.server.memoryLimit)
		})
	}
}

// uncomparableReadCloser is a stream whose dynamic value cannot be compared.
type uncomparableReadCloser struct {
	io.ReadCloser
	_ [0]func()
}

func TestCanceledReadKeepsAnExistingOutputStream(t *testing.T) {
	type wrapper struct{ io.ReadCloser }
	for _, tc := range []struct {
		name   string
		output func(io.ReadCloser) io.ReadCloser
	}{
		{"fresh_output", func(io.ReadCloser) io.ReadCloser { return nil }},
		{"existing_output", func(r io.ReadCloser) io.ReadCloser { return r }},
		{"uncomparable_output", func(r io.ReadCloser) io.ReadCloser { return uncomparableReadCloser{ReadCloser: r} }},
		{"uncomparable_inside_output", func(r io.ReadCloser) io.ReadCloser {
			return wrapper{ReadCloser: uncomparableReadCloser{ReadCloser: r}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs, _, data := newPrefetchRangeFS(t, 0, 64)
			fs.server.raw = newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })
			var original io.ReadCloser
			live := &IOVector{FilePath: "object", Policy: SkipAllCache,
				Entries: []IOEntry{{Size: 8, ReadCloserForRead: &original}}}
			require.NoError(t, fs.Read(ctx, live))
			require.NotNil(t, original)
			defer original.Close()

			output := tc.output(original)
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			rejected := &IOVector{FilePath: "object", Policy: SkipAllCache,
				Entries: []IOEntry{{Size: 8, ReadCloserForRead: &output}}}
			require.NotPanics(t, func() {
				require.ErrorIs(t, fs.Read(canceled, rejected), context.Canceled)
			})
			got, err := io.ReadAll(original)
			require.NoError(t, err, "the canceled read must leave the previously delivered stream usable")
			require.Equal(t, data[:8], got)
			require.Nil(t, output, "a failed read leaves its stream slot empty")
		})
	}
}

func writeUncached(ctx context.Context, fs *S3FS, path string, data []byte) error {
	return fs.Write(ctx, IOVector{
		FilePath: path,
		Policy:   SkipAllCache,
		Entries:  []IOEntry{{Size: int64(len(data)), Data: data}},
	})
}

func awaitTransition[T any](t *testing.T, ctx context.Context, done <-chan T) T {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatalf("waiting for test transition: %v", ctx.Err())
		var zero T
		return zero
	}
}

func TestAbandonedReadClosesStream(t *testing.T) {
	for _, tc := range []struct {
		name   string
		goexit bool
	}{
		{name: "writer_returns_error"},
		{name: "writer_calls_goexit", goexit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _, _ := newPrefetchRangeFS(t, 0, 16)
			fs.server.memoryLimit = 1 << 20
			fs.server.raw = newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })

			var stream io.ReadCloser
			var opened *objectStream
			decodeErr := errors.New("unable to decode entry")
			// The streamed entries are read in order: the stream opens before the writer runs.
			vector := &IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{
				{Size: 8, ReadCloserForRead: &stream},
				{Offset: 9, Size: 1, WriterForRead: writerFunc(func([]byte) (int, error) {
					opened = stream.(*objectStream)
					if tc.goexit {
						runtime.Goexit()
					}
					return 0, decodeErr
				})},
			}}
			defer vector.Release()
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				err = fs.Read(context.Background(), vector)
			}()
			<-done
			require.NotNil(t, opened, "the writer ran after the first stream opened")
			defer opened.Close()
			if !tc.goexit {
				require.ErrorIs(t, err, decodeErr)
			}
			opened.mu.Lock()
			closed := opened.closed
			opened.mu.Unlock()
			assert.True(t, closed, "the abandoned read left its stream open")
			assert.Nil(t, stream, "the abandoned read must clear its new output stream")
			assert.Zero(t, heldRoom(fs.server), "the abandoned stream still holds storage room")
			assert.Zero(t, openStreamsInUse(), "the abandoned stream still holds its slot")
		})
	}
}

// writeUncachedObject writes data as the object at path, skipping every cache.
func writeUncachedObject(ctx context.Context, fs *S3FS, path string, data []byte) error {
	return fs.Write(ctx, IOVector{
		FilePath: path,
		Policy:   SkipAllCache,
		Entries:  []IOEntry{{Size: int64(len(data)), Data: data}},
	})
}

func TestMemoryCacheCallbackReadsItsRange(t *testing.T) {
	for _, nestedPath := range []string{"other", "object"} {
		t.Run(nestedPath, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				const policy = SkipFullFilePreloads | SkipMemoryCacheReads
				var fs *S3FS
				var nestedErr error
				var nestedData []byte
				calls := 0
				callback := func(fscache.CacheKey, fscache.Data) {
					calls++
					child, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					nested := &IOVector{FilePath: nestedPath, Policy: policy, Entries: []IOEntry{{Offset: 1, Size: 2}}}
					defer nested.Release()
					nestedErr = fs.Read(child, nested)
					nestedData = bytes.Clone(nested.Entries[0].Data)
				}
				var err error
				fs, err = NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
					DiskCapacity:   ptrTo[toml.ByteSize](0),
					MemoryCapacity: ptrTo[toml.ByteSize](64 << 20),
					CacheCallbacks: CacheCallbacks{PostSet: []CacheCallbackFunc{callback}},
				}, nil, false, false)
				require.NoError(t, err)
				t.Cleanup(func() { fs.Close(ctx) })
				require.NoError(t, writeUncachedObject(ctx, fs, "object", []byte("abcd")))
				require.NoError(t, writeUncachedObject(ctx, fs, "other", []byte("wxyz")))
				storage := newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })
				fs.server.raw = storage
				outer := &IOVector{FilePath: "object", Policy: policy, Entries: []IOEntry{{Offset: 1, Size: 2, ToCacheData: CacheOriginalData}}}
				defer outer.Release()
				require.NoError(t, fs.Read(ctx, outer))
				require.Equal(t, "bc", string(outer.Entries[0].CachedData.Bytes()))
				require.Equal(t, 1, calls)
				_, _, reads := storage.counts(fs.pathToKey(nestedPath))
				assert.NoError(t, nestedErr, "the PostSet callback's nested read must finish while the callback is running, storage reads=%d", reads)
				want := "bc"
				if nestedPath == "other" {
					want = "xy"
				}
				assert.Equal(t, want, string(nestedData))
			})
		})
	}
}

func TestMixedReadRejectsShortWriterEntry(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int64
	}{
		{name: "range_fits", size: 2},
		{name: "range_crosses_eof", size: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _, data := newPrefetchRangeFS(t, 0, 16)
			fs.server.raw = newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })
			fs.diskCache.memoryPrefetchMax = 1
			var writer bytes.Buffer
			vector := &IOVector{
				FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache,
				Entries: []IOEntry{{Offset: 12, Size: 2}, {Offset: 14, Size: tc.size, WriterForRead: &writer}},
			}
			defer vector.Release()
			err := fs.Read(t.Context(), vector)
			require.Equal(t, data[12:14], vector.Entries[0].Data)
			if tc.size == 2 {
				require.NoError(t, err)
				require.Equal(t, data[14:], writer.Bytes())
				return
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF),
				"expected unexpected EOF for a %d-byte writer entry, got %v after delivering %d bytes", tc.size, err, writer.Len())
			require.Empty(t, writer.Bytes())
		})
	}
}

func TestAbandonedReadLeavesPriorStreamOpen(t *testing.T) {
	for _, tc := range []struct {
		name    string
		abandon bool
	}{
		{name: "decoder_returns_error"},
		{name: "decoder_panics", abandon: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			fs, _, data := newPrefetchRangeFS(t, 0, 64)
			fs.server.memoryLimit = 1 << 20
			disk := newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })
			fs.server.raw = disk

			var prior io.ReadCloser
			require.NoError(t, fs.Read(ctx, &IOVector{FilePath: "object", Policy: SkipAllCache,
				Entries: []IOEntry{{Size: 4, ReadCloserForRead: &prior}},
			}))
			defer prior.Close()
			held := openStreamsInUse()

			output := prior
			decodeErr := moerr.NewInternalErrorNoCtx("review decoder failure")
			vector := &IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{
				{Offset: 8, Size: 1, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error) {
					if tc.abandon {
						panic(decodeErr)
					}
					return nil, decodeErr
				}}},
				{Offset: 9, Size: 4, ReadCloserForRead: &output},
			}}
			defer vector.Release()
			if tc.abandon {
				require.PanicsWithValue(t, decodeErr, func() { _ = fs.Read(ctx, vector) })
			} else {
				require.ErrorIs(t, fs.Read(ctx, vector), decodeErr)
			}
			require.Equal(t, held, openStreamsInUse(), "the failed read opened a stream")
			got, err := io.ReadAll(prior)
			require.NoError(t, err)
			require.Equal(t, data[:4], got, "the prior stream remains usable through another reference")
			require.Nil(t, output, "an abandoned read leaves its stream slot empty")
		})
	}
}

func TestMixedReadStreamUsesBudget(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mixed bool
	}{
		{name: "standalone_stream"},
		{name: "stream_after_buffered_entry", mixed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const streamSize = 128 << 10
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			fs, _, data := newPrefetchRangeFS(t, 0, streamSize+1)
			awaitTransition(t, ctx, fs.diskCache.load.done)
			fs.server.memoryLimit = 1
			storage := newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })
			fs.server.raw = storage

			var stream io.ReadCloser
			entry := IOEntry{Offset: 1, Size: streamSize, ReadCloserForRead: &stream}
			vector := &IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{entry}}
			var first [1]byte
			if tc.mixed {
				vector.Entries = []IOEntry{{Size: 1, Data: first[:]}, entry}
			}
			defer vector.Release()
			require.NoError(t, fs.Read(ctx, vector))
			require.NotNil(t, stream)
			defer stream.Close()
			if tc.mixed {
				require.Equal(t, data[:1], first[:])
			}
			vector.Release()

			got, err := io.ReadAll(stream)
			require.NoError(t, err)
			require.True(t, bytes.Equal(data[1:], got), "the stream returned the wrong bytes")
			require.NoError(t, stream.Close())
			require.Zero(t, fs.server.memoryInUse())
		})
	}
}

func TestDiskCacheHitStreamHoldsCacheFile(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fs, counting, data := newPrefetchRangeFS(t, 0, 64)
	warm := &IOVector{FilePath: "object", Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: 8, Size: 16}}}
	require.NoError(t, fs.Read(ctx, warm))
	warm.Release()
	fs.FlushCache(ctx)
	setOpenStreamLimit(t, 1)
	before := counting.reads.Load()

	var stream io.ReadCloser
	vector := &IOVector{FilePath: "object", Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: 10, Size: 8, ReadCloserForRead: &stream}}}
	require.NoError(t, fs.Read(ctx, vector))
	require.Equal(t, before, counting.reads.Load(), "the stream is served from the disk cache")
	require.Zero(t, openStreamsInUse(), "a stream served from the disk cache holds a slot")
	var other io.ReadCloser
	require.NoError(t, fs.Read(ctx, &IOVector{FilePath: "object", Policy: SkipAllCache,
		Entries: []IOEntry{{Offset: 40, Size: 8, ReadCloserForRead: &other}}}), "the one slot is free")
	require.Equal(t, int64(1), openStreamsInUse())
	require.NoError(t, other.Close())
	require.Nil(t, vector.Entries[0].Data, "the stream reads the cache file, not a copy")
	require.Zero(t, fs.server.memoryInUse())

	require.NoError(t, fs.Delete(ctx, "object"))
	fs.FlushCache(ctx)
	got, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.Equal(t, data[10:18], got, "an open stream keeps the bytes of the file it holds")
	require.NoError(t, stream.Close())
	vector.Release()
}

// TestWholeReadOfSmallObjects reads small objects whole, cold and from the cache, on the
// disk backend and on MinIO when it is installed: every size reads its bytes, and an empty
// object fails with the same error on both, as on the disk backend of main.
func TestWholeReadOfSmallObjects(t *testing.T) {
	backends := map[string]ObjectStorageArguments{
		"disk": {Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
	}
	if cmd, err := startMinio(t.TempDir()); err == nil && cmd != nil {
		t.Cleanup(func() { stopMinio(cmd) })
		backends["minio"] = ObjectStorageArguments{Name: "s3", Endpoint: "http://localhost:9007", Region: "us-east-1",
			Bucket: "test", KeyID: "minioadmin", KeySecret: "minioadmin", IsMinio: true,
			KeyPrefix: fmt.Sprintf("small-%d", time.Now().UnixNano())}
	}
	splitMin := toml.ByteSize(1 << 20)
	for name, args := range backends {
		for _, size := range []int{0, 1, 1 << 10, 1 << 20, 2 << 20, 3<<20 + 7} {
			for _, how := range []string{"read", "prefetch_file"} {
				t.Run(fmt.Sprintf("%s/%d/%s", name, size, how), func(t *testing.T) {
					ctx := context.Background()
					a := args
					a.KeyPrefix = fmt.Sprintf("%s-%d-%s", args.KeyPrefix, size, how)
					fs, err := NewS3FS(ctx, a, CacheConfig{DiskPath: ptrTo(t.TempDir()),
						DiskCapacity: ptrTo[toml.ByteSize](64 << 20), MemoryCapacity: ptrTo[toml.ByteSize](0),
						DiskPrefetchObjectSplitMin: &splitMin}, nil, false, true)
					require.NoError(t, err)
					defer fs.Close(ctx)
					data := make([]byte, size)
					for i := range data {
						data[i] = byte(i % 251)
					}
					require.NoError(t, fs.Write(ctx, IOVector{FilePath: "obj", Policy: SkipAllCache,
						Entries: []IOEntry{{Size: int64(size), Data: data}}}))
					if how == "prefetch_file" {
						require.NoError(t, fs.PrefetchFile(ctx, "obj"))
					}
					for i := 0; i < 2; i++ {
						vec := &IOVector{FilePath: "obj", Entries: []IOEntry{{Offset: 0, Size: -1}}}
						err := fs.Read(ctx, vec)
						if size == 0 {
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrEmptyRange), "read %d of an empty object: %v", i, err)
							continue
						}
						require.NoError(t, err, "read %d", i)
						require.Equal(t, data, vec.Entries[0].Data, "read %d", i)
						vec.Release()
						fs.FlushCache(ctx)
					}
				})
			}
		}
	}
}

// partRecordingStorage records the ranges read of its ObjectStorage and the bytes their bodies
// gave. With noSize it tells no object size and answers a range past the object's end
// with "range not satisfiable", as MinIO does.
type partRecordingStorage struct {
	ObjectStorage
	noSize    bool
	delivered atomic.Int64

	mu     sync.Mutex
	ranges [][2]int64
}

func (p *partRecordingStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	end := int64(-1)
	if max != nil {
		end = *max
	}
	p.mu.Lock()
	p.ranges = append(p.ranges, [2]int64{*min, end})
	p.mu.Unlock()
	if p.noSize {
		size, err := p.ObjectStorage.Stat(ctx, key)
		if err != nil {
			return nil, err
		}
		if *min >= size && size > 0 {
			return nil, minio.ErrorResponse{StatusCode: http.StatusRequestedRangeNotSatisfiable, Code: "InvalidRange"}
		}
		ctx = context.WithValue(ctx, objectSizeKey{}, struct{}{})
	}
	r, err := p.ObjectStorage.Read(ctx, key, min, max)
	if err != nil {
		return nil, err
	}
	return &readCloser{
		r: readerFunc(func(b []byte) (int, error) {
			n, err := r.Read(b)
			p.delivered.Add(int64(n))
			return n, err
		}),
		closeFunc: r.Close,
	}, nil
}

func (p *partRecordingStorage) reads() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.ranges)
}

// newStreamPartFS returns an S3FS on a disk object storage whose reads p records, with an
// object of each size named by it.
func newStreamPartFS(t *testing.T, sizes ...int) (*S3FS, *partRecordingStorage, map[int][]byte) {
	fs, _ := newRoomFS(t, 64, nil, 0)
	objects := make(map[int][]byte)
	for _, size := range sizes {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i*7 + i/1021)
		}
		objects[size] = data
		require.NoError(t, fs.Write(context.Background(), IOVector{FilePath: strconv.Itoa(size),
			Entries: []IOEntry{{Size: int64(size), Data: data}}, Policy: SkipAllCache}))
	}
	p := &partRecordingStorage{ObjectStorage: fs.server.raw}
	fs.server.raw, fs.streams = p, p
	return fs, p, objects
}

// One read with several stream entries, of ReadCloserForRead and WriterForRead, reads them
// all, beside an entry that does not stream, cached or not, and cached ones take no slot;
// one with more than the open stream limit fails with invalid input before it reads
// anything.
func TestReadSeveralStreamEntries(t *testing.T) {
	setOpenStreamLimit(t, 4)
	fs, p, objects := newStreamPartFS(t, 64<<10)
	name := strconv.Itoa(64 << 10)
	data := objects[64<<10]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("cached=%v", cached), func(t *testing.T) {
			var policy Policy = SkipAllCache
			if cached {
				policy = SkipMemoryCache
				warm := &IOVector{FilePath: name, Policy: policy, Entries: []IOEntry{{Size: 1}, {Offset: 1, Size: 100}, {Offset: 101, Size: 100}, {Offset: 201, Size: 100}}}
				require.NoError(t, fs.Read(ctx, warm))
				warm.Release()
				waitFillsIdle(t, fs.diskCache)
				// Cache hits take no slot: the read needs none while all are held.
				require.NoError(t, openStreams.acquire(ctx, 4))
				defer openStreams.release(4)
			}
			var r1, r2 io.ReadCloser
			var w bytes.Buffer
			var first [1]byte
			vector := IOVector{FilePath: name, Policy: policy, Entries: []IOEntry{
				{Size: 1, Data: first[:]},
				{Offset: 1, Size: 100, ReadCloserForRead: &r1},
				{Offset: 101, Size: 100, WriterForRead: &w},
				{Offset: 201, Size: 100, ReadCloserForRead: &r2},
			}}
			require.NoError(t, fs.Read(ctx, &vector))
			defer vector.Release()
			require.Equal(t, data[:1], first[:])
			require.Equal(t, data[101:201], w.Bytes())
			for i, r := range []io.ReadCloser{r1, r2} {
				got, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, data[1+200*i:101+200*i], got)
				require.NoError(t, r.Close())
			}
			if !cached {
				require.Zero(t, openStreamsInUse())
			}
		})
	}
	require.Zero(t, openStreamsInUse())
	reads := p.reads()
	var w bytes.Buffer
	entries := make([]IOEntry, 5)
	for i := range entries {
		entries[i] = IOEntry{Offset: int64(i), Size: 1, WriterForRead: &w}
	}
	err := fs.Read(ctx, &IOVector{FilePath: name, Policy: SkipAllCache, Entries: entries})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
	require.Zero(t, w.Len())
	require.Equal(t, reads, p.reads(), "a rejected read made a request")
	require.Zero(t, openStreamsInUse())
}

// A read of two stream entries takes their slots at once: with one of two slots held by
// an open stream, it waits holding none, so a read of one stream entry after it is
// granted first only after it, and it reads once the open stream closes. A read whose
// second stream fails to open closes the first and frees every slot.
func TestReadSeveralStreamsTakeSlotsAtOnce(t *testing.T) {
	setOpenStreamLimit(t, 2)
	fs, p, objects := newStreamPartFS(t, 64<<10)
	name := strconv.Itoa(64 << 10)
	data := objects[64<<10]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var held io.ReadCloser
	require.NoError(t, fs.Read(ctx, &IOVector{FilePath: name, Policy: SkipAllCache,
		Entries: []IOEntry{{Offset: 0, Size: 10, ReadCloserForRead: &held}}}))
	require.Equal(t, int64(1), openStreamsInUse())

	var r1, r2 io.ReadCloser
	both := make(chan error, 1)
	go func() {
		both <- fs.Read(ctx, &IOVector{FilePath: name, Policy: SkipAllCache, Entries: []IOEntry{
			{Offset: 1, Size: 100, ReadCloserForRead: &r1}, {Offset: 101, Size: 100, ReadCloserForRead: &r2}}})
	}()
	require.Eventually(t, func() bool {
		openStreams.mu.Lock()
		defer openStreams.mu.Unlock()
		return len(openStreams.waiters) == 1
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, int64(1), openStreamsInUse(), "a read of two streams took a slot while waiting")

	var r3 io.ReadCloser
	one := make(chan error, 1)
	go func() {
		one <- fs.Read(ctx, &IOVector{FilePath: name, Policy: SkipAllCache,
			Entries: []IOEntry{{Offset: 300, Size: 10, ReadCloserForRead: &r3}}})
	}()
	require.Eventually(t, func() bool {
		openStreams.mu.Lock()
		defer openStreams.mu.Unlock()
		return len(openStreams.waiters) == 2
	}, 5*time.Second, time.Millisecond)

	require.NoError(t, held.Close())
	require.NoError(t, <-both)
	for i, r := range []io.ReadCloser{r1, r2} {
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, data[1+100*i:101+100*i], got)
		require.NoError(t, r.Close())
	}
	require.NoError(t, <-one)
	require.NoError(t, r3.Close())
	require.Zero(t, openStreamsInUse())

	fs.streams = &failAtStorage{ObjectStorage: p, failStart: 101}
	r1, r2 = nil, nil
	err := fs.Read(ctx, &IOVector{FilePath: name, Policy: SkipAllCache, Entries: []IOEntry{
		{Offset: 1, Size: 100, ReadCloserForRead: &r1}, {Offset: 101, Size: 100, ReadCloserForRead: &r2}}})
	require.ErrorIs(t, err, errFailAt)
	require.Nil(t, r2)
	require.Zero(t, openStreamsInUse())
}

var errFailAt = moerr.NewInternalErrorNoCtx("read fails at its start")

// failAtStorage fails the reads of its ObjectStorage that start at failStart.
type failAtStorage struct {
	ObjectStorage
	failStart int64
}

func (f *failAtStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	if min != nil && *min == f.failStart {
		return nil, errFailAt
	}
	return f.ObjectStorage.Read(ctx, key, min, max)
}

// partGateStorage is object storage whose range reads it records in the order they open,
// and whose bodies give no byte until the test releases their key and start, unless free
// is set, and then after delay.
type partGateStorage struct {
	ObjectStorage
	free  bool
	delay time.Duration

	mu     sync.Mutex
	gates  map[string]chan struct{}
	opens  []partOpen
	closed map[string]bool
	open   int
	most   int
}

// partOpen is a range read of a partGateStorage once open, with its context and the
// class of the room it runs in.
type partOpen struct {
	key   string
	start int64
	ctx   context.Context
	class requestClass
}

func (g *partGateStorage) gateLocked(key string, start int64) chan struct{} {
	k := fmt.Sprintf("%s@%d", key, start)
	if g.gates == nil {
		g.gates = make(map[string]chan struct{})
	}
	c, ok := g.gates[k]
	if !ok {
		c = make(chan struct{})
		if g.free {
			close(c)
		}
		g.gates[k] = c
	}
	return c
}

func (g *partGateStorage) Read(ctx context.Context, key string, lo, hi *int64) (io.ReadCloser, error) {
	r, err := g.ObjectStorage.Read(ctx, key, lo, hi)
	if err != nil {
		return nil, err
	}
	start := *lo
	class := requestClassOf(ctx)
	if room, ok := ctx.Value(requestKey{}).(*requestRoom); ok {
		room.mu.Lock()
		class = room.class
		room.mu.Unlock()
	}
	time.Sleep(g.delay)
	g.mu.Lock()
	gate := g.gateLocked(key, start)
	g.opens = append(g.opens, partOpen{key: key, start: start, ctx: ctx, class: class})
	g.open++
	g.most = max(g.most, g.open)
	g.mu.Unlock()
	var once sync.Once
	return &readCloser{
		r: readerFunc(func(b []byte) (int, error) {
			select {
			case <-gate:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
			return r.Read(b)
		}),
		closeFunc: func() error {
			once.Do(func() {
				g.mu.Lock()
				g.open--
				if g.closed == nil {
					g.closed = make(map[string]bool)
				}
				g.closed[fmt.Sprintf("%s@%d", key, start)] = true
				g.mu.Unlock()
			})
			return r.Close()
		},
	}, nil
}

// releaseAll releases every body, also of the reads that open later.
func (g *partGateStorage) releaseAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.free = true
	for _, c := range g.gates {
		select {
		case <-c:
		default:
			close(c)
		}
	}
}

// running returns the bodies open.
func (g *partGateStorage) running() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.open
}

// opened returns the reads open so far, in order.
func (g *partGateStorage) opened() []partOpen {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.opens)
}

// setOpenStreamLimit sets the most open streams of object storage in the process until t
// ends, once none is open.
func setOpenStreamLimit(t *testing.T, n int64) {
	requireNoOpenStreams(t)
	prev := openStreamLimit.Load()
	openStreamLimit.Store(n)
	t.Cleanup(func() {
		openStreamLimit.Store(prev)
		openStreams.mu.Lock()
		openStreams.grantLocked()
		openStreams.mu.Unlock()
	})
}

// openStreamsInUse returns the open streams of object storage in the process.
func openStreamsInUse() int64 { return openStreams.inUse() }

// requireNoOpenStreams waits until no stream of object storage is open, collecting the
// streams no one holds.
func requireNoOpenStreams(t *testing.T) {
	require.Eventually(t, func() bool {
		runtime.GC()
		return openStreamsInUse() == 0
	}, 5*time.Second, 10*time.Millisecond, "open streams: %d", openStreamsInUse())
}

// openStreamAsync opens the stream of the whole object name of fs under ctx and sends it,
// or the error, on the channels returned.
func openStreamAsync(ctx context.Context, fs *S3FS, name string) (<-chan io.ReadCloser, <-chan error) {
	streams, errs := make(chan io.ReadCloser, 1), make(chan error, 1)
	go func() {
		var r io.ReadCloser
		err := fs.Read(ctx, &IOVector{FilePath: name, Policy: SkipAllCache, Entries: []IOEntry{{Size: -1, ReadCloserForRead: &r}}})
		if err != nil {
			errs <- err
			return
		}
		streams <- r
	}()
	return streams, errs
}

// awaitStream returns the stream opened on streams, failing t on an error or after 5s.
func awaitStream(t *testing.T, streams <-chan io.ReadCloser, errs <-chan error, msg string) io.ReadCloser {
	select {
	case r := <-streams:
		return r
	case err := <-errs:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
	}
	return nil
}

// Open streams of object storage are capped per process: with a limit of 3, three open
// unread streams of two file services hold every slot; a fourth open waits, holding no
// room and making no request, and does not fail, while an ordinary read of either file
// service completes; a stream read to its end frees its slot for the fourth, and a closed
// one for a fifth. Each stream is one request of the object storage of streams, none of
// the server. Every stream reads its bytes whole, and no slot is held once they close.
func TestOpenStreamsCappedAcrossFileServices(t *testing.T) {
	const size = 64 << 10
	setOpenStreamLimit(t, 3)
	ctx := context.Background()
	fs1, p1, objects := newStreamPartFS(t, size)
	fs2, p2, _ := newStreamPartFS(t, size)
	streams1, streams2 := &partRecordingStorage{ObjectStorage: p1.ObjectStorage}, &partRecordingStorage{ObjectStorage: p2.ObjectStorage}
	fs1.streams, fs2.streams = streams1, streams2
	name := strconv.Itoa(size)
	data := objects[size]
	streams := []io.ReadCloser{openStream(t, ctx, fs1, name, 0, -1), openStream(t, ctx, fs1, name, 0, -1),
		openStream(t, ctx, fs2, name, 0, -1)}
	defer func() {
		for _, r := range streams {
			_ = r.Close()
		}
	}()
	require.Equal(t, 2, streams1.reads())
	require.Equal(t, 1, streams2.reads())
	fourth, fourthErrs := openStreamAsync(ctx, fs2, name)
	require.Never(t, func() bool { return len(fourth)+len(fourthErrs) > 0 }, 200*time.Millisecond, 5*time.Millisecond,
		"a fourth stream opened past the open stream limit")
	require.Equal(t, int64(3), openStreamsInUse())
	require.Equal(t, 1, streams2.reads(), "a wait for an open stream slot made a request")
	require.Zero(t, heldRoom(fs1.server), "a wait for an open stream slot holds room")
	require.Zero(t, heldRoom(fs2.server), "a wait for an open stream slot holds room")
	for _, fs := range []*S3FS{fs1, fs2} {
		rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		vec := &IOVector{FilePath: name, Policy: SkipAllCache, Entries: []IOEntry{{Offset: 7, Size: 100}}}
		require.NoError(t, fs.Read(rctx, vec), "an ordinary read waited on open streams")
		require.Equal(t, data[7:107], vec.Entries[0].Data)
		cancel()
	}
	require.Zero(t, p1.reads()+p2.reads()-2, "a stream read through the server")
	got, err := io.ReadAll(streams[0])
	require.NoError(t, err)
	require.Equal(t, data, got)
	streams = append(streams, awaitStream(t, fourth, fourthErrs, "the fourth stream did not open once a stream ended"))
	fifth, fifthErrs := openStreamAsync(ctx, fs1, name)
	require.Never(t, func() bool { return len(fifth)+len(fifthErrs) > 0 }, 100*time.Millisecond, 5*time.Millisecond)
	require.NoError(t, streams[1].Close())
	streams = append(streams, awaitStream(t, fifth, fifthErrs, "the fifth stream did not open once a stream closed"))
	for _, r := range streams[2:] {
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, data, got)
		require.LessOrEqual(t, openStreamsInUse(), int64(3))
		require.NoError(t, r.Close())
	}
	require.NoError(t, streams[0].Close())
	require.Zero(t, openStreamsInUse())
	require.Equal(t, 5, streams1.reads()+streams2.reads(), "a stream is one request")
	require.Zero(t, heldRoom(fs1.server))
	require.Zero(t, heldRoom(fs2.server))
}

// failingBodyStorage gives bodies that fail after their first n bytes.
type failingBodyStorage struct {
	ObjectStorage
	n int64
}

func (s failingBodyStorage) Read(ctx context.Context, key string, lo, hi *int64) (io.ReadCloser, error) {
	r, err := s.ObjectStorage.Read(ctx, key, lo, hi)
	if err != nil {
		return nil, err
	}
	return &readCloser{r: io.MultiReader(io.LimitReader(r, s.n), iotest.ErrReader(moerr.NewInternalErrorNoCtx("body failed"))),
		closeFunc: r.Close}, nil
}

// A stream frees its open stream slot, and closes its body, once on every path: read to
// its end, before its Close; closed with its body open; dropped by its caller unclosed; an
// open of a missing object; a body that fails, before its Close; and an open canceled
// while it waits for a slot, which fails with the cancel and holds no room and no body
// meanwhile.
func TestOpenStreamSlotReleasedOnEveryPath(t *testing.T) {
	const size = 64 << 10
	ctx := context.Background()
	name := strconv.Itoa(size)
	setup := func(t *testing.T, limit int64) (*S3FS, *partGateStorage, []byte) {
		setOpenStreamLimit(t, limit)
		fs, p, objects := newStreamPartFS(t, size)
		g := &partGateStorage{ObjectStorage: p}
		fs.streams = g
		return fs, g, objects[size]
	}
	t.Run("read to its end", func(t *testing.T) {
		fs, g, data := setup(t, 2)
		g.releaseAll()
		r := openStream(t, ctx, fs, name, 0, -1)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, data, got)
		require.Zero(t, openStreamsInUse(), "a stream read to its end holds its slot")
		require.Zero(t, g.running(), "a stream read to its end holds its body")
		_, err = r.Read(make([]byte, 1))
		require.Equal(t, io.EOF, err)
		require.NoError(t, r.Close())
		require.Zero(t, openStreamsInUse())
	})
	t.Run("close with its body open", func(t *testing.T) {
		fs, g, _ := setup(t, 2)
		r := openStream(t, ctx, fs, name, 0, -1)
		require.Equal(t, int64(1), openStreamsInUse())
		require.Equal(t, 1, g.running())
		require.NoError(t, r.Close())
		require.Zero(t, openStreamsInUse())
		require.Zero(t, g.running())
		require.NoError(t, r.Close())
		_, err := r.Read(make([]byte, 1))
		require.ErrorIs(t, err, os.ErrClosed)
		require.Zero(t, openStreamsInUse())
	})
	t.Run("dropped unclosed", func(t *testing.T) {
		fs, g, _ := setup(t, 2)
		func() {
			r := openStream(t, ctx, fs, name, 0, -1)
			require.Equal(t, int64(1), openStreamsInUse())
			_ = r
		}()
		requireNoOpenStreams(t)
		require.Zero(t, g.running(), "a dropped stream holds its body")
	})
	t.Run("open of a missing object", func(t *testing.T) {
		fs, g, _ := setup(t, 1)
		g.releaseAll()
		var r io.ReadCloser
		err := fs.Read(ctx, &IOVector{FilePath: "missing", Policy: SkipAllCache, Entries: []IOEntry{{Size: -1, ReadCloserForRead: &r}}})
		require.Error(t, err)
		require.Nil(t, r)
		require.Zero(t, openStreamsInUse())
	})
	t.Run("a body fails", func(t *testing.T) {
		fs, g, data := setup(t, 2)
		g.releaseAll()
		fs.streams = failingBodyStorage{ObjectStorage: g, n: size / 2}
		r := openStream(t, ctx, fs, name, 0, -1)
		got, err := io.ReadAll(r)
		require.Error(t, err)
		require.Equal(t, data[:size/2], got)
		require.Zero(t, openStreamsInUse(), "a failed stream holds its slot")
		require.Zero(t, g.running(), "a failed stream holds its body")
		_, again := r.Read(make([]byte, 1))
		require.Equal(t, err, again)
		require.NoError(t, r.Close())
		require.Zero(t, openStreamsInUse())
	})
	t.Run("cancel while waiting for a slot", func(t *testing.T) {
		fs, g, _ := setup(t, 1)
		g.releaseAll()
		held := openStream(t, ctx, fs, name, 0, -1)
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		streams, errs := openStreamAsync(cctx, fs, name)
		require.Never(t, func() bool { return len(streams)+len(errs) > 0 }, 100*time.Millisecond, 5*time.Millisecond)
		require.Zero(t, heldRoom(fs.server), "a wait for an open stream slot holds room")
		require.Len(t, g.opened(), 1, "a wait for an open stream slot made a request")
		cancel()
		select {
		case err := <-errs:
			require.ErrorIs(t, err, context.Canceled)
		case r := <-streams:
			_ = r.Close()
			t.Fatal("a canceled stream opened")
		case <-time.After(5 * time.Second):
			t.Fatal("a canceled wait for an open stream slot did not end")
		}
		require.Equal(t, int64(1), openStreamsInUse())
		require.Len(t, g.opened(), 1)
		require.NoError(t, held.Close())
		require.Zero(t, openStreamsInUse())
		require.Zero(t, heldRoom(fs.server))
	})
}

// Fault injection on the open stream limit, with a limit of 1: opens whose contexts end
// while waiting, reads to the end racing their Close, and reads after a cancel followed
// by Close leave no slot held, no body open and no room held, and a later stream reads
// whole.
func TestOpenStreamSlotRaces(t *testing.T) {
	const size = 64 << 10
	name := strconv.Itoa(size)
	setOpenStreamLimit(t, 1)
	fs, p, objects := newStreamPartFS(t, size)
	g := &partGateStorage{ObjectStorage: p, free: true, delay: 100 * time.Microsecond}
	fs.streams = g
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i+1)*time.Millisecond)
			defer cancel()
			var r io.ReadCloser
			if err := fs.Read(ctx, &IOVector{FilePath: name, Policy: SkipAllCache,
				Entries: []IOEntry{{Size: -1, ReadCloserForRead: &r}}}); err != nil {
				return
			}
			switch i % 3 {
			case 0:
				b := make([]byte, 1000)
				for k := 0; k < i; k++ {
					if _, err := r.Read(b); err != nil {
						break
					}
				}
				assert.NoError(t, r.Close())
			case 1:
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, _ = io.Copy(io.Discard, r)
				}()
				_ = r.Close()
				<-done
			case 2:
				cancel()
				_, _ = io.Copy(io.Discard, r)
				_ = r.Close()
			}
		}()
	}
	wg.Wait()
	require.Zero(t, openStreamsInUse())
	require.Zero(t, g.running())
	require.Zero(t, heldRoom(fs.server))
	r := openStream(t, context.Background(), fs, name, 0, -1)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, objects[size], got)
	require.NoError(t, r.Close())
	require.Zero(t, openStreamsInUse())
}

// A read of the cache path proceeds while every open stream slot is held by a stream whose
// body is open and unread: the streams hold no room of the server, and none of its
// connections. With a max-conns-per-host of 64 and as many open streams, on object
// storage over HTTP, a range read of another object completes.
func TestCacheReadWhileStreamsHeldOpen(t *testing.T) {
	const limit = 64
	setOpenStreamLimit(t, limit)
	release := make(chan struct{})
	releaseBodies := sync.OnceFunc(func() { close(release) })
	var bodies atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const object = "0123456789"
		var lo, hi int
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &lo, &hi); err != nil {
			hi = len(object) - 1
		}
		hi = min(hi, len(object)-1)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", lo, hi, len(object)))
		w.Header().Set("Content-Length", strconv.Itoa(hi-lo+1))
		w.WriteHeader(http.StatusPartialContent)
		if strings.HasSuffix(r.URL.Path, "/stream") {
			bodies.Add(1)
			defer bodies.Add(-1)
			_, _ = io.WriteString(w, object[lo:lo+1])
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, object[lo+1:hi+1])
			return
		}
		_, _ = io.WriteString(w, object[lo:hi+1])
	}))
	defer srv.Close()
	defer releaseBodies()
	ctx := context.Background()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: srv.URL, Bucket: "bucket", Region: "us-east-1",
		KeyID: "id", KeySecret: "secret", NoBucketValidation: true, MaxConnsPerHost: limit}, DisabledCacheConfig, nil, true, true)
	require.NoError(t, err)
	defer fs.Close(ctx)
	require.Equal(t, limit, fs.server.capacity)
	streams := make([]io.ReadCloser, limit)
	defer func() {
		releaseBodies()
		for _, r := range streams {
			if r != nil {
				_ = r.Close()
			}
		}
	}()
	for i := range streams {
		streams[i] = openStream(t, ctx, fs, "stream", 0, -1)
	}
	require.Eventually(t, func() bool { return bodies.Load() == limit }, 5*time.Second, time.Millisecond)
	require.Equal(t, int64(limit), openStreamsInUse())
	require.Zero(t, heldRoom(fs.server), "an open stream holds room")
	finishes(t, func() {
		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		vec := &IOVector{FilePath: "data", Policy: SkipAllCache, Entries: []IOEntry{{Offset: 2, Size: 3}}}
		require.NoError(t, fs.Read(rctx, vec), "a read of the cache path waited on open streams")
		require.Equal(t, "234", string(vec.Entries[0].Data))
		vec.Release()
	})
	releaseBodies()
	for i, r := range streams {
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, "0123456789", string(got))
		require.NoError(t, r.Close())
		streams[i] = nil
	}
	require.Zero(t, openStreamsInUse())
}

// sizedTestTransport is a transport of conns connections to each host that counts its
// requests and answers them with 403 Forbidden.
type sizedTestTransport struct {
	conns    int
	requests atomic.Int64
}

func (t *sizedTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.requests.Add(1)
	return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
}

// The object storage of streams shares the client credentials of the server's storage:
// on every HTTP backend it has a transport of its own, with the open stream limit as its
// connections to each host, and the server's has the room of the server; on the disk
// backend it is the server's storage.
func TestStreamsHaveObjectStorageOfTheirOwn(t *testing.T) {
	const limit = 96
	setOpenStreamLimit(t, limit)
	prev := newHTTPTransport
	newHTTPTransport = func(n int) http.RoundTripper { return &sizedTestTransport{conns: n} }
	t.Cleanup(func() { newHTTPTransport = prev })
	ctx := context.Background()
	for name, args := range map[string]ObjectStorageArguments{
		"aws":    {Endpoint: "http://127.0.0.1:1", Region: "us-east-1"},
		"minio":  {Endpoint: "http://127.0.0.1:1", Region: "us-east-1", IsMinio: true},
		"qcloud": {Endpoint: "https://cos.ap-guangzhou.myqcloud.com", Region: "ap-guangzhou", Bucket: "bucket-1250000000"},
		"aliyun": {Endpoint: "https://oss-cn-hangzhou.aliyuncs.com", Region: "cn-hangzhou"},
		"disk":   {Endpoint: "disk", Bucket: t.TempDir()},
	} {
		t.Run(name, func(t *testing.T) {
			args.Name, args.KeyID, args.KeySecret, args.NoBucketValidation = "s3", "id", "secret", true
			args.Bucket = cmp.Or(args.Bucket, "bucket")
			args.MaxConnsPerHost = minRequestRoom
			fs, err := NewS3FS(ctx, args, DisabledCacheConfig, nil, true, true)
			require.NoError(t, err)
			defer fs.Close(ctx)
			require.IsType(t, fs.rawStorage, fs.streams)
			var server, streams http.RoundTripper
			switch raw := fs.rawStorage.(type) {
			case *diskObjectStorage:
				require.Same(t, raw, fs.streams)
				return
			case *AwsSDKv2:
				s := fs.streams.(*AwsSDKv2)
				require.Same(t, raw.client, s.client, "streams share the client and its credentials")
				require.Nil(t, raw.readClient)
				server = raw.client.Options().HTTPClient.(*http.Client).Transport
				streams = s.readClient.Transport
			case *MinioSDK:
				s := fs.streams.(*MinioSDK)
				require.Same(t, raw.options.Creds, s.options.Creds)
				require.NotSame(t, raw.client, s.client)
				server, streams = raw.options.Transport, s.options.Transport
			case *AliyunSDK:
				s := fs.streams.(*AliyunSDK)
				require.NotNil(t, raw.credentialsProvider)
				require.Same(t, raw.credentialsProvider, s.credentialsProvider)
				require.Same(t, raw.credentialsProvider, s.bucket.Client.Config.CredentialsProvider)
				server, streams = raw.bucket.Client.HTTPClient.Transport, s.bucket.Client.HTTPClient.Transport
			case *QCloudSDK:
				s := fs.streams.(*QCloudSDK)
				id, secret, token := raw.auth.GetCredential()
				streamID, streamSecret, streamToken := s.auth.GetCredential()
				require.Equal(t, []string{"id", "secret", ""}, []string{id, secret, token})
				require.Equal(t, []string{id, secret, token}, []string{streamID, streamSecret, streamToken})
				require.Same(t, raw.baseURL, s.baseURL)
				server, streams = raw.auth.Transport, s.auth.Transport
			default:
				t.Fatalf("unexpected storage %T", raw)
			}
			require.NotSame(t, server, streams, "the client of streams has a transport of its own")
			require.Equal(t, fs.server.capacity, server.(*sizedTestTransport).conns)
			require.Equal(t, limit, streams.(*sizedTestTransport).conns)
			require.Contains(t, fs.transports.transports, server)
			require.Contains(t, fs.transports.transports, streams)
			r, err := fs.streams.Read(ctx, "key", ptrTo[int64](0), ptrTo[int64](1))
			if err == nil {
				_, err = io.ReadAll(r)
				r.Close()
			}
			require.Error(t, err)
			require.Positive(t, streams.(*sizedTestTransport).requests.Load())
			require.Zero(t, server.(*sizedTestTransport).requests.Load())
		})
	}
}

type schemeRecorder struct {
	conns   int
	mu      sync.Mutex
	schemes []string
}

func (t *schemeRecorder) RoundTrip(r *http.Request) (*http.Response, error) {
	t.mu.Lock()
	t.schemes = append(t.schemes, r.URL.Scheme+"://"+r.URL.Host)
	t.mu.Unlock()
	return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
}

func TestStreamsUseTheServersEndpoint(t *testing.T) {
	const limit = 96
	setOpenStreamLimit(t, limit)
	var mu sync.Mutex
	var recs []*schemeRecorder
	prev := newHTTPTransport
	newHTTPTransport = func(n int) http.RoundTripper {
		r := &schemeRecorder{conns: n}
		mu.Lock()
		recs = append(recs, r)
		mu.Unlock()
		return r
	}
	t.Cleanup(func() { newHTTPTransport = prev })
	ctx := context.Background()
	for _, ep := range []string{"https://oss-cn-hangzhou.aliyuncs.com", "oss-cn-hangzhou.aliyuncs.com"} {
		t.Run(ep, func(t *testing.T) {
			mu.Lock()
			recs = nil
			mu.Unlock()
			args := ObjectStorageArguments{Name: "s3", Endpoint: ep, Region: "cn-hangzhou", Bucket: "bucket",
				KeyID: "id", KeySecret: "secret", NoBucketValidation: true, MaxConnsPerHost: minRequestRoom}
			fs, err := NewS3FS(ctx, args, DisabledCacheConfig, nil, true, true)
			require.NoError(t, err)
			defer fs.Close(ctx)
			if r, err := fs.rawStorage.Read(ctx, "key", ptrTo[int64](0), ptrTo[int64](1)); err == nil {
				r.Close()
			}
			if r, err := fs.streams.Read(ctx, "key", ptrTo[int64](0), ptrTo[int64](1)); err == nil {
				r.Close()
			}
			var server, streams []string
			for _, rec := range recs {
				if rec.conns == limit {
					streams = append(streams, rec.schemes...)
				} else {
					server = append(server, rec.schemes...)
				}
			}
			require.NotEmpty(t, server)
			require.NotEmpty(t, streams)
			require.Equal(t, "https://bucket.oss-cn-hangzhou.aliyuncs.com", server[0])
			require.Equal(t, server[0], streams[0])
		})
	}
}

func TestStreamClosedEarlyDoesNotReadTheRest(t *testing.T) {
	const total = 256 << 20
	var written atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(total))
		w.WriteHeader(http.StatusOK)
		buf := make([]byte, 64<<10)
		for n := 0; n < total; n += len(buf) {
			m, err := w.Write(buf)
			written.Add(int64(m))
			if err != nil {
				return
			}
		}
	}))
	defer srv.Close()
	sdk := newTestAWSClient(t, srv)
	streams, err := sdk.streamStorage(ObjectStorageArguments{transports: new(httpTransports)})
	require.NoError(t, err)
	fs := &S3FS{streams: streams}
	r, err := fs.openStream(context.Background(), "key", 0, -1, nil)
	require.NoError(t, err)
	_, err = io.ReadFull(r, make([]byte, 1))
	require.NoError(t, err)
	_ = r.Close()
	require.Zero(t, openStreamsInUse())
	time.Sleep(100 * time.Millisecond)
	require.Less(t, written.Load(), int64(64<<20))
}

// A stream closed early whose body stops giving bytes after its headers closes within a
// bounded time and frees its slot; one whose body keeps giving bytes is drained, so its
// connection is kept.
func TestStreamClosedEarlyOnAStalledBody(t *testing.T) {
	release := make(chan struct{})
	var conns atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stall := r.URL.Path == "/bucket/stall"
		size := 8 << 10
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 1))
		w.(http.Flusher).Flush()
		if stall {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		_, _ = w.Write(make([]byte, size-1))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	defer close(release)
	sdk := newTestAWSClient(t, srv)
	streams, err := sdk.streamStorage(ObjectStorageArguments{transports: new(httpTransports)})
	require.NoError(t, err)
	fs := &S3FS{streams: streams}
	for _, key := range []string{"stall", "flowing", "flowing"} {
		r, err := fs.openStream(context.Background(), key, 0, -1, nil)
		require.NoError(t, err)
		_, err = io.ReadFull(r, make([]byte, 1))
		require.NoError(t, err)
		closed := make(chan struct{})
		go func() {
			_ = r.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatalf("closing a stream of %s waits for its body", key)
		}
		require.Zero(t, openStreamsInUse())
	}
	require.Equal(t, int64(2), conns.Load(), "a drained stream's connection was not kept")
}

type panicWriter struct{}

func (panicWriter) Write([]byte) (int, error) { panic("writer panics") }

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, io.ErrShortWrite }

func TestWriterForReadFreesItsStreamOnPanic(t *testing.T) {
	const size = 64 << 10
	name := strconv.Itoa(size)
	for _, w := range []io.Writer{errWriter{}, panicWriter{}} {
		setOpenStreamLimit(t, 4)
		fs, _, _ := newStreamPartFS(t, size)
		func() {
			defer func() { _ = recover() }()
			_ = fs.Read(context.Background(), &IOVector{FilePath: name, Policy: SkipAllCache,
				Entries: []IOEntry{{Size: -1, WriterForRead: w}}})
		}()
		require.Zero(t, openStreamsInUse(), "%T", w)
	}
}

// Cache conversion uses the delivered source bytes, not preexisting Data.
// Closing an unconsumed reader must not produce cached data.
func TestStreamedEntryDecodesConsumedSource(t *testing.T) {
	for _, tc := range []string{"ordinary", "writer", "reader", "early close"} {
		t.Run(tc, func(t *testing.T) {
			fs, _, data := newPrefetchRangeFS(t, 0, 16)
			var output bytes.Buffer
			var r io.ReadCloser
			entry := IOEntry{Offset: 2, Size: 4, Data: []byte("xxxx"), ToCacheData: CacheOriginalData}
			switch tc {
			case "writer":
				entry.WriterForRead = &output
			case "reader", "early close":
				entry.ReadCloserForRead = &r
			}
			vector := &IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{entry}}
			defer vector.Release()
			require.NoError(t, fs.Read(t.Context(), vector))
			if tc == "reader" {
				got, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, data[2:6], got)
			}
			if r != nil {
				require.NoError(t, r.Close())
			}
			if tc != "early close" {
				require.NotNil(t, vector.Entries[0].CachedData)
				require.Equal(t, data[2:6], vector.Entries[0].CachedData.Bytes())
				return
			}
			require.Nil(t, vector.Entries[0].CachedData)
		})
	}
}

// serverProbeStorage counts the calls that reach the object storage server and fails them
// when fail is set; with gate set, a read waits for it to close.
type serverProbeStorage struct {
	ObjectStorage
	calls atomic.Int64
	fail  bool
	gate  chan struct{}
	in    chan struct{}
}

func (p *serverProbeStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	p.calls.Add(1)
	if p.gate != nil {
		select {
		case p.in <- struct{}{}:
		default:
		}
		select {
		case <-p.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if p.fail {
		return nil, moerr.NewInternalErrorNoCtxf("server read of %s", key)
	}
	return p.ObjectStorage.Read(ctx, key, min, max)
}

func (p *serverProbeStorage) Stat(ctx context.Context, key string) (int64, error) {
	p.calls.Add(1)
	if p.fail {
		return 0, moerr.NewInternalErrorNoCtxf("server stat of %s", key)
	}
	return p.ObjectStorage.Stat(ctx, key)
}

// A stream reads object storage only through the stream storage: under every policy, a
// stream entry of a read the caches do not serve makes no request of the object storage
// server, and does not wait for a read of the same object the server holds.
func TestStreamsStayOutsideTheServer(t *testing.T) {
	ctx := context.Background()
	newFS := func(t *testing.T) (*S3FS, []byte) {
		fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
			CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](8 << 20), DiskCapacity: ptrTo[toml.ByteSize](64 << 20),
				DiskPath: ptrTo(t.TempDir())}, nil, false, false)
		require.NoError(t, err)
		t.Cleanup(func() { fs.Close(ctx) })
		data := make([]byte, 1<<20)
		for i := range data {
			data[i] = byte(i % 251)
		}
		return fs, data
	}
	policies := []Policy{0, SkipAllCache, SkipDiskCache, SkipMemoryCache, SkipFullFilePreloads,
		ColumnPrefetch, ExactRead, IndexFileObject, ExactColumnsRead}
	const off = 1000

	t.Run("no request", func(t *testing.T) {
		fs, data := newFS(t)
		type read struct {
			name   string
			policy Policy
			size   int64
			cache  bool
			closer bool
		}
		reads := make([]read, 0, 6*len(policies))
		for _, p := range policies {
			for _, size := range []int64{-1, 4096} {
				for _, k := range []struct{ cache, closer bool }{{false, true}, {false, false}, {true, false}} {
					r := read{fmt.Sprintf("p%d-s%d-c%v-r%v", p, size+1, k.cache, k.closer), p, size, k.cache, k.closer}
					reads = append(reads, r)
					require.NoError(t, fs.Write(ctx, IOVector{FilePath: r.name, Policy: SkipAllCache,
						Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
				}
			}
		}
		probe := &serverProbeStorage{ObjectStorage: fs.server.raw, fail: true}
		fs.server.raw = probe
		for _, r := range reads {
			var w bytes.Buffer
			var rc io.ReadCloser
			e := IOEntry{Offset: off, Size: r.size, WriterForRead: &w}
			if r.closer {
				e = IOEntry{Offset: off, Size: r.size, ReadCloserForRead: &rc}
			}
			if r.cache {
				e.ToCacheData = CacheOriginalData
			}
			v := IOVector{FilePath: r.name, Policy: r.policy, Entries: []IOEntry{e}}
			require.NoError(t, fs.Read(ctx, &v), r.name)
			if rc != nil {
				got, err := io.ReadAll(rc)
				require.NoError(t, err)
				require.NoError(t, rc.Close())
				w.Write(got)
			}
			want := data[off:]
			if r.size > 0 {
				want = data[off : off+r.size]
			}
			require.Equal(t, want, w.Bytes(), r.name)
			v.Release()
		}
		require.Zero(t, probe.calls.Load())
	})

	t.Run("no wait for a merged read", func(t *testing.T) {
		for _, p := range []Policy{0, SkipFullFilePreloads, ColumnPrefetch, ExactRead} {
			fs, data := newFS(t)
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "obj", Policy: SkipAllCache,
				Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
			gate := make(chan struct{})
			probe := &serverProbeStorage{ObjectStorage: fs.server.raw, gate: gate, in: make(chan struct{}, 1)}
			fs.server.raw = probe
			held := make(chan error, 1)
			go func() {
				v := IOVector{FilePath: "obj", Policy: p,
					Entries: []IOEntry{{Offset: off, Size: 4096, ToCacheData: CacheOriginalData}}}
				held <- fs.Read(ctx, &v)
				v.Release()
			}()
			<-probe.in
			sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			var w bytes.Buffer
			v := IOVector{FilePath: "obj", Policy: p, Entries: []IOEntry{{Offset: off, Size: 4096, WriterForRead: &w}}}
			err := fs.Read(sctx, &v)
			cancel()
			close(gate)
			require.NoError(t, <-held)
			require.NoError(t, err, "policy %d: the stream waited for a read the server holds", p)
			require.Equal(t, data[off:off+4096], w.Bytes())
			v.Release()
		}
	})
}

// A read rejected for more stream entries than the limit leaves its outputs empty, and the
// streams they held before open.
func TestReadOverTheStreamLimitEmptiesItsOutputs(t *testing.T) {
	setOpenStreamLimit(t, 1)
	for _, tc := range []struct {
		name string
		n    int
	}{{"control", 1}, {"over_limit", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			prior := io.NopCloser(strings.NewReader("previous"))
			output := prior
			entries := make([]IOEntry, tc.n)
			for i := range entries {
				entries[i] = IOEntry{Size: 1, WriterForRead: io.Discard}
			}
			entries[0].ReadCloserForRead = &output
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := (&S3FS{}).Read(ctx, &IOVector{Entries: entries})
			require.Error(t, err)
			require.Nil(t, output, "a failed read must leave its output empty")
			b, err := io.ReadAll(prior)
			require.NoError(t, err)
			require.Equal(t, "previous", string(b))
		})
	}
}

// Caller code of an entry that does not stream may read streams of the same file service:
// the read takes the slots of its own streams only after that entry is read.
func TestStreamsTakeSlotsAfterOrdinaryEntries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
	}{{"control", 1}, {"two_entries", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			setOpenStreamLimit(t, 2)
			fs, _, _ := newStreamPartFS(t, 1024)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var nestedErr error
			called := false
			entries := []IOEntry{{Size: 10, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
				called = true
				var first, second io.ReadCloser
				nestedErr = fs.Read(ctx, &IOVector{FilePath: "1024", Policy: SkipAllCache, Entries: []IOEntry{
					{Offset: 30, Size: 10, ReadCloserForRead: &first},
					{Offset: 40, Size: 10, ReadCloserForRead: &second},
				}})
				if first != nil {
					_ = first.Close()
				}
				if second != nil {
					_ = second.Close()
				}
				if nestedErr != nil {
					return nil, nestedErr
				}
				return CacheOriginalData.Decode(ctx, r, data, a)
			}}}}
			outputs := make([]io.ReadCloser, tc.count)
			for i := range outputs {
				entries = append(entries, IOEntry{Offset: int64(10 + i*10), Size: 10, ReadCloserForRead: &outputs[i]})
			}
			vector := &IOVector{FilePath: "1024", Policy: SkipAllCache, Entries: entries}
			err := fs.Read(ctx, vector)
			for _, r := range outputs {
				if r != nil {
					_ = r.Close()
				}
			}
			vector.Release()
			require.True(t, called)
			require.Zero(t, openStreamsInUse())
			require.NoError(t, nestedErr, "the conversion must be able to finish its read")
			require.NoError(t, err)
		})
	}
}

// An entry with both a writer and a ReadCloserForRead holds one slot across both streams, so
// a read waiting for a slot cannot take it between them.
func TestEntryWithBothStreamsHoldsOneSlot(t *testing.T) {
	for _, tc := range []struct {
		name string
		both bool
	}{{"control", false}, {"both_outputs", true}} {
		t.Run(tc.name, func(t *testing.T) {
			setOpenStreamLimit(t, 2)
			fs, _, _ := newStreamPartFS(t, 1024)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			otherCtx, stopOther := context.WithCancel(context.Background())
			defer stopOther()
			otherDone := make(chan error, 1)
			otherOpened := make(chan struct{})
			allowClose := make(chan struct{})
			var once sync.Once
			w := writerFunc(func(b []byte) (int, error) {
				once.Do(func() {
					go func() {
						var r io.ReadCloser
						err := fs.Read(otherCtx, &IOVector{FilePath: "1024", Policy: SkipAllCache,
							Entries: []IOEntry{{Offset: 200, Size: 10, ReadCloserForRead: &r}}})
						if err == nil {
							close(otherOpened)
							<-allowClose
							err = r.Close()
						}
						otherDone <- err
					}()
					for {
						openStreams.mu.Lock()
						n := len(openStreams.waiters)
						openStreams.mu.Unlock()
						if n > 0 || ctx.Err() != nil {
							break
						}
						time.Sleep(time.Millisecond)
					}
				})
				return len(b), nil
			})
			var first, second io.ReadCloser
			firstEntry := IOEntry{Size: 10, WriterForRead: w}
			if tc.both {
				firstEntry.ReadCloserForRead = &first
			}
			err := fs.Read(ctx, &IOVector{FilePath: "1024", Policy: SkipAllCache, Entries: []IOEntry{
				firstEntry, {Offset: 10, Size: 10, ReadCloserForRead: &second},
			}})
			if first != nil {
				_ = first.Close()
			}
			if second != nil {
				_ = second.Close()
			}
			select {
			case <-otherOpened:
			case <-time.After(2 * time.Second):
				stopOther()
			}
			close(allowClose)
			otherErr := <-otherDone
			require.NoError(t, otherErr)
			require.Zero(t, openStreamsInUse())
			require.NoError(t, err, "the read already received both of its slots")
		})
	}
}

// A stream served from cached bytes keeps them after the read's vector is released.
func TestCachedStreamHoldsItsBytes(t *testing.T) {
	for _, form := range []string{"writer", "conversion"} {
		t.Run(form, func(t *testing.T) {
			for _, tc := range []struct {
				name         string
				releaseFirst bool
			}{{"control", false}, {"release_before_read", true}} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := context.Background()
					fs, counting, data := newPrefetchRangeFS(t, 0, 64)
					warm := &IOVector{FilePath: "object", Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: 8, Size: 16}}}
					require.NoError(t, fs.Read(ctx, warm))
					warm.Release()
					fs.FlushCache(ctx)
					before := counting.reads.Load()
					allocator := &limitedReadAllocator{successes: 1}
					readCtx := context.WithValue(ctx, ioEntryAllocatorKey{}, allocator)
					var stream io.ReadCloser
					entry := IOEntry{Offset: 10, Size: 8, ReadCloserForRead: &stream}
					if form == "writer" {
						entry.WriterForRead = io.Discard
					} else {
						entry.ToCacheData = CacheOriginalData
					}
					vector := &IOVector{FilePath: "object", Policy: SkipMemoryCache, Entries: []IOEntry{entry}}
					require.NoError(t, fs.Read(readCtx, vector))
					require.Equal(t, before, counting.reads.Load())
					require.Equal(t, 1, allocator.calls)
					require.NotNil(t, stream)
					defer stream.Close()
					buffer := vector.Entries[0].Data
					if tc.releaseFirst {
						vector.Release()
						if allocator.releases != 0 {
							clear(buffer)
						}
					}
					got, err := io.ReadAll(stream)
					require.NoError(t, err)
					if !tc.releaseFirst {
						vector.Release()
					}
					require.Equal(t, data[10:18], got, "the reader must retain its bytes until it closes")
				})
			}
		})
	}
}

// A write that is a stream holds no temporary file while it waits for its slot.
func TestWaitingStreamWriteHoldsNoFile(t *testing.T) {
	for _, tc := range []struct {
		name string
		skip bool
	}{{"control", true}, {"cache_copy", false}} {
		t.Run(tc.name, func(t *testing.T) {
			setOpenStreamLimit(t, 1)
			fs, _, _ := newPrefetchRangeFS(t, 0, 16)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, openStreams.acquire(ctx, 1))
			var writeOptions Policy
			if tc.skip {
				writeOptions = SkipDiskCacheWrites
			}
			done := make(chan error, 1)
			go func() {
				done <- fs.Write(ctx, IOVector{FilePath: "output", Policy: writeOptions,
					Entries: []IOEntry{{Size: -1, ReaderForWrite: strings.NewReader("data")}}})
			}()
			waiting := false
			for !waiting && ctx.Err() == nil {
				openStreams.mu.Lock()
				waiting = len(openStreams.waiters) > 0
				openStreams.mu.Unlock()
				if !waiting {
					time.Sleep(time.Millisecond)
				}
			}
			files, globErr := filepath.Glob(filepath.Join(fs.diskCache.path, "*"+cacheFileTempSuffix))
			cancel()
			writeErr := <-done
			openStreams.release(1)
			require.NoError(t, globErr)
			require.True(t, waiting, "the write must reach the slot wait")
			require.ErrorIs(t, writeErr, context.Canceled)
			require.Empty(t, files, "a waiting write must not hold a temporary file")
			require.Zero(t, openStreamsInUse())
		})
	}
}

// A read that fails after a stream took an entry's cached bytes leaves the entry without
// them, so a retry allocates its own buffer.
func TestRetryAfterAClosedCachedStreamAllocates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stream bool
	}{{name: "control"}, {name: "stream", stream: true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs, counting, data := newPrefetchRangeFS(t, 0, 64)
			warm := &IOVector{FilePath: "object", Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: 8, Size: 16}}}
			require.NoError(t, fs.Read(ctx, warm))
			warm.Release()
			fs.FlushCache(ctx)
			before := counting.reads.Load()
			allocator := &limitedReadAllocator{successes: 1}
			readCtx := context.WithValue(ctx, ioEntryAllocatorKey{}, allocator)
			var stream io.ReadCloser
			first := IOEntry{Offset: 8, Size: 4}
			if tc.stream {
				first.WriterForRead = io.Discard
				first.ReadCloserForRead = &stream
			}
			v := &IOVector{FilePath: "object", Policy: SkipMemoryCache, Entries: []IOEntry{first, {Offset: 12, Size: 4}}}
			t.Cleanup(func() {
				if stream != nil {
					_ = stream.Close()
				}
				v.ReleaseReadResultOnError()
			})
			require.ErrorIs(t, fs.Read(readCtx, v), syscall.ENOMEM)
			require.Equal(t, before, counting.reads.Load())
			v.ReleaseReadResultOnError()
			require.Equal(t, 1, allocator.releases)
			allocator.successes = 4
			require.NoError(t, fs.Read(readCtx, v))
			require.Equal(t, 4, allocator.calls, "a later read must allocate a new buffer for each entry")
			if tc.stream {
				got, err := io.ReadAll(stream)
				require.NoError(t, err)
				require.Equal(t, data[8:12], got)
			} else {
				require.Equal(t, data[8:12], v.Entries[0].Data)
			}
		})
	}
}
