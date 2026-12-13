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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type publicationReader struct {
	io.Reader
	entered, release chan struct{}
	once             sync.Once
}

func (r *publicationReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered); <-r.release })
	return r.Reader.Read(p)
}
func publicationVector(path, data string) IOVector {
	return IOVector{FilePath: path, Entries: []IOEntry{{Data: []byte(data), Size: int64(len(data))}}}
}

func TestWriteExclusiveMemoryPublishers(t *testing.T) {
	fs, err := NewMemoryFS("shared", DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(t.Context()) })
	start := make(chan struct{})
	done := make(chan error, 2)
	for _, data := range []string{"A", "B"} {
		go func(data string) {
			<-start
			done <- WriteExclusive(t.Context(), fs, publicationVector("slot", data))
		}(data)
	}
	close(start)
	first, second := <-done, <-done
	if first == nil {
		require.True(t, moerr.IsMoErrCode(second, moerr.ErrFileAlreadyExists))
	} else {
		require.True(t, moerr.IsMoErrCode(first, moerr.ErrFileAlreadyExists))
		require.NoError(t, second)
	}
}

// One-byte manifests and channel barriers force the old publisher to resume
// after the winner has published. No scheduler timing determines the oracle.
func TestWriteExclusiveDelayedPublisher(t *testing.T) {
	root := t.TempDir()
	fs, err := NewLocalETLFS("etl", root)
	require.NoError(t, err)
	defer fs.Close(context.Background())
	r := &publicationReader{Reader: bytes.NewBufferString("A"), entered: make(chan struct{}), release: make(chan struct{})}
	var release sync.Once
	defer release.Do(func() { close(r.release) })
	done := make(chan error, 1)
	go func() {
		done <- WriteExclusive(context.Background(), fs, IOVector{FilePath: "manifest.json", Entries: []IOEntry{{ReaderForWrite: r, Size: 1}}})
	}()
	<-r.entered
	require.NoError(t, WriteExclusive(context.Background(), fs, publicationVector("manifest.json", "B")))
	require.NoError(t, WriteExclusive(context.Background(), fs, publicationVector("READY", "")))
	release.Do(func() { close(r.release) })
	require.True(t, moerr.IsMoErrCode(<-done, moerr.ErrFileAlreadyExists))
	data, err := os.ReadFile(filepath.Join(root, "manifest.json"))
	require.NoError(t, err)
	require.Equal(t, "B", string(data))
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.NoError(t, WriteExclusive(context.Background(), fs, publicationVector("other/manifest.json", "C")))
}

func TestWriteExclusiveDelayedLocalPublisher(t *testing.T) {
	for _, backend := range []string{"DISK", "DISK-V2"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			fs, err := NewFileService(ctx, Config{Name: "shared", Backend: backend, DataDir: root}, nil)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			require.NoError(t, CheckExclusiveWrite(fs))

			r := &publicationReader{Reader: bytes.NewBufferString("A"), entered: make(chan struct{}), release: make(chan struct{})}
			var release sync.Once
			defer release.Do(func() { close(r.release) })
			const name = "artifacts/source"
			done := make(chan error, 1)
			go func() {
				done <- WriteExclusive(ctx, fs, IOVector{FilePath: name, Entries: []IOEntry{{ReaderForWrite: r, Size: 1}}})
			}()
			select {
			case err := <-done:
				t.Fatalf("publisher stopped before reaching temporary write: %v", err)
			case <-r.entered:
			}
			winner := WriteExclusive(ctx, fs, publicationVector(name, "B"))
			release.Do(func() { close(r.release) })
			loser := <-done
			require.NoError(t, winner)
			require.True(t, moerr.IsMoErrCode(loser, moerr.ErrFileAlreadyExists), "%v", loser)
			v := &IOVector{FilePath: name, Entries: []IOEntry{{Size: 1}}}
			defer v.Release()
			require.NoError(t, fs.Read(ctx, v))
			require.Equal(t, []byte("B"), v.Entries[0].Data)
			temps, err := filepath.Glob(filepath.Join(root, ".tmp.*"))
			require.NoError(t, err)
			require.Empty(t, temps)
		})
	}
}

func TestWriteExclusiveFilesystemAliases(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "Destination")
	require.NoError(t, os.Mkdir(dir, 0755))
	alias := filepath.Join(root, "alias")
	require.NoError(t, os.Symlink(dir, alias))
	fs, err := NewLocalETLFS("etl", root)
	require.NoError(t, err)
	defer fs.Close(context.Background())
	upper, err := os.Stat(dir)
	require.NoError(t, err)
	lower, lowerErr := os.Stat(filepath.Join(root, "destination"))
	aliases := []string{"alias"}
	if lowerErr == nil && os.SameFile(upper, lower) {
		aliases = append(aliases, "destination")
	} else {
		require.True(t, os.IsNotExist(lowerErr))
		require.NoError(t, WriteExclusive(context.Background(), fs, publicationVector("destination/manifest.json", "independent")))
	}
	for index, alias := range aliases {
		name := fmt.Sprintf("manifest%d.json", index)
		r := &publicationReader{Reader: bytes.NewBufferString("loser"), entered: make(chan struct{}), release: make(chan struct{})}
		var release sync.Once
		func() {
			defer release.Do(func() { close(r.release) })
			done := make(chan error, 1)
			go func() {
				done <- WriteExclusive(context.Background(), fs, IOVector{FilePath: alias + "/" + name, Entries: []IOEntry{{ReaderForWrite: r, Size: 5}}})
			}()
			<-r.entered
			require.NoError(t, WriteExclusive(context.Background(), fs, publicationVector("Destination/"+name, "winner")))
			release.Do(func() { close(r.release) })
			require.True(t, moerr.IsMoErrCode(<-done, moerr.ErrFileAlreadyExists))
			data, err := os.ReadFile(filepath.Join(dir, name))
			require.NoError(t, err)
			require.Equal(t, "winner", string(data))
		}()
	}
	require.NoError(t, WriteExclusive(context.Background(), fs, publicationVector("Destination/manifest.json", "winner")))
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	require.NoError(t, err)
	require.Equal(t, "winner", string(data))
}

func TestSyncLocalRootForPublicationRetriesAncestorSync(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	parent := filepath.Join(base, "new-parent")
	root := filepath.Join(parent, "storage")
	require.NoError(t, os.MkdirAll(root, 0700))
	syncFailure := errors.New("directory sync failed")
	for _, fail := range []bool{true, true, false} {
		var dirs []string
		err := syncLocalRootForPublication(t.Context(), root, func(dir *os.File) error {
			dirs = append(dirs, dir.Name())
			if fail && dir.Name() == base {
				return syncFailure
			}
			return dir.Sync()
		})
		require.GreaterOrEqual(t, len(dirs), 3)
		require.Equal(t, []string{root, parent, base}, dirs[:3])
		if fail {
			require.ErrorIs(t, err, syncFailure)
			require.DirExists(t, root, "a visible root does not prove a successful directory sync")
		} else {
			require.NoError(t, err)
		}
	}
}

func TestSyncLocalFileForPublicationResolvesWithinRoot(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	fs, err := NewLocalETLFS("etl", root)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	target := filepath.Join(root, "storage")
	require.NoError(t, os.Mkdir(target, 0700))
	require.NoError(t, os.Symlink(target, filepath.Join(root, "alias")))
	sub := SubPath(fs, "alias")
	require.NoError(t, WriteExclusive(ctx, sub, publicationVector("manifest", "content")))
	require.NoError(t, SyncLocalFileForPublication(ctx, sub, "manifest"))

	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "manifest"), []byte("outside"), 0600))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "outside")))
	err = SyncLocalFileForPublication(ctx, fs, "outside/manifest")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidPath), "%v", err)
}

func TestWriteExclusiveObjectStorage(t *testing.T) {
	for _, provider := range []string{"aws", "minio", "disk"} {
		t.Run(provider, func(t *testing.T) {
			ctx := context.WithValue(context.Background(), exclusiveWriteKey{}, true)
			var storage ObjectStorage
			var mu sync.Mutex
			var object []byte
			puts := 0
			if provider == "disk" {
				storage = &diskObjectStorage{path: t.TempDir()}
			} else {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && r.URL.Query().Has("location") {
						_, _ = io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
						return
					}
					assert.Equal(t, http.MethodPut, r.Method)
					assert.False(t, r.URL.Query().Has("uploads"))
					assert.False(t, r.URL.Query().Has("uploadId"))
					assert.Equal(t, "*", r.Header.Get("If-None-Match"))
					var body io.Reader = r.Body
					if r.Header.Get("Content-Encoding") == "aws-chunked" || r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
						body = httputil.NewChunkedReader(body)
					}
					data, err := io.ReadAll(body)
					assert.NoError(t, err)
					mu.Lock()
					defer mu.Unlock()
					puts++
					if object != nil {
						w.Header().Set("Content-Type", "application/xml")
						w.WriteHeader(http.StatusPreconditionFailed)
						_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>exists</Message></Error>`)
						return
					}
					object = data
					w.Header().Set("ETag", `"etag"`)
				}))
				defer server.Close()
				if provider == "aws" {
					awsStorage := newTestAWSClient(t, server)
					// The client uses the httptest transport, while this field
					// identifies the production endpoint capability being tested.
					awsStorage.endpoint = "https://s3.us-east-1.amazonaws.com"
					storage = awsStorage
				} else {
					endpoint, err := url.Parse(server.URL)
					require.NoError(t, err)
					client, err := minio.New(endpoint.Host, &minio.Options{Creds: credentials.NewStaticV4("id", "secret", ""), Region: "us-east-1", Secure: false, Transport: server.Client().Transport})
					require.NoError(t, err)
					storage = &MinioSDK{bucket: "bucket", client: client, retryingClient: client, supportsConditionalPut: true}
				}
			}
			fs := &S3FS{name: "etl", server: newObjectStorageServer(storage, 1024), rawStorage: storage, parallelMode: ParallelForce}
			require.NoError(t, WriteExclusive(ctx, fs, publicationVector("manifest.json", "B")))
			require.True(t, moerr.IsMoErrCode(WriteExclusive(ctx, fs, publicationVector("manifest.json", "A")), moerr.ErrFileAlreadyExists))
			if provider == "disk" {
				data, err := os.ReadFile(filepath.Join(storage.(*diskObjectStorage).path, "manifest.json"))
				require.NoError(t, err)
				require.Equal(t, "B", string(data))
			} else {
				mu.Lock()
				require.Equal(t, []byte("B"), object)
				require.Equal(t, 2, puts)
				mu.Unlock()
			}
		})
	}
}

func TestWriteExclusiveRejectsUnsupported(t *testing.T) {
	require.Error(t, CheckExclusiveWrite(&S3FS{rawStorage: &AliyunSDK{}}))
	require.Error(t, CheckExclusiveWrite(&S3FS{rawStorage: &QCloudSDK{}}))
	require.Error(t, CheckExclusiveWrite(&S3FS{rawStorage: &HDFS{}}))
	for _, endpoint := range []string{
		"cos.ap-guangzhou.myqcloud.com",
		"oss-cn-shenzhen.aliyuncs.com",
		"tos-cn-shanghai.ctyunapi.cn",
		"custom-s3.example.com",
	} {
		require.Error(t, CheckExclusiveWrite(&S3FS{rawStorage: &MinioSDK{endpoint: endpoint}}), endpoint)
	}
	require.NoError(t, CheckExclusiveWrite(&S3FS{rawStorage: &MinioSDK{endpoint: "minio.internal:9000", supportsConditionalPut: true}}))
	fs, err := NewLocalETLFS("etl", t.TempDir())
	require.NoError(t, err)
	defer fs.Close(context.Background())
	require.Error(t, WriteExclusive(context.Background(), fs, IOVector{FilePath: "large", Entries: []IOEntry{{Size: smallObjectThreshold + 1}}}))
	require.Error(t, WriteExclusive(context.Background(), fs, IOVector{FilePath: "unknown", Entries: []IOEntry{{Size: -1}}}))
}

func TestCheckExclusiveWriteAWSEndpoints(t *testing.T) {
	for _, tc := range []struct {
		endpoint string
		allowed  bool
	}{
		{endpoint: "", allowed: true}, // AWS SDK default endpoint.
		{endpoint: "s3.us-east-1.amazonaws.com", allowed: true},
		{endpoint: "https://s3.amazonaws.com", allowed: true},
		{endpoint: "https://bucket.s3-us-west-2.amazonaws.com", allowed: true},
		{endpoint: "https://bucket.with.dots.s3.dualstack.eu-west-1.amazonaws.com", allowed: true},
		{endpoint: "https://s3-fips.us-gov-west-1.amazonaws.com", allowed: true},
		{endpoint: "https://s3-fips.dualstack.us-east-1.amazonaws.com", allowed: true},
		{endpoint: "https://bucket.s3.cn-north-1.amazonaws.com.cn", allowed: true},
		{endpoint: "https://s3.example.com", allowed: false},
		{endpoint: "http://localhost:9000", allowed: false},
		{endpoint: "https://s3.amazonaws.com.example.com", allowed: false},
		{endpoint: "https://gateway.execute-api.us-east-1.amazonaws.com", allowed: false},
		{endpoint: "https://ec2-192-0-2-1.compute-1.amazonaws.com", allowed: false},
		{endpoint: "https://gateway.execute-api.cn-north-1.amazonaws.com.cn", allowed: false},
		{endpoint: "https://bucket.s3-website.us-east-1.amazonaws.com", allowed: false},
		{endpoint: "https://s3.us-east-1.compute.amazonaws.com", allowed: false},
		{endpoint: "https://nots3.us-east-1.amazonaws.com", allowed: false},
		{endpoint: "https://s3-control.us-east-1.amazonaws.com", allowed: false},
	} {
		fs := &S3FS{rawStorage: &AwsSDKv2{endpoint: tc.endpoint}}
		err := CheckExclusiveWrite(fs)
		if tc.allowed {
			require.NoError(t, err, tc.endpoint)
		} else {
			require.Error(t, err, tc.endpoint)
			// No client is installed: rejected endpoints must fail before any PUT.
			require.True(t, moerr.IsMoErrCode(WriteExclusive(context.Background(), fs,
				publicationVector("manifest.json", "A")), moerr.ErrNotSupported), tc.endpoint)
		}
	}
}

func TestCheckExclusiveWriteMinioCapability(t *testing.T) {
	for _, tc := range []struct {
		name     string
		endpoint string
		isMinio  bool
		allowed  bool
	}{
		{name: "explicit minio", endpoint: "http://minio.internal:9000", isMinio: true, allowed: true},
		{name: "unverified compatible endpoint", endpoint: "https://s3-compatible.example.com", allowed: false},
		{name: "cloud compatibility endpoint", endpoint: "https://tos-cn-shanghai.ctyunapi.cn", isMinio: true, allowed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage, err := NewMinioSDK(context.Background(), ObjectStorageArguments{
				Endpoint:             tc.endpoint,
				Bucket:               "bucket",
				KeyID:                "id",
				KeySecret:            "secret",
				IsMinio:              tc.isMinio,
				NoDefaultCredentials: true,
				NoBucketValidation:   true,
			}, nil)
			require.NoError(t, err)
			err = CheckExclusiveWrite(&S3FS{rawStorage: storage})
			if tc.allowed {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestWriteExclusiveCancellation(t *testing.T) {
	root := t.TempDir()
	fs, err := NewLocalETLFS("etl", root)
	require.NoError(t, err)
	defer fs.Close(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, WriteExclusive(ctx, fs, publicationVector("manifest.json", "A")), context.Canceled)
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.NoError(t, WriteExclusive(context.Background(), fs, publicationVector("manifest.json", "B")))
}

func TestExclusiveDiskPublishOwnership(t *testing.T) {
	root := t.TempDir()
	fs := &S3FS{server: newObjectStorageServer(&diskObjectStorage{path: root}, 1)}
	ctx := context.WithValue(t.Context(), exclusiveWriteKey{}, true)
	write := func(key, value string) error {
		return fs.writeObject(ctx, key, strings.NewReader(value), nil, nil, nil, false)
	}
	require.NoError(t, write("object", "winner"))
	require.True(t, moerr.IsMoErrCode(write("object", "loser"), moerr.ErrFileAlreadyExists))
	// When the server rejects the request after staging, the caller still
	// owns the temporary file and must discard it.
	fs.server.close()
	require.ErrorIs(t, write("rejected", "value"), errServerClosed)
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	data, err := os.ReadFile(filepath.Join(root, "object"))
	require.NoError(t, err)
	require.Equal(t, "winner", string(data))
}

// TestDiskObjectStorageWriteFailuresLeaveNoFile checks that a write the disk backend cannot
// stage or publish returns an error and leaves neither the object nor a temporary file.
func TestDiskObjectStorageWriteFailuresLeaveNoFile(t *testing.T) {
	noTemp := func(t *testing.T, root string) {
		t.Helper()
		temps, err := filepath.Glob(filepath.Join(root, "*.mofstemp"))
		require.NoError(t, err)
		require.Empty(t, temps)
	}
	t.Run("canceled", func(t *testing.T) {
		root := t.TempDir()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := (&diskObjectStorage{path: root}).Write(ctx, "object", strings.NewReader("x"), nil, nil)
		require.ErrorIs(t, err, context.Canceled)
		_, err = os.Stat(filepath.Join(root, "object"))
		require.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("missing root", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "missing")
		require.Error(t, (&diskObjectStorage{path: root}).Write(context.Background(), "object", strings.NewReader("x"), nil, nil))
	})
	t.Run("parent is a file", func(t *testing.T) {
		root := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(root, "dir"), []byte("x"), 0o644))
		require.Error(t, (&diskObjectStorage{path: root}).Write(context.Background(), "dir/object", strings.NewReader("x"), nil, nil))
		noTemp(t, root)
	})
	t.Run("key is a directory", func(t *testing.T) {
		root := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(root, "object", "child"), 0o755))
		require.Error(t, (&diskObjectStorage{path: root}).Write(context.Background(), "object", strings.NewReader("x"), nil, nil))
		noTemp(t, root)
		info, err := os.Stat(filepath.Join(root, "object"))
		require.NoError(t, err)
		require.True(t, info.IsDir())
	})
}
