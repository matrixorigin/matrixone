// Copyright 2024 Matrix Origin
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
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestMinioSDK(t *testing.T) {

	t.Run("object storage", func(t *testing.T) {
		testObjectStorage(t, "minio", func(t *testing.T) *MinioSDK {
			cmd, err := startMinio(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if cmd == nil {
				t.SkipNow()
			}
			t.Cleanup(func() { stopMinio(cmd) })

			ret, err := NewMinioSDK(
				context.Background(),
				ObjectStorageArguments{
					Endpoint:  "http://localhost:9007",
					Bucket:    "test",
					KeyID:     "minioadmin",
					KeySecret: "minioadmin",
				},
				nil,
			)
			if err != nil {
				t.Fatal(err)
			}
			return ret
		})
	})

	t.Run("file service", func(t *testing.T) {
		cmd, err := startMinio(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if cmd == nil {
			t.SkipNow()
		}
		defer stopMinio(cmd)

		testFileService(t, 0, func(name string) FileService {
			ctx := context.Background()
			fs, err := NewS3FS(
				ctx,
				ObjectStorageArguments{
					Name:      name,
					Endpoint:  "http://localhost:9007",
					Bucket:    "test",
					KeyID:     "minioadmin",
					KeySecret: "minioadmin",
					KeyPrefix: time.Now().Format("2006-01-02.15:04:05.000000"),
					IsMinio:   true,
				},
				CacheConfig{
					DiskPath: ptrTo(t.TempDir()),
				},
				nil,
				true,
				false,
			)
			if err != nil {
				t.Fatal(err)
			}
			return fs
		})
	})

}

func TestDrainMinioDeleteErrors(t *testing.T) {
	first := errors.New("first delete failed")
	second := errors.New("second delete failed")
	for _, tc := range []struct {
		name     string
		cancel   bool
		early    error
		failures []error
		want     error
	}{
		{"success", false, nil, nil, nil},
		{"canceled without SDK error", true, nil, nil, context.Canceled},
		{"first SDK error before cancellation", true, nil, []error{first, second}, first},
		{"error during send", false, first, []error{second}, first},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failures := make(chan minio.RemoveObjectError, len(tc.failures))
			for _, err := range tc.failures {
				failures <- minio.RemoveObjectError{Err: err}
			}
			if tc.cancel {
				cancel()
			}
			close(failures)
			require.ErrorIs(t, drainMinioDeleteErrors(ctx, failures, tc.early), tc.want)
			require.Empty(t, failures)
		})
	}
}

func TestMinioSDKDeleteBatches(t *testing.T) {
	const denied = "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>"
	const partial = "<DeleteResult><Deleted><Key>0</Key></Deleted>"
	const success = "<DeleteResult/>"
	const retry = "<Error><Code>SlowDown</Code><Message>retry</Message></Error>"
	keys := make([]string, 1001)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	for _, tc := range []struct {
		name      string
		keys      []string
		responses []string
		batches   [][]string
		errCode   string
	}{
		{"partial", keys[:6], []string{partial + strings.Repeat(denied, 5) + "</DeleteResult>"}, [][]string{keys[:6]}, "AccessDenied"},
		{"stop on first batch", keys, []string{denied}, [][]string{keys[:1000]}, "AccessDenied"},
		{"retry only tail", keys, []string{success, retry, success}, [][]string{keys[:1000], keys[1000:], keys[1000:]}, ""},
		{"cancel", keys, nil, [][]string{keys[:1000]}, "canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// synctest also checks that all SDK producers and forwarders exit.
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var batches [][]string
				transport := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
					defer r.Body.Close()
					var request struct {
						Keys []string `xml:"Object>Key"`
					}
					if err := xml.NewDecoder(r.Body).Decode(&request); err != nil {
						return nil, err
					}
					n := len(batches)
					batches = append(batches, request.Keys)
					if tc.responses == nil {
						cancel()
						return nil, ctx.Err()
					}
					if n >= len(tc.responses) {
						return nil, errors.New("unexpected delete request")
					}
					return &http.Response{
						StatusCode: http.StatusOK, Request: r, Header: make(http.Header),
						Body: io.NopCloser(strings.NewReader(tc.responses[n])),
					}, nil
				})
				client, err := minio.New("minio.invalid", &minio.Options{
					Creds: credentials.NewStaticV4("", "", ""), Region: "us-east-1", Transport: transport, MaxRetries: 1,
				})
				require.NoError(t, err)
				sdk := &MinioSDK{bucket: "bucket", client: client}
				err = sdk.Delete(ctx, tc.keys...)
				switch tc.errCode {
				case "":
					require.NoError(t, err)
				case "canceled":
					require.ErrorIs(t, err, context.Canceled)
				default:
					require.Equal(t, tc.errCode, minio.ToErrorResponse(err).Code)
				}
				require.Equal(t, tc.batches, batches)
			})
		})
	}
}

func TestMinioSDKConditionalObjectIdentityReads(t *testing.T) {
	const lastModRaw = "Wed, 02 Sep 2026 03:04:05 GMT"
	var requests []*http.Request
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Has("location") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
			return
		}
		requests = append(requests, r.Clone(context.Background()))
		if r.URL.Query().Get("versionId") == "gone" {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchVersion</Code><Message>planned version was deleted</Message></Error>`)
			return
		}
		if r.URL.Query().Get("versionId") == "stale" || r.Header.Get("If-Match") == `"stale"` {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>object changed</Message></Error>`)
			return
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "6")
			w.Header().Set("ETag", `"etag-v1"`)
			w.Header().Set("x-amz-version-id", "version-v1")
			w.Header().Set("Last-Modified", lastModRaw)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Length", "3")
		w.Header().Set("ETag", `"etag-v1"`)
		w.Header().Set("Last-Modified", lastModRaw)
		w.Header().Set("Content-Range", "bytes 1-3/6")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "bcd")
	}))
	defer server.Close()

	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	client, err := minio.New(endpoint.Host, &minio.Options{
		Creds: credentials.NewStaticV4("id", "secret", ""), Secure: false,
		Transport: server.Client().Transport,
		Region:    "us-east-1",
	})
	require.NoError(t, err)
	sdk := &MinioSDK{bucket: "bucket", client: client, retryingClient: client}

	testOrdinaryObjectReadRanges(t, sdk)

	identity, err := sdk.StatObjectIdentity(context.Background(), "object")
	require.NoError(t, err)
	wantLastModified, err := time.Parse(http.TimeFormat, lastModRaw)
	require.NoError(t, err)
	require.Equal(t, ObjectIdentity{
		VersionID: "version-v1", ETag: "etag-v1", Size: 6, LastModified: wantLastModified,
	}, identity)

	min, max := int64(1), int64(4)
	reader, err := sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, identity)
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, "bcd", string(data))
	versionRequest := requests[len(requests)-1]
	require.Equal(t, "version-v1", versionRequest.URL.Query().Get("versionId"))

	etagIdentity := identity
	etagIdentity.VersionID = ""
	reader, err = sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, etagIdentity)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	etagRequest := requests[len(requests)-1]
	require.Equal(t, `"etag-v1"`, etagRequest.Header.Get("If-Match"))

	stale := identity
	stale.VersionID = "stale"
	_, err = sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, stale)
	require.ErrorIs(t, err, ErrObjectChanged)
	stale.VersionID = ""
	stale.ETag = "stale"
	_, err = sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, stale)
	require.ErrorIs(t, err, ErrObjectChanged)

	gone := identity
	gone.VersionID = "gone"
	_, err = sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, gone)
	require.ErrorIs(t, err, ErrObjectChanged)
}

func TestMinioPutObjectPhysicalAccounting(t *testing.T) {
	var fail bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Has("location") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<LocationConstraint>us-east-1</LocationConstraint>`))
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if fail {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`<Error><Code>InvalidRequest</Code><Message>rejected</Message></Error>`))
			return
		}
		w.Header().Set("ETag", "etag")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	client, err := minio.New(endpoint.Host, &minio.Options{
		Creds:     credentials.NewStaticV4("id", "secret", ""),
		Secure:    false,
		Transport: server.Client().Transport,
	})
	require.NoError(t, err)
	sdk := &MinioSDK{bucket: "bucket", client: client, retryingClient: client}

	data := []byte("accepted")
	size := int64(len(data))
	counter := new(perfcounter.CounterSet)
	ctx := perfcounter.WithCounterSet(context.Background(), counter)
	_, err = sdk.putObject(ctx, "object", bytes.NewReader(data), &size, nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), counter.FileService.S3.Put.Load())
	require.Equal(t, size, counter.FileService.S3WriteSize.Load())

	fail = true
	failed := new(perfcounter.CounterSet)
	ctx = perfcounter.WithCounterSet(context.Background(), failed)
	_, err = sdk.putObject(ctx, "object", bytes.NewReader(data), &size, nil)
	require.Error(t, err)
	require.Equal(t, int64(1), failed.FileService.S3.Put.Load())
	require.Zero(t, failed.FileService.S3WriteSize.Load())
}

// stopMinio kills the MinIO server cmd runs and waits for it to exit, so its port is free
// for the next one.
func stopMinio(cmd *exec.Cmd) {
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
}

func startMinio(dir string) (*exec.Cmd, error) {
	// find minio executable
	exePath, err := exec.LookPath("minio")
	if errors.Is(err, exec.ErrNotFound) {
		// minio not found in machine
		return nil, nil
	}

	// start minio
	cmd := exec.Command(
		exePath,
		"server",
		dir,
		"--address", "localhost:9007",
	)
	cmd.Env = append(os.Environ(),
		"MINIO_SITE_NAME=test",
	)
	//cmd.Stderr = os.Stderr
	//cmd.Stdout = os.Stdout
	err = cmd.Start()
	if err != nil {
		return nil, err
	}

	// create bucket
	var lastErr error
	for i := 0; i < 30; i++ {
		endpoint := "localhost:9007"
		client, err := minio.New(endpoint, &minio.Options{
			Creds: credentials.NewStaticV4("minioadmin", "minioadmin", ""),
		})
		if err != nil {
			return nil, err
		}
		lastErr = client.MakeBucket(context.Background(), "test", minio.MakeBucketOptions{})
		if lastErr != nil {
			logutil.Warn("minio error", zap.Any("error", lastErr))
			time.Sleep(time.Second)
			continue
		}
		break
	}
	if lastErr != nil {
		stopMinio(cmd)
		return nil, lastErr
	}

	return cmd, nil
}

func TestMinioSDKRoleARN(t *testing.T) {
	_, err := NewMinioSDK(
		context.Background(),
		ObjectStorageArguments{
			Endpoint:           "http://localhost",
			RoleARN:            "abc",
			NoBucketValidation: true,
		},
		nil,
	)
	assert.Nil(t, err)
}

func TestMinioSDKTianYiYun(t *testing.T) {
	_, err := NewMinioSDK(
		context.Background(),
		ObjectStorageArguments{
			Endpoint:           "http://ctyunapi.cn",
			NoBucketValidation: true,
		},
		nil,
	)
	assert.Nil(t, err)
}

// A write in parts to MinIO puts a body that ends within its first part, uploads a longer
// one in parts, and aborts the upload when the caller's reader fails.
func TestMinioSDKWriteInParts(t *testing.T) {
	cmd, err := startMinio(t.TempDir())
	require.NoError(t, err)
	if cmd == nil {
		t.SkipNow()
	}
	t.Cleanup(func() { stopMinio(cmd) })
	ctx := context.Background()
	sdk, err := NewMinioSDK(ctx, ObjectStorageArguments{
		Endpoint: "http://localhost:9007", Bucket: "test", KeyID: "minioadmin", KeySecret: "minioadmin",
	}, nil)
	require.NoError(t, err)
	g := newObjectStorageServer(sdk, minRequestRoom)
	opt := &ParallelMultipartOption{PartSize: minMultipartPartSize, Concurrency: 4}
	read := func(key string) []byte {
		res, err := g.Do(ctx, rangeRead{key: key, end: -1})
		require.NoError(t, err)
		return res.data
	}
	small := []byte("one part")
	require.NoError(t, writeParts(ctx, g, "small", bytes.NewReader(small), nil, opt))
	require.Equal(t, small, read("small"))

	large := bytes.Repeat([]byte("0123456789abcdef"), int(2*minMultipartPartSize/16)+3)
	require.NoError(t, writeParts(ctx, g, "large", bytes.NewReader(large), nil, opt))
	require.Equal(t, large, read("large"))
	size := int64(len(large))
	require.NoError(t, writeParts(ctx, g, "sized", bytes.NewReader(large), &size, opt))
	require.Equal(t, large, read("sized"))

	failing := io.MultiReader(bytes.NewReader(large[:minMultipartPartSize+1]), minioFailingReader{io.ErrClosedPipe})
	require.ErrorIs(t, writeParts(ctx, g, "failed", failing, nil, opt), io.ErrClosedPipe)
	exists, err := sdk.Exists(ctx, "failed")
	require.NoError(t, err)
	require.False(t, exists)
	uploads, err := sdk.core.ListMultipartUploads(ctx, "test", "failed", "", "", "", 10)
	require.NoError(t, err)
	require.Empty(t, uploads.Uploads, "the upload is aborted")
	require.Zero(t, heldRoom(g))
}

type minioFailingReader struct{ err error }

func (r minioFailingReader) Read([]byte) (int, error) { return 0, r.err }
