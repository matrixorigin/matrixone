// Copyright 2023 Matrix Origin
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
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

func TestAwsSDKv2ConditionalObjectIdentityReads(t *testing.T) {
	const (
		body       = "abcdef"
		lastModRaw = "Wed, 02 Sep 2026 03:04:05 GMT"
	)
	var requests []*http.Request
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Clone(context.Background()))
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "6")
			w.Header().Set("ETag", `"etag-v1"`)
			w.Header().Set("x-amz-version-id", "version-v1")
			w.Header().Set("Last-Modified", lastModRaw)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Query().Get("versionId") == "gone" {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, awsS3ErrorXML("NoSuchVersion", "planned version was deleted"))
			return
		}
		if r.URL.Query().Get("versionId") == "stale" || r.Header.Get("If-Match") == `"stale"` {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, awsS3ErrorXML("PreconditionFailed", "object changed"))
			return
		}
		w.Header().Set("Content-Length", "3")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, body[1:4])
	}))
	defer server.Close()

	sdk := newTestAWSClient(t, server)
	testOrdinaryObjectReadRanges(t, sdk)

	identity, err := sdk.StatObjectIdentity(context.Background(), "object")
	require.NoError(t, err)
	wantLastModified, err := time.Parse(http.TimeFormat, lastModRaw)
	require.NoError(t, err)
	require.Equal(t, ObjectIdentity{
		VersionID: "version-v1", ETag: `"etag-v1"`, Size: 6, LastModified: wantLastModified,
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
	require.Empty(t, versionRequest.Header.Get("If-Match"))
	require.Equal(t, "bytes=1-3", versionRequest.Header.Get("Range"))

	etagIdentity := identity
	etagIdentity.VersionID = ""
	reader, err = sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, etagIdentity)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	etagRequest := requests[len(requests)-1]
	require.Empty(t, etagRequest.URL.Query().Get("versionId"))
	require.Equal(t, `"etag-v1"`, etagRequest.Header.Get("If-Match"))

	stale := identity
	stale.VersionID = "stale"
	_, err = sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, stale)
	require.ErrorIs(t, err, ErrObjectChanged)
	stale.VersionID = ""
	stale.ETag = `"stale"`
	_, err = sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, stale)
	require.ErrorIs(t, err, ErrObjectChanged)

	gone := identity
	gone.VersionID = "gone"
	_, err = sdk.ReadObjectWithIdentity(context.Background(), "object", &min, &max, gone)
	require.ErrorIs(t, err, ErrObjectChanged)
}

func Test_NewAwsSDKv2(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()

	args := ObjectStorageArguments{
		Bucket:    "bucket",
		Endpoint:  server.URL,
		Region:    "us-east-1",
		KeyID:     "id",
		KeySecret: "secret",
	}
	_, err := NewAwsSDKv2(context.Background(), args, nil)
	require.ErrorContains(t, err, "bad s3 config")

	ctx, cancel := context.WithTimeoutCause(context.Background(), 0, moerr.NewInternalErrorNoCtx("ut tester"+
		""))
	defer cancel()

	_, err = NewAwsSDKv2(ctx, args, nil)
	require.Error(t, err)
}

func TestNewAwsSDKv2UsesCompatibilityChecksumPolicy(t *testing.T) {
	sdk, err := NewAwsSDKv2(context.Background(), ObjectStorageArguments{
		Bucket:             "bucket",
		Endpoint:           "http://127.0.0.1:1",
		Region:             "us-east-1",
		KeyID:              "id",
		KeySecret:          "secret",
		NoBucketValidation: true,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, aws.RequestChecksumCalculationWhenRequired,
		sdk.client.Options().RequestChecksumCalculation)
	require.Equal(t, aws.ResponseChecksumValidationWhenRequired,
		sdk.client.Options().ResponseChecksumValidation)
}

func TestAwsSDKv2BasicObjectOperations(t *testing.T) {
	const body = "hello object"

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := ""
		if r.URL.Path != "/bucket" {
			key = strings.TrimPrefix(r.URL.Path, "/bucket/")
		}
		switch {
		case r.Method == http.MethodGet && key == "" && !strings.Contains(r.URL.RawQuery, "marker=page2"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<ListBucketResult><Name>bucket</Name><Prefix>dir/</Prefix><MaxKeys>2</MaxKeys><IsTruncated>true</IsTruncated><Contents><Key>dir/file1</Key><Size>11</Size></Contents><CommonPrefixes><Prefix>dir/sub/</Prefix></CommonPrefixes><NextMarker>page2</NextMarker></ListBucketResult>`)
		case r.Method == http.MethodGet && key == "" && strings.Contains(r.URL.RawQuery, "marker=page2"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<ListBucketResult><Name>bucket</Name><Prefix>dir/</Prefix><Marker>page2</Marker><IsTruncated>false</IsTruncated><Contents><Key>dir/file2</Key><Size>7</Size></Contents></ListBucketResult>`)
		case r.Method == http.MethodHead && key == "missing":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodHead:
			w.Header().Set("Content-Length", "12")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && key == "missing":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodGet:
			data := []byte(body)
			if rangeHeader := r.Header.Get("Range"); rangeHeader != "" && rangeHeader != "bytes=0-" {
				data = data[1:5]
			}
			_, _ = w.Write(data)
		case r.Method == http.MethodPut:
			_, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "uploads"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<CreateMultipartUploadResult><UploadId>empty-upload</UploadId></CreateMultipartUploadResult>`)
		case r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "delete"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.ReadAll(r.Body)
			_, _ = io.WriteString(w, `<DeleteResult></DeleteResult>`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	sdk := newTestAWSClient(t, server)
	sdk.listMaxKeys = 2

	entries := make([]DirEntry, 0, 3)
	for entry, err := range sdk.List(context.Background(), "dir/") {
		require.NoError(t, err)
		entries = append(entries, *entry)
	}
	require.Equal(t, []DirEntry{
		{Name: "dir/file1", Size: 11},
		{IsDir: true, Name: "dir/sub/"},
		{Name: "dir/file2", Size: 7},
	}, entries)

	size, err := sdk.Stat(context.Background(), "dir/file1")
	require.NoError(t, err)
	require.EqualValues(t, 12, size)

	_, err = sdk.Stat(context.Background(), "missing")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "got %v", err)

	exists, err := sdk.Exists(context.Background(), "dir/file1")
	require.NoError(t, err)
	require.True(t, exists)
	exists, err = sdk.Exists(context.Background(), "missing")
	require.NoError(t, err)
	require.False(t, exists)

	reader, err := sdk.Read(context.Background(), "dir/file1", nil, nil)
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, body, string(data))

	min, max := int64(1), int64(5)
	reader, err = sdk.Read(context.Background(), "dir/file1", &min, &max)
	require.NoError(t, err)
	data, err = io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, "ello", string(data))

	reader, err = sdk.Read(context.Background(), "missing", nil, nil)
	require.Nil(t, reader)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "got %v", err)

	require.NoError(t, sdk.Delete(context.Background()))
	require.NoError(t, sdk.Delete(context.Background(), "dir/file1"))
	require.NoError(t, sdk.Delete(context.Background(), "dir/file1", "dir/file2"))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	seen := false
	for entry, err := range sdk.List(ctx, "dir/") {
		require.Nil(t, entry)
		require.ErrorIs(t, err, context.Canceled)
		seen = true
	}
	require.True(t, seen)
	require.ErrorIs(t, sdk.Delete(ctx, "dir/file1"), context.Canceled)

	size = int64(4)
	require.NoError(t, sdk.Write(context.Background(), "dir/file1", bytes.NewReader([]byte("data")), &size, nil))
	require.NoError(t, sdk.Write(context.Background(), "empty", bytes.NewReader(nil), nil, nil))
}

func TestAwsSDKv2WriteUnknownSizeEmptyCreatesObject(t *testing.T) {
	var activeUploads, putCount int
	var putBytes int
	objects := make(map[string]int)
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "uploads"):
			mu.Lock()
			activeUploads++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<CreateMultipartUploadResult><UploadId>empty-upload</UploadId></CreateMultipartUploadResult>`)
		case r.Method == http.MethodDelete && strings.Contains(r.URL.RawQuery, "uploadId=empty-upload"):
			mu.Lock()
			activeUploads--
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPut && !strings.Contains(r.URL.RawQuery, "uploadId="):
			if r.URL.Path == "/bucket/fail-empty" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			data, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			putCount++
			putBytes += len(data)
			objects[r.URL.Path] = len(data)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodHead:
			mu.Lock()
			size, exists := objects[r.URL.Path]
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(size))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	sdk := newTestAWSClient(t, server)
	require.NoError(t, sdk.Write(context.Background(), "empty", bytes.NewReader(nil), nil, nil))
	exists, err := sdk.Exists(context.Background(), "empty")
	require.NoError(t, err)
	require.True(t, exists, "success must mean the zero-byte object exists")
	fs := &S3FS{name: "s3", server: newObjectStorageServer(sdk, 1024), rawStorage: sdk, ioMerger: NewIOMerger(), parallelMode: ParallelOff}
	vector := IOVector{FilePath: "from-fs", Entries: []IOEntry{{Offset: 0, Size: -1, ReaderForWrite: bytes.NewReader(nil)}}}
	require.NoError(t, fs.Write(context.Background(), vector))
	entry, err := fs.StatFile(context.Background(), "from-fs")
	require.NoError(t, err)
	require.Zero(t, entry.Size)
	require.True(t, moerr.IsMoErrCode(fs.Write(context.Background(), vector), moerr.ErrFileAlreadyExists))
	require.Error(t, sdk.Write(context.Background(), "fail-empty", bytes.NewReader(nil), nil, nil))
	exists, err = sdk.Exists(context.Background(), "fail-empty")
	require.NoError(t, err)
	require.False(t, exists)
	require.ErrorIs(t, sdk.Write(context.Background(), "reader-failure", errReader{}, nil, nil), io.ErrShortWrite)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 2, putCount)
	require.Zero(t, putBytes)
	require.Zero(t, activeUploads, "empty writes must not leak multipart uploads")
}

func TestAwsSDKv2ConstructorCredentialsAndRetryer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	sdk, err := NewAwsSDKv2(context.Background(), ObjectStorageArguments{
		Name:               "aws-new",
		Bucket:             "bucket",
		Endpoint:           server.URL,
		Region:             "us-east-1",
		KeyID:              "id",
		KeySecret:          "secret",
		SessionToken:       "token",
		NoBucketValidation: true,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, "aws-new", sdk.name)
	require.Equal(t, "bucket", sdk.bucket)

	provider, err := (ObjectStorageArguments{
		KeyID:        "id",
		KeySecret:    "secret",
		SessionToken: "token",
	}).credentialsProviderForAwsSDKv2(context.Background())
	require.NoError(t, err)
	creds, err := provider.Retrieve(context.Background())
	require.NoError(t, err)
	require.Equal(t, "id", creds.AccessKeyID)
	require.Equal(t, "secret", creds.SecretAccessKey)
	require.Equal(t, "token", creds.SessionToken)

	provider, err = (ObjectStorageArguments{
		NoDefaultCredentials: true,
	}).credentialsProviderForAwsSDKv2(context.Background())
	require.Nil(t, provider)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)

	provider, err = (ObjectStorageArguments{}).credentialsProviderForAwsSDKv2(context.Background())
	require.NoError(t, err)
	require.Nil(t, provider)

	retryer := newAWSRetryer()
	release := retryer.GetInitialToken()
	require.NoError(t, release(nil))
	release, err = retryer.GetRetryToken(context.Background(), errors.New("retry me"))
	if err == nil {
		require.NoError(t, release(nil))
	}
	_ = retryer.IsErrorRetryable(errors.New("not retryable"))
	require.Greater(t, retryer.MaxAttempts(), 0)
	_, _ = retryer.RetryDelay(1, errors.New("delay"))
}

type httpTransportFunc func(*http.Request) (*http.Response, error)

func (f httpTransportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func awsStorageOver(transport httpTransportFunc) *AwsSDKv2 {
	hc := &http.Client{Transport: transport}
	return &AwsSDKv2{bucket: "bucket", client: s3.New(s3.Options{
		Region: "us-east-1", BaseEndpoint: aws.String("https://storage.example"),
		UsePathStyle: true, Credentials: aws.AnonymousCredentials{}, HTTPClient: hc,
	})}
}

type brokenBody struct {
	prefix *strings.Reader
	gate   <-chan struct{}
	ctx    context.Context
}

func (b brokenBody) Read(p []byte) (int, error) {
	if b.prefix.Len() > 0 {
		return b.prefix.Read(p)
	}
	select {
	case <-b.gate:
		return 0, io.ErrUnexpectedEOF
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	}
}

func (brokenBody) Close() error { return nil }

func rangeResponse(r *http.Request, body io.ReadCloser, size int64) *http.Response {
	return &http.Response{StatusCode: http.StatusPartialContent, Body: body, ContentLength: size,
		Header: http.Header{"Content-Length": {strconv.FormatInt(size, 10)}, "Etag": {`"v1"`}}, Request: r}
}

func TestBodyRetryWaitsForRoomAgain(t *testing.T) {
	for _, tc := range []struct {
		name          string
		failInHeaders bool
	}{
		{"baseline_initial_get_failure", true},
		{"retry_after_reading_body_prefix", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			fs, _, _ := newPrefetchRangeFS(t, 0, 4096)
			free := occupy(t, fs.server, foregroundRequest, fs.server.capacity-1)
			defer free()
			started, gate := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			var gets, heads, headsAtRetry atomic.Int32
			fs.server.raw = awsStorageOver(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodHead {
					heads.Add(1)
					return &http.Response{StatusCode: http.StatusOK, ContentLength: 8,
						Header: http.Header{"Content-Length": {"8"}}, Body: http.NoBody, Request: r}, nil
				}
				if gets.Add(1) == 1 {
					close(started)
					if tc.failInHeaders {
						select {
						case <-gate:
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
						return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header),
							Body: io.NopCloser(strings.NewReader("<Error><Code>SlowDown</Code></Error>")), Request: r}, nil
					}
					body := brokenBody{prefix: strings.NewReader("abcd"), gate: gate, ctx: r.Context()}
					return rangeResponse(r, body, 8), nil
				}
				headsAtRetry.Store(heads.Load())
				data := "abcdefgh"
				if r.Header.Get("Range") == "bytes=4-7" {
					data = data[4:]
				}
				return rangeResponse(r, io.NopCloser(strings.NewReader(data)), int64(len(data))), nil
			})
			read := make(chan error, 1)
			go func() {
				vec := &IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{{Size: 8}}}
				err := fs.Read(ctx, vec)
				vec.Release()
				read <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("the first GET did not start")
			}
			stat := make(chan error, 1)
			go func() {
				_, err := fs.StatFile(ctx, "object")
				stat <- err
			}()
			require.Eventually(t, waitingFor(fs.server, foregroundRequest, 1), 5*time.Second, time.Millisecond)
			release()
			require.NoError(t, <-read)
			require.NoError(t, <-stat)
			require.EqualValues(t, 2, gets.Load())
			require.EqualValues(t, 1, headsAtRetry.Load(), "the GET retried ahead of a request already waiting for room")
		})
	}
}

func TestStreamRetryReadsOneVersion(t *testing.T) {
	for _, tc := range []struct {
		name    string
		replace bool
	}{
		{"baseline_retry_same_object", false},
		{"retry_after_delete_and_recreate", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			fs, _, _ := newPrefetchRangeFS(t, 0, 4096)
			gate := make(chan struct{})
			var deleted, replaced atomic.Bool
			var gets atomic.Int32
			fs.server.raw = awsStorageOver(func(r *http.Request) (*http.Response, error) {
				switch r.Method {
				case http.MethodDelete:
					deleted.Store(true)
					return &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
				case http.MethodPut:
					defer r.Body.Close()
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						return nil, err
					}
					replaced.Store(true)
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
				}
				if gets.Add(1) == 1 {
					body := brokenBody{prefix: strings.NewReader("old!"), gate: gate, ctx: r.Context()}
					return rangeResponse(r, body, 8), nil
				}
				data := "aaaa"
				if replaced.Load() {
					// The replacement is another version: a read that must match the
					// first one fails its precondition, as on S3.
					if r.Header.Get("If-Match") == `"v1"` {
						return &http.Response{StatusCode: http.StatusPreconditionFailed, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
					}
					data = "bbbb"
				} else if deleted.Load() {
					return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
				}
				return rangeResponse(r, io.NopCloser(strings.NewReader(data)), 4), nil
			})
			var stream io.ReadCloser
			vector := &IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{{Size: 8, ReadCloserForRead: &stream}}}
			require.NoError(t, fs.Read(ctx, vector))
			defer stream.Close()
			prefix := make([]byte, 4)
			_, err := io.ReadFull(stream, prefix)
			require.NoError(t, err)
			require.Equal(t, "old!", string(prefix))
			if tc.replace {
				require.NoError(t, fs.Delete(ctx, "object"))
				writeCtx := context.WithValue(ctx, exclusiveWriteKey{}, true)
				require.NoError(t, fs.Write(writeCtx, IOVector{FilePath: "object", Policy: SkipAllCache,
					Entries: []IOEntry{{Size: 8, Data: []byte("new!bbbb")}}}))
				require.True(t, replaced.Load())
			}
			close(gate)
			tail, err := io.ReadAll(stream)
			if tc.replace && (moerr.IsMoErrCode(err, moerr.ErrFileNotFound) || errors.Is(err, ErrObjectChanged)) {
				return
			}
			require.NoError(t, err)
			require.Equal(t, "old!aaaa", string(prefix)+string(tail), "the stream resumed on a replacement object")
		})
	}
}
