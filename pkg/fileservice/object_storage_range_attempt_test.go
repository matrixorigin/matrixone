// Copyright 2026 Matrix Origin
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
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aliyun/aliyun-oss-go-sdk/oss"
	aliyuncredentials "github.com/aliyun/credentials-go/credentials"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tencentyun/cos-go-sdk-v5"
)

func rangeHTTPTestSDK(t *testing.T, name string, srv *httptest.Server, transport http.RoundTripper) ObjectStorage {
	t.Helper()
	switch name {
	case "aws":
		return newTestAWSClientWithRetryer(t, srv, wrapRoundTripper(transport), newAWSRetryer)
	case "cos":
		return newTestCOSClientWithTransport(t, srv, &cos.AuthorizationTransport{
			SecretID: "test-id", SecretKey: "test-key", Transport: wrapRoundTripper(transport),
		})
	case "oss":
		srv.Client().Transport = wrapRoundTripper(transport)
		client, err := oss.New(srv.URL, "id", "secret", oss.ForcePathStyle(true), oss.HTTPClient(srv.Client()))
		require.NoError(t, err)
		bucket, err := client.Bucket("bucket")
		require.NoError(t, err)
		return &AliyunSDK{bucket: bucket}
	case "minio":
		sdk := &MinioSDK{
			endpoint: strings.TrimPrefix(srv.URL, "http://"), bucket: "bucket",
			options: minio.Options{Region: "us-east-1", Creds: credentials.NewStaticV4("id", "secret", ""), Transport: wrapRoundTripper(transport)},
		}
		require.NoError(t, sdk.newClients())
		return sdk
	default:
		t.Fatalf("unknown backend %q", name)
		return nil
	}
}

// Give the transport three valid bytes before it blocks. Expose two normally
// and return the third together with the canceled network read's error.
type rangeHTTPPartialBody struct {
	io.ReadCloser
	entered chan struct{}
	reads   int
}

func (b *rangeHTTPPartialBody) Read(p []byte) (int, error) {
	b.reads++
	switch b.reads {
	case 1:
		return io.ReadFull(b.ReadCloser, p[:2])
	case 2:
		n, err := io.ReadFull(b.ReadCloser, p[:1])
		if err != nil {
			return n, err
		}
		close(b.entered)
		m, err := b.ReadCloser.Read(p[1:])
		return n + m, err
	default:
		return b.ReadCloser.Read(p)
	}
}

func TestRangeAttemptCondition(t *testing.T) {
	cases := []struct {
		name        string
		expected    *ObjectIdentity
		wantIfMatch string
		wantVersion string
	}{
		{name: "nil"},
		{name: "strong_etag_only", expected: &ObjectIdentity{ETag: `"abc"`}, wantIfMatch: `"abc"`},
		{name: "version_only", expected: &ObjectIdentity{VersionID: "v1"}, wantVersion: "v1"},
		{name: "version_and_strong_etag", expected: &ObjectIdentity{ETag: `"abc"`, VersionID: "v1"}, wantIfMatch: `"abc"`},
		{name: "version_and_weak_etag", expected: &ObjectIdentity{ETag: `W/"abc"`, VersionID: "v1"}, wantVersion: "v1"},
		{name: "version_and_wildcard_etag", expected: &ObjectIdentity{ETag: `*`, VersionID: "v1"}, wantVersion: "v1"},
		{name: "version_and_etag_list", expected: &ObjectIdentity{ETag: `"a", "b"`, VersionID: "v1"}, wantVersion: "v1"},
		{name: "weak_etag_only", expected: &ObjectIdentity{ETag: `W/"abc"`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ifMatch, versionID := rangeAttemptCondition(tc.expected)
			require.Equal(t, tc.wantIfMatch, ifMatch)
			require.Equal(t, tc.wantVersion, versionID)
		})
	}
}

func TestBufferedRangeRecoveryHTTP(t *testing.T) {
	const (
		data    = "0123456789abcdefghij"
		etag    = `"test-etag"`
		version = "v+1="
		start   = 4
		end     = 14
	)
	for _, backend := range []string{"aws", "cos", "minio", "oss"} {
		t.Run(backend, func(t *testing.T) {
			for _, mode := range []string{"etag", "version", "version_and_etag", "version_and_weak_etag", "precondition_failed", "deleted_version", "ignored_range",
				"start_conflict", "length_conflict", "size_conflict", "etag_conflict", "version_conflict", "no_identity", "weak_identity"} {
				t.Run(mode, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					defer cancel()
					stalls := mode != "ignored_range" && mode != "start_conflict" && mode != "length_conflict"
					withoutIdentity := mode == "no_identity" || mode == "weak_identity"
					resumable := stalls && !withoutIdentity
					versioned := mode == "version" || mode == "version_and_etag" || mode == "version_and_weak_etag" || mode == "version_conflict" || mode == "deleted_version"
					expectVersionParam := mode == "version" || mode == "deleted_version" || mode == "version_and_weak_etag"
					versionHeader := "x-amz-version-id"
					requestID := "x-amz-request-id"
					switch backend {
					case "cos":
						versionHeader, requestID = "x-cos-version-id", "x-cos-request-id"
					case "oss":
						versionHeader, requestID = "x-oss-version-id", "x-oss-request-id"
					}

					var calls atomic.Int64
					seen := make(chan *http.Request, 4)
					oldCanceled := make(chan struct{})
					finishSameBody := make(chan struct{})
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						call := calls.Add(1)
						seen <- r.Clone(ctx)
						lo, total, status := start, len(data), http.StatusPartialContent
						replyTag, replyVersion := etag, version
						switch mode {
						case "no_identity", "version", "deleted_version":
							replyTag = ""
						case "weak_identity", "version_and_weak_etag":
							replyTag = "W/" + etag
						}
						if call == 2 {
							if (mode == "version_and_etag" || mode == "version_conflict") && r.URL.Query().Get("versionId") != "" {
								// Simulate a GetObject-only IAM policy that rejects versioned requests.
								w.Header().Set("Content-Type", "application/xml")
								w.WriteHeader(http.StatusForbidden)
								_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>GetObjectVersion denied</Message></Error>")
								return
							}
							if mode == "version_and_weak_etag" && r.Header.Get("If-Match") != "" {
								// Weak tags fail HTTP If-Match strong comparison even when unchanged.
								w.Header().Set("Content-Type", "application/xml")
								w.WriteHeader(http.StatusPreconditionFailed)
								_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code><Message>weak etag</Message></Error>")
								return
							}
							lo += 3
							switch mode {
							case "precondition_failed", "deleted_version":
								status, code := http.StatusPreconditionFailed, "PreconditionFailed"
								if mode == "deleted_version" {
									status, code = http.StatusNotFound, "NoSuchVersion"
								}
								w.Header().Set("Content-Type", "application/xml")
								w.WriteHeader(status)
								if backend == "oss" && mode == "precondition_failed" {
									_, _ = io.WriteString(w, "malformed error body")
								} else {
									_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>fixture</Message></Error>", code)
								}
								return
							case "size_conflict":
								total++
							case "etag_conflict":
								replyTag = `"different"`
							case "version_conflict":
								replyVersion = "different"
							}
						}
						switch mode {
						case "ignored_range":
							status = http.StatusOK // Even a forged valid Content-Range cannot make a 200 safe.
						case "start_conflict":
							lo--
						}
						length := end - lo
						if mode == "length_conflict" {
							length--
						}
						if replyTag != "" {
							w.Header().Set("ETag", replyTag)
						}
						if versioned {
							w.Header().Set(versionHeader, replyVersion)
						}
						w.Header().Set(requestID, "range-req-"+strconv.FormatInt(call, 10))
						w.Header().Set("Last-Modified", time.Unix(1, 0).UTC().Format(http.TimeFormat))
						w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", lo, end-1, total))
						w.Header().Set("Content-Length", strconv.Itoa(length))
						w.WriteHeader(status)
						if call == 1 && stalls {
							_, _ = io.WriteString(w, data[lo:lo+3])
							w.(http.Flusher).Flush()
							select {
							case <-finishSameBody:
								_, _ = io.WriteString(w, data[lo+3:end])
							case <-r.Context().Done():
								close(oldCanceled)
							case <-ctx.Done():
							}
							return
						}
						_, _ = io.WriteString(w, data[lo:lo+length])
					}))
					t.Cleanup(srv.Close)
					transport := &http.Transport{MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1}
					t.Cleanup(transport.CloseIdleConnections)
					entered := make(chan struct{})
					wrapped := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
						resp, err := transport.RoundTrip(req)
						if err == nil && stalls && req.Header.Get("Range") == rangeHeader(start, end) {
							resp.Body = &rangeHTTPPartialBody{ReadCloser: resp.Body, entered: entered}
						}
						return resp, err
					})
					g := newObjectStorageServer(rangeHTTPTestSDK(t, backend, srv, wrapped), 1)
					clock := newRangeTestClock(g)
					room, err := g.acquire(ctx)
					require.NoError(t, err)
					buf := make([]byte, end-start)
					o := newBufferDownload(buf, g, 0, foregroundRequest)
					ready := make(chan error, 1)
					if stalls {
						go o.waitFor(ctx, 0, end-start)
						waitForRangeDownloadReader(t, o, 1)
					}
					go func() {
						err := g.readBufferedRange(ctx, ctx, room, "obj", rangeRead{
							key: "obj", start: start, end: end, buf: buf, progress: fillProgress{download: o},
						})
						o.endWith(err == nil, err)
						ready <- err
					}()
					first := receiveRangeTest(t, seen)
					require.Equal(t, http.MethodGet, first.Method)
					require.Equal(t, "bytes=4-13", first.Header.Get("Range"))
					require.Empty(t, first.Header.Get("If-Match"))
					require.Empty(t, first.URL.Query().Get("versionId"))
					if stalls {
						receiveRangeTest(t, entered)
						clock.advance(5 * time.Second)
					}
					if withoutIdentity {
						close(finishSameBody)
					}
					if resumable {
						second := receiveRangeTest(t, seen)
						require.Equal(t, "bytes=7-13", second.Header.Get("Range"))
						require.NotEqual(t, first.RemoteAddr, second.RemoteAddr, "stalled connection must not be reused")
						if expectVersionParam {
							require.Equal(t, version, second.URL.Query().Get("versionId"))
							require.Empty(t, second.Header.Get("If-Match"))
						} else {
							require.Equal(t, etag, second.Header.Get("If-Match"))
							require.Empty(t, second.URL.Query().Get("versionId"))
						}
						receiveRangeTest(t, oldCanceled)
					}
					err = receiveRangeTest(t, ready)
					switch mode {
					case "etag", "version", "version_and_etag", "version_and_weak_etag", "no_identity", "weak_identity":
						require.NoError(t, err)
						require.Equal(t, data[start:end], string(buf))
					case "ignored_range", "start_conflict", "length_conflict":
						require.Error(t, err)
						require.Zero(t, o.writtenFrom(0))
						require.Equal(t, make([]byte, end-start), buf)
					default:
						require.ErrorIs(t, err, ErrObjectChanged)
						require.EqualValues(t, 3, o.writtenFrom(0))
						require.Equal(t, data[start:start+3], string(buf[:3]))
						require.True(t, bytes.Equal(make([]byte, end-start-3), buf[3:]))
					}
					want := int64(1)
					if resumable {
						want++
					}
					require.Equal(t, want, calls.Load())
					running, waiting := g.counts()
					require.Empty(t, g.rangeRecoveries)
					require.Zero(t, running)
					require.Zero(t, waiting)
				})
			}
		})
	}
}

func waitForRangeDownloadReader(t *testing.T, o *objectDownload, count int) {
	t.Helper()
	require.Eventually(t, func() bool {
		o.mu.Lock()
		defer o.mu.Unlock()
		return o.foregroundWaiters == count
	}, 10*time.Second, time.Millisecond)
}

func TestBufferedRangeRecoveryIgnoresHTTPSetup(t *testing.T) {
	const data = "0123456789"
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	physical, response := make(chan struct{}), make(chan struct{})
	var gets atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			select {
			case <-physical:
			case <-ctx.Done():
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		gets.Add(1)
		w.Header().Set("Content-Range", "bytes 0-9/10")
		w.Header().Set("Content-Length", "10")
		w.Header().Set("ETag", `"fixture"`)
		select {
		case <-response:
		case <-ctx.Done():
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, data)
	}))
	t.Cleanup(srv.Close)
	transport := &http.Transport{MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1}
	t.Cleanup(transport.CloseIdleConnections)
	occupied, wantConn, haveConn := make(chan struct{}), make(chan struct{}), make(chan struct{})
	hold := make(chan error, 1)
	holdReq, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { close(occupied) },
	}), http.MethodGet, srv.URL+"/hold", nil)
	require.NoError(t, err)
	go func() {
		resp, err := transport.RoundTrip(holdReq)
		if err == nil {
			err = resp.Body.Close()
		}
		hold <- err
	}()
	receiveRangeTest(t, occupied)
	raw := rangeHTTPTestSDK(t, "aws", srv, roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return transport.RoundTrip(r.WithContext(httptrace.WithClientTrace(r.Context(), &httptrace.ClientTrace{
			GetConn: func(string) { close(wantConn) },
			GotConn: func(httptrace.GotConnInfo) { close(haveConn) },
		})))
	}))

	fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
	fs.server.raw = raw
	clock := newRangeTestClock(fs.server)
	done := startRangeTestRead(ctx, fs, 0, int64(len(data)))
	receiveRangeTest(t, wantConn)
	waitRangeReaders(t, fs, 1)
	clock.advance(20 * time.Second)
	require.Zero(t, gets.Load())
	require.Zero(t, clock.timerCount())
	close(physical)
	require.NoError(t, receiveRangeTest(t, hold))
	receiveRangeTest(t, haveConn)
	clock.advance(20 * time.Second)
	require.Zero(t, clock.timerCount())
	close(response)

	got := receiveRangeTest(t, done)
	require.NoError(t, got.err)
	require.Equal(t, data, string(got.data))
	require.EqualValues(t, 1, gets.Load())
	assertRangeReleased(t, fs)
}

func TestBufferedRangeRecoveryIgnoresStreamConsumerPause(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const data = "0123456789"
	var gets atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		w.Header().Set("Content-Range", "bytes 0-9/10")
		w.Header().Set("Content-Length", "10")
		w.Header().Set("ETag", `"fixture"`)
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, data)
	}))
	t.Cleanup(srv.Close)
	fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
	fs.server.raw = newTestAWSClient(t, srv)
	fs.streams = fs.server.raw
	clock := newRangeTestClock(fs.server)
	var stream io.ReadCloser
	vec := &IOVector{FilePath: "object", Policy: 272, Entries: []IOEntry{{Size: int64(len(data)), ReadCloserForRead: &stream}}}
	require.NoError(t, fs.Read(ctx, vec))
	defer vec.Release()
	require.NotNil(t, stream)
	defer stream.Close()
	prefix := make([]byte, 2)
	_, err := io.ReadFull(stream, prefix)
	require.NoError(t, err)
	clock.advance(25 * time.Second)
	require.Zero(t, clock.timerCount())
	got, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.Equal(t, data, string(prefix)+string(got))
	require.EqualValues(t, 1, gets.Load())
	require.Zero(t, heldRoom(fs.server))
}

func TestRangeAttemptCOSNormalizesOpenCancellation(t *testing.T) {
	for _, cause := range []error{context.Canceled, errAttemptStalled} {
		t.Run(cause.Error(), func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			started := make(chan struct{})
			var calls atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				close(started)
				<-r.Context().Done()
			}))
			t.Cleanup(srv.Close)
			sdk := newTestCOSClient(t, srv)
			done := make(chan error, 1)
			go func() {
				_, _, err := sdk.openRangeAttempt(ctx, "key", 0, 10, nil)
				done <- err
			}()
			receiveRangeTest(t, started)
			cancel(cause)
			require.ErrorIs(t, receiveRangeTest(t, done), context.Canceled)
			require.ErrorIs(t, context.Cause(ctx), cause)
			require.EqualValues(t, 1, calls.Load())
		})
	}
}

// Read through the first truncated HTTP response in one call, so the partial
// bytes and the transport error reach the shared writer together.
type rangeTransientTestBody struct {
	io.ReadCloser
	closed  *atomic.Bool
	partial bool
	reset   bool
}

func (b *rangeTransientTestBody) Read(p []byte) (int, error) {
	if !b.partial {
		return b.ReadCloser.Read(p)
	}
	n, err := io.ReadFull(b.ReadCloser, p)
	if b.reset && err != nil {
		err = syscall.ECONNRESET
	}
	return n, err
}

func (b *rangeTransientTestBody) Close() error {
	b.closed.Store(true)
	return b.ReadCloser.Close()
}

func TestBufferedRangeTransientHTTP(t *testing.T) {
	const (
		data    = "0123456789abcdefghij"
		start   = 4
		end     = 14
		prefix  = 3
		version = "version+1"
	)
	for _, backend := range []string{"aws", "cos", "minio", "oss"} {
		t.Run(backend, func(t *testing.T) {
			cases := []string{
				"open_503", "open_429", "open_reset", "body_eof", "body_empty_tag", "body_unknown_size", "body_version_reset",
				"body_version_only_reset", "body_version_weak_etag_reset",
				"body_no_identity", "body_zero_no_identity", "not_found", "forbidden", "bad_request", "truncated_bad_request",
			}
			switch backend {
			case "aws":
				cases = append(cases, "open_request_timeout", "open_throttling")
			case "minio":
				cases = append(cases, "open_request_timeout", "open_expired_token", "open_truncated_slow_down", "open_truncated_expired_token")
			}
			for _, name := range cases {
				t.Run(name, func(t *testing.T) {
					status := map[string]int{
						"open_503": 503, "open_429": 429, "not_found": 404, "forbidden": 403, "bad_request": 400,
						"truncated_bad_request": 400, "open_request_timeout": 400, "open_throttling": 400, "open_expired_token": 403,
						"open_truncated_slow_down": 400, "open_truncated_expired_token": 403,
					}[name]
					code := map[string]string{
						"open_request_timeout": "RequestTimeout", "open_throttling": "Throttling", "open_expired_token": "ExpiredToken",
						"open_truncated_slow_down": "SlowDown", "open_truncated_expired_token": "ExpiredToken",
					}[name]
					if code == "" {
						code = "Fixture"
					}
					truncatedWithCode := strings.HasPrefix(name, "open_truncated_")
					etag := `"fixture"`
					if name == "body_empty_tag" {
						etag = `""`
					}
					bodyFailure := strings.HasPrefix(name, "body_")
					versioned := name == "body_version_reset" || name == "body_version_only_reset" || name == "body_version_weak_etag_reset"
					expectVersionParam := name == "body_version_only_reset" || name == "body_version_weak_etag_reset"
					noIdentity := name == "body_no_identity" || name == "body_zero_no_identity"
					bodyBytes := prefix
					if name == "body_zero_no_identity" {
						bodyBytes = 0
					}
					retry := name != "body_no_identity" && (bodyFailure || strings.HasPrefix(name, "open_"))
					ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
					defer cancel()
					message := "test provider error"
					if name == "bad_request" || name == "forbidden" {
						message = "connection reset by peer"
					}

					versionHeader := "x-amz-version-id"
					if backend == "cos" {
						versionHeader = "x-cos-version-id"
					} else if backend == "oss" {
						versionHeader = "x-oss-version-id"
					}
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						first := r.Header.Get("test-first-attempt") == "true"
						if first && status > 0 {
							w.Header().Set("Content-Type", "application/xml")
							if name == "truncated_bad_request" || truncatedWithCode {
								w.Header().Set("Content-Length", "512")
								if truncatedWithCode {
									w.Header().Set("x-minio-error-code", code)
								}
								w.WriteHeader(status)
								_, _ = io.WriteString(w, "<Error>")
								return
							}
							w.WriteHeader(status)
							// AWS also sees a 429 without a modeled throttling code.
							_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>%s</Message></Error>", code, message)
							return
						}
						if !first && name == "body_version_reset" && r.URL.Query().Get("versionId") != "" {
							w.Header().Set("Content-Type", "application/xml")
							w.WriteHeader(http.StatusForbidden)
							_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>GetObjectVersion denied</Message></Error>")
							return
						}
						if !first && name == "body_version_weak_etag_reset" && r.Header.Get("If-Match") != "" {
							w.Header().Set("Content-Type", "application/xml")
							w.WriteHeader(http.StatusPreconditionFailed)
							_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code><Message>weak etag</Message></Error>")
							return
						}
						offset := start
						if !first && bodyFailure {
							offset += bodyBytes
						}
						switch {
						case name == "body_version_only_reset":
						case name == "body_version_weak_etag_reset":
							w.Header().Set("ETag", "W/"+etag)
						case !noIdentity || !first:
							w.Header().Set("ETag", etag)
						}
						if versioned {
							w.Header().Set(versionHeader, version)
						}
						w.Header().Set("Last-Modified", time.Unix(1, 0).UTC().Format(http.TimeFormat))
						total := strconv.Itoa(len(data))
						if first && name == "body_unknown_size" {
							total = "*"
						}
						w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%s", offset, end-1, total))
						w.Header().Set("Content-Length", strconv.Itoa(end-offset))
						w.WriteHeader(http.StatusPartialContent)
						if first && bodyFailure {
							_, _ = io.WriteString(w, data[offset:offset+bodyBytes])
							w.(http.Flusher).Flush()
							return
						}
						_, _ = io.WriteString(w, data[offset:end])
					}))
					t.Cleanup(srv.Close)
					httpTransport := &http.Transport{MaxConnsPerHost: 1}
					t.Cleanup(httpTransport.CloseIdleConnections)
					seen := make(chan *http.Request, 4)
					var calls atomic.Int64
					var firstClosed atomic.Bool
					transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
						first := calls.Add(1) == 1
						seen <- req.Clone(req.Context())
						if first && name == "open_reset" {
							return nil, syscall.ECONNRESET
						}
						req = req.Clone(req.Context())
						req.Header.Set("test-first-attempt", strconv.FormatBool(first))
						resp, err := httpTransport.RoundTrip(req)
						if err == nil && first {
							resp.Body = &rangeTransientTestBody{ReadCloser: resp.Body, closed: &firstClosed,
								partial: bodyFailure, reset: versioned}
						}
						return resp, err
					})
					g := newObjectStorageServer(rangeHTTPTestSDK(t, backend, srv, transport), 1)
					newRangeTestClock(g)
					backoffs := make(chan time.Duration, 2)
					resume := make(chan struct{})
					g.rangeRecovery.wait = func(ctx context.Context, delay time.Duration) error {
						backoffs <- delay
						if !retry {
							return errors.New("unexpected retry")
						}
						select {
						case <-resume:
							return ctx.Err()
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					room, err := g.acquire(ctx)
					require.NoError(t, err)
					defer room.end()
					buf := make([]byte, end-start)
					o := newBufferDownload(buf, g, 0, foregroundRequest)
					done := make(chan error, 1)
					go func() {
						done <- g.readBufferedRange(ctx, ctx, room, "obj", rangeRead{
							key: "obj", start: start, end: end, buf: buf, progress: fillProgress{download: o},
						})
					}()
					first := receiveRangeTest(t, seen)
					require.Equal(t, rangeHeader(start, end), first.Header.Get("Range"))
					if !retry {
						require.Error(t, receiveRangeTest(t, done))
						require.Empty(t, backoffs)
						require.EqualValues(t, 1, calls.Load())
						if bodyFailure {
							require.True(t, firstClosed.Load())
							require.EqualValues(t, prefix, o.writtenFrom(0))
							require.Equal(t, data[start:start+prefix], string(buf[:prefix]))
						}
						return
					}

					select {
					case delay := <-backoffs:
						require.Equal(t, initialRetryInterval, delay)
					case err := <-done:
						t.Fatalf("range ended before the expected retry: %v", err)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					require.EqualValues(t, 1, calls.Load(), "only the outer loop retries")
					if backend == "minio" && name == "open_503" {
						// The provider error itself canceled Core's iterator. The
						// runner's deferred cancel(nil) would yield context.Canceled.
						var apiErr minio.ErrorResponse
						require.ErrorAs(t, context.Cause(first.Context()), &apiErr)
						require.Equal(t, http.StatusServiceUnavailable, apiErr.StatusCode)
					}
					if truncatedWithCode {
						var apiErr minio.ErrorResponse
						require.ErrorAs(t, context.Cause(first.Context()), &apiErr)
						require.Equal(t, code, apiErr.Code)
						require.Equal(t, status, apiErr.StatusCode)
					}
					if name != "open_reset" {
						require.True(t, firstClosed.Load(), "close the response before backoff")
					}
					require.Zero(t, heldRoom(g))
					require.Empty(t, g.rangeRecoveries, "transient retries must leave recovery permits available")
					competitor, err := g.acquire(ctx)
					require.NoError(t, err)
					defer competitor.end()
					close(resume)
					require.Eventually(t, waitingFor(g, foregroundRequest, 1), 5*time.Second, time.Millisecond)
					require.EqualValues(t, 1, calls.Load(), "reopen waits for room")
					competitor.end()

					second := receiveRangeTest(t, seen)
					offset := start
					if bodyFailure {
						offset += bodyBytes
					}
					require.Equal(t, rangeHeader(int64(offset), end), second.Header.Get("Range"))
					if expectVersionParam {
						require.Equal(t, version, second.URL.Query().Get("versionId"))
						require.Empty(t, second.Header.Get("If-Match"))
					} else if bodyFailure && bodyBytes > 0 {
						require.Equal(t, etag, second.Header.Get("If-Match"))
						require.Empty(t, second.URL.Query().Get("versionId"))
					} else {
						require.Empty(t, second.Header.Get("If-Match"))
						require.Empty(t, second.URL.Query().Get("versionId"))
					}
					require.NoError(t, receiveRangeTest(t, done))
					require.Equal(t, data[start:end], string(buf))
					require.EqualValues(t, 2, calls.Load())
					require.Zero(t, heldRoom(g))
					require.Empty(t, g.rangeRecoveries)
				})
			}
		})
	}
}

type signalRangeHTTPBody struct {
	io.ReadCloser
	entered chan struct{}
}

func (b *signalRangeHTTPBody) Read(p []byte) (int, error) {
	if b.entered != nil {
		close(b.entered)
		b.entered = nil
	}
	return b.ReadCloser.Read(p)
}

func writeRangeHTTP(w http.ResponseWriter, data string, offset int) {
	w.Header().Set("ETag", `"fixture"`)
	w.Header().Set("Last-Modified", time.Unix(1, 0).UTC().Format(http.TimeFormat))
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, len(data)-1, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(data)-offset))
	w.WriteHeader(http.StatusPartialContent)
}

func TestBufferedRangeRecoveryBoundsSDKErrorBody(t *testing.T) {
	const data = "0123456789"
	for _, backend := range []string{"aws", "cos", "minio", "oss"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			var calls atomic.Int64
			requests := make(chan *http.Request, 8)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				requests <- r.Clone(r.Context())
				if n == 2 {
					w.Header().Set("Content-Type", "application/xml")
					w.Header().Set("Content-Length", "1024")
					w.WriteHeader(http.StatusForbidden)
					_, _ = io.WriteString(w, "<Error>")
				} else {
					writeRangeHTTP(w, data, 0)
				}
				if n <= 3 {
					w.(http.Flusher).Flush()
					select {
					case <-r.Context().Done():
					case <-ctx.Done():
					}
					return
				}
				_, _ = io.WriteString(w, data)
			}))
			t.Cleanup(srv.Close)
			physical := &http.Transport{MaxConnsPerHost: 1}
			t.Cleanup(physical.CloseIdleConnections)
			reading := make(chan chan struct{}, 4)
			transport := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := physical.RoundTrip(r)
				if err == nil {
					entered := make(chan struct{})
					reading <- entered
					resp.Body = &signalRangeHTTPBody{ReadCloser: resp.Body, entered: entered}
				}
				return resp, err
			})
			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			fs.server.raw = rangeHTTPTestSDK(t, backend, srv, transport)
			fs.server.rangeRecoveries = make(chan struct{}, 1)
			clock := newRangeTestClock(fs.server)
			first := startRangeTestRead(ctx, fs, 0, int64(len(data)))
			receiveRangeTest(t, receiveRangeTest(t, reading))
			req := receiveRangeTest(t, requests)
			require.Empty(t, req.Header.Get("If-Match"))
			if backend == "cos" {
				require.Contains(t, req.Header.Get("Authorization"), "q-ak=test-id")
			}
			waitRangeReaders(t, fs, 1)
			clock.advance(fs.server.rangeRecovery.noBytes)
			receiveRangeTest(t, receiveRangeTest(t, reading))
			req = receiveRangeTest(t, requests)
			require.Equal(t, `"fixture"`, req.Header.Get("If-Match"))
			require.Equal(t, rangeHeader(0, int64(len(data))), req.Header.Get("Range"))
			if backend == "cos" {
				require.Contains(t, req.Header.Get("Authorization"), "q-ak=test-id")
			}
			require.Len(t, fs.server.rangeRecoveries, 1)
			clock.advance(fs.server.rangeRecovery.noBytes - time.Millisecond)
			require.Empty(t, first)
			require.Len(t, fs.server.rangeRecoveries, 1)
			clock.advance(time.Millisecond)
			require.ErrorIs(t, receiveRangeTest(t, first).err, errRangeOpenTimeout)
			require.EqualValues(t, 2, calls.Load())
			assertRangeReleased(t, fs)

			// A new fill gets the same sole recovery permit and physical slot.
			next := startRangeTestRead(ctx, fs, 0, int64(len(data)))
			receiveRangeTest(t, receiveRangeTest(t, reading))
			require.Empty(t, receiveRangeTest(t, requests).Header.Get("If-Match"))
			waitRangeReaders(t, fs, 1)
			clock.advance(fs.server.rangeRecovery.noBytes)
			got := receiveRangeTest(t, next)
			require.NoError(t, got.err)
			require.Equal(t, data, string(got.data))
			require.Equal(t, `"fixture"`, receiveRangeTest(t, requests).Header.Get("If-Match"))
			require.EqualValues(t, 4, calls.Load())
			assertRangeReleased(t, fs)
		})
	}
}

func TestBufferedRangeAWSStalledErrorBudget(t *testing.T) {
	retry := (&AwsSDKv2{}).rangeRetryable()
	require.False(t, retry(errRangeOpenTimeout, http.StatusForbidden))
	require.True(t, retry(errRangeOpenTimeout, http.StatusServiceUnavailable))
	require.True(t, retry(errRangeOpenTimeout, http.StatusServiceUnavailable))
	require.False(t, retry(errRangeOpenTimeout, http.StatusServiceUnavailable))
}

func TestBufferedRangeMinioStalledProviderError(t *testing.T) {
	const data = "0123456789"
	for _, tc := range []struct {
		name   string
		status int
		code   string
	}{
		{"initial", http.StatusBadRequest, "SlowDown"},
		{"conditional", http.StatusForbidden, "ExpiredToken"},
		{"location", http.StatusServiceUnavailable, ""},
		{"location_ok", http.StatusOK, ""},
		{"location_exhausted", http.StatusOK, ""},
		{"exhausted", http.StatusBadRequest, "SlowDown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			location := strings.HasPrefix(tc.name, "location")
			exhausted := strings.HasSuffix(tc.name, "exhausted")
			readerReady := make(chan struct{})
			release := sync.OnceFunc(func() { close(readerReady) })
			defer release()
			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			clock := newRangeTestClock(fs.server)
			var waits, calls atomic.Int64
			fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
				waits.Add(1)
				if heldRoom(fs.server) != 0 {
					t.Error("retry backoff holds room")
				}
				return ctx.Err()
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Has("location") {
					_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
					return
				}
				if tc.name == "conditional" {
					if r.Header.Get("If-Match") == "" {
						writeRangeHTTP(w, data, 0)
						_, _ = io.WriteString(w, data[:3])
						return
					}
					writeRangeHTTP(w, data, 3)
					_, _ = io.WriteString(w, data[3:])
					return
				}
				writeRangeHTTP(w, data, 0)
				_, _ = io.WriteString(w, data)
			}))
			t.Cleanup(srv.Close)
			transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				n := calls.Add(1)
				if tc.name == "conditional" {
					if n == 1 {
						return http.DefaultTransport.RoundTrip(req)
					}
					if req.Header.Get("If-Match") != `"fixture"` || req.Header.Get("Range") != "bytes=3-9" {
						t.Error("lost conditional range")
					}
					n--
				}
				if n > 1 && !exhausted {
					return http.DefaultTransport.RoundTrip(req)
				}
				if location && !req.URL.Query().Has("location") {
					t.Error("expected bucket location lookup")
				}
				header := make(http.Header)
				header.Set("x-minio-error-code", tc.code)
				return &http.Response{
					Request: req, StatusCode: tc.status, Header: header,
					Body: io.NopCloser(readerFunc(func([]byte) (int, error) {
						<-readerReady
						clock.advance(fs.server.rangeRecovery.noBytes)
						if err := req.Context().Err(); err != nil {
							return 0, err
						}
						t.Error("watchdog did not cancel the stalled request")
						return 0, io.ErrUnexpectedEOF
					})),
				}, nil
			})
			raw := rangeHTTPTestSDK(t, "minio", srv, transport).(*MinioSDK)
			if location {
				raw.options.Region = ""
				require.NoError(t, raw.newClients())
			}
			fs.server.raw = raw
			read := startRangeTestRead(t.Context(), fs, 0, int64(len(data)))
			if exhausted {
				// Repeated timeouts can cross the idle deadline before the reader registers.
				waitRangeReaders(t, fs, 1)
			}
			release()
			got := receiveRangeTest(t, read)
			if exhausted {
				if location {
					require.ErrorIs(t, got.err, errRangeOpenTimeout)
				} else {
					var provider minio.ErrorResponse
					require.ErrorAs(t, got.err, &provider)
					require.Equal(t, tc.code, provider.Code)
					require.Equal(t, tc.status, provider.StatusCode)
				}
				require.EqualValues(t, minio.MaxRetry, calls.Load())
				require.EqualValues(t, minio.MaxRetry-1, waits.Load())
			} else {
				require.NoError(t, got.err)
				require.Equal(t, data, string(got.data))
				if tc.name == "initial" {
					require.EqualValues(t, 2, calls.Load())
				} else {
					require.EqualValues(t, 3, calls.Load())
				}
			}
			assertRangeReleased(t, fs)
		})
	}
}

func TestBufferedRangeStalled503Retry(t *testing.T) {
	const data = "0123456789"
	for _, backend := range []string{"aws", "cos", "minio", "oss"} {
		t.Run(backend, func(t *testing.T) {
			var calls atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.Header().Set("Content-Type", "application/xml")
					w.Header().Set("Content-Length", "1024")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, "<Error>")
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				writeRangeHTTP(w, data, 0)
				_, _ = io.WriteString(w, data)
			}))
			t.Cleanup(srv.Close)
			physical := &http.Transport{MaxConnsPerHost: 1}
			t.Cleanup(physical.CloseIdleConnections)
			reading := make(chan struct{})
			transport := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := physical.RoundTrip(r)
				if err == nil && resp.StatusCode == http.StatusServiceUnavailable {
					resp.Body = &signalRangeHTTPBody{ReadCloser: resp.Body, entered: reading}
				}
				return resp, err
			})
			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			fs.server.raw = rangeHTTPTestSDK(t, backend, srv, transport)
			clock := newRangeTestClock(fs.server)
			read := startRangeTestRead(t.Context(), fs, 0, int64(len(data)))
			receiveRangeTest(t, reading)
			clock.advance(fs.server.rangeRecovery.noBytes)
			got := receiveRangeTest(t, read)
			require.NoError(t, got.err)
			require.Equal(t, data, string(got.data))
			require.EqualValues(t, 2, calls.Load())
			assertRangeReleased(t, fs)
		})
	}
}

func TestBufferedRangeTruncatedConditionalError(t *testing.T) {
	const data = "0123456789"
	for _, backend := range []string{"minio", "oss"} {
		for _, status := range []int{http.StatusNotFound, http.StatusPreconditionFailed} {
			t.Run(fmt.Sprintf("%s/%d", backend, status), func(t *testing.T) {
				var calls atomic.Int64
				allowShort := make(chan struct{})
				requests := make(chan *http.Request, 4)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					n := calls.Add(1)
					requests <- r.Clone(r.Context())
					if n == 1 {
						writeRangeHTTP(w, data, 0)
						w.(http.Flusher).Flush()
						select {
						case <-allowShort:
							_, _ = io.WriteString(w, data[:3])
						case <-r.Context().Done():
						}
						return
					}
					w.Header().Set("Content-Length", "1024")
					w.WriteHeader(status)
					_, _ = io.WriteString(w, "<Error><Code>")
				}))
				t.Cleanup(srv.Close)
				fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
				fs.server.raw = rangeHTTPTestSDK(t, backend, srv, srv.Client().Transport)
				newRangeTestClock(fs.server)
				read := startRangeTestRead(t.Context(), fs, 0, int64(len(data)))
				receiveRangeTest(t, requests)
				waitRangeReaders(t, fs, 1)
				close(allowShort)
				second := receiveRangeTest(t, requests)
				require.Equal(t, `"fixture"`, second.Header.Get("If-Match"))
				require.Equal(t, "bytes=3-9", second.Header.Get("Range"))
				err := receiveRangeTest(t, read).err
				require.ErrorIs(t, err, ErrObjectChanged)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				require.EqualValues(t, 2, calls.Load())
				assertRangeReleased(t, fs)
			})
		}
	}
}

func TestBufferedRangeMinioHeaderlessFailureWithBucketLocation(t *testing.T) {
	const data = "0123456789"
	for _, failure := range []string{"eof", "reset"} {
		t.Run(failure, func(t *testing.T) {
			var locations, objects atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Has("location") {
					locations.Add(1)
					w.Header().Set("Connection", "close")
					_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
					return
				}
				if objects.Add(1) == 1 {
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					if failure == "reset" {
						if err := conn.(*net.TCPConn).SetLinger(0); err != nil {
							t.Error(err)
						}
					}
					_ = conn.Close()
					return
				}
				writeRangeHTTP(w, data, 0)
				_, _ = io.WriteString(w, data)
			}))
			t.Cleanup(srv.Close)
			physical := &http.Transport{MaxConnsPerHost: 1}
			t.Cleanup(physical.CloseIdleConnections)
			wireErrors := make(chan error, 1)
			transport := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := physical.RoundTrip(r)
				if err != nil {
					wireErrors <- err
				}
				return resp, err
			})
			raw := rangeHTTPTestSDK(t, "minio", srv, transport).(*MinioSDK)
			raw.options.Region = ""
			require.NoError(t, raw.newClients())
			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			fs.server.raw = raw
			newRangeTestClock(fs.server)
			backoff := make(chan struct{})
			resume := make(chan struct{})
			fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
				close(backoff)
				select {
				case <-resume:
				case <-ctx.Done():
				}
				return ctx.Err()
			}
			read := startRangeTestRead(t.Context(), fs, 0, int64(len(data)))
			err := receiveRangeTest(t, wireErrors)
			if failure == "reset" {
				require.ErrorIs(t, err, syscall.ECONNRESET)
			} else {
				require.ErrorIs(t, err, io.EOF)
			}
			receiveRangeTest(t, backoff)
			require.EqualValues(t, 1, locations.Load())
			require.EqualValues(t, 1, objects.Load())
			require.Zero(t, heldRoom(fs.server))
			close(resume)
			got := receiveRangeTest(t, read)
			require.NoError(t, got.err)
			require.Equal(t, data, string(got.data))
			require.EqualValues(t, 2, objects.Load())
			assertRangeReleased(t, fs)
		})
	}
}

type failingOSSCredentials struct {
	aliyuncredentials.Credential
	err   error
	calls atomic.Int64
}

func (p *failingOSSCredentials) GetCredential() (*aliyuncredentials.CredentialModel, error) {
	p.calls.Add(1)
	return nil, p.err
}

func fillAttemptSamples(t *testing.T) (uint64, float64) {
	t.Helper()
	var sample dto.Metric
	require.NoError(t, metric.FSFillAttempts.Write(&sample))
	histogram := sample.GetHistogram()
	return histogram.GetSampleCount(), histogram.GetSampleSum()
}

func TestBufferedRangeOSSCredentialRefreshFailure(t *testing.T) {
	require.Contains(t, metric.FSFillAttempts.Desc().String(), "Open attempts per recoverable buffered fill.")
	count, sum := fillAttemptSamples(t)
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	provider := &failingOSSCredentials{err: errors.New("OSS credential refresh failed")}
	client, err := newAliyunClient(ObjectStorageArguments{Endpoint: srv.URL}, toOSSCredentialProvider(provider))
	require.NoError(t, err)
	bucket, err := client.Bucket("bucket")
	require.NoError(t, err)
	fs, _, _ := newPrefetchRangeFS(t, 0, 64)
	fs.server.raw = &AliyunSDK{bucket: bucket}
	got := receiveRangeTest(t, startRangeTestRead(t.Context(), fs, 0, 64))
	require.ErrorIs(t, got.err, provider.err)
	require.EqualValues(t, 1, provider.calls.Load())
	require.Zero(t, requests.Load())
	assertRangeReleased(t, fs)
	countAfter, sumAfter := fillAttemptSamples(t)
	require.Equal(t, count+1, countAfter)
	require.Equal(t, sum+1, sumAfter)
}

func TestBufferedRangePinsIdentityThroughZeroByteRecovery503(t *testing.T) {
	const v1, v2 = "0123456789", "abcdefghij"
	for _, mode := range []string{"etag", "version_and_etag", "version_only", "version_and_weak_etag"} {
		t.Run(mode, func(t *testing.T) {
			const version = "v1+id"
			versioned := mode != "etag"
			expectVersionParam := mode == "version_only" || mode == "version_and_weak_etag"
			var calls atomic.Int64
			requests := make(chan *http.Request, 4)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := calls.Add(1)
				requests <- r.Clone(r.Context())
				if call == 1 {
					if versioned {
						w.Header().Set("x-amz-version-id", version)
					}
					switch mode {
					case "version_only":
						w.Header().Set("Last-Modified", time.Unix(1, 0).UTC().Format(http.TimeFormat))
						w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(v1)-1, len(v1)))
						w.Header().Set("Content-Length", strconv.Itoa(len(v1)))
						w.WriteHeader(http.StatusPartialContent)
					case "version_and_weak_etag":
						w.Header().Set("ETag", `W/"fixture"`)
						w.Header().Set("Last-Modified", time.Unix(1, 0).UTC().Format(http.TimeFormat))
						w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(v1)-1, len(v1)))
						w.Header().Set("Content-Length", strconv.Itoa(len(v1)))
						w.WriteHeader(http.StatusPartialContent)
					default:
						writeRangeHTTP(w, v1, 0)
					}
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				if mode == "version_and_etag" && r.URL.Query().Get("versionId") != "" {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusForbidden)
					_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>GetObjectVersion denied</Message></Error>")
					return
				}
				if expectVersionParam && r.Header.Get("If-Match") != "" {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code><Message>unexpected If-Match</Message></Error>")
					return
				}
				if call == 2 {
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code></Error>")
					return
				}
				if mode == "etag" && r.Header.Get("If-Match") == `"fixture"` {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				if expectVersionParam && r.URL.Query().Get("versionId") == version {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if mode == "version_and_etag" && r.Header.Get("If-Match") == `"fixture"` {
					// Even if the replacement object has the same strong ETag, the
					// changed VersionID must still be rejected before publishing.
					w.Header().Set("ETag", `"fixture"`)
					w.Header().Set("x-amz-version-id", "v2")
					w.Header().Set("Content-Range", "bytes 0-9/10")
					w.Header().Set("Content-Length", strconv.Itoa(len(v2)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = io.WriteString(w, v2)
					return
				}
				w.Header().Set("ETag", `"v2"`)
				w.Header().Set("x-amz-version-id", "v2")
				w.Header().Set("Content-Range", "bytes 0-9/10")
				w.Header().Set("Content-Length", strconv.Itoa(len(v2)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, v2)
			}))
			t.Cleanup(srv.Close)
			bodyRead := make(chan struct{})
			transport := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := http.DefaultTransport.RoundTrip(r)
				if err == nil && resp.StatusCode == http.StatusPartialContent && calls.Load() == 1 {
					resp.Body = &signalRangeHTTPBody{ReadCloser: resp.Body, entered: bodyRead}
				}
				return resp, err
			})
			fs, _, _ := newPrefetchRangeFS(t, 0, len(v1))
			fs.server.raw = rangeHTTPTestSDK(t, "aws", srv, transport)
			clock := newRangeTestClock(fs.server)
			read := startRangeTestRead(t.Context(), fs, 0, int64(len(v1)))
			first := receiveRangeTest(t, requests)
			require.Empty(t, first.Header.Get("If-Match"))
			require.Empty(t, first.URL.Query().Get("versionId"))
			receiveRangeTest(t, bodyRead)
			waitRangeReaders(t, fs, 1)
			clock.advance(fs.server.rangeRecovery.noBytes)
			for i := 0; i < 2; i++ {
				req := receiveRangeTest(t, requests)
				require.Equal(t, "bytes=0-9", req.Header.Get("Range"))
				if expectVersionParam {
					require.Equal(t, version, req.URL.Query().Get("versionId"))
					require.Empty(t, req.Header.Get("If-Match"))
				} else {
					require.Equal(t, `"fixture"`, req.Header.Get("If-Match"))
					require.Empty(t, req.URL.Query().Get("versionId"))
				}
			}
			got := receiveRangeTest(t, read)
			require.ErrorIs(t, got.err, ErrObjectChanged)
			require.Empty(t, got.data)
			assertRangeReleased(t, fs)
			require.Empty(t, fs.diskCache.objectFiles("object"))
			require.EqualValues(t, 3, calls.Load())
		})
	}
}

func TestBufferedRangeStallPreservesWireProtocolError(t *testing.T) {
	const data = "0123456789"
	for _, tc := range []struct {
		name  string
		bytes int
		join  error
	}{
		{name: "end", bytes: len(data)},
		{name: "partial_bytes", bytes: 3},
		{name: "no_bytes"},
		{name: "joined_cancel", bytes: len(data), join: context.Canceled},
		{name: "joined_eof", bytes: len(data), join: io.EOF},
		{name: "joined_unexpected_eof", bytes: 3, join: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if calls.Add(1) != 1 {
					var start int
					_, _ = fmt.Sscanf(req.Header.Get("Range"), "bytes=%d-", &start)
					writeRangeHTTP(w, data, start)
					_, _ = io.WriteString(w, data[start:])
					return
				}
				conn, buf, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				_, _ = io.WriteString(buf, "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-9/10\r\n"+
					"ETag: \"fixture\"\r\nTransfer-Encoding: chunked\r\n\r\n")
				if tc.bytes > 0 {
					_, _ = fmt.Fprintf(buf, "%x\r\n%sXX\r\n", tc.bytes, data[:tc.bytes])
				} else {
					_, _ = io.WriteString(buf, "!\r\n")
				}
				_ = buf.Flush()
			}))
			t.Cleanup(srv.Close)
			type wireRead struct {
				n   int
				err error
			}
			readError := make(chan wireRead, 1)
			var wireGets atomic.Int64
			transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				get := wireGets.Add(1)
				resp, err := http.DefaultTransport.RoundTrip(req)
				if get != 1 || err != nil {
					return resp, err
				}
				body := resp.Body
				resp.Body = &readCloser{r: readerFunc(func(p []byte) (int, error) {
					var n int
					var err error
					for n < len(p) && err == nil {
						var m int
						m, err = body.Read(p[n:])
						n += m
					}
					if err == nil {
						var trailing [1]byte
						_, err = body.Read(trailing[:])
					}
					if tc.join != nil {
						err = fmt.Errorf("read response: %w", errors.Join(tc.join, err))
					}
					readError <- wireRead{n, err}
					// Pause after the real wire error so the watchdog
					// wins before the fill can mark this Read returned.
					<-req.Context().Done()
					return n, err
				}), closeFunc: body.Close}
				return resp, nil
			})
			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			fs.server.raw = rangeHTTPTestSDK(t, "aws", srv, transport)
			clock := newRangeTestClock(fs.server)
			read := startRangeTestRead(t.Context(), fs, 0, int64(len(data)))
			wire := receiveRangeTest(t, readError)
			require.Error(t, wire.err)
			require.Equal(t, tc.bytes, wire.n)
			prefix := startRangeTestRead(t.Context(), fs, 0, 3)
			waitRangeReaders(t, fs, 2)
			clock.advance(fs.server.rangeRecovery.noBytes)
			for _, result := range []<-chan readResult{read, prefix} {
				got := receiveRangeTest(t, result)
				require.ErrorIs(t, got.err, wire.err)
				require.Empty(t, got.data)
			}
			require.EqualValues(t, 1, calls.Load())
			assertRangeReleased(t, fs)
			require.Empty(t, fs.diskCache.objectFiles("object"))
		})
	}
}

func TestBufferedRangeMinioHeaderlessRetryPolicy(t *testing.T) {
	t.Run("connection_aborted", func(t *testing.T) {
		testBufferedRangeMinioAborted(t, false)
	})
	t.Run("location_connection_aborted", func(t *testing.T) {
		testBufferedRangeMinioAborted(t, true)
	})
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"canceled", context.Canceled},
		{"deadline", context.DeadlineExceeded},
		{"protocol", &http.ProtocolError{ErrorString: "invalid HTTP response"}},
		{"tls_record", tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}},
		{"tls_remote_alert", &net.OpError{Op: "remote error", Err: errors.New("tls: certificate required")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(srv.Close)
			var calls atomic.Int64
			raw := rangeHTTPTestSDK(t, "minio", srv, roundTripperFunc(func(_ *http.Request) (*http.Response, error) {
				calls.Add(1)
				return nil, tc.err
			}))
			g := newObjectStorageServer(raw, 1)
			newRangeTestClock(g)
			ctx := t.Context()
			room, err := g.acquire(ctx)
			require.NoError(t, err)
			buf := make([]byte, 10)
			o := newBufferDownload(buf, g, 0, foregroundRequest)
			err = g.readBufferedRange(ctx, ctx, room, "object", rangeRead{
				key: "object", end: int64(len(buf)), buf: buf, progress: fillProgress{download: o},
			})
			require.ErrorIs(t, err, tc.err)
			require.EqualValues(t, 1, calls.Load())
			require.Zero(t, heldRoom(g))
		})
	}
	t.Run("certificate", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.NotFoundHandler())
		t.Cleanup(srv.Close)
		physical := &http.Transport{}
		t.Cleanup(physical.CloseIdleConnections)
		var calls atomic.Int64
		transport := wrapRoundTripper(roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			calls.Add(1)
			return physical.RoundTrip(req)
		}))
		raw := &MinioSDK{endpoint: strings.TrimPrefix(srv.URL, "https://"), bucket: "bucket",
			options: minio.Options{Secure: true, Region: "us-east-1", Transport: transport,
				Creds: credentials.NewStaticV4("id", "secret", "")}}
		require.NoError(t, raw.newClients())
		fs, _, _ := newPrefetchRangeFS(t, 0, 10)
		fs.server.raw = raw
		newRangeTestClock(fs.server)
		got := receiveRangeTest(t, startRangeTestRead(t.Context(), fs, 0, 10))
		var verification *tls.CertificateVerificationError
		require.ErrorAs(t, got.err, &verification)
		require.EqualValues(t, 1, calls.Load())
		assertRangeReleased(t, fs)
	})
}

func testBufferedRangeMinioAborted(t *testing.T, failLocation bool) {
	t.Helper()
	const data = "0123456789"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("location") {
			_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
			return
		}
		writeRangeHTTP(w, data, 0)
		_, _ = io.WriteString(w, data)
	}))
	t.Cleanup(srv.Close)
	failed := make(chan context.Context, 1)
	var targeted atomic.Int64
	transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Query().Has("location") == failLocation && targeted.Add(1) == 1 {
			failed <- req.Context()
			return nil, syscall.ECONNABORTED
		}
		return http.DefaultTransport.RoundTrip(req)
	})
	raw := rangeHTTPTestSDK(t, "minio", srv, transport).(*MinioSDK)
	raw.options.Region = ""
	require.NoError(t, raw.newClients())
	fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
	fs.server.raw = raw
	newRangeTestClock(fs.server)
	var retries atomic.Int64
	fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
		retries.Add(1)
		return ctx.Err()
	}
	got := receiveRangeTest(t, startRangeTestRead(t.Context(), fs, 0, int64(len(data))))
	require.NoError(t, got.err)
	require.Equal(t, data, string(got.data))
	require.ErrorIs(t, context.Cause(receiveRangeTest(t, failed)), syscall.ECONNABORTED)
	require.EqualValues(t, 1, retries.Load())
	require.EqualValues(t, 2, targeted.Load())
	assertRangeReleased(t, fs)
}

func TestBufferedRangeMinioCorrectsCachedRegion(t *testing.T) {
	const data = "0123456789"
	for _, tc := range []struct {
		name       string
		status     int
		body       string
		region     string
		secondHint string
		fixed      bool
		fails      bool
	}{
		{name: "authorization_header_malformed", status: http.StatusBadRequest,
			body: "<Error><Code>AuthorizationHeaderMalformed</Code></Error>", region: "us-west-2"},
		{name: "invalid_region_xml", status: http.StatusBadRequest,
			body: "<Error><Code>InvalidRegion</Code><Region>us-west-2</Region></Error>"},
		{name: "access_denied", status: http.StatusForbidden,
			body: "<Error><Code>AccessDenied</Code></Error>", region: "us-west-2"},
		{name: "empty_403", status: http.StatusForbidden, region: "us-west-2"},
		{name: "non_xml_403", status: http.StatusForbidden, body: "forbidden", region: "us-west-2"},
		{name: "same_region_403", status: http.StatusForbidden, region: "us-east-1", fails: true},
		{name: "second_correction_denied", status: http.StatusForbidden,
			region: "us-west-2", secondHint: "us-east-1", fails: true},
		{name: "endpoint_fixed_region", status: http.StatusForbidden, region: "us-west-2", fixed: true, fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var locations, gets, waits atomic.Int64
			signatures := make(chan string, 4)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Has("location") {
					locations.Add(1)
					_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
					return
				}
				signatures <- r.Header.Get("Authorization")
				n := gets.Add(1)
				if n == 1 || n == 2 && tc.secondHint != "" {
					region := tc.region
					if n == 2 {
						region = tc.secondHint
					}
					w.Header().Set("x-amz-bucket-region", region)
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.body)
					return
				}
				writeRangeHTTP(w, data, 0)
				_, _ = io.WriteString(w, data)
			}))
			t.Cleanup(srv.Close)
			physical := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
			}}
			t.Cleanup(physical.CloseIdleConnections)
			firstGET := make(chan context.Context, 1)
			var recorded atomic.Bool
			transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				if !req.URL.Query().Has("location") && !recorded.Swap(true) {
					firstGET <- req.Context()
				}
				return physical.RoundTrip(req)
			})
			raw := rangeHTTPTestSDK(t, "minio", srv, transport).(*MinioSDK)
			raw.options.Region = ""
			if tc.fixed {
				raw.endpoint = "s3.us-east-1.amazonaws.com"
			}
			require.NoError(t, raw.newClients())
			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			fs.server.raw = raw
			newRangeTestClock(fs.server)
			fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
				waits.Add(1)
				if heldRoom(fs.server) != 0 {
					t.Error("correction backoff holds room")
				}
				return ctx.Err()
			}
			got := receiveRangeTest(t, startRangeTestRead(t.Context(), fs, 0, int64(len(data))))
			firstCtx := receiveRangeTest(t, firstGET)
			require.Contains(t, receiveRangeTest(t, signatures), "/us-east-1/s3/")
			if tc.fails {
				require.Error(t, got.err)
				providerErr := minio.ToErrorResponse(got.err)
				require.Equal(t, "AccessDenied", providerErr.Code)
				require.Equal(t, http.StatusForbidden, providerErr.StatusCode)
			} else {
				require.NoError(t, got.err)
				require.Equal(t, data, string(got.data))
			}
			if tc.fixed || tc.region == "us-east-1" {
				require.EqualValues(t, 1, gets.Load())
				require.Zero(t, waits.Load())
			} else {
				require.Contains(t, receiveRangeTest(t, signatures), "/us-west-2/s3/")
				require.EqualValues(t, 2, gets.Load())
				require.EqualValues(t, 1, waits.Load())
				var provider minio.ErrorResponse
				require.ErrorAs(t, context.Cause(firstCtx), &provider)
				require.Equal(t, "us-west-2", provider.Region)
			}
			if tc.fixed {
				require.Zero(t, locations.Load())
			} else {
				require.EqualValues(t, 1, locations.Load())
			}
			assertRangeReleased(t, fs)
		})
	}
	t.Run("replay_close_cancels_core", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
		}))
		t.Cleanup(srv.Close)
		raw := rangeHTTPTestSDK(t, "minio", srv, srv.Client().Transport).(*MinioSDK)
		raw.options.Region = ""
		require.NoError(t, raw.newClients())
		resolved, err := raw.core.GetBucketLocation(t.Context(), raw.bucket)
		require.NoError(t, err)
		require.Equal(t, "us-east-1", resolved)
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		open := &rangeOpen{cancel: cancel}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/bucket/object", nil)
		require.NoError(t, err)
		var requestErr error
		replay, err := raw.minioRangeResponseHandler(open, &requestErr)(req, true, &http.Response{
			StatusCode: http.StatusForbidden,
			Header:     http.Header{"X-Amz-Bucket-Region": {"us-west-2"}},
			Body:       http.NoBody,
		}, nil)
		require.NoError(t, err)
		require.NotNil(t, replay)
		require.NoError(t, ctx.Err())
		require.NoError(t, replay.Body.Close())
		var provider minio.ErrorResponse
		require.ErrorAs(t, context.Cause(ctx), &provider)
		require.Equal(t, "AccessDenied", provider.Code)
		require.Equal(t, "us-west-2", provider.Region)
	})
}

func TestBufferedRangeMinioLocationErrorDoesNotHoldRoom(t *testing.T) {
	const data = "0123456789"
	for _, mode := range []string{"slow_down", "truncated_slow_down", "access_denied", "hinted_access_denied", "truncated_access_denied"} {
		t.Run(mode, func(t *testing.T) {
			slowDown := mode == "slow_down" || mode == "truncated_slow_down"
			var locations, gets atomic.Int64
			signature := make(chan string, 2)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Has("location") {
					n := locations.Add(1)
					switch {
					case mode == "slow_down" && n == 1:
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code></Error>")
					case mode == "truncated_slow_down" && n == 1:
						w.Header().Set("x-minio-error-code", "SlowDown")
						w.Header().Set("Content-Length", "1024")
						w.WriteHeader(http.StatusBadRequest)
						_, _ = io.WriteString(w, "<Error>")
					case slowDown:
						_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
					default:
						if mode == "hinted_access_denied" {
							w.Header().Set("x-amz-bucket-region", "us-west-2")
						}
						if mode == "truncated_access_denied" {
							w.Header().Set("Content-Length", "1024")
							w.WriteHeader(http.StatusForbidden)
							_, _ = io.WriteString(w, "<Error>")
						} else {
							w.WriteHeader(http.StatusForbidden)
							_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code></Error>")
						}
					}
					return
				}
				gets.Add(1)
				signature <- r.Header.Get("Authorization")
				writeRangeHTTP(w, data, 0)
				_, _ = io.WriteString(w, data)
			}))
			t.Cleanup(srv.Close)
			firstLocation := make(chan context.Context, 1)
			var sawLocation atomic.Bool
			transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Query().Has("location") && !sawLocation.Swap(true) {
					firstLocation <- req.Context()
				}
				return http.DefaultTransport.RoundTrip(req)
			})
			raw := rangeHTTPTestSDK(t, "minio", srv, transport).(*MinioSDK)
			raw.options.Region = ""
			require.NoError(t, raw.newClients())
			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			free := limitRoom(t, fs.server, 1, 1)
			fs.server.raw = raw
			newRangeTestClock(fs.server)
			backoff := make(chan struct{}, 1)
			resume := make(chan struct{})
			fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
				backoff <- struct{}{}
				select {
				case <-resume:
				case <-ctx.Done():
				}
				return ctx.Err()
			}
			count, sum := fillAttemptSamples(t)
			read := startRangeTestRead(t.Context(), fs, 0, int64(len(data)))
			locationCtx := receiveRangeTest(t, firstLocation)
			if slowDown {
				receiveRangeTest(t, backoff)
				var provider minio.ErrorResponse
				require.ErrorAs(t, context.Cause(locationCtx), &provider)
				require.Equal(t, "SlowDown", provider.Code)
				if mode == "truncated_slow_down" {
					require.Equal(t, http.StatusBadRequest, provider.StatusCode)
				}
				require.Zero(t, gets.Load())
				require.Zero(t, heldRoom(fs.server))
				room, err := fs.server.acquire(t.Context())
				require.NoError(t, err)
				room.end()
			}
			close(resume)
			got := receiveRangeTest(t, read)
			require.NoError(t, got.err)
			require.Equal(t, data, string(got.data))
			region := "us-east-1"
			if mode == "hinted_access_denied" {
				region = "us-west-2"
			}
			require.Contains(t, receiveRangeTest(t, signature), "/"+region+"/s3/")
			if slowDown {
				require.EqualValues(t, 2, locations.Load())
			} else {
				require.EqualValues(t, 1, locations.Load())
			}
			require.Empty(t, backoff)
			require.EqualValues(t, 1, gets.Load())
			free()
			assertRangeReleased(t, fs)
			if slowDown {
				countAfter, sumAfter := fillAttemptSamples(t)
				require.Equal(t, count+1, countAfter)
				require.Equal(t, sum+2, sumAfter)
			}
		})
	}
}

func TestBufferedRangeInitial404PreservesProviderMapping(t *testing.T) {
	for _, backend := range []string{"aws", "cos", "minio", "oss"} {
		for _, mode := range []string{"fast", "truncated", "stalled"} {
			t.Run(backend+"/"+mode, func(t *testing.T) {
				var calls atomic.Int64
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					calls.Add(1)
					w.Header().Set("Content-Type", "application/xml")
					if mode != "fast" {
						w.Header().Set("Content-Length", "1024")
					}
					w.WriteHeader(http.StatusNotFound)
					if mode == "fast" {
						_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
						return
					}
					_, _ = io.WriteString(w, "<Error>")
					w.(http.Flusher).Flush()
					if mode == "stalled" {
						<-req.Context().Done()
					}
				}))
				t.Cleanup(srv.Close)
				bodyRead := make(chan struct{})
				transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
					resp, err := http.DefaultTransport.RoundTrip(req)
					if err == nil && mode == "stalled" {
						resp.Body = &signalRangeHTTPBody{ReadCloser: resp.Body, entered: bodyRead}
					}
					return resp, err
				})
				fs, _, _ := newPrefetchRangeFS(t, 0, 10)
				fs.server.raw = rangeHTTPTestSDK(t, backend, srv, transport)
				clock := newRangeTestClock(fs.server)
				read := startRangeTestRead(t.Context(), fs, 0, 10)
				if mode == "stalled" {
					receiveRangeTest(t, bodyRead)
					waitRangeReaders(t, fs, 1)
					clock.advance(fs.server.rangeRecovery.noBytes)
				}
				got := receiveRangeTest(t, read)
				if backend == "oss" && mode != "fast" {
					// OSS identifies missing objects by the parsed NoSuchKey code.
					if mode == "stalled" {
						require.ErrorIs(t, got.err, errRangeOpenTimeout)
					} else {
						require.True(t, moerr.IsMoErrCode(got.err, moerr.ErrUnexpectedEOF), "%v", got.err)
					}
				} else {
					require.True(t, moerr.IsMoErrCode(got.err, moerr.ErrFileNotFound), "%v", got.err)
				}
				require.EqualValues(t, 1, calls.Load())
				assertRangeReleased(t, fs)
			})
		}
	}
}

func TestBufferedRangeMinioSDKRetryBudget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		network   error
		alternate bool
		wireModes []string
	}{
		{name: "connection_refused", network: syscall.ECONNREFUSED},
		{name: "connection_aborted", network: syscall.ECONNABORTED},
		{name: "eof", network: io.EOF},
		{name: "wrapped_foreign_host_eof", network: &url.Error{Op: "Get", Err: errors.New("Connection closed by foreign host test. Retry again.")}},
		{name: "connection_aborted_and_503", network: syscall.ECONNABORTED, alternate: true},
		{name: "partial_response_headers", wireModes: []string{"truncated_headers"}},
		{name: "slow_down_diagnostic_collision", wireModes: []string{"slow_down_diagnostic"}},
		{name: "partial_headers_and_slow_down_collision", wireModes: []string{"truncated_headers", "slow_down_diagnostic"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const attempts = 10
			var wireGETs, calls, waits, headerErrors atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				i := int(wireGETs.Add(1)) - 1
				mode := ""
				if len(tc.wireModes) != 0 {
					mode = tc.wireModes[i%len(tc.wireModes)]
				}
				if mode == "truncated_headers" {
					conn, buf, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					defer conn.Close()
					_, _ = io.WriteString(buf, "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-9/10\r\n")
					_ = buf.Flush()
					return
				}
				w.Header().Set("Connection", "close")
				w.WriteHeader(http.StatusServiceUnavailable)
				if mode == "slow_down_diagnostic" {
					_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code><Message>connection reset by peer</Message></Error>")
				} else {
					_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code></Error>")
				}
			}))
			t.Cleanup(srv.Close)
			physical := &http.Transport{MaxConnsPerHost: 1}
			t.Cleanup(physical.CloseIdleConnections)
			transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				n := calls.Add(1)
				if tc.network != nil && (!tc.alternate || n%2 == 1) {
					return nil, tc.network
				}
				resp, err := physical.RoundTrip(req)
				if errors.Is(err, io.ErrUnexpectedEOF) {
					headerErrors.Add(1)
				}
				return resp, err
			})
			fs, _, _ := newPrefetchRangeFS(t, 0, 10)
			fs.server.raw = rangeHTTPTestSDK(t, "minio", srv, transport)
			newRangeTestClock(fs.server)
			fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
				waits.Add(1)
				if heldRoom(fs.server) != 0 {
					t.Error("retry backoff holds room")
				}
				return ctx.Err()
			}
			got := receiveRangeTest(t, startRangeTestRead(t.Context(), fs, 0, 10))
			switch tc.name {
			case "partial_response_headers":
				require.True(t, moerr.IsMoErrCode(got.err, moerr.ErrUnexpectedEOF), "%v", got.err)
				require.EqualValues(t, attempts, headerErrors.Load())
				require.EqualValues(t, attempts, wireGETs.Load())
			case "slow_down_diagnostic_collision", "partial_headers_and_slow_down_collision":
				apiErr := minio.ToErrorResponse(got.err)
				require.Equal(t, "SlowDown", apiErr.Code)
				require.Equal(t, "connection reset by peer", apiErr.Message)
				wantHeaderErrors := 0
				if len(tc.wireModes) == 2 {
					wantHeaderErrors = attempts / 2
				}
				require.EqualValues(t, wantHeaderErrors, headerErrors.Load())
				require.EqualValues(t, attempts, wireGETs.Load())
			case "connection_aborted_and_503":
				require.Equal(t, "SlowDown", minio.ToErrorResponse(got.err).Code)
				require.EqualValues(t, attempts/2, wireGETs.Load())
			default:
				require.ErrorIs(t, got.err, tc.network)
				require.Zero(t, wireGETs.Load())
			}
			require.EqualValues(t, attempts, calls.Load())
			require.EqualValues(t, attempts-1, waits.Load())
			assertRangeReleased(t, fs)
		})
	}
	t.Run("region_correction_shares_budget", func(t *testing.T) {
		check := (&MinioSDK{}).rangeRetryable()
		correction := minioRegionCorrection{minio.ErrorResponse{
			StatusCode: http.StatusBadRequest, Code: "AuthorizationHeaderMalformed", Region: "us-west-2",
		}}
		require.True(t, check(correction, http.StatusBadRequest))
		require.False(t, check(correction, http.StatusBadRequest))
		for range 8 {
			require.True(t, check(syscall.ECONNABORTED, 0))
		}
		require.False(t, check(syscall.ECONNABORTED, 0))

		check = (&MinioSDK{}).rangeRetryable()
		for range 9 {
			require.True(t, check(syscall.ECONNABORTED, 0))
		}
		require.False(t, check(correction, http.StatusBadRequest))
	})
	t.Run("invalid_url_error", func(t *testing.T) {
		var nilURL *url.Error
		check := (&MinioSDK{}).rangeRetryable()
		require.False(t, check(nilURL, 0))
		require.False(t, check(&url.Error{Op: "Get"}, 0))
	})
}

func TestBufferedRangeMinioResponseHeaderTimeout(t *testing.T) {
	const data = "0123456789"
	for _, location := range []bool{false, true} {
		for _, mode := range []string{"transport", "caller_cancel", "caller_deadline"} {
			t.Run(fmt.Sprintf("location_%t/%s", location, mode), func(t *testing.T) {
				targeted := make(chan struct{})
				var phaseRequests, gets, locations, waits atomic.Int64
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					loc := r.URL.Query().Has("location")
					if loc {
						locations.Add(1)
					} else {
						gets.Add(1)
					}
					if loc == location && phaseRequests.Add(1) == 1 {
						close(targeted)
						<-r.Context().Done()
						return
					}
					if loc {
						_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
						return
					}
					writeRangeHTTP(w, data, 0)
					_, _ = io.WriteString(w, data)
				}))
				t.Cleanup(srv.Close)
				timeout := 200 * time.Millisecond
				if mode != "transport" {
					timeout = 10 * time.Second
				}
				physical := &http.Transport{ResponseHeaderTimeout: timeout}
				t.Cleanup(physical.CloseIdleConnections)
				wireErrors := make(chan error, 3)
				transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
					resp, err := physical.RoundTrip(req)
					if err != nil {
						wireErrors <- err
					}
					return resp, err
				})
				raw := rangeHTTPTestSDK(t, "minio", srv, transport).(*MinioSDK)
				if location {
					raw.options.Region = ""
					require.NoError(t, raw.newClients())
				}
				g := newObjectStorageServer(raw, 1)
				newRangeTestClock(g)
				g.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
					waits.Add(1)
					if heldRoom(g) != 0 {
						t.Error("timeout backoff holds room")
					}
					return ctx.Err()
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if mode == "caller_deadline" {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, 2*time.Second)
					defer stop()
				}
				room, err := g.acquire(ctx)
				require.NoError(t, err)
				buf := make([]byte, len(data))
				o := newBufferDownload(buf, g, 0, foregroundRequest)
				read := make(chan error, 1)
				go func() {
					read <- g.readBufferedRange(ctx, t.Context(), room, "object", rangeRead{
						key: "object", end: int64(len(buf)), buf: buf, progress: fillProgress{download: o},
					})
				}()
				receiveRangeTest(t, targeted)
				if mode == "caller_cancel" {
					cancel()
				}
				wireErr := receiveRangeTest(t, wireErrors)
				readErr := receiveRangeTest(t, read)
				switch mode {
				case "transport":
					require.ErrorIs(t, wireErr, context.DeadlineExceeded)
					require.ErrorContains(t, wireErr, "timeout awaiting response headers")
					require.NoError(t, ctx.Err())
					require.NoError(t, readErr)
					require.Equal(t, data, string(buf))
					require.EqualValues(t, 2, phaseRequests.Load())
					require.EqualValues(t, 1, waits.Load())
					if location {
						require.EqualValues(t, 1, gets.Load())
					} else {
						require.Zero(t, locations.Load())
					}
				case "caller_cancel":
					require.ErrorIs(t, readErr, context.Canceled)
				case "caller_deadline":
					require.ErrorIs(t, readErr, context.DeadlineExceeded)
				}
				require.Zero(t, heldRoom(g))
				if mode != "transport" {
					require.EqualValues(t, 1, phaseRequests.Load())
					require.Zero(t, waits.Load())
				}
			})
		}
	}
}

func TestBufferedRangeValidatesChunkedTailBeforePublishing(t *testing.T) {
	const data = "0123456789"
	const requested = 4096
	for _, tc := range []struct {
		name   string
		footer string
		err    string
		retry  bool
	}{
		{name: "valid", footer: "\r\n0\r\n\r\n"},
		{name: "malformed_separator", footer: "XX", err: "malformed chunked encoding"},
		{name: "missing_final_chunk", footer: "\r\n"},
		{name: "extra_byte", footer: "\r\n1\r\nX\r\n0\r\n\r\n", err: "response body exceeds Content-Range"},
		{name: "stalled_footer", retry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			requests := make(chan *http.Request, 4)
			lastByte, footer, closed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var calls atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				requests <- r.Clone(r.Context())
				if n > 1 {
					writeRangeHTTP(w, data, len(data)-1)
					_, _ = io.WriteString(w, data[len(data)-1:])
					return
				}
				conn, buf, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer close(closed)
				defer conn.Close()
				_, _ = io.WriteString(buf, "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-9/10\r\n"+
					"ETag: \"fixture\"\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n"+data[:9]+"\r\n")
				_ = buf.Flush()
				select {
				case <-lastByte:
					_, _ = io.WriteString(buf, "1\r\n"+data[9:])
					_ = buf.Flush()
				case <-ctx.Done():
					return
				}
				select {
				case <-footer:
					_, _ = io.WriteString(buf, tc.footer)
					_ = buf.Flush()
				case <-ctx.Done():
				}
			}))
			t.Cleanup(srv.Close)

			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			physical := &http.Transport{MaxConnsPerHost: 1}
			t.Cleanup(physical.CloseIdleConnections)
			fs.server.raw = rangeHTTPTestSDK(t, "aws", srv, physical)
			clock := newRangeTestClock(fs.server)

			// Observe the fill after its actual body Read returned. No
			// response wrapper alters the transport or the chunked reader.
			var watched atomic.Pointer[rangeBodyAttempt]
			tailRead := make(chan struct{}, 1)
			now := fs.server.rangeRecovery.now
			fs.server.rangeRecovery.now = func() time.Time {
				if a := watched.Load(); a != nil && a.readReturned.Load() {
					select {
					case tailRead <- struct{}{}:
					default:
					}
				}
				return now()
			}

			p := fs.diskCache.newFill("object", 0, requested, fs.source("object"))
			p.readStarted = true
			p.setContext(ctx)
			registered, err := fs.diskCache.registerFill(ctx, p, false)
			require.NoError(t, err)
			require.Same(t, p, registered)
			release := sync.OnceFunc(p.release)
			defer release()
			go p.run(nil)
			first := receiveRangeTest(t, requests)
			require.Equal(t, rangeHeader(0, requested), first.Header.Get("Range"))
			require.Empty(t, first.Header.Get("If-Match"))
			receiveRangeTest(t, p.ready)
			o := p.joinableDownload()
			require.NotNil(t, o)

			read := startRangeTestRead(ctx, fs, 0, int64(len(data)))
			tail := startRangeTestRead(ctx, fs, 9, 1)
			waitRangeReaders(t, fs, 2)
			var a *rangeBodyAttempt
			require.Eventually(t, func() bool {
				o.mu.Lock()
				defer o.mu.Unlock()
				a = o.rangeAttempt
				return a != nil && a.reading && !a.readReturned.Load() && a.written == 9
			}, 5*time.Second, time.Millisecond)
			watched.Store(a)
			clock.advance(time.Millisecond)
			close(lastByte)
			receiveRangeTest(t, tailRead)
			if tc.retry {
				require.Eventually(t, func() bool {
					o.mu.Lock()
					defer o.mu.Unlock()
					return o.rangeAttempt == a && a.reading && !a.readReturned.Load() &&
						a.written == 9 && a.lastByte.Equal(now())
				}, 5*time.Second, time.Millisecond, "the last byte stays private while the probe is blocked")
				require.Empty(t, read)
				require.Empty(t, tail)
				clock.advance(fs.server.rangeRecovery.noBytes)
				second := receiveRangeTest(t, requests)
				require.Equal(t, rangeHeader(9, requested), second.Header.Get("Range"))
				require.Equal(t, "\"fixture\"", second.Header.Get("If-Match"))
			}
			close(footer)

			got, gotTail := receiveRangeTest(t, read), receiveRangeTest(t, tail)
			receiveRangeTest(t, closed)
			receiveRangeTest(t, p.endedCh)
			release()
			assertRangeReleased(t, fs)
			flushPublishers(fs)
			if tc.err != "" {
				require.ErrorContains(t, got.err, tc.err)
				require.ErrorContains(t, gotTail.err, tc.err)
			}
			if tc.name == "missing_final_chunk" {
				require.True(t, moerr.IsMoErrCode(got.err, moerr.ErrUnexpectedEOF), "%v", got.err)
				require.True(t, moerr.IsMoErrCode(gotTail.err, moerr.ErrUnexpectedEOF), "%v", gotTail.err)
			}
			if tc.err != "" || tc.name == "missing_final_chunk" {
				require.Empty(t, got.data)
				require.Empty(t, gotTail.data)
				require.Empty(t, fs.diskCache.objectFiles("object"))
			} else {
				require.NoError(t, got.err)
				require.NoError(t, gotTail.err)
				require.Equal(t, data, string(got.data))
				require.Equal(t, data[9:], string(gotTail.data))
				require.NotEmpty(t, fs.diskCache.objectFiles("object"))
				cached := receiveRangeTest(t, startRangeTestRead(ctx, fs, 0, int64(len(data))))
				require.NoError(t, cached.err)
				require.Equal(t, data, string(cached.data))
			}
			if tc.retry {
				require.EqualValues(t, 2, calls.Load())
			} else {
				require.EqualValues(t, 1, calls.Load())
			}
		})
	}
}

func TestBufferedRangeMinioMalformed206MetadataNotRetried(t *testing.T) {
	const data = "0123456789"
	for _, tc := range []struct {
		name      string
		badHeader string
		badValue  string
		mode      string
		wantCalls int64
		wantWaits int64
		wantOK    bool
	}{
		{name: "invalid_last_modified", badHeader: "Last-Modified", badValue: "invalid", wantCalls: 1, wantWaits: 0},
		{name: "invalid_expires", badHeader: "Expires", badValue: "not-a-date", wantCalls: 1, wantWaits: 0},
		{name: "invalid_tagging_count", badHeader: "x-amz-tagging-count", badValue: "bad", wantCalls: 1, wantWaits: 0},
		{name: "server_500_internal_error", mode: "server_500", wantCalls: 2, wantWaits: 1, wantOK: true},
		{name: "valid_206_truncated_body", mode: "truncated_206", wantCalls: 2, wantWaits: 1, wantOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			var calls, waits atomic.Int64
			var secondIfMatch atomic.Value
			firstEntered, releaseFirst := make(chan struct{}), make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if n == 1 {
					close(firstEntered)
					select {
					case <-releaseFirst:
					case <-ctx.Done():
						return
					case <-r.Context().Done():
						return
					}
				}
				if n == 2 {
					secondIfMatch.Store(r.Header.Get("If-Match"))
				}
				switch {
				case tc.mode == "server_500" && n == 1:
					w.Header().Set("Connection", "close")
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = io.WriteString(w, "<Error><Code>InternalError</Code><Message>transient backend error</Message></Error>")
				case tc.mode == "truncated_206" && n == 1:
					conn, buf, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					defer conn.Close()
					_, _ = io.WriteString(buf, "HTTP/1.1 206 Partial Content\r\n"+
						"Content-Range: bytes 0-9/10\r\n"+
						"Content-Length: 10\r\n"+
						"ETag: \"fixture\"\r\n"+
						"Last-Modified: Mon, 02 Jan 2006 15:04:05 GMT\r\n\r\n"+
						data[:4])
					_ = buf.Flush()
				case tc.badHeader != "":
					w.Header().Set("Content-Range", "bytes 0-9/10")
					w.Header().Set("Content-Length", strconv.Itoa(len(data)))
					w.Header().Set("ETag", `"fixture"`)
					w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
					w.Header().Set(tc.badHeader, tc.badValue)
					w.WriteHeader(http.StatusPartialContent)
					_, _ = io.WriteString(w, data)
				default:
					start := 0
					if tc.mode == "truncated_206" && n == 2 {
						start = 4
					}
					writeRangeHTTP(w, data, start)
					_, _ = io.WriteString(w, data[start:])
				}
			}))
			t.Cleanup(srv.Close)

			physical := &http.Transport{MaxConnsPerHost: 1}
			t.Cleanup(physical.CloseIdleConnections)
			var closedBodies atomic.Int64
			transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				resp, err := physical.RoundTrip(req)
				if resp != nil && resp.Body != nil {
					orig := resp.Body
					resp.Body = &readCloser{r: orig, closeFunc: func() error {
						closedBodies.Add(1)
						return orig.Close()
					}}
				}
				return resp, err
			})
			fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
			fs.server.raw = rangeHTTPTestSDK(t, "minio", srv, transport)
			newRangeTestClock(fs.server)
			fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
				waits.Add(1)
				if heldRoom(fs.server) != 0 {
					t.Error("retry backoff holds room")
				}
				return ctx.Err()
			}

			r1 := startRangeTestRead(ctx, fs, 0, int64(len(data)))
			receiveRangeTest(t, firstEntered)
			r2 := startRangeTestRead(ctx, fs, 4, int64(len(data)-4))
			waitRangeReaders(t, fs, 2)
			close(releaseFirst)
			got1, got2 := receiveRangeTest(t, r1), receiveRangeTest(t, r2)
			assertRangeReleased(t, fs)
			flushPublishers(fs)

			require.EqualValues(t, tc.wantCalls, calls.Load())
			require.EqualValues(t, tc.wantCalls, closedBodies.Load())
			require.EqualValues(t, tc.wantWaits, waits.Load())
			if tc.wantOK {
				require.NoError(t, got1.err)
				require.NoError(t, got2.err)
				require.Equal(t, data, string(got1.data))
				require.Equal(t, data[4:], string(got2.data))
				require.NotEmpty(t, fs.diskCache.objectFiles("object"))
				if tc.mode == "truncated_206" {
					require.Equal(t, `"fixture"`, secondIfMatch.Load())
				}
				return
			}
			require.Error(t, got1.err)
			require.Error(t, got2.err)
			var apiErr1, apiErr2 minio.ErrorResponse
			require.ErrorAs(t, got1.err, &apiErr1)
			require.ErrorAs(t, got2.err, &apiErr2)
			require.Equal(t, "InternalError", apiErr1.Code)
			require.Equal(t, "InternalError", apiErr2.Code)
			require.Empty(t, fs.diskCache.objectFiles("object"))
		})
	}
}

func TestBufferedRangeWildcardResumeAtEOF(t *testing.T) {
	const data = "0123456789"
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			assert.Equal(t, "bytes=0-15", r.Header.Get("Range"))
			writeRangeHTTP(w, data, 0)
			_, _ = io.WriteString(w, data[:3])
		case 2:
			assert.Equal(t, "bytes=3-15", r.Header.Get("Range"))
			assert.Equal(t, `"fixture"`, r.Header.Get("If-Match"))
			w.Header().Set("ETag", `"fixture"`)
			w.Header().Set("Content-Range", "bytes 3-9/*")
			w.Header().Set("Content-Length", "7")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, data[3:])
		default:
			t.Error("unexpected additional range request")
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	t.Cleanup(srv.Close)
	fs, _, _ := newPrefetchRangeFS(t, 16, len(data))
	fs.server.raw = rangeHTTPTestSDK(t, "aws", srv, srv.Client().Transport)
	require.Equal(t, data[9:], string(readRangeOf(t, fs, 0, 9, 1)))
	require.EqualValues(t, 2, calls.Load())
	assertRangeReleased(t, fs)
}

func TestRangeAttemptUnknownTotal(t *testing.T) {
	resp := rangeAttemptResponse{
		status: http.StatusPartialContent, contentRange: "bytes 4-13/*", contentLength: 10, etag: `""`,
	}
	known := &ObjectIdentity{ETag: `""`, Size: 20}
	resumed, err := resp.validate(4, 14, known)
	require.NoError(t, err)
	require.Equal(t, *known, resumed)
	unknown, err := resp.validate(4, 14, nil)
	require.NoError(t, err)
	require.EqualValues(t, -1, unknown.Size)
	for _, span := range []string{"bytes 5-14/*", "bytes 4-12/*", "bytes 4-14/*", "bytes 4-13/**"} {
		resp.contentRange = span
		resp.contentLength = -1
		_, err = resp.validate(4, 14, nil)
		require.Error(t, err, span)
	}
	resp.contentRange = "bytes 4-13/*"
	resp.contentLength = 9
	_, err = resp.validate(4, 14, nil)
	require.Error(t, err)

	// A wildcard must still match the pinned EOF, length and validator.
	known.Size = 14
	_, err = resp.validate(4, 16, known)
	require.Error(t, err)
	resp.contentLength = 10
	resp.etag = `"changed"`
	_, err = resp.validate(4, 16, known)
	require.ErrorIs(t, err, ErrObjectChanged)
	resp.etag = known.ETag
	resp.contentRange = "bytes 4-15/*"
	resp.contentLength = 12
	_, err = resp.validate(4, 16, known)
	require.Error(t, err)

	// A resume cannot shorten the range already promised by a wildcard.
	resp.contentRange = "bytes 5-12/13"
	resp.contentLength = 8
	_, err = resp.validate(5, 14, &unknown)
	require.ErrorIs(t, err, ErrObjectChanged)
}

func TestBufferedRangeCaseInsensitiveContentRangeUnit(t *testing.T) {
	t.Run("validate_unit_parsing", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			contentRange string
			wantOK       bool
		}{
			{name: "lowercase_bytes", contentRange: "bytes 4-13/20", wantOK: true},
			{name: "titlecase_Bytes", contentRange: "Bytes 4-13/20", wantOK: true},
			{name: "uppercase_BYTES", contentRange: "BYTES 4-13/20", wantOK: true},
			{name: "mixedcase_bYtEs", contentRange: "bYtEs 4-13/20", wantOK: true},
			{name: "non_bytes_unit", contentRange: "items 4-13/20", wantOK: false},
			{name: "unicode_long_s_rejected", contentRange: "byte\u017f 4-13/20", wantOK: false},
			{name: "missing_space", contentRange: "Bytes4-13/20", wantOK: false},
			{name: "double_space", contentRange: "Bytes  4-13/20", wantOK: false},
			{name: "wrong_start_still_rejected", contentRange: "Bytes 5-13/20", wantOK: false},
			{name: "short_span_still_rejected", contentRange: "Bytes 4-12/20", wantOK: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				resp := rangeAttemptResponse{
					status:        http.StatusPartialContent,
					contentRange:  tc.contentRange,
					contentLength: 10,
					etag:          `"v1"`,
				}
				id, err := resp.validate(4, 14, nil)
				if !tc.wantOK {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, ObjectIdentity{ETag: `"v1"`, Size: 20}, id)
			})
		}
	})

	t.Run("aws_http_206_with_capitalized_Bytes_unit", func(t *testing.T) {
		ctx := context.Background()
		const data = "0123456789abcdefghij"
		var calls atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if gotRange := r.Header.Get("Range"); gotRange != "bytes=4-13" {
				t.Errorf("unexpected Range header %q", gotRange)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("ETag", `"v1"`)
			w.Header().Set("Content-Range", "Bytes 4-13/20")
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, data[4:14])
		}))
		t.Cleanup(srv.Close)

		fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
		fs.server.raw = rangeHTTPTestSDK(t, "aws", srv, srv.Client().Transport)
		newRangeTestClock(fs.server)

		got := receiveRangeTest(t, startRangeTestRead(ctx, fs, 4, 10))
		assertRangeReleased(t, fs)
		flushPublishers(fs)
		require.NoError(t, got.err)
		require.Equal(t, data[4:14], string(got.data))
		require.EqualValues(t, 1, calls.Load())
	})
}

func TestBufferedRangeResetsOpenRetryAllowanceAfterValid206(t *testing.T) {
	ctx := context.Background()
	const data = "0123456789abcdefghij"

	t.Run("aws_two_503s_then_truncated_206_then_503_on_resume_succeeds", func(t *testing.T) {
		var calls atomic.Int64
		var resumeIfMatch []string
		var resumeRanges []string
		var mu sync.Mutex
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		releaseFirstOnce := sync.OnceFunc(func() { close(releaseFirst) })
		defer releaseFirstOnce()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			call := calls.Add(1)
			if call == 1 {
				close(firstEntered)
				select {
				case <-releaseFirst:
				case <-r.Context().Done():
					return
				}
			}
			if call >= 4 {
				mu.Lock()
				resumeIfMatch = append(resumeIfMatch, r.Header.Get("If-Match"))
				resumeRanges = append(resumeRanges, r.Header.Get("Range"))
				mu.Unlock()
			}
			switch call {
			case 1, 2, 4:
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code><Message>slow down</Message></Error>")
			case 3:
				// Valid 206 with strong ETag, but stream truncates after 4 bytes.
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Errorf("ResponseWriter does not implement http.Hijacker")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				conn, rw, err := hj.Hijack()
				if err != nil {
					t.Errorf("hijack failed: %v", err)
					return
				}
				_, _ = fmt.Fprintf(rw, "HTTP/1.1 206 Partial Content\r\nETag: \"v1\"\r\nContent-Range: Bytes 4-13/20\r\nContent-Length: 10\r\nConnection: close\r\n\r\n%s", data[4:8])
				_ = rw.Flush()
				_ = conn.Close()
			case 5:
				w.Header().Set("ETag", `"v1"`)
				w.Header().Set("Content-Range", "bytes 8-13/20")
				w.Header().Set("Content-Length", "6")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, data[8:14])
			default:
				t.Errorf("unexpected extra call %d", call)
				w.WriteHeader(http.StatusInternalServerError)
			}
		}))
		t.Cleanup(srv.Close)

		var waits atomic.Int64
		fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
		fs.server.raw = rangeHTTPTestSDK(t, "aws", srv, srv.Client().Transport)
		newRangeTestClock(fs.server)
		fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
			waits.Add(1)
			return ctx.Err()
		}

		r1 := startRangeTestRead(ctx, fs, 4, 10)
		receiveRangeTest(t, firstEntered)
		r2 := startRangeTestRead(ctx, fs, 8, 6)
		waitRangeReaders(t, fs, 2)
		releaseFirstOnce()

		got1, got2 := receiveRangeTest(t, r1), receiveRangeTest(t, r2)
		assertRangeReleased(t, fs)
		flushPublishers(fs)

		require.NoError(t, got1.err)
		require.NoError(t, got2.err)
		require.Equal(t, data[4:14], string(got1.data))
		require.Equal(t, data[8:14], string(got2.data))
		require.EqualValues(t, 5, calls.Load())
		require.EqualValues(t, 4, waits.Load())
		mu.Lock()
		require.Equal(t, []string{`"v1"`, `"v1"`}, resumeIfMatch)
		require.Equal(t, []string{"bytes=8-13", "bytes=8-13"}, resumeRanges)
		mu.Unlock()
	})

	t.Run("aws_three_503s_without_valid_206_still_exhausts_open_allowance", func(t *testing.T) {
		var calls atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code><Message>slow down</Message></Error>")
		}))
		t.Cleanup(srv.Close)

		fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
		fs.server.raw = rangeHTTPTestSDK(t, "aws", srv, srv.Client().Transport)
		newRangeTestClock(fs.server)
		fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
			return ctx.Err()
		}

		got := receiveRangeTest(t, startRangeTestRead(ctx, fs, 4, 10))
		assertRangeReleased(t, fs)
		require.Error(t, got.err)
		require.EqualValues(t, 3, calls.Load(), "without an accepted 206, AWS open retries must stop at DefaultMaxAttempts")
	})

	t.Run("total_fill_retry_budget_still_caps_repeated_resumes", func(t *testing.T) {
		var calls atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			call := calls.Add(1)
			if call%2 == 1 {
				// Repeatedly accept a 206 with zero bytes and truncate immediately.
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Errorf("ResponseWriter does not implement http.Hijacker")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				conn, rw, err := hj.Hijack()
				if err != nil {
					t.Errorf("hijack failed: %v", err)
					return
				}
				_, _ = fmt.Fprintf(rw, "HTTP/1.1 206 Partial Content\r\nETag: \"v1\"\r\nContent-Range: bytes 4-13/20\r\nContent-Length: 10\r\nConnection: close\r\n\r\n")
				_ = rw.Flush()
				_ = conn.Close()
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code><Message>slow down</Message></Error>")
		}))
		t.Cleanup(srv.Close)

		fs, _, _ := newPrefetchRangeFS(t, 0, len(data))
		fs.server.raw = rangeHTTPTestSDK(t, "aws", srv, srv.Client().Transport)
		newRangeTestClock(fs.server)
		fs.server.rangeRecovery.wait = func(ctx context.Context, _ time.Duration) error {
			return ctx.Err()
		}

		got := receiveRangeTest(t, startRangeTestRead(ctx, fs, 4, 10))
		assertRangeReleased(t, fs)
		require.Error(t, got.err)
		require.EqualValues(t, maxRetryAttemps, calls.Load(), "fill-wide maxRetryAttemps budget must remain strictly enforced")
	})
}
