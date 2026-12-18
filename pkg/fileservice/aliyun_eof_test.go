// Copyright 2021 - 2026 Matrix Origin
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
	"encoding/base64"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/aliyun/aliyun-oss-go-sdk/oss"
	"github.com/aliyun/credentials-go/credentials"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	aliyunEOFBucket        = "fixture-bucket"
	aliyunEOFKey           = "prefix/object"
	aliyunEOFWriteIDHeader = "X-Oss-Meta-Mo-Write-Id"
	aliyunEOFCRCHeader     = "X-Oss-Hash-Crc64ecma"
	aliyunEOFBasicHEAD     = "HEAD ?objectMeta"
	aliyunEOFOptionalHEAD  = "optional detailed HEAD"
	aliyunEOFDiagnosticURL = "https://oss-diagnostic.invalid/object?x-oss-signature=diagnostic-signed-url-canary"
)

func TestAliyunEOFWriteConfirmation(t *testing.T) {
	payload := []byte("oss upload fixture")
	size := int64(len(payload))

	for _, tc := range []struct {
		name       string
		header     string
		value      string
		headStatus int
		confirmed  bool
	}{
		{name: "published", headStatus: http.StatusOK, confirmed: true},
		{name: "identical old object", headStatus: http.StatusOK, header: aliyunEOFWriteIDHeader, value: "old-write-id"},
		{name: "missing write ID", headStatus: http.StatusOK, header: aliyunEOFWriteIDHeader},
		{name: "wrong CRC", headStatus: http.StatusOK, header: aliyunEOFCRCHeader, value: "0"},
		{name: "missing CRC", headStatus: http.StatusOK, header: aliyunEOFCRCHeader},
		{name: "wrong length", headStatus: http.StatusOK, header: "Content-Length", value: "1"},
		{name: "missing length", headStatus: http.StatusOK, header: "Content-Length"},
		{name: "not found", headStatus: http.StatusNotFound},
		{name: "HEAD failed", headStatus: http.StatusServiceUnavailable},
		{name: "retryable HEAD transport error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var object aliyunEOFObject
			var putReplyErr error
			sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
				return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
					resp, err := next.RoundTrip(r)
					if r.Method == http.MethodPut && errors.Is(err, io.EOF) {
						putReplyErr = &url.Error{Op: r.Method, URL: aliyunEOFDiagnosticURL, Err: err}
						err = putReplyErr
					} else if r.Method == http.MethodHead && errors.Is(err, io.EOF) {
						err = fmt.Errorf("connection reset by peer: %w",
							&url.Error{Op: r.Method, URL: aliyunEOFDiagnosticURL, Err: err})
					}
					return resp, err
				})
			},
				aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
					object = readAliyunEOFObject(t, r, payload)
					dropAliyunEOFReply(t, w)
				}},
				aliyunEOFStep{http.MethodHead, func(w http.ResponseWriter, _ *http.Request) {
					switch tc.headStatus {
					case 0:
						dropAliyunEOFReply(t, w)
					case http.StatusNotFound:
						aliyunEOFNotFound(w)
					case http.StatusOK:
						object.setHeaders(w.Header())
						if tc.header != "" {
							if tc.value == "" {
								// A nil value also suppresses net/http's automatic Content-Length.
								w.Header()[tc.header] = nil
							} else {
								w.Header().Set(tc.header, tc.value)
							}
						}
						w.WriteHeader(http.StatusOK)
					default:
						w.WriteHeader(tc.headStatus)
					}
				}},
			)

			err := sdk.Write(aliyunEOFOwnedContext(aliyunEOFContext(t)), aliyunEOFKey, bytes.NewReader(payload), &size, nil)
			require.ErrorIs(t, putReplyErr, io.EOF)
			if tc.confirmed {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, putReplyErr)
			}
		})
	}
}

func TestAliyunEOFProbeDeadline(t *testing.T) {
	// The probe owns its deadline, even when the writer has none.
	ctx := context.Background()
	sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
		return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
			deadline, ok := r.Context().Deadline()
			assert.True(t, ok)
			assert.LessOrEqual(t, time.Until(deadline), aliyunEOFProbeTimeout)
			return next.RoundTrip(r)
		})
	}, aliyunEOFStep{http.MethodHead, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}})
	_, _, err := sdk.probeObjectMeta(ctx, aliyunEOFKey, true)
	require.NoError(t, err)
}

func TestAliyunEOFConfirmationReasons(t *testing.T) {
	payload := []byte("oss upload fixture")
	const writeID = "fixture-write-id"
	signingErr := errors.New("credential provider: diagnostic-credential-unavailable-canary")

	for _, tc := range []struct {
		name      string
		reason    string
		status    int
		crc       string
		cancel    bool
		signError bool
	}{
		{name: "canceled before signing", reason: "context-done", cancel: true},
		{name: "not found", reason: "head-not-found", status: http.StatusNotFound},
		{name: "HEAD failed", reason: "head-failed", status: http.StatusServiceUnavailable},
		{name: "signing failed", reason: "head-signing-failed", signError: true},
		{name: "missing CRC", reason: "crc-missing-or-invalid", status: http.StatusOK},
		{name: "different CRC", reason: "crc-mismatch", status: http.StatusOK, crc: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var steps []aliyunEOFStep
			if tc.status != 0 {
				steps = append(steps, aliyunEOFStep{http.MethodHead, func(w http.ResponseWriter, _ *http.Request) {
					if tc.status == http.StatusNotFound {
						aliyunEOFNotFound(w)
						return
					}
					w.Header().Set(aliyunEOFWriteIDHeader, writeID)
					w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
					w.Header().Set(aliyunEOFCRCHeader, tc.crc)
					w.WriteHeader(tc.status)
				}})
			}
			sdk := newAliyunEOFFixture(t, nil, steps...)
			if tc.signError {
				setAliyunEOFCredential(sdk, func() (*credentials.CredentialModel, error) { return nil, signingErr })
			}
			ctx, cancel := context.WithCancel(aliyunEOFContext(t))
			defer cancel()
			if tc.cancel {
				cancel()
			}
			body := &aliyunPutBody{src: bytes.NewReader(payload), buffered: bytes.NewReader(payload)}
			n, err := io.Copy(io.Discard, body)
			require.NoError(t, err)
			require.Equal(t, int64(len(payload)), n)

			reason, _ := sdk.confirmPut(ctx, aliyunEOFKey, writeID, n, body)
			require.Equal(t, tc.reason, reason)
		})
	}
}

func TestAliyunEOFStorageErrorFieldRedactsProviderText(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{
			name: "signed URL with EOF",
			err:  &url.Error{Op: "Put", URL: aliyunEOFDiagnosticURL, Err: io.EOF},
			want: "Put (*errors.errorString): EOF",
		},
		{
			name: "provider response",
			err: oss.ServiceError{StatusCode: http.StatusServiceUnavailable, RequestID: "fixture-request",
				Code: "diagnostic-provider-code-canary", Message: aliyunEOFDiagnosticURL},
			want: "OSS HTTP 503, request ID fixture-request",
		},
		{
			name: "credential failure",
			err:  errors.New("credential provider: diagnostic-credential-unavailable-canary"),
			want: "*errors.errorString",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := storageErrorField("probe-error", tc.err)
			require.Equal(t, "probe-error", field.Key)
			require.Equal(t, tc.want, field.String)
		})
	}
}

func TestAliyunEOFWritePreservesReplyErrorOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(aliyunEOFContext(t))
	defer cancel()
	payload := []byte("completed before cancellation")
	size := int64(len(payload))

	sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
		return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(r)
			if r.Method == http.MethodHead && err == nil {
				_ = resp.Body.Close()
				cancel()
				return nil, r.Context().Err()
			}
			return resp, err
		})
	},
		aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
			readAliyunEOFObject(t, r, payload)
			dropAliyunEOFReply(t, w)
		}},
		aliyunEOFStep{http.MethodHead, func(w http.ResponseWriter, _ *http.Request) {
			aliyunEOFNotFound(w)
		}},
	)

	err := sdk.Write(aliyunEOFOwnedContext(ctx), aliyunEOFKey, bytes.NewReader(payload), &size, nil)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.ErrorIs(t, err, io.EOF)
	require.NotErrorIs(t, err, context.Canceled)
}

func TestAliyunEOFWriteRetry(t *testing.T) {
	payload := []byte("buffered and replayable")
	size := int64(len(payload))

	for _, tc := range []struct {
		name          string
		priorFailures int
		eofMessage    string
	}{
		{name: "ordinary success"},
		{name: "ordinary retry succeeds", priorFailures: 1},
		{name: "wrapped EOF stops retries", priorFailures: 1, eofMessage: "connection reset by peer"},
		{name: "wrapped EOF on third PUT stops retries", priorFailures: 2, eofMessage: "connection reset by peer"},
		{name: "EOF survives size mismatch text", eofMessage: "size does not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var previousID string
			var putReplyErr error
			var steps []aliyunEOFStep
			for range tc.priorFailures {
				steps = append(steps, aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
					previousID = readAliyunEOFObject(t, r, payload).id
					// An incomplete OSS error response surfaces as io.ErrUnexpectedEOF.
					w.Header().Set("Content-Length", "20")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, "<Error>")
				}})
			}
			steps = append(steps, aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
				object := readAliyunEOFObject(t, r, payload)
				if tc.priorFailures > 0 && object.id == previousID {
					t.Error("the retry reused the previous PUT's write ID")
				}
				if tc.eofMessage != "" {
					dropAliyunEOFReply(t, w)
					return
				}
				w.Header().Set(aliyunEOFCRCHeader, object.crc)
				w.WriteHeader(http.StatusOK)
			}})
			if tc.eofMessage != "" && tc.priorFailures == 0 {
				steps = append(steps, aliyunEOFStep{http.MethodHead, func(w http.ResponseWriter, _ *http.Request) {
					aliyunEOFNotFound(w)
				}})
			}
			sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
				return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
					resp, err := next.RoundTrip(r)
					if r.Method == http.MethodPut && errors.Is(err, io.EOF) {
						putReplyErr = fmt.Errorf("%s: %w", tc.eofMessage, err)
						err = putReplyErr
					}
					return resp, err
				})
			}, steps...)

			err := sdk.Write(aliyunEOFOwnedContext(aliyunEOFContext(t)), aliyunEOFKey, bytes.NewReader(payload), &size, nil)
			if tc.eofMessage != "" {
				require.ErrorIs(t, putReplyErr, io.EOF)
				require.ErrorIs(t, err, putReplyErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestAliyunEOFWriteDoesNotConfirmAfterRetry(t *testing.T) {
	ctx := aliyunEOFContext(t)
	payload := []byte("same bytes on both PUTs")
	size := int64(len(payload))
	cancelFirstRequest := make(chan context.CancelFunc, 1)
	releaseFirstCommit := make(chan struct{})
	firstCommitDone := make(chan struct{})
	var firstObject, published atomic.Pointer[aliyunEOFObject]
	var physicalPUTs, confirmationHEADs atomic.Int32
	var timedOut, sentPUT bool
	var lostReply error

	sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
		return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPut && !sentPUT {
				sentPUT = true
				requestCtx, cancel := context.WithCancel(r.Context())
				defer cancel()
				cancelFirstRequest <- cancel
				resp, err := next.RoundTrip(r.Clone(requestCtx))
				if errors.Is(err, context.Canceled) && r.Context().Err() == nil {
					// The server has the full body. Surface a retryable transport
					// timeout while leaving the caller and pending commit live.
					timedOut = true
					return nil, aliyunRetryTimeoutError{}
				}
				return resp, err
			}
			resp, err := next.RoundTrip(r)
			if r.Method == http.MethodPut && errors.Is(err, io.EOF) {
				lostReply = fmt.Errorf("second PUT response lost: %w", err)
				return resp, lostReply
			}
			return resp, err
		})
	},
		aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
			physicalPUTs.Add(1)
			object := readAliyunEOFObject(t, r, payload)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Errorf("holding the first PUT reply: %v", err)
				return
			}
			firstObject.Store(&object)
			go func() {
				defer close(firstCommitDone)
				defer conn.Close()
				select {
				case <-releaseFirstCommit:
					published.Store(&object)
				case <-t.Context().Done():
				}
			}()
			t.Cleanup(func() { <-firstCommitDone })
			select {
			case cancel := <-cancelFirstRequest:
				cancel()
			case <-ctx.Done():
				t.Error("the first PUT did not receive a transport cancellation")
			}
		}},
		aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
			physicalPUTs.Add(1)
			if published.Load() != nil {
				t.Error("the first PUT published before the second PUT")
			}
			object := readAliyunEOFObject(t, r, payload)
			published.Store(&object)
			dropAliyunEOFReply(t, w)
		}},
		aliyunEOFStep{aliyunEOFOptionalHEAD, func(w http.ResponseWriter, _ *http.Request) {
			confirmationHEADs.Add(1)
			published.Load().setHeaders(w.Header())
			w.WriteHeader(http.StatusOK)
		}},
	)

	err := sdk.Write(aliyunEOFOwnedContext(ctx), aliyunEOFKey, bytes.NewReader(payload), &size, nil)
	require.True(t, timedOut, "the first PUT did not time out with a live caller")
	require.NoError(t, ctx.Err())
	first, second := firstObject.Load(), published.Load()
	require.NotNil(t, first)
	require.NotNil(t, second)
	require.NotEqual(t, first.id, second.id)
	require.Equal(t, first.crc, second.crc)
	require.Equal(t, first.size, second.size)
	close(releaseFirstCommit)
	select {
	case <-firstCommitDone:
	case <-ctx.Done():
		t.Fatal("the pending first PUT did not publish")
	}
	require.Equal(t, first.id, published.Load().id)
	t.Logf("physical PUTs=%d confirmation HEADs=%d success=%t original EOF=%t late first PUT replaced the second generation",
		physicalPUTs.Load(), confirmationHEADs.Load(), err == nil, lostReply != nil && errors.Is(err, lostReply))
	require.Equal(t, int32(2), physicalPUTs.Load())
	require.ErrorIs(t, lostReply, io.EOF)
	assert.ErrorIs(t, err, lostReply)
	assert.Zero(t, confirmationHEADs.Load())
}

func TestAliyunEOFOnReusedKeyAcrossWrites(t *testing.T) {
	const key = "prefix/ckp/meta_0-0_42-0.ckp"
	first := []byte("previous metadata")
	second := []byte("replacement metadata")
	size := int64(len(second))
	var visible aliyunEOFObject
	var putCount, headCount atomic.Int32
	var lostReply error
	sdk := newAliyunEOFFixtureAt(t, key, func(next *http.Transport) http.RoundTripper {
		return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(r)
			if r.Method == http.MethodPut {
				if putCount.Add(1) == 1 && err == nil {
					_ = resp.Body.Close()
					return nil, aliyunRetryTimeoutError{}
				}
				if errors.Is(err, io.EOF) {
					lostReply = fmt.Errorf("second write lost its reply: %w", err)
					return resp, lostReply
				}
			}
			return resp, err
		})
	}, aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(first, body) {
			t.Error("first PUT did not supply its metadata")
		}
		w.WriteHeader(http.StatusOK)
	}}, aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(second, body) {
			t.Error("second PUT did not supply its metadata")
		}
		visible = aliyunEOFObject{id: r.Header.Get(aliyunEOFWriteIDHeader), size: len(body),
			crc: strconv.FormatUint(crc64.Checksum(body, aliyunCRCTable), 10)}
		dropAliyunEOFReply(t, w)
	}}, aliyunEOFStep{aliyunEOFOptionalHEAD, func(w http.ResponseWriter, _ *http.Request) {
		headCount.Add(1)
		visible.setHeaders(w.Header())
	}})

	ctx := aliyunEOFContext(t)
	// Unknown length makes the first call a single streaming PUT. The next
	// buffered Write starts at attempt one on the same key and a live context.
	err := sdk.Write(ctx, key, bytes.NewReader(first), nil, nil)
	require.ErrorAs(t, err, new(aliyunRetryTimeoutError))
	require.NoError(t, ctx.Err())
	err = sdk.Write(ctx, key, bytes.NewReader(second), &size, nil)
	require.ErrorIs(t, lostReply, io.EOF)
	t.Logf("PUTs=%d confirmation HEADs=%d success=%t", putCount.Load(), headCount.Load(), err == nil)
	assert.ErrorIs(t, err, lostReply)
	assert.Equal(t, int32(2), putCount.Load())
	assert.Zero(t, headCount.Load())
}

func TestAliyunEOFUnownedPreflightPreservesEOF(t *testing.T) {
	sdk := newAliyunEOFFixture(t, nil, aliyunEOFStep{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
		dropAliyunEOFReply(t, w)
	}})
	_, err := sdk.Exists(aliyunEOFContext(t), aliyunEOFKey)
	require.ErrorIs(t, err, io.EOF)
}

func TestAliyunEOFFreshNameCannotAuthorizeAnotherWrite(t *testing.T) {
	data := []byte("replacement")
	for _, tc := range []struct {
		name      string
		file      string
		collision bool
		firstPut  bool
		snapshot  bool
	}{
		{name: "no fresh name grant"},
		{name: "different file", file: "another-object"},
		{name: "rewrite after existing file", file: "object", collision: true},
		{name: "second write with the same grant", file: "object", firstPut: true},
		{name: "snapshot rewrite after collision", file: "object", snapshot: true, collision: true},
		{name: "snapshot second write", file: "object", snapshot: true, firstPut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var steps []aliyunEOFStep
			missing := aliyunEOFStep{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
				aliyunEOFNotFound(w)
			}}
			if tc.collision {
				steps = append(steps, aliyunEOFStep{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusOK)
				}})
			}
			if tc.firstPut {
				steps = append(steps, missing, aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
					object := readAliyunEOFObject(t, r, data)
					w.Header().Set(aliyunEOFCRCHeader, object.crc)
					w.WriteHeader(http.StatusOK)
				}})
			}
			// The target is absent again when the next Write checks it.
			steps = append(steps, missing, aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(aliyunEOFWriteIDHeader) != "" {
					t.Error("unexpected write ID for a name without ownership")
				}
				body, err := io.ReadAll(r.Body)
				if err != nil || !bytes.Equal(data, body) {
					t.Error("unexpected PUT body")
				}
				dropAliyunEOFReply(t, w)
			}})
			sdk := newAliyunEOFFixture(t, nil, steps...)
			fs := &S3FS{keyPrefix: "prefix", rawStorage: sdk, storage: sdk}
			ctx := aliyunEOFContext(t)
			if tc.snapshot {
				ctx = WithSnapshotWrite(ctx, tc.file)
			} else if tc.file != "" {
				ctx = WithFreshObjectWrite(ctx, tc.file)
			}
			vector := IOVector{FilePath: "object", Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}
			if tc.collision {
				require.True(t, moerr.IsMoErrCode(fs.Write(ctx, vector), moerr.ErrFileAlreadyExists))
			}
			if tc.firstPut {
				require.NoError(t, fs.Write(ctx, vector))
			}
			require.PanicsWithValue(t, "found EOF in Write", func() { _ = fs.Write(ctx, vector) })
		})
	}
}

func TestAliyunEOFSmallLocalSizeError(t *testing.T) {
	sdk := newAliyunEOFFixture(t, nil)
	size := int64(5)
	source := io.MultiReader(bytes.NewReader([]byte("abc")),
		iotest.ErrReader(fmt.Errorf("size does not match: %w", io.EOF)))

	err := sdk.Write(aliyunEOFContext(t), aliyunEOFKey, source, &size, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrSizeNotMatch), "got %v", err)
}

func TestAliyunEOFStreamingWrite(t *testing.T) {
	payload := []byte("single streaming PUT")
	size := int64(len(payload))

	for _, tc := range []struct {
		name string
		size *int64
	}{
		{name: "opaque known length", size: &size},
		{name: "opaque unknown length"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sdk := newAliyunEOFFixture(t, nil,
				aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
					body, err := io.ReadAll(r.Body)
					if err != nil || !bytes.Equal(body, payload) {
						t.Errorf("unexpected PUT body (%d bytes), read error %v", len(body), err)
					}
					if r.Header.Values(aliyunEOFWriteIDHeader) != nil {
						t.Error("an opaque stream sent a write ID")
					}
					dropAliyunEOFReply(t, w)
				}},
			)

			ctx := aliyunEOFContext(t)
			source := io.LimitReader(bytes.NewReader(payload), size)
			if tc.size != nil {
				// Use the single-PUT path that Write takes for large opaque streams.
				require.ErrorIs(t, sdk.putObject(aliyunEOFOwnedContext(ctx), aliyunEOFKey, source, tc.size, nil, 1), io.EOF)
			} else {
				require.ErrorIs(t, sdk.Write(aliyunEOFOwnedContext(ctx), aliyunEOFKey, source, nil, nil), io.EOF)
			}
		})
	}

	t.Run("replayable wrong CRC", func(t *testing.T) {
		var object aliyunEOFObject
		sdk := newAliyunEOFFixture(t, nil,
			aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
				object = readAliyunEOFObject(t, r, payload)
				dropAliyunEOFReply(t, w)
			}},
			aliyunEOFStep{http.MethodHead, func(w http.ResponseWriter, _ *http.Request) {
				object.setHeaders(w.Header())
				w.Header().Set(aliyunEOFCRCHeader, "0")
				w.WriteHeader(http.StatusOK)
			}},
		)
		source := &aliyunReplayablePut{
			Reader:  io.LimitReader(bytes.NewReader(payload), size),
			entries: []IOEntry{{Data: payload, Size: size}},
		}
		require.ErrorIs(t, sdk.putObject(aliyunEOFOwnedContext(aliyunEOFContext(t)), aliyunEOFKey, source, &size, nil, 1), io.EOF)
	})

	t.Run("incomplete source", func(t *testing.T) {
		var reads atomic.Int64
		source := &countingReader{R: bytes.NewReader(payload), C: &reads}
		var object aliyunEOFObject
		sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
			next.ExpectContinueTimeout = time.Minute
			return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPut {
					r = r.Clone(r.Context())
					r.Header.Set("Expect", "100-continue")
				}
				return next.RoundTrip(r)
			})
		}, aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
			// Drop the response at the headers before granting permission to send the body.
			object = aliyunEOFObject{
				id: r.Header.Get(aliyunEOFWriteIDHeader), size: len(payload),
				crc: strconv.FormatUint(crc64.Checksum(payload, crc64.MakeTable(crc64.ECMA)), 10),
			}
			if object.id == "" {
				t.Error("the PUT has no write ID")
			}
			dropAliyunEOFReply(t, w)
		}}, aliyunEOFStep{aliyunEOFOptionalHEAD, func(w http.ResponseWriter, _ *http.Request) {
			// All remote metadata matches the stable entries. The body was never read.
			object.setHeaders(w.Header())
			w.WriteHeader(http.StatusOK)
		}})

		replayable := &aliyunReplayablePut{Reader: source, entries: []IOEntry{{Data: payload, Size: size}}}
		err := sdk.putObject(aliyunEOFOwnedContext(aliyunEOFContext(t)), aliyunEOFKey, replayable, &size, nil, 1)
		require.ErrorIs(t, err, io.EOF)
		require.Zero(t, reads.Load())
	})

	t.Run("source fails after declared bytes", func(t *testing.T) {
		sourceErr := errors.New("local source failed")
		source := io.MultiReader(bytes.NewReader(payload), iotest.ErrReader(sourceErr))
		var object aliyunEOFObject
		sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
			return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodPut {
					return next.RoundTrip(r)
				}
				body, err := io.ReadAll(r.Body)
				_ = r.Body.Close()
				if !errors.Is(err, sourceErr) {
					t.Errorf("reading the SDK request body returned %v, want %v", err, sourceErr)
				}
				// Deliver the bytes already read and surface the server's lost reply
				// to the SDK, even though the transport also saw a source error.
				r = r.Clone(r.Context())
				r.Body = io.NopCloser(bytes.NewReader(body))
				r.ContentLength = int64(len(body))
				return next.RoundTrip(r)
			})
		},
			aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
				object = readAliyunEOFObject(t, r, payload)
				dropAliyunEOFReply(t, w)
			}},
			aliyunEOFStep{aliyunEOFOptionalHEAD, func(w http.ResponseWriter, _ *http.Request) {
				object.setHeaders(w.Header())
				w.WriteHeader(http.StatusOK)
			}},
		)

		replayable := &aliyunReplayablePut{Reader: source, entries: []IOEntry{{Data: payload, Size: size}}}
		err := sdk.putObject(aliyunEOFOwnedContext(aliyunEOFContext(t)), aliyunEOFKey, replayable, &size, nil, 1)
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestAliyunEOFExistsRetriesHEADOnce(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		exists      bool
		ordinaryKey bool
		wrapEOF     bool
	}{
		{name: "present", status: http.StatusOK, exists: true},
		{name: "absent", status: http.StatusNotFound},
		{name: "wrapped EOF stays bounded", wrapEOF: true},
		{name: "ordinary key retries a connection reset wrapping EOF", status: http.StatusNotFound, ordinaryKey: true, wrapEOF: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headCount := 0
			sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
				return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
					headCount++
					if _, bounded := r.Context().Deadline(); headCount == 2 && !tc.ordinaryKey && !bounded {
						t.Error("the extra HEAD lacks a deadline")
					}
					resp, err := next.RoundTrip(r)
					if tc.wrapEOF && errors.Is(err, io.EOF) {
						err = fmt.Errorf("connection reset by peer: %w", err)
					}
					return resp, err
				})
			},
				aliyunEOFStep{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
					dropAliyunEOFReply(t, w)
				}},
				aliyunEOFStep{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
					switch tc.status {
					case 0:
						dropAliyunEOFReply(t, w)
					case http.StatusNotFound:
						aliyunEOFNotFound(w)
					default:
						w.WriteHeader(tc.status)
					}
				}},
			)

			ctx := t.Context()
			if !tc.ordinaryKey {
				ctx = aliyunEOFOwnedContext(ctx)
			}
			exists, err := sdk.Exists(ctx, aliyunEOFKey)
			require.Equal(t, tc.exists, exists)
			if tc.status == 0 {
				require.ErrorIs(t, err, io.EOF)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestAliyunEOFSupplementalHEADCredentialFailure(t *testing.T) {
	payload := []byte("upload before credential refresh")
	size := int64(len(payload))
	unavailable := errors.New("credential refresh unavailable: diagnostic-credential-unavailable-canary")
	timeout := errors.New("credential refresh: i/o timeout: diagnostic-credential-timeout-canary")
	for _, tc := range []struct {
		name       string
		request    string
		refreshErr error
	}{
		{name: "PUT refresh unavailable", request: http.MethodPut, refreshErr: unavailable},
		{name: "PUT refresh timeout", request: http.MethodPut, refreshErr: timeout},
		{name: "Exists refresh unavailable", request: aliyunEOFBasicHEAD, refreshErr: unavailable},
		{name: "Exists refresh timeout", request: aliyunEOFBasicHEAD, refreshErr: timeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalEOF := fmt.Errorf("lost %s response: %w", tc.request, io.EOF)
			lostReply := false
			sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
				return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
					resp, err := next.RoundTrip(r)
					if !lostReply && errors.Is(err, io.EOF) {
						lostReply = true
						return resp, originalEOF
					}
					return resp, err
				})
			}, aliyunEOFStep{tc.request, func(w http.ResponseWriter, r *http.Request) {
				if tc.request == http.MethodPut {
					readAliyunEOFObject(t, r, payload)
				}
				dropAliyunEOFReply(t, w)
			}})

			refreshFailed := false
			id, secret := "fixture-id", "fixture-secret"
			setAliyunEOFCredential(sdk, func() (*credentials.CredentialModel, error) {
				// Fail only the signing callback after the lost reply. A subsequent
				// retry would sign successfully and reach the loopback server.
				if lostReply && !refreshFailed {
					refreshFailed = true
					return nil, tc.refreshErr
				}
				return &credentials.CredentialModel{AccessKeyId: &id, AccessKeySecret: &secret}, nil
			})

			ctx := aliyunEOFContext(t)
			var err error
			if tc.request == http.MethodPut {
				err = sdk.Write(aliyunEOFOwnedContext(ctx), aliyunEOFKey, bytes.NewReader(payload), &size, nil)
			} else {
				var exists bool
				require.NotPanics(t, func() { exists, err = sdk.Exists(aliyunEOFOwnedContext(ctx), aliyunEOFKey) })
				require.False(t, exists)
			}
			require.True(t, refreshFailed, "the supplemental HEAD did not attempt to sign")
			require.ErrorIs(t, err, originalEOF)
			require.NotErrorIs(t, err, tc.refreshErr)
		})
	}
}

func TestAliyunEOFPrimaryHEADCredentialFailure(t *testing.T) {
	sdk := newAliyunEOFFixture(t, nil)
	refreshErr := errors.New("initial credential refresh: i/o timeout")
	calls := 0
	setAliyunEOFCredential(sdk, func() (*credentials.CredentialModel, error) {
		calls++
		return nil, refreshErr
	})

	exists, err := sdk.Exists(aliyunEOFContext(t), aliyunEOFKey)
	require.False(t, exists)
	require.ErrorIs(t, err, refreshErr)
	require.Equal(t, 1, calls)
}

func setAliyunEOFCredential(sdk *AliyunSDK, get func() (*credentials.CredentialModel, error)) {
	provider := toOSSCredentialProvider(aliyunEOFCredential{get: get})
	oss.SetCredentialsProvider(provider)(&sdk.bucket.Client)
}

type aliyunEOFCredential struct {
	credentials.Credential
	get func() (*credentials.CredentialModel, error)
}

func (c aliyunEOFCredential) GetCredential() (*credentials.CredentialModel, error) {
	return c.get()
}

func TestAliyunEOFS3FSWrite(t *testing.T) {
	payload := []byte("file service write")
	const inlinePath = "s3-opts,endpoint=https://oss-diagnostic.invalid," +
		"key=diagnostic-inline-key-canary,secret=diagnostic-inline-secret-canary,token=diagnostic-inline-token-canary:/object"
	for _, tc := range []struct {
		name             string
		confirmed        bool
		preflightFailure bool
		cancelOn         string
	}{
		{name: "confirmed", confirmed: true},
		{name: "unresolved PUT returns internal error"},
		{name: "cancelled PUT confirmation preserves cancellation", cancelOn: http.MethodHead},
		{name: "preflight failure aborts before upload", preflightFailure: true},
		{name: "cancelled preflight preserves cancellation", preflightFailure: true, cancelOn: aliyunEOFBasicHEAD},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(aliyunEOFContext(t))
			defer cancel()
			var object aliyunEOFObject
			var putReplyErr error
			steps := []aliyunEOFStep{
				{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
					dropAliyunEOFReply(t, w)
				}},
				{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
					if tc.preflightFailure {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					aliyunEOFNotFound(w)
				}},
			}
			if !tc.preflightFailure {
				steps = append(steps,
					aliyunEOFStep{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
						object = readAliyunEOFObject(t, r, payload)
						dropAliyunEOFReply(t, w)
					}},
					aliyunEOFStep{http.MethodHead, func(w http.ResponseWriter, _ *http.Request) {
						object.setHeaders(w.Header())
						if !tc.confirmed {
							w.Header().Del(aliyunEOFCRCHeader)
						}
						w.WriteHeader(http.StatusOK)
					}},
				)
			}
			sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
				return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
					resp, err := next.RoundTrip(r)
					if r.Method == http.MethodHead && err == nil {
						request := r.Method
						if r.URL.Query().Has("objectMeta") {
							request = aliyunEOFBasicHEAD
						}
						if request == tc.cancelOn {
							_ = resp.Body.Close()
							cancel()
							return nil, r.Context().Err()
						}
					}
					if errors.Is(err, io.EOF) {
						err = &url.Error{Op: r.Method, URL: aliyunEOFDiagnosticURL, Err: err}
						if r.Method == http.MethodPut {
							putReplyErr = err
						}
					}
					return resp, err
				})
			}, steps...)

			// Dynamic S3 services may have no configured name. Pass the full
			// inline path so both EOF stages exercise its parsed file name.
			fs := &S3FS{keyPrefix: "prefix", rawStorage: sdk, storage: sdk}
			ctx = WithFreshObjectWrite(ctx, "object")
			err := fs.Write(ctx, IOVector{
				FilePath: inlinePath,
				Entries:  []IOEntry{{Size: int64(len(payload)), Data: payload}},
			})
			if tc.preflightFailure {
				require.NoError(t, putReplyErr)
			} else {
				require.ErrorIs(t, putReplyErr, io.EOF)
			}
			switch {
			case tc.confirmed:
				require.NoError(t, err)
			case tc.cancelOn != "":
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorIs(t, err, io.EOF)
			default:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "got %v", err)
				require.NotErrorIs(t, err, io.EOF)
				require.NotContains(t, err.Error(), "canary")
				if tc.preflightFailure {
					require.ErrorContains(t, err, "existence check for object returned EOF before PUT")
				} else {
					require.ErrorContains(t, err, "returned EOF without confirmation")
				}
			}
		})
	}
}

func TestAliyunEOFS3FSWritePartialBody(t *testing.T) {
	payload := []byte("partially consumed PUT")
	var puts int
	sdk := newAliyunEOFFixture(t, func(next *http.Transport) http.RoundTripper {
		return aliyunEOFRoundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodPut {
				return next.RoundTrip(r)
			}
			puts++
			assert.Equal(t, "/"+aliyunEOFBucket+"/"+aliyunEOFKey, r.URL.Path)
			assert.NotEmpty(t, r.Header.Get(aliyunEOFWriteIDHeader))
			defer r.Body.Close()

			// Consume one byte locally and fail before sending the PUT.
			var first [1]byte
			n, err := io.ReadFull(r.Body, first[:])
			assert.NoError(t, err)
			assert.Equal(t, len(first), n)
			assert.Equal(t, payload[:1], first[:])
			return nil, io.EOF
		})
	}, aliyunEOFStep{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
		aliyunEOFNotFound(w)
	}})

	// The fixture expects only the existence HEAD, so any verification HEAD fails the test.
	fs := &S3FS{keyPrefix: "prefix", rawStorage: sdk, storage: sdk}
	ctx := WithFreshObjectWrite(aliyunEOFContext(t), "object")
	err := fs.Write(ctx, IOVector{
		FilePath: "object",
		Entries:  []IOEntry{{Size: int64(len(payload)), Data: payload}},
	})
	require.Equal(t, 1, puts, "attempted PUTs")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "got %v", err)
	require.ErrorContains(t, err, "returned EOF without confirmation")
	require.NotErrorIs(t, err, io.EOF)
}

func TestAliyunEOFS3FSLargeWrite(t *testing.T) {
	const (
		chunkSize  = 1 << 20
		chunkCount = 64
		totalSize  = chunkSize * chunkCount
	)
	// Each entry has a distinct view of the same immutable backing array.
	backing := make([]byte, chunkSize+chunkCount-1)
	for i := range backing {
		backing[i] = byte(i ^ (i >> 7) ^ (i >> 13))
	}
	table := crc64.MakeTable(crc64.ECMA)
	wantCRC := crc64.New(table)
	entries := make([]IOEntry, chunkCount)
	for i := range entries {
		chunk := backing[i : i+chunkSize]
		entries[i] = IOEntry{Offset: int64(i * chunkSize), Size: chunkSize, Data: chunk}
		_, _ = wantCRC.Write(chunk)
	}
	wantSum := wantCRC.Sum64()

	for _, tc := range []struct {
		name       string
		replayable bool
		fresh      bool
		snapshot   bool
		diskCache  bool
	}{
		{name: "fresh key with stable entries confirms", replayable: true, fresh: true},
		{name: "first snapshot confirms", replayable: true, snapshot: true},
		{name: "confirmed fresh PUT fills disk cache", replayable: true, fresh: true, diskCache: true},
		{name: "stable entries without ownership panic on EOF", replayable: true},
		{name: "one-shot entry on fresh key returns internal error", fresh: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantConfirmation := (tc.fresh || tc.snapshot) && tc.replayable
			writeEntries := slices.Clone(entries)
			if !tc.replayable {
				writeEntries[0].ReaderForWrite = bytes.NewReader(writeEntries[0].Data)
				writeEntries[0].Data = nil
			}

			var object aliyunEOFObject
			steps := []aliyunEOFStep{
				{aliyunEOFBasicHEAD, func(w http.ResponseWriter, _ *http.Request) {
					aliyunEOFNotFound(w)
				}},
				{http.MethodPut, func(w http.ResponseWriter, r *http.Request) {
					gotCRC := crc64.New(table)
					n, err := io.Copy(gotCRC, r.Body)
					gotSum := gotCRC.Sum64()
					if err != nil || n != totalSize || gotSum != wantSum {
						t.Errorf("PUT length/CRC = %d/%016x, want %d/%016x, read error %v",
							n, gotSum, totalSize, wantSum, err)
					}
					object = aliyunEOFObject{
						id: r.Header.Get(aliyunEOFWriteIDHeader), size: int(n), crc: strconv.FormatUint(gotSum, 10),
					}
					if wantConfirmation && object.id == "" {
						t.Error("the replayable PUT has no write ID")
					}
					if !wantConfirmation && r.Header.Values(aliyunEOFWriteIDHeader) != nil {
						t.Error("the ineligible PUT sent a write ID")
					}
					dropAliyunEOFReply(t, w)
				}},
			}
			if wantConfirmation {
				steps = append(steps, aliyunEOFStep{http.MethodHead, func(w http.ResponseWriter, _ *http.Request) {
					object.setHeaders(w.Header())
					w.WriteHeader(http.StatusOK)
				}})
			}
			sdk := newAliyunEOFFixture(t, nil, steps...)

			fs := &S3FS{
				name:       "oss-fixture",
				keyPrefix:  "prefix",
				rawStorage: sdk,
				storage:    newObjectStorageHTTPTrace(newObjectStorageMetrics(newObjectStorageSemaphore(sdk, 1), "s3")),
			}
			// The 64 MiB transfer and synchronous cache fsync share this context.
			// The deadline guards against hangs, not slow I/O on a race build.
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			if tc.diskCache {
				cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(2*totalSize), nil, false, nil, "")
				require.NoError(t, err)
				require.NotNil(t, cache)
				fs.diskCache = cache
				t.Cleanup(func() { fs.Close(context.Background()) })
			}
			if tc.fresh {
				ctx = WithFreshObjectWrite(ctx, "object")
			} else if tc.snapshot {
				ctx = WithSnapshotWrite(ctx, "object")
			}
			write := func() error {
				return fs.Write(ctx, IOVector{
					FilePath: "object",
					Entries:  writeEntries,
					Policy:   ReplayDataForDiskCache,
				})
			}
			switch {
			case wantConfirmation:
				require.NoError(t, write())
				if tc.diskCache {
					require.NoError(t, ctx.Err(), "cache fill needs a live write context")
					file, err := os.Open(fs.diskCache.pathForFile("object"))
					require.NoError(t, err)
					defer file.Close()
					cachedCRC := crc64.New(table)
					n, err := io.Copy(cachedCRC, file)
					require.NoError(t, err)
					require.EqualValues(t, totalSize, n)
					require.Equal(t, wantSum, cachedCRC.Sum64())
				}
			case tc.fresh:
				err := write()
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "got %v", err)
				require.NotErrorIs(t, err, io.EOF)
			default:
				require.PanicsWithValue(t, "found EOF in Write", func() { _ = write() })
			}
		})
	}
}

type aliyunEOFObject struct {
	id   string
	size int
	crc  string
}

func readAliyunEOFObject(t *testing.T, r *http.Request, want []byte) aliyunEOFObject {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil || !bytes.Equal(body, want) {
		t.Errorf("unexpected PUT body (%d bytes, want %d), read error %v", len(body), len(want), err)
	}
	id := r.Header.Get(aliyunEOFWriteIDHeader)
	if id == "" {
		t.Error("the PUT has no write ID")
	}
	return aliyunEOFObject{
		id:   id,
		size: len(body),
		crc:  strconv.FormatUint(crc64.Checksum(body, crc64.MakeTable(crc64.ECMA)), 10),
	}
}

func (o aliyunEOFObject) setHeaders(h http.Header) {
	h.Set(aliyunEOFWriteIDHeader, o.id)
	h.Set("Content-Length", strconv.Itoa(o.size))
	h.Set(aliyunEOFCRCHeader, o.crc)
}

func aliyunEOFNotFound(w http.ResponseWriter) {
	// OSS HEAD puts the service error in a header because the response has no body.
	w.Header().Set("X-Oss-Err", base64.StdEncoding.EncodeToString([]byte("<Error><Code>NoSuchKey</Code></Error>")))
	w.WriteHeader(http.StatusNotFound)
}

func dropAliyunEOFReply(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Errorf("dropping OSS reply: %v", err)
		return
	}
	_ = conn.Close()
}

type aliyunEOFStep struct {
	request string
	reply   http.HandlerFunc
}

func newAliyunEOFFixture(
	t *testing.T,
	wrapTransport func(*http.Transport) http.RoundTripper,
	steps ...aliyunEOFStep,
) *AliyunSDK {
	t.Helper()
	return newAliyunEOFFixtureAt(t, aliyunEOFKey, wrapTransport, steps...)
}

func newAliyunEOFFixtureAt(
	t *testing.T, key string,
	wrapTransport func(*http.Transport) http.RoundTripper,
	steps ...aliyunEOFStep,
) *AliyunSDK {
	t.Helper()
	var mu sync.Mutex
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		request := r.Method
		if r.Method == http.MethodHead && r.URL.Query().Has("objectMeta") {
			request = aliyunEOFBasicHEAD
		}
		i := len(requests)
		requests = append(requests, request)
		if r.URL.Path != "/"+aliyunEOFBucket+"/"+key ||
			i >= len(steps) ||
			(request != steps[i].request && !(request == http.MethodHead && steps[i].request == aliyunEOFOptionalHEAD)) {
			t.Errorf("unexpected OSS request %d: %s %s", i+1, r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		steps[i].reply(w, r)
	}))
	t.Cleanup(func() {
		server.Close()
		mu.Lock()
		defer mu.Unlock()
		var want []string
		for _, step := range steps {
			if step.request == aliyunEOFOptionalHEAD {
				if len(requests) > len(want) {
					want = append(want, http.MethodHead)
				}
				continue
			}
			want = append(want, step.request)
		}
		require.Equal(t, want, requests, "physical OSS request sequence")
	})

	httpClient := server.Client()
	transport := httpClient.Transport.(*http.Transport)
	// A reused connection lets net/http transparently retry some HEAD failures.
	transport.DisableKeepAlives = true
	transport.Proxy = nil
	if wrapTransport != nil {
		httpClient.Transport = wrapTransport(transport)
	}
	client, err := oss.New(server.URL, "fixture-id", "fixture-secret",
		oss.ForcePathStyle(true), oss.HTTPClient(httpClient))
	require.NoError(t, err)
	bucket, err := client.Bucket(aliyunEOFBucket)
	require.NoError(t, err)
	return &AliyunSDK{bucket: bucket}
}

type aliyunEOFRoundTripper func(*http.Request) (*http.Response, error)

func (f aliyunEOFRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

// SDK-only controls enter at the boundary after S3FS has claimed the name.
func aliyunEOFOwnedContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, aliyunConfirmKey{}, aliyunEOFKey)
}

func aliyunEOFContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}
