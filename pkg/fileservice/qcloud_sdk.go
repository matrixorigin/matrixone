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
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	gotrace "runtime/trace"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/tencentyun/cos-go-sdk-v5"
	"go.uber.org/zap"
)

type QCloudSDK struct {
	name                 string
	copySourceHost       string
	client               *cos.Client
	copyCredentialDomain objectStorageCopyCredentialDomain
	perfCounterSets      []*perfcounter.CounterSet
	listMaxKeys          int
	// baseURL is the base URL of the client.
	baseURL *cos.BaseURL
	// auth is the transport of the client, which signs its requests.
	auth *cos.AuthorizationTransport
}

const (
	qcloudMultipartAbortTimeout    = 30 * time.Second
	qcloudMultipartInitTimeout     = 30 * time.Second
	qcloudMultipartInitMaxAttempts = 3
)

func NewQCloudSDK(
	ctx context.Context,
	args ObjectStorageArguments,
	perfCounterSets []*perfcounter.CounterSet,
) (_ *QCloudSDK, err error) {
	defer catch(&err)

	// args
	if err := args.validate(); err != nil {
		return nil, err
	}

	// bucket url
	baseURL, err := url.Parse(fmt.Sprintf(
		"https://%s.cos.%s.myqcloud.com",
		args.Bucket,
		args.Region,
	))
	if err != nil {
		return nil, err
	}

	// credential arguments
	keyID := args.KeyID
	keySecret := args.KeySecret
	sessionToken := args.SessionToken
	if args.shouldLoadDefaultCredentials() {
		keyID = firstNonZero(
			args.KeyID,
			os.Getenv("AWS_ACCESS_KEY_ID"),
			os.Getenv("AWS_ACCESS_KEY"),
			os.Getenv("TENCENTCLOUD_SECRETID"),
		)
		keySecret = firstNonZero(
			args.KeySecret,
			os.Getenv("AWS_SECRET_ACCESS_KEY"),
			os.Getenv("AWS_SECRET_KEY"),
			os.Getenv("TENCENTCLOUD_SECRETKEY"),
		)
		sessionToken = firstNonZero(
			args.SessionToken,
			os.Getenv("AWS_SESSION_TOKEN"),
			os.Getenv("TENCENTCLOUD_SESSIONTOKEN"),
		)
	}

	cosBaseURL := &cos.BaseURL{BucketURL: baseURL}
	client, auth := newQCloudClient(args, cosBaseURL, keyID, keySecret, sessionToken)

	logutil.Info("new object storage",
		zap.Any("sdk", "qcloud"),
		zap.Any("arguments", args),
	)

	if !args.NoBucketValidation {
		// validate bucket
		_, err := doQCloudReadWithRetry(ctx, "cos bucket head", func() (*cos.Response, error) {
			return client.Bucket.Head(ctx, &cos.BucketHeadOptions{})
		})
		if err != nil {
			return nil, err
		}
	}

	return &QCloudSDK{
		name:           args.Name,
		copySourceHost: baseURL.Host,
		client:         client,
		copyCredentialDomain: newObjectStorageCopyCredentialDomain(
			keyID, keySecret, sessionToken,
		),
		perfCounterSets: perfCounterSets,
		baseURL:         cosBaseURL,
		auth:            auth,
	}, nil
}

// newQCloudClient returns the client of baseURL and its transport, which signs the
// requests with the credentials and sends them through an HTTP transport made from args.
func newQCloudClient(args ObjectStorageArguments, baseURL *cos.BaseURL, secretID, secretKey, sessionToken string) (*cos.Client, *cos.AuthorizationTransport) {
	httpClient := newHTTPClient(args)
	auth := &cos.AuthorizationTransport{
		SecretID:     secretID,
		SecretKey:    secretKey,
		SessionToken: sessionToken,
		Transport:    httpClient.Transport,
	}
	httpClient.Transport = auth
	client := cos.NewClient(baseURL, httpClient)
	// Disable COS SDK built-in retry — MatrixOne wraps all operations in
	// its own DoWithRetry, and SDK retry would double the request count
	// and stretch failure latency.
	client.Conf.RetryOpt.Count = 0
	return client, auth
}

var _ objectStorageWithStreams = new(QCloudSDK)

func (a *QCloudSDK) streamStorage(args ObjectStorageArguments) (ObjectStorage, error) {
	secretID, secretKey, sessionToken := a.auth.GetCredential()
	client, auth := newQCloudClient(args, a.baseURL, secretID, secretKey, sessionToken)
	return &QCloudSDK{
		name:                 a.name,
		copySourceHost:       a.copySourceHost,
		client:               client,
		copyCredentialDomain: a.copyCredentialDomain,
		perfCounterSets:      a.perfCounterSets,
		listMaxKeys:          a.listMaxKeys,
		baseURL:              a.baseURL,
		auth:                 auth,
	}, nil
}

var _ objectStorageCopier = new(QCloudSDK)
var _ objectStorageIdentityReader = new(QCloudSDK)

func (a *QCloudSDK) CopyObject(
	ctx context.Context,
	src ObjectStorage,
	srcKey string,
	dstKey string,
) (bool, error) {
	s, ok := src.(*QCloudSDK)
	if !ok || !a.copyCredentialDomain.matches(s.copyCredentialDomain) {
		return false, nil
	}
	_, _, err := a.client.Object.Copy(ctx, dstKey, s.copySourceHost+"/"+srcKey, nil)
	return true, err
}

var _ ObjectStorage = new(QCloudSDK)

func (a *QCloudSDK) List(
	ctx context.Context,
	prefix string,
) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}

		var cont string

	loop1:
		for {
			result, err := a.listObjects(ctx, prefix, cont)
			if err != nil {
				yield(nil, err)
				return
			}

			for _, obj := range result.Contents {
				if !yield(&DirEntry{
					Name: obj.Key,
					Size: obj.Size,
					etag: obj.ETag,
				}, nil) {
					break loop1
				}
			}

			for _, prefix := range result.CommonPrefixes {
				if !yield(&DirEntry{
					IsDir: true,
					Name:  prefix,
				}, nil) {
					break loop1
				}
			}

			if !result.IsTruncated {
				break
			}
			cont = result.NextMarker
		}

	}
}

func (a *QCloudSDK) Stat(
	ctx context.Context,
	key string,
) (
	size int64,
	err error,
) {

	defer func() {
		if a.is404(err) {
			err = moerr.NewFileNotFoundNoCtx(key)
		}
	}()

	if err := ctx.Err(); err != nil {
		return 0, err
	}

	header, err := a.statObject(
		ctx,
		key,
	)
	if err != nil {
		return
	}

	if str := header.Get("Content-Length"); str != "" {
		size, err = strconv.ParseInt(str, 10, 64)
		if err != nil {
			return
		}
	}

	return
}

func (a *QCloudSDK) StatObjectIdentity(ctx context.Context, key string) (ObjectIdentity, error) {
	header, err := a.statObject(ctx, key)
	if err != nil {
		if a.is404(err) {
			return ObjectIdentity{}, moerr.NewFileNotFoundNoCtx(key)
		}
		return ObjectIdentity{}, err
	}
	size, err := strconv.ParseInt(header.Get("Content-Length"), 10, 64)
	if err != nil {
		return ObjectIdentity{}, err
	}
	identity := ObjectIdentity{
		VersionID: header.Get("x-cos-version-id"),
		ETag:      header.Get("ETag"),
		Size:      size,
	}
	if modified := header.Get("Last-Modified"); modified != "" {
		identity.LastModified, err = http.ParseTime(modified)
		if err != nil {
			return ObjectIdentity{}, err
		}
	}
	return identity, identity.Validate()
}

func (a *QCloudSDK) ReadObjectWithIdentity(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
	expected ObjectIdentity,
) (io.ReadCloser, error) {
	if err := expected.Validate(); err != nil {
		return nil, err
	}
	r, err := a.getObjectWithIdentity(ctx, key, min, max, &expected)
	if err != nil {
		return nil, mapQCloudConditionalReadError(err)
	}
	r = mapReadCloserErrors(r, mapQCloudConditionalReadError)
	if max == nil {
		return r, nil
	}
	return &readCloser{r: io.LimitReader(r, *max-*min), closeFunc: r.Close}, nil
}

func mapQCloudConditionalReadError(err error) error {
	var response *cos.ErrorResponse
	if errors.As(err, &response) && response.Response != nil &&
		(response.Response.StatusCode == http.StatusNotFound ||
			response.Response.StatusCode == http.StatusPreconditionFailed) {
		return errors.Join(ErrObjectChanged, moerr.NewInternalErrorNoCtx("conditional COS read failed"))
	}
	return err
}

func (a *QCloudSDK) Exists(
	ctx context.Context,
	key string,
) (
	bool,
	error,
) {

	return objectExists(ctx, key, a.statObject, a.is404)
}

func (a *QCloudSDK) Write(
	ctx context.Context,
	key string,
	r io.Reader,
	sizeHint *int64,
	expire *time.Time,
) (
	err error,
) {
	defer wrapSizeMismatchErr(&err)

	seeker, seekable := r.(io.Seeker)
	if !seekable || sizeHint == nil || *sizeHint < smallObjectThreshold {
		body, size, err := bodyOf(r)
		if err != nil {
			return err
		}
		// A reader that cannot be read again is sent only when it holds sizeHint bytes.
		if !seekable && sizeHint != nil && size != *sizeHint {
			return moerr.NewSizeNotMatchNoCtx(key)
		}
		if sizeHint == nil {
			sizeHint = &size
		}
		_, err = DoWithRetryContext(ctx, "write", func() (int, error) {
			return 0, a.putObject(
				ctx,
				key,
				io.NewSectionReader(body, 0, size),
				sizeHint,
				expire,
			)
		}, maxRetryAttemps, isRetryableQCloudPutError)
		if err != nil {
			return err
		}

	} else {
		offset, err := seeker.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		_, err = DoWithRetryContext(ctx, "write", func() (int, error) {
			if _, err := seeker.Seek(offset, io.SeekStart); err != nil {
				return 0, err
			}
			return 0, a.putObject(
				ctx,
				key,
				r,
				sizeHint,
				expire,
			)
		}, maxRetryAttemps, isRetryableQCloudPutError)
		if err != nil {
			return err
		}
	}

	return
}

// Write and uploadPart own replayable PUT bodies. Keep HTTP EOF recovery local to them,
// without making source-reader EOF or state-creating multipart POST retryable.
func isRetryableQCloudPutError(err error) bool {
	if IsRetryableError(err) {
		return true
	}
	var retryErr *cos.RetryError
	if errors.As(err, &retryErr) {
		for _, innerErr := range retryErr.Errs {
			if isRetryableQCloudPutError(innerErr) {
				return true
			}
		}
		return false
	}
	var httpErr *url.Error
	return errors.As(err, &httpErr) && httpErr.Op == "Put" && errors.Is(httpErr.Err, io.EOF)
}

// SupportsParallelMultipart reports that COS takes writes in parts.
func (a *QCloudSDK) SupportsParallelMultipart() bool {
	return true
}

func waitQCloudMultipartInitRetry(ctx context.Context, attempt int) error {
	delay := initialRetryInterval
	for i := 0; i < attempt && delay < maxRetryInterval; i++ {
		delay = time.Duration(float64(delay) * retryIntervalFactor)
	}
	if delay > maxRetryInterval {
		delay = maxRetryInterval
	}
	return waitRetry(ctx, delay)
}

func (a *QCloudSDK) initiateMultipartUpload(
	ctx context.Context,
	key string,
	opt *cos.InitiateMultipartUploadOptions,
) (*cos.InitiateMultipartUploadResult, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, qcloudMultipartInitTimeout, context.DeadlineExceeded)
	defer cancel()

	var lastErr error
	for attempt := 0; attempt < qcloudMultipartInitMaxAttempts; attempt++ {
		var wroteRequest atomic.Bool
		attemptCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			WroteRequest: func(httptrace.WroteRequestInfo) {
				wroteRequest.Store(true)
			},
		})

		metric.FSMultipartInitAttemptCounter.Inc()
		output, response, createErr := a.client.Object.InitiateMultipartUpload(attemptCtx, key, opt)
		if createErr == nil && (output == nil || output.UploadID == "") {
			createErr = moerr.NewInternalErrorNoCtxf("cos initiate multipart upload returned an empty upload id for key %q", key)
		}
		lastErr = createErr
		if output != nil && output.UploadID != "" {
			if ctxErr := ctx.Err(); ctxErr != nil {
				cleanupCtx, cleanupCancel := context.WithTimeoutCause(
					context.WithoutCancel(ctx),
					qcloudMultipartAbortTimeout,
					context.DeadlineExceeded,
				)
				defer cleanupCancel()
				if err := a.abortMultipartUpload(cleanupCtx, key, output.UploadID); err != nil {
					logutil.Warn("failed to clean up canceled cos multipart init", zap.Error(err))
				} else {
					metric.FSMultipartInitCleanupCounter.Inc()
				}
				return nil, ctxErr
			}
			if attempt > 0 || createErr != nil {
				metric.FSMultipartInitRecoveredCounter.Inc()
			}
			return output, nil
		}
		definitiveFailure := response != nil && response.Response != nil &&
			(response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices)
		commitAmbiguous := !definitiveFailure && (response != nil || wroteRequest.Load())
		if commitAmbiguous {
			metric.FSMultipartInitAmbiguousCounter.Inc()
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if commitAmbiguous {
			// Without an UploadID, no client can distinguish this request's
			// server-side state from another CN's upload. Do not list, claim, or
			// abort candidates here; COS bucket lifecycle must reclaim any orphan.
			logutil.Warn("cos multipart init is commit-ambiguous; bucket lifecycle must abort incomplete uploads",
				zap.Error(createErr))
			return nil, createErr
		}
		if !IsRetryableError(createErr) || attempt+1 >= qcloudMultipartInitMaxAttempts {
			return nil, createErr
		}
		// WroteRequest is emitted by net/http once writing starts, including
		// write failures. Its absence proves this attempt never crossed the
		// transport write boundary. A non-2xx server response also proves the
		// attempt failed, so either outcome is safe to retry.
		if err := waitQCloudMultipartInitRetry(ctx, attempt); err != nil {
			return nil, err
		}
	}
	return nil, lastErr
}

var _ multipartStorage = new(QCloudSDK)

func (a *QCloudSDK) createMultipart(ctx context.Context, key string, expire *time.Time) (string, error) {
	var expiresHeader string
	if expire != nil {
		expiresHeader = expire.UTC().Format(http.TimeFormat)
	}
	output, err := a.initiateMultipartUpload(ctx, key, &cos.InitiateMultipartUploadOptions{
		ObjectPutHeaderOptions: &cos.ObjectPutHeaderOptions{Expires: expiresHeader},
	})
	if err != nil {
		return "", err
	}
	return output.UploadID, nil
}

func (a *QCloudSDK) uploadPart(ctx context.Context, key, uploadID string, num int32, body io.ReaderAt, size int64) (string, error) {
	uploadOpt := &cos.ObjectUploadPartOptions{ContentLength: size}
	resp, err := DoWithRetryContext(ctx, "cos upload part", func() (*cos.Response, error) {
		recordS3PutRequest(ctx, a.perfCounterSets...)
		return a.client.Object.UploadPart(ctx, key, uploadID, int(num), io.NewSectionReader(body, 0, size), uploadOpt)
	}, maxRetryAttemps, isRetryableQCloudPutError)
	if err != nil {
		return "", err
	}
	recordS3AcceptedBytes(ctx, size, a.perfCounterSets...)
	if resp != nil && resp.Header != nil {
		return resp.Header.Get("ETag"), nil
	}
	return "", nil
}

func (a *QCloudSDK) completeMultipart(ctx context.Context, key, uploadID string, parts []multipartPart) error {
	opt := &cos.CompleteMultipartUploadOptions{Parts: make([]cos.Object, len(parts))}
	for i, p := range parts {
		opt.Parts[i] = cos.Object{PartNumber: int(p.num), ETag: p.etag}
	}
	_, err := DoWithRetryContext(ctx, "cos complete multipart upload", func() (*cos.CompleteMultipartUploadResult, error) {
		res, _, e := a.client.Object.CompleteMultipartUpload(ctx, key, uploadID, opt)
		return res, e
	}, maxRetryAttemps, IsRetryableError)
	return err
}

func (a *QCloudSDK) abortMultipart(ctx context.Context, key, uploadID string) error {
	return a.abortMultipartUpload(ctx, key, uploadID)
}

func (a *QCloudSDK) abortMultipartUpload(
	ctx context.Context,
	key string,
	uploadID string,
) error {
	_, err := DoWithRetryContext(ctx, "cos abort multipart upload", func() (*cos.Response, error) {
		return a.client.Object.AbortMultipartUpload(ctx, key, uploadID)
	}, maxRetryAttemps, IsRetryableError)
	return err
}

func (a *QCloudSDK) Read(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
) (
	r io.ReadCloser,
	err error,
) {

	defer func() {
		if a.is404(err) {
			err = moerr.NewFileNotFoundNoCtx(key)
		}
	}()

	r, err = a.getObject(
		ctx,
		key,
		min,
		max,
	)
	if err != nil {
		return nil, err
	}
	if max == nil {
		return r, nil
	}
	return &readCloser{
		r:         io.LimitReader(r, int64(*max-*min)),
		closeFunc: r.Close,
	}, nil
}

func (a *QCloudSDK) Delete(
	ctx context.Context,
	keys ...string,
) (
	err error,
) {

	return deleteObjectKeys(ctx, keys, 1000, a.deleteSingle, a.deleteObjects)
}

func (a *QCloudSDK) deleteSingle(ctx context.Context, key string) error {
	ctx, span := trace.Start(ctx, "QCloudSDK.deleteSingle")
	defer span.End()

	_, err := a.deleteObject(
		ctx,
		key,
	)
	if err != nil {
		return err
	}

	return nil
}

func (a *QCloudSDK) listObjects(ctx context.Context, prefix string, marker string) (*cos.BucketGetResult, error) {
	ctx, task := gotrace.NewTask(ctx, "QCloudSDK.listObjects")
	defer task.End()

	opts := &cos.BucketGetOptions{
		Delimiter: "/",
	}
	if prefix != "" {
		opts.Prefix = prefix
	}
	if marker != "" {
		opts.Marker = marker
	}
	if a.listMaxKeys > 0 {
		opts.MaxKeys = a.listMaxKeys
	}

	return doQCloudReadWithRetry(
		ctx,
		"s3 list objects",
		func() (*cos.BucketGetResult, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.List.Add(1)
			}, a.perfCounterSets...)
			result, _, err := a.client.Bucket.Get(ctx, opts)
			if err != nil {
				return nil, err
			}
			return result, nil
		},
	)
}

func (a *QCloudSDK) statObject(ctx context.Context, key string) (http.Header, error) {
	ctx, task := gotrace.NewTask(ctx, "QCloudSDK.statObject")
	defer task.End()

	return doQCloudReadWithRetry(
		ctx,
		"s3 head object",
		func() (http.Header, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Head.Add(1)
			}, a.perfCounterSets...)
			resp, err := a.client.Object.Head(ctx, key, &cos.ObjectHeadOptions{})
			if err != nil {
				return nil, err
			}
			return resp.Header, nil
		},
	)
}

func (a *QCloudSDK) putObject(
	ctx context.Context,
	key string,
	r io.Reader,
	sizeHint *int64,
	expire *time.Time,
) (err error) {
	ctx, task := gotrace.NewTask(ctx, "QCloudSDK.putObject")
	defer task.End()

	recordS3PutRequest(ctx, a.perfCounterSets...)
	var n atomic.Int64
	r = &countingReader{R: r, C: &n}

	// not retryable because Reader may be half consumed
	opts := &cos.ObjectPutOptions{}
	if sizeHint != nil {
		opts.ObjectPutHeaderOptions = &cos.ObjectPutHeaderOptions{
			ContentLength: *sizeHint,
		}
	}
	_, err = a.client.Object.Put(ctx, key, r, opts)
	if err != nil {
		return err
	}
	recordS3AcceptedBytes(ctx, n.Load(), a.perfCounterSets...)
	return nil
}

func (*QCloudSDK) rangeBackend() string { return "cos" }

func (*QCloudSDK) rangeRetryable() func(error, int) bool {
	return func(err error, status int) bool {
		if status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests {
			return false
		}
		if errors.Is(err, errRangeOpenTimeout) {
			return status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
		}
		return IsRetryableError(err)
	}
}

func (a *QCloudSDK) openRangeAttempt(ctx context.Context, key string, start, end int64, expected *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
	opts := &cos.ObjectGetOptions{Range: rangeHeader(start, end)}
	var version []string
	if ifMatch, versionID := rangeAttemptCondition(expected); ifMatch != "" {
		headers := make(http.Header)
		headers.Set("If-Match", ifMatch)
		opts.XOptionHeader = &headers
	} else if versionID != "" {
		version = []string{url.QueryEscape(versionID)}
	}
	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Get.Add(1)
	}, a.perfCounterSets...)
	resp, err := a.client.Object.Get(ctx, key, opts, version...)
	if err != nil {
		err = normalizeQCloudContextError(ctx, err)
		if expected != nil {
			err = mapQCloudConditionalReadError(err)
		} else if a.is404(err) || capturedRangeStatus(ctx) == http.StatusNotFound {
			err = moerr.NewFileNotFoundNoCtx(key)
		}
		return nil, rangeAttemptResponse{}, err
	}
	return resp.Body, responseRange(resp.StatusCode, resp.Header, "x-cos-version-id", "x-cos-request-id"), nil
}

func (a *QCloudSDK) getObject(ctx context.Context, key string, min *int64, max *int64) (io.ReadCloser, error) {
	return a.getObjectWithIdentity(ctx, key, min, max, nil)
}

func (a *QCloudSDK) getObjectWithIdentity(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
	expected *ObjectIdentity,
) (io.ReadCloser, error) {
	ctx, task := gotrace.NewTask(ctx, "QCloudSDK.getObject")
	defer task.End()

	if min == nil {
		min = ptrTo[int64](0)
	}

	retry := &bodyRetry{ctx: ctx}
	return newRetryableReader(
		func(offset int64) (io.ReadCloser, error) {
			etag, err := retry.next()
			if err != nil {
				return nil, err
			}
			var rang string
			if max != nil {
				rang = fmt.Sprintf("bytes=%d-%d", offset, *max-1)
			} else {
				rang = fmt.Sprintf("bytes=%d-", offset)
			}
			opts := &cos.ObjectGetOptions{
				Range: rang,
			}
			if expected != nil && expected.VersionID == "" {
				etag = expected.ETag
			}
			if etag != "" && (expected == nil || expected.VersionID == "") {
				headers := make(http.Header)
				headers.Set("If-Match", etag)
				opts.XOptionHeader = &headers
			}

			return doQCloudReadWithRetry(
				ctx,
				"s3 get object",
				func() (io.ReadCloser, error) {
					perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
						counter.FileService.S3.Get.Add(1)
					}, a.perfCounterSets...)
					var resp *cos.Response
					var err error
					if expected != nil && expected.VersionID != "" {
						resp, err = a.client.Object.Get(ctx, key, opts, expected.VersionID)
					} else {
						resp, err = a.client.Object.Get(ctx, key, opts)
					}
					if err != nil {
						if etag != "" && expected == nil {
							return nil, mapQCloudConditionalReadError(err)
						}
						return nil, err
					}
					retry.read(resp.Header.Get("ETag"))
					noteObjectSize(ctx, responseObjectSize(resp.Header.Get("Content-Range"), resp.ContentLength, offset, max == nil))
					return &readCloser{
						r: resp.Body,
						// A caller may stop after a boundary probe. Let the transport
						// manage connection reuse instead of downloading the remaining object.
						closeFunc: resp.Body.Close,
					}, nil
				},
			)

		},
		*min,
		IsRetryableError,
	)
}

// doQCloudReadWithRetry keeps cancellation recognizable across the COS SDK's
// opaque RetryError boundary. It is limited to side-effect-free operations;
// mutating requests need operation-specific handling for ambiguous outcomes.
func doQCloudReadWithRetry[T any](
	ctx context.Context,
	what string,
	fn func() (T, error),
) (T, error) {
	result, err := DoWithRetryContext(
		ctx,
		what,
		fn,
		maxRetryAttemps,
		IsRetryableError,
	)
	return result, normalizeQCloudContextError(ctx, err)
}

func normalizeQCloudContextError(ctx context.Context, err error) error {
	if err == nil || ctx == nil {
		return err
	}
	contextErr := ctx.Err()
	if contextErr == nil {
		return err
	}

	// cos.RetryError does not implement Unwrap, so an in-flight request can
	// lose its cancellation identity even when its only child is ctx.Err().
	// Do not collapse mixed or unrelated storage errors.
	retryErr, ok := err.(*cos.RetryError)
	if !ok || len(retryErr.Errs) != 1 {
		return err
	}
	// Follow single-error wrappers only. A match inside an aggregate can
	// hide a sibling storage failure.
	for child := retryErr.Errs[0]; child != nil; child = errors.Unwrap(child) {
		if child == contextErr {
			return contextErr
		}
	}
	return err
}

func (a *QCloudSDK) deleteObject(ctx context.Context, key string) (bool, error) {
	ctx, task := gotrace.NewTask(ctx, "QCloudSDK.deleteObject")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 delete object",
		func() (bool, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Delete.Add(1)
			}, a.perfCounterSets...)
			if _, err := a.client.Object.Delete(ctx, key); err != nil {
				return false, err
			}
			return true, nil
		},
		maxRetryAttemps,
		IsRetryableError,
	)
}

func (a *QCloudSDK) deleteObjects(ctx context.Context, keys ...string) (bool, error) {
	ctx, task := gotrace.NewTask(ctx, "QCloudSDK.deleteObjects")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 delete objects",
		func() (bool, error) {
			objects := make([]cos.Object, 0, len(keys))
			for _, key := range keys {
				objects = append(objects, cos.Object{
					Key: key,
				})
			}
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.DeleteMulti.Add(1)
			}, a.perfCounterSets...)
			_, _, err := a.client.Object.DeleteMulti(ctx, &cos.ObjectDeleteMultiOptions{
				Quiet:   true,
				Objects: objects,
			})
			if err != nil {
				return false, err
			}
			return true, nil
		},
		maxRetryAttemps,
		IsRetryableError,
	)
}

func (a *QCloudSDK) is404(err error) bool {
	if err == nil {
		return false
	}
	var resp *cos.ErrorResponse
	if errors.As(err, &resp) {
		return resp.Response.StatusCode == 404
	}
	return false
}
