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
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/xml"
	"errors"
	"io"
	"iter"
	"net"
	"net/http"
	"net/url"
	"os"
	gotrace "runtime/trace"
	"strings"
	"syscall"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"go.uber.org/zap"
)

type MinioSDK struct {
	name                   string
	endpoint               string
	supportsConditionalPut bool
	bucket                 string
	// core and client make one attempt per call; the calls on them are retried by
	// DoWithRetryContext.
	core       *minio.Core
	client     *minio.Client
	autoRegion bool
	// retryingClient retries within the SDK; it makes the calls DoWithRetryContext does
	// not retry: copies, the bucket check and object reads.
	retryingClient       *minio.Client
	copyCredentialDomain objectStorageCopyCredentialDomain
	perfCounterSets      []*perfcounter.CounterSet
	listMaxKeys          int
	// options are the options the clients are made with.
	options minio.Options
}

var _ objectStorageCopier = new(MinioSDK)
var _ objectStorageIdentityReader = new(MinioSDK)

func (a *MinioSDK) CopyObject(
	ctx context.Context,
	src ObjectStorage,
	srcKey string,
	dstKey string,
) (bool, error) {
	s, ok := src.(*MinioSDK)
	if !ok || !strings.EqualFold(a.endpoint, s.endpoint) ||
		!a.copyCredentialDomain.matches(s.copyCredentialDomain) {
		return false, nil
	}
	_, err := a.retryingClient.CopyObject(
		ctx,
		minio.CopyDestOptions{Bucket: a.bucket, Object: dstKey},
		minio.CopySrcOptions{Bucket: s.bucket, Object: srcKey},
	)
	return true, err
}

func NewMinioSDK(
	ctx context.Context,
	args ObjectStorageArguments,
	perfCounterSets []*perfcounter.CounterSet,
) (*MinioSDK, error) {

	if err := args.validate(); err != nil {
		return nil, err
	}

	options := new(minio.Options)

	// credential arguments
	keyID := args.KeyID
	keySecret := args.KeySecret
	sessionToken := args.SessionToken
	if args.shouldLoadDefaultCredentials() {
		keyID = firstNonZero(
			args.KeyID,
			os.Getenv("AWS_ACCESS_KEY_ID"),
			os.Getenv("AWS_ACCESS_KEY"),
			os.Getenv("MINIO_ROOT_USER"),
			os.Getenv("MINIO_ACCESS_KEY"),
		)
		keySecret = firstNonZero(
			args.KeySecret,
			os.Getenv("AWS_SECRET_ACCESS_KEY"),
			os.Getenv("AWS_SECRET_KEY"),
			os.Getenv("MINIO_ROOT_PASSWORD"),
			os.Getenv("MINIO_SECRET_KEY"),
		)
		sessionToken = firstNonZero(
			args.SessionToken,
			os.Getenv("AWS_SESSION_TOKEN"),
		)
	}

	// credentials providers
	var credentialProviders []credentials.Provider

	if keyID != "" && keySecret != "" {
		// static
		credentialProviders = append(credentialProviders, &credentials.Static{
			Value: credentials.Value{
				AccessKeyID:     keyID,
				SecretAccessKey: keySecret,
				SessionToken:    sessionToken,
				SignerType:      credentials.SignatureV2,
			},
		})
		credentialProviders = append(credentialProviders, &credentials.Static{
			Value: credentials.Value{
				AccessKeyID:     keyID,
				SecretAccessKey: keySecret,
				SessionToken:    sessionToken,
				SignerType:      credentials.SignatureV4,
			},
		})
		credentialProviders = append(credentialProviders, &credentials.Static{
			Value: credentials.Value{
				AccessKeyID:     keyID,
				SecretAccessKey: keySecret,
				SessionToken:    sessionToken,
				SignerType:      credentials.SignatureDefault,
			},
		})

	}

	if args.RoleARN != "" {
		// assume role
		credentialProviders = append(credentialProviders, &credentials.STSAssumeRole{
			Options: credentials.STSAssumeRoleOptions{
				AccessKey:       keyID,
				SecretKey:       keySecret,
				RoleARN:         args.RoleARN,
				RoleSessionName: args.ExternalID,
			},
		})
	}

	// special treatments for 天翼云
	if strings.Contains(args.Endpoint, "ctyunapi.cn") {
		if keyID == "" {
			// try to fetch one
			creds := credentials.NewChainCredentials(credentialProviders)
			value, err := creds.Get()
			if err != nil {
				return nil, err
			}
			keyID = value.AccessKeyID
			keySecret = value.SecretAccessKey
			sessionToken = value.SessionToken
		}
		credentialProviders = []credentials.Provider{
			&credentials.Static{
				Value: credentials.Value{
					AccessKeyID:     keyID,
					SecretAccessKey: keySecret,
					SessionToken:    sessionToken,
					SignerType:      credentials.SignatureV2,
				},
			},
		}
	}

	if args.callerCredentialsOnly && args.RoleARN != "" {
		// A requested role must never fall back to static or anonymous credentials.
		client := newHTTPClient(args)
		client.Transport = sqlMinioSTSTransport{ctx: ctx, next: client.Transport}
		provider := &credentials.STSAssumeRole{
			Client: client, STSEndpoint: args.Endpoint,
			Options: credentials.STSAssumeRoleOptions{AccessKey: keyID, SecretKey: keySecret, SessionToken: sessionToken, RoleARN: args.RoleARN, RoleSessionName: args.RoleSessionName, ExternalID: args.ExternalID, Location: args.Region},
		}
		options.Creds = credentials.New(provider)
		if _, err := options.Creds.Get(); err != nil {
			return nil, err
		}
	} else {
		options.Creds = credentials.NewChainCredentials(credentialProviders)
	}

	// region
	if args.Region != "" {
		options.Region = args.Region
	}

	// bucket lookup style
	if strings.Contains(args.Endpoint, "myqcloud") ||
		strings.Contains(args.Endpoint, "aliyuncs") {
		// 腾讯云，阿里云默认使用virtual host style
		options.BucketLookup = minio.BucketLookupDNS
	}

	// transport
	options.Transport = newHTTPClient(args).Transport

	// endpoint
	isSecure, err := minioValidateEndpoint(&args)
	if err != nil {
		return nil, err
	}
	options.Secure = isSecure

	ret := &MinioSDK{
		name:                   args.Name,
		endpoint:               args.Endpoint,
		supportsConditionalPut: args.IsMinio && !minioEndpointIsKnownUnsupported(args.Endpoint),
		bucket:                 args.Bucket,
		copyCredentialDomain: newObjectStorageCopyCredentialDomain(
			keyID, keySecret, sessionToken, args.RoleARN, args.ExternalID,
		),
		perfCounterSets: perfCounterSets,
		options:         *options,
	}
	if err := ret.newClients(); err != nil {
		return nil, err
	}

	logutil.Info("new object storage",
		zap.Any("sdk", "minio"),
		zap.Any("arguments", args),
	)

	if !args.NoBucketValidation {
		// validate
		ok, err := ret.retryingClient.BucketExists(ctx, args.Bucket)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, moerr.NewInternalErrorNoCtxf(
				"bad s3 config, no such bucket or no permissions: %v",
				args.Bucket,
			)
		}
	}

	return ret, nil
}

// newClients makes the clients of a from its options.
func (a *MinioSDK) newClients() (err error) {
	options := a.options
	a.retryingClient, err = minio.New(a.endpoint, &options)
	if err != nil {
		return err
	}
	options.MaxRetries = 1
	a.client, err = minio.New(a.endpoint, &options)
	if err != nil {
		return err
	}
	a.core, err = minio.NewCore(a.endpoint, &options)
	// The SDK also populates Region from the endpoint (or its custom resolver).
	a.autoRegion = options.Region == ""
	return err
}

var _ objectStorageWithStreams = new(MinioSDK)

func (a *MinioSDK) streamStorage(args ObjectStorageArguments) (ObjectStorage, error) {
	ret := &MinioSDK{
		name:                   a.name,
		endpoint:               a.endpoint,
		supportsConditionalPut: a.supportsConditionalPut,
		bucket:                 a.bucket,
		copyCredentialDomain:   a.copyCredentialDomain,
		perfCounterSets:        a.perfCounterSets,
		listMaxKeys:            a.listMaxKeys,
		options:                a.options,
	}
	ret.options.Transport = newHTTPClient(args).Transport
	if err := ret.newClients(); err != nil {
		return nil, err
	}
	return ret, nil
}

// MinIO's STS provider creates requests without a context. SQL dynamic services
// belong to one operation, so initial credentials and refresh borrow its lifetime.
// This transport is used only for STS, not ordinary object requests or native services.
type sqlMinioSTSTransport struct {
	ctx  context.Context
	next http.RoundTripper
}

func (t sqlMinioSTSTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.next.RoundTrip(req.WithContext(t.ctx))
}

func minioEndpointIsKnownUnsupported(endpoint string) bool {
	endpoint = strings.ToLower(endpoint)
	return strings.Contains(endpoint, "ctyunapi.cn") ||
		strings.Contains(endpoint, "myqcloud.com") ||
		strings.Contains(endpoint, "aliyuncs.com")
}

var _ ObjectStorage = new(MinioSDK)

func (a *MinioSDK) List(
	ctx context.Context,
	prefix string,
) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}

		var marker string

	loop1:
		for {
			result, err := a.listObjects(ctx, prefix, marker)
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
					Name:  prefix.Prefix,
				}, nil) {
					break loop1
				}
			}

			if !result.IsTruncated {
				break
			}
			marker = result.NextMarker
		}

	}
}

func (a *MinioSDK) Stat(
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

	info, err := a.statObject(
		ctx,
		key,
	)
	if err != nil {
		return
	}

	size = info.Size

	return
}

func (a *MinioSDK) StatObjectIdentity(ctx context.Context, key string) (ObjectIdentity, error) {
	info, err := a.statObject(ctx, key)
	if err != nil {
		if a.is404(err) {
			return ObjectIdentity{}, moerr.NewFileNotFoundNoCtx(key)
		}
		return ObjectIdentity{}, err
	}
	identity := ObjectIdentity{
		VersionID: info.VersionID, ETag: info.ETag, Size: info.Size, LastModified: info.LastModified,
	}
	return identity, identity.Validate()
}

func (a *MinioSDK) ReadObjectWithIdentity(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
	expected ObjectIdentity,
) (io.ReadCloser, error) {
	if err := expected.Validate(); err != nil {
		return nil, err
	}
	options := minio.GetObjectOptions{}
	if expected.VersionID != "" {
		options.VersionID = expected.VersionID
	} else if err := options.SetMatchETag(expected.ETag); err != nil {
		return nil, err
	}
	r, err := a.getObjectWithOptions(ctx, key, min, max, options)
	if err != nil {
		return nil, mapMinioConditionalReadError(err)
	}
	// MinIO defers the GET until the first operation on Object.
	if _, err = r.Read(nil); err != nil {
		r.Close()
		return nil, mapMinioConditionalReadError(err)
	}
	return mapReadCloserErrors(r, mapMinioConditionalReadError), nil
}

func mapMinioConditionalReadError(err error) error {
	response := minio.ToErrorResponse(err)
	if response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusPreconditionFailed {
		return errors.Join(ErrObjectChanged, moerr.NewInternalErrorNoCtx("conditional S3-compatible read failed"))
	}
	return err
}

func (a *MinioSDK) Exists(
	ctx context.Context,
	key string,
) (
	bool,
	error,
) {

	return objectExists(ctx, key, a.statObject, a.is404)
}

func (a *MinioSDK) Write(
	ctx context.Context,
	key string,
	r io.Reader,
	sizeHint *int64,
	expire *time.Time,
) (
	err error,
) {
	defer wrapSizeMismatchErr(&err)

	body, size, err := bodyOf(r)
	if err != nil {
		return err
	}
	if sizeHint != nil && size != *sizeHint {
		return moerr.NewSizeNotMatchNoCtx(key)
	}
	_, err = DoWithRetryContext(ctx, "write", func() (minio.UploadInfo, error) {
		return a.putObject(
			ctx,
			key,
			io.NewSectionReader(body, 0, size),
			&size,
			expire,
		)
	}, maxRetryAttemps, minioRetryable())
	return err
}

func (a *MinioSDK) Read(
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
	// eager read to expose file not found error
	_, err = r.Read(nil)
	if err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

func (a *MinioSDK) Delete(
	ctx context.Context,
	keys ...string,
) (
	err error,
) {

	// Finish each S3 request before submitting more keys. A failure in
	// one batch must not replay successful batches or start the next one.
	return deleteObjectKeys(ctx, keys, 1000, a.deleteSingle, a.deleteObjects)
}

func (a *MinioSDK) deleteSingle(ctx context.Context, key string) error {
	ctx, span := trace.Start(ctx, "MinioSDK.deleteSingle")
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

func (a *MinioSDK) listObjects(ctx context.Context, prefix string, marker string) (minio.ListBucketResult, error) {
	ctx, task := gotrace.NewTask(ctx, "MinioSDK.listObjects")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 list objects",
		func() (minio.ListBucketResult, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.List.Add(1)
			}, a.perfCounterSets...)
			return a.core.ListObjects(
				a.bucket,
				prefix,
				marker,
				"/",
				a.listMaxKeys,
			)
		},
		maxRetryAttemps,
		minioRetryable(),
	)
}

func (a *MinioSDK) statObject(ctx context.Context, key string) (minio.ObjectInfo, error) {
	ctx, task := gotrace.NewTask(ctx, "MinioSDK.statObject")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 head object",
		func() (minio.ObjectInfo, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Head.Add(1)
			}, a.perfCounterSets...)
			return a.client.StatObject(
				ctx,
				a.bucket,
				key,
				minio.StatObjectOptions{},
			)
		},
		maxRetryAttemps,
		minioRetryable(),
	)
}

func (a *MinioSDK) putObject(
	ctx context.Context,
	key string,
	r io.Reader,
	sizeHint *int64,
	expire *time.Time,
) (minio.UploadInfo, error) {
	ctx, task := gotrace.NewTask(ctx, "MinioSDK.putObject")
	defer task.End()
	// not retryable because Reader may be half consumed
	//TODO set expire
	recordS3PutRequest(ctx, a.perfCounterSets...)
	size := int64(-1)
	if sizeHint != nil {
		size = *sizeHint
	}
	opts := minio.PutObjectOptions{DisableMultipart: sizeHint != nil}
	if expire != nil {
		opts.Expires = *expire
	}
	if exclusiveWrite(ctx) {
		opts.DisableMultipart = true
		opts.SetMatchETagExcept("*")
	}
	info, err := a.client.PutObject(
		ctx,
		a.bucket,
		key,
		r,
		size,
		opts,
	)
	if err == nil {
		recordS3AcceptedBytes(ctx, info.Size, a.perfCounterSets...)
	}
	if exclusiveWrite(ctx) && minio.ToErrorResponse(err).StatusCode == 412 {
		err = moerr.NewFileAlreadyExistsNoCtx(key)
	}
	return info, err
}

var _ multipartStorage = new(MinioSDK)

func (a *MinioSDK) createMultipart(ctx context.Context, key string, expire *time.Time) (string, error) {
	opts := minio.PutObjectOptions{}
	if expire != nil {
		opts.Expires = *expire
	}
	return DoWithRetryContext(ctx, "create multipart upload", func() (string, error) {
		return a.core.NewMultipartUpload(ctx, a.bucket, key, opts)
	}, maxRetryAttemps, minioRetryable())
}

func (a *MinioSDK) uploadPart(ctx context.Context, key, uploadID string, num int32, body io.ReaderAt, size int64) (string, error) {
	part, err := DoWithRetryContext(ctx, "upload part", func() (minio.ObjectPart, error) {
		recordS3PutRequest(ctx, a.perfCounterSets...)
		return a.core.PutObjectPart(ctx, a.bucket, key, uploadID, int(num), io.NewSectionReader(body, 0, size), size, minio.PutObjectPartOptions{})
	}, maxRetryAttemps, minioRetryable())
	if err != nil {
		return "", err
	}
	recordS3AcceptedBytes(ctx, size, a.perfCounterSets...)
	return part.ETag, nil
}

func (a *MinioSDK) completeMultipart(ctx context.Context, key, uploadID string, parts []multipartPart) error {
	completed := make([]minio.CompletePart, len(parts))
	for i, p := range parts {
		completed[i] = minio.CompletePart{PartNumber: int(p.num), ETag: p.etag}
	}
	_, err := DoWithRetryContext(ctx, "complete multipart upload", func() (minio.UploadInfo, error) {
		return a.core.CompleteMultipartUpload(ctx, a.bucket, key, uploadID, completed, minio.PutObjectOptions{})
	}, maxRetryAttemps, minioRetryable())
	return err
}

func (a *MinioSDK) abortMultipart(ctx context.Context, key, uploadID string) error {
	_, err := DoWithRetryContext(ctx, "abort multipart upload", func() (bool, error) {
		return true, a.core.AbortMultipartUpload(ctx, a.bucket, key, uploadID)
	}, maxRetryAttemps, minioRetryable())
	return err
}

func (*MinioSDK) rangeBackend() string { return "minio" }

type minioRegionCorrection struct{ minio.ErrorResponse }

func (*MinioSDK) rangeRetryable() func(error, int) bool {
	sdkRetries := minio.MaxRetry - 1
	takeSDKRetry := func() bool {
		if sdkRetries <= 0 {
			return false
		}
		sdkRetries--
		return true
	}
	corrected := false
	return func(err error, status int) bool {
		var urlErr *url.Error
		if err == nil || errors.As(err, &urlErr) && (urlErr == nil || urlErr.Err == nil) ||
			errors.Is(err, context.Canceled) {
			return false
		}
		var correction minioRegionCorrection
		if errors.As(err, &correction) {
			if corrected || !takeSDKRetry() {
				return false
			}
			corrected = true
			return true
		}
		if status == 0 {
			// A successful bucket location response can stall before the
			// SDK issues the range GET. Charge it to this open's budget.
			if errors.Is(err, errRangeAuxiliaryTimeout) {
				return takeSDKRetry()
			}
			var apiErr minio.ErrorResponse
			if !errors.As(err, &apiErr) {
				if !minioRetryableNetworkError(err) {
					return false
				}
				var timeout net.Error
				if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout() {
					// net/http and net.Dialer use concrete timeout errors
					// that can match DeadlineExceeded via Is. Caller
					// cancellation is checked before this policy.
					root := sourceErrorRoot(err)
					return root != context.DeadlineExceeded &&
						errors.As(root, &timeout) && timeout.Timeout() && takeSDKRetry()
				}
				return takeSDKRetry()
			}
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return false
		}
		if status == http.StatusPartialContent {
			var apiErr minio.ErrorResponse
			if errors.As(err, &apiErr) {
				// MinIO Core constructs local InternalError responses when
				// parsing 206 metadata headers (Last-Modified, Expires, tags).
				// Body-read transport errors are not minio.ErrorResponse.
				return false
			}
		}
		code, _ := objectStorageErrorCode(err)
		sdkRetryable := minioRetryableStatus[status] || minioRetryableCodes[code]
		if status >= 400 && status < 500 && !sdkRetryable {
			return false
		}
		if sdkRetryable {
			return takeSDKRetry()
		}
		return IsRetryableError(err)
	}
}

// MinIO v7.0.99 retries HTTP transport failures before receiving headers.
// Match its network failures here and keep cancellation, certificate and
// wire protocol errors terminal. SDK input and credential errors are not
// network failures.
func minioRetryableNetworkError(err error) bool {
	var verification *tls.CertificateVerificationError
	var unknownCA x509.UnknownAuthorityError
	var invalidCertificate x509.CertificateInvalidError
	var hostname x509.HostnameError
	var record tls.RecordHeaderError
	var alert tls.AlertError
	var protocol *http.ProtocolError
	if errors.As(err, &verification) || errors.As(err, &unknownCA) ||
		errors.As(err, &invalidCertificate) || errors.As(err, &hostname) ||
		errors.As(err, &record) || errors.As(err, &alert) || errors.As(err, &protocol) ||
		errors.Is(err, http.ErrSchemeMismatch) {
		return false
	}
	// The standard library also returns unexported framing errors and
	// wraps TLS alerts in net.OpError.
	message := err.Error()
	if strings.HasPrefix(message, "tls: ") || strings.Contains(message, ": tls: ") ||
		strings.Contains(message, "malformed HTTP") ||
		strings.Contains(message, "server gave HTTP response to HTTPS client") ||
		strings.Contains(message, "Client sent an HTTP request to an HTTPS server") {
		return false
	}
	var op *net.OpError
	var dns *net.DNSError
	if errors.As(err, &op) || errors.As(err, &dns) || errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.ECONNABORTED) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var urlErr *url.Error
	return errors.As(err, &urlErr) && urlErr != nil && urlErr.Err != nil &&
		strings.HasPrefix(urlErr.Err.Error(), "Connection closed by foreign host ") ||
		strings.Contains(message, "http2: client connection lost") ||
		strings.Contains(message, "http2: server sent GOAWAY and closed the connection") ||
		IsRetryableError(err)
}

// minioRangeError reads and closes the wire body under the open watchdog.
// Keep a bounded copy for paths where Core needs to process the response.
func minioRangeError(resp *http.Response, location bool) ([]byte, minio.ErrorResponse, error) {
	defer resp.Body.Close()
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 5<<20))
	var apiErr minio.ErrorResponse
	if readErr != nil || xml.Unmarshal(raw, &apiErr) != nil {
		apiErr = minio.ErrorResponse{Code: resp.Status, Message: resp.Status}
		switch resp.StatusCode {
		case http.StatusForbidden:
			apiErr.Code = "AccessDenied"
		case http.StatusNotFound:
			if location {
				apiErr.Code = "NoSuchBucket"
			} else {
				apiErr.Code = "NoSuchKey"
			}
		case http.StatusConflict:
			apiErr.Code = "Conflict"
		case http.StatusPreconditionFailed:
			apiErr.Code = "PreconditionFailed"
		}
	}
	apiErr.StatusCode = resp.StatusCode
	if code := resp.Header.Get("x-minio-error-code"); code != "" {
		apiErr.Code = code
	}
	if message := resp.Header.Get("x-minio-error-desc"); message != "" {
		apiErr.Message = strings.Trim(message, `"`)
	}
	if apiErr.RequestID == "" {
		apiErr.RequestID = resp.Header.Get("x-amz-request-id")
	}
	if apiErr.Region == "" {
		apiErr.Region = resp.Header.Get("x-amz-bucket-region")
	}
	return raw, apiErr, readErr
}

func minioRetryableResponse(resp minio.ErrorResponse) bool {
	return minioRetryableStatus[resp.StatusCode] || minioRetryableCodes[resp.Code]
}

func isRetryableMinioRangeError(err error) bool {
	var resp minio.ErrorResponse
	return errors.As(err, &resp) && resp.StatusCode >= 400 && minioRetryableResponse(resp)
}

func (a *MinioSDK) minioRangeResponseHandler(open *rangeOpen, requestErr *error) func(*http.Request, bool, *http.Response, error) (*http.Response, error) {
	return func(req *http.Request, target bool, resp *http.Response, err error) (*http.Response, error) {
		location := !target && req.Method == http.MethodGet && req.URL.Query().Has("location")
		if !target && !location {
			return resp, err
		}
		if err == nil && resp != nil && resp.StatusCode >= 300 {
			raw, apiErr, readErr := minioRangeError(resp, location)
			switch {
			case location:
				switch apiErr.Code {
				case "AccessDenied", "AuthorizationHeaderMalformed", "InvalidRegion", "NotImplemented":
					// Let the SDK interpret its location fallbacks.
				default:
					if minioRetryableResponse(apiErr) {
						// Codes supplied by headers survive a truncated body.
						*requestErr = apiErr
						open.cancel(apiErr)
						return nil, apiErr
					}
				}
				var replay io.Reader = bytes.NewReader(raw)
				if readErr != nil {
					replay = io.MultiReader(replay, readerFunc(func([]byte) (int, error) { return 0, readErr }))
				}
				resp.Body = io.NopCloser(replay)
				return resp, nil
			case readErr != nil:
				err = readErr
				if !conditionalRangeConflict(apiErr.StatusCode) && apiErr.StatusCode != http.StatusRequestedRangeNotSatisfiable &&
					minioRetryableResponse(apiErr) {
					// A provider status or retryable header code is still
					// authoritative when the error body is truncated.
					err = apiErr
				}
			default:
				switch apiErr.Code {
				case "AuthorizationHeaderMalformed", "InvalidRegion", "AccessDenied":
					if a.autoRegion && apiErr.Region != "" && !conditionalRangeConflict(apiErr.StatusCode) {
						// Core populated the location cache when it built
						// the target request. It never removes this bucket.
						cached, locationErr := a.core.GetBucketLocation(req.Context(), a.bucket)
						if locationErr == nil && cached != "" && cached != apiErr.Region {
							// Let Core update its cache from the original response.
							// Closing the in-memory copy stops the retry iterator
							// before it sleeps. The outer loop reopens.
							*requestErr = minioRegionCorrection{apiErr}
							resp.Body = &readCloser{r: bytes.NewReader(raw), closeFunc: func() error {
								open.cancel(apiErr)
								return nil
							}}
							return resp, nil
						}
					}
				}
				err = apiErr
			}
		}
		if err != nil {
			// The SDK can replace the original error with context.Canceled
			// after its sole iteration. Keep the error for the outer policy.
			*requestErr = err
			open.cancel(err)
			return nil, err
		}
		return resp, nil
	}
}

func (a *MinioSDK) openRangeAttempt(ctx context.Context, key string, start, end int64, expected *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
	options := minio.GetObjectOptions{}
	options.Set("Range", rangeHeader(start, end))
	if ifMatch, versionID := rangeAttemptCondition(expected); ifMatch != "" {
		// SetMatchETag adds quotes. Preserve the strong tag verbatim.
		options.Set("If-Match", ifMatch)
	} else if versionID != "" {
		options.VersionID = versionID
	}
	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Get.Add(1)
	}, a.perfCounterSets...)
	open, ok := ctx.Value(rangeOpenKey{}).(*rangeOpen)
	if !ok {
		return nil, rangeAttemptResponse{}, moerr.NewInternalErrorNoCtx("fileservice: MinIO range open requires attempt state")
	}
	var requestErr error
	open.handleResponse = a.minioRangeResponseHandler(open, &requestErr)
	body, _, header, err := a.core.GetObject(ctx, a.bucket, key, options)
	if requestErr != nil {
		err = requestErr
	}
	if err != nil {
		if expected != nil {
			err = mapMinioConditionalReadError(err)
			if conditionalRangeConflict(open.status) && !errors.Is(err, ErrObjectChanged) {
				err = errors.Join(ErrObjectChanged, err)
			}
		} else if open.status == http.StatusNotFound || a.is404(err) {
			err = moerr.NewFileNotFoundNoCtx(key)
		}
	}
	return body, responseRange(open.status, header, "x-amz-version-id", "x-amz-request-id"), err
}

func (a *MinioSDK) getObject(ctx context.Context, key string, min *int64, max *int64) (io.ReadCloser, error) {
	return a.getObjectWithOptions(ctx, key, min, max, minio.GetObjectOptions{})
}

func (a *MinioSDK) getObjectWithOptions(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
	options minio.GetObjectOptions,
) (io.ReadCloser, error) {
	ctx, task := gotrace.NewTask(ctx, "MinioSDK.getObject")
	defer task.End()
	if min == nil {
		min = ptrTo[int64](0)
	}
	if max != nil && *max <= *min {
		return nil, moerr.NewEmptyRangeNoCtx(key)
	}
	retry := &bodyRetry{ctx: ctx}
	var last *minio.Object
	r, err := newRetryableReader(
		func(offset int64) (io.ReadCloser, error) {
			// MinIO reads the object's info with its first request.
			if last != nil {
				if info, err := last.Stat(); err == nil {
					retry.read(info.ETag)
				}
			}
			etag, err := retry.next()
			if err != nil {
				return nil, err
			}
			if etag != "" && options.VersionID == "" && options.Header().Get("If-Match") == "" {
				if err := options.SetMatchETag(etag); err != nil {
					return nil, err
				}
			}
			if max != nil {
				if err := options.SetRange(offset, *max-1); err != nil {
					return nil, err
				}
			}
			reqCtx, cancel := context.WithCancel(ctx)
			obj, err := DoWithRetryContext(
				ctx,
				"s3 get object",
				func() (obj *minio.Object, err error) {
					perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
						counter.FileService.S3.Get.Add(1)
					}, a.perfCounterSets...)
					return a.retryingClient.GetObject(reqCtx, a.bucket, key, options)
				},
				maxRetryAttemps,
				IsRetryableError,
			)
			if err != nil {
				cancel()
				return nil, err
			}
			last = obj
			closeObj := func() error {
				err := obj.Close()
				cancel()
				return err
			}
			if max != nil {
				// Seek would replace the bounded Range with an open-ended one.
				// Close the bounded response directly, without draining unread data.
				if etag != "" {
					return mapReadCloserErrors(&readCloser{r: obj, closeFunc: closeObj}, mapMinioConditionalReadError), nil
				}
				return &readCloser{r: &minioETagNoter{obj: obj, retry: retry}, closeFunc: closeObj}, nil
			}
			if offset > 0 {
				if _, err := obj.Seek(offset, 0); err != nil {
					_ = closeObj()
					if etag != "" {
						return nil, mapMinioConditionalReadError(err)
					}
					return nil, err
				}
			}
			var body io.Reader = obj
			if etag == "" {
				body = &minioETagNoter{obj: obj, retry: retry}
			}
			return &readCloser{
				r: body,
				closeFunc: func() error {
					return drainAndClose(obj, obj, cancel)
				},
			}, nil
		},
		*min,
		IsRetryableError,
	)
	if err != nil {
		return nil, err
	}
	if max != nil {
		return &readCloser{r: io.LimitReader(r, *max-*min), closeFunc: r.Close}, nil
	}
	return r, nil
}

func (a *MinioSDK) deleteObject(ctx context.Context, key string) (any, error) {
	ctx, task := gotrace.NewTask(ctx, "MinioSDK.deleteObject")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 delete object",
		func() (any, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Delete.Add(1)
			}, a.perfCounterSets...)
			if err := a.client.RemoveObject(ctx, a.bucket, key, minio.RemoveObjectOptions{}); err != nil {
				return nil, err
			}
			return nil, nil
		},
		maxRetryAttemps,
		minioRetryable(),
	)
}

func (a *MinioSDK) deleteObjects(ctx context.Context, keys ...string) (any, error) {
	ctx, task := gotrace.NewTask(ctx, "MinioSDK.deleteObjects")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 delete objects",
		func() (_ any, err error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.DeleteMulti.Add(1)
			}, a.perfCounterSets...)
			objsCh := make(chan minio.ObjectInfo)
			errCh := a.client.RemoveObjects(ctx, a.bucket, objsCh, minio.RemoveObjectsOptions{})
			// The SDK can report one error per key. Its senders do not
			// observe cancellation, so drain them before returning or retrying.
			defer func() {
				close(objsCh)
				err = drainMinioDeleteErrors(ctx, errCh, err)
			}()
			for _, key := range keys {
				select {
				case objsCh <- minio.ObjectInfo{Key: key}:
				case failure := <-errCh:
					// Validation or a cancelled single-delete fallback
					// can finish before accepting all input.
					return nil, cmp.Or(failure.Err, ctx.Err(), io.ErrClosedPipe)
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, nil
		},
		maxRetryAttemps,
		minioRetryable(),
	)
}

func drainMinioDeleteErrors(ctx context.Context, failures <-chan minio.RemoveObjectError, first error) error {
	for failure := range failures {
		if first == nil {
			first = failure.Err
		}
	}
	// Cancellation can close the SDK channel without a final result.
	return cmp.Or(first, ctx.Err())
}

// minioRetryableStatus and minioRetryableCodes are the response statuses and error codes
// the MinIO SDK retries.
var (
	minioRetryableStatus = map[int]bool{
		http.StatusRequestTimeout: true, http.StatusTooManyRequests: true, 499: true,
		http.StatusInternalServerError: true, http.StatusBadGateway: true,
		http.StatusServiceUnavailable: true, http.StatusGatewayTimeout: true, 520: true,
	}
	minioRetryableCodes = map[string]bool{
		"RequestError": true, "RequestTimeout": true, "Throttling": true, "ThrottlingException": true,
		"RequestLimitExceeded": true, "RequestThrottled": true, "InternalError": true,
		"ExpiredToken": true, "ExpiredTokenException": true,
		"SlowDown": true, "SlowDownWrite": true, "SlowDownRead": true,
	}
)

// minioRetryable returns the retry check of one call: an error IsRetryableError retries
// is retried; an error whose response has a status or an error code the MinIO SDK retries
// is retried as often as the SDK retries it.
func minioRetryable() func(error) bool {
	sdkRetries := minio.MaxRetry - 1
	return func(err error) bool {
		if IsRetryableError(err) {
			return true
		}
		resp := minio.ToErrorResponse(err)
		if sdkRetries > 0 && (minioRetryableStatus[resp.StatusCode] || minioRetryableCodes[resp.Code]) {
			sdkRetries--
			return true
		}
		return false
	}
}

func (a *MinioSDK) is404(err error) bool {
	if err == nil {
		return false
	}
	resp := minio.ToErrorResponse(err)
	return resp.Code == "NoSuchKey" || resp.StatusCode == http.StatusNotFound
}

func minioValidateEndpoint(args *ObjectStorageArguments) (isSecure bool, err error) {
	if args.Endpoint == "" {
		return false, nil
	}

	endpointURL, err := url.Parse(args.Endpoint)
	if err != nil {
		return false, err
	}
	isSecure = endpointURL.Scheme == "https"
	endpointURL.Scheme = ""
	args.Endpoint = endpointURL.String()
	args.Endpoint = strings.TrimLeft(args.Endpoint, "/")

	return
}

// minioETagNoter reads obj and notes the ETag of its response in retry once its first
// read has made the request.
type minioETagNoter struct {
	obj   *minio.Object
	retry *bodyRetry
	noted bool
}

func (m *minioETagNoter) Read(p []byte) (int, error) {
	n, err := m.obj.Read(p)
	if !m.noted {
		m.noted = true
		if info, statErr := m.obj.Stat(); statErr == nil {
			m.retry.read(info.ETag)
		}
	}
	return n, err
}
