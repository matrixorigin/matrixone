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
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	nethttp "net/http"
	"net/url"
	"os"
	gotrace "runtime/trace"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	smithy "github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
)

type AwsSDKv2 struct {
	name                 string
	endpoint             string
	bucket               string
	client               *s3.Client
	copyCredentialDomain objectStorageCopyCredentialDomain
	perfCounterSets      []*perfcounter.CounterSet
	listMaxKeys          int32
	disableMultiDelete   atomic.Bool
	// readClient, when set, is the HTTP client of the object reads.
	readClient *nethttp.Client
}

const awsMultipartAbortTimeout = 30 * time.Second

var _ objectStorageCopier = new(AwsSDKv2)
var _ objectStorageIdentityReader = new(AwsSDKv2)

func (a *AwsSDKv2) CopyObject(
	ctx context.Context,
	src ObjectStorage,
	srcKey string,
	dstKey string,
) (bool, error) {
	s, ok := src.(*AwsSDKv2)
	if !ok || !strings.EqualFold(a.endpoint, s.endpoint) ||
		!a.copyCredentialDomain.matches(s.copyCredentialDomain) {
		return false, nil
	}
	_, err := a.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     aws.String(a.bucket),
		CopySource: aws.String(url.PathEscape(s.bucket + "/" + srcKey)),
		Key:        aws.String(dstKey),
	})
	return true, err
}

func NewAwsSDKv2(
	ctx context.Context,
	args ObjectStorageArguments,
	perfCounterSets []*perfcounter.CounterSet,
) (*AwsSDKv2, error) {

	if err := args.validate(); err != nil {
		return nil, err
	}

	operationCtx := ctx
	ctx, cancel := context.WithTimeoutCause(ctx, time.Minute, moerr.CauseNewAwsSDKv2)
	defer cancel()

	credentialCtx := ctx
	if args.callerCredentialsOnly {
		// SQL providers live for the operation, including credential refresh,
		// rather than this constructor's temporary timeout context.
		credentialCtx = operationCtx
	}
	credentialProvider, err := args.credentialsProviderForAwsSDKv2(credentialCtx)
	if err != nil {
		return nil, moerr.AttachCause(ctx, err)
	}

	// validate
	var copyCredentialDomain objectStorageCopyCredentialDomain
	if credentialProvider != nil {
		credential, retrieveErr := credentialProvider.Retrieve(ctx)
		err = retrieveErr
		if err != nil {
			return nil, moerr.AttachCause(ctx, err)
		}
		copyCredentialDomain = newObjectStorageCopyCredentialDomain(
			credential.AccessKeyID, credential.SecretAccessKey, credential.SessionToken,
		)
	}

	httpClient := newHTTPClient(args)

	var awsConfig aws.Config
	if args.callerCredentialsOnly {
		awsConfig = explicitAWSConfig(args, credentialProvider, httpClient)
	} else {
		// options for loading configs
		loadConfigOptions := []func(*config.LoadOptions) error{
			config.WithLogger(logutil.GetS3Logger()),
			// Keep the pre-v1.99 S3 behavior for existing object-storage
			// deployments. Newer AWS SDKs default to calculating and validating
			// checksums whenever an operation supports them, which changes the
			// wire contract for S3-compatible services. Required checksums remain
			// enabled while optional checksums stay disabled until each backend has
			// an explicit compatibility test.
			config.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
			config.WithResponseChecksumValidation(aws.ResponseChecksumValidationWhenRequired),
			config.WithClientLogMode(
				aws.LogSigning |
					aws.LogRetries |
					aws.LogRequest |
					aws.LogResponse |
					aws.LogDeprecatedUsage |
					aws.LogRequestEventMessage |
					aws.LogResponseEventMessage,
			),
			config.WithHTTPClient(httpClient),
		}

		// shared config profile
		if args.SharedConfigProfile != "" {
			loadConfigOptions = append(loadConfigOptions,
				config.WithSharedConfigProfile(args.SharedConfigProfile),
			)
		}

		if credentialProvider != nil {
			loadConfigOptions = append(loadConfigOptions,
				config.WithCredentialsProvider(
					credentialProvider,
				),
			)
		}

		awsConfig, err = config.LoadDefaultConfig(ctx, loadConfigOptions...)
	}
	if err != nil {
		return nil, moerr.AttachCause(ctx, err)
	}

	// options for s3 client
	s3Options := []func(*s3.Options){
		func(opts *s3.Options) {
			opts.Retryer = newAWSRetryer()
			opts.HTTPClient = httpClient
		},
	}

	// credential provider for s3 client
	if credentialProvider != nil {
		s3Options = append(s3Options,
			func(opt *s3.Options) {
				opt.Credentials = credentialProvider
			},
		)
	}

	// endpoint for s3 client
	if args.Endpoint != "" {
		s3Options = append(s3Options, func(opts *s3.Options) {
			opts.BaseEndpoint = aws.String(args.Endpoint)
		})
		if args.IsMinio {
			// special handling for MinIO
			s3Options = append(s3Options,
				func(opts *s3.Options) {
					opts.EndpointOptions.ResolvedRegion = args.Region
				},
			)
		}
	}

	// region for s3 client
	if args.Region != "" {
		s3Options = append(s3Options,
			func(opt *s3.Options) {
				opt.Region = args.Region
			},
		)
	}

	// new s3 client
	client := s3.NewFromConfig(
		awsConfig,
		s3Options...,
	)

	logutil.Info("new object storage",
		zap.Any("sdk", "aws v2"),
		zap.Any("arguments", args),
	)

	if !args.NoBucketValidation {
		// head bucket to validate
		_, err = client.HeadBucket(ctx, &s3.HeadBucketInput{
			Bucket: ptrTo(args.Bucket),
		})
		if err != nil {
			err = moerr.AttachCause(ctx, err)
			return nil, moerr.NewInternalErrorNoCtxf("bad s3 config: %v", err)
		}
	}

	return &AwsSDKv2{
		name:                 args.Name,
		endpoint:             args.Endpoint,
		bucket:               args.Bucket,
		client:               client,
		copyCredentialDomain: copyCredentialDomain,
		perfCounterSets:      perfCounterSets,
	}, nil

}

var _ ObjectStorage = new(AwsSDKv2)

var _ objectStorageWithStreams = new(AwsSDKv2)

func (a *AwsSDKv2) streamStorage(args ObjectStorageArguments) (ObjectStorage, error) {
	return &AwsSDKv2{
		name:                 a.name,
		endpoint:             a.endpoint,
		bucket:               a.bucket,
		client:               a.client,
		copyCredentialDomain: a.copyCredentialDomain,
		perfCounterSets:      a.perfCounterSets,
		listMaxKeys:          a.listMaxKeys,
		readClient:           newHTTPClient(args),
	}, nil
}

func (a *AwsSDKv2) List(
	ctx context.Context,
	prefix string,
) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		select {
		case <-ctx.Done():
			yield(nil, ctx.Err())
			return
		default:
		}

		var marker *string

	loop1:
		for {
			output, err := a.listObjects(
				ctx,
				&s3.ListObjectsInput{
					Bucket:    ptrTo(a.bucket),
					Delimiter: ptrTo("/"),
					Prefix:    zeroToNil(prefix),
					Marker:    marker,
					MaxKeys:   zeroToNil(a.listMaxKeys),
				},
			)
			if err != nil {
				yield(nil, err)
				return
			}

			for _, obj := range output.Contents {
				if !yield(&DirEntry{
					Name: *obj.Key,
					Size: *obj.Size,
					etag: aws.ToString(obj.ETag),
				}, nil) {
					break loop1
				}
			}

			for _, prefix := range output.CommonPrefixes {
				if !yield(&DirEntry{
					IsDir: true,
					Name:  *prefix.Prefix,
				}, nil) {
					break loop1
				}
			}

			if !*output.IsTruncated {
				break
			}
			marker = output.NextMarker
		}

	}
}

func (a *AwsSDKv2) Stat(
	ctx context.Context,
	key string,
) (
	size int64,
	err error,
) {

	select {
	case <-ctx.Done():
		err = ctx.Err()
		return
	default:
	}

	output, err := a.headObject(
		ctx,
		&s3.HeadObjectInput{
			Bucket: ptrTo(a.bucket),
			Key:    ptrTo(key),
		},
	)
	if err != nil {
		var httpError *http.ResponseError
		if errors.As(err, &httpError) {
			if httpError.Response.StatusCode == 404 {
				err = moerr.NewFileNotFound(ctx, key)
				return
			}
		}
		return
	}

	size = *output.ContentLength

	return
}

func (a *AwsSDKv2) StatObjectIdentity(ctx context.Context, key string) (ObjectIdentity, error) {
	output, err := a.headObject(ctx, &s3.HeadObjectInput{
		Bucket: ptrTo(a.bucket),
		Key:    ptrTo(key),
	})
	if err != nil {
		return ObjectIdentity{}, a.mapError(err, key)
	}
	identity := ObjectIdentity{
		Size:      aws.ToInt64(output.ContentLength),
		ETag:      aws.ToString(output.ETag),
		VersionID: aws.ToString(output.VersionId),
	}
	if output.LastModified != nil {
		identity.LastModified = *output.LastModified
	}
	return identity, identity.Validate()
}

func (a *AwsSDKv2) ReadObjectWithIdentity(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
	expected ObjectIdentity,
) (io.ReadCloser, error) {
	if err := expected.Validate(); err != nil {
		return nil, err
	}
	params := &s3.GetObjectInput{Bucket: ptrTo(a.bucket), Key: ptrTo(key)}
	if expected.VersionID != "" {
		params.VersionId = ptrTo(expected.VersionID)
	} else {
		params.IfMatch = ptrTo(expected.ETag)
	}
	r, err := a.getObject(ctx, min, max, params)
	if err != nil {
		// Preserve the conditional-read contract before the ordinary S3 mapper
		// turns a deleted planned version into a generic file-not-found error.
		return nil, a.mapError(mapAWSConditionalReadError(err), key)
	}
	r = mapReadCloserErrors(r, mapAWSConditionalReadError)
	if max == nil {
		return r, nil
	}
	return &readCloser{
		r:         io.LimitReader(r, *max-*min),
		closeFunc: r.Close,
	}, nil
}

func mapAWSConditionalReadError(err error) error {
	var responseError *http.ResponseError
	if errors.As(err, &responseError) && responseError.Response != nil &&
		(responseError.Response.StatusCode == nethttp.StatusNotFound ||
			responseError.Response.StatusCode == nethttp.StatusPreconditionFailed) {
		return errors.Join(ErrObjectChanged, moerr.NewInternalErrorNoCtx("conditional S3 read failed"))
	}
	return err
}

func (a *AwsSDKv2) Exists(
	ctx context.Context,
	key string,
) (
	bool,
	error,
) {
	output, err := a.headObject(
		ctx,
		&s3.HeadObjectInput{
			Bucket: ptrTo(a.bucket),
			Key:    ptrTo(key),
		},
	)
	if err != nil {
		var httpError *http.ResponseError
		if errors.As(err, &httpError) {
			if httpError.Response.StatusCode == 404 {
				return false, nil
			}
		}
		return false, err
	}
	return output != nil, nil
}

func (a *AwsSDKv2) Write(
	ctx context.Context,
	key string,
	r io.Reader,
	sizeHint *int64,
	expire *time.Time,
) (
	err error,
) {
	defer wrapSizeMismatchErr(&err)

	if _, seeker := r.(io.Seeker); sizeHint == nil || !seeker || *sizeHint < smallObjectThreshold || exclusiveWrite(ctx) {
		body, size, err := bodyOf(r)
		if err != nil {
			return err
		}
		if sizeHint == nil {
			sizeHint = &size
		}
		_, err = DoWithRetryContext(ctx, "write", func() (*s3.PutObjectOutput, error) {
			return a.putObject(
				ctx,
				&s3.PutObjectInput{
					Bucket:        ptrTo(a.bucket),
					Key:           ptrTo(key),
					Body:          io.NewSectionReader(body, 0, size),
					ContentLength: sizeHint,
					Expires:       expire,
				},
				func(opts *s3.Options) {
					opts.Retryer = aws.NopRetryer{}
				},
			)
		}, maxRetryAttemps, awsRetryable())
		if err != nil {
			return err
		}

	} else {
		_, err = a.putObject(
			ctx,
			&s3.PutObjectInput{
				Bucket:        ptrTo(a.bucket),
				Key:           ptrTo(key),
				Body:          r,
				ContentLength: sizeHint,
				Expires:       expire,
			},
			func(opts *s3.Options) {
				opts.Retryer = aws.NopRetryer{}
			},
		)
		if err != nil {
			return err
		}
	}

	return
}

// abortMultipartUpload keeps cleanup alive after caller cancellation while
// bounding the time a failed write can spend waiting for S3 to respond.
func (a *AwsSDKv2) abortMultipartUpload(ctx context.Context, key string, uploadID *string, timeout time.Duration) error {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	_, err := a.client.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
		Bucket:   ptrTo(a.bucket),
		Key:      ptrTo(key),
		UploadId: uploadID,
	})
	return err
}

var _ multipartStorage = new(AwsSDKv2)

func (a *AwsSDKv2) createMultipart(ctx context.Context, key string, expire *time.Time) (string, error) {
	output, err := DoWithRetryContext(ctx, "create multipart upload", func() (*s3.CreateMultipartUploadOutput, error) {
		return a.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
			Bucket:  ptrTo(a.bucket),
			Key:     ptrTo(key),
			Expires: expire,
		}, withoutSDKRetries(nil)...)
	}, maxRetryAttemps, awsRetryable())
	if err != nil {
		return "", err
	}
	return aws.ToString(output.UploadId), nil
}

func (a *AwsSDKv2) uploadPart(ctx context.Context, key, uploadID string, num int32, body io.ReaderAt, size int64) (string, error) {
	output, err := DoWithRetryContext(ctx, "upload part", func() (*s3.UploadPartOutput, error) {
		recordS3PutRequest(ctx, a.perfCounterSets...)
		return a.client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:     ptrTo(a.bucket),
			Key:        ptrTo(key),
			PartNumber: &num,
			UploadId:   &uploadID,
			Body:       io.NewSectionReader(body, 0, size),
		}, withoutSDKRetries(nil)...)
	}, maxRetryAttemps, awsRetryable())
	if err != nil {
		return "", err
	}
	recordS3AcceptedBytes(ctx, size, a.perfCounterSets...)
	return aws.ToString(output.ETag), nil
}

func (a *AwsSDKv2) completeMultipart(ctx context.Context, key, uploadID string, parts []multipartPart) error {
	completed := make([]types.CompletedPart, len(parts))
	for i, p := range parts {
		completed[i] = types.CompletedPart{ETag: ptrTo(p.etag), PartNumber: ptrTo(p.num)}
	}
	_, err := DoWithRetryContext(ctx, "complete multipart upload", func() (*s3.CompleteMultipartUploadOutput, error) {
		return a.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			Bucket:          ptrTo(a.bucket),
			Key:             ptrTo(key),
			UploadId:        &uploadID,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
		}, withoutSDKRetries(nil)...)
	}, maxRetryAttemps, awsRetryable())
	return err
}

func (a *AwsSDKv2) abortMultipart(ctx context.Context, key, uploadID string) error {
	return a.abortMultipartUpload(ctx, key, &uploadID, awsMultipartAbortTimeout)
}

func (a *AwsSDKv2) Read(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
) (
	r io.ReadCloser,
	err error,
) {

	r, err = a.getObject(
		ctx,
		min,
		max,
		&s3.GetObjectInput{
			Bucket: ptrTo(a.bucket),
			Key:    ptrTo(key),
		},
	)
	err = a.mapError(err, key)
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

func (a *AwsSDKv2) Delete(
	ctx context.Context,
	keys ...string,
) (
	err error,
) {

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if len(keys) == 0 {
		return nil
	}
	if len(keys) == 1 {
		return a.deleteSingle(ctx, keys[0])
	}

	objs := make([]types.ObjectIdentifier, 0, 1000)
	for _, key := range keys {
		objs = append(objs, types.ObjectIdentifier{Key: ptrTo(key)})
		if len(objs) == 1000 {
			if err := a.deleteMultiObj(ctx, objs); err != nil {
				return err
			}
			objs = objs[:0]
		}
	}
	if err := a.deleteMultiObj(ctx, objs); err != nil {
		return err
	}
	return nil
}

func (a *AwsSDKv2) deleteSingle(ctx context.Context, key string) error {
	ctx, span := trace.Start(ctx, "AwsSDKv2.deleteSingle")
	defer span.End()
	_, err := a.deleteObject(
		ctx,
		&s3.DeleteObjectInput{
			Bucket: ptrTo(a.bucket),
			Key:    ptrTo(key),
		},
	)
	if err != nil {
		return err
	}

	return nil
}

func (a *AwsSDKv2) deleteMultiObj(ctx context.Context, objs []types.ObjectIdentifier) error {
	ctx, span := trace.Start(ctx, "AwsSDKv2.deleteMultiObj")
	defer span.End()
	if a.disableMultiDelete.Load() {
		return a.deleteMultiObjOneByOne(ctx, objs)
	}
	output, err := a.deleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: ptrTo(a.bucket),
		Delete: &types.Delete{
			Objects: objs,
			// In quiet mode the response includes only keys where the delete action encountered an error.
			Quiet: ptrTo(true),
		},
	})
	// delete api failed
	if err != nil {
		if isS3APIErrorCode(err, "MalformedXML") || isS3APIMultiDeleteChecksumError(err) {
			a.disableMultiDelete.Store(true)
			logutil.Warn(
				"s3 delete objects is incompatible with this endpoint, disabling multi-delete and falling back to single deletes",
				zap.String("fs", a.name),
				zap.String("bucket", a.bucket),
				zap.Int("count", len(objs)),
				zap.Error(err),
			)
			return a.deleteMultiObjOneByOne(ctx, objs)
		}
		return err
	}
	// delete api success, but with delete file failed.
	message := strings.Builder{}
	if len(output.Errors) > 0 {
		for _, Error := range output.Errors {
			if *Error.Code == (*types.NoSuchKey)(nil).ErrorCode() {
				continue
			}
			message.WriteString(fmt.Sprintf("%s: %s, %s;", *Error.Key, *Error.Code, *Error.Message))
		}
	}
	if message.Len() > 0 {
		return moerr.NewInternalErrorNoCtxf("S3 Delete failed: %s", message.String())
	}
	return nil
}

// Newer AWS SDK v2 releases use CRC32 for the required DeleteObjects checksum,
// while older SDKs sent Content-MD5. Some S3-compatible endpoints reject the
// newer request with one of these request-level errors. Treat that response as
// endpoint incompatibility, fall back to individual DeleteObject calls, and
// disable batching for later calls.
func isS3APIMultiDeleteChecksumError(err error) bool {
	for _, code := range []string{"MissingContentMD5", "MissingArgument", "InvalidDigest", "BadDigest", "InvalidRequest", "BadRequest"} {
		if isS3APIErrorCode(err, code) {
			return true
		}
	}
	// Some S3-compatible endpoints surface the missing-header rejection as a
	// generic BadRequest or return the detail without a structured S3 error code.
	// Keep the fallback narrow to this compatibility signal instead of treating
	// arbitrary 4xx responses as a reason to disable batch deletes.
	return strings.Contains(strings.ToLower(err.Error()), "content-md5")
}

func (a *AwsSDKv2) deleteMultiObjOneByOne(ctx context.Context, objs []types.ObjectIdentifier) error {
	message := strings.Builder{}
	for _, obj := range objs {
		if err := ctx.Err(); err != nil {
			return err
		}

		if obj.Key == nil {
			return moerr.NewInternalErrorNoCtx("S3 delete fallback got nil key")
		}

		if err := a.deleteSingle(ctx, *obj.Key); err != nil {
			message.WriteString(fmt.Sprintf("%s: %v;", *obj.Key, err))
		}
	}
	if message.Len() > 0 {
		return moerr.NewInternalErrorNoCtxf("S3 delete fallback failed: %s", message.String())
	}
	return nil
}

func (a *AwsSDKv2) listObjects(ctx context.Context, params *s3.ListObjectsInput, optFns ...func(*s3.Options)) (*s3.ListObjectsOutput, error) {
	ctx, task := gotrace.NewTask(ctx, "AwsSDKv2.listObjects")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 list objects",
		func() (*s3.ListObjectsOutput, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.List.Add(1)
			}, a.perfCounterSets...)
			return a.client.ListObjects(ctx, params, withoutSDKRetries(optFns)...)
		},
		maxRetryAttemps,
		awsRetryable(),
	)
}

func (a *AwsSDKv2) headObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	ctx, task := gotrace.NewTask(ctx, "AwsSDKv2.headObject")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 head object",
		func() (*s3.HeadObjectOutput, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Head.Add(1)
			}, a.perfCounterSets...)
			return a.client.HeadObject(ctx, params, withoutSDKRetries(optFns)...)
		},
		maxRetryAttemps,
		awsRetryable(),
	)
}

func (a *AwsSDKv2) putObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	ctx, task := gotrace.NewTask(ctx, "AwsSDKv2.putObject")
	defer task.End()
	if exclusiveWrite(ctx) {
		params.IfNoneMatch = ptrTo("*")
	}
	recordS3PutRequest(ctx, a.perfCounterSets...)
	// not retryable because Reader may be half consumed
	output, err := a.client.PutObject(ctx, params, optFns...)
	if err == nil && params.ContentLength != nil {
		recordS3AcceptedBytes(ctx, *params.ContentLength, a.perfCounterSets...)
	}
	if exclusiveWrite(ctx) {
		var response *http.ResponseError
		if errors.As(err, &response) && response.Response.StatusCode == 412 {
			err = moerr.NewFileAlreadyExistsNoCtx(*params.Key)
		}
	}
	return output, err
}

func (*AwsSDKv2) rangeBackend() string { return "aws" }

func (*AwsSDKv2) rangeRetryable() func(error, int) bool {
	check := awsRetryable()
	return func(err error, status int) bool {
		if status >= 400 && status < 500 && status != nethttp.StatusRequestTimeout && status != nethttp.StatusTooManyRequests {
			code, _ := objectStorageErrorCode(err)
			if !retryableObjectStorageErrorCode(code) {
				return false
			}
		}
		if errors.Is(err, errRangeOpenTimeout) {
			// The watchdog interrupted SDK decoding after the headers arrived.
			err = &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &nethttp.Response{StatusCode: status}},
				Err:      err,
			}
		}
		if check(err) {
			return true
		}
		// Some S3-compatible endpoints send a bare 429. Apply the SDK's
		// throttling allowance even without a modeled error code.
		return status == nethttp.StatusTooManyRequests &&
			check(&smithy.GenericAPIError{Code: "Throttling"})
	}
}

func (a *AwsSDKv2) openRangeAttempt(ctx context.Context, key string, start, end int64, expected *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error) {
	params := &s3.GetObjectInput{Bucket: &a.bucket, Key: &key, Range: ptrTo(rangeHeader(start, end))}
	if ifMatch, versionID := rangeAttemptCondition(expected); ifMatch != "" {
		params.IfMatch = &ifMatch
	} else if versionID != "" {
		params.VersionId = &versionID
	}
	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Get.Add(1)
	}, a.perfCounterSets...)
	output, err := a.client.GetObject(ctx, params, func(opts *s3.Options) {
		opts.Retryer = aws.NopRetryer{}
		if a.readClient != nil {
			opts.HTTPClient = a.readClient
		}
	})
	if err != nil {
		if expected != nil {
			err = mapAWSConditionalReadError(err)
		} else if capturedRangeStatus(ctx) == nethttp.StatusNotFound {
			err = moerr.NewFileNotFoundNoCtx(key)
		}
		return nil, rangeAttemptResponse{}, a.mapError(err, key)
	}
	raw, ok := awsmiddleware.GetRawResponse(output.ResultMetadata).(*smithyhttp.Response)
	if !ok || raw == nil || raw.Response == nil {
		// The range reader closes even error responses before returning room.
		return output.Body, rangeAttemptResponse{}, moerr.NewInternalErrorNoCtx("fileservice: S3 GET response metadata is unavailable")
	}
	// This bounded path closes the transport body directly. In particular it
	// must not drain after cancellation, unlike ordinary S3 readers.
	return output.Body, responseRange(raw.StatusCode, raw.Header, "x-amz-version-id", "x-amz-request-id"), nil
}

func (a *AwsSDKv2) getObject(ctx context.Context, min *int64, max *int64, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (io.ReadCloser, error) {
	ctx, task := gotrace.NewTask(ctx, "AwsSDKv2.getObject")
	defer task.End()
	if min == nil {
		min = ptrTo[int64](0)
	}
	if a.readClient != nil {
		optFns = append(slices.Clip(optFns), func(opts *s3.Options) {
			opts.HTTPClient = a.readClient
		})
	}
	retry := &bodyRetry{ctx: ctx}
	r, err := newRetryableReader(
		func(offset int64) (io.ReadCloser, error) {
			LogEvent(ctx, str_retryable_reader_new_reader_begin, offset)
			defer LogEvent(ctx, str_retryable_reader_new_reader_end)
			etag, err := retry.next()
			if err != nil {
				return nil, err
			}
			if etag != "" && params.VersionId == nil && params.IfMatch == nil {
				params.IfMatch = ptrTo(etag)
			}
			var rang string
			if max != nil {
				rang = fmt.Sprintf("bytes=%d-%d", offset, *max-1)
			} else {
				rang = fmt.Sprintf("bytes=%d-", offset)
			}
			params.Range = &rang
			reqCtx, cancel := context.WithCancel(ctx)
			output, err := DoWithRetryContext(
				ctx,
				"s3 get object",
				func() (*s3.GetObjectOutput, error) {
					LogEvent(ctx, str_awssdkv2_get_object_begin)
					defer LogEvent(ctx, str_awssdkv2_get_object_end)
					perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
						counter.FileService.S3.Get.Add(1)
					}, a.perfCounterSets...)
					return a.client.GetObject(reqCtx, params, withoutSDKRetries(optFns)...)
				},
				maxRetryAttemps,
				awsRetryable(),
			)
			if err != nil {
				cancel()
				if etag != "" {
					return nil, mapAWSConditionalReadError(err)
				}
				return nil, err
			}
			retry.read(aws.ToString(output.ETag))
			noteObjectSize(ctx, responseObjectSize(aws.ToString(output.ContentRange), aws.ToInt64(output.ContentLength), offset, max == nil))
			return &readCloser{
				r: output.Body,
				closeFunc: func() error {
					return drainAndClose(output.Body, output.Body, cancel)
				},
			}, nil
		},
		*min,
		IsRetryableError,
	)
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (a *AwsSDKv2) deleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	ctx, task := gotrace.NewTask(ctx, "AwsSDKv2.deleteObject")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 delete object",
		func() (*s3.DeleteObjectOutput, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Delete.Add(1)
			}, a.perfCounterSets...)
			return a.client.DeleteObject(ctx, params, withoutSDKRetries(optFns)...)
		},
		maxRetryAttemps,
		awsRetryable(),
	)
}

func (a *AwsSDKv2) deleteObjects(ctx context.Context, params *s3.DeleteObjectsInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error) {
	ctx, task := gotrace.NewTask(ctx, "AwsSDKv2.deleteObjects")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 delete objects",
		func() (*s3.DeleteObjectsOutput, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.DeleteMulti.Add(1)
			}, a.perfCounterSets...)
			return a.client.DeleteObjects(ctx, params, withoutSDKRetries(optFns)...)
		},
		maxRetryAttemps,
		awsRetryable(),
	)
}

func isS3APIErrorCode(err error, code string) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == code
}

func (a *AwsSDKv2) mapError(err error, path string) error {
	if err == nil {
		return nil
	}
	var httpError *http.ResponseError
	if errors.As(err, &httpError) {
		if httpError.Response.StatusCode == 404 {
			return moerr.NewFileNotFoundNoCtx(path)
		}
	}
	return err
}

// explicitAWSConfig never consults process environment or shared configuration.
// S3 and STS share this mode so role refresh cannot rediscover another principal.
func explicitAWSConfig(o ObjectStorageArguments, provider aws.CredentialsProvider, client *nethttp.Client) aws.Config {
	region := o.Region
	if region == "" {
		// SQL dynamic providers must not discover credentials from the server
		// environment, but the region is non-secret configuration. Preserve the
		// AWS SDK's environment-region fallback for existing S3-compatible URLs.
		region = os.Getenv("AWS_REGION")
		if region == "" {
			region = os.Getenv("AWS_DEFAULT_REGION")
		}
	}
	return aws.Config{
		Region: region, Credentials: provider, HTTPClient: client,
		Logger: logutil.GetS3Logger(), Retryer: func() aws.Retryer { return newAWSRetryer() },
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
}

func (o ObjectStorageArguments) credentialsProviderForAwsSDKv2(ctx context.Context) (aws.CredentialsProvider, error) {
	var upstream aws.CredentialsProvider
	if o.KeyID != "" && o.KeySecret != "" {
		upstream = credentials.NewStaticCredentialsProvider(o.KeyID, o.KeySecret, o.SessionToken)
	} else if !o.shouldLoadDefaultCredentials() {
		return nil, moerr.NewInvalidInputNoCtx("no valid credentials")
	}
	if o.RoleARN != "" {
		var cfg aws.Config
		var err error
		if o.callerCredentialsOnly {
			cfg = explicitAWSConfig(o, upstream, newHTTPClient(o))
		} else {
			var opts []func(*config.LoadOptions) error
			if upstream != nil {
				opts = append(opts, config.WithCredentialsProvider(upstream))
			}
			if o.SharedConfigProfile != "" {
				opts = append(opts, config.WithSharedConfigProfile(o.SharedConfigProfile))
			}
			cfg, err = config.LoadDefaultConfig(ctx, opts...)
			if err != nil {
				return nil, err
			}
		}
		if o.Region != "" {
			cfg.Region = o.Region
		} else {
			cfg.Region = "ap-northeast-1"
		}
		roleProvider := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(cfg), o.RoleARN, func(opts *stscreds.AssumeRoleOptions) {
			if o.ExternalID != "" {
				opts.ExternalID = &o.ExternalID
			}
			if o.RoleSessionName != "" {
				opts.RoleSessionName = o.RoleSessionName
			}
		})
		var provider aws.CredentialsProvider = roleProvider
		if o.callerCredentialsOnly {
			// CredentialsCache suppresses request cancellation for shared users.
			// A SQL dynamic service belongs to one operation: keep that lifetime
			// and bound each initial/refresh request, without a background worker.
			provider = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
				refreshCtx, cancel := context.WithTimeout(ctx, time.Minute)
				defer cancel()
				return roleProvider.Retrieve(refreshCtx)
			})
		}
		upstream = aws.NewCredentialsCache(provider)
		if _, err = upstream.Retrieve(ctx); err != nil {
			return nil, err
		}
		return upstream, nil
	}
	if upstream != nil {
		upstream = aws.NewCredentialsCache(upstream)
	}
	return upstream, nil
}

// awsRetryables are the checks of the SDK's standard retryer.
var awsRetryables = retry.IsErrorRetryables(retry.DefaultRetryables)

// awsRetryable returns the retry check of one call: an error IsRetryableError retries is
// retried; another error the SDK's standard retryer retries is retried as often as that
// retryer retries it.
func awsRetryable() func(error) bool {
	sdkRetries := retry.DefaultMaxAttempts - 1
	return func(err error) bool {
		if IsRetryableError(err) {
			return true
		}
		if sdkRetries > 0 && awsRetryables.IsErrorRetryable(err) == aws.TrueTernary {
			sdkRetries--
			return true
		}
		return false
	}
}

// withoutSDKRetries returns optFns and an option that makes the operation one attempt.
func withoutSDKRetries(optFns []func(*s3.Options)) []func(*s3.Options) {
	return append(slices.Clip(optFns), func(opts *s3.Options) {
		opts.Retryer = aws.NopRetryer{}
	})
}

type awsRetryer struct {
	upstream aws.Retryer
}

func newAWSRetryer() aws.Retryer {
	retryer := aws.Retryer(retry.NewStandard(
		func(opts *retry.StandardOptions) {
			opts.RateLimiter = ratelimit.NewTokenRateLimit(math.MaxInt)
			opts.RetryCost = 1
			opts.RetryTimeoutCost = 1
		},
	))
	return &awsRetryer{
		upstream: retryer,
	}
}

var _ aws.Retryer = new(awsRetryer)

func (a *awsRetryer) GetInitialToken() (releaseToken func(error) error) {
	return a.upstream.GetInitialToken()
}

func (a *awsRetryer) GetRetryToken(ctx context.Context, opErr error) (releaseToken func(error) error, err error) {
	return a.upstream.GetRetryToken(ctx, opErr)
}

func (a *awsRetryer) IsErrorRetryable(err error) (ret bool) {
	defer func() {
		if ret {
			logutil.Info("file service retry",
				zap.Error(err),
			)
		}
	}()
	return a.upstream.IsErrorRetryable(err)
}

func (a *awsRetryer) MaxAttempts() int {
	return a.upstream.MaxAttempts()
}

func (a *awsRetryer) RetryDelay(attempt int, opErr error) (time.Duration, error) {
	return a.upstream.RetryDelay(attempt, opErr)
}
