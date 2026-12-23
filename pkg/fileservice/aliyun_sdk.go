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
	"net/http"
	gotrace "runtime/trace"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aliyun/alibaba-cloud-sdk-go/sdk/requests"
	"github.com/aliyun/alibaba-cloud-sdk-go/services/sts"
	"github.com/aliyun/aliyun-oss-go-sdk/oss"
	"github.com/aliyun/credentials-go/credentials"
	awscredentials "github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"go.uber.org/zap"
)

type AliyunSDK struct {
	name                 string
	endpoint             string
	bucket               *oss.Bucket
	copyCredentialDomain objectStorageCopyCredentialDomain
	perfCounterSets      []*perfcounter.CounterSet
	listMaxKeys          int
	// credentialsProvider is the credentials provider of the client, nil when none.
	credentialsProvider oss.CredentialsProvider
}

var _ objectStorageCopier = new(AliyunSDK)
var _ objectStorageIdentityReader = new(AliyunSDK)

func (a *AliyunSDK) CopyObject(
	ctx context.Context,
	src ObjectStorage,
	srcKey string,
	dstKey string,
) (bool, error) {
	s, ok := src.(*AliyunSDK)
	if !ok || !strings.EqualFold(a.endpoint, s.endpoint) ||
		!a.copyCredentialDomain.matches(s.copyCredentialDomain) {
		return false, nil
	}
	_, err := a.bucket.CopyObjectFrom(
		s.bucket.BucketName,
		srcKey,
		dstKey,
		oss.WithContext(ctx),
	)
	return true, err
}

var (
	aliyunCredentialExpireDuration = time.Minute * 30
)

func NewAliyunSDK(
	ctx context.Context,
	args ObjectStorageArguments,
	perfCounterSets []*perfcounter.CounterSet,
) (_ *AliyunSDK, err error) {
	defer catch(&err)

	if err := args.validate(); err != nil {
		return nil, err
	}

	credentialsProvider, err := args.credentialProviderForAliyunSDK(ctx)
	if err != nil {
		return nil, err
	}
	client, err := newAliyunClient(args, credentialsProvider)
	if err != nil {
		return nil, err
	}

	logutil.Info("new object storage",
		zap.Any("sdk", "aliyun"),
		zap.Any("arguments", args),
	)

	if !args.NoBucketValidation {
		// validate bucket
		_, err := client.GetBucketInfo(args.Bucket)
		if err != nil {
			return nil, err
		}
	}

	bucket, err := client.Bucket(args.Bucket)
	if err != nil {
		return nil, err
	}

	return &AliyunSDK{
		name:     args.Name,
		endpoint: args.Endpoint,
		bucket:   bucket,
		copyCredentialDomain: newObjectStorageCopyCredentialDomain(
			args.KeyID, args.KeySecret, args.SecurityToken, args.RoleARN, args.ExternalID,
		),
		perfCounterSets:     perfCounterSets,
		credentialsProvider: credentialsProvider,
	}, nil
}

// newAliyunClient returns the client of args with credentialsProvider, when not nil.
func newAliyunClient(args ObjectStorageArguments, credentialsProvider oss.CredentialsProvider) (*oss.Client, error) {
	opts := []oss.ClientOption{
		oss.HTTPClient(newHTTPClient(args)),
		oss.Timeout(
			int64(connectTimeout/time.Second),
			int64(readWriteTimeout/time.Second),
		),
		oss.MaxConns(args.connsPerHost(), args.connsPerHost(), args.connsPerHost()),
	}
	if args.Region != "" {
		opts = append(opts, oss.Region(args.Region))
	}
	if args.SecurityToken != "" {
		opts = append(opts, oss.SecurityToken(args.SecurityToken))
	}
	if credentialsProvider != nil {
		opts = append(opts, oss.SetCredentialsProvider(credentialsProvider))
	}
	return oss.New(args.Endpoint, "", "", opts...)
}

var _ objectStorageWithStreams = new(AliyunSDK)

func (a *AliyunSDK) streamStorage(args ObjectStorageArguments) (_ ObjectStorage, err error) {
	defer catch(&err)
	args.Endpoint = a.endpoint
	client, err := newAliyunClient(args, a.credentialsProvider)
	if err != nil {
		return nil, err
	}
	bucket, err := client.Bucket(a.bucket.BucketName)
	if err != nil {
		return nil, err
	}
	return &AliyunSDK{
		name:                 a.name,
		endpoint:             a.endpoint,
		bucket:               bucket,
		copyCredentialDomain: a.copyCredentialDomain,
		perfCounterSets:      a.perfCounterSets,
		listMaxKeys:          a.listMaxKeys,
		credentialsProvider:  a.credentialsProvider,
	}, nil
}

var _ ObjectStorage = new(AliyunSDK)

func (a *AliyunSDK) List(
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

			for _, obj := range result.Objects {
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
			cont = result.NextContinuationToken
		}

	}
}

func (a *AliyunSDK) Stat(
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

	if str := info.Get(oss.HTTPHeaderContentLength); str != "" {
		size, err = strconv.ParseInt(str, 10, 64)
		if err != nil {
			return
		}
	}

	return
}

func (a *AliyunSDK) StatObjectIdentity(ctx context.Context, key string) (ObjectIdentity, error) {
	info, err := a.statObject(ctx, key)
	if err != nil {
		if a.is404(err) {
			return ObjectIdentity{}, moerr.NewFileNotFoundNoCtx(key)
		}
		return ObjectIdentity{}, err
	}
	size, err := strconv.ParseInt(info.Get(oss.HTTPHeaderContentLength), 10, 64)
	if err != nil {
		return ObjectIdentity{}, err
	}
	identity := ObjectIdentity{
		VersionID: oss.GetVersionId(info),
		ETag:      info.Get(oss.HTTPHeaderEtag),
		Size:      size,
	}
	if modified := info.Get(oss.HTTPHeaderLastModified); modified != "" {
		identity.LastModified, err = http.ParseTime(modified)
		if err != nil {
			return ObjectIdentity{}, err
		}
	}
	return identity, identity.Validate()
}

func (a *AliyunSDK) ReadObjectWithIdentity(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
	expected ObjectIdentity,
) (io.ReadCloser, error) {
	if err := expected.Validate(); err != nil {
		return nil, err
	}
	var options []oss.Option
	if expected.VersionID != "" {
		options = append(options, oss.VersionId(expected.VersionID))
	} else {
		options = append(options, oss.IfMatch(expected.ETag))
	}
	r, err := a.getObject(ctx, key, min, max, options...)
	if err != nil {
		return nil, mapAliyunConditionalReadError(err)
	}
	r = mapReadCloserErrors(r, mapAliyunConditionalReadError)
	if max == nil {
		return r, nil
	}
	return &readCloser{r: io.LimitReader(r, *max-*min), closeFunc: r.Close}, nil
}

func mapAliyunConditionalReadError(err error) error {
	var serviceError oss.ServiceError
	if errors.As(err, &serviceError) &&
		(serviceError.StatusCode == http.StatusNotFound ||
			serviceError.StatusCode == http.StatusPreconditionFailed) {
		return errors.Join(ErrObjectChanged, moerr.NewInternalErrorNoCtx("conditional OSS read failed"))
	}
	return err
}

func (a *AliyunSDK) Exists(
	ctx context.Context,
	key string,
) (
	bool,
	error,
) {

	return objectExists(ctx, key, a.statObject, a.is404)
}

func (a *AliyunSDK) Write(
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
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
		return err
	}

	return
}

var _ multipartStorage = new(AliyunSDK)

func (a *AliyunSDK) multipart(key, uploadID string) oss.InitiateMultipartUploadResult {
	return oss.InitiateMultipartUploadResult{Bucket: a.bucket.BucketName, Key: key, UploadID: uploadID}
}

func (a *AliyunSDK) createMultipart(ctx context.Context, key string, expire *time.Time) (string, error) {
	opts := []oss.Option{oss.WithContext(ctx)}
	if expire != nil {
		opts = append(opts, oss.Expires(*expire))
	}
	result, err := DoWithRetryContext(ctx, "create multipart upload", func() (oss.InitiateMultipartUploadResult, error) {
		return a.bucket.InitiateMultipartUpload(key, opts...)
	}, maxRetryAttemps, IsRetryableError)
	return result.UploadID, err
}

func (a *AliyunSDK) uploadPart(ctx context.Context, key, uploadID string, num int32, body io.ReaderAt, size int64) (string, error) {
	part, err := DoWithRetryContext(ctx, "upload part", func() (oss.UploadPart, error) {
		recordS3PutRequest(ctx, a.perfCounterSets...)
		return a.bucket.UploadPart(a.multipart(key, uploadID), io.NewSectionReader(body, 0, size), size, int(num), oss.WithContext(ctx))
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
		return "", err
	}
	recordS3AcceptedBytes(ctx, size, a.perfCounterSets...)
	return part.ETag, nil
}

func (a *AliyunSDK) completeMultipart(ctx context.Context, key, uploadID string, parts []multipartPart) error {
	completed := make([]oss.UploadPart, len(parts))
	for i, p := range parts {
		completed[i] = oss.UploadPart{PartNumber: int(p.num), ETag: p.etag}
	}
	_, err := DoWithRetryContext(ctx, "complete multipart upload", func() (oss.CompleteMultipartUploadResult, error) {
		return a.bucket.CompleteMultipartUpload(a.multipart(key, uploadID), completed, oss.WithContext(ctx))
	}, maxRetryAttemps, IsRetryableError)
	return err
}

func (a *AliyunSDK) abortMultipart(ctx context.Context, key, uploadID string) error {
	_, err := DoWithRetryContext(ctx, "abort multipart upload", func() (bool, error) {
		return true, a.bucket.AbortMultipartUpload(a.multipart(key, uploadID), oss.WithContext(ctx))
	}, maxRetryAttemps, IsRetryableError)
	return err
}

func (a *AliyunSDK) Read(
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

func (a *AliyunSDK) Delete(
	ctx context.Context,
	keys ...string,
) (
	err error,
) {

	return deleteObjectKeys(ctx, keys, 1000, a.deleteSingle, a.deleteObjects)
}

func (a *AliyunSDK) deleteSingle(ctx context.Context, key string) error {
	ctx, span := trace.Start(ctx, "AliyunSDK.deleteSingle")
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

func (a *AliyunSDK) listObjects(ctx context.Context, prefix string, cont string) (oss.ListObjectsResultV2, error) {
	ctx, task := gotrace.NewTask(ctx, "AliyunSDK.listObjects")
	defer task.End()
	opts := []oss.Option{
		oss.WithContext(ctx),
		oss.Delimiter("/"),
	}
	if prefix != "" {
		opts = append(opts, oss.Prefix(prefix))
	}
	if cont != "" {
		opts = append(opts, oss.ContinuationToken(cont))
	}
	if a.listMaxKeys > 0 {
		opts = append(opts, oss.MaxKeys(a.listMaxKeys))
	}
	return DoWithRetryContext(
		ctx,
		"s3 list objects",
		func() (oss.ListObjectsResultV2, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.List.Add(1)
			}, a.perfCounterSets...)
			return a.bucket.ListObjectsV2(opts...)
		},
		maxRetryAttemps,
		IsRetryableError,
	)
}

func (a *AliyunSDK) statObject(ctx context.Context, key string) (http.Header, error) {
	ctx, task := gotrace.NewTask(ctx, "AliyunSDK.statObject")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 head object",
		func() (http.Header, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Head.Add(1)
			}, a.perfCounterSets...)
			return a.bucket.GetObjectMeta(
				key,
				oss.WithContext(ctx),
			)
		},
		maxRetryAttemps,
		IsRetryableError,
	)
}

func (a *AliyunSDK) putObject(
	ctx context.Context,
	key string,
	r io.Reader,
	sizeHint *int64,
	expire *time.Time,
) (err error) {
	defer catch(&err)
	ctx, task := gotrace.NewTask(ctx, "AliyunSDK.putObject")
	defer task.End()

	// not retryable because Reader may be half consumed

	opts := []oss.Option{
		oss.WithContext(ctx),
	}

	if expire != nil {
		opts = append(opts, oss.Expires(*expire))
	}

	var n atomic.Int64
	r = &countingReader{R: r, C: &n}
	if sizeHint != nil {
		opts = append(opts, oss.ContentLength(*sizeHint))
		defer func() {
			if err == nil && n.Load() != *sizeHint {
				err = moerr.NewSizeNotMatchNoCtx(key)
			}
		}()
	}

	recordS3PutRequest(ctx, a.perfCounterSets...)

	err = a.bucket.PutObject(
		key,
		r,
		opts...,
	)
	if err == nil {
		recordS3AcceptedBytes(ctx, n.Load(), a.perfCounterSets...)
	}
	return err
}

func (*AliyunSDK) rangeBackend() string { return "oss" }

func (*AliyunSDK) rangeRetryable() func(error, int) bool {
	return func(err error, status int) bool {
		if status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests {
			return false
		}
		return status == http.StatusTooManyRequests || status >= http.StatusInternalServerError || IsRetryableError(err)
	}
}

func (a *AliyunSDK) openRangeAttempt(ctx context.Context, key string, start, end int64, expected *ObjectIdentity) (_ io.ReadCloser, _ rangeAttemptResponse, err error) {
	defer catch(&err)
	if err := oss.CheckObjectName(key); err != nil {
		return nil, rangeAttemptResponse{}, err
	}
	headers := map[string]string{oss.HTTPHeaderRange: rangeHeader(start, end), oss.HTTPHeaderOssRangeBehavior: "standard"}
	var params map[string]interface{}
	if ifMatch, versionID := rangeAttemptCondition(expected); ifMatch != "" {
		headers[oss.HTTPHeaderIfMatch] = ifMatch
	} else if versionID != "" {
		params = map[string]interface{}{"versionId": versionID}
	}
	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Get.Add(1)
	}, a.perfCounterSets...)
	// The lower-level OSS call still signs the request. The transport
	// supplies the status if OSS cannot read the provider's error body.
	resp, err := a.bucket.Client.Conn.DoWithContext(withHTTPTrace(ctx), http.MethodGet, a.bucket.BucketName, key, params, headers, nil, 0, nil)
	var body io.ReadCloser
	var response rangeAttemptResponse
	if open, ok := ctx.Value(rangeOpenKey{}).(*rangeOpen); ok {
		response.status = open.status
	}
	if resp != nil {
		body = resp.Body
		response = responseRange(resp.StatusCode, resp.Headers, "x-oss-version-id", "x-oss-request-id")
	}
	if err != nil {
		if expected != nil {
			err = mapAliyunConditionalReadError(err)
			if conditionalRangeConflict(response.status) && !errors.Is(err, ErrObjectChanged) {
				err = errors.Join(ErrObjectChanged, err)
			}
		} else if a.is404(err) {
			err = moerr.NewFileNotFoundNoCtx(key)
		}
	}
	return body, response, err
}

func (a *AliyunSDK) getObject(
	ctx context.Context,
	key string,
	min *int64,
	max *int64,
	extraOptions ...oss.Option,
) (io.ReadCloser, error) {
	ctx, task := gotrace.NewTask(ctx, "AliyunSDK.getObject")
	defer task.End()
	if min == nil {
		min = ptrTo[int64](0)
	}
	retry := &bodyRetry{ctx: ctx}
	r, err := newRetryableReader(
		func(offset int64) (io.ReadCloser, error) {
			etag, err := retry.next()
			if err != nil {
				return nil, err
			}
			var header http.Header
			reqCtx, cancel := context.WithCancel(ctx)
			opts := []oss.Option{
				oss.WithContext(reqCtx),
				oss.GetResponseHeader(&header),
			}
			opts = append(opts, extraOptions...)
			if etag != "" {
				opts = append(opts, oss.IfMatch(etag))
			}
			var rang string
			if max != nil {
				rang = fmt.Sprintf("%d-%d", offset, *max-1)
			} else {
				rang = fmt.Sprintf("%d-", offset)
			}
			opts = append(opts, oss.NormalizedRange(rang))
			opts = append(opts, oss.RangeBehavior("standard"))
			r, err := DoWithRetryContext(
				ctx,
				"s3 get object",
				func() (io.ReadCloser, error) {
					perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
						counter.FileService.S3.Get.Add(1)
					}, a.perfCounterSets...)
					return a.bucket.GetObject(
						key,
						opts...,
					)
				},
				maxRetryAttemps,
				IsRetryableError,
			)
			if err != nil {
				cancel()
				if etag != "" {
					return nil, mapAliyunConditionalReadError(err)
				}
				return nil, err
			}
			retry.read(header.Get("ETag"))
			noteObjectSize(ctx, responseObjectSize(header.Get("Content-Range"), headerContentLength(header), offset, max == nil))
			return &readCloser{
				r: r,
				closeFunc: func() error {
					return drainAndClose(r, r, cancel)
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

func (a *AliyunSDK) deleteObject(ctx context.Context, key string) (bool, error) {
	ctx, task := gotrace.NewTask(ctx, "AliyunSDK.deleteObject")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 delete object",
		func() (bool, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.Delete.Add(1)
			}, a.perfCounterSets...)
			if err := a.bucket.DeleteObject(
				key,
				oss.WithContext(ctx),
			); err != nil {
				return false, err
			}
			return true, nil
		},
		maxRetryAttemps,
		IsRetryableError,
	)
}

func (a *AliyunSDK) deleteObjects(ctx context.Context, keys ...string) (bool, error) {
	ctx, task := gotrace.NewTask(ctx, "AliyunSDK.deleteObjects")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 delete objects",
		func() (bool, error) {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.S3.DeleteMulti.Add(1)
			}, a.perfCounterSets...)
			_, err := a.bucket.DeleteObjects(
				keys,
				oss.WithContext(ctx),
			)
			if err != nil {
				return false, err
			}
			return true, nil
		},
		maxRetryAttemps,
		IsRetryableError,
	)
}

func (a *AliyunSDK) is404(err error) bool {
	if err == nil {
		return false
	}
	var ossErr oss.ServiceError
	if errors.As(err, &ossErr) {
		if ossErr.Code == "NoSuchKey" {
			return true
		}
	}
	return false
}

func (o ObjectStorageArguments) credentialProviderForAliyunSDK(
	ctx context.Context,
) (ret oss.CredentialsProvider, err error) {

	defer func() {
		if err != nil {
			return
		}
		// chain assume role provider
		if o.RoleARN != "" {
			logutil.Info("with role arn")
			upstream := ret
			ret = &aliyunAssumeRoleCredentialsProvider{
				args:     o,
				upstream: upstream,
			}
		}
	}()

	config := new(credentials.Config)

	// access key
	if o.KeyID != "" && o.KeySecret != "" {

		if o.SecurityToken != "" {
			// sts
			config.SetType("sts")
			config.SetAccessKeyId(o.KeyID)
			config.SetAccessKeySecret(o.KeySecret)
			config.SetSecurityToken(o.SecurityToken)

		} else {
			// static
			config.SetType("access_key")
			config.SetAccessKeyId(o.KeyID)
			config.SetAccessKeySecret(o.KeySecret)
		}

	} else if o.RAMRole != "" {
		// ecs ram role
		config.SetType("ecs_ram_role")
		config.SetRoleName(o.RAMRole)

	} else if o.BearerToken != "" {
		// bearer token
		config.SetType("bearer")
		config.SetBearerToken(o.BearerToken)
	}

	if config.Type == nil {

		if !o.shouldLoadDefaultCredentials() {
			return nil, moerr.NewInvalidInputNoCtx(
				"no valid credentials",
			)
		}

		// check aws env
		awsCredentials := awscredentials.NewEnvCredentials()
		_, err = awsCredentials.Get()
		if err == nil {
			logutil.Info("using aws env credentials")
			return aliyunCredentialsProviderFunc(func() (string, string, string) {
				v, err := awsCredentials.Get()
				if err != nil {
					throw(err)
				}
				return v.AccessKeyID, v.SecretAccessKey, v.SessionToken
			}), nil
		}

		// default chain
		logutil.Info("using default credential chain")
		provider, err := credentials.NewCredential(nil)
		if err != nil {
			return nil, err
		}
		ret := toOSSCredentialProvider(provider)
		return ret, nil
	}

	// from config
	logutil.Info("credential from config",
		zap.Any("type", *config.Type),
	)
	provider, err := credentials.NewCredential(config)
	if err != nil {
		return nil, err
	}
	return toOSSCredentialProvider(provider), nil

}

type aliyunCredentialsProviderFunc func() (string, string, string)

var _ oss.CredentialsProvider = aliyunCredentialsProviderFunc(nil)

func (a aliyunCredentialsProviderFunc) GetCredentials() oss.Credentials {
	id, secret, token := a()
	return &aliyunCredential{
		KeyID:         id,
		KeySecret:     secret,
		SecurityToken: token,
	}
}

type aliyunCredential struct {
	KeyID         string
	KeySecret     string
	SecurityToken string
}

var _ oss.Credentials = aliyunCredential{}

func (a aliyunCredential) GetAccessKeyID() string {
	return a.KeyID
}

func (a aliyunCredential) GetAccessKeySecret() string {
	return a.KeySecret
}

func (a aliyunCredential) GetSecurityToken() string {
	return a.SecurityToken
}

func toOSSCredentialProvider(
	provider credentials.Credential,
) oss.CredentialsProvider {
	return &ossCredentialProvider{
		upstream: provider,
	}
}

type ossCredentialProvider struct {
	upstream credentials.Credential
}

var _ oss.CredentialsProvider = new(ossCredentialProvider)

func (o *ossCredentialProvider) GetCredentials() oss.Credentials {
	creds, err := o.upstream.GetCredential()
	if err != nil {
		throw(err)
	}
	return toOSSCredential(creds)
}

func toOSSCredential(creds *credentials.CredentialModel) oss.Credentials {
	return &ossCredential{
		upstream: creds,
	}
}

type ossCredential struct {
	upstream *credentials.CredentialModel
}

var _ oss.Credentials = new(ossCredential)

func (o *ossCredential) GetAccessKeyID() string {
	if p := o.upstream.AccessKeyId; p != nil {
		return *p
	}
	return ""
}

func (o *ossCredential) GetAccessKeySecret() string {
	if p := o.upstream.AccessKeySecret; p != nil {
		return *p
	}
	return ""
}

func (o *ossCredential) GetSecurityToken() string {
	if p := o.upstream.SecurityToken; p != nil {
		return *p
	}
	return ""
}

type aliyunAssumeRoleCredentialsProvider struct {
	args       ObjectStorageArguments
	upstream   oss.CredentialsProvider
	credential aliyunCredential
	validUntil time.Time
}

var _ oss.CredentialsProvider = new(aliyunAssumeRoleCredentialsProvider)

func (a *aliyunAssumeRoleCredentialsProvider) GetCredentials() oss.Credentials {
	if err := a.refresh(); err != nil {
		throw(err)
	}
	return a.credential
}

func (a *aliyunAssumeRoleCredentialsProvider) refresh() error {
	if time.Until(a.validUntil) > time.Minute*5 {
		return nil
	}

	credential := a.upstream.GetCredentials()
	var client *sts.Client
	var err error
	if securityToken := credential.GetSecurityToken(); securityToken != "" {
		client, err = sts.NewClientWithStsToken(
			a.args.Region,
			credential.GetAccessKeyID(),
			credential.GetAccessKeySecret(),
			securityToken,
		)
	} else {
		client, err = sts.NewClientWithAccessKey(
			a.args.Region,
			credential.GetAccessKeyID(),
			credential.GetAccessKeySecret(),
		)
	}
	if err != nil {
		return err
	}

	req := sts.CreateAssumeRoleRequest()
	req.Scheme = "https"
	req.RoleSessionName = a.args.RoleSessionName
	req.DurationSeconds = requests.NewInteger(int(aliyunCredentialExpireDuration / time.Second))
	req.ExternalId = a.args.ExternalID
	req.RoleArn = a.args.RoleARN

	resp, err := client.AssumeRole(req)
	if err != nil {
		return err
	}

	expire, err := time.Parse(time.RFC3339, resp.Credentials.Expiration)
	if err != nil {
		logutil.Warn("bad expire time from response",
			zap.Any("time", resp.Credentials.Expiration),
		)
		a.validUntil = time.Now().Add(aliyunCredentialExpireDuration)
	} else {
		a.validUntil = expire
	}
	a.credential.KeyID = resp.Credentials.AccessKeyId
	a.credential.KeySecret = resp.Credentials.AccessKeySecret
	a.credential.SecurityToken = resp.Credentials.SecurityToken

	return nil
}
