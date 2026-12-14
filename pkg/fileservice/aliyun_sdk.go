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
	"crypto/rand"
	"errors"
	"fmt"
	"hash/crc64"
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
}

var _ objectStorageCopier = new(AliyunSDK)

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

	if err := args.validate(ctx); err != nil {
		return nil, err
	}

	opts := []oss.ClientOption{
		oss.HTTPClient(newHTTPClient(args)),
		oss.Timeout(
			int64(connectTimeout/time.Second),
			int64(readWriteTimeout/time.Second),
		),
		oss.MaxConns(
			maxIdleConns,
			maxIdleConnsPerHost,
			maxConnsPerHost,
		),
	}
	if args.Region != "" {
		opts = append(opts, oss.Region(args.Region))
	}
	if args.SecurityToken != "" {
		opts = append(opts, oss.SecurityToken(args.SecurityToken))
	}
	credentialsProvider, err := args.credentialProviderForAliyunSDK(ctx)
	if err != nil {
		return nil, err
	}
	if credentialsProvider != nil {
		opts = append(opts, oss.SetCredentialsProvider(credentialsProvider))
	}

	client, err := oss.New(
		args.Endpoint,
		"", "",
		opts...,
	)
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
		perfCounterSets: perfCounterSets,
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
		IsRetryableError,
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

type aliyunFreshKey struct{}

// S3FS installs the storage key only for the call that claimed the owner's
// fresh file name. Upstream Write calls retain their original context.
func isFreshAliyunKey(ctx context.Context, key string) bool {
	name, ok := ctx.Value(aliyunFreshKey{}).(string)
	return ok && name == key
}

func (a *AliyunSDK) Exists(
	ctx context.Context,
	key string,
) (
	bool,
	error,
) {

	if err := ctx.Err(); err != nil {
		return false, err
	}

	fresh := isFreshAliyunKey(ctx, key)
	retry := IsRetryableError
	if fresh {
		// Let the bounded probe below handle EOF for a fresh output.
		retry = isRetryableAliyunNonEOF
	}
	_, err := a.statObject(ctx, key, retry)
	if fresh && errors.Is(err, io.EOF) && ctx.Err() == nil {
		// No PUT has started. Only a definitive existence result supersedes
		// the original EOF; a failed probe must not change the caller's policy.
		_, reason, probeErr := a.probeObjectMeta(ctx, key, false)
		if probeErr == nil || a.is404(probeErr) {
			err = probeErr
		} else {
			logutil.Warn("Aliyun Exists recheck failed", zap.String("key", key), zap.String("reason", reason),
				storageErrorField("error", err), storageErrorField("probe-error", probeErr))
		}
	}
	if err != nil {
		if a.is404(err) {
			return false, nil
		}
		return false, err
	}

	return true, nil
}

func (a *AliyunSDK) Write(
	ctx context.Context,
	key string,
	r io.Reader,
	sizeHint *int64,
	expire *time.Time,
) error {
	var err error
	if sizeHint != nil && *sizeHint < smallObjectThreshold {
		var data []byte
		data, err = io.ReadAll(r)
		if err != nil {
			wrapSizeMismatchErr(&err)
			return err
		}
		attempt := 0
		_, err = DoWithRetryContext(ctx, "write", func() (int, error) {
			attempt++
			return 0, a.putObject(ctx, key, bytes.NewReader(data), sizeHint, expire, attempt)
		}, maxRetryAttemps, isRetryableAliyunNonEOF)
	} else {
		err = a.putObject(ctx, key, r, sizeHint, expire, 1)
	}
	// Preserve the original ambiguous PUT error for the S3FS EOF guard.
	if !errors.Is(err, io.EOF) {
		wrapSizeMismatchErr(&err)
	}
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

	if max == nil {
		// read to end
		r, err := a.getObject(
			ctx,
			key,
			min,
			nil,
		)
		if err != nil {
			return nil, err
		}
		return r, nil
	}

	r, err = a.getObject(
		ctx,
		key,
		min,
		max,
	)
	if err != nil {
		return nil, err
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

	if err := ctx.Err(); err != nil {
		return err
	}

	if len(keys) == 0 {
		return nil
	}
	if len(keys) == 1 {
		return a.deleteSingle(ctx, keys[0])
	}

	for i := 0; i < len(keys); i += 1000 {
		end := i + 1000
		if end > len(keys) {
			end = len(keys)
		}
		if _, err := a.deleteObjects(ctx, keys[i:end]...); err != nil {
			return err
		}
	}

	return nil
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

// A wrapped EOF can also match a retryable network error. Preserve it so the
// caller can perform its bounded check and retain the original write outcome.
func isRetryableAliyunNonEOF(err error) bool {
	return !errors.Is(err, io.EOF) && IsRetryableError(err)
}

func (a *AliyunSDK) statObject(ctx context.Context, key string, retry func(error) bool) (http.Header, error) {
	ctx, task := gotrace.NewTask(ctx, "AliyunSDK.statObject")
	defer task.End()
	return DoWithRetryContext(
		ctx,
		"s3 head object",
		func() (http.Header, error) {
			return a.getObjectMeta(ctx, key, false)
		},
		maxRetryAttemps,
		retry,
	)
}

const (
	aliyunWriteID         = "mo-write-id"
	aliyunEOFProbeTimeout = 2 * time.Second
	aliyunPutConfirmed    = "confirmed"
)

// Keep credential-provider throws from a supplemental HEAD inside the probe.
// The original EOF still determines whether the caller may retry the write.
func (a *AliyunSDK) probeObjectMeta(ctx context.Context, key string, detailed bool) (h http.Header, reason string, err error) {
	// A credential callback can leave through throw before getObjectMeta returns.
	reason = "head-signing-failed"
	defer catch(&err)
	// Bound only the supplemental HEAD. Local CRC verification remains
	// subject to the caller's deadline and cancellation.
	ctx, cancel := context.WithTimeoutCause(ctx, aliyunEOFProbeTimeout, context.DeadlineExceeded)
	defer cancel()
	h, err = a.getObjectMeta(ctx, key, detailed)
	if err == nil {
		return h, "", nil
	}
	var serviceErr oss.ServiceError
	if errors.As(err, &serviceErr) && serviceErr.StatusCode == http.StatusNotFound {
		return h, "head-not-found", err
	}
	return h, "head-failed", err
}

func (a *AliyunSDK) getObjectMeta(ctx context.Context, key string, detailed bool) (http.Header, error) {
	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Head.Add(1)
	}, a.perfCounterSets...)
	if detailed {
		// Basic GetObjectMeta does not return user metadata.
		return a.bucket.GetObjectDetailedMeta(key, oss.WithContext(ctx))
	}
	return a.bucket.GetObjectMeta(key, oss.WithContext(ctx))
}

var aliyunCRCTable = crc64.MakeTable(crc64.ECMA)

// The object writer owns these immutable entries until the synchronous Write
// returns. The upload still goes through the original reader and cache path.
type aliyunReplayablePut struct {
	io.Reader
	entries []IOEntry
}

type aliyunPutBody struct {
	src      io.Reader
	buffered *bytes.Reader // independent cursor on the buffered PUT
	// The HTTP transport may still be reading when PutObject returns an error.
	read   atomic.Int64
	failed atomic.Bool
}

func (b *aliyunPutBody) Read(p []byte) (int, error) {
	n, err := b.src.Read(p)
	if err != nil && err != io.EOF {
		b.failed.Store(true)
	}
	b.read.Add(int64(n))
	return n, err
}

func (b *aliyunPutBody) confirmationFailure(ctx context.Context, size int64) string {
	switch {
	case ctx.Err() != nil:
		return "context-done"
	case b.read.Load() != size:
		return "body-incomplete"
	case b.failed.Load():
		return "body-read-error"
	default:
		return ""
	}
}

func (a *AliyunSDK) confirmPut(ctx context.Context, key, id string, size int64, body *aliyunPutBody) (reason string, probeErr error) {
	if reason := body.confirmationFailure(ctx, size); reason != "" {
		return reason, ctx.Err()
	}
	h, reason, err := a.probeObjectMeta(ctx, key, true)
	if err != nil {
		return reason, err
	}
	if h.Get("X-Oss-Meta-"+aliyunWriteID) != id {
		return "write-id-mismatch", nil
	}
	if h.Get(oss.HTTPHeaderContentLength) != strconv.FormatInt(size, 10) {
		return "length-mismatch", nil
	}
	serverCRC, err := strconv.ParseUint(h.Get(oss.HTTPHeaderOssCRC64), 10, 64)
	if err != nil {
		return "crc-missing-or-invalid", nil
	}
	matches := body.matchesCRC(ctx, size, serverCRC)
	if reason := body.confirmationFailure(ctx, size); reason != "" {
		return reason, ctx.Err()
	}
	if !matches {
		return "crc-mismatch", nil
	}
	return aliyunPutConfirmed, nil
}

func (b *aliyunPutBody) matchesCRC(ctx context.Context, size int64, want uint64) bool {
	if b.buffered != nil {
		if int64(b.buffered.Len()) != size {
			return false
		}
		h := crc64.New(aliyunCRCTable)
		_, _ = b.buffered.WriteTo(h)
		return h.Sum64() == want
	}

	// Hash only on a lost reply. A generic stream cannot be reread, and
	// hashing every healthy upload a second time adds significant CPU cost.
	r, ok := b.src.(*aliyunReplayablePut)
	if !ok {
		return false
	}
	var total int64
	var sum uint64
	for _, entry := range r.entries {
		total += entry.Size
		for data := entry.Data; len(data) > 0; {
			if ctx.Err() != nil {
				return false
			}
			n := min(len(data), 1<<20)
			sum = crc64.Update(sum, aliyunCRCTable, data[:n])
			data = data[n:]
		}
	}
	return total == size && sum == want
}

func (a *AliyunSDK) putObject(
	ctx context.Context,
	key string,
	r io.Reader,
	sizeHint *int64,
	expire *time.Time,
	attempt int,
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

	body := &aliyunPutBody{src: r}
	var writeID string
	if sizeHint != nil {
		opts = append(opts, oss.ContentLength(*sizeHint))
		if *sizeHint >= 0 && isFreshAliyunKey(ctx, key) {
			switch source := r.(type) {
			case *bytes.Reader:
				snapshot := *source
				body.buffered = &snapshot
				writeID = rand.Text()
			case *aliyunReplayablePut:
				writeID = rand.Text()
			}
			if writeID != "" {
				opts = append(opts, oss.Meta(aliyunWriteID, writeID))
			}
		}
		defer func() {
			if err == nil && body.read.Load() != *sizeHint {
				err = moerr.NewSizeNotMatchNoCtx(key)
			}
		}()
	}
	recordS3PutRequest(ctx, a.perfCounterSets...)

	err = a.bucket.PutObject(
		key,
		body,
		opts...,
	)
	if errors.Is(err, io.EOF) {
		reason := "ineligible-key-or-source"
		var probeErr error
		if attempt > 1 {
			// HEAD can verify this PUT, but an earlier attempt can still publish
			// after the caller reuses the key. Preserve the current PUT's EOF.
			reason = "prior-put-attempt"
		} else if writeID != "" {
			reason, probeErr = a.confirmPut(ctx, key, writeID, *sizeHint, body)
		}
		confirmed := reason == aliyunPutConfirmed
		logutil.Warn("Aliyun PUT returned EOF", zap.String("key", key), zap.String("write-id", writeID),
			zap.Int64p("size", sizeHint), zap.Int64("bytes-read", body.read.Load()), zap.Bool("confirmed", confirmed),
			zap.Int("attempt", attempt), zap.String("reason", reason),
			storageErrorField("error", err), storageErrorField("probe-error", probeErr))
		if confirmed {
			err = nil
		}
	}
	if err == nil {
		recordS3AcceptedBytes(ctx, body.read.Load(), a.perfCounterSets...)
	}
	return err
}

func (a *AliyunSDK) getObject(ctx context.Context, key string, min *int64, max *int64) (io.ReadCloser, error) {
	ctx, task := gotrace.NewTask(ctx, "AliyunSDK.getObject")
	defer task.End()
	if min == nil {
		min = ptrTo[int64](0)
	}
	r, err := newRetryableReader(
		func(offset int64) (io.ReadCloser, error) {
			opts := []oss.Option{
				oss.WithContext(ctx),
			}
			var rang string
			if max != nil {
				rang = fmt.Sprintf("%d-%d", offset, *max-1) // HTTP includes the last byte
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
				return nil, err
			}
			return &readCloser{
				r: r,
				closeFunc: func() error {
					// drain
					io.Copy(io.Discard, r)
					return r.Close()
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
