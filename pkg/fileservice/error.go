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
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/aliyun/aliyun-oss-go-sdk/oss"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/minio/minio-go/v7"
	"github.com/tencentyun/cos-go-sdk-v5"
	"go.uber.org/zap"
)

// Storage errors can include signed URLs, request headers or STS responses.
// Record the operation and recognized cause without formatting provider messages.
func storageErrorField(name string, err error) zap.Field {
	if err == nil {
		return zap.Skip()
	}
	var serviceErr oss.ServiceError
	if errors.As(err, &serviceErr) {
		return zap.String(name, fmt.Sprintf("OSS HTTP %d, request ID %s", serviceErr.StatusCode, serviceErr.RequestID))
	}
	kind := fmt.Sprintf("%T", err)
	var requestErr *url.Error
	if errors.As(err, &requestErr) {
		kind = fmt.Sprintf("%s (%T)", requestErr.Op, requestErr.Err)
	}
	var networkErr net.Error
	switch {
	case errors.Is(err, io.EOF):
		kind += ": EOF"
	case errors.Is(err, context.DeadlineExceeded):
		kind += ": context deadline exceeded"
	case errors.Is(err, context.Canceled):
		kind += ": context canceled"
	case errors.As(err, &networkErr) && networkErr.Timeout():
		kind += ": network timeout"
	}
	return zap.String(name, kind)
}

// An unsatisfiable GET has no bytes in the requested range. The buffered
// reader decides whether that means an empty tail or a short fixed entry.
func isHTTPRangeNotSatisfiable(err error) bool {
	var status interface{ HTTPStatusCode() int }
	if errors.As(err, &status) {
		return status.HTTPStatusCode() == http.StatusRequestedRangeNotSatisfiable
	}
	var resp minio.ErrorResponse
	if errors.As(err, &resp) {
		return resp.StatusCode == http.StatusRequestedRangeNotSatisfiable
	}
	var ossErr oss.ServiceError
	if errors.As(err, &ossErr) {
		return ossErr.StatusCode == http.StatusRequestedRangeNotSatisfiable
	}
	var cosErr *cos.ErrorResponse
	if errors.As(err, &cosErr) {
		return cosErr.Response != nil && cosErr.Response.StatusCode == http.StatusRequestedRangeNotSatisfiable
	}
	// COS RetryError does not implement Unwrap. Don't turn cancellation or a
	// mixed transport failure into a successful (empty) range response.
	var retry *cos.RetryError
	if errors.As(err, &retry) && len(retry.Errs) != 0 {
		for _, attempt := range retry.Errs {
			if !isHTTPRangeNotSatisfiable(attempt) {
				return false
			}
		}
		return true
	}
	return false
}

func IsRetryableError(err error) bool {
	if err == nil {
		return false
	}

	var cosRetryErr *cos.RetryError
	if errors.As(err, &cosRetryErr) && len(cosRetryErr.Errs) > 0 {
		for _, innerErr := range cosRetryErr.Errs {
			if IsRetryableError(innerErr) {
				return true
			}
		}
		return false
	}

	var cosErr *cos.ErrorResponse
	if errors.As(err, &cosErr) && cosErr.Response != nil {
		statusCode := cosErr.Response.StatusCode
		if statusCode >= http.StatusInternalServerError ||
			statusCode == http.StatusTooManyRequests {
			return true
		}
	}

	// unexpected EOF
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}

	// net timeout
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}

	str := err.Error()
	// match exact string
	switch str {
	case "connection reset by peer",
		"connection timed out":
		return true
	}

	// match sub-string
	if strings.Contains(str, "unexpected EOF") ||
		strings.Contains(str, "connection reset by peer") ||
		strings.Contains(str, "connection timed out") ||
		strings.Contains(str, "dial tcp: lookup") ||
		strings.Contains(str, "server closed idle connection") ||
		strings.Contains(str, "server closed connection") ||
		strings.Contains(str, "i/o timeout") ||
		strings.Contains(str, "server closed idle connection") ||
		strings.Contains(str, "write: broken pipe") ||
		strings.Contains(str, "TLS handshake timeout") ||
		strings.Contains(str, "replication in progress") || // HDFS error
		strings.Contains(str, "use of closed network connection") {
		return true
	}

	return false
}

type errorStr string

func (e errorStr) Error() string {
	return string(e)
}

type throwError struct {
	err error
}

func throw(err error) {
	panic(throwError{
		err: err,
	})
}

func catch(ptr *error) {
	p := recover()
	if p == nil {
		return
	}
	e, ok := p.(throwError)
	if !ok {
		panic(p)
	} else {
		*ptr = e.err
	}
}

var httpBadLengthPattern = regexp.MustCompile(`transport connection broken: http: ContentLength=[0-9]* with Body length [0-9]*`)

func wrapSizeMismatchErr(p *error) {
	if *p == nil {
		return
	}
	str := (*p).Error()

	if strings.Contains(str, "size does not match") ||
		httpBadLengthPattern.MatchString(str) {
		*p = moerr.NewSizeNotMatchNoCtx("")
	}

}

func isDiskFull(err error) bool {
	if err == nil {
		return false
	}
	str := err.Error()
	return strings.Contains(str, "disk quota exceeded")
}
