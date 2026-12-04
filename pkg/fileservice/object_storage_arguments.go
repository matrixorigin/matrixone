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
	"cmp"
	"context"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

type ObjectStorageArguments struct {
	// Set only by the SQL acquisition owner, never parsed from provider options. It also
	// makes max-conns-per-host and concurrency cap the requests of this file service, up
	// to the configured max-conns-per-host.
	callerCredentialsOnly bool
	// transports collects the transports of the HTTP clients made with these arguments.
	transports *httpTransports
	// streamConns, when set, is the connections to each host of the HTTP clients made with
	// these arguments, in place of MaxConnsPerHost.
	streamConns int
	// misc
	Name                 string `toml:"name"`
	KeyPrefix            string `toml:"key-prefix"`
	SharedConfigProfile  string `toml:"shared-config-profile"`
	NoDefaultCredentials bool   `toml:"no-default-credentials"`
	NoBucketValidation   bool   `toml:"no-bucket-validation"`
	Concurrency          int64  `toml:"concurrency"`
	MaxConnsPerHost      int    `toml:"max-conns-per-host"`
	// ObjectStorageMemory is the memory budget of the object storage server of the file
	// service, 0 or at least 128 MiB; 0 for 5% of the memory available on the node,
	// measured about every second, or 256 MiB when it cannot be measured, at least 128 MiB.
	ObjectStorageMemory toml.ByteSize `json:",string" toml:"object-storage-memory"`
	ParallelMode        ParallelMode  `toml:"parallel-mode"`

	// s3
	Bucket    string   `toml:"bucket"`
	Endpoint  string   `toml:"endpoint"`
	IsMinio   bool     `toml:"is-minio"`
	Region    string   `toml:"region"`
	CertFiles []string `toml:"cert-files"`

	// credentials
	RoleARN         string `json:"-" toml:"role-arn"`
	BearerToken     string `json:"-" toml:"bearer-token"`
	ExternalID      string `json:"-" toml:"external-id"`
	KeyID           string `json:"-" toml:"key-id"`
	KeySecret       string `json:"-" toml:"key-secret"`
	RAMRole         string `json:"-" toml:"ram-role"`
	RoleSessionName string `json:"-" toml:"role-session-name"`
	SecurityToken   string `json:"-" toml:"security-token"`
	SessionToken    string `json:"-" toml:"session-token"`

	// HDFS
	IsHDFS                       bool   `toml:"is-hdfs"`
	User                         string `toml:"user"`
	KerberosServicePrincipleName string `toml:"kerberos-service-principle-name"`
	KerberosUsername             string `toml:"kerberos-username"`
	KerberosRealm                string `toml:"kerberos-realm"`
	KerberosPassword             string `json:"-" toml:"kerberos-password"`
	KerberosKeytabPath           string `toml:"kerberos-keytab-path"`
}

func (o ObjectStorageArguments) String() string {
	bs, err := json.Marshal(o)
	if err != nil {
		panic(err)
	}
	return string(bs)
}

func (o *ObjectStorageArguments) SetFromString(arguments []string) error {
	for _, pair := range arguments {
		key, value, ok := strings.Cut(pair, "=")
		if !ok {
			return moerr.NewInvalidInputNoCtxf("invalid S3 argument: %s", pair)
		}

		switch strings.ToLower(key) {

		case "name":
			o.Name = value
		case "prefix", "key-prefix":
			o.KeyPrefix = value
		case "shared-config-profile":
			o.SharedConfigProfile = value
		case "no-bucket-validation":
			b, err := types.ParseBool(value)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("invalid S3 option: %s", key)
			}
			o.NoBucketValidation = b
		case "no-default-credentials":
			b, err := types.ParseBool(value)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("invalid S3 option: %s", key)
			}
			o.NoDefaultCredentials = b
		case "concurrency":
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("invalid S3 option: %s", key)
			}
			o.Concurrency = n
		case "max-conns-per-host":
			n, err := strconv.Atoi(value)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("invalid S3 option: %s", key)
			}
			o.MaxConnsPerHost = n
		case "object-storage-memory":
			var n toml.ByteSize
			if err := n.UnmarshalText([]byte(value)); err != nil {
				return moerr.NewInvalidInputNoCtxf("invalid S3 option: %s", key)
			}
			o.ObjectStorageMemory = n
		case "parallel-mode", "parallel":
			mode, ok := parseParallelMode(value)
			if !ok {
				return moerr.NewInvalidInputNoCtxf("invalid S3 option: %s", key)
			}
			o.ParallelMode = mode

		case "bucket":
			o.Bucket = value
		case "endpoint":
			o.Endpoint = value
		case "is-minio", "minio":
			b, err := types.ParseBool(value)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("invalid S3 option: %s", key)
			}
			o.IsMinio = b
		case "region":
			o.Region = value
		case "cert-files":
			o.CertFiles = strings.Split(value, ",")

		case "role-arn":
			o.RoleARN = value
		case "bearer-token":
			o.BearerToken = value
		case "external-id":
			o.ExternalID = value
		case "key", "key-id":
			o.KeyID = value
		case "secret", "key-secret", "secret-id":
			o.KeySecret = value
		case "ram-role":
			o.RAMRole = value
		case "role-session-name":
			o.RoleSessionName = value
		case "security-token":
			o.SecurityToken = value
		case "token", "session-token":
			o.SessionToken = value

		case "user":
			o.User = value
		case "is-hdfs":
			b, err := types.ParseBool(value)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("invalid S3 option: %s", key)
			}
			o.IsHDFS = b

		case "kerberos-service-principle-name":
			o.KerberosServicePrincipleName = value
		case "kerberos-username":
			o.KerberosUsername = value
		case "kerberos-realm":
			o.KerberosRealm = value
		case "kerberos-password":
			o.KerberosPassword = value
		case "kerberos-keytab-path":
			o.KerberosKeytabPath = value

		default:
			return moerr.NewInvalidInputNoCtxf("invalid S3 argument: %s", pair)
		}

	}
	return nil
}

// connsPerHost returns the connections to each host of the HTTP clients made with o.
func (o ObjectStorageArguments) connsPerHost() int {
	return cmp.Or(o.streamConns, o.MaxConnsPerHost, maxConnsPerHost)
}

// checkRequestRoom returns an error when max-conns-per-host or concurrency is negative,
// set below minRequestRoom, or, for arguments supplied by SQL, above the configured
// max-conns-per-host.
func (o *ObjectStorageArguments) checkRequestRoom() error {
	if o.MaxConnsPerHost < 0 {
		return moerr.NewInvalidInputNoCtxf("max-conns-per-host must not be negative, got %d", o.MaxConnsPerHost)
	}
	if o.Concurrency < 0 {
		return moerr.NewInvalidInputNoCtxf("concurrency must not be negative, got %d", o.Concurrency)
	}
	if o.callerCredentialsOnly {
		limit := configuredMaxConnsPerHost()
		if o.MaxConnsPerHost > limit {
			return moerr.NewInvalidInputNoCtxf("max-conns-per-host must be at most the configured max-conns-per-host %d, got %d", limit, o.MaxConnsPerHost)
		}
		if o.Concurrency > int64(limit) {
			return moerr.NewInvalidInputNoCtxf("concurrency must be at most the configured max-conns-per-host %d, got %d", limit, o.Concurrency)
		}
		return nil
	}
	if o.MaxConnsPerHost > 0 && o.MaxConnsPerHost < minRequestRoom {
		return moerr.NewInvalidInputNoCtxf("max-conns-per-host must be 0 (default) or at least %d, got %d", minRequestRoom, o.MaxConnsPerHost)
	}
	if o.Concurrency > 0 && o.Concurrency < minRequestRoom {
		return moerr.NewInvalidInputNoCtxf("concurrency must be 0 (default) or at least %d, got %d", minRequestRoom, o.Concurrency)
	}
	return nil
}

// checkObjectStorageMemory returns an error when object-storage-memory is set below
// serverMemoryFloor.
func (o *ObjectStorageArguments) checkObjectStorageMemory() error {
	if o.ObjectStorageMemory > 0 && o.ObjectStorageMemory < serverMemoryFloor {
		return moerr.NewInvalidInputNoCtxf("object-storage-memory must be 0 (default) or at least %d, got %d", serverMemoryFloor, o.ObjectStorageMemory)
	}
	return nil
}

var qcloudEndpointPattern = regexp.MustCompile(`cos\.([^.]+)\.myqcloud\.com`)

func (o *ObjectStorageArguments) validate() error {
	return o.validateWithRegionProbe(probeAWSRegion)
}

func (o *ObjectStorageArguments) validateWithRegionProbe(
	probe func(context.Context, string) (string, error),
) error {

	if err := o.checkRequestRoom(); err != nil {
		return err
	}
	if err := o.checkObjectStorageMemory(); err != nil {
		return err
	}

	// validate endpoint
	var endpointURL *url.URL
	if o.Endpoint != "" {
		var err error
		endpointURL, err = url.Parse(o.Endpoint)
		if err != nil {
			return err
		}
		if endpointURL.Scheme == "" {
			endpointURL.Scheme = "https"
		}
		o.Endpoint = endpointURL.String()
	}

	// region
	if o.Region == "" {

		if o.Endpoint != "" && strings.Contains(o.Endpoint, "myqcloud.com") {
			// 腾讯云
			matches := qcloudEndpointPattern.FindStringSubmatch(o.Endpoint)
			if len(matches) > 0 {
				o.Region = matches[1]
			}

		} else if o.Endpoint != "" && strings.Contains(o.Endpoint, "amazonaws.com") {
			// AWS
			// try to get region from bucket
			ctx, cancel := context.WithTimeoutCause(
				context.Background(), readWriteTimeout, context.DeadlineExceeded)
			region, err := probe(ctx, "https://"+o.Bucket+".s3.amazonaws.com")
			cancel()
			if err != nil {
				return err
			}
			o.Region = region
		}

	}

	// role session name
	if o.RoleSessionName == "" {
		o.RoleSessionName = "mo-service"
	}

	return nil
}

func probeAWSRegion(ctx context.Context, target string) (string, error) {
	return probeAWSRegionWithClient(ctx, newHTTPClient(ObjectStorageArguments{}), target)
}

func probeAWSRegionWithClient(
	ctx context.Context,
	client *http.Client,
	target string,
) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, target, nil)
	if err != nil {
		return "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	return resp.Header.Get("x-amz-bucket-region"), nil
}

func (o *ObjectStorageArguments) shouldLoadDefaultCredentials() bool {
	return !o.NoDefaultCredentials
}
