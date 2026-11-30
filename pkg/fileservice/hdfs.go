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
	"crypto/rand"
	"encoding/base32"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"github.com/colinmarc/hdfs/v2"
	krb "github.com/jcmturner/gokrb5/v8/client"
	krbconfig "github.com/jcmturner/gokrb5/v8/config"
	krbkeytab "github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"go.uber.org/zap"
)

type hdfsFileClient interface {
	Create(string) (*hdfs.FileWriter, error)
	MkdirAll(string, os.FileMode) error
	Open(string) (*hdfs.FileReader, error)
	Remove(string) error
	Rename(string, string) error
	Stat(string) (os.FileInfo, error)
}

type HDFS struct {
	name            string
	client          hdfsFileClient
	clientOptions   *hdfs.ClientOptions
	rootPath        string
	perfCounterSets []*perfcounter.CounterSet
}

func NewHDFS(
	ctx context.Context,
	args ObjectStorageArguments,
	perfCounterSets []*perfcounter.CounterSet,
) (*HDFS, error) {

	if err := args.validate(); err != nil {
		return nil, err
	}

	if !strings.HasPrefix(args.Endpoint, "hdfs://") {
		args.Endpoint = "hdfs://" + args.Endpoint
	}
	u, err := url.Parse(args.Endpoint)
	if err != nil {
		return nil, err
	}

	args.User = firstNonZero(
		args.User,
		u.Query().Get("user"),
		"hadoop",
	)

	kerberosClient, err := args.getKerberosClient()
	if err != nil {
		return nil, err
	}

	clientOptions := hdfs.ClientOptions{
		Addresses: []string{
			u.Host,
		},
		User:                         args.User,
		NamenodeDialFunc:             httpDialer.DialContext,
		DatanodeDialFunc:             httpDialer.DialContext,
		KerberosServicePrincipleName: args.KerberosServicePrincipleName,
		KerberosClient:               kerberosClient,
	}
	client, err := hdfs.NewClient(clientOptions)
	if err != nil {
		return nil, err
	}

	rootPath := args.Bucket
	if !strings.HasPrefix(rootPath, "/") {
		rootPath = "/" + rootPath
	}

	ret := &HDFS{
		name:            args.Name,
		client:          client,
		clientOptions:   &clientOptions,
		rootPath:        rootPath,
		perfCounterSets: perfCounterSets,
	}

	if !args.NoBucketValidation && ret.rootPath != "" {
		if err := client.MkdirAll(ret.rootPath, 0755); err != nil {
			return nil, err
		}

		stat, err := client.Stat(ret.rootPath)
		if err != nil {
			return nil, err
		}
		if stat.Mode().Perm()&0444 == 0 {
			return nil, moerr.NewBadConfigNoCtx(fmt.Sprintf("path not readable: %s", ret.rootPath))
		}
	}

	logutil.Info("new object storage",
		zap.Any("sdk", "hdfs"),
		zap.Any("arguments", args),
	)

	return ret, nil
}

var _ ObjectStorage = new(HDFS)

type hdfsOperationDeadlineKey struct{}

// WithHDFSOperationDeadline binds the NameNode RPCs for existence checks and
// deletes to the caller's context.
func WithHDFSOperationDeadline(ctx context.Context) context.Context {
	return context.WithValue(ctx, hdfsOperationDeadlineKey{}, true)
}

func (h *HDFS) hasOperationDeadline(ctx context.Context) bool {
	return h.clientOptions != nil && ctx.Value(hdfsOperationDeadlineKey{}) != nil
}

func (h *HDFS) operationClient(ctx context.Context) (hdfsFileClient, func(), error) {
	if !h.hasOperationDeadline(ctx) {
		return h.client, func() {}, nil
	}
	// An HDFS SDK client serializes NameNode requests on one connection and
	// exposes no per-request context. Closing its shared connection on
	// cancellation would interrupt other operations.
	operationCtx, cancel := context.WithCancel(ctx)
	options := *h.clientOptions
	options.NamenodeDialFunc = bindHDFSOperation(operationCtx, options.NamenodeDialFunc)
	client, err := DoWithRetryContext(operationCtx, "HDFS: connect to NameNode", func() (*hdfs.Client, error) {
		return hdfs.NewClient(options)
	}, maxRetryAttemps, IsRetryableError)
	if ctx.Err() != nil {
		cancel()
		if client != nil {
			_ = client.Close()
		}
		return nil, nil, ctx.Err()
	}
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return client, func() {
		cancel()
		_ = client.Close()
	}, nil
}

func bindHDFSOperation(ctx context.Context, dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(_ context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		return &hdfsOperationConn{Conn: conn, stop: stop}, nil
	}
}

type hdfsOperationConn struct {
	net.Conn
	stop func() bool
}

func (c *hdfsOperationConn) Close() error {
	c.stop()
	return c.Conn.Close()
}

func (h *HDFS) Delete(ctx context.Context, keys ...string) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Delete.Add(1)
	}, h.perfCounterSets...)
	if len(keys) == 0 {
		return nil
	}
	client, release, err := h.operationClient(ctx)
	if err != nil {
		return err
	}
	defer release()

	for _, key := range keys {
		filePath := h.keyToPath(key)
		_, deleteErr := DoWithRetryContext(ctx, "HDFS: delete", func() (bool, error) {
			removeErr := client.Remove(filePath)
			if removeErr == nil {
				// The SDK also returns nil for a false NameNode delete reply.
				// Confirm absence before releasing the caller's ownership.
				if _, removeErr = client.Stat(filePath); removeErr == nil {
					return false, moerr.NewInternalErrorf(ctx, "HDFS file still exists after delete: %s", filePath)
				}
			}
			if errors.Is(removeErr, os.ErrNotExist) {
				return true, nil
			}
			return false, removeErr
		}, maxRetryAttemps, IsRetryableError)
		if deleteErr != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && deleteErr != nil {
			err = deleteErr
		}
	}

	return err
}

func (h *HDFS) keyToPath(key string) string {
	ret := path.Join(h.rootPath, key)
	// use absolute path
	if !strings.HasPrefix(ret, "/") {
		ret = "/" + ret
	}
	return ret
}

func (h *HDFS) createTemp(ctx context.Context) (*hdfs.FileWriter, string, error) {
	for {
		randomBytes := make([]byte, 26)
		rand.Read(randomBytes)
		name := h.keyToPath(
			base32.HexEncoding.WithPadding(base32.NoPadding).EncodeToString(randomBytes),
		)
		_, err := DoWithRetryContext(ctx, "HDFS: stat", func() (os.FileInfo, error) {
			return h.client.Stat(name)
		}, maxRetryAttemps, IsRetryableError)
		if err == nil {
			// existed
			continue
		}
		file, err := DoWithRetryContext(ctx, "HDFS: create", func() (*hdfs.FileWriter, error) {
			return h.client.Create(name)
		}, maxRetryAttemps, IsRetryableError)
		if err != nil {
			return nil, "", err
		}
		return file, name, nil
	}
}

func (h *HDFS) Exists(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Head.Add(1)
	}, h.perfCounterSets...)
	client, release, err := h.operationClient(ctx)
	if err != nil {
		return false, err
	}
	defer release()

	_, err = DoWithRetryContext(ctx, "HDFS: stat", func() (os.FileInfo, error) {
		return client.Stat(h.keyToPath(key))
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}

	return true, nil
}

func (h *HDFS) List(ctx context.Context, prefix string) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}

		perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
			counter.FileService.S3.List.Add(1)
		}, h.perfCounterSets...)

		dir, prefix := path.Split(prefix)

		f, err := DoWithRetryContext(ctx, "HDFS: open", func() (*hdfs.FileReader, error) {
			return h.client.Open(h.keyToPath(dir))
		}, maxRetryAttemps, IsRetryableError)
		if err != nil {
			if os.IsNotExist(err) {
				return
			}
			yield(nil, err)
			return
		}
		defer f.Close()

	read:
		for {
			infos, err := f.Readdir(256)

			for _, info := range infos {
				name := info.Name()
				if strings.HasSuffix(name, ".mofstemp") {
					continue
				}
				if !strings.HasPrefix(name, prefix) {
					continue
				}
				if !yield(&DirEntry{
					IsDir: info.IsDir(),
					Name:  path.Join(dir, name),
					Size:  info.Size(),
				}, nil) {
					break read
				}
			}

			if err != nil {
				if err == io.EOF {
					break read
				}
				yield(nil, err)
				return

			} else if len(infos) == 0 {
				// no error, and no infos
				break read
			}

		}

	}
}

func (h *HDFS) Read(ctx context.Context, key string, min *int64, max *int64) (r io.ReadCloser, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Get.Add(1)
	}, h.perfCounterSets...)

	f, err := DoWithRetryContext(ctx, "HDFS: open", func() (*hdfs.FileReader, error) {
		return h.client.Open(h.keyToPath(key))
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, moerr.NewFileNotFoundNoCtx(key)
		}
		return nil, err
	}
	defer closeOnError(&err, f)

	var reader io.Reader
	reader = f

	if min != nil {
		pos, err := f.Seek(*min, io.SeekStart)
		if err != nil {
			return nil, err
		}
		if pos != *min {
			return nil, moerr.NewEmptyRangeNoCtx(key)
		}
	}

	if max != nil {
		limit := *max
		if min != nil {
			limit -= *min
		}
		if limit <= 0 {
			return nil, moerr.NewEmptyRangeNoCtx(key)
		}
		reader = io.LimitReader(reader, limit)
	}

	return &readCloser{
		r:         reader,
		closeFunc: f.Close,
	}, nil
}

func (h *HDFS) Stat(ctx context.Context, key string) (size int64, err error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Head.Add(1)
	}, h.perfCounterSets...)

	stat, err := DoWithRetryContext(ctx, "HDFS: stat", func() (os.FileInfo, error) {
		return h.client.Stat(h.keyToPath(key))
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, moerr.NewFileNotFoundNoCtx(key)
		}
		return 0, err
	}

	size = stat.Size()

	return
}

func (h *HDFS) Write(ctx context.Context, key string, r io.Reader, sizeHint *int64, expire *time.Time) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Put.Add(1)
	}, h.perfCounterSets...)

	tempFile, tempFilePath, err := h.createTemp(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tempFile.Close()
			_ = h.client.Remove(tempFilePath)
		}
	}()

	n, err := io.Copy(
		tempFile,
		r,
	)
	if err != nil {
		return err
	}

	if sizeHint != nil && n != *sizeHint {
		return moerr.NewSizeNotMatchNoCtx(key)
	}

	_, err = DoWithRetryContext(ctx, "HDFS: FileWriter.Close", func() (bool, error) {
		// may retrun 'replication in progress' error, retry until OK
		return true, tempFile.Close()
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
		return err
	}

	filePath := h.keyToPath(key)
	_, err = DoWithRetryContext(ctx, "HDFS: MkdirAll", func() (bool, error) {
		return true, h.client.MkdirAll(path.Dir(filePath), 0755)
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
		if !os.IsExist(err) {
			return err
		}
	}

	_, err = DoWithRetryContext(ctx, "HDFS: Rename", func() (bool, error) {
		return true, h.client.Rename(tempFilePath, filePath)
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
		return err
	}

	return nil
}

func (o *ObjectStorageArguments) getKerberosClient() (*krb.Client, error) {

	// password
	if o.KerberosPassword != "" {
		return krb.NewWithPassword(o.KerberosUsername, o.KerberosRealm, o.KerberosPassword, &krbconfig.Config{}), nil
	}

	// keytab
	if o.KerberosKeytabPath != "" {
		keytab, err := krbkeytab.Load(o.KerberosKeytabPath)
		if err != nil {
			return nil, err
		}
		return krb.NewWithKeytab(o.KerberosUsername, o.KerberosRealm, keytab, &krbconfig.Config{}), nil
	}

	return nil, nil
}
