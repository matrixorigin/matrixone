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
	"runtime"
	"strings"
	"sync"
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

type HDFS struct {
	name            string
	client          *hdfs.Client
	options         hdfs.ClientOptions
	lifetime        context.Context
	rootPath        string
	perfCounterSets []*perfcounter.CounterSet
	cancel          context.CancelFunc
	closeOnce       sync.Once
	closeDone       chan struct{}
	closeErr        error
}

func (h *HDFS) Close(ctx context.Context) error {
	h.closeOnce.Do(func() {
		h.cancel()
		go func() {
			h.closeErr = h.client.Close()
			close(h.closeDone)
		}()
	})
	select {
	case <-h.closeDone:
		return h.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func NewHDFS(
	ctx context.Context,
	args ObjectStorageArguments,
	perfCounterSets []*perfcounter.CounterSet,
) (*HDFS, error) {

	if !strings.HasPrefix(args.Endpoint, "hdfs://") {
		args.Endpoint = "hdfs://" + args.Endpoint
	}
	if err := args.validate(ctx); err != nil {
		return nil, err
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

	lifetime, cancel := context.WithCancel(context.Background())
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	options := hdfs.ClientOptions{
		Addresses: []string{
			u.Host,
		},
		User:                         args.User,
		NamenodeDialFunc:             hdfsDialer(lifetime),
		DatanodeDialFunc:             hdfsDialer(lifetime),
		KerberosServicePrincipleName: args.KerberosServicePrincipleName,
		KerberosClient:               kerberosClient,
	}
	client, err := hdfs.NewClient(options)
	if err != nil {
		cancel()
		return nil, err
	}
	initialized := false
	defer func() {
		if !initialized {
			cancel()
			_ = client.Close()
		}
	}()

	rootPath := args.Bucket
	if !strings.HasPrefix(rootPath, "/") {
		rootPath = "/" + rootPath
	}

	ret := &HDFS{
		name:            args.Name,
		client:          client,
		options:         options,
		lifetime:        lifetime,
		cancel:          cancel,
		closeDone:       make(chan struct{}),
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

	// Once published, the service has its own lifetime. A cancellation racing
	// the handoff either aborts construction or loses its shutdown hook.
	if !stop() || ctx.Err() != nil {
		return nil, ctx.Err()
	}
	initialized = true
	return ret, nil
}

// The SDK dials both kinds of sockets with a background context. Its Close
// waits for the NameNode RPC lock and never closes a reader's DataNode socket.
// Interrupt both before joining the client and any in-flight cache fills.
func hdfsDialer(lifetime context.Context) func(context.Context, string, string) (net.Conn, error) {
	return func(_ context.Context, network, address string) (net.Conn, error) {
		conn, err := httpDialer.DialContext(lifetime, network, address)
		if err != nil {
			return nil, err
		}
		closeConn := sync.OnceValue(conn.Close)
		stop := context.AfterFunc(lifetime, func() { _ = closeConn() })
		c := &hdfsConn{Conn: conn, close: func() error {
			stop()
			return closeConn()
		}}
		// The SDK can abandon a DataNode connection before handing it to
		// a block reader. Don't let the lifetime hook pin it until shutdown.
		c.cleanup = runtime.AddCleanup(c, func(release func() error) { _ = release() }, c.close)
		return c, nil
	}
}

type hdfsConn struct {
	net.Conn
	close   func() error
	cleanup runtime.Cleanup
}

func (c *hdfsConn) Close() error {
	c.cleanup.Stop()
	return c.close()
}

func (c *hdfsConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	runtime.KeepAlive(c)
	return n, err
}

func (c *hdfsConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	runtime.KeepAlive(c)
	return n, err
}

var _ ObjectStorage = new(HDFS)

func (h *HDFS) Delete(ctx context.Context, keys ...string) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Delete.Add(1)
	}, h.perfCounterSets...)

	for _, key := range keys {
		_, err := DoWithRetryContext(ctx, "HDFS: delete", func() (bool, error) {
			return true, h.client.Remove(h.keyToPath(key))
		}, maxRetryAttemps, IsRetryableError)
		if err != nil {
			logutil.Warn("HDFS: delete file", zap.Error(err))
		}
	}

	return nil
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

	_, err := DoWithRetryContext(ctx, "HDFS: stat", func() (os.FileInfo, error) {
		return h.client.Stat(h.keyToPath(key))
	}, maxRetryAttemps, IsRetryableError)
	if err != nil {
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

type hdfsReadKey struct{}

// WithHDFSReadCancellation isolates a borrowed HDFS stream so canceling a
// query never tears down the shared client's RPCs.
func WithHDFSReadCancellation(ctx context.Context, fs FileService) context.Context {
	if s, ok := fs.(*S3FS); ok && ctx.Done() != nil {
		if h, ok := s.rawStorage.(*HDFS); ok {
			return context.WithValue(ctx, hdfsReadKey{}, h)
		}
	}
	return ctx
}

func (h *HDFS) Read(ctx context.Context, key string, min *int64, max *int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Get.Add(1)
	}, h.perfCounterSets...)

	if ctx.Value(hdfsReadKey{}) != h {
		return h.read(ctx, h.client, key, min, max)
	}

	// The SDK serializes NameNode RPCs on one connection and has no
	// per-call cancel. Give just this stream its own client. Both the
	// query and service shutdown interrupt its metadata and data sockets.
	lifetime, cancel := context.WithCancel(h.lifetime)
	stop := context.AfterFunc(ctx, cancel)
	options := h.options
	options.NamenodeDialFunc = hdfsDialer(lifetime)
	options.DatanodeDialFunc = options.NamenodeDialFunc
	client, err := hdfs.NewClient(options)
	release := func() {
		stop()
		cancel()
		if client != nil {
			_ = client.Close()
		}
	}
	var reader io.ReadCloser
	if err == nil {
		reader, err = h.read(ctx, client, key, min, max)
	}
	if err != nil {
		release()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	return &readCloser{
		r: readerFunc(func(p []byte) (int, error) {
			n, err := reader.Read(p)
			// Cancellation interrupts an active DataNode read by closing
			// its socket. Preserve the query error just as we do for Open.
			if err != nil && ctx.Err() != nil && errors.Is(err, net.ErrClosed) {
				return n, ctx.Err()
			}
			return n, err
		}),
		closeFunc: sync.OnceValue(func() error {
			defer release()
			return reader.Close()
		}),
	}, nil
}

func (h *HDFS) read(ctx context.Context, client *hdfs.Client, key string, min, max *int64) (r io.ReadCloser, err error) {
	f, err := DoWithRetryContext(ctx, "HDFS: open", func() (*hdfs.FileReader, error) {
		return client.Open(h.keyToPath(key))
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
		seekTo := *min
		if seekTo >= 0 {
			info := f.Stat()
			if !info.IsDir() && seekTo > info.Size() {
				seekTo = info.Size()
			}
		}
		pos, err := f.Seek(seekTo, io.SeekStart)
		if err != nil {
			return nil, err
		}
		if pos != seekTo {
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
