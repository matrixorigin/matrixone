// Copyright 2025 Matrix Origin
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
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/require"
)

const (
	hdfsDefaultNamenodeAddr = "hdfs://hadoop-namenode.hadoop.svc.cluster.local:9820"
	hdfsNamenodeAddrEnv     = "HDFS_NAMENODE_ADDR"
	hdfsNamenodeDialTimeout = 5 * time.Second
)

// Exercise the SDK's Remove error path without a live NameNode.
type hdfsDeleteConn struct {
	net.Conn
	failures []error
}

func (c *hdfsDeleteConn) Write(p []byte) (int, error) { return len(p), nil }
func (c *hdfsDeleteConn) Close() error                { return nil }
func (c *hdfsDeleteConn) Read([]byte) (int, error) {
	err := c.failures[0]
	c.failures = c.failures[1:]
	return 0, err
}

func TestHDFSReportDeleteErrors(t *testing.T) {
	conn := &hdfsDeleteConn{failures: []error{os.ErrPermission, os.ErrPermission, os.ErrNotExist, os.ErrNotExist}}
	client, err := hdfs.NewClient(hdfs.ClientOptions{
		Addresses: []string{"unused:9820"},
		User:      "test",
		NamenodeDialFunc: func(context.Context, string, string) (net.Conn, error) {
			return conn, nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	fs := &S3FS{storage: &HDFS{client: client}}
	require.NoError(t, fs.Delete(t.Context(), "legacy"))

	ctx := WithFileServicePolicy(t.Context(), ReportDeleteErrors)
	require.ErrorIs(t, fs.Delete(ctx, "denied", "missing"), os.ErrPermission)
	require.Len(t, conn.failures, 1, "a failed key must not prevent the remaining deletes")
	require.NoError(t, fs.Delete(ctx, "missing"))
	require.Empty(t, conn.failures)
}

func TestHDFS(t *testing.T) {
	type Case struct {
		Addr string
		User string
		Path string
	}

	addr := getHDFSTestAddr(t)

	cases := []Case{
		{
			Addr: addr,
			User: "root",
			Path: "user/root/mo-test/",
		},
		{
			Addr: addr,
			User: "runner",
			Path: "user/runner/mo-test/",
		},
	}

	for _, kase := range cases {
		t.Run(kase.Addr, func(t *testing.T) {
			_, err := NewHDFS(
				context.Background(),
				ObjectStorageArguments{
					Endpoint: kase.Addr,
					User:     kase.User,
					Bucket:   kase.Path,
				},
				nil,
			)
			if err != nil {
				t.Skip(err.Error())
			}

			// test object storage
			testObjectStorage(
				t,
				"HDFS",
				func(t *testing.T) *HDFS {
					fs, err := NewHDFS(
						context.Background(),
						ObjectStorageArguments{
							Endpoint: strings.TrimPrefix(kase.Addr, "hdfs://"),
							User:     kase.User,
							Bucket:   kase.Path,
						},
						nil,
					)
					if err != nil {
						t.Fatal(err)
					}
					return fs
				},
			)

			// test fileservice
			testFileService(t, 0, func(name string) FileService {
				fs, err := NewS3FS(
					context.Background(),
					ObjectStorageArguments{
						Name:      name,
						Endpoint:  kase.Addr,
						User:      kase.User,
						Bucket:    kase.Path,
						KeyPrefix: fmt.Sprintf("%v", rand.Int64()),
					},
					DisabledCacheConfig,
					nil,
					false,
					true,
				)
				if err != nil {
					t.Fatal(err)
				}
				return fs
			})

			// test GetForETL
			endpoint := kase.Addr + "?user=" + kase.User
			_, _, err = GetForETL(
				WithSQLFileAccess(context.Background(), "sys", "moadmin"),
				nil,
				"hdfs,is-hdfs=true,endpoint="+endpoint+",bucket="+kase.Path+":/foo/bar/baz",
			)
			if err != nil {
				t.Fatal(err)
			}

			// bad path
			_, err = NewHDFS(
				context.Background(),
				ObjectStorageArguments{
					Endpoint: kase.Addr,
					User:     kase.User,
					Bucket:   "..:..",
				},
				nil,
			)
			if err == nil {
				t.Fatal("should fail")
			}

		})
	}

}

func getHDFSTestAddr(t *testing.T) string {
	t.Helper()

	addr := os.Getenv(hdfsNamenodeAddrEnv)
	if addr == "" {
		addr = hdfsDefaultNamenodeAddr
	}

	if !strings.HasPrefix(addr, "hdfs://") {
		addr = "hdfs://" + addr
	}

	u, err := url.Parse(addr)
	if err != nil {
		t.Fatalf("invalid %s: %v", hdfsNamenodeAddrEnv, err)
	}
	if u.Host == "" {
		t.Fatalf("invalid %s: missing namenode host", hdfsNamenodeAddrEnv)
	}

	conn, err := net.DialTimeout("tcp", u.Host, hdfsNamenodeDialTimeout)
	if err != nil {
		t.Skipf("HDFS namenode %q is unavailable: %v", u.Host, err)
	}
	if conn != nil {
		_ = conn.Close()
	}

	return addr
}
