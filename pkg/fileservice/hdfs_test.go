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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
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
				context.Background(),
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

type hdfsDeleteTestClient struct {
	hdfsFileClient
	files     map[string]bool
	removeErr error
	skip      string
	removed   []string
}

func (c *hdfsDeleteTestClient) Remove(name string) error {
	c.removed = append(c.removed, name)
	switch {
	case !c.files[name]:
		return &os.PathError{Op: "remove", Path: name, Err: os.ErrNotExist}
	case name == "/root/fail" && c.removeErr != nil:
		return c.removeErr
	case name != c.skip:
		delete(c.files, name)
	}
	return nil
}

func (c *hdfsDeleteTestClient) Stat(name string) (os.FileInfo, error) {
	if !c.files[name] {
		return nil, &os.PathError{Op: "stat", Path: name, Err: os.ErrNotExist}
	}
	return nil, nil
}

func TestHDFSDeletePropagatesFailedRemovals(t *testing.T) {
	removeErr := errors.New("injected NameNode delete failure")
	client := &hdfsDeleteTestClient{
		files:     map[string]bool{"/root/fail": true, "/root/success": true},
		removeErr: removeErr,
	}
	h := &HDFS{rootPath: "/root", client: client}
	require.ErrorIs(t, h.Delete(t.Context(), "absent", "fail", "success"), removeErr)
	require.Equal(t, []string{"/root/absent", "/root/fail", "/root/success"}, client.removed)
	require.Equal(t, map[string]bool{"/root/fail": true}, client.files)
	client.removeErr = nil
	require.NoError(t, h.Delete(t.Context(), "absent", "fail", "success"))
	require.Empty(t, client.files)
}

func TestHDFSDeleteRequiresAbsenceAfterSDKSuccess(t *testing.T) {
	client := &hdfsDeleteTestClient{
		files: map[string]bool{"/root/file": true},
		skip:  "/root/file",
	}
	h := &HDFS{rootPath: "/root", client: client}
	require.ErrorContains(t, h.Delete(t.Context(), "file"), "HDFS file still exists")
	require.True(t, client.files["/root/file"])
	client.skip = ""
	require.NoError(t, h.Delete(t.Context(), "file"))
	require.Empty(t, client.files)
}

func TestHDFSCleanupDeadlineKeepsSharedClientForExists(t *testing.T) {
	shared := &hdfsDeleteTestClient{files: map[string]bool{"/root/spill": true}}
	var dials int
	client := &HDFS{
		rootPath: "/root",
		client:   shared,
		clientOptions: &hdfs.ClientOptions{
			Addresses: []string{"namenode:8020"},
			User:      "mo",
			NamenodeDialFunc: func(context.Context, string, string) (net.Conn, error) {
				dials++
				return nil, errors.New("unexpected NameNode connection")
			},
		},
	}
	ctx := WithHDFSOperationDeadline(t.Context())
	exists, err := client.Exists(ctx, "spill")
	require.Equal(t, 0, dials)
	require.NoError(t, err)
	require.True(t, exists)
}

func TestHDFSDeleteCancelsInFlightNameNodeRPC(t *testing.T) {
	clientConn, nameNode := net.Pipe()
	t.Cleanup(func() { _ = clientConn.Close() })
	t.Cleanup(func() { _ = nameNode.Close() })
	// Leave the RPC unanswered after receiving the handshake and request.
	requestRead := make(chan error, 1)
	go func() {
		_, err := io.CopyN(io.Discard, nameNode, 7) // Hadoop RPC handshake header
		for range 2 {
			if err != nil {
				break
			}
			var length uint32
			if err = binary.Read(nameNode, binary.BigEndian, &length); err == nil {
				_, err = io.CopyN(io.Discard, nameNode, int64(length))
			}
		}
		requestRead <- err
	}()
	var dials atomic.Int32
	client := &HDFS{
		rootPath: "/root",
		clientOptions: &hdfs.ClientOptions{
			Addresses: []string{"namenode:8020"},
			User:      "mo",
			NamenodeDialFunc: func(context.Context, string, string) (net.Conn, error) {
				if dials.Add(1) == 1 {
					return nil, os.ErrDeadlineExceeded
				}
				return clientConn, nil
			},
		},
	}
	guard, stop := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(stop)
	ctx, cancel := context.WithCancel(WithHDFSOperationDeadline(t.Context()))
	t.Cleanup(cancel)
	result := make(chan error, 1)
	go func() { result <- client.Delete(ctx, "spill") }()
	select {
	case err := <-requestRead:
		require.NoError(t, err)
	case err := <-result:
		t.Fatalf("delete failed before retrying the NameNode connection: %v", err)
	case <-guard.Done():
		t.Fatal("NameNode did not receive the delete operation")
	}
	require.Equal(t, int32(2), dials.Load())
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-guard.Done():
		t.Fatal("delete still waits for a NameNode response after cancellation")
	}
}
