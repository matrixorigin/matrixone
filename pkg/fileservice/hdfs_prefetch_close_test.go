// Copyright 2026 Matrix Origin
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
	"net"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func TestHDFSPrefetchCloseUnblocksPendingRPC(t *testing.T) {
	const wait = 5 * time.Second
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer listener.Close()

	setup, cancelSetup := context.WithCancel(t.Context())
	fs, err := NewS3FS(setup, ObjectStorageArguments{
		Name: "hdfs", Endpoint: "hdfs://" + listener.Addr().String(),
		Bucket: "/", NoBucketValidation: true,
	}, CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](1 << 20),
		MemoryCapacity: ptrTo[toml.ByteSize](DisableCacheCapacity),
	}, nil, false, false)
	cancelSetup() // The service must outlive its constructor context.
	require.NoError(t, err)
	defer fs.Close(context.Background())
	fs.SetAsyncUpdate(false)

	require.NoError(t, listener.SetDeadline(time.Now().Add(wait)))
	peer, err := listener.Accept()
	require.NoError(t, err)
	defer peer.Close()
	done := make(chan error, 1)
	go func() { done <- fs.PrefetchFile(t.Context(), "blocked") }()

	// Read through the handshake and observe the actual Open request.
	// Withhold the reply so only shutdown can release the RPC.
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(wait)))
	var request [4096]byte
	n := 0
	for !bytes.Contains(request[:n], []byte("/blocked")) {
		require.Less(t, n, len(request))
		read, err := peer.Read(request[n:])
		require.NoError(t, err)
		n += read
	}
	require.Contains(t, string(request[:n]), "getFileInfo")

	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	fs.Close(ctx)
	require.NoError(t, ctx.Err(), "Close timed out waiting for HDFS")
	select {
	case err := <-done:
		require.Error(t, err)
	case <-ctx.Done():
		t.Fatal("prefetch did not exit after Close")
	}
}

func TestHDFSCloseInterruptsDataNode(t *testing.T) {
	const timeout = 5 * time.Second
	peer, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer peer.Close()
	addr := peer.Addr().String()
	h, err := NewHDFS(t.Context(), ObjectStorageArguments{
		Endpoint: "hdfs://" + addr, NoBucketValidation: true,
	}, nil)
	require.NoError(t, err)
	defer h.Close(context.Background())

	// The SDK opens a separate data connection, using a background
	// context. Its Client.Close only shuts down the metadata connection.
	conn, err := h.options.DatanodeDialFunc(context.Background(), "tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(timeout)))
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	require.NoError(t, h.Close(ctx))
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, net.ErrClosed)
}
