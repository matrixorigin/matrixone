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

package datalink

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestNamedHDFSReadCancellationKeepsServiceUsable(t *testing.T) {
	const wait = 5 * time.Second
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer listener.Close()
	accept := func() net.Conn {
		t.Helper()
		require.NoError(t, listener.SetDeadline(time.Now().Add(wait)))
		peer, err := listener.Accept()
		require.NoError(t, err)
		return peer
	}
	waitRequest := func(peer net.Conn, path string) {
		t.Helper()
		require.NoError(t, peer.SetReadDeadline(time.Now().Add(wait)))
		var request [4096]byte
		n := 0
		for !bytes.Contains(request[:n], []byte(path)) {
			require.Less(t, n, len(request))
			read, err := peer.Read(request[n:])
			require.NoError(t, err)
			n += read
		}
		require.Contains(t, string(request[:n]), "getFileInfo")
	}

	fs, err := fileservice.NewS3FS(t.Context(), fileservice.ObjectStorageArguments{
		Name: "shared", Endpoint: "hdfs://" + listener.Addr().String(),
		Bucket: "/", NoBucketValidation: true,
	}, fileservice.DisabledCacheConfig, nil, true, false)
	require.NoError(t, err)
	defer fs.Close(context.Background())
	shared := accept()
	defer shared.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	proc := &process.Process{Base: &process.BaseProcess{FileService: fs,
		SessionInfo: process.SessionInfo{Account: "sys", Role: "moadmin"}}}
	proc.ReplaceTopCtx(ctx)
	proc.BuildPipelineContext(ctx)
	dl, err := NewDatalink("file://shared:/blocked?offset=1&size=3", proc)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { _, err := dl.GetBytes(proc); done <- err }()
	query := accept()
	defer query.Close()
	waitRequest(query, "/blocked")
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(wait):
		t.Fatal("query still waiting for the NameNode after cancellation")
	}
	// Returning to the SQL caller alone would leave the RPC behind.
	_, err = io.Copy(io.Discard, query)
	require.NoError(t, err, "the canceled query must close its socket")

	// A new request must still reach the original connection.
	statCtx, stopStat := context.WithCancel(t.Context())
	defer stopStat()
	go func() { _, err := fs.StatFile(statCtx, "other"); done <- err }()
	waitRequest(shared, "/other")
	stopStat() // Stop retries before shutting down the shared connection.
	closeCtx, cancelClose := context.WithTimeout(t.Context(), wait)
	defer cancelClose()
	fs.Close(closeCtx)
	require.NoError(t, closeCtx.Err())
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(wait):
		t.Fatal("shared RPC did not exit on shutdown")
	}
}
