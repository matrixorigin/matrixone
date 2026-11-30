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
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHDFSCloseUnblocksPendingRPC(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() { conn, _ := listener.Accept(); accepted <- conn }()
	setup, cancelSetup := context.WithCancel(t.Context())
	defer cancelSetup()
	fs, err := NewHDFS(setup, ObjectStorageArguments{Endpoint: "hdfs://" + listener.Addr().String(), NoBucketValidation: true}, nil)
	require.NoError(t, err)
	cancelSetup()
	peer := <-accepted
	require.NotNil(t, peer)
	defer peer.Close()
	// Drain the client's initial handshake, then observe the next RPC.
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(100*time.Millisecond)))
	_, _ = io.Copy(io.Discard, peer)
	require.NoError(t, peer.SetReadDeadline(time.Time{}))
	request := make(chan error, 1)
	go func() { _, err := peer.Read(make([]byte, 1)); request <- err }()
	result := make(chan error, 1)
	go func() {
		_, err := fs.client.Open("/blocked")
		result <- err
	}()
	select {
	case err := <-request:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("HDFS did not send the RPC")
	}
	// The fake NameNode never replies. Closing the service must close its
	// socket before waiting for the HDFS client's RPC mutex.
	done := make(chan error, 1)
	go func() { done <- fs.Close(t.Context()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("HDFS close blocked on the outstanding RPC")
	}
	select {
	case err := <-result:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("HDFS RPC did not exit after close")
	}
	require.NoError(t, fs.Close(context.Background()))
}
