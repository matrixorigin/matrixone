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

package cnservice

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/stretchr/testify/require"
)

func TestQueryShutdownCancelsDecodedRPC(t *testing.T) {
	sid := t.Name()
	moruntime.SetupServiceBasedRuntime(sid, moruntime.DefaultRuntime())
	moruntime.ServiceRuntime(sid).SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	s := &service{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	server, err := queryservice.NewQueryService(sid, address, morpc.Config{
		CodecOptions: []morpc.CodecOption{morpc.WithCodecDecodeContext(s.queryShutdownContext())},
	})
	require.NoError(t, err)
	s.queryService = server
	started, canceled := make(chan struct{}), make(chan struct{})
	s.addQueryCommandHandler(query.CmdMethod_SyncCommit, func(ctx context.Context, _ *query.Request, _ *query.Response, _ *morpc.Buffer) error {
		close(started)
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	})
	require.NoError(t, server.Start())
	t.Cleanup(func() { require.NoError(t, s.closeQueryService()) })
	client, err := qclient.NewQueryClient(sid, morpc.Config{})
	require.NoError(t, err)
	defer client.Close()

	requestCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	requestDone := make(chan struct{})
	go func() {
		defer close(requestDone)
		response, _ := client.SendMessage(requestCtx, address, client.NewRequest(query.CmdMethod_SyncCommit))
		if response != nil {
			client.Release(response)
		}
	}()
	select {
	case <-started:
	case <-requestCtx.Done():
		t.Fatal("RPC handler did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- s.closeQueryService() }()
	select {
	case <-canceled:
	case <-requestCtx.Done():
		t.Fatal("server shutdown did not cancel the decoded RPC")
	}
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-requestCtx.Done():
		t.Fatal("query service did not close")
	}
	<-requestDone
}
