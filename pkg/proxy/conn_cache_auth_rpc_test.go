// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
)

type authRPCConn struct {
	net.Conn
	remote net.Addr
}

func (c *authRPCConn) RemoteAddr() net.Addr { return c.remote }

func TestConnCacheAuthRejectedOverRPCStopsWithoutDraining(t *testing.T) {
	for _, tc := range []struct {
		name            string
		handlerErr      bool
		requestRejected bool
	}{
		{name: "response flags"},
		{name: "error with response flags", handlerErr: true},
		{name: "request rejection response flags", requestRejected: true},
		{name: "error with request rejection response flags", handlerErr: true, requestRejected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testConnCacheAuthRejectedOverRPCStopsWithoutDraining(t, tc.handlerErr, tc.requestRejected)
		})
	}
}

func testConnCacheAuthRejectedOverRPCStopsWithoutDraining(t *testing.T, handlerErr, requestRejected bool) {
	defer leaktest.AfterTest(t)()
	sid := fmt.Sprintf("auth-rpc-%d", time.Now().UnixNano())
	rt := runtime.NewRuntime(metadata.ServiceType_PROXY, sid, logutil.GetGlobalLogger())
	runtime.SetupServiceBasedRuntime(sid, rt)
	defer runtime.RemoveServiceBasedRuntime(sid, rt)
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)

	address := fmt.Sprintf("unix:///tmp/cn-%d-auth.sock", time.Now().UnixNano())
	require.NoError(t, os.RemoveAll(address[7:]))
	cnServiceID := fmt.Sprintf("auth-cn-%d", time.Now().UnixNano())
	cn := metadata.CNService{
		ServiceID:    cnServiceID,
		SQLAddress:   "127.0.0.1:9000",
		QueryAddress: address,
	}
	cluster := clusterservice.NewMOCluster(
		sid,
		nil,
		0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{cn}, nil),
	)
	defer cluster.Close()
	rt.SetGlobalVariables(runtime.ClusterService, cluster)
	runtime.SetupServiceBasedRuntime(cnServiceID, rt)
	defer runtime.RemoveServiceBasedRuntime(cnServiceID, rt)

	qs, err := queryservice.NewQueryService(cnServiceID, address, morpc.Config{})
	require.NoError(t, err)
	qt, err := qclient.NewQueryClient(cnServiceID, morpc.Config{})
	require.NoError(t, err)

	var authCalls atomic.Int32
	qs.AddHandleFunc(pb.CmdMethod_RefreshSessionAuth, func(
		ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer,
	) error {
		authCalls.Add(1)
		if req.RefreshSessionAuthRequest == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		resp.RefreshSessionAuthResponse = &pb.RefreshSessionAuthResponse{
			Success:              false,
			AuthenticationFailed: !requestRejected,
			RequestRejected:      requestRejected,
		}
		if handlerErr {
			// Match a main CN handler, which returns the authentication error
			// together with the response flags.
			return moerr.NewInternalError(ctx, "cached session authentication rejected")
		}
		return nil
	}, false)
	require.NoError(t, qs.Start())
	defer func() { require.NoError(t, qs.Close()) }()
	defer func() { require.NoError(t, qt.Close()) }()

	cache := newConnCache(
		context.Background(),
		sid,
		rt.Logger(),
		withQueryClient(qt),
		withResetSessionFunc(func(context.Context, ServerConn) error { return nil }),
		withMaxNumTotal(4),
		withMaxNumPerTenant(4),
		withConnTimeout(time.Hour),
	)
	defer func() { require.NoError(t, cache.Close()) }()

	first := newMockServerConn(&authRPCConn{
		Conn:   mustPipe(t),
		remote: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 9000},
	})
	second := newMockServerConn(&authRPCConn{
		Conn:   mustPipe(t),
		remote: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 9000},
	})
	client := cacheTestClient()
	require.True(t, cache.Push(context.Background(), "auth-rpc", first, false, client))
	require.True(t, cache.Push(context.Background(), "auth-rpc", second, false, client))
	require.Equal(t, 2, cache.Count())

	popCtx, popCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer popCancel()
	require.Nil(t, cache.Pop(
		popCtx, "auth-rpc", 7, []byte("salt"), []byte("auth"), client))
	require.Equal(t, int32(1), authCalls.Load(),
		"an authentication rejection must stop after the first cached backend")
	require.Equal(t, 1, cache.Count(),
		"unchecked cached backends must remain available")
}

func mustPipe(t *testing.T) net.Conn {
	t.Helper()
	local, remote := net.Pipe()
	t.Cleanup(func() { _ = remote.Close() })
	return local
}
