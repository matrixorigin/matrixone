// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ctl

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// vecCtlQueryClient answers the vector-index-cache ctl commands with fixed per-CN values, and can
// be told to fail a specific address to exercise the best-effort / fail-on-first branches.
type vecCtlQueryClient struct {
	failAddr string
}

func (c *vecCtlQueryClient) ServiceID() string { return "" }
func (c *vecCtlQueryClient) NewRequest(m query.CmdMethod) *query.Request {
	return &query.Request{CmdMethod: m}
}
func (c *vecCtlQueryClient) SendMessage(_ context.Context, addr string, req *query.Request) (*query.Response, error) {
	if addr == c.failAddr {
		return nil, moerr.NewInternalErrorNoCtx("send failed to " + addr)
	}
	switch req.CmdMethod {
	case query.CmdMethod_SetVectorIndexFreshnessInterval:
		return &query.Response{SetVectorIndexFreshnessInterval: query.SetVectorIndexFreshnessIntervalResponse{
			IntervalNs: req.SetVectorIndexFreshnessInterval.IntervalNs}}, nil

	}
	return nil, moerr.NewInternalErrorNoCtx("unexpected query method")
}
func (c *vecCtlQueryClient) Release(*query.Response) {}
func (c *vecCtlQueryClient) Close() error            { return nil }

func vecCtlProc(t *testing.T, rt runtime.Runtime, qc *vecCtlQueryClient) *process.Process {
	cluster := clusterservice.NewMOCluster("", nil, time.Hour,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{
			{ServiceID: "cn1", QueryAddress: "addr1"},
			{ServiceID: "cn2", QueryAddress: "addr2"},
		}, nil))
	t.Cleanup(cluster.Close)
	rt.SetGlobalVariables(runtime.ClusterService, cluster)
	proc := &process.Process{Base: &process.BaseProcess{QueryClient: qc}}
	proc.Ctx = context.Background()
	proc.ReplaceTopCtx(defines.AttachAccount(proc.Ctx, catalog.System_Account, catalog.System_User, catalog.System_Role))
	return proc
}

func TestHandleSetVectorIndexFreshnessInterval(t *testing.T) {
	runtime.RunTest("", func(rt runtime.Runtime) {
		proc := vecCtlProc(t, rt, &vecCtlQueryClient{})

		// Applies on both CNs.
		ret, err := handleSetVectorIndexFreshnessInterval(proc, cn, "2s", nil)
		require.NoError(t, err)
		require.Equal(t, SetVectorIndexFreshnessIntervalMethod, ret.Method)
		require.Contains(t, ret.Data.(string), "applied=[addr1:2000000000, addr2:2000000000]")

		// 0 restores default; negative normalized to 0.
		ret, err = handleSetVectorIndexFreshnessInterval(proc, cn, "0", nil)
		require.NoError(t, err)
		require.Contains(t, ret.Data.(string), "addr1:0")

		// Best-effort: one CN fails -> still applied on the other, reported in failed=[...].
		proc2 := vecCtlProc(t, rt, &vecCtlQueryClient{failAddr: "addr2"})
		ret, err = handleSetVectorIndexFreshnessInterval(proc2, cn, "1s", nil)
		require.NoError(t, err)
		require.Contains(t, ret.Data.(string), "applied=[addr1:1000000000]")
		require.Contains(t, ret.Data.(string), "failed=[addr2")

		// Errors: bad duration, wrong service.
		_, err = handleSetVectorIndexFreshnessInterval(proc, cn, "bogus", nil)
		require.Error(t, err)
		_, err = handleSetVectorIndexFreshnessInterval(proc, tn, "1s", nil)
		require.Error(t, err)
	})
}

func TestHandleSetVectorIndexFreshnessIntervalRejectsTinyInterval(t *testing.T) {
	runtime.RunTest("", func(rt runtime.Runtime) {
		proc := vecCtlProc(t, rt, &vecCtlQueryClient{})
		_, err := handleSetVectorIndexFreshnessInterval(proc, cn, "1ns", nil)
		require.Error(t, err)
		_, err = handleSetVectorIndexFreshnessInterval(proc, cn, "999ms", nil)
		require.Error(t, err)
		_, err = handleSetVectorIndexFreshnessInterval(proc, cn, "1s", nil)
		require.NoError(t, err)
		_, err = handleSetVectorIndexFreshnessInterval(proc, cn, "0", nil)
		require.NoError(t, err)
	})
}

func TestVectorIndexFreshnessRequiresSysAdmin(t *testing.T) {
	runtime.RunTest("", func(rt runtime.Runtime) {
		proc := vecCtlProc(t, rt, &vecCtlQueryClient{})
		for _, ctx := range []context.Context{
			context.Background(),
			defines.AttachAccount(context.Background(), 42, 1, catalog.System_Role),
			defines.AttachAccount(context.Background(), catalog.System_Account, catalog.System_User, 2),
		} {
			proc.ReplaceTopCtx(ctx)
			_, err := handleSetVectorIndexFreshnessInterval(proc, cn, "1s", nil)
			require.Error(t, err)
		}
	})
}
