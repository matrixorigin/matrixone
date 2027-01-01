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

package proxy

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pluginpb "github.com/matrixorigin/matrixone/pkg/pb/plugin"
	"github.com/stretchr/testify/require"
)

type computeGroupFixture struct {
	hc *mockHAKeeperClient
	mc clusterservice.MOCluster
	re *rebalancer
	ru *router
}

// newComputeGroupFixture starts a proxy router over these CNs:
// plain has no group, a1 and a2 are group g of acc1, b1 is group g of acc2, and
// s1 is the shared group s.
func newComputeGroupFixture(t *testing.T) *computeGroupFixture {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	st := stopper.NewStopper("test-proxy", stopper.WithLogger(rt.Logger().RawLogger()))
	t.Cleanup(st.Stop)
	f := &computeGroupFixture{hc: &mockHAKeeperClient{}}
	f.setGroup("plain", "", "")
	f.setGroup("a1", "acc1", "g")
	f.setGroup("a2", "acc1", "g")
	f.setGroup("b1", "acc2", "g")
	f.setGroup("s1", "", "s")
	mc := clusterservice.NewMOCluster("", f.hc, time.Hour)
	t.Cleanup(mc.Close)
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	mc.ForceRefresh(true)
	f.mc = mc
	f.re = testRebalancer(t, st, rt.Logger(), mc)
	f.ru = newRouter(mc, f.re, newMockSQLWorker(), true).(*router)
	return f
}

func (f *computeGroupFixture) setGroup(id, account, group string) {
	f.hc.updateCN(id, id+"-addr", nil)
	f.hc.Lock()
	defer f.hc.Unlock()
	for i := range f.hc.value.CNStores {
		if cn := &f.hc.value.CNStores[i]; cn.UUID == id {
			cn.ComputeGroup, cn.ComputeGroupAccount = group, account
		}
	}
}

func (f *computeGroupFixture) setState(t *testing.T, state metadata.WorkState, ids ...string) {
	f.hc.Lock()
	for i := range f.hc.value.CNStores {
		for _, id := range ids {
			if f.hc.value.CNStores[i].UUID == id {
				f.hc.value.CNStores[i].WorkState = state
			}
		}
	}
	f.hc.Unlock()
	f.mc.ForceRefresh(true)
}

func groupClient(t *testing.T, account, group string) clientInfo {
	labels := map[string]string{}
	if group != "" {
		labels[clusterservice.ComputeGroupKey] = group
	}
	c := clientInfo{labelInfo: newLabelInfo(Tenant(account), labels), username: "u"}
	var err error
	c.hash, err = c.getHash()
	require.NoError(t, err)
	return c
}

func candidateIDs(cns []*CNServer) []string {
	ids := make([]string, 0, len(cns))
	for _, cn := range cns {
		ids = append(ids, cn.uuid)
	}
	return ids
}

func TestComputeGroupRouting(t *testing.T) {
	f := newComputeGroupFixture(t)
	for _, tc := range []struct {
		account, group string
		want           []string
	}{
		{"acc1", "", []string{"plain"}},
		{"acc1", "g", []string{"a1", "a2"}},
		{"acc1", "G", []string{"a1", "a2"}},
		{"acc2", "g", []string{"b1"}},
		{"acc3", "s", []string{"s1"}},
		{"sys", "s", []string{"s1"}},
		{"sys", "", []string{"plain"}},
	} {
		c := groupClient(t, tc.account, tc.group)
		require.ElementsMatch(t, tc.want, candidateIDs(f.ru.routeCandidates("", c, nil)), "%+v", tc)
		cn, err := f.ru.Route(t.Context(), "", c, nil)
		require.NoError(t, err)
		require.Contains(t, tc.want, cn.uuid)
	}

	// Another account's group looks the same as a group that does not exist.
	for _, c := range []clientInfo{groupClient(t, "acc3", "g"), groupClient(t, "acc1", "x"), groupClient(t, "sys", "g")} {
		err := f.ru.resolveComputeGroup(t.Context(), &c)
		require.ErrorContains(t, err, "compute group '"+c.ComputeGroup+
			"' does not exist or is not available to account '"+string(c.Tenant)+"'")
		require.Equal(t, codeAuthFailed, getErrorCode(err))
	}

	// The account's own group hides the shared one, even while it cannot serve.
	f.setGroup("s1", "", "g")
	f.setState(t, metadata.WorkState_Draining, "a1", "a2")
	_, err := f.ru.Route(t.Context(), "", groupClient(t, "acc1", "g"), nil)
	require.ErrorIs(t, err, noCNServerErr)
	cn, err := f.ru.Route(t.Context(), "", groupClient(t, "acc3", "g"), nil)
	require.NoError(t, err)
	require.Equal(t, "s1", cn.uuid)

	// A group whose only CN is starting or stopping still exists. The CN is
	// registered, but not admitted for routing.
	f.hc.Lock()
	f.hc.value.ViewMetadataAdmission = &logpb.ViewMetadataAdmission{Enabled: true}
	for i := range f.hc.value.CNStores {
		f.hc.value.CNStores[i].ViewMetadataAdmissionReady = f.hc.value.CNStores[i].UUID != "b1"
	}
	f.hc.Unlock()
	f.mc.ForceRefresh(true)
	_, err = f.ru.Route(t.Context(), "", groupClient(t, "acc2", "g"), nil)
	require.ErrorIs(t, err, noCNServerErr)

	// The final fallback of root does not take a CN with a group.
	f.setState(t, metadata.WorkState_Draining, "plain")
	root := groupClient(t, "sys", "")
	root.username = "root"
	_, err = f.ru.Route(t.Context(), "", root, nil)
	require.ErrorIs(t, err, noCNServerErr)
}

func TestComputeGroupTransferAndCachedConnection(t *testing.T) {
	f := newComputeGroupFixture(t)
	c := groupClient(t, "acc1", "g")
	require.NotEqual(t, groupClient(t, "acc1", "").hash, c.hash)
	require.True(t, f.ru.CanReuseCachedCN(&CNServer{uuid: "a1"}, c))
	for _, id := range []string{"plain", "b1", "s1"} {
		require.False(t, f.ru.CanReuseCachedCN(&CNServer{uuid: id}, c), id)
	}
	require.False(t, f.ru.CanReuseCachedCN(&CNServer{uuid: "a1"}, groupClient(t, "acc1", "")))

	f.setState(t, metadata.WorkState_Draining, "a1")
	source := transferSource{addr: "a1-addr", typ: transferByScaling}
	cn, err := f.ru.routeForTransfer(t.Context(), c, source, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "a2", cn.uuid)
	// A plugin cannot move the connection out of its group.
	outside := &metadata.CNService{ServiceID: "plain", SQLAddress: "plain-addr"}
	cn, err = f.ru.routeForTransfer(t.Context(), c, source, nil, outside)
	require.NoError(t, err)
	require.Equal(t, "a2", cn.uuid)

	f.setState(t, metadata.WorkState_Draining, "a2")
	_, err = f.ru.routeForTransfer(t.Context(), c, source, nil, nil)
	require.Error(t, err)
}

// loginRouter stops a login after the choice of the group.
type loginRouter struct{ *router }

func (loginRouter) Route(context.Context, string, clientInfo, func(string) bool) (*CNServer, error) {
	return nil, noCNServerErr
}

// A connection uses a shared group. Then its account gets its own group with the
// same name, which only new connections use.
func TestComputeGroupOfConnectionIsFixed(t *testing.T) {
	f := newComputeGroupFixture(t)
	login := func(r Router) clientInfo {
		c := &clientConn{ctx: t.Context(), log: runtime.DefaultRuntime().Logger(), router: r, clientInfo: groupClient(t, "acc1", "s")}
		_, err := c.connectToBackendContext(t.Context(), transferSource{})
		require.ErrorIs(t, err, noCNServerErr)
		return c.clientInfo
	}
	established := login(loginRouter{f.ru})
	require.Equal(t, established.Group, login(newPluginRouter("", loginRouter{f.ru}, &mockPlugin{
		mockRecommendCNFn: func(context.Context, clientInfo) (*pluginpb.Recommendation, error) {
			return &pluginpb.Recommendation{Action: pluginpb.Bypass}, nil
		}})).Group)

	tun := newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), newCounterSet())
	t.Cleanup(func() { _ = tun.Close() })
	f.re.connManager.connect(&CNServer{uuid: "s1", addr: "s1-addr", reqLabel: established.labelInfo, hash: established.hash}, tun)
	f.setGroup("s2", "", "s")
	f.setGroup("own", "acc1", "s")
	f.mc.ForceRefresh(true)

	later := login(loginRouter{f.ru})
	require.Equal(t, clusterservice.ComputeGroup{Account: "acc1", Name: "s"}, *later.Group)
	require.NotEqual(t, established.hash, later.hash)
	require.Equal(t, []string{"own"}, candidateIDs(f.ru.routeCandidates("", later, nil)))
	require.False(t, f.ru.CanReuseCachedCN(&CNServer{uuid: "s1"}, later))

	require.ElementsMatch(t, []string{"s1", "s2"}, candidateIDs(f.ru.routeCandidates("", established, nil)))
	require.True(t, f.ru.CanReuseCachedCN(&CNServer{uuid: "s1"}, established))
	// Its CN is still right, so nothing moves the connection away.
	require.Empty(t, f.re.collectRebalanceRequests(t.Context(), established.hash, f.re.startRebalancePass()))
	_, err := f.ru.routeForTransfer(t.Context(), established, transferSource{addr: "s1-addr", typ: transferByEvacuation}, nil, nil)
	require.Error(t, err)
	// It can only move to the other shared CN, also if a plugin wants another one.
	own := &metadata.CNService{ServiceID: "own", SQLAddress: "own-addr"}
	for _, recommended := range []*metadata.CNService{nil, own} {
		cn, err := f.ru.routeForTransfer(t.Context(), established, transferSource{addr: "s1-addr", typ: transferByRebalance}, nil, recommended)
		require.NoError(t, err)
		require.Equal(t, "s2", cn.uuid)
		require.Equal(t, established.hash, cn.hash)
	}
	f.setState(t, metadata.WorkState_Draining, "s1")
	scaling := transferSource{addr: "s1-addr", typ: transferByScaling}
	cn, err := f.ru.routeForTransfer(t.Context(), established, scaling, nil, own)
	require.NoError(t, err)
	require.Equal(t, "s2", cn.uuid)
	f.setState(t, metadata.WorkState_Draining, "s2")
	_, err = f.ru.routeForTransfer(t.Context(), established, scaling, nil, own)
	require.ErrorIs(t, err, noCNServerErr)
}

func TestComputeGroupPlugin(t *testing.T) {
	f := newComputeGroupFixture(t)
	pick := "a1"
	pr := newPluginRouter("", f.ru, &mockPlugin{mockRecommendCNFn: func(context.Context, clientInfo) (*pluginpb.Recommendation, error) {
		return &pluginpb.Recommendation{Action: pluginpb.Select,
			CN: &metadata.CNService{ServiceID: pick, SQLAddress: pick + "-addr"}}, nil
	}})
	cn, err := pr.Route(t.Context(), "", groupClient(t, "acc1", "g"), nil)
	require.NoError(t, err)
	require.Equal(t, "a1", cn.uuid)
	cn, err = pr.Route(t.Context(), "", groupClient(t, "acc2", "g"), nil)
	require.NoError(t, err)
	require.Equal(t, "b1", cn.uuid)
	cn, err = pr.Route(t.Context(), "", groupClient(t, "acc1", ""), nil)
	require.NoError(t, err)
	require.Equal(t, "plain", cn.uuid)
}

func TestComputeGroupRebalance(t *testing.T) {
	f := newComputeGroupFixture(t)
	pass := f.re.startRebalancePass()
	ids := func(l labelInfo) (got []string) {
		require.NoError(t, l.visitCNs(t.Context(), f.mc, pass.candidates, &pass.matcher, "", func(cn *metadata.CNService) {
			got = append(got, cn.ServiceID)
		}))
		return
	}
	require.ElementsMatch(t, []string{"a1", "a2"}, ids(groupClient(t, "acc1", "g").labelInfo))
	require.Equal(t, []string{"plain"}, ids(groupClient(t, "acc1", "").labelInfo))

	// All connections of the group are on a1. Only a2 can take some of them.
	c := groupClient(t, "acc1", "g")
	source := &CNServer{uuid: "a1", addr: "a1-addr", reqLabel: c.labelInfo, hash: c.hash}
	for range 4 {
		tun := newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), newCounterSet())
		t.Cleanup(func() { _ = tun.Close() })
		f.re.connManager.connect(source, tun)
	}
	require.NotEmpty(t, f.re.collectRebalanceRequests(t.Context(), c.hash, f.re.startRebalancePass()))
	f.setState(t, metadata.WorkState_Draining, "a2")
	require.Empty(t, f.re.collectRebalanceRequests(t.Context(), c.hash, f.re.startRebalancePass()))
}

func TestComputeGroupFromClient(t *testing.T) {
	var c clientInfo
	require.NoError(t, c.parse("acc1:u?compute_group=G,k=v"))
	l := newLabelInfo(c.Tenant, c.Labels)
	require.Equal(t, "g", l.ComputeGroup)
	require.Equal(t, map[string]string{"k": "v"}, l.Labels)
	require.NotContains(t, l.allLabels(), clusterservice.ComputeGroupKey)
	require.NoError(t, l.setComputeGroup(map[string]string{clusterservice.ComputeGroupKey: "g"}))
	require.ErrorContains(t, l.setComputeGroup(map[string]string{clusterservice.ComputeGroupKey: "h"}), "different compute groups")

	l = newLabelInfo("acc1", nil)
	require.NoError(t, l.setComputeGroup(nil))
	require.Empty(t, l.ComputeGroup)
	require.NoError(t, l.setComputeGroup(map[string]string{clusterservice.ComputeGroupKey: "H"}))
	require.Equal(t, "h", l.ComputeGroup)
}
