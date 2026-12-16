// Copyright 2021 - 2022 Matrix Origin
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

package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lni/goutils/leaktest"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

const (
	supportMultiTN = false
)

func TestClusterStart(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	// initialize cluster
	c, err := NewCluster(ctx, t, DefaultOptions().WithRootDataDir(t.TempDir()))
	require.NoError(t, err)
	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())
}

func TestCNConfigRuntimeIsolation(t *testing.T) {
	defer leaktest.AfterTest(t)()

	primaryCheck := config.CNPrimaryCheck.Load()
	maxPrepared := frontend.MaxPrepareNumberInOneSession.Load()
	t.Cleanup(func() {
		config.CNPrimaryCheck.Store(primaryCheck)
		frontend.MaxPrepareNumberInOneSession.Store(maxPrepared)
	})

	opt := DefaultOptions().WithRootDataDir(t.TempDir()).WithCNServiceNum(2)
	c, err := NewCluster(context.Background(), t, opt)
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()

	cfgs := c.(*testCluster).cn.cfgs
	require.Len(t, cfgs, 2)
	require.NotEmpty(t, cfgs[0].UUID)
	require.NotEqual(t, cfgs[0].UUID, cfgs[1].UUID)
	first := moruntime.ServiceRuntime(cfgs[0].UUID)
	second := moruntime.ServiceRuntime(cfgs[1].UUID)
	require.NotNil(t, first)
	require.NotNil(t, second)
	require.NotSame(t, first, second)

	assertVariables := func(rt moruntime.Runtime, checkRC, reuse bool) {
		t.Helper()
		v, ok := rt.GetGlobalVariables(moruntime.EnableCheckInvalidRCErrors)
		require.True(t, ok)
		require.Equal(t, checkRC, v)
		v, ok = rt.GetGlobalVariables(moruntime.EnablePipelineStreamReuse)
		require.True(t, ok)
		require.Equal(t, reuse, v)
	}

	cfgs[0].Txn.EnableCheckRCInvalidError = true
	cfgs[0].Pipeline.DisableStreamReuse = true
	cfgs[1].Txn.EnableCheckRCInvalidError = false
	cfgs[1].Pipeline.DisableStreamReuse = false
	require.NoError(t, cfgs[0].Validate())
	require.NoError(t, cfgs[1].Validate())
	assertVariables(first, true, false)
	assertVariables(second, false, true)

	cfgs[0].Txn.EnableCheckRCInvalidError = false
	cfgs[0].Pipeline.DisableStreamReuse = true
	cfgs[1].Txn.EnableCheckRCInvalidError = true
	cfgs[1].Pipeline.DisableStreamReuse = false
	require.NoError(t, cfgs[1].Validate())
	require.NoError(t, cfgs[0].Validate())
	assertVariables(first, false, false)
	assertVariables(second, true, true)
}

func TestCloseBeforeStartRemovesRootDataDir(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rootDir := filepath.Join(t.TempDir(), "cluster-root")
	siblingDir := filepath.Join(rootDir, "unrelated")
	require.NoError(t, os.MkdirAll(siblingDir, 0755))
	c, err := NewCluster(context.Background(), t, DefaultOptions().WithRootDataDir(rootDir))
	require.NoError(t, err)
	clusterDir := filepath.Join(rootDir, c.(*testCluster).testID)
	_, err = os.Stat(clusterDir)
	require.NoError(t, err)

	require.NoError(t, c.Close())
	_, err = os.Stat(clusterDir)
	require.True(t, os.IsNotExist(err), "cluster UUID directory still exists: %v", err)
	_, err = os.Stat(siblingDir)
	require.NoError(t, err, "cluster cleanup removed unrelated data")
}

func TestCloseBeforeStartKeepsDataWhenRequested(t *testing.T) {
	rootDir := t.TempDir()
	opt := DefaultOptions().WithRootDataDir(rootDir).WithKeepData()
	c, err := NewCluster(context.Background(), t, opt)
	require.NoError(t, err)
	clusterDir := filepath.Join(rootDir, c.(*testCluster).testID)

	require.NoError(t, c.Close())
	_, err = os.Stat(clusterDir)
	require.NoError(t, err, "keepData should preserve the cluster UUID directory")
}

func TestNewClusterSubtestNameStaysInDataDir(t *testing.T) {
	rootDir := t.TempDir()
	require.True(t, t.Run("../../escaped", func(t *testing.T) {
		c, err := NewCluster(context.Background(), t, DefaultOptions().WithRootDataDir(rootDir))
		require.NoError(t, err)
		defer func() { require.NoError(t, c.Close()) }()

		cluster := c.(*testCluster)
		clusterDir := filepath.Join(rootDir, cluster.testID)
		rel, err := filepath.Rel(clusterDir, cluster.opt.rootDataDir)
		require.NoError(t, err)
		require.True(t, filepath.IsLocal(rel), "cluster data escaped its UUID directory: %q", rel)
	}))
}

func TestNewClusterOptionsReuseDoesNotDeleteOtherClusterData(t *testing.T) {
	for _, tc := range []struct {
		name       string
		keepSecond bool
	}{
		{name: "cleanup second cluster"},
		{name: "keep second cluster data", keepSecond: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rootDir := t.TempDir()
			first, err := NewCluster(context.Background(), t, DefaultOptions().WithRootDataDir(rootDir))
			require.NoError(t, err)
			defer func() { require.NoError(t, first.Close()) }()

			opt := first.Options()
			if tc.keepSecond {
				opt = opt.WithKeepData()
			}
			second, err := NewCluster(context.Background(), t, opt)
			require.NoError(t, err)
			defer func() { require.NoError(t, second.Close()) }()
			secondDir := second.(*testCluster).opt.rootDataDir
			marker := filepath.Join(secondDir, "second-cluster-marker")
			require.NoError(t, os.WriteFile(marker, []byte("second"), 0600))

			require.NoError(t, first.Close())
			contents, err := os.ReadFile(marker)
			require.NoError(t, err, "closing the first cluster removed the second cluster's data")
			require.Equal(t, "second", string(contents))
			require.Equal(t, rootDir, first.Options().rootDataDir)
			require.Equal(t, rootDir, filepath.Dir(secondDir))

			require.NoError(t, second.Close())
			_, err = os.Stat(marker)
			if tc.keepSecond {
				require.NoError(t, err, "keepData should preserve the second cluster's data")
			} else {
				require.True(t, os.IsNotExist(err), "the second cluster's data should be removed: %v", err)
			}
		})
	}
}

func TestNewClusterSetupFailureRespectsKeepData(t *testing.T) {
	defer leaktest.AfterTest(t)()

	for _, tc := range []struct {
		name         string
		keepData     bool
		wantDataDirs bool
	}{
		{name: "cleanup by default"},
		{name: "preserve when requested", keepData: true, wantDataDirs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rootDir := t.TempDir()
			var tmpFSDirs []string
			require.True(t, t.Run("partial cluster setup", func(t *testing.T) {
				opt := DefaultOptions().WithRootDataDir(rootDir)
				if tc.keepData {
					opt = opt.WithKeepData()
				}
				opt = opt.WithCNOptionFunc(func(int) []cnservice.Option {
					var err error
					tmpFSDirs, err = filepath.Glob(filepath.Join(rootDir, "*", "*", defines.TmpFileServiceName))
					require.NoError(t, err)
					require.NotEmpty(t, tmpFSDirs, "tmp FileService directory was not created before the injected failure")
					panic("injected cluster construction failure")
				})
				require.PanicsWithValue(t, "injected cluster construction failure", func() {
					_, _ = NewCluster(context.Background(), t, opt)
				})
			}))

			require.NotEmpty(t, tmpFSDirs, "partial setup did not capture tmp FileService paths")
			entries, err := os.ReadDir(rootDir)
			require.NoError(t, err)
			if tc.wantDataDirs {
				require.NotEmpty(t, entries, "keepData should preserve the cluster UUID directory")
			} else {
				require.Empty(t, entries, "partial cluster UUID directories remain")
			}
			for _, dir := range tmpFSDirs {
				_, err := os.Stat(dir)
				if tc.wantDataDirs {
					require.NoError(t, err, "keepData should preserve tmp FileService directory %q", dir)
				} else {
					require.True(t, os.IsNotExist(err), "partial tmp FileService directory remains %q: %v", dir, err)
				}
			}
		})
	}
}

func TestAllocateID(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	// initialize cluster
	c, err := NewCluster(ctx, t, DefaultOptions().WithRootDataDir(t.TempDir()))
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()
	c.WaitHAKeeperState(ctx, logpb.HAKeeperRunning)

	cfg := logservice.HAKeeperClientConfig{
		ServiceAddresses: []string{c.(*testCluster).network.addresses.logAddresses[0].listenAddr},
		AllocateIDBatch:  10,
	}
	hc, err := logservice.NewCNHAKeeperClient(ctx, "", cfg)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, hc.Close())
	}()

	last := uint64(0)
	for i := 0; i < int(cfg.AllocateIDBatch)-1; i++ {
		v, err := hc.AllocateID(ctx)
		require.NoError(t, err)
		assert.True(t, v > 0)
		if last != 0 {
			assert.Equal(t, v, last+1, i)
		}
		last = v
	}
}

func TestAllocateIDByKey(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	// initialize cluster
	c, err := NewCluster(ctx, t, DefaultOptions().WithRootDataDir(t.TempDir()))
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()
	c.WaitHAKeeperState(ctx, logpb.HAKeeperRunning)

	cfg := logservice.HAKeeperClientConfig{
		ServiceAddresses: []string{c.(*testCluster).network.addresses.logAddresses[0].listenAddr},
		AllocateIDBatch:  10,
	}
	hc, err := logservice.NewCNHAKeeperClient(ctx, "", cfg)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, hc.Close())
	}()

	last := uint64(0)
	for i := 0; i < int(cfg.AllocateIDBatch)-1; i++ {
		v, err := hc.AllocateIDByKey(ctx, "k1")
		require.NoError(t, err)
		assert.True(t, v > 0)
		if last != 0 {
			assert.Equal(t, v, last+1, i)
		}
		last = v
	}
	v2, err := hc.AllocateIDByKey(ctx, "k2")
	require.NoError(t, err)
	assert.Equal(t, v2, uint64(1))
	v3, err := hc.AllocateIDByKey(ctx, "k3")
	require.NoError(t, err)
	assert.Equal(t, v3, uint64(1))
}

func TestClusterAwareness(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	if !supportMultiTN {
		t.Skip("skipping, multi db not support")
		return
	}

	tnSvcNum := 2
	logSvcNum := 3
	opt := DefaultOptions().
		WithTNServiceNum(tnSvcNum).
		WithLogServiceNum(logSvcNum)

	// initialize cluster
	c, err := NewCluster(ctx, t, opt)
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	// -------------------------------------------
	// the following would test `ClusterAwareness`
	// -------------------------------------------
	dsuuids := c.ListTNServices()
	require.Equal(t, tnSvcNum, len(dsuuids))

	lsuuids := c.ListLogServices()
	require.Equal(t, logSvcNum, len(lsuuids))

	hksvcs := c.ListHAKeeperServices()
	require.NotZero(t, len(hksvcs))

	tn, err := c.GetTNService(dsuuids[0])
	require.NoError(t, err)
	require.Equal(t, ServiceStarted, tn.Status())

	log, err := c.GetLogService(lsuuids[0])
	require.NoError(t, err)
	require.Equal(t, ServiceStarted, log.Status())

	ctx1, cancel1 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel1()
	leader := c.WaitHAKeeperLeader(ctx1)
	require.NotNil(t, leader)

	// we must wait for hakeeper's running state, or hakeeper wouldn't receive hearbeat.
	ctx2, cancel2 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel2()
	c.WaitHAKeeperState(ctx2, logpb.HAKeeperRunning)

	ctx3, cancel3 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel3()
	state, err := c.GetClusterState(ctx3)
	require.NoError(t, err)
	require.Equal(t, tnSvcNum, len(state.TNState.Stores))
	require.Equal(t, logSvcNum, len(state.LogState.Stores))
}

func TestClusterOperation(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	if !supportMultiTN {
		t.Skip("skipping, multi db not support")
		return
	}

	tnSvcNum := 3
	logSvcNum := 3
	opt := DefaultOptions().
		WithTNServiceNum(tnSvcNum).
		WithLogServiceNum(logSvcNum)

	// initialize cluster
	c, err := NewCluster(ctx, t, opt)
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	// -------------------------------------------
	// the following would test `ClusterOperation`
	// -------------------------------------------

	// 1. start/close tn services via different ways
	dsuuids := c.ListTNServices()
	require.Equal(t, tnSvcNum, len(dsuuids))
	// 1.a start/close tn service by uuid
	{
		index := 0
		dsuuid := dsuuids[index]

		// get the instance of tn service
		ds, err := c.GetTNService(dsuuid)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ds.Status())

		// start it
		err = c.StartTNService(dsuuid)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ds.Status())

		// close it
		err = c.CloseTNService(dsuuid)
		require.NoError(t, err)
		require.Equal(t, ServiceClosed, ds.Status())
	}

	// 1.b start/close tn service by index
	{
		index := 1

		// get the instance of tn service
		ds, err := c.GetTNServiceIndexed(index)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ds.Status())

		// start it
		err = c.StartTNServiceIndexed(index)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ds.Status())

		// close it
		err = c.CloseTNServiceIndexed(index)
		require.NoError(t, err)
		require.Equal(t, ServiceClosed, ds.Status())
	}

	// 1.c start/close tn service by instance
	{
		index := 2

		// get the instance of tn service
		ds, err := c.GetTNServiceIndexed(index)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ds.Status())

		// start it
		err = ds.Start()
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ds.Status())

		// close it
		err = ds.Close()
		require.NoError(t, err)
		require.Equal(t, ServiceClosed, ds.Status())
	}

	// 2. start/close log services by different ways
	lsuuids := c.ListLogServices()
	require.Equal(t, logSvcNum, len(lsuuids))
	// 2.a start/close log service by uuid
	{
		index := 0
		lsuuid := lsuuids[index]

		// get the instance of log service
		ls, err := c.GetLogService(lsuuid)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ls.Status())

		// start it
		err = c.StartLogService(lsuuid)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ls.Status())

		// close it
		err = c.CloseLogService(lsuuid)
		require.NoError(t, err)
		require.Equal(t, ServiceClosed, ls.Status())
	}

	// 2.b start/close log service by index
	{
		index := 1

		// get the instance of log service
		ls, err := c.GetLogServiceIndexed(index)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ls.Status())

		// start it
		err = c.StartLogServiceIndexed(index)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ls.Status())

		// close it
		err = c.CloseLogServiceIndexed(index)
		require.NoError(t, err)
		require.Equal(t, ServiceClosed, ls.Status())
	}

	// 2.c start/close log service by instance
	{
		index := 2

		// get the instance of log service
		ls, err := c.GetLogServiceIndexed(index)
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ls.Status())

		// start it
		err = ls.Start()
		require.NoError(t, err)
		require.Equal(t, ServiceStarted, ls.Status())

		// close it
		err = ls.Close()
		require.NoError(t, err)
		require.Equal(t, ServiceClosed, ls.Status())
	}
}

func TestClusterState(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	if !supportMultiTN {
		t.Skip("skipping, multi db not support")
		return
	}

	tnSvcNum := 2
	logSvcNum := 3
	opt := DefaultOptions().
		WithTNServiceNum(tnSvcNum).
		WithLogServiceNum(logSvcNum)

	// initialize cluster
	c, err := NewCluster(ctx, t, opt)
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	// ----------------------------------------
	// the following would test `ClusterState`.
	// ----------------------------------------
	ctx1, cancel1 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel1()
	leader := c.WaitHAKeeperLeader(ctx1)
	require.NotNil(t, leader)

	dsuuids := c.ListTNServices()
	require.Equal(t, tnSvcNum, len(dsuuids))

	lsuuids := c.ListLogServices()
	require.Equal(t, logSvcNum, len(lsuuids))

	// we must wait for hakeeper's running state, or hakeeper wouldn't receive hearbeat.
	ctx2, cancel2 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel2()
	c.WaitHAKeeperState(ctx2, logpb.HAKeeperRunning)

	hkstate := c.GetHAKeeperState()
	require.Equal(t, logpb.HAKeeperRunning, hkstate)

	// cluster should be healthy
	require.True(t, c.IsClusterHealthy())

	ctx3, cancel3 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel3()
	state, err := c.GetClusterState(ctx3)
	require.NoError(t, err)
	require.Equal(t, tnSvcNum, len(state.TNState.Stores))
	require.Equal(t, logSvcNum, len(state.LogState.Stores))

	// FIXME: validate the result list of tn shards
	ctx4, cancel4 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel4()
	_, err = c.ListTNShards(ctx4)
	require.NoError(t, err)

	// FIXME: validate the result list of log shards
	ctx5, cancel5 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel5()
	_, err = c.ListLogShards(ctx5)
	require.NoError(t, err)

	// test for:
	//   - GetDNStoreInfo
	//   - GetDNStoreInfoIndexed
	//   - DNStoreExpired
	//   - DNStoreExpiredIndexed
	{
		tnIndex := 0
		dsuuid := dsuuids[tnIndex]

		ctx6, cancel6 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel6()
		tnStoreInfo1, err := c.GetTNStoreInfo(ctx6, dsuuid)
		require.NoError(t, err)

		ctx7, cancel7 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel7()
		tnStoreInfo2, err := c.GetTNStoreInfoIndexed(ctx7, tnIndex)
		require.NoError(t, err)
		require.Equal(t, tnStoreInfo1.Shards, tnStoreInfo2.Shards)

		expired1, err := c.TNStoreExpired(dsuuid)
		require.NoError(t, err)
		require.False(t, expired1)

		expired2, err := c.TNStoreExpiredIndexed(tnIndex)
		require.NoError(t, err)
		require.False(t, expired2)
	}

	// test for:
	//   - GetLogStoreInfo
	//   - GetLogStoreInfoIndexed
	//   - LogStoreExpired
	//   - LogStoreExpiredIndexed
	{
		logIndex := 1
		lsuuid := lsuuids[logIndex]

		ctx8, cancel8 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel8()
		logStoreInfo1, err := c.GetLogStoreInfo(ctx8, lsuuid)
		require.NoError(t, err)

		ctx9, cancel9 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel9()
		logStoreInfo2, err := c.GetLogStoreInfoIndexed(ctx9, logIndex)
		require.NoError(t, err)
		require.Equal(t, len(logStoreInfo1.Replicas), len(logStoreInfo2.Replicas)) // TODO: sort and compare detail.

		expired1, err := c.LogStoreExpired(lsuuid)
		require.NoError(t, err)
		require.False(t, expired1)

		expired2, err := c.LogStoreExpiredIndexed(logIndex)
		require.NoError(t, err)
		require.False(t, expired2)
	}
}

func TestClusterWaitState(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	if !supportMultiTN {
		t.Skip("skipping, multi db not support")
		return
	}

	tnSvcNum := 2
	logSvcNum := 3
	opt := DefaultOptions().
		WithTNServiceNum(tnSvcNum).
		WithLogServiceNum(logSvcNum)

	// initialize cluster
	c, err := NewCluster(ctx, t, opt)
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	// we must wait for hakeeper's running state, or hakeeper wouldn't receive hearbeat.
	ctx1, cancel1 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel1()
	c.WaitHAKeeperState(ctx1, logpb.HAKeeperRunning)

	// --------------------------------------------
	// the following would test `ClusterWaitState`.
	// --------------------------------------------

	// test WaitDNShardsReported
	{
		ctx2, cancel2 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel2()
		c.WaitTNShardsReported(ctx2)
	}

	// test WaitLogShardsReported
	{
		ctx3, cancel3 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel3()
		c.WaitLogShardsReported(ctx3)
	}

	// test WaitDNReplicaReported
	{
		ctx4, cancel4 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel4()
		tnShards, err := c.ListTNShards(ctx4)
		require.NoError(t, err)
		require.NotZero(t, len(tnShards))

		tnShardID := tnShards[0].ShardID
		ctx5, cancel5 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel5()
		c.WaitTNReplicaReported(ctx5, tnShardID)
	}

	// test WaitLogReplicaReported
	{
		ctx6, cancel6 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel6()
		logShards, err := c.ListLogShards(ctx6)
		require.NotZero(t, len(logShards))
		require.NoError(t, err)

		logShardID := logShards[0].ShardID
		ctx7, cancel7 := context.WithTimeout(context.Background(), defaultTestTimeout)
		defer cancel7()
		c.WaitLogReplicaReported(ctx7, logShardID)
	}
}

func TestNetworkPartition(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	if !supportMultiTN {
		t.Skip("skipping, multi db not support")
		return
	}

	tnSvcNum := 2
	logSvcNum := 4
	opt := DefaultOptions().
		WithTNServiceNum(tnSvcNum).
		WithLogServiceNum(logSvcNum)

	// initialize cluster
	c, err := NewCluster(ctx, t, opt)
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	// we must wait for hakeeper's running state, or hakeeper wouldn't receive hearbeat.
	ctx1, cancel1 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel1()
	c.WaitHAKeeperState(ctx1, logpb.HAKeeperRunning)

	// --------------------------------------------
	// the following would test network partition
	// --------------------------------------------

	// tn service index: 0, 1
	// log service index: 0, 1, 2, 3
	// separate tn service 1 from other services
	partition1 := c.NewNetworkPartition([]uint32{1}, nil, nil)
	require.Equal(t, []uint32{1}, partition1.ListTNServiceIndex())
	require.Nil(t, partition1.ListLogServiceIndex())

	partition2 := c.RemainingNetworkPartition(partition1)
	require.Equal(t, []uint32{0}, partition2.ListTNServiceIndex())
	require.Equal(t, []uint32{0, 1, 2, 3}, partition2.ListLogServiceIndex())

	// enable network partition
	c.StartNetworkPartition(partition1, partition2)
	ctx2, cancel2 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel2()
	c.WaitTNStoreTimeoutIndexed(ctx2, 1)

	// disable network partition
	c.CloseNetworkPartition()
	ctx3, cancel3 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel3()
	c.WaitTNStoreReportedIndexed(ctx3, 1)

	// tn service index: 0, 1
	// log service index: 0, 1, 2, 3
	// separate log service 3 from other services
	partition3 := c.NewNetworkPartition(nil, []uint32{3}, nil)
	require.Nil(t, partition3.ListTNServiceIndex())
	require.Equal(t, []uint32{3}, partition3.ListLogServiceIndex())

	partition4 := c.RemainingNetworkPartition(partition3)
	require.Equal(t, []uint32{0, 1}, partition4.ListTNServiceIndex())
	require.Equal(t, []uint32{0, 1, 2}, partition4.ListLogServiceIndex())

	// enable network partition
	c.StartNetworkPartition(partition3, partition4)
	ctx4, cancel4 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel4()
	c.WaitLogStoreTimeoutIndexed(ctx4, 3)

	// disable network partition
	c.CloseNetworkPartition()
	ctx5, cancel5 := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel5()
	c.WaitLogStoreReportedIndexed(ctx5, 3)
}

type timeoutCN struct {
	cnservice.Service
}

func (*timeoutCN) Close() error { return ants.ErrTimeout }

type teardownTN struct {
	TNService
	closed bool
	err    error
}

func (s *teardownTN) Close() error { s.closed = true; return s.err }

type teardownLog struct {
	LogService
	closed bool
	err    error
}

func (s *teardownLog) Close() error { s.closed = true; return s.err }

func TestNewClusterCloseAfterCNDrainTimeout(t *testing.T) {
	if runInPrivateAdmissionProcess(t) {
		return
	}

	cluster, err := NewCluster(context.Background(), t, DefaultOptions().WithRootDataDir(t.TempDir()))
	require.NoError(t, err)
	c := cluster.(*testCluster)
	require.NoError(t, c.acquireAdmissionLocked())
	c.mu.status = ServiceStarted
	cancels := 0
	first := &cnService{status: ServiceStarted, svc: &timeoutCN{}, cancel: func() { cancels++ }}
	second := &cnService{status: ServiceStarted, svc: &timeoutCN{}, cancel: func() { cancels++ }}
	tnErr, logErr := errors.New("tn close"), errors.New("log close")
	tn, log := &teardownTN{err: tnErr}, &teardownLog{err: logErr}
	lastTN, lastLog := &teardownTN{}, &teardownLog{}
	c.cn.svcs = []CNService{first, second}
	c.tn.svcs = []TNService{tn, lastTN}
	c.log.svcs = []LogService{log, lastLog}

	err = c.Close()
	require.ErrorIs(t, err, ants.ErrTimeout)
	require.ErrorIs(t, err, tnErr)
	require.ErrorIs(t, err, logErr)
	require.Equal(t, ServiceClosed, first.status)
	require.Equal(t, ServiceClosed, second.status)
	require.True(t, tn.closed && lastTN.closed && log.closed && lastLog.closed)
	require.Equal(t, ServiceClosed, c.mu.status)
	require.Nil(t, c.mu.admission)
	require.NoDirExists(t, c.opt.rootDataDir)
	require.NoError(t, first.Close())
	require.NoError(t, c.Close())
	require.Equal(t, 2, cancels)
}

type batchCN struct {
	cnservice.Service
	startErr, closeErr error
	starts, closes     int
}

func (s *batchCN) Start() error { s.starts++; return s.startErr }
func (s *batchCN) Close() error { s.closes++; return s.closeErr }

func TestNewClusterPartialCNStart(t *testing.T) {
	startErr := errors.New("second CN failed")
	services := []*batchCN{{closeErr: ants.ErrTimeout}, {startErr: startErr}, {}}
	batch := make([]CNService, 0, len(services))
	cancels := 0
	for _, svc := range services {
		batch = append(batch, &cnService{status: ServiceInitialized, svc: svc, cancel: func() { cancels++ }})
	}
	err := startCNBatch(batch)
	require.ErrorIs(t, err, startErr)
	require.ErrorIs(t, err, ants.ErrTimeout)
	require.Equal(t, 3, cancels)
	for i, cs := range batch {
		require.Equal(t, []int{1, 1, 0}[i], services[i].starts)
		require.Equal(t, ServiceClosed, cs.Status())
		require.NoError(t, cs.Close())
		require.Equal(t, 1, services[i].closes)
	}
	require.Equal(t, 3, cancels)
}

func TestClusterStartRollback(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real log and TN services")
	}
	cluster, err := NewCluster(context.Background(), t, DefaultOptions().WithRootDataDir(t.TempDir()))
	require.NoError(t, err)
	c := cluster.(*testCluster)
	defer func() { require.NoError(t, c.Close()) }()

	// Substitute a failing CN after constructing the fixture. Start still
	// acquires admission and brings up real log and TN services.
	failed := &batchCN{startErr: errors.New("CN start"), closeErr: ants.ErrTimeout}
	c.cn.cfgs = nil
	c.cn.svcs = []CNService{&cnService{status: ServiceInitialized, svc: failed, cancel: func() {}}}
	err = c.Start()
	require.ErrorIs(t, err, failed.startErr)
	require.ErrorIs(t, err, failed.closeErr)
	require.Equal(t, ServiceClosed, c.mu.status)
	require.Nil(t, c.mu.admission)
	require.NoDirExists(t, c.opt.rootDataDir)
	require.NotEmpty(t, c.tn.svcs)
	for _, svc := range c.tn.svcs {
		require.Equal(t, ServiceClosed, svc.Status())
	}
	for _, svc := range c.log.svcs {
		require.Equal(t, ServiceClosed, svc.Status())
	}
	require.Error(t, c.Start())
	require.Error(t, c.StartCNServices(1))
	require.NoError(t, c.Close())
	require.Equal(t, 1, failed.starts)
	require.Equal(t, 1, failed.closes)
}
