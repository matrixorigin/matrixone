// Copyright 2021-2024 Matrix Origin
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

package embed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	commonruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/tests"
	"github.com/matrixorigin/matrixone/pkg/testutil/clusteradmission"
	"github.com/matrixorigin/matrixone/pkg/testutil/portlease"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type closeTrackingService struct {
	closeCount atomic.Int32
	startErr   error
	closeErr   error
	onClose    func()
}

func (s *closeTrackingService) Start() error {
	return s.startErr
}

func (s *closeTrackingService) Close() error {
	if s.onClose != nil {
		s.onClose()
	}
	s.closeCount.Add(1)
	return s.closeErr
}

type closeTrackingFileService struct {
	closeCount atomic.Int32
	onClose    func()
}

// A diagnostic error does not imply that the owner still uses dependencies.
type completedCloseService struct {
	closeTrackingService
	complete bool
}

func (s *completedCloseService) CloseComplete() bool { return s.complete }

func TestClusterAdmissionAtStart(t *testing.T) {
	// Isolate process-scoped admission from other test processes.
	if runInIsolatedClusterAdmissionProcess(t, "^TestClusterAdmissionAtStart$") {
		return
	}
	newFixture := func(t *testing.T) (*cluster, *int) {
		t.Helper()
		ports, err := acquireClusterPortLease()
		require.NoError(t, err)
		c := &cluster{services: []*operator{{serviceType: metadata.ServiceType_CN}},
			portLease: ports, portLeaseBase: ports.base, portLeaseNext: ports.base}
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		WithTesting()(c)
		starts := new(int)
		c.startFn = func(*operator) error { *starts++; return nil }
		return c, starts
	}
	t.Run("invalid-pool", func(t *testing.T) {
		t.Setenv(clusteradmission.ProcessPoolSizeEnv, "invalid")
		c, starts := newFixture(t)
		require.ErrorContains(t, c.Start(), clusteradmission.ProcessPoolSizeEnv)
		require.Zero(t, *starts)
		require.Nil(t, c.testAdmission)
	})
	for _, pool := range []string{"1", "2"} {
		t.Run("canceled-admission/pool="+pool, func(t *testing.T) {
			t.Setenv(clusteradmission.ProcessPoolSizeEnv, pool)
			c, starts := newFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			WithTestAdmissionContext(ctx)(c)
			require.ErrorIs(t, c.Start(), context.Canceled)
			require.Zero(t, *starts)
			require.Equal(t, stopped, c.state)
			require.Nil(t, c.testAdmission)
			require.NoError(t, c.Close())
			require.Nil(t, c.portLease)
			require.True(t, c.CloseComplete())

			// A failed admission must leave the cluster and manager reusable.
			WithTestAdmissionContext(t.Context())(c)
			require.NoError(t, c.Start())
			require.Equal(t, 1, *starts)
			ports := c.portLease
			require.NoError(t, c.Stop())
			require.Same(t, ports, c.portLease)
			require.Nil(t, c.testAdmission)
			WithTestAdmissionContext(ctx)(c)
			require.ErrorIs(t, c.Start(), context.Canceled)
			require.Equal(t, 1, *starts, "cancelled restart must not start services")
			require.Same(t, ports, c.portLease)
			WithTestAdmissionContext(t.Context())(c)
			require.NoError(t, c.Start())
			require.Equal(t, 2, *starts)
			require.NoError(t, c.Close())
			require.Nil(t, c.testAdmission)
			require.Nil(t, c.portLease)
			require.True(t, c.CloseComplete())
		})
		for _, allow := range []bool{false, true} {
			t.Run(fmt.Sprintf("pool=%s/local=%v", pool, allow), func(t *testing.T) {
				t.Setenv(clusteradmission.ProcessPoolSizeEnv, pool)
				first, firstStarts := newFixture(t)
				second, secondStarts := newFixture(t)
				require.NotEqual(t, first.portLease.base, second.portLease.base)
				require.NoError(t, first.Start())
				require.Equal(t, 1, *firstStarts)
				if allow {
					WithConcurrentTestClusters()(second)
				}
				err := second.Start()
				if allow {
					require.NoError(t, err)
					require.Equal(t, 1, *secondStarts)
					require.NotNil(t, second.testAdmission)
				} else {
					require.ErrorContains(t, err, "already active")
					require.Zero(t, *secondStarts)
					require.Nil(t, second.testAdmission)
				}
				require.NoError(t, first.Close())
				require.NoError(t, second.Close())
				for _, c := range []*cluster{first, second} {
					require.Nil(t, c.testAdmission)
					require.Nil(t, c.portLease)
					require.True(t, c.CloseComplete())
				}
			})
		}
	}
	// Synthetic rollback belongs to the same private admission namespace. It
	// must not queue behind real clusters or need a second helper process.
	t.Run("completed-error-rollback", func(t *testing.T) {
		t.Setenv(clusteradmission.ProcessPoolSizeEnv, "2")
		failure := errors.New("startup and withdrawal failed")
		svc := &completedCloseService{closeTrackingService: closeTrackingService{closeErr: failure}, complete: true}
		c, _ := newFixture(t)
		c.startFn = func(op *operator) error { op.reset.svc = svc; return failure }
		require.ErrorIs(t, c.Start(), failure)
		require.Nil(t, c.testAdmission)
		require.False(t, c.services[0].needsCleanup())
		require.Equal(t, int32(1), svc.closeCount.Load())

		next, starts := newFixture(t)
		require.NoError(t, next.Start(), "completed rollback must admit the next owner")
		require.Equal(t, 1, *starts)
	})

}

func runInIsolatedClusterAdmissionProcess(t *testing.T, runPattern string) bool {
	t.Helper()
	if os.Getenv("MO_EMBED_ADMISSION_HELPER") == "1" {
		return false
	}
	args := []string{"-test.run=" + runPattern}
	// Keep subprocess counters in the directory collected by go test.
	if coverageDir := flag.Lookup("test.gocoverdir"); coverageDir != nil && coverageDir.Value.String() != "" {
		args = append(args, "-test.gocoverdir="+coverageDir.Value.String())
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), "MO_EMBED_ADMISSION_HELPER=1", "TMPDIR="+t.TempDir())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	return true
}

func TestClusterCloseCompletedErrorReleasesOwnership(t *testing.T) {
	failure := errors.New("final metadata withdrawal failed")
	cn := &completedCloseService{closeTrackingService: closeTrackingService{closeErr: failure}, complete: true}
	dependency := &closeTrackingService{}
	fs := &closeTrackingFileService{}
	op := &operator{sid: t.Name(), state: started}
	rt := commonruntime.DefaultRuntime()
	commonruntime.SetupServiceBasedRuntime(op.sid, rt)
	op.reset.rt = rt
	t.Cleanup(func() { commonruntime.CompareAndDeleteServiceBasedRuntime(op.sid, rt) })
	cn.onClose = func() { require.Same(t, rt, commonruntime.ServiceRuntime(op.sid)) }
	joined := make(chan struct{})
	op.reset.stopper = stopper.NewStopper(t.Name())
	t.Cleanup(op.reset.stopper.Stop)
	require.NoError(t, op.reset.stopper.RunTask(func(ctx context.Context) {
		<-ctx.Done()
		assert.Same(t, rt, commonruntime.ServiceRuntime(op.sid))
		close(joined)
	}))
	fs.onClose = func() {
		require.Same(t, rt, commonruntime.ServiceRuntime(op.sid))
		select {
		case <-joined:
		default:
			t.Fatal("file service closed before stopper joined")
		}
	}
	op.reset.svc, op.reset.fs = cn, fs
	dep := &operator{state: started}
	dep.reset.svc = dependency
	c := &cluster{state: started, services: []*operator{dep, op}}
	ports, err := acquireClusterPortLease()
	require.NoError(t, err)
	c.portLease = ports
	t.Cleanup(func() { require.NoError(t, ports.lock.Close()) })
	admissionOwner := clusteradmission.NewManager(filepath.Join(t.TempDir(), "cluster.lock"), time.Millisecond)
	lease, err := admissionOwner.Acquire(t.Context(), clusteradmission.Exclusive)
	require.NoError(t, err)
	c.testAdmission = lease
	t.Cleanup(func() { require.NoError(t, lease.Release()) })
	err = c.Close()
	require.ErrorIs(t, err, failure)
	require.False(t, op.needsCleanup())
	require.Nil(t, op.reset.rt)
	require.Nil(t, commonruntime.ServiceRuntime(op.sid))
	require.Equal(t, int32(1), fs.closeCount.Load())
	require.Equal(t, int32(1), dependency.closeCount.Load())
	require.Nil(t, c.testAdmission)
	require.Nil(t, c.portLease)
	require.True(t, c.CloseComplete())
	next, err := admissionOwner.Acquire(t.Context(), clusteradmission.Exclusive)
	require.NoError(t, err, "completed close must not poison the next cluster")
	t.Cleanup(func() { require.NoError(t, next.Release()) })
	require.NoError(t, c.Close())
	require.Equal(t, int32(1), cn.closeCount.Load())
	require.Equal(t, int32(1), fs.closeCount.Load())
}

func TestClusterClosePendingOwnerPrecedesDependencies(t *testing.T) {
	failure := errors.New("pending CN drain")
	pending := &completedCloseService{closeTrackingService: closeTrackingService{closeErr: failure}}
	op := &operator{}
	op.reset.svc = pending
	depService := &closeTrackingService{}
	dep := &operator{state: started}
	dep.reset.svc = depService
	c := &cluster{state: started, services: []*operator{dep}, pendingCleanup: []*operator{op}}
	require.ErrorIs(t, c.Close(), failure)
	require.Zero(t, depService.closeCount.Load())
	require.False(t, c.CloseComplete())
	require.ErrorContains(t, c.Start(), "cleanup is incomplete")
	require.Nil(t, c.portLease, "rejected Start must not allocate a lease")
	pending.complete = true
	require.ErrorIs(t, c.Close(), failure)
	require.Equal(t, int32(1), depService.closeCount.Load())
	require.Empty(t, c.pendingCleanup)
	require.True(t, c.CloseComplete())
}

func TestOperatorStartPreservesIncompleteOwnership(t *testing.T) {
	svc := &completedCloseService{}
	op := &operator{sid: t.Name()}
	rt := commonruntime.DefaultRuntime()
	commonruntime.SetupServiceBasedRuntime(op.sid, rt)
	op.reset.rt = rt
	t.Cleanup(func() { commonruntime.CompareAndDeleteServiceBasedRuntime(op.sid, rt) })
	op.reset.svc = svc // partial startup did not reach state=started
	require.ErrorContains(t, op.Start(), "cleanup is incomplete")
	require.Same(t, svc, op.reset.svc)
	require.ErrorContains(t, op.Close(), "cleanup is incomplete", "nil error is not a completion certificate")
	require.True(t, op.needsCleanup())
	require.Same(t, rt, op.reset.rt)
	require.Same(t, rt, commonruntime.ServiceRuntime(op.sid))
	svc.complete = true
	require.NoError(t, op.Close())
	require.False(t, op.needsCleanup())
	require.Nil(t, commonruntime.ServiceRuntime(op.sid))
}

func (s *closeTrackingFileService) Close(context.Context) {
	if s.onClose != nil {
		s.onClose()
	}
	s.closeCount.Add(1)
}

func TestOperatorOwnsConstructedServiceBeforeStart(t *testing.T) {
	startErr := errors.New("service partially started")
	svc := &closeTrackingService{startErr: startErr}
	op := &operator{sid: t.Name()}
	rt, replacement := commonruntime.DefaultRuntime(), commonruntime.DefaultRuntime()
	t.Cleanup(func() {
		commonruntime.CompareAndDeleteServiceBasedRuntime(op.sid, rt)
		commonruntime.CompareAndDeleteServiceBasedRuntime(op.sid, replacement)
	})
	commonruntime.SetupServiceBasedRuntime(op.sid, rt)
	op.reset.rt = rt

	err := op.startConstructedServiceLocked(svc)
	require.ErrorIs(t, err, startErr)
	require.Same(t, svc, op.reset.svc)

	require.NoError(t, op.Close())
	require.Equal(t, int32(1), svc.closeCount.Load())
	require.False(t, op.needsCleanup())
	require.Nil(t, commonruntime.ServiceRuntime(op.sid))
	require.NoError(t, op.Close())
	require.Equal(t, int32(1), svc.closeCount.Load())

	// A partial start can own just a runtime; a newer registration is separate.
	op.reset.rt = rt
	commonruntime.SetupServiceBasedRuntime(op.sid, rt)
	require.True(t, op.needsCleanup())
	require.ErrorContains(t, op.Start(), "cleanup is incomplete")
	commonruntime.SetupServiceBasedRuntime(op.sid, replacement)
	require.NoError(t, op.Close())
	require.Nil(t, op.reset.rt)
	require.Same(t, replacement, commonruntime.ServiceRuntime(op.sid), "old owner must not delete replacement")
	require.True(t, commonruntime.CompareAndDeleteServiceBasedRuntime(op.sid, replacement))
	op.reset.rt = rt // missing registration also retires successfully
	require.NoError(t, op.Close())
	require.False(t, op.needsCleanup())
}

func TestWithHAKeeperHeartbeatTimeout(t *testing.T) {
	timeout := 15 * time.Second
	clusterValue, err := NewCluster(
		WithCNCount(2),
		WithHAKeeperHeartbeatTimeout(timeout),
	)
	if clusterValue != nil {
		t.Cleanup(func() {
			require.NoError(t, clusterValue.Close())
			require.NoError(t, os.RemoveAll(clusterValue.(*cluster).options.dataPath))
		})
	}
	require.NoError(t, err)
	c := clusterValue.(*cluster)

	for _, svc := range c.services {
		cfg := svc.GetServiceConfig()
		switch svc.ServiceType() {
		case metadata.ServiceType_CN:
			require.Equal(t, timeout, cfg.CN.HAKeeper.HeatbeatTimeout.Duration)
		case metadata.ServiceType_TN:
			require.NotNil(t, cfg.TN_please_use_getTNServiceConfig)
			require.Equal(t, timeout, cfg.TN_please_use_getTNServiceConfig.HAKeeper.HeatbeatTimeout.Duration)
		}
	}
}

func TestHAKeeperHeartbeatTimeoutHonorsLegacyTNConfig(t *testing.T) {
	timeout := 15 * time.Second
	cfg := &ServiceConfig{TNCompatible: &tnservice.Config{}}

	applyHAKeeperHeartbeatTimeout(cfg, metadata.ServiceType_TN, timeout)

	require.Same(t, cfg.TNCompatible, cfg.TN_please_use_getTNServiceConfig)
	require.Equal(t, timeout, cfg.getTNServiceConfig().HAKeeper.HeatbeatTimeout.Duration)
	cfg.TN_please_use_getTNServiceConfig = nil
	op := &operator{cfg: *cfg, serviceType: metadata.ServiceType_TN}
	adjustTestingClusterTiming(op)
	require.Equal(t, 5*time.Second, cfg.TNCompatible.LockService.KeepBindTimeout.Duration)
}

func TestClusterLifecycleAndCNExpansion(t *testing.T) {
	// This scenario owns its cluster independently of earlier shared-fixture tests.
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	c, err := NewCluster(
		WithTesting(),
		WithPreStart(func(svc ServiceOperator) {
			if svc.ServiceType() == metadata.ServiceType_CN {
				svc.Adjust(func(config *ServiceConfig) {
					config.CN.AutomaticUpgrade = true
				})
			}
		}),
	)
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)
	require.NoError(t, c.Start())
	require.Error(t, c.Start())

	validCNCanWork(t, c, 0)
	assertBootstrapViews(t, c, 0)

	// Exercise recovery of a core-only / partially completed bootstrap using
	// the existing cluster. A new CN must reconcile missing derived views.
	firstCN, err := c.GetCNService(0)
	require.NoError(t, err)
	exec := firstCN.(*operator).reset.svc.(cnservice.Service).GetSQLExecutor()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	res, err := exec.Exec(ctx, "drop view system.sql_statement_hotspot", executor.Options{})
	res.Close()
	require.NoError(t, err)

	_, err = c.GetService("no")
	require.Error(t, err)

	_, err = c.GetCNService(1)
	require.Error(t, err)

	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	v, err := c.GetService(cn.ServiceID())
	require.NoError(t, err)
	require.Equal(t, cn, v)

	require.NoError(t, c.StartNewCNService(2))
	validCNCanWork(t, c, 1)
	validCNCanWork(t, c, 2)
	assertBootstrapViews(t, c, 1)
	assertBootstrapViews(t, c, 2)

	// Preserve the original dynamic-expansion coverage with the generated CN
	// defaults after the first three CNs have exercised automatic upgrade.
	c.(*cluster).options.preStart = nil
	require.NoError(t, c.StartNewCNService(1))
	validCNCanWork(t, c, 3)
	cn, err = c.GetCNService(3)
	require.NoError(t, err)
	require.False(t, cn.GetServiceConfig().CN.AutomaticUpgrade)
	require.Equal(t, 0, cn.GetServiceConfig().CN.Txn.Trace.BufferSize)

	// Keep a handle to the CN ledger to verify that shutdown retires it.
	id := cn.ServiceID()
	proc := &process.Process{Base: &process.BaseProcess{
		LockService: lockservice.GetLockServiceByServiceID(id),
	}}
	generation, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	defer generation.Close()

	// A late rollback of an older operator must leave the live CN alone.
	stale := &operator{sid: id, serviceType: metadata.ServiceType_CN}
	stale.reset.rt = commonruntime.DefaultRuntime()
	require.NoError(t, stale.Close())
	require.True(t, frontend.MoServerIsStarted(id))
	require.False(t, generation.Closed())

	services := c.(*cluster).services
	for _, svc := range services {
		require.NotNil(t, commonruntime.ServiceRuntime(svc.ServiceID()))
	}
	require.NoError(t, c.Close())
	assert.False(t, frontend.MoServerIsStarted(id))
	assert.True(t, generation.Closed())
	for _, svc := range services {
		require.Nil(t, commonruntime.ServiceRuntime(svc.ServiceID()), "closed service %s retained runtime", svc.ServiceID())
		require.Nil(t, svc.reset.rt)
	}
}

func TestSharedBaseClusterCanWorkWithConcurrentCluster(t *testing.T) {
	var first Cluster
	RunSingleCNBaseClusterTests(t,
		func(c Cluster) {
			first = c
		},
	)

	second, err := StartTestCluster(
		WithCNCount(1),
		WithConcurrentTestClusters(),
	)
	if second != nil {
		t.Cleanup(func() { require.NoError(t, second.Close()) })
	}
	require.NoError(t, err)

	firstCluster := first.(*cluster)
	secondCluster := second.(*cluster)
	require.NotEqual(t, firstCluster.ID(), secondCluster.ID())
	require.NotEqual(t, firstCluster.options.dataPath, secondCluster.options.dataPath)
	require.NotEqual(t, firstCluster.portLease.base, secondCluster.portLease.base)
	validCNCanWork(t, firstCluster, 0)
	validCNCanWork(t, secondCluster, 0)
}

func TestBaseClusterOnlyStartOnce(t *testing.T) {
	var id1, id2 uint64
	RunSingleCNBaseClusterTests(t,
		func(c Cluster) {
			id1 = c.ID()
			_, err := c.GetCNService(0)
			require.NoError(t, err)
			_, err = c.GetCNService(1)
			require.Error(t, err)
		},
	)

	RunSingleCNBaseClusterTests(t,
		func(c Cluster) {
			id2 = c.ID()
		},
	)

	require.Equal(t, id1, id2)
}

func TestRestartCN(t *testing.T) {
	t.SkipNow()
	RunSingleCNBaseClusterTests(t,
		func(c Cluster) {
			svc, err := c.GetCNService(0)
			require.NoError(t, err)
			require.NoError(t, svc.Close())

			require.NoError(t, svc.Start())
			validCNCanWork(t, c, 0)
		},
	)
}

func TestRunSQLWithFrontend(t *testing.T) {
	RunSingleCNBaseClusterTests(t,
		func(c Cluster) {
			cn0, err := c.GetCNService(0)
			require.NoError(t, err)

			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true",
				cn0.GetServiceConfig().CN.Frontend.Port,
			)

			db, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer db.Close()

			_, err = db.Exec("show databases")
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			var originalMode string
			require.NoError(t, conn.QueryRowContext(ctx, "select @@sql_mode").Scan(&originalMode))
			defer func() {
				cleanupCtx, done := context.WithTimeout(context.Background(), 10*time.Second)
				defer done()
				_, err := conn.ExecContext(cleanupCtx, "set sql_mode=?", originalMode)
				assert.NoError(t, err)
			}()
			cases := []struct {
				name, query string
				want        []string
			}{
				{"future comment has no result", "/*!99999 select 42 */;", nil},
				{"future comment in mixed statements", "select 1; /*!99999 select 2; select 3 */; select 4", []string{"1", "4"}},
				{"overlong version", "select 2 /*!999999999 */", []string{"2"}},
				{"whole long guard with matching five-digit prefix", "select 2 /*!800300 + 1 */", []string{"2"}},
				{"current version", "select /*!80030 6 */", []string{"6"}},
				{"unversioned comment", "select /*! 6 */", []string{"6"}},
				{"future SET has no mode side effect", "/*!99999 set sql_mode='ANSI_QUOTES' */; select @@sql_mode", []string{""}},
				{"future SET during staged execution", "set sql_mode='NO_BACKSLASH_ESCAPES'; /*!99999 set sql_mode='ANSI_QUOTES'; select 99 */; select @@sql_mode", []string{"NO_BACKSLASH_ESCAPES"}},
				{"versioned comment", "/*!50000 select 1; select 2 */;", []string{"1", "2"}},
				{"ordinary prefix", "select 1; /*!50000 select 2; select 3 */;", []string{"1", "2", "3"}},
				{"final inner delimiter", "/*! select 1; select 2; */;", []string{"1", "2"}},
				{"consecutive wrappers", "/*! select 1; select 2 */; /*! select 3; select 4 */", []string{"1", "2", "3", "4"}},
				{"mode transition and ordinary suffix", "select 1; /*! set sql_mode='ANSI_QUOTES'; select 2; select 3 */; select 4", []string{"1", "2", "3", "4"}},
				{"mode sensitive continuation", `/*! set sql_mode='NO_BACKSLASH_ESCAPES'; select 'x\'; select 2; */`, []string{`x\`, "2"}},
			}
			// Two bounded passes reuse the session and exercise repeated/cache paths.
			for round := 0; round < 2; round++ {
				for _, tc := range cases {
					t.Run(fmt.Sprintf("%s/round_%d", tc.name, round), func(t *testing.T) {
						_, err := conn.ExecContext(ctx, "set sql_mode=''")
						require.NoError(t, err)
						// QueryContext sends the entire string as one COM_QUERY.
						rows, err := conn.QueryContext(ctx, tc.query)
						require.NoError(t, err)
						defer rows.Close()
						var got []string
						for {
							columns, err := rows.Columns()
							require.NoError(t, err)
							if len(columns) != 0 {
								require.Len(t, columns, 1)
								require.True(t, rows.Next())
								var value string
								require.NoError(t, rows.Scan(&value))
								got = append(got, value)
								require.False(t, rows.Next())
							}
							require.NoError(t, rows.Err())
							if !rows.NextResultSet() {
								break
							}
						}
						require.NoError(t, rows.Err())
						require.Equal(t, tc.want, got)
					})
				}
			}
			// Errors may arrive in a later result set; drain before checking recovery.
			for _, query := range []string{
				"/*! set sql_mode='ANSI_QUOTES'; select from */",
				"select /*!99999 6 */",
				"select 1; select /*!99999 6 */",
			} {
				t.Run("invalid query and recovery/"+query, func(t *testing.T) {
					rows, err := conn.QueryContext(ctx, query)
					if err == nil {
						defer rows.Close()
						for {
							for rows.Next() {
							}
							if !rows.NextResultSet() {
								break
							}
						}
						err = rows.Err()
					}
					require.Error(t, err)
					var value int
					require.NoError(t, conn.QueryRowContext(ctx, "select 9").Scan(&value))
					require.Equal(t, 9, value)
				})
			}
		},
	)
}

func TestRowCountOverMySQLProtocol(t *testing.T) {
	RunSingleCNBaseClusterTests(t,
		func(c Cluster) {
			cn0, err := c.GetCNService(0)
			require.NoError(t, err)

			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/",
				cn0.GetServiceConfig().CN.Frontend.Port,
			)
			db, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer db.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()

			_, err = conn.ExecContext(ctx, "drop database if exists row_count_protocol_test")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "create database row_count_protocol_test")
			require.NoError(t, err)
			defer conn.ExecContext(ctx, "drop database if exists row_count_protocol_test")
			_, err = conn.ExecContext(ctx, "use row_count_protocol_test")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "create table t (id int primary key)")
			require.NoError(t, err)

			_, err = conn.ExecContext(ctx, "insert into t values (1), (2)")
			require.NoError(t, err)
			stmt, err := conn.PrepareContext(ctx, "select row_count()")
			require.NoError(t, err)
			defer stmt.Close()

			var rowCount int64
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&rowCount))
			require.Equal(t, int64(2), rowCount)

			result, err := conn.ExecContext(ctx, "insert into t values (3)")
			require.NoError(t, err)
			affectedRows, err := result.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(1), affectedRows)

			_, err = conn.ExecContext(ctx, "create procedure insert_rows() 'begin insert into t values (4), (5); end'")
			require.NoError(t, err)
			result, err = conn.ExecContext(ctx, "call insert_rows()")
			require.NoError(t, err)
			affectedRows, err = result.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(2), affectedRows)
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&rowCount))
			require.Equal(t, int64(2), rowCount)

			_, err = conn.ExecContext(ctx, "create procedure caller_count() 'begin select row_count(); end'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "insert into t values (6), (7), (8), (9), (10), (11)")
			require.NoError(t, err)
			func() {
				rows, err := conn.QueryContext(ctx, "call caller_count()")
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next())
				require.NoError(t, rows.Scan(&rowCount))
				require.NoError(t, rows.Err())
				require.Equal(t, int64(6), rowCount)
			}()

			_, err = conn.ExecContext(ctx, "create procedure inner_results() 'begin select 20; select 21; end'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "create procedure outer_results() 'begin select 10; call inner_results(); select 30; end'")
			require.NoError(t, err)
			func() {
				rows, err := conn.QueryContext(ctx, "call outer_results()")
				require.NoError(t, err)
				defer rows.Close()
				var got []int64
				for {
					for rows.Next() {
						var value int64
						require.NoError(t, rows.Scan(&value))
						got = append(got, value)
					}
					require.NoError(t, rows.Err())
					if !rows.NextResultSet() {
						break
					}
				}
				require.Equal(t, []int64{10, 20, 21, 30}, got)
			}()

			_, err = conn.ExecContext(ctx, "insert into t values (1)")
			require.Error(t, err)
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&rowCount))
			require.Equal(t, int64(-1), rowCount)
		},
	)
}

func TestGetInitValue(t *testing.T) {
	var wg sync.WaitGroup
	var ports []uint64
	var lock sync.Mutex
	add := func(v uint64) {
		lock.Lock()
		defer lock.Unlock()
		ports = append(ports, v)
	}

	n := 4
	name := fmt.Sprintf("%d.port", time.Now().Nanosecond())
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			port := getInitValue(name)
			add(port)
		}()
	}

	wg.Wait()
	sort.Slice(ports, func(i, j int) bool {
		return ports[i] < ports[j]
	})
	require.Equal(t, []uint64{10000, 11000, 12000, 13000}, ports)
}

func TestGetInitValueWithEmptyNameMustPanic(t *testing.T) {
	defer func() {
		err := recover()
		require.NotNil(t, err)
	}()
	getInitValue("")
}

func TestClusterPortLeasesAreExclusive(t *testing.T) {
	// This lock-only test must own its namespace: other cluster processes may
	// legitimately acquire a released range before this test reacquires it.
	isolateClusterPortLeases(t)
	first, err := acquireClusterPortLease()
	require.NoError(t, err)
	firstCluster := &cluster{
		id:            1,
		portLease:     first,
		portLeaseBase: first.base,
		portLeaseNext: first.base,
	}
	t.Cleanup(func() {
		if firstCluster.portLease != nil {
			require.NoError(t, firstCluster.releasePortLeaseLocked())
		}
	})

	second, err := acquireClusterPortLease()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.lock.Close()) })

	require.NotEqual(t, first.base, second.base)
	if first.base < second.base {
		require.GreaterOrEqual(t, second.base-first.base, portLeaseSpan)
	} else {
		require.GreaterOrEqual(t, first.base-second.base, portLeaseSpan)
	}

	firstPort, err := firstCluster.nextBasePort()
	require.NoError(t, err)
	require.Greater(t, firstPort, int(first.base))
	require.Less(t, firstPort, int(first.base+portLeaseSpan))

	require.NoError(t, firstCluster.releasePortLeaseLocked())
	contender, locked, err := tryAcquireClusterPortLease(first.base)
	require.NoError(t, err)
	require.True(t, locked)
	require.Error(t, firstCluster.ensurePortLeaseLocked())
	require.NoError(t, contender.lock.Close())
	require.NoError(t, firstCluster.ensurePortLeaseLocked())
	nextPort, err := firstCluster.nextBasePort()
	require.NoError(t, err)
	require.Equal(t, firstPort+int(basePortStep), nextPort)
	require.NoError(t, firstCluster.releasePortLeaseLocked())
}

func TestClusterStopRetainsPortLease(t *testing.T) {
	isolateClusterPortLeases(t)
	ports, err := acquireClusterPortLease()
	require.NoError(t, err)
	c := &cluster{portLease: ports, portLeaseBase: ports.base, portLeaseNext: ports.base,
		services: []*operator{{serviceType: metadata.ServiceType_CN}}}
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	service := &closeTrackingService{}
	c.startFn = func(op *operator) error {
		op.state = started
		op.reset.svc = service
		return nil
	}
	port, err := c.nextBasePort()
	require.NoError(t, err)
	for generation := 0; generation < 2; generation++ {
		require.NoError(t, c.Start())
		require.NoError(t, c.Stop())
		require.NoError(t, c.Stop(), "stopping twice must retain the same lease")
		require.False(t, c.CloseComplete(), "stopped clusters still own ports")
		contender, locked, err := tryAcquireClusterPortLease(ports.base)
		if contender != nil {
			t.Cleanup(func() { require.NoError(t, contender.lock.Close()) })
		}
		require.NoError(t, err)
		require.False(t, locked, "another cluster must not take a stopped cluster's range")
		require.Same(t, ports, c.portLease)
		require.Equal(t, uint64(port), c.portLease.next.Load())
	}
	require.Equal(t, int32(2), service.closeCount.Load())
	require.NoError(t, c.Close())
	require.NoError(t, c.Stop(), "Stop after final Close must not reacquire ports")
	require.True(t, c.CloseComplete())
	contender, locked, err := tryAcquireClusterPortLease(ports.base)
	if contender != nil {
		t.Cleanup(func() { require.NoError(t, contender.lock.Close()) })
	}
	require.NoError(t, err)
	require.True(t, locked, "final Close must release the range")
}

func TestClusterStopCleanupOwnership(t *testing.T) {
	for _, complete := range []bool{false, true} {
		t.Run(fmt.Sprintf("complete=%t", complete), func(t *testing.T) {
			failure := errors.New("service withdrawal failed")
			service := &completedCloseService{closeTrackingService: closeTrackingService{closeErr: failure}, complete: complete}
			op := &operator{state: started}
			op.reset.svc = service
			dependency := &closeTrackingService{}
			dep := &operator{state: started}
			dep.reset.svc = dependency
			ports, err := acquireClusterPortLease()
			require.NoError(t, err)
			c := &cluster{state: started, services: []*operator{dep, op}, portLease: ports,
				portLeaseBase: ports.base, portLeaseNext: ports.base}
			t.Cleanup(func() {
				service.complete = true
				service.closeErr = nil
				require.NoError(t, c.Close())
			})
			manager := clusteradmission.NewManager(filepath.Join(t.TempDir(), "cluster.lock"), time.Millisecond)
			admission, err := manager.Acquire(t.Context(), clusteradmission.Exclusive)
			require.NoError(t, err)
			c.testAdmission = admission
			require.ErrorIs(t, c.Stop(), failure)
			require.Same(t, ports, c.portLease)
			if !complete {
				require.Zero(t, dependency.closeCount.Load())
				require.Same(t, admission, c.testAdmission)
				require.ErrorContains(t, c.Start(), "cleanup is incomplete")
				service.complete = true
				require.ErrorIs(t, c.Stop(), failure)
			}
			require.Nil(t, c.testAdmission)
			require.Equal(t, int32(1), dependency.closeCount.Load())
			require.Same(t, ports, c.portLease)
			next, err := manager.Acquire(t.Context(), clusteradmission.Exclusive)
			require.NoError(t, err, "completed Stop must release admission")
			t.Cleanup(func() { require.NoError(t, next.Release()) })
			require.NoError(t, c.Close())
			require.True(t, c.CloseComplete())
		})
	}
}

func TestNewClusterRejectsPortRangeExhaustion(t *testing.T) {
	capacity, err := portBaseCapacity()
	require.NoError(t, err)
	maxCN := (capacity - clusterInfrastructurePortBaseCount - tnPortBaseCount) / cnPortBaseCount

	value, err := NewCluster(WithCNCount(int(maxCN + 1)))
	if value != nil {
		t.Cleanup(func() { require.NoError(t, value.Close()) })
	}
	require.Nil(t, value)
	require.ErrorContains(t, err, "exceeds embedded cluster port lease capacity")
}

func TestNextBasePortExhaustionDoesNotConsumeCapacity(t *testing.T) {
	lease := &clusterPortLease{base: portlease.MinPort}
	lastValid := lease.base + portLeaseSpan - basePortStep
	lease.next.Store(lastValid)
	c := &cluster{id: 1, portLease: lease, portLeaseNext: lastValid}

	_, err := c.nextBasePort()
	require.ErrorContains(t, err, "exhausted port range")
	require.Equal(t, lastValid, lease.next.Load())
	require.Equal(t, lastValid, c.portLeaseNext)
}

func TestStartNewCNServiceRejectsCapacityWithoutMutatingTopology(t *testing.T) {
	lease := &clusterPortLease{base: portlease.MinPort}
	lastValid := lease.base + portLeaseSpan - basePortStep
	lease.next.Store(lastValid)
	c := &cluster{
		id:            1,
		state:         started,
		portLease:     lease,
		portLeaseBase: lease.base,
		portLeaseNext: lastValid,
	}
	c.options.cn = 1

	err := c.StartNewCNService(1)
	require.ErrorContains(t, err, "port lease has capacity for 0")
	require.Equal(t, 1, c.options.cn)
	require.Empty(t, c.files)
	require.Empty(t, c.services)
	require.Equal(t, lastValid, lease.next.Load())
}

func TestClusterRejectsNegativeCNCounts(t *testing.T) {
	value, err := NewCluster(WithCNCount(-1))
	if value != nil {
		t.Cleanup(func() { require.NoError(t, value.Close()) })
	}
	require.Nil(t, value)
	require.ErrorContains(t, err, "CN count cannot be negative")

	c := &cluster{state: started, portLease: &clusterPortLease{base: portlease.MinPort}}
	c.portLease.next.Store(portlease.MinPort)
	err = c.StartNewCNService(-1)
	require.ErrorContains(t, err, "additional CN count cannot be negative")
	require.Zero(t, c.options.cn)
}

func TestClusterAdmissionCoversFullLifecycle(t *testing.T) {
	// The child process initializes the global admission manager with a private
	// TMPDIR, so unrelated test processes cannot hold this synthetic lifecycle.
	if runInIsolatedClusterAdmissionProcess(t, "^TestClusterAdmissionCoversFullLifecycle$") {
		return
	}
	for _, poolSize := range []string{"1", "2"} {
		t.Run("pool="+poolSize, func(t *testing.T) {
			t.Setenv(clusteradmission.ProcessPoolSizeEnv, poolSize)
			testClusterAdmissionLifecycle(t)
		})
	}
}

func testClusterAdmissionLifecycle(t *testing.T) {
	t.Helper()
	portLease, err := acquireClusterPortLease()
	require.NoError(t, err)
	c := &cluster{
		state:         stopped,
		portLease:     portLease,
		portLeaseBase: portLease.base,
		portLeaseNext: portLease.base,
	}
	c.options.testing = true
	c.options.allowConcurrentTestClusters = true
	t.Cleanup(func() {
		require.NoError(t, c.Close())
		if c.portLease != nil {
			require.NoError(t, c.releasePortLeaseLocked())
		}
	})

	require.NoError(t, c.Start())
	require.NotNil(t, c.testAdmission)
	require.NoError(t, c.Close())
	require.Nil(t, c.testAdmission)
}

func TestWithTestingBoundsHeartbeatRecoveryInsideStoreLiveness(t *testing.T) {
	clusterValue, err := NewCluster(WithTesting())
	if clusterValue != nil {
		t.Cleanup(func() { require.NoError(t, clusterValue.Close()) })
	}
	require.NoError(t, err)
	c := clusterValue.(*cluster)
	require.Equal(t, testHAKeeperHeartbeatTimeout, c.options.heartbeatTimeout)
	require.Less(t, c.options.heartbeatTimeout, c.options.storeTimeout)

	for _, svc := range c.services {
		cfg := svc.GetServiceConfig()
		require.Equal(t, testHAKeeperBackendReadTimeout,
			cfg.HAKeeperClient.BackendReadTimeout.Duration)
		switch svc.ServiceType() {
		case metadata.ServiceType_CN:
			require.Equal(t, 0, cfg.CN.Txn.Trace.BufferSize)
			require.Equal(t, testHAKeeperHeartbeatTimeout,
				cfg.CN.HAKeeper.HeatbeatTimeout.Duration)
			require.Less(t, cfg.CN.HAKeeper.HeatbeatTimeout.Duration,
				cfg.HAKeeperClient.BackendReadTimeout.Duration)
		case metadata.ServiceType_TN:
			require.Equal(t, testHAKeeperHeartbeatTimeout,
				cfg.getTNServiceConfig().HAKeeper.HeatbeatTimeout.Duration)
			require.Less(t, cfg.getTNServiceConfig().HAKeeper.HeatbeatTimeout.Duration,
				cfg.HAKeeperClient.BackendReadTimeout.Duration)
		case metadata.ServiceType_LOG:
			require.Equal(t, testHAKeeperStoreTimeout,
				cfg.LogService.HAKeeperConfig.TNStoreTimeout.Duration)
			require.Equal(t, testHAKeeperStoreTimeout,
				cfg.LogService.HAKeeperConfig.CNStoreTimeout.Duration)
			require.Less(t, cfg.HAKeeperClient.BackendReadTimeout.Duration,
				cfg.LogService.HAKeeperConfig.TNStoreTimeout.Duration)
		}
	}
}

func TestTestingServiceDefaultsPreserveOverrides(t *testing.T) {
	for _, testingMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("testing=%t", testingMode), func(t *testing.T) {
			opts := []Option{WithCNCount(2)}
			if testingMode {
				opts = append(opts, WithTesting())
			}
			opts = append(opts, WithPreStart(func(svc ServiceOperator) {
				cfg := svc.GetServiceConfig()
				if svc.ServiceType() == metadata.ServiceType_TN {
					// Non-testing construction keeps the production default unset.
					want := time.Duration(0)
					if testingMode {
						want = 5 * time.Second
					}
					require.Equal(t, want, cfg.getTNServiceConfig().LockService.KeepBindTimeout.Duration)
					wantCheck := time.Duration(0)
					if testingMode {
						wantCheck = 50 * time.Millisecond
					}
					require.Equal(t, wantCheck, cfg.getTNServiceConfig().Ckp.EarlyTableFlushCheck)
					svc.Adjust(func(cfg *ServiceConfig) {
						tn := cfg.TN_please_use_getTNServiceConfig
						if tn == nil {
							tn = cfg.TNCompatible
						}
						tn.LockService.KeepBindTimeout.Duration = 7 * time.Second
						tn.Ckp.EarlyTableFlushCheck = 123 * time.Millisecond
					})
				}
				if svc.ServiceType() == metadata.ServiceType_CN {
					want := time.Duration(0)
					if testingMode {
						want = 100 * time.Millisecond
					}
					require.Equal(t, want, cfg.CN.LockService.KeepBindDuration.Duration)
					wantFetch := time.Duration(0)
					if testingMode {
						wantFetch = time.Second
					}
					require.Equal(t, wantFetch, cfg.CN.TaskRunner.FetchInterval.Duration)
					require.Equal(t, wantFetch, cfg.CN.ISCP.SyncTaskInterval.Duration)
					require.Equal(t, wantFetch, cfg.CN.ISCP.IndexFlushWatermarkInterval.Duration)
					svc.Adjust(func(cfg *ServiceConfig) {
						cfg.CN.TaskRunner.FetchInterval.Duration = 17 * time.Second
						cfg.CN.ISCP.SyncTaskInterval.Duration = 17 * time.Millisecond
						cfg.CN.ISCP.IndexFlushWatermarkInterval.Duration = 23 * time.Millisecond
					})
					svc.Adjust(func(cfg *ServiceConfig) { cfg.CN.LockService.KeepBindDuration.Duration = 350 * time.Millisecond })
				}
				if svc.ServiceType() == metadata.ServiceType_LOG {
					cfg := svc.GetServiceConfig()
					wantRTT := uint64(200)
					wantRetry := time.Second
					if testingMode {
						wantRTT = 20
						wantRetry = basicClusterHAKeeperBootstrapRetryInterval
					}
					require.Equal(t, wantRTT, cfg.LogService.RTTMillisecond)
					require.Equal(t, wantRetry, cfg.LogService.HAKeeperBootstrapRetryInterval.Duration)
					// This interval also defines the bootstrap failure budget.
					require.Equal(t, 3*time.Second, cfg.LogService.HAKeeperCheckInterval.Duration)
					require.Equal(t, testingMode, cfg.LogService.LogDBDisablePrealloc)
					svc.Adjust(func(cfg *ServiceConfig) {
						cfg.LogService.RTTMillisecond = 75
						cfg.LogService.LogDBDisablePrealloc = !testingMode
					})
				}

				if svc.ServiceType() != metadata.ServiceType_CN {
					return
				}
				want := 0
				require.Equal(t, want, svc.GetServiceConfig().CN.Txn.Trace.BufferSize)
				svc.Adjust(func(cfg *ServiceConfig) { cfg.CN.Txn.Trace.BufferSize = 8192 })
			}))
			c, err := NewCluster(opts...)
			if c != nil {
				t.Cleanup(func() { require.NoError(t, c.Close()) })
			}
			require.NoError(t, err)
			for _, svc := range c.(*cluster).services {
				if svc.ServiceType() == metadata.ServiceType_TN {
					cfg := svc.GetServiceConfig()
					require.Equal(t, 7*time.Second, cfg.getTNServiceConfig().LockService.KeepBindTimeout.Duration)
					require.Equal(t, 123*time.Millisecond, cfg.getTNServiceConfig().Ckp.EarlyTableFlushCheck)
				}
				if svc.ServiceType() == metadata.ServiceType_LOG {
					require.Equal(t, uint64(75), svc.GetServiceConfig().LogService.RTTMillisecond)
					require.Equal(t, !testingMode, svc.GetServiceConfig().LogService.LogDBDisablePrealloc)
				}
			}

			for i := range 2 {
				cn, err := c.GetCNService(i)
				require.NoError(t, err)
				require.Equal(t, 8192, cn.GetServiceConfig().CN.Txn.Trace.BufferSize)
				require.Equal(t, 350*time.Millisecond, cn.GetServiceConfig().CN.LockService.KeepBindDuration.Duration)
				require.Equal(t, 17*time.Second, cn.GetServiceConfig().CN.TaskRunner.FetchInterval.Duration)
				require.Equal(t, 17*time.Millisecond, cn.GetServiceConfig().CN.ISCP.SyncTaskInterval.Duration)
				require.Equal(t, 23*time.Millisecond, cn.GetServiceConfig().CN.ISCP.IndexFlushWatermarkInterval.Duration)
			}
		})
	}
}

func TestTestingHAKeeperBackendReadTimeoutPreservesExplicitValue(t *testing.T) {
	const explicit = 7 * time.Second
	cfg := newServiceConfig()
	cfg.HAKeeperClient.BackendReadTimeout.Duration = explicit

	applyTestingHAKeeperBackendReadTimeout(&cfg)
	require.Equal(t, explicit, cfg.HAKeeperClient.BackendReadTimeout.Duration)
}

func TestWithTestingPreservesExplicitHeartbeatTimeout(t *testing.T) {
	const explicit = 7 * time.Second
	for name, options := range map[string][]Option{
		"before testing mode": {WithHAKeeperHeartbeatTimeout(explicit), WithTesting()},
		"after testing mode":  {WithTesting(), WithHAKeeperHeartbeatTimeout(explicit)},
	} {
		t.Run(name, func(t *testing.T) {
			c := new(cluster)
			for _, option := range options {
				option(c)
			}
			require.Equal(t, explicit, c.options.heartbeatTimeout)
			require.Equal(t, testHAKeeperStoreTimeout, c.options.storeTimeout)
		})
	}
}

func validCNCanWork(
	t *testing.T,
	c Cluster,
	index int,
) {
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		svc, err := c.GetCNService(index)
		if !assert.NoError(collect, err) {
			return
		}

		sql := svc.(*operator).reset.svc.(cnservice.Service).GetSQLExecutor()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		res, err := sql.Exec(
			ctx,
			"select count(1) from mo_catalog.mo_tables",
			executor.Options{},
		)
		if !assert.NoError(collect, err) {
			return
		}
		defer res.Close()

		var n int64
		res.ReadRows(
			func(rows int, cols []*vector.Vector) bool {
				n = executor.GetFixedRows[int64](cols[0])[0]
				return true
			},
		)
		assert.Positive(collect, n)
	}, 30*time.Second, 100*time.Millisecond)
}

func TestCreateDB(t *testing.T) {
	RunSingleCNBaseClusterTests(t,
		func(c Cluster) {
			cn0, err := c.GetCNService(0)
			require.NoError(t, err)

			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/",
				cn0.GetServiceConfig().CN.Frontend.Port,
			)

			db, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer db.Close()

			_, err = db.Exec("create database foo")
			require.NoError(t, err)

			_, err = db.Exec("use foo")
			require.NoError(t, err)

			_, err = db.Exec("create table bar (id int)")
			require.NoError(t, err)

			_, err = db.Exec("insert into bar values (1)")
			require.NoError(t, err)

			rows, err := db.Query("select id from bar")
			require.NoError(t, err)
			require.NoError(t, rows.Err())
			defer rows.Close()

			var id int
			for rows.Next() {
				rows.Scan(&id)
				require.Equal(t, 1, id)
			}
		},
	)
}

// TestDoStartLockedErrorPaths exercises the error-handling branches in
// doStartLocked that are not reached by normal cluster startup tests.
func TestDoStartLockedErrorPaths(t *testing.T) {
	t.Run("non-CN service error returns immediately", func(t *testing.T) {
		// A non-CN operator rejects duplicate startup before allocating resources.
		op := &operator{
			serviceType: metadata.ServiceType_LOG,
			state:       started, // forces Start() to return error
		}
		c := &cluster{
			services: []*operator{op},
		}
		err := c.doStartLocked(0)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already started")
	})

	t.Run("CN service error preserves cause", func(t *testing.T) {
		// The concurrent startup path preserves the same rejection.
		op := &operator{
			serviceType: metadata.ServiceType_CN,
			state:       started,
		}
		c := &cluster{
			services: []*operator{op},
		}
		err := c.doStartLocked(0)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already started")
	})

	t.Run("Start propagates doStartLocked error", func(t *testing.T) {
		// Start preserves service errors through rollback.
		op := &operator{
			serviceType: metadata.ServiceType_LOG,
			state:       started,
		}
		portLease, err := acquireClusterPortLease()
		require.NoError(t, err)
		c := &cluster{
			state:         stopped,
			services:      []*operator{op},
			portLease:     portLease,
			portLeaseBase: portLease.base,
			portLeaseNext: portLease.base,
		}
		t.Cleanup(func() {
			if c.portLease != nil {
				require.NoError(t, c.releasePortLeaseLocked())
			}
		})
		err = c.Start()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already started")
	})

	t.Run("Start rejects double start", func(t *testing.T) {
		c := &cluster{state: started}
		err := c.Start()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "embed mo cluster already started")
	})

	t.Run("happy path with no services", func(t *testing.T) {
		c := &cluster{
			state:    stopped,
			services: []*operator{},
		}
		err := c.doStartLocked(0)
		assert.NoError(t, err)
	})
}

// These startup regressions use the existing startFn seam: no real services,
// ports, cluster admission, or wall-clock sleeps are needed.
func TestDoStartLockedConcurrentErrors(t *testing.T) {
	first := errors.New("connection refused")
	second := &os.PathError{Op: "open", Path: "catalog", Err: os.ErrPermission}
	c := &cluster{
		id: 42,
		services: []*operator{
			{serviceType: metadata.ServiceType_CN, sid: "cn-a"},
			{serviceType: metadata.ServiceType_CN, sid: "cn-b"},
		},
		startFn: func(op *operator) error {
			if op.sid == "cn-a" {
				return first
			}
			return second
		},
	}
	err := c.doStartLocked(0)
	require.ErrorIs(t, err, first)
	require.ErrorIs(t, err, second)
	var pathErr *os.PathError
	require.ErrorAs(t, err, &pathErr)
	require.Same(t, second, pathErr)
	require.EqualError(t, err,
		"internal error: embedded cluster 42 start CN service \"cn-a\"\n"+
			"connection refused\n"+
			"internal error: embedded cluster 42 start CN service \"cn-b\"\n"+
			"open catalog: permission denied")

	// Startup results belong to this invocation, including incremental CN starts.
	c.startFn = func(op *operator) error {
		assert.Equal(t, "cn-b", op.sid)
		return nil
	}
	require.NoError(t, c.doStartLocked(1))
}

func TestDoStartLockedJoinsCNBeforeReturningInfrastructureFailure(t *testing.T) {
	cnEntered := make(chan struct{})
	infrastructureFailed := make(chan struct{})
	cnErr := errors.New("CN startup failed")
	logErr := errors.New("log startup failed")
	var cnReturned atomic.Bool
	c := &cluster{
		services: []*operator{
			{serviceType: metadata.ServiceType_CN, sid: "cn"},
			{serviceType: metadata.ServiceType_LOG, sid: "log"},
			{serviceType: metadata.ServiceType_TN, sid: "not-started"},
		},
		startFn: func(op *operator) error {
			switch op.sid {
			case "cn":
				close(cnEntered)
				<-infrastructureFailed
				defer cnReturned.Store(true)
				return cnErr
			case "log":
				<-cnEntered
				close(infrastructureFailed)
				return logErr
			default:
				t.Error("started a service after infrastructure failure")
				return nil
			}
		},
	}
	err := c.doStartLocked(0)
	require.True(t, cnReturned.Load(), "all startup workers must finish before caller can roll back")
	require.ErrorIs(t, err, cnErr)
	require.ErrorIs(t, err, logErr)
}

func TestClusterStartRollbackClosesPartiallyStartedServices(t *testing.T) {
	startErr := errors.New("TN wait for HAKeeper timed out")
	portLease, err := acquireClusterPortLease()
	require.NoError(t, err)
	logService := &closeTrackingService{}
	logFS := &closeTrackingFileService{}
	tnFS := &closeTrackingFileService{}
	logStopper := stopper.NewStopper("rollback-log")
	tnStopper := stopper.NewStopper("rollback-tn")
	tnTaskStopped := make(chan struct{})
	require.NoError(t, tnStopper.RunTask(func(ctx context.Context) {
		<-ctx.Done()
		close(tnTaskStopped)
	}))

	logOp := &operator{serviceType: metadata.ServiceType_LOG}
	tnOp := &operator{serviceType: metadata.ServiceType_TN}
	cnOp := &operator{serviceType: metadata.ServiceType_CN}
	c := &cluster{
		services:      []*operator{logOp, tnOp, cnOp},
		portLease:     portLease,
		portLeaseBase: portLease.base,
		portLeaseNext: portLease.base,
	}
	c.options.testing = true
	// This only injects a partial startup failure; it cannot create another
	// complete cluster beside the package's shared base.
	c.options.allowConcurrentTestClusters = true
	t.Cleanup(func() {
		if c.portLease != nil {
			require.NoError(t, c.releasePortLeaseLocked())
		}
	})
	c.startFn = func(op *operator) error {
		switch op.serviceType {
		case metadata.ServiceType_LOG:
			op.state = started
			op.reset.svc = logService
			op.reset.stopper = logStopper
			op.reset.fs = logFS
			return nil
		case metadata.ServiceType_TN:
			op.reset.stopper = tnStopper
			op.reset.fs = tnFS
			return startErr
		case metadata.ServiceType_CN:
			t.Fatal("CN must not start after TN startup fails")
		default:
			t.Fatalf("unexpected service type %s", op.serviceType)
		}
		return nil
	}

	err = c.Start()
	require.ErrorIs(t, err, startErr)
	require.Equal(t, int32(1), logService.closeCount.Load())
	require.Equal(t, int32(1), logFS.closeCount.Load())
	require.Equal(t, int32(1), tnFS.closeCount.Load())
	require.Equal(t, stopped, logOp.state)
	require.Equal(t, stopped, tnOp.state)
	require.Equal(t, stopped, cnOp.state)
	require.Nil(t, c.testAdmission)
	require.Nil(t, logOp.reset.stopper)
	require.Nil(t, tnOp.reset.stopper)
	select {
	case <-tnTaskStopped:
	default:
		t.Fatal("partially initialized TN stopper was not stopped")
	}

	// Cleanup is idempotent, so a caller's deferred Close does not obscure the
	// original startup error or close an already rolled-back service twice.
	require.NoError(t, c.Close())
	require.Equal(t, int32(1), logService.closeCount.Load())
	require.Equal(t, int32(1), logFS.closeCount.Load())
	require.Equal(t, int32(1), tnFS.closeCount.Load())
}

func TestClusterCloseStopsAtServiceError(t *testing.T) {
	first := &closeTrackingService{}
	secondErr := errors.New("close second")
	second := &closeTrackingService{closeErr: secondErr}
	firstOp := &operator{state: started}
	firstOp.reset.svc = first
	secondOp := &operator{state: started}
	secondOp.reset.svc = second
	c := &cluster{
		state:    started,
		services: []*operator{firstOp, secondOp},
	}
	admissionOwner := clusteradmission.NewManager(filepath.Join(t.TempDir(), "cluster.lock"), time.Millisecond)
	admission, err := admissionOwner.Acquire(t.Context(), clusteradmission.AllowConcurrent)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admission.Release()) })
	c.testAdmission = admission

	err = c.Close()
	require.ErrorIs(t, err, secondErr)
	// Services are ordered [dependency, dependent] and closed in reverse.
	// If the dependent close fails, the dependency must remain available for
	// accepted handlers and recovery.
	require.Equal(t, int32(0), first.closeCount.Load())
	require.Equal(t, int32(1), second.closeCount.Load())
	require.Equal(t, stopped, c.state)
	require.NotNil(t, c.testAdmission)

	second.closeErr = nil
	require.NoError(t, c.Close())
	require.Equal(t, int32(1), first.closeCount.Load())
	require.Equal(t, int32(2), second.closeCount.Load())
	require.Nil(t, c.testAdmission)
}

func TestOperatorClosePreservesDependenciesAfterServiceDrainFailure(t *testing.T) {
	closeErr := rpc.ErrTxnDrainTimeout
	svc := &closeTrackingService{closeErr: closeErr}
	fs := &closeTrackingFileService{}
	stop := stopper.NewStopper("operator-close-drain")
	taskStopped := make(chan struct{})
	require.NoError(t, stop.RunTask(func(ctx context.Context) {
		<-ctx.Done()
		close(taskStopped)
	}))

	op := &operator{state: started}
	op.reset.svc = svc
	cnCtx, cancelCN := context.WithCancel(t.Context())
	op.reset.cancelCN = cancelCN
	op.reset.stopper = stop
	op.reset.fs = fs

	require.ErrorIs(t, op.Close(), closeErr)
	require.Equal(t, int32(1), svc.closeCount.Load())
	require.Equal(t, int32(0), fs.closeCount.Load())
	require.True(t, op.needsCleanup())
	require.NoError(t, cnCtx.Err(), "an incomplete drain still needs logtail")
	select {
	case <-taskStopped:
		t.Fatal("operator stopper closed after service drain failure")
	default:
	}

	svc.closeErr = nil
	require.NoError(t, op.Close())
	require.Equal(t, int32(1), fs.closeCount.Load())
	require.False(t, op.needsCleanup())
	require.ErrorIs(t, cnCtx.Err(), context.Canceled)
	select {
	case <-taskStopped:
	case <-time.After(time.Second):
		t.Fatal("operator stopper was not closed after successful retry")
	}
}

func TestClusterClosePreservesDependenciesAfterTNDrainFailure(t *testing.T) {
	logService := &closeTrackingService{}
	logFS := &closeTrackingFileService{}
	logOp := &operator{state: started}
	logOp.reset.svc = logService
	logOp.reset.fs = logFS

	tnService := &closeTrackingService{closeErr: rpc.ErrTxnDrainTimeout}
	tnFS := &closeTrackingFileService{}
	tnOp := &operator{state: started}
	tnOp.reset.svc = tnService
	tnOp.reset.fs = tnFS

	c := &cluster{
		state:    started,
		services: []*operator{logOp, tnOp},
	}
	admissionOwner := clusteradmission.NewManager(filepath.Join(t.TempDir(), "cluster.lock"), time.Millisecond)
	admission, err := admissionOwner.Acquire(t.Context(), clusteradmission.AllowConcurrent)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admission.Release()) })
	c.testAdmission = admission

	require.ErrorIs(t, c.Close(), rpc.ErrTxnDrainTimeout)
	require.Equal(t, int32(0), logService.closeCount.Load())
	require.Equal(t, int32(0), logFS.closeCount.Load())
	require.Equal(t, int32(1), tnService.closeCount.Load())
	require.Equal(t, int32(0), tnFS.closeCount.Load())
	require.True(t, tnOp.needsCleanup())
	require.NotNil(t, c.testAdmission)

	tnService.closeErr = nil
	require.NoError(t, c.Close())
	require.Equal(t, int32(1), logService.closeCount.Load())
	require.Equal(t, int32(1), logFS.closeCount.Load())
	require.Equal(t, int32(2), tnService.closeCount.Load())
	require.Equal(t, int32(1), tnFS.closeCount.Load())
	require.Nil(t, c.testAdmission)
}

func TestRollbackNewServicesKeepsRunningCluster(t *testing.T) {
	existingService := &closeTrackingService{}
	existingOp := &operator{state: started}
	existingOp.reset.svc = existingService

	newStopper := stopper.NewStopper("rollback-new-cn")
	newTaskStopped := make(chan struct{})
	require.NoError(t, newStopper.RunTask(func(ctx context.Context) {
		<-ctx.Done()
		close(newTaskStopped)
	}))
	newOp := &operator{serviceType: metadata.ServiceType_CN}
	newOp.reset.stopper = newStopper

	c := &cluster{
		state:    started,
		files:    []string{"existing.toml", "new.toml"},
		services: []*operator{existingOp, newOp},
	}
	c.options.cn = 2

	require.NoError(t, c.rollbackNewServicesLocked(1, 1))
	require.Equal(t, started, c.state)
	require.Len(t, c.services, 1)
	require.Same(t, existingOp, c.services[0])
	require.Equal(t, []string{"existing.toml"}, c.files)
	require.Equal(t, 1, c.options.cn)
	require.Equal(t, int32(0), existingService.closeCount.Load())
	select {
	case <-newTaskStopped:
	default:
		t.Fatal("partially initialized new CN stopper was not stopped")
	}
}

func TestRollbackNewServicesDropsTopologyAfterCloseError(t *testing.T) {
	startErr := errors.New("start new CN")
	closeErr := errors.New("close new CN")
	newService := &closeTrackingService{closeErr: closeErr}
	clusterValue, err := NewCluster(WithCNCount(1))
	if clusterValue != nil {
		t.Cleanup(func() { require.NoError(t, clusterValue.Close()) })
	}
	require.NoError(t, err)
	c := clusterValue.(*cluster)
	c.state = started
	servicesBefore := append([]*operator(nil), c.services...)
	filesBefore := append([]string(nil), c.files...)
	c.startFn = func(op *operator) error {
		require.Equal(t, metadata.ServiceType_CN, op.serviceType)
		op.state = started
		op.reset.svc = newService
		return startErr
	}

	err = c.StartNewCNService(1)
	require.ErrorIs(t, err, startErr)
	require.ErrorIs(t, err, closeErr)
	require.Equal(t, started, c.state)
	require.Equal(t, servicesBefore, c.services)
	require.Equal(t, filesBefore, c.files)
	require.Equal(t, 1, c.options.cn)
	require.Len(t, c.pendingCleanup, 1)
	_, err = c.GetCNService(1)
	require.Error(t, err)

	err = c.StartNewCNService(1)
	require.ErrorIs(t, err, closeErr)
	require.Equal(t, servicesBefore, c.services)
	require.Equal(t, filesBefore, c.files)
	require.Equal(t, 1, c.options.cn)
	require.Len(t, c.pendingCleanup, 1)

	newService.closeErr = nil
	require.NoError(t, c.StartNewCNService(0))
	require.Empty(t, c.pendingCleanup)
	require.NoError(t, c.Close())
	require.Equal(t, int32(3), newService.closeCount.Load())
}

func assertBootstrapViews(t *testing.T, c Cluster, index int) {
	t.Helper()
	svc, err := c.GetCNService(index)
	require.NoError(t, err)
	exec := svc.(*operator).reset.svc.(cnservice.Service).GetSQLExecutor()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	res, err := exec.Exec(ctx, "select count(*) from mo_catalog.mo_tables where account_id=0 and reldatabase='system' and relkind='v' and relname in ('log_info','error_info','span_info','sql_statement_hotspot')", executor.Options{})
	require.NoError(t, err)
	defer res.Close()
	var count int64
	res.ReadRows(func(_ int, cols []*vector.Vector) bool { count = executor.GetFixedRows[int64](cols[0])[0]; return true })
	require.Equal(t, int64(4), count)
	hotspot, err := exec.Exec(ctx, "select * from system.sql_statement_hotspot limit 1", executor.Options{})
	hotspot.Close()
	require.NoError(t, err)
}

func TestRetiredTransactionTracePreservesHistoricalArtifacts(t *testing.T) {
	// Stopped restart requires an owned cluster, so release the reusable fixture
	// through its lifecycle owner before acquiring exclusive admission.
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	root := t.TempDir()
	var parsed cnservice.Config
	md, err := toml.Decode(fmt.Sprintf(`[txn.trace]
enable = true
buffer-size = -1
flush-bytes = "1KiB"
force-flush-duration = "1ms"
dir = %q
tables = [1]
load-to-mo = true
`, root), &parsed)
	require.NoError(t, err)
	require.Empty(t, md.Undecoded())
	c, err := NewCluster(WithTesting(), WithCNCount(1), WithPreStart(func(svc ServiceOperator) {
		adjustBasicClusterService(svc)
		if svc.ServiceType() == metadata.ServiceType_CN {
			svc.Adjust(func(cfg *ServiceConfig) {
				// Enabled controls and invalid former queue capacity must be inert.
				cfg.CN.Txn.Trace = parsed.Txn.Trace
			})
		}
	}))
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	// Seed the actual former collector-owned layout before startup.
	legacyRoot := filepath.Join(cn.GetServiceConfig().DataDir, parsed.Txn.Trace.Dir)
	legacyDir := filepath.Join(legacyRoot, fmt.Sprintf("cn-%x", sha256.Sum256([]byte(cn.ServiceID()))))
	require.NoError(t, os.MkdirAll(legacyDir, 0700))
	marker := filepath.Join(legacyDir, "historical.csv")
	require.NoError(t, os.WriteFile(marker, []byte("historical trace data"), 0600))
	require.NoError(t, c.Start())

	check := func(seed bool) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		if seed {
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_tables where reldatabase='mo_debug'").Scan(&count))
			require.Zero(t, count, "fresh clusters must not create retired trace tables")
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_database where datname='mo_debug'").Scan(&count))
			require.Zero(t, count, "fresh clusters must not create the retired trace database")
			// Recreate the relevant released layout through internal SQL to exercise
			// preservation; public writes remain subject to catalog authorization.
			exec := cn.(*operator).reset.svc.(cnservice.Service).GetSQLExecutor()
			for _, query := range []string{
				"create database mo_debug",
				trace.TraceStatementTableSQL,
				trace.FeaturesTablesSQL,
				"insert into mo_debug.trace_features values ('txn','disable'),('txn-action','disable'),('data','disable'),('statement','disable'),('txn-workspace','disable')",
				"insert into mo_debug.trace_statement values (1,'historical','select historical',1)",
				"update mo_debug.trace_features set state='enable'",
			} {
				res, err := exec.Exec(ctx, query, executor.Options{})
				require.NoError(t, err)
				res.Close()
			}
		}
		for _, setting := range []string{"0", "1"} {
			_, err = conn.ExecContext(ctx, "set disable_txn_trace="+setting)
			require.NoError(t, err)
			tx, err := conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			func() {
				defer tx.Rollback()
				_, err = tx.ExecContext(ctx, "select 1")
				require.NoError(t, err)
				require.NoError(t, tx.Commit())
			}()
		}
		_, err = conn.ExecContext(ctx, "select mo_ctl('cn','txn-trace','enable txn')")
		require.ErrorContains(t, err, "command TXN-TRACE not supported")
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from mo_debug.trace_statement").Scan(&count))
		require.Equal(t, 1, count, "retired collector must not append statements")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from mo_debug.trace_features where state='enable'").Scan(&count))
		require.Equal(t, 5, count, "historical controls must not be rewritten")
		data, err := os.ReadFile(marker)
		require.NoError(t, err)
		require.Equal(t, "historical trace data", string(data))
		entries, err := os.ReadDir(legacyDir)
		require.NoError(t, err)
		require.Len(t, entries, 1, "retired trace must not create output")
	}
	check(true)
	require.NoError(t, c.Stop())
	require.NoError(t, c.Start())
	check(false)
}

func isolateClusterPortLeases(t *testing.T) {
	previous := clusterPortAllocator
	clusterPortAllocator = portlease.Allocator{Directory: t.TempDir()}
	t.Cleanup(func() { clusterPortAllocator = previous })
}

func TestClusterAndLegacyPortAllocatorsShareLeases(t *testing.T) {
	clusterLease, err := acquireClusterPortLease()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, clusterLease.lock.Close()) })
	port, err := tests.GetAvailablePort("127.0.0.1")
	require.NoError(t, err)
	value, err := strconv.ParseUint(port, 10, 64)
	require.NoError(t, err)
	require.True(t, value < clusterLease.base || value >= clusterLease.base+portLeaseSpan)
	// The legacy allocation remains reserved even though no listener was started.
	base := portlease.MinPort + (value-portlease.MinPort)/portlease.Span*portlease.Span
	contender, locked, err := tryAcquireClusterPortLease(base)
	require.NoError(t, err)
	if contender != nil {
		require.NoError(t, contender.lock.Close())
	}
	require.False(t, locked)
}

// A frontend constructor can fail after the engine starts catalog replay and
// before the CN heartbeat is published. Teardown must retire both owners.
func TestCNFrontendConstructionFailureReleasesResources(t *testing.T) {
	// This scenario owns its cluster independently of earlier shared-fixture
	// tests: the exclusive admission lease must be free before Start runs.
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	socket := filepath.Join(t.TempDir(), strings.Repeat("s", 160))
	var frontendAddress string
	value, err := NewCluster(WithTesting(), WithCNCount(1), WithPreStart(func(op ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_CN {
			op.Adjust(func(cfg *ServiceConfig) {
				cfg.CN.Frontend.UnixSocketAddress = socket
				frontendAddress = net.JoinHostPort("127.0.0.1", strconv.Itoa(int(cfg.CN.Frontend.Port)))
			})
		}
	}))
	require.NoError(t, err)
	c := value.(*cluster)
	t.Cleanup(func() {
		require.NoError(t, c.Close())
		require.True(t, c.CloseComplete())
		require.NoError(t, os.RemoveAll(c.options.dataPath))
	})
	failure := errors.New("injected Unix frontend construction failure")
	var panicValue any
	var failed cnservice.Service
	// Recover only at the existing test seam, in the constructor's goroutine;
	// the real production constructor and rollback still own every resource.
	c.startFn = func(op *operator) (err error) {
		if op.serviceType == metadata.ServiceType_CN {
			defer func() {
				if value := recover(); value != nil {
					panicValue = value
					failed, _ = op.reset.svc.(cnservice.Service)
					err = failure
				}
			}()
		}
		return op.StartContext(c.startup.context())
	}
	require.ErrorIs(t, c.Start(), failure)
	require.NotNil(t, panicValue)
	require.Contains(t, fmt.Sprint(panicValue), "listen unix "+socket)
	require.NotNil(t, failed)
	state, ok := failed.(interface{ CloseComplete() bool })
	require.True(t, ok)
	require.True(t, state.CloseComplete(), "failed CN construction must finish its owned cleanup")
	require.NoError(t, c.Close())
	require.True(t, c.CloseComplete())
	rebound, err := net.Listen("tcp", frontendAddress)
	require.NoError(t, err, "failed frontend handoff must release its TCP listener")
	require.NoError(t, rebound.Close())
}

func TestTestingTNWakeupIsClusterLocal(t *testing.T) {
	wakeup := func(opts ...Option) chan struct{} {
		c, err := NewCluster(opts...)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		var logCh, tnCh chan struct{}
		for _, svc := range c.(*cluster).services {
			switch svc.ServiceType() {
			case metadata.ServiceType_LOG:
				logCh = svc.testingTNWakeup
			case metadata.ServiceType_TN:
				tnCh = svc.testingTNWakeup
			default:
				require.Nil(t, svc.testingTNWakeup)
			}
		}
		require.True(t, logCh == tnCh)
		return tnCh
	}
	require.Nil(t, wakeup())
	first, second := wakeup(WithTesting()), wakeup(WithTesting())
	require.Equal(t, 1, cap(first))
	require.Equal(t, 1, cap(second))
	require.True(t, first != second)
}

// waitForLatestCommit makes a completed write visible before the next read.
// The reader may use a different SQL connection even on the same CN.
func waitForLatestCommit(t *testing.T, ctx context.Context, writer, reader cnservice.Service) {
	t.Helper()
	commit := writer.GetTxnClient().GetLatestCommitTS()
	require.False(t, commit.IsEmpty())
	applied, err := reader.GetTxnClient().WaitLogTailAppliedAt(ctx, commit)
	require.NoError(t, err)
	require.True(t, commit.Less(applied))
}
